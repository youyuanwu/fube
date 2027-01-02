//! Native dispatch state. No physical links, wire clients or transport waits.
use super::{eligibility, peer_target, ActionId, Destination, ManagerId, PendingAction, Queue};
use crate::control::{err, ticks, Result};
use crate::local::{FmWork, LocalDisposition, Node, SLOTS};
use fube_ra::{entity as ra, protocol::*};
use std::{collections::VecDeque, time::Duration};
use tokio::time::Instant;

#[doc(hidden)]
pub struct Escrow {
    id: ActionId,
    pub original: ra::Dispatched,
    pub due: Instant,
    pub submitted: Option<u64>,
    pub sent: bool,
}
#[derive(Default)]
pub(in crate::control) struct Core {
    status_due: Option<Instant>,
    status_last_start: Option<Instant>,
    status_requested: bool,
    status_cleanup_due: Option<Instant>,
    status_cleanup_command: Option<u64>,
    status_capture: Option<u64>,
    escrow: VecDeque<Escrow>,
    replies: Queue,
    peer_replies: Queue,
    peer_last_reply: Option<CreateReplicaReply>,
    peer_command_error: Option<String>,
    peer_commands: Vec<u64>,
    notification_pending: Option<ServiceTypeNotification>,
    report_pending: Option<ReplicaUp>,
    acknowledgements: Vec<(u64, SemanticAck)>,
}
pub enum SemanticAck {
    Notification(ServiceTypeNotification),
    Report(ReplicaUp),
}

pub(in crate::control) enum Reservation {
    None,
    Notification,
    Report(Option<Box<ReplicaUp>>),
}

const REPORT_RETRY: Duration = Duration::from_secs(15);
const STATEFUL_REPORT_RETRY: Duration = Duration::from_secs(30);

fn report_retry(node: &Node, entity: ra::EntityId) -> Duration {
    if node
        .snapshot(entity)
        .committed
        .is_some_and(|state| state.fm_primary || state.peer_terminal_report())
    {
        STATEFUL_REPORT_RETRY
    } else {
        REPORT_RETRY
    }
}

fn report_cleared(node: &Node, entity: ra::EntityId) -> bool {
    let snapshot = node.snapshot(entity);
    !snapshot.fenced
        && snapshot
            .committed
            .is_some_and(|state| state.fm_stage == ra::FmStage::None || state.local_deleted)
}

fn current_report(node: &Node, entity: ra::EntityId, body: &ReplicaUp) -> bool {
    let snapshot = node.snapshot(entity);
    if snapshot.fenced {
        return false;
    }
    let Some(state) = snapshot.committed else {
        return false;
    };
    if state.fm_stage == ra::FmStage::None || state.local_deleted {
        return false;
    }
    let Some(info) = body.dropped.0.first().or_else(|| body.replicas.0.first()) else {
        return false;
    };
    info.unit == state.body.unit
        && info.service == state.body.service
        && info.replicas.0.len() == 1
        && info.replicas.0[0].description.node == state.body.replica.node
        && info.replicas.0[0].description.id == state.body.replica.id
        && info.replicas.0[0].description.instance == state.body.replica.instance
}

pub(in crate::control) enum Head<'a> {
    Empty,
    Retired,
    Ready(ActionId, &'a ra::Effect),
}

impl Queue {
    fn select(&mut self, node: &Node, obsolete: fn(&Node, &ra::Dispatched) -> bool) -> Head<'_> {
        if self.front().is_some_and(|reply| obsolete(node, reply)) {
            self.pop_front();
            return Head::Retired;
        }
        match self.front_id() {
            Some(id) => Head::Ready(id, &self[0].effect),
            None => Head::Empty,
        }
    }
}

impl Core {
    pub fn peer_reply(&mut self, node: &Node) -> Head<'_> {
        self.peer_replies.select(node, eligibility::peer_obsolete)
    }

    pub fn fm_reply(&mut self, node: &Node) -> Head<'_> {
        self.replies.select(node, eligibility::fm_obsolete)
    }

    pub fn fm_quiescent(&self, node: &Node) -> bool {
        self.peer_replies.is_empty() && self.drained_except_peer_replies(node)
    }

    pub fn drained_except_peer_replies(&self, node: &Node) -> bool {
        self.replies.is_empty() && self.drained_except_replies(node)
    }

    pub fn drained_except_fm_replies(&self, node: &Node) -> bool {
        self.peer_replies.is_empty() && self.drained_except_replies(node)
    }

    fn drained_except_replies(&self, node: &Node) -> bool {
        self.peer_commands.is_empty()
            && self.acknowledgements.is_empty()
            && self.status_capture.is_none()
            && self.status_cleanup_command.is_none()
            && self.notification_pending.is_none()
            && self.report_pending.is_none()
            && self.escrow.iter().all(|item| {
                item.submitted.is_none()
                    && matches!(
                        item.original.effect,
                        ra::Effect::RequestServiceTypeWork { .. }
                            | ra::Effect::ArmServiceTypeRetry { .. }
                            | ra::Effect::ArmNodeDeactivationCheck { .. }
                    )
            })
            && node.execution_quiescent()
            && node.control_receipts() == (0, 0)
            && node.external_pending().is_empty()
            && node.pending_lfum_uploads() == 0
    }

    fn checked_retry(
        &self,
        node: &Node,
        held: &[ActionId],
        command: u64,
    ) -> Result<&ra::Dispatched> {
        if !self.drained_except_fm_replies(node)
            || held.is_empty()
            || self.replies.len() != held.len() + 1
            || self.replies.ids.iter().take(held.len()).ne(held)
        {
            return Err("ambiguous recovery results".into());
        }
        let original = &self.replies[0];
        let retry = &self.replies[held.len()];
        // Earlier tickets were checked before their successor was submitted.
        // Only the newest command can still be the Node's applied intent.
        if !node.matches_rap_result(original)
            || node.applied_intent != Some((command, retry.operation))
            || (held.len() > 1 && !matches!(retry.effect, ra::Effect::RemoveReplicaReply(_)))
            || self.replies.as_slice().windows(2).any(|pair| {
                pair[0].operation >= pair[1].operation
                    || pair[0].entity != pair[1].entity
                    || match (&pair[0].effect, &pair[1].effect) {
                        // The first result may be RAP's Dropped replica. Every
                        // later ticket must echo this same Idle's FM request.
                        (ra::Effect::RemoveReplicaReply(a), ra::Effect::RemoveReplicaReply(b)) => {
                            a.unit != b.unit
                                || a.replica.node != b.replica.node
                                || a.replica.id != b.replica.id
                                || a.replica.instance != b.replica.instance
                                || !node.matches_rap_result(&pair[1])
                        }
                        (a, b) => a != b,
                    }
            })
            || eligibility::fm_obsolete(node, retry)
        {
            return Err("recovery result does not belong to the applied retry".into());
        }
        Ok(retry)
    }

    pub fn interrupted_removal(
        &self,
        node: &Node,
        prefix: &[ActionId],
        last: ActionId,
        command: u64,
    ) -> Result<&ra::Dispatched> {
        let retry = self.checked_retry(node, prefix, command)?;
        if self.replies.ids.back() != Some(&last)
            || !matches!(retry.effect, ra::Effect::RemoveReplicaReply(_))
        {
            return Err("expected the interrupted removal retry".into());
        }
        Ok(retry)
    }

    pub fn supersede(&mut self, node: &Node, held: &[ActionId], command: u64) -> Result<()> {
        self.checked_retry(node, held, command)?;
        for _ in held {
            self.replies.pop_front();
        }
        Ok(())
    }

    /// An exited Idle's Add becomes obsolete at committed InDrop, not at
    /// submission and not when the later RAP removal reply is collected.
    pub fn retire_removed_add(&mut self, node: &Node, held: ActionId, command: u64) -> Result<()> {
        let Some((applied, operation)) = node.applied_intent else {
            return Ok(());
        };
        if applied != command {
            return Ok(());
        }
        let Some((id, add)) = self.replies.entries().next() else {
            return Err("missing held Add result".into());
        };
        let ra::Effect::AddReplicaReply(reply) = &add.effect else {
            return Err("expected held Add result".into());
        };
        let snapshot = node.snapshot(add.entity);
        if id != held
            || snapshot.fenced
            || operation <= add.operation
            || !snapshot.committed.is_some_and(|s| {
                s.remote_idle(&reply.replica.node)
                    .and_then(|idle| idle.removal.as_ref())
                    .is_some_and(|m| m.fm_operation == Some(operation))
            })
            || !eligibility::fm_obsolete(node, add)
        {
            return Err("held Add does not belong to the applied removal".into());
        }
        self.replies.pop_front();
        Ok(())
    }

    pub fn discard_peer(&mut self, peer: &NodeInstance) {
        self.peer_replies
            .retain(|reply| peer_target(&reply.effect) != Some(peer));
    }
    pub fn peer_command_error(&self) -> Option<&str> {
        self.peer_command_error.as_deref()
    }

    pub fn record_peer_command_error(&mut self, error: String) {
        self.peer_command_error = Some(error);
    }

    pub fn last_peer_reply(&self) -> Option<&CreateReplicaReply> {
        self.peer_last_reply.as_ref()
    }

    pub fn notification_pending(&self) -> Option<&ServiceTypeNotification> {
        self.notification_pending.as_ref()
    }

    pub fn report_pending(&self) -> Option<&ReplicaUp> {
        self.report_pending.as_ref()
    }

    pub fn peer_commands(&self) -> &[u64] {
        &self.peer_commands
    }

    pub fn acknowledgements(&self) -> &[(u64, SemanticAck)] {
        &self.acknowledgements
    }

    pub fn peer_replies(&self) -> &VecDeque<ra::Dispatched> {
        &self.peer_replies
    }

    pub fn replies(&self) -> &VecDeque<ra::Dispatched> {
        &self.replies
    }

    pub fn fm_replies(&self) -> impl Iterator<Item = (ActionId, &ra::Dispatched)> {
        self.replies.entries()
    }

    pub fn sole_fm_reply(&self, expected: ActionId) -> Result<&ra::Dispatched> {
        if self.replies.len() != 1 || self.replies.front_id() != Some(expected) {
            return Err("missing or ambiguous held result".into());
        }
        Ok(&self.replies[0])
    }

    /// Retained outbound actions in original Node handoff order, not send eligibility.
    pub fn pending_actions(&self) -> Vec<PendingAction> {
        let mut actions: Vec<_> = self
            .replies
            .pending()
            .chain(self.peer_replies.pending())
            .chain(
                self.escrow
                    .iter()
                    .filter(|item| !item.sent)
                    .filter_map(|item| PendingAction::describe(item.id, &item.original)),
            )
            .collect();
        actions.sort_unstable_by_key(|action| action.id);
        actions
    }

    pub fn retained_effects(&self) -> impl Iterator<Item = &ra::Dispatched> {
        self.escrow.iter().map(|item| &item.original)
    }

    pub fn report_retry_submitted(&self) -> bool {
        self.escrow.iter().any(|item| {
            matches!(item.original.effect, ra::Effect::RequestReportRetry)
                && item.submitted.is_some()
        })
    }

    pub fn track_peer_command(&mut self, id: u64) -> Result<()> {
        if self.peer_commands.len() == SLOTS {
            return Err("peer command observation capacity".into());
        }
        self.peer_commands.push(id);
        Ok(())
    }

    pub fn track_acknowledgement(&mut self, acknowledgement: (u64, SemanticAck)) -> Result<()> {
        if self.acknowledgements.len() == SLOTS {
            return Err("semantic acknowledgement observation capacity".into());
        }
        self.acknowledgements.push(acknowledgement);
        Ok(())
    }

    #[cfg(feature = "qualification")]
    pub fn qualification_report_retry(&mut self) -> Result<&mut Escrow> {
        let mut owners = self
            .escrow
            .iter_mut()
            .filter(|item| matches!(item.original.effect, ra::Effect::RequestReportRetry));
        let owner = owners
            .next()
            .ok_or("report retry owner disappeared before semantic clearance")?;
        if owners.next().is_some() {
            return Err("more than one current report retry owner".into());
        }
        Ok(owner)
    }

    #[cfg(feature = "qualification")]
    pub fn qualification_take_peer_reply(&mut self) -> Option<ra::Dispatched> {
        self.peer_replies.pop_front()
    }

    pub fn ordinary_fm_room(&self, node: &Node) -> bool {
        // Leave a peer turn and a local completion even under sustained FM input.
        self.replies.len() + node.control_load() < SLOTS - 2
    }

    pub fn peer_room(&self, node: &Node) -> bool {
        self.peer_commands.len() < SLOTS
            && self.peer_replies.len() + node.control_load() < SLOTS - 1
    }

    pub fn capture(&mut self, node: &mut Node, retired_peers: &[NodeInstance], now: Instant) {
        // Reserve only the next destination. Never skip an untransferable head.
        while let Some((id, receipt)) = node.front_receipt() {
            let destination = match receipt.disposition {
                LocalDisposition::LocalResponse => {
                    PendingAction::describe(id, &receipt.dispatch).map(|action| action.destination)
                }
                _ => None,
            };
            match destination {
                Some(Destination::Peer(peer)) if !retired_peers.contains(&peer) => {
                    if self.peer_replies.len() == SLOTS {
                        break;
                    }
                    let dispatch = node.pop_receipt().dispatch;
                    if let ra::Effect::PeerCreateReplicaReply { body, .. } = &dispatch.effect {
                        self.peer_last_reply = Some((**body).clone());
                    }
                    self.peer_replies.push(id, dispatch);
                }
                Some(Destination::Manager(ManagerId::Fm)) => {
                    if self.replies.len() == SLOTS {
                        break;
                    }
                    self.replies.push(id, node.pop_receipt().dispatch);
                }
                Some(Destination::Manager(ManagerId::Fmm)) => {
                    unreachable!("ordinary FM replies only")
                }
                _ => {
                    node.pop_receipt();
                }
            }
        }
        for (id, dispatch) in node.take_ordered_external(SLOTS - self.escrow.len()) {
            if matches!(dispatch.effect, ra::Effect::RequestReportRetry)
                && self.escrow.iter().any(|item| {
                    item.original.entity == dispatch.entity
                        && matches!(item.original.effect, ra::Effect::RequestReportRetry)
                })
            {
                continue; // The retained current-stage owner also owns this retry request.
            }
            let delay = match &dispatch.effect {
                ra::Effect::RequestServiceTypeWork { after_ticks, .. }
                | ra::Effect::ArmServiceTypeRetry { after_ticks, .. }
                | ra::Effect::ArmNodeDeactivationCheck { after_ticks, .. } => ticks(*after_ticks),
                ra::Effect::RequestReportRetry
                    if node
                        .snapshot(dispatch.entity)
                        .committed
                        .is_some_and(|s| s.fm_primary || s.peer_terminal_report()) =>
                {
                    Duration::ZERO
                }
                ra::Effect::RequestReportRetry => REPORT_RETRY,
                _ => Duration::ZERO,
            };
            self.escrow.push_back(Escrow {
                id,
                original: dispatch,
                due: now + delay,
                submitted: None,
                sent: false,
            });
        }
    }
    pub fn commands(&mut self, node: &mut Node, now: Instant) -> Result<()> {
        // The Node transfers the entire batch. Settle later receipts even on error.
        let mut first_error = None;
        for receipt in node.take_command_receipts() {
            if let Some(index) = self.peer_commands.iter().position(|id| *id == receipt.id) {
                self.peer_commands.remove(index);
                if let Err(error) = receipt.result {
                    self.peer_command_error = Some(err(error));
                }
                continue;
            }
            let applied = matches!(receipt.result, Ok(ra::Disposition::Applied));
            let failed = receipt.result.is_err();
            if let Err(error) = receipt.result {
                first_error.get_or_insert(error);
            }
            if self.status_capture == Some(receipt.id) {
                self.status_capture = None;
                if failed {
                    self.status_requested = true;
                } else {
                    self.status_last_start = Some(now);
                }
            }
            if self.status_cleanup_command == Some(receipt.id) {
                self.status_cleanup_command = None;
            }
            if let Some(index) = self
                .acknowledgements
                .iter()
                .position(|(id, _)| *id == receipt.id)
            {
                let (_, acknowledgement) = self.acknowledgements.remove(index);
                if applied {
                    match acknowledgement {
                        SemanticAck::Notification(body) => {
                            if let Some(pending) = &mut self.notification_pending {
                                pending.infos.0.retain(|info| {
                                    !body.infos.0.iter().any(|ack| info.matches_notification_ack(ack))
                                });
                                if pending.infos.0.is_empty() {
                                    self.notification_pending = None;
                                }
                            }
                        }
                        SemanticAck::Report(body) => {
                            if self.report_pending.as_ref().is_some_and(|pending| {
                                let sent = pending.dropped.0.first().or_else(|| pending.replicas.0.first());
                                let ack = body.dropped.0.first().or_else(|| body.replicas.0.first());
                                matches!((sent, ack), (Some(sent), Some(ack)) if sent.unit.id == ack.unit.id)
                            }) && body
                                    .dropped
                                    .0
                                    .first()
                                    .or_else(|| body.replicas.0.first())
                                    .is_some_and(|info| report_cleared(node, info.unit.id.guid.0))
                            {
                                self.report_pending = None;
                            }
                        }
                    }
                }
            }
            if let Some(index) = self
                .escrow
                .iter()
                .position(|item| item.submitted == Some(receipt.id))
            {
                let item = &mut self.escrow[index];
                if matches!(item.original.effect, ra::Effect::RequestReportRetry) {
                    if applied {
                        // Keep this pass in flight until its report dispatch is
                        // sent or superseded; the receipt is not a semantic ACK.
                        item.sent = true;
                    } else {
                        item.submitted = None;
                        item.due = now + report_retry(node, item.original.entity);
                    }
                } else if failed {
                    item.submitted = None;
                } else {
                    self.escrow.remove(index);
                }
            }
        }
        first_error.map_or(Ok(()), |error| Err(err(error)))
    }
    fn finish_report_pass(&mut self, entity: ra::EntityId, now: Instant, delay: Duration) {
        if let Some(item) = self.escrow.iter_mut().find(|item| {
            item.original.entity == entity
                && matches!(item.original.effect, ra::Effect::RequestReportRetry)
        }) {
            item.submitted = None;
            item.sent = false;
            item.due = now + delay;
        }
    }
    fn retire_reports(&mut self, node: &Node) {
        self.escrow.retain(|item| {
            !matches!(item.original.effect, ra::Effect::RequestReportRetry)
                || (item.submitted.is_some() && !item.sent)
                || !report_cleared(node, item.original.entity)
        });
        if self.report_pending.as_ref().is_some_and(|body| {
            body.dropped
                .0
                .first()
                .or_else(|| body.replicas.0.first())
                .is_some_and(|info| report_cleared(node, info.unit.id.guid.0))
        }) {
            self.report_pending = None;
        }
    }
    pub fn advance_timers(
        &mut self,
        node: &mut Node,
        now: Instant,
        fm_available: bool,
    ) -> Result<()> {
        self.retire_reports(node);
        self.escrow.retain(|item| {
            !matches!(item.original.effect, ra::Effect::ArmNodeDeactivationCheck { sequence, .. }
                if item.submitted.is_none() && node.pending_node_deactivation() != Some(sequence))
        });
        if !node.has_service_type_status() {
            self.status_due = None;
            self.status_requested = false;
        }
        let cleanup_interval = ticks(
            node.native_config()
                .node(ra::NodeProperty::StatusCleanupIntervalTicks),
        )
        .max(Duration::from_nanos(100));
        let cleanup_due = self
            .status_cleanup_due
            .get_or_insert(now + cleanup_interval);
        if *cleanup_due <= now && self.status_cleanup_command.is_none() {
            self.status_cleanup_command =
                Some(node.fm_work(FmWork::CleanupTypeStatus).map_err(err)?);
            *cleanup_due = now + cleanup_interval;
        }
        let minimum = ticks(
            node.native_config()
                .node(ra::NodeProperty::StatusNodeIntervalTicks),
        );
        if (self.status_requested || self.status_due.is_some_and(|due| due <= now))
            && self
                .status_last_start
                .is_none_or(|start| now >= start + minimum)
            && self.status_capture.is_none()
            && fm_available
        {
            self.status_capture = Some(node.fm_work(FmWork::CaptureTypeStatus).map_err(err)?);
            self.status_requested = false;
            self.status_due = None;
        }
        Ok(())
    }
    fn cancel_service_retry(&mut self) {
        let Some((index, timer)) = self
            .escrow
            .iter()
            .enumerate()
            .find_map(|(i, item)| match item.original.effect {
                ra::Effect::CancelServiceTypeRetry { timer } => Some((i, timer)),
                _ => None,
            })
        else {
            return;
        };
        self.escrow.remove(index);
        // Cancellation does not acknowledge an outstanding notification.
        if let Some(armed) = self.escrow.iter().position(|item| {
            matches!(item.original.effect, ra::Effect::ArmServiceTypeRetry { timer: id, .. } if id == timer)
                && item.submitted.is_none()
        }) {
            self.escrow.remove(armed);
        }
    }

    fn submit(&mut self, node: &mut Node, index: usize, work: FmWork) -> Result<()> {
        match node.fm_work(work) {
            Ok(id) => self.escrow[index].submitted = Some(id),
            Err(crate::local::Error::Capacity) => {}
            Err(error) => return Err(err(error)),
        }
        Ok(())
    }

    /// Perform at most one due unit of work, leaving any send owned until written.
    pub fn advance_work(
        &mut self,
        node: &mut Node,
        now: Instant,
        fm_available: bool,
    ) -> Result<Option<(ActionId, &ra::Effect)>> {
        let index = self.select_work(node, now, fm_available, true)?;
        Ok(index.map(|i| (self.escrow[i].id, &self.escrow[i].original.effect)))
    }

    pub fn advance_local(
        &mut self,
        node: &mut Node,
        now: Instant,
        fm_available: bool,
        capture_status: bool,
    ) -> Result<()> {
        self.advance_timers(node, now, capture_status)?;
        self.select_work(node, now, fm_available, false)?;
        Ok(())
    }

    fn report_blocked(&self, entity: ra::EntityId) -> bool {
        self.escrow.iter().any(|item| {
            item.original.entity == entity
                && matches!(item.original.effect, ra::Effect::RequestReportRetry)
                && item.submitted.is_some()
                && !item.sent
        })
    }

    pub fn offers(&self, node: &Node, now: Instant) -> Vec<PendingAction> {
        let mut offers = Vec::with_capacity(3);
        for (queue, obsolete) in [
            (
                &self.replies,
                eligibility::fm_obsolete as fn(&Node, &ra::Dispatched) -> bool,
            ),
            (&self.peer_replies, eligibility::peer_obsolete),
        ] {
            if queue.front().is_some_and(|head| !obsolete(node, head)) {
                offers.extend(queue.pending().take(1));
            }
        }
        if let Some(action) = self.escrow.iter().find_map(|item| {
            if item.submitted.is_some() || item.sent || item.due > now {
                return None;
            }
            if let ra::Effect::ReplicaUp(body) = &item.original.effect {
                let entity = item.original.entity;
                if node.pending_commands() != 0
                    || self.report_blocked(entity)
                    || !current_report(node, entity, body)
                {
                    return None;
                }
            }
            PendingAction::describe(item.id, &item.original)
        }) {
            offers.push(action);
        }
        offers.sort_unstable_by_key(|action| action.id);
        offers
    }

    pub fn claim(&self, node: &Node, id: ActionId, now: Instant) -> Result<&ra::Effect> {
        if !self.offers(node, now).iter().any(|offer| offer.id == id) {
            return Err("action is not eligible".into());
        }
        if self.replies.front_id() == Some(id) {
            return Ok(&self.replies[0].effect);
        }
        if self.peer_replies.front_id() == Some(id) {
            return Ok(&self.peer_replies[0].effect);
        }
        self.escrow
            .iter()
            .find(|item| item.id == id)
            .map(|item| &item.original.effect)
            .ok_or_else(|| "unknown action".into())
    }

    pub fn reserve_delivery(&mut self, id: ActionId) -> Result<Reservation> {
        let Some(item) = self.escrow.iter().find(|item| item.id == id) else {
            return Ok(Reservation::None);
        };
        match &item.original.effect {
            ra::Effect::ServiceTypeWorkCaptured {
                body: Some(body), ..
            } => match &self.notification_pending {
                Some(prior) if prior != body.as_ref() => {
                    Err("unsupported replaced notification remains semantically pending".into())
                }
                Some(_) => Ok(Reservation::None),
                None => {
                    self.notification_pending = Some((**body).clone());
                    Ok(Reservation::Notification)
                }
            },
            ra::Effect::ReplicaUp(body) => Ok(Reservation::Report(
                self.report_pending.replace((**body).clone()).map(Box::new),
            )),
            _ => Ok(Reservation::None),
        }
    }

    pub fn not_submitted(&mut self, reservation: Reservation) {
        match reservation {
            Reservation::Notification => self.notification_pending = None,
            Reservation::Report(prior) => self.report_pending = prior.map(|body| *body),
            Reservation::None => {}
        }
    }

    fn select_work(
        &mut self,
        node: &mut Node,
        now: Instant,
        fm_available: bool,
        allow_send: bool,
    ) -> Result<Option<usize>> {
        self.cancel_service_retry();
        for index in 0..self.escrow.len() {
            let item = &self.escrow[index];
            if item.submitted.is_some() || item.due > now {
                continue;
            }
            let entity = item.original.entity;
            let work = match &item.original.effect {
                ra::Effect::ServiceTypeStatusWork => {
                    self.status_requested = true;
                    self.escrow.remove(index);
                    return Ok(None);
                }
                ra::Effect::ServiceTypeStatus { .. } | ra::Effect::ReportLoad(_) => {
                    if !fm_available || !allow_send {
                        continue;
                    }
                    return Ok(Some(index));
                }
                ra::Effect::ArmNodeDeactivationCheck { sequence, .. } => {
                    FmWork::CheckNodeDeactivation(*sequence)
                }
                ra::Effect::RequestServiceTypeWork { work, .. } => {
                    FmWork::CaptureServiceTypeWork(*work)
                }
                ra::Effect::ArmServiceTypeRetry { timer, after_ticks } => {
                    if *after_ticks == i64::MAX {
                        continue;
                    }
                    FmWork::ServiceTypeRetryTimer(*timer)
                }
                ra::Effect::RequestReportRetry => {
                    if !fm_available {
                        continue;
                    }
                    FmWork::RetryReport(PartitionId {
                        guid: fubst::serde::Guid(entity),
                    })
                }
                ra::Effect::ServiceTypeWorkCaptured { body: Some(_), .. } if !item.sent => {
                    if !fm_available || !allow_send {
                        continue;
                    }
                    return Ok(Some(index));
                }
                ra::Effect::ServiceTypeWorkCaptured { work, .. } => {
                    FmWork::CompleteServiceTypeWork(*work)
                }
                ra::Effect::ReplicaUp(body) => {
                    let snapshot = node.snapshot(entity);
                    if node.pending_commands() != 0
                        || snapshot.fenced
                        || snapshot.committed.is_none()
                    {
                        continue;
                    }
                    if !current_report(node, entity, body) {
                        self.escrow.remove(index);
                        self.finish_report_pass(entity, now, Duration::ZERO);
                        return Ok(None);
                    }
                    if !allow_send || !fm_available || self.report_blocked(entity) {
                        continue;
                    }
                    return Ok(Some(index));
                }
                ra::Effect::StatefulClosePending { body, .. }
                | ra::Effect::StatefulDroppedPending(body) => {
                    let snapshot = node.snapshot(entity);
                    if !snapshot.fenced
                        && snapshot.committed.is_some_and(|state| {
                            state.local_deleted
                                && state.phase == ra::Phase::Closed
                                && state.body.unit == body.unit
                                && state.body.replica.id == body.replica.id
                                && state.body.replica.instance == body.replica.instance
                        })
                    {
                        self.escrow.remove(index);
                        return Ok(None);
                    }
                    continue;
                }
                _ => continue,
            };
            self.submit(node, index, work)?;
            return Ok(None);
        }
        Ok(None)
    }

    pub fn written(&mut self, node: &mut Node, id: ActionId, now: Instant) -> Result<()> {
        for replies in [&mut self.peer_replies, &mut self.replies] {
            if replies.front_id() == Some(id) {
                replies.pop_front();
                return Ok(());
            }
        }
        let index = self
            .escrow
            .iter()
            .position(|item| item.id == id && !item.sent)
            .ok_or("write completion has no original action")?;
        let item = &mut self.escrow[index];
        match item.original.effect {
            ra::Effect::ServiceTypeStatus { .. } => {
                self.status_due = Some(
                    now + ticks(
                        node.native_config()
                            .node(ra::NodeProperty::StatusRetryIntervalTicks),
                    )
                    .max(Duration::from_nanos(100)),
                );
            }
            ra::Effect::ReportLoad(_) => {}
            ra::Effect::ServiceTypeWorkCaptured {
                work,
                body: Some(_),
            } => {
                item.sent = true;
                return self.submit(node, index, FmWork::CompleteServiceTypeWork(work));
            }
            ra::Effect::ReplicaUp(_) => {
                let entity = item.original.entity;
                self.finish_report_pass(entity, now, report_retry(node, entity));
            }
            _ => return Err("write completion for non-send work".into()),
        }
        self.escrow.remove(index);
        Ok(())
    }

    pub fn pending(&self) -> usize {
        self.escrow.len()
            + self.replies.len()
            + self.peer_replies.len()
            + self.peer_commands.len()
            + self.acknowledgements.len()
            + usize::from(self.status_capture.is_some())
            + usize::from(self.status_cleanup_command.is_some())
    }
    pub fn semantic_pending(&self) -> usize {
        self.notification_pending
            .as_ref()
            .map_or(0, |body| body.infos.0.len())
            + usize::from(self.report_pending.is_some())
            + usize::from(self.status_due.is_some() || self.status_requested)
    }
    pub fn replica_drained(&self, node: &Node) -> bool {
        let replica_work = |dispatch: &ra::Dispatched| dispatch.effect.is_replica_reporting();
        self.replies.is_empty()
            && node.control_receipts().1 == 0
            && self.report_pending.is_none()
            && !self
                .acknowledgements
                .iter()
                .any(|(_, ack)| matches!(ack, SemanticAck::Report(_)))
            && !self.escrow.iter().any(|item| replica_work(&item.original))
            && !node.external_pending().iter().any(replica_work)
    }
}
