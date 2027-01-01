//! Caller-driven configured transport. The host selects routes, not payloads.
mod bindings;
mod incoming;
mod logical;
#[cfg(test)]
mod tests;

use super::{
    dispatch::{ActionId, Core, Destination, ManagerId, PendingAction, Reservation},
    err,
    ingress::Ingress,
    wire::{self, Incoming, Link, Role},
    Attempt, AttemptWrite, LfumUploadState, Result, Write,
};
use crate::local::{self, Node, ReplicaHostReplacement};
use bindings::{Binding, Handover};
pub use bindings::{BindingId, PeerReplacementError, RebindPermit};
use fube_ra::{entity as ra, protocol::*};
pub use logical::{LogicalNode, RouteEvent, RoutePhase};
use std::{
    collections::VecDeque,
    future::{poll_fn, Future},
    path::Path,
    pin::Pin,
    time::Duration,
};
use tokio::time::Instant;

/// On refusal the caller retains the original Node for cleanup.
pub struct AttachError {
    pub node: Box<Node>,
    pub reason: String,
}

impl std::fmt::Debug for AttachError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("AttachError").field(&self.reason).finish()
    }
}

pub enum Admission {
    Accepted,
    /// Retry this exact input before reading another frame from the binding.
    Retained(Box<Incoming>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum ControlEvent {
    Written(ActionId),
    NotSubmitted(ActionId),
    WriteFailed {
        action: ActionId,
        binding: BindingId,
        error: String,
    },
    Closed(BindingId),
    ProposalApplied,
    GenerationReply,
    Upload(u64),
}

/// Borrowed Hosting observations, not replica readiness or proof of cleanup.
#[non_exhaustive]
pub struct LocalStatus<'a> {
    pub runtime_root: Option<&'a Path>,
    pub package_registered: bool,
    pub host_replacement_count: usize,
    /// Bounded suffix of the lifetime count, oldest first.
    pub host_replacements: &'a [ReplicaHostReplacement],
    /// Excludes completed command receipts and dispatch obligations.
    pub pending_commands: usize,
}

/// One collected FM response. Equality is not eligibility or proof of delivery.
pub struct FmReplyRef<'a> {
    id: ActionId,
    dispatch: &'a ra::Dispatched,
}

impl FmReplyRef<'_> {
    pub fn action(&self) -> PendingAction {
        PendingAction::describe(self.id, self.dispatch).expect("classified FM response")
    }

    pub fn entity(&self) -> ra::EntityId {
        self.dispatch.entity
    }

    pub fn matches_add_replica(&self, expected: &AddReplicaReply) -> bool {
        matches!(&self.dispatch.effect, ra::Effect::AddReplicaReply(body) if body == expected)
    }

    pub fn matches_remove_replica(&self, expected: &RemoveReplicaReply) -> bool {
        matches!(&self.dispatch.effect, ra::Effect::RemoveReplicaReply(body) if body == expected)
    }

    pub fn matches_reconfiguration(&self, expected: &ConfigurationReply) -> bool {
        matches!(&self.dispatch.effect, ra::Effect::DoReconfigurationReply(body) if body == expected)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct PendingWork {
    pub actions: Vec<PendingAction>,
    pub command_receipts: usize,
    pub effect_receipts: usize,
    pub external: usize,
    pub executing: bool,
    pub tracked: usize,
    pub semantic: usize,
    pub in_flight: Option<ActionId>,
    pub uncertain: Vec<ActionId>,
    pub closing: usize,
    pub generation_exchanges: usize,
    pub uploads: usize,
    pub held_replies: usize,
    pub drained: bool,
}

struct Delivery {
    action: ActionId,
    binding: BindingId,
    until: Instant,
    reservation: Option<Reservation>,
    write: AttemptWrite,
}

type PreparedProposal = (
    GenerationHeader,
    wire::DeferredReply<GenerationProposalReply>,
);
type Proposal = Pin<Box<dyn Future<Output = Result<PreparedProposal>> + Send>>;

/// Exclusive owner of a bootstrapped Node and its control obligations.
pub struct ControlledNode {
    node: Node,
    ingress: Ingress,
    description: NodeDescription,
    core: Core,
    fm: Binding,
    peers: Vec<Binding>,
    retired: Vec<NodeInstance>,
    handover: Handover,
    shutdown: Option<Instant>,
    delivery: Option<Delivery>,
    uploads: LfumUploadState,
    proposal: Option<Proposal>,
    responses: Vec<Write>,
    rejected: Option<FailoverUnitReply>,
    held: VecDeque<(BindingId, Incoming)>,
}

impl ControlledNode {
    /// Attach before ordinary RA work. Use the same placements already bound to the Node.
    pub fn new(
        node: Node,
        ingress: Ingress,
        description: NodeDescription,
        fm: &Link,
    ) -> std::result::Result<(Self, BindingId), AttachError> {
        let session = node.fm_session();
        let check = fm
            .check_binding(&ingress.local.node, &ingress.fm, Role::Node)
            .and_then(|_| {
                if session.source != ingress.fm
                    || session.generation != fm.generation().number
                    || !node.control_topology(&ingress.local.node, &ingress.peers)
                    || !node.execution_quiescent()
                    || node.control_receipts() != (0, 0)
                    || !node.external_pending().is_empty()
                    || node.pending_lfum_uploads() != 0
                    || node.statistics().accepted != 0
                {
                    return Err(
                        "expected a fresh Node with the configured topology and FM session".into(),
                    );
                }
                Ok(())
            });
        if let Err(reason) = check {
            return Err(AttachError {
                node: Box::new(node),
                reason,
            });
        }
        let fm = Binding::new(fm.clone());
        let id = fm.id;
        Ok((
            Self {
                node,
                ingress,
                description,
                core: Core::default(),
                fm,
                peers: vec![],
                retired: Vec::with_capacity(64),
                handover: Handover::Active,
                shutdown: None,
                delivery: None,
                uploads: LfumUploadState::default(),
                proposal: None,
                responses: vec![],
                rejected: None,
                held: VecDeque::new(),
            },
            id,
        ))
    }

    /// Advance local execution only. Collect receipts before evaluating handover.
    pub fn drive(&mut self) -> Result<()> {
        self.node.drive().map_err(err)
    }

    /// Transfer available receipts without scheduling new work or starting writes.
    pub fn collect(&mut self, now: Instant) -> Result<()> {
        self.core.capture(&mut self.node, &self.retired, now);
        self.core.commands(&mut self.node, now)
    }

    /// FIFO including deferred, in-flight and uncertain responses. Check `pending`
    /// separately for uncollected receipts and delivery state by action ID.
    pub fn pending_fm_replies(&self) -> impl Iterator<Item = FmReplyRef<'_>> {
        self.core
            .fm_replies()
            .map(|(id, dispatch)| FmReplyRef { id, dispatch })
    }

    pub fn pending(&self) -> PendingWork {
        let (command_receipts, effect_receipts) = self.node.control_receipts();
        PendingWork {
            actions: self.core.pending_actions(),
            command_receipts,
            effect_receipts,
            executing: !self.node.execution_quiescent(),
            external: self.node.external_pending().len(),
            tracked: self.core.pending(),
            semantic: self.core.semantic_pending(),
            in_flight: self.delivery.as_ref().map(|send| send.action),
            uncertain: self.bindings().filter_map(|b| b.uncertain).collect(),
            closing: self.bindings().filter(|binding| binding.closing()).count(),
            generation_exchanges: self.responses.len() + usize::from(self.proposal.is_some()),
            uploads: self.node.pending_lfum_uploads(),
            held_replies: self.held.len(),
            drained: self.drained(false),
        }
    }

    /// Schedule eligible local timers and inventory requests. Poll `next_event` for I/O.
    pub fn advance(&mut self, now: Instant) -> Result<()> {
        if self.shutdown.is_some_and(|until| now >= until) {
            return Err("control shutdown deadline expired".into());
        }
        if self.fm.live() && !self.fm_uncertain() {
            self.uploads
                .advance(&self.node, &self.description, Some(&self.fm.link), now)?;
        }
        if self.delivery.is_some()
            || (self.fm_uncertain() && !matches!(self.handover, Handover::LogicalPaused))
        {
            return Ok(());
        }
        if self.handover.ordinary() {
            self.core.fm_reply(&self.node);
        }
        if self.handover.peers_allowed() {
            if self.peers.iter().all(|p| p.uncertain.is_none()) {
                self.core.peer_reply(&self.node);
            }
            self.release_held()?;
        }
        let available = self.fm_available();
        self.core.advance_local(
            &mut self.node,
            now,
            available,
            available && matches!(self.handover, Handover::Active) && self.shutdown.is_none(),
        )
    }

    /// Only native-eligible heads are exposed. Route authorization is checked at claim.
    pub fn offers(&self) -> Vec<PendingAction> {
        if self.delivery.is_some()
            || !self.handover.peers_allowed()
            || (self.fm_uncertain() && !matches!(self.handover, Handover::LogicalPaused))
            || self.shutdown.is_some_and(|until| Instant::now() >= until)
        {
            return vec![];
        }
        let mut offers = self.core.offers(&self.node, Instant::now());
        offers.retain(|action| match &action.destination {
            Destination::Manager(ManagerId::Fm) => self.fm_available(),
            Destination::Manager(ManagerId::Fmm) => false,
            Destination::Peer(peer) => !self
                .peers
                .iter()
                .any(|p| p.link.remote() == peer && p.uncertain.is_some()),
        });
        offers
    }

    /// Reserve the sole ordinary send on one exact route. No I/O until `next_event`.
    pub fn start_send(&mut self, id: ActionId, binding: BindingId, until: Instant) -> Result<()> {
        let now = Instant::now();
        let until = self.shutdown.map_or(until, |limit| until.min(limit));
        let until = match self.handover {
            Handover::Draining(deadline) => until.min(deadline),
            _ => until,
        };
        if until <= now {
            return Err("send deadline expired".into());
        }
        let action = self
            .offers()
            .into_iter()
            .find(|offer| offer.id == id)
            .ok_or("action is not available")?;
        let attempt = match action.destination {
            Destination::Manager(ManagerId::Fm) if self.fm.id == binding => Attempt::fm(
                id,
                self.core.claim(&self.node, id, now)?,
                &self.fm.link,
                until,
            )?,
            Destination::Peer(target) => {
                let route = self
                    .peers
                    .iter()
                    .find(|route| {
                        route.id == binding && route.live() && route.link.remote() == &target
                    })
                    .ok_or("wrong peer binding")?;
                let generation = GenerationHeader {
                    number: self.node.generation_state().send,
                    for_fm_replica: false,
                };
                route.link.advance_generation(&generation);
                Attempt::peer(
                    id,
                    self.core.claim(&self.node, id, now)?,
                    &route.link,
                    &target,
                    generation,
                    until,
                )?
            }
            _ => return Err("wrong FM binding".into()),
        };
        self.delivery = Some(Delivery {
            action: id,
            binding,
            until,
            reservation: None,
            write: attempt.write.into_inner(),
        });
        Ok(())
    }

    /// Dropping this waiter never drops an owned send, exchange or closure.
    pub async fn next_event(&mut self) -> Result<ControlEvent> {
        // Before the first poll we can prove non-submission. Afterwards even
        // a timeout may leave the driver completing a committed write.
        if let Some(send) = self
            .delivery
            .as_ref()
            .filter(|send| send.reservation.is_none())
        {
            let id = send.action;
            let now = Instant::now();
            if now >= send.until
                || self.shutdown.is_some_and(|end| now >= end)
                || !self.handover.peers_allowed()
                || (send.binding == self.fm.id && !self.fm_available())
                || !self.bindings().any(|b| b.id == send.binding && b.live())
                || self.core.claim(&self.node, id, now).is_err()
            {
                self.delivery = None;
                return Ok(ControlEvent::NotSubmitted(id));
            }
            match self.core.reserve_delivery(id) {
                Ok(reservation) => self.delivery.as_mut().unwrap().reservation = Some(reservation),
                Err(error) => {
                    self.delivery = None;
                    return Err(error);
                }
            }
        }
        let fm_io = !matches!(self.handover, Handover::LogicalPaused) || self.fm.live();
        tokio::select! {
            biased;
            result = async { self.delivery.as_mut().unwrap().write.as_mut().await }, if self.delivery.is_some() => {
                let Delivery { action, binding, reservation, .. } = self.delivery.take().unwrap();
                if let Err(super::WriteFailure { error, submitted }) = result {
                    if !submitted {
                        self.core.not_submitted(reservation.expect("reserved delivery"));
                        return Err(error);
                    }
                    let route = std::iter::once(&mut self.fm).chain(&mut self.peers)
                        .find(|route| route.id == binding).expect("active binding");
                    route.uncertain = Some(action);
                    route.link.retire();
                    return Ok(ControlEvent::WriteFailed { action, binding, error });
                }
                self.core.written(&mut self.node, action, Instant::now())?;
                Ok(ControlEvent::Written(action))
            }
            result = async { self.proposal.as_mut().unwrap().as_mut().await }, if fm_io && self.proposal.is_some() => {
                self.proposal = None;
                self.finish_proposal(result?)
            }
            result = poll_fn(|cx| {
                for (i, response) in self.responses.iter_mut().enumerate() {
                    if let std::task::Poll::Ready(result) = response.as_mut().poll(cx) {
                        return std::task::Poll::Ready((i, result));
                    }
                }
                std::task::Poll::Pending
            }), if fm_io => {
                drop(self.responses.swap_remove(result.0));
                result.1?;
                Ok(ControlEvent::GenerationReply)
            }
            result = self.uploads.receive(), if fm_io => {
                let id = result.0;
                let logical = matches!(self.handover, Handover::LogicalPaused);
                if logical {
                    self.fm.link.check_binding(&self.ingress.local.node, &self.ingress.fm, Role::Node)?;
                }
                self.uploads.settle(self.node.executor(), result, Instant::now(), logical)?;
                Ok(ControlEvent::Upload(id))
            }
            result = bindings::closed(&mut self.fm, &mut self.peers) => {
                let id = result?;
                // Fenced input cannot follow a replacement link or acknowledge activation.
                self.held.retain(|(binding, _)| *binding != id);
                Ok(ControlEvent::Closed(id))
            }
        }
    }

    pub fn fm_session(&self) -> ra::FmSession {
        self.node.fm_session()
    }
    pub fn generation_state(&self) -> ra::GenerationState {
        self.node.generation_state()
    }
    /// Host authority update under the RA admission lock. Do not block or reenter.
    pub fn with_generation_state<T>(
        &self,
        apply: impl FnOnce(&ra::GenerationState) -> ra::Result<T>,
    ) -> Result<T> {
        self.node.with_generation_state(apply).map_err(err)
    }
    pub fn snapshot(&self) -> ra::Snapshot {
        self.node.snapshot(self.ingress.partition.guid.0)
    }
    pub fn local_status(&self) -> LocalStatus<'_> {
        LocalStatus {
            runtime_root: self.node.activation().root(),
            package_registered: self.node.package_registration().registered,
            host_replacement_count: self.node.host_replacement_count(),
            host_replacements: self.node.host_replacements(),
            pending_commands: self.node.pending_commands(),
        }
    }
    pub fn process_status(&self) -> Option<fube_hosting::local::ProcessStatus> {
        self.node.activation().process_status()
    }

    pub fn instance_disposal(&self) -> Option<local::InstanceDisposal> {
        self.node.instance_disposal()
    }
    /// Snapshot the bounded output of the owned application, without exposing its lease.
    pub fn application_logs(&self) -> Vec<String> {
        self.node.activation().logs()
    }
    pub fn cleanup_status(&self) -> fube_hosting::local::CleanupStatus {
        self.node.activation().cleanup_status()
    }
    pub fn peer_command_error(&self) -> Option<&str> {
        self.core.peer_command_error()
    }
    pub fn rejected_change_configuration_reply(&self) -> Option<&FailoverUnitReply> {
        self.rejected.as_ref()
    }
    pub fn start(
        &mut self,
        package: &Path,
        application: &str,
        parameters: &[(String, String)],
    ) -> Result<()> {
        self.node
            .start(package, application, parameters)
            .map_err(err)
    }
    pub fn begin_shutdown(&mut self, until: Instant) {
        self.shutdown = Some(self.shutdown.map_or(until, |prior| prior.min(until)));
    }
    /// Irreversibly withdraw local activation authority, including queued
    /// replacements. The host must stop new input and dispatch and drive cleanup.
    pub fn fence_failure(&mut self) {
        self.node.fence_failure();
    }
    pub fn close(&mut self, mode: ra::CloseMode) -> Result<u64> {
        self.node
            .close(self.ingress.partition.clone(), mode)
            .map_err(err)
    }
    pub fn terminate(&mut self) -> Result<bool> {
        match self.node.terminate() {
            Err(crate::local::Error::Activation(fube_hosting::local::LocalError::Busy)) => {
                Ok(false)
            }
            result => result.map_err(err),
        }
    }
    pub async fn close_executor(&self, budget: Duration) -> Result<()> {
        self.node.close_executor(budget).await.map_err(err)
    }
    /// Only a refusal before RA close starts is retryable. Success covers
    /// the executor alone, not the store, links or outstanding FM work.
    pub async fn try_close_executor(&mut self, budget: Duration) -> Result<bool> {
        match self.node.close_executor(budget).await {
            Err(local::Error::Busy) => Ok(false),
            result => result.map(|()| true).map_err(err),
        }
    }
}
