//! Opt-in ordinary FM routing. Only a fresh attachment can select this profile.
use super::*;
use crate::control::ingress::Placement;
use std::net::SocketAddr;
use std::sync::Arc;

mod replay;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoutePhase {
    Active,
    Disconnected,
    Connecting,
    Negotiating,
    Uploading,
    Reconciling,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RouteEvent {
    Control(ControlEvent),
    Connected(BindingId),
    /// The frame is owned, not necessarily applied. `drive` retries backpressure.
    Received(BindingId),
    /// A completed dial was no longer authorized. Await `ControlEvent::Closed`.
    Fenced(BindingId),
}

type Io<T> = Pin<Box<dyn Future<Output = Result<T>> + Send>>;

struct Dial {
    id: BindingId,
    target: ra::FmSession,
    connect: Io<Link>,
    started: bool,
    revoked: bool,
}

/// The host grants a route, not a replacement Node or permission to resend.
/// FM reads, including a single backpressured input, stay with this owner.
pub struct LogicalNode {
    pub(super) inner: ControlledNode,
    phase: RoutePhase,
    dial: Option<Dial>,
    until: Option<Instant>,
    read: Option<Io<Incoming>>,
    retained: Option<Box<Incoming>>,
    active_generation: GenerationNumber,
    recovery_peers: Vec<(BindingId, bool)>,
    redirect: Option<Arc<ra::EntityState>>,
    replay: Option<replay::Replay>,
    // A submitted removal may commit after its FM route has been revoked.
    pending_drop: Option<(ActionId, u64)>,
    interrupted_removal: Option<replay::InterruptedRemoval>,
}

impl LogicalNode {
    pub fn new(
        node: Node,
        ingress: Ingress,
        description: NodeDescription,
        fm: Link,
    ) -> std::result::Result<(Self, BindingId), AttachError> {
        let (inner, id) = ControlledNode::new(node, ingress, description, &fm)?;
        Ok((
            Self {
                active_generation: inner.fm_session().generation,
                recovery_peers: vec![],
                redirect: None,
                replay: None,
                pending_drop: None,
                interrupted_removal: None,
                inner,
                phase: RoutePhase::Active,
                dial: None,
                until: None,
                read: None,
                retained: None,
            },
            id,
        ))
    }

    pub fn control(&self) -> &ControlledNode {
        &self.inner
    }

    /// Start the application after attachment and peer registration.
    pub fn start(
        &mut self,
        package: &Path,
        application: &str,
        parameters: &[(String, String)],
    ) -> Result<()> {
        self.inner.start(package, application, parameters)
    }

    /// The shared dispatch snapshot alone does not account for route acquisition.
    pub fn pending(&self) -> PendingWork {
        let mut work = self.inner.pending();
        work.drained &=
            self.phase == RoutePhase::Active && self.inner.fm.live() && self.retained.is_none();
        work
    }

    pub fn route(&self) -> (BindingId, RoutePhase) {
        (
            self.dial.as_ref().map_or(self.inner.fm.id, |d| d.id),
            self.phase,
        )
    }

    fn check_target(&self, target: &ra::FmSession) -> Result<()> {
        let node = &self.inner.node;
        let current = node.fm_session();
        if target.source.instance == 0
            || target.source.id == [0; 16]
            || target.source.id == self.inner.ingress.local.node.id
            || self
                .inner
                .ingress
                .peers
                .iter()
                .any(|p| p.node.id == target.source.id)
            || target
                .generation
                .older_than(&node.generation_state().proposed)
            || (target != &current && !current.generation.older_than(&target.generation))
            || (node.pending_lfum_uploads() != 0 && target != &current)
        {
            return Err("stale or conflicting FM route".into());
        }
        node.check_candidate(target).map_err(err)
    }

    /// Start one bounded dial. The returned lifetime is also the revocation key.
    pub fn grant_fm(
        &mut self,
        previous: BindingId,
        target: ra::FmSession,
        address: SocketAddr,
        until: Instant,
    ) -> Result<BindingId> {
        if self.phase != RoutePhase::Disconnected
            || self.inner.fm.id != previous
            || !self.inner.fm.closed()
            || self.inner.fm_uncertain()
            || self
                .inner
                .delivery
                .as_ref()
                .is_some_and(|d| d.binding == previous)
            || self.inner.shutdown.is_some()
            || until <= Instant::now()
        {
            return Err("FM route requires a joined predecessor and settled attempts".into());
        }
        wire::endpoint(address)?;
        self.check_target(&target)?;
        let local = self.inner.ingress.local.node.clone();
        let remote = target.source.clone();
        let header = GenerationHeader {
            number: target.generation.clone(),
            for_fm_replica: false,
        };
        let id = BindingId::fresh();
        self.dial = Some(Dial {
            id,
            target,
            started: false,
            revoked: false,
            connect: Box::pin(async move {
                let session = wire::connect(address, Role::Node, until).await?;
                Link::new(session, local, remote, header)
            }),
        });
        self.until = Some(until);
        self.phase = RoutePhase::Connecting;
        Ok(id)
    }

    pub fn revoke_fm(&mut self, expected: BindingId, until: Instant) -> Result<()> {
        if expected != self.route().0 || self.phase == RoutePhase::Disconnected {
            return Err("wrong or retired logical FM lifetime".into());
        }
        if let Some(dial) = &mut self.dial {
            if dial.started {
                // Establishment owns its driver. Join a late success, never install it.
                dial.revoked = true;
                return Ok(());
            }
            self.dial = None;
        } else {
            self.inner.fm.retire(until)?;
        }
        if self.phase == RoutePhase::Active {
            self.recovery_peers = self.inner.peers.iter().map(|p| (p.id, p.live())).collect();
            // Only a result already drained on the predecessor can cross this boundary.
            self.redirect = self.inner.snapshot().committed.filter(|state| {
                state.redirect_survivor().is_some()
                    && self.inner.delivery.is_none()
                    && self.inner.core.fm_quiescent(&self.inner.node)
            });
        }
        self.revoke_replay();
        self.inner.handover = Handover::LogicalPaused;
        self.phase = RoutePhase::Disconnected;
        self.until = None;
        self.read = None;
        self.retained = None;
        Ok(())
    }

    fn connected(&mut self, result: Result<Link>) -> Result<RouteEvent> {
        let dial = self.dial.take().expect("owned FM dial");
        self.phase = RoutePhase::Disconnected;
        let link = result.inspect_err(|_| self.until = None)?;
        self.inner.fm = Binding::with_id(dial.id, link);
        self.phase = RoutePhase::Negotiating;
        if dial.revoked
            || self.inner.shutdown.is_some()
            || self.until.is_some_and(|end| Instant::now() >= end)
            || !self.inner.fm.live()
            || self.check_target(&dial.target).is_err()
        {
            self.revoke_fm(dial.id, wire::deadline())?;
            return Ok(RouteEvent::Fenced(dial.id));
        }
        self.inner.ingress.fm = dial.target.source;
        if self.inner.node.pending_lfum_uploads() != 0 {
            self.phase = RoutePhase::Uploading;
        }
        Ok(RouteEvent::Connected(dial.id))
    }

    fn session(&self) -> ra::FmSession {
        ra::FmSession {
            source: self.inner.fm.link.remote().clone(),
            generation: self.inner.fm.link.generation().number,
        }
    }

    fn check_route(&self) -> Result<()> {
        if matches!(
            self.phase,
            RoutePhase::Disconnected | RoutePhase::Connecting
        ) {
            return Ok(());
        }
        if !self.inner.fm.live() || self.until.is_some_and(|end| Instant::now() >= end) {
            return Err("logical FM link closed or recovery deadline expired".into());
        }
        let session = self.session();
        if self.phase == RoutePhase::Negotiating {
            return self.check_target(&session);
        }
        if self.inner.fm_session() != session {
            return Err("logical FM session is no longer current".into());
        }
        if self.phase == RoutePhase::Uploading {
            if self
                .redirect
                .as_ref()
                .is_some_and(|prior| !self.redirect_current(prior))
            {
                return Err("redirect evidence changed during LFUM upload".into());
            }
            return self.check_target(&session);
        }
        self.inner
            .node
            .admit_fm(
                self.inner.fm.link.remote(),
                &self.inner.fm.link.generation(),
            )
            .map_err(err)
    }

    fn admit(&mut self, frame: Incoming) -> Result<()> {
        let link = &self.inner.fm.link;
        let proposal = frame.bootstrap_method() == Some(wire::BootstrapMethod::GenerationProposal);
        let update = frame.is_generation_update();
        if proposal || update {
            if self.phase != RoutePhase::Negotiating {
                return Err("generation exchange outside logical FM negotiation".into());
            }
            if update {
                let (header, duplicate) = wire::fm_generation(&frame.prepared_on(link)?.headers)?;
                if duplicate || header != link.generation() {
                    return Err("generation update outside logical FM grant".into());
                }
                // Do not freeze a private transition or unresolved peer traffic.
                if !self.inventory_ready() {
                    self.retained = Some(Box::new(frame));
                    return Ok(());
                }
            }
        } else {
            if self.phase == RoutePhase::Reconciling {
                return self.admit_replay(frame);
            }
            if self.phase != RoutePhase::Active {
                return Err("ordinary FM input before logical activation".into());
            }
            let prepared = frame.prepared_on(link)?;
            if !matches!(prepared.call, wire::OneWayCall::ServiceBusy(_)) {
                let (header, duplicate) = wire::fm_generation(&prepared.headers)?;
                if duplicate || header != link.generation() {
                    return Err("control outside logical FM grant".into());
                }
            }
        }
        match self.inner.admit_fm(self.inner.fm.id, frame)? {
            Admission::Retained(frame) => self.retained = Some(frame),
            Admission::Accepted if update && self.inner.node.pending_lfum_uploads() != 0 => {
                self.phase = RoutePhase::Uploading;
            }
            Admission::Accepted => {}
        }
        Ok(())
    }

    fn recovery_bindings(&self, exited: Option<BindingId>) -> bool {
        self.active_generation
            .older_than(&self.session().generation)
            && self.recovery_peers.len() == self.inner.ingress.peers.len()
            && self.inner.peers.len() == self.recovery_peers.len()
            && self.inner.peers.iter().all(|p| {
                if Some(p.id) == exited {
                    p.closed() && self.recovery_peers.iter().any(|&(id, _)| id == p.id)
                } else {
                    p.live() && self.recovery_peers.contains(&(p.id, true))
                }
            })
    }

    fn redirect_current(&self, prior: &Arc<ra::EntityState>) -> bool {
        let snapshot = self.inner.snapshot();
        let Some(state) = snapshot.committed.filter(|_| !snapshot.fenced) else {
            return false;
        };
        // An independent RAP description retry may settle while disconnected.
        // It is not part of the election or the uploaded inventory.
        if !Arc::ptr_eq(prior, &state) {
            let mut settled = (**prior).clone();
            settled.service_description_pending = false;
            if *state != settled {
                return false;
            }
        }
        let Some(peer) = state.redirect_survivor() else {
            return false;
        };
        let ingress = &self.inner.ingress;
        let Some(failed) = self.inner.peers.iter().find(|p| p.closed()) else {
            return false;
        };
        self.recovery_bindings(Some(failed.id))
            && ingress.partition == state.body.unit.id
            && ingress.local.matches(&state.body.replica)
            && ingress.peers.len() == 2
            && ingress.peers.iter().any(|p| p.matches(peer))
            && failed.link.remote() != &peer.node
            && state.configuration.as_ref().is_some_and(|c| {
                c.replicas.0.iter().any(|r| {
                    r.node == *failed.link.remote()
                        && r.state == NativeReplicaState::Dropped
                        && ingress.peers.iter().any(|p| p.matches(r))
                })
            })
    }

    fn inventory_lifecycle_ready(&self) -> bool {
        if let Some(redirect) = &self.redirect {
            return matches!(
                self.phase,
                RoutePhase::Negotiating | RoutePhase::Reconciling
            ) && self.check_route().is_ok()
                && self.inner.drained(false)
                && self.redirect_current(redirect);
        }
        let snapshot = self.inner.snapshot();
        if snapshot.fenced {
            return false;
        }
        let Some(s) = snapshot.committed else {
            return true;
        };
        if s.phase == ra::Phase::Closed {
            return !s.fm_primary
                && !s.body.service.persisted
                && s.local_deleted
                && s.fm_stage == ra::FmStage::None
                && s.body.replica.current_role == NativeReplicaRole::None
                && s.body.replica.state == NativeReplicaState::Dropped
                && s.peer_creation
                    .as_ref()
                    .is_some_and(|p| p.close_completed && !p.host_down)
                && s.reconfiguration.as_ref().is_some_and(|c| {
                    c.stage == ra::ConfigurationStage::Retiring
                        && c.error == 0
                        && c.request.unit.target == 1
                        && c.request.unit == s.body.unit
                });
        }
        matches!(
            self.inner.continuation_with_idle_check(|state, idle| {
                let pending = idle.removal.as_ref().is_some_and(|m| {
                    m.result != Some(0) && state.pending_repair_removal() == Some(m)
                });
                (ControlledNode::unresolved_idle(idle) || pending)
                    && !self.reportable_repair_idle(state, idle)
            }),
            Ok(None)
        )
    }

    /// Check every participant before sending any GenerationUpdate. A local
    /// drain alone cannot prove that a remote peer has finished its phase.
    pub fn inventory_ready(&self) -> bool {
        self.inner.shutdown.is_none()
            && self.inner.node.execution_quiescent()
            && self.inner.node.control_receipts() == (0, 0)
            && self.inner.core.peer_commands().is_empty()
            && self.inner.core.peer_replies().is_empty()
            && self.inner.peer_command_error().is_none()
            && self.inner.delivery.is_none()
            && self.inner.bindings().all(|b| b.uncertain.is_none())
            && self.inventory_lifecycle_ready()
    }

    pub fn activate_fm(&mut self, expected: BindingId) -> Result<()> {
        if self.phase != RoutePhase::Reconciling
            || self.inner.fm.id != expected
            || self.inner.shutdown.is_some()
            || self.retained.is_some()
            || !self.inventory_ready()
            || !self.inner.negotiation_ready(&self.session())
        {
            return Err("logical FM reconciliation is incomplete".into());
        }
        if let Err(error) = self.check_route() {
            return self.fence_error(error);
        }
        if self.replay.is_some() {
            self.finish_replay()?;
        } else if !self.inner.drained(false) {
            return Err("logical FM reconciliation is incomplete".into());
        }
        self.active_generation = self.session().generation;
        self.redirect = None;
        self.inner.handover = Handover::Active;
        self.phase = RoutePhase::Active;
        self.until = None;
        Ok(())
    }

    fn fence_error<T>(&mut self, error: String) -> Result<T> {
        if !matches!(
            self.phase,
            RoutePhase::Disconnected | RoutePhase::Connecting
        ) {
            self.revoke_fm(self.inner.fm.id, wire::deadline())?;
        }
        Err(error)
    }

    /// Progress local execution independently of discovery and connection waits.
    pub fn drive(&mut self, now: Instant) -> Result<()> {
        self.inner.drive()?;
        self.inner.collect(now)?;
        if let Some((held, command)) = self.pending_drop {
            if self.inner.node.execution_quiescent() {
                self.inner
                    .core
                    .retire_removed_add(&self.inner.node, held, command)?;
                self.pending_drop = None;
            }
        }
        if let Err(error) = self.check_route() {
            return self.fence_error(error);
        }
        if let Some(frame) = self.retained.take() {
            if let Err(error) = self.admit(*frame) {
                return self.fence_error(error);
            }
        }
        self.inner.advance(now)
    }

    fn control_event(&mut self, event: ControlEvent) -> Result<RouteEvent> {
        match event {
            ControlEvent::Closed(id) if id == self.inner.fm.id => {
                self.inner.proposal = None;
                self.inner.responses.clear();
                self.inner.uploads.fm_joined();
            }
            ControlEvent::WriteFailed { binding, .. }
                if binding == self.inner.fm.id && self.phase != RoutePhase::Disconnected =>
            {
                self.revoke_fm(binding, wire::deadline())?;
            }
            ControlEvent::Upload(id)
                if self.phase == RoutePhase::Uploading
                    && self.inner.uploads.frozen_body(id).is_none()
                    && self.inner.node.pending_lfum_uploads() == 0 =>
            {
                self.phase = RoutePhase::Reconciling;
            }
            _ => {}
        }
        Ok(RouteEvent::Control(event))
    }

    /// Cancelling the waiter does not cancel any owned transport operation.
    pub async fn next_event(&mut self) -> Result<RouteEvent> {
        if let Err(error) = self.check_route() {
            return self.fence_error(error);
        }
        if let Some(dial) = self.dial.as_ref().filter(|dial| !dial.started) {
            if self.until.is_some_and(|end| Instant::now() >= end) {
                return self.connected(Err("FM dial expired".into()));
            }
            if let Err(error) = self.check_target(&dial.target) {
                return self.connected(Err(error));
            }
        }
        if !matches!(
            self.phase,
            RoutePhase::Disconnected | RoutePhase::Connecting
        ) && self.retained.is_none()
            && self.inner.proposal.is_none()
            && self.read.is_none()
        {
            let link = self.inner.fm.link.clone();
            self.read = Some(Box::pin(async move {
                loop {
                    if let Some(frame) = link.receive(wire::deadline()).await? {
                        return Ok(frame);
                    }
                }
            }));
        }
        tokio::select! {
            biased;
            result = async {
                let dial = self.dial.as_mut().unwrap();
                dial.started = true;
                dial.connect.as_mut().await
            }, if self.dial.is_some() => self.connected(result),
            _ = async { tokio::time::sleep_until(self.until.unwrap()).await },
                if self.until.is_some() && self.dial.is_none() => self.fence_error("FM recovery deadline expired".into()),
            result = self.inner.next_event() => match result {
                Ok(event) => self.control_event(event),
                Err(error) => self.fence_error(error),
            },
            result = async { self.read.as_mut().unwrap().as_mut().await }, if self.read.is_some() => {
                self.read = None;
                match result.and_then(|frame| self.check_route().and_then(|_| self.admit(frame))) {
                    Ok(()) => Ok(RouteEvent::Received(self.inner.fm.id)),
                    Err(error) => self.fence_error(error),
                }
            }
        }
    }

    pub fn register_peer(&mut self, peer: &NodeInstance, link: Link) -> Result<BindingId> {
        self.inner.register_peer(peer, link)
    }

    pub fn retire_peer_link(&mut self, id: BindingId, until: Instant) -> Result<()> {
        self.inner.retire_peer_link(id, until)
    }

    /// The host must confirm predecessor termination, FM acceptance of the
    /// completed configuration or Idle removal and a separate assignment.
    /// A write is not an ACK.
    pub fn replace_peer_after_fencing(
        &mut self,
        old: &NodeInstance,
        new: Placement,
    ) -> std::result::Result<(), PeerReplacementError> {
        if self.phase != RoutePhase::Active
            || self.replay.is_some()
            || self.inner.shutdown.is_some()
            || !self.inner.fm_available()
            || !self.inner.peers.iter().any(|p| p.link.remote() == old)
        {
            return Err(PeerReplacementError::NotActive);
        }
        // Activation exposes the regenerated reply; it hasn't necessarily
        // left the Node yet. Keep the original placement until it does.
        if self.retained.is_some()
            || !self.inner.node.execution_quiescent()
            || self.inner.node.control_receipts() != (0, 0)
            || self
                .inner
                .core
                .fm_replies()
                .any(|(_, reply)| {
                    matches!(reply.effect, ra::Effect::DoReconfigurationReply(_))
                        || matches!(&reply.effect, ra::Effect::RemoveReplicaReply(body) if &body.replica.node == old)
                })
        {
            return Err(PeerReplacementError::Busy);
        }
        if self.inner.snapshot().committed.is_none_or(|state| {
            state.phase != ra::Phase::Ready
                || state.configuration.as_ref().is_none_or(|stable| {
                    stable.unit != state.body.unit
                        || stable.unit.previous != Epoch::default()
                        || stable.replicas.0.iter().any(|r| &r.node == old && r.up)
                })
        }) {
            return Err(PeerReplacementError::Rejected(ra::Failure::Unsupported(
                "logical peer replacement requires completed membership",
            )));
        }
        self.inner.replace_peer_after_fencing(old, new)
    }

    pub fn admit_peer(&mut self, id: BindingId, frame: Incoming) -> Result<Admission> {
        self.inner.admit_peer(id, frame)
    }

    pub fn start_send(&mut self, id: ActionId, binding: BindingId, until: Instant) -> Result<()> {
        self.inner.start_send(id, binding, until)
    }

    pub fn begin_shutdown(&mut self, until: Instant) -> Result<()> {
        self.inner.begin_shutdown(until);
        if !matches!(self.phase, RoutePhase::Active | RoutePhase::Disconnected) {
            self.revoke_fm(self.route().0, until)?;
        }
        Ok(())
    }

    pub fn fence_failure(&mut self) {
        self.inner.fence_failure();
    }

    pub fn close(&mut self, mode: ra::CloseMode) -> Result<u64> {
        self.inner.close(mode)
    }

    pub fn terminate(&mut self) -> Result<bool> {
        self.inner.terminate()
    }

    pub async fn try_close_executor(&mut self, budget: Duration) -> Result<bool> {
        self.inner.try_close_executor(budget).await
    }
}
