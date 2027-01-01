use super::{err, poll_fn, ra, ActionId, ControlledNode, Instant, Link, Result, Role, Write};
use crate::control::ingress::Placement;
use fube_ra::protocol::*;
use std::task::Poll;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BindingId(Uuid);

impl BindingId {
    pub(super) fn fresh() -> Self {
        Self(Uuid::new_v4())
    }
}

/// A refusal before the peer binding or its queued work is changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerReplacementError {
    /// Drain outstanding work or finish closing the original link, then retry.
    Busy,
    /// No more peer incarnations can be retired in this Node lifetime.
    RetiredPeerLimit,
    /// The proposed placement does not fit the configured topology.
    InvalidPlacement(String),
    /// Shutdown, FM handover or failed link closure prevents replacement.
    NotActive,
    /// Native RA refusal other than transient capacity exhaustion.
    Rejected(ra::Failure),
}

impl std::fmt::Display for PeerReplacementError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Busy => f.write_str("peer link or outstanding work has not drained"),
            Self::RetiredPeerLimit => f.write_str("retired peer incarnation capacity exhausted"),
            Self::InvalidPlacement(reason) => write!(f, "invalid peer placement: {reason}"),
            Self::NotActive => {
                f.write_str("peer replacement requires active control and successful link closure")
            }
            Self::Rejected(reason) => write!(f, "RA rejected peer replacement: {reason:?}"),
        }
    }
}

impl std::error::Error for PeerReplacementError {}

enum State {
    Open,
    Closing(Write),
    Closed,
    Failed,
}

pub(super) struct Binding {
    pub id: BindingId,
    pub link: Link,
    pub uncertain: Option<ActionId>,
    state: State,
}

impl Binding {
    pub fn new(link: Link) -> Self {
        Self::with_id(BindingId::fresh(), link)
    }

    pub(super) fn with_id(id: BindingId, link: Link) -> Self {
        Self {
            id,
            link,
            uncertain: None,
            state: State::Open,
        }
    }

    pub fn live(&self) -> bool {
        matches!(self.state, State::Open) && self.link.is_live()
    }

    pub fn closing(&self) -> bool {
        matches!(self.state, State::Closing(_))
    }

    pub(super) fn closed(&self) -> bool {
        matches!(self.state, State::Closed)
    }

    pub(super) fn retire(&mut self, until: Instant) -> Result<()> {
        if !matches!(self.state, State::Open) {
            return Err("binding is already retired".into());
        }
        self.link.retire();
        let link = self.link.clone();
        self.state = State::Closing(Box::pin(async move { link.closed(until).await }));
        Ok(())
    }
}

pub(super) async fn closed(fm: &mut Binding, peers: &mut [Binding]) -> Result<BindingId> {
    poll_fn(|cx| {
        for binding in std::iter::once(&mut *fm).chain(peers.iter_mut()) {
            if let State::Closing(join) = &mut binding.state {
                if let Poll::Ready(result) = join.as_mut().poll(cx) {
                    binding.state = if result.is_ok() {
                        State::Closed
                    } else {
                        State::Failed
                    };
                    return Poll::Ready(result.map(|()| binding.id));
                }
            }
        }
        Poll::Pending
    })
    .await
}

/// Consumes one successful drain. It does not grant authority to the candidate.
#[derive(Debug)]
pub struct RebindPermit {
    nonce: Uuid,
    previous: BindingId,
    target: ra::FmSession,
}

pub(super) enum Handover {
    Active,
    LogicalPaused,
    Draining(Instant),
    Fenced {
        activation: Option<Box<Configuration>>,
    },
    Prepared {
        nonce: Uuid,
        activation: Option<Box<Configuration>>,
    },
    Negotiating {
        target: ra::FmSession,
        activation: Option<Box<Configuration>>,
        replayed: bool,
    },
}

impl Handover {
    pub fn peers_allowed(&self) -> bool {
        matches!(self, Self::LogicalPaused) || self.ordinary()
    }

    pub fn ordinary(&self) -> bool {
        matches!(self, Self::Active)
            || matches!(self, Self::Draining(until) if Instant::now() < *until)
    }

    pub fn activation(&self) -> Option<&Configuration> {
        match self {
            Self::Fenced { activation }
            | Self::Prepared { activation, .. }
            | Self::Negotiating { activation, .. } => activation.as_deref(),
            _ => None,
        }
    }
}

impl ControlledNode {
    pub(super) fn bindings(&self) -> impl Iterator<Item = &Binding> {
        std::iter::once(&self.fm).chain(&self.peers)
    }

    pub(super) fn fm_uncertain(&self) -> bool {
        self.fm.uncertain.is_some()
    }

    pub(super) fn fm_available(&self) -> bool {
        self.fm.live()
            && self.handover.ordinary()
            && !self.fm_uncertain()
            && self
                .node
                .admit_fm(
                    self.fm.link.remote(),
                    &GenerationHeader {
                        number: self.node.generation_state().receive,
                        for_fm_replica: false,
                    },
                )
                .is_ok()
    }

    pub fn register_peer(&mut self, peer: &NodeInstance, link: Link) -> Result<BindingId> {
        // During a continuation a lost link can be reacquired for the same
        // incarnation. Never install a new placement or transfer held frames.
        let reconnect = self.handover.activation().is_some()
            && self
                .peers
                .iter()
                .any(|p| p.link.remote() == peer && matches!(p.state, State::Closed));
        if self.shutdown.is_some()
            || !(matches!(self.handover, Handover::Active | Handover::LogicalPaused) || reconnect)
            || !self.ingress.peers.iter().any(|p| &p.node == peer)
        {
            return Err("peer is outside the active topology".into());
        }
        link.check_binding(&self.ingress.local.node, peer, Role::Peer)?;
        let binding = Binding::new(link);
        let id = binding.id;
        if let Some(old) = self.peers.iter_mut().find(|p| p.link.remote() == peer) {
            if !matches!(old.state, State::Closed)
                || self.delivery.as_ref().is_some_and(|d| d.binding == old.id)
                || old.uncertain.is_some()
                || self.held.iter().any(|(route, _)| *route == old.id)
            {
                return Err("peer binding has not drained".into());
            }
            *old = binding;
        } else {
            self.peers.push(binding);
        }
        Ok(id)
    }

    pub fn retire_peer_link(&mut self, expected: BindingId, until: Instant) -> Result<()> {
        self.peers
            .iter_mut()
            .find(|p| p.id == expected)
            .ok_or("unknown peer binding")?
            .retire(until)
    }

    /// The host must prove predecessor termination and assignment before this call.
    /// Only [`PeerReplacementError::Busy`] is retryable within the original deadline.
    pub fn replace_peer_after_fencing(
        &mut self,
        old: &NodeInstance,
        new: Placement,
    ) -> std::result::Result<(), PeerReplacementError> {
        use PeerReplacementError::*;

        if self.shutdown.is_some() || !matches!(self.handover, Handover::Active) {
            return Err(NotActive);
        }
        if self.retired.len() >= 64 {
            return Err(RetiredPeerLimit);
        }
        if !self.core.peer_commands().is_empty()
            || self.node.pending_commands() != 0
            || !self.held.is_empty()
        {
            return Err(Busy);
        }
        let slot = self.peers.iter().position(|p| p.link.remote() == old);
        if let Some(index) = slot {
            let binding = &self.peers[index];
            if matches!(binding.state, State::Failed) {
                return Err(NotActive);
            }
            if !matches!(binding.state, State::Closed)
                || self
                    .delivery
                    .as_ref()
                    .is_some_and(|d| d.binding == binding.id)
            {
                return Err(Busy);
            }
        }
        let successor = new.node.clone();
        let ingress = self
            .ingress
            .replacement(old, new)
            .map_err(InvalidPlacement)?;
        self.node
            .replace_peer_binding(old, successor)
            .map_err(|failure| match failure {
                ra::Failure::Capacity => Busy,
                other => Rejected(other),
            })?;
        self.retired.push(old.clone());
        self.core.discard_peer(old);
        self.ingress = ingress;
        if let Some(index) = slot {
            self.peers.swap_remove(index);
        }
        Ok(())
    }

    pub fn begin_fm_drain(&mut self, expected: BindingId, until: Instant) -> Result<()> {
        if self.shutdown.is_some()
            || self.fm.id != expected
            || until <= Instant::now()
            || !matches!(self.handover, Handover::Active)
        {
            return Err("invalid FM drain".into());
        }
        self.handover = Handover::Draining(until);
        Ok(())
    }

    pub fn revoke_fm(&mut self, expected: BindingId, until: Instant) -> Result<()> {
        if self.fm.id != expected {
            return Err("wrong FM binding".into());
        }
        let until = match self.handover {
            Handover::Draining(end) => until.min(end),
            _ => until,
        };
        self.fm.retire(until)?;
        self.handover = Handover::Fenced {
            activation: self.handover.activation().cloned().map(Box::new),
        };
        Ok(())
    }

    pub(super) fn drained(&self, continuation: bool) -> bool {
        self.transport_drained()
            && if continuation {
                self.core.drained_except_peer_replies(&self.node)
                    && self.activation_traffic_matches()
            } else {
                self.core.fm_quiescent(&self.node) && self.held.is_empty()
            }
    }

    pub(super) fn transport_drained(&self) -> bool {
        self.delivery.is_none()
            && self.bindings().all(|b| b.uncertain.is_none())
            && self.proposal.is_none()
            && self.responses.is_empty()
            && !self.uploads.is_pending()
            && self.node.last_error().is_none()
            && self
                .bindings()
                .all(|b| !matches!(b.state, State::Closing(_) | State::Failed))
    }

    pub(super) fn continuation(&self) -> Result<Option<Box<Configuration>>> {
        self.continuation_with_inventory(|_, _| false)
    }

    pub(super) fn continuation_with_inventory(
        &self,
        reportable: impl Fn(&ra::EntityState, &ra::RemoteIdle) -> bool,
    ) -> Result<Option<Box<Configuration>>> {
        let snapshot = self.snapshot();
        if snapshot.fenced {
            return Err("fenced replica".into());
        }
        let Some(state) = snapshot.committed else {
            return Ok(None);
        };
        if state.phase != ra::Phase::Ready
            || state.remote_idles.iter().any(|r| {
                r.removal
                    .as_ref()
                    .is_some_and(|removal| removal.result.is_none())
                    || (r.removal.is_none()
                        && r.fm_request.is_some()
                        && r.add_reply().is_none()
                        && !reportable(&state, r))
            })
            || state
                .swap
                .as_ref()
                .is_some_and(|s| s.stage != ra::SwapStage::Complete)
        {
            return Err("replica has unresolved lifecycle or configuration work".into());
        }
        match &state.reconfiguration {
            Some(c)
                if c.stage == ra::ConfigurationStage::Activate
                    && c.error == 0
                    && state.fm_primary
                    && c.request.unit.current == state.body.unit.current =>
            {
                Ok(Some(Box::new(c.request.clone())))
            }
            Some(c) if c.stage != ra::ConfigurationStage::Complete => {
                Err("unresolved reconfiguration".into())
            }
            _ => Ok(None),
        }
    }

    pub fn prepare_fm_rebind(
        &mut self,
        expected: BindingId,
        target: ra::FmSession,
    ) -> Result<RebindPermit> {
        let Handover::Fenced { activation: prior } = &self.handover else {
            return Err("FM predecessor is not fenced".into());
        };
        if self.shutdown.is_some()
            || self.fm.id != expected
            || !matches!(self.fm.state, State::Closed)
            || !self.drained(prior.is_some())
            || target.source.instance == 0
            || self.ingress.local.node.id == target.source.id
            || self
                .ingress
                .peers
                .iter()
                .any(|p| p.node.id == target.source.id)
        {
            return Err("FM rebind requires the closed, drained predecessor".into());
        }
        self.node.check_candidate(&target).map_err(err)?;
        let activation = self.continuation()?;
        if prior.is_some() && *prior != activation {
            return Err("activation continuation changed while fenced".into());
        }
        let nonce = Uuid::new_v4();
        self.handover = Handover::Prepared { nonce, activation };
        Ok(RebindPermit {
            nonce,
            previous: expected,
            target,
        })
    }

    /// Invalidate an abandoned connection attempt without reopening the old FM.
    pub fn cancel_fm_rebind(&mut self, expected: BindingId) -> Result<()> {
        let Handover::Prepared { activation, .. } = &mut self.handover else {
            return Err("no prepared FM rebind".into());
        };
        if expected != self.fm.id {
            return Err("wrong FM binding".into());
        }
        self.handover = Handover::Fenced {
            activation: activation.take(),
        };
        Ok(())
    }

    pub fn rebind_fm(&mut self, permit: RebindPermit, link: Link) -> Result<BindingId> {
        if !matches!(self.handover, Handover::Prepared { nonce, .. } if nonce == permit.nonce) {
            return Err("stale FM rebind permit".into());
        }
        // Consume only the matching permit. Any later refusal needs a fresh drain and grant.
        self.cancel_fm_rebind(permit.previous)?;
        let activation = self.handover.activation();
        if self.shutdown.is_some()
            || !matches!(self.fm.state, State::Closed)
            || !self.drained(activation.is_some())
            || self.continuation()?.as_deref() != activation
            || link.generation().number != permit.target.generation
        {
            return Err("stale FM permit or pending predecessor work".into());
        }
        link.check_binding(&self.ingress.local.node, &permit.target.source, Role::Node)?;
        self.node.check_candidate(&permit.target).map_err(err)?;
        let activation = activation.cloned().map(Box::new);
        self.ingress.fm = permit.target.source.clone();
        self.fm = Binding::new(link);
        self.handover = Handover::Negotiating {
            target: permit.target,
            activation,
            replayed: false,
        };
        Ok(self.fm.id)
    }

    pub(super) fn negotiation_ready(&self, target: &ra::FmSession) -> bool {
        self.fm.live()
            && self.node.fm_session() == *target
            && self.node.generation_state().send == target.generation
            && self.node.pending_lfum_uploads() == 0
            && !self.uploads.is_pending()
            && self.proposal.is_none()
            && self.responses.is_empty()
    }

    pub fn activate_fm(&mut self, expected: BindingId) -> Result<()> {
        let Handover::Negotiating {
            target,
            activation,
            replayed,
        } = &self.handover
        else {
            return Err("FM is not negotiating".into());
        };
        if self.shutdown.is_some()
            || self.fm.id != expected
            || !self.negotiation_ready(target)
            || (activation.is_some() && !replayed)
            || (!replayed && !self.drained(false))
        {
            return Err("FM negotiation or required replay is incomplete".into());
        }
        self.node
            .admit_fm(&target.source, &self.fm.link.generation())
            .map_err(err)?;
        self.handover = Handover::Active;
        Ok(())
    }
}
