use super::*;
use crate::protocol::{NativeReplicaRole, NativeReplicaState};

// Common/ErrorCodeValue.h:69 maps REReplicaAlreadyExists to FABRIC_E_INVALID_OPERATION.
pub(super) const ALREADY_EXISTS: i64 = 0x8007_1bfd_u32 as i32 as i64;

pub(super) fn lost_replica_replacement(
    old: &EntityState,
    body: &AddInstance,
    source: &NodeInstance,
    history: &ReplicaDeactivationInfo,
) -> bool {
    if old.recovered_secondary.is_some() {
        return old.accepts_secondary_rebuild(body, source, history);
    }
    let completed = reconfiguration::completed_configuration(old);
    let active = old
        .reconfiguration
        .as_ref()
        .filter(|_| reconfiguration::replica_replacement_metadata(old))
        .map(|c| &c.request)
        .filter(|c| completed.is_none_or(|latest| !c.unit.current.older_than(latest.unit.current)))
        .or(completed);
    // Closed GetLSN/Deactivate can advance the tombstone's staleness floor
    // without installing a new configuration or transferring ownership.
    let Some(membership) = active else {
        return false;
    };
    let previous = membership.unit.current;
    if body.unit.current.older_than(old.body.unit.current) {
        return false;
    }
    let secondary = (old.peer_creation.as_ref().is_some_and(|p| {
        p.host_down
            && p.delete_operation != 0
            && (p.deactivation == *history
                || old.primary_deactivation == Some((history.epoch, history.catchup_lsn)))
    }) || (old.fm_primary
        && completed_primary_change(old)
        && old.primary_deactivation == Some((Epoch::default(), -2))
        && previous == history.epoch))
        && membership
            .replicas
            .0
            .iter()
            .any(|r| r.node == *source && r.current_role == NativeReplicaRole::Primary)
        && membership.replicas.0.iter().any(|r| {
            r.node == old.body.replica.node && r.current_role == NativeReplicaRole::Secondary
        });
    let promoted = reconfiguration::replica_replacement_metadata(old)
        && membership
            .replicas
            .0
            .iter()
            .any(|r| r.node == *source && r.current_role == NativeReplicaRole::Secondary)
        && previous.older_than(history.epoch)
        && previous.data_loss == history.epoch.data_loss
        && history.epoch.configuration & !0xffff_ffff
            == body.unit.current.configuration & !0xffff_ffff
        && !body.unit.current.older_than(history.epoch)
        && previous.configuration & !0xffff_ffff < history.epoch.configuration & !0xffff_ffff;
    (old.fm_primary
        || secondary
        || (promoted
            && old.peer_host_loss()
            && old
                .peer_creation
                .as_ref()
                .is_some_and(|p| p.delete_operation != 0)))
        && old.phase == Phase::Closed
        && old.local_deleted
        && old.cleanup_pending
        && old.fm_stage == FmStage::None
        && (secondary
            || !old.fm_primary
            || old.primary_deactivation == Some((Epoch::default(), -2)))
        && old.runtime.is_none()
        && old.usage.is_none()
        && old.registration_lookups.is_empty()
        && old
            .swap
            .as_ref()
            .is_none_or(|s| s.stage == SwapStage::Complete)
        && reconfiguration::replica_replacement_metadata(old)
        && membership.unit.target >= 2
        && membership.replicas.0.iter().any(|r| {
            r.node == *source
                && r.current_role
                    == if secondary {
                        NativeReplicaRole::Primary
                    } else {
                        NativeReplicaRole::Secondary
                    }
        })
        && body.service == old.body.service
        && body.replica.node == old.body.replica.node
        && body.replica.id > old.body.replica.id
        && body.replica.instance > old.body.replica.instance
        && body.unit.id == old.body.unit.id
        && body.unit.consistency == old.body.unit.consistency
        && body.unit.target == old.body.unit.target
        && body.unit.minimum == old.body.unit.minimum
        && body.unit.previous == Epoch::default()
        && body.unit.current.data_loss == old.body.unit.current.data_loss
        && body.unit.current.data_loss == previous.data_loss
        && body
            .unit
            .current
            .configuration
            .checked_sub(previous.configuration)
            .is_some_and(|delta| {
                if promoted {
                    delta > 0
                } else if secondary {
                    delta == 1
                } else {
                    delta > 0 && delta % 0x1_0000_0001 == 0
                }
            })
        && (if promoted {
            !history.epoch.older_than(
                old.peer_creation
                    .as_ref()
                    .map_or(Epoch::default(), |p| p.deactivation.epoch),
            )
        } else if secondary {
            history.epoch.data_loss == body.unit.current.data_loss
                && history.epoch.configuration & !0xffff_ffff
                    == body.unit.current.configuration & !0xffff_ffff
        } else {
            history.epoch == body.unit.current
        })
        && history.catchup_lsn >= 0
}

pub fn completed_primary_failover(state: &EntityState) -> bool {
    state
        .swap
        .as_ref()
        .is_some_and(|s| s.failover && s.stage == SwapStage::Complete)
}

pub fn completed_primary_change(state: &EntityState) -> bool {
    state
        .swap
        .as_ref()
        .is_some_and(|s| s.stage == SwapStage::Complete)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerCreation {
    pub source: NodeInstance,
    pub deactivation: ReplicaDeactivationInfo,
    /// Terminal registration failure before any adopted runtime/usage.
    pub registration_error: Option<i64>,
    pub open_error: Option<i64>,
    pub host_down: bool,
    /// Normal Close, Drop or Abort committed from the original successfully opened Idle.
    pub close_started_open: bool,
    /// Matching successful RAP completion, not an FM ACK or disposal receipt.
    pub close_completed: bool,
    /// First applied Delete/Obliterate intent in this original session.
    pub delete_operation: u64,
}

impl EntityState {
    /// The old Node was fenced before handoff. Only the new Idle named by
    /// that handoff can replace the historical drop at the survivors' epoch.
    pub fn accepts_secondary_rebuild(
        &self,
        body: &AddInstance,
        source: &NodeInstance,
        history: &ReplicaDeactivationInfo,
    ) -> bool {
        let Some(owner) = &self.recovered_secondary else {
            return false;
        };
        let mut unit = self.body.unit.clone();
        unit.previous = Epoch::default();
        unit.current = owner.survivor_epoch;
        self.phase == Phase::Closed
            && self.local_deleted
            && self.cleanup_pending
            && self.fm_stage == FmStage::None
            && self.runtime.is_none()
            && self.usage.is_none()
            && self.registration_lookups.is_empty()
            && !self.fm_primary
            && self.peer_creation.is_none()
            && owner.primary == *source
            && body.unit == unit
            && body.service == self.body.service
            && body.replica.node == self.body.replica.node
            && body.replica.id == owner.replica
            && body.replica.instance == owner.instance
            && body.replica.current_role == NativeReplicaRole::Idle
            && body.replica.previous_role == NativeReplicaRole::None
            && body.replica.state == NativeReplicaState::InBuild
            && body.replica.up
            && history.catchup_lsn >= 0
            && history.epoch.primary() == unit.current.primary()
            && !unit.current.older_than(history.epoch)
    }

    fn update_remote_configuration(&mut self, replica: Replica) {
        let configuration = self.configuration.get_or_insert_with(|| Configuration {
            unit: self.body.unit.clone(),
            service: self.body.service.clone(),
            replicas: fubst::serde::ObjectArray(vec![self.body.replica.clone()]),
        });
        if let Some(previous) = configuration
            .replicas
            .0
            .iter_mut()
            .find(|previous| previous.node == replica.node)
        {
            *previous = replica;
        } else {
            configuration.replicas.0.push(replica);
        }
    }

    fn remove_remote_configuration(&mut self, node: &NodeInstance) {
        if let Some(configuration) = &mut self.configuration {
            configuration
                .replicas
                .0
                .retain(|replica| replica.node != *node);
        }
    }

    /// Original opened-peer lineage for admission, not cleanup or replacement proof.
    pub fn peer_opened_lifetime(&self) -> bool {
        self.peer_creation.as_ref().is_some_and(|peer| {
            (self.body.replica.current_role == NativeReplicaRole::Idle
                || (matches!(
                    self.body.replica.current_role,
                    NativeReplicaRole::None | NativeReplicaRole::Secondary
                ) && self.reconfiguration.is_some())
                || (self.body.replica.current_role == NativeReplicaRole::Primary
                    && self.swap.is_some()))
                && match self.phase {
                    Phase::Ready => self.runtime.is_some() && self.usage.is_some(),
                    Phase::Closing | Phase::Closed => peer.close_started_open || peer.host_down,
                    Phase::Opening => false,
                }
        })
    }

    pub fn peer_terminal_report(&self) -> bool {
        self.peer_creation.as_ref().is_some_and(|peer| {
            peer.host_down
                || peer.close_completed
                || (peer.delete_operation != 0 && self.phase == Phase::Closed)
        })
    }

    pub fn peer_host_loss(&self) -> bool {
        self.peer_creation
            .as_ref()
            .is_some_and(|peer| peer.host_down)
    }

    pub fn failed_open_error(&self) -> Option<i64> {
        if self.phase != Phase::Closed
            || self.open_token == 0
            || self.close_token != 0
            || self.runtime.is_some()
            || self.usage.is_some()
        {
            return None;
        }
        self.peer_creation
            .as_ref()?
            .open_error
            .filter(|error| *error != 0)
    }

    pub fn failed_registration_error(&self) -> Option<i64> {
        if self.phase != Phase::Closed
            || self.open_token == 0
            || self.close_token != 0
            || self.runtime.is_some()
            || self.usage.is_some()
        {
            return None;
        }
        self.peer_creation
            .as_ref()?
            .registration_error
            .filter(|error| *error != 0)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RemoteIdle {
    pub target: NodeInstance,
    pub body: Arc<CreateReplica>,
    pub reply: Option<CreateReplicaReply>,
    pub build: Option<RemoteBuild>,
    pub removal: Option<RemoteRemoval>,
    pub fm_request: Option<Arc<AddReplica>>,
    /// Session-local RA admission that created this Idle, not a later FM retry.
    pub fm_operation: Option<u64>,
    pub ready: bool,
}

impl RemoteIdle {
    pub fn creation_failed(&self) -> bool {
        self.reply.as_ref().is_some_and(|reply| reply.error != 0)
    }

    /// Original completion evidence, not the wire reply to a later FM retry.
    pub fn remove_reply(&self) -> Option<RemoveReplicaReply> {
        let removal = self.removal.as_ref()?;
        removal.fm_request.as_ref()?;
        (removal.result == Some(0)).then(|| RemoveReplicaReply {
            unit: removal.body.unit.clone(),
            replica: removal.replica.clone(),
            error: 0,
        })
    }

    pub fn matches_remove_reply(&self, operation: u64, reply: &RemoveReplicaReply) -> bool {
        let Some(removal) = &self.removal else {
            return false;
        };
        let Some(request) = removal.fm_request.as_deref() else {
            return false;
        };
        removal.result == Some(0)
            && reply.error == 0
            && reply.unit == request.unit
            && removal.fm_operation.is_some_and(|fm| operation >= fm)
            && match removal.rap_operation {
                Some(rap) if operation == rap => reply.replica == removal.replica,
                Some(rap) if operation < rap => false,
                _ => reply.replica == request.replica,
            }
    }

    pub fn add_reply(&self) -> Option<AddReplicaReply> {
        self.fm_request.as_ref()?;
        if self.removal.is_some() {
            return None;
        }
        let mut reply = self.reply.clone()?;
        if reply.error == 0 {
            if !self.ready {
                return None;
            }
            reply.replica.state = NativeReplicaState::Ready;
        }
        Some(reply)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RemoteBuild {
    pub body: Arc<AddInstance>,
    /// None is pending, not proof of failure or permission to replace a peer.
    pub result: Option<i64>,
    pub refresh_pending: bool,
    pub detail: ProxyErrorDetail,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RemoteRemoval {
    pub body: Arc<AddInstance>,
    pub replica: Replica,
    pub fm_request: Option<Arc<RemoveReplica>>,
    pub fm_operation: Option<u64>,
    /// Successful RAP completion, not a local cleanup or a cached FM retry.
    pub rap_operation: Option<u64>,
    pub result: Option<i64>,
    pub detail: ProxyErrorDetail,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BuildCompletion {
    pub unit: FailoverUnit,
    pub local: Replica,
    pub remote: Replica,
    pub error: i64,
    pub detail: ProxyErrorDetail,
}

pub type RemovalCompletion = BuildCompletion;

impl Executor {
    /// One original configured peer, bound before any local FT is accepted.
    pub fn bind_peer(&self, source: NodeInstance) -> Result<()> {
        self.bind_peers(vec![source])
    }

    pub fn bind_peers(&self, sources: Vec<NodeInstance>) -> Result<()> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if !view.peers.is_empty()
            || (self.shared.settings.persisted_pair && sources.len() != 1)
            || (self.shared.settings.persisted_quorum && sources.len() != 2)
            || !view.entities.is_empty()
            || view.generations_touched
            || sources.is_empty()
            || sources.len() >= MAX_CONFIGURATION_REPLICAS
            || sources.iter().enumerate().any(|(i, source)| {
                source.id == self.shared.local_node.id
                    || source.id == self.shared.fm_authority.source().id
                    || source.instance == 0
                    || sources[..i].iter().any(|old| old.id == source.id)
            })
        {
            return Err(Failure::Unsupported(
                "peer requires a fresh original configured node",
            ));
        }
        view.peers = sources;
        Ok(())
    }

    pub fn peer(&self) -> Option<NodeInstance> {
        lock(&self.shared.view).peers.first().cloned()
    }

    /// Replace configured membership only after the composition owner fences
    /// the predecessor and completes configuration marking it down or removed.
    pub fn replace_peer_after_fencing(
        &self,
        previous: &NodeInstance,
        replacement: NodeInstance,
    ) -> Result<()> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if self.shared.settings.persisted_pair || self.shared.settings.persisted_quorum {
            return Err(Failure::Unsupported(
                "persisted recovery requires configured owners",
            ));
        }
        if replacement.id != previous.id || replacement.instance <= previous.instance {
            return Err(Failure::Admission(
                "peer replacement must advance the exact Node incarnation",
            ));
        }
        let index =
            view.peers
                .iter()
                .position(|peer| peer == previous)
                .ok_or(Failure::Admission(
                    "peer predecessor is not currently bound",
                ))?;
        if view.stats.outstanding != 0 {
            return Err(Failure::Capacity);
        }
        if view.entities.values().any(|snapshot| {
            snapshot.fenced
                || snapshot.committed.as_ref().is_some_and(|state| {
                    state.configuration.as_ref().is_some_and(|configuration| {
                        configuration.replicas.0.iter().any(|replica| {
                            &replica.node == previous
                                && replica.up
                                && replica.current_role.is_active()
                        })
                    }) || state.reconfiguration.as_ref().is_some_and(|configuration| {
                        configuration.stage != ConfigurationStage::Complete
                    }) || state
                        .swap
                        .as_ref()
                        .is_some_and(|swap| swap.stage != SwapStage::Complete)
                })
        }) {
            return Err(Failure::Unsupported(
                "peer incarnation replacement requires completed configuration with the predecessor down or removed",
            ));
        }
        view.peers[index] = replacement;
        Ok(())
    }

    pub fn is_peer(&self, source: &NodeInstance) -> bool {
        lock(&self.shared.view).peers.contains(source)
    }
    pub fn peer_count(&self) -> usize {
        lock(&self.shared.view).peers.len()
    }
}

pub(super) fn selected_peer<'a>(
    work: &Submission,
    peers: &'a [NodeInstance],
) -> Result<Option<&'a NodeInstance>> {
    let target = match &work.kind {
        Kind::CreateRemoteIdle => {
            let body: Replica = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid remote descriptor"))?;
            Some(body.node)
        }
        Kind::AddReplica { .. } | Kind::RemoveReplica { .. } => {
            let body: AddInstance = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid remote control"))?;
            Some(body.replica.node)
        }
        Kind::CreateReplica { source, .. }
        | Kind::CreateReplicaReply { source, .. }
        | Kind::Activate { source, .. }
        | Kind::ActivateReply { source, .. }
        | Kind::Deactivate { source, .. }
        | Kind::DeactivateReply { source, .. }
        | Kind::GetLsn { source, .. }
        | Kind::GetLsnReply { source, .. } => Some(source.clone()),
        Kind::DoReconfiguration {
            origin: ReconfigurationOrigin::Peer,
            source,
            ..
        } => Some(source.clone()),
        _ => None,
    };
    Ok(match target {
        Some(target) => peers.iter().find(|peer| **peer == target),
        None if peers.len() == 1 => peers.first(),
        None => None,
    })
}

impl EntityState {
    pub(super) fn quorum_repair_base(&self) -> Option<&Configuration> {
        let swap = self.swap.as_ref()?;
        (self.body.service.persisted
            && self.body.unit.target == 3
            && completed_primary_failover(self)
            && swap.body.unit == self.body.unit
            && swap.body.replicas.0.len() == 2)
            .then_some(&swap.body)
    }

    pub fn persisted_build_primary(&self) -> bool {
        self.body.service.persisted
            && self.phase == Phase::Ready
            && self.body.replica.current_role == NativeReplicaRole::Primary
            && self.body.replica.up
            && self.body.replica.state == NativeReplicaState::Ready
            && self.runtime.is_some()
            && self.usage.is_some()
            && (self.peer_creation.is_none() || self.quorum_repair_base().is_some())
            && match (self.body.unit.target, self.body.unit.minimum) {
                (2, 1) => self.reconfiguration.as_ref().is_some_and(|c| {
                    c.stage == ConfigurationStage::Complete
                        && (c.request.replicas.0.len() == 1 || self.persisted_failover_complete())
                }),
                (3, 2) => {
                    self.quorum_repair_base().is_some()
                        || (self.reconfiguration.is_none()
                            && self.body.unit.previous == Epoch::default()
                            && self.persisted_membership().is_none()
                            && self.primary_deactivation == Some((self.body.unit.current, 0)))
                }
                _ => false,
            }
    }

    pub fn accepts_persisted_build(&self, request: &AddReplica) -> bool {
        self.persisted_build_primary()
            && request.unit == self.body.unit
            && request.service == self.body.service
            && replica_upload::valid_idle(&self.body, &request.replica)
            && request.replica.state == NativeReplicaState::InBuild
            && request.replica.first_lsn == -1
            && request.replica.last_lsn == -1
            && request.replica.instance < i64::MAX
            && request.replica.replication_endpoint.is_empty()
            && match self.remote_idle(&request.replica.node) {
                Some(remote) => remote.fm_request.as_deref() == Some(request),
                None => {
                    self.remote_idles.len() < self.body.unit.target as usize - 1
                        && self
                            .remote_idles
                            .iter()
                            .all(|r| r.body.replica.0.replica.id != request.replica.id)
                }
            }
    }

    fn build_primary(&self) -> bool {
        self.phase == Phase::Ready && (self.fm_primary || self.persisted_build_primary())
    }

    pub fn remote_idle(&self, target: &NodeInstance) -> Option<&RemoteIdle> {
        self.remote_idles
            .iter()
            .find(|remote| &remote.target == target)
    }

    fn remote_idle_mut(&mut self, target: &NodeInstance) -> Option<&mut RemoteIdle> {
        self.remote_idles
            .iter_mut()
            .find(|remote| &remote.target == target)
    }
}

pub(super) fn admit(
    source: &NodeInstance,
    generation: &GenerationHeader,
    admission: &Admission,
    peer: Option<&NodeInstance>,
) -> Result<()> {
    if peer != Some(source) || source == &admission.local_node {
        return Err(Failure::Admission(
            "message requires the exact original peer",
        ));
    }
    if generation.for_fm_replica {
        return Err(Failure::Unsupported("FM-service peer creation is gated"));
    }
    Ok(())
}

pub(super) fn creation_reply(state: &EntityState, body: &AddInstance, error: i64) -> Effect {
    if let Some(peer) = &state.peer_creation {
        Effect::PeerCreateReplicaReply {
            target: peer.source.clone(),
            body: Box::new(CreateReplicaReply {
                unit: body.unit.clone(),
                replica: body.replica.clone(),
                error,
            }),
        }
    } else {
        reply(body, error, state.fm_primary)
    }
}

pub(super) fn same_create_unit(request: &FailoverUnit, stored: &FailoverUnit) -> bool {
    // Initial creation fills unset sizes from the service description.
    request == stored
        || (request.target == 0
            && request.minimum == 0
            && request.id == stored.id
            && request.consistency == stored.consistency
            && request.current == stored.current
            && request.previous == stored.previous)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum IdleRetry {
    Reply,
    Drop,
}

/// A newer Primary can retire the current volatile lifetime, not adopt it.
pub(super) fn idle_epoch_retry(
    current: &EntityState,
    request: &AddInstance,
    source: &NodeInstance,
    history: &ReplicaDeactivationInfo,
) -> Option<IdleRetry> {
    let stored = &current.body;
    let origin = current.peer_creation.as_ref()?;
    if current.phase != Phase::Ready
        || !current.peer_opened_lifetime()
        || current.reconfiguration.is_some()
        || current.swap.is_some()
        || stored.replica.current_role != NativeReplicaRole::Idle
        || request.replica.node != stored.replica.node
        || request.replica.id != stored.replica.id
        || request.replica.instance != stored.replica.instance
        || !matches!(
            request.replica.current_role,
            NativeReplicaRole::Idle | NativeReplicaRole::Secondary
        )
    {
        return None;
    }
    let mut unit = request.unit.clone();
    unit.current = stored.unit.current;
    if request.replica.current_role == NativeReplicaRole::Secondary
        && unit.previous == stored.unit.current
    {
        unit.previous = stored.unit.previous;
    }
    let mut service = request.service.clone();
    if service.version == current.requested_version {
        service.version = stored.service.version.clone();
    }
    if !same_create_unit(&unit, &stored.unit) || service != stored.service {
        return None;
    }
    let epoch = request.unit.current;
    let baseline = if stored.unit.previous == Epoch::default() {
        stored.unit.current
    } else {
        stored.unit.previous
    };
    if baseline.primary().older_than(epoch.primary())
        && (history == &origin.deactivation
            || (history.catchup_lsn >= 0
                && history.epoch.primary() == epoch.primary()
                && !epoch.older_than(history.epoch)))
    {
        return Some(IdleRetry::Drop);
    }
    (epoch.primary() == baseline.primary()
        && request.replica.current_role == NativeReplicaRole::Idle
        && source == &origin.source
        && history.epoch.primary() == origin.deactivation.epoch.primary()
        && !epoch.older_than(history.epoch)
        && history.catchup_lsn == origin.deactivation.catchup_lsn)
        .then_some(IdleRetry::Reply)
}

/// SendReplicaDroppedMessage describes the tombstone. StaleRequest instead
/// echoes the incoming replica and goes to this request's sender.
pub(super) fn closed_create_retry(
    current: &EntityState,
    request: &AddInstance,
    source: &NodeInstance,
) -> Result<Transition> {
    let mut effects = Vec::new();
    if !current.local_deleted {
        if current.fm_stage == FmStage::None {
            return Err(Failure::Unsupported("unqualified closed replica report"));
        }
        effects.push(Effect::ReplicaUp(Box::new(lifecycle::report(current))));
    }
    if request.replica.instance < current.body.replica.instance {
        effects.push(Effect::PeerCreateReplicaReply {
            target: source.clone(),
            body: Box::new(CreateReplicaReply {
                unit: current.body.unit.clone(),
                replica: request.replica.clone(),
                error: lifecycle::STALE_REQUEST,
            }),
        });
    }
    if effects.is_empty() {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    Ok(Transition {
        update: Update::None,
        effects,
        disposition: Disposition::Applied,
    })
}

pub(super) fn start_remote(
    work: &Submission,
    current: Option<&EntityState>,
    admission: &Admission,
    peer: Option<&NodeInstance>,
) -> Result<Transition> {
    if current.is_some_and(|s| s.body.service.persisted) {
        return Err(Failure::Unsupported(
            "persisted Idle creation requires FM AddReplica",
        ));
    }
    let target: Replica = from_slice(&work.bytes)
        .map_err(|_| Failure::Admission("invalid remote Idle descriptor"))?;
    if current.is_some_and(|state| {
        state.remote_idles.iter().any(|remote| {
            remote.fm_request.is_some()
                && (remote.target == target.node
                    || (remote.target.id == target.node.id
                        && remote.body.replica.0.unit == state.body.unit
                        && repair_pair(state)))
        })
    }) {
        return Err(Failure::Unsupported("FM owns this remote Idle"));
    }
    create_remote(target, current, admission, peer)
}

fn create_remote(
    target: Replica,
    current: Option<&EntityState>,
    admission: &Admission,
    peer: Option<&NodeInstance>,
) -> Result<Transition> {
    let current = current.ok_or(Failure::Admission(
        "remote creation needs an existing Primary",
    ))?;
    let spare = reconfiguration::completed_configuration(current).is_some_and(|c| {
        c.unit.current == current.body.unit.current
            && valid_stateful_sizes(&c.service)
            && c.unit.target >= 2
            && c.replicas
                .0
                .iter()
                .filter(|r| r.current_role.is_active())
                .count()
                <= c.unit.target as usize
            && !c
                .replicas
                .0
                .iter()
                .any(|r| r.node.id == target.node.id || r.id == target.id)
            && current.remote_idles.iter().all(|idle| {
                c.replicas
                    .0
                    .iter()
                    .any(|r| r.node == idle.target && r.current_role.is_active())
            })
    });
    let repair = current.persisted_failover_complete()
        || spare
        || (completed_primary_failover(current)
            || reconfiguration::completed_secondary_removal(current))
            && current.body.replica.current_role == NativeReplicaRole::Primary
            && reconfiguration::completed_configuration(current).is_some_and(|c| {
                !c.replicas
                    .0
                    .iter()
                    .any(|r| r.node == target.node && r.current_role.is_active())
            })
            && current
                .reconfiguration
                .iter()
                .map(|c| &c.request)
                .chain(current.swap.iter().map(|s| &s.intent))
                .any(|body| {
                    body.replicas.0.iter().any(|r| {
                        (r.node == target.node
                            || (r.node.id == target.node.id
                                && r.node.instance < target.node.instance
                                && matches!(
                                    r.current_role,
                                    NativeReplicaRole::None | NativeReplicaRole::Secondary
                                )
                                && r.state == NativeReplicaState::Dropped))
                            && !r.up
                            && matches!(
                                r.current_role,
                                NativeReplicaRole::None | NativeReplicaRole::Secondary
                            )
                            && target.id > r.id
                            && target.instance > r.instance
                    })
                });
    if current.reconfiguration.is_some() && !retired_configuration(current) && !repair {
        return Err(Failure::Unsupported(
            "active-configuration replica changes are gated",
        ));
    }
    if let Some(retired) = current
        .reconfiguration
        .as_ref()
        .filter(|_| retired_configuration(current))
    {
        if retired
            .request
            .replicas
            .0
            .iter()
            .filter(|r| r.node != admission.local_node)
            .any(|r| target.id <= r.id || target.instance <= r.instance)
        {
            return Err(Failure::Unsupported(
                "retired configuration requires a fresh replica incarnation",
            ));
        }
    }
    if !admission.node_open || !admission.owner_ready || !admission.node_activated {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    let deactivation = current.primary_deactivation.ok_or(Failure::Unsupported(
        "remote creation requires initial Primary deactivation",
    ))?;
    if !current.build_primary()
        || (current.peer_creation.is_some() && !repair)
        || current.body.replica.current_role != NativeReplicaRole::Primary
        || current.body.replica.state != NativeReplicaState::Ready
        || current.runtime.is_none()
        || current.body.replica.replication_endpoint.is_empty()
        || peer != Some(&target.node)
        || target.node.id == admission.local_node.id
        || target.id == current.body.replica.id
        || target.id < 0
        || target.instance < 0
        || target.current_role != NativeReplicaRole::Idle
        || target.previous_role != NativeReplicaRole::None
        || target.state != NativeReplicaState::InBuild
        || !target.up
        || target.version != current.body.service.version
        || !target.service_endpoint.is_empty()
        || !target.replication_endpoint.is_empty()
        || (deactivation != (current.body.unit.current, 0)
            && !retired_configuration(current)
            && !repair)
    {
        return Err(Failure::Unsupported(
            "not the admitted fresh remote Idle profile",
        ));
    }
    let body = CreateReplica::new(
        AddInstance {
            unit: current.body.unit.clone(),
            replica: target.clone(),
            service: current.body.service.clone(),
        },
        ReplicaDeactivationInfo {
            epoch: deactivation.0,
            catchup_lsn: deactivation.1,
        },
    );
    if let Some(previous) = current.remote_idle(&target.node) {
        if previous.body.as_ref() != &body || previous.target != target.node {
            let old = &previous.body.replica.0.replica;
            if previous.target != target.node
                || previous.fm_request.is_none()
                || previous
                    .removal
                    .as_ref()
                    .is_none_or(|removal| removal.result != Some(0) || removal.fm_request.is_none())
                || target.id <= old.id
                || target.instance <= old.instance
            {
                return Err(Failure::Unsupported(
                    "fresh Idle requires completed original FM removal",
                ));
            }
        } else if previous.reply.is_some() || previous.removal.is_some() {
            return Ok(Transition::ignored(Disposition::IgnoredStale));
        }
    }
    let mut state = current.clone();
    let remote = RemoteIdle {
        target: target.node.clone(),
        body: Arc::new(body.clone()),
        reply: None,
        build: None,
        removal: None,
        fm_request: None,
        fm_operation: None,
        ready: false,
    };
    if let Some(previous) = state.remote_idle_mut(&target.node) {
        *previous = remote;
    } else {
        if state.remote_idles.len() >= MAX_CONFIGURATION_REPLICAS - 1
            || state
                .remote_idles
                .iter()
                .any(|r| r.body.replica.0.replica.id == target.id)
        {
            return Err(Failure::Unsupported(
                "remote replica capacity or duplicate identity",
            ));
        }
        state.remote_idles.push(remote);
    }
    state.update_remote_configuration(target.clone());
    Ok(lifecycle::changed(
        state,
        vec![Effect::PeerCreateReplica {
            target: target.node,
            body: Box::new(body),
        }],
        current.body.service.persisted,
    ))
}

fn repair_pair(current: &EntityState) -> bool {
    let unit = &current.body.unit;
    !current.body.service.persisted
        && (unit.target, unit.minimum) == (3, 2)
        && (completed_primary_failover(current)
            || reconfiguration::completed_secondary_removal(current))
}

// A removed repair Idle stays replayable until a fresh FM Add for the same
// Node succeeds. Never retire it just because the transport was rebound.
fn supersede_repair_idle(current: &EntityState, target: &Replica) -> Result<Option<EntityState>> {
    if !repair_pair(current) {
        return Ok(None);
    }
    let unit = &current.body.unit;
    let mut repairs =
        current.remote_idles.iter().enumerate().filter(|(_, idle)| {
            idle.target.id == target.node.id && idle.body.replica.0.unit == *unit
        });
    let Some((index, old)) = repairs.next() else {
        return Ok(None);
    };
    let previous = &old.body.replica.0;
    if repairs.next().is_some()
        || old.target.instance >= target.node.instance
        || previous.replica.id >= target.id
        || previous.replica.instance >= target.instance
        || previous.service != current.body.service
        || old.fm_request.as_deref() != Some(previous)
        || old.reply.as_ref().is_none_or(|reply| reply.error != 0)
        || old.removal.as_ref().is_none_or(|removal| {
            removal.fm_request.is_none()
                || removal.result != Some(0)
                || removal.replica.state != NativeReplicaState::Dropped
        })
        || current.configuration.as_ref().is_none_or(|c| {
            c.unit != *unit
                || c.service != current.body.service
                || c.replicas.0.len() != 2
                || c.replicas.0.iter().any(|r| {
                    !r.current_role.is_active()
                        || !r.up
                        || r.state != NativeReplicaState::Ready
                        || r.node.id == target.node.id
                        || r.id == target.id
                })
        })
    {
        return Err(Failure::Unsupported(
            "repair replacement requires one retired FM Idle and two surviving voters",
        ));
    }
    let mut state = current.clone();
    state.remote_idles.remove(index);
    Ok(Some(state))
}

pub(super) fn add_from_fm(
    work: &Submission,
    current: Option<&EntityState>,
    source: &NodeInstance,
    generation: &GenerationHeader,
    admission: &Admission,
    peer: Option<&NodeInstance>,
) -> Result<Transition> {
    if source != &admission.fm_source {
        return Err(Failure::Admission("configured FM session mismatch"));
    }
    if generation.for_fm_replica {
        return Err(Failure::Unsupported("FM-service replica build is gated"));
    }
    if generation.number.older_than(&admission.generation) {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let body: AddReplica =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid AddReplica body"))?;
    let Some(current) = current.filter(|state| state.build_primary()) else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    if !admission.node_open || !admission.owner_ready || !admission.node_activated {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    if body.unit.current.older_than(current.body.unit.current) {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    if body.unit != current.body.unit || body.service != current.body.service {
        return Err(Failure::Unsupported(
            "AddReplica requires the original FT and service",
        ));
    }
    if current.body.service.persisted
        && (generation.number != admission.generation
            || peer != Some(&body.replica.node)
            || !current.accepts_persisted_build(&body))
    {
        return Err(Failure::Admission("invalid persisted Idle request"));
    }
    if let Some(remote) = current.remote_idle(&body.replica.node) {
        if body.replica.node == remote.target
            && body.replica.instance < remote.body.replica.0.replica.instance
        {
            return Ok(Transition::ignored(Disposition::IgnoredStale));
        }
        if remote.fm_request.as_deref() != Some(&body) {
            if remote.fm_request.is_none()
                || body.replica.instance == remote.body.replica.0.replica.instance
            {
                return Err(Failure::Unsupported(
                    "manual-build adoption or changed same-lifetime AddReplica is gated",
                ));
            }
            let target = body.replica.node.clone();
            let mut transition =
                create_remote(body.replica.clone(), Some(current), admission, peer)?;
            if let Update::Memory(state) = &mut transition.update {
                let remote = state.remote_idle_mut(&target).expect("created remote");
                remote.fm_request = Some(Arc::new(body));
                remote.fm_operation = Some(work.id);
            }
            return Ok(transition);
        }
        if remote.removal.is_some() {
            return Ok(Transition::ignored(Disposition::IgnoredStale));
        }
        if let Some(reply) = remote.add_reply() {
            return Ok(lifecycle::changed(
                current.clone(),
                vec![Effect::AddReplicaReply(reply)],
                false,
            ));
        }
        if remote.reply.is_some() {
            if current.body.service.persisted
                && remote
                    .build
                    .as_ref()
                    .is_some_and(|b| b.result == Some(ALREADY_EXISTS))
            {
                // The RAP refresh echoes only the voters. Keep one owner
                // until it completes, even with two outstanding Idle builds.
                if current.remote_idles.iter().any(|r| {
                    r.target != remote.target && r.build.as_ref().is_some_and(|b| b.refresh_pending)
                }) {
                    return Ok(Transition::ignored(Disposition::IgnoredPending));
                }
                let mut state = current.clone();
                state
                    .remote_idle_mut(&remote.target)
                    .expect("opened Idle")
                    .build
                    .as_mut()
                    .unwrap()
                    .refresh_pending = true;
                let configuration =
                    current
                        .quorum_repair_base()
                        .cloned()
                        .unwrap_or_else(|| Configuration {
                            unit: current.body.unit.clone(),
                            service: current.body.service.clone(),
                            replicas: fubst::serde::ObjectArray(vec![current.body.replica.clone()]),
                        });
                let effect = Effect::UpdateConfiguration {
                    body: Box::new(configuration),
                    local: Box::new(current.body.replica.clone()),
                    registration: current.runtime.clone().expect("open Primary"),
                    flags: NativeProxyFlags::NONE,
                };
                return Ok(lifecycle::changed(state, vec![effect], false));
            }
            return start_build(Some(current), admission, peer);
        }
        return Ok(lifecycle::changed(
            current.clone(),
            vec![Effect::PeerCreateReplica {
                target: remote.target.clone(),
                body: Box::new((*remote.body).clone()),
            }],
            false,
        ));
    }
    let replacement = supersede_repair_idle(current, &body.replica)?;
    let current = replacement.as_ref().unwrap_or(current);
    let target = body.replica.node.clone();
    let mut transition = create_remote(body.replica.clone(), Some(current), admission, peer)?;
    if let Update::Memory(state) | Update::Durable(state) = &mut transition.update {
        let remote = state.remote_idle_mut(&target).expect("created remote");
        remote.fm_request = Some(Arc::new(body));
        remote.fm_operation = Some(work.id);
    }
    Ok(transition)
}

pub(super) fn refresh_build(work: &Submission, current: &EntityState) -> Result<Transition> {
    let reply: ConfigurationCompletion =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid build refresh"))?;
    let Some(index) = current
        .remote_idles
        .iter()
        .position(|remote| remote.build.as_ref().is_some_and(|b| b.refresh_pending))
    else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    if !reply.flags.is_empty()
        || reply.unit != current.body.unit
        || reply.local != current.body.replica
        || reply.replicas.0.as_slice()
            != current
                .quorum_repair_base()
                .map_or(std::slice::from_ref(&current.body.replica), |c| {
                    c.replicas.0.as_slice()
                })
    {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let mut state = current.clone();
    if reply.error == 0 {
        // A refresh is not copy completion. Wait for another explicit FM Add.
        state.remote_idles[index].build = None;
    } else {
        state.remote_idles[index]
            .build
            .as_mut()
            .unwrap()
            .refresh_pending = false;
    }
    Ok(lifecycle::changed(state, vec![], false))
}

pub(super) fn complete_remote(
    work: &Submission,
    current: Option<&EntityState>,
    source: &NodeInstance,
    generation: &GenerationHeader,
    admission: &Admission,
    peer: Option<&NodeInstance>,
) -> Result<Transition> {
    admit(source, generation, admission, peer)?;
    if generation.number.older_than(&admission.generation) {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let body: CreateReplicaReply = from_slice(&work.bytes)
        .map_err(|_| Failure::Admission("invalid peer CreateReplica reply"))?;
    let Some(current) = current.filter(|state| state.build_primary()) else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    let Some(pending) = current.remote_idle(source) else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    let expected = &pending.body.replica.0;
    if current.body.service.persisted && generation.number != admission.generation {
        return Err(Failure::Admission("wrong persisted Idle generation"));
    }
    if pending.target != *source
        || current.body.unit != expected.unit
        || body.unit != expected.unit
        || body.replica.node != expected.replica.node
        || body.replica.id != expected.replica.id
        || body.replica.instance != expected.replica.instance
    {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    if pending.removal.is_some() {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    if let Some(previous) = &pending.reply {
        if previous != &body || pending.fm_request.is_none() {
            return Ok(Transition::ignored(Disposition::IgnoredStale));
        }
        if current.body.service.persisted {
            // A duplicate peer reply does not retry a failed copy. FM owns retry.
            return Ok(Transition::ignored(Disposition::IgnoredPending));
        }
        if let Some(reply) = pending.add_reply() {
            return Ok(lifecycle::changed(
                current.clone(),
                vec![Effect::AddReplicaReply(reply)],
                false,
            ));
        }
        return start_build(Some(current), admission, peer);
    }
    if current.body.service.persisted
        && (!replica_upload::valid_idle(&current.body, &body.replica)
            || body.replica.state != NativeReplicaState::InBuild)
    {
        return Err(Failure::Admission("invalid persisted Idle creation result"));
    }
    if body.error == 0
        && (body.replica.current_role != NativeReplicaRole::Idle
            || body.replica.previous_role != NativeReplicaRole::None
            || body.replica.state != NativeReplicaState::InBuild
            || !body.replica.up
            || body.replica.version.version != expected.replica.version.version
            || !body.replica.service_endpoint.is_empty()
            || body.replica.replication_endpoint.is_empty())
    {
        return Err(Failure::Admission(
            "peer reply is not an opened InBuild Idle",
        ));
    }
    let mut state = current.clone();
    let succeeded = body.error == 0;
    if succeeded {
        state.update_remote_configuration(body.replica.clone());
    } else {
        state.remove_remote_configuration(source);
    }
    state
        .remote_idle_mut(source)
        .expect("checked remote owner")
        .reply = Some(body);
    if state
        .remote_idle(source)
        .expect("checked remote")
        .fm_request
        .is_some()
    {
        if succeeded {
            return start_build(Some(&state), admission, peer);
        }
        let reply = state
            .remote_idle(source)
            .and_then(RemoteIdle::add_reply)
            .expect("failed Open reply");
        return Ok(lifecycle::changed(
            state,
            vec![Effect::AddReplicaReply(reply)],
            current.body.service.persisted,
        ));
    }
    Ok(lifecycle::changed(state, vec![], false))
}

pub(super) fn start_build(
    current: Option<&EntityState>,
    admission: &Admission,
    peer: Option<&NodeInstance>,
) -> Result<Transition> {
    let current = current.ok_or(Failure::Admission("build requires an existing Primary"))?;
    if !admission.node_open || !admission.owner_ready || !admission.node_activated {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    let target = peer.ok_or(Failure::Unsupported("manual multi-peer build is gated"))?;
    let remote = current
        .remote_idle(target)
        .ok_or(Failure::Unsupported("no opened peer Idle"))?;
    if remote.removal.is_some() {
        return Err(Failure::Unsupported("peer Idle removal is terminal"));
    }
    let reply = remote
        .reply
        .as_ref()
        .filter(|reply| reply.error == 0)
        .ok_or(Failure::Unsupported("peer Open has not succeeded"))?;
    let registration = current
        .runtime
        .as_ref()
        .ok_or(Failure::Unsupported("no original runtime"))?;
    if !current.build_primary()
        || current.body.replica.current_role != NativeReplicaRole::Primary
        || (current.peer_creation.is_some()
            && !completed_primary_change(current)
            && !reconfiguration::completed_secondary_removal(current))
        || peer != Some(&remote.target)
    {
        return Err(Failure::Unsupported(
            "build requires the original current Primary and peer",
        ));
    }
    if remote
        .build
        .as_ref()
        .is_some_and(|build| build.result == Some(0))
    {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let mut state = current.clone();
    let body = remote
        .build
        .as_ref()
        .map_or_else(|| current.body.clone(), |build| build.body.clone());
    state.remote_idle_mut(target).expect("checked remote").build = Some(RemoteBuild {
        body: body.clone(),
        result: None,
        refresh_pending: false,
        detail: ProxyErrorDetail::default(),
    });
    Ok(lifecycle::changed(
        state,
        vec![Effect::BuildIdle {
            body,
            replica: Box::new(reply.replica.clone()),
            registration: registration.clone(),
        }],
        current.body.service.persisted && remote.build.is_none(),
    ))
}

pub(super) fn complete_build(
    work: &Submission,
    current: Option<&EntityState>,
) -> Result<Transition> {
    let event: BuildCompletion =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid build completion"))?;
    let Some(current) = current.filter(|state| state.build_primary()) else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    let Some(remote) = current.remote_idle(&event.remote.node) else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    let Some(build) = &remote.build else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    if remote.removal.is_some()
        || build.result == Some(0)
        || (current.body.service.persisted && build.result.is_some())
        || !matches_local(&build.body, &event)
        || remote
            .reply
            .as_ref()
            .is_none_or(|reply| reply.error != 0 || reply.replica != event.remote)
    {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let mut state = current.clone();
    let build = state
        .remote_idle_mut(&event.remote.node)
        .expect("checked remote")
        .build
        .as_mut()
        .expect("checked build");
    build.result = Some(event.error);
    build.detail = event.detail;
    let remote = state
        .remote_idle_mut(&event.remote.node)
        .expect("checked remote");
    if event.error == 0 && remote.fm_request.is_some() {
        remote.ready = true;
    }
    let mut description = remote
        .reply
        .as_ref()
        .expect("opened remote")
        .replica
        .clone();
    description.state = if event.error == 0 {
        NativeReplicaState::Ready
    } else {
        NativeReplicaState::InBuild
    };
    let effects = remote
        .add_reply()
        .map(Effect::AddReplicaReply)
        .into_iter()
        .collect();
    state.update_remote_configuration(description);
    Ok(lifecycle::changed(
        state,
        effects,
        current.body.service.persisted && event.error == 0,
    ))
}

fn removable_idle(current: &EntityState, target: &NodeInstance) -> bool {
    if current.reconfiguration.is_none() && current.swap.is_none() {
        return current.peer_creation.is_none();
    }
    current
        .reconfiguration
        .as_ref()
        .is_none_or(|c| c.stage == ConfigurationStage::Complete)
        && current
            .swap
            .as_ref()
            .is_none_or(|s| s.stage == SwapStage::Complete)
        && reconfiguration::completed_configuration(current).is_some_and(|c| {
            c.unit.current == current.body.unit.current
                && !c
                    .replicas
                    .0
                    .iter()
                    .any(|r| r.node == *target && r.current_role.is_active())
        })
}

pub(super) fn start_removal(
    current: Option<&EntityState>,
    admission: &Admission,
    peer: Option<&NodeInstance>,
) -> Result<Transition> {
    let current = current.ok_or(Failure::Admission("removal requires an existing Primary"))?;
    let target = peer.ok_or(Failure::Unsupported("manual multi-peer removal is gated"))?;
    if !removable_idle(current, target) {
        return Err(Failure::Unsupported(
            "configured-secondary removal is gated",
        ));
    }
    if !admission.node_open || !admission.owner_ready || !admission.node_activated {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    let remote = current
        .remote_idle(target)
        .ok_or(Failure::Unsupported("no opened peer Idle"))?;
    let reply = remote
        .reply
        .as_ref()
        .filter(|reply| reply.error == 0)
        .ok_or(Failure::Unsupported("peer Open has not succeeded"))?;
    let registration = current
        .runtime
        .as_ref()
        .ok_or(Failure::Unsupported("no original runtime"))?;
    if current.phase != Phase::Ready
        || !current.fm_primary
        || current.body.replica.current_role != NativeReplicaRole::Primary
        || peer != Some(&remote.target)
    {
        return Err(Failure::Unsupported(
            "removal requires the original current Primary and peer",
        ));
    }
    if remote
        .removal
        .as_ref()
        .is_some_and(|removal| removal.result == Some(0))
    {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let mut removal = remote.removal.clone().unwrap_or_else(|| {
        let mut replica = reply.replica.clone();
        // Native RA InDrop maps to Dropped on the RAP wire, not remote deletion.
        replica.state = NativeReplicaState::Dropped;
        RemoteRemoval {
            body: current.body.clone(),
            replica,
            fm_request: None,
            fm_operation: None,
            rap_operation: None,
            result: None,
            detail: ProxyErrorDetail::default(),
        }
    });
    removal.result = None;
    let effect = Effect::RemoveIdle {
        body: removal.body.clone(),
        replica: Box::new(removal.replica.clone()),
        registration: registration.clone(),
    };
    let mut state = current.clone();
    let remote = state.remote_idle_mut(target).expect("checked remote");
    remote.ready = false;
    remote.removal = Some(removal);
    let description = remote.removal.as_ref().expect("removal").replica.clone();
    state.update_remote_configuration(description);
    Ok(lifecycle::changed(state, vec![effect], false))
}

impl EntityState {
    /// An unknown Idle can be acknowledged without creating a live peer or
    /// completion record. A different incarnation or a member is not absent.
    pub fn absent_idle(&self, replica: &Replica) -> bool {
        !self.body.service.persisted
            && replica.node.id != self.body.replica.node.id
            && replica.id != self.body.replica.id
            && replica.id >= 0
            && replica.instance >= 0
            && replica.previous_role == NativeReplicaRole::None
            && ((replica.current_role == NativeReplicaRole::Idle
                && matches!(
                    replica.state,
                    NativeReplicaState::InBuild | NativeReplicaState::Ready
                ))
                || (replica.current_role == NativeReplicaRole::None
                    && !replica.up
                    && replica.state == NativeReplicaState::Dropped))
            && !self
                .remote_idles
                .iter()
                .any(|r| r.target.id == replica.node.id)
            && self.configuration.as_ref().is_none_or(|c| {
                !c.replicas
                    .0
                    .iter()
                    .any(|r| r.node.id == replica.node.id || r.id == replica.id)
            })
            && removable_idle(self, &replica.node)
    }

    /// InDrop is not complete after a RAP error. The original FM removal
    /// still owns the repair Idle until a successful completion arrives.
    pub fn pending_repair_removal(&self) -> Option<&RemoteRemoval> {
        if !repair_pair(self) {
            return None;
        }
        self.remote_idles.iter().find_map(|idle| {
            let removal = idle.removal.as_ref()?;
            let request = removal.fm_request.as_ref()?;
            (request.unit == self.body.unit
                && idle.body.replica.0.unit == self.body.unit
                && request.replica.node == idle.target
                && idle.fm_request.as_deref() == Some(&idle.body.replica.0)
                && removal.fm_operation.is_some()
                && removal.result != Some(0))
            .then_some(removal)
        })
    }
}

pub(super) fn remove_from_fm(
    work: &Submission,
    current: Option<&EntityState>,
    source: &NodeInstance,
    generation: &GenerationHeader,
    admission: &Admission,
    peer: Option<&NodeInstance>,
) -> Result<Transition> {
    if source != &admission.fm_source {
        return Err(Failure::Admission("configured FM session mismatch"));
    }
    if generation.for_fm_replica {
        return Err(Failure::Unsupported("FM-service replica removal is gated"));
    }
    if generation.number.older_than(&admission.generation) {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let body: RemoveReplica =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid RemoveReplica body"))?;
    let Some(current) = current.filter(|state| state.phase == Phase::Ready && state.fm_primary)
    else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    if !admission.node_open || !admission.owner_ready || !admission.node_activated {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    if body.unit.current.older_than(current.body.unit.current) {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    if current.body.replica.current_role != NativeReplicaRole::Primary
        || current.body.replica.state != NativeReplicaState::Ready
        || !current.body.replica.up
        || current.runtime.is_none()
        || body.unit != current.body.unit
        || body.service != current.body.service
        || !removable_idle(current, &body.replica.node)
        || peer != Some(&body.replica.node)
    {
        return Err(Failure::Unsupported(
            "removal requires the original current Primary and peer",
        ));
    }
    let Some(remote) = current.remote_idle(&body.replica.node) else {
        if !current.absent_idle(&body.replica) {
            return Err(Failure::Unsupported("removal target is not an absent Idle"));
        }
        return Ok(echo_removal(current, body));
    };
    let local_only = remote.reply.is_none() || remote.creation_failed();
    let expected = &remote.body.replica.0.replica;
    if body.replica.node == remote.target && body.replica.instance < expected.instance {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let mut replica = body.replica.clone();
    // OnReplicaDown drops a volatile non-member and clears its roles in FM.
    // RAP still needs the Primary's opened Idle, not that down descriptor.
    let dropped_repair = repair_pair(current)
        && !local_only
        && remote.body.replica.0.unit == current.body.unit
        && remote.body.replica.0.service == current.body.service
        && remote.fm_request.as_deref() == Some(&remote.body.replica.0)
        && !replica.up
        && replica.state == NativeReplicaState::Dropped
        && replica.current_role == NativeReplicaRole::None;
    if dropped_repair {
        replica.up = expected.up;
        replica.current_role = expected.current_role;
    }
    // FM may still have InBuild/empty endpoint after losing AddReplicaReply.
    replica.state = expected.state;
    replica.replication_endpoint = expected.replication_endpoint.clone();
    if replica != *expected
        || !(dropped_repair
            || matches!(
                body.replica.state,
                NativeReplicaState::InBuild | NativeReplicaState::Ready
            ))
        || (!body.replica.replication_endpoint.is_empty()
            && remote.reply.as_ref().is_none_or(|opened| {
                body.replica.replication_endpoint != opened.replica.replication_endpoint
            }))
    {
        return Err(Failure::Unsupported(
            "RemoveReplica requires the original Idle and FT",
        ));
    }
    if local_only && remote.fm_request.as_deref() != Some(&body) {
        return Err(Failure::Unsupported(
            "creation cleanup requires the original FM request",
        ));
    }
    if let Some(removal) = &remote.removal {
        if removal.fm_request.as_deref() != Some(&body) {
            return Err(Failure::Unsupported(
                "replacement or manual-removal adoption is gated",
            ));
        }
        if removal.result == Some(0) {
            // FinishRemoveIdleReplica already removed the live entry. Keep
            // the original RAP evidence, but answer as an absent Idle.
            return Ok(echo_removal(current, body));
        }
    }
    if local_only {
        let mut state = current.clone();
        let remote = state
            .remote_idle_mut(&body.replica.node)
            .expect("checked remote");
        remote.ready = false;
        // Native InCreate/absent-after-abort cleanup echoes FM without InDrop or RAP.
        remote.removal = Some(RemoteRemoval {
            body: current.body.clone(),
            replica: body.replica.clone(),
            fm_request: Some(Arc::new(body)),
            fm_operation: Some(work.id),
            rap_operation: None,
            result: Some(0),
            detail: ProxyErrorDetail::default(),
        });
        let reply = remote
            .remove_reply()
            .expect("completed local creation cleanup");
        state.remove_remote_configuration(&reply.replica.node);
        return Ok(lifecycle::changed(
            state,
            vec![Effect::RemoveReplicaReply(reply)],
            false,
        ));
    }
    let target = body.replica.node.clone();
    let mut transition = start_removal(Some(current), admission, peer)?;
    if let Update::Memory(state) = &mut transition.update {
        let removal = state
            .remote_idle_mut(&target)
            .expect("checked remote")
            .removal
            .as_mut()
            .expect("started removal");
        removal.fm_request = Some(Arc::new(body));
        removal.fm_operation = Some(work.id);
    }
    Ok(transition)
}

fn echo_removal(current: &EntityState, request: RemoveReplica) -> Transition {
    let reply = RemoveReplicaReply {
        unit: current.body.unit.clone(),
        replica: request.replica,
        error: 0,
    };
    lifecycle::changed(
        current.clone(),
        vec![Effect::RemoveReplicaReply(reply)],
        false,
    )
}

pub(super) fn complete_removal(
    work: &Submission,
    current: Option<&EntityState>,
) -> Result<Transition> {
    let event: RemovalCompletion =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid removal completion"))?;
    let Some(current) = current.filter(|state| state.phase == Phase::Ready && state.fm_primary)
    else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    let Some(removal) = current
        .remote_idle(&event.remote.node)
        .and_then(|remote| remote.removal.as_ref())
    else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    if removal.result == Some(0)
        || !matches_local(&removal.body, &event)
        || event.remote != removal.replica
    {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let mut state = current.clone();
    let removal = state
        .remote_idle_mut(&event.remote.node)
        .expect("checked remote")
        .removal
        .as_mut()
        .expect("checked removal");
    removal.result = Some(event.error);
    removal.rap_operation = (event.error == 0).then_some(work.id);
    removal.detail = event.detail;
    if reconfiguration::pending_admission_removal(current)
        .is_some_and(|r| r.replica == event.remote)
    {
        // RAP has retired the Idle session, not the down member of CC.
        let effects = if event.error == 0
            && state
                .reconfiguration
                .as_ref()
                .is_some_and(|c| c.stage == ConfigurationStage::End)
        {
            reconfiguration::pending_effects(&state)
        } else {
            vec![]
        };
        return Ok(lifecycle::changed(state, effects, false));
    }
    if event.error == 0 {
        state.remove_remote_configuration(&event.remote.node);
    }
    let effects = state
        .remote_idle(&event.remote.node)
        .and_then(RemoteIdle::remove_reply)
        .map(Effect::RemoveReplicaReply)
        .into_iter()
        .collect();
    Ok(lifecycle::changed(state, effects, false))
}

pub(super) fn matches_local(body: &AddInstance, event: &BuildCompletion) -> bool {
    let mut local = event.local.clone();
    // RAP may refresh progress while retaining this exact invocation identity.
    local.first_lsn = body.replica.first_lsn;
    local.last_lsn = body.replica.last_lsn;
    event.unit == body.unit && local == body.replica
}
