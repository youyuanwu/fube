//! No-data-loss failover of an admitted persisted 2/1 pair. One survivor
//! intersects every old write quorum, but only the new CC can grant writes.
use super::*;
use ConfigurationStage::{Complete, Status};
use NativeReplicaRole::{Idle, Primary, Secondary};
use NativeReplicaState::{InBuild, Ready, StandBy};

pub(super) struct Loss {
    intent: DoReconfiguration,
    generation: GenerationNumber,
    survivor: Arc<AddInstance>,
    predecessor: PersistedPeer,
}

#[derive(Clone)]
pub(super) struct Return {
    pub(super) generation: GenerationNumber,
    pub(super) primary: Replica,
    pub(super) replication_endpoint: String,
    pub(super) idle: AddReplica,
    pub(super) retained: Option<(Replica, ReplicaDeactivationInfo)>,
}

impl Return {
    fn accepts_create(
        &self,
        state: &EntityState,
        source: &NodeInstance,
        body: &AddInstance,
        history: &ReplicaDeactivationInfo,
    ) -> bool {
        self.primary.node == *source
            && self.idle == *body
            && history.epoch == self.idle.unit.current
            && self
                .retained
                .as_ref()
                .is_none_or(|(_, pinned)| pinned == history)
            && state.phase == Phase::Ready
            && state.body.replica.up
            && state.runtime.is_some()
            && state.usage.is_some()
            && if state.body.replica.current_role == Idle {
                state.peer_creation.as_ref().is_some_and(|origin| {
                    origin.source == *source && origin.deactivation == *history
                })
            } else {
                state.body.replica.state == StandBy
                    && state.body.replica.node == self.idle.replica.node
                    && state.body.replica.id == self.idle.replica.id
                    && state.body.replica.instance == self.idle.replica.instance
                    && state.body.replica.replication_endpoint == self.replication_endpoint
                    && state
                        .primary_deactivation
                        .is_some_and(|(_, floor)| history.catchup_lsn >= floor)
            }
    }

    pub(super) fn accepts_activation(&self, request: &Activate) -> bool {
        if let Some((_, history)) = &self.retained {
            return *history == request.deactivation
                && self.matches_quorum_admission(&request.configuration);
        }
        let mut expected = self.primary.clone();
        expected.previous_role = Primary;
        request
            .configuration
            .replicas
            .0
            .iter()
            .any(|r| without_progress(r.clone()) == expected)
    }
}

pub(super) fn without_progress(mut r: Replica) -> Replica {
    r.first_lsn = -1;
    r.last_lsn = -1;
    r
}

fn identity(r: &Replica) -> Replica {
    let mut result = without_progress(r.clone());
    result.service_endpoint.clear();
    result.replication_endpoint.clear();
    result
}

pub(super) fn next_epoch(old: Epoch) -> Result<Epoch> {
    let configuration = old
        .configuration
        .checked_add(0x1_0000_0001)
        .ok_or(Failure::Capacity)?;
    if configuration >> 32 != (old.configuration >> 32) + 1 {
        return Err(Failure::Capacity);
    }
    Ok(Epoch {
        configuration,
        ..old
    })
}

fn loss_intent(
    unit: &FailoverUnit,
    service: &Service,
    candidate: &Replica,
    former_primary: &Replica,
) -> Result<DoReconfiguration> {
    let mut intent = DoReconfiguration::default();
    let config = &mut intent.configuration;
    config.service = service.clone();
    config.unit = unit.clone();
    config.unit.previous = unit.current;
    config.unit.current = next_epoch(unit.current)?;
    let mut p = identity(candidate);
    p.previous_role = Secondary;
    p.current_role = Primary;
    let mut down = identity(former_primary);
    down.previous_role = Primary;
    down.current_role = NativeReplicaRole::None;
    down.up = false;
    config.replicas.0 = vec![p, down];
    Ok(intent)
}

impl PersistedPeer {
    pub fn validate_rejoin_promotion(
        &self,
        idle: &AddInstance,
        request: &DoReconfiguration,
    ) -> Result<()> {
        if !interrupted_secondary(idle)
            || self.remote.current_role != Primary
            || self.remote.previous_role != Primary
            || !self.remote.up
            || self.remote.state != Ready
            || *request != loss_intent(&idle.unit, &idle.service, &idle.replica, &self.remote)?
        {
            return Err(Failure::Admission("unexpected rejoin promotion"));
        }
        Ok(())
    }
}

impl EntityState {
    fn failover(&self) -> Option<&Reconfiguration> {
        self.reconfiguration.as_ref().filter(|r| {
            self.body.service.persisted && self.body.unit.target == 2
                && matches!(r.request.replicas.0.as_slice(), [p, down]
                    if p.previous_role == Secondary && p.current_role == Primary
                    && down.previous_role == Primary && down.current_role == NativeReplicaRole::None && !down.up)
        })
    }

    pub(super) fn persisted_failover_pending(&self) -> bool {
        self.failover().is_some_and(|r| r.stage != Complete)
    }

    pub(super) fn persisted_failover_complete(&self) -> bool {
        self.failover().is_some_and(|r| r.stage == Complete)
    }
}

fn owner(view: &View, id: EntityId) -> Result<&EntityState> {
    view.entities
        .get(&id)
        .filter(|s| {
            view.accepting
                && !s.fenced
                && view.node.activation.activated
                && view.stats.outstanding == 0
                && view.persisted_return.is_none()
        })
        .and_then(|s| s.committed.as_deref())
        .filter(|s| {
            s.phase == Phase::Ready
                && s.body.replica.up
                && s.runtime.is_some()
                && s.usage.is_some()
                && s.reconfiguration
                    .as_ref()
                    .is_none_or(|r| r.stage == Complete)
        })
        .ok_or(Failure::Admission("expected a stable live pair owner"))
}

impl Executor {
    /// Caller proves physical loss and FM retirement of this exact Primary.
    /// Pin the old PC and the single permitted new CC, without starting RAP.
    pub fn bind_persisted_primary_loss(
        &self,
        old: &AddInstance,
        peer: &PersistedPeer,
        fm: &FmSession,
    ) -> Result<()> {
        let mut view = lock(&self.shared.view);
        let state = owner(&view, old.unit.id.guid.0)?;
        let other = state.primary_loss_peer()?;
        let local = &state.body.replica;
        let rejoining_idle = interrupted_secondary(&state.body);
        let mut expected_unit = old.unit.clone();
        let pair_matches = match &view.recovery_peer {
            Some(binding) => {
                // LFUM omits live progress. Before Activate, only the destination
                // carries the temporary P/P and S/I roles at PC == CC.
                let mut primary = without_progress(old.replica.clone());
                let mut reported = local.clone();
                if rejoining_idle {
                    expected_unit.previous = expected_unit.current;
                    primary.previous_role = Primary;
                    reported.previous_role = NativeReplicaRole::None;
                    reported.current_role = Secondary;
                } else if peer.remote.state == InBuild {
                    reported.state = InBuild;
                }
                view.stats.effects == 0
                    && binding.matches_rejoining_survivor(state, &fm.generation, old, peer)
                    && other.remote == primary
                    && peer.remote == reported
            }
            None => {
                state.pair_recovery.is_none()
                    && other.remote == old.replica
                    && peer.remote == *local
            }
        };
        if !self.shared.settings.persisted_pair
            || view.persisted_failover.is_some()
            || !ready_persisted_pair(old)
            || old.replica.current_role != Primary
            || !(ready_persisted_secondary(&state.body) || rejoining_idle)
            || state.body.unit != expected_unit
            || state.body.service != old.service
            || other.history != peer.history
            || !pair_matches
            || fm.source != self.shared.fm_authority.source()
            || fm.generation != view.generations.receive
            || view.peers.as_slice() != std::slice::from_ref(&old.replica.node)
        {
            return Err(Failure::Admission("mismatched persisted Primary loss"));
        }
        let intent = loss_intent(&old.unit, &old.service, &peer.remote, &old.replica)?;
        let survivor = state.body.clone();
        view.persisted_failover = Some(Loss {
            intent,
            generation: fm.generation.clone(),
            survivor,
            predecessor: other,
        });
        view.recovery_peer = None;
        view.peers.clear();
        Ok(())
    }

    pub fn accepts_persisted_failover(&self, request: &DoReconfiguration) -> bool {
        let view = lock(&self.shared.view);
        view.persisted_failover.as_ref().is_some_and(|loss| {
            loss.generation == view.generations.receive && loss.intent == *request
        })
    }

    /// Match the StandBy with the survivor's completed one-member CC. Never
    /// infer a live route from a remote descriptor in either saved record.
    pub fn bind_persisted_return(
        &self,
        source: &NodeInstance,
        inventory: &LfumInventory,
    ) -> Result<()> {
        let invalid = || Failure::Admission("inconsistent former Primary rejoin");
        let mut view = lock(&self.shared.view);
        let [unit] = inventory.units.0.as_slice() else {
            return Err(invalid());
        };
        let state = owner(&view, unit.unit.id.guid.0)?;
        let local = &state.body.replica;
        if !self.shared.settings.persisted_pair
            || view.recovery_peer.is_some()
            || state.pair_recovery.is_some()
            || !view.peers.is_empty()
            || view.lfum_sequence == 0
            || view.generations.upload_pending
            || view.generations.send != view.generations.receive
            || inventory.upload == 0
            || !inventory.any_replica_found
            || inventory.owner != Owner::Fm
            || inventory.generation != view.generations.receive
            || inventory.source != self.shared.fm_authority.source()
            || unit.local_deleted
            || unit.service != state.body.service
            || unit.unit.previous != Epoch::default()
            || unit.intermediate != Epoch::default()
            || unit
                .replicas
                .0
                .iter()
                .any(|r| r.intermediate_role != NativeReplicaRole::None)
            || to_vec(unit).map_err(|_| Failure::Capacity)?.len()
                > self.shared.settings.max_command_bytes
        {
            return Err(invalid());
        }
        let (primary, standby, current) = if let Some(loss) = &view.persisted_failover {
            let [old, saved] = unit.replicas.0.as_slice() else {
                return Err(invalid());
            };
            let mut expected = loss.intent.configuration.replicas.0[1].clone();
            expected.previous_role = NativeReplicaRole::None;
            expected.current_role = Primary;
            expected.up = true;
            expected.state = StandBy;
            if source.id != expected.node.id || source.instance <= expected.node.instance {
                return Err(invalid());
            }
            expected.node = source.clone();
            expected.instance = expected.instance.checked_add(1).ok_or(Failure::Capacity)?;
            let mut survivor = identity(local);
            survivor.current_role = Secondary;
            survivor.state = loss.intent.configuration.replicas.0[0].state;
            if !state.persisted_failover_complete()
                || unit.report_from_primary
                || identity(&old.description) != expected
                || saved.description != survivor
                || unit.unit.current != loss.intent.configuration.unit.previous
            {
                return Err(invalid());
            }
            (
                without_progress(local.clone()),
                &old.description,
                &state.body.unit,
            )
        } else {
            let [new] = unit.replicas.0.as_slice() else {
                return Err(invalid());
            };
            let mut expected = state
                .persisted_membership()
                .and_then(|c| c.replicas.0.iter().find(|r| r.node == *source))
                .cloned()
                .ok_or_else(invalid)?;
            if expected.current_role != Secondary
                || !view.former_primary
                || !expected.up
                || !matches!(expected.state, Ready | InBuild)
                || !view.activation_seeded
                || !unit.report_from_primary
                || unit.unit.current != next_epoch(state.body.unit.current)?
            {
                return Err(invalid());
            }
            expected.current_role = Primary;
            expected.state = Ready;
            if identity(&new.description) != expected {
                return Err(invalid());
            }
            (new.description.clone(), local, &unit.unit)
        };
        let mut expected = state.body.unit.clone();
        expected.current = unit.unit.current;
        if expected != unit.unit
            || primary.service_endpoint.is_empty()
            || primary.replication_endpoint.is_empty()
            || (primary.first_lsn, primary.last_lsn) != (-1, -1)
            || standby.current_role != Primary
            || standby.state != StandBy
            || !standby.up
            || !standby.service_endpoint.is_empty()
            || standby.replication_endpoint.is_empty()
            || (standby.first_lsn, standby.last_lsn) != (-1, -1)
        {
            return Err(invalid());
        }
        let mut idle = identity(standby);
        idle.current_role = Idle;
        idle.state = InBuild;
        view.persisted_return = Some(Return {
            retained: None,
            primary,
            replication_endpoint: standby.replication_endpoint.clone(),
            generation: inventory.generation.clone(),
            idle: AddInstance {
                unit: current.clone(),
                replica: idle,
                service: unit.service.clone(),
            },
        });
        view.peers.push(source.clone());
        Ok(())
    }

    pub fn accepts_return_create(&self, request: &CreateReplica, source: &NodeInstance) -> bool {
        let view = lock(&self.shared.view);
        view.persisted_return.as_ref().is_some_and(|r| {
            view.former_primary
                && r.generation == view.generations.receive
                && view
                    .entities
                    .get(&r.idle.unit.id.guid.0)
                    .filter(|s| !s.fenced)
                    .and_then(|s| s.committed.as_ref())
                    .is_some_and(|state| {
                        r.accepts_create(state, source, &request.replica.0, &request.deactivation)
                    })
        })
    }

    pub fn accepts_return_activation(&self, request: &Activate) -> bool {
        let view = lock(&self.shared.view);
        match &view.persisted_return {
            Some(r) if view.former_primary || r.retained.is_some() => {
                r.generation == view.generations.receive && r.accepts_activation(request)
            }
            _ => !view.former_primary,
        }
    }

    /// A reopened Secondary can become the Primary. Its former peer now
    /// replies on the bound return route, not the retired recovery round.
    pub fn accepts_return_reply(
        &self,
        reply: &AddInstanceReply,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> bool {
        let view = lock(&self.shared.view);
        view.persisted_failover.is_some()
            && !generation.for_fm_replica
            && generation.number == view.generations.receive
            && view.persisted_return.as_ref().is_some_and(|r| {
                let target = &r.idle.replica;
                r.generation == generation.number
                    && r.idle.unit.id == reply.unit.id
                    && target.node == *source
                    && reply.replica.node == *source
                    && target.id == reply.replica.id
                    && target.instance == reply.replica.instance
            })
    }

    pub fn accepts_return_target(&self, request: &AddReplica) -> bool {
        let view = lock(&self.shared.view);
        (view.persisted_failover.is_none()
            && view.quorum_loss.is_none()
            && view.persisted_return.is_none())
            || view
                .persisted_return
                .as_ref()
                .is_some_and(|r| r.generation == view.generations.receive && r.idle == *request)
    }
}

pub(super) fn transition(
    work: &Submission,
    state: &EntityState,
    admission: &Admission,
    view: &View,
) -> Option<Result<Transition>> {
    if view.persisted_failover.is_none() && view.persisted_return.is_none() {
        return None;
    }
    let stale = || Ok(Transition::ignored(Disposition::IgnoredStale));
    if !matches!(
        work.kind,
        Kind::DoReconfiguration { .. }
            | Kind::CompleteStatus
            | Kind::CompleteConfiguration(_)
            | Kind::RetryConfiguration
            | Kind::ProxyEndpoint
            | Kind::AddReplica { .. }
            | Kind::CreateReplica { .. }
            | Kind::CreateReplicaReply { .. }
            | Kind::CompleteBuild
            | Kind::Activate { .. }
            | Kind::ActivateReply { .. }
    ) {
        return None;
    }
    if !admission.node_open
        || !admission.owner_ready
        || !admission.node_activated
        || admission.fabric_upgrading
        || state.phase != Phase::Ready
        || !state.body.replica.up
        || state.runtime.is_none()
        || state.usage.is_none()
    {
        return Some(Ok(Transition::ignored(Disposition::IgnoredNotReady)));
    }
    if let Some(loss) = &view.persisted_failover {
        if loss.generation != admission.generation
            && (state.persisted_failover_pending()
                || (matches!(work.kind, Kind::DoReconfiguration { .. })
                    && from_slice::<DoReconfiguration>(&work.bytes).ok().as_ref()
                        == Some(&loss.intent)))
        {
            return Some(stale());
        }
        match &work.kind {
            Kind::DoReconfiguration {
                source,
                generation,
                origin,
            } if !state.persisted_failover_complete()
                && state.body.unit.current == loss.intent.configuration.unit.previous =>
            {
                if *source != admission.fm_source
                    || *origin != ReconfigurationOrigin::Fm
                    || generation.for_fm_replica
                    || generation.number != admission.generation
                    || generation.number != loss.generation
                    || from_slice::<DoReconfiguration>(&work.bytes).ok().as_ref()
                        != Some(&loss.intent)
                    || state.body != loss.survivor
                    || state.primary_loss_peer().ok().as_ref() != Some(&loss.predecessor)
                {
                    return Some(stale());
                }
                let mut state = state.clone();
                let request = loss.intent.configuration.clone();
                let body = Arc::make_mut(&mut state.body);
                body.unit = request.unit.clone();
                body.replica.previous_role = Secondary;
                body.replica.current_role = Primary;
                state.peer_creation = None;
                state.pair_recovery = None;
                let history = &loss.predecessor.history;
                state.primary_deactivation = Some((history.epoch, history.catchup_lsn));
                state.reconfiguration = Some(Reconfiguration {
                    request,
                    stage: Status,
                    error: 0,
                    secondary_loss: false,
                    history: vec![],
                    activated: vec![],
                    deactivated: vec![],
                });
                return Some(Ok(persisted_primary::commit(state)));
            }
            Kind::CompleteStatus | Kind::CompleteConfiguration(_) | Kind::RetryConfiguration
                if state.persisted_failover_pending() =>
            {
                return Some(persisted_primary::transition(work, state, admission));
            }
            Kind::CompleteConfiguration(_) | Kind::RetryConfiguration
                if state.pair_recovery.is_some() =>
            {
                // The peer is fenced but the FM may not have sent the new epoch yet.
                return Some(stale());
            }
            Kind::AddReplica { .. }
                if state.persisted_failover_complete()
                    && view.persisted_return.as_ref().is_none_or(|r| {
                        r.generation != admission.generation
                            || from_slice::<AddReplica>(&work.bytes).ok().as_ref() != Some(&r.idle)
                    }) =>
            {
                return Some(stale());
            }
            _ => {}
        }
    }
    let returning = view.persisted_return.as_ref()?;
    if returning.generation != admission.generation {
        return Some(stale());
    }
    if returning.idle.replica.node != admission.local_node {
        if returning.retained.is_some()
            && matches!(work.kind, Kind::AddReplica { .. })
            && (returning.primary.node != admission.local_node
                || from_slice::<AddReplica>(&work.bytes).ok().as_ref() != Some(&returning.idle))
        {
            return Some(stale());
        }
        if matches!(work.kind, Kind::CreateReplicaReply { .. })
            && from_slice::<CreateReplicaReply>(&work.bytes).is_ok_and(|reply| {
                reply.error == 0
                    && reply.replica.replication_endpoint != returning.replication_endpoint
            })
        {
            return Some(stale());
        }
        return None;
    }
    if matches!(work.kind, Kind::Activate { .. }) {
        let Ok(request) = from_slice::<Activate>(&work.bytes) else {
            return Some(stale());
        };
        if !returning.accepts_activation(&request) {
            return Some(stale());
        }
    }
    if let Kind::CreateReplica {
        source,
        generation,
        deactivation,
    } = &work.kind
    {
        let Ok(body) = from_slice::<AddInstance>(&work.bytes) else {
            return Some(stale());
        };
        if generation.for_fm_replica
            || generation.number != returning.generation
            || !returning.accepts_create(state, source, &body, deactivation)
        {
            return Some(stale());
        }
        if state.body.replica.current_role == Idle {
            return Some(Ok(Transition {
                update: Update::None,
                effects: vec![peer::creation_reply(state, &state.body, 0)],
                disposition: Disposition::Applied,
            }));
        }
        let mut state = state.clone();
        state.body = Arc::new(returning.idle.clone());
        state.phase = Phase::Opening;
        state.open_token = work.id;
        state.configuration = None;
        state.primary_deactivation = None;
        state.peer_creation = Some(PeerCreation {
            source: source.clone(),
            deactivation: deactivation.clone(),
            registration_error: None,
            open_error: None,
            host_down: false,
            close_started_open: false,
            close_completed: false,
            delete_operation: 0,
        });
        let effect = Effect::RuntimeOpen {
            token: work.id,
            body: state.body.clone(),
            registration: state.runtime.clone().unwrap(),
            flags: NativeProxyFlags::NONE,
        };
        return Some(Ok(lifecycle::changed(state, vec![effect], true)));
    }
    None
}
