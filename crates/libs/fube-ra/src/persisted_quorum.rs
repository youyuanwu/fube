//! Fenced Primary loss from the latest completed persisted 3/2 admission.
use super::*;
use persisted_failover::next_epoch;
use NativeReplicaRole::{Primary, Secondary};
use NativeReplicaState::Ready;

#[path = "quorum_return.rs"]
mod returning;

pub(super) struct Loss {
    fm: FmSession,
    first: DoReconfiguration,
    peer: NodeInstance,
    open_token: u64,
    history: ReplicaDeactivationInfo,
}

fn retired_view(mut stable: Configuration) -> Configuration {
    for r in &mut stable.replicas.0 {
        if r.current_role == Primary {
            r.up = false;
            r.state = NativeReplicaState::StandBy;
        }
        r.service_endpoint.clear();
        r.replication_endpoint.clear();
        r.first_lsn = -1;
        r.last_lsn = -1;
    }
    stable
}

impl Executor {
    /// The caller fences the former Primary's runtime and retires its FM route.
    /// Both surviving executors must independently match its final Down inventory.
    pub fn bind_persisted_quorum_loss(
        &self,
        retired: &EntityState,
        candidate: &NodeInstance,
        fm: &FmSession,
    ) -> Result<DoReconfiguration> {
        let invalid = || Failure::Admission("mismatched persisted quorum loss");
        let mut view = lock(&self.shared.view);
        let old = &retired.body;
        let state = view
            .entities
            .get(&old.unit.id.guid.0)
            .filter(|s| !s.fenced)
            .and_then(|s| s.committed.as_deref())
            .ok_or_else(invalid)?;
        let local = &state.body.replica;
        let stable = state.persisted_membership().ok_or_else(invalid)?;
        let down = retired_view(stable.clone());
        let origin = state.peer_creation.as_ref().ok_or_else(invalid)?;
        let completed = state
            .reconfiguration
            .as_ref()
            .filter(|c| c.stage == ConfigurationStage::Complete && c.error == 0)
            .ok_or_else(invalid)?;
        let peer = stable
            .replicas
            .0
            .iter()
            .find(|r| r.current_role == Secondary && r.node != local.node)
            .ok_or_else(invalid)?;
        if !self.shared.settings.persisted_quorum
            || !view.accepting
            || !view.node.activation.activated
            || view.stats.outstanding != 0
            || view.stats.effects != 0
            || view.entities.len() != 1
            || view.quorum_loss.is_some()
            || view.peers.len() != 2
            || !view.peers.contains(&peer.node)
            || !view.peers.contains(&old.replica.node)
            || fm.source != self.shared.fm_authority.source()
            || fm.generation != view.generations.receive
            || !retired.down_standby()
            || old.replica.current_role != Primary
            || retired.persisted_membership() != Some(&down)
            || !down.replicas.0.contains(&old.replica)
            || old.unit != stable.unit
            || old.service != stable.service
            || state.body.unit != stable.unit
            || state.body.service != stable.service
            || old.unit.previous != Epoch::default()
            || origin.source != old.replica.node
            || retired.primary_deactivation
                != Some((origin.deactivation.epoch, origin.deactivation.catchup_lsn))
            || state.phase != Phase::Ready
            || state.runtime.is_none()
            || state.usage.is_none()
            || state.swap.is_some()
            || state.progress_query.is_some()
            || reconfiguration::stable(&completed.request) != *stable
            || view.persisted_return.as_ref().is_some_and(|r| {
                !r.matches_quorum_admission(&completed.request)
                    || r.retained
                        .as_ref()
                        .is_none_or(|(_, history)| *history != origin.deactivation)
            })
            || local.current_role != Secondary
            || !stable.replicas.0.contains(local)
            || stable.replicas.0.len() != 3
            || !stable.replicas.0.iter().all(|r| r.up && r.state == Ready)
            || (candidate != &local.node && candidate != &peer.node)
        {
            return Err(invalid());
        }
        let mut first = DoReconfiguration {
            configuration: stable.clone(),
            ..Default::default()
        };
        let config = &mut first.configuration;
        config.unit.previous = old.unit.current;
        config.unit.current = next_epoch(old.unit.current)?;
        for r in &mut config.replicas.0 {
            r.previous_role = r.current_role;
            r.first_lsn = -1;
            r.last_lsn = -1;
            r.service_endpoint.clear();
            if r.current_role == Primary {
                r.current_role = NativeReplicaRole::None;
                r.up = false;
            } else if r.node == *candidate {
                r.current_role = Primary;
            }
        }
        let loss = Loss {
            fm: fm.clone(),
            first: first.clone(),
            peer: peer.node.clone(),
            open_token: state.open_token,
            history: origin.deactivation.clone(),
        };
        view.peers.retain(|p| *p == loss.peer);
        view.persisted_return = None;
        view.former_primary = false;
        view.quorum_loss = Some(loss);
        Ok(first)
    }

    pub fn accepts_quorum_failover(&self, request: &DoReconfiguration) -> bool {
        let view = lock(&self.shared.view);
        let Some(loss) = &view.quorum_loss else {
            return false;
        };
        view.entities
            .get(&request.configuration.unit.id.guid.0)
            .filter(|s| !s.fenced)
            .and_then(|s| s.committed.as_deref())
            .is_some_and(|s| loss.live(&view, s) && loss.accepts(s, request))
    }

    pub fn quorum_survivor(&self, id: EntityId, peer: &NodeInstance) -> bool {
        let view = lock(&self.shared.view);
        let Some(loss) = &view.quorum_loss else {
            return false;
        };
        peer == &loss.peer
            && view
                .entities
                .get(&id)
                .filter(|s| !s.fenced)
                .and_then(|s| s.committed.as_deref())
                .is_some_and(|s| loss.live(&view, s))
    }
}

impl Loss {
    fn live(&self, view: &View, state: &EntityState) -> bool {
        self.fm.generation == view.generations.receive
            && state.body.unit.id == self.first.configuration.unit.id
            && state.body.service == self.first.configuration.service
            && state.open_token == self.open_token
            && state.phase == Phase::Ready
            && state.body.replica.up
            && state.runtime.is_some()
            && state.usage.is_some()
            && view.peers.as_slice() == std::slice::from_ref(&self.peer)
    }

    fn accepts(&self, state: &EntityState, request: &DoReconfiguration) -> bool {
        if request.phase0_duration != i64::MAX {
            return false;
        }
        if let Some(swap) = &state.swap {
            return swap.intent == request.configuration
                && swap
                    .intent
                    .replicas
                    .0
                    .iter()
                    .any(|r| r.node == state.body.replica.node && r.current_role == Primary);
        }
        if self
            .first
            .configuration
            .replicas
            .0
            .iter()
            .any(|r| r.node == state.body.replica.node && r.current_role == Primary)
        {
            return self.first == *request && state.progress_query.is_none();
        }
        // E2 carries C's E1 range but never counts it as a fresh response.
        let Some(reply) = state.progress_query.as_ref().and_then(|q| q.reply.as_ref()) else {
            return false;
        };
        let mut next = self.first.clone();
        let Ok(epoch) = next_epoch(next.configuration.unit.current) else {
            return false;
        };
        next.configuration.unit.current = epoch;
        for r in &mut next.configuration.replicas.0 {
            if r.node == state.body.replica.node {
                r.current_role = Primary;
                r.first_lsn = reply.replica.replica.first_lsn;
                r.last_lsn = reply.replica.replica.last_lsn;
            } else if r.up {
                r.current_role = Secondary;
            } else if request
                .configuration
                .replicas
                .0
                .iter()
                .any(|reported| reported.node == r.node && reported.first_lsn == 0)
            {
                // FM can carry the down member's [0,-1] sentinel into E2.
                r.first_lsn = 0;
            }
        }
        next == *request
    }

    fn query(&self, state: &EntityState, request: &GetLsn) -> bool {
        if let Some(query) = &state.progress_query {
            return query.request == *request;
        }
        let mut unit = self.first.configuration.unit.clone();
        if let Some(swap) = &state.swap {
            if swap.stage != SwapStage::ChangeConfiguration
                || swap.intent != self.first.configuration
            {
                return false;
            }
            let Ok(epoch) = next_epoch(unit.current) else {
                return false;
            };
            unit.current = epoch;
        } else if !self
            .first
            .configuration
            .replicas
            .0
            .iter()
            .any(|r| r.node == self.peer && r.current_role == Primary)
        {
            return false;
        }
        request.unit == unit
            && request.service == self.first.configuration.service
            && request.replica == reconfiguration::identity(&state.body.replica)
    }

    fn deactivate(&self, state: &EntityState, request: &Deactivate) -> bool {
        if request.force || request.configuration.unit != state.body.unit {
            return false;
        }
        if let Some(swap) = &state.swap {
            return swap.stage == SwapStage::Deactivated && request.configuration == swap.intent;
        }
        let Some(reply) = state.progress_query.as_ref().and_then(|q| q.reply.as_ref()) else {
            return false;
        };
        // Only the queried membership can confirm the new Primary's catch-up.
        let members = &request.configuration.replicas.0;
        members.contains(&reply.replica.replica)
            && members.iter().any(|r| {
                r.node == self.peer
                    && r.current_role == Primary
                    && !r.service_endpoint.is_empty()
                    && r.last_lsn == request.deactivation.catchup_lsn
            })
            && members.iter().any(|r| {
                r.previous_role == Primary
                    && r.current_role == NativeReplicaRole::None
                    && !r.up
                    && r.state == Ready
            })
    }
}

pub(super) fn transition(
    work: &Submission,
    state: &EntityState,
    admission: &Admission,
    config: &NativeConfig,
    view: &View,
) -> Option<Result<Transition>> {
    let stale = || Some(Ok(Transition::ignored(Disposition::IgnoredStale)));
    let Some(loss) = &view.quorum_loss else {
        return match work.kind {
            Kind::GetLsn { .. } | Kind::GetLsnReply { .. } => stale(),
            Kind::Deactivate { .. } | Kind::DeactivateReply { .. }
                if view.persisted_return.is_none() =>
            {
                stale()
            }
            _ => None,
        };
    };
    let peer = |source: &NodeInstance, header: &GenerationHeader| {
        *source == loss.peer && !header.for_fm_replica && header.number == loss.fm.generation
    };
    let valid = match &work.kind {
        Kind::DoReconfiguration {
            source,
            generation,
            origin,
        } => {
            *origin == ReconfigurationOrigin::Fm
                && *source == loss.fm.source
                && !generation.for_fm_replica
                && generation.number == loss.fm.generation
                && from_slice(&work.bytes).is_ok_and(|r| loss.accepts(state, &r))
        }
        Kind::GetLsn { source, generation } => {
            peer(source, generation) && from_slice(&work.bytes).is_ok_and(|r| loss.query(state, &r))
        }
        Kind::GetLsnReply { source, generation } => {
            peer(source, generation)
                && from_slice::<GetLsnReply>(&work.bytes).is_ok_and(|r| {
                    r.replica.error == 0
                        && r.deactivation == loss.history
                        && r.replica.replica.service_endpoint.is_empty()
                        && r.replica.unit == state.body.unit
                        && r.replica.replica.last_lsn >= loss.history.catchup_lsn
                })
        }
        Kind::CompleteStatus => {
            state.progress_query.is_some()
                || state
                    .swap
                    .as_ref()
                    .is_some_and(|s| s.stage == SwapStage::GetLsn && s.local_progress.is_none())
        }
        Kind::Deactivate { source, generation } => {
            peer(source, generation)
                && from_slice::<Deactivate>(&work.bytes).is_ok_and(|r| loss.deactivate(state, &r))
        }
        Kind::Activate { source, generation } => {
            peer(source, generation)
                && state.swap.as_ref().is_some_and(|s| {
                    from_slice::<Activate>(&work.bytes).is_ok_and(|r| r.configuration == s.intent)
                })
        }
        Kind::DeactivateReply { source, generation }
        | Kind::ActivateReply { source, generation } => peer(source, generation),
        Kind::CompleteConfiguration(_) | Kind::RetryConfiguration | Kind::ProxyEndpoint => {
            state.swap.is_some()
        }
        Kind::EndpointReply { generation, .. } => {
            state.swap.is_some() && generation.number == loss.fm.generation
        }
        Kind::AddReplica { .. } | Kind::CreateReplica { .. } | Kind::CompleteStandbyStatus => false,
        _ => return None,
    };
    if !valid
        || !loss.live(view, state)
        || admission.fabric_upgrading
        || admission.fm_source != loss.fm.source
        || admission.generation != loss.fm.generation
    {
        return stale();
    }
    Some(swap::transition(
        work,
        Some(state),
        admission,
        config,
        &view.peers,
    ))
}
