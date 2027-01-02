//! Rebind the fenced former Primary to the two surviving voters. No copy or
//! configuration action is authorized until the corresponding FM request.
use super::*;
use persisted_failover::Return;
use NativeReplicaRole::Idle;
use NativeReplicaState::{InBuild, StandBy};

fn invalid() -> Failure {
    Failure::Admission("inconsistent persisted quorum return")
}

fn owner<'a>(
    executor: &Executor,
    view: &'a View,
    inventory: &LfumInventory,
) -> Result<&'a EntityState> {
    let [info] = inventory.units.0.as_slice() else {
        return Err(invalid());
    };
    let state = view
        .entities
        .get(&info.unit.id.guid.0)
        .filter(|s| !s.fenced)
        .and_then(|s| s.committed.as_deref())
        .ok_or_else(invalid)?;
    if !executor.shared.settings.persisted_quorum
        || !view.accepting
        || !view.node.activation.activated
        || view.stats.outstanding != 0
        || view.stats.effects != 0
        || view.entities.len() != 1
        || view.persisted_return.is_some()
        || view.generations.upload_pending
        || view.generations.send != view.generations.receive
        || !view.lfum.is_empty()
        || inventory.upload == 0
        || inventory.upload != view.lfum_sequence
        || inventory.owner != Owner::Fm
        || !inventory.any_replica_found
        || inventory.source != executor.shared.fm_authority.source()
        || inventory.generation != view.generations.receive
        || state.phase != Phase::Ready
        || state.runtime.is_none()
        || state.usage.is_none()
        || !state.body.replica.up
        || state.body.replica.replication_endpoint.is_empty()
        || state.body.unit.previous != Epoch::default()
        || state.intermediate_configuration.is_some()
        || !state.remote_idles.is_empty()
        || state.progress_query.is_some()
        || generation::configuration(Some(state)).as_ref() != Some(info)
    {
        return Err(invalid());
    }
    Ok(state)
}

impl Executor {
    /// Bind three local owners together or none of them. Each inventory must
    /// have been acknowledged on its original executor in the same generation.
    pub fn bind_persisted_quorum_return(
        primary: (&Self, &LfumInventory),
        secondary: (&Self, &LfumInventory),
        former: (&Self, &LfumInventory),
    ) -> Result<AddReplica> {
        // Never wait for another executor while holding a view lock.
        let mut p = primary
            .0
            .shared
            .view
            .try_lock()
            .map_err(|_| Failure::Capacity)?;
        let mut s = secondary
            .0
            .shared
            .view
            .try_lock()
            .map_err(|_| Failure::Capacity)?;
        let mut a = former
            .0
            .shared
            .view
            .try_lock()
            .map_err(|_| Failure::Capacity)?;
        let leader = owner(primary.0, &p, primary.1)?;
        let retained = owner(secondary.0, &s, secondary.1)?;
        let returning = owner(former.0, &a, former.1)?;
        let loss = p.quorum_loss.as_ref().ok_or_else(invalid)?;
        let other = s.quorum_loss.as_ref().ok_or_else(invalid)?;
        let history = leader.primary_deactivation.ok_or_else(invalid)?;
        let standby = &returning.body.replica;
        let current = &primary.1.units.0[0];
        let mut expected = loss.first.configuration.clone();
        expected.unit.current = expected.unit.previous;
        expected.unit.previous = Epoch::default();
        for r in &mut expected.replicas.0 {
            r.current_role = r.previous_role;
            r.previous_role = NativeReplicaRole::None;
        }
        let mut expected = retired_view(expected);
        let prior = expected
            .replicas
            .0
            .iter_mut()
            .find(|r| r.current_role == Primary)
            .ok_or_else(invalid)?;
        if prior.node.id != standby.node.id
            || prior.node.instance >= standby.node.instance
            || prior.instance.checked_add(1) != Some(standby.instance)
        {
            return Err(invalid());
        }
        prior.node = standby.node.clone();
        prior.instance = standby.instance;
        prior.up = true;
        prior
            .replication_endpoint
            .clone_from(&standby.replication_endpoint);
        if !a.former_primary
            || !a.activation_seeded
            || !a.peers.is_empty()
            || standby.state != StandBy
            || standby.current_role != Primary
            || returning.persisted_membership() != Some(&expected)
            || returning.primary_deactivation
                != Some((loss.history.epoch, loss.history.catchup_lsn))
            || primary.1.source != secondary.1.source
            || primary.1.source != former.1.source
            || primary.1.generation != secondary.1.generation
            || primary.1.generation != former.1.generation
            || !loss.fm.generation.older_than(&primary.1.generation)
            || loss.fm.source != primary.1.source
            || loss.fm != other.fm
            || loss.first != other.first
            || loss.history != other.history
            || p.peers.as_slice() != std::slice::from_ref(&retained.body.replica.node)
            || s.peers.as_slice() != std::slice::from_ref(&leader.body.replica.node)
            || leader.open_token != loss.open_token
            || retained.open_token != other.open_token
            || !completed_primary_failover(leader)
            || !completed_primary_failover(retained)
            || leader.body.replica.current_role != Primary
            || retained.body.replica.current_role != Secondary
            || leader.body.replica.state != Ready
            || retained.body.replica.state != Ready
            || history.0 != leader.body.unit.current
            || retained.primary_deactivation != Some(history)
            || !current.report_from_primary
            || secondary.1.units.0[0].report_from_primary
            || current.replicas.0.len() != 2
            || current.replicas != secondary.1.units.0[0].replicas
            || current.unit != retained.body.unit
            || current.service != retained.body.service
            || current.service != returning.body.service
        {
            return Err(invalid());
        }
        let mut idle = standby.clone();
        idle.current_role = Idle;
        idle.state = InBuild;
        idle.replication_endpoint.clear();
        let idle = AddInstance {
            unit: current.unit.clone(),
            service: current.service.clone(),
            replica: idle,
        };
        let binding = Return {
            generation: primary.1.generation.clone(),
            primary: persisted_failover::without_progress(leader.body.replica.clone()),
            retained: Some((
                persisted_failover::without_progress(retained.body.replica.clone()),
                ReplicaDeactivationInfo {
                    epoch: history.0,
                    catchup_lsn: history.1,
                },
            )),
            replication_endpoint: standby.replication_endpoint.clone(),
            idle: idle.clone(),
        };
        a.peers = vec![
            leader.body.replica.node.clone(),
            retained.body.replica.node.clone(),
        ];
        for view in [&mut *p, &mut *s] {
            view.peers.push(idle.replica.node.clone());
            view.quorum_loss = None;
            view.persisted_return = Some(binding.clone());
        }
        a.persisted_return = Some(binding);
        Ok(idle)
    }

    pub fn quorum_return_peer(&self, source: &NodeInstance, generation: &GenerationHeader) -> bool {
        let view = lock(&self.shared.view);
        !generation.for_fm_replica
            && generation.number == view.generations.receive
            && view.persisted_return.as_ref().is_some_and(|r| {
                r.generation == generation.number
                    && r.retained.as_ref().is_some_and(|(s, _)| {
                        (&r.primary.node == source && s.node == self.shared.local_node)
                            || (&s.node == source && r.primary.node == self.shared.local_node)
                    })
            })
    }
}

impl Return {
    pub(in crate::entity) fn matches_quorum_admission(&self, config: &Configuration) -> bool {
        let Some((retained, _)) = &self.retained else {
            return false;
        };
        let mut expected = self.idle.unit.clone();
        expected.previous = expected.current;
        let Some(cc) = expected.current.configuration.checked_add(1) else {
            return false;
        };
        expected.current.configuration = cc;
        if expected.current.primary() != expected.previous.primary()
            || config.unit != expected
            || config.service != self.idle.service
            || config.replicas.0.len() != 3
        {
            return false;
        }
        let mut p = self.primary.clone();
        p.previous_role = Primary;
        let mut s = retained.clone();
        s.previous_role = Secondary;
        let mut idle = self.idle.replica.clone();
        idle.previous_role = Idle;
        idle.current_role = Secondary;
        idle.state = Ready;
        idle.replication_endpoint
            .clone_from(&self.replication_endpoint);
        [p, s, idle].iter().all(|expected| {
            config
                .replicas
                .0
                .iter()
                .any(|r| persisted_failover::without_progress(r.clone()) == *expected)
        })
    }
}
