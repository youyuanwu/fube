//! Same-epoch FM updates during volatile promotion (FailoverUnit.cpp:1440-1505,1596-1728).
use super::*;

impl PrimarySwap {
    pub(super) fn ordinary_failover(&self) -> bool {
        self.failover
            && is_failover(&self.intent)
            && self.intent.unit.current.data_loss == self.intent.unit.previous.data_loss
    }

    pub(super) fn project_rap(&mut self) {
        self.rap = self.body.clone();
        for r in &mut self.rap.replicas.0 {
            if self.restarting.contains(&r.node) {
                r.up = false;
            }
        }
    }
}

pub(super) fn is_loss(old: &Replica, next: &Replica) -> bool {
    old.current_role == NativeReplicaRole::Secondary
        && old.state == NativeReplicaState::Ready
        && !next.up
        && (next.state == NativeReplicaState::Dropped
            || (old.up && next.state == NativeReplicaState::Ready))
}

// Volatile replicas cannot reopen in place. FM can nevertheless learn a
// later instance from a dropped report (ReplicaUpdateTask.cpp:302-340).
pub(super) fn dropped_successor(old: &Replica, next: &Replica) -> bool {
    old.current_role == NativeReplicaRole::Secondary
        && next.previous_role == NativeReplicaRole::Secondary
        && next.current_role == NativeReplicaRole::Secondary
        && old.node == next.node
        && old.id == next.id
        && old.instance < next.instance
        && !next.up
        && next.state == NativeReplicaState::Dropped
        && next.version == old.version
        && ((next.first_lsn, next.last_lsn) == (-1, -1)
            || (next.first_lsn == 0 && next.last_lsn >= 0))
        && next.service_endpoint.is_empty()
        && (next.replication_endpoint.is_empty()
            || next.replication_endpoint == old.replication_endpoint)
}

pub(super) fn stale_instance(swap: &PrimarySwap, incoming: &Configuration) -> bool {
    swap.intent.unit == incoming.unit
        && swap.intent.replicas.0.iter().any(|old| {
            old.state == NativeReplicaState::Dropped
                && old.previous_role == NativeReplicaRole::Secondary
                && old.current_role == NativeReplicaRole::Secondary
                && incoming
                    .replicas
                    .0
                    .iter()
                    .any(|r| r.node == old.node && r.id == old.id && r.instance < old.instance)
        })
}

pub(super) fn losses<'a>(
    original: &Configuration,
    incoming: &'a Configuration,
) -> Result<Vec<&'a Replica>> {
    if original.unit != incoming.unit
        || original.service != incoming.service
        || original.replicas.0.len() != incoming.replicas.0.len()
    {
        return Err(Failure::Unsupported("swap supersession is gated"));
    }
    let mut changes = vec![];
    for (old, next) in original.replicas.0.iter().zip(&incoming.replicas.0) {
        if old == next {
            continue;
        }
        if old.previous_role == NativeReplicaRole::Secondary && dropped_successor(old, next) {
            changes.push(next);
            continue;
        }
        let mut expected = old.clone();
        expected.up = false;
        expected.state = next.state;
        if !is_loss(old, next) || *next != expected {
            return Err(Failure::Unsupported("swap supersession is gated"));
        }
        changes.push(next);
    }
    Ok(changes)
}

pub(super) fn apply_losses(
    state: &mut EntityState,
    incoming: &Configuration,
    config: &NativeConfig,
) -> Result<bool> {
    let swap = state.swap.as_mut().expect("failover");
    let updates = losses(&swap.intent, incoming)?;
    let ordinary = (swap.ordinary_failover()
        || (swap.stage == SwapStage::GetLsn && swap.is_primary_return()))
        && state.body.replica.current_role == NativeReplicaRole::Primary;
    if ordinary && swap.stage == SwapStage::Complete {
        // A later observation cannot rewrite the result already owed to FM.
        return Ok(false);
    }
    let updating = ordinary
        && matches!(
            swap.stage,
            SwapStage::GetLsn
                | SwapStage::Catchup
                | SwapStage::Deactivate
                | SwapStage::Activate
                | SwapStage::End
        );
    let mut changed = false;
    let mut refresh = false;
    for next in updates {
        let node = &next.node;
        let remote = replica(&swap.body, node)?;
        if next.instance > remote.instance {
            if !updating
                || !swap.ordinary_failover()
                || (remote.up && !swap.restarting.contains(node))
                || !dropped_successor(remote, next)
            {
                return Err(Failure::Unsupported(
                    "replacement requires a lost failover Secondary",
                ));
            }
            // UpdateInstance(resetLSN=false) retains observed progress but
            // loses catch-up capability. A Dropped member supplies no vote.
            let mut dropped = next.clone();
            dropped.last_lsn = swap
                .remote_progress
                .iter()
                .find(|p| p.replica.replica.node == *node && p.replica.error == 0 && !p.is_closed())
                .map_or(remote.last_lsn, |p| p.replica.replica.last_lsn);
            dropped.first_lsn = if dropped.last_lsn >= 0 { 0 } else { -1 };
            replace(&mut swap.intent, next.clone())?;
            replace(&mut swap.body, dropped)?;
            swap.remote_progress
                .retain(|p| p.replica.replica.node != *node);
            swap.restarting.retain(|n| n != node);
            swap.deactivated.retain(|n| n != node);
            swap.activated.retain(|n| n != node);
            changed = true;
            refresh = true;
            continue;
        }
        if remote.state == NativeReplicaState::Dropped
            || (!remote.up && next.state == NativeReplicaState::Ready)
        {
            continue;
        }
        if swap.restarting.contains(node) {
            if next.state != NativeReplicaState::Dropped {
                return Err(Failure::Unsupported("restart requires drop confirmation"));
            }
            // RAP already sees this member Down. Keep its in-flight request.
            finish_restart(swap, node)?;
            changed = true;
            continue;
        }
        if !updating || remote.previous_role != NativeReplicaRole::Secondary {
            return Err(Failure::Unsupported("not a pending failover Secondary"));
        }
        // UpdateRemoteReplicaStates observes Up -> Down before Down -> Dropped,
        // even if the first FM update already carries Dropped.
        let mut updated = remote.clone();
        if updated.up {
            updated.up = false;
        } else {
            updated.state = NativeReplicaState::Dropped;
        }
        if swap.stage == SwapStage::GetLsn {
            if updated.state == NativeReplicaState::Dropped {
                swap.remote_progress
                    .retain(|p| p.replica.replica.node != *node);
            } else if let Some(p) = swap
                .remote_progress
                .iter_mut()
                .find(|p| p.replica.replica.node == *node)
            {
                p.replica.replica.up = false;
            }
        }
        replace(&mut swap.body, updated)?;
        changed = true;
        refresh = true;
    }
    if refresh {
        match swap.stage {
            SwapStage::GetLsn => {
                advance_get_lsn(state, config)?;
                return Ok(true);
            }
            SwapStage::Deactivate => finish_deactivation(swap),
            SwapStage::Activate => finish_activation(swap),
            _ => {}
        }
        swap.project_rap();
        swap.refresh_pending = matches!(swap.stage, SwapStage::Deactivate | SwapStage::Activate);
    }
    Ok(changed)
}
