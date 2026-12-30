//! Same-epoch FM updates during volatile promotion (FailoverUnit.cpp:1440-1505,1596-1728).
use super::*;

impl PrimarySwap {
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
    let ordinary = (is_failover(&swap.intent)
        || (swap.stage == SwapStage::GetLsn && swap.is_primary_return()))
        && swap.intent.unit.current.data_loss == swap.intent.unit.previous.data_loss
        && state.body.replica.current_role == NativeReplicaRole::Primary;
    if ordinary && swap.stage == SwapStage::Complete {
        // A later observation cannot rewrite the result already owed to FM.
        return Ok(false);
    }
    let mut changed = false;
    let mut refresh = false;
    for next in updates {
        let node = &next.node;
        let remote = replica(&swap.body, node)?;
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
        if !ordinary
            || remote.previous_role != NativeReplicaRole::Secondary
            || !matches!(
                swap.stage,
                SwapStage::GetLsn
                    | SwapStage::Catchup
                    | SwapStage::Deactivate
                    | SwapStage::Activate
                    | SwapStage::End
            )
        {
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
