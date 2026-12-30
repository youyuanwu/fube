//! FM ReconfigurationTask::ReconfigPrimary swaps the candidate without
//! rebuilding PC or shrinking CC when an ongoing promotion loses its Primary.
use super::*;

fn follows(new: Epoch, old: Epoch) -> bool {
    new.data_loss == old.data_loss
        && new
            .configuration
            .checked_sub(old.configuration)
            .is_some_and(|delta| delta > 0 && delta % PRIMARY_STEP == 0)
}

// The local Secondary may have completed activation before FM received the
// result. Its last RAP vector still contains the original PC-only members.
pub(super) fn previous<'a>(
    state: &'a EntityState,
    unit: &FailoverUnit,
) -> Option<&'a Configuration> {
    let swap = state.swap.as_ref()?;
    let old = &swap.rap;
    if !swap.failover
        || !is_failover(old)
        || !matches!(
            swap.stage,
            SwapStage::Deactivated
                | SwapStage::Secondary
                | SwapStage::Complete
                | SwapStage::Superseded
        )
        || state.body.replica.current_role != NativeReplicaRole::Secondary
        || state.body.service != old.service
        || state.primary_deactivation?.0 != old.unit.current
        || !follows(old.unit.current, old.unit.previous)
        || !old.replicas.0.iter().all(|r| r.previous_role.is_active())
    {
        return None;
    }
    let mut expected = old.unit.clone();
    if swap.stage == SwapStage::Superseded {
        let query = state.progress_query.as_ref()?;
        if query.request.unit != state.body.unit {
            return None;
        }
        if unit == &query.request.unit {
            return Some(old);
        }
        // A queried survivor can itself be selected by ChangeConfiguration.
        // The query advanced the CC epoch but did not install a new roster.
        query.reply.as_ref()?;
        expected.current = query.request.unit.current;
    } else if state.body.unit.current != old.unit.current {
        return None;
    }
    expected.current.configuration = expected.current.configuration.checked_add(PRIMARY_STEP)?;
    (*unit == expected).then_some(old)
}

pub(super) fn validate(
    previous: &Configuration,
    next: &Configuration,
    from_peer: bool,
) -> Result<()> {
    if next.service != previous.service || next.replicas.0.len() != previous.replicas.0.len() {
        return Err(Failure::Admission(
            "supersession changed failover membership",
        ));
    }
    let mut promoted = false;
    for old in &previous.replicas.0 {
        let member = replica(next, &old.node)?;
        if from_peer
            && old.previous_role == NativeReplicaRole::Secondary
            && failover_update::dropped_successor(old, member)
        {
            continue;
        }
        let mut expected = old.clone();
        if old.current_role == NativeReplicaRole::Primary {
            expected.current_role = NativeReplicaRole::Secondary;
            expected.up = false;
            expected.state = NativeReplicaState::Dropped;
        } else if old.current_role == NativeReplicaRole::Secondary {
            if old.up && member.current_role == NativeReplicaRole::Primary && !promoted {
                expected.current_role = NativeReplicaRole::Primary;
                promoted = true;
            } else if failover_update::is_loss(old, member) {
                expected.up = false;
                expected.state = member.state;
            }
        }
        if !same_replica(member, &expected) {
            return Err(Failure::Admission(
                "supersession changed replica owner or role",
            ));
        }
    }
    if !promoted {
        return Err(Failure::Admission("missing surviving Primary candidate"));
    }
    Ok(())
}

pub(super) fn intermediate_history(body: &Configuration, epoch: Epoch) -> bool {
    is_failover(body) && follows(epoch, body.unit.previous) && follows(body.unit.current, epoch)
}
