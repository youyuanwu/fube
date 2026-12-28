//! Phase 1 read-quorum accounting and the one-way DatalossReport exchange.
use super::*;

#[derive(Default)]
struct Counts {
    members: usize,
    completed: usize,
    waiting: usize,
    up_waiting: usize,
}

impl Counts {
    fn below_quorum(&self) -> bool {
        self.completed < self.members.div_ceil(2)
    }
}

pub(super) enum Quorum {
    Wait,
    Lost,
    Ready,
}

pub(super) fn quorum(swap: &PrimarySwap, config: &NativeConfig) -> Quorum {
    let mut pc = Counts::default();
    let mut cc = Counts::default();
    for r in &swap.body.replicas.0 {
        let remote = swap
            .remote_progress
            .iter()
            .find(|p| p.replica.replica.node == r.node);
        let local = swap
            .local_progress
            .as_ref()
            .is_some_and(|p| p.node == r.node);
        for (member, count) in [
            (r.previous_role.is_active(), &mut pc),
            (r.current_role.is_active(), &mut cc),
        ] {
            if !member {
                continue;
            }
            count.members += 1;
            // Dropped and unknown are resolved, but neither supplies progress.
            if r.state == NativeReplicaState::Dropped {
                continue;
            }
            if local || remote.is_some_and(|p| p.replica.error == 0) {
                count.completed += 1;
            } else if remote.is_none() {
                count.waiting += 1;
                count.up_waiting += usize::from(r.up);
            }
        }
    }
    if ((pc.up_waiting != 0 || cc.up_waiting != 0)
        && elapsed(swap) < config.node(NodeProperty::RemoteReplicaProgressQueryWaitTicks))
        || (pc.below_quorum() && pc.waiting != 0)
        || (cc.below_quorum() && cc.waiting != 0)
    {
        return Quorum::Wait;
    }
    if cc.below_quorum()
        || (pc.below_quorum()
            && swap.body.unit.current.data_loss == swap.body.unit.previous.data_loss)
    {
        // A forwarded handoff is not evidence of data loss. Keep its existing
        // conservative wait for both read quorums.
        return if swap.failover {
            Quorum::Lost
        } else {
            Quorum::Wait
        };
    }
    Quorum::Ready
}

impl PrimarySwap {
    /// CreateCurrentConfigurationReplicaDescriptionList keeps the FT's PC
    /// epoch, but excludes PC-only replicas and clears each member's PC role.
    pub fn data_loss_report(&self) -> Option<Configuration> {
        if self.stage != SwapStage::DataLoss {
            return None;
        }
        let mut report = self.body.clone();
        report.replicas.0.retain(|r| r.current_role.is_active());
        for replica in &mut report.replicas.0 {
            replica.previous_role = NativeReplicaRole::None;
            if let Some(progress) = self
                .remote_progress
                .iter()
                .find(|p| p.replica.replica.node == replica.node && !p.is_closed())
            {
                replica.first_lsn = progress.replica.replica.first_lsn;
                replica.last_lsn = progress.replica.replica.last_lsn;
            }
        }
        Some(report)
    }
}

pub(super) fn reconfigure(
    current: &EntityState,
    swap: &PrimarySwap,
    incoming: DoReconfiguration,
    from_fm: bool,
) -> Result<Transition> {
    if !from_fm || incoming.phase0_duration != i64::MAX {
        return Err(Failure::Admission("only FM can declare data loss"));
    }
    let next = incoming.configuration;
    if next == swap.intent {
        return Ok(Transition {
            update: Update::None,
            effects: effects(current),
            disposition: Disposition::Applied,
        });
    }
    let old = &swap.intent;
    if next.unit.current.data_loss == old.unit.current.data_loss
        && swap.stage == SwapStage::DataLoss
    {
        return Ok(Transition::ignored(Disposition::IgnoredPending));
    }
    let mut expected = old.unit.clone();
    expected.current.data_loss = next.unit.current.data_loss;
    if next.unit != expected
        || next.service != old.service
        || next.replicas.0.len() != old.replicas.0.len()
        || next.unit.current.data_loss < old.unit.current.data_loss
        || (next.unit.current.data_loss == old.unit.current.data_loss && !cold_data_loss(&next))
    {
        return Err(Failure::Unsupported(
            "expected a higher data-loss version for the reported configuration",
        ));
    }
    for prior in &old.replicas.0 {
        let member = replica(&next, &prior.node)?;
        let mut expected = prior.clone();
        if !member.up
            && member.state == NativeReplicaState::Dropped
            && prior.current_role == NativeReplicaRole::Secondary
            && (!prior.up
                || replica(&swap.body, &prior.node)?.state == NativeReplicaState::Dropped
                || swap.remote_progress.iter().any(|p| {
                    p.replica.replica.node == prior.node && p.replica.error == GET_LSN_NOT_FOUND
                }))
        {
            expected.up = false;
            expected.state = NativeReplicaState::Dropped;
            if member.current_role == NativeReplicaRole::None {
                expected.current_role = NativeReplicaRole::None;
            }
        }
        if *member != expected {
            return Err(Failure::Admission(
                "data-loss declaration changed replica ownership",
            ));
        }
    }
    // A declaration retires reporting, not the RAP and survivor barriers.
    // Only the qualified cold-recovery profile may restart phase 1 here.
    let stage = if cold_data_loss(&next) {
        SwapStage::GetLsn
    } else {
        SwapStage::DataLossDeclared
    };
    let mut state = current.clone();
    let mut declared = new_transition(next, true, stage);
    for r in &mut declared.body.replicas.0 {
        if replica(&swap.body, &r.node)?.state == NativeReplicaState::Dropped {
            r.state = NativeReplicaState::Dropped;
            r.up = false;
        }
        r.first_lsn = -1;
        r.last_lsn = -1;
    }
    declared.rap = declared.body.clone();
    state.swap = Some(declared);
    apply(&mut state, &current.body.replica.node)?;
    let out = effects(&state);
    Ok(lifecycle::changed(state, out, true))
}
