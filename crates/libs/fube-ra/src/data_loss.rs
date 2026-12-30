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
    // A higher FM data-loss version retires this report for both sets.
    // It does not turn an outstanding response into a completed one.
    if (pc.below_quorum() || cc.below_quorum())
        && swap.body.unit.current.data_loss == swap.body.unit.previous.data_loss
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

fn survivor_set(body: &Configuration) -> bool {
    let members = &body.replicas.0;
    let survivors = members.iter().filter(|r| r.up).count();
    body.service.stateful
        && !body.service.persisted
        && body.unit.current.data_loss > body.unit.previous.data_loss
        && body.unit.previous.configuration.checked_add(0x1_0000_0001)
            == Some(body.unit.current.configuration)
        && survivors >= 2
        && survivors < members.len().div_ceil(2)
        && members.iter().all(|r| {
            r.previous_role.is_active()
                && if r.up {
                    r.previous_role == NativeReplicaRole::Secondary
                        && r.current_role.is_active()
                        && r.state == NativeReplicaState::Ready
                } else {
                    r.state == NativeReplicaState::Dropped
                }
        })
}

// The peer has no FM declaration of its own. Only the original candidate
// can refresh a completed GetLSN at a higher loss version for this same PC.
pub(super) fn refresh_query(
    current: &EntityState,
    membership: &Configuration,
    source: &NodeInstance,
    request: &GetLsn,
) -> bool {
    let Some(query) = &current.progress_query else {
        return false;
    };
    let pc = membership
        .replicas
        .0
        .iter()
        .filter(|r| r.current_role.is_active())
        .count();
    // Both this peer and the candidate responded before the declaration.
    if pc.div_ceil(2) <= 2
        || query.source != *source
        || request.unit.current.data_loss <= request.unit.previous.data_loss
        || request
            .unit
            .previous
            .configuration
            .checked_add(0x1_0000_0001)
            != Some(request.unit.current.configuration)
    {
        return false;
    }
    if query.request == *request {
        return true;
    }
    let mut expected = query.request.clone();
    expected.unit.current.data_loss = request.unit.current.data_loss;
    query.reply.is_some()
        && query.request.unit.current.data_loss < request.unit.current.data_loss
        && expected == *request
}

pub(super) fn validate_peer(
    body: &Configuration,
    current: &EntityState,
    source: &NodeInstance,
) -> Result<()> {
    if body.unit.current.data_loss == body.unit.previous.data_loss {
        return validate_failover(body, current, true);
    }
    if !survivor_set(body)
        || !replica(body, &current.body.replica.node)?.up
        || !current.progress_query.as_ref().is_some_and(|query| {
            query.source == *source && query.request.unit == body.unit && query.reply.is_some()
        })
    {
        return Err(Failure::Admission("unqueried data-loss survivor"));
    }
    // Validate every original lifetime, role and epoch against the same
    // completed membership used before the declaration.
    let mut original = body.clone();
    original.unit.current.data_loss = body.unit.previous.data_loss;
    validate_failover(&original, current, false)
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
    if next == swap.intent
        || (swap.stage == SwapStage::DataLoss
            && failover_update::losses(&swap.intent, &next).is_ok_and(|losses| {
                losses.iter().all(|r| {
                    replica(&swap.body, &r.node).is_ok_and(|actual| {
                        !actual.up && actual.state == r.state && actual.instance == r.instance
                    })
                })
            }))
    {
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
    let ready = cold_data_loss(&next)
        || (survivor_set(&next)
            && next.replicas.0.iter().filter(|r| r.up).all(|r| {
                r.node == current.body.replica.node
                    || swap.remote_progress.iter().any(|p| {
                        p.replica.replica.node == r.node && p.replica.error == 0 && !p.is_closed()
                    })
            }));
    let stage = if ready {
        SwapStage::GetLsn
    } else {
        if next.unit.current.data_loss == old.unit.current.data_loss {
            return Err(Failure::Unsupported("unresolved data-loss declaration"));
        }
        SwapStage::DataLossDeclared
    };
    let mut state = current.clone();
    let mut declared = new_transition(next, true, stage);
    if !ready {
        // Preserve the original evidence for a later FM drop confirmation,
        // never as progress in the new epoch.
        declared.remote_progress.clone_from(&swap.remote_progress);
    }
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
