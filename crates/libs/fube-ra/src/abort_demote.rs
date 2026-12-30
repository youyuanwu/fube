//! Primary returns after a missed, aborted or redirected planned handoff.
use super::*;
use fube_core::protocol::DEMOTE_COMPLETED;

pub(super) fn primary_return(config: &Configuration) -> bool {
    config
        .unit
        .previous
        .primary()
        .older_than(config.unit.current.primary())
        && config.replicas.0.iter().any(|r| {
            r.previous_role == NativeReplicaRole::Primary
                && r.current_role == NativeReplicaRole::Primary
        })
}

impl PrimarySwap {
    pub(super) fn is_primary_return(&self) -> bool {
        primary_return(&self.intent)
    }

    pub(super) fn accepts_history(&self, epoch: Epoch) -> bool {
        let unit = &self.intent.unit;
        epoch.data_loss == unit.previous.data_loss
            && (!unit.previous.older_than(epoch)
                || (self.failover && supersession::intermediate_history(&self.intent, epoch))
                || (self.failover
                    && self.is_primary_return()
                    && unit.previous.configuration.checked_add(PRIMARY_STEP)
                        == Some(epoch.configuration)
                    && epoch.older_than(unit.current)))
    }

    // Neither an unchanged Primary nor its S/S peer necessarily sampled
    // progress when the swap was missed or cancelled. Only accept the native
    // unset pair, and never use it to replace known history.
    pub(super) fn valid_progress(&self, actual: &Replica, expected: &Replica) -> bool {
        (actual.first_lsn >= 0 && actual.last_lsn >= 0)
            || (self.is_primary_return()
                && (!self.failover || self.stage == SwapStage::Secondary)
                && (expected.first_lsn, expected.last_lsn) == (-1, -1)
                && (actual.first_lsn, actual.last_lsn) == (-1, -1))
    }
}

// The supported return keeps both quorum sets intact. Only the proposed
// Primary is down; it must still count in both sets.
fn validate_return(swap: &PrimarySwap, incoming: &DoReconfiguration) -> Result<()> {
    let old = &swap.intent;
    let next = &incoming.configuration;
    let mut unit = old.unit.clone();
    unit.current.configuration = unit
        .current
        .configuration
        .checked_add(PRIMARY_STEP)
        .ok_or(Failure::Capacity)?;
    if incoming.phase0_duration != i64::MAX
        || next.unit != unit
        || next.service != old.service
        || next.replicas.0.len() != old.replicas.0.len()
    {
        return Err(Failure::Unsupported("not a same-membership Primary return"));
    }
    for member in &old.replicas.0 {
        let actual = replica(next, &member.node)?;
        let mut expected = member.clone();
        expected.current_role = member.previous_role;
        if member.current_role == NativeReplicaRole::Primary {
            expected.up = false;
            if actual.state == NativeReplicaState::Dropped {
                expected.state = NativeReplicaState::Dropped;
            }
        }
        if !same_replica(actual, &expected) {
            return Err(Failure::Admission(
                "Primary return changed the original membership",
            ));
        }
    }
    Ok(())
}

pub(super) fn handle(
    current: &EntityState,
    swap: &PrimarySwap,
    incoming: &DoReconfiguration,
    from_fm: bool,
) -> Result<Option<Transition>> {
    let newer = swap
        .intent
        .unit
        .current
        .primary()
        .older_than(incoming.configuration.unit.current.primary());
    match swap.stage {
        SwapStage::AbortDemote => {
            return Ok(Some(Transition::ignored(Disposition::IgnoredPending)))
        }
        SwapStage::Demote | SwapStage::Continue if !newer => return Ok(None),
        SwapStage::DemoteCompleted
            if from_fm
                && incoming.phase0_duration == i64::MAX
                && incoming.configuration == swap.intent =>
        {
            let mut state = current.clone();
            state.swap.as_mut().expect("demotion").stage = SwapStage::Continue;
            let out = effects(&state);
            return Ok(Some(lifecycle::changed(state, out, true)));
        }
        SwapStage::DemoteCancelled | SwapStage::DemoteCompleted if !newer => {
            return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
        }
        SwapStage::Demote
        | SwapStage::Continue
        | SwapStage::DemoteCancelled
        | SwapStage::DemoteCompleted => {}
        _ => return Ok(None),
    }
    if !from_fm {
        return Err(Failure::Admission("only FM can abort a demotion"));
    }
    validate_return(swap, incoming)?;
    if swap.stage == SwapStage::Demote {
        let mut state = current.clone();
        state.swap.as_mut().expect("demotion").stage = SwapStage::AbortDemote;
        let out = effects(&state);
        Ok(Some(lifecycle::changed(state, out, true)))
    } else {
        start_return(
            current,
            incoming,
            &swap.body,
            swap.stage != SwapStage::DemoteCancelled,
        )
        .map(Some)
    }
}

fn start_return(
    current: &EntityState,
    incoming: &DoReconfiguration,
    previous: &Configuration,
    demoted: bool,
) -> Result<Transition> {
    let mut state = current.clone();
    let mut next = new_transition(
        incoming.configuration.clone(),
        demoted,
        if demoted {
            SwapStage::GetLsn
        } else {
            SwapStage::Catchup
        },
    );
    // FM describes membership, not progress or a recovered writer.
    for member in &mut next.body.replicas.0 {
        member.first_lsn = -1;
        member.last_lsn = -1;
        member.service_endpoint = replica(previous, &member.node)?.service_endpoint.clone();
    }
    next.rap = next.body.clone();
    state.progress_query = None;
    state.swap = Some(next);
    apply(&mut state, &current.body.replica.node)?;
    let out = effects(&state);
    Ok(lifecycle::changed(state, out, true))
}

// The old Primary can still appear as P/P after ChangeConfiguration.
// Only the selected survivor may query it in the following Primary epoch.
pub(super) fn redirected_query<'a>(
    current: &'a EntityState,
    source: &NodeInstance,
    request: &GetLsn,
) -> Option<&'a Configuration> {
    if current.body.replica.current_role != NativeReplicaRole::Primary {
        return None;
    }
    let active = current.configuration.as_ref()?;
    if let Some(query) = &current.progress_query {
        return (query.source == *source && query.request == *request).then_some(active);
    }
    let swap = current.swap.as_ref()?;
    let mut expected = swap.intent.unit.clone();
    expected.current.configuration = expected.current.configuration.checked_add(PRIMARY_STEP)?;
    (swap.stage == SwapStage::ChangeConfiguration
        && swap.is_primary_return()
        && request.unit == expected
        && replica(swap.change.as_ref()?, source).ok()?.last_lsn >= 0)
        .then_some(active)
}

pub(super) fn resume_primary(
    current: &EntityState,
    incoming: &DoReconfiguration,
    from_fm: bool,
) -> Result<Transition> {
    let next = &incoming.configuration;
    let active = current.configuration.as_ref().ok_or(Failure::Unsupported(
        "Primary return requires committed membership",
    ))?;
    if !from_fm
        || incoming.phase0_duration != i64::MAX
        || !current.fm_primary
        || current.body.replica.current_role != NativeReplicaRole::Primary
        || !current.body.replica.up
        || current.body.replica.state != NativeReplicaState::Ready
        || current
            .reconfiguration
            .as_ref()
            .is_some_and(|c| c.stage != ConfigurationStage::Complete)
        || active.unit != current.body.unit
        || replica(active, &current.body.replica.node)?.current_role != NativeReplicaRole::Primary
    {
        return Err(Failure::Admission("invalid Primary return owner"));
    }
    // ChangeConfiguration already ended the earlier return. Its selected
    // candidate may have failed before or after querying this replica.
    let redirected = current
        .swap
        .as_ref()
        .is_some_and(|s| s.stage == SwapStage::ChangeConfiguration && s.is_primary_return());
    let must_query = redirected || current.progress_query.is_some();
    if must_query {
        let mut expected = active.unit.clone();
        expected.current.configuration = expected
            .current
            .configuration
            .checked_add(if redirected {
                2 * PRIMARY_STEP
            } else {
                PRIMARY_STEP
            })
            .ok_or(Failure::Capacity)?;
        if next.unit != expected || next.unit.target != 3 || next.unit.minimum != 2 {
            return Err(Failure::Unsupported("not a redirected Primary return"));
        }
    } else if !return_epoch(active, &next.unit)
        || reconfiguration::completed_configuration(current)
            .is_none_or(|c| c.unit.current != active.unit.current)
    {
        return Err(Failure::Unsupported("not a missed planned handoff"));
    }
    validate_members(active, next, if must_query { 2 } else { 1 })?;
    start_return(current, incoming, active, must_query)
}

fn return_epoch(active: &Configuration, unit: &FailoverUnit) -> bool {
    matches!((active.unit.target, active.unit.minimum), (2, 1) | (3, 2))
        && active
            .replicas
            .0
            .iter()
            .filter(|r| r.current_role.is_active() && r.up && r.state == NativeReplicaState::Ready)
            .count()
            == active.unit.target as usize
        && unit.previous == active.unit.current
        && unit.current.data_loss == active.unit.current.data_loss
        && active
            .unit
            .current
            .configuration
            .checked_add(2 * PRIMARY_STEP)
            == Some(unit.current.configuration)
}

pub(super) fn survivor_epoch(active: &Configuration, unit: &FailoverUnit) -> bool {
    active.unit.target == 3 && return_epoch(active, unit)
}

pub(super) fn survivor_deactivate(
    current: &EntityState,
    source: &NodeInstance,
    body: Deactivate,
) -> Result<Transition> {
    let next = &body.configuration;
    let history = &body.deactivation;
    if reconfiguration::completed_configuration(current)
        .is_some_and(|active| !active.unit.current.older_than(next.unit.current))
    {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    validate_survivor_membership(current, source, next)?;
    if body.force
        || history.catchup_lsn < 0
        || (history.epoch != next.unit.current && *history != deactivation(current)?)
        || current.progress_query.as_ref().is_some_and(|q| {
            q.source != *source
                || q.request.unit != next.unit
                || q.reply.as_ref().is_none_or(|reply| {
                    history.epoch != next.unit.current
                        || history.catchup_lsn < reply.replica.replica.last_lsn
                })
        })
    {
        return Err(Failure::Admission("invalid returning Primary or progress"));
    }
    let mut state = current.clone();
    state.swap = Some(new_transition(
        body.configuration,
        true,
        SwapStage::Deactivated,
    ));
    state.primary_deactivation = Some((history.epoch, history.catchup_lsn));
    state.progress_query = None;
    apply(&mut state, &current.body.replica.node)?;
    let out = effects(&state);
    Ok(lifecycle::changed(state, out, true))
}

pub(super) fn validate_survivor_membership(
    current: &EntityState,
    source: &NodeInstance,
    next: &Configuration,
) -> Result<()> {
    let active = reconfiguration::completed_configuration(current).ok_or(Failure::Unsupported(
        "Primary return requires completed membership",
    ))?;
    if current
        .reconfiguration
        .as_ref()
        .is_some_and(|c| c.stage != ConfigurationStage::Complete)
        || !survivor_epoch(active, &next.unit)
        || replica(active, source)?.current_role != NativeReplicaRole::Primary
        || current.body.replica.current_role != NativeReplicaRole::Secondary
        || !replica(next, &current.body.replica.node)?.up
    {
        return Err(Failure::Admission("invalid returning Primary membership"));
    }
    validate_members(active, next, 1)
}

fn validate_members(active: &Configuration, next: &Configuration, down: usize) -> Result<()> {
    let members = active
        .replicas
        .0
        .iter()
        .filter(|r| r.current_role.is_active());
    if next.unit.id != active.unit.id
        || next.unit.consistency != active.unit.consistency
        || next.unit.target != active.unit.target
        || next.unit.minimum != active.unit.minimum
        || next.service != active.service
        || next.replicas.0.len() != active.unit.target as usize
        || members.clone().count() != next.replicas.0.len()
        || next.replicas.0.iter().filter(|r| !r.up).count() != down
    {
        return Err(Failure::Admission("invalid Primary return configuration"));
    }
    for old in members {
        let actual = replica(next, &old.node)?;
        let mut expected = old.clone();
        expected.previous_role = old.current_role;
        if !actual.up && old.current_role == NativeReplicaRole::Secondary {
            expected.up = false;
            if actual.state == NativeReplicaState::Dropped {
                expected.state = NativeReplicaState::Dropped;
            }
        }
        if !same_replica(actual, &expected) {
            return Err(Failure::Admission(
                "Primary return changed survivor membership",
            ));
        }
    }
    Ok(())
}

pub(super) fn complete(current: &EntityState, bytes: &[u8]) -> Result<Transition> {
    let reply: ConfigurationCompletion = from_slice(bytes)
        .map_err(|_| Failure::Admission("invalid CancelCatchupReplicaSetReply"))?;
    let mut local = reply.local;
    // Native replies can describe P/P or echo the original P/S request.
    if local.current_role == NativeReplicaRole::Primary {
        local.current_role = NativeReplicaRole::Secondary;
    }
    if current
        .swap
        .as_ref()
        .is_none_or(|s| s.stage != SwapStage::AbortDemote)
        || reply.unit != current.body.unit
        || !reply.flags.is_empty()
        || !reply.replicas.0.is_empty()
        || !same_replica(&local, &current.body.replica)
    {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let mut state = current.clone();
    let swap = state.swap.as_mut().expect("aborting demotion");
    swap.endpoint.clear(&mut swap.endpoint_available);
    match reply.error {
        0 => {
            swap.stage = SwapStage::DemoteCancelled;
            for member in &mut swap.body.replicas.0 {
                member.current_role = member.previous_role;
                member.first_lsn = -1;
                member.last_lsn = -1;
            }
        }
        DEMOTE_COMPLETED => {
            swap.stage = SwapStage::DemoteCompleted;
            local.service_endpoint.clear();
            replace(&mut swap.body, local)?;
            swap.forwarded = Some(DoReconfiguration {
                configuration: swap.intent.clone(),
                phase0_duration: elapsed(swap).clamp(1, i64::MAX - 1),
            });
        }
        error => {
            swap.error = error;
            return Ok(lifecycle::changed(state, vec![], false));
        }
    }
    swap.error = 0;
    apply(&mut state, &current.body.replica.node)?;
    Ok(lifecycle::changed(state, vec![], true))
}
