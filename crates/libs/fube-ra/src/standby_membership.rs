//! Configured peers survive local host loss, including during S/S rebuild.
use super::*;
use fubst::serde::ObjectArray;
use NativeReplicaRole::{Idle, Primary, Secondary};
use NativeReplicaState::{InBuild, Ready, StandBy};

const PRIMARY_STEP: i64 = 0x1_0000_0001;

// Stable 3/2 is deliberately not a pair with an optional extra voter.
// Pair recovery and its single-peer history proofs must never consume it.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct QuorumMembership {
    pub(super) remotes: ObjectArray<Vec<Replica>>,
    pub(super) history: ReplicaDeactivationInfo,
}

pub(super) fn quorum_profile(body: &AddInstance) -> bool {
    body.service.persisted
        && body.service.stateful
        && body.service.partitions == 1
        && body.unit.consistency.kind == NativePartitionKind::Singleton
        && body.service.target == 3
        && body.service.minimum == 2
        && body.unit.target == 3
        && body.unit.minimum == 2
        && body.unit.previous == Epoch::default()
        && body.replica.previous_role == NativeReplicaRole::None
        && matches!(body.replica.current_role, Primary | Secondary)
}

impl QuorumMembership {
    pub(super) fn validate(&self, body: &AddInstance, phase: Phase) -> Result<()> {
        let local = &body.replica;
        let members = std::iter::once(local).chain(&self.remotes.0);
        if !quorum_profile(body)
            || !matches!(self.remotes.0.len(), 1 | 2)
            || (self.remotes.0.len() == 1 && self.history.epoch != body.unit.current)
            || !rebuild::valid_history(&self.history, body.unit.current)
            || self.history.epoch.primary() != body.unit.current.primary()
            || !matches!(
                (phase, local.state, local.up),
                (Phase::Ready, Ready, true)
                    | (Phase::Ready, StandBy, _)
                    | (Phase::Opening, StandBy, true)
            )
            || self.remotes.0.iter().any(|r| !r.up || r.state != Ready)
            || members
                .clone()
                .filter(|r| r.current_role == Primary)
                .count()
                != 1
            || members.clone().enumerate().any(|(i, r)| {
                r.node.instance == 0
                    || r.id < 0
                    || r.instance < 0
                    || r.previous_role != NativeReplicaRole::None
                    || !matches!(r.current_role, Primary | Secondary)
                    || (r.current_role != Primary && !r.service_endpoint.is_empty())
                    || members
                        .clone()
                        .take(i)
                        .any(|other| other.node.id == r.node.id || other.id == r.id)
            })
        {
            return Err(Failure::Admission(
                "invalid stable persisted 3/2 membership",
            ));
        }
        Ok(())
    }

    pub(super) fn clear_remote_runtime(&mut self) {
        self.remotes.0.iter_mut().for_each(clear_runtime);
    }

    pub(super) fn append_report(&self, info: &mut FailoverUnitInfo) {
        info.replicas
            .0
            .extend(self.remotes.0.iter().map(|r| ReplicaInfo {
                description: r.clone(),
                intermediate_role: NativeReplicaRole::None,
            }));
    }

    pub(super) fn matches_report(&self, info: &FailoverUnitInfo, owner: &Replica) -> bool {
        matches!(info.replicas.0.as_slice(), [local, remotes @ ..]
            if info.intermediate == Epoch::default()
                && !info.local_deleted
                && !info.report_from_primary
                && local.description.previous_role == owner.previous_role
                && local.description.current_role == owner.current_role
                && local.intermediate_role == NativeReplicaRole::None
                && remotes.iter().all(|r| r.intermediate_role == NativeReplicaRole::None)
                && remotes.iter().map(|r| &r.description).eq(&self.remotes.0))
    }
}

fn clear_runtime(replica: &mut Replica) {
    replica.first_lsn = -1;
    replica.last_lsn = -1;
    replica.service_endpoint.clear();
    replica.replication_endpoint.clear();
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Membership {
    pub(super) remote: Replica,
    pub(super) intermediate: Epoch,
    pub(super) history: ReplicaDeactivationInfo,
    // Kept separately in format 6 until the peer's history is confirmed.
    #[serde(skip)]
    pub(super) unconfirmed_peer: Option<ReplicaDeactivationInfo>,
}

impl Membership {
    pub(super) fn validate(&self, body: &AddInstance) -> Result<()> {
        let local = &body.replica;
        let remote = &self.remote;
        let unit = &body.unit;
        let stable = unit.previous == Epoch::default();
        // A failed S/P election retains the old Primary in PC. On the
        // next attempt its reopened StandBy can answer GetLSN, not vote in CC.
        let round = recovery_round(unit.previous, unit.current);
        // Round 3 repeats the PC-only query after losing the round 2 candidate.
        let retrying = matches!(round, 2 | 3)
            && local.state == StandBy
            && remote.up
            && remote.state == StandBy
            && !unit.previous.older_than(self.history.epoch);
        let failing_over = !stable
            && ((round == 1 && !remote.up && remote.state == Ready) || retrying)
            && local.previous_role == Secondary
            && local.current_role == Primary
            && matches!(local.state, InBuild | Ready | StandBy)
            && remote.previous_role == Primary
            && remote.current_role == NativeReplicaRole::None
            && self.intermediate == Epoch::default()
            && ((local.state != InBuild && self.history.epoch == unit.current)
                || !unit.previous.older_than(self.history.epoch));
        // Outside a reconfiguration the returning voter opens S/I with
        // PC == CC. The surviving Primary still has no PC.
        let reopening = unit.previous == unit.current
            && !stable
            && local.previous_role == Secondary
            && local.current_role == Idle
            && matches!(local.state, InBuild | StandBy)
            && remote.current_role == Primary
            && remote.previous_role == Primary
            && remote.state == Ready
            && self.intermediate == Epoch::default();
        let refreshing = stable
            && local.current_role == Primary
            && matches!(local.state, Ready | StandBy)
            && remote.current_role == Secondary
            && remote.state == InBuild;
        let reverted = retrying
            && local.previous_role == Secondary
            && local.current_role == Secondary
            && remote.previous_role == Primary
            && remote.current_role == Primary
            && self.intermediate == Epoch::default();
        let recovery = !stable
            && !reopening
            && !failing_over
            && !reverted
            && matches!(
                (local.previous_role, remote.previous_role),
                (Primary, Secondary) | (Secondary, Primary)
            );
        if let Some(old) = &self.unconfirmed_peer {
            if !recovery
                || local.current_role != Primary
                || remote.current_role != Secondary
                || !(remote.state == InBuild
                    || (remote.state == Ready
                        && self.history.epoch == unit.current
                        && self.intermediate == unit.current))
                || recovery_round(unit.previous, self.history.epoch) == 0
                || !rebuild::valid_history(old, self.history.epoch)
                || (unit.previous.older_than(old.epoch)
                    && recovery_round(unit.previous, old.epoch) == 0)
                || !old.epoch.primary().older_than(self.history.epoch.primary())
                || old.catchup_lsn > self.history.catchup_lsn
            {
                return Err(Failure::Admission("invalid unconfirmed peer history"));
            }
        }
        let roles = if reopening || failing_over || reverted {
            true
        } else if recovery {
            let intermediate = self.intermediate == unit.current;
            let promoted = self.history.epoch == unit.current;
            // A local restart replaces any of these states with StandBy,
            // without changing the peer's state, history or IC.
            let phase = matches!(
                (
                    local.current_role,
                    local.state,
                    remote.state,
                    promoted,
                    intermediate
                ),
                (Primary | Idle, StandBy | InBuild, InBuild, false, false)
                    | (Primary, StandBy | Ready, InBuild | Ready, true, true)
                    | (Secondary, StandBy, InBuild, false, false)
                    | (Idle, StandBy | Ready, Ready, true, true)
                    | (Secondary, StandBy | Ready, Ready, true, false)
            );
            // Phase 2 Deactivate records IC on the destination
            // before the candidate refreshes its quorum, both on old history.
            let confirming = !promoted
                && matches!(
                    (
                        local.current_role,
                        local.state,
                        remote.current_role,
                        remote.state,
                        intermediate
                    ),
                    (Idle, StandBy | Ready, Primary, InBuild, true)
                        | (Primary, StandBy | InBuild, Secondary, Ready, false)
                );
            let prior_catchup = recovery_round(unit.previous, self.history.epoch) > 0
                && recovery_round(self.history.epoch, unit.current) > 0;
            // A new DoReconfiguration clears the Primary's IC. A GetLSN
            // does not clear the destination's previous Deactivate evidence.
            let retained_ic = (prior_catchup
                && local.current_role == Idle
                && self.intermediate == self.history.epoch)
                || (self.history.epoch.older_than(self.intermediate)
                    && phase2_vote(unit, self.intermediate, local, remote));
            self.valid_recovery_roles(body, promoted)
                && (self.intermediate == Epoch::default() || intermediate || retained_ic)
                && (promoted || prior_catchup || !unit.previous.older_than(self.history.epoch))
                && (phase || confirming)
        } else {
            let (primary, secondary) = match (local.current_role, remote.current_role) {
                (Primary, Secondary) => (local, remote),
                (Secondary, Primary) => (remote, local),
                _ => {
                    return Err(Failure::Admission(
                        "expected persisted Primary and Secondary",
                    ))
                }
            };
            if stable {
                primary.previous_role == NativeReplicaRole::None
                    && secondary.previous_role == NativeReplicaRole::None
                    && self.intermediate == Epoch::default()
            } else {
                primary.previous_role == Primary
                    && secondary.previous_role == Idle
                    && unit.previous.data_loss == unit.current.data_loss
                    && unit.previous.configuration.checked_add(1)
                        == Some(unit.current.configuration)
                    && unit.previous.primary() == unit.current.primary()
                    && (self.intermediate == Epoch::default()
                        || (local.current_role == Primary && self.intermediate == unit.current))
            }
        };
        if !roles
            || (!recovery
                && !reopening
                && !failing_over
                && !reverted
                && !refreshing
                && (!matches!(local.state, StandBy | Ready) || remote.state != Ready))
            || unit.target != 2
            || unit.minimum != 1
            || body.service.target != 2
            || body.service.minimum != 1
            || local.node.id == remote.node.id
            || remote.node.instance == 0
            || remote.id < 0
            || remote.id == local.id
            || remote.instance < 0
            || (!remote.up && !failing_over)
            || [local, remote]
                .iter()
                .any(|r| r.current_role != Primary && !r.service_endpoint.is_empty())
            || !rebuild::valid_history(&self.history, unit.current)
        {
            return Err(Failure::Admission("invalid persisted membership"));
        }
        Ok(())
    }

    fn valid_recovery_roles(&self, body: &AddInstance, promoted: bool) -> bool {
        let unit = &body.unit;
        let local = &body.replica;
        let roles = (
            local.previous_role,
            local.current_role,
            self.remote.current_role,
        );
        let round = recovery_round(unit.previous, unit.current);
        if round == 0 {
            return false;
        }
        match roles {
            // A fresh FM round after interrupted GetLSN can keep the same
            // candidate and the original PC, rather than exchanging roles.
            (Primary, Primary, Secondary) | (Secondary, Secondary | Idle, Primary) => true,
            (Secondary, Primary, Secondary) => round >= 2,
            // CreateReplica changes only the local role until Deactivate.
            (Primary, Idle, Secondary) => round >= 2 && !promoted,
            // Live Phase 2 can confirm the former Primary before catch-up.
            (Primary, Idle, Primary) if !promoted && self.remote.state == InBuild => {
                phase2_vote(unit, self.intermediate, local, &self.remote)
                    || recovery_round(unit.previous, self.history.epoch) >= 2
            }
            (Primary, Idle | Secondary, Primary) => {
                recovery_round(unit.previous, self.history.epoch) >= 2
            }
            _ => false,
        }
    }

    pub(super) fn check_size(&self, body: &AddInstance, limit: usize) -> Result<()> {
        if storage_load::encode_membership(body, Phase::Ready, self)?.len() > limit {
            return Err(Failure::Capacity);
        }
        Ok(())
    }

    pub(super) fn clear_remote_runtime(&mut self) {
        clear_runtime(&mut self.remote);
    }

    fn role(&self, replica: &Replica) -> NativeReplicaRole {
        if self.intermediate == Epoch::default() {
            NativeReplicaRole::None
        } else if replica.current_role == Idle {
            // Deactivate confirmed S/S but the local runtime is still Idle.
            Secondary
        } else {
            replica.current_role
        }
    }

    fn remote_info(&self) -> ReplicaInfo {
        let mut description = self.remote.clone();
        description.first_lsn = -1;
        description.last_lsn = -1;
        ReplicaInfo {
            description,
            intermediate_role: self.role(&self.remote),
        }
    }

    pub(super) fn append_report(&self, info: &mut FailoverUnitInfo) {
        info.intermediate = self.intermediate;
        let local = &mut info.replicas.0[0];
        local.intermediate_role = self.role(&local.description);
        info.replicas.0.push(self.remote_info());
    }

    pub(super) fn matches_report(&self, info: &FailoverUnitInfo, owner: &Replica) -> bool {
        matches!(info.replicas.0.as_slice(), [local, remote]
            if info.intermediate == self.intermediate
                && local.description.previous_role == owner.previous_role
                && local.description.current_role == owner.current_role
                && local.intermediate_role == self.role(owner)
                && *remote == self.remote_info())
    }
}

// Zero is not a recovery round. A retained PC can span multiple exact
// Primary increments, but every new request must still advance by just one.
pub(super) fn recovery_round(pc: Epoch, cc: Epoch) -> i64 {
    if pc == Epoch::default()
        || pc.configuration < 0
        || pc.data_loss != cc.data_loss
        || cc.configuration <= pc.configuration
    {
        return 0;
    }
    let delta = cc.configuration - pc.configuration;
    if delta % PRIMARY_STEP == 0 {
        delta / PRIMARY_STEP
    } else {
        0
    }
}

// A live Phase 2 Deactivate can precede catch-up. A later GetLSN advances
// CC but leaves the original intermediate vote at its own epoch.
fn phase2_vote(
    unit: &FailoverUnit,
    intermediate: Epoch,
    local: &Replica,
    remote: &Replica,
) -> bool {
    let first_build = match (local.previous_role, remote.previous_role) {
        (Secondary, Primary) => 1,
        (Primary, Secondary) => 2,
        _ => return false,
    };
    local.current_role == Idle
        && remote.current_role == Primary
        && remote.state == InBuild
        && recovery_round(unit.previous, intermediate) >= first_build
        && (intermediate == unit.current || recovery_round(intermediate, unit.current) > 0)
}

pub(super) fn reopened_from(local: &Replica, saved: &Replica) -> bool {
    local.node.id == saved.node.id
        && local.node.instance >= saved.node.instance
        && saved.node.instance != 0
        && local.id == saved.id
        && saved.instance.checked_add(1) == Some(local.instance)
        && local.version == saved.version
        && local.up
        && local.state == StandBy
        && saved.up
        && saved.service_endpoint.is_empty()
        && saved.replication_endpoint.is_empty()
        && (saved.first_lsn, saved.last_lsn) == (-1, -1)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PairHistory {
    Shared,
    PrimaryAdvanced,
}

pub(super) fn interrupted_pair(p: &FailoverUnitInfo, s: &FailoverUnitInfo) -> Option<PairHistory> {
    compare_reports(p, s, false)
}

pub(super) fn live_pair(p: &FailoverUnitInfo, s: &FailoverUnitInfo) -> Option<PairHistory> {
    compare_reports(p, s, true)
}

fn compare_reports(p: &FailoverUnitInfo, s: &FailoverUnitInfo, live: bool) -> Option<PairHistory> {
    use PairHistory::{PrimaryAdvanced, Shared};
    let ([primary, old_s], [secondary, old_p]) = (p.replicas.0.as_slice(), s.replicas.0.as_slice())
    else {
        return None;
    };
    let mut unit = p.unit.clone();
    unit.previous = s.unit.previous;
    if p.unit.previous == Epoch::default()
        || p.unit.previous.data_loss != p.unit.current.data_loss
        || s.unit != unit
        || s.service != p.service
        || p.local_deleted
        || s.local_deleted
        || p.report_from_primary
        || s.report_from_primary
        || primary.description.current_role != Primary
        || old_s.description.current_role != Secondary
        || !reopened_from(&primary.description, &old_p.description)
        || !reopened_from(&secondary.description, &old_s.description)
    {
        return None;
    }
    let pc = (
        primary.description.previous_role,
        old_s.description.previous_role,
    );
    let round = recovery_round(p.unit.previous, p.unit.current);
    // The original Secondary can only start a build after a redirect.
    let first_build = if pc.0 == Primary { 1 } else { 2 };
    let recovery =
        matches!(pc, (Primary, Secondary) | (Secondary, Primary)) && round >= first_build;
    let same_pc = recovery
        && s.unit.previous == p.unit.previous
        && old_p.description.previous_role == pc.0
        && secondary.description.previous_role == pc.1;
    let no_secondary_ic = s.intermediate == Epoch::default()
        && secondary.intermediate_role == NativeReplicaRole::None
        && old_p.intermediate_role == NativeReplicaRole::None;
    // GetLSN preserves the destination's configuration. In particular, a
    // redirected build starts with P/P opposite S/P, then P/I opposite S/P.
    let destination = (
        secondary.description.current_role,
        old_p.description.current_role,
    );
    let retained_ic = recovery_round(s.unit.previous, s.intermediate) >= first_build
        && recovery_round(s.intermediate, s.unit.current) > 0
        && destination == (Idle, Primary)
        && secondary.intermediate_role == Secondary
        && old_p.intermediate_role == Primary;
    let prior_view = destination == (pc.1, pc.0)
        || (destination == (Idle, pc.0)
            && (live || p.intermediate == p.unit.current || round > first_build))
        || (pc.0 == Secondary && round >= 3 && matches!(destination, (Idle | Secondary, Primary)));
    let querying = same_pc
        && old_s.description.state == InBuild
        && old_p.description.state == InBuild
        && (retained_ic || (no_secondary_ic && prior_view));
    // Live copy precedes catch-up. The destination votes first; only its
    // acknowledgment lets the candidate list a Ready voter. Neither proves
    // that the new Primary history has reached the destination.
    let phase2 = live
        && same_pc
        && s.intermediate == s.unit.current
        && secondary.intermediate_role == Secondary
        && old_p.intermediate_role == Primary
        && phase2_vote(
            &s.unit,
            s.intermediate,
            &secondary.description,
            &old_p.description,
        );
    if p.intermediate == Epoch::default() {
        // Neither side passed catch-up. The unfinished CC is an epoch fence,
        // not an activated configuration that can replace the original PC.
        return ((querying || (phase2 && matches!(old_s.description.state, InBuild | Ready)))
            && [primary, old_s]
                .iter()
                .all(|r| r.intermediate_role == NativeReplicaRole::None))
        .then_some(Shared);
    }

    if p.intermediate != p.unit.current
        || primary.intermediate_role != Primary
        || old_s.intermediate_role != Secondary
    {
        return None;
    }
    if live {
        if old_s.description.state != Ready {
            return None;
        }
        if phase2 {
            return Some(PrimaryAdvanced);
        }
    } else if querying {
        return Some(PrimaryAdvanced);
    }
    if old_p.description.state != Ready || old_p.description.current_role != Primary {
        return None;
    }
    if same_pc && secondary.description.current_role == Idle {
        // S/S/I or P/S/I proves Deactivate committed even if its reply was lost.
        return (matches!(old_s.description.state, InBuild | Ready)
            && s.intermediate == s.unit.current
            && secondary.intermediate_role == Secondary
            && old_p.intermediate_role == Primary)
            .then_some(Shared);
    }
    if old_s.description.state != Ready
        || secondary.description.current_role != Secondary
        || !no_secondary_ic
    {
        return None;
    }
    if same_pc {
        return Some(Shared);
    }
    // The Secondary cleared PC on activation while the Primary still
    // reports IC. Only their shared CC can now be the next FM baseline.
    let admission = pc == (Primary, Idle)
        && p.unit.previous.configuration.checked_add(1) == Some(p.unit.current.configuration)
        && p.unit.previous.primary() == p.unit.current.primary();
    ((admission || recovery)
        && s.unit.previous == Epoch::default()
        && secondary.description.previous_role == NativeReplicaRole::None
        && old_p.description.previous_role == NativeReplicaRole::None)
        .then_some(Shared)
}

pub(super) fn recovery_unit(body: &AddInstance, retain_pc: bool) -> Result<FailoverUnit> {
    let mut unit = body.unit.clone();
    if body.replica.state != StandBy
        || (retain_pc && recovery_round(unit.previous, unit.current) == 0)
    {
        return Err(Failure::Admission("unexpected StandBy recovery round"));
    }
    if !retain_pc {
        unit.previous = unit.current;
    }
    unit.current.configuration = unit
        .current
        .configuration
        .checked_add(PRIMARY_STEP)
        .ok_or(Failure::Capacity)?;
    Ok(unit)
}

pub(super) fn identity(target: &Replica) -> Replica {
    Replica {
        node: target.node.clone(),
        id: target.id,
        instance: target.instance,
        ..Default::default()
    }
}

pub(super) fn query(body: &AddInstance, target: &Replica) -> GetLsn {
    AddInstance {
        unit: body.unit.clone(),
        service: body.service.clone(),
        replica: identity(target),
    }
}

fn matches_owner(member: &Replica, owner: &Replica) -> bool {
    let mut expected = owner.clone();
    expected.previous_role = owner.current_role;
    if owner.current_role == Idle {
        expected.current_role = Secondary;
    }
    // FM need not know the RAP progress or published endpoints. It cannot
    // replace them, and the outgoing vector always uses our committed copy.
    if member.service_endpoint.is_empty() {
        expected.service_endpoint.clear();
    }
    if member.replication_endpoint.is_empty() {
        expected.replication_endpoint.clear();
    }
    if (member.first_lsn, member.last_lsn) == (-1, -1) {
        expected.first_lsn = -1;
        expected.last_lsn = -1;
    }
    *member == expected
}

pub(super) fn admission(
    ft: &Standby,
    request: &DoReconfiguration,
    limit: usize,
) -> Result<(AddInstance, Membership)> {
    let build = ft
        .build
        .as_ref()
        .ok_or(Failure::Unsupported("not a persisted build Primary"))?;
    let idle = build.ready_idle().ok_or(Failure::Admission(
        "admission requires committed Ready Idle",
    ))?;
    if !ft.primary.complete() || ft.membership.is_some() {
        return Err(Failure::Admission(
            "admission requires a sole promoted Primary",
        ));
    }
    let mut remote = idle.clone();
    let local = admit_idles(&ft.body, std::slice::from_mut(&mut remote), request)?;
    // Reserve space for the largest row before accepting the FM intent:
    // the intermediate epoch is populated only after catch-up commits.
    let mut membership = Membership {
        remote,
        intermediate: local.unit.current,
        history: build.history.clone(),
        unconfirmed_peer: None,
    };
    membership.check_size(&local, limit)?;
    membership.intermediate = Epoch::default();
    membership.check_size(&local, limit)?;
    Ok((local, membership))
}

pub(in crate::entity) fn admit_idles(
    primary: &AddInstance,
    idles: &mut [Replica],
    request: &DoReconfiguration,
) -> Result<AddInstance> {
    let config = &request.configuration;
    let mut expected = primary.unit.clone();
    expected.previous = expected.current;
    expected.current.configuration = expected
        .current
        .configuration
        .checked_add(1)
        .ok_or(Failure::Capacity)?;
    if request.phase0_duration != i64::MAX
        || config.unit != expected
        || expected.previous.primary() != expected.current.primary()
        || config.service != primary.service
        || idles.len() + 1 != primary.unit.target as usize
        || config.replicas.0.len() != idles.len() + 1
        || !config
            .replicas
            .0
            .iter()
            .any(|r| matches_owner(r, &primary.replica))
        || idles
            .iter()
            .any(|idle| !config.replicas.0.iter().any(|r| matches_owner(r, idle)))
    {
        return Err(Failure::Admission(
            "admission changed the epoch, service or replica owners",
        ));
    }
    let mut local = primary.clone();
    local.unit = expected;
    local.replica.previous_role = Primary;
    for remote in idles {
        remote.previous_role = remote.current_role;
        remote.current_role = Secondary;
    }
    Ok(local)
}
