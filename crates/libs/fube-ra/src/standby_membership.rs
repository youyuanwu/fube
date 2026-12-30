//! A configured peer survives local host loss, including during S/S rebuild.
use super::*;
use NativeReplicaRole::{Idle, Primary, Secondary};
use NativeReplicaState::{InBuild, Ready, StandBy};

const PRIMARY_STEP: i64 = 0x1_0000_0001;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Membership {
    pub(super) remote: Replica,
    pub(super) intermediate: Epoch,
    pub(super) history: ReplicaDeactivationInfo,
}

impl Membership {
    pub(super) fn validate(&self, body: &AddInstance) -> Result<()> {
        let local = &body.replica;
        let remote = &self.remote;
        let unit = &body.unit;
        let stable = unit.previous == Epoch::default();
        let recovery = !stable
            && matches!(
                (local.previous_role, remote.previous_role),
                (Primary, Secondary) | (Secondary, Primary)
            );
        let roles = if recovery {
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
            let round = self.valid_recovery_roles(body, promoted);
            round
                && unit.previous.data_loss == unit.current.data_loss
                && (self.intermediate == Epoch::default() || intermediate)
                && (promoted || !unit.previous.older_than(self.history.epoch))
                && phase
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
            || (!recovery && (!matches!(local.state, StandBy | Ready) || remote.state != Ready))
            || unit.target != 2
            || unit.minimum != 1
            || body.service.target != 2
            || body.service.minimum != 1
            || local.node.id == remote.node.id
            || remote.node.instance == 0
            || remote.id < 0
            || remote.id == local.id
            || remote.instance < 0
            || !remote.up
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
        if is_first_round(unit) {
            return matches!(
                roles,
                (Primary, Primary, Secondary) | (Secondary, Secondary | Idle, Primary)
            );
        }
        if unit.previous.configuration.checked_add(2 * PRIMARY_STEP)
            != Some(unit.current.configuration)
        {
            return false;
        }
        match roles {
            (Secondary, Primary, Secondary) => true,
            // GetLSN and a second redirect retain or revert to the original CC.
            (Primary, Primary, Secondary) | (Secondary, Secondary, Primary) => {
                !promoted && local.state == StandBy
            }
            // CreateReplica changes only the local role until Deactivate.
            (Primary, Idle, Secondary) => !promoted,
            (Primary, Idle | Secondary, Primary) => promoted,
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
        self.remote.first_lsn = -1;
        self.remote.last_lsn = -1;
        self.remote.service_endpoint.clear();
        self.remote.replication_endpoint.clear();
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

fn is_first_round(unit: &FailoverUnit) -> bool {
    unit.previous.configuration.checked_add(PRIMARY_STEP) == Some(unit.current.configuration)
}

pub(super) fn recovery_unit(body: &AddInstance, redirect: bool) -> Result<FailoverUnit> {
    let mut unit = body.unit.clone();
    if body.replica.state != StandBy
        || (redirect && (unit.previous == Epoch::default() || !is_first_round(&unit)))
        || (!redirect && unit.previous != Epoch::default())
    {
        return Err(Failure::Admission("unexpected StandBy recovery round"));
    }
    if !redirect {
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
    let config = &request.configuration;
    let build = ft
        .build
        .as_ref()
        .ok_or(Failure::Unsupported("not a persisted build Primary"))?;
    let idle = build.ready_idle().ok_or(Failure::Admission(
        "admission requires committed Ready Idle",
    ))?;
    let mut expected = ft.body.unit.clone();
    expected.previous = expected.current;
    expected.current.configuration = expected
        .current
        .configuration
        .checked_add(1)
        .ok_or(Failure::Capacity)?;
    if !ft.primary.complete()
        || ft.membership.is_some()
        || request.phase0_duration != i64::MAX
        || config.unit != expected
        || config.service != ft.body.service
        || config.replicas.0.len() != 2
        || !config
            .replicas
            .0
            .iter()
            .any(|r| matches_owner(r, &ft.body.replica))
        || !config.replicas.0.iter().any(|r| matches_owner(r, idle))
    {
        return Err(Failure::Admission(
            "admission changed the epoch, service or replica owners",
        ));
    }
    let mut local = ft.body.clone();
    local.unit = expected;
    local.replica.previous_role = Primary;
    let mut remote = idle.clone();
    remote.previous_role = Idle;
    remote.current_role = Secondary;
    // Reserve space for the largest row before accepting the FM intent:
    // the intermediate epoch is populated only after catch-up commits.
    let mut membership = Membership {
        remote,
        intermediate: local.unit.current,
        history: build.history.clone(),
    };
    membership.check_size(&local, limit)?;
    membership.intermediate = Epoch::default();
    membership.check_size(&local, limit)?;
    Ok((local, membership))
}
