//! The second member is no longer a disposable Idle once FM starts I/S
//! admission. Preserve its PC/IC/CC roles even if the local host is lost.
use super::*;
use NativeReplicaRole::{Idle, Primary, Secondary};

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
        let (primary, secondary) = match (local.current_role, remote.current_role) {
            (Primary, Secondary) => (local, remote),
            (Secondary, Primary) => (remote, local),
            _ => {
                return Err(Failure::Admission(
                    "expected persisted Primary and Secondary",
                ))
            }
        };
        let stable = unit.previous == Epoch::default();
        let roles = if stable {
            primary.previous_role == NativeReplicaRole::None
                && secondary.previous_role == NativeReplicaRole::None
                && self.intermediate == Epoch::default()
        } else {
            primary.previous_role == Primary
                && secondary.previous_role == Idle
                && unit.previous.data_loss == unit.current.data_loss
                && unit.previous.configuration.checked_add(1) == Some(unit.current.configuration)
                && unit.previous.primary() == unit.current.primary()
                && (self.intermediate == Epoch::default()
                    || (local.current_role == Primary && self.intermediate == unit.current))
        };
        if !roles
            || unit.target != 2
            || unit.minimum != 1
            || body.service.target != 2
            || body.service.minimum != 1
            || !matches!(
                local.state,
                NativeReplicaState::Ready | NativeReplicaState::StandBy
            )
            || local.node.id == remote.node.id
            || remote.node.instance == 0
            || remote.id < 0
            || remote.id == local.id
            || remote.instance < 0
            || !remote.up
            || remote.state != NativeReplicaState::Ready
            || !secondary.service_endpoint.is_empty()
            || !rebuild::valid_history(&self.history, unit.current)
        {
            return Err(Failure::Admission("invalid persisted admission membership"));
        }
        Ok(())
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
