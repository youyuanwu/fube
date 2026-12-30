//! Persisted 2/1 destination. CreateReplica changes an open StandBy to Idle;
//! only the Primary's later configuration controls can admit it as Secondary.
use super::*;
use membership::PairHistory;
use NativeReplicaRole::{Idle, Primary, Secondary};
use NativeReplicaState::{InBuild, Ready};

#[derive(Debug, Clone, PartialEq)]
pub enum StandbyRebuildAction {
    GetStatus(Box<AddInstance>),
    GetLsnReply(NodeInstance, Box<GetLsnReply>),
    ReplicaOpen(Box<AddInstance>, NativeProxyFlags),
    CreateReplicaReply(NodeInstance, Box<CreateReplicaReply>),
    DeactivateReply(NodeInstance, Box<DeactivateReply>),
    UpdateConfiguration(Box<Configuration>),
    ActivateReply(NodeInstance, Box<ActivateReply>),
}

enum Stage {
    StandBy,
    Status,
    Progress(Box<GetLsnReply>),
    Opening(Box<CreateReplica>),
    Idle(Box<CreateReplica>),
    Deactivated(Box<Deactivate>),
    Activating(Box<Activate>),
    Active(Box<Activate>),
}

struct Proposal {
    stage: Stage,
    body: AddInstance,
    history: ReplicaDeactivationInfo,
    membership: Option<Box<Membership>>,
    write: PendingWrite,
}

pub(super) struct State {
    primary: Option<Replica>,
    pair_history: PairHistory,
    history: ReplicaDeactivationInfo,
    stage: Stage,
    pending: Option<Box<Proposal>>,
}

impl State {
    pub(super) fn redirect_candidate(&self) -> Option<(&Replica, &Replica)> {
        let Stage::Progress(reply) = &self.stage else {
            return None;
        };
        let peer = self.primary.as_ref()?;
        (self.pair_history == PairHistory::Shared && !self.writing())
            .then_some((peer, &reply.replica.replica))
    }

    pub(super) fn recovered(
        primary: Replica,
        history: ReplicaDeactivationInfo,
        pair_history: PairHistory,
    ) -> Box<Self> {
        Box::new(Self {
            primary: Some(primary),
            pair_history,
            history,
            stage: Stage::StandBy,
            pending: None,
        })
    }

    pub(super) fn writing(&self) -> bool {
        self.pending.is_some()
    }

    pub(super) fn restart(&mut self) {
        self.stage = Stage::StandBy;
    }

    fn propose(
        &mut self,
        stage: Stage,
        body: AddInstance,
        history: ReplicaDeactivationInfo,
        membership: Option<Box<Membership>>,
    ) {
        self.pending = Some(Box::new(Proposal {
            stage,
            body,
            history,
            membership,
            write: PendingWrite::default(),
        }));
    }
}

pub(super) fn valid_history(info: &ReplicaDeactivationInfo, current: Epoch) -> bool {
    info.catchup_lsn >= 0
        && info.epoch != Epoch::default()
        && info.epoch.data_loss >= 0
        && info.epoch.configuration >= 0
        && !current.older_than(info.epoch)
}

pub(super) fn restore(body: &AddInstance, load: StandbyLoad) -> Result<Option<Box<State>>> {
    let local = &body.replica;
    if body.service.target == 1
        && body.service.minimum == 1
        && local.current_role == Primary
        && local.previous_role == NativeReplicaRole::None
        && matches!(load, StandbyLoad::StandBy | StandbyLoad::InDrop { .. })
    {
        return Ok(None);
    }
    if body.service.target != 2
        || body.service.minimum != 1
        || body.unit.target != 2
        || body.unit.minimum != 1
        || body.service.partitions != 1
        || body.unit.consistency.kind != NativePartitionKind::Singleton
        || !matches!(local.current_role, Idle | Secondary)
        || !matches!(
            local.previous_role,
            NativeReplicaRole::None | Idle | Secondary
        )
        || (local.previous_role == Idle && local.current_role != Secondary)
        || (local.previous_role != NativeReplicaRole::None
            && body.unit.previous == Epoch::default())
        || body.unit.current.older_than(body.unit.previous)
    {
        return Err(Failure::Unsupported(
            "expected persisted singleton or 2/1 rebuild destination",
        ));
    }
    let history = match load {
        StandbyLoad::Rebuild { epoch, catchup_lsn } => {
            ReplicaDeactivationInfo { epoch, catchup_lsn }
        }
        StandbyLoad::InDrop { .. } => return Ok(None),
        StandbyLoad::StandBy | StandbyLoad::BuildPrimary { .. } => {
            return Err(Failure::Admission("missing rebuild history"))
        }
    };
    if !valid_history(&history, body.unit.current) {
        return Err(Failure::Admission("invalid persisted deactivation history"));
    }
    Ok(Some(Box::new(State {
        primary: None,
        pair_history: PairHistory::Shared,
        history,
        stage: Stage::StandBy,
        pending: None,
    })))
}

fn same_owner(a: &Replica, b: &Replica) -> bool {
    a.node == b.node && a.id == b.id && a.instance == b.instance && a.version == b.version
}

pub(super) fn prepare_query(
    body: &mut AddInstance,
    member: &mut Membership,
    primary: &Replica,
    request: &GetLsn,
) -> Result<()> {
    let retain_pc = body.unit.previous != Epoch::default();
    body.unit = membership::recovery_unit(body, retain_pc)?;
    if *request != membership::query(body, &body.replica) {
        return Err(Failure::Admission("unexpected recovered progress query"));
    }
    if !retain_pc {
        body.replica.previous_role = Secondary;
        member.remote.previous_role = Primary;
    }
    member.remote.node = primary.node.clone();
    member.remote.instance = primary.instance;
    member.remote.state = InBuild;
    Ok(())
}

pub(super) fn progress_reply(
    body: &AddInstance,
    history: &ReplicaDeactivationInfo,
    r: &Replica,
) -> Result<Box<GetLsnReply>> {
    if r.first_lsn < 0
        || r.last_lsn < history.catchup_lsn
        || !matches!(r.state, NativeReplicaState::StandBy | Ready)
    {
        return Err(Failure::Admission("invalid recovered peer status"));
    }
    let mut replica = body.replica.clone();
    replica.first_lsn = r.first_lsn;
    replica.last_lsn = r.last_lsn;
    Ok(Box::new(GetLsnReply {
        replica: AddInstanceReply {
            unit: body.unit.clone(),
            replica,
            error: 0,
        },
        deactivation: history.clone(),
    }))
}

impl StandbyDiscovery {
    /// Bind an independently authenticated Primary for this model lifetime.
    /// A stored row never supplies an active peer or a route.
    pub fn bind_rebuild_primary(&mut self, id: EntityId, primary: Replica) -> Result<()> {
        let ft = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown rebuild FT"))?;
        let state = ft
            .rebuild
            .as_mut()
            .ok_or(Failure::Unsupported("not a rebuild destination"))?;
        if self.activation.is_some()
            || state.primary.is_some()
            || primary.node.id == self.local.id
            || primary.node.instance == 0
            || primary.id < 0
            || primary.id == ft.body.replica.id
            || primary.instance < 0
            || primary.current_role != Primary
            || !primary.up
            || primary.state != Ready
            || primary.replication_endpoint.is_empty()
            || to_vec(&primary).map_err(|_| Failure::Capacity)?.len()
                > self.settings.max_command_bytes
        {
            return Err(Failure::Admission("invalid rebuild Primary binding"));
        }
        state.primary = Some(primary);
        Ok(())
    }

    pub fn rebuild_history(&self, id: EntityId) -> Option<&ReplicaDeactivationInfo> {
        let ft = self.units.get(&id)?;
        if let Some(member) = ft
            .membership
            .as_ref()
            .filter(|_| ft.body.replica.current_role == Secondary)
        {
            return Some(&member.history);
        }
        Some(&ft.rebuild.as_ref()?.history)
    }

    fn rebuild_target(
        &mut self,
        id: EntityId,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<Option<&mut Standby>> {
        if header.for_fm_replica || header.number != self.owner.generation {
            return Err(Failure::Admission("foreign rebuild generation"));
        }
        if !self.activation().is_some_and(|a| a.activated) {
            return Ok(None);
        }
        let Some(ft) = self.units.get_mut(&id) else {
            return Ok(None);
        };
        let state = ft
            .rebuild
            .as_ref()
            .ok_or(Failure::Unsupported("not a rebuild destination"))?;
        if state.primary.as_ref().is_none_or(|p| &p.node != source) {
            return Err(Failure::Admission("unbound rebuild Primary"));
        }
        if ft.restarting
            || ft.delete.started()
            || !matches!(ft.reopen, Reopen::Open)
            || !ft.registration.held()
            || state.writing()
        {
            return Ok(None);
        }
        Ok(Some(ft))
    }

    pub fn rebuild_get_lsn(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &GetLsn,
    ) -> Result<Disposition> {
        let limit = self.settings.max_command_bytes;
        let id = request.unit.id.guid.0;
        if let Some(ft) = self.units.get(&id) {
            if ft.primary.writing() || request.unit.current.older_than(ft.body.unit.current) {
                return Ok(Disposition::IgnoredStale);
            }
            if ft.primary.redirect_peer().is_some() {
                return self.redirect_get_lsn(source, header, request);
            }
        }
        let Some(ft) = self.rebuild_target(id, source, header)? else {
            return Ok(Disposition::IgnoredNotReady);
        };
        let state = ft.rebuild.as_mut().unwrap();
        let Some(mut member) = ft.membership.clone() else {
            return Err(Failure::Admission("missing recovered membership"));
        };
        if matches!(state.stage, Stage::Status | Stage::Progress(_))
            && *request == membership::query(&ft.body, &ft.body.replica)
        {
            return Ok(Disposition::Applied);
        }
        if !matches!(state.stage, Stage::StandBy) {
            return Ok(Disposition::IgnoredStale);
        }
        let mut body = ft.body.clone();
        let primary = state.primary.as_ref().expect("bound Primary");
        prepare_query(&mut body, &mut member, primary, request)?;
        member.check_size(&body, limit)?;
        state.propose(Stage::Status, body, state.history.clone(), Some(member));
        Ok(Disposition::Applied)
    }

    fn redirect_get_lsn(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &GetLsn,
    ) -> Result<Disposition> {
        if header.for_fm_replica || header.number != self.owner.generation {
            return Err(Failure::Admission("foreign redirect generation"));
        }
        if !self.activation().is_some_and(|a| a.activated) {
            return Ok(Disposition::IgnoredNotReady);
        }
        let ft = self
            .units
            .get_mut(&request.unit.id.guid.0)
            .expect("redirect FT");
        let peer = ft.primary.redirect_peer().expect("committed redirect");
        if ft.restarting
            || ft.delete.started()
            || !ft.registration.held()
            || !matches!(ft.reopen, Reopen::Open)
        {
            return Ok(Disposition::IgnoredNotReady);
        }
        if peer.node != *source {
            return Err(Failure::Admission("unexpected redirect candidate"));
        }
        // CopyCCToPC preserves an existing PC. GetLSN changes the epoch,
        // not the former Primary's roles or its deactivation history.
        let mut body = ft.body.clone();
        body.unit = membership::recovery_unit(&body, true)?;
        if *request != membership::query(&body, &body.replica) {
            return Err(Failure::Admission("unexpected redirected progress query"));
        }
        let member = ft.membership.clone().expect("recovered pair");
        member.check_size(&body, self.settings.max_command_bytes)?;
        let mut state = State::recovered(peer.clone(), member.history.clone(), PairHistory::Shared);
        state.propose(Stage::Status, body, member.history.clone(), Some(member));
        ft.primary = primary::State::default();
        ft.rebuild = Some(state);
        Ok(Disposition::Applied)
    }

    pub fn rebuild_status_reply(&mut self, reply: &ConfigurationCompletion) -> Result<Disposition> {
        let Some(ft) = self.units.get_mut(&reply.unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        let Some(state) = ft.rebuild.as_mut() else {
            return Ok(Disposition::IgnoredStale);
        };
        let local = &ft.body.replica;
        let r = &reply.local;
        if !matches!(state.stage, Stage::Status)
            || state.writing()
            || ft.restarting
            || ft.delete.started()
            || !ft.registration.held()
            || !reply.flags.is_empty()
            || !reply.replicas.0.is_empty()
            || reply.unit != ft.body.unit
            || !same_owner(r, local)
            || !r.up
            || r.previous_role != local.previous_role
            || r.current_role != local.current_role
        {
            return Ok(Disposition::IgnoredStale);
        }
        if reply.error == 0 {
            state.stage = Stage::Progress(progress_reply(&ft.body, &state.history, r)?);
        }
        Ok(Disposition::Applied)
    }

    pub fn create_replica(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &CreateReplica,
    ) -> Result<Disposition> {
        let incoming = &request.replica.0;
        let id = incoming.unit.id.guid.0;
        let limit = self.settings.max_command_bytes;
        let Some(ft) = self.rebuild_target(id, source, header)? else {
            return Ok(Disposition::IgnoredNotReady);
        };
        let local = &ft.body.replica;
        let member = &incoming.replica;
        let unit = &incoming.unit;
        let state = ft.rebuild.as_mut().unwrap();
        if !same_owner(member, local) || unit.current.older_than(ft.body.unit.current) {
            return Ok(Disposition::IgnoredStale);
        }
        if incoming.service != ft.body.service
            || unit.consistency != ft.body.unit.consistency
            || unit.target != 2
            || unit.minimum != 1
            || unit.current.older_than(unit.previous)
            || !member.up
            || member.state != InBuild
            || !(matches!(
                (member.previous_role, member.current_role),
                (NativeReplicaRole::None, Idle | Secondary) | (Secondary, Secondary)
            ) || (member.previous_role == Primary
                && member.current_role == Secondary
                && local.previous_role == Primary
                && ft.membership.is_some()))
            || !valid_history(&request.deactivation, unit.current)
            || to_vec(request).map_err(|_| Failure::Capacity)?.len() > limit
        {
            return Err(Failure::Admission("invalid persisted CreateReplica"));
        }
        match &state.stage {
            Stage::Opening(old) | Stage::Idle(old) if **old == *request => {
                return Ok(Disposition::Applied)
            }
            Stage::Idle(_) | Stage::Deactivated(_) | Stage::Active(_) => {
                let baseline = if ft.body.unit.previous == Epoch::default() {
                    ft.body.unit.current
                } else {
                    ft.body.unit.previous
                };
                if baseline.primary().older_than(unit.current.primary()) {
                    return self.transient_fault(id, member);
                }
                return Ok(Disposition::IgnoredStale);
            }
            Stage::Progress(progress) => {
                // A tail from an older Primary epoch may be false progress.
                let floor = match state.pair_history {
                    PairHistory::Shared => progress.replica.replica.last_lsn,
                    PairHistory::PrimaryAdvanced => state.history.catchup_lsn,
                };
                if unit != &ft.body.unit
                    || member.previous_role != local.previous_role
                    || request.deactivation.epoch != unit.current
                    || request.deactivation.catchup_lsn < floor
                {
                    return Ok(Disposition::IgnoredPending);
                }
            }
            Stage::StandBy if ft.membership.is_none() => {}
            _ => return Ok(Disposition::IgnoredPending),
        }
        let mut body = ft.body.clone();
        body.unit.current = unit.current;
        let mut history = state.history.clone();
        // CopyCCToPC only for a configured member. An explicit Idle build
        // discards PC; an S/S rebuild keeps the old history until Deactivate.
        if ft.membership.is_none()
            && member.current_role == Secondary
            && local.current_role == Secondary
            && local.previous_role != Secondary
        {
            body.unit.previous = ft.body.unit.current;
            body.replica.previous_role = Secondary;
        }
        if member.current_role == Idle || body.unit.previous == Epoch::default() {
            body.unit.previous = Epoch::default();
            body.replica.previous_role = NativeReplicaRole::None;
            if member.previous_role == NativeReplicaRole::None {
                if request.deactivation.epoch.older_than(history.epoch)
                    || (request.deactivation.epoch == history.epoch
                        && request.deactivation.catchup_lsn != history.catchup_lsn)
                {
                    return Err(Failure::Admission("regressive Idle rebuild history"));
                }
                history = request.deactivation.clone();
            }
        }
        body.replica.current_role = Idle;
        body.replica.state = InBuild;
        body.replica.replication_endpoint.clear();
        body.replica.service_endpoint.clear();
        state.propose(
            Stage::Opening(Box::new(request.clone())),
            body,
            history,
            ft.membership.clone(),
        );
        Ok(Disposition::Applied)
    }

    pub fn rebuild_action(&self, id: EntityId) -> Option<StandbyRebuildAction> {
        use StandbyRebuildAction::*;
        let ft = self.units.get(&id)?;
        let state = ft.rebuild.as_ref()?;
        if state.writing() || ft.restarting || ft.delete.started() || !ft.registration.held() {
            return None;
        }
        let target = state.primary.as_ref()?.node.clone();
        let reply = |replica| {
            Box::new(AddInstanceReply {
                unit: ft.body.unit.clone(),
                replica,
                error: 0,
            })
        };
        Some(match &state.stage {
            Stage::StandBy => return None,
            Stage::Status => GetStatus(Box::new(ft.body.clone())),
            Stage::Progress(reply) => GetLsnReply(target, reply.clone()),
            Stage::Opening(_) => ReplicaOpen(
                Box::new(ft.body.clone()),
                self.config.policy(RetryState::Reopening).flags(ft.failures),
            ),
            Stage::Idle(_) => CreateReplicaReply(target, reply(ft.body.replica.clone())),
            Stage::Deactivated(_) => DeactivateReply(target, reply(ft.close_body().replica)),
            Stage::Activating(request) => {
                UpdateConfiguration(Box::new(request.configuration.clone()))
            }
            Stage::Active(_) => ActivateReply(target, reply(ft.body.replica.clone())),
        })
    }

    pub fn rebuild_open_reply(&mut self, reply: &OpenCompletion) -> Result<Disposition> {
        let id = reply.unit.id.guid.0;
        let Some(ft) = self.units.get_mut(&id) else {
            return Ok(Disposition::IgnoredStale);
        };
        let Some(state) = ft.rebuild.as_mut() else {
            return Ok(Disposition::IgnoredStale);
        };
        let Stage::Opening(request) = &state.stage else {
            return Ok(Disposition::IgnoredStale);
        };
        let policy = self.config.policy(RetryState::Reopening);
        let r = &reply.replica;
        if state.writing()
            || ft.restarting
            || ft.delete.started()
            || !ft.registration.held()
            || ft.body.unit != reply.unit
            || !same_owner(r, &ft.body.replica)
            || r.current_role != Idle
            || r.previous_role != ft.body.replica.previous_role
            || reply.flags != policy.flags(ft.failures)
        {
            return Ok(Disposition::IgnoredStale);
        }
        if to_vec(reply).map_err(|_| Failure::Capacity)?.len() > self.settings.max_command_bytes {
            return Err(Failure::Capacity);
        }
        if reply.error != 0 && reply.error != PROXY_STATE_CHANGED_ON_DATA_LOSS {
            match policy.failure(&mut ft.failures)? {
                Action::Warning => {
                    ft.health = Some(OpeningHealthReport {
                        event: HealthEvent::OpenWarning,
                        error: reply.error,
                        detail: reply.detail.clone(),
                    })
                }
                Action::Drop => ft.delete.proposed = Some(StandbyDeleteStage::Abort),
                Action::None => {}
            }
            if reply.error == APPLICATION_HOST_CRASH && !ft.delete.started() {
                ft.registration.lost();
                ft.restarting = true;
                state.restart();
            }
            return Ok(Disposition::Applied);
        }
        if !r.up
            || r.state != InBuild
            || !r.service_endpoint.is_empty()
            || r.replication_endpoint.is_empty()
        {
            return Err(Failure::Admission("expected reopened InBuild Idle"));
        }
        let mut body = ft.body.clone();
        body.replica
            .replication_endpoint
            .clone_from(&r.replication_endpoint);
        if let Some(member) = &ft.membership {
            member.check_size(&body, self.settings.max_command_bytes)?;
        }
        state.propose(
            Stage::Idle(request.clone()),
            body,
            state.history.clone(),
            ft.membership.clone(),
        );
        Ok(Disposition::Applied)
    }

    pub fn deactivate_rebuild(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &Deactivate,
    ) -> Result<Disposition> {
        let config = &request.configuration;
        let id = config.unit.id.guid.0;
        let limit = self.settings.max_command_bytes;
        let Some(ft) = self.rebuild_target(id, source, header)? else {
            return Ok(Disposition::IgnoredNotReady);
        };
        let state = ft.rebuild.as_mut().unwrap();
        if request.force {
            if matches!(state.stage, Stage::Opening(_))
                || config.unit.current.older_than(ft.body.unit.current)
            {
                return Ok(Disposition::IgnoredStale);
            }
            if request.deactivation != ReplicaDeactivationInfo::default()
                || config
                    .replicas
                    .0
                    .iter()
                    .any(|r| r.previous_role != NativeReplicaRole::None)
            {
                return Err(Failure::Admission("forced restart cannot update history"));
            }
            // Unlike volatile Deactivate this closes with Restart and owes
            // no peer reply. Keep the old epoch until a fresh CreateReplica.
            let member = validate_config(&ft.body, state, config, None, limit)?;
            return self.transient_fault(id, member);
        }
        match &state.stage {
            Stage::Deactivated(old) if **old == *request => return Ok(Disposition::Applied),
            Stage::Deactivated(old) if old.configuration == *config => {}
            Stage::Idle(create)
                if create.replica.0.replica.current_role == Secondary
                    && (create.replica.0.unit.previous == Epoch::default()
                        || create.replica.0.unit.previous == config.unit.previous) => {}
            _ => return Ok(Disposition::IgnoredStale),
        }
        let member = validate_config(&ft.body, state, config, Some(&request.deactivation), limit)?;
        let previous = if ft.membership.is_some() {
            ft.body.replica.previous_role
        } else {
            Secondary
        };
        if member.previous_role != previous
            || config.unit.current != ft.body.unit.current
            || config.unit.previous == Epoch::default()
        {
            return Err(Failure::Admission("unexpected build confirmation"));
        }
        let mut body = ft.body.clone();
        body.unit = config.unit.clone();
        body.replica.previous_role = previous;
        body.replica.state = Ready;
        let mut membership = ft.membership.clone();
        if let Some(pair) = &mut membership {
            if request.deactivation.epoch != body.unit.current
                || matches!(&state.stage, Stage::Idle(create) if create.deactivation != request.deactivation)
            {
                return Err(Failure::Admission("changed recovery history"));
            }
            pair.remote = config
                .replicas
                .0
                .iter()
                .find(|r| r.current_role == Primary)
                .expect("validated Primary")
                .clone();
            pair.history = request.deactivation.clone();
            pair.intermediate = body.unit.current;
            pair.check_size(&body, limit)?;
        }
        // S/S/I or P/S/I stays Idle until Activate changes the runtime role.
        state.propose(
            Stage::Deactivated(Box::new(request.clone())),
            body,
            request.deactivation.clone(),
            membership,
        );
        Ok(Disposition::Applied)
    }

    pub fn activate_rebuild(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &Activate,
    ) -> Result<Disposition> {
        let config = &request.configuration;
        let id = config.unit.id.guid.0;
        let limit = self.settings.max_command_bytes;
        let Some(ft) = self.rebuild_target(id, source, header)? else {
            return Ok(Disposition::IgnoredNotReady);
        };
        let state = ft.rebuild.as_mut().unwrap();
        match &state.stage {
            Stage::Activating(old) | Stage::Active(old) if **old == *request => {
                return Ok(Disposition::Applied)
            }
            Stage::Idle(create) if create.replica.0.replica.current_role == Idle => {}
            Stage::Deactivated(old) if old.configuration == *config => {}
            _ => return Ok(Disposition::IgnoredStale),
        }
        let member = validate_config(&ft.body, state, config, Some(&request.deactivation), limit)?;
        if matches!(state.stage, Stage::Idle(_))
            && (member.previous_role != Idle
                || config.unit.previous != ft.body.unit.current
                || config.unit.current.data_loss != config.unit.previous.data_loss
                || config.unit.previous.configuration.checked_add(1)
                    != Some(config.unit.current.configuration))
        {
            return Err(Failure::Admission(
                "expected I/S admission after Idle build",
            ));
        }
        let mut body = ft.body.clone();
        body.unit = config.unit.clone();
        body.replica.previous_role = member.previous_role;
        body.replica.current_role = Secondary;
        body.replica.state = Ready;
        let membership = if member.previous_role == Idle || ft.membership.is_some() {
            let remote = config
                .replicas
                .0
                .iter()
                .find(|r| r.current_role == Primary)
                .expect("validated Primary");
            let membership = Membership {
                remote: remote.clone(),
                intermediate: Epoch::default(),
                history: request.deactivation.clone(),
                unconfirmed_peer: None,
            };
            membership.check_size(&body, limit)?;
            Some(Box::new(membership))
        } else {
            None
        };
        state.propose(
            Stage::Activating(Box::new(request.clone())),
            body,
            request.deactivation.clone(),
            membership,
        );
        Ok(Disposition::Applied)
    }

    pub fn rebuild_activation_reply(
        &mut self,
        reply: &ConfigurationCompletion,
    ) -> Result<Disposition> {
        let Some(ft) = self.units.get_mut(&reply.unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        let Some(state) = ft.rebuild.as_mut() else {
            return Ok(Disposition::IgnoredStale);
        };
        let Stage::Activating(request) = &state.stage else {
            return Ok(Disposition::IgnoredStale);
        };
        let r = &reply.local;
        if state.writing()
            || ft.restarting
            || ft.delete.started()
            || !ft.registration.held()
            || reply.unit != ft.body.unit
            || !reply.flags.is_empty()
            || reply.replicas != request.configuration.replicas
            || !same_owner(r, &ft.body.replica)
            || r.current_role != Secondary
            || r.previous_role != ft.body.replica.previous_role
        {
            return Ok(Disposition::IgnoredStale);
        }
        if reply.error != 0 {
            return Ok(Disposition::Applied);
        }
        if !r.up
            || r.state != Ready
            || !r.service_endpoint.is_empty()
            || r.replication_endpoint != ft.body.replica.replication_endpoint
        {
            return Err(Failure::Admission(
                "invalid Secondary activation completion",
            ));
        }
        let mut body = ft.body.clone();
        body.unit.previous = Epoch::default();
        body.replica.previous_role = NativeReplicaRole::None;
        let mut membership = ft.membership.clone();
        if let Some(member) = &mut membership {
            member.remote.previous_role = NativeReplicaRole::None;
        }
        state.propose(
            Stage::Active(request.clone()),
            body,
            state.history.clone(),
            membership,
        );
        Ok(Disposition::Applied)
    }

    pub fn rebuild_updates(&self) -> impl Iterator<Item = EntityId> + '_ {
        self.units.iter().filter_map(|(&id, ft)| {
            ft.rebuild
                .as_ref()?
                .pending
                .as_ref()?
                .write
                .unsubmitted()
                .then_some(id)
        })
    }

    pub fn submit_stored_rebuild(&mut self, id: EntityId) -> Result<store::Operation> {
        let ft = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown rebuild FT"))?;
        let update = ft
            .rebuild
            .as_mut()
            .and_then(|r| r.pending.as_mut())
            .ok_or(Failure::Admission("no rebuild update"))?;
        let value = if let Some(member) = &update.membership {
            storage_load::encode_membership(&update.body, Phase::Ready, member)?
        } else {
            storage_load::encode_rebuild(&update.body, Phase::Ready, &update.history)?
        };
        if value.len() > self.settings.max_command_bytes {
            return Err(Failure::Capacity);
        }
        update.write.submit(
            &*self.store,
            Record {
                key: ft.key.clone(),
                value,
            },
        )
    }

    pub fn poll_rebuild(&mut self, id: EntityId) -> Result<Disposition> {
        let ft = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown rebuild FT"))?;
        let Some(state) = ft.rebuild.as_mut() else {
            return Ok(Disposition::IgnoredStale);
        };
        let Some(update) = state.pending.as_mut() else {
            return Ok(Disposition::IgnoredStale);
        };
        match update.write.poll()? {
            Disposition::Applied => {}
            other => return Ok(other),
        }
        let update = state.pending.take().unwrap();
        if matches!(update.stage, Stage::Opening(_)) {
            let upload = self.upload.as_mut().expect("registered node");
            upload.pending.remove(&id);
            upload.sent.remove(&id);
        }
        if matches!(update.stage, Stage::Idle(_)) {
            if self.config.policy(RetryState::Reopening).clear(ft.failures) {
                ft.health = Some(OpeningHealthReport {
                    event: HealthEvent::ClearOpenWarning,
                    error: 0,
                    detail: Default::default(),
                });
            }
            ft.failures = 0;
        }
        ft.body = update.body;
        ft.membership = update.membership;
        state.stage = update.stage;
        state.history = update.history;
        Ok(Disposition::Applied)
    }
}

fn validate_config<'a>(
    body: &AddInstance,
    state: &State,
    config: &'a Configuration,
    history: Option<&ReplicaDeactivationInfo>,
    limit: usize,
) -> Result<&'a Replica> {
    let primary = state.primary.as_ref().expect("bound Primary");
    let local = &body.replica;
    let members = &config.replicas.0;
    let member = members
        .iter()
        .find(|r| r.node == local.node)
        .ok_or(Failure::Admission("missing local rebuild member"))?;
    if members.len() != 2
        || config.unit.consistency != body.unit.consistency
        || config.unit.target != 2
        || config.unit.minimum != 1
        || config.service != body.service
        || config.unit.current.older_than(config.unit.previous)
        || config.unit.current.older_than(body.unit.current)
        || (history.is_some()
            && body.unit.previous != Epoch::default()
            && config.unit.previous != body.unit.previous)
        || !same_owner(member, local)
        || !member.up
        || member.state != Ready
        || member.current_role != Secondary
        || !member.service_endpoint.is_empty()
        || (history.is_some() && member.replication_endpoint != local.replication_endpoint)
        || !members.iter().any(|p| {
            same_owner(p, primary)
                && p.up
                && p.state == Ready
                && p.current_role == Primary
                && (history.is_none()
                    || p.previous_role
                        == match local.previous_role {
                            Primary => Secondary,
                            Secondary => Primary,
                            _ => primary.current_role,
                        })
                // Recovery bound a StandBy. Its authenticated Primary may
                // publish a new endpoint at catch-up, before Deactivate.
                && if primary.state == NativeReplicaState::StandBy && history.is_some() {
                    !p.replication_endpoint.is_empty() && !p.service_endpoint.is_empty()
                } else {
                    p.replication_endpoint == primary.replication_endpoint
                }
        })
        || history.is_some_and(|h| {
            !valid_history(h, config.unit.current)
                || h.epoch.older_than(state.history.epoch)
                || (h.epoch == state.history.epoch && h.catchup_lsn != state.history.catchup_lsn)
        })
        || to_vec(config).map_err(|_| Failure::Capacity)?.len() > limit
    {
        return Err(Failure::Admission(
            "invalid rebuild membership or deactivation history",
        ));
    }
    Ok(member)
}
