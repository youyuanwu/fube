//! Persisted Primary with one voting member and one FM-directed Idle slot.
use super::*;
use fubst::serde::ObjectArray;
use NativeReplicaRole::{Idle, Primary};
use NativeReplicaState::{Dropped, InBuild, Ready};

// Common/ErrorCodeValue.h:69 maps REReplicaAlreadyExists to FABRIC_E_INVALID_OPERATION.
const ALREADY_EXISTS: i64 = 0x8007_1bfd_u32 as i32 as i64;

#[derive(Clone, Debug, PartialEq)]
pub enum StandbyBuildAction {
    CreateReplica(Box<CreateReplica>),
    BuildIdle(Box<AddInstance>, Box<Replica>),
    RefreshConfiguration(Box<Configuration>, Box<Replica>),
    AddReplicaReply(Box<AddReplicaReply>),
    RemoveIdle(Box<AddInstance>, Box<Replica>),
    RemoveReplicaReply(Box<RemoveReplicaReply>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Creating,
    Building,
    Refresh,
    ReadyIdle,
    Failed(i64),
    Removing,
    Removed,
}

#[derive(Clone)]
struct Slot {
    request: Replica,
    remote: Replica,
    stage: Stage,
    waiting_for_fm: bool,
}

impl Slot {
    fn new(request: &Replica, stage: Stage) -> Self {
        Self {
            request: request.clone(),
            remote: request.clone(),
            stage,
            waiting_for_fm: false,
        }
    }

    fn remove(mut self, request: &Replica, explicit: bool) -> Self {
        self.waiting_for_fm = false;
        if matches!(self.stage, Stage::Creating | Stage::Failed(_)) {
            if explicit {
                self.request = request.clone();
            }
            self.remote = request.clone();
            self.stage = Stage::Removed;
        } else {
            // Even a higher instance in the FM message targets the RAP
            // session we actually opened, not the requested successor.
            self.remote.state = Dropped;
            self.stage = Stage::Removing;
        }
        self
    }

    fn stored(&self) -> Option<&Replica> {
        (!matches!(self.stage, Stage::Failed(_) | Stage::Removed)).then_some(&self.remote)
    }
}

pub(super) struct State {
    pub(super) history: ReplicaDeactivationInfo,
    peer: Option<NodeInstance>,
    slot: Option<Slot>,
    pending: Option<Proposal>,
}

struct Proposal {
    slot: Slot,
    write: PendingWrite,
}

impl State {
    pub(super) fn ready_idle(&self) -> Option<&Replica> {
        self.slot
            .as_ref()
            .filter(|s| s.stage == Stage::ReadyIdle && !self.writing())
            .map(|s| &s.remote)
    }

    pub(super) fn writing(&self) -> bool {
        self.pending.is_some()
    }

    pub(super) fn restart(&mut self) {
        self.slot = None;
    }

    fn propose(&mut self, local: &AddInstance, slot: Slot, limit: usize) -> Result<Disposition> {
        if storage_load::encode_build(local, Phase::Ready, &self.history, slot.stored())?.len()
            > limit
        {
            return Err(Failure::Capacity);
        }
        self.pending = Some(Proposal {
            slot,
            write: PendingWrite::default(),
        });
        Ok(Disposition::Applied)
    }
}

pub(super) fn restore(body: &AddInstance, load: StandbyLoad) -> Result<Option<Box<State>>> {
    if body.unit.target != 2
        || body.unit.minimum != 1
        || body.service.minimum != 1
        || body.service.partitions != 1
        || body.unit.consistency.kind != NativePartitionKind::Singleton
        || body.replica.previous_role != NativeReplicaRole::None
        || body.unit.current.older_than(body.unit.previous)
    {
        return Err(Failure::Unsupported("expected sole persisted 2/1 Primary"));
    }
    let history = match load {
        StandbyLoad::BuildPrimary { epoch, catchup_lsn } => {
            ReplicaDeactivationInfo { epoch, catchup_lsn }
        }
        StandbyLoad::InDrop { .. } => return Ok(None),
        _ => return Err(Failure::Admission("missing persisted Primary history")),
    };
    if !rebuild::valid_history(&history, body.unit.current) {
        return Err(Failure::Admission("invalid persisted Primary history"));
    }
    Ok(Some(Box::new(State {
        history,
        peer: None,
        slot: None,
        pending: None,
    })))
}

pub(super) fn valid_idle(local: &AddInstance, remote: &Replica) -> bool {
    remote.node.id != local.replica.node.id
        && remote.node.instance != 0
        && remote.id >= 0
        && remote.id != local.replica.id
        && remote.instance >= 0
        && remote.previous_role == NativeReplicaRole::None
        && remote.current_role == Idle
        && remote.up
        && matches!(remote.state, InBuild | Ready | Dropped)
        && remote.version == local.service.version
        && remote.service_endpoint.is_empty()
}

impl Standby {
    fn build_ready(&self) -> bool {
        matches!(self.reopen, Reopen::Open)
            && self.registration.held()
            && !self.restarting
            && !self.delete.started()
            && self.primary.complete()
            && self.membership.is_none()
            && self.body.replica.up
            && self.body.replica.current_role == Primary
            && self.body.replica.state == Ready
    }
}

impl StandbyDiscovery {
    /// Pin the destination Node incarnation before registration, never from a store row.
    pub fn bind_build_peer(&mut self, id: EntityId, peer: NodeInstance) -> Result<()> {
        let state = self
            .units
            .get_mut(&id)
            .and_then(|ft| ft.build.as_mut())
            .ok_or(Failure::Unsupported("not a persisted build Primary"))?;
        if self.activation.is_some()
            || state.peer.is_some()
            || peer.instance == 0
            || peer.id == self.local.id
            || peer.id == self.owner.source.id
        {
            return Err(Failure::Admission("invalid build peer binding"));
        }
        state.peer = Some(peer);
        Ok(())
    }

    pub fn add_replica(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &AddReplica,
    ) -> Result<Disposition> {
        self.idle_request(source, header, request, false)
    }

    pub fn remove_replica(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &RemoveReplica,
    ) -> Result<Disposition> {
        self.idle_request(source, header, request, true)
    }

    fn idle_request(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &AddInstance,
        remove: bool,
    ) -> Result<Disposition> {
        self.admit(source, header)?;
        let Some(ft) = self
            .units
            .get_mut(&request.unit.id.guid.0)
            .filter(|ft| ft.build_ready())
        else {
            return Ok(Disposition::IgnoredNotReady);
        };
        let state = ft
            .build
            .as_mut()
            .ok_or(Failure::Unsupported("not a persisted build Primary"))?;
        let remote = &request.replica;
        if request.unit.current.older_than(ft.body.unit.current) {
            return Ok(Disposition::IgnoredStale);
        }
        if state.peer.as_ref() != Some(&remote.node)
            || request.unit != ft.body.unit
            || request.service != ft.body.service
            || !valid_idle(&ft.body, remote)
            || !matches!(remote.state, InBuild | Ready)
            || (!remove && (remote.state != InBuild || !remote.replication_endpoint.is_empty()))
            || to_vec(request).map_err(|_| Failure::Capacity)?.len()
                > self.settings.max_command_bytes
        {
            return Err(Failure::Admission("invalid FM Idle request"));
        }
        if state.writing() {
            return Ok(Disposition::IgnoredPending);
        }
        let limit = self.settings.max_command_bytes;
        let new_slot = || {
            Slot::new(
                remote,
                if remove {
                    Stage::Removed
                } else {
                    Stage::Creating
                },
            )
        };
        let Some(slot) = state.slot.as_mut() else {
            return state.propose(&ft.body, new_slot(), limit);
        };
        if remote.instance < slot.request.instance {
            return Ok(Disposition::IgnoredStale);
        }
        if remote.id != slot.request.id {
            return Err(Failure::Unsupported("replacement replica ID is gated"));
        }
        if slot.stage == Stage::Removed {
            return if remove && remote.instance == slot.request.instance {
                Ok(Disposition::Applied)
            } else if remote.instance > slot.request.instance {
                state.propose(&ft.body, new_slot(), limit)
            } else {
                Ok(Disposition::IgnoredStale)
            };
        }
        if remove || remote.instance > slot.request.instance {
            if !remote.replication_endpoint.is_empty()
                && remote.replication_endpoint != slot.remote.replication_endpoint
            {
                return Err(Failure::Admission("foreign Idle removal endpoint"));
            }
            if slot.stage == Stage::Removing {
                slot.waiting_for_fm = false;
                return Ok(Disposition::Applied);
            }
            let next = slot.clone().remove(remote, remove);
            return state.propose(&ft.body, next, limit);
        }
        if slot.stage == Stage::Removing {
            return Ok(Disposition::IgnoredStale);
        }
        if *remote != slot.request {
            return Err(Failure::Admission("changed Idle request"));
        }
        slot.waiting_for_fm = false;
        Ok(Disposition::Applied)
    }

    /// Current retryable work. A Ready Idle is not an active Secondary.
    pub fn build_action(&self, id: EntityId) -> Option<StandbyBuildAction> {
        use StandbyBuildAction as Work;
        let ft = self.units.get(&id)?;
        let state = ft.build.as_ref()?;
        if !ft.build_ready() || state.writing() {
            return None;
        }
        let slot = state.slot.as_ref()?;
        if slot.waiting_for_fm {
            return None;
        }
        let local = &ft.body;
        let remote = || Box::new(slot.remote.clone());
        let reply = |error| {
            Box::new(AddInstanceReply {
                unit: local.unit.clone(),
                replica: slot.remote.clone(),
                error,
            })
        };
        Some(match slot.stage {
            Stage::Creating => Work::CreateReplica(Box::new(CreateReplica::new(
                AddInstance {
                    unit: local.unit.clone(),
                    service: local.service.clone(),
                    replica: slot.request.clone(),
                },
                state.history.clone(),
            ))),
            Stage::Building => Work::BuildIdle(Box::new(local.clone()), remote()),
            Stage::Refresh => Work::RefreshConfiguration(
                Box::new(Configuration {
                    unit: local.unit.clone(),
                    service: local.service.clone(),
                    replicas: ObjectArray(vec![local.replica.clone()]),
                }),
                remote(),
            ),
            Stage::ReadyIdle => Work::AddReplicaReply(reply(0)),
            Stage::Failed(error) => Work::AddReplicaReply(reply(error)),
            Stage::Removing => Work::RemoveIdle(Box::new(local.clone()), remote()),
            Stage::Removed => Work::RemoveReplicaReply(reply(0)),
        })
    }

    pub fn create_replica_reply(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        reply: &CreateReplicaReply,
    ) -> Result<Disposition> {
        let Some(ft) = self
            .units
            .get_mut(&reply.unit.id.guid.0)
            .filter(|ft| ft.build_ready())
        else {
            return Ok(Disposition::IgnoredStale);
        };
        let state = ft
            .build
            .as_mut()
            .ok_or(Failure::Unsupported("not a persisted build Primary"))?;
        if header.for_fm_replica
            || header.number != self.owner.generation
            || state.peer.as_ref() != Some(source)
        {
            return Err(Failure::Admission("foreign build peer or generation"));
        }
        let Some(slot) = state.slot.as_ref().filter(|_| !state.writing()) else {
            return Ok(Disposition::IgnoredStale);
        };
        let r = &reply.replica;
        if reply.unit != ft.body.unit
            || r.node != *source
            || r.id != slot.request.id
            || r.instance != slot.request.instance
        {
            return Ok(Disposition::IgnoredStale);
        }
        if slot.stage != Stage::Creating {
            let mut opened = slot.remote.clone();
            opened.state = InBuild;
            return Ok(
                if matches!(slot.stage, Stage::Building | Stage::ReadyIdle)
                    && reply.error == 0
                    && *r == opened
                {
                    Disposition::Applied
                } else {
                    Disposition::IgnoredStale
                },
            );
        }
        if !valid_idle(&ft.body, r)
            || r.state != InBuild
            || (reply.error == 0 && r.replication_endpoint.is_empty())
            || to_vec(reply).map_err(|_| Failure::Capacity)?.len() > self.settings.max_command_bytes
        {
            return Err(Failure::Admission("invalid Idle creation result"));
        }
        let mut next = slot.clone();
        next.remote = r.clone();
        next.stage = if reply.error == 0 {
            Stage::Building
        } else {
            Stage::Failed(reply.error)
        };
        state.propose(&ft.body, next, self.settings.max_command_bytes)
    }

    pub fn build_idle_reply(&mut self, reply: &BuildCompletion) -> Result<Disposition> {
        self.idle_completion(reply, Stage::Building)
    }

    pub fn remove_idle_reply(&mut self, reply: &RemovalCompletion) -> Result<Disposition> {
        self.idle_completion(reply, Stage::Removing)
    }

    fn idle_completion(&mut self, reply: &BuildCompletion, stage: Stage) -> Result<Disposition> {
        let Some(ft) = self
            .units
            .get_mut(&reply.unit.id.guid.0)
            .filter(|ft| ft.build_ready())
        else {
            return Ok(Disposition::IgnoredStale);
        };
        let Some(state) = ft.build.as_mut().filter(|b| !b.writing()) else {
            return Ok(Disposition::IgnoredStale);
        };
        let Some(slot) = state
            .slot
            .as_mut()
            .filter(|s| s.stage == stage && !s.waiting_for_fm)
        else {
            return Ok(Disposition::IgnoredStale);
        };
        let mut remote = reply.remote.clone();
        if stage == Stage::Removing && matches!(remote.state, Ready | InBuild) {
            remote.state = Dropped;
        }
        if !peer::matches_local(&ft.body, reply) || remote != slot.remote {
            return Ok(Disposition::IgnoredStale);
        }
        if reply.error != 0 {
            if stage == Stage::Building && reply.error == ALREADY_EXISTS {
                slot.stage = Stage::Refresh;
            }
            slot.waiting_for_fm = true;
            return Ok(Disposition::Applied);
        }
        let mut next = slot.clone();
        if stage == Stage::Removing {
            next.remote = reply.remote.clone();
            next.stage = Stage::Removed;
        } else {
            next.remote.state = Ready;
            next.stage = Stage::ReadyIdle;
        }
        state.propose(&ft.body, next, self.settings.max_command_bytes)
    }

    /// The caller retains the original Idle alongside the no-flags RAP request.
    pub fn build_refresh_reply(
        &mut self,
        remote: &Replica,
        reply: &ConfigurationCompletion,
    ) -> Result<Disposition> {
        let Some(ft) = self
            .units
            .get_mut(&reply.unit.id.guid.0)
            .filter(|ft| ft.build_ready())
        else {
            return Ok(Disposition::IgnoredStale);
        };
        let Some(slot) = ft
            .build
            .as_mut()
            .filter(|b| !b.writing())
            .and_then(|b| b.slot.as_mut())
        else {
            return Ok(Disposition::IgnoredStale);
        };
        if slot.stage != Stage::Refresh
            || slot.waiting_for_fm
            || *remote != slot.remote
            || reply.unit != ft.body.unit
            || !reply.flags.is_empty()
            || reply.local != ft.body.replica
            || reply.replicas.0.as_slice() != std::slice::from_ref(&ft.body.replica)
        {
            return Ok(Disposition::IgnoredStale);
        }
        if reply.error == 0 {
            slot.stage = Stage::Building;
        }
        slot.waiting_for_fm = true;
        Ok(Disposition::Applied)
    }

    pub fn build_updates(&self) -> impl Iterator<Item = EntityId> + '_ {
        self.units.iter().filter_map(|(&id, ft)| {
            ft.build
                .as_ref()?
                .pending
                .as_ref()?
                .write
                .unsubmitted()
                .then_some(id)
        })
    }

    pub fn submit_stored_build(&mut self, id: EntityId) -> Result<store::Operation> {
        let ft = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown build FT"))?;
        let state = ft
            .build
            .as_mut()
            .ok_or(Failure::Unsupported("not a persisted build Primary"))?;
        let update = state
            .pending
            .as_mut()
            .ok_or(Failure::Admission("no pending build"))?;
        let value = storage_load::encode_build(
            &ft.body,
            Phase::Ready,
            &state.history,
            update.slot.stored(),
        )?;
        update.write.submit(
            &*self.store,
            Record {
                key: ft.key.clone(),
                value,
            },
        )
    }

    pub fn poll_build(&mut self, id: EntityId) -> Result<Disposition> {
        let ft = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown build FT"))?;
        let Some(state) = ft.build.as_mut() else {
            return Ok(Disposition::IgnoredStale);
        };
        let Some(update) = state.pending.as_mut() else {
            return Ok(Disposition::IgnoredStale);
        };
        match update.write.poll()? {
            Disposition::Applied => {}
            other => return Ok(other),
        }
        state.slot = state.pending.take().map(|p| p.slot);
        Ok(Disposition::Applied)
    }
}
