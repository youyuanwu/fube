//! Persisted promotion, Ready Idle admission and paired StandBy recovery.
use super::*;
use fubst::serde::ObjectArray;

#[path = "standby_recovery.rs"]
mod recovery;

/// Model work only. GetStatus is ReplicatorGetStatus on an open StandBy,
/// not ReplicatorUpdateEpochAndGetStatus on an available replica.
#[derive(Debug, Clone, PartialEq)]
pub enum StandbyPrimaryAction {
    GetStatus(Box<AddInstance>),
    GetLsn(NodeInstance, Box<GetLsn>),
    ChangeConfiguration(Box<Configuration>),
    CreateReplica(Box<CreateReplica>),
    BuildIdle(Box<AddInstance>, Box<Replica>),
    Deactivate(NodeInstance, Box<Deactivate>),
    UpdateConfiguration(Box<Configuration>, NativeProxyFlags),
    Activate(NodeInstance, Box<Activate>),
    Reply(Box<ConfigurationReply>),
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
enum Stage {
    #[default]
    StandBy,
    Status,
    GetLsn {
        first: i64,
        last: i64,
    },
    Redirect {
        first: i64,
        last: i64,
    },
    Catchup,
    Create,
    Build,
    Deactivate,
    Activate,
    End,
    Complete,
}

struct Proposal {
    stage: Stage,
    body: AddInstance,
    membership: Option<Box<Membership>>,
    write: PendingWrite,
}

impl Proposal {
    fn history(&self) -> Option<ReplicaDeactivationInfo> {
        (self.stage == Stage::End && self.membership.is_none()).then_some(ReplicaDeactivationInfo {
            epoch: self.body.unit.current,
            catchup_lsn: self.body.replica.last_lsn,
        })
    }
}

#[derive(Default)]
pub(super) struct State {
    stage: Stage,
    peer: Option<Box<Replica>>,
    older_peer_history: Option<ReplicaDeactivationInfo>,
    intent: Option<Box<DoReconfiguration>>,
    pending: Option<Box<Proposal>>,
}

impl State {
    pub(super) fn redirect_peer(&self) -> Option<&Replica> {
        if matches!(self.stage, Stage::Redirect { .. }) && !self.writing() {
            self.peer.as_deref()
        } else {
            None
        }
    }

    pub(super) fn complete(&self) -> bool {
        self.stage == Stage::Complete && !self.writing()
    }

    pub(super) fn busy(&self) -> bool {
        self.writing() || !matches!(self.stage, Stage::StandBy | Stage::Complete)
    }

    pub(super) fn writing(&self) -> bool {
        self.pending.is_some()
    }

    fn propose(&mut self, stage: Stage, body: AddInstance, membership: Option<Box<Membership>>) {
        self.pending = Some(Box::new(Proposal {
            stage,
            body,
            membership,
            write: PendingWrite::default(),
        }));
    }
}

impl StandbyDiscovery {
    /// Accept an ordinary FM request for the current reopened lifetime.
    /// Submit and poll the proposed row before dispatching any primary action.
    pub fn reconfigure_primary(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &DoReconfiguration,
    ) -> Result<Disposition> {
        self.admit(source, header)?;
        if !self.activation().is_some_and(|a| a.activated) {
            return Ok(Disposition::IgnoredNotReady);
        }
        let config = &request.configuration;
        let id = config.unit.id.guid.0;
        let Some(ft) = self.units.get_mut(&id) else {
            return Ok(Disposition::IgnoredStale);
        };
        if ft.delete.started()
            || ft.restarting
            || !matches!(ft.reopen, Reopen::Open)
            || !ft.registration.held()
        {
            return Ok(Disposition::IgnoredNotReady);
        }
        if ft.primary.writing()
            || ft.build.as_ref().is_some_and(|build| build.writing())
            || ft.rebuild.as_ref().is_some_and(|state| state.writing())
        {
            return Ok(Disposition::IgnoredPending);
        }
        if ft.primary.intent.as_deref() == Some(request) {
            return Ok(Disposition::Applied);
        }
        if config.unit.current.older_than(ft.body.unit.current) {
            return Ok(Disposition::IgnoredStale);
        }
        if to_vec(request).map_err(|_| Failure::Capacity)?.len() > self.settings.max_command_bytes {
            return Err(Failure::Capacity);
        }
        if config.replicas.0.len() == 2 {
            if ft.membership.is_some() {
                return recovery::start(ft, request, self.settings.max_command_bytes);
            }
            let (body, membership) =
                membership::admission(ft, request, self.settings.max_command_bytes)?;
            ft.primary.intent = Some(Box::new(request.clone()));
            ft.primary
                .propose(Stage::Catchup, body, Some(Box::new(membership)));
            return Ok(Disposition::Applied);
        }
        let [member] = config.replicas.0.as_slice() else {
            return Err(Failure::Unsupported("expected singleton Primary"));
        };
        let local = &ft.body.replica;
        if member.node != local.node || member.id != local.id || member.instance != local.instance {
            return Ok(Disposition::IgnoredStale);
        }
        let mut expected = ft.body.unit.clone();
        expected.previous = expected.current;
        expected.current.configuration = expected
            .current
            .configuration
            .checked_add(0x1_0000_0001)
            .ok_or(Failure::Capacity)?;
        if ft.primary.stage != Stage::StandBy
            || ft.membership.is_some()
            || request.phase0_duration != i64::MAX
            || config.unit != expected
            || (config.unit.target != 1 && ft.build.is_none())
            || config.unit.minimum != 1
            || config.unit.consistency.kind != NativePartitionKind::Singleton
            || config.service.partitions != 1
            || config.service != ft.body.service
            || member.version != local.version
            || !member.up
            || member.previous_role != NativeReplicaRole::Primary
            || member.current_role != NativeReplicaRole::Primary
            || member.state != NativeReplicaState::InBuild
        {
            return Err(Failure::Unsupported(
                "not a persisted StandBy Primary promotion",
            ));
        }
        let mut body = ft.body.clone();
        body.unit = expected;
        body.replica.previous_role = NativeReplicaRole::Primary;
        ft.primary.intent = Some(Box::new(request.clone()));
        ft.primary.propose(Stage::Status, body, None);
        Ok(Disposition::Applied)
    }

    /// The committed action is retryable until a matching completion proposes
    /// its successor. The final FM reply is replayable without another write.
    pub fn primary_action(&self, id: EntityId) -> Option<StandbyPrimaryAction> {
        let ft = self.units.get(&id)?;
        if ft.primary.writing() || ft.delete.started() || ft.restarting {
            return None;
        }
        let body = &ft.body;
        let replicas = || {
            let mut members = vec![body.replica.clone()];
            if let Some(membership) = &ft.membership {
                members.push(membership.remote.clone());
            }
            ObjectArray(members)
        };
        let configuration = || Configuration {
            unit: body.unit.clone(),
            service: body.service.clone(),
            replicas: replicas(),
        };
        Some(match ft.primary.stage {
            Stage::StandBy => return None,
            Stage::Status => StandbyPrimaryAction::GetStatus(Box::new(body.clone())),
            Stage::GetLsn { .. }
            | Stage::Redirect { .. }
            | Stage::Create
            | Stage::Build
            | Stage::Deactivate => recovery::action(
                ft.primary.stage,
                body,
                ft.membership.as_ref()?,
                configuration,
            ),
            Stage::Activate => {
                let membership = ft.membership.as_ref()?;
                StandbyPrimaryAction::Activate(
                    membership.remote.node.clone(),
                    Box::new(Activate {
                        configuration: configuration(),
                        deactivation: membership.history.clone(),
                    }),
                )
            }
            Stage::Catchup | Stage::End => StandbyPrimaryAction::UpdateConfiguration(
                Box::new(configuration()),
                if ft.primary.stage == Stage::Catchup {
                    NativeProxyFlags::CATCH_UP
                } else {
                    NativeProxyFlags::END_RECONFIGURATION
                },
            ),
            Stage::Complete => StandbyPrimaryAction::Reply(Box::new(ConfigurationReply {
                unit: body.unit.clone(),
                replicas: replicas(),
                error: 0,
            })),
        })
    }

    pub fn primary_completion(&mut self, reply: &ConfigurationCompletion) -> Result<Disposition> {
        let Some(ft) = self.units.get_mut(&reply.unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        let local = &ft.body.replica;
        let r = &reply.local;
        if ft.delete.started()
            || ft.restarting
            || ft.primary.writing()
            || reply.unit != ft.body.unit
            || r.node != local.node
            || r.id != local.id
            || r.instance != local.instance
            || !r.up
            || r.version != local.version
            || r.current_role != NativeReplicaRole::Primary
            || r.previous_role != local.previous_role
        {
            return Ok(Disposition::IgnoredStale);
        }
        if let Some(member) = &ft.membership {
            if ft.primary.peer.is_some()
                && matches!(ft.primary.stage, Stage::Status | Stage::Catchup)
            {
                return recovery::completion(ft, reply, self.settings.max_command_bytes);
            }
            let stage = match ft.primary.stage {
                Stage::Catchup if reply.flags == NativeProxyFlags::CATCH_UP => Stage::Activate,
                Stage::End if reply.flags == NativeProxyFlags::END_RECONFIGURATION => {
                    Stage::Complete
                }
                _ => return Ok(Disposition::IgnoredStale),
            };
            if !matches!(reply.replicas.0.as_slice(), [p, s] if p == local && *s == member.remote) {
                return Ok(Disposition::IgnoredStale);
            }
            if reply.error != 0 {
                return Ok(Disposition::Applied);
            }
            // No Primary change: RAP progress is not a new deactivation LSN.
            if r.state != NativeReplicaState::Ready
                || r.service_endpoint != local.service_endpoint
                || r.replication_endpoint != local.replication_endpoint
                || (ft.primary.peer.is_some() && r.last_lsn != local.last_lsn)
            {
                return Err(Failure::Admission(
                    "membership update changed Primary progress, endpoint or state",
                ));
            }
            let mut body = ft.body.clone();
            let mut next = member.clone();
            if stage == Stage::Activate {
                next.intermediate = body.unit.current;
            } else {
                body.unit.previous = Epoch::default();
                body.replica.previous_role = NativeReplicaRole::None;
                next.remote.previous_role = NativeReplicaRole::None;
                next.intermediate = Epoch::default();
            }
            ft.primary.propose(stage, body, Some(next));
            return Ok(Disposition::Applied);
        }
        let exact = reply.replicas.0.as_slice() == std::slice::from_ref(local);
        let stage = match ft.primary.stage {
            Stage::Status if reply.flags.is_empty() && reply.replicas.0.is_empty() => {
                Stage::Catchup
            }
            Stage::Catchup if exact && reply.flags == NativeProxyFlags::CATCH_UP => Stage::End,
            Stage::End if exact && reply.flags == NativeProxyFlags::END_RECONFIGURATION => {
                Stage::Complete
            }
            _ => return Ok(Disposition::IgnoredStale),
        };
        if reply.error != 0 {
            return Ok(Disposition::Applied);
        }
        if r.first_lsn < 0
            || r.last_lsn < 0
            || (r.state != local.state && r.state != NativeReplicaState::Ready)
            || (stage != Stage::Catchup
                && (r.last_lsn != local.last_lsn
                    || r.service_endpoint.is_empty()
                    || r.replication_endpoint.is_empty()))
            || (stage == Stage::Complete
                && (r.service_endpoint != local.service_endpoint
                    || r.replication_endpoint != local.replication_endpoint))
        {
            return Err(Failure::Admission(
                "invalid persisted Primary progress or endpoint",
            ));
        }
        let mut body = ft.body.clone();
        if stage == Stage::Catchup {
            body.replica.state = NativeReplicaState::InBuild;
            body.replica.first_lsn = r.first_lsn;
            body.replica.last_lsn = r.last_lsn;
        } else {
            body.replica = r.clone();
            body.replica.state = NativeReplicaState::Ready;
            if stage == Stage::Complete {
                body.replica.previous_role = NativeReplicaRole::None;
                body.unit.previous = Epoch::default();
            }
        }
        if to_vec(&body).map_err(|_| Failure::Capacity)?.len() > self.settings.max_command_bytes {
            return Err(Failure::Capacity);
        }
        ft.primary.propose(stage, body, None);
        Ok(Disposition::Applied)
    }

    pub fn primary_activate_reply(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        reply: &ActivateReply,
    ) -> Result<Disposition> {
        if header.for_fm_replica || header.number != self.owner.generation {
            return Err(Failure::Admission("foreign activation generation"));
        }
        let Some(ft) = self.units.get_mut(&reply.unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        let Some(member) = &ft.membership else {
            return Ok(Disposition::IgnoredStale);
        };
        if ft.primary.stage != Stage::Activate
            || ft.primary.writing()
            || ft.restarting
            || ft.delete.started()
            || !ft.registration.held()
            || *source != member.remote.node
        {
            return Ok(Disposition::IgnoredStale);
        }
        let mut unit = ft.body.unit.clone();
        unit.previous = Epoch::default();
        let mut remote = member.remote.clone();
        remote.previous_role = NativeReplicaRole::None;
        if reply.error != 0 || reply.unit != unit || reply.replica != remote {
            return Ok(Disposition::IgnoredStale);
        }
        ft.primary
            .propose(Stage::End, ft.body.clone(), Some(member.clone()));
        Ok(Disposition::Applied)
    }

    pub fn primary_updates(&self) -> impl Iterator<Item = EntityId> + '_ {
        self.units.iter().filter_map(|(&id, ft)| {
            ft.primary
                .pending
                .as_ref()
                .filter(|p| p.write.unsubmitted())
                .map(|_| id)
        })
    }

    pub fn submit_stored_primary(&mut self, id: EntityId) -> Result<store::Operation> {
        let ft = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown Primary FT"))?;
        let update = ft
            .primary
            .pending
            .as_mut()
            .ok_or(Failure::Admission("no pending Primary update"))?;
        let record = Record {
            key: ft.key.clone(),
            value: if let Some(member) = &update.membership {
                storage_load::encode_membership(&update.body, Phase::Ready, member)?
            } else if let Some(build) = &ft.build {
                storage_load::encode_build(
                    &update.body,
                    Phase::Ready,
                    update.history().as_ref().unwrap_or(&build.history),
                    None,
                )?
            } else {
                storage_load::encode(&update.body, Phase::Ready, None, false)?
            },
        };
        update.write.submit(&*self.store, record)
    }

    pub fn poll_primary(&mut self, id: EntityId) -> Result<Disposition> {
        let ft = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown Primary FT"))?;
        let Some(update) = ft.primary.pending.as_mut() else {
            return Ok(Disposition::IgnoredStale);
        };
        match update.write.poll()? {
            Disposition::Applied => {}
            other => return Ok(other),
        }
        let update = ft.primary.pending.take().unwrap();
        if let (Some(build), Some(history)) = (&mut ft.build, update.history()) {
            build.history = history;
        }
        if update.membership.is_some() {
            ft.build = None;
        }
        ft.membership = update.membership;
        ft.body = update.body;
        ft.primary.stage = update.stage;
        if update.stage == Stage::Status {
            let upload = self.upload.as_mut().expect("registered node");
            upload.pending.remove(&id);
            upload.sent.remove(&id);
        }
        Ok(Disposition::Applied)
    }
}
