//! Persisted singleton P/P promotion: Test.StateMachine.Reconfiguration.cpp:131-145
//! and FailoverUnit::UpdateLocalStateOnPhase2Catchup.
use super::*;
use fubst::serde::ObjectArray;

/// Model work only. GetStatus is ReplicatorGetStatus on an open StandBy,
/// not ReplicatorUpdateEpochAndGetStatus on an available replica.
#[derive(Debug, Clone, PartialEq)]
pub enum StandbyPrimaryAction {
    GetStatus(Box<AddInstance>),
    UpdateConfiguration(Box<Configuration>, NativeProxyFlags),
    Reply(Box<ConfigurationReply>),
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
enum Stage {
    #[default]
    StandBy,
    Status,
    Catchup,
    End,
    Complete,
}

struct Proposal {
    stage: Stage,
    body: AddInstance,
    operation: Option<store::Operation>,
    fenced: bool,
}

#[derive(Default)]
pub(super) struct State {
    stage: Stage,
    intent: Option<Box<DoReconfiguration>>,
    pending: Option<Box<Proposal>>,
}

impl State {
    pub(super) fn busy(&self) -> bool {
        self.writing() || !matches!(self.stage, Stage::StandBy | Stage::Complete)
    }

    pub(super) fn writing(&self) -> bool {
        self.pending.is_some()
    }

    fn propose(&mut self, stage: Stage, body: AddInstance) {
        self.pending = Some(Box::new(Proposal {
            stage,
            body,
            operation: None,
            fenced: false,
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
        if ft.primary.writing() {
            return Ok(Disposition::IgnoredPending);
        }
        if ft.primary.intent.as_deref() == Some(request) {
            return Ok(Disposition::Applied);
        }
        let [member] = config.replicas.0.as_slice() else {
            return Err(Failure::Unsupported("expected singleton Primary"));
        };
        let local = &ft.body.replica;
        if config.unit.current.older_than(ft.body.unit.current)
            || member.node != local.node
            || member.id != local.id
            || member.instance != local.instance
        {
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
            || request.phase0_duration != i64::MAX
            || config.unit != expected
            || config.unit.target != 1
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
        if to_vec(request).map_err(|_| Failure::Capacity)?.len() > self.settings.max_command_bytes {
            return Err(Failure::Capacity);
        }
        let mut body = ft.body.clone();
        body.unit = expected;
        body.replica.previous_role = NativeReplicaRole::Primary;
        ft.primary.intent = Some(Box::new(request.clone()));
        ft.primary.propose(Stage::Status, body);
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
        let replicas = || ObjectArray(vec![body.replica.clone()]);
        Some(match ft.primary.stage {
            Stage::StandBy => return None,
            Stage::Status => StandbyPrimaryAction::GetStatus(Box::new(body.clone())),
            Stage::Catchup | Stage::End => StandbyPrimaryAction::UpdateConfiguration(
                Box::new(Configuration {
                    unit: body.unit.clone(),
                    service: body.service.clone(),
                    replicas: replicas(),
                }),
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
            || r.previous_role != NativeReplicaRole::Primary
        {
            return Ok(Disposition::IgnoredStale);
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
        ft.primary.propose(stage, body);
        Ok(Disposition::Applied)
    }

    pub fn primary_updates(&self) -> impl Iterator<Item = EntityId> + '_ {
        self.units.iter().filter_map(|(&id, ft)| {
            ft.primary
                .pending
                .as_ref()
                .filter(|p| !p.fenced && p.operation.is_none())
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
        if update.fenced {
            return Err(Failure::Unknown);
        }
        if update.operation.is_some() {
            return Err(Failure::Capacity);
        }
        let record = Record {
            key: ft.key.clone(),
            value: storage_load::encode(&update.body, Phase::Ready, None, false)?,
        };
        match self.store.submit(Request::Update(record)) {
            Ok(op) => {
                update.operation = Some(op.clone());
                Ok(op)
            }
            Err(error) if error.kind == store::ErrorKind::Unknown => {
                update.fenced = true;
                Err(Failure::Unknown)
            }
            Err(error) => Err(Failure::Store(error)),
        }
    }

    pub fn poll_primary(&mut self, id: EntityId) -> Result<Disposition> {
        let ft = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown Primary FT"))?;
        let Some(update) = ft.primary.pending.as_mut() else {
            return Ok(Disposition::IgnoredStale);
        };
        if update.fenced {
            return Err(Failure::Unknown);
        }
        let Some(operation) = &update.operation else {
            return Ok(Disposition::IgnoredStale);
        };
        match operation.status() {
            store::Status::Pending => return Ok(Disposition::IgnoredPending),
            store::Status::Complete(Ok(output)) if *output == Output::Written => {}
            store::Status::Complete(Err(error)) if error.kind != store::ErrorKind::Unknown => {
                update.operation = None;
                return Err(Failure::Store(error));
            }
            _ => return Err(Failure::Unknown),
        }
        let update = ft.primary.pending.take().unwrap();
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
