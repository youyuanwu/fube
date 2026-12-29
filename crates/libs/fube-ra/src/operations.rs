//! Client and Hosting endpoints. Client requests are not RAP fault reports.
use super::*;
use std::sync::OnceLock;

impl Executor {
    pub fn service_busy(&self, source: &NodeInstance, header: &GenerationHeader) -> Result<()> {
        let view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        // MessageHandler has no handler work and sends no reply.
        self.shared
            .admit_reporting(source, header, &view)
            .map(|_| ())
    }

    pub fn hosting_partition_status(
        &self,
        id: EntityId,
        sequence: u64,
        enabled: bool,
    ) -> Result<Disposition> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if !self.shared.fm_ready(&view) {
            return Ok(Disposition::IgnoredNotReady);
        }
        let status = view.statuses.as_mut().expect("status owner");
        status.configure_history(&self.shared.config);
        status.partition_status(
            id,
            sequence,
            enabled,
            self.shared.notification_clock.now_ticks(),
        )
    }

    /// Capture again on retry. A write does not clear the disabled set.
    pub fn capture_partition_notification(&self) -> Result<Option<PartitionNotification>> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if !self.shared.fm_ready(&view) {
            return Ok(None);
        }
        view.statuses
            .as_mut()
            .expect("status owner")
            .capture_partitions()
    }

    pub fn partition_notification_reply(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
        body: ServiceTypeUpdateReply,
    ) -> Result<Disposition> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if self.shared.admit_fm(source, header, &view.generations)? == FmAdmission::Stale {
            return Ok(Disposition::IgnoredStale);
        }
        if !self.shared.fm_ready(&view) {
            return Ok(Disposition::IgnoredNotReady);
        }
        Ok(
            if view
                .statuses
                .as_mut()
                .expect("status owner")
                .acknowledge_partitions(body.sequence)
            {
                Disposition::Applied
            } else {
                Disposition::IgnoredStale
            },
        )
    }
}

const NOT_FOUND: i64 = 0x80071be8u32 as i32 as i64;
const INVALID_OPERATION: i64 = 0x80071c3au32 as i32 as i64;
const INVALID_STATE: i64 = 0x80071c3bu32 as i32 as i64;
const FORCE_UNSUPPORTED: i64 = 0x80071c41u32 as i32 as i64;

fn fault_reply(error: i64) -> ClientReportFaultReply {
    let message = match error {
        NOT_FOUND => "Replica does not exist",
        INVALID_OPERATION => "Transient fault requires a persisted replica",
        INVALID_STATE => "Replica is not open or is closing",
        FORCE_UNSUPPORTED => "Force is not supported for this operation",
        _ => "",
    };
    ClientReportFaultReply {
        error,
        message: message.into(),
    }
}

pub struct ClientFaultTicket {
    ticket: Ticket,
    reply: Arc<OnceLock<ClientReportFaultReply>>,
}

impl ClientFaultTicket {
    pub async fn resolve(&self, budget: Duration) -> Result<ClientReportFaultReply> {
        self.ticket.resolve(budget).await?;
        Ok(self.reply.get().expect("completed client fault").clone())
    }
}

impl Executor {
    pub fn client_report_fault(
        &self,
        request: ClientReportFaultRequest,
    ) -> Result<ClientFaultTicket> {
        let mut view = lock(&self.shared.view);
        if !view.accepting || !self.shared.node_open {
            return Err(Failure::Closed);
        }
        let id = request.partition.0;
        let reply = Arc::new(OnceLock::new());
        let error = if request.force && request.fault == NativeFaultType::Transient {
            Some(FORCE_UNSUPPORTED)
        } else if !view.entities.contains_key(&id) {
            Some(NOT_FOUND)
        } else {
            None
        };
        let ticket = if let Some(error) = error {
            reply.set(fault_reply(error)).unwrap();
            completed(&mut view, Disposition::IgnoredStale)?
        } else {
            self.enqueue_locked(
                id,
                Kind::ClientFault(reply.clone()),
                to_vec(&request),
                &mut view,
            )?
        };
        Ok(ClientFaultTicket { ticket, reply })
    }
}

pub(super) fn client_fault(
    work: &Submission,
    current: Option<&EntityState>,
    reply: &OnceLock<ClientReportFaultReply>,
) -> Result<Transition> {
    let request: ClientReportFaultRequest =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid client fault"))?;
    let mut transition = Transition::ignored(Disposition::IgnoredStale);
    let error = match current {
        None => NOT_FOUND,
        Some(s)
            if request.force
                && s.body.service.application.is_empty()
                && work.entity != FM_SERVICE_ID =>
        {
            FORCE_UNSUPPORTED
        }
        Some(s) if !s.body.service.persisted && request.fault == NativeFaultType::Transient => {
            INVALID_OPERATION
        }
        Some(s) if request.replica != s.body.replica.id => NOT_FOUND,
        Some(s) if !request.force && (s.phase != Phase::Ready || s.runtime.is_none()) => {
            INVALID_STATE
        }
        Some(s) => {
            let mode = if request.force {
                CloseMode::Obliterate
            } else if request.fault == NativeFaultType::Permanent {
                CloseMode::Abort
            } else {
                return Err(Failure::Unsupported(
                    "unsupported client fault type or persisted restart",
                ));
            };
            transition = lifecycle::close_transition(s, mode, work.id);
            0
        }
    };
    reply
        .set(fault_reply(error))
        .expect("one client fault result");
    Ok(transition)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaStatus {
    Dropped,
    Down,
    InBuild,
    Ready,
    StandBy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeployedReplica {
    pub unit: EntityId,
    pub replica: i64,
    pub stateful: bool,
    pub service: String,
    pub service_type: String,
    pub manifest: String,
    pub code_package: String,
    pub location: String,
    pub status: ReplicaStatus,
    pub roles: Option<(NativeReplicaRole, NativeReplicaRole)>,
    pub reconfiguration: Option<ConfigurationStage>,
    pub swap: Option<SwapStage>,
    pub failover: bool,
}

fn deployed(state: &EntityState) -> DeployedReplica {
    let service = &state.body.service;
    let replica = &state.body.replica;
    let status = if state.phase == Phase::Closed || replica.state == NativeReplicaState::Dropped {
        ReplicaStatus::Dropped
    } else if !replica.up {
        ReplicaStatus::Down
    } else if replica.state == NativeReplicaState::Ready {
        ReplicaStatus::Ready
    } else if replica.state == NativeReplicaState::StandBy {
        ReplicaStatus::StandBy
    } else {
        ReplicaStatus::InBuild
    };
    DeployedReplica {
        unit: state.body.unit.id.guid.0,
        replica: replica.id,
        stateful: service.stateful,
        service: service.name.clone(),
        service_type: service.service_type.name.clone(),
        manifest: service.service_type.package.name.clone(),
        code_package: state
            .runtime
            .as_ref()
            .map(|r| r.code_package.clone())
            .unwrap_or_default(),
        location: if state.phase == Phase::Closed {
            String::new()
        } else {
            replica.service_endpoint.clone()
        },
        status,
        roles: (service.stateful && state.phase != Phase::Closed)
            .then_some((replica.previous_role, replica.current_role)),
        reconfiguration: state
            .reconfiguration
            .as_ref()
            .map(|c| c.stage)
            .filter(|s| *s != ConfigurationStage::Complete),
        swap: state
            .swap
            .as_ref()
            .map(|s| s.stage)
            .filter(|s| *s != SwapStage::Complete),
        failover: state.swap.as_ref().is_some_and(|s| s.failover),
    }
}

/// The RAP adapter owns the host invocation. Join only the exact captured runtime.
pub struct ReplicaDetailQuery {
    registration: RuntimeRegistration,
    body: Arc<AddInstance>,
    lifetime: ConsumerLifetime,
    projected: DeployedReplica,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaQueryError {
    InvalidArgument,
    ObjectClosed,
    ReplicaDoesNotExist,
}

impl ReplicaDetailQuery {
    pub fn registration(&self) -> &RuntimeRegistration {
        &self.registration
    }
    pub fn body(&self) -> &AddInstance {
        &self.body
    }
    pub fn complete<T>(self, executor: &Executor, detail: T) -> Result<(DeployedReplica, T)> {
        let view = lock(&executor.shared.view);
        if !view.accepting || !self.lifetime.belongs_to(executor) {
            return Err(Failure::Closed);
        }
        let state = view
            .entities
            .get(&self.projected.unit)
            .filter(|e| !e.fenced)
            .and_then(|e| e.committed.as_deref())
            .ok_or(Failure::Unknown)?;
        if state.runtime.as_ref() != Some(&self.registration) || *state.body != *self.body {
            return Err(Failure::Admission("stale replica detail result"));
        }
        Ok((self.projected, detail))
    }
}

impl Executor {
    pub fn deployed_replicas(
        &self,
        application: &str,
        manifest: Option<&str>,
        partition: Option<EntityId>,
    ) -> Result<Vec<DeployedReplica>> {
        if application.is_empty() || partition == Some([0; 16]) {
            return Err(Failure::Admission("invalid replica list parameters"));
        }
        let view = lock(&self.shared.view);
        if !view.accepting || !self.shared.node_open {
            return Err(Failure::Closed);
        }
        Ok(view
            .entities
            .iter()
            .filter_map(|(id, entry)| {
                let state = entry.committed.as_ref()?;
                let service = &state.body.service;
                let internal = service.name.starts_with("fabric:/System/") || *id == FM_SERVICE_ID;
                let matches_app = match application {
                    "fabric:/" => !internal,
                    "fabric:/System" => internal || service.application == application,
                    name => service.application == name,
                };
                (!entry.fenced
                    && !state.local_deleted
                    && matches_app
                    && partition.is_none_or(|p| p == *id)
                    && manifest
                        .is_none_or(|m| m.is_empty() || m == service.service_type.package.name))
                .then(|| deployed(state))
            })
            .collect())
    }

    pub fn replica_detail(
        &self,
        partition: EntityId,
        replica: i64,
        manifest: Option<&str>,
    ) -> std::result::Result<ReplicaDetailQuery, ReplicaQueryError> {
        let view = lock(&self.shared.view);
        if !view.accepting || !self.shared.node_open {
            return Err(ReplicaQueryError::ObjectClosed);
        }
        let state = view
            .entities
            .get(&partition)
            .filter(|e| !e.fenced && partition != [0; 16])
            .and_then(|e| e.committed.as_deref())
            .ok_or(ReplicaQueryError::InvalidArgument)?;
        let registration = state
            .runtime
            .clone()
            .ok_or(ReplicaQueryError::ObjectClosed)?;
        if replica > 0 && state.body.replica.id != replica {
            return Err(ReplicaQueryError::ReplicaDoesNotExist);
        }
        if manifest
            .is_some_and(|m| !m.is_empty() && m != state.body.service.service_type.package.name)
        {
            return Err(ReplicaQueryError::InvalidArgument);
        }
        Ok(ReplicaDetailQuery {
            registration,
            body: state.body.clone(),
            lifetime: self.consumer_lifetime(),
            projected: deployed(state),
        })
    }
}
