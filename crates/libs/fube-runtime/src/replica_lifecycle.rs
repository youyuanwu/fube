//! Volatile stateful RAP lifetime, following Service Fabric's ReconfigurationAgentProxy
//! and FailoverUnitProxy Open, Close and Abort paths (Microsoft, MIT).
use super::*;
use fube_core::protocol::STATE_CHANGED_ON_DATA_LOSS;

enum OpenPlan {
    Ignore,
    Reply(Result<()>),
    Install,
}

struct Opening {
    generation: u64,
    partition: StatefulPartition,
    cancel: Cancellation,
}

impl Opening {
    fn ensure_active(&self) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(Error::Closed);
        }
        self.partition.ensure_valid()
    }
}

enum OpenOutcome {
    Ready,
    StateChanged,
}

impl Unit {
    pub(super) fn new(request: &w::ProxyRequest) -> Self {
        Self {
            state: Arc::new(Mutex::new(State::closed(
                request,
                ReplicatorOperations::default(),
            ))),
            gate: Arc::new(Semaphore::new(1)),
            configuration_gate: Arc::new(Semaphore::new(1)),
        }
    }
}

impl State {
    fn closed(request: &w::ProxyRequest, operations: ReplicatorOperations) -> Self {
        Self {
            request: request.clone(),
            status: Arc::new(Mutex::new(initial_status(request))),
            valid: Arc::new(AtomicBool::new(false)),
            cancel: Cancellation::default(),
            service: None,
            replicator: None,
            service_open: false,
            generation: 0,
            native: None,
            live: None,
            operation: NativeServiceOperation::None,
            operation_start: 0,
            close_through: 0,
            last_primary_epoch: Epoch::INVALID,
            operations,
            remotes: remote_replicas::RemoteReplicas::default(),
            endpoint: Endpoint::Idle,
            error_api: NativeApi::new(
                NativeInterfaceName::StatefulServiceReplica,
                NativeApiName::Open,
            ),
            ready: false,
            progress_initialized: false,
            reporting: None,
            open_retry: false,
            pending_configuration: None,
            applied_configuration: None,
        }
    }

    fn plan_open(&self, instance: i64, role: ReplicaRole) -> Result<OpenPlan> {
        let status = self.status.lock().unwrap();
        match status.lifecycle {
            ReplicaLifecycle::Opening | ReplicaLifecycle::Closing => Ok(OpenPlan::Ignore),
            ReplicaLifecycle::Open if self.request.local.instance != instance => Err(
                Error::Protocol("new stateful incarnation overlaps live owner"),
            ),
            ReplicaLifecycle::Open
                if status.service_role == role && status.replicator_role == role =>
            {
                Ok(OpenPlan::Reply(Ok(())))
            }
            ReplicaLifecycle::Open => Ok(OpenPlan::Ignore),
            ReplicaLifecycle::Closed
                if !self.open_retry
                    && self.generation != 0
                    && self.request.local.instance >= instance =>
            {
                Ok(OpenPlan::Reply(Err(Error::Closed)))
            }
            ReplicaLifecycle::Closed => Ok(OpenPlan::Install),
        }
    }

    pub(super) fn revoke(&mut self) {
        self.valid.store(false, Ordering::Release);
        self.cancel.cancel();
        self.operations.signal_catch_up();
        self.remotes.cancel_all();
        self.endpoint.clear();
    }

    pub(super) fn begin_close(&mut self, request: &w::ProxyRequest) -> bool {
        if stale(&self.request, request) {
            return false;
        }
        self.close_through = self.close_through.max(request.local.instance);
        self.open_retry = false;
        self.revoke();
        self.status.lock().unwrap().lifecycle = ReplicaLifecycle::Closing;
        true
    }
}

impl Registry {
    pub(super) async fn open(&self, unit: &Unit, request: w::ProxyRequest) -> Result<()> {
        self.metrics.opens.fetch_add(1, Ordering::Relaxed);
        let role = role(request.local.current_role)?;
        if !matches!(role, ReplicaRole::Primary | ReplicaRole::IdleSecondary)
            || !request.flags.difference(NativeProxyFlags::ABORT).is_empty()
            || api_epoch(&request.unit.current) == Epoch::INVALID
        {
            return Err(Error::Protocol("invalid volatile stateful Open"));
        }
        let plan = unit
            .state
            .lock()
            .unwrap()
            .plan_open(request.local.instance, role)?;
        match plan {
            OpenPlan::Ignore => return Ok(()),
            OpenPlan::Reply(result) => {
                return self
                    .reply(
                        unit,
                        ProxyReplyKind::ReplicaOpen,
                        request,
                        result.err(),
                        None,
                    )
                    .await;
            }
            OpenPlan::Install => {}
        }
        #[cfg(test)]
        {
            let hook = self.open_admission_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook.reached.notify_one();
                hook.release.notified().await;
            }
        }
        let Some(opening) = self.install_generation(unit, &request, role)? else {
            return self
                .reply(
                    unit,
                    ProxyReplyKind::ReplicaOpen,
                    request,
                    Some(Error::Closed),
                    None,
                )
                .await;
        };
        self.execution.set_current_generation(opening.generation);
        let outcome = self.open_participants(unit, &request, role, &opening).await;
        self.finish_open(unit, request, opening, outcome).await
    }

    fn install_generation(
        &self,
        unit: &Unit,
        request: &w::ProxyRequest,
        role: ReplicaRole,
    ) -> Result<Option<Opening>> {
        let identity = ReplicaIdentity {
            service_name: request.service.name.clone(),
            service_type: request.service.service_type.name.clone(),
            partition_id: uuid::Uuid::from_bytes_le(request.unit.id.id.0),
            replica_id: request.local.id,
            incarnation: request.local.instance,
            node_id: request
                .local
                .node
                .id
                .0
                .as_slice()
                .try_into()
                .map_err(|_| Error::Protocol("invalid native node identity"))?,
            node_instance: request.local.node.instance,
        };
        let kind = PartitionKind::try_from(&request.unit.consistency)?;
        // Close can revoke while Open owns the dispatch gate. Install the whole
        // generation, including its native and reporting handles, under its lock.
        let mut state = unit.state.lock().unwrap();
        if state.close_through >= request.local.instance {
            return Ok(None);
        }
        let generation = state
            .generation
            .checked_add(1)
            .ok_or(Error::ResourceLimit("stateful generations"))?;
        let live = self
            .live
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::ResourceLimit("live service units"))?;
        let mut next = State::closed(request, state.operations.next_generation());
        next.generation = generation;
        next.close_through = state.close_through;
        next.live = Some(live);
        next.valid.store(true, Ordering::Release);
        next.operation = NativeServiceOperation::Open;
        next.operation_start = crate::lifecycle::filetime();
        {
            let mut status = next.status.lock().unwrap();
            status.lifecycle = ReplicaLifecycle::Opening;
            status.current_role = role;
        }
        next.reporting = Some(crate::reporting::Reporting::new(
            self.connection.clone(),
            next.valid.clone(),
            self.authority.clone(),
            request.clone(),
            next.cancel.clone(),
            self.reports.clone(),
            self.core.clone(),
        ));
        next.native = Some(binding::NativeRuntimeIntegration::new(
            unit,
            identity.clone(),
            generation,
            next.valid.clone(),
            self.authority.clone(),
            self.execution.clone(),
        ));
        let partition = StatefulPartition {
            identity,
            kind,
            valid: next.valid.clone(),
            authority: self.authority.clone(),
            status: next.status.clone(),
            reporting: next.reporting.clone(),
        };
        let cancel = next.cancel.clone();
        *state = next;
        Ok(Some(Opening {
            generation,
            partition,
            cancel,
        }))
    }

    async fn open_participants(
        &self,
        unit: &Unit,
        request: &w::ProxyRequest,
        role: ReplicaRole,
        opening: &Opening,
    ) -> Result<OpenOutcome> {
        let factory = self
            .factories
            .lock()
            .unwrap()
            .get(&request.service.service_type.name)
            .cloned()
            .ok_or(Error::Remote {
                code: 0x80071bd2u32 as i32 as i64,
                message: "stateful service type not registered".into(),
            })?;
        let identity = opening.partition.identity.clone();
        let initialization = request.service.initialization.0.clone();
        let (service, publication) = self
            .complete_creation(async move {
                let service = factory.create_replica(
                    identity.service_type,
                    identity.service_name,
                    &initialization,
                    identity.partition_id,
                    identity.replica_id,
                )?;
                Ok(Arc::<dyn IStatefulServiceReplica>::from(service))
            })
            .await?;
        {
            let mut state = unit.state.lock().unwrap();
            if state.generation != opening.generation {
                return Err(Error::Closed);
            }
            opening.ensure_active()?;
            publication.accept()?;
            state.service = Some(service.clone());
        }
        let partition = opening.partition.clone();
        let cancel = opening.cancel.clone();
        let (replicator, publication) = self
            .complete_creation(async move {
                let mode = OpenMode::New;
                mode.validate()?;
                let control = service.open(mode, Arc::new(partition), cancel).await?;
                Ok(Arc::<dyn IPrimaryReplicator>::from(control))
            })
            .await?;
        {
            let mut state = unit.state.lock().unwrap();
            if state.generation != opening.generation {
                return Err(Error::Closed);
            }
            publication.accept()?;
            // Even a cancelled service Open can return a control that needs
            // supervised cleanup before the service can be released.
            state.replicator = Some(replicator.clone());
            opening.ensure_active()?;
            state.service_open = true;
            state.operation = NativeServiceOperation::None;
            state.error_api = NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::Open);
            state.operations.track_lifecycle(NativeApiName::Open);
        }
        let control = replicator.clone();
        let cancel = opening.cancel.clone();
        opening.ensure_active()?;
        let address = self
            .complete(async move { control.open(cancel).await })
            .await;
        {
            let mut state = unit.state.lock().unwrap();
            state.operations.finish_exclusive();
            let address = address?;
            opening.ensure_active()?;
            let mut status = state.status.lock().unwrap();
            status.replicator_open = true;
            status.replication_address = address;
        }
        self.change_role(
            unit,
            role,
            api_epoch(&request.unit.current).primary(),
            opening.cancel.clone(),
        )
        .await?;
        let mut outcome = OpenOutcome::Ready;
        if role == ReplicaRole::Primary {
            let previous = api_epoch(&request.unit.previous);
            let changed = previous != Epoch::INVALID
                && previous.data_loss_number != request.unit.current.data_loss
                && self.data_loss(unit, &replicator, &opening.cancel).await?;
            if changed {
                self.progress(unit, replicator).await?;
                outcome = OpenOutcome::StateChanged;
            }
            let mut state = unit.state.lock().unwrap();
            state.ready = true;
            state.status.lock().unwrap().catch_up = if changed {
                CatchUpResult::DataLossReported
            } else {
                CatchUpResult::Completed
            };
        }
        opening.ensure_active()?;
        Ok(outcome)
    }

    async fn finish_open(
        &self,
        unit: &Unit,
        request: w::ProxyRequest,
        opening: Opening,
        outcome: Result<OpenOutcome>,
    ) -> Result<()> {
        let cancelled = opening.cancel.is_cancelled();
        if let Err(error) = &outcome {
            let (replicator, service, reporting) = {
                let mut state = unit.state.lock().unwrap();
                state.revoke();
                (
                    state.replicator.clone(),
                    state.service.clone(),
                    state.reporting.clone(),
                )
            };
            if let Some(reporting) = reporting {
                reporting.quiesce().await?;
            }
            self.metrics.open_failures.fetch_add(1, Ordering::Relaxed);
            if service.is_none() && matches!(error, Error::Timeout) {
                return Err(Error::Protocol(
                    "stateful factory timeout needs process fencing",
                ));
            }
            if service.is_some() {
                self.metrics.abort_callbacks.fetch_add(1, Ordering::Relaxed);
            }
            dispose(
                replicator,
                service,
                Some(unit.state.clone()),
                self.execution.clone(),
            )
            .await?;
        }
        let disposed = {
            let mut state = unit.state.lock().unwrap();
            if state.generation != opening.generation {
                return Err(Error::Protocol("stale stateful Open completion"));
            }
            state.operation = NativeServiceOperation::None;
            state.operations.finish_exclusive();
            if outcome.is_err() {
                state.status.lock().unwrap().lifecycle = ReplicaLifecycle::Closed;
                state.live = None;
                state.service_open = false;
                state.open_retry = !request.flags.contains(NativeProxyFlags::ABORT)
                    && !cancelled
                    && state.close_through < request.local.instance;
                if let Some(native) = &state.native {
                    native.retire_ledger();
                }
                (state.service.take(), state.replicator.take())
            } else {
                if state.valid.load(Ordering::Acquire) {
                    state.status.lock().unwrap().lifecycle = ReplicaLifecycle::Open;
                }
                (None, None)
            }
        };
        if disposed.0.is_some() || disposed.1.is_some() {
            final_release(disposed, self.execution.clone()).await?;
        }
        let (error, api) = match outcome {
            Ok(OpenOutcome::Ready) => (None, None),
            Ok(OpenOutcome::StateChanged) => (
                Some(Error::Remote {
                    code: STATE_CHANGED_ON_DATA_LOSS,
                    message: "application state changed on data loss".into(),
                }),
                Some(NativeApi::default()),
            ),
            Err(error) => (Some(error), None),
        };
        self.reply(unit, ProxyReplyKind::ReplicaOpen, request, error, api)
            .await
    }

    pub(super) async fn close(&self, unit: &Unit, request: w::ProxyRequest) -> Result<()> {
        let (reporting, has_participants) = {
            let state = unit.state.lock().unwrap();
            (
                state.reporting.clone(),
                state.service.is_some() || state.replicator.is_some(),
            )
        };
        if let Some(reporting) = reporting {
            reporting.quiesce().await?;
        }
        if has_participants {
            self.close_live_replica(unit, &request).await?;
        }
        let participants = {
            let mut state = unit.state.lock().unwrap();
            state.request = request.clone();
            // A Close before the first Open owns a tombstone as well.
            state.generation = state.generation.max(1);
            state.live = None;
            state.service_open = false;
            state.operation = NativeServiceOperation::None;
            state.operations.finish_exclusive();
            state.remotes.clear();
            state.applied_configuration = None;
            state.pending_configuration = None;
            {
                let mut status = state.status.lock().unwrap();
                status.lifecycle = ReplicaLifecycle::Closed;
                status.replicator_open = false;
                status.configuration.clear();
                status.service_address.clear();
                status.replication_address.clear();
            }
            (state.service.take(), state.replicator.take())
        };
        if has_participants {
            final_release(participants, self.execution.clone()).await?;
        }
        if let Some(native) = &unit.state.lock().unwrap().native {
            native.retire_ledger();
        }
        self.reply(unit, ProxyReplyKind::ReplicaClose, request, None, None)
            .await
    }

    async fn close_live_replica(&self, unit: &Unit, request: &w::ProxyRequest) -> Result<()> {
        let abort = request.flags.contains(NativeProxyFlags::ABORT);
        let drop_role = {
            let mut state = unit.state.lock().unwrap();
            state.operation = if abort {
                NativeServiceOperation::Abort
            } else {
                NativeServiceOperation::Close
            };
            state.operation_start = crate::lifecycle::filetime();
            let opened = state.service_open && state.status.lock().unwrap().replicator_open;
            opened && (abort || request.flags.contains(NativeProxyFlags::DROP))
        };
        let cleanup = Cancellation::default();
        let role_result = if drop_role {
            self.change_role(
                unit,
                ReplicaRole::None,
                api_epoch(&request.unit.current).primary(),
                cleanup.clone(),
            )
            .await
        } else {
            Ok(())
        };
        if !abort {
            if role_result.is_ok() && self.close_participants(unit, cleanup).await.is_ok() {
                return Ok(());
            }
            self.metrics.close_failures.fetch_add(1, Ordering::Relaxed);
        }
        let (replicator, service) = {
            let state = unit.state.lock().unwrap();
            // A successful replicator Close already ended its callback
            // lifetime, even if the subsequent service Close failed.
            let open = state.status.lock().unwrap().replicator_open;
            (
                state.replicator.as_ref().filter(|_| open).cloned(),
                state.service.clone(),
            )
        };
        dispose(
            replicator,
            service,
            Some(unit.state.clone()),
            self.execution.clone(),
        )
        .await?;
        self.metrics.abort_callbacks.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn close_participants(&self, unit: &Unit, cleanup: Cancellation) -> Result<()> {
        let replicator = {
            let mut state = unit.state.lock().unwrap();
            if state.replicator.is_some() {
                state.operation = NativeServiceOperation::None;
                state.operations.track_lifecycle(NativeApiName::Close);
            }
            state.replicator.clone()
        };
        if let Some(replicator) = replicator {
            let cancel = cleanup.clone();
            let result = self
                .complete(async move { replicator.close(cancel).await })
                .await;
            let mut state = unit.state.lock().unwrap();
            state.operations.finish_exclusive();
            result?;
            state.status.lock().unwrap().replicator_open = false;
        }
        let service = {
            let mut state = unit.state.lock().unwrap();
            let Some(service) = state.service.clone() else {
                return Ok(());
            };
            state.operation = NativeServiceOperation::Close;
            state.operation_start = crate::lifecycle::filetime();
            service
        };
        let result = self
            .complete(async move { service.close(cleanup).await })
            .await;
        unit.state.lock().unwrap().operation = NativeServiceOperation::None;
        result
    }
}
