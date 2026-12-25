//! Stateful RAP lifetime, following Service Fabric's ReconfigurationAgentProxy
//! and FailoverUnitProxy Open, Close and Abort paths (Microsoft, MIT).
use super::*;
use fube_core::protocol::STATE_CHANGED_ON_DATA_LOSS;

enum OpenPlan {
    Ignore,
    Reply(Result<()>),
    ResumeIdle,
    Install,
}

struct Opening {
    generation: u64,
    mode: OpenMode,
    reply: ProxyReplyKind,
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
    Opened,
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
            open_mode: OpenMode::New,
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

    fn plan_open(&self, instance: i64, role: ReplicaRole, reopen: bool) -> Result<OpenPlan> {
        let status = self.status.lock().unwrap();
        match status.lifecycle {
            ReplicaLifecycle::Opening | ReplicaLifecycle::Closing => Ok(OpenPlan::Ignore),
            ReplicaLifecycle::Open if self.request.local.instance != instance => Err(
                Error::Protocol("new stateful incarnation overlaps live owner"),
            ),
            ReplicaLifecycle::Open
                if reopen || (status.service_role == role && status.replicator_role == role) =>
            {
                Ok(OpenPlan::Reply(Ok(())))
            }
            ReplicaLifecycle::Open
                if self.request.service.persisted
                    && role == ReplicaRole::IdleSecondary
                    && status.service_role == ReplicaRole::Unknown
                    && status.replicator_role == ReplicaRole::Unknown
                    && self.can_start_exclusive() =>
            {
                Ok(OpenPlan::ResumeIdle)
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
        if stale(&self.request, request) || self.close_through > request.local.instance {
            return false;
        }
        // A cold Drop/Abort owns a temporary valid partition while opening
        // Existing. Retransmission must not cancel its own cleanup.
        if self.valid.load(Ordering::Acquire)
            && self.status.lock().unwrap().lifecycle == ReplicaLifecycle::Closing
        {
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
    pub(super) async fn open(
        &self,
        unit: &Unit,
        request: w::ProxyRequest,
        reply: ProxyReplyKind,
    ) -> Result<()> {
        self.metrics.opens.fetch_add(1, Ordering::Relaxed);
        let role = role(request.local.current_role)?;
        let reopen = reply == ProxyReplyKind::StatefulServiceReopen;
        if (!reopen
            && (!matches!(role, ReplicaRole::Primary | ReplicaRole::IdleSecondary)
                || (request.service.persisted
                    && request.local.state == w::NativeReplicaState::StandBy)))
            || !request.flags.difference(NativeProxyFlags::ABORT).is_empty()
            || api_epoch(&request.unit.current) == Epoch::INVALID
        {
            return Err(Error::Protocol("invalid stateful Open or Reopen"));
        }
        let plan = unit
            .state
            .lock()
            .unwrap()
            .plan_open(request.local.instance, role, reopen)?;
        match plan {
            OpenPlan::Ignore => return Ok(()),
            OpenPlan::Reply(result) => {
                return self.reply(unit, reply, request, result.err(), None).await;
            }
            OpenPlan::ResumeIdle => {
                // StatefulServiceReopen already opened both participants. The
                // subsequent ReplicaOpen runs only the remaining Idle actions.
                let (generation, cancel) = {
                    let mut state = unit.state.lock().unwrap();
                    if !Self::admit_epoch(&mut state, &request)? {
                        return Ok(());
                    }
                    let mut status = state.status.lock().unwrap();
                    status.lifecycle = ReplicaLifecycle::Opening;
                    status.minimum_replica_set_size = usize::try_from(request.service.minimum)
                        .map_err(|_| Error::Protocol("invalid stateful minimum size"))?;
                    (state.generation, state.cancel.clone())
                };
                let outcome = self
                    .change_role(
                        unit,
                        role,
                        api_epoch(&request.unit.current).primary(),
                        cancel.clone(),
                    )
                    .await
                    .map(|()| OpenOutcome::Opened);
                return self
                    .finish_open(unit, request, reply, generation, &cancel, outcome)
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
        let Some(opening) = self.install_generation(unit, &request, role, reply)? else {
            return self
                .reply(unit, reply, request, Some(Error::Closed), None)
                .await;
        };
        self.execution.set_current_generation(opening.generation);
        let outcome = self.open_participants(unit, &request, role, &opening).await;
        self.finish_open(
            unit,
            request,
            opening.reply,
            opening.generation,
            &opening.cancel,
            outcome,
        )
        .await
    }

    fn install_generation(
        &self,
        unit: &Unit,
        request: &w::ProxyRequest,
        role: ReplicaRole,
        reply: ProxyReplyKind,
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
        let removing = reply == ProxyReplyKind::ReplicaClose;
        if state.close_through > request.local.instance
            || (!removing && state.close_through == request.local.instance)
        {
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
        if removing || reply == ProxyReplyKind::StatefulServiceReopen {
            next.open_mode = OpenMode::Existing;
        } else if request.service.persisted && state.request.local.id == request.local.id {
            next.open_mode = state.open_mode;
        }
        let mode = next.open_mode;
        next.generation = generation;
        next.close_through = state.close_through;
        next.live = Some(live);
        next.valid.store(true, Ordering::Release);
        next.operation = NativeServiceOperation::Open;
        next.operation_start = crate::lifecycle::filetime();
        {
            let mut status = next.status.lock().unwrap();
            status.lifecycle = if removing {
                ReplicaLifecycle::Closing
            } else {
                ReplicaLifecycle::Opening
            };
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
            mode,
            reply,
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
        let mode = opening.mode;
        let (replicator, publication) = self
            .complete_creation(async move {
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
            // SF FinishOpenReplica switches retry intent at service EndOpen,
            // before replicator Open or either role callback can fail.
            if request.service.persisted {
                state.open_mode = OpenMode::Existing;
            }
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
        // Reopen ends at OpenReplicator. Cold Drop/Abort proceeds directly
        // to the same Role None and disposal actions as a live replica.
        if opening.reply != ProxyReplyKind::ReplicaOpen {
            return Ok(OpenOutcome::Opened);
        }
        self.change_role(
            unit,
            role,
            api_epoch(&request.unit.current).primary(),
            opening.cancel.clone(),
        )
        .await?;
        let mut outcome = OpenOutcome::Opened;
        if role == ReplicaRole::Primary {
            let previous = api_epoch(&request.unit.previous);
            let changed = previous != Epoch::INVALID
                && previous.data_loss_number != request.unit.current.data_loss
                && self.data_loss(unit, &replicator, &opening.cancel).await?;
            if changed {
                self.record_changed_state(unit, replicator, &opening.cancel)
                    .await?;
                outcome = OpenOutcome::StateChanged;
            } else {
                let mut state = unit.state.lock().unwrap();
                state.ready = true;
                state.status.lock().unwrap().catch_up = CatchUpResult::Completed;
            }
        }
        opening.ensure_active()?;
        Ok(outcome)
    }

    async fn finish_open(
        &self,
        unit: &Unit,
        request: w::ProxyRequest,
        reply: ProxyReplyKind,
        generation: u64,
        cancel: &Cancellation,
        outcome: Result<OpenOutcome>,
    ) -> Result<()> {
        let cancelled = cancel.is_cancelled();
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
            if state.generation != generation {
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
            Ok(OpenOutcome::Opened) => (None, None),
            Ok(OpenOutcome::StateChanged) => (
                Some(Error::Remote {
                    code: STATE_CHANGED_ON_DATA_LOSS,
                    message: "application state changed on data loss".into(),
                }),
                Some(NativeApi::default()),
            ),
            Err(error) => (Some(error), None),
        };
        self.reply(unit, reply, request, error, api).await
    }

    pub(super) async fn close(&self, unit: &Unit, request: w::ProxyRequest) -> Result<()> {
        let cold = {
            let state = unit.state.lock().unwrap();
            let status = state.status.lock().unwrap();
            let removed = state.request.local.id == request.local.id
                && status.service_role == ReplicaRole::None
                && status.replicator_role == ReplicaRole::None;
            request.service.persisted
                && request
                    .flags
                    .intersects(NativeProxyFlags::DROP | NativeProxyFlags::ABORT)
                && !removed
                && state.service.is_none()
                && state.replicator.is_none()
        };
        if cold {
            let opening = match self.install_generation(
                unit,
                &request,
                ReplicaRole::None,
                ProxyReplyKind::ReplicaClose,
            ) {
                Ok(Some(opening)) => opening,
                Ok(None) => return Ok(()),
                Err(error) => {
                    let api = NativeApi::new(
                        NativeInterfaceName::StatefulServiceReplica,
                        NativeApiName::Open,
                    );
                    return self
                        .reply(
                            unit,
                            ProxyReplyKind::ReplicaClose,
                            request,
                            Some(error),
                            Some(api),
                        )
                        .await;
                }
            };
            self.execution.set_current_generation(opening.generation);
            if let Err(error) = self
                .open_participants(unit, &request, ReplicaRole::None, &opening)
                .await
            {
                return self
                    .finish_open(
                        unit,
                        request,
                        opening.reply,
                        opening.generation,
                        &opening.cancel,
                        Err(error),
                    )
                    .await;
            }
            unit.state.lock().unwrap().revoke();
        }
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
        let error = if has_participants {
            self.close_live_replica(unit, &request).await?
        } else {
            None
        };
        let participants = {
            let mut state = unit.state.lock().unwrap();
            if state.request.local.id != request.local.id {
                state.open_mode = OpenMode::New;
                let mut status = state.status.lock().unwrap();
                status.service_role = ReplicaRole::Unknown;
                status.replicator_role = ReplicaRole::Unknown;
            }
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
        self.reply(unit, ProxyReplyKind::ReplicaClose, request, error, None)
            .await
    }

    async fn close_live_replica(
        &self,
        unit: &Unit,
        request: &w::ProxyRequest,
    ) -> Result<Option<Error>> {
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
            let epoch = api_epoch(&request.unit.current).primary();
            if abort && request.service.persisted {
                // SF Abort continues the action list on failure. Preserve the
                // first error: disposal alone does not prove state was removed.
                let replicator = self
                    .change_replicator_role(unit, ReplicaRole::None, epoch, &cleanup)
                    .await;
                let service = self
                    .change_service_role(unit, ReplicaRole::None, cleanup.clone())
                    .await;
                if replicator.is_err() {
                    unit.state.lock().unwrap().error_api =
                        NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::ChangeRole);
                }
                replicator.and(service)
            } else {
                self.change_role(unit, ReplicaRole::None, epoch, cleanup.clone())
                    .await
            }
        } else {
            Ok(())
        };
        if !abort {
            if role_result.is_ok() && self.close_participants(unit, cleanup).await.is_ok() {
                return Ok(None);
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
        // Abort disposes the participants but cannot substitute for RemoveState.
        Ok(role_result.err().filter(|_| request.service.persisted))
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
