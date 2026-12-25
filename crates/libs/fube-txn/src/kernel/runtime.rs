//! Private runtime composition. Native TransactionalReplicator.cpp:
//! 257–459 and StateManager.cpp:103–179,4797–4919. Public lower composition/owned futures are
//! FUBE ADAPTATION; no lifecycle/rebase hook, new admission policy or upper binder.
//! Host execution, not lower diagnostics, owns callback/admission capture.
//! Native staged volatile copy and
//! memory/checkpoint execution back the supported public service/registry facade.
use super::{
    checkpoint_manager::CheckpointManager,
    copy_codec::CopyContext,
    copy_sender::LazyCopy,
    identity,
    log_truncation_manager::LogTruncationManager,
    processor::KernelManager,
    record::InformationEvent,
    registry::RegistrySettings,
    runtime_lower::RuntimeLower,
    runtime_owner::ProviderOwner,
    secondary_drain_manager::SecondaryDrainManager,
    state_manager::{RecoveredProviders, StateManager},
    status::Status,
    transaction::own,
    version::Completion,
};
use crate::{
    ApiFuture, Cancellation, Epoch, Error, IDataLossHandler, IStateProvider2, OperationData,
    ReplicaRole, Result, VolatileLogSettings,
};
use fube_data::{
    extensions::{ReplicationEndpointOptions, StateProviderCapabilities},
    IStateProvider, IStateReplicator, Settings,
};
use fube_log::{Geometry, RvdWriter};
use fube_runtime::{
    extensions::{ExecutionRuntime, NativeRuntimeIntegration},
    IPrimaryReplicator, IStatefulServicePartition, OpenMode,
};
use uuid::Uuid;

#[derive(Clone, Copy)]
pub(crate) enum RuntimeStorage {
    Memory(usize),
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "public runtime remains volatile")
    )]
    Ktl {
        mode: OpenMode,
        container: Uuid,
        stream: Uuid,
    },
}

fn open_container(
    folder: &Path,
    mode: OpenMode,
    container: Uuid,
    stream: Uuid,
) -> Result<RvdWriter> {
    let path = folder.join("log");
    match mode {
        OpenMode::New => {
            if std::fs::read_dir(folder)?.next().transpose()?.is_some() {
                return Err(Error::InvalidInput("new replica directory is not empty"));
            }
            let mut log =
                RvdWriter::create_sparse(&path, container, "V2", 256 << 20, Geometry::default())?;
            // Recovery appends the single Recovered marker after provider Open.
            crate::storage::PhysicalLogWriter::bootstrap(&mut log, stream)?;
            Ok(log)
        }
        OpenMode::Existing => Ok(RvdWriter::resume(&path, container)?),
        OpenMode::Invalid => Err(Error::InvalidInput("invalid open mode")),
    }
}
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicI64, Ordering},
        Arc, Mutex, OnceLock, Weak,
    },
};

pub(crate) struct RuntimeConfig {
    pub(crate) log_settings: VolatileLogSettings,
    pub(crate) registry: Option<RegistrySettings>,
    pub(crate) providers: Vec<(i64, Arc<dyn IStateProvider2>)>,
    pub(crate) work_folder: PathBuf,
    pub(crate) storage: RuntimeStorage,
    pub(crate) data_loss: Arc<dyn IDataLossHandler>,
}
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ControlEvent {
    Opened(String),
    RoleEntry(ReplicaRole),
    RoleResult(ReplicaRole, bool),
    Role(ReplicaRole),
    Closed,
    Aborted,
}
pub(crate) struct ReplicaRuntime {
    #[cfg(test)]
    pub(crate) control_events: Mutex<Vec<ControlEvent>>,
    #[cfg(test)]
    pub(crate) copy_selection_pause: Mutex<Option<(Completion<()>, Completion<()>)>>,
    pub(super) secondary: SecondaryDrainManager,
    pub(super) checkpoints: Arc<CheckpointManager>,
    pub(super) state_manager: Arc<StateManager>,
    #[cfg(test)]
    pub(crate) registry: Arc<super::registry::Registry>,
    #[cfg(test)]
    pub(crate) role_events: Mutex<Vec<String>>,
    weak: Weak<Self>,
    pub(crate) owner: Arc<ProviderOwner>,
    pub(crate) lower: OnceLock<Arc<dyn IStateReplicator>>,
    lower_primary: OnceLock<Arc<dyn IPrimaryReplicator>>,
    pub(crate) closing_lower: AtomicBool,
    pub(crate) logging: Mutex<Option<Arc<RuntimeLower>>>,
    native: NativeRuntimeIntegration,
    storage: RuntimeStorage,
    recovered: Mutex<Option<RecoveredProviders>>,
    providers: Vec<(i64, Arc<dyn IStateProvider2>)>,
    data_loss: Arc<dyn IDataLossHandler>,
    life: tokio::sync::Mutex<()>,
    terminal_started: AtomicBool,
    pub(crate) terminal: Completion<()>,
    pub(crate) cleanup_done: Completion<()>,
    pub(crate) fault_done: Completion<()>,
    pub(crate) provider_fault_done: Completion<()>,
    pub(crate) provider_fault_reports: AtomicI64,
    pub(crate) fault_reports: AtomicI64,
}
struct Adapter(Weak<ReplicaRuntime>);
impl Adapter {
    fn runtime(&self) -> Result<Arc<ReplicaRuntime>> {
        self.0.upgrade().ok_or_else(|| Status::ObjectClosed.error())
    }
}
impl ReplicaRuntime {
    pub(crate) fn create(
        partition: Arc<dyn IStatefulServicePartition>,
        native: NativeRuntimeIntegration,
        endpoint: ReplicationEndpointOptions,
        settings: Settings,
        config: RuntimeConfig,
    ) -> Result<Arc<Self>> {
        let policy = LogTruncationManager::new(&config.log_settings)?;
        let mut names = std::collections::BTreeSet::new();
        if config
            .providers
            .iter()
            .any(|(_, provider)| !names.insert(provider.get_name()))
        {
            return Err(Error::InvalidInput("duplicate supplied provider name"));
        }
        let (factory, metadata) = match config.registry {
            Some(settings) => (Some(settings.factory), Some(settings.metadata)),
            None => (None, None),
        };
        let persisted = matches!(config.storage, RuntimeStorage::Ktl { .. });
        if persisted
            && (factory.is_none()
                || !config.providers.is_empty()
                || metadata.as_ref().is_some_and(|rows| !rows.is_empty()))
        {
            return Err(Error::InvalidInput(
                "durable Open requires a factory and an empty registry",
            ));
        }
        let owner = ProviderOwner::new(partition.clone(), metadata, &config.providers, persisted)?;
        let manager = &owner.manager;
        let identity = native.identity();
        let runtime = Arc::new_cyclic(|weak| Self {
            #[cfg(test)]
            control_events: Mutex::new(Vec::new()),
            #[cfg(test)]
            copy_selection_pause: Mutex::new(None),
            secondary: SecondaryDrainManager::new(owner.clone()),
            checkpoints: CheckpointManager::new(manager, policy),
            state_manager: StateManager::new(
                owner.clone(),
                factory,
                (identity.partition_id, identity.replica_id),
                config.work_folder,
            ),
            #[cfg(test)]
            registry: owner.registry.clone(),
            #[cfg(test)]
            role_events: Mutex::new(Vec::new()),
            weak: weak.clone(),
            owner: owner.clone(),
            lower: OnceLock::new(),
            lower_primary: OnceLock::new(),
            closing_lower: AtomicBool::new(false),
            logging: Mutex::new(None),
            native: native.clone(),
            storage: config.storage,
            recovered: Mutex::new(None),
            providers: config.providers,
            data_loss: config.data_loss,
            life: tokio::sync::Mutex::new(()),
            terminal_started: AtomicBool::new(false),
            terminal: Completion::new(),
            cleanup_done: Completion::new(),
            fault_done: Completion::new(),
            provider_fault_done: Completion::new(),
            provider_fault_reports: AtomicI64::new(0),
            fault_reports: AtomicI64::new(0),
        });
        let adapter = Arc::new(Adapter(Arc::downgrade(&runtime)));
        let lower = native.create_replicator_with_capabilities(
            partition,
            adapter,
            None,
            endpoint,
            settings.clone(),
            StateProviderCapabilities {
                supports_copy_until_latest_lsn: !persisted,
            },
        )?;
        let state = lower.get_state_replicator();
        let logging =
            RuntimeLower::with_operation_limits(state.clone(), &settings, native.execution())?;
        manager.bind_runtime(logging.clone());
        let _ = runtime.lower.set(state);
        let _ = runtime.lower_primary.set(lower);
        *runtime.logging.lock().unwrap() = Some(logging);
        let weak = Arc::downgrade(&runtime);
        manager.faults.set_hook(Arc::new(move |_| {
            if let Some(runtime) = weak.upgrade() {
                runtime.report_fault();
            }
        }));
        let weak = Arc::downgrade(&runtime);
        manager.faults.set_provider_hook(Arc::new(move |_| {
            if let Some(runtime) = weak.upgrade() {
                runtime.report_provider_fault();
            }
        }));
        Ok(runtime)
    }
    fn shared(&self) -> Arc<Self> {
        self.weak.upgrade().expect("owned replica runtime")
    }
    pub(super) fn is_closing(&self) -> bool {
        self.terminal_started.load(Ordering::Acquire) || self.closing_lower.load(Ordering::Acquire)
    }
    pub(super) fn require_copy_support(&self) -> Result<()> {
        match self.storage {
            RuntimeStorage::Memory(_) => Ok(()),
            RuntimeStorage::Ktl { .. } => Err(Status::NotImplemented.error()),
        }
    }
    pub(crate) fn identity(&self) -> (uuid::Uuid, i64) {
        let identity = self.native.identity();
        (identity.partition_id, identity.replica_id)
    }
    pub(crate) fn copy_limits(&self) -> (usize, usize) {
        self.logging().copy_limits()
    }
    pub(crate) fn state_replicator(&self) -> Arc<dyn IStateReplicator> {
        self.lower
            .get()
            .expect("constructed public state view")
            .clone()
    }
    pub(crate) fn lower_control(&self) -> &Arc<dyn IPrimaryReplicator> {
        self.lower_primary
            .get()
            .expect("constructed public lower control")
    }
    pub(crate) fn composite(&self) -> Arc<super::composite::Composite> {
        Arc::new(super::composite::Composite(self.shared()))
    }
    #[cfg(test)]
    pub(crate) fn replicator(&self) -> Arc<super::composite::Composite> {
        self.composite()
    }
    pub(crate) fn execution(&self) -> ExecutionRuntime {
        self.native.execution()
    }
    #[cfg(test)]
    pub(crate) fn admitted_lsn(&self) -> i64 {
        let admitted = self.logging().last_admitted.load(Ordering::Acquire);
        if self.owner.manager.role() == super::processor::ProcessingRole::Primary {
            admitted.max(self.lower_control().get_current_progress().unwrap_or(0))
        } else {
            admitted
        }
    }
    fn logging(&self) -> Arc<RuntimeLower> {
        self.logging.lock().unwrap().as_ref().unwrap().clone()
    }
    pub(crate) async fn open(&self, cancellation: Cancellation) -> Result<()> {
        let _life = self.life.lock().await;
        match self.storage {
            RuntimeStorage::Memory(bytes) => self.owner.manager.open_memory(bytes)?,
            RuntimeStorage::Ktl {
                mode,
                container,
                stream,
            } => {
                let owner = self.owner.clone();
                let state = self.state_manager.clone();
                let checkpoints = self.checkpoints.clone();
                let recovered = tokio::task::spawn_blocking(move || {
                    let log = open_container(&state.work_folder, mode, container, stream)?;
                    tokio::runtime::Handle::current().block_on(KernelManager::recover_durable(
                        log,
                        stream,
                        owner,
                        state,
                        checkpoints,
                    ))
                })
                .await
                .map_err(|_| Error::Closed.uncertain())??;
                *self.recovered.lock().unwrap() = Some(recovered);
                return Ok(());
            }
        }
        self.owner.open_for_callbacks();
        let result = self.state_manager.open(&self.providers, cancellation).await;
        if result.is_err() {
            self.owner.manager.close_cleanup_gate().await;
            self.state_manager.close(Cancellation::default()).await?;
            self.owner.opened.store(false, Ordering::Release);
        }
        result
    }
    pub(crate) async fn role(&self, role: ReplicaRole, cancellation: Cancellation) -> Result<()> {
        let _life = self.life.lock().await;
        self.owner.ready.store(false, Ordering::Release);
        self.owner.manager.fence_application();
        if self.terminal_started.load(Ordering::Acquire) || self.owner.manager.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        let previous = crate::ITransactionManager::get_role(self.owner.manager.as_ref());
        #[cfg(test)]
        self.role_events
            .lock()
            .unwrap()
            .push(format!("start:{previous:?}->{role:?}"));
        if previous == role {
            if self.secondary.full_copy_unfinished() {
                return Ok(());
            }
            self.owner.manager.open_activity_gate()?;
            self.owner.ready.store(true, Ordering::Release);
            return Ok(());
        }
        if previous == ReplicaRole::IdleSecondary && role == ReplicaRole::ActiveSecondary {
            self.secondary.wait_for_copy().await?;
            let _pause = self.owner.manager.pause_dispatch().await?;
            if let Err(error) = self.state_manager.change_role(role, cancellation).await {
                self.owner
                    .manager
                    .faults
                    .process_service_error(self.owner.manager.role(), error.clone());
                return Err(error);
            }
            self.owner.manager.set_role(role);
        } else {
            self.secondary.wait_for_drain().await?;
            self.checkpoints.stop().await;
            if previous == ReplicaRole::Primary
                || matches!(role, ReplicaRole::None | ReplicaRole::Unknown)
            {
                let event = if role == ReplicaRole::None {
                    InformationEvent::RemovingState
                } else if role == ReplicaRole::Unknown {
                    InformationEvent::Closed
                } else {
                    InformationEvent::PrimarySwap
                };
                self.logging()
                    .finish_generation(&self.owner.manager, event)
                    .await?;
                self.owner.manager.cleanup_pending_operations();
            } else {
                self.logging().stop().await;
            }
            self.secondary.retire();
            let _pause = self.owner.manager.pause_dispatch().await?;
            self.owner.manager.set_role(role);
            self.checkpoints.resume();
            if role == ReplicaRole::Primary {
                self.logging().become_primary(&self.owner.manager)?;
            }
            // Native newly initialized ActiveSecondary providers pass Idle first.
            if previous == ReplicaRole::Unknown && role == ReplicaRole::ActiveSecondary {
                self.state_manager
                    .change_role(ReplicaRole::IdleSecondary, cancellation.clone())
                    .await?;
            }
            if let Err(error) = self.state_manager.change_role(role, cancellation).await {
                if role == ReplicaRole::ActiveSecondary {
                    self.owner
                        .manager
                        .faults
                        .process_service_error(self.owner.manager.role(), error.clone());
                }
                return Err(error);
            }
            if matches!(
                role,
                ReplicaRole::IdleSecondary | ReplicaRole::ActiveSecondary
            ) {
                SecondaryDrainManager::start(self.shared())?;
            }
        }
        if self.owner.manager.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        if !matches!(role, ReplicaRole::None | ReplicaRole::Unknown)
            && !self.secondary.full_copy_unfinished()
        {
            self.owner.manager.open_activity_gate()?;
            self.owner.ready.store(true, Ordering::Release);
        }
        #[cfg(test)]
        self.role_events.lock().unwrap().push(format!(
            "done:{role:?}:generation={}",
            self.secondary.generation().is_some()
        ));
        Ok(())
    }
    pub(crate) fn report_fault(&self) {
        if self
            .fault_reports
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        self.owner.ready.store(false, Ordering::Release);
        self.owner.manager.fence_fault();
        self.logging().fence_publication();
        let runtime = self.shared();
        drop(own(Box::pin(async move {
            // RoleContextDrainState.cpp:54–68 closes UPPER admission and reports
            // once; it does NOT issue lower Abort or cancel accepted quorum.
            // Native RA's subsequent Close/Abort/reconfiguration remains authority.
            let result = runtime
                .native
                .report_fault(fube_runtime::FaultType::Transient)
                .await
                .map(|_| ());
            runtime.fault_done.complete(result);
            Ok(())
        })));
    }
    fn report_provider_fault(&self) {
        let runtime = self.shared();
        drop(own(Box::pin(async move {
            runtime
                .provider_fault_reports
                .fetch_add(1, Ordering::AcqRel);
            // Native StateManager's direct notification does not latch processor
            // service error, change role, or abort the lower.
            let result = runtime
                .native
                .report_fault(fube_runtime::FaultType::Transient)
                .await
                .map(|_| ());
            runtime.provider_fault_done.complete(result);
            Ok(())
        })));
    }
    async fn finish_cleanup(&self, cancellation: Cancellation) -> Result<()> {
        self.owner.manager.processing_drained().await;
        self.logging().drained().await;
        self.owner.manager.close_cleanup_gate().await;
        self.owner.manager.cleanup_pending_operations();
        self.state_manager.close(cancellation).await?;
        self.recovered.lock().unwrap().take();
        self.owner.opened.store(false, Ordering::Release);
        Ok(())
    }
    async fn close_work(&self, cancellation: Cancellation) -> Result<()> {
        let _life = self.life.lock().await;
        self.owner.ready.store(false, Ordering::Release);
        self.owner.manager.fence_application();
        let drained = self.secondary.wait_for_drain().await;
        self.checkpoints.stop().await;
        // LoggingReplicatorImpl::CloseAsync leaves RemovingState as the final record.
        let processed = if !self.owner.opened.load(Ordering::Acquire)
            || crate::ITransactionManager::get_role(self.owner.manager.as_ref())
                == ReplicaRole::None
        {
            Ok(())
        } else {
            self.logging()
                .finish_generation(&self.owner.manager, InformationEvent::Closed)
                .await
        };
        if let Err(error) = processed {
            // No physical record was fabricated. Report failed terminal attempt
            // independently of unresolved logical processing, keeping a strong
            // owner until ACTUAL cleanup/fencing. This is not completed drain.
            let runtime = self.shared();
            drop(own(Box::pin(async move {
                let _life = runtime.life.lock().await;
                let cleanup = runtime.finish_cleanup(cancellation).await;
                runtime.cleanup_done.complete(cleanup);
                Ok(())
            })));
            return drained.and(Err(error));
        }
        let cleanup = self.finish_cleanup(cancellation).await;
        self.cleanup_done.complete(cleanup.clone());
        drained.and(cleanup)
    }
    pub(crate) async fn close(&self, cancellation: Cancellation) -> Result<()> {
        self.owner.manager.fence_terminal();
        self.owner.ready.store(false, Ordering::Release);
        if self.terminal_started.swap(true, Ordering::AcqRel) {
            return self.terminal.wait().await.as_ref().clone();
        }
        let result = self.close_work(cancellation).await;
        self.terminal.complete(result.clone());
        result
    }
    pub(crate) fn abort(&self) {
        self.owner.manager.fence_terminal();
        self.owner.ready.store(false, Ordering::Release);
        if self.terminal_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let runtime = self.shared();
        drop(own(Box::pin(async move {
            let result = runtime.close_work(Cancellation::default()).await;
            runtime.terminal.complete(result);
            Ok(())
        })));
    }
}
impl IStateProvider for Adapter {
    fn get_last_committed_sequence_number(&self) -> Result<i64> {
        Ok(self.runtime()?.owner.manager.tail())
    }
    fn update_epoch(&self, epoch: Epoch, previous: i64, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let runtime = self.runtime()?;
            if runtime.owner.manager.role() == super::processor::ProcessingRole::Primary {
                runtime.owner.manager.wait_lsn_ordering().await;
            }
            if let Some(activity) = runtime.owner.manager.update_epoch_provider(
                epoch,
                previous,
                runtime.native.identity().replica_id,
                identity::native_system_time()?,
            )? {
                runtime.owner.manager.flush(Ok(()));
                activity.processing.wait().await.as_ref().clone()?;
                activity.flush.wait().await.as_ref().clone()?;
            }
            Ok(())
        })
    }
    fn on_data_loss(&self, cancellation: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async move { self.runtime()?.data_loss.data_loss(cancellation).await })
    }
    fn get_copy_context(&self) -> Result<Arc<dyn fube_data::IOperationDataStream>> {
        let runtime = self.runtime()?;
        let manager = &runtime.owner.manager;
        let tail = manager.tail();
        let memory = manager
            .memory()
            .ok_or_else(|| Status::NotImplemented.error())?;
        let memory = memory.lock().unwrap();
        let (_, _, head, head_epoch) = memory.head_identity();
        let data = CopyContext {
            replica: runtime.identity().1,
            vector: memory.vector.clone(),
            head_epoch,
            head,
            tail,
            atomic_redo: 0,
        }
        .encode()?;
        Ok(Arc::new(ContextStream(Mutex::new(Some(data)))))
    }
    fn get_copy_state(
        &self,
        upto: i64,
        context: Option<Arc<dyn fube_data::IOperationDataStream>>,
    ) -> Result<Arc<dyn fube_data::IOperationDataStream>> {
        let runtime = self.runtime()?;
        runtime.require_copy_support()?;
        Ok(LazyCopy::new(Arc::downgrade(&runtime), upto, context))
    }
}
struct ContextStream(Mutex<Option<OperationData>>);
impl fube_data::IOperationDataStream for ContextStream {
    fn get_next(&self, _: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move { Ok(self.0.lock().unwrap().take()) })
    }
}
