//! Native TransactionalReplicator.cpp:
//! 257–459 and StateManager.cpp:103–179,4797–4919. Public lower composition/owned futures are
//! FUBE ADAPTATION; no lifecycle/rebase hook, new admission policy or upper binder.
//! Host execution, not lower diagnostics, owns callback/admission capture.
mod api;

use super::{
    checkpoint_manager::CheckpointManager,
    copy_codec::CopyContext,
    copy_stream::CopyStream,
    log_manager::{DurableLog, LogFiles, PendingRemoval},
    log_truncation_manager::LogTruncationManager,
    logging_replicator::LoggingReplicator,
    memory_log::Checkpoint,
    record::InformationEvent,
    runtime_lower::RuntimeLower,
    secondary_drain_manager::SecondaryDrainManager,
    state_manager::{MetadataManager, RegistrySettings, StateManager},
    status::Status,
    transaction::{own, RetryRuntime},
    version::Completion,
};
use crate::{
    internal::IStateProviderManager,
    storage::{AsyncPhysicalLogWriter, PhysicalLogReader, Recovery},
    ApiFuture, Cancellation, Epoch, Error, FaultType, IDataLossHandler, IStateProvider2,
    IStatefulPartition, LogSettings, ReplicaRole, Result, RuntimeStorage,
    ServicePartitionAccessStatus, ServicePartitionInformation,
};
use fube_data::{
    extensions::{ReplicationEndpointOptions, StateProviderCapabilities},
    IStateProvider, IStateReplicator, Settings,
};
use fube_runtime::{
    extensions::{ExecutionRuntime, NativeRuntimeIntegration},
    IPrimaryReplicator, IStatefulServicePartition, OpenMode,
};
#[cfg(test)]
use std::sync::Mutex;
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicI64, Ordering},
        Arc, OnceLock, Weak,
    },
};

pub(crate) struct RuntimeConfig {
    pub(crate) log_settings: LogSettings,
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
/// Service Fabric transactional replicator. The service and its state providers
/// use the same instance for transactions, version management and registry APIs.
/// Return its [composite](Self::into_service_replicator) to the service runtime.
pub struct TransactionalReplicator {
    #[cfg(test)]
    pub(crate) control_events: Mutex<Vec<ControlEvent>>,
    #[cfg(test)]
    pub(crate) copy_selection_pause: Mutex<Option<(Completion<()>, Completion<()>)>>,
    pub(super) secondary: SecondaryDrainManager,
    pub(super) state_manager: Arc<StateManager>,
    pub(super) logging: Arc<LoggingReplicator>,
    pub(super) partition: Arc<dyn IStatefulPartition>,
    pub(super) opened: AtomicBool,
    pub(super) ready: AtomicBool,
    pub(super) read_after: AtomicI64,
    #[cfg(test)]
    pub(crate) role_events: Mutex<Vec<String>>,
    weak: Weak<Self>,
    lower_primary: OnceLock<Arc<dyn IPrimaryReplicator>>,
    pub(crate) closing_lower: AtomicBool,
    pub(super) native: NativeRuntimeIntegration,
    pub(super) log_settings: LogSettings,
    storage: RuntimeStorage,
    providers: Vec<(i64, Arc<dyn IStateProvider2>)>,
    pub(super) data_loss: Arc<dyn IDataLossHandler>,
    terminal_started: AtomicBool,
    pub(crate) terminal: Completion<()>,
    pub(crate) cleanup_done: Completion<()>,
    pub(crate) fault_done: Completion<()>,
    pub(crate) provider_fault_done: Completion<()>,
    pub(crate) provider_fault_reports: AtomicI64,
    pub(crate) fault_reports: AtomicI64,
}
// Data::Utilities::Partition retains the service partition, not the replicator.
struct Partition(Arc<dyn IStatefulServicePartition>);

impl IStatefulPartition for Partition {
    fn get_partition_info(&self) -> Result<ServicePartitionInformation> {
        self.0.get_partition_information()
    }
    fn get_read_status(&self) -> Result<ServicePartitionAccessStatus> {
        self.0.get_read_status()
    }
    fn get_write_status(&self) -> Result<ServicePartitionAccessStatus> {
        self.0.get_write_status()
    }
    fn report_fault(&self, fault: FaultType) -> Result<()> {
        self.0.report_fault(fault)
    }
}

struct Adapter(Weak<TransactionalReplicator>);
impl Adapter {
    fn runtime(&self) -> Result<Arc<TransactionalReplicator>> {
        self.0.upgrade().ok_or_else(|| Status::ObjectClosed.error())
    }
}
impl TransactionalReplicator {
    pub(super) fn new(
        partition: Arc<dyn IStatefulPartition>,
        native: NativeRuntimeIntegration,
        config: RuntimeConfig,
    ) -> Result<Arc<Self>> {
        let policy = LogTruncationManager::new(&config.log_settings)?;
        if config.log_settings.max_accumulated_backup_log_mb == 0
            || config.log_settings.max_accumulated_backup_log_mb
                >= config.log_settings.max_stream_size_mb
        {
            return Err(Status::InvalidParameter.error());
        }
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
        let persisted = matches!(config.storage, RuntimeStorage::Ktl(_));
        LogFiles::validate(&config.log_settings)?;
        if persisted
            && (factory.is_none()
                || !config.providers.is_empty()
                || metadata.as_ref().is_some_and(|rows| !rows.is_empty()))
        {
            return Err(Error::InvalidInput(
                "durable Open requires a factory and an empty registry",
            ));
        }
        let metadata = MetadataManager::new(metadata, &config.providers)?;
        let identity = (native.identity().partition_id, native.identity().replica_id);
        Ok(Arc::new_cyclic(|weak: &Weak<Self>| {
            let state_manager = StateManager::new(
                weak.clone(),
                metadata,
                factory,
                crate::ProviderWorker {
                    execution: Some(native.execution()),
                    ..Default::default()
                },
                identity,
                StateManager::replica_folder(&config.work_folder, identity),
            );
            let logging = LoggingReplicator::fresh(
                state_manager.clone(),
                Arc::new(RetryRuntime::default()),
                Some(weak.clone()),
            );
            logging.fence_application();
            logging.configure_live_log(
                policy,
                config
                    .log_settings
                    .enable_secondary_commit_apply_acknowledgement,
            );
            Self {
                #[cfg(test)]
                control_events: Mutex::new(Vec::new()),
                #[cfg(test)]
                copy_selection_pause: Mutex::new(None),
                secondary: SecondaryDrainManager::new(logging.clone()),
                state_manager,
                logging,
                partition,
                opened: AtomicBool::new(false),
                ready: AtomicBool::new(false),
                read_after: AtomicI64::new(i64::MAX),
                #[cfg(test)]
                role_events: Mutex::new(Vec::new()),
                weak: weak.clone(),
                lower_primary: OnceLock::new(),
                closing_lower: AtomicBool::new(false),
                native,
                log_settings: config.log_settings,
                storage: config.storage,
                providers: config.providers,
                data_loss: config.data_loss,
                terminal_started: AtomicBool::new(false),
                terminal: Completion::new(),
                cleanup_done: Completion::new(),
                fault_done: Completion::new(),
                provider_fault_done: Completion::new(),
                provider_fault_reports: AtomicI64::new(0),
                fault_reports: AtomicI64::new(0),
            }
        }))
    }

    pub(crate) fn create_with_config(
        partition: Arc<dyn IStatefulServicePartition>,
        native: NativeRuntimeIntegration,
        endpoint: ReplicationEndpointOptions,
        settings: Settings,
        config: RuntimeConfig,
    ) -> Result<Arc<Self>> {
        let runtime = Self::new(
            Arc::new(Partition(partition.clone())),
            native.clone(),
            config,
        )?;
        let manager = &runtime.logging;
        let adapter = Arc::new(Adapter(Arc::downgrade(&runtime)));
        let lower = native.create_replicator_with_capabilities(
            partition,
            adapter,
            None,
            endpoint,
            settings.clone(),
            StateProviderCapabilities {
                supports_copy_until_latest_lsn: matches!(
                    runtime.storage,
                    RuntimeStorage::Memory(_)
                ),
            },
        )?;
        manager.bind_runtime(RuntimeLower::with_operation_limits(
            lower.get_state_replicator(),
            &settings,
            native.execution(),
        )?);
        assert!(
            runtime.lower_primary.set(lower).is_ok(),
            "lower already bound"
        );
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
    pub(super) fn validate_secondary_role(&self, role: ReplicaRole) -> Result<()> {
        use ReplicaRole::{ActiveSecondary, IdleSecondary, Primary, Unknown};
        let previous = self.logging.replica_role();
        match (self.storage, previous, role) {
            (RuntimeStorage::Memory(_), _, _)
            | (RuntimeStorage::Ktl(_), Unknown | IdleSecondary, IdleSecondary)
            | (
                RuntimeStorage::Ktl(_),
                Primary | IdleSecondary | ActiveSecondary,
                ActiveSecondary,
            ) => Ok(()),
            // A reopened standby still needs Idle copy negotiation.
            _ => Err(Status::NotImplemented.error()),
        }
    }
    pub(super) fn validate_full_copy_target(&self) -> Result<()> {
        if matches!(self.storage, RuntimeStorage::Ktl(_))
            && self.logging.replica_role() != ReplicaRole::IdleSecondary
        {
            return Err(Status::InvalidOperation.error());
        }
        Ok(())
    }
    pub(super) fn validate_false_progress_target(&self) -> Result<()> {
        if !matches!(self.storage, RuntimeStorage::Ktl(OpenMode::Existing))
            || self.logging.replica_role() != ReplicaRole::IdleSecondary
        {
            return Err(Status::NotImplemented.error());
        }
        Ok(())
    }
    pub(super) fn copy_context(&self) -> Result<CopyContext> {
        if self.log_unavailable() {
            return Err(Status::ObjectClosed.error());
        }
        self.logging
            .log
            .inner
            .copy_context(self.identity().1, self.logging.tail())
    }
    pub(crate) fn identity(&self) -> (uuid::Uuid, i64) {
        let identity = self.native.identity();
        (identity.partition_id, identity.replica_id)
    }
    pub(crate) fn copy_limits(&self) -> (usize, usize) {
        self.runtime_lower().copy_limits()
    }
    pub(crate) fn state_replicator(&self) -> Arc<dyn IStateReplicator> {
        self.runtime_lower().state_replicator()
    }
    pub(crate) fn lower_control(&self) -> &Arc<dyn IPrimaryReplicator> {
        self.lower_primary
            .get()
            .expect("constructed public lower control")
    }
    pub(crate) fn composite(&self) -> Arc<super::composite::Composite> {
        Arc::new(super::composite::Composite(self.shared()))
    }
    pub(crate) fn execution(&self) -> ExecutionRuntime {
        self.native.execution()
    }
    #[cfg(test)]
    pub(crate) fn admitted_lsn(&self) -> i64 {
        let admitted = self.runtime_lower().last_admitted.load(Ordering::Acquire);
        if self.logging.role() == super::logging_replicator::ProcessingRole::Primary {
            admitted.max(self.lower_control().get_current_progress().unwrap_or(0))
        } else {
            admitted
        }
    }
    pub(super) fn runtime_lower(&self) -> Arc<RuntimeLower> {
        self.logging.runtime().expect("bound state replicator")
    }
    pub(super) fn checkpoints(&self) -> &Arc<CheckpointManager> {
        self.logging.checkpoints().expect("configured replica")
    }
    pub(super) fn log_files(&self) -> LogFiles {
        LogFiles::new(
            &self.state_manager.work_folder,
            self.identity(),
            &self.log_settings,
        )
    }

    pub(super) fn removing_state(&self) -> bool {
        self.logging.log.inner.pending_removal().is_some()
            || self.logging.replica_role() == ReplicaRole::None
    }

    pub(super) fn log_unavailable(&self) -> bool {
        self.removing_state() || self.logging.restoring.load(Ordering::Acquire)
    }

    async fn delete_local_state(&self) -> Result<()> {
        let pending = self
            .logging
            .log
            .inner
            .pending_removal()
            .ok_or(Error::InvalidInput("missing marked replica removal"))?;
        let state = self.state_manager.clone();
        let logs = self.log_files();
        tokio::task::spawn_blocking(move || {
            logs.delete(&pending.container, || {
                state.delete_work_folder(pending.files.as_ref())
            })
        })
        .await
        .map_err(|_| Error::Closed.uncertain())??;
        self.logging.log.inner.release_containers().await
    }

    // Run on a blocking worker. The plan borrows the locked log through
    // State Manager Open and logging replicator replay.
    async fn open_durable(&self, mode: OpenMode) -> Result<()> {
        let state = &self.state_manager;
        let token = super::backup_manager::RestoreToken::incomplete(state)?;
        let (container, stream) = if token.is_some() {
            let fresh = self.log_files().reset_incomplete_restore()?;
            self.open_for_callbacks();
            state.cleanup_incomplete_restore().await?;
            fresh
        } else {
            let log = self.log_files().open(&state.work_folder, mode)?;
            // A previous owner could have started restore between our first
            // token check and acquiring the exclusive log lock.
            if super::backup_manager::RestoreToken::incomplete(state)?.is_some() {
                return Err(Status::InvalidOperation.error());
            }
            log
        };
        let read_ahead = self.log_settings.read_ahead_bytes();
        let reader = PhysicalLogReader::with_read_ahead(
            container.recovered_logical_stream(stream)?,
            read_ahead,
        );
        let Recovery::Replay(plan) = reader.recover()? else {
            // Incomplete Role None still opens providers, but never resumes writes.
            self.open_for_callbacks();
            let files = state
                .resume_removal()
                .await
                .inspect_err(|_| self.abort_open())?;
            self.logging
                .log
                .inner
                .resume_removal(PendingRemoval { container, files });
            return Ok(());
        };

        let info = plan.info();
        self.logging.restore_progress(&plan)?;
        let completed = Checkpoint::recovered(&reader, info)?;
        let files = state.recover_registry(&plan)?;
        self.open_for_callbacks();
        // Abort failed callbacks before releasing either exclusive lock.
        state
            .recover_providers(&plan, !files.initialized_empty)
            .await
            .inspect_err(|_| self.abort_open())?;
        if let Some(token) = token {
            token.finish()?;
        }
        let pending_head = self
            .logging
            .perform_recovery(&plan)
            .await
            .inspect_err(|_| self.abort_open())?;

        let vector = info.vector.clone();
        let last_atomic_redo_lsn = info.last_atomic_redo_lsn;
        let complete_checkpoint = info.complete_checkpoint.is_none();
        let storage = DurableLog {
            writer: AsyncPhysicalLogWriter::resume_with_read_ahead(container, stream, read_ahead)
                .await?,
            completed,
            state_manager: state.clone(),
            files,
            checkpoints: self.checkpoints().clone(),
            vector,
            last_atomic_redo_lsn,
            pending_head,
        };
        self.logging
            .finish_recovery(storage, complete_checkpoint)
            .await
    }

    fn abort_open(&self) {
        self.logging.fence_terminal();
        self.ready.store(false, Ordering::Release);
        self.opened.store(false, Ordering::Release);
        self.state_manager.abort();
    }

    pub(crate) async fn open(&self, cancellation: Cancellation) -> Result<()> {
        let _life = self.logging.life.lock().await;
        match self.storage {
            RuntimeStorage::Memory(bytes) => self.logging.open_memory(bytes)?,
            RuntimeStorage::Ktl(mode) => {
                if self.logging.tail() != 0 {
                    return Err(Error::InvalidInput("durable open repeated"));
                }
                let replicator = self.shared();
                let result = tokio::task::spawn_blocking(move || {
                    tokio::runtime::Handle::current().block_on(replicator.open_durable(mode))
                })
                .await
                .map_err(|_| Error::Closed.uncertain())
                .flatten();
                if result.is_err() {
                    if self.opened.load(Ordering::Acquire) {
                        self.abort_open();
                    }
                    self.logging.close_cleanup_gate().await;
                }
                return result;
            }
        }
        self.open_for_callbacks();
        let result = self.state_manager.open(&self.providers, cancellation).await;
        if result.is_err() {
            self.logging.close_cleanup_gate().await;
            self.state_manager.close(Cancellation::default()).await?;
            self.opened.store(false, Ordering::Release);
        }
        result
    }
    pub(crate) async fn role(&self, role: ReplicaRole, cancellation: Cancellation) -> Result<()> {
        let _life = self.logging.life.lock().await;
        if self.logging.restoring.load(Ordering::Acquire) {
            return Err(Status::InvalidOperation.error());
        }
        self.ready.store(false, Ordering::Release);
        self.logging.fence_application();
        self.logging.operations.backups.drain().await;
        if self.terminal_started.load(Ordering::Acquire) || self.logging.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        let previous = self.logging.replica_role();
        let resume_removal = self.logging.log.inner.pending_removal().is_some();
        // Partial copy replays directly into the bootstrap log. Even without
        // a Full-copy state stage, do not expose a partially replayed registry.
        let building =
            role == ReplicaRole::IdleSecondary && matches!(self.storage, RuntimeStorage::Ktl(_));
        if (resume_removal || previous == ReplicaRole::None) && role != ReplicaRole::None {
            return Err(Status::ObjectClosed.error());
        }
        if previous == ReplicaRole::Unknown
            && role == ReplicaRole::Primary
            && matches!(self.storage, RuntimeStorage::Ktl(_))
        {
            self.logging.log.validate_recovered_primary()?;
        }
        #[cfg(test)]
        self.role_events
            .lock()
            .unwrap()
            .push(format!("start:{previous:?}->{role:?}"));
        if previous == role {
            if resume_removal {
                return Err(Status::ObjectClosed.error());
            }
            if role == ReplicaRole::None || building || self.secondary.full_copy_unfinished() {
                return Ok(());
            }
            self.logging.open_activity_gate()?;
            self.ready.store(true, Ordering::Release);
            return Ok(());
        }
        if previous == ReplicaRole::IdleSecondary && role == ReplicaRole::ActiveSecondary {
            self.secondary.wait_for_copy().await?;
            if self.secondary.full_copy_unfinished()
                && matches!(self.storage, RuntimeStorage::Ktl(_))
            {
                return Err(Status::Cancelled.error());
            }
            self.logging.set_role(role);
            let _pause = self.logging.pause_dispatch().await?;
            if let Err(error) = self.state_manager.change_role(role, cancellation).await {
                self.logging
                    .faults
                    .process_service_error(self.logging.role(), error.clone());
                return Err(error);
            }
        } else {
            self.secondary.wait_for_drain().await?;
            // LoggingReplicatorImpl.cpp:1434-1555 quiesces logical work, not
            // physical records. A prepared KTL checkpoint may need the new
            // primary's first barrier for stability and still owns its Begin.
            let demoting = previous == ReplicaRole::Primary && role == ReplicaRole::ActiveSecondary;
            let promoting = matches!(
                previous,
                ReplicaRole::IdleSecondary | ReplicaRole::ActiveSecondary
            ) && role == ReplicaRole::Primary;
            let keep_checkpoint =
                matches!(self.storage, RuntimeStorage::Ktl(_)) && (demoting || promoting);
            if !keep_checkpoint {
                self.checkpoints().stop().await;
            }
            // A recovered RemovingState is already terminal. No writer was resumed.
            if !resume_removal {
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
                    self.runtime_lower()
                        .finish_generation(&self.logging, event)
                        .await?;
                    self.logging.cleanup_pending_operations();
                } else {
                    self.runtime_lower().stop().await;
                }
            }
            self.secondary.retire();
            let _pause = self.logging.pause_dispatch().await?;
            self.logging.set_role(role);
            if !keep_checkpoint && role != ReplicaRole::None {
                self.checkpoints().resume();
            }
            if role == ReplicaRole::Primary {
                self.runtime_lower().become_primary(&self.logging)?;
            }
            if demoting {
                // V1 transfers the existing queue with an already closed copy
                // stream. Dispatch stays paused during provider ChangeRole.
                SecondaryDrainManager::start(self.shared())?;
            }
            // Native newly initialized ActiveSecondary providers pass Idle first.
            if previous == ReplicaRole::Unknown && role == ReplicaRole::ActiveSecondary {
                self.state_manager
                    .change_role(ReplicaRole::IdleSecondary, cancellation.clone())
                    .await?;
            }
            if let Err(error) = self.state_manager.change_role(role, cancellation).await {
                if role == ReplicaRole::ActiveSecondary {
                    self.logging
                        .faults
                        .process_service_error(self.logging.role(), error.clone());
                }
                return Err(error);
            }
            if role == ReplicaRole::None && matches!(self.storage, RuntimeStorage::Ktl(_)) {
                self.delete_local_state().await?;
            }
            if role == ReplicaRole::IdleSecondary
                || (previous == ReplicaRole::Unknown && role == ReplicaRole::ActiveSecondary)
            {
                SecondaryDrainManager::start(self.shared())?;
            }
        }
        if self.logging.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        if !matches!(role, ReplicaRole::None | ReplicaRole::Unknown)
            && !building
            && !self.secondary.full_copy_unfinished()
        {
            self.logging.open_activity_gate()?;
            self.ready.store(true, Ordering::Release);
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
        self.ready.store(false, Ordering::Release);
        self.logging.fence_fault();
        self.runtime_lower().fence_publication();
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
        self.logging.processing_drained().await;
        self.runtime_lower().drained().await;
        self.logging.close_cleanup_gate().await;
        self.logging.cleanup_pending_operations();
        self.close_state_manager(cancellation).await
    }
    pub(super) async fn close_state_manager(&self, cancellation: Cancellation) -> Result<()> {
        let result = self.state_manager.close(cancellation).await;
        let release = self.logging.log.inner.release_containers().await;
        self.opened.store(false, Ordering::Release);
        result.and(release)
    }
    async fn close_work(&self, cancellation: Cancellation) -> Result<()> {
        let _life = self.logging.life.lock().await;
        self.ready.store(false, Ordering::Release);
        self.logging.fence_application();
        self.logging.operations.backups.drain().await;
        let drained = self.secondary.wait_for_drain().await;
        self.checkpoints().stop().await;
        // LoggingReplicatorImpl::CloseAsync leaves RemovingState as the final record.
        let processed = if !self.opened.load(Ordering::Acquire)
            || self.removing_state()
            || (self.logging.restoring.load(Ordering::Acquire)
                && !self.logging.log.inner.has_writer())
        {
            Ok(())
        } else {
            self.runtime_lower()
                .finish_generation(&self.logging, InformationEvent::Closed)
                .await
        };
        if let Err(error) = processed {
            // No physical record was fabricated. Report failed terminal attempt
            // independently of unresolved logical processing, keeping a strong
            // owner until ACTUAL cleanup/fencing. This is not completed drain.
            let runtime = self.shared();
            drop(own(Box::pin(async move {
                let _life = runtime.logging.life.lock().await;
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
        self.logging.fence_terminal();
        self.ready.store(false, Ordering::Release);
        if self.terminal_started.swap(true, Ordering::AcqRel) {
            return self.terminal.wait().await.as_ref().clone();
        }
        let result = self.close_work(cancellation).await;
        self.terminal.complete(result.clone());
        result
    }
    pub(crate) fn abort(&self) {
        self.logging.fence_terminal();
        self.ready.store(false, Ordering::Release);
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
        Ok(self.runtime()?.logging.tail())
    }
    fn update_epoch(&self, epoch: Epoch, previous: i64, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let runtime = self.runtime()?;
            if runtime.log_unavailable() {
                return Err(Status::ObjectClosed.error());
            }
            runtime
                .logging
                .update_epoch_async(epoch, previous, runtime.native.identity().replica_id)
                .await
        })
    }
    fn on_data_loss(&self, cancellation: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async move { self.runtime()?.invoke_data_loss(cancellation).await })
    }
    fn get_copy_context(&self) -> Result<Arc<dyn fube_data::IOperationDataStream>> {
        let runtime = self.runtime()?;
        runtime.copy_context()?.into_stream()
    }
    fn get_copy_state(
        &self,
        upto: i64,
        context: Option<Arc<dyn fube_data::IOperationDataStream>>,
    ) -> Result<Arc<dyn fube_data::IOperationDataStream>> {
        let runtime = self.runtime()?;
        if runtime.log_unavailable() {
            return Err(Status::ObjectClosed.error());
        }
        Ok(CopyStream::new(&runtime, upto, context))
    }
}
