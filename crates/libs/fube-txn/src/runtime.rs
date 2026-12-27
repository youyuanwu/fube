//! Service composition over one lower replicator.
//! Native construction/lifecycle authority: TransactionalReplicator.cpp:257–459
//! and StateManager.cpp:103–179 at the crate's pinned source. This module is a
//! FUBE ADAPTATION for SDK construction, not a second control or logging engine.

use crate::{
    kernel::{state_manager::RegistrySettings, transactional_replicator::RuntimeConfig},
    Error, IDataLossHandler, IStateProvider2Factory, IStatefulServicePartition, OpenMode, Result,
    TransactionalReplicator,
};
use fube_data::{extensions::ReplicationEndpointOptions, Settings};
use fube_runtime::extensions::{CallLane, CallOrigin, ExecutionRuntime, NativeRuntimeIntegration};
use fube_runtime::IPrimaryReplicator;
use std::{future::Future, path::PathBuf, sync::Arc, time::Duration};

/// Worker supplied by the State Manager for blocking provider work, including
/// synchronous transaction admission. Standalone storage has no service runtime.
#[derive(Clone, Default)]
pub struct ProviderWorker {
    pub(crate) execution: Option<ExecutionRuntime>,
    pub(crate) removing_state: bool,
    pub(crate) completing_copy: bool,
}

impl std::fmt::Debug for ProviderWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderWorker").finish_non_exhaustive()
    }
}

impl ProviderWorker {
    /// True only for providers opened from a durable RemovingState marker.
    /// Their checkpoint files may already be partially removed.
    pub fn is_removing_state(&self) -> bool {
        self.removing_state
    }

    /// True for cold CompleteCheckpoint after copy-log promotion. The previous
    /// provider checkpoint belongs to a different log and may have a higher LSN.
    pub fn is_completing_copy(&self) -> bool {
        self.completing_copy
    }

    /// Run owned work off the caller's reactor. Hosted work remains subject
    /// to the service's admission, callback deadline and disposal supervision.
    pub async fn run<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let Some(execution) = &self.execution else {
            let runtime = tokio::runtime::Handle::current();
            return tokio::task::spawn_blocking(move || runtime.block_on(work))
                .await
                .map_err(|_| Error::Closed.uncertain())?;
        };
        // Role None can arrive under a retained native callback. Recursively
        // reserving that lane would fail before RemoveState could run.
        let permit = if execution.is_current_entry() && ExecutionRuntime::is_cleanup_entry() {
            execution
                .reserve(
                    CallLane::Provider,
                    CallOrigin::default(),
                    Duration::from_secs(30),
                    true,
                )?
                .with_deadline(execution.current_deadline()?)?
        } else {
            execution.try_reserve()?
        };
        permit.run_future(work).await
    }
}

/// Native MB-based checkpoint/truncation policy shared by memory and KTL logs.
///
/// The SF defaults derive a 25 MiB minimum from a 50 MiB checkpoint.
/// A finite log may fill before maintenance can reclaim space. The default
/// [`TransactionalReplicatorSettings`] instead uses 1 MiB thresholds with an 8 MiB log.
#[derive(Clone, Debug)]
pub struct LogSettings {
    /// SF SharedLogId. Supply together with an absolute `shared_log_path`.
    /// The default in-process logger uses a replica-local staging log.
    pub shared_log_id: Option<uuid::Uuid>,
    /// SF SharedLogPath. Replicas using the same custom container share it
    /// within this process.
    pub shared_log_path: Option<PathBuf>,
    /// SF OptimizeForLocalSSD: recover staging first, then bypass shared writes.
    pub optimize_for_local_ssd: bool,
    /// SF OptimizeLogForLowerDiskUsage: create sparse 200 GiB dedicated streams.
    pub optimize_log_for_lower_disk_usage: bool,
    /// SF MaxStreamSizeInMB. Controls dedicated allocation when sparse mode is off.
    pub max_stream_size_mb: u64,
    /// SF MaxRecordSizeInKB. At least 128 KiB and a multiple of 4.
    pub max_record_size_kb: u32,
    /// SF MaxWriteQueueDepthInKB. Validated but not forwarded by SF V2 to KTL.
    pub max_write_queue_depth_kb: u32,
    /// SF MaxMetadataSizeInKB. Validated but not forwarded by SF V2 to KTL.
    pub max_metadata_size_kb: u32,
    /// Checkpoint interval in MiB.
    pub checkpoint_mb: u64,
    /// SF TruncationInterval. Zero disables periodic checkpoints and head
    /// truncation. Nonzero intervals must fit the native millisecond timer.
    pub truncation_interval: Duration,
    /// SF CopyBatchSizeInKb. Send a log packet once its logical records
    /// exceed this threshold. Zero or a value above the replication message
    /// limit sends one record per packet.
    pub copy_batch_size_kb: u32,
    /// SF ReadAheadCacheSizeInKb for sequential KTL recovery, copy and backup
    /// reads. Zero disables read-ahead. Volatile logs ignore this setting.
    pub read_ahead_cache_size_kb: u32,
    /// Minimum retained log size in MiB. Zero derives half the checkpoint, at least 1.
    pub min_log_mb: u64,
    /// Native truncation multiplier; at least 2.
    pub truncate_factor: u64,
    /// Native writer throttle multiplier; greater than truncate_factor.
    pub throttle_factor: u64,
    /// Exclusive ceiling for an incremental chain's rounded log size in MiB.
    /// The dedicated KTL stream also bounds this limit.
    pub max_accumulated_backup_log_mb: u64,
    /// Permit a different configuration epoch if the previous epoch is still
    /// in the progress vector and its data-loss number has not changed.
    pub enable_incremental_backups_across_replicas: bool,
    /// SF EnableSecondaryCommitApplyAcknowledgement. Treat live commits as
    /// dispatch boundaries and wait for their Apply before secondary ACK.
    pub enable_secondary_commit_apply_acknowledgement: bool,
}
impl Default for LogSettings {
    fn default() -> Self {
        Self {
            shared_log_id: None,
            shared_log_path: None,
            optimize_for_local_ssd: false,
            optimize_log_for_lower_disk_usage: true,
            max_stream_size_mb: 1024,
            max_record_size_kb: 1024,
            max_write_queue_depth_kb: 0,
            max_metadata_size_kb: 4,
            checkpoint_mb: 50,
            truncation_interval: Duration::ZERO,
            copy_batch_size_kb: 64,
            read_ahead_cache_size_kb: (crate::storage::DEFAULT_READ_AHEAD / 1024) as u32,
            min_log_mb: 0,
            truncate_factor: 2,
            throttle_factor: 4,
            max_accumulated_backup_log_mb: 800,
            enable_incremental_backups_across_replicas: false,
            enable_secondary_commit_apply_acknowledgement: false,
        }
    }
}

impl LogSettings {
    pub(crate) fn read_ahead_bytes(&self) -> usize {
        // LogManager::SetSequentialAccessReadSize clamps the byte count to LONG.
        (u64::from(self.read_ahead_cache_size_kb) << 10).min(i32::MAX as u64) as usize
    }

    pub(crate) fn effective_stream_mb(&self) -> u64 {
        if self.optimize_log_for_lower_disk_usage {
            200 * 1024
        } else {
            self.max_stream_size_mb
        }
    }
}

/// Select the replica's log and state-provider persistence together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeStorage {
    /// Ordinary shared log allocation budget, 512 KiB through 16 MiB.
    ///
    /// Default: 8 MiB. Logical and physical records share it; there are no
    /// protected End, Barrier, epoch or maintenance pools.
    Memory(usize),
    /// Persisted KTL log with shared staging. `New` creates a fresh primary or idle secondary;
    /// `Existing` requires intact state and never falls back to creation.
    /// For persisted services pass the mode supplied to the replica's Open.
    Ktl(OpenMode),
}

/// V2 settings for [`TransactionalReplicator::create`].
#[derive(Clone, Debug)]
pub struct TransactionalReplicatorSettings {
    /// Defaults to an 8 MiB memory log and volatile providers.
    pub storage: RuntimeStorage,
    /// Application work directory assigned by the runtime.
    ///
    /// V2 derives the replica and provider subdirectories. Volatile replicas
    /// supply the resulting path to Initialize without creating it.
    pub work_folder: PathBuf,
    /// Defaults to 1 MiB checkpoint and minimum log, with native factors 2/4.
    /// Explicit settings are not rescaled when the allocation budget changes.
    pub log: LogSettings,
}
impl Default for TransactionalReplicatorSettings {
    fn default() -> Self {
        Self {
            storage: RuntimeStorage::Memory(8 * 1024 * 1024),
            work_folder: PathBuf::new(),
            log: LogSettings {
                checkpoint_mb: 1,
                min_log_mb: 1,
                ..LogSettings::default()
            },
        }
    }
}

/// Service construction and public composite.
///
/// Construct during the stateful replica's `open` callback with the runtime-
/// issued native binding. Retain the returned `Arc` in that service replica through
/// native Close/Abort; return [`Self::into_service_replicator`] as the canonical
/// `IPrimaryReplicator`. The composite delegates lower-first Open/role/Close/Abort
/// and owns the upper lifecycle; one normally constructed lower remains authority.
///
/// [`crate::ITransactionalReplicator`] exposes ordinary transactions and primary
/// Add/GetOrAdd/Get/Remove/enumeration using the supplied provider factory. The
/// factory constructs providers during registration, KTL recovery or replica
/// Build. No test-only provider or Host is needed
/// by an SDK consumer. Provider payload/rollback semantics remain its obligation.
///
/// Direct synchronous second/later `Transaction::add_operation` requires the
/// canonical fube execution entry (use the captured public host integration's
/// execution `try_reserve().run_owned(...)` when outside it). Its return observes actual
/// admission, not just enqueue. Async registry methods retain/resume that entry
/// internally. Observer Drop is not rollback; explicit transaction Dispose
/// releases native retained registry locks, including after read-only commit.
///
/// Persisted Build supports Full and Partial copy on fresh and reopened idle
/// secondaries. Reopened replicas also support None and false-progress copy.
/// Providers must handle `ApplyContext::SecondaryFalseProgress` for
/// discarded commits above the stable and checkpoint frontiers.
/// KTL replicas can change primary through a planned swap or surviving-quorum
/// promotion under runtime direction. Atomic/redo-only execution, managed formats, restore,
/// backup and change-handler products are explicitly unsupported.
/// This is source-derived offline integration, not executed native-binary,
/// mixed-native or collection-product qualification.
impl TransactionalReplicator {
    /// Create the callback-ready composition; application readiness awaits native
    /// Open/bootstrap/role or copy completion and native partition access.
    ///
    /// `native` must come from the registered service factory's captured native
    /// integration, not manufactured membership. `settings` are the existing
    /// lower finite queue/capture settings. The factory is mandatory, including
    /// on empty replicas. Invalid upper settings reject before lower creation.
    /// Supply the assigned application work directory. KTL creates replica
    /// files during Open, not construction. Volatile Open creates no directories.
    pub fn create(
        partition: Arc<dyn IStatefulServicePartition>,
        native: NativeRuntimeIntegration,
        endpoint: ReplicationEndpointOptions,
        settings: Settings,
        factory: Arc<dyn IStateProvider2Factory>,
        data_loss: Arc<dyn IDataLossHandler>,
        config: TransactionalReplicatorSettings,
    ) -> Result<Arc<Self>> {
        if config.work_folder.as_os_str().is_empty() {
            return Err(Error::InvalidInput("missing application work directory"));
        }
        match config.storage {
            RuntimeStorage::Memory(bytes) if !(512 * 1024..=16 * 1024 * 1024).contains(&bytes) => {
                return Err(Error::InvalidInput("invalid volatile log allocation"));
            }
            RuntimeStorage::Ktl(mode) => mode.validate()?,
            RuntimeStorage::Memory(_) => {}
        }
        Self::create_with_config(
            partition,
            native,
            endpoint,
            settings,
            RuntimeConfig {
                log_settings: config.log,
                registry: Some(RegistrySettings {
                    factory,
                    metadata: vec![],
                }),
                providers: vec![],
                work_folder: config.work_folder,
                storage: config.storage,
                data_loss,
            },
        )
    }

    /// Obtain the actual public composite common/primary control returned by
    /// service Open. No lower engine/data or execution accessor is exposed.
    pub fn replicator(&self) -> Arc<dyn IPrimaryReplicator> {
        self.composite()
    }
    /// Box the same composite for the stateful service's Open return contract.
    pub fn into_service_replicator(&self) -> Box<dyn IPrimaryReplicator> {
        Box::new((*self.composite()).clone())
    }
}
