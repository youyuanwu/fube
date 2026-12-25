//! Supported ordinary volatile service composition over one lower replicator.
//! Native construction/lifecycle authority: TransactionalReplicator.cpp:257–459
//! and StateManager.cpp:103–179 at the crate's pinned source. This module is a
//! FUBE ADAPTATION for SDK construction, not a second control or logging engine.

use crate::{
    kernel::{
        registry::RegistrySettings,
        runtime::{ReplicaRuntime, RuntimeConfig, RuntimeStorage},
    },
    Error, IDataLossHandler, IStateProvider2Factory, IStatefulServicePartition,
    ITransactionalReplicator, Result,
};
use fube_data::{extensions::ReplicationEndpointOptions, Settings};
use fube_runtime::extensions::NativeRuntimeIntegration;
use fube_runtime::IPrimaryReplicator;
use std::{path::PathBuf, sync::Arc};

/// Native MB-based checkpoint/truncation policy for the volatile log.
///
/// Explicit Rust defaults retain 50 MiB for both thresholds and factors 2/4.
/// Native SF instead derives a 25 MiB minimum from a 50 MiB checkpoint when
/// its minimum is unspecified. The finite Rust log may fill first: no checkpoint or preferential
/// admission progress is promised at allocation exhaustion. The default
/// [`VolatileRuntimeSettings`] instead uses 1 MiB thresholds with an 8 MiB log.
#[derive(Clone, Debug)]
pub struct VolatileLogSettings {
    /// Checkpoint interval in MiB (1 through 1024).
    pub checkpoint_mb: u64,
    /// Minimum retained log size in MiB (1 through 1024).
    pub min_log_mb: u64,
    /// Native truncation multiplier; at least 2.
    pub truncate_factor: u64,
    /// Native writer throttle multiplier; greater than truncate_factor.
    pub throttle_factor: u64,
}
impl Default for VolatileLogSettings {
    fn default() -> Self {
        Self {
            checkpoint_mb: 50,
            min_log_mb: 50,
            truncate_factor: 2,
            throttle_factor: 4,
        }
    }
}

/// Explicit Rust allocation/profile settings, not native allocator equivalence.
#[derive(Clone, Debug)]
pub struct VolatileRuntimeSettings {
    /// Ordinary shared log allocation budget, 512 KiB through 16 MiB.
    ///
    /// Default: 8 MiB. Logical and physical records share it; there are no
    /// protected End, Barrier, epoch or maintenance pools.
    pub memory_bytes: usize,
    /// Provider Initialize work-folder root; this runtime does not persist a log.
    ///
    /// The host must provide a suitable per-replica location for its provider.
    pub work_folder: PathBuf,
    /// Defaults to 1 MiB checkpoint and minimum log, with native factors 2/4.
    /// Explicit settings are not rescaled when the allocation budget changes.
    pub log: VolatileLogSettings,
}
impl Default for VolatileRuntimeSettings {
    fn default() -> Self {
        Self {
            memory_bytes: 8 * 1024 * 1024,
            work_folder: PathBuf::new(),
            log: VolatileLogSettings {
                checkpoint_mb: 1,
                min_log_mb: 1,
                ..VolatileLogSettings::default()
            },
        }
    }
}

/// Volatile transactional service owner and its public composite.
///
/// Construct during the stateful replica's `open` callback with the runtime-
/// issued native binding. Retain this owner in that service replica through
/// native Close/Abort; return [`Self::into_service_replicator`] as the canonical
/// `IPrimaryReplicator`. The composite delegates lower-first Open/role/Close/Abort
/// and owns the upper lifecycle; one normally constructed lower remains authority.
///
/// [`Self::transactional_replicator`] exposes ordinary transactions and primary
/// Add/GetOrAdd/Get/Remove/enumeration using the supplied provider factory. The
/// initial registry is empty; normal null-context Full Build constructs copied
/// providers through that same factory. No test-only provider or Host is needed
/// by an SDK consumer. Provider payload/rollback semantics remain its obligation.
///
/// Direct synchronous second/later `Transaction::add_operation` requires the
/// canonical fube execution entry (use the captured public host integration's
/// execution `try_reserve().run_owned(...)` when outside it). Its return observes actual
/// admission, not just enqueue. Async registry methods retain/resume that entry
/// internally. Observer Drop is not rollback; explicit transaction Dispose
/// releases native retained registry locks, including after read-only commit.
///
/// Atomic/redo-only execution, managed/false-progress formats, persisted recovery,
/// restore, backup and change-handler products are explicitly unsupported.
/// This is source-derived offline integration, not executed native-binary,
/// mixed-native or collection-product qualification.
#[derive(Clone)]
pub struct VolatileTransactionalReplicator {
    runtime: Arc<ReplicaRuntime>,
}
impl VolatileTransactionalReplicator {
    /// Create the callback-ready composition; application readiness awaits native
    /// Open/bootstrap/role or copy completion and native partition access.
    ///
    /// `native` must come from the registered service factory's captured native
    /// integration, not manufactured membership. `settings` are the existing
    /// lower finite queue/capture settings. The factory is mandatory, including
    /// on empty replicas. Invalid upper settings reject before lower creation.
    /// An empty work-folder root is invalid; the runtime does not create directories.
    pub fn create(
        partition: Arc<dyn IStatefulServicePartition>,
        native: NativeRuntimeIntegration,
        endpoint: ReplicationEndpointOptions,
        settings: Settings,
        factory: Arc<dyn IStateProvider2Factory>,
        data_loss: Arc<dyn IDataLossHandler>,
        config: VolatileRuntimeSettings,
    ) -> Result<Self> {
        if !(512 * 1024..=16 * 1024 * 1024).contains(&config.memory_bytes)
            || config.work_folder.as_os_str().is_empty()
        {
            return Err(Error::InvalidInput(
                "invalid volatile runtime allocation/work folder",
            ));
        }
        Ok(Self {
            runtime: ReplicaRuntime::create(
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
                    storage: RuntimeStorage::Memory(config.memory_bytes),
                    data_loss,
                },
            )?,
        })
    }

    /// Obtain the existing transaction/provider registry facade.
    ///
    /// Retain the service owner as documented above; this handle alone does not
    /// replace its native lifecycle ownership or grant partition access.
    pub fn transactional_replicator(&self) -> Arc<dyn ITransactionalReplicator> {
        self.runtime.owner.clone()
    }

    /// Obtain the actual public composite common/primary control returned by
    /// service Open. No lower engine/data or execution accessor is exposed.
    pub fn replicator(&self) -> Arc<dyn IPrimaryReplicator> {
        self.runtime.composite()
    }
    /// Box the same composite for the stateful service's Open return contract.
    pub fn into_service_replicator(&self) -> Box<dyn IPrimaryReplicator> {
        Box::new((*self.runtime.composite()).clone())
    }
}
