// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source-guided: Service Fabric Reliability/Replication/{ReplicaManager,
// SecondaryReplicationReceiver,ReplicationSession,CopySender,OperationQueue}
// at 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Owned volatile, explicit-service-ACK classic replication.
//!
//! Only the native [`IPrimaryReplicator`] controls select roles and membership. A
//! listener, a role, a receipt, and an application ACK are different facts.
//! Loopback tests of this module are not native interoperability qualification.
//!
//! The primary service owns its local mutation and must apply an admitted
//! sequence before publishing its result. Like native classic replication, the
//! primary's local membership vote is not a secondary-stream ACK. Partition
//! write-access checks run independently at submit and assignment; application
//! lifetime/read-access checks remain independently required.
//!
//! One joined owner thread supervises one epoch/data-loss callback, at most 64
//! copy enumerations, and at most 64 operation captures across both streams.
//! Replication, pending writes and incoming/outgoing copy share one finite data
//! budget (1024 operations / 16 MiB by default, including application captures).
//! Until incoming copy completes, other data admission leaves one operation and
//! the largest budget-fitting copy item free. Small budgets can therefore reject
//! all staged replication; the sender must retry after copy. Primary writes also
//! leave that byte headroom for future outgoing copy when it is smaller than the
//! byte budget, and one operation while enumeration is unfinished. Build admission
//! atomically checks that existing ownership (including queued submits) leaves a
//! full enumeration slot, or returns ResourceLimit before installing the build.
//! When the copy reservation fills the entire byte budget, writes are allowed
//! without a build, but rejected before LSN assignment during unfinished copy;
//! occupied-budget builds must be retried after ownership drains, not left stuck.
//! Control admission and the transport's bounded frame budget are separate.
//! Callback futures are aborted and actually
//! joined before transport disposal. Uncooperative synchronous user code or
//! destructors are enrolled in the runtime's independent fatal watchdog by
//! [`Engine::bind_hosted`]. Standalone test-only `Engine::bind` callers must supply
//! their own blocking fence; a Tokio timeout cannot fence a blocked executor.
//! This is the volatile legacy-null-EOS, trusted clear-TCP profile, not durable
//! storage, persisted copy context, an election system, or a native qualification.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc as std_mpsc, Arc, Mutex, Weak,
    },
    thread::{self, JoinHandle},
};

use fube_core::hosting::{
    CallLane, CallOrigin, DisposalBatch, DisposalTracker, EpochDomains, ExecutionRuntime,
};
use fube_core::hosting::{
    CommandCleanup, DeferredCleanup, DisposalReceipt, OwnedDisposition, TerminalPermit,
};
use fube_core::hosting::{OwnedCall, OwnedCallPermit};
#[path = "engine_binding.rs"]
mod binding;
use crate::hosting::{
    Configuration as ReplicaSetConfiguration, HostServices, MutationCheck,
    PreWrite as NativePreWrite, Progress as ReplicationProgress, Removal as ReplicaRemoval,
    Replica as ReplicaInformation, StableFacts,
};
use fube_core::{
    ApiFuture as ServiceFuture, IPrimaryReplicator, IReplicator,
    ReplicaInformation as SdkReplicaInformation, ReplicaSetConfig,
    ReplicaSetQuorumMode as CatchUpMode,
};
use serde::{ser::SerializeStruct, Serialize, Serializer};
use tokio::{
    sync::{broadcast, mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::{interval, timeout, Instant, MissedTickBehavior},
};

use crate::extensions::{ReplayCheckpointProvider, ReplayOperation};
use crate::{
    queue::OperationQueue,
    quorum::{configuration_progress, ConfigurationProgress, PeerProgress},
    replicator_state::{ReplicatorState, RoleTransition, Shutdown},
    transport::{Incoming, PeerTransport, SourceTarget},
    wire::{Actor, Body, Endpoint, NativeOperationKind, Packet, WireOperation},
    Acknowledgment, Cancellation, Epoch, Error, IOperationDataStream, IStateProvider, Operation,
    OperationData, OperationStream, Progress, ReplicaRole, Result, Settings,
};

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;

/// Diagnostic boundaries, never an independent grant of native write access.
#[derive(Clone, Debug)]
pub struct EngineSnapshot {
    state: ReplicatorState,
    pub(crate) queue_initialized: bool,
    pub role: ReplicaRole,
    pub epoch: Option<Epoch>,
    pub progress: Progress,
    pub copy_done: bool,
    pub ready: bool,
    pub closed: bool,
    pub fault: Option<String>,
    pub provider_callbacks: usize,
    pub dispatched_unacknowledged: usize,
    pub operation_captures: usize,
    pub owned_operations: usize,
    pub owned_bytes: usize,
    pub peers: Vec<PeerSnapshot>,
    pub observed_primary: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PeerSnapshot {
    pub replica: i64,
    pub incarnation: String,
    pub address: String,
    pub received: i64,
    pub applied: i64,
    pub maximum_sent: i64,
    pub copy_received: i64,
    pub copy_applied: i64,
    pub copy_horizon: Option<i64>,
    pub copy_finish: Option<i64>,
    pub configured: bool,
    pub building: bool,
    pub cleanup_required: bool,
    /// Runtime-issued initial sender prefix, represented by receive/apply/highest
    /// and usable for CC catch-up, never an ACK for newly assigned beyond-prefix work.
    pub native_catchup_prefix: i64,
}

impl Serialize for EngineSnapshot {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut out = serializer.serialize_struct("EngineSnapshot", 14)?;
        out.serialize_field("role", &format!("{:?}", self.role))?;
        out.serialize_field(
            "epoch",
            &self.epoch.map(
                |e| serde_json::json!({"data_loss_number": e.data_loss_number, "configuration_number": e.configuration_number}),
            ),
        )?;
        out.serialize_field("progress", &self.progress)?;
        out.serialize_field("copy_done", &self.copy_done)?;
        out.serialize_field("ready", &self.ready)?;
        out.serialize_field("closed", &self.closed)?;
        out.serialize_field("fault", &self.fault)?;
        out.serialize_field("provider_callbacks", &self.provider_callbacks)?;
        out.serialize_field("dispatched_unacknowledged", &self.dispatched_unacknowledged)?;
        out.serialize_field("operation_captures", &self.operation_captures)?;
        out.serialize_field("owned_operations", &self.owned_operations)?;
        out.serialize_field("owned_bytes", &self.owned_bytes)?;
        out.serialize_field("peers", &self.peers)?;
        out.serialize_field("observed_primary", &self.observed_primary)?;
        out.end()
    }
}

/// An admitted write. Dropping this handle cannot undo admission.
pub struct Replication {
    pub sequence: i64,
    pub(crate) completion: watch::Receiver<Option<Result<i64>>>,
}

impl Replication {
    /// Canceling this wait is ambiguous: the admitted write remains owned.
    #[cfg(any(test, feature = "test-hooks"))]
    pub async fn wait(&mut self, cancellation: Cancellation) -> Result<i64> {
        loop {
            if let Some(result) = self.completion.borrow_and_update().clone() {
                return result;
            }
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(Error::new(fube_core::ErrorKind::Canceled, "replication completion wait canceled").uncertain()),
                result = self.completion.changed() => result.map_err(|_| Error::Closed)?,
            }
        }
    }
}

struct Budget {
    operations: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

struct Charge {
    _operation: OwnedSemaphorePermit,
    bytes: OwnedSemaphorePermit,
}

impl Budget {
    fn acquire(&self, bytes: usize) -> Result<Charge> {
        self.acquire_reserved(bytes, 0, 0)
    }

    fn acquire_data(&self, bytes: usize, settings: &Settings, copying: bool) -> Result<Charge> {
        if copying {
            self.acquire_reserved(bytes, 1, maximum_copy_bytes(settings))
        } else {
            self.acquire(bytes)
        }
    }

    fn acquire_reserved(
        &self,
        bytes: usize,
        reserved_operations: u32,
        reserved_bytes: usize,
    ) -> Result<Charge> {
        // Acquire the payload AND its headroom before releasing the headroom.
        // Checking available_permits first would race concurrent admissions.
        let mut operations = self
            .operations
            .clone()
            .try_acquire_many_owned(1 + reserved_operations)
            .map_err(|_| Error::ResourceLimit("engine operation budget"))?;
        let mut byte_permits = self
            .bytes
            .clone()
            .try_acquire_many_owned(
                bytes
                    .checked_add(reserved_bytes)
                    .ok_or(Error::ResourceLimit("engine byte budget"))?
                    .try_into()
                    .map_err(|_| Error::ResourceLimit("engine byte budget"))?,
            )
            .map_err(|_| Error::ResourceLimit("engine byte budget"))?;
        Ok(Charge {
            _operation: operations.split(1).unwrap(),
            bytes: byte_permits.split(bytes).unwrap(),
        })
    }
}

fn maximum_copy_bytes(settings: &Settings) -> usize {
    (settings.operation_bytes
        + settings.operation_segments * std::mem::size_of::<Arc<[u8]>>()
        + 128)
        .min(settings.queue_bytes)
}

pub struct Shared {
    partition: Mutex<Option<Arc<crate::supervised::OwnedPartition>>>,
    prequeue_calls: Mutex<Vec<OwnedCall<()>>>,
    prequeue_changed: tokio::sync::Notify,
    #[cfg(test)]
    ingress_pause: Mutex<Option<(std_mpsc::SyncSender<()>, std_mpsc::Receiver<()>)>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub initial_coalesced_primary: Mutex<Option<std_mpsc::SyncSender<()>>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub initial_publication_pause:
        Mutex<Option<(std_mpsc::SyncSender<()>, std_mpsc::Receiver<()>)>>,
    secondary_progress_fault: AtomicBool,
    pub initial_progress: Mutex<Option<i64>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub write_deadline: Mutex<Option<std::time::Instant>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub write_now: Mutex<Option<std::time::Instant>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub write_prelock: Mutex<Option<std_mpsc::SyncSender<()>>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub write_prelock_pause: Mutex<Option<(std_mpsc::SyncSender<()>, std_mpsc::Receiver<()>)>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub write_reply_pause: Mutex<Option<(std_mpsc::SyncSender<()>, std_mpsc::Receiver<()>)>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub write_assignment_pause: Mutex<Option<(std_mpsc::SyncSender<()>, std_mpsc::Receiver<()>)>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub command_enqueued: Mutex<Option<std_mpsc::SyncSender<()>>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub epoch_entries: std::sync::atomic::AtomicUsize,
    streams: Mutex<StreamViews>,
    #[cfg(test)]
    copy_job_pause: Mutex<Option<(std_mpsc::SyncSender<()>, std_mpsc::Receiver<()>)>>,
    events: broadcast::Sender<crate::extensions::ReplicationEvent>,
    pub admission: Mutex<()>,
    pub stopped: AtomicBool,
    revision: AtomicU64,
    snapshot: Mutex<EngineSnapshot>,
    budget: Budget,
    callbacks: Arc<Semaphore>,
    execution: ExecutionRuntime,
    disposal: DisposalTracker,
    engine_id: u64,
    generation: u64,
    shutdown_cleanup: Mutex<(bool, Option<DeferredCleanup>)>,
}

#[cfg(test)]
trait FixtureControl: Send + Sync {
    fn execution(&self) -> Result<Option<ExecutionRuntime>> {
        Ok(None)
    }
    fn observe(&self) -> Result<StableFacts>;
    fn prewrite(&self) -> Result<Option<NativePreWrite>> {
        Ok(None)
    }
    fn report_fault(&self, fault: fube_core::FaultType) -> ServiceFuture<'_, ()>;
}

#[derive(Clone)]
pub(crate) struct StreamViews {
    pub(crate) replication: Arc<OperationStream>,
    pub(crate) copy: Arc<OperationStream>,
}
impl StreamViews {
    fn shutdown(&self) {
        self.replication.shutdown();
        self.copy.shutdown();
    }
}

impl NativePreWrite {
    fn matches(
        self,
        current: &ReplicaSetConfiguration,
        previous: Option<&ReplicaSetConfiguration>,
    ) -> bool {
        self.current == current.epoch.primary()
            && previous
                .filter(|pc| pc.write_quorum != 0)
                .is_none_or(|pc| self.previous == pc.epoch.primary())
    }
}

/// The last engine owner synchronously stops admission, drains buffered service
/// operations, joins callbacks/the engine thread, then joins peer transport.
/// Captures already published to application code stay charged until dropped.
pub struct Engine {
    self_weak: Weak<Engine>,
    endpoint: Endpoint,
    settings: Settings,
    commands: mpsc::Sender<AuthorizedCommand>,
    writes: mpsc::Sender<Submit>,
    stop: watch::Sender<Option<ReplicatorState>>,
    pub shared: Arc<Shared>,
    thread: Mutex<Option<JoinHandle<()>>>,
    transport: PeerTransport,
    terminal: Mutex<Option<TerminalPermit>>,
    owner_done: Mutex<Option<std_mpsc::Receiver<Result<()>>>>,
    disposal_done: Mutex<Option<DisposalReceipt>>,
    host: Option<HostServices>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub scalar_progress_reads: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    fixture_control: Option<Arc<dyn FixtureControl>>,
    owns_execution: bool,
}

impl Engine {
    /// Bind an SF-activated replica and enroll every provider callback,
    /// enumeration and owned capture disposal in the runtime's existing fence.
    /// Called by the replication factory after the runtime validates construction.
    ///
    /// Call from the runtime-owned service Open callback: the enclosing runtime
    /// guard also supervises rejected argument destruction/initialization errors.
    /// Accounting does not grant application access or authorize late results.
    /// The host projects pre-write-revoke metadata separately from an actual
    /// epoch change; the lower has no access to the host's status or proof.
    /// Terminal engine faults report a native transient fault through this same
    /// generation; normal Close/Abort do not. Delivery is not a replacement ack.
    #[allow(clippy::too_many_arguments)]
    pub fn bind_hosted(
        partition: std::sync::Arc<dyn fube_core::IStatefulServicePartition>,
        actor: Actor,
        address: &str,
        advertised_ip: Option<std::net::IpAddr>,
        provider: Arc<dyn IStateProvider>,
        replay: Option<Arc<dyn ReplayCheckpointProvider>>,
        settings: Settings,
        capabilities: crate::extensions::StateProviderCapabilities,
        host: HostServices,
    ) -> Result<Arc<Self>> {
        settings.validate()?;
        host.validity.validate()?;
        Self::bind_integrated(
            actor,
            address,
            advertised_ip,
            provider,
            replay,
            settings,
            Some(host),
            capabilities,
            Some(partition),
            #[cfg(test)]
            None,
        )
    }

    /// Standalone binding for internal source/algorithm fixtures. This is not a
    /// standalone SF primary-control authority: canonical configuration, Build
    /// and removal require runtime/partition-issued native context and fail
    /// explicitly without it. Use the runtime factory helper for supported controls.
    /// The caller is responsible for a blocking callback/destructor fence:
    /// Tokio deadlines alone cannot supervise synchronous provider code.
    /// Activated construction instead uses [`Self::bind_hosted`].
    #[cfg(test)]
    pub fn bind(
        actor: Actor,
        address: &str,
        provider: Arc<dyn IStateProvider>,
        settings: Settings,
    ) -> Result<Arc<Self>> {
        Self::bind_with_native_control(actor, address, provider, settings, None)
    }

    #[cfg(test)]
    fn bind_with_native_control(
        actor: Actor,
        address: &str,
        provider: Arc<dyn IStateProvider>,
        settings: Settings,
        native_control: Option<Arc<dyn FixtureControl>>,
    ) -> Result<Arc<Self>> {
        Self::bind_with_capabilities(
            actor,
            address,
            provider,
            None,
            settings,
            native_control,
            crate::extensions::StateProviderCapabilities::default(),
        )
    }

    #[cfg(test)]
    fn bind_with_capabilities(
        actor: Actor,
        address: &str,
        provider: Arc<dyn IStateProvider>,
        replay: Option<Arc<dyn ReplayCheckpointProvider>>,
        settings: Settings,
        native_control: Option<Arc<dyn FixtureControl>>,
        capabilities: crate::extensions::StateProviderCapabilities,
    ) -> Result<Arc<Self>> {
        Self::bind_integrated(
            actor,
            address,
            None,
            provider,
            replay,
            settings,
            None,
            capabilities,
            None,
            native_control,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn bind_integrated(
        actor: Actor,
        address: &str,
        advertised_ip: Option<std::net::IpAddr>,
        provider: Arc<dyn IStateProvider>,
        replay: Option<Arc<dyn ReplayCheckpointProvider>>,
        settings: Settings,
        host: Option<HostServices>,
        capabilities: crate::extensions::StateProviderCapabilities,
        partition: Option<Arc<dyn fube_core::IStatefulServicePartition>>,
        #[cfg(test)] fixture_control: Option<Arc<dyn FixtureControl>>,
    ) -> Result<Arc<Self>> {
        settings.validate()?;
        let supplied_execution = host.as_ref().map(|host| host.execution.clone());
        #[cfg(test)]
        let supplied_execution = supplied_execution.or(fixture_control
            .as_ref()
            .map(|view| view.execution())
            .transpose()?
            .flatten());
        let owns_execution = supplied_execution.is_none();
        let execution = match supplied_execution {
            Some(runtime) => runtime,
            None => ExecutionRuntime::standalone(tokio::runtime::Handle::current())?,
        };
        let disposal = DisposalTracker::default();
        static NEXT_ENGINE: AtomicU64 = AtomicU64::new(1);
        let engine_id = NEXT_ENGINE
            .try_update(Ordering::AcqRel, Ordering::Acquire, |id| id.checked_add(1))
            .map_err(|_| Error::ResourceLimit("engine execution identities"))?;
        let origin = CallOrigin {
            engine: engine_id,
            session: 0,
            generation: host.as_ref().map_or(1, |host| host.generation),
        };
        let terminal = execution.reserve_terminal(origin)?;
        let initial_permit = if host.is_some() {
            None
        } else {
            Some(execution.reserve(CallLane::Provider, origin, settings.callback_timeout, false)?)
        };
        let deferred = host.is_some();
        let construction = if execution.is_current_entry() {
            None
        } else {
            Some(execution.reserve(
                CallLane::Native,
                origin,
                std::time::Duration::from_secs(30),
                true,
            )?)
        };
        struct ConstructionGuard {
            receipt: Option<DisposalReceipt>,
            execution: ExecutionRuntime,
            committed: bool,
        }
        impl Drop for ConstructionGuard {
            fn drop(&mut self) {
                if !self.committed {
                    if let Some(receipt) = &self.receipt {
                        if !ExecutionRuntime::in_owned_entry() || receipt.wait_blocking().is_err() {
                            self.execution.retire();
                        }
                    }
                }
            }
        }
        let mut construction_guard = ConstructionGuard {
            receipt: None,
            execution: execution.clone(),
            committed: false,
        };
        let provider = Arc::new(crate::supervised::OwnedProvider::new(
            execution.clone(),
            provider,
            replay,
            settings.connections,
            disposal.clone(),
            origin,
            construction.as_ref(),
        )?);
        construction_guard.receipt = Some(provider.disposal_receipt());
        let provider_publication = provider.publication();
        let partition = partition
            .map(|partition| {
                crate::supervised::OwnedPartition::new(
                    &execution,
                    partition,
                    &disposal,
                    origin,
                    construction.as_ref(),
                )
                .map(Arc::new)
            })
            .transpose()?;
        let partition_publication = partition.as_ref().map(|partition| partition.publication());
        let (transport, incoming) =
            PeerTransport::bind_with_advertised_ip(address, advertised_ip, settings.clone())?;
        let endpoint = Endpoint {
            actor,
            address: transport.address().to_owned(),
            // EndOpen's public address always includes the transport suffix,
            // even when empty. Native ReplicaInformation.cpp requires the
            // second ';' before splitting transport ID from the actor endpoint.
            transport_id: Some(String::new()),
        };
        endpoint.to_string().parse::<Endpoint>()?;
        let (commands, command_rx) = mpsc::channel(settings.control_messages);
        let (writes, write_rx) = mpsc::channel(settings.queue_operations);
        let (ack_tx, ack_rx) = mpsc::channel(settings.provider_operations);
        let (replication_tx, replication_rx) = mpsc::channel(settings.provider_operations);
        let (copy_tx, copy_rx) = mpsc::channel(settings.provider_operations);
        let replication = Arc::new(OperationStream::new(replication_rx));
        let copy = Arc::new(OperationStream::new(copy_rx));
        let (stop, stop_rx) = watch::channel(None);
        let shared = Arc::new(Shared {
            partition: Mutex::new(partition),
            prequeue_calls: Mutex::new(Vec::new()),
            prequeue_changed: tokio::sync::Notify::new(),
            #[cfg(any(test, feature = "test-hooks"))]
            initial_coalesced_primary: Mutex::new(None),
            #[cfg(test)]
            ingress_pause: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            initial_publication_pause: Mutex::new(None),
            secondary_progress_fault: AtomicBool::new(false),
            initial_progress: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_deadline: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_now: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_prelock: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_prelock_pause: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_reply_pause: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_assignment_pause: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            command_enqueued: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            epoch_entries: std::sync::atomic::AtomicUsize::new(0),
            streams: Mutex::new(StreamViews { replication, copy }),
            #[cfg(test)]
            copy_job_pause: Mutex::new(None),
            events: broadcast::channel(64).0,
            admission: Mutex::new(()),
            stopped: AtomicBool::new(false),
            revision: AtomicU64::new(1),
            snapshot: Mutex::new(EngineSnapshot {
                state: ReplicatorState::new(),
                queue_initialized: false,
                role: ReplicaRole::Unknown,
                epoch: None,
                progress: Progress::default(),
                copy_done: false,
                ready: false,
                closed: false,
                fault: None,
                provider_callbacks: 0,
                dispatched_unacknowledged: 0,
                operation_captures: 0,
                owned_operations: 0,
                owned_bytes: 0,
                peers: Vec::new(),
                observed_primary: None,
            }),
            budget: Budget {
                operations: Arc::new(Semaphore::new(settings.queue_operations)),
                bytes: Arc::new(Semaphore::new(settings.queue_bytes)),
            },
            callbacks: Arc::new(Semaphore::new(settings.provider_operations)),
            execution: execution.clone(),
            disposal,
            engine_id,
            generation: origin.generation,
            shutdown_cleanup: Mutex::new((false, None)),
        });
        let state_shared = shared.clone();
        let state_endpoint = endpoint.clone();
        let state_transport = transport.clone();
        let state_settings = settings.clone();
        let state_streams = shared.clone();
        let state_host = host.clone();
        #[cfg(test)]
        let state_fixture_control = fixture_control.clone();
        let (ready, readiness) = std_mpsc::sync_channel(1);
        let (done, done_rx) = std_mpsc::sync_channel(1);
        let thread = thread::Builder::new()
            .name("fube-engine".into())
            .spawn(move || {
                struct Done(Option<std_mpsc::SyncSender<Result<()>>>, Result<()>);
                impl Drop for Done {
                    fn drop(&mut self) {
                        if let Some(done) = self.0.take() {
                            let _ = done.send(self.1.clone());
                        }
                    }
                }
                let mut done = Done(
                    Some(done),
                    Err(Error::Protocol("owner terminated before disposal")),
                );
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = ready.send(Err(Error::Io(error.into())));
                        return;
                    }
                };
                let outcome = runtime.block_on(async move {
                    // Spawn also supervises a synchronous progress callback panic.
                    let initial = if deferred {
                        OperationQueue::deferred(state_settings.clone())
                    } else {
                        let initial_provider = provider.clone();
                        let mut initial = initial_permit
                            .expect("standalone initial callback")
                            .run_owned(move || {
                                initial_provider.get_last_committed_sequence_number()
                            });
                        let initial =
                            match timeout(state_settings.callback_timeout, &mut initial).await {
                                Ok(result) => result,
                                Err(_) => {
                                    initial.cancel_and_wait().await;
                                    Err(Error::Timeout)
                                }
                            };
                        initial.and_then(|n| OperationQueue::new(state_settings.clone(), n))
                    };
                    let initial = match initial {
                        Ok(initial) => initial,
                        Err(error) => {
                            let capture = state_shared.disposal.capture();
                            drop(provider);
                            let error = capture.finish().wait().await.err().unwrap_or(error);
                            let _ = ready.send(Err(error.clone()));
                            return Err(error);
                        }
                    };
                    let mut owner = Owner::new(
                        state_endpoint,
                        state_transport,
                        provider,
                        state_settings,
                        state_shared,
                        initial,
                        ack_tx,
                        replication_tx,
                        copy_tx,
                        state_host,
                        capabilities,
                        #[cfg(test)]
                        state_fixture_control,
                    );
                    // Standalone algorithm fixtures bind with an initialized
                    // queue. Hosted replicas enter Opened only on SDK Open.
                    if !deferred {
                        owner.state.open()?;
                    }
                    owner.publish();
                    let outcome = if ready.send(Ok(())).is_ok() {
                        owner
                            .run(incoming, command_rx, write_rx, ack_rx, stop_rx)
                            .await
                    } else {
                        owner.dispose_provider_resources().await
                    };
                    state_streams.streams.lock().unwrap().shutdown();
                    outcome
                });
                drop(runtime);
                done.1 = outcome;
            })?;
        if let Err(error) = readiness.recv().unwrap_or(Err(Error::Closed)) {
            if host.is_some() {
                let mut terminal = terminal;
                let record = terminal.begin()?;
                let receipt = record.run(move || {
                    let disposed = done_rx.recv().unwrap_or(Err(Error::Closed));
                    let joined = thread
                        .join()
                        .map_err(|_| Error::Protocol("constructor owner panicked"));
                    let peers = transport.shutdown_checked();
                    disposed.and(joined).and(peers)
                });
                if receipt.wait_blocking().is_err() {
                    execution.retire();
                }
            } else {
                // Standalone's existing synchronous constructor is called on a
                // caller-owned blocking entry; it is not an SDK async bridge.
                let joined = thread.join();
                let peers = transport.shutdown_checked();
                if joined.is_err() || peers.is_err() {
                    execution.retire();
                }
            }
            return Err(error);
        }
        let engine = Arc::new_cyclic(|self_weak| Self {
            self_weak: self_weak.clone(),
            endpoint,
            settings,
            commands,
            writes,
            stop,
            shared,
            thread: Mutex::new(Some(thread)),
            transport,
            terminal: Mutex::new(Some(terminal)),
            owner_done: Mutex::new(Some(done_rx)),
            disposal_done: Mutex::new(None),
            host,
            #[cfg(any(test, feature = "test-hooks"))]
            scalar_progress_reads: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            fixture_control,
            owns_execution,
        });
        provider_publication.accept()?;
        if let Some(publication) = partition_publication {
            publication.accept()?;
        }
        construction_guard.committed = true;
        Ok(engine)
    }

    #[cfg(test)]
    fn native_prewrite(&self) -> Result<Option<NativePreWrite>> {
        // Capture the runtime-owned view before entering the owner queue and
        // without holding engine locks (the runtime has its own status lock).
        self.fixture_control
            .as_ref()
            .map_or(Ok(None), |view| view.prewrite())
    }

    pub fn endpoint(&self) -> Endpoint {
        self.endpoint.clone()
    }
    /// Explicit non-SDK execution capability for scheduling a canonical
    /// synchronous control from application-owned async code.
    pub fn execution_runtime(&self) -> ExecutionRuntime {
        self.shared.execution.clone()
    }

    /// Bounded transport observations for the qualification fixture, not authority.
    #[cfg(feature = "qualification")]
    pub fn qualification_transport_snapshot(&self) -> serde_json::Value {
        self.transport.diagnostics()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn replication_stream(&self) -> Arc<OperationStream> {
        self.shared.streams.lock().unwrap().replication.clone()
    }
    pub(crate) fn secondary_streams(&self) -> Result<StreamViews> {
        let snapshot = self.shared.snapshot.lock().unwrap();
        self.check()?;
        if !snapshot.state.has_secondary() {
            return Err(Error::Closed);
        }
        Ok(self.shared.streams.lock().unwrap().clone())
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn copy_stream(&self) -> Arc<OperationStream> {
        self.shared.streams.lock().unwrap().copy.clone()
    }

    pub fn snapshot(&self) -> EngineSnapshot {
        let mut snapshot = self.shared.snapshot.lock().unwrap().clone();
        snapshot.closed |= self.shared.stopped.load(Ordering::Acquire);
        snapshot.ready &= !snapshot.closed;
        snapshot.operation_captures =
            self.settings.provider_operations - self.shared.callbacks.available_permits();
        snapshot.owned_operations =
            self.settings.queue_operations - self.shared.budget.operations.available_permits();
        snapshot.owned_bytes =
            self.settings.queue_bytes - self.shared.budget.bytes.available_permits();
        snapshot
    }

    pub(crate) fn subscribe_events(
        &self,
    ) -> broadcast::Receiver<crate::extensions::ReplicationEvent> {
        self.shared.events.subscribe()
    }

    /// Test-fixture-only invalid/obsolete peer traffic on existing connections.
    /// Destinations are restricted to native-selected current engine sessions;
    /// this never changes membership, epochs, roles, queues or progress.
    /// Waits for exact socket write/flush outside the owner; not peer parsing.
    #[cfg(feature = "qualification")]
    pub fn qualification_probe(
        &self,
        kind: &str,
        target: Option<i64>,
    ) -> ServiceFuture<'_, serde_json::Value> {
        let kind = ProbeKind::from(kind);
        Box::pin(async move {
            if kind.as_str().len() > 32 {
                return Err(Error::InvalidInput("probe kind bound"));
            }
            timeout(self.settings.callback_timeout, async {
                let (mut evidence, completion) = self
                    .request(|reply| Command::Probe {
                        kind,
                        target,
                        reply,
                    })
                    .await?;
                let receipt = completion.await.map_err(|_| Error::Closed)?;
                self.check()?;
                evidence["delivery"] = receipt.evidence();
                Ok(evidence)
            })
            .await
            .map_err(|_| Error::Timeout)?
        })
    }

    /// Admit without conflating acceptance with quorum completion. The primary
    /// service applies the returned sequence locally before waiting/publishing.
    /// Permanent sizing/headroom rejection and transient queue fullness reject
    /// before assigning an LSN. Queued submits are charged before build admission.
    pub fn submit(
        &self,
        data: OperationData,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, Replication> {
        self.submit_owned(None, data, cancellation)
    }

    /// Admit only in this exact primary epoch. Providers that carry an original
    /// epoch in their opaque payload must not stamp a different admission epoch.
    pub fn submit_in_epoch(
        &self,
        expected_epoch: Epoch,
        data: OperationData,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, Replication> {
        self.submit_owned(Some(expected_epoch), data, cancellation)
    }

    fn submit_owned(
        &self,
        expected_epoch: Option<Epoch>,
        data: OperationData,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, Replication> {
        Box::pin(async move {
            ExecutionRuntime::reject_engine_reentry(self.shared.engine_id)?;
            self.check()?;
            let mut deadline = std::time::Instant::now() + self.settings.callback_timeout;
            let mut input = Some((data, cancellation));
            let (reply, result) = oneshot::channel();
            let mut reply = Some(Reply::from(reply));
            let starts = {
                // Enrollment and capture transfer share Stop's boundary. The
                // start gate keeps all user code outside producer admission.
                let _admission = self.shared.admission.lock().unwrap();
                self.check()?;
                let partition = self.shared.partition.lock().unwrap();
                if let Some(partition) = partition.as_ref() {
                    if self.shared.execution.is_current_entry() {
                        deadline = deadline.min(self.shared.execution.current_deadline()?);
                    }
                    let origin = CallOrigin {
                        engine: self.shared.engine_id,
                        generation: self.shared.generation,
                        session: 0,
                    };
                    let permit = self
                        .shared
                        .execution
                        .reserve_engine_callback(origin, deadline)?;
                    let assignment = self
                        .shared
                        .execution
                        .reserve_engine_callback(origin, deadline)?;
                    let partition = partition.clone();
                    let engine = self.self_weak.upgrade().ok_or(Error::Closed)?;
                    let mut starts = Vec::new();
                    let mut dispositions = Vec::new();
                    let (data, cancellation) = input.take().unwrap();
                    let mut reply = reply.take();
                    let call = provider_call(permit, &mut starts, &mut dispositions, async move {
                        let outcome = partition.check_write_access().and_then(|()| {
                            engine.enqueue_submit(
                                expected_epoch,
                                data,
                                cancellation,
                                Some((partition, assignment)),
                                Some(deadline),
                                &mut reply,
                            )
                        });
                        if let Err(error) = outcome {
                            let _ = reply.take().unwrap().send(Err(error));
                        }
                        Ok(())
                    });
                    self.shared.prequeue_calls.lock().unwrap().push(call);
                    Some(starts)
                } else {
                    None
                }
            };
            if let Some(starts) = starts {
                self.shared.prequeue_changed.notify_one();
                for start in starts {
                    let _ = start.send(());
                }
            } else {
                let (data, cancellation) = input.take().unwrap();
                self.enqueue_submit(expected_epoch, data, cancellation, None, None, &mut reply)?;
            }
            // Only the known admission result reaches the observer. Neither
            // capture release nor accepted identity delivery needs its repoll.
            result.await.map_err(|_| Error::Closed)?
        })
    }

    fn enqueue_submit(
        &self,
        expected_epoch: Option<Epoch>,
        data: OperationData,
        cancellation: Cancellation,
        access: Option<(Arc<crate::supervised::OwnedPartition>, OwnedCallPermit)>,
        access_deadline: Option<std::time::Instant>,
        reply: &mut Option<Reply<Replication>>,
    ) -> Result<()> {
        if expected_epoch.is_some_and(|epoch| {
            epoch.data_loss_number < 0 || epoch.configuration_number < 0 || epoch != epoch.primary()
        }) {
            return Err(Error::InvalidInput("invalid admission epoch"));
        }
        if cancellation.is_cancelled() {
            return Err(Error::new(
                fube_core::ErrorKind::Canceled,
                "replication canceled before admission",
            ));
        }
        if reply.as_ref().unwrap().is_closed() {
            return Err(Error::Closed);
        }
        self.check_write_deadline()?;
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some(entered) = self.shared.write_prelock.lock().unwrap().take() {
            let _ = entered.send(());
        }
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some((entered, release)) = self.shared.write_prelock_pause.lock().unwrap().take() {
            let _ = entered.send(());
            release
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
        }
        if data.bytes() > self.settings.operation_bytes
            || data.segments().len() > self.settings.operation_segments
            || data.retained_bytes() > self.settings.queue_bytes
        {
            return Err(Error::new(
                fube_core::ErrorKind::ReplicationOperationTooLarge,
                "operation limits",
            ));
        }
        {
            // Serialize reservation changes and shutdown with producers,
            // but never hold admission while awaiting owner/user work.
            let _admission = self.shared.admission.lock().unwrap();
            self.check_write_deadline()?;
            self.check()?;
            let snapshot = self.shared.snapshot.lock().unwrap();
            let copying = !snapshot.copy_done
                || snapshot.peers.iter().any(|peer| {
                    peer.copy_horizon.is_some()
                        && peer.copy_finish.is_none()
                        && !peer.cleanup_required
                });
            let maximum = maximum_copy_bytes(&self.settings);
            let primary_headroom =
                snapshot.role == ReplicaRole::Primary && maximum < self.settings.queue_bytes;
            if primary_headroom && data.retained_bytes() > self.settings.queue_bytes - maximum {
                return Err(Error::ResourceLimit(
                    "operation exceeds primary copy headroom",
                ));
            }
            let reserve_bytes = if copying || primary_headroom {
                maximum
            } else {
                0
            };
            let charge = self
                .shared
                .budget
                .acquire_reserved(data.retained_bytes(), u32::from(copying), reserve_bytes)
                .map_err(|cause| {
                    Error::with_cause(
                        fube_core::ErrorKind::ReplicationQueueFull,
                        "replication admission budget",
                        cause,
                    )
                })?;
            drop(snapshot);
            self.check_write_deadline()?;
            self.writes
                .try_send(Submit {
                    expected_epoch,
                    access,
                    access_deadline,
                    data: Some(data),
                    charge: Some(charge),
                    cancellation,
                    reply: reply.take(),
                })
                .map_err(|error| match error {
                    mpsc::error::TrySendError::Full(mut submit) => {
                        *reply = submit.reply.take();
                        Error::new(
                            fube_core::ErrorKind::ReplicationQueueFull,
                            "write admission",
                        )
                    }
                    mpsc::error::TrySendError::Closed(mut submit) => {
                        *reply = submit.reply.take();
                        Error::Closed
                    }
                })?;
        }

        Ok(())
    }

    pub(crate) fn execution_identity(&self) -> u64 {
        self.shared.engine_id
    }

    fn check_write_deadline(&self) -> Result<()> {
        let now = std::time::Instant::now();
        #[cfg(any(test, feature = "test-hooks"))]
        let now = self.shared.write_now.lock().unwrap().unwrap_or(now);
        if self.shared.execution.is_current_entry()
            && now >= self.shared.execution.blocking_deadline()?
        {
            return Err(Error::Timeout);
        }
        #[cfg(any(test, feature = "test-hooks"))]
        if self
            .shared
            .write_deadline
            .lock()
            .unwrap()
            .is_some_and(|until| now >= until)
        {
            return Err(Error::Timeout);
        }
        Ok(())
    }

    fn check(&self) -> Result<()> {
        if self.shared.stopped.load(Ordering::Acquire) {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }

    async fn request<T: Send + 'static>(
        &self,
        make: impl FnOnce(Reply<T>) -> Command,
    ) -> Result<T> {
        self.request_authorized(None, make).await
    }
    async fn request_authorized<T: Send + 'static>(
        &self,
        proof: Option<Arc<dyn MutationCheck>>,
        make: impl FnOnce(Reply<T>) -> Command,
    ) -> Result<T> {
        self.check()?;
        ExecutionRuntime::reject_engine_reentry(self.shared.engine_id)?;
        if let Some(proof) = &proof {
            proof.validate()?;
        }
        let (reply, result) = oneshot::channel();
        let cleanup = self.shared.execution.command_cleanup().map(Arc::new);
        let mut command = make(Reply {
            sender: ReplySender::Async(reply),
            cleanup: cleanup.clone(),
            disposal: self.shared.disposal.clone(),
        });
        if let Command::Loss(_, _, execution) = &mut command {
            *execution = Some(self.shared.execution.reserve(
                CallLane::Provider,
                CallOrigin {
                    engine: self.shared.engine_id,
                    session: 0,
                    generation: self.shared.generation,
                },
                self.settings.callback_timeout,
                false,
            )?);
        }
        #[cfg(feature = "qualification")]
        let kind = std::mem::discriminant(&command);
        self.commands
            .try_send(AuthorizedCommand {
                command,
                proof: proof.clone(),
                cleanup,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::ResourceLimit("control admission"),
                mpsc::error::TrySendError::Closed(_) => Error::Closed,
            })?;
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some(enqueued) = self.shared.command_enqueued.lock().unwrap().take() {
            let _ = enqueued.send(());
        }
        let result = result.await.map_err(|_| Error::Closed)?;
        if let Some(proof) = &proof {
            proof.validate().map_err(Error::uncertain)?;
        }
        #[cfg(feature = "qualification")]
        if let Err(error) = &result {
            eprintln!("FUBE_CONTROL_ERROR {kind:?}: {error}");
        }
        result
    }

    fn request_blocking<T: Send + 'static>(
        &self,
        proof: Option<Arc<dyn MutationCheck>>,
        make: impl FnOnce(Reply<T>) -> Command,
    ) -> Result<T> {
        let deadline = self
            .shared
            .execution
            .blocking_deadline()?
            .min(std::time::Instant::now() + self.settings.callback_timeout);
        ExecutionRuntime::reject_engine_reentry(self.shared.engine_id)?;
        self.check()?;
        if let Some(proof) = &proof {
            proof.validate()?;
        }
        let (sender, receiver) = std_mpsc::sync_channel(1);
        let closed = Arc::new(AtomicBool::new(false));
        let cleanup = self.shared.execution.command_cleanup().map(Arc::new);
        let command = make(Reply {
            sender: ReplySender::Sync(sender, closed.clone()),
            cleanup: cleanup.clone(),
            disposal: self.shared.disposal.clone(),
        });
        self.commands
            .try_send(AuthorizedCommand {
                command,
                proof: proof.clone(),
                cleanup,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::ResourceLimit("control admission"),
                mpsc::error::TrySendError::Closed(_) => Error::Closed,
            })?;
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some(enqueued) = self.shared.command_enqueued.lock().unwrap().take() {
            let _ = enqueued.send(());
        }
        let result =
            receiver.recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()));
        closed.store(true, Ordering::Release);
        let result = result.map_err(|error| match error {
            std_mpsc::RecvTimeoutError::Timeout => Error::Timeout.uncertain(),
            std_mpsc::RecvTimeoutError::Disconnected => Error::Closed.uncertain(),
        })?;
        if let Some(proof) = &proof {
            proof.validate().map_err(Error::uncertain)?;
        }
        result.map_err(|error| {
            if error.kind() == fube_core::ErrorKind::Timeout {
                error.uncertain()
            } else {
                error
            }
        })
    }

    fn shutdown(&self, shutdown: Shutdown) -> Result<DisposalReceipt> {
        ExecutionRuntime::reject_engine_reentry(self.shared.engine_id)?;
        self.shutdown_owned(shutdown)
    }

    fn shutdown_owned(&self, shutdown: Shutdown) -> Result<DisposalReceipt> {
        let mut disposed = self.disposal_done.lock().unwrap();
        if let Some(disposed) = &*disposed {
            return Ok(disposed.clone());
        }
        let admission = self
            .shared
            .admission
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut state = self.shared.snapshot.lock().unwrap().state;
        // Forced teardown must also fence an interrupted transition.
        if shutdown == Shutdown::Abort && state.is_transitioning() {
            state.fault();
        }
        state.begin_shutdown(shutdown)?;
        let mut terminal = self.terminal.lock().unwrap();
        let record = terminal.as_mut().unwrap().begin()?;
        {
            let mut cleanup = self.shared.shutdown_cleanup.lock().unwrap();
            if !cleanup.0 {
                cleanup.1 =
                    Some(record.cleanup_after_callbacks(std::time::Duration::from_millis(250))?);
            }
        }
        self.shared.stopped.store(true, Ordering::Release);
        self.shared.revision.fetch_add(1, Ordering::AcqRel);
        self.stop.send_replace(Some(state));
        drop(admission);
        self.shared.streams.lock().unwrap().shutdown();
        let thread = self.thread.lock().unwrap().take().unwrap();
        let done = self.owner_done.lock().unwrap().take().unwrap();
        let transport = self.transport.clone();
        let receipt = record.run(move || {
            // Owner signals only after roots/resources and its reactor are
            // disposed. No join occupies a cleanup worker needed by that owner.
            let outcome = done.recv().unwrap_or(Err(Error::Closed));
            let joined = thread
                .join()
                .map_err(|_| Error::Protocol("engine owner panicked"));
            let peers = transport.shutdown_checked();
            outcome.and(joined).and(peers)
        });
        *disposed = Some(receipt.clone());
        Ok(receipt)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        if self.disposal_done.get_mut().unwrap().is_some() {
            return;
        }
        let reentrant = ExecutionRuntime::reject_engine_reentry(self.shared.engine_id).is_err();
        if !reentrant && self.shutdown_owned(Shutdown::Abort).is_ok() {
            return;
        }
        self.shared.execution.retire();
        if let (Some(terminal), Some(thread), Some(done)) = (
            self.terminal.get_mut().unwrap().take(),
            self.thread.get_mut().unwrap().take(),
            self.owner_done.get_mut().unwrap().take(),
        ) {
            let transport = self.transport.clone();
            terminal.fence(move || {
                let outcome = done.recv().unwrap_or(Err(Error::Closed));
                let joined = thread
                    .join()
                    .map_err(|_| Error::Protocol("engine owner panicked"));
                let peers = transport.shutdown_checked();
                outcome.and(joined).and(peers)
            });
        }
    }
}

thread_local! {
    // Completion routing only, never native invocation/binding authority.
    static REPLIES: std::cell::RefCell<Option<Vec<DeferredReply>>> = const { std::cell::RefCell::new(None) };
}
struct DeferredReply {
    ready: std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>>,
    send: Option<Box<dyn FnOnce(Result<()>) + Send>>,
}
impl DeferredReply {
    async fn finish(mut self) {
        let outcome = self.ready.as_mut().await;
        self.send.take().unwrap()(outcome);
    }
}
struct ReplyFlush;
fn defer_reply(send: Box<dyn FnOnce() + Send>) {
    defer_disposed_reply(DisposalBatch::default(), Box::new(move |_| send()));
}
fn defer_disposed_reply(disposal: DisposalBatch, send: Box<dyn FnOnce(Result<()>) + Send>) {
    let immediate = REPLIES.with(|replies| {
        let mut replies = replies.borrow_mut();
        if let Some(replies) = replies.as_mut() {
            replies.push(DeferredReply {
                ready: Box::pin(async move { disposal.wait().await }),
                send: Some(send),
            });
            None
        } else {
            Some((disposal, send))
        }
    });
    if let Some((disposal, send)) = immediate {
        assert!(
            disposal.is_complete(),
            "owner teardown retained an unobserved disposal receipt"
        );
        send(disposal.result());
    }
}
fn complete_replication(sender: &watch::Sender<Option<Result<i64>>>, result: Result<i64>) {
    let sender = sender.clone();
    defer_reply(Box::new(move || {
        sender.send_replace(Some(result));
    }));
}
impl ReplyFlush {
    fn new() -> Self {
        REPLIES.with(|replies| {
            assert!(replies.borrow().is_none());
            *replies.borrow_mut() = Some(Vec::new());
        });
        Self
    }
    fn take(&self) -> Vec<DeferredReply> {
        REPLIES
            .with(|replies| replies.borrow_mut().take())
            .unwrap_or_default()
    }
}
impl Drop for ReplyFlush {
    fn drop(&mut self) {
        let replies = self.take();
        if !replies.is_empty() {
            // Only a terminal owner panic can bypass the normal outside-lock
            // handoff. Retain the operation's context rather than inline-drop.
            let retained = Arc::new(FencedReplies {
                _replies: Mutex::new(replies),
                keep: Mutex::new(None),
            });
            *retained.keep.lock().unwrap() = Some(retained.clone());
        }
    }
}
struct FencedReplies {
    _replies: Mutex<Vec<DeferredReply>>,
    keep: Mutex<Option<Arc<FencedReplies>>>,
}
struct Reply<T> {
    sender: ReplySender<T>,
    cleanup: Option<Arc<CommandCleanup>>,
    disposal: DisposalTracker,
}
enum ReplySender<T> {
    Async(oneshot::Sender<Result<T>>),
    Sync(std_mpsc::SyncSender<Result<T>>, Arc<AtomicBool>),
}
impl<T> ReplySender<T> {
    fn is_closed(&self) -> bool {
        match self {
            Self::Async(sender) => sender.is_closed(),
            Self::Sync(_, closed) => closed.load(Ordering::Acquire),
        }
    }
    fn send(self, value: Result<T>) {
        match self {
            Self::Async(sender) => {
                let _ = sender.send(value);
            }
            Self::Sync(sender, _) => {
                let _ = sender.send(value);
            }
        }
    }
}
impl<T: Send + 'static> Reply<T> {
    fn send(self, value: Result<T>) -> std::result::Result<(), Result<T>> {
        if self.sender.is_closed() {
            return Err(value);
        }
        let disposal = self.disposal.current_batch();
        let send = Box::new(move |disposed: Result<()>| {
            self.sender.send(disposed.and(value));
            drop(self.cleanup);
        });
        defer_disposed_reply(disposal, send);
        Ok(())
    }
    fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }
}
impl<T> From<oneshot::Sender<Result<T>>> for Reply<T> {
    fn from(sender: oneshot::Sender<Result<T>>) -> Self {
        Self {
            sender: ReplySender::Async(sender),
            cleanup: None,
            disposal: DisposalTracker::default(),
        }
    }
}

fn provider_call<T: Send + 'static>(
    permit: OwnedCallPermit,
    starts: &mut Vec<oneshot::Sender<()>>,
    dispositions: &mut Vec<OwnedDisposition>,
    future: impl std::future::Future<Output = Result<T>> + Send + 'static,
) -> OwnedCall<T> {
    let (start, started) = oneshot::channel();
    starts.push(start);
    // Admission and capture transfer are eager. User invocation waits until the
    // owner has published and released producer admission, as at the baseline.
    let call = permit.run_future(async move {
        started.await.map_err(|_| Error::Closed)?;
        future.await
    });
    dispositions.retain(|record| !record.is_finished());
    dispositions.push(call.disposition());
    call
}

fn same_endpoint(left: &Endpoint, right: &Endpoint) -> bool {
    left.actor == right.actor && left.address == right.address
}

struct Submit {
    expected_epoch: Option<Epoch>,
    access: Option<(Arc<crate::supervised::OwnedPartition>, OwnedCallPermit)>,
    access_deadline: Option<std::time::Instant>,
    data: Option<OperationData>,
    charge: Option<Charge>,
    cancellation: Cancellation,
    reply: Option<Reply<Replication>>,
}

#[cfg(feature = "qualification")]
enum ProbeKind {
    StaleEpoch,
    WrongSender,
    StaleCopyAck,
    WrongTarget,
    /// Retain unknown text so owner admission still precedes kind rejection.
    Unrecognized(String),
}

#[cfg(feature = "qualification")]
impl From<&str> for ProbeKind {
    fn from(kind: &str) -> Self {
        match kind {
            "stale_epoch" => Self::StaleEpoch,
            "wrong_sender" => Self::WrongSender,
            "stale_copy_ack" => Self::StaleCopyAck,
            "wrong_target" => Self::WrongTarget,
            kind => Self::Unrecognized(kind.to_owned()),
        }
    }
}

#[cfg(feature = "qualification")]
impl ProbeKind {
    fn as_str(&self) -> &str {
        match self {
            Self::StaleEpoch => "stale_epoch",
            Self::WrongSender => "wrong_sender",
            Self::StaleCopyAck => "stale_copy_ack",
            Self::WrongTarget => "wrong_target",
            Self::Unrecognized(kind) => kind,
        }
    }
}

enum Command {
    Open(Cancellation, Reply<String>),
    InitialProgress(Option<OwnedCallPermit>, InitialQuery, Reply<i64>),
    #[cfg(feature = "qualification")]
    Probe {
        kind: ProbeKind,
        target: Option<i64>,
        reply: Reply<(
            serde_json::Value,
            oneshot::Receiver<crate::transport::WriteReceipt>,
        )>,
    },
    Epoch {
        execution: Option<OwnedCallPermit>,
        epoch: Epoch,
        role: Option<ReplicaRole>,
        cancellation: Cancellation,
        reply: Reply<()>,
    },
    Loss(Cancellation, Reply<bool>, Option<OwnedCallPermit>),
    Configure {
        current: ReplicaSetConfiguration,
        previous: Option<ReplicaSetConfiguration>,
        native_prewrite: Option<NativePreWrite>,
        cancellation: Cancellation,
        reply: Reply<()>,
        deadline: Instant,
    },
    CatchUp(CatchUpMode, Cancellation, Reply<()>),
    Build(ReplicaInformation, Cancellation, Reply<()>),
    Remove(
        ReplicaInformation,
        ReplicaRemoval,
        Cancellation,
        Reply<()>,
        Instant,
    ),
}

#[derive(Clone)]
struct InitialQuery {
    validity: Option<Arc<dyn MutationCheck>>,
    cancellation: Cancellation,
    revision: u64,
    deadline: Instant,
    fault: bool,
}
impl InitialQuery {
    fn validate(&self, shared: &Shared) -> Result<()> {
        if self.cancellation.is_cancelled()
            || shared.stopped.load(Ordering::Acquire)
            || shared.revision.load(Ordering::Acquire) != self.revision
        {
            return Err(Error::Closed);
        }
        if Instant::now() >= self.deadline {
            return Err(Error::Timeout);
        }
        if let Some(validity) = &self.validity {
            validity.validate()?;
        }
        Ok(())
    }
}
struct AuthorizedCommand {
    command: Command,
    proof: Option<Arc<dyn MutationCheck>>,
    cleanup: Option<Arc<CommandCleanup>>,
}

#[derive(Clone, Copy)]
struct ApplyAck {
    revision: u64,
    copy: bool,
    sequence: i64,
}

struct SentCopy {
    data: OperationData,
    last: bool,
    _charge: Charge,
}

struct Build {
    disposal: DisposalBatch,
    epoch: Epoch,
    horizon: i64,
    start_sent: bool,
    established: bool,
    stream: Option<Arc<dyn IOperationDataStream>>,
    job: bool,
    next: i64,
    pending: BTreeMap<i64, SentCopy>,
    eos: Option<i64>,
    finish: Option<i64>,
    cancellation: Cancellation,
    reply: Option<Reply<()>>,
}

struct Peer {
    endpoint: Endpoint,
    native_version: i64,
    session: u64,
    configured: bool,
    // Configuration adoption ends idle-build ownership, even if a later
    // promotion temporarily clears the active sender flag.
    adopted: bool,
    native_catchup_prefix: i64,
    received: i64,
    applied: i64,
    maximum_sent: i64,
    receipt_seen: bool,
    copy_received: i64,
    copy_applied: i64,
    maximum_copy_sent: i64,
    cleanup_required: bool,
    build: Option<Build>,
}

struct SecondaryCopy {
    primary: Endpoint,
    source: Option<SourceTarget>,
    primary_epoch: Epoch,
    copy_epoch: Epoch,
    horizon: i64,
    queue: OperationQueue,
    charges: BTreeMap<i64, Arc<Charge>>,
    dispatched: i64,
    eos: Option<i64>,
}

enum ControlKind {
    Epoch {
        epoch: Epoch,
        role: ReplicaRole,
        boundary: i64,
        reply: Reply<()>,
    },
    Barrier {
        epoch: Epoch,
        boundary: i64,
    },
    Loss(Reply<bool>),
}

struct Control {
    kind: ControlKind,
    cancellation: Cancellation,
    running: bool,
    started: Instant,
    // A frozen secondary drain can cross original-operation epoch barriers.
    // Run that bounded callback without dropping the pending native control.
    drain_barrier: Option<(Epoch, i64)>,
    execution: Option<OwnedCallPermit>,
    disposal: DisposalBatch,
}
impl Control {
    fn cleanup(&self) -> Option<Arc<CommandCleanup>> {
        match &self.kind {
            ControlKind::Epoch { reply, .. } => reply.cleanup.clone(),
            ControlKind::Loss(reply) => reply.cleanup.clone(),
            ControlKind::Barrier { .. } => None,
        }
    }
}

#[derive(Clone, Copy)]
enum Job {
    InitialProgress,
    Control,
    Replay {
        revision: u64,
        sequence: i64,
        epoch: Epoch,
    },
    CopyOpen(Actor, u64),
    CopyNext(Actor, u64),
}

enum JobValue {
    InitialProgress(i64),
    Retired,
    Admission,
    Epoch,
    Loss(bool, Option<i64>),
    CopyOpen(
        Arc<dyn IOperationDataStream>,
        fube_core::hosting::ObjectPublication,
    ),
    CopyNext(Option<OperationData>, Charge),
    Replay(Option<ReplayOperation>, Charge),
}

type ReadyReply = (Box<dyn FnOnce(Result<()>) + Send>, Result<()>);
enum Event {
    Replies(Vec<ReadyReply>),
    Prequeue(Result<()>),
    Cleanup,
    Deadline,
    Ack(ApplyAck),
    Command(AuthorizedCommand),
    Job(Option<std::result::Result<(Job, Result<JobValue>), tokio::task::JoinError>>),
    Packet(Packet, SourceTarget),
    Write(Submit),
    WriteChecked(Option<std::result::Result<(Submit, Result<()>), tokio::task::JoinError>>),
    Retry,
}

struct CatchUp {
    mode: CatchUpMode,
    cancellation: Cancellation,
    reply: Reply<()>,
}

struct Removal {
    replica: ReplicaInformation,
    reason: ReplicaRemoval,
    cancellation: Cancellation,
    reply: Reply<()>,
    disposal: DisposalBatch,
    result: Option<Result<()>>,
    deadline: Instant,
}
struct ConfigurationReceipt {
    reply: Reply<()>,
    disposal: DisposalBatch,
    cancellation: Cancellation,
    deadline: Instant,
    result: Result<()>,
}

struct Owner {
    initial_progress: Option<i64>,
    initial_replies: Vec<(InitialQuery, Reply<i64>)>,
    initial_query: Option<InitialQuery>,
    endpoint: Endpoint,
    transport: PeerTransport,
    provider: Option<Arc<crate::supervised::OwnedProvider>>,
    settings: Settings,
    capabilities: crate::extensions::StateProviderCapabilities,
    shared: Arc<Shared>,
    queue: OperationQueue,
    charges: BTreeMap<i64, Arc<Charge>>,
    completions: BTreeMap<i64, watch::Sender<Option<Result<i64>>>>,
    state: ReplicatorState,
    epoch: Option<Epoch>,
    provider_epoch: Option<Epoch>,
    copy_done: bool,
    current: Option<ReplicaSetConfiguration>,
    previous: Option<ReplicaSetConfiguration>,
    previous_quorum: i64,
    catch_up_fence: i64,
    peers: HashMap<i64, Peer>,
    tombstones: HashSet<(Actor, i64)>,
    session: u64,
    secondary: Option<SecondaryCopy>,
    dispatched: i64,
    announced_completed: i64,
    apply_deadlines: BTreeMap<(bool, i64), Instant>,
    dispatch_permits: BTreeMap<(bool, i64), Arc<OwnedSemaphorePermit>>,
    control: Option<Control>,
    catchups: Vec<CatchUp>,
    removals: Vec<Removal>,
    configurations: Vec<ConfigurationReceipt>,
    jobs: JoinSet<(Job, Result<JobValue>)>,
    access_jobs: JoinSet<(Submit, Result<()>)>,
    replay_job: bool,
    replay_next: Instant,
    replay_rearm_pending: bool,
    ack_tx: mpsc::Sender<ApplyAck>,
    replication_tx: Option<mpsc::Sender<Operation>>,
    copy_tx: Option<mpsc::Sender<Operation>>,
    fault: Option<Error>,
    host: Option<HostServices>,
    #[cfg(test)]
    fixture_control: Option<Arc<dyn FixtureControl>>,
    starts: Vec<oneshot::Sender<()>>,
    dispositions: Vec<OwnedDisposition>,
    replies: Vec<DeferredReply>,
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.shared.stopped.store(true, Ordering::Release);
        self.shared.revision.fetch_add(1, Ordering::AcqRel);
        let mut snapshot = self.shared.snapshot.lock().unwrap();
        if !snapshot.closed {
            snapshot.closed = true;
            snapshot.ready = false;
            snapshot.fault = Some("engine owner terminated unexpectedly".into());
        }
    }
}

impl Owner {
    fn membership(&self) -> Result<StableFacts> {
        if let Some(host) = &self.host {
            return host.membership.observe();
        }
        #[cfg(test)]
        if let Some(view) = &self.fixture_control {
            return view.observe();
        }
        Ok(StableFacts::default())
    }

    #[allow(clippy::too_many_arguments)]
    fn new(
        endpoint: Endpoint,
        transport: PeerTransport,
        provider: Arc<crate::supervised::OwnedProvider>,
        settings: Settings,
        shared: Arc<Shared>,
        queue: OperationQueue,
        ack_tx: mpsc::Sender<ApplyAck>,
        replication_tx: mpsc::Sender<Operation>,
        copy_tx: mpsc::Sender<Operation>,
        host: Option<HostServices>,
        capabilities: crate::extensions::StateProviderCapabilities,
        #[cfg(test)] fixture_control: Option<Arc<dyn FixtureControl>>,
    ) -> Self {
        let dispatched = queue.progress().applied;
        Self {
            initial_progress: None,
            initial_replies: Vec::new(),
            initial_query: None,
            endpoint,
            transport,
            provider: Some(provider),
            settings,
            capabilities,
            shared,
            queue,
            charges: BTreeMap::new(),
            completions: BTreeMap::new(),
            state: ReplicatorState::new(),
            epoch: None,
            provider_epoch: None,
            copy_done: false,
            current: None,
            previous: None,
            previous_quorum: 0,
            catch_up_fence: 0,
            peers: HashMap::new(),
            tombstones: HashSet::new(),
            session: 0,
            secondary: None,
            dispatched,
            announced_completed: 0,
            apply_deadlines: BTreeMap::new(),
            dispatch_permits: BTreeMap::new(),
            control: None,
            catchups: Vec::new(),
            removals: Vec::new(),
            configurations: Vec::new(),
            jobs: JoinSet::new(),
            access_jobs: JoinSet::new(),
            replay_job: false,
            replay_next: Instant::now(),
            replay_rearm_pending: false,
            ack_tx,
            replication_tx: Some(replication_tx),
            copy_tx: Some(copy_tx),
            fault: None,
            host,
            #[cfg(test)]
            fixture_control,
            starts: Vec::new(),
            dispositions: Vec::new(),
            replies: Vec::new(),
        }
    }

    async fn run(
        &mut self,
        mut incoming: Incoming,
        mut commands: mpsc::Receiver<AuthorizedCommand>,
        mut writes: mpsc::Receiver<Submit>,
        mut acks: mpsc::Receiver<ApplyAck>,
        mut stop: watch::Receiver<Option<ReplicatorState>>,
    ) -> Result<()> {
        let mut retry = interval(self.settings.retry);
        retry.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            if self.shared.stopped.load(Ordering::Acquire) || self.fault.is_some() {
                break;
            }
            let deadline = self
                .control
                .iter()
                .map(|control| control.started)
                .chain(self.apply_deadlines.values().copied())
                .min()
                .map(|started| started + self.settings.callback_timeout)
                .into_iter()
                .chain(
                    (!self.replay_job && self.prefix_replay_needed()).then_some(self.replay_next),
                )
                .min();
            let cancellation = self
                .control
                .as_ref()
                .map(|control| control.cancellation.clone());
            let event = tokio::select! {
                biased;
                _ = stop.changed() => break,
                replies = std::future::poll_fn(|cx| {
                    let mut ready = Vec::new();
                    let mut index = 0;
                    while index < self.replies.len() {
                        match self.replies[index].ready.as_mut().poll(cx) {
                            std::task::Poll::Ready(result) => {
                                let mut reply = self.replies.swap_remove(index);
                                ready.push((reply.send.take().unwrap(), result));
                            }
                            std::task::Poll::Pending => index += 1,
                        }
                    }
                    if ready.is_empty() { std::task::Poll::Pending } else { std::task::Poll::Ready(ready) }
                }), if !self.replies.is_empty() => Event::Replies(replies),
                _ = self.shared.disposal.changed(),
                    if !self.removals.is_empty() || !self.configurations.is_empty() ||
                        self.control.as_ref().is_some_and(|control| !control.disposal.is_complete()) => Event::Cleanup,
                _ = async {
                    if let Some(deadline) = deadline { tokio::time::sleep_until(deadline).await; }
                    else { std::future::pending::<()>().await; }
                } => Event::Deadline,
                _ = async {
                    if let Some(cancellation) = cancellation { cancellation.cancelled().await; }
                    else { std::future::pending::<()>().await; }
                } => Event::Deadline,
                Some(ack) = acks.recv() => Event::Ack(ack),
                Some(command) = commands.recv() => Event::Command(command),
                result = self.jobs.join_next(), if !self.jobs.is_empty() => Event::Job(result),
                Some((packet, source)) = incoming.recv_bound() => Event::Packet(packet, source),
                result = std::future::poll_fn(|cx| {
                    let mut calls = self.shared.prequeue_calls.lock().unwrap();
                    let before = calls.len();
                    let mut outcome = Ok(());
                    calls.retain_mut(|call| match std::future::Future::poll(std::pin::Pin::new(call), cx) {
                        std::task::Poll::Pending => true,
                        std::task::Poll::Ready(result) => {
                            if let Err(error) = result { outcome = Err(error); }
                            false
                        }
                    });
                    if calls.len() == before {
                        std::task::Poll::Pending
                    } else {
                        std::task::Poll::Ready(outcome)
                    }
                }) => Event::Prequeue(result),
                _ = self.shared.prequeue_changed.notified() => Event::Prequeue(Ok(())),
                result = self.access_jobs.join_next(), if !self.access_jobs.is_empty() => Event::WriteChecked(result),
                Some(write) = writes.recv(), if self.access_jobs.is_empty() => Event::Write(write),
                _ = retry.tick() => Event::Retry,
            };
            if let Event::Replies(replies) = event {
                for (send, outcome) in replies {
                    send(outcome);
                }
                continue;
            }
            // Stop/Abort and successful publication have one linearization
            // boundary. No provider future is constructed or polled under it.
            let shared = self.shared.clone();
            let replies = ReplyFlush::new();
            let _admission = shared.admission.lock().unwrap();
            if shared.stopped.load(Ordering::Acquire) {
                break;
            }
            #[cfg(any(test, feature = "test-hooks"))]
            let wrote = matches!(&event, Event::Write(write) if write.access.is_none())
                || matches!(&event, Event::WriteChecked(_));
            match event {
                Event::Replies(_) => unreachable!(),
                Event::Prequeue(result) => {
                    if let Err(error) = result {
                        self.fail(error);
                    }
                }
                Event::Cleanup => {}
                Event::Deadline => {}
                Event::Ack(ack) => {
                    if let Err(error) = self.apply_ack(ack) {
                        self.fail(error);
                    }
                }
                Event::Command(command) => self.command(command),
                Event::Job(result) => match result {
                    Some(Ok((job, result))) => self.job_done(job, result),
                    Some(Err(_)) => self.fail(Error::Protocol("provider callback panicked")),
                    None => {}
                },
                Event::Packet(packet, source) => self.packet(packet, source),
                Event::Write(mut write) => {
                    if let Some((partition, permit)) = write.access.take() {
                        let shared = self.shared.clone();
                        let mut call = provider_call(
                            permit,
                            &mut self.starts,
                            &mut self.dispositions,
                            async move {
                                #[cfg(any(test, feature = "test-hooks"))]
                                if let Some((entered, release)) =
                                    shared.write_assignment_pause.lock().unwrap().take()
                                {
                                    let _ = entered.send(());
                                    release
                                        .recv_timeout(std::time::Duration::from_secs(2))
                                        .expect("assignment gate released");
                                }
                                let _ = &shared;
                                partition.check_write_access()
                            },
                        );
                        self.access_jobs.spawn(async move {
                            let result = (&mut call).await;
                            (write, result)
                        });
                    } else {
                        self.submit(write);
                    }
                }
                Event::WriteChecked(Some(Ok((mut write, result)))) => {
                    if let Err(error) = result {
                        let _ = write.reply.take().unwrap().send(Err(error));
                    } else {
                        self.submit(write);
                    }
                }
                Event::WriteChecked(Some(Err(_))) => {
                    self.fail(Error::Protocol("partition callback panicked"))
                }
                Event::WriteChecked(None) => {}
                Event::Retry => self.retry(),
            }
            if self.fault.is_none() {
                if let Err(error) = self.advance() {
                    self.fail(error);
                }
            }
            self.publish();
            drop(_admission);
            #[cfg(any(test, feature = "test-hooks"))]
            if wrote {
                if let Some((entered, release)) =
                    self.shared.write_reply_pause.lock().unwrap().take()
                {
                    let _ = entered.send(());
                    release
                        .recv_timeout(std::time::Duration::from_secs(2))
                        .expect("write reply probe released");
                }
            }
            let published_at = self.replay_rearm_pending.then(std::time::Instant::now);
            // An accepted byte write must deliver its known lower identity even
            // if Stop wins immediately after this publication boundary. Drain
            // ready replies OUTSIDE admission before the next stop-biased loop.
            // Disposal-dependent control replies remain pending as before.
            for mut reply in replies.take() {
                match reply
                    .ready
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                {
                    std::task::Poll::Ready(outcome) => reply.send.take().unwrap()(outcome),
                    std::task::Poll::Pending => self.replies.push(reply),
                }
            }
            for start in self.starts.drain(..) {
                if self.fault.is_none() {
                    let _ = start.send(());
                }
            }
            if let Some(published_at) = published_at {
                // Start cooldown only after payload/charge disposal, fanout,
                // publication, AND the producer admission mutex are released.
                self.replay_next = Instant::now() + self.settings.retry;
                self.replay_rearm_pending = false;
                let _ = self.shared.events.send(
                    crate::extensions::ReplicationEvent::ReplayRetryScheduled {
                        sequence_number: self.queue.progress().assigned,
                        published_at,
                        retry_at: self.replay_next.into_std(),
                    },
                );
            }
        }
        let prequeue = {
            let _admission = self.shared.admission.lock().unwrap();
            if let Some(state) = *stop.borrow_and_update() {
                self.state = state;
            }
            self.shared.stopped.store(true, Ordering::Release);
            self.shared.revision.fetch_add(1, Ordering::AcqRel);
            std::mem::take(&mut *self.shared.prequeue_calls.lock().unwrap())
        };
        if self.fault.is_some() {
            if let Some(view) = self.host.as_ref().map(|host| &host.health) {
                // Poll notification first to install the runtime-owned retry
                // stage even when Close/Abort has already requested shutdown.
                // Never wait for our own native disposal to release a receipt.
                tokio::select! {
                    biased;
                    _ = view.report_fault(fube_core::FaultType::Transient) => {},
                    _ = async {
                        if stop.borrow_and_update().is_none() {
                            let _ = stop.changed().await;
                        }
                    } => {},
                }
            }
            #[cfg(test)]
            if self.host.is_none() {
                if let Some(view) = &self.fixture_control {
                    tokio::select! {
                        biased;
                        _ = view.report_fault(fube_core::FaultType::Transient) => {},
                        _ = async {
                            if stop.borrow_and_update().is_none() {
                                let _ = stop.changed().await;
                            }
                        } => {},
                    }
                }
            }
        }
        if let Some(control) = &self.control {
            control.cancellation.cancel();
        }
        for peer in self.peers.values_mut() {
            if let Some(build) = &mut peer.build {
                build.cancellation.cancel();
            }
        }
        self.starts.clear();
        let prequeue_dispositions: Vec<_> = prequeue.iter().map(OwnedCall::disposition).collect();
        for record in &prequeue_dispositions {
            record.cancel();
        }
        drop(prequeue);
        for record in &self.dispositions {
            record.cancel();
        }
        self.jobs.abort_all();
        self.access_jobs.abort_all();
        while self.jobs.join_next().await.is_some() {}
        while self.access_jobs.join_next().await.is_some() {}
        for record in self.dispositions.drain(..) {
            record.wait().await;
        }
        for record in prequeue_dispositions {
            record.wait().await;
        }
        for reply in self.replies.drain(..) {
            reply.finish().await;
        }
        self.replication_tx.take();
        self.copy_tx.take();
        let error = self.fault.clone().unwrap_or(Error::Closed);
        for (_, sender) in std::mem::take(&mut self.completions) {
            complete_replication(&sender, Err(error.clone()));
        }
        if let Some(control) = self.control.take() {
            match control.kind {
                ControlKind::Epoch { reply, .. } => {
                    let _ = reply.send(Err(error.clone()));
                }
                ControlKind::Loss(reply) => {
                    let _ = reply.send(Err(error.clone()));
                }
                ControlKind::Barrier { .. } => {}
            }
        }
        for waiter in self.catchups.drain(..) {
            let _ = waiter.reply.send(Err(error.clone()));
        }
        for (_, reply) in self.initial_replies.drain(..) {
            let _ = reply.send(Err(error.clone()));
        }
        for waiter in self.removals.drain(..) {
            waiter.disposal.wait().await?;
            let _ = waiter.reply.send(Err(error.clone()));
        }
        for configuration in self.configurations.drain(..) {
            configuration.disposal.wait().await?;
            let _ = configuration.reply.send(Err(error.clone()));
        }
        for peer in self.peers.values_mut() {
            if let Some(build) = peer.build.as_mut() {
                if let Some(reply) = build.reply.take() {
                    let _ = reply.send(Err(error.clone()));
                }
            }
        }
        // Close before draining so no producer can refill these queues.
        commands.close();
        writes.close();
        while commands.try_recv().is_ok() {}
        while writes.try_recv().is_ok() {}
        self.charges.clear();
        self.dispatch_permits.clear();
        self.secondary = None;
        self.queue
            .reset(self.queue.progress().applied)
            .expect("an applied boundary is an initialized LSN");
        self.dispose_provider_resources().await?;
        self.transport.request_stop();
        if self.fault.is_none() {
            self.state.finish_shutdown()?;
        }
        self.publish();
        Ok(())
    }

    async fn dispose_provider_resources(&mut self) -> Result<()> {
        let resources = (
            self.provider.take(),
            std::mem::take(&mut self.peers),
            self.shared.partition.lock().unwrap().take(),
        );
        let partition_disposal = resources
            .2
            .as_ref()
            .map(|partition| partition.disposal_receipt());
        let cleanup = {
            let mut cleanup = self.shared.shutdown_cleanup.lock().unwrap();
            cleanup.0 = true;
            cleanup.1.take()
        };
        let receipt = if let Some(cleanup) = cleanup {
            cleanup.dispose(resources)
        } else {
            match self
                .shared
                .execution
                .reserve_cleanup(std::time::Duration::from_millis(250))
            {
                Ok(permit) => permit.dispose(resources),
                Err(error) => {
                    self.shared.execution.retire();
                    // Every actual user resource is already managed and
                    // retains its reserved release entry on full64 overload.
                    drop(resources);
                    return Err(error);
                }
            }
        };
        receipt.wait().await?;
        if let Some(disposal) = partition_disposal {
            disposal.wait().await?;
        }
        Ok(())
    }

    fn fail(&mut self, error: Error) {
        if self.fault.is_none() {
            self.fault = Some(error);
            self.state.fault();
        }
    }

    fn progress_for(
        &self,
        configuration: &ReplicaSetConfiguration,
        previous: bool,
    ) -> Option<ConfigurationProgress> {
        configuration_progress(
            configuration,
            self.queue.progress().assigned,
            previous,
            |id| {
                self.peers
                    .get(&id)
                    .filter(|peer| !peer.cleanup_required)
                    .map(|peer| PeerProgress {
                        received: peer.received,
                        applied: peer.applied,
                    })
            },
        )
    }

    fn ready(&self) -> bool {
        self.state.role() == ReplicaRole::Primary
            && self.copy_done
            && self.control.is_none()
            && self.fault.is_none()
            && !self.shared.stopped.load(Ordering::Acquire)
            && self.current.as_ref().is_some_and(|c| {
                c.local_member
                    && c.write_quorum > 0
                    && self.progress_for(c, false).is_some()
                    && Some(c.epoch.primary()) == self.epoch
            })
            && self
                .previous
                .as_ref()
                .is_none_or(|c| self.progress_for(c, true).is_some())
    }

    fn publish(&self) {
        let mut peers: Vec<_> = self
            .peers
            .values()
            .map(|peer| PeerSnapshot {
                replica: peer.endpoint.actor.replica,
                incarnation: peer.endpoint.actor.incarnation.to_string(),
                address: peer.endpoint.to_string(),
                received: peer.received,
                applied: peer.applied,
                maximum_sent: peer.maximum_sent,
                copy_received: peer.copy_received,
                copy_applied: peer.copy_applied,
                copy_horizon: peer.build.as_ref().map(|b| b.horizon),
                copy_finish: peer.build.as_ref().and_then(|b| b.finish),
                configured: peer.configured,
                building: peer.build.as_ref().is_some_and(|b| b.reply.is_some()),
                cleanup_required: peer.cleanup_required,
                native_catchup_prefix: peer.native_catchup_prefix,
            })
            .collect();
        peers.sort_by_key(|peer| peer.replica);
        let dispatched = (self.dispatched - self.queue.progress().applied).max(0) as usize
            + self.secondary.as_ref().map_or(0, |copy| {
                (copy.dispatched - copy.queue.progress().applied).max(0) as usize
            });
        let mut progress = self.queue.progress();
        if self.secondary.is_some() && !self.copy_done {
            progress.applied = 0;
            progress.committed = 0;
            progress.completed = 0;
            progress.client_completed = 0;
        }
        *self.shared.snapshot.lock().unwrap() = EngineSnapshot {
            state: self.state,
            queue_initialized: self.queue.is_initialized(),
            role: self.state.role(),
            epoch: self.epoch,
            progress,
            copy_done: self.copy_done,
            ready: self.ready(),
            closed: self.shared.stopped.load(Ordering::Acquire),
            fault: self.fault.as_ref().map(ToString::to_string),
            provider_callbacks: self.jobs.len(),
            dispatched_unacknowledged: dispatched,
            operation_captures: self.settings.provider_operations
                - self.shared.callbacks.available_permits(),
            owned_operations: self.settings.queue_operations
                - self.shared.budget.operations.available_permits(),
            owned_bytes: self.settings.queue_bytes - self.shared.budget.bytes.available_permits(),
            peers,
            observed_primary: self.secondary.as_ref().map(|copy| copy.primary.to_string()),
        };
    }

    fn submit(&mut self, mut write: Submit) {
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some((entered, release)) = self.shared.write_assignment_pause.lock().unwrap().take()
        {
            let _ = entered.send(());
            release
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("assignment gate released");
        }
        if write.cancellation.is_cancelled() {
            let _ = write.reply.take().unwrap().send(Err(Error::new(
                fube_core::ErrorKind::Canceled,
                "replication canceled before sequence assignment",
            )));
            return;
        }
        if let Err(error) = self.state.require_primary() {
            let _ = write.reply.take().unwrap().send(Err(error));
            return;
        }
        if !self.ready() {
            let kind = if self.fault.is_some() || self.shared.stopped.load(Ordering::Acquire) {
                fube_core::ErrorKind::ObjectClosed
            } else if !self.copy_done
                || self.control.is_some()
                || self.current.as_ref().is_none_or(|c| {
                    !c.local_member || c.write_quorum == 0 || Some(c.epoch.primary()) != self.epoch
                })
            {
                fube_core::ErrorKind::ReconfigurationPending
            } else {
                fube_core::ErrorKind::NoWriteQuorum
            };
            let _ = write
                .reply
                .take()
                .unwrap()
                .send(Err(Error::new(kind, "primary is not write ready")));
            return;
        }
        if write
            .expected_epoch
            .is_some_and(|epoch| Some(epoch) != self.epoch)
        {
            let _ = write
                .reply
                .take()
                .unwrap()
                .send(Err(Error::InvalidInput("native admission epoch changed")));
            return;
        }
        if write
            .access_deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            let _ = write.reply.take().unwrap().send(Err(Error::Timeout));
            return;
        }
        match self
            .queue
            .enqueue(self.epoch.unwrap().primary(), write.data.take().unwrap())
        {
            Ok(sequence) => {
                self.charges
                    .insert(sequence, Arc::new(write.charge.take().unwrap()));
                let (completion, receiver) = watch::channel(None);
                self.completions.insert(sequence, completion);
                self.publish();
                let _ = write.reply.take().unwrap().send(Ok(Replication {
                    sequence,
                    completion: receiver,
                }));
                self.send_replication();
            }
            Err(error) => {
                let _ = write.reply.take().unwrap().send(Err(error));
            }
        }
    }
}

impl Owner {
    fn command(&mut self, envelope: AuthorizedCommand) {
        let AuthorizedCommand {
            command,
            proof,
            cleanup,
        } = envelope;
        let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
        match command {
            Command::Open(cancellation, reply) => {
                let result = if cancellation.is_cancelled() {
                    Err(Error::Closed)
                } else {
                    self.state.open().map(|()| self.endpoint.to_string())
                };
                let _ = reply.send(result);
            }
            Command::InitialProgress(execution, query, reply) => {
                if let Err(error) = query.validate(&self.shared) {
                    let _ = reply.send(Err(error));
                } else if !self.state.is_opened() || self.control.is_some() {
                    let _ =
                        reply.send(Err(Error::InvalidInput("initial progress requires Opened")));
                } else if let Some(initial) = self.initial_progress {
                    let _ = reply.send(Ok(initial));
                } else if self.initial_replies.len() >= self.settings.control_messages {
                    let _ = reply.send(Err(Error::ResourceLimit("initial progress callers")));
                } else {
                    let running = !self.initial_replies.is_empty();
                    if !running {
                        self.initial_query = Some(query.clone());
                    }
                    self.initial_replies.push((query, reply));
                    #[cfg(any(test, feature = "test-hooks"))]
                    if running
                        && self
                            .initial_replies
                            .last()
                            .is_some_and(|(query, _)| query.fault)
                    {
                        if let Some(entered) =
                            self.shared.initial_coalesced_primary.lock().unwrap().take()
                        {
                            let _ = entered.send(());
                        }
                    }
                    if !running {
                        let provider = self.provider.as_ref().unwrap().clone();
                        let deadline = self.settings.callback_timeout;
                        let mut call = provider_call(
                            execution.expect("initial callback reserved before command"),
                            &mut self.starts,
                            &mut self.dispositions,
                            async move {
                                provider
                                    .get_last_committed_sequence_number()
                                    .and_then(|initial| {
                                        if initial < 0 || initial == i64::MAX {
                                            Err(Error::InvalidInput("invalid initial LSN"))
                                        } else {
                                            Ok(JobValue::InitialProgress(initial))
                                        }
                                    })
                            },
                        );
                        self.jobs.spawn(async move {
                            let result = match timeout(deadline, &mut call).await {
                                Ok(result) => result,
                                Err(_) => {
                                    call.cancel_and_wait().await;
                                    Err(Error::Timeout)
                                }
                            };
                            (Job::InitialProgress, result)
                        });
                    }
                }
            }
            #[cfg(feature = "qualification")]
            Command::Probe {
                kind,
                target,
                reply,
            } => {
                if reply.is_closed() {
                    return;
                }
                let result = self.qualification_probe(&kind, target);
                let _ = reply.send(result);
            }
            Command::Epoch {
                execution,
                epoch,
                role,
                cancellation,
                reply,
            } => {
                #[cfg(any(test, feature = "test-hooks"))]
                self.shared.epoch_entries.fetch_add(1, Ordering::AcqRel);
                if cancellation.is_cancelled() {
                    let _ = reply.send(Err(Error::Closed));
                    return;
                }
                let admission_epoch = self
                    .epoch
                    .max(self.secondary.as_ref().map(|copy| copy.primary_epoch))
                    .max(
                        self.control
                            .as_ref()
                            .and_then(|control| match &control.kind {
                                ControlKind::Epoch { epoch, role, .. }
                                    if *role == self.state.role() =>
                                {
                                    Some(*epoch)
                                }
                                _ => None,
                            }),
                    );
                if epoch.data_loss_number < 0
                    || epoch.configuration_number < 0
                    || admission_epoch.is_some_and(|minimum| epoch.primary() < minimum)
                {
                    let _ = reply.send(Err(Error::InvalidInput("stale epoch")));
                    return;
                }
                // Stage the transition until queue and control admission have
                // succeeded. A rejected demotion must leave the primary live.
                let mut next = self.state;
                let action = match role {
                    Some(target) => match next.begin_change(target) {
                        Ok(action) => Some(action),
                        Err(error) => {
                            let _ = reply.send(Err(error));
                            return;
                        }
                    },
                    None if self.state.has_role() => None,
                    None => {
                        let _ = reply.send(Err(Error::new(
                            fube_core::ErrorKind::InvalidState,
                            "epoch update requires an assigned role",
                        )));
                        return;
                    }
                };
                if action.is_none()
                    && self.state.has_secondary()
                    && admission_epoch == Some(epoch.primary())
                {
                    // Native equal minAllowedEpoch is a no-op, including during
                    // copy or an original-operation provider barrier. It must
                    // not query/reconcile an independent upper log suffix.
                    let _ = reply.send(Ok(()));
                    return;
                }
                if action == Some(RoleTransition::PromoteIdleToActive) {
                    // ChangeRoleAsyncOperation.cpp:253–275 and
                    // SecondaryReplicator.cpp:2110–2154: reuse the secondary,
                    // not an epoch barrier/queue transfer. This lower's supported
                    // profile requires explicit IOperation service ACKs (copy
                    // completion below uses applied, not mere dequeue), so native
                    // RequireServiceAck promotion completes immediately. It must
                    // neither join copy/replication EOS nor invalidate captures.
                    // The no-service-ACK dispatch-drain profile is not exposed by
                    // Settings and is not emulated by waiting for application ACKs.
                    let result = next.finish_change();
                    self.state = next;
                    let _ = reply.send(result);
                    return;
                }
                if self.control.is_some() {
                    let _ = reply.send(Err(Error::ResourceLimit("provider control callback")));
                    return;
                }
                let role = role.unwrap_or(self.state.role());
                if action == Some(RoleTransition::CreateInitialPrimary)
                    && !self.queue.is_initialized()
                {
                    let Some(initial) = self.initial_progress else {
                        let _ = reply.send(Err(Error::InvalidInput(
                            "first primary progress is uninitialized",
                        )));
                        return;
                    };
                    if let Err(error) = self.queue.initialize(initial) {
                        let _ = reply.send(Err(error.clone()));
                        self.fail(error);
                        return;
                    }
                    self.dispatched = initial;
                    self.announced_completed = initial;
                }
                if action != Some(RoleTransition::CloseSecondary)
                    && self.secondary.is_some()
                    && !self.copy_done
                {
                    let error = Error::Protocol("epoch or promotion during unfinished copy");
                    let _ = reply.send(Err(error.clone()));
                    self.fail(error);
                    return;
                }
                if action == Some(RoleTransition::DemotePrimaryToSecondary)
                    && self.queue.progress().assigned != self.queue.progress().committed
                {
                    // Native queue transfer requires no uncommitted tail.
                    // Refuse without retiring accepted writes or their epoch:
                    // the caller may drain commitment and retry the transition.
                    let _ = reply.send(Err(Error::InvalidInput(
                        "primary demotion requires all assigned operations committed",
                    )));
                    return;
                }
                let boundary = if self.state.role() == ReplicaRole::Primary {
                    self.queue.progress().assigned
                } else {
                    // A contiguous received operation may already have been
                    // committed by the old primary and a different secondary.
                    // Provider capture backpressure cannot authorize its loss.
                    self.queue.progress().received
                };
                if matches!(
                    action,
                    Some(RoleTransition::ClosePrimary | RoleTransition::DemotePrimaryToSecondary)
                ) {
                    if action == Some(RoleTransition::ClosePrimary) {
                        // Retire observers before sessions/configuration can
                        // disappear and accidentally make a quorum of one.
                        for (_, completion) in std::mem::take(&mut self.completions) {
                            complete_replication(&completion, Err(Error::Closed));
                        }
                        self.current = None;
                        self.previous = None;
                        for record in &self.dispositions {
                            record.cancel();
                        }
                    }
                    for peer in self.peers.values_mut() {
                        if peer.copy_applied == -1
                            && peer.build.as_ref().is_some_and(|build| {
                                !build.job
                                    && build.finish.is_some_and(|finish| peer.applied >= finish)
                            })
                        {
                            peer.build = None;
                        }
                        if let Some(build) = peer.build.as_mut() {
                            build.cancellation.cancel();
                            peer.cleanup_required = true;
                        }
                    }
                }
                self.state = next;
                self.control = Some(Control {
                    kind: ControlKind::Epoch {
                        epoch: epoch.primary(),
                        role,
                        boundary,
                        reply,
                    },
                    cancellation,
                    running: false,
                    started: Instant::now(),
                    drain_barrier: None,
                    execution,
                    disposal: DisposalBatch::default(),
                });
            }
            Command::Loss(cancellation, reply, execution) => {
                if cancellation.is_cancelled() {
                    let _ = reply.send(Err(Error::Closed));
                } else if self.control.is_some() {
                    let _ = reply.send(Err(Error::InvalidInput(
                        "data loss requires an idle primary control slot",
                    )));
                } else if let Err(error) = self.state.begin_data_loss() {
                    let _ = reply.send(Err(error));
                } else {
                    self.control = Some(Control {
                        kind: ControlKind::Loss(reply),
                        cancellation,
                        running: false,
                        started: Instant::now(),
                        drain_barrier: None,
                        execution,
                        disposal: DisposalBatch::default(),
                    });
                }
            }
            Command::Configure {
                current,
                previous,
                native_prewrite,
                cancellation,
                reply,
                deadline,
            } => {
                let capture = self.shared.disposal.capture();
                let result =
                    if let Some(error) = proof.as_ref().and_then(|proof| proof.validate().err()) {
                        Err(error)
                    } else if cancellation.is_cancelled() {
                        Err(Error::Closed)
                    } else if self.configurations.len() >= self.settings.control_messages {
                        Err(Error::ResourceLimit("configuration disposal receipts"))
                    } else {
                        self.configure(current, previous, native_prewrite, proof.is_some())
                    };
                let disposal = capture.finish();
                if !disposal.is_complete() {
                    self.configurations.push(ConfigurationReceipt {
                        reply,
                        disposal,
                        cancellation,
                        deadline,
                        result,
                    });
                } else {
                    let _ = reply.send(result.and(disposal.result()));
                }
            }
            Command::CatchUp(mode, cancellation, reply) => {
                if let Err(error) = self.state.require_primary() {
                    let _ = reply.send(Err(error));
                } else if self.current.is_none() {
                    let _ = reply.send(Err(Error::InvalidInput(
                        "catch-up requires configured primary",
                    )));
                } else if self.catchups.len() >= self.settings.control_messages {
                    let _ = reply.send(Err(Error::ResourceLimit("catch-up waiters")));
                } else {
                    self.catchups.push(CatchUp {
                        mode,
                        cancellation,
                        reply,
                    });
                }
            }
            Command::Build(replica, cancellation, reply) => {
                if let Some(error) = proof.as_ref().and_then(|proof| proof.validate().err()) {
                    let _ = reply.send(Err(error));
                } else {
                    self.build(replica, cancellation, reply);
                }
            }
            Command::Remove(replica, reason, cancellation, reply, deadline) => {
                let capture = self.shared.disposal.capture();
                let result =
                    if let Some(error) = proof.as_ref().and_then(|proof| proof.validate().err()) {
                        Err(error)
                    } else if cancellation.is_cancelled() {
                        Err(Error::Closed)
                    } else if let Err(error) = self.state.require_primary() {
                        Err(error)
                    } else if self.removals.len() >= self.settings.control_messages {
                        Err(Error::ResourceLimit("removal disposal receipts"))
                    } else {
                        self.remove(replica.clone(), reason)
                    };
                let disposal = capture.finish();
                if matches!(
                    result,
                    Err(Error::ResourceLimit("enumeration disposal still pending"))
                ) || !disposal.is_complete()
                {
                    let result = if matches!(
                        result,
                        Err(Error::ResourceLimit("enumeration disposal still pending"))
                    ) {
                        None
                    } else {
                        Some(result)
                    };
                    self.removals.push(Removal {
                        replica,
                        reason,
                        cancellation,
                        reply,
                        disposal,
                        result,
                        deadline,
                    });
                } else {
                    let _ = reply.send(result.and(disposal.result()));
                }
            }
        }
    }

    #[cfg(feature = "qualification")]
    fn qualification_probe(
        &self,
        kind: &ProbeKind,
        target: Option<i64>,
    ) -> Result<(
        serde_json::Value,
        oneshot::Receiver<crate::transport::WriteReceipt>,
    )> {
        if self.control.is_some() || !self.copy_done || self.fault.is_some() {
            return Err(Error::Closed);
        }
        let primary = self.state.role() == ReplicaRole::Primary;
        let peer = if primary {
            self.peers
                .values()
                .find(|peer| {
                    peer.configured
                        && !peer.cleanup_required
                        && target.is_none_or(|id| peer.endpoint.actor.replica == id)
                })
                .map(|peer| peer.endpoint.clone())
        } else if self.state.role() == ReplicaRole::ActiveSecondary {
            self.secondary
                .as_ref()
                .map(|copy| copy.primary.clone())
                .filter(|peer| target.is_none_or(|id| peer.actor.replica == id))
        } else {
            None
        }
        .ok_or(Error::InvalidInput(
            "probe requires native-selected live peer",
        ))?;
        let epoch = self.epoch.ok_or(Error::Closed)?;
        let progress = self.queue.progress();
        let sequence = progress
            .assigned
            .checked_add(1)
            .filter(|n| *n > 0 && *n < i64::MAX)
            .ok_or(Error::InvalidInput("probe sequence exhausted"))?;
        let mut from = self.endpoint.clone();
        let mut destination = peer.clone();
        let mut sent_epoch = epoch;
        let body = match kind {
            ProbeKind::StaleEpoch if primary => {
                sent_epoch = if epoch.configuration_number >= 0x1_0000_0000 {
                    Epoch {
                        configuration_number: epoch.configuration_number - 0x1_0000_0000,
                        ..epoch
                    }
                } else if epoch.data_loss_number > 0 {
                    Epoch {
                        data_loss_number: epoch.data_loss_number - 1,
                        ..epoch
                    }
                } else {
                    return Err(Error::InvalidInput("no earlier valid native epoch"));
                };
                let payload = crate::Mutation {
                    id: format!("__probe-{}", uuid::Uuid::new_v4()),
                    key: "__invalid_stale_epoch".into(),
                    value: "must-not-apply".into(),
                }
                .operation()?;
                Body::Replication {
                    primary_epoch: sent_epoch,
                    operation_epoch: sent_epoch,
                    operations: vec![WireOperation {
                        sequence,
                        kind: NativeOperationKind::Normal,
                        atomic_group: -1,
                        data: payload.to_segments(),
                    }],
                    batch_end: sequence,
                    completed: progress.completed,
                }
            }
            ProbeKind::WrongSender => {
                from.actor.incarnation = uuid::Uuid::new_v4();
                if primary {
                    Body::RequestAck
                } else {
                    Body::Ack {
                        received: progress.received,
                        applied: progress.applied,
                        copy_received: -1,
                        copy_applied: -1,
                        error: 0,
                    }
                }
            }
            ProbeKind::StaleCopyAck if !primary => Body::Ack {
                received: progress.received,
                applied: progress.applied,
                copy_received: 0,
                copy_applied: 0,
                error: 0,
            },
            ProbeKind::WrongTarget => {
                destination.actor.incarnation = uuid::Uuid::new_v4();
                Body::RequestAck
            }
            _ => return Err(Error::InvalidInput("unsupported role/probe kind")),
        };
        let temporary = destination.actor != peer.actor;
        if temporary {
            self.transport.register_peer(&destination)?;
        }
        let result = self.transport.send_observed(Packet {
            from: from.clone(),
            to: destination.actor,
            body,
        });
        if temporary {
            let _ = self.transport.unregister_peer(&destination.actor);
        }
        let completion = result?;
        Ok((
            serde_json::json!({"qualification_only":true,"kind":kind.as_str(),
                "from":from.to_string(),"target":destination.to_string(),"admission_only":false,
                "native_selected_peer":peer.to_string(),"sequence":sequence,
                "native_epoch":{"data_loss_number":epoch.data_loss_number,"configuration_number":epoch.configuration_number},
                "sent_epoch":{"data_loss_number":sent_epoch.data_loss_number,"configuration_number":sent_epoch.configuration_number}}),
            completion,
        ))
    }

    fn validate_configuration(&self, configuration: &ReplicaSetConfiguration) -> Result<()> {
        self.state.require_primary()?;
        if configuration.replicas.len() > self.settings.connections
            || configuration.write_quorum > 65
        {
            return Err(Error::InvalidInput("configuration role, epoch or limit"));
        }
        let mut ids = HashSet::new();
        for replica in &configuration.replicas {
            if replica.replica_id == self.endpoint.actor.replica || !ids.insert(replica.replica_id)
            {
                return Err(Error::InvalidInput(
                    "duplicate/local remote configuration member",
                ));
            }
            if !replica.address.is_empty() {
                self.validate_replica(replica)?;
            } else if replica.up && replica.ready {
                return Err(Error::InvalidInput(
                    "ready member lacks replication endpoint",
                ));
            }
        }
        Ok(())
    }

    fn validate_replica(&self, replica: &ReplicaInformation) -> Result<Endpoint> {
        let endpoint: Endpoint = replica.address.parse()?;
        if endpoint.actor.partition != self.endpoint.actor.partition
            || endpoint.actor.replica != replica.replica_id
            || endpoint.actor == self.endpoint.actor
        {
            return Err(Error::InvalidInput("replica endpoint identity mismatch"));
        }
        if self.tombstones.iter().any(|(actor, version)| {
            *actor == endpoint.actor
                || actor.replica == endpoint.actor.replica && *version >= replica.incarnation
        }) {
            return Err(Error::InvalidInput("removed replica incarnation"));
        }
        if let Some(old) = self.peers.get(&replica.replica_id) {
            if replica.incarnation < old.native_version {
                return Err(Error::InvalidInput("stale native replica incarnation"));
            }
            if old.endpoint.actor == endpoint.actor && old.native_version != replica.incarnation {
                return Err(Error::InvalidInput(
                    "native incarnation reused replication actor",
                ));
            }
        }
        Ok(endpoint)
    }

    fn configure(
        &mut self,
        current: ReplicaSetConfiguration,
        previous: Option<ReplicaSetConfiguration>,
        native_prewrite: Option<NativePreWrite>,
        issued: bool,
    ) -> Result<()> {
        let epoch = self
            .epoch
            .ok_or(Error::InvalidInput("configuration before native epoch"))?;
        let current_epoch = current.epoch.primary();
        // Native Update*ReplicaSetConfiguration has no epoch argument. Owned
        // CC/PC epochs describe distinct node-selected configurations, not one
        // shared quorum epoch (ComReplicator.cpp:815-861,893-915). RAP demotion
        // installs CC before UpdateEpoch, but only in PreWriteRevoke.
        let prewrite = current_epoch > epoch
            && native_prewrite.is_some_and(|proof| proof.matches(&current, previous.as_ref()));
        if current.epoch.data_loss_number < 0
            || current.epoch.configuration_number < 0
            || (current_epoch != epoch && !prewrite)
            || self
                .current
                .as_ref()
                .is_some_and(|old| current_epoch < old.epoch.primary())
        {
            return Err(Error::InvalidInput("configuration epoch"));
        }
        if let Some(pc) = &previous {
            let absent = pc.write_quorum == 0 && pc.epoch == Epoch::INVALID;
            if !absent
                && (pc.epoch.data_loss_number < 0
                    || pc.epoch.configuration_number < 0
                    || pc.epoch.primary() > current_epoch
                    || (pc.write_quorum != 0 && pc.epoch.primary() == Epoch::INVALID))
            {
                return Err(Error::InvalidInput("previous configuration epoch"));
            }
        }
        self.validate_configuration(&current)?;
        if let Some(previous) = &previous {
            self.validate_configuration(previous)?;
        }
        let mut desired: HashMap<i64, (&ReplicaInformation, Endpoint)> = HashMap::new();
        for replica in current.replicas.iter().chain(
            previous
                .as_ref()
                .filter(|configuration| configuration.write_quorum != 0)
                .into_iter()
                .flat_map(|configuration| configuration.replicas.iter()),
        ) {
            if replica.address.is_empty() || !replica.up || !replica.ready {
                continue;
            }
            let endpoint = self.validate_replica(replica)?;
            if let Some((old, address)) = desired.get(&replica.replica_id) {
                if old.incarnation != replica.incarnation || address.actor != endpoint.actor {
                    return Err(Error::InvalidInput("current/previous incarnation conflict"));
                }
            }
            desired.insert(replica.replica_id, (replica, endpoint));
        }
        let selected: HashSet<_> = current
            .replicas
            .iter()
            .chain(
                previous
                    .as_ref()
                    .filter(|pc| pc.write_quorum != 0)
                    .into_iter()
                    .flat_map(|pc| pc.replicas.iter()),
            )
            .map(|replica| replica.replica_id)
            .collect();
        let retiring: Vec<_> = self
            .peers
            .iter()
            .filter(|(id, peer)| peer.adopted && !selected.contains(id))
            .map(|(&id, _)| id)
            .collect();
        // A canceled callback is not disposed. Keep its ownership charged and
        // reject this configuration until the tracked job has actually joined.
        for id in &retiring {
            let peer = self.peers.get_mut(id).unwrap();
            if let Some(build) = peer
                .build
                .as_mut()
                .filter(|build| build.job || !build.disposal.is_complete())
            {
                build.cancellation.cancel();
                peer.cleanup_required = true;
                return Err(Error::ResourceLimit(
                    "retired configuration enumeration requires disposal",
                ));
            }
        }
        let additions = desired
            .iter()
            .filter(|(id, _)| !self.peers.contains_key(id))
            .count();
        if self.peers.len() - retiring.len() + additions > self.settings.connections {
            return Err(Error::ResourceLimit("peer sessions"));
        }
        for (&id, (_, endpoint)) in &desired {
            if self.peers.get(&id).is_some_and(|peer| {
                !same_endpoint(&peer.endpoint, endpoint)
                    && peer.build.as_ref().is_some_and(|build| build.job)
            }) {
                return Err(Error::ResourceLimit(
                    "old incarnation enumeration requires cleanup",
                ));
            }
        }
        if let Some(previous) = &self.previous {
            if let Some(progress) = self.progress_for(previous, true) {
                self.previous_quorum = self.previous_quorum.max(progress.quorum);
            }
        }
        for id in retiring {
            self.retire_peer(id, Error::Closed);
        }
        for (_, endpoint) in desired.values() {
            if let Some(old) = self.peers.get(&endpoint.actor.replica) {
                if old.endpoint.actor != endpoint.actor {
                    self.transport.unregister_peer(&old.endpoint.actor)?;
                }
            }
            self.transport.register_peer(endpoint)?;
        }
        for peer in self.peers.values_mut() {
            peer.configured = false;
        }
        for (id, (replica, endpoint)) in desired {
            let replace = self
                .peers
                .get(&id)
                .is_some_and(|peer| !same_endpoint(&peer.endpoint, &endpoint));
            if replace {
                let old = self.peers.get(&id).unwrap();
                if old.build.as_ref().is_some_and(|b| b.job) {
                    return Err(Error::ResourceLimit(
                        "old incarnation enumeration requires cleanup",
                    ));
                }
                self.retire_peer(id, Error::Closed);
                self.transport.register_peer(&endpoint)?;
            }
            if !self.peers.contains_key(&id) {
                let mut peer = self.new_peer(endpoint.clone(), replica.incarnation);
                if issued {
                    // This descriptor came from the entered, frozen runtime
                    // invocation, never from a diagnostic/public projection.
                    let initial = replica.progress.last.max(0);
                    peer.received = initial;
                    peer.applied = initial;
                    peer.maximum_sent = initial;
                    peer.native_catchup_prefix = initial;
                }
                self.peers.insert(id, peer);
            }
            let peer = self.peers.get_mut(&id).unwrap();
            peer.endpoint = endpoint;
            peer.configured = true;
            peer.adopted = true;
            if peer.build.as_ref().is_some_and(|build| {
                !build.job
                    && build.reply.is_none()
                    && peer.copy_applied == -1
                    && build.finish.is_some_and(|finish| peer.applied >= finish)
            }) {
                peer.build = None;
            }
        }
        self.current = Some(current);
        // Updating CC alone terminates the prior joint configuration, just as
        // the native UpdateCurrentReplicaSetConfiguration control does.
        self.previous = previous.filter(|configuration| configuration.write_quorum != 0);
        // Native UpdateCatchupCompletionLSN snapshots LastSequenceNumber at
        // every configuration installation, not merely previous apply quorum.
        self.catch_up_fence = self.catch_up_fence.max(self.queue.progress().assigned);
        if let Some(previous) = &self.previous {
            if let Some(progress) = self.progress_for(previous, true) {
                self.previous_quorum = self.previous_quorum.max(progress.quorum);
                self.catch_up_fence = self.catch_up_fence.max(progress.quorum);
            }
        }
        self.send_replication();
        Ok(())
    }

    fn new_peer(&mut self, endpoint: Endpoint, native_version: i64) -> Peer {
        self.session += 1;
        Peer {
            endpoint,
            native_version,
            session: self.session,
            configured: false,
            adopted: false,
            native_catchup_prefix: 0,
            received: 0,
            applied: 0,
            // A promoted primary may have an authoritative reconciled prefix
            // but no retained suffix to resend. Native existing peers still
            // ACK that prefix. It is an upper bound, never a peer vote; newer
            // receipts remain bounded by actual subsequent sends.
            maximum_sent: self.queue.progress().completed,
            receipt_seen: false,
            copy_received: 0,
            copy_applied: 0,
            maximum_copy_sent: 0,
            cleanup_required: false,
            build: None,
        }
    }

    fn build(&mut self, replica: ReplicaInformation, cancellation: Cancellation, reply: Reply<()>) {
        let result = self.prepare_build(&replica, cancellation.clone());
        match result {
            Ok(id) => {
                self.peers
                    .get_mut(&id)
                    .unwrap()
                    .build
                    .as_mut()
                    .unwrap()
                    .reply = Some(reply);
                self.send_start(id);
            }
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        }
    }

    fn prepare_build(
        &mut self,
        replica: &ReplicaInformation,
        cancellation: Cancellation,
    ) -> Result<i64> {
        if cancellation.is_cancelled() {
            return Err(Error::Closed);
        }
        self.state.require_primary()?;
        if self.control.is_some() {
            return Err(Error::InvalidInput("build requires reconciled primary"));
        }
        let endpoint = self.validate_replica(replica)?;
        let id = replica.replica_id;
        if self
            .peers
            .get(&id)
            .is_some_and(|peer| peer.build.is_some() || peer.cleanup_required)
        {
            return Err(Error::InvalidInput("previous build requires cleanup"));
        }
        if self
            .peers
            .values()
            .filter(|peer| peer.build.is_some())
            .count()
            >= self.settings.copies
        {
            return Err(Error::ResourceLimit("copy enumerations"));
        }
        if !self.peers.contains_key(&id) && self.peers.len() >= self.settings.connections {
            return Err(Error::ResourceLimit("peer sessions"));
        }
        let horizon = if self.capabilities.supports_copy_until_latest_lsn {
            self.queue.progress().assigned
        } else {
            self.queue.progress().committed.max(self.previous_quorum)
        };
        if horizon > self.queue.progress().assigned {
            return Err(Error::Protocol("copy horizon beyond assigned history"));
        }
        if horizon + 1 < self.queue.progress().first_retained
            && horizon < self.queue.progress().assigned
        {
            return Err(Error::ResourceLimit("copy replication history unavailable"));
        }
        // The owner and external submits hold the same admission mutex. Queued
        // writes already own their charges, so this probe covers either ordering
        // of a build/submit race, before any peer or transport state is changed.
        // Copy items may use this headroom until their real receipts release it;
        // competing writes must leave a whole next-enumeration slot available.
        let _headroom = self
            .shared
            .budget
            .acquire(maximum_copy_bytes(&self.settings))?;
        self.transport.register_peer(&endpoint)?;
        if self
            .peers
            .get(&id)
            .is_some_and(|peer| !same_endpoint(&peer.endpoint, &endpoint))
        {
            self.retire_peer(id, Error::Closed);
            self.transport.register_peer(&endpoint)?;
        }
        if !self.peers.contains_key(&id) {
            let peer = self.new_peer(endpoint, replica.incarnation);
            self.peers.insert(id, peer);
        }
        let peer = self.peers.get_mut(&id).unwrap();
        // A build is a new reliable sender, not permission to inherit a receipt.
        peer.received = 0;
        peer.applied = 0;
        peer.maximum_sent = 0;
        peer.receipt_seen = false;
        peer.copy_received = 0;
        peer.copy_applied = 0;
        peer.maximum_copy_sent = 0;
        peer.build = Some(Build {
            disposal: DisposalBatch::default(),
            epoch: self.epoch.unwrap(),
            horizon,
            start_sent: false,
            established: false,
            stream: None,
            job: false,
            next: 1,
            pending: BTreeMap::new(),
            eos: None,
            finish: None,
            cancellation,
            reply: None,
        });
        Ok(id)
    }

    fn remove(&mut self, replica: ReplicaInformation, reason: ReplicaRemoval) -> Result<()> {
        let endpoint: Endpoint = replica.address.parse()?;
        if endpoint.actor.partition != self.endpoint.actor.partition
            || endpoint.actor.replica != replica.replica_id
        {
            return Err(Error::InvalidInput("remove identity mismatch"));
        }
        if reason == ReplicaRemoval::Idle {
            if self
                .tombstones
                .contains(&(endpoint.actor, replica.incarnation))
            {
                return Ok(());
            }
            let adopted = self
                .peers
                .get(&replica.replica_id)
                .is_some_and(|peer| peer.configured && !peer.cleanup_required);
            if !adopted && self.tombstones.len() >= self.settings.queue_operations {
                return Err(Error::ResourceLimit("replica removal tombstones"));
            }
        }
        if let Some(peer) = self.peers.get_mut(&replica.replica_id) {
            if peer.endpoint.actor != endpoint.actor || peer.native_version != replica.incarnation {
                return Err(Error::InvalidInput("stale remove incarnation"));
            }
            // RAP may adopt an idle build into CC before its delayed RemoveIdle
            // arrives. That message no longer owns this configured session.
            if peer.adopted && !peer.cleanup_required {
                return Ok(());
            }
            if let Some(build) = peer.build.as_mut() {
                build.cancellation.cancel();
                if build.job || !build.disposal.is_complete() {
                    peer.cleanup_required = true;
                    return Err(Error::ResourceLimit("enumeration disposal still pending"));
                }
            }
            self.retire_peer(replica.replica_id, Error::Closed);
        }
        if reason == ReplicaRemoval::Idle {
            self.tombstones
                .insert((endpoint.actor, replica.incarnation));
        }
        Ok(())
    }

    fn retire_peer(&mut self, id: i64, error: Error) {
        if let Some(mut peer) = self.peers.remove(&id) {
            let _ = self.transport.unregister_peer(&peer.endpoint.actor);
            if let Some(mut build) = peer.build.take() {
                build.cancellation.cancel();
                if let Some(reply) = build.reply.take() {
                    let _ = reply.send(Err(error));
                }
            }
        }
    }

    fn send(&self, endpoint: &Endpoint, body: Body) -> Result<()> {
        self.transport.send(Packet {
            from: self.endpoint.clone(),
            to: endpoint.actor,
            body,
        })
    }

    fn send_start(&mut self, id: i64) {
        let Some(peer) = self.peers.get(&id) else {
            return;
        };
        let Some(build) = &peer.build else { return };
        if build.established || peer.cleanup_required {
            return;
        }
        let horizon = build.horizon;
        if self
            .send(
                &peer.endpoint,
                Body::StartCopy {
                    epoch: build.epoch,
                    target: id,
                    start: horizon + 1,
                },
            )
            .is_ok()
        {
            let peer = self.peers.get_mut(&id).unwrap();
            peer.maximum_sent = horizon;
            peer.build.as_mut().unwrap().start_sent = true;
        }
    }

    fn send_replication(&mut self) {
        self.send_replication_mode(false);
    }

    fn send_replication_mode(&mut self, retransmit: bool) {
        if self.state.role() != ReplicaRole::Primary || self.control.is_some() {
            return;
        }
        let progress = self.queue.progress();
        let primary_epoch = self.epoch.unwrap();
        for peer in self.peers.values_mut() {
            if peer.cleanup_required
                || peer.build.as_ref().is_some_and(|build| !build.established)
                || (!peer.configured && peer.build.is_none())
            {
                continue;
            }
            let mut from = peer
                .received
                .saturating_add(1)
                .max(peer.build.as_ref().map_or(1, |build| build.horizon + 1));
            if !retransmit {
                // New admission/progress sends only the unsent suffix. A
                // duplicate cumulative ACK must not amplify into another copy
                // of every outstanding operation and starve newer data.
                from = from.max(peer.maximum_sent.saturating_add(1));
            }
            if from < progress.first_retained && from <= progress.assigned {
                if !peer.receipt_seen && peer.build.is_none() {
                    // A promoted active peer can already own this authoritative
                    // prefix. Sending the retained suffix grants no vote until
                    // an explicit receipt within the sent boundary arrives.
                    from = progress.first_retained;
                } else {
                    peer.cleanup_required = true;
                    if let Some(build) = &mut peer.build {
                        if let Some(reply) = build.reply.take() {
                            let _ = reply
                                .send(Err(Error::ResourceLimit("replication history unavailable")));
                        }
                    }
                    continue;
                }
            }
            for entry in self
                .queue
                .range(from)
                .take(self.settings.provider_operations)
            {
                let packet = Packet {
                    from: self.endpoint.clone(),
                    to: peer.endpoint.actor,
                    body: Body::Replication {
                        primary_epoch,
                        operation_epoch: entry.epoch,
                        operations: vec![WireOperation {
                            sequence: entry.sequence,
                            kind: NativeOperationKind::Normal,
                            atomic_group: -1,
                            data: entry.data.to_segments(),
                        }],
                        batch_end: entry.sequence,
                        completed: progress.completed,
                    },
                };
                if self.transport.send(packet).is_err() {
                    break;
                }
                peer.maximum_sent = peer.maximum_sent.max(entry.sequence);
            }
        }
        self.start_prefix_replay();
    }

    fn start_prefix_replay(&mut self) {
        if !self.provider.as_ref().unwrap().has_replay() {
            return;
        }
        let progress = self.queue.progress();
        if self.replay_job || Instant::now() < self.replay_next || !self.prefix_replay_needed() {
            return;
        }
        let Ok(charge) = self
            .shared
            .budget
            .acquire(maximum_copy_bytes(&self.settings))
        else {
            self.replay_rearm_pending = true;
            return;
        };
        let permit = match self.shared.execution.reserve(
            CallLane::Provider,
            CallOrigin {
                engine: self.shared.engine_id,
                generation: self.shared.generation,
                session: 0,
            },
            self.settings.callback_timeout,
            false,
        ) {
            Ok(permit) => permit,
            Err(_) => {
                self.replay_rearm_pending = true;
                return;
            }
        };
        let provider = self.provider.as_ref().unwrap().clone();
        let sequence = progress.assigned;
        let epoch = self.epoch.unwrap();
        let revision = self.shared.revision.load(Ordering::Acquire);
        let deadline = self.settings.callback_timeout;
        self.replay_job = true;
        self.replay_next = Instant::now() + self.settings.retry;
        let mut call = provider_call(
            permit,
            &mut self.starts,
            &mut self.dispositions,
            async move {
                provider
                    .replication_checkpoint(sequence, Cancellation::default())
                    .await
                    .map(|operation| JobValue::Replay(operation, charge))
            },
        );
        self.jobs.spawn(async move {
            let result = match timeout(deadline, &mut call).await {
                Ok(result) => result,
                Err(_) => {
                    call.cancel_and_wait().await;
                    Err(Error::Timeout)
                }
            };
            (
                Job::Replay {
                    revision,
                    sequence,
                    epoch,
                },
                result,
            )
        });
    }

    fn prefix_replay_needed(&self) -> bool {
        let progress = self.queue.progress();
        self.provider
            .as_ref()
            .is_some_and(|provider| provider.has_replay())
            && self.state.role() == ReplicaRole::Primary
            && !self.replay_rearm_pending
            && self.control.is_none()
            && progress.assigned > 0
            && progress.completed == progress.assigned
            && self.queue.get(progress.assigned).is_none()
            && self.peers.values().any(|peer| {
                peer.configured
                    && !peer.cleanup_required
                    && peer.build.is_none()
                    && !peer.receipt_seen
            })
    }

    fn send_copies(&mut self) {
        for peer in self.peers.values_mut() {
            if peer.cleanup_required {
                continue;
            }
            let Some(build) = &peer.build else { continue };
            for (&sequence, copy) in build.pending.iter().take(self.settings.provider_operations) {
                if self
                    .transport
                    .send(Packet {
                        from: self.endpoint.clone(),
                        to: peer.endpoint.actor,
                        body: Body::Copy {
                            epoch: build.epoch,
                            target: peer.endpoint.actor.replica,
                            sequence,
                            data: copy.data.to_segments(),
                            last: copy.last,
                        },
                    })
                    .is_err()
                {
                    break;
                }
                peer.maximum_copy_sent = peer.maximum_copy_sent.max(sequence);
            }
        }
    }

    fn retry(&mut self) {
        let ids: Vec<_> = self.peers.keys().copied().collect();
        for id in ids {
            self.send_start(id);
        }
        self.send_copies();
        self.send_replication_mode(true);
        if self.state.role() == ReplicaRole::Primary {
            for peer in self.peers.values() {
                if !peer.cleanup_required {
                    let _ = self.send(&peer.endpoint, Body::RequestAck);
                }
            }
        } else {
            self.send_ack();
        }
    }
}

impl Owner {
    fn packet(&mut self, packet: Packet, source: SourceTarget) {
        #[cfg(test)]
        if let Some((entered, resume)) = self.shared.ingress_pause.lock().unwrap().take() {
            entered.send(()).unwrap();
            resume
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
        }
        if !source.matches(&packet.from) {
            return;
        }
        if packet.to != self.endpoint.actor
            || packet.from.actor.partition != self.endpoint.actor.partition
            || packet.from.actor == self.endpoint.actor
        {
            return;
        }
        let from = packet.from;
        match packet.body {
            Body::StartCopy {
                epoch,
                target,
                start,
            } => {
                if target != self.endpoint.actor.replica
                    || start <= 0
                    || !self.state.has_secondary()
                    || self.control.is_some()
                    || self.epoch.is_none_or(|minimum| epoch < minimum)
                {
                    return;
                }
                if let Some(copy) = &self.secondary {
                    if epoch == copy.copy_epoch && copy.primary == from && copy.horizon == start - 1
                    {
                        self.secondary.as_mut().unwrap().source = Some(source);
                        self.send_ack();
                    } else if epoch > copy.copy_epoch {
                        self.fail(Error::Protocol(
                            "new copy epoch requires a new secondary lifetime",
                        ));
                    }
                    return;
                }
                if self.dispatched > self.queue.progress().applied {
                    self.fail(Error::Protocol(
                        "copy cannot replace dispatched replication",
                    ));
                    return;
                }
                if self.transport.register_peer(&from).is_err() {
                    return;
                }
                let initialized = if self.queue.is_initialized() {
                    self.queue.reset(start - 1)
                } else {
                    self.queue.initialize(start - 1)
                };
                if initialized.is_err() {
                    return;
                }
                self.shared.revision.fetch_add(1, Ordering::AcqRel);
                self.charges.clear();
                self.dispatched = start - 1;
                self.announced_completed = 0;
                self.copy_done = false;
                self.provider_epoch = None;
                self.secondary = Some(SecondaryCopy {
                    primary: from,
                    source: Some(source),
                    primary_epoch: epoch,
                    copy_epoch: epoch,
                    horizon: start - 1,
                    queue: OperationQueue::new(self.settings.clone(), 0).unwrap(),
                    charges: BTreeMap::new(),
                    dispatched: 0,
                    eos: None,
                });
                self.send_ack();
            }
            Body::Replication {
                primary_epoch,
                operation_epoch,
                operations,
                completed,
                ..
            } => {
                if self
                    .control
                    .as_ref()
                    .is_some_and(|control| matches!(control.kind, ControlKind::Epoch { .. }))
                {
                    // The native control froze its admitted receive boundary.
                    // Later packets cannot extend that drain or change history.
                    return;
                }
                if operation_epoch > primary_epoch
                    || operations
                        .iter()
                        .any(|op| op.kind != NativeOperationKind::Normal || op.atomic_group != -1)
                {
                    return;
                }
                if self.state.role() == ReplicaRole::ActiveSecondary
                    && self.copy_done
                    && self.secondary.is_none()
                    && self.control.is_none()
                    && self.epoch == Some(primary_epoch)
                    && self.transport.register_peer(&from).is_ok()
                {
                    self.secondary = Some(SecondaryCopy {
                        primary: from.clone(),
                        source: Some(source.clone()),
                        primary_epoch,
                        copy_epoch: primary_epoch,
                        horizon: self.queue.progress().applied,
                        queue: OperationQueue::new(self.settings.clone(), 1).unwrap(),
                        charges: BTreeMap::new(),
                        dispatched: 1,
                        eos: Some(1),
                    });
                    self.copy_tx.take();
                }
                if self.state.role() == ReplicaRole::ActiveSecondary
                    && self.copy_done
                    && self.control.is_none()
                    && self.epoch == Some(primary_epoch)
                    && self.secondary.as_ref().is_some_and(|copy| {
                        primary_epoch > copy.primary_epoch && copy.primary != from
                    })
                    && self.transport.register_peer(&from).is_ok()
                {
                    let copy = self.secondary.as_mut().unwrap();
                    copy.primary = from.clone();
                    copy.primary_epoch = primary_epoch;
                }
                if !self.valid_primary(&from, primary_epoch) {
                    return;
                }
                let copy = self.secondary.as_mut().unwrap();
                copy.primary_epoch = primary_epoch;
                copy.source = Some(source);
                for operation in operations {
                    if operation.sequence <= self.dispatched {
                        if let Some(old) = self.queue.get(operation.sequence) {
                            if old.epoch != operation_epoch
                                || old.data.to_segments() != operation.data
                            {
                                self.fail(Error::Protocol("conflicting dispatched replication"));
                                return;
                            }
                        }
                        continue;
                    }
                    if self
                        .provider_epoch
                        .is_some_and(|epoch| operation_epoch < epoch)
                    {
                        continue;
                    }
                    let data = match OperationData::with_settings(operation.data, &self.settings) {
                        Ok(data) => data,
                        Err(_) => return,
                    };
                    let exists = self.queue.get(operation.sequence).is_some();
                    let charge = if exists {
                        None
                    } else {
                        match self.shared.budget.acquire_data(
                            data.retained_bytes(),
                            &self.settings,
                            !self.copy_done,
                        ) {
                            Ok(charge) => Some(charge),
                            Err(_) => break,
                        }
                    };
                    match self
                        .queue
                        .receive(operation.sequence, operation_epoch, data)
                    {
                        Ok(true) => {
                            self.charges
                                .insert(operation.sequence, Arc::new(charge.unwrap()));
                        }
                        Ok(false) => {}
                        Err(error)
                            if error.kind() == fube_core::ErrorKind::ReplicationQueueFull
                                || matches!(error, Error::ResourceLimit("receive gap")) =>
                        {
                            break
                        }
                        Err(error) => {
                            self.fail(error);
                            return;
                        }
                    }
                }
                self.announced_completed = self.announced_completed.max(completed);
                self.send_ack();
            }
            Body::Copy {
                epoch,
                target,
                sequence,
                data,
                last,
            } => {
                // Copy retains StartCopy's epoch even when the same sender
                // pipelines replication in a newer primary epoch.
                if target != self.endpoint.actor.replica
                    || !self.state.has_secondary()
                    || self.epoch.is_none_or(|minimum| epoch < minimum)
                    || self
                        .secondary
                        .as_ref()
                        .is_none_or(|copy| copy.primary != from || copy.copy_epoch != epoch)
                {
                    return;
                }
                // This profile deliberately retains native legacy null EOS:
                // an ordinary empty operation is data, an empty last item is not.
                if last && !data.is_empty() {
                    self.fail(Error::Protocol("nonempty legacy copy EOS"));
                    return;
                }
                let Some(copy) = &mut self.secondary else {
                    return;
                };
                copy.source = Some(source);
                if last && copy.queue.progress().assigned > sequence
                    || !last && copy.eos == Some(sequence)
                {
                    self.fail(Error::Protocol("copy EOS conflicts with buffered data"));
                    return;
                }
                if copy
                    .eos
                    .is_some_and(|end| sequence > end || (last && sequence != end))
                {
                    self.fail(Error::Protocol("copy after EOS"));
                    return;
                }
                let data = match OperationData::with_settings(data, &self.settings) {
                    Ok(data) => data,
                    Err(_) => return,
                };
                let charge = if copy.queue.get(sequence).is_some()
                    || sequence <= copy.queue.progress().completed
                {
                    None
                } else {
                    match self.shared.budget.acquire(data.retained_bytes()) {
                        Ok(charge) => Some(charge),
                        Err(_) => return,
                    }
                };
                match copy.queue.receive(sequence, epoch, data) {
                    Ok(true) => {
                        copy.charges.insert(sequence, Arc::new(charge.unwrap()));
                        if last {
                            copy.eos = Some(sequence);
                        }
                    }
                    Ok(false) => {}
                    Err(error)
                        if error.kind() == fube_core::ErrorKind::ReplicationQueueFull
                            || matches!(error, Error::ResourceLimit("receive gap")) =>
                    {
                        return
                    }
                    Err(error) => {
                        self.fail(error);
                        return;
                    }
                }
                self.send_ack();
            }
            Body::Ack {
                received,
                applied,
                copy_received,
                copy_applied,
                error,
            } => {
                self.peer_ack(from, received, applied, copy_received, copy_applied, error);
            }
            Body::RequestAck => {
                if self
                    .secondary
                    .as_ref()
                    .is_some_and(|copy| copy.primary == from)
                {
                    self.secondary.as_mut().unwrap().source = Some(source);
                    self.send_ack();
                }
            }
            Body::InduceFault {
                target,
                incarnation,
                ..
            } => {
                if target == self.endpoint.actor.replica
                    && incarnation == self.endpoint.actor.incarnation
                    && self
                        .secondary
                        .as_ref()
                        .is_some_and(|copy| copy.primary == from)
                {
                    self.fail(Error::Protocol("primary induced replica fault"));
                }
            }
            // Native volatile mode never initiates persisted copy context.
            Body::CopyContext { .. } | Body::CopyContextAck { .. } => {}
        }
    }

    fn valid_primary(&self, from: &Endpoint, epoch: Epoch) -> bool {
        self.state.has_secondary()
            && self.epoch.is_some_and(|minimum| epoch >= minimum)
            && self
                .secondary
                .as_ref()
                .is_some_and(|copy| copy.primary == *from && epoch >= copy.primary_epoch)
    }

    fn peer_ack(
        &mut self,
        from: Endpoint,
        received: i64,
        applied: i64,
        mut copy_received: i64,
        mut copy_applied: i64,
        error: i32,
    ) {
        if self.state.role() != ReplicaRole::Primary || self.control.is_some() {
            return;
        }
        let Some(peer) = self.peers.get_mut(&from.actor.replica) else {
            return;
        };
        // ACK has no epoch. Its identity/session, maximum legitimately sent
        // boundaries and monotone receipts are the available native fences.
        if peer.endpoint.actor != from.actor
            || peer.endpoint.address != from.address
            || peer.cleanup_required
            || received < peer.received
            || applied < peer.applied
            || received > peer.maximum_sent
            || applied > received
            || applied < 0
            || copy_received < -1
            || copy_applied < -1
            || (copy_applied == -1 && copy_received != -1)
            || (copy_received >= 0 && copy_applied > copy_received)
        {
            return;
        }
        if let Some(build) = &peer.build {
            if !build.start_sent {
                return;
            }
            if !build.established {
                // StartCopy is the receipt proof for the horizon only. A
                // retrying secondary may report an old partial/finished copy;
                // that establishes contact, never the new copy's progress.
                copy_received = 0;
                copy_applied = 0;
            }
            if peer.copy_received == -1 && copy_received != -1
                || peer.copy_applied == -1 && copy_applied != -1
                || peer.copy_received >= 0
                    && copy_received >= 0
                    && copy_received < peer.copy_received
                || peer.copy_applied >= 0 && copy_applied >= 0 && copy_applied < peer.copy_applied
                || copy_received > peer.maximum_copy_sent
                || copy_applied > peer.maximum_copy_sent
                || ((copy_received == -1 || copy_applied == -1)
                    && build.eos.is_none_or(|eos| eos > peer.maximum_copy_sent))
            {
                return;
            }
        } else if copy_received != -1 || copy_applied != -1 {
            // A configured sender without a build cannot invent copy state.
            return;
        }
        if error != 0 {
            peer.cleanup_required = true;
            if let Some(build) = &mut peer.build {
                build.cancellation.cancel();
                if let Some(reply) = build.reply.take() {
                    let _ = reply.send(Err(Error::Remote {
                        code: error as i64,
                        message: "secondary replication error".into(),
                    }));
                }
            }
            return;
        }
        let receive_advanced = received > peer.received;
        let establishing = peer.build.as_ref().is_some_and(|build| !build.established);
        peer.received = received;
        peer.applied = applied;
        peer.receipt_seen = true;
        peer.copy_received = copy_received;
        peer.copy_applied = copy_applied;
        if let Some(build) = &mut peer.build {
            if !build.established && received >= build.horizon {
                build.established = true;
            }
            let through = if copy_received == -1 {
                build.eos.unwrap_or(0)
            } else {
                copy_received
            };
            build.pending.retain(|sequence, _| *sequence > through);
        }
        if receive_advanced || establishing {
            self.send_replication();
        }
    }

    fn send_ack(&self) {
        let Some(copy) = &self.secondary else { return };
        let copy_progress = copy.queue.progress();
        let received_all = copy.eos.is_some_and(|eos| copy_progress.received >= eos);
        let applied_all = copy.eos.is_some_and(|eos| copy_progress.applied >= eos);
        let body = Body::Ack {
            received: self.queue.progress().received,
            applied: if self.copy_done {
                self.queue.progress().applied
            } else {
                0
            },
            copy_received: if received_all {
                -1
            } else {
                copy_progress.received
            },
            copy_applied: if applied_all {
                -1
            } else {
                copy_progress.applied
            },
            error: 0,
        };
        let packet = Packet {
            from: self.endpoint.clone(),
            to: copy.primary.actor,
            body,
        };
        let _ = if let Some(source) = &copy.source {
            self.transport.send_bound(packet, source)
        } else {
            // A native membership projection may precede any inbound session;
            // it is intentional outbound policy, not a reconstructed reply grant.
            self.transport.send(packet)
        };
    }

    fn operation(
        &self,
        copy: bool,
        sequence: i64,
        epoch: Epoch,
        data: OperationData,
    ) -> Result<(Operation, Arc<OwnedSemaphorePermit>)> {
        let permit = Arc::new(
            self.shared
                .callbacks
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::ResourceLimit("dispatched provider operations"))?,
        );
        let capture_permit = permit.clone();
        let charge = if copy {
            self.secondary
                .as_ref()
                .and_then(|copy| copy.charges.get(&sequence))
        } else {
            self.charges.get(&sequence)
        }
        .cloned()
        .ok_or(Error::Protocol("dispatch lost its data ownership charge"))?;
        let shared: Weak<Shared> = Arc::downgrade(&self.shared);
        let revision = self.shared.revision.load(Ordering::Acquire);
        let sender = self.ack_tx.clone();
        Ok((
            Operation {
                sequence,
                epoch,
                data,
                acknowledgment: Acknowledgment::new(move || {
                    let _keep_permit_until_capture_disposal = &capture_permit;
                    let _keep_bytes_until_capture_disposal = &charge;
                    let shared = shared.upgrade().ok_or(Error::Closed)?;
                    if shared.stopped.load(Ordering::Acquire)
                        || shared.revision.load(Ordering::Acquire) != revision
                    {
                        return Err(Error::Closed);
                    }
                    sender
                        .try_send(ApplyAck {
                            revision,
                            copy,
                            sequence,
                        })
                        .map_err(|_| Error::Closed)
                }),
            },
            permit,
        ))
    }

    fn apply_ack(&mut self, ack: ApplyAck) -> Result<()> {
        if ack.revision != self.shared.revision.load(Ordering::Acquire) {
            return Ok(());
        }
        if ack.copy {
            let copy = self.secondary.as_mut().ok_or(Error::Closed)?;
            if ack.sequence > copy.dispatched {
                return Err(Error::Protocol("copy ACK beyond dispatch"));
            }
            copy.queue.acknowledge(ack.sequence)?;
        } else {
            if ack.sequence > self.dispatched {
                return Err(Error::Protocol("replication ACK beyond dispatch"));
            }
            self.queue.acknowledge(ack.sequence)?;
        }
        self.apply_deadlines.remove(&(ack.copy, ack.sequence));
        self.dispatch_permits.remove(&(ack.copy, ack.sequence));
        self.send_ack();
        Ok(())
    }

    fn dispatch(&mut self) -> Result<()> {
        if !self.state.has_secondary() {
            return Ok(());
        }
        loop {
            let next_copy = self.secondary.as_ref().and_then(|copy| {
                let next = copy.dispatched + 1;
                if next <= copy.queue.progress().received {
                    copy.queue
                        .get(next)
                        .map(|entry| (entry.clone(), copy.eos == Some(next)))
                } else {
                    None
                }
            });
            let Some((entry, eos)) = next_copy else { break };
            if eos {
                let copy = self.secondary.as_mut().unwrap();
                copy.dispatched = entry.sequence;
                copy.queue.acknowledge(entry.sequence)?;
                break;
            }
            let (operation, permit) =
                match self.operation(true, entry.sequence, entry.epoch, entry.data) {
                    Ok(operation) => operation,
                    Err(Error::ResourceLimit(_)) => break,
                    Err(error) => return Err(error),
                };
            let sender = self.copy_tx.as_ref().ok_or(Error::Closed)?;
            match sender.try_send(operation) {
                Ok(()) => {
                    self.dispatch_permits.insert((true, entry.sequence), permit);
                    self.secondary.as_mut().unwrap().dispatched = entry.sequence;
                    self.apply_deadlines
                        .insert((true, entry.sequence), Instant::now());
                }
                Err(mpsc::error::TrySendError::Full(_)) => break,
                Err(_) => return Err(Error::Closed),
            }
        }

        if let Some(copy) = &mut self.secondary {
            let applied = copy.queue.progress().applied;
            if applied > copy.queue.progress().completed {
                copy.queue.commit(applied)?;
                copy.queue.complete(applied)?;
                copy.queue.release_through(applied)?;
                copy.charges.retain(|sequence, _| *sequence > applied);
            }
            if copy.eos.is_some_and(|eos| applied >= eos) {
                self.copy_done = true;
                self.copy_tx.take();
            }
        }
        let drain_boundary = match self.control.as_ref() {
            Some(Control {
                kind: ControlKind::Epoch { boundary, .. },
                running: false,
                drain_barrier: None,
                ..
            }) if self.state.role() != ReplicaRole::Primary => *boundary,
            Some(_) => {
                self.send_ack();
                return Ok(());
            }
            None => self.queue.progress().received,
        };
        if !self.copy_done {
            self.send_ack();
            return Ok(());
        }
        loop {
            let next = self.dispatched + 1;
            if next > self.queue.progress().received.min(drain_boundary) {
                break;
            }
            let entry = self
                .queue
                .get(next)
                .ok_or(Error::Protocol("missing received dispatch entry"))?
                .clone();
            if self.provider_epoch.is_none() {
                // Node admission and original operation epochs are different.
                // In canceled-swap history the first original epoch can precede
                // StartCopy; do not advance the real provider before seeing it.
                let copy_epoch = self.secondary.as_ref().unwrap().copy_epoch;
                self.provider_epoch = Some(entry.epoch.min(copy_epoch));
            }
            if self.provider_epoch != Some(entry.epoch) {
                if self.provider_epoch.is_some_and(|epoch| entry.epoch < epoch) {
                    return Err(Error::Protocol("operation original epoch regressed"));
                }
                if let Some(control) = self.control.as_mut() {
                    control.drain_barrier = Some((entry.epoch, next - 1));
                    break;
                }
                self.control = Some(Control {
                    kind: ControlKind::Barrier {
                        epoch: entry.epoch,
                        boundary: next - 1,
                    },
                    cancellation: Cancellation::default(),
                    running: false,
                    started: Instant::now(),
                    drain_barrier: None,
                    execution: None,
                    disposal: DisposalBatch::default(),
                });
                break;
            }
            let (operation, permit) =
                match self.operation(false, entry.sequence, entry.epoch, entry.data) {
                    Ok(operation) => operation,
                    Err(Error::ResourceLimit(_)) => break,
                    Err(error) => return Err(error),
                };
            let sender = self.replication_tx.as_ref().ok_or(Error::Closed)?;
            match sender.try_send(operation) {
                Ok(()) => {
                    self.dispatch_permits
                        .insert((false, entry.sequence), permit);
                    self.dispatched = entry.sequence;
                    self.apply_deadlines
                        .insert((false, entry.sequence), Instant::now());
                }
                Err(mpsc::error::TrySendError::Full(_)) => break,
                Err(_) => return Err(Error::Closed),
            }
        }
        self.send_ack();
        Ok(())
    }
}

impl Owner {
    fn project_native_primary(&mut self) -> Result<()> {
        if self.state.role() != ReplicaRole::ActiveSecondary
            || !self.copy_done
            || self.control.is_some()
        {
            return Ok(());
        }
        let Some((epoch, primary)) = self.membership()?.primary else {
            return Ok(());
        };
        if Some(epoch) != self.epoch {
            return Ok(());
        }
        let mut endpoint = self.validate_replica(&primary)?;
        // REFrom has actor/address only; public transport IDs are not identity.
        endpoint.transport_id = None;
        if self.secondary.as_ref().is_some_and(|copy| {
            same_endpoint(&copy.primary, &endpoint) && copy.primary_epoch == epoch
        }) {
            return Ok(());
        }
        if self
            .secondary
            .as_ref()
            .is_some_and(|copy| copy.primary_epoch > epoch)
        {
            return Ok(());
        }
        if let Some(copy) = &self.secondary {
            if copy.primary.actor != endpoint.actor {
                self.transport.unregister_peer(&copy.primary.actor)?;
            }
        }
        self.transport.register_peer(&endpoint)?;
        if let Some(copy) = self.secondary.as_mut() {
            if !same_endpoint(&copy.primary, &endpoint) {
                copy.source = None;
            }
            copy.primary = endpoint;
            copy.primary_epoch = epoch;
        } else {
            // This is an already reconciled active replica, NOT a new copy.
            // No provider data, progress or ACK is synthesized.
            self.secondary = Some(SecondaryCopy {
                primary: endpoint,
                source: None,
                primary_epoch: epoch,
                copy_epoch: epoch,
                horizon: self.queue.progress().applied,
                queue: OperationQueue::new(self.settings.clone(), 1)?,
                charges: BTreeMap::new(),
                dispatched: 1,
                eos: Some(1),
            });
            self.copy_tx.take();
        }
        self.send_ack();
        Ok(())
    }

    fn advance(&mut self) -> Result<()> {
        self.project_native_primary()?;
        // RAP can complete a native singleton Primary without a separate
        // Update*ReplicaSetConfiguration callback. Project only its actual
        // stable singleton view; role alone (or standalone binding) is not proof.
        if self.current.is_none()
            && self.control.is_none()
            && self.state.role() == ReplicaRole::Primary
            && self.copy_done
        {
            if let Some(epoch) = self.membership().ok().and_then(|facts| facts.singleton) {
                if Some(epoch) == self.epoch {
                    self.current = Some(ReplicaSetConfiguration {
                        epoch,
                        replicas: Vec::new(),
                        write_quorum: 1,
                        local_member: true,
                    });
                }
            }
        }
        if self
            .apply_deadlines
            .values()
            .any(|started| started.elapsed() >= self.settings.callback_timeout)
        {
            return Err(Error::Timeout);
        }
        if let Some(control) = &self.control {
            if control.cancellation.is_cancelled() {
                return Err(Error::Protocol("epoch/data-loss drain canceled"));
            }
            if control.started.elapsed() >= self.settings.callback_timeout {
                control.cancellation.cancel();
                return Err(Error::Timeout);
            }
        }
        self.start_control();
        let mut configurations = Vec::new();
        for pending in std::mem::take(&mut self.configurations) {
            if pending.disposal.is_complete() {
                let result = if pending.cancellation.is_cancelled() {
                    Err(Error::Closed)
                } else if Instant::now() >= pending.deadline {
                    Err(Error::Timeout)
                } else {
                    pending.result.and(pending.disposal.result())
                };
                let _ = pending.reply.send(result);
            } else {
                configurations.push(pending);
            }
        }
        self.configurations = configurations;
        let mut removals = Vec::new();
        for mut removal in std::mem::take(&mut self.removals) {
            let cleanup = removal.reply.cleanup.clone();
            let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
            if !removal.disposal.is_complete() {
                removals.push(removal);
                continue;
            }
            let result = match removal.result.take() {
                Some(result) => result,
                None => {
                    let capture = self.shared.disposal.capture();
                    let result = self.remove(removal.replica.clone(), removal.reason);
                    removal.disposal.append(capture.finish());
                    result
                }
            };
            if matches!(
                result,
                Err(Error::ResourceLimit("enumeration disposal still pending"))
            ) {
                removals.push(removal);
            } else if !removal.disposal.is_complete() {
                removal.result = Some(result);
                removals.push(removal);
            } else {
                let result = if removal.cancellation.is_cancelled() {
                    Err(Error::Closed)
                } else if Instant::now() >= removal.deadline {
                    Err(Error::Timeout)
                } else {
                    result.and(removal.disposal.result())
                };
                let _ = removal.reply.send(result);
            }
        }
        self.removals = removals;
        self.dispatch()?;
        self.start_control();
        if self.state.role() == ReplicaRole::Primary && self.control.is_none() {
            self.update_commit()?;
            self.advance_builds()?;
        }
        if self.state.role() != ReplicaRole::Primary {
            let release = self
                .announced_completed
                .min(self.queue.progress().applied)
                .max(self.queue.progress().completed);
            if self.copy_done && release > self.queue.progress().completed {
                self.queue.commit(release)?;
                self.queue.complete(release)?;
                self.queue.release_through(release)?;
                self.charges.retain(|sequence, _| *sequence > release);
            }
        }
        let current = self
            .current
            .as_ref()
            .and_then(|current| self.progress_for(current, false));
        let catchup_current = self.current.as_ref().and_then(|configuration| {
            configuration_progress(configuration, self.queue.progress().assigned, false, |id| {
                self.peers
                    .get(&id)
                    .filter(|peer| !peer.cleanup_required)
                    .map(|peer| PeerProgress {
                        received: peer.received.max(peer.native_catchup_prefix),
                        applied: peer.applied.max(peer.native_catchup_prefix),
                    })
            })
        });
        let ready_quorum = catchup_current.is_some_and(|progress| {
            progress.quorum >= self.catch_up_fence
                && self
                    .current
                    .as_ref()
                    .unwrap()
                    .replicas
                    .iter()
                    .filter(|replica| replica.must_catch_up)
                    .all(|replica| {
                        self.peers.get(&replica.replica_id).is_some_and(|peer| {
                            !peer.cleanup_required
                                && peer.applied.max(peer.native_catchup_prefix) >= progress.quorum
                                && peer.configured
                                && replica.up
                                && replica.ready
                        })
                    })
        });
        // Native ALL is the CC all-apply frontier, not combined PC commitment
        // or the WRITE must-catch-up constraint. CC<=1 resolves to latest.
        let ready_all =
            current.is_some_and(|progress| progress.all_applied >= self.queue.progress().assigned);
        let mut pending = Vec::new();
        for waiter in self.catchups.drain(..) {
            if waiter.cancellation.is_cancelled() {
                let _ = waiter.reply.send(Err(Error::Closed));
            } else if self.state.role() != ReplicaRole::Primary {
                let _ = waiter
                    .reply
                    .send(Err(Error::InvalidInput("catch-up role retired")));
            } else if match waiter.mode {
                CatchUpMode::All => ready_all,
                CatchUpMode::Write => ready_quorum,
                CatchUpMode::Invalid => false,
            } {
                let _ = waiter.reply.send(Ok(()));
            } else if !waiter.reply.is_closed() {
                pending.push(waiter);
            }
        }
        self.catchups = pending;
        Ok(())
    }

    fn start_control(&mut self) {
        let cleanup = self.control.as_ref().and_then(Control::cleanup);
        let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
        let Some(control) = &mut self.control else {
            return;
        };
        if control.running {
            return;
        }
        let boundary = control
            .drain_barrier
            .map(|(_, boundary)| boundary)
            .unwrap_or_else(|| match &control.kind {
                ControlKind::Epoch { boundary, .. } | ControlKind::Barrier { boundary, .. } => {
                    *boundary
                }
                ControlKind::Loss(_) => self.dispatched,
            });
        if matches!(&control.kind, ControlKind::Epoch { role, .. } if *role != ReplicaRole::Primary)
            && self.state.role() == ReplicaRole::Primary
        {
            if matches!(
                &control.kind,
                ControlKind::Epoch {
                    role: ReplicaRole::None,
                    ..
                }
            ) && (self.replay_job
                || self.dispositions.iter().any(|record| !record.is_finished()))
            {
                return;
            }
            if self.peers.values().any(|peer| {
                peer.build
                    .as_ref()
                    .is_some_and(|build| build.job || !build.disposal.is_complete())
            }) {
                return;
            }
            let capture = self.shared.disposal.capture();
            for peer in self.peers.values_mut() {
                if let Some(build) = peer.build.as_mut() {
                    build.stream = None;
                    build.pending.clear();
                    if let Some(reply) = build.reply.take() {
                        let _ = reply.send(Err(Error::Closed));
                    }
                }
            }
            control.disposal.append(capture.finish());
        }
        if !control.disposal.is_complete() {
            return;
        }
        if matches!(
            &control.kind,
            ControlKind::Epoch {
                role: ReplicaRole::Primary,
                ..
            }
        ) && self.state.role() != ReplicaRole::Primary
            && control.drain_barrier.is_none()
        {
            if self.dispatched < boundary {
                return;
            }
            // Successful dispatch EOS must precede the service processing/ACK
            // drain: upper consumers may flush held ACKs only after EOS.
            self.replication_tx.take();
            self.copy_tx.take();
        }
        if matches!(
            &control.kind,
            ControlKind::Epoch {
                role: ReplicaRole::None,
                ..
            }
        ) {
            // Terminal retirement has no secondary queue or provider
            // reconciliation to construct.
            if let Err(error) = self.finish_control(Ok(JobValue::Retired)) {
                self.fail(error);
            }
            return;
        }
        if self.state.role() != ReplicaRole::Primary && self.queue.progress().applied < boundary {
            return;
        }
        // Secondary node controls drain admission, not original-operation
        // epochs. Advancing the provider here would poison historical replay.
        let epoch = if let Some((epoch, _)) = control.drain_barrier {
            Some(epoch)
        } else {
            match &control.kind {
                ControlKind::Epoch { epoch, role, .. } => {
                    (*role == ReplicaRole::Primary).then_some(*epoch)
                }
                ControlKind::Barrier { epoch, .. } => Some(*epoch),
                ControlKind::Loss(_) => None,
            }
        };
        let admission_only = control.drain_barrier.is_none()
            && matches!(&control.kind, ControlKind::Epoch { role, .. } if *role != ReplicaRole::Primary);
        if admission_only {
            // Native secondary/role admission controls do not reconcile or
            // compare the upper provider's independently copied log tail.
            if let Err(error) = self.finish_control(Ok(JobValue::Admission)) {
                self.fail(error);
            }
            return;
        }
        let permit = match control.execution.take().map(Ok).unwrap_or_else(|| {
            self.shared.execution.reserve(
                CallLane::Provider,
                CallOrigin {
                    engine: self.shared.engine_id,
                    generation: self.shared.generation,
                    session: 0,
                },
                self.settings
                    .callback_timeout
                    .saturating_sub(control.started.elapsed()),
                false,
            )
        }) {
            Ok(permit) => permit,
            Err(_) => return,
        };
        control.running = true;
        let provider = self.provider.as_ref().unwrap().clone();
        let cancellation = control.cancellation.clone();
        let deadline = self
            .settings
            .callback_timeout
            .saturating_sub(control.started.elapsed());
        let mut call = provider_call(
            permit,
            &mut self.starts,
            &mut self.dispositions,
            async move {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => Err(Error::Closed),
                    result = async {
                        if let Some(epoch) = epoch {
                            provider.update_epoch(epoch, boundary, cancellation.clone()).await?;
                            Ok(JobValue::Epoch)
                        } else {
                            let changed = provider.on_data_loss(cancellation.clone()).await?;
                            let progress = if changed { Some(provider.get_last_committed_sequence_number()?) } else { None };
                            Ok(JobValue::Loss(changed, progress))
                        }
                    } => result,
                }
            },
        );
        self.jobs.spawn(async move {
            let result = match timeout(deadline, &mut call).await {
                Ok(result) => result,
                Err(_) => {
                    call.cancel_and_wait().await;
                    Err(Error::Timeout)
                }
            };
            (Job::Control, result)
        });
    }

    fn job_done(&mut self, job: Job, result: Result<JobValue>) {
        #[cfg(test)]
        if matches!(job, Job::CopyNext(..)) {
            if let Some((entered, release)) = self.shared.copy_job_pause.lock().unwrap().take() {
                entered.send(()).unwrap();
                release
                    .recv_timeout(std::time::Duration::from_secs(2))
                    .unwrap();
            }
        }
        let cleanup = match job {
            Job::InitialProgress => self
                .initial_replies
                .first()
                .and_then(|(_, r)| r.cleanup.clone()),
            Job::CopyOpen(actor, _) | Job::CopyNext(actor, _) => self
                .peers
                .get(&actor.replica)
                .and_then(|peer| peer.build.as_ref())
                .and_then(|build| build.reply.as_ref())
                .and_then(|reply| reply.cleanup.clone()),
            Job::Control => self.control.as_ref().and_then(Control::cleanup),
            Job::Replay { .. } => None,
        };
        let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
        match job {
            Job::InitialProgress => {
                #[cfg(any(test, feature = "test-hooks"))]
                let result = {
                    let pause = self.shared.initial_publication_pause.lock().unwrap().take();
                    match pause {
                        Some((entered, release)) => {
                            let _ = entered.send(());
                            if release
                                .recv_timeout(std::time::Duration::from_secs(2))
                                .is_err()
                            {
                                Err(Error::Timeout)
                            } else {
                                result
                            }
                        }
                        None => result,
                    }
                };
                let query = self.initial_query.take().expect("initial query context");
                let validity = query.validate(&self.shared);
                let outcome = match validity.clone().and(result) {
                    Ok(JobValue::InitialProgress(initial))
                        if self.state.is_opened() && self.control.is_none() =>
                    {
                        self.initial_progress = Some(initial);
                        *self.shared.initial_progress.lock().unwrap() = Some(initial);
                        Ok(initial)
                    }
                    Err(error) => Err(error),
                    _ => Err(Error::Closed),
                };
                let fault = self
                    .initial_replies
                    .iter()
                    .any(|(query, _)| query.fault && query.validate(&self.shared).is_ok());
                for (query, reply) in self.initial_replies.drain(..) {
                    let _ = reply.send(query.validate(&self.shared).and(outcome.clone()));
                }
                if fault && validity.is_ok() {
                    if let Err(error) = outcome {
                        self.fail(error);
                    }
                }
            }
            Job::Replay {
                revision,
                sequence,
                epoch,
            } => {
                self.replay_job = false;
                self.replay_rearm_pending = true;
                if self.state.role() != ReplicaRole::Primary
                    || self.control.is_some()
                    || self.epoch != Some(epoch)
                    || revision != self.shared.revision.load(Ordering::Acquire)
                    || self.queue.progress().assigned != sequence
                    || self.queue.progress().completed != sequence
                {
                    return;
                }
                match result {
                    Ok(JobValue::Replay(Some(operation), charge)) => {
                        if operation.epoch > epoch
                            || operation.epoch.data_loss_number < 0
                            || operation.epoch.configuration_number < 0
                            || operation.epoch != operation.epoch.primary()
                            || operation.data.bytes() > self.settings.operation_bytes
                            || operation.data.segments().len() > self.settings.operation_segments
                            || operation.data.retained_bytes() > charge.bytes.num_permits()
                        {
                            self.fail(Error::Protocol("invalid authentic replay checkpoint"));
                            return;
                        }
                        for peer in self.peers.values_mut().filter(|peer| {
                            peer.configured
                                && !peer.cleanup_required
                                && peer.build.is_none()
                                && !peer.receipt_seen
                        }) {
                            // Genuine duplicate: no new assignment, mutation,
                            // provider epoch, or vote. Native accepts the real
                            // historical operation to bind its new primary and
                            // then sends its actual receive/application ACK.
                            if self
                                .transport
                                .send(Packet {
                                    from: self.endpoint.clone(),
                                    to: peer.endpoint.actor,
                                    body: Body::Replication {
                                        primary_epoch: epoch,
                                        operation_epoch: operation.epoch,
                                        operations: vec![WireOperation {
                                            sequence,
                                            kind: NativeOperationKind::Normal,
                                            atomic_group: -1,
                                            data: operation.data.to_segments(),
                                        }],
                                        batch_end: sequence,
                                        completed: sequence,
                                    },
                                })
                                .is_ok()
                            {
                                peer.maximum_sent = peer.maximum_sent.max(sequence);
                            }
                        }
                    }
                    Ok(JobValue::Replay(None, _)) => {}
                    Ok(_) => self.fail(Error::Protocol(
                        "provider replay callback category mismatch",
                    )),
                    Err(error) => self.fail(error),
                }
            }
            Job::Control => {
                if let Err(error) = self.finish_control(result) {
                    self.fail(error);
                }
            }
            Job::CopyOpen(actor, session) | Job::CopyNext(actor, session) => {
                let Some(peer) = self.peers.get_mut(&actor.replica) else {
                    return;
                };
                if peer.endpoint.actor != actor || peer.session != session {
                    return;
                }
                let Some(build) = peer.build.as_mut() else {
                    return;
                };
                build.job = false;
                if peer.cleanup_required || build.cancellation.is_cancelled() {
                    // This join is the point at which the callback capture was
                    // actually disposed. Keep the cleanup obligation itself.
                    let capture = self.shared.disposal.capture();
                    drop(result);
                    build.disposal.append(capture.finish());
                    return;
                }
                match result {
                    Ok(JobValue::CopyOpen(stream, publication)) => {
                        if let Err(error) = publication.accept() {
                            self.fail(error);
                            return;
                        }
                        build.stream = Some(stream);
                    }
                    Ok(JobValue::CopyNext(data, mut charge)) => {
                        let last = data.is_none();
                        let data = data.unwrap_or_else(|| OperationData::new(Vec::new()).unwrap());
                        if data.bytes() > self.settings.operation_bytes
                            || data.segments().len() > self.settings.operation_segments
                            || data.retained_bytes() > charge.bytes.num_permits()
                        {
                            self.fail(Error::ResourceLimit("provider copy item"));
                            return;
                        }
                        let retained = charge.bytes.split(data.retained_bytes()).unwrap();
                        charge.bytes = retained;
                        let sequence = build.next;
                        let Some(next) = build.next.checked_add(1).filter(|next| *next < i64::MAX)
                        else {
                            self.fail(Error::InvalidInput("copy sequence exhausted"));
                            return;
                        };
                        build.next = next;
                        if last {
                            build.eos = Some(sequence);
                            build.finish = Some(self.queue.progress().assigned);
                            build.stream = None;
                        }
                        build.pending.insert(
                            sequence,
                            SentCopy {
                                data,
                                last,
                                _charge: charge,
                            },
                        );
                    }
                    Ok(_) => self.fail(Error::Protocol("provider callback category mismatch")),
                    Err(error) => self.fail(error),
                }
            }
        }
    }

    fn finish_control(&mut self, result: Result<JobValue>) -> Result<()> {
        let _capture = self.shared.disposal.capture();
        let cleanup = self.control.as_ref().and_then(Control::cleanup);
        let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
        // Preserve the reply until disposal/terminal cleanup when a callback
        // fails, rather than accidentally dropping it as a successful barrier.
        if self
            .control
            .as_ref()
            .is_some_and(|control| control.started.elapsed() >= self.settings.callback_timeout)
        {
            if let Some(control) = &self.control {
                control.cancellation.cancel();
            }
            return Err(Error::Timeout);
        }
        let value = result?;
        if let Some(control) = self.control.as_mut() {
            if let Some((epoch, _)) = control.drain_barrier {
                if !matches!(value, JobValue::Epoch) {
                    return Err(Error::Protocol("provider drain barrier result mismatch"));
                }
                if control.cancellation.is_cancelled() {
                    return Err(Error::Protocol("provider drain barrier canceled"));
                }
                self.provider_epoch = Some(epoch);
                control.drain_barrier = None;
                control.running = false;
                return Ok(());
            }
        }
        let control = self
            .control
            .take()
            .ok_or(Error::Protocol("orphan provider control"))?;
        if control.cancellation.is_cancelled() {
            self.control = Some(control);
            return Err(Error::Protocol("provider control canceled at publication"));
        }
        match (control.kind, value) {
            (
                ControlKind::Epoch {
                    epoch,
                    role,
                    boundary,
                    reply,
                },
                value @ (JobValue::Epoch | JobValue::Retired | JobValue::Admission),
            ) => {
                if match value {
                    JobValue::Epoch => role != ReplicaRole::Primary,
                    JobValue::Retired => role != ReplicaRole::None,
                    JobValue::Admission => !matches!(
                        role,
                        ReplicaRole::IdleSecondary | ReplicaRole::ActiveSecondary
                    ),
                    _ => unreachable!(),
                } {
                    let error = Error::Protocol("provider epoch control result mismatch");
                    let _ = reply.send(Err(error.clone()));
                    return Err(error);
                }
                if self.state.role() != ReplicaRole::Primary && role != ReplicaRole::None {
                    self.queue.truncate_after(boundary)?;
                    self.charges.retain(|sequence, _| *sequence <= boundary);
                    if role == ReplicaRole::Primary {
                        self.queue.commit(boundary)?;
                        self.catch_up_fence = boundary;
                        self.previous_quorum = boundary;
                        self.current = None;
                        self.previous = None;
                        for peer in self.peers.values_mut() {
                            peer.received = 0;
                            peer.applied = 0;
                            // Retained peers need the same reconciled-prefix
                            // bound as new peers, but no vote before fresh ACK.
                            peer.maximum_sent = boundary;
                            peer.receipt_seen = false;
                            peer.configured = false;
                            peer.native_catchup_prefix = 0;
                        }
                    }
                }
                if role != self.state.role() || self.epoch != Some(epoch) {
                    self.shared.revision.fetch_add(1, Ordering::AcqRel);
                    self.apply_deadlines.clear();
                }
                if role != ReplicaRole::Primary && self.state.role() == ReplicaRole::Primary {
                    for (_, completion) in std::mem::take(&mut self.completions) {
                        complete_replication(&completion, Err(Error::Closed));
                    }
                    self.current = None;
                    self.previous = None;
                    if role == ReplicaRole::ActiveSecondary {
                        self.queue.reset(boundary)?;
                        self.charges.clear();
                        self.dispatched = boundary;
                        self.secondary = None;
                        self.announced_completed = boundary;
                        let (replication_tx, replication_rx) =
                            mpsc::channel(self.settings.provider_operations);
                        let (copy_tx, copy_rx) = mpsc::channel(self.settings.provider_operations);
                        let mut views = self.shared.streams.lock().unwrap();
                        // Only the old role's views terminate; never revive a
                        // receiver already handed to a previous consumer.
                        *views = StreamViews {
                            replication: Arc::new(OperationStream::new(replication_rx)),
                            copy: Arc::new(OperationStream::new(copy_rx)),
                        };
                        self.replication_tx = Some(replication_tx);
                        // Queue transfer is already copied/applied locally.
                        drop(copy_tx);
                        self.copy_tx = None;
                        self.copy_done = true;
                    }
                }
                if role == ReplicaRole::Primary {
                    if self.state.role() != ReplicaRole::Primary {
                        self.secondary = None;
                        self.copy_done = true;
                        self.dispatched = boundary;
                    }
                } else if role == ReplicaRole::None {
                    // Removal aborts buffered delivery, unlike promotion. The
                    // revision fence above rejects application-held late ACKs.
                    self.shared.streams.lock().unwrap().shutdown();
                    self.dispatch_permits.clear();
                    self.queue.retire();
                    self.dispatched = self.queue.progress().applied;
                    self.charges.clear();
                    let ids: Vec<_> = self.peers.keys().copied().collect();
                    for id in ids {
                        self.retire_peer(id, Error::Closed);
                    }
                    self.replication_tx.take();
                    self.copy_tx.take();
                    self.secondary = None;
                    self.copy_done = false;
                }
                if control.started.elapsed() >= self.settings.callback_timeout {
                    let _ = reply.send(Err(Error::Timeout));
                    return Err(Error::Timeout);
                }
                if role != self.state.role() {
                    self.state.finish_change()?;
                }
                self.epoch = Some(epoch);
                if role == ReplicaRole::Primary {
                    self.provider_epoch = Some(epoch);
                }
                let _ = reply.send(Ok(()));
            }
            (ControlKind::Barrier { epoch, .. }, JobValue::Epoch) => {
                self.provider_epoch = Some(epoch);
            }
            (ControlKind::Loss(reply), JobValue::Loss(changed, authoritative)) => {
                if let Some(authoritative) = authoritative {
                    for (_, completion) in std::mem::take(&mut self.completions) {
                        complete_replication(&completion, Err(Error::Closed));
                    }
                    self.shared.revision.fetch_add(1, Ordering::AcqRel);
                    self.queue.reset(authoritative)?;
                    self.charges.clear();
                    self.dispatched = authoritative;
                    self.previous_quorum = authoritative;
                    self.catch_up_fence = authoritative;
                    self.current = None;
                    self.previous = None;
                    let ids: Vec<_> = self.peers.keys().copied().collect();
                    for id in ids {
                        if self
                            .peers
                            .get(&id)
                            .is_some_and(|peer| peer.build.as_ref().is_some_and(|build| build.job))
                        {
                            let _ = reply
                                .send(Err(Error::Protocol("data loss during copy enumeration")));
                            return Err(Error::Protocol("data loss during copy enumeration"));
                        }
                        self.retire_peer(id, Error::Closed);
                    }
                }
                if control.started.elapsed() >= self.settings.callback_timeout {
                    let _ = reply.send(Err(Error::Timeout));
                    return Err(Error::Timeout);
                }
                self.state.finish_data_loss()?;
                let _ = reply.send(Ok(changed));
            }
            (kind, _) => {
                self.control = Some(Control { kind, ..control });
                return Err(Error::Protocol("provider control result mismatch"));
            }
        }
        Ok(())
    }

    fn update_commit(&mut self) -> Result<()> {
        let Some(current) = &self.current else {
            return Ok(());
        };
        let Some(current) = self.progress_for(current, false) else {
            return Ok(());
        };
        let previous = match &self.previous {
            Some(configuration) => match self.progress_for(configuration, true) {
                Some(progress) => {
                    self.previous_quorum = self.previous_quorum.max(progress.quorum);
                    Some(progress)
                }
                None => return Ok(()),
            },
            None => None,
        };
        let commit = current
            .quorum
            .min(previous.map_or(i64::MAX, |p| p.quorum))
            .max(self.queue.progress().completed);
        let _ = self.queue.commit(commit)?;
        let completed: Vec<_> = self
            .completions
            .range(..=commit)
            .map(|(&sequence, _)| sequence)
            .collect();
        for sequence in completed {
            if let Some(completion) = self.completions.remove(&sequence) {
                complete_replication(&completion, Ok(sequence));
            }
        }
        let mut release = commit
            .min(current.all_received)
            .min(previous.map_or(i64::MAX, |p| p.all_received));
        for peer in self.peers.values() {
            if let Some(build) = &peer.build {
                let done = peer.copy_applied == -1
                    && build.finish.is_some_and(|finish| peer.applied >= finish);
                // Build success is not CC adoption. A copied but still idle
                // session remains a history-retention owner while writes
                // continue (native ReplicationSession::IdleReplicaProgress).
                if !done || !peer.adopted {
                    let idle_release = build
                        .finish
                        .map_or(peer.received, |finish| {
                            peer.received.min(finish).max(peer.applied)
                        })
                        .max(build.horizon);
                    release = release.min(idle_release);
                }
            }
        }
        release = release.max(self.queue.progress().completed);
        if release > self.queue.progress().completed {
            self.queue.complete(release)?;
            self.queue.release_through(release)?;
            self.charges.retain(|sequence, _| *sequence > release);
        }
        Ok(())
    }

    fn advance_builds(&mut self) -> Result<()> {
        for peer in self.peers.values_mut() {
            let Some(build) = peer.build.as_mut() else {
                continue;
            };
            let cleanup = build.reply.as_ref().and_then(|reply| reply.cleanup.clone());
            let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
            if build.cancellation.is_cancelled() {
                peer.cleanup_required = true;
                if let Some(reply) = build.reply.take() {
                    let _ = reply.send(Err(Error::Closed));
                }
            }
            if peer.cleanup_required {
                if !build.job {
                    let capture = self.shared.disposal.capture();
                    build.stream = None;
                    build.pending.clear();
                    build.disposal.append(capture.finish());
                }
                continue;
            }
            if peer.copy_applied == -1 && build.finish.is_some_and(|finish| peer.applied >= finish)
            {
                if let Some(reply) = build.reply.take() {
                    if reply.send(Ok(())).is_ok() {
                        // The invocation is complete. RAP may now retire that
                        // call's token; the established session remains owned
                        // by native membership/explicit removal, not that token.
                        build.cancellation = Cancellation::default();
                    } else {
                        peer.cleanup_required = true;
                    }
                }
                continue;
            }
            if !build.established || build.job || build.eos.is_some() {
                continue;
            }
            let actor = peer.endpoint.actor;
            let session = peer.session;
            let deadline = self.settings.callback_timeout;
            let cancellation = build.cancellation.clone();
            let permit = match self.shared.execution.reserve(
                CallLane::Provider,
                CallOrigin {
                    engine: self.shared.engine_id,
                    session,
                    generation: self.shared.generation,
                },
                deadline,
                false,
            ) {
                Ok(permit) => permit,
                Err(Error::ResourceLimit(_)) => continue,
                Err(error) => return Err(error),
            };
            if let Some(stream) = &build.stream {
                // Reserve the largest legal result BEFORE invoking the provider.
                // One enumeration per copy, and all retained data share budgets.
                let maximum = maximum_copy_bytes(&self.settings);
                let charge = match self.shared.budget.acquire(maximum) {
                    Ok(charge) => charge,
                    Err(Error::ResourceLimit(_)) => continue,
                    Err(error) => return Err(error),
                };
                let stream = stream.clone();
                build.job = true;
                let mut call = provider_call(
                    permit,
                    &mut self.starts,
                    &mut self.dispositions,
                    async move {
                        tokio::select! {
                            biased;
                            _ = cancellation.cancelled() => Err(Error::Closed),
                            result = stream.get_next(cancellation.clone()) => {
                                result.map(|data| JobValue::CopyNext(data, charge))
                            }
                        }
                    },
                );
                self.jobs.spawn(async move {
                    let result = match timeout(deadline, &mut call).await {
                        Ok(result) => result,
                        Err(_) => {
                            call.cancel_and_wait().await;
                            Err(Error::Timeout)
                        }
                    };
                    (Job::CopyNext(actor, session), result)
                });
            } else {
                let provider = self.provider.as_ref().unwrap().clone();
                let horizon = build.horizon;
                build.job = true;
                let mut call = provider_call(
                    permit,
                    &mut self.starts,
                    &mut self.dispositions,
                    async move {
                        if cancellation.is_cancelled() {
                            return Err(Error::Closed);
                        }
                        // Assignment/quorum progress can precede the primary
                        // application's local continuation after submit. Keep
                        // the exact horizon, but wait under this already-owned
                        // callback deadline before consuming provider history.
                        // Never turn this normal scheduling window into a
                        // fabricated lower snapshot or a premature source fault.
                        while provider.get_last_committed_sequence_number()? < horizon {
                            tokio::select! {
                                _ = cancellation.cancelled() => return Err(Error::Closed),
                                _ = tokio::time::sleep(std::time::Duration::from_millis(2)) => {},
                            }
                        }
                        provider
                            .copy_state_constructed(horizon)
                            .map(|(stream, publication)| JobValue::CopyOpen(stream, publication))
                    },
                );
                self.jobs.spawn(async move {
                    let result = match timeout(deadline, &mut call).await {
                        Ok(result) => result,
                        Err(_) => {
                            call.cancel_and_wait().await;
                            Err(Error::Timeout)
                        }
                    };
                    (Job::CopyOpen(actor, session), result)
                });
            }
        }
        self.send_copies();
        self.send_replication();
        Ok(())
    }
}

impl Engine {
    fn initial_query(&self, cancellation: Cancellation, fault: bool) -> Result<InitialQuery> {
        let deadline = self
            .shared
            .execution
            .current_deadline()
            .map(Instant::from_std)
            .unwrap_or_else(|_| Instant::now() + self.settings.callback_timeout)
            .min(Instant::now() + self.settings.callback_timeout);
        let query = InitialQuery {
            validity: self.host.as_ref().map(|host| host.validity.clone()),
            cancellation,
            revision: self.shared.revision.load(Ordering::Acquire),
            deadline,
            fault,
        };
        query.validate(&self.shared)?;
        Ok(query)
    }
    fn initial_progress_permit(&self) -> Result<OwnedCallPermit> {
        if !self.shared.snapshot.lock().unwrap().state.is_opened() {
            return Err(Error::InvalidInput("replicator is not Opened"));
        }
        self.validate_host()?;
        self.shared.execution.reserve(
            CallLane::Provider,
            CallOrigin {
                engine: self.shared.engine_id,
                generation: self.shared.generation,
                session: 0,
            },
            self.settings.callback_timeout,
            false,
        )
    }
    fn initial_progress_sync(&self) -> Result<i64> {
        let query = self.initial_query(Cancellation::default(), false)?;
        if let Some(initial) = *self.shared.initial_progress.lock().unwrap() {
            self.validate_host()?;
            return Ok(initial);
        }
        let permit = self.initial_progress_permit()?;
        let initial = self.request_blocking(None, |reply| {
            Command::InitialProgress(Some(permit), query, reply)
        })?;
        self.validate_host()?;
        Ok(initial)
    }
    fn open(&self, cancellation: Cancellation) -> ServiceFuture<'_, String> {
        let engine = self.self_weak.upgrade().expect("owned common control");
        crate::owned_lifecycle::own(
            &self.shared.execution,
            Box::pin(async move {
                if cancellation.is_cancelled() {
                    return Err(Error::Closed);
                }
                engine
                    .request(|reply| Command::Open(cancellation, reply))
                    .await
            }),
        )
    }

    fn change_role(
        &self,
        epoch: Epoch,
        role: ReplicaRole,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, ()> {
        let engine = self.self_weak.upgrade().expect("owned common control");
        crate::owned_lifecycle::own(
            &self.shared.execution,
            Box::pin(async move {
                if cancellation.is_cancelled() {
                    return Err(Error::Closed);
                }
                if engine.host.is_some()
                    && engine.snapshot().state.is_opened()
                    && role == ReplicaRole::Primary
                    && engine.shared.initial_progress.lock().unwrap().is_none()
                {
                    let query = engine.initial_query(cancellation.clone(), true)?;
                    let permit = engine.initial_progress_permit()?;
                    engine
                        .request(|reply| Command::InitialProgress(Some(permit), query, reply))
                        .await?;
                    engine.validate_host()?;
                }
                engine
                    .request(|reply| Command::Epoch {
                        execution: None,
                        epoch,
                        role: Some(role),
                        cancellation: cancellation.clone(),
                        reply,
                    })
                    .await?;
                Ok(())
            }),
        )
    }

    fn update_epoch(&self, epoch: Epoch, cancellation: Cancellation) -> ServiceFuture<'_, ()> {
        Box::pin(async move {
            self.request(|reply| Command::Epoch {
                execution: None,
                epoch,
                role: None,
                cancellation,
                reply,
            })
            .await
        })
    }

    pub fn progress(&self) -> Result<ReplicationProgress> {
        self.check()?;
        let snapshot = self.snapshot();
        if self.host.is_some() && snapshot.state.is_opened() {
            return Ok(ReplicationProgress {
                first: 0,
                last: self.initial_progress_sync()?,
            });
        }
        if !snapshot.state.has_role() {
            return Err(Error::new(
                fube_core::ErrorKind::InvalidState,
                "progress requires an open replicator with a stable role",
            ));
        }
        if self.host.is_some()
            && matches!(
                snapshot.role,
                ReplicaRole::IdleSecondary | ReplicaRole::ActiveSecondary
            )
            && (self.shared.secondary_progress_fault.load(Ordering::Acquire)
                || !snapshot.queue_initialized
                || !snapshot.copy_done)
        {
            let reported = self
                .shared
                .secondary_progress_fault
                .swap(true, Ordering::AcqRel);
            let health = self.host.as_ref().ok_or(Error::Closed)?.health.clone();
            if let Ok(permit) = self.shared.execution.reserve(
                CallLane::Provider,
                CallOrigin::default(),
                self.settings.callback_timeout,
                false,
            ) {
                let _ = permit
                    .run_future(async move {
                        health
                            .report_fault(fube_core::FaultType::Transient)
                            .await
                            .map(|_| ())
                    })
                    .wait();
            }
            // SecondaryReplicator.cpp:553–619,2157–2200. Native NotReady
            // is FABRIC_E_NOT_PRIMARY+1; subsequent reported-fault calls fail.
            return Err(Error::Remote {
                code: if reported {
                    0x80004005u32
                } else {
                    0x80071bc7u32
                } as i32 as i64,
                message: "secondary progress before replication queue/copy readiness".into(),
            });
        }
        let last = if snapshot.role == ReplicaRole::Primary {
            snapshot.progress.committed
        } else {
            snapshot.progress.received
        };
        // Native queue capability is zero when no eligible committed
        // (primary) / application-completed (secondary) history is retained;
        // it is not the next sequence nor all received-but-unapplied history.
        // ReplicationQueueManager.cpp:206-227; OperationQueue.h:80-87.
        let available_through = if snapshot.role == ReplicaRole::Primary {
            snapshot.progress.committed
        } else {
            snapshot.progress.applied
        };
        let first = if snapshot.progress.retained_operations > 0
            && snapshot.progress.first_retained <= available_through
        {
            snapshot.progress.first_retained
        } else {
            0
        };
        Ok(ReplicationProgress { first, last })
    }

    fn on_data_loss(&self, cancellation: Cancellation) -> ServiceFuture<'_, bool> {
        Box::pin(async move {
            self.request(|reply| Command::Loss(cancellation, reply, None))
                .await
        })
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn update_catch_up_configuration(
        &self,
        current: ReplicaSetConfiguration,
        previous: ReplicaSetConfiguration,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, ()> {
        self.configure_authorized(current, Some(previous), cancellation, Ok(None))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn update_current_configuration(
        &self,
        current: ReplicaSetConfiguration,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, ()> {
        self.configure_authorized(current, None, cancellation, Ok(None))
    }

    pub fn wait_for_catch_up(
        &self,
        mode: CatchUpMode,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, ()> {
        Box::pin(async move {
            self.request(|reply| Command::CatchUp(mode, cancellation, reply))
                .await
        })
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn build_replica(
        &self,
        replica: ReplicaInformation,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, ()> {
        self.build_authorized(replica, cancellation, None)
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn remove_replica(
        &self,
        replica: ReplicaInformation,
        reason: ReplicaRemoval,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, ()> {
        self.remove_authorized(replica, reason, cancellation, Ok(None))
    }

    fn close(&self, cancellation: Cancellation) -> ServiceFuture<'_, ()> {
        let engine = self.self_weak.upgrade().expect("owned common control");
        crate::owned_lifecycle::own(
            &self.shared.execution,
            Box::pin(async move {
                engine.shutdown(Shutdown::Close)?.wait().await?;
                if engine.owns_execution && !engine.shared.execution.is_current_entry() {
                    engine.shared.execution.finish_standalone().await?;
                }
                if cancellation.is_cancelled() {
                    Err(Error::Closed)
                } else {
                    Ok(())
                }
            }),
        )
    }

    fn abort(&self) {
        if self
            .disposal_done
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(DisposalReceipt::is_complete)
        {
            return;
        }
        if !ExecutionRuntime::in_owned_entry() || ExecutionRuntime::is_cleanup_entry() {
            self.shared.execution.retire();
            return;
        }
        match self.shutdown(Shutdown::Abort) {
            Ok(receipt) => {
                if receipt.wait_blocking().is_err() {
                    self.shared.execution.retire();
                }
            }
            Err(_) => self.shared.execution.retire(),
        }
    }
}
