// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source-guided: Service Fabric Reliability/Replication/{ReplicaManager,
// SecondaryReplicationReceiver,ReplicationSession,CopySender,OperationQueue}
// at 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Owned, explicit-service-ACK classic replication.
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
//! Persisted services use an independently bounded reverse context queue.
//! This legacy-null-EOS, trusted clear-TCP engine does not own durable storage.

use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc as std_mpsc, Arc, Mutex, Weak,
    },
    thread::{self, JoinHandle},
};

use fube_core::hosting::{
    CallLane, CallOrigin, DisposalBatch, DisposalTracker, EpochDomains, ExecutionRuntime,
};
use fube_core::hosting::{CommandCleanup, DeferredCleanup, DisposalReceipt, TerminalPermit};
use fube_core::hosting::{OwnedCall, OwnedCallPermit};

#[path = "engine_construction.rs"]
mod engine_construction;
#[path = "engine_loop.rs"]
mod engine_loop;
#[path = "engine_replies.rs"]
mod engine_replies;
#[path = "provider_jobs.rs"]
mod provider_jobs;
#[path = "replicator_control.rs"]
mod replicator_control;
use engine_replies::{defer_reply, PendingReplies, ReadyReply, Reply, ReplyFlush, ReplySender};
use provider_jobs::{Completion, ProviderJobs};
use replicator_control::{Control, ControlResult};
#[path = "engine_binding.rs"]
mod binding;
#[path = "copy_context_receiver.rs"]
mod copy_context_receiver;
#[path = "copy_sender.rs"]
mod copy_sender;
#[path = "operation_delivery.rs"]
mod operation_delivery;
#[path = "primary_replicator.rs"]
mod primary_replicator;
#[path = "replica_manager.rs"]
mod replica_manager;
#[path = "replication_session.rs"]
mod replication_session;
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
use operation_delivery::{ApplyAck, OperationDelivery};
use primary_replicator::PrimaryReplicator;
use replica_manager::{ConfigurationChange, RemovalStatus};
use replication_session::ReplicationSession;
use serde::{ser::SerializeStruct, Serialize, Serializer};
#[cfg(any(test, feature = "qualification"))]
use tokio::time::timeout;
use tokio::{
    sync::{broadcast, mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::{interval, Instant, MissedTickBehavior},
};

use crate::extensions::ReplayCheckpointProvider;
#[cfg(test)]
use crate::{extensions::ReplayOperation, IOperationDataStream};
use crate::{
    queue::OperationQueue,
    replication_queue_manager::ReplicationQueueManager,
    replicator_state::{ReplicatorState, RoleTransition, Shutdown},
    secondary_replication_receiver::Dispatch,
    secondary_replicator::{SecondaryReplicator, StreamKind},
    transport::{Incoming, PeerTransport, SourceTarget},
    wire::{Actor, Body, Endpoint, NativeOperationKind, Packet},
    Cancellation, Epoch, Error, IStateProvider, OperationData, OperationStream, Progress,
    ReplicaRole, Result, Settings,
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
    fn new(settings: &Settings) -> Self {
        Self {
            operations: Arc::new(Semaphore::new(settings.queue_operations)),
            bytes: Arc::new(Semaphore::new(settings.queue_bytes)),
        }
    }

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
    // GetNext(copy) may hold a full reservation while awaiting GetNext(context).
    context_budget: Budget,
    callbacks: Arc<Semaphore>,
    execution: ExecutionRuntime,
    disposal: DisposalTracker,
    engine_id: u64,
    generation: u64,
    shutdown_cleanup: Mutex<(bool, Option<DeferredCleanup>)>,
}

impl Shared {
    fn owned_data(&self, settings: &Settings) -> (usize, usize) {
        (
            2 * settings.queue_operations
                - self.budget.operations.available_permits()
                - self.context_budget.operations.available_permits(),
            2 * settings.queue_bytes
                - self.budget.bytes.available_permits()
                - self.context_budget.bytes.available_permits(),
        )
    }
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
    thread: Mutex<Option<engine_construction::OwnerThread>>,
    transport: PeerTransport,
    terminal: Mutex<Option<TerminalPermit>>,
    disposal_done: Mutex<Option<DisposalReceipt>>,
    host: Option<HostServices>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub scalar_progress_reads: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    fixture_control: Option<Arc<dyn FixtureControl>>,
    #[cfg(test)]
    owns_execution: bool,
}

impl Engine {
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
        (snapshot.owned_operations, snapshot.owned_bytes) = self.shared.owned_data(&self.settings);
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
            let start = {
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
                    let (data, cancellation) = input.take().unwrap();
                    let mut reply = reply.take();

                    let (start, call) = provider_jobs::gated_call(permit, async move {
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

                    Some(start)
                } else {
                    None
                }
            };

            if let Some(start) = start {
                self.shared.prequeue_changed.notify_one();
                let _ = start.send(());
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

        let transport = self.transport.clone();
        let receipt = record.run(move || thread.join(transport));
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

        if let (Some(terminal), Some(thread)) = (
            self.terminal.get_mut().unwrap().take(),
            self.thread.get_mut().unwrap().take(),
        ) {
            let transport = self.transport.clone();
            terminal.fence(move || thread.join(transport));
        }
    }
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
    InitialProgress(OwnedCallPermit, InitialQuery, Reply<i64>),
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

enum Event {
    Replies(Vec<ReadyReply>),
    Prequeue(Result<()>),
    Cleanup,
    Deadline,
    DeliveryReady,
    Ack(ApplyAck),
    Command(AuthorizedCommand),
    Job(Result<Completion>),
    Packet(Packet, SourceTarget),
    Write(Submit),
    WriteChecked(Option<std::result::Result<(Submit, Result<()>), tokio::task::JoinError>>),
    Retry,
}

struct MembershipReceipt {
    reply: Reply<()>,
    disposal: DisposalBatch,
    cancellation: Cancellation,
    deadline: Instant,
    outcome: MembershipOutcome,
}

enum MembershipOutcome {
    Finished(Result<()>),
    RetryRemoval(ReplicaInformation, ReplicaRemoval),
}

impl MembershipOutcome {
    fn removal(
        replica: ReplicaInformation,
        reason: ReplicaRemoval,
        result: Result<RemovalStatus>,
    ) -> Self {
        match result {
            Ok(RemovalStatus::WaitingForDisposal) => Self::RetryRemoval(replica, reason),
            Ok(RemovalStatus::Complete) => Self::Finished(Ok(())),
            Err(error) => Self::Finished(Err(error)),
        }
    }
}

impl MembershipReceipt {
    fn publish_or_defer(self, pending: &mut Vec<Self>) {
        if self.disposal.is_complete() {
            if let MembershipOutcome::Finished(result) = self.outcome {
                let result = if self.cancellation.is_cancelled() {
                    Err(Error::Closed)
                } else if Instant::now() >= self.deadline {
                    Err(Error::Timeout)
                } else {
                    result.and(self.disposal.result())
                };
                let _ = self.reply.send(result);
                return;
            }
        }
        pending.push(self);
    }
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
    queue: ReplicationQueueManager,
    charges: BTreeMap<i64, Arc<Charge>>,
    state: ReplicatorState,
    epoch: Option<Epoch>,
    primary: PrimaryReplicator,
    secondary: Option<SecondaryReplicator>,
    context_sender: Option<copy_sender::CopySender>,
    copy_charges: BTreeMap<i64, Arc<Charge>>,
    delivery: OperationDelivery,
    control: Option<Control>,
    removals: Vec<MembershipReceipt>,
    configurations: Vec<MembershipReceipt>,

    jobs: ProviderJobs,
    access_jobs: JoinSet<(Submit, Result<()>)>,
    fault: Option<Error>,
    host: Option<HostServices>,
    #[cfg(test)]
    fixture_control: Option<Arc<dyn FixtureControl>>,

    replies: PendingReplies,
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

    fn fail(&mut self, error: Error) {
        if self.fault.is_none() {
            self.fault = Some(error);
            self.state.fault();
        }
    }

    fn copy_done(&self) -> bool {
        self.state.role() == ReplicaRole::Primary
            || self
                .secondary
                .as_ref()
                .is_some_and(|s| s.copy.is_complete())
    }

    fn active_primary_epoch(&self) -> Option<Epoch> {
        self.epoch
            .filter(|_| self.state.role() == ReplicaRole::Primary && self.control.is_none())
    }

    fn ready(&self) -> bool {
        self.fault.is_none()
            && !self.shared.stopped.load(Ordering::Acquire)
            && self
                .primary
                .write_epoch(self.active_primary_epoch(), self.queue.progress().assigned)
                .is_ok()
    }

    fn publish(&self) {
        let mut peers: Vec<_> = self
            .primary
            .replicas
            .sessions()
            .map(ReplicationSession::snapshot)
            .collect();
        peers.sort_by_key(|peer| peer.replica);
        let progress = self.queue.progress();
        let (owned_operations, owned_bytes) = self.shared.owned_data(&self.settings);
        let dispatched = self
            .secondary
            .as_ref()
            .map_or(0, |s| s.pending_apply(progress));
        *self.shared.snapshot.lock().unwrap() = EngineSnapshot {
            state: self.state,
            queue_initialized: self.queue.history().is_initialized(),
            role: self.state.role(),
            epoch: self.epoch,
            progress: self
                .secondary
                .as_ref()
                .map_or(progress, |s| s.progress(progress)),
            copy_done: self.copy_done(),
            ready: self.ready(),
            closed: self.shared.stopped.load(Ordering::Acquire),
            fault: self.fault.as_ref().map(ToString::to_string),
            provider_callbacks: self.jobs.len(),
            dispatched_unacknowledged: dispatched,
            operation_captures: self.settings.provider_operations
                - self.shared.callbacks.available_permits(),
            owned_operations,
            owned_bytes,
            peers,
            observed_primary: self
                .secondary
                .as_ref()
                .and_then(SecondaryReplicator::primary)
                .map(ToString::to_string),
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
        if self.fault.is_some() || self.shared.stopped.load(Ordering::Acquire) {
            let _ = write.reply.take().unwrap().send(Err(Error::Closed));
            return;
        }
        let epoch = self.active_primary_epoch();
        match self.primary.replicate(
            &mut self.queue,
            epoch,
            write.expected_epoch,
            write.access_deadline,
            write.data.take().unwrap(),
        ) {
            Ok(replication) => {
                self.charges
                    .insert(replication.sequence, Arc::new(write.charge.take().unwrap()));
                self.publish();
                let _ = write.reply.take().unwrap().send(Ok(replication));
                self.send_operations();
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

                        self.jobs.spawn(
                            execution,
                            deadline,
                            async move {
                                provider
                                    .get_last_committed_sequence_number()
                                    .and_then(|initial| {
                                        if initial < 0 || initial == i64::MAX {
                                            Err(Error::InvalidInput("invalid initial LSN"))
                                        } else {
                                            Ok(initial)
                                        }
                                    })
                            },
                            Completion::InitialProgress,
                        );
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
                epoch,
                role,
                cancellation,
                reply,
            } => self.begin_epoch(epoch, role, cancellation, reply),
            Command::Loss(cancellation, reply, execution) => {
                self.begin_loss(cancellation, reply, execution)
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
                MembershipReceipt {
                    reply,
                    disposal: capture.finish(),
                    cancellation,
                    deadline,
                    outcome: MembershipOutcome::Finished(result),
                }
                .publish_or_defer(&mut self.configurations);
            }
            Command::CatchUp(mode, cancellation, reply) => {
                if let Err(error) = self.state.require_primary() {
                    let _ = reply.send(Err(error));
                } else {
                    self.primary.begin_catch_up(mode, cancellation, reply);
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
                        self.primary
                            .replicas
                            .remove(&replica, reason, &self.transport)
                    };
                MembershipReceipt {
                    reply,
                    disposal: capture.finish(),
                    cancellation,
                    deadline,
                    outcome: MembershipOutcome::removal(replica, reason, result),
                }
                .publish_or_defer(&mut self.removals);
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
        if self.control.is_some() || !self.copy_done() || self.fault.is_some() {
            return Err(Error::Closed);
        }
        let primary = self.state.role() == ReplicaRole::Primary;
        let peer = if primary {
            self.primary
                .replicas
                .sessions()
                .find(|peer| {
                    peer.configured
                        && !peer.cleanup_required
                        && target.is_none_or(|id| peer.endpoint.actor.replica == id)
                })
                .map(|peer| peer.endpoint.clone())
        } else if self.state.role() == ReplicaRole::ActiveSecondary {
            self.secondary
                .as_ref()
                .and_then(SecondaryReplicator::primary)
                .cloned()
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
                    operations: vec![crate::wire::WireOperation {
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
        self.state.require_primary()?;
        self.primary.replicas.configure(
            epoch,
            ConfigurationChange {
                current,
                previous,
                native_prewrite,
                issued,
            },
            &mut self.queue,
            &self.transport,
        )?;
        self.send_operations();
        Ok(())
    }

    fn build(&mut self, replica: ReplicaInformation, cancellation: Cancellation, reply: Reply<()>) {
        match self.prepare_build(&replica, &cancellation) {
            Ok(horizon) => {
                self.primary
                    .replicas
                    .session_mut(replica.replica_id)
                    .unwrap()
                    .start_copy(
                        &self.settings,
                        self.epoch.unwrap(),
                        horizon,
                        self.host
                            .as_ref()
                            .is_some_and(|host| host.has_persisted_state),
                        cancellation,
                        reply,
                    );
            }
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        }
    }

    fn prepare_build(
        &mut self,
        replica: &ReplicaInformation,
        cancellation: &Cancellation,
    ) -> Result<i64> {
        if cancellation.is_cancelled() {
            return Err(Error::Closed);
        }
        self.state.require_primary()?;
        if self.control.is_some() {
            return Err(Error::InvalidInput("build requires reconciled primary"));
        }
        let endpoint = self.primary.replicas.validate_build(replica)?;
        let horizon = self
            .queue
            .copy_horizon(self.capabilities.supports_copy_until_latest_lsn)?;
        // The owner and external submits hold the same admission mutex. Queued
        // writes already own their charges, so this probe covers either ordering
        // of a build/submit race, before any peer or transport state is changed.
        // Copy items may use this headroom until their real receipts release it;
        // competing writes must leave a whole next-enumeration slot available.
        let _headroom = self
            .shared
            .budget
            .acquire(maximum_copy_bytes(&self.settings))?;
        self.primary
            .replicas
            .add_idle(endpoint, replica.incarnation, &self.transport)?;
        Ok(horizon)
    }

    fn send_operations(&mut self) {
        let Some(epoch) = self.active_primary_epoch() else {
            return;
        };
        self.primary
            .drive(&self.settings, epoch, &self.queue, |to, body| {
                self.transport.send(Packet {
                    from: self.endpoint.clone(),
                    to,
                    body,
                })
            });
        if self
            .primary
            .begin_replay(&self.queue, self.provider.as_ref().unwrap().has_replay())
        {
            self.start_prefix_replay(epoch);
        }
    }

    fn start_prefix_replay(&mut self, epoch: Epoch) {
        let Ok(charge) = self
            .shared
            .budget
            .acquire(maximum_copy_bytes(&self.settings))
        else {
            self.primary.defer_replay();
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
                self.primary.defer_replay();
                return;
            }
        };
        let provider = self.provider.as_ref().unwrap().clone();
        let sequence = self.queue.progress().assigned;
        let revision = self.shared.revision.load(Ordering::Acquire);
        let deadline = self.settings.callback_timeout;

        self.jobs.spawn(
            permit,
            deadline,
            async move {
                provider
                    .replication_checkpoint(sequence, Cancellation::default())
                    .await
                    .map(|operation| (operation, charge))
            },
            move |result| Completion::Replay {
                revision,
                sequence,
                epoch,
                result,
            },
        );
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
                if let Some(secondary) = &mut self.secondary {
                    if let Err(error) = secondary.repeat_start_copy(epoch, start - 1, &from, source)
                    {
                        self.fail(error);
                    }
                    return;
                }
                if self.transport.register_peer(&from).is_err() {
                    return;
                }
                let initialized = if self.queue.history().is_initialized() {
                    self.queue.reset(start - 1)
                } else {
                    self.queue.initialize(start - 1)
                };
                if initialized.is_err() {
                    return;
                }
                self.shared.revision.fetch_add(1, Ordering::AcqRel);
                self.charges.clear();
                match SecondaryReplicator::start_copy(
                    self.settings.clone(),
                    epoch,
                    start - 1,
                    from,
                    source,
                ) {
                    Ok(secondary) => {
                        if self
                            .host
                            .as_ref()
                            .is_some_and(|host| host.has_persisted_state)
                        {
                            self.context_sender =
                                Some(copy_sender::CopySender::context(&self.settings, epoch));
                        }
                        self.secondary = Some(secondary);
                    }
                    Err(error) => self.fail(error),
                }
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
                    .is_some_and(Control::freezes_replication)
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
                let (Some(secondary), Some(node_epoch)) = (&mut self.secondary, self.epoch) else {
                    return;
                };
                if !secondary.admit_replication(
                    from,
                    source,
                    primary_epoch,
                    node_epoch,
                    self.state.role() == ReplicaRole::ActiveSecondary && self.control.is_none(),
                    &self.transport,
                ) {
                    return;
                }
                let receiver = &mut secondary.replication;
                for operation in operations {
                    match receiver.should_receive(
                        self.queue.history(),
                        operation.sequence,
                        operation_epoch,
                        &operation.data,
                    ) {
                        Ok(true) => {}
                        Ok(false) => continue,
                        Err(error) => {
                            self.fail(error);
                            return;
                        }
                    }
                    let data = match OperationData::with_settings(operation.data, &self.settings) {
                        Ok(data) => data,
                        Err(_) => return,
                    };
                    let exists = self.queue.history().get(operation.sequence).is_some();
                    let charge = if exists {
                        None
                    } else {
                        match self.queue.prepare_receive(operation.sequence, &data) {
                            Ok(Some(through)) => self.charges.retain(|lsn, _| *lsn > through),
                            Ok(None) => {}
                            Err(error) => {
                                self.fail(error);
                                return;
                            }
                        }
                        match self.shared.budget.acquire_data(
                            data.retained_bytes(),
                            &self.settings,
                            !secondary.copy.is_complete(),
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
                receiver.announce_completed(completed);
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
                {
                    return;
                }
                let Some(session) = &mut self.secondary else {
                    return;
                };
                match session.accepts_copy(&from, epoch) {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(error) => {
                        self.fail(error);
                        return;
                    }
                }
                if last {
                    if !data.is_empty() {
                        self.fail(Error::Protocol("nonempty legacy copy EOS"));
                    } else if let Err(error) = session.copy.receive_end(sequence) {
                        self.fail(error);
                    } else {
                        session.request_ack(&from, source);
                    }
                    return;
                }
                let data = match OperationData::with_settings(data, &self.settings) {
                    Ok(data) => data,
                    Err(_) => return,
                };
                let charge = if session.copy.needs_charge(sequence) {
                    match self.shared.budget.acquire(data.retained_bytes()) {
                        Ok(charge) => Some(charge),
                        Err(_) => return,
                    }
                } else {
                    None
                };
                match session.copy.receive(sequence, epoch, data) {
                    Ok(true) => {
                        self.copy_charges
                            .insert(sequence, Arc::new(charge.unwrap()));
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
                session.request_ack(&from, source);
            }
            Body::Ack {
                received,
                applied,
                copy_received,
                copy_applied,
                error,
            } => {
                if self.active_primary_epoch().is_some() {
                    if let Some(peer) = self.primary.replicas.session_mut(from.actor.replica) {
                        peer.acknowledge(
                            &self.settings,
                            &from,
                            (received, applied),
                            (copy_received, copy_applied),
                            error,
                        );
                    }
                }
            }
            Body::RequestAck => {
                if let Some(secondary) = &mut self.secondary {
                    secondary.request_ack(&from, source);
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
                        .and_then(SecondaryReplicator::primary)
                        == Some(&from)
                {
                    self.fail(Error::Protocol("primary induced replica fault"));
                }
            }
            Body::CopyContext {
                sequence,
                data,
                last,
            } => {
                if self.active_primary_epoch().is_none() {
                    return;
                }
                let Some(peer) = self.primary.replicas.session_mut(from.actor.replica) else {
                    return;
                };
                if !peer.matches(&from) || peer.cleanup_required {
                    return;
                }
                let Some(build) = &mut peer.build else { return };
                let (sequence, error) =
                    match build.receive_context(&self.settings, &self.shared, sequence, data, last)
                    {
                        Ok(Some(received)) => (received, 0),
                        Ok(None) => return,
                        Err(error) => {
                            let code = error.native_result_code() as i32;
                            peer.fail(error);
                            (0, code)
                        }
                    };
                // The sender retries unacknowledged operations, including EOS.
                let sent = self.transport.send_bound(
                    Packet {
                        from: self.endpoint.clone(),
                        to: from.actor,
                        body: Body::CopyContextAck { sequence, error },
                    },
                    &source,
                );
                if let Err(error) = sent {
                    if !matches!(error, Error::Closed | Error::ResourceLimit(_)) {
                        self.fail(error);
                    }
                }
            }
            Body::CopyContextAck { sequence, error } => {
                if self
                    .secondary
                    .as_ref()
                    .and_then(SecondaryReplicator::primary)
                    != Some(&from)
                {
                    return;
                }
                if let Some(sender) = &mut self.context_sender {
                    if error != 0 {
                        sender.cancel();
                        if let Some(secondary) = &mut self.secondary {
                            secondary.fail_context(error);
                        }
                    } else {
                        sender.acknowledge_context(&self.settings, sequence);
                    }
                }
            }
        }
    }

    fn apply_ack(&mut self, ack: ApplyAck) -> Result<()> {
        if ack.revision != self.shared.revision.load(Ordering::Acquire) {
            return Ok(());
        }
        let secondary = self.secondary.as_mut().ok_or(Error::Closed)?;
        if let Some(applied) = secondary.acknowledge(&mut self.queue, ack.stream, ack.sequence)? {
            self.copy_charges.retain(|sequence, _| *sequence > applied);
        }
        self.delivery.acknowledged(ack);
        Ok(())
    }

    fn dispatch(&mut self) -> Result<()> {
        if !self.state.has_secondary() {
            return Ok(());
        }
        let Some(secondary) = &mut self.secondary else {
            return Ok(());
        };
        while let Some(entry) = secondary.copy.next() {
            if !self.delivery.try_dispatch(
                &self.shared,
                StreamKind::Copy,
                entry,
                &self.copy_charges,
            )? {
                break;
            }
            secondary.copy.mark_dispatched(entry.sequence)?;
        }
        if secondary.copy.dispatch_finished() {
            self.delivery.finish_copy();
        }
        let drain_boundary = match self.control.as_ref() {
            Some(control) => match control.dispatch_through() {
                Some(boundary) => boundary,
                None => return Ok(()),
            },
            None => self.queue.progress().received,
        };
        while let Some(next) = secondary.next_replication(
            self.queue.history(),
            drain_boundary,
            self.control.is_some(),
            || {
                self.shared
                    .streams
                    .lock()
                    .unwrap()
                    .replication
                    .has_waiting_reader()
            },
        )? {
            match next {
                Dispatch::Operation(entry) => {
                    if !self.delivery.try_dispatch(
                        &self.shared,
                        StreamKind::Replication,
                        entry,
                        &self.charges,
                    )? {
                        break;
                    }
                    secondary.replication.mark_dispatched(entry.sequence)?;
                }
                Dispatch::UpdateEpoch {
                    epoch, boundary, ..
                } => {
                    Control::barrier(&mut self.control, epoch, boundary);
                    break;
                }
            }
        }
        Ok(())
    }
}

impl Owner {
    fn project_native_primary(&mut self) -> Result<()> {
        if self.state.role() != ReplicaRole::ActiveSecondary
            || !self.copy_done()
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
        let mut endpoint = self.primary.replicas.validate_replica(&primary)?;
        // REFrom has actor/address only; public transport IDs are not identity.
        endpoint.transport_id = None;
        self.secondary
            .as_mut()
            .ok_or(Error::Closed)?
            .project_primary(epoch, endpoint, &self.transport)
    }

    fn advance(&mut self) -> Result<()> {
        self.project_native_primary()?;
        if let Some(secondary) = &mut self.secondary {
            secondary.flush_ack(&self.transport, &self.endpoint, self.queue.progress())?;
        }
        // RAP can complete a native singleton Primary without a separate
        // Update*ReplicaSetConfiguration callback. Project only its actual
        // stable singleton view; role alone (or standalone binding) is not proof.
        if !self.primary.replicas.configured() && self.active_primary_epoch().is_some() {
            if let Some(epoch) = self.membership().ok().and_then(|facts| facts.singleton) {
                if Some(epoch) == self.epoch {
                    self.primary
                        .replicas
                        .install_singleton(epoch, &mut self.queue);
                }
            }
        }
        if self
            .delivery
            .oldest_pending()
            .is_some_and(|started| started.elapsed() >= self.settings.callback_timeout)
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
        self.start_control()?;
        self.advance_membership();
        self.dispatch()?;
        self.advance_context()?;
        self.start_control()?;
        if self.active_primary_epoch().is_some() {
            if let Some(release) = self.primary.update_commit(&mut self.queue)? {
                self.charges.retain(|sequence, _| *sequence > release);
            }
            self.advance_builds()?;
        }
        if let Some(secondary) = &self.secondary {
            if let Some(release) = secondary.replication.release(&mut self.queue)? {
                self.charges.retain(|sequence, _| *sequence > release);
            }
        }
        self.primary.update_catch_up(&self.queue);
        Ok(())
    }

    fn advance_membership(&mut self) {
        for receipt in std::mem::take(&mut self.configurations) {
            receipt.publish_or_defer(&mut self.configurations);
        }
        for mut receipt in std::mem::take(&mut self.removals) {
            let cleanup = receipt.reply.cleanup.clone();
            let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
            if receipt.disposal.is_complete() {
                if let MembershipOutcome::RetryRemoval(replica, reason) = receipt.outcome {
                    let capture = self.shared.disposal.capture();
                    let result = self
                        .primary
                        .replicas
                        .remove(&replica, reason, &self.transport);
                    receipt.disposal.append(capture.finish());
                    receipt.outcome = MembershipOutcome::removal(replica, reason, result);
                }
            }
            receipt.publish_or_defer(&mut self.removals);
        }
    }

    fn job_done(&mut self, job: Completion) {
        match job {
            Completion::Context(result) => {
                let Some(sender) = &mut self.context_sender else {
                    return;
                };
                if let Err(error) = sender.finish_enumeration(
                    result,
                    false,
                    &self.shared.disposal,
                    &self.settings,
                    0,
                ) {
                    if let Some(secondary) = &mut self.secondary {
                        secondary.fail_context(error.native_result_code() as i32);
                        if let Err(send_error) = secondary.flush_ack(
                            &self.transport,
                            &self.endpoint,
                            self.queue.progress(),
                        ) {
                            self.fail(send_error);
                        }
                    }
                    self.fail(error);
                }
            }
            Completion::InitialProgress(result) => {
                let cleanup = self
                    .initial_replies
                    .first()
                    .and_then(|(_, r)| r.cleanup.clone());
                let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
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
                    Ok(initial) if self.state.is_opened() && self.control.is_none() => {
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

            Completion::Replay {
                revision,
                sequence,
                epoch,
                result,
            } => {
                self.primary.defer_replay();
                if self.active_primary_epoch() != Some(epoch)
                    || revision != self.shared.revision.load(Ordering::Acquire)
                    || self.queue.progress().assigned != sequence
                    || self.queue.progress().completed != sequence
                {
                    return;
                }
                match result {
                    Ok((Some(operation), charge)) => {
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
                        self.primary
                            .replay(epoch, sequence, &operation, |to, body| {
                                self.transport.send(Packet {
                                    from: self.endpoint.clone(),
                                    to,
                                    body,
                                })
                            });
                    }
                    Ok((None, _)) => {}
                    Err(error) => self.fail(error),
                }
            }

            Completion::Epoch(result) => {
                if let Err(error) = self.finish_control(result.map(|()| ControlResult::Epoch)) {
                    self.fail(error);
                }
            }
            Completion::DataLoss(result) => {
                if let Err(error) = self.finish_control(result.map(ControlResult::Loss)) {
                    self.fail(error);
                }
            }
            Completion::Copy {
                actor,
                session,
                result,
            } => {
                #[cfg(test)]
                if matches!(&result, copy_sender::CopyResult::Next(_)) {
                    if let Some((entered, release)) =
                        self.shared.copy_job_pause.lock().unwrap().take()
                    {
                        entered.send(()).unwrap();
                        release
                            .recv_timeout(std::time::Duration::from_secs(2))
                            .unwrap();
                    }
                }
                let Some(peer) = self.primary.replicas.session_mut(actor.replica) else {
                    return;
                };
                if peer.endpoint.actor != actor || peer.session != session {
                    return;
                }
                let Some(build) = peer.build.as_mut() else {
                    return;
                };

                let cleanup = build.cleanup();
                let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
                if let Err(error) = build.finish_enumeration(
                    result,
                    peer.cleanup_required,
                    &self.shared.disposal,
                    &self.settings,
                    self.queue.progress().assigned,
                ) {
                    self.fail(error);
                }
            }
        }
    }
    fn advance_context(&mut self) -> Result<()> {
        let Some(sender) = &mut self.context_sender else {
            return Ok(());
        };
        let secondary = self.secondary.as_ref().ok_or(Error::Closed)?;
        if secondary.copy.is_complete() {
            sender.cancel();
        }
        if sender.cancelled() {
            sender.discard_cancelled(&self.shared.disposal);
            if !sender.busy() {
                self.context_sender = None;
            }
            return Ok(());
        }
        let primary = secondary.primary().ok_or(Error::Closed)?.actor;
        sender.enumerate(
            primary,
            0,
            &self.settings,
            &self.shared,
            self.provider.as_ref().unwrap(),
            &mut self.jobs,
        )?;
        sender.drive(&self.settings, Instant::now(), primary.replica, &|body| {
            self.transport.send(Packet {
                from: self.endpoint.clone(),
                to: primary,
                body,
            })
        });
        Ok(())
    }

    fn advance_builds(&mut self) -> Result<()> {
        for peer in self.primary.replicas.sessions_mut() {
            peer.advance_build(
                &self.settings,
                &self.shared,
                self.provider.as_ref().unwrap(),
                &mut self.jobs,
            )?;
        }
        self.send_operations();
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
        let initial =
            self.request_blocking(None, |reply| Command::InitialProgress(permit, query, reply))?;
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
                        .request(|reply| Command::InitialProgress(permit, query, reply))
                        .await?;
                    engine.validate_host()?;
                }
                engine
                    .request(|reply| Command::Epoch {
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
                #[cfg(test)]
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
