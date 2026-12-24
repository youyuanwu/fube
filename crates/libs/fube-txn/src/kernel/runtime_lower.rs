//! Independent upper admission ownership over the ONE standard lower engine.
//! Native TransactionManager.cpp:328–478 distinguishes admission from completion.
//! Application captures never enter lower Submit or its owner/destructor locks.
use super::{
    map::RecordNode,
    primary_election::PrimaryElection,
    processor::{Activity, KernelManager},
    record::{Record, RecordKind},
    version::Completion,
};
use crate::{ApiFuture, Cancellation, Error, OperationContext, Result, TransactionBase};
use fube_data::IStateReplicator;
use fube_runtime::extensions::{
    CallLane, CallOrigin, DisposalTracker, ExecutionRuntime, ObjectQuota,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex, Weak,
};
use std::time::{Duration, Instant};
#[cfg(test)]
type PublicationPause = (i64, mpsc::SyncSender<()>, mpsc::Receiver<()>);
#[cfg(test)]
type GroupAttempt = (u64, Result<i64>);
fn allocation(error: Error) -> Error {
    if error.kind() == fube_runtime::ErrorKind::ResourceExhausted {
        // Explicit finite Rust allocator boundary, not native writer throttle.
        super::status::Status::InsufficientResources.error()
    } else {
        error
    }
}

pub(crate) struct RuntimeLower {
    #[cfg(test)]
    pub(crate) last_admitted: std::sync::atomic::AtomicI64,
    copy_limits: (usize, usize),
    self_weak: Weak<Self>,
    #[cfg(test)]
    pub(crate) publication_pause: Arc<Mutex<Option<PublicationPause>>>,
    #[cfg(test)]
    pub(crate) group_attempts: Mutex<Vec<GroupAttempt>>,
    #[cfg(test)]
    pub(crate) group_pause: Mutex<Option<Completion<()>>>,
    lower: Arc<dyn IStateReplicator>,
    execution: ExecutionRuntime,
    drivers: tokio::runtime::Handle,
    payloads: ObjectQuota,
    group: Mutex<GroupCommit>,
    disposal: DisposalTracker,
    live: Arc<Live>,
    publication: Arc<PublicationState>,
}
struct PublicationState {
    state: Mutex<Publication>,
    changed: tokio::sync::Notify,
}
struct Publication {
    accepting: bool,
    pending: usize,
    election: Option<Arc<PrimaryElection>>,
}
struct PublicationGuard(Arc<PublicationState>);
impl Drop for PublicationGuard {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().pending -= 1;
        self.0.changed.notify_waiters();
    }
}
thread_local! {
    static PUBLICATIONS: std::cell::RefCell<Vec<Weak<RuntimeLower>>> = const { std::cell::RefCell::new(Vec::new()) };
}
struct ReentryScope(std::marker::PhantomData<std::rc::Rc<()>>);
impl Drop for ReentryScope {
    fn drop(&mut self) {
        PUBLICATIONS.with(|owners| {
            owners.borrow_mut().pop().expect("upper publication scope");
        });
    }
}
struct GroupCommit {
    needed: bool,
    running: bool,
    delay_ms: u64,
}
#[derive(Default)]
struct Live {
    count: AtomicUsize,
    changed: tokio::sync::Notify,
}
struct Driver(Arc<Live>);
impl Drop for Driver {
    fn drop(&mut self) {
        self.0.count.fetch_sub(1, Ordering::AcqRel);
        self.0.changed.notify_waiters();
    }
}

struct Payload {
    record: Record,
    transaction: Option<Arc<dyn TransactionBase>>,
    context: Option<Arc<dyn OperationContext>>,
    memory: Option<Arc<super::memory_log::Retention>>,
}

struct Admission {
    initial: Completion<Arc<Activity>>,
    synchronous: Mutex<Option<mpsc::SyncSender<Result<Arc<Activity>>>>>,
}
enum Entry {
    Blocking(mpsc::SyncSender<Result<Arc<Activity>>>, Instant),
    Async,
    InheritedAbort,
}
impl Admission {
    fn publish(&self, result: Result<Arc<Activity>>) {
        if self.initial.complete(result.clone()) {
            if let Some(sender) = self.synchronous.lock().expect("admission poisoned").take() {
                let _ = sender.send(result);
            }
        }
    }
}

impl RuntimeLower {
    pub(crate) fn new(
        lower: Arc<dyn IStateReplicator>,
        execution: ExecutionRuntime,
    ) -> Result<Arc<Self>> {
        Self::with_operation_limits(lower, &fube_data::Settings::default(), execution)
    }
    pub(crate) fn with_operation_limits(
        lower: Arc<dyn IStateReplicator>,
        settings: &fube_data::Settings,
        execution: ExecutionRuntime,
    ) -> Result<Arc<Self>> {
        settings.validate()?;
        let payloads = ObjectQuota::new(32)?;
        Ok(Arc::new_cyclic(|self_weak| Self {
            #[cfg(test)]
            last_admitted: std::sync::atomic::AtomicI64::new(0),
            copy_limits: (settings.operation_segments, settings.operation_bytes),
            self_weak: self_weak.clone(),
            #[cfg(test)]
            publication_pause: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            group_attempts: Mutex::new(Vec::new()),
            #[cfg(test)]
            group_pause: Mutex::new(None),
            execution,
            lower,
            drivers: tokio::runtime::Handle::current(),
            payloads,
            group: Mutex::new(GroupCommit {
                needed: false,
                running: false,
                delay_ms: 2,
            }),
            disposal: DisposalTracker::default(),
            live: Arc::new(Live::default()),
            publication: Arc::new(PublicationState {
                state: Mutex::new(Publication {
                    accepting: true,
                    pending: 0,
                    election: None,
                }),
                changed: tokio::sync::Notify::new(),
            }),
        }))
    }
    pub(crate) fn reject_reentry(&self) -> Result<()> {
        if PUBLICATIONS.with(|owners| {
            owners
                .borrow()
                .iter()
                .any(|owner| owner.ptr_eq(&self.self_weak))
        }) {
            return Err(Error::InvalidInput("same-upper publication reentry"));
        }
        Ok(())
    }
    pub(crate) fn publication<T>(&self, publish: impl FnOnce() -> Result<T>) -> Result<T> {
        self.reject_reentry()?;
        PUBLICATIONS.with(|owners| {
            let mut owners = owners.borrow_mut();
            if owners.len() >= 32 {
                return Err(super::status::Status::InsufficientResources.error());
            }
            owners.push(self.self_weak.clone());
            Ok(())
        })?;
        let _scope = ReentryScope(std::marker::PhantomData);
        publish()
    }
    pub(crate) fn copy_limits(&self) -> (usize, usize) {
        self.copy_limits
    }
    fn self_owner(&self) -> Arc<Self> {
        self.self_weak.upgrade().expect("runtime owner")
    }

    pub(crate) fn become_primary(self: &Arc<Self>, manager: &Arc<KernelManager>) -> Result<()> {
        let pending = manager.map.pending();
        let election = self.enable_barriers(manager)?;
        let logging = self.clone();
        let manager = manager.clone();
        self.live.count.fetch_add(1, Ordering::AcqRel);
        let driver = Driver(self.live.clone());
        drop(self.drivers.spawn(async move {
            let _driver = driver;
            election.reconcile(&logging, &manager, pending).await;
        }));
        Ok(())
    }

    pub(super) fn enable_barriers(
        &self,
        manager: &Arc<KernelManager>,
    ) -> Result<Arc<PrimaryElection>> {
        if manager.role() != super::processor::ProcessingRole::Primary {
            return Err(super::status::Status::NotPrimary.error());
        }
        let mut publication = self.publication.state.lock().unwrap();
        if publication.election.is_some() || self.live.count.load(Ordering::Acquire) != 0 {
            return Err(Error::InvalidInput(
                "previous scheduling generation is not drained",
            ));
        }
        let election = Arc::new(PrimaryElection::default());
        publication.election = Some(election.clone());
        publication.accepting = true;
        Ok(election)
    }

    fn primary(&self) -> bool {
        self.publication.state.lock().unwrap().election.is_some()
    }

    fn reserve_publication(&self) -> Result<(PublicationGuard, Option<Arc<PrimaryElection>>)> {
        let mut state = self.publication.state.lock().unwrap();
        if !state.accepting {
            return Err(Error::Closed);
        }
        state.pending += 1;
        Ok((
            PublicationGuard(self.publication.clone()),
            state.election.clone(),
        ))
    }

    pub(super) fn fence_publication(&self) {
        let mut state = self.publication.state.lock().unwrap();
        state.accepting = false;
        if let Some(election) = state.election.take() {
            election.retire();
        }
    }

    async fn publications_drained(&self) {
        loop {
            let changed = self.publication.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.publication.state.lock().unwrap().pending == 0 {
                return;
            }
            changed.await;
        }
    }

    pub(crate) async fn wait_publications(&self) {
        self.publications_drained().await;
    }

    fn schedule_group(&self, manager: Arc<KernelManager>) {
        if !self.primary() {
            return;
        }
        let mut group = self.group.lock().unwrap();
        group.needed = true;
        if group.running {
            return;
        }
        group.running = true;
        drop(group);
        let runtime = self.self_owner();
        self.live.count.fetch_add(1, Ordering::AcqRel);
        let driver = Driver(self.live.clone());
        drop(self.drivers.spawn(async move {
            let _driver = driver;
            loop {
                #[cfg(test)]
                {
                    let paused = runtime.group_pause.lock().unwrap().clone();
                    if let Some(paused) = paused {
                        let _ = paused.wait().await;
                    }
                }
                let delay = runtime.group.lock().unwrap().delay_ms;
                tokio::time::sleep(Duration::from_millis(delay)).await;
                if !runtime.primary() || manager.faults.is_closing() {
                    runtime.group.lock().unwrap().running = false;
                    break;
                }
                runtime.group.lock().unwrap().needed = false;
                let barrier = runtime
                    .admit_async(
                        manager.clone(),
                        Record {
                            lsn: -1,
                            kind: RecordKind::Barrier {
                                last_stable_lsn: manager.stable(),
                            },
                        },
                        None,
                        None,
                    )
                    .await;
                #[cfg(test)]
                {
                    let mut attempts = runtime.group_attempts.lock().unwrap();
                    if attempts.len() == 64 {
                        let _ = attempts.remove(0);
                    }
                    attempts.push((
                        delay,
                        barrier.as_ref().map(|a| a.node.lsn()).map_err(Clone::clone),
                    ));
                }
                let barrier = match barrier {
                    Ok(barrier) => barrier,
                    Err(_) => {
                        let mut group = runtime.group.lock().unwrap();
                        // This is not TransactionBase's retry whitelist.
                        // Native GroupCommit retries failed admission only while
                        // Primary/not-closing; unexpected errors fault separately.
                        if !runtime.primary()
                            || manager.role() != super::processor::ProcessingRole::Primary
                            || manager.faults.is_closing()
                        {
                            group.running = false;
                            break;
                        }
                        group.delay_ms = (group.delay_ms * 2).min(5000);
                        continue;
                    }
                };
                // Native clears the scheduling task BEFORE Apply/quorum waits:
                // another accepted End may need a dispatch Barrier even while
                // this group's quorum observation remains pending.
                runtime.group.lock().unwrap().running = false;
                let result = barrier.result.wait().await;
                let consecutive = result.is_ok()
                    && barrier.previous_stable.load(Ordering::Acquire) == barrier.node.lsn() - 1;
                let mut group = runtime.group.lock().unwrap();
                group.delay_ms = 2;
                // Native CheckpointManager::GroupCommit additional idle barrier advertises the
                // newly stable frontier, then stops on a consecutive barrier.
                if group.running {
                    break;
                }
                if !group.needed && consecutive {
                    group.running = false;
                    break;
                }
                group.running = true;
            }
        }));
    }

    pub(crate) fn request_group(&self, manager: Arc<KernelManager>) {
        self.schedule_group(manager);
    }
    pub(crate) fn admit(
        &self,
        manager: Arc<KernelManager>,
        record: Record,
        transaction: Option<Arc<dyn TransactionBase>>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<Arc<Activity>> {
        let deadline = self.execution.blocking_deadline()?;
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let (send, receive) = mpsc::sync_channel(1);
        self.start(
            manager,
            record,
            transaction,
            context,
            Entry::Blocking(send, deadline),
        )?;
        // Never use OwnedCall::wait/recv_timeout here. A queued native Begin/Add
        // must reconcile its first cache using the known disposition.
        receive.recv().map_err(|_| Error::Closed)?
    }

    pub(crate) fn admit_async(
        &self,
        manager: Arc<KernelManager>,
        record: Record,
        transaction: Option<Arc<dyn TransactionBase>>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'static, Arc<Activity>> {
        match self.start(manager, record, transaction, context, Entry::Async) {
            Ok(admission) => {
                Box::pin(async move { admission.initial.wait().await.as_ref().clone() })
            }
            Err(error) => Box::pin(async move { Err(error) }),
        }
    }

    pub(super) async fn abort_inherited(
        &self,
        manager: &Arc<KernelManager>,
        begin: &RecordNode,
    ) -> Result<Arc<Activity>> {
        let id = begin
            .transaction_id()
            .expect("pending Begin has a transaction ID");
        if manager.map.latest(id).is_none() {
            return Err(Error::InvalidInput(
                "inherited transaction no longer pending",
            ));
        }
        let record = Record {
            lsn: -1,
            kind: RecordKind::End {
                transaction_id: id,
                committed: false,
            },
        };
        let admission = self.start(
            manager.clone(),
            record,
            begin.transaction(),
            None,
            Entry::InheritedAbort,
        )?;
        admission.initial.wait().await.as_ref().clone()
    }

    fn start(
        &self,
        manager: Arc<KernelManager>,
        record: Record,
        transaction: Option<Arc<dyn TransactionBase>>,
        context: Option<Arc<dyn OperationContext>>,
        entry: Entry,
    ) -> Result<Arc<Admission>> {
        let started = self.start_inner(manager.clone(), record, transaction, context, entry);
        if let Err(error) = &started {
            if super::status::Status::InsufficientResources.matches(error) {
                // FUBE ADAPTATION: bounded pre-record allocation failure.
                // Native creation can throw; this fallible Rust boundary faults,
                // not a counterfeit successful/queue-full Barrier attempt.
                manager.faults.replication_error(error);
            }
        }
        started
    }

    fn start_inner(
        &self,
        manager: Arc<KernelManager>,
        record: Record,
        transaction: Option<Arc<dyn TransactionBase>>,
        context: Option<Arc<dyn OperationContext>>,
        entry: Entry,
    ) -> Result<Arc<Admission>> {
        self.reject_reentry()?;
        // Atomic with generation retirement, before quotas/capture/driver spawn.
        // The guard ends after disposition + ordered append + successful flush,
        // NOT after Apply/quorum (which may need the retiring final boundary).
        let (publication, election) = self.reserve_publication()?;
        if record.transaction_id().is_some_and(|id| id <= 0) {
            return Err(super::status::Status::NotImplemented.error());
        }
        if transaction
            .as_ref()
            .is_some_and(|owner| record.transaction_id() != Some(owner.get_transaction_id()))
            || (context.is_some()
                && !matches!(
                    record.kind,
                    RecordKind::Begin { .. } | RecordKind::Operation { .. }
                ))
        {
            return Err(Error::InvalidInput(
                "invalid record ownership before lower admission",
            ));
        }
        let wire = record.encode()?;
        let (segments, bytes) = self.copy_limits;
        if wire.segments().len() + 1 > segments || wire.bytes() + 4 > bytes {
            return Err(Error::new(
                fube_runtime::ErrorKind::ReplicationOperationTooLarge,
                "finite native copy framing including stage",
            ));
        }
        // Every record class uses the same finite allocator AND ordinary lower
        // replicate. End/Barrier are not priority/loan-backed admissions.
        let payload = Arc::new(
            self.execution
                .reserve_object_with_origin(&self.payloads, &self.disposal, CallOrigin::default())
                .map_err(allocation)?
                .publish(Mutex::new(None)),
        );
        let election = election.filter(|_| {
            record.transaction_id().is_some() && !matches!(entry, Entry::InheritedAbort)
        });
        let (synchronous, deadline) = match entry {
            Entry::Blocking(send, deadline) => (Some(send), Some(deadline)),
            Entry::Async | Entry::InheritedAbort => (None, None),
        };
        let latency_sensitive = matches!(
            record.kind,
            RecordKind::Begin { single: true, .. } | RecordKind::End { .. }
        );
        let memory = manager.reserve_memory(&record)?;
        let mut capture = payload.get().lock().unwrap();
        *capture = Some(Payload {
            record,
            transaction,
            context,
            memory,
        });
        drop(capture);
        let receipt = payload.receipt();
        let budget = deadline.map_or(Duration::from_secs(30), |until| {
            until
                .saturating_duration_since(Instant::now())
                .min(Duration::from_secs(30))
        });
        // Provider lane is the distinct supervised upper-log execution lane,
        // not a lower owner callback or a recursive Native reservation.
        let permit = self
            .execution
            .reserve(CallLane::Provider, CallOrigin::default(), budget, false)
            .map_err(allocation)?;
        let admission = Arc::new(Admission {
            initial: Completion::new(),
            synchronous: Mutex::new(synchronous),
        });
        let published = admission.clone();
        let lower = self.lower.clone();
        let initial_runtime_for_publication = self.self_owner();
        let continuation = manager.clone();
        #[cfg(test)]
        let publication_pause = self.publication_pause.clone();
        let body = async move {
            let admitted = lower.replicate(wire, Cancellation::default()).await;
            let accepted = match admitted {
                Ok(accepted) => accepted,
                Err(error) => {
                    manager.faults.replication_error(&error);
                    // ManagedObject Drop transfers captures to supervised cleanup.
                    // The lower has never owned them. Await physical retirement
                    // before announcing rejection to either observer.
                    drop(payload);
                    let error = receipt.wait().await.err().unwrap_or(error);
                    published.publish(Err(error.clone()));
                    return Err(error);
                }
            };
            #[cfg(test)]
            initial_runtime_for_publication
                .last_admitted
                .store(accepted.sequence_number, Ordering::Release);
            #[cfg(test)]
            {
                let pause = {
                    let mut slot = publication_pause.lock().unwrap();
                    if slot
                        .as_ref()
                        .is_some_and(|pause| pause.0 == accepted.sequence_number)
                    {
                        slot.take()
                    } else {
                        None
                    }
                };
                if let Some((_, entered, release)) = pause {
                    let _ = entered.send(());
                    release
                        .recv_timeout(Duration::from_secs(2))
                        .expect("publication probe released");
                }
            }
            let mut captured = payload
                .get()
                .lock()
                .expect("payload poisoned")
                .take()
                .unwrap();
            captured.record.lsn = accepted.sequence_number;
            let activity = initial_runtime_for_publication.publication(|| {
                let node =
                    RecordNode::new(captured.record, captured.transaction, captured.context)?;
                let activity = Activity::new(node, true);
                if let Some(retention) = captured.memory {
                    activity.node.retain_memory(retention);
                }
                manager.append(activity.clone())?;
                Ok(activity)
            })?;
            // No transaction-cache lock or provider callback in publication.
            published.publish(Ok(activity.clone()));
            // Admission is a bounded invocation. A pending multi-transaction
            // begin must not inherit a callback deadline for its entire lifetime.
            // Dormant payload/continuation capacity remains owned until processing.
            Ok((activity, accepted, payload))
        };
        let initial_runtime = self.self_owner();
        let initial_manager = continuation.clone();
        let work: ApiFuture<'static, _> = Box::pin(async move {
            if let Some(election) = election {
                election
                    .establish(&initial_runtime, &initial_manager)
                    .await?;
            }
            permit.run_future(body).await
        });
        let observation = admission.clone();
        self.live.count.fetch_add(1, Ordering::AcqRel);
        let driver = Driver(self.live.clone());
        let runtime = self.self_owner();
        // This bounded driver retains OwnedCall until physical completion. Client
        // Drop never reaches OwnedCall::drop or cancels accepted admission/retry.
        drop(self.drivers.spawn(async move {
            let _driver = driver;
            match work.await {
                Ok((activity, mut accepted, payload)) => {
                    continuation.start_completion(activity.clone());
                    continuation.flush(Ok(()));
                    let maintenance = continuation.on_admitted(activity.node.record());
                    if let Err(error) = &maintenance {
                        continuation.faults.report_checkpoint_fault(error.clone());
                    }
                    if latency_sensitive || maintenance.is_ok_and(|v| v) {
                        runtime.schedule_group(continuation.clone());
                    }
                    drop(publication);
                    let quorum = accepted
                        .completion
                        .wait(Cancellation::default())
                        .await
                        .map(|_| ());
                    continuation.complete_replication(&activity, quorum);
                    let _ = activity.result.wait().await;
                    let _ = activity.processing.wait().await;
                    let receipt = payload.receipt();
                    drop(payload);
                    let _ = receipt.wait().await;
                }
                Err(error) => {
                    observation.publish(Err(error));
                }
            }
        }));
        Ok(admission)
    }

    pub(crate) async fn drained(&self) {
        loop {
            let changed = self.live.changed.notified();
            if self.live.count.load(Ordering::Acquire) == 0 {
                break;
            }
            changed.await;
        }
        self.disposal.drained().await;
    }

    pub(crate) async fn stop(&self) {
        self.fence_publication();
        self.publications_drained().await;
        {
            let mut group = self.group.lock().unwrap();
            group.needed = false;
        }
        self.drained().await;
        // Reset only after every old-generation accepted continuation retires.
        // A subsequent primary must pass native Elected→Established again.
        *self.group.lock().unwrap() = GroupCommit {
            needed: false,
            running: false,
            delay_ms: 2,
        };
        self.disposal.drained().await;
    }

    pub(crate) async fn deactivate_for_role(
        &self,
        manager: &Arc<KernelManager>,
        role: crate::ReplicaRole,
    ) -> Result<()> {
        // Provider/log drains are Phase2; this local native boundary drains only
        // the accepted processor records before changing their processing role.
        let event = if role == crate::ReplicaRole::None {
            7 // RemovingState, LoggingReplicatorImpl.cpp:1470–1485
        } else if role == crate::ReplicaRole::Unknown {
            4 // Closed
        } else if manager.role() == super::processor::ProcessingRole::Primary
            && matches!(
                role,
                crate::ReplicaRole::ActiveSecondary | crate::ReplicaRole::IdleSecondary
            )
        {
            5
        } else if role == crate::ReplicaRole::Primary {
            3
        } else {
            4
        };
        self.finish_generation(manager, event).await?;
        manager.set_role(role);
        if role == crate::ReplicaRole::Primary {
            self.enable_barriers(manager)?;
        }
        Ok(())
    }

    /// Native PrepareForReplicaRoleTransitionAsync waits LSN ordering before
    /// Information (LoggingReplicatorImpl.cpp:1459–1498). Here actual lower
    /// acceptance and upper publication are separately owned, so fence/wait
    /// those dispositions before placing the last processor dispatch boundary.
    pub(crate) async fn finish_generation(
        &self,
        manager: &Arc<KernelManager>,
        event: i32,
    ) -> Result<()> {
        self.fence_publication();
        self.publications_drained().await;
        let boundary = manager.local_boundary(12, event)?;
        let flushed = boundary.flush.wait().await.as_ref().clone();
        let applied = boundary.apply.wait().await.as_ref().clone();
        let processed = boundary.processing.wait().await.as_ref().clone();
        self.stop().await;
        // Native terminal processing completion is not successful flush/Apply.
        flushed.and(applied).and(processed)
    }

    #[cfg(test)]
    pub(crate) fn publications_fenced(&self) -> bool {
        !self.publication.state.lock().unwrap().accepting
    }

    #[cfg(test)]
    pub(crate) async fn group_idle(&self) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while self.group.lock().unwrap().running || self.live.count.load(Ordering::Acquire) != 0
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("native group commit reaches idle");
    }
}
