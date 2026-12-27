// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! V2 admission and completion over the public V1 replicator.
//! TransactionManager.cpp:328-478 distinguishes admission from completion.
//! Application captures never enter lower Submit or its owner/destructor locks.

use super::{
    logging_replicator::{Activity, LoggingReplicator, ProcessingRole},
    map::{PrimaryAdmission, RecordNode},
    publication_gate::{Publication, PublicationGate},
    record::{InformationEvent, Record, RecordKind},
    status::Status,
    transaction_manager::TransactionManager,
    version::Completion,
};
use crate::{
    ApiFuture, Cancellation, Error, OperationContext, OperationData, Result, Transaction,
    TransactionBase,
};
use fube_data::{IStateReplicator, ReplicationAdmission};
use fube_runtime::extensions::{
    CallLane, CallOrigin, DisposalTracker, ExecutionRuntime, ManagedObject, ObjectQuota,
};
use std::{
    sync::{mpsc, Arc, Mutex},
    time::{Duration, Instant},
};

#[cfg(test)]
type PublicationPause = (i64, mpsc::SyncSender<()>, mpsc::Receiver<()>);
#[cfg(test)]
type GroupAttempt = (u64, Result<i64>);

fn allocation(error: Error) -> Error {
    if error.kind() == fube_runtime::ErrorKind::ResourceExhausted {
        // Explicit finite Rust allocator boundary, not native writer throttle.
        Status::InsufficientResources.error()
    } else {
        error
    }
}

pub(crate) struct RuntimeLower {
    lower: Arc<dyn IStateReplicator>,
    copy_limits: (usize, usize),
    execution: ExecutionRuntime,
    drivers: tokio::runtime::Handle,
    payloads: ObjectQuota,
    disposal: DisposalTracker,
    gate: Arc<PublicationGate>,
    #[cfg(test)]
    pub(crate) last_admitted: std::sync::atomic::AtomicI64,
    #[cfg(test)]
    pub(crate) publication_pause: Mutex<Option<PublicationPause>>,
    #[cfg(test)]
    pub(crate) group_attempts: Mutex<Vec<GroupAttempt>>,
    #[cfg(test)]
    pub(crate) group_pause: Mutex<Option<Completion<()>>>,
}

struct Payload {
    record: Record,
    transaction: Option<Arc<Transaction>>,
    context: Option<Arc<dyn OperationContext>>,
    memory: Option<Arc<super::memory_log::Retention>>,
}

struct Submission {
    chain: Option<PrimaryAdmission>,
    wire: OperationData,
    payload: ManagedObject<Mutex<Option<Payload>>>,
}

struct Accepted {
    activity: Arc<Activity>,
    lower: ReplicationAdmission,
    payload: ManagedObject<Mutex<Option<Payload>>>,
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
    #[cfg(test)]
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
        Ok(Arc::new(Self {
            lower,
            copy_limits: (settings.operation_segments, settings.operation_bytes),
            execution,
            drivers: tokio::runtime::Handle::current(),
            payloads: ObjectQuota::new(32)?,
            disposal: DisposalTracker::default(),
            gate: PublicationGate::new(),
            #[cfg(test)]
            last_admitted: std::sync::atomic::AtomicI64::new(0),
            #[cfg(test)]
            publication_pause: Mutex::new(None),
            #[cfg(test)]
            group_attempts: Mutex::new(Vec::new()),
            #[cfg(test)]
            group_pause: Mutex::new(None),
        }))
    }

    pub(crate) fn copy_limits(&self) -> (usize, usize) {
        self.copy_limits
    }

    pub(super) fn state_replicator(&self) -> Arc<dyn IStateReplicator> {
        self.lower.clone()
    }

    pub(super) fn execution(&self) -> &ExecutionRuntime {
        &self.execution
    }

    pub(crate) fn become_primary(self: &Arc<Self>, manager: &Arc<LoggingReplicator>) -> Result<()> {
        if manager.role() != ProcessingRole::Primary {
            return Err(Status::NotPrimary.error());
        }
        let pending = manager.map.pending();
        let (election, driver) = self.gate.elect()?;
        let logging = self.clone();
        let manager = manager.clone();
        drop(self.drivers.spawn(async move {
            let _driver = driver;
            election.reconcile(&logging, &manager, pending).await;
        }));
        Ok(())
    }

    pub(crate) fn request_group(self: &Arc<Self>, manager: Arc<LoggingReplicator>) {
        let Some((election, driver)) = self.gate.request_group() else {
            return;
        };
        let flush = manager.log.inner.current_flush();
        let runtime = self.clone();
        drop(self.drivers.spawn(async move {
            let _driver = driver;
            election
                .groups
                .run(&runtime, &manager, &election.retired, flush)
                .await;
        }));
    }

    pub(crate) fn admit(
        self: &Arc<Self>,
        manager: Arc<LoggingReplicator>,
        record: Record,
        transaction: Option<Arc<Transaction>>,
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
        // A queued Begin/Add must reconcile its first cache using the known
        // disposition. A timeout on the observer cannot supply that answer.
        receive.recv().map_err(|_| Error::Closed)?
    }

    pub(crate) fn admit_async(
        self: &Arc<Self>,
        manager: Arc<LoggingReplicator>,
        record: Record,
        transaction: Option<Arc<Transaction>>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'static, Arc<Activity>> {
        let started = self.start(manager, record, transaction, context, Entry::Async);
        Box::pin(async move { started?.initial.wait().await.as_ref().clone() })
    }

    pub(super) async fn abort_inherited(
        self: &Arc<Self>,
        manager: &Arc<LoggingReplicator>,
        begin: &RecordNode,
    ) -> Result<Arc<Activity>> {
        let id = begin
            .transaction_id()
            .expect("pending Begin has a transaction ID");
        let admission = self.start(
            manager.clone(),
            TransactionManager::end_record(id, false),
            begin.transaction(),
            None,
            Entry::InheritedAbort,
        )?;
        admission.initial.wait().await.as_ref().clone()
    }

    fn prepare(
        &self,
        manager: &LoggingReplicator,
        record: Record,
        transaction: Option<Arc<Transaction>>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<Submission> {
        record.validate_execution()?;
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
        let chain = manager.map.reserve_primary(&record)?;
        let wire = record.encode()?;
        let (segments, bytes) = self.copy_limits;
        if wire.segments().len() + 1 > segments || wire.bytes() + 4 > bytes {
            return Err(Error::new(
                fube_runtime::ErrorKind::ReplicationOperationTooLarge,
                "finite native copy framing including stage",
            ));
        }
        // End and Barrier use the same finite capture and log budgets as Begin.
        let payload = self
            .execution
            .reserve_object_with_origin(&self.payloads, &self.disposal, CallOrigin::default())
            .map_err(allocation)?
            .publish(Mutex::new(None));
        let memory = manager.reserve_memory(&record)?;
        *payload.get().lock().unwrap() = Some(Payload {
            record,
            transaction,
            context,
            memory,
        });
        Ok(Submission {
            chain,
            wire,
            payload,
        })
    }

    fn start(
        self: &Arc<Self>,
        manager: Arc<LoggingReplicator>,
        record: Record,
        transaction: Option<Arc<Transaction>>,
        context: Option<Arc<dyn OperationContext>>,
        entry: Entry,
    ) -> Result<Arc<Admission>> {
        self.start_inner(manager.clone(), record, transaction, context, entry)
            .inspect_err(|error| {
                if Status::InsufficientResources.matches(error) {
                    // Finite allocation failure is a fault, not queue pressure.
                    manager.faults.replication_error(error);
                }
            })
    }

    fn start_inner(
        self: &Arc<Self>,
        manager: Arc<LoggingReplicator>,
        record: Record,
        transaction: Option<Arc<Transaction>>,
        context: Option<Arc<dyn OperationContext>>,
        entry: Entry,
    ) -> Result<Arc<Admission>> {
        let (publication, driver, election) = self.gate.reserve()?;
        let election = election.filter(|_| {
            (record.transaction_id().is_some() || matches!(record.kind, RecordKind::Backup(_)))
                && !matches!(entry, Entry::InheritedAbort)
        });
        let submission = self.prepare(&manager, record, transaction, context)?;
        let (synchronous, deadline) = match entry {
            Entry::Blocking(send, deadline) => (Some(send), Some(deadline)),
            Entry::Async | Entry::InheritedAbort => (None, None),
        };
        let budget = deadline.map_or(Duration::from_secs(30), |until| {
            until
                .saturating_duration_since(Instant::now())
                .min(Duration::from_secs(30))
        });
        let permit = self
            .execution
            .reserve(CallLane::Provider, CallOrigin::default(), budget, false)
            .map_err(allocation)?;
        let admission = Arc::new(Admission {
            initial: Completion::new(),
            synchronous: Mutex::new(synchronous),
        });
        let observer = admission.clone();
        let logging = self.clone();
        let owner = manager.clone();
        let work: ApiFuture<'static, _> = Box::pin(async move {
            if let Some(election) = election {
                election.establish(&logging, &owner).await?;
            }
            // Bound only the admission invocation, never the lifetime of an
            // accepted multi-operation transaction.
            permit
                .run_future(logging.replicate(owner, submission, observer))
                .await
        });
        let runtime = self.clone();
        let observer = admission.clone();
        drop(self.drivers.spawn(async move {
            let _driver = driver;
            match work.await {
                Ok(accepted) => runtime.complete(manager, accepted, publication).await,
                Err(error) => observer.publish(Err(error)),
            }
        }));
        Ok(admission)
    }

    async fn replicate(
        self: Arc<Self>,
        manager: Arc<LoggingReplicator>,
        submission: Submission,
        admission: Arc<Admission>,
    ) -> Result<Accepted> {
        let Submission {
            chain,
            wire,
            payload,
        } = submission;
        let lower = match self.lower.replicate(wire, Cancellation::default()).await {
            Ok(accepted) => accepted,
            Err(error) => {
                manager.faults.replication_error(&error);
                drop(chain);
                // Retire supervised captures before either observer sees rejection.
                let receipt = payload.receipt();
                drop(payload);
                let error = receipt.wait().await.err().unwrap_or(error);
                admission.publish(Err(error.clone()));
                return Err(error);
            }
        };
        #[cfg(test)]
        self.pause_before_publication(lower.sequence_number);
        let mut captured = payload
            .get()
            .lock()
            .expect("payload poisoned")
            .take()
            .unwrap();
        captured.record.lsn = lower.sequence_number;
        let activity = self.gate.publish(|| {
            let node = RecordNode::new(captured.record, captured.transaction, captured.context)?;
            let activity = Activity::new(node, true);
            if let Some(retention) = captured.memory {
                activity.node.retain_memory(retention);
            }
            manager.append(activity.clone())?;
            Ok(activity)
        })?;
        // A synchronous Begin can immediately submit its next operation.
        drop(chain);
        admission.publish(Ok(activity.clone()));
        Ok(Accepted {
            activity,
            lower,
            payload,
        })
    }

    async fn complete(
        self: &Arc<Self>,
        manager: Arc<LoggingReplicator>,
        accepted: Accepted,
        publication: Publication,
    ) {
        let Accepted {
            activity,
            mut lower,
            payload,
        } = accepted;
        manager.start_completion(activity.clone());
        let record = activity.node.record();
        if manager.faults.is_closing()
            || manager
                .log
                .inner
                .needs_flush(record.is_terminal_transaction())
        {
            manager.flush(Ok(()));
        }
        if manager.transactions.needs_group_commit(record) {
            self.request_group(manager.clone());
        }
        // Apply/quorum can depend on the retiring generation's final boundary.
        drop(publication);
        let quorum = lower
            .completion
            .wait(Cancellation::default())
            .await
            .map(|_| ());
        manager.complete_replication(&activity, quorum);
        activity.result.wait().await;
        activity.processing.wait().await;
        let receipt = payload.receipt();
        drop(payload);
        let _ = receipt.wait().await;
    }

    pub(super) fn fence_publication(&self) {
        self.gate.fence();
    }

    pub(crate) async fn wait_publications(&self) {
        self.gate.published().await;
    }

    pub(crate) async fn drained(&self) {
        self.gate.drained().await;
        self.disposal.drained().await;
    }

    pub(crate) async fn stop(&self) {
        self.gate.fence();
        self.gate.published().await;
        self.drained().await;
    }

    /// LoggingReplicatorImpl.cpp:1459-1498 waits for ordered publication before
    /// Information, then quiesces the generation even on flush/Apply failure.
    pub(crate) async fn finish_generation(
        &self,
        manager: &Arc<LoggingReplicator>,
        event: InformationEvent,
    ) -> Result<()> {
        self.gate.fence();
        self.gate.published().await;
        let boundary = manager.information(event)?;
        let flushed = boundary.flush.wait().await.as_ref().clone();
        let applied = boundary.apply.wait().await.as_ref().clone();
        let processed = boundary.processing.wait().await.as_ref().clone();
        self.drained().await;
        flushed.and(applied).and(processed)
    }
}

#[cfg(test)]
impl RuntimeLower {
    pub(super) fn enable_barriers(&self, manager: &LoggingReplicator) -> Result<()> {
        if manager.role() != ProcessingRole::Primary {
            return Err(Status::NotPrimary.error());
        }
        self.gate.elect().map(drop)
    }

    pub(super) fn publication<T>(&self, publish: impl FnOnce() -> Result<T>) -> Result<T> {
        self.gate.publish(publish)
    }

    fn pause_before_publication(&self, lsn: i64) {
        self.last_admitted
            .store(lsn, std::sync::atomic::Ordering::Release);
        let pause = self
            .publication_pause
            .lock()
            .unwrap()
            .take_if(|pause| pause.0 == lsn);
        if let Some((_, entered, release)) = pause {
            let _ = entered.send(());
            release
                .recv_timeout(Duration::from_secs(2))
                .expect("publication probe released");
        }
    }

    pub(crate) fn publications_fenced(&self) -> bool {
        self.gate.fenced()
    }

    pub(crate) async fn group_idle(&self) {
        tokio::time::timeout(Duration::from_secs(2), self.gate.drained())
            .await
            .expect("native group commit reaches idle");
    }
}
