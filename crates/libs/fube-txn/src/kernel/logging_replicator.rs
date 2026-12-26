// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! LoggingReplicatorImpl: coordinates transactions, log ordering and dispatch.
//! Lower sequence assignment/completions and an established role are explicit
//! offline seams, not a transport, persistence or role-authority implementation.

mod recovery;
mod truncate_tail;

use super::{
    checkpoint_manager::CheckpointManager,
    log_manager::{DurableLog, Flush},
    log_records_dispatcher::LogRecordsDispatcher,
    map::{RecordNode, TransactionMap},
    operation_processor::{FaultState, OperationProcessor},
    record::{InformationEvent, Record, RecordKind},
    replicated_log_manager::ReplicatedLogManager,
    runtime_lower::RuntimeLower,
    state_manager::StateManager,
    status::{self, Status},
    transaction::{own, KernelTransaction, RetryRuntime},
    transaction_manager::TransactionManager,
    version::{Completion, VersionManager},
};
#[cfg(test)]
use super::{controlled_lower::ControlledLower, record::PhysicalRecordType};
#[cfg(test)]
use crate::{
    internal::ITransactionStateManager, AtomicOperation, AtomicRedoOperation, ITransactionManager,
    TransactionId,
};
use crate::{
    ApiFuture, Epoch, Error, ITransactionVersionManager, ITransactionalReplicator, IVersionManager,
    OperationContext, OperationData, ReplicaRole, Result, SequenceNumber, StateProviderId,
    Transaction, TryRemoveVersionResult,
};
use std::sync::{
    atomic::{AtomicI64, AtomicU64, Ordering},
    Arc, Mutex, OnceLock, Weak,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProcessingRole {
    Primary,
    Secondary,
    Recovery,
    Inactive,
}
impl LoggingReplicator {
    pub(crate) async fn stable_permission(&self, lsn: i64) -> Result<()> {
        self.operations.stable_permission(lsn).await
    }
    pub(crate) fn index_if_needed(&self, interval: u64) -> Result<()> {
        self.log.index_if_needed(interval)
    }
    pub(crate) fn runtime_checkpoint<T>(
        &self,
        create: impl FnOnce(i64) -> Result<Option<(Arc<Activity>, T)>>,
    ) -> Result<Option<T>> {
        let Some((activity, result)) = self.log.insert_checkpoint(&self.map, create)? else {
            return Ok(None);
        };
        #[cfg(test)]
        self.pause_physical_insertion(PhysicalRecordType::BeginCheckpoint);
        activity.replication.complete(Ok(()));
        self.start_completion(activity.clone());
        self.flush(Ok(()));
        Ok(Some(result))
    }
    pub(super) fn configure_checkpoints(
        self: &Arc<Self>,
        policy: super::log_truncation_manager::LogTruncationManager,
    ) {
        assert!(
            self.checkpoints
                .set(CheckpointManager::new(self, policy))
                .is_ok(),
            "checkpoint manager already bound"
        );
    }
    pub(super) fn checkpoints(&self) -> Option<&Arc<CheckpointManager>> {
        self.checkpoints.get()
    }
    #[cfg(test)]
    fn pause_physical_insertion(&self, kind: PhysicalRecordType) {
        let pause = {
            let mut slot = self.physical_insertion_pause.lock().unwrap();
            if slot.as_ref().is_some_and(|(k, _, _)| *k == kind) {
                slot.take()
            } else {
                None
            }
        };
        if let Some((_, entered, release)) = pause {
            let _ = entered.send(());
            release
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
        }
    }
    pub(super) async fn reset_copy_log(
        &self,
        metadata: &super::copy_codec::CopyMetadata,
        files: super::log_manager::LogFiles,
    ) -> Result<()> {
        if self.role() != ProcessingRole::Secondary {
            return Err(Status::InvalidOperation.error());
        }
        if self.memory().is_none() {
            self.log.inner.create_copy_log(files, metadata).await?;
        }
        self.log.reset_copy(metadata)?;
        self.map.reuse();
        self.map.set_covered(metadata.checkpoint);
        self.dispatcher.reset();
        self.operations
            .reset_progress(metadata.starting, metadata.checkpoint);
        Ok(())
    }
}

pub(crate) struct Activity {
    pub(crate) physical_position: AtomicU64,
    pub(crate) checkpoint_entered: Completion<()>,
    pub(crate) checkpoint_prepared: Mutex<Option<Completion<()>>>,
    pub(super) io_error: Mutex<Option<Error>>,
    pub(crate) previous_stable: AtomicI64,
    pub(crate) node: Arc<RecordNode>,
    pub(crate) flush: Completion<()>,
    pub(crate) apply: Completion<()>,
    pub(crate) replication: Completion<()>,
    pub(crate) processing: Completion<()>,
    pub(crate) result: Completion<SequenceNumber>,
    pub(super) primary: bool,
}

impl Activity {
    pub(super) async fn primary_result(&self) -> Result<()> {
        let apply = self.apply.wait().await;
        let replication = self.replication.wait().await;
        status::accepted_result(apply.as_ref(), replication.as_ref())
    }

    pub(crate) fn new(node: Arc<RecordNode>, primary: bool) -> Arc<Self> {
        Arc::new(Self {
            physical_position: AtomicU64::new(u64::MAX),
            checkpoint_entered: Completion::new(),
            checkpoint_prepared: Mutex::new(None),
            io_error: Mutex::new(None),
            previous_stable: AtomicI64::new(-1),
            node,
            flush: Completion::new(),
            apply: Completion::new(),
            replication: Completion::new(),
            processing: Completion::new(),
            result: Completion::new(),
            primary,
        })
    }
}

struct AccessState {
    application: bool,
    terminal: bool,
    faulted: bool,
}
struct CleanupState {
    state: Mutex<(bool, usize)>,
    changed: tokio::sync::Notify,
}
pub(crate) struct CleanupEntry(Arc<CleanupState>);
impl Drop for CleanupEntry {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().1 -= 1;
        self.0.changed.notify_waiters();
    }
}

#[cfg(test)]
type PhysicalInsertionPause = (
    PhysicalRecordType,
    std::sync::mpsc::SyncSender<()>,
    std::sync::mpsc::Receiver<()>,
);
pub(crate) struct LoggingReplicator {
    #[cfg(test)]
    pub(crate) physical_insertion_pause: Mutex<Option<PhysicalInsertionPause>>,
    #[cfg(test)]
    pub(crate) flush_extracted: Mutex<
        Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
    self_weak: Weak<Self>,
    #[cfg(test)]
    pub(crate) lower: Arc<ControlledLower>,
    runtime: OnceLock<Arc<RuntimeLower>>,
    checkpoints: OnceLock<Arc<CheckpointManager>>,
    pub(super) transactions: TransactionManager,
    pub(crate) state_manager: Arc<StateManager>,
    pub(crate) map: Arc<TransactionMap>,
    pub(crate) versions: VersionManager,
    pub(crate) faults: Arc<FaultState>,
    pub(super) operations: Arc<OperationProcessor>,
    replica_role: Mutex<ReplicaRole>,
    pub(super) log: ReplicatedLogManager,
    dispatcher: LogRecordsDispatcher,
    access: Mutex<AccessState>,
    cleanup: Arc<CleanupState>,
    replicator: Option<Weak<dyn ITransactionalReplicator>>,
    #[cfg(test)]
    unregister_error: Mutex<Option<Error>>,
}

impl LoggingReplicator {
    /// Already-established bootstrap has logical tail/version1 (LogManager.cpp:
    /// 286–336). Physical bootstrap and primary election are not synthesized here.
    #[cfg(test)]
    pub(crate) fn established(
        state_manager: Arc<StateManager>,
        lower: Arc<ControlledLower>,
        role: ProcessingRole,
        covered_prefix: SequenceNumber,
        retry: Arc<RetryRuntime>,
    ) -> Arc<Self> {
        Self::with_tail(state_manager, lower, role, covered_prefix, retry, 1, None)
    }

    fn with_tail(
        state_manager: Arc<StateManager>,
        #[cfg(test)] lower: Arc<ControlledLower>,
        role: ProcessingRole,
        covered_prefix: SequenceNumber,
        retry: Arc<RetryRuntime>,
        tail: SequenceNumber,
        replicator: Option<Weak<dyn ITransactionalReplicator>>,
    ) -> Arc<Self> {
        let map = Arc::new(TransactionMap::new(covered_prefix));
        let operations = Arc::new(OperationProcessor::new(
            state_manager.clone(),
            map.clone(),
            role,
            tail,
            replicator.clone(),
        ));
        let faults = state_manager.faults.clone();
        let manager = Arc::new_cyclic(|self_weak| Self {
            #[cfg(test)]
            flush_extracted: Mutex::new(None),
            self_weak: self_weak.clone(),
            #[cfg(test)]
            lower,
            runtime: OnceLock::new(),
            checkpoints: OnceLock::new(),
            transactions: TransactionManager::new(self_weak.clone(), retry),
            state_manager: state_manager.clone(),
            map,
            versions: operations.versions.clone(),
            faults,
            operations,
            replica_role: Mutex::new(match role {
                ProcessingRole::Primary => ReplicaRole::Primary,
                ProcessingRole::Secondary => ReplicaRole::IdleSecondary,
                ProcessingRole::Recovery | ProcessingRole::Inactive => ReplicaRole::Unknown,
            }),
            #[cfg(test)]
            physical_insertion_pause: Mutex::new(None),
            log: ReplicatedLogManager::new(tail),
            dispatcher: LogRecordsDispatcher::default(),
            access: Mutex::new(AccessState {
                application: true,
                terminal: false,
                faulted: false,
            }),
            cleanup: Arc::new(CleanupState {
                state: Mutex::new((true, 0)),
                changed: tokio::sync::Notify::new(),
            }),
            replicator,
            #[cfg(test)]
            unregister_error: Mutex::new(None),
        });
        state_manager.bind_logging(Arc::downgrade(&manager));
        manager
    }

    fn shared(&self) -> Arc<Self> {
        self.self_weak
            .upgrade()
            .expect("manager activity has shared owner")
    }
    pub(crate) fn bind_runtime(&self, lower: Arc<RuntimeLower>) {
        self.transactions.enable_limits();
        self.versions.set_limits(64, 512);
        assert!(self.runtime.set(lower).is_ok(), "runtime already bound");
    }
    pub(super) fn runtime(&self) -> Option<Arc<RuntimeLower>> {
        self.runtime.get().cloned()
    }
    pub(crate) fn role(&self) -> ProcessingRole {
        self.operations.role()
    }
    pub(crate) fn set_role(&self, role: ReplicaRole) {
        let processing = if role == ReplicaRole::Primary {
            ProcessingRole::Primary
        } else if matches!(
            role,
            ReplicaRole::ActiveSecondary | ReplicaRole::IdleSecondary
        ) {
            ProcessingRole::Secondary
        } else {
            ProcessingRole::Inactive
        };
        self.operations.set_role(processing);
        *self.replica_role.lock().unwrap() = role;
    }
    pub(crate) fn memory(&self) -> Option<Arc<Mutex<super::memory_log::MemoryLog>>> {
        self.log.inner.memory()
    }
    pub(crate) fn reserve_memory(
        &self,
        record: &Record,
    ) -> Result<Option<Arc<super::memory_log::Retention>>> {
        self.memory()
            .map(|memory| memory.lock().unwrap().reserve(record))
            .transpose()
    }
    pub(crate) fn physical_truncate(&self, position: u64) -> Result<bool> {
        self.log.physical_truncate(position)
    }
    pub(super) fn fresh(
        state_manager: Arc<StateManager>,
        retry: Arc<RetryRuntime>,
        replicator: Option<Weak<dyn ITransactionalReplicator>>,
    ) -> Arc<Self> {
        let manager = Self::with_tail(
            state_manager,
            #[cfg(test)]
            Arc::new(ControlledLower::new(2)),
            ProcessingRole::Recovery,
            0,
            retry,
            0,
            replicator,
        );
        manager.transactions.enable_limits();
        manager.versions.set_limits(64, 512);
        manager
    }
    pub(crate) fn open_memory(&self, capacity: usize) -> Result<()> {
        if self.tail() != 0 || self.memory().is_some() {
            return Err(Error::InvalidInput("fresh memory open repeated"));
        }
        let mut memory = super::memory_log::MemoryLog::new(capacity)?;
        for record in memory.bootstrap()? {
            let activity = self.replay_record(record.encode()?, None)?;
            activity
                .node
                .retain_memory(memory.reserve(activity.node.record())?);
            for entry in &mut memory.entries {
                if entry
                    .logical
                    .as_ref()
                    .is_some_and(|node| node.record() == activity.node.record())
                {
                    activity
                        .physical_position
                        .store(entry.position, Ordering::Release);
                    entry.logical = Some(activity.node.clone());
                }
            }
        }
        self.flush(Ok(()));
        self.log.inner.install_memory(memory);
        self.set_role(ReplicaRole::Unknown);
        Ok(())
    }
    pub(crate) fn gate(&self) -> Result<()> {
        let access = self.access.lock().unwrap();
        if access.application && !access.terminal && !access.faulted {
            Ok(())
        } else {
            Err(Status::ObjectClosed.error())
        }
    }
    #[cfg(test)]
    pub(crate) fn close_activity_gate(&self) {
        self.fence_terminal();
        self.cleanup.state.lock().unwrap().0 = false;
    }
    pub(crate) fn fence_application(&self) {
        self.access.lock().unwrap().application = false;
    }
    pub(crate) fn fence_fault(&self) {
        let mut access = self.access.lock().unwrap();
        access.faulted = true;
        access.application = false;
    }
    pub(crate) fn fence_terminal(&self) {
        let mut access = self.access.lock().unwrap();
        access.terminal = true;
        access.application = false;
    }
    pub(crate) fn open_activity_gate(&self) -> Result<()> {
        let mut access = self.access.lock().unwrap();
        if access.terminal || access.faulted || self.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        access.application = true;
        Ok(())
    }
    pub(crate) fn open_cleanup_gate(&self) {
        self.cleanup.state.lock().unwrap().0 = true;
    }
    pub(crate) fn cleanup_entry(&self) -> Result<CleanupEntry> {
        let mut state = self.cleanup.state.lock().unwrap();
        if !state.0 {
            return Err(Status::ObjectClosed.error());
        }
        state.1 += 1;
        Ok(CleanupEntry(self.cleanup.clone()))
    }
    pub(crate) async fn close_cleanup_gate(&self) {
        self.cleanup.state.lock().unwrap().0 = false;
        loop {
            let changed = self.cleanup.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.cleanup.state.lock().unwrap().1 == 0 {
                return;
            }
            changed.await;
        }
    }
    pub(crate) async fn processing_drained(&self) {
        self.log.processing_drained().await;
    }
    pub(crate) async fn wait_lsn_ordering(&self) {
        if let Some(runtime) = self.runtime() {
            runtime.wait_publications().await;
        }
        self.log.wait_for_ordering().await;
    }
    pub(super) fn writable(&self) -> Result<()> {
        use fube_runtime::ServicePartitionAccessStatus as Access;
        self.gate()?;
        let Some(weak) = &self.replicator else {
            return Ok(());
        };
        let replicator = weak.upgrade().ok_or_else(|| Status::ObjectClosed.error())?;
        if self.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        // StateManager.cpp:4715-4754 permits transient access revocations.
        match replicator.get_stateful_partition().get_write_status()? {
            Access::Invalid => Err(Error::InvalidInput("invalid native write status")),
            Access::NotPrimary => Err(Status::NotPrimary.error()),
            _ => Ok(()),
        }
    }
    pub(crate) async fn pause_dispatch(&self) -> Result<impl Drop + '_> {
        self.dispatcher.drain_and_pause().await
    }
    pub(crate) fn epoch(&self) -> Epoch {
        self.log.epoch()
    }
    pub(crate) async fn wait_flushed(&self, upto: i64) -> Result<()> {
        self.log.inner.wait_flushed(upto, &self.faults).await
    }
    #[cfg(test)]
    pub(crate) fn inject_unregister_error(&self, error: Error) {
        *self
            .unregister_error
            .lock()
            .expect("unregister seam poisoned") = Some(error);
    }
    #[cfg(test)]
    pub(crate) fn script_throttle(&self, outcomes: impl IntoIterator<Item = Result<()>>) {
        self.transactions.script_throttle(outcomes);
    }
    pub(super) fn replica_role(&self) -> ReplicaRole {
        *self.replica_role.lock().unwrap()
    }
    #[cfg(test)]
    pub(crate) fn new_transaction(&self) -> Result<Arc<KernelTransaction>> {
        let manager: Weak<dyn ITransactionManager> = match &self.replicator {
            Some(replicator) => replicator.clone(),
            None => self.self_weak.clone(),
        };
        self.transactions.create(manager)
    }
    pub(crate) fn tail(&self) -> SequenceNumber {
        self.log.tail()
    }
    pub(crate) fn stable(&self) -> SequenceNumber {
        self.operations.stable()
    }
    pub(crate) fn version(&self) -> SequenceNumber {
        self.operations.version()
    }
    #[cfg(test)]
    pub(crate) fn records(&self) -> Vec<Arc<Activity>> {
        self.log.ordered(|inner| inner.records())
    }
    #[cfg(test)]
    pub(crate) fn queued_lsns(&self) -> Vec<SequenceNumber> {
        self.log.queued_lsns()
    }
    #[cfg(test)]
    pub(crate) fn notifications(&self) -> Vec<(TransactionId, SequenceNumber)> {
        self.operations.notifications()
    }
    /// Nonthrowing notification observation seam. It does not manufacture the
    /// full ITransactionalReplicator source needed by the public SDK handler.
    #[cfg(test)]
    pub(crate) fn set_commit_callback(
        &self,
        callback: Option<super::operation_processor::CommitCallback>,
    ) {
        self.operations.set_commit_callback(callback);
    }
    /// Recovery-role probes surface the original latched callback/log status;
    /// they do not simulate persisted Open or ReportFault-driven recovery.
    #[cfg(test)]
    pub(crate) fn recovery_result(&self) -> Result<()> {
        if self.role() != ProcessingRole::Recovery {
            return Err(Status::NotImplemented.error());
        }
        self.faults
            .service_error()
            .or_else(|| self.faults.log_error())
            .map_or(Ok(()), Err)
    }
    #[cfg(test)]
    pub(crate) fn activity(&self, lsn: SequenceNumber) -> Arc<Activity> {
        self.records()
            .into_iter()
            .find(|record| record.node.lsn() == lsn)
            .expect("admitted LSN exists")
    }

    pub(super) fn admit(
        &self,
        mut record: Record,
        transaction: Option<Arc<dyn Transaction>>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<Arc<Activity>> {
        self.transactions.preflight(&record)?;
        record.lsn = -1;
        if let Some(runtime) = self.runtime() {
            return runtime.admit(self.shared(), record, transaction, context);
        }
        #[cfg(not(test))]
        return Err(Error::Closed);
        #[cfg(test)]
        self.admit_controlled(record, transaction, context)
    }

    #[cfg(test)]
    fn admit_controlled(
        &self,
        mut record: Record,
        transaction: Option<Arc<dyn Transaction>>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<Arc<Activity>> {
        let _chain = self.map.reserve_primary(&record)?;
        let wire = record.encode()?;
        let lsn = self
            .lower
            .admit(wire)
            .inspect_err(|error| self.faults.replication_error(error))?;
        record.lsn = lsn;
        let node = RecordNode::new(record, transaction, context)?;
        let activity = Activity::new(node, true);
        self.append(activity.clone())?;
        self.start_completion(activity.clone());
        Ok(activity)
    }

    pub(crate) fn append(&self, activity: Arc<Activity>) -> Result<()> {
        self.log.append(activity, &self.map, &self.faults, |lsn| {
            self.checkpoints()
                .map_or(Ok(None), |manager| manager.checkpoint_on_barrier(lsn))
        })
    }

    #[cfg(test)]
    pub(crate) fn observe_admission(
        admitted: Result<Arc<Activity>>,
    ) -> ApiFuture<'static, SequenceNumber> {
        match admitted {
            Err(error) => Box::pin(async move { Err(error) }),
            Ok(activity) => Box::pin(async move { activity.result.wait().await.as_ref().clone() }),
        }
    }
    #[cfg(test)]
    pub(crate) fn barrier(&self, advertised: SequenceNumber) -> Result<Arc<Activity>> {
        self.admit(Record::barrier(advertised), None, None)
    }

    /// Local dispatch boundary; no lower LSN is assigned.
    pub(crate) fn information(&self, event: InformationEvent) -> Result<Arc<Activity>> {
        let activity = self.log.information(&self.map, self.role(), event)?;
        #[cfg(test)]
        self.pause_physical_insertion(PhysicalRecordType::Information);
        activity.replication.complete(Ok(()));
        self.start_completion(activity.clone());
        self.flush(Ok(()));
        Ok(activity)
    }

    pub(crate) fn observe_async(
        &self,
        mut record: Record,
        transaction: Option<Arc<dyn Transaction>>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'static, SequenceNumber> {
        if let Some(runtime) = self.runtime() {
            if let Err(error) = self.transactions.preflight(&record) {
                return Box::pin(async move { Err(error) });
            }
            record.lsn = -1;
            let manager = self.shared();
            let work = runtime.admit_async(manager.clone(), record, transaction, context);
            return own(Box::pin(async move {
                match work.await {
                    Ok(activity) => activity.result.wait().await.as_ref().clone(),
                    Err(error) => Err(error),
                }
            }));
        }
        #[cfg(not(test))]
        return Box::pin(async { Err(Error::Closed) });
        #[cfg(test)]
        Self::observe_admission(self.admit(record, transaction, context))
    }

    /// Progress-vector monotonicity is a narrow input seam. Same-epoch success
    /// precedes native tail equality; a local marker retains the existing tail.
    #[cfg(test)]
    pub(crate) fn update_epoch(
        &self,
        epoch: Epoch,
        previous_lsn: SequenceNumber,
        replica_id: i64,
        ticks: i64,
    ) -> Result<Option<Arc<Activity>>> {
        self.gate()?;
        self.update_epoch_provider(epoch, previous_lsn, replica_id, ticks)
    }
    fn update_epoch_provider(
        &self,
        epoch: Epoch,
        previous_lsn: i64,
        replica_id: i64,
        ticks: i64,
    ) -> Result<Option<Arc<Activity>>> {
        let Some(activity) = self.log.update_epoch(
            &self.map,
            self.role(),
            epoch,
            previous_lsn,
            replica_id,
            ticks,
        )?
        else {
            return Ok(None);
        };
        activity.replication.complete(Ok(()));
        self.start_completion(activity.clone());
        Ok(Some(activity))
    }

    /// LoggingReplicatorImpl::PerformUpdateEpochAsync runs before role publication.
    pub(super) async fn update_epoch_async(
        &self,
        epoch: Epoch,
        previous_lsn: SequenceNumber,
        replica_id: i64,
    ) -> Result<()> {
        if self.role() == ProcessingRole::Primary {
            self.wait_lsn_ordering().await;
        }
        if let Some(activity) = self.update_epoch_provider(
            epoch,
            previous_lsn,
            replica_id,
            super::identity::native_system_time()?,
        )? {
            self.flush(Ok(()));
            // Processing follows flush. The processor reports I/O faults separately to SF.
            activity.processing.wait().await.as_ref().clone()?;
        }
        Ok(())
    }

    /// Secondary metadata overwrites embedded LSN; copy leaves embedded LSN.
    /// This is a bounded replay probe, not persisted recovery/open.
    pub(crate) fn replay_record(
        &self,
        wire: OperationData,
        sequence: Option<SequenceNumber>,
    ) -> Result<Arc<Activity>> {
        if self.role() == ProcessingRole::Primary {
            return Err(Error::InvalidInput("replay requires a nonprimary role"));
        }
        let mut record = Record::decode(&wire)?;
        if let Some(lsn) = sequence {
            record.lsn = lsn;
        }
        Self::preflight_replay(&record)?;
        self.preflight_routing(&record)?;
        self.replay_decoded(record)
    }
    pub(super) fn preflight_routing(&self, record: &Record) -> Result<()> {
        if let RecordKind::Begin {
            metadata: Some(metadata),
            redo,
            ..
        }
        | RecordKind::Operation {
            metadata: Some(metadata),
            redo,
            ..
        } = &record.kind
        {
            self.state_manager
                .preflight_record(metadata, redo.as_ref())?;
        }
        Ok(())
    }
    pub(crate) fn preflight_replay(record: &Record) -> Result<()> {
        if record.transaction_id().is_some_and(|id| id < 0)
            || matches!(
                record.kind,
                RecordKind::Operation {
                    redo_only: true,
                    ..
                }
            )
        {
            return Err(Status::NotImplemented.error());
        }
        // Logical payloads stay opaque in the codec. Execution, including
        // covered-prefix replay, must preflight the native routing format
        // before append/map mutation. Decode-time ID advancement is separate.
        if let RecordKind::Begin { metadata, .. } | RecordKind::Operation { metadata, .. } =
            &record.kind
        {
            let metadata = metadata
                .as_ref()
                .ok_or(Error::InvalidInput("missing native named metadata"))?;
            let (provider, _) = super::named::decode(metadata)?;
            if provider == 0 {
                return Err(Error::InvalidInput("empty native provider identity"));
            }
        }
        Ok(())
    }
    pub(crate) fn replay_decoded(&self, record: Record) -> Result<Arc<Activity>> {
        Self::preflight_replay(&record)?;
        self.preflight_routing(&record)?;
        let transaction = record
            .transaction_id()
            .map(KernelTransaction::replay)
            .transpose()?
            .map(|transaction| transaction as Arc<dyn Transaction>);
        let retention = self.reserve_memory(&record)?;
        let node = RecordNode::new(record, transaction, None)?;
        if let Some(retention) = retention {
            node.retain_memory(retention);
        }
        let activity = Activity::new(node, false);
        self.append(activity.clone())?;
        activity.replication.complete(Ok(()));
        self.start_completion(activity.clone());
        Ok(activity)
    }
    /// SecondaryDrainManager::CopiedUpdateEpoch preserves supported local epoch
    /// record ownership through the writer's failed-flush path, unlike a new
    /// primary control's preflight. No new lower LSN or counterfeit success.
    pub(crate) fn replay_copied_epoch(&self, record: Record) -> Result<Option<Arc<Activity>>> {
        if self.role() == ProcessingRole::Primary {
            return Err(Error::InvalidInput(
                "copied epoch must be at secondary tail",
            ));
        }
        let Some(activity) =
            self.log
                .replay_copied_epoch(&self.map, self.map.covered_prefix(), record)?
        else {
            return Ok(None);
        };
        activity.replication.complete(Ok(()));
        Ok(Some(activity))
    }

    pub(crate) fn start_completion(&self, activity: Arc<Activity>) {
        if !activity.primary || activity.checkpoint_prepared.lock().unwrap().is_some() {
            return;
        }
        if activity.node.transaction_id().is_some() {
            self.transactions.start_completion(activity);
            return;
        }
        let manager = self.shared();
        drop(own(Box::pin(async move {
            let result = activity.primary_result().await;
            if result.is_ok() && matches!(activity.node.record().kind, RecordKind::Barrier { .. }) {
                let stable = activity.node.lsn();
                let previous = manager.operations.advance_stable(stable);
                activity.previous_stable.store(previous, Ordering::Release);
            }
            activity.processing.complete(Ok(()));
            activity
                .result
                .complete(result.map(|_| activity.node.lsn()));
            Ok(())
        })));
    }

    /// A successful flush buffers records until an explicit native boundary.
    /// Flush neither admits group-commit barriers nor completes quorum.
    pub(crate) fn flush(&self, result: Result<()>) {
        match self.log.flush(self, result) {
            Flush::Idle => {}
            Flush::Dispatch => self.start_dispatch(),
            Flush::Drain => {
                let manager = self.shared();
                drop(tokio::spawn(async move {
                    manager.log.inner.drain_durable(&manager).await;
                }));
            }
        }
    }

    pub(super) fn enqueue_flushed(&self, batch: Vec<Arc<Activity>>, flushed: Result<()>) -> bool {
        #[cfg(test)]
        if let Some((entered, release)) = self.flush_extracted.lock().unwrap().take() {
            let _ = entered.send(());
            release
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("flush probe released");
        }
        for activity in &batch {
            // Native completes each actual owned record with its failed
            // writer status, then dispatches it (LoggingReplicatorImpl.cpp:
            // 1306–1337). First global flush result must not hide local I/O.
            if let Err(error) = &flushed {
                self.faults.process_log_error(self.role(), error.clone());
            }
            activity.flush.complete(flushed.clone());
        }
        self.dispatcher.enqueue(batch, flushed)
    }

    pub(super) fn start_dispatch(&self) {
        let manager = self.shared();
        drop(own(Box::pin(async move {
            manager.dispatcher.run(&manager.operations).await;
            Ok(())
        })));
    }

    #[cfg(test)]
    pub(crate) fn replication(&self, lsn: SequenceNumber, result: Result<()>) {
        self.complete_replication(&self.activity(lsn), result);
    }

    pub(crate) fn complete_replication(&self, activity: &Arc<Activity>, result: Result<()>) {
        if let Err(error) = &result {
            self.faults.replication_error(error);
        }
        activity.replication.complete(result);
    }

    /// Demotion cleanup is operations-only, latest-backwards, status ignored.
    /// Original begins and all five map structures are deliberately retained.
    pub(crate) fn cleanup_pending_operations(&self) {
        for latest in self.map.latest_records() {
            let mut cursor = Some(latest);
            while let Some(node) = cursor {
                if matches!(node.record().kind, RecordKind::Operation { .. }) {
                    if let Some(context) = node.take_context() {
                        let _ = crate::internal::IStateProviderManager::unlock(
                            self.state_manager.as_ref(),
                            context.as_ref(),
                        );
                    }
                }
                cursor = node.parent();
            }
        }
    }
}

impl ITransactionVersionManager for LoggingReplicator {
    fn register(&self) -> ApiFuture<'_, SequenceNumber> {
        if let Err(error) = self.gate() {
            return Box::pin(async move { Err(error) });
        }
        self.versions.register()
    }
    fn unregister(&self, version: SequenceNumber) -> Result<()> {
        // Dispose must release a registered reader while role changes fence new work.
        let _activity = self.cleanup_entry()?;
        #[cfg(test)]
        if let Some(error) = self
            .unregister_error
            .lock()
            .expect("unregister seam poisoned")
            .take()
        {
            return Err(error);
        }
        self.versions.unregister(version)
    }
}

impl IVersionManager for LoggingReplicator {
    fn try_remove_checkpoint(
        &self,
        old: SequenceNumber,
        next: SequenceNumber,
    ) -> ApiFuture<'_, ()> {
        self.versions.try_remove_checkpoint(old, next)
    }
    fn try_remove_version(
        &self,
        provider: StateProviderId,
        commit: SequenceNumber,
        next: SequenceNumber,
    ) -> Result<TryRemoveVersionResult> {
        self.versions.try_remove_version(provider, commit, next)
    }
}

// Controlled log tests can run without a hosted TransactionalReplicator.
// Production transactions always use the public replicator as their manager.
#[cfg(test)]
impl ITransactionManager for LoggingReplicator {
    fn get_role(&self) -> ReplicaRole {
        self.replica_role()
    }
    fn create_transaction(&self) -> Result<Arc<dyn Transaction>> {
        self.new_transaction()
            .map(|transaction| transaction as Arc<dyn Transaction>)
    }
    fn create_atomic_operation(&self) -> Result<Arc<dyn AtomicOperation>> {
        Err(Status::NotImplemented.error())
    }
    fn create_atomic_redo_operation(&self) -> Result<Arc<dyn AtomicRedoOperation>> {
        Err(Status::NotImplemented.error())
    }
    fn single_operation_transaction_abort_unlock(
        &self,
        provider: StateProviderId,
        context: &dyn OperationContext,
    ) -> Result<()> {
        let _activity = self.cleanup_entry()?;
        // TransactionalReplicator.cpp:626–635 masks inner cleanup failure.
        let _ = self
            .state_manager
            .single_operation_transaction_abort_unlock(provider, context);
        Ok(())
    }
    fn error_if_state_provider_is_not_registered(
        &self,
        provider: StateProviderId,
        id: TransactionId,
    ) -> Result<()> {
        let _activity = self.cleanup_entry()?;
        self.state_manager
            .error_if_state_provider_is_not_registered(provider, id)
    }
    fn begin_transaction(
        &self,
        transaction: &dyn Transaction,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        provider: StateProviderId,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<()> {
        self.state_manager
            .begin_transaction(transaction, provider, metadata, undo, redo, context)
    }
    fn begin_transaction_async(
        &self,
        transaction: Arc<dyn Transaction>,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        provider: StateProviderId,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, SequenceNumber> {
        self.state_manager.begin_transaction_async(
            transaction,
            provider,
            metadata,
            undo,
            redo,
            context,
        )
    }
    fn add_operation(
        &self,
        transaction: &dyn Transaction,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        provider: StateProviderId,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<()> {
        self.state_manager
            .add_operation(transaction, provider, metadata, undo, redo, context)
    }
    fn add_atomic_operation(
        &self,
        _: Arc<dyn AtomicOperation>,
        _: Option<OperationData>,
        _: Option<OperationData>,
        _: Option<OperationData>,
        _: StateProviderId,
        _: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, SequenceNumber> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn add_atomic_redo_operation(
        &self,
        _: Arc<dyn AtomicRedoOperation>,
        _: Option<OperationData>,
        _: Option<OperationData>,
        _: StateProviderId,
        _: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, SequenceNumber> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn commit_transaction(
        &self,
        transaction: Arc<dyn Transaction>,
    ) -> ApiFuture<'_, SequenceNumber> {
        self.transactions.end(transaction, true)
    }
    fn abort_transaction(
        &self,
        transaction: Arc<dyn Transaction>,
    ) -> ApiFuture<'_, SequenceNumber> {
        self.transactions.end(transaction, false)
    }
}
