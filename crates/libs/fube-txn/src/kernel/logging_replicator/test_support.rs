// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Controlled log traces can run without a hosted TransactionalReplicator.
//! Production transactions always use the public replicator as their manager.

use super::*;
use crate::kernel::identity::IdentityKind;
use crate::{
    internal::ITransactionStateManager, kernel::operation_processor::CommitCallback,
    AtomicOperation, AtomicRedoOperation, ITransactionManager, TransactionId,
};

impl LoggingReplicator {
    /// Established tail/version 1, without physical bootstrap or primary election.
    pub(in crate::kernel) fn established(
        state_manager: Arc<StateManager>,
        lower: Arc<ControlledLower>,
        role: ProcessingRole,
        covered_prefix: SequenceNumber,
        retry: Arc<RetryRuntime>,
    ) -> Arc<Self> {
        Self::with_tail(state_manager, lower, role, covered_prefix, retry, 1, None)
    }

    pub(in crate::kernel) fn close_activity_gate(&self) {
        self.fence_terminal();
        self.cleanup.state.lock().unwrap().0 = false;
    }

    pub(in crate::kernel) fn new_transaction(&self) -> Result<Arc<Transaction>> {
        self.create_handle(IdentityKind::Ordinary)
    }

    fn create_handle(&self, kind: IdentityKind) -> Result<Arc<Transaction>> {
        let manager: Weak<dyn ITransactionManager> = match &self.replicator {
            Some(replicator) => replicator.clone(),
            None => self.self_weak.clone(),
        };
        self.transactions.create(manager, kind)
    }

    pub(in crate::kernel) fn inject_unregister_error(&self, error: Error) {
        *self
            .unregister_error
            .lock()
            .expect("unregister seam poisoned") = Some(error);
    }

    pub(in crate::kernel) fn script_throttle(
        &self,
        outcomes: impl IntoIterator<Item = Result<()>>,
    ) {
        self.transactions.script_throttle(outcomes);
    }

    pub(super) fn admit_controlled(
        &self,
        mut record: Record,
        transaction: Option<Arc<Transaction>>,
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

    pub(in crate::kernel) fn observe_admission(
        admitted: Result<Arc<Activity>>,
    ) -> ApiFuture<'static, SequenceNumber> {
        match admitted {
            Err(error) => Box::pin(async move { Err(error) }),
            Ok(activity) => Box::pin(async move { activity.result.wait().await.as_ref().clone() }),
        }
    }

    pub(in crate::kernel) fn barrier(&self, advertised: SequenceNumber) -> Result<Arc<Activity>> {
        self.admit(Record::barrier(advertised), None, None)
    }

    pub(in crate::kernel) fn replication(&self, lsn: SequenceNumber, result: Result<()>) {
        self.complete_replication(&self.activity(lsn), result);
    }

    pub(in crate::kernel) fn update_epoch(
        &self,
        epoch: Epoch,
        previous_lsn: SequenceNumber,
        replica_id: i64,
        ticks: i64,
    ) -> Result<Option<Arc<Activity>>> {
        self.gate()?;
        self.update_epoch_provider(epoch, previous_lsn, replica_id, ticks)
    }

    pub(in crate::kernel) fn records(&self) -> Vec<Arc<Activity>> {
        self.log.ordered(|inner| inner.records())
    }

    pub(in crate::kernel) fn activity(&self, lsn: SequenceNumber) -> Arc<Activity> {
        self.records()
            .into_iter()
            .find(|record| record.node.lsn() == lsn)
            .expect("admitted LSN exists")
    }

    pub(in crate::kernel) fn queued_lsns(&self) -> Vec<SequenceNumber> {
        self.log.queued_lsns()
    }

    pub(in crate::kernel) fn notifications(&self) -> Vec<(TransactionId, SequenceNumber)> {
        self.operations.notifications()
    }

    pub(in crate::kernel) fn set_commit_callback(&self, callback: Option<CommitCallback>) {
        self.operations.set_commit_callback(callback);
    }

    /// Recovery-role probes surface the original latched callback/log status;
    /// they do not simulate persisted Open or ReportFault-driven recovery.
    pub(in crate::kernel) fn recovery_result(&self) -> Result<()> {
        if self.role() != ProcessingRole::Recovery {
            return Err(Status::NotImplemented.error());
        }
        self.faults
            .service_error()
            .or_else(|| self.faults.log_error())
            .map_or(Ok(()), Err)
    }
}

impl ITransactionManager for LoggingReplicator {
    fn get_role(&self) -> ReplicaRole {
        self.replica_role()
    }
    fn create_transaction(&self) -> Result<Arc<Transaction>> {
        self.new_transaction()
    }
    fn create_atomic_operation(&self) -> Result<Arc<AtomicOperation>> {
        Ok(Arc::new(AtomicOperation(
            self.create_handle(IdentityKind::Atomic)?,
        )))
    }
    fn create_atomic_redo_operation(&self) -> Result<Arc<AtomicRedoOperation>> {
        Ok(Arc::new(AtomicRedoOperation(
            self.create_handle(IdentityKind::Atomic)?,
        )))
    }
    fn single_operation_transaction_abort_unlock(
        &self,
        provider: StateProviderId,
        context: &dyn OperationContext,
    ) -> Result<()> {
        let _activity = self.cleanup_entry()?;
        // TransactionalReplicator.cpp:626-635 masks inner cleanup failure.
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
        transaction: &Transaction,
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
        transaction: Arc<Transaction>,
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
        transaction: &Transaction,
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
        transaction: Arc<AtomicOperation>,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        provider: StateProviderId,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, SequenceNumber> {
        self.state_manager.add_atomic_operation(
            transaction,
            provider,
            metadata,
            undo,
            redo,
            context,
        )
    }
    fn add_atomic_redo_operation(
        &self,
        transaction: Arc<AtomicRedoOperation>,
        metadata: Option<OperationData>,
        redo: Option<OperationData>,
        provider: StateProviderId,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, SequenceNumber> {
        self.state_manager
            .add_atomic_redo_operation(transaction, provider, metadata, redo, context)
    }
    fn commit_transaction(&self, transaction: Arc<Transaction>) -> ApiFuture<'_, SequenceNumber> {
        self.transactions.end(transaction, true)
    }
    fn abort_transaction(&self, transaction: Arc<Transaction>) -> ApiFuture<'_, SequenceNumber> {
        self.transactions.end(transaction, false)
    }
}
