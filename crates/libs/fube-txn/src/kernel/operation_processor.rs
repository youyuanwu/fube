// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF loggingreplicator/OperationProcessor.cpp:156-1027. The dispatcher owns
//! ordering. The processor owns provider callbacks, their errors and the
//! distinction between a visible barrier and a stable one.

use super::{
    logging_replicator::{Activity, ProcessingRole},
    map::{RecordNode, TransactionMap},
    record::RecordKind,
    state_manager::StateManager,
    status::Status,
    transaction::KernelTransaction,
    version::VersionManager,
};
use crate::{
    internal::IStateProviderManager, storage::RecoveryOperation, ApplyContext, Error,
    ITransactionChangeHandler, ITransactionalReplicator, OperationContext, OperationData, Result,
    SequenceNumber, TransactionBase,
};
use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc, Mutex, OnceLock, Weak,
};
use tokio::sync::Notify;

type ProcessorFaultHook = Arc<dyn Fn(Error) + Send + Sync>;

#[derive(Default)]
pub(crate) struct FaultState {
    hook: Mutex<Option<ProcessorFaultHook>>,
    provider_hook: Mutex<Option<ProcessorFaultHook>>,
    service: OnceLock<Error>,
    log: OnceLock<Error>,
    closing: OnceLock<Error>,
    stability_changed: Notify,
    #[cfg(test)]
    reported: Mutex<Vec<Error>>,
    #[cfg(test)]
    observed: Mutex<Vec<Error>>,
}

impl FaultState {
    pub(crate) fn set_provider_hook(&self, hook: ProcessorFaultHook) {
        *self.provider_hook.lock().unwrap() = Some(hook);
    }

    pub(crate) fn set_hook(&self, hook: ProcessorFaultHook) {
        *self.hook.lock().unwrap() = Some(hook);
    }

    pub(crate) fn service_error(&self) -> Option<Error> {
        self.service.get().cloned()
    }

    pub(crate) fn log_error(&self) -> Option<Error> {
        self.log.get().cloned()
    }

    #[cfg(test)]
    pub(crate) fn reported(&self) -> Vec<Error> {
        self.reported.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn observed(&self) -> Vec<Error> {
        self.observed.lock().unwrap().clone()
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.closing.get().is_some()
    }

    fn report_processor_fault(&self, error: Error) {
        if self.closing.set(error.clone()).is_err() {
            return;
        }
        self.stability_changed.notify_waiters();
        #[cfg(test)]
        self.reported.lock().unwrap().push(error.clone());
        let hook = self.hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(error);
        }
    }

    pub(crate) fn process_service_error(&self, role: ProcessingRole, error: Error) -> Error {
        #[cfg(test)]
        self.observed.lock().unwrap().push(error.clone());
        if role != ProcessingRole::Recovery {
            self.report_processor_fault(error.clone());
        }
        self.service.get_or_init(|| error).clone()
    }

    pub(super) fn process_log_error(&self, role: ProcessingRole, error: Error) {
        #[cfg(test)]
        self.observed.lock().unwrap().push(error.clone());
        // Unlike ProcessServiceError, ProcessLogError latches before reporting.
        self.log.get_or_init(|| error.clone());
        if role != ProcessingRole::Recovery && !Status::ObjectClosed.matches(&error) {
            self.report_processor_fault(error);
        }
    }

    pub(crate) fn report_provider_fault(&self, error: Error) {
        #[cfg(test)]
        self.reported.lock().unwrap().push(error.clone());
        // Direct StateManager reports do not close processor admission.
        let hook = self.provider_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(error);
        }
    }

    pub(crate) fn report_checkpoint_fault(&self, error: Error) {
        #[cfg(test)]
        self.observed.lock().unwrap().push(error.clone());
        self.report_processor_fault(error);
    }

    pub(crate) fn replication_error(&self, error: &Error) {
        #[cfg(test)]
        self.observed.lock().unwrap().push(error.clone());
        if !Self::expected_replication_error(error) {
            self.report_processor_fault(error.clone());
        }
    }

    pub(super) fn expected_replication_error(error: &Error) -> bool {
        // ReplicatedLogManager.cpp:471-509. Not the transaction retry set.
        [
            Status::NotPrimary,
            Status::ReconfigurationPending,
            Status::QueueFull,
            Status::NoWriteQuorum,
            Status::ObjectClosed,
            Status::OperationTooLarge,
            Status::Cancelled,
        ]
        .iter()
        .any(|status| status.matches(error))
    }
}

#[cfg(test)]
pub(super) type CommitCallback = Arc<dyn Fn(Arc<dyn crate::TransactionBase>) + Send + Sync>;

pub(super) struct OperationProcessor {
    replicator: Option<Weak<dyn ITransactionalReplicator>>,
    change_handler: Mutex<Option<Arc<dyn ITransactionChangeHandler>>>,
    state_manager: Arc<StateManager>,
    map: Arc<TransactionMap>,
    role: Mutex<ProcessingRole>,
    last_barrier: Arc<AtomicI64>,
    pub(super) versions: VersionManager,
    stable: AtomicI64,
    #[cfg(test)]
    notifications: Mutex<Vec<(crate::TransactionId, SequenceNumber)>>,
    #[cfg(test)]
    commit_callback: Mutex<Option<CommitCallback>>,
}

// Recovery and rollback stream one operation at a time. Keep transaction
// locks, not the decoded payloads, through the commit's last Unlock.
struct StreamedContexts<'a> {
    state_manager: &'a StateManager,
    role: ProcessingRole,
    pending: Vec<Applied>,
}

struct Applied {
    transaction: Arc<KernelTransaction>,
    context: Option<Arc<dyn OperationContext>>,
}

impl StreamedContexts<'_> {
    fn unlock(&mut self) -> Result<()> {
        let contexts = self
            .pending
            .iter_mut()
            .filter_map(|item| item.context.take());
        let result = OperationProcessor::unlock_operations(self.state_manager, contexts, true);
        self.pending.clear();
        result.map_err(|error| {
            self.state_manager
                .faults
                .process_service_error(self.role, error)
        })
    }
}

impl Drop for StreamedContexts<'_> {
    fn drop(&mut self) {
        // Failed Apply, failed reads and abandoned batches still owe Unlock.
        let _ = self.unlock();
    }
}

impl OperationProcessor {
    pub(super) fn new(
        state_manager: Arc<StateManager>,
        map: Arc<TransactionMap>,
        role: ProcessingRole,
        tail: SequenceNumber,
        replicator: Option<Weak<dyn ITransactionalReplicator>>,
    ) -> Self {
        let last_barrier = Arc::new(AtomicI64::new(tail));
        let sample = last_barrier.clone();
        Self {
            replicator,
            change_handler: Mutex::default(),
            state_manager,
            map,
            role: Mutex::new(role),
            last_barrier,
            versions: VersionManager::new(Arc::new(move || Ok(sample.load(Ordering::Acquire)))),
            stable: AtomicI64::new(0),
            #[cfg(test)]
            notifications: Mutex::default(),
            #[cfg(test)]
            commit_callback: Mutex::default(),
        }
    }

    pub(super) fn set_change_handler(&self, handler: Option<Arc<dyn ITransactionChangeHandler>>) {
        let _previous = std::mem::replace(&mut *self.change_handler.lock().unwrap(), handler);
    }

    fn notify_commit(
        &self,
        decision: impl FnOnce() -> Result<Arc<dyn TransactionBase>>,
    ) -> Result<()> {
        let handler = self.change_handler.lock().unwrap().clone();
        if let Some(handler) = handler {
            let source = self
                .replicator
                .as_ref()
                .and_then(Weak::upgrade)
                .ok_or_else(|| Status::ObjectClosed.error())?;
            handler.on_transaction_committed(
                source.as_ref(),
                KernelTransaction::for_notification(decision()?.as_ref())?,
            )?;
        }
        Ok(())
    }

    pub(super) fn notify_covered_commit(
        state_manager: &StateManager,
        id: crate::TransactionId,
    ) -> Result<()> {
        if let Some(manager) = state_manager.bound_manager() {
            manager
                .operations
                .notify_commit(|| Ok(KernelTransaction::replay_object(id)))
                .map_err(|error| {
                    state_manager
                        .faults
                        .process_service_error(ProcessingRole::Recovery, error)
                })?;
        }
        Ok(())
    }

    pub(super) fn role(&self) -> ProcessingRole {
        *self.role.lock().unwrap()
    }

    pub(super) fn set_role(&self, role: ProcessingRole) {
        *self.role.lock().unwrap() = role;
    }

    pub(super) fn reset_progress(&self, starting: i64, stable: i64) {
        self.last_barrier.store(starting, Ordering::Release);
        self.stable.store(stable, Ordering::Release);
    }

    pub(super) fn version(&self) -> SequenceNumber {
        self.last_barrier.load(Ordering::Acquire)
    }

    pub(super) fn stable(&self) -> SequenceNumber {
        self.stable.load(Ordering::Acquire)
    }

    pub(super) async fn stable_permission(&self, lsn: i64) -> Result<()> {
        let faults = &self.state_manager.faults;
        loop {
            let changed = faults.stability_changed.notified();
            if self.stable() >= lsn {
                return Ok(());
            }
            if let Some(error) = faults.closing.get() {
                return Err(error.clone());
            }
            changed.await;
        }
    }

    pub(super) fn advance_stable(&self, stable: i64) -> i64 {
        let previous = self.stable.fetch_max(stable, Ordering::AcqRel);
        self.map.remove_stable(stable);
        self.state_manager.faults.stability_changed.notify_waiters();
        previous
    }

    pub(super) async fn process_immediately(&self, activity: &Activity, flush: Result<()>) {
        let failed_flush = flush.is_err();
        if !failed_flush {
            self.last_barrier
                .store(activity.node.lsn(), Ordering::Release);
        }
        let result = flush.and_then(|_| {
            self.state_manager
                .faults
                .service_error()
                .map_or(Ok(()), Err)
        });
        let prepared = activity.checkpoint_prepared.lock().unwrap().clone();
        if let Some(prepared) = prepared {
            activity.checkpoint_entered.complete(result);
            if !failed_flush {
                let _ = prepared.wait().await;
            }
            return;
        }
        activity.apply.complete(result.clone());
        if !activity.primary {
            if result.is_ok() {
                if let RecordKind::Barrier { last_stable_lsn } = activity.node.record().kind {
                    self.advance_stable(last_stable_lsn);
                }
            }
            activity
                .result
                .complete(result.map(|_| activity.node.lsn()));
        }
        if !activity.primary
            || failed_flush
            || matches!(activity.node.record().kind, RecordKind::UpdateEpoch { .. })
        {
            activity.processing.complete(Ok(()));
        }
    }

    pub(super) async fn process_logged_record(&self, activity: &Activity) {
        let role = self.role();
        let faults = &self.state_manager.faults;
        let result = match faults.service_error() {
            Some(error) => Err(error),
            None => self
                .apply(&activity.node, role)
                .await
                .map_err(|error| faults.process_service_error(role, error)),
        };
        activity.apply.complete(result.clone());
        if !activity.primary {
            self.unlock(&activity.node);
            activity.processing.complete(Ok(()));
            activity
                .result
                .complete(result.map(|_| activity.node.lsn()));
        }
    }

    pub(super) async fn process_streamed_batch(
        state_manager: &StateManager,
        context: ApplyContext,
        batch: impl Iterator<Item = Result<RecoveryOperation>>,
    ) -> Result<()> {
        let role = match context {
            ApplyContext::RecoveryRedo => ProcessingRole::Recovery,
            ApplyContext::SecondaryFalseProgress => ProcessingRole::Secondary,
            _ => return Err(Status::InvalidOperation.error()),
        };
        let mut contexts = StreamedContexts {
            state_manager,
            role,
            pending: Vec::new(),
        };
        let mut single = false;
        for item in batch {
            let item = item?;
            single = item.lsn == item.commit_lsn;
            let transaction = KernelTransaction::replay_object(item.transaction_id);
            let returned = Self::apply_operation(
                state_manager,
                context,
                item.commit_lsn,
                item.lsn,
                transaction.clone(),
                item.operation.metadata,
                if context == ApplyContext::SecondaryFalseProgress {
                    item.operation.undo
                } else {
                    item.operation.redo
                },
            )
            .await
            .map_err(|error| state_manager.faults.process_service_error(role, error))?;
            contexts.pending.push(Applied {
                transaction,
                context: returned,
            });
        }
        let last = contexts.pending.last().map(|item| item.transaction.clone());
        contexts.unlock()?;
        if context == ApplyContext::RecoveryRedo {
            if let (Some(last), Some(manager)) = (last, state_manager.bound_manager()) {
                // A multi-operation End has its own transaction, distinct
                // from each decoded constituent passed to Apply.
                manager
                    .operations
                    .notify_commit(|| {
                        if single {
                            return Ok(last);
                        }
                        let end = KernelTransaction::replay_object(last.get_transaction_id());
                        end.set_commit_sequence_number(last.get_commit_sequence_number())?;
                        Ok(end)
                    })
                    .map_err(|error| state_manager.faults.process_service_error(role, error))?;
            }
        }
        Ok(())
    }

    async fn apply(&self, node: &Arc<RecordNode>, role: ProcessingRole) -> Result<()> {
        if !node.record().is_commit() || node.lsn() <= self.map.covered_prefix() {
            return Ok(());
        }
        let context = match role {
            ProcessingRole::Primary => ApplyContext::PrimaryRedo,
            ProcessingRole::Secondary => ApplyContext::SecondaryRedo,
            ProcessingRole::Recovery => ApplyContext::RecoveryRedo,
            ProcessingRole::Inactive => return Err(Status::InvalidOperation.error()),
        };
        let single = matches!(node.record().kind, RecordKind::Begin { single: true, .. });
        if role == ProcessingRole::Primary || !single {
            node.transaction()
                .expect("operation has transaction")
                .set_commit_sequence_number(node.lsn())?;
        }
        for constituent in node.constituents()? {
            let transaction = constituent
                .transaction()
                .expect("constituent has transaction");
            let (metadata, redo) = match &constituent.record().kind {
                RecordKind::Begin { metadata, redo, .. }
                | RecordKind::Operation { metadata, redo, .. } => (metadata.clone(), redo.clone()),
                _ => unreachable!("constituents exclude end"),
            };
            let returned = Self::apply_operation(
                &self.state_manager,
                context,
                node.lsn(),
                constituent.lsn(),
                transaction,
                metadata,
                redo,
            )
            .await?;
            constituent.replace_context(returned);
        }
        Ok(())
    }

    async fn apply_operation(
        state_manager: &StateManager,
        context: ApplyContext,
        commit_lsn: SequenceNumber,
        operation_lsn: SequenceNumber,
        transaction: Arc<dyn TransactionBase>,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> Result<Option<Arc<dyn OperationContext>>> {
        // A primary shares its decision transaction; decoded operations each
        // carry their own transaction and must receive the decision LSN.
        if context != ApplyContext::PrimaryRedo {
            transaction.set_commit_sequence_number(commit_lsn)?;
        } else if transaction.get_commit_sequence_number() != commit_lsn {
            return Err(Error::InvalidInput(
                "primary transaction owner/commit LSN mismatch",
            ));
        }
        state_manager
            .apply(operation_lsn, transaction, context, metadata, data)
            .await
    }

    pub(super) fn unlock(&self, node: &Arc<RecordNode>) {
        if let Err(error) = self.unlock_contexts(node) {
            self.state_manager
                .faults
                .process_service_error(self.role(), error);
        }
    }

    fn unlock_contexts(&self, node: &Arc<RecordNode>) -> Result<()> {
        if !matches!(
            node.record().kind,
            RecordKind::Begin { single: true, .. } | RecordKind::End { .. }
        ) {
            return Ok(());
        }
        if node.lsn() > self.map.covered_prefix() {
            let chain = node.constituents()?;
            Self::unlock_operations(
                &self.state_manager,
                chain.iter().filter_map(|record| record.take_context()),
                false,
            )?;
        }
        if node.record().is_commit() {
            self.notify_commit(|| {
                node.transaction()
                    .ok_or_else(|| Status::InvalidOperation.error())
            })?;
            #[cfg(test)]
            {
                self.notifications.lock().unwrap().push((
                    node.transaction_id().expect("transaction notification"),
                    node.lsn(),
                ));
                let callback = self.commit_callback.lock().unwrap().clone();
                if let Some(callback) = callback {
                    callback(node.transaction().expect("notification owns transaction"));
                }
            }
        }
        Ok(())
    }

    fn unlock_operations(
        state_manager: &StateManager,
        contexts: impl Iterator<Item = Arc<dyn OperationContext>>,
        drain_on_error: bool,
    ) -> Result<()> {
        let mut result = Ok(());
        for context in contexts {
            result = result.and(state_manager.unlock(context.as_ref()));
            // Live records retain untouched slots. A streamed batch
            // has no other owner to release later contexts on failure.
            if result.is_err() && !drain_on_error {
                break;
            }
        }
        result
    }

    #[cfg(test)]
    pub(super) fn notifications(&self) -> Vec<(crate::TransactionId, SequenceNumber)> {
        self.notifications.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(super) fn set_commit_callback(&self, callback: Option<CommitCallback>) {
        *self.commit_callback.lock().unwrap() = callback;
    }
}
