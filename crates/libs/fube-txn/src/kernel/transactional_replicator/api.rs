//! TransactionalReplicator.cpp:552-893. Service API and provider callbacks.
use super::TransactionalReplicator;
use crate::internal::ITransactionStateManager;
use crate::kernel::{identity::IdentityKind, status::Status};
use crate::*;
use fube_runtime::ServicePartitionAccessStatus as Access;
use std::{
    path::PathBuf,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

impl TransactionalReplicator {
    fn create_handle(&self, kind: IdentityKind) -> Result<Arc<Transaction>> {
        if self.logging.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        self.logging.transactions.create(self.weak.clone(), kind)
    }

    pub(super) fn open_for_callbacks(&self) {
        self.logging.open_cleanup_gate();
        self.read_after
            .store(self.logging.tail(), Ordering::Release);
        self.opened.store(true, Ordering::Release);
    }

    fn api(&self) -> Result<()> {
        if self.opened.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Status::ObjectClosed.error())
        }
    }
}
impl ITransactionVersionManager for TransactionalReplicator {
    fn register(&self) -> ApiFuture<'_, i64> {
        self.logging.register()
    }
    fn unregister(&self, version: i64) -> Result<()> {
        self.api()?;
        self.logging.unregister(version)
    }
}
impl IVersionManager for TransactionalReplicator {
    fn try_remove_checkpoint(&self, old: i64, next: i64) -> ApiFuture<'_, ()> {
        if let Err(error) = self.api() {
            return Box::pin(async move { Err(error) });
        }
        self.logging.try_remove_checkpoint(old, next)
    }
    fn try_remove_version(
        &self,
        id: i64,
        commit: i64,
        next: i64,
    ) -> Result<TryRemoveVersionResult> {
        self.api()?;
        self.logging.try_remove_version(id, commit, next)
    }
}
impl ITransactionManager for TransactionalReplicator {
    fn get_role(&self) -> ReplicaRole {
        self.logging.replica_role()
    }
    fn create_transaction(&self) -> Result<Arc<Transaction>> {
        self.create_handle(IdentityKind::Ordinary)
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
        id: i64,
        context: &dyn OperationContext,
    ) -> Result<()> {
        let _activity = self.logging.cleanup_entry()?;
        // StateManager reports the provider fault; the public wrapper masks it.
        let _ = self
            .state_manager
            .single_operation_transaction_abort_unlock(id, context);
        Ok(())
    }
    fn error_if_state_provider_is_not_registered(&self, id: i64, transaction: i64) -> Result<()> {
        self.api()?;
        // A suspended PrepareForRemove may resume after lower Close has started.
        if self.is_closing()
            || self.logging.faults.is_closing()
            || self.get_role() == ReplicaRole::None
        {
            return Err(Status::ObjectClosed.error());
        }
        let _activity = self.logging.cleanup_entry()?;
        self.state_manager
            .error_if_state_provider_is_not_registered(id, transaction)
    }
    fn begin_transaction(
        &self,
        transaction: &Transaction,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        id: i64,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<()> {
        self.state_manager
            .begin_transaction(transaction, id, metadata, undo, redo, context)
    }
    fn begin_transaction_async(
        &self,
        transaction: Arc<Transaction>,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        id: i64,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, i64> {
        self.state_manager
            .begin_transaction_async(transaction, id, metadata, undo, redo, context)
    }
    fn add_operation(
        &self,
        transaction: &Transaction,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        id: i64,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<()> {
        self.state_manager
            .add_operation(transaction, id, metadata, undo, redo, context)
    }
    fn add_atomic_operation(
        &self,
        transaction: Arc<AtomicOperation>,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        id: i64,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, i64> {
        self.state_manager
            .add_atomic_operation(transaction, id, metadata, undo, redo, context)
    }
    fn add_atomic_redo_operation(
        &self,
        transaction: Arc<AtomicRedoOperation>,
        metadata: Option<OperationData>,
        redo: Option<OperationData>,
        id: i64,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, i64> {
        self.state_manager
            .add_atomic_redo_operation(transaction, id, metadata, redo, context)
    }
    fn commit_transaction(&self, transaction: Arc<Transaction>) -> ApiFuture<'_, i64> {
        self.logging.transactions.end(transaction, true)
    }
    fn abort_transaction(&self, transaction: Arc<Transaction>) -> ApiFuture<'_, i64> {
        self.logging.transactions.end(transaction, false)
    }
}
impl IStateProviderMap for TransactionalReplicator {
    fn get(&self, name: &str) -> Result<Arc<dyn IStateProvider2>> {
        self.api()?;
        self.state_manager.get(name)
    }
    fn add(
        &self,
        transaction: Arc<Transaction>,
        name: String,
        type_name: String,
        initialization: Option<OperationData>,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, ()> {
        if let Err(error) = self.api() {
            return Box::pin(async move { Err(error) });
        }
        self.state_manager.add(
            transaction,
            name,
            type_name,
            initialization,
            timeout,
            cancellation,
        )
    }
    fn remove(
        &self,
        transaction: Arc<Transaction>,
        name: String,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, ()> {
        if let Err(error) = self.api() {
            return Box::pin(async move { Err(error) });
        }
        self.state_manager
            .remove(transaction, name, timeout, cancellation)
    }
    fn create_enumerator(&self, parents_only: bool) -> Result<Arc<dyn IStateProviderEnumerator>> {
        self.api()?;
        self.state_manager.create_enumerator(parents_only)
    }
    fn get_or_add(
        &self,
        transaction: Arc<Transaction>,
        name: String,
        type_name: String,
        initialization: Option<OperationData>,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, GetOrAddResult> {
        if let Err(error) = self.api() {
            return Box::pin(async move { Err(error) });
        }
        self.state_manager.get_or_add(
            transaction,
            name,
            type_name,
            initialization,
            timeout,
            cancellation,
        )
    }
}
impl ITransactionalReplicator for TransactionalReplicator {
    fn get_is_readable(&self) -> bool {
        if !self.ready.load(Ordering::Acquire)
            || self.logging.gate().is_err()
            || self.logging.faults.is_closing()
        {
            return false;
        }
        // LoggingReplicatorImpl.cpp:422–432: primary native access; otherwise
        // last applied boundary versus recovery/copied consistency frontier.
        if self.get_role() == ReplicaRole::Primary {
            self.partition
                .get_read_status()
                .is_ok_and(|status| status == Access::Granted)
        } else {
            self.logging.version() >= self.read_after.load(Ordering::Acquire)
        }
    }
    fn get_stateful_partition(&self) -> Arc<dyn IStatefulPartition> {
        self.partition.clone()
    }
    fn get_has_persisted_state(&self) -> bool {
        matches!(self.storage, RuntimeStorage::Ktl(_))
    }
    fn get_last_stable_sequence_number(&self) -> Result<i64> {
        self.api()?;
        Ok(self.logging.stable())
    }
    fn get_last_committed_sequence_number(&self) -> Result<i64> {
        self.api()?;
        Ok(self.logging.tail())
    }
    fn get_current_epoch(&self) -> Result<Epoch> {
        self.api()?;
        Ok(self.logging.epoch())
    }
    fn register_transaction_change_handler(
        &self,
        handler: Arc<dyn ITransactionChangeHandler>,
    ) -> Result<()> {
        self.logging.operations.set_change_handler(Some(handler));
        Ok(())
    }
    fn unregister_transaction_change_handler(&self) -> Result<()> {
        self.logging.operations.set_change_handler(None);
        Ok(())
    }
    fn register_state_manager_change_handler(
        &self,
        handler: Arc<dyn IStateManagerChangeHandler>,
    ) -> Result<()> {
        self.state_manager.set_change_handler(Some(handler));
        Ok(())
    }
    fn unregister_state_manager_change_handler(&self) -> Result<()> {
        self.state_manager.set_change_handler(None);
        Ok(())
    }
    fn backup(&self, handler: Arc<dyn IBackupCallbackHandler>) -> ApiFuture<'_, BackupInfo> {
        self.backup_with_options(handler, BackupOption::Full, None, Cancellation::default())
    }
    fn backup_with_options(
        &self,
        handler: Arc<dyn IBackupCallbackHandler>,
        option: BackupOption,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> ApiFuture<'_, BackupInfo> {
        let replica = self.shared();
        crate::kernel::transaction::own(Box::pin(async move {
            replica.api()?;
            if !replica.get_has_persisted_state() {
                return Err(Status::NotImplemented.error());
            }
            if option == BackupOption::Invalid {
                return Err(Status::InvalidParameter.error());
            }
            replica
                .capture_backup(handler, option, timeout, cancel)
                .await
        }))
    }
    fn restore(&self, folder: PathBuf) -> ApiFuture<'_, ()> {
        self.restore_with_options(folder, RestorePolicy::Safe, None, Cancellation::default())
    }
    fn restore_with_options(
        &self,
        folder: PathBuf,
        policy: RestorePolicy,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> ApiFuture<'_, ()> {
        if !self.get_has_persisted_state() {
            return Box::pin(async { Err(Status::NotImplemented.error()) });
        }
        self.shared().start_restore(folder, policy, timeout, cancel)
    }
}
