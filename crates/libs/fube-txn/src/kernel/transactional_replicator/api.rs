//! TransactionalReplicator.cpp:552-893. Service API and provider callbacks.
use super::TransactionalReplicator;
use crate::kernel::{registry::Registry, status::Status};
use crate::*;
use fube_runtime::ServicePartitionAccessStatus as Access;
use std::{
    path::PathBuf,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

impl TransactionalReplicator {
    pub(super) fn open_for_callbacks(&self) {
        self.logging.open_cleanup_gate();
        self.read_after
            .store(self.logging.tail(), Ordering::Release);
        self.opened.store(true, Ordering::Release);
    }

    fn readable(&self) -> Result<()> {
        self.logging.gate()?;
        if self.logging.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        let status = self.partition.get_read_status()?;
        if status == Access::Granted
            || (self.logging.get_role() == ReplicaRole::ActiveSecondary && self.get_is_readable())
        {
            Ok(())
        } else {
            Err(Status::NotReadable.error())
        }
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
macro_rules! forward {
    ($name:ident ($($arg:ident : $ty:ty),* $(,)?) -> $ret:ty) => {
        fn $name(&self, $($arg: $ty),*) -> $ret { self.logging.$name($($arg),*) }
    };
}
impl ITransactionManager for TransactionalReplicator {
    forward!(get_role() -> ReplicaRole);
    fn create_transaction(&self) -> Result<Arc<dyn Transaction>> {
        if self.logging.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        self.logging.create_transaction()
    }
    forward!(create_atomic_operation() -> Result<Arc<dyn AtomicOperation>>);
    forward!(create_atomic_redo_operation() -> Result<Arc<dyn AtomicRedoOperation>>);
    forward!(
        single_operation_transaction_abort_unlock(
            id: i64,
            context: &dyn OperationContext,
        ) -> Result<()>
    );
    fn error_if_state_provider_is_not_registered(&self, id: i64, transaction: i64) -> Result<()> {
        self.api()?;
        // A suspended PrepareForRemove may resume after lower Close has started.
        if self.is_closing()
            || self.logging.faults.is_closing()
            || self.get_role() == ReplicaRole::None
        {
            return Err(Status::ObjectClosed.error());
        }
        self.logging
            .error_if_state_provider_is_not_registered(id, transaction)
    }
    forward!(
        begin_transaction(
            transaction: &dyn Transaction,
            metadata: Option<OperationData>,
            undo: Option<OperationData>,
            redo: Option<OperationData>,
            id: i64,
            context: Option<Arc<dyn OperationContext>>,
        ) -> Result<()>
    );
    forward!(
        begin_transaction_async(
            transaction: Arc<dyn Transaction>,
            metadata: Option<OperationData>,
            undo: Option<OperationData>,
            redo: Option<OperationData>,
            id: i64,
            context: Option<Arc<dyn OperationContext>>,
        ) -> ApiFuture<'_, i64>
    );
    forward!(
        add_operation(
            transaction: &dyn Transaction,
            metadata: Option<OperationData>,
            undo: Option<OperationData>,
            redo: Option<OperationData>,
            id: i64,
            context: Option<Arc<dyn OperationContext>>,
        ) -> Result<()>
    );
    forward!(
        add_atomic_operation(
            transaction: Arc<dyn AtomicOperation>,
            metadata: Option<OperationData>,
            undo: Option<OperationData>,
            redo: Option<OperationData>,
            id: i64,
            context: Option<Arc<dyn OperationContext>>,
        ) -> ApiFuture<'_, i64>
    );
    forward!(
        add_atomic_redo_operation(
            transaction: Arc<dyn AtomicRedoOperation>,
            metadata: Option<OperationData>,
            redo: Option<OperationData>,
            id: i64,
            context: Option<Arc<dyn OperationContext>>,
        ) -> ApiFuture<'_, i64>
    );
    forward!(commit_transaction(transaction: Arc<dyn Transaction>) -> ApiFuture<'_, i64>);
    forward!(abort_transaction(transaction: Arc<dyn Transaction>) -> ApiFuture<'_, i64>);
}
impl IStateProviderMap for TransactionalReplicator {
    fn get(&self, name: &str) -> Result<Arc<dyn IStateProvider2>> {
        let _activity = self.logging.cleanup_entry()?;
        self.api()?;
        Registry::validate_name(name)?;
        self.readable()?;
        self.state_manager.registry.lookup(name)
    }
    fn add(
        &self,
        transaction: Arc<dyn Transaction>,
        name: String,
        type_name: String,
        initialization: Option<OperationData>,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, ()> {
        if let Err(error) = self.api() {
            return Box::pin(async move { Err(error) });
        }
        self.state_manager.registry.add(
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
        transaction: Arc<dyn Transaction>,
        name: String,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, ()> {
        if let Err(error) = self.api() {
            return Box::pin(async move { Err(error) });
        }
        self.state_manager
            .registry
            .remove(transaction, name, timeout, cancellation)
    }
    fn create_enumerator(&self, parents_only: bool) -> Result<Arc<dyn IStateProviderEnumerator>> {
        let _activity = self.logging.cleanup_entry()?;
        self.api()?;
        self.readable()?;
        self.state_manager
            .registry
            .enumerator(&self.logging.directory, parents_only)
    }
    fn get_or_add(
        &self,
        transaction: Arc<dyn Transaction>,
        name: String,
        type_name: String,
        initialization: Option<OperationData>,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, GetOrAddResult> {
        if let Err(error) = self.api() {
            return Box::pin(async move { Err(error) });
        }
        self.state_manager.registry.get_or_add(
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
        if self.logging.get_role() == ReplicaRole::Primary {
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
        self.state_manager
            .registry
            .set_change_handler(Some(handler));
        Ok(())
    }
    fn unregister_state_manager_change_handler(&self) -> Result<()> {
        self.state_manager.registry.set_change_handler(None);
        Ok(())
    }
    fn backup(&self, _: Arc<dyn IBackupCallbackHandler>) -> ApiFuture<'_, BackupInfo> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn backup_with_options(
        &self,
        _: Arc<dyn IBackupCallbackHandler>,
        _: BackupOption,
        _: Option<Duration>,
        _: Cancellation,
    ) -> ApiFuture<'_, BackupInfo> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn restore(&self, _: PathBuf) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn restore_with_options(
        &self,
        _: PathBuf,
        _: RestorePolicy,
        _: Option<Duration>,
        _: Cancellation,
    ) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
}
