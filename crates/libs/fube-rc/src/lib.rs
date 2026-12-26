// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Service Fabric Reliable State Manager and transactional collections over V2.
//! Use a transaction from the same V2 replica, one operation at a time.
//! The caller owns commit, abort and disposal for caller-supplied transactions.
//!
//! SF references: Microsoft.ServiceFabric.Data.Impl/Collections/
//! DistributedDictionary.cs, IsolationHelper.cs and ../ReliableStateManagerImpl.cs.

mod concurrent_queue;
mod queue;
mod state_manager;

pub use concurrent_queue::ReliableConcurrentQueue;
pub use queue::{QueueEnumerator, ReliableQueue};
pub use state_manager::{ReliableStateFactory, ReliableStateManager};

pub use fube_store::{
    BufferSerializer, DictionaryChangeEventMask, IDictionaryChangeHandler, Int32Serializer,
    RebuiltState, StateSerializer, StoreFactory,
};
use fube_store::{
    KeyEnumerator, LockingHints, ReadIsolationLevel, Store, StoreEnumerator, StoreTransaction,
};
pub use fube_txn::{
    BackupInfo, BackupOption, BackupVersion, IBackupCallbackHandler, RestorePolicy,
};
use fube_txn::{
    Cancellation, Error, ErrorKind, ITransactionalReplicator, Result, Transaction, TransactionBase,
};
use std::{sync::Arc, time::Duration};

/// Point-read lock on a primary. Secondary-origin transactions always use snapshots.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LockMode {
    #[default]
    Default,
    Update,
}

/// Ordering guarantee for a dictionary snapshot. Unordered does not require
/// randomization: both modes currently use TStore's sorted merge.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EnumerationMode {
    #[default]
    Unordered,
    Ordered,
}

/// Per-call settings. The SF default timeout is four seconds; `None` is infinite.
#[derive(Clone)]
pub struct OperationOptions {
    pub timeout: Option<Duration>,
    pub cancellation: Cancellation,
}

impl Default for OperationOptions {
    fn default() -> Self {
        Self {
            timeout: Some(Duration::from_secs(4)),
            cancellation: Cancellation::default(),
        }
    }
}

/// A typed handle to one provider, not a second state provider.
pub struct ReliableDictionary<K, V> {
    store: Arc<Store<K, V>>,
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> ReliableDictionary<K, V> {
    /// Resolve the committed registration created using [`StoreFactory`].
    pub fn get(owner: &dyn ITransactionalReplicator, name: &str) -> Result<Self> {
        Ok(Self {
            store: Store::get(owner, name)?,
        })
    }

    /// Best-effort committed count. Use [`Self::get_count`] for a transactional count.
    pub fn count(&self) -> usize {
        self.store.count()
    }

    /// Remove all entries with one atomic redo-only write. The timeout bounds
    /// the exclusive store lock, not replication of the accepted operation.
    pub async fn clear(&self, options: OperationOptions) -> Result<()> {
        self.store
            .clear(options.timeout, options.cancellation)
            .await
    }

    /// Replace the replica-local Apply/Rebuild handler shared by all handles.
    pub fn set_dictionary_change_handler(
        &self,
        handler: Option<Arc<dyn IDictionaryChangeHandler<K, V>>>,
    ) {
        self.store.set_dictionary_change_handler(handler);
    }

    pub fn set_dictionary_change_handler_mask(&self, mask: DictionaryChangeEventMask) {
        self.store.set_dictionary_change_handler_mask(mask);
    }

    fn point_read(&self, tx: Arc<Transaction>, mode: LockMode) -> Result<StoreTransaction<K, V>> {
        let isolation = if tx.get_is_primary_transaction() {
            ReadIsolationLevel::ReadRepeatable
        } else {
            ReadIsolationLevel::Snapshot
        };
        let view = self.store.create_or_find_transaction(tx)?;
        view.set_read_isolation_level(isolation);
        view.set_locking_hints(match mode {
            LockMode::Default => LockingHints::None,
            LockMode::Update => LockingHints::UpdateLock,
        });
        Ok(view)
    }

    pub async fn contains_key(
        &self,
        tx: Arc<Transaction>,
        key: &K,
        mode: LockMode,
        options: OperationOptions,
    ) -> Result<bool> {
        self.point_read(tx, mode)?
            .contains_key(key, options.timeout, options.cancellation)
            .await
    }

    pub async fn try_get_value(
        &self,
        tx: Arc<Transaction>,
        key: &K,
        mode: LockMode,
        options: OperationOptions,
    ) -> Result<Option<V>> {
        let row = self
            .point_read(tx, mode)?
            .conditional_get(key, options.timeout, options.cancellation)
            .await?;
        Ok(row.map(|(_, value)| value))
    }

    /// A duplicate key is a write conflict. Use [`Self::try_add`] for conditional insertion.
    pub async fn add(
        &self,
        tx: Arc<Transaction>,
        key: K,
        value: V,
        options: OperationOptions,
    ) -> Result<()> {
        self.store
            .create_or_find_transaction(tx)?
            .add(key, value, options.timeout, options.cancellation)
            .await
    }

    pub async fn try_add(
        &self,
        tx: Arc<Transaction>,
        key: K,
        value: V,
        options: OperationOptions,
    ) -> Result<bool> {
        self.store
            .create_or_find_transaction(tx)?
            .try_add(key, value, options.timeout, options.cancellation)
            .await
    }

    /// A hit retains an update lock. A miss calls `factory` once under the exclusive lock.
    pub async fn get_or_add(
        &self,
        tx: Arc<Transaction>,
        key: K,
        factory: impl FnOnce(&K) -> Result<V>,
        options: OperationOptions,
    ) -> Result<V> {
        self.point_read(tx, LockMode::Default)?
            .get_or_add(key, factory, options.timeout, options.cancellation)
            .await
    }

    /// Run only the selected factory. It must not reenter the transaction.
    pub async fn add_or_update(
        &self,
        tx: Arc<Transaction>,
        key: K,
        add: impl FnOnce(&K) -> Result<V>,
        update: impl FnOnce(&K, V) -> Result<V>,
        options: OperationOptions,
    ) -> Result<V> {
        self.store
            .create_or_find_transaction(tx)?
            .add_or_update(
                key,
                |key, current| match current {
                    Some(old) => update(key, old),
                    None => add(key),
                },
                options.timeout,
                options.cancellation,
            )
            .await
    }

    /// Insert or replace, producing the corresponding Add or Update notification.
    pub async fn set(
        &self,
        tx: Arc<Transaction>,
        key: K,
        value: V,
        options: OperationOptions,
    ) -> Result<()> {
        self.store
            .create_or_find_transaction(tx)?
            .add_or_update(key, |_, _| Ok(value), options.timeout, options.cancellation)
            .await?;
        Ok(())
    }

    pub async fn try_update(
        &self,
        tx: Arc<Transaction>,
        key: K,
        value: V,
        comparison: &V,
        options: OperationOptions,
    ) -> Result<bool>
    where
        V: PartialEq,
    {
        self.store
            .create_or_find_transaction(tx)?
            .try_update(
                key,
                value,
                comparison,
                options.timeout,
                options.cancellation,
            )
            .await
    }

    pub async fn try_remove(
        &self,
        tx: Arc<Transaction>,
        key: K,
        options: OperationOptions,
    ) -> Result<Option<V>> {
        self.store
            .create_or_find_transaction(tx)?
            .try_remove(key, options.timeout, options.cancellation)
            .await
    }

    fn snapshot(&self, tx: Arc<Transaction>) -> Result<StoreTransaction<K, V>> {
        let view = self.store.create_or_find_transaction(tx)?;
        view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
        Ok(view)
    }

    /// Count visible keys including pending writes, without reading serialized values.
    pub async fn get_count(&self, tx: Arc<Transaction>, cancel: Cancellation) -> Result<usize> {
        let mut keys = self.create_key_enumerator(tx).await?;
        let mut count = 0;
        while keys.move_next(cancel.clone()).await? {
            count += 1;
        }
        Ok(count)
    }

    /// Enumerate visible keys without fetching the corresponding values.
    pub async fn create_key_enumerator(
        &self,
        tx: Arc<Transaction>,
    ) -> Result<DictionaryKeyEnumerator<K, V>> {
        self.create_key_enumerator_with_mode(tx, EnumerationMode::Unordered)
            .await
    }

    /// Both modes use the same comparer as the persisted key index.
    pub async fn create_key_enumerator_with_mode(
        &self,
        tx: Arc<Transaction>,
        _mode: EnumerationMode,
    ) -> Result<DictionaryKeyEnumerator<K, V>> {
        let keys = self.snapshot(tx)?.create_key_enumerator(None, None).await?;
        Ok(DictionaryKeyEnumerator(keys))
    }

    /// Open an ordered cursor at the transaction's snapshot visibility.
    pub async fn create_enumerator(
        &self,
        tx: Arc<Transaction>,
    ) -> Result<DictionaryEnumerator<K, V>> {
        self.create_enumerator_with_mode(tx, EnumerationMode::Ordered)
            .await
    }

    pub async fn create_enumerator_with_mode(
        &self,
        tx: Arc<Transaction>,
        mode: EnumerationMode,
    ) -> Result<DictionaryEnumerator<K, V>> {
        self.create_filtered_enumerator::<fn(&K) -> bool>(tx, |_| true, mode)
            .await
    }

    /// Test each visible key lazily, before reading its value. The predicate
    /// must not reenter or change the enumerating transaction.
    pub async fn create_filtered_enumerator<F: FnMut(&K) -> bool>(
        &self,
        tx: Arc<Transaction>,
        filter: F,
        _mode: EnumerationMode,
    ) -> Result<DictionaryEnumerator<K, V, F>> {
        let rows = self.snapshot(tx)?.create_enumerator(None, None).await?;
        Ok(DictionaryEnumerator(rows, filter))
    }
}

/// A snapshot cursor that never materializes values.
pub struct DictionaryKeyEnumerator<K, V>(KeyEnumerator<K, V>);

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> DictionaryKeyEnumerator<K, V> {
    pub async fn move_next(&mut self, cancel: Cancellation) -> Result<bool> {
        if cancel.is_cancelled() {
            return Err(Error::new(
                ErrorKind::Canceled,
                "dictionary enumeration canceled",
            ));
        }
        self.0.move_next()
    }

    pub fn current(&self) -> Result<&K> {
        self.0.current()
    }
}

/// Lazy snapshot rows. Disposing the transaction invalidates the cursor.
pub struct DictionaryEnumerator<K, V, F = fn(&K) -> bool>(StoreEnumerator<K, V>, F);

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static, F: FnMut(&K) -> bool>
    DictionaryEnumerator<K, V, F>
{
    pub async fn move_next(&mut self, cancel: Cancellation) -> Result<bool> {
        self.0.move_next_filtered(cancel, &mut self.1).await
    }

    pub fn current(&self) -> Result<(&K, &V)> {
        let (key, (_, value)) = self.0.current()?;
        Ok((key, value))
    }
}
