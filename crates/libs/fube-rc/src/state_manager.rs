// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! ReliableStateManagerImpl.cs:123-136,169-327,416-449,517-580 and StateManagerTypeCache.cs.

use super::{
    concurrent_queue, queue, BackupInfo, BackupOption, IBackupCallbackHandler, OperationOptions,
    ReliableConcurrentQueue, ReliableDictionary, ReliableQueue, RestorePolicy, StateSerializer,
    StoreFactory,
};
use fube_store::Store;
use fube_txn::{
    is_name_not_found_error, ApiFuture, Error, ErrorKind, FactoryArguments,
    IStateManagerChangeHandler, IStateProvider2, IStateProvider2Factory, IStateProviderEnumerator,
    ITransaction, ITransactionChangeHandler, ITransactionalReplicator, Result, Transaction,
    TransactionBase, TransactionState,
};
use std::{any::TypeId, future::Future, path::PathBuf, sync::Arc};

struct Schema {
    collection: Option<TypeId>,
    type_name: String,
    factory: Arc<dyn IStateProvider2Factory>,
}

/// Configure before replica Open. Only the application-defined type name is
/// replicated and persisted; Rust type identities are local to this process.
#[derive(Default)]
pub struct ReliableStateFactory {
    schemas: Vec<Schema>,
}

impl ReliableStateFactory {
    /// Bind one versioned provider type name to one dictionary type and its serializers.
    pub fn register_dictionary<K: Ord + Clone + Send + Sync + 'static, V: 'static>(
        &mut self,
        type_name: &str,
        keys: Arc<dyn StateSerializer<K>>,
        values: Arc<dyn StateSerializer<V>>,
    ) -> Result<()> {
        self.register([Schema {
            collection: Some(TypeId::of::<ReliableDictionary<K, V>>()),
            type_name: type_name.into(),
            factory: Arc::new(StoreFactory::new(type_name.into(), keys, values)),
        }])
    }

    /// Register the queue root and both private TStore schemas as one unit.
    /// The names `<type_name>/dataStore` and `<type_name>/metadataStore` are reserved.
    pub fn register_queue<T: 'static>(
        &mut self,
        type_name: &str,
        values: Arc<dyn StateSerializer<T>>,
    ) -> Result<()> {
        let [data, metadata] = queue::child_names(type_name);
        let rows = Arc::new(queue::RowSerializer);
        self.register([
            Schema {
                collection: Some(TypeId::of::<ReliableQueue<T>>()),
                type_name: type_name.into(),
                factory: Arc::new(queue::QueueFactory::<T>::new()),
            },
            Schema {
                collection: None,
                factory: Arc::new(StoreFactory::new(data.clone(), rows.clone(), values)),
                type_name: data,
            },
            Schema {
                collection: None,
                factory: Arc::new(StoreFactory::new(metadata.clone(), rows.clone(), rows)),
                type_name: metadata,
            },
        ])
    }

    /// Register a standalone concurrent queue, distinct from the two-store FIFO.
    pub fn register_concurrent_queue<T: 'static>(
        &mut self,
        type_name: &str,
        values: Arc<dyn StateSerializer<T>>,
    ) -> Result<()> {
        self.register([Schema {
            collection: Some(TypeId::of::<ReliableConcurrentQueue<T>>()),
            type_name: type_name.into(),
            factory: Arc::new(concurrent_queue::Factory(values)),
        }])
    }

    fn register<const N: usize>(&mut self, schemas: [Schema; N]) -> Result<()> {
        for schema in &schemas {
            let name = &schema.type_name;
            if name.is_empty() || name.len() > 4096 || name.contains('\0') {
                return Err(Error::InvalidInput("invalid reliable state type name"));
            }
            if self.schemas.iter().any(|s| {
                s.type_name == *name
                    || (schema.collection.is_some() && s.collection == schema.collection)
            }) {
                return Err(Error::InvalidInput("duplicate reliable state schema"));
            }
        }
        self.schemas.extend(schemas);
        Ok(())
    }
}

impl IStateProvider2Factory for ReliableStateFactory {
    fn create(&self, args: &FactoryArguments) -> Result<Arc<dyn IStateProvider2>> {
        self.schemas
            .iter()
            .find(|s| s.type_name == args.type_name)
            .ok_or(Error::InvalidInput("unknown reliable state type name"))?
            .factory
            .create(args)
    }
}

/// Collection operations over the replica's existing V2 State Manager.
/// Names are URIs. Use [`Self::uri_for_name`] for SF's string-name overload.
#[derive(Clone)]
pub struct ReliableStateManager {
    owner: Arc<dyn ITransactionalReplicator>,
    factory: Arc<ReliableStateFactory>,
}

impl ReliableStateManager {
    /// Supply the same factory used to construct the transactional replicator.
    pub fn new(
        owner: Arc<dyn ITransactionalReplicator>,
        factory: Arc<ReliableStateFactory>,
    ) -> Self {
        Self { owner, factory }
    }

    /// Escape an arbitrary string as UTF-8 data, even if it resembles a URI.
    pub fn uri_for_name(name: &str) -> Result<String> {
        if name.starts_with("urn:") {
            return Err(Error::InvalidInput("reserved reliable state name prefix"));
        }
        const HEX: &[u8] = b"0123456789ABCDEF";
        let mut uri = String::from("urn:");
        for byte in name.bytes() {
            if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
                uri.push(char::from(byte));
            } else {
                uri.push('%');
                uri.push(char::from(HEX[usize::from(byte >> 4)]));
                uri.push(char::from(HEX[usize::from(byte & 15)]));
            }
        }
        Ok(uri)
    }

    pub fn create_transaction(&self) -> Result<Arc<Transaction>> {
        self.owner.create_transaction()
    }

    /// Back up all reliable state on a persisted primary (Full, no timeout).
    /// Upload the working directory before returning `true`; V2 reuses it.
    pub fn backup(&self, handler: Arc<dyn IBackupCallbackHandler>) -> ApiFuture<'_, BackupInfo> {
        self.owner.backup(handler)
    }

    /// Incremental backups require a completed parent. The timeout bounds V2
    /// waits, not the upload callback. Dropping the future does not cancel it.
    pub fn backup_with_options(
        &self,
        handler: Arc<dyn IBackupCallbackHandler>,
        option: BackupOption,
        options: OperationOptions,
    ) -> ApiFuture<'_, BackupInfo> {
        self.owner
            .backup_with_options(handler, option, options.timeout, options.cancellation)
    }

    /// Restore a newer backup during the persisted replica's data-loss callback
    /// (Safe, no timeout). Supply a private copy: restore consumes its registry.
    pub fn restore(&self, folder: PathBuf) -> ApiFuture<'_, ()> {
        self.owner.restore(folder)
    }

    /// Like [`Self::restore`], but Force permits an older backup. Reacquire
    /// dictionary handles after restore because V2 replaces the providers.
    pub fn restore_with_options(
        &self,
        folder: PathBuf,
        policy: RestorePolicy,
        options: OperationOptions,
    ) -> ApiFuture<'_, ()> {
        self.owner
            .restore_with_options(folder, policy, options.timeout, options.cancellation)
    }

    /// A snapshot of active roots only, not pending creates or child providers.
    pub fn create_enumerator(&self) -> Result<Arc<dyn IStateProviderEnumerator>> {
        self.owner.create_enumerator(true)
    }

    pub fn set_state_manager_change_handler(
        &self,
        handler: Option<Arc<dyn IStateManagerChangeHandler>>,
    ) -> Result<()> {
        match handler {
            Some(handler) => self.owner.register_state_manager_change_handler(handler),
            None => self.owner.unregister_state_manager_change_handler(),
        }
    }

    pub fn set_transaction_change_handler(
        &self,
        handler: Option<Arc<dyn ITransactionChangeHandler>>,
    ) -> Result<()> {
        match handler {
            Some(handler) => self.owner.register_transaction_change_handler(handler),
            None => self.owner.unregister_transaction_change_handler(),
        }
    }

    /// Only a missing name is `None`. A different collection type is an error.
    pub fn try_get_dictionary<K: Ord + Clone + Send + Sync + 'static, V: 'static>(
        &self,
        name: &str,
    ) -> Result<Option<ReliableDictionary<K, V>>> {
        match ReliableDictionary::get(self.owner.as_ref(), name) {
            Ok(dictionary) => Ok(Some(dictionary)),
            Err(error) if is_name_not_found_error(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Return the locked provider. A new dictionary opens at registration Apply;
    /// commit before using it. On failure abort the supplied transaction.
    pub async fn get_or_add_dictionary_in<K: Ord + Clone + Send + Sync + 'static, V: 'static>(
        &self,
        tx: Arc<Transaction>,
        name: impl Into<String>,
        options: OperationOptions,
    ) -> Result<ReliableDictionary<K, V>> {
        let provider = self
            .get_or_add_in::<ReliableDictionary<K, V>>(tx, name.into(), options)
            .await?;
        Ok(ReliableDictionary {
            store: Store::from_provider(provider)?,
        })
    }

    async fn get_or_add_in<C: 'static>(
        &self,
        tx: Arc<Transaction>,
        name: String,
        options: OperationOptions,
    ) -> Result<Arc<dyn IStateProvider2>> {
        check_operation(&tx, &options)?;
        let schema = self
            .factory
            .schemas
            .iter()
            .find(|s| s.collection == Some(TypeId::of::<C>()))
            .ok_or(Error::InvalidInput("unregistered reliable state type"))?;
        let result = self
            .owner
            .get_or_add(
                tx,
                name,
                schema.type_name.clone(),
                None,
                options.timeout,
                options.cancellation,
            )
            .await?;
        Ok(result.state_provider)
    }

    /// Get or create and commit in a private transaction, including on a hit.
    pub async fn get_or_add_dictionary<K: Ord + Clone + Send + Sync + 'static, V: 'static>(
        &self,
        name: impl Into<String>,
        options: OperationOptions,
    ) -> Result<ReliableDictionary<K, V>> {
        let name = name.into();
        self.auto_commit(move |manager, tx| async move {
            manager.get_or_add_dictionary_in(tx, name, options).await
        })
        .await
    }

    /// Resolve a committed queue. Only an absent name returns `None`.
    pub fn try_get_queue<T: 'static>(&self, name: &str) -> Result<Option<ReliableQueue<T>>> {
        match self.owner.get(name) {
            Ok(provider) => ReliableQueue::from_provider(provider).map(Some),
            Err(error) if is_name_not_found_error(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// A new queue and its stores become usable together at registration commit.
    /// Abort the supplied transaction on failure.
    pub async fn get_or_add_queue_in<T: 'static>(
        &self,
        tx: Arc<Transaction>,
        name: impl Into<String>,
        options: OperationOptions,
    ) -> Result<ReliableQueue<T>> {
        let provider = self
            .get_or_add_in::<ReliableQueue<T>>(tx, name.into(), options)
            .await?;
        ReliableQueue::from_provider(provider)
    }

    /// Get or create the queue in a private transaction.
    pub async fn get_or_add_queue<T: 'static>(
        &self,
        name: impl Into<String>,
        options: OperationOptions,
    ) -> Result<ReliableQueue<T>> {
        let name = name.into();
        self.auto_commit(move |manager, tx| async move {
            manager.get_or_add_queue_in(tx, name, options).await
        })
        .await
    }

    /// Only an absent name returns `None`; a strict FIFO is a different type.
    pub fn try_get_concurrent_queue<T: 'static>(
        &self,
        name: &str,
    ) -> Result<Option<ReliableConcurrentQueue<T>>> {
        match self.owner.get(name) {
            Ok(provider) => ReliableConcurrentQueue::from_provider(provider).map(Some),
            Err(error) if is_name_not_found_error(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Commit a new registration before using the returned handle.
    pub async fn get_or_add_concurrent_queue_in<T: 'static>(
        &self,
        tx: Arc<Transaction>,
        name: impl Into<String>,
        options: OperationOptions,
    ) -> Result<ReliableConcurrentQueue<T>> {
        let provider = self
            .get_or_add_in::<ReliableConcurrentQueue<T>>(tx, name.into(), options)
            .await?;
        ReliableConcurrentQueue::from_provider(provider)
    }

    /// Get or create a concurrent queue in a private transaction.
    pub async fn get_or_add_concurrent_queue<T: 'static>(
        &self,
        name: impl Into<String>,
        options: OperationOptions,
    ) -> Result<ReliableConcurrentQueue<T>> {
        let name = name.into();
        self.auto_commit(move |manager, tx| async move {
            manager
                .get_or_add_concurrent_queue_in(tx, name, options)
                .await
        })
        .await
    }

    /// Stage removal in the supplied transaction. A missing name is an error.
    pub async fn remove_in(
        &self,
        tx: Arc<Transaction>,
        name: impl Into<String>,
        options: OperationOptions,
    ) -> Result<()> {
        check_operation(&tx, &options)?;
        self.owner
            .remove(tx, name.into(), options.timeout, options.cancellation)
            .await
    }

    /// Remove and commit in a private transaction.
    pub async fn remove(&self, name: impl Into<String>, options: OperationOptions) -> Result<()> {
        let name = name.into();
        self.auto_commit(
            move |manager, tx| async move { manager.remove_in(tx, name, options).await },
        )
        .await
    }

    async fn auto_commit<T, F>(
        &self,
        operation: impl FnOnce(Self, Arc<Transaction>) -> F + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send,
    {
        // V2 owns accepted work. Dropping the observer must neither dispose
        // during admission nor strand a committed transaction's name locks.
        let manager = self.clone();
        let task = tokio::spawn(async move {
            let tx = manager.create_transaction()?;
            let result: Result<T> = async {
                let value = operation(manager.clone(), tx.clone()).await?;
                tx.commit().await?;
                Ok(value)
            }
            .await;
            let disposal = tx.dispose();
            let value = result?;
            disposal?;
            Ok(value)
        });
        match task.await {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(_) => Err(Error::Closed.uncertain()),
        }
    }
}

fn check_operation(tx: &Transaction, options: &OperationOptions) -> Result<()> {
    if tx.get_state() != TransactionState::Active {
        return Err(Error::new(ErrorKind::InvalidState, "inactive transaction"));
    }
    if options.cancellation.is_cancelled() {
        return Err(Error::new(ErrorKind::Canceled, "state operation canceled"));
    }
    Ok(())
}
