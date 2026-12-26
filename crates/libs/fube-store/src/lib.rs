// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Point operations and snapshot enumeration from Service Fabric `data/tstore/IStore.h`.
//! Register a [`StoreFactory`] with V2, add a provider with its configured
//! type name, then resolve the committed provider with [`Store::get`].
//! Transactions are V2-owned: commit or abort and explicitly dispose them.
//! With [`fube_txn::RuntimeStorage::Ktl`], replicas use [`checkpoint`] for
//! native files, Full copy and lazy recovery. Memory storage remains the default.

pub mod checkpoint;
mod codec;
mod consolidation;
mod copy;
mod notifications;
mod persistence;
mod provider;
mod transaction;
mod versions;

pub use codec::{BufferSerializer, Int32Serializer, StateSerializer};
pub use notifications::{DictionaryChangeEventMask, IDictionaryChangeHandler, RebuiltState};
pub use transaction::{
    KeyEnumerator, LockingHints, ReadIsolationLevel, StoreEnumerator, StoreTransaction,
};

use codec::Item;
use fube_txn::{
    Error, ErrorKind, FactoryArguments, IStateProvider2, IStateProvider2Factory,
    ITransactionalReplicator, ProviderWorker, ReplicaRole, Result,
    ServicePartitionAccessStatus as Access,
};
use std::{
    any::Any,
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex, OnceLock, Weak},
};
use tokio::sync::Notify;
use transaction::Session;
use versions::VersionIndex;

/// Factory for a single application-defined, versioned key/value schema.
pub struct StoreFactory<K, V> {
    type_name: String,
    keys: Arc<dyn StateSerializer<K>>,
    values: Arc<dyn StateSerializer<V>>,
}

impl<K, V> StoreFactory<K, V> {
    pub fn new(
        type_name: String,
        keys: Arc<dyn StateSerializer<K>>,
        values: Arc<dyn StateSerializer<V>>,
    ) -> Self {
        Self {
            type_name,
            keys,
            values,
        }
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> IStateProvider2Factory
    for StoreFactory<K, V>
{
    fn create(&self, args: &FactoryArguments) -> Result<Arc<dyn IStateProvider2>> {
        Ok(self.create_store(args)?)
    }
}

impl<K: Ord + Clone, V> StoreFactory<K, V> {
    /// Construct the typed provider so an enclosing factory can attach a
    /// replica-local change handler before V2 calls Open and RecoverCheckpoint.
    pub fn create_store(&self, args: &FactoryArguments) -> Result<Arc<Store<K, V>>> {
        if args.type_name != self.type_name || args.initialization_parameters.is_some() {
            return Err(Error::InvalidInput(
                "unexpected TStore schema or parameters",
            ));
        }
        Ok(Arc::new_cyclic(|weak| Store {
            this: weak.clone(),
            id: args.state_provider_id,
            name: args.name.clone(),
            worker: args.worker.clone(),
            keys: self.keys.clone(),
            values: self.values.clone(),
            owner: OnceLock::new(),
            runtime: OnceLock::new(),
            changed: Notify::new(),
            state: Mutex::new(State {
                phase: Phase::New,
                role: ReplicaRole::None,
                handler: None,
                mask: DictionaryChangeEventMask::ALL,
                sessions: BTreeMap::new(),
                maintenance_readers: 0,
                next_ticket: 0,
                versions: VersionIndex::new(BTreeMap::new()),
                sweep: None,
                volatile_consolidation: None,
                volatile_prepare_lsn: None,
                disk: None,
                checkpoint_lsn: None,
                performed_lsn: None,
                copy_snapshot: None,
            }),
        }))
    }
}

/// An ordered TStore state provider. `Ord` supplies key comparison.
pub struct Store<K, V> {
    this: Weak<Self>,
    id: i64,
    name: String,
    worker: ProviderWorker,
    keys: Arc<dyn StateSerializer<K>>,
    values: Arc<dyn StateSerializer<V>>,
    owner: OnceLock<Binding>,
    runtime: OnceLock<tokio::runtime::Handle>,
    changed: Notify,
    state: Mutex<State<K, V>>,
}

struct Binding {
    owner: Weak<dyn ITransactionalReplicator>,
    directory: Option<PathBuf>,
}

enum Phase<K> {
    New,
    Opening,
    Recovering,
    Closed,
    Ready,
    Receiving(copy::Receiver<K>),
    ReceivingFiles(Box<copy::CopyManager>),
    Decoding,
    CopyFailed,
}

struct State<K, V> {
    phase: Phase<K>,
    role: ReplicaRole,
    handler: Option<Arc<dyn IDictionaryChangeHandler<K, V>>>,
    mask: DictionaryChangeEventMask,
    sessions: BTreeMap<i64, Session<K, V>>,
    maintenance_readers: usize,
    next_ticket: u64,
    versions: VersionIndex<K>,
    sweep: Option<versions::SweepManager>,
    volatile_consolidation: Option<consolidation::Task>,
    volatile_prepare_lsn: Option<i64>,
    disk: Option<persistence::Disk<K>>,
    checkpoint_lsn: Option<i64>,
    performed_lsn: Option<i64>,
    copy_snapshot: Option<Arc<checkpoint::CopySnapshot>>,
}

impl<K, V> State<K, V> {
    fn ready(&self) -> bool {
        matches!(self.phase, Phase::Ready)
    }

    fn take_receiver(&mut self, next: Phase<K>) -> Result<copy::Receiver<K>> {
        match std::mem::replace(&mut self.phase, next) {
            Phase::Receiving(receiver) => Ok(receiver),
            other => {
                self.phase = other;
                Err(Error::InvalidInput("missing TStore BeginCopy"))
            }
        }
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> Store<K, V> {
    /// Resolve through the active registry, not a factory's uncommitted objects.
    pub fn get(owner: &dyn ITransactionalReplicator, name: &str) -> Result<Arc<Self>> {
        Self::from_provider(owner.get(name)?)
    }

    /// Check the exact provider returned by V2, including a pending GetOrAdd.
    pub fn from_provider(provider: Arc<dyn IStateProvider2>) -> Result<Arc<Self>> {
        let provider: Arc<dyn Any + Send + Sync> = provider;
        provider
            .downcast()
            .map_err(|_| Error::InvalidInput("TStore type mismatch"))
    }

    /// Best effort, not a transactional read.
    pub fn count(&self) -> usize {
        self.state.lock().unwrap().versions.count()
    }

    fn owner(&self) -> Result<Arc<dyn ITransactionalReplicator>> {
        self.owner
            .get()
            .and_then(|binding| binding.owner.upgrade())
            .ok_or(Error::Closed)
    }

    fn persisted(&self) -> bool {
        self.owner
            .get()
            .is_some_and(|binding| binding.directory.is_some())
    }

    fn check_writable(&self) -> Result<()> {
        if !self.state.lock().unwrap().ready() {
            return Err(Error::Closed);
        }
        // Store.h:5224-5245 leaves transient write revocations to replication.
        match self.owner()?.get_stateful_partition().get_write_status()? {
            Access::Invalid => Err(Error::InvalidInput("invalid partition write status")),
            Access::NotPrimary => Err(Error::new(ErrorKind::NotPrimary, "TStore not primary")),
            _ => Ok(()),
        }
    }
}
