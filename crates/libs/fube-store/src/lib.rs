// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Point operations and snapshot enumeration from Service Fabric `data/tstore/IStore.h`.
//! Register a [`StoreFactory`] with V2, add a provider with its configured
//! type name, then resolve the committed provider with [`Store::get`].
//! Transactions are V2-owned: commit or abort and explicitly dispose them.
//! With [`fube_txn::RuntimeStorage::Ktl`], a local primary uses [`checkpoint`]
//! for native files and lazy recovery. Memory storage remains the default.

pub mod checkpoint;
mod codec;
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
use fube_runtime::extensions::ExecutionRuntime;
use fube_txn::{
    Error, FactoryArguments, IStateProvider2, IStateProvider2Factory, ITransactionalReplicator,
    ReplicaRole, Result,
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
    execution: ExecutionRuntime,
    keys: Arc<dyn StateSerializer<K>>,
    values: Arc<dyn StateSerializer<V>>,
}

impl<K, V> StoreFactory<K, V> {
    pub fn new(
        type_name: String,
        execution: ExecutionRuntime,
        keys: Arc<dyn StateSerializer<K>>,
        values: Arc<dyn StateSerializer<V>>,
    ) -> Self {
        Self {
            type_name,
            execution,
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
            execution: self.execution.clone(),
            keys: self.keys.clone(),
            values: self.values.clone(),
            owner: OnceLock::new(),
            changed: Notify::new(),
            state: Mutex::new(State {
                phase: Phase::New,
                role: ReplicaRole::None,
                handler: None,
                mask: DictionaryChangeEventMask::ALL,
                sessions: BTreeMap::new(),
                next_ticket: 0,
                versions: VersionIndex::new(BTreeMap::new()),
                prepared: None,
                completed: Arc::default(),
                disk: None,
                checkpoint_lsn: None,
            }),
        }))
    }
}

/// An ordered TStore state provider. `Ord` supplies key comparison.
pub struct Store<K, V> {
    this: Weak<Self>,
    id: i64,
    name: String,
    execution: ExecutionRuntime,
    keys: Arc<dyn StateSerializer<K>>,
    values: Arc<dyn StateSerializer<V>>,
    owner: OnceLock<Binding>,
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
    Decoding,
    CopyFailed,
}

struct State<K, V> {
    phase: Phase<K>,
    role: ReplicaRole,
    handler: Option<Arc<dyn IDictionaryChangeHandler<K, V>>>,
    mask: DictionaryChangeEventMask,
    sessions: BTreeMap<i64, Session<K, V>>,
    next_ticket: u64,
    versions: VersionIndex<K>,
    prepared: Option<(i64, Arc<[Item]>)>,
    completed: Arc<[Item]>,
    disk: Option<persistence::Disk<K>>,
    checkpoint_lsn: Option<i64>,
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
        let provider: Arc<dyn Any + Send + Sync> = owner.get(name)?;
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

    fn check_access(&self, write: bool) -> Result<ReplicaRole> {
        let owner = self.owner()?;
        let role = owner.get_role();
        if write
            && (role != ReplicaRole::Primary
                || owner.get_stateful_partition().get_write_status()?
                    == fube_runtime::ServicePartitionAccessStatus::NotPrimary)
        {
            return Err(Error::new(
                fube_runtime::ErrorKind::NotPrimary,
                "TStore not primary",
            ));
        }
        let current = Self::get(owner.as_ref(), &self.name)?;
        if !std::ptr::eq(self, current.as_ref()) {
            return Err(Error::Closed);
        }
        let state = self.state.lock().unwrap();
        if !state.ready()
            || role != state.role
            || !matches!(role, ReplicaRole::Primary | ReplicaRole::ActiveSecondary)
        {
            return Err(Error::Closed);
        }
        Ok(role)
    }
}
