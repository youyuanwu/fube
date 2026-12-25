// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Volatile Service Fabric V2 transactional replication.
//!
//! Construct a [`VolatileTransactionalReplicator`] in the service's Open
//! callback. Return its [composite replicator](VolatileTransactionalReplicator::into_service_replicator)
//! to the runtime and retain the owner for the lifetime of the replica.
//! Use [`ITransactionalReplicator`] for transactions and provider registration.
//!
//! The private kernel handles incremental transactions, versions, Apply/Unlock,
//! checkpoints and Full copy. Production and tests use the public V1 replicator
//! contracts for admission, replication and operation streams. The runtime
//! supplies partition access and controls lifecycle. Providers own isolation
//! and rollback; this crate does not implement Reliable Collections.
//!
//! Source authority is the native `data/txnreplicator` headers and implementations at
//! [SF commit 51a7703](https://github.com/microsoft/service-fabric/tree/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator).
//! Each trait and method documents its source interface/concrete-class projection
//! and pinned implementation or caller evidence. Contracts describe native
//! semantics; private deterministic tests execute supported source-derived paths.
//! Neither declarations nor those tests establish COM ABI, executed native
//! interoperability, deployment qualification or persisted-state support.
//!
//! Rust follows the existing fube SDK representation: object-safe Send futures,
//! Result for native status/exception results, UTF-8 URI/type names, UUIDs,
//! owned immutable segmented payloads and Arc/Weak references. A timeout of
//! `None` represents native infinite timeout; `Some(Duration::ZERO)` does not.
//! Overloads have explicit Rust names and no default implementations.
//! Async inputs own their transaction handles, paths and names so implementations
//! can retain accepted work independently of a caller's observation future.
//! Synchronous callbacks borrow views where native ownership need not transfer.
//!
//! Cancellation and dropped futures are observations, not proof of rollback or
//! disposal. Implementations must preserve native owned completion,
//! Apply/replication/Unlock ordering and synchronous Abort's owned async work.
//! The aggregate state and log manager interfaces are private contracts,
//! not SDK exports.

#![deny(missing_docs)]

mod internal;
mod kernel;
mod provider;
mod replicator;
mod runtime;
pub mod storage;
mod transaction;
mod types;

pub use fube_data::OperationData;
pub use fube_runtime::{
    ApiFuture, Cancellation, Epoch, Error, IStatefulServicePartition, ReplicaRole, Result,
};
pub use provider::{
    IOperationDataStream, IStateProvider2, IStateProvider2Factory, IStateProviderEnumerator,
};
pub use replicator::{
    EnumerationCompletionResult, IBackupCallbackHandler, IDataLossHandler,
    IStateManagerChangeHandler, IStateProviderMap, ITransactionChangeHandler, ITransactionManager,
    ITransactionVersionManager, ITransactionalReplicator, IVersionManager,
};
pub use runtime::{VolatileLogSettings, VolatileRuntimeSettings, VolatileTransactionalReplicator};
pub use transaction::{
    AtomicOperation, AtomicRedoOperation, ITransaction, LockContext, OperationContext, Transaction,
    TransactionBase,
};
pub use types::{
    ApplyContext, BackupInfo, BackupOption, BackupVersion, FactoryArguments, GetOrAddResult,
    RestorePolicy, SequenceNumber, StateProviderEntry, StateProviderId, StateProviderInfo,
    TransactionId, TransactionState, TryRemoveVersionResult,
};

/// Native TransactionBase::IsRetriableException for synchronous operation
/// admission. Never replay an operation whose acceptance is uncertain.
pub fn is_retriable_admission_error(error: &Error) -> bool {
    !error.is_uncertain() && kernel::status::retryable(error)
}

/// Rust integration helpers outside the native transaction interfaces.
pub mod extensions {
    use super::{
        kernel::runtime_owner::ProviderOwner, Error, ITransactionalReplicator, LockContext, Result,
        TransactionBase,
    };
    use std::{any::Any, sync::Arc};

    /// Attach a provider lock only to a transaction created by this replica.
    /// This checks shared identity without exposing the transaction manager.
    pub fn add_provider_lock_context(
        replicator: &dyn ITransactionalReplicator,
        transaction: &dyn TransactionBase,
        context: Arc<dyn LockContext>,
    ) -> Result<()> {
        let owner = (replicator as &dyn Any)
            .downcast_ref::<ProviderOwner>()
            .ok_or(Error::InvalidInput("unknown transactional replicator"))?;
        owner.validate_transaction(transaction)?;
        transaction.add_lock_context(context)
    }
}
