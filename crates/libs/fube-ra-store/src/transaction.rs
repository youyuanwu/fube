//! Declaration-only transactional typed-record contract for FM storage providers.
//!
//! This extends neither [`crate::KeyValueStore`] nor its existing implementations:
//! [`crate::Store`], memory and SQLite do not implement this interface yet.
//! Local and future replicated providers must preserve the same logical contract;
//! replication, role admission and recovery remain provider/owner responsibilities.
//!
//! Native reference: Service Fabric revision `3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d`,
//! [`IStoreBase`][transactions] and [`IReplicatedStore`][records]. This is a Rust
//! interface, not native database-format or ABI compatibility.
//!
//! [transactions]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Store/IStoreBase.h#L40-L124
//! [records]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Store/IReplicatedStore.h#L100-L146

use crate::{CloseReport, Error, Record, RecordId, Result, Stats, StoreFuture};
use std::{num::NonZeroU64, time::Duration};

/// Store-generated committed revision, independent of FM generations and epochs.
///
/// Revisions increase across writing commits and reopen of the same store. They
/// are meaningful only within that store, never as cross-store authority.
pub type SequenceNumber = NonZeroU64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VersionedRecord {
    pub record: Record,
    /// None only for this transaction's staged insert/update, before commit.
    pub sequence: Option<SequenceNumber>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VersionCheck {
    /// Ignore the row revision, not the transaction's isolation/conflict checks.
    /// Mutating a staged value must retain all checks on its original write.
    Any,
    Exact(SequenceNumber),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitInfo {
    /// Some for writing commits; all inserted/updated rows receive this revision.
    /// Read-only commits need not allocate a revision.
    pub sequence: Option<SequenceNumber>,
}

#[derive(Clone, Debug)]
pub enum CommitStatus {
    Pending,
    /// The commit may still succeed; this is not rollback or retry permission.
    Unknown(Error),
    Complete(Result<CommitInfo>),
}

/// Observation of one admitted commit, whose execution outlives this handle.
///
/// Dropping a wait/handle cannot cancel accepted work or release its ownership.
/// Definite failure publishes none of the writes; Unknown must retain ownership
/// and fence conflicting work until resolved or the store is safely retired.
pub trait CommitOperation: Send + Sync + 'static {
    fn status(&self) -> CommitStatus;
    fn wait(&self) -> StoreFuture<'_, CommitInfo>;
    fn resolve(&self, budget: Duration) -> StoreFuture<'_, CommitInfo>;
}

/// One store-bound transaction with a consistent snapshot and read-your-writes.
///
/// Writes remain private until atomic commit. Missing reads/updates/deletes
/// return NotFound; duplicate inserts or mismatched revisions return Conflict.
/// Revisions and isolation conflicts must be checked before publishing a commit,
/// even if staging succeeded. A mutation error permits rollback only.
///
/// Accepted backend work must remain owned if its observer is cancelled.
/// Dropping an uncommitted transaction initiates rollback, never implicit commit;
/// the provider retains resources until outstanding work/rollback are drained.
pub trait Transaction: Send + 'static {
    fn read_exact(&mut self, key: RecordId) -> StoreFuture<'_, VersionedRecord>;

    /// Exact record type, sorted by key, starting inclusively at key_start.
    /// An empty start selects the first key. Return a complete bounded snapshot
    /// or an explicit capacity error, never a successful truncated result.
    fn enumerate(
        &mut self,
        record_type: String,
        key_start: String,
    ) -> StoreFuture<'_, Vec<VersionedRecord>>;

    fn insert(&mut self, record: Record) -> StoreFuture<'_, ()>;
    fn update(&mut self, record: Record, check: VersionCheck) -> StoreFuture<'_, ()>;
    fn delete(&mut self, key: RecordId, check: VersionCheck) -> StoreFuture<'_, ()>;

    /// Synchronously admit the commit once and transfer execution to the provider.
    /// Err means no commit was admitted and rollback remains provider-owned.
    /// Ok returns observation, not proof of durable completion.
    fn commit(self: Box<Self>) -> Result<Box<dyn CommitOperation>>;

    /// Consume the transaction and observe actual rollback/drain. Dropping this
    /// future must not abandon the provider's rollback ownership.
    fn rollback(self: Box<Self>) -> StoreFuture<'static, ()>;
}

/// Object-safe storage boundary shared by local and future replicated providers.
///
/// Providers enforce finite transaction/count/byte/time budgets and reject work
/// when closed, fenced or unauthorized. Neither a transaction nor a successful
/// read grants write authority. Keep FM and RA stores separately owned/bound.
pub trait TransactionalStore: Send + Sync + 'static {
    fn create_transaction(&self) -> StoreFuture<'_, Box<dyn Transaction>>;
    fn stats(&self) -> Stats;

    /// Fence admission, roll back uncommitted transactions and drain admitted
    /// commits/backend work before releasing ownership. Inspect is_clean on the
    /// report; a close timeout or Unknown is not proof of cleanup.
    fn close(&self) -> StoreFuture<'_, CloseReport>;
}
