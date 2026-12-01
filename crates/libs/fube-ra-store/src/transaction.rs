//! Transactional typed-record contract and local memory/SQLite providers.
//!
//! This extends neither [`crate::KeyValueStore`] nor its existing implementations:
//! [`Store`] is a separate owner with a distinct on-disk format.
//! Local and future replicated providers must preserve the same logical contract;
//! replication, role admission and recovery remain provider/owner responsibilities.
//!
//! The local providers use per-record snapshot isolation: reads are stable and
//! disjoint writers may commit, but any intervening committed write to a written
//! key conflicts, including insert/delete ABA. Predicate reads do not provide
//! serializability. Deleted-key revisions remain until older transactions retire.
//!
//! [`crate::Settings`] bounds retained snapshots/staged bytes and transaction/
//! commit count together. `operation_timeout` bounds an uncommitted transaction's
//! lifetime and, separately, queue-inclusive commit supervision. Timeout of an
//! admitted commit fences the store without cancelling its worker. Enumeration
//! copies are bounded by `max_snapshot_bytes`; caller-retained outputs/expired
//! handles are outside admission accounting. Committed roots have their separate
//! `max_stored_bytes`/`max_records` limits, including retained deletion history.
//! A snapshot must fit remaining `max_queued_bytes` to admit its transaction.
//! Local revisions stop at `i64::MAX` with Capacity, never wrap or get reused.
//!
//! Local staging/reads are bounded in-memory operations; the dedicated worker
//! owns all SQLite IO and atomic commits independently of the caller's runtime.
//! Close retires uncommitted transactions and drains admitted commits/cleanup.
//! `Stats` counts active transactions plus commits; `CloseReport` counts admitted
//! commits (including read-only), not individual staging/read calls.
//!
//! ```
//! use fube_ra_store::{transaction::Store, Record, RecordId, Settings};
//! async fn example() -> fube_ra_store::Result<()> {
//!     let store = Store::memory(Settings::default()).await?;
//!     let mut transaction = store.create_transaction().await?;
//!     transaction.insert(Record {
//!         key: RecordId::new("service", "fabric:/example"),
//!         value: b"opaque record".to_vec(),
//!     }).await?;
//!     let commit = transaction.commit()?;
//!     commit.wait().await?;
//!     assert!(store.close().await?.is_clean());
//!     Ok(())
//! }
//! ```
//!
//! Native reference: Service Fabric revision `3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d`,
//! [`IStoreBase`][transactions] and [`IReplicatedStore`][records]. This is a Rust
//! interface, not native database-format or ABI compatibility.
//!
//! [transactions]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Store/IStoreBase.h#L40-L124
//! [records]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Store/IReplicatedStore.h#L100-L146

use crate::{CloseReport, Error, Record, RecordId, Result, Stats, StoreFuture};
use std::{num::NonZeroU64, time::Duration};

mod local;
mod sqlite;
pub use local::Store;

#[cfg(test)]
mod tests;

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
    /// Compare the original committed row in this transaction's snapshot,
    /// including when this transaction has already staged an update to it.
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
