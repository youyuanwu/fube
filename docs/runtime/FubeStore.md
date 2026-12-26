# TStore

[fube-store](../../crates/libs/fube-store) ports point operations and snapshot
enumeration from Service Fabric's native `data/tstore`. It is a V2 state provider,
not a Reliable Dictionary facade or a separate replication engine.
V2 defaults to volatile storage. [KTL-backed replicas](FubeTxn.md#durable-secondary-build)
use [provider checkpoints](#persisted-provider-callbacks) and committed log replay.
The [standalone checkpoint API](#standalone-checkpoint-files) also works
independently of replica lifecycle.
The reference checkout is `887a7e5bd2de155adab9d4a74c68faa9e691ee0f`,
TStore tree `62adf2537bd9e918a30fec344b4154b6ab4e88e1`.

## Service use

Pass `StoreFactory::new(type_name, keys, values)` to `TransactionalReplicator::create`.
V2 supplies the worker when it constructs the provider. TStore has no direct
runtime dependency or execution-lane selection. The same type name must
select the same serializers and key ordering
on every replica. Keys use Rust `Ord` instead of a separate comparer. The
included serializers support signed 32-bit integers and non-null KBuffers.

Use the returned `Arc<TransactionalReplicator>` as `root`. Register the store
with `root.add` and commit the registration before lookup.
`Store::get` resolves the active provider through the [V2 registry](FubeTxn.md),
then downcasts the returned provider. It does not cache an object merely
because the factory created it. For a registered `i32` to `Vec<u8>` store:

```rust
use fube_txn::{Cancellation, ITransaction, ITransactionManager, TransactionBase};

let store = Store::<i32, Vec<u8>>::get(root.as_ref(), "fabric:/store")?;
let tx = root.create_transaction()?;
let result = async {
    let view = store.create_or_find_transaction(tx.clone())?;
    view.add(7, vec![1, 2], None, Cancellation::default()).await?;
    tx.commit().await
}.await;
let disposal = tx.dispose();
result?;
disposal?;
```

Use a transaction created by the same replica. As in SF, the caller is
responsible for this pairing. Use the transaction serially and explicitly
dispose it, including on failure. Dropping a pending call does not prove
rollback. `None` is an infinite timeout; zero allows an immediate lock attempt.
Use finite timeouts for competing upgrades or transactions taking keys in
different orders. There is no deadlock detector.

## Reliable State Manager

For typed dictionary and queue registration, use the
[Reliable State Manager](../../crates/libs/fube-rc/src/state_manager.rs) instead
of calling `root.add` directly. Configure `ReliableStateFactory` **before Open**
on every replica. Pass the same `Arc` to V2 and the manager:

```rust
use fube_rc::{BufferSerializer, Int32Serializer, ReliableStateFactory, ReliableStateManager};
use std::sync::Arc;

let mut schemas = ReliableStateFactory::default();
schemas.register_dictionary("IntBuffer.v1", Arc::new(Int32Serializer), Arc::new(BufferSerializer))?;
schemas.register_dictionary("IntInt.v1", Arc::new(Int32Serializer), Arc::new(Int32Serializer))?;
let schemas = Arc::new(schemas);
let root = TransactionalReplicator::create(
    partition, integration, endpoint, settings, schemas.clone(), data_loss, txn_settings,
)?;
let manager = ReliableStateManager::new(root.clone(), schemas);
let dictionary = manager.get_or_add_dictionary::<i32, Vec<u8>>(
    "fabric:/store", Default::default(),
).await?;
```

The schema table maps each Rust dictionary type to one versioned provider
type name and fallback serializer pair. Only the name travels in V2 metadata; the
same mapping must be available for replay, copy and recovery. Duplicate
types or names and unknown incoming schemas are errors. This replaces
managed `StateManagerTypeCache.cs` reflection, not V2's live provider map.

`schemas.try_add_state_serializer(Some("fabric:/store"), codec)` registers
an exact provider URI and Rust type. Use `None` for a type-wide default.
As in `Replicator/SerializationManager/SerializationManager.cs:20-48`, the
factory checks the exact pair first, then the type-wide registration.
There is no prefix matching. Duplicate registrations return `false` and
leave the first codec in place. Instead of managed built-ins or DataContract
serialization, the Rust factory falls back to the schema's explicit codec.
For a strict queue the item provider is `<queue>/dataStore`; a concurrent
queue uses its root URI. Queue row IDs retain their private encoding.

Keys follow the Rust type's `Ord`, analogous to `DefaultComparer<TKey>` in
`DistributedDictionary.cs`. Use a key newtype or `std::cmp::Reverse<K>`
with a matching serializer for a different order. This is index order, not
lexicographic order of serialized bytes. Configure the same ordering and
codecs before Open on every replica, including after a restart.

The operations follow `Microsoft.ServiceFabric.Data.Impl/ReliableStateManagerImpl.cs:123-136,169-327,416-449`:

- Pass a URI directly. For SF's distinct string-name overload, use
  `ReliableStateManager::uri_for_name("a/b")` to obtain `urn:a%2Fb`.
  The string overload reserves the `urn:` prefix.
- `try_get_dictionary` returns `None` only for a missing name. A type mismatch,
  invalid name or unreadable replica is an error. `create_enumerator` snapshots
  active roots. Both use V2 visibility: pending additions are hidden and a
  pending removal stays visible until Apply.
- `get_or_add_dictionary_in` and `remove_in` take a caller-owned transaction
  from `create_transaction`. A newly created handle refers to the actual
  pending provider; commit the registration before accessing its data. Abort
  on failure and always dispose, even on a hit: V2 holds name locks until
  disposal. `remove_in` reports an error for a missing name.
- `get_or_add_dictionary` and `remove` own their transaction through commit
  and disposal, even if the caller drops the future after submission. The
  four-second default timeout applies to the registry operation, not commit.
  Cancellation is checked before submission and passed to V2; it does not
  interrupt an in-progress name-lock wait or imply rollback.
- The manager's change-handler setters use the existing V2 state-manager and
  transaction handler slots. They do not create a second notification stream.

### Reliable state backup and restore

Like OpenSF `ReliableStateManagerImpl.cs:517-580`, the manager forwards
these calls to V2. They cover **all** reliable state on a persisted primary,
not a single dictionary. The manager returns V2's `BackupInfo` on success.

```rust
let full = manager.backup(upload.clone()).await?;
// Commit changes, then save the next link in the same chain.
let next = manager.backup_with_options(
    upload, BackupOption::Incremental, OperationOptions::default(),
).await?;
```

`backup` selects [Full](FubeTxn.md#full-replica-backup) without a timeout.
The `IBackupCallbackHandler` must save each directory under a distinct name
outside the replica before returning `Ok(true)`. The directory is reused.
Only a completed backup can be the parent of an
[incremental](FubeTxn.md#incremental-replica-backup). Dropping the returned
future does not cancel the upload or release the backup slot.

During `IDataLossHandler::data_loss`, pass a private copy of the downloaded
chain to `manager.restore(folder).await?` and return `Ok(true)` on success.
The default is Safe with no timeout. Use
`manager.restore_with_options(folder, RestorePolicy::Force, options)` to
allow an older backup. Force does not bypass chain validation or the
[data-loss requirement](FubeTxn.md#in-place-replica-restore). Both explicit
methods use `OperationOptions` (four seconds by default) for selected V2
waits, not as an end-to-end deadline.

Restore consumes the full registry file. Register the same schemas before
Open and look up dictionaries again after promotion: old handles still
refer to the replaced providers. The [public replica tests](../../crates/libs/fube-rc/tests/dictionary/backup.rs)
restore integer and buffer dictionaries, build a persisted secondary and
verify a subsequent transaction across both dictionaries on that secondary.

## Reliable Queue

`ReliableQueue<T>` implements a transactional FIFO, not Reliable Concurrent
Queue. Register the item serializer with `schemas.register_queue("Jobs.v1",
Arc::new(Int32Serializer))?` before Open on every replica. Use the queue
with the same transactions as dictionaries:

```rust
let jobs = manager.get_or_add_queue::<i32>("fabric:/jobs", Default::default()).await?;
let tx = manager.create_transaction()?;
let result = async {
    jobs.enqueue(tx.clone(), 42, Default::default()).await?;
    jobs.enqueue(tx.clone(), 11, Default::default()).await?;
    tx.commit().await
}.await;
let disposal = tx.dispose();
result?;
disposal?;
```

`get_or_add_queue_in` stages registration in a caller-owned transaction.
Commit before using a new handle. `try_get_queue` returns `None` only for
an absent name. The [root provider](../../crates/libs/fube-rc/src/queue/provider.rs)
binds two private TStores by URI, following OpenSF `DistributedQueue.cs:982-1030,1231-1365`.
The schema reserves the suffixes `/dataStore` and `/metadataStore` on its
type name. Only the root appears in manager enumeration. Remove the root:
V2 rejects direct child removal under the name lock so a live queue cannot
lose one store. Reacquire handles after replacement.

The [queue operations](../../crates/libs/fube-rc/src/queue.rs) follow
`DistributedQueue.cs:322-345,393-555,587-739,828-911`. Both stores use
signed, little-endian Int64 row IDs (`LongByteConverter.cs`). The tail
points at the last appended row; the head points at the next row to remove.
Enqueue and dequeue take update locks on different metadata keys. After
the data write, the pointer update ignores cancellation. On a definite
pointer failure the queue attempts to undo the data write in the transaction.
An uncertain write, failed compensation or dropped in-flight mutation
aborts the transaction. Dispose it before retrying.

`try_peek` reads without advancing the head. `LockMode::Update` requests
update locks on both the pointer and item on a primary. `try_dequeue`
and `try_peek` return `None` for an empty queue. `get_count` and
`create_enumerator` read a snapshot of the data store including pending
writes, not arithmetic on the pointers. The cursor yields values in FIFO
order. Queue Clear is not exposed: OpenSF's `DistributedQueue.cs` leaves
`IReliableCollection<T>.ClearAsync` unimplemented.

The [persisted queue tests](../../crates/libs/fube-rc/tests/dictionary/queue_persistence.rs)
advance the head before checkpoint, then change both pointers after
publication. Each scenario checks the head, count and every item in FIFO
order through the public manager:

- Exit with an unfinished dequeue and enqueue followed by an independent
  committed dictionary registration. On reopen, the registration survives
  but the unfinished queue changes do not.
- Build a persisted secondary, replicate a transaction and swap primary
  roles. The old primary rejects writes and reads the new primary's commit.
- Restore a full and incremental chain over a different queue type at the
  same URI. The old handle is invalid, writes beyond the backup tip are
  absent, and a new secondary receives the next quorum write.

These scenarios use Rust replicas and the RAP model, not native SF peers.

## Reliable Concurrent Queue

[ReliableConcurrentQueue](../../crates/libs/fube-rc/src/concurrent_queue.rs)
is a standalone V2 provider, not a wrapper around Reliable Queue. Choose it
when consumers must be able to reserve different items independently and
strict FIFO order is not required. Register the same versioned type and
item serializer on every replica before Open:

```rust
schemas.register_concurrent_queue("Tasks.v1", Arc::new(Int32Serializer))?;
// After Open:
let tasks = manager.get_or_add_concurrent_queue::<i32>(
    "fabric:/tasks", Default::default(),
).await?;
```

`get_or_add_concurrent_queue_in` stages registration in a caller-owned
transaction. `try_get_concurrent_queue` resolves a committed root. A strict
queue at the same URI is a type error.

The [item transitions](../../crates/libs/fube-rc/src/concurrent_queue/state.rs)
follow OpenSF `ReliableConcurrentQueue.cs:203-616,1367-1586` and `DataStore.cs`.

- `enqueue` reserves an ID. The primary links the item at the tail on
  provider Unlock after Apply, not at admission. Even the enqueuing
  transaction cannot dequeue its pending item.
- `try_dequeue` unlinks one available item. Another transaction can take
  the next one without waiting for the first commit. Replication removes
  by ID, not by the secondary's current head. Dispose an aborted transaction
  to return each reserved item to the front. This can change their order.
- `count()` reports currently available items, not a transaction snapshot.
  Only a primary admits enqueues and dequeues. As in OpenSF `Constants.cs`,
  the default is **nonblocking**: an empty queue returns `None`. Timeout
  and cancellation govern the lifecycle lock and admission retries, not
  a wait for future items. The separate blocking mode is not exposed.

The [checkpoint](../../crates/libs/fube-rc/src/concurrent_queue/checkpoint.rs)
includes applied enqueues and in-flight dequeues but excludes pending
enqueues and applied dequeues. Removed values remain available for undo
until their commits are stable. Recovery and copy rebuild in increasing
item-ID order, which may differ from the original unlock order.

The Rust profile uses version-1 `.sfc` markers, CRC64 and one item per
frame because `StateSerializer::read` takes a complete value slice. Values
must serialize to 1 through 1,044,480 bytes, subject to replication limits.
Multi-item managed frames and native peer interoperability are not supported.
The [public transaction tests](../../crates/libs/fube-rc/tests/dictionary/concurrent_queue.rs)
and [persisted replica tests](../../crates/libs/fube-rc/tests/dictionary/concurrent_persistence.rs)
exercise independent consumers, removal waits, process exit with pending
operations, incremental restore, secondary Build and primary swap.

## Reliable Dictionary

[fube-rc](../../crates/libs/fube-rc/src/lib.rs) implements
the point and snapshot enumeration APIs of SF's `IReliableDictionary`.
A dictionary is a typed handle to a TStore, not another provider or log.
For an already registered store, lookup also works directly through V2:

```rust
use fube_rc::{LockMode, ReliableDictionary};
use fube_txn::{ITransaction, ITransactionManager, TransactionBase};

let dictionary = ReliableDictionary::<i32, Vec<u8>>::get(root.as_ref(), "fabric:/store")?;
let tx = root.create_transaction()?;
let result = async {
    let value = dictionary.get_or_add(tx.clone(), 7, |_| Ok(vec![1]), Default::default()).await?;
    let current = dictionary.try_get_value(tx.clone(), &7, LockMode::Default, Default::default()).await?;
    assert_eq!(current, Some(value));
    tx.commit().await
}.await;
let disposal = tx.dispose();
result?;
disposal?;
```

The API follows `Microsoft.ServiceFabric.Data.Impl/Collections/DistributedDictionary.cs`
and `IsolationHelper.cs`. `OperationOptions` supplies the four-second default
timeout and a cancellation token. `None` means infinite. Rust factories
return `Result<V>` and take a borrowed key; the update factory receives the
old value by ownership. Use `move |_| Ok(value)` for a constant factory.

- `try_get_value` and `contains_key` select repeatable reads for transactions
  created on a primary and snapshots otherwise. `LockMode::Update` requests
  an update grant only for repeatable reads. The next point read sets its own
  mode even when reusing a session.
- `count` is best effort. `get_count` enumerates snapshot keys without loading
  values. `create_enumerator` returns ordered key/value pairs at the transaction's
  snapshot, not the version LSNs exposed by the underlying TStore cursor.
- `create_key_enumerator` skips value reads. Both key and key/value cursors
  offer `_with_mode` variants. `EnumerationMode::Ordered` guarantees comparer
  order. `Unordered` makes no ordering guarantee; both currently use the same
  sorted merge as managed `TStore.cs:6969-7040`.
- `create_filtered_enumerator(tx, |key| *key > 0, EnumerationMode::Ordered)`
  tests visible keys lazily outside the store lock, before loading their values.
  The [cursor tests](../../crates/libs/fube-rc/tests/dictionary/enumeration.rs)
  cover pending changes, concurrent commits, cancellation and custom ordering
  across checkpoint, copy and reopen.
- `add` reports a duplicate as a conflict; `try_add` returns false only for a
  duplicate. `try_update` uses typed `PartialEq`, not a version comparison.
  `try_remove` returns the prior value, or `None` for an absent key.
- `get_or_add` requires write access even on a hit. It takes Update first
  and converts to Exclusive on a miss using the remaining key-lock budget.
  `add_or_update` chooses one factory under Exclusive; `set` uses the same
  insert/replace path. A factory error releases the store session only when
  it has no pending writes. Do not reenter a transaction from its factory.

These [write operations](../../crates/libs/fube-store/src/transaction/write.rs)
follow managed `ReplicatedStore/DifferentialStore/TStore.cs:1026-1151,1499-1894,2131-2340,5460-5474,6037-6190`.
They use the existing native-style TStore lock budgets, write set and
replication retry loop. A retry reuses serialized data without rerunning
the factory. Dictionary [change notifications](#dictionary-change-notifications)
share the provider's handler and mask. To observe recovery Rebuild, attach
the handler during factory creation, before the dictionary is resolved.

This is a Rust API over native-shaped storage, not managed format compatibility.
Run `cargo test --locked -p fube-rc -- --test-threads=1` for the
[public replica tests](../../crates/libs/fube-rc/tests/dictionary.rs).
The [KTL restart test](../../crates/libs/fube-rc/tests/dictionary/persistence.rs)
checkpoints two dictionary schemas, clears one dictionary, commits new
values across dictionaries and exits without Close. After reopening and
verifying checkpoint and redo values, it removes two dictionaries and
reuses one URI with a different value type.
A second process exit and reopen verify that the deleted name stays absent,
the replacement has only its own data, and new writes commit.

### Clear

`dictionary.clear(Default::default()).await?` takes no caller transaction.
Following managed `TStore.cs:1195-1311,4841-4865,5354-5397`, it takes the
exclusive store lock and submits one [atomic redo-only operation](FubeTxn.md#atomic-operations),
even for an empty dictionary. Dispose any transaction holding a shared
store lock first. Timeout and cancellation apply to acquiring the lock,
not to the outcome of an admitted write. There is no replication retry.
Dropping the observer does not release the lock ahead of completion.

The [Clear operation](../../crates/libs/fube-store/src/transaction/clear.rs)
uses modification code 5, a negative transaction ID, no key segment, and
zero value segment counts. Apply resets the live differential, consolidated
state, snapshots and count without enumerating keys or emitting removes.
Secondary and recovery Apply acquire their own exclusive grant.

Prepare fixes the checkpoint boundary (`TStore.cs:4200-4379,4461-4523`).
If Clear follows Prepare, Perform still publishes the earlier delta without
installing it into the cleared live store. The first Prepare after Clear
includes only subsequent writes. Complete retires all earlier checkpoint
pairs, keeping them available to pinned copy readers. With no later writes,
the new metadata table is empty. Volatile copy likewise retains its old
view until the next Prepare.

## Native semantics and ownership

| Native source | Rust behavior |
|---|---|
| `IStoreTransaction.h`, `Store.h:378-445`, `StoreTransaction.h:310-330` | [Transaction binding](../../crates/libs/fube-store/src/transaction.rs) shares properties, locks and the write set per store and transaction. V2 Unlock and disposal release the same context idempotently. |
| `Store.h:447-959,4081-4194` | Exclusive writes, shared repeatable reads (including absent keys), read-your-writes before committed lookup, and an exclusive store lock for removal. Conflicts are checked against the bounded set of transaction owners using ordered keys rather than CRC lock resources. |
| `Store.h:4427-4516` | A synchronous V2 admission runs on the service execution lane. Only accepted operations enter the write set. Retry uses V2's four transient admission statuses, not generic exhaustion or uncertain results. |
| `MetadataOperationData.cpp`, `RedoUndoOperationData.cpp` | [Operation data](../../crates/libs/fube-store/src/codec.rs) uses version 1, transaction ID, modification byte, key-presence flag and a separate serialized key. Redo carries two segment counts and, except for removal, one value segment. |
| `Store.h:2251-2393,3428-3477,3553-3625` | [Provider Apply](../../crates/libs/fube-store/src/provider.rs) publishes the primary's final write-set item or replays secondary redo in order. The version is the transaction commit LSN, not an individual operation position. Apply can precede quorum. |
| `VolatileStoreCopyStream.h`, `StoreApi.h` | [Volatile copy](../../crates/libs/fube-store/src/copy.rs) pins checkpoint components and streams protocol-2 version, metadata, ordered key/value data and completion stages. Installation is private until successful End. V2 owns subsequent log replay. |

Pending writes have version zero. Duplicate Add reports write conflict.
Conditional update and remove return false for a missing key or a mismatched
nonnegative version; `None` skips the version check. `count` is best effort.
`contains_key` follows `Store.h:810-819,2864` (`ReadMode::Off`). It uses the
same locks, pending writes and snapshot visibility as `conditional_get` but
does not deserialize the value.

The timeout is a budget per phase, not a deadline for the entire call.
Serialization precedes locking. The shared prime lock and the key lock each
get the full timeout. After the write condition succeeds, replication starts
its own stopwatch (`Store.h:4427-4506`). After a definite transient admission
failure, the store returns a timeout only if elapsed time **exceeds** the
budget. If time remains or the two are equal, it waits 16 ms, doubling up to
4096 ms on successive failures, and checks cancellation after each full delay.
A retry can therefore succeed after the timeout. Neither a successful
admission nor an uncertain result is retried.

## Store transaction lifetime

`create_or_find_transaction` takes the `Arc<Transaction>` returned by V2
and looks up the store session by transaction ID.
On first use it registers the lock context directly on the supplied transaction.
Repeated calls share `read_isolation_level()` and `locking_hints()` properties. Their setters
affect subsequent operations through every binding. Closing a store transaction
with `view.close()` releases its read locks and invalidates its aliases, not
the underlying V2 transaction. A later binding gets fresh defaults. Repeated
Close on an old binding cannot release a new binding's locks.

Rust rejects early Close with an operation, admitted write or removal still
outstanding. This protects the state needed by Apply and Unlock. Finish the
V2 transaction and dispose it instead. A role change does not release locks,
clear a write set or change the transaction's creation role. A promoted
secondary reader keeps its snapshot but cannot become a primary writer.
Provider Close fences new work, wakes blocked requests and waits up to ten
seconds for store-wide lock holders, as in `Store.h:1735-1778`. Abort does
not wait for that drain.

Like `Store.h:5224-5311`, writes check partition write status independently
of read access. `NotPrimary` rejects a write; transient revocations still
reach V2 admission. A denied read is allowed only for a consistent active
secondary snapshot. Binding and reads check registration by provider ID,
not by name lookup or pointer comparison, so a retired provider or stale
key cursor cannot read after removal.

## Key locking and upgrades

Call `view.set_locking_hints(LockingHints::UpdateLock)` before a repeatable
read when the transaction intends to modify that key. As in
`Store.h:4159-4187`, this selects an update lock instead of a shared one.
Snapshot reads do not request key locks. Writes request exclusive access
unless the caller explicitly supplies synchronization with `NoLock`.

`StoreModificationType.h` declares additional hints whose behavior here
follows managed `TStore.cs:5699-5866,6362-6377`, not native `Store.h`'s
update-only read path. These are low-level TStore hints, not dictionary
`LockMode` options:

- `ReadPast` makes one immediate shared-lock attempt for a repeatable
  point read. A busy key looks absent (`None` or `false`); a successful
  grant is retained. `ReadPastUpdateLock` does the same with an update lock.
  Neither hint shortens the store-wide wait or skips a write lock.
- `NoLock` bypasses ordinary point-read and modification key locks. The
  caller must synchronize conflicting operations. `get_or_add` still
  acquires its initial update grant (`TStore.cs:1709-1804`). Existing grants
  are not released by changing hints.

All hints retain the store-wide lock, registration, role and cancellation
checks. [Contention tests](../../crates/libs/fube-store/tests/public_store.rs)
distinguish a skipped key from a timed-out store removal.

The [key lock manager](../../crates/libs/fube-store/src/transaction/locks.rs)
follows `utilities/LockManager.cpp:239-339,384-417,695-753,1127-1260`.
Compatibility is directional: an updater can join existing shared readers,
but once granted it blocks later readers, other updaters and writers.
It must wait for the original readers to leave before upgrading to exclusive.
Reacquisition does not weaken the strongest mode already held.

New owners queue in arrival order per key. Existing owners can reacquire
immediately when compatible; blocked conversions go ahead of new owners,
in order among conversions. Timeout, cancellation and dropping a waiting
future remove its queue entry without releasing earlier grants. This does
not undo an operation already admitted to V2.

Removal uses a separate store-wide reader/writer lock, not a key conversion.
As in `Store.h:2080-2115` and `utilities/ReaderWriterAsyncLock.cpp:256-365`,
`PrepareForRemove` has a one-second exclusive-lock budget. Existing readers
may continue, but a queued removal blocks new readers. An earlier point read
or write in the removing transaction itself also prevents exclusive access.
Dispose that transaction and retry removal in a fresh transaction.

Checkpoint Perform and background consolidation take independent shared
prime grants, with one-second and 256-second acquisition budgets respectively
(`Store.h:3028-3052`, `ConsolidationManager.h:88-113`). They can overlap
each other and ordinary readers but cannot overtake a queued removal.
An admitted disk operation keeps its grant even if the caller drops the
future. Close includes these grants in its ten-second drain.

## Visibility and retention

The primary defaults to repeatable reads. Call
`view.set_read_isolation_level(ReadIsolationLevel::Snapshot)` to use the
transaction's lazily registered visibility LSN. Readable active secondaries
use snapshots only. They register a cleanup context on the transaction but
cannot write or acquire repeatable-read key locks.

The [version index](../../crates/libs/fube-store/src/versions.rs) follows
`DifferentialStoreComponent.h:116-228` and `ConsolidationManager.h:537-625`.
The active differential keeps current and previous versions per key.
Repeated writes at the same
commit LSN replace the current entry. Before a third distinct version displaces
the previous one, the store asks V2 which readers still need it. Only readers
in `[old commit, successor commit)` keep the old value. A reader exactly at
the successor sees the new value or deletion.

Keys pinned at the same visibility LSN share a snapshot and a V2 completion
notification. Duplicate readers keep that notification pending until the
last one unregisters. A task waits on each new completion source and
releases retained rows even if no more writes arrive. It matches both
the visibility LSN and the source, so a delayed task cannot remove a new
generation. A fold rechecks privately retained versions at installation
in case the live snapshot was released while it ran. This follows
`DifferentialStoreComponent.h:191-213` and `ConsolidationManager.h:1117-1133`.
Physical deletion of unpinned checkpoint pairs still waits for checkpoint
cleanup.

At the V2 dispatch fence, Prepare rotates the active differential into the
consolidation manager and installs an empty one. The usual Prepare neither
visits the consolidated index nor clones keys. A second Prepare before
Perform appends the new differential's previous and current versions to the
pending delta in that order (`Store.h:1799-1864,4265-4286`). Reads continue
through the active differential, pinned snapshot, frozen delta, older deltas
and consolidated state. A visible tombstone ends the search.

Perform moves pinned previous versions into the snapshot container and
appends the frozen delta. With at least three deltas, including empty ones,
it starts one [background consolidation](../../crates/libs/fube-store/src/consolidation.rs)
per store if none is running (`Store.h:3212-3367`, `ConsolidationManager.h:74-155,373-437`).
The worker captures the base and an immutable prefix of deltas, folds them
in order and asks V2 which displaced versions snapshots need. Persisted
stores also run the [file merge policy](#checkpoint-file-compaction).
The worker swaps in the new base and retained snapshots under the store
lock, leaving later deltas, any pending Prepare and active writes in place.
The next Perform that observes completion consumes the result or propagates
the worker error. It never waits for a running fold. Copy reset and shutdown
cancel and join the worker before reusing or releasing the directory.

### Volatile checkpoint copy

`Store.h:1837,2395-2416` adds the frozen differential to the volatile copy
source at **Prepare**, not Complete. `GetCurrentState` pins the consolidated
base, older deltas and any frozen delta at stream creation. It excludes the
new active differential and reader snapshots. Perform transfers the frozen
map to the delta list without copying its rows. Complete advances the
checkpoint LSN. Neither stage builds a second ordered image of the store.
Later writes, double Prepare, background folds and replacement copy cannot
change an already captured stream.

The [checkpoint view](../../crates/libs/fube-store/src/versions.rs) merges
the pinned maps in key order. For each key it consumes all candidates,
selects the highest commit LSN and suppresses a winning tombstone. Each
frame resumes strictly after the last consumed key. The stream reuses
serialized key and value bytes with 18 bytes of metadata per row. As in
`VolatileStoreCopyStream.h:183-230`, the last row can cross the 512 KiB
target. A row that would exceed the 1 MiB operation ceiling including
the Data tag, named header and V2 stage starts a new frame, or fails if
it cannot fit alone. Smaller configured transport limits still apply.

## False-progress undo

`SecondaryFalseProgress` takes the original operation metadata and **null**
data, not a serialized old value (`Store.h:3624-3781`). The first operation
creates the store session and returns its Unlock context. Later constituents
of that transaction reuse the session. Persisted undo requires an idle
checkpoint writer and a commit LSN above the published checkpoint; individual
operations may precede the checkpoint.

The [differential](../../crates/libs/fube-store/src/versions.rs) matches the
commit LSN against previous and current versions, in that order. Removing
current promotes previous or exposes the underlying checkpoint or delta.
Removing previous leaves current intact. A missing match is a duplicate:
repeated writes to one key at one commit LSN undo only once. As in
`DifferentialStoreComponent.h:232-302`, this is not an unbounded history of
older versions. Undo does not rewrite frozen or consolidated rows or consume
pinned snapshots. A checkpoint below the old high-water mark checks the
remaining differential before rotating it.

Inverse notifications use the **discarded commit LSN** and `is_primary=false`.
Restoring a value after a Remove reports Add; replacing a live value reports
Update; removing a newly created value reports Remove. Absent to absent
reports nothing. The mask applies to the inverse event. Restored file-backed
values use verified, caching reads. Count changes follow successful callbacks
(`Store.h:5073-5140`). A read or handler failure propagates to V2 and requires
recovery, not a retry against the partially undone store.

## Replacement copy

V2 may reuse a retained provider without another Open or RecoverCheckpoint.
Following `Store.h:2435-2490`, BeginSettingCurrentState discards the old
in-memory versions and transaction bindings. The volatile
receiver stages ordered rows privately. Only End after a protocol-2 Complete
frame publishes the new rows and makes them available for subsequent copy.
No new stream can be opened during transfer. A malformed frame,
cancellation or incomplete End requires a fresh Begin before the store can
accept Apply or checkpoint work again.

The volatile receiver still rejects Begin/End without any frames. The
persisted receiver supports this State Manager reset for a retained provider
(`Store.h:4671-4685`). Once a Version arrives, missing Complete is an
explicit error rather than a successful empty reset.

### Persisted checkpoint transfer

The [protocol-1 stream](../../crates/libs/fube-store/src/copy/persisted.rs)
pins the current metadata table on the first GetNext, not at construction.
That reference protects both files in each pair across checkpoint replacement
and compaction until EOS or disposal. Each buffer ends in a one-byte tag
(`StoreApi.h:38-69`, `StoreCopyStream.cpp:189-403,500-606`):

| Tag | Payload before the tag |
| --- | --- |
| 0 | Little-endian u32 version 1 |
| 1 | Complete serialized metadata table |
| 2 / 5 | First key / value file chunk, then little-endian u32 file ID |
| 3 / 6 | Further key / value file bytes |
| 4 / 7 | End of key / value file, no payload |
| 8 | Complete, no payload |

The sender reads up to 500 KiB at a time. The receiver assigns a fresh local
GUID to each incoming pair and never opens a sender-supplied path. It checks
the file sequence and IDs, syncs completed files, and requires every pair
listed by the table. End validates the key indexes and value extents, installs
lazy values and issues Rebuild, not per-row Adds.

End does **not** publish `current_metadata.sfm`. The next checkpoint stages
the copied table plus any subsequent changes and retires the previous pairs
only after Complete. After interruption, ordinary recovery selects the old
table unless V2 requests completion of a staged checkpoint. Either way,
recovery trims unselected files after validating the chosen table.

## Snapshot enumeration

Call `view.set_read_isolation_level(ReadIsolationLevel::Snapshot)` before creating
a cursor. Both `create_key_enumerator(first, last)` and
`create_enumerator(first, last)` use inclusive bounds in key comparison order.
`None` leaves that end unbounded. Reversed bounds and repeatable-read views
are rejected, matching the default in `Store.h:1252-1354`.

```rust
let mut cursor = view.create_enumerator(Some(7), Some(12)).await?;
while cursor.move_next(Cancellation::default()).await? {
    let (key, (version, value)) = cursor.current()?;
    // Use the borrowed key and value before advancing again.
}
```

The [cursors](../../crates/libs/fube-store/src/transaction/enumeration.rs)
follow `Store.h:4708-4855`, `StoreKeysEnumerator.h` and
`StoreKeyValueEnumerator.h`. Cursors own a binding to the same transaction
and lease rather than borrowing the temporary view that created them.
Creation registers or reuses the transaction's
visibility LSN and captures the in-range write-set keys. Each advance merges
these with active, frozen, consolidated and pinned keys, resolving duplicates and deletions in
favor of local writes. Key-only advancement is synchronous and does not decode
values. Both key selection and value lookup use the visibility LSN captured
at cursor creation. A later point read through another binding can switch
the transaction back to repeatable reads without changing that cursor or
having its settings overwritten by the scan. `current` is valid only after
a successful advance. Dropping a cursor does not release the transaction's
snapshot; dispose the transaction when finished.

## Apply and Unlock

The [provider](../../crates/libs/fube-store/src/provider.rs) checks the
transaction's **commit** LSN, not its constituent operation LSN, against
the current checkpoint. Recovery and secondary redo below that boundary
return no context and do no work. Equality is invalid. Secondary redo must
also be newer than the last performed checkpoint (`Store.h:2283-2337`).

For each remaining recovery or secondary transaction, the first operation
in this store creates the store session and returns its Unlock context.
Later operations with the same transaction ID reuse the session and
return no context. The first transaction object supplies the notification
argument even when V2 decoded distinct objects for subsequent operations.
V2 retains these objects through Unlock. Primary Apply instead uses the
existing write session and may return its context repeatedly; Unlock is
idempotent (`Store.h:2372-2387,3428-3622`).

Recovery, an unreadable secondary, and a secondary with no checkpoint LSN
after volatile copy use `ShouldValueBeAddedToDifferentialState`
(`Store.h:4288-4301`). If the frozen delta, an older delta or the consolidated
base already has an equal or newer version, skip publication, count changes
and notification. Unlike a checkpoint-wide skip, the first such operation
still returns a context. The active differential is deliberately excluded:
multiple changes in one transaction can share an End LSN. For ordinary
readable secondary redo, Add requires an absent key, and Update and Remove
require a live key. Fube reports invalid input for inconsistent redo instead
of asserting.

## Dictionary change notifications

Each replica can register one [IDictionaryChangeHandler](../../crates/libs/fube-store/src/notifications.rs)
per store. Use `set_dictionary_change_handler(Some(handler))` to register
or replace it and `None` to detach it. `set_dictionary_change_handler_mask`
selects events using the native `DictionaryChangeEventMask` bits. The default
is `ALL`. `CLEAR` selects `on_cleared(commit_lsn)`, one event after the
count resets, following managed `NotifyDictionaryClearEventArgs`.

Add, Update and Remove run **during Apply**, before Unlock. Each operation
reports its own key and value, the transaction, the commit LSN and whether
Apply ran on the primary. Even when several operations on a key share one
End LSN and the primary publishes only the final value, count changes and
callbacks follow the original operations in order. Independent transactions can run concurrently.
The handler is captured without holding a mutex across user code. V2 awaits
it and treats errors as provider failures. A notification is not a caller
commit receipt or a guarantee of quorum. Do not wait for the notifying
transaction to complete inside its own callback.

To receive recovery notifications, wrap `StoreFactory::create_store` in an
`IStateProvider2Factory` and attach the handler before returning the provider.
RecoverCheckpoint calls `on_rebuilt` with a callback-scoped iterator over
ordered live `(key, (commit LSN, value))` rows. It uses the same lazy
checkpoint view without materializing a second key index. For a new volatile replica
this is empty. Native `Store.h:2015-2070,2586-2625,4654-4697` only runs copy
recovery for persisted stores. Volatile copy installs the snapshot without
another Rebuild or per-row Adds. Subsequent log replay delivers item changes.

## Persisted provider callbacks

As in SF `Store.h:1557`, Initialize samples the owner's
`get_has_persisted_state()` capability. A work folder alone does not opt in.
For a persisted owner, Open locks the existing provider directory. The
[checkpoint callbacks](../../crates/libs/fube-store/src/persistence.rs) run
disk work on owned execution outside the store state lock. The caller must
complete any interrupted publication before Recover, as described below.

Prepare freezes changed keys and tombstones at the checkpoint horizon.
Perform stages only that delta outside the store lock without re-encoding
application values, then schedules consolidation if due. Complete validates the
selected checkpoint files and publishes the metadata, advancing the
[Apply checkpoint boundary](#apply-and-unlock).

Recover builds a key index with file-backed value references. Count, key
enumeration and `contains_key` do not fetch values. A point read verifies
and caches serialized bytes; value cursors and the callback-scoped Rebuild
iterator load only the rows they advance over without filling that cache.
Retained versions keep the corresponding file alive. Close and Abort release
the provider's directory ownership without publishing a pending checkpoint.
RemoveState validates owned files, releases the current table, unlinks metadata
and syncs the directory before deleting checkpoint pairs (`Store.h:2121-2224`).
It does not delete unrelated directory contents.

Removing a store from the registry hides it immediately at commit, but
does not discard its checkpoint files. V2 waits for [provider retirement](FubeTxn.md#provider-retirement)
before calling RemoveState and deleting that provider's work directory.
Reusing a URI creates a different provider ID and does not reuse those files.

After V2 verifies a `RemovingState` marker, active stores still recover and
send Rebuild. Missing metadata yields an empty store, as in `Store.h:2037`.
This removal-only path also handles a missing pair left by the previous
pair-first deletion order: it never rebuilds a partial index. It leaves files
in place until explicit Role None. Ordinary recovery still rejects orphaned
pairs or missing referenced files.

The [provider tests](../../crates/libs/fube-store/tests/support/persistence.rs)
cover both public KTL construction and isolated callbacks. Only the latter
use a persisted-capability adapter and dispatch the callbacks directly.
Protocol 1 is tested at this provider boundary, including process exit
mid-pair and after Perform, and through V2 Full Build of fresh and reopened
secondaries. During replacement, the original metadata and checkpoint pairs
remain authoritative on disk until V2 promotes the copy log. The first
Complete can publish a lower checkpoint LSN across histories. Cold Complete
uses the same exception only when V2 identifies interrupted first-checkpoint
publication; ordinary Complete still rejects regression.

### Provider checkpoint backup and restore

The [file transfer](../../crates/libs/fube-store/src/checkpoint/metadata/backup.rs)
follows SF `Store.h:971-1249`. These callbacks apply to persisted providers
only. They do not initiate a checkpoint, replay the log, or back up a replica.

- `backup_checkpoint` takes an existing empty provider-specific directory.
  It pins the published table and copies `current_metadata.sfm` and exactly
  its referenced `.sfk` and `.sfv` pairs, preserving filenames and bytes.
  Neither pending Perform output nor newer committed writes are included.
  Before the first nonempty checkpoint, only the empty metadata file is copied.
- `restore_checkpoint` runs **after Open and before RecoverCheckpoint** on a
  fresh provider with an empty work directory. It checks the metadata and
  every referenced file, leaving the backup intact. RecoverCheckpoint still
  owns index validation and Rebuild; serialized values remain lazy.

Both paths run on the provider worker and check cancellation between bounded
copies. Unlike SF's direct metadata copy, Fube stages the metadata and syncs
the copied pairs before publishing it. A pre-publication failure cleans up
only files created by that attempt. An uncertain publication requires
recovery, not another restore over the same directory. As with normal
checkpoints, use trusted directories and private, single-link regular files.

### Sweeping persisted values

The [SweepManager](../../crates/libs/fube-store/src/versions/sweep.rs) runs
only for persisted stores, not volatile or removal-only opens. Open starts
a five-minute timer. BeginCopy replaces it with a fresh sweep history;
Close, Abort and RemoveState cancel it. The task holds no strong store
reference while sleeping. It yields between batches of 256 rows and checks
cancellation under the store lock before touching another batch.
Each pass pins its eligible base and older deltas once. New deltas and
consolidation swaps cannot shift the cursor or give a value two eviction
visits in the same pass.

Perform attaches each synced delta file and extent to its live versions
before consolidation. Compaction binds relocated winners to the merged
file. Complete checks file identity and reuses the same handles. New writes
stay resident initially. As in `ConsolidationManager.h:624-695,1139-1155` and
`SweepEnumerator.h`, a sweep visits the consolidated base and older deltas,
skipping the newest delta, active and frozen writes, and snapshot rows.
The first pass clears a recently used value's reference bit. A later pass
can evict the bytes if there has been no intervening read. Readers keep
their own byte references; eviction never invalidates an in-flight read
or drops the version's file reference. A cache miss verifies the value CRC
again, including on a non-caching cursor read.

`SweepManager.h` uses a 600 MiB pressure threshold, not a hard memory cap.
Fube estimates usage from resident serialized values, serialized key lengths
and SF's 24-byte version allowance (two versions per differential key).
This is not process RSS. Below 50%, sweep once only if the base and deltas
grew since the previous sample. From 50% to 75%, sweep once, or twice on
growth. From 75% to the threshold, sweep twice. At or above the threshold,
stop after falling below it, a pass with no evictions after the first two
passes, or six passes.

## Standalone checkpoint files

[`CheckpointFile`](../../crates/libs/fube-store/src/checkpoint.rs) follows
native `CheckpointFile.h`, `KeyCheckpointFile.h` and `ValueCheckpointFile.h`.
It takes a base path in a trusted directory and appends `.sfk` and `.sfv`.
Use the same typed serializers and ordering when reopening:

```rust
use fube_store::{
    checkpoint::{CheckpointFile, Record, VersionedItem},
    BufferSerializer, Int32Serializer,
};
use std::collections::BTreeMap;

let rows = BTreeMap::from([
    (7, VersionedItem { version: 42, record: Record::Inserted(vec![1, 2]) }),
    (9, VersionedItem { version: 43, record: Record::Deleted }),
]);
let file = CheckpointFile::create(base, 10, &rows, &Int32Serializer, &BufferSerializer, 99)?;
drop(file);
let file = CheckpointFile::open(base, 10, &Int32Serializer)?;
assert_eq!(file.read_value(&7, &BufferSerializer)?, Some(vec![1, 2]));
assert_eq!(file.keys()[&9].logical_timestamp, 99);
```

The [writer](../../crates/libs/fube-store/src/checkpoint/writer.rs) places each
serialized value before encoding its key. Values share a 4 KiB page when they
fit; larger values start on a page boundary and can share their last partial
page. A live key records the value offset, CRC64 and serialized length. A
deleted key records the checkpoint logical timestamp instead. Both preserve
the transaction commit LSN. The key count includes tombstones; the value
count excludes them.

Key records are eight-byte aligned and packed into page-aligned chunks.
The chunk length includes the header and checksum but not the trailing page
padding. Padding uses native `0b ad f0 0d`. Each file ends with aligned numeric
properties and a version-1 footer using the same [SF Utilities file blocks](../../crates/libs/fube-txn/src/storage/file_block.rs)
as State Manager, not the KTL log CRC.

Open verifies both file IDs, extents, counts, key chunks, typed ordering
and value references. It retains the ordered key index, not value payloads.
The [key reader](../../crates/libs/fube-store/src/checkpoint/reader.rs)
checks one chunk at a time, carrying the previous typed key and next value
offset across page boundaries. It checks both remaining counts and the
final value extent at EOF.
`read_value` verifies the referenced bytes before deserialization. A missing
or deleted key returns `None`; use `keys()` to distinguish those cases.
This profile requires positive versions, nonempty serialized keys, keys and
values of at most 1 MiB each, and property sections of at most 4 KiB.

File access is blocking. Use a fresh base name per pair. Creation never
replaces existing files and syncs both files and their directory. A crash
can leave an incomplete or unreferenced pair. The files alone do not select
an authoritative checkpoint.

## Metadata publication and recovery

[`MetadataManager`](../../crates/libs/fube-store/src/checkpoint/metadata.rs)
owns a dedicated provider directory under an exclusive advisory lock.
Like SF `Store.h:1799-2077,3046-3198`, it does not open the V2 log or decide
whether an interrupted checkpoint should be completed. **Complete publishes;
Recover reads current.** The logging layer makes that decision and the State
Manager dispatches the corresponding provider callbacks.

```rust
use fube_store::{checkpoint::MetadataManager, Int32Serializer};
use std::sync::Arc;

let mut manager = MetadataManager::open(provider_directory, Arc::new(Int32Serializer))?;
if complete_interrupted_checkpoint {
    manager.complete_checkpoint()?;
}
manager.recover_checkpoint()?;
let table = manager.current()?;
let value = table.read_value(&7, &Int32Serializer)?;
```

- **Open** locks the directory without publishing anything. The first Recover
  in an empty directory creates `current_metadata.sfm` at LSN zero.
- **Perform** takes the prepared LSN and an immutable, ordered differential,
  including deletions. A nonempty differential produces one new GUID-named
  pair. The new `temp_metadata.sfm` selects the surviving pairs and any
  merge output. An
  empty differential still stages metadata. The checkpoint LSN is the greater
  of the current and prepared LSNs. Readers still see the published table.
- **Complete** runs after durable EndCheckpoint. It validates the staged
  table and referenced key indexes, moves current to `backup_metadata.sfm`,
  then moves temporary to current before deleting the backup. Each move
  is directory-synced. Normal completion swaps the in-memory table too.
- **Restart** after EndCheckpoint without CompleteCheckpoint requires
  Complete before Recover. Completion can resume between moves or find
  the new current already installed. Without that instruction, Recover
  uses current and discards a later prepare. It never promotes a temporary
  table on its own or silently substitutes a backup for missing current.

The [metadata codec](../../crates/libs/fube-store/src/checkpoint/metadata_file.rs)
follows `FileMetadata.cpp`, `MetadataManager.cpp` and
`MetadataManagerFileProperties.cpp`. Each entry contains total, valid and
deleted counts, a logical timestamp, file ID and relative base name. Entries
are eight-byte aligned. Unlike key chunks, a metadata chunk's length excludes
the CRC; unlike key/value file properties, metadata properties are **not**
aligned. This profile requires the checkpoint LSN property.

As in `RecoveryStoreComponent.h:85-264`, [recovery](../../crates/libs/fube-store/src/checkpoint/metadata/recovery.rs)
primes one key cursor per pair and merges them with a priority queue. It
orders typed keys ascending, commit LSNs descending and equal-version
tombstones by descending logical timestamp. Equal versions involving a
live value are invalid. Every cursor advances through its losing rows too,
so a newer version cannot hide a damaged key chunk or invalid extent.
Recovery retains the winning index, including tombstones, without building
per-file key maps. Cold Complete runs the same checks without retaining the
index. File IDs and timestamps resume from the respective maxima. A corrupt
winning value fails on read, without fallback.

Use an exclusive work directory: after validating all current references,
Recover trims unreferenced GUID-named `.sfk` and `.sfv` files there. It does
not scan nested directories or delete arbitrary file names. Volatile providers
do not open a metadata table.

### Checkpoint file compaction

On each consolidation round, the [merge helper](../../crates/libs/fube-store/src/checkpoint/metadata/merge.rs)
checks the pending table, including the new differential. With at least
three pairs it applies the SF defaults in order (`MergeHelper.cpp:73-285`,
`FileCountMergeConfiguration.h`):

1. Merge the first 16 pairs in one size class. Combined key and value file
   sizes have boundaries at 1 MiB, 16 MiB, 256 MiB and 4 GiB.
2. Otherwise merge all qualifying pairs if at least three qualify. A pair
   qualifies when its invalid or deleted percentage, truncated to an integer,
   exceeds 33%.
3. Otherwise merge the entire table at 6,000 MiB or more if it has any
   invalid or deleted entries.

The worker runs the same priority queue across the captured table, including
unselected files that can supersede selected rows. It streams selected
winners directly into the pair writer, verifying and copying one serialized
value at a time without calling the application value serializer. It scans
the synced output to validate and relocate the folded rows, without building
an input or output key map. A tombstone survives if
an unselected file has an earlier logical timestamp. A merge with no rows
produces no pair (`ConsolidationManager.h:850-1028`).

The worker can use the synced output for reads but cannot publish it.
A later Perform applies the completed merge to its own pending table,
preserving intervening files and accounting for winners invalidated by
newer writes. File IDs and timestamps are reserved from one sequence by
both writers. Copy streams still use the last published table. Standalone
`MetadataManager::perform_checkpoint` has no hosted worker and retains
synchronous selection and merging within the same checkpoint.

Inputs remain intact until Complete durably publishes the replacement
metadata. Snapshots and
in-flight reads keep their original file references; both files in a pinned
pair remain on disk. Complete removes unpinned retired pairs and syncs the
directory. Later checkpoints revisit deferred pairs. After process exit,
Recover trims files only after validating the authoritative table.

## Verification and limits

Run `cargo test --locked -j1 -p fube-store -- --test-threads=1`.
The [public-consumer tests](../../crates/libs/fube-store/tests/public_store.rs)
use real V2 and classic replication with an in-process RAP host. They cover
update locks, upgrade ordering, waiter cleanup, abort, conditional writes,
removal, bounded and unbounded scans, duplicate snapshots and deleted keys
across checkpoints, nonempty provider copy, secondary replication, callback
ordering, masks and failure propagation.
The [version tests](../../crates/libs/fube-store/src/versions.rs) check sparse
Prepare over 4,096 stable keys and snapshot retention across double Prepare.
The persisted provider tests retry failed Perform and Complete, then reopen
to verify that only the frozen changes reached the checkpoint.
The [false-progress tests](../../crates/libs/fube-store/tests/support/persistence.rs)
drive provider Apply directly, check inverse events and errors, checkpoint
the corrected state, and reopen to verify the original versions.
An isolated provider callback test also feeds a real checkpoint through
successful, interrupted and retried copy installations on the same object.

The `public_ktl_primary` test registers a real store on a KTL primary,
writes through V1/V2 until an automatic checkpoint publishes, commits
another update and exits the child process without Close. The parent
issues `StatefulServiceReopen` through the model RAP host, checks recovered
progress and denied access in standby, then promotes with a new epoch.
The service passes the host's `OpenMode` to KTL. The test checks lazy
checkpoint reads and the exact replayed commit LSN, updates a recovered
value, closes normally and reopens again before a live RAP Drop.

`public_ktl_retirement` removes a checkpointed store and creates another
at the same URI. It checks physical directory removal, reopens from a
registry still containing the tombstone, verifies the replacement's exact
values and commit LSNs, and checks that a later checkpoint drops the old ID.

`public_ktl_new_secondary` builds a fresh persisted secondary both before
and after primary log truncation. The first case receives only log records;
the second verifies a nonempty protocol-1 Rebuild and copy-log replacement.
Both join a write quorum of two and receive live updates. After abrupt
process exit, the parent reopens the secondary in standby, promotes it,
checks every value and commit LSN, then commits another update.

`public_ktl_primary_swap` moves the primary across three live persisted
replicas. It checks the retained snapshot and provider instances, write
rejection on the demoted replica, election without a client write, later
checkpoints on all three logs and restart of the demoted replica. The
[V2 checkpoint tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs)
also hold Perform across demotion and promote a secondary whose prepared
checkpoint is waiting for stability.

`public_ktl_surviving_quorum` runs the primary in a child process. It exits
without Close after a quorum commit that follows a different transaction's
pending Begin and Operation. Both secondaries stay live. The test queries
their progress, explicitly promotes the most advanced survivor, commits
with the two-member quorum and rejoins the former primary through standby
and Idle Build. It verifies the committed values and exactly one matching
abort End at the same LSN on all three logs. These are model RAP controls,
not automatic election or a native cluster deployment.

`public_ktl_standby_rejoins_matching_and_lagging_histories` removes a
secondary from membership, closes it, and reopens the same files with
a newer incarnation. It checks matching
and lagging histories, no extra Rebuild, only missing change notifications,
the original KTL stream identity and continued quorum writes.

`public_ktl_standby_rejoins_by_replacing_a_populated_checkpoint` advances
the primary beyond the standby's retained tail. It checks a second Rebuild,
a new stream with the old one retained as backup, continued quorum writes,
restart and promotion. `public_ktl_full_replacement_can_move_the_checkpoint_backwards`
advances the detached replica instead, then directs a Build from a shorter
history in a higher data-loss epoch. It reconstructs interrupted publication
from the actual marked End and both metadata generations to test cold Complete.

`public_ktl_standby_rejoins_after_false_progress` appends a marked but
unstable multi-operation transaction to the stopped secondary using the
public storage writer. It then runs standby Open and Build through RAP and
V1. It covers both rollback to the primary's tail and rollback followed by
a newer epoch and replacement writes. The test checks the exact inverse
events before redo, no extra Rebuild, a physical TruncateTail on the same
stream, continued quorum writes and the recovered state after promotion.
The fixture creates the divergent suffix offline; it does not simulate a
live primary failure. Like SF, undo relies on the retained differential and
checkpoint versions, not arbitrary historical rollback.

`public_ktl_cold_removal` starts a fresh model host with Drop or Abort as
its first command. It covers process exit with a live primary and simulates
interrupted deletion by marking the log and removing selected files before
exit. It checks Rebuild, duplicate cleanup and sibling log preservation. Run these with:

```sh
cargo test --locked -j1 -p fube-store --test public_store public_ktl -- --test-threads=1
```

The [cold-restart tests](../../crates/libs/fube-store/tests/support/cold_recovery.rs)
exit a child process after Perform, after a marked V2 EndCheckpoint, or
between the two renames of either TStore or State Manager metadata. The
parent reopens the KTL container, ignores an unmarked suffix and uses
`RecoveredProviders` with `StoreFactory`. It checks Rebuild rows separately
from redo notifications, including a transaction spanning the checkpoint,
then resumes the writer, commits a pending transaction and reopens again.
A missing pair blocks completion; with no Rebuild reader, a corrupt value
fails on point read, not during recovery. The fixture writes V2 records
directly and supplies the persisted-capability adapter, not a durable
replica submission path. Run with:

```sh
cargo test --locked -j1 -p fube-store --test public_store cold_recovery -- --test-threads=1
```

The [file tests](../../crates/libs/fube-store/tests/checkpoint.rs) cover
page boundaries, large keys and values, tombstones, lazy corruption detection,
invalid checksummed references, property extensions and no-replace creation.
A local C++ probe with native `WriteKey`, `WriteValue`, alignment, properties,
footer and checksum routines and local ABI/serializer adapters produced the
same 4,188 bytes in each respective file for a three-row Int32/KBuffer
fixture. The tests retain the checksum vectors, not the temporary probe.

The [metadata tests](../../crates/libs/fube-store/tests/checkpoint/metadata.rs)
cover empty and incremental checkpoints, restart across both renames, process
exit after Perform, missing references and damaged metadata or values. A
local C++ probe using native metadata, alignment, properties, footer and CRC
routines with ABI adapters matched all 175 bytes of a one-file table. The
codec tests retain its checksums and cover tables spanning multiple chunks.

The three-replica pressure test commits two batches of 42 writes of 200 KiB
across six keys. Each batch exceeds the default 8 MiB log. All three stores'
ordered snapshot reads and volatile checkpoint rows are checked against
caller commit LSNs and payloads. Between batches, the RAP model sends
full-membership demotion and promotion requests, then Current. The new
primary must establish stable progress without an application write, and
the demoted replica must reject writes. After the second batch, the model
removes one secondary from membership, builds a fresh one and verifies
copied state and a further replicated update. Run just this check with:

```sh
cargo test --locked -j1 -p fube-store --test public_store three_replicas_reclaim
```

The [persisted onebox workloads](FubeTxn.md#persisted-secondary-restart)
deploy three Rust TStore replicas under native SF. They verify checkpoint
Rebuild, recovery redo and subsequent replication after a secondary exits.
The [planned swap](FubeTxn.md#persisted-primary-swap) also checks that the
demoted replica recovers a write from the new primary. The [primary loss
workload](FubeTxn.md#persisted-primary-loss) checks a commit by the two
survivors before the failed primary rejoins. These runs do not
establish mixed-native provider interoperability.
[Full](FubeTxn.md#full-replica-backup) and [incremental](FubeTxn.md#incremental-replica-backup)
replica backups are available on KTL primaries. [In-place V2 restore](FubeTxn.md#in-place-replica-restore)
requires an active data-loss callback.
