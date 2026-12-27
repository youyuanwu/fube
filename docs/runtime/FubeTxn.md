# Fube Txn: Service Fabric V2 transactional replicator

`fube-txn` ports Service Fabric's ordinary and atomic transaction, logging and state
provider algorithms to Rust. It runs **volatile stateful replicas**,
[KTL primaries](#local-ktl-primary) and [KTL secondaries](#durable-secondary-build)
on the [classic V1 replicator](FubeData.md).
The service supplies providers;
V2 supplies the transaction decision, ordered replay and checkpoint protocol.
The [deployed workload](#onebox-workload) runs three Rust replicas under
native Service Fabric (SF), not a mix of Rust and native V2 engines.
The [standalone physical log](#standalone-physical-log) and [State Manager
checkpoint files](#standalone-state-manager-checkpoints) also have blocking
APIs independent of replica lifecycle.

## Ownership

```text
Stateful service
  |-- Arc<TransactionalReplicator>  application and provider APIs
  |     |-- StateManager           registry, metadata and provider lifecycle
  |     `-- LoggingReplicator      transactions, versions, checkpoints and log
  `-- IPrimaryReplicator           composite returned to SF by Open
        |-- V1                     transport, membership, quorum and streams
        `-- V2                     the same TransactionalReplicator
```

SF chooses membership, epochs and roles. `fube-runtime` validates commands
and supplies partition access. The [composite](../../crates/libs/fube-txn/src/kernel/composite.rs)
delegates control to one V1 replicator. V2 is its state provider: it submits
opaque records, consumes operation streams and answers progress, epoch,
data-loss and copy callbacks. Production and tests use public V1 contracts
and normal construction, never private engine hooks or queue resets.

| Responsibility | Rust implementation |
|---|---|
| Service lifetime, access and role changes | [Transactional replicator](../../crates/libs/fube-txn/src/kernel/transactional_replicator.rs), [transactional APIs](../../crates/libs/fube-txn/src/kernel/transactional_replicator/api.rs) |
| Log and processing coordination | [Logging replicator](../../crates/libs/fube-txn/src/kernel/logging_replicator.rs) |
| Transaction decisions and pending chains | [Transaction](../../crates/libs/fube-txn/src/kernel/transaction.rs), [transaction manager](../../crates/libs/fube-txn/src/kernel/transaction_manager.rs), [transaction map](../../crates/libs/fube-txn/src/kernel/map.rs) |
| V1 admission and ordered publication | [Lower adapter](../../crates/libs/fube-txn/src/kernel/runtime_lower.rs), [publication gate](../../crates/libs/fube-txn/src/kernel/publication_gate.rs), [replicated log](../../crates/libs/fube-txn/src/kernel/replicated_log_manager.rs) |
| Physical buffering and flush completion | [Log manager](../../crates/libs/fube-txn/src/kernel/log_manager.rs), [memory log](../../crates/libs/fube-txn/src/kernel/memory_log.rs), [KTL drain](../../crates/libs/fube-txn/src/kernel/log_manager/durable.rs) |
| Primary establishment and barrier scheduling | [Primary election](../../crates/libs/fube-txn/src/kernel/primary_election.rs), [group commit](../../crates/libs/fube-txn/src/kernel/group_commit_manager.rs) |
| Dispatch, Apply, Unlock and visibility | [Dispatcher](../../crates/libs/fube-txn/src/kernel/log_records_dispatcher.rs), [operation processor](../../crates/libs/fube-txn/src/kernel/operation_processor.rs), [version manager](../../crates/libs/fube-txn/src/kernel/version.rs) |
| Provider lifetime, name locks and routing | [State manager](../../crates/libs/fube-txn/src/kernel/state_manager.rs), [registration and replay](../../crates/libs/fube-txn/src/kernel/state_manager/registry.rs), [metadata manager](../../crates/libs/fube-txn/src/kernel/state_manager/metadata_manager.rs), [named dispatch](../../crates/libs/fube-txn/src/kernel/state_manager/provider.rs) |
| Provider callback fan-out and failure cleanup | [State Manager API dispatcher](../../crates/libs/fube-txn/src/kernel/state_manager/api_dispatcher.rs) |
| Checkpoints and retention | [Logging checkpoint manager](../../crates/libs/fube-txn/src/kernel/checkpoint_manager.rs), [State Manager checkpoint manager](../../crates/libs/fube-txn/src/kernel/state_manager/checkpoint_manager.rs), [size policy](../../crates/libs/fube-txn/src/kernel/log_truncation_manager.rs) |
| Replica build | [Copy stream](../../crates/libs/fube-txn/src/kernel/copy_stream.rs), [secondary drain](../../crates/libs/fube-txn/src/kernel/secondary_drain_manager.rs) |

## Service integration

Capture `NativeRuntimeIntegration` for the issued partition and replica in
the service factory. In replica Open, validate the open mode and create the
[transactional replicator](../../crates/libs/fube-txn/src/runtime.rs):

```rust,ignore
mode.validate_volatile()?;
let replicator = fube_txn::TransactionalReplicator::create(
    partition, self.native.clone(), endpoint, fube_data::Settings::default(),
    provider_factory, data_loss_handler,
    fube_txn::TransactionalReplicatorSettings {
        work_folder: activation.work_directory.clone().into(),
        ..Default::default()
    },
)?;
let control = replicator.into_service_replicator();
self.replicator.lock().unwrap().replace(replicator);
Ok(control)
```

Pass the service's `IStatefulServicePartition` to `create`. V1 uses that
partition directly. As in SF `Data::Utilities::Partition`, V2 exposes only
`Arc<dyn IStatefulPartition>` through `get_stateful_partition()`. Its four
methods are `get_partition_info`, `get_read_status`, `get_write_status` and
`report_fault`. They delegate to the live service partition. Keep the original
service partition for load, move-cost or health reports.

Pass the application's assigned work directory, not a precomputed replica
folder. As in `StateManager.cpp:2941-2980,5148-5160`, V2 derives
`<partition without hyphens>_<replica ID>/<provider ID>` for Initialize.
Volatile replicas do not create these directories. Keep the returned
`Arc<TransactionalReplicator>` through Close or Abort. It implements
`ITransactionalReplicator` directly; there is no separate transaction handle
to obtain from it. Construction alone grants no access. Once the replica is
ready, call the transaction and registry traits on the same instance:

```rust,ignore
use fube_txn::{IStateProviderMap, ITransaction, ITransactionManager, TransactionBase};

let tx = replicator.create_transaction()?;
let result = async {
    replicator.add(
        tx.clone(), "fabric:/example".into(), "MyProvider".into(),
        None, None, fube_txn::Cancellation::default(),
    ).await?;
    tx.commit().await
}.await;
let disposal = tx.dispose();
result?;
disposal?;
```

The factory must recognize the provider type. `FactoryArguments::worker`
is a Rust scheduling aid, not serialized metadata or an additional
replicator interface. V2 binds it to the service at construction and
preserves callback supervision for blocking provider work, including
removal during Role None. Only a verified `RemovingState` log marks this
binding for interrupted removal. Standalone recovery uses a Tokio blocking worker
without granting service admission. Providers own payloads,
isolation and rollback. [TStore](FubeStore.md) implements this
contract for transactional point operations and snapshot enumeration.
For synchronous second and later `add_operation`
calls outside service execution, enter the host execution lane with
`native.execution().try_reserve()?.run_owned(...)`. Async registry methods
do this internally. See the [complete service](../../crates/samples/rust-txn-app/src/main.rs).

## Transaction and log ordering

`ITransactionManager::create_transaction` returns `Arc<Transaction>`, matching
the concrete ordinary class in SF `common/ITransactionManager.h`. Use that
same handle for registration and TStore operations. Bring `ITransaction` into
scope for Commit and Abort and `TransactionBase` for identity and Dispose.
Synchronous Begin and Add borrow `&Transaction` and retain the original shared
instance on admission. Neither admission nor cleanup looks it up by ID.

An LSN identifies a log position, not a successful commit. The getter named
`get_last_committed_sequence_number` reports the **log tail**. Local flush,
quorum, provider Apply, snapshot visibility and stable progress are distinct.

| Application action | Log effect |
|---|---|
| Read-only commit | No transaction record or commit LSN. |
| First write | Validate registration and cache the operation and context without assigning an LSN. |
| Abort a cached write | Release its context without logging End. |
| Commit one write | Log a single-operation Begin. Its LSN is the commit LSN. |
| Second write | Log Begin for the cached write, then Operation for the new write. |
| Further writes | Log individual Operations. Independent transactions may interleave. |
| Commit or abort a logged chain | Log End with the decision. Only a committed chain reaches provider Apply. |
| Atomic or atomic redo-only write | Log one Operation with a negative transaction ID. Its LSN is the commit LSN. |

The first write requires a primary transaction and checks the provider ID
and the transaction's own pending deletion, not partition write status.
Registration remains queryable during role changes while the service is
open. Begin and later submissions still check write access, as do registry
mutations. Failure to admit Begin retains the cache. Once Begin succeeds, failure of
the next Operation does not undo it. A per-transaction guard rejects an
overlap, duplicate pending Begin or orphan Operation/End before V1 assigns
an LSN. It releases on rejection or publication, not quorum. Throttling
applies to Begin and Operation; End and Barrier still use the ordinary queue.

For both memory and KTL primaries, the [checkpoint manager](../../crates/libs/fube-txn/src/kernel/checkpoint_manager.rs)
checks pressure before V1 assignment (`CheckpointManager.cpp:882-927`).
The limit is `max(checkpoint_mb, min_log_mb) * throttle_factor` MiB.
Only **above** that limit does a pending checkpoint or head truncation
return `ServiceTooBusy`. Without either, the primary schedules aborts of
old transactions instead of rejecting the write. Independently, more than
300 MiB awaiting flush triggers the native writer-cache throttle. This is
not reserved capacity or a guarantee against physical log exhaustion.

The map links records at admission. The writer takes only the contiguous
prefix, inserting a selected checkpoint at its barrier before draining later
records. A record beyond a gap may finish replication before it can flush.
Like SF `LogManager.h:151-189`, insertion buffers a record without requesting
disk I/O. A flush request captures the current end of the ordered buffer.
Later inserts need another request even if the first flush is still running.
The log manager publishes completed prefixes and enqueues them for dispatch
under the same writer lock. Apply runs outside it. Memory completes inline;
KTL waits for a marker without holding either the ordering or writer lock.
An accepted writer failure remains owned work, not a rejected submission.

### Buffered flush policy

For KTL primaries, ordinary transaction records request a flush when
unrequested physical bytes are **strictly greater** than
`max_record_size_kb * 1024` (`TransactionManager.cpp:438-453`). Bytes
already in flight do not count again. Single-operation Begins, atomic
operations and Ends request group commit instead. An ordered barrier
flushes the contiguous prefix, even when an earlier publication closes
an LSN gap and releases the barrier from the ordering queue. The volatile
writer still flushes inline.

A copy request drives a flush once its required LSN is ordered, even
when the request arrived before publication. It does not need a new group
barrier or a later transaction. Epoch changes, checkpoint frames, backup
capture and lifecycle Information records still request explicit flushes.
Their own physical completions matter even when they share an LSN.
The [hosted cases](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs)
exercise the exact threshold, a paused group commit and process exit
between a marked prefix and a later buffered Begin.

Role retirement fences new submissions and waits for outstanding publication
before appending the final Information record. It then drains accepted work
through processing and disposal. Waiting for quorum before that boundary
could strand operations that still need it for dispatch.

Each primary generation owns its group commit schedule. Like native
`CheckpointManager::ArmGroupCommitCallerHoldsLock`, the first request
captures the current physical flush before posting a worker. Further
requests coalesce without extending the wait. Memory flushes inline and
an idle KTL writer needs no wait. With KTL I/O pending, the next marked
byte advance releases the worker, even if the LSN is unchanged or later
writes are queued. Only failed barrier admission arms a timer: double
the 2 ms base before each retry (4 ms first, capped at 5 seconds).
Successful admission frees the slot before Apply and replication finish.
Processing resets the backoff and, if needed, arms another flush-driven
barrier to advertise newly stable progress on an idle primary. Only the
latest admitted group barrier schedules that follow-up. It must have
advertised the preceding LSN to stop: overlapping barriers can complete
consecutively on the primary while carrying the same older stable LSN
to a secondary waiting to perform a checkpoint.

Primary UpdateEpoch waits for actual publications and ordering gaps, not
for an unassigned LSN named in a request. Check monotonicity, accept a
duplicate epoch, then require tail equality for a new epoch. The local
marker reuses the tail LSN. Like `PerformUpdateEpochAsync`, the callback
requests a flush and waits for that record's processing. Validation errors
go back to V1; a failed flush after admission is latched and reported by
the processor, not returned as a second V1 callback error. Recovery ends
before the initial epoch callback, even though the role is still Unknown.

### Record format

[Transaction IDs](../../crates/libs/fube-txn/src/kernel/identity.rs) use
100 ns clock ticks and a monotonic high-water mark advanced by replay.
[Logical records](../../crates/libs/fube-txn/src/kernel/record.rs) use
little-endian sections: Begin (1), Operation (2), End (3), Barrier (4),
UpdateEpoch (5) and [Backup](#backup-completion-records) (6).
Absent data, zero segments and one empty segment are
distinct. [Named routing](../../crates/libs/fube-txn/src/kernel/named.rs)
appends a 16-byte metadata header or prepends a 12-byte copy header.
Live replication uses V1's assigned LSN; copy preserves the embedded LSN.

### Dispatch, Apply and Unlock

The [dispatcher](../../crates/libs/fube-txn/src/kernel/log_records_dispatcher.rs)
normally groups live flushed records across batches until Barrier,
UpdateEpoch, BeginCheckpoint or Information. It publishes the boundary's
Apply completion before starting a nonempty group. Independent chains can
run concurrently; each chain runs in log order. Visibility advances after
the group drains. A failed flush releases a successful prefix without
inventing a new visibility boundary.

Apply runs for committed work above the copied checkpoint. Each provider
receives the constituent operation's LSN and the decision's commit LSN.
A returned context replaces the original; a null result preserves it.

| | Primary | Secondary |
|---|---|---|
| Completion | Apply may precede quorum. Wait for both, then attempt Unlock even on failure. | Normal replay includes Unlock before the next group. |
| Stable progress | Successful barrier's own LSN after Apply and quorum. | Advertised stable LSN after barrier Apply. |

Unlock takes each context before calling the provider. For live records,
failure stops the traversal and faults the processor without rewriting an already determined
transaction result. **Commit does not dispose the transaction.** Dispose
releases retained name locks and reader registrations. During a role change,
new application work is fenced but Dispose can still unregister readers.
Dropping an observer
or timing out does not cancel accepted work or establish rollback.

Primary history retains the transaction through terminal processing and
successful Dispose, in either order. A disposed transaction may still have
an asynchronous abort in flight. Once both obligations finish, the single
Begin or the entire Begin/Operation/End chain releases its application
owner. The immutable record, transaction ID, creation role and chain links
remain available for stable bookkeeping and copy. Thus retained log history
alone cannot exhaust the 16 live owners before the first checkpoint.

### Atomic operations

`create_atomic_operation` and `create_atomic_redo_operation` return concrete
`Arc<AtomicOperation>` and `Arc<AtomicRedoOperation>` handles, not trait
objects. Both implement `TransactionBase` but not `ITransaction`. Call
`add_operation` once and dispose the handle after completion, including on
error. There is no Commit or Abort step. Both require primary creation and
live write access. They target an existing provider, not registry changes.

The [atomic handles](../../crates/libs/fube-txn/src/transaction.rs) follow
`common/AtomicOperation.cpp:63-118` and `AtomicRedoOperation.cpp:65-120`.
The operation enters Committing before admission. It waits for Apply,
replication and Unlock invocation, then becomes Committed on success.
Dropping the observer does not cancel accepted work. A retriable rejection
does not loop: SF's `TransactionStateMachine::OnAtomicOperationRetry` leaves
the state Committing rather than assigning Active. Other attempted-operation
failures fault the handle. Disposal does not submit an ordinary abort.

`RecordData::Atomic` represents the same OperationLogRecord on KTL, with
no parent and no pending transaction chain. Undo-capable operations include
the nullable undo field; redo-only records omit it entirely. Recovery
restores the absolute transaction ID high-water mark and replays each
uncovered atomic record at its own LSN.

### Change handlers

The [replicator](../../crates/libs/fube-txn/src/replicator.rs) accepts one
transaction handler and one State Manager handler. Registering replaces
the previous handler without replay. Register before Open to observe cold
recovery. Each synchronous call borrows the original source and captures
the handler without holding its registration lock. Unregister does not
drain in-flight callbacks, and a handler can unregister itself.

An ordinary log record retains `Arc<Transaction>` through dispatch.
The State Manager passes `TransactionBase` to the provider and borrows
`ITransaction` for change handlers from that same object. Neither path
requires a downcast or a second lookup by ID. This is
the Rust equivalent of SF's interface casts in `StateManager.cpp:5846`
and `OperationProcessor.cpp:628`. Atomic records receive provider Apply and
Unlock but do not emit ordinary transaction commit notifications.

- **State Manager:** `on_added` and `on_removed` report only roots during
  registry Apply, before Unlock. Duplicate redo is silent. False-progress
  undo reports the inverse change on the retained provider. Recovery sends
  `on_rebuilt` for the active roots of an existing checkpoint after Initialize
  but before provider Open, not when creating the initial empty checkpoint.
  Recovery Add also precedes provider Open. Full copy rebuilds the root
  enumeration at local registry End, before individual provider End callbacks.
  Errors fail the corresponding Apply, recovery or copy operation.
- **Transactions:** `on_transaction_committed` follows the context Unlock
  loop for a single-operation Begin or committed End, once per decision.
  It does not fire for read-only transactions, aborts, undo or failed Unlock.
  A decision in the recovered or copied range can notify even when a
  checkpoint covers its Apply. Like `OperationProcessor.cpp:366-636`, this
  is not a guarantee of successful client Commit. A callback error follows
  the Unlock service-error path without rewriting a live transaction result;
  during recovery it fails Open without reporting a partition fault.

## Replica lifecycle and promotion

Open, ChangeRole, Close and Abort enter V1 first. A lower failure skips the
corresponding upper action. Failed upper Open aborts V1; failed upper role
change fences admission and reports a fault. Data loss reports whether state
actually changed. Close and Abort retain ownership until cleanup finishes.

- **Idle to active:** keep the stream generation and wait for copy, not
  replication end. Publish the logging role before the provider callbacks,
  keeping application access fenced. Pause the next transaction group while
  changing provider roles. Wait for the previous group's boundary Apply, not quorum.
- **Promotion:** drain both streams and quiesce processing. The
  [primary election](../../crates/libs/fube-txn/src/kernel/primary_election.rs)
  starts reconciliation before provider role callbacks, without blocking
  role completion. Abort inherited chains with their original IDs. With no
  chains, attempt a barrier even without a client write. A racing first write
  shares establishment and waits for barrier admission, not processing.
- **Demotion:** cancel election retries, drain accepted work and flush a
  local `PrimarySwap` information record. V1 transfers the queue with copy
  already complete. Start a fresh secondary generation with dispatch paused
  during provider role callbacks. An old stream cannot publish into the new role.

For a live KTL role change, quiesce **logical** work without cancelling or
waiting for an ordinary physical checkpoint (`LoggingReplicatorImpl.cpp:871-918,
1434-1555`). The demoted replica keeps its writer and may finish Perform and
publish End and Complete after PrimarySwap. A secondary's prepared checkpoint
may need the new primary's election barrier to become stable. Waiting for it
before promotion would block that barrier. Close and Role None still stop
checkpoint work. The volatile profile retains its existing maintenance drain.

The [persisted tests](FubeStore.md#verification-and-limits) exercise a planned
three-member swap and a primary process exit. The onebox workloads also run
the [planned swap](#persisted-primary-swap) and [primary loss](#persisted-primary-loss)
under native SF. In both cases RAP supplies
the new epoch, roles and memberships. V2 does not select a winner or trigger
automatic recovery. After loss, the surviving quorum must reconcile inherited
transaction chains; the old primary rejoins via standby and Idle Build.

If an inherited End was admitted but its processing fails, Rust stops that
worker rather than resubmitting an End for a chain already removed from the
map. SF's source retries failed End calls while eligible.

## Provider ownership

`TransactionBase::AddLockContext` is independent of write admission: primary
and secondary transactions can both register disposal work. TStore registers
its lock context directly on the supplied transaction (`Store.h:378-395`,
`TransactionBase.cpp:243-247`). The caller must use the transaction with the
replica that issued it. Neither session binding nor registry write entry
looks up the issuing transaction manager.

As in SF `StateManager.h:18-32`, one `StateManager` implements
`IStateProviderMap`, `ITransactionStateManager` and `IStateProviderManager`.
The public transactional replicator creates transactions with a weak
reference to itself as `ITransactionManager`. Only controlled tests use
the logging component as a substitute transaction manager.
The public replicator sends registration, cached-operation cleanup and
ordinary Begin/Add directly to it. State Manager checks write access and
wraps operations with the provider ID before transaction admission.
Logging uses the same instance for Apply, Unlock, checkpoints and copy.
The reverse link to logging is weak and bound once, not replaced on each
role change. Standalone recovery needs no logging binding.

The State Manager passes `Weak<dyn ITransactionalReplicator>` to Initialize.
Transactions refer back to the same instance through `Weak<dyn ITransactionManager>`.
Neither reference keeps a closed replica alive. Apply selects
primary, secondary or recovery insertion by context, not by how the
replica opened. Recovery opens without assigning a role; a later secondary
insert must still receive its normal role callbacks. Persisted providers
receive an existing per-ID work directory at Initialize.

State Manager calls its own Apply, Unlock, checkpoint and copy methods
directly for the reserved provider ID. Substitute registry and local
callbacks exist only in controlled tests. Hosted replay belongs to logging,
not State Manager Open. Standalone recovery replays provider operations
without notifying an unrelated live replica.
The metadata manager owns the live provider ID index, pending and deleted rows,
child staging and name locks. The separate list of successful
Opens determines which providers still need Close or Abort.

Provider names follow `StateManager.cpp:4622-4668` and the scheme-bearing
subset of KTL's `kuri.cpp`, not a general URL parser. The scheme is required
but a path is not. Paths use KUri's ASCII character set; queries and fragments
need not be standard parameter lists. An explicit port is an unsigned 32-bit
decimal number. Names retain their original spelling, including case and
percent escapes. Only the exact `fabric:/StateManager` name is reserved.
The same checks apply to registration, lookup, replay, Full copy and recovered
checkpoint rows. The Rust wire format also excludes embedded NULs.

A newly admitted GetOrAdd is not a commit.
Get hides transient creates but still finds transient deletes. Primary
name locks survive until Dispose. Secondary inserts and deletes retain their
name lock through Unlock. A duplicate replay matches the original operation
or commit LSN and returns no context without rewriting the stored LSN.

Initialize children before parents. For an incoming provider tree, complete
the parent's Open before opening its children. Ordinary insert replay
publishes only after Recover and ChangeRole succeed;
failure after Open closes the provider immediately, with Abort as fallback.
Full copy instead tracks each Open before recovery for terminal cleanup.
Physical deletion waits for the [provider retirement frontier](#provider-retirement).
Role None demotes active and then retained deleted providers before removing
state from both sets. RemovingState is the final log record: subsequent
Close or Abort still cleans up providers but must not append Closed.

For aggregate callbacks, State Manager selects the providers and the API
dispatcher starts the whole stage, drains it and returns the first error
in provider order, not completion order. Prepare is synchronous and stops
at the first failure. During checkpoint recovery, Open includes active and
retained deleted providers, with active errors taking precedence. A failed
Open aborts only successful peers, exactly once. After all Opens succeed,
only active providers participate in any required Complete and then Recover.
Each stage finishes before the next starts (`StateManager.cpp:3021-3058,3160-3210`,
`ApiDispatcher.cpp:324-630`).

## Checkpoints, truncation and copy

The [logging checkpoint manager](../../crates/libs/fube-txn/src/kernel/checkpoint_manager.rs)
owns barrier selection, the in-progress checkpoint, cancellation and retirement
for both log types. It measures bytes since the last completed BeginCheckpoint.
Past the interval, pending transactions older than half an interval defer
the checkpoint. Only the primary requests their aborts through ordinary
transaction processing. As in `CheckpointManager.cpp:1763-1781`, the abort
work item retains the selected Begin records and uses their transactions
after leaving checkpoint selection. Inherited chains reconcile separately
during promotion. A secondary waits for the replicated End. Neither
path removes the pending chain just to make room for a checkpoint.
[Prepare](../../crates/libs/fube-txn/src/kernel/checkpoint.rs)
runs in order. After stability permits Apply, Perform and Complete each
start all eligible provider callbacks and wait for all, preserving the first
error in provider order. EndCheckpoint precedes provider Complete;
CompleteCheckpoint follows success.

The [State Manager checkpoint manager](../../crates/libs/fube-txn/src/kernel/state_manager/checkpoint_manager.rs)
owns the frozen provider list, the copy snapshot and the registry file binding.
Prepare pairs each active or soft-deleted metadata row with its provider.
Only active providers receive callbacks. After all provider Performs succeed,
the manager publishes those pairs together under the copy lock, then writes
the temporary registry file, as in `statemanager/CheckpointManager.cpp:153-218`.
A failed file write leaves the in-memory snapshot in place but cannot advance
EndCheckpoint or authorize Complete. Full copy holds a shared lock while
capturing the registry and provider streams from the same snapshot.

Truncation selects the newest eligible flushed index before the checkpoint's
earliest pending Begin, or before BeginCheckpoint if none. Allocation
failure leaves the logical head unchanged. Reclaiming physical history
requires successful TruncateHead flush, stability covering that record and
release of all earlier readers.

### Periodic checkpoint and truncation

Set `TransactionalReplicatorSettings.log.truncation_interval` before creating
the replica. Like SF `TruncationInterval`, it defaults to `Duration::ZERO`
(disabled). Both volatile and KTL replicas accept intervals from 1 ms through
`u32::MAX` milliseconds. Size-based maintenance remains active.

The [timer](../../crates/libs/fube-txn/src/kernel/checkpoint_manager/periodic.rs)
requests a checkpoint at the next barrier. Only a primary requests group
commit, so an idle primary can make progress without a client write.
A secondary waits for replication. A tick cannot replace an active checkpoint
or advance stability. Stopping checkpoint work cancels and drains the timer.

A periodic checkpoint bypasses the byte threshold and retains any spanning
transaction. After Complete, the next head selection ignores the minimum trim
and retained size, but still requires a newer flushed index before the replay
anchor. If none exists the head stays put and another interval can run.
Stability, reader pins and the KTL marker still govern physical reclamation.

BeginCheckpoint records carry both periodic timestamps in native 100 ns ticks.
TruncateHead updates the truncation timestamp only for a periodic trim.
Recovery uses the selected BeginCheckpoint and the newest retained truncation
time. If the checkpoint time is newer, head selection resumes even if the
timer is now disabled. Otherwise the timer waits only the remaining interval.

### Copy stages

Volatile V2 opts into copy through the latest assigned LSN. KTL-backed V2
uses V1's committed horizon and persisted [copy context](FubeData.md#copy-horizon-and-build-completion).
One `CopyStream`
negotiates the target context on the first GetNext. Under the checkpoint
consistency lock, the log manager selects and pins a [log range](../../crates/libs/fube-txn/src/kernel/log_manager/log_records.rs).
The stream releases the lock before capturing provider streams. A pending
read retains the cursor even if its observer is dropped. EOS, failure or
final disposal releases the range. The secondary drains copy before live replication.
[Full copy](../../crates/libs/fube-txn/src/kernel/copy_codec.rs)
has three stages:

1. **State (3):** send registry metadata before active provider streams.
   An absent stream is valid. Empty data is not end-of-stream. Only providers
   that began installation receive End; interrupted state transfer does not
   manufacture End. Stream disposal is separate from end-of-stream.
2. **Progress (4):** retain this operation through successful state End, log
   setup and any first checkpoint initiation before acknowledging it.
3. **Log (7):** preflight the entire batch. Reject gaps; skip overlapping
   ordinary records but process UpdateEpoch at the tail. Finish the first
   checkpoint at the required copy horizon, which may exceed the original
   request. Build completion alone does not establish upper readiness.

KTL copy batches flush at the byte threshold, barriers, epochs, the first
checkpoint's start and completion positions and the end of each packet.
A copied packet is acknowledged once all required results settle, even
on failure. A failed live flush is **not** acknowledged. By default live
ACK does not require transaction commit or Apply. The volatile writer
settles contiguous flushes inline.

### Copy log batching

`TransactionalReplicatorSettings.log.copy_batch_size_kb` sets the source's
`CopyBatchSizeInKb` before replica creation. The default is 64 KiB. Zero or
a threshold above V1's `operation_bytes` sends one logical record per log
packet. The setting applies to volatile and KTL log copy, not provider state
or live replication.

As in `CopyStream.cpp:407-465,589-599`, the source includes the whole record
that takes the serialized logical data **above** the threshold. Exactly at
the threshold, another record can still fit. V1's byte and segment limits
are hard caps and include the four-byte stage trailer. A record that fits
only in a fresh packet starts the next one. KTL packets can span several
physical reads without passing the selected copy horizon.

### Sequential log read-ahead

Set `TransactionalReplicatorSettings.log.read_ahead_cache_size_kb` before
replica creation. SF `ReadAheadCacheSizeInKb` defaults to 1024 KiB. Zero
disables read-ahead, and the byte count saturates at `i32::MAX`
(`LogManager.cpp:922-937`). The setting does not change volatile logs,
copy packet sizes, secondary operation queues or flush thresholds.

Forward recovery scans use the configured buffer. Point reads and reverse
scans, including false-progress undo, read individual frames. Each KTL copy
or backup cursor keeps its own [byte window](../../crates/libs/fube-txn/src/storage/reader.rs)
across packets and decodes records on demand. Reads stop at the pinned
marked end, even if later writes have flushed. A frame larger than the
window is read in full; a partial trailing frame starts the next read.
With read-ahead disabled, each live read returns exactly one frame.

### Secondary commit Apply acknowledgment

`TransactionalReplicatorSettings.log.enable_secondary_commit_apply_acknowledgement`
corresponds to SF `EnableSecondaryCommitApplyAcknowledgement`. The default
is `false`. Set it before creating the replica. It applies to both volatile
and KTL storage.

When enabled, a successful flush of a single-operation Begin, committed
End or atomic Operation (including redo-only) is followed by a wait for
provider Apply. Nonterminal transaction records and aborted Ends still
require only the flush. An Apply failure faults the replica: live
replication withholds that ACK, while copy acknowledges the packet after
settlement and fails the drain. The wait is for Apply, not Unlock or quorum.

The primary can fail before sending the next Barrier. To avoid waiting
forever, each commit also ends a live dispatch group on either role.
The dispatcher processes preceding chains, then runs normal transaction
Apply on the commit itself. It fences version registration without
inventing a replicated Barrier or advancing stable progress. Recovery
keeps its original grouping. See OpenSF `LogRecord.cpp:127-147,390-416`,
`OperationProcessor.cpp:169-215` and `SecondaryDrainManager.cpp:713-778,908-964`.

Live replication keeps reading while commit Apply is pending, with at
most eight deferred commit ACKs. A later noncommit can acknowledge its
flush independently. The drain settles outstanding commit waits before
finishing replication. [Hosted cases](../../crates/libs/fube-txn/src/kernel/replica_lifecycle_tests.rs)
exercise quorum, version registration and failure on both streams.
[KTL traces](../../crates/libs/fube-txn/src/kernel/trace_tests/durable.rs)
cover continued reads, atomic commits, abort and EOS.

## Standalone physical log

[`fube_txn::storage`](../../crates/libs/fube-txn/src/storage.rs) writes and
reads V2 frames over [KTL logical streams](FubeLog.md). It is independent of
the service runtime. Run it off the service reactor. Use the container and
stream UUIDs consistently across opens.

```rust
use fube_log::{Geometry, RvdContainer, RvdWriter};
use fube_txn::{storage::{PhysicalLogReader, PhysicalLogWriter, RecordData}, Result};
use std::path::Path;
use uuid::Uuid;

fn example(path: &Path, log_id: Uuid, stream_id: Uuid) -> Result<()> {
    let mut file = RvdWriter::create_sparse(path, log_id, "V2", 256 << 20, Geometry::default())?;
    let mut writer = PhysicalLogWriter::create(&mut file, stream_id)?;
    let barrier = writer.append(RecordData::Barrier(1))?;
    let end = writer.flush()?;
    drop(file);

    let log = RvdContainer::open(path, log_id)?;
    let recovered = log.recover_physical_log()?.expect("marked bootstrap");
    let reader = PhysicalLogReader::new(log.open_logical_stream(&recovered.directory, stream_id)?);
    reader.validate()?;
    assert_eq!(reader.read_previous(end)?, Some(barrier));
    Ok(())
}
```

`create` writes Indexing, UpdateEpoch, BeginCheckpoint, Barrier, EndCheckpoint
and CompleteCheckpoint at the first marker, then marks Recovered separately.
The resulting seven frames occupy 700 bytes. The memory log and standalone
writer share the [physical frame codec](../../crates/libs/fube-txn/src/storage/codec.rs).
V2 byte positions are offsets in the logical stream, **not** RVD physical
addresses or ASNs. Every frame advances its PSN. Transaction records,
barriers and backup markers advance the LSN; UpdateEpoch and physical records reuse it.
`append` returns the assigned record, not a commit receipt. `flush` returns
the exclusive **byte** boundary of the marked batch. Dropping does not flush.
An admitted I/O failure is uncertain and fences that writer.

`read_at` and `read_previous` check the leading and trailing little-endian
length words, bounded inherited sections, nullable segmented operation data
and backward offsets. The reader returns absolute positions. `records()`
scans forward with bounded read-ahead. `validate()` additionally checks the
sequence and link history, including transaction parents, the earliest
pending Begin and the checkpoint and truncation anchors. Inspecting a log
does not advance the process transaction-ID generator.

For continuation, use `RvdWriter::resume` followed by
`PhysicalLogWriter::resume(&mut file, stream_id)`. V2 validates the marked
history while holding the KTL writer lock. It reconstructs physical links,
open transaction positions and checkpoint stages, not service transactions
or provider objects. An EndCheckpoint without CompleteCheckpoint remains
pending; the writer never claims to have published provider state. A
RemovingState history cannot resume. A TruncateHead record advances the V2
head identity, not the KTL storage boundary. After KTL head truncation the
first retained frame must be an index at or before the current V2 head.
Superseded checkpoints and intermediate heads can refer to retired bytes;
the current index and the entire replay range must still be present.

### Asynchronous local submission

[`AsyncPhysicalLogWriter`](../../crates/libs/fube-txn/src/storage/writer/asynchronous.rs)
takes ownership of an already opened `RvdWriter`. `create` and `resume`
bootstrap or validate the stream on a dedicated thread. Container creation
and `RvdWriter::resume` themselves are still blocking. This is a standalone
local writer, not a persisted replica or a quorum receipt.

```rust
use fube_txn::{storage::{AsyncPhysicalLogWriter, RecordData}, Result};

async fn append(file: fube_log::RvdWriter, id: uuid::Uuid) -> Result<fube_log::RvdWriter> {
    let mut writer = AsyncPhysicalLogWriter::create(file, id).await?;
    let (record, flushed) = writer.submit(RecordData::Barrier(1))?;
    assert!(flushed.await? >= record.next_position);
    writer.close().await
}
```

`submit` validates and encodes a frame in order, without disk I/O. The
worker collects up to eight frames per marked flush, with room for eight
more queued frames. A full queue rejects admission without advancing the
LSN, PSN or byte position. Like SF `PhysicalLogWriter.cpp:349-496,558-823`,
pending records can share the next marker. A successful receipt gives the
exclusive byte position of that marker, **not** necessarily the end of the
individual frame. Dropping a receipt cannot cancel an accepted write.

`close` drains accepted work and returns the container on success. Dropping
the writer also drains but does not wait. An I/O failure fences admission,
fails the group and queued receipts with the first uncertain error, and
fails `close`. Reopen the log to establish the recoverable prefix.

### Durable tail truncation

`PhysicalLogWriter::truncate_tail(&mut file, stream_id, target_lsn)` cuts a
quiescent stream and returns a writer at the new tail. For asynchronous
writers, first drain the old writer with `close`, then pass its still-locked
container to `AsyncPhysicalLogWriter::truncate_tail(file, stream_id, target_lsn)`.
These are **storage operations only**. Callers must exclude readers and undo
discarded provider changes first. [Secondary Build](#durable-secondary-build)
coordinates both steps for reopened replicas.

Like `TruncateTailManager.cpp:82-138,537-789`, the writer walks backwards
to the last frame at the target LSN, preserving same-LSN epoch and physical
records. Before writing, it validates the marked history and reconstructs
the retained PSN, backward links, pending transactions and indices. The
target must be below the tail, at or above the stable and completed checkpoint
LSNs, and cannot undo a stable head or require reclaimed bytes. An incomplete
checkpoint publication or terminal RemovingState prevents truncation.

The two writes follow SF order, **not** an atomic replacement. KTL first
marks the byte cut. V2 then reissues displaced EndCheckpoint and
CompleteCheckpoint records, appends the physical TruncateTail record
(type 11, empty final section) and marks the batch. TruncateTail is not
replicated or replayed as provider data. An interruption between writes can
leave only the shorter prefix. Recovery does not invent a missing checkpoint
or silently pair an older checkpoint with newer State Manager metadata.

The [internal idle-secondary rollback](../../crates/libs/fube-txn/src/kernel/logging_replicator/truncate_tail.rs)
requires settled dispatch, no active checkpoint and no pinned readers.
It preflights the cut under the same exclusive container lock, then walks
discarded decisions newest first. A single Begin undoes itself. A committed
End follows its physical parent links back through the Begin, including
operations before the cut or checkpoint. Aborted and pending transactions
do not drive undo. `SecondaryFalseProgress` receives the original metadata,
undo buffers, operation LSN and commit LSN. Unlock follows the same reverse
order after the last Apply for that commit. A callback failure drains returned
contexts, faults the replica and leaves the marked log uncut; the provider
may already have changed and must be recovered before reuse.

Undoing a registry insert retains the provider as stale. Undoing a delete
restores the same instance and changes its role to IdleSecondary without
resetting its contents. After the marked cut, V2 rebuilds pending chains and
the progress vector from the retained log, not by replaying providers again.
The tail, stable LSN, visibility and read-consistency boundary move to the
target. The checkpoint and stream identity are unchanged. Providers must
support the undo callbacks, including [TStore's metadata-only undo](FubeStore.md#false-progress-undo).

### Durable kernel dispatch

The [internal durable drain](../../crates/libs/fube-txn/src/kernel/log_manager/durable.rs)
connects this writer to the ordinary V2 transaction map, dispatcher and
operation processor. One task takes bounded batches from the ordered log.
It checks each assigned LSN before submitting the frame, waits for disk
outside the ordering lock, then publishes each marked group in order.
Later flush requests extend the requested prefix without starting another
drain. An epoch or Information record can share an LSN with a transaction;
its own byte receipt still gates dispatch.

Admission measures the marked byte end plus buffered and pending flush
bytes, relative to the logical head. Requesting a flush transfers buffered
bytes to pending; a marker retires those bytes as it advances the end.
Neither writer handoff nor an outstanding receipt hides the backlog.
Each Begin retains its physical position once assigned, including during
recovery. An unpositioned Begin cannot qualify for an old-transaction abort.

As in `LoggingReplicatorImpl.cpp:1279-1339`, a failed group reports the
log error before settling flush waiters and dispatching failures. The
drain also fails accepted records waiting for a later group, since the
failed marker cancels that group's barrier. Earlier marked groups keep
their success. Primary transactions still require Apply
and quorum before Unlock and caller completion. Secondary flush progress
can precede Apply. Closed releases the writer. RemovingState drains the
writer and retains its exclusive container lock until deletion or Close.

The memory log has byte positions at append. The durable drain instead
stops at a threshold-crossing barrier and invokes the same checkpoint
manager after the barrier is marked, before submitting later writes.
If a later End has already changed the transaction map, the drain defers
selection rather than recording a stale replay boundary.
The snapshot records the progress vector and earliest pending transaction.
The shared checkpoint coordinator fences dispatch through Prepare and waits
for stability before Perform. Provider files and the frozen registry rows
are staged before the writer marks EndCheckpoint. Only then may providers
complete and the registry replace `StateManager.cpt`. The writer marks
CompleteCheckpoint last. Later writes can flush during provider callbacks.

Between marked batches, the durable drain writes an Indexing record when
the byte interval has elapsed. It uses the same head-selection policy as
the memory log: choose the newest flushed index strictly before the last
completed checkpoint's replay start, subject to both the minimum retained
size and the minimum amount to reclaim. A later commit does not move the
checkpoint's replay start. The progress vector survives retirement of the
original UpdateEpoch records.

The marked TruncateHead changes the V2 head, not the KTL storage boundary.
The primary requests group commit if stability does not yet cover that
record's LSN. A pending marker, insufficient stability or a reader pinned
before the selected head keeps truncation in progress for admission.
Once eligible, truncation no longer throttles the next write: the drain
needs a nonempty batch to publish the head through
[KTL](FubeLog.md). After its marker succeeds, processed activities before
the new head can be released. The standalone writer never initiates this
policy on its own.

The [kernel tests](../../crates/libs/fube-txn/src/kernel/trace_tests/durable.rs)
start at the marked bootstrap with controlled lower admission, a real KTL
file and a real registry checkpoint. They verify that a terminal boundary
can abort an unstable prepare, a registry staging failure leaves the previous
durable checkpoint authoritative, and provider completion failure leaves
the marked End for restart. Once Perform starts, the caller must drain
the checkpoint before closing. The tests also advance the retained head
beyond a 6 MiB ring, reopen, replay and continue writing.

### Provider retirement

After provider Complete and registry publication, but before logging
CompleteCheckpoint, State Manager checks deleted and stale providers.
The safe LSN is the minimum of two bounds
(`LoggingReplicatorImpl.cpp:1662`, `ReplicatedLogManager.cpp:714`):

- The marked checkpoint's earliest pending transaction Begin, or its
  BeginCheckpoint if there is no pending transaction.
- The lowest tail LSN recorded when a still-pinned Full-copy range was
  first acquired. This is **not** the LSN where replay starts. Readers at
  the same position retain the original bound until the last one releases
  it. Partial readers pin log bytes, not provider state.

Only a deletion LSN **strictly below** that minimum is eligible. For a
stale provider with no deletion LSN, use its creation LSN instead. Cleanup
is sequential: Role None, RemoveState, Close (Abort on failure), then release
the object and its copy metadata and try to delete its ID directory.
A failed Role None or RemoveState faults the checkpoint and leaves the
object tracked (`StateManager.cpp:5301-5425`).

Cleanup does not rewrite the published registry. A restart can therefore
open a deleted provider again without recovering its checkpoint. A later
checkpoint omits retired rows. Hosted recovery removes unreferenced
provider-ID directories from the locked replica folder before redo,
including leftovers from interrupted copies. It skips noncanonical names
and does not follow directory symlinks. [Durable registry tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs)
exercise both bounds, callback failure and restart.

### Durable secondary Build

A persisted service can open a new idle secondary with `RuntimeStorage::Ktl(OpenMode::New)`.
An existing replica first [reopens in standby](RustStatefulRuntime.md#persisted-open-and-standby).
An Idle `ReplicaOpen` then starts a new drain on the recovered objects.
The primary uses ordinary V1 Build. The target drains copy before replication
and keeps application access fenced until the ActiveSecondary transition
waits for copy and provider role callbacks. Each live ACK waits for the
corresponding KTL flush and optionally [commit Apply](#secondary-commit-apply-acknowledgment).
Only a live replication barrier
checks maintenance pressure before ACK, never a copy batch. After the
first completed checkpoint, the secondary counts marked, pending-flush
and buffered bytes from the current logical head, just like the primary.
Strictly above the throttle threshold it selects the pending checkpoint
first, otherwise a pending head truncation. An unstable selection never
blocks the pump: the next barrier may be needed for stability. A stable
checkpoint waits for processing; a stable KTL truncation waits for its
marker and earlier readers, not the next write that reclaims space
(`LogTruncationManager.cpp:106-165`, `SecondaryDrainManager.cpp:1100-1145`).

The [secondary drain](../../crates/libs/fube-txn/src/kernel/secondary_drain_manager.rs)
buffers ready operations up to one physical writer batch (eight records)
or the [byte threshold](#buffered-flush-policy). If the next read is
pending, it flushes the accepted prefix and services ACKs while keeping
that same read alive (`SecondaryDrainManager.cpp:803-863`). Barriers,
duplicates and EOS also drain the prefix. A malformed next operation
cannot strand earlier accepted writes. Unlike SF's independent ACK tasks,
Fube bounds the flush batch and deferred commit ACKs separately.

The KTL source reports the marked progress vector, logical head epoch and
LSN, and flushed tail. It requires a real target context; only volatile
copy synthesizes an empty target. The [copy stream](../../crates/libs/fube-txn/src/kernel/copy_stream.rs)
uses the shared progress-vector comparison. Equal histories need no copy.
For a lagging target on a shared history, Partial copy pins the latest
available index strictly before the shared LSN, or the retained head, through
the selected marked end. It skips covered operations, including entire disk
read batches, but includes epoch changes at the shared LSN. The receiver
checks those epochs against the recovered progress vector and continues its
existing writer. Neither None nor Partial replaces the log or recopies providers.

If the target advanced beyond the source's branch point, or made progress
in an epoch unknown to the source, the source normally selects FalseProgress.
The KTL target advertises its last redo-only atomic LSN in CopyContext.
If that LSN is strictly above the proposed cut, the source selects Full
instead (`CopyModeResult.cpp:75-94`). The target also rejects such a cut
before undoing any later operations. An undo-capable atomic record uses
its own metadata, undo data and commit LSN during rollback.

FalseProgress pins
the same range as Partial, starting at the earlier branch point. The native
version-1 header uses stage **5**, followed by a separate operation containing
the source starting LSN (little-endian i64) and a four-byte stage-5 trailer
(`CopyStream.cpp:284-294,353-405`). Only a reopened KTL idle secondary accepts
this header. It checks the packet shape and that the LSN is below its tail,
then acknowledges the packet **before** [undo and truncation](#durable-tail-truncation).
This ACK is not evidence that rollback succeeded. The receiver waits for the
marked cut before reading any stage-7 suffix, including same-LSN epochs, or
EOS. It marks CopyFinished even when there is no replacement suffix. A failed
rollback prevents activation and requires recovery.

A fresh target (initial progress vector and tail LSN 1) can also use Partial.
If the source has truncated the required history, comparison selects Full
for both new and reopened idle secondaries. A [live demotion](#replica-lifecycle-and-promotion)
is not a Build and does not replace the log or provider instances.

On a reopened target, State Manager marks active and deleted providers stale
and clears the old name locks (`StateManager.cpp:3592-3900`). An incoming
active row with a matching provider ID and identity reuses the open object
and begins state transfer without another Open or Recover. Its creation and
deletion LSNs come from the incoming history. A different ID at the same URI
does not inherit the previous binding. Providers absent from the snapshot
remain tracked for cleanup but do not enter the new checkpoint.

For Full copy, the source pins the last completed checkpoint's replay
position and captures the marked byte end under the log lock. A transaction
spanning the checkpoint moves the first byte back to its Begin and the
starting LSN to one before that Begin (`CheckpointManager.cpp:544-710`).
Recovery restores the checkpoint's own vector, stable boundary and provider
registry separately from later epoch updates and registry redo. The stream
sends provider state, progress metadata and logical records in that order.
It skips physical-only frames and includes UpdateEpoch at the starting LSN.

Up to 16 readers may retain ranges. The writer thread serves bounded reads
between marked writes through a separate eight-slot queue, without consuming
write admission slots. A reader can defer KTL reclamation past its start,
but does not block logical head selection or wait for a new checkpoint.
EOS, disposal or dropping the stream releases the pin. The next eligible
marked write can publish the deferred head. Reader handles do not keep the
writer open after Close.

The [restart tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs)
exercise the source directly, including spanning transactions, multi-batch
copy and later writes. This is not a hosted secondary Build or failover test.

### Durable Full-copy log replacement

The internal secondary drain creates a new stream under the `_Copy` alias using the
starting epoch and LSN from copy progress, not the normal six-frame bootstrap.
It marks just the initial Indexing record, then uses the ordinary writer and
dispatcher. The original container stays locked. The new log cannot serve as
a copy source or reclaim history before its first checkpoint completes.

At the copied checkpoint LSN the drain starts Prepare and Perform. At the
copy horizon it waits for Perform and the marked EndCheckpoint. Under the
checkpoint consistency lock, the [log manager](../../crates/libs/fube-txn/src/kernel/log_manager/files.rs)
drains and closes the writer, verifies the checkpoint and tail, and follows
`KLogManager::RenameCopyLogAtomicallyAsync`:

1. Delete the stream registered under `_Backup`, if any.
2. Assign `_Backup` to the current stream ID.
3. Assign the base alias to the `_Copy` stream ID, then resume the writer.

The [KTL catalog](FubeLog.md#persistent-stream-aliases) syncs each change;
neither dedicated file moves. Only then do providers and the State
Manager publish their staged checkpoints and mark CompleteCheckpoint.
Replacement starts a new position and LSN history; the old registry and
provider files can have higher LSNs. The staged registry must match the
new Begin exactly. On restart, a marked EndCheckpoint with no previous
linked physical record and no matching CompleteCheckpoint identifies
interrupted first-checkpoint publication.

Existing opens the current alias if present. If it is missing, it restores
a validated backup, **never** the staged copy. A corrupt current is an error,
not permission to roll back. After promotion, a missing CompleteCheckpoint
triggers ordinary interrupted publication recovery. The locked dedicated
files must match both catalog IDs and their recorded paths before publication.
The previous log stays on disk until another replacement or Role None.

Controlled tests cover nonzero starts, an epoch change, a spanning commit
and restart. Process-exit tests cover the first index, staged End, both
alias moves and registry publication. The [public TStore tests](FubeStore.md#verification-and-limits)
exercise fresh Build, standby rejoin and live replication through the in-process RAP host.

### Local KTL primary

`TransactionalReplicatorSettings` replaces `VolatileRuntimeSettings`.
The default `storage` is `RuntimeStorage::Memory(8 * 1024 * 1024)`;
pass a different byte budget to `Memory` instead of setting `memory_bytes`.
For a persisted service, use the mode supplied to the replica's Open
instead of calling `validate_volatile`. Pass these settings to the same `create` call:

```rust,ignore
use fube_txn::{RuntimeStorage, TransactionalReplicatorSettings};

let settings = TransactionalReplicatorSettings {
    work_folder: activation.work_directory.clone().into(),
    storage: RuntimeStorage::Ktl(mode),
    ..Default::default()
};
```

On restart [RAP reopens the replica](RustStatefulRuntime.md#persisted-open-and-standby)
with `OpenMode::Existing`. Use the same
application work directory, partition, replica ID and provider factory.
Do not infer intent from the presence of files. `OpenMode::Invalid` is rejected
at construction. Providers see persistence via `get_has_persisted_state()`.

The [transactional replicator](../../crates/libs/fube-txn/src/kernel/transactional_replicator.rs)
constructs its State Manager, logging replicator and V1 adapter before
Open. New requires an existing work directory and no directory or log
for this replica. It registers `Log_<partition>_<replica>` in the shared
catalog and creates a GUID-named `.SFLog` and its `:MBInfo` sidecar. The
stream UUID is the dedicated container ID. The default 200 GiB logical
stream gets a 250 GiB **sparse** ring including KTL's 25% overhead, with
1 MiB maximum records and 4 KiB of stream metadata. This is address space,
not an upfront disk reservation. Bootstrap marks the initial six frames.
Existing resolves the alias and validates the dedicated identity under
the exclusive lock. It never falls back to New.
Other replicas can share the work directory. Both modes run discovery
and replay on a blocking worker during composite Open, after lower Open but
before the initial V1 progress query. Neither replaces the replicator returned at
construction nor opens recovered providers a second time.

As in `TransactionalReplicator.cpp:257-335`, the transactional replicator
coordinates log discovery, State Manager Open and recovery. It keeps the KTL
container locked throughout. The [logging replicator](../../crates/libs/fube-txn/src/kernel/logging_replicator/recovery.rs)
restores the epoch, progress vector, tail, stable frontier and transaction
ID high-water mark before opening providers. The State Manager restores its
registry, opens providers and completes and recovers their checkpoints.
Only then does logging rebuild transaction links and process enlisted
decisions in one forward pass, without submitting old records as new writes.
The resumed writer retains pending Begin positions
for the next checkpoint. A selected but not yet reclaimed head still waits
for stability and a marker.

Providers initialize against the same transactional replicator during recovery.
They share its registry, transaction manager and version manager. Hosted
recovery uses the same mapped Begin, Operation and End objects for
[Apply, Unlock and notification](../../crates/libs/fube-txn/src/kernel/operation_processor.rs)
as live processing. A covered decision can notify without assigning a
commit LSN; an End whose Begin precedes the replay range is not enlisted.
Hosted recovery uses the same transaction-chain dispatcher as live processing.
It queues enlisted decisions, not copies of their constituent operations.
Barrier, UpdateEpoch, BeginCheckpoint and Information each drain the preceding
group. The end of the marked log drains the final group even without a trailing
barrier. Rust dispatches at each boundary rather than coalescing multiple groups
into SF's 1,024-record recovery submissions (`RecoveryManager.cpp:450-537`).
Independent transactions can finish out of commit order. Each transaction
applies its own operations in order and checks for incomplete provider trees
under its own name locks before Unlock. A sibling may still be adding children.

Replay does not publish live visibility barriers or advance the restored
frontiers. A callback error latches the first service error without reporting
a partition fault. Recovery drains started chains and all returned contexts
even when Apply or Unlock fails, then fails Open before starting the next
group. Only after success does hosted Open mark a missing CompleteCheckpoint
and append Recovered. A provider failure aborts opened objects and leaves the
log available for retry. RemovingState is not reopened for writes.

The replicator starts in Unknown with application access fenced. Provider callbacks
can use version APIs during recovery. V1 reads the recovered tail through
its normal state-provider callback and assigns the next LSN on promotion.
If the recovered tail exceeds the last progress-vector entry's LSN, a new
epoch must first record that tail. As in `BecomePrimaryAsync`, retaining
Primary without this reconfiguration is unsupported; Fube rejects promotion
rather than asserting.
The State Manager tracks every successful provider Open through Close or
Abort, including providers opened before a recovery failure. Hosted recovery
needs no separate provider session. Terminal cleanup releases the writer and
registry directory lock even if a caller retains the closed replicator.

The [restart tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs)
use the in-process RAP host and real V1 primary to verify registry writes
across restarts, interrupted publication, inherited abort and retry after
failed provider recovery. Controlled kernel tests also continue a pending
chain on a secondary. The [TStore process-exit test](FubeStore.md#verification-and-limits)
uses public construction, standby reopen and RAP promotion. A fresh secondary
can recover as a standby after either log-only copy or [persisted checkpoint
transfer](FubeStore.md#persisted-checkpoint-transfer), then promote with a
new epoch. This restart path is separate from a live primary swap.

### Hosted KTL staging

`RuntimeStorage::Ktl(mode)` uses [shared and dedicated writes](FubeLog.md#shared-and-dedicated-writes)
for new logs. The Linux default follows OpenSF `LogManager.cpp:298-304`
and `LogManagerHandle.cpp:16-105,470-489,514-541`: the in-process logger
maps the default application shared-log ID to a **per-replica** staging
file in the work directory, not the Windows kernel driver's node-wide log.
Fube names it `<partition>_<replica>.stlog`, uses the partition UUID as
its stable container ID and allocates a sparse 256 MiB ring with 256 slots.
OpenSF creates a nonsparse staging file with a generated ID. The current,
copy and backup histories have distinct stream IDs in the same staging file.

Set these `TransactionalReplicatorSettings.log` fields before `create`:

| Rust field | SF setting | Default |
|---|---|---|
| `shared_log_id: Option<Uuid>` | `SharedLogId` | `None` |
| `shared_log_path: Option<PathBuf>` | `SharedLogPath` | `None` |
| `optimize_for_local_ssd: bool` | `OptimizeForLocalSSD` | `false` |
| `optimize_log_for_lower_disk_usage: bool` | `OptimizeLogForLowerDiskUsage` | `true` |
| `max_stream_size_mb: u64` | `MaxStreamSizeInMB` | `1024` before the sparse override |
| `max_record_size_kb: u32` | `MaxRecordSizeInKB` | `1024` |
| `max_write_queue_depth_kb: u32` | `MaxWriteQueueDepthInKB` | `0` |
| `max_metadata_size_kb: u32` | `MaxMetadataSizeInKB` | `4` |

Supply both overrides or neither. A custom ID must be non-nil and the
path absolute. Replicas in one process with the same custom path and ID
reuse a locked container. Other processes cannot share that file concurrently.
The reserved default application ID selects per-replica staging. Setting
`optimize_for_local_ssd` bypasses staging for new writes, **not** recovery of
already acknowledged staged data. Volatile replicas open no files.

On Existing, the configured staging file, catalog and matching stream must
exist. Reconciliation precedes V2 replay, even when switching routing modes.
Existing filename-based histories retain the old file-move protocol:
`V2` files use a dedicated log and `V2 Overlay` files require their staging
stream. There is no in-place conversion. A conflict between a catalog and
legacy filenames is rejected. No collection, transaction or provider API
changes are required.

### Dedicated log sizing

As in OpenSF `TRInternalSettings::LoadDefaultsFromCodeIfInvalid` and
`KLogManager.cpp:631-644`, sparse mode overrides the configured stream
size with 200 GiB. Turning off `optimize_log_for_lower_disk_usage` selects
a preallocated file using `max_stream_size_mb`. The overlay adds 25% and
rounds up to the record size before adding the two master blocks. This
setting is independent of SSD routing and does not resize the staging log.
Existing files keep the allocation mode and geometry in their masters.
The current settings apply to new streams, including copy and restore
replacements, not to an in-place conversion on Open.

The SF settings validation rules apply before creation:

- Maximum records are at least 128 KiB, a multiple of 4 KiB and representable
  as a KTL `u32` byte count. The stream must fit at least 16 maximum records.
- Queue depth and metadata size are multiples of 4 KiB (zero allowed).
  OpenSF validates both, but `PhysicalLog::OnCreateAndOpenLogicalLogAsync`
  does not forward either setting to the dedicated logger. The RVD queue
  depth follows the maximum record size and stream metadata stays at 4 KiB.
- The checkpoint must be positive. A zero minimum selects half the checkpoint
  rounded down, at least 1 MiB. The truncation factor is at least two and the
  throttle factor must be larger. The larger of checkpoint and minimum,
  multiplied by the throttle factor, must be strictly below the effective
  stream size. The accumulated backup limit must be positive and below the
  configured stream size before the sparse override.

`max_record_size_kb` controls physical geometry and the KTL
[buffered flush threshold](#buffered-flush-policy), not the maximum
transaction size.

For Rust struct literals, use `..LogSettings::default()` to inherit the new
fields. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs)
exercise sparse allocation, preallocation and restart under changed settings.

### Persisted Role None and interrupted removal

The State Manager directory and log are siblings under the application work
directory. Removal retires only the matching streams and their metadata,
then removes the empty private staging file and catalog. Custom shared
containers remain.

1. Stop checkpoint work and mark `RemovingState` before asking providers to
   change role or remove state. Keep the container and registry locks.
2. After all active and retained deleted providers succeed, clean the registry
   files and provider-ID directories. Delete only this replica's directory
   and sync the application work directory.
3. Delete backup and staged copy logs, then the current log **last**, syncing
   the parent after each change. Ordinary Close
   does not remove data.

If Open finds the marker, it opens the remaining current registry and its
providers. Active providers still receive `RecoverCheckpoint`, as in SF.
V2 skips transaction replay, checkpoint publication and writer resumption.
It cannot become primary. Only another explicit Role None continues removal;
Close leaves the marker intact. A [cold RAP Drop or Abort](RustStatefulRuntime.md#persisted-open-and-standby)
opens Existing and requests None without promoting. An already removed
registry or replica folder is not recreated. The restart tests exercise
process exit after the marker, provider removal, registry cleanup and
directory deletion, and verify that sibling replicas survive.

### State Manager checkpoint backup and restore

The [State Manager transfer](../../crates/libs/fube-txn/src/kernel/state_manager/backup.rs)
implements the provider and registry phase of SF backup and restore. It is
internal: this phase alone cannot recover the log or report a successful
replica restore through the public API.

Backup takes the copy/backup consistency lock and then the shared State
Manager API lock (`BackupManager.cpp:905-985`). It serializes the checkpoint
snapshot, **not** the live name map after redo, to `backup.chkpt`. The
registry contains retained deletes as well as active metadata. Only active
providers, including children, receive a
[checkpoint backup](FubeStore.md#provider-checkpoint-backup-and-restore)
in their decimal provider-ID directories. The dispatcher waits for all
started providers before returning a failure. The caller must discard a
failed backup, even if the registry file is already present.

Restore replaces state **in place** on a quiescent persisted replica in
Unknown role. It validates the registry and active directories before
starting destructive work. The [restore token](../../crates/libs/fube-txn/src/kernel/backup_manager.rs)
is an empty, synced file at
`<work>/restore/<hyphenated-partition-guid>/<replica-id>/restore.token`.
As in `StateManager.cpp:1558-1701`, old providers receive None, RemoveState
and Close. The manager resets metadata, consumes `backup.chkpt` and
initializes the restored hierarchy. Fube re-encodes the registry with the
destination identity so ordinary Open retains strict identity checks.
Rebuild precedes Open. All active RestoreCheckpoint calls finish before
RecoverCheckpoint starts. A failed restore aborts opened providers.

The token remains until log recovery and promotion finish. While it is
pending the replica cannot admit transactions, serve copy or change roles.
If the process exits, the next Open follows
`LoggingReplicatorImpl.cpp:251-335` and `StateManager.cpp:3104-3155`:
discard this replica's old log, bootstrap a fresh one, open and remove
leftover provider state without replaying it, and recover an empty registry.
Only then delete the token. Failed cleanup leaves it for another Open.
This is distinct from finishing an interrupted ordinary checkpoint or
rolling back a Full-copy alias switch.

### Standalone V2 backup files

The blocking [backup codecs](../../crates/libs/fube-txn/src/storage/backup.rs)
operate on a private backup directory, not a live replica. `write_log` creates
`lr/backup.log` from a fallible stream of `LogRecord`s. For a full backup,
convert the selected `PhysicalLogReader` records with `LogRecord::try_from`,
starting at the required indexing record. Incremental input must already be
filtered to logical records. Supply the first LSN's epoch from the progress
vector and the previous backup's epoch; an UpdateEpoch can share an LSN and
changes the ending epoch. `Metadata::write` creates `backup.metadata` or
`incremental.metadata` separately. Discard the directory on any failure.

SF's [backup frames](../../crates/libs/fube-txn/src/storage/backup/record.rs)
omit the physical PSN/previous record, transaction parent, head position and
EndCheckpoint's Begin position. The linked-physical and earliest-pending
distances still refer to **source** log bytes. Neither is a backup file
position. The codecs preserve [completion records](#backup-completion-records)
and checkpoint backup history.

`LogReader::open` validates the version-1 footer, properties and records
extent. **Drain the iterator** to validate the log. It checks the Utilities
CRC64 over each block including its length before yielding any records from
it, then checks frame lengths, record count and observable version boundaries.
Blocks flush after a complete record crosses 32 KiB. Memory is bounded by
that target plus one V2 record, not the length of the log. Properties are
limited to 4 KiB. Incremental ancestry and epochs not represented in the
stream require separate chain validation.

The [storage tests](../../crates/libs/fube-txn/tests/storage/backup.rs)
compare full and incremental files byte-for-byte with fixtures generated from
OpenSF `da1d4462` C++ `LogRecord::WriteRecord`, derived record writers,
`BackupLogFileProperties`, `BackupMetadataFileProperties`, `BlockHandle`,
`FileFooter`, `VarInt` and `CRC64`. An in-memory adapter supplied the KTL
buffers and assembled one block per log. Multi-block, corrupt-file and KTL
export tests run in Rust. This is not a native replica backup/restore run.

### Backup completion records

The [internal completion path](../../crates/libs/fube-txn/src/kernel/backup_manager.rs)
follows OpenSF `da1d4462` `BackupManager.cpp:70-111,1477-1583`. Backup is
a logical record, not a transaction or visibility barrier. Its 48-byte body
contains the backup GUID, highest backed-up epoch and LSN, record count and
accumulated size in KiB. The marker's own assigned LSN must be **later**
than the backed-up LSN. The all-zero value means no backup in a checkpoint
and is not a valid marker.

On primary admission the completion owner submits a separate barrier after
the marker, retrying barrier admission on ReconfigurationPending. It waits
for both results even if quorum completions arrive out of order. Failure
does not advance the live cache. A checkpoint cannot cover an unresolved
primary marker. On secondaries the dispatcher processes markers in order
within the normal group, without provider Apply, transaction Unlock or
commit notification. The checkpoint Prepare fence drains that prefix.

`RecordData::BeginCheckpoint` takes `history` (`History::EMPTY` for a new
log). Recovery starts with the selected checkpoint's history and replaces
it only with later retained markers, even when an outstanding transaction
moves replay earlier. A Full copy resets local history. Rolling back a
marker clears the live chain rather than falling back to an older parent.
As in `LogRecordsMap.cpp:397-410`, recovery uses the retained log, not the
previous caller's result: local durability alone does not prove quorum,
and a divergent suffix still requires false-progress reconciliation.

[Replication and failure traces](../../crates/libs/fube-txn/src/kernel/trace_tests.rs),
[KTL rollback](../../crates/libs/fube-txn/src/kernel/trace_tests/durable.rs)
and [hosted restart](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs)
exercise this path independently of the upload callback.

### Full replica backup

On a persisted primary, call `ITransactionalReplicator::backup(handler)` or
`backup_with_options(handler, BackupOption::Full, timeout, cancellation)`.
The default has no timeout. The [coordinator](../../crates/libs/fube-txn/src/kernel/backup_manager/capture.rs)
follows OpenSF `da1d4462` `BackupManager.cpp:163-407,905-985,1102-1217`.
See [in-place restore](#in-place-replica-restore) for the V2 restore path.
[Reliable State Manager](FubeStore.md#reliable-state-backup-and-restore)
forwards both operations to this same replica.

1. Serialize backups per replica. The working directory is
   `<work>/<hyphenated-partition-guid>/<replica-id>/trbackup`. **The next
   backup reuses this directory.** A failed attempt can leave partial files.
2. Hold the consistency and State Manager API locks while copying `sm/`.
   If Perform has staged a new registry, release the locks and wait for
   Complete rather than mixing the new provider list with the old log anchor.
   Under the consistency lock, pin the marked byte range starting at the
   last index strictly before the earliest pending Begin, or before the
   completed BeginCheckpoint if no transaction spans the checkpoint.
3. Stream the pinned range to `lr/backup.log` outside both locks. Release
   the pin, write self-parented `backup.metadata` and, if needed, replicate
   and await a barrier to stabilize the captured tail.
4. `IBackupCallbackHandler::upload_backup` receives the local `BackupInfo`
   and cancellation token. Copy the complete directory to external storage
   before returning `true`. Returning `false` gives InvalidOperation; callback
   errors propagate. Only an accepted upload on a still-writable primary
   can submit a [completion marker](#backup-completion-records). Success
   requires that marker and its barrier, not just a successful upload.

Timeouts bound individual lock and capture waits, not the whole operation.
Entry timeout reports BackupInProgress. Cancellation is cooperative and
does not revoke an admitted marker. Dropping the observer does not abandon
the work; role changes and close fence new work and drain the active call.
The [hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs)
exercise spanning transactions, publication races, stabilization, overlap,
upload outcomes and demotion. These are Rust model tests, not native restore
qualification.

### Incremental replica backup

Call `backup_with_options(handler, BackupOption::Incremental, timeout, cancellation)`
after a successful full backup. Keep every accepted upload in a distinct
folder. The working directory is reused and now contains only
`incremental.metadata` and `lr/backup.log`. The parent ID comes from the
last completed marker, not from the last attempted upload. A rejected or
failed callback leaves the parent unchanged.

`MissingFullBackup` (`0x80071c37`) means the caller needs a new full backup.
The [log settings](../../crates/libs/fube-txn/src/runtime.rs) follow OpenSF
`TRConfigMacros.h` and `BackupManager.cpp:707-785`:

- The parent epoch must match the current epoch by default. Set
  `enable_incremental_backups_across_replicas` to allow a configuration
  change only when the data-loss number is unchanged and the progress
  vector still contains the parent epoch. This applies after restart too.
- The log must retain a physical anchor strictly before the last backed-up
  LSN. Capture waits for the exact ordered tail's flush, not just its LSN.
  The pin freezes the marked end and progress vector. The reader consumes
  the previous tail, skips physical records and already-backed-up epoch
  updates, and retains a new UpdateEpoch sharing the boundary LSN. The
  starting epoch is the last vector entry **strictly below** the first
  exported LSN (`ProgressVector.cpp:542-565`).
- Each marker carries the prior rounded KiB total plus this log's bytes,
  rounded up to KiB. Before upload, the rounded-up MiB total must be below
  both `max_accumulated_backup_log_mb` (default 800) and the effective
  [dedicated stream size](#dedicated-log-sizing). Full backup resets the total. OpenSF
  `da1d4462` `BackupManager.cpp:1331-1382` checks only Full despite the
  method name. Fube checks **incrementals**, following the managed
  `BackupManager.cs:1410-1455` guard so a new full can restart the chain.

The [hosted incremental tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/incremental.rs)
cover parent linkage, rejected upload, restart, shared-LSN updates,
epoch eligibility, range reclamation and size limits. They do not establish
native restore interoperability.

### Restore-chain discovery

Use [`storage::backup::RestoreChain::discover(root, &cancel)`](../../crates/libs/fube-txn/src/storage/backup/chain.rs)
on a private, immutable directory containing one full upload and its
incrementals. This blocking, read-only operation neither creates `restore.token`
nor changes a replica. It returns the selected `links()` in replay order,
the full backup's `state_manager_directory()` and `checkpoint_lsn()`, and
the newest `version()`. A link's `open_log()` reopens its streaming reader;
discovery does not lock the files against later changes.

Following OpenSF `da1d4462` `BackupFolderInfo.cpp:80-510`, discovery sorts
metadata by data-loss number, configuration number and LSN, then follows
parent IDs **backward from the newest version**. It does not choose the
branch with the most files. Equal-version retries with different IDs are
allowed; directory order breaks ties at the tip. Divergent links are
excluded from the result, not deleted. A broken newest chain is an error,
not a reason to fall back to older state. The oldest backup must be a
self-linked full backup. Selected LSNs must strictly increase; replica IDs
may change, but the data-loss number may not.

Fube also requires one source partition, distinct nonempty backup IDs and
unambiguous metadata. A leftover `lr/backup.log` without metadata fails
discovery. The scan rejects symlinks and special files and is limited to
32 directory levels below the root, 65,536 entries and 4,096 uploads.
All metadata is checked before trimming. Only selected logs are streamed
to EOF to verify checksums, framing, version ranges and continuous logical
LSNs, including UpdateEpoch at a shared boundary. The full log must cover
the registry checkpoint. Discovery checks `sm/backup.chkpt` against the
source identity and requires every active provider directory. Providers
remain responsible for their own file formats.

The [hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/restore_chain.rs)
use full and incremental uploads plus divergent and damaged fixtures.
Discovery does not reconstruct KTL links, replay transactions or authorize
an in-place restore.

### Rebuilding a KTL log from backups

After [discovery](#restore-chain-discovery), call
[`chain.rebuild_log(&mut container, stream_id, &cancel)`](../../crates/libs/fube-txn/src/storage/writer/restore.rs)
with a private staging `RvdWriter` and a **new** stream ID. This blocking
operation returns `RecoveryInfo` for the reconstructed, marked log. It
refuses to overwrite an existing stream. Discard the staging container on
error or cancellation: earlier batches may already be durable but are not
evidence that the full chain was restored.

The writer follows OpenSF `da1d4462` `LogManager.cpp:344-516` and
`LogRecordsMap.cpp:268-593`. It rechecks each selected metadata file and
streams the logs in replay order. The first index becomes byte zero with
its original epoch and LSN. The writer assigns new PSNs and recomputes
transaction parents, physical links, the earliest pending Begin and the
checkpoint offsets. EndCheckpoint, CompleteCheckpoint and historical
TruncateHead records name that first index. A historical trim does not
reclaim bytes in the new stream. Nonempty batches are marked at 64 KiB
record boundaries and at each file end; the receipt must cover the exact
byte position, including records sharing the last LSN.

A full backup can start at a nonzero LSN after an older transaction's
Begin. Fube omits superseded checkpoint frames before the selected
checkpoint in that clipped prefix. A missing transaction parent is legal
only in the historical prefix and the chain must end before the checkpoint.
Transactions still pending at the checkpoint must have their actual Begin.
Normal live appends still require a parent.

Reconstruction runs [checkpoint recovery](#standalone-checkpoint-recovery)
to verify the head, checkpoint LSN, tail and progress vector. It does not
install provider files or run Apply. After installing the matching provider
snapshot, use `PhysicalLogReader::recover` and the returned plan's `replay`
to visit uncovered commits. `PhysicalLogWriter::resume` can continue the
marked log, including pending transactions.

The [reconstruction tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/rebuild.rs)
use hosted Rust uploads and a clipped-prefix fixture. They cover full-only
and multi-file replay, commits spanning checkpoints and files, reopen and
continued writes, cancellation and damaged inputs. This is standalone
storage recovery, not in-place replica restore or native KTL qualification.

### In-place replica restore

Use `ITransactionalReplicator::restore(folder)` inside this persisted
primary's `IDataLossHandler::data_loss` callback. The default is Safe with
no timeout. `restore_with_options(folder, policy, timeout, cancellation)`
accepts Safe or Force. **Use a private working copy** of the downloaded
backup chain outside the replica state directory: State Manager consumes
`sm/backup.chkpt`. Release transaction handles, version readers and copy
pins first. Return `Ok(true)` after successful restore; do not wait for a
write inside the callback.

The [coordinator](../../crates/libs/fube-txn/src/kernel/backup_manager/restore.rs)
follows OpenSF `da1d4462` `BackupManager.cpp:418-559,1585-1633,1840-1905`
and `LoggingReplicatorImpl.cpp:1565-1592`:

1. [Validate the chain](#restore-chain-discovery) and serialize against
   lifecycle and backup work. Safe requires the backup's ending `(epoch, LSN)`
   to be strictly newer than the current tail. Its epoch is the progress
   vector entry strictly **before** that LSN, not an UpdateEpoch sharing it.
   Force skips only that comparison. Neither policy can install a backup
   from an epoch newer than the incoming data-loss epoch.
2. Fence application access and copy, sync `restore.token`, stop checkpoint
   work and drain the old replication generation. Replace the provider
   objects and [restore their checkpoints](#state-manager-checkpoint-backup-and-restore)
   in Unknown role.
3. [Rebuild the KTL log](#rebuilding-a-ktl-log-from-backups) in the staged
   copy file and replay uncovered commits into the restored providers. Switch
   the dedicated log, discard the old fallback and rebind the registry to
   the rebuilt BeginCheckpoint. Mark recovery, apply the incoming epoch and
   flush `RestoredFromBackup` before promoting providers.
4. Rust V1 resets its queue from the provider's new tail **after** the
   callback returns. The composite waits for that response before starting
   the new primary generation, deleting the token and reopening application
   access. The callback's restore future cannot itself wait for this outer
   step. A dropped observer does not abandon accepted work. A completed
   replacement always reports changed state to V1.

The timeout bounds lock acquisition, not the entire restore. Cancellation
or failure after the token is created is not rollback. Close and reopen the
replica; [interrupted-restore cleanup](#state-manager-checkpoint-backup-and-restore)
discards partial history rather than serving it or retrying in place.
The [hosted Rust tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/restore.rs)
cover policy gates, callback lifetime, provider replay failure, subsequent
writes and restart. Nine process-exit windows cover the token, provider and
registry replacement, KTL reconstruction and publication, the restored
marker and promotion. This is not native onebox restore qualification.

### Standalone checkpoint recovery

[`PhysicalLogReader::recover`](../../crates/libs/fube-txn/src/storage/recovery.rs)
follows the marked tail's physical links back through truncations and any
CompleteCheckpoint to the latest EndCheckpoint. A terminal RemovingState
returns `Recovery::RemovingState` rather than a replay plan. Otherwise
`Recovery::Replay(plan)` borrows the reader and exposes `plan.info()`:

- An unfinished BeginCheckpoint does not replace the prior checkpoint.
  An explicit Recovered event abandons that unfinished prepare.
- A durable EndCheckpoint selects its BeginCheckpoint, whose LSN must be
  stable. If `complete_checkpoint` is absent, finish publishing the provider
  files before replay. The storage API neither publishes files nor appends a
  completion record on the caller's behalf.
- The forward scan checks the retained index, physical links and transaction
  parents, reconstructs open chains and extends the checkpoint progress vector.
  The tail LSN, PSN and last stable LSN are separate frontiers.

`plan.replay(callback)` starts at the earliest pending Begin recorded by
the checkpoint, or the checkpoint itself. It visits committed transactions
in commit order. A commit **after** the checkpoint replays the entire chain
in original operation order, even if individual operations predate the
checkpoint. Each callback receives the original operation LSN and the shared
commit LSN. The scan keeps positions rather than pending payloads and skips
covered commits, aborts and unfinished transactions. Callback failure stops
replay without rolling back earlier callbacks. These are standalone redo
inputs, not State Manager Apply/Unlock calls or proof of replication.

The layout follows SF `logrecordlib/LogRecord.cpp` and its derived record
classes, and `loggingreplicator/LogManager.cpp` and `PhysicalLogWriter.cpp`.
Recovery follows `RecoveryManager.cpp`, `LogRecordsMap.cpp` and the ordinary
transaction branches of `OperationProcessor.cpp`.
The [storage tests](../../crates/libs/fube-txn/tests/storage.rs) exercise
forward and reverse reads, interleaved commits across checkpoints, interrupted
publication, continuation after KTL truncation, damaged links inside valid KTL
data, log exhaustion and abrupt process exit during prepare or an unmarked
frame. These are Rust storage checks, not a native V2 mount or crash recovery
of a running replica.

### Standalone State Manager checkpoints

[`StateManagerCheckpoint`](../../crates/libs/fube-txn/src/storage/checkpoint.rs)
stores the registry separately from KTL and from provider-owned data. Use one
trusted, existing directory per replica and the authoritative V2 log for that
replica. The log does not encode the registry's partition and replica IDs.
The handle takes an exclusive advisory directory lock, not a lock shared with
native SF. Run these blocking calls outside the service reactor.

1. Open the marked log and call `reader.recover()`. Only for `Recovery::Replay`
   call `StateManagerCheckpoint::recover(directory, partition, replica, &plan)`.
   The first zero-LSN checkpoint can initialize an empty registry. A missing
   noninitial checkpoint is not treated as empty.
2. `metadata()` exposes the published provider IDs, parents, names, types,
   initialization buffers and creation/deletion LSNs. Registry-only recovery
   does not instantiate providers or write to the V2 log. Use the provider
   recovery path below to finish provider publication and recover their data
   **before** replay.
3. For a new checkpoint, capture these rows at BeginCheckpoint and call
   `perform_checkpoint(&begin, &rows)`. It syncs `StateManager.tmp` without
   changing the published snapshot. Mark EndCheckpoint only after both
   registry and provider file preparation succeed.
4. In normal operation complete providers first. Obtain a fresh reader and
   plan under the same KTL writer lock, then call `complete_checkpoint(&plan)`.
   The staged Begin position and LSN must match the marked EndCheckpoint.
   Move `StateManager.cpt` to `StateManager.bkp`, move the temporary file to
   current and remove the backup, syncing the directory after each change.
   Only then may the caller append and mark CompleteCheckpoint.

On restart, a completed checkpoint selects current and discards a later
uncommitted prepare. An EndCheckpoint without CompleteCheckpoint instead
authorizes finishing the registry moves **before** provider recovery.
If temporary is gone, current must already match the selected LSN. A damaged
staged file is not a reason to fall back to an older snapshot. After an
uncertain write or publication failure, drop the handle and recover again.

[TStore metadata publication](FubeStore.md#metadata-publication-and-recovery)
uses the same [file replacement helper](../../crates/libs/fube-txn/src/storage/checkpoint_files.rs)
in the provider's own directory. The helper owns file operations and sync
ordering, not the decision to complete an interrupted checkpoint.

The [file codec](../../crates/libs/fube-txn/src/storage/checkpoint/file.rs)
follows SF `statemanager/CheckpointFile.cpp`, `CheckpointFileProperties.cpp`
and `utilities/FileBlock.h`. It shares native copy row encoding, groups
whole checksummed rows at 32 KiB and writes a block-size table, named
properties and version-1 footer. SF Utilities CRC64 is MSB-first, **not** the
KTL checksum. This profile accepts up to 64 active and delay-deleted rows in
total, requires `checkpointlsn`, and excludes stale and managed-format rows.

The [checkpoint tests](../../crates/libs/fube-txn/tests/storage/checkpoint.rs)
cover multiple blocks, hierarchy, soft deletes, identity checks, corruption
and reopen at each move boundary. A local C++ probe using native metadata,
properties, footer and CRC routines with ABI and memory-writer adapters
matched all 277 bytes of the single-provider file. The tests retain its four
checksum vectors. This is not a native State Manager mount or power-loss test.

### Standalone provider recovery

For a `Recovery::Replay(plan)`, use
[`RecoveredProviders::recover`](../../crates/libs/fube-txn/src/kernel/state_manager/recovery.rs)
**instead of** holding a separate registry checkpoint handle:

```rust
let providers = RecoveredProviders::recover(
    directory, partition_id, replica_id, &plan, replicator, factory,
).await?;
let provider = providers.get("fabric:/example")?;
// Inspect the provider through its own API.
providers.close().await;
```

Supply a live `Arc<dyn ITransactionalReplicator>` for this replica and an
`Arc<dyn IStateProvider2Factory>`. The session retains the replicator and passes
its weak reference to Initialize. Recovery builds a separate provider map;
it does not register those providers on the supplied replicator, grant a role
or change its persistence settings. Use a dedicated work directory and run off
the service reactor: the provider callbacks are asynchronous but file access
is blocking.

As in SF `StateManager::OnServiceOpenAsync`, recover the registry first.
Initialize children before parents using the recorded IDs and per-ID work
directories. Open active and soft-deleted objects before completing any
interrupted checkpoint on **active** objects, then recover their checkpoints.
The same API dispatcher runs these stages for hosted and standalone recovery.
Dropping a standalone Open cancels pending callback futures and aborts its
successful peers before releasing the registry lock. Unlike hosted recovery,
this standalone API does not delete unreferenced provider directories.

`Operation::named` wraps provider metadata for log writes. Registry insert
and remove operations use `Operation::insert_provider` and `remove_provider`.
Replay uses the same named routing, registry locks and idempotency checks as
live replication. A committed insert initializes its child tree and runs
Open and RecoverCheckpoint without ChangeRole. Soft deletes stop subsequent
Apply by ID. `metadata()` includes retained deletes; `get()` does not.

For each committed transaction, dispatch `RecoveryRedo` with the original
operation LSN and the transaction's commit LSN. Unlock returned contexts in
operation order after the chain, including earlier contexts when Apply fails.
Unlike live records, streamed batches have no retained log nodes to hold
unprocessed contexts. They drain all returned contexts even after an Unlock
failure or cancellation, retaining transaction locks until the drain finishes.
Recovery errors abort opened providers rather than exposing partial state.
Standalone Close runs in reverse Open order and falls back to Abort on failure.
Dropping the session or an unfinished Close aborts the remaining opened
objects. The caller remains responsible for writing any
missing CompleteCheckpoint and the Recovered event after successful recovery.

The [public recovery tests](../../crates/libs/fube-txn/tests/support/provider_recovery.rs)
use a normally constructed volatile caller, a file-backed test provider and
real KTL logs. The [TStore restart tests](FubeStore.md#verification-and-limits)
exercise the same recovery path with persisted providers. Neither test
implements persisted replica Open.

## Failures and limits

Ordinary transaction retries cover no write quorum, reconfiguration pending,
replication queue full and service too busy. Check cancellation and elapsed
time after a retryable failure. Allocation failure and oversized records are
not transient queue pressure. Group commit and election have separate rules.

The processor latches the first log and service errors separately. It records
a writer error before reporting a partition fault, and a service error after
reporting. Recovery and ObjectClosed writer errors do not trigger ordinary
reporting. Closing admission wakes unmet stability waits with the error
instead of advancing progress. Accepted records still drain.

| Resource | Volatile profile |
|---|---|
| Shared log | 8 MiB default, 512 KiB to 16 MiB. No reserved End, Barrier or maintenance capacity. |
| Checkpoint and minimum log | `TransactionalReplicatorSettings::default()` uses 1 MiB each; truncation and throttle factors 2 and 4. |
| [Transactions](../../crates/libs/fube-txn/src/kernel/limits.rs) | 16 owners, 4 MiB cached data and 64 lock contexts. |
| Admission | 32 payload captures. A record plus the copy stage segment must fit V1's operation limits. |

The runtime defaults allow automatic maintenance within the 8 MiB log.
Explicit `LogSettings::default()` follows SF: it defaults to a 50 MiB
checkpoint and derives a 25 MiB minimum from its zero
sentinel (`TRConfigMacros.h`, `TransactionalReplicatorSettings::GetMinLogSizeInMB`).
Rust does not rescale explicit settings or guarantee progress at exhaustion:
pending transactions and pinned readers can still prevent reclamation.

[Reliable State Manager](FubeStore.md#reliable-state-manager) uses the V2
provider map for typed dictionary registration, lookup and removal.
[Reliable Dictionary](FubeStore.md#reliable-dictionary) uses these transactions
through TStore. [Full replica backup](#full-replica-backup) combines
[State Manager checkpoint transfer](#state-manager-checkpoint-backup-and-restore)
and [backup files](#standalone-v2-backup-files) on persisted primaries.
[Incremental backup](#incremental-replica-backup) exports the logical
suffix. [Replica restore](#in-place-replica-restore) requires `OnDataLoss`.
[Reliable Queue](FubeStore.md#reliable-queue) uses two child TStores under
one registry root. [Reliable Concurrent Queue](FubeStore.md#reliable-concurrent-queue)
instead registers one provider and publishes enqueues at Unlock. Managed
format interoperability remains unverified.
See the [runtime roadmap](Roadmap.md#priority-1-ktl-logging)
for the remaining logging work.
[Dictionary notifications](FubeStore.md#dictionary-change-notifications) are
provider callbacks, not replicator change handlers. The model-host failover
tests do not establish native SF deployment or data-loss recovery.

## Verification

Use SF source for algorithm semantics and application behavior for observable
results. The [SDK](../../crates/libs/fube-txn/src/lib.rs) cites [SF 51a7703][sf].
The source review also used fork revision `887a7e5bd2de155adab9d4a74c68faa9e691ee0f`;
the two V2 trees were not verified identical.

The [shared unit-test fixtures](../../crates/libs/fube-txn/src/kernel/test_support.rs)
provide [scripted lower admission](../../crates/libs/fube-txn/src/kernel/test_support/controlled_lower.rs),
[copy operations with observable ACKs](../../crates/libs/fube-txn/src/kernel/test_support/copy.rs)
and a [point provider](../../crates/libs/fube-txn/src/kernel/test_support/point_provider.rs)
for deterministic callback, lock and failure traces. The point provider is
not TStore. Test-only [logging controls](../../crates/libs/fube-txn/src/kernel/logging_replicator/test_support.rs)
and [State Manager callbacks](../../crates/libs/fube-txn/src/kernel/state_manager/test_support.rs)
live under their respective owners. None of these modules is compiled into
the production library. The public runtime tests use the real V1 replicator
and exercise repeated checkpoint and truncation with default settings.

| Question | Tests |
|---|---|
| Who owns admission, Apply and completion? | [Admission](../../crates/libs/fube-txn/src/kernel/runtime_tests.rs), [transaction traces](../../crates/libs/fube-txn/src/kernel/trace_tests.rs) |
| Does promotion close every inherited chain? | [Replica lifecycle](../../crates/libs/fube-txn/src/kernel/replica_lifecycle_tests.rs) checks actual abort Ends, not just absent markers. |
| When can history be released? | [Log and limits](../../crates/libs/fube-txn/src/kernel/log_and_limits_tests.rs), [checkpoint and copy](../../crates/libs/fube-txn/src/kernel/checkpoint_copy_tests.rs) |
| Can an idle replica undo discarded commits and continue writing? | [Durable rollback traces](../../crates/libs/fube-txn/src/kernel/trace_tests/durable.rs), [registry recovery](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) |
| Are provider callbacks and locks released correctly? | [Callbacks](../../crates/libs/fube-txn/src/kernel/callback_tests.rs), [registry](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests.rs) |
| Can a service use the public contracts alone? | [Public runtime consumer](../../crates/libs/fube-txn/tests/public_runtime.rs), [architecture checks](../../tests/offline/test_runtime_replication_boundary.py) |

Run the public consumer without feature unification from other workspace
packages. From the repository root:

```sh
cargo test --locked -j 1 -p fube-txn -- --test-threads=1
cargo clippy --locked -j 1 -p fube-txn --all-targets -- -D warnings
python3 -m unittest tests.offline.test_runtime_replication_boundary tests.offline.onebox.native_data.test_txn
cargo fmt --all -- --check
```

### Onebox workload

The [sample](../../crates/samples/rust-txn-app/src/main.rs) registers `RustTxnType`
for one singleton partition. By default it uses a volatile log. Its
[marker provider](../../crates/samples/rust-txn-app/src/provider.rs)
records each unique byte with its Apply and commit LSNs. The [runner](../../tests/onebox/txn.py)
compares them with caller receipts and the [independent observer](../../crates/libs/fube-client/examples/runtime_observer.rs)
checks placement, resolution, deployed processes and HTTP identities.

`build` compiles only the sample and observer targets, packages their launch
inputs, and rechecks the source fingerprint after loading the new bundle.
`run` checks the exact inventory and receipt hashes, recorded dependency
graph, ownership template and both native-free ELF files before opening the
allocation. It needs `readelf`, not Cargo or the native replicator oracle.
The receipt records local source dirtiness; use a clean checkout for
revision-bound results.

In [onebox CI](../Development.md#parallel-onebox-ci), the `client-runtime`
worker runs this workload after the legacy suite. The producer puts the
separately built V2 bundle under `txn/` in `onebox-binaries.tar`. The
[receipt validator](../../tests/onebox/txn_validation.py) checks the caller
commits against all three replicas, the no-write move and old-primary HTTP
503, checkpoints, interrupted copy, quorum interruption and pending-work
failover. The CI receipt excludes deployment capabilities; the local raw
report below must stay private.

Use only a disposable, unauthenticated [Linux onebox](../UbuntuOnebox.md)
with the pinned image. Allow about 16 GiB for SF log preallocation plus
build and application space. Both SF accounts must be able to traverse
the volume. Keep the output directory private.

```sh
umask 077
mkdir -p build
run=$(mktemp -d build/txn.XXXXXXXX)
name=txn-$(date +%s)
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_STRIP=debuginfo \
  python3 -m tests.onebox.txn build "$run/bundle"
python3 scripts/onebox_ctl.py create "$name" --timeout 2100 \
  --github-output "$run/owner" >"$run/create.log"
python3 -m tests.onebox.txn run "$run/bundle" --name "$name" \
  --owner-file "$run/owner" --report "$run/report.json"
```

Use a new private report path on each attempt. The runner uses the same
[owned deployment](../../tests/onebox/shared/deployment.py) as V1 and the
hardened runtime suite. A pass requires original application, type, staging
and ImageStore upload absence. An unconfirmed identity fails cleanup rather
than authorizing deletion by name. The runner does **not** destroy the
onebox. After verifying ownership, including on failure:

```sh
python3 scripts/onebox_ctl.py destroy "$name" --confirm "$name"
```

### Persisted secondary restart

Use the same bundle and owned onebox, before destroying it, with a different
report path. This opt-in run is separate from the volatile CI workload.

```sh
python3 -m tests.onebox.txn run "$run/bundle" --name "$name" \
  --owner-file "$run/owner" --report "$run/store.json" --store-restart
```

The runner sets `HasPersistedState="true"` on the staged service manifest,
not on the bundle template. The service reads the validated package declaration,
passes SF's Open mode and application work directory to KTL, and registers a
[TStore](../../crates/samples/rust-txn-app/src/store.rs) through the public V2 API.
Each snapshot enumerates the store in a transaction, verifies every byte of
each 200 KiB value against its key, and returns the commit LSN for each key.

After eight committed inserts converge, the runner terminates one verified
ActiveSecondary ExeHost by pidfd. It requires a new process and host, the same
node, partition and replica ID, an advancing incarnation and `Existing` Open.
The provider must report exactly one nonempty Rebuild and a disjoint, later
set of Add notifications before the first service role callback. Together they
must reproduce all eight caller receipts. A fresh replacement is not a pass.
The other two replicas must keep their original processes, and the reopened
secondary must participate in the final three-replica observation after a
ninth write.

On Linux SF 11.8.121.4 with five nodes and a 3/2 replica set, the N0040
secondary reopened with the same provider ID. It rebuilt keys 1 through 6 at LSNs
6, 8, 10, 12, 14 and 16 and replayed keys 7 and 8 at 18 and 20. All replicas
read key 9 at LSN 24. These are observations, not fixed LSN requirements.
This verifies a Rust secondary restart under native SF, not mixed-engine
replication or a native KTL mount.

### Persisted primary swap

Use `--store-swap` instead of `--store-restart` to move the primary before
restarting the demoted replica. The two options are mutually exclusive;
neither changes the default volatile CI run.

```sh
python3 -m tests.onebox.txn run "$run/bundle" --name "$name" \
  --owner-file "$run/owner" --report "$run/swap.json" --store-swap
```

After the first eight inserts converge, the observer requests `MovePrimary`
to a ready secondary. Before the next application write, the new primary
must advance stability past the old tail in a higher configuration epoch
without changing the data-loss number. All three processes, replica
incarnations, endpoints, TStore IDs, Rebuild counts and rows must survive
the move. The former primary must reject an insert with HTTP 503 and
`not-writable`.

The new primary commits key 9. Only after all replicas read that commit does
the runner terminate the former primary's ExeHost. The [restart checks](#persisted-secondary-restart)
now require recovery redo to include key 9. All three replicas must read
key 10 after the demoted replica rejoins.

On Linux SF 11.8.121.4 with the service and observer built from `0c46d16`,
N0030 handed off to N0010 at tail 22. Stability reached 23 without a client
write. N0030 reopened with the same replica ID, rebuilt keys 1 through 6
and replayed keys 7, 8 and 9 at LSNs 18, 20 and 24. All three read key 10
at LSN 27. This was a planned swap, not loss of the serving primary.

### Persisted primary loss

`--store-failover` tests a 3/2 partition losing its serving primary. Use
a fresh bundle with the matching [launcher](../../crates/samples/rust-txn-app/launch.py)
and a new private report path. This is an alternative to the other persisted
scenarios, not part of the default volatile CI run.

```sh
python3 -m tests.onebox.txn run "$run/bundle" --name "$name" \
  --owner-file "$run/owner" --report "$run/failover.json" --store-failover
```

After eight inserts converge, the runner verifies the native primary's
process identity and terminates it by pidfd. It does not request a move,
remove a replica or select the winner. Only this scenario sets SF's replica
restart wait to 120 seconds and enables a relaunch gate. The runner locks
the failed node's deployed launcher before terminating the process. The
next launch waits before executing the service. The lock is released on
controller disconnect or after 90 seconds; expiry fails the run.

The two original secondary processes must survive. SF must report the old
replica `Down` both when the new primary establishes stability past the
old tail and after key 9 commits and is readable on both survivors. The
configuration epoch must advance without changing the data-loss number.
Only then does the runner release the gate. The former primary must reopen
as an active secondary with `Existing`, recover exactly keys 1 through 8
from its own checkpoint and log, and catch up key 9. All three processes
must then read key 10 at the caller's commit LSN.

On Linux SF 11.8.121.4, N0020 exited at tail 21. N0040 established stability
at 22 and committed key 9 at 23 while N0020 was down. N0020 rebuilt keys
1 through 6 and replayed 7 and 8 locally. All three read key 10 at 26.
This exercises loss of one ExeHost, not node failure or quorum loss.

### Recorded volatile deployment

SF 11.8.121.4 on Linux x86-64, five nodes in one container, three Rust
replicas, minimum two. The run used an 8 MiB log, 1 MiB checkpoint and
minimum-log thresholds, factors 2/4, one V1 provider capture and a 30-second
callback timeout. The following are observations, not fixed LSN requirements.

| Scenario | Observed behavior |
|---|---|
| Interleaving | Markers 2 and 3 applied at 7 and 8 and committed together at 12. Marker 4 committed at 10. Each replica recorded four Unlocks. |
| No-write promotion | Moving the primary from N0050 to N0040 advanced stable progress from 14 to 15. The demoted route rejected a write with HTTP 503. |
| Pressure | Sixteen 200 KiB writes produced two completed checkpoints per replica. |
| Interrupted copy | FM showed InBuild without a client address. RA identified the unreadable idle replica. Non-force removal interrupted the build; a different replica installed the snapshot and converged. |
| Unavailable ACK quorum | Pausing both secondaries allowed Apply at 50 while stability stayed at 49, Unlock count stayed at 20 and the caller waited. Resuming the same processes allowed commit and exactly one additional Unlock. |
| Pending-work failover | All tails reached 54 with an open transaction. Primary removal promoted N0010. A later write committed at 59. All replicas agreed on 22 markers, excluding the pending and rejected writes. |

The executable source inputs matched `a2bf075`. Process checks confirmed
the deployed binary hashes and absence of native SF libraries in the Rust
hosts. Application, type, container, volume and network removal were verified.
This is not evidence for mixed-native V2 peers, cold recovery or SF's
`InQuorumLoss` status.

```text
SHA-256
source inputs  2a40e25f3840a5915f1ebd367bcbe9e9a85223524070dfbda55374aa7a38b85a
rust-txn-app   798e4dee161d80b993428dd86d8cd6e08c84786c7db1fb65b76402ff182563bb
observer       b00bcb03bbaae64fbb3cdce8a117e28f339b9a7c3bf7c259b495a8efc7843c02
report         a8f8c419871197ba0ae6f5c0c9e53c1eecfe18c87b4f365b0cc4ffc05054f3e8
```

[sf]: https://github.com/microsoft/service-fabric/tree/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator
