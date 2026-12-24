# Fube Txn A0: transaction kernel

The [private kernel](../../crates/libs/fube-txn/src/kernel.rs) implements
ordinary transaction processing. A0 tests control admission, flush and quorum
independently to expose ordering and failures. They do not run native SF.
See the [V2 design and plan](FubeDataV2Design.md) for component boundaries
and [A1](FubeTxnA1.md) for public service integration.

## From application calls to log records

| Application action | Transaction records and ownership |
|---|---|
| Read-only commit | No transaction record. The commit LSN remains invalid. |
| First write | Cache the operation and its context. No LSN yet. |
| Abort before a second write | Release the cached context; do not emit End. |
| Commit a single write | Emit one Begin marked as a single operation. |
| Second write | Emit Begin for the cached operation, then Operation for the second. |
| Further writes | Emit individual Operation records. Other transactions may interleave. |
| Commit or abort a logged transaction | Emit End with the decision. Dispose remains separate. |

The [transaction](../../crates/libs/fube-txn/src/kernel/transaction.rs)
uses [state transitions](../../crates/libs/fube-txn/src/kernel/state.rs)
to serialize calls on that transaction, not the partition. The
[transaction map](../../crates/libs/fube-txn/src/kernel/map.rs) links
records at admission. A later Apply or replication failure does not erase
an accepted record. Pending Begin records constrain checkpoint replay;
completed chains remain available until stability permits cleanup.

## Primary admission

The provider directory wraps the provider ID and context. The
[transaction manager](../../crates/libs/fube-txn/src/kernel/transaction_manager.rs)
builds Begin, Operation and End records. Synchronous Begin and Add report
admission. Single-write commit and End report the decision LSN only after
Apply, replication and the Unlock attempt. Writer throttling applies to
Begin and Operation, not End or Barrier; all still use the ordinary V1 queue.

The Rust SDK also exposes direct manager calls. A per-transaction guard
rejects overlapping submissions, duplicate pending Begin and Operation or End
without a pending Begin **before** V1 can assign an LSN. The guard is released
on rejection or publication, not at quorum. Other transactions remain free
to submit. Secondary replay uses the separate covered-checkpoint rules.
The [runtime tests](../../crates/libs/fube-txn/src/kernel/runtime_tests.rs)
check both the lower sequence and the upper log after rejected calls.

## Identity and encoding

- [Identifiers](../../crates/libs/fube-txn/src/kernel/identity.rs) follow
  native 100 ns clock units and a monotonic high-water mark. Replay advances
  the allocator. Recognizing a negative atomic ID does not enable execution.
- [Logical records](../../crates/libs/fube-txn/src/kernel/record.rs) use
  native little-endian sections: Begin (1), Operation (2), End (3), Barrier
  (4) and UpdateEpoch (5). Preserve segmented metadata, redo and undo.
  Absent data, zero segments and an empty segment are different values.
- [Named routing](../../crates/libs/fube-txn/src/kernel/named.rs) uses a
  trailing 16-byte metadata header and a leading 12-byte copy header.
  Validate provider routing even when a checkpoint covers the record.
- Replication encodes before V1 assigns an LSN. The receiver uses the
  operation metadata LSN for live replication and the original record LSN
  for copy. Rust fixtures derived from the [native writer][writer] are not
  captures from a native binary.

## Ordered publication

The [replicated log](../../crates/libs/fube-txn/src/kernel/replicated_log_manager.rs)
orders assigned records before handing them to the memory log. An out-of-order
record can finish replication while its flush is still pending. When a gap
closes, insert each barrier's checkpoint at that barrier, before the next
queued record. Publish a flush batch to dispatch under the same ordering lock
so a later barrier cannot overtake it. Provider Apply runs outside the lock.

For UpdateEpoch, check progress-vector monotonicity, then handle duplicate
epochs before testing tail equality. A new marker at a mismatched tail fails
without changing the log. The [epoch traces](../../crates/libs/fube-txn/src/kernel/trace_tests.rs)
distinguish a real gap from a request naming an LSN that was never assigned.

## Dispatch, Apply and Unlock

The [dispatcher](../../crates/libs/fube-txn/src/kernel/log_records_dispatcher.rs)
collects flushed records across batches until a Barrier, UpdateEpoch,
BeginCheckpoint or Information record. Following the [native dispatcher][dispatch],
it publishes that boundary's Apply fence before starting a nonempty group.
Each transaction runs in log order; independent chains can overlap. The
[operation processor](../../crates/libs/fube-txn/src/kernel/operation_processor.rs) advances the
visible version only after the group drains. A failed batch releases the
successful prefix without publishing a new fence.

A [role-change pause][pause] waits for the last published boundary's Apply
result, including any failure, but not its quorum result. It blocks the next
transaction group until the provider callback returns. A standalone barrier
with no preceding group can still complete.

Apply runs for a single-operation Begin or a committed End, not for each
uncommitted write. Each provider receives the constituent operation's LSN
and the transaction's commit LSN. A returned context replaces the original;
no returned context leaves the original in place.

| Decision | Primary | Secondary |
|---|---|---|
| Completion | Apply may precede quorum. Observe both results, then attempt Unlock even on failure. | Normal replay includes Unlock before the next group. |
| Stable progress | Successful barrier's own LSN after Apply and quorum. | Barrier's advertised stable LSN after Apply. |
| Failed flush | Preserve assigned work and its error. | Do not invent successful Apply, Unlock or notification. |

An Unlock failure stops cleanup at the failing context and faults the
processor. It need not change the caller's already determined result.
Tests must inspect both the result and retained contexts. Provider locks
and [version registrations](../../crates/libs/fube-txn/src/kernel/version.rs)
protect reads; quorum alone does not define snapshot visibility.

## Retry and faults

The [primary election](../../crates/libs/fube-txn/src/kernel/primary_election.rs)
is independent of client commit. A first write waits for admission of the
establishment barrier, not its quorum result. On promotion with pending
chains, the runtime submits abort records directly and awaits their outcomes.

Ordinary transaction retries cover no write quorum, reconfiguration pending,
replication queue full and service too busy. Check cancellation and elapsed
time after a retryable failure. An oversized record or allocation failure is
not transient queue pressure. Group commit has its own retry rules.

The processor retains the first service error and first log error separately.
As in [native fault handling][faults], a writer error is visible before the
partition fault callback runs. Service errors are latched after reporting.
Recovery records errors without reporting a partition fault. An ObjectClosed
writer error is also recorded without a report.

A processor fault closes admission once and wakes checkpoint and truncation
waiters even when no more records arrive. An unmet stability wait returns
the fault, not a synthetic stable LSN. Already accepted transactions still
drain. Direct provider cleanup reports do not close the processor.

## Provider checkpoints and copy

Primary registry name locks belong to the transaction until Dispose.
On secondary replay, a successful insert or delete returns a named context
for Unlock. A copied duplicate returns no context. Match the stored create
or delete LSN against the operation or commit LSN without rewriting it.

The [checkpoint manager](../../crates/libs/fube-txn/src/kernel/checkpoint_manager.rs)
selects checkpoints at ordered barriers. The [size policy](../../crates/libs/fube-txn/src/kernel/log_truncation_manager.rs)
measures bytes from the last completed BeginCheckpoint. Past the interval,
pending transactions older than half an interval defer the checkpoint.
Only the primary requests their aborts; the secondary waits for replay.

[Prepare](../../crates/libs/fube-txn/src/kernel/checkpoint.rs) runs in
order. Perform and Complete each start all eligible provider callbacks,
wait for all and report the first error in provider order. EndCheckpoint
precedes provider Complete; CompleteCheckpoint follows successful completion.
The first checkpoint during Full copy waits for the required log prefix.

Truncation selects the newest eligible flushed index strictly before the
checkpoint's earliest pending Begin, or before BeginCheckpoint if none.
Allocation failure leaves the logical head unchanged. After selection,
physical reclamation requires a successful TruncateHead flush, a stable
LSN covering that record and release of every reader before the new head.

[Provider copy](../../crates/libs/fube-txn/src/kernel/copy.rs) sends registry
metadata before active provider streams. An absent provider stream is valid.
Preserve the global record number across providers. Only providers that
began installation receive End. Interrupted state transfer after Begin must
not manufacture End. Stream disposal is independent of end-of-stream.

## Verification

Use [transaction traces](../../crates/libs/fube-txn/src/kernel/trace_tests.rs)
for record, map, visibility and failure ordering, and
[callback tests](../../crates/libs/fube-txn/src/kernel/callback_tests.rs)
for context ownership, checkpoints and copy. Compare with the native
[completion path][completion]. [SDK witnesses](../../crates/libs/fube-txn/tests/sdk_contracts.rs)
check signatures, not behavior.

Run the public integration test separately when checking the V1 dependency
boundary. It must not rely on features enabled by other workspace tests.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked -p fube-txn --test public_runtime -- --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked -p fube-txn -- --test-threads=1
CARGO_BUILD_JOBS=1 cargo clippy --locked -p fube-txn --all-targets -- -D warnings
cargo fmt --all -- --check
```

[writer]: https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/logrecordlib/LogRecord.cpp#L845-L873
[dispatch]: https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/loggingreplicator/ParallelLogRecordsDispatcher.cpp#L111-L320
[pause]: https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/loggingreplicator/LogRecordsDispatcher.cpp#L185-L285
[completion]: https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/loggingreplicator/TransactionManager.cpp#L480-L527
[faults]: https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/loggingreplicator/OperationProcessor.cpp#L969-L1027
