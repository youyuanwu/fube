# Fube Txn: Service Fabric V2 transactional replicator

`fube-txn` is a Rust port of the native Service Fabric (SF) transactional
replicator. Port the transaction, logging, state management and copy algorithms
in place. Preserve the [public SDK](../../crates/libs/fube-txn/src/lib.rs)
and build on the [classic V1 replicator](FubeData.md).

**Today:** ordinary transactions, provider registration, a volatile log,
checkpoints, Full copy and primary reconciliation work in offline Rust tests.
The [A2 workload](FubeTxnA2.md) also ran with three Rust replicas under
native SF. Mixed-native V2 peers and restart recovery remain unqualified.

- [Kernel semantics (A0)](FubeTxnA0.md): records, transactions, processing and tests.
- [Service integration (A1)](FubeTxnA1.md): construction, lifecycle, limits and examples.
- [Deployed Rust workload (A2)](FubeTxnA2.md): reproduction, results and evidence limits.
- [Refactor plan](#refactor-plan): close the volatile gaps before adding products.

## Authority and composition

```text
Stateful service
  |-- ITransactionalReplicator  -> transactions and provider registry
  `-- IPrimaryReplicator        -> transactional composite returned from Open
        |-- V1 replicator      -> transport, membership execution, quorum, streams
        `-- V2 runtime         -> log, transactions, provider state and copy
              `-- IStateProvider2 instances supplied by the service
```

The cluster selects roles, epochs and membership. `fube-runtime` validates
control calls and supplies partition access. The [composite](../../crates/libs/fube-txn/src/kernel/composite.rs)
delegates to one normally constructed V1 replicator. V2 is its state provider:
it submits opaque logical records, consumes operation streams and supplies
progress, epoch, data-loss and copy callbacks. It does not decide quorum.

Production and tests use the same public V1 contracts. No private engine
access, qualification dependency, replacement control object or queue reset.
Native libraries belong in a separate test oracle, not the Rust service.

## Target component ownership

These are responsibilities, not a requirement for a task, mutex or crate per
native class. [KernelManager](../../crates/libs/fube-txn/src/kernel/processor.rs)
coordinates log publication, transactions and dispatch.
[VolatileRuntime](../../crates/libs/fube-txn/src/kernel/runtime.rs) coordinates
lifecycle, provider transitions and readiness across stream generations.

| Native responsibility | Owns | Current starting point |
|---|---|---|
| TransactionalReplicator | Public facade and lower-first lifecycle | [Composite](../../crates/libs/fube-txn/src/kernel/composite.rs), [provider owner](../../crates/libs/fube-txn/src/kernel/runtime_owner.rs) |
| LoggingReplicator | Role changes, primary establishment, admission and shutdown | [Primary election](../../crates/libs/fube-txn/src/kernel/primary_election.rs), [runtime](../../crates/libs/fube-txn/src/kernel/runtime.rs), [lower adapter](../../crates/libs/fube-txn/src/kernel/runtime_lower.rs) |
| ReplicatedLogManager / LogManager | Ordered publication, epochs, log positions and flush | [Replicated log](../../crates/libs/fube-txn/src/kernel/replicated_log_manager.rs), [memory log](../../crates/libs/fube-txn/src/kernel/memory_log.rs) |
| TransactionManager / TransactionMap | Begin, incremental operations, End, pending chains and completion | [Transaction manager](../../crates/libs/fube-txn/src/kernel/transaction_manager.rs), [map](../../crates/libs/fube-txn/src/kernel/map.rs) |
| LogRecordsDispatcher | Barrier groups, per-transaction ordering and role pauses | [Dispatcher](../../crates/libs/fube-txn/src/kernel/log_records_dispatcher.rs) |
| OperationProcessor / VersionManager | Apply, Unlock, faults and visibility | [Operation processor](../../crates/libs/fube-txn/src/kernel/operation_processor.rs), [versions](../../crates/libs/fube-txn/src/kernel/version.rs) |
| SecondaryDrainManager | Copy and replication ingestion, ACKs and drain completion | [Secondary drain](../../crates/libs/fube-txn/src/kernel/secondary_drain_manager.rs), [copy codec](../../crates/libs/fube-txn/src/kernel/copy_codec.rs) |
| CheckpointManager / LogTruncationManager | Checkpoint selection, stability, log retention and truncation | [Checkpoint manager](../../crates/libs/fube-txn/src/kernel/checkpoint_manager.rs), [size policy](../../crates/libs/fube-txn/src/kernel/log_truncation_manager.rs), [copy sender](../../crates/libs/fube-txn/src/kernel/copy_sender.rs) |
| StateManager / MetadataManager | Provider lifecycle, metadata, name locks, routing and provider checkpoints | [State manager](../../crates/libs/fube-txn/src/kernel/state_manager.rs), [registry](../../crates/libs/fube-txn/src/kernel/registry.rs), [provider directory](../../crates/libs/fube-txn/src/kernel/provider.rs) |

## Behavior to preserve

**Progress.** A log sequence number (LSN) identifies a position, not a
transaction outcome. Keep the assigned tail, local flush, quorum completion,
provider Apply, visible version and stable LSN distinct. The progress getter
named "last committed" reports the log tail. A volatile ACK is not disk sync.

**Ordering.** V1 can assign an LSN before an earlier record reaches the
upper log. Record the transaction link at admission, but write and dispatch
only the contiguous prefix. A primary epoch update drains in-flight
publications and actual gaps. It never waits for an unassigned LSN to
materialize. A new epoch marker shares the tail LSN; it is not replicated.

**Writes.** The [transaction](../../crates/libs/fube-txn/src/kernel/transaction.rs)
caches the first operation. The transaction manager submits incremental
records and observes the commit or abort decision. Validate the primary
chain before V1 assigns an LSN. Apply may precede quorum.
Providers own isolation and operation contexts. A canceled observer cannot
roll back accepted work or release another owner's context.

**Copy.** V2 opts into copy through the latest assigned LSN. Pin a completed
checkpoint and enough history to reconstruct outstanding transactions.
Install provider state, progress metadata and the log suffix in order. A
checkpoint may extend the copy beyond the requested horizon. Handle overlap
with live replication without applying a record twice or resetting V1 progress.
Lower Build completion alone does not establish upper readiness.

**Roles.** Idle-to-active waits for copy, not the end of a live replication
stream. Promotion to primary drains both streams and quiesces processing.
Demotion starts a fresh stream generation. Old tasks must not publish into a
new role. Readability follows native role and partition rules, not a blanket
wait for every background operation.

### Primary establishment

After draining the previous role, [promotion][promote] snapshots pending
Begin records. V2 starts [reconciliation][reconcile] before changing provider
roles. The role callback does not wait for reconciliation to finish.

- With pending transactions, replicate an abort End for each inherited chain
  using the original ID. Do not erase the map manually or insert an
  establishment barrier ahead of those aborts.
- Otherwise, attempt a barrier even without a client write. A racing
  [client write][first-write] and the promotion task share one election.
  Admission establishes the primary. Only a winning promotion task waits for
  barrier processing; an async client commit can reach Apply before quorum.

Retirement cancels retries and drains accepted work. An accepted End already
removed its pending chain. If completion fails, Rust stops the worker rather
than submitting a duplicate End. The native loop retries failed End calls
while eligible; compare this failure case before claiming interoperability.

## Volatile audit

The first pass compared promotion, transaction completion and secondary drain
against SF source `887a7e5bd2de155adab9d4a74c68faa9e691ee0f` in the local
fork. The [original design pin][sf] is a separate reference. Continue the
source comparison in each phase; neither revision is deployed evidence.

1. **Promotion (corrected).** Before the fix, no-write promotion left an
   empty replica at LSN 1 or an inherited Begin/Operation pending at LSN 3.
   [Role tests](../../crates/libs/fube-txn/src/kernel/phase2_tests.rs)
   check the barrier and abort records. [Admission tests](../../crates/libs/fube-txn/src/kernel/runtime_tests.rs)
   cover retry, retirement and first-write progress with quorum withheld.
2. **Secondary drain.** Log-only copy now skips overlapping records like Full
   copy and live replication. A gap used to stall the only reader waiting for
   its own missing LSN. Reject it before batch admission. The [native drain][drain]
   can overlap flush ACKs; the volatile writer settles contiguous flushes
   inline. Release each capture before polling again. Revisit scheduling
   for asynchronous storage.
3. **Truncation (corrected).** A stable LSN could allow reclamation after a
   failed writer skipped the TruncateHead flush. The [pressure tests](../../crates/libs/fube-txn/src/kernel/phase3_tests.rs)
   distinguish allocation rejection, flush failure and reader-delayed release.
4. **Provider lifecycle (corrected).** Secondary insert used to publish before
   Recover succeeded. Role None skipped retained deleted providers. Registry
   replay also lacked name-lock contexts and rewrote duplicate delete LSNs.
   [Registry tests](../../crates/libs/fube-txn/src/kernel/phase4_registry_tests.rs)
   cover replay ownership and cleanup.
5. **Log pressure (known limit).** The default 50 MiB checkpoint interval
   exceeds even the 16 MiB maximum volatile log. Test sustained progress with
   reachable thresholds and exhaustion with defaults. Make any change to
   public defaults a separate decision.

## Refactor plan

Work within `fube-txn`. For each phase, compare the relevant native code,
write a failing regression for each demonstrated mismatch, then move the
decision and its state together. Keep behavior-only fixes distinguishable
from mechanical extraction. Retain existing components where they already
own the right state.

| Phase | Work | Exit evidence |
|---|---|---|
| 0 | Initial source audit above; extend it as each component moves. | Distinguish reproduced defects, scheduling differences and unsupported features. |
| 1 | Implemented primary establishment and retirement. | Verify both no-write branches, first-write progress, retries and generation retirement without relying on a specific role-return LSN. |
| 2 | Extracted ReplicatedLogManager; V1 admission and physical storage remain separate. | Queue-full consumes no LSN. Gaps preserve append order, epoch updates wait only for admitted work, and writer failure retains the assigned record. |
| 3 | Extracted TransactionManager and guarded primary chain admission. | Invalid chains consume no LSN. Independent transactions interleave; dropping a waiter does not abandon Apply, replication or Unlock. |
| 4 | Extracted LogRecordsDispatcher and corrected the role-change pause. | Independent chains overlap. A pause drains the active group's barrier Apply, not quorum, and prevents the next group from starting. |
| 5 | Extracted OperationProcessor and corrected log fault reporting and stability waits. | Apply and quorum remain independent. Faults wake checkpoint and truncation waiters without advancing stability. |
| 6 | Extracted SecondaryDrainManager and unified state and log replay. | One capture reaches the next barrier. Overlap applies once, gaps fail before append, and interrupted copy and failed flushes preserve their distinct ACK and cleanup rules. |
| 7 | Separated checkpoint and truncation lifetimes from size policy. | Reachable thresholds trigger checkpoints and old-transaction aborts. Reclamation waits for successful flush, stability and pinned readers. |
| 8 | Separated StateManager provider callbacks from registry metadata and locks. | Primary locks survive to Dispose, secondary locks to Unlock. Hierarchy, copied IDs, delayed deletion and partial-open cleanup are exercised offline. |
| 9 (A2) | Qualified a volatile three-Rust-replica deployment on SF 11.8.121.4. | [Live evidence](FubeTxnA2.md#observed-results): interleaved writes, no-write promotion, access loss, checkpoint pressure, interrupted Full copy, unavailable quorum and pending-work failover. |
| 10 (B) | Build a separate native V2 test service with the same small provider. | Test both primary directions and role swaps. Compare native record bytes, copy stages, progress, Apply/Unlock and failures, not only final values. |

Run the [offline checks](FubeTxnA0.md#verification) throughout. Record the
exact source, binary, provider, settings and scenarios for each deployment.
Neither source inspection nor the classic V1 oracle proves V2 interoperability.

## Later work

**Persistent recovery (C)** requires durable local and remote flush rules,
crash-safe checkpoint and copy publication, recovery of transaction chains,
progress-vector reconciliation, false-progress undo and rejoin. Keep persisted
Open disabled until crash, corruption and restart tests pass. A file-backed log
alone is insufficient.

**Provider products (D)** such as TStore and Reliable Concurrent Queue need
their own isolation, serialization and compatibility tests. Atomic operations,
managed formats, change handlers, backup/restore and native disk compatibility
are separate capabilities, not prerequisites for the ordinary volatile port.

[sf]: https://github.com/microsoft/service-fabric/tree/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator
[promote]: https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/loggingreplicator/LoggingReplicatorImpl.cpp#L989-L1076
[first-write]: https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/loggingreplicator/LoggingReplicatorImpl.cpp#L611-L735
[reconcile]: https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/loggingreplicator/LoggingReplicatorImpl.cpp#L1110-L1245
[drain]: https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/loggingreplicator/SecondaryDrainManager.cpp#L787-L961
