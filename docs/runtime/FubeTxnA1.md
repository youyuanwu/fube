# Fube Txn A1: volatile service integration

A1 connects the [transaction kernel](FubeTxnA0.md) to a registered stateful
service and one public V1 replicator. This guide describes the current Rust
implementation. See the [V2 design and plan](FubeDataV2Design.md) for native
targets, known differences and qualification work.

## Construct the service replica

In the factory, capture `NativeRuntimeIntegration` for the issued partition
and replica IDs. In the replica's `open` callback, validate the open mode,
provide an `IStateProvider2Factory` and `IDataLossHandler`, then construct
the [volatile owner](../../crates/libs/fube-txn/src/runtime.rs):

```rust,ignore
mode.validate()?;
let owner = fube_txn::VolatileTransactionalReplicator::create(
    partition,
    self.native.clone(),
    endpoint,
    fube_data::Settings::default(),
    provider_factory,
    data_loss_handler,
    fube_txn::VolatileRuntimeSettings {
        work_folder: provider_work_folder,
        ..Default::default()
    },
)?;
let control = owner.into_service_replicator();
self.owner.lock().unwrap().replace(owner);
Ok(control)
```

Supply a nonempty per-replica work folder for providers. It does not enable
log persistence. Retain the owner through Close or Abort. Return the
[transactional composite](../../crates/libs/fube-txn/src/kernel/composite.rs),
not the lower replicator. Do not drive either layer's lifecycle yourself.
Construction alone does not grant read or write access.

## Use the transactional facade

Once the replica is ready, obtain `owner.transactional_replicator()`.
For example, on the primary, with a factory that recognizes `MyProvider`:

```rust,ignore
let tx = transactions.create_transaction()?;
let result = async {
    transactions.add(
        tx.clone(), "fabric:/example".into(), "MyProvider".into(),
        None, None, fube_txn::Cancellation::default(),
    ).await?;
    tx.commit().await
}.await;
let disposal = tx.dispose();
result?;
disposal?;
```

Commit does not dispose the transaction. Explicit Dispose releases retained
name locks, including after a read-only transaction or an existing GetOrAdd.
Dropping a commit future does not undo accepted records.

- [Registration](../../crates/libs/fube-txn/src/kernel/registry.rs) is
  transactional. `already_exists=false` means a create was admitted, not
  committed. Get hides transient creates but still finds transient deletes.
  Remove delays physical cleanup until the safe frontier passes.
- Providers supply their own payloads, isolation and rollback. For direct
  synchronous second and later `add_operation` calls outside service
  execution, use `native.execution().try_reserve()?.run_owned(...)`.
  The call reports actual admission, not just enqueue. Async registry
  methods resume on the host execution path internally.
- A transient loss of write access may still allow first-operation caching.
  V1 checks actual replication admission. A refused write consumes no LSN.

## Lifecycle and copy

The [runtime](../../crates/libs/fube-txn/src/kernel/runtime.rs) constructs
V1 with `supports_copy_until_latest_lsn`. Lower Open runs first. Upper Open
creates and flushes the fresh log. Initial primary progress comes from the
upper tail, not a fabricated zero followed by a queue reset.

Configuration, quorum, Build and Remove pass through the composite. Epoch
and data-loss callbacks reach the upper provider once. A lower lifecycle
failure skips the corresponding upper step. Upper Open failure aborts V1;
upper role failure fences admission without unconditionally aborting V1.
Close and Abort retain cleanup ownership even if the observer leaves.

The [state manager](../../crates/libs/fube-txn/src/kernel/state_manager.rs)
initializes children before parents and opens parents before children.
Ordinary insert replay publishes a provider only after recovery and role
callbacks succeed. Failure after Open closes it immediately, with Abort
as fallback. Full copy instead tracks each Open before recovery so that
terminal cleanup owns interrupted builds. Role None demotes active providers,
then retained deleted providers, before removing state from both sets.

The [secondary drain](../../crates/libs/fube-txn/src/kernel/secondary_drain_manager.rs)
finishes copy before reading live replication:

1. The [sender](../../crates/libs/fube-txn/src/kernel/copy_sender.rs) selects
   and pins checkpoint history under the consistency lock, then releases
   that lock before capturing provider streams.
2. With null context, Full copy sends [state, progress metadata and log
   records](../../crates/libs/fube-txn/src/kernel/copy_codec.rs) in stages
   3, 4 and 7. The [state reader](../../crates/libs/fube-txn/src/kernel/copy.rs)
   reads the four-byte stage prefix; log batches require an exact trailer.
   Empty data is not end-of-stream. Interruption after state installation
   starts does not count as a successful End.
3. Keep the progress operation until log setup and applicable checkpoint
   initiation. Preflight the entire log batch before appending. Skip older
   records and ordinary duplicates at the tail, but process an UpdateEpoch
   at the tail. Copied log batches ACK after all flush results settle, even
   on failure. A failed live replication flush does **not** get an ACK.
   Release each lower capture before polling again. This profile does not
   require commit Apply before a live ACK.
4. Idle-to-active keeps the stream generation and waits for copy completion.
   Before the provider role callback, [pause dispatch](FubeTxnA0.md#dispatch-apply-and-unlock)
   and check the last transaction group's barrier Apply result.
   Promotion drains replication too, then starts [primary reconciliation](FubeDataV2Design.md#primary-establishment).
   The log can advance without a client write. Do not assume that the
   bootstrap LSN is still current when the role callback returns.

## Limits and unsupported paths

| Resource | Current profile |
|---|---|
| Shared volatile log | 8 MiB default; 512 KiB to 16 MiB. No reserved space for End, Barrier or maintenance. |
| Checkpoint and minimum log | 50 MiB each by default. Truncation and throttle factors are 2 and 4. |
| [Transaction limits](../../crates/libs/fube-txn/src/kernel/limits.rs) | 16 live owners, 4 MiB cached data, 64 transaction lock contexts. |
| [Admission](../../crates/libs/fube-txn/src/kernel/runtime_lower.rs) | 32 payload captures. A record plus the four-byte copy stage in its own segment must fit the lower operation limit. |

**The default log can fill before size-based maintenance runs.** The
[public integration test](../../crates/libs/fube-txn/tests/public_runtime.rs)
uses `checkpoint_mb: 1` and `min_log_mb: 1` with an 8 MiB log to exercise
maintenance. This is a test profile, not a guarantee of progress at capacity.

Atomic and redo-only operations, managed formats, false-progress undo,
persisted recovery, backup, restore and public change handlers are unsupported.
The test providers are not Reliable Collections.

## Evidence

The public integration test exercises registered Open, direct and delegated
control, provider hierarchy, ordinary transactions, dropped commit observers,
Full Build and subsequent replication. It uses the public runtime test
support, not native binaries or private V1 hooks. A fresh one-capture Build
and a repeated Build with default settings are different tests; neither
proves repeated Build progress at one capture. See the
[verification commands](FubeTxnA0.md#verification).
The separate [A2 onebox workload](FubeTxnA2.md) records deployed results
for a specific one-capture profile, not a general liveness guarantee.
