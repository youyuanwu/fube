# Replication, storage and Reliable Collections roadmap

**Next: B7, coordinate in-place restore during `OnDataLoss`.** Full and
incremental backup, chain discovery and standalone KTL reconstruction are
implemented. Replica restore still returns `NotImplemented`.

Keep this backlog in priority order. When a milestone passes its acceptance
checks, move it to the implemented list and link the component documentation
and tests. Record native interoperability separately from Rust-only results.

## Implemented milestones

| Area | Implemented scope |
|---|---|
| [Classic replication](FubeData.md) | V1 replication, acknowledgments, catch-up, copy and persisted copy context. [Native V1 qualification](FubeData.md#executed-qualification) does not establish V2 interoperability. |
| [Transactional replication](FubeTxn.md) | Ordinary and [atomic operations](FubeTxn.md#atomic-operations), State Manager, checkpoints, recovery, [persisted Build and rejoin](FubeTxn.md#durable-secondary-build), promotion and failover. |
| [KTL storage](FubeLog.md) | RVD containers, logical streams, marked recovery, truncation and exclusive resumption. Hosted V2 uses dedicated logs. |
| [TStore](FubeStore.md) | Transactions, locking, snapshots, notifications, checkpoint files, lazy recovery, copy, sweeping, consolidation and compaction. |
| [Reliable Collections](FubeStore.md#reliable-state-manager) | Typed dictionary registration, lookup, removal, enumeration, conditional operations and [Clear](FubeStore.md#clear). |
| [Checkpoint backup and restore](FubeTxn.md#state-manager-checkpoint-backup-and-restore) | [TStore file transfer](FubeStore.md#provider-checkpoint-backup-and-restore), registry and active-provider backup, in-place provider restore, restore token and interrupted-restore cleanup. |
| [B1: backup files](FubeTxn.md#standalone-v2-backup-files) | Streaming `lr/backup.log`, `backup.metadata` and `incremental.metadata`. [Tests](../../crates/libs/fube-txn/tests/storage/backup.rs) compare OpenSF `da1d4462` C++ serializer fixtures and exercise Rust KTL export, multi-block reads and corrupt files. No native replica interoperability claim. |
| [B2: backup completion](FubeTxn.md#backup-completion-records) | Type-6 replication, ordered barrier, checkpoint history, restart and false-progress invalidation. [Failure traces](../../crates/libs/fube-txn/src/kernel/trace_tests.rs) and [hosted recovery](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) exercise marker processing independently of upload. |
| [B3: full backup](FubeTxn.md#full-replica-backup) | Consistent provider snapshot, pinned KTL export, stability barrier, upload and completion marker. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) cover a spanning transaction, staged checkpoint, callback outcomes, overlap and demotion. |
| [B4: incremental backup](FubeTxn.md#incremental-replica-backup) | Parent-linked logical suffixes, retained epoch and log requirements, and accumulated size enforcement. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/incremental.rs) cover continuation after restart, same-LSN updates, rejection and truncation. |
| [B5: restore-chain discovery](FubeTxn.md#restore-chain-discovery) | Select and verify the newest full-rooted chain without modifying files. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/restore_chain.rs) cover divergent retries, broken ancestry, shared-LSN epochs, missing files and corruption. |
| [B6: KTL reconstruction](FubeTxn.md#rebuilding-a-ktl-log-from-backups) | Rebuild a fresh stream, recompute links and validate the recovered frontiers. [Tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/rebuild.rs) cover full-only and incremental replay, clipped prefixes, pending transactions, restart and continued writing. |

## Priority 1: replica backup and restore

Use the existing [public contracts](../../crates/libs/fube-txn/src/replicator.rs)
and [backup types](../../crates/libs/fube-txn/src/types.rs). The references
below are relative to `src/prod/src/data/txnreplicator/` at SF revision
`887a7e5bd2de155adab9d4a74c68faa9e691ee0f`. Unless noted, files are in
`loggingreplicator/`.

| ID | Work and prerequisites | Acceptance checks | SF reference |
|---|---|---|---|
| B7 | Complete in-place restore coordination (B6 and the existing State Manager transfer). | Require persisted state and an active `OnDataLoss` callback. Test Safe versus Force, interruption at each destructive stage and successful promotion. Delete `restore.token` only after log recovery and promotion. | `BackupManager.cpp:418-559,1840-1905`, `LoggingReplicatorImpl.cpp:251-335` |
| B8 | Complete public V2 and Reliable State Manager APIs (B3, B4, B7). | Exercise the default and explicit options through a public consumer. Cover overlapping calls, role loss, timeout, cancellation, dropped observers and callback failures. Restore multiple dictionary schemas and verify subsequent replication. | `LoggingReplicatorImpl.cpp:458-575`, `common/BackupInfo.cpp`, `common/BackupVersion.cpp` |

## Priority 2: Reliable Collections

Use `src/prod/src/managed/Microsoft.ServiceFabric.Data.Impl/Collections/` for
collection semantics and `src/prod/src/data/tstore/` for native store behavior.

- [ ] **Reliable Queue.** Trace `DistributedQueue.cs` and its provider
  hierarchy. Verify FIFO order, Peek, transactional enqueue/dequeue, abort,
  enumeration, copy and restart.
- [ ] **Reliable Concurrent Queue.** Trace `ReliableConcurrentQueue/ReliableConcurrentQueue.cs`
  separately. Verify its ordering guarantees, concurrent consumers, waits,
  cancellation and recovery rather than assuming Reliable Queue semantics.
- [ ] **Dictionary and TStore gaps.** Compare enumeration options, comparer
  and serializer selection, and `NoLock` and `ReadPast` with SF. Require
  contention tests and consistent ordering across recovery and copy before
  exposing new options.

## Priority 3: KTL logging

- [ ] **Shared and dedicated logs.** Trace `src/prod/src/ktllogger/sys/ktlshim/OverlayStream.cpp`
  and `OverlayStreamFS.cpp`. Verify reconciliation after interruption during
  destaging, including duplicate records and gaps.
- [ ] **Alias management.** Replace the [dedicated-file alias approximation](FubeTxn.md#durable-full-copy-log-replacement)
  with native alias semantics. Test interrupted replacement and removal
  without changing sibling streams.
- [ ] **Pressure and reclamation.** Exercise multiple streams under shared-log
  pressure. Verify that truncation respects pinned readers and durable
  completion boundaries before reclaiming space.

## Alignment and verification

- Keep provider lifecycle and registration in State Manager, transaction
  ordering in V2, and collection semantics in TStore and `fube-rc`. Audit
  each milestone against the SF implementation, not just its API names.
- Preserve [public V1 boundaries](FubeTxn.md#ownership) in production and
  tests. Keep KTL independent of replication and collection types. Run the
  [architecture checks](../../tests/offline/test_runtime_replication_boundary.py).
- Follow the [test tiers](../Development.md). Use focused format fixtures,
  model replicas and process-exit tests for durable transitions. Run affected
  Rust suites, formatting, Clippy and Rustdoc before marking work complete.

**Deferred:** mixed-native V2 peers, managed-format interoperability, mounting
Rust-written logs in a native KTL logger, and additional live onebox
qualification. Running Rust replicas under native SF is not a substitute for
these checks. A full port of the simulated FM, node RA and Hosting components
is outside this roadmap.
