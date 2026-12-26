# Replication, storage and Reliable Collections roadmap

**Next: B1, the native V2 backup log and metadata file formats.** TStore and
State Manager can transfer checkpoints. A checkpoint alone cannot restore
transactions committed after it. The public replica backup and restore
methods still return `NotImplemented`.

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

## Priority 1: replica backup and restore

Use the existing [public contracts](../../crates/libs/fube-txn/src/replicator.rs)
and [backup types](../../crates/libs/fube-txn/src/types.rs). The references
below are relative to `src/prod/src/data/txnreplicator/` at SF revision
`887a7e5bd2de155adab9d4a74c68faa9e691ee0f`. Unless noted, files are in
`loggingreplicator/`.

| ID | Work and prerequisites | Acceptance checks | SF reference |
|---|---|---|---|
| B1 | Implement readers and writers for `lr/backup.log`, `backup.metadata` and `incremental.metadata`. | Check record framing, properties, checksums and footer bytes against native fixtures. Reject truncated or corrupt blocks. Stream records without loading the entire log. | `BackupLogFile.cpp`, `BackupLogFileAsyncEnumerator.cpp`, `BackupMetadataFile.cpp` and their properties and tests |
| B2 | Replicate and recover the backup completion record. | Verify the last completed backup ID, epoch, LSN and size across replication, checkpoint, restart and false progress. A failed marker must not incorrectly advance the chain. | `logrecordlib/BackupLogRecord.cpp`, `BackupManager.cpp:1477-1583` |
| B3 | Coordinate full backup (B1, B2). | Capture `sm/` and pin the matching log range under the consistency lock. Include a transaction spanning the checkpoint. Test stability, upload acceptance, rejection and failure. Replicate the completion record only after successful upload. | `BackupManager.cpp:163-407,905-985,1151-1217` |
| B4 | Produce incremental backups (B3). | Link to the last completed backup. Check missing full backup, epoch changes, unavailable log ranges and accumulated size limits. Verify continuation after restart. | `IncrementalBackupLogRecordsAsyncEnumerator.cpp`, `BackupManager.cpp:707-785,996-1150,1331-1382` |
| B5 | Discover and validate restore chains (B1; use B3 and B4 for end-to-end fixtures). | Follow SF's selection and trimming rules. Require a self-linked full backup, matching parent IDs and increasing backup LSNs. Reject missing or corrupt files before replacing state. | `BackupFolderInfo.cpp:80-145,273-401,402-510`, `BackupFolderInfo.Test.cpp` |
| B6 | Reconstruct the KTL log from a validated chain (B5). | Restore a full backup alone and with incrementals. Verify epochs, progress vector, pending transactions and exactly-once replay of uncovered commits. Reopen and continue writing. | `LogManager.cpp`, `RecoveryManager.cpp`, `BackupManager.cpp:1585-1633` |
| B7 | Complete in-place restore coordination (B6 and the existing State Manager transfer). | Require persisted state and an active `OnDataLoss` callback. Test Safe versus Force, interruption at each destructive stage and successful promotion. Delete `restore.token` only after log recovery and promotion. | `BackupManager.cpp:418-559,1840-1905`, `LoggingReplicatorImpl.cpp:251-335` |
| B8 | Enable public V2 and Reliable State Manager APIs (B3, B4, B7). | Exercise the default and explicit options through a public consumer. Cover overlapping calls, role loss, timeout, cancellation, dropped observers and callback failures. Restore multiple dictionary schemas and verify subsequent replication. | `LoggingReplicatorImpl.cpp:458-575`, `common/BackupInfo.cpp`, `common/BackupVersion.cpp` |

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
