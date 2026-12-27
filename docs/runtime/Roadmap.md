# Replication, storage and Reliable Collections roadmap

**KTL milestones K1-K7 and V2 milestones K9-K14 are implemented for Rust replicas.**
Native KTL mounting and backup and restore interoperability remain unverified.

Keep this backlog in priority order. When a milestone passes its acceptance
checks, move it to the implemented list and link the component documentation
and tests. Record native interoperability separately from Rust-only results.

## Implemented milestones

| Area | Implemented scope |
|---|---|
| [Classic replication](FubeData.md) | V1 replication, acknowledgments, catch-up, copy and persisted copy context. [Native V1 qualification](FubeData.md#executed-qualification) does not establish V2 interoperability. |
| [Transactional replication](FubeTxn.md) | Ordinary and [atomic operations](FubeTxn.md#atomic-operations), State Manager, checkpoints, recovery, [persisted Build and rejoin](FubeTxn.md#durable-secondary-build), promotion and failover. |
| [KTL storage](FubeLog.md) | RVD containers, logical streams, marked recovery, truncation and exclusive resumption. |
| [K1: shared and dedicated recovery](FubeLog.md#shared-and-dedicated-log-recovery) | Offline reconciliation of existing logical streams. [Tests](../../crates/libs/fube-log/src/tests/logical/overlay.rs) cover interrupted destaging, duplicates, gaps, tail cuts, full logs and sibling isolation. |
| [K2: shared and dedicated writes](FubeLog.md#shared-and-dedicated-writes) | Paired logical streams, asynchronous destaging and dedicated-only routing. [Tests](../../crates/libs/fube-log/src/writer/overlay/write/tests.rs) cover completion ordering, crash recovery, faults, size limits and shared pressure. |
| [K3: overlay lifecycle](FubeLog.md#overlay-container-lifecycle) | Mirrored KTL `:MBInfo` sections, explicit path pairing and stream create, reopen and delete. [Tests](../../crates/libs/fube-log/src/writer/overlay/lifecycle/tests.rs) cover interrupted lifecycle and cleanup, damaged metadata, file identity and sibling isolation. |
| [K4: hosted V2 staging](FubeTxn.md#hosted-ktl-staging) | Default Linux in-process staging, `SharedLogId`/`SharedLogPath` and `OptimizeForLocalSSD`. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) cover missing staging files, custom sharing, routing changes and stream removal. |
| [K5: stream aliases](FubeLog.md#persistent-stream-aliases) | Catalog-backed GUID files for [hosted full copy and restore](FubeTxn.md#durable-full-copy-log-replacement), retaining legacy filename recovery. [Crash cases](../../crates/libs/fube-log/src/writer/overlay/lifecycle/tests.rs) and [TStore scenarios](../../crates/libs/fube-store/tests/support/persistence.rs) cover publication, backup recovery and removal. |
| [K6: pressure and reclamation](FubeLog.md#shared-pressure-and-reclamation) | Shared usage and dedicated byte throttles, full-log retry and idle-stream reclamation. [Multi-stream tests](../../crates/libs/fube-log/src/writer/overlay/write/tests.rs) cover delayed dedicated sync, FIFO release and ring wrap. [V2 tests](../../crates/libs/fube-txn/src/kernel/trace_tests/durable.rs) verify reader pins across shared reuse. |
| [K7: dedicated write coalescing](FubeLog.md#dedicated-write-coalescing) | [Worker tests](../../crates/libs/fube-log/src/writer/overlay/write/tests.rs) cover pending reads, split-record recovery, flush controls and cross-container pressure. [Allocator tests](../../crates/libs/fube-log/src/writer/overlay/memory/tests.rs) cover FIFO admission and [pool growth](FubeLog.md#coalescing-memory-pressure). |
| [K9: V2 log sizing](FubeTxn.md#dedicated-log-sizing) | SF settings validation, sparse and preallocated dedicated streams, derived retention and incremental backup limits. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) cover restart without resizing. [Ring tests](../../crates/libs/fube-log/src/tests/logical.rs) cover reclamation with reserved space. |
| [K10: buffered V2 flushing](FubeTxn.md#buffered-flush-policy) | [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) cover primary thresholds, group commit and crash recovery. [Durable traces](../../crates/libs/fube-txn/src/kernel/trace_tests/durable.rs) cover ordered copy waits, secondary read-ahead, idle flush and ACK failures. |
| [K11: secondary commit Apply acknowledgment](FubeTxn.md#secondary-commit-apply-acknowledgment) | Opt-in commit dispatch boundaries and Apply-gated ACKs. [Hosted tests](../../crates/libs/fube-txn/src/kernel/replica_lifecycle_tests.rs) cover quorum without a later barrier and copy versus live failure. [KTL tests](../../crates/libs/fube-txn/src/kernel/trace_tests/durable.rs) cover read-ahead and EOS. |
| [K12: periodic checkpoint and truncation](FubeTxn.md#periodic-checkpoint-and-truncation) | Opt-in timer and primary group commit. [Volatile tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests.rs) cover idle checkpoints and demotion. [KTL tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) cover small trims and recovery of unfinished maintenance. |
| [K13: copy log batching](FubeTxn.md#copy-log-batching) | Configurable source packets independent of physical read size. [Boundary tests](../../crates/libs/fube-txn/src/kernel/log_manager/log_records.rs) cover thresholds and V1 framing limits. [Full copy](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) and [partial copy](../../crates/libs/fube-txn/src/kernel/trace_tests/durable.rs) cover single-record packets and multi-read batches. |
| [K14: sequential log read-ahead](FubeTxn.md#sequential-log-read-ahead) | Configurable KTL recovery, copy and backup reads. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) cover disabled and bounded windows, oversized frames and pinned ends. [Backup tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/incremental.rs) cover full and incremental export with a small cache. |
| [TStore](FubeStore.md) | Transactions, locking, snapshots, notifications, checkpoint files, lazy recovery, copy, sweeping, consolidation and compaction. |
| [Reliable Collections](FubeStore.md#reliable-state-manager) | Typed dictionary registration, lookup, removal, enumeration, conditional operations and [Clear](FubeStore.md#clear). |
| [Dictionary snapshots and serializers](FubeStore.md#reliable-dictionary) | Key-only and filtered cursors, enumeration modes, exact URI and type-wide serializers. [Public tests](../../crates/libs/fube-rc/tests/dictionary/enumeration.rs) verify custom `Ord` across checkpoint, copy and reopen. |
| [TStore locking hints](FubeStore.md#key-locking-and-upgrades) | Managed `ReadPast` and `NoLock` semantics at the store layer only. [Contention tests](../../crates/libs/fube-store/tests/public_store.rs) distinguish key conflicts from store-wide timeouts and check retained grants. |
| [Reliable Queue](FubeStore.md#reliable-queue) | Typed root with two TStore children. [Public tests](../../crates/libs/fube-rc/tests/dictionary/queue.rs) cover FIFO, Peek, abort across a queue and dictionary, count, ordered enumeration, lock contention, dropped writes, removal and volatile secondary Build. |
| [Reliable Queue persistence](FubeStore.md#reliable-queue) | [Persisted replica tests](../../crates/libs/fube-rc/tests/dictionary/queue_persistence.rs) cover checkpoint and redo, process exit with uncommitted operations, secondary Build, primary swap, incremental restore and continued quorum writes. |
| [Reliable Concurrent Queue](FubeStore.md#reliable-concurrent-queue) | OpenSF's nonblocking mode. [Public tests](../../crates/libs/fube-rc/tests/dictionary/concurrent_queue.rs) cover unlock visibility, independent consumers, disposal, timeout and cancellation. [Persisted tests](../../crates/libs/fube-rc/tests/dictionary/concurrent_persistence.rs) cover pending operations at process exit, incremental restore, Build, out-of-order dequeue and promotion. |
| [Checkpoint backup and restore](FubeTxn.md#state-manager-checkpoint-backup-and-restore) | [TStore file transfer](FubeStore.md#provider-checkpoint-backup-and-restore), registry and active-provider backup, in-place provider restore, restore token and interrupted-restore cleanup. |
| [B1: backup files](FubeTxn.md#standalone-v2-backup-files) | Streaming `lr/backup.log`, `backup.metadata` and `incremental.metadata`. [Tests](../../crates/libs/fube-txn/tests/storage/backup.rs) compare OpenSF `da1d4462` C++ serializer fixtures and exercise Rust KTL export, multi-block reads and corrupt files. No native replica interoperability claim. |
| [B2: backup completion](FubeTxn.md#backup-completion-records) | Type-6 replication, ordered barrier, checkpoint history, restart and false-progress invalidation. [Failure traces](../../crates/libs/fube-txn/src/kernel/trace_tests.rs) and [hosted recovery](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) exercise marker processing independently of upload. |
| [B3: full backup](FubeTxn.md#full-replica-backup) | Consistent provider snapshot, pinned KTL export, stability barrier, upload and completion marker. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/durable.rs) cover a spanning transaction, staged checkpoint, callback outcomes, overlap and demotion. |
| [B4: incremental backup](FubeTxn.md#incremental-replica-backup) | Parent-linked logical suffixes, retained epoch and log requirements, and accumulated size enforcement. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/incremental.rs) cover continuation after restart, same-LSN updates, rejection and truncation. |
| [B5: restore-chain discovery](FubeTxn.md#restore-chain-discovery) | Select and verify the newest full-rooted chain without modifying files. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/restore_chain.rs) cover divergent retries, broken ancestry, shared-LSN epochs, missing files and corruption. |
| [B6: KTL reconstruction](FubeTxn.md#rebuilding-a-ktl-log-from-backups) | Rebuild a fresh stream, recompute links and validate the recovered frontiers. [Tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/rebuild.rs) cover full-only and incremental replay, clipped prefixes, pending transactions, restart and continued writing. |
| [B7: in-place restore](FubeTxn.md#in-place-replica-restore) | Callback-scoped Safe and Force restore, provider and log replacement, V1 progress reset and promotion. [Hosted tests](../../crates/libs/fube-txn/src/kernel/state_manager/registry_tests/restore.rs) cover replay failure, restart, subsequent writes and process exit at nine stages. |
| [B8: Reliable State Manager backup and restore](FubeStore.md#reliable-state-backup-and-restore) | Default and explicit V2 operations. [Public consumer tests](../../crates/libs/fube-rc/tests/dictionary/backup.rs) cover overlap, timeout, cancellation, upload failures, demotion with a dropped observer, Safe and Force restore across dictionary schemas, persisted Build and subsequent quorum replication. |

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

**K8: native KTL interoperability is deferred until native KTL API access
is available.** Qualification requires opening logs in both directions,
then verifying append, truncation, restart and shared/dedicated recovery.
Running Rust replicas under native SF is not a substitute for these checks.

**K15: progress-vector retention is deferred.** Fube retains the 128-entry
limit. Revisit SF's `ProgressVectorMaxEntries` and checkpoint-time trimming
when longer reconfiguration histories are needed.

**Also deferred:** coalescing performance qualification, blocking concurrent
queue mode, mixed-native V2 peers, managed-format interoperability (including
multi-item queue frames) and additional live onebox qualification. A full
port of the simulated FM, node RA and Hosting components is outside this
roadmap.
