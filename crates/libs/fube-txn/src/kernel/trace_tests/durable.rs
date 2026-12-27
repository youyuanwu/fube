use super::*;
use crate::{
    kernel::{
        log_manager::DurableLog,
        log_truncation_manager::LogTruncationManager,
        secondary_drain_manager::SecondaryDrainManager,
        state_manager::MetadataManager,
        test_support::{raw_operation, CallbackKind, CallbackPlan, Journal},
    },
    storage::{
        AsyncPhysicalLogWriter, InformationEvent, PhysicalLogReader, PhysicalLogWriter, Recovery,
        StateManagerCheckpoint,
    },
    LogSettings,
};
use fube_data::{IOperation, IOperationStream};
use fube_log::{Geometry, RvdContainer, RvdWriter, SharedLog};
use futures_util::FutureExt;
use std::{fs, path::PathBuf};
use uuid::Uuid;

struct File(PathBuf, Uuid, Uuid);

impl Drop for File {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

async fn durable(role: ProcessingRole) -> (Arc<LoggingReplicator>, Arc<PointProvider>, File) {
    durable_with_size(role, 1 << 20).await
}

async fn durable_with_size(
    role: ProcessingRole,
    size: u64,
) -> (Arc<LoggingReplicator>, Arc<PointProvider>, File) {
    durable_with_staging(role, size, None).await
}

async fn durable_with_staging(
    role: ProcessingRole,
    size: u64,
    staging: Option<Arc<SharedLog>>,
) -> (Arc<LoggingReplicator>, Arc<PointProvider>, File) {
    durable_with_options(role, size, staging, LogSettings::default()).await
}

async fn durable_with_options(
    role: ProcessingRole,
    size: u64,
    staging: Option<Arc<SharedLog>>,
    settings: LogSettings,
) -> (Arc<LoggingReplicator>, Arc<PointProvider>, File) {
    let id = Uuid::new_v4();
    let file = File(
        std::env::temp_dir().join(format!("kernel-{id}")),
        id,
        Uuid::new_v4(),
    );
    fs::create_dir(&file.0).unwrap();
    let mut container = RvdWriter::create_sparse(
        &file.0.join("log"),
        id,
        "V2",
        size,
        Geometry {
            max_streams: 2,
            max_record_size: 65536,
            max_queued_write_depth: 65536,
        },
    )
    .unwrap();
    if let Some(shared) = staging {
        container = container.with_staging(shared, false).unwrap();
    }
    PhysicalLogWriter::create(&mut container, file.2).unwrap();
    let read_ahead = settings.read_ahead_bytes();
    let reader = PhysicalLogReader::with_read_ahead(
        container.recovered_logical_stream(file.2).unwrap(),
        read_ahead,
    );
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    let files = StateManagerCheckpoint::recover(&file.0, id, 1, &plan).unwrap();
    let vector = plan.info().vector.clone();
    let completed = crate::kernel::memory_log::Checkpoint::recovered(&reader, plan.info()).unwrap();
    let writer = AsyncPhysicalLogWriter::resume_with_read_ahead(container, file.2, read_ahead)
        .await
        .unwrap();
    let point = PointProvider::preinitialized("fabric:/point");
    let provider: Arc<dyn IStateProvider2> = point.clone();
    let providers = [(7, provider)];
    let state_manager = StateManager::new(
        std::sync::Weak::<crate::TransactionalReplicator>::new(),
        MetadataManager::new(None, &providers).unwrap(),
        None,
        Default::default(),
        (id, 1),
        file.0.clone(),
    );
    let policy = LogTruncationManager::new(&LogSettings {
        checkpoint_mb: 1,
        min_log_mb: 1,
        ..settings
    })
    .unwrap();
    let manager = LoggingReplicator::established(
        state_manager.clone(),
        Arc::new(ControlledLower::new(2)),
        role,
        0,
        Arc::new(RetryRuntime::default()),
    );
    manager.configure_live_log(
        policy,
        settings.enable_secondary_commit_apply_acknowledgement,
    );
    manager.log.install_durable(DurableLog {
        writer,
        completed,
        state_manager,
        files,
        checkpoints: manager.checkpoints().unwrap().clone(),
        vector,
        last_atomic_redo_lsn: 0,
        pending_head: None,
    });
    (manager, point, file)
}

async fn pressure(manager: &LoggingReplicator, point: &PointProvider, key: i64, stabilize: bool) {
    pressure_bytes(manager, point, key, stabilize, 530_000).await;
}

async fn pressure_bytes(
    manager: &LoggingReplicator,
    point: &PointProvider,
    key: i64,
    stabilize: bool,
    bytes: usize,
) {
    let tx = manager.new_transaction().unwrap();
    add_bytes(point, &tx, key, bytes);
    let commit = tx.commit();
    manager.replication(manager.tail(), Ok(()));
    let barrier = manager.barrier(0).unwrap();
    manager.flush(Ok(()));
    observe(commit).await.unwrap();
    if stabilize {
        manager.replication(barrier.node.lsn(), Ok(()));
        barrier.processing.wait().await;
    }
    tx.dispose().unwrap();
}

fn add_bytes(point: &PointProvider, tx: &Transaction, key: i64, bytes: usize) {
    let context = point.stage(tx, key, key * 10).unwrap();
    tx.add_operation(
        None,
        Some(OperationData::new(vec![vec![0; bytes]]).unwrap()),
        Some(PointProvider::payload(key, key * 10)),
        7,
        Some(context),
    )
    .unwrap();
}

async fn checkpoint(
    manager: &LoggingReplicator,
) -> Arc<crate::kernel::logging_replicator::Activity> {
    let tail = manager.tail();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(begin) = manager.records().into_iter().find(|activity| {
                activity.node.lsn() == tail
                    && matches!(activity.node.record().kind, RecordKind::BeginCheckpoint)
            }) {
                begin
                    .checkpoint_entered
                    .wait()
                    .await
                    .as_ref()
                    .clone()
                    .unwrap();
                return begin;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("checkpoint did not enter dispatch")
}

#[tokio::test]
async fn a_flush_covers_only_the_buffered_prefix_on_both_logs() {
    let (disk, _, _file) = durable(ProcessingRole::Secondary).await;
    let memory = LoggingReplicator::fresh(
        StateManager::preinitialized([], None).unwrap(),
        Arc::new(RetryRuntime::default()),
        None,
    );
    memory.open_memory(512 * 1024).unwrap();
    memory.set_role(crate::ReplicaRole::ActiveSecondary);
    for manager in [memory, disk] {
        group_tick(&manager);
        let first = manager.activity(2);
        assert!(!first.flush.is_completed());
        manager.flush(Ok(()));
        // On the current-thread executor the disk drain hasn't run yet.
        // The next insert must still require its own flush request.
        group_tick(&manager);
        let second = manager.activity(3);
        assert!(first.result.wait().await.is_ok());
        manager.wait_flushed(2).await.unwrap();
        assert!(!second.flush.is_completed());
        assert_eq!(manager.version(), 2);
        manager.flush(Ok(()));
        assert!(second.result.wait().await.is_ok());
        manager.wait_flushed(3).await.unwrap();
        assert_eq!(manager.version(), 3);
        assert!(manager
            .information(InformationEvent::Closed)
            .unwrap()
            .result
            .wait()
            .await
            .is_ok());
    }
}

#[tokio::test]
async fn a_failed_marker_settles_the_buffer_waiting_for_the_next_group() {
    let (manager, _, _file) = durable(ProcessingRole::Primary).await;
    let first = manager.barrier(0).unwrap();
    manager.flush(Err(Error::InvalidInput("failed current marker")));
    // The current-thread drain has not yet run. This later record is not
    // covered by the request and cannot rely on another group after failure.
    let later = manager.barrier(0).unwrap();
    assert!(first.flush.wait().await.is_err());
    let result = tokio::time::timeout(Duration::from_secs(2), later.flush.wait())
        .await
        .unwrap();
    assert!(matches!(
        result.as_ref(),
        Err(Error::InvalidInput("failed current marker"))
    ));
    manager.replication(first.node.lsn(), Ok(()));
    manager.replication(later.node.lsn(), Ok(()));
    assert!(later.result.wait().await.is_err());
}

#[tokio::test]
async fn unstable_truncate_head_keeps_the_old_ktl_prefix() {
    let (manager, point, file) = durable_with_size(ProcessingRole::Primary, 6 << 20).await;
    for key in 1..=4 {
        pressure(&manager, &point, key, key != 4).await;
        if key == 2 {
            checkpoint(&manager).await.processing.wait().await;
        }
    }
    let begin = checkpoint(&manager).await;
    assert_eq!(manager.stable(), 7);
    let close = manager.information(InformationEvent::Closed).unwrap();
    assert!(close.result.wait().await.is_ok());
    begin.processing.wait().await;
    manager.replication(9, Ok(()));
    manager.activity(9).processing.wait().await;
    let log = RvdContainer::open(&file.0.join("log"), file.1).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = PhysicalLogReader::new(log.open_logical_stream(&directory, file.2).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().checkpoint_lsn, 5);
    assert!(plan.info().head.position > 0);
    assert_eq!(reader.start(), 0);
    assert!(reader.read_at(0).unwrap().is_some());
}

fn hold_complete(point: &PointProvider) -> (Completion<()>, Completion<()>) {
    let entered = Completion::new();
    let release = Completion::new();
    point.inject_callback(
        CallbackKind::Complete,
        CallbackPlan {
            gate: Some(release.clone()),
            on_enter: Some(Arc::new({
                let entered = entered.clone();
                move || {
                    entered.complete(Ok(()));
                }
            })),
            ..Default::default()
        },
    );
    (entered, release)
}

#[tokio::test]
async fn durable_throttle_counts_buffered_and_flushing_bytes_without_blocking_end_or_barrier() {
    let (manager, point, _file) = durable_with_size(ProcessingRole::Primary, 10 << 20).await;
    let (entered, release) = hold_complete(&point);
    pressure(&manager, &point, 1, true).await;
    pressure(&manager, &point, 2, true).await;
    let begin = checkpoint(&manager).await;
    tokio::time::timeout(Duration::from_secs(3), entered.wait())
        .await
        .unwrap();

    let usage = || manager.log.inner.pressure(manager.stable()).unwrap();
    let tx = manager.new_transaction().unwrap();
    for key in 3..=5 {
        add_bytes(&point, &tx, key, 800_000);
    }
    let wire = manager.lower.attempts().last().unwrap().wire.bytes();
    let overhead = wire - 800_000 + 40;
    let limit = 4 << 20;
    add_bytes(&point, &tx, 6, limit - usage().tail as usize - overhead);
    assert_eq!(usage().tail, limit as u64);
    add(&point, &tx, 7, 70);
    let tail = manager.tail();
    let bytes = usage().tail;
    assert!(bytes > limit as u64);
    assert_eq!(usage().pending_flush_bytes, 0);
    code(point.write(&tx, 7, 8, 80), Status::ServiceTooBusy);

    let next = manager.new_transaction().unwrap();
    add(&point, &next, 9, 90);
    manager.flush(Ok(()));
    assert_eq!(usage().tail, bytes);
    assert!(usage().pending_flush_bytes > 3_000_000);
    code(point.write(&next, 7, 10, 100), Status::ServiceTooBusy);
    assert_eq!(manager.tail(), tail);
    assert_eq!(manager.lower.attempts().len() as i64, tail - 1);
    manager.wait_flushed(tail).await.unwrap();
    code(point.write(&next, 7, 10, 100), Status::ServiceTooBusy);
    let commit = tx.commit();
    let barrier = manager.barrier(manager.stable()).unwrap();
    assert_eq!(barrier.node.lsn(), tail + 2);
    for lsn in 6..=tail + 2 {
        manager.replication(lsn, Ok(()));
    }
    manager.flush(Ok(()));
    observe(commit).await.unwrap();
    barrier.processing.wait().await;
    tx.dispose().unwrap();
    release.complete(Ok(()));
    begin.processing.wait().await;
    add(&point, &next, 10, 100);
    let commit = next.commit();
    let barrier = manager.barrier(manager.stable()).unwrap();
    for lsn in tail + 3..=barrier.node.lsn() {
        manager.replication(lsn, Ok(()));
    }
    manager.flush(Ok(()));
    observe(commit).await.unwrap();
    barrier.processing.wait().await;
    next.dispose().unwrap();
    checkpoint(&manager).await.processing.wait().await;
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    assert_eq!(usage().pending_flush_bytes, 0);
}

#[tokio::test]
async fn durable_throttle_aborts_old_primary_without_waiting_for_a_checkpoint_barrier() {
    let (manager, point, _file) = durable_with_size(ProcessingRole::Primary, 10 << 20).await;
    let tx = manager.new_transaction().unwrap();
    for key in 1..=5 {
        add_bytes(&point, &tx, key, 850_000);
    }
    for lsn in 2..=6 {
        manager.replication(lsn, Ok(()));
    }
    manager.flush(Ok(()));
    manager.wait_flushed(6).await.unwrap();
    // Pressure without checkpoint/truncation should admit the operation and
    // schedule a real End for the old Begin, even before any group commit.
    add(&point, &tx, 6, 60);
    manager.replication(7, Ok(()));
    tokio::time::timeout(Duration::from_secs(3), async {
        while manager.tail() < 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let abort = manager.activity(8);
    assert!(matches!(abort.node.record().kind,
        RecordKind::End { transaction_id, committed: false } if transaction_id == tx.get_transaction_id()
    ));
    manager.replication(8, Ok(()));
    let barrier = manager.barrier(1).unwrap();
    manager.replication(9, Ok(()));
    manager.flush(Ok(()));
    assert!(barrier.result.wait().await.is_ok());
    assert!(abort.result.wait().await.is_ok());
    checkpoint(&manager).await.processing.wait().await;
    assert!(!point.is_locked(1));
    tx.dispose().unwrap();
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
}

#[tokio::test]
async fn durable_throttle_write_cache_only_counts_requested_flushes() {
    let (manager, _, _file) = durable(ProcessingRole::Secondary).await;
    // Share the payload and hold the drain: exercise the native 300 MiB
    // threshold without allocating or physically writing that much data.
    let mut record = Record {
        lsn: 2,
        kind: begin_kind(2, true, 1, 10),
    };
    let overhead = record.encode().unwrap().bytes() + 40 + 4;
    let RecordKind::Begin { undo, .. } = &mut record.kind else {
        unreachable!()
    };
    *undo = Some(OperationData::new(vec![vec![0; (1 << 20) - overhead]]).unwrap());
    for lsn in 2..=301 {
        record.lsn = lsn;
        let RecordKind::Begin { transaction_id, .. } = &mut record.kind else {
            unreachable!()
        };
        *transaction_id = lsn;
        manager.replay_decoded(record.clone()).unwrap();
    }
    let checkpoints = manager.checkpoints().unwrap();
    checkpoints.throttle().unwrap();
    let _drain = manager.log.flush(&manager, Ok(()));
    assert_eq!(
        manager.log.inner.pressure(1).unwrap().pending_flush_bytes,
        300 << 20
    );
    checkpoints.throttle().unwrap();
    group_tick(&manager);
    checkpoints.throttle().unwrap();
    let _queued = manager.log.flush(&manager, Ok(()));
    code(checkpoints.throttle(), Status::ServiceTooBusy);
    group_tick(&manager);
    assert!(manager.lower.attempts().is_empty());
}

#[tokio::test]
async fn old_primary_chain_defers_checkpoint_until_its_logged_abort() {
    let (manager, point, _file) = durable_with_size(ProcessingRole::Primary, 8 << 20).await;
    pressure(&manager, &point, 1, true).await;
    let tx = manager.new_transaction().unwrap();
    add(&point, &tx, 10, 100);
    add(&point, &tx, 11, 110);
    manager.replication(4, Ok(()));
    manager.replication(5, Ok(()));
    pressure(&manager, &point, 2, true).await;

    tokio::time::timeout(Duration::from_secs(3), async {
        while manager.tail() < 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("old primary transaction did not submit its abort");
    let abort = manager.activity(8);
    assert!(matches!(abort.node.record().kind,
        RecordKind::End { transaction_id, committed: false } if transaction_id == tx.get_transaction_id()
    ));
    assert!(manager
        .records()
        .iter()
        .all(|a| !matches!(a.node.record().kind, RecordKind::BeginCheckpoint)));
    assert!(point.is_locked(10));
    manager.replication(8, Ok(()));
    let barrier = manager.barrier(7).unwrap();
    manager.replication(9, Ok(()));
    manager.flush(Ok(()));
    assert!(barrier.result.wait().await.is_ok());
    let begin = checkpoint(&manager).await;
    assert_eq!(begin.node.lsn(), 9);
    begin.processing.wait().await;
    assert!(abort.result.wait().await.is_ok());
    assert!(!point.is_locked(10));
    assert!(point.versions(10).is_empty());
    tx.dispose().unwrap();
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
}

fn replay_padded(manager: &LoggingReplicator, bytes: usize) {
    let lsn = manager.tail() + 1;
    let mut kind = begin_kind(lsn, true, lsn, lsn * 10);
    let RecordKind::Begin { undo, .. } = &mut kind else {
        unreachable!()
    };
    *undo = Some(OperationData::new(vec![vec![0; bytes]]).unwrap());
    manager.replay_decoded(Record { lsn, kind }).unwrap();
}

async fn advertise_stable(manager: &LoggingReplicator) {
    let last_stable_lsn = manager.tail();
    let barrier = manager
        .replay_decoded(Record {
            lsn: last_stable_lsn + 1,
            kind: RecordKind::Barrier { last_stable_lsn },
        })
        .unwrap();
    manager.flush(Ok(()));
    barrier.result.wait().await.as_ref().clone().unwrap();
}

#[tokio::test]
async fn durable_secondary_pressure_counts_buffered_and_requested_bytes_at_a_stable_checkpoint() {
    let (manager, point, _file) = durable_with_size(ProcessingRole::Secondary, 10 << 20).await;
    let checkpoints = manager.checkpoints().unwrap();
    let (entered, release) = hold_complete(&point);
    replay_padded(&manager, 530_000);
    replay_padded(&manager, 530_000);
    group_tick(&manager);
    manager.flush(Ok(()));
    let begin = checkpoint(&manager).await;
    advertise_stable(&manager).await;
    // Wait for the End marker so the measured tail can't change during sizing.
    tokio::time::timeout(Duration::from_secs(3), entered.wait())
        .await
        .unwrap();
    let usage = || manager.log.inner.pressure(manager.stable()).unwrap();
    let initial = usage().tail;
    replay_padded(&manager, 800_000);
    let overhead = usage().tail - initial - 800_000;
    replay_padded(&manager, 800_000);
    replay_padded(&manager, 800_000);
    replay_padded(&manager, ((4 << 20) - usage().tail - overhead) as usize);
    assert_eq!(usage().tail, 4 << 20);
    assert!(checkpoints.block_secondary().now_or_never().is_some());
    replay_padded(&manager, 1);
    assert!(checkpoints.block_secondary().now_or_never().is_none());
    manager.flush(Ok(()));
    assert!(usage().pending_flush_bytes > 3_000_000);
    let blocked = checkpoints.block_secondary();
    tokio::pin!(blocked);
    assert!(futures_util::poll!(&mut blocked).is_pending());
    manager.wait_flushed(manager.tail()).await.unwrap();
    assert!(futures_util::poll!(&mut blocked).is_pending());
    release.complete(Ok(()));
    blocked.await;
    assert!(begin.processing.is_completed());
    let closed = manager.information(InformationEvent::Closed).unwrap();
    assert!(closed.result.wait().await.is_ok());
}

#[tokio::test]
async fn durable_secondary_pressure_waits_for_earlier_readers_but_not_the_reclaim_write() {
    let (manager, _, _file) = durable_with_size(ProcessingRole::Secondary, 10 << 20).await;
    let log = &manager.log.inner;
    let checkpoints = manager.checkpoints().unwrap();
    let target = crate::kernel::copy_codec::CopyContext::volatile_null(1);
    let pin = log.select_durable_copy(1, &target).unwrap().unwrap();
    let other = log.select_durable_copy(1, &target).unwrap().unwrap();
    // Leave a flushed index before the first checkpoint's replay start.
    replay_padded(&manager, 530_000);
    manager.flush(Ok(()));
    manager.wait_flushed(manager.tail()).await.unwrap();
    replay_padded(&manager, 530_000);
    group_tick(&manager);
    manager.flush(Ok(()));
    let begin = checkpoint(&manager).await;
    advertise_stable(&manager).await;
    begin.processing.wait().await;
    for _ in 0..6 {
        replay_padded(&manager, 650_000);
        manager.flush(Ok(()));
        manager.wait_flushed(manager.tail()).await.unwrap();
    }
    let pressure = log.pressure(manager.stable()).unwrap();
    assert!(pressure.tail - pressure.head > 4 << 20);
    let (lsn, position) = pressure.blocked_head.unwrap();
    assert!(lsn > manager.stable() && position > pin.start);
    assert!(checkpoints.block_secondary().now_or_never().is_some());

    advertise_stable(&manager).await;
    let begin = checkpoint(&manager).await;
    // The new, unstable checkpoint takes precedence over the stable head.
    assert!(manager.stable() >= lsn && manager.stable() < begin.node.lsn());
    assert!(checkpoints.block_secondary().now_or_never().is_some());
    advertise_stable(&manager).await;
    begin.processing.wait().await;
    let latest = log.select_durable_copy(1, &target).unwrap().unwrap();
    assert!(latest.start >= position);
    let pump = checkpoints.clone();
    let blocked = tokio::spawn(async move { pump.block_secondary().await });
    checkpoints.secondary_blocked.wait().await;
    drop(pin);
    assert!(checkpoints.block_secondary().now_or_never().is_none());
    tokio::task::yield_now().await;
    assert!(!blocked.is_finished());
    drop(other);
    tokio::time::timeout(Duration::from_secs(2), blocked)
        .await
        .unwrap()
        .unwrap();
    assert!(log
        .pressure(manager.stable())
        .unwrap()
        .blocked_head
        .is_none());
    let closed = manager.information(InformationEvent::Closed).unwrap();
    assert!(closed.result.wait().await.is_ok());
}

#[tokio::test]
async fn old_secondary_chain_waits_for_the_replicated_end_then_checkpoints() {
    let (manager, point, _file) = durable_with_size(ProcessingRole::Secondary, 8 << 20).await;
    manager
        .replay_decoded(Record {
            lsn: 2,
            kind: begin_kind(88, false, 10, 100),
        })
        .unwrap();
    for _ in 0..2 {
        replay_padded(&manager, 530_000);
    }
    group_tick(&manager);
    // A later boundary proves the drain evaluated the first barrier.
    group_tick(&manager);
    manager.flush(Ok(()));
    assert!(manager.activity(6).result.wait().await.is_ok());
    assert!(manager
        .records()
        .iter()
        .all(|a| !matches!(a.node.record().kind, RecordKind::BeginCheckpoint)));
    assert_eq!(manager.map.pending()[0].transaction_id(), Some(88));
    assert!(manager.lower.attempts().is_empty());

    manager
        .replay_decoded(Record {
            lsn: 7,
            kind: RecordKind::End {
                transaction_id: 88,
                committed: true,
            },
        })
        .unwrap();
    group_tick(&manager);
    manager.flush(Ok(()));
    let begin = checkpoint(&manager).await;
    assert!(manager
        .checkpoints()
        .unwrap()
        .pending_checkpoint()
        .is_some());
    advertise_stable(&manager).await;
    begin.processing.wait().await;
    assert_eq!(point.completed_checkpoint().unwrap()[&10], 100);
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
}

#[tokio::test]
async fn head_stays_before_the_completed_checkpoints_pending_begin_even_after_commit() {
    let (manager, point, file) = durable_with_size(ProcessingRole::Primary, 8 << 20).await;
    pressure(&manager, &point, 1, true).await;
    pressure(&manager, &point, 2, true).await;
    checkpoint(&manager).await.processing.wait().await;
    pressure(&manager, &point, 3, true).await;
    let tx = manager.new_transaction().unwrap();
    add(&point, &tx, 10, 100);
    add(&point, &tx, 11, 110);
    manager.replication(8, Ok(()));
    manager.replication(9, Ok(()));
    // Cross the checkpoint interval without aging the pending Begin past half of it.
    pressure_bytes(&manager, &point, 4, true, 520_000).await;
    checkpoint(&manager).await.processing.wait().await;
    let commit = tx.commit();
    manager.replication(12, Ok(()));
    let barrier = manager.barrier(0).unwrap();
    manager.replication(13, Ok(()));
    manager.flush(Ok(()));
    observe(commit).await.unwrap();
    barrier.processing.wait().await;
    tx.dispose().unwrap();
    pressure(&manager, &point, 5, true).await;
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());

    let log = RvdContainer::open(&file.0.join("log"), file.1).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = PhysicalLogReader::new(log.open_logical_stream(&directory, file.2).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().checkpoint_lsn, 11);
    assert!(reader.start() > 0 && reader.start() < plan.info().replay_start);
    assert_eq!(plan.info().head.position, reader.start());
    let mut redo = Vec::new();
    plan.replay(|op| {
        redo.push((op.lsn, op.commit_lsn));
        Ok(())
    })
    .unwrap();
    assert_eq!(redo, [(8, 12), (9, 12), (14, 14)]);
}

#[tokio::test]
async fn durable_partial_copy_preserves_epoch_and_only_sends_the_missing_suffix() {
    let (manager, point, _file) = durable_with_options(
        ProcessingRole::Primary,
        1 << 20,
        None,
        LogSettings {
            read_ahead_cache_size_kb: 1,
            ..Default::default()
        },
    )
    .await;
    let log = &manager.log.inner;
    let fresh = log.copy_context(2, manager.tail()).unwrap();
    let epoch = crate::Epoch {
        data_loss_number: 1,
        configuration_number: 2,
    };
    let marker = manager.update_epoch(epoch, 1, 9, 42).unwrap().unwrap();
    manager.flush(Ok(()));
    assert!(marker.result.wait().await.is_ok());
    let mut records = log.pin_copy(1, manager.tail(), &fresh).unwrap().unwrap();
    assert!(records.checkpoint().is_none());
    let retained = log.copy_context(2, manager.tail()).unwrap();
    pressure_bytes(&manager, &point, 1, true, 100_000).await;
    let limit = (1024, 1 << 20);
    let batch_kb = LogSettings::default().copy_batch_size_kb;
    let batch = records
        .next_batch(manager.tail(), limit, batch_kb)
        .await
        .unwrap()
        .unwrap();
    let decoded = Record::decode_batch(&OperationData::new(batch).unwrap()).unwrap();
    assert_eq!(decoded, [marker.node.record().clone()]);
    assert!(records
        .next_batch(manager.tail(), limit, batch_kb)
        .await
        .unwrap()
        .is_none());
    let mut suffix = log.pin_copy(1, manager.tail(), &retained).unwrap().unwrap();
    assert!(suffix.checkpoint().is_none());
    let mut copied = Vec::new();
    while let Some(batch) = suffix
        .next_batch(manager.tail(), limit, batch_kb)
        .await
        .unwrap()
    {
        let decoded = Record::decode_batch(&OperationData::new(batch).unwrap()).unwrap();
        copied.push(decoded.iter().map(|r| r.lsn).collect::<Vec<_>>());
    }
    assert_eq!(copied, [vec![1, 2], vec![3]]);
    // The 100 KB Begin ends one bounded disk read, not the 128 KiB packet.
    let mut larger = log.pin_copy(1, manager.tail(), &retained).unwrap().unwrap();
    let batch = larger
        .next_batch(manager.tail(), limit, 128)
        .await
        .unwrap()
        .unwrap();
    let decoded = Record::decode_batch(&OperationData::new(batch).unwrap()).unwrap();
    assert_eq!(decoded.iter().map(|r| r.lsn).collect::<Vec<_>>(), [1, 2, 3]);
    let mut retained = log.copy_context(2, manager.tail()).unwrap();
    assert!(log
        .pin_copy(1, manager.tail(), &retained)
        .unwrap()
        .is_none());
    // The first bounded disk read contains only covered operations. It
    // must not look like EOS or hide an epoch at the shared tail.
    let next_epoch = crate::Epoch {
        configuration_number: 3,
        ..epoch
    };
    let next = manager.update_epoch(next_epoch, 3, 9, 43).unwrap().unwrap();
    manager.flush(Ok(()));
    assert!(next.result.wait().await.is_ok());
    let mut retry = log.pin_copy(1, manager.tail(), &retained).unwrap().unwrap();
    let batch = retry
        .next_batch(manager.tail(), limit, batch_kb)
        .await
        .unwrap()
        .unwrap();
    let decoded = Record::decode_batch(&OperationData::new(batch).unwrap()).unwrap();
    assert_eq!(decoded, [next.node.record().clone()]);
    retained.tail += 1;
    let mut rollback = log.pin_copy(1, manager.tail(), &retained).unwrap().unwrap();
    assert_eq!(rollback.false_progress(), Some(3));
    let batch = rollback
        .next_batch(manager.tail(), limit, batch_kb)
        .await
        .unwrap()
        .unwrap();
    let decoded = Record::decode_batch(&OperationData::new(batch).unwrap()).unwrap();
    assert_eq!(decoded, [next.node.record().clone()]);
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
}

#[tokio::test]
async fn backup_false_progress_invalidates_the_chain_only_when_the_marker_is_cut() {
    for cut in [3, 4] {
        let (manager, point, _file) = durable(ProcessingRole::Secondary).await;
        let first = backup(1);
        let second = backup(3);
        for history in [first, second] {
            manager
                .replay_decoded(Record {
                    lsn: manager.tail() + 1,
                    kind: RecordKind::Backup(history),
                })
                .unwrap();
            group_tick(&manager);
        }
        finish(&manager).await;
        assert_eq!(manager.operations.backups.checkpoint(5), Some(second));
        manager.truncate_tail(cut).await.unwrap();
        let expected = if cut == 4 {
            second
        } else {
            crate::storage::backup::History::EMPTY
        };
        assert_eq!(manager.operations.backups.checkpoint(cut), Some(expected));
        assert!(point.events().is_empty());
        assert!(manager
            .information(InformationEvent::Closed)
            .unwrap()
            .result
            .wait()
            .await
            .is_ok());
    }
}

async fn divergent_secondary() -> (Arc<LoggingReplicator>, Arc<PointProvider>, File) {
    let (manager, point, file) = durable(ProcessingRole::Secondary).await;
    let kinds = [
        begin_kind(10, false, 1, 20),
        op_kind(10, 1, 30),
        begin_kind(11, false, 2, 40),
        begin_kind(12, true, 3, 50),
        RecordKind::End {
            transaction_id: 10,
            committed: true,
        },
        RecordKind::End {
            transaction_id: 11,
            committed: false,
        },
        begin_kind(13, false, 4, 80),
        RecordKind::Barrier { last_stable_lsn: 3 },
    ];
    for mut kind in kinds {
        let lsn = manager.tail() + 1;
        if let RecordKind::Begin { undo, metadata, .. }
        | RecordKind::Operation { undo, metadata, .. } = &mut kind
        {
            *undo = Some(PointProvider::payload(if lsn == 5 { 3 } else { 1 }, -lsn));
            *metadata = Some(named::encode(7, Some(&PointProvider::payload(0, lsn))).unwrap());
        }
        manager.replay_decoded(Record { lsn, kind }).unwrap();
    }
    let epoch = crate::Epoch {
        data_loss_number: 1,
        configuration_number: 2,
    };
    let last = manager.update_epoch(epoch, 9, 2, 42).unwrap().unwrap();
    manager.flush(Ok(()));
    last.result.wait().await.as_ref().clone().unwrap();
    assert_eq!(manager.epoch(), epoch);
    assert_eq!(point.versions(1).len(), 2);
    assert_eq!(point.versions(3).len(), 1);
    (manager, point, file)
}

#[tokio::test]
async fn atomic_rollback_rejects_redo_only_before_undoing_any_later_operation() {
    let (manager, point, _file) = durable(ProcessingRole::Secondary).await;
    for (lsn, redo_only) in [(2, true), (3, false)] {
        manager
            .replay_decoded(Record {
                lsn,
                kind: RecordKind::Operation {
                    transaction_id: -lsn,
                    redo_only,
                    metadata: Some(named::encode(7, None).unwrap()),
                    redo: Some(PointProvider::payload(lsn, lsn * 10)),
                    undo: (!redo_only).then(|| PointProvider::payload(lsn, -lsn)),
                },
            })
            .unwrap();
    }
    group_tick(&manager);
    finish(&manager).await;
    let before = point.events().len();
    code(manager.truncate_tail(1).await, Status::InvalidOperation);
    assert_eq!(point.events().len(), before);
    manager.truncate_tail(2).await.unwrap();
    assert!(point.versions(3).is_empty());
    assert_eq!(point.versions(2)[0].value, 20);
    assert_eq!(
        &point.events()[before..],
        [
            PointEvent::Apply {
                operation: 3,
                commit: 3,
                transaction: -3,
                key: 3,
                role: ApplyContext::SecondaryFalseProgress,
                metadata: None,
                value: -3,
            },
            PointEvent::Unlock {
                capture: 3,
                transaction: -3
            },
        ]
    );
    assert_eq!(manager.log.inner.copy_context(2, 2).unwrap().atomic_redo, 2);
    manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap();
}

#[tokio::test]
async fn durable_rollback_reverses_decisions_and_continues_both_reopened_chains() {
    let (manager, point, file) = divergent_secondary().await;
    let before = point.events().len();
    manager.truncate_tail(4).await.unwrap();
    assert_eq!(
        (manager.tail(), manager.stable(), manager.version()),
        (4, 4, 4)
    );
    assert_eq!(lsns(manager.map.pending()), [2, 4]);
    assert!(manager.map.unstable().is_empty());
    let context = manager.log.inner.copy_context(2, 4).unwrap();
    assert_eq!(context.tail, 4);
    assert_eq!(context.vector, crate::kernel::memory_log::zero_vector());
    assert_eq!(manager.epoch(), context.vector[0].epoch);
    assert!(point.versions(1).is_empty() && point.versions(3).is_empty());
    let events = point.events();
    let undo = &events[before..];
    assert_eq!(undo.len(), 6);
    for (index, operation, commit, transaction, key) in
        [(0, 3, 6, 10, 1), (1, 2, 6, 10, 1), (4, 5, 5, 12, 3)]
    {
        assert_eq!(
            undo[index],
            PointEvent::Apply {
                operation,
                commit,
                transaction,
                key,
                role: ApplyContext::SecondaryFalseProgress,
                metadata: Some(PointProvider::payload(0, operation)),
                value: -operation,
            }
        );
    }
    for (index, capture, transaction) in [(2, 4, 10), (3, 5, 10), (5, 6, 12)] {
        assert_eq!(
            undo[index],
            PointEvent::Unlock {
                capture,
                transaction
            }
        );
    }
    for (transaction_id, committed) in [(10, true), (11, false)] {
        manager
            .replay_decoded(Record {
                lsn: manager.tail() + 1,
                kind: RecordKind::End {
                    transaction_id,
                    committed,
                },
            })
            .unwrap();
    }
    manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap();
    assert!(manager.map.pending().is_empty());
    assert_eq!(point.versions(1).last().unwrap().value, 30);
    assert_eq!(point.versions(1).last().unwrap().commit, 5);
    assert!(manager.lower.attempts().is_empty());
    let log = RvdWriter::resume(&file.0.join("log"), file.1).unwrap();
    let reader = PhysicalLogReader::new(log.recovered_logical_stream(file.2).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().tail_lsn, 6);
    assert!(plan.info().pending.is_empty());
    let mut redo = Vec::new();
    plan.replay(|op| {
        redo.push((op.lsn, op.commit_lsn));
        Ok(())
    })
    .unwrap();
    assert_eq!(redo, [(2, 5), (3, 5)]);
    assert_eq!(
        reader
            .records()
            .filter(|r| matches!(
                r.as_ref().unwrap().data,
                crate::storage::RecordData::TruncateTail
            ))
            .count(),
        1
    );
}

#[tokio::test]
async fn durable_rollback_failure_drains_captures_and_never_cuts_the_log() {
    for fail_apply in [true, false] {
        let (manager, point, file) = divergent_secondary().await;
        let before = point.events().len();
        if fail_apply {
            point.inject_apply(ApplyPlan::default());
            point.inject_apply(ApplyPlan {
                result: Err(Status::InvalidOperation.error()),
                ..ApplyPlan::default()
            });
        } else {
            point.inject_unlock(Err(Status::InvalidOperation.error()));
        }
        point.inject_unlock(Err(Status::InvalidParameter.error()));
        code(manager.truncate_tail(4).await, Status::InvalidOperation);
        let events = point.events();
        let suffix = &events[before..];
        assert_eq!(suffix.len(), if fail_apply { 3 } else { 4 });
        assert!(suffix[2..].iter().all(|event| matches!(
            event,
            PointEvent::Unlock {
                transaction: 10,
                ..
            }
        )));
        assert_eq!(point.versions(3).len(), 1);
        assert_eq!(manager.faults.reported().len(), 1);
        assert!(manager.faults.log_error().is_none());
        assert!(manager.open_activity_gate().is_err());
        let log = RvdWriter::resume(&file.0.join("log"), file.1).unwrap();
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(file.2).unwrap());
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        assert_eq!(plan.info().tail_lsn, 9);
        assert_eq!(plan.info().vector.len(), 2);
    }
}

#[tokio::test]
async fn durable_rollback_rejects_unsettled_pinned_and_stable_history_before_apply() {
    let (manager, point, _file) = divergent_secondary().await;
    let before = point.events();
    for target in [2, 9, 10] {
        code(
            manager.truncate_tail(target).await,
            Status::InvalidOperation,
        );
    }
    manager.set_role(crate::ReplicaRole::ActiveSecondary);
    code(manager.truncate_tail(4).await, Status::InvalidOperation);
    manager.set_role(crate::ReplicaRole::IdleSecondary);
    let pin = manager
        .log
        .inner
        .select_durable_copy(2, &crate::kernel::copy_codec::CopyContext::volatile_null(1))
        .unwrap()
        .unwrap();
    assert!(manager.truncate_tail(4).await.is_err());
    assert_eq!(point.events(), before);
    let window = pin.read(pin.start).await.unwrap();
    assert!(window.record(pin.start).unwrap().is_some());
    drop(pin);
    assert!(!manager.faults.is_closing());
    manager
        .replay_decoded(Record {
            lsn: 10,
            kind: begin_kind(14, true, 5, 100),
        })
        .unwrap();
    code(manager.truncate_tail(4).await, Status::InvalidOperation);
    assert_eq!(point.events(), before);
    manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap();
}

#[tokio::test]
async fn durable_reader_pins_marked_history_until_release_without_stopping_writes() {
    reader_pin_scenario(None).await;
}

#[tokio::test]
async fn shared_ring_wrap_preserves_a_pinned_dedicated_copy_range() {
    let id = Uuid::new_v4();
    let root = File(
        std::env::temp_dir().join(format!("shared-{id}")),
        id,
        Uuid::new_v4(),
    );
    fs::create_dir(&root.0).unwrap();
    let path = root.0.join("shared");
    let geometry = Geometry {
        max_streams: 3,
        max_record_size: 65536,
        max_queued_write_depth: 65536,
    };
    let shared = Arc::new(SharedLog::create_sparse(&path, id, 1 << 20, geometry).unwrap());
    let (peer, point, _file) =
        durable_with_staging(ProcessingRole::Primary, 8 << 20, Some(shared.clone())).await;
    pressure(&peer, &point, 1, true).await;
    reader_pin_scenario(Some(shared.clone())).await;
    pressure(&peer, &point, 2, true).await;
    checkpoint(&peer).await.processing.wait().await;
    let closed = peer.information(InformationEvent::Closed).unwrap();
    closed.result.wait().await.as_ref().clone().unwrap();
    drop(shared);
    let log = RvdContainer::open(&path, id).unwrap();
    let recovered = log.recover_physical_log().unwrap().unwrap();
    assert!(recovered.directory.lowest_lsn > 1 << 20);
    for &stream in recovered
        .directory
        .streams
        .keys()
        .filter(|&&id| id != fube_log::CHECKPOINT_STREAM_ID)
    {
        let index = log
            .recover_stream_index(&recovered.directory, stream)
            .unwrap();
        assert!(index.asns.is_empty());
    }
}

async fn reader_pin_scenario(staging: Option<Arc<SharedLog>>) {
    use crate::kernel::copy_codec::CopyContext;
    let (manager, point, file) =
        durable_with_staging(ProcessingRole::Primary, 8 << 20, staging).await;
    let log = &manager.log.inner;
    let target = CopyContext::volatile_null(1);
    let pin = log.select_durable_copy(1, &target).unwrap().unwrap();
    let position = pin.start;
    for key in 1..=9 {
        pressure(&manager, &point, key, true).await;
        if key % 2 == 0 {
            checkpoint(&manager).await.processing.wait().await;
        }
    }
    assert!(log.copy_context(1, manager.tail()).unwrap().head > 0);
    let window = pin.read(position).await.unwrap();
    let mut next = position;
    while let Some(record) = window.record(next).unwrap() {
        assert_eq!(record.position, next);
        assert!(record.lsn <= 1);
        next = record.next_position;
    }
    assert_eq!(next, pin.end);
    let latest = log.select_durable_copy(1, &target).unwrap().unwrap();
    assert_eq!(latest.checkpoint.as_ref().unwrap().lsn, manager.tail() - 2);
    assert!(latest.start > position);
    code(
        manager.checkpoints().unwrap().throttle(),
        Status::ServiceTooBusy,
    );
    drop(pin);
    manager.checkpoints().unwrap().throttle().unwrap();
    pressure(&manager, &point, 10, true).await;
    checkpoint(&manager).await.processing.wait().await;
    assert!(latest.read(position).await.is_err());
    let cached = latest.read(latest.start).await.unwrap();
    assert!(latest
        .cached_record(&cached, latest.start)
        .unwrap()
        .is_some());
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    assert!(latest.read(latest.start).await.is_err());
    assert!(latest.cached_record(&cached, latest.start).is_err());
    let container = RvdWriter::resume(&file.0.join("log"), file.1).unwrap();
    let reader = PhysicalLogReader::new(container.recovered_logical_stream(file.2).unwrap());
    assert!(reader.start() > position && reader.start() <= latest.start);
    reader.validate().unwrap();
}

#[tokio::test]
async fn checkpoints_reuse_the_ring_and_recover_from_a_retained_index() {
    const SIZE: u64 = 6 << 20;
    let (manager, point, file) = durable_with_size(ProcessingRole::Primary, SIZE).await;
    let epoch = crate::Epoch {
        data_loss_number: 1,
        configuration_number: 2,
    };
    let marker = manager.update_epoch(epoch, 1, 9, 42).unwrap().unwrap();
    manager.flush(Ok(()));
    assert!(marker.result.wait().await.is_ok());
    for key in 1..=17 {
        pressure(&manager, &point, key, true).await;
        if key % 2 == 0 {
            checkpoint(&manager).await.processing.wait().await;
            assert!(manager.faults.log_error().is_none());
        }
    }
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    assert!(manager
        .records()
        .iter()
        .all(|activity| activity.node.lsn() > 5));
    drop(manager);
    let mut container = RvdWriter::resume(&file.0.join("log"), file.1).unwrap();
    let reader = PhysicalLogReader::new(container.recovered_logical_stream(file.2).unwrap());
    assert!(reader.end() > SIZE);
    assert!(reader.start() > SIZE);
    assert!(reader.read_at(0).is_err());
    reader.validate().unwrap();
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().head.position, reader.start());
    assert_eq!(plan.info().head.epoch, epoch);
    assert_eq!(plan.info().vector.last().unwrap().epoch, epoch);
    assert_eq!(plan.info().checkpoint_lsn, 33);
    let mut redo = Vec::new();
    plan.replay(|op| {
        redo.push((op.lsn, op.commit_lsn));
        Ok(())
    })
    .unwrap();
    assert_eq!(redo, [(34, 34)]);
    let mut writer = PhysicalLogWriter::resume(&mut container, file.2).unwrap();
    let next = writer
        .append(crate::storage::RecordData::Barrier(35))
        .unwrap();
    assert_eq!(next.lsn, 36);
    assert_eq!(writer.flush().unwrap(), next.next_position);
}

#[tokio::test]
async fn close_retires_unstable_prepare_without_perform_or_end() {
    let (manager, point, file) = durable_with_size(ProcessingRole::Primary, 8 << 20).await;
    pressure(&manager, &point, 1, true).await;
    pressure(&manager, &point, 2, false).await;
    let begin = checkpoint(&manager).await;
    let prepared = begin.checkpoint_prepared.lock().unwrap().clone().unwrap();
    prepared.wait().await;
    assert_eq!(manager.stable(), 3);
    assert!(!begin.apply.is_completed());
    let close = manager.information(InformationEvent::Closed).unwrap();
    assert!(close.result.wait().await.is_ok());
    begin.processing.wait().await;
    manager.replication(5, Ok(()));
    manager.activity(5).processing.wait().await;
    assert!(!point.events().iter().any(|event| matches!(
        event,
        PointEvent::Callback {
            kind: CallbackKind::Perform,
            ..
        }
    )));
    assert!(!file.0.join("StateManager.tmp").exists());
    assert!(!manager.faults.is_closing());
    let log = RvdContainer::open(&file.0.join("log"), file.1).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = PhysicalLogReader::new(log.open_logical_stream(&directory, file.2).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().checkpoint_lsn, 0);
}

#[tokio::test]
async fn size_checkpoint_freezes_pending_chain_and_publishes_after_provider_completion() {
    let (manager, point, file) = durable_with_size(ProcessingRole::Primary, 8 << 20).await;
    pressure(&manager, &point, 1, true).await;
    assert!(manager
        .records()
        .iter()
        .all(|r| !matches!(r.node.record().kind, RecordKind::BeginCheckpoint)));
    let pending = manager.new_transaction().unwrap();
    add(&point, &pending, 3, 30);
    add(&point, &pending, 4, 40);
    manager.replication(4, Ok(()));
    manager.replication(5, Ok(()));
    let entered = Completion::new();
    let release = Completion::new();
    point.inject_callback(
        CallbackKind::Complete,
        CallbackPlan {
            gate: Some(release.clone()),
            on_enter: Some(Arc::new({
                let entered = entered.clone();
                move || {
                    entered.complete(Ok(()));
                }
            })),
            ..Default::default()
        },
    );
    pressure_bytes(&manager, &point, 2, true, 520_000).await;
    let begin = checkpoint(&manager).await;
    assert_eq!(begin.node.lsn(), 7);
    tokio::time::timeout(Duration::from_secs(3), entered.wait())
        .await
        .unwrap();
    assert!(file.0.join("StateManager.tmp").is_file());
    assert!(point.completed_checkpoint().is_none());
    assert!(!begin.processing.is_completed());

    // A blocked Complete must not hold the writer or the log ordering lock.
    let commit = pending.commit();
    manager.replication(8, Ok(()));
    let barrier = manager.barrier(0).unwrap();
    manager.replication(9, Ok(()));
    manager.flush(Ok(()));
    observe(commit).await.unwrap();
    barrier.processing.wait().await;
    pending.dispose().unwrap();
    release.complete(Ok(()));
    begin.processing.wait().await;
    assert_eq!(
        point.completed_checkpoint().unwrap(),
        [(1, 10), (2, 20)].into()
    );
    assert!(!file.0.join("StateManager.tmp").exists());
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    drop(manager);

    let log = RvdContainer::open(&file.0.join("log"), file.1).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = PhysicalLogReader::new(log.open_logical_stream(&directory, file.2).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().checkpoint_lsn, 7);
    assert!(plan.info().complete_checkpoint.is_some());
    let registry = StateManagerCheckpoint::recover(&file.0, file.1, 1, &plan).unwrap();
    assert_eq!(registry.metadata().len(), 1);
    assert_eq!(registry.metadata()[0].name, "fabric:/point");
    let mut redo = Vec::new();
    plan.replay(|op| {
        redo.push((op.lsn, op.commit_lsn));
        Ok(())
    })
    .unwrap();
    assert_eq!(redo, [(4, 8), (5, 8)]);
}

#[tokio::test]
async fn failed_registry_staging_publishes_copy_snapshot_but_not_a_durable_end() {
    let (manager, point, file) = durable_with_size(ProcessingRole::Primary, 8 << 20).await;
    let temporary = file.0.join("StateManager.tmp");
    fs::write(&temporary, b"occupied").unwrap();
    pressure(&manager, &point, 1, true).await;
    pressure(&manager, &point, 2, true).await;
    checkpoint(&manager).await.processing.wait().await;
    assert!(manager.faults.is_closing());
    assert_eq!(manager.state_manager.checkpoint_metadata()[0].id, 7);
    assert_eq!(fs::read(&temporary).unwrap(), b"occupied");
    assert!(point.completed_checkpoint().is_none());
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    drop(manager);

    let log = RvdContainer::open(&file.0.join("log"), file.1).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = PhysicalLogReader::new(log.open_logical_stream(&directory, file.2).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().checkpoint_lsn, 0);
    let registry = StateManagerCheckpoint::recover(&file.0, file.1, 1, &plan).unwrap();
    assert!(registry.metadata().is_empty());
    assert!(!temporary.exists());
}

#[tokio::test]
async fn provider_completion_failure_leaves_a_marked_end_for_registry_recovery() {
    let (manager, point, file) = durable_with_size(ProcessingRole::Primary, 8 << 20).await;
    point.inject_callback(
        CallbackKind::Complete,
        CallbackPlan {
            result: Err(Status::InvalidOperation.error()),
            ..Default::default()
        },
    );
    pressure(&manager, &point, 1, true).await;
    pressure(&manager, &point, 2, true).await;
    let begin = checkpoint(&manager).await;
    begin.processing.wait().await;
    assert!(manager.faults.is_closing());
    assert!(file.0.join("StateManager.tmp").exists());
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    drop(manager);

    let log = RvdContainer::open(&file.0.join("log"), file.1).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = PhysicalLogReader::new(log.open_logical_stream(&directory, file.2).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().checkpoint_lsn, 5);
    assert!(plan.info().complete_checkpoint.is_none());
    let registry = StateManagerCheckpoint::recover(&file.0, file.1, 1, &plan).unwrap();
    assert_eq!(registry.metadata()[0].id, 7);
    assert!(!file.0.join("StateManager.tmp").exists());
}

#[tokio::test]
async fn quorum_before_disk_waits_for_the_marked_chain_and_dispatch_boundary() {
    let (manager, point, file) = durable(ProcessingRole::Primary).await;
    let tx = manager.new_transaction().unwrap();
    let id = tx.get_transaction_id();
    for key in 1..=12 {
        add(&point, &tx, key, key * 10);
        manager.flush(Ok(()));
    }
    let commit = tx.commit();
    manager.flush(Ok(()));
    for lsn in 2..=14 {
        manager.replication(lsn, Ok(()));
    }
    let end = manager.activity(14);
    assert!(!end.flush.is_completed());
    assert!(!end.result.is_completed());
    assert!(point.events().is_empty());

    manager.wait_flushed(14).await.unwrap();
    assert!(end.flush.wait().await.is_ok());
    assert!(!end.apply.is_completed());
    assert!(!end.result.is_completed());
    let barrier = manager.barrier(0).unwrap();
    manager.flush(Ok(()));
    observe(commit).await.unwrap();
    assert!(barrier.flush.is_completed());
    assert_eq!(
        applies(&point),
        (2..=13).map(|lsn| (lsn, 14, id)).collect::<Vec<_>>()
    );
    assert_eq!(unlocks(&point).len(), 12);
    assert_eq!(manager.stable(), 0);
    manager.replication(15, Ok(()));
    barrier.processing.wait().await;
    assert_eq!(manager.stable(), 15);
    tx.dispose().unwrap();

    let closed = manager.information(InformationEvent::Closed).unwrap();
    assert!(closed.result.wait().await.is_ok());
    let log = RvdContainer::open(&file.0.join("log"), file.1).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = PhysicalLogReader::new(log.open_logical_stream(&directory, file.2).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().tail_lsn, 15);
    let mut replay = Vec::new();
    plan.replay(|op| {
        replay.push((op.lsn, op.commit_lsn, op.transaction_id));
        Ok(())
    })
    .unwrap();
    assert_eq!(replay, applies(&point));
    let last = reader.read_previous(reader.end()).unwrap().unwrap();
    assert_eq!(
        last.data,
        crate::storage::RecordData::Information(InformationEvent::Closed)
    );
    assert_eq!(
        last.position,
        closed
            .node
            .physical_position
            .load(std::sync::atomic::Ordering::Acquire)
    );
}

#[tokio::test]
async fn disk_failure_after_admission_skips_apply_and_waits_for_quorum_before_unlock() {
    let (manager, point, _file) = durable(ProcessingRole::Primary).await;
    let tx = manager.new_transaction().unwrap();
    let context = point.stage(tx.as_ref(), 10, 100).unwrap();
    tx.add_operation(
        None,
        Some(OperationData::new(vec![vec![0; 960_000]]).unwrap()),
        Some(PointProvider::payload(10, 100)),
        7,
        Some(context.clone()),
    )
    .unwrap();
    let commit = tx.commit();
    manager.flush(Ok(()));
    let position = manager.log.inner.current_flush().unwrap();
    let flush = manager.log.inner.wait_for_marker(position, &manager.faults);
    tokio::pin!(flush);
    assert!(futures_util::poll!(&mut flush).is_pending());
    let barrier = manager.barrier(0).unwrap();
    // The epoch joins the failing drain. Its callback waits for processing
    // but the failed receipt goes to the fault path, not back to V1.
    let epoch = crate::Epoch {
        data_loss_number: 1,
        configuration_number: 1,
    };
    manager.update_epoch_async(epoch, 3, 9).await.unwrap();
    let marker = manager.records().pop().unwrap();
    assert!(matches!(
        marker.node.record().kind,
        RecordKind::UpdateEpoch { .. }
    ));
    assert!(marker.processing.is_completed());
    assert!(marker.flush.wait().await.is_err());
    assert!(manager.faults.log_error().unwrap().is_uncertain());
    assert!(flush.await.unwrap_err().is_uncertain());
    assert!(manager.faults.is_closing());
    let activity = manager.activity(2);
    assert!(activity
        .flush
        .wait()
        .await
        .as_ref()
        .as_ref()
        .unwrap_err()
        .is_uncertain());
    assert!(barrier.apply.wait().await.is_err());
    assert!(manager.wait_flushed(2).await.unwrap_err().is_uncertain());
    assert_eq!(manager.faults.reported().len(), 1);
    assert!(point.events().is_empty());
    assert!(!activity.result.is_completed());
    manager.replication(2, Ok(()));
    manager.replication(3, Ok(()));
    code(observe(commit).await, Status::TransactionAborted);
    assert_eq!(unlocks(&point), [context.capture]);
    assert!(applies(&point).is_empty());
    assert_eq!(manager.version(), 1);
    assert_eq!(manager.stable(), 0);
    tx.dispose().unwrap();
}

struct ReplayStream {
    journal: Journal,
    items: tokio::sync::Mutex<tokio::sync::mpsc::Receiver<Arc<dyn IOperation>>>,
}

impl IOperationStream for ReplayStream {
    fn get_operation(&self, _: Cancellation) -> ApiFuture<'_, Option<Arc<dyn IOperation>>> {
        Box::pin(async {
            self.journal.lock().unwrap().push("read".into());
            Ok(self.items.lock().await.recv().await)
        })
    }
}

#[tokio::test]
async fn secondary_reads_a_ready_prefix_and_flushes_before_waiting_for_more() {
    let (manager, point, _file) = durable(ProcessingRole::Secondary).await;
    let journal = Journal::default();
    let (sender, items) = tokio::sync::mpsc::channel(2);
    for lsn in 2..=3 {
        let wire = replay_wire(begin_kind(lsn, true, lsn, 10), -1);
        sender
            .try_send(raw_operation(&journal, lsn as usize, wire.to_segments()))
            .unwrap();
    }
    let stream = Arc::new(ReplayStream {
        journal: journal.clone(),
        items: tokio::sync::Mutex::new(items),
    });
    let drain = SecondaryDrainManager::new(manager.clone());
    let work = drain.drain_replication(stream, manager.checkpoints().unwrap());
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => panic!("unexpected replication EOS: {result:?}"),
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("idle stream did not flush"),
        _ = async {
            while journal.lock().unwrap().len() < 5 {
                tokio::task::yield_now().await;
            }
        } => {}
    }
    assert_eq!(
        *journal.lock().unwrap(),
        ["read", "read", "read", "ACK:2", "ACK:3"]
    );
    assert!(manager.activity(3).flush.is_completed());
    assert!(point.events().is_empty());
    drop(sender);
    work.await.unwrap();
    assert_eq!(point.versions(3)[0].commit, 3);
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
}

#[tokio::test]
async fn secondary_commit_acks_allow_read_ahead_but_hold_eos_until_apply() {
    let (manager, point, _file) = durable_with_options(
        ProcessingRole::Secondary,
        1 << 20,
        None,
        LogSettings {
            enable_secondary_commit_apply_acknowledgement: true,
            ..Default::default()
        },
    )
    .await;
    let gate = Completion::new();
    point.inject_apply(ApplyPlan {
        gate: Some(gate.clone()),
        ..Default::default()
    });
    let journal = Journal::default();
    let (sender, items) = tokio::sync::mpsc::channel(4);
    let send = |lsn, kind| {
        let data = replay_wire(kind, -1);
        sender
            .try_send(raw_operation(&journal, lsn, data.to_segments()))
            .unwrap();
    };
    send(2, begin_kind(101, false, 1, 10));
    send(
        3,
        RecordKind::End {
            transaction_id: 101,
            committed: true,
        },
    );
    let stream = Arc::new(ReplayStream {
        journal: journal.clone(),
        items: tokio::sync::Mutex::new(items),
    });
    let drain = SecondaryDrainManager::new(manager.clone());
    let work = drain.drain_replication(stream, manager.checkpoints().unwrap());
    tokio::pin!(work);
    let acked = |lsn| journal.lock().unwrap().contains(&format!("ACK:{lsn}"));
    tokio::select! {
        result = &mut work => panic!("unexpected drain result: {result:?}"),
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("commit did not dispatch"),
        _ = async {
            while point.events().is_empty() || !acked(2) {
                tokio::task::yield_now().await;
            }
        } => {}
    }
    assert!(!acked(3));
    send(4, begin_kind(102, false, 2, 20));
    send(
        5,
        RecordKind::End {
            transaction_id: 102,
            committed: false,
        },
    );
    send(6, op_kind(-103, 3, 30));
    let mut redo = op_kind(-104, 4, 40);
    let RecordKind::Operation { redo_only, .. } = &mut redo else {
        unreachable!()
    };
    *redo_only = true;
    send(7, redo);
    drop(sender);
    tokio::select! {
        result = &mut work => panic!("EOS passed pending Apply: {result:?}"),
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("noncommit ACKs stalled"),
        _ = async {
            while !acked(5) || !manager.activity(7).flush.is_completed() {
                tokio::task::yield_now().await;
            }
        } => {}
    }
    assert!(acked(4) && !acked(3) && !acked(6) && !acked(7));
    gate.complete(Ok(()));
    tokio::time::timeout(Duration::from_secs(3), work)
        .await
        .unwrap()
        .unwrap();
    assert!(acked(3) && acked(6) && acked(7));
    assert_eq!(point.versions(1)[0].commit, 3);
    assert!(point.versions(2).is_empty());
    assert_eq!(point.versions(3)[0].commit, 6);
    assert_eq!(point.versions(4)[0].commit, 7);
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
}

#[tokio::test]
async fn secondary_settles_the_prefix_but_never_acks_bad_input_or_failed_io() {
    for malformed in [true, false] {
        let (manager, _, _file) = durable(ProcessingRole::Secondary).await;
        let journal = Journal::default();
        let (sender, items) = tokio::sync::mpsc::channel(2);
        let first = replay_wire(begin_kind(2, true, 2, 10), -1);
        sender
            .try_send(raw_operation(&journal, 2, first.to_segments()))
            .unwrap();
        let second = if malformed {
            vec![vec![0]]
        } else {
            let mut kind = begin_kind(3, true, 3, 10);
            let RecordKind::Begin { undo, .. } = &mut kind else {
                unreachable!()
            };
            *undo = Some(OperationData::new(vec![vec![0; 960_000]]).unwrap());
            replay_wire(kind, -1).to_segments()
        };
        sender.try_send(raw_operation(&journal, 3, second)).unwrap();
        drop(sender);
        let stream = Arc::new(ReplayStream {
            journal: journal.clone(),
            items: tokio::sync::Mutex::new(items),
        });
        let drain = SecondaryDrainManager::new(manager.clone());
        assert!(drain
            .drain_replication(stream, manager.checkpoints().unwrap())
            .await
            .is_err());
        let first = manager.activity(2);
        assert!(first.flush.is_completed());
        let success = first.flush.wait().await.is_ok();
        assert_eq!(journal.lock().unwrap().contains(&"ACK:2".into()), success);
        assert!(!journal.lock().unwrap().contains(&"ACK:3".into()));
        if malformed {
            assert!(success);
            assert!(manager
                .information(InformationEvent::Closed)
                .unwrap()
                .result
                .wait()
                .await
                .is_ok());
        } else {
            assert!(manager.activity(3).flush.wait().await.is_err());
        }
    }
}

#[tokio::test]
async fn copy_wait_flushes_a_late_ordered_prefix_without_a_group_barrier() {
    let (manager, _, _file) = durable(ProcessingRole::Secondary).await;
    let wait = manager.wait_flushed(3);
    tokio::pin!(wait);
    assert!(futures_util::poll!(&mut wait).is_pending());
    let later = manager
        .replay_record(replay_wire(begin_kind(3, true, 3, 30), -1), Some(3))
        .unwrap();
    assert!(futures_util::poll!(&mut wait).is_pending());
    let first = manager
        .replay_record(replay_wire(begin_kind(2, true, 2, 20), -1), Some(2))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), wait)
        .await
        .unwrap()
        .unwrap();
    assert!(first.flush.is_completed() && later.flush.is_completed());
    assert!(!later.apply.is_completed());
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
}

#[tokio::test]
async fn secondary_flush_only_covers_the_contiguous_prefix_and_precedes_apply() {
    let (manager, point, _file) = durable(ProcessingRole::Secondary).await;
    let later = manager
        .replay_record(replay_wire(begin_kind(88, true, 2, 20), -1), Some(3))
        .unwrap();
    manager.flush(Ok(()));
    settle().await;
    assert!(!later.flush.is_completed());
    let first = manager
        .replay_record(replay_wire(begin_kind(77, true, 1, 10), -1), Some(2))
        .unwrap();
    manager.flush(Ok(()));
    manager.wait_flushed(3).await.unwrap();
    assert!(first.flush.is_completed() && later.flush.is_completed());
    assert!(!later.apply.is_completed());
    assert!(point.events().is_empty());
    let epoch = crate::Epoch {
        data_loss_number: 1,
        configuration_number: 1,
    };
    let marker = manager.update_epoch(epoch, 3, 9, 42).unwrap().unwrap();
    manager.flush(Ok(()));
    assert!(marker.result.wait().await.is_ok());
    assert_eq!(point.versions(1)[0].commit, 2);
    assert_eq!(point.versions(2)[0].commit, 3);
    let removed = manager
        .information(InformationEvent::RemovingState)
        .unwrap();
    assert!(removed.result.wait().await.is_ok());
}
