use super::*;
use crate::storage::{AsyncPhysicalLogWriter, InformationEvent, PhysicalLogReader, Recovery};
use fube_log::{Geometry, RvdContainer, RvdWriter};
use std::{fs, path::PathBuf};
use uuid::Uuid;

struct File(PathBuf, Uuid, Uuid);

impl Drop for File {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}

async fn durable(role: ProcessingRole) -> (Arc<KernelManager>, Arc<PointProvider>, File) {
    let id = Uuid::new_v4();
    let file = File(
        std::env::temp_dir().join(format!("kernel-{id}.log")),
        id,
        Uuid::new_v4(),
    );
    let container = RvdWriter::create_sparse(
        &file.0,
        id,
        "V2",
        1 << 20,
        Geometry {
            max_streams: 2,
            max_record_size: 65536,
            max_queued_write_depth: 65536,
        },
    )
    .unwrap();
    let writer = AsyncPhysicalLogWriter::create(container, file.2)
        .await
        .unwrap();
    let point = PointProvider::preinitialized("fabric:/point");
    let provider: Arc<dyn IStateProvider2> = point.clone();
    let directory = ProviderDirectory::preinitialized([(7, provider)], None).unwrap();
    let manager = KernelManager::with_tail(
        directory,
        Arc::new(ControlledLower::new(2)),
        role,
        0,
        Arc::new(RetryRuntime::default()),
        1,
        Some(writer),
    );
    (manager, point, file)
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
    let log = RvdContainer::open(&file.0, file.1).unwrap();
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
    let barrier = manager.barrier(0).unwrap();
    manager.flush(Ok(()));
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
