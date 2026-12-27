use super::*;
use crate::{
    storage::backup::{History, LogReader, Metadata as BackupMetadata, RecordBody},
    BackupInfo, BackupOption, BackupVersion,
};

fn uploader(accept: bool) -> Arc<Upload> {
    let upload = Arc::new(Upload::default());
    upload.decision.complete(Ok(accept));
    upload
}

async fn incremental(owner: &TransactionalReplicator, upload: Arc<Upload>) -> Result<BackupInfo> {
    owner
        .backup_with_options(
            upload,
            BackupOption::Incremental,
            None,
            Cancellation::default(),
        )
        .await
}

async fn require_full(owner: &TransactionalReplicator) {
    let upload = uploader(true);
    let error = incremental(owner, upload.clone()).await.unwrap_err();
    assert!(Status::MissingFullBackup.matches(&error), "{error:?}");
    assert!(!upload.entered.is_completed());
}

pub(super) async fn reopen(disk: &Disk, epoch: Epoch, limit_mb: u64) -> Fixture {
    let mut settings = TransactionalReplicatorSettings {
        storage: RuntimeStorage::Ktl(OpenMode::Existing),
        work_folder: disk.folder.clone(),
        ..Default::default()
    };
    settings.log.enable_incremental_backups_across_replicas = true;
    settings.log.max_accumulated_backup_log_mb = limit_mb;
    let f = Fixture::with_settings(disk.partition, 1, ReplicaRole::Primary, epoch, settings).await;
    f.runtime.runtime_lower().group_idle().await;
    f
}

fn completed(owner: &TransactionalReplicator) -> History {
    owner
        .logging
        .operations
        .backups
        .checkpoint(owner.logging.tail())
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_links_only_accepted_uploads_and_accumulates_rounded_sizes() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let mut settings = TransactionalReplicatorSettings {
        storage: RuntimeStorage::Ktl(OpenMode::Existing),
        work_folder: disk.folder.clone(),
        ..Default::default()
    };
    settings.log.read_ahead_cache_size_kb = 1;
    let f =
        Fixture::with_settings(disk.partition, 1, ReplicaRole::Primary, epoch(2), settings).await;
    let owner = &f.runtime;
    owner.runtime_lower().group_idle().await;
    require_full(owner).await;
    let full = owner.backup(uploader(true)).await.unwrap();
    let mut previous = completed(owner);
    assert_eq!(previous.backup_id, full.backup_id);
    let rejected = incremental(owner, uploader(false)).await.unwrap_err();
    assert!(Status::InvalidOperation.matches(&rejected));
    assert_eq!(completed(owner), previous);
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    let commit = write_padded_point(owner, &point, 42, 65_536).await;
    for i in 0..2 {
        let info = incremental(owner, uploader(true)).await.unwrap();
        assert_eq!(info.option, BackupOption::Incremental);
        assert_eq!(info.parent_backup_id, previous.backup_id);
        assert_ne!(info.backup_id, previous.backup_id);
        assert_eq!(info.start_version.lsn, previous.version.lsn + 1);
        assert!(info.version.lsn > previous.version.lsn);
        assert!(!info.directory.join("sm").exists());
        assert!(!info.directory.join("backup.metadata").exists());
        let metadata = BackupMetadata::read(&info.directory, info.option).unwrap();
        assert_eq!(metadata.parent_backup_id, previous.backup_id);
        assert_eq!(metadata.backup_id, info.backup_id);
        assert_eq!(metadata.version, info.version);
        let reader = LogReader::open(&info.directory, info.option).unwrap();
        assert_eq!(reader.properties().start_version, info.start_version);
        let records = reader.collect::<Result<Vec<_>>>().unwrap();
        assert!(records
            .iter()
            .all(|r| matches!(r.data, RecordBody::Logical(_) | RecordBody::Backup(_))));
        assert!(records
            .iter()
            .any(|r| r.data == RecordBody::Backup(previous)));
        assert_eq!(records.iter().any(|r| r.lsn == commit), i == 0);
        let size = fs::metadata(info.directory.join("lr/backup.log"))
            .unwrap()
            .len();
        let next = completed(owner);
        assert_eq!(next.backup_id, info.backup_id);
        assert_eq!(next.count as usize, records.len());
        assert_eq!(next.size_kb, previous.size_kb + size.div_ceil(1024) as u32);
        previous = next;
    }
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_waits_for_the_epoch_record_not_just_its_already_flushed_lsn() {
    use crate::kernel::log_manager::Flush;
    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 1).await;
    let owner = &f.runtime;
    owner.runtime_lower().group_idle().await;
    owner.backup(uploader(true)).await.unwrap();
    owner.runtime_lower().group_idle().await;
    let manager = &owner.logging;
    let epoch_record = manager
        .update_epoch(epoch(2), manager.tail(), 1, 2)
        .unwrap()
        .unwrap();
    assert!(matches!(manager.log.flush(manager, Ok(())), Flush::Drain));
    let upload = uploader(true);
    let result = owner
        .backup_with_options(
            upload.clone(),
            BackupOption::Incremental,
            Some(std::time::Duration::ZERO),
            Cancellation::default(),
        )
        .await;
    manager.log.inner.drain_durable(manager).await;
    assert!(epoch_record.result.wait().await.is_ok());
    assert!(Status::Timeout.matches(&result.unwrap_err()));
    assert!(!upload.entered.is_completed());
    require_full(owner).await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_continues_after_restart_only_with_retained_same_data_loss_history() {
    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 1).await;
    f.runtime.runtime_lower().group_idle().await;
    f.runtime.backup(uploader(true)).await.unwrap();
    let parent = incremental(&f.runtime, uploader(true)).await.unwrap();
    f.close().await;

    let f = disk.primary(OpenMode::Existing, 2).await;
    require_full(&f.runtime).await;
    assert_eq!(completed(&f.runtime).backup_id, parent.backup_id);
    f.close().await;

    let f = reopen(&disk, epoch(3), 800).await;
    let next = incremental(&f.runtime, uploader(true)).await.unwrap();
    assert_eq!(next.parent_backup_id, parent.backup_id);
    assert_eq!(next.start_version.epoch, parent.version.epoch);
    assert_eq!(next.version.epoch, epoch(3));
    let records = LogReader::open(&next.directory, next.option)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert!(records.iter().any(|r| matches!(r.data, RecordBody::Logical(RecordData::UpdateEpoch { epoch: e, .. }) if e == epoch(3))));
    f.close().await;

    let f = reopen(
        &disk,
        Epoch {
            data_loss_number: 2,
            ..epoch(4)
        },
        800,
    )
    .await;
    require_full(&f.runtime).await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_requires_the_actual_parent_epoch_even_when_data_loss_matches() {
    let disk = Disk::interrupted(Uuid::new_v4());
    disk.append([RecordData::Backup(History {
        backup_id: Uuid::new_v4(),
        version: BackupVersion {
            epoch: epoch(2),
            lsn: 6,
        },
        count: 12,
        size_kb: 1,
    })]);
    // Retained progress jumps directly from configuration 1 to 3.
    let f = reopen(&disk, epoch(3), 800).await;
    require_full(&f.runtime).await;
    let full = f.runtime.backup(uploader(true)).await.unwrap();
    let next = incremental(&f.runtime, uploader(true)).await.unwrap();
    assert_eq!(next.parent_backup_id, full.backup_id);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_preserves_new_epoch_at_shared_lsn_and_rejects_oversize_before_upload() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let parent = History {
        backup_id: Uuid::new_v4(),
        version: BackupVersion {
            epoch: epoch(2),
            lsn: 6,
        },
        count: 12,
        // Exercise the old fixed stream ceiling without writing a large backup.
        size_kb: 256 * 1024,
    };
    let update = |n| RecordData::UpdateEpoch {
        epoch: epoch(n),
        primary_replica_id: 1,
        timestamp_ticks: n,
    };
    disk.append([update(2), update(3), RecordData::Backup(parent)]);
    let f = reopen(&disk, epoch(4), 257).await;
    require_full(&f.runtime).await;
    assert_eq!(completed(&f.runtime), parent);
    f.close().await;

    let f = reopen(&disk, epoch(5), 258).await;
    let info = incremental(&f.runtime, uploader(true)).await.unwrap();
    assert_eq!(
        info.start_version,
        BackupVersion {
            epoch: epoch(1),
            lsn: 6
        }
    );
    let records = LogReader::open(&info.directory, info.option)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(records[0].data, RecordBody::Logical(update(3)));
    assert_eq!(records[1].data, RecordBody::Backup(parent));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_requires_a_retained_prefix_before_the_previous_tail() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    let owner = &f.runtime;
    owner.runtime_lower().group_idle().await;
    let full = owner.backup(uploader(true)).await.unwrap();
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    for key in 20..29 {
        let lsn = write_padded_point(owner, &point, key, 530_000).await;
        if key % 2 == 1 {
            wait_for_checkpoint(owner, lsn).await;
        }
    }
    until(|| owner.copy_context().unwrap().head >= full.version.lsn).await;
    require_full(owner).await;
    assert_eq!(completed(owner).backup_id, full.backup_id);
    f.close().await;
}
