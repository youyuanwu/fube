use super::*;
use crate::{
    storage::backup::{LogReader, Metadata as BackupMetadata, RestoreChain},
    BackupOption,
};

#[path = "rebuild.rs"]
mod rebuild;
#[path = "restore.rs"]
mod restore;

async fn save(
    owner: &TransactionalReplicator,
    folder: &Path,
    option: BackupOption,
) -> BackupMetadata {
    let upload = Arc::new(Upload::default());
    upload.decision.complete(Ok(true));
    let info = owner
        .backup_with_options(upload, option, None, Cancellation::default())
        .await
        .unwrap();
    fs::rename(&info.directory, folder).unwrap();
    BackupMetadata::read(folder, option).unwrap()
}

fn discover(root: &Path) -> Result<RestoreChain> {
    RestoreChain::discover(root, &Cancellation::default())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_chain_selects_the_newest_tip_and_trims_equal_version_retries() {
    let disk = Disk::interrupted(Uuid::new_v4());
    disk.append([RecordData::End {
        transaction_id: 12,
        committed: true,
    }]);
    let f = disk.primary(OpenMode::Existing, 2).await;
    f.runtime.runtime_lower().group_idle().await;
    let root = disk.folder.join("uploads");
    let full_dir = root.join("z/full");
    fs::create_dir_all(full_dir.parent().unwrap()).unwrap();
    let full = save(&f.runtime, &full_dir, BackupOption::Full).await;
    let one = discover(&full_dir).unwrap();
    assert_eq!(one.links().len(), 1);
    assert_eq!(one.checkpoint_lsn(), 4);
    assert_eq!(one.version(), full.version);
    assert_eq!(one.state_manager_directory(), full_dir.join("sm"));

    let first = save(&f.runtime, &root.join("middle"), BackupOption::Incremental).await;
    let tip = save(&f.runtime, &root.join("a"), BackupOption::Incremental).await;
    for name in ["b", "y"] {
        let retry = root.join(name);
        fs::create_dir(&retry).unwrap();
        let mut divergent = first.clone();
        divergent.backup_id = Uuid::new_v4();
        divergent.replica_id += 1;
        // Trim happens before log verification; this upload has no log.
        divergent.write(&retry).unwrap();
    }
    let selected = discover(&root).unwrap();
    assert_eq!(selected.version(), tip.version);
    let expected = [&full, &first, &tip];
    assert_eq!(selected.links().len(), expected.len());
    for (link, metadata) in selected.links().iter().zip(expected) {
        assert_eq!(&link.metadata, metadata);
        assert_eq!(
            link.open_log().unwrap().properties().version,
            metadata.version
        );
    }
    assert!(root.join("y/incremental.metadata").exists());
    assert!(full_dir.join("sm/backup.chkpt").exists());
    // Even an equal-version sibling is not a substitute for the named parent.
    fs::rename(root.join("middle"), disk.folder.join("outside")).unwrap();
    assert!(Status::InvalidParameter.matches(&discover(&root).unwrap_err()));
    assert!(!disk.token().exists());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_chain_rejects_bad_ancestry_without_falling_back_to_a_valid_prefix() {
    let disk = Disk::empty(Uuid::new_v4());
    let root = disk.folder.join("uploads");
    fs::create_dir(&root).unwrap();
    assert!(Status::MissingFullBackup.matches(&discover(&root).unwrap_err()));
    let f = disk.primary(OpenMode::New, 1).await;
    f.runtime.runtime_lower().group_idle().await;
    let full_dir = root.join("base");
    let tip_dir = root.join("tip");
    let full = save(&f.runtime, &full_dir, BackupOption::Full).await;
    let tip = save(&f.runtime, &tip_dir, BackupOption::Incremental).await;
    let full_path = full_dir.join("backup.metadata");
    let second = root.join("backup.metadata");
    fs::copy(&full_path, &second).unwrap();
    assert!(Status::InvalidOperation.matches(&discover(&root).unwrap_err()));
    fs::remove_file(second).unwrap();
    fs::remove_file(&full_path).unwrap();
    let mut broken = full.clone();
    broken.parent_backup_id = Uuid::new_v4();
    broken.write(&full_dir).unwrap();
    assert!(Status::InternalDbCorruption.matches(&discover(&root).unwrap_err()));
    fs::remove_file(&full_path).unwrap();
    full.write(&full_dir).unwrap();

    let tip_path = tip_dir.join("incremental.metadata");
    let mut broken = tip.clone();
    broken.parent_backup_id = Uuid::new_v4();
    let mut regressed = tip.clone();
    regressed.version.epoch.configuration_number += 1;
    regressed.version.lsn = full.version.lsn - 1;
    let mut equal = tip.clone();
    equal.version.epoch.configuration_number += 1;
    equal.version.lsn = full.version.lsn;
    let mut changed = tip.clone();
    changed.version.epoch.data_loss_number += 1;
    let mut foreign = tip.clone();
    foreign.partition_id = Uuid::new_v4();
    let mut older = tip.clone();
    older.version.epoch = Epoch::ZERO;
    for (bad, status) in [
        (broken, Status::InvalidParameter),
        (regressed, Status::InvalidParameter),
        (equal, Status::InternalDbCorruption),
        (changed, Status::InvalidParameter),
        (foreign, Status::InvalidParameter),
        (older, Status::InvalidParameter),
    ] {
        fs::remove_file(&tip_path).unwrap();
        bad.write(&tip_dir).unwrap();
        assert!(status.matches(&discover(&root).unwrap_err()), "{bad:?}");
    }
    fs::remove_file(&tip_path).unwrap();
    tip.write(&tip_dir).unwrap();
    assert_eq!(discover(&root).unwrap().version(), tip.version);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_chain_allows_a_shared_epoch_boundary_but_not_a_gap_in_the_log() {
    use crate::storage::backup::{write_log, LogRange, LogRecord, RecordBody};

    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 1).await;
    f.runtime.runtime_lower().group_idle().await;
    let root = disk.folder.join("uploads");
    fs::create_dir(&root).unwrap();
    let full = save(&f.runtime, &root.join("base"), BackupOption::Full).await;
    let parent = f
        .runtime
        .logging
        .operations
        .backups
        .checkpoint(f.runtime.logging.tail())
        .unwrap();
    let child = root.join("suffix");
    fs::create_dir(&child).unwrap();
    let boundary = LogRecord {
        lsn: full.version.lsn,
        linked_offset: 0,
        data: RecordBody::Logical(RecordData::UpdateEpoch {
            epoch: epoch(2),
            primary_replica_id: 2,
            timestamp_ticks: 42,
        }),
    };
    for step in [1, 2] {
        let marker = LogRecord {
            lsn: full.version.lsn + step,
            linked_offset: 0,
            data: RecordBody::Backup(parent),
        };
        let props = write_log(
            &child,
            LogRange::Incremental {
                starting_epoch: full.version.epoch,
                previous_epoch: full.version.epoch,
            },
            [Ok(boundary.clone()), Ok(marker)],
        )
        .unwrap();
        let metadata = BackupMetadata {
            option: BackupOption::Incremental,
            parent_backup_id: full.backup_id,
            backup_id: Uuid::new_v4(),
            partition_id: full.partition_id,
            replica_id: 2,
            start_version: props.start_version,
            version: props.version,
        };
        metadata.write(&child).unwrap();
        if step == 1 {
            assert_eq!(discover(&root).unwrap().version(), metadata.version);
            fs::remove_file(child.join("incremental.metadata")).unwrap();
            fs::remove_file(child.join("lr/backup.log")).unwrap();
            fs::remove_dir(child.join("lr")).unwrap();
        } else {
            assert!(discover(&root).is_err());
        }
    }
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_chain_verifies_the_entire_selected_log_and_registry_before_mutation() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    f.runtime.runtime_lower().group_idle().await;
    let root = disk.folder.join("uploads");
    fs::create_dir(&root).unwrap();
    let full_dir = root.join("base");
    let tip_dir = root.join("child");
    save(&f.runtime, &full_dir, BackupOption::Full).await;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    write_padded_point(&f.runtime, &point, 42, 65_536).await;
    f.runtime.runtime_lower().group_idle().await;
    let tip = save(&f.runtime, &tip_dir, BackupOption::Incremental).await;
    let cancelled = Cancellation::default();
    cancelled.cancel();
    assert!(Status::Cancelled.matches(&RestoreChain::discover(&root, &cancelled).unwrap_err()));
    let provider = full_dir.join("sm/7");
    let moved = disk.folder.join("moved");
    fs::rename(&provider, &moved).unwrap();
    assert!(discover(&root).is_err());
    std::os::unix::fs::symlink(&moved, &provider).unwrap();
    assert!(discover(&root).is_err());
    fs::remove_file(&provider).unwrap();
    fs::rename(&moved, &provider).unwrap();
    for path in [
        full_dir.join("sm/backup.chkpt"),
        full_dir.join("lr/backup.log"),
        tip_dir.join("incremental.metadata"),
        tip_dir.join("lr/backup.log"),
    ] {
        let original = fs::read(&path).unwrap();
        fs::rename(&path, &moved).unwrap();
        assert!(discover(&root).is_err(), "missing {}", path.display());
        fs::rename(&moved, &path).unwrap();
        let mut damaged = original.clone();
        if path == tip_dir.join("lr/backup.log") {
            let second = u32::from_le_bytes(original[..4].try_into().unwrap()) as usize + 8;
            damaged[second + 8] ^= 1;
            fs::write(&path, &damaged).unwrap();
            assert!(LogReader::open(&tip_dir, tip.option).is_ok());
        } else {
            damaged[0] ^= 1;
            fs::write(&path, &damaged).unwrap();
        }
        assert!(discover(&root).is_err(), "{}", path.display());
        assert_eq!(fs::read(&path).unwrap(), damaged);
        fs::write(&path, original).unwrap();
    }
    let mut mismatch = tip.clone();
    mismatch.version.lsn += 1;
    fs::remove_file(tip_dir.join("incremental.metadata")).unwrap();
    mismatch.write(&tip_dir).unwrap();
    assert!(discover(&root).is_err());
    assert!(!disk.token().exists());
    assert_eq!(fs::read(provider.join("current")).unwrap(), b"checkpoint");
    f.close().await;
}
