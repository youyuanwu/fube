use super::item;
use fube_store::{
    checkpoint::{CheckpointFile, MetadataManager, Record, VersionedItem},
    Int32Serializer, StateSerializer,
};
use std::{collections::BTreeMap, fs, path::PathBuf, sync::Arc};
use uuid::Uuid;

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("tstore-table-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn open(&self) -> MetadataManager<i32> {
        MetadataManager::open(&self.0, Arc::new(Int32Serializer)).unwrap()
    }

    fn recover(&self) -> MetadataManager<i32> {
        let mut manager = self.open();
        manager.recover_checkpoint().unwrap();
        manager
    }

    fn current(&self) -> PathBuf {
        self.0.join("current_metadata.sfm")
    }
    fn temporary(&self) -> PathBuf {
        self.0.join("temp_metadata.sfm")
    }
    fn backup(&self) -> PathBuf {
        self.0.join("backup_metadata.sfm")
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn perform(manager: &mut MetadataManager<i32>, lsn: i64, rows: &[(i32, VersionedItem<i32>)]) {
    manager
        .perform_checkpoint(lsn, &rows.iter().cloned().collect(), &Int32Serializer)
        .unwrap();
}

#[test]
fn recovery_and_compaction_hold_only_cursor_keys_beyond_the_published_index() {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    static LIVE: AtomicUsize = AtomicUsize::new(0);
    static PEAK: AtomicUsize = AtomicUsize::new(0);
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    struct Key(i32);
    impl Drop for Key {
        fn drop(&mut self) {
            LIVE.fetch_sub(1, Relaxed);
        }
    }
    struct Keys;
    impl StateSerializer<Key> for Keys {
        fn write(&self, key: &Key) -> fube_txn::Result<Vec<u8>> {
            Int32Serializer.write(&key.0)
        }
        fn read(&self, bytes: &[u8]) -> fube_txn::Result<Key> {
            let key = Int32Serializer.read(bytes)?;
            PEAK.fetch_max(LIVE.fetch_add(1, Relaxed) + 1, Relaxed);
            Ok(Key(key))
        }
    }

    let dir = Directory::new();
    let mut manager = dir.recover();
    // Each pair has 256 overlapping keys and 128 unique keys. Only the
    // first three pairs qualify for compaction after the fourth commits.
    for generation in 1..=4 {
        let start = 256 + (generation - 1) * 128;
        let rows = (0..256)
            .chain(start..start + 128)
            .map(|key| (key, item(generation.into(), Record::Updated(generation))))
            .collect::<Vec<_>>();
        perform(&mut manager, generation.into(), &rows);
        manager.complete_checkpoint().unwrap();
    }
    // The selected file's old value is shadowed by an unselected winner.
    let path = dir
        .0
        .join(&manager.current().unwrap().files()[&1].file_name)
        .with_added_extension("sfv");
    let mut values = fs::read(&path).unwrap();
    values[0] ^= 1;
    fs::write(path, values).unwrap();
    perform(&mut manager, 5, &[]);
    drop(manager);

    let mut manager = MetadataManager::open(&dir.0, Arc::new(Keys)).unwrap();
    manager.complete_checkpoint().unwrap();
    assert_eq!(LIVE.load(Relaxed), 0);
    assert!(PEAK.load(Relaxed) <= 8);
    manager.recover_checkpoint().unwrap();
    assert_eq!(LIVE.load(Relaxed), 768);
    assert!(PEAK.load(Relaxed) <= 768 + 8);
    for lsn in 6..=8 {
        PEAK.store(LIVE.load(Relaxed), Relaxed);
        manager
            .perform_checkpoint(lsn, &BTreeMap::new(), &Int32Serializer)
            .unwrap();
        assert!(PEAK.load(Relaxed) <= 768 + 8);
        manager.complete_checkpoint().unwrap();
    }
    assert_eq!(manager.current().unwrap().files().len(), 2);
    drop(manager);
    assert_eq!(LIVE.load(Relaxed), 0);
    let manager = dir.recover();
    let table = manager.current().unwrap();
    assert_eq!(table.keys().count(), 768);
    for key in 0..768 {
        let expected = if key < 256 { 4 } else { 1 + (key - 256) / 128 };
        assert_eq!(
            table.read_value(&key, &Int32Serializer).unwrap(),
            Some(expected)
        );
    }
}

#[test]
fn recovery_uses_commit_order_not_file_order_and_rejects_equal_live_versions() {
    let dir = Directory::new();
    let mut manager = dir.recover();
    for lsn in [10, 20] {
        perform(
            &mut manager,
            lsn,
            &[(7, item(lsn - 2, Record::Updated(lsn as i32)))],
        );
        manager.complete_checkpoint().unwrap();
    }
    let base = dir
        .0
        .join(&manager.current().unwrap().files()[&1].file_name);
    drop(manager);

    // A compacted pair can have a later file ID but contain an older version.
    for version in [19, 18] {
        for extension in ["sfk", "sfv"] {
            fs::remove_file(base.with_added_extension(extension)).unwrap();
        }
        CheckpointFile::create(
            &base,
            1,
            &[(7, item(version, Record::Updated(70)))].into(),
            &Int32Serializer,
            &Int32Serializer,
            1,
        )
        .unwrap();
        let mut manager = dir.open();
        if version == 19 {
            manager.recover_checkpoint().unwrap();
            assert_eq!(
                manager
                    .current()
                    .unwrap()
                    .read_value(&7, &Int32Serializer)
                    .unwrap(),
                Some(70)
            );
        } else {
            assert!(matches!(
                manager.recover_checkpoint(),
                Err(fube_txn::Error::InvalidInput(
                    "duplicate live TStore checkpoint version"
                ))
            ));
        }
    }
}

#[test]
fn partial_merge_keeps_deletes_over_older_unselected_files_until_publication() {
    for publish in [false, true] {
        let dir = Directory::new();
        let mut manager = dir.recover();
        // One invalid entry out of three truncates to 33%, not greater than 33%.
        perform(
            &mut manager,
            1,
            &[
                (1, item(1, Record::Inserted(10))),
                (2, item(1, Record::Inserted(20))),
                (3, item(1, Record::Inserted(30))),
            ],
        );
        manager.complete_checkpoint().unwrap();
        for lsn in 2..=4 {
            // The same delete can be checkpointed again following replay.
            perform(&mut manager, lsn, &[(1, item(2, Record::Deleted))]);
            manager.complete_checkpoint().unwrap();
        }
        perform(&mut manager, 5, &[]);
        manager.complete_checkpoint().unwrap();
        let before = fs::read(dir.current()).unwrap();
        perform(&mut manager, 6, &[]);
        assert_eq!(manager.current().unwrap().files().len(), 4);
        assert_eq!(fs::read(dir.current()).unwrap(), before);
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 12);
        drop(manager);

        let mut manager = dir.open();
        if publish {
            manager.complete_checkpoint().unwrap();
        }
        manager.recover_checkpoint().unwrap();
        let table = manager.current().unwrap();
        assert_eq!(table.read_value(&1, &Int32Serializer).unwrap(), None);
        assert_eq!(table.read_value(&2, &Int32Serializer).unwrap(), Some(20));
        if publish {
            assert_eq!(table.files().keys().copied().collect::<Vec<_>>(), [1, 5]);
            assert_eq!(table.files()[&5].deleted_entries, 1);
        } else {
            assert_eq!(table.files().len(), 4);
        }
        assert_eq!(
            fs::read_dir(&dir.0).unwrap().count(),
            1 + 2 * table.files().len()
        );
    }
}

#[test]
fn all_obsolete_merge_retires_inputs_without_an_empty_pair_or_id_reuse() {
    let dir = Directory::new();
    let mut manager = dir.recover();
    perform(&mut manager, 1, &[(1, item(1, Record::Inserted(10)))]);
    manager.complete_checkpoint().unwrap();
    for lsn in 2..=3 {
        perform(&mut manager, lsn, &[(1, item(lsn, Record::Deleted))]);
        manager.complete_checkpoint().unwrap();
    }
    assert!(manager.current().unwrap().files().is_empty());
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
    perform(&mut manager, 4, &[(1, item(4, Record::Inserted(40)))]);
    manager.complete_checkpoint().unwrap();
    assert_eq!(manager.current().unwrap().files()[&5].logical_timestamp, 5);
    drop(manager);
    assert_eq!(
        dir.recover()
            .current()
            .unwrap()
            .read_value(&1, &Int32Serializer)
            .unwrap(),
        Some(40)
    );
}

#[test]
fn file_count_merge_checks_winning_values_before_publishing() {
    let dir = Directory::new();
    let mut manager = dir.recover();
    for key in 1..=16 {
        perform(
            &mut manager,
            key,
            &[(key as i32, item(key, Record::Inserted(key as i32)))],
        );
        manager.complete_checkpoint().unwrap();
    }
    let table = manager.current().unwrap();
    assert_eq!(table.files().len(), 16);
    // Fail after the streaming writer has already emitted earlier winners.
    let path = dir
        .0
        .join(&table.files()[&16].file_name)
        .with_added_extension("sfv");
    let original = fs::read(&path).unwrap();
    let mut corrupt = original.clone();
    corrupt[0] ^= 1;
    fs::write(&path, corrupt).unwrap();
    perform(&mut manager, 17, &[]);
    manager.complete_checkpoint().unwrap();
    let before = fs::read(dir.current()).unwrap();
    let delta = BTreeMap::from([(17, item(18, Record::Inserted(17)))]);
    assert!(manager
        .perform_checkpoint(18, &delta, &Int32Serializer)
        .is_err());
    assert_eq!(fs::read(dir.current()).unwrap(), before);
    assert!(!dir.temporary().exists());
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 33);
    fs::write(&path, original).unwrap();
    manager
        .perform_checkpoint(18, &delta, &Int32Serializer)
        .unwrap();
    assert!(path.exists());
    manager.complete_checkpoint().unwrap();
    assert!(!path.exists());
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 5);
    drop(manager);
    let manager = dir.recover();
    let table = manager.current().unwrap();
    assert_eq!(
        table
            .files()
            .values()
            .map(|row| row.total_entries)
            .collect::<Vec<_>>(),
        [1, 16]
    );
    for key in 1..=17 {
        assert_eq!(table.read_value(&key, &Int32Serializer).unwrap(), Some(key));
    }
}

#[test]
fn differential_checkpoints_restore_latest_live_rows_and_resume_file_ids() {
    let dir = Directory::new();
    let mut manager = dir.recover();
    assert!(MetadataManager::open(&dir.0, Arc::new(Int32Serializer)).is_err());
    assert_eq!(manager.current().unwrap().checkpoint_lsn(), 0);
    assert_eq!(fs::metadata(dir.current()).unwrap().len(), 79);
    perform(
        &mut manager,
        10,
        &[
            (1, item(3, Record::Inserted(30))),
            (2, item(7, Record::Inserted(70))),
            (3, item(10, Record::Inserted(100))),
        ],
    );
    assert!(manager.current().unwrap().files().is_empty());
    manager.complete_checkpoint().unwrap();
    perform(
        &mut manager,
        14,
        &[
            (1, item(12, Record::Updated(120))),
            (2, item(14, Record::Deleted)),
        ],
    );
    assert_eq!(
        manager
            .current()
            .unwrap()
            .read_value(&1, &Int32Serializer)
            .unwrap(),
        Some(30)
    );
    manager.complete_checkpoint().unwrap();
    drop(manager);
    let mut manager = dir.recover();
    let table = manager.current().unwrap();
    assert_eq!(table.checkpoint_lsn(), 14);
    assert_eq!(table.files()[&1].valid_entries, 1);
    assert_eq!(table.files()[&2].deleted_entries, 1);
    assert_eq!(
        table
            .keys()
            .map(|(&key, row)| (key, row.version))
            .collect::<Vec<_>>(),
        [(1, 12), (3, 10)]
    );
    assert_eq!(table.read_value(&1, &Int32Serializer).unwrap(), Some(120));
    assert_eq!(table.read_value(&2, &Int32Serializer).unwrap(), None);
    assert_eq!(table.read_value(&3, &Int32Serializer).unwrap(), Some(100));

    perform(&mut manager, 0, &[]);
    manager.complete_checkpoint().unwrap();
    assert_eq!(manager.current().unwrap().checkpoint_lsn(), 14);
    perform(&mut manager, 18, &[]);
    manager.complete_checkpoint().unwrap();
    assert_eq!(manager.current().unwrap().files().len(), 2);
    assert_eq!(manager.current().unwrap().checkpoint_lsn(), 18);
    let duplicate = BTreeMap::from([(1, item(12, Record::Updated(121)))]);
    assert!(manager
        .perform_checkpoint(18, &duplicate, &Int32Serializer)
        .is_err());
    perform(&mut manager, 20, &[(2, item(19, Record::Inserted(190)))]);
    manager.complete_checkpoint().unwrap();
    drop(manager);
    let manager = dir.recover();
    let table = manager.current().unwrap();
    assert_eq!(table.files()[&3].logical_timestamp, 3);
    assert_eq!(table.read_value(&2, &Int32Serializer).unwrap(), Some(190));
}

#[test]
fn only_complete_publishes_a_pending_table_across_each_rename_boundary() {
    for phase in 0..=3 {
        let dir = Directory::new();
        let mut manager = dir.recover();
        perform(&mut manager, 5, &[(1, item(5, Record::Inserted(50)))]);
        drop(manager);
        if phase >= 2 {
            fs::rename(dir.current(), dir.backup()).unwrap();
        }
        if phase == 3 {
            fs::rename(dir.temporary(), dir.current()).unwrap();
        }
        if phase == 2 {
            assert!(dir.open().recover_checkpoint().is_err());
            assert!(dir.temporary().exists() && dir.backup().exists());
        }
        let mut manager = dir.open();
        if phase != 0 {
            manager.complete_checkpoint().unwrap();
            manager.complete_checkpoint().unwrap();
            assert!(manager.current().is_err());
        }
        manager.recover_checkpoint().unwrap();
        assert!(!dir.temporary().exists() && !dir.backup().exists());
        let expected = if phase == 0 { None } else { Some(50) };
        assert_eq!(
            manager
                .current()
                .unwrap()
                .read_value(&1, &Int32Serializer)
                .unwrap(),
            expected
        );
        drop(manager);
        assert_eq!(
            dir.recover()
                .current()
                .unwrap()
                .read_value(&1, &Int32Serializer)
                .unwrap(),
            expected
        );
        assert_eq!(
            fs::read_dir(&dir.0).unwrap().count(),
            if phase == 0 { 1 } else { 3 }
        );
    }
}

#[test]
fn process_exit_after_perform_preserves_a_recoverable_but_unpublished_delta() {
    const CHILD: &str = "FUBE_STORE_CHECKPOINT_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut manager =
            MetadataManager::open(std::path::Path::new(&path), Arc::new(Int32Serializer)).unwrap();
        manager.recover_checkpoint().unwrap();
        perform(&mut manager, 9, &[(1, item(9, Record::Updated(90)))]);
        std::process::exit(73);
    }
    let dir = Directory::new();
    let mut manager = dir.recover();
    perform(&mut manager, 4, &[(1, item(4, Record::Inserted(40)))]);
    manager.complete_checkpoint().unwrap();
    drop(manager);
    let before = fs::read(dir.current()).unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "metadata::process_exit_after_perform_preserves_a_recoverable_but_unpublished_delta",
        ])
        .env(CHILD, &dir.0)
        .stdout(std::process::Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    assert_eq!(fs::read(dir.current()).unwrap(), before);
    let mut manager = dir.open();
    manager.complete_checkpoint().unwrap();
    manager.recover_checkpoint().unwrap();
    let current = manager.current().unwrap();
    assert_eq!(current.read_value(&1, &Int32Serializer).unwrap(), Some(90));
    let value_file = dir
        .0
        .join(&current.files()[&2].file_name)
        .with_added_extension("sfv");
    drop(manager);
    let mut corrupt = fs::read(&value_file).unwrap();
    corrupt[0] ^= 1;
    fs::write(value_file, corrupt).unwrap();
    let manager = dir.recover();
    let current = manager.current().unwrap();
    assert_eq!(current.keys().next().unwrap().1.version, 9);
    assert!(current.read_value(&1, &Int32Serializer).is_err());
}

#[test]
fn damaged_pending_metadata_or_referenced_keys_leave_current_and_orphans_intact() {
    let dir = Directory::new();
    let mut manager = dir.recover();
    perform(&mut manager, 5, &[(1, item(5, Record::Inserted(50)))]);
    drop(manager);
    let old = fs::read(dir.current()).unwrap();
    let bytes = fs::read(dir.temporary()).unwrap();
    for offset in [4, 50, 88, 96, 139, 147, 174] {
        let mut damaged = bytes.clone();
        damaged[offset] ^= 1;
        fs::write(dir.temporary(), damaged).unwrap();
        assert!(dir.open().complete_checkpoint().is_err());
        assert_eq!(fs::read(dir.current()).unwrap(), old);
    }
    fs::write(dir.temporary(), bytes).unwrap();
    dir.open().complete_checkpoint().unwrap();
    let manager = dir.recover();
    let name = &manager.current().unwrap().files()[&1].file_name;
    let key_path = dir.0.join(name).with_added_extension("sfk");
    drop(manager);
    let orphan = dir.0.join(format!("{}.sfv", Uuid::new_v4().braced()));
    fs::write(&orphan, b"unreferenced").unwrap();
    fs::remove_file(&key_path).unwrap();
    assert!(dir.open().recover_checkpoint().is_err());
    assert!(orphan.exists());
}
