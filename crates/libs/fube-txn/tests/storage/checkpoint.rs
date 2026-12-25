use super::{checkpoint, replay_plan, File, LOG, STREAM};
use fube_log::RvdWriter;
use fube_txn::{
    storage::{
        PhysicalLogReader, PhysicalLogWriter, PhysicalRecord, ProviderMode, RecordData,
        RegistryMetadata, StateManagerCheckpoint,
    },
    OperationData,
};
use std::{fs, path::PathBuf};
use uuid::Uuid;

const PARTITION: Uuid = Uuid::from_u128(0x00112233_4455_6677_8899_aabbccddeeff);
const REPLICA: i64 = 77;

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("txn-registry-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn recover(&self, log: &RvdWriter) -> fube_txn::Result<StateManagerCheckpoint> {
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(STREAM)?);
        StateManagerCheckpoint::recover(&self.0, PARTITION, REPLICA, &replay_plan(&reader))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        for name in ["StateManager.cpt", "StateManager.tmp", "StateManager.bkp"] {
            let path = self.0.join(name);
            if path.try_exists().unwrap() {
                fs::remove_file(path).unwrap();
            }
        }
        fs::remove_dir(&self.0).unwrap();
    }
}

fn root() -> RegistryMetadata {
    RegistryMetadata {
        id: 1,
        parent: 0,
        name: "fabric:/root".into(),
        type_name: "store".into(),
        create_lsn: 1,
        delete_lsn: -1,
        initialization: Some(OperationData::new(vec![vec![], vec![1, 2, 3]]).unwrap()),
        mode: ProviderMode::Active,
    }
}

fn prepare(dir: &Directory, log: &mut RvdWriter) -> (StateManagerCheckpoint, PhysicalRecord) {
    PhysicalLogWriter::create(log, STREAM).unwrap();
    let registry = dir.recover(log).unwrap();
    assert!(registry.metadata().is_empty());
    assert_eq!(registry.checkpoint_lsn(), 0);
    let mut writer = PhysicalLogWriter::resume(log, STREAM).unwrap();
    let begin = writer.append(checkpoint(None)).unwrap();
    writer.flush().unwrap();
    (registry, begin)
}

fn mark_end(log: &mut RvdWriter, begin: &PhysicalRecord) {
    let mut writer = PhysicalLogWriter::resume(log, STREAM).unwrap();
    writer
        .append(RecordData::EndCheckpoint {
            head: writer.head(),
            begin: begin.position,
            stable: begin.lsn,
        })
        .unwrap();
    writer.flush().unwrap();
}

#[test]
fn publication_requires_a_matching_marked_end_and_preserves_native_rows() {
    let (_file, mut log) = File::new();
    let dir = Directory::new();
    let (mut registry, begin) = prepare(&dir, &mut log);
    assert!(dir.recover(&log).is_err());
    let child = RegistryMetadata {
        id: 2,
        parent: 1,
        name: "fabric:/root/child".into(),
        initialization: Some(OperationData::new(vec![vec![7; 33_000]]).unwrap()),
        ..root()
    };
    let retired = RegistryMetadata {
        id: 3,
        mode: ProviderMode::DelayDelete,
        delete_lsn: 1,
        initialization: None,
        ..root()
    };
    let empty = RegistryMetadata {
        id: 4,
        name: "fabric:/empty".into(),
        initialization: Some(OperationData::new(vec![]).unwrap()),
        ..root()
    };
    assert!(registry
        .perform_checkpoint(&begin, std::slice::from_ref(&child))
        .is_err());
    assert!(registry
        .perform_checkpoint(&begin, &[root(), root()])
        .is_err());
    let rows = [root(), child, empty, retired];
    registry.perform_checkpoint(&begin, &rows).unwrap();
    assert!(registry.metadata().is_empty());
    assert!(registry.perform_checkpoint(&begin, &[]).is_err());
    let scan = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
    assert!(registry.complete_checkpoint(&replay_plan(&scan)).is_err());
    mark_end(&mut log, &begin);
    let scan = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
    let plan = replay_plan(&scan);
    registry.complete_checkpoint(&plan).unwrap();
    assert_eq!(registry.metadata(), rows);
    assert_eq!(registry.checkpoint_lsn(), begin.lsn);
    assert!(plan.info().complete_checkpoint.is_none());
    drop(registry);
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    writer
        .append(RecordData::CompleteCheckpoint(writer.head()))
        .unwrap();
    writer.flush().unwrap();
    assert_eq!(dir.recover(&log).unwrap().metadata(), rows);
    let scan = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
    let plan = replay_plan(&scan);
    assert!(StateManagerCheckpoint::recover(&dir.0, PARTITION, REPLICA + 1, &plan).is_err());
    assert!(StateManagerCheckpoint::recover(&dir.0, Uuid::nil(), REPLICA, &plan).is_err());
}

#[test]
fn interrupted_tail_cut_cannot_select_an_older_checkpoint_for_published_providers() {
    let (file, mut log) = File::new();
    let dir = Directory::new();
    let (mut registry, begin) = prepare(&dir, &mut log);
    registry.perform_checkpoint(&begin, &[root()]).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    writer.append(RecordData::Barrier(begin.lsn)).unwrap();
    writer.flush().unwrap();
    mark_end(&mut log, &begin);
    let scan = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
    registry.complete_checkpoint(&replay_plan(&scan)).unwrap();
    drop(registry);
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    writer
        .append(RecordData::CompleteCheckpoint(writer.head()))
        .unwrap();
    writer.flush().unwrap();
    let current = dir.0.join("StateManager.cpt");
    let published = fs::read(&current).unwrap();

    // Stop between KTL TruncateTail and the replacement End/Complete flush.
    log.resume_logical_stream(STREAM)
        .unwrap()
        .truncate_tail(begin.next_position)
        .unwrap();
    drop(log);
    let log = RvdWriter::resume(&file.0, LOG).unwrap();
    let scan = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
    assert_eq!(replay_plan(&scan).info().checkpoint_lsn, 0);
    assert!(dir.recover(&log).is_err());
    assert_eq!(fs::read(current).unwrap(), published);
}

#[test]
fn restart_resolves_each_file_move_only_after_end_checkpoint() {
    for phase in 0..=3 {
        let (file, mut log) = File::new();
        let dir = Directory::new();
        let (mut registry, begin) = prepare(&dir, &mut log);
        registry.perform_checkpoint(&begin, &[root()]).unwrap();
        drop(registry);
        let current = dir.0.join("StateManager.cpt");
        let temporary = dir.0.join("StateManager.tmp");
        let backup = dir.0.join("StateManager.bkp");
        if phase >= 1 {
            mark_end(&mut log, &begin);
        }
        if phase >= 2 {
            fs::rename(&current, &backup).unwrap();
        }
        if phase >= 3 {
            fs::rename(&temporary, &current).unwrap();
        }
        drop(log);
        let log = RvdWriter::resume(&file.0, LOG).unwrap();
        for _ in 0..2 {
            let registry = dir.recover(&log).unwrap();
            if phase == 0 {
                assert!(registry.metadata().is_empty());
                assert_eq!(registry.checkpoint_lsn(), 0);
            } else {
                assert_eq!(registry.metadata(), [root()]);
                assert_eq!(registry.checkpoint_lsn(), begin.lsn);
            }
            assert!(current.exists());
            assert!(!temporary.exists());
            assert!(!backup.exists());
        }
    }
}

#[test]
fn recovery_never_rotates_another_replicas_current_file() {
    let (_file, mut log) = File::new();
    let dir = Directory::new();
    let (mut registry, begin) = prepare(&dir, &mut log);
    registry.perform_checkpoint(&begin, &[root()]).unwrap();
    drop(registry);
    let other = Directory::new();
    let scan = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
    StateManagerCheckpoint::recover(&other.0, PARTITION, REPLICA + 1, &replay_plan(&scan)).unwrap();
    let current = dir.0.join("StateManager.cpt");
    let foreign = fs::read(other.0.join("StateManager.cpt")).unwrap();
    fs::write(&current, &foreign).unwrap();
    mark_end(&mut log, &begin);
    assert!(dir.recover(&log).is_err());
    assert_eq!(fs::read(&current).unwrap(), foreign);
    assert!(dir.0.join("StateManager.tmp").exists());
    assert!(!dir.0.join("StateManager.bkp").exists());
}

#[test]
fn corrupted_staged_file_cannot_publish_or_fall_back_to_an_older_snapshot() {
    let (_file, mut log) = File::new();
    let dir = Directory::new();
    let (mut registry, begin) = prepare(&dir, &mut log);
    registry.perform_checkpoint(&begin, &[root()]).unwrap();
    drop(registry);
    mark_end(&mut log, &begin);
    let current = dir.0.join("StateManager.cpt");
    let temporary = dir.0.join("StateManager.tmp");
    let old = fs::read(&current).unwrap();
    let bytes = fs::read(&temporary).unwrap();
    // Native WriteMetadata, block array, properties and FileFooter checksums.
    assert_eq!(bytes.len(), 277);
    for (offset, checksum) in [
        (74, 0xfb14_f1bd_7f2d_7369_u64),
        (90, 0xfe64_3ba8_91ec_358b),
        (241, 0xeef0_9c3a_5531_7327),
        (269, 0xeb06_40dc_da98_e512),
    ] {
        assert_eq!(bytes[offset..offset + 8], checksum.to_le_bytes());
        let mut damaged = bytes.clone();
        damaged[offset - 1] ^= 1;
        fs::write(&temporary, damaged).unwrap();
        assert!(dir.recover(&log).is_err());
        assert_eq!(fs::read(&current).unwrap(), old);
    }
    fs::write(&temporary, &old).unwrap();
    assert!(dir.recover(&log).is_err());
    fs::remove_file(&temporary).unwrap();
    assert!(dir.recover(&log).is_err());
    fs::write(&temporary, bytes).unwrap();
    assert_eq!(dir.recover(&log).unwrap().metadata(), [root()]);
}
