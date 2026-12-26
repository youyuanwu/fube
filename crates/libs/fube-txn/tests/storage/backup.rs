use super::{begin, checkpoint, end, File, STREAM, ZERO};
use fube_txn::{
    storage::{
        backup::{write_log, History, LogRange, LogReader, LogRecord, Metadata, RecordBody},
        file_block::crc64,
        Operation, PhysicalLogReader, PhysicalLogWriter, RecordData,
    },
    BackupOption, BackupVersion, Epoch, Error, OperationData, Result,
};
use std::{fs, path::PathBuf};
use uuid::Uuid;

// OpenSF da1d4462 C++ WriteRecord, record/property writers, VarInt,
// BlockHandle, FileFooter and CRC64, with an in-memory KTL buffer adapter.
// The adapter grouped one block per file. These are not onebox captures.
const FULL_LOG: &str = "\
640000003000000010000000090000000a000000000000000c000000000000000000000014000000\
02000000000000000300000000000000300000002000000010000000040000000b00000000000000\
040000000c0000000a000000000000002000000020cd5fe65bd0cfa5077265636f72647310000000\
00000000006c0000000000000005636f756e7404020000000a696e64657865706f63681002000000\
00000000030000000000000008696e6465786c736e080a000000000000000b6261636b757065706f\
63681002000000000000000300000000000000096261636b75706c736e080b00000000000000e079\
3e11cb39275d6c00000000000000820000000000000001000000524baaac5dfa95b5";
const FULL_METADATA: &str = "\
066f7074696f6e04000000000e706172656e744261636b757049641033221100554477668899aabb\
ccddeeff086261636b757069641033221100554477668899aabbccddeeff0b706172746974696f6e\
69641078563412554477668899aabbccddeeff097265706c6963616964084d000000000000000d73\
74617274696e6745706f636810020000000000000003000000000000000b7374617274696e674c53\
4e080a000000000000000565706f63681002000000000000000300000000000000036c736e080b00\
0000000000007660ed0b89b1625c0000000000000000ce00000000000000010000001875d32497a4\
6bcb";
const INCREMENTAL_LOG: &str = "\
540000004800000010000000060000000c0000000000000004000000340000003322110055447766\
8899aabbccddeeff020000000000000003000000000000000b000000000000000200000001000000\
48000000e899090592ead495077265636f7264731000000000000000005c0000000000000005636f\
756e7404010000000a696e64657865706f6368100200000000000000030000000000000008696e64\
65786c736e080c000000000000000b6261636b757065706f63681002000000000000000300000000\
000000096261636b75706c736e080c000000000000007b29eb115fa1f10b5c000000000000008200\
000000000000010000000a85222d503f9e54";
const INCREMENTAL_METADATA: &str = "\
066f7074696f6e04010000000e706172656e744261636b757049641033221100554477668899aabb\
ccddeeff086261636b757069641034221100554477668899aabbccddeeff0b706172746974696f6e\
69641078563412554477668899aabbccddeeff097265706c6963616964084d000000000000000d73\
74617274696e6745706f636810020000000000000003000000000000000b7374617274696e674c53\
4e080c000000000000000565706f63681002000000000000000300000000000000036c736e080c00\
0000000000005f5baac25f3dedde0000000000000000ce00000000000000010000001875d32497a4\
6bcb";

fn fixture(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("txn-backup-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

const EPOCH: Epoch = Epoch {
    data_loss_number: 2,
    configuration_number: 3,
};
const FULL_ID: Uuid = Uuid::from_u128(0x00112233_4455_6677_8899_aabbccddeeff);
const INCREMENTAL: LogRange = LogRange::Incremental {
    starting_epoch: EPOCH,
    previous_epoch: EPOCH,
};

fn record(lsn: i64, data: RecordBody) -> LogRecord {
    LogRecord {
        lsn,
        linked_offset: 0,
        data,
    }
}

#[test]
fn checkpoint_history_is_authoritative_even_when_a_spanning_begin_replays_an_older_marker() {
    let (_file, mut log) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut log, STREAM).unwrap();
    let pending = writer.append(begin(42, false)).unwrap();
    let history = History {
        backup_id: FULL_ID,
        version: BackupVersion {
            epoch: ZERO,
            lsn: 1,
        },
        count: 7,
        size_kb: 1,
    };
    assert!(writer.append(RecordData::Backup(History::EMPTY)).is_err());
    let marker = writer.append(RecordData::Backup(history)).unwrap();
    assert_eq!(marker.lsn, pending.lsn + 1);
    // A later checkpoint can have invalidated the incremental chain.
    let prepare = writer.append(checkpoint(Some(pending.position))).unwrap();
    writer
        .append(RecordData::EndCheckpoint {
            head: writer.head(),
            begin: prepare.position,
            stable: prepare.lsn,
        })
        .unwrap();
    writer
        .append(RecordData::CompleteCheckpoint(writer.head()))
        .unwrap();
    writer.flush().unwrap();
    drop(writer);
    let reader = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
    let plan = super::replay_plan(&reader);
    assert_eq!(plan.info().replay_start, pending.position);
    assert_eq!(plan.info().last_backup, History::EMPTY);
    let dir = Directory::new();
    write_log(
        &dir.0,
        LogRange::Full,
        reader.records().map(|r| LogRecord::try_from(r?)),
    )
    .unwrap();
    let records = LogReader::open(&dir.0, BackupOption::Full)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert!(records.contains(&record(marker.lsn, RecordBody::Backup(history))));
}

#[test]
fn full_and_incremental_files_match_opensf_writers() {
    let full = vec![
        record(10, RecordBody::Indexing(EPOCH)),
        record(11, RecordBody::Logical(RecordData::Barrier(10))),
    ];
    let incremental = vec![record(
        12,
        RecordBody::Backup(History {
            backup_id: FULL_ID,
            version: BackupVersion {
                epoch: EPOCH,
                lsn: 11,
            },
            count: 2,
            size_kb: 1,
        }),
    )];
    for (range, option, records, log, metadata, name, id) in [
        (
            LogRange::Full,
            BackupOption::Full,
            full,
            FULL_LOG,
            FULL_METADATA,
            "backup.metadata",
            FULL_ID,
        ),
        (
            INCREMENTAL,
            BackupOption::Incremental,
            incremental,
            INCREMENTAL_LOG,
            INCREMENTAL_METADATA,
            "incremental.metadata",
            Uuid::from_u128(0x00112234_4455_6677_8899_aabbccddeeff),
        ),
    ] {
        let dir = Directory::new();
        let properties = write_log(&dir.0, range, records.iter().cloned().map(Ok)).unwrap();
        let meta = Metadata {
            option,
            parent_backup_id: FULL_ID,
            backup_id: id,
            partition_id: Uuid::from_u128(0x12345678_4455_6677_8899_aabbccddeeff),
            replica_id: 77,
            start_version: properties.start_version,
            version: properties.version,
        };
        meta.write(&dir.0).unwrap();
        assert_eq!(fs::read(dir.0.join("lr/backup.log")).unwrap(), fixture(log));
        assert_eq!(fs::read(dir.0.join(name)).unwrap(), fixture(metadata));
        assert_eq!(Metadata::read(&dir.0, option).unwrap(), meta);
        let reader = LogReader::open(&dir.0, option).unwrap();
        assert_eq!(reader.properties(), properties);
        assert_eq!(reader.collect::<Result<Vec<_>>>().unwrap(), records);
        assert!(meta.write(&dir.0).is_err());
    }
}

#[test]
fn physical_log_export_preserves_pending_distance_and_checkpoint_boundaries() {
    let (_file, mut log) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut log, STREAM).unwrap();
    let first = writer.append(begin(42, false)).unwrap();
    let prepare = writer.append(checkpoint(Some(first.position))).unwrap();
    writer.append(end(42, true)).unwrap();
    writer
        .append(RecordData::EndCheckpoint {
            head: writer.head(),
            begin: prepare.position,
            stable: prepare.lsn,
        })
        .unwrap();
    writer
        .append(RecordData::CompleteCheckpoint(writer.head()))
        .unwrap();
    writer
        .append(RecordData::Atomic {
            transaction_id: -7,
            redo_only: true,
            operation: Operation::default(),
        })
        .unwrap();
    writer
        .append(RecordData::UpdateEpoch {
            epoch: EPOCH,
            primary_replica_id: 99,
            timestamp_ticks: 1,
        })
        .unwrap();
    writer.flush().unwrap();
    drop(writer);
    let source = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
    let records = || source.records().map(|r| LogRecord::try_from(r?));
    let dir = Directory::new();
    let properties = write_log(&dir.0, LogRange::Full, records()).unwrap();
    assert_eq!(
        properties.start_version,
        BackupVersion {
            epoch: ZERO,
            lsn: 0
        }
    );
    assert_eq!(
        properties.version,
        BackupVersion {
            epoch: EPOCH,
            lsn: 4
        }
    );
    let restored = LogReader::open(&dir.0, BackupOption::Full)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(restored, records().collect::<Result<Vec<_>>>().unwrap());
    assert!(restored.iter().any(
        |r| matches!(r.data, RecordBody::BeginCheckpoint { pending_offset, .. }
        if pending_offset == prepare.position - first.position)
            && r.linked_offset > 0
    ));
}

#[test]
fn streams_one_verified_block_at_a_time_and_stops_at_corruption() {
    let dir = Directory::new();
    let large = record(
        11,
        RecordBody::Logical(RecordData::Begin {
            transaction_id: 1,
            single: true,
            operation: Operation {
                redo: Some(OperationData::new(vec![vec![7; 32768]]).unwrap()),
                ..Default::default()
            },
        }),
    );
    let update = record(
        11,
        RecordBody::Logical(RecordData::UpdateEpoch {
            epoch: EPOCH,
            primary_replica_id: 1,
            timestamp_ticks: 17,
        }),
    );
    let records = [large, update];
    let range = LogRange::Incremental {
        starting_epoch: ZERO,
        previous_epoch: ZERO,
    };
    let props = write_log(&dir.0, range, records.iter().cloned().map(Ok)).unwrap();
    assert_eq!(props.start_version.epoch, ZERO);
    assert_eq!(props.version.epoch, EPOCH);
    let open = || LogReader::open(&dir.0, BackupOption::Incremental).unwrap();
    assert_eq!(open().collect::<Result<Vec<_>>>().unwrap(), records);
    let path = dir.0.join("lr/backup.log");
    let mut bytes = fs::read(&path).unwrap();
    let second = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize + 8;
    bytes[second + 12] ^= 1;
    fs::write(path, bytes).unwrap();
    let mut reader = open();
    assert_eq!(reader.next().unwrap().unwrap(), records[0]);
    assert!(reader.next().unwrap().is_err());
    assert!(reader.next().is_none());
}

#[test]
fn rejects_bad_lengths_counts_extents_and_checksums() {
    let dir = Directory::new();
    fs::create_dir(dir.0.join("lr")).unwrap();
    let reject = |bytes: &[u8]| {
        fs::write(dir.0.join("lr/backup.log"), bytes).unwrap();
        assert!(LogReader::open(&dir.0, BackupOption::Full)
            .and_then(|reader| reader.collect::<Result<Vec<_>>>())
            .is_err());
    };
    let original = fixture(FULL_LOG);
    reject(&original[..original.len() - 1]);
    for offset in [18, 109, original.len() - 1] {
        let mut bytes = original.clone();
        bytes[offset] ^= 1;
        reject(&bytes);
    }
    // Valid CRCs around a bad frame suffix, wrong record count or out-of-range handle.
    for (offset, start, end) in [
        (56, 0, 100),
        (140, 108, 238),
        (125, 108, 238),
        (246, 246, 266),
    ] {
        let mut bytes = original.clone();
        bytes[offset] ^= 1;
        let checksum = crc64(&bytes[start..end]);
        bytes[end..end + 8].copy_from_slice(&checksum.to_le_bytes());
        reject(&bytes);
    }
    let mut oversized = original;
    oversized[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    reject(&oversized);
    let path = dir.0.join("backup.metadata");
    for bytes in [
        fixture(INCREMENTAL_METADATA),
        fixture(FULL_METADATA)[1..].to_vec(),
    ] {
        fs::write(&path, bytes).unwrap();
        assert!(Metadata::read(&dir.0, BackupOption::Full).is_err());
    }
}

#[test]
fn failed_or_ineligible_stream_cannot_publish_a_log() {
    let index = record(0, RecordBody::Indexing(ZERO));
    let barrier = record(1, RecordBody::Logical(RecordData::Barrier(0)));
    for (range, records) in [
        (LogRange::Full, vec![]),
        (LogRange::Full, vec![Ok(barrier)]),
        (INCREMENTAL, vec![Ok(index.clone())]),
        (LogRange::Full, vec![Ok(index), Err(Error::Closed)]),
    ] {
        let dir = Directory::new();
        assert!(write_log(&dir.0, range, records).is_err());
        assert!(LogReader::open(&dir.0, BackupOption::Full).is_err());
    }
}
