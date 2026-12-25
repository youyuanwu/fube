use fube_log::{Geometry, RvdContainer, RvdWriter};
use fube_txn::{
    storage::{
        InformationEvent, LogHead, Operation, PhysicalLogReader, PhysicalLogWriter, ProgressEntry,
        RecordData,
    },
    Epoch, Error, OperationData,
};
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
use uuid::Uuid;

const LOG: Uuid = Uuid::from_u128(101);
const STREAM: Uuid = Uuid::from_u128(102);
const ZERO: Epoch = Epoch {
    data_loss_number: 0,
    configuration_number: 0,
};

struct File(PathBuf);
impl File {
    fn new() -> (Self, RvdWriter) {
        let path = Self::path();
        let writer = Self::create(&path);
        (Self(path), writer)
    }
    fn path() -> PathBuf {
        std::env::temp_dir().join(format!("txn-{}.log", Uuid::new_v4()))
    }
    fn create(path: &Path) -> RvdWriter {
        RvdWriter::create_sparse(
            path,
            LOG,
            "V2",
            1024 * 1024,
            Geometry {
                max_streams: 2,
                max_record_size: 65536,
                max_queued_write_depth: 65536,
            },
        )
        .unwrap()
    }
}
impl Drop for File {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}

fn reader(log: &RvdContainer) -> PhysicalLogReader<'_> {
    let recovered = log.recover_physical_log().unwrap().unwrap();
    PhysicalLogReader::new(
        log.open_logical_stream(&recovered.directory, STREAM)
            .unwrap(),
    )
}

fn begin(id: i64, single: bool) -> RecordData {
    RecordData::Begin {
        transaction_id: id,
        single,
        operation: Operation {
            metadata: None,
            redo: Some(OperationData::new(vec![vec![], vec![1, 2, 3], vec![]]).unwrap()),
            undo: Some(OperationData::new(Vec::new()).unwrap()),
        },
    }
}

#[test]
fn forward_and_reverse_scans_restore_interleaved_parents_across_restart() {
    let (file, mut container) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut container, STREAM).unwrap();
    assert_eq!(writer.flushed_position(), 700);
    let first = writer.append(begin(5, false)).unwrap();
    let second = writer.append(begin(6, false)).unwrap();
    let op = writer
        .append(RecordData::Operation {
            transaction_id: 5,
            operation: Operation {
                redo: Some(OperationData::new(vec![vec![0xab; 90000], vec![]]).unwrap()),
                ..Default::default()
            },
        })
        .unwrap();
    assert_eq!(op.parent, Some(first.position));
    assert_eq!(writer.flushed_position(), 700);
    assert_eq!(writer.flush().unwrap(), op.next_position);
    drop(container);
    let mut container = RvdWriter::resume(&file.0, LOG).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut container, STREAM).unwrap();
    assert!(writer.append(begin(6, true)).is_err());
    let abort = writer
        .append(RecordData::End {
            transaction_id: 6,
            committed: false,
        })
        .unwrap();
    let commit = writer
        .append(RecordData::End {
            transaction_id: 5,
            committed: true,
        })
        .unwrap();
    assert_eq!(abort.parent, Some(second.position));
    assert_eq!(commit.parent, Some(op.position));
    assert_eq!((commit.lsn, commit.psn), (6, 12));
    let marked = writer.flush().unwrap();
    drop(container);
    let log = RvdContainer::open(&file.0, LOG).unwrap();
    let scan = reader(&log);
    scan.validate().unwrap();
    assert_eq!(scan.end(), marked);
    let records = [first, second, op, abort, commit];
    let mut pos = 700;
    for expected in &records {
        let record = scan.read_at(pos).unwrap().unwrap();
        assert_eq!(&record, expected);
        pos = record.next_position;
    }
    assert!(scan.read_at(pos).unwrap().is_none());
    for expected in records.iter().rev() {
        let record = scan.read_previous(pos).unwrap().unwrap();
        assert_eq!(&record, expected);
        pos = record.position;
    }
    assert_eq!(pos, 700);
    assert!(scan.read_previous(0).unwrap().is_none());
    assert!(scan.read_at(marked + 1).is_err());
}

#[test]
fn checkpoint_and_truncation_links_use_positions_not_repeated_lsns() {
    let (file, mut container) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut container, STREAM).unwrap();
    let epoch = Epoch {
        data_loss_number: 1,
        configuration_number: 5,
    };
    let update = writer
        .append(RecordData::UpdateEpoch {
            epoch,
            primary_replica_id: 3,
            timestamp_ticks: 7,
        })
        .unwrap();
    let index = writer.append(RecordData::Indexing(epoch)).unwrap();
    let new_head = LogHead {
        position: index.position,
        psn: index.psn,
        lsn: index.lsn,
        epoch,
    };
    let transaction = writer.append(begin(9, false)).unwrap();
    let cp = writer
        .append(RecordData::BeginCheckpoint {
            vector: vec![
                ProgressEntry {
                    epoch: ZERO,
                    lsn: 0,
                    primary: -1,
                    ticks: 0,
                },
                ProgressEntry {
                    epoch,
                    lsn: 1,
                    primary: 3,
                    ticks: 7,
                },
            ],
            earliest_pending: Some(transaction.position),
            epoch,
            periodic_times: (12, 13),
        })
        .unwrap();
    assert_eq!(cp.previous_physical, Some(index.position));
    assert_eq!(update.lsn, index.lsn);
    let head = writer.head();
    let end = writer
        .append(RecordData::EndCheckpoint {
            head,
            begin: cp.position,
            stable: 1,
        })
        .unwrap();
    let durable_end = writer.flush().unwrap();
    drop(container);
    let mut container = RvdWriter::resume(&file.0, LOG).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut container, STREAM).unwrap();
    let complete = writer.append(RecordData::CompleteCheckpoint(head)).unwrap();
    assert_eq!(writer.flushed_position(), durable_end);
    assert_eq!(end.lsn, complete.lsn);
    assert_eq!(complete.linked_physical, Some(end.position));
    let truncate = writer
        .append(RecordData::TruncateHead {
            head: new_head,
            stable: true,
            ticks: 22,
        })
        .unwrap();
    assert_eq!(writer.head(), new_head);
    assert_eq!(truncate.linked_physical, Some(complete.position));
    let terminal = writer
        .append(RecordData::Information(InformationEvent::RemovingState))
        .unwrap();
    assert!(writer.append(begin(42, true)).is_err());
    assert_eq!(writer.flush().unwrap(), terminal.next_position);
    drop(container);
    {
        let log = RvdContainer::open(&file.0, LOG).unwrap();
        let scan = reader(&log);
        scan.validate().unwrap();
        for record in [
            update,
            index,
            transaction,
            cp,
            end,
            complete,
            truncate,
            terminal,
        ] {
            assert_eq!(scan.read_at(record.position).unwrap().unwrap(), record);
        }
    }
    let mut container = RvdWriter::resume(&file.0, LOG).unwrap();
    assert!(matches!(
        PhysicalLogWriter::resume(&mut container, STREAM),
        Err(Error::Closed)
    ));
}

#[test]
fn partial_unmarked_v2_frame_is_discarded_before_resumption() {
    const CHILD: &str = "FUBE_TXN_PHYSICAL_LOG_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut container = File::create(Path::new(&path));
        let mut writer = PhysicalLogWriter::create(&mut container, STREAM).unwrap();
        writer
            .append(RecordData::Begin {
                transaction_id: 2,
                single: true,
                operation: Operation {
                    redo: Some(OperationData::new(vec![vec![0xee; 33000]]).unwrap()),
                    ..Default::default()
                },
            })
            .unwrap();
        std::process::exit(73);
    }
    let file = File(File::path());
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "partial_unmarked_v2_frame_is_discarded_before_resumption",
        ])
        .env(CHILD, &file.0)
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    {
        let log = RvdContainer::open(&file.0, LOG).unwrap();
        let physical = log.recover_physical_log().unwrap().unwrap();
        let stream = log
            .open_logical_stream(&physical.directory, STREAM)
            .unwrap();
        assert_eq!(stream.highest_operation_id(), 4);
        assert_eq!(stream.write_position(), 700);
    }
    let mut container = RvdWriter::resume(&file.0, LOG).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut container, STREAM).unwrap();
    let replacement = writer.append(begin(8, true)).unwrap();
    assert_eq!(
        (replacement.position, replacement.psn, replacement.lsn),
        (700, 8, 2)
    );
    writer.flush().unwrap();
    drop(container);
    let log = RvdContainer::open(&file.0, LOG).unwrap();
    let scan = reader(&log);
    scan.validate().unwrap();
    assert_eq!(
        scan.read_previous(scan.end()).unwrap().unwrap(),
        replacement
    );
}

#[test]
fn failed_append_fences_the_batch_without_advancing_the_durable_position() {
    let (file, mut container) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut container, STREAM).unwrap();
    let fail = writer
        .append(RecordData::Begin {
            transaction_id: 1,
            single: true,
            operation: Operation {
                redo: Some(OperationData::new(vec![vec![9; 960_000]]).unwrap()),
                ..Default::default()
            },
        })
        .unwrap_err();
    assert!(fail.is_uncertain());
    assert_eq!(writer.flushed_position(), 700);
    assert!(matches!(writer.flush(), Err(Error::Closed)));
    assert!(matches!(writer.append(begin(2, true)), Err(Error::Closed)));
    drop(container);
    let log = RvdContainer::open(&file.0, LOG).unwrap();
    let scan = reader(&log);
    scan.validate().unwrap();
    assert_eq!(scan.end(), 700);
}

#[test]
fn malformed_v2_history_is_rejected_even_when_ktl_integrity_is_valid() {
    let (file, mut container) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut container, STREAM).unwrap();
    let begin = writer.append(begin(8, false)).unwrap();
    let end = writer
        .append(RecordData::End {
            transaction_id: 8,
            committed: true,
        })
        .unwrap();
    writer.flush().unwrap();
    let mut bytes = vec![0; end.next_position as usize];
    assert_eq!(
        container
            .recovered_logical_stream(STREAM)
            .unwrap()
            .read_at(0, &mut bytes)
            .unwrap(),
        bytes.len()
    );
    drop(container);
    drop(file);
    for offset in [
        0,
        begin.position as usize + 24,
        end.position as usize + 60,
        bytes.len() - 1,
    ] {
        let (file, mut container) = File::new();
        let mut bad = bytes.clone();
        bad[offset] ^= 1;
        let mut stream = container.create_logical_stream(STREAM).unwrap();
        stream.append(&bad).unwrap();
        stream.flush_with_marker().unwrap();
        drop(container);
        let log = RvdContainer::open(&file.0, LOG).unwrap();
        let scan = reader(&log);
        assert!(scan.validate().is_err(), "offset {offset}");
        drop(log);
        let mut container = RvdWriter::resume(&file.0, LOG).unwrap();
        assert!(PhysicalLogWriter::resume(&mut container, STREAM).is_err());
    }
}
