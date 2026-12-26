use fube_log::{Geometry, RvdContainer, RvdWriter};
use fube_txn::{
    storage::{
        AsyncPhysicalLogWriter, InformationEvent, LogHead, Operation, PhysicalLogReader,
        PhysicalLogWriter, ProgressEntry, RecordData, Recovery, RecoveryPlan,
    },
    Epoch, Error, OperationData,
};
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
use uuid::Uuid;

#[path = "storage/backup.rs"]
mod backup;
#[path = "storage/checkpoint.rs"]
mod registry_checkpoint;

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

fn replay_plan<'a>(reader: &'a PhysicalLogReader<'_>) -> RecoveryPlan<'a> {
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!("unexpected state removal");
    };
    plan
}

fn checkpoint(earliest_pending: Option<u64>) -> RecordData {
    RecordData::BeginCheckpoint {
        vector: vec![ProgressEntry {
            epoch: ZERO,
            lsn: 0,
            primary: -1,
            ticks: 0,
        }],
        earliest_pending,
        epoch: ZERO,
        history: fube_txn::storage::backup::History::EMPTY,
        periodic_times: (0, 0),
    }
}

fn end(transaction_id: i64, committed: bool) -> RecordData {
    RecordData::End {
        transaction_id,
        committed,
    }
}

#[test]
fn atomic_frames_omit_only_redo_only_undo_and_fence_tail_cuts() {
    let (_file, mut container) = File::new();
    let atomic = |transaction_id, redo_only, undo| RecordData::Atomic {
        transaction_id,
        redo_only,
        operation: Operation {
            undo,
            ..Default::default()
        },
    };
    let (redo, undoable) = {
        let mut writer = PhysicalLogWriter::create(&mut container, STREAM).unwrap();
        for id in [0, 1, i64::MIN] {
            assert!(writer.append(atomic(id, false, None)).is_err());
        }
        let empty = OperationData::new(vec![]).unwrap();
        assert!(writer.append(atomic(-1, true, Some(empty))).is_err());
        let redo = writer.append(atomic(-1, true, None)).unwrap();
        let undoable = writer.append(atomic(-2, false, None)).unwrap();
        assert_eq!((redo.lsn, undoable.lsn), (2, 3));
        assert!(redo.parent.is_none() && undoable.parent.is_none());
        assert_eq!(
            undoable.next_position - undoable.position,
            redo.next_position - redo.position + 4
        );
        writer.flush().unwrap();
        (redo, undoable)
    };
    assert!(PhysicalLogWriter::truncate_tail(&mut container, STREAM, 1).is_err());
    {
        let reader = PhysicalLogReader::new(container.recovered_logical_stream(STREAM).unwrap());
        assert_eq!(reader.read_at(redo.position).unwrap().unwrap(), redo);
        assert_eq!(
            reader.read_at(undoable.position).unwrap().unwrap(),
            undoable
        );
        assert!(replay_plan(&reader).info().pending.is_empty());
    }
    PhysicalLogWriter::truncate_tail(&mut container, STREAM, 2).unwrap();
    let reader = PhysicalLogReader::new(container.recovered_logical_stream(STREAM).unwrap());
    let plan = replay_plan(&reader);
    assert_eq!(
        (plan.info().tail_lsn, plan.info().last_atomic_redo_lsn),
        (2, 2)
    );
}

#[test]
fn recovery_replays_whole_chains_by_commit_and_restores_checkpoint_frontiers() {
    let (file, mut container) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut container, STREAM).unwrap();
    let head = writer.head();
    writer.append(begin(1, false)).unwrap();
    let first = writer.append(begin(2, false)).unwrap();
    writer.append(end(1, true)).unwrap();
    writer.append(begin(3, false)).unwrap();
    let op = writer
        .append(RecordData::Operation {
            transaction_id: 2,
            operation: Operation::default(),
        })
        .unwrap();
    let epoch = Epoch {
        data_loss_number: 0,
        configuration_number: 4,
    };
    writer
        .append(RecordData::UpdateEpoch {
            epoch,
            primary_replica_id: 7,
            timestamp_ticks: 17,
        })
        .unwrap();
    let covered = writer.append(begin(4, true)).unwrap();
    let mut snapshot = checkpoint(Some(first.position));
    let RecordData::BeginCheckpoint { vector, .. } = &mut snapshot else {
        unreachable!()
    };
    vector.push(ProgressEntry {
        epoch,
        lsn: op.lsn,
        primary: 7,
        ticks: 17,
    });
    let cp = writer.append(snapshot).unwrap();
    let single = writer.append(begin(5, true)).unwrap();
    let end_cp = writer
        .append(RecordData::EndCheckpoint {
            head,
            begin: cp.position,
            stable: cp.lsn,
        })
        .unwrap();
    writer.append(end(3, false)).unwrap();
    let commit = writer.append(end(2, true)).unwrap();
    let pending = writer.append(begin(6, false)).unwrap();
    let next = Epoch {
        configuration_number: 8,
        ..epoch
    };
    writer
        .append(RecordData::UpdateEpoch {
            epoch: next,
            primary_replica_id: 8,
            timestamp_ticks: 21,
        })
        .unwrap();
    let barrier = writer.append(RecordData::Barrier(commit.lsn)).unwrap();
    writer.flush().unwrap();
    drop(container);

    {
        let log = RvdContainer::open(&file.0, LOG).unwrap();
        let scan = reader(&log);
        let plan = replay_plan(&scan);
        let info = plan.info();
        assert_eq!(info.head, head);
        assert_eq!(info.begin_checkpoint, cp.position);
        assert_eq!(info.end_checkpoint, end_cp.position);
        assert_eq!(info.complete_checkpoint, None);
        assert_eq!(info.checkpoint_lsn, covered.lsn);
        assert_eq!(info.replay_start, first.position);
        assert_eq!((info.tail_lsn, info.tail_psn), (barrier.lsn, barrier.psn));
        assert_eq!(info.stable_lsn, commit.lsn);
        assert_eq!(
            info.pending,
            [(6, (pending.position, pending.position))].into()
        );
        assert_eq!(info.vector.len(), 3);
        assert_eq!(
            info.vector[2],
            ProgressEntry {
                epoch: next,
                lsn: pending.lsn,
                primary: 8,
                ticks: 21,
            }
        );
        let mut redo = Vec::new();
        plan.replay(|item| {
            redo.push((
                item.transaction_id,
                item.lsn,
                item.commit_lsn,
                item.operation.redo,
            ));
            Ok(())
        })
        .unwrap();
        let value = Some(OperationData::new(vec![vec![], vec![1, 2, 3], vec![]]).unwrap());
        assert_eq!(
            redo,
            [
                (5, single.lsn, single.lsn, value.clone()),
                (2, first.lsn, commit.lsn, value),
                (2, op.lsn, commit.lsn, None),
            ]
        );
        let mut calls = 0;
        let error = plan.replay(|_| {
            calls += 1;
            Err(Error::Closed)
        });
        assert!(matches!(error, Err(Error::Closed)));
        assert_eq!(calls, 1);
    }
    let mut container = RvdWriter::resume(&file.0, LOG).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut container, STREAM).unwrap();
    let complete = writer.append(RecordData::CompleteCheckpoint(head)).unwrap();
    writer.append(checkpoint(Some(pending.position))).unwrap();
    writer.flush().unwrap();
    drop(container);
    let log = RvdContainer::open(&file.0, LOG).unwrap();
    let scan = reader(&log);
    let plan = replay_plan(&scan);
    assert_eq!(plan.info().begin_checkpoint, cp.position);
    assert_eq!(plan.info().complete_checkpoint, Some(complete.position));
}

#[test]
fn process_exit_during_prepare_keeps_the_prior_checkpoint_and_pending_begin() {
    const CHILD: &str = "FUBE_TXN_CHECKPOINT_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut container = File::create(Path::new(&path));
        let mut writer = PhysicalLogWriter::create(&mut container, STREAM).unwrap();
        writer.append(begin(8, true)).unwrap();
        let pending = writer.append(begin(9, false)).unwrap();
        writer.append(checkpoint(Some(pending.position))).unwrap();
        writer.flush().unwrap();
        std::process::exit(73);
    }
    let file = File(File::path());
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "process_exit_during_prepare_keeps_the_prior_checkpoint_and_pending_begin",
        ])
        .env(CHILD, &file.0)
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let mut container = RvdWriter::resume(&file.0, LOG).unwrap();
    let scan = PhysicalLogReader::new(container.recovered_logical_stream(STREAM).unwrap());
    let plan = replay_plan(&scan);
    assert_eq!(plan.info().checkpoint_lsn, 0);
    assert!(plan.info().complete_checkpoint.is_some());
    let pending = plan.info().pending[&9].0;
    let mut ids = Vec::new();
    plan.replay(|item| {
        ids.push(item.transaction_id);
        Ok(())
    })
    .unwrap();
    assert_eq!(ids, [8]);

    let mut writer = PhysicalLogWriter::resume(&mut container, STREAM).unwrap();
    writer
        .append(RecordData::Information(InformationEvent::Recovered))
        .unwrap();
    let commit = writer.append(end(9, true)).unwrap();
    assert_eq!(commit.parent, Some(pending));
    let cp = writer.append(checkpoint(None)).unwrap();
    let head = writer.head();
    writer
        .append(RecordData::EndCheckpoint {
            head,
            begin: cp.position,
            stable: commit.lsn,
        })
        .unwrap();
    writer.flush().unwrap();
    drop(container);
    let log = RvdContainer::open(&file.0, LOG).unwrap();
    let scan = reader(&log);
    let plan = replay_plan(&scan);
    assert_eq!(plan.info().checkpoint_lsn, commit.lsn);
    assert_eq!(plan.info().replay_start, cp.position);
    assert_eq!(plan.info().complete_checkpoint, None);
    assert!(plan.info().pending.is_empty());
    plan.replay(|_| panic!("checkpoint already covers both commits"))
        .unwrap();
}

#[test]
fn retained_index_recovers_after_ktl_trim_and_continues_pending_transaction() {
    let (file, mut container) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut container, STREAM).unwrap();
    let old_head = writer.head();
    writer.append(begin(1, false)).unwrap();
    writer.flush().unwrap();
    let earlier = writer.append(RecordData::Indexing(ZERO)).unwrap();
    let index = writer.append(RecordData::Indexing(ZERO)).unwrap();
    let head = LogHead {
        position: index.position,
        lsn: index.lsn,
        psn: index.psn,
        epoch: ZERO,
    };
    let first = writer.append(begin(2, false)).unwrap();
    writer.append(end(1, true)).unwrap();
    let cp = writer.append(checkpoint(Some(first.position))).unwrap();
    writer
        .append(RecordData::EndCheckpoint {
            head: old_head,
            begin: cp.position,
            stable: cp.lsn,
        })
        .unwrap();
    writer
        .append(RecordData::CompleteCheckpoint(old_head))
        .unwrap();
    writer
        .append(RecordData::TruncateHead {
            head: LogHead {
                position: earlier.position,
                lsn: earlier.lsn,
                psn: earlier.psn,
                epoch: ZERO,
            },
            stable: true,
            ticks: 89,
        })
        .unwrap();
    let trim = writer
        .append(RecordData::TruncateHead {
            head,
            stable: true,
            ticks: 90,
        })
        .unwrap();
    writer.append(RecordData::Barrier(cp.lsn)).unwrap();
    writer.flush().unwrap();
    let mut stream = container.resume_logical_stream(STREAM).unwrap();
    stream.truncate_head(head.position).unwrap();
    stream.truncate_tail(trim.next_position).unwrap();
    drop(container);

    {
        let log = RvdContainer::open(&file.0, LOG).unwrap();
        let scan = reader(&log);
        assert_eq!(scan.start(), head.position);
        assert!(scan.read_at(0).is_err());
        scan.validate().unwrap();
        let plan = replay_plan(&scan);
        assert_eq!(plan.info().head, head);
        assert_eq!(plan.info().replay_start, first.position);
        plan.replay(|_| panic!("uncommitted or covered operation"))
            .unwrap();
    }
    let mut container = RvdWriter::resume(&file.0, LOG).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut container, STREAM).unwrap();
    assert_eq!(writer.head(), head);
    let commit = writer.append(end(2, true)).unwrap();
    assert_eq!(commit.parent, Some(first.position));
    assert_eq!(commit.previous_physical, Some(trim.position));
    assert_eq!(commit.psn, trim.psn + 1);
    writer.flush().unwrap();
    drop(container);
    let log = RvdContainer::open(&file.0, LOG).unwrap();
    let scan = reader(&log);
    let plan = replay_plan(&scan);
    let mut redo = Vec::new();
    plan.replay(|item| {
        redo.push((item.transaction_id, item.lsn, item.commit_lsn));
        Ok(())
    })
    .unwrap();
    assert_eq!(redo, [(2, first.lsn, commit.lsn)]);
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
            history: fube_txn::storage::backup::History::EMPTY,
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
        assert!(matches!(scan.recover(), Ok(Recovery::RemovingState)));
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

#[tokio::test]
async fn tail_cut_recovers_the_last_same_lsn_frame_and_reopens_a_committed_chain() {
    const CHILD: &str = "FUBE_TXN_TAIL_CUT";
    if let Some(path) = std::env::var_os(CHILD) {
        let container = RvdWriter::resume(Path::new(&path), LOG).unwrap();
        let _writer = AsyncPhysicalLogWriter::truncate_tail(container, STREAM, 4)
            .await
            .unwrap();
        std::process::exit(73);
    }
    let (file, mut container) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut container, STREAM).unwrap();
    let first = writer.append(begin(1, false)).unwrap();
    writer.append(begin(2, true)).unwrap();
    let op = writer
        .append(RecordData::Operation {
            transaction_id: 1,
            operation: Operation::default(),
        })
        .unwrap();
    let epoch = Epoch {
        configuration_number: 4,
        ..ZERO
    };
    writer
        .append(RecordData::UpdateEpoch {
            epoch,
            primary_replica_id: 7,
            timestamp_ticks: 11,
        })
        .unwrap();
    writer.append(RecordData::Indexing(epoch)).unwrap();
    let kept = writer
        .append(RecordData::Information(InformationEvent::CopyFinished))
        .unwrap();
    writer.append(end(1, true)).unwrap();
    writer.append(begin(3, true)).unwrap();
    writer
        .append(RecordData::UpdateEpoch {
            epoch: Epoch {
                configuration_number: 5,
                ..ZERO
            },
            primary_replica_id: 8,
            timestamp_ticks: 12,
        })
        .unwrap();
    writer.flush().unwrap();
    drop(container);

    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tail_cut_recovers_the_last_same_lsn_frame_and_reopens_a_committed_chain",
        ])
        .env(CHILD, &file.0)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(73), "{output:?}");
    let container = RvdWriter::resume(&file.0, LOG).unwrap();
    let stream = container.recovered_logical_stream(STREAM).unwrap();
    // Bootstrap, Recovered, original batch, KTL zero-byte cut, V2 marker.
    assert_eq!(stream.highest_operation_id(), 5);
    let mut frame = [0; 60];
    assert_eq!(stream.read_at(kept.next_position, &mut frame).unwrap(), 60);
    assert_eq!(&frame[8..12], &11_i32.to_le_bytes());
    assert_eq!(&frame[52..56], &4_u32.to_le_bytes());
    let scan = PhysicalLogReader::new(stream);
    scan.validate().unwrap();
    let marker = scan.read_previous(scan.end()).unwrap().unwrap();
    assert_eq!(marker.data, RecordData::TruncateTail);
    assert_eq!(
        (marker.position, marker.lsn, marker.psn),
        (kept.next_position, 4, kept.psn + 1)
    );
    assert_eq!(marker.previous_physical, Some(kept.position));
    assert_eq!(marker.linked_physical, kept.linked_physical);
    let plan = replay_plan(&scan);
    assert_eq!(plan.info().vector.last().unwrap().epoch, epoch);
    assert_eq!(plan.info().pending[&1], (first.position, op.position));
    let mut redo = Vec::new();
    plan.replay(|r| {
        redo.push(r.transaction_id);
        Ok(())
    })
    .unwrap();
    assert_eq!(redo, [2]);
    let mut writer = AsyncPhysicalLogWriter::resume(container, STREAM)
        .await
        .unwrap();
    let (decision, receipt) = writer.submit(end(1, true)).unwrap();
    assert_eq!(decision.parent, Some(op.position));
    assert_eq!(decision.previous_physical, Some(marker.position));
    assert_eq!((decision.lsn, decision.psn), (5, marker.psn + 1));
    assert_eq!(receipt.await.unwrap(), decision.next_position);
    let container = writer.close().await.unwrap();
    let scan = PhysicalLogReader::new(container.recovered_logical_stream(STREAM).unwrap());
    let mut redo = Vec::new();
    replay_plan(&scan)
        .replay(|r| {
            redo.push((r.lsn, r.commit_lsn));
            Ok(())
        })
        .unwrap();
    assert_eq!(redo, [(3, 3), (2, 5), (4, 5)]);
}

#[test]
fn tail_cut_reissues_only_displaced_checkpoint_records_at_the_new_tail() {
    for target in [2, 3, 4] {
        let (_file, mut log) = File::new();
        let mut writer = PhysicalLogWriter::create(&mut log, STREAM).unwrap();
        let head = writer.head();
        let first = writer.append(begin(1, false)).unwrap();
        let cp = writer.append(checkpoint(Some(first.position))).unwrap();
        writer.append(begin(2, true)).unwrap();
        let old_end = writer
            .append(RecordData::EndCheckpoint {
                begin: cp.position,
                stable: cp.lsn,
                head,
            })
            .unwrap();
        writer.append(end(1, true)).unwrap();
        let old_complete = writer.append(RecordData::CompleteCheckpoint(head)).unwrap();
        writer.append(RecordData::Barrier(cp.lsn)).unwrap();
        writer.flush().unwrap();

        let mut writer = PhysicalLogWriter::truncate_tail(&mut log, STREAM, target).unwrap();
        let next = writer.append(begin(3, true)).unwrap();
        assert_eq!(next.lsn, target + 1);
        writer.flush().unwrap();
        let scan = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
        scan.validate().unwrap();
        let plan = replay_plan(&scan);
        let info = plan.info();
        assert_eq!(info.begin_checkpoint, cp.position);
        assert_eq!(info.replay_start, first.position);
        assert_eq!(info.pending.contains_key(&1), target < 4);
        let end = scan.read_at(info.end_checkpoint).unwrap().unwrap();
        let complete = scan
            .read_at(info.complete_checkpoint.unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(end.data, old_end.data);
        assert_eq!(end.lsn, target.min(old_end.lsn));
        assert_eq!(complete.data, old_complete.data);
        assert_eq!(complete.lsn, target);
        assert_eq!(complete.linked_physical, Some(end.position));
        let cut = scan.read_previous(next.position).unwrap().unwrap();
        assert_eq!(cut.data, RecordData::TruncateTail);
        assert_eq!(cut.linked_physical, Some(complete.position));
        assert_eq!(cut.psn, complete.psn + 1);
    }
}

#[test]
fn tail_cut_rejects_unsafe_boundaries_without_changing_the_marker() {
    let (_file, mut log) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut log, STREAM).unwrap();
    writer.append(begin(1, true)).unwrap();
    writer.append(begin(2, true)).unwrap();
    writer.append(RecordData::Barrier(3)).unwrap();
    let marked = writer.flush().unwrap();
    for target in [-1, 2, 4, 5] {
        assert!(matches!(
            PhysicalLogWriter::truncate_tail(&mut log, STREAM, target),
            Err(Error::InvalidInput(_))
        ));
        let stream = log.recovered_logical_stream(STREAM).unwrap();
        assert_eq!(
            (stream.write_position(), stream.highest_operation_id()),
            (marked, 3)
        );
    }
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    let cp = writer.append(checkpoint(None)).unwrap();
    writer
        .append(RecordData::EndCheckpoint {
            head: writer.head(),
            begin: cp.position,
            stable: cp.lsn,
        })
        .unwrap();
    writer.append(begin(3, true)).unwrap();
    writer.flush().unwrap();
    assert!(PhysicalLogWriter::truncate_tail(&mut log, STREAM, cp.lsn).is_err());
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    writer
        .append(RecordData::CompleteCheckpoint(writer.head()))
        .unwrap();
    writer.flush().unwrap();
    assert!(PhysicalLogWriter::truncate_tail(&mut log, STREAM, cp.lsn - 1).is_err());
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    writer
        .append(RecordData::Information(InformationEvent::RemovingState))
        .unwrap();
    writer.flush().unwrap();
    assert!(matches!(
        PhysicalLogWriter::truncate_tail(&mut log, STREAM, cp.lsn),
        Err(Error::Closed)
    ));
}

#[tokio::test]
async fn tail_cut_keeps_the_ktl_boundary_when_the_v2_marker_cannot_fit() {
    let (file, mut log) = File::new();
    let mut writer = PhysicalLogWriter::create(&mut log, STREAM).unwrap();
    // In this 1 MiB ring 216 user blocks leave room only for KTL's cut.
    for _ in 0..213 {
        writer.append(RecordData::Barrier(1)).unwrap();
        writer.flush().unwrap();
    }
    let kept = writer.flushed_position();
    let removed = writer.append(begin(5, true)).unwrap();
    writer.flush().unwrap();
    let Err(error) = AsyncPhysicalLogWriter::truncate_tail(log, STREAM, removed.lsn - 1).await
    else {
        panic!("writer must not resume after a failed TruncateTail flush");
    };
    assert!(error.is_uncertain());
    let container = RvdContainer::open(&file.0, LOG).unwrap();
    let scan = reader(&container);
    assert_eq!(scan.end(), kept);
    assert_eq!(
        scan.read_previous(kept).unwrap().unwrap().data,
        RecordData::Barrier(1)
    );
    assert_eq!(replay_plan(&scan).info().tail_lsn, removed.lsn - 1);
}

#[test]
fn tail_cut_respects_stable_and_physically_reclaimed_heads() {
    for (stable, reclaimed) in [(false, false), (true, false), (false, true)] {
        let (_file, mut log) = File::new();
        let mut writer = PhysicalLogWriter::create(&mut log, STREAM).unwrap();
        let old = writer.head();
        let index = writer.append(RecordData::Indexing(ZERO)).unwrap();
        let head = LogHead {
            position: index.position,
            lsn: index.lsn,
            psn: index.psn,
            epoch: ZERO,
        };
        writer.append(begin(1, true)).unwrap();
        let cp = writer.append(checkpoint(None)).unwrap();
        writer
            .append(RecordData::EndCheckpoint {
                head: old,
                begin: cp.position,
                stable: cp.lsn,
            })
            .unwrap();
        writer.append(RecordData::CompleteCheckpoint(old)).unwrap();
        writer.append(begin(2, true)).unwrap();
        let trim = writer
            .append(RecordData::TruncateHead {
                head,
                stable,
                ticks: 1,
            })
            .unwrap();
        let barrier = writer.append(RecordData::Barrier(cp.lsn)).unwrap();
        writer.append(RecordData::Barrier(cp.lsn)).unwrap();
        writer.flush().unwrap();
        if reclaimed {
            let mut stream = log.resume_logical_stream(STREAM).unwrap();
            stream.truncate_head(head.position).unwrap();
            stream.truncate_tail(barrier.next_position).unwrap();
        }
        let target = if stable || reclaimed {
            assert!(PhysicalLogWriter::truncate_tail(&mut log, STREAM, cp.lsn).is_err());
            trim.lsn
        } else {
            cp.lsn
        };
        let expected = if target == trim.lsn { head } else { old };
        let writer = PhysicalLogWriter::truncate_tail(&mut log, STREAM, target).unwrap();
        assert_eq!(writer.head(), expected);
        let scan = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
        scan.validate().unwrap();
        assert_eq!(replay_plan(&scan).info().head, expected);
    }
}

#[tokio::test]
async fn async_receipt_survives_process_exit_and_resumes_the_pending_chain() {
    const CHILD: &str = "FUBE_ASYNC_WRITER_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut writer = AsyncPhysicalLogWriter::create(File::create(Path::new(&path)), STREAM)
            .await
            .unwrap();
        let (first, ignored) = writer.submit(begin(21, false)).unwrap();
        drop(ignored);
        assert!(matches!(
            writer.submit(begin(21, true)),
            Err(Error::InvalidInput(_))
        ));
        let (single, receipt) = writer.submit(begin(22, true)).unwrap();
        assert_eq!(single.position, first.next_position);
        assert_eq!(receipt.await.unwrap(), single.next_position);
        std::process::exit(73);
    }
    let file = File(File::path());
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "async_receipt_survives_process_exit_and_resumes_the_pending_chain",
        ])
        .env(CHILD, &file.0)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(73), "{output:?}");
    let container = RvdWriter::resume(&file.0, LOG).unwrap();
    let scan = PhysicalLogReader::new(container.recovered_logical_stream(STREAM).unwrap());
    let plan = replay_plan(&scan);
    assert_eq!(plan.info().tail_lsn, 3);
    let parent = plan.info().pending[&21].0;
    let head = plan.info().head;
    let mut writer = AsyncPhysicalLogWriter::resume(container, STREAM)
        .await
        .unwrap();
    assert_eq!(writer.head(), head);
    let (commit, receipt) = writer.submit(end(21, true)).unwrap();
    assert_eq!((commit.lsn, commit.parent), (4, Some(parent)));
    let (closed, last) = writer
        .submit(RecordData::Information(InformationEvent::Closed))
        .unwrap();
    assert_eq!(closed.lsn, commit.lsn);
    let container = writer.close().await.unwrap();
    assert_eq!(last.await.unwrap(), closed.next_position);
    assert!([commit.next_position, closed.next_position].contains(&receipt.await.unwrap()));
    let scan = PhysicalLogReader::new(container.recovered_logical_stream(STREAM).unwrap());
    assert_eq!(scan.end(), closed.next_position);
    let mut applied = Vec::new();
    replay_plan(&scan)
        .replay(|op| {
            applied.push((op.transaction_id, op.lsn, op.commit_lsn));
            Ok(())
        })
        .unwrap();
    assert_eq!(applied, [(22, 3, 3), (21, 2, 4)]);
}

#[tokio::test]
async fn async_disk_failure_fences_submission_and_close_at_the_last_marker() {
    let (file, container) = File::new();
    let mut writer = AsyncPhysicalLogWriter::create(container, STREAM)
        .await
        .unwrap();
    let (first, marked) = writer.submit(begin(1, true)).unwrap();
    assert_eq!(marked.await.unwrap(), first.next_position);
    let (_, failed) = writer
        .submit(RecordData::Begin {
            transaction_id: 2,
            single: true,
            operation: Operation {
                redo: Some(OperationData::new(vec![vec![9; 960_000]]).unwrap()),
                ..Default::default()
            },
        })
        .unwrap();
    let error = failed.await.unwrap_err();
    assert!(error.is_uncertain());
    assert!(matches!(writer.submit(begin(3, true)), Err(Error::Closed)));
    let Err(close) = writer.close().await else {
        panic!("returned a failed container")
    };
    assert!(close.is_uncertain());
    assert_eq!(close.to_string(), error.to_string());
    let log = RvdContainer::open(&file.0, LOG).unwrap();
    let scan = reader(&log);
    scan.validate().unwrap();
    assert_eq!(scan.end(), first.next_position);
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
    let scan = PhysicalLogReader::new(container.recovered_logical_stream(STREAM).unwrap());
    let complete = replay_plan(&scan).info().complete_checkpoint.unwrap() as usize;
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
        complete + 44, // linked EndCheckpoint
        complete + 88, // indexing record named by the head section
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
        assert!(scan.recover().is_err(), "offset {offset}");
        drop(log);
        let mut container = RvdWriter::resume(&file.0, LOG).unwrap();
        assert!(PhysicalLogWriter::resume(&mut container, STREAM).is_err());
    }
}
