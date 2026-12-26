use super::*;
use crate::storage::backup::{write_log, Head, History, LogRange, LogRecord, RecordBody};

fn staging(path: &Path, partition: Uuid) -> RvdWriter {
    RvdWriter::create_sparse(path, partition, "V2", 256 << 20, Geometry::default()).unwrap()
}

fn replay(log: &RvdWriter, stream: Uuid) -> Vec<(i64, i64, i64)> {
    let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
    reader.validate().unwrap();
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!("unexpected removal");
    };
    let mut applied = Vec::new();
    plan.replay(|op| {
        applied.push((op.transaction_id, op.lsn, op.commit_lsn));
        Ok(())
    })
    .unwrap();
    applied
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_full_then_incrementals_replays_uncovered_commits_and_resumes_pending_work() {
    let disk = Disk::interrupted(Uuid::new_v4());
    disk.append([RecordData::End {
        transaction_id: 12,
        committed: true,
    }]);
    let f = disk.primary(OpenMode::Existing, 2).await;
    let owner = &f.runtime;
    owner.runtime_lower().group_idle().await;
    let root = disk.folder.join("uploads");
    fs::create_dir(&root).unwrap();
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    let tx = owner.create_transaction().unwrap();
    let tx_id = tx.get_transaction_id();
    point.write(&tx, 7, 20, 200).unwrap();
    let writing = tx.clone();
    let provider = point.clone();
    owner
        .native
        .execution()
        .try_reserve()
        .unwrap()
        .run_owned(move || provider.write(&writing, 7, 21, 210))
        .await
        .unwrap();
    let op = owner.logging.tail();
    let full = save(owner, &root.join("full"), BackupOption::Full).await;
    assert_eq!(full.version.lsn, op);
    let full_chain = discover(&root).unwrap();
    tx.commit().await.unwrap();
    let commit = tx.get_commit_sequence_number();
    tx.dispose().unwrap();
    let padded = write_padded_point(owner, &point, 22, 80_000).await;
    let first = save(owner, &root.join("one"), BackupOption::Incremental).await;
    f.close().await;
    let f = incremental::reopen(&disk, epoch(3), 800).await;
    let last = save(&f.runtime, &root.join("two"), BackupOption::Incremental).await;
    let vector = f.runtime.copy_context().unwrap().vector;
    f.close().await;

    let stream = Uuid::new_v4();
    let cancel = Cancellation::default();
    let path = disk.folder.join("restored-full");
    let mut log = staging(&path, disk.partition);
    let info = full_chain.rebuild_log(&mut log, stream, &cancel).unwrap();
    assert_eq!(info.checkpoint_lsn, 4);
    assert_eq!(info.tail_lsn, op);
    assert_eq!(info.pending.len(), 1);
    let pending = info.pending[&tx_id];
    assert!(pending.0 < pending.1);
    assert_eq!(info.vector.last().unwrap().epoch, full.version.epoch);
    let mut expected = vec![(13, 6, 6), (12, 3, 7), (12, 5, 7)];
    assert_eq!(replay(&log, stream), expected);
    drop(log);

    let mut log = RvdWriter::resume(&path, disk.partition).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
    let end = writer
        .append(RecordData::End {
            transaction_id: tx_id,
            committed: true,
        })
        .unwrap();
    assert_eq!(end.parent, Some(pending.1));
    assert_eq!((end.lsn, end.psn), (op + 1, info.tail_psn + 1));
    writer.flush().unwrap();
    drop(log);
    let log = RvdWriter::resume(&path, disk.partition).unwrap();
    let mut continued = expected.clone();
    continued.extend([(tx_id, op - 1, end.lsn), (tx_id, op, end.lsn)]);
    assert_eq!(replay(&log, stream), continued);
    drop(log);

    let chain = discover(&root).unwrap();
    let path = disk.folder.join("restored-chain");
    let mut log = staging(&path, disk.partition);
    let info = chain.rebuild_log(&mut log, stream, &cancel).unwrap();
    assert_eq!(info.head.position, 0);
    assert_eq!(info.tail_lsn, last.version.lsn);
    assert_eq!(info.vector, vector);
    assert_eq!(info.last_backup.backup_id, first.backup_id);
    assert!(info.pending.is_empty());
    drop(log);
    let mut log = RvdWriter::resume(&path, disk.partition).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
    let barrier = writer.append(RecordData::Barrier(info.stable_lsn)).unwrap();
    assert_eq!(barrier.lsn, last.version.lsn + 1);
    writer.flush().unwrap();
    expected.extend([(tx_id, op - 1, commit), (tx_id, op, commit)]);
    let applied = replay(&log, stream);
    assert_eq!(applied[..expected.len()], expected);
    assert_eq!(applied.len(), expected.len() + 1);
    assert_eq!(
        (applied.last().unwrap().1, applied.last().unwrap().2),
        (padded, padded)
    );
    assert!(root.join("full/sm/backup.chkpt").is_file());
    assert!(!disk.token().exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_rebases_trimmed_heads_and_recomputes_pending_offsets() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    let root = disk.folder.join("uploads");
    fs::create_dir(&root).unwrap();
    let mut meta = save(&f.runtime, &root.join("source"), BackupOption::Full).await;
    f.close().await;
    let full = root.join("clipped");
    fs::create_dir(&full).unwrap();
    fs::rename(root.join("source/sm"), full.join("sm")).unwrap();
    let head = Head {
        epoch: EPOCH,
        lsn: 0,
        psn: 91,
    };
    let logical = RecordBody::Logical;
    let records = [
        (1, RecordBody::Indexing(EPOCH)),
        // The older checkpoint's Begin was before the selected index.
        (1, RecordBody::EndCheckpoint { head, stable: 1 }),
        (1, RecordBody::CompleteCheckpoint(head)),
        (
            2,
            logical(RecordData::Operation {
                transaction_id: 15,
                operation: point(2),
            }),
        ),
        (
            3,
            logical(RecordData::Begin {
                transaction_id: 16,
                single: false,
                operation: point(3),
            }),
        ),
        (
            4,
            logical(RecordData::End {
                transaction_id: 15,
                committed: true,
            }),
        ),
        (
            4,
            RecordBody::BeginCheckpoint {
                vector: vec![ProgressEntry {
                    epoch: EPOCH,
                    lsn: 1,
                    primary: 1,
                    ticks: 101,
                }],
                pending_offset: 999_999,
                epoch: EPOCH,
                history: History::EMPTY,
                periodic_times: (7, 9),
            },
        ),
        (4, RecordBody::EndCheckpoint { head, stable: 4 }),
        (4, RecordBody::CompleteCheckpoint(head)),
        (
            4,
            RecordBody::TruncateHead {
                head,
                stable: true,
                ticks: 33,
            },
        ),
        (
            5,
            logical(RecordData::End {
                transaction_id: 16,
                committed: true,
            }),
        ),
    ];
    let props = write_log(
        &full,
        LogRange::Full,
        records.into_iter().map(|(lsn, data)| {
            let linked_offset = if matches!(data, RecordBody::Logical(_)) {
                0
            } else {
                900_000
            };
            Ok(LogRecord {
                lsn,
                linked_offset,
                data,
            })
        }),
    )
    .unwrap();
    meta.start_version = props.start_version;
    meta.version = props.version;
    meta.write(&full).unwrap();
    let chain = discover(&full).unwrap();
    let stream = Uuid::new_v4();
    let path = disk.folder.join("staging");
    let mut log = staging(&path, disk.partition);
    let info = chain
        .rebuild_log(&mut log, stream, &Cancellation::default())
        .unwrap();
    assert_eq!(
        (info.head.position, info.head.psn, info.head.lsn),
        (0, 1, 1)
    );
    assert!(info.replay_start < info.begin_checkpoint);
    let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
    let records = reader.records().collect::<Result<Vec<_>>>().unwrap();
    assert_eq!(records[0].linked_physical, None);
    assert_eq!(records[1].parent, None);
    assert_eq!(records[3].parent, Some(records[1].position));
    assert_eq!(records[2].position, info.replay_start);
    assert_eq!(records[7].linked_physical, info.complete_checkpoint);
    assert!(matches!(records[7].data, RecordData::TruncateHead {head, ..} if head == info.head));
    assert_eq!(replay(&log, stream), [(16, 3, 5)]);
    drop(log);
    let mut log = RvdWriter::resume(&path, disk.partition).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
    assert!(writer
        .append(RecordData::End {
            transaction_id: 15,
            committed: true
        })
        .is_err());
    assert_eq!(writer.append(RecordData::Barrier(5)).unwrap().lsn, 6);
    writer.flush().unwrap();
    drop(log);

    // A checksummed log with the same LSNs is still invalid if a clipped
    // transaction would have to survive into the checkpoint's pending set.
    let bad = root.join("unfinished");
    fs::create_dir(&bad).unwrap();
    fs::rename(full.join("sm"), bad.join("sm")).unwrap();
    meta.write(&bad).unwrap();
    let records = LogReader::open(&full, BackupOption::Full)
        .unwrap()
        .map(|item| {
            let mut record = item?;
            if matches!(
                record.data,
                RecordBody::Logical(RecordData::End {
                    transaction_id: 15,
                    ..
                })
            ) {
                record.data = RecordBody::Logical(RecordData::Barrier(3));
            }
            Ok(record)
        });
    write_log(&bad, LogRange::Full, records).unwrap();
    let mut log = staging(&disk.folder.join("invalid"), disk.partition);
    assert!(discover(&bad)
        .unwrap()
        .rebuild_log(&mut log, stream, &Cancellation::default())
        .is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_rechecks_inputs_and_never_overwrites_an_existing_stream() {
    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 1).await;
    let root = disk.folder.join("uploads");
    fs::create_dir(&root).unwrap();
    save(&f.runtime, &root.join("full"), BackupOption::Full).await;
    save(
        &f.runtime,
        &root.join("increment"),
        BackupOption::Incremental,
    )
    .await;
    f.close().await;
    let chain = discover(&root).unwrap();
    let id = Uuid::new_v4();
    let mut log = staging(&disk.folder.join("staging"), disk.partition);
    let cancelled = Cancellation::default();
    cancelled.cancel();
    assert!(Status::Cancelled.matches(&chain.rebuild_log(&mut log, id, &cancelled).unwrap_err()));
    PhysicalLogWriter::create(&mut log, id).unwrap();
    let before = log.recovered_logical_stream(id).unwrap().write_position();
    assert!(chain
        .rebuild_log(&mut log, id, &Cancellation::default())
        .is_err());
    assert_eq!(
        log.recovered_logical_stream(id).unwrap().write_position(),
        before
    );
    drop(log);
    let path = root.join("increment/lr/backup.log");
    let mut bytes = fs::read(&path).unwrap();
    bytes[8] ^= 1;
    fs::write(path, bytes).unwrap();
    let mut log = staging(&disk.folder.join("damaged"), disk.partition);
    assert!(chain
        .rebuild_log(&mut log, id, &Cancellation::default())
        .is_err());
    assert!(!disk.token().exists());
}
