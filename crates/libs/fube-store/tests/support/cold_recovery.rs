use super::*;
use fube_log::{Geometry, RvdWriter};
use fube_txn::storage::{
    InformationEvent, PhysicalLogReader, PhysicalLogWriter, PhysicalRecord, ProgressEntry,
    ProviderMode, RecordData, RecoveredProviders, Recovery, RecoveryPlan, RegistryMetadata,
    StateManagerCheckpoint,
};
use std::{path::Path, process::Command};

const STREAM: Uuid = Uuid::from_u128(102);
const CHILD: &str = "FUBE_STORE_RECOVERY_CHILD";
const PROVIDER: i64 = 42;

fn row(id: i64, name: &str, create_lsn: i64) -> RegistryMetadata {
    RegistryMetadata {
        id,
        parent: 0,
        name: name.into(),
        type_name: TYPE.into(),
        create_lsn,
        delete_lsn: -1,
        mode: ProviderMode::Active,
        initialization: None,
    }
}

fn reader(log: &RvdWriter) -> PhysicalLogReader<'_> {
    PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap())
}

fn plan<'a>(reader: &'a PhysicalLogReader<'_>) -> RecoveryPlan<'a> {
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!("unexpected RemovingState")
    };
    plan
}

fn begin(transaction_id: i64, single: bool, operation: Operation) -> RecordData {
    RecordData::Begin {
        transaction_id,
        single,
        operation,
    }
}

fn write(id: i64, change: Change) -> Operation {
    operation(id, change).unwrap().named(PROVIDER).unwrap()
}

fn end(transaction_id: i64, committed: bool) -> RecordData {
    RecordData::End {
        transaction_id,
        committed,
    }
}

async fn seed(writer: &mut PhysicalLogWriter<'_>, owner: &Owner, store: &Map, change: Change) {
    let tx = owner.create_transaction().unwrap();
    let id = tx.get_transaction_id();
    let op = operation(id, change).unwrap();
    let record = writer
        .append(begin(id, true, op.clone().named(PROVIDER).unwrap()))
        .unwrap();
    writer.flush().unwrap();
    Owner::apply(store, tx, record.lsn, op).await.unwrap();
}

async fn stage(
    writer: &mut PhysicalLogWriter<'_>,
    registry: &mut StateManagerCheckpoint,
    store: &Map,
    earliest_pending: Option<u64>,
) -> PhysicalRecord {
    let epoch = writer.head().epoch;
    let cp = writer
        .append(RecordData::BeginCheckpoint {
            vector: vec![ProgressEntry {
                epoch,
                lsn: 0,
                primary: -1,
                ticks: 0,
            }],
            earliest_pending,
            epoch,
            history: fube_txn::storage::backup::History::EMPTY,
            periodic_times: (0, 0),
        })
        .unwrap();
    store.prepare_checkpoint(cp.lsn).unwrap();
    writer.flush().unwrap();
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    registry
        .perform_checkpoint(&cp, &[row(PROVIDER, NAME, 2)])
        .unwrap();
    cp
}

fn mark_end(writer: &mut PhysicalLogWriter<'_>, cp: &PhysicalRecord) {
    writer
        .append(RecordData::EndCheckpoint {
            head: writer.head(),
            begin: cp.position,
            stable: cp.lsn,
        })
        .unwrap();
    writer.flush().unwrap();
}

async fn interrupt(root: &Path, partition: Uuid, window: &str) -> ! {
    let f = Fixture::primary(partition).await;
    let owner = Owner::new_in(&f, root.join(PROVIDER.to_string()));
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    let mut log = RvdWriter::create_sparse(
        &root.join("log"),
        partition,
        "V2",
        1 << 20,
        Geometry {
            max_streams: 2,
            max_record_size: 65536,
            max_queued_write_depth: 65536,
        },
    )
    .unwrap();
    PhysicalLogWriter::create(&mut log, STREAM).unwrap();
    let mut registry =
        StateManagerCheckpoint::recover(root, partition, 1, &plan(&reader(&log))).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    let insert = Operation::insert_provider(&row(PROVIDER, NAME, 2)).unwrap();
    writer.append(begin(20, true, insert)).unwrap();
    for key in 6..=8 {
        seed(
            &mut writer,
            &owner,
            &store,
            Change::Add(key, vec![key as u8 * 10]),
        )
        .await;
    }
    writer.append(RecordData::Barrier(5)).unwrap();
    let first = stage(&mut writer, &mut registry, &store, None).await;
    mark_end(&mut writer, &first);
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    registry.complete_checkpoint(&plan(&reader(&log))).unwrap();
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    writer
        .append(RecordData::CompleteCheckpoint(writer.head()))
        .unwrap();
    writer.flush().unwrap();

    seed(&mut writer, &owner, &store, Change::Remove(8)).await;
    let pending = writer
        .append(begin(80, false, write(80, Change::Update(7, vec![71]))))
        .unwrap();
    writer.append(RecordData::Barrier(8)).unwrap();
    let second = stage(&mut writer, &mut registry, &store, Some(pending.position)).await;
    writer
        .append(begin(90, true, write(90, Change::Add(10, vec![100]))))
        .unwrap();
    writer
        .append(RecordData::Operation {
            transaction_id: 80,
            operation: write(80, Change::Add(11, vec![110])),
        })
        .unwrap();
    writer.append(end(80, true)).unwrap();
    writer
        .append(begin(91, false, write(91, Change::Remove(6))))
        .unwrap();
    writer.append(end(91, false)).unwrap();
    writer
        .append(begin(92, false, write(92, Change::Add(12, vec![120]))))
        .unwrap();
    writer.flush().unwrap();
    if window != "prepare" {
        mark_end(&mut writer, &second);
    }
    match window {
        "prepare" | "end" => {}
        "provider" => {
            let dir = &owner.directory;
            fs::rename(
                dir.join("current_metadata.sfm"),
                dir.join("backup_metadata.sfm"),
            )
            .unwrap();
        }
        "registry" => {
            store
                .complete_checkpoint(Cancellation::default())
                .await
                .unwrap();
            fs::rename(root.join("StateManager.cpt"), root.join("StateManager.bkp")).unwrap();
        }
        _ => panic!("unknown crash window"),
    }
    let mut stream = log.resume_logical_stream(STREAM).unwrap();
    stream.append(b"unmarked partial V2 frame").unwrap();
    stream.flush().unwrap();
    std::process::exit(73)
}

async fn activate(owner: &Owner, providers: &RecoveredProviders) -> Arc<Map> {
    owner.bind(providers.get(NAME).unwrap());
    let store = Map::get(owner, NAME).unwrap();
    store
        .change_role(ReplicaRole::Primary, Cancellation::default())
        .await
        .unwrap();
    store
}

async fn verify(owner: &Owner, providers: &RecoveredProviders, continued: bool) {
    let store = activate(owner, providers).await;
    let tx = owner.create_transaction().unwrap();
    let view = store.create_or_find_transaction(tx.clone()).unwrap();
    assert_eq!(store.count(), if continued { 5 } else { 4 });
    for (key, expected) in [
        (6, Some((3, vec![60]))),
        (7, Some((12, vec![71]))),
        (8, None),
        (10, Some((10, vec![100]))),
        (11, Some((12, vec![110]))),
        (12, continued.then_some((16, vec![120]))),
    ] {
        assert_eq!(
            view.conditional_get(&key, None, Cancellation::default())
                .await
                .unwrap(),
            expected,
            "key {key}"
        );
    }
    tx.dispose().unwrap();
}

fn crash(root: &Path, partition: Uuid, window: &str) {
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "persistence::cold_recovery::restart_from_marked_log",
        ])
        .env(CHILD, root)
        .env("FUBE_STORE_PARTITION", partition.to_string())
        .env("FUBE_STORE_WINDOW", window)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(73), "{window}: {output:?}");
}

async fn restart(f: &Fixture, window: &str) {
    let owner = Owner::new(f);
    let root = &owner.directory;
    let partition = f.native.identity().partition_id;
    crash(root, partition, window);
    let mut log = RvdWriter::resume(&root.join("log"), partition).unwrap();
    let scan = reader(&log);
    let recovery = plan(&scan);
    let info = recovery.info();
    let prepared_only = window == "prepare";
    assert_eq!(info.checkpoint_lsn, if prepared_only { 6 } else { 9 });
    assert_eq!(info.complete_checkpoint.is_some(), prepared_only);
    assert_eq!(info.tail_lsn, 15);
    assert_eq!(info.pending.keys().copied().collect::<Vec<_>>(), [92]);
    let changes = Arc::new(Recorder::default());
    let factory = Arc::new(ObservedFactory(Owner::factory(f), changes.clone()));
    let providers =
        RecoveredProviders::recover(root, partition, 1, &recovery, owner.clone(), factory)
            .await
            .unwrap();
    let mut rebuilt = vec![(6, (3, vec![60])), (7, (4, vec![70]))];
    let mut events = std::mem::take(&mut *changes.events.lock().unwrap());
    if prepared_only {
        rebuilt.push((8, (5, vec![80])));
        assert!(matches!(events.remove(0), (_, 7, false, Change::Remove(8))));
    }
    assert_eq!(*changes.rebuilds.lock().unwrap(), [rebuilt]);
    assert_eq!(
        events,
        [
            (90, 10, false, Change::Add(10, vec![100])),
            (80, 12, false, Change::Update(7, vec![71])),
            (80, 12, false, Change::Add(11, vec![110])),
        ]
    );
    verify(&owner, &providers, false).await;
    providers.close().await;

    // Only successful provider recovery authorizes the missing completion.
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    if !prepared_only {
        writer
            .append(RecordData::CompleteCheckpoint(writer.head()))
            .unwrap();
    }
    writer
        .append(RecordData::Information(InformationEvent::Recovered))
        .unwrap();
    writer.flush().unwrap();
    writer.append(end(92, true)).unwrap();
    let removed = row(43, "fabric:/removed", 17);
    writer
        .append(begin(
            93,
            true,
            Operation::insert_provider(&removed).unwrap(),
        ))
        .unwrap();
    writer
        .append(begin(
            94,
            true,
            Operation::remove_provider(&removed).unwrap(),
        ))
        .unwrap();
    writer.flush().unwrap();
    drop(log);

    let log = RvdWriter::resume(&root.join("log"), partition).unwrap();
    let scan = reader(&log);
    let recovery = plan(&scan);
    assert!(recovery.info().complete_checkpoint.is_some());
    assert!(recovery.info().pending.is_empty());
    let providers = RecoveredProviders::recover(
        root,
        partition,
        1,
        &recovery,
        owner.clone(),
        Arc::new(Owner::factory(f)),
    )
    .await
    .unwrap();
    assert!(providers.get(&removed.name).is_err());
    let deleted = providers
        .metadata()
        .into_iter()
        .find(|r| r.id == removed.id)
        .unwrap();
    assert_eq!(
        (deleted.mode, deleted.create_lsn, deleted.delete_lsn),
        (ProviderMode::DelayDelete, 17, 18)
    );
    verify(&owner, &providers, true).await;
    providers.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_pair_blocks_completion_but_value_corruption_is_lazy() {
    let partition = Uuid::new_v4();
    let f = Fixture::primary(partition).await;
    let owner = Owner::new(&f);
    let root = &owner.directory;
    crash(root, partition, "end");
    let log = RvdWriter::resume(&root.join("log"), partition).unwrap();
    let scan = reader(&log);
    let recovery = plan(&scan);
    let restore = || {
        RecoveredProviders::recover(
            root,
            partition,
            1,
            &recovery,
            owner.clone(),
            Arc::new(Owner::factory(&f)),
        )
    };

    // Only the first pair has a value page; the second contains a tombstone.
    let dir = root.join(PROVIDER.to_string());
    let values = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().unwrap() == "sfv" && path.metadata().unwrap().len() > 4096)
        .unwrap();
    let mut bytes = fs::read(&values).unwrap();
    fs::remove_file(&values).unwrap();
    assert!(
        matches!(restore().await, Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound)
    );
    assert!(dir.join("temp_metadata.sfm").exists());
    assert!(!root.join("StateManager.tmp").exists());

    // Retry the same End after registry publication, without a Rebuild handler.
    bytes[4] ^= 1;
    fs::write(&values, bytes).unwrap();
    let providers = restore().await.unwrap();
    let store = activate(&owner, &providers).await;
    let tx = owner.create_transaction().unwrap();
    let view = store.create_or_find_transaction(tx.clone()).unwrap();
    assert!(view
        .contains_key(&6, None, Cancellation::default())
        .await
        .unwrap());
    assert!(matches!(
        view.conditional_get(&6, None, Cancellation::default())
            .await,
        Err(Error::InvalidInput("TStore value checksum mismatch"))
    ));
    assert_eq!(
        view.conditional_get(&7, None, Cancellation::default())
            .await
            .unwrap(),
        Some((12, vec![71]))
    );
    tx.dispose().unwrap();
    providers.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_from_marked_log() {
    if let Some(root) = std::env::var_os(CHILD) {
        let partition = std::env::var("FUBE_STORE_PARTITION")
            .unwrap()
            .parse()
            .unwrap();
        let window = std::env::var("FUBE_STORE_WINDOW").unwrap();
        interrupt(Path::new(&root), partition, &window).await;
    }
    let f = Fixture::primary(Uuid::new_v4()).await;
    for window in ["prepare", "end", "provider", "registry"] {
        restart(&f, window).await;
    }
}
