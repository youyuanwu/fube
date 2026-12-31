use super::*;
use crate::{
    internal::IStateProviderManager,
    kernel::record::{Record, RecordKind},
    kernel::test_support::{operation, ApplyPlan, CallbackKind, CallbackPlan, PointEvent},
    storage::{
        InformationEvent, Operation, PhysicalLogReader, PhysicalLogWriter, ProgressEntry,
        RecordData, Recovery, StateManagerCheckpoint,
    },
};
use fube_log::{Geometry, RvdWriter};
use fube_runtime::IReplicator;
use std::{fs, sync::atomic::Ordering};
use uuid::Uuid;

#[path = "incremental.rs"]
mod incremental;
#[path = "restore_chain.rs"]
mod restore_chain;

const NAME: &str = "fabric:/recovered";
const EPOCH: Epoch = epoch(1);

struct Disk {
    folder: PathBuf,
    partition: Uuid,
}

impl Drop for Disk {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.folder).unwrap();
    }
}

fn point(key: i64) -> Operation {
    Operation {
        redo: Some(PointProvider::payload(key, key * 10)),
        ..Default::default()
    }
    .named(7)
    .unwrap()
}

impl Disk {
    fn token(&self) -> PathBuf {
        self.folder
            .join("restore")
            .join(self.partition.to_string())
            .join("1/restore.token")
    }

    fn state(&self) -> PathBuf {
        self.folder.join(format!("{}_1", self.partition.simple()))
    }

    fn log_path(&self) -> PathBuf {
        self.folder.join(format!("Log_{}_1.SFLog", self.partition))
    }

    fn alias(&self, suffix: &str) -> PathBuf {
        self.folder
            .join(format!("Log_{}_1_{suffix}.SFLog", self.partition))
    }

    fn empty(partition: Uuid) -> Self {
        let disk = Self::paths(partition);
        fs::create_dir(&disk.folder).unwrap();
        disk
    }

    fn paths(partition: Uuid) -> Self {
        let folder = std::env::temp_dir().join(format!("txn-restart-{partition}"));
        Self { folder, partition }
    }

    fn interrupted(partition: Uuid) -> Self {
        Self::interrupted_with_points(partition, point)
    }

    fn interrupted_with_points(partition: Uuid, point: impl Fn(i64) -> Operation) -> Self {
        Self::interrupted_log(partition, point, false, vec![])
    }

    fn interrupted_log(
        partition: Uuid,
        point: impl Fn(i64) -> Operation,
        covered: bool,
        rows: Vec<Metadata>,
    ) -> Self {
        Self::interrupted_checkpoint(partition, point, covered, rows, (0, 0))
    }

    fn interrupted_checkpoint(
        partition: Uuid,
        point: impl Fn(i64) -> Operation,
        covered: bool,
        mut rows: Vec<Metadata>,
        periodic_times: (i64, i64),
    ) -> Self {
        let disk = Self::empty(partition);
        let folder = disk.state();
        fs::create_dir(&folder).unwrap();
        let stream = Uuid::new_v4();
        let mut log = RvdWriter::create_sparse(
            &disk.log_path(),
            partition,
            "V2",
            256 << 20,
            Geometry::default(),
        )
        .unwrap();
        PhysicalLogWriter::create(&mut log, stream).unwrap();
        let scan = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        let Recovery::Replay(plan) = scan.recover().unwrap() else {
            panic!()
        };
        let mut files = StateManagerCheckpoint::recover(&folder, partition, 1, &plan).unwrap();
        let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
        let row = Metadata {
            name: NAME.into(),
            id: 7,
            parent: 0,
            type_name: "fixture".into(),
            mode: ProviderMode::Active,
            create_lsn: 2,
            delete_lsn: -1,
            initialization: None,
        };
        writer
            .append(RecordData::Begin {
                transaction_id: 11,
                single: true,
                operation: Operation::insert_provider(&row).unwrap(),
            })
            .unwrap();
        if periodic_times.0 > periodic_times.1 {
            writer
                .append(RecordData::Indexing(writer.head().epoch))
                .unwrap();
        }
        let pending = writer
            .append(RecordData::Begin {
                transaction_id: 12,
                single: false,
                operation: point(3),
            })
            .unwrap();
        if periodic_times.0 > periodic_times.1 {
            // The newer index cannot displace the checkpoint's pending Begin.
            writer
                .append(RecordData::Indexing(writer.head().epoch))
                .unwrap();
        }
        writer
            .append(RecordData::UpdateEpoch {
                epoch: EPOCH,
                primary_replica_id: 1,
                timestamp_ticks: 50,
            })
            .unwrap();
        writer.append(RecordData::Barrier(3)).unwrap();
        if covered {
            writer
                .append(RecordData::Begin {
                    transaction_id: 16,
                    single: true,
                    operation: point(4),
                })
                .unwrap();
        }
        let mut vector = crate::kernel::memory_log::zero_vector();
        vector.push(ProgressEntry {
            epoch: EPOCH,
            lsn: 3,
            primary: 1,
            ticks: 50,
        });
        let begin = writer
            .append(RecordData::BeginCheckpoint {
                vector,
                earliest_pending: Some(pending.position),
                epoch: writer.head().epoch,
                history: crate::storage::backup::History::EMPTY,
                periodic_times,
            })
            .unwrap();
        rows.push(row);
        files.perform_checkpoint(&begin, &rows).unwrap();
        for row in rows.iter().filter(|row| row.mode == ProviderMode::Active) {
            let provider = folder.join(row.id.to_string());
            fs::create_dir(&provider).unwrap();
            fs::write(provider.join("next"), b"checkpoint").unwrap();
        }
        writer
            .append(RecordData::EndCheckpoint {
                begin: begin.position,
                head: writer.head(),
                stable: begin.lsn,
            })
            .unwrap();
        writer
            .append(RecordData::Operation {
                transaction_id: 12,
                operation: point(5),
            })
            .unwrap();
        writer
            .append(RecordData::Begin {
                transaction_id: 13,
                single: true,
                operation: point(6),
            })
            .unwrap();
        writer.flush().unwrap();
        disk
    }

    fn log(&self) -> RvdWriter {
        if self.log_path().exists() {
            RvdWriter::resume(&self.log_path(), self.partition).unwrap()
        } else {
            self.registered(1)
        }
    }

    fn registered(&self, replica: i64) -> RvdWriter {
        let path = self
            .folder
            .join(format!("{}_{replica}.stlog", self.partition));
        let catalog = fube_log::OverlayLog::resume(&path, self.partition).unwrap();
        let id = catalog
            .resolve_alias(&format!("Log_{}_{replica}", self.partition))
            .unwrap()
            .unwrap();
        catalog.open_container(id).unwrap()
    }

    fn append(&self, records: impl IntoIterator<Item = RecordData>) {
        let mut log = self.log();
        let stream = log.dedicated_stream(&self.log_path()).unwrap();
        let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
        for record in records {
            writer.append(record).unwrap();
        }
        writer.flush().unwrap();
    }

    fn replace_provider(&self, inserted: &Metadata) -> Uuid {
        let original = StateManager::new_row(7, NAME.into(), "fixture".into(), None, 0);
        let mut log = self.log();
        let stream = log.dedicated_stream(&self.log_path()).unwrap();
        let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
        writer
            .append(RecordData::End {
                transaction_id: 12,
                committed: true,
            })
            .unwrap();
        for (transaction_id, operation) in [
            (14, Operation::remove_provider(&original).unwrap()),
            (15, Operation::insert_provider(inserted).unwrap()),
        ] {
            writer
                .append(RecordData::Begin {
                    transaction_id,
                    single: true,
                    operation,
                })
                .unwrap();
        }
        writer.flush().unwrap();
        stream
    }

    fn reader<'a>(&self, log: &'a RvdWriter) -> PhysicalLogReader<'a> {
        let stream = if self.log_path().exists() {
            log.dedicated_stream(&self.log_path()).unwrap()
        } else {
            log.master().id
        };
        PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap())
    }

    fn existing(&self, f: &Fixture) -> Result<Arc<TransactionalReplicator>> {
        TransactionalReplicator::new(
            f.runtime.get_stateful_partition(),
            f.runtime.native.clone(),
            RuntimeConfig {
                log_settings: LogSettings::default(),
                registry: Some(RegistrySettings {
                    factory: f.providers.clone(),
                    metadata: vec![],
                }),
                providers: vec![],
                work_folder: self.folder.clone(),
                storage: RuntimeStorage::Ktl(OpenMode::Existing),
                data_loss: Arc::new(DataLoss),
            },
        )
    }

    async fn recover(&self, f: &Fixture) -> Result<Arc<TransactionalReplicator>> {
        let replicator = self.existing(f)?;
        replicator.open(Cancellation::default()).await?;
        let manager = &replicator.logging;
        manager.lower.script([manager
            .tail()
            .checked_add(1)
            .ok_or(Error::ResourceLimit("lower LSN exhausted"))]);
        Ok(replicator)
    }

    async fn primary(&self, mode: OpenMode, generation: i64) -> Fixture {
        Fixture::with_storage(
            self.partition,
            1,
            ReplicaRole::Primary,
            epoch(generation),
            RuntimeStorage::Ktl(mode),
            self.folder.clone(),
        )
        .await
    }
}

// Controlled replicas have no runtime lower; tests drive their log boundary directly.
async fn close_recovered(replica: &TransactionalReplicator) {
    replica.logging.close_activity_gate();
    replica.ready.store(false, Ordering::Release);
    replica
        .close_state_manager(Cancellation::default())
        .await
        .unwrap();
}

async fn close_before_reopen(replica: &TransactionalReplicator) {
    let closed = replica
        .logging
        .information(InformationEvent::Closed)
        .unwrap();
    closed.result.wait().await.as_ref().clone().unwrap();
    close_recovered(replica).await;
}

async fn remove(f: &Fixture) -> Result<()> {
    f.runtime
        .composite()
        .change_role(
            f.runtime.get_current_epoch()?,
            ReplicaRole::None,
            Cancellation::default(),
        )
        .await
}

#[derive(Default)]
struct Upload {
    entered: Completion<crate::BackupInfo>,
    decision: Completion<bool>,
}

impl crate::IBackupCallbackHandler for Upload {
    fn upload_backup(&self, info: crate::BackupInfo, _: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async move {
            assert!(self.entered.complete(Ok(info)));
            self.decision.wait().await.as_ref().clone()
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_backup_stabilizes_a_spanning_checkpoint_and_marks_only_after_upload() {
    use crate::storage::backup::{History, LogReader, Metadata as BackupMetadata, RecordBody};
    use crate::BackupOption;

    let disk = Disk::interrupted(Uuid::new_v4());
    disk.append([RecordData::End {
        transaction_id: 12,
        committed: true,
    }]);
    let f = disk.primary(OpenMode::Existing, 2).await;
    let owner = &f.runtime;
    let logging = &owner.logging;
    let lower = owner.runtime_lower();
    lower.group_idle().await;
    let start = logging.tail();
    let pause = Completion::new();
    *lower.group_pause.lock().unwrap() = Some(pause.clone());
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    let tx = owner.create_transaction().unwrap();
    point.write(&tx, 7, 22, 220).unwrap();
    let commit = tx.commit();
    until(|| logging.tail() > start).await;
    let tail = logging.tail();
    assert!(logging.stable() < tail);

    let upload = Arc::new(Upload::default());
    let work = owner.backup(upload.clone());
    until(|| upload.entered.is_completed()).await;
    let info = upload.entered.wait().await.as_ref().clone().unwrap();
    assert_eq!(info.option, BackupOption::Full);
    assert_eq!(info.parent_backup_id, info.backup_id);
    assert_eq!(info.version.lsn, tail);
    assert!(logging.stable() >= tail);
    assert!(owner.checkpoints().consistency.try_lock().is_ok());
    assert!(owner.checkpoints().state_manager_api.try_lock().is_ok());
    assert_eq!(
        logging.operations.backups.checkpoint(logging.tail()),
        Some(History::EMPTY)
    );
    assert_eq!(
        info.directory,
        disk.folder
            .join(disk.partition.to_string())
            .join("1/trbackup")
    );
    let meta = BackupMetadata::read(&info.directory, info.option).unwrap();
    assert_eq!((meta.partition_id, meta.replica_id), (disk.partition, 1));
    assert_eq!(meta.backup_id, info.backup_id);
    assert_eq!(meta.parent_backup_id, info.backup_id);
    assert_eq!(meta.start_version, info.start_version);
    assert_eq!(meta.version, info.version);
    let sm = info.directory.join("sm");
    let (checkpoint, rows) = StateManagerCheckpoint::read_backup(&sm).unwrap();
    assert_eq!(checkpoint, 4);
    assert_eq!(rows[0].name, NAME);
    assert_eq!(fs::read(sm.join("7/current")).unwrap(), b"checkpoint");
    let reader = LogReader::open(&info.directory, info.option).unwrap();
    let props = reader.properties();
    assert_eq!(props.start_version, info.start_version);
    assert_eq!(props.version, info.version);
    let records = reader.collect::<Result<Vec<_>>>().unwrap();
    assert!(matches!(records[0].data, RecordBody::Indexing(_)));
    assert_eq!(records.last().unwrap().lsn, tail);
    assert!(records.iter().any(|r| r.lsn < checkpoint
        && matches!(
            r.data,
            RecordBody::Logical(RecordData::Begin {
                transaction_id: 12,
                ..
            })
        )));
    assert!(records.iter().any(|r| r.lsn > checkpoint
        && matches!(
            r.data,
            RecordBody::Logical(RecordData::End {
                transaction_id: 12,
                committed: true
            })
        )));
    assert!(!records
        .iter()
        .any(|r| matches!(r.data, RecordBody::Backup(_))));
    let size = fs::metadata(info.directory.join("lr/backup.log"))
        .unwrap()
        .len();
    let busy = owner
        .backup_with_options(
            Arc::new(Upload::default()),
            BackupOption::Full,
            Some(std::time::Duration::ZERO),
            Cancellation::default(),
        )
        .await
        .unwrap_err();
    assert!(Status::BackupInProgress.matches(&busy));
    upload.decision.complete(Ok(true));
    let returned = work.await.unwrap();
    assert_eq!(returned.backup_id, info.backup_id);
    assert_eq!(
        logging.operations.backups.checkpoint(logging.tail()),
        Some(History {
            backup_id: info.backup_id,
            version: info.version,
            count: props.count,
            size_kb: size.div_ceil(1024) as u32,
        })
    );
    pause.complete(Ok(()));
    commit.await.unwrap();
    tx.dispose().unwrap();
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_backup_waits_for_staged_registry_publication_and_uses_the_preceding_index() {
    use crate::storage::backup::{LogReader, RecordBody};

    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    let owner = &f.runtime;
    owner.runtime_lower().group_idle().await;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    let consistent = owner.checkpoints().consistency.lock().await;
    let upload = Arc::new(Upload::default());
    let timeout = owner
        .backup_with_options(
            upload.clone(),
            crate::BackupOption::Full,
            Some(std::time::Duration::ZERO),
            Cancellation::default(),
        )
        .await
        .unwrap_err();
    assert!(Status::Timeout.matches(&timeout));
    let sm = disk
        .folder
        .join(disk.partition.to_string())
        .join("1/trbackup/sm");
    fs::remove_dir(&sm).unwrap();
    let work = owner.backup(upload.clone());
    until(|| sm.exists()).await;
    write_padded_point(owner, &point, 20, 530_000).await;
    let end = write_padded_point(owner, &point, 21, 530_000).await;
    until(|| {
        owner
            .checkpoints()
            .pending_checkpoint()
            .is_some_and(|cp| cp.lsn >= end && cp.perform_done.is_completed())
    })
    .await;
    let cp = owner.checkpoints().pending_checkpoint().unwrap();
    assert!(cp.perform_done.wait().await.is_ok());
    assert!(!cp.finished.is_completed());
    assert!(!upload.entered.is_completed());
    drop(consistent);
    upload.decision.complete(Ok(true));
    let info = work.await.unwrap();
    assert_eq!(StateManagerCheckpoint::read_backup(&sm).unwrap().0, cp.lsn);
    let records = LogReader::open(&info.directory, info.option)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert!(info.start_version.lsn > 0);
    assert!(matches!(records[0].data, RecordBody::Indexing(_)));
    let begin = records
        .iter()
        .position(|r| r.lsn == cp.lsn && matches!(r.data, RecordBody::BeginCheckpoint { .. }))
        .unwrap();
    assert!(!records[1..begin]
        .iter()
        .any(|r| matches!(r.data, RecordBody::Indexing(_))));
    assert!(records[begin..]
        .iter()
        .any(|r| matches!(r.data, RecordBody::CompleteCheckpoint(_))));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_backup_upload_rejection_error_and_cancellation_never_submit_a_marker() {
    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 1).await;
    let owner = &f.runtime;
    owner.runtime_lower().group_idle().await;
    let tail = owner.logging.tail();
    for (decision, expected) in [
        (Ok(false), Status::InvalidOperation),
        (Err(Status::NoWriteQuorum.error()), Status::NoWriteQuorum),
        (Ok(true), Status::Cancelled),
    ] {
        let upload = Arc::new(Upload::default());
        let cancel = Cancellation::default();
        let work = owner.backup_with_options(
            upload.clone(),
            crate::BackupOption::Full,
            None,
            cancel.clone(),
        );
        until(|| upload.entered.is_completed()).await;
        if decision.as_ref().is_ok_and(|accepted| *accepted) {
            cancel.cancel();
        }
        upload.decision.complete(decision);
        assert!(expected.matches(&work.await.unwrap_err()));
        assert_eq!(owner.logging.tail(), tail);
    }
    let upload = Arc::new(Upload::default());
    upload.decision.complete(Ok(true));
    let info = owner.backup(upload).await.unwrap();
    assert_eq!(info.version.lsn, tail);
    assert!(owner.logging.stable() > tail);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_backup_drains_a_dropped_observer_on_demotion_without_a_marker() {
    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 1).await;
    f.runtime.runtime_lower().group_idle().await;
    let upload = Arc::new(Upload::default());
    drop(f.runtime.backup(upload.clone()));
    until(|| upload.entered.is_completed()).await;
    let host = f.host.clone();
    let demote = tokio::spawn(async move { host.change_role(ReplicaRole::ActiveSecondary).await });
    until(|| f.runtime.logging.gate().is_err()).await;
    assert!(!demote.is_finished());
    upload.decision.complete(Ok(true));
    demote.await.unwrap().unwrap();
    assert!(!f
        .runtime
        .logging
        .records()
        .iter()
        .any(|a| matches!(a.node.record().kind, RecordKind::Backup(_))));
    assert!(Status::NotPrimary.matches(
        &f.runtime
            .backup(Arc::new(Upload::default()))
            .await
            .unwrap_err()
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregate_backup_uses_checkpoint_not_redo_and_restore_is_fenced_until_log_recovery() {
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    let later = StateManager::new_row(8, "fabric:/later".into(), "fixture".into(), None, 0);
    disk.replace_provider(&later);
    let replica = disk.recover(&f).await.unwrap();
    let state = &replica.state_manager;
    assert!(state.lookup(&later.name).is_ok() && state.lookup(NAME).is_err());
    let backup = disk.folder.join("sm");
    fs::create_dir(&backup).unwrap();
    state
        .backup_checkpoint(backup.clone(), Cancellation::default())
        .await
        .unwrap();
    assert_eq!(fs::read(backup.join("7/current")).unwrap(), b"checkpoint");
    assert!(!backup.join("8").exists());
    let (lsn, rows) = StateManagerCheckpoint::read_backup(&backup).unwrap();
    assert_eq!(lsn, 4);
    assert_eq!(rows, state.checkpoint_metadata());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].name, NAME);
    assert!(state
        .backup_checkpoint(backup.clone(), Cancellation::default())
        .await
        .is_err());

    let cancelled = Cancellation::default();
    cancelled.cancel();
    assert!(state
        .restore_checkpoint(backup.clone(), cancelled)
        .await
        .is_err());
    assert!(!disk.token().exists());
    let registry = backup.join("backup.chkpt");
    let bytes = fs::read(&registry).unwrap();
    fs::write(&registry, b"truncated").unwrap();
    assert!(state
        .restore_checkpoint(backup.clone(), Cancellation::default())
        .await
        .is_err());
    assert!(!disk.token().exists() && state.lookup(&later.name).is_ok());
    fs::write(&registry, bytes).unwrap();
    f.providers.subscribe(replica.as_ref());
    f.providers.state.lock().unwrap().events.clear();
    state
        .restore_checkpoint(backup.clone(), Cancellation::default())
        .await
        .unwrap();
    assert!(disk.token().is_file() && !registry.exists());
    assert_eq!(state.checkpoint_metadata(), rows);
    assert!(state.lookup(NAME).is_ok() && state.lookup(&later.name).is_err());
    assert_eq!(
        fs::read(disk.state().join("7/current")).unwrap(),
        b"checkpoint"
    );
    assert!(!disk.state().join("8").exists());
    let events = f.providers.state.lock().unwrap().events.clone();
    let steps = |name: &str| {
        events
            .iter()
            .filter(|(n, _)| n == name)
            .map(|(_, event)| event.as_str())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        steps(NAME),
        [
            "role:None",
            "remove-state",
            "close",
            "initialize",
            "rebuilt",
            "open",
            "restore",
            "recover"
        ]
    );
    assert_eq!(steps(&later.name), ["role:None", "remove-state", "close"]);
    assert!(replica.create_transaction().is_err());
    assert!(replica.copy_context().is_err());
    assert!(replica
        .role(ReplicaRole::Primary, Cancellation::default())
        .await
        .is_err());
    close_before_reopen(&replica).await;
    drop(replica);

    // No log restore or promotion occurred, so the next Open must discard
    // both histories, not replay the old suffix against restored providers.
    f.providers.state.lock().unwrap().events.clear();
    let clean = disk.recover(&f).await.unwrap();
    assert_eq!(clean.logging.tail(), 1);
    assert!(clean.state_manager.rows().is_empty());
    assert!(!disk.token().exists() && !disk.state().join("7").exists());
    assert_eq!(
        f.providers
            .state
            .lock()
            .unwrap()
            .events
            .iter()
            .map(|(_, e)| e.clone())
            .collect::<Vec<_>>(),
        ["initialize", "open", "role:None", "remove-state", "close"]
    );
    close_recovered(&clean).await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_transfer_keeps_deleted_metadata_but_only_copies_active_provider_files() {
    let f = Fixture::start().await;
    let mut child = StateManager::new_row(8, "fabric:/child".into(), "fixture".into(), None, 7);
    child.create_lsn = 2;
    let mut deleted = StateManager::new_row(9, "fabric:/deleted".into(), "fixture".into(), None, 0);
    deleted.create_lsn = 1;
    deleted.mode = ProviderMode::DelayDelete;
    deleted.delete_lsn = 3;
    let disk = Disk::interrupted_log(
        f.runtime.identity().0,
        point,
        false,
        vec![child, deleted.clone()],
    );
    let replica = disk.recover(&f).await.unwrap();
    let state = &replica.state_manager;
    let backup = disk.folder.join("sm");
    fs::create_dir(&backup).unwrap();
    let consistency = replica.checkpoints().consistency.lock().await;
    let cancel = Cancellation::default();
    let pending = state.backup_checkpoint(backup.clone(), cancel.clone());
    cancel.cancel();
    assert!(Status::Cancelled.matches(&pending.await.unwrap_err()));
    assert!(!backup.join("backup.chkpt").exists());
    drop(consistency);
    state
        .backup_checkpoint(backup.clone(), Cancellation::default())
        .await
        .unwrap();
    let (_, rows) = StateManagerCheckpoint::read_backup(&backup).unwrap();
    assert!(rows.contains(&deleted));
    assert!(backup.join("7/current").exists() && backup.join("8/current").exists());
    assert!(!backup.join("9").exists());
    assert!(!f
        .providers
        .state
        .lock()
        .unwrap()
        .events
        .contains(&(deleted.name.clone(), "backup".into())));
    f.providers.state.lock().unwrap().events.clear();
    state
        .restore_checkpoint(backup, Cancellation::default())
        .await
        .unwrap();
    let events = f.providers.state.lock().unwrap().events.clone();
    for event in ["restore", "recover"] {
        assert!(!events.contains(&(deleted.name.clone(), event.into())));
    }
    assert!(events.contains(&(deleted.name.clone(), "open".into())));
    let last_restore = events.iter().rposition(|(_, e)| e == "restore").unwrap();
    let first_recover = events.iter().position(|(_, e)| e == "recover").unwrap();
    assert!(last_restore < first_recover);
    assert_eq!(events.iter().filter(|(_, e)| e == "restore").count(), 2);
    close_recovered(&replica).await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_exit_after_state_manager_restore_discards_the_unrestored_log() {
    const CHILD: &str = "FUBE_TXN_RESTORE_PARTITION";
    if let Ok(id) = std::env::var(CHILD) {
        let partition = Uuid::parse_str(&id).unwrap();
        let disk = std::mem::ManuallyDrop::new(Disk::paths(partition));
        let f = Fixture::replica(partition, 1, ReplicaRole::Primary).await;
        let replica = disk.recover(&f).await.unwrap();
        let backup = disk.folder.join("sm");
        fs::create_dir(&backup).unwrap();
        replica
            .state_manager
            .backup_checkpoint(backup.clone(), Cancellation::default())
            .await
            .unwrap();
        replica
            .state_manager
            .restore_checkpoint(backup, Cancellation::default())
            .await
            .unwrap();
        f.close().await;
        std::process::exit(73);
    }
    let disk = Disk::interrupted(Uuid::new_v4());
    let sibling = disk.folder.join(format!("{}_2", disk.partition.simple()));
    fs::create_dir(&sibling).unwrap();
    fs::write(sibling.join("marker"), b"keep").unwrap();
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "kernel::state_manager::registry::tests::durable::process_exit_after_state_manager_restore_discards_the_unrestored_log"])
        .env(CHILD, disk.partition.to_string())
        .output().unwrap();
    assert_eq!(result.status.code(), Some(73), "{result:?}");
    assert!(disk.token().exists());
    let old_stream = disk.log().dedicated_stream(&disk.log_path()).unwrap();
    let f = Fixture::replica(disk.partition, 1, ReplicaRole::Primary).await;
    let replica = disk.recover(&f).await.unwrap();
    assert!(replica.state_manager.rows().is_empty());
    assert_eq!(replica.logging.tail(), 1);
    close_before_reopen(&replica).await;
    drop(replica);
    assert!(!disk.token().exists());
    let new_stream = disk.log().dedicated_stream(&disk.log_path()).unwrap();
    assert_ne!(old_stream, new_stream);
    let next = disk.recover(&f).await.unwrap();
    close_before_reopen(&next).await;
    drop(next);
    assert_eq!(
        disk.log().dedicated_stream(&disk.log_path()).unwrap(),
        new_stream
    );
    assert_eq!(fs::read(sibling.join("marker")).unwrap(), b"keep");
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_restore_token_cannot_discard_existing_history() {
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    let token = disk.token();
    fs::create_dir_all(token.parent().unwrap()).unwrap();
    let sibling = token.with_file_name("unrelated");
    fs::write(&sibling, b"").unwrap();
    std::os::unix::fs::symlink(&sibling, &token).unwrap();
    assert!(disk.recover(&f).await.is_err());
    fs::remove_file(token).unwrap();
    let recovered = disk.recover(&f).await.unwrap();
    assert_eq!(recovered.logging.tail(), 6);
    assert!(recovered.state_manager.lookup(NAME).is_ok());
    assert!(sibling.is_file());
    close_recovered(&recovered).await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_provider_restore_aborts_and_failed_cleanup_retains_the_restore_token() {
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    let replica = disk.recover(&f).await.unwrap();
    let backup = disk.folder.join("sm");
    fs::create_dir(&backup).unwrap();
    let state = &replica.state_manager;
    state
        .backup_checkpoint(backup.clone(), Cancellation::default())
        .await
        .unwrap();
    fs::remove_file(backup.join("7/current")).unwrap();
    f.providers.state.lock().unwrap().events.clear();
    assert!(state
        .restore_checkpoint(backup, Cancellation::default())
        .await
        .is_err());
    let events = f.providers.state.lock().unwrap().events.clone();
    assert!(events.ends_with(&[
        (NAME.into(), "restore".into()),
        (NAME.into(), "abort".into())
    ]));
    assert!(disk.token().is_file());
    close_before_reopen(&replica).await;
    drop(replica);
    f.providers.state.lock().unwrap().fail_remove_state = true;
    assert!(disk.recover(&f).await.is_err());
    assert!(disk.token().is_file());
    f.providers.state.lock().unwrap().fail_remove_state = false;
    let clean = disk.recover(&f).await.unwrap();
    assert!(!disk.token().exists());
    assert!(clean.state_manager.rows().is_empty());
    close_recovered(&clean).await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn role_none_removes_only_this_replica_and_allows_fresh_creation() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let sibling = disk.folder.join(format!("{}_2", disk.partition.simple()));
    fs::create_dir(&sibling).unwrap();
    fs::write(sibling.join("StateManager.cpt"), b"other replica").unwrap();
    fs::write(disk.folder.join("app"), b"untouched").unwrap();
    let f = disk.primary(OpenMode::Existing, 2).await;
    until(|| f.runtime.logging.stable() >= 7).await;
    f.providers.state.lock().unwrap().events.clear();
    remove(&f).await.unwrap();
    assert_eq!(
        f.providers.state.lock().unwrap().events,
        [
            (NAME.into(), "role:None".into()),
            (NAME.into(), "remove-state".into()),
        ]
    );
    assert!(f.runtime.create_transaction().is_err());
    assert!(!disk.state().exists());
    assert!(!disk.log_path().exists());
    f.close().await;
    assert_eq!(
        fs::read(sibling.join("StateManager.cpt")).unwrap(),
        b"other replica"
    );
    assert_eq!(fs::read(disk.folder.join("app")).unwrap(), b"untouched");
    let fresh = disk.primary(OpenMode::New, 3).await;
    assert!(fresh.runtime.state_manager.rows().is_empty());
    fresh.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_remove_keeps_the_marker_until_an_explicit_none_retry() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    until(|| f.runtime.logging.stable() >= 7).await;
    f.providers.state.lock().unwrap().fail_remove_state = true;
    assert!(matches!(
        remove(&f).await,
        Err(Error::InvalidInput("controlled RemoveState failure"))
    ));
    assert!(disk.state().join("StateManager.cpt").exists());
    assert!(RvdWriter::resume(&disk.log_path(), disk.partition).is_err());
    f.close().await;
    let marked = {
        let log = disk.log();
        let reader = disk.reader(&log);
        assert!(matches!(reader.recover().unwrap(), Recovery::RemovingState));
        reader.end()
    };
    // The volatile host requests Primary after Open. Refuse it before V1 can
    // query progress and issue an epoch callback against the removal-only log.
    let rejected = rejected_primary(&disk, Factory::new(), OpenMode::Existing, 3).await;
    assert!(rejected.get_last_committed_sequence_number().is_err());
    let host = Fixture::replica(disk.partition, 1, ReplicaRole::Primary).await;
    let replica = disk.recover(&host).await.unwrap();
    assert!(replica
        .role(ReplicaRole::Primary, Cancellation::default())
        .await
        .is_err());
    assert!(replica.create_transaction().is_err());
    assert_eq!(replica.get_role(), ReplicaRole::Unknown);
    assert!(host.providers.state.lock().unwrap().objects[NAME]
        .point
        .versions(6)
        .is_empty());
    close_recovered(&replica).await;
    drop(replica);
    {
        let log = disk.log();
        let reader = disk.reader(&log);
        assert_eq!(reader.end(), marked);
    }
    let replica = disk.recover(&host).await.unwrap();
    replica
        .role(ReplicaRole::None, Cancellation::default())
        .await
        .unwrap();
    assert!(!disk.state().exists() && !disk.log_path().exists());
    close_recovered(&replica).await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_restart_does_not_follow_a_replaced_replica_directory() {
    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 1).await;
    let saved = disk.folder.join("saved");
    fs::rename(disk.state(), &saved).unwrap();
    std::os::unix::fs::symlink(&saved, disk.state()).unwrap();
    assert!(remove(&f).await.is_err());
    assert!(saved.join("StateManager.cpt").is_file());
    f.close().await;
    let host = Fixture::replica(disk.partition, 1, ReplicaRole::Primary).await;
    assert!(disk.recover(&host).await.is_err());
    assert!(disk.registered(1).master().id != Uuid::nil());
    assert!(saved.join("StateManager.cpt").is_file());
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_exit_during_replica_removal() {
    const CHILD: &str = "FUBE_TXN_REMOVE_CHILD";
    if let Ok(window) = std::env::var(CHILD) {
        let id = Uuid::parse_str(&std::env::var("FUBE_REMOVE_PARTITION").unwrap()).unwrap();
        let disk = std::mem::ManuallyDrop::new(Disk::paths(id));
        let mut log = disk.log();
        let stream = log.dedicated_stream(&disk.log_path()).unwrap();
        let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
        writer
            .append(RecordData::Information(InformationEvent::RemovingState))
            .unwrap();
        writer.flush().unwrap();
        let (files, _) =
            StateManagerCheckpoint::open_for_removal(&disk.state(), disk.partition, 1).unwrap();
        if window != "marker" {
            fs::remove_file(disk.state().join("7/current")).unwrap();
            fs::File::open(disk.state().join("7"))
                .unwrap()
                .sync_all()
                .unwrap();
        }
        if matches!(window.as_str(), "registry" | "folder") {
            files.clean_for_removal(&disk.state()).unwrap();
        }
        if window == "folder" {
            fs::remove_dir(disk.state().join("7")).unwrap();
            fs::remove_dir(disk.state()).unwrap();
            fs::File::open(&disk.folder).unwrap().sync_all().unwrap();
        }
        std::process::exit(73);
    }
    for window in ["marker", "provider", "registry", "folder"] {
        let disk = Disk::interrupted(Uuid::new_v4());
        let f = disk.primary(OpenMode::Existing, 2).await;
        until(|| f.runtime.logging.stable() >= 7).await;
        f.close().await;
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "kernel::state_manager::registry::tests::durable::process_exit_during_replica_removal",
            ])
            .env(CHILD, window)
            .env("FUBE_REMOVE_PARTITION", disk.partition.to_string())
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73), "{window}");
        let host = Fixture::replica(disk.partition, 1, ReplicaRole::Primary).await;
        let replica = disk.recover(&host).await.unwrap();
        assert!(disk.log_path().is_file());
        assert_eq!(disk.state().exists(), window != "folder");
        assert!(replica.create_transaction().is_err());
        replica
            .role(ReplicaRole::None, Cancellation::default())
            .await
            .unwrap();
        let events: Vec<_> = host
            .providers
            .state
            .lock()
            .unwrap()
            .events
            .iter()
            .map(|(_, event)| event.clone())
            .collect();
        if matches!(window, "marker" | "provider") {
            assert_eq!(
                events,
                ["initialize", "open", "recover", "role:None", "remove-state"]
            );
        } else {
            assert!(events.is_empty());
        }
        assert!(
            !disk.state().exists() && !disk.log_path().exists(),
            "{window}"
        );
        close_recovered(&replica).await;
        host.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dedicated_allocation_uses_creation_settings_without_resizing_on_restart() {
    use std::os::unix::fs::MetadataExt;

    let disk = Disk::empty(Uuid::new_v4());
    let mut settings = TransactionalReplicatorSettings {
        storage: RuntimeStorage::Ktl(OpenMode::New),
        work_folder: disk.folder.clone(),
        ..Default::default()
    };
    settings.log.optimize_log_for_lower_disk_usage = false;
    settings.log.max_stream_size_mb = 8;
    settings.log.max_accumulated_backup_log_mb = 6;
    settings.log.max_record_size_kb = 132;
    settings.log.max_write_queue_depth_kb = 64;
    settings.log.max_metadata_size_kb = 8;
    Fixture::with_settings(disk.partition, 1, ReplicaRole::Primary, epoch(1), settings)
        .await
        .close()
        .await;
    let expected = (10_u64 << 20).next_multiple_of(132 << 10) + 8192;
    let id = {
        let writer = disk.registered(1);
        let master = writer.master();
        assert_eq!(master.file_size, expected);
        assert_eq!(master.creation_flags, 0);
        assert_eq!(master.geometry.max_record_size, 132 << 10);
        assert_eq!(master.geometry.max_queued_write_depth, 132 << 10);
        master.id
    };
    let path = disk.folder.join(format!("{id}.SFLog"));
    assert!(path.metadata().unwrap().blocks() * 512 >= expected);
    disk.primary(OpenMode::Existing, 2).await.close().await;
    let writer = disk.registered(1);
    assert_eq!(writer.master().id, id);
    assert_eq!(writer.master().file_size, expected);
    assert_eq!(writer.master().creation_flags, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_staging_is_required_for_existing_paired_history() {
    let disk = Disk::empty(Uuid::new_v4());
    let path = disk.folder.join(format!("{}_1.stlog", disk.partition));
    disk.primary(OpenMode::New, 1).await.close().await;
    let id = {
        use std::os::unix::fs::MetadataExt;
        let writer = disk.registered(1);
        let master = writer.master();
        assert_eq!(master.file_size, (250_u64 << 30) + 8192);
        assert_eq!(master.creation_flags, 1);
        let metadata = disk
            .folder
            .join(format!("{}.SFLog", master.id))
            .metadata()
            .unwrap();
        assert!(metadata.blocks() * 512 < 1 << 20);
        master.id
    };
    assert!(disk.folder.join(format!("{id}.SFLog")).is_file());
    assert!(!disk.log_path().exists());
    {
        let log = fube_log::RvdContainer::open(&path, disk.partition).unwrap();
        let directory = log.recover_physical_log().unwrap().unwrap().directory;
        let staged = log.recover_stream_index(&directory, id).unwrap();
        assert!(staged.asns.is_empty());
        assert!(staged.truncation_point > 0);
    }
    let saved = disk.folder.join("saved.stlog");
    fs::rename(&path, &saved).unwrap();
    rejected_primary(&disk, Factory::new(), OpenMode::Existing, 2).await;
    assert!(!path.exists());
    fs::rename(saved, &path).unwrap();
    let reopened = disk.primary(OpenMode::Existing, 2).await;
    remove(&reopened).await.unwrap();
    reopened.close().await;
    assert!(!path.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_catalog_promotion_restores_backup_without_adopting_the_copy() {
    let disk = Disk::empty(Uuid::new_v4());
    disk.primary(OpenMode::New, 1).await.close().await;
    let staging = disk.folder.join(format!("{}_1.stlog", disk.partition));
    let current = format!("Log_{}_1", disk.partition);
    let backup = format!("{current}_Backup");
    let copy = format!("{current}_Copy");
    let mut catalog = fube_log::OverlayLog::resume(&staging, disk.partition).unwrap();
    let original = catalog.resolve_alias(&current).unwrap().unwrap();
    let source = Uuid::new_v4();
    let path = disk.folder.join(format!("{source}.SFLog"));
    let mut staged = catalog
        .create_container(source, Some(&copy), &path, 256 << 20, 1 << 20, 4096)
        .unwrap();
    let mut stream = staged.resume_logical_stream(source).unwrap();
    stream.append(b"not a published V2 log").unwrap();
    stream.flush_with_marker().unwrap();
    drop(staged);
    catalog.assign_alias(&backup, original).unwrap();
    drop(catalog);
    let replica = disk.primary(OpenMode::Existing, 2).await;
    replica.close().await;
    let catalog = fube_log::OverlayLog::resume(&staging, disk.partition).unwrap();
    assert_eq!(catalog.resolve_alias(&current).unwrap(), Some(original));
    assert_eq!(catalog.resolve_alias(&backup).unwrap(), None);
    assert_eq!(catalog.resolve_alias(&copy).unwrap(), Some(source));
    drop(catalog);
    let replica = disk.primary(OpenMode::Existing, 3).await;
    remove(&replica).await.unwrap();
    replica.close().await;
    assert!(!staging.exists() && !path.exists());
    assert!(!fube_log::OverlayLog::catalog_exists(&staging).unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn custom_log_routes_per_replica_and_removes_only_the_selected_stream() {
    let a = Disk::empty(Uuid::new_v4());
    let b = Disk::empty(Uuid::new_v4());
    let shared_id = Uuid::new_v4();
    let path = a.folder.join("custom.stlog");
    let settings = |disk: &Disk, mode, dedicated_only| {
        let mut settings = TransactionalReplicatorSettings {
            storage: RuntimeStorage::Ktl(mode),
            work_folder: disk.folder.clone(),
            ..Default::default()
        };
        settings.log.shared_log_id = Some(shared_id);
        settings.log.shared_log_path = Some(path.clone());
        settings.log.optimize_for_local_ssd = dedicated_only;
        settings
    };
    let open = |disk: &Disk, mode, generation, dedicated_only| {
        Fixture::with_settings(
            disk.partition,
            1,
            ReplicaRole::Primary,
            epoch(generation),
            settings(disk, mode, dedicated_only),
        )
    };
    let first = open(&a, OpenMode::New, 1, false).await;
    let second = open(&b, OpenMode::New, 1, true).await;
    first.close().await;
    second.close().await;
    let (id_a, id_b) = {
        let catalog = fube_log::OverlayLog::resume(&path, shared_id).unwrap();
        let resolve = |disk: &Disk| {
            catalog
                .resolve_alias(&format!("Log_{}_1", disk.partition))
                .unwrap()
                .unwrap()
        };
        (resolve(&a), resolve(&b))
    };
    {
        let log = fube_log::RvdContainer::open(&path, shared_id).unwrap();
        let directory = log.recover_physical_log().unwrap().unwrap().directory;
        assert!(
            log.recover_stream_index(&directory, id_a)
                .unwrap()
                .truncation_point
                > 0
        );
        assert!(log
            .recover_stream_index(&directory, id_b)
            .unwrap()
            .lsns
            .is_empty());
    }
    let first = open(&a, OpenMode::Existing, 2, true).await;
    let second = open(&b, OpenMode::Existing, 2, false).await;
    remove(&first).await.unwrap();
    first.close().await;
    second.close().await;
    let log = fube_log::RvdContainer::open(&path, shared_id).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    assert!(!directory.streams.contains_key(&id_a));
    assert!(
        log.recover_stream_index(&directory, id_b)
            .unwrap()
            .truncation_point
            > 0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_opens_new_log_and_restarts_with_retained_closed_handles() {
    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 1).await;
    let owner = f.runtime.clone();
    assert!(owner.get_has_persisted_state());
    assert!(owner.logging.memory().is_none());
    let tx = owner.create_transaction().unwrap();
    owner
        .add(
            tx.clone(),
            NAME.into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let lsn = tx.get_commit_sequence_number();
    tx.dispose().unwrap();
    assert!(owner.get(NAME).is_ok());
    let factory = f.providers.clone();
    f.close().await;
    assert!(owner.create_transaction().is_err());
    assert!(owner.get(NAME).is_err());
    assert_eq!(
        factory.state.lock().unwrap().events.last().unwrap().1,
        "close"
    );
    let tail = {
        let log = disk.log();
        let reader = disk.reader(&log);
        let last = reader.read_previous(reader.end()).unwrap().unwrap();
        assert_eq!(last.data, RecordData::Information(InformationEvent::Closed));
        assert!(last.lsn >= lsn);
        assert_eq!(
            reader
                .records()
                .filter(|r| matches!(
                    r.as_ref().unwrap().data,
                    RecordData::Information(InformationEvent::Recovered)
                ))
                .count(),
            1
        );
        last.lsn
    };
    let f = disk.primary(OpenMode::Existing, 2).await;
    let owner = &f.runtime;
    assert_eq!(owner.get_current_epoch().unwrap(), epoch(2));
    assert_eq!(owner.get(NAME).unwrap().get_name(), NAME);
    assert_eq!(f.providers.state.lock().unwrap().arguments.len(), 1);
    let tx = owner.create_transaction().unwrap();
    owner
        .remove(tx.clone(), NAME.into(), None, Cancellation::default())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(tx.get_commit_sequence_number() > tail);
    tx.dispose().unwrap();
    f.close().await;
    let f = disk.primary(OpenMode::Existing, 3).await;
    assert_eq!(f.runtime.get_current_epoch().unwrap(), epoch(3));
    assert!(Status::NameDoesNotExist.matches(&f.runtime.get(NAME).err().unwrap()));
    f.close().await;
    let log = disk.log();
    let reader = disk.reader(&log);
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    let vector = &plan.info().vector;
    assert_eq!(vector.len(), 4);
    assert_eq!((vector[2].epoch, vector[2].lsn), (epoch(2), tail));
    assert_eq!(vector[3].epoch, epoch(3));
    assert!(vector[3].lsn > tail);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ktl_open_requires_explicit_intent_and_the_correct_replica_log() {
    let disk = Disk::empty(Uuid::new_v4());
    rejected_primary(&disk, Factory::new(), OpenMode::Existing, 1).await;
    assert!(!disk.state().exists() && !disk.log_path().exists());
    let sibling = Fixture::with_storage(
        disk.partition,
        2,
        ReplicaRole::Primary,
        epoch(1),
        RuntimeStorage::Ktl(OpenMode::New),
        disk.folder.clone(),
    )
    .await;
    sibling.close().await;
    let before = disk.registered(2).master().id;
    let path = disk.folder.join(format!("{before}.SFLog"));
    fs::rename(&path, disk.log_path()).unwrap();
    for mode in [OpenMode::New, OpenMode::Existing] {
        rejected_primary(&disk, Factory::new(), mode, 2).await;
        assert!(!disk.state().exists());
        assert_eq!(
            RvdWriter::resume(&disk.log_path(), before)
                .unwrap()
                .dedicated_stream(&disk.log_path())
                .unwrap(),
            before
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_alias_recovery_never_overrides_current_or_adopts_a_sibling() {
    let disk = Disk::empty(Uuid::new_v4());
    let mut log = RvdWriter::create_sparse(
        &disk.log_path(),
        disk.partition,
        "V2",
        256 << 20,
        Geometry::default(),
    )
    .unwrap();
    PhysicalLogWriter::create(&mut log, Uuid::new_v4()).unwrap();
    drop(log);
    disk.primary(OpenMode::Existing, 1).await.close().await;
    let backup = disk.alias("Backup");
    fs::rename(disk.log_path(), &backup).unwrap();
    fs::write(disk.log_path(), b"damaged current").unwrap();
    rejected_primary(&disk, Factory::new(), OpenMode::Existing, 2).await;
    assert_eq!(fs::read(disk.log_path()).unwrap(), b"damaged current");
    assert!(backup.is_file());
    fs::remove_file(disk.log_path()).unwrap();
    let saved = disk.folder.join("saved");
    fs::rename(&backup, &saved).unwrap();
    let sibling = disk
        .folder
        .join(format!("Log_{}_2_Copy.SFLog", disk.partition));
    let mut log = RvdWriter::create_sparse(
        &sibling,
        disk.partition,
        "V2",
        256 << 20,
        Geometry::default(),
    )
    .unwrap();
    PhysicalLogWriter::create(&mut log, Uuid::new_v4()).unwrap();
    drop(log);
    fs::rename(&sibling, &backup).unwrap();
    rejected_primary(&disk, Factory::new(), OpenMode::Existing, 2).await;
    assert!(!disk.log_path().exists() && backup.is_file());
    fs::rename(&backup, disk.alias("Copy")).unwrap();
    rejected_primary(&disk, Factory::new(), OpenMode::Existing, 2).await;
    assert!(!disk.log_path().exists());
    fs::rename(saved, disk.log_path()).unwrap();
    let replica = disk.primary(OpenMode::Existing, 2).await;
    assert!(remove(&replica).await.is_err());
    assert!(disk.alias("Copy").is_file() && disk.log_path().is_file());
    replica.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_exit_during_copy_log_replacement() {
    use crate::storage::AsyncPhysicalLogWriter;
    const CHILD: &str = "FUBE_TXN_COPY_EXIT";
    if let Ok(window) = std::env::var(CHILD) {
        let id = Uuid::parse_str(&std::env::var("FUBE_COPY_PARTITION").unwrap()).unwrap();
        let disk = std::mem::ManuallyDrop::new(Disk::paths(id));
        let current = disk.log();
        let reader = disk.reader(&current);
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        let mut registry = StateManagerCheckpoint::recover(&disk.state(), id, 1, &plan).unwrap();
        assert_eq!(registry.checkpoint_lsn(), 4);
        let copy = RvdWriter::create_sparse(
            &disk.alias("Copy"),
            id,
            "V2",
            256 << 20,
            Geometry::default(),
        )
        .unwrap();
        let mut writer = AsyncPhysicalLogWriter::create_copy(
            copy,
            epoch(3),
            1,
            crate::storage::DEFAULT_READ_AHEAD,
        )
        .await
        .unwrap();
        if window == "index" {
            std::process::exit(73);
        }
        let (begin, receipt) = writer
            .submit(RecordData::BeginCheckpoint {
                vector: vec![ProgressEntry {
                    epoch: epoch(3),
                    lsn: 1,
                    primary: 3,
                    ticks: 80,
                }],
                earliest_pending: None,
                epoch: epoch(3),
                history: crate::storage::backup::History::EMPTY,
                periodic_times: (0, 0),
            })
            .unwrap();
        assert_eq!(receipt.await.unwrap(), begin.next_position);
        registry.perform_copy_checkpoint(&begin, &[]).unwrap();
        let (end, receipt) = writer
            .submit(RecordData::EndCheckpoint {
                head: writer.head(),
                begin: begin.position,
                stable: 1,
            })
            .unwrap();
        assert_eq!(receipt.await.unwrap(), end.next_position);
        let _copy = writer.close().await.unwrap();
        let folder = fs::File::open(&disk.folder).unwrap();
        if window != "end" {
            fs::rename(disk.log_path(), disk.alias("Backup")).unwrap();
            folder.sync_all().unwrap();
        }
        if matches!(window.as_str(), "promoted" | "registry") {
            fs::rename(disk.alias("Copy"), disk.log_path()).unwrap();
            folder.sync_all().unwrap();
        }
        if window == "registry" {
            registry.complete_marked(&end).unwrap();
        }
        std::process::exit(73);
    }
    for window in ["index", "end", "backup", "promoted", "registry"] {
        let disk = Disk::interrupted(Uuid::new_v4());
        let old = disk.primary(OpenMode::Existing, 2).await;
        until(|| old.runtime.logging.stable() >= 7).await;
        old.close().await;
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "kernel::state_manager::registry::tests::durable::process_exit_during_copy_log_replacement",
            ])
            .env(CHILD, window)
            .env("FUBE_COPY_PARTITION", disk.partition.to_string())
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73), "{window}");
        let promoted = matches!(window, "promoted" | "registry");
        assert_eq!(disk.log_path().exists(), window != "backup");
        let fresh = disk.primary(OpenMode::Existing, 4).await;
        assert_eq!(fresh.runtime.get(NAME).is_ok(), !promoted, "{window}");
        assert_eq!(disk.alias("Backup").exists(), promoted);
        assert!(!disk.state().join("StateManager.tmp").exists());
        fresh.close().await;
        {
            let log = disk.log();
            let reader = disk.reader(&log);
            let Recovery::Replay(plan) = reader.recover().unwrap() else {
                panic!()
            };
            assert_eq!(plan.info().checkpoint_lsn, if promoted { 1 } else { 4 });
            assert!(plan.info().complete_checkpoint.is_some());
            assert_eq!(
                reader
                    .records()
                    .filter(|r| matches!(
                        r.as_ref().unwrap().data,
                        RecordData::CompleteCheckpoint(_)
                    ))
                    .count(),
                if promoted { 1 } else { 2 },
            );
        }
        let cleanup = disk.primary(OpenMode::Existing, 5).await;
        remove(&cleanup).await.unwrap();
        cleanup.close().await;
        assert!(
            !disk.log_path().exists()
                && !disk.alias("Backup").exists()
                && !disk.alias("Copy").exists()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_copy_retries_an_abandoned_index_and_replaces_a_prior_copy_without_log_records() {
    use crate::kernel::copy_codec::CopyMetadata;
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    let original = disk.log().dedicated_stream(&disk.log_path()).unwrap();
    let mut previous = original;
    for publish in [false, true, true] {
        let replica = disk.recover(&f).await.unwrap();
        let manager = &replica.logging;
        manager.set_role(ReplicaRole::IdleSecondary);
        let metadata = CopyMetadata {
            vector: replica.copy_context().unwrap().vector,
            starting_epoch: EPOCH,
            starting: 4,
            checkpoint: 4,
            upto: 4,
            highest_provider: 4,
        };
        manager
            .reset_copy_log(&metadata, replica.log_files())
            .await
            .unwrap();
        if publish {
            replica.checkpoints().start_copy_checkpoint().await.unwrap();
            replica.checkpoints().finish_copy(4).await.unwrap();
        }
        let closed = manager.information(InformationEvent::Closed).unwrap();
        closed.result.wait().await.as_ref().clone().unwrap();
        close_recovered(&replica).await;
        let log = disk.log();
        let id = log.dedicated_stream(&disk.log_path()).unwrap();
        if publish {
            let backup = disk.alias("Backup");
            let old = RvdWriter::resume(&backup, disk.partition).unwrap();
            assert_eq!(old.dedicated_stream(&backup).unwrap(), previous);
            assert_ne!(id, previous);
            previous = id;
            let reader = disk.reader(&log);
            let Recovery::Replay(plan) = reader.recover().unwrap() else {
                panic!()
            };
            assert_eq!((plan.info().head.lsn, plan.info().tail_lsn), (4, 4));
            assert!(plan.info().complete_checkpoint.is_some());
        } else {
            assert_eq!(id, original);
            assert!(disk.alias("Copy").exists());
            assert!(!disk.alias("Backup").exists());
        }
    }
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_full_copy_restores_the_deleted_object_not_the_newer_uri_binding() {
    use crate::kernel::{copy_codec::CopyMetadata, named, state_manager::REGISTRY_ID};
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    disk.replace_provider(&StateManager::new_row(
        8,
        NAME.into(),
        "fixture".into(),
        None,
        0,
    ));
    let replica = disk.recover(&f).await.unwrap();
    let manager = &replica.logging;
    manager.set_role(ReplicaRole::IdleSecondary);
    let registry = &replica.state_manager;
    let directory = &manager.state_manager;
    let original = directory.metadata.entry(7).unwrap().provider;
    assert!(!Arc::ptr_eq(&registry.lookup(NAME).unwrap(), &original));
    let mut row = StateManager::new_row(7, NAME.into(), "fixture".into(), None, 0);
    row.create_lsn = 2;
    let before = f.providers.state.lock().unwrap().events.len();
    directory.begin_setting_current_state().await.unwrap();
    for (n, packet) in registry_codec::encode_copy(vec![row.clone()])
        .unwrap()
        .iter()
        .enumerate()
    {
        directory
            .set_current_state(n as i64, named::encode_copy(REGISTRY_ID, packet).unwrap())
            .await
            .unwrap();
    }
    directory.end_setting_current_state().await.unwrap();
    assert_eq!(f.providers.state.lock().unwrap().events.len(), before);
    assert!(Arc::ptr_eq(&registry.lookup(NAME).unwrap(), &original));
    let lock = registry
        .metadata
        .acquire(NAME, 7, 44, LockKind::Read, None)
        .await
        .unwrap();
    assert_eq!(lock.id(), 7);
    registry.metadata.release(&lock, true).unwrap();

    let metadata = CopyMetadata {
        vector: replica.copy_context().unwrap().vector,
        starting_epoch: EPOCH,
        starting: 4,
        checkpoint: 4,
        upto: 4,
        highest_provider: 4,
    };
    manager
        .reset_copy_log(&metadata, replica.log_files())
        .await
        .unwrap();
    replica.checkpoints().start_copy_checkpoint().await.unwrap();
    replica.checkpoints().finish_copy(4).await.unwrap();
    // The old object was created at LSN 9, above the replacement history.
    // It cannot be retired in the live checkpoint, but is not in its registry.
    let stale = disk.state().join("8");
    assert!(stale.is_dir());
    close_recovered(&replica).await;
    drop(replica);
    let unrelated = disk.state().join("008");
    fs::create_dir(&unrelated).unwrap();
    let recovered = disk.recover(&f).await.unwrap();
    assert_eq!(recovered.state_manager.rows(), [row]);
    assert!(!stale.exists());
    assert!(unrelated.is_dir());
    close_recovered(&recovered).await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_copy_switches_at_first_checkpoint_and_replays_a_spanning_commit() {
    use crate::kernel::copy_codec::CopyMetadata;
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    let replica = disk.recover(&f).await.unwrap();
    let manager = &replica.logging;
    manager.set_role(ReplicaRole::IdleSecondary);
    let mut vector = replica.copy_context().unwrap().vector;
    vector.push(ProgressEntry {
        epoch: epoch(2),
        lsn: 8,
        primary: 2,
        ticks: 60,
    });
    let metadata = CopyMetadata {
        vector: vector.clone(),
        starting_epoch: EPOCH,
        starting: 7,
        checkpoint: 9,
        upto: 11,
        highest_provider: 11,
    };
    manager
        .reset_copy_log(&metadata, replica.log_files())
        .await
        .unwrap();
    assert!(replica.copy_context().is_err());
    assert!(disk.alias("Copy").is_file());
    assert!(!disk.alias("Backup").exists());
    assert!(RvdWriter::resume(&disk.log_path(), disk.partition).is_err());
    let op = point(8);
    for record in [
        Record {
            lsn: 8,
            kind: RecordKind::Begin {
                transaction_id: 22,
                single: false,
                metadata: op.metadata,
                redo: op.redo,
                undo: op.undo,
            },
        },
        Record {
            lsn: 8,
            kind: RecordKind::UpdateEpoch {
                epoch: epoch(2),
                primary_replica_id: 2,
                timestamp_ticks: 60,
            },
        },
        Record {
            lsn: 9,
            kind: RecordKind::Barrier { last_stable_lsn: 8 },
        },
        Record {
            lsn: 10,
            kind: RecordKind::End {
                transaction_id: 22,
                committed: true,
            },
        },
        Record {
            lsn: 11,
            kind: RecordKind::Barrier {
                last_stable_lsn: 10,
            },
        },
    ] {
        let activity = if matches!(record.kind, RecordKind::UpdateEpoch { .. }) {
            manager.replay_copied_epoch(record).unwrap().unwrap()
        } else {
            manager.replay_decoded(record).unwrap()
        };
        manager.flush(Ok(()));
        activity.flush.wait().await.as_ref().clone().unwrap();
        if manager.tail() == metadata.checkpoint {
            replica.checkpoints().start_copy_checkpoint().await.unwrap();
        }
    }
    replica
        .checkpoints()
        .finish_copy(metadata.upto)
        .await
        .unwrap();
    assert!(!disk.alias("Copy").exists());
    assert!(disk.alias("Backup").is_file());
    assert_eq!(replica.copy_context().unwrap().vector, vector);
    manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap();
    close_recovered(&replica).await;
    {
        let log = disk.log();
        let reader = disk.reader(&log);
        reader.validate().unwrap();
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        let info = plan.info();
        assert_eq!(
            (
                info.head.position,
                info.head.lsn,
                info.head.psn,
                info.head.epoch
            ),
            (0, 7, 1, EPOCH)
        );
        assert_eq!((info.checkpoint_lsn, info.tail_lsn), (9, 11));
        assert_eq!(info.vector, vector);
        assert!(info.complete_checkpoint.is_some());
        let mut redo = Vec::new();
        plan.replay(|op| {
            redo.push((op.lsn, op.commit_lsn));
            Ok(())
        })
        .unwrap();
        assert_eq!(redo, [(8, 10)]);
    }
    let reopened = disk.primary(OpenMode::Existing, 3).await;
    assert_eq!(
        reopened.providers.state.lock().unwrap().objects[NAME]
            .point
            .versions(8)[0]
            .commit,
        10
    );
    remove(&reopened).await.unwrap();
    assert!(!disk.log_path().exists() && !disk.alias("Backup").exists());
    reopened.close().await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_rejects_retained_primary_with_progress_after_the_last_epoch() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let rejected = rejected_primary(&disk, Factory::new(), OpenMode::Existing, 1).await;
    assert_ne!(rejected.get_role(), ReplicaRole::Primary);
    let f = disk.primary(OpenMode::Existing, 2).await;
    assert_eq!(f.runtime.get_current_epoch().unwrap(), epoch(2));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_ahead_respects_the_marked_range_and_finishes_oversized_records() {
    for kb in [0, 1, u32::MAX] {
        let disk = Disk::interrupted(Uuid::new_v4());
        let mut settings = TransactionalReplicatorSettings {
            storage: RuntimeStorage::Ktl(OpenMode::Existing),
            work_folder: disk.folder.clone(),
            ..Default::default()
        };
        settings.log.read_ahead_cache_size_kb = kb;
        let f = Fixture::with_settings(disk.partition, 1, ReplicaRole::Primary, epoch(2), settings)
            .await;
        let owner = &f.runtime;
        until(|| owner.logging.stable() >= 7).await;
        let point = f.providers.state.lock().unwrap().objects[NAME]
            .point
            .clone();
        let commit = write_padded_point(owner, &point, 42, 4096).await;
        owner.runtime_lower().group_idle().await;
        let pin = owner.logging.log.inner.pin_full_backup().unwrap();
        assert!(write_padded_point(owner, &point, 43, 4096).await > commit);

        let mut position = pin.start;
        let mut windows = 0;
        let mut saw_large = false;
        while position < pin.end {
            let window = pin.read(position).await.unwrap();
            let start = position;
            let mut count = 0;
            while let Some(record) = window.record(position).unwrap() {
                count += 1;
                position = record.next_position;
                if matches!(record.data, RecordData::Begin { .. }) && record.lsn == commit {
                    saw_large = true;
                    assert!(position - record.position > 4096);
                }
                assert!(position <= pin.end);
            }
            assert!(count > 0);
            if kb > 0 && start == pin.start {
                assert!(count > 1);
            }
            if kb == 0 || position - start > u64::from(kb) * 1024 {
                assert_eq!(count, 1);
            }
            windows += 1;
        }
        assert!(saw_large);
        assert_eq!(windows == 1, kb == u32::MAX);
        drop(pin);
        f.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_full_copy_after_restart_includes_checkpoint_providers_and_spanning_log() {
    use crate::kernel::{
        copy_codec::{CopyContext, CopyHeader, CopyMessage, CopyMetadata, Stage},
        copy_stream::CopyStream,
        named, registry_codec,
        state_manager::REGISTRY_ID,
    };
    let disk = Disk::interrupted(Uuid::new_v4());
    let mut settings = TransactionalReplicatorSettings {
        storage: RuntimeStorage::Ktl(OpenMode::Existing),
        work_folder: disk.folder.clone(),
        ..Default::default()
    };
    settings.log.copy_batch_size_kb = 0;
    settings.log.read_ahead_cache_size_kb = 1;
    let f =
        Fixture::with_settings(disk.partition, 1, ReplicaRole::Primary, epoch(2), settings).await;
    let owner = &f.runtime;
    until(|| owner.logging.stable() >= 7).await;
    owner.runtime_lower().group_idle().await;
    let context = CopyContext::decode(&owner.copy_context().unwrap().encode().unwrap()).unwrap();
    assert_eq!(
        (context.replica, context.head, context.tail),
        (1, 0, owner.logging.tail())
    );
    assert_eq!(context.vector.last().unwrap().epoch, epoch(2));
    let same = CopyStream::new(
        owner,
        context.tail,
        Some(context.clone().into_stream().unwrap()),
    );
    let header = same
        .get_next(Cancellation::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(CopyHeader::decode(&header).unwrap().stage, Stage::None);
    assert!(same
        .get_next(Cancellation::default())
        .await
        .unwrap()
        .is_none());

    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    let payload = PointProvider::payload(99, 42);
    point.set_copy_stream(Some(vec![payload.clone()]));
    let mut target = context;
    target.replica = 2;
    target.vector.truncate(1);
    target.tail = 2;
    let copy = CopyStream::new(owner, 6, Some(target.into_stream().unwrap()));
    let header = copy
        .get_next(Cancellation::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(CopyHeader::decode(&header).unwrap().stage, Stage::State);
    let mut ids = Vec::new();
    let mut progress = None;
    let mut records = Vec::new();
    while let Some(frame) = copy.get_next(Cancellation::default()).await.unwrap() {
        match CopyMessage::decode(&frame).unwrap() {
            CopyMessage::State(data) => {
                assert!(progress.is_none());
                let (id, data) = named::decode_copy(&data).unwrap();
                ids.push(id);
                if id == REGISTRY_ID {
                    if let registry_codec::RegistryPacket::Metadata(rows) =
                        registry_codec::decode_copy(&data).unwrap()
                    {
                        assert_eq!(rows[0].name, NAME);
                    }
                } else {
                    assert_eq!(data, payload);
                }
            }
            CopyMessage::Progress(data) => {
                assert!(progress.is_none());
                progress = Some(CopyMetadata::decode_payload(&data).unwrap());
            }
            CopyMessage::Log(data) => {
                assert!(progress.is_some());
                // Zero disables batching, including epochs that share an LSN.
                records.push(Record::decode(&data).unwrap());
            }
            _ => panic!("unexpected durable copy stage"),
        }
    }
    assert_eq!(ids, [REGISTRY_ID, REGISTRY_ID, 7]);
    let progress = progress.unwrap();
    assert_eq!(
        (progress.starting, progress.checkpoint, progress.upto),
        (2, 4, 6)
    );
    assert_eq!(progress.vector.last().unwrap().epoch, EPOCH);
    assert_eq!(
        records.iter().map(|r| r.lsn).collect::<Vec<_>>(),
        [3, 3, 4, 5, 6, 6]
    );
    assert!(matches!(
        records[0].kind,
        RecordKind::Begin {
            transaction_id: 12,
            single: false,
            ..
        }
    ));
    assert!(matches!(
        records[3].kind,
        RecordKind::Operation {
            transaction_id: 12,
            ..
        }
    ));
    assert!(
        matches!(records[5].kind, RecordKind::UpdateEpoch { epoch: current, .. } if current == epoch(2))
    );
    copy.dispose().unwrap();
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backup_history_survives_checkpoint_and_newer_marker_replay_on_hosted_restart() {
    use crate::storage::backup::History;
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    let logging = &f.runtime.logging;
    until(|| logging.stable() >= 7).await;
    let submit = || {
        let history = History {
            backup_id: Uuid::new_v4(),
            version: crate::BackupVersion {
                epoch: logging.epoch(),
                lsn: logging.stable(),
            },
            count: 100,
            size_kb: 8193,
        };
        let work = logging.observe_async(
            Record {
                lsn: -1,
                kind: RecordKind::Backup(history),
            },
            None,
            None,
        );
        (history, work)
    };
    let (first, work) = submit();
    let marker = work.await.unwrap();
    assert!(logging.stable() > marker);
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    write_padded_point(&f.runtime, &point, 20, 530_000).await;
    let end = write_padded_point(&f.runtime, &point, 21, 530_000).await;
    wait_for_checkpoint(&f.runtime, end).await;
    let (second, work) = submit();
    let next = work.await.unwrap();
    f.close().await;
    {
        let log = disk.log();
        let reader = disk.reader(&log);
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        let begin = reader
            .read_at(plan.info().begin_checkpoint)
            .unwrap()
            .unwrap();
        assert!(
            matches!(begin.data, RecordData::BeginCheckpoint { history, .. } if history == first)
        );
        assert!(begin.lsn < next);
        assert_eq!(plan.info().last_backup, second);
    }
    let reopened = disk.primary(OpenMode::Existing, 3).await;
    let logging = &reopened.runtime.logging;
    assert_eq!(
        logging.operations.backups.checkpoint(logging.tail()),
        Some(second)
    );
    reopened.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_atomic_operations_recover_as_standalone_commits_and_advertise_redo_only() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    until(|| f.runtime.logging.stable() >= 7).await;
    let redo = f.runtime.create_atomic_redo_operation().unwrap();
    redo.add_operation(None, Some(PointProvider::payload(41, 410)), 7, None)
        .await
        .unwrap();
    let redo_lsn = redo.get_commit_sequence_number();
    redo.dispose().unwrap();
    let atomic = f.runtime.create_atomic_operation().unwrap();
    atomic
        .add_operation(
            None,
            Some(PointProvider::payload(42, -1)),
            Some(PointProvider::payload(42, 420)),
            7,
            None,
        )
        .await
        .unwrap();
    let atomic_lsn = atomic.get_commit_sequence_number();
    assert!(atomic_lsn > redo_lsn);
    atomic.dispose().unwrap();
    assert_eq!(f.runtime.copy_context().unwrap().atomic_redo, redo_lsn);
    f.close().await;

    {
        let log = disk.log();
        let stream = log.dedicated_stream(&disk.log_path()).unwrap();
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        assert_eq!(plan.info().last_atomic_redo_lsn, redo_lsn);
        let mut recovered = Vec::new();
        plan.replay(|op| {
            if op.transaction_id < 0 {
                assert_eq!(op.lsn, op.commit_lsn);
                recovered.push((op.transaction_id, op.lsn, op.operation.undo));
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(
            recovered,
            [
                (redo.get_transaction_id(), redo_lsn, None),
                (
                    atomic.get_transaction_id(),
                    atomic_lsn,
                    Some(PointProvider::payload(42, -1))
                ),
            ]
        );
    }
    let f = disk.primary(OpenMode::Existing, 3).await;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    for (key, lsn) in [(41, redo_lsn), (42, atomic_lsn)] {
        let versions = point.versions(key);
        assert_eq!(versions.len(), 1);
        assert_eq!((versions[0].commit, versions[0].value), (lsn, key * 10));
    }
    assert!(f
        .runtime
        .logging
        .notifications()
        .iter()
        .all(|(id, _)| *id > 0));
    assert_eq!(f.runtime.copy_context().unwrap().atomic_redo, redo_lsn);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_false_progress_stream_sends_the_source_cut_then_the_bounded_suffix() {
    use crate::kernel::{copy_codec::CopyMessage, copy_stream::CopyStream};
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    until(|| f.runtime.logging.stable() >= 7).await;
    for cut in [6i64, 5] {
        let mut target = f.runtime.copy_context().unwrap();
        target.replica = 2;
        target.tail = 9;
        let next = target.vector.pop().unwrap();
        assert_eq!((next.epoch, next.lsn), (epoch(2), 6));
        if cut == 5 {
            // The target made progress in an epoch unknown at the source.
            target.vector.push(ProgressEntry {
                epoch: Epoch {
                    configuration_number: EPOCH.configuration_number + 1,
                    ..EPOCH
                },
                lsn: cut,
                primary: 2,
                ticks: 51,
            });
        }
        let mut fenced = target.clone();
        fenced.atomic_redo = cut + 1;
        let full = CopyStream::new(&f.runtime, 7, Some(fenced.into_stream().unwrap()));
        let first = full
            .get_next(Cancellation::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&first.to_segments()[0][4..8], &3u32.to_le_bytes());
        full.dispose().unwrap();
        target.atomic_redo = cut;
        let copy = CopyStream::new(&f.runtime, 7, Some(target.into_stream().unwrap()));
        let next = || copy.get_next(Cancellation::default());
        let mut header = 1u32.to_le_bytes().to_vec();
        header.extend(5u32.to_le_bytes());
        header.extend(1i64.to_le_bytes());
        assert_eq!(next().await.unwrap().unwrap().to_segments(), [header]);
        assert_eq!(
            next().await.unwrap().unwrap().to_segments(),
            [cut.to_le_bytes().to_vec(), 5u32.to_le_bytes().to_vec()]
        );
        let mut suffix = Vec::new();
        while let Some(data) = next().await.unwrap() {
            let CopyMessage::Log(payload) = CopyMessage::decode(&data).unwrap() else {
                panic!("expected only log packets after false progress")
            };
            suffix.extend(Record::decode_batch(&payload).unwrap());
        }
        assert_eq!(
            suffix.iter().map(|r| r.lsn).collect::<Vec<_>>(),
            if cut == 6 { vec![6, 7] } else { vec![6, 6, 7] }
        );
        assert!(
            matches!(suffix[suffix.len()-2].kind, RecordKind::UpdateEpoch { epoch: e, .. } if e == epoch(2))
        );
        assert!(next().await.unwrap().is_none());
    }
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_primary_buffers_through_the_record_limit_and_waits_for_group_commit() {
    let disk = Disk::interrupted(Uuid::new_v4());
    disk.append([RecordData::End {
        transaction_id: 12,
        committed: true,
    }]);
    let mut settings = TransactionalReplicatorSettings {
        storage: RuntimeStorage::Ktl(OpenMode::Existing),
        work_folder: disk.folder.clone(),
        ..Default::default()
    };
    settings.log.max_record_size_kb = 128;
    let f =
        Fixture::with_settings(disk.partition, 1, ReplicaRole::Primary, epoch(2), settings).await;
    let manager = &f.runtime.logging;
    let runtime = f.runtime.runtime_lower();
    runtime.group_idle().await;
    let pause = Completion::new();
    *runtime.group_pause.lock().unwrap() = Some(pause.clone());
    let admit = |kind| runtime.admit_async(manager.clone(), Record { lsn: -1, kind }, None, None);
    let op = point(20);
    let mut begin = RecordKind::Begin {
        transaction_id: 33,
        single: false,
        metadata: op.metadata,
        redo: op.redo,
        undo: None,
    };
    let padding = (128 << 10) - crate::storage::codec::buffered_size(&begin) as usize - 4;
    let RecordKind::Begin { undo, .. } = &mut begin else {
        unreachable!()
    };
    *undo = Some(OperationData::new(vec![vec![1; padding]]).unwrap());
    let first = admit(begin).await.unwrap();
    runtime.wait_publications().await;
    assert!(first.replication.wait().await.is_ok());
    assert!(!first.flush.is_completed());
    assert!(manager.log.inner.current_flush().is_none());

    let op = point(21);
    let second = admit(RecordKind::Operation {
        transaction_id: 33,
        redo_only: false,
        metadata: op.metadata,
        redo: op.redo,
        undo: None,
    })
    .await
    .unwrap();
    until(|| second.flush.is_completed()).await;
    assert!(first.flush.wait().await.is_ok());
    assert!(second.flush.wait().await.is_ok());

    let end = admit(RecordKind::End {
        transaction_id: 33,
        committed: false,
    })
    .await
    .unwrap();
    runtime.wait_publications().await;
    // The size-triggered batch can still be flushing its physical index.
    // Let that marker settle with group commit paused; End must stay buffered.
    until(|| manager.log.inner.current_flush().is_none()).await;
    assert!(!end.flush.is_completed());
    pause.complete(Ok(()));
    until(|| end.result.is_completed()).await;
    assert!(end.result.wait().await.is_ok());
    assert!(end.flush.wait().await.is_ok());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_exit_keeps_the_requested_prefix_not_a_later_buffered_begin() {
    const CHILD: &str = "FUBE_TXN_BUFFERED_PREFIX";
    if let Ok(id) = std::env::var(CHILD) {
        let disk = std::mem::ManuallyDrop::new(Disk::paths(Uuid::parse_str(&id).unwrap()));
        let f = disk.primary(OpenMode::Existing, 2).await;
        let manager = &f.runtime.logging;
        let runtime = f.runtime.runtime_lower();
        runtime.group_idle().await;
        for transaction_id in [88, 89] {
            let op = point(transaction_id);
            let record = Record {
                lsn: -1,
                kind: RecordKind::Begin {
                    transaction_id,
                    single: false,
                    metadata: op.metadata,
                    undo: op.undo,
                    redo: op.redo,
                },
            };
            let activity = runtime
                .admit_async(manager.clone(), record, None, None)
                .await
                .unwrap();
            runtime.wait_publications().await;
            assert!(activity.replication.wait().await.is_ok());
            if transaction_id == 88 {
                manager.wait_flushed(activity.node.lsn()).await.unwrap();
            } else {
                assert!(!activity.flush.is_completed());
                assert!(manager.log.inner.current_flush().is_none());
            }
        }
        std::process::exit(73);
    }
    let disk = Disk::interrupted(Uuid::new_v4());
    disk.append([RecordData::End {
        transaction_id: 12,
        committed: true,
    }]);
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "kernel::state_manager::registry::tests::durable::process_exit_keeps_the_requested_prefix_not_a_later_buffered_begin"])
        .env(CHILD, disk.partition.to_string())
        .output().unwrap();
    assert_eq!(result.status.code(), Some(73), "{result:?}");
    let log = disk.log();
    let reader = disk.reader(&log);
    reader.validate().unwrap();
    let last = reader.read_previous(reader.end()).unwrap().unwrap();
    assert!(matches!(
        last.data,
        RecordData::Begin {
            transaction_id: 88,
            ..
        }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_group_commit_waits_only_for_the_flush_captured_at_arm() {
    use crate::kernel::{log_manager::Flush, version::Completion};

    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 1).await;
    let manager = &f.runtime.logging;
    let runtime = f.runtime.runtime_lower();
    runtime.group_idle().await;
    let tail = manager.tail();
    assert_eq!(manager.stable(), tail);
    runtime.group_attempts.lock().unwrap().clear();

    // Hold the drain after a flush request. Epoch records advance the
    // physical byte marker but deliberately share the existing tail LSN.
    let hold_flush = |generation| {
        let marker = manager
            .update_epoch(epoch(generation), manager.tail(), 1, generation)
            .unwrap()
            .unwrap();
        assert!(manager.log.inner.current_flush().is_none());
        assert!(matches!(manager.log.flush(manager, Ok(())), Flush::Drain));
        marker
    };
    let first = hold_flush(2);
    runtime.request_group(manager.clone());
    runtime.request_group(manager.clone());
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(manager.tail(), tail);
    assert!(runtime.group_attempts.lock().unwrap().is_empty());
    manager.log.inner.drain_durable(manager).await;
    runtime.group_idle().await;
    assert!(first.flush.wait().await.is_ok());
    assert_eq!(manager.stable(), tail + 1);
    assert_eq!(runtime.group_attempts.lock().unwrap().len(), 1);

    // Let the observed flush finish and another start before the worker
    // checks its snapshot. The second flush must not postpone admission.
    let pause = Completion::new();
    *runtime.group_pause.lock().unwrap() = Some(pause.clone());
    hold_flush(3);
    runtime.request_group(manager.clone());
    manager.log.inner.drain_durable(manager).await;
    let later = hold_flush(4);
    pause.complete(Ok(()));
    until(|| manager.tail() == tail + 2).await;
    assert!(!later.flush.is_completed());
    manager.log.inner.drain_durable(manager).await;
    runtime.group_idle().await;
    assert_eq!(manager.stable(), tail + 2);

    hold_flush(5);
    runtime.request_group(manager.clone());
    runtime.fence_publication();
    runtime.group_idle().await;
    assert_eq!(manager.tail(), tail + 2);
    manager.log.inner.drain_durable(manager).await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_promotion_establishes_stability_for_the_secondary_checkpoint() {
    use crate::kernel::checkpoint::CheckpointState;
    let disk = Disk::interrupted(Uuid::new_v4());
    // Cross the checkpoint interval with no later stability advertisement.
    // The secondary cannot Perform until its own election barrier commits.
    {
        let mut log = disk.log();
        let id = log.dedicated_stream(&disk.log_path()).unwrap();
        let mut writer = PhysicalLogWriter::resume(&mut log, id).unwrap();
        writer
            .append(RecordData::End {
                transaction_id: 12,
                committed: false,
            })
            .unwrap();
        for key in [20, 21] {
            writer
                .append(RecordData::Begin {
                    transaction_id: key,
                    single: true,
                    operation: Operation {
                        undo: Some(OperationData::new(vec![vec![0; 530_000]]).unwrap()),
                        ..point(key)
                    },
                })
                .unwrap();
        }
        writer.append(RecordData::Barrier(4)).unwrap();
        writer.flush().unwrap();
    }
    let source = disk.primary(OpenMode::Existing, 2).await;
    until(|| source.runtime.logging.stable() >= 11).await;
    let target = Fixture::with_storage(
        disk.partition,
        2,
        ReplicaRole::IdleSecondary,
        epoch(2),
        RuntimeStorage::Ktl(OpenMode::New),
        disk.folder.clone(),
    )
    .await;
    source.build(&target).await;
    target
        .host
        .change_role(ReplicaRole::ActiveSecondary)
        .await
        .unwrap();
    let checkpoint = target.runtime.checkpoints().pending_checkpoint().unwrap();
    assert_eq!(checkpoint.state(), CheckpointState::Ready);
    assert!(checkpoint.lsn > target.runtime.logging.stable());
    source.close().await;
    let singleton = |generation| NativeReplicaSetConfiguration {
        epoch: epoch(generation),
        write_quorum: 1,
        replicas: vec![],
        local_member: true,
    };
    target
        .host
        .swap_primary(ReplicaRole::Primary, singleton(3), singleton(2))
        .await
        .unwrap();
    target.host.configure(singleton(3)).await.unwrap();
    until(|| checkpoint.finished.is_completed()).await;
    checkpoint.finished.wait().await.as_ref().clone().unwrap();
    assert_eq!(checkpoint.state(), CheckpointState::Completed);
    assert!(target.runtime.logging.stable() > checkpoint.lsn);
    target.close().await;
    let log = disk.registered(2);
    let id = log.master().id;
    let reader = PhysicalLogReader::new(log.recovered_logical_stream(id).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().checkpoint_lsn, checkpoint.lsn);
    assert!(plan.info().complete_checkpoint.is_some());
}

async fn write_padded_point(
    owner: &TransactionalReplicator,
    point: &PointProvider,
    key: i64,
    bytes: usize,
) -> i64 {
    let tx = owner.create_transaction().unwrap();
    let context = point.stage(tx.as_ref(), key, key * 10).unwrap();
    let (row, _) = owner
        .state_manager
        .metadata
        .lookup_metadata(point.get_name())
        .unwrap();
    tx.add_operation(
        None,
        Some(OperationData::new(vec![vec![key as u8; bytes]]).unwrap()),
        Some(PointProvider::payload(key, key * 10)),
        row.id,
        Some(context),
    )
    .unwrap();
    tx.commit().await.unwrap();
    let commit = tx.get_commit_sequence_number();
    tx.dispose().unwrap();
    commit
}

async fn wait_for_checkpoint(owner: &TransactionalReplicator, after: i64) {
    until(|| {
        owner.logging.records().iter().any(|activity| {
            activity.node.lsn() >= after
                && matches!(activity.node.record().kind, RecordKind::BeginCheckpoint)
                && activity.processing.is_completed()
        })
    })
    .await;
    assert_eq!(owner.fault_reports.load(Ordering::Acquire), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_checkpoint_on_idle_primary_trims_below_size_thresholds() {
    let disk = Disk::interrupted(Uuid::new_v4());
    disk.append([
        RecordData::End {
            transaction_id: 12,
            committed: false,
        },
        RecordData::Indexing(EPOCH),
    ]);
    // The recovered checkpoint has zero timestamps, so the first request
    // is already overdue. No client writes or size triggers are needed.
    let mut settings = TransactionalReplicatorSettings {
        storage: RuntimeStorage::Ktl(OpenMode::Existing),
        work_folder: disk.folder.clone(),
        ..Default::default()
    };
    settings.log.truncation_interval = Duration::from_millis(150);
    let f =
        Fixture::with_settings(disk.partition, 1, ReplicaRole::Primary, epoch(2), settings).await;
    let log = &f.runtime.logging;
    until(|| log.log.inner.pressure(log.stable()).unwrap().head > 0).await;
    f.close().await;
    let log = disk.log();
    let reader = disk.reader(&log);
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    let begin = reader
        .read_at(plan.info().begin_checkpoint)
        .unwrap()
        .unwrap();
    let RecordData::BeginCheckpoint { periodic_times, .. } = begin.data else {
        panic!()
    };
    assert!(periodic_times.0 > 0);
    assert!(reader.records().map(Result::unwrap).any(|record| {
        matches!(record.data, RecordData::TruncateHead { head, ticks, .. }
            if head == plan.info().head && ticks > 0)
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_resumes_periodic_trim_even_with_timer_disabled() {
    let disk = Disk::interrupted_checkpoint(Uuid::new_v4(), point, false, vec![], (100, 50));
    let f = disk.primary(OpenMode::Existing, 2).await;
    let log = &f.runtime.logging;
    until(|| log.log.inner.pressure(log.stable()).unwrap().head > 0).await;
    f.close().await;
    let log = disk.log();
    let reader = disk.reader(&log);
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().checkpoint_lsn, 4);
    assert!(plan.info().head.position < plan.info().replay_start);
    assert!(reader.records().map(Result::unwrap).any(|record| {
        matches!(record.data, RecordData::TruncateHead { head, ticks: trim, .. }
            if head == plan.info().head && trim >= 100)
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_retirement_waits_for_spanning_begins_and_full_but_not_partial_readers() {
    const VICTIM: &str = "fabric:/retire";
    for spanning in [false, true] {
        let disk = Disk::interrupted(Uuid::new_v4());
        let f = disk.primary(OpenMode::Existing, 2).await;
        let owner = &f.runtime;
        until(|| owner.logging.stable() >= 7).await;
        let registry = &owner.state_manager;
        let point = f.providers.state.lock().unwrap().objects[NAME]
            .point
            .clone();
        let tx = owner.create_transaction().unwrap();
        owner
            .add(
                tx.clone(),
                VICTIM.into(),
                "fixture".into(),
                None,
                None,
                Cancellation::default(),
            )
            .await
            .unwrap();
        tx.commit().await.unwrap();
        tx.dispose().unwrap();
        let id = registry.metadata.lookup_metadata(VICTIM).unwrap().0.id;
        let folder = disk.state().join(id.to_string());
        fs::write(folder.join("owned"), b"provider state").unwrap();
        write_padded_point(owner, &point, 20, 530_000).await;
        let end = write_padded_point(owner, &point, 21, 530_000).await;
        wait_for_checkpoint(owner, end).await;
        let mut shared = owner.copy_context().unwrap();
        shared.replica = 2;
        let mut old = shared.clone();
        old.vector.truncate(1);
        old.tail = 2;
        let pin = |target| {
            owner
                .logging
                .log
                .inner
                .pin_copy(1, owner.logging.tail(), target)
                .unwrap()
                .unwrap()
        };
        let full = (!spanning).then(|| pin(&old));
        write_padded_point(owner, &point, 22, 550_000).await;
        let pending = if spanning {
            let tx = owner.create_transaction().unwrap();
            point.write(tx.as_ref(), 7, 30, 300).unwrap();
            let writing = tx.clone();
            let provider = point.clone();
            owner
                .native
                .execution()
                .try_reserve()
                .unwrap()
                .run_owned(move || provider.write(writing.as_ref(), 7, 31, 310))
                .await
                .unwrap();
            Some(tx)
        } else {
            None
        };
        let tx = owner.create_transaction().unwrap();
        owner
            .remove(tx.clone(), VICTIM.into(), None, Cancellation::default())
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let deleted = tx.get_commit_sequence_number();
        tx.dispose().unwrap();
        until(|| owner.logging.stable() >= deleted).await;
        let partial = pin(&shared);
        assert!(partial.checkpoint().is_none());
        let same_range = full.map(|first| {
            let later = pin(&old);
            assert_eq!(
                first.checkpoint().unwrap().begin_position,
                later.checkpoint().unwrap().begin_position
            );
            drop(first);
            later
        });
        let end = write_padded_point(owner, &point, 23, 510_000).await;
        wait_for_checkpoint(owner, end).await;
        assert!(folder.join("owned").is_file());
        assert!(registry
            .checkpoint_metadata()
            .iter()
            .any(|row| row.id == id && row.mode == ProviderMode::DelayDelete));
        drop(same_range);
        if let Some(tx) = pending {
            tx.commit().await.unwrap();
            tx.dispose().unwrap();
        }
        // This range starts replay before the deletion in the spanning case,
        // but its selection tail is newer and must not block retirement.
        let recent = pin(&old);
        if spanning {
            assert!(recent.checkpoint().unwrap().starting_lsn < deleted);
        }
        f.providers.state.lock().unwrap().events.clear();
        write_padded_point(owner, &point, 24, 530_000).await;
        let end = write_padded_point(owner, &point, 25, 530_000).await;
        wait_for_checkpoint(owner, end).await;
        assert!(!folder.exists());
        assert!(!registry.rows().iter().any(|row| row.id == id));
        assert!(!registry
            .checkpoint_metadata()
            .iter()
            .any(|row| row.id == id));
        assert!(owner.logging.state_manager.metadata.entry(id).is_err());
        drop(recent);
        drop(partial);
        let factory = f.providers.clone();
        f.close().await;
        let events: Vec<_> = factory
            .state
            .lock()
            .unwrap()
            .events
            .iter()
            .filter(|(name, _)| name == VICTIM)
            .map(|(_, event)| event.clone())
            .collect();
        assert_eq!(events, ["role:None", "remove-state", "close"]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_retirement_failure_leaves_the_published_tombstone_for_retry() {
    const KEEP: &str = "fabric:/replacement";
    let disk = Disk::interrupted(Uuid::new_v4());
    disk.replace_provider(&StateManager::new_row(
        8,
        KEEP.into(),
        "fixture".into(),
        None,
        0,
    ));
    let old = disk.state().join("7");
    let f = disk.primary(OpenMode::Existing, 2).await;
    let point = {
        let mut state = f.providers.state.lock().unwrap();
        state.fail_remove_state = true;
        state.objects[KEEP].point.clone()
    };
    write_padded_point(&f.runtime, &point, 20, 530_000).await;
    write_padded_point(&f.runtime, &point, 21, 530_000).await;
    until(|| f.runtime.fault_reports.load(Ordering::Acquire) == 1).await;
    assert!(f.runtime.create_transaction().is_err());
    assert!(old.join("current").is_file());
    assert!(f.runtime.logging.state_manager.metadata.entry(7).is_ok());
    f.close().await;
    {
        let log = disk.log();
        let reader = disk.reader(&log);
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        assert!(plan.info().complete_checkpoint.is_none());
        assert!(!disk.state().join("StateManager.tmp").exists());
    }
    let f = disk.primary(OpenMode::Existing, 3).await;
    assert!(f.runtime.get(NAME).is_err());
    assert!(old.join("current").is_file());
    let point = f.providers.state.lock().unwrap().objects[KEEP]
        .point
        .clone();
    write_padded_point(&f.runtime, &point, 22, 530_000).await;
    let end = write_padded_point(&f.runtime, &point, 23, 530_000).await;
    wait_for_checkpoint(&f.runtime, end).await;
    assert!(!old.exists());
    assert!(f.runtime.get(KEEP).is_ok());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_primary_swap_does_not_wait_for_checkpoint_perform() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    let owner = &f.runtime;
    until(|| owner.logging.stable() >= 7).await;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    let entered = Completion::new();
    let release = Completion::new();
    point.inject_callback(
        CallbackKind::Perform,
        CallbackPlan {
            gate: Some(release.clone()),
            on_enter: Some(Arc::new({
                let entered = entered.clone();
                move || {
                    entered.complete(Ok(()));
                }
            })),
            ..Default::default()
        },
    );
    for key in [20, 21] {
        write_padded_point(owner, &point, key, 530_000).await;
    }
    until(|| entered.is_completed()).await;
    let checkpoint = owner.checkpoints().pending_checkpoint().unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        f.host.change_role(ReplicaRole::ActiveSecondary),
    )
    .await;
    let pending = !checkpoint.finished.is_completed();
    release.complete(Ok(()));
    result.expect("demotion waited for Perform").unwrap();
    assert!(pending);
    checkpoint.finished.wait().await.as_ref().clone().unwrap();
    assert_eq!(owner.get_role(), ReplicaRole::ActiveSecondary);
    assert_eq!(owner.fault_reports.load(Ordering::Acquire), 0);
    f.close().await;
    let log = disk.log();
    let reader = disk.reader(&log);
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert_eq!(plan.info().checkpoint_lsn, checkpoint.lsn);
    let swap = reader
        .records()
        .map(Result::unwrap)
        .find(|record| record.data == RecordData::Information(InformationEvent::PrimarySwap))
        .unwrap();
    assert!(
        plan.info().begin_checkpoint < swap.position && swap.position < plan.info().end_checkpoint
    );
    assert!(plan.info().complete_checkpoint.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_copy_stops_at_selected_tail_and_releases_bounded_readers() {
    use crate::kernel::{copy_codec::CopyMessage, copy_stream::CopyStream};
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    let owner = &f.runtime;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    let write = |key| write_padded_point(owner, &point, key, 150_000);
    let first = write(20).await;
    let upto = write(21).await;
    let mut target = owner.copy_context().unwrap();
    target.replica = 2;
    target.vector.truncate(1);
    target.tail = 2;
    let missing = CopyStream::new(owner, upto, None);
    assert!(missing.get_next(Cancellation::default()).await.is_err());
    let select = async || -> Result<_> {
        let copy = CopyStream::new(owner, upto, Some(target.clone().into_stream()?));
        copy.get_next(Cancellation::default()).await?.unwrap();
        Ok(copy)
    };
    let copy = select().await.unwrap();
    let mut holders = Vec::new();
    for _ in 1..16 {
        holders.push(select().await.unwrap());
    }
    assert!(Status::InsufficientResources.matches(&select().await.err().unwrap()));
    holders[0].dispose().unwrap();
    let extra = select().await.unwrap();
    assert!(write(22).await > upto);
    let mut commits = Vec::new();
    while let Some(frame) = copy.get_next(Cancellation::default()).await.unwrap() {
        if let CopyMessage::Log(data) = CopyMessage::decode(&frame).unwrap() {
            for record in Record::decode_batch(&data).unwrap() {
                assert!(record.lsn <= upto);
                if let RecordKind::Begin {
                    undo: Some(undo), ..
                } = record.kind
                {
                    commits.push(record.lsn);
                    assert_eq!(
                        undo.segments()[0].as_ref(),
                        vec![19 + commits.len() as u8; 150_000]
                    );
                }
            }
        }
    }
    assert_eq!(commits, [first, upto]);
    // EOS releases the range even while the stream object is retained.
    drop(select().await.unwrap());
    drop(extra);
    drop(holders);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_recovers_interrupted_checkpoint_and_reconciles_at_v1_tail() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    let owner = &f.runtime;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    assert_eq!(point.versions(6).len(), 1);
    assert_eq!(
        fs::read(disk.state().join("7/current")).unwrap(),
        b"checkpoint"
    );
    until(|| owner.logging.map.pending().is_empty() && owner.logging.stable() >= 7).await;
    assert!(point.versions(3).is_empty());
    let tx = owner.create_transaction().unwrap();
    point.write(tx.as_ref(), 7, 9, 90).unwrap();
    tx.commit().await.unwrap();
    let commit = tx.get_commit_sequence_number();
    tx.dispose().unwrap();
    assert_eq!(point.versions(9)[0].commit, commit);
    f.close().await;
    {
        let log = disk.log();
        let reader = disk.reader(&log);
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        let last = plan.info().vector.last().unwrap();
        assert_eq!((last.epoch, last.lsn), (epoch(2), 6));
        let first = reader
            .records()
            .map(Result::unwrap)
            .find(|r| r.lsn > 6)
            .unwrap();
        assert_eq!(first.lsn, 7);
        assert!(matches!(
            first.data,
            RecordData::End {
                transaction_id: 12,
                committed: false
            }
        ));
    }
    let f = disk.primary(OpenMode::Existing, 3).await;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    assert_eq!(point.versions(9)[0].commit, commit);
    assert_eq!(point.versions(6).len(), 1);
    assert!(point.versions(3).is_empty());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restored_replica_continues_pending_chain_and_reopens_without_duplicate_apply() {
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    let owner = disk.recover(&f).await.unwrap();
    assert_eq!(
        fs::read(disk.state().join("7/current")).unwrap(),
        b"checkpoint"
    );
    assert!(owner.get_has_persisted_state());
    assert_eq!(owner.get_role(), ReplicaRole::Unknown);
    assert!(owner.create_transaction().is_err());
    assert!(owner.get(NAME).is_err());
    assert_eq!(owner.get_current_epoch().unwrap(), EPOCH);
    assert_eq!(owner.get_last_committed_sequence_number().unwrap(), 6);
    assert_eq!(owner.get_last_stable_sequence_number().unwrap(), 4);
    assert_eq!(owner.logging.map.covered_prefix(), 4);
    assert_eq!(owner.logging.map.latest(12).unwrap().lsn(), 5);
    assert_eq!(owner.logging.map.pending()[0].lsn(), 3);
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    assert!(point.versions(3).is_empty());
    assert_eq!(point.versions(6).len(), 1);
    assert_eq!(point.versions(6)[0].commit, 6);
    let manager = &owner.logging;
    manager.set_role(ReplicaRole::ActiveSecondary);
    owner
        .state_manager
        .change_role(ReplicaRole::ActiveSecondary, Cancellation::default())
        .await
        .unwrap();
    manager.open_activity_gate().unwrap();
    owner.ready.store(true, Ordering::Release);
    assert!(Arc::ptr_eq(
        &owner.state_manager.lookup(NAME).unwrap(),
        &owner.get(NAME).unwrap()
    ));
    assert!(f.runtime.get(NAME).is_err());
    let end = manager
        .replay_decoded(Record {
            lsn: 7,
            kind: RecordKind::End {
                transaction_id: 12,
                committed: true,
            },
        })
        .unwrap();
    let barrier = manager
        .replay_decoded(Record {
            lsn: 8,
            kind: RecordKind::Barrier { last_stable_lsn: 7 },
        })
        .unwrap();
    manager.flush(Ok(()));
    assert!(barrier.result.wait().await.is_ok());
    assert!(end.result.wait().await.is_ok());
    assert_eq!(point.versions(3)[0].commit, 7);
    assert_eq!(point.versions(5)[0].commit, 7);
    assert!(manager.map.pending().is_empty());
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    close_recovered(&owner).await;
    assert!(owner.get(NAME).is_err());
    assert!(owner.create_transaction().is_err());
    assert!(owner.get_last_committed_sequence_number().is_err());
    drop(owner);

    let owner = disk.recover(&f).await.unwrap();
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    for (key, commit) in [(3, 7), (5, 7), (6, 6)] {
        assert_eq!(point.versions(key).len(), 1);
        assert_eq!(point.versions(key)[0].commit, commit);
    }
    assert_eq!(owner.logging.stable(), 7);
    assert_eq!(owner.logging.tail(), 8);
    assert!(owner.logging.map.pending().is_empty());
    owner.logging.set_role(ReplicaRole::Primary);
    owner
        .state_manager
        .change_role(ReplicaRole::Primary, Cancellation::default())
        .await
        .unwrap();
    owner.logging.open_activity_gate().unwrap();
    owner.ready.store(true, Ordering::Release);
    let tx = owner.create_transaction().unwrap();
    point.write(tx.as_ref(), 7, 9, 90).unwrap();
    let commit = tx.commit();
    let barrier = owner.logging.barrier(7).unwrap();
    owner.logging.flush(Ok(()));
    owner.logging.replication(9, Ok(()));
    owner.logging.replication(10, Ok(()));
    commit.await.unwrap();
    assert!(barrier.result.wait().await.is_ok());
    assert_eq!(tx.get_commit_sequence_number(), 9);
    assert_eq!(point.versions(9)[0].commit, 9);
    tx.dispose().unwrap();
    assert!(owner
        .logging
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    close_recovered(&owner).await;
    drop(owner);
    let log = disk.log();
    let scan = disk.reader(&log);
    let Recovery::Replay(plan) = scan.recover().unwrap() else {
        panic!()
    };
    assert!(plan.info().complete_checkpoint.is_some());
    assert_eq!(plan.info().tail_lsn, 10);
    let mut redo = Vec::new();
    plan.replay(|op| {
        redo.push((op.lsn, op.commit_lsn));
        Ok(())
    })
    .unwrap();
    assert_eq!(redo, [(6, 6), (3, 7), (5, 7), (9, 9)]);
    assert_eq!(
        scan.records()
            .filter(|r| matches!(r.as_ref().unwrap().data, RecordData::CompleteCheckpoint(_)))
            .count(),
        2
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_registry_mutations_survive_reopen() {
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    let owner = disk.recover(&f).await.unwrap();
    let manager = &owner.logging;
    manager.set_role(ReplicaRole::Primary);
    owner
        .state_manager
        .change_role(ReplicaRole::Primary, Cancellation::default())
        .await
        .unwrap();
    manager.open_activity_gate().unwrap();
    owner.ready.store(true, Ordering::Release);

    let commit = |tx: Arc<Transaction>| async move {
        let result = tx.commit();
        let barrier = manager.barrier(manager.stable()).unwrap();
        for activity in manager.records() {
            if !activity.replication.is_completed() {
                manager.complete_replication(&activity, Ok(()));
            }
        }
        manager.flush(Ok(()));
        result.await.unwrap();
        assert!(barrier.result.wait().await.is_ok());
        tx.dispose().unwrap();
    };
    const KEEP: &str = "fabric:/keep";
    const REMOVE: &str = "fabric:/remove";
    let tx = owner.create_transaction().unwrap();
    owner
        .add(
            tx.clone(),
            REMOVE.into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    let added = owner
        .get_or_add(
            tx.clone(),
            KEEP.into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    assert!(!added.already_exists);
    assert!(owner.get(KEEP).is_err());
    commit(tx).await;
    assert!(Arc::ptr_eq(
        &owner.get(KEEP).unwrap(),
        &added.state_provider
    ));
    let tx = owner.create_transaction().unwrap();
    let existing = owner
        .get_or_add(
            tx.clone(),
            KEEP.into(),
            "ignored".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    assert!(existing.already_exists);
    assert!(Arc::ptr_eq(&existing.state_provider, &added.state_provider));
    owner
        .remove(tx.clone(), REMOVE.into(), None, Cancellation::default())
        .await
        .unwrap();
    assert!(owner.get(REMOVE).is_ok());
    commit(tx).await;
    assert!(Status::NameDoesNotExist.matches(&owner.get(REMOVE).err().unwrap()));
    let rows = owner.state_manager.rows();
    let retained = rows.iter().find(|row| row.name == KEEP).unwrap();
    assert!(disk.state().join(retained.id.to_string()).is_dir());
    assert_eq!(
        rows.iter().find(|row| row.name == REMOVE).unwrap().mode,
        ProviderMode::DelayDelete
    );
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    close_recovered(&owner).await;
    drop(owner);

    let owner = disk.recover(&f).await.unwrap();
    assert_eq!(owner.state_manager.rows(), rows);
    assert!(owner.state_manager.lookup(KEEP).is_ok());
    assert!(owner.state_manager.lookup(REMOVE).is_err());
    let manager = &owner.logging;
    manager.set_role(ReplicaRole::ActiveSecondary);
    owner
        .state_manager
        .change_role(ReplicaRole::ActiveSecondary, Cancellation::default())
        .await
        .unwrap();
    let secondary = Metadata {
        name: "fabric:/secondary".into(),
        id: retained.id + 1,
        create_lsn: manager.tail() + 1,
        ..retained.clone()
    };
    let op = Operation::insert_provider(&secondary).unwrap();
    let insert = manager
        .replay_decoded(Record {
            lsn: secondary.create_lsn,
            kind: RecordKind::Begin {
                transaction_id: 101,
                single: true,
                metadata: op.metadata,
                redo: op.redo,
                undo: op.undo,
            },
        })
        .unwrap();
    assert!(owner
        .logging
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    assert!(insert.result.wait().await.is_ok());
    let events: Vec<_> = f
        .providers
        .state
        .lock()
        .unwrap()
        .events
        .iter()
        .filter(|(name, _)| name == &secondary.name)
        .map(|(_, event)| event.clone())
        .collect();
    assert_eq!(
        events,
        [
            "initialize",
            "open",
            "recover",
            "role:IdleSecondary",
            "role:ActiveSecondary"
        ]
    );
    close_recovered(&owner).await;
    drop(owner);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn change_handlers_rebuild_before_open_then_notify_once_per_recovered_commit() {
    let f = Fixture::start().await;
    let disk = Disk::interrupted_log(f.runtime.identity().0, point, true, vec![]);
    let inserted = StateManager::new_row(8, "fabric:/next".into(), "fixture".into(), None, 0);
    disk.replace_provider(&inserted);
    let replica = disk.existing(&f).unwrap();
    f.providers.subscribe(replica.as_ref());
    let decisions = Arc::new(Mutex::new(Vec::new()));
    let captured = decisions.clone();
    replica
        .logging
        .set_commit_callback(Some(Arc::new(move |tx| {
            captured.lock().unwrap().push(tx);
        })));
    replica.open(Cancellation::default()).await.unwrap();
    replica.logging.set_commit_callback(None);
    let decisions = std::mem::take(&mut *decisions.lock().unwrap());
    assert_eq!(
        decisions
            .iter()
            .map(|tx| (tx.get_transaction_id(), tx.get_commit_sequence_number()))
            .collect::<Vec<_>>(),
        [(16, -1), (13, 7), (12, 8), (14, 9), (15, 10)]
    );
    let ends = replica.logging.map.unstable();
    assert_eq!(ends.len(), 1);
    let end = &ends[0];
    let decision: Arc<dyn TransactionBase> = end.transaction().unwrap();
    assert!(Arc::ptr_eq(&decision, &decisions[2]));
    let chain = end.constituents().unwrap();
    assert_eq!(chain.len(), 2);
    for node in chain {
        let operation: Arc<dyn TransactionBase> = node.transaction().unwrap();
        assert!(!Arc::ptr_eq(&decision, &operation));
        assert_eq!(operation.get_commit_sequence_number(), 8);
        assert!(node.context().is_none());
    }
    assert_eq!(
        f.providers.changes(),
        [
            (NAME.into(), "rebuilt".into()),
            (String::new(), "commit".into()), // Covered by the checkpoint, but in the replay range.
            (String::new(), "commit".into()),
            (String::new(), "commit".into()),
            (NAME.into(), "removed".into()),
            (String::new(), "commit".into()),
            (inserted.name.clone(), "added".into()),
            (String::new(), "commit".into()),
        ]
    );
    let provider = f.providers.state.lock().unwrap().objects[NAME].clone();
    assert!(provider.point.versions(4).is_empty());
    let events = f.providers.state.lock().unwrap().events.clone();
    for (name, event) in [(NAME, "rebuilt"), (&inserted.name, "added")] {
        let position = |kind: &str| {
            events
                .iter()
                .position(|(n, k)| n == name && k == kind)
                .unwrap()
        };
        assert!(position("initialize") < position(event));
        assert!(position(event) < position("open"));
    }
    close_recovered(&replica).await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_rollback_restores_registry_before_undoing_checkpoint_spanning_redo() {
    use crate::kernel::secondary_drain_manager::SecondaryDrainManager;
    let f = Fixture::start().await;
    let disk = Disk::interrupted_with_points(f.runtime.identity().0, |key| Operation {
        undo: Some(PointProvider::payload(key, -key)),
        ..point(key)
    });
    let inserted = StateManager::new_row(8, "fabric:/discard".into(), "fixture".into(), None, 0);
    let stream = disk.replace_provider(&inserted);
    let replica = disk.recover(&f).await.unwrap();
    let changes = Factory::new();
    changes.subscribe(replica.as_ref());
    let manager = &replica.logging;
    manager.set_role(ReplicaRole::IdleSecondary);
    let registry = &replica.state_manager;
    assert!(registry.lookup(NAME).is_err());
    assert!(registry.lookup(&inserted.name).is_ok());
    let provider = f.providers.state.lock().unwrap().objects[NAME].clone();
    let before = f.providers.state.lock().unwrap().events.len();
    let journal = Arc::new(Mutex::new(Vec::new()));
    let packet = |lsn: i64| {
        operation(
            &journal,
            2,
            OperationData::new(vec![lsn.to_le_bytes().to_vec()]).unwrap(),
            5,
        )
    };
    assert!(
        SecondaryDrainManager::truncate_tail(&replica, packet(manager.tail()))
            .await
            .is_err()
    );
    assert!(journal.lock().unwrap().is_empty());
    let observed = journal.clone();
    provider.point.inject_apply(ApplyPlan {
        on_enter: Some(Arc::new(move || {
            assert_eq!(*observed.lock().unwrap(), ["ACK:2"])
        })),
        ..ApplyPlan::default()
    });
    SecondaryDrainManager::truncate_tail(&replica, packet(5))
        .await
        .unwrap();
    assert_eq!(
        changes.changes(),
        [
            (inserted.name.clone(), "removed".into()),
            (NAME.into(), "added".into()),
        ]
    );
    assert_eq!(replica.read_after.load(Ordering::Acquire), 5);
    assert_eq!(manager.map.covered_prefix(), 4);
    assert_eq!(manager.map.pending()[0].lsn(), 3);
    assert_eq!(manager.map.pending()[0].transaction_id(), Some(12));
    let restored: Arc<dyn IStateProvider2> = provider.clone();
    assert!(Arc::ptr_eq(&registry.lookup(NAME).unwrap(), &restored));
    assert!(registry.lookup(&inserted.name).is_err());
    let rows = registry.rows();
    assert_eq!(rows.iter().find(|r| r.id == 7).unwrap().delete_lsn, -1);
    assert_eq!(
        rows.iter().find(|r| r.id == 8).unwrap().mode,
        ProviderMode::Stale
    );
    assert_eq!(
        &f.providers.state.lock().unwrap().events[before..],
        &[(NAME.into(), "role:IdleSecondary".into())]
    );
    let undo: Vec<_> = provider
        .point
        .events()
        .into_iter()
        .filter_map(|event| match event {
            PointEvent::Apply {
                operation,
                commit,
                role: ApplyContext::SecondaryFalseProgress,
                value,
                ..
            } => Some((operation, commit, value)),
            _ => None,
        })
        .collect();
    assert_eq!(undo, [(5, 7, -5), (3, 7, -3), (6, 6, -6)]);
    manager
        .replay_decoded(Record {
            lsn: 6,
            kind: RecordKind::End {
                transaction_id: 12,
                committed: true,
            },
        })
        .unwrap();
    manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap();
    assert_eq!(provider.point.versions(3)[0].commit, 6);
    assert!(provider.point.versions(6).is_empty());
    close_recovered(&replica).await;
    drop(replica);

    let replica = disk.recover(&f).await.unwrap();
    assert_eq!(replica.state_manager.rows().len(), 1);
    assert!(replica.state_manager.lookup(NAME).is_ok());
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    assert_eq!(point.versions(3)[0].commit, 6);
    assert_eq!(point.versions(5)[0].commit, 6);
    assert!(point.versions(6).is_empty());
    replica
        .logging
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap();
    close_recovered(&replica).await;
    assert_eq!(
        disk.log().dedicated_stream(&disk.log_path()).unwrap(),
        stream
    );
    f.close().await;
}

async fn rejected_primary(
    disk: &Disk,
    providers: Arc<Factory>,
    mode: OpenMode,
    generation: i64,
) -> Arc<TransactionalReplicator> {
    let work_folder = disk.folder.clone();
    let storage = RuntimeStorage::Ktl(mode);
    let (send, receive) = oneshot::channel();
    let (host, result) = rap::Host::start_source_outcome_at_epoch(
        disk.partition,
        source(1),
        ReplicaRole::Primary,
        epoch(generation),
        move |native| {
            Box::new(ServiceFactory {
                native,
                providers,
                created: Arc::new(Mutex::new(Some(send))),
                settings: TransactionalReplicatorSettings {
                    storage,
                    work_folder,
                    ..Default::default()
                },
            })
        },
    )
    .await;
    let runtime = receive.await.unwrap();
    assert!(result.is_err());
    assert!(runtime.create_transaction().is_err());
    // Keep the host executor alive until async abort releases the log locks.
    runtime.cleanup_done.wait().await.as_ref().clone().unwrap();
    drop(host);
    runtime
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_overlaps_decisions_but_drains_before_the_next_barrier_group_and_open() {
    let f = Fixture::start().await;
    for fail in [false, true] {
        let disk = Disk::interrupted_log(f.runtime.identity().0, point, true, vec![]);
        disk.append([
            RecordData::End {
                transaction_id: 12,
                committed: true,
            },
            RecordData::Barrier(8),
            RecordData::Begin {
                transaction_id: 14,
                single: true,
                operation: point(10),
            },
        ]);
        let replica = disk.existing(&f).unwrap();
        let gate = Completion::new();
        let release = gate.clone();
        let providers = f.providers.clone();
        replica
            .logging
            .set_commit_callback(Some(Arc::new(move |tx| {
                if tx.get_transaction_id() == 16 {
                    // Covered commit, before the recovered BeginCheckpoint boundary.
                    let point = &providers.state.lock().unwrap().objects[NAME].point;
                    point.inject_apply(ApplyPlan {
                        gate: Some(gate.clone()),
                        ..Default::default()
                    });
                    if fail {
                        point.inject_apply(ApplyPlan::default());
                        point.inject_apply(ApplyPlan {
                            result: Err(Error::InvalidInput("peer Apply failed")),
                            ..Default::default()
                        });
                    }
                }
            })));
        let open = tokio::spawn({
            let replica = replica.clone();
            async move { replica.open(Cancellation::default()).await }
        });
        let logging = &replica.logging;
        let progressed = tokio::time::timeout(Duration::from_secs(5), async {
            while !open.is_finished()
                && logging.faults.service_error().is_none()
                && !logging.notifications().contains(&(12, 8))
            {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let pending = !open.is_finished();
        let before = logging.notifications();
        let locked = RvdWriter::resume(&disk.log_path(), disk.partition).is_err();
        let point = f.providers.state.lock().unwrap().objects[NAME]
            .point
            .clone();
        let events = point.events();
        release.complete(Ok(()));
        let result = open.await.unwrap();
        progressed.expect("independent recovered commit stalled");
        assert!(pending && locked);
        assert!(logging.lower.attempts().is_empty());
        let applied: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                PointEvent::Apply {
                    operation,
                    commit,
                    role: ApplyContext::RecoveryRedo,
                    ..
                } => Some((*operation, *commit)),
                _ => None,
            })
            .collect();
        assert_eq!(applied, [(7, 7), (3, 8), (6, 8)]);
        assert!(point.events().iter().any(|e| matches!(
            e,
            PointEvent::Unlock {
                transaction: 13,
                ..
            }
        )));
        if fail {
            assert_eq!(before, [(16, 5)]);
            assert!(matches!(
                result,
                Err(Error::InvalidInput("peer Apply failed"))
            ));
            assert!(logging.faults.reported().is_empty());
            assert!(point.versions(10).is_empty());
            assert!(point.events().iter().any(|e| matches!(
                e,
                PointEvent::Unlock {
                    transaction: 12,
                    ..
                }
            )));
            let log = disk.log();
            let reader = disk.reader(&log);
            let Recovery::Replay(plan) = reader.recover().unwrap() else {
                panic!()
            };
            assert!(plan.info().complete_checkpoint.is_none());
            assert!(matches!(
                reader.read_previous(reader.end()).unwrap().unwrap().data,
                RecordData::Begin {
                    transaction_id: 14,
                    ..
                }
            ));
        } else {
            result.unwrap();
            assert_eq!(before, [(16, 5), (12, 8)]);
            assert_eq!(
                logging.notifications(),
                [(16, 5), (12, 8), (13, 7), (14, 10)]
            );
            assert_eq!(point.versions(10)[0].commit, 10);
            assert_eq!(logging.tail(), 10);
            close_recovered(&replica).await;
        }
    }
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_checks_staged_children_only_for_the_deciding_transaction() {
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    let insert = |id, name: &str, parent| {
        Operation::insert_provider(&StateManager::new_row(
            id,
            name.into(),
            "fixture".into(),
            None,
            parent,
        ))
        .unwrap()
    };
    disk.append([
        RecordData::Begin {
            transaction_id: 17,
            single: false,
            operation: insert(8, "fabric:/root/child", 9),
        },
        RecordData::Operation {
            transaction_id: 17,
            operation: point(8),
        },
        RecordData::Operation {
            transaction_id: 17,
            operation: insert(9, "fabric:/root", 0),
        },
        RecordData::End {
            transaction_id: 17,
            committed: true,
        },
        RecordData::Begin {
            transaction_id: 18,
            single: true,
            operation: point(11),
        },
    ]);
    let replica = disk.existing(&f).unwrap();
    let gate = Completion::new();
    let release = gate.clone();
    let providers = f.providers.clone();
    replica
        .logging
        .set_commit_callback(Some(Arc::new(move |tx| {
            if tx.get_transaction_id() == 13 {
                providers.state.lock().unwrap().objects[NAME]
                    .point
                    .inject_apply(ApplyPlan {
                        gate: Some(gate.clone()),
                        ..Default::default()
                    });
            }
        })));
    let open = tokio::spawn({
        let replica = replica.clone();
        async move { replica.open(Cancellation::default()).await }
    });
    let peer = tokio::time::timeout(Duration::from_secs(5), async {
        while !replica.logging.notifications().contains(&(18, 11))
            && replica.logging.faults.service_error().is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
    release.complete(Ok(()));
    open.await.unwrap().unwrap();
    peer.unwrap();
    assert_eq!(
        replica.logging.notifications(),
        [(13, 6), (18, 11), (17, 10)]
    );
    assert!(replica.state_manager.lookup("fabric:/root/child").is_ok());
    assert!(replica
        .logging
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    close_recovered(&replica).await;
    drop(replica);

    disk.append([RecordData::Begin {
        transaction_id: 19,
        single: true,
        operation: insert(10, "fabric:/missing/child", 11),
    }]);
    assert!(matches!(
        disk.recover(&f).await,
        Err(Error::InvalidInput(
            "incomplete recovered provider hierarchy"
        ))
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_unlock_failure_drains_the_mapped_chain_and_stops_before_notification() {
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    disk.replace_provider(&StateManager::new_row(
        8,
        "fabric:/next".into(),
        "fixture".into(),
        None,
        0,
    ));
    let replica = disk.existing(&f).unwrap();
    let providers = f.providers.clone();
    replica
        .logging
        .set_commit_callback(Some(Arc::new(move |tx| {
            assert_eq!(tx.get_transaction_id(), 13);
            let point = &providers.state.lock().unwrap().objects[NAME].point;
            point.inject_unlock(Err(Error::InvalidInput("first Unlock failed")));
            point.inject_unlock(Err(Error::InvalidInput("second Unlock failed")));
        })));
    assert!(matches!(
        replica.open(Cancellation::default()).await,
        Err(Error::InvalidInput("first Unlock failed"))
    ));
    assert_eq!(replica.logging.notifications(), [(13, 6)]);
    assert!(replica.logging.faults.reported().is_empty());
    let events = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .events();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(
                event,
                PointEvent::Unlock {
                    transaction: 12,
                    ..
                }
            ))
            .count(),
        2
    );
    let log = disk.log();
    let reader = disk.reader(&log);
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert!(plan.info().complete_checkpoint.is_none());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_redo_latches_apply_failure_and_unlocks_the_spanning_chain_without_reporting() {
    let disk = Disk::interrupted(Uuid::new_v4());
    {
        let mut log = disk.log();
        let stream = log.dedicated_stream(&disk.log_path()).unwrap();
        let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
        let mut bad = point(7);
        bad.redo = None;
        writer
            .append(RecordData::Operation {
                transaction_id: 12,
                operation: bad,
            })
            .unwrap();
        writer
            .append(RecordData::End {
                transaction_id: 12,
                committed: true,
            })
            .unwrap();
        writer.flush().unwrap();
    }
    let factory = Factory::new();
    let replica = rejected_primary(&disk, factory.clone(), OpenMode::Existing, 2).await;
    assert!(matches!(
        replica.logging.recovery_result(),
        Err(Error::InvalidInput("point fixture requires redo data"))
    ));
    assert!(replica.logging.faults.reported().is_empty());
    let events = factory.state.lock().unwrap().objects[NAME].point.events();
    assert!(
        matches!(
            &events[..],
            [
                PointEvent::Apply {
                    operation: 6,
                    commit: 6,
                    ..
                },
                PointEvent::Unlock {
                    transaction: 13,
                    ..
                },
                PointEvent::Apply {
                    operation: 3,
                    commit: 8,
                    role: ApplyContext::RecoveryRedo,
                    ..
                },
                PointEvent::Apply {
                    operation: 5,
                    commit: 8,
                    role: ApplyContext::RecoveryRedo,
                    ..
                },
                PointEvent::Unlock {
                    transaction: 12,
                    ..
                },
                PointEvent::Unlock {
                    transaction: 12,
                    ..
                }
            ]
        ),
        "{events:?}"
    );
    let log = disk.log();
    let reader = disk.reader(&log);
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    assert!(plan.info().complete_checkpoint.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_failure_aborts_opened_objects_without_marking_completion() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let providers = Factory::new();
    providers.state.lock().unwrap().fail_recover = true;
    let runtime = rejected_primary(&disk, providers.clone(), OpenMode::Existing, 2).await;
    assert!(runtime.get_last_committed_sequence_number().is_err());
    assert!(runtime.logging.map.pending().is_empty());
    assert_eq!(
        providers
            .state
            .lock()
            .unwrap()
            .events
            .iter()
            .map(|(_, event)| event.as_str())
            .collect::<Vec<_>>(),
        ["initialize", "open", "complete", "recover", "abort"]
    );
    let log = disk.log();
    let scan = disk.reader(&log);
    let Recovery::Replay(plan) = scan.recover().unwrap() else {
        panic!()
    };
    assert!(plan.info().complete_checkpoint.is_none());
    assert!(matches!(
        scan.read_previous(scan.end()).unwrap().unwrap().data,
        RecordData::Begin {
            transaction_id: 13,
            ..
        }
    ));
    drop(log);
    let retry = disk.primary(OpenMode::Existing, 2).await;
    assert!(retry.runtime.get(NAME).is_ok());
    retry.close().await;
}
