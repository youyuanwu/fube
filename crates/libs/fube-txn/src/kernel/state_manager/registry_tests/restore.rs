use super::*;

struct Handler {
    replica: Weak<TransactionalReplicator>,
    folder: PathBuf,
    policy: RestorePolicy,
    outcome: Completion<()>,
    drop_observer: bool,
}

impl IDataLossHandler for Handler {
    fn data_loss(&self, cancel: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async move {
            let replica = self.replica.upgrade().unwrap();
            let work = match self.policy {
                RestorePolicy::Safe => replica.restore(self.folder.clone()),
                policy => replica.restore_with_options(self.folder.clone(), policy, None, cancel),
            };
            if self.drop_observer {
                drop(work);
                return Ok(true);
            }
            let result = work.await;
            self.outcome.complete(result.clone());
            // A rejected Safe restore is a handled, unchanged data-loss callback.
            Ok(result.is_ok())
        })
    }
}

fn handler(f: &Fixture, folder: &Path, policy: RestorePolicy, drop_observer: bool) -> Arc<Handler> {
    let handler = Arc::new(Handler {
        replica: Arc::downgrade(&f.runtime),
        folder: folder.to_owned(),
        policy,
        outcome: Completion::new(),
        drop_observer,
    });
    f.providers.state.lock().unwrap().data_loss = Some(handler.clone());
    handler
}

async fn loss(f: &Fixture) -> Result<bool> {
    tokio::time::timeout(
        Duration::from_secs(10),
        f.runtime.composite().on_data_loss(Cancellation::default()),
    )
    .await
    .expect("OnDataLoss did not drain")
}

async fn configure(f: &Fixture, generation: i64) {
    f.host
        .configure(NativeReplicaSetConfiguration {
            epoch: epoch(generation),
            write_quorum: 1,
            replicas: vec![],
            local_member: true,
        })
        .await
        .unwrap();
    f.runtime.runtime_lower().group_idle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_restore_requires_data_loss_and_force_only_bypasses_the_safe_comparison() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    let owner = &f.runtime;
    owner.runtime_lower().group_idle().await;
    let folder = disk.folder.join("uploaded");
    let full = save(owner, &folder, BackupOption::Full).await;
    let outside = owner
        .restore_with_options(
            folder.clone(),
            RestorePolicy::Force,
            None,
            Cancellation::default(),
        )
        .await;
    assert!(Status::InvalidOperation.matches(&outside.unwrap_err()));
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    let later = write_padded_point(owner, &point, 33, 1).await;
    owner.runtime_lower().group_idle().await;
    assert!(later > full.version.lsn);
    let safe = handler(&f, &folder, RestorePolicy::Safe, false);
    assert!(!loss(&f).await.unwrap());
    assert!(
        Status::InvalidParameter.matches(safe.outcome.wait().await.as_ref().as_ref().unwrap_err())
    );
    assert!(folder.join("sm/backup.chkpt").is_file());
    assert_eq!(point.versions(33).len(), 1);
    assert!(!disk.token().exists());
    f.close().await;
    let f = disk.primary(OpenMode::Existing, 3).await;
    let owner = &f.runtime;
    owner.runtime_lower().group_idle().await;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    let force = handler(&f, &folder, RestorePolicy::Force, false);
    let changed = loss(&f).await;
    force.outcome.wait().await.as_ref().clone().unwrap();
    assert!(changed.unwrap());
    assert!(!disk.token().exists());
    assert!(!folder.join("sm/backup.chkpt").exists());
    assert!(owner.restore(folder.clone()).await.is_err());
    configure(&f, 3).await;
    let restored = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    assert!(!Arc::ptr_eq(&point, &restored));
    assert!(restored.versions(33).is_empty());
    assert_eq!(restored.versions(6).len(), 1);
    assert_eq!(owner.get_role(), ReplicaRole::Primary);
    assert_eq!(owner.get_current_epoch().unwrap(), epoch(3));
    let context = owner.copy_context().unwrap();
    let current = context.vector.last().unwrap();
    assert_eq!((current.epoch, current.lsn), (epoch(3), full.version.lsn));
    assert!(owner.logging.records().iter().any(|a| matches!(
        a.node.record().kind,
        RecordKind::Information(InformationEvent::RestoredFromBackup)
    )));
    let next = write_padded_point(owner, &restored, 34, 1).await;
    assert!(next > full.version.lsn);
    f.close().await;

    let f = disk.primary(OpenMode::Existing, 4).await;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    assert!(point.versions(33).is_empty());
    assert_eq!(point.versions(34)[0].commit, next);
    assert_eq!(point.versions(6).len(), 1);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_restore_safe_incremental_drains_dropped_observer_before_v1_reset() {
    let source = Disk::interrupted(Uuid::new_v4());
    let f = source.primary(OpenMode::Existing, 2).await;
    f.runtime.runtime_lower().group_idle().await;
    let folder = source.folder.join("uploaded");
    fs::create_dir(&folder).unwrap();
    save(&f.runtime, &folder.join("first"), BackupOption::Full).await;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    let commit = write_padded_point(&f.runtime, &point, 32, 100).await;
    let tip = save(&f.runtime, &folder.join("last"), BackupOption::Incremental).await;
    f.close().await;

    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 2).await;
    f.runtime.runtime_lower().group_idle().await;
    handler(&f, &folder, RestorePolicy::Safe, true);
    assert!(loss(&f).await.unwrap());
    assert!(!disk.token().exists());
    configure(&f, 2).await;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    assert_eq!(point.versions(32)[0].commit, commit);
    assert!(write_padded_point(&f.runtime, &point, 33, 1).await > tip.version.lsn);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_restore_rejects_volatile_busy_and_corrupt_inputs_before_creating_a_token() {
    let volatile = Fixture::start().await;
    assert!(Status::NotImplemented
        .matches(&volatile.runtime.restore(PathBuf::new()).await.unwrap_err()));
    volatile.close().await;

    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New, 1).await;
    f.runtime.runtime_lower().group_idle().await;
    let folder = disk.folder.join("uploaded");
    save(&f.runtime, &folder, BackupOption::Full).await;
    let tx = f.runtime.create_transaction().unwrap();
    let busy = handler(&f, &folder, RestorePolicy::Force, false);
    assert!(!loss(&f).await.unwrap());
    assert!(
        Status::InvalidOperation.matches(busy.outcome.wait().await.as_ref().as_ref().unwrap_err())
    );
    tx.dispose().unwrap();
    drop(tx);
    assert!(!disk.token().exists());
    let version = f.runtime.register().await.unwrap();
    let busy = handler(&f, &folder, RestorePolicy::Force, false);
    assert!(!loss(&f).await.unwrap());
    assert!(
        Status::InvalidOperation.matches(busy.outcome.wait().await.as_ref().as_ref().unwrap_err())
    );
    f.runtime.unregister(version).unwrap();
    assert!(!disk.token().exists());
    fs::write(folder.join("lr/backup.log"), b"bad").unwrap();
    handler(&f, &folder, RestorePolicy::Force, false);
    assert!(!loss(&f).await.unwrap());
    assert!(!disk.token().exists());
    assert!(f.runtime.get_is_readable());
    assert!(folder.join("sm/backup.chkpt").exists());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_restore_replay_failure_stays_fenced_and_discards_both_histories() {
    use crate::storage::backup::{write_log, LogRange, RecordBody};
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing, 2).await;
    f.runtime.runtime_lower().group_idle().await;
    let folder = disk.folder.join("uploaded");
    save(&f.runtime, &folder, BackupOption::Full).await;
    let reader = LogReader::open(&folder, BackupOption::Full).unwrap();
    fs::rename(folder.join("lr"), disk.folder.join("original")).unwrap();
    // Valid file framing, invalid provider payload: recovery fails after
    // the old writer and provider objects have already been retired.
    let damaged = reader.map(|record| {
        let mut record = record?;
        if let RecordBody::Logical(RecordData::Begin {
            transaction_id: 13,
            operation,
            ..
        }) = &mut record.data
        {
            operation.redo = None;
        }
        Ok(record)
    });
    write_log(&folder, LogRange::Full, damaged).unwrap();
    discover(&folder).unwrap();
    let restore = handler(&f, &folder, RestorePolicy::Force, false);
    assert!(loss(&f).await.is_err());
    assert!(matches!(
        restore.outcome.wait().await.as_ref(),
        Err(Error::InvalidInput("point fixture requires redo data"))
    ));
    assert!(disk.token().is_file());
    assert!(f.runtime.create_transaction().is_err());
    assert!(f.runtime.copy_context().is_err());
    assert!(!f.runtime.get_is_readable());
    tokio::time::timeout(Duration::from_secs(5), f.close())
        .await
        .unwrap();
    let f = disk.primary(OpenMode::Existing, 3).await;
    assert!(!disk.token().exists());
    assert!(f.runtime.state_manager.rows().is_empty());
    assert!(!disk.alias("Copy").exists());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_exit_during_replica_restore() {
    const CHILD: &str = "FUBE_TXN_RESTORE_STAGE";
    if std::env::var_os(CHILD).is_some() {
        let id = Uuid::parse_str(&std::env::var("FUBE_TXN_RESTORE_ID").unwrap()).unwrap();
        let disk = std::mem::ManuallyDrop::new(Disk::paths(id));
        let f = disk.primary(OpenMode::Existing, 2).await;
        f.runtime.runtime_lower().group_idle().await;
        let folder = disk.folder.join("uploaded");
        save(&f.runtime, &folder, BackupOption::Full).await;
        handler(&f, &folder, RestorePolicy::Force, false);
        f.runtime
            .logging
            .operations
            .backups
            .restore_probe
            .set(|stage| {
                if std::env::var(CHILD).unwrap() == stage {
                    std::process::exit(73);
                }
            })
            .unwrap();
        panic!("missed restore stage: {:?}", loss(&f).await);
    }
    for stage in [
        "token",
        "providers-removed",
        "registry-removed",
        "registry-installed",
        "providers-restored",
        "rebuilt",
        "published",
        "restored-marker",
        "primary",
    ] {
        let disk = Disk::interrupted(Uuid::new_v4());
        let sibling = disk.folder.join(format!("{}_2", disk.partition.simple()));
        fs::create_dir(&sibling).unwrap();
        fs::write(sibling.join("marker"), b"keep").unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "kernel::state_manager::registry::tests::durable::restore_chain::restore::process_exit_during_replica_restore"])
            .env(CHILD, stage)
            .env("FUBE_TXN_RESTORE_ID", disk.partition.to_string())
            .output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(73),
            "{stage}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(disk.token().is_file(), "{stage}");
        let f = disk.primary(OpenMode::Existing, 3).await;
        f.runtime.runtime_lower().group_idle().await;
        assert!(!disk.token().exists(), "{stage}");
        assert!(f.runtime.state_manager.rows().is_empty(), "{stage}");
        assert!(!disk.state().join("7").exists(), "{stage}");
        assert!(!disk.alias("Copy").exists() && !disk.alias("Backup").exists());
        assert_eq!(fs::read(sibling.join("marker")).unwrap(), b"keep");
        f.close().await;
    }
}
