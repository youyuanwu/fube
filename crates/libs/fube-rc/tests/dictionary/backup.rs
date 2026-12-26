use super::*;
use fube_rc::{BackupInfo, BackupOption, IBackupCallbackHandler, RestorePolicy};
use tokio::{sync::Notify, time::timeout};

const LIMIT: Duration = Duration::from_secs(10);

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Result<Self> {
        let path = env::temp_dir().join(format!("rc-backup-{}", Uuid::new_v4()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }

    fn folder(&self, name: &str) -> Result<PathBuf> {
        let path = self.0.join(name);
        fs::create_dir(&path)?;
        Ok(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Upload(PathBuf);

impl IBackupCallbackHandler for Upload {
    fn upload_backup(&self, info: BackupInfo, _: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async move {
            fs::rename(info.directory, self.0.join(info.backup_id.to_string()))?;
            Ok(true)
        })
    }
}

async fn write_pair(manager: &ReliableStateManager, value: u8) -> Result<i64> {
    let numbers = manager.try_get_dictionary::<i32, i32>(NAME)?.unwrap();
    let buffers = manager
        .try_get_dictionary::<i32, Vec<u8>>(BUFFERS)?
        .unwrap();
    let tx = manager.create_transaction()?;
    numbers
        .set(tx.clone(), 1, value.into(), Default::default())
        .await?;
    buffers
        .set(tx.clone(), 1, vec![value], Default::default())
        .await?;
    tx.commit().await?;
    tx.dispose()?;
    Ok(tx.get_commit_sequence_number())
}

async fn restore(
    host: &Host,
    opened: &Opened,
    chain: PathBuf,
    policy: RestorePolicy,
) -> Result<()> {
    *opened.restore.lock().unwrap() = Some((chain, policy));
    let control = opened.control.get().unwrap();
    assert!(
        timeout(LIMIT, control.on_data_loss(Cancellation::default()))
            .await
            .expect("data loss did not complete")?
    );
    host.configure(membership(1)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_dictionary_chain_then_build_and_replicate() -> Result<()> {
    let scratch = Scratch::new()?;
    let partition = Uuid::new_v4();
    let work = scratch.folder("source")?;
    let (source, manager) = persisted_primary(partition, &work, 1).await?;
    seed(
        &manager,
        &work.join(format!("{}_1/StateManager.cpt", partition.simple())),
    )
    .await?;
    let chain = scratch.folder("chain")?;
    let upload = Arc::new(Upload(chain.clone()));
    let full = manager.backup(upload.clone()).await?;
    assert_eq!(full.option, BackupOption::Full);
    let commit = write_pair(&manager, 81).await?;
    let tip = manager
        .backup_with_options(upload, BackupOption::Incremental, Default::default())
        .await?;
    assert_eq!(tip.parent_backup_id, full.backup_id);
    assert!(full.version.lsn < commit && commit <= tip.version.lsn);
    source.drop_replica().await?;

    let partition = Uuid::new_v4();
    let (primary, opened) = persisted_replica(
        partition,
        &scratch.folder("primary")?,
        1,
        ReplicaRole::Primary,
    )
    .await?;
    let manager = opened.manager.get().unwrap();
    assert!(manager.restore(chain.clone()).await.is_err());
    restore(&primary, &opened, chain, RestorePolicy::Safe).await?;
    verify_seed(manager, 81).await?;

    let (secondary, peer) = persisted_replica(
        partition,
        &scratch.folder("secondary")?,
        1,
        ReplicaRole::IdleSecondary,
    )
    .await?;
    let mut descriptor = build_secondary(&primary, &secondary).await?;
    let control = peer.control.get().unwrap();
    descriptor.progress = ReplicationProgress {
        first: control.get_catch_up_capability()?,
        last: control.get_current_progress()?,
    };
    let mut next = membership(1);
    next.epoch.configuration_number += 1;
    next.replicas.push(descriptor);
    next.write_quorum = 2;
    primary.catch_up(next.clone(), membership(1)).await?;
    primary.configure(next).await?;
    let reader = peer.manager.get().unwrap();
    verify_seed(reader, 81).await?;
    assert!(write_pair(manager, 92).await? > tip.version.lsn);
    timeout(LIMIT, async {
        let numbers = reader.try_get_dictionary::<i32, i32>(NAME)?.unwrap();
        loop {
            let tx = reader.create_transaction()?;
            let value = numbers
                .try_get_value(tx.clone(), &1, LockMode::Default, Default::default())
                .await?;
            tx.dispose()?;
            if value == Some(92) {
                return Ok::<_, Error>(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("secondary did not apply the new transaction")?;
    verify_seed(reader, 92).await?;
    primary.drop_replica().await?;
    secondary.drop_replica().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn force_restores_replaced_dictionary_types() -> Result<()> {
    let scratch = Scratch::new()?;
    let partition = Uuid::new_v4();
    let work = scratch.folder("primary")?;
    let (host, opened) = persisted_replica(partition, &work, 1, ReplicaRole::Primary).await?;
    let manager = opened.manager.get().unwrap();
    seed(
        manager,
        &work.join(format!("{}_1/StateManager.cpt", partition.simple())),
    )
    .await?;
    let folder = scratch.folder("full")?;
    manager.backup(Arc::new(Upload(folder.clone()))).await?;
    replace(manager).await?;
    restore(&host, &opened, folder, RestorePolicy::Force).await?;
    verify_seed(manager, 77).await?;
    host.drop_replica().await
}

#[derive(Default)]
struct PendingUpload {
    entered: Notify,
    release: Notify,
    decision: Mutex<Option<Result<bool>>>,
}

impl PendingUpload {
    async fn wait(&self) {
        timeout(LIMIT, self.entered.notified())
            .await
            .expect("upload not called");
    }

    fn finish(&self, decision: Result<bool>) {
        *self.decision.lock().unwrap() = Some(decision);
        self.release.notify_one();
    }
}

impl IBackupCallbackHandler for PendingUpload {
    fn upload_backup(&self, _: BackupInfo, _: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release.notified().await;
            self.decision.lock().unwrap().take().unwrap()
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_or_canceled_upload_never_becomes_an_incremental_parent() -> Result<()> {
    let scratch = Scratch::new()?;
    let (host, manager) = persisted_primary(Uuid::new_v4(), &scratch.folder("work")?, 1).await?;
    let upload = Arc::new(PendingUpload::default());
    let options = OperationOptions::default();
    let cancel = options.cancellation.clone();
    let backup = manager.backup_with_options(upload.clone(), BackupOption::Full, options);
    upload.wait().await;
    let busy = timeout(
        LIMIT,
        manager.backup_with_options(upload.clone(), BackupOption::Full, immediate()),
    )
    .await
    .expect("overlapping backup ignored its timeout")
    .unwrap_err();
    assert_eq!(busy.native_result_code() as u32, 0x80071c38); // BackupInProgress
    cancel.cancel();
    upload.finish(Ok(true));
    assert_eq!(
        backup.await.unwrap_err().native_result_code() as u32,
        0x80004004
    );

    let rejected = manager.backup(upload.clone());
    upload.wait().await;
    upload.finish(Ok(false));
    assert_eq!(
        rejected.await.unwrap_err().native_result_code() as u32,
        0x80071bfd
    );
    let failed = manager.backup(upload.clone());
    upload.wait().await;
    upload.finish(Err(Error::InvalidInput("upload failed")));
    assert!(matches!(
        failed.await,
        Err(Error::InvalidInput("upload failed"))
    ));
    let missing = manager
        .backup_with_options(
            Arc::new(Upload(scratch.folder("unexpected")?)),
            BackupOption::Incremental,
            Default::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(missing.native_result_code() as u32, 0x80071c37); // MissingFullBackup
    host.drop_replica().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demotion_drains_upload_even_when_the_backup_future_is_dropped() -> Result<()> {
    let scratch = Scratch::new()?;
    let (host, manager) = persisted_primary(Uuid::new_v4(), &scratch.folder("work")?, 1).await?;
    let upload = Arc::new(PendingUpload::default());
    drop(manager.backup(upload.clone()));
    upload.wait().await;
    let mut demote = host.begin_role(ReplicaRole::ActiveSecondary).await;
    timeout(LIMIT, async {
        while let Ok(tx) = manager.create_transaction() {
            tx.dispose().unwrap();
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("demotion did not fence transactions");
    assert!(matches!(
        demote.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    upload.finish(Ok(true));
    timeout(LIMIT, demote)
        .await
        .expect("demotion did not drain")
        .unwrap()?;
    host.drop_replica().await
}
