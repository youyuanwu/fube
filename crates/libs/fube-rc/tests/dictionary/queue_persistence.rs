use super::*;
use fube_rc::ReliableQueue;
use tokio::time::timeout;

const JOBS: &str = "fabric:/jobs";
const LIMIT: Duration = Duration::from_secs(10);
type Jobs = ReliableQueue<Vec<u8>>;

fn item(id: u8) -> Vec<u8> {
    // Only the seed writes should cross the automatic checkpoint threshold.
    vec![id; if (1..=6).contains(&id) { PAYLOAD } else { 32 }]
}

async fn seed_jobs(manager: &ReliableStateManager, work: &Path, partition: Uuid) -> Result<Jobs> {
    let registry = work.join(format!("{}_1/StateManager.cpt", partition.simple()));
    let empty = fs::metadata(&registry)?.len();
    let jobs = manager
        .get_or_add_queue::<Vec<u8>>(JOBS, Default::default())
        .await?;
    let tx = manager.create_transaction()?;
    jobs.enqueue(tx.clone(), item(0), Default::default())
        .await?;
    tx.commit().await?;
    tx.dispose()?;
    for id in 1..=6 {
        let tx = manager.create_transaction()?;
        if id == 1 {
            assert_eq!(
                jobs.try_dequeue(tx.clone(), immediate()).await?,
                Some(item(0))
            );
        }
        jobs.enqueue(tx.clone(), item(id), Default::default())
            .await?;
        tx.commit().await?;
        tx.dispose()?;
    }
    wait_for_checkpoint(&registry, empty).await;
    let checkpoint = fs::read(&registry)?;
    advance(manager, &jobs, 1).await?;
    assert_eq!(
        fs::read(registry)?,
        checkpoint,
        "head and tail must replay from redo"
    );
    Ok(jobs)
}

async fn advance(manager: &ReliableStateManager, jobs: &Jobs, head: u8) -> Result<i64> {
    let tx = manager.create_transaction()?;
    let removed = jobs.try_dequeue(tx.clone(), Default::default()).await?;
    assert!(removed == Some(item(head)), "wrong dequeue at head {head}");
    jobs.enqueue(tx.clone(), item(head + 6), Default::default())
        .await?;
    timeout(LIMIT, tx.commit())
        .await
        .expect("queue commit stalled")?;
    tx.dispose()?;
    Ok(tx.get_commit_sequence_number())
}

async fn verify(manager: &ReliableStateManager, head: u8) -> Result<Jobs> {
    let jobs = manager.try_get_queue::<Vec<u8>>(JOBS)?.expect("queue root");
    let tx = timeout(LIMIT, async {
        loop {
            let tx = manager.create_transaction()?;
            let first = jobs
                .try_peek(tx.clone(), LockMode::Default, Default::default())
                .await?;
            if first.as_ref().and_then(|v| v.first()) == Some(&head) {
                return Ok::<_, Error>(tx);
            }
            tx.dispose()?;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("queue head did not converge")?;
    assert_eq!(
        jobs.get_count(tx.clone(), Cancellation::default()).await?,
        6
    );
    let mut cursor = jobs.create_enumerator(tx.clone()).await?;
    for id in head..head + 6 {
        assert!(cursor.move_next(Cancellation::default()).await?);
        assert!(*cursor.current()? == item(id), "wrong queue value at {id}");
    }
    assert!(!cursor.move_next(Cancellation::default()).await?);
    tx.dispose()?;
    Ok(jobs)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_reopens_after_exit_with_pending_writes() -> Result<()> {
    const CHILD: &str = "FUBE_RC_QUEUE_PARTITION";
    if let Ok(id) = env::var(CHILD) {
        let partition = Uuid::parse_str(&id).unwrap();
        let work = env::temp_dir().join("work");
        let (_host, manager) = persisted_primary(partition, &work, 1).await?;
        let jobs = seed_jobs(&manager, &work, partition).await?;
        let tx = manager.create_transaction()?;
        assert!(jobs.try_dequeue(tx.clone(), immediate()).await? == Some(item(2)));
        jobs.enqueue(tx.clone(), item(99), Default::default())
            .await?;
        // Seal the unfinished transaction's records behind an independent
        // commit; a missing log suffix must not explain their absence on Open.
        manager
            .get_or_add_dictionary::<i32, i32>(NAME, Default::default())
            .await?;
        std::process::exit(73);
    }
    let scratch = Scratch::new()?;
    let work = scratch.folder("work")?;
    let partition = Uuid::new_v4();
    let output = Command::new(env::current_exe()?)
        .args([
            "--exact",
            "persistence::queue::queue_reopens_after_exit_with_pending_writes",
        ])
        .env(CHILD, partition.to_string())
        .env("TMPDIR", &scratch.0)
        .output()?;
    assert_eq!(output.status.code(), Some(73), "{output:?}");

    let (host, manager) = persisted_primary(partition, &work, 2).await?;
    assert!(manager.try_get_dictionary::<i32, i32>(NAME)?.is_some());
    let jobs = verify(&manager, 2).await?;
    advance(&manager, &jobs, 2).await?;
    verify(&manager, 3).await?;
    host.drop_replica().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persisted_queue_continues_on_promoted_secondary() -> Result<()> {
    use ReplicaRole::{ActiveSecondary, Primary};
    let scratch = Scratch::new()?;
    let partition = Uuid::new_v4();
    let work = scratch.folder("primary")?;
    let (original, opened) = persisted_replica(partition, &work, 1, Primary).await?;
    let source = opened.manager.get().unwrap();
    let jobs = seed_jobs(source, &work, partition).await?;
    let (target, peer, mut initial) =
        join_secondary(partition, &original, &scratch.folder("secondary")?).await?;
    let destination = peer.manager.get().unwrap();
    let copied = verify(destination, 2).await?;
    let before = advance(source, &jobs, 2).await?;
    verify(destination, 3).await?;

    let mut old = descriptor(&original, 1, Primary)?;
    old.progress = progress(&opened)?;
    initial.replicas[0].progress = progress(&peer)?;
    let mut next = initial.clone();
    next.epoch = membership(2).epoch;
    next.replicas[0].role = Primary;
    next.replicas[0].must_catch_up = true;
    original
        .swap_primary(ActiveSecondary, next.clone(), initial.clone())
        .await?;
    initial.replicas = vec![old];
    let mut demoted = descriptor(&original, 1, ActiveSecondary)?;
    demoted.progress = progress(&opened)?;
    next.replicas = vec![demoted];
    target.swap_primary(Primary, next.clone(), initial).await?;
    target.configure(next).await?;

    let denied = source.create_transaction()?;
    assert_eq!(
        jobs.enqueue(denied.clone(), item(99), immediate())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotPrimary
    );
    denied.dispose()?;
    assert!(advance(destination, &copied, 3).await? > before);
    verify(source, 4).await?;
    verify(destination, 4).await?;
    target.drop_replica().await?;
    original.drop_replica().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_restores_incremental_head_and_tail_then_replicates() -> Result<()> {
    let scratch = Scratch::new()?;
    let partition = Uuid::new_v4();
    let work = scratch.folder("source")?;
    let (source, manager) = persisted_primary(partition, &work, 1).await?;
    let jobs = seed_jobs(&manager, &work, partition).await?;
    let chain = scratch.folder("chain")?;
    let upload = Arc::new(backup::Upload(chain.clone()));
    let full = manager.backup(upload.clone()).await?;
    let included = advance(&manager, &jobs, 2).await?;
    let tip = manager
        .backup_with_options(upload, BackupOption::Incremental, Default::default())
        .await?;
    assert_eq!(tip.parent_backup_id, full.backup_id);
    assert!(full.version.lsn < included && included <= tip.version.lsn);
    assert!(advance(&manager, &jobs, 3).await? > tip.version.lsn);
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
    let stale = manager
        .get_or_add_queue::<i32>(JOBS, Default::default())
        .await?;
    backup::restore(&primary, &opened, chain, RestorePolicy::Safe).await?;
    let tx = manager.create_transaction()?;
    assert!(stale.enqueue(tx.clone(), 99, immediate()).await.is_err());
    tx.dispose()?;
    let restored = verify(manager, 3).await?;

    let (secondary, peer, _) =
        join_secondary(partition, &primary, &scratch.folder("secondary")?).await?;
    let reader = peer.manager.get().unwrap();
    verify(reader, 3).await?;
    assert!(advance(manager, &restored, 3).await? > tip.version.lsn);
    verify(reader, 4).await?;
    primary.drop_replica().await?;
    secondary.drop_replica().await
}
