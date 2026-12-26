use super::*;
use fube_rc::ReliableConcurrentQueue;

const TASKS: &str = "fabric:/tasks";
type Tasks = ReliableConcurrentQueue<Vec<u8>>;

async fn push(manager: &ReliableStateManager, tasks: &Tasks, value: u8) -> Result<()> {
    let tx = manager.create_transaction()?;
    tasks
        .enqueue(tx.clone(), vec![value; PAYLOAD], Default::default())
        .await?;
    tx.commit().await?;
    tx.dispose()
}

async fn pop(manager: &ReliableStateManager, tasks: &Tasks, expected: u8) -> Result<()> {
    let tx = manager.create_transaction()?;
    let item = tasks.try_dequeue(tx.clone(), Default::default()).await?;
    assert!(
        item == Some(vec![expected; PAYLOAD]),
        "expected item {expected}"
    );
    tx.commit().await?;
    tx.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_retains_reserved_items_but_not_uncommitted_enqueues() -> Result<()> {
    const CHILD: &str = "FUBE_RC_CONCURRENT_PARTITION";
    if let Ok(partition) = env::var(CHILD) {
        let partition = Uuid::parse_str(&partition).unwrap();
        let work = env::temp_dir().join("work");
        let (_host, manager) = persisted_primary(partition, &work, 1).await?;
        let registry = work.join(format!("{}_1/StateManager.cpt", partition.simple()));
        let empty = fs::metadata(&registry)?.len();
        let tasks = manager
            .get_or_add_concurrent_queue::<Vec<u8>>(TASKS, Default::default())
            .await?;
        push(&manager, &tasks, 1).await?;
        let pending = manager.create_transaction()?;
        assert!(tasks.try_dequeue(pending.clone(), immediate()).await? == Some(vec![1; PAYLOAD]));
        tasks
            .enqueue(pending.clone(), vec![99], immediate())
            .await?;
        for value in 2..=6 {
            push(&manager, &tasks, value).await?;
        }
        wait_for_checkpoint(&registry, empty).await;
        let checkpoint = fs::read(&registry)?;
        pop(&manager, &tasks, 2).await?;
        assert_eq!(fs::read(registry)?, checkpoint);
        std::process::exit(73);
    }
    let scratch = Scratch::new()?;
    let work = scratch.folder("work")?;
    let partition = Uuid::new_v4();
    let output = Command::new(env::current_exe()?)
        .args(["--exact", "persistence::concurrent_queue::checkpoint_retains_reserved_items_but_not_uncommitted_enqueues"])
        .env(CHILD, partition.to_string())
        .env("TMPDIR", &scratch.0)
        .output()?;
    assert_eq!(output.status.code(), Some(73), "{output:?}");
    let (host, manager) = persisted_primary(partition, &work, 2).await?;
    let tasks = manager.try_get_concurrent_queue::<Vec<u8>>(TASKS)?.unwrap();
    assert_eq!(tasks.count()?, 5);
    push(&manager, &tasks, 7).await?;
    for expected in [1, 3, 4, 5, 6, 7] {
        pop(&manager, &tasks, expected).await?;
    }
    assert_eq!(tasks.count()?, 0);
    host.drop_replica().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_queue_restores_builds_and_replicates_by_item_id() -> Result<()> {
    let scratch = Scratch::new()?;
    let partition = Uuid::new_v4();
    let work = scratch.folder("work")?;
    let (host, manager) = persisted_primary(partition, &work, 1).await?;
    let registry = work.join(format!("{}_1/StateManager.cpt", partition.simple()));
    let empty = fs::metadata(&registry)?.len();
    let tasks = manager
        .get_or_add_concurrent_queue::<Vec<u8>>(TASKS, Default::default())
        .await?;
    for value in 1..=6 {
        push(&manager, &tasks, value).await?;
    }
    wait_for_checkpoint(&registry, empty).await;
    let chain = scratch.folder("chain")?;
    let upload = Arc::new(backup::Upload(chain.clone()));
    manager.backup(upload.clone()).await?;
    pop(&manager, &tasks, 1).await?;
    manager
        .backup_with_options(upload, BackupOption::Incremental, Default::default())
        .await?;
    host.drop_replica().await?;

    let partition = Uuid::new_v4();
    let (primary, opened) = persisted_replica(
        partition,
        &scratch.folder("primary")?,
        1,
        ReplicaRole::Primary,
    )
    .await?;
    backup::restore(&primary, &opened, chain, RestorePolicy::Safe).await?;
    let manager = opened.manager.get().unwrap();
    let tasks = manager.try_get_concurrent_queue::<Vec<u8>>(TASKS)?.unwrap();
    assert_eq!(tasks.count()?, 5);
    let (secondary, peer, initial) =
        join_secondary(partition, &primary, &scratch.folder("secondary")?).await?;
    let reader = peer.manager.get().unwrap();
    let replica = reader.try_get_concurrent_queue::<Vec<u8>>(TASKS)?.unwrap();
    assert_eq!(replica.count()?, 5);
    let tx = reader.create_transaction()?;
    assert_eq!(
        replica
            .try_dequeue(tx.clone(), immediate())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotPrimary
    );
    tx.dispose()?;
    let pending = manager.create_transaction()?;
    assert!(tasks.try_dequeue(pending.clone(), immediate()).await? == Some(vec![2; PAYLOAD]));
    pop(manager, &tasks, 3).await?;
    pending.dispose()?;
    wait_for_count(&replica, 4).await?;
    swap_primary(&primary, &opened, &secondary, &peer, initial).await?;
    push(reader, &replica, 7).await?;
    for value in [2, 4, 5, 6, 7] {
        pop(reader, &replica, value).await?;
    }
    wait_for_count(&tasks, 0).await?;
    secondary.drop_replica().await?;
    primary.drop_replica().await
}

async fn wait_for_count(queue: &Tasks, count: usize) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        while queue.count()? != count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    })
    .await
    .expect("replica did not apply out-of-order removals")
}
