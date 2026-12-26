use super::*;

const QUEUE: &str = "fabric:/jobs";

#[test]
fn queue_schema_reserves_both_store_types_atomically() -> Result<()> {
    let mut factory = ReliableStateFactory::default();
    let ints = Arc::new(Int32Serializer);
    factory.register_dictionary("Jobs/metadataStore", ints.clone(), ints.clone())?;
    assert!(factory.register_queue("Jobs", ints.clone()).is_err());
    factory.register_queue("Jobs.v2", ints.clone())?;
    assert!(factory.register_queue("Other", ints.clone()).is_err());
    assert!(factory
        .register_queue("Jobs.v2/dataStore", Arc::new(BufferSerializer))
        .is_err());
    factory.register_dictionary(
        "Jobs",
        Arc::new(Int32Serializer),
        Arc::new(BufferSerializer),
    )?;
    factory.register_dictionary("Jobs/dataStore", Arc::new(BufferSerializer), ints)?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_registration_owns_both_children_and_exposes_only_the_root() -> Result<()> {
    let (_host, manager, _) = primary(Uuid::new_v4()).await?;
    let tx = manager.create_transaction()?;
    let pending = manager
        .get_or_add_queue_in::<i32>(tx.clone(), QUEUE, immediate())
        .await?;
    assert!(manager.try_get_queue::<i32>(QUEUE)?.is_none());
    assert!(pending.enqueue(tx.clone(), 1, immediate()).await.is_err());
    tx.abort()?;
    tx.dispose()?;
    let queue = manager
        .get_or_add_queue::<i32>(QUEUE, Default::default())
        .await?;
    assert_eq!(queue.name(), QUEUE);
    assert!(manager.try_get_queue::<Vec<u8>>(QUEUE).is_err());
    assert!(manager.try_get_queue::<i32>(NAME).is_err());
    assert!(manager.try_get_dictionary::<i32, i32>(QUEUE).is_err());
    assert!(manager
        .get_or_add_queue::<Vec<u8>>(QUEUE, immediate())
        .await
        .is_err());
    let root = manager.create_enumerator()?;
    let mut names = Vec::new();
    while root.move_next()? {
        names.push(root.current()?.0);
    }
    assert_eq!(names, [QUEUE, NAME]);
    for suffix in ["dataStore", "metadataStore"] {
        let child = format!("{QUEUE}/{suffix}");
        assert!(manager.try_get_dictionary::<i64, i32>(&child).is_err());
        assert!(manager.remove(child, Default::default()).await.is_err());
    }
    manager.remove(QUEUE, Default::default()).await?;
    assert!(manager.try_get_queue::<i32>(QUEUE)?.is_none());
    for suffix in ["dataStore", "metadataStore"] {
        let child = format!("{QUEUE}/{suffix}");
        assert!(manager.try_get_dictionary::<i64, i32>(&child)?.is_none());
    }
    let replacement = manager
        .get_or_add_queue::<Vec<u8>>(QUEUE, Default::default())
        .await?;
    let tx = manager.create_transaction()?;
    assert!(queue.enqueue(tx.clone(), 7, immediate()).await.is_err());
    assert_eq!(
        replacement.try_dequeue(tx.clone(), immediate()).await?,
        None
    );
    tx.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_fifo_and_dictionary_writes_commit_and_abort_together() -> Result<()> {
    let (_host, manager, numbers) = primary(Uuid::new_v4()).await?;
    let tx = manager.create_transaction()?;
    let queue = manager
        .get_or_add_queue_in::<i32>(tx.clone(), QUEUE, immediate())
        .await?;
    tx.commit().await?;
    tx.dispose()?;
    let tx = manager.create_transaction()?;
    assert_eq!(queue.try_dequeue(tx.clone(), immediate()).await?, None);
    queue.enqueue(tx.clone(), 42, immediate()).await?;
    queue.enqueue(tx.clone(), 11, immediate()).await?;
    assert_eq!(
        queue
            .try_peek(tx.clone(), LockMode::Default, immediate())
            .await?,
        Some(42)
    );
    assert_eq!(
        queue.get_count(tx.clone(), Cancellation::default()).await?,
        2
    );
    let mut cursor = queue.create_enumerator(tx.clone()).await?;
    let mut values = Vec::new();
    while cursor.move_next(Cancellation::default()).await? {
        values.push(*cursor.current()?);
    }
    assert_eq!(values, [42, 11]);
    numbers.add(tx.clone(), 0, 1, immediate()).await?;
    tx.commit().await?;
    tx.dispose()?;

    let again = manager.try_get_queue::<i32>(QUEUE)?.unwrap();
    let tx = manager.create_transaction()?;
    assert_eq!(again.try_dequeue(tx.clone(), immediate()).await?, Some(42));
    assert_eq!(
        queue
            .try_peek(tx.clone(), LockMode::Update, immediate())
            .await?,
        Some(11)
    );
    queue.enqueue(tx.clone(), 8, immediate()).await?;
    numbers.set(tx.clone(), 0, 2, immediate()).await?;
    tx.abort()?;
    tx.dispose()?;

    let tx = manager.create_transaction()?;
    assert_eq!(
        numbers
            .try_get_value(tx.clone(), &0, LockMode::Default, Default::default())
            .await?,
        Some(1)
    );
    for value in [Some(42), Some(11), None] {
        assert_eq!(
            queue.try_dequeue(tx.clone(), Default::default()).await?,
            value
        );
    }
    tx.commit().await?;
    tx.dispose()?;
    let tx = manager.create_transaction()?;
    queue.enqueue(tx.clone(), 3, immediate()).await?;
    assert_eq!(queue.try_dequeue(tx.clone(), immediate()).await?, Some(3));
    tx.commit().await?;
    tx.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copied_queue_binds_both_stores_and_reads_from_the_advanced_head() -> Result<()> {
    let partition = Uuid::new_v4();
    let (primary, manager, _) = primary(partition).await?;
    let name = ReliableStateManager::uri_for_name("jobs/active")?;
    let queue = manager
        .get_or_add_queue::<Vec<u8>>(&name, Default::default())
        .await?;
    let tx = manager.create_transaction()?;
    for value in [1, 3, 2] {
        queue
            .enqueue(tx.clone(), vec![value], Default::default())
            .await?;
    }
    tx.commit().await?;
    tx.dispose()?;
    let tx = manager.create_transaction()?;
    assert_eq!(
        queue.try_dequeue(tx.clone(), immediate()).await?,
        Some(vec![1])
    );
    tx.commit().await?;
    tx.dispose()?;

    let (target, secondary) = replica(partition, 2, ReplicaRole::IdleSecondary).await;
    build_secondary(&primary, &target).await?;
    let queue = secondary.try_get_queue::<Vec<u8>>(&name)?.unwrap();
    let tx = secondary.create_transaction()?;
    assert_eq!(
        queue
            .try_peek(tx.clone(), LockMode::Update, immediate())
            .await?,
        Some(vec![3])
    );
    assert_eq!(
        queue.get_count(tx.clone(), Cancellation::default()).await?,
        2
    );
    assert_eq!(
        queue
            .try_dequeue(tx.clone(), immediate())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotPrimary
    );
    tx.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_an_in_flight_queue_write_prevents_commit() -> Result<()> {
    let (_host, manager, _) = primary(Uuid::new_v4()).await?;
    let queue = manager
        .get_or_add_queue::<i32>(QUEUE, Default::default())
        .await?;
    let reader = manager.create_transaction()?;
    assert_eq!(
        queue
            .try_peek(reader.clone(), LockMode::Default, immediate())
            .await?,
        None
    );
    // The empty Peek holds a shared lock on the first data row, not the tail.
    let writer = manager.create_transaction()?;
    tokio::select! {
        biased;
        result = queue.enqueue(writer.clone(), 7, Default::default()) => panic!("expected a blocked write: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    reader.dispose()?;
    assert!(writer.commit().await.is_err());
    writer.dispose()?;
    let retry = manager.create_transaction()?;
    queue.enqueue(retry.clone(), 8, immediate()).await?;
    assert_eq!(
        queue.try_dequeue(retry.clone(), immediate()).await?,
        Some(8)
    );
    retry.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_peek_blocks_the_head_update_without_losing_the_item() -> Result<()> {
    let (_host, manager, _) = primary(Uuid::new_v4()).await?;
    let queue = manager
        .get_or_add_queue::<i32>(QUEUE, Default::default())
        .await?;
    let tx = manager.create_transaction()?;
    queue.enqueue(tx.clone(), 5, immediate()).await?;
    tx.commit().await?;
    tx.dispose()?;
    let reader = manager.create_transaction()?;
    assert_eq!(
        queue
            .try_peek(reader.clone(), LockMode::Update, immediate())
            .await?,
        Some(5)
    );
    let writer = manager.create_transaction()?;
    assert_eq!(
        queue
            .try_dequeue(writer.clone(), immediate())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    let canceled = immediate();
    canceled.cancellation.cancel();
    assert_eq!(
        queue
            .enqueue(writer.clone(), 6, canceled)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Canceled
    );
    reader.dispose()?;
    assert_eq!(
        queue.try_dequeue(writer.clone(), immediate()).await?,
        Some(5)
    );
    writer.commit().await?;
    writer.dispose()
}
