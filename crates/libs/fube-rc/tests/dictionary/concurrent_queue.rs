use super::*;

const TASKS: &str = "fabric:/tasks";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_consumers_cannot_reserve_the_same_item() -> Result<()> {
    let (_host, manager, _) = primary(Uuid::new_v4()).await?;
    let queue = manager
        .get_or_add_concurrent_queue::<i32>(TASKS, Default::default())
        .await?;
    let seed = manager.create_transaction()?;
    queue.enqueue(seed.clone(), 1, immediate()).await?;
    queue.enqueue(seed.clone(), 2, immediate()).await?;
    seed.commit().await?;
    seed.dispose()?;

    let first = manager.create_transaction()?;
    let second = manager.create_transaction()?;
    let third = manager.create_transaction()?;
    let (a, b, c) = tokio::join!(
        queue.try_dequeue(first.clone(), Default::default()),
        queue.try_dequeue(second.clone(), Default::default()),
        queue.try_dequeue(third.clone(), Default::default()),
    );
    let mut results = [a?, b?, c?];
    results.sort();
    assert_eq!(results, [None, Some(1), Some(2)]);
    for tx in [first, second, third] {
        tx.commit().await?;
        tx.dispose()?;
    }
    assert_eq!(queue.count()?, 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_queue_publishes_on_unlock_and_reserves_individual_items() -> Result<()> {
    let (_host, manager, _) = primary(Uuid::new_v4()).await?;
    let queue = manager
        .get_or_add_concurrent_queue::<i32>(TASKS, Default::default())
        .await?;
    assert!(manager.try_get_queue::<i32>(TASKS).is_err());
    assert!(manager.try_get_concurrent_queue::<Vec<u8>>(TASKS).is_err());
    let first = manager.create_transaction()?;
    queue.enqueue(first.clone(), 1, immediate()).await?;
    assert_eq!(queue.count()?, 0);
    assert_eq!(
        queue.try_dequeue(first.clone(), Default::default()).await?,
        None
    );
    let second = manager.create_transaction()?;
    queue.enqueue(second.clone(), 2, immediate()).await?;
    second.commit().await?;
    second.dispose()?;
    assert_eq!(queue.count()?, 1);
    first.commit().await?;
    first.dispose()?;

    let left = manager.create_transaction()?;
    let right = manager.create_transaction()?;
    assert_eq!(queue.try_dequeue(left.clone(), immediate()).await?, Some(2));
    assert_eq!(
        queue.try_dequeue(right.clone(), immediate()).await?,
        Some(1)
    );
    assert_eq!(queue.count()?, 0);
    right.commit().await?;
    right.dispose()?;
    left.abort()?;
    left.dispose()?;
    assert_eq!(queue.count()?, 1);
    let tx = manager.create_transaction()?;
    assert_eq!(queue.try_dequeue(tx.clone(), immediate()).await?, Some(2));
    tx.commit().await?;
    tx.dispose()?;
    assert_eq!(queue.count()?, 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_queue_disposal_cancellation_and_removal() -> Result<()> {
    let (_host, manager, _) = primary(Uuid::new_v4()).await?;
    let tx = manager.create_transaction()?;
    let queue = manager
        .get_or_add_concurrent_queue_in::<i32>(tx.clone(), TASKS, immediate())
        .await?;
    assert!(manager.try_get_concurrent_queue::<i32>(TASKS)?.is_none());
    assert!(queue.count().is_err());
    tx.commit().await?;
    tx.dispose()?;
    let tx = manager.create_transaction()?;
    queue.enqueue(tx.clone(), 9, immediate()).await?;
    tx.dispose()?;
    assert_eq!(queue.count()?, 0);
    let tx = manager.create_transaction()?;
    for item in [1, 2, 3] {
        queue.enqueue(tx.clone(), item, Default::default()).await?;
    }
    tx.commit().await?;
    tx.dispose()?;
    let tx = manager.create_transaction()?;
    let options = immediate();
    options.cancellation.cancel();
    assert_eq!(
        queue
            .try_dequeue(tx.clone(), options)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Canceled
    );
    assert_eq!(queue.try_dequeue(tx.clone(), immediate()).await?, Some(1));
    assert_eq!(queue.try_dequeue(tx.clone(), immediate()).await?, Some(2));
    tx.dispose()?;
    let tx = manager.create_transaction()?;
    // Each aborted reservation is returned to the head in disposal order.
    for item in [2, 1, 3] {
        assert_eq!(
            queue.try_dequeue(tx.clone(), immediate()).await?,
            Some(item)
        );
    }
    tx.dispose()?;
    let removing = manager.create_transaction()?;
    manager
        .remove_in(removing.clone(), TASKS, Default::default())
        .await?;
    let blocked = manager.create_transaction()?;
    assert_eq!(
        queue
            .enqueue(blocked.clone(), 5, immediate())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    let options = OperationOptions::default();
    let cancel = options.cancellation.clone();
    let (dequeue, ()) = tokio::join!(
        biased;
        queue.try_dequeue(blocked.clone(), options),
        async { cancel.cancel() },
    );
    assert_eq!(dequeue.unwrap_err().kind(), ErrorKind::Canceled);
    blocked.dispose()?;
    removing.dispose()?;
    assert_eq!(queue.count()?, 3);
    manager.remove(TASKS, Default::default()).await?;
    assert!(queue.count().is_err());
    Ok(())
}
