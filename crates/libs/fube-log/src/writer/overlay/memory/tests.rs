use super::*;
use std::{thread, time::Instant};

fn wait_for(pool: &WriteBufferPool, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while pool.state.lock().unwrap().waiters.len() != count {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn smaller_allocations_cannot_pass_the_head_of_the_queue() {
    let pool = Arc::new(
        WriteBufferPool::new(MemoryThrottleLimits {
            write_buffer_memory_pool_min: Some(16 << 20),
            allocation_timeout_in_ms: 5000,
            ..Default::default()
        })
        .unwrap(),
    );
    let _base = pool.reserve(14 << 20).unwrap();
    let extra = pool.reserve(1 << 20).unwrap();
    let request = |bytes| {
        let pool = pool.clone();
        thread::spawn(move || pool.reserve(bytes).unwrap())
    };
    let large = request(2 << 20);
    wait_for(&pool, 1);
    let small = request(1);
    wait_for(&pool, 2);
    drop(extra);
    let granted = large.join().unwrap();
    assert!(!small.is_finished());
    drop(granted);
    let _last = small.join().unwrap();
    let usage = pool.query_memory_throttle_usage();
    assert_eq!(usage.current_allocations, (14 << 20) + EXTENT as u64);
    assert!(!usage.is_under_memory_pressure);
}

#[test]
fn stream_growth_wakes_a_waiter_and_only_the_contributing_stream_shrinks_the_pool() {
    let pool = Arc::new(
        WriteBufferPool::new(MemoryThrottleLimits {
            write_buffer_memory_pool_min: Some(16 << 20),
            write_buffer_memory_pool_max: Some(17 << 20),
            allocation_timeout_in_ms: 5000,
            ..Default::default()
        })
        .unwrap(),
    );
    let _base = pool.reserve(16 << 20).unwrap();
    let waiting = pool.clone();
    let waiter = thread::spawn(move || waiting.reserve(1 << 20).unwrap());
    wait_for(&pool, 1);
    let first = pool.open();
    let extra = waiter.join().unwrap();
    let second = pool.open();
    assert_eq!(
        pool.query_memory_throttle_usage().total_allocation_limit,
        Some(17 << 20)
    );
    drop(first);
    let usage = pool.query_memory_throttle_usage();
    assert_eq!(usage.current_allocations, 17 << 20);
    assert_eq!(usage.total_allocation_limit, Some(16 << 20));
    assert!(matches!(pool.reserve((16 << 20) + 1), Err(e) if e.kind() == ErrorKind::InvalidInput));
    drop(second);
    drop(extra);
    assert_eq!(
        pool.query_memory_throttle_usage().total_allocation_limit,
        Some(16 << 20)
    );
}
