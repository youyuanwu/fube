use super::*;
use crate::{
    tests::TempFile, Geometry, LogicalLogWriter, MemoryThrottleLimits, RvdContainer,
    WriteBufferPool,
};
use std::{path::Path, process::Command, time::Duration};

const SHARED: Uuid = Uuid::from_u128(1);
const TARGET: Uuid = Uuid::from_u128(2);
const STREAM: Uuid = Uuid::from_u128(3);
const SIZE: u64 = 1 << 20;
const GEOMETRY: Geometry = Geometry {
    max_streams: 3,
    max_record_size: 65536,
    max_queued_write_depth: 65536,
};

fn create(source: &Path, target: &Path) -> (SharedLog, LogicalLogWriter<'static>) {
    create_with_pool(source, target, None)
}

fn create_with_pool(
    source: &Path,
    target: &Path,
    pool: Option<&Arc<WriteBufferPool>>,
) -> (SharedLog, LogicalLogWriter<'static>) {
    let mut log = SharedLog::create_sparse(source, SHARED, SIZE, GEOMETRY).unwrap();
    if let Some(pool) = pool {
        log.set_write_buffer_pool(pool.clone()).unwrap();
    }
    let dedicated = RvdWriter::create_sparse(target, TARGET, "KTL", SIZE, GEOMETRY).unwrap();
    let stream = log.create_logical_stream(STREAM, dedicated).unwrap();
    (log, stream)
}

fn mark(stream: &mut LogicalLogWriter<'_>, bytes: &[u8]) {
    stream.append(bytes).unwrap();
    stream.flush_with_marker().unwrap();
}

fn pause<T: Send + 'static>(worker: &Worker<T>) -> mpsc::Sender<()> {
    let (release, wait) = mpsc::channel();
    worker
        .submit(move |_| {
            let _ = wait.recv_timeout(Duration::from_secs(10));
        })
        .unwrap();
    release
}

fn wait_for_queue(log: &SharedLog, count: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while log.waiting_writes() != count {
        assert!(
            std::time::Instant::now() < deadline,
            "expected {count} queued writes"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn allocator_pressure_flushes_a_different_container_before_staging_the_waiter() {
    let pool = Arc::new(
        WriteBufferPool::new(MemoryThrottleLimits {
            write_buffer_memory_pool_min: Some(16 << 20),
            write_buffer_memory_pool_per_stream: 0,
            periodic_timer_interval_in_sec: 1,
            allocation_timeout_in_ms: 5000,
            ..Default::default()
        })
        .unwrap(),
    );
    let a = TempFile::new();
    let b = TempFile::new();
    let c = TempFile::new();
    let d = TempFile::new();
    let (log, mut first) = create_with_pool(&a.0, &b.0, Some(&pool));
    let (other, mut second) = create_with_pool(&c.0, &d.0, Some(&pool));
    mark(&mut first, b"first");
    mark(&mut second, b"second");
    second.drain().unwrap();
    mark(&mut first, &[1; 5000]);
    mark(&mut first, &[2; 5000]);
    let mut bytes = [0; 2];
    assert_eq!(first.read_at(5004, &mut bytes).unwrap(), 2);
    assert_eq!(bytes, [1, 2]);
    // Both payloads fit the same 64 KiB extent. Charge the rest of the
    // pool without allocating a large buffer for this test.
    assert_eq!(
        pool.query_memory_throttle_usage().current_allocations,
        65536
    );
    let held = pool.reserve((16 << 20) - 65536).unwrap();
    let waiter = thread::spawn(move || {
        mark(&mut second, b"after pressure");
        second.drain().unwrap();
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !pool.query_memory_throttle_usage().is_under_memory_pressure {
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    assert!(other.lock().unwrap().writer.streams[0].asns.is_empty());
    waiter.join().unwrap();
    assert!(log.lock().unwrap().writer.streams[0].asns.is_empty());
    drop(held);
    assert_eq!(pool.query_memory_throttle_usage().current_allocations, 0);
}

#[test]
fn allocation_timeout_precedes_both_logs_and_removes_the_waiter() {
    let pool = Arc::new(
        WriteBufferPool::new(MemoryThrottleLimits {
            write_buffer_memory_pool_min: Some(16 << 20),
            write_buffer_memory_pool_max: Some(16 << 20),
            allocation_timeout_in_ms: 20,
            ..Default::default()
        })
        .unwrap(),
    );
    let source = TempFile::new();
    let target = TempFile::new();
    let (mut log, mut stream) = create_with_pool(&source.0, &target.0, Some(&pool));
    assert_eq!(
        log.set_write_buffer_pool(WriteBufferPool::process_default())
            .unwrap_err()
            .kind(),
        ErrorKind::WouldBlock
    );
    let held = pool.reserve(16 << 20).unwrap();
    stream.append(b"not submitted").unwrap();
    assert_eq!(
        stream.flush_with_marker().unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    drop(stream);
    assert!(!pool.query_memory_throttle_usage().is_under_memory_pressure);
    assert!(log.lock().unwrap().writer.streams[0].asns.is_empty());
    drop(held);
    let mut reopened = log.open_logical_stream(STREAM, &target.0, TARGET).unwrap();
    assert_eq!(reopened.write_position(), 0);
    mark(&mut reopened, b"retry");
}

#[test]
fn process_exit_after_shared_ack_replays_only_missing_dedicated_bytes() {
    const SOURCE_PATH: &str = "FUBE_OVERLAY_LIVE_SOURCE";
    const TARGET_PATH: &str = "FUBE_OVERLAY_LIVE_TARGET";
    if let Some(source) = std::env::var_os(SOURCE_PATH) {
        let target = std::env::var_os(TARGET_PATH).unwrap();
        let (log, mut stream) = create(Path::new(&source), Path::new(&target));
        mark(&mut stream, b"abc");
        stream.drain().unwrap();
        let _release = pause(&stream.overlay_writer().dedicated);
        mark(&mut stream, b"def");
        mark(&mut stream, b"ghi");
        assert_eq!(stream.marked_position(), 9);
        assert_eq!(log.lock().unwrap().writer.streams[0].asns.len(), 2);
        std::process::exit(73);
    }
    let source = TempFile::new();
    let target = TempFile::new();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "writer::overlay::write::tests::process_exit_after_shared_ack_replays_only_missing_dedicated_bytes"])
        .env(SOURCE_PATH, &source.0)
        .env(TARGET_PATH, &target.0)
        .status().unwrap();
    assert_eq!(status.code(), Some(73));
    let dedicated = RvdWriter::resume(&target.0, TARGET).unwrap();
    assert_eq!(
        dedicated
            .recovered_logical_stream(STREAM)
            .unwrap()
            .write_position(),
        3
    );
    drop(dedicated);
    let mut log = SharedLog::resume(&source.0, SHARED).unwrap();
    let mut stream = log.open_logical_stream(STREAM, &target.0, TARGET).unwrap();
    assert_eq!(stream.write_position(), 9);
    mark(&mut stream, b"!");
    let mut bytes = [0; 10];
    assert_eq!(stream.read_at(0, &mut bytes).unwrap(), 10);
    assert_eq!(&bytes, b"abcdefghi!");
    assert!(log.lock().unwrap().writer.streams[0].asns.is_empty());
}

#[test]
fn exit_after_coalesced_sync_replays_only_the_newer_shared_suffix() {
    const SOURCE: &str = "FUBE_COALESCED_SOURCE";
    const DEST: &str = "FUBE_COALESCED_DEST";
    if let Some(source) = std::env::var_os(SOURCE) {
        let target = std::env::var_os(DEST).unwrap();
        let (log, mut stream) = create(Path::new(&source), Path::new(&target));
        mark(&mut stream, b"abc");
        mark(&mut stream, b"def");
        mark(&mut stream, b"ghi");
        stream
            .overlay_writer()
            .dedicated
            .call(|worker| worker.persist(None))
            .unwrap();
        let _release = pause(&stream.overlay_writer().dedicated);
        mark(&mut stream, b"jkl");
        assert_eq!(log.lock().unwrap().writer.streams[0].asns.len(), 3);
        std::process::exit(73);
    }
    let source = TempFile::new();
    let target = TempFile::new();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "writer::overlay::write::tests::exit_after_coalesced_sync_replays_only_the_newer_shared_suffix"])
        .env(SOURCE, &source.0)
        .env(DEST, &target.0)
        .status().unwrap();
    assert_eq!(status.code(), Some(73));
    let mut log = SharedLog::resume(&source.0, SHARED).unwrap();
    let writer = log.recover_stream(STREAM, &target.0, TARGET).unwrap();
    let (record, next) = writer.logical_block(STREAM, 7).unwrap();
    assert_eq!((record.asn, record.version, next), (4, 3, Some(10)));
    let reader = writer.recovered_logical_stream(STREAM).unwrap();
    let mut bytes = [0; 12];
    assert_eq!(reader.read_at(0, &mut bytes).unwrap(), 12);
    assert_eq!(&bytes, b"abcdefghijkl");
    assert!(log.lock().unwrap().writer.streams[0].asns.is_empty());
}

#[test]
fn disabling_coalescing_forces_the_next_append_without_changing_routing() {
    let source = TempFile::new();
    let target = TempFile::new();
    let (log, mut stream) = create(&source.0, &target.0);
    mark(&mut stream, b"a");
    mark(&mut stream, b"b");
    stream.disable_coalescing_writes().unwrap();
    assert_eq!(log.lock().unwrap().writer.streams[0].asns.len(), 1);
    mark(&mut stream, b"c");
    mark(&mut stream, b"d");
    stream.enable_coalescing_writes().unwrap();
    mark(&mut stream, b"e");
    mark(&mut stream, b"f");
    stream
        .overlay_writer()
        .dedicated
        .call(|worker| {
            let index = &worker.writer.streams[0].asns;
            assert_eq!(index.len(), 3);
            assert_eq!(index[&2].0, 3);
            assert_eq!(index[&4].0, 4);
            Ok(())
        })
        .unwrap();
    assert!(log.lock().unwrap().writer.streams[0].asns.contains_key(&6));
    stream.drain().unwrap();
    assert!(log.lock().unwrap().writer.streams[0].asns.is_empty());
}

#[test]
fn idle_timeout_destages_without_a_drain_or_another_write() {
    let source = TempFile::new();
    let target = TempFile::new();
    let (log, mut stream) = create(&source.0, &target.0);
    mark(&mut stream, b"first");
    mark(&mut stream, b"pending");
    assert_eq!(log.lock().unwrap().writer.streams[0].asns.len(), 1);
    stream
        .overlay_writer()
        .dedicated
        .submit(|worker| {
            worker.deadline = std::time::Instant::now() + Duration::from_millis(5);
        })
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !log.lock().unwrap().writer.streams[0].asns.is_empty() {
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    stream
        .overlay_writer()
        .dedicated
        .call(|worker| {
            assert_eq!(
                worker
                    .writer
                    .recovered_logical_stream(STREAM)?
                    .write_position(),
                12
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn dedicated_can_win_and_shared_failure_does_not_fence_the_stream() {
    let source = TempFile::new();
    let target = TempFile::new();
    let (log, mut stream) = create(&source.0, &target.0);
    mark(&mut stream, b"abc");
    stream.drain().unwrap();
    let release = pause(&stream.overlay_writer().shared);
    mark(&mut stream, b"def");
    assert!(log.lock().unwrap().writer.streams[0].asns.is_empty());
    release.send(()).unwrap();
    stream.drain().unwrap();
    log.lock().unwrap().writer.faulted = true;
    mark(&mut stream, b"ghi");
    stream.drain().unwrap();
    assert!(stream
        .overlay_writer()
        .shared
        .call(|stage| Ok(stage.disabled))
        .unwrap());
    drop(stream);
    let log = RvdWriter::resume(&target.0, TARGET).unwrap();
    assert_eq!(
        log.recovered_logical_stream(STREAM)
            .unwrap()
            .write_position(),
        9
    );
}

#[test]
fn late_dedicated_failure_fences_writes_and_preserves_shared_recovery() {
    let source = TempFile::new();
    let target = TempFile::new();
    let (mut log, mut stream) = create(&source.0, &target.0);
    mark(&mut stream, b"abc");
    stream.drain().unwrap();
    let dedicated = &stream.overlay_writer().dedicated;
    let release = pause(dedicated);
    dedicated
        .submit(|worker| worker.writer.faulted = true)
        .unwrap();
    mark(&mut stream, b"def");
    release.send(()).unwrap();
    assert_eq!(stream.drain().unwrap_err().kind(), ErrorKind::BrokenPipe);
    assert_eq!(
        stream.append(b"later").unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    drop(stream);
    assert_eq!(log.lock().unwrap().writer.streams[0].asns.len(), 1);
    let stream = log.open_logical_stream(STREAM, &target.0, TARGET).unwrap();
    assert_eq!(stream.write_position(), 6);
}

#[test]
fn routing_changes_and_tail_rewrites_survive_reopen() {
    let source = TempFile::new();
    let target = TempFile::new();
    let (mut log, mut stream) = create(&source.0, &target.0);
    assert!(
        matches!(log.open_logical_stream(STREAM, &target.0, TARGET), Err(e) if e.kind() == ErrorKind::WouldBlock)
    );
    stream.configure_writes_to_only_dedicated_log().unwrap();
    mark(&mut stream, b"abc");
    stream
        .configure_writes_to_shared_and_dedicated_log()
        .unwrap();
    assert!(log.lock().unwrap().writer.streams[0].records.is_empty());
    mark(&mut stream, b"def");
    stream.drain().unwrap();
    assert_eq!(
        log.lock().unwrap().writer.streams[0]
            .trim
            .unwrap()
            .through_asn,
        4
    );
    stream.truncate_tail(2).unwrap();
    mark(&mut stream, b"!");
    drop(stream);
    drop(log);
    let mut log = SharedLog::resume(&source.0, SHARED).unwrap();
    let stream = log.open_logical_stream(STREAM, &target.0, TARGET).unwrap();
    let mut bytes = [0; 4];
    assert_eq!(stream.read_at(0, &mut bytes).unwrap(), 3);
    assert_eq!(&bytes[..3], b"ab!");
    assert!(
        matches!(RvdContainer::open(&source.0, SHARED), Err(e) if e.kind() == ErrorKind::WouldBlock)
    );
}

#[test]
fn first_write_and_tail_cut_cannot_succeed_on_shared_completion_alone() {
    for cut in [false, true] {
        let source = TempFile::new();
        let target = TempFile::new();
        let (log, mut stream) = create(&source.0, &target.0);
        if cut {
            mark(&mut stream, b"abcdef");
            stream.drain().unwrap();
        }
        let worker = &stream.overlay_writer().dedicated;
        let release = pause(worker);
        worker
            .submit(|worker| worker.writer.faulted = true)
            .unwrap();
        let (send, result) = mpsc::channel();
        let write = thread::spawn(move || {
            let status = if cut {
                stream.truncate_tail(3)
            } else {
                stream.append(b"abc").unwrap();
                stream.flush_with_marker()
            };
            send.send(status).unwrap();
        });
        if !cut {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while log.lock().unwrap().writer.streams[0].asns.is_empty() {
                assert!(std::time::Instant::now() < deadline);
                thread::sleep(Duration::from_millis(1));
            }
        }
        assert!(matches!(
            result.recv_timeout(Duration::from_millis(20)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        release.send(()).unwrap();
        assert_eq!(
            result.recv().unwrap().unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        write.join().unwrap();
        let asn = if cut { 4 } else { 1 };
        assert!(log.lock().unwrap().writer.streams[0]
            .asns
            .contains_key(&asn));
    }
}

#[test]
fn failed_batch_prevents_tail_cut_from_replacing_shared_history() {
    let source = TempFile::new();
    let target = TempFile::new();
    let (mut log, mut stream) = create(&source.0, &target.0);
    mark(&mut stream, b"first");
    mark(&mut stream, b"second");
    mark(&mut stream, b"third");
    stream
        .overlay_writer()
        .dedicated
        .submit(|worker| worker.writer.faulted = true)
        .unwrap();
    assert_eq!(
        stream.truncate_tail(7).unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    drop(stream);
    let stream = log.open_logical_stream(STREAM, &target.0, TARGET).unwrap();
    let mut bytes = [0; 16];
    assert_eq!(stream.read_at(0, &mut bytes).unwrap(), 16);
    assert_eq!(&bytes, b"firstsecondthird");
}

#[test]
fn pending_reads_and_dedicated_reopen_keep_the_last_marker_inside_a_spill() {
    let source = TempFile::new();
    let target = TempFile::new();
    let (log, mut stream) = create(&source.0, &target.0);
    mark(&mut stream, b"abc");
    mark(&mut stream, b"def");
    stream.truncate_head(1).unwrap();
    mark(&mut stream, &[7; 5000]);
    stream.append(b"unmarked").unwrap();
    stream.flush().unwrap();
    let mut bytes = [0; 5008];
    assert_eq!(stream.read_at(1, &mut bytes).unwrap(), 5005);
    assert_eq!(&bytes[..5], b"bcdef");
    assert_eq!(&bytes[5..5005], &[7; 5000]);
    assert_eq!(log.lock().unwrap().writer.streams[0].asns.len(), 3);
    stream
        .overlay_writer()
        .dedicated
        .call(|worker| {
            assert_eq!(worker.writer.streams[0].asns.len(), 1);
            Ok(())
        })
        .unwrap();
    stream.drain().unwrap();
    assert!(log.lock().unwrap().writer.streams[0].asns.is_empty());
    drop(stream);
    let mut writer = RvdWriter::resume(&target.0, TARGET).unwrap();
    assert_eq!(writer.streams[0].asns.len(), 2);
    let (record, next) = writer.logical_block(STREAM, 4).unwrap();
    assert_eq!((record.asn, record.version, next), (4, 4, None));
    let block = crate::logical::LogicalBlock::decode(record, STREAM).unwrap();
    assert_eq!((block.marker, block.head), (Some(5003), Some(1)));
    assert_eq!(&block.data[5003..], b"unmarked");
    let mut stream = writer.resume_logical_stream(STREAM).unwrap();
    assert_eq!(stream.write_position(), 5006);
    mark(&mut stream, b"!");
    assert_eq!(writer.logical_block(STREAM, 5007).unwrap().0.version, 5);
}

#[test]
fn capacity_rollover_splits_payload_and_close_flushes_the_remainder() {
    let source = TempFile::new();
    let target = TempFile::new();
    let (_log, mut stream) = create(&source.0, &target.0);
    mark(&mut stream, b"!");
    for i in 1..=5 {
        mark(&mut stream, &[i; 10000]);
    }
    drop(stream);
    let writer = RvdWriter::resume(&target.0, TARGET).unwrap();
    let (record, next) = writer.logical_block(STREAM, 2).unwrap();
    assert_eq!((record.version, next), (5, Some(44786)));
    let block = crate::logical::LogicalBlock::decode(record, STREAM).unwrap();
    assert_eq!((block.data.len(), block.marker), (44784, Some(40000)));
    assert_eq!(&block.data[40000..], &[5; 4784]);
    let (record, next) = writer.logical_block(STREAM, 44786).unwrap();
    assert_eq!((record.version, next), (6, None));
    let block = crate::logical::LogicalBlock::decode(record, STREAM).unwrap();
    assert_eq!((block.data.len(), block.marker), (5216, Some(5216)));
    let reader = writer.recovered_logical_stream(STREAM).unwrap();
    let mut bytes = [0; 2];
    assert_eq!(reader.read_at(40000, &mut bytes).unwrap(), 2);
    assert_eq!(bytes, [4, 5]);
}

#[test]
fn consecutive_splits_preserve_the_unmarked_suffix_and_last_completed_operation() {
    let source = TempFile::new();
    let target = TempFile::new();
    let (_log, mut stream) = create(&source.0, &target.0);
    mark(&mut stream, b"!");
    let data: Vec<_> = (0..150000).map(|n| (n % 251) as u8).collect();
    mark(&mut stream, &data[..140000]);
    stream.append(&data[140000..]).unwrap();
    stream.flush().unwrap();
    stream.drain().unwrap();
    drop(stream);
    let writer = RvdWriter::resume(&target.0, TARGET).unwrap();
    let reader = writer.recovered_logical_stream(STREAM).unwrap();
    let mut bytes = vec![0; data.len()];
    assert_eq!(reader.read_at(1, &mut bytes).unwrap(), 140000);
    assert_eq!(&bytes[..140000], &data[..140000]);
    assert_eq!(reader.highest_operation_id(), 14);
    assert_eq!(reader.write_position(), 140001);
}

#[test]
fn split_recovery_replays_an_incomplete_write_but_keeps_a_synced_continuation() {
    const SOURCE: &str = "FUBE_SPLIT_SOURCE";
    const DEST: &str = "FUBE_SPLIT_DEST";
    const MODE: &str = "FUBE_SPLIT_SYNC";
    let head = |mode: &str| if mode == "trimmed" { 48000 } else { 42000 };
    if let Some(source) = std::env::var_os(SOURCE) {
        let target = std::env::var_os(DEST).unwrap();
        let mode = std::env::var(MODE).unwrap();
        let (log, mut stream) = create(Path::new(&source), Path::new(&target));
        mark(&mut stream, b"!");
        for i in 1..=4 {
            mark(&mut stream, &[i; 10000]);
        }
        stream.append(&[5; 10000]).unwrap();
        stream.truncate_head(head(&mode)).unwrap();
        stream.flush_with_marker().unwrap();
        let mut bytes = [0; 2];
        assert_eq!(
            stream.read_at(head(&mode).max(44784), &mut bytes).unwrap(),
            2
        );
        assert_eq!(bytes, [5, 5]);
        stream
            .overlay_writer()
            .dedicated
            .call(|worker| {
                let reader = worker.writer.recovered_logical_stream(STREAM)?;
                assert_eq!(reader.write_position(), 40001);
                assert_eq!(reader.highest_operation_id(), 5);
                assert_eq!(reader.head_truncation_position(), None);
                Ok(())
            })
            .unwrap();
        if mode == "combined" {
            mark(&mut stream, b"!");
        }
        if mode != "prefix" {
            stream
                .overlay_writer()
                .dedicated
                .call(|worker| worker.persist(None))
                .unwrap();
        }
        assert!(log.lock().unwrap().writer.streams[0]
            .asns
            .contains_key(&40002));
        std::process::exit(73);
    }
    for mode in ["prefix", "both", "combined", "trimmed"] {
        let source = TempFile::new();
        let target = TempFile::new();
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "writer::overlay::write::tests::split_recovery_replays_an_incomplete_write_but_keeps_a_synced_continuation"])
            .env(SOURCE, &source.0)
            .env(DEST, &target.0)
            .env(MODE, mode)
            .status().unwrap();
        assert_eq!(status.code(), Some(73));
        let mut log = SharedLog::resume(&source.0, SHARED).unwrap();
        let writer = log.recover_stream(STREAM, &target.0, TARGET).unwrap();
        let reader = writer.recovered_logical_stream(STREAM).unwrap();
        let extra = u64::from(mode == "combined");
        assert_eq!(reader.highest_operation_id(), 6 + extra);
        assert_eq!(reader.write_position(), 50001 + extra);
        assert_eq!(reader.head_truncation_position(), Some(head(mode)));
        let mut bytes = vec![0; (50001 - head(mode)) as usize];
        assert_eq!(reader.read_at(head(mode), &mut bytes).unwrap(), bytes.len());
        assert!(bytes.iter().all(|&b| b == 5));
        let index = &writer.streams[0].asns;
        assert_eq!(index.contains_key(&40002), mode == "prefix");
        assert_eq!(index.contains_key(&44786), mode != "prefix");
        assert!(log.lock().unwrap().writer.streams[0].asns.is_empty());
    }
}

#[test]
fn idle_stream_releases_its_empty_checkpoint_and_can_resume_after_wrap() {
    let source = TempFile::new();
    let target = TempFile::new();
    let sibling = TempFile::new();
    let (mut log, mut stream) = create(&source.0, &target.0);
    let other = Uuid::new_v4();
    let dedicated = RvdWriter::create_sparse(&sibling.0, other, "KTL", SIZE, GEOMETRY).unwrap();
    let mut pinned = log.create_logical_stream(other, dedicated).unwrap();
    mark(&mut pinned, b"pinned");
    pinned.drain().unwrap();
    for i in 0..60 {
        mark(&mut stream, &[i; 9000]);
        stream.drain().unwrap();
    }
    {
        let container = log.lock().unwrap();
        let staged = &container.writer.streams[0];
        assert!(staged.asns.is_empty());
        assert_eq!(staged.trim.unwrap().through_asn, 59 * 9000 + 1);
        assert!(container.writer.last.unwrap().end() > SIZE);
        assert!(container.writer.streams[1].records.is_empty());
    }
    drop(pinned);
    drop(stream);
    drop(log);
    {
        let log = RvdContainer::open(&source.0, SHARED).unwrap();
        let directory = log.recover_physical_log().unwrap().unwrap().directory;
        let idle = &directory.streams[&other];
        assert!(idle
            .lowest_lsn
            .is_some_and(|low| low < directory.lowest_lsn));
        assert_eq!(idle.lowest_lsn, idle.highest_lsn);
        assert_eq!(idle.highest_lsn, idle.next_lsn);
    }
    let mut log = SharedLog::resume(&source.0, SHARED).unwrap();
    let stream = log.open_logical_stream(STREAM, &target.0, TARGET).unwrap();
    let mut pinned = log.open_logical_stream(other, &sibling.0, other).unwrap();
    mark(&mut pinned, b"!");
    assert_eq!(stream.write_position(), 60 * 9000);
    let mut bytes = [0; 7];
    assert_eq!(pinned.read_at(0, &mut bytes).unwrap(), 7);
    assert_eq!(&bytes, b"pinned!");
    drop(pinned);
    drop(stream);
    drop(log);
    let mut log = SharedLog::resume(&source.0, SHARED).unwrap();
    let pinned = log.open_logical_stream(other, &sibling.0, other).unwrap();
    assert_eq!(pinned.write_position(), 7);
}

#[test]
fn full_shared_ring_retains_unsynced_sibling_and_resumes_after_dedicated_completion() {
    let source = TempFile::new();
    let target = TempFile::new();
    let sibling = TempFile::new();
    let (mut log, mut stream) = create(&source.0, &target.0);
    let other = Uuid::new_v4();
    let dedicated = RvdWriter::create_sparse(&sibling.0, other, "KTL", SIZE, GEOMETRY).unwrap();
    let mut pinned = log.create_logical_stream(other, dedicated).unwrap();
    mark(&mut pinned, b"safe");
    pinned.drain().unwrap();
    let release = pause(&pinned.overlay_writer().dedicated);
    mark(&mut pinned, b"pending");
    let pending = log.lock().unwrap().writer.streams[1].asns[&5].1.lsn;
    let hot = thread::spawn(move || {
        for i in 0..60 {
            mark(&mut stream, &[i; 9000]);
            stream.drain().unwrap();
        }
        stream
    });
    wait_for_queue(&log, 1);
    assert_eq!(log.set_shared_log_throttle_limit(100).unwrap(), 90);
    let mut stream = hot.join().unwrap();
    {
        let shared = log.lock().unwrap();
        let writer = &shared.writer;
        assert!(writer.reclaimed <= pending);
        assert_eq!(writer.streams[1].asns[&5].1.lsn, pending);
        assert!(writer.streams[0].trim.unwrap().through_asn < 59 * 9000 + 1);
        assert!(writer.streams[0].asns.is_empty());
        assert_eq!(writer.logical_block(other, 5).unwrap().0.version, 2);
    }
    release.send(()).unwrap();
    pinned.drain().unwrap();
    assert!(log.lock().unwrap().writer.reclaimed > pending);
    mark(&mut stream, b"!");
    stream.drain().unwrap();
    assert_eq!(
        log.lock().unwrap().writer.streams[0]
            .trim
            .unwrap()
            .through_asn,
        60 * 9000 + 1
    );
    drop(pinned);
    drop(stream);
    drop(log);
    let mut log = SharedLog::resume(&source.0, SHARED).unwrap();
    let stream = log.open_logical_stream(STREAM, &target.0, TARGET).unwrap();
    let pinned = log.open_logical_stream(other, &sibling.0, other).unwrap();
    assert_eq!(stream.write_position(), 60 * 9000 + 1);
    let mut bytes = [0; 11];
    assert_eq!(pinned.read_at(0, &mut bytes).unwrap(), bytes.len());
    assert_eq!(&bytes, b"safepending");
}

#[test]
fn dedicated_completions_release_one_shared_waiter_in_order() {
    let source = TempFile::new();
    let target = TempFile::new();
    let sibling = TempFile::new();
    let (mut log, mut first) = create(&source.0, &target.0);
    let other = Uuid::new_v4();
    let dedicated = RvdWriter::create_sparse(&sibling.0, other, "KTL", SIZE, GEOMETRY).unwrap();
    let mut second = log.create_logical_stream(other, dedicated).unwrap();
    mark(&mut first, b"first");
    first.drain().unwrap();
    log.set_shared_log_throttle_limit(1).unwrap();
    let release_first = pause(&first.overlay_writer().dedicated);
    mark(&mut first, b"pending");
    second.configure_writes_to_only_dedicated_log().unwrap();
    mark(&mut second, b"direct");
    second
        .configure_writes_to_shared_and_dedicated_log()
        .unwrap();
    let release_second = pause(&second.overlay_writer().dedicated);
    let head = thread::spawn(move || {
        mark(&mut second, b"head");
        second
    });
    wait_for_queue(&log, 1);
    let tail = thread::spawn(move || {
        mark(&mut first, b"tail");
        first
    });
    wait_for_queue(&log, 2);
    release_first.send(()).unwrap();
    let second = head.join().unwrap();
    assert_eq!(log.waiting_writes(), 1);
    assert!(!tail.is_finished());
    release_second.send(()).unwrap();
    let first = tail.join().unwrap();
    first.drain().unwrap();
    second.drain().unwrap();
    assert_eq!(log.waiting_writes(), 0);
}

#[test]
fn dedicated_threshold_counts_payload_and_only_stalls_the_affected_stream() {
    let source = TempFile::new();
    let target = TempFile::new();
    let sibling = TempFile::new();
    let (mut log, mut first) = create(&source.0, &target.0);
    let other = Uuid::new_v4();
    let dedicated = RvdWriter::create_sparse(&sibling.0, other, "KTL", SIZE, GEOMETRY).unwrap();
    let mut second = log.create_logical_stream(other, dedicated).unwrap();
    let limit = 16 << 20;
    assert!(first.set_write_throttle_threshold(Some(limit - 1)).is_err());
    assert_eq!(
        first.set_write_throttle_threshold(Some(limit)).unwrap(),
        None
    );
    mark(&mut first, b"first");
    first.drain().unwrap();
    // Charge an outstanding prefix without allocating a 16 MiB data block.
    let prefix = log.admit(STREAM, limit as usize - 7, None).unwrap();
    let release = pause(&first.overlay_writer().dedicated);
    mark(&mut first, b"pending");
    let blocked = thread::spawn(move || {
        mark(&mut first, b"next");
        first
    });
    wait_for_queue(&log, 1);
    mark(&mut second, b"independent");
    second.drain().unwrap();
    assert_eq!(log.waiting_writes(), 1);
    release.send(()).unwrap();
    let mut first = blocked.join().unwrap();
    assert_eq!(
        first.set_write_throttle_threshold(None).unwrap(),
        Some(limit)
    );
    drop(prefix);
    first.drain().unwrap();
}

#[test]
fn oversized_block_bypasses_shared_without_disabling_later_staging() {
    let source = TempFile::new();
    let target = TempFile::new();
    let mut log = SharedLog::create_sparse(&source.0, SHARED, SIZE, GEOMETRY).unwrap();
    let large = Geometry {
        max_record_size: 512 * 1024,
        max_queued_write_depth: 512 * 1024,
        ..GEOMETRY
    };
    let dedicated = RvdWriter::create_sparse(&target.0, TARGET, "KTL", SIZE * 8, large).unwrap();
    let mut stream = log.create_logical_stream(STREAM, dedicated).unwrap();
    mark(&mut stream, &[7; 70000]);
    stream.drain().unwrap();
    assert!(log.lock().unwrap().writer.streams[0].records.is_empty());
    mark(&mut stream, b"!");
    stream.drain().unwrap();
    assert_eq!(
        log.lock().unwrap().writer.streams[0]
            .trim
            .unwrap()
            .through_asn,
        70001
    );
    let mut bytes = [0; 2];
    assert_eq!(stream.read_at(69999, &mut bytes).unwrap(), 2);
    assert_eq!(bytes, [7, b'!']);
}
