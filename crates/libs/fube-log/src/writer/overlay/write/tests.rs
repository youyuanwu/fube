use super::*;
use crate::{tests::TempFile, Geometry, LogicalLogWriter, RvdContainer};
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
    let mut log = SharedLog::create_sparse(source, SHARED, SIZE, GEOMETRY).unwrap();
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
    dedicated.submit(|writer| writer.faulted = true).unwrap();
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
        worker.submit(|writer| writer.faulted = true).unwrap();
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
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while log.lock().unwrap().writer.streams[0].asns.is_empty() {
            assert!(std::time::Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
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
    }
}

#[test]
fn full_shared_ring_preserves_the_retirement_reserve_and_both_dedicated_logs() {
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
        assert!(staged.trim.unwrap().through_asn < 59 * 9000 + 1);
    }
    mark(&mut pinned, b"!");
    drop(pinned);
    drop(stream);
    drop(log);
    let mut log = SharedLog::resume(&source.0, SHARED).unwrap();
    let stream = log.open_logical_stream(STREAM, &target.0, TARGET).unwrap();
    let pinned = log.open_logical_stream(other, &sibling.0, other).unwrap();
    assert_eq!(stream.write_position(), 60 * 9000);
    let mut bytes = [0; 7];
    assert_eq!(pinned.read_at(0, &mut bytes).unwrap(), 7);
    assert_eq!(&bytes, b"pinned!");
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
