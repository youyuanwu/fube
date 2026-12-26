use super::*;
use crate::writer::WriteMode;

const SHARED: Uuid = Uuid::from_u128(0xabc);

fn create(path: &Path, container: Uuid) -> RvdWriter {
    let mut writer = RvdWriter::create_sparse(path, container, "KTL", SIZE, GEOMETRY).unwrap();
    writer.create_logical_stream(STREAM).unwrap();
    writer
}

fn record(writer: &mut RvdWriter, asn: u64, version: u64, bytes: &[u8], marked: bool) {
    let marker = if marked { bytes.len() as u32 + 1 } else { 0 };
    let metadata = frame(asn, version, bytes, marker);
    writer
        .append_record(
            LOGICAL,
            asn,
            version,
            &metadata[64..],
            &[],
            WriteMode::Physical,
        )
        .unwrap();
}

fn index(path: &Path, container: Uuid) -> StreamIndex {
    let log = RvdContainer::open(path, container).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    log.recover_stream_index(&directory, STREAM).unwrap()
}

fn check(writer: &RvdWriter, bytes: &[u8], operation: u64) {
    let reader = writer.recovered_logical_stream(STREAM).unwrap();
    assert_eq!(reader.highest_operation_id(), operation);
    assert_eq!(reader.write_position(), bytes.len() as u64);
    let mut output = vec![0; bytes.len() + 1];
    assert_eq!(reader.read_at(0, &mut output).unwrap(), bytes.len());
    assert_eq!(&output[..bytes.len()], bytes);
}

#[test]
fn exit_after_dedicated_sync_retries_without_duplicating_or_retiring_a_sibling() {
    const CHILD: &str = "FUBE_LOG_OVERLAY_SHARED";
    const TARGET: &str = "FUBE_LOG_OVERLAY_DEDICATED";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut shared = create(Path::new(&path), SHARED);
        let mut sibling = shared.create_logical_stream(ID).unwrap();
        sibling.append(b"untouched").unwrap();
        sibling.flush_with_marker().unwrap();
        let mut stream = shared.resume_logical_stream(STREAM).unwrap();
        stream.append(&payload()).unwrap();
        stream.flush_with_marker().unwrap();
        stream.append(b"not committed").unwrap();
        stream.flush().unwrap();
        let mut dedicated = create(Path::new(&std::env::var_os(TARGET).unwrap()), ID);
        let (first, _) = shared.logical_block(STREAM, 1).unwrap();
        dedicated
            .append_record(
                LOGICAL,
                1,
                1,
                &first.metadata,
                &first.io_buffer,
                WriteMode::Physical,
            )
            .unwrap();
        std::process::exit(73);
    }
    let shared_path = TempFile::new();
    let target = TempFile::new();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "tests::logical::overlay::exit_after_dedicated_sync_retries_without_duplicating_or_retiring_a_sibling"])
        .env(CHILD, &shared_path.0)
        .env(TARGET, &target.0)
        .stdout(Stdio::null())
        .status().unwrap();
    assert_eq!(status.code(), Some(73));
    let first = index(&target.0, ID).asns[&1].lsn;
    let mut shared = SharedLog::resume(&shared_path.0, SHARED).unwrap();
    let mut dedicated = shared.recover_stream(STREAM, &target.0, ID).unwrap();
    check(&dedicated, &payload(), 3);
    let mut stream = dedicated.resume_logical_stream(STREAM).unwrap();
    stream.append(b"!").unwrap();
    stream.flush_with_marker().unwrap();
    drop(dedicated);
    drop(shared);
    let drained = index(&shared_path.0, SHARED);
    assert!(drained.asns.is_empty());
    assert_eq!(drained.truncation_point, payload().len() as u64 + 1);
    let before = index(&target.0, ID);
    assert_eq!(before.asns[&1].lsn, first);
    {
        let log = RvdContainer::open(&shared_path.0, SHARED).unwrap();
        let directory = log.recover_physical_log().unwrap().unwrap().directory;
        let sibling = log.open_logical_stream(&directory, ID).unwrap();
        let mut bytes = [0; 9];
        assert_eq!(sibling.read_at(0, &mut bytes).unwrap(), 9);
        assert_eq!(&bytes, b"untouched");
    }
    let mut shared = SharedLog::resume(&shared_path.0, SHARED).unwrap();
    let dedicated = shared.recover_stream(STREAM, &target.0, ID).unwrap();
    check(&dedicated, &[payload(), vec![b'!']].concat(), 4);
    drop(dedicated);
    assert_eq!(index(&target.0, ID), before);
}

#[test]
fn shared_suffix_fills_dedicated_hole_before_a_newer_record() {
    let source = TempFile::new();
    let target = TempFile::new();
    let mut shared = create(&source.0, SHARED);
    record(&mut shared, 4, 2, b"def", false);
    drop(shared);
    let mut dedicated = create(&target.0, ID);
    record(&mut dedicated, 1, 1, b"abc", true);
    record(&mut dedicated, 7, 3, b"ghi", true);
    drop(dedicated);
    for (path, id) in [(&source.0, SHARED), (&target.0, ID)] {
        assert!(
            matches!(RvdWriter::resume(path, id), Err(e) if e.kind() == ErrorKind::InvalidData)
        );
    }
    let mut shared = SharedLog::resume(&source.0, SHARED).unwrap();
    let mut dedicated = shared.recover_stream(STREAM, &target.0, ID).unwrap();
    let stream = dedicated.resume_logical_stream(STREAM).unwrap();
    let mut bytes = [0; 9];
    assert_eq!(stream.read_at(0, &mut bytes).unwrap(), 9);
    assert_eq!(&bytes, b"abcdefghi");
    drop(dedicated);
    check(&RvdWriter::resume(&target.0, ID).unwrap(), b"abcdefghi", 3);
}

#[test]
fn newer_tail_cut_supersedes_higher_asns_on_either_side() {
    for shared_cut in [true, false] {
        let source = TempFile::new();
        let target = TempFile::new();
        let mut shared = create(&source.0, SHARED);
        let mut dedicated = create(&target.0, ID);
        record(&mut dedicated, 1, 1, b"abcdef", true);
        let (old, new) = if shared_cut {
            (&mut dedicated, &mut shared)
        } else {
            (&mut shared, &mut dedicated)
        };
        record(old, 7, 2, b"stale", true);
        record(new, 4, 3, b"", true);
        drop(shared);
        drop(dedicated);
        let mut shared = SharedLog::resume(&source.0, SHARED).unwrap();
        let mut dedicated = shared.recover_stream(STREAM, &target.0, ID).unwrap();
        check(&dedicated, b"abc", 3);
        let mut stream = dedicated.resume_logical_stream(STREAM).unwrap();
        stream.append(b"XYZ!").unwrap();
        stream.flush_with_marker().unwrap();
        let mut bytes = [0; 7];
        assert_eq!(stream.read_at(0, &mut bytes).unwrap(), 7);
        assert_eq!(&bytes, b"abcXYZ!");
        drop(dedicated);
        check(&RvdWriter::resume(&target.0, ID).unwrap(), b"abcXYZ!", 4);
    }
}

#[test]
fn gaps_and_conflicting_duplicates_preserve_both_indexes() {
    for (asn, version) in [(5, 2), (1, 1), (8, 3)] {
        let source = TempFile::new();
        let target = TempFile::new();
        let mut shared = create(&source.0, SHARED);
        if version == 3 {
            record(&mut shared, 4, 2, b"def", true);
        }
        record(&mut shared, asn, version, b"bad", true);
        drop(shared);
        let mut dedicated = create(&target.0, ID);
        record(&mut dedicated, 1, 1, b"abc", true);
        drop(dedicated);
        let before = (index(&source.0, SHARED), index(&target.0, ID));
        let mut shared = SharedLog::resume(&source.0, SHARED).unwrap();
        assert!(
            matches!(shared.recover_stream(STREAM, &target.0, ID), Err(e) if e.kind() == ErrorKind::InvalidData)
        );
        drop(shared);
        assert_eq!((index(&source.0, SHARED), index(&target.0, ID)), before);
    }
}

#[test]
fn coalesced_final_operation_must_match_shared_bytes_and_marker_before_retirement() {
    for (bytes, marked) in [(b"bad", true), (b"def", false)] {
        let source = TempFile::new();
        let target = TempFile::new();
        let mut shared = create(&source.0, SHARED);
        record(&mut shared, 1, 1, b"abc", true);
        record(&mut shared, 4, 2, bytes, marked);
        drop(shared);
        let mut dedicated = create(&target.0, ID);
        record(&mut dedicated, 1, 2, b"abcdef", true);
        drop(dedicated);
        let before = index(&source.0, SHARED);
        let mut shared = SharedLog::resume(&source.0, SHARED).unwrap();
        assert!(
            matches!(shared.recover_stream(STREAM, &target.0, ID), Err(e) if e.kind() == ErrorKind::InvalidData)
        );
        drop(shared);
        assert_eq!(index(&source.0, SHARED), before);
    }
}

#[test]
fn split_conflicts_leave_the_shared_operation_available_for_recovery() {
    for (bytes, marked) in [(b"Xefg", true), (b"defX", true), (b"defg", false)] {
        let source = TempFile::new();
        let target = TempFile::new();
        let mut shared = create(&source.0, SHARED);
        record(&mut shared, 4, 2, bytes, marked);
        drop(shared);
        let mut dedicated = create(&target.0, ID);
        record(&mut dedicated, 1, 1, b"abcde", false);
        record(&mut dedicated, 6, 2, b"fg", true);
        drop(dedicated);
        let before = (index(&source.0, SHARED), index(&target.0, ID));
        let mut shared = SharedLog::resume(&source.0, SHARED).unwrap();
        assert!(
            matches!(shared.recover_stream(STREAM, &target.0, ID), Err(e) if e.kind() == ErrorKind::InvalidData)
        );
        drop(shared);
        assert_eq!((index(&source.0, SHARED), index(&target.0, ID)), before);
    }
}

#[test]
fn interrupted_copy_on_full_dedicated_log_keeps_the_entire_source() {
    let source = TempFile::new();
    let target = TempFile::new();
    let mut shared =
        RvdWriter::create_sparse(&source.0, SHARED, "KTL", SIZE * 2, GEOMETRY).unwrap();
    let mut stream = shared.create_logical_stream(STREAM).unwrap();
    stream.append(&vec![7; SIZE as usize]).unwrap();
    stream.flush_with_marker().unwrap();
    drop(shared);
    drop(create(&target.0, ID));
    let before = index(&source.0, SHARED);
    for _ in 0..2 {
        let mut shared = SharedLog::resume(&source.0, SHARED).unwrap();
        assert!(
            matches!(shared.recover_stream(STREAM, &target.0, ID), Err(e) if e.kind() == ErrorKind::StorageFull)
        );
        drop(shared);
        assert_eq!(index(&source.0, SHARED), before);
        let partial = index(&target.0, ID);
        assert!(!partial.asns.is_empty() && partial.asns.len() < before.asns.len());
    }
}

#[test]
fn dedicated_head_excludes_staged_history_and_newer_same_asn_wins() {
    let source = TempFile::new();
    let target = TempFile::new();
    let mut shared = create(&source.0, SHARED);
    record(&mut shared, 1, 1, b"old", true);
    record(&mut shared, 4, 2, b"overwritten", true);
    record(&mut shared, 5, 3, b"", true);
    drop(shared);
    let mut dedicated = create(&target.0, ID);
    let mut stream = dedicated.resume_logical_stream(STREAM).unwrap();
    stream.append(b"old").unwrap();
    stream.flush_with_marker().unwrap();
    stream.append(b"overwritten").unwrap();
    stream.flush_with_marker().unwrap();
    stream.truncate_head(3).unwrap();
    stream.truncate_tail(4).unwrap();
    stream.append(b"!").unwrap();
    stream.flush_with_marker().unwrap();
    drop(dedicated);
    let mut shared = SharedLog::resume(&source.0, SHARED).unwrap();
    let dedicated = shared.recover_stream(STREAM, &target.0, ID).unwrap();
    let reader = dedicated.recovered_logical_stream(STREAM).unwrap();
    assert_eq!(reader.head_truncation_position(), Some(3));
    let mut bytes = [0; 2];
    assert_eq!(reader.read_at(0, &mut bytes).unwrap(), 0);
    assert_eq!(reader.read_at(3, &mut bytes).unwrap(), 2);
    assert_eq!(&bytes, b"o!");
}
