use super::*;
use std::os::unix::fs::symlink;

const STREAM: Uuid = Uuid::from_u128(0x314159);
const SIZE: u64 = 16 * 16384;

fn rejected_unchanged(path: &Path, id: Uuid, kind: ErrorKind) {
    let before = fs::read(path).unwrap();
    match RvdWriter::resume(path, id) {
        Ok(_) => panic!("unexpected writable recovery"),
        Err(error) => assert_eq!(error.kind(), kind, "{error}"),
    }
    assert_eq!(fs::read(path).unwrap(), before);
}

#[test]
fn exclusive_from_creation_until_drop_and_shared_readers_block_resume() {
    let path = TempFile::new();
    assert!(matches!(RvdWriter::resume(&path.0, ID), Err(e) if e.kind() == ErrorKind::NotFound));
    let writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, SMALL).unwrap();
    rejected_unchanged(&path.0, ID, ErrorKind::WouldBlock);
    assert_eq!(
        RvdContainer::open(&path.0, ID).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    drop(writer);
    let first = RvdContainer::open(&path.0, ID).unwrap();
    let second = RvdContainer::open(&path.0, ID).unwrap();
    drop(first);
    rejected_unchanged(&path.0, ID, ErrorKind::WouldBlock);
    drop(second);
    let mut resumed = RvdWriter::resume(&path.0, ID).unwrap();
    rejected_unchanged(&path.0, ID, ErrorKind::WouldBlock);
    resumed.create_stream(STREAM).unwrap();
    drop(resumed);
    let mut resumed = RvdWriter::resume(&path.0, ID).unwrap();
    assert_eq!(resumed.append(STREAM, 1, 1, b"log", &[]).unwrap(), 4096);
}

#[test]
fn resume_requires_expected_identity_and_two_agreeing_masters() {
    let path = TempFile::new();
    let log = RvdContainer::create_sparse(&path.0, ID, "", SIZE, SMALL).unwrap();
    let mut master = log.master;
    drop(log.file);
    rejected_unchanged(&path.0, Uuid::new_v4(), ErrorKind::InvalidData);
    let alias = TempFile::new();
    fs::hard_link(&path.0, &alias.0).unwrap();
    rejected_unchanged(&path.0, ID, ErrorKind::InvalidData);
    fs::remove_file(&alias.0).unwrap();
    symlink(&path.0, &alias.0).unwrap();
    assert!(RvdWriter::resume(&alias.0, ID).is_err());

    let file = OpenOptions::new().write(true).open(&path.0).unwrap();
    let trailer = master.file_size - BLOCK as u64;
    master.geometry.max_streams = 3;
    file.write_all_at(&master.encode(trailer), trailer).unwrap();
    rejected_unchanged(&path.0, ID, ErrorKind::InvalidData);
    file.write_all_at(&[1], trailer + 4095).unwrap();
    assert_eq!(
        RvdContainer::open(&path.0, ID).unwrap().valid_masters(),
        MasterBlocks::HeaderOnly
    );
    rejected_unchanged(&path.0, ID, ErrorKind::InvalidData);
}

#[test]
fn missing_or_damaged_history_is_not_hidden_by_a_good_tail() {
    let path = TempFile::new();
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, SMALL).unwrap();
    writer.create_stream(STREAM).unwrap();
    let old = writer.append(STREAM, 1, 1, &[], &[8; BLOCK]).unwrap();
    for asn in 2..=20 {
        writer.append(STREAM, asn, 1, &[], &[]).unwrap();
    }
    drop(writer);
    let file = OpenOptions::new().write(true).open(&path.0).unwrap();
    let payload = old + 2 * BLOCK as u64;
    file.write_all_at(&[1], payload).unwrap();
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recovered = log.recover_physical_log().unwrap().unwrap();
    assert!(recovered.directory.checkpoint_lsn > old);
    drop(log);
    rejected_unchanged(&path.0, ID, ErrorKind::InvalidData);
    file.write_all_at(&[8], payload).unwrap();
    file.write_all_at(&[0; BLOCK], old + BLOCK as u64).unwrap();
    rejected_unchanged(&path.0, ID, ErrorKind::InvalidData);
}

#[test]
fn wholly_unmarked_stream_restarts_at_zero_without_reusing_operation_ids() {
    let path = TempFile::new();
    let geometry = Geometry {
        max_streams: 2,
        max_record_size: 32768,
        max_queued_write_depth: 32768,
    };
    {
        let mut writer = RvdWriter::create_sparse(&path.0, ID, "", 2 * SIZE, geometry).unwrap();
        let mut stream = writer.create_logical_stream(STREAM).unwrap();
        stream.append(&[7; 8000]).unwrap();
        stream.flush().unwrap();
    }
    let before = fs::read(&path.0).unwrap();
    {
        let mut writer = RvdWriter::resume(&path.0, ID).unwrap();
        let mut stream = writer.resume_logical_stream(STREAM).unwrap();
        assert_eq!(stream.write_position(), 0);
        assert_eq!(fs::read(&path.0).unwrap(), before);
        stream.append(b"replacement").unwrap();
        stream.flush_with_marker().unwrap();
    }
    {
        let mut writer = RvdWriter::resume(&path.0, ID).unwrap();
        let mut stream = writer.resume_logical_stream(STREAM).unwrap();
        assert_eq!(stream.marked_position(), 11);
        stream.append(b"!").unwrap();
        stream.flush_with_marker().unwrap();
    }
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recovered = log.recover_physical_log().unwrap().unwrap();
    let reader = log
        .open_logical_stream(&recovered.directory, STREAM)
        .unwrap();
    let mut bytes = [0; 16];
    assert_eq!(reader.highest_operation_id(), 5);
    assert_eq!(reader.read_at(0, &mut bytes).unwrap(), 12);
    assert_eq!(&bytes[..12], b"replacement!");
}

#[test]
fn resume_preserves_a_tail_cut_when_the_first_replacement_is_unmarked() {
    let path = TempFile::new();
    let geometry = Geometry {
        max_streams: 2,
        max_record_size: 32768,
        max_queued_write_depth: 32768,
    };
    {
        let mut writer = RvdWriter::create_sparse(&path.0, ID, "", 2 * SIZE, geometry).unwrap();
        let mut stream = writer.create_logical_stream(STREAM).unwrap();
        stream.append(b"original").unwrap();
        stream.flush_with_marker().unwrap();
        stream.truncate_tail(4).unwrap();
    }
    {
        let mut writer = RvdWriter::resume(&path.0, ID).unwrap();
        let mut stream = writer.resume_logical_stream(STREAM).unwrap();
        assert_eq!(stream.write_position(), 4);
        stream.append(b"discard").unwrap();
        stream.flush().unwrap();
    }
    {
        let mut writer = RvdWriter::resume(&path.0, ID).unwrap();
        let mut stream = writer.resume_logical_stream(STREAM).unwrap();
        assert_eq!(stream.write_position(), 4);
        stream.append(b"ami").unwrap();
        stream.flush_with_marker().unwrap();
    }
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = log.open_logical_stream(&directory, STREAM).unwrap();
    let mut data = [0; 16];
    assert_eq!(reader.highest_operation_id(), 4);
    assert_eq!(reader.read_at(0, &mut data).unwrap(), 7);
    assert_eq!(&data[..7], b"origami");
}
