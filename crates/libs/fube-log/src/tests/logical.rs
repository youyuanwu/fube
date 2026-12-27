use super::*;
use std::process::{Command, Stdio};

mod overlay;

const GEOMETRY: Geometry = Geometry {
    max_streams: 3,
    max_record_size: 65536,
    max_queued_write_depth: 65536,
};
const SIZE: u64 = 16 * 65536;
const STREAM: Uuid = Uuid::from_u128(0x12345678_9abc_def0_1234_56789abcdef0);
const LOGICAL: (Uuid, Uuid) = (
    STREAM,
    Uuid::from_u128(0x99847eb8_b2ca_47c5_8919_62d16f3694a8),
);

fn payload() -> Vec<u8> {
    (0..16256).map(|index| (index % 251) as u8).collect()
}

#[test]
fn live_reads_follow_only_marked_head_and_tail_across_blocks() {
    let path = TempFile::new();
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "live", SIZE, GEOMETRY).unwrap();
    let mut stream = writer.create_logical_stream(STREAM).unwrap();
    let bytes = payload();
    let mut output = vec![0; bytes.len() + 1];
    stream.append(&bytes).unwrap();
    assert_eq!(stream.read_at(0, &mut output).unwrap(), 0);
    stream.flush_with_marker().unwrap();
    stream.truncate_head(5).unwrap();
    stream.append(b"x").unwrap();
    stream.flush().unwrap();
    assert_eq!(stream.read_at(0, &mut output).unwrap(), bytes.len());
    assert_eq!(&output[..bytes.len()], bytes.as_slice());
    stream.append(b"y").unwrap();
    stream.flush_with_marker().unwrap();
    assert_eq!(stream.read_at(4, &mut output).unwrap(), 0);
    assert_eq!(stream.read_at(5, &mut output).unwrap(), bytes.len() - 3);
    assert_eq!(&output[..bytes.len() - 3], [&bytes[5..], b"xy"].concat());
}

#[test]
fn exit_after_unmarked_flush_keeps_operation_id_but_not_suffix() {
    const CHILD: &str = "FUBE_LOG_LOGICAL_WRITER_PATH";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut writer =
            RvdWriter::create_sparse(Path::new(&path), ID, "logical", SIZE, GEOMETRY).unwrap();
        let mut stream = writer.create_logical_stream(STREAM).unwrap();
        let bytes = payload();
        stream.append(&bytes[..100]).unwrap();
        stream.append(&bytes[100..]).unwrap();
        assert_eq!(stream.write_position(), 16256);
        assert_eq!(stream.marked_position(), 0);
        stream.flush_with_marker().unwrap();
        assert_eq!(stream.marked_position(), 16256);
        stream.append(b"suffix").unwrap();
        stream.flush().unwrap();
        stream.flush_with_marker().unwrap();
        assert_eq!(stream.write_position(), 16262);
        assert_eq!(stream.marked_position(), 16256);
        std::process::exit(73);
    }
    let path = TempFile::new();
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::logical::exit_after_unmarked_flush_keeps_operation_id_but_not_suffix",
        ])
        .env(CHILD, &path.0)
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recovered = log.recover_physical_log().unwrap().unwrap();
    let raw = log.open_stream(&recovered.directory, STREAM).unwrap();
    assert_eq!(
        raw.index().asns.keys().copied().collect::<Vec<_>>(),
        [1, 12017, 16257]
    );
    // Native ComputeStreamBlockHeaderCRC and ComputeDataBlockCRC on this spill.
    let spill = raw.read(12017, ReadType::Exact).unwrap();
    assert_eq!(
        spill.metadata[40..48],
        0x2873_4eb7_b633_dad1_u64.to_le_bytes()
    );
    assert_eq!(
        spill.metadata[48..56],
        0xe312_44ca_bbb2_ca82_u64.to_le_bytes()
    );
    let reader = log
        .open_logical_stream(&recovered.directory, STREAM)
        .unwrap();
    assert_eq!(reader.highest_operation_id(), 3);
    assert_eq!(reader.write_position(), 16256);
    assert_eq!(reader.head_truncation_position(), None);
    let mut output = vec![255; 16262];
    assert_eq!(reader.read_at(0, &mut output).unwrap(), 16256);
    assert_eq!(output[..16256], payload());
    assert_eq!(output[16256..], [255; 6]);
    assert_eq!(reader.read_at(16256, &mut output).unwrap(), 0);
    assert_eq!(reader.read_at(12015, &mut output[..6]).unwrap(), 6);
    assert_eq!(output[..6], payload()[12015..12021]);
}

#[test]
fn exact_block_and_inline_boundaries_remain_markable() {
    for size in [1, 3824, 3825, 12016, 12017] {
        let path = TempFile::new();
        let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, GEOMETRY).unwrap();
        let data = vec![42; size];
        {
            let mut stream = writer.create_logical_stream(STREAM).unwrap();
            stream.append(&data).unwrap();
            stream.flush_with_marker().unwrap();
            stream.append(b"buffered").unwrap();
        }
        assert_eq!(
            writer.append(STREAM, 1, 7, &[], &[]).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        writer.create_stream(ID).unwrap();
        drop(writer);
        let log = RvdContainer::open(&path.0, ID).unwrap();
        let directory = log.recover_physical_log().unwrap().unwrap().directory;
        assert!(
            matches!(log.open_logical_stream(&directory, ID), Err(e) if e.kind() == ErrorKind::InvalidInput)
        );
        let reader = log.open_logical_stream(&directory, STREAM).unwrap();
        let mut output = vec![0; size + 8];
        assert_eq!(reader.read_at(0, &mut output).unwrap(), size);
        assert_eq!(output[..size], data);
        assert_eq!(
            reader.highest_operation_id(),
            if size > 12016 { 2 } else { 1 }
        );
    }
}

#[test]
fn no_marker_and_failed_multi_block_append_cannot_publish_a_partial_prefix() {
    let path = TempFile::new();
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, GEOMETRY).unwrap();
    {
        let mut stream = writer.create_logical_stream(STREAM).unwrap();
        stream.append(b"unmarked").unwrap();
        stream.flush().unwrap();
    }
    {
        let mut stream = writer.create_logical_stream(ID).unwrap();
        stream.append(b"safe").unwrap();
        stream.flush_with_marker().unwrap();
        assert_eq!(
            stream.append(&vec![7; SIZE as usize]).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        assert_eq!(
            stream.flush_with_marker().unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        assert_eq!(stream.marked_position(), 4);
    }
    drop(writer);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let empty = log.open_logical_stream(&directory, STREAM).unwrap();
    assert_eq!(empty.highest_operation_id(), 1);
    assert_eq!(empty.write_position(), 0);
    let safe = log.open_logical_stream(&directory, ID).unwrap();
    let mut bytes = [0; 12];
    assert_eq!(safe.read_at(0, &mut bytes).unwrap(), 4);
    assert_eq!(&bytes[..4], b"safe");
}

fn frame(asn: u64, operation: u64, bytes: &[u8], marker_plus_one: u32) -> Vec<u8> {
    let mut data = vec![0; BLOCK - 128];
    data[24..32].copy_from_slice(&asn.to_le_bytes());
    data[32..40].copy_from_slice(&operation.to_le_bytes());
    data[40..48].copy_from_slice(&0xabbadaba_u64.to_le_bytes());
    data[56..60].copy_from_slice(&3928_u32.to_le_bytes());
    data[64..68].copy_from_slice(&200_u32.to_le_bytes());
    data[68..72].copy_from_slice(&marker_plus_one.to_le_bytes());
    data[72..80].copy_from_slice(&0xabcdef0000fedcba_u64.to_le_bytes());
    data[80..96].copy_from_slice(&STREAM.to_bytes_le());
    data[96..104].copy_from_slice(&asn.to_le_bytes());
    data[120..128].copy_from_slice(&operation.to_le_bytes());
    data[128..136].copy_from_slice(&NULL.to_le_bytes());
    data[136..140].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
    data[144..144 + bytes.len()].copy_from_slice(bytes);
    data
}

fn initial(file: &File) {
    write(
        file,
        0,
        CP,
        [NULL; 2],
        0,
        &table(&[row(CP, [NULL; 3]), row(LOGICAL, [NULL; 3])]),
    );
}

#[test]
fn coalesced_marker_and_overwrite_hide_stale_higher_asns_without_mutation() {
    let (path, file, _) = fixture_file();
    initial(&file);
    write(
        &file,
        4096,
        LOGICAL,
        [0, NULL],
        0,
        &frame(1, 1, b"abcdef", 7),
    );
    write(&file, 8192, LOGICAL, [0, 4096], 0, &frame(7, 2, b"old", 4));
    write(
        &file,
        12288,
        LOGICAL,
        [0, 8192],
        0,
        &frame(4, 3, b"XYtail", 3),
    );
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = log.open_logical_stream(&directory, STREAM).unwrap();
    let mut data = [0; 10];
    assert_eq!(reader.read_at(0, &mut data).unwrap(), 5);
    assert_eq!(&data[..5], b"abcXY");
    assert_eq!(
        log.recover_stream_index(&directory, STREAM)
            .unwrap()
            .asns
            .len(),
        3
    );
    write(&file, 16384, LOGICAL, [0, 12288], 0, &frame(3, 4, &[], 1));
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = log.open_logical_stream(&directory, STREAM).unwrap();
    assert_eq!(reader.write_position(), 2);
    assert_eq!(reader.read_at(0, &mut data).unwrap(), 2);
}

#[test]
fn older_marker_cannot_cover_an_unmarked_tail_overwrite() {
    let (path, file, _) = fixture_file();
    initial(&file);
    write(
        &file,
        4096,
        LOGICAL,
        [0, NULL],
        0,
        &frame(1, 1, b"abcdef", 7),
    );
    write(&file, 8192, LOGICAL, [0, 4096], 0, &frame(4, 2, b"XYZ", 0));
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    assert!(
        matches!(log.open_logical_stream(&directory, STREAM), Err(e) if e.kind() == ErrorKind::InvalidData)
    );
}

#[test]
fn physical_completion_cannot_authorize_resuming_across_a_logical_gap() {
    let (path, file, _) = fixture_file();
    initial(&file);
    write(&file, 4096, LOGICAL, [0, NULL], 0, &frame(1, 1, b"abc", 4));
    write(
        &file,
        8192,
        LOGICAL,
        [0, 4096],
        0,
        &frame(5, 2, b"unmarked", 0),
    );
    let log = RvdContainer::open(&path.0, ID).unwrap();
    assert_eq!(
        log.recover_physical_log()
            .unwrap()
            .unwrap()
            .highest_completed_lsn,
        8192
    );
    drop(log);
    assert!(matches!(RvdWriter::resume(&path.0, ID), Err(e) if e.kind() == ErrorKind::InvalidData));
}

#[test]
fn outer_checksums_do_not_authorize_bad_logical_headers() {
    let (path, file, _) = fixture_file();
    initial(&file);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    for offset in [64, 68, 72, 80, 96, 104, 112, 120, 139] {
        let mut data = frame(1, 1, b"abc", 4);
        data[offset] ^= 0x40;
        write(&file, 4096, LOGICAL, [0, NULL], 0, &data);
        let directory = log.recover_stream_directory(4096).unwrap();
        assert!(
            matches!(log.open_logical_stream(&directory, STREAM), Err(e) if e.kind()==ErrorKind::InvalidData),
            "offset {offset}"
        );
    }
}

#[test]
fn head_waits_for_a_marker_and_retains_the_containing_record() {
    for mark in [false, true] {
        let path = TempFile::new();
        let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, GEOMETRY).unwrap();
        {
            let mut stream = writer.create_logical_stream(STREAM).unwrap();
            stream.append(b"abcdef").unwrap();
            stream.flush_with_marker().unwrap();
            stream.append(b"ghijkl").unwrap();
            stream.flush_with_marker().unwrap();
            assert_eq!(
                stream.truncate_head(13).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
            stream.truncate_head(8).unwrap();
            stream.truncate_head(4).unwrap();
            assert_eq!(stream.head_truncation_position(), Some(8));
            for offset in [0, 8, 12, 13] {
                assert_eq!(
                    stream.truncate_tail(offset).unwrap_err().kind(),
                    ErrorKind::InvalidInput
                );
            }
            stream.flush_with_marker().unwrap();
            stream.append(b"mn").unwrap();
            stream.flush().unwrap();
            if mark {
                stream.append(b"op").unwrap();
                stream.flush_with_marker().unwrap();
            }
        }
        drop(writer);
        let log = RvdContainer::open(&path.0, ID).unwrap();
        let directory = log.recover_physical_log().unwrap().unwrap().directory;
        let reader = log.open_logical_stream(&directory, STREAM).unwrap();
        let index = log.recover_stream_index(&directory, STREAM).unwrap();
        let mut data = [0; 16];
        if mark {
            assert_eq!(index.truncation_point, 1);
            assert_eq!(index.asns.first_key_value().unwrap().0, &7);
            assert_eq!(reader.head_truncation_position(), Some(8));
            assert_eq!(reader.read_at(7, &mut data).unwrap(), 0);
            assert_eq!(reader.read_at(8, &mut data).unwrap(), 8);
            assert_eq!(&data[..8], b"ijklmnop");
        } else {
            assert_eq!(index.truncation_point, 0);
            assert_eq!(reader.head_truncation_position(), None);
            assert_eq!(reader.read_at(0, &mut data).unwrap(), 12);
            assert_eq!(&data[..12], b"abcdefghijkl");
        }
    }
}

#[test]
fn tail_cut_flushes_pending_input_and_survives_same_asn_replacement() {
    for (replacement, mark, expected) in [
        (&b""[..], false, &b"abcdefg"[..]),
        (b"XYZ", false, b"abcdefg"),
        (b"XYZ", true, b"abcdefgXYZ"),
    ] {
        let path = TempFile::new();
        let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, GEOMETRY).unwrap();
        {
            let mut stream = writer.create_logical_stream(STREAM).unwrap();
            stream.append(b"abcde").unwrap();
            stream.flush_with_marker().unwrap();
            stream.append(b"fghijkl").unwrap();
            stream.truncate_tail(7).unwrap();
            assert_eq!(stream.write_position(), 7);
            assert_eq!(stream.marked_position(), 7);
            stream.append(replacement).unwrap();
            if mark {
                stream.flush_with_marker().unwrap();
            } else {
                stream.flush().unwrap();
            }
        }
        drop(writer);
        let log = RvdContainer::open(&path.0, ID).unwrap();
        let directory = log.recover_physical_log().unwrap().unwrap().directory;
        let reader = log.open_logical_stream(&directory, STREAM).unwrap();
        assert_eq!(
            reader.highest_operation_id(),
            if replacement.is_empty() { 3 } else { 4 }
        );
        let mut data = [0; 16];
        assert_eq!(reader.read_at(0, &mut data).unwrap(), expected.len());
        assert_eq!(&data[..expected.len()], expected);
    }
}

#[test]
fn tail_cut_hides_old_marked_records_and_publishes_the_requested_head() {
    for mark in [false, true] {
        let path = TempFile::new();
        let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, GEOMETRY).unwrap();
        {
            let mut stream = writer.create_logical_stream(STREAM).unwrap();
            for bytes in [b"aaaa", b"bbbb", b"cccc", b"dddd"] {
                stream.append(bytes).unwrap();
                stream.flush_with_marker().unwrap();
            }
            stream.truncate_head(5).unwrap();
            stream.truncate_tail(7).unwrap();
            stream.append(b"new").unwrap();
            if mark {
                stream.flush_with_marker().unwrap();
            } else {
                stream.flush().unwrap();
            }
        }
        drop(writer);
        let log = RvdContainer::open(&path.0, ID).unwrap();
        let directory = log.recover_physical_log().unwrap().unwrap().directory;
        let reader = log.open_logical_stream(&directory, STREAM).unwrap();
        assert_eq!(reader.head_truncation_position(), Some(5));
        assert_eq!(reader.highest_operation_id(), 6);
        let expected: &[u8] = if mark { b"bbnew" } else { b"bb" };
        let mut bytes = [0; 16];
        assert_eq!(reader.read_at(5, &mut bytes).unwrap(), expected.len());
        assert_eq!(&bytes[..expected.len()], expected);
    }
}

#[test]
fn head_publication_failure_does_not_trim_a_previously_durable_prefix() {
    let path = TempFile::new();
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, GEOMETRY).unwrap();
    {
        let mut stream = writer.create_logical_stream(STREAM).unwrap();
        // 216 users, four directory blocks and three stream checkpoint blocks.
        // The marker fits in the last available block but its directory does not.
        for _ in 0..216 {
            stream.append(b"a").unwrap();
            stream.flush_with_marker().unwrap();
        }
        stream.truncate_head(215).unwrap();
        stream.append(b"b").unwrap();
        assert_eq!(
            stream.flush_with_marker().unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        assert_eq!(stream.marked_position(), 216);
    }
    drop(writer);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    assert_eq!(directory.next_lsn, 223 * 4096);
    let reader = log.open_logical_stream(&directory, STREAM).unwrap();
    assert_eq!(reader.head_truncation_position(), None);
    let mut output = [0; 217];
    assert_eq!(reader.read_at(0, &mut output).unwrap(), 216);
    assert_eq!(output[..216], [b'a'; 216]);
}

#[test]
fn split_payload_wraps_without_touching_the_master_blocks() {
    let path = TempFile::new();
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, GEOMETRY).unwrap();
    writer.create_stream(ID).unwrap();
    let mut payload = [0; 9000];
    {
        let mut stream = writer.create_logical_stream(STREAM).unwrap();
        for i in 0..64 {
            if i > 1 {
                stream.truncate_head((i - 1) * 9000).unwrap();
            }
            for (offset, byte) in payload.iter_mut().enumerate() {
                *byte = ((i + offset as u64) % 251) as u8;
            }
            stream.append(&payload).unwrap();
            stream.flush_with_marker().unwrap();
        }
    }
    drop(writer);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    assert_eq!(log.valid_masters(), MasterBlocks::Both);
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let index = log.recover_stream_index(&directory, STREAM).unwrap();
    assert_eq!(index.asns[&(63 * 9000 + 1)].lsn, SIZE - 8192);
    let reader = log.open_logical_stream(&directory, STREAM).unwrap();
    let mut bytes = [0; 9000];
    assert_eq!(reader.read_at(63 * 9000, &mut bytes).unwrap(), bytes.len());
    assert_eq!(bytes, payload);
}

#[test]
fn preallocated_ring_keeps_its_reservation_through_reclaim_wrap_and_resume() {
    use std::os::unix::fs::MetadataExt;

    let path = TempFile::new();
    let mut writer = RvdWriter::create(
        &path.0,
        ID,
        "KTL",
        SIZE,
        GEOMETRY,
        LogCreationFlags::UseNonSparseFile,
    )
    .unwrap();
    let mut stream = writer.create_logical_stream(STREAM).unwrap();
    for i in 0..96_u64 {
        if i > 1 {
            stream.truncate_head((i - 1) * 9000).unwrap();
        }
        stream.append(&[i as u8; 9000]).unwrap();
        stream.flush_with_marker().unwrap();
    }
    drop(writer);
    let metadata = path.0.metadata().unwrap();
    assert!(metadata.blocks() * 512 >= metadata.len());
    let mut writer = RvdWriter::resume(&path.0, ID).unwrap();
    let mut stream = writer.resume_logical_stream(STREAM).unwrap();
    assert_eq!(stream.write_position(), 96 * 9000);
    let mut bytes = [0; 2];
    assert_eq!(stream.read_at(95 * 9000 - 1, &mut bytes).unwrap(), 2);
    assert_eq!(bytes, [94, 95]);
    stream.append(b"!").unwrap();
    stream.flush_with_marker().unwrap();
}

#[test]
fn reclamation_never_overwrites_a_different_stream() {
    let path = TempFile::new();
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, GEOMETRY).unwrap();
    writer.create_stream(ID).unwrap();
    writer.append(ID, 9, 1, b"pinned", &[3; BLOCK]).unwrap();
    let mut full = false;
    {
        let mut stream = writer.create_logical_stream(STREAM).unwrap();
        for _ in 0..100 {
            stream.truncate_head(stream.write_position()).unwrap();
            stream.append(&[9; 9000]).unwrap();
            match stream.flush_with_marker() {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::StorageFull => {
                    full = true;
                    break;
                }
                Err(error) => panic!("{error}"),
            }
        }
    }
    assert!(full);
    drop(writer);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let record = log
        .open_stream(&directory, ID)
        .unwrap()
        .read(9, ReadType::Exact)
        .unwrap();
    assert_eq!(record.metadata, b"pinned");
    assert_eq!(record.io_buffer, [3; BLOCK]);
}

#[test]
fn process_exit_after_repeated_ring_reuse_recovers_the_marked_window() {
    const CHILD: &str = "FUBE_LOG_TRIM_WRITER_PATH";
    const CHUNK: usize = 9000;
    const WRITES: usize = 200;
    if let Some(path) = std::env::var_os(CHILD) {
        let mut writer =
            RvdWriter::create_sparse(Path::new(&path), ID, "", SIZE, GEOMETRY).unwrap();
        let mut stream = writer.create_logical_stream(STREAM).unwrap();
        for i in 0..WRITES {
            if i > 1 {
                stream.truncate_head(((i - 1) * CHUNK + 17) as u64).unwrap();
            }
            stream.append(&[i as u8; CHUNK]).unwrap();
            stream.flush_with_marker().unwrap();
        }
        stream.append(b"not marked").unwrap();
        stream.flush().unwrap();
        std::process::exit(73);
    }
    let path = TempFile::new();
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::logical::process_exit_after_repeated_ring_reuse_recovers_the_marked_window",
        ])
        .env(CHILD, &path.0)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let log = RvdContainer::open(&path.0, ID).unwrap();
    assert_eq!(log.valid_masters(), MasterBlocks::Both);
    assert_eq!(log.file.metadata().unwrap().len(), SIZE + 8192);
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    assert!(directory.next_lsn > 3 * SIZE);
    assert!(directory.lowest_lsn > 2 * SIZE);
    let reader = log.open_logical_stream(&directory, STREAM).unwrap();
    let head = ((WRITES - 2) * CHUNK + 17) as u64;
    assert_eq!(reader.head_truncation_position(), Some(head));
    assert_eq!(reader.write_position(), (WRITES * CHUNK) as u64);
    let mut output = vec![0; 2 * CHUNK];
    assert_eq!(reader.read_at(head - 1, &mut output).unwrap(), 0);
    assert_eq!(reader.read_at(head, &mut output).unwrap(), 2 * CHUNK - 17);
    assert_eq!(output[..CHUNK - 17], [198; CHUNK - 17]);
    assert_eq!(output[CHUNK - 17..2 * CHUNK - 17], [199; CHUNK]);
    drop(log);
    {
        let mut writer = RvdWriter::resume(&path.0, ID).unwrap();
        let mut stream = writer.resume_logical_stream(STREAM).unwrap();
        assert_eq!(stream.head_truncation_position(), Some(head));
        assert_eq!(stream.write_position(), (WRITES * CHUNK) as u64);
        for i in WRITES..WRITES + 80 {
            stream.truncate_head(((i - 1) * CHUNK + 17) as u64).unwrap();
            stream.append(&[i as u8; CHUNK]).unwrap();
            stream.flush_with_marker().unwrap();
        }
    }
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let reader = log.open_logical_stream(&directory, STREAM).unwrap();
    assert_eq!(reader.highest_operation_id(), 281);
    assert_eq!(reader.write_position(), 280 * CHUNK as u64);
    assert_eq!(
        reader.read_at(279 * CHUNK as u64, &mut output).unwrap(),
        CHUNK
    );
    assert_eq!(output[..CHUNK], [23; CHUNK]);
}
