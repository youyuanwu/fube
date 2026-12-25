use super::*;
use std::process::{Command, Stdio};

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
