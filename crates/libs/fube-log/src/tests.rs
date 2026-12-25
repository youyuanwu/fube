use super::*;
use std::path::PathBuf;

struct TempFile(PathBuf);

impl TempFile {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("fube-log-{}.log", Uuid::new_v4())))
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        match fs::remove_file(&self.0) {
            Err(e) if e.kind() != ErrorKind::NotFound => panic!("{e}"),
            _ => {}
        }
    }
}

const ID: Uuid = Uuid::from_u128(0x00112233_4455_6677_8899_aabbccddeeff);
const SPACE: u64 = 256 * 1024 * 1024;
const SMALL: Geometry = Geometry {
    max_streams: 2,
    max_record_size: 16384,
    max_queued_write_depth: 16384,
};

fn fixture() -> MasterBlock {
    let mut master = MasterBlock::new(
        Path::new("/tmp/log"),
        ID,
        "Winfab Dedicated Logical Log",
        SPACE,
        Geometry::default(),
    )
    .unwrap();
    master.signature = std::array::from_fn(|i| i as u8);
    master
}

#[test]
fn matches_native_master_checksums_including_location_and_wchar_truncation() {
    // Native RvdLogMasterBlock + KChecksum::Crc64, SF 887a7e5b, Linux -fshort-wchar.
    let master = fixture();
    for (position, checksum) in [
        (0, 0xa53b_ae67_8983_d2fe_u64),
        (SPACE + 4096, 0xae5d_42e4_23e1_38a5),
    ] {
        let block = master.encode(position);
        assert_eq!(block[1144..1152], checksum.to_le_bytes());
    }
}

#[test]
fn create_rounds_ring_without_replacing_an_existing_container() {
    let path = TempFile::new();
    let create = || RvdContainer::create_sparse(&path.0, ID, "shared", 16 * 16384 + 4096, SMALL);
    let created = create().unwrap();
    assert_eq!(created.master().file_size, 17 * 16384 + 8192);
    assert_eq!(create().unwrap_err().kind(), ErrorKind::AlreadyExists);
    let opened = RvdContainer::open(&path.0, ID).unwrap();
    assert_eq!(opened.master(), created.master());
    assert_eq!(opened.valid_masters(), MasterBlocks::Both);
    assert_eq!(
        RvdContainer::open(&path.0, Uuid::new_v4())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn rejects_invalid_sizes_and_geometry_before_publication() {
    let path = TempFile::new();
    let size = 16 * 16384;
    for (size, geometry) in [
        (size - 4096, SMALL),
        (size + 1, SMALL),
        (u64::MAX - 4095, SMALL),
        (
            size,
            Geometry {
                max_streams: 291,
                ..SMALL
            },
        ),
        (
            size,
            Geometry {
                max_streams: u32::MAX,
                ..SMALL
            },
        ),
        (
            size,
            Geometry {
                max_queued_write_depth: 0,
                ..SMALL
            },
        ),
        (
            size,
            Geometry {
                max_queued_write_depth: 5 * 16384,
                ..SMALL
            },
        ),
    ] {
        let result = RvdContainer::create_sparse(&path.0, ID, "", size, geometry);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
        assert!(!path.0.try_exists().unwrap());
    }
}

#[test]
fn recover_one_valid_master_but_never_mix_signatures_or_repair() {
    let path = TempFile::new();
    let log = RvdContainer::create_sparse(&path.0, ID, "", 16 * 16384, SMALL).unwrap();
    let trailer = log.master.file_size - BLOCK as u64;
    let open = || RvdContainer::open(&path.0, ID);
    let mut other = fixture();
    other.geometry = SMALL;
    other.file_size = log.master.file_size;
    log.file
        .write_all_at(&other.encode(trailer), trailer)
        .unwrap();
    let first = open().unwrap();
    assert_eq!(first.valid_masters(), MasterBlocks::HeaderOnly);
    assert_eq!(first.master(), log.master());
    log.file.write_all_at(&[1], 4095).unwrap();
    let second = open().unwrap();
    assert_eq!(second.valid_masters(), MasterBlocks::TrailerOnly);
    assert_eq!(second.master(), &other);
    log.file.write_all_at(&[1], trailer + 4095).unwrap();
    assert_eq!(open().unwrap_err().kind(), ErrorKind::InvalidData);
}

#[test]
fn rejects_misaligned_ring_even_with_two_checksummed_masters() {
    let path = TempFile::new();
    let file = File::create_new(&path.0).unwrap();
    let mut master = fixture();
    master.file_size += 4096;
    file.set_len(master.file_size).unwrap();
    for offset in [0, master.file_size - 4096] {
        file.write_all_at(&master.encode(offset), offset).unwrap();
    }
    assert_eq!(
        RvdContainer::open(&path.0, ID).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn validates_native_two_pass_record_crc_across_ring_wrap() {
    let path = TempFile::new();
    let master = fixture();
    let file = File::create_new(&path.0).unwrap();
    file.set_len(master.file_size).unwrap();
    for offset in [0, SPACE + 4096] {
        file.write_all_at(&master.encode(offset), offset).unwrap();
    }
    let lsn = SPACE - 4096;
    let mut record = [0; 8192];
    record[..8].copy_from_slice(&lsn.to_le_bytes());
    record[16..24].copy_from_slice(&(-1_i64).to_le_bytes());
    record[24..32].copy_from_slice(&4096_u64.to_le_bytes());
    record[32..48].copy_from_slice(&ID.to_bytes_le());
    record[48..52].copy_from_slice(&[1, 0, 1, 0]);
    record[56..72].copy_from_slice(&master.signature);
    record[72..76].copy_from_slice(&0x12345678_u32.to_le_bytes());
    record[88..92].copy_from_slice(&0xabcdef01_u32.to_le_bytes());
    record[104..108].copy_from_slice(&8192_u32.to_le_bytes());
    record[108..112].copy_from_slice(&4096_u32.to_le_bytes());
    record[112..116].copy_from_slice(&4000_u32.to_le_bytes());
    // Native RvdLogRecordHeader::ChecksumIsValid verified this checksum.
    record[120..128].copy_from_slice(&0x0fa8_6f39_e651_272f_u64.to_le_bytes());
    record[128..4128].fill(0x42);
    file.write_all_at(&record[..4096], SPACE).unwrap();
    file.write_all_at(&record[4096..], 4096).unwrap();
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let header = log.read_record_header(lsn).unwrap();
    assert_eq!(header.last_checkpoint_lsn, None);
    assert_eq!(header.previous_stream_lsn, Some(4096));
    assert_eq!(header.stream_id.as_fields().0, 0x12345678);
    assert_eq!(
        log.read_record_header(lsn + SPACE).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    file.write_all_at(&[1], 4128).unwrap();
    assert_eq!(log.read_record_header(lsn).unwrap(), header);
    file.write_all_at(&[1], 4127).unwrap();
    assert_eq!(
        log.read_record_header(lsn).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}
