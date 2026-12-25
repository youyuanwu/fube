use super::*;
use std::path::PathBuf;

pub(super) struct TempFile(pub(super) PathBuf);

impl TempFile {
    pub(super) fn new() -> Self {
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

fn fixture_file() -> (TempFile, File, MasterBlock) {
    let path = TempFile::new();
    let master = fixture();
    let file = File::create_new(&path.0).unwrap();
    file.set_len(master.file_size).unwrap();
    for offset in [0, SPACE + 4096] {
        file.write_all_at(&master.encode(offset), offset).unwrap();
    }
    (path, file, master)
}

#[test]
fn validates_native_two_pass_record_crc_across_ring_wrap() {
    let (path, file, master) = fixture_file();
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

mod logical;
mod read;
mod recovery;
mod resume;
mod stream;
mod writer;

const CP: (Uuid, Uuid) = (
    Uuid::from_u128(0xc9dc46e5_b669_4a25_a9e2_0dff3d95c163),
    Uuid::from_u128(0x4d92bfd4_169d_4cd7_8229_9e9ba0108d67),
);
const USER: (Uuid, Uuid) = (ID, Uuid::from_u128(0x1234));
const NULL: u64 = u64::MAX;

fn row(stream: (Uuid, Uuid), limits: [u64; 3]) -> [u8; 56] {
    let mut bytes = [0; 56];
    bytes[..16].copy_from_slice(&stream.0.to_bytes_le());
    bytes[16..32].copy_from_slice(&stream.1.to_bytes_le());
    for (slot, lsn) in bytes[32..].as_chunks_mut::<8>().0.iter_mut().zip(limits) {
        *slot = lsn.to_le_bytes();
    }
    bytes
}

fn table(rows: &[[u8; 56]]) -> Vec<u8> {
    let mut data = (rows.len() as u64).to_le_bytes().to_vec();
    data.extend_from_slice(rows.as_flattened());
    data
}

fn write(
    file: &File,
    lsn: u64,
    stream: (Uuid, Uuid),
    links: [u64; 2],
    payload_size: u32,
    metadata: &[u8],
) {
    write_record(
        file,
        lsn,
        stream,
        [NULL, links[0], links[1]],
        payload_size,
        metadata,
    );
}

fn write_record(
    file: &File,
    lsn: u64,
    stream: (Uuid, Uuid),
    links: [u64; 3],
    payload_size: u32,
    metadata: &[u8],
) {
    let length = 128 + metadata.len();
    let size = length.next_multiple_of(BLOCK);
    let mut bytes = vec![0; size];
    bytes[..8].copy_from_slice(&lsn.to_le_bytes());
    for (slot, link) in bytes[8..32].as_chunks_mut::<8>().0.iter_mut().zip(links) {
        *slot = link.to_le_bytes();
    }
    bytes[32..48].copy_from_slice(&ID.to_bytes_le());
    bytes[48..52].copy_from_slice(&[1, 0, 1, 0]);
    bytes[56..72].copy_from_slice(&fixture().signature);
    bytes[72..88].copy_from_slice(&stream.0.to_bytes_le());
    bytes[88..104].copy_from_slice(&stream.1.to_bytes_le());
    bytes[104..108].copy_from_slice(&(size as u32).to_le_bytes());
    bytes[108..112].copy_from_slice(&payload_size.to_le_bytes());
    bytes[112..116].copy_from_slice(&(metadata.len() as u32).to_le_bytes());
    bytes[128..length].copy_from_slice(metadata);
    let checksum = crc64(crc64(0, &bytes[32..length]), &bytes[..32]);
    bytes[120..128].copy_from_slice(&checksum.to_le_bytes());
    for (index, block) in bytes.as_chunks::<BLOCK>().0.iter().enumerate() {
        let offset = (lsn + (index * BLOCK) as u64) % SPACE;
        file.write_all_at(block, BLOCK as u64 + offset).unwrap();
    }
}

mod directory {
    use super::*;

    #[test]
    fn first_checkpoint_and_completed_prefix_with_uncheckpointed_truncation() {
        let (path, file, _) = fixture_file();
        let snapshot = table(&[row(CP, [NULL; 3]), row(USER, [NULL; 3])]);
        write(&file, 0, CP, [NULL; 2], 0, &snapshot);
        // Native RvdLogPhysicalCheckpointRecord with these two stream slots.
        let mut checksum = [0; 8];
        file.read_exact_at(&mut checksum, 4096 + 120).unwrap();
        assert_eq!(u64::from_le_bytes(checksum), 0xbda2_707b_af10_b7ee);
        write(&file, 4096, USER, [0, NULL], 4096, &[0; 40]);
        write(&file, 12288, USER, [0, 4096], 0, &[0; 40]);
        write(&file, 16384, USER, [0, NULL], 0, &[0; 40]);
        let log = RvdContainer::open(&path.0, ID).unwrap();
        let initial = log.recover_stream_directory(0).unwrap();
        assert_eq!(initial.streams[&CP.0].lowest_lsn, Some(0));
        assert_eq!(initial.streams[&CP.0].highest_lsn, Some(0));
        assert_eq!(initial.streams[&CP.0].next_lsn, Some(4096));
        assert_eq!(initial.streams[&USER.0].next_lsn, None);
        let before = log.recover_stream_directory(12288).unwrap();
        assert_eq!(before.streams[&USER.0].lowest_lsn, Some(4096));
        assert_eq!(before.streams[&USER.0].highest_lsn, Some(12288));
        assert_eq!(before.next_lsn, 16384);
        let after = log.recover_stream_directory(16384).unwrap();
        assert_eq!(after.streams[&USER.0].lowest_lsn, Some(16384));
        assert_eq!(after.lowest_lsn, 0);
        assert_eq!(after.next_lsn, 20480);
    }

    #[test]
    fn wrapped_table_filters_reserved_slots_and_keeps_the_split_final_row() {
        let (path, file, _) = fixture_file();
        let cp = SPACE - 4096;
        let previous = cp - 8192;
        let mut rows = vec![[0; 56]; 71];
        rows[0] = row(CP, [previous, previous, previous + 4096]);
        rows[1] = row((Uuid::from_u128(1), USER.1), [1, 2, 3]);
        rows[2] = row((USER.0, Uuid::from_u128(2)), [3, 2, 1]);
        rows[70] = row(USER, [cp - 4097, cp - 4096, cp]);
        write(&file, cp, CP, [previous; 2], 0, &table(&rows));
        write(&file, SPACE + 4096, USER, [cp, cp - 4096], 0, &[0; 40]);
        let log = RvdContainer::open(&path.0, ID).unwrap();
        let directory = log.recover_stream_directory(SPACE + 4096).unwrap();
        assert_eq!(directory.streams.len(), 2);
        assert_eq!(directory.lowest_lsn, previous);
        assert_eq!(directory.streams[&CP.0].next_lsn, Some(SPACE + 4096));
        assert_eq!(directory.streams[&USER.0].lowest_lsn, Some(cp - 4097));
        assert_eq!(directory.streams[&USER.0].next_lsn, Some(SPACE + 8192));
        file.write_all_at(&[1], 4096).unwrap();
        assert_eq!(
            log.recover_stream_directory(cp).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }

    #[test]
    fn valid_crc_does_not_excuse_malformed_tables_or_broken_chains() {
        let (path, file, _) = fixture_file();
        let log = RvdContainer::open(&path.0, ID).unwrap();
        let cp = row(CP, [NULL; 3]);
        let user = row(USER, [NULL; 3]);
        let invalid_at = |lsn| {
            assert_eq!(
                log.recover_stream_directory(lsn).unwrap_err().kind(),
                ErrorKind::InvalidData
            )
        };
        for data in [
            table(&[user]),
            table(&[cp, cp]),
            table(&[cp, user, user]),
            table(&[row(CP, [0; 3])]),
            table(&[cp, row(USER, [0, 0, 4096])]),
            table(&[cp, row(USER, [NULL, 0, 0])]),
            table(&[cp])[..63].to_vec(),
            u64::MAX.to_le_bytes().to_vec(),
        ] {
            write(&file, 0, CP, [NULL; 2], 0, &data);
            invalid_at(0);
        }
        write(&file, 0, CP, [NULL; 2], 0, &table(&[cp, user]));
        write(&file, 4096, USER, [0, NULL], 0, &[0; 40]);
        write(&file, 8192, USER, [0, 0], 0, &[0; 40]);
        write(&file, 12288, USER, [0, 8192], 0, &[0; 40]);
        invalid_at(12288);
        write(&file, 8192, (USER.0, ID), [0, 4096], 0, &[0; 40]);
        invalid_at(8192);
        write(&file, 8192, USER, [0, 4096], 4096, &[0; 40]);
        invalid_at(12288);
    }
}
