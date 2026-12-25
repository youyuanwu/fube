use super::*;

fn user(asn: u64, version: u64, truncation: u64) -> [u8; 40] {
    let mut bytes = [0; 40];
    bytes[8..16].copy_from_slice(&truncation.to_le_bytes());
    bytes[16..24].copy_from_slice(&NULL.to_le_bytes());
    bytes[24..32].copy_from_slice(&asn.to_le_bytes());
    bytes[32..40].copy_from_slice(&version.to_le_bytes());
    bytes
}

fn segment(count: u32, number: u32, mappings: &[(u64, u64, u64)], lsns: &[u64]) -> Vec<u8> {
    let mut data = user(0, 0, 0).to_vec();
    data[0] = 1;
    data[24..28].copy_from_slice(&count.to_le_bytes());
    data[28..32].copy_from_slice(&number.to_le_bytes());
    data[32..36].copy_from_slice(&(mappings.len() as u32).to_le_bytes());
    data[36..40].copy_from_slice(&(lsns.len() as u32).to_le_bytes());
    for &(asn, version, lsn) in mappings {
        for value in [asn, version, lsn, 4096] {
            data.extend_from_slice(&value.to_le_bytes());
        }
    }
    for &lsn in lsns {
        data.extend_from_slice(&lsn.to_le_bytes());
        data.extend_from_slice(&4096_u64.to_le_bytes());
    }
    data
}

fn directory(log: &RvdContainer, file: &File, low: u64, high: u64) -> StreamDirectory {
    let next = high + 4096;
    let rows = [row(CP, [0, 0, 4096]), row(USER, [low, high, next])];
    write(file, next, CP, [0, 0], 0, &table(&rows));
    log.recover_stream_directory(next).unwrap()
}

#[test]
fn backward_walk_preserves_higher_versions_and_out_of_order_truncation_bounds() {
    let (path, file, _) = fixture_file();
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = directory(&log, &file, 4095, 16384);
    write(&file, 4096, USER, [0, 0], 0, &user(30, 9, 0));
    write(&file, 8192, USER, [0, 4096], 0, &user(5, 1, 0));
    write(&file, 12288, USER, [0, 8192], 0, &user(30, 3, 0));
    write(&file, 16384, USER, [0, 12288], 0, &user(20, 4, 5));
    let index = log.recover_stream_index(&directory, ID).unwrap();
    assert_eq!(index.truncation_point, 5);
    assert_eq!(index.asns.keys().copied().collect::<Vec<_>>(), [20, 30]);
    assert_eq!(index.asns[&30].version, 9);
    assert_eq!(index.asns[&30].lsn, 4096);
    assert_eq!(index.asns[&20].lowest_lsn_of_higher_asns, 4096);
    assert_eq!(index.lsns.len(), 4);
    write(&file, 4096, USER, [0, 0], 0, &user(30, 3, 0));
    assert_eq!(
        log.recover_stream_index(&directory, ID).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn native_checkpoint_merges_newer_writes_without_reading_older_records() {
    let (path, file, _) = fixture_file();
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = directory(&log, &file, 4096, 20480);
    let mut checkpoint = segment(
        1,
        0,
        &[(1, 1, 4096), (7, 1, 12288), (10, 3, 8192)],
        &[4096, 8192, 12288],
    );
    checkpoint[8..16].copy_from_slice(&1_u64.to_le_bytes());
    write(&file, 16384, USER, [0, 12288], 0, &checkpoint);
    let mut crc = [0; 8];
    file.read_exact_at(&mut crc, 4096 + 16384 + 120).unwrap();
    // Native RvdLogUserStreamCheckPointRecordHeader and KChecksum::Crc64.
    assert_eq!(u64::from_le_bytes(crc), 0x0b6c_679c_321e_3731);
    write(&file, 20480, USER, [0, 16384], 0, &user(7, 2, 0));
    let index = log.recover_stream_index(&directory, ID).unwrap();
    assert_eq!(index.checkpoint_lsn, Some(16384));
    assert_eq!(index.asns.len(), 2);
    assert_eq!(index.asns[&7].lsn, 20480);
    assert_eq!(index.asns[&10].lsn, 8192);
    assert_eq!(index.asns[&7].lowest_lsn_of_higher_asns, 8192);
    write(&file, 20480, USER, [0, 16384], 0, &user(7, 2, u64::MAX));
    let truncated = log.recover_stream_index(&directory, ID).unwrap();
    assert!(truncated.asns.is_empty());
    assert_eq!(truncated.lsns.keys().copied().collect::<Vec<_>>(), [20480]);
}

#[test]
fn segmented_checkpoint_follows_backlinks_only_within_retained_stream() {
    let (path, file, mut master) = fixture_file();
    master.geometry = Geometry {
        max_streams: 2,
        max_record_size: 32768,
        max_queued_write_depth: 32768,
    };
    for offset in [0, SPACE + 4096] {
        file.write_all_at(&master.encode(offset), offset).unwrap();
    }
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let lsns: Vec<_> = (1..=172).map(|i| i * 4096_u64).collect();
    let mappings: Vec<_> = lsns.iter().map(|&lsn| (lsn / 4096, 1, lsn)).collect();
    let start = 173 * 4096;
    let last = start + 8192;
    let full = directory(&log, &file, 4096, last);
    write(
        &file,
        start,
        USER,
        [0, start - 4096],
        0,
        &segment(3, 0, &mappings[..122], &[]),
    );
    write(
        &file,
        start + 4096,
        USER,
        [0, start],
        0,
        &segment(3, 1, &mappings[122..], &lsns[..145]),
    );
    write(
        &file,
        last,
        USER,
        [0, start + 4096],
        0,
        &segment(3, 2, &[], &lsns[145..]),
    );
    let index = log.recover_stream_index(&full, ID).unwrap();
    assert_eq!(index.checkpoint_lsn, Some(start));
    assert_eq!(index.asns.len(), 172);
    assert_eq!(index.asns[&123].lsn, 123 * 4096);
    assert_eq!(index.lsns.len(), 173);
    assert!(index.lsns.contains_key(&last));
    assert!(!index.lsns.contains_key(&start));

    write(
        &file,
        start + 4096,
        USER,
        [0, start],
        0,
        &segment(3, 0, &[], &[]),
    );
    assert_eq!(
        log.recover_stream_index(&full, ID).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    let trimmed = directory(&log, &file, last - 1, last);
    let index = log.recover_stream_index(&trimmed, ID).unwrap();
    assert_eq!(index.checkpoint_lsn, Some(last));
    assert!(index.asns.is_empty());
}

#[test]
fn rejects_invalid_checkpoint_references_and_foreign_directories() {
    let (path, file, _) = fixture_file();
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = directory(&log, &file, 4096, 12288);
    let mut oversized = segment(1, 0, &[], &[]);
    oversized[32..36].copy_from_slice(&u32::MAX.to_le_bytes());
    for data in [
        oversized,
        segment(1, 0, &[(5, 1, 8192)], &[4096]),
        segment(1, 0, &[(5, 1, 12288)], &[12288]),
        segment(1, 0, &[], &[8192, 4096]),
        segment(2, 0, &[], &[]),
        segment(0, 0, &[], &[]),
    ] {
        write(&file, 12288, USER, [0, 8192], 0, &data);
        assert_eq!(
            log.recover_stream_index(&directory, ID).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    write(
        &file,
        12288,
        CP,
        [0, 0],
        0,
        &table(&[row(CP, [0, 0, 4096])]),
    );
    assert_eq!(
        log.recover_stream_index(&directory, ID).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    let other_path = TempFile::new();
    let other = RvdContainer::create_sparse(&other_path.0, ID, "", 16 * 16384, SMALL).unwrap();
    assert_eq!(
        other
            .recover_stream_index(&directory, ID)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
}
