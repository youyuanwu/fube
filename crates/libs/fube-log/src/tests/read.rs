use super::*;
use ReadType::*;

#[test]
fn asn_navigation_distinguishes_missing_anchors_from_strict_bounds() {
    let path = TempFile::new();
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", 16 * 16384, SMALL).unwrap();
    writer.create_stream(ID).unwrap();
    for asn in [30, 10, 20] {
        writer.append(ID, asn, 1, &[asn as u8], &[]).unwrap();
    }
    drop(writer);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let stream = log.open_stream(&directory, ID).unwrap();
    for (asn, mode, selected) in [
        (10, Next, 20),
        (30, Previous, 20),
        (15, NextFromSpecificAsn, 20),
        (15, PreviousFromSpecificAsn, 10),
        (20, NextFromSpecificAsn, 30),
        (20, PreviousFromSpecificAsn, 10),
        (0, NextFromSpecificAsn, 10),
        (u64::MAX, PreviousFromSpecificAsn, 30),
        (20, Containing, 20),
        (29, Containing, 20),
        (u64::MAX, Containing, 30),
    ] {
        let record = stream.read(asn, mode).unwrap();
        assert_eq!(record.asn, selected);
        assert_eq!(record.metadata, [selected as u8]);
    }
    for (asn, mode) in [
        (15, Exact),
        (15, Next),
        (15, Previous),
        (9, Containing),
        (30, Next),
        (10, Previous),
        (0, PreviousFromSpecificAsn),
        (u64::MAX, NextFromSpecificAsn),
    ] {
        assert_eq!(
            stream.read(asn, mode).unwrap_err().kind(),
            ErrorKind::NotFound
        );
    }
}

#[test]
fn multi_block_metadata_preserves_trailing_zeroes_and_excludes_padding() {
    let path = TempFile::new();
    let geometry = Geometry {
        max_streams: 2,
        max_record_size: 32768,
        max_queued_write_depth: 32768,
    };
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", 16 * 32768, geometry).unwrap();
    writer.create_stream(ID).unwrap();
    let mut data = vec![0x42; BLOCK + 9];
    data[BLOCK..].fill(0);
    let lsn = writer.append(ID, 10, 3, &data, &[7; BLOCK]).unwrap();
    writer.append(ID, 20, 1, &[], &[]).unwrap();
    drop(writer);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let stream = log.open_stream(&directory, ID).unwrap();
    let record = stream.read(10, Exact).unwrap();
    assert_eq!(record.metadata, data);
    assert_eq!(record.io_buffer, [7; BLOCK]);

    // The first record predates the recovery verification window.
    let file = OpenOptions::new().write(true).open(&path.0).unwrap();
    file.write_all_at(&[0], lsn + 3 * BLOCK as u64).unwrap();
    let recovered = log.recover_physical_log().unwrap().unwrap();
    let stream = log.open_stream(&recovered.directory, ID).unwrap();
    assert_eq!(
        stream.read(10, Exact).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(stream.read(10, Next).unwrap().asn, 20);
}

#[test]
fn reads_skip_truncated_asns_but_do_not_treat_them_as_navigation_anchors() {
    let (path, file, _) = fixture_file();
    let stream = (ID, Uuid::from_u128(0xb81bf9ba_cda3_45ae_adbb_09cac3b11c01));
    let snapshot = table(&[row(CP, [NULL; 3]), row(stream, [NULL; 3])]);
    write(&file, 0, CP, [NULL; 2], 0, &snapshot);
    let mut data = [0; 64];
    data[40..48].copy_from_slice(&0xabbadaba_u64.to_le_bytes());
    data[56..60].copy_from_slice(&192_u32.to_le_bytes());
    data[24..32].copy_from_slice(&10_u64.to_le_bytes());
    write(&file, 4096, stream, [0, NULL], 0, &data);
    data[8..16].copy_from_slice(&10_u64.to_le_bytes());
    data[24..32].copy_from_slice(&30_u64.to_le_bytes());
    write(&file, 8192, stream, [0, 4096], 0, &data);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recovered = log.recover_physical_log().unwrap().unwrap();
    let reader = log.open_stream(&recovered.directory, ID).unwrap();
    for mode in [Exact, Next, Containing] {
        assert_eq!(
            reader.read(10, mode).unwrap_err().kind(),
            ErrorKind::NotFound
        );
    }
    assert_eq!(reader.read(10, NextFromSpecificAsn).unwrap().asn, 30);
}

#[test]
fn valid_header_crc_cannot_override_index_identity_or_metadata_bounds() {
    let (path, file, _) = fixture_file();
    let stream = (ID, Uuid::from_u128(0xb81bf9ba_cda3_45ae_adbb_09cac3b11c01));
    write(
        &file,
        0,
        CP,
        [NULL; 2],
        0,
        &table(&[row(CP, [NULL; 3]), row(stream, [NULL; 3])]),
    );
    let mut data = [0; 64];
    data[24..32].copy_from_slice(&10_u64.to_le_bytes());
    data[32..40].copy_from_slice(&3_u64.to_le_bytes());
    data[40..48].copy_from_slice(&0xabbadaba_u64.to_le_bytes());
    data[56..60].copy_from_slice(&192_u32.to_le_bytes());
    write(&file, 4096, stream, [0, NULL], 0, &data);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_stream_directory(4096).unwrap();
    let reader = log.open_stream(&directory, ID).unwrap();
    reader.read(10, Exact).unwrap();
    for (offset, byte) in [(4, 1), (24, 11), (32, 2), (40, 0), (56, 191), (56, 193)] {
        let mut changed = data;
        changed[offset] = byte;
        write(&file, 4096, stream, [0, NULL], 0, &changed);
        assert_eq!(
            reader.read(10, Exact).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
}
