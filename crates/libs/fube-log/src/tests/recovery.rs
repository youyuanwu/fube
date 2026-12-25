use super::*;
use std::{
    os::fd::AsFd,
    process::{Command, Stdio},
};

const LOGICAL: (Uuid, Uuid) = (ID, Uuid::from_u128(0x99847eb8_b2ca_47c5_8919_62d16f3694a8));

fn metadata(payload: &[u8]) -> [u8; 64] {
    let mut bytes = [0; 64];
    bytes[40..48].copy_from_slice(&0xabbadaba_u64.to_le_bytes());
    bytes[48..56].copy_from_slice(&crc64(0, payload).to_le_bytes());
    bytes[56..60].copy_from_slice(&192_u32.to_le_bytes());
    bytes
}

fn initial(file: &File) {
    let snapshot = table(&[row(CP, [NULL; 3]), row(LOGICAL, [NULL; 3])]);
    write(file, 0, CP, [NULL; 2], 0, &snapshot);
}

#[test]
fn zero_ring_is_empty_but_damage_is_not() {
    let (path, file, _) = fixture_file();
    let log = RvdContainer::open(&path.0, ID).unwrap();
    assert!(log.recover_physical_log().unwrap().is_none());
    file.write_all_at(&[1], SPACE - 4096).unwrap();
    assert_eq!(
        log.recover_physical_log().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    initial(&file);
    file.write_all_at(&[1], 8192).unwrap();
    assert_eq!(
        log.recover_physical_log().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn later_parallel_write_cannot_bridge_a_hole() {
    let (path, file, _) = fixture_file();
    initial(&file);
    write_record(&file, 4096, LOGICAL, [0, 0, NULL], 0, &metadata(&[]));
    write_record(&file, 12288, LOGICAL, [0, 0, 8192], 0, &metadata(&[]));
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recover = || log.recover_physical_log().unwrap().unwrap();
    let before = recover();
    assert_eq!(before.highest_record_lsn, 12288);
    assert_eq!(before.highest_completed_lsn, 4096);
    assert_eq!(before.directory.next_lsn, 8192);
    drop(log);
    assert!(matches!(RvdWriter::resume(&path.0, ID), Err(e) if e.kind() == ErrorKind::InvalidData));
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recover = || log.recover_physical_log().unwrap().unwrap();

    // The later writer already observed completion at 4096. A damaged
    // payload there is corruption, not an excuse to return the earlier CP.
    write_record(&file, 12288, LOGICAL, [4096, 0, 8192], 0, &metadata(&[]));
    write_record(&file, 4096, LOGICAL, [0, 0, NULL], 0, &metadata(&[7]));
    assert_eq!(
        log.recover_physical_log().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    write_record(&file, 4096, LOGICAL, [0, 0, NULL], 0, &metadata(&[]));
    write_record(&file, 12288, LOGICAL, [8192, 0, 8192], 0, &metadata(&[]));
    assert_eq!(
        log.recover_physical_log().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    write_record(&file, 8192, LOGICAL, [0, 0, 4096], 0, &metadata(&[]));
    let after = recover();
    assert_eq!(after.highest_completed_lsn, 12288);
    assert_eq!(after.directory.next_lsn, 16384);
}

#[test]
fn process_exit_with_incomplete_payload_recovers_only_verified_prefix() {
    const CHILD: &str = "FUBE_LOG_CRASH_WRITER";
    if std::env::var_os(CHILD).is_some() {
        let file = File::from(io::stdin().as_fd().try_clone_to_owned().unwrap());
        initial(&file);
        let mut first = metadata(&[]);
        first[24..32].copy_from_slice(&1_u64.to_le_bytes());
        first[32..40].copy_from_slice(&5_u64.to_le_bytes());
        write_record(&file, 4096, LOGICAL, [0, 0, NULL], 0, &first);
        file.sync_all().unwrap();
        let mut torn = metadata(&[7; BLOCK]);
        torn[24..32].copy_from_slice(&1_u64.to_le_bytes());
        torn[32..40].copy_from_slice(&6_u64.to_le_bytes());
        write_record(&file, 8192, LOGICAL, [4096, 0, 4096], 4096, &torn);
        file.write_all_at(&[7; BLOCK / 2], 16384).unwrap();
        // Bypass destructors with the header intact and only half the I/O buffer written.
        std::process::exit(73);
    }
    let (path, file, _) = fixture_file();
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::recovery::process_exit_with_incomplete_payload_recovers_only_verified_prefix",
        ])
        .env(CHILD, "1")
        .stdin(Stdio::from(file))
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recovered = log.recover_physical_log().unwrap().unwrap();
    assert_eq!(recovered.highest_record_lsn, 8192);
    assert_eq!(recovered.highest_completed_lsn, 4096);
    assert_eq!(recovered.directory.next_lsn, 8192);
    assert_eq!(recovered.directory.streams[&ID].highest_lsn, Some(4096));
    let stream = log.open_stream(&recovered.directory, ID).unwrap();
    let record = stream.read(1, ReadType::Exact).unwrap();
    assert_eq!((record.version, record.lsn), (5, 4096));
    assert!(record.metadata.is_empty() && record.io_buffer.is_empty());
    assert!(log.read_record_header(8192).is_ok());
    drop(log);
    assert!(matches!(RvdWriter::resume(&path.0, ID), Err(e) if e.kind() == ErrorKind::InvalidData));
    let log = RvdContainer::open(&path.0, ID).unwrap();
    assert!(log.read_record_header(8192).is_ok());
}

#[test]
fn verifies_wrapped_io_and_rejects_a_damaged_completion_anchor() {
    let (path, file, _) = fixture_file();
    let cp = SPACE - 12288;
    let previous = cp - 4096;
    let snapshot = table(&[row(CP, [previous, previous, cp]), row(LOGICAL, [NULL; 3])]);
    write(&file, cp, CP, [previous; 2], 0, &snapshot);
    let mut payload = [9; 8192];
    payload[BLOCK..].fill(13);
    // KtlLogVerify::ComputeRecordVerification over two KIoBuffer elements.
    let mut verification = metadata(&[]);
    verification[24..32].copy_from_slice(&15_u64.to_le_bytes());
    verification[48..56].copy_from_slice(&0xc0ea_ae68_a46e_61fb_u64.to_le_bytes());
    let user = cp + 4096;
    write_record(&file, user, LOGICAL, [cp, cp, NULL], 8192, &verification);
    file.write_all_at(&payload[..BLOCK], SPACE).unwrap();
    file.write_all_at(&payload[BLOCK..], 4096).unwrap();
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recover = || log.recover_physical_log().unwrap().unwrap();
    write_record(&file, 4096, LOGICAL, [0, 0, NULL], 0, &metadata(&[]));
    let directory = recover().directory;
    assert_eq!(directory.next_lsn, SPACE + 4096);
    let stream = log.open_stream(&directory, ID).unwrap();
    assert_eq!(stream.read(15, ReadType::Exact).unwrap().io_buffer, payload);
    file.write_all_at(&[0], 4096).unwrap();
    assert_eq!(
        stream.read(15, ReadType::Exact).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(recover().highest_completed_lsn, cp);
    write_record(
        &file,
        SPACE + 4096,
        LOGICAL,
        [user, cp, user],
        0,
        &metadata(&[]),
    );
    assert_eq!(
        log.recover_physical_log().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn empty_user_payload_requires_a_verifier_but_stream_checkpoints_do_not() {
    let (path, file, _) = fixture_file();
    initial(&file);
    write_record(&file, 4096, LOGICAL, [0, 0, NULL], 0, &[0; 40]);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recover = || log.recover_physical_log().unwrap().unwrap();
    assert_eq!(recover().highest_completed_lsn, 0);
    let mut checkpoint = [0; 40];
    checkpoint[0] = 1;
    checkpoint[24] = 1;
    write_record(&file, 4096, LOGICAL, [0, 0, NULL], 0, &checkpoint);
    assert_eq!(recover().highest_completed_lsn, 4096);
    write_record(&file, 8192, USER, [0, 0, 4096], 0, &metadata(&[]));
    assert_eq!(
        log.recover_physical_log().unwrap_err().kind(),
        ErrorKind::Unsupported
    );
}
