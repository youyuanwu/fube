use super::*;
use std::process::{Command, Stdio};

const SIZE: u64 = 16 * 16384;
const FIRST: Uuid = Uuid::from_u128(0x100);
const SECOND: Uuid = Uuid::from_u128(0x200);

#[test]
fn dedicated_container_requires_one_stream_and_the_locked_file() {
    let path = TempFile::new();
    let other = TempFile::new();
    let mut writer = RvdWriter::create_sparse(
        &path.0,
        ID,
        "default",
        SIZE,
        Geometry {
            max_streams: 3,
            ..SMALL
        },
    )
    .unwrap();
    assert!(writer.dedicated_stream(&path.0).is_err());
    assert_eq!(writer.dedicated_stream_if_present(&path.0).unwrap(), None);
    writer.create_stream(FIRST).unwrap();
    assert_eq!(writer.dedicated_stream(&path.0).unwrap(), FIRST);
    writer.check_dedicated(&path.0, FIRST).unwrap();
    assert!(writer.check_dedicated(&path.0, SECOND).is_err());
    std::fs::write(&other.0, b"unrelated").unwrap();
    assert!(writer.check_dedicated(&other.0, FIRST).is_err());
    writer.create_stream(SECOND).unwrap();
    assert!(writer.dedicated_stream_if_present(&path.0).is_err());
    assert!(writer.dedicated_stream(&path.0).is_err());
    assert!(writer.check_dedicated(&path.0, FIRST).is_err());
}

#[test]
fn process_exit_after_durable_appends_recovers_both_streams() {
    const CHILD: &str = "FUBE_LOG_NEW_WRITER_PATH";
    if let Some(path) = std::env::var_os(CHILD) {
        let geometry = Geometry {
            max_streams: 3,
            ..SMALL
        };
        let mut writer =
            RvdWriter::create_sparse(Path::new(&path), ID, "default", SIZE, geometry).unwrap();
        writer.create_stream(FIRST).unwrap();
        assert_eq!(
            writer.append(FIRST, 15, 3, b"first", &[7; BLOCK]).unwrap(),
            4096
        );
        writer.create_stream(SECOND).unwrap();
        assert_eq!(writer.append(SECOND, 15, 1, b"second", &[]).unwrap(), 20480);
        assert_eq!(
            writer.append(FIRST, 15, 4, b"new", &[8; BLOCK]).unwrap(),
            28672
        );
        std::process::exit(73);
    }
    let path = TempFile::new();
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::writer::process_exit_after_durable_appends_recovers_both_streams",
        ])
        .env(CHILD, &path.0)
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recovered = log.recover_physical_log().unwrap().unwrap();
    let directory = recovered.directory;
    assert_eq!(directory.checkpoint_lsn, 16384);
    assert_eq!(directory.next_lsn, 36864);
    let first = log.open_stream(&directory, FIRST).unwrap();
    let second = log.open_stream(&directory, SECOND).unwrap();
    assert_eq!(first.index().checkpoint_lsn, Some(12288));
    assert_eq!(second.index().checkpoint_lsn, Some(24576));
    let latest = first.read(15, ReadType::Exact).unwrap();
    assert_eq!((latest.version, latest.lsn), (4, 28672));
    assert_eq!(latest.metadata, b"new");
    assert_eq!(latest.io_buffer, [8; BLOCK]);
    let separate = second.read(15, ReadType::Exact).unwrap();
    assert_eq!((separate.version, separate.lsn), (1, 20480));
    assert_eq!(separate.metadata, b"second");
    assert!(separate.io_buffer.is_empty());
    let header = log.read_record_header(28672).unwrap();
    assert_eq!(header.highest_completed_lsn, Some(24576));
    assert_eq!(header.previous_stream_lsn, Some(12288));
    assert_eq!(header.last_checkpoint_lsn, Some(16384));
    let mut bytes = [0; 2 * BLOCK];
    log.file.read_exact_at(&mut bytes, 4096 + 28672).unwrap();
    assert_eq!(bytes[184..188], 195_u32.to_le_bytes());
    assert_eq!(&bytes[192..195], b"new");
    assert_eq!(bytes[BLOCK..], [8; BLOCK]);
    assert!(
        matches!(RvdWriter::create_sparse(&path.0, ID, "", SIZE, SMALL),
        Err(e) if e.kind() == ErrorKind::AlreadyExists)
    );
    drop(log);
    let mut resumed = RvdWriter::resume(&path.0, ID).unwrap();
    assert_eq!(
        resumed.append(FIRST, 15, 4, &[], &[]).unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(
        resumed.append(SECOND, 15, 2, b"updated", &[]).unwrap(),
        directory.next_lsn
    );
    drop(resumed);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let record = log
        .open_stream(&directory, SECOND)
        .unwrap()
        .read(15, ReadType::Exact)
        .unwrap();
    assert_eq!(record.metadata, b"updated");
    let header = log.read_record_header(record.lsn).unwrap();
    assert_eq!(header.previous_stream_lsn, Some(24576));
    assert_eq!(header.highest_completed_lsn, Some(28672));
}

#[test]
fn preflight_failures_consume_no_space_or_versions() {
    let path = TempFile::new();
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, SMALL).unwrap();
    for id in [Uuid::nil(), Uuid::from_u128(1), CHECKPOINT_STREAM_ID] {
        assert_eq!(
            writer.create_stream(id).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    writer.create_stream(FIRST).unwrap();
    assert_eq!(
        writer.create_stream(FIRST).unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(
        writer.create_stream(SECOND).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(
        writer.append(SECOND, 1, 1, &[], &[]).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    for (asn, meta, io) in [
        (0, 0, 0),
        (u64::MAX, 0, 0),
        (1, 3905, 0),
        (1, 0, 1),
        (1, 0, 8192),
    ] {
        assert_eq!(
            writer
                .append(FIRST, asn, 5, &vec![0; meta], &vec![0; io])
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
    }
    assert_eq!(
        writer.append(FIRST, 1, 5, &[1; 3904], &[9; BLOCK]).unwrap(),
        4096
    );
    for version in [4, 5] {
        assert_eq!(
            writer
                .append(FIRST, 1, version, &[], &[])
                .unwrap_err()
                .kind(),
            ErrorKind::AlreadyExists
        );
    }
    assert_eq!(writer.append(FIRST, 1, 6, &[], &[]).unwrap(), 16384);
}

#[test]
fn periodic_checkpoints_and_free_space_reserve_survive_reopen() {
    let path = TempFile::new();
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, SMALL).unwrap();
    writer.create_stream(FIRST).unwrap();
    // 49 user records + initial and three periodic directory records + two stream checkpoints.
    for asn in 1..=49 {
        writer.append(FIRST, asn, 1, &[], &[]).unwrap();
    }
    assert_eq!(
        writer
            .append(FIRST, 50, 1, &[], &[0; BLOCK])
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(writer.append(FIRST, 50, 1, &[], &[]).unwrap(), 55 * 4096);
    assert_eq!(
        writer.append(FIRST, 51, 1, &[], &[]).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    drop(writer);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    assert_eq!(directory.next_lsn, SIZE - 2 * 16384);
    assert_eq!(directory.checkpoint_lsn, 51 * 4096);
    let index = log.recover_stream_index(&directory, FIRST).unwrap();
    assert_eq!(index.checkpoint_lsn, Some(36 * 4096));
    assert_eq!(index.asns.len(), 50);
    assert_eq!(index.asns[&50].lsn, 55 * 4096);
}

#[test]
fn full_log_rejects_a_user_record_that_fits_without_its_required_checkpoint() {
    let path = TempFile::new();
    let geometry = Geometry {
        max_streams: 3,
        ..SMALL
    };
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", SIZE, geometry).unwrap();
    writer.create_stream(FIRST).unwrap();
    writer.create_stream(SECOND).unwrap();
    for asn in 1..=48 {
        writer.append(FIRST, asn, 1, &[], &[]).unwrap();
    }
    assert_eq!(
        writer.append(SECOND, 1, 1, &[], &[]).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    drop(writer);

    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recovered = log.recover_physical_log().unwrap().unwrap();
    assert_eq!(recovered.directory.next_lsn, 55 * 4096);
    assert_eq!(recovered.directory.streams[&SECOND].highest_lsn, None);
    assert!(log
        .recover_stream_index(&recovered.directory, SECOND)
        .unwrap()
        .asns
        .is_empty());
}

#[test]
fn multipart_checkpoints_accept_a_record_limit_not_divisible_by_eight_blocks() {
    let path = TempFile::new();
    let geometry = Geometry {
        max_streams: 2,
        max_record_size: 132 << 10,
        max_queued_write_depth: 132 << 10,
    };
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", 8 << 20, geometry).unwrap();
    writer.create_stream(FIRST).unwrap();
    for asn in 1..=850 {
        writer.append(FIRST, asn, 1, &[], &[]).unwrap();
    }
    drop(writer);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let index = log.recover_stream_index(&directory, FIRST).unwrap();
    assert_eq!(index.asns.len(), 850);
    assert!(!index.lsns.contains_key(&index.checkpoint_lsn.unwrap()));
}

#[test]
fn large_stream_checkpoint_round_trips_all_versions_and_segments() {
    let path = TempFile::new();
    let geometry = Geometry {
        max_streams: 2,
        max_record_size: 32768,
        max_queued_write_depth: 32768,
    };
    let mut writer = RvdWriter::create_sparse(&path.0, ID, "", 2 << 20, geometry).unwrap();
    writer.create_stream(FIRST).unwrap();
    let mut positions = Vec::new();
    for asn in (1..=212).rev() {
        positions.push(writer.append(FIRST, asn, 1, &[], &[]).unwrap());
    }
    let replacement = writer.append(FIRST, 211, 2, &[], &[]).unwrap();
    drop(writer);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let recovered = log.recover_physical_log().unwrap().unwrap();
    let index = log
        .recover_stream_index(&recovered.directory, FIRST)
        .unwrap();
    assert_eq!(index.asns.len(), 212);
    for (asn, position) in (1..=212).rev().zip(positions) {
        assert_eq!(
            index.asns[&asn].lsn,
            if asn == 211 { replacement } else { position }
        );
    }
    let start = index.checkpoint_lsn.unwrap();
    assert!(!index.lsns.contains_key(&start));
    assert!(index.lsns.contains_key(&(start + 8192)));
    drop(log);
    let mut writer = RvdWriter::resume(&path.0, ID).unwrap();
    for asn in 213..=300 {
        writer.append(FIRST, asn, 1, &[], &[]).unwrap();
    }
    drop(writer);
    let log = RvdContainer::open(&path.0, ID).unwrap();
    let directory = log.recover_physical_log().unwrap().unwrap().directory;
    let stream = log.open_stream(&directory, FIRST).unwrap();
    assert!(stream.index().checkpoint_lsn.unwrap() > start);
    assert_eq!(stream.read(211, ReadType::Exact).unwrap().version, 2);
    assert_eq!(stream.index().asns.len(), 300);
}
