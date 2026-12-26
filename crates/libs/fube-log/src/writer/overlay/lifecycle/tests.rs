use super::*;
use std::{os::unix::fs::FileExt, process::Command};

const SHARED: Uuid = Uuid::from_u128(101);
const FIRST: Uuid = Uuid::from_u128(102);
const SECOND: Uuid = Uuid::from_u128(103);
const BACKUP: Uuid = Uuid::from_u128(104);
const SIBLING: Uuid = Uuid::from_u128(105);
const SIZE: u64 = 1 << 20;
const GEOMETRY: Geometry = Geometry {
    max_streams: 64,
    max_record_size: 65536,
    max_queued_write_depth: 65536,
};

struct Files(PathBuf);

impl Files {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("fube-overlay-{}", Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        Self(root)
    }

    fn path(&self, id: Uuid) -> PathBuf {
        self.0.join(format!("{id}.log"))
    }

    fn create(&self) -> OverlayLog {
        OverlayLog::create_sparse(&self.path(SHARED), SHARED, SIZE, GEOMETRY).unwrap()
    }

    fn add(&self, log: &mut OverlayLog, id: Uuid) -> LogicalLogWriter<'static> {
        log.create_logical_stream(
            id,
            &self.path(id),
            SIZE,
            GEOMETRY.max_record_size,
            BLOCK as u32,
        )
        .unwrap()
    }

    fn open(&self) -> OverlayLog {
        OverlayLog::resume(&self.path(SHARED), SHARED).unwrap()
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        for id in [SHARED, FIRST, SECOND, BACKUP, SIBLING] {
            let _ = fs::remove_file(self.path(id));
            let _ = fs::remove_file(mbinfo::path(&self.path(id)));
        }
        let _ = fs::remove_dir(&self.0);
    }
}

fn mark(stream: &mut LogicalLogWriter<'_>, bytes: &[u8]) {
    stream.append(bytes).unwrap();
    stream.flush_with_marker().unwrap();
    stream.drain().unwrap();
}

#[test]
fn aliases_are_one_to_one_case_sensitive_and_persistent() {
    let files = Files::new();
    let mut log = files.create();
    let mut first = files.add(&mut log, FIRST);
    let mut second = files.add(&mut log, SECOND);
    mark(&mut first, b"first");
    mark(&mut second, b"second");
    log.assign_alias("current", FIRST).unwrap();
    log.assign_alias("Current", SECOND).unwrap();
    assert_eq!(
        log.assign_alias("current", SIBLING).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(log.resolve_alias("current").unwrap(), Some(FIRST));
    assert_eq!(log.resolve_alias("Current").unwrap(), Some(SECOND));
    log.assign_alias("current", SECOND).unwrap();
    assert_eq!(log.resolve_alias("Current").unwrap(), None);
    let name = "\u{1f600}".repeat(64);
    log.assign_alias(&name, FIRST).unwrap();
    for invalid in ["", "a\0b", &format!("{name}x")] {
        assert_eq!(
            log.assign_alias(invalid, FIRST).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    drop(first);
    drop(second);
    drop(log);
    let mut log = files.open();
    assert_eq!(log.resolve_alias(&name).unwrap(), Some(FIRST));
    assert_eq!(log.resolve_alias("current").unwrap(), Some(SECOND));
    assert_eq!(log.resolve_alias("Current").unwrap(), None);
    log.remove_alias("current").unwrap();
    drop(log);
    let mut log = files.open();
    assert_eq!(log.resolve_alias("current").unwrap(), None);
    assert_eq!(log.open_logical_stream(SECOND).unwrap().write_position(), 6);
    assert_eq!(log.open_logical_stream(FIRST).unwrap().write_position(), 5);
}

#[test]
fn recover_interrupted_alias_replacement() {
    const ROOT: &str = "FUBE_ALIAS_REPLACEMENT_ROOT";
    if let Some(root) = std::env::var_os(ROOT) {
        let files = Files(root.into());
        files
            .open()
            .replace_alias_logs("copy", "current", "backup")
            .unwrap();
        panic!("exit point not reached");
    }
    for point in ["alias-delete-backup", "alias-backup", "alias-current"] {
        let files = Files::new();
        let mut log = files.create();
        for (alias, id) in [
            ("current", FIRST),
            ("copy", SECOND),
            ("backup", BACKUP),
            ("other", SIBLING),
        ] {
            let mut stream = files.add(&mut log, id);
            mark(&mut stream, alias.as_bytes());
            log.assign_alias(alias, id).unwrap();
        }
        drop(log);
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "writer::overlay::lifecycle::tests::recover_interrupted_alias_replacement",
            ])
            .env(ROOT, &files.0)
            .env("FUBE_OVERLAY_EXIT_AT", point)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        let promoted = point == "alias-current";
        for _ in 0..2 {
            let mut log = files.open();
            let current = log.recover_alias_logs("current", "backup").unwrap();
            assert_eq!(current, if promoted { SECOND } else { FIRST });
            assert_eq!(
                log.resolve_alias("backup").unwrap(),
                promoted.then_some(FIRST)
            );
            assert_eq!(
                log.resolve_alias("copy").unwrap(),
                (!promoted).then_some(SECOND)
            );
            assert_eq!(log.resolve_alias("other").unwrap(), Some(SIBLING));
            assert!(!files.path(BACKUP).exists());
            let mut data = [0; 5];
            let stream = log.open_logical_stream(SIBLING).unwrap();
            assert_eq!(stream.read_at(0, &mut data).unwrap(), 5);
            assert_eq!(&data, b"other");
            assert_eq!(log.dedicated_path(current).unwrap(), files.path(current));
        }
    }
}

#[test]
fn delete_and_reuse_stream_id_while_sibling_keeps_writing() {
    let files = Files::new();
    let mut log = files.create();
    let mut first = files.add(&mut log, FIRST);
    let mut second = files.add(&mut log, SECOND);
    mark(&mut second, b"abc");
    mark(&mut first, b"removed");
    assert_eq!(
        log.delete_logical_stream(FIRST).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    drop(first);
    log.delete_logical_stream(FIRST).unwrap();
    assert!(!files.path(FIRST).exists());
    assert!(!mbinfo::path(&files.path(FIRST)).exists());
    assert_eq!(log.stream_ids().unwrap(), [SECOND]);
    mark(&mut second, b"def");
    drop(files.add(&mut log, FIRST));
    drop(second);
    drop(log);
    let mut log = files.open();
    assert_eq!(log.stream_ids().unwrap(), [FIRST, SECOND]);
    let first = log.open_logical_stream(FIRST).unwrap();
    assert_eq!(first.write_position(), 0);
    let second = log.open_logical_stream(SECOND).unwrap();
    let mut bytes = [0; 6];
    assert_eq!(second.read_at(0, &mut bytes).unwrap(), 6);
    assert_eq!(&bytes, b"abcdef");
}

#[test]
fn recover_interrupted_lifecycle() {
    const ROOT: &str = "FUBE_OVERLAY_LIFECYCLE_ROOT";
    if let Some(root) = std::env::var_os(ROOT) {
        let files = Files(root.into());
        let mut log = files.open();
        if log.stream_ids().unwrap().contains(&FIRST) {
            log.delete_logical_stream(FIRST).unwrap();
        } else {
            files.add(&mut log, FIRST);
        }
        panic!("exit point not reached");
    }
    for point in [
        "creating",
        "shared",
        "container",
        "metadata",
        "dedicated",
        "created",
        "deleting",
        "removed-metadata",
        "removed-shared",
        "removed-dedicated",
    ] {
        let files = Files::new();
        let mut log = files.create();
        mark(&mut files.add(&mut log, SECOND), b"keep");
        if point == "deleting" || point.starts_with("removed-") {
            mark(&mut files.add(&mut log, FIRST), b"delete");
        }
        drop(log);
        let interrupt = |stage: &str| {
            let status = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "writer::overlay::lifecycle::tests::recover_interrupted_lifecycle",
                ])
                .env(ROOT, &files.0)
                .env("FUBE_OVERLAY_EXIT_AT", stage)
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(73), "{stage}");
        };
        interrupt(point);
        if point == "dedicated" {
            interrupt("removed-shared");
        }
        for _ in 0..2 {
            let mut log = files.open();
            assert_eq!(
                log.stream_ids().unwrap().contains(&FIRST),
                point == "created",
                "{point}"
            );
            assert_eq!(files.path(FIRST).exists(), point == "created");
            assert_eq!(
                mbinfo::path(&files.path(FIRST)).exists(),
                point == "created"
            );
            let other = log.open_logical_stream(SECOND).unwrap();
            let mut bytes = [0; 4];
            assert_eq!(other.read_at(0, &mut bytes).unwrap(), 4);
            assert_eq!(&bytes, b"keep");
        }
    }
}

#[test]
fn dedicated_metadata_recovers_previous_generation_and_rejects_two_bad_copies() {
    let files = Files::new();
    let mut log = files.create();
    let _stream = files.add(&mut log, FIRST);
    assert_eq!(log.read_stream_metadata(FIRST).unwrap(), None);
    log.write_stream_metadata(FIRST, b"").unwrap();
    assert_eq!(log.read_stream_metadata(FIRST).unwrap(), Some(vec![]));
    log.write_stream_metadata(FIRST, b"before").unwrap();
    log.write_stream_metadata(FIRST, b"after").unwrap();
    assert_eq!(
        log.write_stream_metadata(FIRST, &[0; BLOCK + 1])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(log.read_stream_metadata(FIRST).unwrap().unwrap(), b"after");
    let file = File::options()
        .write(true)
        .open(mbinfo::path(&files.path(FIRST)))
        .unwrap();
    file.write_all_at(b"!", BLOCK as u64).unwrap();
    assert_eq!(log.read_stream_metadata(FIRST).unwrap().unwrap(), b"before");
    file.write_all_at(b"!", (BLOCK * 3) as u64).unwrap();
    assert_eq!(
        log.read_stream_metadata(FIRST).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn refuses_replaced_dedicated_file_before_touching_metadata() {
    let files = Files::new();
    let mut log = files.create();
    drop(files.add(&mut log, FIRST));
    fs::rename(files.path(FIRST), files.path(SECOND)).unwrap();
    fs::write(files.path(FIRST), b"not the dedicated stream").unwrap();
    assert!(log.delete_logical_stream(FIRST).is_err());
    assert_eq!(
        fs::read(files.path(FIRST)).unwrap(),
        b"not the dedicated stream"
    );
    assert!(mbinfo::path(&files.path(FIRST)).exists());
    assert_eq!(log.stream_ids().unwrap(), [FIRST]);
    fs::remove_file(files.path(FIRST)).unwrap();
    fs::rename(files.path(SECOND), files.path(FIRST)).unwrap();
    log.delete_logical_stream(FIRST).unwrap();
}

#[test]
fn catalog_copy_loss_cannot_roll_back_a_completed_create_to_cleanup() {
    let files = Files::new();
    let mut log = files.create();
    mark(&mut files.add(&mut log, FIRST), b"committed");
    drop(log);
    let file = File::options()
        .read(true)
        .write(true)
        .open(mbinfo::path(&files.path(SHARED)))
        .unwrap();
    // The second half contains copy B. Section offsets in its header are
    // logical offsets within the half, not absolute file positions.
    let span = 2 * SECTION as u64;
    let mut bytes = vec![0; SECTION];
    file.read_exact_at(&mut bytes, span).unwrap();
    assert_eq!(u64_at(&bytes, 8), 0);
    assert_eq!(u32_at(&bytes, 260), 2);
    assert_eq!(u32_at(&bytes, 264), 126);
    assert_eq!(&bytes[1024..1040], &FIRST.to_bytes_le());
    assert_eq!(u32_at(&bytes, 1064), 2);
    file.write_all_at(&[0], span + 1064).unwrap();
    let mut log = files.open();
    let stream = log.open_logical_stream(FIRST).unwrap();
    assert_eq!(stream.write_position(), 9);
    drop(stream);
    drop(log);
    file.write_all_at(&[0], 1064).unwrap();
    assert!(
        matches!(OverlayLog::resume(&files.path(SHARED), SHARED), Err(e) if e.kind() == ErrorKind::InvalidData)
    );
    assert!(files.path(FIRST).exists());
}
