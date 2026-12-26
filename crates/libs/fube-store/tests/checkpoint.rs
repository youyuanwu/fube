use fube_store::{
    checkpoint::{CheckpointFile, Record, VersionedItem},
    BufferSerializer, Int32Serializer,
};
use fube_txn::storage::file_block::{crc64, BlockHandle};
use std::{collections::BTreeMap, fs, path::PathBuf};
use uuid::Uuid;

#[path = "checkpoint/metadata.rs"]
mod metadata;

const STAMP: u64 = 0x0102_0304_0506_0708;

struct Pair {
    base: PathBuf,
    keys: PathBuf,
    values: PathBuf,
}

impl Pair {
    fn new() -> Self {
        let base = std::env::temp_dir().join(format!("tstore-{}.checkpoint", Uuid::new_v4()));
        Self {
            keys: base.with_added_extension("sfk"),
            values: base.with_added_extension("sfv"),
            base,
        }
    }

    fn create(&self) -> CheckpointFile<i32> {
        let rows = BTreeMap::from([
            (-7, item(41, Record::Inserted(vec![0x23, 0, 0x45]))),
            (5, item(43, Record::Deleted)),
            (9, item(49, Record::Updated(vec![]))),
        ]);
        CheckpointFile::create(
            &self.base,
            10,
            &rows,
            &Int32Serializer,
            &BufferSerializer,
            STAMP,
        )
        .unwrap()
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        for path in [&self.keys, &self.values] {
            if path.try_exists().unwrap() {
                fs::remove_file(path).unwrap();
            }
        }
    }
}

fn item<V>(version: i64, record: Record<V>) -> VersionedItem<V> {
    VersionedItem { version, record }
}

#[test]
fn native_checkpoint_vectors_and_typed_reopen() {
    let pair = Pair::new();
    drop(pair.create());
    let keys = fs::read(&pair.keys).unwrap();
    let values = fs::read(&pair.values).unwrap();
    // Native WriteKey / WriteValue, aligned properties and FileFooter.
    assert_eq!((keys.len(), values.len()), (4188, 4188));
    assert_eq!(&keys[..8], &[144, 0, 0, 0, 0x0b, 0xad, 0xf0, 0x0d]);
    assert_eq!(keys[136..144], 0x04bd_324a_3bb4_1944u64.to_le_bytes());
    assert_eq!(keys[4152..4160], 0xe62f_7d89_fc0a_e756u64.to_le_bytes());
    assert_eq!(values[4152..4160], 0x34b7_453b_0b7c_f212u64.to_le_bytes());
    assert_eq!(values[4180..], 0x20cc_c58b_feaa_26edu64.to_le_bytes());
    assert_eq!(
        &values[..15],
        &[3, 0, 0, 0, 0x23, 0, 0x45, 0, 0, 0, 0, 0x0b, 0xad, 0xf0, 0x0d]
    );
    let file = CheckpointFile::open(&pair.base, 10, &Int32Serializer).unwrap();
    assert_eq!(file.keys().keys().copied().collect::<Vec<_>>(), [-7, 5, 9]);
    assert_eq!(file.keys()[&5].version, 43);
    assert_eq!(file.keys()[&5].logical_timestamp, STAMP);
    assert_eq!(file.keys()[&5].record, Record::Deleted);
    assert_eq!(file.read_value(&5, &BufferSerializer).unwrap(), None);
    assert_eq!(
        file.read_value(&-7, &BufferSerializer).unwrap(),
        Some(vec![0x23, 0, 0x45])
    );
    assert_eq!(
        file.read_value(&9, &BufferSerializer).unwrap(),
        Some(vec![])
    );
    assert!(CheckpointFile::open(&pair.base, 11, &Int32Serializer).is_err());
}

#[test]
fn extended_properties_skip_unknown_fields_but_reject_duplicate_ids() {
    let pair = Pair::new();
    drop(pair.create());
    let mut bytes = fs::read(&pair.values).unwrap();
    bytes.truncate(4096 + 56);
    let original_count = bytes[4120..4136].to_vec();
    bytes.extend(80u32.to_le_bytes());
    bytes.extend([0x82, 1, 0x0b, 0xad]); // VarInt(130), then padding
    bytes.extend([0x55; 130]);
    bytes.extend([0x0b, 0xad, 0xf0, 0x0d, 0x0b, 0xad]);
    let write = |body: &[u8]| {
        let mut file = body.to_vec();
        file.extend(crc64(&body[4096..]).to_le_bytes());
        file.extend(
            BlockHandle {
                offset: 4096,
                size: (body.len() - 4096) as u64,
            }
            .footer(),
        );
        fs::write(&pair.values, file).unwrap();
    };
    write(&bytes);
    let file = CheckpointFile::open(&pair.base, 10, &Int32Serializer).unwrap();
    assert_eq!(
        file.read_value(&9, &BufferSerializer).unwrap(),
        Some(vec![])
    );
    bytes.extend(original_count);
    write(&bytes);
    assert!(CheckpointFile::open(&pair.base, 10, &Int32Serializer).is_err());
}

#[test]
fn exact_page_and_oversized_records_keep_the_remaining_page_available() {
    let pair = Pair::new();
    let rows = BTreeMap::from([
        (vec![1; 4036], item(1, Record::Inserted(vec![11; 4091]))),
        (vec![2], item(2, Record::Inserted(vec![]))),
        (vec![3; 5000], item(3, Record::Updated(vec![13; 8200]))),
        (vec![4], item(4, Record::Updated(vec![14; 4080]))),
    ]);
    CheckpointFile::create(
        &pair.base,
        22,
        &rows,
        &BufferSerializer,
        &BufferSerializer,
        0,
    )
    .unwrap();
    let keys = fs::read(&pair.keys).unwrap();
    assert_eq!(keys.len(), 4 * 4096 + 92);
    assert_eq!(&keys[0..4], &4096_u32.to_le_bytes());
    assert_eq!(&keys[4096..4100], &64_u32.to_le_bytes());
    assert_eq!(&keys[8192..8196], &5112_u32.to_le_bytes());
    assert_eq!(fs::metadata(&pair.values).unwrap().len(), 5 * 4096 + 92);
    let file = CheckpointFile::open(&pair.base, 22, &BufferSerializer).unwrap();
    for ((key, expected), offset) in rows.iter().zip([0, 4096, 8192, 16396]) {
        let row = &file.keys()[key];
        let (Record::Inserted(reference) | Record::Updated(reference)) = row.record else {
            panic!()
        };
        assert_eq!(reference.offset, offset);
        let (Record::Inserted(value) | Record::Updated(value)) = &expected.record else {
            panic!()
        };
        assert_eq!(
            file.read_value(key, &BufferSerializer).unwrap().as_ref(),
            Some(value)
        );
    }
}

#[test]
fn corrupt_value_fails_lazily_but_bad_index_or_extent_fails_open() {
    let pair = Pair::new();
    drop(pair.create());
    let mut values = fs::read(&pair.values).unwrap();
    values[5] ^= 1;
    fs::write(&pair.values, &values).unwrap();
    let file = CheckpointFile::open(&pair.base, 10, &Int32Serializer).unwrap();
    assert!(file.read_value(&-7, &BufferSerializer).is_err());
    assert_eq!(
        file.read_value(&9, &BufferSerializer).unwrap(),
        Some(vec![])
    );
    drop(file);
    let keys = fs::read(&pair.keys).unwrap();
    for offset in [0, 48, 136, 4096, 4152, 4160, 4187] {
        let mut bad = keys.clone();
        bad[offset] ^= 1;
        fs::write(&pair.keys, bad).unwrap();
        assert!(
            CheckpointFile::open(&pair.base, 10, &Int32Serializer).is_err(),
            "{offset}"
        );
    }
    // Valid chunk CRC with an out-of-range value offset or a duplicate typed key.
    for (offset, bytes) in [
        (24, 4096u64.to_le_bytes().to_vec()),
        (80, (-7i32).to_le_bytes().to_vec()),
    ] {
        let mut bad = keys.clone();
        bad[offset..offset + bytes.len()].copy_from_slice(&bytes);
        let crc = crc64(&bad[..136]);
        bad[136..144].copy_from_slice(&crc.to_le_bytes());
        fs::write(&pair.keys, bad).unwrap();
        assert!(CheckpointFile::open(&pair.base, 10, &Int32Serializer).is_err());
    }
    fs::write(&pair.keys, keys).unwrap();
    fs::write(&pair.values, &values[..values.len() - 1]).unwrap();
    assert!(CheckpointFile::open(&pair.base, 10, &Int32Serializer).is_err());
}

#[test]
fn key_order_is_checked_across_verified_chunk_boundaries() {
    let pair = Pair::new();
    let rows = (0..86)
        .map(|key| (key, item(1, Record::Inserted(key))))
        .collect();
    CheckpointFile::create(
        &pair.base,
        1,
        &rows,
        &Int32Serializer,
        &Int32Serializer,
        STAMP,
    )
    .unwrap();
    // 85 live Int32 rows fill the first page exactly. Make the next page's
    // first key equal to its predecessor and give the chunk a valid CRC.
    let mut bytes = fs::read(&pair.keys).unwrap();
    let page = &mut bytes[4096..];
    let end = u32::from_le_bytes(page[..4].try_into().unwrap()) as usize - 8;
    page[48..52].copy_from_slice(&84_i32.to_le_bytes());
    let crc = crc64(&page[..end]);
    page[end..end + 8].copy_from_slice(&crc.to_le_bytes());
    fs::write(&pair.keys, bytes).unwrap();
    assert!(matches!(
        CheckpointFile::open(&pair.base, 1, &Int32Serializer),
        Err(fube_txn::Error::InvalidInput(
            "unordered TStore checkpoint keys"
        ))
    ));
}

#[test]
fn empty_and_deleted_only_pairs_never_allocate_a_value_page() {
    let mut rows = BTreeMap::new();
    for deleted in [false, true] {
        let pair = Pair::new();
        if deleted {
            rows.insert(1, item(7, Record::Deleted));
        }
        let file = CheckpointFile::create(
            &pair.base,
            12,
            &rows,
            &Int32Serializer,
            &BufferSerializer,
            STAMP,
        )
        .unwrap();
        assert_eq!(file.keys().len(), rows.len());
        assert_eq!(fs::metadata(&pair.values).unwrap().len(), 92);
        assert_eq!(
            fs::metadata(&pair.keys).unwrap().len(),
            if deleted { 4188 } else { 92 }
        );
    }
}

#[test]
fn creation_never_replaces_a_sibling_or_retains_a_failed_pair() {
    let pair = Pair::new();
    let rows = BTreeMap::from([(1, item(0, Record::Inserted(vec![1])))]);
    let create = || {
        CheckpointFile::create(
            &pair.base,
            10,
            &rows,
            &Int32Serializer,
            &BufferSerializer,
            STAMP,
        )
    };
    assert!(create().is_err());
    assert!(!pair.keys.exists() && !pair.values.exists());
    fs::write(&pair.values, b"existing").unwrap();
    assert!(create().is_err());
    assert!(!pair.keys.exists());
    assert_eq!(fs::read(&pair.values).unwrap(), b"existing");
}
