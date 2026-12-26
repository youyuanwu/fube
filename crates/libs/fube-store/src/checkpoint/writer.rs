// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! TStore BlockAlignedWriter: serialize the value first so the key can
//! reference its final offset, checksum and size.

use super::{
    crc64, invalid, pad, paths, properties, value_start, BlockHandle, CheckpointFile, KeyReader,
    Kind, Record, StateSerializer, VersionedItem, ALIGNMENT, BAD_FOOD, MAX_FIELD, PAGE,
};
use fube_txn::{Error, Result};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

pub(super) struct SerializedRow {
    key: Vec<u8>,
    version: i64,
    record: Record<Vec<u8>>,
}

impl SerializedRow {
    pub(super) fn new<K: 'static, V>(
        key: &K,
        version: i64,
        record: &Record<V>,
        keys: &dyn StateSerializer<K>,
        serialize: impl FnOnce(&V) -> Result<Vec<u8>>,
    ) -> Result<Self> {
        if version <= 0 {
            return Err(invalid());
        }
        let key = keys.write(key)?;
        if !(1..=MAX_FIELD).contains(&key.len()) {
            return Err(Error::InvalidInput("invalid serialized TStore key size"));
        }
        let record = match record {
            Record::Inserted(value) => Record::Inserted(serialize(value)?),
            Record::Updated(value) => Record::Updated(serialize(value)?),
            Record::Deleted => Record::Deleted,
        };
        Ok(Self {
            key,
            version,
            record,
        })
    }
}

impl<K: Ord + 'static> CheckpointFile<K> {
    /// Write a new pair in an existing, trusted directory. Never replace an
    /// existing file. Both files and their directory are synced before return.
    /// The pair is not an atomic publication; only a metadata table can select it.
    pub fn create<V: 'static>(
        base: &Path,
        file_id: u32,
        rows: &BTreeMap<K, VersionedItem<V>>,
        keys: &dyn StateSerializer<K>,
        values: &dyn StateSerializer<V>,
        logical_timestamp: u64,
    ) -> Result<Self> {
        let rows = rows.iter().map(|(key, item)| {
            SerializedRow::new(key, item.version, &item.record, keys, |value| {
                values.write(value)
            })
        });
        write_rows(base, file_id, rows, logical_timestamp, |reader, values| {
            Self::load(reader, values, file_id, keys)
        })
    }
}

pub(super) fn write_rows<T>(
    base: &Path,
    file_id: u32,
    rows: impl Iterator<Item = Result<SerializedRow>>,
    logical_timestamp: u64,
    verify: impl FnOnce(KeyReader, File) -> Result<T>,
) -> Result<T> {
    let (key_path, value_path) = paths(base)?;
    let parent = key_path.parent().ok_or_else(invalid)?;
    let directory = File::open(if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    })?;
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true).mode(0o600);
    let key_file = options.open(&key_path)?;
    let value_file = match options.open(&value_path) {
        Ok(file) => file,
        Err(error) => {
            fs::remove_file(key_path)?;
            return Err(error.into());
        }
    };
    let result = (|| {
        let mut key_writer = KeyWriter::new(&key_file);
        let mut value_writer = BufWriter::new(&value_file);
        let mut end = 0;
        let mut count = 0;
        let mut total = 0;
        for item in rows {
            let item = item?;
            let key = item.key;
            let mut record = Vec::with_capacity(40 + key.len().next_multiple_of(ALIGNMENT));
            record.extend((key.len() as u32).to_le_bytes());
            let kind = match item.record {
                Record::Inserted(_) => Kind::Add,
                Record::Updated(_) => Kind::Update,
                Record::Deleted => Kind::Remove,
            };
            record.push(kind as u8);
            pad(&mut record, 3);
            record.extend(item.version.to_le_bytes());
            match &item.record {
                Record::Deleted => record.extend(logical_timestamp.to_le_bytes()),
                Record::Inserted(bytes) | Record::Updated(bytes) => {
                    if bytes.len() > MAX_FIELD {
                        return Err(Error::ResourceLimit("TStore checkpoint value size"));
                    }
                    let offset = value_start(end, bytes.len());
                    write_padding(&mut value_writer, (offset - end) as usize)?;
                    value_writer.write_all(bytes)?;
                    end = offset + bytes.len() as u64;
                    count += 1;
                    record.extend(offset.to_le_bytes());
                    record.extend(crc64(bytes).to_le_bytes());
                    record.extend((bytes.len() as u32).to_le_bytes());
                    pad(&mut record, 4);
                }
            }
            record.extend_from_slice(&key);
            pad(
                &mut record,
                key.len().next_multiple_of(ALIGNMENT) - key.len(),
            );
            key_writer.push(&record)?;
            total += 1;
        }
        let size = end.next_multiple_of(PAGE as u64);
        write_padding(&mut value_writer, (size - end) as usize)?;
        key_writer.finish(total, file_id)?;
        finish(value_writer, size, count, file_id)?;
        directory.sync_all()?;
        let reader = KeyReader::new(key_file, &value_file, file_id)?;
        if reader.remaining_keys != total || reader.remaining_values != count {
            return Err(invalid());
        }
        verify(reader, value_file)
    })();
    if result.is_err() {
        fs::remove_file(key_path)?;
        fs::remove_file(value_path)?;
        directory.sync_all()?;
    }
    result
}

fn write_padding(writer: &mut impl Write, size: usize) -> Result<()> {
    const FILL: [u8; PAGE] = {
        let mut bytes = [0; PAGE];
        let mut i = 0;
        while i < PAGE {
            bytes[i] = BAD_FOOD[i % BAD_FOOD.len()];
            i += 1;
        }
        bytes
    };
    writer.write_all(&FILL[..size])?;
    Ok(())
}

fn finish(mut writer: BufWriter<&File>, size: u64, count: u64, file_id: u32) -> Result<()> {
    let properties = properties(size, count, file_id);
    let handle = BlockHandle {
        offset: size,
        size: properties.len() as u64,
    };
    writer.write_all(&properties)?;
    writer.write_all(&crc64(&properties).to_le_bytes())?;
    writer.write_all(&handle.footer())?;
    writer.flush()?;
    writer.get_ref().sync_all()?;
    Ok(())
}

struct KeyWriter<'a> {
    writer: BufWriter<&'a File>,
    offset: u64,
    block: Vec<u8>,
}

impl<'a> KeyWriter<'a> {
    fn new(file: &'a File) -> Self {
        Self {
            writer: BufWriter::new(file),
            offset: 0,
            block: Vec::with_capacity(PAGE),
        }
    }

    fn finish(mut self, total: u64, file_id: u32) -> Result<()> {
        self.finish_block()?;
        finish(self.writer, self.offset, total, file_id)
    }

    fn push(&mut self, record: &[u8]) -> Result<()> {
        // The first key selects the smallest page multiple that includes
        // the chunk header and CRC. Subsequent keys may use its remaining space.
        let used = self.block.len() + 8;
        if !self.block.is_empty() && used + record.len() > used.next_multiple_of(PAGE) {
            self.finish_block()?;
        }
        if self.block.is_empty() {
            self.block.extend([0; 4]);
            pad(&mut self.block, 4);
        }
        self.block.extend_from_slice(record);
        Ok(())
    }

    fn finish_block(&mut self) -> Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        let length = self.block.len() + 8;
        self.block[..4].copy_from_slice(&(length as u32).to_le_bytes());
        self.block.extend(crc64(&self.block).to_le_bytes());
        self.writer.write_all(&self.block)?;
        let size = length.next_multiple_of(PAGE);
        write_padding(&mut self.writer, size - length)?;
        self.offset += size as u64;
        self.block.clear();
        Ok(())
    }
}
