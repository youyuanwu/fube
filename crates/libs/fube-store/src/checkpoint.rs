// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Blocking TStore checkpoint files and metadata-table publication. The
//! caller owns the provider checkpoint sequence, not the replication log.

mod metadata;
mod metadata_file;
mod writer;

pub(crate) use metadata::{CopySnapshot, DeltaFile, MergePlan, PostMerge};
pub use metadata::{MetadataManager, MetadataTable};
pub use metadata_file::FileMetadata;
pub(crate) use metadata_file::Manifest;

use crate::{codec::Kind, StateSerializer};
use fube_txn::{
    storage::file_block::{crc64, read_varint, verified, BlockHandle, FOOTER_SIZE},
    Error, Result,
};
use std::{
    collections::BTreeMap,
    fs::File,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};

const PAGE: usize = 4096;
const ALIGNMENT: usize = 8;
const BAD_FOOD: [u8; 4] = [0x0b, 0xad, 0xf0, 0x0d];
const MAX_FIELD: usize = 1024 * 1024;
const MAX_CHUNK: usize = (MAX_FIELD + 40 + 16).next_multiple_of(PAGE);
const PROPERTIES_SIZE: usize = 56;

/// Native RecordKind with a payload only for live versions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Record<T> {
    Inserted(T),
    Updated(T),
    Deleted,
}

/// Input to a checkpoint, ordered by the associated typed key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedItem<V> {
    /// Transaction commit LSN.
    pub version: i64,
    pub record: Record<V>,
}

/// Byte extent of a serialized value, not including page padding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValueReference {
    pub offset: u64,
    pub size: u32,
    pub checksum: u64,
}

/// One recovered key and version descriptor. Deleted versions have no extent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyData {
    pub key_size: u32,
    pub version: i64,
    /// Checkpoint logical timestamp for a deletion, zero for a live version.
    pub logical_timestamp: u64,
    pub record: Record<ValueReference>,
}

/// An eagerly verified key index and a value file read on demand.
pub struct CheckpointFile<K> {
    file_id: u32,
    keys: BTreeMap<K, KeyData>,
    values: File,
}

fn invalid() -> Error {
    Error::InvalidInput("invalid TStore checkpoint")
}

fn paths(base: &Path) -> Result<(PathBuf, PathBuf)> {
    if base.file_name().is_none() {
        return Err(invalid());
    }
    Ok((
        base.with_added_extension("sfk"),
        base.with_added_extension("sfv"),
    ))
}

fn pad(bytes: &mut Vec<u8>, size: usize) {
    bytes.extend(BAD_FOOD.into_iter().cycle().take(size));
}

fn check_padding(bytes: &[u8]) -> Result<()> {
    if !bytes
        .iter()
        .copied()
        .eq(BAD_FOOD.into_iter().cycle().take(bytes.len()))
    {
        return Err(invalid());
    }
    Ok(())
}

// KeyCheckpointFileProperties and ValueCheckpointFileProperties share
// the same numeric IDs, VarInt lengths and eight-byte alignment.
fn properties(size: u64, count: u64, file_id: u32) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(PROPERTIES_SIZE);
    for (id, value) in [
        (1_u32, BlockHandle { offset: 0, size }.encode().as_slice()),
        (2, &count.to_le_bytes()),
        (3, &file_id.to_le_bytes()),
    ] {
        bytes.extend(id.to_le_bytes());
        bytes.push(value.len() as u8);
        pad(&mut bytes, 3);
        bytes.extend(value);
    }
    pad(&mut bytes, 4);
    bytes
}

fn read_property_block(file: &File) -> Result<(u64, Vec<u8>)> {
    let stat = file.metadata()?;
    if !stat.is_file() {
        return Err(invalid());
    }
    read_property_block_at(stat.len(), &|bytes, offset| {
        file.read_exact_at(bytes, offset)
    })
}

fn read_property_block_at(
    length: u64,
    read: &impl Fn(&mut [u8], u64) -> std::io::Result<()>,
) -> Result<(u64, Vec<u8>)> {
    let footer_start = length.checked_sub(FOOTER_SIZE as u64).ok_or_else(invalid)?;
    let mut footer = [0; FOOTER_SIZE];
    read(&mut footer, footer_start)?;
    let handle = BlockHandle::from_footer(&footer)?;
    if handle.size > PAGE as u64 || footer_start.checked_sub(handle.offset) != Some(handle.size + 8)
    {
        return Err(invalid());
    }
    let mut block = vec![0; handle.size as usize + 8];
    read(&mut block, handle.offset)?;
    verified(&block)?;
    block.truncate(handle.size as usize);
    Ok((handle.offset, block))
}

// FileMetadata uses aligned entries but unaligned properties, unlike .sfk/.sfv.
fn property_fields(mut body: &[u8], aligned: bool) -> Result<[&[u8]; 3]> {
    if aligned && !body.len().is_multiple_of(ALIGNMENT) {
        return Err(invalid());
    }
    let mut fields = [None; 3];
    while !body.is_empty() {
        let id = u32::from_le_bytes(take(&mut body)?);
        let size = read_varint(&mut body)? as usize;
        if aligned {
            skip_padding(&mut body)?;
        }
        let value = body.split_off(..size).ok_or_else(invalid)?;
        if aligned {
            skip_padding(&mut body)?;
        }
        // FilePropertySection skips unknown property IDs by declared length.
        if (1..=3).contains(&id) && fields[id as usize - 1].replace(value).is_some() {
            return Err(invalid());
        }
    }
    let [Some(data), Some(count), Some(last)] = fields else {
        return Err(invalid());
    };
    Ok([data, count, last])
}

fn read_properties(file: &File, file_id: u32) -> Result<(u64, u64)> {
    let (offset, block) = read_property_block(file)?;
    let [data, count, id] = property_fields(&block, true)?;
    let data = BlockHandle::decode(data)?;
    if data.offset != 0
        || data.size != offset
        || !offset.is_multiple_of(PAGE as u64)
        || id != file_id.to_le_bytes()
    {
        return Err(Error::InvalidInput(
            "TStore checkpoint properties or file ID mismatch",
        ));
    }
    Ok((
        data.size,
        u64::from_le_bytes(count.try_into().map_err(|_| invalid())?),
    ))
}

fn skip_padding(body: &mut &[u8]) -> Result<()> {
    // Both the start and end of the property section are aligned.
    let size = body.len() % ALIGNMENT;
    check_padding(body.split_off(..size).ok_or_else(invalid)?)
}

impl<K: Ord + 'static> CheckpointFile<K> {
    /// Open `<base>.sfk` and `<base>.sfv` in a trusted directory. Both
    /// properties must match the file ID selected by the caller.
    pub fn open(base: &Path, file_id: u32, keys: &dyn StateSerializer<K>) -> Result<Self> {
        let (key_path, value_path) = paths(base)?;
        Self::load(
            &File::open(key_path)?,
            File::open(value_path)?,
            file_id,
            keys,
        )
    }

    fn load(
        key_file: &File,
        values: File,
        file_id: u32,
        serializer: &dyn StateSerializer<K>,
    ) -> Result<Self> {
        let (size, key_count) = read_properties(key_file, file_id)?;
        let (value_size, value_count) = read_properties(&values, file_id)?;
        let mut keys = BTreeMap::new();
        let mut offset = 0;
        let mut value_end = 0;
        let mut live = 0;
        let mut chunk = Vec::new();
        while offset < size {
            let mut header = [0; 8];
            key_file.read_exact_at(&mut header, offset)?;
            let length = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
            if !(48..=MAX_CHUNK).contains(&length)
                || !length.is_multiple_of(ALIGNMENT)
                || length as u64 > size - offset
            {
                return Err(invalid());
            }
            check_padding(&header[4..])?;
            chunk.resize(length, 0);
            chunk[..8].copy_from_slice(&header);
            key_file.read_exact_at(&mut chunk[8..], offset + 8)?;
            let mut body = &verified(&chunk)?[8..];
            while !body.is_empty() {
                let (key, data) = read_key(&mut body, serializer)?;
                if keys.last_key_value().is_some_and(|(last, _)| last >= &key) {
                    return Err(Error::InvalidInput("unordered TStore checkpoint keys"));
                }
                if let Record::Inserted(value) | Record::Updated(value) = data.record {
                    if value.offset != value_start(value_end, value.size as usize) {
                        return Err(invalid());
                    }
                    value_end = value
                        .offset
                        .checked_add(value.size as u64)
                        .ok_or_else(invalid)?;
                    if value_end > value_size {
                        return Err(invalid());
                    }
                    live += 1;
                }
                keys.insert(key, data);
            }
            offset += length.next_multiple_of(PAGE) as u64;
        }
        if keys.len() as u64 != key_count
            || live != value_count
            || value_end.next_multiple_of(PAGE as u64) != value_size
        {
            return Err(Error::InvalidInput(
                "TStore checkpoint count or extent mismatch",
            ));
        }
        Ok(Self {
            file_id,
            keys,
            values,
        })
    }

    /// Shared ID verified in both file property sections.
    pub fn file_id(&self) -> u32 {
        self.file_id
    }

    /// All keys including tombstones. No value deserialization is needed.
    pub fn keys(&self) -> &BTreeMap<K, KeyData> {
        &self.keys
    }

    /// Verify the exact serialized bytes before deserializing. Missing and
    /// deleted keys return None; an empty live value is not a deletion.
    pub fn read_value<V: 'static>(
        &self,
        key: &K,
        serializer: &dyn StateSerializer<V>,
    ) -> Result<Option<V>> {
        let value = match self.keys.get(key).map(|row| &row.record) {
            Some(Record::Inserted(value) | Record::Updated(value)) => value,
            Some(Record::Deleted) | None => return Ok(None),
        };
        value.read(&self.values, serializer).map(Some)
    }
}

impl ValueReference {
    fn read<V: 'static>(&self, file: &File, serializer: &dyn StateSerializer<V>) -> Result<V> {
        serializer.read(&self.read_bytes(file)?)
    }

    pub(crate) fn read_bytes(&self, file: &File) -> Result<Vec<u8>> {
        let mut bytes = vec![0; self.size as usize];
        file.read_exact_at(&mut bytes, self.offset)?;
        if crc64(&bytes) != self.checksum {
            return Err(Error::InvalidInput("TStore value checksum mismatch"));
        }
        Ok(bytes)
    }
}

// A large value occupies a multiple of 4 KiB, but the final partial page
// can still hold subsequent values.
fn value_start(end: u64, size: usize) -> u64 {
    let boundary = end.next_multiple_of(PAGE as u64);
    if size as u64 > boundary - end {
        boundary
    } else {
        end
    }
}

fn take<const N: usize>(body: &mut &[u8]) -> Result<[u8; N]> {
    let (bytes, rest) = body.split_first_chunk::<N>().ok_or_else(invalid)?;
    *body = rest;
    Ok(*bytes)
}

fn read_key<K: 'static>(
    body: &mut &[u8],
    serializer: &dyn StateSerializer<K>,
) -> Result<(K, KeyData)> {
    let key_size = u32::from_le_bytes(take(body)?);
    let kind = Kind::try_from(take::<1>(body)?[0])?;
    check_padding(&take::<3>(body)?)?;
    let version = i64::from_le_bytes(take(body)?);
    if version <= 0 || !(1..=MAX_FIELD).contains(&(key_size as usize)) {
        return Err(invalid());
    }
    let (record, logical_timestamp) = if kind == Kind::Remove {
        (Record::Deleted, u64::from_le_bytes(take(body)?))
    } else {
        let value = ValueReference {
            offset: u64::from_le_bytes(take(body)?),
            checksum: u64::from_le_bytes(take(body)?),
            size: u32::from_le_bytes(take(body)?),
        };
        if value.size as usize > MAX_FIELD {
            return Err(invalid());
        }
        check_padding(&take::<4>(body)?)?;
        (
            if kind == Kind::Add {
                Record::Inserted(value)
            } else {
                Record::Updated(value)
            },
            0,
        )
    };
    let size = key_size as usize;
    let bytes = body
        .split_off(..size.next_multiple_of(ALIGNMENT))
        .ok_or_else(invalid)?;
    check_padding(&bytes[size..])?;
    let key = serializer.read(&bytes[..size])?;
    Ok((
        key,
        KeyData {
            key_size,
            version,
            logical_timestamp,
            record,
        },
    ))
}
