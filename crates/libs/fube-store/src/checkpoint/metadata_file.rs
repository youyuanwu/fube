// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! TStore FileMetadata, PropertyChunkMetadata and MetadataManagerFileProperties.

use super::{
    check_padding, invalid, pad, property_fields, read_property_block_at, skip_padding, take,
    ALIGNMENT,
};
use fube_txn::{
    storage::file_block::{crc64, read_string, verified, write_string, BlockHandle},
    Error, Result,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::Read,
    os::unix::fs::FileExt,
    path::Path,
};

const FLUSH_SIZE: usize = 32 * 1024;
const READ_SIZE: usize = 64 * 1024;

/// One immutable checkpoint pair referenced by a TStore metadata table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileMetadata {
    pub file_id: u32,
    /// Base name relative to the provider work directory, without extensions.
    pub file_name: String,
    /// Total key records including tombstones.
    pub total_entries: u64,
    /// Consolidation accounting, not the number of live keys in the store.
    pub valid_entries: u64,
    pub deleted_entries: u64,
    pub logical_timestamp: u64,
}

#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub(crate) struct Manifest {
    pub lsn: i64,
    pub files: BTreeMap<u32, FileMetadata>,
}

impl FileMetadata {
    fn write(&self, bytes: &mut Vec<u8>) -> Result<()> {
        bytes.extend(self.total_entries.to_le_bytes());
        bytes.extend(self.valid_entries.to_le_bytes());
        bytes.extend(self.deleted_entries.to_le_bytes());
        bytes.extend(self.logical_timestamp.to_le_bytes());
        bytes.extend(self.file_id.to_le_bytes());
        pad(bytes, 4);
        write_string(bytes, &self.file_name)?;
        pad(bytes, bytes.len().next_multiple_of(ALIGNMENT) - bytes.len());
        Ok(())
    }

    fn read(body: &mut &[u8]) -> Result<Self> {
        let total_entries = u64::from_le_bytes(take(body)?);
        let valid_entries = u64::from_le_bytes(take(body)?);
        let deleted_entries = u64::from_le_bytes(take(body)?);
        let logical_timestamp = u64::from_le_bytes(take(body)?);
        let file_id = u32::from_le_bytes(take(body)?);
        check_padding(&take::<4>(body)?)?;
        let file_name = read_string(body)?;
        skip_padding(body)?;
        if file_id == 0
            || total_entries == 0
            || valid_entries > total_entries
            || deleted_entries > total_entries
            || file_name.contains('\\')
            || Path::new(&file_name).file_name() != Some(file_name.as_ref())
        {
            return Err(invalid());
        }
        Ok(Self {
            file_id,
            file_name,
            total_entries,
            valid_entries,
            deleted_entries,
            logical_timestamp,
        })
    }
}

fn finish_chunk(bytes: &mut Vec<u8>, start: usize) {
    // Unlike a key chunk, the length excludes the trailing checksum.
    let size = (bytes.len() - start) as u32;
    bytes[start..start + 4].copy_from_slice(&size.to_le_bytes());
    bytes.extend(crc64(&bytes[start..]).to_le_bytes());
}

impl Manifest {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let mut start = 0;
        for row in self.files.values() {
            if bytes.len() == start {
                bytes.extend([0; 4]);
                pad(&mut bytes, 4);
            }
            row.write(&mut bytes)?;
            if bytes.len() - start >= FLUSH_SIZE {
                finish_chunk(&mut bytes, start);
                start = bytes.len();
            }
        }
        if start < bytes.len() {
            finish_chunk(&mut bytes, start);
        }
        let start = bytes.len();
        let data = BlockHandle {
            offset: 0,
            size: start as u64,
        };
        let count = u32::try_from(self.files.len()).map_err(|_| invalid())?;
        for (id, value) in [
            (1u32, data.encode().as_slice()),
            (2, &count.to_le_bytes()),
            (3, &self.lsn.to_le_bytes()),
        ] {
            bytes.extend(id.to_le_bytes());
            bytes.push(value.len() as u8);
            bytes.extend(value);
        }
        let properties = BlockHandle {
            offset: start as u64,
            size: (bytes.len() - start) as u64,
        };
        bytes.extend(crc64(&bytes[start..]).to_le_bytes());
        bytes.extend(properties.footer());
        Ok(bytes)
    }

    pub fn read(path: &Path) -> Result<Self> {
        let file = File::open(path)?;
        let stat = file.metadata()?;
        if !stat.is_file() {
            return Err(invalid());
        }
        Self::decode(stat.len(), |bytes, offset| {
            file.read_exact_at(bytes, offset)
        })
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Result<Self> {
        Self::decode(bytes.len() as u64, |buffer, offset| {
            (&bytes[offset as usize..]).read_exact(buffer)
        })
    }

    fn decode(length: u64, read: impl Fn(&mut [u8], u64) -> std::io::Result<()>) -> Result<Self> {
        let (end, properties) = read_property_block_at(length, &read)?;
        let [data, count, lsn] = property_fields(&properties, false)?;
        let data = BlockHandle::decode(data)?;
        let count = u32::from_le_bytes(count.try_into().map_err(|_| invalid())?) as usize;
        let lsn = i64::from_le_bytes(lsn.try_into().map_err(|_| invalid())?);
        if data.offset != 0 || data.size != end || lsn < 0 {
            return Err(invalid());
        }
        let mut files = BTreeMap::new();
        let mut names = BTreeSet::new();
        let mut offset = 0;
        let mut chunk = Vec::new();
        while offset < end {
            let mut header = [0; 8];
            read(&mut header, offset)?;
            let size = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
            if !(56..=READ_SIZE - 12).contains(&size)
                || !size.is_multiple_of(ALIGNMENT)
                || size as u64 + 8 > end - offset
            {
                return Err(invalid());
            }
            check_padding(&header[4..])?;
            chunk.resize(size + 8, 0);
            chunk[..8].copy_from_slice(&header);
            read(&mut chunk[8..], offset + 8)?;
            let mut body = &verified(&chunk)?[8..];
            while !body.is_empty() {
                let row = FileMetadata::read(&mut body)?;
                if files.len() >= count
                    || !names.insert(row.file_name.clone())
                    || files.insert(row.file_id, row).is_some()
                {
                    return Err(Error::InvalidInput("inconsistent TStore metadata entries"));
                }
            }
            offset += chunk.len() as u64;
        }
        if files.len() != count {
            return Err(invalid());
        }
        Ok(Self { lsn, files })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(file_id: u32, name: String) -> FileMetadata {
        FileMetadata {
            file_id,
            file_name: name,
            total_entries: 3,
            valid_entries: 2,
            deleted_entries: 1,
            logical_timestamp: 11,
        }
    }

    #[test]
    fn native_file_metadata_and_unaligned_property_vectors() {
        let manifest = Manifest {
            lsn: 49,
            files: BTreeMap::from([(10, row(10, "{00112233-4455-6677-8899-aabbccddeeff}".into()))]),
        };
        let bytes = manifest.encode().unwrap();
        assert_eq!(bytes.len(), 175);
        assert_eq!(bytes[88..96], 0xa418_b6e2_e2d1_a565u64.to_le_bytes());
        assert_eq!(bytes[139..147], 0xb9bf_c6f3_4958_40d1u64.to_le_bytes());
        assert_eq!(bytes[167..], 0x3697_5429_1fa6_f6aeu64.to_le_bytes());
    }

    #[test]
    fn large_table_uses_distinct_checksummed_chunks_and_rejects_repeated_ids() {
        let path = std::env::temp_dir().join(format!("{}.sfm", uuid::Uuid::new_v4()));
        let mut manifest = Manifest {
            lsn: 49,
            files: (1..=800)
                .map(|id| (id, row(id, format!("checkpoint-{id}"))))
                .collect(),
        };
        let bytes = manifest.encode().unwrap();
        let first_size = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        assert!(first_size >= FLUSH_SIZE && first_size + 8 < bytes.len() - 79);
        std::fs::write(&path, bytes).unwrap();
        assert_eq!(Manifest::read(&path).unwrap(), manifest);
        manifest.files.get_mut(&800).unwrap().file_id = 1;
        std::fs::write(&path, manifest.encode().unwrap()).unwrap();
        assert!(Manifest::read(&path).is_err());
        manifest
            .files
            .insert(800, row(800, "../wrong-provider".into()));
        std::fs::write(&path, manifest.encode().unwrap()).unwrap();
        assert!(Manifest::read(&path).is_err());
        std::fs::remove_file(path).unwrap();
    }
}
