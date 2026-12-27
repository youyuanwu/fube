// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! RvdLogMasterBlock and RvdLogOnDiskConfig in InternalKtlLogger.h.

use super::{crc64, invalid, File, FileExt, Path, Result, Uuid, BLOCK, VERSION};
use std::io::{Error, ErrorKind};

const FORMAT: Uuid = Uuid::from_u128(0x1f1b95f3_4563_4530_a26a_8e17436ede58);
const CHECKSUM: usize = 1144;
pub(super) const SPARSE: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Geometry {
    pub max_streams: u32,
    pub max_record_size: u32,
    pub max_queued_write_depth: u32,
}

impl Default for Geometry {
    fn default() -> Self {
        Self {
            max_streams: 1024,
            max_record_size: 16 * 1024 * 1024,
            max_queued_write_depth: 16 * 1024 * 1024,
        }
    }
}

impl Geometry {
    // Each non-final multipart checkpoint segment occupies half the
    // metadata quota, rounded down to whole blocks on both write and replay.
    pub(super) fn checkpoint_stride(self) -> usize {
        self.max_record_size as usize / 8 / BLOCK * BLOCK
    }

    pub(super) fn valid(self, size: u64) -> bool {
        let record = u64::from(self.max_record_size);
        let depth = u64::from(self.max_queued_write_depth);
        // RvdLogPhysicalCheckpointRecord including the entire stream table
        // must fit one recovery chunk. Widen before multiplying disk fields.
        let checkpoint = super::directory::checkpoint_size(self.max_streams);
        record >= 4 * BLOCK as u64
            && record.is_multiple_of(BLOCK as u64)
            && depth.is_multiple_of(BLOCK as u64)
            && (record..=4 * record).contains(&depth)
            && self.max_streams >= 2
            && checkpoint <= depth
            && size >= 16 * record
    }
}

/// Which copies passed validation against the expected ID and file size.
/// A conflicting trailer signature counts as an invalid trailer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MasterBlocks {
    Both,
    HeaderOnly,
    TrailerOnly,
}

#[derive(Debug, PartialEq, Eq)]
pub struct MasterBlock {
    pub id: Uuid,
    pub signature: [u8; 16],
    pub file_size: u64,
    pub geometry: Geometry,
    /// Native WCHARs before the first NUL. Never used as a filesystem authority.
    pub creation_directory: Vec<u16>,
    /// KTL truncates to 15 UTF-16 code units, potentially splitting a surrogate pair.
    pub log_type: Vec<u16>,
    pub creation_flags: u32,
}

impl MasterBlock {
    pub(super) fn new(
        path: &Path,
        id: Uuid,
        log_type: &str,
        size: u64,
        geometry: Geometry,
    ) -> Result<Self> {
        if !geometry.valid(size) || !size.is_multiple_of(BLOCK as u64) {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid RVD size or geometry",
            ));
        }
        let file_size = size
            .checked_next_multiple_of(u64::from(geometry.max_queued_write_depth))
            .and_then(|space| space.checked_add(2 * BLOCK as u64))
            .filter(|&size| size <= i64::MAX as u64)
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "RVD size overflow"))?;
        let path = path.to_str().ok_or(ErrorKind::InvalidInput)?;
        let creation_directory: Vec<_> = path.encode_utf16().take(512).collect();
        if creation_directory.len() == 512 || path.contains('\0') || log_type.contains('\0') {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid RVD path or log type",
            ));
        }
        Ok(Self {
            id,
            signature: Uuid::new_v4().into_bytes(),
            file_size,
            geometry,
            creation_directory,
            log_type: log_type.encode_utf16().take(15).collect(),
            creation_flags: SPARSE,
        })
    }

    pub(super) fn encode(&self, offset: u64) -> [u8; BLOCK] {
        let mut block = [0; BLOCK];
        block[..4].copy_from_slice(&VERSION);
        block[8..24].copy_from_slice(&FORMAT.to_bytes_le());
        block[24..40].copy_from_slice(&self.id.to_bytes_le());
        block[40..56].copy_from_slice(&self.signature);
        block[56..64].copy_from_slice(&self.file_size.to_le_bytes());
        block[64..72].copy_from_slice(&offset.to_le_bytes());
        block[72..76].copy_from_slice(&self.geometry.max_streams.to_le_bytes());
        block[76..80].copy_from_slice(&self.geometry.max_record_size.to_le_bytes());
        block[80..84].copy_from_slice(&self.geometry.max_queued_write_depth.to_le_bytes());
        for (start, text) in [(88, &self.creation_directory), (1112, &self.log_type)] {
            for (chunk, unit) in block[start..].as_chunks_mut::<2>().0.iter_mut().zip(text) {
                chunk.copy_from_slice(&unit.to_le_bytes());
            }
        }
        block[1152..1156].copy_from_slice(&self.creation_flags.to_le_bytes());
        let checksum = crc64(0, &block);
        block[CHECKSUM..CHECKSUM + 8].copy_from_slice(&checksum.to_le_bytes());
        block
    }

    pub(super) fn read(file: &File, id: Uuid) -> Result<(Self, MasterBlocks)> {
        let size = file.metadata()?.len();
        if size <= 2 * BLOCK as u64 {
            return Err(invalid("short RVD container"));
        }
        let read_at = |offset| -> Result<Option<Self>> {
            let mut block = [0; BLOCK];
            file.read_exact_at(&mut block, offset)?;
            Ok(Self::decode(block, id, size, offset))
        };
        // KtlLogRecovery.cpp: first valid master supplies the signature.
        let (master, valid) = match (read_at(0)?, read_at(size - BLOCK as u64)?) {
            (Some(a), Some(b)) if a.signature == b.signature => (a, MasterBlocks::Both),
            (Some(a), _) => (a, MasterBlocks::HeaderOnly),
            (None, Some(b)) => (b, MasterBlocks::TrailerOnly),
            (None, None) => return Err(invalid("no valid RVD master for expected log ID")),
        };
        if !(size - 2 * BLOCK as u64).is_multiple_of(master.geometry.max_queued_write_depth.into())
        {
            return Err(invalid("RVD ring is not a whole number of recovery chunks"));
        }
        Ok((master, valid))
    }

    fn decode(mut block: [u8; BLOCK], id: Uuid, size: u64, offset: u64) -> Option<Self> {
        let checksum = u64::from_le_bytes(block[CHECKSUM..CHECKSUM + 8].try_into().unwrap());
        block[CHECKSUM..CHECKSUM + 8].fill(0);
        let geometry = Geometry {
            max_streams: u32::from_le_bytes(block[72..76].try_into().unwrap()),
            max_record_size: u32::from_le_bytes(block[76..80].try_into().unwrap()),
            max_queued_write_depth: u32::from_le_bytes(block[80..84].try_into().unwrap()),
        };
        if block[..4] != VERSION
            || block[8..24] != FORMAT.to_bytes_le()
            || block[24..40] != id.to_bytes_le()
            || block[56..64] != size.to_le_bytes()
            || block[64..72] != offset.to_le_bytes()
            || block[84..88] != [0; 4]
            || !geometry.valid(size)
            || crc64(0, &block) != checksum
        {
            return None;
        }
        let text = |bytes: &[u8]| {
            bytes
                .as_chunks::<2>()
                .0
                .iter()
                .copied()
                .map(u16::from_le_bytes)
                .take_while(|&unit| unit != 0)
                .collect()
        };
        Some(Self {
            id,
            signature: block[40..56].try_into().unwrap(),
            file_size: size,
            geometry,
            creation_directory: text(&block[88..1112]),
            log_type: text(&block[1112..1144]),
            creation_flags: u32::from_le_bytes(block[1152..1156].try_into().unwrap()),
        })
    }
}
