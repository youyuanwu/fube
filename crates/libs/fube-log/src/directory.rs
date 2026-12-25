// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Physical checkpoint and completed-record scan (KtlLogRecovery.cpp:1981-2279).

use super::{invalid, record::HEADER, ErrorKind, RecordHeader, Result, RvdContainer, Uuid, BLOCK};
use std::collections::BTreeMap;

pub const CHECKPOINT_STREAM_ID: Uuid = Uuid::from_u128(0xc9dc46e5_b669_4a25_a9e2_0dff3d95c163);
const CHECKPOINT_TYPE: Uuid = Uuid::from_u128(0x4d92bfd4_169d_4cd7_8229_9e9ba0108d67);
const INVALID_ID: Uuid = Uuid::from_u128(1);
const DELETING_TYPE: Uuid = Uuid::from_u128(2);
const ENTRY: usize = 56;

pub(super) fn checkpoint_size(count: u32) -> u64 {
    HEADER as u64 + 8 + ENTRY as u64 * u64::from(count)
}

/// Physical stream extents. An unused stream has three null LSNs; a fully
/// truncated stream may instead retain three equal byte positions.
#[derive(Debug, PartialEq, Eq)]
pub struct StreamInformation {
    pub stream_type: Uuid,
    pub lowest_lsn: Option<u64>,
    pub highest_lsn: Option<u64>,
    pub next_lsn: Option<u64>,
}

/// Physical directory including the internal checkpoint stream. The lower
/// bound remains conservative across truncations not captured by a checkpoint.
#[derive(Debug, PartialEq, Eq)]
pub struct StreamDirectory {
    pub checkpoint_lsn: u64,
    pub lowest_lsn: u64,
    pub next_lsn: u64,
    pub streams: BTreeMap<Uuid, StreamInformation>,
}

impl RvdContainer {
    /// Recover stream limits through a known completed record's **starting**
    /// physical LSN, inclusive. Passing a physical checkpoint reads just that
    /// snapshot. This does not discover the tail or verify user payloads.
    pub fn recover_stream_directory(&self, completed_lsn: u64) -> Result<StreamDirectory> {
        let (last, table) = self.directory_record(completed_lsn)?;
        let space = self.master.file_size - 2 * BLOCK as u64;
        let directory = if last.stream_id == CHECKPOINT_STREAM_ID {
            StreamDirectory::from_checkpoint(&last, &table)?
        } else {
            let checkpoint = last
                .last_checkpoint_lsn
                .ok_or_else(|| invalid("missing RVD physical checkpoint link"))?;
            if !checkpoint.is_multiple_of(BLOCK as u64) || last.end() - checkpoint > space {
                return Err(invalid("RVD checkpoint outside retained ring"));
            }
            let (header, table) = self.directory_record(checkpoint)?;
            let mut directory = StreamDirectory::from_checkpoint(&header, &table)?;
            while directory.next_lsn < completed_lsn {
                let (record, _) = self.directory_record(directory.next_lsn)?;
                directory.advance(&record)?;
            }
            directory.advance(&last)?;
            directory
        };
        if directory.next_lsn - directory.lowest_lsn > space {
            return Err(invalid("RVD stream extents exceed ring capacity"));
        }
        Ok(directory)
    }

    fn directory_record(&self, lsn: u64) -> Result<(RecordHeader, Vec<u8>)> {
        let mut table = Vec::new();
        let header = self.read_record(lsn, |header, offset, chunk| {
            if header.stream_id != CHECKPOINT_STREAM_ID {
                if offset == 0 {
                    // Both user records and per-stream checkpoints extend
                    // RvdLogRecordHeader by at least 40 bytes.
                    if chunk.len() < 40 {
                        return Err(invalid("short RVD user stream record"));
                    }
                    match u32::from_le_bytes(chunk[..4].try_into().unwrap()) {
                        0 => {}
                        1 if header.io_buffer_size == 0 => {}
                        _ => return Err(invalid("invalid RVD user stream record kind or payload")),
                    }
                }
                return Ok(());
            }
            let entries = if offset == 0 {
                if header.stream_type != CHECKPOINT_TYPE
                    || header.io_buffer_size != 0
                    || chunk.len() < 8
                {
                    return Err(invalid("invalid RVD physical checkpoint header"));
                }
                let count = u32::from_le_bytes(chunk[..4].try_into().unwrap());
                let size = checkpoint_size(count);
                if count == 0
                    || count > self.master.geometry.max_streams
                    || size != HEADER as u64 + u64::from(header.metadata_size)
                    || size.next_multiple_of(BLOCK as u64) != u64::from(header.header_size)
                {
                    return Err(invalid("invalid RVD checkpoint stream table size"));
                }
                &chunk[8..]
            } else {
                chunk
            };
            table
                .try_reserve(entries.len())
                .map_err(|_| ErrorKind::OutOfMemory)?;
            table.extend_from_slice(entries);
            Ok(())
        })?;
        Ok((header, table))
    }
}

impl StreamDirectory {
    fn from_checkpoint(header: &RecordHeader, table: &[u8]) -> Result<Self> {
        if header.stream_id != CHECKPOINT_STREAM_ID {
            return Err(invalid("RVD link does not identify a physical checkpoint"));
        }
        let mut streams = BTreeMap::new();
        let mut lowest = None;
        for row in table.as_chunks::<ENTRY>().0 {
            let id = Uuid::from_bytes_le(row[..16].try_into().unwrap());
            let stream_type = Uuid::from_bytes_le(row[16..32].try_into().unwrap());
            if id.is_nil() || id == INVALID_ID || stream_type == DELETING_TYPE {
                continue;
            }
            let lsn = |offset| {
                let value = u64::from_le_bytes(row[offset..offset + 8].try_into().unwrap());
                match value {
                    u64::MAX => Ok(None),
                    // RvdAsnIndex::Truncate can leave LowestLsn one byte
                    // before a record. HighestLsn and NextLsn are boundaries.
                    n if n <= header.lsn && (offset == 32 || n.is_multiple_of(BLOCK as u64)) => {
                        Ok(Some(n))
                    }
                    _ => Err(invalid("invalid RVD stream LSN")),
                }
            };
            let info = StreamInformation {
                stream_type,
                lowest_lsn: lsn(32)?,
                highest_lsn: lsn(40)?,
                next_lsn: lsn(48)?,
            };
            match (info.lowest_lsn, info.highest_lsn, info.next_lsn) {
                (None, None, None) => {}
                (Some(low), Some(high), Some(next)) if low <= high && high <= next => {
                    if high != next {
                        lowest = Some(lowest.map_or(low, |old: u64| old.min(low)));
                    }
                }
                _ => return Err(invalid("inconsistent RVD stream limits")),
            }
            if streams.insert(id, info).is_some() {
                return Err(invalid("duplicate RVD stream ID"));
            }
        }

        // The on-disk snapshot predates the write of the checkpoint itself.
        let cp = streams
            .get_mut(&CHECKPOINT_STREAM_ID)
            .ok_or_else(|| invalid("RVD checkpoint stream missing"))?;
        if cp.stream_type != CHECKPOINT_TYPE
            || cp.highest_lsn != header.last_checkpoint_lsn
            || cp.highest_lsn != header.previous_stream_lsn
            || (header.lsn == 0) != cp.next_lsn.is_none()
        {
            return Err(invalid("inconsistent RVD checkpoint stream"));
        }
        if header.lsn == 0 {
            cp.lowest_lsn = Some(0);
        }
        cp.highest_lsn = Some(header.lsn);
        cp.next_lsn = Some(header.end());
        Ok(Self {
            checkpoint_lsn: header.lsn,
            lowest_lsn: lowest.unwrap_or(0),
            next_lsn: header.end(),
            streams,
        })
    }

    fn advance(&mut self, record: &RecordHeader) -> Result<()> {
        if record.lsn != self.next_lsn
            || record.stream_id == CHECKPOINT_STREAM_ID
            || record.last_checkpoint_lsn != Some(self.checkpoint_lsn)
        {
            return Err(invalid("discontinuous RVD checkpoint scan"));
        }
        let stream = self
            .streams
            .get_mut(&record.stream_id)
            .ok_or_else(|| invalid("RVD record stream absent from checkpoint"))?;
        if stream.stream_type != record.stream_type {
            return Err(invalid("RVD record stream type changed"));
        }
        if stream.highest_lsn == stream.next_lsn || record.previous_stream_lsn.is_none() {
            // A null previous LSN can mean a truncate without a checkpoint.
            stream.lowest_lsn = Some(record.lsn);
        } else if stream.highest_lsn != record.previous_stream_lsn
            || stream.next_lsn > Some(record.lsn)
        {
            return Err(invalid("broken RVD stream record chain"));
        }
        stream.highest_lsn = Some(record.lsn);
        stream.next_lsn = Some(record.end());
        self.next_lsn = record.end();
        Ok(())
    }
}
