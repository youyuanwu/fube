// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Per-stream recovery from KtlLogStreamRecovery.cpp and InternalKtlLogger.cpp.

use super::{
    invalid, record::HEADER, ErrorKind, RecordHeader, Result, RvdContainer, StreamDirectory, Uuid,
    BLOCK, CHECKPOINT_STREAM_ID,
};
use std::collections::{btree_map::Entry, BTreeMap};

pub(super) const PREFIX: usize = 40;
pub(super) const ASN_SIZE: usize = 32;
pub(super) const LSN_SIZE: usize = 16;

#[derive(Debug, PartialEq, Eq)]
pub struct AsnEntry {
    pub version: u64,
    pub lsn: u64,
    pub io_buffer_size_hint: u32,
    /// Minimum physical address for this ASN and all higher ASNs.
    pub lowest_lsn_of_higher_asns: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct LsnEntry {
    pub header_and_metadata_size: u32,
    pub io_buffer_size: u32,
}

/// Recovered application sequence numbers and the physical records backing them.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct StreamIndex {
    /// Inclusive ASN truncation point. Zero means no truncation.
    pub truncation_point: u64,
    /// Lowest segment read from the newest stream checkpoint, if present.
    pub checkpoint_lsn: Option<u64>,
    pub asns: BTreeMap<u64, AsnEntry>,
    pub lsns: BTreeMap<u64, LsnEntry>,
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

struct StreamRecord {
    header: RecordHeader,
    prefix: [u8; PREFIX],
    table: Option<Vec<u8>>,
}

impl RvdContainer {
    /// Rebuild one stream from an accepted directory of this offline container.
    /// This reads headers and checkpoint tables, not user payloads.
    pub fn recover_stream_index(
        &self,
        directory: &StreamDirectory,
        id: Uuid,
    ) -> Result<StreamIndex> {
        if directory.source != (self.master.id, self.master.signature) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let stream = directory.streams.get(&id).ok_or(ErrorKind::NotFound)?;
        let mut index = StreamIndex::default();
        if id == CHECKPOINT_STREAM_ID || stream.highest_lsn == stream.next_lsn {
            return Ok(index);
        }
        let (Some(low), Some(high), Some(mut end)) =
            (stream.lowest_lsn, stream.highest_lsn, stream.next_lsn)
        else {
            return Err(invalid("missing RVD stream limits"));
        };
        if low < directory.lowest_lsn || low > high || high >= end || end > directory.next_lsn {
            return Err(invalid("RVD stream outside recovered extent"));
        }

        let mut cursor = high;
        let mut expected_segment = None;
        loop {
            let StreamRecord {
                header: record,
                prefix,
                table,
            } = self.read_stream_record(cursor, id, stream.stream_type)?;
            if record.end() > end || (cursor == high && record.end() != end) {
                return Err(invalid("inconsistent RVD stream record extent"));
            }
            index.truncation_point = index.truncation_point.max(u64_at(&prefix, 8));
            if expected_segment.is_none() {
                // The LSN tracker stores only the last segment of a checkpoint.
                index.add_lsn(cursor, record.header_size, record.io_buffer_size, end)?;
            }
            if let Some(table) = table {
                let count = u32_at(&prefix, 24);
                let segment = u32_at(&prefix, 28);
                let stride = u64::from(self.master.geometry.max_record_size) / 8;
                if count == 0
                    || segment >= count
                    || (count > 1 && u64::from(record.header_size) > stride)
                    || expected_segment.unwrap_or((count, count - 1)) != (count, segment)
                    || (segment < count - 1
                        && (u64::from(record.header_size) != stride || record.end() != end))
                {
                    return Err(invalid("invalid RVD checkpoint segment sequence"));
                }
                let start = cursor
                    .checked_sub(u64::from(segment) * stride)
                    .ok_or_else(|| invalid("RVD checkpoint precedes start of log"))?;
                index.checkpoint_lsn = Some(cursor);
                index.load_tables(&prefix, &table, low, start)?;
                if segment == 0 || cursor - stride < low {
                    break;
                }
                if record.previous_stream_lsn != Some(cursor - stride) {
                    return Err(invalid("missing RVD checkpoint segment"));
                }
                expected_segment = Some((count, segment - 1));
            } else {
                if expected_segment.is_some() {
                    return Err(invalid("user record inside RVD stream checkpoint"));
                }
                index.add_asn(
                    u64_at(&prefix, 24),
                    u64_at(&prefix, 32),
                    cursor,
                    record.header_size + record.io_buffer_size,
                )?;
            }
            let Some(previous) = record.previous_stream_lsn.filter(|&lsn| lsn >= low) else {
                break;
            };
            if !previous.is_multiple_of(BLOCK as u64) {
                return Err(invalid("unaligned RVD stream backlink"));
            }
            end = cursor;
            cursor = previous;
        }
        index.finish(high)?;
        Ok(index)
    }

    fn read_stream_record(&self, lsn: u64, id: Uuid, stream_type: Uuid) -> Result<StreamRecord> {
        let mut prefix = [0; PREFIX];
        let mut table = None;
        let header = self.read_record(lsn, |header, offset, chunk| {
            if offset == 0 {
                if header.stream_id != id || header.stream_type != stream_type {
                    return Err(invalid("RVD backlink crosses streams"));
                }
                if header.user_metadata(chunk)?.is_none() {
                    let size = PREFIX
                        + u32_at(chunk, 32) as usize * ASN_SIZE
                        + u32_at(chunk, 36) as usize * LSN_SIZE;
                    if size != header.metadata_size as usize
                        || (HEADER + size).next_multiple_of(BLOCK) != header.header_size as usize
                        || header.header_size > self.master.geometry.max_record_size / 4
                    {
                        return Err(invalid("RVD stream checkpoint table size mismatch"));
                    }
                    table = Some(Vec::new());
                }
                prefix.copy_from_slice(&chunk[..PREFIX]);
            }
            if let Some(table) = &mut table {
                let data = if offset == 0 { &chunk[PREFIX..] } else { chunk };
                table
                    .try_reserve(data.len())
                    .map_err(|_| ErrorKind::OutOfMemory)?;
                table.extend_from_slice(data);
            }
            Ok(())
        })?;
        Ok(StreamRecord {
            header,
            prefix,
            table,
        })
    }
}

impl StreamIndex {
    fn add_asn(&mut self, asn: u64, version: u64, lsn: u64, hint: u32) -> Result<()> {
        if matches!(asn, 0 | u64::MAX) {
            return Err(invalid("reserved RVD ASN"));
        }
        let row = AsnEntry {
            version,
            lsn,
            io_buffer_size_hint: hint,
            lowest_lsn_of_higher_asns: lsn,
        };
        match self.asns.entry(asn) {
            Entry::Vacant(slot) => {
                slot.insert(row);
            }
            Entry::Occupied(mut slot) => {
                if slot.get().version == version {
                    return Err(invalid("duplicate RVD ASN version"));
                }
                if slot.get().version < version {
                    slot.insert(row);
                }
            }
        }
        Ok(())
    }

    fn add_lsn(&mut self, lsn: u64, header: u32, io: u32, upper: u64) -> Result<()> {
        let size = u64::from(header).next_multiple_of(BLOCK as u64) + u64::from(io);
        if header == 0
            || !io.is_multiple_of(BLOCK as u32)
            || !lsn.is_multiple_of(BLOCK as u64)
            || lsn + size > upper
            || self
                .lsns
                .first_key_value()
                .is_some_and(|(&next, _)| lsn + size > next)
        {
            return Err(invalid("invalid or unordered RVD LSN index entry"));
        }
        self.lsns.insert(
            lsn,
            LsnEntry {
                header_and_metadata_size: header,
                io_buffer_size: io,
            },
        );
        Ok(())
    }

    fn load_tables(
        &mut self,
        prefix: &[u8; PREFIX],
        table: &[u8],
        low: u64,
        start: u64,
    ) -> Result<()> {
        let asn_bytes = u32_at(prefix, 32) as usize * ASN_SIZE;
        let (asns, lsns) = table.split_at(asn_bytes);
        for row in asns.as_chunks::<ASN_SIZE>().0 {
            let lsn = u64_at(row, 16);
            if lsn >= start {
                return Err(invalid("RVD ASN refers beyond checkpoint"));
            }
            if lsn >= low {
                self.add_asn(u64_at(row, 0), u64_at(row, 8), lsn, u32_at(row, 24))?;
            }
        }
        for row in lsns.as_chunks::<LSN_SIZE>().0.iter().rev() {
            let lsn = u64_at(row, 0);
            if lsn >= start {
                return Err(invalid("RVD LSN index refers beyond checkpoint"));
            }
            if lsn >= low {
                self.add_lsn(lsn, u32_at(row, 8), u32_at(row, 12), start)?;
            }
        }
        Ok(())
    }

    fn finish(&mut self, high: u64) -> Result<()> {
        // ASN order need not match physical write order. Native truncation uses
        // the suffix minimum at the last removed ASN, not its own record LSN.
        let mut minimum = high;
        let mut cutoff = None;
        for (&asn, entry) in self.asns.iter_mut().rev() {
            minimum = minimum.min(entry.lsn);
            entry.lowest_lsn_of_higher_asns = minimum;
            if asn <= self.truncation_point && cutoff.is_none() {
                cutoff = minimum.checked_sub(1);
            }
        }
        self.asns.retain(|&asn, _| asn > self.truncation_point);
        if self.asns.is_empty() {
            cutoff = Some(high);
        }
        if let Some(cutoff) = cutoff {
            self.lsns.retain(|&lsn, _| lsn >= cutoff);
        }
        if self
            .asns
            .values()
            .any(|row| !self.lsns.contains_key(&row.lsn))
        {
            return Err(invalid("RVD ASN missing its physical LSN entry"));
        }
        Ok(())
    }
}
