// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! RvdLogRecovery::SearchFinalHighLsnReadComplete and ValidateLogHeadRecords.

use super::{
    invalid, master::SPARSE, ErrorKind, FileExt, RecordHeader, Result, RvdContainer,
    StreamDirectory, BLOCK, CHECKPOINT_STREAM_ID,
};
use std::{io, os::fd::AsRawFd};

/// Read-only RVD recovery result. Neither position is a logical flush marker.
#[derive(Debug)]
pub struct RecoveredLog {
    /// Highest correctly placed, checksummed header seen, possibly past a hole.
    pub highest_record_lsn: u64,
    /// Last accepted physical record, inclusive. Resume at `directory.next_lsn`.
    pub highest_completed_lsn: u64,
    pub directory: StreamDirectory,
}

impl RvdContainer {
    /// Discover the physical tail of an offline container and recover stream
    /// limits. `None` means an all-zero ring. Never repairs or truncates the file.
    pub fn recover_physical_log(&self) -> Result<Option<RecoveredLog>> {
        let Some(high) = self.highest_header()? else {
            return Ok(None);
        };
        let highest_record_lsn = high.lsn;
        let observed_completion = high.highest_completed_lsn;
        self.check_hole(high.end())?;
        let head = self.contiguous_head(high)?;
        // A header beyond a gap cannot extend the prefix, but its writer
        // may already have observed completion of a record before the gap.
        let mut lsn = observed_completion
            .max(head.highest_completed_lsn)
            .unwrap_or(0);
        if !lsn.is_multiple_of(BLOCK as u64)
            || lsn > head.lsn
            || head.end() - lsn > self.ring_size()
        {
            return Err(invalid("invalid RVD completed-record anchor"));
        }

        // Header CRCs exclude the I/O buffer. Validate the possible in-flight
        // region starting with the writer's last known completed record.
        let mut completed = None;
        while lsn <= head.lsn {
            let Some(record) = self.verify_head_record(lsn)? else {
                break;
            };
            if lsn < head.lsn && record.end() > head.lsn {
                return Err(invalid("overlapping RVD tail records"));
            }
            completed = Some(lsn);
            lsn = record.end();
        }
        let highest_completed_lsn =
            completed.ok_or_else(|| invalid("RVD completed-record payload failed verification"))?;
        let directory = self.recover_stream_directory(highest_completed_lsn)?;
        Ok(Some(RecoveredLog {
            highest_record_lsn,
            highest_completed_lsn,
            directory,
        }))
    }

    // Offline inspection scans allocated blocks rather than binary searching
    // the native logger's queued-write chunks. Never skip a newer turn of the
    // ring based on an old header's claimed record length.
    fn highest_header(&self) -> Result<Option<RecordHeader>> {
        let mut highest: Option<RecordHeader> = None;
        let mut nonzero = false;
        let mut page = [0; 64 * 1024];
        let mut offset = 0;
        while offset < self.ring_size() {
            let length = (self.ring_size() - offset).min(page.len() as u64) as usize;
            let bytes = &mut page[..length];
            self.file.read_exact_at(bytes, BLOCK as u64 + offset)?;
            if bytes.iter().all(|&b| b == 0) {
                offset = self.next_data(offset + length as u64)?;
                continue;
            }
            nonzero = true;
            for block in bytes.as_chunks::<BLOCK>().0 {
                let lsn = u64::from_le_bytes(block[..8].try_into().unwrap());
                if lsn < i64::MAX as u64
                    && lsn % self.ring_size() == offset
                    && highest.as_ref().is_none_or(|h| lsn > h.lsn)
                {
                    if let Some(header) = self.probe(lsn)? {
                        highest = Some(header);
                    }
                }
                offset += BLOCK as u64;
            }
        }
        if highest.is_none() && nonzero {
            return Err(invalid("nonempty RVD ring without a valid record"));
        }
        Ok(highest)
    }

    pub(super) fn next_data(&self, offset: u64) -> Result<u64> {
        // SAFETY: the file owns this descriptor throughout the call. All reads
        // are positioned and never depend on the descriptor's shared cursor.
        let next = unsafe {
            libc::lseek(
                self.file.as_raw_fd(),
                (offset + BLOCK as u64) as i64,
                libc::SEEK_DATA,
            )
        };
        if next >= 0 {
            return Ok((next as u64 / BLOCK as u64 - 1) * BLOCK as u64);
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error() {
            Some(libc::ENXIO) => Ok(self.ring_size()),
            // Filesystems without SEEK_DATA still support the linear scan.
            Some(libc::EINVAL) => Ok(offset),
            _ => Err(error),
        }
    }

    fn probe(&self, lsn: u64) -> Result<Option<RecordHeader>> {
        match self.read_record_header(lsn) {
            Ok(header) => Ok(Some(header)),
            // An arbitrary ring block may be padding, user data or a stale turn.
            Err(error) if error.kind() == ErrorKind::InvalidData => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn check_hole(&self, lsn: u64) -> Result<()> {
        if self.master.creation_flags & SPARSE == 0 {
            return Ok(());
        }
        let mut block = [0; BLOCK];
        let position = lsn % self.ring_size();
        self.file
            .read_exact_at(&mut block, BLOCK as u64 + position)?;
        if block == [0; BLOCK] {
            return Ok(());
        }
        let old = u64::from_le_bytes(block[..8].try_into().unwrap());
        if old < lsn && old % self.ring_size() == position && self.probe(old)?.is_some() {
            return Ok(());
        }
        Err(invalid("corrupt nonzero block at sparse RVD hole"))
    }

    fn contiguous_head(&self, high: RecordHeader) -> Result<RecordHeader> {
        // Parallel writes can land out of order, but only within the final
        // write-depth window. It may begin in the middle of an older record.
        let depth = u64::from(self.master.geometry.max_queued_write_depth);
        let mut cursor = high.end().saturating_sub(depth);
        let mut previous = None;
        while cursor < high.lsn {
            if let Some(record) = self.probe(cursor)? {
                cursor = record.end();
                previous = Some(record);
            } else if let Some(last) = previous {
                self.check_hole(cursor)?;
                return Ok(last);
            } else {
                cursor += BLOCK as u64;
            }
        }
        if cursor != high.lsn {
            return Err(invalid("overlapping RVD records in write-depth window"));
        }
        Ok(high)
    }

    pub(super) fn verify_head_record(&self, lsn: u64) -> Result<Option<RecordHeader>> {
        // KtlLogVerify::VerifyRecordCallback (ktlshim/LLRecord.cpp:668).
        enum Verification {
            Checkpoint,
            Torn,
            Expected(u64),
        }
        let mut verification = Verification::Checkpoint;
        let record = self.read_record(lsn, |header, offset, chunk| {
            if offset != 0 {
                return Ok(());
            }
            if header.stream_id == CHECKPOINT_STREAM_ID {
                if header.io_buffer_size != 0 {
                    return Err(invalid("RVD physical checkpoint has an I/O payload"));
                }
                return Ok(());
            }
            let Some(user) = header.user_metadata(chunk)? else {
                return Ok(());
            };
            verification = match header.verification(user)? {
                Some(info) => Verification::Expected(info.checksum),
                None => Verification::Torn,
            };
            Ok(())
        })?;
        let expected = match verification {
            Verification::Checkpoint => return Ok(Some(record)),
            Verification::Torn => return Ok(None),
            Verification::Expected(crc) => crc,
        };
        Ok(self
            .verify_payload(&record, expected, |_| {})?
            .then_some(record))
    }
}
