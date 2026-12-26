// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Restore the append cursors from an intact physical log (KtlLog.cpp:677-721).

use super::{Location, RvdWriter, Stream, Trim};
use crate::{
    invalid,
    master::SPARSE,
    record::{DEFAULT_STREAM, LOGICAL_STREAM},
    ErrorKind, FileExt, LogicalLogReader, MasterBlock, MasterBlocks, OpenOptions, OpenOptionsExt,
    Path, ReadType, RecordHeader, Result, RvdContainer, StreamDirectory, Uuid, BLOCK,
    CHECKPOINT_STREAM_ID,
};
use std::os::unix::fs::MetadataExt;

#[derive(Clone, Copy)]
pub(super) enum Recovery {
    Standalone,
    Overlay,
    Shared,
}

impl RvdWriter {
    /// Resolve the sole user stream of a dedicated container while verifying
    /// that `path` still names the exclusively locked file.
    pub fn dedicated_stream(&self, path: &Path) -> Result<Uuid> {
        self.dedicated_stream_if_present(path)?
            .ok_or_else(|| invalid("expected a dedicated RVD stream"))
    }

    /// As [`Self::dedicated_stream`], but allow an empty container left by
    /// interruption between file creation and creation of its only stream.
    pub fn dedicated_stream_if_present(&self, path: &Path) -> Result<Option<Uuid>> {
        self.check_locked_file(path)?;
        if self.streams.len() > 1 {
            return Err(invalid("expected a dedicated RVD container"));
        }
        Ok(self.streams.first().map(|stream| stream.id))
    }

    pub(super) fn check_locked_file(&self, path: &Path) -> Result<()> {
        self.check_writer()?;
        let locked = self.log.file.metadata()?;
        let current = path.symlink_metadata()?;
        if !current.is_file()
            || current.nlink() != 1
            || (current.dev(), current.ino()) != (locked.dev(), locked.ino())
        {
            return Err(invalid("expected the locked RVD container"));
        }
        Ok(())
    }

    /// Verify the expected stream and locked path before whole-file removal.
    pub fn check_dedicated(&self, path: &Path, stream: Uuid) -> Result<()> {
        if self.dedicated_stream(path)? != stream {
            return Err(invalid("unexpected dedicated RVD stream"));
        }
        Ok(())
    }

    /// Exclusively lock an existing sparse container and reconstruct its writer
    /// state. This never creates, repairs or truncates a file. Only use on an
    /// offline container whose other users honor the same advisory locks.
    pub fn resume(path: &Path, id: Uuid) -> Result<Self> {
        Self::resume_inner(path, id, Recovery::Standalone)
    }

    pub(super) fn resume_inner(path: &Path, id: Uuid, recovery: Recovery) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        file.try_lock()?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.nlink() != 1 {
            return Err(invalid("RVD writer requires an unaliased regular file"));
        }
        let (master, valid) = MasterBlock::read(&file, id)?;
        if valid != MasterBlocks::Both {
            return Err(invalid("RVD write resumption requires both master blocks"));
        }
        // Read-only recovery deliberately tolerates disagreement in fields
        // other than the signature. Never choose a geometry for writes that way.
        let mut block = [0; BLOCK];
        for offset in [0, master.file_size - BLOCK as u64] {
            file.read_exact_at(&mut block, offset)?;
            if block != master.encode(offset) {
                return Err(invalid("inconsistent or noncanonical RVD master blocks"));
            }
        }
        if master.creation_flags != SPARSE {
            return Err(ErrorKind::Unsupported.into());
        }
        Self::check_geometry(master.geometry)?;
        let mut writer = Self::empty(RvdContainer {
            file,
            master,
            valid,
        });
        let log = &writer.log;
        if let Some(recovered) = log.recover_physical_log()? {
            if recovered.highest_record_lsn != recovered.highest_completed_lsn {
                return Err(invalid("unsettled RVD physical tail"));
            }
            let directory = recovered.directory;
            let last = log.verify_history(&directory, recovery)?;
            if last.lsn != recovered.highest_completed_lsn {
                return Err(invalid("RVD tail disagrees with retained history"));
            }
            writer.last = Some(last);
            writer.physical = Some(Location::from(
                log.read_record_header(directory.checkpoint_lsn)?,
            ));
            writer.physical_low = directory.streams[&CHECKPOINT_STREAM_ID]
                .lowest_lsn
                .ok_or_else(|| invalid("missing RVD checkpoint stream limits"))?;
            writer.reclaimed = log.reusable_prefix(&directory)?;
            for &stream in directory.streams.keys() {
                if stream != CHECKPOINT_STREAM_ID {
                    writer
                        .streams
                        .push(Stream::restore(log, &directory, stream, recovery)?);
                }
            }
        }
        // A process exit may have left complete records in the page cache.
        // Establish their durability before naming them as completed on disk.
        log.file.sync_all()?;
        Ok(writer)
    }

    /// Inspect a stream's marked prefix without releasing exclusive ownership.
    /// The borrow prevents writes until inspection finishes.
    pub fn recovered_logical_stream(&self, id: Uuid) -> Result<LogicalLogReader<'_>> {
        self.check_writer()?;
        let last = self.last.ok_or(ErrorKind::NotFound)?;
        let directory = self.log.recover_stream_directory(last.lsn)?;
        self.log.open_logical_stream(&directory, id)
    }
}

impl From<RecordHeader> for Location {
    fn from(record: RecordHeader) -> Self {
        Self {
            lsn: record.lsn,
            header: record.header_size,
            io: record.io_buffer_size,
        }
    }
}

impl RvdContainer {
    // Offline inspection can stop at a checkpoint. A new writer must not
    // turn a hole or a damaged earlier payload into a new completed prefix.
    fn verify_history(&self, directory: &StreamDirectory, recovery: Recovery) -> Result<Location> {
        let mut cursor = directory.lowest_lsn.next_multiple_of(BLOCK as u64);
        let mut checkpoint = None;
        loop {
            let header = self
                .verify_head_record(cursor)?
                .ok_or_else(|| invalid("unverified payload in retained RVD history"))?;
            let stream = directory.streams.get(&header.stream_id);
            // A sibling can pin physical records of a stream removed by a
            // later shared directory checkpoint, even after ID reuse.
            let retired = matches!(recovery, Recovery::Shared)
                && header.stream_type == LOGICAL_STREAM
                && cursor < directory.checkpoint_lsn
                && stream
                    .and_then(|s| s.lowest_lsn)
                    .is_none_or(|low| cursor < low);
            if (!retired
                && stream.is_none_or(|s| {
                    header.stream_type != s.stream_type || Some(cursor) > s.highest_lsn
                }))
                || header.end() > directory.next_lsn
                || (checkpoint.is_some() && header.last_checkpoint_lsn != checkpoint)
            {
                return Err(invalid("inconsistent retained RVD history"));
            }
            if header.stream_id == CHECKPOINT_STREAM_ID {
                checkpoint = Some(cursor);
            }
            cursor = header.end();
            if cursor == directory.next_lsn {
                return Ok(header.into());
            }
        }
    }

    // A synced trim checkpoint does not prove that hole punching finished.
    // Credit only the contiguous zeroed space before the protected window.
    fn reusable_prefix(&self, directory: &StreamDirectory) -> Result<u64> {
        let space = self.ring_size();
        let mut cursor = directory.next_lsn;
        let window = cursor.saturating_sub(u64::from(self.master.geometry.max_queued_write_depth));
        let limit = space + directory.lowest_lsn.min(window) / BLOCK as u64 * BLOCK as u64;
        let mut block = [0; BLOCK];
        while cursor < limit {
            let offset = cursor % space;
            let data = self.next_data(offset)?;
            if data > offset {
                cursor += (data - offset).min(limit - cursor);
                continue;
            }
            self.file.read_exact_at(&mut block, BLOCK as u64 + offset)?;
            if block != [0; BLOCK] {
                break;
            }
            cursor += BLOCK as u64;
        }
        let reserve = 2 * u64::from(self.master.geometry.max_record_size);
        if cursor < space || cursor - directory.next_lsn < reserve {
            return Err(invalid("unexpected data beyond the RVD tail"));
        }
        Ok(cursor - space)
    }
}

impl Stream {
    fn restore(
        log: &RvdContainer,
        directory: &StreamDirectory,
        id: Uuid,
        recovery: Recovery,
    ) -> Result<Self> {
        let info = &directory.streams[&id];
        let kind = info.stream_type;
        let index = match kind {
            DEFAULT_STREAM => {
                let stream = log.open_stream(directory, id)?;
                if stream.index.truncation_point != 0 {
                    return Err(ErrorKind::Unsupported.into());
                }
                for &asn in stream.index.asns.keys() {
                    stream.read(asn, ReadType::Exact)?;
                }
                stream.index
            }
            // Neither side of an interrupted destage has to be contiguous
            // alone. Only expose a writer after verifying the merged stream.
            LOGICAL_STREAM if matches!(recovery, Recovery::Overlay | Recovery::Shared) => {
                log.recover_stream_index(directory, id)?
            }
            LOGICAL_STREAM => log
                .open_logical_stream(directory, id)?
                .into_verified_index()?,
            _ => return Err(ErrorKind::Unsupported.into()),
        };
        let mut records = Vec::new();
        records
            .try_reserve_exact(index.lsns.len())
            .map_err(|_| ErrorKind::OutOfMemory)?;
        for (&lsn, extent) in &index.lsns {
            let header = log.read_record_header(lsn)?;
            if header.stream_id != id
                || header.stream_type != kind
                || header.io_buffer_size != extent.io_buffer_size
                || (extent.header_and_metadata_size as usize).next_multiple_of(BLOCK)
                    != header.header_size as usize
            {
                return Err(invalid("RVD stream index extent mismatch"));
            }
            records.push(Location::from(header));
        }
        let drained = matches!(recovery, Recovery::Shared)
            && kind == LOGICAL_STREAM
            && info.lowest_lsn == info.highest_lsn
            && info.highest_lsn == info.next_lsn;
        if !drained
            && (records.last().map(|r| r.lsn) != info.highest_lsn
                || records.last().map(|r| r.end()) != info.next_lsn)
        {
            return Err(invalid("RVD stream index does not reach its tail"));
        }
        // Recovery reports the lowest retained checkpoint segment, whereas
        // the writer measures the next interval from the final segment.
        let checkpoint = index
            .checkpoint_lsn
            .and_then(|start| index.lsns.range(start..).next().map(|(&lsn, _)| lsn));
        let mut asns = std::collections::BTreeMap::new();
        for (asn, entry) in index.asns {
            let slot = records
                .binary_search_by_key(&entry.lsn, |r| r.lsn)
                .map_err(|_| invalid("RVD ASN missing physical record"))?;
            asns.insert(asn, (entry.version, records[slot]));
        }
        let trim = info.lowest_lsn.map(|low_lsn| Trim {
            through_asn: index.truncation_point,
            low_lsn,
        });
        Ok(Self {
            id,
            kind,
            asns,
            records,
            checkpoint,
            trim,
        })
    }
}
