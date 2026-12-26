// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! KLogicalLog.h, LogicalLogBuffer::SealForWrite and OverlayStream tail recovery.

use super::{
    crc64, invalid,
    record::{LOGICAL_STREAM, RESERVED},
    writer::OverlayWriter,
    ErrorKind, ReadType, Result, RvdContainer, RvdStream, RvdWriter, SharedLog, StreamDirectory,
    StreamIndex, UserRecord, Uuid, BLOCK,
};
use std::ops::Bound::{Excluded, Unbounded};

const METADATA_HEADER: usize = 8;
const STREAM_HEADER: usize = 72;
pub(super) const PREFIX: usize = METADATA_HEADER + STREAM_HEADER;
pub(super) const INLINE: usize = BLOCK - RESERVED;
const SIGNATURE: u64 = 0xabcd_ef00_00fe_dcba;

#[derive(Clone, Copy)]
pub(super) struct BlockHeader {
    pub asn: u64,
    pub version: u64,
    pub marker: Option<u32>,
    pub head: Option<u64>,
}

impl BlockHeader {
    pub fn seal(self, id: Uuid, buffer: &mut Vec<u8>) -> (&[u8], &[u8]) {
        buffer[..4].copy_from_slice(&((RESERVED + METADATA_HEADER) as u32).to_le_bytes());
        buffer[4..8].copy_from_slice(&self.marker.map_or(0, |n| n + 1).to_le_bytes());
        let (prefix, data) = buffer.split_at_mut(PREFIX);
        let header = &mut prefix[METADATA_HEADER..];
        header.fill(0);
        header[..8].copy_from_slice(&SIGNATURE.to_le_bytes());
        header[8..24].copy_from_slice(&id.to_bytes_le());
        header[24..32].copy_from_slice(&self.asn.to_le_bytes());
        if PREFIX + data.len() > INLINE {
            header[40..48].copy_from_slice(&crc64(0, data).to_le_bytes());
        }
        header[48..56].copy_from_slice(&self.version.to_le_bytes());
        header[56..64].copy_from_slice(&self.head.unwrap_or(u64::MAX).to_le_bytes());
        header[64..68].copy_from_slice(&(data.len() as u32).to_le_bytes());
        let checksum = crc64(0, header);
        header[32..40].copy_from_slice(&checksum.to_le_bytes());
        if buffer.len() > INLINE {
            let padded = INLINE + (buffer.len() - INLINE).next_multiple_of(BLOCK);
            buffer.resize(padded, 0);
        }
        buffer.split_at(buffer.len().min(INLINE))
    }
}

/// Buffered logical stream. Drop waits for submitted overlay work but does
/// not flush pending bytes. Use [`Self::drain`] to observe late failures.
pub struct LogicalLogWriter<'a> {
    writer: Target<'a>,
    id: Uuid,
    buffer: Vec<u8>,
    capacity: usize,
    flushed: u64,
    marked: u64,
    head: Option<u64>,
    published_head: Option<u64>,
    carry_marker: bool,
    operation: u64,
    failed: bool,
}

enum Target<'a> {
    Dedicated(&'a mut RvdWriter),
    Overlay(OverlayWriter),
}

impl RvdWriter {
    /// Create a KTL logical stream. The returned handle exclusively borrows
    /// the writer; a raw default-stream append cannot write to this stream.
    pub fn create_logical_stream(&mut self, id: Uuid) -> Result<LogicalLogWriter<'_>> {
        let (buffer, capacity) = self.logical_buffer()?;
        if let Some((shared, _)) = &self.staging {
            if self.has_streams() {
                return Err(ErrorKind::InvalidInput.into());
            }
            shared.create_shared_stream(id)?;
        }
        self.create_typed_stream(id, LOGICAL_STREAM)?;
        Ok(LogicalLogWriter {
            writer: Target::Dedicated(self),
            id,
            buffer,
            capacity,
            flushed: 0,
            marked: 0,
            head: None,
            published_head: None,
            carry_marker: false,
            operation: 1,
            failed: false,
        })
    }

    /// Continue at the last marker, using an operation ID above all physical
    /// writes, including unmarked records in the discarded suffix.
    pub fn resume_logical_stream(&mut self, id: Uuid) -> Result<LogicalLogWriter<'_>> {
        LogicalLogWriter::resume(self, id, |writer| Ok(Target::Dedicated(writer)))
    }

    /// Run the live writer with exclusive ownership of the dedicated file.
    /// On success the returned container has drained all submitted writes
    /// without releasing its lock. The callback must flush buffered bytes.
    pub fn run_logical_stream<E: From<std::io::Error>>(
        mut self,
        id: Uuid,
        run: impl FnOnce(&mut LogicalLogWriter<'_>) -> std::result::Result<(), E>,
    ) -> std::result::Result<Self, E> {
        if let Some((shared, dedicated_only)) = self.staging.clone() {
            let mut stream = LogicalLogWriter::overlay(&shared, id, self)?;
            if dedicated_only {
                stream.configure_writes_to_only_dedicated_log()?;
            }
            run(&mut stream)?;
            let Target::Overlay(writer) = stream.writer else {
                unreachable!()
            };
            Ok(writer.finish()?)
        } else {
            run(&mut self.resume_logical_stream(id)?)?;
            Ok(self)
        }
    }

    fn logical_buffer(&self) -> Result<(Vec<u8>, usize)> {
        // RvdLogOnDiskConfig::GetMaxUserMetadataSize is the maximum block
        // size reported by QueryLogicalLogTailAsnAndHighestOperation.
        let block_size = self.geometry().max_record_size as usize / 4 - BLOCK;
        if block_size < BLOCK || !block_size.is_multiple_of(BLOCK) {
            return Err(std::io::Error::new(
                ErrorKind::InvalidInput,
                "invalid KTL logical block geometry",
            ));
        }
        let capacity = block_size - RESERVED;
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(capacity)
            .map_err(|_| ErrorKind::OutOfMemory)?;
        buffer.resize(PREFIX, 0);
        Ok((buffer, capacity))
    }
}

impl LogicalLogWriter<'static> {
    pub(super) fn overlay(shared: &SharedLog, id: Uuid, dedicated: RvdWriter) -> Result<Self> {
        Self::resume(dedicated, id, |writer| {
            OverlayWriter::start(shared, id, writer).map(Target::Overlay)
        })
    }

    #[cfg(test)]
    pub(crate) fn overlay_writer(&self) -> &OverlayWriter {
        let Target::Overlay(writer) = &self.writer else {
            panic!("expected paired writer")
        };
        writer
    }
}

impl<'a> LogicalLogWriter<'a> {
    fn check_writer(&self) -> Result<()> {
        if self.failed {
            return Err(ErrorKind::BrokenPipe.into());
        }
        if let Target::Overlay(writer) = &self.writer {
            writer.check_failure()?;
        }
        Ok(())
    }

    fn resume<T: std::borrow::Borrow<RvdWriter>>(
        container: T,
        id: Uuid,
        bind: impl FnOnce(T) -> Result<Target<'a>>,
    ) -> Result<Self> {
        let reader = container.borrow().recovered_logical_stream(id)?;
        let position = reader.tail;
        let head = reader.head;
        let carry_marker = reader.carry_marker;
        let operation = reader
            .highest_operation
            .checked_add(1)
            .ok_or(ErrorKind::FileTooLarge)?;
        let (buffer, capacity) = container.borrow().logical_buffer()?;
        Ok(Self {
            writer: bind(container)?,
            id,
            buffer,
            capacity,
            flushed: position,
            marked: position,
            head,
            published_head: head,
            carry_marker,
            operation,
            failed: false,
        })
    }

    /// Wait for all submitted writes to reach the dedicated log, without
    /// flushing any buffered bytes. Reports late dedicated write failures.
    pub fn drain(&self) -> Result<()> {
        if self.failed {
            return Err(ErrorKind::BrokenPipe.into());
        }
        match &self.writer {
            Target::Dedicated(_) => Ok(()),
            Target::Overlay(writer) => writer.drain(),
        }
    }

    /// Bypass the shared log on subsequent writes (SF OptimizeForLocalSSD).
    pub fn configure_writes_to_only_dedicated_log(&mut self) -> Result<()> {
        self.drain()?;
        match &mut self.writer {
            Target::Overlay(writer) => writer.dedicated_only = true,
            Target::Dedicated(writer) => {
                if let Some((_, only)) = &mut writer.staging {
                    *only = true;
                }
            }
        }
        Ok(())
    }

    /// Force each subsequent overlay write to flush the dedicated batch.
    /// Like KTL's DisableCoalescingWrites, this does not itself drain it.
    pub fn disable_coalescing_writes(&mut self) -> Result<()> {
        self.set_coalescing(false)
    }

    /// Restore the default batching of subsequent live overlay writes.
    pub fn enable_coalescing_writes(&mut self) -> Result<()> {
        self.set_coalescing(true)
    }

    fn set_coalescing(&mut self, enabled: bool) -> Result<()> {
        self.check_writer()?;
        let Target::Overlay(writer) = &mut self.writer else {
            return Err(ErrorKind::Unsupported.into());
        };
        writer.coalescing = enabled;
        Ok(())
    }

    /// Set KTL's outstanding dedicated write threshold for a live overlay.
    /// `None` disables the byte limit. The native minimum is 16 MiB.
    pub fn set_write_throttle_threshold(&mut self, bytes: Option<u64>) -> Result<Option<u64>> {
        self.check_writer()?;
        if bytes.is_some_and(|n| !(16 << 20..=i64::MAX as u64).contains(&n)) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let Target::Overlay(writer) = &mut self.writer else {
            return Err(ErrorKind::Unsupported.into());
        };
        Ok(std::mem::replace(&mut writer.throttle, bytes))
    }

    /// Enable ordinary shared and dedicated writes on a paired stream.
    pub fn configure_writes_to_shared_and_dedicated_log(&mut self) -> Result<()> {
        self.drain()?;
        match &mut self.writer {
            Target::Dedicated(writer) => {
                let (_, only) = writer.staging.as_mut().ok_or(ErrorKind::Unsupported)?;
                *only = false;
                Ok(())
            }
            Target::Overlay(writer) => {
                writer.dedicated_only = false;
                Ok(())
            }
        }
    }

    /// Zero-based position including bytes not yet flushed.
    pub fn write_position(&self) -> u64 {
        self.flushed + (self.buffer.len() - PREFIX) as u64
    }

    /// End of the last successfully marked prefix.
    pub fn marked_position(&self) -> u64 {
        self.marked
    }

    /// Read only the published logical prefix using the live writer index.
    /// Buffered bytes and a head request awaiting a marker are invisible.
    pub fn read_at(&self, position: u64, output: &mut [u8]) -> Result<usize> {
        if self.failed {
            return Err(ErrorKind::BrokenPipe.into());
        }
        read_logical(
            self.id,
            self.published_head,
            self.marked,
            position,
            output,
            |asn| match &self.writer {
                Target::Dedicated(writer) => writer.logical_block(self.id, asn),
                Target::Overlay(writer) => writer.logical_block(asn),
            },
        )
    }

    /// Requested head, including a change not yet published by a marked write.
    pub fn head_truncation_position(&self) -> Option<u64> {
        self.head
    }

    /// Keep bytes starting at `position`. A nonempty marked flush or explicit
    /// tail truncation publishes the request before any ring space is reused.
    pub fn truncate_head(&mut self, position: u64) -> Result<()> {
        self.check_writer()?;
        if position > self.write_position() {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.head = self.head.max(Some(position));
        Ok(())
    }

    /// Flush pending bytes without a barrier, then write the native zero-byte
    /// marker at `position`. The next write starts at that same logical offset.
    pub fn truncate_tail(&mut self, position: u64) -> Result<()> {
        self.check_writer()?;
        if position >= self.write_position() || self.head.is_some_and(|head| position <= head) {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.flush()?;
        self.seal(true, Some(position))
    }

    /// Buffer bytes, flushing unmarked blocks only when more input remains.
    pub fn append(&mut self, mut bytes: &[u8]) -> Result<()> {
        self.check_writer()?;
        if bytes.len() as u64 > i64::MAX as u64 - self.write_position() {
            return Err(ErrorKind::InvalidInput.into());
        }
        while !bytes.is_empty() {
            if self.buffer.len() == self.capacity {
                self.flush()?;
            }
            let count = bytes.len().min(self.capacity - self.buffer.len());
            self.buffer.extend_from_slice(&bytes[..count]);
            bytes = &bytes[count..];
        }
        Ok(())
    }

    /// Persist the buffered block without advancing the recovery marker.
    pub fn flush(&mut self) -> Result<()> {
        self.seal(false, None)
    }

    /// Persist a nonempty block with an end marker. An empty flush is a no-op.
    pub fn flush_with_marker(&mut self) -> Result<()> {
        self.seal(true, None)
    }

    fn seal(&mut self, mark: bool, truncate_at: Option<u64>) -> Result<()> {
        self.check_writer()?;
        let size = self.buffer.len() - PREFIX;
        if size == 0 && truncate_at.is_none() {
            return Ok(());
        }
        let next_operation = self
            .operation
            .checked_add(1)
            .ok_or(ErrorKind::FileTooLarge)?;
        let start = truncate_at.unwrap_or(self.flushed);
        let asn = start + 1;
        // An unmarked replacement of the zero-byte record at the same ASN
        // must preserve its marker at the beginning, not mark the new bytes.
        let marker = if mark {
            Some(size as u32)
        } else {
            self.carry_marker.then_some(0)
        };
        let head = if mark { self.head } else { self.published_head };
        let header = BlockHeader {
            asn,
            version: self.operation,
            marker,
            head,
        };
        let (metadata, io) = header.seal(self.id, &mut self.buffer);
        let new_head = head.filter(|_| head != self.published_head);
        let result = match &mut self.writer {
            Target::Dedicated(writer) => {
                writer.append_logical(self.id, asn, self.operation, metadata, io, new_head)
            }
            Target::Overlay(writer) => writer.write(header, metadata, io, new_head, size),
        };
        self.buffer.truncate(PREFIX + size);
        if let Err(error) = result {
            // An append can span already persisted unmarked blocks. Never
            // let a later caller accidentally mark a partially accepted append.
            self.failed = true;
            return Err(error);
        }
        self.flushed = start + size as u64;
        self.carry_marker = truncate_at.is_some();
        self.operation = next_operation;
        self.buffer.truncate(PREFIX);
        if mark {
            self.marked = self.flushed;
            self.published_head = head;
        }
        Ok(())
    }
}

/// Read-only logical prefix recovered from one dedicated physical stream.
pub struct LogicalLogReader<'a> {
    stream: RvdStream<'a>,
    tail: u64,
    highest_operation: u64,
    head: Option<u64>,
    carry_marker: bool,
}

impl RvdContainer {
    /// Recover the most recent marked byte boundary without deleting obsolete
    /// records or assuming the highest physical record ended a logical write.
    pub fn open_logical_stream(
        &self,
        directory: &StreamDirectory,
        id: Uuid,
    ) -> Result<LogicalLogReader<'_>> {
        let mut stream = self.open_stream(directory, id)?;
        if stream.stream_type != LOGICAL_STREAM {
            return Err(ErrorKind::InvalidInput.into());
        }
        // DetermineStreamTailAsn: later ASNs with lower/equal versions are
        // remnants of an overwritten tail, not part of the current stream.
        let mut highest_operation = 0;
        stream.index.asns.retain(|_, entry| {
            if entry.version <= highest_operation {
                return false;
            }
            highest_operation = entry.version;
            true
        });
        let mut tail = 0;
        let mut head = None;
        let mut carry_marker = false;
        let mut unmarked_start = None;
        for &asn in stream.index.asns.keys().rev() {
            let record = stream.read_inner(asn, ReadType::Exact, true)?;
            let block = LogicalBlock::decode(record, id)?;
            if let Some(marker) = block.marker {
                tail = block.start + marker as u64;
                // OverlayStream requires a tail overwrite to carry its own
                // marker. A superseded marker cannot cover newer bytes.
                if unmarked_start.is_some_and(|start| tail > start)
                    || block.head.is_some_and(|start| start > tail)
                {
                    return Err(invalid("inconsistent KTL logical recovery boundary"));
                }
                head = block.head;
                carry_marker = marker == 0;
                break;
            }
            unmarked_start = Some(block.start);
        }
        Ok(LogicalLogReader {
            stream,
            tail,
            highest_operation,
            head,
            carry_marker,
        })
    }
}

impl LogicalLogReader<'_> {
    pub(super) fn into_verified_index(self) -> Result<StreamIndex> {
        let mut end = self.head.unwrap_or(0);
        for &asn in self.stream.index.asns.keys() {
            let record = self.stream.read_inner(asn, ReadType::Exact, true)?;
            let block = LogicalBlock::decode(record, self.stream.id)?;
            if block.start > end {
                return Err(invalid("gap in KTL logical stream"));
            }
            end = block.start + block.data.len() as u64;
        }
        if end < self.tail {
            return Err(invalid("KTL logical tail exceeds verified data"));
        }
        Ok(self.stream.index)
    }

    /// Exclusive end of recoverable data, in zero-based stream bytes.
    pub fn write_position(&self) -> u64 {
        self.tail
    }

    /// Includes operations beyond the last marker, as in KTL recovery.
    pub fn highest_operation_id(&self) -> u64 {
        self.highest_operation
    }

    pub fn head_truncation_position(&self) -> Option<u64> {
        self.head
    }

    /// Read up to the marked end. Returns zero at EOF or before the retained head.
    pub fn read_at(&self, position: u64, output: &mut [u8]) -> Result<usize> {
        read_logical(
            self.stream.id,
            self.head,
            self.tail,
            position,
            output,
            |asn| {
                let record = self
                    .stream
                    .read_inner(asn, ReadType::Containing, true)
                    .map_err(|error| {
                        if error.kind() == ErrorKind::NotFound {
                            invalid("missing KTL logical record")
                        } else {
                            error
                        }
                    })?;
                let next = self
                    .stream
                    .index
                    .asns
                    .range((Excluded(record.asn), Unbounded))
                    .next()
                    .map(|(&asn, _)| asn);
                Ok((record, next))
            },
        )
    }
}

fn read_logical(
    id: Uuid,
    head: Option<u64>,
    tail: u64,
    mut position: u64,
    output: &mut [u8],
    read: impl Fn(u64) -> Result<(UserRecord, Option<u64>)>,
) -> Result<usize> {
    if head.is_some_and(|head| position < head) {
        return Ok(0);
    }
    let mut copied = 0;
    while position < tail && copied < output.len() {
        let (record, next) = read(position + 1)?;
        let next = next.map_or(tail, |asn| (asn - 1).min(tail));
        let block = LogicalBlock::decode(record, id)?;
        let offset = (position - block.start) as usize;
        let bytes = block
            .data
            .get(offset..)
            .filter(|data| !data.is_empty())
            .ok_or_else(|| invalid("gap in KTL logical stream"))?;
        let count = bytes
            .len()
            .min(output.len() - copied)
            .min((next - position) as usize);
        output[copied..copied + count].copy_from_slice(&bytes[..count]);
        copied += count;
        position += count as u64;
    }
    Ok(copied)
}

#[derive(PartialEq, Eq)]
pub(super) struct LogicalBlock {
    pub(super) start: u64,
    pub(super) marker: Option<u32>,
    pub(super) head: Option<u64>,
    pub(super) data: Vec<u8>,
}

impl LogicalBlock {
    pub(super) fn covers_final_write(&self, last: &Self) -> bool {
        let Some(offset) = last.start.checked_sub(self.start) else {
            return false;
        };
        let marker = self.marker.map(u64::from);
        let marked = match last.marker {
            Some(m) => marker == Some(offset + u64::from(m)),
            None => marker.is_none_or(|m| m <= offset),
        };
        marked
            && self.head == last.head
            && self
                .data
                .get(offset as usize..)
                .is_some_and(|data| data.starts_with(&last.data))
    }

    pub(super) fn decode(record: UserRecord, id: Uuid) -> Result<Self> {
        let mut data = record.metadata;
        let offset = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
        let marker = u32::from_le_bytes(data[4..8].try_into().unwrap()).checked_sub(1);
        if offset < RESERVED + METADATA_HEADER
            || !offset.is_multiple_of(8)
            || (offset < BLOCK && offset + STREAM_HEADER > BLOCK)
        {
            return Err(invalid("invalid KTL stream header offset"));
        }
        data.try_reserve_exact(record.io_buffer.len())
            .map_err(|_| ErrorKind::OutOfMemory)?;
        data.extend_from_slice(&record.io_buffer);
        let start = offset - RESERVED;
        let end = start + STREAM_HEADER;
        let header = data
            .get_mut(start..end)
            .ok_or_else(|| invalid("missing KTL stream header"))?;
        if header[..8] != SIGNATURE.to_le_bytes()
            || header[8..24] != id.to_bytes_le()
            || header[24..32] != record.asn.to_le_bytes()
            || header[48..56] != record.version.to_le_bytes()
        {
            return Err(invalid("KTL stream header identity mismatch"));
        }
        let expected = u64::from_le_bytes(header[32..40].try_into().unwrap());
        let data_crc = u64::from_le_bytes(header[40..48].try_into().unwrap());
        let head = u64::from_le_bytes(header[56..64].try_into().unwrap());
        let size = u32::from_le_bytes(header[64..68].try_into().unwrap()) as usize;
        header[32..40].fill(0);
        // Release coalescing can omit both inner CRCs. The RVD and KTL
        // verification checks have already covered metadata and I/O bytes.
        let checksummed = expected != 0 || data_crc != 0;
        if checksummed && expected != crc64(0, header) {
            return Err(invalid("KTL logical header checksum mismatch"));
        }
        if size > data.len() - end
            || marker.is_some_and(|n| n as usize > size)
            || record.asn - 1 > i64::MAX as u64 - size as u64
        {
            return Err(invalid("invalid KTL logical data size or marker"));
        }
        data.truncate(end + size);
        data.drain(..end);
        let computed = if end + size > INLINE {
            crc64(0, &data)
        } else {
            0
        };
        if checksummed && data_crc != computed {
            return Err(invalid("KTL logical data checksum mismatch"));
        }
        Ok(Self {
            start: record.asn - 1,
            marker,
            head: (head != u64::MAX).then_some(head),
            data,
        })
    }
}
