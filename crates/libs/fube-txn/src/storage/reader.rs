// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! LogRecord::ReadNextRecordAsync and ReadPreviousRecordAsync.

use super::{codec, writer::State, PhysicalRecord};
use crate::{kernel::native_bytes::invalid, Result};
use fube_log::{LogicalLogReader, LogicalLogWriter};
use std::io::{self, BufReader, Read};

struct Cursor<'a> {
    stream: &'a LogicalLogReader<'a>,
    position: u64,
}

impl Read for Cursor<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let count = self.stream.read_at(self.position, bytes)?;
        self.position += count as u64;
        Ok(count)
    }
}

// Keep raw bytes, not a potentially much larger list of decoded records.
// Each copy or backup cursor retains its window across packet boundaries.
#[derive(Default)]
pub(crate) struct ReadWindow {
    start: u64,
    bytes: Vec<u8>,
}

impl ReadWindow {
    pub(super) fn load(
        stream: &LogicalLogWriter<'_>,
        start: u64,
        end: u64,
        read_ahead: usize,
    ) -> Result<Self> {
        if end > stream.marked_position() || end.saturating_sub(start) < 8 {
            return Err(invalid());
        }
        let remaining = end - start;
        let mut bytes = vec![0; remaining.min(read_ahead.max(4) as u64) as usize];
        if stream.read_at(start, &mut bytes)? != bytes.len() {
            return Err(invalid());
        }
        // Even with read-ahead off, one complete frame must make progress.
        let frame = length(&mut bytes.as_slice())? + 8;
        if frame as u64 > remaining {
            return Err(invalid());
        }
        if frame > bytes.len() {
            let offset = bytes.len();
            bytes.resize(frame, 0);
            if stream.read_at(start + offset as u64, &mut bytes[offset..])? != frame - offset {
                return Err(invalid());
            }
        }
        Ok(Self { start, bytes })
    }

    pub(crate) fn record(&self, position: u64) -> Result<Option<PhysicalRecord>> {
        let Some(offset) = position.checked_sub(self.start) else {
            return Ok(None);
        };
        if offset >= self.bytes.len() as u64 {
            return Ok(None);
        }
        let mut source = &self.bytes[offset as usize..];
        if source.len() < 4 {
            return Ok(None);
        }
        let size = length(&mut source)?;
        let Some(body) = source.get(..size + 4) else {
            return Ok(None);
        };
        decode_frame(position, body).map(Some)
    }
}

fn read_frame(source: &mut impl Read, position: u64, end: u64) -> Result<PhysicalRecord> {
    if position > end || end - position < 8 {
        return Err(invalid());
    }
    let size = length(source)?;
    if size as u64 + 8 > end - position {
        return Err(invalid());
    }
    let mut body = vec![0; size + 4];
    source.read_exact(&mut body)?;
    decode_frame(position, &body)
}

fn decode_frame(position: u64, body: &[u8]) -> Result<PhysicalRecord> {
    let size = body.len() - 4;
    if body[size..] != (size as u32).to_le_bytes() {
        return Err(invalid());
    }
    codec::decode(position, &body[..size])
}

fn length(source: &mut impl Read) -> Result<usize> {
    let mut bytes = [0; 4];
    source.read_exact(&mut bytes)?;
    let size = u32::from_le_bytes(bytes) as usize;
    // Logical record quota plus the common physical and parent sections.
    if !(36..=fube_data::Settings::default().operation_bytes + 32).contains(&size) {
        return Err(invalid());
    }
    Ok(size)
}

/// Seekable V2 frame reader limited to the recovered KTL marker.
pub struct PhysicalLogReader<'a> {
    stream: LogicalLogReader<'a>,
    read_ahead: usize,
}

impl<'a> PhysicalLogReader<'a> {
    /// Borrow recovered KTL history without reconstructing live transactions.
    pub fn new(stream: LogicalLogReader<'a>) -> Self {
        Self::with_read_ahead(stream, super::DEFAULT_READ_AHEAD)
    }

    pub(crate) fn with_read_ahead(stream: LogicalLogReader<'a>, read_ahead: usize) -> Self {
        Self { stream, read_ahead }
    }

    /// Exclusive upper byte boundary of the marked prefix.
    pub fn end(&self) -> u64 {
        self.stream.write_position()
    }

    /// First available logical byte, which need not be the first frame of a complete history.
    pub fn start(&self) -> u64 {
        self.stream.head_truncation_position().unwrap_or(0)
    }

    /// Scan in physical order with bounded read-ahead. The first error ends the scan.
    pub fn records(&self) -> impl Iterator<Item = Result<PhysicalRecord>> + '_ {
        self.records_from(self.start())
    }

    pub(super) fn records_from(
        &self,
        mut position: u64,
    ) -> impl Iterator<Item = Result<PhysicalRecord>> + '_ {
        let capacity = self
            .end()
            .saturating_sub(position)
            .min(self.read_ahead as u64);
        let mut source = BufReader::with_capacity(capacity as usize, self.cursor(position));
        std::iter::from_fn(move || {
            let record = self.next(&mut source, position).transpose()?;
            position = record.as_ref().map_or(self.end(), |r| r.next_position);
            Some(record)
        })
    }

    /// Decode the record starting at `position`. Only the exact end returns `None`.
    pub fn read_at(&self, position: u64) -> Result<Option<PhysicalRecord>> {
        self.next(&mut self.cursor(position), position)
    }

    fn cursor(&self, position: u64) -> Cursor<'_> {
        Cursor {
            stream: &self.stream,
            position,
        }
    }

    fn next(&self, source: &mut impl Read, position: u64) -> Result<Option<PhysicalRecord>> {
        if position == self.end() {
            return Ok(None);
        }
        if position < self.start() {
            return Err(invalid());
        }
        read_frame(source, position, self.end()).map(Some)
    }

    /// Follow the trailing length word immediately before `end`.
    pub fn read_previous(&self, end: u64) -> Result<Option<PhysicalRecord>> {
        if end == self.start() {
            return Ok(None);
        }
        if end > self.end() || end < self.start() + 8 {
            return Err(invalid());
        }
        let size = length(&mut self.cursor(end - 4))?;
        let position = end.checked_sub(size as u64 + 8).ok_or_else(invalid)?;
        let record = self.read_at(position)?.ok_or_else(invalid)?;
        if record.next_position != end {
            return Err(invalid());
        }
        Ok(Some(record))
    }

    /// Check the retained history, including sequence numbers, physical
    /// links, transaction parents and checkpoint references. No provider replay.
    pub fn validate(&self) -> Result<()> {
        State::recover(self).map(|_| ())
    }
}
