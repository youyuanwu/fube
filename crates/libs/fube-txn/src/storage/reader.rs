// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! LogRecord::ReadNextRecordAsync and ReadPreviousRecordAsync.

use super::{codec, writer::State, PhysicalRecord};
use crate::{
    kernel::{memory_log::CHUNK, native_bytes::invalid},
    Result,
};
use fube_log::{LogicalLogReader, LogicalLogWriter};
use std::io::{self, BufReader, Read};

fn cursor(position: u64, read_at: impl Fn(u64, &mut [u8]) -> io::Result<usize>) -> impl Read {
    struct Cursor<F>(u64, F);
    impl<F: Fn(u64, &mut [u8]) -> io::Result<usize>> Read for Cursor<F> {
        fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            let count = (self.1)(self.0, bytes)?;
            self.0 += count as u64;
            Ok(count)
        }
    }
    Cursor(position, read_at)
}

pub(super) fn read_marked_batch(
    stream: &LogicalLogWriter<'_>,
    mut position: u64,
    end: u64,
) -> Result<Vec<PhysicalRecord>> {
    if end > stream.marked_position() || position > end {
        return Err(invalid());
    }
    let limit = position.saturating_add(CHUNK as u64).min(end);
    let reader = cursor(position, |offset, bytes| stream.read_at(offset, bytes));
    let mut source = BufReader::with_capacity(CHUNK, reader.take(end - position));
    let mut records = Vec::new();
    while position < limit {
        let record = read_frame(&mut source, position, end)?;
        position = record.next_position;
        records.push(record);
    }
    Ok(records)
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
}

impl<'a> PhysicalLogReader<'a> {
    /// Use a recovered logical stream, without touching any transaction owners.
    pub fn new(stream: LogicalLogReader<'a>) -> Self {
        Self { stream }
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
        let mut source = BufReader::with_capacity(CHUNK, self.cursor(position));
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

    fn cursor(&self, position: u64) -> impl Read + '_ {
        cursor(position, |offset, bytes| self.stream.read_at(offset, bytes))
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
