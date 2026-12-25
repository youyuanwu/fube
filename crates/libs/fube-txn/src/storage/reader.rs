// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! LogRecord::ReadNextRecordAsync and ReadPreviousRecordAsync.

use super::{codec, writer::State, PhysicalRecord};
use crate::{
    kernel::{memory_log::CHUNK, native_bytes::invalid},
    Result,
};
use fube_log::LogicalLogReader;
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
        let mut source = BufReader::with_capacity(
            CHUNK,
            Cursor {
                stream: &self.stream,
                position,
            },
        );
        std::iter::from_fn(move || {
            let record = self.next(&mut source, position).transpose()?;
            position = record.as_ref().map_or(self.end(), |r| r.next_position);
            Some(record)
        })
    }

    /// Decode the record starting at `position`. Only the exact end returns `None`.
    pub fn read_at(&self, position: u64) -> Result<Option<PhysicalRecord>> {
        self.next(
            &mut Cursor {
                stream: &self.stream,
                position,
            },
            position,
        )
    }

    fn next(&self, source: &mut impl Read, position: u64) -> Result<Option<PhysicalRecord>> {
        if position == self.end() {
            return Ok(None);
        }
        if position < self.start() || position > self.end() || self.end() - position < 8 {
            return Err(invalid());
        }
        let size = length(source)?;
        if size as u64 + 8 > self.end() - position {
            return Err(invalid());
        }
        let mut body = vec![0; size + 4];
        source.read_exact(&mut body)?;
        if body[size..] != (size as u32).to_le_bytes() {
            return Err(invalid());
        }
        codec::decode(position, &body[..size]).map(Some)
    }

    /// Follow the trailing length word immediately before `end`.
    pub fn read_previous(&self, end: u64) -> Result<Option<PhysicalRecord>> {
        if end == self.start() {
            return Ok(None);
        }
        if end > self.end() || end < self.start() + 8 {
            return Err(invalid());
        }
        let size = length(&mut Cursor {
            stream: &self.stream,
            position: end - 4,
        })?;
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
