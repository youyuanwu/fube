// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! KeyCheckpointFileAsyncEnumerator.h: keep one verified key chunk per file.

use super::{
    check_padding, invalid, read_key, read_properties, value_start, verified, KeyData, Record,
    StateSerializer, ALIGNMENT, MAX_CHUNK, PAGE,
};
use fube_txn::{Error, Result};
use std::{fs::File, os::unix::fs::FileExt};

pub(super) struct KeyReader {
    file: File,
    size: u64,
    offset: u64,
    chunk: Vec<u8>,
    cursor: usize,
    value_size: u64,
    value_end: u64,
    pub(super) remaining_keys: u64,
    pub(super) remaining_values: u64,
}

impl KeyReader {
    pub(super) fn new(file: File, values: &File, id: u32) -> Result<Self> {
        let (size, remaining_keys) = read_properties(&file, id)?;
        let (value_size, remaining_values) = read_properties(values, id)?;
        if remaining_values > remaining_keys {
            return Err(invalid());
        }
        Ok(Self {
            file,
            size,
            offset: 0,
            chunk: Vec::new(),
            cursor: 0,
            value_size,
            value_end: 0,
            remaining_keys,
            remaining_values,
        })
    }

    fn read_chunk(&mut self) -> Result<()> {
        let mut header = [0; 8];
        self.file.read_exact_at(&mut header, self.offset)?;
        let length = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        if !(48..=MAX_CHUNK).contains(&length)
            || !length.is_multiple_of(ALIGNMENT)
            || length as u64 > self.size - self.offset
        {
            return Err(invalid());
        }
        check_padding(&header[4..])?;
        self.chunk.resize(length, 0);
        self.chunk[..8].copy_from_slice(&header);
        self.file
            .read_exact_at(&mut self.chunk[8..], self.offset + 8)?;
        verified(&self.chunk)?;
        self.chunk.truncate(length - 8);
        self.cursor = 8;
        self.offset += length.next_multiple_of(PAGE) as u64;
        Ok(())
    }

    // The caller still owns the previous key, even across chunk boundaries.
    pub(super) fn next<K: Ord + 'static>(
        &mut self,
        serializer: &dyn StateSerializer<K>,
        previous: Option<&K>,
    ) -> Result<Option<(K, KeyData)>> {
        if self.cursor == self.chunk.len() {
            if self.offset == self.size {
                if self.remaining_keys != 0
                    || self.remaining_values != 0
                    || self.value_end.next_multiple_of(PAGE as u64) != self.value_size
                {
                    return Err(Error::InvalidInput(
                        "TStore checkpoint count or extent mismatch",
                    ));
                }
                return Ok(None);
            }
            self.read_chunk()?;
        }
        let mut body = &self.chunk[self.cursor..];
        let (key, data) = read_key(&mut body, serializer)?;
        self.cursor = self.chunk.len() - body.len();
        if previous.is_some_and(|last| last >= &key) {
            return Err(Error::InvalidInput("unordered TStore checkpoint keys"));
        }
        self.remaining_keys = self.remaining_keys.checked_sub(1).ok_or_else(invalid)?;
        if let Record::Inserted(value) | Record::Updated(value) = data.record {
            if value.offset != value_start(self.value_end, value.size as usize) {
                return Err(invalid());
            }
            self.value_end = value
                .offset
                .checked_add(value.size as u64)
                .ok_or_else(invalid)?;
            if self.value_end > self.value_size {
                return Err(invalid());
            }
            self.remaining_values = self.remaining_values.checked_sub(1).ok_or_else(invalid)?;
        }
        Ok(Some((key, data)))
    }
}
