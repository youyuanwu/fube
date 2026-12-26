// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Checkpoint.cs, CheckpointFrame.cs and CopyStream.cs. One value per
//! frame gives a precise slice to arbitrary Rust StateSerializer codecs.

use super::{check, state::Snapshot, StateSerializer};
use fube_txn::{
    storage::file_block::{crc64, verified},
    ApiFuture, Cancellation, Error, IOperationDataStream, OperationData, Result,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

mod disk;
pub(super) use disk::{complete, recover, stage, transfer};

const HEADER: [u8; 8] = [0x1d, 2, 0, 0, 1, 0, 0, 0]; // marker 541, version 1
const FRAME: [u8; 4] = 17i32.to_le_bytes();
const END: [u8; 4] = 293i32.to_le_bytes();
// Leave space for the frame and State Manager copy envelope.
const MAX_VALUE: usize = (1 << 20) - 4096;

fn invalid() -> Error {
    Error::InvalidInput("invalid concurrent queue checkpoint")
}

pub(super) fn validate_size(len: usize) -> Result<()> {
    if len == 0 || len > MAX_VALUE {
        return Err(invalid());
    }
    Ok(())
}

fn frame(id: i64, value: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(28 + value.len());
    bytes.extend(FRAME);
    bytes.extend(1i32.to_le_bytes());
    bytes.extend(((8 + value.len()) as i32).to_le_bytes());
    bytes.extend(id.to_le_bytes());
    bytes.extend(value);
    bytes.extend(crc64(&bytes[4..]).to_le_bytes());
    bytes
}

#[derive(Default)]
pub(super) struct Receiver {
    started: bool,
    ended: bool,
    rows: BTreeMap<i64, Arc<[u8]>>,
}

impl Receiver {
    pub fn push<T: 'static>(
        &mut self,
        bytes: &[u8],
        values: &dyn StateSerializer<T>,
    ) -> Result<()> {
        if !self.started {
            if bytes != HEADER {
                return Err(invalid());
            }
            self.started = true;
        } else if self.ended {
            return Err(invalid());
        } else if bytes == END {
            self.ended = true;
        } else {
            let body = verified(bytes.strip_prefix(&FRAME).ok_or_else(invalid)?)?;
            let (header, value) = body.split_first_chunk::<16>().ok_or_else(invalid)?;
            validate_size(value.len())?;
            if header[..4] != 1i32.to_le_bytes()
                || header[4..8] != ((8 + value.len()) as i32).to_le_bytes()
            {
                return Err(invalid());
            }
            let id = i64::from_le_bytes(header[8..].try_into().unwrap());
            if id == i64::MIN || self.rows.contains_key(&id) {
                return Err(invalid());
            }
            values.read(value)?;
            self.rows.insert(id, value.into());
        }
        Ok(())
    }

    pub fn finish(self) -> Result<Snapshot> {
        if !self.ended {
            return Err(invalid());
        }
        Ok(Arc::new(self.rows))
    }
}

struct Stream(Mutex<Option<Cursor>>);

struct Cursor {
    rows: Snapshot,
    last: Option<i64>,
    ended: bool,
}

pub(super) fn stream(rows: Snapshot) -> Arc<dyn IOperationDataStream> {
    Arc::new(Stream(Mutex::new(Some(Cursor {
        rows,
        last: None,
        ended: false,
    }))))
}

impl IOperationDataStream for Stream {
    fn get_next(&self, cancel: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            check(&cancel)?;
            let mut cursor = self.0.lock().unwrap();
            let cursor = cursor.as_mut().ok_or(Error::Closed)?;
            let bytes = if cursor.ended {
                return Ok(None);
            } else if let Some(last) = cursor.last {
                use std::ops::Bound::{Excluded, Unbounded};
                if let Some((&id, value)) = cursor.rows.range((Excluded(last), Unbounded)).next() {
                    cursor.last = Some(id);
                    frame(id, value)
                } else {
                    cursor.ended = true;
                    END.to_vec()
                }
            } else {
                cursor.last = Some(i64::MIN);
                HEADER.to_vec()
            };
            Ok(Some(OperationData::new(vec![bytes])?))
        })
    }

    fn dispose(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Int32Serializer;

    #[test]
    fn reject_bad_checksum_repeated_ids_and_missing_end() -> Result<()> {
        let mut receiver = Receiver::default();
        receiver.push(&HEADER, &Int32Serializer)?;
        let mut bytes = frame(-23, &4i32.to_le_bytes());
        bytes[20] ^= 1;
        assert!(receiver.push(&bytes, &Int32Serializer).is_err());
        bytes[20] ^= 1;
        receiver.push(&bytes, &Int32Serializer)?;
        assert!(receiver.push(&bytes, &Int32Serializer).is_err());
        assert!(receiver.finish().is_err());
        Ok(())
    }
}
