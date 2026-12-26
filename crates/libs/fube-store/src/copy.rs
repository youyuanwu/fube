// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! VolatileStoreCopyStream.h: protocol 2, separate ordered key and value
//! buffers, with the copy operation byte at the end of the first buffer.

mod persisted;
pub(crate) use persisted::{CopyManager, StoreCopyStream};

use crate::{
    codec::{Item, Kind, Value},
    transaction::check_cancel,
    StateSerializer,
};
use fube_txn::{ApiFuture, Cancellation, Error, IOperationDataStream, OperationData, Result};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

const VERSION: &[u8] = &[2, 0, 0, 0, 0];
const METADATA: &[u8] = &[18, 0, 0, 0, 1];
const DATA: u8 = 2;
const COMPLETE: &[u8] = &[3];
const CHUNK: usize = 512 * 1024;

enum Stage {
    Version,
    Metadata,
    Data,
    Complete,
}

pub(crate) struct Stream(Mutex<Option<Cursor>>);

struct Cursor {
    rows: Arc<[Item]>,
    next: usize,
    stage: Stage,
}

impl Stream {
    pub fn new(rows: Arc<[Item]>) -> Self {
        Self(Mutex::new(Some(Cursor {
            rows,
            next: 0,
            stage: Stage::Version,
        })))
    }
}

impl IOperationDataStream for Stream {
    fn get_next(&self, cancel: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            let mut cursor = self.0.lock().unwrap();
            let c = cursor.as_mut().ok_or(Error::Closed)?;
            let data = match c.stage {
                Stage::Version => {
                    c.stage = Stage::Metadata;
                    vec![VERSION.to_vec()]
                }
                Stage::Metadata => {
                    c.stage = Stage::Data;
                    vec![METADATA.to_vec()]
                }
                Stage::Data if c.next == c.rows.len() => {
                    c.stage = Stage::Complete;
                    vec![COMPLETE.to_vec()]
                }
                Stage::Data => {
                    let mut keys = Vec::new();
                    let mut values = Vec::new();
                    while let Some(item) = c.rows.get(c.next) {
                        let value = item
                            .memory_value()?
                            .ok_or(Error::InvalidInput("tombstone in TStore snapshot"))?;
                        if !keys.is_empty()
                            && keys.len() + values.len() + 18 + item.key.len() + value.len() > CHUNK
                        {
                            break;
                        }
                        keys.extend((item.key.len() as u32).to_le_bytes());
                        keys.push(item.kind as u8);
                        keys.extend(item.version.to_le_bytes());
                        keys.extend((value.len() as i32).to_le_bytes());
                        keys.push(0);
                        keys.extend_from_slice(&item.key);
                        values.extend_from_slice(value);
                        c.next += 1;
                    }
                    keys.push(DATA);
                    vec![keys, values]
                }
                Stage::Complete => return Ok(None),
            };
            OperationData::new(data).map(Some)
        })
    }

    fn dispose(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
}

pub(crate) struct Receiver<K> {
    stage: Stage,
    rows: BTreeMap<K, Item>,
}

impl<K: Ord + 'static> Receiver<K> {
    pub fn new() -> Self {
        Self {
            stage: Stage::Version,
            rows: BTreeMap::new(),
        }
    }

    pub fn push<V: 'static>(
        &mut self,
        data: OperationData,
        keys: &dyn StateSerializer<K>,
        values: &dyn StateSerializer<V>,
    ) -> Result<()> {
        match (&self.stage, data.segments()) {
            (Stage::Version, [b]) if b.as_ref() == VERSION => self.stage = Stage::Metadata,
            (Stage::Metadata, [b]) if b.as_ref() == METADATA => self.stage = Stage::Data,
            (Stage::Data, [b]) if b.as_ref() == COMPLETE => self.stage = Stage::Complete,
            (Stage::Data, [key_data, value_data]) if key_data.last() == Some(&DATA) => {
                let mut input = &key_data[..key_data.len() - 1];
                let mut payload = value_data.as_ref();
                while !input.is_empty() {
                    let (header, rest) = input
                        .split_first_chunk::<18>()
                        .ok_or(Error::InvalidInput("short TStore copy header"))?;
                    let size = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
                    let kind = Kind::try_from(header[4])?;
                    let version = i64::from_le_bytes(header[5..13].try_into().unwrap());
                    let length = u32::from_le_bytes(header[13..17].try_into().unwrap()) as usize;
                    if version <= 0
                        || kind == Kind::Remove
                        || header[17] != 0
                        || size > rest.len()
                        || length > payload.len()
                    {
                        return Err(Error::InvalidInput("invalid TStore copy record"));
                    }
                    let key = keys.read(&rest[..size])?;
                    if self
                        .rows
                        .last_key_value()
                        .is_some_and(|(last, _)| last >= &key)
                    {
                        return Err(Error::InvalidInput("unordered TStore copy"));
                    }
                    values.read(&payload[..length])?;
                    self.rows.insert(
                        key,
                        Item {
                            kind,
                            version,
                            key: Arc::from(&rest[..size]),
                            value: Some(Value::Memory(Arc::from(&payload[..length]))),
                        },
                    );
                    input = &rest[size..];
                    payload = &payload[length..];
                }
                if !payload.is_empty() {
                    return Err(Error::InvalidInput("trailing TStore copy values"));
                }
            }
            _ => return Err(Error::InvalidInput("unexpected TStore copy stage")),
        }
        Ok(())
    }

    pub fn finish(self) -> Result<BTreeMap<K, Item>> {
        match self.stage {
            Stage::Complete => Ok(self.rows),
            _ => Err(Error::InvalidInput("incomplete TStore copy")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BufferSerializer, Int32Serializer};

    #[tokio::test]
    async fn multi_chunk_snapshot_requires_complete_ordered_frames() {
        let rows: Vec<_> = [-1i32, 2]
            .into_iter()
            .map(|key| Item {
                kind: Kind::Update,
                version: 17,
                key: Arc::from(key.to_le_bytes()),
                value: Some(Value::Memory(
                    BufferSerializer.write(&vec![8; 300 * 1024]).unwrap().into(),
                )),
            })
            .collect();
        let stream = Stream::new(rows.into());
        let mut frames = Vec::new();
        while let Some(data) = stream.get_next(Cancellation::default()).await.unwrap() {
            frames.push(data);
        }
        stream.dispose().unwrap();
        let install = |frames: &[OperationData]| {
            let mut receiver = Receiver::new();
            for frame in frames {
                receiver.push(frame.clone(), &Int32Serializer, &BufferSerializer)?;
            }
            receiver.finish()
        };
        let rows = install(&frames).unwrap();
        assert_eq!(rows.keys().copied().collect::<Vec<_>>(), [-1, 2]);
        assert_eq!(rows[&2].version, 17);
        assert!(install(&frames[..frames.len() - 1]).is_err());
        frames.swap(2, 3);
        assert!(install(&frames).is_err());
        frames.swap(2, 3);
        let mut truncated = frames[2].to_segments();
        truncated[1].pop();
        frames[2] = OperationData::new(truncated).unwrap();
        assert!(install(&frames).is_err());
    }
}
