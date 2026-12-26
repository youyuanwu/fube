// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! data/tstore/{MetadataOperationData,RedoUndoOperationData}.cpp.

use crate::checkpoint::ValueReference;
use fube_txn::{Error, OperationData, Result};
use std::{
    fs::File,
    sync::{Arc, Mutex},
};

/// SF IStateSerializer for one key or value. All replicas must agree on the
/// encoding. Reject malformed inputs, including trailing bytes.
pub trait StateSerializer<T>: Send + Sync + 'static {
    fn write(&self, value: &T) -> Result<Vec<u8>>;
    fn read(&self, bytes: &[u8]) -> Result<T>;
}

pub struct Int32Serializer;
impl StateSerializer<i32> for Int32Serializer {
    fn write(&self, value: &i32) -> Result<Vec<u8>> {
        Ok(value.to_le_bytes().to_vec())
    }
    fn read(&self, bytes: &[u8]) -> Result<i32> {
        Ok(i32::from_le_bytes(
            bytes
                .try_into()
                .map_err(|_| Error::InvalidInput("invalid Int32"))?,
        ))
    }
}

/// Non-null KBuffer: ULONG32 length followed by the exact payload.
pub struct BufferSerializer;
impl StateSerializer<Vec<u8>> for BufferSerializer {
    fn write(&self, value: &Vec<u8>) -> Result<Vec<u8>> {
        let length =
            u32::try_from(value.len()).map_err(|_| Error::ResourceLimit("KBuffer length"))?;
        let mut bytes = length.to_le_bytes().to_vec();
        bytes.extend_from_slice(value);
        Ok(bytes)
    }
    fn read(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        let (length, value) = bytes
            .split_first_chunk::<4>()
            .ok_or(Error::InvalidInput("missing KBuffer length"))?;
        if u32::from_le_bytes(*length) as usize != value.len() {
            return Err(Error::InvalidInput("invalid KBuffer length"));
        }
        Ok(value.to_vec())
    }
}

// The three point operations share their codes with the corresponding RecordKind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Kind {
    Add = 0,
    Remove = 1,
    Update = 2,
}

impl TryFrom<u8> for Kind {
    type Error = Error;
    fn try_from(code: u8) -> Result<Self> {
        match code {
            0 => Ok(Self::Add),
            1 => Ok(Self::Remove),
            2 => Ok(Self::Update),
            _ => Err(Error::InvalidInput("unsupported TStore modification")),
        }
    }
}

const CLEAR: u8 = 5;

fn metadata_header(transaction: i64, kind: u8, has_key: bool) -> Vec<u8> {
    let mut header = 1u32.to_le_bytes().to_vec();
    header.extend(transaction.to_le_bytes());
    header.extend([kind, u8::from(has_key)]);
    header
}

pub(crate) fn encode_clear(transaction: i64) -> Result<(OperationData, OperationData)> {
    Ok((
        OperationData::new(vec![metadata_header(transaction, CLEAR, false)])?,
        OperationData::new(vec![vec![0; 8]])?,
    ))
}

pub(crate) fn validate_clear(
    transaction: i64,
    metadata: &OperationData,
    redo: &OperationData,
) -> Result<()> {
    if !matches!(metadata.segments(), [header] if **header == metadata_header(transaction, CLEAR, false))
        || !matches!(redo.segments(), [counts] if **counts == [0; 8])
    {
        return Err(Error::InvalidInput("invalid TStore Clear operation"));
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) enum Value {
    Memory(Arc<[u8]>),
    Checkpoint(Arc<CheckpointValue>),
}

pub(crate) struct CheckpointValue {
    file: Arc<File>,
    reference: ValueReference,
    cached: Mutex<Option<CachedValue>>,
}

#[derive(Clone)]
struct CachedValue {
    bytes: Arc<[u8]>,
    in_use: bool,
}

impl Value {
    pub fn checkpoint(file: Arc<File>, reference: ValueReference) -> Self {
        Self::Checkpoint(Arc::new(CheckpointValue {
            file,
            reference,
            cached: Mutex::new(None),
        }))
    }

    pub fn relocate(&mut self, file: Arc<File>, reference: ValueReference) {
        let cached = match self {
            Self::Memory(bytes) => Some(CachedValue {
                bytes: bytes.clone(),
                in_use: true,
            }),
            Self::Checkpoint(old) => old.cached.lock().unwrap().clone(),
        };
        *self = Self::Checkpoint(Arc::new(CheckpointValue {
            file,
            reference,
            cached: Mutex::new(cached),
        }));
    }

    pub fn resident(&self) -> Option<Arc<[u8]>> {
        match self {
            Self::Memory(bytes) => Some(bytes.clone()),
            Self::Checkpoint(value) => {
                let mut cached = value.cached.lock().unwrap();
                let entry = cached.as_mut()?;
                entry.in_use = true;
                Some(entry.bytes.clone())
            }
        }
    }

    pub fn bytes(&self, cache: bool) -> Result<Arc<[u8]>> {
        if let Some(bytes) = self.resident() {
            return Ok(bytes);
        }
        let Self::Checkpoint(value) = self else {
            unreachable!()
        };
        let bytes = value.reference.read_bytes(&value.file)?.into();
        if cache {
            let mut cached = value.cached.lock().unwrap();
            let entry = cached.get_or_insert(CachedValue {
                bytes,
                in_use: true,
            });
            entry.in_use = true;
            Ok(entry.bytes.clone())
        } else {
            Ok(bytes)
        }
    }

    /// Return the remaining resident bytes and whether this pass evicted a value.
    pub fn sweep(&self, evict: bool) -> (usize, bool) {
        match self {
            Self::Memory(bytes) => (bytes.len(), false),
            Self::Checkpoint(value) => {
                let mut cached = value.cached.lock().unwrap();
                let Some(entry) = cached.as_mut() else {
                    return (0, false);
                };
                if evict && !std::mem::take(&mut entry.in_use) {
                    *cached = None;
                    return (0, true);
                }
                (entry.bytes.len(), false)
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct Item {
    pub kind: Kind,
    pub version: i64,
    pub key: Arc<[u8]>,
    pub value: Option<Value>,
}

impl Item {
    pub fn memory_value(&self) -> Result<Option<&Arc<[u8]>>> {
        match &self.value {
            None => Ok(None),
            Some(Value::Memory(bytes)) => Ok(Some(bytes)),
            Some(Value::Checkpoint(_)) => Err(Error::InvalidInput(
                "checkpoint reference in TStore operation",
            )),
        }
    }

    pub fn encode(&self, transaction: i64) -> Result<(OperationData, OperationData)> {
        let header = metadata_header(transaction, self.kind as u8, true);
        let metadata = OperationData::new(vec![header, self.key.to_vec()])?;
        let mut counts = [0u8; 8];
        counts[0] = u8::from(self.value.is_some());
        let mut redo = vec![counts.to_vec()];
        if let Some(value) = self.memory_value()? {
            redo.push(value.to_vec());
        }

        Ok((metadata, OperationData::new(redo)?))
    }

    pub fn decode_metadata(
        transaction: i64,
        metadata: &OperationData,
    ) -> Result<(Kind, &Arc<[u8]>)> {
        let [header, key] = metadata.segments() else {
            return Err(Error::InvalidInput("TStore metadata segments"));
        };
        if header.len() != 14
            || header[..4] != 1u32.to_le_bytes()
            || header[4..12] != transaction.to_le_bytes()
            || header[13] != 1
        {
            return Err(Error::InvalidInput("TStore metadata header"));
        }
        Ok((Kind::try_from(header[12])?, key))
    }

    pub fn decode(
        transaction: i64,
        version: i64,
        metadata: OperationData,
        redo: OperationData,
    ) -> Result<Self> {
        let (kind, key) = Self::decode_metadata(transaction, &metadata)?;
        let value = match redo.segments() {
            [counts] if kind == Kind::Remove && **counts == [0; 8] => None,
            [counts, value] if kind != Kind::Remove && **counts == [1, 0, 0, 0, 0, 0, 0, 0] => {
                Some(Value::Memory(value.clone()))
            }
            _ => return Err(Error::InvalidInput("TStore redo segments")),
        };
        Ok(Self {
            kind,
            version,
            key: key.clone(),
            value,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clear_requires_a_keyless_header_and_absent_values() {
        let (metadata, redo) = encode_clear(-7).unwrap();
        assert!(validate_clear(-8, &metadata, &redo).is_err());
        let mut keyed = metadata.to_segments();
        keyed[0][13] = 1;
        keyed.push(vec![]);
        assert!(validate_clear(-7, &OperationData::new(keyed).unwrap(), &redo).is_err());
        let empty = OperationData::new(vec![1u64.to_le_bytes().to_vec(), vec![]]).unwrap();
        assert!(validate_clear(-7, &metadata, &empty).is_err());
    }

    #[test]
    fn absent_remove_payload_is_distinct_from_an_empty_value() {
        let mut item = Item {
            kind: Kind::Add,
            version: 0,
            key: Arc::from([7]),
            value: Some(Value::Memory(Arc::from([]))),
        };
        let (add, empty) = item.encode(19).unwrap();
        item.kind = Kind::Remove;
        item.value = None;
        let (remove, absent) = item.encode(19).unwrap();
        assert!(Item::decode(19, 42, add.clone(), absent.clone()).is_err());
        assert!(Item::decode(19, 42, remove.clone(), empty.clone()).is_err());
        assert!(Item::decode(20, 42, add.clone(), empty.clone()).is_err());
        assert_eq!(
            Item::decode(19, 42, add, empty)
                .unwrap()
                .memory_value()
                .unwrap()
                .map(AsRef::as_ref),
            Some([].as_slice())
        );
        assert!(Item::decode(19, 42, remove, absent)
            .unwrap()
            .value
            .is_none());
    }
}
