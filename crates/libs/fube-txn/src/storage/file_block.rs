// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Native SF Utilities file blocks shared by State Manager, backup and TStore.

use crate::{
    kernel::native_bytes::{invalid, put_string, unsupported, Reader},
    Error, Result,
};
use std::collections::BTreeMap;

pub(super) fn put_properties(bytes: &mut Vec<u8>, fields: &[(&str, &[u8])]) -> Result<()> {
    for &(name, value) in fields {
        put_string(bytes, name)?;
        // All fixed-width properties fit a one-byte VarInt.
        if value.len() >= 128 {
            return Err(invalid());
        }
        bytes.push(value.len() as u8);
        bytes.extend(value);
    }
    Ok(())
}

pub(super) fn properties(bytes: &[u8]) -> Result<BTreeMap<String, &[u8]>> {
    let mut reader = Reader::new(bytes);
    let mut fields = BTreeMap::new();
    while reader.remaining() != 0 {
        let name = reader.string()?;
        let size = reader.varint()? as usize;
        if fields.insert(name, reader.take(size)?).is_some() {
            return Err(invalid());
        }
    }
    Ok(fields)
}

/// Consume one Utilities VarInt property length without reading past the block.
pub fn read_varint(bytes: &mut &[u8]) -> Result<u32> {
    let mut reader = Reader::new(bytes);
    let value = reader.varint()?;
    *bytes = &bytes[reader.position..];
    Ok(value)
}

/// Consume one length-prefixed native UTF-8 string.
pub fn read_string(bytes: &mut &[u8]) -> Result<String> {
    let mut reader = Reader::new(bytes);
    let value = reader.string()?;
    *bytes = &bytes[reader.position..];
    Ok(value)
}

/// Append one length-prefixed native UTF-8 string.
pub fn write_string(bytes: &mut Vec<u8>, value: &str) -> Result<()> {
    put_string(bytes, value)
}

/// Utilities::CRC64 uses complemented input/output and MSB-first shifts,
/// unlike the reflected KTL log checksum.
pub fn crc64(bytes: &[u8]) -> u64 {
    const TABLE: [u64; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < table.len() {
            let mut crc = (i as u64) << 56;
            let mut bit = 0;
            while bit < 8 {
                crc = (crc << 1)
                    ^ if crc >> 63 != 0 {
                        0x42f0_e1eb_a9ea_3693
                    } else {
                        0
                    };
                bit += 1;
            }
            table[i] = crc;
            i += 1;
        }
        table
    };
    !bytes.iter().fold(u64::MAX, |crc, b| {
        TABLE[usize::from((crc >> 56) as u8 ^ b)] ^ (crc << 8)
    })
}

/// Check the trailing little-endian CRC and return the payload.
pub fn verified(bytes: &[u8]) -> Result<&[u8]> {
    let end = bytes.len().checked_sub(8).ok_or_else(invalid)?;
    let (body, checksum) = bytes.split_at(end);
    if crc64(body).to_le_bytes() != checksum {
        return Err(Error::InvalidInput("checkpoint block checksum mismatch"));
    }
    Ok(body)
}

/// Serialized FileFooter, including its enclosing checksum.
pub const FOOTER_SIZE: usize = 16 + 4 + 8;

/// Native BlockHandle. Size does not include a trailing FileBlock checksum.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockHandle {
    /// Absolute file offset.
    pub offset: u64,
    /// Length in bytes.
    pub size: u64,
}

impl BlockHandle {
    /// Encode the two unsigned 64-bit fields.
    pub fn encode(self) -> [u8; 16] {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&self.offset.to_le_bytes());
        bytes[8..].copy_from_slice(&self.size.to_le_bytes());
        bytes
    }

    /// Decode one exact-length handle. The consumer checks the file bounds.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let bytes: &[u8; 16] = bytes.try_into().map_err(|_| invalid())?;
        Ok(Self {
            offset: u64::from_le_bytes(bytes[..8].try_into().unwrap()),
            size: u64::from_le_bytes(bytes[8..].try_into().unwrap()),
        })
    }

    /// Seal a version-1 footer pointing to this properties block.
    pub fn footer(self) -> [u8; FOOTER_SIZE] {
        let mut footer = [0; FOOTER_SIZE];
        footer[..16].copy_from_slice(&self.encode());
        footer[16..20].copy_from_slice(&1u32.to_le_bytes());
        let checksum = crc64(&footer[..20]);
        footer[20..].copy_from_slice(&checksum.to_le_bytes());
        footer
    }

    /// Verify a version-1 footer and return its properties handle.
    pub fn from_footer(bytes: &[u8; FOOTER_SIZE]) -> Result<Self> {
        let body = verified(bytes)?;
        if body[16..] != 1u32.to_le_bytes() {
            return Err(unsupported("checkpoint file version"));
        }
        Self::decode(&body[..16])
    }
}
