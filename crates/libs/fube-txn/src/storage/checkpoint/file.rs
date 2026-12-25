// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! StateManager/CheckpointFile.cpp, CheckpointFileProperties.cpp and
//! Utilities/FileBlock.h. Block handles do not include their trailing CRC.

use super::super::{ProviderMode, RegistryMetadata};
use crate::{
    kernel::{
        native_bytes::{invalid, put_string, unsupported, Reader},
        record::check_size,
        registry::Registry,
    },
    Error, Result,
};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

const BLOCK_TARGET: usize = 32 * 1024;
const MAX_PROVIDERS: usize = 64;
const MAX_PROPERTIES: usize = 4096;
pub(super) const FOOTER_SIZE: usize = 16 + 4 + 8;

pub(super) fn max_size() -> usize {
    MAX_PROVIDERS * fube_data::Settings::default().operation_bytes + MAX_PROPERTIES + 512
}

// Utilities::CRC64 is MSB-first with complemented input/output, unlike KTL.
fn crc64(bytes: &[u8]) -> u64 {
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

fn validate(lsn: i64, rows: &[RegistryMetadata]) -> Result<u32> {
    if lsn < 0 || rows.len() > MAX_PROVIDERS {
        return Err(invalid());
    }
    let mut ids = BTreeMap::new();
    let mut active = BTreeSet::new();
    let mut roots = 0;
    for row in rows {
        row.validate()?;
        Registry::validate_name(&row.name)?;
        if let Some(data) = &row.initialization {
            check_size(data.segments().len(), data.bytes())?;
        }
        if ids.insert(row.id, row).is_some() || !(0..=lsn).contains(&row.create_lsn) {
            return Err(invalid());
        }
        match row.mode {
            ProviderMode::Active if row.delete_lsn == -1 && active.insert(&row.name) => {}
            ProviderMode::DelayDelete if (row.create_lsn..=lsn).contains(&row.delete_lsn) => {}
            _ => return Err(invalid()),
        }
        if row.parent == 0 {
            roots += 1;
        }
    }
    for row in rows {
        let mut parent = row.parent;
        let mut depth = 0;
        while parent != 0 {
            let ancestor = ids.get(&parent).ok_or_else(invalid)?;
            depth += 1;
            if depth >= rows.len()
                || (row.mode == ProviderMode::Active && ancestor.mode != ProviderMode::Active)
            {
                return Err(invalid());
            }
            parent = ancestor.parent;
        }
    }
    Ok(roots)
}

fn handle(start: usize, end: usize) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&(start as u64).to_le_bytes());
    bytes[8..].copy_from_slice(&((end - start) as u64).to_le_bytes());
    bytes
}

fn seal(bytes: &mut Vec<u8>, start: usize) -> [u8; 16] {
    let block = handle(start, bytes.len());
    bytes.extend(crc64(&bytes[start..]).to_le_bytes());
    block
}

pub(super) fn encode(
    partition: Uuid,
    replica: i64,
    lsn: i64,
    rows: &[RegistryMetadata],
) -> Result<Vec<u8>> {
    let roots = validate(lsn, rows)?;
    let mut bytes = Vec::new();
    let mut sizes = Vec::new();
    let mut start = 0;
    for mode in [ProviderMode::Active, ProviderMode::DelayDelete] {
        for row in rows.iter().filter(|r| r.mode == mode) {
            let record = row.encode()?;
            bytes.extend_from_slice(&record);
            bytes.extend(crc64(&record).to_le_bytes());
            if bytes.len() - start >= BLOCK_TARGET {
                sizes.push((bytes.len() - start) as u32);
                start = bytes.len();
            }
        }
    }
    if start < bytes.len() {
        sizes.push((bytes.len() - start) as u32);
    }
    let start = bytes.len();
    let metadata = handle(0, start);
    bytes.extend((sizes.len() as u32).to_le_bytes());
    for size in sizes {
        bytes.extend(size.to_le_bytes());
    }
    let blocks = seal(&mut bytes, start);
    let start = bytes.len();
    for (name, value) in [
        ("metadata", metadata.as_slice()),
        ("blocks", &blocks),
        ("count", &(rows.len() as u32).to_le_bytes()),
        ("roots", &roots.to_le_bytes()),
        ("partitionid", &partition.to_bytes_le()),
        ("replicaid", &replica.to_le_bytes()),
        ("checkpointlsn", &lsn.to_le_bytes()),
    ] {
        put_string(&mut bytes, name)?;
        bytes.push(value.len() as u8); // all fixed widths fit a one-byte VarInt
        bytes.extend(value);
    }
    let properties = seal(&mut bytes, start);
    let start = bytes.len();
    bytes.extend(properties);
    bytes.extend(1u32.to_le_bytes());
    seal(&mut bytes, start);
    Ok(bytes)
}

fn verified(bytes: &[u8]) -> Result<&[u8]> {
    let end = bytes.len().checked_sub(8).ok_or_else(invalid)?;
    let (body, checksum) = bytes.split_at(end);
    if crc64(body).to_le_bytes() != checksum {
        return Err(Error::InvalidInput(
            "State Manager checkpoint checksum mismatch",
        ));
    }
    Ok(body)
}

// Consume exactly the block immediately preceding the caller's section.
fn preceding<'a>(before: &mut &'a [u8], handle: &[u8], limit: usize) -> Result<&'a [u8]> {
    let mut reader = Reader::new(handle);
    let start = usize::try_from(reader.i64()?).map_err(|_| invalid())?;
    let size = usize::try_from(reader.i64()?).map_err(|_| invalid())?;
    reader.finish()?;
    if size > limit || before.len().checked_sub(start) != Some(size + 8) {
        return Err(invalid());
    }
    let (prefix, block) = before.split_at(start);
    *before = prefix;
    verified(block)
}

pub(super) fn decode(
    bytes: &[u8],
    partition: Uuid,
    replica: i64,
    expected: std::ops::RangeInclusive<i64>,
) -> Result<Vec<RegistryMetadata>> {
    let (mut prefix, footer) =
        bytes.split_at(bytes.len().checked_sub(FOOTER_SIZE).ok_or_else(invalid)?);
    let mut footer = Reader::new(verified(footer)?);
    let properties = footer.take(16)?;
    if footer.u32()? != 1 {
        return Err(unsupported("State Manager checkpoint version"));
    }
    let mut reader = Reader::new(preceding(&mut prefix, properties, MAX_PROPERTIES)?);
    let mut fields = BTreeMap::new();
    while reader.remaining() != 0 {
        let name = reader.string()?;
        let size = reader.varint()? as usize;
        if fields.insert(name, reader.take(size)?).is_some() {
            return Err(invalid());
        }
    }
    let field = |name: &str| fields.get(name).copied().ok_or_else(invalid);
    let lsn = i64::from_le_bytes(field("checkpointlsn")?.try_into().map_err(|_| invalid())?);
    if field("partitionid")? != partition.to_bytes_le()
        || field("replicaid")? != replica.to_le_bytes()
        || !expected.contains(&lsn)
    {
        return Err(Error::InvalidInput(
            "State Manager checkpoint identity or LSN mismatch",
        ));
    }
    let mut blocks = Reader::new(preceding(
        &mut prefix,
        field("blocks")?,
        4 + MAX_PROVIDERS * 4,
    )?);
    if field("metadata")? != handle(0, prefix.len()) {
        return Err(invalid());
    }
    let count = blocks.u32()? as usize;
    if count > MAX_PROVIDERS || blocks.remaining() != count * 4 {
        return Err(invalid());
    }
    let mut metadata = Reader::new(prefix);
    let mut rows = Vec::new();
    for _ in 0..count {
        let size = blocks.u32()? as usize;
        if size == 0 {
            return Err(invalid());
        }
        let mut block = metadata.take(size)?;
        while !block.is_empty() {
            if rows.len() == MAX_PROVIDERS {
                return Err(invalid());
            }
            let size = Reader::new(block).u32()? as usize;
            check_size(1, size + 17)?;
            let (record, rest) = block.split_at_checked(size + 8).ok_or_else(invalid)?;
            rows.push(RegistryMetadata::decode(&mut Reader::new(verified(
                record,
            )?))?);
            block = rest;
        }
    }
    metadata.finish()?;
    let roots = validate(lsn, &rows)?;
    if field("count")? != (rows.len() as u32).to_le_bytes()
        || field("roots")? != roots.to_le_bytes()
    {
        return Err(invalid());
    }
    Ok(rows)
}
