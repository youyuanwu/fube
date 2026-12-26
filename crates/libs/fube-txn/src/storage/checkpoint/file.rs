// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! StateManager/CheckpointFile.cpp, CheckpointFileProperties.cpp and
//! Utilities/FileBlock.h. Block handles do not include their trailing CRC.

use super::super::{
    file_block::{crc64, verified, BlockHandle, FOOTER_SIZE},
    ProviderMode, RegistryMetadata,
};
use crate::{
    kernel::{
        native_bytes::{invalid, put_string, Reader},
        record::check_size,
        state_manager::StateManager,
    },
    Error, Result,
};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

const BLOCK_TARGET: usize = 32 * 1024;
const MAX_PROVIDERS: usize = 64;
const MAX_PROPERTIES: usize = 4096;

pub(super) fn max_size() -> usize {
    MAX_PROVIDERS * fube_data::Settings::default().operation_bytes + MAX_PROPERTIES + 512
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
        StateManager::validate_name(&row.name)?;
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

fn handle(start: usize, end: usize) -> BlockHandle {
    BlockHandle {
        offset: start as u64,
        size: (end - start) as u64,
    }
}

fn seal(bytes: &mut Vec<u8>, start: usize) -> BlockHandle {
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
    let metadata = handle(0, start).encode();
    bytes.extend((sizes.len() as u32).to_le_bytes());
    for size in sizes {
        bytes.extend(size.to_le_bytes());
    }
    let blocks = seal(&mut bytes, start).encode();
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
    bytes.extend(properties.footer());
    Ok(bytes)
}

// Consume exactly the block immediately preceding the caller's section.
fn preceding<'a>(before: &mut &'a [u8], handle: BlockHandle, limit: usize) -> Result<&'a [u8]> {
    let start = usize::try_from(handle.offset).map_err(|_| invalid())?;
    let size = usize::try_from(handle.size).map_err(|_| invalid())?;
    if size > limit || before.len().checked_sub(start) != Some(size + 8) {
        return Err(invalid());
    }
    let (prefix, block) = before.split_at(start);
    *before = prefix;
    verified(block)
}

pub(super) fn decode(
    bytes: &[u8],
    identity: Option<(Uuid, i64)>,
    expected: std::ops::RangeInclusive<i64>,
) -> Result<(i64, Vec<RegistryMetadata>)> {
    let (mut prefix, footer) = bytes
        .split_last_chunk::<FOOTER_SIZE>()
        .ok_or_else(invalid)?;
    let properties = BlockHandle::from_footer(footer)?;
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
    let partition = Uuid::from_bytes_le(field("partitionid")?.try_into().map_err(|_| invalid())?);
    let replica = i64::from_le_bytes(field("replicaid")?.try_into().map_err(|_| invalid())?);
    if identity.is_some_and(|expected| expected != (partition, replica)) || !expected.contains(&lsn)
    {
        return Err(Error::InvalidInput(
            "State Manager checkpoint identity or LSN mismatch",
        ));
    }
    let mut blocks = Reader::new(preceding(
        &mut prefix,
        BlockHandle::decode(field("blocks")?)?,
        4 + MAX_PROVIDERS * 4,
    )?);
    if BlockHandle::decode(field("metadata")?)? != handle(0, prefix.len()) {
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
    Ok((lsn, rows))
}
