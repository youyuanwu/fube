// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! KtlLogStream.AsyncReadStream.cpp and RvdAsnIndex in InternalKtlLogger.cpp.

use super::{
    invalid,
    record::{HEADER, RESERVED, VERIFICATION_SIZE},
    ErrorKind, Result, RvdContainer, StreamDirectory, StreamIndex, Uuid, BLOCK,
    CHECKPOINT_STREAM_ID,
};
use std::ops::Bound::{Excluded, Unbounded};

/// Selection is in application sequence number order, not physical write order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadType {
    Exact,
    /// Strict successor of an existing ASN.
    Next,
    /// Strict predecessor of an existing ASN.
    Previous,
    /// Greatest ASN less than or equal to the request.
    Containing,
    /// Strict successor, even if the requested ASN is absent.
    NextFromSpecificAsn,
    /// Strict predecessor, even if the requested ASN is absent.
    PreviousFromSpecificAsn,
}

/// Verified physical user record. Metadata excludes RVD and KTL verification
/// headers and padding. The I/O buffer includes every stored block.
#[derive(Debug, PartialEq, Eq)]
pub struct UserRecord {
    pub asn: u64,
    pub version: u64,
    pub lsn: u64,
    pub metadata: Vec<u8>,
    pub io_buffer: Vec<u8>,
}

/// A read-only stream bound to one offline container and its recovered index.
pub struct RvdStream<'a> {
    log: &'a RvdContainer,
    pub(super) id: Uuid,
    pub(super) stream_type: Uuid,
    pub(super) index: StreamIndex,
}

impl RvdContainer {
    /// Recover the index once for repeated reads without exposing mutable lookup state.
    pub fn open_stream(&self, directory: &StreamDirectory, id: Uuid) -> Result<RvdStream<'_>> {
        if id == CHECKPOINT_STREAM_ID {
            return Err(ErrorKind::InvalidInput.into());
        }
        let index = self.recover_stream_index(directory, id)?;
        Ok(RvdStream {
            log: self,
            id,
            stream_type: directory.streams[&id].stream_type,
            index,
        })
    }
}

impl RvdStream<'_> {
    pub fn index(&self) -> &StreamIndex {
        &self.index
    }

    /// Return the actual selected ASN and its highest recovered version.
    /// Missing or truncated selections return `NotFound`, never a nearby fallback.
    pub fn read(&self, requested: u64, mode: ReadType) -> Result<UserRecord> {
        self.read_inner(requested, mode, false)
    }

    pub(super) fn read_inner(
        &self,
        requested: u64,
        mode: ReadType,
        fixed_metadata: bool,
    ) -> Result<UserRecord> {
        let asns = &self.index.asns;
        let (&asn, entry) = match mode {
            ReadType::Exact => asns.get_key_value(&requested),
            ReadType::Containing => asns.range(..=requested).next_back(),
            ReadType::Next | ReadType::Previous if !asns.contains_key(&requested) => None,
            ReadType::Next | ReadType::NextFromSpecificAsn => {
                asns.range((Excluded(requested), Unbounded)).next()
            }
            ReadType::Previous | ReadType::PreviousFromSpecificAsn => {
                asns.range(..requested).next_back()
            }
        }
        .ok_or(ErrorKind::NotFound)?;
        self.log.read_indexed(
            (self.id, self.stream_type),
            asn,
            entry.version,
            entry.lsn,
            &self.index.lsns[&entry.lsn],
            fixed_metadata,
        )
    }
}

impl RvdContainer {
    pub(super) fn read_indexed(
        &self,
        (id, stream_type): (Uuid, Uuid),
        asn: u64,
        version: u64,
        lsn: u64,
        extent: &super::LsnEntry,
        fixed_metadata: bool,
    ) -> Result<UserRecord> {
        let mut metadata = Vec::new();
        let mut remaining = 0;
        let mut expected = None;
        let header = self.read_record(lsn, |record, offset, chunk| {
            let data = if offset == 0 {
                let user = record
                    .user_metadata(chunk)?
                    .ok_or_else(|| invalid("RVD ASN points to a checkpoint"))?;
                if record.stream_id != id
                    || record.stream_type != stream_type
                    || chunk[4..8] != [0; 4]
                    || chunk[24..32] != asn.to_le_bytes()
                    || chunk[32..40] != version.to_le_bytes()
                {
                    return Err(invalid("RVD user record identity mismatch"));
                }
                let stored = HEADER + record.metadata_size as usize;
                if record.metadata_size > self.master.geometry.max_record_size / 4
                    || stored.next_multiple_of(BLOCK) != record.header_size as usize
                    || (extent.header_and_metadata_size as usize).next_multiple_of(BLOCK)
                        != record.header_size as usize
                    || extent.io_buffer_size != record.io_buffer_size
                {
                    return Err(invalid("RVD user record extent mismatch"));
                }
                let verification = record
                    .verification(user)?
                    .ok_or_else(|| invalid("invalid KTL verification header"))?;
                if !(RESERVED..=stored).contains(&verification.actual_size) {
                    return Err(invalid("invalid KTL actual metadata length"));
                }
                expected = Some(verification.checksum);
                remaining = if fixed_metadata {
                    if stored != BLOCK {
                        return Err(invalid("invalid KTL logical metadata block size"));
                    }
                    BLOCK - RESERVED
                } else {
                    verification.actual_size - RESERVED
                };
                &user[VERIFICATION_SIZE..]
            } else {
                chunk
            };
            let count = remaining.min(data.len());
            metadata
                .try_reserve(count)
                .map_err(|_| ErrorKind::OutOfMemory)?;
            metadata.extend_from_slice(&data[..count]);
            remaining -= count;
            Ok(())
        })?;
        let expected = expected.ok_or_else(|| invalid("missing KTL verification header"))?;
        let mut io_buffer = Vec::new();
        io_buffer
            .try_reserve_exact(header.io_buffer_size as usize)
            .map_err(|_| ErrorKind::OutOfMemory)?;
        if !self.verify_payload(&header, expected, |block| {
            io_buffer.extend_from_slice(block)
        })? {
            return Err(invalid("KTL user payload checksum mismatch"));
        }
        Ok(UserRecord {
            asn,
            version,
            lsn: header.lsn,
            metadata,
            io_buffer,
        })
    }
}
