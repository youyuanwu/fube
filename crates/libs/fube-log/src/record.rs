// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Common RvdLogRecordHeader validation, independent of the stream record type.

use super::{crc64, invalid, io, ErrorKind, FileExt, Result, RvdContainer, Uuid, BLOCK, VERSION};

pub(super) const HEADER: usize = 128;
pub(super) const PREFIX: usize = 40;
pub(super) const VERIFICATION_SIZE: usize = 24;
pub(super) const DEFAULT_STREAM: Uuid = Uuid::from_u128(0xb81bf9ba_cda3_45ae_adbb_09cac3b11c01);
pub(super) const LOGICAL_STREAM: Uuid = Uuid::from_u128(0x99847eb8_b2ca_47c5_8919_62d16f3694a8);
pub(super) const VERIFICATION_SIGNATURE: u64 = 0xabbadaba;
pub(super) const RESERVED: usize = HEADER + PREFIX + VERIFICATION_SIZE;

pub(super) struct Verification {
    pub checksum: u64,
    pub actual_size: usize,
}

/// RVD LSNs are absolute byte addresses in the physical ring, not V2 sequence numbers.
#[derive(Debug, PartialEq, Eq)]
pub struct RecordHeader {
    pub lsn: u64,
    pub highest_completed_lsn: Option<u64>,
    pub last_checkpoint_lsn: Option<u64>,
    pub previous_stream_lsn: Option<u64>,
    pub stream_id: Uuid,
    pub stream_type: Uuid,
    pub header_size: u32,
    pub io_buffer_size: u32,
    pub metadata_size: u32,
}

impl RecordHeader {
    pub(super) fn end(&self) -> u64 {
        self.lsn + u64::from(self.header_size) + u64::from(self.io_buffer_size)
    }

    // Both user record kinds have a 40-byte extension. Stream checkpoints
    // carry no user data and do not invoke the registered verification callback.
    pub(super) fn user_metadata<'a>(&self, first: &'a [u8]) -> Result<Option<&'a [u8]>> {
        let user = first
            .get(PREFIX..)
            .ok_or_else(|| invalid("short RVD user stream record"))?;
        match u32::from_le_bytes(first[..4].try_into().unwrap()) {
            0 => Ok(Some(user)),
            1 if self.io_buffer_size == 0 => Ok(None),
            _ => Err(invalid("invalid RVD user stream record kind or payload")),
        }
    }

    // KtlLogVerify::VerifyRecordCallback checks the signature and payload
    // independently of the metadata length returned by the stream shim.
    pub(super) fn verification(&self, user: &[u8]) -> Result<Option<Verification>> {
        if !matches!(self.stream_type, DEFAULT_STREAM | LOGICAL_STREAM) {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                "unknown KTL record verifier",
            ));
        }
        if user.len() < VERIFICATION_SIZE || user[..8] != VERIFICATION_SIGNATURE.to_le_bytes() {
            return Ok(None);
        }
        Ok(Some(Verification {
            checksum: u64::from_le_bytes(user[8..16].try_into().unwrap()),
            actual_size: u32::from_le_bytes(user[16..20].try_into().unwrap()) as usize,
        }))
    }
}

impl RvdContainer {
    pub(super) fn verify_payload(
        &self,
        record: &RecordHeader,
        expected: u64,
        mut consume: impl FnMut(&[u8]),
    ) -> Result<bool> {
        let mut block = [0; BLOCK];
        let mut sum = 0;
        for position in (record.lsn + u64::from(record.header_size)..record.end()).step_by(BLOCK) {
            self.file
                .read_exact_at(&mut block, BLOCK as u64 + position % self.ring_size())?;
            sum = crc64(sum, &block);
            consume(&block);
        }
        Ok(sum == expected)
    }

    pub(super) fn ring_size(&self) -> u64 {
        self.master.file_size - 2 * BLOCK as u64
    }

    /// Validate the common header and metadata at an exact physical LSN.
    /// Does not verify stream-specific payloads or establish that a record is live.
    pub fn read_record_header(&self, lsn: u64) -> Result<RecordHeader> {
        self.read_record(lsn, |_, _, _| Ok(()))
    }

    // Feed consumers the same bytes we checksum, including across a ring wrap.
    // Metadata is provisional until the final checksum succeeds.
    pub(super) fn read_record(
        &self,
        lsn: u64,
        mut metadata: impl FnMut(&RecordHeader, usize, &[u8]) -> Result<()>,
    ) -> Result<RecordHeader> {
        if !lsn.is_multiple_of(BLOCK as u64) || lsn >= i64::MAX as u64 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let space = self.ring_size();
        let mut block = [0; BLOCK];
        self.file
            .read_exact_at(&mut block, BLOCK as u64 + lsn % space)?;
        let link = |offset| {
            let value = i64::from_le_bytes(block[offset..offset + 8].try_into().unwrap());
            match value {
                -1 => Ok(None),
                n if n >= 0 && (n as u64) < lsn => Ok(Some(n as u64)),
                _ => Err(invalid("invalid RVD record backlink")),
            }
        };
        if block[..8] != lsn.to_le_bytes()
            || block[32..48] != self.master.id.to_bytes_le()
            || block[48..52] != VERSION
            || block[56..72] != self.master.signature
        {
            return Err(invalid("RVD record identity mismatch"));
        }
        let header = RecordHeader {
            lsn,
            highest_completed_lsn: link(8)?,
            last_checkpoint_lsn: link(16)?,
            previous_stream_lsn: link(24)?,
            stream_id: Uuid::from_bytes_le(block[72..88].try_into().unwrap()),
            stream_type: Uuid::from_bytes_le(block[88..104].try_into().unwrap()),
            header_size: u32::from_le_bytes(block[104..108].try_into().unwrap()),
            io_buffer_size: u32::from_le_bytes(block[108..112].try_into().unwrap()),
            metadata_size: u32::from_le_bytes(block[112..116].try_into().unwrap()),
        };
        let size = u64::from(header.header_size) + u64::from(header.io_buffer_size);
        let checked = HEADER + header.metadata_size as usize;
        if !header.header_size.is_multiple_of(BLOCK as u32)
            || !header.io_buffer_size.is_multiple_of(BLOCK as u32)
            || size > u64::from(self.master.geometry.max_record_size)
            || lsn + size > i64::MAX as u64
            || checked > header.header_size as usize
        {
            return Err(invalid("invalid RVD record lengths"));
        }

        // Native writers assign the four LSNs after checksumming the metadata.
        // Continue across the ring boundary without reading either master block.
        let expected = u64::from_le_bytes(block[120..128].try_into().unwrap());
        block[120..128].fill(0);
        let lsns: [u8; 32] = block[..32].try_into().unwrap();
        let mut sum = crc64(0, &block[32..checked.min(BLOCK)]);
        metadata(&header, 0, &block[HEADER..checked.min(BLOCK)])?;
        for offset in (BLOCK..checked).step_by(BLOCK) {
            let position = (lsn + offset as u64) % space;
            self.file
                .read_exact_at(&mut block, BLOCK as u64 + position)?;
            let chunk = &block[..(checked - offset).min(BLOCK)];
            sum = crc64(sum, chunk);
            metadata(&header, offset - HEADER, chunk)?;
        }
        if crc64(sum, &lsns) != expected {
            return Err(invalid("RVD record checksum mismatch"));
        }
        Ok(header)
    }
}
