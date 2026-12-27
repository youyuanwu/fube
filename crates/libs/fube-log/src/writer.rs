// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Serialized RVD writes (KtlLog.AsyncCreateLogStream.cpp and
//! KtlLogStream.AsyncWriteStream.cpp).

mod overlay;
mod resume;

pub(super) use overlay::OverlayWriter;
pub use overlay::{
    MemoryThrottleLimits, MemoryThrottleUsage, OverlayLog, SharedLog, WriteBufferPool,
};

use super::{
    crc64,
    directory::{checkpoint_size, CHECKPOINT_TYPE, INVALID_ID},
    record::{DEFAULT_STREAM, HEADER, LOGICAL_STREAM, PREFIX, RESERVED, VERIFICATION_SIGNATURE},
    stream::{ASN_SIZE, LSN_SIZE},
    ErrorKind, FileExt, Geometry, LogCreationFlags, Path, Result, RvdContainer, Uuid, BLOCK,
    CHECKPOINT_STREAM_ID, VERSION,
};
use std::{collections::BTreeMap, io, ops::Bound, os::fd::AsRawFd};

const NULL: u64 = u64::MAX;

#[derive(Clone, Copy)]
struct Location {
    lsn: u64,
    header: u32,
    io: u32,
}

impl Location {
    fn end(self) -> u64 {
        self.lsn + u64::from(self.header) + u64::from(self.io)
    }
}

struct Stream {
    id: Uuid,
    kind: Uuid,
    asns: BTreeMap<u64, (u64, Location)>,
    records: Vec<Location>,
    checkpoint: Option<u64>,
    trim: Option<Trim>,
}

#[derive(Clone, Copy)]
struct Trim {
    through_asn: u64,
    low_lsn: u64,
}

impl Stream {
    // OverlayStream::Truncate retains the record containing head + 1.
    // Include the pending write when the head falls in that very record.
    fn plan_trim(&self, head: u64, pending: u64) -> Option<Trim> {
        let keep = if pending <= head + 1 {
            pending
        } else {
            *self.asns.range(..=head + 1).next_back()?.0
        };
        let (&through_asn, _) = self.asns.range(..keep).next_back()?;
        let minimum = self
            .asns
            .range(through_asn..)
            .map(|(_, (_, location))| location.lsn)
            .min()?;
        Some(Trim {
            through_asn,
            low_lsn: minimum - 1,
        })
    }

    fn low_lsn(&self) -> Option<u64> {
        if self.records.is_empty() {
            return None;
        }
        self.trim
            .map(|trim| trim.low_lsn)
            .or_else(|| self.records.first().map(|r| r.lsn))
    }

    // Fully destaged streams have no application records. Under pressure
    // their last empty checkpoint can also leave the physical ring.
    fn drained_end(&self) -> Option<u64> {
        let trim = self.trim?;
        (self.kind == LOGICAL_STREAM && self.asns.is_empty())
            .then(|| self.records.last().map_or(trim.low_lsn, |r| r.end()))
    }
}

struct Frame<'a> {
    location: Location,
    header: Vec<u8>,
    io: &'a [u8],
}

pub(super) enum WriteMode {
    Physical,
    Shared,
    Logical { new_head: Option<u64> },
}

/// A single mutable owner for an exclusively locked physical container.
/// Each successful operation has completed `sync_all`. A write or sync
/// failure has an uncertain outcome and permanently fences this writer.
pub struct RvdWriter {
    log: RvdContainer,
    streams: Vec<Stream>,
    physical: Option<Location>,
    physical_low: u64,
    reclaimed: u64,
    last: Option<Location>,
    faulted: bool,
    pub(super) staging: Option<(std::sync::Arc<SharedLog>, bool)>,
    catalog: Option<std::sync::Arc<std::sync::Mutex<OverlayLog>>>,
}

impl RvdWriter {
    pub(super) fn logical_block(
        &self,
        id: Uuid,
        requested: u64,
    ) -> Result<(super::UserRecord, Option<u64>)> {
        self.check_writer()?;
        let stream = self
            .streams
            .iter()
            .find(|s| s.id == id && s.kind == LOGICAL_STREAM)
            .ok_or(ErrorKind::NotFound)?;
        let (&asn, &(version, location)) = stream
            .asns
            .range(..=requested)
            .next_back()
            .ok_or_else(|| super::invalid("missing KTL logical record"))?;
        let next = stream
            .asns
            .range((Bound::Excluded(asn), Bound::Unbounded))
            .next()
            .map(|(&n, _)| n);
        let record = self.log.read_indexed(
            (id, stream.kind),
            asn,
            version,
            location.lsn,
            &super::LsnEntry {
                header_and_metadata_size: location.header,
                io_buffer_size: location.io,
            },
            true,
        )?;
        Ok((record, next))
    }

    /// Inspect the locked container's master without opening a second handle.
    pub fn master(&self) -> &super::MasterBlock {
        self.log.master()
    }

    /// Create a sparse file without replacing or resuming an existing container.
    pub fn create_sparse(
        path: &Path,
        id: Uuid,
        log_type: &str,
        size: u64,
        geometry: Geometry,
    ) -> Result<Self> {
        Self::create(
            path,
            id,
            log_type,
            size,
            geometry,
            LogCreationFlags::UseSparseFile,
        )
    }

    /// Create a new container with the requested file allocation policy.
    pub fn create(
        path: &Path,
        id: Uuid,
        log_type: &str,
        size: u64,
        geometry: Geometry,
        flags: LogCreationFlags,
    ) -> Result<Self> {
        Self::check_geometry(geometry)?;
        Ok(Self::empty(RvdContainer::create(
            path, id, log_type, size, geometry, flags, true,
        )?))
    }

    fn check_geometry(geometry: Geometry) -> Result<()> {
        if checkpoint_size(geometry.max_streams).next_multiple_of(BLOCK as u64)
            > u64::from(geometry.max_record_size / 4)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "RVD stream table exceeds metadata quota",
            ));
        }
        Ok(())
    }

    fn empty(log: RvdContainer) -> Self {
        Self {
            log,
            streams: Vec::new(),
            physical: None,
            physical_low: 0,
            reclaimed: 0,
            last: None,
            faulted: false,
            staging: None,
            catalog: None,
        }
    }

    /// Create a KTL default-type stream, forcing a physical directory checkpoint.
    pub fn create_stream(&mut self, id: Uuid) -> Result<()> {
        if self.staging.is_some() {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.create_typed_stream(id, DEFAULT_STREAM)
    }

    pub(super) fn geometry(&self) -> Geometry {
        self.log.master.geometry
    }

    pub(super) fn has_streams(&self) -> bool {
        !self.streams.is_empty()
    }

    pub(super) fn create_typed_stream(&mut self, id: Uuid, kind: Uuid) -> Result<()> {
        self.check_writer()?;
        if id.is_nil() || id == INVALID_ID || id == CHECKPOINT_STREAM_ID {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "reserved RVD stream ID",
            ));
        }
        if self.streams.iter().any(|stream| stream.id == id) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        if self.streams.len() + 1 >= self.log.master.geometry.max_streams as usize {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "no free RVD stream slots",
            ));
        }
        let checkpoint = self.physical_checkpoint(id, kind, None, None, false)?;
        let location = checkpoint.location;
        self.persist(vec![checkpoint])?;
        self.physical = Some(location);
        self.streams.push(Stream {
            id,
            kind,
            asns: BTreeMap::new(),
            records: Vec::new(),
            checkpoint: None,
            trim: None,
        });
        Ok(())
    }

    /// Append a user record and return its physical byte LSN. Supply only
    /// application metadata and a whole number of 4 KiB I/O blocks. An existing
    /// ASN can be replaced only by a strictly higher version.
    pub fn append(
        &mut self,
        id: Uuid,
        asn: u64,
        version: u64,
        metadata: &[u8],
        io: &[u8],
    ) -> Result<u64> {
        self.append_record(
            (id, DEFAULT_STREAM),
            asn,
            version,
            metadata,
            io,
            WriteMode::Physical,
        )
    }

    pub(super) fn append_record(
        &mut self,
        (id, kind): (Uuid, Uuid),
        asn: u64,
        version: u64,
        metadata: &[u8],
        io: &[u8],
        mode: WriteMode,
    ) -> Result<u64> {
        self.check_writer()?;
        let slot = self
            .streams
            .iter()
            .position(|s| s.id == id)
            .ok_or(ErrorKind::NotFound)?;
        let stream = &self.streams[slot];
        if stream.kind != kind {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "wrong RVD stream type",
            ));
        }
        if matches!(asn, 0 | NULL)
            || stream.trim.is_some_and(|trim| asn <= trim.through_asn)
            || !io.len().is_multiple_of(BLOCK)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "reserved or truncated ASN or unaligned RVD I/O",
            ));
        }
        if stream
            .asns
            .get(&asn)
            .is_some_and(|&(current, _)| version <= current)
        {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                "RVD ASN version is not newer",
            ));
        }
        let geometry = self.log.master.geometry;
        let max = u64::from(geometry.max_record_size);
        let actual = RESERVED + metadata.len();
        let padded = actual.next_multiple_of(BLOCK);
        let worst = padded as u64
            + io.len() as u64
            + max / 4
            + checkpoint_size(geometry.max_streams).next_multiple_of(BLOCK as u64);
        if padded as u64 > max / 4 || worst > max {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "RVD record exceeds write quota",
            ));
        }
        let last_cp = self.physical.expect("stream creation forced a checkpoint");
        let trim = match mode {
            WriteMode::Logical { new_head } => {
                new_head.and_then(|position| stream.plan_trim(position, asn))
            }
            WriteMode::Shared | WriteMode::Physical => None,
        };
        let truncation = trim.or(stream.trim).map_or(0, |t| t.through_asn);
        let mut user = self.frame(
            self.last.unwrap().end(),
            (id, kind),
            Some(last_cp.lsn),
            stream.records.last().map(|r| r.lsn),
            padded - HEADER,
            io,
        )?;
        let data = &mut user.header[HEADER..];
        data[8..16].copy_from_slice(&truncation.to_le_bytes());
        data[16..24].copy_from_slice(&NULL.to_le_bytes());
        data[24..32].copy_from_slice(&asn.to_le_bytes());
        data[32..40].copy_from_slice(&version.to_le_bytes());
        data[40..48].copy_from_slice(&VERIFICATION_SIGNATURE.to_le_bytes());
        data[48..56].copy_from_slice(&crc64(0, io).to_le_bytes());
        // LogicalLogBuffer::SealForWrite excludes the reserved bytes from
        // ActualMetadataSize when data spills out of the fixed metadata block.
        let reported = if kind == LOGICAL_STREAM && !io.is_empty() {
            BLOCK - RESERVED
        } else {
            actual
        };
        data[56..60].copy_from_slice(&(reported as u32).to_le_bytes());
        user.header[RESERVED..actual].copy_from_slice(metadata);

        // The physical checkpoint sees the new user record, but not the
        // stream checkpoint that may follow it in the same write.
        let location = user.location;
        let mut frames = vec![user];
        let mut physical = last_cp;
        if trim.is_some() || location.end() - last_cp.end() >= 4 * max {
            let checkpoint = self.physical_checkpoint(id, kind, Some(location), trim, false)?;
            physical = checkpoint.location;
            frames.push(checkpoint);
        }
        let checkpoint = if stream
            .checkpoint
            .is_none_or(|lsn| location.lsn - lsn >= 8 * max)
        {
            self.stream_checkpoint(stream, asn, version, physical.lsn, truncation, &mut frames)?;
            Some(frames.last().unwrap().location)
        } else {
            None
        };
        if matches!(mode, WriteMode::Shared) {
            self.check_retirement_space(frames.last().unwrap().location.end(), Some(id))?;
        }
        self.persist(frames)?;
        self.physical = Some(physical);
        let stream = &mut self.streams[slot];
        // Physical overlay replay can fill a hole before a newer record.
        // Only a live logical write replaces the entire suffix.
        if !matches!(mode, WriteMode::Physical)
            && stream
                .asns
                .last_key_value()
                .is_some_and(|(&last, _)| last > asn)
        {
            stream.asns.split_off(&(asn + 1));
        }
        stream.asns.insert(asn, (version, location));
        if stream.records.is_empty() {
            if let Some(trim) = &mut stream.trim {
                trim.low_lsn = location.lsn;
            }
        }
        stream.records.push(location);
        if let Some(last_segment) = checkpoint {
            stream.checkpoint = Some(last_segment.lsn);
            stream.records.push(last_segment);
        }
        if let Some(trim) = trim {
            stream.asns.retain(|&key, _| key > trim.through_asn);
            stream.records.retain(|entry| entry.lsn >= trim.low_lsn);
            stream.trim = Some(trim);
            self.physical_low = last_cp.lsn;
            self.reclaim()?;
        }
        Ok(location.lsn)
    }

    fn check_writer(&self) -> Result<()> {
        if self.faulted {
            return Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "RVD writer faulted; inspect the file offline",
            ));
        }
        Ok(())
    }

    // Reserve retirement of each pending batch and a deletion checkpoint
    // for each stream, even while a sibling pins the start of the ring.
    fn check_retirement_space(&self, end: u64, pending: Option<Uuid>) -> Result<()> {
        self.check_space(end + self.retirement_reserve(pending, pending.is_none()))
    }

    fn retirement_reserve(&self, pending: Option<Uuid>, creating: bool) -> u64 {
        let streams = self
            .streams
            .iter()
            .filter(|s| Some(s.id) == pending || !s.asns.is_empty())
            .count() as u64;
        let directory = checkpoint_size(self.geometry().max_streams).next_multiple_of(BLOCK as u64);
        let registered = self.streams.len() as u64 + u64::from(creating);
        streams * (BLOCK as u64 + directory) + registered * directory
    }

    fn shared_space(&self) -> (u64, u64) {
        let capacity = self.log.ring_size() - 2 * u64::from(self.geometry().max_record_size);
        let used = self.last.map_or(0, Location::end) - self.reclaimed;
        (
            capacity,
            capacity.saturating_sub(used + self.retirement_reserve(None, false)),
        )
    }

    fn check_space(&self, end: u64) -> Result<()> {
        let reserve = 2 * u64::from(self.geometry().max_record_size);
        if end > i64::MAX as u64 {
            return Err(io::Error::new(
                ErrorKind::FileTooLarge,
                "RVD address space exhausted",
            ));
        }
        if end - self.reclaimed + reserve > self.log.ring_size() {
            return Err(io::Error::new(ErrorKind::StorageFull, "RVD log full"));
        }
        Ok(())
    }

    fn frame<'a>(
        &self,
        lsn: u64,
        stream: (Uuid, Uuid),
        checkpoint: Option<u64>,
        previous: Option<u64>,
        metadata: usize,
        io: &'a [u8],
    ) -> Result<Frame<'a>> {
        let size = (HEADER + metadata).next_multiple_of(BLOCK);
        let location = Location {
            lsn,
            header: size as u32,
            io: io.len() as u32,
        };
        self.check_space(location.end())?;
        let mut header = Vec::new();
        header
            .try_reserve_exact(size)
            .map_err(|_| ErrorKind::OutOfMemory)?;
        header.resize(size, 0);
        header[..8].copy_from_slice(&lsn.to_le_bytes());
        header[8..16].copy_from_slice(&self.last.map_or(NULL, |r| r.lsn).to_le_bytes());
        header[16..24].copy_from_slice(&checkpoint.unwrap_or(NULL).to_le_bytes());
        header[24..32].copy_from_slice(&previous.unwrap_or(NULL).to_le_bytes());
        header[32..48].copy_from_slice(&self.log.master.id.to_bytes_le());
        header[48..52].copy_from_slice(&VERSION);
        header[56..72].copy_from_slice(&self.log.master.signature);
        header[72..88].copy_from_slice(&stream.0.to_bytes_le());
        header[88..104].copy_from_slice(&stream.1.to_bytes_le());
        header[104..108].copy_from_slice(&location.header.to_le_bytes());
        header[108..112].copy_from_slice(&location.io.to_le_bytes());
        header[112..116].copy_from_slice(&(metadata as u32).to_le_bytes());
        Ok(Frame {
            location,
            header,
            io,
        })
    }

    fn persist(&mut self, frames: Vec<Frame<'_>>) -> Result<()> {
        self.faulted = true;
        let last = frames.last().unwrap().location;
        for mut frame in frames {
            let bytes = &mut frame.header;
            let checked = HEADER + u32::from_le_bytes(bytes[112..116].try_into().unwrap()) as usize;
            let checksum = crc64(crc64(0, &bytes[32..checked]), &bytes[..32]);
            bytes[120..128].copy_from_slice(&checksum.to_le_bytes());
            self.write_ring(frame.location.lsn, bytes)?;
            self.write_ring(frame.location.lsn + bytes.len() as u64, frame.io)?;
        }
        self.log.file.sync_all()?;
        self.last = Some(last);
        self.faulted = false;
        Ok(())
    }

    fn write_ring(&self, lsn: u64, data: &[u8]) -> Result<()> {
        let space = self.log.ring_size();
        let start = lsn % space;
        let (first, wrapped) = data.split_at(data.len().min((space - start) as usize));
        self.log.file.write_all_at(first, BLOCK as u64 + start)?;
        self.log.file.write_all_at(wrapped, BLOCK as u64)
    }

    // Called only after the marker and the directory carrying the new limits
    // have synced. Preserve the previous physical checkpoint and the whole
    // final queued-write window scanned by crash recovery.
    fn reclaim(&mut self) -> Result<()> {
        let depth = u64::from(self.geometry().max_queued_write_depth);
        let window = self.last.unwrap().end().saturating_sub(depth);
        let low = self
            .streams
            .iter()
            .filter_map(Stream::low_lsn)
            .fold(self.physical_low.min(window), u64::min);
        let target = low / BLOCK as u64 * BLOCK as u64;
        if target <= self.reclaimed {
            return Ok(());
        }
        self.faulted = true;
        let space = self.log.ring_size();
        let mut cursor = self.reclaimed;
        let mode = if self.log.master.creation_flags & crate::master::SPARSE != 0 {
            libc::FALLOC_FL_PUNCH_HOLE
        } else {
            libc::FALLOC_FL_ZERO_RANGE
        };
        while cursor < target {
            let offset = cursor % space;
            let length = (target - cursor).min(space - offset);
            // SAFETY: this writer owns the descriptor. Each range lies in
            // the retired prefix of the ring and excludes both masters.
            let status = unsafe {
                libc::fallocate(
                    self.log.file.as_raw_fd(),
                    mode | libc::FALLOC_FL_KEEP_SIZE,
                    (BLOCK as u64 + offset) as i64,
                    length as i64,
                )
            };
            if status != 0 {
                let error = io::Error::last_os_error();
                if mode != libc::FALLOC_FL_ZERO_RANGE || error.kind() != ErrorKind::Unsupported {
                    return Err(error);
                }
                // Some filesystems support preallocation but not ZERO_RANGE.
                // Do not punch a hole in a non-sparse log.
                const ZEROS: &[u8] = &[0; 64 * 1024];
                let mut written = 0;
                while written < length {
                    let count = (length - written).min(ZEROS.len() as u64);
                    self.log
                        .file
                        .write_all_at(&ZEROS[..count as usize], BLOCK as u64 + offset + written)?;
                    written += count;
                }
            }
            cursor += length;
        }
        self.log.file.sync_all()?;
        self.reclaimed = target;
        self.faulted = false;
        Ok(())
    }

    fn physical_checkpoint(
        &self,
        id: Uuid,
        kind: Uuid,
        pending: Option<Location>,
        trim: Option<Trim>,
        release_idle: bool,
    ) -> Result<Frame<'static>> {
        let deleting = kind == super::directory::DELETING_TYPE;
        let count = self.streams.len() + 1 + usize::from(pending.is_none() && !deleting);
        let lsn = pending.or(self.last).map_or(0, Location::end);
        let previous = self.physical.map(|r| r.lsn);
        let mut frame = self.frame(
            lsn,
            (CHECKPOINT_STREAM_ID, CHECKPOINT_TYPE),
            previous,
            previous,
            checkpoint_size(count as u32) as usize - HEADER,
            &[],
        )?;
        frame.header[HEADER..HEADER + 4].copy_from_slice(&(count as u32).to_le_bytes());
        let mut slots = frame.header[HEADER + 8..]
            .as_chunks_mut::<56>()
            .0
            .iter_mut();
        let mut row = |id: Uuid, kind: Uuid, low: Option<u64>, last: Option<Location>| {
            let slot = slots.next().unwrap();
            slot[..16].copy_from_slice(&id.to_bytes_le());
            slot[16..32].copy_from_slice(&kind.to_bytes_le());
            slot[32..40].copy_from_slice(&low.unwrap_or(NULL).to_le_bytes());
            slot[40..48].copy_from_slice(&last.map_or(NULL, |r| r.lsn).to_le_bytes());
            slot[48..56].copy_from_slice(&last.map_or(NULL, Location::end).to_le_bytes());
        };
        row(
            CHECKPOINT_STREAM_ID,
            CHECKPOINT_TYPE,
            if trim.is_some() || deleting {
                previous
            } else {
                previous.map(|_| self.physical_low)
            },
            self.physical,
        );
        for stream in &self.streams {
            if deleting && stream.id == id {
                row(id, kind, None, None);
                continue;
            }
            let update = pending.filter(|_| stream.id == id);
            if update.is_none() && (release_idle || stream.records.is_empty()) {
                if let Some(end) = stream.drained_end() {
                    // RVD fully truncated extent: Lowest == Highest == Next.
                    row(
                        stream.id,
                        stream.kind,
                        Some(end),
                        Some(Location {
                            lsn: end,
                            header: 0,
                            io: 0,
                        }),
                    );
                    continue;
                }
            }
            let low = trim
                .filter(|_| stream.id == id)
                .map(|t| t.low_lsn)
                .or_else(|| stream.low_lsn())
                .or_else(|| update.map(|r| r.lsn));
            let last = update.or_else(|| stream.records.last().copied());
            row(stream.id, stream.kind, low, last);
        }
        if pending.is_none() && !deleting {
            row(id, kind, None, None);
        }
        Ok(frame)
    }

    fn stream_checkpoint(
        &self,
        stream: &Stream,
        asn: u64,
        version: u64,
        physical: u64,
        truncation: u64,
        frames: &mut Vec<Frame<'_>>,
    ) -> Result<()> {
        let user = frames[0].location;
        let mut asns = stream
            .asns
            .range(..asn)
            .map(|(&key, &item)| (key, item))
            .chain(std::iter::once((asn, (version, user))))
            .chain(
                stream
                    .asns
                    .range((Bound::Excluded(asn), Bound::Unbounded))
                    .map(|(&key, &item)| (key, item)),
            );
        let mut records = stream.records.iter().copied().chain(std::iter::once(user));
        let mut remaining_asns = stream.asns.len() + usize::from(!stream.asns.contains_key(&asn));
        let mut remaining_lsns = stream.records.len() + 1;
        let max = self.log.master.geometry.max_record_size as usize / 4;
        let prefix = HEADER + PREFIX;
        let multipart = (prefix + remaining_asns * ASN_SIZE + remaining_lsns * LSN_SIZE)
            .next_multiple_of(BLOCK)
            > max;
        let limit = if multipart {
            self.geometry().checkpoint_stride()
        } else {
            max
        };
        if limit < BLOCK {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                "unaligned RVD checkpoint geometry",
            ));
        }

        let start = frames.len();
        let mut previous = user.lsn;
        while remaining_asns + remaining_lsns != 0 {
            let a = remaining_asns.min((limit - prefix) / ASN_SIZE);
            let b = if a == remaining_asns {
                remaining_lsns.min((limit - prefix - a * ASN_SIZE) / LSN_SIZE)
            } else {
                0
            };
            let mut segment = self.frame(
                frames.last().unwrap().location.end(),
                (stream.id, stream.kind),
                Some(physical),
                Some(previous),
                PREFIX + a * ASN_SIZE + b * LSN_SIZE,
                &[],
            )?;
            let data = &mut segment.header[HEADER..];
            data[0] = 1;
            data[8..16].copy_from_slice(&truncation.to_le_bytes());
            data[16..24].copy_from_slice(&NULL.to_le_bytes());
            data[28..32].copy_from_slice(&((frames.len() - start) as u32).to_le_bytes());
            data[32..36].copy_from_slice(&(a as u32).to_le_bytes());
            data[36..40].copy_from_slice(&(b as u32).to_le_bytes());
            let (mappings, locations) = data[PREFIX..].split_at_mut(a * ASN_SIZE);
            for (row, (key, (version, loc))) in mappings
                .as_chunks_mut::<ASN_SIZE>()
                .0
                .iter_mut()
                .zip(&mut asns)
            {
                row[..8].copy_from_slice(&key.to_le_bytes());
                row[8..16].copy_from_slice(&version.to_le_bytes());
                row[16..24].copy_from_slice(&loc.lsn.to_le_bytes());
                row[24..28].copy_from_slice(&(loc.header + loc.io).to_le_bytes());
            }
            for (row, loc) in locations
                .as_chunks_mut::<LSN_SIZE>()
                .0
                .iter_mut()
                .zip(records.by_ref().take(b))
            {
                row[..8].copy_from_slice(&loc.lsn.to_le_bytes());
                row[8..12].copy_from_slice(&loc.header.to_le_bytes());
                row[12..16].copy_from_slice(&loc.io.to_le_bytes());
            }
            remaining_asns -= a;
            remaining_lsns -= b;
            previous = segment.location.lsn;
            frames.push(segment);
        }
        let total = (frames.len() - start) as u32;
        for segment in &mut frames[start..] {
            segment.header[HEADER + 24..HEADER + 28].copy_from_slice(&total.to_le_bytes());
        }
        Ok(())
    }
}

#[test]
fn io_error_fences_the_writer_without_publishing_a_failed_operation() {
    let path = crate::tests::TempFile::new();
    let id = Uuid::new_v4();
    let stream = Uuid::new_v4();
    let mut writer =
        RvdWriter::create_sparse(&path.0, id, "", 256 << 20, Geometry::default()).unwrap();
    writer.create_stream(stream).unwrap();
    writer.log.file = std::fs::File::open(&path.0).unwrap();
    assert_eq!(
        writer
            .append(stream, 1, 1, &[], &[])
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EBADF)
    );
    assert_eq!(
        writer.append(stream, 1, 2, &[], &[]).unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    assert_eq!(
        writer.create_stream(Uuid::new_v4()).unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    let recovered = writer.log.recover_physical_log().unwrap().unwrap();
    assert_eq!(recovered.directory.streams[&stream].highest_lsn, None);
}
