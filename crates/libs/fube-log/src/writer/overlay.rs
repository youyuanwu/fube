// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! OverlayStream::OpenDedicatedStream and AsyncCopySharedToDedicatedContext.

use super::{resume::Recovery, RvdWriter, Trim, WriteMode, HEADER, LOGICAL_STREAM, NULL, PREFIX};
use crate::{
    invalid, logical::LogicalBlock, ErrorKind, Geometry, LogicalLogWriter, Path, Result, Uuid,
};
use std::{
    collections::HashMap,
    ops::Bound::{Excluded, Unbounded},
    sync::{Arc, Mutex, MutexGuard},
};

mod lifecycle;
mod mbinfo;
mod memory;
mod pressure;
mod write;
pub use lifecycle::OverlayLog;
pub use memory::{MemoryThrottleLimits, MemoryThrottleUsage, WriteBufferPool};
pub(crate) use write::OverlayWriter;

const SHARED_TYPE: &str = "Winfab Logical Log";

/// An exclusively locked shared RVD container. A shared stream can contain
/// just part of a logical log and cannot be resumed as an independent writer.
pub struct SharedLog {
    inner: Arc<Mutex<SharedContainer>>,
}

struct SharedContainer {
    writer: RvdWriter,
    active: HashMap<Uuid, write::Flusher>,
    pool: Arc<WriteBufferPool>,
    pressure: pressure::Pressure,
}

impl RvdWriter {
    // A full dedicated block can contain bytes from the next operation
    // without advancing its version. Only a matching continuation proves
    // the whole staged operation made it to disk.
    fn covers_split(
        &self,
        previous: Option<&LogicalBlock>,
        staged: &LogicalBlock,
        version: u64,
    ) -> Result<bool> {
        let stream = &self.streams[0];
        let boundary = if let Some(previous) = previous {
            previous.start + previous.data.len() as u64
        } else if stream.trim.is_some_and(|trim| trim.through_asn != 0) {
            // Publishing the new head can remove the entire prefix record
            // before shared retirement. Its ASN alone is not its byte end.
            let Some((&first, _)) = stream.asns.first_key_value() else {
                return Ok(false);
            };
            first - 1
        } else {
            return Ok(false);
        };
        if boundary <= staged.start {
            return Ok(false);
        }
        let Some(&(completed, _)) = stream.asns.get(&(boundary + 1)) else {
            return Ok(false);
        };
        if boundary >= staged.start + staged.data.len() as u64 {
            return Ok(previous.is_none() && completed > version);
        }
        if completed < version {
            return Ok(false);
        }
        let next = LogicalBlock::decode(self.logical_block(stream.id, boundary + 1)?.0, stream.id)?;
        let split = (boundary - staged.start) as usize;
        let (prefix, suffix) = staged.data.split_at(split);
        let marker = staged.marker.map(|m| u64::from(m) + staged.start);
        let persisted = next.marker.map(|m| u64::from(m) + next.start);
        let metadata_matches = if completed == version {
            marker == persisted && staged.head == next.head
        } else {
            marker <= persisted && staged.head <= next.head
        };
        if previous.is_some_and(|p| !p.data.ends_with(prefix))
            || !next.data.starts_with(suffix)
            || !metadata_matches
        {
            return Err(invalid("conflicting split KTL overlay record"));
        }
        Ok(true)
    }

    /// Bind a dedicated container whose filenames are managed by the caller.
    /// For an existing stream reconcile before exposing its logical history.
    /// A fresh container registers its matching stream on creation.
    pub fn with_staging(mut self, shared: Arc<SharedLog>, dedicated_only: bool) -> Result<Self> {
        self.check_writer()?;
        if self.staging.is_some() || self.streams.len() > 1 {
            return Err(ErrorKind::InvalidInput.into());
        }
        if let Some(stream) = self.streams.first() {
            let id = stream.id;
            self = shared.lock()?.recover_stream(id, self)?;
        }
        self.staging = Some((shared, dedicated_only));
        Ok(self)
    }

    // Quiescent bootstrap, restore and tail-cut callers borrow the container
    // and need the dedicated index immediately. Live writes use the workers.
    pub(crate) fn append_logical(
        &mut self,
        id: Uuid,
        asn: u64,
        version: u64,
        metadata: &[u8],
        io: &[u8],
        new_head: Option<u64>,
    ) -> Result<()> {
        let _permit = match &self.staging {
            Some((shared, false)) => Some(shared.admit(id, metadata.len() + io.len(), None)?),
            _ => None,
        };
        let staged = if let Some((shared, false)) = &self.staging {
            let mut log = shared.lock()?;
            log.writer
                .append_record(
                    (id, LOGICAL_STREAM),
                    asn,
                    version,
                    metadata,
                    io,
                    WriteMode::Shared,
                )
                .is_ok()
        } else {
            false
        };
        let result = self.append_record(
            (id, LOGICAL_STREAM),
            asn,
            version,
            metadata,
            io,
            WriteMode::Logical { new_head },
        );
        if staged {
            if let Err(error) = result {
                self.faulted = true;
                return Err(error);
            }
            let (shared, _) = self.staging.as_ref().unwrap();
            shared.lock()?.retire_completed(id, version)?;
        }
        result.map(|_| ())
    }

    /// Retire this container's staging stream after its dedicated file has
    /// been unlinked. Supply a path only for a private staging file that
    /// should be removed once empty. Standalone containers are a no-op.
    pub fn remove_staging(&self, private_path: Option<&Path>) -> Result<()> {
        if let Some((shared, _)) = &self.staging {
            use std::os::unix::fs::MetadataExt;
            if self.log.file.metadata()?.nlink() != 0 {
                return Err(ErrorKind::InvalidInput.into());
            }
            if let Some(stream) = self.streams.first() {
                shared.delete_shared_stream(stream.id)?;
            }
            if let Some(path) = private_path {
                let mut log = shared.lock()?;
                if log.writer.streams.is_empty() && Arc::strong_count(shared) == 1 {
                    log.writer.check_locked_file(path)?;
                    std::fs::remove_file(path)?;
                    log.writer.faulted = true;
                    std::fs::File::open(path.parent().ok_or(ErrorKind::InvalidInput)?)?
                        .sync_all()?;
                }
            }
        }
        Ok(())
    }
}

impl SharedLog {
    fn new(writer: RvdWriter) -> Self {
        Self {
            inner: Arc::new(Mutex::new(SharedContainer {
                writer,
                active: HashMap::new(),
                pool: WriteBufferPool::process_default(),
                pressure: pressure::Pressure::default(),
            })),
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, SharedContainer>> {
        self.inner.lock().map_err(|_| ErrorKind::BrokenPipe.into())
    }

    /// Assign a manager's coalescing pool before opening live streams.
    pub fn set_write_buffer_pool(&self, pool: Arc<WriteBufferPool>) -> Result<()> {
        let mut shared = self.lock()?;
        if !shared.active.is_empty() {
            return Err(ErrorKind::WouldBlock.into());
        }
        shared.pool = pool;
        Ok(())
    }

    /// Create a sparse shared container; never replace an existing file.
    pub fn create_sparse(
        path: &Path,
        container: Uuid,
        size: u64,
        geometry: Geometry,
    ) -> Result<Self> {
        Ok(Self::new(RvdWriter::create_sparse(
            path,
            container,
            SHARED_TYPE,
            size,
            geometry,
        )?))
    }

    /// Open a shared container without creating streams or changing any records.
    pub fn resume(path: &Path, container: Uuid) -> Result<Self> {
        Ok(Self::new(RvdWriter::resume_inner(
            path,
            container,
            Recovery::Shared,
        )?))
    }

    /// Verify a cached staging handle still names the expected KTL container.
    pub fn check_staging(&self, path: &Path, id: Uuid) -> Result<()> {
        let shared = self.lock()?;
        shared.writer.check_locked_file(path)?;
        let master = shared.writer.master();
        if master.id != id
            || !master
                .log_type
                .iter()
                .copied()
                .eq(SHARED_TYPE.encode_utf16().take(15))
        {
            return Err(invalid("unexpected KTL staging log"));
        }
        Ok(())
    }

    /// Create matching streams in this log and an empty dedicated container.
    /// The caller owns the file pairing; stream creation is not atomic.
    pub fn create_logical_stream(
        &mut self,
        id: Uuid,
        mut dedicated: RvdWriter,
    ) -> Result<LogicalLogWriter<'static>> {
        if !dedicated.streams.is_empty() {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.create_shared_stream(id)?;
        dedicated.create_typed_stream(id, LOGICAL_STREAM)?;
        LogicalLogWriter::overlay(self, id, dedicated)
    }

    pub(crate) fn create_shared_stream(&self, id: Uuid) -> Result<()> {
        let mut shared = self.lock()?;
        let writer = &mut shared.writer;
        let directory = super::checkpoint_size(writer.geometry().max_streams)
            .next_multiple_of(crate::BLOCK as u64);
        writer.check_retirement_space(
            writer.last.map_or(0, super::Location::end) + directory,
            None,
        )?;
        writer.create_typed_stream(id, LOGICAL_STREAM)
    }

    fn delete_shared_stream(&self, id: Uuid) -> Result<()> {
        let mut shared = self.lock()?;
        if shared.active.contains_key(&id) {
            return Err(ErrorKind::WouldBlock.into());
        }
        let writer = &mut shared.writer;
        writer.check_writer()?;
        if let Some(slot) = writer.streams.iter().position(|s| s.id == id) {
            let checkpoint = writer.physical_checkpoint(
                id,
                crate::directory::DELETING_TYPE,
                None,
                None,
                false,
            )?;
            let location = checkpoint.location;
            writer.persist(vec![checkpoint])?;
            writer.physical_low = writer.physical.unwrap().lsn;
            writer.physical = Some(location);
            writer.streams.remove(slot);
            writer.reclaim()?;
        }
        Ok(())
    }

    /// Recover interrupted writes, then route new writes to both containers.
    pub fn open_logical_stream(
        &mut self,
        id: Uuid,
        dedicated_path: &Path,
        dedicated_container: Uuid,
    ) -> Result<LogicalLogWriter<'static>> {
        let dedicated = self.recover_stream(id, dedicated_path, dedicated_container)?;
        LogicalLogWriter::overlay(self, id, dedicated)
    }

    /// Reconcile one logical stream with its existing dedicated container.
    /// Both files stay locked through verification and shared truncation.
    /// An interrupted copy can be retried with the same pair of containers.
    /// This does not route subsequent dedicated writes through the shared log.
    pub fn recover_stream(
        &mut self,
        id: Uuid,
        dedicated_path: &Path,
        dedicated_container: Uuid,
    ) -> Result<RvdWriter> {
        let dedicated =
            RvdWriter::resume_inner(dedicated_path, dedicated_container, Recovery::Overlay)?;
        dedicated.check_dedicated(dedicated_path, id)?;
        self.lock()?.recover_stream(id, dedicated)
    }
}

impl SharedContainer {
    fn retire_completed(&mut self, id: Uuid, version: u64) -> Result<()> {
        let slot = self
            .writer
            .streams
            .iter()
            .position(|s| s.id == id)
            .ok_or(ErrorKind::NotFound)?;
        if self.writer.streams[slot]
            .asns
            .last_key_value()
            .is_some_and(|(_, &(v, _))| v == version)
        {
            self.retire(slot)?;
        }
        Ok(())
    }

    fn recover_stream(&mut self, id: Uuid, mut dedicated: RvdWriter) -> Result<RvdWriter> {
        self.writer.check_writer()?;
        if self.active.contains_key(&id) {
            return Err(ErrorKind::WouldBlock.into());
        }
        let slot = self
            .writer
            .streams
            .iter()
            .position(|s| s.id == id && s.kind == LOGICAL_STREAM)
            .ok_or(ErrorKind::NotFound)?;
        if dedicated.streams[0].kind != LOGICAL_STREAM {
            return Err(ErrorKind::InvalidInput.into());
        }
        let copy = self.plan_copy(slot, &dedicated)?;
        for asn in copy {
            let (record, _) = self.writer.logical_block(id, asn)?;
            dedicated.append_record(
                (id, LOGICAL_STREAM),
                asn,
                record.version,
                &record.metadata,
                &record.io_buffer,
                WriteMode::Physical,
            )?;
        }

        // Re-read the persisted view, including the marker and any stale
        // higher ASNs left by a tail overwrite, before retiring the source.
        let index = dedicated
            .recovered_logical_stream(id)?
            .into_verified_index()?;
        dedicated.streams[0]
            .asns
            .retain(|asn, _| index.asns.contains_key(asn));
        self.retire(slot)?;
        Ok(dedicated)
    }

    fn plan_copy(&self, slot: usize, dedicated: &RvdWriter) -> Result<Vec<u64>> {
        let shared = &self.writer.streams[slot];
        let target = &dedicated.streams[0];
        let id = shared.id;
        let through = target.trim.map_or(0, |t| t.through_asn);
        let mut source = shared.asns.range((Excluded(through), Unbounded)).peekable();
        let mut dest = target.asns.iter().peekable();
        let mut copy = Vec::new();
        let mut highest = 0;
        let mut covering: Option<LogicalBlock> = None;
        let mut first = None;
        let mut end = None;
        let mut head = 0;
        let mut tail = 0;
        let mut unmarked = None;
        while let Some(asn) = source
            .peek()
            .into_iter()
            .chain(dest.peek())
            .map(|(&asn, _)| asn)
            .min()
        {
            let staged = source
                .next_if(|(&key, _)| key == asn)
                .map(|(_, &(version, _))| version);
            let persisted = dest
                .next_if(|(&key, _)| key == asn)
                .map(|(_, &(version, _))| version);
            let version = staged.max(persisted).unwrap();
            if version == 0 {
                return Err(invalid("invalid KTL overlay operation ID"));
            }
            let read =
                |writer: &RvdWriter| LogicalBlock::decode(writer.logical_block(id, asn)?.0, id);
            // A coalesced dedicated record starts at an earlier ASN but
            // shares its version with the final completed source operation.
            if version <= highest {
                if let Some(batch) = covering.as_ref().filter(|_| staged == Some(highest)) {
                    if !batch.covers_final_write(&read(&self.writer)?) {
                        return Err(invalid("conflicting coalesced KTL overlay record"));
                    }
                }
                continue;
            }
            let block = if staged > persisted {
                let block = read(&self.writer)?;
                if (highest == 0 || version == highest + 1)
                    && dedicated.covers_split(covering.as_ref(), &block, version)?
                {
                    continue;
                }
                copy.push(asn);
                block
            } else {
                let block = read(dedicated)?;
                if staged == persisted && read(&self.writer)? != block {
                    return Err(invalid("conflicting KTL overlay record"));
                }
                block
            };
            highest = version;
            first.get_or_insert(block.start);
            if end.is_some_and(|end| block.start > end) {
                return Err(invalid("gap in KTL overlay stream"));
            }
            end = Some(block.start + block.data.len() as u64);
            if let Some(marker) = block.marker {
                tail = block.start + u64::from(marker);
                head = block.head.unwrap_or(0);
                unmarked = None;
            } else {
                unmarked.get_or_insert(block.start);
            }
            covering = (persisted == Some(version) && source.peek().is_some()).then_some(block);
        }
        if first.unwrap_or(0) > head || head > tail || unmarked.is_some_and(|start| start < tail) {
            return Err(invalid("invalid KTL overlay recovery boundary"));
        }
        Ok(copy)
    }

    // Batch the inclusive truncation after all dedicated copies have synced.
    // An empty stream checkpoint records the truncation even if no subsequent
    // write arrives. The physical checkpoint then publishes its new low LSN.
    fn retire(&mut self, slot: usize) -> Result<()> {
        let writer = &mut self.writer;
        writer.check_writer()?;
        let stream = &writer.streams[slot];
        let Some((&through_asn, _)) = stream.asns.last_key_value() else {
            return Ok(());
        };
        let previous = writer.physical.unwrap();
        let mut checkpoint = writer.frame(
            writer.last.unwrap().end(),
            (stream.id, stream.kind),
            Some(previous.lsn),
            stream.records.last().map(|r| r.lsn),
            PREFIX,
            &[],
        )?;
        let data = &mut checkpoint.header[HEADER..];
        data[0] = 1;
        data[8..16].copy_from_slice(&through_asn.to_le_bytes());
        data[16..24].copy_from_slice(&NULL.to_le_bytes());
        data[24..28].copy_from_slice(&1_u32.to_le_bytes());
        let location = checkpoint.location;
        let trim = Trim {
            through_asn,
            low_lsn: location.lsn,
        };
        let (total, free) = writer.shared_space();
        let release_idle = total - free > (total / 100) * 70;
        let directory = writer.physical_checkpoint(
            stream.id,
            stream.kind,
            Some(location),
            Some(trim),
            release_idle,
        )?;
        let physical = directory.location;
        writer.persist(vec![checkpoint, directory])?;
        if release_idle {
            for stream in &mut writer.streams {
                if let Some(end) = stream.drained_end() {
                    stream.records.clear();
                    stream.checkpoint = None;
                    stream.trim.as_mut().unwrap().low_lsn = end;
                }
            }
        }
        let stream = &mut writer.streams[slot];
        stream.asns.clear();
        stream.records.clear();
        stream.records.push(location);
        stream.checkpoint = Some(location.lsn);
        stream.trim = Some(trim);
        writer.physical = Some(physical);
        writer.physical_low = previous.lsn;
        writer.reclaim()
    }
}
