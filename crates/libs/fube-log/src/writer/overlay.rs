// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! OverlayStream::OpenDedicatedStream and AsyncCopySharedToDedicatedContext.

use super::{resume::Recovery, RvdWriter, Trim, WriteMode, HEADER, LOGICAL_STREAM, NULL, PREFIX};
use crate::{
    invalid, logical::LogicalBlock, ErrorKind, Geometry, LogicalLogWriter, Path, Result, Uuid,
};
use std::{
    collections::HashSet,
    ops::Bound::{Excluded, Unbounded},
    sync::{Arc, Mutex, MutexGuard},
};

mod lifecycle;
mod mbinfo;
mod write;
pub use lifecycle::OverlayLog;
pub(crate) use write::OverlayWriter;

/// An exclusively locked shared RVD container. A shared stream can contain
/// just part of a logical log and cannot be resumed as an independent writer.
pub struct SharedLog {
    inner: Arc<Mutex<SharedContainer>>,
}

struct SharedContainer {
    writer: RvdWriter,
    active: HashSet<Uuid>,
}

impl SharedLog {
    fn new(writer: RvdWriter) -> Self {
        Self {
            inner: Arc::new(Mutex::new(SharedContainer {
                writer,
                active: HashSet::new(),
            })),
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, SharedContainer>> {
        self.inner.lock().map_err(|_| ErrorKind::BrokenPipe.into())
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
            "Winfab Logical Log",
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

    fn create_shared_stream(&self, id: Uuid) -> Result<()> {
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
    fn recover_stream(&mut self, id: Uuid, mut dedicated: RvdWriter) -> Result<RvdWriter> {
        self.writer.check_writer()?;
        if self.active.contains(&id) {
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
            // A newer operation at a lower ASN has overwritten this suffix.
            if version <= highest {
                continue;
            }
            highest = version;
            let read =
                |writer: &RvdWriter| LogicalBlock::decode(writer.logical_block(id, asn)?.0, id);
            let block = if staged > persisted {
                copy.push(asn);
                read(&self.writer)?
            } else {
                let block = read(dedicated)?;
                if staged == persisted && read(&self.writer)? != block {
                    return Err(invalid("conflicting KTL overlay record"));
                }
                block
            };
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
        let directory =
            writer.physical_checkpoint(stream.id, stream.kind, Some(location), Some(trim))?;
        let physical = directory.location;
        writer.persist(vec![checkpoint, directory])?;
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
