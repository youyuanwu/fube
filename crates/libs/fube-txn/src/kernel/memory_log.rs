//! Source-shaped volatile log, not persisted recovery/native disk qualification.
//! MemoryLog.cpp:13–399; LogManager.cpp:246–341; physical record writers at
//! Service Fabric 51a7703. Logical LSN, every-record PSN and byte positions differ.
use super::{
    identity,
    map::RecordNode,
    record::{InformationEvent, Record, RecordKind},
    status::Status,
};
use crate::{
    storage::{
        codec::{frame, Layout},
        LogHead, RecordData,
    },
    Epoch, Error, Result,
};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(crate) const CHUNK: usize = 64 * 1024;
pub(super) const MAX_READERS: usize = 16;

/// One checkpoint progress-vector entry, in epoch order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProgressEntry {
    /// Replication epoch.
    pub epoch: Epoch,
    /// Last logical sequence number before this epoch.
    pub lsn: i64,
    /// Primary replica identity, or the native sentinel.
    pub primary: i64,
    /// Native timestamp in 100-nanosecond ticks.
    pub ticks: i64,
}
pub(crate) fn zero_vector() -> Vec<ProgressEntry> {
    vec![ProgressEntry {
        epoch: Epoch {
            data_loss_number: 0,
            configuration_number: 0,
        },
        lsn: 0,
        primary: -1,
        ticks: 0,
    }]
}
pub(crate) fn vector_bytes(vector: &[ProgressEntry]) -> Vec<u8> {
    let mut bytes = (vector.len() as u32).to_le_bytes().to_vec();
    for entry in vector {
        for value in [
            entry.epoch.data_loss_number,
            entry.epoch.configuration_number,
            entry.lsn,
            entry.primary,
            entry.ticks,
        ] {
            bytes.extend(value.to_le_bytes());
        }
    }
    bytes
}
#[derive(Clone)]
pub(crate) struct Checkpoint {
    pub(crate) lsn: i64,
    pub(crate) periodic_times: (i64, i64),
    pub(crate) starting_lsn: i64,
    pub(crate) starting_epoch: Epoch,
    pub(crate) vector: Vec<ProgressEntry>,
    pub(crate) begin_position: u64,
    pub(crate) reader_position: u64,
    pub(crate) stable: i64,
}
impl Checkpoint {
    pub(super) fn earliest_record_lsn(&self) -> i64 {
        if self.reader_position < self.begin_position {
            self.starting_lsn + 1
        } else {
            self.lsn
        }
    }
}
pub(crate) struct Retention {
    _bytes: OwnedSemaphorePermit,
}
pub(crate) struct Entry {
    pub(crate) position: u64,
    #[cfg(test)]
    pub(crate) psn: i64,
    pub(crate) lsn: i64,
    #[cfg(test)]
    pub(crate) native_type: i32,
    pub(crate) logical: Option<Arc<RecordNode>>,
    _storage: Option<Retention>,
}
pub(crate) struct MemoryLog {
    pub(crate) periodic_times: (i64, i64),
    pub(crate) changed: Arc<tokio::sync::Notify>,
    chunks: BTreeMap<u64, Box<[u8; CHUNK]>>,
    pub(crate) head: u64,
    pub(crate) tail_position: u64,
    pub(crate) tail_lsn: i64,
    pub(crate) flushed_lsn: i64,
    pub(crate) flushed_position: u64,
    psn: i64,
    physical: Option<u64>,
    linked: Option<u64>,
    head_record: (u64, i64, i64, Epoch),
    indices: BTreeMap<u64, (i64, i64, Epoch)>,
    pub(crate) entries: VecDeque<Entry>,
    pub(crate) completed: Option<Checkpoint>,
    pub(crate) pending: Option<Checkpoint>,
    pending_ended: bool,
    pub(crate) vector: Vec<ProgressEntry>,
    allocation: Arc<Semaphore>,
    logging_error: Option<Error>,
    #[cfg(test)]
    pub(crate) write_error: Option<Error>,
    #[cfg(test)]
    pub(crate) write_error_after: usize,
    capacity: usize,
    readers: BTreeMap<u64, u64>,
    reader_ranges: BTreeMap<u64, (i64, bool)>,
    next_reader: u64,
    #[cfg(test)]
    pub(crate) events: VecDeque<(i32, i64, u64)>,
}
impl MemoryLog {
    pub(super) fn new_copy_log(&self) -> Result<Self> {
        let mut copy = Self::new(self.capacity)?;
        copy.periodic_times = self.periodic_times;
        Ok(copy)
    }

    pub(crate) fn new(capacity: usize) -> Result<Self> {
        if !(8 * CHUNK..=16 * 1024 * 1024).contains(&capacity) {
            return Err(Error::InvalidInput(
                "volatile log capacity must be 512KiB..=16MiB",
            ));
        }
        let zero = Epoch {
            data_loss_number: 0,
            configuration_number: 0,
        };
        Ok(Self {
            periodic_times: (0, 0),
            changed: Arc::new(tokio::sync::Notify::new()),
            chunks: BTreeMap::from([(0, Box::new([0; CHUNK]))]),
            head: 0,
            tail_position: 0,
            tail_lsn: 0,
            flushed_lsn: 0,
            flushed_position: 0,
            psn: 0,
            physical: None,
            linked: None,
            head_record: (0, 0, 0, zero),
            indices: BTreeMap::new(),
            entries: VecDeque::new(),
            completed: None,
            pending: None,
            pending_ended: false,
            vector: zero_vector(),
            // Explicit uniform Rust allocation profile, not reserved native
            // admission or future End/Barrier/checkpoint progress capacity.
            allocation: Arc::new(Semaphore::new(capacity)),
            logging_error: None,
            #[cfg(test)]
            write_error: None,
            #[cfg(test)]
            write_error_after: 0,
            capacity,
            readers: BTreeMap::new(),
            reader_ranges: BTreeMap::new(),
            next_reader: 1,
            #[cfg(test)]
            events: VecDeque::new(),
        })
    }
    fn allocation_size(&self, record: &Record) -> Result<usize> {
        let wire = record.encode()?;
        let transaction_physical = if record.transaction_id().is_some() {
            12
        } else {
            0
        };
        Ok(wire.bytes() + wire.retained_bytes() + 28 + transaction_physical + 256)
    }
    fn allocation_permit(&self, record: &Record) -> Result<OwnedSemaphorePermit> {
        let bytes = self.allocation_size(record)?;
        if bytes > self.capacity {
            return Err(Status::OperationTooLarge.error());
        }
        self.allocation
            .clone()
            .try_acquire_many_owned(bytes as u32)
            .map_err(|_| Status::InsufficientResources.error())
    }
    pub(crate) fn reserve(&self, record: &Record) -> Result<Arc<Retention>> {
        Ok(Arc::new(Retention {
            _bytes: self.allocation_permit(record)?,
        }))
    }
    #[cfg(test)]
    pub(crate) fn allocated_bytes(&self) -> usize {
        self.capacity - self.allocation.available_permits()
    }
    #[cfg(test)]
    pub(crate) fn occupy_remaining_allocation(&self) -> OwnedSemaphorePermit {
        self.allocation
            .clone()
            .try_acquire_many_owned(self.allocation.available_permits() as u32)
            .unwrap()
    }
    pub(crate) fn fail_writer(&mut self, error: Error) {
        // PhysicalLogWriter.cpp:686–755 retains the FIRST loggingError_.
        // Only existing-owned write/flush failure enters this path, not
        // pre-record allocation rejection.
        self.logging_error.get_or_insert(error);
    }
    pub(crate) fn writer_error(&self) -> Option<Error> {
        self.logging_error.clone()
    }
    fn logical_sections(&self, node: &Arc<RecordNode>) -> Result<Vec<Vec<u8>>> {
        let record = node.record();
        let parent = node
            .parent()
            .map(|parent| {
                self.position_of(&parent)
                    .ok_or(Error::InvalidInput("physical parent is not retained"))
            })
            .transpose()?;
        self.layout()?.logical(record, parent)
    }
    pub(crate) fn preflight_logical(&self, node: &Arc<RecordNode>) -> Result<()> {
        if let Some(error) = &self.logging_error {
            return Err(error.clone());
        }
        let size: usize = self.logical_sections(node)?.iter().map(Vec::len).sum();
        self.check_frame(size + 8)
    }
    fn check_frame(&self, size: usize) -> Result<()> {
        self.psn
            .checked_add(1)
            .ok_or(Error::ResourceLimit("physical sequence exhausted"))?;
        self.tail_position
            .checked_add(size as u64)
            .ok_or(Error::ResourceLimit("physical position exhausted"))?;
        if self.tail_position - self.head + size as u64 > self.capacity as u64 {
            return Err(Status::InsufficientResources.error());
        }
        Ok(())
    }
    pub(crate) fn append_logical(&mut self, node: Arc<RecordNode>) -> Result<()> {
        let record = node.record();
        let sections = self.logical_sections(&node)?;
        let position = self.write(record.lsn, sections, false)?;
        self.tail_lsn = self.tail_lsn.max(record.lsn);
        self.entries.back_mut().unwrap().logical = Some(node);
        debug_assert_eq!(self.entries.back().unwrap().position, position);
        Ok(())
    }
    fn layout(&self) -> Result<Layout> {
        Ok(Layout {
            position: self.tail_position,
            psn: self
                .psn
                .checked_add(1)
                .ok_or(Error::ResourceLimit("physical sequence exhausted"))?,
            previous: self.physical,
            linked: self.linked,
        })
    }
    fn physical_record(&mut self, lsn: i64, data: RecordData) -> Result<u64> {
        let sections = self.layout()?.sections(lsn, &data, None)?;
        self.write(lsn, sections, true)
    }
    fn write(&mut self, lsn: i64, sections: Vec<Vec<u8>>, physical: bool) -> Result<u64> {
        if let Some(error) = &self.logging_error {
            return Err(error.clone());
        }
        #[cfg(test)]
        if self.write_error.is_some() {
            if self.write_error_after == 0 {
                return Err(self.write_error.take().unwrap());
            }
            self.write_error_after -= 1;
        }
        #[cfg(test)]
        let native_type = i32::from_le_bytes(sections[0][4..8].try_into().unwrap());
        let frame = frame(sections)?;
        self.check_frame(frame.len())?;
        let storage = if physical {
            Some(Retention {
                _bytes: self
                    .allocation
                    .clone()
                    .try_acquire_many_owned((frame.len() + 256) as u32)
                    .map_err(|_| Status::InsufficientResources.error())?,
            })
        } else {
            None
        };
        let position = self.tail_position;
        let mut remaining = frame.as_slice();
        while !remaining.is_empty() {
            let chunk = self.tail_position / CHUNK as u64;
            let offset = self.tail_position as usize % CHUNK;
            let count = remaining.len().min(CHUNK - offset);
            self.chunks
                .entry(chunk)
                .or_insert_with(|| Box::new([0; CHUNK]))[offset..offset + count]
                .copy_from_slice(&remaining[..count]);
            self.tail_position += count as u64;
            remaining = &remaining[count..];
        }
        self.psn += 1;
        if physical {
            self.physical = Some(position);
        }
        self.entries.push_back(Entry {
            position,
            #[cfg(test)]
            psn: self.psn,
            lsn,
            #[cfg(test)]
            native_type,
            logical: None,
            _storage: storage,
        });
        #[cfg(test)]
        {
            if self.events.len() == 1024 {
                self.events.pop_front();
            }
            self.events.push_back((native_type, lsn, position));
        }
        Ok(position)
    }
    pub(crate) fn indexing(&mut self, lsn: i64, epoch: Epoch) -> Result<u64> {
        let position = self.physical_record(lsn, RecordData::Indexing(epoch))?;
        self.indices.insert(position, (self.psn, lsn, epoch));
        if position == 0 {
            self.head_record = (position, self.psn, lsn, epoch);
        }
        Ok(position)
    }
    pub(crate) fn begin_checkpoint(
        &mut self,
        lsn: i64,
        earliest: Option<&Arc<RecordNode>>,
    ) -> Result<Checkpoint> {
        self.begin_checkpoint_with_history(lsn, earliest, crate::storage::backup::History::EMPTY)
    }
    pub(super) fn begin_checkpoint_with_history(
        &mut self,
        lsn: i64,
        earliest: Option<&Arc<RecordNode>>,
        history: crate::storage::backup::History,
    ) -> Result<Checkpoint> {
        let position = self.tail_position;
        if self.pending.is_some()
            || self.vector.is_empty()
            || self.vector.len() > 128
            || lsn != self.tail_lsn
        {
            return Err(Error::InvalidInput("checkpoint/vector capacity"));
        }
        // Native receives a typed earliest-pending Begin selected within the
        // checkpoint frontier (TransactionMap.cpp:392–415). Invalid Some is not
        // the absent-record sentinel, and must not manufacture a reclaim anchor.
        let reader_position = if let Some(node) = earliest {
            if !matches!(node.record().kind, RecordKind::Begin { single: false, .. })
                || node.lsn() <= 0
                || node.lsn() > lsn
            {
                return Err(Error::InvalidInput("invalid earliest checkpoint Begin"));
            }
            self.entries
                .iter()
                .find(|entry| {
                    entry.lsn == node.lsn()
                        && entry.position < position
                        && entry
                            .logical
                            .as_ref()
                            .is_some_and(|retained| Arc::ptr_eq(retained, node))
                })
                .map(|entry| entry.position)
                .ok_or(Error::InvalidInput(
                    "earliest checkpoint Begin is not retained",
                ))?
        } else {
            position
        };
        let epoch = earliest.map_or_else(|| self.vector.last().unwrap().epoch, |n| n.epoch());
        self.physical_record(
            lsn,
            RecordData::BeginCheckpoint {
                vector: self.vector.clone(),
                earliest_pending: earliest.map(|_| reader_position),
                epoch,
                history,
                periodic_times: self.periodic_times,
            },
        )?;
        let cp = Checkpoint {
            lsn,
            periodic_times: self.periodic_times,
            starting_lsn: earliest.map_or(lsn, |n| n.lsn() - 1),
            starting_epoch: epoch,
            vector: self.vector.clone(),
            begin_position: position,
            reader_position,
            stable: lsn,
        };
        self.pending = Some(cp.clone());
        self.pending_ended = false;
        Ok(cp)
    }
    fn head_fields(&self) -> LogHead {
        let (position, psn, lsn, epoch) = self.head_record;
        LogHead {
            position,
            psn,
            lsn,
            epoch,
        }
    }
    pub(crate) fn end_checkpoint(&mut self) -> Result<()> {
        if self.pending_ended {
            return Err(Error::InvalidInput("checkpoint already ended"));
        }
        let cp = self
            .pending
            .clone()
            .ok_or(Error::InvalidInput("end lacks begin checkpoint"))?;
        let position = self.physical_record(
            self.tail_lsn,
            RecordData::EndCheckpoint {
                head: self.head_fields(),
                stable: cp.stable,
                begin: cp.begin_position,
            },
        )?;
        self.linked = Some(position);
        self.pending_ended = true;
        Ok(())
    }
    pub(crate) fn publish_ended_checkpoint(&mut self) {
        if self.pending_ended {
            self.completed = self.pending.clone();
        }
    }
    pub(crate) fn complete_checkpoint(&mut self) -> Result<()> {
        if self.pending.is_none() || !self.pending_ended {
            return Err(Error::InvalidInput("complete lacks ended checkpoint"));
        }
        let position = self.physical_record(
            self.tail_lsn,
            RecordData::CompleteCheckpoint(self.head_fields()),
        )?;
        // ReplicatedLogManager.cpp:263–275 advances the linked physical identity
        // to CompleteCheckpoint; following Information/Indexing must use it.
        self.linked = Some(position);
        self.completed = self.pending.take();
        self.pending_ended = false;
        Ok(())
    }
    pub(crate) fn abort_checkpoint(&mut self) {
        self.pending = None;
        self.pending_ended = false;
    }
    pub(crate) fn information(&mut self, event: InformationEvent) -> Result<()> {
        self.physical_record(self.tail_lsn, RecordData::Information(event))?;
        Ok(())
    }
    pub(crate) fn flush(&mut self) {
        if self.logging_error.is_none() {
            self.flushed_lsn = self.tail_lsn;
            self.flushed_position = self.tail_position;
        }
    }
    #[cfg(test)]
    pub(crate) fn read(&self, position: u64, count: usize) -> Vec<u8> {
        if position < self.head || position >= self.tail_position {
            return Vec::new();
        }
        (position
            ..position
                .saturating_add(count as u64)
                .min(self.tail_position))
            .map(|p| self.chunks[&(p / CHUNK as u64)][p as usize % CHUNK])
            .collect()
    }
    pub(crate) fn pin(&mut self, position: u64) -> Result<u64> {
        if position < self.head || position > self.tail_position {
            return Err(Error::InvalidInput("copy reader outside retained log"));
        }
        let id = self.next_reader;
        self.next_reader = id
            .checked_add(1)
            .ok_or(Error::ResourceLimit("reader IDs"))?;
        if self.readers.len() >= MAX_READERS {
            return Err(Status::InsufficientResources.error());
        }
        self.readers.insert(id, position);
        self.reader_ranges
            .entry(position)
            .or_insert((self.tail_lsn, false));
        Ok(id)
    }
    pub(crate) fn pin_copy(&mut self, position: u64, full: bool) -> Result<u64> {
        let id = self.pin(position)?;
        if full {
            self.reader_ranges.get_mut(&position).unwrap().1 = true;
        }
        Ok(id)
    }
    pub(crate) fn safe_provider_lsn(&self) -> i64 {
        let earliest = self
            .completed
            .as_ref()
            .map_or(0, Checkpoint::earliest_record_lsn);
        self.reader_ranges
            .values()
            .filter(|(_, full)| *full)
            .map(|(lsn, _)| *lsn)
            .min()
            .map_or(earliest, |copy| earliest.min(copy))
    }
    #[cfg(test)]
    pub(crate) fn reader_count(&self) -> usize {
        self.readers.len()
    }
    pub(crate) fn unpin(&mut self, id: u64) {
        if let Some(position) = self.readers.remove(&id) {
            if !self.readers.values().any(|p| *p == position) {
                self.reader_ranges.remove(&position);
            }
        }
        self.changed.notify_waiters();
    }
    pub(crate) fn head_identity(&self) -> (u64, i64, i64, Epoch) {
        self.head_record
    }
    pub(crate) fn latest_index(&self) -> Option<u64> {
        self.indices.keys().next_back().copied()
    }
    pub(super) fn index_positions(&self) -> impl DoubleEndedIterator<Item = u64> + '_ {
        self.indices.keys().copied()
    }
    pub(crate) fn position_of(&self, node: &Arc<RecordNode>) -> Option<u64> {
        self.entries
            .iter()
            .find(|entry| entry.logical.as_ref().is_some_and(|n| Arc::ptr_eq(n, node)))
            .map(|e| e.position)
    }
    pub(crate) fn select_runtime_head(&mut self, position: u64) -> Result<i64> {
        let &(psn, lsn, epoch) = self
            .indices
            .get(&position)
            .ok_or(Error::InvalidInput("runtime head requires retained index"))?;
        let anchor = self
            .completed
            .as_ref()
            .ok_or(Error::InvalidInput(
                "truncation requires completed checkpoint",
            ))?
            .reader_position;
        if position <= self.head_record.0 || position >= anchor {
            return Err(Error::InvalidInput("index is outside completed anchor"));
        }
        let old = self.head_record;
        self.head_record = (position, psn, lsn, epoch);
        match self.physical_record(
            self.tail_lsn,
            RecordData::TruncateHead {
                head: self.head_fields(),
                stable: false,
                ticks: self.periodic_times.1,
            },
        ) {
            Ok(linked) => {
                self.linked = Some(linked);
                Ok(self.tail_lsn)
            }
            Err(error) => {
                self.head_record = old;
                Err(error)
            }
        }
    }
    pub(crate) fn physical_truncate_selected(&mut self, position: u64) -> Result<bool> {
        if self.head_record.0 != position {
            return Err(Error::InvalidInput("selected runtime head mismatch"));
        }
        if self.readers.values().any(|reader| *reader < position) {
            return Ok(false);
        }
        self.release_before(position);
        Ok(true)
    }
    fn release_before(&mut self, position: u64) {
        self.head = position;
        self.chunks
            .retain(|chunk, _| (chunk + 1) * CHUNK as u64 > position);
        while self
            .entries
            .front()
            .is_some_and(|entry| entry.position < position)
        {
            self.entries.pop_front();
        }
        self.indices.retain(|index, _| *index >= position);
    }
    #[cfg(test)]
    pub(crate) fn reclaim(&mut self, position: u64) -> Result<bool> {
        let &(psn, lsn, epoch) = self.indices.get(&position).ok_or(Error::InvalidInput(
            "head must be a retained Indexing record",
        ))?;
        let pinned = self.readers.values().min().copied().unwrap_or(position);
        let anchor = self
            .completed
            .as_ref()
            .map_or(self.head, |cp| cp.reader_position);
        if position > pinned || position >= anchor || position <= self.head {
            return Ok(false);
        }
        let ticks = identity::native_system_time()?;
        let old_head = self.head_record;
        self.head_record = (position, psn, lsn, epoch);
        let linked = match self.physical_record(
            self.tail_lsn,
            RecordData::TruncateHead {
                head: self.head_fields(),
                stable: true,
                ticks,
            },
        ) {
            Ok(linked) => linked,
            Err(error) => {
                self.head_record = old_head;
                return Err(error);
            }
        };
        self.linked = Some(linked);
        self.flush();
        self.release_before(position);
        Ok(true)
    }
    pub(crate) fn bootstrap(&mut self) -> Result<Vec<Record>> {
        self.bootstrap_with_clock(identity::native_system_time)
    }
    pub(crate) fn bootstrap_with_clock(
        &mut self,
        mut now: impl FnMut() -> Result<i64>,
    ) -> Result<Vec<Record>> {
        if self.tail_position != 0 {
            return Err(Error::InvalidInput("bootstrap requires empty memory log"));
        }
        let zero = Epoch {
            data_loss_number: 0,
            configuration_number: 0,
        };
        self.indexing(0, zero)?;
        let epoch = Record {
            lsn: 0,
            kind: RecordKind::UpdateEpoch {
                epoch: zero,
                primary_replica_id: 0,
                timestamp_ticks: 0,
            },
        };
        self.append_logical(RecordNode::new(epoch.clone(), None, None)?)?;
        self.periodic_times = (now()?, now()?);
        self.begin_checkpoint(0, None)?;
        let barrier = Record {
            lsn: 1,
            kind: RecordKind::Barrier { last_stable_lsn: 0 },
        };
        self.append_logical(RecordNode::new(barrier.clone(), None, None)?)?;
        self.end_checkpoint()?;
        self.complete_checkpoint()?;
        self.flush();
        self.information(InformationEvent::Recovered)?;
        self.flush();
        Ok(vec![epoch, barrier])
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn durable_and_volatile_bootstrap_bytes_match() {
        use crate::storage::{PhysicalLogReader, PhysicalLogWriter};
        use fube_log::{Geometry, RvdWriter};
        let id = uuid::Uuid::new_v4();
        let stream_id = uuid::Uuid::new_v4();
        let path = std::env::temp_dir().join(format!("v2-bootstrap-{id}.log"));
        let mut container =
            RvdWriter::create_sparse(&path, id, "V2", 256 << 20, Geometry::default()).unwrap();
        std::fs::remove_file(path).unwrap();
        PhysicalLogWriter::create(&mut container, stream_id).unwrap();
        let reader = PhysicalLogReader::new(container.recovered_logical_stream(stream_id).unwrap());
        let RecordData::BeginCheckpoint { periodic_times, .. } =
            reader.records().nth(2).unwrap().unwrap().data
        else {
            panic!("expected bootstrap BeginCheckpoint");
        };
        let mut clock = [periodic_times.0, periodic_times.1].into_iter();
        let mut memory = MemoryLog::new(512 * 1024).unwrap();
        memory
            .bootstrap_with_clock(|| Ok(clock.next().unwrap()))
            .unwrap();
        let mut bytes = vec![0; reader.end() as usize];
        let stream = container.recovered_logical_stream(stream_id).unwrap();
        assert_eq!(stream.read_at(0, &mut bytes).unwrap(), bytes.len());
        assert_eq!(bytes, memory.read(0, memory.tail_position as usize));
    }

    #[test]
    fn native_bootstrap_physical_bytes_psn_offsets_and_frontiers() {
        let mut log = MemoryLog::new(1024 * 1024).unwrap();
        log.bootstrap().unwrap();
        assert_eq!(
            log.events.iter().map(|e| (e.0, e.1)).collect::<Vec<_>>(),
            vec![(9, 0), (5, 0), (7, 0), (4, 1), (8, 1), (13, 1), (12, 1)]
        );
        assert_eq!(
            (log.tail_lsn, log.flushed_lsn, log.psn, log.tail_position),
            (1, 1, 7, 700)
        );
        for entry in &log.entries {
            let bytes = log.read(entry.position, 4);
            let size = u32::from_le_bytes(bytes.try_into().unwrap()) as usize;
            let suffix = log.read(entry.position + 4 + size as u64, 4);
            assert_eq!(
                u32::from_le_bytes(suffix.try_into().unwrap()) as usize,
                size
            );
        }
        assert_eq!(log.completed.as_ref().unwrap().stable, 0);
        assert_eq!(log.vector, zero_vector());
    }
}
