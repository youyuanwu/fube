// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Standalone PhysicalLogWriter, with byte-position flush receipts.

mod asynchronous;
pub use asynchronous::AsyncPhysicalLogWriter;
pub(crate) use asynchronous::LogReader;

use super::{
    codec::{self, Layout},
    InformationEvent, LogHead, PhysicalLogReader, PhysicalRecord, RecordData, RecoveryInfo,
};
use crate::{
    kernel::{copy_codec::valid_vector, identity, memory_log::zero_vector, native_bytes::invalid},
    Epoch, Error, Result,
};
use fube_log::{LogicalLogWriter, RvdWriter};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Default)]
pub(super) struct State {
    layout: Layout,
    lsn: i64,
    // Begin and latest positions, not live runtime transaction objects.
    pub(super) pending: BTreeMap<i64, (u64, u64)>,
    indices: BTreeMap<u64, LogHead>,
    head: Option<LogHead>,
    preparing: Option<(u64, u64)>,
    ended: Option<u64>,
    completed: Option<u64>,
    removing: bool,
}

impl State {
    pub(super) fn recover(reader: &PhysicalLogReader<'_>) -> Result<Self> {
        if reader.start() != 0 {
            let tail = reader.read_previous(reader.end())?.ok_or_else(invalid)?;
            let mut info = reader.discover(tail)?;
            return Self::restore(reader, reader.start(), &mut info);
        }
        let mut state = Self::default();
        for record in reader.records() {
            state.accept(&record?)?;
        }
        if state.completed.is_none() {
            // A promoted copy log can have its first durable End but no
            // Complete yet. An index or an unfinished Begin alone is not a log.
            if state.ended.is_none() {
                return Err(Error::InvalidInput("missing V2 bootstrap checkpoint"));
            }
            reader.discover(reader.read_previous(reader.end())?.ok_or_else(invalid)?)?;
        }
        Ok(state)
    }

    pub(super) fn restore(
        reader: &PhysicalLogReader<'_>,
        start: u64,
        info: &mut RecoveryInfo,
    ) -> Result<Self> {
        use RecordData::*;
        let mut state = Self::default();
        let mut records = reader.records_from(start);
        let index = records.next().ok_or_else(invalid)??;
        if !matches!(index.data, Indexing(_)) {
            return Err(Error::InvalidInput("missing V2 indexing record at head"));
        }
        if start == 0 {
            state.accept(&index)?;
        } else {
            // Both backward links may precede the retained head.
            if index.psn <= 1 || index.previous_physical.is_none() {
                return Err(invalid());
            }
            state.layout.linked = index.linked_physical;
            state.advance(&index);
        }
        let mut epoch = info.replay_epoch;
        let mut found_end = false;
        let mut complete = None;
        for record in records {
            let record = record?;
            if start != 0 && state.accept_historical(&record, start, info)? {
                continue;
            }
            if let EndCheckpoint { head, begin, .. } = record.data {
                if record.position == info.end_checkpoint {
                    if begin != info.begin_checkpoint
                        || head.position > info.head.position
                        || (head.position >= start
                            && state.indices.get(&head.position) != Some(&head))
                    {
                        return Err(invalid());
                    }
                    if start != 0 {
                        state.head = Some(head);
                    }
                    found_end = true;
                } else if record.position > info.begin_checkpoint {
                    return Err(invalid());
                }
            }
            if matches!(record.data, CompleteCheckpoint(_)) && found_end {
                complete = Some(record.position);
            }
            state.accept(&record)?;
            info.observe(&record, &mut epoch)?;
        }
        if !found_end
            || complete != info.complete_checkpoint
            || state.head != Some(info.head)
            || state.indices.get(&info.head.position) != Some(&info.head)
            || state.lsn != info.tail_lsn
            || state.layout.psn != info.tail_psn
        {
            return Err(invalid());
        }
        Ok(state)
    }

    // Superseded checkpoints, intermediate heads and covered transaction
    // parents can refer to records no longer present in the retained range.
    fn accept_historical(
        &mut self,
        record: &PhysicalRecord,
        start: u64,
        info: &RecoveryInfo,
    ) -> Result<bool> {
        use RecordData::*;
        let before_checkpoint = record.position < info.begin_checkpoint;
        match record.data {
            BeginCheckpoint { .. } | EndCheckpoint { .. } | CompleteCheckpoint(_)
                if before_checkpoint => {}
            TruncateHead { head, .. } => {
                if head.position > info.head.position
                    || (head.position >= start && self.indices.get(&head.position) != Some(&head))
                    || (record.position > info.end_checkpoint
                        && self.head.is_none_or(|old| head.position <= old.position))
                {
                    return Err(invalid());
                }
                self.head = Some(head);
                self.indices.retain(|&p, _| p >= head.position);
            }
            Operation { transaction_id, .. } | End { transaction_id, .. }
                if before_checkpoint
                    && record.parent.is_some_and(|p| p < start)
                    && !self.pending.contains_key(&transaction_id) =>
            {
                let parent = record.parent.ok_or_else(invalid)?;
                // A covered chain must end before the authoritative snapshot.
                self.pending.insert(transaction_id, (parent, parent));
                return Ok(false);
            }
            _ => return Ok(false),
        }
        let (layout, lsn) = self.sequence(&record.data)?;
        Self::check(record, layout, lsn, None)?;
        self.advance_layout(record);
        Ok(true)
    }

    fn accept(&mut self, record: &PhysicalRecord) -> Result<()> {
        if self.layout.position == 0 {
            let RecordData::Indexing(epoch) = record.data else {
                return Err(invalid());
            };
            self.set_start(epoch, record.lsn)?;
        }
        let (layout, lsn, parent) = self.plan(&record.data)?;
        Self::check(record, layout, lsn, parent)?;
        self.advance(record);
        Ok(())
    }

    fn set_start(&mut self, epoch: Epoch, lsn: i64) -> Result<()> {
        if lsn < 0 || epoch.data_loss_number < 0 || epoch.configuration_number < 0 {
            return Err(invalid());
        }
        self.lsn = lsn;
        Ok(())
    }

    fn check(record: &PhysicalRecord, layout: Layout, lsn: i64, parent: Option<u64>) -> Result<()> {
        if record.position != layout.position
            || record.psn != layout.psn
            || record.lsn != lsn
            || record.previous_physical != layout.previous
            || record.linked_physical != layout.linked
            || record.parent != parent
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn sequence(&self, data: &RecordData) -> Result<(Layout, i64)> {
        use RecordData::*;
        if self.removing || (self.head.is_none() && !matches!(data, Indexing(_))) {
            return Err(Error::InvalidInput("invalid V2 log boundary"));
        }
        let mut layout = self.layout;
        layout.psn = layout.psn.checked_add(1).ok_or_else(invalid)?;
        let mut lsn = self.lsn;
        if data.is_logical() {
            layout.linked = None;
            if !matches!(data, UpdateEpoch { .. }) {
                lsn = lsn.checked_add(1).ok_or_else(invalid)?;
            }
        }
        Ok((layout, lsn))
    }

    fn plan(&self, data: &RecordData) -> Result<(Layout, i64, Option<u64>)> {
        use RecordData::*;
        let (layout, lsn) = self.sequence(data)?;
        let mut parent = None;
        match data {
            Begin { transaction_id, .. } => {
                if *transaction_id <= 0 || self.pending.contains_key(transaction_id) {
                    return Err(Error::InvalidInput("invalid or duplicate V2 Begin"));
                }
            }
            Operation { transaction_id, .. } | End { transaction_id, .. } => {
                parent = Some(
                    self.pending
                        .get(transaction_id)
                        .ok_or(Error::InvalidInput("missing V2 transaction Begin"))?
                        .1,
                );
            }
            Barrier(stable) if !(0..=self.lsn).contains(stable) => return Err(invalid()),
            BeginCheckpoint {
                vector,
                earliest_pending,
                ..
            } => {
                if self.preparing.is_some()
                    || self.ended.is_some()
                    || !valid_vector(vector)
                    || vector.last().is_some_and(|entry| entry.lsn > lsn)
                    || *earliest_pending != self.pending.values().map(|&(begin, _)| begin).min()
                {
                    return Err(Error::InvalidInput("invalid V2 checkpoint snapshot"));
                }
            }
            EndCheckpoint {
                begin,
                stable,
                head,
            } => {
                if self.preparing.map(|p| p.0) != Some(*begin)
                    || self.ended.is_some()
                    || self.head != Some(*head)
                    || !(0..=lsn).contains(stable)
                {
                    return Err(Error::InvalidInput("invalid V2 EndCheckpoint"));
                }
            }
            CompleteCheckpoint(head) if self.head != Some(*head) || self.ended.is_none() => {
                return Err(Error::InvalidInput("invalid V2 CompleteCheckpoint"));
            }
            TruncateHead { head, .. }
                if self.indices.get(&head.position) != Some(head)
                    || self.head.is_none_or(|old| head.position <= old.position)
                    || self.completed.is_none_or(|anchor| head.position >= anchor) =>
            {
                return Err(Error::InvalidInput("invalid V2 truncation anchor"));
            }
            _ => {}
        }
        Ok((layout, lsn, parent))
    }

    fn encode(&self, data: RecordData) -> Result<(PhysicalRecord, Vec<u8>)> {
        let (layout, lsn, parent) = self.plan(&data)?;
        let bytes = codec::frame(layout.sections(lsn, &data, parent)?)?;
        let next_position = layout
            .position
            .checked_add(bytes.len() as u64)
            .ok_or_else(invalid)?;
        let record = PhysicalRecord {
            position: layout.position,
            next_position,
            psn: layout.psn,
            lsn,
            previous_physical: layout.previous,
            linked_physical: layout.linked,
            parent,
            data,
        };
        Ok((record, bytes))
    }

    fn advance_layout(&mut self, record: &PhysicalRecord) {
        use RecordData::*;
        self.lsn = record.lsn;
        self.layout.position = record.next_position;
        self.layout.psn = record.psn;
        if !record.data.is_logical() {
            self.layout.previous = Some(record.position);
        }
        if matches!(
            record.data,
            EndCheckpoint { .. } | CompleteCheckpoint(_) | TruncateHead { .. }
        ) {
            self.layout.linked = Some(record.position);
        }
    }

    fn advance(&mut self, record: &PhysicalRecord) {
        use RecordData::*;
        let position = record.position;
        self.advance_layout(record);
        match &record.data {
            Begin {
                transaction_id,
                single: false,
                ..
            } => {
                self.pending.insert(*transaction_id, (position, position));
            }
            Operation { transaction_id, .. } => {
                self.pending.get_mut(transaction_id).unwrap().1 = position
            }
            End { transaction_id, .. } => {
                self.pending.remove(transaction_id);
            }
            Indexing(epoch) => {
                let index = LogHead {
                    position,
                    lsn: record.lsn,
                    psn: record.psn,
                    epoch: *epoch,
                };
                self.indices.insert(position, index);
                self.head.get_or_insert(index);
            }
            BeginCheckpoint {
                earliest_pending, ..
            } => {
                self.preparing = Some((position, earliest_pending.unwrap_or(position)));
            }
            EndCheckpoint { .. } => {
                self.ended = self.preparing.take().map(|p| p.1);
            }
            CompleteCheckpoint(_) => {
                self.completed = self.ended.take();
            }
            TruncateHead { head, .. } => {
                self.head = Some(*head);
                self.indices.retain(|&p, _| p >= head.position);
            }
            Information(InformationEvent::Recovered) => self.preparing = None,
            Information(InformationEvent::RemovingState) => self.removing = true,
            _ => {}
        }
    }
}

impl RecordData {
    pub(crate) fn is_logical(&self) -> bool {
        matches!(
            self,
            Self::Begin { .. }
                | Self::Operation { .. }
                | Self::End { .. }
                | Self::Barrier(_)
                | Self::UpdateEpoch { .. }
        )
    }
}

/// Ordered, blocking physical writer. Dropping does not flush. An I/O
/// failure after admission fences the writer and reports an uncertain outcome.
pub struct PhysicalLogWriter<'a> {
    stream: LogicalLogWriter<'a>,
    state: State,
    failed: bool,
}

impl<'a> PhysicalLogWriter<'a> {
    /// Create a fresh logical stream and mark the initial checkpoint and
    /// Recovered event using the native LogManager bootstrap sequence.
    pub fn create(container: &'a mut RvdWriter, id: Uuid) -> Result<Self> {
        let mut writer = Self::bootstrap(container, id)?;
        writer.append(RecordData::Information(InformationEvent::Recovered))?;
        writer.flush()?;
        Ok(writer)
    }

    pub(crate) fn bootstrap(container: &'a mut RvdWriter, id: Uuid) -> Result<Self> {
        let mut writer = Self {
            stream: container.create_logical_stream(id)?,
            state: State::default(),
            failed: false,
        };
        let epoch = Epoch {
            data_loss_number: 0,
            configuration_number: 0,
        };
        writer.append(RecordData::Indexing(epoch))?;
        let head = writer.head();
        writer.append(RecordData::UpdateEpoch {
            epoch,
            primary_replica_id: 0,
            timestamp_ticks: 0,
        })?;
        let begin = writer
            .append(RecordData::BeginCheckpoint {
                vector: zero_vector(),
                earliest_pending: None,
                epoch,
                periodic_times: (
                    identity::native_system_time()?,
                    identity::native_system_time()?,
                ),
            })?
            .position;
        writer.append(RecordData::Barrier(0))?;
        writer.append(RecordData::EndCheckpoint {
            head,
            begin,
            stable: 0,
        })?;
        writer.append(RecordData::CompleteCheckpoint(head))?;
        writer.flush()?;
        Ok(writer)
    }

    fn create_copy(container: &'a mut RvdWriter, id: Uuid, epoch: Epoch, lsn: i64) -> Result<Self> {
        let mut state = State::default();
        state.set_start(epoch, lsn)?;
        let mut writer = Self {
            stream: container.create_logical_stream(id)?,
            state,
            failed: false,
        };
        writer.append(RecordData::Indexing(epoch))?;
        writer.flush()?;
        Ok(writer)
    }

    /// Continue an intact, marked V2 history under the existing exclusive lock.
    /// This reconstructs frame links, not provider or replica state.
    pub fn resume(container: &'a mut RvdWriter, id: Uuid) -> Result<Self> {
        let reader = PhysicalLogReader::new(container.recovered_logical_stream(id)?);
        let state = State::recover(&reader)?;
        if state.removing {
            return Err(Error::Closed);
        }
        Ok(Self {
            stream: container.resume_logical_stream(id)?,
            state,
            failed: false,
        })
    }

    /// Current indexing record named by checkpoint head sections.
    pub fn head(&self) -> LogHead {
        self.state.head.expect("bootstrapped V2 log")
    }

    /// Exclusive byte position of the last successful marked flush.
    pub fn flushed_position(&self) -> u64 {
        self.stream.marked_position()
    }

    /// Assign a PSN, logical sequence number and backward references, then
    /// buffer one frame. Success does not imply durability or replication.
    pub fn append(&mut self, data: RecordData) -> Result<PhysicalRecord> {
        if self.failed {
            return Err(Error::Closed);
        }
        let (record, bytes) = self.state.encode(data)?;
        if let Err(error) = self.stream.append(&bytes) {
            self.failed = true;
            return Err(Error::from(error).uncertain());
        }
        debug_assert_eq!(record.next_position, self.stream.write_position());
        self.state.advance(&record);
        Ok(record)
    }

    /// Mark the whole buffered batch and return its exclusive byte boundary.
    pub fn flush(&mut self) -> Result<u64> {
        if self.failed {
            return Err(Error::Closed);
        }
        if let Err(error) = self.stream.flush_with_marker() {
            self.failed = true;
            return Err(Error::from(error).uncertain());
        }
        Ok(self.flushed_position())
    }
}
