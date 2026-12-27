// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Standalone PhysicalLogWriter, with byte-position flush receipts.

mod asynchronous;
mod restore;
pub use asynchronous::AsyncPhysicalLogWriter;
pub(crate) use asynchronous::LogReader;

use super::{
    codec::{self, Layout},
    InformationEvent, LogHead, PhysicalLogReader, PhysicalRecord, RecordData, RecoveryInfo,
    DEFAULT_READ_AHEAD,
};
use crate::{
    kernel::{copy_codec::valid_vector, identity, memory_log::zero_vector, native_bytes::invalid},
    Epoch, Error, Result,
};
use fube_log::{LogicalLogWriter, RvdWriter};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Clone, Default)]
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
            return Self::restore(reader, reader.start(), &mut info).map(|(state, _)| state);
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
    ) -> Result<(Self, i64)> {
        Self::restore_at(reader, start, info, reader.end())
    }

    // Validate the entire marked history even when restoring an earlier
    // writer cursor. The suffix may carry the authoritative checkpoint.
    fn restore_at(
        reader: &PhysicalLogReader<'_>,
        start: u64,
        info: &mut RecoveryInfo,
        boundary: u64,
    ) -> Result<(Self, i64)> {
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
        let mut retained = None;
        let mut highest = 0;
        for record in records {
            let record = record?;
            highest = highest.max(record.data.transaction_id().unwrap_or(0).abs());
            if matches!(
                record.data,
                Atomic {
                    redo_only: true,
                    ..
                }
            ) {
                info.last_atomic_redo_lsn = record.lsn;
            }
            if record.position == boundary {
                retained = Some(state.clone());
            }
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
        if boundary != reader.end() {
            state = retained.ok_or_else(invalid)?;
        }
        Ok((state, highest))
    }

    // TruncateTailManager.cpp:82-138,537-789. Stop at the *last* record
    // with the requested LSN, including physical records and UpdateEpoch.
    fn plan_tail_cut(reader: &PhysicalLogReader<'_>, target: i64) -> Result<(Self, u64, Vec<u8>)> {
        use RecordData::*;
        let mut record = reader.read_previous(reader.end())?.ok_or_else(invalid)?;
        if matches!(record.data, Information(InformationEvent::RemovingState)) {
            return Err(Error::Closed);
        }
        let tail = record.lsn;
        if target < 0 || target >= tail {
            return Err(Error::InvalidInput("invalid V2 tail truncation LSN"));
        }
        let mut end_stable = None;
        let mut complete = false;
        while record.lsn > target {
            match record.data {
                Atomic {
                    redo_only: true, ..
                } => {
                    return Err(Error::InvalidInput(
                        "cannot undo a redo-only atomic operation",
                    ));
                }
                UpdateEpoch { .. } if record.lsn != tail => {
                    return Err(Error::InvalidInput("cannot truncate across a V2 epoch"));
                }
                TruncateHead { stable: true, .. } => {
                    return Err(Error::InvalidInput("cannot undo stable V2 head truncation"));
                }
                Barrier(stable) | EndCheckpoint { stable, .. } if stable > target => {
                    return Err(Error::InvalidInput("cannot truncate stable V2 history"));
                }
                EndCheckpoint { stable, .. } => end_stable = Some(stable),
                CompleteCheckpoint(_) => complete = true,
                _ => {}
            }
            record = reader.read_previous(record.position)?.ok_or_else(invalid)?;
        }
        if record.lsn != target {
            return Err(invalid());
        }
        let cut = record.next_position;
        let last = reader.read_previous(reader.end())?.ok_or_else(invalid)?;
        let mut info = reader.discover(last)?;
        if info.complete_checkpoint.is_none() || target < info.checkpoint_lsn {
            return Err(Error::InvalidInput("invalid V2 tail checkpoint boundary"));
        }
        let (mut state, _) = Self::restore_at(reader, reader.start(), &mut info, cut)?;
        if target < info.stable_lsn {
            return Err(Error::InvalidInput("cannot truncate stable V2 history"));
        }
        let head = state.head.ok_or_else(invalid)?;
        if state.indices.get(&head.position) != Some(&head) {
            return Err(Error::InvalidInput(
                "V2 tail cut would restore a reclaimed head",
            ));
        }

        // Re-encode against the retained PSN and links before mutating KTL.
        let mut bytes = Vec::new();
        let mut append = |data| -> Result<()> {
            let (frame, encoded) = state.encode(data)?;
            state.advance(&frame);
            bytes.extend(encoded);
            Ok(())
        };
        if let Some(stable) = end_stable {
            append(EndCheckpoint {
                head,
                begin: info.begin_checkpoint,
                stable,
            })?;
        }
        if complete {
            append(CompleteCheckpoint(head))?;
        }
        append(TruncateTail)?;
        Ok((state, cut, bytes))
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
        let (layout, lsn, parent) = self.plan(&record.data, true)?;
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

    fn plan(&self, data: &RecordData, historical: bool) -> Result<(Layout, i64, Option<u64>)> {
        use RecordData::*;
        let (layout, lsn) = self.sequence(data)?;
        let mut parent = None;
        match data {
            Atomic { transaction_id, .. }
                if *transaction_id >= 0 || *transaction_id == i64::MIN =>
            {
                return Err(Error::InvalidInput("invalid V2 atomic identity"));
            }
            Begin { transaction_id, .. } => {
                if *transaction_id <= 0 || self.pending.contains_key(transaction_id) {
                    return Err(Error::InvalidInput("invalid or duplicate V2 Begin"));
                }
            }
            Operation { transaction_id, .. } | End { transaction_id, .. } => {
                parent = self.pending.get(transaction_id).map(|p| p.1);
                // A restored index can follow the Begin of a chain that
                // ends before the first checkpoint. Live appends never can.
                if parent.is_none()
                    && !(historical
                        && self.head.is_some_and(|h| h.position == 0 && h.lsn > 0)
                        && self.preparing.is_none()
                        && self.ended.is_none()
                        && self.completed.is_none())
                {
                    return Err(Error::InvalidInput("missing V2 transaction Begin"));
                }
            }
            Barrier(stable) if !(0..=self.lsn).contains(stable) => return Err(invalid()),
            Backup(history) => history.validate_marker(lsn)?,
            BeginCheckpoint {
                vector,
                earliest_pending,
                history,
                ..
            } => {
                if *history != super::backup::History::EMPTY {
                    history.validate_marker(lsn)?;
                }
                if self.preparing.is_some()
                    || self.ended.is_some()
                    || *earliest_pending == Some(0)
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
            // LogRecordsMap rebinds old TruncateHead records to the first
            // restored index. They no longer request physical reclamation.
            TruncateHead { head, .. }
                if historical && head.position == 0 && self.head == Some(*head) => {}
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
        self.encode_frame(data, false)
    }

    fn encode_frame(
        &self,
        data: RecordData,
        historical: bool,
    ) -> Result<(PhysicalRecord, Vec<u8>)> {
        let (layout, lsn, parent) = self.plan(&data, historical)?;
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
                // Byte zero is always the index, never a Begin. A missing
                // prefix must close before checkpoint or validation fails.
                self.pending.entry(*transaction_id).or_default().1 = position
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
            Information(InformationEvent::Recovered) | TruncateTail => self.preparing = None,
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
                | Self::Atomic { .. }
                | Self::End { .. }
                | Self::Barrier(_)
                | Self::Backup(_)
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
            stream: container.initialize_logical_stream(id)?,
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
                history: super::backup::History::EMPTY,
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
            stream: container.initialize_logical_stream(id)?,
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
        Self::resume_with_read_ahead(container, id, DEFAULT_READ_AHEAD)
    }

    fn resume_with_read_ahead(
        container: &'a mut RvdWriter,
        id: Uuid,
        read_ahead: usize,
    ) -> Result<Self> {
        let reader =
            PhysicalLogReader::with_read_ahead(container.recovered_logical_stream(id)?, read_ahead);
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

    /// Cut a quiescent, marked log to `target_lsn` and resume it. The caller
    /// must first undo any applied suffix and exclude readers. This storage
    /// operation does not roll back providers or coordinate a live replica.
    /// An uncertain error requires recovery, not retry on the old cursor.
    pub fn truncate_tail(container: &'a mut RvdWriter, id: Uuid, target_lsn: i64) -> Result<Self> {
        Self::prepare_tail_cut(container, id, target_lsn, DEFAULT_READ_AHEAD)?.apply()
    }

    pub(crate) fn prepare_tail_cut(
        container: &'a mut RvdWriter,
        id: Uuid,
        target_lsn: i64,
        read_ahead: usize,
    ) -> Result<TailCut<'a>> {
        let reader =
            PhysicalLogReader::with_read_ahead(container.recovered_logical_stream(id)?, read_ahead);
        let (state, cut, bytes) = State::plan_tail_cut(&reader, target_lsn)?;
        Ok(TailCut {
            container,
            id,
            state,
            cut,
            bytes,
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
        self.append_frame(data, false)
    }

    fn append_frame(&mut self, data: RecordData, historical: bool) -> Result<PhysicalRecord> {
        if self.failed {
            return Err(Error::Closed);
        }
        let (record, bytes) = self.state.encode_frame(data, historical)?;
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

// Keep the verified history exclusively borrowed across provider undo.
pub(crate) struct TailCut<'a> {
    container: &'a mut RvdWriter,
    id: Uuid,
    state: State,
    cut: u64,
    bytes: Vec<u8>,
}

impl<'a> TailCut<'a> {
    pub(crate) fn suffix(&self) -> Result<(PhysicalLogReader<'_>, u64)> {
        let stream = self.container.recovered_logical_stream(self.id)?;
        Ok((PhysicalLogReader::new(stream), self.cut))
    }

    pub(crate) fn apply(self) -> Result<PhysicalLogWriter<'a>> {
        let mut stream = self.container.resume_logical_stream(self.id)?;
        stream
            .truncate_tail(self.cut)
            .and_then(|()| stream.append(&self.bytes))
            .and_then(|()| stream.flush_with_marker())
            .map_err(|error| Error::from(error).uncertain())?;
        if stream.marked_position() != self.state.layout.position {
            return Err(Error::InvalidInput("invalid V2 tail truncation marker").uncertain());
        }
        Ok(PhysicalLogWriter {
            stream,
            state: self.state,
            failed: false,
        })
    }
}
