// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Standalone PhysicalLogWriter, with byte-position flush receipts.

use super::{
    codec::{self, Layout},
    InformationEvent, LogHead, PhysicalLogReader, PhysicalRecord, RecordData,
};
use crate::{
    kernel::{
        copy_codec::valid_vector,
        identity,
        memory_log::zero_vector,
        native_bytes::{invalid, unsupported},
    },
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
    pending: BTreeMap<i64, (u64, u64)>,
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
            return Err(unsupported(
                "standalone V2 recovery requires untrimmed history",
            ));
        }
        let mut state = Self::default();
        for record in reader.records() {
            let record = record?;
            let (layout, lsn, parent) = state.plan(&record.data)?;
            if record.position != layout.position
                || record.psn != layout.psn
                || record.lsn != lsn
                || record.previous_physical != layout.previous
                || record.linked_physical != layout.linked
                || record.parent != parent
            {
                return Err(invalid());
            }
            state.advance(&record);
        }
        if state.head.is_none() || state.completed.is_none() {
            return Err(Error::InvalidInput("missing V2 bootstrap checkpoint"));
        }
        Ok(state)
    }

    fn plan(&self, data: &RecordData) -> Result<(Layout, i64, Option<u64>)> {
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

    fn advance(&mut self, record: &PhysicalRecord) {
        use RecordData::*;
        let position = record.position;
        self.lsn = record.lsn;
        self.layout.position = record.next_position;
        self.layout.psn = record.psn;
        if !record.data.is_logical() {
            self.layout.previous = Some(position);
        }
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
                self.layout.linked = Some(position);
                self.ended = self.preparing.take().map(|p| p.1);
            }
            CompleteCheckpoint(_) => {
                self.layout.linked = Some(position);
                self.completed = self.ended.take();
            }
            TruncateHead { head, .. } => {
                self.layout.linked = Some(position);
                self.head = Some(*head);
                self.indices.retain(|&p, _| p >= head.position);
            }
            Information(InformationEvent::RemovingState) => self.removing = true,
            _ => {}
        }
    }
}

impl RecordData {
    fn is_logical(&self) -> bool {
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
        writer.append(RecordData::Information(InformationEvent::Recovered))?;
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
        let (layout, lsn, parent) = self.state.plan(&data)?;
        let bytes = codec::frame(layout.sections(lsn, &data, parent)?)?;
        if let Err(error) = self.stream.append(&bytes) {
            self.failed = true;
            return Err(Error::from(error).uncertain());
        }
        let record = PhysicalRecord {
            position: layout.position,
            next_position: self.stream.write_position(),
            psn: layout.psn,
            lsn,
            previous_physical: layout.previous,
            linked_physical: layout.linked,
            parent,
            data,
        };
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
