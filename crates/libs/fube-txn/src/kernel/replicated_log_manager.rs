// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF ReplicatedLogManager.cpp:220-249,588-686,731-913. V1 assigns LSNs
//! outside the ordering lock. The transaction map sees admitted records, but
//! the physical writer and dispatcher see only the contiguous prefix.

use super::{
    copy_codec::{epoch_key, CopyMetadata},
    log_manager::{DurableLog, Flush, LogManager},
    logging_replicator::{Activity, LoggingReplicator, ProcessingRole},
    map::{RecordNode, TransactionMap},
    memory_log::{MemoryLog, ProgressEntry},
    operation_processor::FaultState,
    record::{InformationEvent, Record, RecordKind},
    status::Status,
};
use crate::{Epoch, Error, Result, SequenceNumber};
use std::{
    collections::BTreeMap,
    sync::{atomic::Ordering, Arc, Mutex},
};
use tokio::sync::Notify;

struct LogState {
    tail: SequenceNumber,
    epoch: Epoch,
    epoch_lsn: SequenceNumber,
    queue: BTreeMap<SequenceNumber, Arc<Activity>>,
}

impl LogState {
    fn new(tail: SequenceNumber, epoch: Epoch, epoch_lsn: SequenceNumber) -> Self {
        Self {
            tail,
            epoch,
            epoch_lsn,
            queue: BTreeMap::new(),
        }
    }
}

pub(super) struct ReplicatedLogManager {
    state: Mutex<LogState>,
    pub(super) inner: LogManager,
    changed: Notify,
}

impl ReplicatedLogManager {
    pub(super) fn new(tail: SequenceNumber) -> Self {
        let epoch = Epoch {
            data_loss_number: 0,
            configuration_number: 0,
        };
        Self {
            state: Mutex::new(LogState::new(tail, epoch, 0)),
            inner: LogManager::default(),
            changed: Notify::new(),
        }
    }

    pub(super) fn restore_progress(&self, tail: i64, vector: &[ProgressEntry]) {
        let mut state = self.state.lock().unwrap();
        let last = vector.last().expect("validated V2 progress vector");
        *state = LogState::new(tail, last.epoch, last.lsn);
    }

    pub(super) fn validate_tail_cut(&self, target: i64) -> Result<()> {
        let log = self.state.lock().unwrap();
        if !log.queue.is_empty() || target >= log.tail {
            return Err(Status::InvalidOperation.error());
        }
        self.inner.validate_tail_cut(log.tail, target)
    }

    pub(super) fn install_durable(&self, storage: DurableLog) {
        let state = self.state.lock().unwrap();
        self.inner.install_durable(storage, state.tail);
    }

    pub(super) fn tail(&self) -> SequenceNumber {
        self.state.lock().unwrap().tail
    }

    pub(super) fn epoch(&self) -> Epoch {
        self.state.lock().unwrap().epoch
    }

    pub(super) fn validate_recovered_primary(&self) -> Result<()> {
        // BecomePrimaryAsync does not support retaining Primary across a restart
        // when progress after the last epoch still needs an UpdateEpoch barrier.
        let log = self.state.lock().unwrap();
        if log.tail > log.epoch_lsn {
            return Err(Status::InvalidOperation.error());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn queued_lsns(&self) -> Vec<SequenceNumber> {
        self.state.lock().unwrap().queue.keys().copied().collect()
    }

    pub(super) async fn processing_drained(&self) {
        let records = {
            let log = self.state.lock().unwrap();
            let mut records = self.inner.records();
            records.extend(log.queue.values().cloned());
            records
        };
        for activity in records {
            if !matches!(
                activity.node.record().kind,
                RecordKind::BeginCheckpoint | RecordKind::Information(_)
            ) {
                let _ = activity.processing.wait().await;
            }
        }
    }

    // Called after the V1 admission/publication owners have drained. A
    // requested epoch boundary is not evidence of another pending record.
    pub(super) async fn wait_for_ordering(&self) {
        loop {
            let changed = self.changed.notified();
            if self.state.lock().unwrap().queue.is_empty() {
                return;
            }
            changed.await;
        }
    }

    pub(super) fn reset_copy(&self, metadata: &CopyMetadata) -> Result<()> {
        let mut log = self.state.lock().unwrap();
        if let Some(previous) = self.inner.memory() {
            let mut memory = previous.lock().unwrap().new_copy_log()?;
            memory.indexing(metadata.starting, metadata.starting_epoch)?;
            memory.tail_lsn = metadata.starting;
            memory.vector = metadata.vector.clone();
            memory.flush();
            self.inner.install_memory(memory);
        }
        *log = LogState::new(
            metadata.starting,
            metadata.starting_epoch,
            metadata.starting,
        );
        Ok(())
    }

    pub(super) fn index_if_needed(&self, interval: u64) -> Result<()> {
        let log = self.state.lock().unwrap();
        let memory = self
            .inner
            .memory()
            .ok_or_else(|| Status::ObjectClosed.error())?;
        let mut memory = memory.lock().unwrap();
        if memory
            .latest_index()
            .is_none_or(|p| memory.tail_position - p >= interval)
        {
            memory.indexing(log.tail, log.epoch)?;
            memory.flush();
        }
        Ok(())
    }

    pub(super) fn physical_truncate(&self, position: u64) -> Result<bool> {
        let _order = self.state.lock().unwrap();
        self.inner.physical_truncate(position)
    }

    fn insert_physical(&self, map: &TransactionMap, activity: &Arc<Activity>) -> Result<()> {
        map.admit(activity.node.clone())?;
        self.inner.insert_buffered_record(activity.clone());
        Ok(())
    }

    pub(super) fn insert_checkpoint<T>(
        &self,
        map: &TransactionMap,
        create: impl FnOnce(i64) -> Result<Option<(Arc<Activity>, T)>>,
    ) -> Result<Option<(Arc<Activity>, T)>> {
        let log = self.state.lock().unwrap();
        let Some((activity, result)) = create(log.tail)? else {
            return Ok(None);
        };
        self.insert_physical(map, &activity)?;
        Ok(Some((activity, result)))
    }

    pub(super) fn information(
        &self,
        map: &TransactionMap,
        role: ProcessingRole,
        event: InformationEvent,
    ) -> Result<Arc<Activity>> {
        let log = self.state.lock().unwrap();
        let node = RecordNode::new(
            Record {
                lsn: log.tail,
                kind: RecordKind::Information(event),
            },
            None,
            None,
        )?;
        let activity = Activity::new(node, role == ProcessingRole::Primary);
        self.inner.information(event, &activity)?;
        self.insert_physical(map, &activity)?;
        Ok(activity)
    }

    pub(super) fn append(
        &self,
        activity: Arc<Activity>,
        map: &TransactionMap,
        faults: &FaultState,
        checkpoint_on_barrier: impl Fn(i64) -> Result<Option<Arc<Activity>>>,
    ) -> Result<()> {
        let mut log = self.state.lock().unwrap();
        let epoch = matches!(activity.node.record().kind, RecordKind::UpdateEpoch { .. });
        let lsn = activity.node.lsn();
        if (epoch && lsn != log.tail) || (!epoch && lsn <= log.tail) || log.queue.contains_key(&lsn)
        {
            return Err(Error::InvalidInput("invalid native ordered append LSN"));
        }
        activity.node.set_epoch(log.epoch);
        map.admit(activity.node.clone())?;
        if !epoch && log.tail.checked_add(1) != Some(lsn) {
            log.queue.insert(lsn, activity);
            return Ok(());
        }

        let mut errors = Vec::new();
        let mut next = Some(activity);
        while let Some(record) = next {
            log.tail = record.node.lsn();
            if self.inner.insert_logical(record) && !faults.is_closing() {
                if let Err(error) = self.buffer_checkpoint(log.tail, map, &checkpoint_on_barrier) {
                    errors.push(error);
                }
            }
            next = log
                .tail
                .checked_add(1)
                .and_then(|lsn| log.queue.remove(&lsn));
        }
        drop(log);
        self.changed.notify_waiters();
        for error in errors {
            faults.report_checkpoint_fault(error);
        }
        Ok(())
    }

    fn buffer_checkpoint(
        &self,
        tail: i64,
        map: &TransactionMap,
        checkpoint_on_barrier: impl Fn(i64) -> Result<Option<Arc<Activity>>>,
    ) -> Result<()> {
        if let Some(begin) = checkpoint_on_barrier(tail)? {
            self.insert_physical(map, &begin)?;
            begin.replication.complete(Ok(()));
        }
        Ok(())
    }

    pub(super) fn update_epoch(
        &self,
        map: &TransactionMap,
        role: ProcessingRole,
        epoch: Epoch,
        previous_lsn: i64,
        replica_id: i64,
        ticks: i64,
    ) -> Result<Option<Arc<Activity>>> {
        let mut log = self.state.lock().unwrap();
        if role == ProcessingRole::Primary && !log.queue.is_empty() {
            return Err(Error::InvalidInput(
                "use owned UpdateEpoch ordering wait for admitted gaps",
            ));
        }
        if epoch_key(epoch) < epoch_key(log.epoch) || previous_lsn < log.epoch_lsn {
            return Err(Error::InvalidInput("nonmonotonic progress-vector seam"));
        }
        if epoch == log.epoch {
            return Ok(None);
        }
        if previous_lsn != log.tail {
            return Err(if role == ProcessingRole::Secondary {
                Status::InvalidOperation.error()
            } else {
                Error::InvalidInput("native epoch/tail invariant")
            });
        }
        let node = RecordNode::new(
            Record {
                lsn: previous_lsn,
                kind: RecordKind::UpdateEpoch {
                    epoch,
                    primary_replica_id: replica_id,
                    timestamp_ticks: ticks,
                },
            },
            None,
            None,
        )?;
        let activity = Activity::new(node, role == ProcessingRole::Primary);
        // A local epoch is not an assigned V1 operation. Reject pressure
        // before publishing any part of the marker or progress vector.
        let memory = self.inner.memory();
        let mut memory = memory.as_ref().map(|memory| memory.lock().unwrap());
        if let Some(memory) = memory.as_mut() {
            Self::reserve_epoch(memory)?;
            activity
                .node
                .retain_memory(memory.reserve(activity.node.record())?);
            memory.preflight_logical(&activity.node)?;
        }
        map.admit(activity.node.clone())?;
        if let Some(memory) = memory.as_mut() {
            activity
                .node
                .physical_position
                .store(memory.tail_position, Ordering::Release);
            memory.append_logical(activity.node.clone())?;
            memory.vector.push(ProgressEntry {
                epoch,
                lsn: previous_lsn,
                primary: replica_id,
                ticks,
            });
        }
        drop(memory);
        self.inner.insert_buffered_record(activity.clone());
        log.epoch = epoch;
        log.epoch_lsn = previous_lsn;
        Ok(Some(activity))
    }

    fn reserve_epoch(memory: &mut MemoryLog) -> Result<()> {
        if memory.vector.len() >= 128 {
            return Err(Status::InsufficientResources.error());
        }
        memory
            .vector
            .try_reserve(1)
            .map_err(|_| Status::InsufficientResources.error())
    }

    pub(super) fn replay_copied_epoch(
        &self,
        map: &TransactionMap,
        covered_prefix: i64,
        record: Record,
    ) -> Result<Option<Arc<Activity>>> {
        let RecordKind::UpdateEpoch {
            epoch,
            primary_replica_id,
            timestamp_ticks,
        } = record.kind
        else {
            return Err(Error::InvalidInput("copied epoch requires UpdateEpoch"));
        };
        let mut log = self.state.lock().unwrap();
        if record.lsn != log.tail {
            return Err(Error::InvalidInput(
                "copied epoch must be at secondary tail",
            ));
        }
        let memory = self.inner.memory();
        let mut memory = memory.as_ref().map(|m| m.lock().unwrap());
        let durable = if memory.is_none() {
            self.inner.durable_copy_vector()
        } else {
            None
        };
        let vector = memory.as_ref().map(|m| &m.vector).or(durable.as_ref());
        let last_epoch = vector
            .and_then(|vector| vector.last())
            .map_or(log.epoch, |v| v.epoch);
        let full_prefix = epoch_key(log.epoch) < epoch_key(last_epoch)
            && epoch_key(epoch) <= epoch_key(last_epoch);
        if full_prefix && record.lsn > covered_prefix {
            return Err(Error::InvalidInput("copied PV prefix exceeds checkpoint"));
        }
        let mut insert = None;
        if !full_prefix {
            if let Some(vector) = vector {
                if let Some(existing) = vector.iter().find(|v| v.epoch == epoch) {
                    if existing.lsn != record.lsn {
                        return Err(Error::InvalidInput("copied PV epoch has different LSN"));
                    }
                    return Ok(None);
                }
                let position = vector.partition_point(|v| epoch_key(v.epoch) < epoch_key(epoch));
                if vector[position..].iter().any(|v| v.lsn != record.lsn) {
                    return Err(Error::InvalidInput("copied retry PV LSN differs"));
                }
                if durable.is_some() && vector.len() >= 128 {
                    return Err(Status::InsufficientResources.error());
                }
                if let Some(memory) = memory.as_mut() {
                    Self::reserve_epoch(memory)?;
                    insert = Some(position);
                }
            } else if epoch == log.epoch {
                return Ok(None);
            }
        }
        let node = RecordNode::new(record, None, None)?;
        if let Some(memory) = &memory {
            node.retain_memory(memory.reserve(node.record())?);
        }
        node.set_epoch(log.epoch);
        let activity = Activity::new(node, false);
        map.admit(activity.node.clone())?;
        if let Some(memory) = &mut memory {
            LogManager::write_logical(memory, &activity);
            if let Some(position) = insert {
                memory.vector.insert(
                    position,
                    ProgressEntry {
                        epoch,
                        lsn: activity.node.lsn(),
                        primary: primary_replica_id,
                        ticks: timestamp_ticks,
                    },
                );
            }
        }
        if epoch_key(epoch) > epoch_key(log.epoch) {
            log.epoch = epoch;
        }
        log.epoch_lsn = activity.node.lsn();
        drop(memory);
        self.inner.insert_buffered_record(activity.clone());
        Ok(Some(activity))
    }

    // Map admission, buffer insertion and snapshots share this outer lock.
    // Never wait for the writer's disk receipt while holding it.
    pub(super) fn ordered<T>(&self, operation: impl FnOnce(&LogManager) -> T) -> T {
        let _order = self.state.lock().unwrap();
        operation(&self.inner)
    }

    pub(super) fn flush(&self, manager: &LoggingReplicator, result: Result<()>) -> Flush {
        self.ordered(|inner| inner.flush(manager, result))
    }
}
