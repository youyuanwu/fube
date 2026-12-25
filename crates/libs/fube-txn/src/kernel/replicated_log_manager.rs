// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF ReplicatedLogManager.cpp:220-249,588-686,731-913. V1 assigns LSNs
//! outside the ordering lock. The transaction map sees admitted records, but
//! the physical writer and dispatcher see only the contiguous prefix.

mod durable;

use super::{
    checkpoint::{CheckpointActivity, PhysicalRecord},
    copy_codec::{epoch_key, CopyMetadata},
    log_truncation_manager::LogTruncationManager,
    map::{RecordNode, TransactionMap},
    memory_log::{MemoryLog, ProgressEntry},
    operation_processor::FaultState,
    processor::{Activity, KernelManager, ProcessingRole},
    record::{InformationEvent, Record, RecordKind},
    registry::{DurableRegistry, Registry},
    status::Status,
    version::Completion,
};
use crate::{
    storage::{AsyncPhysicalLogWriter, StateManagerCheckpoint},
    Cancellation, Epoch, Error, Result, SequenceNumber,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{atomic::Ordering, Arc, Mutex},
};
use tokio::sync::Notify;

pub(super) enum Flush {
    Idle,
    Dispatch,
    Drain,
}

pub(super) struct DurableLog {
    pub(super) writer: AsyncPhysicalLogWriter,
    pub(super) registry: Arc<Registry>,
    pub(super) files: StateManagerCheckpoint,
    pub(super) policy: LogTruncationManager,
    pub(super) vector: Vec<ProgressEntry>,
    pub(super) pending_head: Option<(i64, u64)>,
}

struct Frame {
    after: usize,
    kind: PhysicalRecord,
    begin: u64,
    stable: i64,
    completion: Completion<()>,
}

struct Durable {
    writer: Option<AsyncPhysicalLogWriter>,
    running: bool,
    requested: usize,
    flushed_lsn: i64,
    policy: LogTruncationManager,
    registry: Arc<DurableRegistry>,
    last_begin: u64,
    vector: Vec<ProgressEntry>,
    pending_head: Option<(i64, u64)>,
    checkpoint: Option<Arc<CheckpointActivity>>,
    cancel: Cancellation,
    frame: Option<Frame>,
}

struct LogState {
    tail: SequenceNumber,
    epoch: Epoch,
    epoch_lsn: SequenceNumber,
    ordered: Vec<Arc<Activity>>,
    queue: BTreeMap<SequenceNumber, Arc<Activity>>,
    flushed: usize,
    durable: Option<Box<Durable>>,
}

impl LogState {
    fn new(tail: SequenceNumber, epoch: Epoch, epoch_lsn: SequenceNumber) -> Self {
        Self {
            tail,
            epoch,
            epoch_lsn,
            ordered: Vec::new(),
            queue: BTreeMap::new(),
            flushed: 0,
            durable: None,
        }
    }

    fn insert_physical(&mut self, map: &TransactionMap, activity: &Arc<Activity>) -> Result<()> {
        map.admit(activity.node.clone())?;
        self.ordered.push(activity.clone());
        Ok(())
    }

    fn release_before(&mut self, memory: &MemoryLog, physical_head: u64) {
        let retained: BTreeSet<_> = memory
            .entries
            .iter()
            .filter_map(|entry| entry.logical.as_ref().map(Arc::as_ptr))
            .collect();
        let old_flushed = self.flushed;
        let mut index = 0;
        self.ordered.retain(|activity| {
            let keep = index >= old_flushed
                || !activity.flush.is_completed()
                || !activity.processing.is_completed()
                || (matches!(
                    activity.node.record().kind,
                    RecordKind::BeginCheckpoint | RecordKind::Information(_)
                ) && activity.physical_position.load(Ordering::Acquire) >= physical_head)
                || retained.contains(&Arc::as_ptr(&activity.node));
            index += 1;
            keep
        });
        self.flushed -= index - self.ordered.len();
    }
}

pub(super) struct ReplicatedLogManager {
    state: Mutex<LogState>,
    memory: Mutex<Option<Arc<Mutex<MemoryLog>>>>,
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
            memory: Mutex::new(None),
            changed: Notify::new(),
        }
    }

    pub(super) fn install_durable(&self, storage: DurableLog) {
        let mut state = self.state.lock().unwrap();
        let last = storage.vector.last().expect("validated V2 progress vector");
        state.epoch = last.epoch;
        state.epoch_lsn = last.lsn;
        let last_begin = storage.files.begin_position();
        let registry = Arc::new(DurableRegistry {
            files: Mutex::new(storage.files),
            marked: Mutex::new(None),
        });
        assert!(
            storage.registry.durable.set(registry.clone()).is_ok(),
            "registry already bound"
        );
        state.durable = Some(Box::new(Durable {
            writer: Some(storage.writer),
            running: false,
            requested: state.flushed,
            flushed_lsn: state.tail,
            registry,
            policy: storage.policy,
            last_begin,
            vector: storage.vector,
            pending_head: storage.pending_head,
            checkpoint: None,
            cancel: Cancellation::default(),
            frame: None,
        }));
    }

    pub(super) fn tail(&self) -> SequenceNumber {
        self.state.lock().unwrap().tail
    }

    pub(super) fn epoch(&self) -> Epoch {
        self.state.lock().unwrap().epoch
    }

    #[cfg(test)]
    pub(super) fn records(&self) -> Vec<Arc<Activity>> {
        self.state.lock().unwrap().ordered.clone()
    }

    #[cfg(test)]
    pub(super) fn queued_lsns(&self) -> Vec<SequenceNumber> {
        self.state.lock().unwrap().queue.keys().copied().collect()
    }

    pub(super) async fn processing_drained(&self) {
        let records = {
            let log = self.state.lock().unwrap();
            log.ordered
                .iter()
                .chain(log.queue.values())
                .cloned()
                .collect::<Vec<_>>()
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

    pub(super) fn memory(&self) -> Option<Arc<Mutex<MemoryLog>>> {
        self.memory.lock().unwrap().clone()
    }

    pub(super) fn install_memory(&self, memory: MemoryLog) {
        *self.memory.lock().unwrap() = Some(Arc::new(Mutex::new(memory)));
    }

    pub(super) fn reset_copy(&self, metadata: &CopyMetadata, capacity: usize) -> Result<()> {
        let mut memory = MemoryLog::new(capacity)?;
        memory.periodic_times = self
            .memory()
            .ok_or_else(|| Status::ObjectClosed.error())?
            .lock()
            .unwrap()
            .periodic_times;
        memory.indexing(metadata.starting, metadata.starting_epoch)?;
        memory.tail_lsn = metadata.starting;
        memory.vector = metadata.vector.clone();
        memory.flush();
        let mut log = self.state.lock().unwrap();
        *log = LogState::new(
            metadata.starting,
            metadata.starting_epoch,
            metadata.starting,
        );
        self.install_memory(memory);
        Ok(())
    }

    pub(super) fn index_if_needed(&self, interval: u64) -> Result<()> {
        let log = self.state.lock().unwrap();
        let memory = self.memory().ok_or_else(|| Status::ObjectClosed.error())?;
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
        let mut log = self.state.lock().unwrap();
        let memory = self.memory().ok_or_else(|| Status::ObjectClosed.error())?;
        let mut memory = memory.lock().unwrap();
        if !memory.physical_truncate_selected(position)? {
            return Ok(false);
        }
        log.release_before(&memory, position);
        Ok(true)
    }

    pub(super) fn insert_checkpoint<T>(
        &self,
        map: &TransactionMap,
        create: impl FnOnce(i64) -> Result<Option<(Arc<Activity>, T)>>,
    ) -> Result<Option<(Arc<Activity>, T)>> {
        let mut log = self.state.lock().unwrap();
        let Some((activity, result)) = create(log.tail)? else {
            return Ok(None);
        };
        log.insert_physical(map, &activity)?;
        Ok(Some((activity, result)))
    }

    pub(super) fn information(
        &self,
        map: &TransactionMap,
        role: ProcessingRole,
        event: InformationEvent,
    ) -> Result<Arc<Activity>> {
        let mut log = self.state.lock().unwrap();
        if matches!(
            event,
            InformationEvent::Closed | InformationEvent::RemovingState
        ) {
            if let Some(disk) = log.durable.as_ref() {
                if let Some(checkpoint) = &disk.checkpoint {
                    // A final boundary can retire an unstable prepare. Once
                    // Perform owns the snapshot, publication must finish first.
                    if checkpoint.abort_if_ready() {
                        disk.cancel.cancel();
                    } else if !checkpoint.finished.is_completed() {
                        return Err(Status::InvalidOperation.error());
                    }
                }
            }
        }
        let node = RecordNode::new(
            Record {
                lsn: log.tail,
                kind: RecordKind::Information(event),
            },
            None,
            None,
        )?;
        let activity = Activity::new(node, role == ProcessingRole::Primary);
        if let Some(memory) = self.memory() {
            let mut memory = memory.lock().unwrap();
            activity
                .physical_position
                .store(memory.tail_position, Ordering::Release);
            memory.information(event)?;
            memory.flush();
        }
        log.insert_physical(map, &activity)?;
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
        let memory = self.memory();
        let mut next = Some(activity);
        while let Some(record) = next {
            log.tail = record.node.lsn();
            let barrier = matches!(record.node.record().kind, RecordKind::Barrier { .. });
            if let Some(memory) = &memory {
                Self::write_logical(&mut memory.lock().unwrap(), &record);
            }
            let checkpoint =
                barrier && record.io_error.lock().unwrap().is_none() && !faults.is_closing();
            log.ordered.push(record);
            if checkpoint {
                if let Err(error) = Self::buffer_checkpoint(&mut log, map, &checkpoint_on_barrier) {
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

    // The lower has already assigned this LSN. A writer failure must flow
    // through flush and processing, never back out as rejected admission.
    fn write_logical(memory: &mut MemoryLog, activity: &Activity) {
        if let Err(error) = memory.append_logical(activity.node.clone()) {
            memory.fail_writer(error.clone());
            *activity.io_error.lock().unwrap() = Some(error);
        }
    }

    fn buffer_checkpoint(
        log: &mut LogState,
        map: &TransactionMap,
        checkpoint_on_barrier: impl Fn(i64) -> Result<Option<Arc<Activity>>>,
    ) -> Result<()> {
        if let Some(begin) = checkpoint_on_barrier(log.tail)? {
            log.insert_physical(map, &begin)?;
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
        let memory = self.memory();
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
            memory.append_logical(activity.node.clone())?;
            memory.vector.push(ProgressEntry {
                epoch,
                lsn: previous_lsn,
                primary: replica_id,
                ticks,
            });
            memory.flush();
        }
        log.ordered.push(activity.clone());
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
        let memory = self.memory();
        let mut memory = memory.as_ref().map(|m| m.lock().unwrap());
        let last_epoch = memory
            .as_ref()
            .and_then(|m| m.vector.last())
            .map_or(log.epoch, |v| v.epoch);
        let full_prefix = epoch_key(log.epoch) < epoch_key(last_epoch)
            && epoch_key(epoch) <= epoch_key(last_epoch);
        if full_prefix && record.lsn > covered_prefix {
            return Err(Error::InvalidInput("copied PV prefix exceeds checkpoint"));
        }
        let mut insert = None;
        if !full_prefix {
            if let Some(memory) = memory.as_mut() {
                if let Some(existing) = memory.vector.iter().find(|v| v.epoch == epoch) {
                    if existing.lsn != record.lsn {
                        return Err(Error::InvalidInput("copied PV epoch has different LSN"));
                    }
                    return Ok(None);
                }
                let position = memory
                    .vector
                    .partition_point(|v| epoch_key(v.epoch) < epoch_key(epoch));
                if memory.vector[position..]
                    .iter()
                    .any(|v| v.lsn != record.lsn)
                {
                    return Err(Error::InvalidInput("copied retry PV LSN differs"));
                }
                Self::reserve_epoch(memory)?;
                insert = Some(position);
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
            Self::write_logical(memory, &activity);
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
        log.ordered.push(activity.clone());
        Ok(Some(activity))
    }

    pub(super) async fn wait_flushed(&self, upto: i64, faults: &FaultState) -> Result<()> {
        loop {
            let changed = self.changed.notified();
            if let Some(error) = faults.log_error() {
                return Err(error);
            }
            let flushed = if let Some(memory) = self.memory() {
                memory.lock().unwrap().flushed_lsn >= upto
            } else {
                let log = self.state.lock().unwrap();
                log.durable.as_ref().is_some_and(|d| d.flushed_lsn >= upto)
            };
            if flushed {
                return Ok(());
            }
            changed.await;
        }
    }

    // Keep extraction and enqueue under the same ordering lock: a racing
    // barrier must not reach dispatch before the prefix it releases.
    pub(super) fn flush(&self, manager: &KernelManager, result: Result<()>) -> Flush {
        let mut log = self.state.lock().unwrap();
        if log.durable.is_some() {
            return log.request_durable_flush(result);
        }
        let batch = log.ordered[log.flushed..].to_vec();
        let failed = manager
            .faults
            .log_error()
            .or_else(|| result.err())
            .or_else(|| {
                batch
                    .iter()
                    .find_map(|a| a.io_error.lock().unwrap().clone())
            });
        if let Some(memory) = self.memory() {
            let mut memory = memory.lock().unwrap();
            if let Some(error) = &failed {
                memory.fail_writer(error.clone());
            } else {
                memory.flush();
            }
        }
        log.flushed = log.ordered.len();
        let launch = manager.enqueue_flushed(batch, failed.map_or(Ok(()), Err));
        drop(log);
        self.changed.notify_waiters();
        if launch {
            Flush::Dispatch
        } else {
            Flush::Idle
        }
    }
}
