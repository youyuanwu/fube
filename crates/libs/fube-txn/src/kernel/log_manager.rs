// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF LogManager.h:151-189 and PhysicalLogWriter.cpp:349-496,558-823.
//! The caller serializes insertion and flush requests with LSN ordering.
//! Only a completed prefix can enter dispatch, even when another flush
//! is requested while the writer is outside the lock performing I/O.

mod durable;
mod files;
mod log_records;
pub(super) use files::LogFiles;
pub(super) use log_records::LogRecords;

use super::{
    checkpoint::PhysicalRecord,
    checkpoint_manager::CheckpointManager,
    copy_codec::{find_copy_mode, CopyContext, CopyMode},
    logging_replicator::{Activity, LoggingReplicator},
    memory_log::{Checkpoint, MemoryLog, ProgressEntry, MAX_READERS},
    operation_processor::FaultState,
    record::{InformationEvent, RecordKind},
    state_manager::{CheckpointStorage, StateManager},
    status::Status,
    version::Completion,
};
use crate::{
    storage::{
        AsyncPhysicalLogWriter, CheckpointFiles, LogHead, LogReader, ReadWindow,
        StateManagerCheckpoint,
    },
    Error, Result,
};
use std::sync::{atomic::Ordering, Arc, Mutex, Weak};
use tokio::sync::Notify;

pub(super) enum Flush {
    Idle,
    Dispatch,
    Drain,
}

pub(super) struct DurableLog {
    pub(super) writer: AsyncPhysicalLogWriter,
    pub(super) completed: Checkpoint,
    pub(super) state_manager: Arc<StateManager>,
    pub(super) files: StateManagerCheckpoint,
    pub(super) checkpoints: Arc<CheckpointManager>,
    pub(super) vector: Vec<ProgressEntry>,
    pub(super) last_atomic_redo_lsn: i64,
    pub(super) pending_head: Option<(i64, u64)>,
}

// Keep both exclusive locks from the terminal marker through DeleteLog.
pub(super) struct PendingRemoval {
    pub(super) container: fube_log::RvdWriter,
    pub(super) files: Option<CheckpointFiles>,
}

struct Frame {
    after: usize,
    requested: bool,
    kind: PhysicalRecord,
    begin: u64,
    stable: i64,
    completion: Completion<()>,
}

struct KLogManager {
    writer: Option<AsyncPhysicalLogWriter>,
    running: bool,
    checkpoints: Arc<CheckpointManager>,
    registry: Arc<CheckpointStorage>,
    completed: Option<Checkpoint>,
    backup_start: Option<u64>,
    copy: Option<CopyLog>,
    preparing: Option<Checkpoint>,
    head: LogHead,
    marked_end: u64,
    buffered_bytes: u64,
    pending_flush_bytes: u64,
    reader: LogReader,
    readers: Vec<Weak<DurableReader>>,
    vector: Vec<ProgressEntry>,
    pending_head: Option<(i64, u64)>,
    frame: Option<Frame>,
}

pub(super) struct LogPressure {
    pub(super) head: u64,
    pub(super) tail: u64,
    pub(super) pending_flush_bytes: u64,
    pub(super) has_checkpoint: bool,
    pub(super) blocked_head: Option<(i64, u64)>,
}

impl KLogManager {
    // The drain can own the writer during capture. Remember the last index
    // strictly before the completed checkpoint's earliest required record.
    fn backup_index(writer: &AsyncPhysicalLogWriter, checkpoint: &Checkpoint) -> Option<u64> {
        writer
            .indices()
            .range(..checkpoint.reader_position)
            .next_back()
            .map(|(&position, _)| position)
    }

    // Start strictly before the shared LSN to include same-LSN UpdateEpoch
    // records. During a flush the worker owns the indices.
    fn index_before_lsn(&self, lsn: i64) -> u64 {
        self.writer
            .as_ref()
            .and_then(|writer| {
                writer
                    .indices()
                    .values()
                    .rev()
                    .find(|index| index.position >= self.head.position && index.lsn < lsn)
            })
            .map_or(self.head.position, |index| index.position)
    }

    fn pin_backup(
        &mut self,
        start: u64,
        starting_lsn: i64,
        changed: Arc<Notify>,
    ) -> Result<Arc<DurableReader>> {
        if self.writer.is_none() && !self.running {
            return Err(Error::Closed);
        }
        self.pin(DurableReader {
            checkpoint: None,
            full_copy_lsn: None,
            start,
            starting_lsn,
            false_progress: false,
            end: self.marked_end,
            reader: self.reader.clone(),
            changed,
        })
    }

    fn pin(&mut self, reader: DurableReader) -> Result<Arc<DurableReader>> {
        self.readers.retain(|pin| pin.strong_count() != 0);
        if self.readers.len() >= MAX_READERS {
            return Err(Status::InsufficientResources.error());
        }
        let reader = Arc::new(reader);
        self.readers.push(Arc::downgrade(&reader));
        Ok(reader)
    }

    fn head_blocked(&self, position: u64) -> bool {
        self.head.position != position
            || self
                .readers
                .iter()
                .filter_map(Weak::upgrade)
                .any(|r| r.start < position)
    }

    fn mark(&mut self, end: u64) {
        self.pending_flush_bytes -= end - self.marked_end;
        self.marked_end = end;
    }
}

struct CopyLog {
    files: LogFiles,
    current: fube_log::RvdWriter,
    checkpoint: i64,
    upto: i64,
}

pub(super) struct DurableReader {
    pub(super) checkpoint: Option<Checkpoint>,
    full_copy_lsn: Option<i64>,
    pub(super) start: u64,
    pub(super) starting_lsn: i64,
    false_progress: bool,
    pub(super) end: u64,
    reader: LogReader,
    changed: Arc<Notify>,
}

impl Drop for DurableReader {
    fn drop(&mut self) {
        self.changed.notify_waiters();
    }
}

impl DurableReader {
    pub(super) fn cached_record(
        &self,
        window: &ReadWindow,
        position: u64,
    ) -> Result<Option<crate::storage::PhysicalRecord>> {
        // A retained window cannot extend the lifetime of a closed writer.
        if self.reader.is_closed() {
            return Err(Error::Closed);
        }
        window.record(position)
    }

    pub(super) async fn read(&self, position: u64) -> Result<ReadWindow> {
        if position < self.start || position >= self.end {
            return Err(Error::InvalidInput("read outside pinned log range"));
        }
        self.reader.read(position, self.end).await
    }
}

impl Writer {
    fn durable_context(&self, replica: i64) -> Result<CopyContext> {
        let disk = self
            .durable
            .as_ref()
            .ok_or_else(|| Status::ObjectClosed.error())?;
        if self.removal.is_some()
            || disk.completed.is_none()
            || (disk.writer.is_none() && !disk.running)
        {
            return Err(Status::ObjectClosed.error());
        }
        Ok(CopyContext {
            replica,
            vector: disk.vector.clone(),
            head_epoch: disk.head.epoch,
            head: disk.head.lsn,
            tail: self.flushed_lsn,
            atomic_redo: self.last_atomic_redo_lsn,
        })
    }
}

#[derive(Default)]
struct Writer {
    ordered: Vec<Arc<Activity>>,
    flushed: usize,
    requested: usize,
    flushed_lsn: i64,
    last_atomic_redo_lsn: i64,
    durable: Option<Box<KLogManager>>,
    removal: Option<Arc<PendingRemoval>>,
}

impl Writer {
    fn release_before(&mut self, position: u64) {
        let old = self.ordered.len();
        self.ordered.retain(|activity| {
            activity.node.physical_position.load(Ordering::Acquire) >= position
                || !activity.flush.is_completed()
                || !activity.processing.is_completed()
        });
        let removed = old - self.ordered.len();
        self.flushed -= removed;
        self.requested -= removed;
        if let Some(disk) = &mut self.durable {
            if let Some(frame) = &mut disk.frame {
                frame.after -= removed;
            }
            disk.pending_head = None;
            disk.checkpoints.head_reclaimed();
        }
    }

    fn publish(&mut self, manager: &LoggingReplicator, count: usize, result: Result<()>) -> bool {
        let end = self.flushed + count;
        assert!(end <= self.requested);
        let batch = self.ordered[self.flushed..end].to_vec();
        self.flushed = end;
        if result.is_ok() {
            if let Some(last) = batch.last() {
                self.flushed_lsn = last.node.lsn();
            }
            if let Some(redo) = batch.iter().rfind(|a| {
                matches!(
                    a.node.record().kind,
                    super::record::RecordKind::Operation {
                        redo_only: true,
                        ..
                    }
                )
            }) {
                self.last_atomic_redo_lsn = redo.node.lsn();
            }
            if let Some(disk) = &mut self.durable {
                disk.observe_epochs(&batch);
            }
        }
        manager.enqueue_flushed(batch, result)
    }
}

#[derive(Default)]
pub(super) struct LogManager {
    state: Mutex<Writer>,
    // Checkpoint and copy callbacks also need the memory reader while the
    // writer is selecting a barrier. Keep reader acquisition independent.
    memory: Mutex<Option<Arc<Mutex<MemoryLog>>>>,
    changed: Arc<Notify>,
}

impl LogManager {
    pub(super) fn pin_full_backup(&self) -> Result<Arc<DurableReader>> {
        let mut log = self.state.lock().unwrap();
        let disk = log
            .durable
            .as_mut()
            .ok_or_else(|| Status::NotImplemented.error())?;
        let checkpoint = disk.completed.as_ref().ok_or(Error::Closed)?;
        let start = disk
            .backup_start
            .ok_or(Error::InvalidInput("missing V2 backup index"))?;
        if start < disk.head.position
            || disk.registry.begin_position()? != checkpoint.begin_position
        {
            return Err(Error::InvalidInput("unavailable V2 backup checkpoint"));
        }
        disk.pin_backup(start, checkpoint.starting_lsn, self.changed.clone())
    }

    pub(super) fn pin_incremental_backup(
        &self,
        previous: crate::BackupVersion,
        across_replicas: bool,
    ) -> Result<(Arc<DurableReader>, Vec<ProgressEntry>)> {
        let mut log = self.state.lock().unwrap();
        let tail = log.flushed_lsn;
        let disk = log.durable.as_mut().ok_or(Error::Closed)?;
        let current = disk.vector.last().ok_or(Error::Closed)?.epoch;
        if tail <= previous.lsn
            || disk.head.lsn >= previous.lsn
            || (current != previous.epoch
                && (!across_replicas
                    || current.data_loss_number != previous.epoch.data_loss_number
                    || !disk
                        .vector
                        .iter()
                        .any(|entry| entry.epoch == previous.epoch)))
        {
            return Err(Status::MissingFullBackup.error());
        }
        let start = disk.index_before_lsn(previous.lsn);
        let reader = disk.pin_backup(start, previous.lsn, self.changed.clone())?;
        Ok((reader, disk.vector.clone()))
    }

    pub(super) fn select_durable_copy(
        &self,
        replica: i64,
        target: &CopyContext,
    ) -> Result<Option<Arc<DurableReader>>> {
        let mut state = self.state.lock().unwrap();
        let mode = find_copy_mode(&state.durable_context(replica)?, target)?;
        let tail = state.flushed_lsn;
        let disk = state.durable.as_mut().unwrap();
        let (start, starting_lsn, checkpoint) = match mode {
            CopyMode::None => return Ok(None),
            CopyMode::Full(_) => {
                let checkpoint = disk.completed.clone().ok_or(Error::Closed)?;
                (
                    checkpoint.reader_position,
                    checkpoint.starting_lsn,
                    Some(checkpoint),
                )
            }
            CopyMode::Partial {
                source,
                target: target_lsn,
            }
            | CopyMode::FalseProgress {
                source,
                target: target_lsn,
            } => {
                let starting = source.min(target_lsn);
                if starting < disk.head.lsn {
                    return Err(Error::InvalidInput("copy start precedes retained history"));
                }
                (disk.index_before_lsn(starting), starting, None)
            }
        };
        // CheckpointManager.cpp:695 and LogManager.cpp:738 use the tail at
        // first pin of a Full range, not the LSN where replay starts.
        let full_copy_lsn = checkpoint.as_ref().map(|_| {
            disk.readers
                .iter()
                .filter_map(Weak::upgrade)
                .filter(|reader| reader.start == start)
                .find_map(|reader| reader.full_copy_lsn)
                .unwrap_or(tail)
        });
        disk.pin(DurableReader {
            checkpoint,
            full_copy_lsn,
            start,
            starting_lsn,
            false_progress: matches!(mode, CopyMode::FalseProgress { .. }),
            end: disk.marked_end,
            reader: disk.reader.clone(),
            changed: self.changed.clone(),
        })
        .map(Some)
    }

    // Called under checkpoint consistency after State Manager publication,
    // before CompleteCheckpoint promotes the new descriptor to a copy source.
    pub(super) fn provider_cleanup_lsn(&self) -> Result<i64> {
        if let Some(memory) = self.memory() {
            return Ok(memory.lock().unwrap().safe_provider_lsn());
        }
        let log = self.state.lock().unwrap();
        let disk = log.durable.as_ref().ok_or(Error::Closed)?;
        let checkpoint = disk.preparing.as_ref().ok_or(Error::Closed)?;
        if disk.registry.begin_position()? != checkpoint.begin_position {
            return Err(Error::InvalidInput(
                "unpublished provider cleanup checkpoint",
            ));
        }
        Ok(disk
            .readers
            .iter()
            .filter_map(Weak::upgrade)
            .filter_map(|reader| reader.full_copy_lsn)
            .fold(checkpoint.earliest_record_lsn(), i64::min))
    }

    pub(super) fn resume_removal(&self, pending: PendingRemoval) {
        self.state.lock().unwrap().removal = Some(Arc::new(pending));
    }

    pub(super) fn pending_removal(&self) -> Option<Arc<PendingRemoval>> {
        self.state.lock().unwrap().removal.clone()
    }

    pub(super) async fn release_containers(&self) -> Result<()> {
        // A normal terminal marker closes the writer in drain_durable. If
        // cleanup runs without one, Drop alone only schedules a background
        // drain and the next Open can race the still-locked container.
        let writer = loop {
            let idle = self.changed.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            {
                let mut log = self.state.lock().unwrap();
                log.removal.take();
                let Some(disk) = &mut log.durable else {
                    return Ok(());
                };
                if !disk.running {
                    disk.copy.take();
                    break disk.writer.take();
                }
            }
            idle.await;
        };
        if let Some(writer) = writer {
            writer.close().await?;
        }
        Ok(())
    }

    pub(super) fn memory(&self) -> Option<Arc<Mutex<MemoryLog>>> {
        self.memory.lock().unwrap().clone()
    }

    pub(super) fn durable_copy_vector(&self) -> Option<Vec<ProgressEntry>> {
        self.state
            .lock()
            .unwrap()
            .durable
            .as_ref()
            .map(|disk| disk.vector.clone())
    }

    pub(super) fn validate_tail_cut(&self, tail: i64, target: i64) -> Result<()> {
        let state = self.state.lock().unwrap();
        let disk = state
            .durable
            .as_ref()
            .ok_or_else(|| Status::InvalidOperation.error())?;
        if state.flushed_lsn != tail
            || target < state.last_atomic_redo_lsn
            || state.ordered.iter().any(|a| !a.processing.is_completed())
            || disk.copy.is_some()
            || disk.preparing.is_some()
            || disk.completed.as_ref().is_none_or(|cp| target < cp.lsn)
        {
            return Err(Status::InvalidOperation.error());
        }
        Ok(())
    }

    pub(super) fn install_truncated(
        &self,
        writer: AsyncPhysicalLogWriter,
        info: &crate::storage::RecoveryInfo,
        pending_head: Option<(i64, u64)>,
    ) -> Result<()> {
        self.install_recovered(writer, info, pending_head, None)
    }

    pub(super) fn install_recovered(
        &self,
        writer: AsyncPhysicalLogWriter,
        info: &crate::storage::RecoveryInfo,
        pending_head: Option<(i64, u64)>,
        restored: Option<Checkpoint>,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let disk = state.durable.as_mut().ok_or(Error::Closed)?;
        if let Some(checkpoint) = restored {
            disk.registry
                .bind_restored_begin(info.begin_checkpoint, info.checkpoint_lsn)?;
            disk.completed = Some(checkpoint);
            disk.preparing = None;
        }
        // The cut may reissue End and Complete, but never changes the
        // completed Begin or its State Manager checkpoint.
        if disk
            .completed
            .as_ref()
            .is_none_or(|cp| cp.begin_position != info.begin_checkpoint)
        {
            return Err(Error::InvalidInput("V2 checkpoint changed during rollback").uncertain());
        }
        disk.head = writer.head();
        disk.backup_start = KLogManager::backup_index(&writer, disk.completed.as_ref().unwrap());
        disk.marked_end = writer.tail_position();
        disk.pending_flush_bytes = 0;
        disk.buffered_bytes = 0;
        disk.reader = writer.reader();
        disk.writer = Some(writer);
        disk.pending_head = pending_head;
        disk.vector = info.vector.clone();
        *state = Writer {
            flushed_lsn: info.tail_lsn,
            last_atomic_redo_lsn: info.last_atomic_redo_lsn,
            durable: state.durable.take(),
            ..Writer::default()
        };
        self.changed.notify_waiters();
        Ok(())
    }

    pub(super) fn check_restore_readers(&self) -> Result<()> {
        let state = self.state.lock().unwrap();
        let disk = state.durable.as_ref().ok_or(Error::Closed)?;
        if disk.copy.is_some() || disk.readers.iter().any(|reader| reader.strong_count() != 0) {
            return Err(Status::InvalidOperation.error());
        }
        Ok(())
    }

    pub(super) fn has_writer(&self) -> bool {
        self.state
            .lock()
            .unwrap()
            .durable
            .as_ref()
            .is_some_and(|disk| disk.running || disk.writer.is_some())
    }

    pub(super) fn pressure(&self, stable: i64) -> Option<LogPressure> {
        if let Some(memory) = self.memory() {
            let log = memory.lock().unwrap();
            return Some(LogPressure {
                head: log.head_identity().0,
                tail: log.tail_position,
                pending_flush_bytes: 0,
                has_checkpoint: log.completed.is_some(),
                blocked_head: None,
            });
        }
        let log = self.state.lock().unwrap();
        let disk = log.durable.as_ref()?;
        Some(LogPressure {
            head: disk.head.position,
            tail: disk.marked_end + disk.pending_flush_bytes + disk.buffered_bytes,
            pending_flush_bytes: disk.pending_flush_bytes,
            has_checkpoint: disk.completed.is_some(),
            // Once eligible, reclamation needs the next write's marker.
            blocked_head: disk
                .pending_head
                .filter(|&(lsn, position)| stable < lsn || disk.head_blocked(position)),
        })
    }

    pub(super) async fn wait_for_head(&self, head: (i64, u64), faults: &FaultState) -> Result<()> {
        self.wait_for_progress(faults, |state| {
            let disk = state.durable.as_ref().unwrap();
            disk.pending_head != Some(head) || !disk.head_blocked(head.1)
        })
        .await
    }

    pub(super) fn install_memory(&self, memory: MemoryLog) {
        let mut state = self.state.lock().unwrap();
        assert!(state.durable.is_none());
        let mut installed = self.memory.lock().unwrap();
        if installed.is_some() {
            // Full copy replaces the previous generation, unlike bootstrap
            // which has already dispatched its initial epoch and barrier.
            *state = Writer::default();
        }
        state.flushed_lsn = memory.flushed_lsn;
        *installed = Some(Arc::new(Mutex::new(memory)));
        self.changed.notify_waiters();
    }

    pub(super) fn install_durable(&self, storage: DurableLog, tail: i64) {
        let mut state = self.state.lock().unwrap();
        assert!(state.durable.is_none() && self.memory().is_none());
        debug_assert_eq!(
            storage.completed.begin_position,
            storage.files.begin_position()
        );
        let registry = storage.state_manager.bind_checkpoint(storage.files);
        state.flushed_lsn = tail;
        state.last_atomic_redo_lsn = storage.last_atomic_redo_lsn;
        state.durable = Some(Box::new(KLogManager {
            head: storage.writer.head(),
            marked_end: storage.writer.tail_position(),
            buffered_bytes: 0,
            pending_flush_bytes: 0,
            reader: storage.writer.reader(),
            readers: Vec::new(),
            backup_start: KLogManager::backup_index(&storage.writer, &storage.completed),
            completed: Some(storage.completed),
            copy: None,
            preparing: None,
            writer: Some(storage.writer),
            running: false,
            registry,
            checkpoints: storage.checkpoints,
            vector: storage.vector,
            pending_head: storage.pending_head,
            frame: None,
        }));
    }

    pub(super) fn records(&self) -> Vec<Arc<Activity>> {
        self.state.lock().unwrap().ordered.clone()
    }

    pub(super) fn tail_flush(&self) -> Option<Completion<()>> {
        self.state
            .lock()
            .unwrap()
            .ordered
            .last()
            .map(|activity| activity.flush.clone())
    }

    pub(super) fn insert_buffered_record(&self, activity: Arc<Activity>) {
        let mut state = self.state.lock().unwrap();
        if let Some(disk) = &mut state.durable {
            disk.buffered_bytes +=
                crate::storage::codec::buffered_size(&activity.node.record().kind);
        }
        state.ordered.push(activity);
        // A copy request can arrive before V1's assigned LSN is published.
        self.changed.notify_waiters();
    }

    pub(super) fn needs_flush(&self, group_commit: bool) -> bool {
        let state = self.state.lock().unwrap();
        let Some(disk) = &state.durable else {
            return true;
        };
        // A gap-closing append may also publish a previously queued barrier.
        // In-flight bytes are not part of the next buffer's threshold.
        (!group_commit && disk.buffered_bytes > disk.checkpoints.policy.max_record_bytes)
            || state.ordered[state.requested..]
                .iter()
                .any(|activity| matches!(activity.node.record().kind, RecordKind::Barrier { .. }))
    }

    pub(super) fn insert_checkpoint(
        &self,
        kind: PhysicalRecord,
        begin: u64,
        stable: i64,
    ) -> Result<Option<Completion<()>>> {
        if let Some(memory) = self.memory() {
            let mut memory = memory.lock().unwrap();
            match kind {
                PhysicalRecord::EndCheckpoint => memory.end_checkpoint()?,
                PhysicalRecord::CompleteCheckpoint => memory.complete_checkpoint()?,
            }
            return Ok(None);
        }
        self.buffer_checkpoint_frame(kind, begin, stable).map(Some)
    }

    pub(super) fn publish_ended_checkpoint(&self) {
        if let Some(memory) = self.memory() {
            let mut memory = memory.lock().unwrap();
            if memory.writer_error().is_none() {
                memory.publish_ended_checkpoint();
            }
        }
    }

    pub(super) fn insert_logical(&self, activity: Arc<Activity>) -> bool {
        // Memory assigns positions on insert. KTL checks the barrier in
        // the drain, when the writer has reached the corresponding bytes.
        let checkpoint = self.memory().is_some_and(|memory| {
            Self::write_logical(&mut memory.lock().unwrap(), &activity);
            matches!(activity.node.record().kind, RecordKind::Barrier { .. })
                && activity.io_error.lock().unwrap().is_none()
        });
        self.insert_buffered_record(activity);
        checkpoint
    }

    // The lower already assigned this LSN. A writer failure is a failed
    // flush of an owned record, not rejected replication admission.
    pub(super) fn write_logical(memory: &mut MemoryLog, activity: &Activity) {
        let position = memory.tail_position;
        match memory.append_logical(activity.node.clone()) {
            Ok(()) => activity
                .node
                .physical_position
                .store(position, Ordering::Release),
            Err(error) => {
                memory.fail_writer(error.clone());
                *activity.io_error.lock().unwrap() = Some(error);
            }
        }
    }

    pub(super) fn information(&self, event: InformationEvent, activity: &Activity) -> Result<()> {
        if let Some(memory) = self.memory() {
            let mut memory = memory.lock().unwrap();
            activity
                .node
                .physical_position
                .store(memory.tail_position, Ordering::Release);
            memory.information(event)?;
        } else if matches!(
            event,
            InformationEvent::Closed | InformationEvent::RemovingState
        ) {
            if let Some(disk) = &self.state.lock().unwrap().durable {
                if event == InformationEvent::RemovingState && disk.copy.is_some() {
                    return Err(Status::InvalidOperation.error());
                }
                disk.checkpoints.fence_terminal()?;
            }
        }
        Ok(())
    }

    pub(super) fn physical_truncate(&self, position: u64) -> Result<bool> {
        let mut state = self.state.lock().unwrap();
        let memory = self.memory().ok_or_else(|| Status::ObjectClosed.error())?;
        if !memory
            .lock()
            .unwrap()
            .physical_truncate_selected(position)?
        {
            return Ok(false);
        }
        state.release_before(position);
        Ok(true)
    }

    // Snapshot the current marker before posting the group worker. Buffered
    // records alone don't start a flush, and a later request can't extend it.
    pub(super) fn current_flush(&self) -> Option<u64> {
        let state = self.state.lock().unwrap();
        let disk = state.durable.as_ref()?;
        (disk.pending_flush_bytes != 0).then_some(disk.marked_end)
    }

    pub(super) async fn wait_for_marker(&self, position: u64, faults: &FaultState) -> Result<()> {
        self.wait_for_progress(faults, |state| {
            state.durable.as_ref().unwrap().marked_end > position
        })
        .await
    }

    pub(super) async fn wait_flushed(&self, upto: i64, manager: &LoggingReplicator) -> Result<()> {
        loop {
            let changed = self.changed.notified();
            if let Some(error) = manager.faults.log_error() {
                return Err(error);
            }
            let request = {
                let state = self.state.lock().unwrap();
                if state.flushed_lsn >= upto {
                    return Ok(());
                }
                // Copy must drive a buffered prefix even if no group will
                // arrive. Do not pull in a later batch for an in-flight LSN.
                state.durable.is_some()
                    && state.ordered[..state.requested]
                        .last()
                        .is_none_or(|a| a.node.lsn() < upto)
                    && state.ordered[state.requested..]
                        .last()
                        .is_some_and(|a| a.node.lsn() >= upto)
            };
            if request {
                manager.flush(Ok(()));
            }
            changed.await;
        }
    }

    async fn wait_for_progress(
        &self,
        faults: &FaultState,
        done: impl Fn(&Writer) -> bool,
    ) -> Result<()> {
        loop {
            let changed = self.changed.notified();
            if let Some(error) = faults.log_error() {
                return Err(error);
            }
            if done(&self.state.lock().unwrap()) {
                return Ok(());
            }
            changed.await;
        }
    }

    pub(super) fn flush(&self, manager: &LoggingReplicator, result: Result<()>) -> Flush {
        let mut state = self.state.lock().unwrap();
        if state.durable.is_some() {
            return state.request_durable_flush(result);
        }
        state.requested = state.ordered.len();
        let batch = &state.ordered[state.flushed..state.requested];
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
        let count = batch.len();
        let launch = state.publish(manager, count, failed.map_or(Ok(()), Err));
        drop(state);
        self.changed.notify_waiters();
        if launch {
            Flush::Dispatch
        } else {
            Flush::Idle
        }
    }
}
