// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF CheckpointManager.cpp:140-191,368-520,727-799,882-955,1071-1098,1642-1706.
//! Own checkpoint and head-truncation lifetimes across role changes. The
//! coordinator runs provider callbacks; LogTruncationManager owns size policy.
mod periodic;

use super::{
    checkpoint::{
        CheckpointActivity, CheckpointCoordinator, CheckpointIo, FlushReason, PhysicalRecord,
        VoidFuture,
    },
    copy_codec::CopyContext,
    log_manager::LogRecords,
    log_truncation_manager::LogTruncationManager,
    logging_replicator::{Activity, LoggingReplicator, ProcessingRole},
    map::RecordNode,
    memory_log::Checkpoint,
    record::{Record, RecordKind},
    status::Status,
    transaction::own,
    version::Completion,
};
use crate::{
    storage::{AsyncPhysicalLogWriter, ProgressEntry},
    ApiFuture, Cancellation, Error, Result,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, MutexGuard, Weak,
};
#[derive(Default)]
struct Live {
    count: AtomicUsize,
    changed: tokio::sync::Notify,
}
struct Work(Arc<Live>);
impl Drop for Work {
    fn drop(&mut self) {
        self.0.count.fetch_sub(1, Ordering::AcqRel);
        self.0.changed.notify_waiters();
    }
}
pub(crate) struct Truncation {
    state: Mutex<TruncationState>,
    pub(crate) lsn: i64,
    #[cfg(test)]
    pub(crate) position: u64,
    pub(crate) ready: Completion<()>,
    pub(crate) applied: Completion<()>,
    pub(crate) done: Completion<()>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum TruncationState {
    Invalid,
    Ready,
    Applied,
    Completed,
    Faulted,
    Aborted,
}
impl Truncation {
    fn abort_if_ready(&self) {
        let mut state = self.state.lock().unwrap();
        if matches!(*state, TruncationState::Invalid | TruncationState::Ready) {
            *state = TruncationState::Aborted;
        }
    }
}
#[derive(Default)]
struct Pending {
    cancel: Cancellation,
    periodic: periodic::Periodic,
    checkpoint: Option<(Arc<CheckpointCoordinator>, Arc<CheckpointActivity>)>,
    truncate: Option<Arc<Truncation>>,
}
pub(super) struct CheckpointManager {
    pub(crate) consistency: Arc<tokio::sync::Mutex<()>>,
    pub(super) state_manager_api: Arc<tokio::sync::Mutex<()>>,
    #[cfg(test)]
    pub(crate) copy_selection_entered: Completion<()>,
    #[cfg(test)]
    pub(crate) secondary_blocked: Completion<()>,
    live: Arc<Live>,
    weak: Weak<Self>,
    kernel: Weak<LoggingReplicator>,
    pub(super) policy: LogTruncationManager,
    pending: Mutex<Pending>,
    #[cfg(test)]
    pub(crate) flush_gate: Mutex<Option<Completion<()>>>,
}
struct Io {
    lifecycle_applied: std::sync::atomic::AtomicBool,
    manager: Arc<LoggingReplicator>,
    begin: Arc<Activity>,
    cancel: Cancellation,
    error: Mutex<Option<Error>>,
    physical: Mutex<Option<Completion<()>>>,
}
impl Io {
    fn status_value(&self) -> Result<()> {
        if self.cancel.is_cancelled() && !self.lifecycle_applied.load(Ordering::Acquire) {
            return Err(Status::ObjectClosed.error());
        }
        self.error
            .lock()
            .unwrap()
            .clone()
            .or_else(|| self.manager.faults.log_error())
            .or_else(|| self.manager.faults.service_error())
            .or_else(|| self.manager.memory()?.lock().unwrap().writer_error())
            .map_or(Ok(()), Err)
    }
}
impl CheckpointIo for Io {
    fn dispatcher_fence(&self) -> VoidFuture<'_> {
        Box::pin(async move {
            let _ = self.begin.checkpoint_entered.wait().await;
        })
    }
    fn prepared(&self) {
        if let Some(fence) = self.begin.checkpoint_prepared.lock().unwrap().as_ref() {
            fence.complete(Ok(()));
        }
    }
    fn applied(&self, result: Result<()>) {
        if result.is_ok() {
            self.lifecycle_applied.store(true, Ordering::Release);
        }
        self.begin.apply.complete(result.clone());
        self.begin
            .result
            .complete(result.map(|_| self.begin.node.lsn()));
    }
    fn processed(&self) {
        self.begin.processing.complete(Ok(()));
    }
    fn begin_record_flush(&self) -> ApiFuture<'_, ()> {
        Box::pin(async move { self.begin.flush.wait().await.as_ref().clone() })
    }
    fn stability_permission(&self, lsn: i64) -> VoidFuture<'_> {
        Box::pin(async move {
            let manager = &self.manager;
            tokio::select! {
                result = manager.stable_permission(lsn) => {
                    if let Err(error) = result {
                        self.error.lock().unwrap().get_or_insert(error);
                        return;
                    }
                },
                _ = self.cancel.cancelled() => {},
            }
            if !self.cancel.is_cancelled() && manager.stable() >= lsn {
                if let Some(memory) = manager.memory() {
                    if let Some(checkpoint) = memory.lock().unwrap().pending.as_mut() {
                        checkpoint.stable = manager.stable();
                    }
                }
            }
        })
    }
    fn role(&self) -> ProcessingRole {
        self.manager.role()
    }
    fn tail(&self) -> i64 {
        self.manager.tail()
    }
    fn append(&self, record: PhysicalRecord) -> Result<()> {
        let position = self.begin.node.physical_position.load(Ordering::Acquire);
        let receipt = self
            .manager
            .log
            .ordered(|inner| inner.insert_checkpoint(record, position, self.manager.stable()))?;
        *self.physical.lock().unwrap() = receipt;
        Ok(())
    }
    fn status(&self) -> Result<()> {
        self.status_value()
    }
    fn flush(&self, reason: FlushReason) -> VoidFuture<'_> {
        Box::pin(async move {
            self.manager.flush(Ok(()));
            let physical = self.physical.lock().unwrap().take();
            if let Some(completion) = physical {
                if let Err(error) = completion.wait().await.as_ref() {
                    self.error.lock().unwrap().get_or_insert(error.clone());
                }
                return;
            }
            if reason == FlushReason::EndCheckpoint && self.status_value().is_ok() {
                self.manager.log.inner.publish_ended_checkpoint();
            }
        })
    }
    fn rename_copy_log(&self) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.status_value()?;
            if self.manager.memory().is_none() {
                self.manager.log.inner.rename_copy_log().await?;
            }
            Ok(())
        })
    }
}

struct Started<T> {
    begin: Arc<Activity>,
    activity: Arc<CheckpointActivity>,
    frame: T,
}

impl CheckpointManager {
    pub(super) fn new(kernel: &Arc<LoggingReplicator>, policy: LogTruncationManager) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            consistency: Arc::new(tokio::sync::Mutex::new(())),
            state_manager_api: Arc::new(tokio::sync::Mutex::new(())),
            #[cfg(test)]
            copy_selection_entered: Completion::new(),
            #[cfg(test)]
            secondary_blocked: Completion::new(),
            live: Arc::new(Live::default()),
            weak: weak.clone(),
            kernel: Arc::downgrade(kernel),
            policy,
            pending: Mutex::default(),
            #[cfg(test)]
            flush_gate: Mutex::new(None),
        })
    }
    fn manager(&self) -> Arc<LoggingReplicator> {
        self.kernel.upgrade().expect("checkpoint kernel is alive")
    }
    fn work(&self) -> Work {
        self.live.count.fetch_add(1, Ordering::AcqRel);
        Work(self.live.clone())
    }
    #[cfg(test)]
    pub(crate) fn pending_truncation(&self) -> Option<Arc<Truncation>> {
        self.pending.lock().unwrap().truncate.clone()
    }
    pub(crate) fn pending_checkpoint(&self) -> Option<Arc<CheckpointActivity>> {
        self.pending
            .lock()
            .unwrap()
            .checkpoint
            .as_ref()
            .map(|(_, a)| a.clone())
    }
    pub(super) fn checkpoint_active(&self) -> bool {
        self.pending_checkpoint()
            .is_some_and(|cp| !cp.finished.is_completed())
    }

    pub(super) fn fence_terminal(&self) -> Result<()> {
        let pending = self.pending.lock().unwrap();
        if let Some((_, cp)) = &pending.checkpoint {
            // Once Perform owns the snapshot, publication must finish first.
            if !cp.abort_if_ready() && !cp.finished.is_completed() {
                return Err(Status::InvalidOperation.error());
            }
        }
        pending.cancel.cancel();
        Ok(())
    }
    pub(crate) async fn stop(&self) {
        // Fence new work in the same critical section that snapshots its owners.
        let (cp, trunc) = {
            let pending = self.pending.lock().unwrap();
            if let Some((_, cp)) = &pending.checkpoint {
                cp.abort_if_ready();
            }
            if let Some(trunc) = &pending.truncate {
                trunc.abort_if_ready();
            }
            pending.cancel.cancel();
            (pending.checkpoint.clone(), pending.truncate.clone())
        };
        if let Some((coordinator, cp)) = cp {
            let _ = cp.perform_done.wait().await;
            if cp.first_copy {
                coordinator.abort_first_copy(cp.clone()).await;
                self.retire_checkpoint(&cp, true);
            } else {
                let _ = cp.finished.wait().await;
            }
        }
        if let Some(trunc) = trunc {
            let _ = trunc.done.wait().await;
        }
        loop {
            let changed = self.live.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.live.count.load(Ordering::Acquire) == 0 {
                break;
            }
            changed.await;
        }
    }
    pub(super) async fn start_copy_checkpoint(&self) -> Result<()> {
        let manager = self.manager();
        if manager.memory().is_some() {
            self.start_checkpoint(true)?
                .ok_or_else(|| Status::InvalidOperation.error())?;
            return Ok(());
        }
        manager.log.inner.begin_copy_checkpoint(&manager).await
    }

    pub(crate) fn start_checkpoint(
        &self,
        first_copy: bool,
    ) -> Result<Option<Arc<CheckpointActivity>>> {
        let manager = self.manager();
        let result = manager.runtime_checkpoint(|lsn| {
            self.begin_memory_checkpoint(lsn, first_copy, self.pending.lock().unwrap())
        })?;
        if result.is_some() && !first_copy {
            manager
                .runtime()
                .ok_or_else(|| Status::ObjectClosed.error())?
                .request_group(manager);
        }
        Ok(result)
    }
    fn begin_memory_checkpoint(
        &self,
        lsn: i64,
        first_copy: bool,
        mut pending: MutexGuard<'_, Pending>,
    ) -> Result<Option<(Arc<Activity>, Arc<CheckpointActivity>)>> {
        let manager = self.manager();
        let memory = manager
            .memory()
            .ok_or_else(|| Status::NotImplemented.error())?;
        if pending.cancel.is_cancelled() || manager.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        if first_copy && manager.role() == ProcessingRole::Primary {
            return Err(Status::InvalidOperation.error());
        }
        if let Some((_, previous)) = &pending.checkpoint {
            if !previous.finished.is_completed() || pending.periodic.checkpoint_started() {
                return Err(Status::InvalidOperation.error());
            }
            // The previous owner's retirement task may not have run yet.
            let mut log = memory.lock().unwrap();
            if log.pending.is_some() {
                log.abort_checkpoint();
            }
            pending.checkpoint = None;
        }
        let Some(history) = manager.operations.backups.checkpoint(lsn) else {
            return Ok(None);
        };
        let started = self.begin_checkpoint_at(lsn, first_copy, pending, |earliest, times| {
            let mut log = memory.lock().unwrap();
            log.periodic_times = times;
            let cp = log.begin_checkpoint_with_history(lsn, earliest, history)?;
            Ok((cp.begin_position, ()))
        })?;
        Ok(started.map(|cp| (cp.begin, cp.activity)))
    }

    fn begin_checkpoint_at<T>(
        &self,
        lsn: i64,
        first_copy: bool,
        mut pending: MutexGuard<'_, Pending>,
        prepare: impl FnOnce(Option<&Arc<RecordNode>>, (i64, i64)) -> Result<(u64, T)>,
    ) -> Result<Option<Started<T>>> {
        let manager = self.manager();
        let earliest = manager.map.earliest_pending(lsn);
        if earliest.failed_barrier_check {
            // The disk drain can be behind admission even on a secondary.
            // A later End already removed the pending Begin from the map.
            if manager.role() == ProcessingRole::Primary || manager.memory().is_none() {
                return Ok(None);
            }
            return Err(Status::InvalidOperation.error());
        }
        let times = pending.periodic.begin(first_copy)?;
        let (position, frame) = prepare(earliest.record.as_ref(), times)?;
        let node = RecordNode::new(
            Record {
                lsn,
                kind: RecordKind::BeginCheckpoint,
            },
            None,
            None,
        )?;
        let begin = Activity::new(node, manager.role() == ProcessingRole::Primary);
        begin
            .node
            .physical_position
            .store(position, Ordering::Release);
        *begin.checkpoint_prepared.lock().unwrap() = Some(Completion::new());
        let coordinator = CheckpointCoordinator::with_consistency(
            manager.state_manager.clone(),
            Arc::new(Io {
                lifecycle_applied: std::sync::atomic::AtomicBool::new(false),
                manager: manager.clone(),
                begin: begin.clone(),
                cancel: pending.cancel.clone(),
                error: Mutex::new(None),
                physical: Mutex::new(None),
            }),
            manager.faults.clone(),
            self.consistency.clone(),
            self.state_manager_api.clone(),
        );
        let activity = coordinator.start(lsn, first_copy)?;
        if !first_copy && pending.periodic.ready() {
            pending.periodic.started(times.0);
        }
        let guard = (!first_copy).then(|| self.work());
        pending.checkpoint = Some((coordinator, activity.clone()));
        drop(pending);
        if let Some(guard) = guard {
            let owner = self.weak.upgrade().unwrap();
            let work = activity.clone();
            drop(own(Box::pin(async move {
                let _guard = guard;
                let result = work.finished.wait().await;
                owner.retire_checkpoint(&work, result.is_err());
                Ok(())
            })));
        }
        Ok(Some(Started {
            begin,
            activity,
            frame,
        }))
    }
    fn retire_checkpoint(&self, activity: &Arc<CheckpointActivity>, failed: bool) {
        let mut pending = self.pending.lock().unwrap();
        if pending
            .checkpoint
            .as_ref()
            .is_some_and(|(_, current)| Arc::ptr_eq(current, activity))
        {
            if failed {
                if let Some(memory) = self.manager().memory() {
                    memory.lock().unwrap().abort_checkpoint();
                }
            }
            pending.periodic.checkpoint_finished(failed);
            pending.checkpoint = None;
        }
    }
    pub(crate) fn finish_copy(&self, upto: i64) -> ApiFuture<'static, ()> {
        let guard = self.work();
        let pair = self.pending.lock().unwrap().checkpoint.clone();
        let owner = self.weak.upgrade().unwrap();
        own(Box::pin(async move {
            let _guard = guard;
            let (coordinator, activity) = pair.ok_or_else(|| Status::InvalidOperation.error())?;
            let result = if owner.manager().tail() == upto {
                coordinator.finish_first_copy(activity.clone(), upto).await
            } else {
                coordinator.cancel_first_copy(activity.clone(), upto).await
            };
            owner.retire_checkpoint(&activity, result.is_err());
            result
        }))
    }
    pub(crate) async fn settle_failed_copy(&self, upto: i64) {
        let pair = self.pending.lock().unwrap().checkpoint.clone();
        let Some((coordinator, activity)) = pair.filter(|(_, a)| a.first_copy) else {
            return;
        };
        if self.manager().tail() < upto {
            let _ = self.finish_copy(upto).await;
            return;
        }
        coordinator.abort_first_copy(activity.clone()).await;
        self.retire_checkpoint(&activity, true);
    }
    // CheckpointManager.cpp:1763-1781. Retain the selected Begins, not their
    // IDs. Leave the writer lock before the abort can submit an End.
    fn abort_old(begins: Vec<Arc<RecordNode>>) {
        drop(own(Box::pin(async move {
            tokio::task::yield_now().await;
            for begin in begins {
                if let Some(transaction) = begin.primary_transaction() {
                    let _ = transaction.system_abort();
                }
            }
            Ok(())
        })));
    }

    pub(crate) fn throttle(&self) -> Result<()> {
        // LogManager::DefaultWriteCacheSizeMB applies independently of the
        // retained log limit and only to records requested for flush.
        const WRITE_CACHE_BYTES: u64 = 300 << 20;
        let manager = self.manager();
        let Some(pressure) = manager.log.inner.pressure(manager.stable()) else {
            return Ok(());
        };
        if self
            .policy
            .should_throttle_range(pressure.head, pressure.tail)
        {
            let pending = self.pending.lock().unwrap();
            if pressure.blocked_head.is_some()
                || pending.truncate.is_some()
                || pending
                    .checkpoint
                    .as_ref()
                    .is_some_and(|(_, cp)| !cp.finished.is_completed())
            {
                return Err(Status::ServiceTooBusy.error());
            }
            drop(pending);
            let old = self.policy.old_transactions(pressure.tail, &manager.map);
            if !old.is_empty() {
                Self::abort_old(old);
            }
        }
        if pressure.pending_flush_bytes > WRITE_CACHE_BYTES {
            return Err(Status::ServiceTooBusy.error());
        }
        Ok(())
    }
    pub(crate) fn after_record(&self, record: &Record) -> Result<bool> {
        if self.pending.lock().unwrap().cancel.is_cancelled()
            || matches!(record.kind, RecordKind::UpdateEpoch { .. })
        {
            return Ok(false);
        }
        let manager = self.manager();
        if manager.memory().is_none() {
            // Durable indexing and truncation run between marked batches.
            return Ok(false);
        }
        if manager.role() == ProcessingRole::Primary {
            if matches!(record.kind, RecordKind::Barrier { .. })
                && !self.pending.lock().unwrap().periodic.truncate_due()
            {
                return Ok(false);
            }
        } else {
            // Copy owns the first BeginCheckpoint at the recovered frontier.
            let covered = manager.map.covered_prefix();
            if record.lsn <= covered {
                if record.lsn < covered {
                    manager.index_if_needed(self.policy.index_interval())?;
                }
                return Ok(false);
            }
        }
        manager.index_if_needed(self.policy.index_interval())?;
        self.check_truncation()
    }
    fn should_checkpoint(&self, pending: &Pending, tail: u64, last_begin: u64) -> bool {
        let manager = self.manager();
        if pending.cancel.is_cancelled()
            || manager.faults.is_closing()
            || pending
                .checkpoint
                .as_ref()
                .is_some_and(|(_, cp)| !cp.finished.is_completed())
            || pending.periodic.checkpoint_started()
        {
            return false;
        }
        if pending.periodic.ready() {
            return true;
        }
        if !self.policy.checkpoint_due(tail, last_begin) {
            return false;
        }
        let old = self.policy.old_transactions(tail, &manager.map);
        if old.is_empty() {
            return true;
        }
        if manager.role() == ProcessingRole::Primary {
            Self::abort_old(old);
        }
        false
    }

    pub(crate) fn checkpoint_on_barrier(&self, lsn: i64) -> Result<Option<Arc<Activity>>> {
        let Some(memory) = self.manager().memory() else {
            return Ok(None);
        };
        let pending = self.pending.lock().unwrap();
        {
            let log = memory.lock().unwrap();
            let Some(cp) = &log.completed else {
                return Ok(None);
            };
            if !self.should_checkpoint(&pending, log.tail_position, cp.begin_position) {
                return Ok(None);
            }
        }
        self.begin_memory_checkpoint(lsn, false, pending)
            .map(|pair| pair.map(|(begin, _)| begin))
    }

    pub(super) fn durable_checkpoint(
        &self,
        lsn: i64,
        writer: &AsyncPhysicalLogWriter,
        last_begin: Option<u64>,
        vector: &[ProgressEntry],
    ) -> Result<Option<(Arc<Activity>, Checkpoint)>> {
        let pending = self.pending.lock().unwrap();
        let position = |node: &Arc<RecordNode>| {
            node.transaction_id()
                .and_then(|id| writer.pending_begin(id))
        };
        let tail = writer.tail_position();
        if let Some(last_begin) = last_begin {
            if !self.should_checkpoint(&pending, tail, last_begin) {
                return Ok(None);
            }
        } else if pending.cancel.is_cancelled()
            || pending.checkpoint.is_some()
            || self.manager().role() != ProcessingRole::Secondary
        {
            return Err(Status::InvalidOperation.error());
        }
        let started = self.begin_checkpoint_at(
            lsn,
            last_begin.is_none(),
            pending,
            |earliest, periodic_times| {
                let earliest_pending = earliest
                    .map(|node| {
                        position(node).ok_or(Error::InvalidInput("missing durable pending Begin"))
                    })
                    .transpose()?;
                let checkpoint = Checkpoint {
                    lsn,
                    periodic_times,
                    begin_position: tail,
                    reader_position: earliest_pending.unwrap_or(tail),
                    starting_lsn: earliest.map_or(lsn, |node| node.lsn() - 1),
                    starting_epoch: earliest
                        .map_or_else(|| vector.last().unwrap().epoch, |node| node.epoch()),
                    vector: vector.to_vec(),
                    stable: lsn,
                };
                Ok((tail, checkpoint))
            },
        )?;
        Ok(started.map(|cp| (cp.begin, cp.frame)))
    }
    pub(super) async fn get_log_records_to_copy(
        &self,
        replica: i64,
        target: &CopyContext,
    ) -> Result<Option<LogRecords>> {
        #[cfg(test)]
        self.copy_selection_entered.complete(Ok(()));
        let _held = self.consistency.lock().await;
        let logging = self.manager();
        if logging.restoring.load(Ordering::Acquire) {
            return Err(Status::InvalidOperation.error());
        }
        logging.log.inner.pin_copy(replica, logging.tail(), target)
    }

    pub(crate) fn check_truncation(&self) -> Result<bool> {
        let mut pending = self.pending.lock().unwrap();
        if pending.truncate.is_some() || pending.cancel.is_cancelled() {
            return Ok(false);
        }
        let manager = self.manager();
        let memory = manager.memory().unwrap();
        let (position, lsn) = {
            let mut log = memory.lock().unwrap();
            let candidate = self
                .policy
                .truncation_candidate(&log, pending.periodic.truncate_due());
            let Some((position, ticks)) = pending.periodic.select(candidate)? else {
                return Ok(false);
            };
            log.periodic_times.1 = ticks;
            (position, log.select_runtime_head(position)?)
        };
        let trunc = Arc::new(Truncation {
            state: Mutex::new(TruncationState::Invalid),
            lsn,
            #[cfg(test)]
            position,
            ready: Completion::new(),
            applied: Completion::new(),
            done: Completion::new(),
        });
        pending.truncate = Some(trunc.clone());
        let cancel = pending.cancel.clone();
        let guard = self.work();
        drop(pending);
        let owner = self.weak.upgrade().unwrap();
        drop(own(Box::pin(async move {
            let _guard = guard;
            #[cfg(test)]
            {
                let gate = owner.flush_gate.lock().unwrap().clone();
                if let Some(gate) = gate {
                    let _ = gate.wait().await;
                }
            }
            let result: Result<()> = async {
                if cancel.is_cancelled() {
                    return Err(Status::ObjectClosed.error());
                }
                if let Some(error) = manager
                    .faults
                    .log_error()
                    .or_else(|| manager.faults.service_error())
                {
                    return Err(error);
                }
                let (failure, changed) = {
                    let mut log = memory.lock().unwrap();
                    log.flush();
                    (log.writer_error(), log.changed.clone())
                };
                if let Some(error) = failure {
                    manager
                        .faults
                        .process_log_error(manager.role(), error.clone());
                    return Err(error);
                }
                {
                    let mut state = trunc.state.lock().unwrap();
                    if *state == TruncationState::Aborted {
                        return Err(Status::ObjectClosed.error());
                    }
                    *state = TruncationState::Ready;
                }
                trunc.ready.complete(Ok(()));
                tokio::select! {
                    result = manager.stable_permission(trunc.lsn) => result?,
                    _ = cancel.cancelled() => return Err(Status::ObjectClosed.error()),
                }
                {
                    let mut state = trunc.state.lock().unwrap();
                    if *state == TruncationState::Aborted || manager.faults.is_closing() {
                        return Err(Status::ObjectClosed.error());
                    }
                    *state = TruncationState::Applied;
                    trunc.applied.complete(Ok(()));
                }
                loop {
                    let wait = changed.notified();
                    tokio::pin!(wait);
                    wait.as_mut().enable();
                    if manager.physical_truncate(position)? {
                        break;
                    }
                    wait.await;
                }
                Ok(())
            }
            .await;
            if let Err(error) = &result {
                trunc.ready.complete(Err(error.clone()));
                trunc.applied.complete(Err(error.clone()));
            }
            {
                let mut state = trunc.state.lock().unwrap();
                if result.is_ok() {
                    *state = TruncationState::Completed;
                } else if *state != TruncationState::Aborted {
                    *state = TruncationState::Faulted;
                }
            }
            {
                let mut pending = owner.pending.lock().unwrap();
                pending.periodic.truncated();
                pending.truncate = None;
            }
            trunc.done.complete(result.clone());
            if let Err(error) = result {
                if !cancel.is_cancelled() && manager.faults.log_error().is_none() {
                    manager.faults.report_checkpoint_fault(error);
                }
            }
            Ok(())
        })));
        // TransactionManager requests group commit for an inserted TruncateHead.
        Ok(true)
    }
    pub(crate) async fn block_secondary(&self) {
        let manager = self.manager();
        let stable = manager.stable();
        let Some(pressure) = manager.log.inner.pressure(stable) else {
            return;
        };
        if !pressure.has_checkpoint
            || !self
                .policy
                .should_throttle_range(pressure.head, pressure.tail)
        {
            return;
        }
        // SF LogTruncationManager.cpp:106-165 selects the checkpoint first,
        // even when it still needs another barrier to become stable.
        let operation = {
            let pending = self.pending.lock().unwrap();
            pending
                .checkpoint
                .as_ref()
                .filter(|(_, cp)| !cp.finished.is_completed())
                .map(|(_, cp)| (cp.lsn, cp.finished.clone()))
                .or_else(|| pending.truncate.as_ref().map(|t| (t.lsn, t.done.clone())))
        };
        if let Some((lsn, done)) = operation {
            if lsn > stable {
                return;
            }
            #[cfg(test)]
            self.secondary_blocked.complete(Ok(()));
            let _ = done.wait().await;
        } else if let Some(head) = pressure.blocked_head.filter(|&(lsn, _)| lsn <= stable) {
            #[cfg(test)]
            self.secondary_blocked.complete(Ok(()));
            // Wait for the head marker and earlier readers, not the next
            // nonempty write that publishes KTL reclamation.
            let _ = manager.log.inner.wait_for_head(head, &manager.faults).await;
        }
    }
}
