// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF SecondaryDrainManager.cpp:159-234,320-1218. Bound KTL read-ahead by
//! the physical writer queue. The volatile writer still settles inline.

use super::{
    checkpoint_manager::CheckpointManager,
    copy::drain_state,
    copy_codec::{CopyHeader, CopyMessage, CopyMetadata, Stage},
    logging_replicator::{Activity, LoggingReplicator},
    record::{InformationEvent, Record, RecordKind},
    status::Status,
    transaction::own,
    transactional_replicator::TransactionalReplicator,
    version::Completion,
};
use crate::{storage::AsyncPhysicalLogWriter, ApiFuture, Cancellation, Error, Result};
use fube_data::{IOperation, IOperationStream};
use futures_util::{stream::FuturesOrdered, StreamExt};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

pub(super) struct Generation {
    pub(super) copy_done: Completion<()>,
    pub(super) done: Completion<()>,
}

pub(super) struct SecondaryDrainManager {
    logging: Arc<LoggingReplicator>,
    generation: Mutex<Option<Arc<Generation>>>,
    full_copy_unfinished: AtomicBool,
    #[cfg(test)]
    pub(super) operation_events: Mutex<Vec<(&'static str, i64, bool)>>,
    #[cfg(test)]
    pub(super) copy_log_read_error: Mutex<Option<usize>>,
    #[cfg(test)]
    pub(super) copy_write_failure: Mutex<Option<(i64, Error)>>,
}

struct FirstCheckpoint {
    checkpoint: i64,
    upto: i64,
    started: bool,
    completed: bool,
}

struct Replicated {
    operation: Arc<dyn IOperation>,
    activity: Arc<Activity>,
}

type CommitAcks = FuturesOrdered<ApiFuture<'static, Arc<dyn IOperation>>>;

impl FirstCheckpoint {
    // The checkpoint can start and finish on the progress operation itself,
    // or at two different positions inside a copied batch.
    async fn advance(
        &mut self,
        checkpoints: &CheckpointManager,
        tail: i64,
        failure: &mut Option<Error>,
    ) -> Result<()> {
        if failure.is_some() {
            return Ok(());
        }
        if !self.started && tail == self.checkpoint {
            checkpoints.start_copy_checkpoint().await?;
            self.started = true;
        }
        if self.started && !self.completed && tail == self.upto {
            match checkpoints.finish_copy(self.upto).await {
                Ok(()) => self.completed = true,
                Err(error) => *failure = Some(error),
            }
        }
        Ok(())
    }
}

impl SecondaryDrainManager {
    pub(super) fn new(logging: Arc<LoggingReplicator>) -> Self {
        Self {
            logging,
            generation: Mutex::new(None),
            full_copy_unfinished: AtomicBool::new(false),
            #[cfg(test)]
            operation_events: Mutex::new(Vec::new()),
            #[cfg(test)]
            copy_log_read_error: Mutex::new(None),
            #[cfg(test)]
            copy_write_failure: Mutex::new(None),
        }
    }

    pub(super) fn full_copy_unfinished(&self) -> bool {
        self.full_copy_unfinished.load(Ordering::Acquire)
    }

    pub(super) fn generation(&self) -> Option<Arc<Generation>> {
        self.generation.lock().unwrap().clone()
    }

    pub(super) async fn wait_for_copy(&self) -> Result<()> {
        if let Some(generation) = self.generation() {
            generation.copy_done.wait().await.as_ref().clone()?;
        }
        Ok(())
    }

    // SecondaryDrainManager.cpp:1202-1329.
    pub(super) async fn truncate_tail(
        replicator: &TransactionalReplicator,
        operation: Arc<dyn IOperation>,
    ) -> Result<()> {
        let target =
            CopyMessage::decode_false_progress(&operation.get_data()?, replicator.logging.tail())?;
        // Release the packet before undo. Do not read the next log batch
        // until truncation and the replacement marker have both settled.
        replicator.secondary.acknowledge(operation, "copy")?;
        replicator.logging.truncate_tail(target).await?;
        replicator.read_after.store(target, Ordering::Release);
        Ok(())
    }

    pub(super) async fn wait_for_drain(&self) -> Result<()> {
        if let Some(generation) = self.generation() {
            generation.done.wait().await.as_ref().clone()?;
        }
        Ok(())
    }

    pub(super) fn retire(&self) {
        *self.generation.lock().unwrap() = None;
    }

    pub(super) fn start(runtime: Arc<TransactionalReplicator>) -> Result<()> {
        let copy = runtime.state_replicator().get_copy_stream()?;
        let generation = Arc::new(Generation {
            copy_done: Completion::new(),
            done: Completion::new(),
        });
        // Publish both waits before the role callback can return or Close can race.
        *runtime.secondary.generation.lock().unwrap() = Some(generation.clone());
        drop(own(Box::pin(async move {
            let drain = &runtime.secondary;
            let result = async {
                let copied = drain.drain_copy(copy, &runtime).await;
                generation.copy_done.complete(copied.clone());
                copied?;
                let stream = runtime.state_replicator().get_replication_stream()?;
                drain.drain_replication(stream, runtime.checkpoints()).await
            }
            .await;
            if let Err(error) = &result {
                if !runtime.is_closing() && error.kind() != fube_runtime::ErrorKind::ObjectClosed {
                    drain.logging.faults.report_checkpoint_fault(error.clone());
                }
            }
            generation.done.complete(result);
            Ok(())
        })));
        Ok(())
    }

    fn acknowledge(&self, operation: Arc<dyn IOperation>, _stream: &'static str) -> Result<()> {
        #[cfg(test)]
        let metadata = operation.get_metadata()?;
        let result = operation.acknowledge();
        drop(operation);
        #[cfg(test)]
        self.operation_events.lock().unwrap().push((
            _stream,
            metadata.sequence_number,
            result.is_ok(),
        ));
        result
    }

    async fn boundary(&self, event: InformationEvent) -> Result<()> {
        let boundary = self.logging.information(event)?;
        boundary.flush.wait().await.as_ref().clone()?;
        boundary.apply.wait().await.as_ref().clone()?;
        boundary.processing.wait().await.as_ref().clone()
    }

    async fn drain_copy(
        &self,
        stream: Arc<dyn IOperationStream>,
        replicator: &TransactionalReplicator,
    ) -> Result<()> {
        let Some(header) = stream.get_operation(Cancellation::default()).await? else {
            return Ok(());
        };
        let stage = CopyHeader::decode_operation(&header.get_data()?)?.stage;
        match stage {
            Stage::State => replicator.validate_full_copy_target()?,
            Stage::FalseProgress => replicator.validate_false_progress_target()?,
            _ => {}
        }
        self.acknowledge(header, "copy")?;
        match stage {
            Stage::None => {
                if stream
                    .get_operation(Cancellation::default())
                    .await?
                    .is_some()
                {
                    return Err(Error::InvalidInput("None copy requires EOS"));
                }
                Ok(())
            }
            Stage::State => self.drain_full(stream.as_ref(), replicator).await,
            Stage::Log | Stage::FalseProgress => {
                if stage == Stage::FalseProgress {
                    let operation = stream
                        .get_operation(Cancellation::default())
                        .await?
                        .ok_or(Error::InvalidInput("missing false-progress copy operation"))?;
                    Self::truncate_tail(replicator, operation).await?;
                }
                self.drain_log(stream.as_ref(), replicator.checkpoints(), None)
                    .await
            }
            _ => Err(Status::NotImplemented.error()),
        }
    }

    async fn drain_full(
        &self,
        stream: &dyn IOperationStream,
        replicator: &TransactionalReplicator,
    ) -> Result<()> {
        let checkpoints = replicator.checkpoints();
        self.full_copy_unfinished.store(true, Ordering::Release);
        let manager = &self.logging;
        manager.fence_application();
        replicator.ready.store(false, Ordering::Release);
        replicator.read_after.store(i64::MAX, Ordering::Release);
        let Some((progress, payload)) = drain_state(manager.state_manager.as_ref(), stream, |op| {
            self.acknowledge(op, "copy")
        })
        .await?
        else {
            return Ok(());
        };
        let metadata = CopyMetadata::decode_payload(&payload)?;
        manager.processing_drained().await;
        checkpoints.stop().await;
        checkpoints.resume();
        manager
            .reset_copy_log(&metadata, replicator.log_files())
            .await?;
        replicator
            .read_after
            .store(metadata.highest_provider, Ordering::Release);
        let mut failure = None;
        if let Some(last) = metadata
            .vector
            .last()
            .filter(|v| v.lsn == metadata.starting)
        {
            // This epoch is already in the copied progress vector.
            let seeded = manager.replay_decoded(Record {
                lsn: metadata.starting,
                kind: RecordKind::UpdateEpoch {
                    epoch: last.epoch,
                    primary_replica_id: last.primary,
                    timestamp_ticks: last.ticks,
                },
            })?;
            manager.flush(Ok(()));
            failure = seeded.flush.wait().await.as_ref().clone().err();
        }
        let mut first = FirstCheckpoint {
            checkpoint: metadata.checkpoint,
            upto: metadata.upto,
            started: false,
            completed: false,
        };
        let result = async {
            first
                .advance(checkpoints, metadata.starting, &mut failure)
                .await?;
            self.acknowledge(progress, "copy")?;
            if let Some(error) = failure {
                return Err(error);
            }
            self.drain_log(stream, checkpoints, Some(&mut first)).await
        }
        .await;
        if result.is_err() && first.started && !first.completed {
            checkpoints.settle_failed_copy(first.upto).await;
        }
        if result.is_ok() {
            // Only the lifecycle owner publishes readiness after provider roles.
            self.full_copy_unfinished.store(false, Ordering::Release);
        }
        result
    }

    // Secondary streams are ordered. Unlike primary publication, waiting for
    // an LSN gap here would block the only reader capable of filling it.
    fn preflight(&self, record: &Record, tail: i64) -> Result<()> {
        LoggingReplicator::preflight_replay(record)?;
        self.logging.preflight_routing(record)?;
        if record.lsn < 0
            || (record.lsn > tail
                && (matches!(record.kind, RecordKind::UpdateEpoch { .. })
                    || tail.checked_add(1) != Some(record.lsn)))
        {
            return Err(Error::InvalidInput("invalid secondary record LSN"));
        }
        Ok(())
    }

    fn duplicate(record: &Record, tail: i64) -> bool {
        record.lsn < tail
            || (record.lsn == tail && !matches!(record.kind, RecordKind::UpdateEpoch { .. }))
    }

    fn needs_apply(&self, activity: &Activity) -> bool {
        self.logging.commit_apply_ack() && activity.node.record().is_commit()
    }

    async fn flush_copy(
        &self,
        checkpoints: &CheckpointManager,
        pending: &mut Vec<Arc<Activity>>,
        failure: &mut Option<Error>,
    ) -> Result<()> {
        if !pending.is_empty() {
            self.logging.flush(Ok(()));
        }
        for activity in pending.drain(..) {
            if let Err(error) = activity.flush.wait().await.as_ref() {
                failure.get_or_insert(error.clone());
                continue;
            }
            if self.needs_apply(&activity) {
                if let Err(error) = activity.apply.wait().await.as_ref() {
                    failure.get_or_insert(error.clone());
                    continue;
                }
            }
            checkpoints.after_record(activity.node.record())?;
        }
        Ok(())
    }

    async fn drain_log(
        &self,
        stream: &dyn IOperationStream,
        checkpoints: &CheckpointManager,
        mut first: Option<&mut FirstCheckpoint>,
    ) -> Result<()> {
        let manager = &self.logging;
        let mut pending = Vec::new();
        loop {
            #[cfg(test)]
            if first.is_some() {
                self.before_copy_read()?;
            }
            let Some(operation) = stream.get_operation(Cancellation::default()).await? else {
                break;
            };
            let batch = CopyMessage::decode_log(&operation.get_data()?)?;
            let records = Record::decode_batch(&batch)?;
            let mut tail = manager.tail();
            for record in &records {
                self.preflight(record, tail)?;
                tail = tail.max(record.lsn);
            }
            let mut failure = None;
            for record in records {
                if Self::duplicate(&record, manager.tail()) {
                    continue;
                }
                #[cfg(test)]
                if first.is_some() {
                    self.before_copy_write(record.lsn);
                }
                let epoch = matches!(record.kind, RecordKind::UpdateEpoch { .. });
                let appended = if epoch {
                    manager.replay_copied_epoch(record)
                } else {
                    manager.replay_decoded(record).map(Some)
                };
                match appended {
                    Ok(Some(activity)) => pending.push(activity),
                    Ok(None) => {}
                    Err(error) => {
                        self.flush_copy(checkpoints, &mut pending, &mut failure)
                            .await?;
                        return Err(error);
                    }
                }
                let tail = manager.tail();
                let checkpoint_boundary = first.as_ref().is_some_and(|copy| {
                    (!copy.started && tail == copy.checkpoint)
                        || (!copy.completed && tail == copy.upto)
                });
                if epoch
                    || checkpoint_boundary
                    || pending.len() == AsyncPhysicalLogWriter::MAX_BATCH
                    || manager.log.inner.needs_flush(false)
                {
                    self.flush_copy(checkpoints, &mut pending, &mut failure)
                        .await?;
                }
                if let Some(copy) = first.as_deref_mut() {
                    copy.advance(checkpoints, tail, &mut failure).await?;
                }
            }
            self.flush_copy(checkpoints, &mut pending, &mut failure)
                .await?;
            // Copy acknowledges settlement even on a failed flush or Apply.
            self.acknowledge(operation, "copy")?;
            if let Some(error) = failure {
                return Err(error);
            }
        }
        #[cfg(test)]
        if first.is_some() {
            self.operation_events
                .lock()
                .unwrap()
                .push(("copy-eos", -1, false));
        }
        if first.is_some_and(|copy| !copy.completed) {
            return Err(Status::Cancelled.error());
        }
        self.boundary(InformationEvent::CopyFinished).await
    }

    async fn flush_replication(
        &self,
        checkpoints: &CheckpointManager,
        pending: &mut Vec<Replicated>,
        commits: &mut CommitAcks,
    ) -> Result<()> {
        if !pending.is_empty() {
            self.logging.flush(Ok(()));
        }
        for Replicated {
            operation,
            activity,
        } in pending.drain(..)
        {
            activity.flush.wait().await.as_ref().clone()?;
            checkpoints.after_record(activity.node.record())?;
            if matches!(activity.node.record().kind, RecordKind::Barrier { .. }) {
                checkpoints.block_secondary().await;
            }
            if self.needs_apply(&activity) {
                commits.push_back(Box::pin(async move {
                    activity.apply.wait().await.as_ref().clone()?;
                    Ok(operation)
                }));
                if commits.len() == AsyncPhysicalLogWriter::MAX_BATCH {
                    self.acknowledge(commits.next().await.unwrap()?, "replication")?;
                }
            } else {
                self.acknowledge(operation, "replication")?;
            }
        }
        Ok(())
    }

    pub(super) async fn drain_replication(
        &self,
        stream: Arc<dyn IOperationStream>,
        checkpoints: &CheckpointManager,
    ) -> Result<()> {
        let manager = &self.logging;
        let mut pending = Vec::new();
        let mut commits = CommitAcks::new();
        let result = async {
            loop {
                let mut next = stream.get_operation(Cancellation::default());
                // Keep one read alive. Give completed Apply waits priority,
                // then take ready input, flushing only when the read stalls.
                let received = loop {
                    tokio::select! {
                        biased;
                        Some(applied) = commits.next(), if !commits.is_empty() => {
                            self.acknowledge(applied?, "replication")?;
                        }
                        received = &mut next => break received,
                        _ = std::future::ready(()), if !pending.is_empty() => {
                            self.flush_replication(checkpoints, &mut pending, &mut commits).await?;
                        }
                    }
                };
                let Some(operation) = received? else {
                    return Ok::<_, Error>(());
                };
                let mut record = Record::decode(&operation.get_data()?)?;
                record.lsn = operation.get_metadata()?.sequence_number;
                let tail = manager.tail();
                self.preflight(&record, tail)?;
                if Self::duplicate(&record, tail) {
                    self.flush_replication(checkpoints, &mut pending, &mut commits)
                        .await?;
                    manager.wait_flushed(record.lsn).await?;
                    self.acknowledge(operation, "replication")?;
                    continue;
                }
                let activity = manager.replay_decoded(record)?;
                pending.push(Replicated {
                    operation,
                    activity,
                });
                if pending.len() == AsyncPhysicalLogWriter::MAX_BATCH
                    || manager.log.inner.needs_flush(false)
                {
                    self.flush_replication(checkpoints, &mut pending, &mut commits)
                        .await?;
                }
            }
        }
        .await;
        // A malformed later operation cannot strand an accepted prefix.
        let flushed = self
            .flush_replication(checkpoints, &mut pending, &mut commits)
            .await;
        while let Some(applied) = commits.next().await {
            self.acknowledge(applied?, "replication")?;
        }
        flushed?;
        result?;
        self.boundary(InformationEvent::ReplicationFinished).await
    }

    #[cfg(test)]
    fn before_copy_read(&self) -> Result<()> {
        let mut fault = self.copy_log_read_error.lock().unwrap();
        if let Some(remaining) = fault.as_mut() {
            if *remaining == 0 {
                *fault = None;
                return Err(Error::InvalidInput("controlled copy stream read failure"));
            }
            *remaining -= 1;
        }
        Ok(())
    }

    #[cfg(test)]
    fn before_copy_write(&self, lsn: i64) {
        let mut fault = self.copy_write_failure.lock().unwrap();
        if fault.as_ref().is_some_and(|(at, _)| *at == lsn) {
            let (_, error) = fault.take().unwrap();
            self.logging.memory().unwrap().lock().unwrap().write_error = Some(error);
        }
    }
}
