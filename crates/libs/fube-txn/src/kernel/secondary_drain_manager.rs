// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF SecondaryDrainManager.cpp:159-234,320-1218. The volatile writer settles
//! contiguous flushes inline. Release each V1 capture before the next read
//! rather than retaining native asynchronous flush workers.

use super::{
    copy::drain_state,
    copy_codec::{CopyHeader, CopyMessage, CopyMetadata, Stage},
    maintenance::Maintenance,
    processor::KernelManager,
    record::{Record, RecordKind},
    runtime::{RuntimeConfig, VolatileRuntime},
    runtime_owner::ProviderOwner,
    status::Status,
    transaction::own,
    version::Completion,
};
use crate::{Cancellation, Error, Result};
use fube_data::{IOperation, IOperationStream};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

pub(super) struct Generation {
    pub(super) copy_done: Completion<()>,
    pub(super) done: Completion<()>,
}

pub(super) struct SecondaryDrainManager {
    owner: Arc<ProviderOwner>,
    memory_bytes: usize,
    index_interval: u64,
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

impl FirstCheckpoint {
    // The checkpoint can start and finish on the progress operation itself,
    // or at two different positions inside a copied batch.
    async fn advance(
        &mut self,
        maintenance: &Maintenance,
        tail: i64,
        failure: &mut Option<Error>,
    ) -> Result<()> {
        if failure.is_some() {
            return Ok(());
        }
        if !self.started && tail == self.checkpoint {
            maintenance
                .start_checkpoint(true)?
                .ok_or_else(|| Status::InvalidOperation.error())?;
            self.started = true;
        }
        if self.started && !self.completed && tail == self.upto {
            match maintenance.finish_copy(self.upto).await {
                Ok(()) => self.completed = true,
                Err(error) => *failure = Some(error),
            }
        }
        Ok(())
    }
}

impl SecondaryDrainManager {
    pub(super) fn new(owner: Arc<ProviderOwner>, config: &RuntimeConfig) -> Self {
        Self {
            owner,
            memory_bytes: config.memory_bytes,
            index_interval: config.log_settings.index_interval(),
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

    pub(super) async fn wait_for_drain(&self) -> Result<()> {
        if let Some(generation) = self.generation() {
            generation.done.wait().await.as_ref().clone()?;
        }
        Ok(())
    }

    pub(super) fn retire(&self) {
        *self.generation.lock().unwrap() = None;
    }

    pub(super) fn start(runtime: Arc<VolatileRuntime>) -> Result<()> {
        let copy = runtime.state_replicator().get_copy_stream()?;
        let generation = Arc::new(Generation {
            copy_done: Completion::new(),
            done: Completion::new(),
        });
        // Publish both waits before the role callback can return or Close can race.
        *runtime.secondary.generation.lock().unwrap() = Some(generation.clone());
        drop(own(Box::pin(async move {
            let drain = &runtime.secondary;
            let maintenance = runtime.maintenance();
            let result = async {
                let copied = drain.drain_copy(copy, &maintenance).await;
                generation.copy_done.complete(copied.clone());
                copied?;
                let stream = runtime.state_replicator().get_replication_stream()?;
                drain.drain_replication(stream, &maintenance).await
            }
            .await;
            if let Err(error) = &result {
                if !runtime.is_closing() && error.kind() != fube_runtime::ErrorKind::ObjectClosed {
                    drain
                        .owner
                        .manager
                        .faults
                        .report_checkpoint_fault(error.clone());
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

    async fn boundary(&self, event: i32) -> Result<()> {
        let boundary = self.owner.manager.local_boundary(12, event)?;
        boundary.flush.wait().await.as_ref().clone()?;
        boundary.apply.wait().await.as_ref().clone()?;
        boundary.processing.wait().await.as_ref().clone()
    }

    async fn drain_copy(
        &self,
        stream: Arc<dyn IOperationStream>,
        maintenance: &Maintenance,
    ) -> Result<()> {
        let Some(header) = stream.get_operation(Cancellation::default()).await? else {
            return Ok(());
        };
        let stage = CopyHeader::decode_operation(&header.get_data()?)?.stage;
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
            Stage::State => self.drain_full(stream.as_ref(), maintenance).await,
            Stage::Log => self.drain_log(stream.as_ref(), maintenance, None).await,
            _ => Err(Status::NotImplemented.error()),
        }
    }

    async fn drain_full(
        &self,
        stream: &dyn IOperationStream,
        maintenance: &Maintenance,
    ) -> Result<()> {
        self.full_copy_unfinished.store(true, Ordering::Release);
        let manager = &self.owner.manager;
        manager.fence_application();
        self.owner.ready.store(false, Ordering::Release);
        self.owner.read_after.store(i64::MAX, Ordering::Release);
        let Some((progress, payload)) = drain_state(manager.directory.as_ref(), stream, |op| {
            self.acknowledge(op, "copy")
        })
        .await?
        else {
            return Ok(());
        };
        let metadata = CopyMetadata::decode_payload(&payload)?;
        manager.processing_drained().await;
        maintenance.stop().await;
        maintenance.resume();
        manager.reset_copy_log(&metadata, self.memory_bytes)?;
        self.owner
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
                .advance(maintenance, metadata.starting, &mut failure)
                .await?;
            self.acknowledge(progress, "copy")?;
            if let Some(error) = failure {
                return Err(error);
            }
            self.drain_log(stream, maintenance, Some(&mut first)).await
        }
        .await;
        if result.is_err() && first.started && !first.completed {
            maintenance.settle_failed_copy(first.upto).await;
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
        KernelManager::preflight_replay(record)?;
        self.owner.manager.preflight_routing(record)?;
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

    async fn drain_log(
        &self,
        stream: &dyn IOperationStream,
        maintenance: &Maintenance,
        mut first: Option<&mut FirstCheckpoint>,
    ) -> Result<()> {
        let manager = &self.owner.manager;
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
                let activity = if epoch {
                    manager.replay_copied_epoch(record)?
                } else {
                    Some(manager.replay_decoded(record)?)
                };
                manager.flush(Ok(()));
                if let Some(activity) = activity {
                    if let Err(error) = activity.flush.wait().await.as_ref() {
                        failure.get_or_insert(error.clone());
                    } else if !epoch {
                        let tail = manager.tail();
                        match first.as_ref() {
                            Some(copy) if tail < copy.checkpoint => {
                                manager.index_if_needed(self.index_interval)?;
                            }
                            Some(copy) if tail == copy.checkpoint => {}
                            _ => {
                                maintenance.after_record(activity.node.record())?;
                            }
                        }
                    }
                }
                if let Some(copy) = first.as_deref_mut() {
                    copy.advance(maintenance, manager.tail(), &mut failure)
                        .await?;
                }
            }
            // A copied batch acknowledges settlement, even on failed flush.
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
        self.boundary(2).await
    }

    async fn drain_replication(
        &self,
        stream: Arc<dyn IOperationStream>,
        maintenance: &Maintenance,
    ) -> Result<()> {
        let manager = &self.owner.manager;
        while let Some(operation) = stream.get_operation(Cancellation::default()).await? {
            let mut record = Record::decode(&operation.get_data()?)?;
            record.lsn = operation.get_metadata()?.sequence_number;
            let tail = manager.tail();
            self.preflight(&record, tail)?;
            if Self::duplicate(&record, tail) {
                manager.wait_flushed(record.lsn).await?;
            } else {
                let activity = manager.replay_decoded(record)?;
                manager.flush(Ok(()));
                activity.flush.wait().await.as_ref().clone()?;
                maintenance.after_record(activity.node.record())?;
                if matches!(activity.node.record().kind, RecordKind::Barrier { .. }) {
                    maintenance.block_secondary(false).await;
                }
            }
            self.acknowledge(operation, "replication")?;
        }
        self.boundary(3).await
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
            self.owner
                .manager
                .memory()
                .unwrap()
                .lock()
                .unwrap()
                .write_error = Some(error);
        }
    }
}
