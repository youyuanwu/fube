// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF LoggingReplicatorImpl.cpp:1279-1339. The physical writer can complete
//! several requests at one marker. Only the contiguous flushed prefix may
//! reach dispatch, regardless of the order of lower completions.

use super::{
    Activity, Completion, Flush, Frame, InformationEvent, KLogManager, LogManager, PendingRemoval,
    PhysicalRecord, ProgressEntry, RecordKind, Status, Writer,
};
use crate::{
    kernel::{
        copy_codec::epoch_key,
        logging_replicator::{LoggingReplicator, ProcessingRole},
    },
    storage::{AsyncPhysicalLogWriter, Operation, RecordData},
    Error, Result,
};
use std::sync::{atomic::Ordering, Arc};

impl Writer {
    pub(super) fn request_durable_flush(&mut self, result: Result<()>) -> Flush {
        let start = self.requested;
        self.requested = self.ordered.len();
        let durable = self.durable.as_mut().unwrap();
        if let Some(frame) = &mut durable.frame {
            frame.requested = true;
        } else if start == self.requested {
            return Flush::Idle;
        }
        durable.pending_flush_bytes += std::mem::take(&mut durable.buffered_bytes);
        if let (Err(error), Some(first)) = (result, self.ordered.get(start)) {
            first.io_error.lock().unwrap().get_or_insert(error);
        }
        if durable.running {
            return Flush::Idle;
        }
        durable.running = true;
        Flush::Drain
    }
}

impl LogManager {
    pub(super) fn buffer_checkpoint_frame(
        &self,
        kind: PhysicalRecord,
        begin: u64,
        stable: i64,
    ) -> Result<Completion<()>> {
        let mut log = self.state.lock().unwrap();
        let after = log.ordered.len();
        let disk = log
            .durable
            .as_mut()
            .ok_or_else(|| Status::InvalidOperation.error())?;
        if disk.frame.is_some() || !disk.checkpoints.checkpoint_active() {
            return Err(Status::InvalidOperation.error());
        }
        let completion = Completion::new();
        // Physical frame with a LogHead section and, for End, stable LSN
        // and offset to BeginCheckpoint.
        disk.buffered_bytes += match kind {
            PhysicalRecord::EndCheckpoint => 120,
            PhysicalRecord::CompleteCheckpoint => 104,
        };
        disk.frame = Some(Frame {
            after,
            requested: false,
            kind,
            begin,
            stable,
            completion: completion.clone(),
        });
        Ok(completion)
    }

    async fn write_frame(
        &self,
        writer: Option<&mut AsyncPhysicalLogWriter>,
        frame: &Frame,
        reclaim: Option<u64>,
    ) -> Result<()> {
        let writer = writer.ok_or(Error::Closed)?;
        let data = match frame.kind {
            PhysicalRecord::EndCheckpoint => RecordData::EndCheckpoint {
                head: writer.head(),
                begin: frame.begin,
                stable: frame.stable,
            },
            PhysicalRecord::CompleteCheckpoint => RecordData::CompleteCheckpoint(writer.head()),
        };
        let (record, receipt) = writer.submit_ordered(data, None, reclaim)?;
        if receipt.await? != record.next_position {
            return Err(Error::InvalidInput("invalid checkpoint marker").uncertain());
        }
        let mut log = self.state.lock().unwrap();
        if let Some(position) = reclaim {
            log.release_before(position);
        }
        let disk = log.durable.as_mut().unwrap();
        disk.mark(record.next_position);
        match frame.kind {
            PhysicalRecord::EndCheckpoint => {
                disk.preparing.as_mut().ok_or(Error::Closed)?.stable = frame.stable;
                disk.registry.mark(record, false);
            }
            PhysicalRecord::CompleteCheckpoint => {
                let completed = disk.preparing.take().ok_or(Error::Closed)?;
                disk.backup_start = KLogManager::backup_index(writer, &completed);
                disk.completed = Some(completed);
            }
        }
        Ok(())
    }

    pub(in crate::kernel) async fn begin_copy_checkpoint(
        &self,
        manager: &Arc<LoggingReplicator>,
    ) -> Result<()> {
        let mut writer = self.take_idle_writer().await?;
        let position = writer.tail_position();
        let result = self.begin_checkpoint(manager, &mut writer, position).await;
        self.state.lock().unwrap().durable.as_mut().unwrap().writer = Some(writer);
        if result.is_err() {
            manager
                .checkpoints()
                .unwrap()
                .settle_failed_copy(manager.tail())
                .await;
        }
        result
    }

    // These maintenance records bypass the buffered queue. Count their
    // encoded bytes until the same marker that makes them visible to readers.
    fn track_maintenance(&self, record: &crate::storage::PhysicalRecord) {
        let mut log = self.state.lock().unwrap();
        let disk = log.durable.as_mut().unwrap();
        disk.pending_flush_bytes += record.next_position - record.position;
        if let RecordData::TruncateHead { head, .. } = record.data {
            disk.pending_head = Some((record.lsn, head.position));
        }
    }

    // The writer has submitted exactly through the selected barrier. Later
    // admissions may already be in the map but cannot pass this Prepare fence.
    async fn begin_checkpoint(
        &self,
        manager: &Arc<LoggingReplicator>,
        writer: &mut AsyncPhysicalLogWriter,
        position: u64,
    ) -> Result<()> {
        let selected = manager.log.ordered(|inner| -> Result<_> {
            let mut log = inner.state.lock().unwrap();
            let index = log.flushed;
            let lsn = log.flushed_lsn;
            let disk = log.durable.as_ref().unwrap();
            let first_copy = disk.completed.is_none();
            if first_copy && disk.copy.as_ref().is_none_or(|copy| copy.checkpoint != lsn) {
                return Err(Error::InvalidInput("wrong first copy checkpoint LSN"));
            }
            let Some(history) = manager.operations.backups.checkpoint(lsn) else {
                return Ok(None);
            };
            let Some((begin, checkpoint)) = disk.checkpoints.durable_checkpoint(
                lsn,
                writer,
                disk.completed.as_ref().map(|cp| cp.begin_position),
                &disk.vector,
            )?
            else {
                if first_copy {
                    return Err(Status::InvalidOperation.error());
                }
                return Ok(None);
            };
            manager.map.admit(begin.node.clone())?;
            begin.replication.complete(Ok(()));
            log.ordered.insert(index, begin.clone());
            log.requested += 1;
            Ok(Some((
                begin,
                checkpoint,
                history,
                first_copy,
                log.durable.as_ref().unwrap().registry.clone(),
            )))
        })?;
        let Some((begin, checkpoint, history, first_copy, registry)) = selected else {
            return Ok(());
        };
        let result = async {
            let data = RecordData::BeginCheckpoint {
                vector: checkpoint.vector.clone(),
                earliest_pending: (checkpoint.reader_position != position)
                    .then_some(checkpoint.reader_position),
                epoch: checkpoint.starting_epoch,
                history,
                periodic_times: (0, 0),
            };
            let (record, receipt) = writer.submit_ordered(data, Some(begin.node.lsn()), None)?;
            self.track_maintenance(&record);
            if record.position != position || receipt.await? != record.next_position {
                return Err(Error::InvalidInput("invalid BeginCheckpoint marker").uncertain());
            }
            registry.mark(record, first_copy);
            self.state
                .lock()
                .unwrap()
                .durable
                .as_mut()
                .unwrap()
                .preparing = Some(checkpoint);
            Ok(writer.tail_position())
        }
        .await;
        self.publish_durable(manager, 1, result.clone());
        result.map(|_| ())
    }

    // Only called between fully settled batches. Thus every index visible
    // here has a byte receipt, including one inserted in this call.
    async fn maintain_head(
        &self,
        manager: &Arc<LoggingReplicator>,
        writer: &mut AsyncPhysicalLogWriter,
    ) -> Result<()> {
        let epoch = {
            let log = self.state.lock().unwrap();
            let disk = log.durable.as_ref().unwrap();
            if disk.completed.is_none() {
                return Ok(());
            }
            let latest = writer.indices().last_key_value().unwrap().0;
            (writer.tail_position() - latest >= disk.checkpoints.policy.index_interval())
                .then(|| disk.vector.last().unwrap().epoch)
        };
        if let Some(epoch) = epoch {
            let (index, receipt) = writer.submit(RecordData::Indexing(epoch))?;
            self.track_maintenance(&index);
            if receipt.await? != index.next_position {
                return Err(Error::InvalidInput("invalid indexing marker").uncertain());
            }
            self.state
                .lock()
                .unwrap()
                .durable
                .as_mut()
                .unwrap()
                .mark(index.next_position);
            self.changed.notify_waiters();
        }
        let Some(anchor) = writer.completed_anchor() else {
            return Ok(());
        };
        let candidate = {
            let log = self.state.lock().unwrap();
            let disk = log.durable.as_ref().unwrap();
            if disk.pending_head.is_some() {
                return Ok(());
            }
            disk.checkpoints.policy.select_head(
                writer.head().position,
                writer.tail_position(),
                anchor,
                writer.indices().keys().rev().copied(),
            )
        };
        if let Some(position) = candidate {
            let (trim, receipt) = writer.submit(RecordData::TruncateHead {
                head: writer.indices()[&position],
                stable: false,
                ticks: 0,
            })?;
            self.track_maintenance(&trim);
            if receipt.await? != trim.next_position {
                return Err(Error::InvalidInput("invalid TruncateHead marker").uncertain());
            }
            {
                let mut state = self.state.lock().unwrap();
                let disk = state.durable.as_mut().unwrap();
                disk.mark(trim.next_position);
                disk.head = writer.head();
            }
            self.changed.notify_waiters();
            if trim.lsn > manager.stable() && manager.role() == ProcessingRole::Primary {
                if let Some(runtime) = manager.runtime() {
                    runtime.request_group(manager.clone());
                }
            }
        }
        Ok(())
    }

    pub(in crate::kernel) async fn drain_durable(&self, manager: &Arc<LoggingReplicator>) {
        let mut writer = self
            .state
            .lock()
            .unwrap()
            .durable
            .as_mut()
            .unwrap()
            .writer
            .take();
        loop {
            let (batch, frame, mut reclaim) = {
                let mut log = self.state.lock().unwrap();
                // A group waiting on the failed marker will never post its
                // barrier. Fail its already accepted suffix in order, too.
                if writer.is_none() && manager.faults.log_error().is_some() {
                    log.request_durable_flush(Ok(()));
                }
                let start = log.flushed;
                let requested = log.requested;
                let durable = log.durable.as_mut().unwrap();
                // Waiting here for stability could block the very barrier
                // needed to make the selected head eligible for reclamation.
                let reclaim = durable
                    .pending_head
                    .filter(|&(lsn, position)| {
                        !manager.faults.is_closing()
                            && manager.stable() >= lsn
                            && !durable.head_blocked(position)
                    })
                    .map(|(_, position)| position);
                let boundary = durable
                    .frame
                    .as_ref()
                    .filter(|frame| frame.requested)
                    .map(|frame| frame.after);
                if boundary == Some(start) {
                    (Vec::new(), durable.frame.take(), reclaim)
                } else if start == requested {
                    durable.writer = writer;
                    durable.running = false;
                    self.changed.notify_waiters();
                    return;
                } else {
                    let end = boundary
                        .unwrap_or(requested)
                        .min(start + AsyncPhysicalLogWriter::MAX_BATCH);
                    (log.ordered[start..end].to_vec(), None, reclaim)
                }
            };
            if let Some(frame) = frame {
                let result = self.write_frame(writer.as_mut(), &frame, reclaim).await;
                if let Err(error) = &result {
                    writer = None;
                    manager
                        .faults
                        .process_log_error(manager.role(), error.clone());
                }
                self.changed.notify_waiters();
                frame.completion.complete(result);
                continue;
            }
            let mut receipts = Vec::with_capacity(batch.len());
            let mut failure = manager.faults.log_error();
            let mut checkpoint = None;
            for activity in &batch {
                if failure.is_some() {
                    break;
                }
                let submitted = writer.as_mut().ok_or(Error::Closed).and_then(|writer| {
                    let record = activity.node.record();
                    if let Some(error) = activity.io_error.lock().unwrap().clone() {
                        return Err(error);
                    }
                    writer.submit_ordered(
                        data(&record.kind)?,
                        Some(record.lsn),
                        reclaim.filter(|_| receipts.is_empty()),
                    )
                });
                match submitted {
                    Ok((record, receipt)) => {
                        debug_assert_eq!(
                            record.next_position - record.position,
                            crate::storage::codec::buffered_size(&activity.node.record().kind)
                        );
                        activity
                            .node
                            .physical_position
                            .store(record.position, Ordering::Release);
                        receipts.push((record.next_position, receipt));
                        if terminal(activity) {
                            break;
                        }
                        if matches!(record.data, RecordData::Barrier(_)) {
                            let log = self.state.lock().unwrap();
                            let disk = log.durable.as_ref().unwrap();
                            if disk.completed.as_ref().is_some_and(|cp| {
                                disk.checkpoints
                                    .policy
                                    .checkpoint_due(record.next_position, cp.begin_position)
                            }) {
                                checkpoint = Some(record.next_position);
                                break;
                            }
                        }
                    }
                    Err(error) => failure = Some(error),
                }
            }

            // A rejected suffix must not hide earlier successful writes. A
            // failed receipt, however, fences every subsequent submission.
            let mut completed = 0;
            let submitted = receipts.len();
            for (index, (end, receipt)) in receipts.into_iter().enumerate() {
                match receipt.await {
                    // No other submitter owns this stream. A marker beyond this
                    // record must end at a later record in this same batch.
                    Ok(marked) if marked > end && index + 1 < submitted => continue,
                    Ok(marked) if marked == end => {}
                    Ok(_) => {
                        failure = Some(Error::InvalidInput("invalid V2 flush receipt").uncertain());
                        break;
                    }
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
                if terminal(&batch[index]) {
                    match writer.take().unwrap().close().await {
                        Ok(container)
                            if matches!(
                                batch[index].node.record().kind,
                                RecordKind::Information(InformationEvent::RemovingState)
                            ) =>
                        {
                            let mut log = self.state.lock().unwrap();
                            let disk = log.durable.as_ref().unwrap();
                            let files = disk.registry.take_files();
                            log.removal = Some(Arc::new(PendingRemoval {
                                container,
                                files: Some(files),
                            }));
                        }
                        Ok(_) => {
                            self.state
                                .lock()
                                .unwrap()
                                .durable
                                .as_mut()
                                .unwrap()
                                .copy
                                .take();
                        }
                        Err(error) => {
                            failure = Some(error);
                            break;
                        }
                    }
                }
                if let Some(position) = reclaim.take() {
                    self.state.lock().unwrap().release_before(position);
                }
                self.publish_durable(manager, index + 1 - completed, Ok(end));
                completed = index + 1;
            }
            if let Some(error) = failure {
                writer = None;
                self.publish_durable(manager, batch.len() - completed, Err(error));
                continue;
            }
            let Some(active) = writer.as_mut() else {
                continue;
            };
            let result = async {
                if let Some(position) = checkpoint {
                    self.begin_checkpoint(manager, active, position).await?;
                }
                if !manager.faults.is_closing() {
                    self.maintain_head(manager, active).await?;
                }
                Ok(())
            }
            .await;
            if let Err(error) = result {
                writer = None;
                if manager.faults.log_error().is_none() {
                    manager.faults.process_log_error(manager.role(), error);
                    self.changed.notify_waiters();
                }
            }
        }
    }

    fn publish_durable(&self, manager: &LoggingReplicator, count: usize, result: Result<u64>) {
        let launch = {
            let mut log = self.state.lock().unwrap();
            let result = result.map(|end| log.durable.as_mut().unwrap().mark(end));
            log.publish(manager, count, result)
        };
        self.changed.notify_waiters();
        if launch {
            manager.start_dispatch();
        }
    }
}

impl KLogManager {
    pub(super) fn observe_epochs(&mut self, batch: &[Arc<Activity>]) {
        for activity in batch {
            if let RecordKind::UpdateEpoch {
                epoch,
                primary_replica_id,
                timestamp_ticks,
            } = activity.node.record().kind
            {
                // Copied prefix epochs already belong to the checkpoint vector.
                let position = self
                    .vector
                    .partition_point(|entry| epoch_key(entry.epoch) < epoch_key(epoch));
                if self
                    .vector
                    .get(position)
                    .is_some_and(|entry| entry.epoch == epoch)
                {
                    continue;
                }
                self.vector.insert(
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
    }
}

fn terminal(activity: &Activity) -> bool {
    matches!(
        activity.node.record().kind,
        RecordKind::Information(InformationEvent::Closed | InformationEvent::RemovingState)
    )
}

fn data(kind: &RecordKind) -> Result<RecordData> {
    Ok(match kind.clone() {
        RecordKind::Begin {
            transaction_id,
            single,
            metadata,
            redo,
            undo,
        } => RecordData::Begin {
            transaction_id,
            single,
            operation: Operation {
                metadata,
                redo,
                undo,
            },
        },
        RecordKind::Operation {
            transaction_id,
            redo_only,
            metadata,
            redo,
            undo,
        } if transaction_id < 0 => RecordData::Atomic {
            transaction_id,
            redo_only,
            operation: Operation {
                metadata,
                redo,
                undo,
            },
        },
        RecordKind::Operation {
            transaction_id,
            redo_only: false,
            metadata,
            redo,
            undo,
        } => RecordData::Operation {
            transaction_id,
            operation: Operation {
                metadata,
                redo,
                undo,
            },
        },
        RecordKind::End {
            transaction_id,
            committed,
        } => RecordData::End {
            transaction_id,
            committed,
        },
        RecordKind::Barrier { last_stable_lsn } => RecordData::Barrier(last_stable_lsn),
        RecordKind::Backup(history) => RecordData::Backup(history),
        RecordKind::UpdateEpoch {
            epoch,
            primary_replica_id,
            timestamp_ticks,
        } => RecordData::UpdateEpoch {
            epoch,
            primary_replica_id,
            timestamp_ticks,
        },
        RecordKind::Information(event) => RecordData::Information(event),
        RecordKind::BeginCheckpoint
        | RecordKind::Operation {
            redo_only: true, ..
        } => {
            return Err(Error::InvalidInput("unsupported durable kernel record"));
        }
    })
}
