// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF LoggingReplicatorImpl.cpp:1279-1339. The physical writer can complete
//! several requests at one marker. Only the contiguous flushed prefix may
//! reach dispatch, regardless of the order of lower completions.

use super::{
    Activity, Completion, Durable, Flush, Frame, InformationEvent, LogState, PhysicalRecord,
    ProgressEntry, RecordKind, ReplicatedLogManager, Status,
};
use crate::{
    kernel::{checkpoint_manager::start_coordinator, processor::KernelManager},
    storage::{AsyncPhysicalLogWriter, Operation, RecordData},
    Error, Result,
};
use std::sync::{atomic::Ordering, Arc};

impl Durable {
    pub(super) fn checkpoint_active(&self) -> bool {
        self.checkpoint
            .as_ref()
            .is_some_and(|cp| !cp.finished.is_completed())
    }
}

impl LogState {
    fn release_durable_prefix(&mut self, position: u64) {
        let old = self.ordered.len();
        self.ordered.retain(|activity| {
            activity.physical_position.load(Ordering::Acquire) >= position
                || !activity.flush.is_completed()
                || !activity.processing.is_completed()
        });
        let removed = old - self.ordered.len();
        self.flushed -= removed;
        let disk = self.durable.as_mut().unwrap();
        disk.requested -= removed;
        if let Some(frame) = &mut disk.frame {
            frame.after -= removed;
        }
        disk.pending_head = None;
    }

    pub(super) fn request_durable_flush(&mut self, result: Result<()>) -> Flush {
        let durable = self.durable.as_mut().unwrap();
        if durable.requested == self.ordered.len() && durable.frame.is_none() {
            return Flush::Idle;
        }
        if let (Err(error), Some(first)) = (result, self.ordered.get(durable.requested)) {
            first.io_error.lock().unwrap().get_or_insert(error);
        }
        durable.requested = self.ordered.len();
        if durable.running {
            return Flush::Idle;
        }
        durable.running = true;
        Flush::Drain
    }
}

impl ReplicatedLogManager {
    pub(in crate::kernel) fn checkpoint_frame(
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
        if disk.frame.is_some() || !disk.checkpoint_active() {
            return Err(Status::InvalidOperation.error());
        }
        let completion = Completion::new();
        disk.requested = after;
        disk.frame = Some(Frame {
            after,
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
            log.release_durable_prefix(position);
        }
        let disk = log.durable.as_mut().unwrap();
        match frame.kind {
            PhysicalRecord::EndCheckpoint => *disk.registry.marked.lock().unwrap() = Some(record),
            PhysicalRecord::CompleteCheckpoint => disk.last_begin = frame.begin,
        }
        Ok(())
    }

    // The writer has submitted exactly through the selected barrier. Later
    // admissions may already be in the map but cannot pass this Prepare fence.
    async fn begin_checkpoint(
        &self,
        manager: &Arc<KernelManager>,
        writer: &mut AsyncPhysicalLogWriter,
        position: u64,
    ) -> Result<()> {
        let (begin, data, registry) = {
            let mut log = self.state.lock().unwrap();
            let index = log.flushed;
            if manager.faults.is_closing() || log.ordered[index..].iter().any(|a| terminal(a)) {
                return Ok(());
            }
            let lsn = log.ordered[index - 1].node.lsn();
            let earliest = manager.map.earliest_pending(lsn);
            if earliest.failed_barrier_check {
                return Ok(());
            }
            let vector = log.durable.as_ref().unwrap().vector.clone();
            let earliest_pending = earliest
                .record
                .as_ref()
                .map(|node| {
                    log.ordered[..index]
                        .iter()
                        .find(|activity| Arc::ptr_eq(node, &activity.node))
                        .map(|activity| activity.physical_position.load(Ordering::Acquire))
                        .ok_or(Error::InvalidInput("missing durable pending Begin"))
                })
                .transpose()?;
            let epoch = earliest
                .record
                .map_or_else(|| vector.last().unwrap().epoch, |node| node.epoch());
            let data = RecordData::BeginCheckpoint {
                vector,
                earliest_pending,
                epoch,
                periodic_times: (0, 0),
            };
            let (begin, _, checkpoint) = start_coordinator(
                manager.clone(),
                lsn,
                position,
                log.durable.as_ref().unwrap().cancel.clone(),
                Arc::default(),
                false,
            )?;
            manager.map.admit(begin.node.clone())?;
            begin.replication.complete(Ok(()));
            log.ordered.insert(index, begin.clone());
            let disk = log.durable.as_mut().unwrap();
            disk.requested += 1;
            disk.checkpoint = Some(checkpoint);
            (begin, data, disk.registry.clone())
        };
        let result = async {
            let (record, receipt) = writer.submit_ordered(data, Some(begin.node.lsn()), None)?;
            if record.position != position || receipt.await? != record.next_position {
                return Err(Error::InvalidInput("invalid BeginCheckpoint marker").uncertain());
            }
            *registry.marked.lock().unwrap() = Some(record);
            Ok(())
        }
        .await;
        self.publish_durable(manager, vec![begin], result.clone());
        result
    }

    // Only called between fully settled batches. Thus every index visible
    // here has a byte receipt, including one inserted in this call.
    async fn maintain_head(&self, writer: &mut AsyncPhysicalLogWriter) -> Result<()> {
        let epoch = {
            let log = self.state.lock().unwrap();
            let disk = log.durable.as_ref().unwrap();
            let latest = writer.indices().last_key_value().unwrap().0;
            (writer.tail_position() - latest >= disk.policy.index_interval())
                .then(|| disk.vector.last().unwrap().epoch)
        };
        if let Some(epoch) = epoch {
            let (index, receipt) = writer.submit(RecordData::Indexing(epoch))?;
            if receipt.await? != index.next_position {
                return Err(Error::InvalidInput("invalid indexing marker").uncertain());
            }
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
            disk.policy.select_head(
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
            if receipt.await? != trim.next_position {
                return Err(Error::InvalidInput("invalid TruncateHead marker").uncertain());
            }
            self.state
                .lock()
                .unwrap()
                .durable
                .as_mut()
                .unwrap()
                .pending_head = Some((trim.lsn, position));
        }
        Ok(())
    }

    pub(in crate::kernel) async fn drain_durable(&self, manager: &Arc<KernelManager>) {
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
                let start = log.flushed;
                let durable = log.durable.as_mut().unwrap();
                // Waiting here for stability could block the very barrier
                // needed to make the selected head eligible for reclamation.
                let reclaim = durable
                    .pending_head
                    .filter(|(lsn, _)| manager.stable() >= *lsn && !manager.faults.is_closing())
                    .map(|(_, position)| position);
                let end = durable
                    .frame
                    .as_ref()
                    .map_or(durable.requested, |frame| frame.after);
                if start == end && durable.frame.is_some() {
                    (Vec::new(), durable.frame.take(), reclaim)
                } else if start == durable.requested {
                    durable.writer = writer;
                    durable.running = false;
                    return;
                } else {
                    let end = end.min(start + AsyncPhysicalLogWriter::MAX_BATCH);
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
                    self.changed.notify_waiters();
                }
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
                        activity
                            .physical_position
                            .store(record.position, Ordering::Release);
                        receipts.push((record.next_position, receipt));
                        if terminal(activity) {
                            break;
                        }
                        if matches!(record.data, RecordData::Barrier(_)) {
                            let log = self.state.lock().unwrap();
                            let disk = log.durable.as_ref().unwrap();
                            if !disk.checkpoint_active()
                                && disk
                                    .policy
                                    .checkpoint_due(record.next_position, disk.last_begin)
                            {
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
                    if let Err(error) = writer.take().unwrap().close().await {
                        failure = Some(error);
                        break;
                    }
                }
                if let Some(position) = reclaim.take() {
                    self.state.lock().unwrap().release_durable_prefix(position);
                }
                self.publish_durable(manager, batch[completed..=index].to_vec(), Ok(()));
                completed = index + 1;
            }
            if let Some(error) = failure {
                writer = None;
                self.publish_durable(manager, batch[completed..].to_vec(), Err(error));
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
                    self.maintain_head(active).await?;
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

    fn publish_durable(
        &self,
        manager: &KernelManager,
        batch: Vec<Arc<Activity>>,
        result: Result<()>,
    ) {
        let mut log = self.state.lock().unwrap();
        log.flushed += batch.len();
        if result.is_ok() {
            let disk = log.durable.as_mut().unwrap();
            disk.flushed_lsn = batch.last().unwrap().node.lsn();
            for activity in &batch {
                if let RecordKind::UpdateEpoch {
                    epoch,
                    primary_replica_id,
                    timestamp_ticks,
                } = activity.node.record().kind
                {
                    disk.vector.push(ProgressEntry {
                        epoch,
                        lsn: activity.node.lsn(),
                        primary: primary_replica_id,
                        ticks: timestamp_ticks,
                    });
                }
            }
        }
        let launch = manager.enqueue_flushed(batch, result);
        drop(log);
        self.changed.notify_waiters();
        if launch {
            manager.start_dispatch();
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
