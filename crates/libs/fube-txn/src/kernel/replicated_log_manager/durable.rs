// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF LoggingReplicatorImpl.cpp:1279-1339. The physical writer can complete
//! several requests at one marker. Only the contiguous flushed prefix may
//! reach dispatch, regardless of the order of lower completions.

use super::{Activity, Flush, InformationEvent, LogState, RecordKind, ReplicatedLogManager};
use crate::{
    kernel::processor::KernelManager,
    storage::{AsyncPhysicalLogWriter, Operation, RecordData},
    Error, Result,
};
use std::sync::{atomic::Ordering, Arc};

impl LogState {
    pub(super) fn request_durable_flush(&mut self, result: Result<()>) -> Flush {
        let durable = self.durable.as_mut().unwrap();
        if durable.requested == self.ordered.len() {
            return Flush::Idle;
        }
        if let Err(error) = result {
            let first = &self.ordered[durable.requested];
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
    pub(in crate::kernel) async fn drain_durable(&self, manager: &KernelManager) {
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
            let batch = {
                let mut log = self.state.lock().unwrap();
                let start = log.flushed;
                let durable = log.durable.as_mut().unwrap();
                if start == durable.requested {
                    durable.writer = writer;
                    durable.running = false;
                    return;
                }
                let end = durable
                    .requested
                    .min(start + AsyncPhysicalLogWriter::MAX_BATCH);
                log.ordered[start..end].to_vec()
            };
            let mut receipts = Vec::with_capacity(batch.len());
            let mut failure = manager.faults.log_error();
            for activity in &batch {
                if failure.is_some() {
                    break;
                }
                let submitted = writer.as_mut().ok_or(Error::Closed).and_then(|writer| {
                    let record = activity.node.record();
                    if let Some(error) = activity.io_error.lock().unwrap().clone() {
                        return Err(error);
                    }
                    writer.submit_ordered(data(&record.kind)?, Some(record.lsn))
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
                self.publish_durable(manager, batch[completed..=index].to_vec(), Ok(()));
                completed = index + 1;
            }
            if let Some(error) = failure {
                writer = None;
                self.publish_durable(manager, batch[completed..].to_vec(), Err(error));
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
            log.durable.as_mut().unwrap().flushed_lsn = batch.last().unwrap().node.lsn();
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
