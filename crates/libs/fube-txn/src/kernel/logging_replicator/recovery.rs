// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! RecoveryManager.cpp:349-649, LogRecordsMap.cpp:276-401. Recover into the
//! live transaction map without resubmitting recovered records to the writer.

use super::*;
use crate::{
    kernel::{identity, log_records_dispatcher::Chains, memory_log::Checkpoint},
    storage::{codec::logical_kind, PhysicalLogReader, RecordData, RecoveryInfo, RecoveryPlan},
};

impl Checkpoint {
    pub(in crate::kernel) fn recovered(
        reader: &PhysicalLogReader<'_>,
        info: &RecoveryInfo,
    ) -> Result<Self> {
        let begin = reader
            .read_at(info.begin_checkpoint)?
            .ok_or(Error::InvalidInput("missing copy BeginCheckpoint"))?;
        let end = reader
            .read_at(info.end_checkpoint)?
            .ok_or(Error::InvalidInput("missing copy EndCheckpoint"))?;
        let (
            RecordData::BeginCheckpoint {
                vector,
                periodic_times,
                ..
            },
            RecordData::EndCheckpoint { stable, .. },
        ) = (begin.data, end.data)
        else {
            return Err(Error::InvalidInput("invalid copy checkpoint anchors"));
        };
        let starting_lsn = if info.replay_start == info.begin_checkpoint {
            info.checkpoint_lsn
        } else {
            let pending = reader
                .read_at(info.replay_start)?
                .ok_or(Error::InvalidInput("missing copy replay anchor"))?;
            if pending.lsn <= 0 || !matches!(pending.data, RecordData::Begin { single: false, .. })
            {
                return Err(Error::InvalidInput("invalid copy replay anchor"));
            }
            pending.lsn - 1
        };
        Ok(Self {
            lsn: info.checkpoint_lsn,
            periodic_times,
            starting_lsn,
            starting_epoch: info.replay_epoch,
            vector,
            begin_position: info.begin_checkpoint,
            reader_position: info.replay_start,
            stable,
        })
    }
}

impl LoggingReplicator {
    pub(in crate::kernel) fn reset_for_restore(&self) {
        self.cleanup_pending_operations();
        self.map.reuse();
        self.dispatcher.reset();
        self.set_role(ReplicaRole::Unknown);
        self.operations.set_role(ProcessingRole::Recovery);
    }

    pub(in crate::kernel) fn restore_progress(&self, plan: &RecoveryPlan<'_>) -> Result<()> {
        let highest = plan.highest_transaction_id()?;
        if highest > 0 {
            identity::replay(highest)?;
        }
        let info = plan.info();
        self.map.set_covered(info.checkpoint_lsn);
        self.log.restore_progress(info.tail_lsn, &info.vector);
        self.operations
            .reset_progress(info.tail_lsn, info.stable_lsn);
        Ok(())
    }

    pub(in crate::kernel) async fn perform_recovery(
        &self,
        plan: &RecoveryPlan<'_>,
    ) -> Result<Option<(i64, u64)>> {
        let pending_head = self.restore_chains(plan, true).await?;
        self.operations
            .backups
            .reset(plan.info().tail_lsn, plan.info().last_backup);
        Ok(pending_head)
    }

    pub(in crate::kernel) async fn finish_recovery(
        &self,
        mut storage: DurableLog,
        complete_checkpoint: bool,
    ) -> Result<()> {
        Self::complete_recovery_checkpoint(&mut storage.writer, complete_checkpoint).await?;
        self.log.install_durable(storage);
        self.mark_recovered().await
    }

    pub(in crate::kernel) async fn complete_recovery_checkpoint(
        writer: &mut crate::storage::AsyncPhysicalLogWriter,
        complete: bool,
    ) -> Result<()> {
        if complete {
            let (record, receipt) = writer.submit(RecordData::CompleteCheckpoint(writer.head()))?;
            if receipt.await? != record.next_position {
                return Err(Error::InvalidInput("invalid recovery completion marker").uncertain());
            }
        }
        Ok(())
    }

    pub(in crate::kernel) async fn mark_recovered(&self) -> Result<()> {
        let recovered = self.information(InformationEvent::Recovered)?;
        recovered.flush.wait().await.as_ref().clone()?;
        recovered.processing.wait().await.as_ref().clone()?;
        recovered.result.wait().await.as_ref().clone()?;
        // Recovery has ended even though the initial UpdateEpoch precedes ChangeRole.
        self.set_role(ReplicaRole::Unknown);
        Ok(())
    }

    pub(super) async fn restore_chains(
        &self,
        plan: &RecoveryPlan<'_>,
        replay_commits: bool,
    ) -> Result<Option<(i64, u64)>> {
        let info = plan.info();
        let mut pending_head = None;
        let mut periodic_times = (0, 0);
        let mut epoch = info.replay_epoch;
        let mut decisions = Chains::default();
        for physical in plan.records() {
            let physical = physical?;
            match physical.data {
                RecordData::TruncateHead { head, ticks, .. } => {
                    periodic_times.1 = periodic_times.1.max(ticks);
                    if plan.pending_head(head) {
                        pending_head = Some((physical.lsn, head.position));
                    }
                    continue;
                }
                RecordData::BeginCheckpoint {
                    periodic_times: times,
                    ..
                } if physical.position == info.begin_checkpoint => {
                    periodic_times = (times.0, periodic_times.1.max(times.1));
                }
                _ if physical.position < info.replay_start => continue,
                RecordData::Begin { transaction_id, .. }
                | RecordData::Atomic { transaction_id, .. }
                | RecordData::Operation { transaction_id, .. }
                | RecordData::End { transaction_id, .. } => {
                    let record = Record {
                        lsn: physical.lsn,
                        kind: logical_kind(&physical.data)?,
                    };
                    let node = RecordNode::new(
                        record,
                        Some(Transaction::replay_object(transaction_id)),
                        None,
                    )?;
                    node.physical_position
                        .store(physical.position, Ordering::Release);
                    node.set_epoch(epoch);
                    self.map.admit(node.clone())?;
                    if replay_commits && node.is_enlisted() && node.record().is_commit() {
                        decisions.push(transaction_id, node);
                    }
                    continue;
                }
                // LogRecord::IsBarrierRecord(record, false). The recovered
                // map, not the live dispatcher, owns epoch and stable progress.
                RecordData::UpdateEpoch { epoch: next, .. } => epoch = next,
                RecordData::Barrier(stable) => self.map.remove_stable(stable),
                RecordData::BeginCheckpoint { .. } | RecordData::Information(_) => {}
                _ => continue,
            }
            if replay_commits {
                self.dispatcher
                    .dispatch_recovered(&self.operations, &mut decisions)
                    .await?;
            }
        }
        if replay_commits {
            self.dispatcher
                .dispatch_recovered(&self.operations, &mut decisions)
                .await?;
        }
        if let Some(checkpoints) = self.checkpoints() {
            checkpoints.recover_periodic(periodic_times);
        }
        self.map.remove_stable(info.stable_lsn);
        let pending = self.map.pending();
        if pending.len() != info.pending.len()
            || pending.iter().any(|node| {
                node.transaction_id()
                    .is_none_or(|id| !info.pending.contains_key(&id))
            })
        {
            return Err(Error::InvalidInput("missing recovered transaction Begin"));
        }
        Ok(pending_head)
    }
}
