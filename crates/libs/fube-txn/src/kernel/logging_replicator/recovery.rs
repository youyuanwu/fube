// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! RecoveryManager.cpp:524-649. Restore the same registry, transaction map
//! and writer that will own the next ordered record, without resubmitting redo.

use super::*;
use crate::{
    kernel::{identity, memory_log::Checkpoint},
    storage::{codec::logical_kind, PhysicalLogReader, RecordData, RecoveryInfo},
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
        let (RecordData::BeginCheckpoint { vector, .. }, RecordData::EndCheckpoint { stable, .. }) =
            (begin.data, end.data)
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
    pub(in crate::kernel) fn restore_log(
        &self,
        reader: &PhysicalLogReader<'_>,
        info: &RecoveryInfo,
    ) -> Result<Option<(i64, u64)>> {
        self.map.set_covered(info.checkpoint_lsn);
        let pending_head = self.restore_chains(reader, info)?;
        self.log.restore_progress(info.tail_lsn, &info.vector);
        self.operations.reset_progress(info.tail_lsn, 0);
        self.operations.advance_stable(info.stable_lsn);
        Ok(pending_head)
    }

    pub(in crate::kernel) async fn finish_recovery(
        &self,
        mut storage: DurableLog,
        complete_checkpoint: bool,
    ) -> Result<()> {
        if complete_checkpoint {
            let writer = &mut storage.writer;
            let (record, receipt) = writer.submit(RecordData::CompleteCheckpoint(writer.head()))?;
            if receipt.await? != record.next_position {
                return Err(Error::InvalidInput("invalid recovery completion marker").uncertain());
            }
        }
        self.log.install_durable(storage);
        let recovered = self.information(InformationEvent::Recovered)?;
        recovered.flush.wait().await.as_ref().clone()?;
        recovered.processing.wait().await.as_ref().clone()?;
        recovered.result.wait().await.as_ref().clone()?;
        // Recovery has ended even though the initial UpdateEpoch precedes ChangeRole.
        self.set_role(ReplicaRole::Unknown);
        Ok(())
    }

    fn restore_chains(
        &self,
        reader: &PhysicalLogReader<'_>,
        info: &RecoveryInfo,
    ) -> Result<Option<(i64, u64)>> {
        let mut pending_head = None;
        let mut epoch = info.replay_epoch;
        let mut highest = 0;
        for physical in reader.records() {
            let physical = physical?;
            let id = match physical.data {
                RecordData::Begin { transaction_id, .. }
                | RecordData::Operation { transaction_id, .. }
                | RecordData::End { transaction_id, .. } => transaction_id,
                RecordData::UpdateEpoch { epoch: next, .. }
                    if physical.position >= info.replay_start =>
                {
                    epoch = next;
                    continue;
                }
                // A selected V2 head need not have reached a stable KTL marker.
                RecordData::TruncateHead { head, .. }
                    if head == info.head && head.position > reader.start() =>
                {
                    pending_head = Some((physical.lsn, head.position));
                    continue;
                }
                _ => continue,
            };
            highest = highest.max(id);
            if physical.position < info.replay_start
                || matches!(physical.data, RecordData::Begin { single: true, .. })
            {
                continue;
            }
            let record = Record {
                lsn: physical.lsn,
                kind: logical_kind(&physical.data)?,
            };
            let node = RecordNode::new(record, Some(KernelTransaction::replay_object(id)), None)?;
            node.set_epoch(epoch);
            self.map.admit(node)?;
        }
        let pending = self.map.pending();
        if pending.len() != info.pending.len()
            || pending.iter().any(|node| {
                node.transaction_id()
                    .is_none_or(|id| !info.pending.contains_key(&id))
            })
        {
            return Err(Error::InvalidInput("missing recovered transaction Begin"));
        }
        if highest > 0 {
            identity::replay(highest)?;
        }
        Ok(pending_head)
    }
}
