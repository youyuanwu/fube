// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! RecoveryManager.cpp:524-649. Restore the same registry, transaction map
//! and writer that will own the next ordered record, without resubmitting redo.

use super::*;
use crate::{
    kernel::{
        identity, log_manager::PendingRemoval, memory_log::Checkpoint,
        state_manager::RecoveryLifetime, transactional_replicator::TransactionalReplicator,
        RecoveredProviders,
    },
    storage::{
        codec::logical_kind, AsyncPhysicalLogWriter, PhysicalLogReader, RecordData, Recovery,
        RecoveryInfo,
    },
};
use fube_log::RvdWriter;
use uuid::Uuid;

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
    // The plan borrows the locked stream throughout redo. Run on a blocking
    // caller and keep the provider session through the replica's Close.
    pub(in crate::kernel) async fn recover_durable(
        container: RvdWriter,
        stream: Uuid,
        replicator: Arc<TransactionalReplicator>,
    ) -> Result<RecoveredProviders> {
        let manager = &replicator.logging;
        let state = &replicator.state_manager;
        if manager.tail() != 0 {
            return Err(Error::InvalidInput("durable open repeated"));
        }
        let reader = PhysicalLogReader::new(container.recovered_logical_stream(stream)?);
        let lifetime = RecoveryLifetime::Kernel(Arc::downgrade(&replicator));
        let Recovery::Replay(plan) = reader.recover()? else {
            // SF RecoveryManager::OpenAsync: open the State Manager but do
            // not redo operations, resume writes or append another marker.
            replicator.open_for_callbacks();
            let (providers, files) =
                RecoveredProviders::resume_removal(state.clone(), lifetime).await?;
            manager
                .log
                .inner
                .resume_removal(PendingRemoval { container, files });
            return Ok(providers);
        };
        let info = plan.info();
        state.ensure_replica_folder()?;
        let files = state.recover_registry(&plan)?;
        manager.map.set_covered(info.checkpoint_lsn);
        let pending_head = manager.restore_chains(&reader, info)?;
        manager.log.restore_progress(info.tail_lsn, &info.vector);
        manager.operations.reset_progress(info.tail_lsn, 0);
        manager.operations.advance_stable(info.stable_lsn);
        replicator.open_for_callbacks();
        let providers = RecoveredProviders::restore(state.clone(), lifetime, &plan).await?;
        let vector = info.vector.clone();
        let completed = Checkpoint::recovered(&reader, info)?;
        let complete = info.complete_checkpoint.is_none();
        let mut writer = AsyncPhysicalLogWriter::resume(container, stream).await?;
        if complete {
            let (record, receipt) = writer.submit(RecordData::CompleteCheckpoint(writer.head()))?;
            if receipt.await? != record.next_position {
                return Err(Error::InvalidInput("invalid recovery completion marker").uncertain());
            }
        }
        manager.log.install_durable(DurableLog {
            writer,
            completed,
            registry: state.registry.clone(),
            files,
            checkpoints: replicator.checkpoints().clone(),
            vector,
            pending_head,
        });
        let recovered = manager.information(InformationEvent::Recovered)?;
        recovered.flush.wait().await.as_ref().clone()?;
        recovered.processing.wait().await.as_ref().clone()?;
        recovered.result.wait().await.as_ref().clone()?;
        // Recovery has ended even though the initial UpdateEpoch precedes ChangeRole.
        manager.set_role(ReplicaRole::Unknown);
        Ok(providers)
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
