// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! RecoveryManager.cpp:524-649. Restore the same registry, transaction map
//! and writer that will own the next ordered record, without resubmitting redo.

use super::*;
use crate::{
    kernel::{
        identity,
        log_truncation_manager::LogTruncationManager,
        registry::Registry,
        runtime_owner::ProviderOwner,
        state_manager::{RecoveryLifetime, StateManager},
        RecoveredProviders,
    },
    storage::{
        codec::logical_kind, AsyncPhysicalLogWriter, PhysicalLogReader, RecordData, Recovery,
        RecoveryInfo, StateManagerCheckpoint,
    },
    IStateProvider2Factory, IStatefulServicePartition,
};
use fube_log::RvdWriter;
use std::path::Path;
use uuid::Uuid;

impl KernelManager {
    // Blocking scans run on the recovery caller, never on the service reactor.
    // The caller owns the recovered providers until Close and must establish
    // the role and lower binding separately before opening application access.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "persisted replica Open is not enabled")
    )]
    pub(in crate::kernel) async fn recover_durable(
        container: RvdWriter,
        stream: Uuid,
        folder: &Path,
        identity: (Uuid, i64),
        partition: Arc<dyn IStatefulServicePartition>,
        factory: Arc<dyn IStateProvider2Factory>,
        policy: LogTruncationManager,
    ) -> Result<(Arc<ProviderOwner>, RecoveredProviders)> {
        let reader = PhysicalLogReader::new(container.recovered_logical_stream(stream)?);
        let Recovery::Replay(plan) = reader.recover()? else {
            return Err(Error::Closed);
        };
        let info = plan.info();
        let folder = folder.canonicalize()?;
        let files = StateManagerCheckpoint::recover(&folder, identity.0, identity.1, &plan)?;
        let registry = Registry::new(Some(files.metadata().to_vec()), &[])?;
        let directory = ProviderDirectory::preinitialized([], Some(registry.clone()))?;
        registry.metadata.bind(&directory);
        directory.set_local_callbacks(registry.clone());
        let manager = Self::with_tail(
            directory,
            #[cfg(test)]
            Arc::new(ControlledLower::new(
                info.tail_lsn
                    .checked_add(1)
                    .ok_or(Error::ResourceLimit("lower LSN exhausted"))?,
            )),
            ProcessingRole::Recovery,
            info.checkpoint_lsn,
            Arc::new(RetryRuntime::default()),
            info.tail_lsn,
            None,
        );
        manager.set_role(ReplicaRole::Unknown);
        let owner = ProviderOwner::new(manager.clone(), registry.clone(), partition, true);
        let pending_head = manager.restore_chains(&reader, info)?;
        manager.operations.advance_stable(info.stable_lsn);
        owner.read_after.store(info.tail_lsn, Ordering::Release);
        owner.opened.store(true, Ordering::Release);
        let state = StateManager::new(owner.clone(), Some(factory), identity, folder);
        let providers =
            RecoveredProviders::restore(state, RecoveryLifetime::Kernel(owner.clone()), &plan)
                .await?;
        let vector = info.vector.clone();
        let complete = info.complete_checkpoint.is_none();
        let mut writer = AsyncPhysicalLogWriter::resume(container, stream).await?;
        if complete {
            let (record, receipt) = writer.submit(RecordData::CompleteCheckpoint(writer.head()))?;
            if receipt.await? != record.next_position {
                return Err(Error::InvalidInput("invalid recovery completion marker").uncertain());
            }
        }
        manager.log.install_durable(
            &manager,
            DurableLog {
                writer,
                registry,
                files,
                policy,
                vector,
                pending_head,
            },
        );
        let recovered = manager.information(InformationEvent::Recovered)?;
        recovered.flush.wait().await.as_ref().clone()?;
        recovered.processing.wait().await.as_ref().clone()?;
        recovered.result.wait().await.as_ref().clone()?;
        Ok((owner, providers))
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
