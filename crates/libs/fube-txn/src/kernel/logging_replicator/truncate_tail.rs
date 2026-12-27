// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! TruncateTailManager.cpp:82-499,752-789. Only the idle copy drain may
//! replace a settled suffix. No provider callback runs under a log mutex.

use super::*;
use crate::{
    storage::{AsyncPhysicalLogWriter, PhysicalLogReader, PhysicalLogWriter, RecordData, Recovery},
    ApplyContext,
};

impl LoggingReplicator {
    pub(in crate::kernel) async fn truncate_tail(&self, target: i64) -> Result<()> {
        let checkpoints = self.checkpoints().ok_or(Error::Closed)?;
        if self.replica_role() != ReplicaRole::IdleSecondary
            || self.faults.is_closing()
            || target < self.stable()
            || checkpoints.checkpoint_active()
        {
            return Err(Status::InvalidOperation.error());
        }
        self.log.validate_tail_cut(target)?;
        self.fence_application();
        checkpoints.stop().await;
        let _consistent = checkpoints.consistency.lock().await;
        let _pause = self.pause_dispatch().await?;
        let writer = self
            .log
            .inner
            .take_idle_writer()
            .await
            .inspect_err(|_| checkpoints.resume())?;
        let manager = self.shared();
        let result = tokio::task::spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(manager.rollback(writer, target))
        })
        .await
        .map_err(|_| Error::Closed.uncertain())
        .and_then(|result| result);
        if let Err(error) = &result {
            self.fence_fault();
            if self.faults.service_error().is_none() {
                self.faults.process_log_error(self.role(), error.clone());
            }
        } else {
            checkpoints.resume();
        }
        result
    }

    async fn rollback(&self, writer: AsyncPhysicalLogWriter, target: i64) -> Result<()> {
        let id = writer.id;
        let read_ahead = writer.read_ahead;
        let mut container = writer.close().await?;
        let plan = PhysicalLogWriter::prepare_tail_cut(&mut container, id, target, read_ahead)?;
        let removed_backup = {
            let (reader, cut) = plan.suffix()?;
            self.undo_suffix(&reader, cut).await?
        };
        plan.apply()?;

        let reader =
            PhysicalLogReader::with_read_ahead(container.recovered_logical_stream(id)?, read_ahead);
        let Recovery::Replay(plan) = reader.recover()? else {
            return Err(Error::Closed.uncertain());
        };
        if plan.info().tail_lsn != target || plan.info().complete_checkpoint.is_none() {
            return Err(Error::InvalidInput("invalid V2 rollback boundary").uncertain());
        }
        self.map.reuse();
        self.dispatcher.reset();
        self.restore_progress(&plan)?;
        self.operations.backups.truncate(target, removed_backup);
        // The retained prefix was already applied before undoing the suffix.
        let pending_head = self.restore_chains(&plan, false).await?;
        let info = plan.into_info();
        self.operations.advance_stable(target);
        let writer =
            AsyncPhysicalLogWriter::resume_with_read_ahead(container, id, read_ahead).await?;
        self.log
            .inner
            .install_truncated(writer, &info, pending_head)
    }

    async fn undo_suffix(&self, reader: &PhysicalLogReader<'_>, cut: u64) -> Result<bool> {
        let mut cursor = reader.end();
        let mut removed_backup = false;
        while cursor > cut {
            let record = reader
                .read_previous(cursor)?
                .ok_or(Error::InvalidInput("missing V2 rollback record"))?;
            cursor = record.position;
            removed_backup |= matches!(record.data, RecordData::Backup(_));
            let Some(batch) = reader.undo_batch(record)? else {
                continue;
            };
            OperationProcessor::process_streamed_batch(
                &self.state_manager,
                ApplyContext::SecondaryFalseProgress,
                batch,
            )
            .await?;
        }
        Ok(removed_backup)
    }
}
