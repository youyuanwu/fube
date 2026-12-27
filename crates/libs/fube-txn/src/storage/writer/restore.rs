// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! LogManager::OpenWithRestoreFilesAsync and LogRecordsMap in Restore mode.

use super::{InformationEvent, PhysicalLogReader, PhysicalLogWriter, RecordData, RecoveryInfo};
use crate::{
    kernel::{backup_manager::check_cancel, memory_log::CHUNK},
    storage::{
        backup::{LogRecord, Metadata, RecordBody, RestoreChain},
        Recovery,
    },
    Cancellation, Epoch, Error, Result,
};
use fube_log::RvdWriter;
use uuid::Uuid;

impl RestoreChain {
    /// Rebuild the selected history in a **new** KTL stream. This blocking
    /// operation never truncates an existing stream or installs provider state.
    /// Use a private staging container: failure can leave a marked prefix and
    /// the caller must discard it, not publish or resume it as a complete log.
    ///
    /// On success, use [`PhysicalLogReader::recover`] for replay against the
    /// matching restored checkpoint. Reconstruction itself invokes no providers.
    pub fn rebuild_log(
        &self,
        container: &mut RvdWriter,
        id: Uuid,
        cancel: &Cancellation,
    ) -> Result<RecoveryInfo> {
        self.rebuild_log_with_read_ahead(container, id, cancel, super::DEFAULT_READ_AHEAD)
    }

    pub(crate) fn rebuild_log_with_read_ahead(
        &self,
        container: &mut RvdWriter,
        id: Uuid,
        cancel: &Cancellation,
        read_ahead: usize,
    ) -> Result<RecoveryInfo> {
        check_cancel(cancel)?;
        let first = self.links()[0].metadata.start_version;
        let mut epoch = first.epoch;
        let mut writer = PhysicalLogWriter::create_copy(container, id, epoch, first.lsn)?;
        for link in self.links() {
            check_cancel(cancel)?;
            if Metadata::read(&link.directory, link.metadata.option)? != link.metadata {
                return Err(Error::InvalidInput(
                    "backup metadata changed since discovery",
                ));
            }
            let mut records = link.open_log()?;
            // create_copy has already marked the initial indexing record at byte zero.
            if link.metadata.option == crate::BackupOption::Full {
                let index = records
                    .next()
                    .transpose()?
                    .ok_or(Error::InvalidInput("empty full backup"))?;
                if index.lsn != first.lsn || index.data != RecordBody::Indexing(epoch) {
                    return Err(Error::InvalidInput("missing initial backup index"));
                }
            }
            for record in records {
                check_cancel(cancel)?;
                writer.restore_record(record?, &mut epoch, self.checkpoint_lsn())?;
                if writer.state.layout.position - writer.flushed_position() >= CHUNK as u64 {
                    writer.flush_restore_batch()?;
                }
            }
            writer.flush_restore_batch()?;
            if writer.state.lsn != link.metadata.version.lsn || epoch != link.metadata.version.epoch
            {
                return Err(Error::InvalidInput(
                    "rebuilt log does not match backup version",
                ));
            }
        }
        drop(writer);
        check_cancel(cancel)?;
        let reader =
            PhysicalLogReader::with_read_ahead(container.recovered_logical_stream(id)?, read_ahead);
        let Recovery::Replay(plan) = reader.recover()? else {
            return Err(Error::InvalidInput("cannot restore a removed replica"));
        };
        let info = plan.into_info();
        if info.head.position != 0
            || info.checkpoint_lsn != self.checkpoint_lsn()
            || info.tail_lsn != self.version().lsn
            || info.vector.last().map(|entry| entry.epoch) != Some(self.version().epoch)
        {
            return Err(Error::InvalidInput("invalid recovered backup frontiers"));
        }
        check_cancel(cancel)?;
        Ok(info)
    }
}

impl PhysicalLogWriter<'_> {
    fn flush_restore_batch(&mut self) -> Result<()> {
        let end = self.state.layout.position;
        if self.flushed_position() != end && self.flush()? != end {
            return Err(Error::InvalidInput("incomplete restore flush").uncertain());
        }
        Ok(())
    }

    fn restore_record(
        &mut self,
        record: LogRecord,
        epoch: &mut Epoch,
        checkpoint_lsn: i64,
    ) -> Result<()> {
        use RecordBody::*;
        let head = self.head();
        // An index inside the original log can cut off the Begin of an
        // older checkpoint or one of its pending transactions. Only the
        // selected checkpoint has a complete replay range in that case.
        if head.lsn > 0
            && record.lsn < checkpoint_lsn
            && matches!(
                record.data,
                BeginCheckpoint { .. } | EndCheckpoint { .. } | CompleteCheckpoint(_)
            )
        {
            return Ok(());
        }
        let data = match record.data {
            Logical(data) => {
                if let RecordData::UpdateEpoch { epoch: next, .. } = data {
                    *epoch = (*epoch).max(next);
                }
                data
            }
            Backup(history) => RecordData::Backup(history),
            Indexing(current) if current == *epoch => RecordData::Indexing(current),
            Indexing(_) => return Err(Error::InvalidInput("backup index epoch mismatch")),
            BeginCheckpoint {
                vector,
                epoch,
                history,
                periodic_times,
                ..
            } => {
                let earliest_pending = self.state.pending.values().map(|p| p.0).min();
                RecordData::BeginCheckpoint {
                    vector,
                    earliest_pending,
                    epoch,
                    history,
                    periodic_times,
                }
            }
            EndCheckpoint { stable, .. } => RecordData::EndCheckpoint {
                head,
                begin: self
                    .state
                    .preparing
                    .ok_or(Error::InvalidInput("missing backup BeginCheckpoint"))?
                    .0,
                stable,
            },
            CompleteCheckpoint(_) => RecordData::CompleteCheckpoint(head),
            TruncateHead { stable, ticks, .. } => RecordData::TruncateHead {
                head,
                stable,
                ticks,
            },
            TruncateTail => RecordData::TruncateTail,
            Information(InformationEvent::RemovingState) => {
                return Err(Error::InvalidInput("cannot restore a removed replica"));
            }
            Information(event) => RecordData::Information(event),
        };
        if self.append_frame(data, true)?.lsn != record.lsn {
            return Err(Error::InvalidInput("discontinuous V2 restore log"));
        }
        Ok(())
    }
}
