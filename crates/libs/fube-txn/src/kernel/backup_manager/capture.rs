// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! BackupManager.cpp:163-407,707-785,905-1382. The upload callback never
//! runs under the checkpoint locks or while pinning the source log.

use super::check_cancel;
use crate::{
    kernel::{
        checkpoint::CheckpointState,
        log_manager::DurableReader,
        record::{Record, RecordKind},
        state_manager::StateManager,
        status::Status,
    },
    storage::{
        backup::{write_log, History, LogProperties, LogRange, LogRecord, Metadata},
        PhysicalRecord, ProgressEntry, ReadWindow, RecordData,
    },
    BackupInfo, BackupOption, Cancellation, Error, IBackupCallbackHandler, ReplicaRole, Result,
    TransactionalReplicator,
};
use std::{
    fs::{self, File},
    future::Future,
    io,
    path::{Path, PathBuf},
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use uuid::Uuid;

pub(super) async fn wait<T>(
    future: impl Future<Output = T>,
    timeout: Option<Duration>,
    cancel: &Cancellation,
    expired: Status,
) -> Result<T> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(Status::Cancelled.error()),
        result = async {
            match timeout {
                Some(limit) => tokio::time::timeout(limit, future).await.map_err(|_| expired.error()),
                None => Ok(future.await),
            }
        } => result,
    }
}

// SF reuses one private working folder per replica. Never follow a replaced
// folder or clear anything outside the known backup layout.
fn prepare(state: &StateManager, option: BackupOption) -> Result<(PathBuf, File)> {
    let (partition, replica) = state.identity;
    let mut path = state.work_folder.with_file_name(partition.to_string());
    StateManager::ensure_directory(&path)?;
    path.push(replica.to_string());
    StateManager::ensure_directory(&path)?;
    path.push("trbackup");
    StateManager::ensure_directory(&path)?;
    let lock = File::open(&path)?;
    lock.try_lock().map_err(io::Error::from)?;
    let mut previous = Vec::new();
    for entry in fs::read_dir(&path)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        match entry.file_name().to_str() {
            Some("sm" | "lr") if kind.is_dir() => {}
            Some("backup.metadata" | "incremental.metadata") if kind.is_file() => {}
            _ => return Err(Error::InvalidInput("unexpected V2 backup directory entry")),
        }
        previous.push((entry.path(), kind));
    }
    for (name, kind) in previous {
        if kind.is_dir() {
            fs::remove_dir_all(name)?;
        } else {
            fs::remove_file(name)?;
        }
    }
    if option == BackupOption::Full {
        StateManager::ensure_directory(&path.join("sm"))?;
    }
    Ok((path, lock))
}

struct Incremental {
    parent: History,
    vector: Vec<ProgressEntry>,
    limit_mb: u64,
}

impl Incremental {
    fn write(
        &self,
        directory: &Path,
        mut records: impl Iterator<Item = Result<PhysicalRecord>>,
    ) -> Result<LogProperties> {
        let previous = self.parent.version;
        let missing = || Status::MissingFullBackup.error();
        // GetIncrementalLogRecordsAsync consumes the first occurrence of the
        // old tail. A new UpdateEpoch can still follow at exactly that LSN.
        loop {
            let record = records.next().transpose()?.ok_or_else(missing)?;
            if record.lsn > previous.lsn {
                return Err(missing());
            }
            if record.lsn == previous.lsn {
                break;
            }
        }
        let mut logical = records.filter_map(|result| match result {
            Err(error) => Some(Err(error)),
            Ok(record) if !record.data.is_logical() => None,
            Ok(record)
                if matches!(record.data, RecordData::UpdateEpoch { epoch, .. }
                if epoch == previous.epoch) =>
            {
                None
            }
            Ok(record) => Some(LogRecord::try_from(record)),
        });
        let first = logical.next().transpose()?.ok_or_else(missing)?;
        // ProgressVector::FindEpoch uses the last entry strictly below the
        // logical LSN, even when the first record is itself an epoch change.
        let starting_epoch = self
            .vector
            .iter()
            .rev()
            .find(|entry| entry.lsn < first.lsn)
            .ok_or_else(missing)?
            .epoch;
        let properties = write_log(
            directory,
            LogRange::Incremental {
                starting_epoch,
                previous_epoch: previous.epoch,
            },
            std::iter::once(Ok(first)).chain(logical),
        )?;
        if properties.version.lsn <= previous.lsn {
            return Err(missing());
        }
        Ok(properties)
    }

    fn accumulated_size(&self, bytes: u64) -> Result<u64> {
        let total = (u64::from(self.parent.size_kb) * 1024)
            .checked_add(bytes)
            .ok_or_else(|| Status::MissingFullBackup.error())?;
        if total.div_ceil(1 << 20) >= self.limit_mb {
            return Err(Status::MissingFullBackup.error());
        }
        Ok(total)
    }
}

fn export(
    reader: Arc<DurableReader>,
    incremental: Option<Incremental>,
    directory: PathBuf,
    (partition_id, replica_id): (Uuid, i64),
    cancel: Cancellation,
) -> Result<(BackupInfo, History)> {
    let mut position = reader.start;
    let mut window = ReadWindow::default();
    let runtime = tokio::runtime::Handle::current();
    let records = std::iter::from_fn(|| {
        if position == reader.end {
            return None;
        }
        Some((|| {
            check_cancel(&cancel)?;
            let record = loop {
                if let Some(record) = reader.cached_record(&window, position)? {
                    break record;
                }
                window = runtime.block_on(reader.read(position))?;
            };
            position = record.next_position;
            Ok(record)
        })())
    });
    let properties = match &incremental {
        Some(chain) => chain.write(&directory, records)?,
        None => write_log(
            &directory,
            LogRange::Full,
            records.map(|r| LogRecord::try_from(r?)),
        )?,
    };
    drop(window);
    drop(reader);
    check_cancel(&cancel)?;
    let size = fs::metadata(directory.join("lr/backup.log"))?.len();
    let backup_id = Uuid::new_v4();
    let (option, parent_backup_id, size) = match incremental {
        Some(chain) => (
            BackupOption::Incremental,
            chain.parent.backup_id,
            chain.accumulated_size(size)?,
        ),
        None => (BackupOption::Full, backup_id, size),
    };
    let info = BackupInfo {
        directory,
        option,
        version: properties.version,
        start_version: properties.start_version,
        backup_id,
        parent_backup_id,
    };
    Metadata {
        option: info.option,
        backup_id,
        parent_backup_id,
        partition_id,
        replica_id,
        start_version: info.start_version,
        version: info.version,
    }
    .write(&info.directory)?;
    let history = History {
        backup_id,
        version: info.version,
        count: properties.count,
        size_kb: size
            .div_ceil(1024)
            .try_into()
            .map_err(|_| Error::ResourceLimit("V2 backup size exceeds marker capacity"))?,
    };
    Ok((info, history))
}

impl TransactionalReplicator {
    fn check_backup_primary(&self, cancel: &Cancellation) -> Result<()> {
        check_cancel(cancel)?;
        if !self.ready.load(Ordering::Acquire)
            || self.logging.replica_role() != ReplicaRole::Primary
            || self.logging.faults.is_closing()
        {
            return Err(Status::NotPrimary.error());
        }
        self.logging.writable()
    }

    async fn capture_full(
        &self,
        directory: &Path,
        timeout: Option<Duration>,
        cancel: &Cancellation,
    ) -> Result<Arc<DurableReader>> {
        let checkpoints = self.checkpoints();
        loop {
            let consistent = wait(
                checkpoints.consistency.lock(),
                timeout,
                cancel,
                Status::Timeout,
            )
            .await?;
            let api = wait(
                checkpoints.state_manager_api.lock(),
                timeout,
                cancel,
                Status::Timeout,
            )
            .await?;
            self.check_backup_primary(cancel)?;
            // Perform publishes the provider list before Complete publishes
            // the matching registry and log descriptor. Let Complete run.
            if let Some(cp) = checkpoints.pending_checkpoint().filter(|cp| {
                !cp.finished.is_completed()
                    && matches!(
                        cp.state(),
                        CheckpointState::Applied
                            | CheckpointState::Completed
                            | CheckpointState::Faulted
                    )
            }) {
                drop(api);
                drop(consistent);
                wait(cp.finished.wait(), timeout, cancel, Status::Timeout)
                    .await?
                    .as_ref()
                    .clone()?;
                continue;
            }
            self.state_manager
                .backup_state(directory.join("sm"), cancel.clone())
                .await?;
            drop(api);
            return self.logging.log.inner.pin_full_backup();
        }
    }

    pub(in crate::kernel) async fn capture_backup(
        &self,
        handler: Arc<dyn IBackupCallbackHandler>,
        option: BackupOption,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<BackupInfo> {
        self.check_backup_primary(&cancel)?;
        let logging = &self.logging;
        let _entry = wait(
            logging.operations.backups.entry.lock(),
            timeout,
            &cancel,
            Status::BackupInProgress,
        )
        .await?;
        self.check_backup_primary(&cancel)?;
        let _activity = logging.cleanup_entry()?;
        let parent = match option {
            BackupOption::Full => None,
            BackupOption::Incremental => Some(logging.operations.backups.parent()?),
            BackupOption::Invalid => return Err(Status::InvalidParameter.error()),
        };
        // An UpdateEpoch can already be ordered at the last flushed LSN.
        // Wait for that exact record, not just its logical sequence number.
        let tail = logging.log.ordered(|inner| inner.tail_flush());
        logging.flush(Ok(()));
        if let Some(tail) = tail {
            wait(tail.wait(), timeout, &cancel, Status::Timeout)
                .await?
                .as_ref()
                .clone()?;
        }
        if let Some(error) = logging.faults.log_error() {
            return Err(error);
        }
        let incremental = if let Some(parent) = parent {
            let (reader, vector) = logging.log.inner.pin_incremental_backup(
                parent.version,
                self.log_settings.enable_incremental_backups_across_replicas,
            )?;
            Some((
                reader,
                Incremental {
                    parent,
                    vector,
                    limit_mb: self
                        .log_settings
                        .max_accumulated_backup_log_mb
                        .min(self.log_settings.effective_stream_mb()),
                },
            ))
        } else {
            None
        };
        let state = self.state_manager.clone();
        let (directory, _lock) = tokio::task::spawn_blocking(move || prepare(&state, option))
            .await
            .map_err(|_| Error::Closed.uncertain())??;
        let (reader, incremental) = match incremental {
            Some((reader, chain)) => (reader, Some(chain)),
            None => (self.capture_full(&directory, timeout, &cancel).await?, None),
        };
        let identity = self.identity();
        let cancellation = cancel.clone();
        let (info, history) = tokio::task::spawn_blocking(move || {
            export(reader, incremental, directory, identity, cancellation)
        })
        .await
        .map_err(|_| Error::Closed.uncertain())??;
        self.check_backup_primary(&cancel)?;
        if logging.stable() < info.version.lsn {
            logging.backup_barrier().await?;
            self.check_backup_primary(&cancel)?;
        }
        if !handler.upload_backup(info.clone(), cancel.clone()).await? {
            return Err(Status::InvalidOperation.error());
        }
        self.check_backup_primary(&cancel)?;
        logging
            .observe_async(
                Record {
                    lsn: -1,
                    kind: RecordKind::Backup(history),
                },
                None,
                None,
            )
            .await?;
        Ok(info)
    }
}
