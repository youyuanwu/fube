// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! BackupManager.cpp:163-407,905-985,1102-1217. The upload callback never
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
    storage::backup::{write_log, History, LogRange, LogRecord, Metadata},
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

async fn wait<T>(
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
fn prepare(state: &StateManager) -> Result<(PathBuf, File)> {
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
    StateManager::ensure_directory(&path.join("sm"))?;
    Ok((path, lock))
}

fn export(
    reader: Arc<DurableReader>,
    directory: PathBuf,
    (partition_id, replica_id): (Uuid, i64),
    cancel: Cancellation,
) -> Result<(BackupInfo, History)> {
    let mut position = reader.start;
    let mut batch = Vec::new().into_iter();
    let runtime = tokio::runtime::Handle::current();
    let records = std::iter::from_fn(|| {
        if position == reader.end {
            return None;
        }
        Some((|| {
            check_cancel(&cancel)?;
            if batch.len() == 0 {
                batch = runtime.block_on(reader.read(position))?.into_iter();
            }
            let record = batch
                .next()
                .ok_or(Error::InvalidInput("short backup log range"))?;
            position = record.next_position;
            LogRecord::try_from(record)
        })())
    });
    let properties = write_log(&directory, LogRange::Full, records)?;
    drop(reader);
    check_cancel(&cancel)?;
    let size = fs::metadata(directory.join("lr/backup.log"))?.len();
    let backup_id = Uuid::new_v4();
    let info = BackupInfo {
        directory,
        option: BackupOption::Full,
        version: properties.version,
        start_version: properties.start_version,
        backup_id,
        parent_backup_id: backup_id,
    };
    Metadata {
        option: info.option,
        backup_id,
        parent_backup_id: backup_id,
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

    pub(in crate::kernel) async fn full_backup(
        &self,
        handler: Arc<dyn IBackupCallbackHandler>,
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
        let state = self.state_manager.clone();
        let (directory, _lock) = tokio::task::spawn_blocking(move || prepare(&state))
            .await
            .map_err(|_| Error::Closed.uncertain())??;
        let tail = logging.tail();
        logging.flush(Ok(()));
        wait(
            logging.wait_flushed(tail),
            timeout,
            &cancel,
            Status::Timeout,
        )
        .await??;
        let reader = self.capture_full(&directory, timeout, &cancel).await?;
        let identity = self.identity();
        let cancellation = cancel.clone();
        let (info, history) =
            tokio::task::spawn_blocking(move || export(reader, directory, identity, cancellation))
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
