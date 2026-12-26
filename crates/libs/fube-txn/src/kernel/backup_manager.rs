// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! BackupManager.cpp:70-129,163-407,418-555,668-695,1477-1583,1634-1747.

mod capture;
mod restore;

use super::{
    logging_replicator::{Activity, LoggingReplicator, ProcessingRole},
    record::Record,
    state_manager::StateManager,
    status::Status,
};
use crate::{storage::backup::History, Cancellation, Error, Result};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

pub(crate) fn check_cancel(cancel: &Cancellation) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(Status::Cancelled.error());
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Backups {
    progress: Mutex<Progress>,
    entry: tokio::sync::Mutex<()>,
    loss: restore::DataLoss,
    #[cfg(test)]
    pub(super) restore_probe: std::sync::OnceLock<fn(&str)>,
}

#[derive(Default)]
struct Progress {
    completed: Option<(i64, History)>,
    pending: BTreeMap<i64, (History, bool)>,
}

impl Backups {
    #[cfg(test)]
    pub(super) fn stage(&self, stage: &str) {
        if let Some(probe) = self.restore_probe.get() {
            probe(stage);
        }
    }

    fn parent(&self) -> Result<History> {
        self.progress
            .lock()
            .unwrap()
            .completed
            .map(|(_, history)| history)
            .ok_or_else(|| Status::MissingFullBackup.error())
    }

    // Called after fencing primary admission, before retiring the writer.
    pub(super) async fn drain(&self) {
        drop(self.entry.lock().await);
    }

    pub(super) fn start(&self, lsn: i64, history: History, primary: bool) -> Result<()> {
        history.validate_marker(lsn)?;
        let mut state = self.progress.lock().unwrap();
        if state.pending.contains_key(&lsn) {
            return Err(Error::InvalidInput("duplicate V2 backup marker"));
        }
        state.pending.insert(lsn, (history, primary));
        Ok(())
    }

    pub(super) fn settle(&self, lsn: i64, success: bool) {
        let mut state = self.progress.lock().unwrap();
        let (history, _) = state.pending.remove(&lsn).expect("admitted backup marker");
        if success && state.completed.is_none_or(|(last, _)| last < lsn) {
            state.completed = Some((lsn, history));
        }
    }

    pub(super) fn reset(&self, lsn: i64, history: History) {
        *self.progress.lock().unwrap() = Progress {
            completed: (history != History::EMPTY).then_some((lsn, history)),
            pending: BTreeMap::new(),
        };
    }

    pub(super) fn truncate(&self, target: i64, removed_backup: bool) {
        let mut state = self.progress.lock().unwrap();
        // BackupManager::UndoLastCompletedBackupLogRecord never selects an older
        // parent. A second cut without a marker must not resurrect it either.
        if removed_backup {
            state.completed = None;
        } else if let Some((last, _)) = &mut state.completed {
            // On recovery the checkpoint gives us an upper bound, not the
            // original marker LSN. The suffix contained no backup records.
            *last = (*last).min(target);
        }
    }

    pub(super) fn checkpoint(&self, lsn: i64) -> Option<History> {
        let state = self.progress.lock().unwrap();
        if state.completed.is_some_and(|(last, _)| last > lsn) {
            return None;
        }
        if let Some((&pending, &(history, primary))) = state.pending.range(..=lsn).next_back() {
            // A primary must not checkpoint an unconfirmed marker. A secondary's
            // Prepare is fenced behind dispatch of the copied/replicated prefix.
            if state.completed.is_none_or(|(last, _)| last < pending) {
                return (!primary).then_some(history);
            }
        }
        Some(
            state
                .completed
                .map_or(History::EMPTY, |(_, history)| history),
        )
    }
}

impl LoggingReplicator {
    async fn backup_barrier(self: &Arc<Self>) -> Result<()> {
        let mut delay = Duration::ZERO;
        let barrier = loop {
            if self.faults.is_closing()
                || self.role() != ProcessingRole::Primary
                || self.gate().is_err()
            {
                break Err(Status::NotPrimary.error());
            }
            let record = Record::barrier(self.stable());
            let result = if let Some(runtime) = self.runtime() {
                runtime.admit_async(self.clone(), record, None, None).await
            } else {
                self.admit(record, None, None)
            };
            match result {
                Err(error) if Status::ReconfigurationPending.matches(&error) => {
                    delay = (delay + Duration::from_millis(100)).min(Duration::from_secs(5));
                    tokio::time::sleep(delay).await;
                }
                _ => break result,
            }
        };
        self.flush(Ok(()));
        barrier?.result.wait().await.as_ref().clone().map(|_| ())
    }

    // Admission of the marker has already succeeded. The completion owner
    // outlives the observer and must settle both records even on barrier failure.
    pub(super) async fn complete_backup(self: &Arc<Self>, marker: &Activity) -> Result<()> {
        let result = self.backup_barrier().await;
        if let Err(error) = &result {
            // There may be no further group boundary before demotion.
            // A marker has no provider Apply or transaction locks to drain.
            marker.flush.wait().await;
            marker.apply.complete(Err(error.clone()));
        }
        let result = result.and(marker.primary_result().await);
        self.operations
            .backups
            .settle(marker.node.lsn(), result.is_ok());
        result
    }
}

/// Presence, not contents, records an unfinished in-place restore. Dropping
/// the file lock must never signal successful restoration.
pub(super) struct RestoreToken {
    path: PathBuf,
    file: File,
}

impl RestoreToken {
    pub(super) fn create(state: &StateManager) -> Result<Self> {
        Self::open(state, true)?.ok_or(Error::Closed)
    }

    pub(super) fn incomplete(state: &StateManager) -> Result<Option<Self>> {
        Self::open(state, false)
    }

    fn open(state: &StateManager, create: bool) -> Result<Option<Self>> {
        let (partition, replica) = state.identity;
        let mut path = state.work_folder.with_file_name("restore");
        for component in [None, Some(partition.to_string()), Some(replica.to_string())] {
            if let Some(component) = component {
                path.push(component);
            }
            if create {
                StateManager::ensure_directory(&path)?;
            } else {
                match path.symlink_metadata() {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                    Err(e) => return Err(e.into()),
                    Ok(meta) if meta.is_dir() => {}
                    Ok(_) => return Err(Error::InvalidInput("invalid V2 restore directory")),
                }
            }
        }
        let directory = File::open(&path)?;
        path.push("restore.token");
        let file = if create {
            File::options()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)?
        } else {
            match path.symlink_metadata() {
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
                Ok(meta) if meta.is_file() && meta.nlink() == 1 && meta.len() == 0 => {}
                Ok(_) => return Err(Error::InvalidInput("invalid V2 restore token")),
            }
            File::open(&path)?
        };
        file.try_lock().map_err(io::Error::from)?;
        let token = Self { path, file };
        token.check()?;
        if create {
            token.file.sync_all()?;
            directory.sync_all()?;
        }
        Ok(Some(token))
    }

    fn check(&self) -> Result<()> {
        let name = self.path.symlink_metadata()?;
        let locked = self.file.metadata()?;
        if !name.is_file()
            || name.nlink() != 1
            || name.len() != 0
            || (name.dev(), name.ino()) != (locked.dev(), locked.ino())
        {
            return Err(Error::InvalidInput("V2 restore token replaced"));
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<()> {
        self.check()?;
        fs::remove_file(&self.path)?;
        File::open(self.path.parent().unwrap())?
            .sync_all()
            .map_err(|e| Error::from(e).uncertain())
    }
}
