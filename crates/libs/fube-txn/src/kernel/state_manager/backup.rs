// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! StateManager.cpp:1518-1701,3104-3155 and CheckpointManager.cpp:672-921.

use super::{
    api_dispatcher, checkpoint_manager::active_providers, CheckpointStorage, ProviderMode,
    StateManager,
};
use crate::{
    kernel::{
        backup_manager::{check_cancel, RestoreToken},
        status::Status,
    },
    storage::StateManagerCheckpoint,
    Cancellation, Error, ReplicaRole, Result,
};
use std::{
    fs::File,
    io,
    path::{Path, PathBuf},
    sync::{atomic::Ordering, Arc},
};

#[derive(Clone, Copy)]
pub(super) enum Transfer {
    Backup,
    Restore,
}

pub(in crate::kernel) struct RestoreInput {
    directory: PathBuf,
    _lock: File,
    lsn: i64,
    rows: Vec<crate::storage::RegistryMetadata>,
    token: RestoreToken,
}

async fn acquire<'a>(
    lock: &'a tokio::sync::Mutex<()>,
    cancel: &Cancellation,
) -> Result<tokio::sync::MutexGuard<'a, ()>> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(Status::Cancelled.error()),
        guard = lock.lock() => Ok(guard),
    }
}

fn lock_directory(directory: &Path, work: &Path) -> Result<File> {
    if !directory.symlink_metadata()?.is_dir()
        || directory.canonicalize()?.starts_with(work.canonicalize()?)
    {
        return Err(Error::InvalidInput(
            "invalid State Manager backup directory",
        ));
    }
    let lock = File::open(directory)?;
    lock.try_lock().map_err(io::Error::from)?;
    Ok(lock)
}

impl StateManager {
    pub(super) async fn transfer_checkpoint(
        &self,
        transfer: Transfer,
        directory: PathBuf,
        cancel: Cancellation,
    ) -> Result<()> {
        check_cancel(&cancel)?;
        let logging = self.logging()?;
        let _life = acquire(&logging.life, &cancel).await?;
        let _activity = logging.cleanup_entry()?;
        let checkpoints = logging.checkpoints().ok_or(Error::Closed)?;
        let _consistent = acquire(&checkpoints.consistency, &cancel).await?;
        let _api = acquire(&checkpoints.state_manager_api, &cancel).await?;
        check_cancel(&cancel)?;
        if logging.restoring.load(Ordering::Acquire) || self.copy_progress().is_some() {
            return Err(Status::InvalidOperation.error());
        }
        match transfer {
            Transfer::Backup => self.backup_state(directory, cancel).await,
            Transfer::Restore => {
                self.checkpoint_storage()?;
                if logging.replica_role() != ReplicaRole::Unknown
                    || logging.gate().is_ok()
                    || checkpoints.checkpoint_active()
                    || logging.faults.is_closing()
                {
                    return Err(Status::InvalidOperation.error());
                }
                self.metadata.check_quiescent()?;
                let input = self.prepare_restore(directory, cancel.clone()).await?;
                self.restore_state(input, cancel).await.map(drop)
            }
        }
    }

    fn checkpoint_storage(&self) -> Result<Arc<CheckpointStorage>> {
        self.checkpoints
            .storage
            .get()
            .cloned()
            .ok_or_else(|| Status::NotImplemented.error())
    }

    // Caller owns the consistency and State Manager API locks, in that order.
    pub(in crate::kernel) async fn backup_state(
        &self,
        directory: PathBuf,
        cancel: Cancellation,
    ) -> Result<()> {
        let storage = self.checkpoint_storage()?;
        let entries = self.checkpoints.backup_snapshot();
        let work = self.work_folder.clone();
        let rows: Vec<_> = entries.iter().map(|(row, _)| row.clone()).collect();
        let (directory, _lock) = tokio::task::spawn_blocking(move || -> Result<_> {
            let lock = lock_directory(&directory, &work)?;
            let files = storage.files.lock().unwrap();
            let files = files.as_ref().ok_or(Error::Closed)?;
            files.check_directory(&work)?;
            files.backup(&directory, &rows)?;
            for row in rows.iter().filter(|r| r.mode == ProviderMode::Active) {
                Self::ensure_work_folder(&directory, row.id)?;
            }
            Ok((directory, lock))
        })
        .await
        .map_err(|_| Error::Closed.uncertain())??;
        check_cancel(&cancel)?;
        api_dispatcher::transfer_checkpoint(&entries, &directory, Transfer::Backup, &cancel)
            .await?;
        check_cancel(&cancel)
    }

    pub(in crate::kernel) async fn prepare_restore(
        &self,
        directory: PathBuf,
        cancel: Cancellation,
    ) -> Result<RestoreInput> {
        let state = self.shared();
        tokio::task::spawn_blocking(move || {
            check_cancel(&cancel)?;
            let lock = lock_directory(&directory, &state.work_folder)?;
            let (lsn, rows) = StateManagerCheckpoint::read_backup(&directory)?;
            check_cancel(&cancel)?;
            // Creation or fsync can fail after the token becomes visible.
            // Fence before attempting either, not just on successful return.
            state.logging()?.fence_restore()?;
            let token = RestoreToken::create(&state)?;
            Ok(RestoreInput {
                directory,
                _lock: lock,
                lsn,
                rows,
                token,
            })
        })
        .await
        .map_err(|_| Error::Closed.uncertain())?
    }

    // Only the logging coordinator may finish the token after promotion.
    pub(in crate::kernel) async fn restore_state(
        &self,
        input: RestoreInput,
        cancel: Cancellation,
    ) -> Result<RestoreToken> {
        let RestoreInput {
            directory,
            _lock,
            lsn,
            rows,
            token,
        } = input;
        let storage = self.checkpoint_storage()?;
        let state = self.shared();
        let result = async {
            check_cancel(&cancel)?;
            self.remove_for_restore(&cancel).await?;
            #[cfg(test)]
            self.logging()?
                .operations
                .backups
                .stage("providers-removed");
            check_cancel(&cancel)?;
            let directory = tokio::task::spawn_blocking(move || -> Result<_> {
                let mut files = storage.files.lock().unwrap();
                let files = files.as_mut().ok_or(Error::Closed)?;
                files.clean_for_restore(&state.work_folder)?;
                state.remove_provider_folders()?;
                #[cfg(test)]
                state
                    .logging()?
                    .operations
                    .backups
                    .stage("registry-removed");
                files.install_backup(&directory, lsn, rows)?;
                #[cfg(test)]
                state
                    .logging()?
                    .operations
                    .backups
                    .stage("registry-installed");
                state.metadata.restore(files.metadata().to_vec())?;
                Ok(directory)
            })
            .await
            .map_err(|_| Error::Closed.uncertain())??;
            check_cancel(&cancel)?;
            let tree = self.open_recovered(true, &self.worker, &cancel).await?;
            api_dispatcher::transfer_checkpoint(&tree, &directory, Transfer::Restore, &cancel)
                .await?;
            check_cancel(&cancel)?;
            api_dispatcher::recover_checkpoint(active_providers(&tree), &cancel).await?;
            check_cancel(&cancel)
        }
        .await;
        result.inspect_err(|_| self.abort_providers())?;
        Ok(token)
    }

    async fn remove_for_restore(&self, cancel: &Cancellation) -> Result<()> {
        self.change_provider_roles(ReplicaRole::None, cancel.clone())
            .await?;
        self.close_providers(cancel).await;
        self.checkpoints.reset_after_close();
        self.metadata.reset_after_close()
    }

    pub(in crate::kernel) async fn cleanup_incomplete_restore(&self) -> Result<()> {
        match self.work_folder.symlink_metadata() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
            Ok(meta) if !meta.is_dir() => {
                return Err(Error::InvalidInput("invalid replica work directory"))
            }
            Ok(_) => {}
        }
        let (files, rows) = StateManagerCheckpoint::open_for_removal(
            &self.work_folder,
            self.identity.0,
            self.identity.1,
        )?;
        self.metadata.restore(rows)?;
        let mut worker = self.worker.clone();
        worker.removing_state = true;
        let cancel = Cancellation::default();
        self.open_recovered(files.current()?.is_some(), &worker, &cancel)
            .await?;
        self.remove_for_restore(&cancel).await?;
        self.delete_work_folder(Some(&files))
    }
}
