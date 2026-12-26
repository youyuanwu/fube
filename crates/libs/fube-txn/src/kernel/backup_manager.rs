// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! BackupManager.cpp:113-129,418-555,668-695,1634-1747.

use super::state_manager::StateManager;
use crate::{Error, Result};
use std::{
    fs::{self, File},
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::PathBuf,
};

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
