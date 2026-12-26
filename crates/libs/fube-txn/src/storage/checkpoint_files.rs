// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Linux file ownership and sync ordering for SF SafeFileReplace.

use super::file_block::FOOTER_SIZE;
use crate::{Error, Result};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

/// Exclusive ownership of a current, temporary and backup file in one
/// dedicated directory. The caller chooses and validates the checkpoint.
pub struct CheckpointFiles {
    directory: File,
    path: PathBuf,
    current: PathBuf,
    temporary: PathBuf,
    backup: PathBuf,
    failed: bool,
}

impl CheckpointFiles {
    /// Lock an existing trusted directory. All three names must be distinct
    /// single path components. The lock is advisory, not a native SF lease.
    pub fn open(path: &Path, current: &str, temporary: &str, backup: &str) -> Result<Self> {
        if current == temporary
            || temporary == backup
            || current == backup
            || [current, temporary, backup]
                .iter()
                .any(|name| Path::new(name).file_name() != Some(name.as_ref()))
        {
            return Err(Error::InvalidInput("invalid checkpoint file names"));
        }
        let path = path.canonicalize()?;
        let directory = File::open(&path)?;
        if !directory.metadata()?.is_dir() {
            return Err(Error::InvalidInput("expected a checkpoint directory"));
        }
        directory.try_lock().map_err(io::Error::from)?;
        Ok(Self {
            directory,
            current: path.join(current),
            temporary: path.join(temporary),
            backup: path.join(backup),
            path,
            failed: false,
        })
    }

    /// Canonical work directory for associated immutable data files.
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn check_directory(&self, directory: &Path) -> Result<()> {
        let current = directory.symlink_metadata()?;
        let locked = self.directory.metadata()?;
        if !current.is_dir() || (current.dev(), current.ino()) != (locked.dev(), locked.ino()) {
            return Err(Error::InvalidInput("replica work directory changed"));
        }
        Ok(())
    }

    pub(crate) fn clean_for_removal(&self, directory: &Path) -> Result<()> {
        self.check_directory(directory)?;
        for path in [self.temporary()?, self.current()?, self.backup()?]
            .into_iter()
            .flatten()
        {
            self.remove(path)?;
        }
        Ok(())
    }

    /// Reject further work after an uncertain mutation.
    pub fn check(&self) -> Result<()> {
        if self.failed {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }

    fn existing<'a>(&self, path: &'a Path) -> Result<Option<&'a Path>> {
        self.check()?;
        match fs::symlink_metadata(path) {
            Ok(meta) if meta.is_file() && meta.nlink() == 1 => Ok(Some(path)),
            Ok(_) => Err(Error::InvalidInput("expected private checkpoint file")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Published file, if present.
    pub fn current(&self) -> Result<Option<&Path>> {
        self.existing(&self.current)
    }

    /// Staged file, if present.
    pub fn temporary(&self) -> Result<Option<&Path>> {
        self.existing(&self.temporary)
    }

    /// Previous file retained across interrupted replacement, if present.
    pub fn backup(&self) -> Result<Option<&Path>> {
        self.existing(&self.backup)
    }

    /// Create the staged file, flushing its body before its versioned footer.
    pub fn write_temporary(&mut self, bytes: &[u8]) -> Result<()> {
        self.check()?;
        let (body, footer) = bytes
            .split_last_chunk::<FOOTER_SIZE>()
            .ok_or(Error::InvalidInput("missing checkpoint footer"))?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&self.temporary)?;
        self.failed = true;
        file.write_all(body)
            .and_then(|()| file.sync_data())
            .and_then(|()| file.write_all(footer))
            .and_then(|()| file.sync_all())
            .and_then(|()| self.directory.sync_all())
            .map_err(|e| Error::from(e).uncertain())?;
        self.failed = false;
        Ok(())
    }

    /// Publish a validated temporary file. Retain the previous file until
    /// the second rename is durable, including when resuming between moves.
    pub fn publish(&mut self) -> Result<()> {
        let current = self.current()?.is_some();
        let backup = self.backup()?.is_some();
        if self.temporary()?.is_none() || (current && backup) {
            return Err(Error::InvalidInput("invalid checkpoint replacement state"));
        }
        self.failed = true;
        if current {
            self.rename(&self.current, &self.backup)?;
        } else if backup {
            // Resume after the first move, possibly before its directory sync.
            self.directory.sync_all()?;
        }
        self.rename(&self.temporary, &self.current)?;
        if current || backup {
            self.remove(&self.backup)?;
        }
        self.failed = false;
        Ok(())
    }

    /// Discard leftover temporary and backup files only after the caller has
    /// established that current is authoritative and complete.
    pub fn cleanup(&mut self) -> Result<()> {
        if self.current()?.is_none() {
            return Err(Error::InvalidInput("missing current checkpoint"));
        }
        let temporary = self.temporary()?.is_some();
        let backup = self.backup()?.is_some();
        self.failed = true;
        if temporary {
            self.remove(&self.temporary)?;
        }
        if backup {
            self.directory.sync_all()?;
            self.remove(&self.backup)?;
        }
        self.failed = false;
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        fs::rename(from, to)
            .and_then(|()| self.directory.sync_all())
            .map_err(|e| Error::from(e).uncertain())
    }

    fn remove(&self, path: &Path) -> Result<()> {
        fs::remove_file(path)
            .and_then(|()| self.directory.sync_all())
            .map_err(|e| Error::from(e).uncertain())
    }
}
