// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! State Manager CheckpointManager and CheckpointFile::SafeFileReplaceAsync.
//! On Linux every move is followed by a directory sync before the next step.

mod file;

use super::{PhysicalRecord, RecordData, RecoveryPlan, RegistryMetadata};
use crate::{Error, Result};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
use uuid::Uuid;

/// Blocking State Manager registry storage, not a provider factory or replica.
/// Holds an exclusive advisory lock on an existing, trusted replica directory.
pub struct StateManagerCheckpoint {
    directory: File,
    current: PathBuf,
    temporary: PathBuf,
    backup: PathBuf,
    partition: Uuid,
    replica: i64,
    begin: u64,
    lsn: i64,
    rows: Vec<RegistryMetadata>,
    staged: Option<(u64, i64)>,
    failed: bool,
}

fn exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() && metadata.nlink() == 1 => Ok(true),
        Ok(_) => Err(Error::InvalidInput("expected private checkpoint file")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

impl StateManagerCheckpoint {
    /// Recover the selected registry before opening providers. Supply the
    /// authoritative marked log for this replica, never a copy or stale plan.
    /// Only the initial zero-LSN checkpoint can initialize an empty directory.
    pub fn recover(
        directory: &Path,
        partition: Uuid,
        replica: i64,
        plan: &RecoveryPlan<'_>,
    ) -> Result<Self> {
        let path = directory.canonicalize()?;
        let directory = File::open(&path)?;
        if !directory.metadata()?.is_dir() {
            return Err(Error::InvalidInput("expected a replica directory"));
        }
        directory.try_lock().map_err(io::Error::from)?;
        let info = plan.info();
        let mut checkpoint = Self {
            directory,
            current: path.join("StateManager.cpt"),
            temporary: path.join("StateManager.tmp"),
            backup: path.join("StateManager.bkp"),
            partition,
            replica,
            begin: info.begin_checkpoint,
            lsn: info.checkpoint_lsn,
            rows: Vec::new(),
            staged: None,
            failed: false,
        };
        let current = exists(&checkpoint.current)?;
        let temporary = exists(&checkpoint.temporary)?;
        let backup = exists(&checkpoint.backup)?;
        let lsn = checkpoint.lsn;
        if backup {
            checkpoint.read(&checkpoint.backup, 0..=lsn)?;
            // A previous process may have exited between rename and sync.
            checkpoint.directory.sync_all()?;
        }
        if !current && !backup && checkpoint.lsn == 0 {
            if !temporary {
                checkpoint.write_temporary(&file::encode(partition, replica, 0, &[])?)?;
            }
            if !checkpoint.read(&checkpoint.temporary, 0..=0)?.is_empty() {
                return Err(Error::InvalidInput("nonempty initial registry"));
            }
            checkpoint.publish(false, false)?;
        } else if info.complete_checkpoint.is_none() && temporary {
            if current && backup {
                return Err(Error::InvalidInput(
                    "ambiguous State Manager checkpoint files",
                ));
            }
            if current {
                checkpoint.read(&checkpoint.current, 0..=lsn)?;
            }
            checkpoint.rows = checkpoint.read(&checkpoint.temporary, lsn..=lsn)?;
            checkpoint.publish(current, backup)?;
        } else {
            // Without a durable End, even a valid newer temporary file is
            // uncommitted. Without a temp after End, the move must have finished.
            checkpoint.rows = checkpoint.read(&checkpoint.current, lsn..=lsn)?;
            if temporary {
                checkpoint.remove(&checkpoint.temporary)?;
            }
            if backup {
                checkpoint.remove(&checkpoint.backup)?;
            }
        }
        Ok(checkpoint)
    }

    /// LSN of the currently published BeginCheckpoint.
    pub fn checkpoint_lsn(&self) -> i64 {
        self.lsn
    }

    /// Published metadata, including retained soft deletes, never staged rows.
    pub fn metadata(&self) -> &[RegistryMetadata] {
        &self.rows
    }

    /// Persist the snapshot taken at BeginCheckpoint. The caller must not
    /// mark EndCheckpoint until this and provider file preparation succeed.
    pub fn perform_checkpoint(
        &mut self,
        begin: &PhysicalRecord,
        rows: &[RegistryMetadata],
    ) -> Result<()> {
        if self.failed {
            return Err(Error::Closed);
        }
        if !matches!(begin.data, RecordData::BeginCheckpoint { .. })
            || begin.position <= self.begin
            || begin.lsn < self.lsn
            || self.staged.is_some()
        {
            return Err(Error::InvalidInput("invalid registry checkpoint boundary"));
        }
        let bytes = file::encode(self.partition, self.replica, begin.lsn, rows)?;
        self.write_temporary(&bytes)?;
        self.staged = Some((begin.position, begin.lsn));
        Ok(())
    }

    /// Publish the staged registry after the matching marked EndCheckpoint
    /// and normal provider completion. The caller still owns CompleteCheckpoint.
    pub fn complete_checkpoint(&mut self, plan: &RecoveryPlan<'_>) -> Result<()> {
        if self.failed {
            return Err(Error::Closed);
        }
        let info = plan.info();
        if info.complete_checkpoint.is_some()
            || self.staged != Some((info.begin_checkpoint, info.checkpoint_lsn))
            || !exists(&self.temporary)?
            || !exists(&self.current)?
            || exists(&self.backup)?
        {
            return Err(Error::InvalidInput("missing matching registry checkpoint"));
        }
        let rows = self.read(&self.temporary, info.checkpoint_lsn..=info.checkpoint_lsn)?;
        self.publish(true, false)?;
        self.rows = rows;
        self.begin = info.begin_checkpoint;
        self.lsn = info.checkpoint_lsn;
        self.staged = None;
        Ok(())
    }

    fn read(
        &self,
        path: &Path,
        expected: std::ops::RangeInclusive<i64>,
    ) -> Result<Vec<RegistryMetadata>> {
        let mut bytes = Vec::new();
        File::open(path)?
            .take(file::max_size() as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > file::max_size() {
            return Err(Error::ResourceLimit("State Manager checkpoint size"));
        }
        file::decode(&bytes, self.partition, self.replica, expected)
    }

    fn write_temporary(&mut self, bytes: &[u8]) -> Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&self.temporary)?;
        self.failed = true;
        let (body, footer) = bytes.split_at(bytes.len() - super::file_block::FOOTER_SIZE);
        file.write_all(body)
            .and_then(|()| file.sync_data())
            .and_then(|()| file.write_all(footer))
            .and_then(|()| file.sync_all())
            .and_then(|()| self.directory.sync_all())
            .map_err(|e| Error::from(e).uncertain())?;
        self.failed = false;
        Ok(())
    }

    fn publish(&mut self, current: bool, backup: bool) -> Result<()> {
        self.failed = true;
        if current {
            self.rename(&self.current, &self.backup)?;
        }
        self.rename(&self.temporary, &self.current)?;
        if current || backup {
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
