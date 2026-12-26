// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! State Manager CheckpointManager and CheckpointFile::SafeFileReplaceAsync.
//! On Linux every move is followed by a directory sync before the next step.

mod file;

use super::{CheckpointFiles, PhysicalRecord, RecordData, RecoveryPlan, RegistryMetadata};
use crate::{Error, Result};
use std::{
    fs::{self, File},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};
use uuid::Uuid;

/// Blocking State Manager registry storage, not a provider factory or replica.
/// Holds an exclusive advisory lock on an existing, trusted replica directory.
pub struct StateManagerCheckpoint {
    files: CheckpointFiles,
    pub(crate) initialized_empty: bool,
    partition: Uuid,
    replica: i64,
    begin: u64,
    lsn: i64,
    rows: Vec<RegistryMetadata>,
    staged: Option<(u64, i64)>,
}

impl StateManagerCheckpoint {
    pub(crate) fn backup(&self, directory: &Path, rows: &[RegistryMetadata]) -> Result<()> {
        self.files.check()?;
        if self.staged.is_some() || fs::read_dir(directory)?.next().transpose()?.is_some() {
            return Err(Error::InvalidInput(
                "invalid registry backup boundary or directory",
            ));
        }
        let bytes = file::encode(self.partition, self.replica, self.lsn, rows)?;
        let mut backup = File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join("backup.chkpt"))?;
        backup.write_all(&bytes)?;
        backup.sync_all()?;
        File::open(directory)?.sync_all()?;
        Ok(())
    }

    pub(crate) fn read_backup(directory: &Path) -> Result<(i64, Vec<RegistryMetadata>)> {
        Self::read_backup_for(directory, None)
    }

    pub(super) fn read_backup_for(
        directory: &Path,
        source: Option<(Uuid, i64)>,
    ) -> Result<(i64, Vec<RegistryMetadata>)> {
        if !directory.symlink_metadata()?.is_dir() {
            return Err(Error::InvalidInput(
                "invalid State Manager backup directory",
            ));
        }
        let path = directory.join("backup.chkpt");
        let meta = path.symlink_metadata()?;
        if !meta.is_file() || meta.nlink() != 1 {
            return Err(Error::InvalidInput("expected private State Manager backup"));
        }
        let (lsn, rows) = file::decode(&Self::read_bytes(&path)?, source, 0..=i64::MAX)?;
        for row in rows
            .iter()
            .filter(|r| r.mode == super::ProviderMode::Active)
        {
            if !directory
                .join(row.id.to_string())
                .symlink_metadata()?
                .is_dir()
            {
                return Err(Error::InvalidInput("invalid provider backup directory"));
            }
        }
        Ok((lsn, rows))
    }

    pub(crate) fn clean_for_restore(&self, directory: &Path) -> Result<()> {
        self.files.clean_for_removal(directory)
    }

    // Native RestoreCheckpointAsync consumes backup.chkpt. Rebind its file
    // identity to the destination without relaxing ordinary reopen checks.
    pub(crate) fn install_backup(
        &mut self,
        directory: &Path,
        lsn: i64,
        rows: Vec<RegistryMetadata>,
    ) -> Result<()> {
        let bytes = file::encode(self.partition, self.replica, lsn, &rows)?;
        self.files.write_temporary(&bytes)?;
        self.files.publish()?;
        fs::remove_file(directory.join("backup.chkpt"))?;
        File::open(directory)?.sync_all()?;
        self.lsn = lsn;
        self.begin = 0;
        self.rows = rows;
        self.staged = None;
        self.initialized_empty = false;
        Ok(())
    }

    fn open_files(directory: &Path) -> Result<CheckpointFiles> {
        CheckpointFiles::open(
            directory,
            "StateManager.cpt",
            "StateManager.tmp",
            "StateManager.bkp",
        )
    }

    pub(crate) fn into_files(self) -> CheckpointFiles {
        self.files
    }

    pub(crate) fn check_directory(&self, directory: &Path) -> Result<()> {
        self.files.check_directory(directory)
    }

    // RemovingState skips log replay and never publishes or recreates a
    // checkpoint. The current file may already have been removed by Clean.
    pub(crate) fn open_for_removal(
        directory: &Path,
        partition: Uuid,
        replica: i64,
    ) -> Result<(CheckpointFiles, Vec<RegistryMetadata>)> {
        let files = Self::open_files(directory)?;
        let rows = match files.current()? {
            Some(path) => Self::read_file(path, partition, replica, 0..=i64::MAX)?,
            None => Vec::new(),
        };
        Ok((files, rows))
    }

    /// Recover the selected registry before opening providers. Supply the
    /// authoritative marked log for this replica, never a copy or stale plan.
    /// Only the initial zero-LSN checkpoint can initialize an empty directory.
    pub fn recover(
        directory: &Path,
        partition: Uuid,
        replica: i64,
        plan: &RecoveryPlan<'_>,
    ) -> Result<Self> {
        let info = plan.info();
        let mut checkpoint = Self {
            files: Self::open_files(directory)?,
            initialized_empty: false,
            partition,
            replica,
            begin: info.begin_checkpoint,
            lsn: info.checkpoint_lsn,
            rows: Vec::new(),
            staged: None,
        };
        let current = checkpoint.files.current()?;
        let temporary = checkpoint.files.temporary()?;
        let backup = checkpoint.files.backup()?;
        let lsn = checkpoint.lsn;
        // After copy-log promotion the old registry belongs to another
        // history. Validate its identity and contents, not its LSN against
        // the replacement. The staged snapshot must still match exactly.
        let previous_max = if plan.completing_first_checkpoint()? {
            i64::MAX
        } else {
            lsn
        };
        if let Some(path) = backup {
            checkpoint.read(path, 0..=previous_max)?;
        }
        if current.is_none() && backup.is_none() && lsn == 0 {
            checkpoint.initialized_empty = true;
            if temporary.is_none() {
                checkpoint
                    .files
                    .write_temporary(&file::encode(partition, replica, 0, &[])?)?;
            }
            if !checkpoint.read_temporary(0)?.is_empty() {
                return Err(Error::InvalidInput("nonempty initial registry"));
            }
            checkpoint.files.publish()?;
        } else if info.complete_checkpoint.is_none() && temporary.is_some() {
            if let Some(path) = current {
                checkpoint.read(path, 0..=previous_max)?;
            }
            checkpoint.rows = checkpoint.read_temporary(lsn)?;
            checkpoint.files.publish()?;
        } else {
            // Without a durable End, even a valid newer temporary file is
            // uncommitted. Without a temp after End, the move must have finished.
            let path = current.ok_or(Error::InvalidInput("missing State Manager checkpoint"))?;
            checkpoint.rows = checkpoint.read(path, lsn..=lsn)?;
            checkpoint.files.cleanup()?;
        }
        Ok(checkpoint)
    }

    /// LSN of the currently published BeginCheckpoint.
    pub fn checkpoint_lsn(&self) -> i64 {
        self.lsn
    }

    pub(crate) fn begin_position(&self) -> u64 {
        self.begin
    }

    pub(crate) fn bind_restored_begin(&mut self, begin: u64, lsn: i64) -> Result<()> {
        if self.begin != 0 || self.lsn != lsn || self.staged.is_some() || begin == 0 {
            return Err(Error::InvalidInput(
                "restored registry and log checkpoint mismatch",
            ));
        }
        self.begin = begin;
        Ok(())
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
        if begin.position <= self.begin || begin.lsn < self.lsn {
            return Err(Error::InvalidInput("invalid registry checkpoint boundary"));
        }
        self.perform_copy_checkpoint(begin, rows)
    }

    // A replacement log has its own positions, independent of the old log.
    pub(crate) fn perform_copy_checkpoint(
        &mut self,
        begin: &PhysicalRecord,
        rows: &[RegistryMetadata],
    ) -> Result<()> {
        self.files.check()?;
        if !matches!(begin.data, RecordData::BeginCheckpoint { .. }) || self.staged.is_some() {
            return Err(Error::InvalidInput("invalid registry checkpoint boundary"));
        }
        let bytes = file::encode(self.partition, self.replica, begin.lsn, rows)?;
        self.files.write_temporary(&bytes)?;
        self.staged = Some((begin.position, begin.lsn));
        Ok(())
    }

    /// Publish the staged registry after the matching marked EndCheckpoint
    /// and normal provider completion. The caller still owns CompleteCheckpoint.
    pub fn complete_checkpoint(&mut self, plan: &RecoveryPlan<'_>) -> Result<()> {
        self.files.check()?;
        let info = plan.info();
        if info.complete_checkpoint.is_some() {
            return Err(Error::InvalidInput("missing matching registry checkpoint"));
        }
        self.publish(info.begin_checkpoint, info.checkpoint_lsn)
    }

    /// Live counterpart to plan-based completion. Only the ordered writer
    /// supplies this record, after observing the EndCheckpoint marker.
    pub(crate) fn complete_marked(&mut self, end: &PhysicalRecord) -> Result<()> {
        let RecordData::EndCheckpoint { begin, stable, .. } = end.data else {
            return Err(Error::InvalidInput("expected marked EndCheckpoint"));
        };
        let (_, lsn) = self
            .staged
            .ok_or(Error::InvalidInput("missing registry prepare"))?;
        if stable < lsn {
            return Err(Error::InvalidInput("unstable registry checkpoint"));
        }
        self.publish(begin, lsn)
    }

    fn publish(&mut self, begin: u64, lsn: i64) -> Result<()> {
        self.files.check()?;
        if self.staged != Some((begin, lsn))
            || self.files.current()?.is_none()
            || self.files.backup()?.is_some()
        {
            return Err(Error::InvalidInput("missing matching registry checkpoint"));
        }
        let rows = self.read_temporary(lsn)?;
        self.files.publish()?;
        self.rows = rows;
        self.begin = begin;
        self.lsn = lsn;
        self.staged = None;
        Ok(())
    }

    fn read(
        &self,
        path: &Path,
        expected: std::ops::RangeInclusive<i64>,
    ) -> Result<Vec<RegistryMetadata>> {
        Self::read_file(path, self.partition, self.replica, expected)
    }

    fn read_file(
        path: &Path,
        partition: Uuid,
        replica: i64,
        expected: std::ops::RangeInclusive<i64>,
    ) -> Result<Vec<RegistryMetadata>> {
        let (_, rows) = file::decode(
            &Self::read_bytes(path)?,
            Some((partition, replica)),
            expected,
        )?;
        Ok(rows)
    }

    fn read_bytes(path: &Path) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        File::open(path)?
            .take(file::max_size() as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > file::max_size() {
            return Err(Error::ResourceLimit("State Manager checkpoint size"));
        }
        Ok(bytes)
    }

    fn read_temporary(&self, lsn: i64) -> Result<Vec<RegistryMetadata>> {
        let path = self
            .files
            .temporary()?
            .ok_or(Error::InvalidInput("missing staged registry"))?;
        self.read(path, lsn..=lsn)
    }
}
