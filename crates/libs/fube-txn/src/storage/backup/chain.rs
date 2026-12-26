// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! BackupFolderInfo.cpp:80-510 and common/BackupVersion.cpp.

use super::{LogReader, Metadata, RecordBody, FULL_METADATA, INCREMENTAL_METADATA, LOG};
use crate::{
    kernel::{backup_manager::check_cancel, status::Status},
    storage::{RecordData, StateManagerCheckpoint},
    BackupOption, BackupVersion, Cancellation, Error, Result,
};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

const MAX_DEPTH: usize = 32;
const MAX_ENTRIES: usize = 65_536;
const MAX_LINKS: usize = 4096;

/// One selected upload. The replica ID may change between uploads.
#[derive(Debug)]
pub struct RestoreLink {
    /// Folder containing this link's metadata and `lr/backup.log`.
    pub directory: PathBuf,
    /// Metadata read during discovery.
    pub metadata: Metadata,
}

impl RestoreLink {
    /// Reopen the selected log and check its declared range against this link.
    /// Drain the reader to verify the current contents of every block.
    pub fn open_log(&self) -> Result<LogReader> {
        let reader = LogReader::open(&self.directory, self.metadata.option)?;
        let properties = reader.properties();
        if properties.start_version != self.metadata.start_version
            || properties.version != self.metadata.version
        {
            return Err(Error::InvalidInput(
                "backup metadata and log range disagree",
            ));
        }
        Ok(reader)
    }
}

/// Ordered full backup and selected incremental suffix. Discovery is read-only;
/// this descriptor does not lock files or authorize a replica restore.
#[derive(Debug)]
pub struct RestoreChain {
    links: Vec<RestoreLink>,
    state_manager: PathBuf,
    checkpoint_lsn: i64,
}

impl RestoreChain {
    /// Scan a private, immutable upload tree and verify the selected chain.
    /// This blocking operation checks cancellation between entries and records.
    /// Provider-specific file contents remain the provider's responsibility.
    pub fn discover(root: &Path, cancel: &Cancellation) -> Result<Self> {
        check_cancel(cancel)?;
        if !root.symlink_metadata()?.is_dir() {
            return Err(Status::InvalidParameter.error());
        }
        let mut folders = Folders::default();
        folders.scan(root, 0, cancel)?;
        let full = folders
            .full
            .ok_or_else(|| Status::MissingFullBackup.error())?;
        let mut links = Vec::with_capacity(folders.incrementals.len() + 1);
        for (directory, option) in std::iter::once((full, BackupOption::Full)).chain(
            folders
                .incrementals
                .into_iter()
                .map(|dir| (dir, BackupOption::Incremental)),
        ) {
            check_cancel(cancel)?;
            let metadata = Metadata::read(&directory, option)?;
            links.push(RestoreLink {
                directory,
                metadata,
            });
        }
        let links = select(links)?;
        let full = &links[0];
        let state_manager = full.directory.join("sm");
        let source = (full.metadata.partition_id, full.metadata.replica_id);
        let (checkpoint_lsn, _) =
            StateManagerCheckpoint::read_backup_for(&state_manager, Some(source))?;
        let mut previous = None;
        for link in &links {
            verify_log(link, previous, checkpoint_lsn, cancel)?;
            previous = Some(link.metadata.version);
        }
        check_cancel(cancel)?;
        Ok(Self {
            links,
            state_manager,
            checkpoint_lsn,
        })
    }

    /// Full backup first, followed by its selected descendants in replay order.
    pub fn links(&self) -> &[RestoreLink] {
        &self.links
    }

    /// The full backup's `sm/` directory, not a destination replica directory.
    pub fn state_manager_directory(&self) -> &Path {
        &self.state_manager
    }

    /// LSN covered by the full backup's registry and provider snapshots.
    pub fn checkpoint_lsn(&self) -> i64 {
        self.checkpoint_lsn
    }

    /// Highest backed-up epoch and LSN, distinct from the checkpoint frontier.
    pub fn version(&self) -> BackupVersion {
        self.links.last().expect("full backup").metadata.version
    }
}

#[derive(Default)]
struct Folders {
    entries: usize,
    full: Option<PathBuf>,
    incrementals: Vec<PathBuf>,
}

impl Folders {
    fn scan(&mut self, directory: &Path, depth: usize, cancel: &Cancellation) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::ResourceLimit("backup folder depth"));
        }
        let mut full = false;
        let mut incremental = false;
        let mut log_directory = false;
        for entry in fs::read_dir(directory)? {
            check_cancel(cancel)?;
            self.entries += 1;
            if self.entries > MAX_ENTRIES {
                return Err(Error::ResourceLimit("backup folder entries"));
            }
            let entry = entry?;
            let kind = entry.file_type()?;
            let name = entry.file_name();
            if kind.is_dir() {
                log_directory |= name == "lr";
                self.scan(&entry.path(), depth + 1, cancel)?;
            } else if !kind.is_file() {
                return Err(Error::InvalidInput("unexpected backup folder entry"));
            } else {
                full |= name == FULL_METADATA;
                incremental |= name == INCREMENTAL_METADATA;
            }
        }
        if full && incremental {
            return Err(Error::InvalidInput("ambiguous backup metadata"));
        }
        if full {
            if self.full.replace(directory.to_owned()).is_some() {
                return Err(Status::InvalidOperation.error());
            }
        } else if incremental {
            if self.incrementals.len() >= MAX_LINKS - 1 {
                return Err(Error::ResourceLimit("backup chain links"));
            }
            self.incrementals.push(directory.to_owned());
        } else if log_directory && directory.join(LOG).try_exists()? {
            return Err(Error::InvalidInput("backup log without metadata"));
        }
        Ok(())
    }
}

fn select(mut links: Vec<RestoreLink>) -> Result<Vec<RestoreLink>> {
    // SF permits retries with equal versions and different IDs. Use the
    // directory as a deterministic tie-breaker, never as a version or parent.
    links.sort_unstable_by(|a, b| {
        let key = |m: &Metadata| (m.version.epoch, m.version.lsn);
        key(&a.metadata)
            .cmp(&key(&b.metadata))
            .then_with(|| a.directory.cmp(&b.directory))
    });
    let full = &links[0].metadata;
    if full.option != BackupOption::Full {
        return Err(Status::InvalidParameter.error());
    }
    if full.parent_backup_id != full.backup_id {
        return Err(Status::InternalDbCorruption.error());
    }
    let mut ids = BTreeSet::new();
    for link in &links {
        let meta = &link.metadata;
        if meta.partition_id != full.partition_id
            || meta.version.epoch.data_loss_number != full.version.epoch.data_loss_number
            || meta.backup_id.is_nil()
            || !ids.insert(meta.backup_id)
        {
            return Err(Status::InvalidParameter.error());
        }
    }

    // Work backwards from the newest state. A broken tip is an error, not
    // permission to silently fall back to a different or shorter chain.
    let mut selected = vec![links.pop().expect("full backup")];
    for candidate in links.into_iter().rev() {
        let child = &selected.last().unwrap().metadata;
        let parent = &candidate.metadata;
        if child.version.lsn < parent.version.lsn {
            return Err(Status::InvalidParameter.error());
        }
        if child.parent_backup_id != parent.backup_id {
            if parent.option == BackupOption::Full {
                return Err(Status::InvalidParameter.error());
            }
            continue;
        }
        if child.version.lsn == parent.version.lsn {
            return Err(Status::InternalDbCorruption.error());
        }
        selected.push(candidate);
    }
    selected.reverse();
    Ok(selected)
}

fn verify_log(
    link: &RestoreLink,
    previous: Option<BackupVersion>,
    checkpoint_lsn: i64,
    cancel: &Cancellation,
) -> Result<()> {
    check_cancel(cancel)?;
    let mut tail = previous.unwrap_or(link.metadata.start_version);
    if previous.is_some()
        && link.metadata.start_version.lsn > tail.lsn
        && link.metadata.start_version.epoch != tail.epoch
    {
        return Err(Error::InvalidInput("incorrect incremental starting epoch"));
    }
    let mut prepared = false;
    let mut ended = false;
    for record in link.open_log()? {
        check_cancel(cancel)?;
        let record = record?;
        match record.data {
            RecordBody::Logical(RecordData::UpdateEpoch { epoch, .. }) => tail.epoch = epoch,
            RecordBody::Logical(_) | RecordBody::Backup(_) => {
                tail.lsn = tail
                    .lsn
                    .checked_add(1)
                    .ok_or_else(|| Status::InternalDbCorruption.error())?;
            }
            RecordBody::BeginCheckpoint { .. } => prepared = record.lsn == checkpoint_lsn,
            RecordBody::EndCheckpoint { stable, .. } => {
                ended = prepared && stable >= checkpoint_lsn;
                prepared = false;
            }
            _ => {}
        }
        if record.lsn != tail.lsn {
            return Err(Error::InvalidInput("discontinuous backup log"));
        }
    }
    if previous.is_none() && !ended {
        return Err(Error::InvalidInput(
            "backup log does not cover the registry checkpoint",
        ));
    }
    if tail != link.metadata.version {
        return Err(Error::InvalidInput("incorrect backup log tail"));
    }
    Ok(())
}
