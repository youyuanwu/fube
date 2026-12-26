// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h:971-1249. Transfer the current metadata table and the pairs it
//! references. RecoverCheckpoint, not RestoreCheckpoint, opens the index.

use super::{
    open_files, paths, private_size, CopySnapshot, Manifest, MetadataManager, CURRENT, TEMPORARY,
};
use crate::transaction::check_cancel;
use fube_txn::{storage::CheckpointFiles, Cancellation, Error, Result};
use std::{
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

impl CopySnapshot {
    pub(crate) fn backup(&self, directory: &Path, cancel: &Cancellation) -> Result<()> {
        let mut destination = open_files(directory)?;
        transfer(
            &self.directory,
            &mut destination,
            Some(&self.manifest),
            cancel,
        )
    }
}

impl<K> MetadataManager<K> {
    pub(crate) fn restore(&mut self, directory: &Path, cancel: &Cancellation) -> Result<()> {
        if self.current.is_some() || self.staged.is_some() {
            return Err(Error::InvalidInput(
                "TStore restore requires a fresh provider",
            ));
        }
        let backup = File::open(directory)?;
        backup.try_lock_shared().map_err(io::Error::from)?;
        transfer(directory, &mut self.files, None, cancel)
    }
}

fn transfer(
    source: &Path,
    destination: &mut CheckpointFiles,
    expected: Option<&Manifest>,
    cancel: &Cancellation,
) -> Result<()> {
    destination.check()?;
    check_cancel(cancel)?;
    let target = destination.path();
    if fs::read_dir(target)?.next().transpose()?.is_some() {
        return Err(Error::InvalidInput(
            "TStore checkpoint destination is not empty",
        ));
    }
    let directory = File::open(target)?;
    let mut created = Vec::new();
    let result = (|| {
        let staged = target.join(TEMPORARY);
        copy_file(&source.join(CURRENT), &staged, &mut created, cancel)?;
        let manifest = Manifest::read(&staged)?;
        if expected.is_some_and(|published| *published != manifest) {
            return Err(Error::InvalidInput("TStore backup checkpoint changed"));
        }
        for row in manifest.files.values() {
            check_cancel(cancel)?;
            let (key, value) = paths(&source.join(&row.file_name))?;
            private_size(&key)?;
            private_size(&value)?;
        }
        for row in manifest.files.values() {
            let (key, value) = paths(&source.join(&row.file_name))?;
            let (target_key, target_value) = paths(&target.join(&row.file_name))?;
            copy_file(&key, &target_key, &mut created, cancel)?;
            copy_file(&value, &target_value, &mut created, cancel)?;
        }
        directory.sync_all()?;
        check_cancel(cancel)
    })();
    if let Err(error) = result {
        for path in created.into_iter().rev() {
            fs::remove_file(path).map_err(|e| Error::from(e).uncertain())?;
        }
        directory
            .sync_all()
            .map_err(|e| Error::from(e).uncertain())?;
        return Err(error);
    }
    // After publication starts an uncertain rename must retain the pairs.
    destination.publish()
}

fn copy_file(
    source: &Path,
    destination: &Path,
    created: &mut Vec<PathBuf>,
    cancel: &Cancellation,
) -> Result<()> {
    check_cancel(cancel)?;
    let mut remaining = private_size(source)?;
    let mut input = File::open(source)?;
    let mut output = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(destination)?;
    created.push(destination.to_owned());
    while remaining > 0 {
        check_cancel(cancel)?;
        let count = remaining.min(1024 * 1024);
        if io::copy(&mut input.by_ref().take(count), &mut output)? != count {
            return Err(Error::InvalidInput("truncated TStore checkpoint file"));
        }
        remaining -= count;
    }
    output.sync_all()?;
    Ok(())
}
