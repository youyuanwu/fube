// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! RecoveryStoreComponent.h:166-264 and KeyCheckpointFileAsyncEnumerator::Compare.

use super::{invalid, paths, KeyData, Manifest, Record, StateSerializer};
use crate::{checkpoint::KeyReader, transaction::check_cancel};
use fube_txn::{Cancellation, Error, Result};
use std::{
    cmp::{Ordering, Reverse},
    collections::{BTreeMap, BinaryHeap},
    fs::File,
    os::unix::fs::MetadataExt,
    path::Path,
    sync::Arc,
};

struct Cursor<K> {
    key: K,
    row: KeyData,
    id: u32,
    reader: KeyReader,
}

impl<K: Ord> Cursor<K> {
    fn priority(&self) -> (Reverse<&K>, i64, u64, Reverse<u32>) {
        (
            Reverse(&self.key),
            self.row.version,
            self.row.logical_timestamp,
            Reverse(self.id),
        )
    }
}

impl<K: Ord> Ord for Cursor<K> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.priority().cmp(&other.priority())
    }
}

impl<K: Ord> PartialOrd for Cursor<K> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<K: Ord> PartialEq for Cursor<K> {
    fn eq(&self, other: &Self) -> bool {
        self.priority() == other.priority()
    }
}

impl<K: Ord> Eq for Cursor<K> {}

pub(super) struct Recovery<'a, K> {
    keys: &'a dyn StateSerializer<K>,
    cancel: &'a Cancellation,
    lsn: i64,
    queue: BinaryHeap<Cursor<K>>,
    pub(super) values: BTreeMap<u32, Arc<File>>,
}

impl<'a, K: Ord + 'static> Recovery<'a, K> {
    pub(super) fn open(
        directory: &Path,
        manifest: &Manifest,
        keys: &'a dyn StateSerializer<K>,
        removing: bool,
        cancel: &'a Cancellation,
    ) -> Result<Option<Self>> {
        let mut queue = BinaryHeap::with_capacity(manifest.files.len());
        let mut values = BTreeMap::new();
        for file in manifest.files.values() {
            check_cancel(cancel)?;
            let id = file.file_id;
            let (key_path, value_path) = paths(&directory.join(&file.file_name))?;
            for path in [&key_path, &value_path] {
                let stat = match path.symlink_metadata() {
                    Ok(stat) => stat,
                    Err(e) if removing && e.kind() == std::io::ErrorKind::NotFound => {
                        return Ok(None)
                    }
                    Err(e) => return Err(e.into()),
                };
                if !stat.is_file() || stat.nlink() != 1 {
                    return Err(Error::InvalidInput(
                        "expected private TStore checkpoint pair",
                    ));
                }
            }
            let value_file = File::open(value_path)?;
            let mut reader = KeyReader::new(File::open(key_path)?, &value_file, id)?;
            if reader.remaining_keys != file.total_entries
                || reader.remaining_keys - reader.remaining_values != file.deleted_entries
            {
                return Err(invalid());
            }
            let (key, row) = reader.next(keys, None)?.ok_or_else(invalid)?;
            queue.push(Cursor {
                key,
                row,
                id,
                reader,
            });
            values.insert(id, Arc::new(value_file));
        }
        Ok(Some(Self {
            keys,
            cancel,
            lsn: manifest.lsn,
            queue,
            values,
        }))
    }

    fn pop(&mut self) -> Result<(K, u32, KeyData)> {
        check_cancel(self.cancel)?;
        let Cursor {
            key,
            row,
            id,
            mut reader,
        } = self.queue.pop().expect("nonempty key queue");
        if row.version > self.lsn {
            return Err(invalid());
        }
        if let Some((key, row)) = reader.next(self.keys, Some(&key))? {
            self.queue.push(Cursor {
                key,
                row,
                id,
                reader,
            });
        }
        Ok((key, id, row))
    }

    pub(super) fn next(&mut self) -> Result<Option<(K, u32, KeyData)>> {
        if self.queue.is_empty() {
            return Ok(None);
        }
        let winner = self.pop()?;
        let mut previous = (winner.2.version, matches!(winner.2.record, Record::Deleted));
        while self.queue.peek().is_some_and(|next| next.key == winner.0) {
            let (_, _, row) = self.pop()?;
            let deleted = matches!(row.record, Record::Deleted);
            if row.version == previous.0 && !(deleted && previous.1) {
                return Err(Error::InvalidInput(
                    "duplicate live TStore checkpoint version",
                ));
            }
            previous = (row.version, deleted);
        }
        Ok(Some(winner))
    }
}
