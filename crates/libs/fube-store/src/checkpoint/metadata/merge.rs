// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! MergeHelper.cpp:73-285 and ConsolidationManager.h:722-1032.

use super::{
    invalid, paths, FileMetadata, Manifest, MetadataManager, MetadataTable, Record, Recovery,
};
use crate::{
    checkpoint::writer::{write_rows, SerializedRow},
    transaction::check_cancel,
    Item, StateSerializer,
};
use fube_txn::{Cancellation, Error, Result};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
};

pub(super) struct RetiredPair {
    pub(super) name: String,
    pub(super) readers: Weak<File>,
}

fn select(
    files: &BTreeMap<u32, FileMetadata>,
    size: impl Fn(&FileMetadata) -> Result<u64>,
) -> Result<BTreeSet<u32>> {
    if files.len() < 3 {
        return Ok(BTreeSet::new());
    }
    let mut buckets: [BTreeSet<u32>; 5] = Default::default();
    let mut sparse = BTreeSet::new();
    let mut total = 0u64;
    let mut has_garbage = false;
    for (&id, file) in files {
        let bytes = size(file)?;
        let class =
            [1 << 20, 16 << 20, 256 << 20, 4 << 30].partition_point(|&limit| bytes >= limit);
        buckets[class].insert(id);
        if buckets[class].len() == 16 {
            return Ok(std::mem::take(&mut buckets[class]));
        }
        let invalid = file.total_entries - file.valid_entries;
        let percent = |n: u64| (n as f32 * 100.0 / file.total_entries as f32) as u32;
        if percent(invalid) > 33 || percent(file.deleted_entries) > 33 {
            sparse.insert(id);
        }
        total = total.saturating_add(bytes);
        has_garbage |= invalid != 0 || file.deleted_entries != 0;
    }
    if sparse.len() >= 3 {
        Ok(sparse)
    } else if total >= 6000 << 20 && has_garbage {
        Ok(files.keys().copied().collect())
    } else {
        Ok(BTreeSet::new())
    }
}

fn private_size(path: &Path) -> Result<u64> {
    let meta = path.symlink_metadata()?;
    if !meta.is_file() || meta.nlink() != 1 {
        return Err(Error::InvalidInput(
            "expected private TStore checkpoint pair",
        ));
    }
    Ok(meta.len())
}

pub(crate) struct MergePlan<K> {
    directory: PathBuf,
    keys: Arc<dyn StateSerializer<K>>,
    sequence: Arc<Mutex<super::FileSequence>>,
    manifest: Manifest,
}

pub(crate) struct PostMerge {
    inputs: Vec<FileMetadata>,
    output: Option<(FileMetadata, Arc<File>)>,
}

impl PostMerge {
    pub(super) fn file(&self, id: u32) -> Option<&Arc<File>> {
        self.output
            .as_ref()
            .filter(|(row, _)| row.file_id == id)
            .map(|(_, file)| file)
    }

    pub(super) fn apply<K>(
        &self,
        next: &mut Manifest,
        current: &MetadataTable<K>,
    ) -> Result<Vec<RetiredPair>> {
        let mut retired = Vec::new();
        let mut invalidated = 0;
        for input in &self.inputs {
            let row = next
                .files
                .get(&input.file_id)
                .filter(|row| {
                    row.file_name == input.file_name && row.valid_entries <= input.valid_entries
                })
                .ok_or(Error::InvalidInput("stale TStore merge input"))?;
            // Writes in checkpoints after the captured prefix can supersede
            // live merge winners. Charge those invalidations to the output.
            invalidated += input.valid_entries - row.valid_entries;
            retired.push(RetiredPair {
                name: row.file_name.clone(),
                readers: current
                    .values
                    .get(&row.file_id)
                    .map(Arc::downgrade)
                    .unwrap_or_default(),
            });
        }
        if let Some((output, _)) = &self.output {
            let mut row = output.clone();
            row.valid_entries = row
                .valid_entries
                .checked_sub(invalidated)
                .ok_or(Error::InvalidInput("invalid TStore merge count"))?;
            if next.files.contains_key(&row.file_id) {
                return Err(Error::InvalidInput("duplicate TStore merge file"));
            }
            next.files.insert(row.file_id, row);
        }
        for input in &self.inputs {
            next.files.remove(&input.file_id);
        }
        Ok(retired)
    }
}

impl<K: Ord + 'static> MetadataManager<K> {
    pub(crate) fn discard_merge(&mut self, merge: PostMerge) {
        if let Some((row, file)) = merge.output {
            self.retired.push(RetiredPair {
                name: row.file_name,
                readers: Arc::downgrade(&file),
            });
        }
    }

    /// Retire the entire published prefix at Complete, using the same reader
    /// pins as compaction but without reading or rewriting cleared values.
    pub(crate) fn clear_prefix(&self) -> Result<PostMerge> {
        Ok(PostMerge {
            inputs: self.current()?.files().values().cloned().collect(),
            output: None,
        })
    }

    pub(crate) fn background_merge(&self) -> Result<MergePlan<K>> {
        let staged = self
            .staged
            .as_ref()
            .ok_or(Error::InvalidInput("missing TStore merge table"))?;
        Ok(self.merge_plan(&staged.manifest))
    }

    pub(super) fn merge_plan(&self, next: &Manifest) -> MergePlan<K> {
        MergePlan {
            directory: self.files.path().to_owned(),
            keys: self.keys.clone(),
            sequence: self.sequence.clone(),
            manifest: next.clone(),
        }
    }
}

impl<K: Ord + 'static> MergePlan<K> {
    pub(crate) fn run(
        self,
        mut folded: Option<&mut BTreeMap<K, Item>>,
        cancel: &Cancellation,
    ) -> Result<Option<PostMerge>> {
        check_cancel(cancel)?;
        let selected = select(&self.manifest.files, |row| {
            check_cancel(cancel)?;
            let (keys, values) = paths(&self.directory.join(&row.file_name))?;
            Ok(private_size(&keys)? + private_size(&values)?)
        })?;
        if selected.is_empty() {
            return Ok(None);
        }
        let (file_id, logical_timestamp) = self.sequence.lock().unwrap().reserve()?;
        // Unselected successors can invalidate selected keys. Prime every
        // cursor before removing the selected pairs from the captured table.
        let mut manifest = self.manifest;
        let keys = self.keys.as_ref();
        let mut recovery =
            Recovery::open(&self.directory, &manifest, keys, false, cancel)?.ok_or_else(invalid)?;
        let mut inputs = Vec::new();
        for id in &selected {
            let row = manifest.files.remove(id).unwrap();
            if !super::owned_name(&row.file_name) {
                return Err(Error::InvalidInput("unexpected TStore merge input"));
            }
            inputs.push(row);
        }
        let oldest = manifest
            .files
            .values()
            .map(|row| row.logical_timestamp)
            .min();
        let mut next_row = || -> Result<Option<SerializedRow>> {
            while let Some((key, id, row)) = recovery.next()? {
                if !selected.contains(&id) {
                    continue;
                }
                if matches!(row.record, Record::Deleted)
                    && oldest.is_none_or(|stamp| stamp >= row.logical_timestamp)
                {
                    continue;
                }
                return SerializedRow::new(&key, row.version, &row.record, keys, |value| {
                    check_cancel(cancel)?;
                    value.read_bytes(&recovery.values[&id])
                })
                .map(Some);
            }
            Ok(None)
        };
        let Some(first) = next_row()? else {
            return Ok(Some(PostMerge {
                inputs,
                output: None,
            }));
        };
        let rows = std::iter::once(Ok(first)).chain(std::iter::from_fn(|| next_row().transpose()));
        let file_name = uuid::Uuid::new_v4().braced().to_string();
        let output = write_rows(
            &self.directory.join(&file_name),
            file_id,
            rows,
            logical_timestamp,
            |mut reader, values| {
                let file = Arc::new(values);
                let total_entries = reader.remaining_keys;
                let deleted_entries = total_entries - reader.remaining_values;
                let mut previous = None;
                while let Some((key, row)) = reader.next(keys, previous.as_ref())? {
                    check_cancel(cancel)?;
                    if let (Some(base), Record::Inserted(reference) | Record::Updated(reference)) =
                        (folded.as_mut(), row.record)
                    {
                        let value = base
                            .get_mut(&key)
                            .filter(|item| item.version == row.version)
                            .and_then(|item| item.value.as_mut())
                            .ok_or(Error::InvalidInput("merged TStore version mismatch"))?;
                        value.relocate(file.clone(), reference);
                    }
                    previous = Some(key);
                }
                Ok((
                    FileMetadata {
                        file_id,
                        file_name,
                        total_entries,
                        valid_entries: total_entries,
                        deleted_entries,
                        logical_timestamp,
                    },
                    file,
                ))
            },
        )?;
        Ok(Some(PostMerge {
            inputs,
            output: Some(output),
        }))
    }
}

impl<K: Ord + 'static> MetadataManager<K> {
    pub(super) fn unlink_pair(&self, name: &str) -> Result<()> {
        let (keys, values) = paths(&self.files.path().join(name))?;
        for path in [keys, values] {
            match path.symlink_metadata() {
                Ok(meta) if meta.is_file() && meta.nlink() == 1 => fs::remove_file(path)?,
                Ok(_) => return Err(Error::InvalidInput("unexpected retired TStore file")),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    pub(crate) fn reap_retired(&mut self) -> Result<()> {
        let mut removed = BTreeSet::new();
        for pair in &self.retired {
            if pair.readers.strong_count() != 0 {
                continue;
            }
            self.unlink_pair(&pair.name)?;
            removed.insert(pair.name.clone());
        }
        if !removed.is_empty() {
            File::open(self.files.path())?.sync_all()?;
            self.retired
                .retain(|pair| !removed.contains(pair.name.as_str()));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files(count: u32) -> BTreeMap<u32, FileMetadata> {
        (1..=count)
            .map(|file_id| {
                (
                    file_id,
                    FileMetadata {
                        file_id,
                        file_name: file_id.to_string(),
                        total_entries: 100,
                        valid_entries: 100,
                        deleted_entries: 0,
                        logical_timestamp: file_id.into(),
                    },
                )
            })
            .collect()
    }

    #[test]
    fn size_policy_requires_garbage_and_includes_the_exact_disk_threshold() {
        let mut table = files(3);
        let size = 2000 << 20;
        assert!(select(&table, |_| Ok(size)).unwrap().is_empty());
        table.get_mut(&2).unwrap().valid_entries -= 1;
        assert!(select(&table, |row| Ok(size - u64::from(row.file_id == 2)))
            .unwrap()
            .is_empty());
        assert_eq!(select(&table, |_| Ok(size)).unwrap(), [1, 2, 3].into());
    }

    #[test]
    fn size_classes_do_not_mix_and_file_count_precedes_invalid_entries() {
        let mut table = files(17);
        for id in 1..=3 {
            table.get_mut(&id).unwrap().valid_entries = 66;
        }
        for limit in [1 << 20, 16 << 20, 256 << 20, 4 << 30] {
            let split = select(&table, |row| Ok(limit - u64::from(row.file_id <= 2))).unwrap();
            assert_eq!(split, [1, 2, 3].into());
            let full = select(&table, |row| Ok(limit - u64::from(row.file_id == 1))).unwrap();
            assert_eq!(full, (2..=17).collect());
        }
    }
}
