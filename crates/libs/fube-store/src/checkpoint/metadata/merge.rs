// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! MergeHelper.cpp:73-285 and ConsolidationManager.h:722-1032.

use super::{paths, FileMetadata, Manifest, MetadataManager, MetadataTable, Record, VersionedItem};
use crate::checkpoint::ValueReference;
use fube_txn::{Error, Result};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    os::unix::fs::MetadataExt,
    path::Path,
    sync::{Arc, Weak},
};

pub(super) struct Merge {
    pub(super) retired: Vec<RetiredPair>,
    pub(super) output: Option<u32>,
}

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

impl<K: Ord + 'static> MetadataManager<K> {
    pub(super) fn merge(&mut self, next: Manifest) -> Result<(Manifest, Option<Merge>)> {
        let selected = select(&next.files, |row| {
            let (keys, values) = paths(&self.files.path().join(&row.file_name))?;
            Ok(private_size(&keys)? + private_size(&values)?)
        })?;
        if selected.is_empty() {
            return Ok((next, None));
        }

        // Resolve winners across *all* pairs, including unselected successors.
        // Keep only extents here; the writer verifies one serialized value at a time.
        let MetadataTable {
            mut manifest,
            index,
            values,
        } = MetadataTable::load(self.files.path(), next, self.keys.as_ref(), false)?;
        let mut retired = Vec::new();
        for id in &selected {
            let name = manifest.files.remove(id).unwrap().file_name;
            if !super::owned_name(&name) {
                return Err(Error::InvalidInput("unexpected TStore merge input"));
            }
            retired.push(RetiredPair {
                name,
                readers: self
                    .current()?
                    .values
                    .get(id)
                    .map(Arc::downgrade)
                    .unwrap_or_default(),
            });
        }
        let oldest = manifest
            .files
            .values()
            .map(|row| row.logical_timestamp)
            .min();
        let mut rows = BTreeMap::new();
        for (key, (id, row)) in index {
            if !selected.contains(&id) {
                continue;
            }
            let record = match row.record {
                Record::Inserted(value) => Record::Inserted((id, value)),
                Record::Updated(value) => Record::Updated((id, value)),
                Record::Deleted if oldest.is_some_and(|stamp| stamp < row.logical_timestamp) => {
                    Record::Deleted
                }
                Record::Deleted => continue,
            };
            rows.insert(
                key,
                VersionedItem {
                    version: row.version,
                    record,
                },
            );
        }
        let output = if rows.is_empty() {
            // SF assigns the merge ID and timestamp before writing any keys.
            self.reserve_file()?;
            None
        } else {
            Some(self.write_pair(
                &mut manifest,
                &rows,
                |(id, value): &(u32, ValueReference)| value.read_bytes(&values[id]),
            )?)
        };
        Ok((manifest, Some(Merge { retired, output })))
    }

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

impl<K> MetadataTable<K> {
    pub(crate) fn merged_values(
        &self,
        output: u32,
    ) -> impl Iterator<Item = (&K, i64, Arc<File>, ValueReference)> {
        self.index.iter().filter_map(move |(key, (id, row))| {
            if *id != output {
                return None;
            }
            match row.record {
                Record::Inserted(value) | Record::Updated(value) => {
                    Some((key, row.version, self.values[id].clone(), value))
                }
                Record::Deleted => None,
            }
        })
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
