// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h checkpoint callbacks and RecoveryStoreComponent.h key selection.

use super::{
    invalid, metadata_file::Manifest, paths, CheckpointFile, FileMetadata, KeyData, Record,
    StateSerializer, ValueReference, VersionedItem,
};
use fube_txn::{storage::CheckpointFiles, Error, Result};
use std::{
    collections::{btree_map::Entry, BTreeMap, BTreeSet},
    fs::{self, File},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use uuid::Uuid;

mod merge;
use merge::RetiredPair;
pub(crate) use merge::{MergePlan, PostMerge};

fn owned_name(name: &str) -> bool {
    name.starts_with('{') && name.ends_with('}') && Uuid::parse_str(name).is_ok()
}

pub(crate) struct CopySnapshot {
    pub directory: PathBuf,
    pub manifest: Manifest,
    pub values: BTreeMap<u32, Arc<File>>,
}

/// The current checkpoint and its recovered key index. Values stay on disk.
pub struct MetadataTable<K> {
    manifest: Manifest,
    index: BTreeMap<K, (u32, KeyData)>,
    values: BTreeMap<u32, Arc<File>>,
}

struct Staged {
    manifest: Manifest,
    retired: Vec<RetiredPair>,
    delta: Option<(u32, Arc<File>)>,
}

pub(crate) struct DeltaFile<K> {
    keys: BTreeMap<K, KeyData>,
    file: Arc<File>,
}

impl<K> DeltaFile<K> {
    pub fn values(&self) -> impl Iterator<Item = (&K, i64, Arc<File>, ValueReference)> {
        self.keys.iter().filter_map(|(key, row)| match row.record {
            Record::Inserted(value) | Record::Updated(value) => {
                Some((key, row.version, self.file.clone(), value))
            }
            Record::Deleted => None,
        })
    }
}

impl<K: Ord + 'static> MetadataTable<K> {
    /// Published provider checkpoint LSN, independent of the current V2 tail.
    pub fn checkpoint_lsn(&self) -> i64 {
        self.manifest.lsn
    }

    /// All referenced immutable pairs, keyed by file ID.
    pub fn files(&self) -> &BTreeMap<u32, FileMetadata> {
        &self.manifest.files
    }

    /// Live keys in comparer order after resolving every version and deletion.
    pub fn keys(&self) -> impl Iterator<Item = (&K, &KeyData)> {
        self.index.iter().filter_map(|(key, (_, row))| {
            (!matches!(row.record, Record::Deleted)).then_some((key, row))
        })
    }

    /// Verify and deserialize the winning value only. Never fall back to an
    /// older version when its successor is deleted or corrupt.
    pub fn read_value<V: 'static>(
        &self,
        key: &K,
        serializer: &dyn StateSerializer<V>,
    ) -> Result<Option<V>> {
        let Some((id, row)) = self.index.get(key) else {
            return Ok(None);
        };
        match &row.record {
            Record::Deleted => Ok(None),
            Record::Inserted(value) | Record::Updated(value) => {
                value.read(&self.values[id], serializer).map(Some)
            }
        }
    }

    fn load(
        directory: &Path,
        manifest: Manifest,
        keys: &dyn StateSerializer<K>,
        removing: bool,
    ) -> Result<Self> {
        let mut index = BTreeMap::<K, (u32, KeyData)>::new();
        let mut values = BTreeMap::new();
        for row in manifest.files.values() {
            let base = directory.join(&row.file_name);
            let (key_path, value_path) = paths(&base)?;
            for path in [key_path, value_path] {
                let stat = match path.symlink_metadata() {
                    Ok(stat) => stat,
                    // Earlier writers unlinked pairs first. Never rebuild a
                    // partial index or substitute an older version.
                    Err(e) if removing && e.kind() == std::io::ErrorKind::NotFound => {
                        return Ok(Self {
                            manifest: Manifest::default(),
                            index: BTreeMap::new(),
                            values: BTreeMap::new(),
                        });
                    }
                    Err(e) => return Err(e.into()),
                };
                if !stat.is_file() || stat.nlink() != 1 {
                    return Err(Error::InvalidInput(
                        "expected private TStore checkpoint pair",
                    ));
                }
            }
            let pair = CheckpointFile::open(&base, row.file_id, keys)?;
            if pair.keys.len() as u64 != row.total_entries {
                return Err(invalid());
            }
            let mut deleted = 0;
            for (key, data) in pair.keys {
                if data.version > manifest.lsn {
                    return Err(invalid());
                }
                let tombstone = matches!(data.record, Record::Deleted);
                deleted += u64::from(tombstone);
                match index.entry(key) {
                    Entry::Vacant(entry) => {
                        entry.insert((row.file_id, data));
                    }
                    Entry::Occupied(mut entry) => {
                        let (_, old) = entry.get();
                        if data.version == old.version
                            && !(tombstone && matches!(old.record, Record::Deleted))
                        {
                            return Err(Error::InvalidInput(
                                "duplicate live TStore checkpoint version",
                            ));
                        }
                        if (data.version, data.logical_timestamp)
                            > (old.version, old.logical_timestamp)
                        {
                            entry.insert((row.file_id, data));
                        }
                    }
                }
            }
            if deleted != row.deleted_entries {
                return Err(invalid());
            }
            values.insert(row.file_id, Arc::new(pair.values));
        }
        Ok(Self {
            manifest,
            index,
            values,
        })
    }

    pub(crate) fn recovered_items(
        &self,
        keys: &dyn StateSerializer<K>,
    ) -> Result<BTreeMap<K, crate::Item>>
    where
        K: Clone,
    {
        use crate::codec::{Item, Kind, Value};
        let mut items = BTreeMap::new();
        for (key, (id, row)) in &self.index {
            let (kind, reference) = match row.record {
                Record::Inserted(value) => (Kind::Add, value),
                Record::Updated(value) => (Kind::Update, value),
                Record::Deleted => continue,
            };
            items.insert(
                key.clone(),
                Item {
                    kind,
                    version: row.version,
                    key: keys.write(key)?.into(),
                    value: Some(Value::checkpoint(self.values[id].clone(), reference)),
                },
            );
        }
        Ok(items)
    }
}

/// Blocking checkpoint manager for a dedicated provider work directory.
/// As in SF, only the upper layer knows whether an interrupted checkpoint
/// requires Complete before Recover. No V2 log is opened here.
pub struct MetadataManager<K> {
    files: CheckpointFiles,
    keys: Arc<dyn StateSerializer<K>>,
    current: Option<MetadataTable<K>>,
    staged: Option<Staged>,
    retired: Vec<RetiredPair>,
    deltas: usize,
    sequence: Arc<Mutex<FileSequence>>,
}

#[derive(Default)]
struct FileSequence {
    id: u32,
    stamp: u64,
}

impl FileSequence {
    fn reserve(&mut self) -> Result<(u32, u64)> {
        let id = self
            .id
            .checked_add(1)
            .ok_or(Error::ResourceLimit("TStore file ID exhausted"))?;
        let stamp = self
            .stamp
            .checked_add(1)
            .ok_or(Error::ResourceLimit("TStore file stamp exhausted"))?;
        self.id = id;
        self.stamp = stamp;
        Ok((id, stamp))
    }
}

impl<K: Ord + 'static> MetadataManager<K> {
    /// Take exclusive directory ownership without publishing or recovering.
    pub fn open(directory: &Path, keys: Arc<dyn StateSerializer<K>>) -> Result<Self> {
        let files = CheckpointFiles::open(
            directory,
            "current_metadata.sfm",
            "temp_metadata.sfm",
            "backup_metadata.sfm",
        )?;
        Ok(Self {
            files,
            keys,
            current: None,
            staged: None,
            retired: Vec::new(),
            deltas: 0,
            sequence: Arc::default(),
        })
    }

    /// The last recovered or completed table. Perform does not change it.
    pub fn current(&self) -> Result<&MetadataTable<K>> {
        self.files.check()?;
        self.current
            .as_ref()
            .ok_or(Error::InvalidInput("TStore checkpoint not recovered"))
    }

    pub(crate) fn copy_snapshot(&self) -> Result<Arc<CopySnapshot>> {
        let table = self.current()?;
        Ok(Arc::new(CopySnapshot {
            directory: self.files.path().to_owned(),
            manifest: table.manifest.clone(),
            values: table.values.clone(),
        }))
    }

    pub(crate) fn copy_directory(&self) -> Result<&Path> {
        self.files.check()?;
        if self.staged.is_some() {
            return Err(Error::InvalidInput("TStore copy during checkpoint"));
        }
        Ok(self.files.path())
    }

    // Store.h:4654-4705: EndCopy installs a table, not a durable checkpoint.
    pub(crate) fn install_copy(&mut self, manifest: Manifest) -> Result<BTreeMap<K, crate::Item>>
    where
        K: Clone,
    {
        let table =
            MetadataTable::load(self.copy_directory()?, manifest, self.keys.as_ref(), false)?;
        let items = table.recovered_items(self.keys.as_ref())?;
        let old = self.current()?;
        let retired = old
            .files()
            .iter()
            .map(|(id, row)| {
                if !owned_name(&row.file_name) {
                    return Err(Error::InvalidInput("unexpected TStore copy replacement"));
                }
                Ok(RetiredPair {
                    name: row.file_name.clone(),
                    readers: Arc::downgrade(&old.values[id]),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        self.retired.extend(retired);
        self.install_table(table);
        Ok(items)
    }

    /// Recover current, or create an initial empty table at LSN zero. A
    /// temporary file alone never establishes a new checkpoint.
    pub fn recover_checkpoint(&mut self) -> Result<()> {
        self.files.check()?;
        if self.current.is_some() {
            return Err(Error::InvalidInput("TStore checkpoint already recovered"));
        }
        let manifest = if let Some(path) = self.files.current()? {
            Manifest::read(path)?
        } else {
            if self.files.backup()?.is_some() || !self.pair_paths()?.is_empty() {
                return Err(Error::InvalidInput("missing current TStore metadata"));
            }
            let empty = Manifest::default();
            if let Some(path) = self.files.temporary()? {
                if Manifest::read(path)? != empty {
                    return Err(invalid());
                }
            } else {
                self.files.write_temporary(&empty.encode()?)?;
            }
            self.files.publish()?;
            empty
        };
        let table = MetadataTable::load(self.files.path(), manifest, self.keys.as_ref(), false)?;
        self.files.cleanup()?;
        self.trim_files(&table)?;
        self.install_table(table);
        Ok(())
    }

    fn install_table(&mut self, table: MetadataTable<K>) {
        self.deltas = 0;
        let id = table.files().keys().next_back().copied().unwrap_or(0);
        let stamp = table
            .files()
            .values()
            .map(|row| row.logical_timestamp)
            .max()
            .unwrap_or(0);
        self.sequence = Arc::new(Mutex::new(FileSequence { id, stamp }));
        self.current = Some(table);
    }

    // Store.h:2037 treats absent current metadata as an empty checkpoint.
    // During marked removal, leave surviving files untouched until Role None.
    pub(crate) fn recover_for_removal(&mut self) -> Result<()> {
        let manifest = match self.files.current()? {
            Some(path) => Manifest::read(path)?,
            None => Manifest::default(),
        };
        self.current = Some(MetadataTable::load(
            self.files.path(),
            manifest,
            self.keys.as_ref(),
            true,
        )?);
        Ok(())
    }

    /// Persist a prepared, ordered differential including tombstones. An empty
    /// differential still writes the table and participates in consolidation.
    pub fn perform_checkpoint<V: 'static>(
        &mut self,
        prepared_lsn: i64,
        delta: &BTreeMap<K, VersionedItem<V>>,
        values: &dyn StateSerializer<V>,
    ) -> Result<()> {
        self.stage_checkpoint(prepared_lsn, delta, values, true, None)?;
        Ok(())
    }

    pub(crate) fn stage_checkpoint<V: 'static>(
        &mut self,
        prepared_lsn: i64,
        delta: &BTreeMap<K, VersionedItem<V>>,
        values: &dyn StateSerializer<V>,
        synchronous: bool,
        completed: Option<&PostMerge>,
    ) -> Result<Option<DeltaFile<K>>> {
        let current = self.current()?;
        if prepared_lsn < 0 || self.staged.is_some() || self.files.temporary()?.is_some() {
            return Err(Error::InvalidInput("invalid TStore checkpoint prepare"));
        }
        let mut next = current.manifest.clone();
        next.lsn = next.lsn.max(prepared_lsn);
        let mut new_pair = None;
        if !delta.is_empty() {
            for (key, item) in delta {
                if item.version <= 0 || item.version > next.lsn {
                    return Err(invalid());
                }
                let tombstone = matches!(item.record, Record::Deleted);
                if let Some((id, old)) = current.index.get(key) {
                    let live = !matches!(old.record, Record::Deleted);
                    if item.version < old.version
                        || (item.version == old.version && (live || !tombstone))
                    {
                        return Err(Error::InvalidInput("regressing TStore checkpoint version"));
                    }
                    if live {
                        let row = next.files.get_mut(id).ok_or_else(invalid)?;
                        row.valid_entries = row.valid_entries.checked_sub(1).ok_or_else(invalid)?;
                    }
                }
            }
            let identity = self.sequence.lock().unwrap().reserve()?;
            let (row, pair) = Self::write_pair(
                self.files.path(),
                self.keys.as_ref(),
                identity,
                delta,
                |value| values.write(value),
            )?;
            new_pair = Some((
                row.file_id,
                DeltaFile {
                    keys: pair.keys,
                    file: Arc::new(pair.values),
                },
            ));
            next.files.insert(row.file_id, row);
        }
        let merge = (|| {
            let inline =
                if synchronous && self.deltas + 1 == crate::versions::CONSOLIDATION_THRESHOLD {
                    self.merge_plan(&next).run(None, &Default::default())?
                } else {
                    None
                };
            match completed.or(inline.as_ref()) {
                Some(result) => result.apply(&mut next, self.current()?),
                None => Ok(Vec::new()),
            }
        })();
        let retired = match merge {
            Ok(retired) => retired,
            Err(error) => {
                if let Some((id, _)) = new_pair {
                    self.unlink_pair(&next.files[&id].file_name)?;
                    File::open(self.files.path())?.sync_all()?;
                }
                return Err(error);
            }
        };
        self.files.write_temporary(&next.encode()?)?;
        self.staged = Some(Staged {
            manifest: next,
            retired,
            delta: new_pair.as_ref().map(|(id, pair)| (*id, pair.file.clone())),
        });
        Ok(new_pair.map(|(_, pair)| pair))
    }

    fn write_pair<V>(
        directory: &Path,
        keys: &dyn StateSerializer<K>,
        (id, stamp): (u32, u64),
        rows: &BTreeMap<K, VersionedItem<V>>,
        serialize: impl Fn(&V) -> Result<Vec<u8>>,
    ) -> Result<(FileMetadata, CheckpointFile<K>)> {
        let name = Uuid::new_v4().braced().to_string();
        let pair =
            CheckpointFile::create_with(&directory.join(&name), id, rows, keys, serialize, stamp)?;
        Ok((
            FileMetadata {
                file_id: id,
                file_name: name,
                total_entries: rows.len() as u64,
                valid_entries: rows.len() as u64,
                deleted_entries: rows
                    .values()
                    .filter(|item| matches!(item.record, Record::Deleted))
                    .count() as u64,
                logical_timestamp: stamp,
            },
            pair,
        ))
    }

    /// Finish publication after the caller's durable EndCheckpoint. On cold
    /// open this completes the file moves only; Recover loads the live index.
    pub fn complete_checkpoint(&mut self) -> Result<()> {
        self.publish_checkpoint(false, None)?;
        self.reap_retired()
    }

    pub(crate) fn publish_checkpoint(
        &mut self,
        replacing: bool,
        completed: Option<&PostMerge>,
    ) -> Result<()> {
        let Some(path) = self.files.temporary()? else {
            if self.staged.is_some() {
                return Err(Error::InvalidInput("missing staged TStore metadata"));
            }
            return Ok(());
        };
        let next = Manifest::read(path)?;
        if self.current.is_some() && self.staged.as_ref().map(|s| &s.manifest) != Some(&next) {
            return Err(Error::InvalidInput("unexpected staged TStore metadata"));
        }
        for path in [self.files.current()?, self.files.backup()?]
            .into_iter()
            .flatten()
        {
            // Validate both manifests even when their LSNs are incomparable.
            if Manifest::read(path)?.lsn > next.lsn && !replacing {
                return Err(Error::InvalidInput("regressing TStore checkpoint LSN"));
            }
        }
        let mut table = MetadataTable::load(self.files.path(), next, self.keys.as_ref(), false)?;
        if let Some(current) = &self.current {
            // Keep one file identity for all lazy values, including snapshots
            // retained across several metadata swaps.
            for (id, file) in &mut table.values {
                let delta = self
                    .staged
                    .as_ref()
                    .and_then(|s| s.delta.as_ref())
                    .filter(|(file_id, _)| file_id == id)
                    .map(|(_, file)| file);
                if let Some(old) = current
                    .values
                    .get(id)
                    .or(delta)
                    .or_else(|| completed?.file(*id))
                {
                    let a = old.metadata()?;
                    let b = file.metadata()?;
                    if (a.dev(), a.ino()) != (b.dev(), b.ino()) {
                        return Err(Error::InvalidInput("TStore value file replaced"));
                    }
                    *file = old.clone();
                }
            }
        }
        self.files.publish()?;
        if self.current.is_some() {
            self.current = Some(table);
            self.deltas = (self.deltas + 1) % crate::versions::CONSOLIDATION_THRESHOLD;
        }
        if let Some(staged) = self.staged.take() {
            self.retired.extend(staged.retired);
        }
        Ok(())
    }

    // Only native GUID-named files in this directory are owned by this store.
    pub(crate) fn remove_state(mut self) -> Result<()> {
        let paths = self.pair_paths()?;
        for path in &paths {
            let stat = path.symlink_metadata()?;
            if !stat.is_file() || stat.nlink() != 1 {
                return Err(Error::InvalidInput("unexpected TStore checkpoint path"));
            }
        }
        self.current = None;
        let directory = File::open(self.files.path())?;
        for path in [
            self.files.current()?,
            self.files.temporary()?,
            self.files.backup()?,
        ]
        .into_iter()
        .flatten()
        {
            fs::remove_file(path)?;
        }
        directory.sync_all()?;
        for path in paths {
            fs::remove_file(path)?;
        }
        directory.sync_all()?;
        Ok(())
    }

    fn pair_paths(&self) -> Result<Vec<std::path::PathBuf>> {
        let mut pairs = Vec::new();
        for entry in fs::read_dir(self.files.path())? {
            let path = entry?.path();
            if matches!(
                path.extension().and_then(|s| s.to_str()),
                Some("sfk" | "sfv")
            ) && path
                .file_stem()
                .and_then(|s| s.to_str())
                .is_some_and(owned_name)
            {
                pairs.push(path);
            }
        }
        Ok(pairs)
    }

    fn trim_files(&self, table: &MetadataTable<K>) -> Result<()> {
        let names = table
            .files()
            .values()
            .map(|m| m.file_name.as_str())
            .collect::<BTreeSet<_>>();
        let mut removed = false;
        for path in self.pair_paths()? {
            if path
                .file_stem()
                .and_then(|s| s.to_str())
                .is_some_and(|s| !names.contains(s))
            {
                let stat = path.symlink_metadata()?;
                if !stat.is_file() || stat.nlink() != 1 {
                    return Err(Error::InvalidInput("unexpected TStore checkpoint path"));
                }
                fs::remove_file(path)?;
                removed = true;
            }
        }
        if removed {
            File::open(self.files.path())?.sync_all()?;
        }
        Ok(())
    }
}
