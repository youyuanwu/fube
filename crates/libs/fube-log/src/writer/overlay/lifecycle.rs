// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! OverlayStreamFS.cpp and OverlayLog::LCEntryCallback.

use super::{
    mbinfo::{self, u32_at, u64_at, Metadata, Section},
    Geometry, LogicalLogWriter, Recovery, RvdWriter, SharedLog, WriteBufferPool, LOGICAL_STREAM,
};
use crate::{
    directory::INVALID_ID, invalid, ErrorKind, LogCreationFlags, LogicalLogOptions, Result, Uuid,
    BLOCK, CHECKPOINT_STREAM_ID,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

const SECTION: usize = 65536;
const ENTRY: usize = 1024;
const ENTRIES: u32 = 63;
const ALIAS_OFFSET: usize = 44;
const PATH_OFFSET: usize = ALIAS_OFFSET + 2 * 129;
const PATH_CHARS: usize = 296;
const DEDICATED: &str = "Winfab Dedicated Logical Log";

mod alias;

#[cfg(test)]
mod tests;

fn stage(_name: &str) {
    #[cfg(test)]
    if std::env::var_os("FUBE_OVERLAY_EXIT_AT").as_deref() == Some(_name.as_ref()) {
        std::process::exit(73);
    }
}

fn require_absent(path: &Path) -> Result<()> {
    match path.symlink_metadata() {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
        Ok(_) => Err(ErrorKind::AlreadyExists.into()),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
enum State {
    Deleted = 0,
    Creating = 1,
    Created = 2,
    Deleting = 3,
}

#[derive(Clone)]
struct Entry {
    id: Uuid,
    index: u32,
    alias: Option<String>,
    path: PathBuf,
    metadata: u32,
    record: u32,
    size: u64,
    state: State,
}

impl Entry {
    fn decode(row: &[u8], index: u32) -> Result<Option<Self>> {
        let id = Uuid::from_bytes_le(row[..16].try_into().unwrap());
        if id.is_nil() {
            return Ok(None);
        }
        if u32_at(row, 16) != index {
            return Err(invalid("KTL overlay entry index mismatch"));
        }
        let state = match u32_at(row, 40) {
            1 => State::Creating,
            2 => State::Created,
            3 => State::Deleting,
            _ => return Err(invalid("invalid KTL overlay disposition")),
        };
        let units: Vec<_> = row[PATH_OFFSET..PATH_OFFSET + PATH_CHARS * 2]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&v| u16::from_le_bytes(v))
            .take_while(|&v| v != 0)
            .collect();
        let entry = Self {
            id,
            index,
            alias: alias::decode(&row[ALIAS_OFFSET..PATH_OFFSET])?,
            state,
            path: String::from_utf16(&units)
                .map_err(|_| invalid("invalid KTL overlay path"))?
                .into(),
            metadata: u32_at(row, 20),
            record: u32_at(row, 24),
            size: u64_at(row, 32),
        };
        entry
            .validate()
            .map_err(|_| invalid("invalid KTL overlay entry"))?;
        Ok(Some(entry))
    }

    fn geometry(&self) -> Geometry {
        Geometry {
            max_streams: 4,
            max_record_size: self.record,
            max_queued_write_depth: self.record,
        }
    }

    fn ring_size(&self) -> Result<u64> {
        self.size
            .checked_add(self.size / 4)
            .filter(|&size| size <= i64::MAX as u64 - u64::from(self.record) - 2 * BLOCK as u64)
            .ok_or_else(|| ErrorKind::InvalidInput.into())
    }

    fn validate(&self) -> Result<()> {
        let path = self.path.to_str().ok_or(ErrorKind::InvalidInput)?;
        if self.id.is_nil()
            || self.id == INVALID_ID
            || self.id == CHECKPOINT_STREAM_ID
            || !self.path.is_absolute()
            || path.contains('\0')
            || path.encode_utf16().count() >= PATH_CHARS
            || self.metadata.checked_add(BLOCK as u32).is_none()
            || !self.metadata.is_multiple_of(BLOCK as u32)
            || self.record < 8 * BLOCK as u32
            || !self.record.is_multiple_of(BLOCK as u32)
            || !self.geometry().valid(self.ring_size()?)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    fn write(&self, catalog: &mut Metadata, count: u32, state: State) -> Result<()> {
        let number = self.index / ENTRIES;
        let mut section = catalog.read(number)?;
        let bytes = &mut section.bytes;
        if bytes.len() != SECTION {
            return Err(invalid("short KTL overlay directory"));
        }
        bytes[256..260].copy_from_slice(&number.to_le_bytes());
        bytes[260..264].copy_from_slice(&count.to_le_bytes());
        bytes[264..268].copy_from_slice(&(count * ENTRIES).to_le_bytes());
        let offset = ENTRY * (1 + (self.index % ENTRIES) as usize);
        let row = &mut bytes[offset..offset + ENTRY];
        if state == State::Creating {
            if row[..16] != [0; 16] {
                return Err(invalid("occupied KTL overlay slot"));
            }
            row.fill(0);
            row[..16].copy_from_slice(&self.id.to_bytes_le());
            row[16..20].copy_from_slice(&self.index.to_le_bytes());
            row[20..24].copy_from_slice(&self.metadata.to_le_bytes());
            row[24..28].copy_from_slice(&self.record.to_le_bytes());
            row[32..40].copy_from_slice(&self.size.to_le_bytes());
            for (dest, ch) in row[PATH_OFFSET..]
                .as_chunks_mut::<2>()
                .0
                .iter_mut()
                .zip(self.path.to_str().unwrap().encode_utf16())
            {
                dest.copy_from_slice(&ch.to_le_bytes());
            }
        } else if row[..16] != self.id.to_bytes_le() {
            return Err(invalid("KTL overlay slot changed"));
        }
        if state == State::Deleted {
            row[..16].fill(0);
        }
        row[ALIAS_OFFSET..PATH_OFFSET].fill(0);
        if let Some(alias) = &self.alias {
            for (dest, unit) in row[ALIAS_OFFSET..PATH_OFFSET]
                .as_chunks_mut::<2>()
                .0
                .iter_mut()
                .zip(alias.encode_utf16())
            {
                dest.copy_from_slice(&unit.to_le_bytes());
            }
        }
        row[40..44].copy_from_slice(&(state as u32).to_le_bytes());
        // Never let a single damaged copy roll an acknowledged Created
        // stream back to Creating (which recovery must delete).
        catalog.write(&mut section)?;
        catalog.write(&mut section)
    }

    fn open_metadata(&self) -> Result<(Metadata, Section)> {
        let metadata = Metadata::open(&self.path, self.metadata + BLOCK as u32, 1)?;
        let section = metadata.read(0)?;
        let actual = u32_at(&section.bytes, 264);
        if u32_at(&section.bytes, 256) != self.metadata
            || u32_at(&section.bytes, 260) as usize > BLOCK - 268
            || (actual != u32::MAX
                && (actual > self.metadata || actual as usize > section.bytes.len() - BLOCK))
        {
            return Err(invalid("invalid KTL dedicated metadata header"));
        }
        Ok((metadata, section))
    }

    fn dedicated(&self) -> Result<RvdWriter> {
        let writer = RvdWriter::resume_inner(&self.path, self.id, Recovery::Overlay)?;
        let stream = writer.dedicated_stream_if_present(&self.path)?;
        let master = writer.master();
        let size = self.ring_size()?.next_multiple_of(u64::from(self.record));
        if stream.is_some_and(|s| s != self.id)
            || (self.state == State::Created && stream.is_none())
            || writer.streams.iter().any(|s| s.kind != LOGICAL_STREAM)
            || writer.geometry() != self.geometry()
            || master.file_size != size + 2 * BLOCK as u64
            || !master.creation_directory.iter().copied().eq(self
                .path
                .to_str()
                .unwrap()
                .encode_utf16())
            || !master
                .log_type
                .iter()
                .copied()
                .eq(DEDICATED.encode_utf16().take(15))
        {
            return Err(invalid("unexpected KTL dedicated file"));
        }
        Ok(writer)
    }

    fn recover(&self, shared: &SharedLog) -> Result<RvdWriter> {
        self.open_metadata()?;
        let writer = self.dedicated()?;
        shared.lock()?.recover_stream(self.id, writer)
    }
}

/// KTL overlay container with persistent, explicitly named dedicated streams.
/// Use trusted directories. Keep the container open for stream lifecycle
/// operations; a live stream retains its own physical locks.
pub struct OverlayLog {
    shared: SharedLog,
    catalog: Metadata,
    count: u32,
    entries: BTreeMap<Uuid, Entry>,
    faulted: bool,
}

impl OverlayLog {
    /// Test for a shared catalog without interpreting a broken link as absence.
    pub fn catalog_exists(path: &Path) -> Result<bool> {
        match mbinfo::path(path).symlink_metadata() {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Create a new shared log and its mirrored `:MBInfo` directory.
    pub fn create_sparse(path: &Path, id: Uuid, size: u64, geometry: Geometry) -> Result<Self> {
        let path = std::path::absolute(path)?;
        require_absent(&mbinfo::path(&path))?;
        let shared = SharedLog::create_sparse(&path, id, size, geometry)?;
        let count = geometry.max_streams.div_ceil(ENTRIES);
        let catalog = Metadata::create(&path, SECTION as u32, count, &vec![0; SECTION])?;
        Ok(Self {
            shared,
            catalog,
            count,
            entries: BTreeMap::new(),
            faulted: false,
        })
    }

    /// Open an existing overlay. Recover complete streams and finish cleanup
    /// of interrupted creates and deletes before returning the container.
    pub fn resume(path: &Path, id: Uuid) -> Result<Self> {
        let shared = SharedLog::resume(path, id)?;
        let count = shared
            .lock()?
            .writer
            .geometry()
            .max_streams
            .div_ceil(ENTRIES);
        let catalog = Metadata::open(path, SECTION as u32, count)?;
        let mut entries = BTreeMap::new();
        let mut paths = BTreeSet::new();
        let mut aliases = BTreeSet::new();
        for number in 0..count {
            let section = catalog.read(number)?;
            let data = &section.bytes;
            if data.len() != SECTION
                || (data[256..268] != [0; 12]
                    && (u32_at(data, 256) != number
                        || u32_at(data, 260) != count
                        || u32_at(data, 264) != count * ENTRIES))
            {
                return Err(invalid("invalid KTL overlay directory header"));
            }
            for (i, row) in data[ENTRY..].as_chunks::<ENTRY>().0.iter().enumerate() {
                if let Some(entry) = Entry::decode(row, number * ENTRIES + i as u32)? {
                    if entry
                        .alias
                        .as_ref()
                        .is_some_and(|name| !aliases.insert(name.clone()))
                        || !paths.insert(entry.path.clone())
                        || entries.insert(entry.id, entry).is_some()
                    {
                        return Err(invalid("duplicate KTL overlay entry"));
                    }
                }
            }
        }
        if shared
            .lock()?
            .writer
            .streams
            .iter()
            .any(|s| s.kind != LOGICAL_STREAM || !entries.contains_key(&s.id))
        {
            return Err(invalid("unregistered KTL shared stream"));
        }
        let mut log = Self {
            shared,
            catalog,
            count,
            entries,
            faulted: false,
        };
        for entry in log.entries.values().filter(|e| e.state == State::Created) {
            entry.recover(&log.shared)?;
        }
        let interrupted: Vec<_> = log
            .entries
            .values()
            .filter(|e| e.state != State::Created)
            .cloned()
            .collect();
        for entry in interrupted {
            log.remove(&entry, None)?;
        }
        Ok(log)
    }

    fn check(&self) -> Result<()> {
        if self.faulted {
            return Err(ErrorKind::BrokenPipe.into());
        }
        self.shared.lock()?.writer.check_writer()
    }

    fn entry(&self, id: Uuid) -> Result<&Entry> {
        self.check()?;
        self.entries
            .get(&id)
            .ok_or_else(|| ErrorKind::NotFound.into())
    }

    /// Configure shared write admission for all streams in this container.
    pub fn set_shared_log_throttle_limit(&self, percent: u32) -> Result<u32> {
        self.shared.set_shared_log_throttle_limit(percent)
    }

    /// Assign a manager's coalescing pool before opening live streams.
    pub fn set_write_buffer_pool(&self, pool: Arc<WriteBufferPool>) -> Result<()> {
        self.shared.set_write_buffer_pool(pool)
    }

    /// Enumerate the durable stream registrations.
    pub fn stream_ids(&self) -> Result<Vec<Uuid>> {
        self.check()?;
        Ok(self.entries.keys().copied().collect())
    }

    /// Validate the shared file before reusing a process-local catalog.
    pub fn check_container(&self, path: &Path, id: Uuid) -> Result<()> {
        self.check()?;
        self.shared.check_staging(path, id)
    }

    /// Remove a private container after its last stream was deleted.
    pub fn remove_empty(&mut self, path: &Path) -> Result<()> {
        self.check()?;
        let shared = self.shared.lock()?;
        if !self.entries.is_empty() || !shared.writer.streams.is_empty() {
            return Err(ErrorKind::WouldBlock.into());
        }
        shared.writer.check_locked_file(path)?;
        self.faulted = true;
        self.catalog.remove(path)?;
        fs::remove_file(path)?;
        File::open(path.parent().ok_or(ErrorKind::InvalidInput)?)?.sync_all()
    }

    /// Create a paired stream. Sizes are in bytes. The dedicated RVD ring
    /// includes KTL's additional 25% beyond the requested stream size.
    pub fn create_logical_stream(
        &mut self,
        id: Uuid,
        path: &Path,
        size: u64,
        max_record_size: u32,
        max_metadata_size: u32,
    ) -> Result<LogicalLogWriter<'static>> {
        let dedicated =
            self.create_container(id, None, path, size, max_record_size, max_metadata_size)?;
        LogicalLogWriter::overlay(&self.shared, id, dedicated)
    }

    /// Register a stream and its optional alias together. Returns the locked
    /// dedicated container for bootstrap through `resume_logical_stream`.
    pub fn create_container(
        &mut self,
        id: Uuid,
        alias: Option<&str>,
        path: &Path,
        size: u64,
        max_record_size: u32,
        max_metadata_size: u32,
    ) -> Result<RvdWriter> {
        self.create_container_with_options(
            id,
            alias,
            path,
            LogicalLogOptions {
                size,
                max_record_size,
                max_metadata_size,
                flags: LogCreationFlags::UseSparseFile,
            },
        )
    }

    /// Register a stream with explicit dedicated file allocation and size limits.
    pub fn create_container_with_options(
        &mut self,
        id: Uuid,
        alias: Option<&str>,
        path: &Path,
        options: LogicalLogOptions,
    ) -> Result<RvdWriter> {
        let LogicalLogOptions {
            size,
            max_record_size,
            max_metadata_size,
            flags,
        } = options;
        self.check()?;
        if let Some(name) = alias {
            if self.resolve_alias(name)?.is_some() {
                return Err(ErrorKind::AlreadyExists.into());
            }
        }
        let path = std::path::absolute(path)?;
        if self.entries.contains_key(&id) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        require_absent(&path)?;
        require_absent(&mbinfo::path(&path))?;
        File::open(path.parent().ok_or(ErrorKind::InvalidInput)?)?;
        let max = self.shared.lock()?.writer.geometry().max_streams - 1;
        if self.entries.len() >= max as usize {
            return Err(ErrorKind::StorageFull.into());
        }
        let used: BTreeSet<_> = self.entries.values().map(|e| e.index).collect();
        let index = (0..self.count * ENTRIES)
            .find(|n| !used.contains(n))
            .ok_or(ErrorKind::StorageFull)?;
        let mut entry = Entry {
            id,
            index,
            alias: alias.map(str::to_owned),
            path,
            size,
            metadata: max_metadata_size,
            record: max_record_size,
            state: State::Creating,
        };
        entry.validate()?;
        self.faulted = true;
        entry.write(&mut self.catalog, self.count, State::Creating)?;
        stage("creating");
        self.shared.create_shared_stream(id)?;
        stage("shared");
        let mut dedicated = RvdWriter::create(
            &entry.path,
            id,
            DEDICATED,
            entry.ring_size()?,
            entry.geometry(),
            flags,
        )?;
        stage("container");
        let mut header = [0; BLOCK];
        header[256..260].copy_from_slice(&max_metadata_size.to_le_bytes());
        header[264..268].copy_from_slice(&u32::MAX.to_le_bytes());
        Metadata::create(&entry.path, max_metadata_size + BLOCK as u32, 1, &header)?;
        stage("metadata");
        dedicated.create_typed_stream(id, LOGICAL_STREAM)?;
        stage("dedicated");
        entry.write(&mut self.catalog, self.count, State::Created)?;
        stage("created");
        entry.state = State::Created;
        self.entries.insert(id, entry);
        self.faulted = false;
        Ok(dedicated)
    }

    /// Open a registered stream without needing the dedicated path or ID.
    pub fn open_logical_stream(&mut self, id: Uuid) -> Result<LogicalLogWriter<'static>> {
        let dedicated = self.open_container(id)?;
        LogicalLogWriter::overlay(&self.shared, id, dedicated)
    }

    /// Reconcile and lock the registered dedicated file for inspection.
    pub fn open_container(&self, id: Uuid) -> Result<RvdWriter> {
        let mut writer = self.entry(id)?.recover(&self.shared)?;
        writer.staging = Some((
            Arc::new(SharedLog {
                inner: self.shared.inner.clone(),
            }),
            false,
        ));
        Ok(writer)
    }

    /// `None` denotes the native never-written sentinel, distinct from empty data.
    pub fn read_stream_metadata(&self, id: Uuid) -> Result<Option<Vec<u8>>> {
        let (_, section) = self.entry(id)?.open_metadata()?;
        let len = u32_at(&section.bytes, 264);
        Ok((len != u32::MAX).then(|| section.bytes[BLOCK..BLOCK + len as usize].to_vec()))
    }

    /// Replace application metadata in the alternate dedicated section.
    pub fn write_stream_metadata(&mut self, id: Uuid, data: &[u8]) -> Result<()> {
        let entry = self.entry(id)?;
        if data.len() > entry.metadata as usize {
            return Err(ErrorKind::InvalidInput.into());
        }
        let (mut metadata, mut section) = entry.open_metadata()?;
        section.bytes.truncate(BLOCK);
        section.bytes[264..268].copy_from_slice(&(data.len() as u32).to_le_bytes());
        section.bytes.extend_from_slice(data);
        metadata.write(&mut section)
    }

    /// Delete only a closed stream. If interrupted, the next resume completes
    /// the removal rather than exposing a partially deleted registration.
    pub fn delete_logical_stream(&mut self, id: Uuid) -> Result<()> {
        let entry = self.entry(id)?.clone();
        self.remove(&entry, None)
    }

    /// Delete while retaining the lock held since the terminal write.
    pub fn delete_locked_stream(&mut self, writer: &RvdWriter) -> Result<()> {
        let entry = self.entry(writer.master().id)?.clone();
        writer.check_dedicated(&entry.path, entry.id)?;
        self.remove(&entry, Some(writer))
    }

    fn remove(&mut self, entry: &Entry, locked: Option<&RvdWriter>) -> Result<()> {
        let id = entry.id;
        if self.shared.lock()?.active.contains_key(&id) {
            return Err(ErrorKind::WouldBlock.into());
        }
        let opened;
        let dedicated = if locked.is_some() {
            locked
        } else {
            opened = match entry.dedicated() {
                Ok(writer) => Some(writer),
                Err(e) if e.kind() == ErrorKind::NotFound && entry.state != State::Created => None,
                Err(e) => return Err(e),
            };
            opened.as_ref()
        };
        let metadata = match entry.open_metadata() {
            Ok((metadata, _)) if dedicated.is_some() => Some(metadata),
            Ok(_) => return Err(invalid("KTL metadata without dedicated file")),
            Err(e) if e.kind() == ErrorKind::NotFound && entry.state != State::Created => None,
            Err(e) => return Err(e),
        };
        self.faulted = true;
        entry.write(&mut self.catalog, self.count, State::Deleting)?;
        stage("deleting");
        if let Some(metadata) = metadata {
            metadata.remove(&entry.path)?;
        }
        stage("removed-metadata");
        self.shared.delete_shared_stream(id)?;
        stage("removed-shared");
        if let Some(writer) = dedicated {
            writer.dedicated_stream_if_present(&entry.path)?;
            fs::remove_file(&entry.path)?;
            File::open(entry.path.parent().unwrap())?.sync_all()?;
        }
        stage("removed-dedicated");
        entry.write(&mut self.catalog, self.count, State::Deleted)?;
        self.entries.remove(&id);
        self.faulted = false;
        Ok(())
    }
}

impl RvdWriter {
    /// Keep the catalog and staging file locked across replay, live writes
    /// and alias replacement without reopening the dedicated file.
    pub fn with_catalog(
        mut self,
        catalog: Arc<Mutex<OverlayLog>>,
        dedicated_only: bool,
    ) -> Result<Self> {
        let shared = {
            let log = catalog.lock().map_err(|_| ErrorKind::BrokenPipe)?;
            let entry = log.entry(self.master().id)?;
            self.check_dedicated(&entry.path, entry.id)?;
            Arc::new(SharedLog {
                inner: log.shared.inner.clone(),
            })
        };
        if let Some((bound, only)) = &mut self.staging {
            if !Arc::ptr_eq(&bound.inner, &shared.inner) {
                return Err(ErrorKind::InvalidInput.into());
            }
            *only = dedicated_only;
        } else {
            self = self.with_staging(shared, dedicated_only)?;
        }
        self.catalog = Some(catalog);
        Ok(self)
    }

    /// Owning catalog for a managed writer; standalone files have none.
    pub fn catalog(&self) -> Option<&Arc<Mutex<OverlayLog>>> {
        self.catalog.as_ref()
    }

    /// Start writing a new, already registered stream or create a standalone
    /// stream. Never bootstrap over an existing physical write.
    pub fn initialize_logical_stream(&mut self, id: Uuid) -> Result<LogicalLogWriter<'_>> {
        if self.catalog.is_none() {
            return self.create_logical_stream(id);
        }
        if self.master().id != id || !self.streams[0].records.is_empty() {
            return Err(ErrorKind::AlreadyExists.into());
        }
        self.resume_logical_stream(id)
    }
}
