// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! KLogManager.cpp:63-183,678-751 and PhysicalLog.cpp:880-1200.
//! New histories use KTL aliases. Existing filename-based histories retain
//! their original publication and recovery protocol.

mod aliases;

use super::{CopyLog, LogManager, Writer};
use crate::{
    kernel::copy_codec::CopyMetadata,
    storage::{AsyncPhysicalLogWriter, PhysicalLogReader, PhysicalLogWriter, Recovery},
    Error, LogSettings, Result,
};
use fube_log::{Geometry, LogCreationFlags, LogicalLogOptions, RvdWriter, SharedLog};
use fube_runtime::OpenMode;
use std::{
    collections::HashMap,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, Weak},
};
use uuid::Uuid;

pub(in crate::kernel) struct LogFiles {
    partition: Uuid,
    current: PathBuf,
    copy: PathBuf,
    backup: PathBuf,
    staging: PathBuf,
    staging_id: Uuid,
    private_staging: bool,
    dedicated_only: bool,
    read_ahead: usize,
    options: LogicalLogOptions,
}

// LogManagerHandle.cpp: default application ID maps to a per-replica
// staging file for the in-process logger, including on Linux.
const DEFAULT_SHARED_ID: Uuid = Uuid::from_u128(0x3ca2ccda_dd0f_49c8_a741_62aac0d4eb62);
const PAIRED: &str = "V2 Overlay";
type StagingLogs = HashMap<PathBuf, Weak<SharedLog>>;

#[test]
fn shared_log_overrides_require_both_a_guid_and_an_absolute_path() {
    for (shared_log_id, path) in [
        (Some(Uuid::new_v4()), None),
        (None, Some("/logs/shared")),
        (Some(Uuid::nil()), Some("/logs/shared")),
        (Some(Uuid::new_v4()), Some("relative")),
    ] {
        let settings = LogSettings {
            shared_log_id,
            shared_log_path: path.map(PathBuf::from),
            ..Default::default()
        };
        assert!(LogFiles::validate(&settings).is_err());
    }
}

fn exists(path: &Path) -> Result<bool> {
    match path.symlink_metadata() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

#[test]
fn logger_settings_require_aligned_kib_and_at_least_sixteen_records() {
    let mut settings = LogSettings {
        max_record_size_kb: 132,
        max_write_queue_depth_kb: 4,
        max_metadata_size_kb: 0,
        ..Default::default()
    };
    assert!(LogFiles::validate(&settings).is_ok());
    for record in [64, 130, 1 << 22] {
        assert!(LogFiles::validate(&LogSettings {
            max_record_size_kb: record,
            ..settings.clone()
        })
        .is_err());
    }
    settings.max_metadata_size_kb = 13;
    assert!(LogFiles::validate(&settings).is_err());
    settings.max_metadata_size_kb = 4;
    settings.max_write_queue_depth_kb = 6;
    assert!(LogFiles::validate(&settings).is_err());
    settings.max_write_queue_depth_kb = 0;
    settings.max_stream_size_mb = 1024;
    settings.optimize_log_for_lower_disk_usage = false;
    settings.max_record_size_kb = 65536;
    assert!(LogFiles::validate(&settings).is_ok());
    settings.max_record_size_kb += 4;
    assert!(LogFiles::validate(&settings).is_err());
}

impl LogFiles {
    pub(in crate::kernel) fn validate(settings: &LogSettings) -> Result<()> {
        let record = settings.max_record_size_kb;
        if record < 128
            || !record.is_multiple_of(4)
            || record.checked_mul(1024).is_none()
            || !settings.max_write_queue_depth_kb.is_multiple_of(4)
            || !settings.max_metadata_size_kb.is_multiple_of(4)
            || settings.max_stream_size_mb > u64::from(u32::MAX)
            || settings.effective_stream_mb() * 1024 < 16 * u64::from(record)
        {
            return Err(Error::InvalidInput(
                "invalid transactional replicator log geometry",
            ));
        }
        match (settings.shared_log_id, &settings.shared_log_path) {
            (None, None) => Ok(()),
            (Some(id), Some(path))
                if !id.is_nil() && path.is_absolute() && path.file_name().is_some() =>
            {
                Ok(())
            }
            _ => Err(Error::InvalidInput(
                "SharedLogId and absolute SharedLogPath must be supplied together",
            )),
        }
    }

    pub(in crate::kernel) fn new(
        folder: &Path,
        (partition, replica): (Uuid, i64),
        settings: &LogSettings,
    ) -> Self {
        let alias = format!("Log_{partition}_{replica}");
        let (staging, staging_id, private_staging) =
            match (&settings.shared_log_path, settings.shared_log_id) {
                (Some(path), Some(id)) if id != DEFAULT_SHARED_ID => (path.clone(), id, false),
                _ => (
                    folder.with_file_name(format!("{partition}_{replica}.stlog")),
                    partition,
                    true,
                ),
            };
        Self {
            partition,
            current: folder.with_file_name(format!("{alias}.SFLog")),
            copy: folder.with_file_name(format!("{alias}_Copy.SFLog")),
            backup: folder.with_file_name(format!("{alias}_Backup.SFLog")),
            staging,
            staging_id,
            private_staging,
            dedicated_only: settings.optimize_for_local_ssd,
            read_ahead: settings.read_ahead_bytes(),
            options: LogicalLogOptions {
                size: settings.effective_stream_mb() << 20,
                max_record_size: settings.max_record_size_kb * 1024,
                // PhysicalLog::OnCreateAndOpenLogicalLogAsync uses the KTL
                // metadata default, not the replicator's MaxMetadataSizeInKB.
                max_metadata_size: 4096,
                flags: if settings.optimize_log_for_lower_disk_usage {
                    LogCreationFlags::UseSparseFile
                } else {
                    LogCreationFlags::UseNonSparseFile
                },
            },
        }
    }

    fn staging(&self, create: bool) -> Result<Arc<SharedLog>> {
        static LOGS: OnceLock<Mutex<StagingLogs>> = OnceLock::new();
        let path = self.staging_path()?;
        let mut logs = LOGS.get_or_init(Mutex::default).lock().unwrap();
        logs.retain(|_, log| log.strong_count() != 0);
        if let Some(log) = logs.get(&path).and_then(Weak::upgrade) {
            drop(logs);
            log.check_staging(&path, self.staging_id)?;
            return Ok(log);
        }
        let log = match SharedLog::resume(&path, self.staging_id) {
            Err(e) if create && e.kind() == io::ErrorKind::NotFound => SharedLog::create_sparse(
                &path,
                self.staging_id,
                256 << 20,
                Self::staging_geometry(),
            )?,
            result => result?,
        };
        log.check_staging(&path, self.staging_id)?;
        let log = Arc::new(log);
        logs.insert(path, Arc::downgrade(&log));
        Ok(log)
    }

    fn staging_geometry() -> Geometry {
        Geometry {
            max_streams: 256,
            ..Geometry::default()
        }
    }

    fn staging_path(&self) -> Result<PathBuf> {
        let path = std::path::absolute(&self.staging)?;
        for alias in [&self.current, &self.copy, &self.backup] {
            if path == std::path::absolute(alias)? {
                return Err(Error::InvalidInput(
                    "KTL staging path conflicts with a replica log",
                ));
            }
        }
        Ok(path)
    }
}

impl LogManager {
    // The secondary drain is the only producer during copy. A marked
    // receipt can wake it before the writer has returned from maintenance.
    pub(in crate::kernel) async fn take_idle_writer(&self) -> Result<AsyncPhysicalLogWriter> {
        loop {
            let idle = self.changed.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            {
                let mut state = self.state.lock().unwrap();
                if state.flushed != state.ordered.len() || state.removal.is_some() {
                    return Err(Error::InvalidInput("unflushed V2 log switch"));
                }
                let disk = state.durable.as_mut().ok_or(Error::Closed)?;
                if !disk.running {
                    if disk.frame.is_some()
                        || disk.readers.iter().any(|pin| pin.strong_count() != 0)
                    {
                        return Err(Error::InvalidInput("busy V2 log switch"));
                    }
                    return disk.writer.take().ok_or(Error::Closed);
                }
            }
            idle.await;
        }
    }

    pub(in crate::kernel) async fn create_copy_log(
        &self,
        files: LogFiles,
        metadata: &CopyMetadata,
    ) -> Result<()> {
        let current = self.take_idle_writer().await?.close().await?;
        let (copy, container) = tokio::task::spawn_blocking({
            let checkpoint = metadata.checkpoint;
            let upto = metadata.upto;
            move || -> Result<_> {
                let container = files.create_copy(&current)?;
                Ok((
                    CopyLog {
                        files,
                        current,
                        checkpoint,
                        upto,
                    },
                    container,
                ))
            }
        })
        .await
        .map_err(|_| Error::Closed.uncertain())??;
        let writer = AsyncPhysicalLogWriter::create_copy(
            container,
            metadata.starting_epoch,
            metadata.starting,
            copy.files.read_ahead,
        )
        .await?;
        let mut state = self.state.lock().unwrap();
        let mut disk = state.durable.take().ok_or(Error::Closed)?;
        disk.head = writer.head();
        disk.marked_end = writer.tail_position();
        disk.reader = writer.reader();
        disk.writer = Some(writer);
        disk.copy = Some(copy);
        disk.completed = None;
        disk.backup_start = None;
        disk.preparing = None;
        disk.pending_head = None;
        disk.checkpoints.head_reclaimed();
        disk.vector = metadata.vector.clone();
        *state = Writer {
            flushed_lsn: metadata.starting,
            durable: Some(disk),
            ..Writer::default()
        };
        Ok(())
    }

    pub(in crate::kernel) async fn rename_copy_log(&self) -> Result<()> {
        let writer = self.take_idle_writer().await?;
        let copy = self
            .state
            .lock()
            .unwrap()
            .durable
            .as_mut()
            .and_then(|disk| disk.copy.take())
            .ok_or(Error::InvalidInput("missing V2 copy log"))?;
        let container = writer.close().await?;
        let read_ahead = copy.files.read_ahead;
        let (container, id) = tokio::task::spawn_blocking(move || -> Result<_> {
            let id = copy
                .files
                .replace(&copy.current, &container, copy.checkpoint, copy.upto)?;
            Ok((container, id))
        })
        .await
        .map_err(|_| Error::Closed.uncertain())??;
        let writer =
            AsyncPhysicalLogWriter::resume_with_read_ahead(container, id, read_ahead).await?;
        let mut state = self.state.lock().unwrap();
        let disk = state.durable.as_mut().ok_or(Error::Closed)?;
        disk.reader = writer.reader();
        disk.writer = Some(writer);
        Ok(())
    }
}

impl LogFiles {
    fn sync(&self) -> Result<()> {
        File::open(self.current.parent().expect("replica log parent"))
            .and_then(|dir| dir.sync_all())
            .map_err(|e| Error::from(e).uncertain())
    }

    fn create(&self, path: &Path) -> Result<RvdWriter> {
        if exists(path)? {
            return Err(io::Error::from(io::ErrorKind::AlreadyExists).into());
        }
        let staging = self.staging(true)?;
        Ok(RvdWriter::create(
            path,
            self.partition,
            PAIRED,
            self.options.size,
            Geometry {
                max_streams: 4,
                max_record_size: self.options.max_record_size,
                max_queued_write_depth: self.options.max_record_size,
            },
            self.options.flags,
        )?
        .with_staging(staging, self.dedicated_only)?)
    }

    fn lock(&self, path: &Path) -> Result<RvdWriter> {
        let log = RvdWriter::resume(path, self.partition)?;
        let master = log.master();
        let created = String::from_utf16(&master.creation_directory)
            .map_err(|_| Error::InvalidInput("invalid KTL creation path"))?;
        // Promotion changes the alias, not the immutable RVD master blocks.
        let name = Path::new(&created).file_name();
        let paired = master.log_type.iter().copied().eq(PAIRED.encode_utf16());
        if (!paired && !master.log_type.iter().copied().eq("V2".encode_utf16()))
            || !(name == self.copy.file_name()
                || (path != self.copy && name == self.current.file_name()))
        {
            return Err(Error::InvalidInput("KTL replica log identity mismatch"));
        }
        if paired {
            Ok(log.with_staging(self.staging(false)?, self.dedicated_only)?)
        } else {
            Ok(log)
        }
    }

    pub(in crate::kernel) fn open(
        &self,
        folder: &Path,
        mode: OpenMode,
    ) -> Result<(RvdWriter, Uuid)> {
        if mode == OpenMode::Invalid {
            return Err(Error::InvalidInput("invalid open mode"));
        }
        if mode == OpenMode::New {
            if exists(folder)? || self.legacy_files()? {
                return Err(Error::InvalidInput("replica state already exists"));
            }
            return self.open_alias(true, false);
        }
        if !self.legacy_files()? {
            return self.open_alias(false, false);
        }
        let log = if !exists(&self.current)? && exists(&self.backup)? {
            // Interrupted between the two moves: roll back, never promote
            // a staged copy merely because it contains an EndCheckpoint.
            let log = self.lock(&self.backup)?;
            let id = log.dedicated_stream(&self.backup)?;
            // A concurrent publisher may have completed both moves
            // between the first lookup and our acquisition of the old log.
            if exists(&self.current)? {
                return Err(Error::InvalidInput("V2 log alias changed during recovery"));
            }
            PhysicalLogReader::with_read_ahead(log.recovered_logical_stream(id)?, self.read_ahead)
                .recover()?;
            fs::rename(&self.backup, &self.current)?;
            self.sync()?;
            log
        } else {
            self.lock(&self.current)?
        };
        let stream = log.dedicated_stream(&self.current)?;
        Ok((log, stream))
    }

    // LoggingReplicatorImpl::OpenAsync discards the previous history before
    // State Manager cleans providers left by an interrupted restore.
    pub(in crate::kernel) fn reset_incomplete_restore(&self) -> Result<(RvdWriter, Uuid)> {
        if !self.legacy_files()? {
            return self.open_alias(true, true);
        }
        let current = exists(&self.current)?
            .then(|| self.lock(&self.current))
            .transpose()?;
        if let Some(log) = &current {
            log.dedicated_stream_if_present(&self.current)?;
        }
        self.discard(&self.backup)?;
        self.discard(&self.copy)?;
        if let Some(log) = current {
            log.dedicated_stream_if_present(&self.current)?;
            fs::remove_file(&self.current)?;
            self.sync()?;
            log.remove_staging(None)?;
        }
        let mut log = self.create(&self.current)?;
        let stream = Uuid::new_v4();
        PhysicalLogWriter::bootstrap(&mut log, stream)?;
        self.sync()?;
        Ok((log, stream))
    }

    fn discard(&self, path: &Path) -> Result<()> {
        if exists(path)? {
            let log = self.lock(path)?;
            if path == self.copy {
                log.dedicated_stream_if_present(path)?;
            } else {
                log.dedicated_stream(path)?;
            }
            fs::remove_file(path)?;
            self.sync()?;
            log.remove_staging(None)?;
        }
        Ok(())
    }

    pub(in crate::kernel) fn create_copy(&self, current: &RvdWriter) -> Result<RvdWriter> {
        if let Some(catalog) = current.catalog() {
            return self.create_copy_alias(catalog, current);
        }
        current.dedicated_stream(&self.current)?;
        self.discard(&self.copy)?;
        self.create(&self.copy)
    }

    pub(super) fn replace(
        &self,
        current: &RvdWriter,
        copy: &RvdWriter,
        checkpoint: i64,
        upto: i64,
    ) -> Result<Uuid> {
        let id = if copy.catalog().is_some() {
            copy.master().id
        } else {
            copy.dedicated_stream(&self.copy)?
        };
        let reader =
            PhysicalLogReader::with_read_ahead(copy.recovered_logical_stream(id)?, self.read_ahead);
        let Recovery::Replay(plan) = reader.recover()? else {
            return Err(Error::InvalidInput("removed V2 copy log"));
        };
        let info = plan.info();
        if info.complete_checkpoint.is_some()
            || info.checkpoint_lsn != checkpoint
            || info.tail_lsn != upto
            || reader
                .read_previous(reader.end())?
                .is_none_or(|r| r.position != info.end_checkpoint)
        {
            return Err(Error::InvalidInput("incomplete V2 copy checkpoint"));
        }
        self.publish(current, copy, id)?;
        Ok(id)
    }

    pub(in crate::kernel) fn publish_restore(
        &self,
        current: &RvdWriter,
        rebuilt: &RvdWriter,
        id: Uuid,
    ) -> Result<()> {
        self.publish(current, rebuilt, id)?;
        if let Some(catalog) = current.catalog() {
            catalog.lock().unwrap().delete_locked_stream(current)?;
            return Ok(());
        }
        // Unlike a copy switch, the old log can never serve as a fallback
        // for the newly installed provider checkpoint.
        current.dedicated_stream(&self.backup)?;
        fs::remove_file(&self.backup)?;
        self.sync()?;
        Ok(current.remove_staging(None)?)
    }

    fn publish(&self, current: &RvdWriter, copy: &RvdWriter, id: Uuid) -> Result<()> {
        if let Some(catalog) = current.catalog() {
            return self.publish_alias(catalog, current, copy, id);
        }
        copy.check_dedicated(&self.copy, id)?;
        current.dedicated_stream(&self.current)?;
        self.discard(&self.backup)?;
        fs::rename(&self.current, &self.backup)?;
        self.sync()?;
        fs::rename(&self.copy, &self.current).map_err(|e| Error::from(e).uncertain())?;
        self.sync()?;
        copy.check_dedicated(&self.current, id)
            .map_err(|e| Error::from(e).uncertain())?;
        Ok(())
    }

    pub(in crate::kernel) fn delete(
        &self,
        current: &RvdWriter,
        remove_state: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        if let Some(catalog) = current.catalog() {
            return self.delete_aliases(catalog, current, remove_state);
        }
        let stream = current.dedicated_stream(&self.current)?;
        remove_state()?;
        self.sync()?;
        self.discard(&self.backup)?;
        self.discard(&self.copy)?;
        current.check_dedicated(&self.current, stream)?;
        fs::remove_file(&self.current)?;
        self.sync()?;
        Ok(current.remove_staging(self.private_staging.then_some(self.staging.as_path()))?)
    }
}
