// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! KLogManager uses immutable GUID filenames and changes only the shared
//! catalog when publishing a copy or restoring the previous log.

use super::{
    exists, Arc, Error, HashMap, LogFiles, Mutex, OnceLock, Path, PathBuf, PhysicalLogWriter,
    Result, RvdWriter, Uuid, Weak,
};
use fube_log::OverlayLog;

type Catalog = Arc<Mutex<OverlayLog>>;
type Catalogs = HashMap<PathBuf, Weak<Mutex<OverlayLog>>>;

fn alias(path: &Path) -> &str {
    path.file_stem().unwrap().to_str().unwrap()
}

fn discard(log: &mut OverlayLog, path: &Path) -> Result<()> {
    if let Some(id) = log.resolve_alias(alias(path))? {
        log.delete_logical_stream(id)?;
    }
    Ok(())
}

fn verify(log: &OverlayLog, path: &Path, writer: &RvdWriter) -> Result<()> {
    let id = writer.master().id;
    if log.resolve_alias(alias(path))? != Some(id) {
        return Err(Error::InvalidInput("V2 log alias changed"));
    }
    writer.check_dedicated(log.dedicated_path(id)?, id)?;
    Ok(())
}

impl LogFiles {
    pub(super) fn legacy_files(&self) -> Result<bool> {
        let legacy = exists(&self.current)? || exists(&self.backup)? || exists(&self.copy)?;
        if legacy && OverlayLog::catalog_exists(&self.staging)? {
            return Err(Error::InvalidInput(
                "conflicting KTL catalog and legacy replica files",
            ));
        }
        Ok(legacy)
    }

    fn catalog(&self, create: bool) -> Result<Catalog> {
        static CATALOGS: OnceLock<Mutex<Catalogs>> = OnceLock::new();
        let path = self.staging_path()?;
        let mut catalogs = CATALOGS.get_or_init(Mutex::default).lock().unwrap();
        catalogs.retain(|_, catalog| catalog.strong_count() != 0);
        if let Some(log) = catalogs.get(&path).and_then(Weak::upgrade) {
            drop(catalogs);
            log.lock()
                .unwrap()
                .check_container(&path, self.staging_id)?;
            return Ok(log);
        }
        let log = if create && !exists(&path)? {
            OverlayLog::create_sparse(&path, self.staging_id, 256 << 20, Self::staging_geometry())?
        } else {
            OverlayLog::resume(&path, self.staging_id)?
        };
        log.check_container(&path, self.staging_id)?;
        let log = Arc::new(Mutex::new(log));
        catalogs.insert(path, Arc::downgrade(&log));
        Ok(log)
    }

    fn register(&self, log: &mut OverlayLog, name: &Path) -> Result<RvdWriter> {
        let id = Uuid::new_v4();
        let path = self.current.with_file_name(format!("{id}.SFLog"));
        Ok(log.create_container(
            id,
            Some(alias(name)),
            &path,
            Self::STREAM_MB << 20,
            1024 * 1024,
            4096,
        )?)
    }

    pub(super) fn open_alias(&self, create: bool, reset: bool) -> Result<(RvdWriter, Uuid)> {
        let catalog = self.catalog(create && !reset)?;
        let writer = {
            let mut log = catalog.lock().unwrap();
            if reset {
                let original = log
                    .resolve_alias(alias(&self.current))?
                    .map(|id| log.open_container(id))
                    .transpose()?;
                discard(&mut log, &self.backup)?;
                discard(&mut log, &self.copy)?;
                if let Some(writer) = original {
                    log.delete_locked_stream(&writer)?;
                }
            }
            if create {
                for path in [&self.current, &self.copy, &self.backup] {
                    if log.resolve_alias(alias(path))?.is_some() {
                        return Err(Error::InvalidInput("replica alias already exists"));
                    }
                }
                self.register(&mut log, &self.current)?
            } else {
                let id = log.recover_alias_logs(alias(&self.current), alias(&self.backup))?;
                log.open_container(id)?
            }
        };
        let id = writer.master().id;
        let mut writer = writer.with_catalog(catalog, self.dedicated_only)?;
        if create {
            PhysicalLogWriter::bootstrap(&mut writer, id)?;
        }
        Ok((writer, id))
    }

    pub(super) fn create_copy_alias(
        &self,
        catalog: &Catalog,
        current: &RvdWriter,
    ) -> Result<RvdWriter> {
        let writer = {
            let mut log = catalog.lock().unwrap();
            verify(&log, &self.current, current)?;
            discard(&mut log, &self.copy)?;
            self.register(&mut log, &self.copy)?
        };
        Ok(writer.with_catalog(catalog.clone(), self.dedicated_only)?)
    }

    pub(super) fn publish_alias(
        &self,
        catalog: &Catalog,
        current: &RvdWriter,
        copy: &RvdWriter,
        id: Uuid,
    ) -> Result<()> {
        if copy.master().id != id
            || !copy
                .catalog()
                .is_some_and(|other| Arc::ptr_eq(other, catalog))
        {
            return Err(Error::InvalidInput("unexpected V2 copy stream"));
        }
        let mut log = catalog.lock().unwrap();
        verify(&log, &self.current, current)?;
        verify(&log, &self.copy, copy)?;
        log.replace_alias_logs(alias(&self.copy), alias(&self.current), alias(&self.backup))
            .map_err(|e| Error::from(e).uncertain())?;
        Ok(())
    }

    pub(super) fn delete_aliases(
        &self,
        catalog: &Catalog,
        current: &RvdWriter,
        remove_state: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        verify(&catalog.lock().unwrap(), &self.current, current)?;
        remove_state()?;
        self.sync()?;
        let mut log = catalog.lock().unwrap();
        verify(&log, &self.current, current)?;
        discard(&mut log, &self.backup)?;
        discard(&mut log, &self.copy)?;
        log.delete_locked_stream(current)?;
        if self.private_staging && log.stream_ids()?.is_empty() {
            log.remove_empty(&self.staging_path()?)?;
        }
        Ok(())
    }
}
