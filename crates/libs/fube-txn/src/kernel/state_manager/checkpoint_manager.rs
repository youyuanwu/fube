// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! State Manager CheckpointManager.cpp:37-275,537-665. Logging chooses the
//! physical boundary; this manager owns the provider snapshot and registry files.

use super::{api_dispatcher, Metadata, Provider, ProviderMode, StateManager};
use crate::{
    kernel::{copy::NamedStateStream, registry_codec, status::Status},
    storage::{CheckpointFiles, PhysicalRecord, StateManagerCheckpoint},
    ApiFuture, Cancellation, Error, IOperationDataStream, OperationData, Result,
};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

pub(in crate::kernel) type CheckpointEntry = (Metadata, Provider);

pub(super) fn active_providers(entries: &[CheckpointEntry]) -> impl Iterator<Item = &Provider> {
    entries
        .iter()
        .filter_map(|(row, provider)| (row.mode == ProviderMode::Active).then_some(provider))
}

#[derive(Default)]
pub(super) struct CheckpointManager {
    stage: Mutex<Stage>,
    published: RwLock<Vec<CheckpointEntry>>,
    pub(super) storage: OnceLock<Arc<CheckpointStorage>>,
}

#[derive(Default)]
enum Stage {
    #[default]
    Idle,
    Prepared(i64, Vec<CheckpointEntry>),
    Performed,
}

// Only the marked record and the directory lock cross the logging boundary.
pub(in crate::kernel) struct CheckpointStorage {
    pub(super) files: Mutex<Option<StateManagerCheckpoint>>,
    marked: Mutex<Option<(PhysicalRecord, bool)>>,
}

impl CheckpointStorage {
    pub(in crate::kernel) fn mark(&self, record: PhysicalRecord, first_copy: bool) {
        *self.marked.lock().unwrap() = Some((record, first_copy));
    }

    pub(in crate::kernel) fn begin_position(&self) -> Result<u64> {
        let files = self.files.lock().unwrap();
        Ok(files.as_ref().ok_or(Error::Closed)?.begin_position())
    }

    pub(in crate::kernel) fn bind_restored_begin(&self, begin: u64, lsn: i64) -> Result<()> {
        self.files
            .lock()
            .unwrap()
            .as_mut()
            .ok_or(Error::Closed)?
            .bind_restored_begin(begin, lsn)
    }

    pub(in crate::kernel) fn take_files(&self) -> CheckpointFiles {
        self.files
            .lock()
            .unwrap()
            .take()
            .expect("open State Manager checkpoint")
            .into_files()
    }

    async fn checkpoint(self: &Arc<Self>, prepared: Option<(i64, Vec<Metadata>)>) -> Result<()> {
        let (record, first_copy) = self
            .marked
            .lock()
            .unwrap()
            .take()
            .ok_or(Error::InvalidInput("missing marked registry boundary"))?;
        let disk = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut files = disk.files.lock().unwrap();
            let files = files.as_mut().ok_or(Error::Closed)?;
            match prepared {
                Some((lsn, _)) if record.lsn != lsn => Err(Error::InvalidInput(
                    "registry Prepare LSN differs from marked Begin",
                )),
                Some((_, rows)) if first_copy => files.perform_copy_checkpoint(&record, &rows),
                Some((_, rows)) => files.perform_checkpoint(&record, &rows),
                None => files.complete_marked(&record),
            }
        })
        .await
        .map_err(|_| Error::Closed.uncertain())?
    }
}

impl CheckpointManager {
    pub(super) fn backup_snapshot(&self) -> Vec<CheckpointEntry> {
        self.published.read().unwrap().clone()
    }

    pub(super) fn reset_after_close(&self) {
        *self.stage.lock().unwrap() = Stage::Idle;
        self.publish(Vec::new());
        if let Some(storage) = self.storage.get() {
            storage.marked.lock().unwrap().take();
        }
    }

    pub(super) fn publish(&self, entries: Vec<CheckpointEntry>) {
        *self.published.write().unwrap() = entries;
    }

    pub(super) fn retire(&self, id: i64) {
        self.published
            .write()
            .unwrap()
            .retain(|(row, _)| row.id != id);
    }

    pub(super) fn take_prepared(&self) -> Result<(i64, Vec<CheckpointEntry>)> {
        let mut stage = self.stage.lock().unwrap();
        match std::mem::take(&mut *stage) {
            Stage::Prepared(lsn, entries) => Ok((lsn, entries)),
            other => {
                *stage = other;
                Err(Status::InvalidOperation.error())
            }
        }
    }

    pub(super) fn completing_providers(&self) -> Result<Vec<Provider>> {
        if !matches!(*self.stage.lock().unwrap(), Stage::Performed) {
            return Err(Status::InvalidOperation.error());
        }
        Ok(active_providers(&self.published.read().unwrap())
            .cloned()
            .collect())
    }
}

impl StateManager {
    pub(in crate::kernel) fn bind_checkpoint(
        &self,
        files: StateManagerCheckpoint,
    ) -> Arc<CheckpointStorage> {
        let storage = Arc::new(CheckpointStorage {
            files: Mutex::new(Some(files)),
            marked: Mutex::default(),
        });
        assert!(
            self.checkpoints.storage.set(storage.clone()).is_ok(),
            "registry already bound"
        );
        storage
    }

    #[cfg(test)]
    pub(in crate::kernel) fn checkpoint_metadata(&self) -> Vec<Metadata> {
        self.checkpoints
            .published
            .read()
            .unwrap()
            .iter()
            .map(|(row, _)| row.clone())
            .collect()
    }

    pub(super) fn prepare_providers(&self, lsn: i64) -> Result<()> {
        *self.checkpoints.stage.lock().unwrap() = Stage::Idle;
        let entries = self.metadata.checkpoint_entries()?;
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            callbacks.local()?.prepare(lsn, &entries)?;
        } else {
            self.events.lock().unwrap().push("registry-prepare");
        }
        api_dispatcher::prepare_checkpoint(active_providers(&entries), lsn)?;
        *self.checkpoints.stage.lock().unwrap() = Stage::Prepared(lsn, entries);
        Ok(())
    }

    pub(super) async fn perform_local_checkpoint(
        &self,
        lsn: i64,
        entries: Vec<CheckpointEntry>,
        _cancel: Cancellation,
    ) -> Result<()> {
        let staging = self.checkpoints.storage.get().map(|disk| {
            let rows = entries.iter().map(|(row, _)| row.clone()).collect();
            (disk, rows)
        });
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-perform-ready");
        // SF publishes the copy snapshot before writing the temporary file.
        // Never hold the snapshot lock over file I/O.
        self.checkpoints.publish(entries);
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            callbacks.local()?.perform(_cancel).await?;
        } else {
            self.events.lock().unwrap().push("registry-perform");
        }
        if let Some((disk, rows)) = staging {
            disk.checkpoint(Some((lsn, rows))).await?;
        }
        *self.checkpoints.stage.lock().unwrap() = Stage::Performed;
        Ok(())
    }

    pub(super) async fn complete_local_checkpoint(&self, _cancel: Cancellation) -> Result<()> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            let local = callbacks.local()?;
            local.complete(_cancel.clone()).await?;
            return local.cleanup(_cancel).await;
        }
        if let Some(disk) = self.checkpoints.storage.get() {
            disk.checkpoint(None).await?;
        }
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-complete");
        let safe = self.logging()?.log.inner.provider_cleanup_lsn()?;
        self.cleanup_before(safe).await
    }

    pub(super) fn checkpoint_state(&self, target: i64) -> Result<Arc<dyn IOperationDataStream>> {
        let snapshot = self.checkpoints.published.read().unwrap();
        let mut entries = snapshot.iter().collect::<Vec<_>>();
        entries.sort_by(|(left, _), (right, _)| left.copy_order(right));
        let registry = self.get_local_state(target, &entries)?;
        let mut streams = Vec::new();
        for (row, provider) in entries {
            if row.mode != ProviderMode::Active {
                continue;
            }
            match provider.get_current_state() {
                Ok(Some(stream)) => streams.push((row.id, stream)),
                Ok(None) => {}
                Err(error) => {
                    let _ = NamedStateStream::new(registry, streams).dispose();
                    return Err(error);
                }
            }
        }
        Ok(NamedStateStream::new(registry, streams))
    }

    fn get_local_state(
        &self,
        _target: i64,
        entries: &[&CheckpointEntry],
    ) -> Result<Arc<dyn IOperationDataStream>> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks.local()?.get_local_state(_target, entries);
        }
        let (operation_segments, operation_bytes) = self
            .logging()?
            .runtime()
            .ok_or_else(|| Status::NotImplemented.error())?
            .copy_limits();
        Ok(Arc::new(Frames {
            packets: registry_codec::encode_ordered_copy(
                entries.iter().map(|(row, _)| row),
                &fube_data::Settings {
                    operation_segments,
                    operation_bytes,
                    ..Default::default()
                },
            )?,
            index: Mutex::new(0),
        }))
    }
}

struct Frames {
    packets: Vec<OperationData>,
    index: Mutex<usize>,
}
impl IOperationDataStream for Frames {
    fn get_next(&self, _: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            let mut i = self.index.lock().unwrap();
            let result = self.packets.get(*i).cloned();
            *i += 1;
            Ok(result)
        })
    }
    fn dispose(&self) -> Result<()> {
        *self.index.lock().unwrap() = self.packets.len();
        Ok(())
    }
}
