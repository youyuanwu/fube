// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h:1799-2077,3046-3198,4508-4648. Prepare freezes the differential.
//! Owned execution performs disk access without holding the store state lock.

use crate::{
    checkpoint::{MetadataManager, PostMerge, Record, VersionedItem},
    codec::Kind,
    consolidation::Task,
    transaction::check_cancel,
    versions::DifferentialStoreComponent,
    Phase, State, StateSerializer, Store, VersionIndex,
};
use fube_txn::{Cancellation, Error, IVersionManager, OperationData, ReplicaRole, Result};
use std::{collections::BTreeMap, sync::Arc};

type Delta<K> = BTreeMap<K, VersionedItem<Arc<[u8]>>>;

enum Stage {
    Idle,
    Prepared(i64),
    Performed,
}

pub(crate) struct Disk<K> {
    // Drop (cancel and join) the worker before releasing the directory lock,
    // including when a checkpoint has taken Disk out of the store.
    consolidation: Option<Task>,
    manager: MetadataManager<K>,
    stage: Stage,
    merge: Option<PostMerge>,
    replacing: bool,
}

impl<K> Disk<K> {
    pub(crate) fn check_idle(&self) -> Result<()> {
        if !matches!(self.stage, Stage::Idle) {
            return Err(Error::InvalidInput("TStore checkpoint in progress"));
        }
        Ok(())
    }
}

impl<K: Ord + 'static> Disk<K> {
    pub(crate) fn cancel_consolidation(&mut self) -> Result<()> {
        if let Some(task) = self.consolidation.take() {
            if let Some(merge) = task.cancel()? {
                self.manager.discard_merge(merge);
            }
        }
        Ok(())
    }
}

pub(crate) enum Action {
    Open,
    Perform,
    Complete,
    Restore(std::path::PathBuf),
    Recover,
    Remove,
}

// Apply already owns the final serialized value. Do not introduce a second
// length prefix or invoke the user's value serializer during checkpointing.
struct Serialized;
impl StateSerializer<Arc<[u8]>> for Serialized {
    fn write(&self, value: &Arc<[u8]>) -> Result<Vec<u8>> {
        Ok(value.to_vec())
    }
    fn read(&self, bytes: &[u8]) -> Result<Arc<[u8]>> {
        Ok(bytes.into())
    }
}

impl<K: Ord + Clone, V> State<K, V> {
    pub(crate) fn prepare_disk(
        &mut self,
        owner: &dyn IVersionManager,
        id: i64,
        lsn: i64,
    ) -> Result<()> {
        let disk = self.disk.as_mut().ok_or(Error::Closed)?;
        if matches!(disk.stage, Stage::Performed) {
            return Err(Error::InvalidInput("invalid TStore PrepareCheckpoint"));
        }
        self.versions.prepare(owner, id, lsn)?;
        disk.stage = Stage::Prepared(lsn);
        Ok(())
    }
}

impl<K: Ord + Clone> DifferentialStoreComponent<K> {
    fn checkpoint_delta(&self) -> Result<Delta<K>> {
        let mut delta = BTreeMap::new();
        for (key, item) in self.current.iter() {
            let record = match (item.kind, item.memory_value()?) {
                (Kind::Add, Some(value)) => Record::Inserted(value.clone()),
                (Kind::Update, Some(value)) => Record::Updated(value.clone()),
                (Kind::Remove, None) => Record::Deleted,
                _ => return Err(Error::InvalidInput("invalid TStore differential")),
            };
            delta.insert(
                key.clone(),
                VersionedItem {
                    version: item.version,
                    record,
                },
            );
        }
        Ok(delta)
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> Store<K, V> {
    pub(crate) async fn receive_file_copy(
        &self,
        data: Option<OperationData>,
        cancel: Cancellation,
    ) -> Result<()> {
        let store = self.this.upgrade().ok_or(Error::Closed)?;
        self.worker
            .run(async move {
                let (mut receiver, mut disk) = {
                    let mut state = store.state.lock().unwrap();
                    if !matches!(state.phase, Phase::ReceivingFiles(_)) {
                        return Err(Error::InvalidInput("missing persisted TStore BeginCopy"));
                    }
                    let disk = state.disk.take().ok_or(Error::Closed)?;
                    let Phase::ReceivingFiles(receiver) =
                        std::mem::replace(&mut state.phase, Phase::Decoding)
                    else {
                        unreachable!()
                    };
                    (receiver, disk)
                };
                let result = (|| {
                    check_cancel(&cancel)?;
                    let directory = disk.manager.copy_directory()?;
                    if let Some(data) = data {
                        receiver.push(directory, data)?;
                        return Ok(None);
                    }
                    let manifest = receiver.finish(directory)?;
                    let items = disk.manager.install_copy(manifest)?;
                    disk.replacing = true;
                    Ok(Some(VersionIndex::new(items)))
                })();
                {
                    let mut state = store.state.lock().unwrap();
                    if !matches!(state.phase, Phase::Decoding) {
                        return Err(Error::Closed);
                    }
                    state.disk = Some(disk);
                    match result {
                        Ok(None) => {
                            state.phase = Phase::ReceivingFiles(receiver);
                            return Ok(());
                        }
                        Err(error) => {
                            state.phase = Phase::CopyFailed;
                            drop(state);
                            receiver.abort()?;
                            return Err(error);
                        }
                        Ok(Some(versions)) => state.versions = versions,
                    }
                }
                let rebuilt = store.notify_rebuilt().await;
                let mut state = store.state.lock().unwrap();
                if !matches!(state.phase, Phase::Decoding) {
                    return Err(Error::Closed);
                }
                state.phase = Phase::CopyFailed;
                if let Err(error) = rebuilt {
                    state.versions = VersionIndex::new(Default::default());
                    return Err(error);
                }
                let manager = &state.disk.as_ref().ok_or(Error::Closed)?.manager;
                let snapshot = manager.copy_snapshot()?;
                state.checkpoint_lsn = Some(snapshot.manifest.lsn);
                state.copy_snapshot = Some(snapshot);
                state.phase = Phase::Ready;
                Ok(())
            })
            .await
    }

    pub(crate) async fn disk_action(&self, action: Action, cancel: Cancellation) -> Result<()> {
        check_cancel(&cancel)?;
        let store = self.this.upgrade().ok_or(Error::Closed)?;
        let prime = if matches!(action, Action::Perform) {
            Some(
                self.maintenance_read(std::time::Duration::from_secs(1), &cancel)
                    .await?,
            )
        } else {
            None
        };
        self.worker
            .run(async move {
                // Accepted disk work can outlive observation of the callback.
                let _prime = prime;
                check_cancel(&cancel)?;
                store.run_disk_action(action, &cancel)
            })
            .await
    }

    fn open_disk(&self) -> Result<()> {
        let path = self
            .owner
            .get()
            .and_then(|binding| binding.directory.as_deref())
            .ok_or(Error::Closed)?;
        {
            let mut state = self.state.lock().unwrap();
            if !matches!(state.phase, Phase::New) {
                return Err(Error::InvalidInput("TStore already opened"));
            }
            state.phase = Phase::Opening;
        }
        let manager = MetadataManager::open(path, self.keys.clone())?;
        let mut state = self.state.lock().unwrap();
        if !matches!(state.phase, Phase::Opening) {
            return Err(Error::Closed);
        }
        state.disk = Some(Disk {
            consolidation: None,
            manager,
            stage: Stage::Idle,
            merge: None,
            replacing: false,
        });
        if !self.worker.is_removing_state() {
            state.sweep = Some(crate::versions::SweepManager::start(self.this.clone()));
        }
        state.phase = Phase::Recovering;
        Ok(())
    }

    fn run_disk_action(&self, action: Action, cancel: &Cancellation) -> Result<()> {
        if matches!(action, Action::Open) {
            return self.open_disk();
        }
        let (mut disk, cold) = {
            let mut state = self.state.lock().unwrap();
            let cold = matches!(state.phase, Phase::Recovering);
            let removing = matches!(action, Action::Remove)
                && matches!(state.phase, Phase::ReceivingFiles(_) | Phase::CopyFailed);
            if !cold && !state.ready() && !removing {
                return Err(Error::Closed);
            }
            if matches!(action, Action::Remove) && state.role != ReplicaRole::None {
                return Err(Error::InvalidInput("TStore RemoveState requires Role None"));
            }
            let disk = state.disk.take().ok_or(Error::InvalidInput(
                "TStore checkpoint operation in progress",
            ))?;
            (disk, cold)
        };
        if matches!(action, Action::Remove) {
            self.stop();
            drop(disk.consolidation.take());
            return disk.manager.remove_state();
        }
        let result = self.checkpoint_work(&mut disk, action, cold, cancel);
        let mut state = self.state.lock().unwrap();
        if matches!(state.phase, Phase::Closed) {
            return result.and(Err(Error::Closed));
        }
        state.disk = Some(disk);
        result
    }

    fn checkpoint_work(
        &self,
        disk: &mut Disk<K>,
        action: Action,
        cold: bool,
        cancel: &Cancellation,
    ) -> Result<()> {
        match (action, cold, &disk.stage) {
            (Action::Restore(directory), true, Stage::Idle) if !self.worker.is_removing_state() => {
                disk.manager.restore(&directory, cancel)
            }
            (Action::Complete, true, Stage::Idle) => disk
                .manager
                .publish_checkpoint(self.worker.is_completing_copy(), None),
            (Action::Recover, true, Stage::Idle) => {
                if self.worker.is_removing_state() {
                    disk.manager.recover_for_removal()?;
                } else {
                    disk.manager.recover_checkpoint()?;
                }
                let table = disk.manager.current()?;
                let versions = VersionIndex::new(table.recovered_items(self.keys.as_ref())?);
                let mut state = self.state.lock().unwrap();
                if !matches!(state.phase, Phase::Recovering) {
                    return Err(Error::Closed);
                }
                state.versions = versions;
                state.checkpoint_lsn = Some(table.checkpoint_lsn());
                state.copy_snapshot = Some(disk.manager.copy_snapshot()?);
                state.phase = Phase::Ready;
                Ok(())
            }
            (Action::Perform, false, Stage::Prepared(lsn)) => {
                let lsn = *lsn;
                let frozen = self.state.lock().unwrap().versions.prepared()?;
                if frozen.clear_lsn.is_some() {
                    disk.cancel_consolidation()?;
                    if let Some(merge) = disk.merge.take() {
                        disk.manager.discard_merge(merge);
                    }
                    disk.merge = Some(disk.manager.clear_prefix()?);
                } else if disk.merge.is_none() {
                    disk.merge = Task::process(&mut disk.consolidation)?;
                }
                let delta = frozen.checkpoint_delta()?;
                drop(frozen);
                let file = disk.manager.stage_checkpoint(
                    lsn,
                    &delta,
                    &Serialized,
                    false,
                    disk.merge.as_ref(),
                )?;
                let owner = self.owner()?;
                let cleared_after_prepare = {
                    let mut state = self.state.lock().unwrap();
                    if !state.ready() {
                        return Err(Error::Closed);
                    }
                    let cleared = state.versions.discard_pre_clear_delta();
                    if !cleared {
                        state.versions.append_delta(owner.as_ref(), self.id)?;
                        self.watch_snapshots(&mut state.versions);
                    }
                    cleared
                };
                if let Some(file) = file.filter(|_| !cleared_after_prepare) {
                    self.bind_delta(&file)?;
                }
                if disk.consolidation.is_none() {
                    let work = self.state.lock().unwrap().versions.consolidation();
                    if let Some(work) = work {
                        let merge = disk.manager.background_merge()?;
                        disk.consolidation = Some(self.start_consolidation(work, Some(merge))?);
                    }
                }
                self.state.lock().unwrap().performed_lsn = Some(lsn);
                disk.stage = Stage::Performed;
                Ok(())
            }
            (Action::Complete, false, Stage::Performed) => {
                disk.manager
                    .publish_checkpoint(disk.replacing, disk.merge.as_ref())?;
                disk.merge = None;
                disk.replacing = false;
                {
                    let mut state = self.state.lock().unwrap();
                    if !state.ready() {
                        return Err(Error::Closed);
                    }
                    state.checkpoint_lsn = Some(disk.manager.current()?.checkpoint_lsn());
                    state.copy_snapshot = Some(disk.manager.copy_snapshot()?);
                }
                disk.manager.reap_retired()?;
                disk.stage = Stage::Idle;
                Ok(())
            }
            _ => Err(Error::InvalidInput(
                "invalid persisted TStore checkpoint sequence",
            )),
        }
    }

    fn bind_delta(&self, file: &crate::checkpoint::DeltaFile<K>) -> Result<()> {
        let mut values = file.values();
        let mut batch = Vec::new();
        loop {
            batch.extend(values.by_ref().take(256));
            if batch.is_empty() {
                return Ok(());
            }
            let mut state = self.state.lock().unwrap();
            if !state.ready() {
                return Err(Error::Closed);
            }
            for (key, version, file, reference) in batch.drain(..) {
                state
                    .versions
                    .bind_checkpoint(key, version, file, reference)?;
            }
        }
    }
}
