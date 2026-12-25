// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h:1799-2077,3046-3198,4508-4648. Prepare freezes the differential.
//! Owned execution performs disk access without holding the store state lock.

use crate::{
    checkpoint::{MetadataManager, Record, VersionedItem},
    codec::Kind,
    transaction::check_cancel,
    versions::DifferentialStoreComponent,
    Phase, State, StateSerializer, Store, VersionIndex,
};
use fube_txn::{Cancellation, Error, IVersionManager, ReplicaRole, Result};
use std::{collections::BTreeMap, sync::Arc};

type Delta<K> = BTreeMap<K, VersionedItem<Arc<[u8]>>>;

enum Stage {
    Idle,
    Prepared(i64),
    Performed,
}

pub(crate) struct Disk<K> {
    manager: MetadataManager<K>,
    stage: Stage,
}

#[derive(Clone, Copy)]
pub(crate) enum Action {
    Open,
    Perform,
    Complete,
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
        for (key, item) in &self.current {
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
    pub(crate) async fn disk_action(&self, action: Action, cancel: Cancellation) -> Result<()> {
        check_cancel(&cancel)?;
        let store = self.this.upgrade().ok_or(Error::Closed)?;
        self.worker
            .run(async move {
                check_cancel(&cancel)?;
                store.run_disk_action(action)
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
            manager,
            stage: Stage::Idle,
        });
        state.phase = Phase::Recovering;
        Ok(())
    }

    fn run_disk_action(&self, action: Action) -> Result<()> {
        if matches!(action, Action::Open) {
            return self.open_disk();
        }
        let (mut disk, cold) = {
            let mut state = self.state.lock().unwrap();
            let cold = matches!(state.phase, Phase::Recovering);
            if !cold && !state.ready() {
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
            return disk.manager.remove_state();
        }
        let result = self.checkpoint_work(&mut disk, action, cold);
        let mut state = self.state.lock().unwrap();
        if matches!(state.phase, Phase::Closed) {
            return result.and(Err(Error::Closed));
        }
        state.disk = Some(disk);
        result
    }

    fn checkpoint_work(&self, disk: &mut Disk<K>, action: Action, cold: bool) -> Result<()> {
        match (action, cold, &disk.stage) {
            (Action::Complete, true, Stage::Idle) => disk.manager.complete_checkpoint(),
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
                state.phase = Phase::Ready;
                Ok(())
            }
            (Action::Perform, false, Stage::Prepared(lsn)) => {
                let delta = {
                    let frozen = self.state.lock().unwrap().versions.prepared()?;
                    frozen.checkpoint_delta()?
                };
                disk.manager.perform_checkpoint(*lsn, &delta, &Serialized)?;
                let owner = self.owner()?;
                let mut state = self.state.lock().unwrap();
                if !state.ready() {
                    return Err(Error::Closed);
                }
                state.versions.consolidate(owner.as_ref(), self.id)?;
                disk.stage = Stage::Performed;
                Ok(())
            }
            (Action::Complete, false, Stage::Performed) => {
                let output = disk.manager.publish_checkpoint()?;
                {
                    let mut state = self.state.lock().unwrap();
                    if !state.ready() {
                        return Err(Error::Closed);
                    }
                    let table = disk.manager.current()?;
                    if let Some(id) = output {
                        state.versions.relocate(table, id)?;
                    }
                    state.checkpoint_lsn = Some(table.checkpoint_lsn());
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
}
