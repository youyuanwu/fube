// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h:1799-2077,3046-3198,4508-4648. Prepare freezes the differential.
//! Owned execution performs disk access without holding the store state lock.

use crate::{
    checkpoint::{MetadataManager, Record, VersionedItem},
    codec::Kind,
    transaction::check_cancel,
    Phase, State, StateSerializer, Store, VersionIndex,
};
use fube_runtime::extensions::{CallLane, CallOrigin};
use fube_txn::{Cancellation, Error, ReplicaRole, Result};
use std::{collections::BTreeMap, sync::Arc};

type Delta<K> = BTreeMap<K, VersionedItem<Arc<[u8]>>>;

enum Stage<K> {
    Idle,
    Prepared(i64, Delta<K>),
    Performed(i64),
}

pub(crate) struct Disk<K> {
    manager: MetadataManager<K>,
    stage: Stage<K>,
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
    pub(crate) fn prepare_disk(&mut self, lsn: i64) -> Result<()> {
        let previous = self.checkpoint_lsn.ok_or(Error::Closed)?;
        let disk = self.disk.as_mut().ok_or(Error::Closed)?;
        if lsn < 0 || matches!(disk.stage, Stage::Performed(_)) {
            return Err(Error::InvalidInput("invalid TStore PrepareCheckpoint"));
        }
        let mut delta = BTreeMap::new();
        for key in self.versions.current.keys() {
            let Some(item) = self
                .versions
                .read(key, lsn)
                .filter(|row| row.version > previous)
            else {
                continue;
            };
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
        disk.stage = Stage::Prepared(lsn, delta);
        Ok(())
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> Store<K, V> {
    pub(crate) async fn disk_action(&self, action: Action, cancel: Cancellation) -> Result<()> {
        check_cancel(&cancel)?;
        // RAP Drop owns the native lane through ChangeRole(None). Keep disk
        // removal off that lane and within the original callback deadline.
        let permit = if matches!(action, Action::Remove) && self.execution.is_current_entry() {
            self.execution
                .reserve(
                    CallLane::Provider,
                    CallOrigin::default(),
                    std::time::Duration::from_secs(30),
                    true,
                )?
                .with_deadline(self.execution.current_deadline()?)?
        } else {
            self.execution.try_reserve()?
        };
        let store = self.this.upgrade().ok_or(Error::Closed)?;
        permit
            .run_owned(move || {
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
            if matches!(action, Action::Remove)
                && (state.role != ReplicaRole::None || !state.sessions.is_empty())
            {
                return Err(Error::InvalidInput(
                    "TStore RemoveState requires a drained provider",
                ));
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
                disk.manager.recover_checkpoint()?;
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
            (Action::Perform, false, Stage::Prepared(lsn, delta)) => {
                disk.manager.perform_checkpoint(*lsn, delta, &Serialized)?;
                disk.stage = Stage::Performed(*lsn);
                Ok(())
            }
            (Action::Complete, false, Stage::Performed(lsn)) => {
                disk.manager.complete_checkpoint()?;
                let owner = self.owner()?;
                let mut state = self.state.lock().unwrap();
                if !state.ready() {
                    return Err(Error::Closed);
                }
                state.checkpoint_lsn = Some(disk.manager.current()?.checkpoint_lsn());
                state.versions.consolidate(owner.as_ref(), self.id, *lsn)?;
                disk.stage = Stage::Idle;
                Ok(())
            }
            _ => Err(Error::InvalidInput(
                "invalid persisted TStore checkpoint sequence",
            )),
        }
    }
}
