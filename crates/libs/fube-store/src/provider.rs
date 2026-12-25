// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h: primary write-set publication, secondary redo, Unlock and
//! volatile checkpoint/copy lifecycle.

use crate::{
    codec::Item,
    copy,
    transaction::{check_cancel, Lease},
    Store,
};
use fube_runtime::ErrorKind;
use fube_txn::{
    ApiFuture, ApplyContext, Cancellation, Error, IOperationDataStream, IStateProvider2,
    ITransactionalReplicator, LockContext, OperationContext, OperationData, ReplicaRole, Result,
    StateProviderInfo, TransactionBase,
};
use std::{
    any::Any,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
};

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> Store<K, V> {
    fn stop(&self) {
        let mut state = self.state.lock().unwrap();
        state.open = false;
        state.sessions.clear();
        state.installing = None;
        drop(state);
        self.changed.notify_waiters();
    }

    fn redo(
        &self,
        lsn: i64,
        tx: &dyn TransactionBase,
        context: ApplyContext,
        metadata: OperationData,
        data: OperationData,
    ) -> Result<Option<Arc<dyn OperationContext>>> {
        let id = tx.get_transaction_id();
        let commit = tx.get_commit_sequence_number();
        if id <= 0 || lsn <= 0 || commit < lsn {
            return Err(Error::InvalidInput("invalid TStore apply identity"));
        }
        let mut item = Item::decode(id, commit, metadata, data)?;
        let key = self.keys.read(&item.key)?;
        if let Some(value) = &item.value {
            self.values.read(value)?;
        }
        let mut state = self.state.lock().unwrap();
        if !state.open || state.installing.is_some() {
            return Err(Error::Closed);
        }
        let lease = match context {
            ApplyContext::PrimaryRedo => {
                let session = state
                    .sessions
                    .get(&id)
                    .ok_or(Error::InvalidInput("missing TStore transaction"))?;
                // All writes to one key in a transaction publish its final
                // write-set entry at the same End LSN (Store.h:3428).
                item = session
                    .writes
                    .get(&key)
                    .ok_or(Error::InvalidInput("missing TStore write"))?
                    .clone();
                item.version = commit;
                Some(session.lease.clone() as Arc<dyn OperationContext>)
            }
            ApplyContext::SecondaryRedo | ApplyContext::RecoveryRedo => None,
            _ => return Err(Error::new(ErrorKind::Unsupported, "TStore requires redo")),
        };
        let rows = state.versions.entry(key).or_default();
        let present = rows.last().is_some_and(|row| row.value.is_some());
        if let Some(previous) = rows.last() {
            if previous.version > commit {
                return Err(Error::InvalidInput("regressing TStore version"));
            }
            if previous.version == commit {
                rows.pop();
            }
        }
        let live = item.value.is_some();
        rows.push(item);
        state.count = state.count + usize::from(live) - usize::from(present);
        Ok(lease)
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> IStateProvider2 for Store<K, V> {
    fn get_name(&self) -> &str {
        &self.name
    }
    fn get_children(&self, _: &str) -> Result<Vec<StateProviderInfo>> {
        Ok(Vec::new())
    }
    fn initialize(
        &self,
        owner: Weak<dyn ITransactionalReplicator>,
        _: &Path,
        children: Option<&[Arc<dyn IStateProvider2>]>,
    ) -> Result<()> {
        if children.is_some() || owner.upgrade().is_none() {
            return Err(Error::InvalidInput("invalid TStore owner or children"));
        }
        self.owner
            .set(owner)
            .map_err(|_| Error::InvalidInput("TStore already initialized"))
    }
    fn open(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            self.owner()?;
            self.state.lock().unwrap().open = true;
            Ok(())
        })
    }
    fn change_role(&self, role: ReplicaRole, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            let mut state = self.state.lock().unwrap();
            if state.role != role {
                state.role = role;
                state.sessions.clear();
                self.changed.notify_waiters();
            }
            Ok(())
        })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.stop();
            Ok(())
        })
    }
    fn abort(&self) {
        self.stop();
    }
    fn prepare_for_remove(
        &self,
        tx: Arc<dyn TransactionBase>,
        cancel: Cancellation,
    ) -> ApiFuture<'_, ()> {
        Box::pin(self.lock_for_remove(tx, cancel))
    }
    fn remove_state(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            self.stop();
            let mut state = self.state.lock().unwrap();
            state.versions.clear();
            state.count = 0;
            state.prepared = None;
            state.completed = Arc::default();
            Ok(())
        })
    }

    fn prepare_checkpoint(&self, lsn: i64) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let rows: Vec<_> = state
            .versions
            .values()
            .filter_map(|versions| {
                versions
                    .iter()
                    .rev()
                    .find(|item| item.version <= lsn)
                    .filter(|item| item.value.is_some())
                    .cloned()
            })
            .collect();
        state.prepared = Some((lsn, rows.into()));
        Ok(())
    }
    fn perform_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move { check_cancel(&cancel) })
    }
    fn complete_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            let owner = self.owner()?;
            let mut state = self.state.lock().unwrap();
            let (lsn, snapshot) = state
                .prepared
                .take()
                .ok_or(Error::InvalidInput("missing TStore checkpoint"))?;
            // A snapshot reader pins [commit, next commit). Reconsider pinned
            // versions at the next checkpoint, including deleted keys.
            for rows in state.versions.values_mut() {
                let mut keep = Vec::new();
                for pair in rows.windows(2) {
                    if pair[1].version > lsn
                        || !owner
                            .try_remove_version(self.id, pair[0].version, pair[1].version)?
                            .can_be_removed
                    {
                        keep.push(pair[0].clone());
                    }
                }
                let Some(latest) = rows.last() else { continue };
                if latest.version > lsn || latest.value.is_some() || !keep.is_empty() {
                    keep.push(latest.clone());
                }
                *rows = keep;
            }
            state.versions.retain(|_, rows| !rows.is_empty());
            state.completed = snapshot;
            Ok(())
        })
    }
    fn recover_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move { check_cancel(&cancel) })
    }
    fn backup_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Error::new(ErrorKind::Unsupported, "volatile TStore backup")) })
    }
    fn restore_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async {
            Err(Error::new(
                ErrorKind::Unsupported,
                "volatile TStore restore",
            ))
        })
    }
    fn get_current_state(&self) -> Result<Option<Arc<dyn IOperationDataStream>>> {
        let snapshot = self.state.lock().unwrap().completed.clone();
        Ok(Some(Arc::new(copy::Stream::new(snapshot))))
    }
    fn begin_setting_current_state(&self) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let mut state = self.state.lock().unwrap();
            if !state.open || state.installing.is_some() {
                return Err(Error::InvalidInput("invalid TStore BeginCopy"));
            }
            state.installing = Some(copy::Receiver::new());
            Ok(())
        })
    }
    fn set_current_state(
        &self,
        _: i64,
        data: OperationData,
        cancel: Cancellation,
    ) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let mut receiver = self
                .state
                .lock()
                .unwrap()
                .installing
                .take()
                .ok_or(Error::InvalidInput("missing TStore BeginCopy"))?;
            check_cancel(&cancel)?;
            receiver.push(data, self.keys.as_ref(), self.values.as_ref())?;
            self.state.lock().unwrap().installing = Some(receiver);
            Ok(())
        })
    }
    fn end_setting_current_state(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let mut state = self.state.lock().unwrap();
            let receiver = state
                .installing
                .take()
                .ok_or(Error::InvalidInput("missing TStore BeginCopy"))?;
            check_cancel(&cancel)?;
            state.versions = receiver.finish()?;
            state.count = state.versions.len();
            Ok(())
        })
    }
    fn apply(
        &self,
        lsn: i64,
        tx: Arc<dyn TransactionBase>,
        context: ApplyContext,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>> {
        Box::pin(async move {
            self.redo(
                lsn,
                tx.as_ref(),
                context,
                metadata.ok_or(Error::InvalidInput("missing TStore metadata"))?,
                data.ok_or(Error::InvalidInput("missing TStore redo"))?,
            )
        })
    }
    fn unlock(&self, context: &dyn OperationContext) -> Result<()> {
        let lease = (context as &dyn Any)
            .downcast_ref::<Lease<K, V>>()
            .ok_or(Error::InvalidInput("invalid TStore context"))?;
        if !lease.belongs_to(self) {
            return Err(Error::InvalidInput("foreign TStore context"));
        }
        lease.unlock()
    }
}
