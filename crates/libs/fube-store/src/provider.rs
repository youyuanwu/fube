// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h: primary write-set publication, secondary redo/undo, Unlock and
//! checkpoint and copy lifecycle.

use crate::{
    codec::{Item, Kind},
    copy,
    persistence::Action,
    transaction::{check_cancel, Lease},
    Binding, IDictionaryChangeHandler, Phase, Store, VersionIndex,
};
use fube_txn::{
    ApiFuture, ApplyContext, Cancellation, Error, ErrorKind, IOperationDataStream, IStateProvider2,
    ITransactionalReplicator, LockContext, OperationContext, OperationData, ReplicaRole, Result,
    StateProviderInfo, TransactionBase,
};
use std::{
    any::Any,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
};

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> Store<K, V> {
    pub(crate) fn stop(&self) {
        let mut state = self.state.lock().unwrap();
        state.phase = Phase::Closed;
        state.sweep = None;
        state.sessions.clear();
        let task = state.volatile_consolidation.take();
        let disk = state.disk.take();
        state.copy_snapshot = None;
        if self.persisted() {
            state.versions = VersionIndex::new(Default::default());
        } else {
            state.versions.clear_snapshots();
        }
        drop(state);
        self.changed.notify_waiters();
        drop(task);
        drop(disk);
    }

    async fn apply_operation(
        &self,
        lsn: i64,
        tx: Arc<dyn TransactionBase>,
        context: ApplyContext,
        metadata: OperationData,
        data: Option<OperationData>,
    ) -> Result<Option<Arc<dyn OperationContext>>> {
        let id = tx.get_transaction_id();
        let commit = tx.get_commit_sequence_number();
        if id == 0
            || lsn <= 0
            || commit < lsn
            || (id < 0 && (commit != lsn || !tx.get_is_atomic_operation()))
        {
            return Err(Error::InvalidInput("invalid TStore apply identity"));
        }
        if context == ApplyContext::SecondaryFalseProgress {
            if id < 0 || data.is_some() {
                return Err(Error::InvalidInput("TStore undo requires null data"));
            }
            return self.undo_false_progress(tx, metadata).await;
        }
        let (checkpoint, performed) = {
            let state = self.state.lock().unwrap();
            if !state.ready() {
                return Err(Error::Closed);
            }
            (state.checkpoint_lsn, state.performed_lsn)
        };
        if let Some(checkpoint) = checkpoint {
            // Store::IsDuplicateApply uses the transaction commit, not the
            // constituent LSN. The checkpoint boundary itself is not a commit.
            if commit < checkpoint
                && matches!(
                    context,
                    ApplyContext::RecoveryRedo | ApplyContext::SecondaryRedo
                )
            {
                return Ok(None);
            }
            if commit <= checkpoint {
                return Err(Error::InvalidInput(
                    "invalid TStore commit at checkpoint boundary",
                ));
            }
        }
        if context == ApplyContext::SecondaryRedo && performed.is_some_and(|lsn| commit <= lsn) {
            return Err(Error::InvalidInput(
                "TStore secondary redo precedes performed checkpoint",
            ));
        }
        let data = data.ok_or(Error::InvalidInput("missing TStore redo"))?;
        if id < 0 {
            crate::codec::validate_clear(id, &metadata, &data)?;
            return self.apply_clear(tx, context).await;
        }
        let mut item = Item::decode(id, commit, metadata, data)?;
        let key = self.keys.read(&item.key)?;
        // Primary publication uses the final write-set item, but notifications
        // carry each constituent operation's original kind and value.
        let kind = item.kind;
        let value = item
            .memory_value()?
            .map(|v| self.values.read(v))
            .transpose()?;
        let owner = self.owner()?;
        let primary = context == ApplyContext::PrimaryRedo;
        let idempotent = match context {
            ApplyContext::PrimaryRedo => false,
            ApplyContext::RecoveryRedo => true,
            ApplyContext::SecondaryRedo => !owner.get_is_readable() || checkpoint.is_none(),
            _ => return Err(Error::new(ErrorKind::Unsupported, "TStore requires redo")),
        };
        let replay = if primary {
            None
        } else {
            Some(self.session(tx.clone())?)
        };
        let (lease, unlock, notification) = {
            let mut state = self.state.lock().unwrap();
            if !state.ready() {
                return Err(Error::Closed);
            }
            let session = state
                .sessions
                .get(&id)
                .ok_or(Error::InvalidInput("missing TStore transaction"))?;
            let (lease, unlock) = if let Some((lease, created)) = replay {
                if !Arc::ptr_eq(&lease, &session.lease) {
                    return Err(Error::Closed);
                }
                if !state.versions.should_redo(&key, &item, idempotent)? {
                    return Ok(created.then_some(lease));
                }
                (lease, created)
            } else {
                item = session
                    .writes
                    .get(&key)
                    .ok_or(Error::InvalidInput("missing TStore write"))?
                    .clone();
                item.version = commit;
                (session.lease.clone(), true)
            };
            let notification = state
                .handler
                .as_ref()
                .filter(|_| state.mask.contains(kind.into()))
                .map(|handler| (handler.clone(), key.clone()));
            state
                .versions
                .apply(owner.as_ref(), self.id, key, item, kind)?;
            self.watch_snapshots(&mut state.versions);
            (lease, unlock, notification)
        };
        if let Some((handler, key)) = notification {
            let transaction = lease.transaction()?;
            Self::notify_change(
                handler.as_ref(),
                transaction.as_ref(),
                kind,
                key,
                value,
                primary,
            )
            .await?;
        }
        Ok(unlock.then_some(lease))
    }

    // Store.h:3624-3781,5073-5140. The first constituent owns Unlock for
    // this store, even when multiple operations on one key share the End.
    async fn undo_false_progress(
        &self,
        tx: Arc<dyn TransactionBase>,
        metadata: OperationData,
    ) -> Result<Option<Arc<dyn OperationContext>>> {
        let id = tx.get_transaction_id();
        let commit = tx.get_commit_sequence_number();
        let (kind, bytes) = Item::decode_metadata(id, &metadata)?;
        let key = self.keys.read(bytes)?;
        let (lease, created) = self.session(tx.clone())?;
        let (change, restored, handler) = {
            let mut state = self.state.lock().unwrap();
            if !state.ready() {
                return Err(Error::Closed);
            }
            if self.persisted() {
                state.disk.as_ref().ok_or(Error::Closed)?.check_idle()?;
                if commit <= state.checkpoint_lsn.ok_or(Error::Closed)? {
                    return Err(Error::InvalidInput(
                        "cannot undo checkpointed TStore commit",
                    ));
                }
            }
            let Some((change, restored)) = state.versions.undo(&key, commit, kind)? else {
                return Ok(created.then_some(lease));
            };
            let handler = state
                .handler
                .as_ref()
                .filter(|_| state.mask.contains(change.into()))
                .cloned();
            (change, restored, handler)
        };
        let bytes = match restored {
            Some(value) => Some(match value.resident() {
                Some(bytes) => bytes,
                None => self.worker.run(async move { value.bytes(true) }).await?,
            }),
            None => None,
        };
        if let Some(handler) = handler {
            let value = bytes.map(|bytes| self.values.read(&bytes)).transpose()?;
            let transaction = lease.transaction()?;
            Self::notify_change(
                handler.as_ref(),
                transaction.as_ref(),
                change,
                key,
                value,
                false,
            )
            .await?;
        }
        let mut state = self.state.lock().unwrap();
        if !state.ready()
            || !state
                .sessions
                .get(&id)
                .is_some_and(|s| Arc::ptr_eq(&lease, &s.lease))
        {
            return Err(Error::Closed);
        }
        state.versions.finish_undo(change);
        Ok(created.then_some(lease))
    }

    fn notify_change<'a>(
        handler: &'a dyn IDictionaryChangeHandler<K, V>,
        tx: &'a dyn TransactionBase,
        kind: Kind,
        key: K,
        value: Option<V>,
        primary: bool,
    ) -> ApiFuture<'a, ()> {
        let commit = tx.get_commit_sequence_number();
        match (kind, value) {
            (Kind::Add, Some(value)) => handler.on_added(tx, key, value, commit, primary),
            (Kind::Update, Some(value)) => handler.on_updated(tx, key, value, commit, primary),
            (Kind::Remove, None) => handler.on_removed(tx, key, commit, primary),
            _ => Box::pin(async { Err(Error::InvalidInput("invalid TStore change payload")) }),
        }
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
        folder: &Path,
        children: Option<&[Arc<dyn IStateProvider2>]>,
    ) -> Result<()> {
        if children.is_some() {
            return Err(Error::InvalidInput("invalid TStore owner or children"));
        }
        let replicator = owner.upgrade().ok_or(Error::Closed)?;
        let directory = replicator
            .get_has_persisted_state()
            .then(|| folder.to_owned());
        self.owner
            .set(Binding { owner, directory })
            .map_err(|_| Error::InvalidInput("TStore already initialized"))
    }
    fn open(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            self.owner()?;
            self.runtime.get_or_init(tokio::runtime::Handle::current);
            if self.persisted() {
                return self.disk_action(Action::Open, cancel).await;
            }
            let mut state = self.state.lock().unwrap();
            state.checkpoint_lsn = Some(0);
            state.phase = Phase::Ready;
            Ok(())
        })
    }
    fn change_role(&self, role: ReplicaRole, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            // Only guard destructive lifecycle callbacks. Role changes do not
            // own transaction locks; Unlock and Dispose release them.
            self.state.lock().unwrap().role = role;
            Ok(())
        })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            // Store.h:1737-1778 fences entry before draining prime holders.
            // Native Close proceeds even when the ten-second drain expires.
            {
                let mut state = self.state.lock().unwrap();
                state.phase = Phase::Closed;
                state.sweep = None;
            }
            self.changed.notify_waiters();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                let changed = self.changed.notified();
                if !self.state.lock().unwrap().prime_held() {
                    break;
                }
                if tokio::time::timeout_at(deadline, changed).await.is_err() {
                    break;
                }
            }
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
            if self.persisted() {
                return self.disk_action(Action::Remove, cancel).await;
            }
            self.stop();
            let mut state = self.state.lock().unwrap();
            state.versions = VersionIndex::new(Default::default());
            state.volatile_prepare_lsn = None;
            state.performed_lsn = None;
            Ok(())
        })
    }

    fn prepare_checkpoint(&self, lsn: i64) -> Result<()> {
        let owner = self.owner()?;
        let mut state = self.state.lock().unwrap();
        if !state.ready() {
            return Err(Error::Closed);
        }
        if self.persisted() {
            state.prepare_disk(owner.as_ref(), self.id, lsn)?;
        } else {
            if state.performed_lsn.is_some() {
                return Err(Error::InvalidInput("TStore checkpoint awaiting Complete"));
            }
            state.versions.prepare(owner.as_ref(), self.id, lsn)?;
            state.volatile_prepare_lsn = Some(lsn);
        }
        self.watch_snapshots(&mut state.versions);
        Ok(())
    }
    fn perform_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            if self.persisted() {
                return self.disk_action(Action::Perform, cancel).await;
            }
            let _prime = self
                .maintenance_read(std::time::Duration::from_secs(1), &cancel)
                .await?;
            check_cancel(&cancel)?;
            let owner = self.owner()?;
            let mut state = self.state.lock().unwrap();
            if !state.ready() {
                return Err(Error::Closed);
            }
            crate::consolidation::Task::process(&mut state.volatile_consolidation)?;
            state.versions.append_delta(owner.as_ref(), self.id)?;
            self.watch_snapshots(&mut state.versions);
            if state.volatile_consolidation.is_none() {
                if let Some(work) = state.versions.consolidation() {
                    state.volatile_consolidation = Some(self.start_consolidation(work, None)?);
                }
            }
            state.performed_lsn = state.volatile_prepare_lsn.take();
            Ok(())
        })
    }
    fn complete_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            if self.persisted() {
                return self.disk_action(Action::Complete, cancel).await;
            }
            let mut state = self.state.lock().unwrap();
            let lsn = state
                .performed_lsn
                .take()
                .ok_or(Error::InvalidInput("missing TStore checkpoint"))?;
            state.checkpoint_lsn = state.checkpoint_lsn.max(Some(lsn));
            Ok(())
        })
    }
    fn recover_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            if self.persisted() {
                self.disk_action(Action::Recover, cancel).await?;
                let store = self.this.upgrade().ok_or(Error::Closed)?;
                return self
                    .worker
                    .run(async move { store.notify_rebuilt().await })
                    .await;
            }
            self.notify_rebuilt().await
        })
    }
    fn backup_checkpoint(&self, directory: PathBuf, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            if !self.persisted() {
                return Err(Error::new(ErrorKind::Unsupported, "volatile TStore backup"));
            }
            let snapshot = {
                let state = self.state.lock().unwrap();
                if !state.ready() || self.worker.is_removing_state() {
                    return Err(Error::Closed);
                }
                state.copy_snapshot.clone().ok_or(Error::Closed)?
            };
            self.worker
                .run(async move { snapshot.backup(&directory, &cancel) })
                .await
        })
    }
    fn restore_checkpoint(&self, directory: PathBuf, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            if !self.persisted() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "volatile TStore restore",
                ));
            }
            self.disk_action(Action::Restore(directory), cancel).await
        })
    }
    fn get_current_state(&self) -> Result<Option<Arc<dyn IOperationDataStream>>> {
        let state = self.state.lock().unwrap();
        if !state.ready() || self.worker.is_removing_state() {
            return Err(Error::Closed);
        }
        if self.persisted() {
            return Ok(Some(Arc::new(copy::StoreCopyStream::new(
                self.this.upgrade().ok_or(Error::Closed)?,
            ))));
        }
        Ok(Some(Arc::new(copy::VolatileStoreCopyStream::new(
            state.versions.checkpoint_view(),
        ))))
    }
    fn begin_setting_current_state(&self) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            if self.worker.is_removing_state() {
                return Err(Error::Closed);
            }
            if matches!(self.state.lock().unwrap().phase, Phase::Recovering) {
                // A retained deleted provider may have been opened without Recover.
                self.disk_action(Action::Recover, Cancellation::default())
                    .await?;
            }
            let mut state = self.state.lock().unwrap();
            if !matches!(state.phase, Phase::Ready | Phase::CopyFailed)
                || state.role == ReplicaRole::Primary
            {
                return Err(Error::InvalidInput("invalid TStore BeginCopy"));
            }
            // Store.h:2435-2490 also resets a retained provider, without
            // requiring a second Open or RecoverCheckpoint.
            state.phase = if self.persisted() {
                state.disk.as_ref().ok_or(Error::Closed)?.check_idle()?;
                state.sweep = Some(crate::versions::SweepManager::start(self.this.clone()));
                state.copy_snapshot = None;
                Phase::ReceivingFiles(Box::new(copy::CopyManager::new()))
            } else {
                Phase::Receiving(copy::Receiver::new())
            };
            state.sessions.clear();
            state.versions = VersionIndex::new(Default::default());
            // Protocol 2 carries per-key versions but no checkpoint LSN.
            state.checkpoint_lsn = None;
            state.performed_lsn = None;
            state.volatile_prepare_lsn = None;
            let task = state.volatile_consolidation.take();
            let disk = state.disk.take();
            drop(state);
            self.changed.notify_waiters();
            drop(task);
            if let Some(mut disk) = disk {
                let result = disk.cancel_consolidation();
                let mut state = self.state.lock().unwrap();
                if !matches!(state.phase, Phase::ReceivingFiles(_)) {
                    return Err(Error::Closed);
                }
                state.disk = Some(disk);
                result?;
            }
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
            if self.persisted() {
                return self.receive_file_copy(Some(data), cancel).await;
            }
            let mut receiver = self.state.lock().unwrap().take_receiver(Phase::Decoding)?;
            // Invoke user serializers without the state lock. A concurrent
            // Close or Abort must not be undone by the returning callback.
            let result = check_cancel(&cancel)
                .and_then(|()| receiver.push(data, self.keys.as_ref(), self.values.as_ref()));
            let mut state = self.state.lock().unwrap();
            if !matches!(state.phase, Phase::Decoding) {
                return Err(Error::Closed);
            }
            state.phase = if result.is_ok() {
                Phase::Receiving(receiver)
            } else {
                Phase::CopyFailed
            };
            result
        })
    }
    fn end_setting_current_state(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            if self.persisted() {
                return self.receive_file_copy(None, cancel).await;
            }
            let mut state = self.state.lock().unwrap();
            let receiver = state.take_receiver(Phase::CopyFailed)?;
            check_cancel(&cancel)?;
            state.versions = VersionIndex::new(receiver.finish()?);
            state.phase = Phase::Ready;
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
            self.apply_operation(
                lsn,
                tx,
                context,
                metadata.ok_or(Error::InvalidInput("missing TStore metadata"))?,
                data,
            )
            .await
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
