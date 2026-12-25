// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h: primary write-set publication, secondary redo, Unlock and
//! volatile checkpoint/copy lifecycle.

use crate::{
    codec::{Item, Kind},
    copy,
    transaction::{check_cancel, Lease},
    Phase, Store, VersionIndex,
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
        state.phase = Phase::Closed;
        state.sessions.clear();
        drop(state);
        self.changed.notify_waiters();
    }

    async fn redo(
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
        // Primary publication uses the final write-set item, but notifications
        // carry each constituent operation's original kind and value.
        let kind = item.kind;
        let value = item
            .value
            .as_deref()
            .map(|v| self.values.read(v))
            .transpose()?;
        let (lease, notification) = {
            let mut state = self.state.lock().unwrap();
            if !state.ready() {
                return Err(Error::Closed);
            }
            let lease = match context {
                ApplyContext::PrimaryRedo => {
                    let session = state
                        .sessions
                        .get(&id)
                        .ok_or(Error::InvalidInput("missing TStore transaction"))?;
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
            let notification = state
                .handler
                .as_ref()
                .filter(|_| state.mask.contains(kind.into()))
                .map(|handler| (handler.clone(), key.clone()));
            state
                .versions
                .apply(self.owner()?.as_ref(), self.id, key, item)?;
            (lease, notification)
        };
        if let Some((handler, key)) = notification {
            let primary = context == ApplyContext::PrimaryRedo;
            let callback = match (kind, value) {
                (Kind::Add, Some(value)) => handler.on_added(tx, key, value, commit, primary),
                (Kind::Update, Some(value)) => handler.on_updated(tx, key, value, commit, primary),
                (Kind::Remove, None) => handler.on_removed(tx, key, commit, primary),
                _ => return Err(Error::InvalidInput("invalid TStore change payload")),
            };
            callback.await?;
        }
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
            self.state.lock().unwrap().phase = Phase::Ready;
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
            // Store.h:1737-1778 fences entry before draining prime holders.
            // Native Close proceeds even when the ten-second drain expires.
            self.state.lock().unwrap().phase = Phase::Closed;
            self.changed.notify_waiters();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                let changed = self.changed.notified();
                if !self
                    .state
                    .lock()
                    .unwrap()
                    .sessions
                    .values()
                    .any(|s| s.holds_prime_lock())
                {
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
            self.stop();
            let mut state = self.state.lock().unwrap();
            state.versions = VersionIndex::new(Default::default());
            state.prepared = None;
            state.completed = Arc::default();
            Ok(())
        })
    }

    fn prepare_checkpoint(&self, lsn: i64) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if !state.ready() {
            return Err(Error::Closed);
        }
        state.prepared = Some((lsn, state.versions.prepare(lsn)));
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
                .clone()
                .ok_or(Error::InvalidInput("missing TStore checkpoint"))?;
            state.versions.consolidate(owner.as_ref(), self.id, lsn)?;
            state.completed = snapshot;
            state.prepared = None;
            Ok(())
        })
    }
    fn recover_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            self.notify_rebuilt().await
        })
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
        let state = self.state.lock().unwrap();
        if !state.ready() {
            return Err(Error::Closed);
        }
        Ok(Some(Arc::new(copy::Stream::new(state.completed.clone()))))
    }
    fn begin_setting_current_state(&self) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let mut state = self.state.lock().unwrap();
            if !matches!(state.phase, Phase::Ready | Phase::CopyFailed)
                || state.role == ReplicaRole::Primary
            {
                return Err(Error::InvalidInput("invalid TStore BeginCopy"));
            }
            // Store.h:2435-2490 also resets a retained provider, without
            // requiring a second Open or RecoverCheckpoint.
            state.phase = Phase::Receiving(copy::Receiver::new());
            state.sessions.clear();
            state.versions = VersionIndex::new(Default::default());
            state.prepared = None;
            state.completed = Arc::default();
            drop(state);
            self.changed.notify_waiters();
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
            let mut state = self.state.lock().unwrap();
            let receiver = state.take_receiver(Phase::CopyFailed)?;
            check_cancel(&cancel)?;
            state.versions = VersionIndex::new(receiver.finish()?);
            state.completed = state.versions.prepare(i64::MAX);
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
            self.redo(
                lsn,
                tx.as_ref(),
                context,
                metadata.ok_or(Error::InvalidInput("missing TStore metadata"))?,
                data.ok_or(Error::InvalidInput("missing TStore redo"))?,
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
