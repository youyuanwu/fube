// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! ReliableConcurrentQueue.cs:813-1297. The provider has no child stores.

use super::{
    check, checkpoint, decode, invalid, Binding, Operation, Provider, State, StateSerializer,
};
use fube_txn::{
    ApiFuture, ApplyContext, Cancellation, Error, FactoryArguments, IOperationDataStream,
    IStateProvider2, IStateProvider2Factory, ITransactionalReplicator, LockContext,
    OperationContext, OperationData, ReplicaRole, Result, StateProviderInfo, TransactionBase,
};
use std::{
    any::Any,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock};

pub(crate) struct Factory<T>(pub Arc<dyn StateSerializer<T>>);

impl<T: 'static> IStateProvider2Factory for Factory<T> {
    fn create(&self, args: &FactoryArguments) -> Result<Arc<dyn IStateProvider2>> {
        if args.initialization_parameters.is_some() {
            return Err(invalid());
        }
        Ok(Arc::new(Provider {
            name: args.name.clone(),
            id: args.state_provider_id,
            values: self.0.clone(),
            worker: args.worker.clone(),
            binding: OnceLock::new(),
            prime: Arc::new(RwLock::new(())),
            state: Arc::new(Mutex::new(State::default())),
        }))
    }
}

struct Publish(i64);
impl OperationContext for Publish {}

struct Remove(Mutex<Option<OwnedRwLockWriteGuard<()>>>);
impl OperationContext for Remove {}
impl LockContext for Remove {
    fn is_tracking_context(&self) -> bool {
        false
    }
    fn unlock(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
}

impl<T: 'static> Provider<T> {
    fn folder(&self) -> Result<Option<PathBuf>> {
        Ok(self.binding.get().ok_or(Error::Closed)?.folder.clone())
    }

    async fn transfer(&self, other: PathBuf, restore: bool, cancel: Cancellation) -> Result<()> {
        check(&cancel)?;
        let folder = self.folder()?.ok_or_else(invalid)?;
        let (from, to) = if restore {
            (other, folder)
        } else {
            (folder, other)
        };
        let values = self.values.clone();
        self.worker
            .run(async move { checkpoint::transfer(&from, &to, values.as_ref()) })
            .await
    }
}

impl<T: 'static> IStateProvider2 for Provider<T> {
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
            return Err(invalid());
        }
        let folder = owner
            .upgrade()
            .ok_or(Error::Closed)?
            .get_has_persisted_state()
            .then(|| folder.to_owned());
        self.binding
            .set(Binding { owner, folder })
            .map_err(|_| invalid())
    }

    fn open(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check(&cancel)?;
            self.owner()?;
            Ok(())
        })
    }

    fn change_role(&self, role: ReplicaRole, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check(&cancel)?;
            let old = self.state.lock().unwrap().role;
            if old == ReplicaRole::Primary
                && !matches!(role, ReplicaRole::Primary | ReplicaRole::None)
            {
                tokio::select! {
                    _ = cancel.cancelled() => return Err(super::canceled()),
                    _guard = self.prime.write() => self.state.lock().unwrap().role = role,
                }
            } else {
                self.state.lock().unwrap().role = role;
            }
            Ok(())
        })
    }

    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.abort();
            Ok(())
        })
    }

    fn abort(&self) {
        self.state.lock().unwrap().closed = true;
    }

    fn prepare_checkpoint(&self, _: i64) -> Result<()> {
        let stable = self.owner()?.get_last_stable_sequence_number()?;
        self.state.lock().unwrap().prepare(stable)
    }

    fn perform_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check(&cancel)?;
            let snapshot = self
                .state
                .lock()
                .unwrap()
                .prepared
                .take()
                .ok_or_else(invalid)?;
            if let Some(folder) = self.folder()? {
                let rows = snapshot.clone();
                self.worker
                    .run(async move { checkpoint::stage(&folder, &rows) })
                    .await?;
            }
            self.state.lock().unwrap().performed = Some(snapshot);
            Ok(())
        })
    }

    fn complete_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check(&cancel)?;
            let cold = {
                let state = self.state.lock().unwrap();
                if state.ready && state.performed.is_none() {
                    return Err(invalid());
                }
                (!state.ready).then(|| self.values.clone())
            };
            if let Some(folder) = self.folder()? {
                self.worker
                    .run(async move { checkpoint::complete(&folder, cold.as_deref()) })
                    .await?;
            }
            let mut state = self.state.lock().unwrap();
            if let Some(snapshot) = state.performed.take() {
                state.current = snapshot;
            }
            Ok(())
        })
    }

    fn recover_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check(&cancel)?;
            let rows = match self.folder()? {
                Some(folder) if !self.worker.is_removing_state() => {
                    let values = self.values.clone();
                    self.worker
                        .run(async move { checkpoint::recover(&folder, values.as_ref()) })
                        .await?
                }
                _ => Default::default(),
            };
            self.state.lock().unwrap().install(rows);
            Ok(())
        })
    }

    fn backup_checkpoint(&self, folder: PathBuf, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(self.transfer(folder, false, cancel))
    }

    fn restore_checkpoint(&self, folder: PathBuf, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(self.transfer(folder, true, cancel))
    }

    fn remove_state(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            // State Manager removes the provider-ID directory.
            let mut state = self.state.lock().unwrap();
            *state = State::default();
            state.closed = true;
            Ok(())
        })
    }

    fn get_current_state(&self) -> Result<Option<Arc<dyn IOperationDataStream>>> {
        let state = self.state.lock().unwrap();
        state.check()?;
        Ok(Some(checkpoint::stream(state.current.clone())))
    }

    fn begin_setting_current_state(&self) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let mut state = self.state.lock().unwrap();
            if state.closed || state.role == ReplicaRole::Primary || state.receiving.is_some() {
                return Err(invalid());
            }
            state.receiving = Some(checkpoint::Receiver::default());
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
            check(&cancel)?;
            let [bytes] = data.segments() else {
                return Err(invalid());
            };
            let mut receiver = self
                .state
                .lock()
                .unwrap()
                .receiving
                .take()
                .ok_or_else(invalid)?;
            receiver.push(bytes, self.values.as_ref())?;
            self.state.lock().unwrap().receiving = Some(receiver);
            Ok(())
        })
    }

    fn end_setting_current_state(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            check(&cancel)?;
            let mut state = self.state.lock().unwrap();
            let snapshot = state.receiving.take().ok_or_else(invalid)?.finish()?;
            state.install(snapshot);
            Ok(())
        })
    }

    fn prepare_for_remove(
        &self,
        tx: Arc<dyn TransactionBase>,
        cancel: Cancellation,
    ) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let guard = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(super::canceled()),
                lock = tokio::time::timeout(Duration::from_secs(1), self.prime.clone().write_owned()) => lock.map_err(|_| Error::Timeout)?,
            };
            tx.add_lock_context(Arc::new(Remove(Mutex::new(Some(guard)))))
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
            let commit = tx.get_commit_sequence_number();
            if lsn <= 0 || commit < lsn || tx.get_transaction_id() <= 0 {
                return Err(invalid());
            }
            let op = decode(metadata, data)?;
            let id = match &op {
                Operation::Enqueue(id, bytes) => {
                    checkpoint::validate_size(bytes.len())?;
                    if context != ApplyContext::PrimaryRedo {
                        self.values.read(bytes)?;
                    }
                    *id
                }
                Operation::Dequeue(id) | Operation::UndoEnqueue(id) => *id,
            };
            let stable = if context == ApplyContext::SecondaryFalseProgress {
                self.owner()?.get_last_stable_sequence_number()?
            } else {
                0
            };
            let publish = self.state.lock().unwrap().apply(
                op,
                tx.get_transaction_id(),
                commit,
                context,
                stable,
            )?;
            Ok(publish.then(|| Arc::new(Publish(id)) as Arc<dyn OperationContext>))
        })
    }

    fn unlock(&self, context: &dyn OperationContext) -> Result<()> {
        let publish = (context as &dyn Any)
            .downcast_ref::<Publish>()
            .ok_or_else(invalid)?;
        self.state.lock().unwrap().publish(publish.0)
    }
}
