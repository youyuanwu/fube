// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Test-only point map. Store.h:510-551,851-932,3428-3483,4453-4479 and
//! StoreTransaction.h:310-358 guide locks, own writes, Apply and Unlock.
//! Payloads, fault injection and initialization are not product TStore.

use super::{status::Status, transaction::own, version::Completion};
use crate::*;
use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::Notify;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PointEvent {
    Callback {
        kind: CallbackKind,
        completed: bool,
    },
    Prepare(SequenceNumber),
    CopySet {
        number: i64,
        data: OperationData,
        cancelled: bool,
    },
    Apply {
        operation: SequenceNumber,
        commit: SequenceNumber,
        transaction: TransactionId,
        role: ApplyContext,
        metadata: Option<OperationData>,
        key: i64,
        value: i64,
    },
    Unlock {
        capture: u64,
        transaction: TransactionId,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum CallbackKind {
    Prepare,
    Perform,
    Complete,
    BeginCopy,
    SetCopy,
    EndCopy,
    GetCopy,
}

#[derive(Clone)]
pub(crate) struct CallbackPlan {
    pub(crate) gate: Option<Completion<()>>,
    pub(crate) result: Result<()>,
    pub(crate) on_enter: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for CallbackPlan {
    fn default() -> Self {
        Self {
            gate: None,
            result: Ok(()),
            on_enter: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PointVersion {
    pub(crate) commit: SequenceNumber,
    pub(crate) operation: SequenceNumber,
    pub(crate) value: i64,
}

#[derive(Clone, Copy)]
pub(crate) enum CaptureResult {
    Replace,
    RetainOriginal,
}

#[derive(Clone)]
pub(crate) struct ApplyPlan {
    pub(crate) gate: Option<Completion<()>>,
    pub(crate) result: Result<()>,
    pub(crate) capture: CaptureResult,
    pub(crate) on_enter: Option<Arc<dyn Fn() + Send + Sync>>,
}
impl Default for ApplyPlan {
    fn default() -> Self {
        Self {
            gate: None,
            result: Ok(()),
            capture: CaptureResult::Replace,
            on_enter: None,
        }
    }
}

#[derive(Default)]
struct KeyLock {
    writer: Option<TransactionId>,
    readers: BTreeSet<TransactionId>,
}
#[derive(Default)]
struct PointWrites {
    keys: BTreeSet<i64>,
    writes: BTreeMap<i64, i64>,
    completed: bool,
}
struct PointTransaction {
    id: TransactionId,
    writes: Mutex<PointWrites>,
}

pub(crate) struct PointContext {
    provider: Weak<PointProvider>,
    transaction: Arc<PointTransaction>,
    pub(crate) capture: u64,
}
impl OperationContext for PointContext {}
impl LockContext for PointContext {
    fn is_tracking_context(&self) -> bool {
        false
    }
    fn unlock(&self) -> Result<()> {
        self.provider
            .upgrade()
            .ok_or_else(|| Status::ObjectClosed.error())?
            .release(&self.transaction)
    }
}

#[derive(Default)]
struct PointState {
    locks: BTreeMap<i64, KeyLock>,
    transactions: BTreeMap<TransactionId, Arc<PointTransaction>>,
    versions: BTreeMap<i64, Vec<PointVersion>>,
    events: Vec<PointEvent>,
    apply: VecDeque<ApplyPlan>,
    unlock: VecDeque<Result<()>>,
    capture: u64,
    /// Explicit local fixture policy: failed Apply rejects subsequent reads.
    read_faulted: bool,
    closed: bool,
    callbacks: BTreeMap<CallbackKind, VecDeque<CallbackPlan>>,
    checkpoint_prepared: Option<BTreeMap<i64, i64>>,
    checkpoint_performed: Option<BTreeMap<i64, i64>>,
    checkpoint_completed: Option<BTreeMap<i64, i64>>,
    copying: Option<BTreeMap<i64, i64>>,
    copied: BTreeMap<i64, i64>,
    stream_override: Option<Option<Vec<OperationData>>>,
}

pub(crate) struct PointProvider {
    self_weak: Weak<Self>,
    name: String,
    state: Mutex<PointState>,
    released: Notify,
}

impl PointProvider {
    /// Finite preinitialized fixture, not native Initialize/Open qualification.
    pub(crate) fn preinitialized(name: &str) -> Arc<Self> {
        Arc::new_cyclic(|self_weak| Self {
            self_weak: self_weak.clone(),
            name: name.to_owned(),
            state: Mutex::new(PointState::default()),
            released: Notify::new(),
        })
    }
    pub(crate) fn events(&self) -> Vec<PointEvent> {
        self.state
            .lock()
            .expect("point state poisoned")
            .events
            .clone()
    }
    pub(crate) fn inject_callback(&self, kind: CallbackKind, plan: CallbackPlan) {
        self.state
            .lock()
            .expect("point state poisoned")
            .callbacks
            .entry(kind)
            .or_default()
            .push_back(plan);
    }
    pub(crate) fn set_copy_stream(&self, stream: Option<Vec<OperationData>>) {
        self.state
            .lock()
            .expect("point state poisoned")
            .stream_override = Some(stream);
    }
    pub(crate) fn copied(&self) -> BTreeMap<i64, i64> {
        self.state
            .lock()
            .expect("point state poisoned")
            .copied
            .clone()
    }
    pub(crate) fn completed_checkpoint(&self) -> Option<BTreeMap<i64, i64>> {
        self.state
            .lock()
            .expect("point state poisoned")
            .checkpoint_completed
            .clone()
    }
    fn callback_plan(&self, kind: CallbackKind) -> CallbackPlan {
        let mut state = self.state.lock().expect("point state poisoned");
        state.events.push(PointEvent::Callback {
            kind,
            completed: false,
        });
        state
            .callbacks
            .get_mut(&kind)
            .and_then(VecDeque::pop_front)
            .unwrap_or_default()
    }
    fn callback_completed(&self, kind: CallbackKind) {
        self.state
            .lock()
            .expect("point state poisoned")
            .events
            .push(PointEvent::Callback {
                kind,
                completed: true,
            });
    }
    async fn callback_wait(&self, plan: CallbackPlan) -> Result<()> {
        if let Some(on_enter) = plan.on_enter {
            on_enter();
        }
        if let Some(gate) = plan.gate {
            gate.wait().await.as_ref().clone()?;
        }
        plan.result?;
        Ok(())
    }
    pub(crate) fn versions(&self, key: i64) -> Vec<PointVersion> {
        self.state
            .lock()
            .expect("point state poisoned")
            .versions
            .get(&key)
            .cloned()
            .unwrap_or_default()
    }
    pub(crate) fn is_locked(&self, key: i64) -> bool {
        self.state
            .lock()
            .expect("point state poisoned")
            .locks
            .get(&key)
            .is_some_and(|lock| lock.writer.is_some() || !lock.readers.is_empty())
    }
    pub(crate) fn inject_apply(&self, plan: ApplyPlan) {
        self.state
            .lock()
            .expect("point state poisoned")
            .apply
            .push_back(plan);
    }
    pub(crate) fn inject_unlock(&self, result: Result<()>) {
        self.state
            .lock()
            .expect("point state poisoned")
            .unlock
            .push_back(result);
    }
    pub(crate) fn read_faulted(&self) -> bool {
        self.state
            .lock()
            .expect("point state poisoned")
            .read_faulted
    }

    fn transaction(
        &self,
        transaction: &dyn TransactionBase,
        state: &mut PointState,
    ) -> Result<Arc<PointTransaction>> {
        let id = transaction.get_transaction_id();
        if let Some(context) = state.transactions.get(&id) {
            return Ok(context.clone());
        }
        let context = Arc::new(PointTransaction {
            id,
            writes: Mutex::new(PointWrites::default()),
        });
        if transaction.get_is_primary_transaction() {
            transaction.add_lock_context(Arc::new(PointContext {
                provider: self.self_weak.clone(),
                transaction: context.clone(),
                capture: 0,
            }))?;
        }
        state.transactions.insert(id, context.clone());
        Ok(context)
    }
    fn context(
        &self,
        transaction: Arc<PointTransaction>,
        state: &mut PointState,
    ) -> Arc<PointContext> {
        state.capture += 1;
        Arc::new(PointContext {
            provider: self.self_weak.clone(),
            transaction,
            capture: state.capture,
        })
    }

    /// Local nonproduct payload: one segment [key:i64 LE,value:i64 LE].
    /// It is provider data, not an additional log envelope.
    pub(crate) fn payload(key: i64, value: i64) -> OperationData {
        let mut bytes = key.to_le_bytes().to_vec();
        bytes.extend_from_slice(&value.to_le_bytes());
        OperationData::new(vec![bytes]).expect("point payload fits")
    }
    fn decode(data: Option<OperationData>) -> Result<(i64, i64)> {
        let data = data.ok_or(Error::InvalidInput("point fixture requires redo data"))?;
        if data.segments().len() != 1 || data.segments()[0].len() != 16 {
            return Err(Error::InvalidInput("invalid local point-fixture payload"));
        }
        let bytes = &data.segments()[0];
        Ok((
            i64::from_le_bytes(bytes[..8].try_into().expect("8 bytes")),
            i64::from_le_bytes(bytes[8..].try_into().expect("8 bytes")),
        ))
    }

    pub(crate) fn stage(
        &self,
        transaction: &dyn Transaction,
        key: i64,
        value: i64,
    ) -> Result<Arc<PointContext>> {
        self.stage_write(transaction, key, Some(value))
    }

    fn stage_write(
        &self,
        transaction: &dyn Transaction,
        key: i64,
        value: Option<i64>,
    ) -> Result<Arc<PointContext>> {
        let mut state = self.state.lock().expect("point state poisoned");
        if state.read_faulted || state.closed {
            return Err(Status::ObjectClosed.error());
        }
        let id = transaction.get_transaction_id();
        let lock = state.locks.entry(key).or_default();
        if lock.writer.is_some_and(|writer| writer != id)
            || lock.readers.iter().any(|reader| *reader != id)
        {
            return Err(Status::ServiceTooBusy.error());
        }
        let context = self.transaction(transaction, &mut state)?;
        let mut writes = context.writes.lock().expect("point transaction poisoned");
        if writes.completed {
            return Err(Status::TransactionNotActive.error());
        }
        state.locks.get_mut(&key).expect("key lock exists").writer = Some(id);
        writes.keys.insert(key);
        if let Some(value) = value {
            writes.writes.insert(key, value);
        }
        drop(writes);
        Ok(self.context(context, &mut state))
    }

    pub(crate) fn write(
        &self,
        transaction: &dyn Transaction,
        provider: StateProviderId,
        key: i64,
        value: i64,
    ) -> Result<Arc<PointContext>> {
        let context = self.stage_write(transaction, key, None)?;
        transaction.add_operation(
            None,
            None,
            Some(Self::payload(key, value)),
            provider,
            Some(context.clone()),
        )?;
        context
            .transaction
            .writes
            .lock()
            .expect("point transaction poisoned")
            .writes
            .insert(key, value);
        Ok(context)
    }

    pub(crate) fn snapshot(
        &self,
        transaction: &dyn TransactionBase,
        key: i64,
        version: SequenceNumber,
    ) -> Result<Option<i64>> {
        let state = self.state.lock().expect("point state poisoned");
        if state.read_faulted || state.closed {
            return Err(Status::ObjectClosed.error());
        }
        if let Some(context) = state.transactions.get(&transaction.get_transaction_id()) {
            if let Some(value) = context
                .writes
                .lock()
                .expect("point transaction poisoned")
                .writes
                .get(&key)
            {
                return Ok(Some(*value));
            }
        }
        Ok(state
            .versions
            .get(&key)
            .and_then(|versions| versions.iter().rev().find(|entry| entry.commit <= version))
            .map(|entry| entry.value))
    }

    pub(crate) fn try_repeatable(
        &self,
        transaction: &dyn TransactionBase,
        key: i64,
    ) -> Result<Option<i64>> {
        let mut state = self.state.lock().expect("point state poisoned");
        if state.read_faulted || state.closed {
            return Err(Status::ObjectClosed.error());
        }
        let id = transaction.get_transaction_id();
        let lock = state.locks.entry(key).or_default();
        if lock.writer.is_some_and(|writer| writer != id) {
            return Err(Status::ServiceTooBusy.error());
        }
        let context = self.transaction(transaction, &mut state)?;
        let mut writes = context.writes.lock().expect("point transaction poisoned");
        if writes.completed {
            return Err(Status::TransactionNotActive.error());
        }
        state
            .locks
            .get_mut(&key)
            .expect("key lock exists")
            .readers
            .insert(id);
        writes.keys.insert(key);
        if let Some(value) = writes.writes.get(&key) {
            return Ok(Some(*value));
        }
        Ok(state
            .versions
            .get(&key)
            .and_then(|versions| versions.last())
            .map(|entry| entry.value))
    }

    pub(crate) fn repeatable(
        &self,
        transaction: Arc<dyn TransactionBase>,
        key: i64,
    ) -> ApiFuture<'static, Option<i64>> {
        let provider = self
            .self_weak
            .upgrade()
            .expect("point provider shared owner");
        own(Box::pin(async move {
            loop {
                let wait = provider.released.notified();
                tokio::pin!(wait);
                wait.as_mut().enable();
                match provider.try_repeatable(transaction.as_ref(), key) {
                    Err(error) if error.native_code() == Some(Status::ServiceTooBusy.code()) => {
                        wait.await
                    }
                    result => return result,
                }
            }
        }))
    }

    fn release(&self, transaction: &Arc<PointTransaction>) -> Result<()> {
        let mut state = self.state.lock().expect("point state poisoned");
        let mut writes = transaction
            .writes
            .lock()
            .expect("point transaction poisoned");
        if writes.completed {
            return Ok(());
        }
        for key in &writes.keys {
            if let Some(lock) = state.locks.get_mut(key) {
                if lock.writer == Some(transaction.id) {
                    lock.writer = None;
                }
                lock.readers.remove(&transaction.id);
                if lock.writer.is_none() && lock.readers.is_empty() {
                    state.locks.remove(key);
                }
            }
        }
        writes.completed = true;
        writes.writes.clear();
        state.transactions.remove(&transaction.id);
        drop(writes);
        drop(state);
        self.released.notify_waiters();
        Ok(())
    }
}

struct PointStream {
    data: Mutex<VecDeque<OperationData>>,
    disposed: Mutex<bool>,
}

impl IOperationDataStream for PointStream {
    fn get_next(&self, cancellation: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            if *self.disposed.lock().expect("point stream poisoned") {
                return Err(Status::ObjectClosed.error());
            }
            if cancellation.is_cancelled() {
                return Err(Status::Cancelled.error());
            }
            Ok(self.data.lock().expect("point stream poisoned").pop_front())
        })
    }
    fn dispose(&self) -> Result<()> {
        *self.disposed.lock().expect("point stream poisoned") = true;
        self.data.lock().expect("point stream poisoned").clear();
        Ok(())
    }
}

impl IStateProvider2 for PointProvider {
    fn get_name(&self) -> &str {
        &self.name
    }
    fn get_children(&self, _: &str) -> Result<Vec<StateProviderInfo>> {
        Ok(Vec::new())
    }
    fn initialize(
        &self,
        _: Weak<dyn ITransactionalReplicator>,
        _: &Path,
        _: Option<&[Arc<dyn IStateProvider2>]>,
    ) -> Result<()> {
        Err(Status::NotImplemented.error())
    }
    fn open(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn change_role(&self, _: ReplicaRole, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn abort(&self) {
        let mut state = self.state.lock().expect("point state poisoned");
        state.closed = true;
        state.locks.clear();
        drop(state);
        self.released.notify_waiters();
    }
    fn prepare_checkpoint(&self, lsn: SequenceNumber) -> Result<()> {
        if lsn < 0 {
            return Err(Status::InvalidParameter.error());
        }
        let plan = self.callback_plan(CallbackKind::Prepare);
        if plan.gate.is_some() {
            return Err(Error::InvalidInput(
                "synchronous Prepare cannot await a gate",
            ));
        }
        if let Some(on_enter) = plan.on_enter {
            on_enter();
        }
        plan.result?;
        let mut state = self.state.lock().expect("point state poisoned");
        state.events.push(PointEvent::Prepare(lsn));
        state.checkpoint_prepared = Some(
            state
                .versions
                .iter()
                .filter_map(|(key, versions)| versions.last().map(|version| (*key, version.value)))
                .collect(),
        );
        drop(state);
        self.callback_completed(CallbackKind::Prepare);
        Ok(())
    }
    fn perform_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        let provider = self.self_weak.upgrade().expect("shared point owner");
        own(Box::pin(async move {
            let plan = provider.callback_plan(CallbackKind::Perform);
            provider.callback_wait(plan).await?;
            let mut state = provider.state.lock().expect("point state poisoned");
            state.checkpoint_performed = Some(
                state
                    .checkpoint_prepared
                    .clone()
                    .ok_or_else(|| Status::InvalidOperation.error())?,
            );
            drop(state);
            provider.callback_completed(CallbackKind::Perform);
            Ok(())
        }))
    }
    fn complete_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        let provider = self.self_weak.upgrade().expect("shared point owner");
        own(Box::pin(async move {
            let plan = provider.callback_plan(CallbackKind::Complete);
            provider.callback_wait(plan).await?;
            let mut state = provider.state.lock().expect("point state poisoned");
            state.checkpoint_completed = Some(
                state
                    .checkpoint_performed
                    .clone()
                    .ok_or_else(|| Status::InvalidOperation.error())?,
            );
            drop(state);
            provider.callback_completed(CallbackKind::Complete);
            Ok(())
        }))
    }
    fn recover_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn backup_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn restore_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn remove_state(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn get_current_state(&self) -> Result<Option<Arc<dyn IOperationDataStream>>> {
        let plan = self.callback_plan(CallbackKind::GetCopy);
        if plan.gate.is_some() {
            return Err(Error::InvalidInput(
                "synchronous GetCurrentState cannot await a gate",
            ));
        }
        if let Some(on_enter) = plan.on_enter {
            on_enter();
        }
        plan.result?;
        let state = self.state.lock().expect("point state poisoned");
        let data = match &state.stream_override {
            Some(stream) => stream.clone(),
            None => Some(
                state
                    .checkpoint_performed
                    .clone()
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(key, value)| Self::payload(key, value))
                    .collect(),
            ),
        };
        let stream = data.map(|data| {
            Arc::new(PointStream {
                data: Mutex::new(data.into()),
                disposed: Mutex::new(false),
            }) as Arc<dyn IOperationDataStream>
        });
        drop(state);
        self.callback_completed(CallbackKind::GetCopy);
        Ok(stream)
    }
    fn begin_setting_current_state(&self) -> ApiFuture<'_, ()> {
        let provider = self.self_weak.upgrade().expect("shared point owner");
        own(Box::pin(async move {
            let plan = provider.callback_plan(CallbackKind::BeginCopy);
            provider.callback_wait(plan).await?;
            provider.state.lock().expect("point state poisoned").copying = Some(BTreeMap::new());
            provider.callback_completed(CallbackKind::BeginCopy);
            Ok(())
        }))
    }
    fn set_current_state(
        &self,
        number: i64,
        data: OperationData,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, ()> {
        let provider = self.self_weak.upgrade().expect("shared point owner");
        own(Box::pin(async move {
            let plan = provider.callback_plan(CallbackKind::SetCopy);
            provider
                .state
                .lock()
                .expect("point state poisoned")
                .events
                .push(PointEvent::CopySet {
                    number,
                    data: data.clone(),
                    cancelled: cancellation.is_cancelled(),
                });
            provider.callback_wait(plan).await?;
            // Header-only native data is a valid empty provider copy record.
            let value = if data.segments().is_empty() {
                None
            } else {
                Some(Self::decode(Some(data))?)
            };
            let mut state = provider.state.lock().expect("point state poisoned");
            let copying = state
                .copying
                .as_mut()
                .ok_or_else(|| Status::InvalidOperation.error())?;
            if let Some((key, value)) = value {
                copying.insert(key, value);
            }
            drop(state);
            provider.callback_completed(CallbackKind::SetCopy);
            Ok(())
        }))
    }
    fn end_setting_current_state(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        let provider = self.self_weak.upgrade().expect("shared point owner");
        own(Box::pin(async move {
            let plan = provider.callback_plan(CallbackKind::EndCopy);
            provider.callback_wait(plan).await?;
            let mut state = provider.state.lock().expect("point state poisoned");
            state.copied = state
                .copying
                .take()
                .ok_or_else(|| Status::InvalidOperation.error())?;
            drop(state);
            provider.callback_completed(CallbackKind::EndCopy);
            Ok(())
        }))
    }

    fn prepare_for_remove(
        &self,
        _: Arc<dyn TransactionBase>,
        _: Cancellation,
    ) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn apply(
        &self,
        operation: SequenceNumber,
        transaction: Arc<dyn TransactionBase>,
        role: ApplyContext,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>> {
        let plan = self
            .state
            .lock()
            .expect("point state poisoned")
            .apply
            .pop_front()
            .unwrap_or_default();
        Box::pin(async move {
            if !matches!(
                role,
                ApplyContext::PrimaryRedo
                    | ApplyContext::SecondaryRedo
                    | ApplyContext::RecoveryRedo
                    | ApplyContext::SecondaryFalseProgress
            ) {
                return Err(Status::NotImplemented.error());
            }
            let (key, value) = Self::decode(data)?;
            {
                let mut state = self.state.lock().expect("point state poisoned");
                state.events.push(PointEvent::Apply {
                    operation,
                    commit: transaction.get_commit_sequence_number(),
                    transaction: transaction.get_transaction_id(),
                    role,
                    metadata,
                    key,
                    value,
                });
            }
            if let Some(on_enter) = plan.on_enter {
                on_enter();
            }
            if let Some(gate) = plan.gate {
                gate.wait().await.as_ref().clone()?;
            }
            if let Err(error) = plan.result {
                self.state
                    .lock()
                    .expect("point state poisoned")
                    .read_faulted = true;
                return Err(error);
            }
            let commit = transaction.get_commit_sequence_number();
            if commit <= 0 {
                return Err(Error::InvalidInput(
                    "point Apply requires assigned commit LSN",
                ));
            }
            let mut state = self.state.lock().expect("point state poisoned");
            if state.closed {
                return Err(Status::ObjectClosed.error());
            }
            let versions = state.versions.entry(key).or_default();
            if role == ApplyContext::SecondaryFalseProgress {
                if versions.last().map(|v| (v.commit, v.operation)) != Some((commit, operation)) {
                    return Err(Error::InvalidInput("unexpected point rollback order"));
                }
                versions.pop();
            } else {
                let position = versions.partition_point(|entry| {
                    (entry.commit, entry.operation) <= (commit, operation)
                });
                versions.insert(
                    position,
                    PointVersion {
                        commit,
                        operation,
                        value,
                    },
                );
            }
            if matches!(plan.capture, CaptureResult::RetainOriginal) {
                return Ok(None);
            }
            let context = self.transaction(transaction.as_ref(), &mut state)?;
            Ok(Some(
                self.context(context, &mut state) as Arc<dyn OperationContext>
            ))
        })
    }
    fn unlock(&self, context: &dyn OperationContext) -> Result<()> {
        let context = (context as &dyn Any)
            .downcast_ref::<PointContext>()
            .ok_or(Error::InvalidInput("expected point fixture context"))?;
        {
            let mut state = self.state.lock().expect("point state poisoned");
            state.events.push(PointEvent::Unlock {
                capture: context.capture,
                transaction: context.transaction.id,
            });
            state.unlock.pop_front().unwrap_or(Ok(()))?;
        }
        self.release(&context.transaction)
    }
}
