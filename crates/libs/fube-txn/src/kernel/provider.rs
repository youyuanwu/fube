// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Bounded preinitialized directory: SF 51a7703 StateManager.cpp:970–1155,
//! 1290–1387,2796–2874,4032–4072,4566–4620.
//! Checkpoint/copy callbacks follow StateManager.cpp:1389–1514,3592–3924,
//! 5634–5776. Registry bytes and local effects stay opaque; only bounded
//! initialized/resurrected entries and volatile snapshots are supported.

use super::{
    checkpoint::await_all,
    copy::NamedStateStream,
    logging_replicator::{LoggingReplicator, ProcessingRole},
    named,
    operation_processor::FaultState,
    status::Status,
    transaction::own,
    transaction_manager::{Operation, Write},
};
use crate::{
    internal::{IStateProviderManager, ITransactionStateManager},
    ApiFuture, ApplyContext, AtomicOperation, AtomicRedoOperation, Cancellation, Error,
    IOperationDataStream, IStateProvider2, OperationContext, OperationData, ReplicaRole, Result,
    SequenceNumber, StateProviderId, Transaction, TransactionBase, TransactionId,
};
use std::{
    any::Any,
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
};

pub(crate) const REGISTRY_ID: StateProviderId = i64::MIN;

pub(crate) struct NamedContext {
    pub(crate) provider: StateProviderId,
    pub(crate) inner: Arc<dyn OperationContext>,
}
impl OperationContext for NamedContext {}

/// State Manager provider lifecycle mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderMode {
    /// Registered provider.
    Active,
    /// Removed but retained until safe cleanup.
    DelayDelete,
    /// Retained after replacement copy or false progress, not a checkpoint row.
    Stale,
}

#[derive(Clone)]
pub(crate) struct ProviderEntry {
    pub(crate) provider: Arc<dyn IStateProvider2>,
    pub(crate) mode: ProviderMode,
    pub(crate) deleting_by: Option<TransactionId>,
}

/// Opaque native registry callback seam. No substitute registry metadata codec.
pub(crate) trait RegistryCallbacks: Send + Sync {
    fn preflight(&self, _: Option<&OperationData>, _: Option<&OperationData>) -> Result<()> {
        Ok(())
    }
    fn apply(
        &self,
        lsn: SequenceNumber,
        transaction: Arc<dyn TransactionBase>,
        context: ApplyContext,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>>;
    fn unlock(&self, context: &dyn OperationContext) -> Result<()>;
}

#[derive(Clone)]
pub(crate) struct RegistryMetadata {
    pub(crate) id: StateProviderId,
    pub(crate) name: String,
    pub(crate) mode: ProviderMode,
    pub(crate) provider: Arc<dyn IStateProvider2>,
}

#[derive(Clone, Copy)]
pub(crate) struct CopiedMetadata {
    pub(crate) id: StateProviderId,
    pub(crate) mode: ProviderMode,
}

/// Opaque source-format registry codec and volatile local side effects. The seam
/// supplies decoded metadata only for initialized/resurrected directory entries;
/// it does not implement factory/open/recover/hierarchy or persisted files.
pub(crate) trait LocalStateCallbacks: Send + Sync + 'static {
    fn publish(&self) -> Result<()> {
        Ok(())
    }
    fn begins_in_set(&self) -> bool {
        false
    }
    fn prepare(&self, lsn: SequenceNumber, metadata: &[RegistryMetadata]) -> Result<()>;
    fn perform(&self, cancellation: Cancellation) -> ApiFuture<'_, ()>;
    fn complete(&self, cancellation: Cancellation) -> ApiFuture<'_, ()>;
    fn cleanup(&self, cancellation: Cancellation) -> ApiFuture<'_, ()>;
    fn get_current_state(
        &self,
        target_replica_id: i64,
        metadata: &[RegistryMetadata],
    ) -> Result<Arc<dyn IOperationDataStream>>;
    fn begin(&self) -> Result<()>;
    fn set(&self, number: i64, data: OperationData) -> ApiFuture<'_, Vec<CopiedMetadata>>;
    fn end(&self) -> ApiFuture<'_, ()>;
}

#[derive(Default)]
struct AggregateCheckpoint {
    prepared: Vec<RegistryMetadata>,
    published: Vec<RegistryMetadata>,
    ready: bool,
    performed: bool,
}

pub(crate) struct ProviderDirectory {
    snapshot_lock: std::sync::RwLock<()>,
    self_weak: Weak<Self>,
    pub(crate) entries: Mutex<BTreeMap<StateProviderId, ProviderEntry>>,
    pub(crate) faults: Arc<FaultState>,
    manager: Mutex<Option<Weak<LoggingReplicator>>>,
    role: Mutex<ProcessingRole>,
    registry: Option<Arc<dyn RegistryCallbacks>>,
    local: Mutex<Option<Arc<dyn LocalStateCallbacks>>>,
    checkpoint: Mutex<AggregateCheckpoint>,
    copy_progress: Mutex<Option<Vec<StateProviderId>>>,
}

impl ProviderDirectory {
    pub(crate) fn preflight_record(
        &self,
        metadata: &OperationData,
        data: Option<&OperationData>,
    ) -> Result<()> {
        let (id, user) = named::decode(metadata)?;
        if id == REGISTRY_ID {
            self.registry
                .as_ref()
                .ok_or_else(|| Status::NotImplemented.error())?
                .preflight(user.as_ref(), data)?;
        }
        Ok(())
    }
    pub(crate) fn preinitialized(
        entries: impl IntoIterator<Item = (StateProviderId, Arc<dyn IStateProvider2>)>,
        registry: Option<Arc<dyn RegistryCallbacks>>,
    ) -> Result<Arc<Self>> {
        let mut installed = BTreeMap::new();
        for (id, provider) in entries {
            if id == 0
                || id == REGISTRY_ID
                || installed.len() >= 64
                || installed
                    .insert(
                        id,
                        ProviderEntry {
                            provider,
                            mode: ProviderMode::Active,
                            deleting_by: None,
                        },
                    )
                    .is_some()
            {
                return Err(Error::InvalidInput("invalid bounded initialized directory"));
            }
        }
        Ok(Arc::new_cyclic(|self_weak| Self {
            snapshot_lock: std::sync::RwLock::new(()),
            self_weak: self_weak.clone(),
            entries: Mutex::new(installed),
            faults: Arc::new(FaultState::default()),
            manager: Mutex::new(None),
            role: Mutex::new(ProcessingRole::Primary),
            registry,
            local: Mutex::new(None),
            checkpoint: Mutex::new(AggregateCheckpoint::default()),
            copy_progress: Mutex::new(None),
        }))
    }
    pub(crate) fn set_local_callbacks(&self, local: Arc<dyn LocalStateCallbacks>) {
        *self.local.lock().expect("local callbacks poisoned") = Some(local);
    }
    fn local(&self) -> Result<Arc<dyn LocalStateCallbacks>> {
        self.local
            .lock()
            .expect("local callbacks poisoned")
            .clone()
            .ok_or_else(|| Status::NotImplemented.error())
    }
    fn shared(&self) -> Arc<Self> {
        self.self_weak.upgrade().expect("shared directory owner")
    }
    pub(crate) fn copy_progress(&self) -> Option<Vec<StateProviderId>> {
        self.copy_progress
            .lock()
            .expect("copy progress poisoned")
            .clone()
    }
    pub(crate) fn retire_checkpoint_metadata(&self, id: i64) {
        let mut checkpoint = self.checkpoint.lock().unwrap();
        checkpoint.prepared.retain(|entry| entry.id != id);
        checkpoint.published.retain(|entry| entry.id != id);
    }
    pub(crate) fn checkpoint_metadata(&self) -> Vec<RegistryMetadata> {
        self.checkpoint
            .lock()
            .expect("checkpoint metadata poisoned")
            .published
            .clone()
    }
    pub(super) fn restore_checkpoint_metadata(&self, metadata: Vec<RegistryMetadata>) {
        self.checkpoint.lock().unwrap().published = metadata;
    }
    pub(crate) fn bind(&self, manager: Weak<LoggingReplicator>, role: ProcessingRole) {
        *self.manager.lock().expect("directory binding poisoned") = Some(manager);
        *self.role.lock().expect("directory role poisoned") = role;
    }
    pub(super) fn manager(&self) -> Result<Arc<LoggingReplicator>> {
        self.bound_manager()
            .ok_or_else(|| Status::ObjectClosed.error())
    }
    pub(super) fn bound_manager(&self) -> Option<Arc<LoggingReplicator>> {
        self.manager
            .lock()
            .expect("directory binding poisoned")
            .as_ref()
            .and_then(Weak::upgrade)
    }
    pub(crate) fn set_mode(
        &self,
        id: StateProviderId,
        mode: ProviderMode,
        deleting_by: Option<TransactionId>,
    ) {
        let mut entries = self.entries.lock().expect("directory poisoned");
        let entry = entries
            .get_mut(&id)
            .expect("preinitialized provider exists");
        entry.mode = mode;
        entry.deleting_by = deleting_by;
    }
    pub(crate) fn entry(&self, id: StateProviderId) -> Result<ProviderEntry> {
        self.entries
            .lock()
            .expect("directory poisoned")
            .get(&id)
            .cloned()
            .ok_or_else(|| Status::InvalidParameter.error())
    }
    fn registered(
        &self,
        id: StateProviderId,
        transaction: TransactionId,
        deleting: bool,
    ) -> Result<()> {
        if id == REGISTRY_ID {
            return Ok(());
        }
        let entry = self.entry(id)?;
        // Native IsRegistered uses the active ID map, not retained deleted
        // provider inventory (MetadataManager::SoftDelete removes the active ID).
        match entry.mode {
            ProviderMode::Active => {}
            ProviderMode::DelayDelete => return Err(Status::InvalidParameter.error()),
            ProviderMode::Stale => return Err(Status::NotImplemented.error()),
        }
        if deleting && entry.deleting_by == Some(transaction) {
            return Err(Status::ObjectClosed.error());
        }
        Ok(())
    }
    fn wrap(
        &self,
        provider: StateProviderId,
        id: TransactionId,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<Operation> {
        self.registered(provider, id, false)?;
        if provider == REGISTRY_ID && self.registry.is_none() {
            return Err(Status::NotImplemented.error());
        }
        let metadata = named::encode(provider, metadata.as_ref())?;
        let context = context
            .map(|inner| Arc::new(NamedContext { provider, inner }) as Arc<dyn OperationContext>);
        Ok(Operation {
            metadata,
            undo,
            redo,
            context,
        })
    }
    fn direct_unlock(
        &self,
        provider: StateProviderId,
        context: &dyn OperationContext,
    ) -> Result<()> {
        if provider == REGISTRY_ID {
            self.registry
                .as_ref()
                .ok_or_else(|| Status::NotImplemented.error())?
                .unlock(context)
        } else {
            self.entry(provider)?.provider.unlock(context)
        }
    }
}

impl ITransactionStateManager for ProviderDirectory {
    fn single_operation_transaction_abort_unlock(
        &self,
        provider: StateProviderId,
        context: &dyn OperationContext,
    ) -> Result<()> {
        let result = self.direct_unlock(provider, context);
        if let Err(error) = &result {
            // This StateManager path reports partition fault; it does not call
            // OperationProcessor::ProcessServiceError or latch its service slot.
            self.faults.report_provider_fault(error.clone());
        }
        result
    }
    fn error_if_state_provider_is_not_registered(
        &self,
        provider: StateProviderId,
        id: TransactionId,
    ) -> Result<()> {
        self.registered(provider, id, true)
    }
    fn begin_transaction_async(
        &self,
        transaction: Arc<dyn Transaction>,
        provider: StateProviderId,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, SequenceNumber> {
        let admitted = (|| {
            let operation = self.wrap(
                provider,
                transaction.get_transaction_id(),
                metadata,
                undo,
                redo,
                context,
            )?;
            Ok(self.manager()?.transactions.single(transaction, operation))
        })();
        match admitted {
            Ok(future) => future,
            Err(error) => Box::pin(async move { Err(error) }),
        }
    }
    fn begin_transaction(
        &self,
        transaction: &dyn Transaction,
        provider: StateProviderId,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<()> {
        let operation = self.wrap(
            provider,
            transaction.get_transaction_id(),
            metadata,
            undo,
            redo,
            context,
        )?;
        self.manager()?
            .transactions
            .admit_borrowed(transaction, Write::Begin, operation)
    }
    fn add_operation(
        &self,
        transaction: &dyn Transaction,
        provider: StateProviderId,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<()> {
        let operation = self.wrap(
            provider,
            transaction.get_transaction_id(),
            metadata,
            undo,
            redo,
            context,
        )?;
        self.manager()?
            .transactions
            .admit_borrowed(transaction, Write::Operation, operation)
    }
    fn add_atomic_operation(
        &self,
        _: Arc<dyn AtomicOperation>,
        _: StateProviderId,
        _: Option<OperationData>,
        _: Option<OperationData>,
        _: Option<OperationData>,
        _: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, SequenceNumber> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn add_atomic_redo_operation(
        &self,
        _: Arc<dyn AtomicRedoOperation>,
        _: StateProviderId,
        _: Option<OperationData>,
        _: Option<OperationData>,
        _: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, SequenceNumber> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
}

impl IStateProviderManager for ProviderDirectory {
    fn apply(
        &self,
        lsn: SequenceNumber,
        transaction: Arc<dyn TransactionBase>,
        context: ApplyContext,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>> {
        if !matches!(
            context,
            ApplyContext::PrimaryRedo
                | ApplyContext::SecondaryRedo
                | ApplyContext::RecoveryRedo
                | ApplyContext::SecondaryFalseProgress
        ) {
            return Box::pin(async { Err(Status::NotImplemented.error()) });
        }
        // Native primed metadata has the same fields as this checked envelope;
        // provider contents never enter the record/processor interpretation.
        let routed = (|| {
            if context == ApplyContext::SecondaryFalseProgress
                && crate::ITransactionManager::get_role(self.manager()?.as_ref())
                    != ReplicaRole::IdleSecondary
            {
                return Err(Status::InvalidOperation.error());
            }
            let metadata = metadata.ok_or(Error::InvalidInput("missing named Apply metadata"))?;
            let (provider, metadata) = named::decode(&metadata)?;
            if provider == 0 {
                return Err(Error::InvalidInput("empty Apply provider identity"));
            }
            if provider == REGISTRY_ID {
                return Ok((provider, metadata, None));
            }
            Ok((provider, metadata, Some(self.entry(provider)?)))
        })();
        Box::pin(async move {
            let (provider, metadata, entry) = routed?;
            let returned = if let Some(entry) = entry {
                match entry.mode {
                    ProviderMode::DelayDelete => return Ok(None),
                    ProviderMode::Stale => return Err(Status::NotImplemented.error()),
                    ProviderMode::Active => {}
                }
                entry
                    .provider
                    .apply(lsn, transaction, context, metadata, data)
                    .await?
            } else {
                self.registry
                    .as_ref()
                    .ok_or_else(|| Status::NotImplemented.error())?
                    .apply(lsn, transaction, context, metadata, data)
                    .await?
            };
            Ok(returned.map(|inner| {
                Arc::new(NamedContext { provider, inner }) as Arc<dyn OperationContext>
            }))
        })
    }
    fn unlock(&self, context: &dyn OperationContext) -> Result<()> {
        let context = (context as &dyn Any)
            .downcast_ref::<NamedContext>()
            .ok_or(Error::InvalidInput("expected NamedOperationContext"))?;
        self.direct_unlock(context.provider, context.inner.as_ref())
    }
    fn prepare_checkpoint(&self, lsn: SequenceNumber) -> Result<()> {
        if lsn < 0 {
            return Err(Status::InvalidParameter.error());
        }
        let local = self.local()?;
        let metadata: Vec<_> = self
            .entries
            .lock()
            .expect("directory poisoned")
            .iter()
            .filter(|(_, entry)| entry.mode != ProviderMode::Stale)
            .map(|(id, entry)| RegistryMetadata {
                id: *id,
                name: entry.provider.get_name().to_owned(),
                mode: entry.mode,
                provider: entry.provider.clone(),
            })
            .collect();
        {
            let mut checkpoint = self
                .checkpoint
                .lock()
                .expect("checkpoint metadata poisoned");
            checkpoint.ready = false;
            checkpoint.performed = false;
            checkpoint.prepared = metadata.clone();
        }
        local.prepare(lsn, &metadata)?;
        for entry in &metadata {
            if entry.mode == ProviderMode::Active {
                entry.provider.prepare_checkpoint(lsn)?;
            }
        }
        self.checkpoint
            .lock()
            .expect("checkpoint metadata poisoned")
            .ready = true;
        Ok(())
    }
    fn perform_checkpoint(&self, cancellation: Cancellation) -> ApiFuture<'_, ()> {
        let directory = self.shared();
        own(Box::pin(async move {
            let local = directory.local()?;
            let metadata = {
                let checkpoint = directory
                    .checkpoint
                    .lock()
                    .expect("checkpoint metadata poisoned");
                if !checkpoint.ready {
                    return Err(Status::InvalidOperation.error());
                }
                checkpoint.prepared.clone()
            };
            let work = metadata
                .iter()
                .filter(|entry| entry.mode == ProviderMode::Active)
                .map(|entry| {
                    let provider = entry.provider.clone();
                    let cancellation = cancellation.clone();
                    Box::pin(async move { provider.perform_checkpoint(cancellation).await })
                        as ApiFuture<'static, ()>
                })
                .collect();
            await_all(work).await?;
            local.perform(cancellation).await?;
            let _snapshot = directory.snapshot_lock.write().unwrap();
            local.publish()?;
            let mut checkpoint = directory
                .checkpoint
                .lock()
                .expect("checkpoint metadata poisoned");
            checkpoint.published = metadata;
            checkpoint.performed = true;
            Ok(())
        }))
    }
    fn complete_checkpoint(&self, cancellation: Cancellation) -> ApiFuture<'_, ()> {
        let directory = self.shared();
        own(Box::pin(async move {
            let local = directory.local()?;
            let metadata = {
                let checkpoint = directory
                    .checkpoint
                    .lock()
                    .expect("checkpoint metadata poisoned");
                if !checkpoint.performed {
                    return Err(Status::InvalidOperation.error());
                }
                checkpoint.published.clone()
            };
            let work = metadata
                .into_iter()
                .filter(|entry| entry.mode == ProviderMode::Active)
                .map(|entry| {
                    let cancellation = cancellation.clone();
                    Box::pin(async move { entry.provider.complete_checkpoint(cancellation).await })
                        as ApiFuture<'static, ()>
                })
                .collect();
            await_all(work).await?;
            local.complete(cancellation.clone()).await?;
            local.cleanup(cancellation).await
        }))
    }
    fn backup_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn restore_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
    fn get_current_state(&self, target: i64) -> Result<Arc<dyn IOperationDataStream>> {
        let _snapshot = self.snapshot_lock.read().unwrap();
        let local = self.local()?;
        let mut metadata = self.checkpoint_metadata();
        metadata.sort_by(|left, right| right.name.encode_utf16().cmp(left.name.encode_utf16()));
        let registry = local.get_current_state(target, &metadata)?;
        let mut streams = Vec::new();
        for entry in metadata {
            if entry.mode == ProviderMode::Active {
                match entry.provider.get_current_state() {
                    Ok(Some(stream)) => streams.push((entry.id, stream)),
                    Ok(None) => {}
                    Err(error) => {
                        // Native destruction disposes partially constructed named
                        // streams. Preserve that cleanup explicitly, not via Drop.
                        let _ = NamedStateStream::new(registry, streams).dispose();
                        return Err(error);
                    }
                }
            }
        }
        Ok(NamedStateStream::new(registry, streams))
    }
    fn begin_setting_current_state(&self) -> ApiFuture<'_, ()> {
        let directory = self.shared();
        own(Box::pin(async move {
            let local = directory.local()?;
            if directory.copy_progress().is_some() {
                return Err(Status::InvalidOperation.error());
            }
            for entry in directory
                .entries
                .lock()
                .expect("directory poisoned")
                .values_mut()
            {
                entry.mode = ProviderMode::Stale;
            }
            *directory
                .copy_progress
                .lock()
                .expect("copy progress poisoned") = Some(Vec::new());
            local.begin()
        }))
    }
    fn set_current_state(&self, number: i64, data: OperationData) -> ApiFuture<'_, ()> {
        let directory = self.shared();
        own(Box::pin(async move {
            let (id, payload) = named::decode_copy(&data)?;
            if id == 0 {
                return Err(Status::InvalidParameter.error());
            }
            if directory.copy_progress().is_none() {
                return Err(Status::InvalidOperation.error());
            }
            if id == REGISTRY_ID {
                for metadata in directory.local()?.set(number, payload).await? {
                    if metadata.mode == ProviderMode::Stale {
                        return Err(Status::NotImplemented.error());
                    }
                    if metadata.id == 0 || metadata.id == REGISTRY_ID {
                        return Err(Status::InvalidParameter.error());
                    }
                    // Registry must return actually initialized/opened, cleanup-
                    // owned entries; a missing lifecycle is never successful Begin.
                    let entry = directory
                        .entry(metadata.id)
                        .map_err(|_| Status::NotImplemented.error())?;
                    if metadata.mode == ProviderMode::Active {
                        if directory
                            .copy_progress()
                            .is_some_and(|progress| progress.contains(&metadata.id))
                        {
                            return Err(Status::InvalidOperation.error());
                        }
                        directory.set_mode(metadata.id, ProviderMode::Active, None);
                        if !directory.local()?.begins_in_set() {
                            entry.provider.begin_setting_current_state().await?;
                        }
                        directory
                            .copy_progress
                            .lock()
                            .expect("copy progress poisoned")
                            .as_mut()
                            .expect("begun aggregate")
                            .push(metadata.id);
                    } else {
                        directory.set_mode(metadata.id, ProviderMode::DelayDelete, None);
                    }
                }
                return Ok(());
            }
            let entry = directory.entry(id)?;
            match entry.mode {
                ProviderMode::DelayDelete => return Err(Status::ObjectClosed.error()),
                ProviderMode::Stale => return Err(Status::NotImplemented.error()),
                ProviderMode::Active => {}
            }
            if !directory
                .copy_progress()
                .is_some_and(|progress| progress.contains(&id))
            {
                return Err(Status::InvalidOperation.error());
            }
            entry
                .provider
                .set_current_state(number, payload, Cancellation::default())
                .await
        }))
    }
    fn end_setting_current_state(&self) -> ApiFuture<'_, ()> {
        let directory = self.shared();
        own(Box::pin(async move {
            let progress = directory
                .copy_progress()
                .ok_or_else(|| Status::InvalidOperation.error())?;
            directory.local()?.end().await?;
            let mut work = Vec::new();
            for id in progress {
                let provider = directory.entry(id)?.provider;
                work.push(Box::pin(async move {
                    provider
                        .end_setting_current_state(Cancellation::default())
                        .await
                }) as ApiFuture<'static, ()>);
            }
            await_all(work).await?;
            *directory
                .copy_progress
                .lock()
                .expect("copy progress poisoned") = None;
            Ok(())
        }))
    }
    fn change_role(&self, _: ReplicaRole, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Status::NotImplemented.error()) })
    }
}
