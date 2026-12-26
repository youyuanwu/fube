// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! StateManager named operation dispatch: SF 51a7703 StateManager.cpp:970–1155,
//! 1290–1387,2796–2874,4032–4072,4566–4620.
//! Checkpoint/copy callbacks follow StateManager.cpp:1389–1514,3592–3924,
//! 5634–5776.

use super::{LoggingReplicator, StateManager};
use crate::kernel::{
    checkpoint::await_all,
    copy::NamedStateStream,
    named,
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
use std::{any::Any, path::PathBuf, sync::Arc};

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

/// Local operations addressed to the reserved State Manager ID.
pub(crate) trait RegistryCallbacks: Send + Sync {
    fn preflight(&self, _: Option<&OperationData>, _: Option<&OperationData>) -> Result<()> {
        Ok(())
    }
    fn apply_local(
        &self,
        lsn: SequenceNumber,
        transaction: Arc<dyn TransactionBase>,
        context: ApplyContext,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>>;
    fn unlock_local(&self, context: &dyn OperationContext) -> Result<()>;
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

/// State Manager's own part of aggregate checkpoint and copy.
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
    fn get_local_state(
        &self,
        target_replica_id: i64,
        metadata: &[RegistryMetadata],
    ) -> Result<Arc<dyn IOperationDataStream>>;
    fn begin(&self) -> Result<()>;
    fn set(&self, number: i64, data: OperationData) -> ApiFuture<'_, Vec<CopiedMetadata>>;
    fn end(&self) -> ApiFuture<'_, ()>;
}

#[derive(Default)]
pub(super) struct AggregateCheckpoint {
    prepared: Vec<RegistryMetadata>,
    published: Vec<RegistryMetadata>,
    ready: bool,
    performed: bool,
}

#[cfg(test)]
pub(super) struct ControlledCallbacks {
    registry: Option<Arc<dyn RegistryCallbacks>>,
    local: std::sync::OnceLock<Arc<dyn LocalStateCallbacks>>,
}

impl StateManager {
    pub(crate) fn preflight_record(
        &self,
        metadata: &OperationData,
        data: Option<&OperationData>,
    ) -> Result<()> {
        let (id, user) = named::decode(metadata)?;
        if id == REGISTRY_ID {
            self.registry_callbacks()?.preflight(user.as_ref(), data)?;
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn preinitialized(
        entries: impl IntoIterator<Item = (StateProviderId, Arc<dyn IStateProvider2>)>,
        registry: Option<Arc<dyn RegistryCallbacks>>,
    ) -> Result<Arc<Self>> {
        let entries = entries.into_iter().collect::<Vec<_>>();
        let state = Self::new(
            std::sync::Weak::<crate::TransactionalReplicator>::new(),
            super::metadata_manager::MetadataManager::new(None, &entries)?,
            None,
            Default::default(),
            Default::default(),
            PathBuf::new(),
        );
        state.callbacks.get_or_init(|| ControlledCallbacks {
            registry,
            local: Default::default(),
        });
        Ok(state)
    }
    #[cfg(test)]
    pub(crate) fn set_local_callbacks(&self, local: Arc<dyn LocalStateCallbacks>) {
        assert!(self.callbacks.get().unwrap().local.set(local).is_ok());
    }
    fn local(&self) -> Result<&dyn LocalStateCallbacks> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks
                .local
                .get()
                .map(Arc::as_ref)
                .ok_or_else(|| Status::NotImplemented.error());
        }
        Ok(self)
    }
    fn registry_callbacks(&self) -> Result<&dyn RegistryCallbacks> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks
                .registry
                .as_deref()
                .ok_or_else(|| Status::NotImplemented.error());
        }
        Ok(self)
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
    fn registered(
        &self,
        id: StateProviderId,
        transaction: TransactionId,
        deleting: bool,
    ) -> Result<()> {
        if id == REGISTRY_ID {
            return Ok(());
        }
        let entry = self.metadata.entry(id)?;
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
    fn prepare_operation(
        &self,
        provider: StateProviderId,
        id: TransactionId,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<(Arc<LoggingReplicator>, Operation)> {
        let logging = self.logging()?;
        logging.writable()?;
        self.registered(provider, id, false)?;
        if provider == REGISTRY_ID {
            self.registry_callbacks()?;
        }
        let metadata = named::encode(provider, metadata.as_ref())?;
        let context = context
            .map(|inner| Arc::new(NamedContext { provider, inner }) as Arc<dyn OperationContext>);
        Ok((
            logging,
            Operation {
                metadata,
                undo,
                redo,
                context,
            },
        ))
    }
    fn direct_unlock(
        &self,
        provider: StateProviderId,
        context: &dyn OperationContext,
    ) -> Result<()> {
        if provider == REGISTRY_ID {
            self.registry_callbacks()?.unlock_local(context)
        } else {
            self.metadata.entry(provider)?.provider.unlock(context)
        }
    }
}

impl ITransactionStateManager for StateManager {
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
            let (logging, operation) = self.prepare_operation(
                provider,
                transaction.get_transaction_id(),
                metadata,
                undo,
                redo,
                context,
            )?;
            Ok(logging.transactions.single(transaction, operation))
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
        let (logging, operation) = self.prepare_operation(
            provider,
            transaction.get_transaction_id(),
            metadata,
            undo,
            redo,
            context,
        )?;
        logging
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
        let (logging, operation) = self.prepare_operation(
            provider,
            transaction.get_transaction_id(),
            metadata,
            undo,
            redo,
            context,
        )?;
        logging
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

impl IStateProviderManager for StateManager {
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
                && crate::ITransactionManager::get_role(self.logging()?.as_ref())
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
            Ok((provider, metadata, Some(self.metadata.entry(provider)?)))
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
                self.registry_callbacks()?
                    .apply_local(lsn, transaction, context, metadata, data)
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
            .metadata
            .entries
            .lock()
            .expect("provider entries poisoned")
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
        let state_manager = self.shared();
        own(Box::pin(async move {
            let local = state_manager.local()?;
            let metadata = {
                let checkpoint = state_manager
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
            let _snapshot = state_manager.snapshot_lock.write().unwrap();
            local.publish()?;
            let mut checkpoint = state_manager
                .checkpoint
                .lock()
                .expect("checkpoint metadata poisoned");
            checkpoint.published = metadata;
            checkpoint.performed = true;
            Ok(())
        }))
    }
    fn complete_checkpoint(&self, cancellation: Cancellation) -> ApiFuture<'_, ()> {
        let state_manager = self.shared();
        own(Box::pin(async move {
            let local = state_manager.local()?;
            let metadata = {
                let checkpoint = state_manager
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
        let registry = local.get_local_state(target, &metadata)?;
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
        let state_manager = self.shared();
        own(Box::pin(async move {
            let local = state_manager.local()?;
            if state_manager.copy_progress().is_some() {
                return Err(Status::InvalidOperation.error());
            }
            for entry in state_manager
                .metadata
                .entries
                .lock()
                .expect("provider entries poisoned")
                .values_mut()
            {
                entry.mode = ProviderMode::Stale;
            }
            *state_manager
                .copy_progress
                .lock()
                .expect("copy progress poisoned") = Some(Vec::new());
            local.begin()
        }))
    }
    fn set_current_state(&self, number: i64, data: OperationData) -> ApiFuture<'_, ()> {
        let state_manager = self.shared();
        own(Box::pin(async move {
            let (id, payload) = named::decode_copy(&data)?;
            if id == 0 {
                return Err(Status::InvalidParameter.error());
            }
            if state_manager.copy_progress().is_none() {
                return Err(Status::InvalidOperation.error());
            }
            if id == REGISTRY_ID {
                for metadata in state_manager.local()?.set(number, payload).await? {
                    if metadata.mode == ProviderMode::Stale {
                        return Err(Status::NotImplemented.error());
                    }
                    if metadata.id == 0 || metadata.id == REGISTRY_ID {
                        return Err(Status::InvalidParameter.error());
                    }
                    // Registry must return actually initialized/opened, cleanup-
                    // owned entries; a missing lifecycle is never successful Begin.
                    let entry = state_manager
                        .metadata
                        .entry(metadata.id)
                        .map_err(|_| Status::NotImplemented.error())?;
                    if metadata.mode == ProviderMode::Active {
                        if state_manager
                            .copy_progress()
                            .is_some_and(|progress| progress.contains(&metadata.id))
                        {
                            return Err(Status::InvalidOperation.error());
                        }
                        state_manager
                            .metadata
                            .set_mode(metadata.id, ProviderMode::Active, None);
                        if !state_manager.local()?.begins_in_set() {
                            entry.provider.begin_setting_current_state().await?;
                        }
                        state_manager
                            .copy_progress
                            .lock()
                            .expect("copy progress poisoned")
                            .as_mut()
                            .expect("begun aggregate")
                            .push(metadata.id);
                    } else {
                        state_manager.metadata.set_mode(
                            metadata.id,
                            ProviderMode::DelayDelete,
                            None,
                        );
                    }
                }
                return Ok(());
            }
            let entry = state_manager.metadata.entry(id)?;
            match entry.mode {
                ProviderMode::DelayDelete => return Err(Status::ObjectClosed.error()),
                ProviderMode::Stale => return Err(Status::NotImplemented.error()),
                ProviderMode::Active => {}
            }
            if !state_manager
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
        let state_manager = self.shared();
        own(Box::pin(async move {
            let progress = state_manager
                .copy_progress()
                .ok_or_else(|| Status::InvalidOperation.error())?;
            state_manager.local()?.end().await?;
            let mut work = Vec::new();
            for id in progress {
                let provider = state_manager.metadata.entry(id)?.provider;
                work.push(Box::pin(async move {
                    provider
                        .end_setting_current_state(Cancellation::default())
                        .await
                }) as ApiFuture<'static, ()>);
            }
            await_all(work).await?;
            *state_manager
                .copy_progress
                .lock()
                .expect("copy progress poisoned") = None;
            Ok(())
        }))
    }
    fn change_role(&self, role: ReplicaRole, cancellation: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(self.change_provider_roles(role, cancellation))
    }
}
