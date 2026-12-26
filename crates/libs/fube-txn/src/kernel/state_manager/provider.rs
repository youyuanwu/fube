// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! StateManager named operation dispatch: SF 51a7703 StateManager.cpp:970–1155,
//! 1290–1387,2796–2874,4032–4072,4566–4620.
//! Checkpoint/copy callbacks follow StateManager.cpp:1389–1514,3592–3924,
//! 5634–5776.

use super::{
    api_dispatcher, backup::Transfer, checkpoint_manager::active_providers, LoggingReplicator,
    StateManager,
};
use crate::kernel::{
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

#[derive(Clone, Copy)]
pub(crate) struct CopiedMetadata {
    pub(crate) id: StateProviderId,
    pub(crate) mode: ProviderMode,
}

impl StateManager {
    pub(crate) fn preflight_record(
        &self,
        metadata: &OperationData,
        data: Option<&OperationData>,
    ) -> Result<()> {
        let (id, user) = named::decode(metadata)?;
        if id == REGISTRY_ID {
            self.preflight(user.as_ref(), data)?;
        }
        Ok(())
    }
    pub(crate) fn copy_progress(&self) -> Option<Vec<StateProviderId>> {
        self.copy_progress
            .lock()
            .expect("copy progress poisoned")
            .clone()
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
        if id < 0 && provider == REGISTRY_ID {
            return Err(Status::InvalidParameter.error());
        }
        self.registered(provider, id, false)?;
        #[cfg(test)]
        if provider == REGISTRY_ID {
            if let Some(callbacks) = self.callbacks.get() {
                callbacks.registry()?;
            }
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
            self.unlock_local(context)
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
        transaction: Arc<Transaction>,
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
        transaction: &Transaction,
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
            .admit(transaction, Write::Begin, operation)
    }
    fn add_operation(
        &self,
        transaction: &Transaction,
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
            .admit(transaction, Write::Operation, operation)
    }
    fn add_atomic_operation(
        &self,
        transaction: Arc<AtomicOperation>,
        provider: StateProviderId,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, SequenceNumber> {
        transaction.0.clone().atomic(|| {
            let (logging, operation) = self.prepare_operation(
                provider,
                transaction.get_transaction_id(),
                metadata,
                undo,
                redo,
                context,
            )?;
            Ok(logging
                .transactions
                .atomic(transaction.0.clone(), operation, false))
        })
    }
    fn add_atomic_redo_operation(
        &self,
        transaction: Arc<AtomicRedoOperation>,
        provider: StateProviderId,
        metadata: Option<OperationData>,
        redo: Option<OperationData>,
        context: Option<Arc<dyn OperationContext>>,
    ) -> ApiFuture<'_, SequenceNumber> {
        transaction.0.clone().atomic(|| {
            let (logging, operation) = self.prepare_operation(
                provider,
                transaction.get_transaction_id(),
                metadata,
                None,
                redo,
                context,
            )?;
            Ok(logging
                .transactions
                .atomic(transaction.0.clone(), operation, true))
        })
    }
}

impl IStateProviderManager for StateManager {
    fn apply(
        &self,
        lsn: SequenceNumber,
        transaction: Arc<Transaction>,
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
                && self.logging()?.replica_role() != ReplicaRole::IdleSecondary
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
                self.apply_local(lsn, transaction, context, metadata, data)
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
        self.prepare_providers(lsn)
    }
    fn perform_checkpoint(&self, cancellation: Cancellation) -> ApiFuture<'_, ()> {
        let state_manager = self.shared();
        own(Box::pin(async move {
            let (lsn, metadata) = state_manager.checkpoints.take_prepared()?;
            api_dispatcher::perform_checkpoint(active_providers(&metadata), &cancellation).await?;
            state_manager
                .perform_local_checkpoint(lsn, metadata, cancellation)
                .await
        }))
    }
    fn complete_checkpoint(&self, cancellation: Cancellation) -> ApiFuture<'_, ()> {
        let state_manager = self.shared();
        own(Box::pin(async move {
            let providers = state_manager.checkpoints.completing_providers()?;
            api_dispatcher::complete_checkpoint(providers.iter(), &cancellation).await?;
            state_manager.complete_local_checkpoint(cancellation).await
        }))
    }
    fn backup_checkpoint(
        &self,
        directory: PathBuf,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, ()> {
        let manager = self.shared();
        own(Box::pin(async move {
            manager
                .transfer_checkpoint(Transfer::Backup, directory, cancellation)
                .await
        }))
    }
    fn restore_checkpoint(
        &self,
        directory: PathBuf,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, ()> {
        let manager = self.shared();
        own(Box::pin(async move {
            manager
                .transfer_checkpoint(Transfer::Restore, directory, cancellation)
                .await
        }))
    }
    fn get_current_state(&self, target: i64) -> Result<Arc<dyn IOperationDataStream>> {
        self.checkpoint_state(target)
    }
    fn begin_setting_current_state(&self) -> ApiFuture<'_, ()> {
        let state_manager = self.shared();
        own(Box::pin(async move {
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
            state_manager.begin_local_copy()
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
                for metadata in state_manager.set_local_state(number, payload).await? {
                    if metadata.mode == ProviderMode::Stale {
                        return Err(Status::NotImplemented.error());
                    }
                    if metadata.id == 0 || metadata.id == REGISTRY_ID {
                        return Err(Status::InvalidParameter.error());
                    }
                    // Registry must return actually initialized/opened, cleanup-
                    // owned entries; a missing lifecycle is never successful Begin.
                    let _entry = state_manager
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
                        // The controlled decoder supplies rows without running
                        // the real copy_row lifecycle.
                        #[cfg(test)]
                        if state_manager.callbacks.get().is_some() {
                            _entry.provider.begin_setting_current_state().await?;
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
            state_manager.end_local_copy().await?;
            let providers = progress
                .into_iter()
                .map(|id| state_manager.metadata.entry(id).map(|entry| entry.provider))
                .collect::<Result<Vec<_>>>()?;
            api_dispatcher::end_setting_current_state(&providers).await?;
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
