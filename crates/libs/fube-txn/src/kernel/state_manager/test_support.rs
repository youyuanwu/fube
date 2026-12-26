// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Controlled State Manager callbacks for admission, checkpoint and copy traces.

use super::{CheckpointEntry, CopiedMetadata, MetadataManager, Provider, StateManager, Status};
use crate::{
    ApiFuture, ApplyContext, Cancellation, IOperationDataStream, OperationContext, OperationData,
    Result, SequenceNumber, StateProviderId, Transaction, TransactionalReplicator,
};
use std::sync::{Arc, OnceLock, Weak};

pub(in crate::kernel) trait RegistryCallbacks: Send + Sync {
    fn preflight(&self, _: Option<&OperationData>, _: Option<&OperationData>) -> Result<()> {
        Ok(())
    }
    fn apply_local(
        &self,
        lsn: SequenceNumber,
        transaction: Arc<Transaction>,
        context: ApplyContext,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>>;
    fn unlock_local(&self, context: &dyn OperationContext) -> Result<()>;
}

pub(in crate::kernel) trait LocalStateCallbacks: Send + Sync + 'static {
    fn prepare(&self, lsn: SequenceNumber, metadata: &[CheckpointEntry]) -> Result<()>;
    fn perform(&self, cancellation: Cancellation) -> ApiFuture<'_, ()>;
    fn complete(&self, cancellation: Cancellation) -> ApiFuture<'_, ()>;
    fn cleanup(&self, cancellation: Cancellation) -> ApiFuture<'_, ()>;
    fn get_local_state(
        &self,
        target_replica_id: i64,
        metadata: &[&CheckpointEntry],
    ) -> Result<Arc<dyn IOperationDataStream>>;
    fn begin(&self) -> Result<()>;
    fn set(&self, number: i64, data: OperationData) -> ApiFuture<'_, Vec<CopiedMetadata>>;
    fn end(&self) -> ApiFuture<'_, ()>;
}

pub(super) struct ControlledCallbacks {
    registry: Option<Arc<dyn RegistryCallbacks>>,
    local: OnceLock<Arc<dyn LocalStateCallbacks>>,
}

impl ControlledCallbacks {
    pub(super) fn local(&self) -> Result<&dyn LocalStateCallbacks> {
        self.local
            .get()
            .map(Arc::as_ref)
            .ok_or_else(|| Status::NotImplemented.error())
    }

    pub(super) fn registry(&self) -> Result<&dyn RegistryCallbacks> {
        self.registry
            .as_deref()
            .ok_or_else(|| Status::NotImplemented.error())
    }
}

impl StateManager {
    pub(in crate::kernel) fn preinitialized(
        entries: impl IntoIterator<Item = (StateProviderId, Provider)>,
        registry: Option<Arc<dyn RegistryCallbacks>>,
    ) -> Result<Arc<Self>> {
        let entries = entries.into_iter().collect::<Vec<_>>();
        let state = Self::new(
            Weak::<TransactionalReplicator>::new(),
            MetadataManager::new(None, &entries)?,
            None,
            Default::default(),
            Default::default(),
            Default::default(),
        );
        state.callbacks.get_or_init(|| ControlledCallbacks {
            registry,
            local: OnceLock::new(),
        });
        Ok(state)
    }

    pub(in crate::kernel) fn set_local_callbacks(&self, local: Arc<dyn LocalStateCallbacks>) {
        assert!(self.callbacks.get().unwrap().local.set(local).is_ok());
    }
}
