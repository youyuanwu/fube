// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! DistributedQueue.cs:923-1218,1231-1365. V2 manages the children directly;
//! the root has no rows, checkpoint files or copy payload of its own.

use super::{child_names, QueueProvider, Stores};
use crate::ReliableDictionary;
use fube_store::Store;
use fube_txn::{
    ApiFuture, ApplyContext, Cancellation, Error, FactoryArguments, IOperationDataStream,
    IStateProvider2, IStateProvider2Factory, ITransactionalReplicator, OperationContext,
    OperationData, ReplicaRole, Result, StateProviderInfo, TransactionBase,
};
use std::{
    marker::PhantomData,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock, Weak},
};

pub(crate) struct QueueFactory<T>(PhantomData<fn() -> T>);

impl<T> QueueFactory<T> {
    pub(crate) fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T: 'static> IStateProvider2Factory for QueueFactory<T> {
    fn create(&self, args: &FactoryArguments) -> Result<Arc<dyn IStateProvider2>> {
        if args.initialization_parameters.is_some() {
            return Err(Error::InvalidInput(
                "unexpected queue initialization parameters",
            ));
        }
        Ok(Arc::new(QueueProvider::<T> {
            name: args.name.clone(),
            type_name: args.type_name.clone(),
            stores: OnceLock::new(),
        }))
    }
}

fn done() -> ApiFuture<'static, ()> {
    Box::pin(async { Ok(()) })
}

impl<T: 'static> IStateProvider2 for QueueProvider<T> {
    fn get_name(&self) -> &str {
        &self.name
    }

    fn get_children(&self, root: &str) -> Result<Vec<StateProviderInfo>> {
        Ok(child_names(root.trim_end_matches('/'))
            .into_iter()
            .zip(child_names(&self.type_name))
            .map(|(name, type_name)| StateProviderInfo {
                name,
                type_name,
                initialization_parameters: None,
            })
            .collect())
    }

    fn initialize(
        &self,
        owner: Weak<dyn ITransactionalReplicator>,
        _: &Path,
        children: Option<&[Arc<dyn IStateProvider2>]>,
    ) -> Result<()> {
        let _owner = owner.upgrade().ok_or(Error::Closed)?;
        let Some([first, second]) = children else {
            return Err(Error::InvalidInput("queue requires two child stores"));
        };
        let [data_name, metadata_name] = child_names(self.name.trim_end_matches('/'));
        let (data, metadata) = if first.get_name() == data_name {
            (first, second)
        } else {
            (second, first)
        };
        if data.get_name() != data_name || metadata.get_name() != metadata_name {
            return Err(Error::InvalidInput("unexpected queue child names"));
        }
        self.stores
            .set(Stores {
                data: ReliableDictionary {
                    store: Store::from_provider(data.clone())?,
                },
                metadata: ReliableDictionary {
                    store: Store::from_provider(metadata.clone())?,
                },
            })
            .map_err(|_| Error::InvalidInput("queue already initialized"))
    }

    fn open(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { self.stores().map(|_| ()) })
    }
    fn change_role(&self, _: ReplicaRole, _: Cancellation) -> ApiFuture<'_, ()> {
        done()
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        done()
    }
    fn abort(&self) {}
    fn prepare_checkpoint(&self, _: i64) -> Result<()> {
        Ok(())
    }
    fn perform_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        done()
    }
    fn complete_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        done()
    }
    fn recover_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        done()
    }
    fn backup_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        done()
    }
    fn restore_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        done()
    }
    fn remove_state(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        done()
    }
    fn get_current_state(&self) -> Result<Option<Arc<dyn IOperationDataStream>>> {
        Ok(None)
    }
    fn begin_setting_current_state(&self) -> ApiFuture<'_, ()> {
        done()
    }
    fn set_current_state(&self, _: i64, _: OperationData, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Error::InvalidInput("unexpected queue root copy data")) })
    }
    fn end_setting_current_state(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        done()
    }
    fn prepare_for_remove(
        &self,
        _: Arc<dyn TransactionBase>,
        _: Cancellation,
    ) -> ApiFuture<'_, ()> {
        done()
    }
    fn apply(
        &self,
        _: i64,
        _: Arc<dyn TransactionBase>,
        _: ApplyContext,
        _: Option<OperationData>,
        _: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>> {
        Box::pin(async { Err(Error::InvalidInput("unexpected queue root apply")) })
    }
    fn unlock(&self, _: &dyn OperationContext) -> Result<()> {
        Err(Error::InvalidInput("unexpected queue root unlock"))
    }
}
