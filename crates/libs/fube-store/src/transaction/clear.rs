// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Managed TStore.cs:1195-1311,4841-4865,5354-5397.

use super::{check_cancel, deadline, Mode};
use crate::{codec, DictionaryChangeEventMask, Store};
use fube_txn::{
    ApplyContext, Cancellation, Error, LockContext, OperationContext, Result, TransactionBase,
};
use std::{sync::Arc, time::Duration};

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> Store<K, V> {
    /// Clear in a separate redo-only atomic operation, never in a caller's transaction.
    pub async fn clear(
        self: &Arc<Self>,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<()> {
        check_cancel(&cancel)?;
        self.check_writable()?;
        let owner = self.owner()?;
        let store = self.clone();
        // Retain the lease through atomic completion even if the observer goes away.
        let task = tokio::spawn(async move {
            let tx = owner.create_atomic_redo_operation()?;
            let result = async {
                let id = tx.get_transaction_id();
                owner.error_if_state_provider_is_not_registered(store.id, id)?;
                let (metadata, redo) = codec::encode_clear(id)?;
                let (lease, _) = store.session(tx.clone())?;
                store
                    .acquire(&lease, None, Mode::Exclusive, deadline(timeout)?, &cancel)
                    .await?;
                check_cancel(&cancel)?;
                store.check_writable()?;
                tx.add_operation(Some(metadata), Some(redo), store.id, None)
                    .await
            }
            .await;
            result.and(tx.dispose())
        });
        match task.await {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(_) => Err(Error::Closed.uncertain()),
        }
    }

    pub(crate) async fn apply_clear(
        &self,
        tx: Arc<dyn TransactionBase>,
        context: ApplyContext,
    ) -> Result<Option<Arc<dyn OperationContext>>> {
        let id = tx.get_transaction_id();
        let lsn = tx.get_commit_sequence_number();
        let lease = match context {
            ApplyContext::PrimaryRedo => self
                .state
                .lock()
                .unwrap()
                .sessions
                .get(&id)
                .filter(|s| s.prime == Some(Mode::Exclusive))
                .ok_or(Error::InvalidInput("missing primary TStore Clear lock"))?
                .lease
                .clone(),
            ApplyContext::SecondaryRedo | ApplyContext::RecoveryRedo => {
                let (lease, _) = self.session(tx)?;
                self.acquire(
                    &lease,
                    None,
                    Mode::Exclusive,
                    None,
                    &Cancellation::default(),
                )
                .await?;
                lease
            }
            _ => return Err(Error::InvalidInput("TStore Clear requires redo")),
        };
        let handler = {
            let mut state = self.state.lock().unwrap();
            if !state.ready()
                || !state
                    .sessions
                    .get(&id)
                    .is_some_and(|s| Arc::ptr_eq(&s.lease, &lease))
            {
                return Err(Error::Closed);
            }
            state.versions.clear(lsn, self.persisted());
            if self.persisted() {
                state.sweep = Some(crate::versions::SweepManager::start(self.this.clone()));
            }
            state
                .handler
                .as_ref()
                .filter(|_| state.mask.contains(DictionaryChangeEventMask::CLEAR))
                .cloned()
        };
        if let Some(handler) = handler {
            if let Err(error) = handler.on_cleared(lsn).await {
                // Primary disposal still owns its lock on a failed Apply.
                if context != ApplyContext::PrimaryRedo {
                    lease.unlock()?;
                }
                return Err(error);
            }
        }
        Ok(Some(lease))
    }
}
