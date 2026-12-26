// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! OpenSF ReliableConcurrentQueue.cs:203-516,618-684. The default mode is
//! nonblocking. An in-flight dequeue reserves one element, not the whole queue.

mod checkpoint;
mod provider;
mod state;

use crate::{OperationOptions, StateSerializer};
use fube_txn::{
    is_retriable_admission_error, Cancellation, Error, ErrorKind, IStateProvider2, ITransaction,
    ITransactionalReplicator, LockContext, OperationContext, OperationData, ProviderWorker,
    ReplicaRole, Result, ServicePartitionAccessStatus, Transaction, TransactionBase,
    TransactionState,
};
pub(crate) use provider::Factory;
use state::{Bytes, State};
use std::{
    any::Any,
    path::PathBuf,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

fn invalid() -> Error {
    Error::InvalidInput("invalid concurrent queue operation")
}

fn canceled() -> Error {
    Error::new(ErrorKind::Canceled, "concurrent queue operation canceled")
}

fn check(cancel: &Cancellation) -> Result<()> {
    if cancel.is_cancelled() {
        Err(canceled())
    } else {
        Ok(())
    }
}

fn not_primary() -> Error {
    Error::new(ErrorKind::NotPrimary, "concurrent queue requires a primary")
}

struct Binding {
    owner: Weak<dyn ITransactionalReplicator>,
    folder: Option<PathBuf>,
}

struct Provider<T> {
    name: String,
    id: i64,
    values: Arc<dyn StateSerializer<T>>,
    worker: ProviderWorker,
    binding: OnceLock<Binding>,
    prime: Arc<RwLock<()>>,
    state: Arc<Mutex<State>>,
}

impl<T> Provider<T> {
    fn owner(&self) -> Result<Arc<dyn ITransactionalReplicator>> {
        self.binding
            .get()
            .and_then(|b| b.owner.upgrade())
            .ok_or(Error::Closed)
    }
}

enum Operation {
    Enqueue(i64, Bytes),
    Dequeue(i64),
    UndoEnqueue(i64),
}

// MetadataOperationData.cs and RedoUndoOperationData.cs: one 11-byte
// metadata segment; only enqueue has a count segment and a value segment.
fn encode(id: i64, value: Option<Vec<u8>>) -> Result<(OperationData, Option<OperationData>)> {
    let mut metadata = vec![1, 0, if value.is_some() { 1 } else { 2 }];
    metadata.extend(id.to_le_bytes());
    let redo = value
        .map(|bytes| OperationData::new(vec![1i32.to_le_bytes().to_vec(), bytes]))
        .transpose()?;
    Ok((OperationData::new(vec![metadata])?, redo))
}

fn decode(metadata: Option<OperationData>, data: Option<OperationData>) -> Result<Operation> {
    let metadata = metadata.ok_or_else(invalid)?;
    let [header] = metadata.segments() else {
        return Err(invalid());
    };
    let [1, 0, kind, id @ ..] = header.as_ref() else {
        return Err(invalid());
    };
    let id = i64::from_le_bytes(id.try_into().map_err(|_| invalid())?);
    if id == i64::MIN {
        return Err(invalid());
    }
    match (kind, data.as_ref().map(OperationData::segments)) {
        (1, Some([count, bytes])) if count.as_ref() == 1i32.to_le_bytes() && !bytes.is_empty() => {
            Ok(Operation::Enqueue(id, bytes.clone()))
        }
        (1, None) => Ok(Operation::UndoEnqueue(id)),
        (2, None) => Ok(Operation::Dequeue(id)),
        _ => Err(invalid()),
    }
}

struct Reservation {
    state: Weak<Mutex<State>>,
    item: i64,
    tx: i64,
    guard: Mutex<Option<OwnedRwLockReadGuard<()>>>,
}

impl OperationContext for Reservation {}
impl LockContext for Reservation {
    fn is_tracking_context(&self) -> bool {
        false
    }

    fn unlock(&self) -> Result<()> {
        if let Some(_guard) = self.guard.lock().unwrap().take() {
            if let Some(state) = self.state.upgrade() {
                state.lock().unwrap().release(self.item, self.tx);
            }
        }
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let _ = self.unlock();
    }
}

// A worker can accept AddOperation even after its observer is dropped.
// Never let the caller commit that operation without its reservation.
struct Admission<'a>(Option<&'a Transaction>);
impl Drop for Admission<'_> {
    fn drop(&mut self) {
        if let Some(tx) = self.0 {
            let _ = tx.abort();
        }
    }
}

/// A nonblocking, best-effort FIFO. Pending enqueues cannot be dequeued,
/// even by the same transaction. Dispose an aborted transaction to return
/// its reserved items to the front of the queue.
pub struct ReliableConcurrentQueue<T>(Arc<Provider<T>>);

impl<T: 'static> ReliableConcurrentQueue<T> {
    pub(crate) fn from_provider(provider: Arc<dyn IStateProvider2>) -> Result<Self> {
        let provider: Arc<dyn Any + Send + Sync> = provider;
        provider
            .downcast()
            .map(Self)
            .map_err(|_| Error::InvalidInput("concurrent queue type mismatch"))
    }

    pub fn name(&self) -> &str {
        &self.0.name
    }

    /// Current number of linked elements, excluding reservations.
    pub fn count(&self) -> Result<usize> {
        let owner = self.0.owner()?;
        owner.error_if_state_provider_is_not_registered(self.0.id, 0)?;
        if !owner.get_is_readable() {
            return Err(Error::Remote {
                code: 0x80071c7cu32 as i32 as i64,
                message: "NotReadable".into(),
            });
        }
        let state = self.0.state.lock().unwrap();
        state.check()?;
        Ok(state.count())
    }

    async fn enter(
        &self,
        tx: &Transaction,
        options: &OperationOptions,
    ) -> Result<OwnedRwLockReadGuard<()>> {
        check(&options.cancellation)?;
        if tx.get_state() != TransactionState::Active {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "inactive queue transaction",
            ));
        }
        let owner = self.0.owner()?;
        owner.error_if_state_provider_is_not_registered(self.0.id, tx.get_transaction_id())?;
        if !tx.get_is_primary_transaction()
            || owner.get_role() != ReplicaRole::Primary
            || owner.get_stateful_partition().get_write_status()?
                == ServicePartitionAccessStatus::NotPrimary
        {
            return Err(not_primary());
        }
        let acquire = self.0.prime.clone().read_owned();
        let guard = tokio::select! {
            biased;
            _ = options.cancellation.cancelled() => return Err(canceled()),
            result = async {
                match options.timeout {
                    Some(limit) => tokio::time::timeout(limit, acquire).await.map_err(|_| Error::Timeout),
                    None => Ok(acquire.await),
                }
            } => result?,
        };
        owner.error_if_state_provider_is_not_registered(self.0.id, tx.get_transaction_id())?;
        let state = self.0.state.lock().unwrap();
        state.check()?;
        if state.role != ReplicaRole::Primary {
            return Err(not_primary());
        }
        Ok(guard)
    }

    pub async fn enqueue(
        &self,
        tx: Arc<Transaction>,
        value: T,
        options: OperationOptions,
    ) -> Result<()> {
        let guard = self.enter(&tx, &options).await?;
        let bytes = self.0.values.write(&value)?;
        checkpoint::validate_size(bytes.len())?;
        let id = self
            .0
            .state
            .lock()
            .unwrap()
            .enqueue(tx.get_transaction_id(), bytes.clone().into())?;
        let reservation = self.reservation(&tx, guard, id);
        self.replicate(tx, reservation, Some(bytes), options).await
    }

    /// Returns `None` immediately when no item is available. Timeout and
    /// cancellation apply to the lifecycle lock and replication admission.
    pub async fn try_dequeue(
        &self,
        tx: Arc<Transaction>,
        options: OperationOptions,
    ) -> Result<Option<T>> {
        let guard = self.enter(&tx, &options).await?;
        let Some((id, bytes)) = self
            .0
            .state
            .lock()
            .unwrap()
            .dequeue(tx.get_transaction_id())
        else {
            return Ok(None);
        };
        let reservation = self.reservation(&tx, guard, id);
        let value = self.0.values.read(&bytes)?;
        self.replicate(tx, reservation, None, options).await?;
        Ok(Some(value))
    }

    fn reservation(
        &self,
        tx: &Transaction,
        guard: OwnedRwLockReadGuard<()>,
        item: i64,
    ) -> Arc<Reservation> {
        Arc::new(Reservation {
            state: Arc::downgrade(&self.0.state),
            item,
            tx: tx.get_transaction_id(),
            guard: Mutex::new(Some(guard)),
        })
    }

    async fn replicate(
        &self,
        tx: Arc<Transaction>,
        reservation: Arc<Reservation>,
        value: Option<Vec<u8>>,
        options: OperationOptions,
    ) -> Result<()> {
        let (metadata, redo) = encode(reservation.item, value)?;
        let provider = self.0.id;
        let start = tokio::time::Instant::now();
        let mut delay = Duration::from_millis(16);
        loop {
            check(&options.cancellation)?;
            let mut admission = Admission(Some(&tx));
            let (transaction, metadata, redo) = (tx.clone(), metadata.clone(), redo.clone());
            let result = self
                .0
                .worker
                .run(async move {
                    transaction.add_operation(Some(metadata), None, redo, provider, None)
                })
                .await;
            if result.is_ok() {
                tx.add_lock_context(reservation)?;
                admission.0 = None;
                return Ok(());
            }
            let error = result.unwrap_err();
            if !error.is_uncertain() {
                admission.0 = None;
            }
            if !is_retriable_admission_error(&error) {
                return Err(error);
            }
            if options
                .timeout
                .is_some_and(|limit| start.elapsed() + delay > limit)
            {
                return Err(Error::Timeout);
            }
            tokio::select! {
                _ = options.cancellation.cancelled() => return Err(canceled()),
                _ = tokio::time::sleep(delay) => {}
            }
            delay = (delay * 2).min(Duration::from_millis(4096));
        }
    }
}
