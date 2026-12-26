// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Microsoft.ServiceFabric.Data.Impl/Collections/DistributedQueue.cs and LongByteConverter.cs.

mod provider;

use crate::{
    DictionaryEnumerator, LockMode, OperationOptions, ReliableDictionary, StateSerializer,
};
use fube_txn::{
    Cancellation, Error, ErrorKind, IStateProvider2, ITransaction, Result, Transaction,
};
pub(crate) use provider::QueueFactory;
use std::{
    any::Any,
    sync::{Arc, OnceLock},
};

pub(crate) fn child_names(root: &str) -> [String; 2] {
    [format!("{root}/dataStore"), format!("{root}/metadataStore")]
}

// Keep the signed Int64 wire format without exposing queue internals as
// application dictionaries with i64 keys.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Row(i64);

const TAIL: Row = Row(i64::MIN);
const HEAD: Row = Row(i64::MIN + 1);
const FIRST: Row = Row(i64::MIN + 1);

impl Row {
    fn next(self) -> Result<Self> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or(Error::ResourceLimit("queue row id exhausted"))
    }
}

pub(crate) struct RowSerializer;

impl StateSerializer<Row> for RowSerializer {
    fn write(&self, value: &Row) -> Result<Vec<u8>> {
        Ok(value.0.to_le_bytes().to_vec())
    }

    fn read(&self, bytes: &[u8]) -> Result<Row> {
        Ok(Row(i64::from_le_bytes(bytes.try_into().map_err(|_| {
            Error::InvalidInput("invalid queue row id")
        })?)))
    }
}

struct Stores<T> {
    data: ReliableDictionary<Row, T>,
    metadata: ReliableDictionary<Row, Row>,
}

struct QueueProvider<T> {
    name: String,
    type_name: String,
    stores: OnceLock<Stores<T>>,
}

impl<T> QueueProvider<T> {
    fn stores(&self) -> Result<&Stores<T>> {
        self.stores
            .get()
            .ok_or_else(|| Error::new(ErrorKind::InvalidState, "queue not registered"))
    }
}

/// A strict FIFO queue. Commit or abort the supplied V2 transaction to
/// publish or discard both the item and its head or tail update.
pub struct ReliableQueue<T>(Arc<QueueProvider<T>>);

impl<T: 'static> ReliableQueue<T> {
    pub(crate) fn from_provider(provider: Arc<dyn IStateProvider2>) -> Result<Self> {
        let provider: Arc<dyn Any + Send + Sync> = provider;
        provider
            .downcast()
            .map(Self)
            .map_err(|_| Error::InvalidInput("queue type mismatch"))
    }

    /// Registration URI of the queue root.
    pub fn name(&self) -> &str {
        &self.0.name
    }

    /// Count visible items, including this transaction's pending changes.
    pub async fn get_count(&self, tx: Arc<Transaction>, cancel: Cancellation) -> Result<usize> {
        self.0.stores()?.data.get_count(tx, cancel).await
    }

    /// Open an ordered snapshot of visible items, including pending writes.
    pub async fn create_enumerator(&self, tx: Arc<Transaction>) -> Result<QueueEnumerator<T>> {
        Ok(QueueEnumerator(
            self.0.stores()?.data.create_enumerator(tx).await?,
        ))
    }

    /// Read the first item without advancing the head. Update locks apply
    /// to both the head pointer and the item.
    pub async fn try_peek(
        &self,
        tx: Arc<Transaction>,
        mode: LockMode,
        options: OperationOptions,
    ) -> Result<Option<T>> {
        let stores = self.0.stores()?;
        let head = stores
            .metadata
            .try_get_value(tx.clone(), &HEAD, mode, options.clone())
            .await?
            .unwrap_or(FIRST);
        stores.data.try_get_value(tx, &head, mode, options).await
    }

    /// Append one item under the tail update lock.
    pub async fn enqueue(
        &self,
        tx: Arc<Transaction>,
        item: T,
        options: OperationOptions,
    ) -> Result<()> {
        let stores = self.0.stores()?;
        let tail = stores
            .metadata
            .try_get_value(tx.clone(), &TAIL, LockMode::Update, options.clone())
            .await?;
        let row = tail.map_or(Ok(FIRST), Row::next)?;
        let finish = OperationOptions {
            timeout: options.timeout,
            cancellation: Cancellation::default(),
        };
        let mut change = Change::new(&tx);
        change.admitted(stores.data.add(tx.clone(), row, item, options).await)?;
        if let Err(error) = stores
            .metadata
            .set(tx.clone(), TAIL, row, finish.clone())
            .await
        {
            if !error.is_uncertain()
                && matches!(
                    stores.data.try_remove(tx.clone(), row, finish).await,
                    Ok(Some(_))
                )
            {
                change.complete();
            }
            return Err(error);
        }
        change.complete();
        Ok(())
    }

    /// Remove the first item, leaving the head unchanged on an empty queue.
    pub async fn try_dequeue(
        &self,
        tx: Arc<Transaction>,
        options: OperationOptions,
    ) -> Result<Option<T>> {
        let stores = self.0.stores()?;
        let head = stores
            .metadata
            .try_get_value(tx.clone(), &HEAD, LockMode::Update, options.clone())
            .await?
            .unwrap_or(FIRST);
        let finish = OperationOptions {
            timeout: options.timeout,
            cancellation: Cancellation::default(),
        };
        let mut change = Change::new(&tx);
        let Some(item) =
            change.admitted(stores.data.try_remove(tx.clone(), head, options).await)?
        else {
            change.complete();
            return Ok(None);
        };
        if let Err(error) = stores
            .metadata
            .set(tx.clone(), HEAD, head.next()?, finish.clone())
            .await
        {
            if !error.is_uncertain()
                && stores
                    .data
                    .add(tx.clone(), head, item, finish)
                    .await
                    .is_ok()
            {
                change.complete();
            }
            return Err(error);
        }
        change.complete();
        Ok(Some(item))
    }
}

/// A FIFO snapshot cursor. Keep the transaction alive until enumeration ends.
pub struct QueueEnumerator<T>(DictionaryEnumerator<Row, T>);

impl<T: 'static> QueueEnumerator<T> {
    pub async fn move_next(&mut self, cancel: Cancellation) -> Result<bool> {
        self.0.move_next(cancel).await
    }

    pub fn current(&self) -> Result<&T> {
        Ok(self.0.current()?.1)
    }
}

// DistributedQueue.cs:446-555,638-739. After data admission the pointer
// update and compensation are non-cancellable. A dropped Rust future or
// uncertain admission must not leave a half-operation that can be committed.
struct Change<'a>(Option<&'a Transaction>);

impl<'a> Change<'a> {
    fn new(tx: &'a Transaction) -> Self {
        Self(Some(tx))
    }

    fn admitted<T>(&mut self, result: Result<T>) -> Result<T> {
        if result.as_ref().is_err_and(|e| !e.is_uncertain()) {
            self.complete();
        }
        result
    }

    fn complete(&mut self) {
        self.0 = None;
    }
}

impl Drop for Change<'_> {
    fn drop(&mut self) {
        if let Some(tx) = self.0 {
            let _ = tx.abort();
        }
    }
}
