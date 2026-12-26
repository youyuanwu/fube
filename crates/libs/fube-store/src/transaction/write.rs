// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h:447-959 and managed TStore.cs:1026-1151,1499-1894,2131-2340,6037-6190.

use super::{
    active, check_cancel, deadline, replicate_operation, LockingHints, Mode, StoreTransaction,
};
use crate::codec::{Item, Kind, Value};
use fube_txn::{Cancellation, Error, LockContext, OperationData, Result, TransactionBase};
use std::{sync::Arc, time::Duration};
use tokio::sync::OwnedMutexGuard;

struct PreparedWrite {
    item: Item,
    metadata: OperationData,
    redo: OperationData,
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> StoreTransaction<K, V> {
    pub async fn add(
        &self,
        key: K,
        value: V,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<()> {
        if !self.try_add(key, value, timeout, cancel).await? {
            return Err(Error::Remote {
                code: 0x80071bd6u32 as i32 as i64,
                message: "WriteConflict".into(),
            });
        }
        Ok(())
    }

    /// Only a duplicate key returns false. Admission errors are not duplicates.
    pub async fn try_add(
        &self,
        key: K,
        value: V,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<bool> {
        self.modify(key, Kind::Add, Some(value), None, timeout, cancel)
            .await
    }

    pub async fn conditional_update(
        &self,
        key: K,
        value: V,
        version: Option<i64>,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<bool> {
        self.modify(key, Kind::Update, Some(value), version, timeout, cancel)
            .await
    }

    pub async fn conditional_remove(
        &self,
        key: K,
        version: Option<i64>,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<bool> {
        self.modify(key, Kind::Remove, None, version, timeout, cancel)
            .await
    }

    async fn modify(
        &self,
        key: K,
        kind: Kind,
        value: Option<V>,
        version: Option<i64>,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<bool> {
        let (guard, bytes) = self.start_write(&key, &cancel)?;
        let write = self.prepare_write(bytes, kind, value.as_ref())?;
        let current = self
            .lock_current(&key, Mode::Exclusive, timeout, &cancel)
            .await?;
        if kind == Kind::Add {
            if current.is_some() {
                return Ok(false);
            }
        } else if current.is_none_or(|(lsn, _)| version.is_some_and(|v| v >= 0 && v != lsn)) {
            return Ok(false);
        }
        self.submit(guard, key, write, timeout, &cancel).await?;
        Ok(true)
    }

    /// Compare the current typed value, including pending writes, rather than its LSN.
    pub async fn try_update(
        &self,
        key: K,
        value: V,
        comparison: &V,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<bool>
    where
        V: PartialEq,
    {
        let (guard, bytes) = self.start_write(&key, &cancel)?;
        let write = self.prepare_write(bytes, Kind::Update, Some(&value))?;
        let Some(current) = self.exclusive_value(&key, timeout, &cancel).await? else {
            return Ok(false);
        };
        if current != *comparison {
            return Ok(false);
        }
        self.submit(guard, key, write, timeout, &cancel).await?;
        Ok(true)
    }

    /// Return the removed value only after successful admission.
    pub async fn try_remove(
        &self,
        key: K,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<Option<V>> {
        let (guard, bytes) = self.start_write(&key, &cancel)?;
        let write = self.prepare_write(bytes, Kind::Remove, None)?;
        let Some(current) = self.exclusive_value(&key, timeout, &cancel).await? else {
            return Ok(None);
        };
        self.submit(guard, key, write, timeout, &cancel).await?;
        Ok(Some(current))
    }

    /// Keep an update grant on a hit. Only a miss converts to exclusive and calls the factory.
    pub async fn get_or_add(
        &self,
        key: K,
        factory: impl FnOnce(&K) -> Result<V>,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<V> {
        let (guard, bytes) = self.start_write(&key, &cancel)?;
        if let Some((_, value)) = self
            .lock_current(&key, Mode::Update, timeout, &cancel)
            .await?
        {
            let bytes = self.value_bytes(value, true, &cancel).await?;
            self.check_readable()?;
            return self.store.values.read(&bytes);
        }
        let value = self.factory_result(factory(&key))?;
        let write = self.factory_result(self.prepare_write(bytes, Kind::Add, Some(&value)))?;
        self.submit(guard, key, write, timeout, &cancel).await?;
        Ok(value)
    }

    /// Choose the modification under the key lock, before the replication retry loop.
    pub async fn add_or_update(
        &self,
        key: K,
        factory: impl FnOnce(&K, Option<V>) -> Result<V>,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<V> {
        let (guard, bytes) = self.start_write(&key, &cancel)?;
        let current = self.exclusive_value(&key, timeout, &cancel).await?;
        let kind = if current.is_some() {
            Kind::Update
        } else {
            Kind::Add
        };
        let value = self.factory_result(factory(&key, current))?;
        let write = self.prepare_write(bytes, kind, Some(&value))?;
        self.submit(guard, key, write, timeout, &cancel).await?;
        Ok(value)
    }

    // TStore.cs:5460-5474. A failed factory may release a dangling session,
    // but never a write set that will be needed by Apply.
    fn factory_result<T>(&self, result: Result<T>) -> Result<T> {
        if result.is_err()
            && self
                .writes(&self.store.state.lock().unwrap())
                .is_ok_and(|w| w.is_empty())
        {
            self.lease.unlock()?;
        }
        result
    }

    fn start_write(
        &self,
        key: &K,
        cancel: &Cancellation,
    ) -> Result<(OwnedMutexGuard<()>, Arc<[u8]>)> {
        let guard = self.enter()?;
        check_cancel(cancel)?;
        self.store.check_writable()?;
        Ok((guard, self.store.keys.write(key)?.into()))
    }

    fn prepare_write(
        &self,
        key: Arc<[u8]>,
        kind: Kind,
        value: Option<&V>,
    ) -> Result<PreparedWrite> {
        let item = Item {
            kind,
            version: 0,
            key,
            value: value
                .map(|v| {
                    self.store
                        .values
                        .write(v)
                        .map(|bytes| Value::Memory(bytes.into()))
                })
                .transpose()?,
        };
        let (metadata, redo) = item.encode(self.lease.id)?;
        Ok(PreparedWrite {
            item,
            metadata,
            redo,
        })
    }

    async fn lock_current(
        &self,
        key: &K,
        mode: Mode,
        timeout: Option<Duration>,
        cancel: &Cancellation,
    ) -> Result<Option<(i64, Value)>> {
        self.acquire_prime(timeout, cancel).await?;
        let until = deadline(timeout)?;
        let no_lock = self.locking_hints() == LockingHints::NoLock;
        // TStore.cs:1709-1804 takes GetOrAdd's initial update lock directly,
        // independent of the hint used for the exclusive conversion on a miss.
        if !no_lock || mode == Mode::Update {
            self.store
                .acquire(&self.lease, Some(key), mode, until, cancel)
                .await?;
        }
        check_cancel(cancel)?;
        active(self.tx.as_ref())?;
        self.store.check_writable()?;
        let current = {
            let state = self.store.state.lock().unwrap();
            self.writes(&state)?
                .get(key)
                .or_else(|| state.versions.read(key, i64::MAX))
                .and_then(|item| item.value.clone().map(|value| (item.version, value)))
        };
        if mode == Mode::Update && current.is_none() && !no_lock {
            self.store
                .acquire(&self.lease, Some(key), Mode::Exclusive, until, cancel)
                .await?;
            check_cancel(cancel)?;
            active(self.tx.as_ref())?;
            self.store.check_writable()?;
        }
        Ok(current)
    }

    async fn exclusive_value(
        &self,
        key: &K,
        timeout: Option<Duration>,
        cancel: &Cancellation,
    ) -> Result<Option<V>> {
        let Some((_, value)) = self
            .lock_current(key, Mode::Exclusive, timeout, cancel)
            .await?
        else {
            return Ok(None);
        };
        let bytes = self.value_bytes(value, false, cancel).await?;
        self.store.check_writable()?;
        self.store.values.read(&bytes).map(Some)
    }

    async fn submit(
        &self,
        guard: OwnedMutexGuard<()>,
        key: K,
        write: PreparedWrite,
        timeout: Option<Duration>,
        cancel: &Cancellation,
    ) -> Result<()> {
        check_cancel(cancel)?;
        let guard = Arc::new(guard);
        replicate_operation(timeout, cancel, || {
            let tx = self.tx.clone();
            let store = self.store.clone();
            let admission = guard.clone();
            let original = self.lease.clone();
            let (key, item, metadata, redo) = (
                key.clone(),
                write.item.clone(),
                write.metadata.clone(),
                write.redo.clone(),
            );
            self.store.worker.run(async move {
                let _guard = admission;
                store.check_writable()?;
                tx.add_operation(Some(metadata), None, Some(redo), store.id, None)?;
                let mut state = store.state.lock().unwrap();
                let session = state
                    .sessions
                    .get_mut(&tx.get_transaction_id())
                    .filter(|session| Arc::ptr_eq(&session.lease, &original))
                    .ok_or_else(|| Error::Closed.uncertain())?;
                session.writes.insert(key, item);
                Ok(())
            })
        })
        .await
    }
}
