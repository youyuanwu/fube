// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h: CreateOrFindTransaction, conditional point operations and
//! ReplicateOperationAsync. StoreTransaction.h owns locks through Unlock.

mod enumeration;
pub use enumeration::{KeyEnumerator, StoreEnumerator};

use crate::{
    codec::{Item, Kind},
    Store,
};
use fube_runtime::ErrorKind;
use fube_txn::{
    is_retriable_admission_error, Cancellation, Error, LockContext, OperationContext, ReplicaRole,
    Result, Transaction, TransactionBase, TransactionState,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadIsolationLevel {
    ReadRepeatable,
    Snapshot,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Shared,
    Exclusive,
}

pub(crate) struct Session<K, V> {
    pub lease: Arc<Lease<K, V>>,
    locks: BTreeMap<K, Mode>,
    pub writes: BTreeMap<K, Item>,
    prime: Option<Mode>,
}

pub(crate) struct Lease<K, V> {
    store: Weak<Store<K, V>>,
    transaction: Weak<dyn TransactionBase>,
    id: i64,
    busy: Arc<tokio::sync::Mutex<()>>,
}

impl<K, V> Lease<K, V> {
    pub fn belongs_to(&self, store: &Store<K, V>) -> bool {
        std::ptr::eq(self.store.as_ptr(), store)
    }
}

impl<K: Send + Sync + 'static, V: 'static> OperationContext for Lease<K, V> {}
impl<K: Send + Sync + 'static, V: 'static> LockContext for Lease<K, V> {
    fn is_tracking_context(&self) -> bool {
        false
    }

    fn unlock(&self) -> Result<()> {
        if let Some(store) = self.store.upgrade() {
            let mut state = store.state.lock().unwrap();
            if state
                .sessions
                .get(&self.id)
                .is_some_and(|s| std::ptr::eq(s.lease.as_ref(), self))
            {
                state.sessions.remove(&self.id);
                drop(state);
                store.changed.notify_waiters();
            }
        }
        Ok(())
    }
}

/// Store-local view of one replicator transaction. Repeated bindings share
/// locks and pending writes. As with V2, use a transaction serially.
pub struct StoreTransaction<K, V> {
    store: Arc<Store<K, V>>,
    tx: Arc<dyn Transaction>,
    lease: Option<Arc<Lease<K, V>>>,
    pub read_isolation_level: ReadIsolationLevel,
}

fn active(tx: &dyn TransactionBase) -> Result<()> {
    if tx.get_state() != TransactionState::Active {
        return Err(Error::new(
            ErrorKind::InvalidState,
            "inactive TStore transaction",
        ));
    }
    Ok(())
}

pub(crate) fn check_cancel(token: &Cancellation) -> Result<()> {
    if token.is_cancelled() {
        return Err(Error::new(ErrorKind::Canceled, "TStore operation canceled"));
    }
    Ok(())
}

fn deadline(timeout: Option<Duration>) -> Result<Option<Instant>> {
    timeout
        .map(|d| {
            Instant::now()
                .checked_add(d)
                .ok_or(Error::InvalidInput("TStore timeout overflow"))
        })
        .transpose()
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> Store<K, V> {
    pub fn create_or_find_transaction(
        self: &Arc<Self>,
        tx: Arc<dyn Transaction>,
    ) -> Result<StoreTransaction<K, V>> {
        active(tx.as_ref())?;
        let primary = self.check_access(false)? == ReplicaRole::Primary;
        if primary != tx.get_is_primary_transaction() {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "transaction role changed",
            ));
        }
        let lease = if primary {
            Some(self.session(tx.clone())?)
        } else {
            None
        };
        Ok(StoreTransaction {
            store: self.clone(),
            tx,
            lease,
            read_isolation_level: if primary {
                ReadIsolationLevel::ReadRepeatable
            } else {
                ReadIsolationLevel::Snapshot
            },
        })
    }

    fn session(&self, tx: Arc<dyn TransactionBase>) -> Result<Arc<Lease<K, V>>> {
        let id = tx.get_transaction_id();
        let mut state = self.state.lock().unwrap();
        if !state.open || state.role != ReplicaRole::Primary {
            return Err(Error::Closed);
        }
        if let Some(session) = state.sessions.get(&id) {
            if !session.lease.transaction.ptr_eq(&Arc::downgrade(&tx)) {
                return Err(Error::InvalidInput("TStore transaction identity mismatch"));
            }
            return Ok(session.lease.clone());
        }
        let lease = Arc::new(Lease {
            store: self.this.clone(),
            id,
            transaction: Arc::downgrade(&tx),
            busy: Arc::default(),
        });
        tx.add_lock_context(lease.clone())?;
        state.sessions.insert(
            id,
            Session {
                lease: lease.clone(),
                locks: BTreeMap::new(),
                writes: BTreeMap::new(),
                prime: None,
            },
        );
        Ok(lease)
    }

    // V2 bounds concurrent transaction owners. Scan those owners rather than
    // allocating a separate lock object and wait queue for every stored key.
    async fn acquire(
        &self,
        lease: &Lease<K, V>,
        key: Option<&K>,
        mode: Mode,
        until: Option<Instant>,
        cancel: &Cancellation,
    ) -> Result<()> {
        loop {
            let changed = self.changed.notified();
            check_cancel(cancel)?;
            {
                let mut state = self.state.lock().unwrap();
                let current = state.sessions.get(&lease.id).ok_or(Error::Closed)?;
                if !std::ptr::eq(current.lease.as_ref(), lease)
                    || current.prime == Some(Mode::Exclusive)
                {
                    return Err(Error::Closed);
                }
                let blocked = state.sessions.iter().any(|(&id, other)| {
                    id != lease.id
                        && (other.prime == Some(Mode::Exclusive)
                            || match key {
                                None => mode == Mode::Exclusive && other.prime.is_some(),
                                Some(k) => other.locks.get(k).is_some_and(|held| {
                                    *held == Mode::Exclusive || mode == Mode::Exclusive
                                }),
                            })
                });
                if !blocked {
                    let session = state.sessions.get_mut(&lease.id).unwrap();
                    if let Some(k) = key {
                        session.prime = Some(Mode::Shared);
                        let held = session.locks.entry(k.clone()).or_insert(mode);
                        if mode == Mode::Exclusive {
                            *held = mode;
                        }
                    } else {
                        session.prime = Some(mode);
                    }
                    return Ok(());
                }
            }
            tokio::select! {
                _ = cancel.cancelled() => return check_cancel(cancel),
                result = async {
                    match until {
                        Some(end) => tokio::time::timeout_at(end, changed).await.map_err(|_| Error::Timeout),
                        None => { changed.await; Ok(()) },
                    }
                } => result?,
            }
        }
    }

    pub(crate) async fn lock_for_remove(
        &self,
        tx: Arc<dyn TransactionBase>,
        cancel: Cancellation,
    ) -> Result<()> {
        let lease = self.session(tx)?;
        self.acquire(
            &lease,
            None,
            Mode::Exclusive,
            deadline(Some(Duration::from_secs(10)))?,
            &cancel,
        )
        .await
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> StoreTransaction<K, V> {
    fn enter(&self) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
        active(self.tx.as_ref())?;
        self.lease
            .as_ref()
            .map(|lease| {
                lease.busy.clone().try_lock_owned().map_err(|_| {
                    Error::new(ErrorKind::InvalidState, "concurrent TStore transaction use")
                })
            })
            .transpose()
    }

    fn writes<'a>(&self, state: &'a crate::State<K, V>) -> Result<Option<&'a BTreeMap<K, Item>>> {
        let Some(lease) = &self.lease else {
            return Ok(None);
        };
        let session = state.sessions.get(&lease.id).ok_or(Error::Closed)?;
        if !Arc::ptr_eq(&session.lease, lease) || session.prime == Some(Mode::Exclusive) {
            return Err(Error::Closed);
        }
        Ok(Some(&session.writes))
    }

    fn pending(&self, key: &K) -> Result<Option<Item>> {
        let state = self.store.state.lock().unwrap();
        Ok(self
            .writes(&state)?
            .and_then(|writes| writes.get(key))
            .cloned())
    }

    fn visible(rows: &[Item], visibility: i64) -> Option<&Item> {
        rows.iter().rev().find(|r| r.version <= visibility)
    }

    /// Returns (commit LSN, value). Pending writes have version zero.
    pub async fn conditional_get(
        &self,
        key: &K,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<Option<(i64, V)>> {
        let _guard = self.enter()?;
        check_cancel(&cancel)?;
        self.store.check_access(false)?;
        let item = if let Some(item) = self.pending(key)? {
            Some(item)
        } else {
            let visibility = match self.read_isolation_level {
                ReadIsolationLevel::Snapshot => {
                    if let Some(lease) = &self.lease {
                        self.store
                            .acquire(lease, None, Mode::Shared, deadline(timeout)?, &cancel)
                            .await?;
                    }
                    self.tx.get_visibility_sequence_number().await?
                }
                ReadIsolationLevel::ReadRepeatable => {
                    let lease = self
                        .lease
                        .as_ref()
                        .ok_or(Error::InvalidInput("secondary requires snapshot reads"))?;
                    self.store
                        .acquire(lease, Some(key), Mode::Shared, deadline(timeout)?, &cancel)
                        .await?;
                    i64::MAX
                }
            };
            check_cancel(&cancel)?;
            active(self.tx.as_ref())?;
            self.store.check_access(false)?;
            let state = self.store.state.lock().unwrap();
            self.writes(&state)?;
            state
                .versions
                .get(key)
                .and_then(|rows| Self::visible(rows, visibility))
                .cloned()
        };
        match item {
            Some(Item {
                version,
                value: Some(value),
                ..
            }) => Ok(Some((version, self.store.values.read(&value)?))),
            _ => Ok(None),
        }
    }

    pub async fn contains_key(
        &self,
        key: &K,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<bool> {
        Ok(self.conditional_get(key, timeout, cancel).await?.is_some())
    }

    pub async fn add(
        &self,
        key: K,
        value: V,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<()> {
        self.modify(key, Kind::Add, Some(value), None, timeout, cancel)
            .await?;
        Ok(())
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
        let _guard = self.enter()?;
        check_cancel(&cancel)?;
        self.store.check_access(true)?;
        let lease = self.lease.as_ref().ok_or(Error::Closed)?;
        let until = deadline(timeout)?;
        let item = Item {
            kind,
            version: 0,
            key: self.store.keys.write(&key)?.into(),
            value: value
                .map(|v| self.store.values.write(&v).map(Arc::from))
                .transpose()?,
        };
        let (metadata, redo) = item.encode(lease.id)?;
        self.store
            .acquire(lease, Some(&key), Mode::Exclusive, until, &cancel)
            .await?;
        check_cancel(&cancel)?;
        active(self.tx.as_ref())?;
        self.store.check_access(true)?;
        let current = self
            .pending(&key)?
            .or_else(|| {
                self.store
                    .state
                    .lock()
                    .unwrap()
                    .versions
                    .get(&key)?
                    .last()
                    .cloned()
            })
            .filter(|item| item.value.is_some());
        if kind == Kind::Add {
            if current.is_some() {
                return Err(Error::Remote {
                    code: 0x80071bd6u32 as i32 as i64,
                    message: "WriteConflict".into(),
                });
            }
        } else if current.is_none_or(|item| version.is_some_and(|v| v >= 0 && v != item.version)) {
            return Ok(false);
        }

        let mut backoff = 8;
        loop {
            check_cancel(&cancel)?;
            let tx = self.tx.clone();
            let store = self.store.clone();
            let (key, item, metadata, redo) =
                (key.clone(), item.clone(), metadata.clone(), redo.clone());
            let result = self
                .store
                .execution
                .try_reserve()?
                .run_owned(move || {
                    store.check_access(true)?;
                    tx.add_operation(Some(metadata), None, Some(redo), store.id, None)?;
                    let mut state = store.state.lock().unwrap();
                    let session = state
                        .sessions
                        .get_mut(&tx.get_transaction_id())
                        .ok_or_else(|| Error::Closed.uncertain())?;
                    session.writes.insert(key, item);
                    Ok(())
                })
                .await;
            match result {
                Ok(()) => return Ok(true),
                Err(e) if is_retriable_admission_error(&e) => {
                    backoff = (backoff * 2).min(4096);
                    let retry = Instant::now() + Duration::from_millis(backoff);
                    tokio::select! {
                        _ = cancel.cancelled() => check_cancel(&cancel)?,
                        _ = tokio::time::sleep_until(until.map_or(retry, |end| end.min(retry))) => {}
                    }
                    if until.is_some_and(|end| Instant::now() >= end) {
                        return Err(Error::Timeout);
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }
}
