// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h: CreateOrFindTransaction, conditional point operations and
//! ReplicateOperationAsync. StoreTransaction.h owns locks through Unlock.

mod enumeration;
mod locks;
pub use enumeration::{KeyEnumerator, StoreEnumerator};
use locks::{Grant, Mode, Pending};

use crate::{
    codec::{Item, Kind, Value},
    Store,
};
use fube_txn::{
    is_retriable_admission_error, Cancellation, Error, ErrorKind, LockContext, OperationContext,
    ReplicaRole, Result, ServicePartitionAccessStatus as Access, Transaction, TransactionBase,
    TransactionState,
};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadIsolationLevel {
    ReadRepeatable,
    Snapshot,
}

/// Native StoreModificationType.h locking hints supported for repeatable reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum LockingHints {
    #[default]
    None = 0,
    UpdateLock = 4,
}

pub(crate) struct Session<K, V> {
    pub lease: Arc<Lease<K, V>>,
    locks: BTreeMap<K, Grant>,
    pending: Option<Pending<K>>,
    pub writes: BTreeMap<K, Item>,
    prime: Option<Mode>,
}

pub(crate) struct Lease<K, V> {
    store: Weak<Store<K, V>>,
    // V2 holds every decoded constituent through Unlock. Borrow the first
    // one for notifications without cycling back through its lock contexts.
    transaction: Weak<dyn TransactionBase>,
    id: i64,
    settings: Mutex<ReadSettings>,
    busy: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Clone, Copy)]
struct ReadSettings {
    isolation: ReadIsolationLevel,
    hints: LockingHints,
}

impl<K, V> Lease<K, V> {
    pub fn transaction(&self) -> Result<Arc<dyn TransactionBase>> {
        self.transaction.upgrade().ok_or(Error::Closed)
    }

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
/// settings, locks and pending writes. As with V2, use a transaction serially.
pub struct StoreTransaction<K, V> {
    store: Arc<Store<K, V>>,
    tx: Arc<dyn Transaction>,
    lease: Arc<Lease<K, V>>,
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

// Store.h:4427-4506. The stopwatch covers replication only. A timer can
// cross the timeout; only another retriable failure tests the budget again.
async fn replicate_operation<F: Future<Output = Result<()>>>(
    timeout: Option<Duration>,
    cancel: &Cancellation,
    mut admit: impl FnMut() -> F,
) -> Result<()> {
    let started = Instant::now();
    let mut backoff = Duration::from_millis(8);
    loop {
        match admit().await {
            Err(error) if is_retriable_admission_error(&error) => {}
            result => return result,
        }
        if timeout.is_some_and(|limit| started.elapsed() > limit) {
            return Err(Error::Timeout);
        }
        backoff = (backoff * 2).min(Duration::from_millis(4096));
        tokio::time::sleep(backoff).await;
        check_cancel(cancel)?;
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> Store<K, V> {
    pub fn create_or_find_transaction(
        self: &Arc<Self>,
        tx: Arc<dyn Transaction>,
    ) -> Result<StoreTransaction<K, V>> {
        active(tx.as_ref())?;
        self.owner()?
            .error_if_state_provider_is_not_registered(self.id, tx.get_transaction_id())?;
        let (lease, _) = self.session(tx.clone())?;
        Ok(StoreTransaction {
            store: self.clone(),
            tx,
            lease,
        })
    }

    pub(crate) fn session(&self, tx: Arc<dyn TransactionBase>) -> Result<(Arc<Lease<K, V>>, bool)> {
        let id = tx.get_transaction_id();
        let primary = self.owner()?.get_role() == ReplicaRole::Primary;
        let mut state = self.state.lock().unwrap();
        if !state.ready() {
            return Err(Error::Closed);
        }
        if let Some(session) = state.sessions.get(&id) {
            return Ok((session.lease.clone(), false));
        }
        let lease = Arc::new(Lease {
            store: self.this.clone(),
            transaction: Arc::downgrade(&tx),
            id,
            settings: Mutex::new(ReadSettings {
                isolation: if primary {
                    ReadIsolationLevel::ReadRepeatable
                } else {
                    ReadIsolationLevel::Snapshot
                },
                hints: LockingHints::None,
            }),
            busy: Arc::default(),
        });
        tx.add_lock_context(lease.clone())?;
        state.sessions.insert(
            id,
            Session {
                lease: lease.clone(),
                locks: BTreeMap::new(),
                pending: None,
                writes: BTreeMap::new(),
                prime: None,
            },
        );
        Ok((lease, true))
    }

    pub(crate) async fn lock_for_remove(
        &self,
        tx: Arc<dyn TransactionBase>,
        cancel: Cancellation,
    ) -> Result<()> {
        let (lease, _) = self.session(tx.clone())?;
        self.check_writable()?;
        let until = Instant::now() + Duration::from_secs(1);
        self.acquire(&lease, None, Mode::Exclusive, Some(until), &cancel)
            .await?;
        check_cancel(&cancel)?;
        if Instant::now() >= until {
            return Err(Error::Timeout);
        }
        Ok(())
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> StoreTransaction<K, V> {
    pub fn read_isolation_level(&self) -> ReadIsolationLevel {
        self.lease.settings.lock().unwrap().isolation
    }

    pub fn set_read_isolation_level(&self, level: ReadIsolationLevel) {
        self.lease.settings.lock().unwrap().isolation = level;
    }

    pub fn locking_hints(&self) -> LockingHints {
        self.lease.settings.lock().unwrap().hints
    }

    pub fn set_locking_hints(&self, hints: LockingHints) {
        self.lease.settings.lock().unwrap().hints = hints;
    }

    /// Close all aliases of this store transaction. Admitted writes and
    /// removal must retain their locks until V2 Unlock or disposal.
    pub fn close(&self) -> Result<()> {
        let _guard = self.reserve()?;
        {
            let state = self.store.state.lock().unwrap();
            let Some(session) = state.sessions.get(&self.lease.id) else {
                return Ok(());
            };
            if !Arc::ptr_eq(&session.lease, &self.lease) {
                return Ok(());
            }
            if !session.writes.is_empty() || session.prime == Some(Mode::Exclusive) {
                return Err(Error::new(
                    ErrorKind::InvalidState,
                    "TStore transaction has pending writes",
                ));
            }
        }
        self.lease.unlock()
    }

    fn reserve(&self) -> Result<tokio::sync::OwnedMutexGuard<()>> {
        self.lease
            .busy
            .clone()
            .try_lock_owned()
            .map_err(|_| Error::new(ErrorKind::InvalidState, "concurrent TStore transaction use"))
    }

    fn enter(&self) -> Result<tokio::sync::OwnedMutexGuard<()>> {
        active(self.tx.as_ref())?;
        let guard = self.reserve()?;
        self.writes(&self.store.state.lock().unwrap())?;
        Ok(guard)
    }

    fn writes<'a>(&self, state: &'a crate::State<K, V>) -> Result<&'a BTreeMap<K, Item>> {
        if !state.ready() {
            return Err(Error::Closed);
        }
        let session = state.sessions.get(&self.lease.id).ok_or(Error::Closed)?;
        if !Arc::ptr_eq(&session.lease, &self.lease) || session.prime == Some(Mode::Exclusive) {
            return Err(Error::Closed);
        }
        Ok(&session.writes)
    }

    fn pending(&self, key: &K) -> Result<Option<Item>> {
        let state = self.store.state.lock().unwrap();
        Ok(self.writes(&state)?.get(key).cloned())
    }

    async fn acquire_key(
        &self,
        key: &K,
        mode: Mode,
        timeout: Option<Duration>,
        cancel: &Cancellation,
    ) -> Result<()> {
        self.store
            .acquire(&self.lease, None, Mode::Shared, deadline(timeout)?, cancel)
            .await?;
        check_cancel(cancel)?;
        active(self.tx.as_ref())?;
        self.store
            .acquire(&self.lease, Some(key), mode, deadline(timeout)?, cancel)
            .await
    }

    fn check_readable(&self) -> Result<()> {
        let owner = self.store.owner()?;
        // Key cursors do not hold the prime lock. A retained handle may
        // outlive a committed removal even while the provider is still open.
        owner.error_if_state_provider_is_not_registered(self.store.id, self.lease.id)?;
        match owner.get_stateful_partition().get_read_status()? {
            Access::Invalid => Err(Error::InvalidInput("invalid partition read status")),
            Access::Granted => Ok(()),
            _ if owner.get_role() == ReplicaRole::ActiveSecondary
                && owner.get_is_readable()
                && self.read_isolation_level() == ReadIsolationLevel::Snapshot =>
            {
                Ok(())
            }
            _ => Err(Error::Remote {
                code: 0x80071c7cu32 as i32 as i64,
                message: "NotReadable".into(),
            }),
        }
    }

    async fn read_item(
        &self,
        key: &K,
        timeout: Option<Duration>,
        cancel: Cancellation,
        cursor_visibility: Option<i64>,
    ) -> Result<Option<Item>> {
        check_cancel(&cancel)?;
        self.check_readable()?;
        let item = if let Some(item) = self.pending(key)? {
            Some(item)
        } else {
            let settings = *self.lease.settings.lock().unwrap();
            let visibility = match (cursor_visibility, settings.isolation) {
                (Some(_), _) | (None, ReadIsolationLevel::Snapshot) => {
                    self.store
                        .acquire(&self.lease, None, Mode::Shared, deadline(timeout)?, &cancel)
                        .await?;
                    match cursor_visibility {
                        Some(version) => version,
                        None => self.tx.get_visibility_sequence_number().await?,
                    }
                }
                (None, ReadIsolationLevel::ReadRepeatable) => {
                    if !self.tx.get_is_primary_transaction() {
                        return Err(Error::InvalidInput("secondary requires snapshot reads"));
                    }
                    let mode = match settings.hints {
                        LockingHints::None => Mode::Shared,
                        LockingHints::UpdateLock => Mode::Update,
                    };
                    self.acquire_key(key, mode, timeout, &cancel).await?;
                    i64::MAX
                }
            };
            check_cancel(&cancel)?;
            active(self.tx.as_ref())?;
            self.check_readable()?;
            let state = self.store.state.lock().unwrap();
            self.writes(&state)?;
            state.versions.read(key, visibility).cloned()
        };
        Ok(item)
    }

    /// Returns (commit LSN, value). Pending writes have version zero.
    pub async fn conditional_get(
        &self,
        key: &K,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<Option<(i64, V)>> {
        self.read_value(key, timeout, cancel, None).await
    }

    async fn read_value(
        &self,
        key: &K,
        timeout: Option<Duration>,
        cancel: Cancellation,
        cursor_visibility: Option<i64>,
    ) -> Result<Option<(i64, V)>> {
        let _guard = self.enter()?;
        match self
            .read_item(key, timeout, cancel.clone(), cursor_visibility)
            .await?
        {
            Some(Item {
                version,
                value: Some(value),
                ..
            }) => {
                let bytes = match value.resident() {
                    Some(bytes) => bytes,
                    None => {
                        let bytes = self
                            .store
                            .worker
                            .run(async move { value.bytes(cursor_visibility.is_none()) })
                            .await?;
                        check_cancel(&cancel)?;
                        active(self.tx.as_ref())?;
                        self.check_readable()?;
                        self.writes(&self.store.state.lock().unwrap())?;
                        bytes
                    }
                };
                Ok(Some((version, self.store.values.read(&bytes)?)))
            }
            _ => Ok(None),
        }
    }

    /// Native ReadMode::Off: retain the read's isolation without loading the value.
    pub async fn contains_key(
        &self,
        key: &K,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> Result<bool> {
        let _guard = self.enter()?;
        Ok(self
            .read_item(key, timeout, cancel, None)
            .await?
            .is_some_and(|row| row.value.is_some()))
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
        let guard = Arc::new(self.enter()?);
        check_cancel(&cancel)?;
        self.store.check_writable()?;
        let lease = &self.lease;
        let item = Item {
            kind,
            version: 0,
            key: self.store.keys.write(&key)?.into(),
            value: value
                .map(|v| {
                    self.store
                        .values
                        .write(&v)
                        .map(|bytes| Value::Memory(bytes.into()))
                })
                .transpose()?,
        };
        let (metadata, redo) = item.encode(lease.id)?;
        self.acquire_key(&key, Mode::Exclusive, timeout, &cancel)
            .await?;
        check_cancel(&cancel)?;
        active(self.tx.as_ref())?;
        self.store.check_writable()?;
        let current = self
            .pending(&key)?
            .or_else(|| {
                self.store
                    .state
                    .lock()
                    .unwrap()
                    .versions
                    .read(&key, i64::MAX)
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

        replicate_operation(timeout, &cancel, || {
            let tx = self.tx.clone();
            let store = self.store.clone();
            let admission = guard.clone();
            let original = self.lease.clone();
            let (key, item, metadata, redo) =
                (key.clone(), item.clone(), metadata.clone(), redo.clone());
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
        .await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::ready;

    fn busy() -> Error {
        Error::new(ErrorKind::ReplicationQueueFull, "queue full")
    }

    #[tokio::test(start_paused = true)]
    async fn replication_timeout_only_follows_a_retriable_failure() {
        for (second, expected) in [
            (Ok(()), None),
            (Err(busy()), Some(ErrorKind::Timeout)),
            (Err(Error::Closed), Some(Error::Closed.kind())),
        ] {
            let mut attempts = [Err(busy()), second].into_iter();
            let started = Instant::now();
            let result =
                replicate_operation(Some(Duration::ZERO), &Cancellation::default(), || {
                    ready(attempts.next().unwrap())
                })
                .await;
            assert_eq!(result.err().map(|error| error.kind()), expected);
            assert_eq!(attempts.len(), 0);
            assert_eq!(started.elapsed(), Duration::from_millis(16));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn expired_admission_skips_backoff_but_cancellation_waits_for_the_timer() {
        let cancel = Cancellation::default();
        let started = Instant::now();
        let result = replicate_operation(Some(Duration::from_millis(5)), &cancel, || async {
            tokio::time::advance(Duration::from_millis(6)).await;
            cancel.cancel();
            Err(busy())
        })
        .await;
        assert!(matches!(result, Err(Error::Timeout)));
        assert_eq!(started.elapsed(), Duration::from_millis(6));

        let cancel = Cancellation::default();
        let started = Instant::now();
        let result = replicate_operation(None, &cancel, || {
            cancel.cancel();
            ready(Err(busy()))
        })
        .await;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::Canceled);
        assert_eq!(started.elapsed(), Duration::from_millis(16));
    }

    #[tokio::test(start_paused = true)]
    async fn replication_backoff_caps_without_retrying_uncertain_admission() {
        let mut attempts = Vec::new();
        let result = replicate_operation(None, &Cancellation::default(), || {
            attempts.push(Instant::now());
            assert!(attempts.len() <= 11);
            ready(Err(if attempts.len() == 11 {
                busy().uncertain()
            } else {
                busy()
            }))
        })
        .await;
        assert!(result.unwrap_err().is_uncertain());
        assert_eq!(
            attempts
                .windows(2)
                .map(|w| (w[1] - w[0]).as_millis())
                .collect::<Vec<_>>(),
            [16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 4096]
        );
    }
}
