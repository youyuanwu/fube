// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF utilities/LockManager.cpp:239-339,384-417,695-753,1127-1260.
//! V2 bounds the owner set, so each serial transaction needs at most one
//! waiter. Ordering matching waiters avoids a queue allocation per stored key.

use super::{check_cancel, Lease};
use crate::{State, Store};
use fube_txn::{Cancellation, Error, Result};
use std::{sync::Weak, time::Duration};
use tokio::time::Instant;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Mode {
    Shared,
    Update,
    Exclusive,
}

pub(super) struct Grant {
    // LocateLockClient finds the first grant for duplicate requests.
    // Compatibility, however, uses the maximum of all retained modes.
    first: Mode,
    strongest: Mode,
}

pub(super) struct Pending<K> {
    // None identifies an exclusive store-wide PrepareForRemove request.
    key: Option<K>,
    upgrade: bool,
    ticket: u64,
}

impl<K> Pending<K> {
    fn priority(&self) -> (bool, u64) {
        (!self.upgrade, self.ticket)
    }
}

impl<K, V> State<K, V> {
    pub(crate) fn prime_held(&self) -> bool {
        self.maintenance_readers != 0 || self.sessions.values().any(|s| s.prime.is_some())
    }

    fn prime_writer_waiting_or_held(&self) -> bool {
        self.sessions.values().any(|s| {
            s.prime == Some(Mode::Exclusive) || s.pending.as_ref().is_some_and(|p| p.key.is_none())
        })
    }
}

// Checkpoint and consolidation hold shared grants without a V2 transaction.
pub(crate) struct MaintenanceRead<K, V>(Weak<Store<K, V>>);

impl<K, V> Drop for MaintenanceRead<K, V> {
    fn drop(&mut self) {
        if let Some(store) = self.0.upgrade() {
            store.state.lock().unwrap().maintenance_readers -= 1;
            store.changed.notify_waiters();
        }
    }
}

impl<K, V> Store<K, V> {
    pub(crate) async fn maintenance_read(
        &self,
        timeout: Duration,
        cancel: &Cancellation,
    ) -> Result<MaintenanceRead<K, V>> {
        let deadline = Instant::now() + timeout;
        loop {
            let changed = self.changed.notified();
            check_cancel(cancel)?;
            {
                let mut state = self.state.lock().unwrap();
                if !state.ready() {
                    return Err(Error::Closed);
                }
                if !state.prime_writer_waiting_or_held() {
                    state.maintenance_readers += 1;
                    return Ok(MaintenanceRead(self.this.clone()));
                }
            }
            tokio::select! {
                _ = cancel.cancelled() => check_cancel(cancel)?,
                result = tokio::time::timeout_at(deadline, changed) => result.map_err(|_| Error::Timeout)?,
            }
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
        }
    }
}

impl<K: Ord + Clone, V> State<K, V> {
    fn try_lock(
        &mut self,
        lease: &Lease<K, V>,
        key: Option<&K>,
        mode: Mode,
        until: Option<Instant>,
    ) -> Result<bool> {
        let id = lease.id;
        let current = self.sessions.get(&id).ok_or(Error::Closed)?;
        if !self.ready()
            || !std::ptr::eq(current.lease.as_ref(), lease)
            || current.prime == Some(Mode::Exclusive)
        {
            return Err(Error::Closed);
        }
        if key.is_none() && mode == Mode::Shared {
            if current.prime.is_none() && self.prime_writer_waiting_or_held() {
                return Ok(false);
            }
            self.sessions.get_mut(&id).unwrap().prime = Some(Mode::Shared);
            return Ok(true);
        }
        let first = self
            .sessions
            .values()
            .filter_map(|s| s.pending.as_ref())
            .filter(|p| p.key.as_ref() == key)
            .map(Pending::priority)
            .min();
        let turn = first.is_none() || current.pending.as_ref().map(Pending::priority) == first;

        // Unlike per-key conversions, the native prime lock is an ownerless
        // reader/writer lock. Removal must drain even its own earlier read.
        let Some(key) = key else {
            if !turn || self.prime_held() {
                return self.enqueue(id, None, false, until);
            }
            self.sessions.get_mut(&id).unwrap().prime = Some(Mode::Exclusive);
            return Ok(true);
        };

        debug_assert!(current.prime == Some(Mode::Shared));
        let own = current.locks.get(key);
        let other = self
            .sessions
            .iter()
            .filter(|(owner, _)| **owner != id)
            .filter_map(|(_, session)| session.locks.get(key).map(|g| g.strongest))
            .max();
        let granted = other.max(own.map(|g| g.strongest));
        // Directional: Update can join existing Shared owners, but blocks
        // subsequent readers as well as competing updaters.
        let compatible =
            granted.is_none() || (granted == Some(Mode::Shared) && mode != Mode::Exclusive);
        let owner_grant = own.is_some_and(|g| g.first == mode || other.is_none() || compatible);
        if (current.pending.is_none() && owner_grant) || (turn && (compatible || other.is_none())) {
            let locks = &mut self.sessions.get_mut(&id).unwrap().locks;
            locks
                .entry(key.clone())
                .and_modify(|g| g.strongest = g.strongest.max(mode))
                .or_insert(Grant {
                    first: mode,
                    strongest: mode,
                });
            return Ok(true);
        }
        self.enqueue(id, Some(key), own.is_some(), until)
    }

    fn enqueue(
        &mut self,
        id: i64,
        key: Option<&K>,
        upgrade: bool,
        until: Option<Instant>,
    ) -> Result<bool> {
        if self.sessions[&id].pending.is_none() {
            if until.is_some_and(|end| Instant::now() >= end) {
                return Err(Error::Timeout);
            }
            self.next_ticket = self
                .next_ticket
                .checked_add(1)
                .ok_or(Error::ResourceLimit("TStore lock tickets"))?;
            self.sessions.get_mut(&id).unwrap().pending = Some(Pending {
                key: key.cloned(),
                upgrade,
                ticket: self.next_ticket,
            });
        }
        Ok(false)
    }
}

// A canceled or dropped future must not leave a queue head behind. The
// original grant survives a failed upgrade until transaction Unlock.
struct Waiter<'a, K, V> {
    store: &'a Store<K, V>,
    lease: &'a Lease<K, V>,
}

impl<K, V> Drop for Waiter<'_, K, V> {
    fn drop(&mut self) {
        let mut state = self.store.state.lock().unwrap();
        if let Some(session) = state.sessions.get_mut(&self.lease.id) {
            if std::ptr::eq(session.lease.as_ref(), self.lease) && session.pending.take().is_some()
            {
                drop(state);
                self.store.changed.notify_waiters();
            }
        }
    }
}

impl<K: Ord + Clone, V> Store<K, V> {
    pub(super) async fn acquire(
        &self,
        lease: &Lease<K, V>,
        key: Option<&K>,
        mode: Mode,
        until: Option<Instant>,
        cancel: &Cancellation,
    ) -> Result<()> {
        let mut waiter = None;
        loop {
            let changed = self.changed.notified();
            check_cancel(cancel)?;
            if waiter.is_some() && until.is_some_and(|end| Instant::now() >= end) {
                return Err(Error::Timeout);
            }
            if self
                .state
                .lock()
                .unwrap()
                .try_lock(lease, key, mode, until)?
            {
                return Ok(());
            }
            waiter.get_or_insert_with(|| Waiter { store: self, lease });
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
}
