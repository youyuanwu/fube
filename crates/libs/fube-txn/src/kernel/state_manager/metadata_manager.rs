// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! MetadataManager.cpp:167-205,547-819,928-1100. One critical section
//! protects name grants, transient rows, hierarchy and delete frontiers.

use super::checkpoint_manager::CheckpointEntry;
use super::provider::{ProviderEntry, ProviderMode, REGISTRY_ID};
use super::StateManager;
use crate::kernel::{
    registry_codec::{ApplyType, Metadata, RegistryOperation},
    status::Status,
};
use crate::{
    Error, IStateProvider2, LockContext, OperationContext, Result, Transaction, TransactionBase,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Notify;

pub(in crate::kernel) struct MetadataManager {
    state: Mutex<State>,
    pub(in crate::kernel) entries: Mutex<BTreeMap<i64, ProviderEntry>>,
    #[cfg(test)]
    pub(super) disposed_lock_pause: Mutex<
        Option<(
            crate::kernel::version::Completion<()>,
            crate::kernel::version::Completion<()>,
        )>,
    >,
}
struct State {
    rows: BTreeMap<i64, Metadata>,
    version: bool,
    seen: BTreeSet<i64>,
    staged: BTreeMap<i64, (Metadata, Arc<dyn IStateProvider2>)>,
    pending: BTreeMap<i64, Pending>,
    locks: BTreeMap<String, Arc<NameLock>>,
    inflight: BTreeMap<i64, BTreeSet<String>>,
    high_water: i64,
}
struct Pending {
    row: Metadata,
    provider: Arc<dyn IStateProvider2>,
    transaction: i64,
}
#[derive(Default)]
pub(super) struct Grants {
    pub(super) writer: Option<(i64, usize)>,
    pub(super) readers: BTreeMap<i64, usize>,
    disposed: bool,
    pub(super) writers: std::collections::VecDeque<u64>,
    pub(super) waiting_readers: BTreeMap<u64, i64>,
    ready_readers: BTreeSet<u64>,
    next_waiter: u64,
}
pub(super) struct NameLock {
    id: i64,
    pub(super) grants: Mutex<Grants>,
    changed: Notify,
}
#[derive(Clone, Copy)]
pub(super) enum LockKind {
    Read,
    Add,
    Remove,
}
pub(super) struct RegistryLock {
    manager: Arc<MetadataManager>,
    name: String,
    lock: Arc<NameLock>,
    transaction: i64,
    kind: LockKind,
    released: std::sync::atomic::AtomicBool,
}
impl OperationContext for RegistryLock {}
impl LockContext for RegistryLock {
    fn is_tracking_context(&self) -> bool {
        false
    }
    fn unlock(&self) -> Result<()> {
        self.manager.release(self, true)
    }
}
pub(super) enum Change {
    Insert(Metadata),
    Delete(RegistryOperation, i64),
}

impl RegistryLock {
    pub(super) fn id(&self) -> i64 {
        self.lock.id
    }

    #[cfg(test)]
    pub(super) fn has_waiting_writer(&self) -> bool {
        !self.lock.grants.lock().unwrap().writers.is_empty()
    }
}

impl MetadataManager {
    pub(in crate::kernel) fn new(
        metadata: Option<Vec<Metadata>>,
        providers: &[(i64, Arc<dyn IStateProvider2>)],
    ) -> Result<Arc<Self>> {
        let metadata = metadata.unwrap_or_else(|| {
            providers
                .iter()
                .map(|(id, p)| Metadata {
                    id: *id,
                    parent: 0,
                    name: p.get_name().into(),
                    type_name: "fube.supplied".into(),
                    create_lsn: 0,
                    delete_lsn: -1,
                    initialization: None,
                    mode: ProviderMode::Active,
                })
                .collect()
        });
        let state = Self::initial_state(metadata, providers)?;
        let mut entries = BTreeMap::new();
        for (id, provider) in providers {
            if *id == 0 || *id == REGISTRY_ID || entries.len() >= 64 || entries.contains_key(id) {
                return Err(Error::InvalidInput("invalid bounded initialized directory"));
            }
            entries.insert(
                *id,
                ProviderEntry {
                    provider: provider.clone(),
                    mode: ProviderMode::Active,
                    deleting_by: None,
                },
            );
        }
        Ok(Arc::new(Self {
            entries: Mutex::new(entries),
            #[cfg(test)]
            disposed_lock_pause: Mutex::new(None),
            state: Mutex::new(state),
        }))
    }

    pub(super) fn restore(&self, metadata: Vec<Metadata>) -> Result<()> {
        let initial = Self::initial_state(metadata, &[])?;
        let mut state = self.state.lock().unwrap();
        if !state.rows.is_empty() || !state.locks.is_empty() {
            return Err(Status::InvalidOperation.error());
        }
        *state = initial;
        Ok(())
    }

    pub(in crate::kernel) fn check_quiescent(&self) -> Result<()> {
        let state = self.state.lock().unwrap();
        if !state.inflight.is_empty() || !state.pending.is_empty() || !state.staged.is_empty() {
            return Err(Status::InvalidOperation.error());
        }
        Ok(())
    }

    pub(super) fn reset_after_close(&self) -> Result<()> {
        let empty = Self::initial_state(Vec::new(), &[])?;
        let providers = {
            let mut state = self.state.lock().unwrap();
            *state = empty;
            std::mem::take(&mut *self.entries.lock().unwrap())
        };
        drop(providers);
        Ok(())
    }

    fn initial_state(
        metadata: Vec<Metadata>,
        providers: &[(i64, Arc<dyn IStateProvider2>)],
    ) -> Result<State> {
        let mut rows = BTreeMap::new();
        for row in metadata {
            row.validate()?;
            StateManager::validate_name(&row.name)?;
            if rows.len() >= 64 || rows.insert(row.id, row).is_some() {
                return Err(Status::InvalidParameter.error());
            }
        }
        for (id, provider) in providers {
            if rows
                .get(id)
                .is_none_or(|row| row.name != provider.get_name())
            {
                return Err(Status::InvalidParameter.error());
            }
        }
        let mut names = BTreeSet::new();
        for row in rows.values() {
            if row.mode == ProviderMode::Active && !names.insert(&row.name) {
                return Err(Status::InvalidParameter.error());
            }
            let mut id = row.parent;
            let mut ancestors = BTreeSet::from([row.id]);
            while id != 0 {
                if !ancestors.insert(id) {
                    return Err(Status::InvalidParameter.error());
                }
                id = rows
                    .get(&id)
                    .ok_or_else(|| Status::InvalidParameter.error())?
                    .parent;
            }
        }
        Ok(State {
            high_water: rows.keys().copied().max().unwrap_or(0).max(0),
            rows,
            version: false,
            seen: BTreeSet::new(),
            staged: BTreeMap::new(),
            pending: BTreeMap::new(),
            locks: BTreeMap::new(),
            inflight: BTreeMap::new(),
        })
    }

    pub(in crate::kernel) fn entry(&self, id: i64) -> Result<ProviderEntry> {
        self.entries
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or_else(|| Status::InvalidParameter.error())
    }

    pub(in crate::kernel) fn set_mode(
        &self,
        id: i64,
        mode: ProviderMode,
        deleting_by: Option<i64>,
    ) {
        let mut entries = self.entries.lock().unwrap();
        let entry = entries.get_mut(&id).expect("registered provider");
        entry.mode = mode;
        entry.deleting_by = deleting_by;
    }

    pub(super) fn rows(&self) -> Vec<Metadata> {
        self.state.lock().unwrap().rows.values().cloned().collect()
    }
    pub(super) fn next_id(&self) -> Result<i64> {
        let now = crate::kernel::identity::native_system_time()?;
        let mut state = self.state.lock().unwrap();
        state.high_water = if now > state.high_water {
            now
        } else {
            state
                .high_water
                .checked_add(1)
                .ok_or_else(|| Status::InsufficientResources.error())?
        };
        Ok(state.high_water)
    }
    fn duplicate() -> Error {
        Error::Remote {
            code: 0x80071bc0u32 as i32 as i64,
            message: "NameAlreadyExists".into(),
        }
    }
    pub(super) fn lookup_metadata(
        &self,
        name: &str,
    ) -> Result<(Metadata, Arc<dyn IStateProvider2>)> {
        // Capture native metadata and its provider together. Delete Apply uses
        // this same rows-before-entries lock order; never look up the name twice.
        let state = self.state.lock().unwrap();
        let row = state
            .rows
            .values()
            .find(|row| row.mode == ProviderMode::Active && row.name == name)
            .cloned()
            .ok_or_else(|| Status::NameDoesNotExist.error())?;
        let provider = self.entry(row.id)?.provider;
        Ok((row, provider))
    }
    pub(super) async fn acquire(
        self: &Arc<Self>,
        name: &str,
        id: i64,
        transaction: i64,
        kind: LockKind,
        timeout: Option<Duration>,
    ) -> Result<Arc<RegistryLock>> {
        loop {
            let lock = {
                let mut state = self.state.lock().unwrap();
                if !state.locks.contains_key(name) && state.locks.len() >= 128 {
                    return Err(Status::InsufficientResources.error());
                }
                let active_id = state
                    .rows
                    .values()
                    .find(|row| row.name == name && row.mode == ProviderMode::Active)
                    .map_or(id, |row| row.id);
                state
                    .locks
                    .entry(name.to_owned())
                    .or_insert_with(|| {
                        Arc::new(NameLock {
                            id: active_id,
                            grants: Mutex::new(Grants::default()),
                            changed: Notify::new(),
                        })
                    })
                    .clone()
            };
            let start = Instant::now();
            let mut upgrade = 0;
            let mut queued = None;
            loop {
                let wake = lock.changed.notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                let granted = {
                    let mut state = self.state.lock().unwrap();
                    let inflight = state
                        .inflight
                        .get(&transaction)
                        .is_some_and(|keys| keys.contains(name));
                    let mut grants = lock.grants.lock().unwrap();
                    if grants.disposed {
                        break;
                    }
                    let reentrant =
                        grants.writer.is_some_and(|(owner, _)| owner == transaction) && inflight;
                    let read = matches!(kind, LockKind::Read);
                    if !read && upgrade == 0 && inflight {
                        if let Some(count) = grants.readers.get_mut(&transaction) {
                            *count -= 1;
                            if *count == 0 {
                                grants.readers.remove(&transaction);
                            }
                            upgrade = 1;
                            state.inflight.remove(&transaction);
                            lock.changed.notify_waiters();
                        }
                    }
                    let granted = if reentrant {
                        grants.writer.as_mut().unwrap().1 += 1;
                        true
                    } else if read
                        && queued.is_some_and(|ticket| grants.ready_readers.remove(&ticket))
                    {
                        true
                    } else if read && grants.writer.is_none() && grants.writers.is_empty() {
                        *grants.readers.entry(transaction).or_default() += 1;
                        true
                    } else if !read
                        && grants.writer.is_none()
                        && grants.readers.is_empty()
                        && (grants.writers.is_empty() || queued == grants.writers.front().copied())
                    {
                        if queued.is_some() {
                            grants.writers.pop_front();
                        }
                        grants.writer = Some((transaction, 1 + upgrade));
                        true
                    } else {
                        if queued.is_none() {
                            let ticket = grants.next_waiter;
                            grants.next_waiter = ticket
                                .checked_add(1)
                                .ok_or_else(|| Status::InsufficientResources.error())?;
                            if read {
                                grants.waiting_readers.insert(ticket, transaction);
                            } else {
                                grants.writers.push_back(ticket);
                            }
                            queued = Some(ticket);
                        }
                        false
                    };
                    if granted {
                        state
                            .inflight
                            .entry(transaction)
                            .or_default()
                            .insert(name.to_owned());
                    }
                    granted
                };
                if !granted {
                    // Native StateManagerLockContext ignores the cancellation token
                    // while awaiting the key lock; each disposed-lock retry resets timeout.
                    if let Some(timeout) = timeout {
                        if tokio::time::timeout(timeout.saturating_sub(start.elapsed()), wake)
                            .await
                            .is_err()
                        {
                            if let Some(ticket) = queued {
                                let mut grants = lock.grants.lock().unwrap();
                                if grants.ready_readers.contains(&ticket) {
                                    continue;
                                }
                                grants.waiting_readers.remove(&ticket);
                                grants.writers.retain(|id| *id != ticket);
                                Self::grant_waiting_readers(&mut grants);
                                lock.changed.notify_waiters();
                            }
                            return Err(Status::Timeout.error());
                        }
                    } else {
                        wake.await;
                    }
                    continue;
                }
                return Ok(Arc::new(RegistryLock {
                    manager: self.clone(),
                    name: name.to_owned(),
                    lock: lock.clone(),
                    transaction,
                    kind,
                    released: std::sync::atomic::AtomicBool::new(false),
                }));
            }
            #[cfg(test)]
            {
                let pause = self.disposed_lock_pause.lock().unwrap().take();
                if let Some((entered, release)) = pause {
                    entered.complete(Ok(()));
                    release.wait().await.as_ref().clone()?;
                }
            }
        }
    }
    pub(super) fn retain_lock(transaction: &Transaction, lock: &Arc<RegistryLock>) -> Result<()> {
        if let Err(error) = transaction.add_lock_context(lock.clone()) {
            lock.manager.release(lock, false)?;
            return Err(error);
        }
        Ok(())
    }
    pub(super) fn release(&self, context: &RegistryLock, cleanup: bool) -> Result<()> {
        use std::sync::atomic::Ordering;
        let mut state = self.state.lock().unwrap();
        if context.released.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut dispose = false;
        if cleanup {
            match context.kind {
                LockKind::Add => {
                    if state
                        .pending
                        .get(&context.lock.id)
                        .is_some_and(|p| p.transaction == context.transaction)
                    {
                        state.pending.remove(&context.lock.id);
                        state.staged.remove(&context.lock.id);
                        dispose = true;
                    } else if !state
                        .rows
                        .values()
                        .any(|r| r.name == context.name && r.mode == ProviderMode::Active)
                        && !state.pending.values().any(|p| p.row.name == context.name)
                    {
                        dispose = true;
                    }
                }
                LockKind::Remove => {
                    let mut entries = self.entries.lock().unwrap();
                    if let Some(entry) = entries.get_mut(&context.lock.id) {
                        if entry.deleting_by == Some(context.transaction) {
                            entry.deleting_by = None;
                        }
                        dispose = entry.mode == ProviderMode::DelayDelete;
                    } else {
                        dispose = true;
                    }
                }
                LockKind::Read => {
                    dispose =
                        !state.rows.values().any(|row| {
                            row.name == context.name && row.mode == ProviderMode::Active
                        }) && !state
                            .pending
                            .values()
                            .any(|pending| pending.row.name == context.name);
                }
            }
        }
        let mut grants = context.lock.grants.lock().unwrap();
        if grants.disposed {
            context.released.store(true, Ordering::Release);
            return Ok(());
        }
        if let Some((owner, count)) = grants.writer.as_mut() {
            if *owner == context.transaction {
                *count -= 1;
                if *count == 0 {
                    grants.writer = None;
                    state.inflight.remove(&context.transaction);
                }
            }
        } else if let Some(count) = grants.readers.get_mut(&context.transaction) {
            *count -= 1;
            if *count == 0 {
                grants.readers.remove(&context.transaction);
            }
            state.inflight.remove(&context.transaction);
        }
        if dispose {
            grants.disposed = true;
            if state
                .locks
                .get(&context.name)
                .is_some_and(|l| Arc::ptr_eq(l, &context.lock))
            {
                state.locks.remove(&context.name);
            }
        } else {
            Self::grant_waiting_readers(&mut grants);
        }
        context.released.store(true, Ordering::Release);
        drop(grants);
        drop(state);
        context.lock.changed.notify_waiters();
        Ok(())
    }
    fn grant_waiting_readers(grants: &mut Grants) {
        if grants.writer.is_none() && grants.writers.is_empty() {
            for (ticket, transaction) in std::mem::take(&mut grants.waiting_readers) {
                *grants.readers.entry(transaction).or_default() += 1;
                grants.ready_readers.insert(ticket);
            }
        }
    }

    pub(super) fn add_pending(
        &self,
        row: Metadata,
        provider: Arc<dyn IStateProvider2>,
        transaction: i64,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state
            .rows
            .values()
            .any(|m| m.mode == ProviderMode::Active && m.name == row.name)
            || state.pending.values().any(|p| p.row.name == row.name)
        {
            return Err(Self::duplicate());
        }
        if state.rows.len() + state.pending.len() >= 64 {
            return Err(Status::InsufficientResources.error());
        }
        state.pending.insert(
            row.id,
            Pending {
                row,
                provider,
                transaction,
            },
        );
        Ok(())
    }
    pub(super) fn staged_children(&self, parent: i64) -> Vec<Arc<dyn IStateProvider2>> {
        self.state
            .lock()
            .unwrap()
            .staged
            .values()
            .filter(|(row, _)| row.parent == parent)
            .map(|(_, provider)| provider.clone())
            .collect()
    }
    pub(super) fn stage(
        &self,
        row: Metadata,
        provider: Arc<dyn IStateProvider2>,
    ) -> Result<Vec<(Metadata, Arc<dyn IStateProvider2>)>> {
        fn visit(
            id: i64,
            staged: &BTreeMap<i64, (Metadata, Arc<dyn IStateProvider2>)>,
            path: &mut Vec<i64>,
            out: &mut Vec<(Metadata, Arc<dyn IStateProvider2>)>,
        ) -> Result<()> {
            if path.contains(&id) || path.len() >= 64 {
                return Err(Status::InvalidParameter.error());
            }
            let item = staged
                .get(&id)
                .ok_or_else(|| Status::InvalidParameter.error())?
                .clone();
            path.push(id);
            out.push(item);
            for (child, (metadata, _)) in staged {
                if metadata.parent == id {
                    visit(*child, staged, path, out)?;
                }
            }
            path.pop();
            Ok(())
        }
        let mut state = self.state.lock().unwrap();
        if state.staged.contains_key(&row.id) {
            return Err(Status::InvalidOperation.error());
        }
        let root = row.id;
        let child = row.parent != 0;
        state.staged.insert(root, (row, provider));
        if child {
            return Ok(Vec::new());
        }
        let mut result = Vec::new();
        visit(root, &state.staged, &mut Vec::new(), &mut result)?;
        for (row, _) in &result {
            state.staged.remove(&row.id);
        }
        Ok(result)
    }
    pub(super) fn publish_provider(&self, row: Metadata) {
        let mut state = self.state.lock().unwrap();
        state.pending.remove(&row.id);
        state.rows.insert(row.id, row);
    }

    pub(super) fn observe_id(&self, id: i64) {
        let mut state = self.state.lock().unwrap();
        state.high_water = state.high_water.max(id);
    }
    pub(super) fn restore_row(&self, row: &Metadata) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let retained = state
            .rows
            .get_mut(&row.id)
            .ok_or_else(|| Status::InvalidParameter.error())?;
        // Reuse the open object, not lifecycle LSNs from the displaced history.
        retained.mode = row.mode;
        retained.create_lsn = row.create_lsn;
        retained.delete_lsn = row.delete_lsn;
        Ok(())
    }
    pub(super) fn obsolete(&self, safe: i64) -> Vec<i64> {
        self.state
            .lock()
            .unwrap()
            .rows
            .values()
            .filter(|row| match row.mode {
                ProviderMode::DelayDelete => row.delete_lsn < safe,
                ProviderMode::Stale => {
                    (if row.delete_lsn == -1 {
                        row.create_lsn
                    } else {
                        row.delete_lsn
                    }) < safe
                }
                ProviderMode::Active => false,
            })
            .map(|row| row.id)
            .collect()
    }
    pub(super) fn retire(&self, id: i64) {
        self.state.lock().unwrap().rows.remove(&id);
    }
    pub(super) fn checkpoint_entries(&self) -> Result<Vec<CheckpointEntry>> {
        let state = self.state.lock().unwrap();
        self.entries
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, entry)| entry.mode != ProviderMode::Stale)
            .map(|(id, entry)| {
                let mut row = state
                    .rows
                    .get(id)
                    .cloned()
                    .ok_or_else(|| Status::InvalidParameter.error())?;
                row.mode = entry.mode;
                Ok((row, entry.provider.clone()))
            })
            .collect()
    }
    pub(super) fn begin_copy(&self) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if !s.inflight.is_empty() || !s.pending.is_empty() || !s.staged.is_empty() {
            return Err(Status::InvalidOperation.error());
        }
        // StateManager.cpp:3592 reinitializes name locks. The same URI may
        // belong to a different provider ID in the incoming checkpoint.
        s.locks.clear();
        s.version = false;
        s.seen.clear();
        for row in s.rows.values_mut() {
            row.mode = ProviderMode::Stale;
        }
        Ok(())
    }
    pub(super) fn accept_version(&self) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if s.version {
            return Err(Status::InvalidOperation.error());
        }
        s.version = true;
        Ok(())
    }
    pub(super) fn accept_rows(&self, rows: &[Metadata]) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if !s.version {
            return Err(Status::InvalidOperation.error());
        }
        let mut seen = s.seen.clone();
        for row in rows {
            row.validate()?;
            StateManager::validate_name(&row.name)?;
            if !seen.insert(row.id) {
                return Err(Status::InvalidOperation.error());
            }
            if let Some(existing) = s.rows.get(&row.id) {
                if existing.name != row.name
                    || existing.type_name != row.type_name
                    || existing.parent != row.parent
                    || existing.initialization != row.initialization
                {
                    return Err(Status::InvalidParameter.error());
                }
            }
        }
        if seen.len() > 64 {
            return Err(Status::InsufficientResources.error());
        }
        s.seen = seen;
        Ok(())
    }
    pub(super) fn has_staged(&self) -> bool {
        !self.state.lock().unwrap().staged.is_empty()
    }
    pub(super) fn has_staged_for(&self, transaction: i64) -> bool {
        let state = self.state.lock().unwrap();
        state.inflight.get(&transaction).is_some_and(|names| {
            state
                .staged
                .values()
                .any(|(row, _)| names.contains(&row.name))
        })
    }
    pub(super) fn check_recovery_insert(&self, row: &Metadata) -> Result<()> {
        let state = self.state.lock().unwrap();
        if state.rows.len() + state.staged.len() >= 64 {
            return Err(Status::InsufficientResources.error());
        }
        if state.rows.contains_key(&row.id)
            || state.staged.values().any(|(r, _)| r.name == row.name)
        {
            return Err(Status::InvalidParameter.error());
        }
        Ok(())
    }
    pub(super) fn validate_insert(&self, insert: &Metadata) -> Result<()> {
        let state = self.state.lock().unwrap();
        if !state
            .rows
            .get(&insert.id)
            .is_some_and(|row| row.name == insert.name)
            && !state
                .pending
                .get(&insert.id)
                .is_some_and(|p| p.row.name == insert.name)
        {
            return Err(Status::InvalidParameter.error());
        }
        Ok(())
    }
    // StateManager.cpp:2092-2152,2296-2360. A copied row may identify the
    // operation by its constituent LSN or by the transaction's commit LSN.
    pub(super) fn replayed(&self, change: &Change, commit: i64) -> Result<bool> {
        let state = self.state.lock().unwrap();
        match change {
            Change::Insert(row) => {
                if let Some(existing) = state.rows.get(&row.id) {
                    if existing.mode == ProviderMode::DelayDelete {
                        return Ok(true);
                    }
                    if existing.name != row.name {
                        return Err(Status::InvalidParameter.error());
                    }
                }
                let active = state
                    .rows
                    .values()
                    .find(|r| r.name == row.name && r.mode == ProviderMode::Active);
                match active {
                    Some(r)
                        if r.id == row.id
                            && (r.create_lsn == row.create_lsn || r.create_lsn == commit) =>
                    {
                        Ok(true)
                    }
                    Some(_) => Err(Status::InvalidParameter.error()),
                    None => Ok(false),
                }
            }
            Change::Delete(op, lsn) => {
                let row = state
                    .rows
                    .get(&op.id)
                    .filter(|row| row.name == op.name)
                    .ok_or_else(|| Status::InvalidParameter.error())?;
                match row.mode {
                    ProviderMode::DelayDelete
                        if row.delete_lsn == *lsn || row.delete_lsn == commit =>
                    {
                        Ok(true)
                    }
                    ProviderMode::Active => Ok(false),
                    _ => Err(Status::InvalidParameter.error()),
                }
            }
        }
    }

    pub(super) fn soft_delete(&self, op: &RegistryOperation, lsn: i64) -> Result<i64> {
        let mut state = self.state.lock().unwrap();
        let row = state
            .rows
            .get_mut(&op.id)
            .filter(|row| row.name == op.name && row.mode == ProviderMode::Active)
            .ok_or_else(|| Status::InvalidParameter.error())?;
        row.mode = ProviderMode::DelayDelete;
        row.delete_lsn = lsn;
        self.set_mode(op.id, ProviderMode::DelayDelete, None);
        Ok(row.parent)
    }

    // StateManager.cpp:1957-2042. Undoing a delete restores the same instance,
    // not the empty state installed when redoing an insert over a stale row.
    pub(super) fn undo(
        &self,
        op: &RegistryOperation,
        lsn: i64,
        commit: i64,
    ) -> Result<(i64, Arc<dyn IStateProvider2>)> {
        let mut state = self.state.lock().unwrap();
        if state
            .rows
            .values()
            .any(|row| row.mode == ProviderMode::Active && row.name == op.name && row.id != op.id)
        {
            return Err(Status::InvalidParameter.error());
        }
        let row = state
            .rows
            .get_mut(&op.id)
            .filter(|row| row.name == op.name)
            .ok_or_else(|| Status::InvalidParameter.error())?;
        let entry = self.entry(op.id)?;
        if entry.mode != row.mode {
            return Err(Status::InvalidOperation.error());
        }
        match op.kind {
            ApplyType::Insert
                if row.mode == ProviderMode::Active && [lsn, commit].contains(&row.create_lsn) =>
            {
                row.mode = ProviderMode::Stale;
            }
            ApplyType::Delete
                if row.mode == ProviderMode::DelayDelete
                    && [lsn, commit].contains(&row.delete_lsn) =>
            {
                row.mode = ProviderMode::Active;
                row.delete_lsn = -1;
            }
            _ => return Err(Status::InvalidParameter.error()),
        };
        self.set_mode(op.id, row.mode, None);
        Ok((row.parent, entry.provider))
    }

    pub(super) fn pending_provider(
        &self,
        row: &Metadata,
        transaction: i64,
    ) -> Result<Option<Arc<dyn IStateProvider2>>> {
        Ok({
            let mut state = self.state.lock().unwrap();
            if let Some(pending) = state.pending.get_mut(&row.id) {
                if pending.transaction != transaction
                    || pending.row.name != row.name
                    || pending.row.type_name != row.type_name
                    || pending.row.parent != row.parent
                {
                    return Err(Status::InvalidParameter.error());
                }
                pending.row.create_lsn = row.create_lsn;
                Some(pending.provider.clone())
            } else if state.rows.contains_key(&row.id) {
                None
            } else {
                return Err(Status::InvalidParameter.error());
            }
        })
    }
    pub(super) fn resurrect(&self, row: &Metadata) -> Result<Option<Arc<dyn IStateProvider2>>> {
        let id = row.id;
        Ok({
            let mut state = self.state.lock().unwrap();
            if let Some(existing) = state.rows.get_mut(&id) {
                if existing.mode != ProviderMode::Stale || existing.name != row.name {
                    return Err(Status::InvalidParameter.error());
                }
                let provider = self.entry(id)?.provider;
                existing.mode = ProviderMode::Active;
                existing.create_lsn = row.create_lsn;
                existing.delete_lsn = -1;
                self.set_mode(id, ProviderMode::Active, None);
                Some(provider)
            } else {
                None
            }
        })
    }

    #[cfg(test)]
    pub(super) fn pending_ids(&self) -> BTreeSet<i64> {
        self.state.lock().unwrap().pending.keys().copied().collect()
    }
    #[cfg(test)]
    pub(super) fn locks(&self) -> BTreeMap<String, Arc<NameLock>> {
        self.state.lock().unwrap().locks.clone()
    }
}
