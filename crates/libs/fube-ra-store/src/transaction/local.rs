use super::*;
use crate::{
    api::{RECORD_OVERHEAD, REQUEST_OVERHEAD},
    supervisor::lock,
    ErrorKind, Identity, Lifecycle, Settings,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    path::{Path, PathBuf},
    sync::{mpsc, Arc, Condvar, Mutex},
    thread::JoinHandle,
    time::Instant,
};
use tokio::sync::watch;

#[derive(Clone, Default)]
pub(super) struct Snapshot {
    pub revision: u64,
    pub rows: BTreeMap<RecordId, Row>,
    pub bytes: usize,
    pub live_bytes: usize,
    pub live_count: usize,
}

#[derive(Clone)]
pub(super) struct Row {
    pub sequence: u64,
    pub value: Option<Vec<u8>>,
}

pub(super) fn row_bytes(key: &RecordId, value: Option<&[u8]>) -> usize {
    RECORD_OVERHEAD + key.record_type.len() + key.id.len() + value.map_or(0, <[u8]>::len)
}

pub(super) struct Write {
    pub value: Option<Vec<u8>>,
    charge: usize,
}

struct Lease {
    base: u64,
    bytes: usize,
    deadline: Instant,
}

struct Pending {
    base: u64,
    bytes: usize,
    deadline: Instant,
    status: watch::Sender<CommitStatus>,
}

struct State {
    lifecycle: Lifecycle,
    snapshot: Arc<Snapshot>,
    next_id: u64,
    bytes: usize,
    leases: BTreeMap<u64, Lease>,
    pending: BTreeMap<u64, Pending>,
    report: CloseReport,
    finished: bool,
}

pub(super) struct Shared {
    state: Mutex<State>,
    wake: Condvar,
    boot: watch::Sender<Option<Result<()>>>,
    done: watch::Sender<Option<Result<CloseReport>>>,
    join: Mutex<Option<JoinHandle<()>>>,
    joined: watch::Sender<Option<Result<()>>>,
    joining: Mutex<bool>,
    pub resource: Mutex<Option<File>>,
    #[cfg(test)]
    pub hooks: Arc<crate::tests::Hooks>,
}

enum Command {
    Commit {
        id: u64,
        writes: BTreeMap<RecordId, Write>,
    },
    Wake,
}

struct Client {
    shared: Arc<Shared>,
    sender: mpsc::SyncSender<Command>,
    settings: Settings,
}

impl Client {
    fn request_close(&self) {
        let mut state = lock(&self.shared.state);
        if matches!(state.lifecycle, Lifecycle::Starting | Lifecycle::Open) {
            state.lifecycle = Lifecycle::Closing;
        }
        let released = state
            .leases
            .values()
            .map(|lease| lease.bytes)
            .sum::<usize>();
        state.leases.clear();
        state.bytes -= released;
        self.shared.wake.notify_all();
        drop(state);
        let _ = self.sender.try_send(Command::Wake);
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.request_close();
    }
}

/// Bounded local snapshot-isolation provider, separate from the RA P1 store.
///
/// Clones share admission and ownership. Memory and SQLite use identical MVCC
/// checks; SQLite adds atomic durable persistence, not a second transaction model.
#[derive(Clone)]
pub struct Store {
    client: Arc<Client>,
}

pub(super) struct DiskConfig {
    pub path: PathBuf,
    pub identity: Identity,
    pub create: bool,
}

fn unavailable(lifecycle: Lifecycle) -> Error {
    if lifecycle == Lifecycle::Fenced {
        Error::new(ErrorKind::Fenced, "transactional store fenced")
    } else {
        Error::new(ErrorKind::Closed, "transactional store admission closed")
    }
}

impl Store {
    pub async fn memory(settings: Settings) -> Result<Self> {
        Self::start(
            None,
            settings,
            #[cfg(test)]
            Arc::default(),
        )
        .await
    }

    pub async fn create_new(
        path: impl AsRef<Path>,
        identity: Identity,
        settings: Settings,
    ) -> Result<Self> {
        Self::start(
            Some(DiskConfig {
                path: path.as_ref().to_owned(),
                identity,
                create: true,
            }),
            settings,
            #[cfg(test)]
            Arc::default(),
        )
        .await
    }

    pub async fn open_existing(
        path: impl AsRef<Path>,
        identity: Identity,
        settings: Settings,
    ) -> Result<Self> {
        Self::start(
            Some(DiskConfig {
                path: path.as_ref().to_owned(),
                identity,
                create: false,
            }),
            settings,
            #[cfg(test)]
            Arc::default(),
        )
        .await
    }

    pub(super) async fn start(
        disk: Option<DiskConfig>,
        settings: Settings,
        #[cfg(test)] hooks: Arc<crate::tests::Hooks>,
    ) -> Result<Self> {
        settings.validate()?;
        if let Some(config) = &disk {
            config.identity.validate()?;
        }
        let (sender, receiver) = mpsc::sync_channel(settings.max_outstanding);
        let (boot, _) = watch::channel(None);
        let (done, _) = watch::channel(None);
        let (joined, _) = watch::channel(None);
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                lifecycle: Lifecycle::Starting,
                snapshot: Arc::default(),
                next_id: 1,
                bytes: 0,
                leases: BTreeMap::new(),
                pending: BTreeMap::new(),
                report: CloseReport::default(),
                finished: false,
            }),
            wake: Condvar::new(),
            boot,
            done,
            join: Mutex::new(None),
            joined,
            joining: Mutex::new(false),
            resource: Mutex::new(None),
            #[cfg(test)]
            hooks,
        });
        let store = Self {
            client: Arc::new(Client {
                shared: shared.clone(),
                sender,
                settings: settings.clone(),
            }),
        };
        let owner = shared.clone();
        let join = std::thread::Builder::new()
            .name("transaction-store".into())
            .spawn(move || {
                let timer_owner = owner.clone();
                let timer = std::thread::Builder::new()
                    .name("transaction-store-timer".into())
                    .spawn(move || monitor(&timer_owner));
                let result = match timer {
                    Ok(timer) => {
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            run(&owner, receiver, disk, &settings)
                        }))
                        .unwrap_or_else(|_| {
                            Err(Error::new(
                                ErrorKind::Unknown,
                                "transaction worker panicked; ownership quarantined",
                            ))
                        });
                        lock(&owner.state).finished = true;
                        owner.wake.notify_all();
                        match timer.join() {
                            Ok(()) => result,
                            Err(_) => {
                                Err(Error::new(ErrorKind::Unknown, "transaction monitor lost"))
                            }
                        }
                    }
                    Err(error) => Err(Error::new(ErrorKind::Io, error.to_string())),
                };
                if let Err(error) = &result {
                    let mut state = lock(&owner.state);
                    state.lifecycle = Lifecycle::Fenced;
                    state.finished = true;
                    for pending in state.pending.values() {
                        pending
                            .status
                            .send_replace(CommitStatus::Unknown(error.clone()));
                    }
                    owner.boot.send_replace(Some(Err(error.clone())));
                }
                owner.done.send_replace(Some(result));
                if lock(&owner.resource).is_some() || !lock(&owner.state).pending.is_empty() {
                    // Neither a lost worker nor uncertain COMMIT proves the lease is free.
                    std::mem::forget(owner);
                }
            })
            .map_err(|error| Error::new(ErrorKind::Io, error.to_string()))?;
        *lock(&shared.join) = Some(join);
        let mut boot = shared.boot.subscribe();
        tokio::time::timeout(store.client.settings.bootstrap_timeout, async {
            loop {
                if let Some(result) = boot.borrow().clone() {
                    return result;
                }
                boot.changed().await.map_err(|_| {
                    Error::new(ErrorKind::Unknown, "transaction bootstrap observer lost")
                })?;
            }
        })
        .await
        .map_err(|_| Error::new(ErrorKind::Unknown, "transaction bootstrap still owned"))??;
        Ok(store)
    }

    pub async fn create_transaction(&self) -> Result<Box<dyn Transaction>> {
        let mut state = lock(&self.client.shared.state);
        if state.lifecycle != Lifecycle::Open {
            return Err(unavailable(state.lifecycle));
        }
        let bytes = REQUEST_OVERHEAD + state.snapshot.bytes;
        if state.leases.len() + state.pending.len() >= self.client.settings.max_outstanding
            || bytes
                > self
                    .client
                    .settings
                    .max_queued_bytes
                    .saturating_sub(state.bytes)
        {
            return Err(Error::new(
                ErrorKind::Capacity,
                "transaction snapshot/count budget",
            ));
        }
        let id = state.next_id;
        state.next_id = id
            .checked_add(1)
            .ok_or_else(|| Error::new(ErrorKind::Capacity, "transaction identities exhausted"))?;
        let snapshot = state.snapshot.clone();
        state.leases.insert(
            id,
            Lease {
                base: snapshot.revision,
                bytes,
                deadline: Instant::now() + self.client.settings.operation_timeout,
            },
        );
        state.bytes += bytes;
        self.client.shared.wake.notify_all();
        Ok(Box::new(LocalTransaction {
            client: self.client.clone(),
            id: Some(id),
            view_bytes: snapshot.live_bytes,
            view_count: snapshot.live_count,
            snapshot,
            writes: BTreeMap::new(),
            failure: None,
        }))
    }

    pub fn stats(&self) -> Stats {
        let state = lock(&self.client.shared.state);
        Stats {
            lifecycle: state.lifecycle,
            outstanding: state.leases.len() + state.pending.len(),
            queued_bytes: state.bytes,
        }
    }

    pub async fn close(&self) -> Result<CloseReport> {
        self.client.request_close();
        let shared = &self.client.shared;
        let mut done = shared.done.subscribe();
        tokio::time::timeout(self.client.settings.close_timeout, async {
            let result = loop {
                if let Some(result) = done.borrow().clone() {
                    break result;
                }
                done.changed().await.map_err(|_| {
                    Error::new(ErrorKind::Unknown, "transaction close observer lost")
                })?;
            };
            let mut joined = shared.joined.subscribe();
            {
                let mut joining = lock(&shared.joining);
                if !*joining {
                    if let Some(join) = lock(&shared.join).take() {
                        *joining = true;
                        let owner = shared.clone();
                        tokio::task::spawn_blocking(move || {
                            owner.joined.send_replace(Some(join.join().map_err(|_| {
                                Error::new(ErrorKind::Unknown, "transaction worker join failed")
                            })));
                        });
                    }
                }
            }
            loop {
                if let Some(joined) = joined.borrow().clone() {
                    joined?;
                    break;
                }
                joined.changed().await.map_err(|_| {
                    Error::new(ErrorKind::Unknown, "transaction join observer lost")
                })?;
            }
            result
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorKind::Unknown,
                "transaction close pending; worker remains owned",
            )
        })?
    }

    #[cfg(test)]
    pub(super) fn shared(&self) -> &Arc<Shared> {
        &self.client.shared
    }
}

impl TransactionalStore for Store {
    fn create_transaction(&self) -> StoreFuture<'_, Box<dyn Transaction>> {
        Box::pin(self.create_transaction())
    }
    fn stats(&self) -> Stats {
        self.stats()
    }
    fn close(&self) -> StoreFuture<'_, CloseReport> {
        Box::pin(self.close())
    }
}

struct LocalTransaction {
    client: Arc<Client>,
    id: Option<u64>,
    snapshot: Arc<Snapshot>,
    writes: BTreeMap<RecordId, Write>,
    view_bytes: usize,
    view_count: usize,
    failure: Option<Error>,
}

impl LocalTransaction {
    fn check(&self) -> Result<()> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let mut state = lock(&self.client.shared.state);
        if state.lifecycle != Lifecycle::Open {
            return Err(unavailable(state.lifecycle));
        }
        let id = self
            .id
            .ok_or_else(|| Error::new(ErrorKind::Closed, "transaction consumed"))?;
        if let Some(lease) = state.leases.get(&id) {
            if Instant::now() < lease.deadline {
                return Ok(());
            }
            let lease = state.leases.remove(&id).unwrap();
            state.bytes -= lease.bytes;
        }
        Err(Error::new(
            ErrorKind::NotExecuted,
            "transaction expired or retired",
        ))
    }

    fn value(&self, key: &RecordId) -> Option<&Vec<u8>> {
        if let Some(write) = self.writes.get(key) {
            write.value.as_ref()
        } else {
            self.snapshot
                .rows
                .get(key)
                .and_then(|row| row.value.as_ref())
        }
    }

    fn stage(&mut self, request: crate::Request, check: VersionCheck) -> Result<()> {
        self.check()?;
        let charge = request.charge(&self.client.settings)?;
        let key = request.key().unwrap();
        match (&request, self.value(key)) {
            (crate::Request::Insert(_), Some(_)) => {
                return Err(Error::new(ErrorKind::Conflict, "record already exists"))
            }
            (crate::Request::Update(_) | crate::Request::Delete(_), None) => {
                return Err(Error::new(ErrorKind::NotFound, "record not found"))
            }
            _ => {}
        }
        if let VersionCheck::Exact(expected) = check {
            if self
                .snapshot
                .rows
                .get(key)
                .filter(|row| row.value.is_some())
                .map(|row| row.sequence)
                != Some(expected.get())
            {
                return Err(Error::new(ErrorKind::Conflict, "record revision mismatch"));
            }
        }
        let value = match &request {
            crate::Request::Insert(record) | crate::Request::Update(record) => {
                Some(record.value.as_slice())
            }
            _ => None,
        };
        let old = self.value(key);
        let old_bytes = old.map_or(0, |value| row_bytes(key, Some(value)));
        let new_bytes = value.map_or(0, |value| row_bytes(key, Some(value)));
        let view_bytes = self.view_bytes - old_bytes + new_bytes;
        let view_count =
            self.view_count - usize::from(old.is_some()) + usize::from(value.is_some());
        if view_bytes > self.client.settings.max_stored_bytes
            || view_count > self.client.settings.max_records
        {
            return Err(Error::new(ErrorKind::Capacity, "transaction record budget"));
        }
        let previous = self.writes.get(key).map_or(0, |write| write.charge);
        let mut state = lock(&self.client.shared.state);
        if state.lifecycle != Lifecycle::Open {
            return Err(unavailable(state.lifecycle));
        }
        let lease = state
            .leases
            .get(&self.id.unwrap())
            .ok_or_else(|| Error::new(ErrorKind::NotExecuted, "transaction retired"))?;
        if charge
            > self
                .client
                .settings
                .max_queued_bytes
                .saturating_sub(state.bytes - previous)
        {
            return Err(Error::new(
                ErrorKind::Capacity,
                "retained transaction byte budget",
            ));
        }
        let bytes = lease.bytes - previous + charge;
        state.leases.get_mut(&self.id.unwrap()).unwrap().bytes = bytes;
        state.bytes = state.bytes - previous + charge;
        self.writes.insert(
            RecordId::new(key.record_type.as_str(), key.id.as_str()),
            Write {
                value: value.map(<[u8]>::to_vec),
                charge,
            },
        );
        self.view_bytes = view_bytes;
        self.view_count = view_count;
        Ok(())
    }

    fn mutate(&mut self, request: crate::Request, check: VersionCheck) -> Result<()> {
        let result = self.stage(request, check);
        if let Err(error) = &result {
            self.failure.get_or_insert_with(|| error.clone());
        }
        result
    }

    fn retire(&mut self) {
        if let Some(id) = self.id.take() {
            let mut state = lock(&self.client.shared.state);
            if let Some(lease) = state.leases.remove(&id) {
                state.bytes -= lease.bytes;
            }
            self.client.shared.wake.notify_all();
        }
    }
}

impl Drop for LocalTransaction {
    fn drop(&mut self) {
        self.retire();
    }
}

impl Transaction for LocalTransaction {
    fn read_exact(&mut self, key: RecordId) -> StoreFuture<'_, VersionedRecord> {
        Box::pin(async move {
            self.check()?;
            crate::Request::Delete(key.clone()).charge(&self.client.settings)?;
            let value = self
                .value(&key)
                .ok_or_else(|| Error::new(ErrorKind::NotFound, "record not found"))?;
            let sequence = if self.writes.contains_key(&key) {
                None
            } else {
                SequenceNumber::new(self.snapshot.rows[&key].sequence)
            };
            Ok(VersionedRecord {
                record: Record {
                    key,
                    value: value.clone(),
                },
                sequence,
            })
        })
    }

    fn enumerate(
        &mut self,
        record_type: String,
        key_start: String,
    ) -> StoreFuture<'_, Vec<VersionedRecord>> {
        Box::pin(async move {
            self.check()?;
            crate::Request::Enumerate(record_type.clone()).charge(&self.client.settings)?;
            if key_start.len() > self.client.settings.max_id_bytes || key_start.contains('\0') {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    "invalid enumeration start",
                ));
            }
            let keys: BTreeSet<_> = self
                .snapshot
                .rows
                .keys()
                .chain(self.writes.keys())
                .collect();
            let mut rows = Vec::new();
            let mut bytes = 0;
            for key in keys {
                if key.record_type != record_type || key.id < key_start {
                    continue;
                }
                if let Some(value) = self.value(key) {
                    bytes += row_bytes(key, Some(value));
                    if bytes > self.client.settings.max_snapshot_bytes {
                        return Err(Error::new(
                            ErrorKind::Capacity,
                            "complete enumeration byte budget",
                        ));
                    }
                    rows.push(VersionedRecord {
                        record: Record {
                            key: key.clone(),
                            value: value.clone(),
                        },
                        sequence: if self.writes.contains_key(key) {
                            None
                        } else {
                            SequenceNumber::new(self.snapshot.rows[key].sequence)
                        },
                    });
                }
            }
            Ok(rows)
        })
    }

    fn insert(&mut self, record: Record) -> StoreFuture<'_, ()> {
        Box::pin(async move { self.mutate(crate::Request::Insert(record), VersionCheck::Any) })
    }
    fn update(&mut self, record: Record, check: VersionCheck) -> StoreFuture<'_, ()> {
        Box::pin(async move { self.mutate(crate::Request::Update(record), check) })
    }
    fn delete(&mut self, key: RecordId, check: VersionCheck) -> StoreFuture<'_, ()> {
        Box::pin(async move { self.mutate(crate::Request::Delete(key), check) })
    }

    fn commit(mut self: Box<Self>) -> Result<Box<dyn CommitOperation>> {
        self.check()?;
        let mut state = lock(&self.client.shared.state);
        if state.lifecycle != Lifecycle::Open {
            return Err(unavailable(state.lifecycle));
        }
        let id = self.id.unwrap();
        let lease = state
            .leases
            .get(&id)
            .ok_or_else(|| Error::new(ErrorKind::NotExecuted, "transaction retired"))?;
        if Instant::now() >= lease.deadline {
            return Err(Error::new(
                ErrorKind::NotExecuted,
                "transaction expired before commit admission",
            ));
        }
        let (status, receiver) = watch::channel(CommitStatus::Pending);
        let pending = Pending {
            base: lease.base,
            bytes: lease.bytes,
            deadline: Instant::now() + self.client.settings.operation_timeout,
            status,
        };
        self.client
            .sender
            .try_send(Command::Commit {
                id,
                writes: std::mem::take(&mut self.writes),
            })
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => Error::new(ErrorKind::Capacity, "commit queue full"),
                mpsc::TrySendError::Disconnected(_) => {
                    Error::new(ErrorKind::Closed, "commit worker unavailable")
                }
            })?;
        state.leases.remove(&id);
        state.pending.insert(id, pending);
        state.report.accepted += 1;
        self.id = None;
        self.client.shared.wake.notify_all();
        Ok(Box::new(Commit { receiver }))
    }

    fn rollback(mut self: Box<Self>) -> StoreFuture<'static, ()> {
        self.retire();
        Box::pin(async { Ok(()) })
    }
}

struct Commit {
    receiver: watch::Receiver<CommitStatus>,
}

impl CommitOperation for Commit {
    fn status(&self) -> CommitStatus {
        self.receiver.borrow().clone()
    }
    fn wait(&self) -> StoreFuture<'_, CommitInfo> {
        Box::pin(async {
            let mut receiver = self.receiver.clone();
            loop {
                match receiver.borrow().clone() {
                    CommitStatus::Complete(result) => return result,
                    CommitStatus::Unknown(error) => return Err(error),
                    CommitStatus::Pending => {}
                }
                receiver
                    .changed()
                    .await
                    .map_err(|_| Error::new(ErrorKind::Unknown, "commit observer lost"))?;
            }
        })
    }
    fn resolve(&self, budget: Duration) -> StoreFuture<'_, CommitInfo> {
        Box::pin(async move {
            tokio::time::timeout(budget, async {
                let mut receiver = self.receiver.clone();
                loop {
                    if let CommitStatus::Complete(result) = receiver.borrow().clone() {
                        return result;
                    }
                    receiver.changed().await.map_err(|_| {
                        Error::new(ErrorKind::Unknown, "commit resolution owner lost")
                    })?;
                }
            })
            .await
            .map_err(|_| Error::new(ErrorKind::Unknown, "commit resolution pending"))?
        })
    }
}

fn monitor(shared: &Shared) {
    let mut state = lock(&shared.state);
    loop {
        if state.finished {
            return;
        }
        let now = Instant::now();
        let expired: Vec<_> = state
            .leases
            .iter()
            .filter(|(_, lease)| lease.deadline <= now)
            .map(|(&id, _)| id)
            .collect();
        for id in expired {
            state.bytes -= state.leases.remove(&id).unwrap().bytes;
        }
        let mut fenced = false;
        for pending in state.pending.values() {
            if pending.deadline <= now && matches!(*pending.status.borrow(), CommitStatus::Pending)
            {
                pending
                    .status
                    .send_replace(CommitStatus::Unknown(Error::new(
                        ErrorKind::Unknown,
                        "commit deadline expired; execution remains owned",
                    )));
                fenced = true;
            }
        }
        if fenced {
            state.lifecycle = Lifecycle::Fenced;
            state.report.first_failure.get_or_insert_with(|| {
                Error::new(ErrorKind::Unknown, "commit supervision expired")
            });
        }
        let next = state
            .leases
            .values()
            .map(|lease| lease.deadline)
            .chain(
                state
                    .pending
                    .values()
                    .filter(|p| p.deadline > now)
                    .map(|p| p.deadline),
            )
            .min();
        state = if let Some(next) = next {
            shared
                .wake
                .wait_timeout(state, next.saturating_duration_since(Instant::now()))
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0
        } else {
            shared
                .wake
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
    }
}

fn finish(shared: &Shared, id: u64, result: Result<CommitInfo>) {
    let mut state = lock(&shared.state);
    let pending = state.pending.remove(&id).unwrap();
    state.bytes -= pending.bytes;
    match &result {
        Ok(_) => state.report.succeeded += 1,
        Err(error) => {
            if error.kind == ErrorKind::NotExecuted {
                state.report.not_executed += 1;
            } else {
                state.report.failed += 1;
            }
            state
                .report
                .first_failure
                .get_or_insert_with(|| error.clone());
        }
    }
    pending.status.send_replace(CommitStatus::Complete(result));
    shared.wake.notify_all();
}

fn prepare(
    current: &Snapshot,
    base: u64,
    oldest: u64,
    writes: &BTreeMap<RecordId, Write>,
    settings: &Settings,
) -> Result<Snapshot> {
    for key in writes.keys() {
        if current.rows.get(key).is_some_and(|row| row.sequence > base) {
            return Err(Error::new(
                ErrorKind::Conflict,
                "concurrent write changed this record",
            ));
        }
    }
    let revision = current
        .revision
        .checked_add(1)
        .filter(|&v| v <= i64::MAX as u64)
        .ok_or_else(|| Error::new(ErrorKind::Capacity, "committed revisions exhausted"))?;
    let mut next = current.clone();
    next.rows
        .retain(|_, row| row.value.is_some() || row.sequence > oldest);
    for (key, write) in writes {
        next.rows.insert(
            key.clone(),
            Row {
                sequence: revision,
                value: write.value.clone(),
            },
        );
    }
    next.revision = revision;
    next.bytes = next
        .rows
        .iter()
        .map(|(key, row)| row_bytes(key, row.value.as_deref()))
        .sum();
    next.live_count = next.rows.values().filter(|row| row.value.is_some()).count();
    next.live_bytes = next
        .rows
        .iter()
        .filter_map(|(key, row)| {
            row.value
                .as_deref()
                .map(|value| row_bytes(key, Some(value)))
        })
        .sum();
    if next.rows.len() > settings.max_records || next.bytes > settings.max_stored_bytes {
        return Err(Error::new(
            ErrorKind::Capacity,
            "committed record/deletion-history budget",
        ));
    }
    Ok(next)
}

fn run(
    shared: &Arc<Shared>,
    receiver: mpsc::Receiver<Command>,
    config: Option<DiskConfig>,
    settings: &Settings,
) -> Result<CloseReport> {
    let mut disk = if let Some(config) = config {
        let (disk, snapshot) = super::sqlite::Disk::open(config, settings.clone(), shared)?;
        lock(&shared.state).snapshot = Arc::new(snapshot);
        Some(disk)
    } else {
        None
    };
    {
        let mut state = lock(&shared.state);
        if state.lifecycle == Lifecycle::Starting {
            state.lifecycle = Lifecycle::Open;
        }
    }
    shared.boot.send_replace(Some(Ok(())));
    loop {
        {
            let state = lock(&shared.state);
            if state.pending.is_empty() && state.lifecycle != Lifecycle::Open {
                break;
            }
        }
        let command = receiver
            .recv()
            .map_err(|_| Error::new(ErrorKind::Unknown, "transaction worker queue lost"))?;
        let Command::Commit { id, writes } = command else {
            continue;
        };
        let (base, oldest, snapshot, undispatched) = {
            let mut state = lock(&shared.state);
            if Instant::now() >= state.pending[&id].deadline {
                state.lifecycle = Lifecycle::Fenced;
                state.report.first_failure.get_or_insert_with(|| {
                    Error::new(
                        ErrorKind::Unknown,
                        "commit deadline expired before dispatch",
                    )
                });
            }
            let pending = &state.pending[&id];
            (
                pending.base,
                state
                    .leases
                    .values()
                    .map(|l| l.base)
                    .chain(state.pending.values().map(|p| p.base))
                    .min()
                    .unwrap_or(state.snapshot.revision),
                state.snapshot.clone(),
                state.lifecycle == Lifecycle::Fenced || Instant::now() >= pending.deadline,
            )
        };
        if undispatched {
            finish(
                shared,
                id,
                Err(Error::new(
                    ErrorKind::NotExecuted,
                    "commit fenced before dispatch",
                )),
            );
            continue;
        }
        let result = if writes.is_empty() {
            Ok(CommitInfo { sequence: None })
        } else {
            prepare(&snapshot, base, oldest, &writes, settings).and_then(|next| {
                #[cfg(test)]
                shared.hooks.before_blocking()?;
                if let Some(disk) = &mut disk {
                    disk.persist(&snapshot, &next, oldest, &writes, shared)?;
                }
                #[cfg(test)]
                if shared
                    .hooks
                    .panic_after_commit
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
                {
                    panic!("injected loss after transaction commit");
                }
                let sequence = SequenceNumber::new(next.revision);
                lock(&shared.state).snapshot = Arc::new(next);
                Ok(CommitInfo { sequence })
            })
        };
        if let Err(error) = &result {
            if error.kind == ErrorKind::Unknown {
                return Err(error.clone());
            }
        }
        finish(shared, id, result);
    }
    #[cfg(test)]
    shared.hooks.cleanup_blocking();
    if let Some(disk) = &mut disk {
        disk.close(shared)?;
    }
    let mut state = lock(&shared.state);
    let released = state
        .leases
        .values()
        .map(|lease| lease.bytes)
        .sum::<usize>();
    state.leases.clear();
    state.bytes -= released;
    state.lifecycle = Lifecycle::Closed;
    Ok(state.report.clone())
}
