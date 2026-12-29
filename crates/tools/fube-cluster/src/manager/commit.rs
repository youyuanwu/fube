//! Native FM's retained update/commit-job/action lifecycle. The scenario manager
//! already serializes admission, so its update snapshot also retains correlated
//! operation state; only catalog records cross the persistence boundary.

use super::*;
use crate::{
    model::Catalog,
    store::{
        CommitInfo, CommitOperation, CommitStatus, Error, ErrorKind, FailoverManagerStore,
        RecordId, SequenceNumber, StoreData, StoreTransaction,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::{poll_fn, Future},
    pin::Pin,
    sync::{Arc, OnceLock},
    task::Poll,
};
use tokio::sync::OnceCell;

type Work<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type UpdateWork<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

enum ActionOutcome {
    Complete,
    ReplyRetired,
    AdmissionFenced,
}

pub(crate) struct Action {
    index: usize,
    work: Work<Result<ActionOutcome>>,
    started: bool,
    lose_link_on_error: bool,
}

impl Action {
    pub(super) fn send<T: serde::Serialize + Send + 'static>(
        index: usize,
        link: &Link,
        request: NodeRequest<T>,
    ) -> Result<Self> {
        request.validate()?;
        let mut client = NodeClient::new(link)?;
        Ok(Self {
            index,
            work: Box::pin(
                async move { client.send(request).await.map(|_| ActionOutcome::Complete) },
            ),
            started: false,
            lose_link_on_error: true,
        })
    }

    pub(super) fn guard_admission(mut self, live: impl FnOnce() -> bool + Send + 'static) -> Self {
        let send = self.work;
        self.work = Box::pin(async move {
            if !live() {
                return Ok(ActionOutcome::AdmissionFenced);
            }
            send.await
        });
        self
    }

    pub(super) fn owned(
        index: usize,
        work: impl Future<Output = Result<wire::ReplyOutcome>> + Send + 'static,
    ) -> Self {
        Self {
            index,
            work: Box::pin(async move {
                work.await.map(|outcome| match outcome {
                    wire::ReplyOutcome::HandedOff => ActionOutcome::Complete,
                    wire::ReplyOutcome::Retired => ActionOutcome::ReplyRetired,
                })
            }),
            started: false,
            lose_link_on_error: false,
        }
    }
}

enum ProviderKind {
    Memory,
    Sqlite(std::path::PathBuf, fube_ra_store::Identity),
    Reopen(std::path::PathBuf, fube_ra_store::Identity),
    #[cfg(test)]
    Factory(std::sync::Mutex<Option<Work<crate::store::Result<FailoverManagerStore>>>>),
}

struct Provider {
    kind: ProviderKind,
    store: OnceCell<FailoverManagerStore>,
    initialization_started: OnceLock<()>,
}

impl Provider {
    async fn get(&self) -> crate::store::Result<&FailoverManagerStore> {
        self.store
            .get_or_try_init(|| async {
                self.initialization_started.set(()).map_err(|()| {
                    Error::new(
                        ErrorKind::Unknown,
                        "FM store initialization already started without a completed store owner",
                    )
                })?;
                let settings = fube_ra_store::Settings::default();
                let store = match &self.kind {
                    ProviderKind::Memory => {
                        fube_ra_store::transaction::Store::memory(settings).await?
                    }
                    ProviderKind::Sqlite(path, identity) => {
                        fube_ra_store::transaction::Store::create_new(
                            path,
                            identity.clone(),
                            settings,
                        )
                        .await?
                    }
                    ProviderKind::Reopen(path, identity) => {
                        fube_ra_store::transaction::Store::open_existing(
                            path,
                            identity.clone(),
                            settings,
                        )
                        .await?
                    }
                    #[cfg(test)]
                    ProviderKind::Factory(factory) => {
                        let initialize = factory.lock().unwrap().take().ok_or_else(|| {
                            Error::new(ErrorKind::Unknown, "FM test initializer already consumed")
                        })?;
                        return initialize.await;
                    }
                };
                Ok(FailoverManagerStore::new(Arc::new(store)))
            })
            .await
    }
}

enum Phase {
    Staging(Work<crate::store::Result<Box<dyn CommitOperation>>>),
    Committing(Box<dyn CommitOperation>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Origin {
    Local,
    Message,
}

struct Pending {
    next: Box<Ledger>,
    keys: Vec<RecordId>,
    actions: VecDeque<Action>,
    phase: Phase,
    origin: Origin,
}

pub(super) struct CommitQueue {
    provider: Arc<Provider>,
    catalog: Catalog,
    revisions: BTreeMap<RecordId, SequenceNumber>,
    pending: Option<Pending>,
    actions: VecDeque<Action>,
    task: Option<MessageTask>,
    closed: bool,
    error: Option<String>,
    pub(super) store_failed: bool,
    pub(super) reply_failed: bool,
    #[cfg(test)]
    interrupt_before_send: bool,
    #[cfg(test)]
    lost_restart_acks: Option<(
        usize,
        VecDeque<Bootstrap>,
        tokio::sync::mpsc::Sender<Bootstrap>,
    )>,
}

impl CommitQueue {
    pub(super) fn new() -> Self {
        Self {
            provider: Arc::new(Provider {
                kind: ProviderKind::Memory,
                store: OnceCell::new(),
                initialization_started: OnceLock::new(),
            }),
            catalog: Catalog::default(),
            revisions: BTreeMap::new(),
            pending: None,
            actions: VecDeque::new(),
            task: None,
            closed: false,
            error: None,
            store_failed: false,
            reply_failed: false,
            #[cfg(test)]
            interrupt_before_send: false,
            #[cfg(test)]
            lost_restart_acks: None,
        }
    }

    pub(super) fn busy(&self) -> bool {
        self.pending.is_some() || !self.actions.is_empty() || self.task.is_some()
    }

    pub(super) fn admit_task(&mut self, task: MessageTask) -> Result<()> {
        if self.closed || self.busy() {
            return Err("FM update owner is awaiting its original commit/actions/task".into());
        }
        self.task = Some(task);
        Ok(())
    }

    pub(super) fn retry_task(&self) -> Option<MessageTask> {
        if self.pending.is_none() && self.actions.is_empty() && !self.closed {
            self.task.clone()
        } else {
            None
        }
    }

    pub(super) fn discard_task(&mut self) {
        self.task = None;
    }

    pub(super) fn status(&self) -> Value {
        json!({
            "state": match &self.pending {
                Some(Pending { phase: Phase::Staging(_), .. }) => "staging",
                Some(Pending { phase: Phase::Committing(commit), .. })
                    if matches!(commit.status(), CommitStatus::Unknown(_)) => "unknown",
                Some(_) => "committing",
                None if !self.actions.is_empty() => "releasing_actions",
                None if self.task.is_some() => "retrying_task",
                None => "ready",
            },
            "pending_actions": self.actions.len()
                + self.pending.as_ref().map_or(0, |pending| pending.actions.len()),
            "error": self.error,
            "pending_tasks": usize::from(self.task.is_some()),
        })
    }

    fn start(
        &mut self,
        next: Box<Ledger>,
        actions: Vec<Action>,
        origin: Origin,
    ) -> Result<Option<Box<Ledger>>> {
        if self.closed {
            return Err("FM store update owner is closed".into());
        }
        if self.pending.is_some()
            || !self.actions.is_empty()
            || (self.task.is_some() && origin == Origin::Local)
            || (self.task.is_none() && origin == Origin::Message)
        {
            return Err("FM update owner is awaiting its original commit/actions".into());
        }
        self.error = None;
        self.store_failed = false;
        self.reply_failed = false;
        if next.catalog == self.catalog {
            if origin == Origin::Message {
                self.task = None;
            }
            self.actions = actions.into();
            return Ok(Some(next));
        }
        let before = self.catalog.clone();
        let after = next.catalog.clone();
        let keys = changed_keys(&before, &after);
        let revisions = self.revisions.clone();
        let provider = self.provider.clone();
        self.pending = Some(Pending {
            next,
            keys,
            actions: actions.into(),
            origin,
            phase: Phase::Staging(Box::pin(async move {
                let store = provider.get().await?;
                let mut transaction = store.transaction().await?;
                stage(
                    &mut transaction,
                    &before.services,
                    &after.services,
                    &revisions,
                )
                .await?;
                stage(&mut transaction, &before.units, &after.units, &revisions).await?;
                stage(&mut transaction, &before.nodes, &after.nodes, &revisions).await?;
                stage(
                    &mut transaction,
                    &before.metadata,
                    &after.metadata,
                    &revisions,
                )
                .await?;
                transaction.commit()
            })),
        });
        Ok(None)
    }

    pub(super) async fn advance(&mut self, ledger: &mut Ledger, wait: bool) -> Result<bool> {
        while let Some(pending) = &mut self.pending {
            let completed = match &mut pending.phase {
                Phase::Staging(work) => {
                    let Some(result) = advance(work.as_mut(), wait).await else {
                        return Ok(false);
                    };
                    match result {
                        Ok(commit) => {
                            pending.phase = Phase::Committing(commit);
                            continue;
                        }
                        Err(error) => Err(error),
                    }
                }
                Phase::Committing(commit) => {
                    if wait {
                        commit.wait().await
                    } else {
                        match commit.status() {
                            CommitStatus::Complete(result) => result,
                            CommitStatus::Pending | CommitStatus::Unknown(_) => {
                                return Ok(false);
                            }
                        }
                    }
                }
            };
            match completed {
                Err(error)
                    if error.kind == ErrorKind::Unknown
                        && matches!(pending.phase, Phase::Committing(_)) =>
                {
                    self.store_failed = true;
                    let error = error.to_string();
                    self.error = Some(error.clone());
                    return Err(error);
                }
                Err(error) => {
                    self.store_failed = true;
                    self.pending = None;
                    let error = error.to_string();
                    self.error = Some(error.clone());
                    return Err(error);
                }
                Ok(CommitInfo { sequence }) => {
                    let Some(sequence) = sequence else {
                        let error = "FM writing commit returned no store revision".to_owned();
                        self.store_failed = true;
                        self.error = Some(error.clone());
                        return Err(error);
                    };
                    let pending = self.pending.take().expect("owned FM commit");
                    if pending.origin == Origin::Message {
                        self.task = None;
                    }
                    for key in pending.keys {
                        self.revisions.insert(key, sequence);
                    }
                    self.catalog = pending.next.catalog.clone();
                    *ledger = *pending.next;
                    self.actions = pending.actions;
                    self.error = None;
                    self.store_failed = false;
                }
            }
        }
        while let Some(action) = self.actions.front_mut() {
            #[cfg(test)]
            if std::mem::take(&mut self.interrupt_before_send) {
                return Err("interrupted after commit before send".into());
            }
            #[cfg(test)]
            if let Some((index, phases, observed)) = &mut self.lost_restart_acks {
                let phase = &ledger.placements[action.index].bootstrap;
                if action.index == *index && phases.front() == Some(phase) {
                    self.actions.pop_front();
                    let _ = observed.try_send(phases.pop_front().unwrap());
                    continue;
                }
            }
            action.started = true;
            let Some(result) = advance(action.work.as_mut(), wait).await else {
                return Ok(false);
            };
            let index = action.index;
            let lose_link = action.lose_link_on_error;
            self.actions.pop_front();
            if matches!(result, Ok(ActionOutcome::AdmissionFenced)) {
                ledger.fence_restart_build();
                continue;
            }
            if matches!(result, Ok(ActionOutcome::ReplyRetired)) {
                let error = format!(
                    "FM Node {} original reply invocation retired after commit",
                    index + 1
                );
                eprintln!("{error}");
                self.error = Some(error);
                continue;
            }
            if let Err(error) = result {
                if lose_link {
                    ledger.lost(index, error.clone());
                } else {
                    self.reply_failed = true;
                }
                self.actions.clear();
                self.error = Some(error.clone());
                return Err(error);
            }
        }
        Ok(true)
    }

    pub(super) async fn close(&mut self, ledger: &mut Ledger) -> Result<()> {
        self.closed = true;
        self.task = None;
        if let Some(pending) = &mut self.pending {
            pending.actions.clear();
        }
        if self.actions.front().is_some_and(|action| action.started) {
            self.actions.truncate(1);
        } else {
            self.actions.clear();
        }
        let mut committing = match tokio::time::timeout(
            fube_ra_store::Settings::default().close_timeout,
            self.advance(ledger, true),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err("FM update/action drain deadline; original outcome is unknown".into()),
        };
        let closing = if let Some(store) = self.provider.store.get() {
            match store.close().await {
                Ok(report) if report.is_clean() => Ok(()),
                Ok(report) => Err(format!("FM store close was not clean: {report:?}")),
                Err(error) => Err(error.to_string()),
            }
        } else if self.provider.initialization_started.get().is_some() {
            Err(
                "FM store initialization cleanup has no positive witness; clean handoff is fenced"
                    .into(),
            )
        } else {
            Ok(())
        };
        if committing.is_err() && self.pending.is_some() {
            match self.advance(ledger, false).await {
                Ok(true) => committing = Ok(true),
                Err(error) => committing = Err(error),
                Ok(false) => {}
            }
        }
        match (committing, closing) {
            (Err(error), Err(closing)) => Err(format!("{error}; {closing}")),
            (Err(error), _) | (_, Err(error)) => Err(error),
            _ => Ok(()),
        }
    }

    #[cfg(test)]
    pub(super) fn with_store(provider: Arc<dyn crate::store::FmStore>) -> Self {
        let mut queue = Self::new();
        queue.provider = Arc::new(Provider {
            kind: ProviderKind::Memory,
            store: OnceCell::new_with(Some(FailoverManagerStore::new(provider))),
            initialization_started: OnceLock::new(),
        });
        queue
    }
}

async fn advance<T>(mut work: Pin<&mut (dyn Future<Output = T> + Send)>, wait: bool) -> Option<T> {
    if wait {
        Some(work.await)
    } else {
        poll_fn(|context| {
            Poll::Ready(match work.as_mut().poll(context) {
                Poll::Ready(result) => Some(result),
                Poll::Pending => None,
            })
        })
        .await
    }
}

fn changed<T: PartialEq>(before: &BTreeMap<String, T>, after: &BTreeMap<String, T>) -> Vec<String> {
    before
        .keys()
        .chain(after.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|key| before.get(*key) != after.get(*key))
        .cloned()
        .collect()
}

fn changed_keys(before: &Catalog, after: &Catalog) -> Vec<RecordId> {
    fn keys<T: StoreData + PartialEq>(
        before: &BTreeMap<String, T>,
        after: &BTreeMap<String, T>,
    ) -> Vec<RecordId> {
        changed(before, after)
            .into_iter()
            .map(|key| RecordId::new(T::RECORD_TYPE, key))
            .collect()
    }
    keys(&before.services, &after.services)
        .into_iter()
        .chain(keys(&before.units, &after.units))
        .chain(keys(&before.nodes, &after.nodes))
        .chain(keys(&before.metadata, &after.metadata))
        .collect()
}

async fn stage<T: StoreData + Clone + PartialEq>(
    transaction: &mut StoreTransaction,
    before: &BTreeMap<String, T>,
    after: &BTreeMap<String, T>,
    revisions: &BTreeMap<RecordId, SequenceNumber>,
) -> crate::store::Result<()> {
    for key in changed(before, after) {
        let original = before
            .get(&key)
            .map(|value| {
                revisions
                    .get(&RecordId::new(T::RECORD_TYPE, &key))
                    .copied()
                    .map(|revision| (value, revision))
                    .ok_or_else(|| {
                        Error::new(ErrorKind::Corrupt, "FM cache is missing its store revision")
                    })
            })
            .transpose()?;
        transaction.replace(&key, original, after.get(&key)).await?;
    }
    Ok(())
}

impl Manager {
    #[cfg(test)]
    pub(crate) fn interrupt_before_send(&mut self) {
        assert!(!self.commits.busy());
        self.commits.interrupt_before_send = true;
    }

    #[cfg(test)]
    pub(crate) fn lose_restart_acks(
        &mut self,
        index: usize,
    ) -> tokio::sync::mpsc::Receiver<Bootstrap> {
        let (sent, received) = tokio::sync::mpsc::channel(2);
        self.commits.lost_restart_acks = Some((
            index,
            [Bootstrap::FinalUpload, Bootstrap::RestartRemoval].into(),
            sent,
        ));
        received
    }

    pub(super) fn synchronize_metadata(&mut self) {
        for (child, placement) in self.children.iter_mut().zip(&self.ledger.placements) {
            if let Some(metadata) = &mut child.metadata {
                if child.launch.node == placement.launch.node {
                    metadata.profile = placement.owned_profile().cloned();
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn set_test_store(&mut self, provider: Arc<dyn crate::store::FmStore>) {
        assert!(!self.commits.busy());
        self.commits = CommitQueue::with_store(provider);
    }

    #[cfg(test)]
    pub(crate) fn set_test_initializer(
        &mut self,
        initialize: impl Future<Output = crate::store::Result<FailoverManagerStore>> + Send + 'static,
    ) {
        assert!(!self.commits.busy());
        self.commits.provider = Arc::new(Provider {
            kind: ProviderKind::Factory(std::sync::Mutex::new(Some(Box::pin(initialize)))),
            store: OnceCell::new(),
            initialization_started: OnceLock::new(),
        });
    }

    pub(super) fn link(&self, index: usize) -> Result<&Link> {
        self.children
            .get(index)
            .and_then(|child| child.link.as_ref())
            .ok_or_else(|| "original Node link absent".into())
    }

    pub(crate) fn update<'a, T: Send + 'a>(
        &'a mut self,
        mutate: impl FnOnce(&mut Ledger) -> Result<T> + Send + 'a,
        actions: impl FnOnce(&Self, &Ledger, &T) -> Result<Vec<Action>> + Send + 'a,
    ) -> UpdateWork<'a, T> {
        Box::pin(async move {
            let mut next = self.prepare_update()?;
            let result = mutate(&mut next)?;
            let actions = actions(self, &next, &result)?;
            self.submit_update(next, actions).await?;
            Ok(result)
        })
    }

    pub(crate) fn check_update_admission(&self) -> Result<()> {
        if self.commits.closed {
            return Err("FM store update owner is closed".into());
        }
        if self.commits.busy() {
            return Err("FM update owner is awaiting its original commit/actions".into());
        }
        Ok(())
    }

    pub(super) fn prepare_update(&self) -> Result<Box<Ledger>> {
        self.check_update_admission()?;
        Ok(Box::new(self.ledger.clone()))
    }

    pub(super) fn submit_update(
        &mut self,
        next: Box<Ledger>,
        actions: Vec<Action>,
    ) -> UpdateWork<'_, ()> {
        self.submit(next, actions, Origin::Local)
    }

    pub(super) fn submit_task_update(
        &mut self,
        next: Box<Ledger>,
        actions: Vec<Action>,
    ) -> UpdateWork<'_, ()> {
        self.submit(next, actions, Origin::Message)
    }

    fn submit(
        &mut self,
        next: Box<Ledger>,
        actions: Vec<Action>,
        origin: Origin,
    ) -> UpdateWork<'_, ()> {
        Box::pin(async move {
            if let Some(next) = self.commits.start(next, actions, origin)? {
                self.ledger = *next;
            }
            let result = self.commits.advance(&mut self.ledger, true).await;
            self.synchronize_metadata();
            result.map(|_| ())
        })
    }

    pub(crate) fn update_only<'a, T: Send + 'a>(
        &'a mut self,
        mutate: impl FnOnce(&mut Ledger) -> Result<T> + Send + 'a,
    ) -> UpdateWork<'a, T> {
        self.update(mutate, |_, _, _| Ok(Vec::new()))
    }

    pub(crate) fn use_sqlite_store(&mut self, directory: &Path) -> Result<()> {
        use std::os::unix::fs::DirBuilderExt;
        if self.commits.busy()
            || self.commits.closed
            || self.commits.provider.initialization_started.get().is_some()
            || self.commits.provider.store.get().is_some()
            || self.ledger.catalog != Catalog::default()
        {
            return Err(
                "FM store must be selected before admitting Node or partition state".into(),
            );
        }
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(directory)
            .map_err(err)?;
        self.commits.provider = Arc::new(Provider {
            kind: ProviderKind::Sqlite(
                directory.join("records.sqlite"),
                fube_ra_store::Identity {
                    deployment: self.deployment.clone(),
                    node: crate::profile::node_hex(&self.ledger.placements[0].launch.fm),
                },
            ),
            store: OnceCell::new(),
            initialization_started: OnceLock::new(),
        });
        self.ledger.catalog.metadata.insert(
            "Generation".into(),
            crate::model::Generation {
                number: self.ledger.placements[0].launch.generation.number.clone(),
            },
        );
        Ok(())
    }

    pub(crate) async fn reopen_sqlite_store(&mut self, directory: &Path) -> Result<()> {
        self.check_update_admission()?;
        if self.commits.provider.initialization_started.get().is_some()
            || self.commits.provider.store.get().is_some()
            || self.ledger.catalog != Catalog::default()
        {
            return Err("FM store reopen requires a fresh manager owner".into());
        }
        self.commits.provider = Arc::new(Provider {
            kind: ProviderKind::Reopen(
                directory.join("records.sqlite"),
                fube_ra_store::Identity {
                    deployment: self.deployment.clone(),
                    node: crate::profile::node_hex(&self.ledger.placements[0].launch.fm),
                },
            ),
            store: OnceCell::new(),
            initialization_started: OnceLock::new(),
        });
        let store = self.commits.provider.get().await.map_err(err)?;
        let mut transaction = store.transaction().await.map_err(err)?;
        let mut catalog = Catalog::default();
        let mut revisions = BTreeMap::new();
        macro_rules! load {
            ($field:ident, $ty:ty) => {
                for record in transaction.load_all::<$ty>().await.map_err(err)? {
                    let key = record.data.store_key();
                    let sequence = record
                        .sequence()
                        .ok_or("FM load lacks committed revision")?;
                    if catalog.$field.insert(key.clone(), record.data).is_some() {
                        return Err("duplicate FM record during load".into());
                    }
                    revisions.insert(RecordId::new(<$ty>::RECORD_TYPE, key), sequence);
                }
            };
        }
        load!(nodes, crate::model::NodeInfo);
        load!(services, crate::model::ServiceInfo);
        load!(units, crate::model::FailoverUnit);
        load!(metadata, crate::model::Generation);
        self.commits.catalog = catalog.clone();
        self.commits.revisions = revisions;
        self.ledger.catalog = catalog;
        Ok(())
    }
}
