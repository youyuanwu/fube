// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Transactional registration, registry replay, checkpoints and volatile copy.
//! StateManager.cpp:217-960,2092-2420,4074-4530,5264-5425.
use super::{
    logging_replicator::{CleanupEntry, LoggingReplicator},
    metadata_manager::{Change, LockKind, MetadataManager, RegistryLock},
    provider::{
        CopiedMetadata, LocalStateCallbacks, ProviderMode, RegistryCallbacks, RegistryMetadata,
    },
    registry_codec::{self, ApplyType, InsertRedo, Metadata, RegistryOperation, RegistryPacket},
    state_manager::StateManager,
    status::Status,
    transaction::{own, KernelTransaction},
};
use crate::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock, Weak},
    time::{Duration, Instant},
};

pub(crate) struct RegistrySettings {
    pub(crate) factory: Arc<dyn IStateProvider2Factory>,
    pub(crate) metadata: Vec<Metadata>,
}
struct Enumerator {
    entries: Vec<StateProviderEntry>,
    cursor: Mutex<Option<usize>>,
}
impl Enumerator {
    fn snapshot(mut entries: Vec<StateProviderEntry>) -> Arc<dyn IStateProviderEnumerator> {
        entries.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
        Arc::new(Self {
            entries,
            cursor: Mutex::new(None),
        })
    }
}
impl IStateProviderEnumerator for Enumerator {
    fn current(&self) -> Result<StateProviderEntry> {
        self.cursor
            .lock()
            .unwrap()
            .and_then(|i| self.entries.get(i).cloned())
            .ok_or_else(|| Status::InvalidOperation.error())
    }
    fn move_next(&self) -> Result<bool> {
        let mut cursor = self.cursor.lock().unwrap();
        let next = cursor.map_or(0, |i| i.saturating_add(1));
        *cursor = Some(next);
        Ok(next < self.entries.len())
    }
}
pub(crate) struct Registry {
    weak: Weak<Self>,
    change_handler: Mutex<Option<Arc<dyn IStateManagerChangeHandler>>>,
    state_manager: OnceLock<Weak<StateManager>>,
    pub(super) metadata: Arc<MetadataManager>,
    pub(super) durable: OnceLock<Arc<DurableRegistry>>,
    #[cfg(test)]
    events: Mutex<Vec<&'static str>>,
    #[cfg(test)]
    remove_discovery_pause: Mutex<
        Option<(
            super::version::Completion<()>,
            super::version::Completion<()>,
        )>,
    >,
}

pub(super) struct DurableRegistry {
    pub(super) files: Mutex<Option<storage::StateManagerCheckpoint>>,
    pub(super) marked: Mutex<Option<(storage::PhysicalRecord, bool)>>,
}

impl DurableRegistry {
    async fn checkpoint(self: &Arc<Self>, rows: Option<Vec<Metadata>>) -> Result<()> {
        let (record, first_copy) = self
            .marked
            .lock()
            .unwrap()
            .take()
            .ok_or(Error::InvalidInput("missing marked registry boundary"))?;
        let disk = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut files = disk.files.lock().unwrap();
            let files = files.as_mut().ok_or(Error::Closed)?;
            match rows {
                Some(rows) if first_copy => files.perform_copy_checkpoint(&record, &rows),
                Some(rows) => files.perform_checkpoint(&record, &rows),
                None => files.complete_marked(&record),
            }
        })
        .await
        .map_err(|_| Error::Closed.uncertain())?
    }
}
struct Frames {
    packets: Vec<OperationData>,
    index: Mutex<usize>,
}
impl IOperationDataStream for Frames {
    fn get_next(&self, _: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            let mut i = self.index.lock().unwrap();
            let result = self.packets.get(*i).cloned();
            *i += 1;
            Ok(result)
        })
    }
    fn dispose(&self) -> Result<()> {
        *self.index.lock().unwrap() = self.packets.len();
        Ok(())
    }
}
impl Registry {
    pub(crate) fn new(
        metadata: Option<Vec<Metadata>>,
        providers: &[(i64, Arc<dyn IStateProvider2>)],
    ) -> Result<Arc<Self>> {
        let metadata = MetadataManager::new(metadata, providers)?;
        Ok(Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            change_handler: Mutex::default(),
            state_manager: OnceLock::new(),
            durable: OnceLock::new(),
            #[cfg(test)]
            remove_discovery_pause: Mutex::new(None),
            metadata,
            #[cfg(test)]
            events: Mutex::new(Vec::new()),
        }))
    }
    pub(super) fn bind_state_manager(&self, manager: &Arc<StateManager>) {
        self.state_manager
            .set(Arc::downgrade(manager))
            .expect("new state manager");
    }
    pub(super) fn set_change_handler(&self, handler: Option<Arc<dyn IStateManagerChangeHandler>>) {
        let _previous = std::mem::replace(&mut *self.change_handler.lock().unwrap(), handler);
    }
    pub(super) fn notify_rebuilt(
        &self,
        entries: impl FnOnce() -> Result<Vec<StateProviderEntry>>,
    ) -> Result<()> {
        let handler = self.change_handler.lock().unwrap().clone();
        if let Some(handler) = handler {
            let source = self.state_manager()?.replicator()?;
            handler.on_rebuilt(source.as_ref(), Enumerator::snapshot(entries()?).as_ref())?;
        }
        Ok(())
    }
    pub(super) fn notify_change(
        &self,
        transaction: &dyn TransactionBase,
        action: ApplyType,
        parent: i64,
        provider: impl FnOnce() -> Result<Arc<dyn IStateProvider2>>,
    ) -> Result<()> {
        if parent != 0 {
            return Ok(());
        }
        let handler = self.change_handler.lock().unwrap().clone();
        if let Some(handler) = handler {
            let source = self.state_manager()?.replicator()?;
            let tx = KernelTransaction::for_notification(transaction)?;
            let provider = provider()?;
            let name = provider.get_name();
            match action {
                ApplyType::Insert => {
                    handler.on_added(source.as_ref(), tx, name, provider.as_ref())?
                }
                ApplyType::Delete => {
                    handler.on_removed(source.as_ref(), tx, name, provider.as_ref())?
                }
            }
        }
        Ok(())
    }
    fn logging(&self) -> Result<Arc<LoggingReplicator>> {
        self.metadata.directory()?.manager()
    }
    fn state_manager(&self) -> Result<Arc<StateManager>> {
        self.state_manager
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| Status::ObjectClosed.error())
    }
    fn shared(&self) -> Arc<Self> {
        self.weak.upgrade().unwrap()
    }
    pub(crate) fn rows(&self) -> Vec<Metadata> {
        self.metadata.rows()
    }
    pub(crate) fn validate_name(name: &str) -> Result<()> {
        let Some((scheme, rest)) = name.split_once(':') else {
            return Err(Self::invalid_name());
        };
        if scheme.is_empty()
            || !scheme.as_bytes()[0].is_ascii_alphabetic()
            || !scheme
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"+-.".contains(&c))
            || rest.is_empty()
            || name.chars().any(|c| c.is_control() || c.is_whitespace())
            || name == "fabric:/StateManager"
        {
            return Err(Self::invalid_name());
        }
        Ok(())
    }
    fn invalid_name() -> Error {
        Error::Remote {
            code: 0x80071bbeu32 as i32 as i64,
            message: "InvalidNameUri".into(),
        }
    }
    fn write_entry(
        &self,
        transaction: &dyn Transaction,
        name: &str,
    ) -> Result<(Arc<dyn ITransactionalReplicator>, CleanupEntry)> {
        let replicator = self.state_manager()?.replicator()?;
        let logging = self.logging()?;
        let activity = logging.cleanup_entry()?;
        Self::validate_name(name)?;
        logging.writable()?;
        if transaction.get_is_atomic_operation() || transaction.get_transaction_id() <= 0 {
            return Err(Status::NotImplemented.error());
        }
        Ok((replicator, activity))
    }
    pub(super) fn lookup(&self, name: &str) -> Result<Arc<dyn IStateProvider2>> {
        self.metadata
            .lookup_metadata(name)
            .map(|(_, provider)| provider)
    }
    pub(crate) fn enumerator(
        &self,
        directory: &super::provider::ProviderDirectory,
        parents_only: bool,
    ) -> Result<Arc<dyn IStateProviderEnumerator>> {
        Ok(Enumerator::snapshot(self.entries(directory, parents_only)?))
    }
    fn entries(
        &self,
        directory: &super::provider::ProviderDirectory,
        parents_only: bool,
    ) -> Result<Vec<StateProviderEntry>> {
        self.rows()
            .into_iter()
            .filter(|row| row.mode == ProviderMode::Active && (!parents_only || row.parent == 0))
            .map(|row| Ok((row.name, directory.entry(row.id)?.provider)))
            .collect()
    }
    fn new_row(
        id: i64,
        name: String,
        type_name: String,
        initialization: Option<OperationData>,
        parent: i64,
    ) -> Metadata {
        Metadata {
            id,
            name,
            type_name,
            initialization,
            parent,
            create_lsn: -1,
            delete_lsn: -1,
            mode: ProviderMode::Active,
        }
    }
    fn children(
        &self,
        root: Arc<dyn IStateProvider2>,
        parent: i64,
    ) -> Result<Vec<(Metadata, Arc<dyn IStateProvider2>)>> {
        let manager = self.state_manager()?;
        let mut queue = std::collections::VecDeque::from([root]);
        let mut children = BTreeMap::new();
        let mut visited = BTreeSet::new();
        let mut captured = 1usize; // retained root counts toward discovery budget
        while let Some(provider) = queue.pop_front() {
            if !visited.insert(provider.get_name().to_owned()) || visited.len() > 64 {
                return Err(Status::InvalidParameter.error());
            }
            for info in provider.get_children(provider.get_name())? {
                // FUBE ADAPTATION: bound live discovery/factory captures BEFORE
                // another object, not after a broad native GetChildren list.
                if captured >= 64 {
                    return Err(Status::InsufficientResources.error());
                }
                Self::validate_name(&info.name)?;
                let row = Self::new_row(
                    self.metadata.next_id()?,
                    info.name,
                    info.type_name,
                    info.initialization_parameters,
                    parent,
                );
                row.validate()?;
                let child = manager.create_provider(&row)?;
                captured += 1;
                queue.push_back(child.clone());
                // Native GetChildren constructs with initialization, but AddSingle
                // replicates every descendant with null initialization and root parent.
                let mut row = row;
                row.initialization = None;
                children.entry(row.name.clone()).or_insert((row, child));
            }
        }
        Ok(children.into_values().collect())
    }
    async fn replicate(
        &self,
        transaction: Arc<dyn Transaction>,
        metadata: OperationData,
        redo: Option<OperationData>,
        timeout: Option<Duration>,
        cancellation: &Cancellation,
    ) -> Result<()> {
        let start = Instant::now();
        let mut backoff = 8u64;
        while !cancellation.is_cancelled() {
            let submit = {
                let transaction = transaction.clone();
                let metadata = metadata.clone();
                let redo = redo.clone();
                move || {
                    transaction.add_operation(
                        Some(metadata),
                        None,
                        redo,
                        super::provider::REGISTRY_ID,
                        None,
                    )
                }
            };
            let result =
                if let Some(lower) = self.logging()?.runtime().filter(|_| {
                    fube_runtime::extensions::ExecutionRuntime::check_entry(None).is_err()
                }) {
                    // An owned async continuation has no caller thread-local entry.
                    // Use the existing ordinary native execution lane for the SAME
                    // synchronous AddOperation; never substitute async single/End.
                    lower.execution().try_reserve()?.run_owned(submit).await
                } else {
                    submit()
                };
            match result {
                Ok(()) => return Ok(()),
                Err(error) if super::status::retryable(&error) => {
                    if timeout.is_some_and(|timeout| start.elapsed() > timeout) {
                        return Err(Status::Timeout.error());
                    }
                    backoff = (backoff * 2).min(4096);
                    tokio::time::sleep(Duration::from_millis(backoff)).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err(Status::Cancelled.error())
    }
    async fn add_single(
        &self,
        transaction: &Arc<dyn Transaction>,
        row: Metadata,
        provider: Arc<dyn IStateProvider2>,
        take_lock: bool,
        timeout: Option<Duration>,
        cancellation: &Cancellation,
    ) -> Result<()> {
        if take_lock {
            let lock = self
                .metadata
                .acquire(
                    &row.name,
                    row.id,
                    transaction.get_transaction_id(),
                    LockKind::Add,
                    timeout,
                )
                .await?;
            MetadataManager::retain_lock(transaction.as_ref(), &lock)?;
        }
        let (metadata, redo) = row.insert_data()?;
        // Decode/preflight sizing before any transient mutation, not after caching.
        InsertRedo::decode(&redo)?;
        self.metadata
            .add_pending(row, provider, transaction.get_transaction_id())?;
        self.replicate(
            transaction.clone(),
            metadata,
            Some(redo),
            timeout,
            cancellation,
        )
        .await
    }
    async fn add_tree(
        &self,
        transaction: &Arc<dyn Transaction>,
        row: Metadata,
        provider: Arc<dyn IStateProvider2>,
        children: Vec<(Metadata, Arc<dyn IStateProvider2>)>,
        timeout: Option<Duration>,
        cancellation: &Cancellation,
    ) -> Result<()> {
        for (child, provider) in children {
            self.add_single(transaction, child, provider, true, timeout, cancellation)
                .await?;
        }
        self.add_single(transaction, row, provider, false, timeout, cancellation)
            .await
    }
    pub(crate) fn add(
        &self,
        transaction: Arc<dyn Transaction>,
        name: String,
        type_name: String,
        initialization: Option<OperationData>,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'static, ()> {
        let registry = self.shared();
        own(Box::pin(async move {
            let (_replicator, _activity) = registry.write_entry(transaction.as_ref(), &name)?;
            let mut row = Self::new_row(
                registry.metadata.next_id()?,
                name,
                type_name,
                initialization,
                0,
            );
            row.validate()?;
            let provider = registry.state_manager()?.create_provider(&row)?;
            let mut children = registry.children(provider.clone(), row.id)?;
            let lock = registry
                .metadata
                .acquire(
                    &row.name,
                    row.id,
                    transaction.get_transaction_id(),
                    LockKind::Add,
                    timeout,
                )
                .await?;
            MetadataManager::retain_lock(transaction.as_ref(), &lock)?;
            // Native AddAsync807–858 preserves the original factory objects but
            // adopts the acquired parent name-lock identity for metadata/children.
            row.id = lock.id();
            for (child, _) in &mut children {
                child.parent = row.id;
            }
            registry
                .add_tree(
                    &transaction,
                    row,
                    provider,
                    children,
                    timeout,
                    &cancellation,
                )
                .await
        }))
    }
    pub(crate) fn get_or_add(
        &self,
        transaction: Arc<dyn Transaction>,
        name: String,
        type_name: String,
        initialization: Option<OperationData>,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'static, GetOrAddResult> {
        let registry = self.shared();
        own(Box::pin(async move {
            let (replicator, _activity) = registry.write_entry(transaction.as_ref(), &name)?;
            let id = registry.metadata.next_id()?;
            let lock = registry
                .metadata
                .acquire(
                    &name,
                    id,
                    transaction.get_transaction_id(),
                    LockKind::Read,
                    timeout,
                )
                .await?;
            match replicator.get(&name) {
                Ok(provider) => {
                    MetadataManager::retain_lock(transaction.as_ref(), &lock)?;
                    return Ok(GetOrAddResult {
                        state_provider: provider,
                        already_exists: true,
                    });
                }
                Err(error) if Status::NameDoesNotExist.matches(&error) => {}
                Err(error) => {
                    registry.metadata.release(&lock, false)?;
                    return Err(error);
                }
            }
            registry.metadata.release(&lock, false)?;
            let lock = registry
                .metadata
                .acquire(
                    &name,
                    id,
                    transaction.get_transaction_id(),
                    LockKind::Add,
                    timeout,
                )
                .await?;
            MetadataManager::retain_lock(transaction.as_ref(), &lock)?;
            match replicator.get(&name) {
                Ok(provider) => {
                    return Ok(GetOrAddResult {
                        state_provider: provider,
                        already_exists: true,
                    })
                }
                Err(error) if Status::NameDoesNotExist.matches(&error) => {}
                Err(error) => return Err(error),
            }
            let row = Self::new_row(lock.id(), name, type_name, initialization, 0);
            row.validate()?;
            let provider = registry.state_manager()?.create_provider(&row)?;
            let children = registry.children(provider.clone(), row.id)?;
            registry
                .add_tree(
                    &transaction,
                    row,
                    provider.clone(),
                    children,
                    timeout,
                    &cancellation,
                )
                .await?;
            Ok(GetOrAddResult {
                state_provider: provider,
                already_exists: false,
            })
        }))
    }
    pub(crate) fn remove(
        &self,
        transaction: Arc<dyn Transaction>,
        name: String,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'static, ()> {
        let registry = self.shared();
        own(Box::pin(async move {
            let (_replicator, _activity) = registry.write_entry(transaction.as_ref(), &name)?;
            let (root, provider) = registry.metadata.lookup_metadata(&name)?;
            #[cfg(test)]
            {
                let pause = registry.remove_discovery_pause.lock().unwrap().take();
                if let Some((entered, release)) = pause {
                    entered.complete(Ok(()));
                    release.wait().await.as_ref().clone()?;
                }
            }
            let children = registry.children(provider, root.id)?;
            // StateManager RemoveAsync946–960: parent first, THEN children.
            for child_name in std::iter::once(name).chain(children.into_iter().map(|(r, _)| r.name))
            {
                let row = registry
                    .rows()
                    .into_iter()
                    .find(|r| r.mode == ProviderMode::Active && r.name == child_name)
                    .ok_or_else(|| Status::NameDoesNotExist.error())?;
                let lock = registry
                    .metadata
                    .acquire(
                        &child_name,
                        row.id,
                        transaction.get_transaction_id(),
                        LockKind::Remove,
                        timeout,
                    )
                    .await?;
                MetadataManager::retain_lock(transaction.as_ref(), &lock)?;
                // Native RemoveSingle4365–4429 refreshes the WHOLE metadata
                // object under the acquired write lock, including its new ID.
                let (row, current) = registry.metadata.lookup_metadata(&child_name)?;
                {
                    let state = registry.state_manager()?;
                    let mut entries = state.directory.entries.lock().unwrap();
                    let entry = entries
                        .get_mut(&row.id)
                        .ok_or_else(|| Status::NameDoesNotExist.error())?;
                    if entry.deleting_by.is_some() {
                        return Err(Status::NameDoesNotExist.error());
                    }
                    entry.deleting_by = Some(transaction.get_transaction_id());
                }
                current
                    .prepare_for_remove(transaction.clone(), cancellation.clone())
                    .await?;
                let metadata = row.remove_data()?;
                registry
                    .replicate(transaction.clone(), metadata, None, timeout, &cancellation)
                    .await?;
            }
            Ok(())
        }))
    }
    #[cfg(test)]
    pub(crate) fn events(&self) -> Vec<&'static str> {
        self.events.lock().unwrap().clone()
    }
    async fn copy_row(&self, row: Metadata, copy: bool) -> Result<Vec<CopiedMetadata>> {
        self.metadata.observe_id(row.id);
        let manager = self.state_manager()?;
        let directory = &manager.directory;
        let existing = directory.entries.lock().unwrap().get(&row.id).cloned();
        if let Some(entry) = existing {
            // Native full-copy resurrection reuses the retained object and begins
            // it without another Open/Recover/role; deleted objects remain retained.
            directory.set_mode(row.id, row.mode, None);
            self.metadata.restore_row(&row)?;
            if copy && row.mode == ProviderMode::Active {
                entry.provider.begin_setting_current_state().await?;
            }
            return Ok(vec![CopiedMetadata {
                id: row.id,
                mode: row.mode,
            }]);
        }
        let provider = manager.create_provider(&row)?;
        manager.install(row, provider, copy).await
    }
    pub(crate) async fn cleanup_before(&self, safe: i64) -> Result<()> {
        // StateManager5301–5425 is sequential, retiring each successful object
        // immediately. A later failure must not leave earlier closed objects in
        // the deleted list, nor remove cleanup ownership before actual Close.
        for id in self.metadata.obsolete(safe) {
            self.state_manager()?.retire(id).await?;
        }
        Ok(())
    }
}
impl LocalStateCallbacks for Registry {
    fn prepare(&self, _: i64, metadata: &[RegistryMetadata]) -> Result<()> {
        self.metadata.prepare(metadata)?;
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-prepare");
        Ok(())
    }
    fn perform(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            if let Some(disk) = self.durable.get() {
                disk.checkpoint(Some(self.metadata.prepared())).await?;
            }
            #[cfg(test)]
            self.events.lock().unwrap().push("registry-perform-ready");
            Ok(())
        })
    }
    fn publish(&self) -> Result<()> {
        self.metadata.publish();
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-perform");
        Ok(())
    }
    fn complete(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            if let Some(disk) = self.durable.get() {
                disk.checkpoint(None).await?;
            }
            #[cfg(test)]
            self.events.lock().unwrap().push("registry-complete");
            Ok(())
        })
    }
    fn cleanup(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let safe = self.logging()?.log.inner.provider_cleanup_lsn()?;
            self.cleanup_before(safe).await
        })
    }
    fn get_current_state(
        &self,
        _: i64,
        _: &[RegistryMetadata],
    ) -> Result<Arc<dyn IOperationDataStream>> {
        let rows = self.metadata.snapshot();
        let (operation_segments, operation_bytes) = self
            .logging()?
            .runtime()
            .ok_or_else(|| Status::NotImplemented.error())?
            .copy_limits();
        Ok(Arc::new(Frames {
            packets: registry_codec::encode_copy_with_limits(
                rows,
                &fube_data::Settings {
                    operation_segments,
                    operation_bytes,
                    ..Default::default()
                },
            )?,
            index: Mutex::new(0),
        }))
    }
    fn begin(&self) -> Result<()> {
        self.metadata.begin_copy()?;
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-begin");
        Ok(())
    }
    fn begins_in_set(&self) -> bool {
        true
    }
    fn set(&self, _: i64, data: OperationData) -> ApiFuture<'_, Vec<CopiedMetadata>> {
        let registry = self.shared();
        own(Box::pin(async move {
            match registry_codec::decode_copy(&data)? {
                RegistryPacket::Version => {
                    registry.metadata.accept_version()?;
                    Ok(Vec::new())
                }
                RegistryPacket::Metadata(rows) => {
                    registry.metadata.accept_rows(&rows)?;
                    let mut result = Vec::new();
                    for row in rows {
                        result.extend(registry.copy_row(row, true).await?);
                    }
                    Ok(result)
                }
            }
        }))
    }
    fn end(&self) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            if self.metadata.has_staged() {
                return Err(Status::InvalidOperation.error());
            }
            #[cfg(test)]
            self.events.lock().unwrap().push("registry-end");
            self.notify_rebuilt(|| self.entries(self.metadata.directory()?.as_ref(), true))
        })
    }
}
impl RegistryCallbacks for Registry {
    fn preflight(
        &self,
        metadata: Option<&OperationData>,
        data: Option<&OperationData>,
    ) -> Result<()> {
        let op =
            RegistryOperation::decode(metadata.ok_or_else(|| Status::InvalidParameter.error())?)?;
        if let Change::Insert(insert) = Change::decode(op, data, -1)? {
            if self.logging()?.role() == super::logging_replicator::ProcessingRole::Primary {
                self.metadata.validate_insert(&insert)?;
            }
        }
        Ok(())
    }
    fn apply(
        &self,
        lsn: i64,
        transaction: Arc<dyn TransactionBase>,
        context: ApplyContext,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>> {
        Box::pin(async move {
            if !matches!(
                context,
                ApplyContext::PrimaryRedo
                    | ApplyContext::SecondaryRedo
                    | ApplyContext::RecoveryRedo
                    | ApplyContext::SecondaryFalseProgress
            ) || transaction.get_is_atomic_operation()
            {
                return Err(Status::NotImplemented.error());
            }
            let op = RegistryOperation::decode(
                metadata
                    .as_ref()
                    .ok_or_else(|| Status::InvalidParameter.error())?,
            )?;
            if context == ApplyContext::SecondaryFalseProgress {
                if data.is_some() {
                    return Err(Status::InvalidParameter.error());
                }
                let commit = transaction.get_commit_sequence_number();
                let (parent, provider) = self.metadata.undo(&op, lsn, commit)?;
                let action = if op.kind == ApplyType::Delete {
                    provider
                        .change_role(ReplicaRole::IdleSecondary, Cancellation::default())
                        .await?;
                    ApplyType::Insert
                } else {
                    ApplyType::Delete
                };
                self.notify_change(transaction.as_ref(), action, parent, || Ok(provider))?;
                return Ok(None);
            }
            let change = Change::decode(op, data.as_ref(), lsn)?;
            let id = transaction.get_transaction_id();
            if context == ApplyContext::PrimaryRedo {
                // Primary name locks already belong to the SDK transaction until Dispose.
                self.apply_change(change, context, transaction.as_ref())
                    .await?;
                return Ok(None);
            }
            let commit = transaction.get_commit_sequence_number();
            if self.metadata.replayed(&change, commit)? {
                return Ok(None);
            }
            let (name, provider, kind) = match &change {
                Change::Insert(row) => (&row.name, row.id, LockKind::Add),
                Change::Delete(op, _) => (&op.name, op.id, LockKind::Remove),
            };
            let lock = self
                .metadata
                .acquire(name, provider, id, kind, None)
                .await?;
            // The name may have changed while acquiring. Only a successful
            // mutation transfers this context to OperationProcessor::Unlock.
            let result = match self.metadata.replayed(&change, commit) {
                Ok(false) => {
                    self.apply_change(change, context, transaction.as_ref())
                        .await
                }
                Ok(true) => {
                    self.metadata.release(&lock, true)?;
                    return Ok(None);
                }
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                self.metadata.release(&lock, true)?;
                return Err(error);
            }
            Ok(Some(lock as Arc<dyn OperationContext>))
        })
    }
    fn unlock(&self, context: &dyn OperationContext) -> Result<()> {
        let lock = (context as &dyn std::any::Any)
            .downcast_ref::<RegistryLock>()
            .ok_or_else(|| Status::InvalidParameter.error())?;
        lock.unlock()
    }
}

impl Change {
    fn decode(op: RegistryOperation, data: Option<&OperationData>, lsn: i64) -> Result<Self> {
        match op.kind {
            ApplyType::Delete if data.is_none() => Ok(Self::Delete(op, lsn)),
            ApplyType::Delete => Err(Status::InvalidParameter.error()),
            ApplyType::Insert => {
                let redo =
                    InsertRedo::decode(data.ok_or_else(|| Status::InvalidParameter.error())?)?;
                let mut row = Registry::new_row(
                    op.id,
                    op.name,
                    redo.type_name,
                    redo.initialization,
                    redo.parent,
                );
                row.create_lsn = lsn;
                row.validate()?;
                Ok(Self::Insert(row))
            }
        }
    }
}

impl Registry {
    async fn apply_change(
        &self,
        change: Change,
        context: ApplyContext,
        transaction: &dyn TransactionBase,
    ) -> Result<()> {
        let (action, id, parent) = match change {
            Change::Delete(op, lsn) => (
                ApplyType::Delete,
                op.id,
                self.metadata.soft_delete(&op, lsn)?,
            ),
            Change::Insert(row) => {
                let (id, parent) = (row.id, row.parent);
                match context {
                    ApplyContext::PrimaryRedo => {
                        self.primary_insert(row, transaction.get_transaction_id())
                            .await?
                    }
                    ApplyContext::SecondaryRedo => self.secondary_insert(row).await?,
                    ApplyContext::RecoveryRedo => {
                        return self.state_manager()?.recover_insert(row, transaction).await
                    }
                    _ => return Err(Status::NotImplemented.error()),
                }
                (ApplyType::Insert, id, parent)
            }
        };
        self.notify_change(transaction, action, parent, || {
            Ok(self.metadata.directory()?.entry(id)?.provider)
        })
    }
    async fn primary_insert(&self, row: Metadata, transaction: i64) -> Result<()> {
        let manager = self.state_manager()?;
        let provider = self.metadata.pending_provider(&row, transaction)?;
        let Some(provider) = provider else {
            // Preinitialized source fixtures may replay an existing insertion.
            let _ = self.copy_row(row, false).await?;
            return Ok(());
        };
        manager.install(row, provider, false).await?;
        Ok(())
    }
    async fn secondary_insert(&self, row: Metadata) -> Result<()> {
        let manager = self.state_manager()?;
        let id = row.id;
        let retained = self.metadata.resurrect(&row)?;
        if let Some(provider) = retained {
            manager.resurrect(&provider).await?;
        } else {
            let provider = manager.create_provider(&row)?;
            manager.install(row, provider, false).await?;
        }
        self.metadata.observe_id(id);
        Ok(())
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
