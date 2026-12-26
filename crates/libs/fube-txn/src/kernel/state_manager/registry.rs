// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! StateManager provider map, registry replay, checkpoints and copy.
//! StateManager.cpp:217-960,2092-2420,4074-4530,5264-5425.
use super::{
    metadata_manager::{Change, LockKind, MetadataManager, RegistryLock},
    provider::{CopiedMetadata, ProviderMode, RegistryMetadata},
    StateManager,
};
use crate::kernel::{
    logging_replicator::{CleanupEntry, ProcessingRole},
    registry_codec::{self, ApplyType, InsertRedo, Metadata, RegistryOperation, RegistryPacket},
    status::Status,
    transaction::own,
};
use crate::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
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
pub(in crate::kernel) struct DurableRegistry {
    pub(in crate::kernel) files: Mutex<Option<storage::StateManagerCheckpoint>>,
    pub(in crate::kernel) marked: Mutex<Option<(storage::PhysicalRecord, bool)>>,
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
impl StateManager {
    pub(in crate::kernel) fn set_change_handler(
        &self,
        handler: Option<Arc<dyn IStateManagerChangeHandler>>,
    ) {
        let _previous = std::mem::replace(&mut *self.change_handler.lock().unwrap(), handler);
    }
    pub(super) fn notify_rebuilt(
        &self,
        entries: impl FnOnce() -> Result<Vec<StateProviderEntry>>,
    ) -> Result<()> {
        let handler = self.change_handler.lock().unwrap().clone();
        if let Some(handler) = handler {
            let source = self.replicator()?;
            handler.on_rebuilt(source.as_ref(), Enumerator::snapshot(entries()?).as_ref())?;
        }
        Ok(())
    }
    pub(super) fn notify_change(
        &self,
        transaction: &dyn ITransaction,
        action: ApplyType,
        parent: i64,
        provider: impl FnOnce() -> Result<Arc<dyn IStateProvider2>>,
    ) -> Result<()> {
        if parent != 0 {
            return Ok(());
        }
        let handler = self.change_handler.lock().unwrap().clone();
        if let Some(handler) = handler {
            let source = self.replicator()?;
            let provider = provider()?;
            let name = provider.get_name();
            match action {
                ApplyType::Insert => {
                    handler.on_added(source.as_ref(), transaction, name, provider.as_ref())?
                }
                ApplyType::Delete => {
                    handler.on_removed(source.as_ref(), transaction, name, provider.as_ref())?
                }
            }
        }
        Ok(())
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
        let replicator = self.replicator()?;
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
    fn entries(&self, parents_only: bool) -> Result<Vec<StateProviderEntry>> {
        self.rows()
            .into_iter()
            .filter(|row| row.mode == ProviderMode::Active && (!parents_only || row.parent == 0))
            .map(|row| Ok((row.name, self.metadata.entry(row.id)?.provider)))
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
                let child = self.create_provider(&row)?;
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
                Err(error) if crate::kernel::status::retryable(&error) => {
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
    fn readable(&self) -> Result<()> {
        let logging = self.logging()?;
        logging.gate()?;
        if logging.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        let source = self.replicator()?;
        let status = source.get_stateful_partition().get_read_status()?;
        if status == ServicePartitionAccessStatus::Granted
            || (logging.replica_role() == ReplicaRole::ActiveSecondary && source.get_is_readable())
        {
            Ok(())
        } else {
            Err(Status::NotReadable.error())
        }
    }
}

impl IStateProviderMap for StateManager {
    fn get(&self, name: &str) -> Result<Arc<dyn IStateProvider2>> {
        let _activity = self.logging()?.cleanup_entry()?;
        Self::validate_name(name)?;
        self.readable()?;
        self.lookup(name)
    }
    fn create_enumerator(&self, parents_only: bool) -> Result<Arc<dyn IStateProviderEnumerator>> {
        let _activity = self.logging()?.cleanup_entry()?;
        self.readable()?;
        Ok(Enumerator::snapshot(self.entries(parents_only)?))
    }
    fn add(
        &self,
        transaction: Arc<dyn Transaction>,
        name: String,
        type_name: String,
        initialization: Option<OperationData>,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, ()> {
        let manager = self.shared();
        own(Box::pin(async move {
            let (_replicator, _activity) = manager.write_entry(transaction.as_ref(), &name)?;
            let mut row = Self::new_row(
                manager.metadata.next_id()?,
                name,
                type_name,
                initialization,
                0,
            );
            row.validate()?;
            let provider = manager.create_provider(&row)?;
            let mut children = manager.children(provider.clone(), row.id)?;
            let lock = manager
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
            manager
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
    fn get_or_add(
        &self,
        transaction: Arc<dyn Transaction>,
        name: String,
        type_name: String,
        initialization: Option<OperationData>,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, GetOrAddResult> {
        let manager = self.shared();
        own(Box::pin(async move {
            let (_replicator, _activity) = manager.write_entry(transaction.as_ref(), &name)?;
            let id = manager.metadata.next_id()?;
            let lock = manager
                .metadata
                .acquire(
                    &name,
                    id,
                    transaction.get_transaction_id(),
                    LockKind::Read,
                    timeout,
                )
                .await?;
            match manager.get(&name) {
                Ok(provider) => {
                    MetadataManager::retain_lock(transaction.as_ref(), &lock)?;
                    return Ok(GetOrAddResult {
                        state_provider: provider,
                        already_exists: true,
                    });
                }
                Err(error) if Status::NameDoesNotExist.matches(&error) => {}
                Err(error) => {
                    manager.metadata.release(&lock, false)?;
                    return Err(error);
                }
            }
            manager.metadata.release(&lock, false)?;
            let lock = manager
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
            match manager.get(&name) {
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
            let provider = manager.create_provider(&row)?;
            let children = manager.children(provider.clone(), row.id)?;
            manager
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
    fn remove(
        &self,
        transaction: Arc<dyn Transaction>,
        name: String,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, ()> {
        let manager = self.shared();
        own(Box::pin(async move {
            let (_replicator, _activity) = manager.write_entry(transaction.as_ref(), &name)?;
            let (root, provider) = manager.metadata.lookup_metadata(&name)?;
            #[cfg(test)]
            {
                let pause = manager.remove_discovery_pause.lock().unwrap().take();
                if let Some((entered, release)) = pause {
                    entered.complete(Ok(()));
                    release.wait().await.as_ref().clone()?;
                }
            }
            let children = manager.children(provider, root.id)?;
            // StateManager RemoveAsync946–960: parent first, THEN children.
            for child_name in std::iter::once(name).chain(children.into_iter().map(|(r, _)| r.name))
            {
                let row = manager
                    .rows()
                    .into_iter()
                    .find(|r| r.mode == ProviderMode::Active && r.name == child_name)
                    .ok_or_else(|| Status::NameDoesNotExist.error())?;
                let lock = manager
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
                let (row, current) = manager.metadata.lookup_metadata(&child_name)?;
                {
                    let mut entries = manager.metadata.entries.lock().unwrap();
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
                manager
                    .replicate(transaction.clone(), metadata, None, timeout, &cancellation)
                    .await?;
            }
            Ok(())
        }))
    }
}
impl StateManager {
    #[cfg(test)]
    pub(crate) fn events(&self) -> Vec<&'static str> {
        self.events.lock().unwrap().clone()
    }
    async fn copy_row(&self, row: Metadata, copy: bool) -> Result<Vec<CopiedMetadata>> {
        self.metadata.observe_id(row.id);
        let existing = self.metadata.entries.lock().unwrap().get(&row.id).cloned();
        if let Some(entry) = existing {
            // Native full-copy resurrection reuses the retained object and begins
            // it without another Open/Recover/role; deleted objects remain retained.
            self.metadata.set_mode(row.id, row.mode, None);
            self.metadata.restore_row(&row)?;
            if copy && row.mode == ProviderMode::Active {
                entry.provider.begin_setting_current_state().await?;
            }
            return Ok(vec![CopiedMetadata {
                id: row.id,
                mode: row.mode,
            }]);
        }
        let provider = self.create_provider(&row)?;
        self.install(row, provider, copy).await
    }
    pub(crate) async fn cleanup_before(&self, safe: i64) -> Result<()> {
        // StateManager5301–5425 is sequential, retiring each successful object
        // immediately. A later failure must not leave earlier closed objects in
        // the deleted list, nor remove cleanup ownership before actual Close.
        for id in self.metadata.obsolete(safe) {
            self.retire(id).await?;
        }
        Ok(())
    }
}
impl StateManager {
    pub(super) fn prepare_local_checkpoint(
        &self,
        _lsn: i64,
        metadata: &[RegistryMetadata],
    ) -> Result<()> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks.local()?.prepare(_lsn, metadata);
        }
        self.metadata.prepare(metadata)?;
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-prepare");
        Ok(())
    }
    pub(super) async fn perform_local_checkpoint(&self, _cancel: Cancellation) -> Result<()> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks.local()?.perform(_cancel).await;
        }
        if let Some(disk) = self.durable.get() {
            disk.checkpoint(Some(self.metadata.prepared())).await?;
        }
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-perform-ready");
        Ok(())
    }
    pub(super) fn publish_local_checkpoint(&self) {
        #[cfg(test)]
        if self.callbacks.get().is_some() {
            return;
        }
        self.metadata.publish();
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-perform");
    }
    pub(super) async fn complete_local_checkpoint(&self, _cancel: Cancellation) -> Result<()> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            let local = callbacks.local()?;
            local.complete(_cancel.clone()).await?;
            return local.cleanup(_cancel).await;
        }
        if let Some(disk) = self.durable.get() {
            disk.checkpoint(None).await?;
        }
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-complete");
        let safe = self.logging()?.log.inner.provider_cleanup_lsn()?;
        self.cleanup_before(safe).await
    }
    pub(super) fn get_local_state(
        &self,
        _target: i64,
        _metadata: &[RegistryMetadata],
    ) -> Result<Arc<dyn IOperationDataStream>> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks.local()?.get_local_state(_target, _metadata);
        }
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
    pub(super) fn begin_local_copy(&self) -> Result<()> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks.local()?.begin();
        }
        self.metadata.begin_copy()?;
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-begin");
        Ok(())
    }
    pub(super) async fn set_local_state(
        &self,
        _number: i64,
        data: OperationData,
    ) -> Result<Vec<CopiedMetadata>> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks.local()?.set(_number, data).await;
        }
        match registry_codec::decode_copy(&data)? {
            RegistryPacket::Version => {
                self.metadata.accept_version()?;
                Ok(Vec::new())
            }
            RegistryPacket::Metadata(rows) => {
                self.metadata.accept_rows(&rows)?;
                let mut result = Vec::new();
                for row in rows {
                    result.extend(self.copy_row(row, true).await?);
                }
                Ok(result)
            }
        }
    }
    pub(super) async fn end_local_copy(&self) -> Result<()> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks.local()?.end().await;
        }
        if self.metadata.has_staged() {
            return Err(Status::InvalidOperation.error());
        }
        #[cfg(test)]
        self.events.lock().unwrap().push("registry-end");
        self.notify_rebuilt(|| self.entries(true))
    }
}
impl StateManager {
    pub(super) fn preflight(
        &self,
        metadata: Option<&OperationData>,
        data: Option<&OperationData>,
    ) -> Result<()> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks.registry()?.preflight(metadata, data);
        }
        let op =
            RegistryOperation::decode(metadata.ok_or_else(|| Status::InvalidParameter.error())?)?;
        if let Change::Insert(insert) = Change::decode(op, data, -1)? {
            if self.logging()?.role() == ProcessingRole::Primary {
                self.metadata.validate_insert(&insert)?;
            }
        }
        Ok(())
    }
    pub(in crate::kernel) async fn apply_local(
        &self,
        lsn: i64,
        transaction: Arc<dyn Transaction>,
        context: ApplyContext,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> Result<Option<Arc<dyn OperationContext>>> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks
                .registry()?
                .apply_local(lsn, transaction, context, metadata, data)
                .await;
        }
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
    }
    pub(super) fn unlock_local(&self, context: &dyn OperationContext) -> Result<()> {
        #[cfg(test)]
        if let Some(callbacks) = self.callbacks.get() {
            return callbacks.registry()?.unlock_local(context);
        }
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
                let mut row = StateManager::new_row(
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

impl StateManager {
    async fn apply_change(
        &self,
        change: Change,
        context: ApplyContext,
        transaction: &dyn Transaction,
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
                        return self.recover_insert(row, transaction).await
                    }
                    _ => return Err(Status::NotImplemented.error()),
                }
                (ApplyType::Insert, id, parent)
            }
        };
        self.notify_change(transaction, action, parent, || {
            Ok(self.metadata.entry(id)?.provider)
        })
    }
    async fn primary_insert(&self, row: Metadata, transaction: i64) -> Result<()> {
        let provider = self.metadata.pending_provider(&row, transaction)?;
        let Some(provider) = provider else {
            // Preinitialized source fixtures may replay an existing insertion.
            let _ = self.copy_row(row, false).await?;
            return Ok(());
        };
        self.install(row, provider, false).await?;
        Ok(())
    }
    async fn secondary_insert(&self, row: Metadata) -> Result<()> {
        let id = row.id;
        let retained = self.metadata.resurrect(&row)?;
        if let Some(provider) = retained {
            self.resurrect(&provider).await?;
        } else {
            let provider = self.create_provider(&row)?;
            self.install(row, provider, false).await?;
        }
        self.metadata.observe_id(id);
        Ok(())
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
