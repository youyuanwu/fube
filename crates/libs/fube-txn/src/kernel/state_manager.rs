// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF StateManager.cpp:103-179,3211-3300,3483-3522,3665-3911,4797-5011.
//! StateManager owns registration, named routing, checkpoint/copy callbacks
//! and provider lifetime. MetadataManager indexes providers and name locks.

use super::{
    checkpoint::await_all, logging_replicator::LoggingReplicator, operation_processor::FaultState,
    registry_codec::Metadata, status::Status,
};
use crate::{
    ApiFuture, Cancellation, FactoryArguments, IStateManagerChangeHandler, IStateProvider2,
    IStateProvider2Factory, ITransactionalReplicator, ProviderWorker, ReplicaRole, Result,
    StateProviderId,
};
use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, RwLock, Weak},
};

type Provider = Arc<dyn IStateProvider2>;

mod metadata_manager;
mod provider;
mod recovery;
mod registry;
pub(super) use metadata_manager::MetadataManager;
use provider::AggregateCheckpoint;
pub use provider::ProviderMode;
pub(crate) use provider::REGISTRY_ID;
pub(super) use provider::{CopiedMetadata, ProviderEntry};
#[cfg(test)]
pub(super) use provider::{LocalStateCallbacks, NamedContext, RegistryCallbacks, RegistryMetadata};
pub use recovery::RecoveredProviders;
pub(super) use registry::DurableRegistry;
pub(crate) use registry::RegistrySettings;

pub(crate) struct StateManager {
    weak: Weak<Self>,
    replicator: Weak<dyn ITransactionalReplicator>,
    logging: OnceLock<Weak<LoggingReplicator>>,
    pub(crate) faults: Arc<FaultState>,
    pub(super) metadata: Arc<MetadataManager>,
    pub(super) durable: OnceLock<Arc<DurableRegistry>>,
    change_handler: Mutex<Option<Arc<dyn IStateManagerChangeHandler>>>,
    snapshot_lock: RwLock<()>,
    checkpoint: Mutex<AggregateCheckpoint>,
    copy_progress: Mutex<Option<Vec<StateProviderId>>>,
    factory: Option<Arc<dyn IStateProvider2Factory>>,
    worker: ProviderWorker,
    identity: (uuid::Uuid, i64),
    pub(super) work_folder: PathBuf,
    opened: Mutex<Vec<(StateProviderId, Provider)>>,
    #[cfg(test)]
    callbacks: OnceLock<provider::ControlledCallbacks>,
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

impl StateManager {
    // StateManager::CreateReplicaFolderPath uses Guid::ToString('N').
    pub(super) fn replica_folder(work: &Path, (partition, replica): (uuid::Uuid, i64)) -> PathBuf {
        work.join(format!("{}_{replica}", partition.simple()))
    }

    pub(super) fn ensure_replica_folder(&self) -> Result<()> {
        Self::ensure_directory(&self.work_folder)
    }

    fn ensure_directory(folder: &Path) -> Result<()> {
        match fs::DirBuilder::new().mode(0o700).create(folder) {
            Ok(()) => fs::File::open(folder.parent().ok_or(crate::Error::InvalidInput(
                "missing application work directory",
            ))?)?
            .sync_all()?,
            Err(e)
                if e.kind() == io::ErrorKind::AlreadyExists
                    && folder.symlink_metadata()?.is_dir() => {}
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    fn provider_folder_id(name: &std::ffi::OsStr) -> Option<StateProviderId> {
        let id = name.to_str()?.parse::<i64>().ok()?;
        (id != 0 && id != REGISTRY_ID && name == id.to_string().as_str()).then_some(id)
    }

    fn delete_provider_folder(root: &Path, id: StateProviderId) -> Result<()> {
        let path = root.join(id.to_string());
        match path.symlink_metadata() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
            Ok(meta) if !meta.is_dir() => {
                return Err(crate::Error::InvalidInput(
                    "invalid provider work directory",
                ))
            }
            Ok(_) => {}
        }
        fs::remove_dir_all(path)?;
        fs::File::open(root)?.sync_all()?;
        Ok(())
    }

    pub(super) fn delete_work_folder(
        &self,
        files: Option<&crate::storage::CheckpointFiles>,
    ) -> Result<()> {
        let Some(files) = files else {
            return match self.work_folder.symlink_metadata() {
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e.into()),
                Ok(_) => Err(crate::Error::InvalidInput(
                    "unexpected replica work directory",
                )),
            };
        };
        files.clean_for_removal(&self.work_folder)?;
        // Never recurse over the application's shared work directory. Only
        // provider-ID subdirectories belong to this replica.
        for entry in fs::read_dir(&self.work_folder)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir()
                || Self::provider_folder_id(&entry.file_name()).is_none()
            {
                return Err(crate::Error::InvalidInput("unexpected replica work entry"));
            }
            fs::remove_dir_all(entry.path())?;
        }
        fs::remove_dir(&self.work_folder)?;
        Ok(())
    }

    pub(super) fn new(
        replicator: Weak<dyn ITransactionalReplicator>,
        metadata: Arc<MetadataManager>,
        factory: Option<Arc<dyn IStateProvider2Factory>>,
        worker: ProviderWorker,
        identity: (uuid::Uuid, i64),
        work_folder: PathBuf,
    ) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            logging: OnceLock::new(),
            faults: Arc::default(),
            metadata,
            durable: OnceLock::new(),
            change_handler: Mutex::default(),
            snapshot_lock: RwLock::default(),
            checkpoint: Mutex::default(),
            copy_progress: Mutex::default(),
            replicator,
            factory,
            worker,
            identity,
            work_folder,
            opened: Mutex::new(Vec::new()),
            #[cfg(test)]
            callbacks: OnceLock::new(),
            #[cfg(test)]
            events: Mutex::default(),
            #[cfg(test)]
            remove_discovery_pause: Mutex::default(),
        })
    }

    pub(super) fn shared(&self) -> Arc<Self> {
        self.weak.upgrade().expect("shared StateManager")
    }

    pub(super) fn bind_logging(&self, logging: Weak<LoggingReplicator>) {
        self.logging
            .set(logging)
            .expect("logging replicator already bound");
    }

    pub(super) fn bound_manager(&self) -> Option<Arc<LoggingReplicator>> {
        self.logging.get().and_then(Weak::upgrade)
    }

    pub(super) fn logging(&self) -> Result<Arc<LoggingReplicator>> {
        self.bound_manager()
            .ok_or_else(|| Status::ObjectClosed.error())
    }

    pub(super) fn replicator(&self) -> Result<Arc<dyn ITransactionalReplicator>> {
        self.replicator
            .upgrade()
            .ok_or_else(|| Status::ObjectClosed.error())
    }

    fn ensure_work_folder(root: &Path, id: StateProviderId) -> Result<()> {
        Self::ensure_directory(&root.join(id.to_string()))
    }

    pub(super) fn create_provider(&self, row: &Metadata) -> Result<Provider> {
        self.create_provider_with_worker(row, &self.worker)
    }

    fn create_provider_with_worker(
        &self,
        row: &Metadata,
        worker: &ProviderWorker,
    ) -> Result<Provider> {
        self.factory
            .as_ref()
            .ok_or_else(|| Status::NotImplemented.error())?
            .create(&FactoryArguments {
                name: row.name.clone(),
                state_provider_id: row.id,
                type_name: row.type_name.clone(),
                partition_id: self.identity.0,
                replica_id: self.identity.1,
                initialization_parameters: row.initialization.clone(),
                worker: worker.clone(),
            })
    }

    fn initialize(
        &self,
        id: StateProviderId,
        provider: &Provider,
        children: &[Provider],
    ) -> Result<()> {
        provider.initialize(
            self.replicator.clone(),
            &self.work_folder.join(id.to_string()),
            (!children.is_empty()).then_some(children),
        )
    }

    pub(super) async fn open(
        &self,
        supplied: &[(StateProviderId, Provider)],
        cancellation: Cancellation,
    ) -> Result<()> {
        let mut objects = supplied.iter().cloned().collect::<BTreeMap<_, _>>();
        let rows = self.rows();
        for row in &rows {
            if let std::collections::btree_map::Entry::Vacant(entry) = objects.entry(row.id) {
                entry.insert(self.create_provider(row)?);
            }
        }
        let mut ordered = Self::initialization_order(&rows);
        for (_, row) in &ordered {
            let children = rows
                .iter()
                .filter(|r| r.parent == row.id)
                .map(|r| objects[&r.id].clone())
                .collect::<Vec<_>>();
            let declared = objects[&row.id].get_children(&row.name)?;
            if declared.iter().any(|d| {
                !rows
                    .iter()
                    .any(|r| r.parent == row.id && r.name == d.name && r.type_name == d.type_name)
            }) {
                return Err(Status::NotImplemented.error());
            }
            self.initialize(row.id, &objects[&row.id], &children)?;
        }
        ordered.sort_by_key(|(depth, _)| *depth);
        for (_, row) in ordered {
            let provider = &objects[&row.id];
            self.open_tracked(row, provider, cancellation.clone())
                .await?;
            if row.mode == ProviderMode::Active {
                provider.recover_checkpoint(cancellation.clone()).await?;
            }
        }
        Ok(())
    }

    fn initialization_order(rows: &[Metadata]) -> Vec<(usize, &Metadata)> {
        // Initial metadata has already been checked for missing parents and cycles.
        let mut ordered = rows
            .iter()
            .map(|row| {
                let mut depth = 0;
                let mut parent = row.parent;
                while parent != 0 {
                    parent = rows
                        .iter()
                        .find(|r| r.id == parent)
                        .expect("validated parent")
                        .parent;
                    depth += 1;
                }
                (depth, row)
            })
            .collect::<Vec<_>>();
        ordered.sort_by_key(|(depth, _)| std::cmp::Reverse(*depth));
        ordered
    }

    fn adopt(&self, row: &Metadata, provider: &Provider) -> Result<()> {
        let mut opened = self.opened.lock().unwrap();
        if opened.len() >= 128 {
            return Err(Status::InsufficientResources.error());
        }
        if opened.iter().any(|(id, _)| *id == row.id) {
            return Err(Status::InvalidOperation.error());
        }
        opened.push((row.id, provider.clone()));
        self.metadata.entries.lock().unwrap().insert(
            row.id,
            ProviderEntry {
                provider: provider.clone(),
                mode: row.mode,
                deleting_by: None,
            },
        );
        Ok(())
    }

    async fn close_one(provider: &Provider, cancellation: Cancellation) {
        if provider.close(cancellation).await.is_err() {
            provider.abort();
        }
    }

    async fn open_tracked(
        &self,
        row: &Metadata,
        provider: &Provider,
        cancellation: Cancellation,
    ) -> Result<()> {
        provider.open(cancellation).await?;
        if let Err(error) = self.adopt(row, provider) {
            Self::close_one(provider, Cancellation::default()).await;
            return Err(error);
        }
        Ok(())
    }

    async fn open_for_redo(&self, row: &Metadata, provider: &Provider) -> Result<()> {
        provider.open(Cancellation::default()).await?;
        let ready = async {
            provider.recover_checkpoint(Cancellation::default()).await?;
            let role = self.replicator()?.get_role();
            match role {
                ReplicaRole::ActiveSecondary => {
                    provider
                        .change_role(ReplicaRole::IdleSecondary, Cancellation::default())
                        .await?;
                }
                ReplicaRole::Primary | ReplicaRole::IdleSecondary => {}
                _ => return Err(Status::InvalidOperation.error()),
            }
            provider.change_role(role, Cancellation::default()).await?;
            self.adopt(row, provider)
        }
        .await;
        if ready.is_err() {
            Self::close_one(provider, Cancellation::default()).await;
        }
        ready
    }

    pub(super) async fn install(
        &self,
        row: Metadata,
        provider: Provider,
        copy: bool,
    ) -> Result<Vec<CopiedMetadata>> {
        if self.replicator()?.get_has_persisted_state() {
            let root = self.work_folder.clone();
            let id = row.id;
            tokio::task::spawn_blocking(move || Self::ensure_work_folder(&root, id))
                .await
                .map_err(|_| crate::Error::Closed.uncertain())??;
        }
        let tree = self.stage(row, provider)?;
        let mut installed = Vec::new();
        for (row, provider) in tree {
            // Full copy adopts immediately after Open. Redo must instead
            // close on Recover/ChangeRole failure before returning to Apply.
            if copy {
                self.open_tracked(&row, &provider, Cancellation::default())
                    .await?;
            } else {
                self.open_for_redo(&row, &provider).await?;
            }
            let metadata = CopiedMetadata {
                id: row.id,
                mode: row.mode,
            };
            self.metadata.publish_provider(row);
            if copy && metadata.mode == ProviderMode::Active {
                provider.recover_checkpoint(Cancellation::default()).await?;
                provider
                    .change_role(ReplicaRole::IdleSecondary, Cancellation::default())
                    .await?;
                provider.begin_setting_current_state().await?;
            }
            installed.push(metadata);
        }
        Ok(installed)
    }

    fn stage(&self, row: Metadata, provider: Provider) -> Result<Vec<(Metadata, Provider)>> {
        let manager = &self.metadata;
        self.initialize(row.id, &provider, &manager.staged_children(row.id))?;
        manager.stage(row, provider)
    }

    pub(super) async fn resurrect(&self, provider: &Provider) -> Result<()> {
        provider.begin_setting_current_state().await?;
        provider
            .end_setting_current_state(Cancellation::default())
            .await?;
        if self.replicator()?.get_role() == ReplicaRole::ActiveSecondary {
            provider
                .change_role(ReplicaRole::ActiveSecondary, Cancellation::default())
                .await?;
        }
        Ok(())
    }

    async fn change_roles(
        providers: &[Provider],
        role: ReplicaRole,
        cancellation: &Cancellation,
    ) -> Result<()> {
        await_all(
            providers
                .iter()
                .map(|provider| {
                    let provider = provider.clone();
                    let cancellation = cancellation.clone();
                    Box::pin(async move { provider.change_role(role, cancellation).await })
                        as ApiFuture<'static, ()>
                })
                .collect(),
        )
        .await
    }

    pub(super) async fn change_provider_roles(
        &self,
        role: ReplicaRole,
        cancellation: Cancellation,
    ) -> Result<()> {
        let mut active = Vec::new();
        let mut deleted = Vec::new();
        for entry in self.metadata.entries.lock().unwrap().values() {
            if entry.mode == ProviderMode::Active {
                active.push(entry.provider.clone());
            } else if role == ReplicaRole::None {
                deleted.push(entry.provider.clone());
            }
        }
        Self::change_roles(&active, role, &cancellation).await?;
        if role != ReplicaRole::None {
            return Ok(());
        }
        Self::change_roles(&deleted, role, &cancellation).await?;
        await_all(
            active
                .into_iter()
                .chain(deleted)
                .map(|provider| {
                    let cancellation = cancellation.clone();
                    Box::pin(async move { provider.remove_state(cancellation).await })
                        as ApiFuture<'static, ()>
                })
                .collect(),
        )
        .await
    }

    pub(super) async fn retire(&self, id: StateProviderId) -> Result<()> {
        let entry = self.metadata.entry(id)?;
        if entry.mode == ProviderMode::Active {
            return Err(Status::InvalidOperation.error());
        }
        let provider = entry.provider;
        provider
            .change_role(ReplicaRole::None, Cancellation::default())
            .await?;
        provider.remove_state(Cancellation::default()).await?;
        Self::close_one(&provider, Cancellation::default()).await;
        self.metadata.entries.lock().unwrap().remove(&id);
        self.opened
            .lock()
            .unwrap()
            .retain(|(opened, _)| *opened != id);
        self.retire_checkpoint_metadata(id);
        self.metadata.retire(id);
        if let Some(disk) = self.durable.get() {
            let disk = disk.clone();
            let root = self.work_folder.clone();
            tokio::task::spawn_blocking(move || -> Result<()> {
                let files = disk.files.lock().unwrap();
                let files = files.as_ref().ok_or(crate::Error::Closed)?;
                files.check_directory(&root)?;
                // Native TryDeleteStateProviderWorkDirectory is best-effort
                // after Close. Recovery retries unreferenced folders.
                if let Err(error) = Self::delete_provider_folder(&root, id) {
                    eprintln!("State Manager: failed to delete retired provider {id}: {error}");
                }
                Ok(())
            })
            .await
            .map_err(|_| crate::Error::Closed.uncertain())??;
        }
        Ok(())
    }

    pub(super) async fn close(&self, cancellation: Cancellation) -> Result<()> {
        let opened = std::mem::take(&mut *self.opened.lock().unwrap());
        let result = await_all(
            opened
                .into_iter()
                .map(|(_, provider)| {
                    let cancellation = cancellation.clone();
                    Box::pin(async move {
                        Self::close_one(&provider, cancellation).await;
                        Ok(())
                    }) as ApiFuture<'static, ()>
                })
                .collect(),
        )
        .await;
        self.release_checkpoint();
        result
    }

    async fn close_standalone(&self) {
        // Unlike hosted Close, this future can be dropped mid-callback.
        // Keep each provider tracked until its Close or Abort has finished.
        loop {
            let next = self.opened.lock().unwrap().last().cloned();
            let Some((_, provider)) = next else { return };
            Self::close_one(&provider, Cancellation::default()).await;
            self.opened.lock().unwrap().pop();
        }
    }

    pub(super) fn abort(&self) {
        let opened = std::mem::take(&mut *self.opened.lock().unwrap());
        for (_, provider) in opened.into_iter().rev() {
            provider.abort();
        }
        self.release_checkpoint();
    }

    fn release_checkpoint(&self) {
        if let Some(disk) = self.durable.get() {
            disk.files.lock().unwrap().take();
        }
    }
}

impl Drop for StateManager {
    fn drop(&mut self) {
        self.abort();
    }
}
