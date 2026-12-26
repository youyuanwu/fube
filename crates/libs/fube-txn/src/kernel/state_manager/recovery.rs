// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! StateManager.cpp:2421-2750,2982-3060,3160-3210,3462-3482,3524-3584.
//! Hosted and standalone State Managers share checkpoint restoration and redo.

use super::{Metadata, Provider, ProviderDirectory, ProviderMode, Registry, StateManager};
use crate::{
    kernel::{operation_processor::OperationProcessor, registry_codec::ApplyType},
    storage::{CheckpointFiles, RecoveryPlan, StateManagerCheckpoint},
    ApplyContext, Cancellation, Error, IStateProvider2, IStateProvider2Factory,
    ITransactionalReplicator, ProviderWorker, Result, TransactionBase,
};
use std::{path::Path, sync::Arc};
use uuid::Uuid;

/// Open providers recovered into an isolated State Manager. Explicitly
/// [`close`](Self::close) when finished. Drop aborts remaining open providers.
pub struct RecoveredProviders {
    manager: Arc<StateManager>,
    _checkpoint: StateManagerCheckpoint,
    _replicator: Arc<dyn ITransactionalReplicator>,
}

impl RecoveredProviders {
    /// Restore registry files, open providers and replay committed operations.
    /// Supply a live replicator for the same replica. It is held strongly here and
    /// passed weakly to Initialize; its own role and registry are not changed.
    /// File access is blocking, so run off the service reactor. This call does
    /// not mark CompleteCheckpoint or Recovered in the log.
    pub async fn recover(
        directory: &Path,
        partition: Uuid,
        replica: i64,
        plan: &RecoveryPlan<'_>,
        replicator: Arc<dyn ITransactionalReplicator>,
        factory: Arc<dyn IStateProvider2Factory>,
    ) -> Result<Self> {
        let work_folder = directory.canonicalize()?;
        let checkpoint = StateManagerCheckpoint::recover(&work_folder, partition, replica, plan)?;
        let registry = Registry::new(Some(checkpoint.metadata().to_vec()), &[])?;
        let directory = ProviderDirectory::preinitialized([], Some(registry.clone()))?;
        registry.metadata.bind(&directory);
        let manager = StateManager::new(
            Arc::downgrade(&replicator),
            registry,
            directory,
            Some(factory),
            Default::default(),
            (partition, replica),
            work_folder,
        );
        let recovered = Self {
            manager,
            _checkpoint: checkpoint,
            _replicator: replicator,
        };
        recovered
            .manager
            .recover_providers(plan, !recovered._checkpoint.initialized_empty)
            .await?;
        Ok(recovered)
    }

    /// Lookup by active URI in the recovered map, excluding soft deletes.
    pub fn get(&self, name: &str) -> Result<Arc<dyn IStateProvider2>> {
        self.manager.registry.lookup(name)
    }

    /// Snapshot after redo, including retained deleted rows.
    pub fn metadata(&self) -> Vec<Metadata> {
        self.manager.registry.rows()
    }

    /// Close all opened objects, falling back to Abort on a failed Close.
    pub async fn close(self) {
        self.manager.close_standalone().await;
    }
}

impl StateManager {
    pub(in crate::kernel) async fn resume_removal(&self) -> Result<Option<CheckpointFiles>> {
        match self.work_folder.symlink_metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
            Ok(meta) if !meta.is_dir() => {
                return Err(Error::InvalidInput("invalid replica work directory"))
            }
            Ok(_) => {}
        }
        let (files, rows) = StateManagerCheckpoint::open_for_removal(
            &self.work_folder,
            self.identity.0,
            self.identity.1,
        )?;
        self.registry.metadata.restore(rows)?;
        let mut worker = self.worker.clone();
        worker.removing_state = true;
        self.restore_checkpoint(false, files.current()?.is_some(), &worker)
            .await?;
        Ok(Some(files))
    }

    pub(in crate::kernel) fn recover_registry(
        &self,
        plan: &RecoveryPlan<'_>,
    ) -> Result<StateManagerCheckpoint> {
        let files = StateManagerCheckpoint::recover(
            &self.work_folder,
            self.identity.0,
            self.identity.1,
            plan,
        )?;
        self.registry.metadata.restore(files.metadata().to_vec())?;
        Ok(files)
    }

    // StateManager.cpp:3572,5443. Only the hosted replica owns this directory.
    // A provider inserted after the checkpoint must start clean on redo.
    pub(in crate::kernel) fn remove_unreferenced(
        &self,
        files: &StateManagerCheckpoint,
    ) -> Result<()> {
        files.check_directory(&self.work_folder)?;
        for entry in std::fs::read_dir(&self.work_folder)? {
            let entry = entry?;
            let Some(id) = Self::provider_folder_id(&entry.file_name()) else {
                continue;
            };
            if entry.file_type()?.is_dir() && !files.metadata().iter().any(|row| row.id == id) {
                Self::delete_provider_folder(&self.work_folder, id)?;
            }
        }
        Ok(())
    }

    pub(in crate::kernel) async fn recover_providers(
        &self,
        plan: &RecoveryPlan<'_>,
        rebuilt: bool,
    ) -> Result<()> {
        let mut worker = self.worker.clone();
        worker.completing_copy = plan.completing_first_checkpoint()?;
        self.restore_checkpoint(plan.info().complete_checkpoint.is_none(), rebuilt, &worker)
            .await?;
        for batch in plan.commits() {
            let batch = batch?;
            if let Some(id) = batch.covered_transaction() {
                OperationProcessor::notify_covered_commit(&self.directory, id)?;
                continue;
            }
            OperationProcessor::process_streamed_batch(
                &self.directory,
                ApplyContext::RecoveryRedo,
                batch,
            )
            .await?;
            if self.registry.metadata.has_staged() {
                return Err(Error::InvalidInput(
                    "incomplete recovered provider hierarchy",
                ));
            }
        }
        Ok(())
    }

    fn stage_recovered(
        &self,
        row: Metadata,
        worker: &ProviderWorker,
    ) -> Result<Vec<(Metadata, Provider)>> {
        let provider = self.create_provider_with_worker(&row, worker)?;
        if provider.get_name() != row.name {
            return Err(Error::InvalidInput("recovered provider name mismatch"));
        }
        Self::ensure_work_folder(&self.work_folder, row.id)?;
        self.stage(row, provider)
    }

    async fn restore_checkpoint(
        &self,
        complete: bool,
        rebuilt: bool,
        worker: &ProviderWorker,
    ) -> Result<()> {
        let mut rows = self.registry.rows();
        rows.sort_by(|a, b| b.name.encode_utf16().cmp(a.name.encode_utf16()));
        let mut tree = Vec::new();
        for (_, row) in Self::initialization_order(&rows) {
            tree.extend(self.stage_recovered(row.clone(), worker)?);
        }
        if tree.len() != rows.len() {
            return Err(Error::InvalidInput(
                "incomplete checkpoint provider hierarchy",
            ));
        }
        // StateManager.cpp:3576. Subscribers can attach provider handlers
        // before the providers themselves open and recover.
        if rebuilt {
            self.registry.notify_rebuilt(|| {
                Ok(tree
                    .iter()
                    .filter(|(row, _)| row.parent == 0 && row.mode == ProviderMode::Active)
                    .map(|(row, provider)| (row.name.clone(), provider.clone()))
                    .collect())
            })?;
        }
        for (row, provider) in &tree {
            self.open_tracked(row, provider, Cancellation::default())
                .await?;
        }
        // A restart can be a Full-copy source before its first new checkpoint.
        // Capture the recovered registry, never providers inserted by later redo.
        if !worker.is_removing_state() {
            let metadata = tree
                .iter()
                .map(
                    |(row, provider)| crate::kernel::provider::RegistryMetadata {
                        id: row.id,
                        name: row.name.clone(),
                        mode: row.mode,
                        provider: provider.clone(),
                    },
                )
                .collect::<Vec<_>>();
            self.registry.metadata.prepare(&metadata)?;
            self.registry.metadata.publish();
            self.directory.restore_checkpoint_metadata(metadata);
        }
        tree.retain(|(row, _)| row.mode == ProviderMode::Active);
        if complete {
            for (_, provider) in &tree {
                provider
                    .complete_checkpoint(Cancellation::default())
                    .await?;
            }
        }
        for (_, provider) in tree {
            provider.recover_checkpoint(Cancellation::default()).await?;
        }
        Ok(())
    }

    pub(in crate::kernel) async fn recover_insert(
        &self,
        row: Metadata,
        transaction: &dyn TransactionBase,
    ) -> Result<()> {
        Registry::validate_name(&row.name)?;
        let metadata = &self.registry.metadata;
        metadata.check_recovery_insert(&row)?;
        for (row, provider) in self.stage_recovered(row, &self.worker)? {
            self.registry
                .notify_change(transaction, ApplyType::Insert, row.parent, || {
                    Ok(provider.clone())
                })?;
            self.open_tracked(&row, &provider, Cancellation::default())
                .await?;
            metadata.observe_id(row.id);
            metadata.publish_provider(row);
            provider.recover_checkpoint(Cancellation::default()).await?;
        }
        Ok(())
    }
}
