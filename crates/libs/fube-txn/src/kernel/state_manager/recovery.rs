// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! StateManager.cpp:2421-2750,2982-3060,3160-3210,3462-3482,3524-3584.
//! Hosted and standalone State Managers share checkpoint restoration.

use super::{
    api_dispatcher,
    checkpoint_manager::{active_providers, CheckpointEntry},
    Metadata, MetadataManager, Provider, ProviderMode, StateManager,
};
use crate::{
    kernel::{operation_processor::OperationProcessor, registry_codec::ApplyType},
    storage::{CheckpointFiles, RecoveryPlan, StateManagerCheckpoint},
    ApplyContext, Cancellation, Error, IStateProvider2, IStateProvider2Factory, ITransaction,
    ITransactionalReplicator, ProviderWorker, Result,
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
        let manager = StateManager::new(
            Arc::downgrade(&replicator),
            MetadataManager::new(Some(checkpoint.metadata().to_vec()), &[])?,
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
        for batch in plan.commits() {
            OperationProcessor::process_streamed_batch(
                &recovered.manager,
                ApplyContext::RecoveryRedo,
                batch?,
            )
            .await?;
            recovered.manager.check_recovered_hierarchy(None)?;
        }
        Ok(recovered)
    }

    /// Lookup by active URI in the recovered map, excluding soft deletes.
    pub fn get(&self, name: &str) -> Result<Arc<dyn IStateProvider2>> {
        StateManager::validate_name(name)?;
        self.manager.lookup(name)
    }

    /// Snapshot after redo, including retained deleted rows.
    pub fn metadata(&self) -> Vec<Metadata> {
        self.manager.rows()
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
        self.metadata.restore(rows)?;
        let mut worker = self.worker.clone();
        worker.removing_state = true;
        self.recover_tree(false, files.current()?.is_some(), &worker)
            .await?;
        Ok(Some(files))
    }

    pub(in crate::kernel) fn recover_registry(
        &self,
        plan: &RecoveryPlan<'_>,
    ) -> Result<StateManagerCheckpoint> {
        self.ensure_replica_folder()?;
        let files = StateManagerCheckpoint::recover(
            &self.work_folder,
            self.identity.0,
            self.identity.1,
            plan,
        )?;
        self.metadata.restore(files.metadata().to_vec())?;
        self.remove_unreferenced(&files)?;
        Ok(files)
    }

    // StateManager.cpp:3572,5443. Only the hosted replica owns this directory.
    // A provider inserted after the checkpoint must start clean on redo.
    fn remove_unreferenced(&self, files: &StateManagerCheckpoint) -> Result<()> {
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
        self.recover_tree(plan.info().complete_checkpoint.is_none(), rebuilt, &worker)
            .await
    }

    pub(in crate::kernel) fn check_recovered_hierarchy(
        &self,
        transaction: Option<i64>,
    ) -> Result<()> {
        // During parallel replay another transaction can still be between
        // child and parent. Check our own name grants before Unlock.
        let incomplete = match transaction {
            Some(id) => self.metadata.has_staged_for(id),
            None => self.metadata.has_staged(),
        };
        if incomplete {
            return Err(Error::InvalidInput(
                "incomplete recovered provider hierarchy",
            ));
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

    async fn recover_tree(
        &self,
        complete: bool,
        rebuilt: bool,
        worker: &ProviderWorker,
    ) -> Result<()> {
        let cancellation = Cancellation::default();
        let tree = self.open_recovered(rebuilt, worker, &cancellation).await?;
        if complete {
            api_dispatcher::complete_checkpoint(active_providers(&tree), &cancellation).await?;
        }
        api_dispatcher::recover_checkpoint(active_providers(&tree), &cancellation).await
    }

    pub(super) async fn open_recovered(
        &self,
        rebuilt: bool,
        worker: &ProviderWorker,
        cancellation: &Cancellation,
    ) -> Result<Vec<CheckpointEntry>> {
        let mut rows = self.rows();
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
            self.notify_rebuilt(|| {
                Ok(tree
                    .iter()
                    .filter(|(row, _)| row.parent == 0 && row.mode == ProviderMode::Active)
                    .map(|(row, provider)| (row.name.clone(), provider.clone()))
                    .collect())
            })?;
        }
        self.open_providers(tree.iter().map(|(row, p)| (row, p)), cancellation)
            .await?;
        // A restart can be a Full-copy source before its first new checkpoint.
        // Capture the recovered registry, never providers inserted by later redo.
        if !worker.is_removing_state() {
            self.checkpoints.publish(tree.clone());
        }
        Ok(tree)
    }

    pub(in crate::kernel) async fn recover_insert(
        &self,
        row: Metadata,
        transaction: &dyn ITransaction,
    ) -> Result<()> {
        let metadata = &self.metadata;
        metadata.check_recovery_insert(&row)?;
        for (row, provider) in self.stage_recovered(row, &self.worker)? {
            self.notify_change(transaction, ApplyType::Insert, row.parent, || {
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
