// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! BackupManager.cpp:418-559,1585-1633,1840-1905. V1 resets its queue
//! after the provider callback, before the new V2 primary can replicate.

use super::{capture::wait, check_cancel, RestoreToken};
use crate::{
    internal::IStateProviderManager,
    kernel::{
        logging_replicator::LoggingReplicator, memory_log::Checkpoint, status::Status,
        transaction::own, version::Completion,
    },
    storage::{
        backup::RestoreChain, AsyncPhysicalLogWriter, InformationEvent, PhysicalLogReader, Recovery,
    },
    ApiFuture, Cancellation, Epoch, Error, ReplicaRole, RestorePolicy, Result,
    TransactionalReplicator,
};
use std::{
    path::PathBuf,
    sync::{atomic::Ordering, Arc, Mutex},
    time::Duration,
};
use uuid::Uuid;

#[derive(Default)]
pub(super) struct DataLoss {
    control: tokio::sync::Mutex<()>,
    callback: Mutex<Option<Callback>>,
    promotion: Mutex<Option<RestoreToken>>,
}

struct Callback {
    cancel: Cancellation,
    attempt: Option<Completion<()>>,
}

struct Scope<'a>(&'a DataLoss);

impl Drop for Scope<'_> {
    fn drop(&mut self) {
        self.0.callback.lock().unwrap().take();
    }
}

impl TransactionalReplicator {
    fn loss(&self) -> &DataLoss {
        &self.logging.operations.backups.loss
    }

    pub(in crate::kernel) async fn invoke_data_loss(&self, cancel: Cancellation) -> Result<bool> {
        let loss = self.loss();
        *loss.callback.lock().unwrap() = Some(Callback {
            cancel: cancel.clone(),
            attempt: None,
        });
        let _scope = Scope(loss);
        let result = self.data_loss.data_loss(cancel).await;
        let callback = loss.callback.lock().unwrap().take().unwrap();
        // A dropped Restore observer must not let V1 publish the old tail
        // while the accepted operation is still replacing the providers.
        if let Some(attempt) = callback.attempt {
            let restored = attempt.wait().await;
            if self.logging.restoring.load(Ordering::Acquire) {
                restored.as_ref().clone()?;
                return result.map(|_| true);
            }
        }
        result
    }

    pub(in crate::kernel) async fn run_data_loss(&self, cancel: Cancellation) -> Result<bool> {
        let loss = self.loss();
        let _control = loss
            .control
            .try_lock()
            .map_err(|_| Status::InvalidOperation.error())?;
        if self.logging.restoring.load(Ordering::Acquire) {
            return Err(Status::InvalidOperation.error());
        }
        let result = self.lower_control().on_data_loss(cancel).await;
        if !self.logging.restoring.load(Ordering::Acquire) {
            return result;
        }
        let _life = self.logging.life.lock().await;
        let token = loss.promotion.lock().unwrap().take();
        let Some(token) = token else { return result };
        if !result?
            || self.closing_lower.load(Ordering::Acquire)
            || self.logging.faults.is_closing()
        {
            return Err(Status::ObjectClosed.error());
        }
        self.checkpoints().resume();
        self.runtime_lower().become_primary(&self.logging)?;
        #[cfg(test)]
        self.logging.operations.backups.stage("primary");
        tokio::task::spawn_blocking(move || token.finish())
            .await
            .map_err(|_| Error::Closed.uncertain())??;
        self.read_after
            .store(self.logging.tail(), Ordering::Release);
        self.logging.open_activity_gate()?;
        self.logging.restoring.store(false, Ordering::Release);
        self.ready.store(true, Ordering::Release);
        Ok(true)
    }

    pub(in crate::kernel) fn start_restore(
        self: Arc<Self>,
        folder: PathBuf,
        policy: RestorePolicy,
        timeout: Option<Duration>,
        cancel: Cancellation,
    ) -> ApiFuture<'static, ()> {
        let (attempt, callback_cancel) = {
            let mut slot = self.loss().callback.lock().unwrap();
            let Some(callback) = slot.as_mut() else {
                return Box::pin(async { Err(Status::InvalidOperation.error()) });
            };
            if callback.attempt.as_ref().is_some_and(|a| !a.is_completed())
                || self.logging.restoring.load(Ordering::Acquire)
            {
                return Box::pin(async { Err(Status::InvalidOperation.error()) });
            }
            let attempt = Completion::new();
            callback.attempt = Some(attempt.clone());
            (attempt, callback.cancel.clone())
        };
        own(Box::pin(async move {
            let result = self
                .restore_replica(folder, policy, timeout, cancel, callback_cancel)
                .await;
            attempt.complete(result.clone());
            result
        }))
    }

    async fn restore_replica(
        self: &Arc<Self>,
        folder: PathBuf,
        policy: RestorePolicy,
        timeout: Option<Duration>,
        cancel: Cancellation,
        callback_cancel: Cancellation,
    ) -> Result<()> {
        if policy == RestorePolicy::Invalid {
            return Err(Status::InvalidParameter.error());
        }
        check_cancel(&callback_cancel)?;
        let state = self.state_manager.clone();
        let cancellation = cancel.clone();
        let chain = tokio::task::spawn_blocking(move || {
            let chain = RestoreChain::discover(&folder, &cancellation)?;
            if RestoreToken::incomplete(&state)?.is_some() {
                return Err(Status::InvalidOperation.error());
            }
            let work = state.work_folder.canonicalize()?;
            for link in chain.links() {
                if link.directory.canonicalize()?.starts_with(&work) {
                    return Err(Status::InvalidOperation.error());
                }
            }
            Ok(chain)
        })
        .await
        .map_err(|_| Error::Closed)??;
        let log = &self.logging;
        let _life = wait(log.life.lock(), timeout, &cancel, Status::InvalidOperation).await?;
        let _entry = wait(
            log.operations.backups.entry.lock(),
            timeout,
            &cancel,
            Status::InvalidOperation,
        )
        .await?;
        if log.replica_role() != ReplicaRole::Primary
            || !self.ready.load(Ordering::Acquire)
            || log.faults.is_closing()
            || self.closing_lower.load(Ordering::Acquire)
        {
            return Err(Status::InvalidOperation.error());
        }
        log.gate()?;
        let _owners = log.transactions.reserve_for_restore()?;
        let _activity = log.cleanup_entry()?;
        let data_loss_epoch = log.epoch();
        let tail = log.tail();
        let vector = log.log.inner.durable_copy_vector().ok_or(Error::Closed)?;
        let tail_epoch = vector
            .iter()
            .rev()
            .find(|entry| entry.lsn < tail)
            .map_or(Epoch::INVALID, |entry| entry.epoch);
        let version = chain.version();
        if version.epoch > data_loss_epoch
            || (policy == RestorePolicy::Safe && (version.epoch, version.lsn) <= (tail_epoch, tail))
        {
            return Err(Status::InvalidParameter.error());
        }
        self.state_manager.metadata.check_quiescent()?;
        log.log.inner.check_restore_readers()?;
        check_cancel(&callback_cancel)?;
        check_cancel(&cancel)?;
        let input = self
            .state_manager
            .prepare_restore(chain.state_manager_directory().to_owned(), cancel.clone())
            .await?;
        #[cfg(test)]
        log.operations.backups.stage("token");
        self.ready.store(false, Ordering::Release);
        log.fence_application();
        self.checkpoints().stop().await;
        self.runtime_lower()
            .finish_generation(log, InformationEvent::PrimarySwap)
            .await?;
        log.processing_drained().await;
        check_cancel(&callback_cancel)?;
        check_cancel(&cancel)?;
        log.reset_for_restore();
        let token = {
            let _consistent = self.checkpoints().consistency.lock().await;
            let _api = self.checkpoints().state_manager_api.lock().await;
            log.log.inner.check_restore_readers()?;
            self.state_manager
                .restore_state(input, cancel.clone())
                .await?
        };
        #[cfg(test)]
        log.operations.backups.stage("providers-restored");
        check_cancel(&callback_cancel)?;
        let current = log.log.inner.take_idle_writer().await?.close().await?;
        let replica = self.clone();
        let cancellation = cancel.clone();
        tokio::task::spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(replica.recover_restore(
                current,
                chain,
                cancellation,
            ))
        })
        .await
        .map_err(|_| Error::Closed.uncertain())??;
        check_cancel(&callback_cancel)?;
        check_cancel(&cancel)?;
        log.update_epoch_async(data_loss_epoch, log.tail(), self.identity().1)
            .await?;
        let marker = log.information(InformationEvent::RestoredFromBackup)?;
        marker.result.wait().await.as_ref().clone()?;
        #[cfg(test)]
        log.operations.backups.stage("restored-marker");
        log.set_role(ReplicaRole::Primary);
        self.state_manager
            .change_role(ReplicaRole::Primary, cancel.clone())
            .await?;
        check_cancel(&cancel)?;
        check_cancel(&callback_cancel)?;
        *self.loss().promotion.lock().unwrap() = Some(token);
        Ok(())
    }

    async fn recover_restore(
        &self,
        current: fube_log::RvdWriter,
        chain: RestoreChain,
        cancel: Cancellation,
    ) -> Result<()> {
        let files = self.log_files();
        let mut rebuilt = files.create_copy(&current)?;
        let id = rebuilt
            .catalog()
            .map_or_else(Uuid::new_v4, |_| rebuilt.master().id);
        let read_ahead = self.log_settings.read_ahead_bytes();
        chain.rebuild_log_with_read_ahead(&mut rebuilt, id, &cancel, read_ahead)?;
        #[cfg(test)]
        self.logging.operations.backups.stage("rebuilt");
        let reader =
            PhysicalLogReader::with_read_ahead(rebuilt.recovered_logical_stream(id)?, read_ahead);
        let Recovery::Replay(plan) = reader.recover()? else {
            return Err(Status::InvalidOperation.error());
        };
        let checkpoint = Checkpoint::recovered(&reader, plan.info())?;
        self.logging.restore_progress(&plan)?;
        let pending_head = self.logging.perform_recovery(&plan).await?;
        let info = plan.into_info();
        check_cancel(&cancel)?;
        files.publish_restore(&current, &rebuilt, id)?;
        #[cfg(test)]
        self.logging.operations.backups.stage("published");
        let mut writer =
            AsyncPhysicalLogWriter::resume_with_read_ahead(rebuilt, id, read_ahead).await?;
        LoggingReplicator::complete_recovery_checkpoint(
            &mut writer,
            info.complete_checkpoint.is_none(),
        )
        .await?;
        self.logging
            .log
            .inner
            .install_recovered(writer, &info, pending_head, Some(checkpoint))?;
        self.logging.mark_recovered().await
    }
}
