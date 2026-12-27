// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Native CopyStream.cpp:122-510. GetNext advances one stream from
//! context negotiation through provider state, progress metadata and log.

use super::{
    copy_codec::{CopyContext, CopyHeader, CopyMessage, CopyMetadata, Stage},
    log_manager::LogRecords,
    status::Status,
    transaction::own,
    transactional_replicator::TransactionalReplicator,
};
use crate::{
    internal::IStateProviderManager, ApiFuture, Cancellation, Error, IOperationDataStream,
    ITransactionalReplicator, OperationData, Result,
};
use std::sync::{Arc, Weak};
use tokio::sync::Mutex;

struct ContextStream(std::sync::Mutex<Option<OperationData>>);

impl CopyContext {
    pub(super) fn into_stream(self) -> Result<Arc<dyn fube_data::IOperationDataStream>> {
        Ok(Arc::new(ContextStream(std::sync::Mutex::new(Some(
            self.encode()?,
        )))))
    }
}

impl fube_data::IOperationDataStream for ContextStream {
    fn get_next(&self, _: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move { Ok(self.0.lock().unwrap().take()) })
    }
}

pub(super) struct CopyStream {
    cursor: Arc<Mutex<Cursor>>,
}

struct Cursor {
    replicator: Weak<TransactionalReplicator>,
    upto: i64,
    phase: Phase,
}

enum Phase {
    Metadata(Option<Arc<dyn fube_data::IOperationDataStream>>),
    State(Arc<dyn IOperationDataStream>, LogRecords),
    FalseProgress(i64, LogRecords),
    Log(LogRecords),
    End,
    Closed,
}

impl CopyStream {
    pub(super) fn new(
        replicator: &Arc<TransactionalReplicator>,
        upto: i64,
        context: Option<Arc<dyn fube_data::IOperationDataStream>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            cursor: Arc::new(Mutex::new(Cursor {
                replicator: Arc::downgrade(replicator),
                upto,
                phase: Phase::Metadata(context),
            })),
        })
    }
}

impl fube_data::IOperationDataStream for CopyStream {
    fn get_next(&self, cancellation: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        IOperationDataStream::get_next(self, cancellation)
    }
}

impl IOperationDataStream for CopyStream {
    fn get_next(&self, cancellation: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        // An admitted read retains the cursor even if its observer is dropped.
        let cursor = self.cursor.clone();
        own(Box::pin(async move {
            let mut cursor = cursor.lock().await;
            let result = cursor.next(cancellation).await;
            if result.is_err() {
                // Preserve the original read failure if cleanup also fails.
                let _ = cursor.close();
            }
            result
        }))
    }

    fn dispose(&self) -> Result<()> {
        self.cursor
            .try_lock()
            .map_err(|_| Status::InvalidOperation.error())?
            .close()
    }
}

impl Cursor {
    async fn next(&mut self, cancellation: Cancellation) -> Result<Option<OperationData>> {
        let replicator = || {
            self.replicator
                .upgrade()
                .ok_or_else(|| Status::ObjectClosed.error())
        };
        match &mut self.phase {
            Phase::Metadata(context) => {
                let replicator = replicator()?;
                let persisted = replicator.get_has_persisted_state();
                if replicator.log_unavailable()
                    || (persisted && self.upto > replicator.logging.tail())
                {
                    return Err(Status::InvalidOperation.error());
                }
                #[cfg(test)]
                {
                    let pause = replicator.copy_selection_pause.lock().unwrap().take();
                    if let Some((entered, release)) = pause {
                        entered.complete(Ok(()));
                        release.wait().await.as_ref().clone()?;
                    }
                }
                replicator.logging.wait_flushed(self.upto).await?;
                let data = match context.take() {
                    Some(stream) => stream.get_next(cancellation).await?,
                    None => None,
                };
                let target = match data {
                    Some(data) => CopyContext::decode(&data)?,
                    None if !persisted => {
                        CopyContext::volatile_null(super::identity::native_system_time()?)
                    }
                    None => {
                        return Err(Error::InvalidInput(
                            "persisted copy requires target context",
                        ))
                    }
                };
                self.select(&replicator, target).await.map(Some)
            }
            Phase::State(stream, _) => {
                let replicator = replicator()?;
                if let Some(data) = stream.get_next(cancellation).await? {
                    return CopyMessage::State(data).encode().map(Some);
                }
                let Phase::State(stream, records) =
                    std::mem::replace(&mut self.phase, Phase::Closed)
                else {
                    unreachable!()
                };
                stream.dispose()?;
                let checkpoint = records
                    .checkpoint()
                    .ok_or_else(|| Status::InvalidOperation.error())?;
                self.upto = self.upto.max(checkpoint.stable);
                let metadata = CopyMetadata {
                    vector: checkpoint.vector.clone(),
                    starting_epoch: checkpoint.starting_epoch,
                    starting: checkpoint.starting_lsn,
                    checkpoint: checkpoint.lsn,
                    upto: self.upto,
                    highest_provider: replicator.logging.tail(),
                }
                .encode()?;
                self.phase = Phase::Log(records);
                Ok(Some(metadata))
            }
            Phase::FalseProgress(..) => {
                replicator()?;
                let Phase::FalseProgress(start, records) =
                    std::mem::replace(&mut self.phase, Phase::Closed)
                else {
                    unreachable!()
                };
                self.phase = Phase::Log(records);
                CopyMessage::FalseProgress(vec![start.to_le_bytes().to_vec()])
                    .encode()
                    .map(Some)
            }
            Phase::Log(records) => {
                let replicator = replicator()?;
                replicator.logging.wait_flushed(self.upto).await?;
                if let Some(segments) = records
                    .next_batch(
                        self.upto,
                        replicator.copy_limits(),
                        replicator.log_settings.copy_batch_size_kb,
                    )
                    .await?
                {
                    return CopyMessage::Log(segments).encode().map(Some);
                }
                self.phase = Phase::End;
                Ok(None)
            }
            Phase::End => Ok(None),
            Phase::Closed => Err(Status::ObjectClosed.error()),
        }
    }

    async fn select(
        &mut self,
        replicator: &TransactionalReplicator,
        target: CopyContext,
    ) -> Result<OperationData> {
        let logging = &replicator.logging;
        let primary = replicator.identity().1;
        let records = replicator
            .checkpoints()
            .get_log_records_to_copy(primary, &target)
            .await?;
        // The consistency lock must be released before calling providers.
        let stage = match records {
            None => {
                self.phase = Phase::End;
                Stage::None
            }
            Some(records) if records.checkpoint().is_some() => {
                self.phase = Phase::State(
                    logging.state_manager.get_current_state(target.replica)?,
                    records,
                );
                Stage::State
            }
            Some(records) => {
                if let Some(start) = records.false_progress() {
                    self.phase = Phase::FalseProgress(start, records);
                    Stage::FalseProgress
                } else {
                    self.phase = Phase::Log(records);
                    Stage::Log
                }
            }
        };
        CopyHeader { stage, primary }.encode()
    }

    fn close(&mut self) -> Result<()> {
        if let Phase::State(stream, _) = std::mem::replace(&mut self.phase, Phase::Closed) {
            return stream.dispose();
        }
        Ok(())
    }
}

impl Drop for Cursor {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
