// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Native CopyStream.cpp:167–351,381–510 and CheckpointManager544–710.
use super::{
    copy_codec::{
        find_copy_mode, CopyContext, CopyHeader, CopyMessage, CopyMetadata, CopyMode, Stage,
    },
    log_manager::DurableReader,
    memory_log::{Checkpoint, MemoryLog},
    record::{Record, RecordKind},
    status::Status,
    transaction::own,
    transactional_replicator::TransactionalReplicator,
};
use crate::{
    internal::IStateProviderManager, ApiFuture, Cancellation, IOperationDataStream, OperationData,
    Result,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, Weak,
};
struct Cursor {
    header: bool,
    stage: Stage,
    position: u64,
    upto: i64,
    ended: bool,
}

enum Reader {
    Memory(Arc<Mutex<MemoryLog>>, u64),
    Durable(Arc<DurableReader>),
}

impl Drop for Reader {
    fn drop(&mut self) {
        if let Self::Memory(memory, id) = self {
            memory.lock().unwrap().unpin(*id);
        }
    }
}

struct Selection {
    mode: CopyMode,
    checkpoint: Option<Checkpoint>,
    reader: Option<Reader>,
    position: u64,
}

pub(crate) struct CopySender {
    target_replica: i64,
    weak: Weak<Self>,
    runtime: Weak<TransactionalReplicator>,
    reader: Mutex<Option<Arc<Reader>>>,
    state: Mutex<Option<Arc<dyn IOperationDataStream>>>,
    checkpoint: Option<Checkpoint>,
    starting: i64,
    mode: CopyMode,
    cursor: tokio::sync::Mutex<Cursor>,
    disposed: AtomicBool,
}
impl CopySender {
    pub(crate) async fn create(
        runtime: &Arc<TransactionalReplicator>,
        upto: i64,
        target: Option<CopyContext>,
    ) -> Result<Arc<Self>> {
        if runtime.logging.memory().is_none() {
            if runtime.removing_state() || upto > runtime.logging.tail() {
                return Err(Status::InvalidOperation.error());
            }
            runtime.logging.wait_flushed(upto).await?;
        }
        #[cfg(test)]
        runtime
            .checkpoints()
            .copy_selection_entered
            .complete(Ok(()));
        let held = runtime.checkpoints().consistency.lock().await;
        let selected = Self::select(runtime, upto, target);
        drop(held); // native releases descriptor/reader lock BEFORE state capture
        let selected = selected?;
        if matches!(selected.mode, CopyMode::Full(_)) {
            match runtime
                .logging
                .directory
                .get_current_state(selected.target_replica)
            {
                Ok(state) => *selected.state.lock().unwrap() = Some(state),
                Err(error) => {
                    selected.dispose()?;
                    return Err(error);
                }
            }
        }
        Ok(selected)
    }
    fn select(
        runtime: &Arc<TransactionalReplicator>,
        upto: i64,
        target: Option<CopyContext>,
    ) -> Result<Arc<Self>> {
        let target = match target {
            Some(target) => target,
            None if runtime.logging.memory().is_some() => {
                CopyContext::volatile_null(super::identity::native_system_time()?)
            }
            None => {
                return Err(crate::Error::InvalidInput(
                    "persisted copy requires target context",
                ))
            }
        };
        let manager = &runtime.logging;
        let Selection {
            mode,
            checkpoint,
            reader,
            position,
        } = if let Some(memory) = manager.memory() {
            Self::select_memory(runtime, memory, &target)?
        } else {
            let (mode, reader) = manager
                .log
                .inner
                .select_durable_copy(runtime.identity().1, &target)?;
            Selection {
                mode,
                position: reader.as_ref().map_or(0, |r| r.checkpoint.reader_position),
                checkpoint: reader.as_ref().map(|r| r.checkpoint.clone()),
                reader: reader.map(Reader::Durable),
            }
        };
        let (starting, stage) = match mode {
            CopyMode::None => (target.tail, Stage::None),
            CopyMode::Full(_) => (checkpoint.as_ref().unwrap().starting_lsn, Stage::State),
            CopyMode::Partial { source, target } => (source.min(target), Stage::Log),
            CopyMode::FalseProgress { .. } => return Err(Status::NotImplemented.error()),
        };
        Ok(Arc::new_cyclic(|weak| Self {
            target_replica: target.replica,
            weak: weak.clone(),
            runtime: Arc::downgrade(runtime),
            reader: Mutex::new(reader.map(Arc::new)),
            state: Mutex::new(None),
            checkpoint,
            starting,
            mode,
            cursor: tokio::sync::Mutex::new(Cursor {
                header: false,
                stage,
                position,
                upto,
                ended: false,
            }),
            disposed: AtomicBool::new(false),
        }))
    }

    fn select_memory(
        runtime: &TransactionalReplicator,
        memory: Arc<Mutex<MemoryLog>>,
        target: &CopyContext,
    ) -> Result<Selection> {
        let tail = runtime.logging.tail();
        let mut memory_state = memory.lock().unwrap();
        let (head_position, _, head, head_epoch) = memory_state.head_identity();
        let source = CopyContext {
            replica: runtime.identity().1,
            vector: memory_state.vector.clone(),
            head_epoch,
            head,
            tail,
            atomic_redo: 0,
        };
        let mode = find_copy_mode(&source, target)?;
        let checkpoint = memory_state.completed.clone();
        let position = match mode {
            CopyMode::None => head_position,
            CopyMode::Full(_) => {
                let checkpoint = checkpoint
                    .as_ref()
                    .ok_or_else(|| Status::InvalidOperation.error())?;
                checkpoint.reader_position
            }
            CopyMode::Partial { source, target } => {
                let starting = source.min(target);
                memory_state
                    .entries
                    .iter()
                    .rfind(|e| e.logical.is_none() && e.lsn < starting)
                    .map_or(head_position, |e| e.position)
            }
            CopyMode::FalseProgress { .. } => return Err(Status::NotImplemented.error()),
        };
        let reader = if mode == CopyMode::None {
            None
        } else {
            Some(memory_state.pin_copy(position, matches!(mode, CopyMode::Full(_)))?)
        };
        drop(memory_state);
        Ok(Selection {
            mode,
            checkpoint,
            reader: reader.map(|id| Reader::Memory(memory, id)),
            position,
        })
    }
    #[cfg(test)]
    pub(crate) fn mode(&self) -> CopyMode {
        self.mode
    }
    pub(crate) fn dispose(&self) -> Result<()> {
        if !self.disposed.swap(true, Ordering::AcqRel) {
            self.reader.lock().unwrap().take();
            let state = self.state.lock().unwrap().take();
            if let Some(state) = state {
                state.dispose()?;
            }
        }
        Ok(())
    }
    async fn next(&self, cancellation: Cancellation) -> Result<Option<OperationData>> {
        let mut cursor = self.cursor.lock().await;
        if self.disposed.load(Ordering::Acquire) {
            return Err(Status::ObjectClosed.error());
        }
        if cursor.ended {
            return Ok(None);
        }
        let runtime = self
            .runtime
            .upgrade()
            .ok_or_else(|| Status::ObjectClosed.error())?;
        if !cursor.header {
            runtime.logging.wait_flushed(cursor.upto).await?;
            if self.disposed.load(Ordering::Acquire) {
                return Err(Status::ObjectClosed.error());
            }
            cursor.header = true;
            return CopyHeader {
                stage: cursor.stage,
                primary: runtime.identity().1,
            }
            .encode()
            .map(Some);
        }
        if cursor.stage == Stage::None {
            cursor.ended = true;
            return Ok(None);
        }
        if cursor.stage == Stage::State {
            let state = self
                .state
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| Status::ObjectClosed.error())?;
            let next = state.get_next(cancellation).await?;
            if self.disposed.load(Ordering::Acquire) {
                return Err(Status::ObjectClosed.error());
            }
            if let Some(data) = next {
                return CopyMessage::State(data).encode().map(Some);
            }
            let state = self.state.lock().unwrap().take();
            if let Some(state) = state {
                state.dispose()?;
            }
            cursor.stage = Stage::Log;
            let checkpoint = self.checkpoint.as_ref().unwrap();
            cursor.upto = cursor.upto.max(checkpoint.stable);
            let metadata = CopyMetadata {
                vector: checkpoint.vector.clone(),
                starting_epoch: checkpoint.starting_epoch,
                starting: self.starting,
                checkpoint: checkpoint.lsn,
                upto: cursor.upto,
                highest_provider: runtime.logging.tail(),
            };
            return metadata.encode().map(Some);
        }
        runtime.logging.wait_flushed(cursor.upto).await?;
        if self.disposed.load(Ordering::Acquire) {
            return Err(Status::ObjectClosed.error());
        }
        let reader = self
            .reader
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Status::ObjectClosed.error())?;
        let mut segments = Vec::new();
        let mut bytes = 0;
        let (max_segments, max_bytes) = runtime.copy_limits();
        let upto = cursor.upto;
        let mut append = |record: &Record| -> Result<bool> {
            if record.lsn < self.starting
                || (record.lsn == self.starting
                    && !matches!(record.kind, RecordKind::UpdateEpoch { .. }))
            {
                return Ok(true);
            }
            if record.lsn > upto || bytes > 64 * 1024 {
                return Ok(false);
            }
            let data = record.encode()?;
            if data.segments().len() + 1 > max_segments || data.bytes() + 4 > max_bytes {
                return Err(crate::Error::new(
                    fube_runtime::ErrorKind::ReplicationOperationTooLarge,
                    "finite native copy framing including stage",
                ));
            }
            if !segments.is_empty()
                && (segments.len() + data.segments().len() + 1 > max_segments
                    || bytes + data.bytes() + 4 > max_bytes)
            {
                return Ok(false);
            }
            bytes += data.bytes();
            segments.extend(data.to_segments());
            Ok(true)
        };
        match reader.as_ref() {
            Reader::Memory(memory, _) => {
                let memory = memory.lock().unwrap();
                for entry in &memory.entries {
                    if entry.position < cursor.position {
                        continue;
                    }
                    if let Some(node) = &entry.logical {
                        if !append(node.record())? {
                            break;
                        }
                    }
                    cursor.position = entry.position + 1;
                }
            }
            Reader::Durable(pin) => {
                'read: while cursor.position < pin.end {
                    let records = pin.read(cursor.position).await?;
                    if self.disposed.load(Ordering::Acquire) {
                        return Err(Status::ObjectClosed.error());
                    }
                    let mut copied = false;
                    for frame in records {
                        if frame.data.is_logical() {
                            let record = Record {
                                lsn: frame.lsn,
                                kind: crate::storage::codec::logical_kind(&frame.data)?,
                            };
                            if !append(&record)? {
                                break 'read;
                            }
                            copied = true;
                        }
                        cursor.position = frame.next_position;
                    }
                    if copied {
                        break;
                    }
                }
            }
        }
        if segments.is_empty() {
            cursor.ended = true;
            self.reader.lock().unwrap().take();
            return Ok(None);
        }
        CopyMessage::Log(segments).encode().map(Some)
    }
}
impl fube_data::IOperationDataStream for CopySender {
    fn get_next(&self, cancellation: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        let sender = self.weak.upgrade().unwrap();
        own(Box::pin(async move { sender.next(cancellation).await }))
    }
}
impl Drop for CopySender {
    fn drop(&mut self) {
        let _ = self.dispose();
    }
}

pub(crate) struct LazyCopy {
    weak: Weak<Self>,
    runtime: Weak<TransactionalReplicator>,
    upto: i64,
    context: Mutex<Option<Arc<dyn fube_data::IOperationDataStream>>>,
    sender: tokio::sync::Mutex<Option<Arc<CopySender>>>,
}
impl LazyCopy {
    pub(crate) fn new(
        runtime: Weak<TransactionalReplicator>,
        upto: i64,
        context: Option<Arc<dyn fube_data::IOperationDataStream>>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            runtime,
            upto,
            context: Mutex::new(context),
            sender: tokio::sync::Mutex::new(None),
        })
    }
}
impl fube_data::IOperationDataStream for LazyCopy {
    fn get_next(&self, cancellation: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        let owner = self.weak.upgrade().unwrap();
        own(Box::pin(async move {
            let mut sender = owner.sender.lock().await;
            if sender.is_none() {
                let runtime = owner
                    .runtime
                    .upgrade()
                    .ok_or_else(|| Status::ObjectClosed.error())?;
                #[cfg(test)]
                {
                    let pause = runtime.copy_selection_pause.lock().unwrap().take();
                    if let Some((entered, release)) = pause {
                        entered.complete(Ok(()));
                        release.wait().await.as_ref().clone()?;
                    }
                }
                runtime.logging.wait_flushed(owner.upto).await?;
                let context = owner.context.lock().unwrap().take();
                let target = if let Some(context) = context {
                    context
                        .get_next(cancellation.clone())
                        .await?
                        .map(|data| CopyContext::decode(&data))
                        .transpose()?
                } else {
                    None
                };
                *sender = Some(CopySender::create(&runtime, owner.upto, target).await?);
            }
            sender.as_ref().unwrap().next(cancellation).await
        }))
    }
}
impl Drop for LazyCopy {
    fn drop(&mut self) {
        if let Ok(sender) = self.sender.try_lock() {
            if let Some(sender) = sender.as_ref() {
                let _ = sender.dispose();
            }
        }
    }
}
