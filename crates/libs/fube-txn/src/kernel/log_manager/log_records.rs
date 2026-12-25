// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! CheckpointManager::GetLogRecordsToCopy and LogRecords.cpp. A selected
//! range retains its own history until the enumerator is released.

use super::{
    find_copy_mode, Checkpoint, CopyContext, CopyMode, DurableReader, LogManager, MemoryLog, Status,
};
use crate::{
    kernel::{
        memory_log::CHUNK,
        record::{Record, RecordKind},
    },
    storage::codec::logical_kind,
    Error, ErrorKind, Result,
};
use std::sync::{Arc, Mutex};

enum Source {
    Memory {
        log: Arc<Mutex<MemoryLog>>,
        pin: u64,
        checkpoint: Option<Checkpoint>,
    },
    Durable(Arc<DurableReader>),
}

pub(in crate::kernel) struct LogRecords {
    source: Source,
    starting: i64,
    position: u64,
}

impl Drop for LogRecords {
    fn drop(&mut self) {
        if let Source::Memory { log, pin, .. } = &self.source {
            log.lock().unwrap().unpin(*pin);
        }
    }
}

impl MemoryLog {
    fn copy_context(&self, replica: i64, tail: i64) -> CopyContext {
        let (_, _, head, head_epoch) = self.head_identity();
        CopyContext {
            replica,
            vector: self.vector.clone(),
            head_epoch,
            head,
            tail,
            atomic_redo: 0,
        }
    }
}

impl LogManager {
    pub(in crate::kernel) fn copy_context(&self, replica: i64, tail: i64) -> Result<CopyContext> {
        match self.memory() {
            Some(memory) => Ok(memory.lock().unwrap().copy_context(replica, tail)),
            None => self.state.lock().unwrap().durable_context(replica),
        }
    }

    pub(in crate::kernel) fn pin_copy(
        &self,
        replica: i64,
        tail: i64,
        target: &CopyContext,
    ) -> Result<Option<LogRecords>> {
        let Some(log) = self.memory() else {
            return Ok(self
                .select_durable_copy(replica, target)?
                .map(|reader| LogRecords {
                    starting: reader.starting_lsn,
                    position: reader.start,
                    source: Source::Durable(reader),
                }));
        };
        let mut memory = log.lock().unwrap();
        let (starting, position, checkpoint) =
            match find_copy_mode(&memory.copy_context(replica, tail), target)? {
                CopyMode::None => return Ok(None),
                CopyMode::Full(_) => {
                    let checkpoint = memory
                        .completed
                        .clone()
                        .ok_or_else(|| Status::InvalidOperation.error())?;
                    (
                        checkpoint.starting_lsn,
                        checkpoint.reader_position,
                        Some(checkpoint),
                    )
                }
                CopyMode::Partial { source, target } => {
                    let starting = source.min(target);
                    // Include UpdateEpoch records that share the starting LSN.
                    let position = memory
                        .entries
                        .iter()
                        .rfind(|entry| entry.logical.is_none() && entry.lsn < starting)
                        .map_or(memory.head_identity().0, |entry| entry.position);
                    (starting, position, None)
                }
                CopyMode::FalseProgress { .. } => return Err(Status::NotImplemented.error()),
            };
        let pin = memory.pin_copy(position, checkpoint.is_some())?;
        drop(memory);
        Ok(Some(LogRecords {
            source: Source::Memory {
                log,
                pin,
                checkpoint,
            },
            starting,
            position,
        }))
    }
}

impl LogRecords {
    pub(in crate::kernel) fn false_progress(&self) -> Option<i64> {
        match &self.source {
            Source::Durable(reader) if reader.false_progress => Some(reader.starting_lsn),
            _ => None,
        }
    }

    pub(in crate::kernel) fn checkpoint(&self) -> Option<&Checkpoint> {
        match &self.source {
            Source::Memory { checkpoint, .. } => checkpoint.as_ref(),
            Source::Durable(reader) => reader.checkpoint.as_ref(),
        }
    }

    pub(in crate::kernel) async fn next_batch(
        &mut self,
        upto: i64,
        (max_segments, max_bytes): (usize, usize),
    ) -> Result<Option<Vec<Vec<u8>>>> {
        let mut segments = Vec::new();
        let mut bytes = 0;
        let mut append = |record: &Record, segments: &mut Vec<Vec<u8>>| -> Result<bool> {
            if record.lsn < self.starting
                || (record.lsn == self.starting
                    && !matches!(record.kind, RecordKind::UpdateEpoch { .. }))
            {
                return Ok(true);
            }
            if record.lsn > upto || bytes > CHUNK {
                return Ok(false);
            }
            let data = record.encode()?;
            // The final segment is the four-byte copy stage.
            if data.segments().len() + 1 > max_segments || data.bytes() + 4 > max_bytes {
                return Err(Error::new(
                    ErrorKind::ReplicationOperationTooLarge,
                    "finite native copy framing including stage",
                ));
            }
            if segments.len() + data.segments().len() + 1 > max_segments
                || bytes + data.bytes() + 4 > max_bytes
            {
                return Ok(false);
            }
            bytes += data.bytes();
            segments.extend(data.to_segments());
            Ok(true)
        };
        match &self.source {
            Source::Memory { log, .. } => {
                let memory = log.lock().unwrap();
                for entry in &memory.entries {
                    if entry.position < self.position {
                        continue;
                    }
                    if let Some(node) = &entry.logical {
                        if !append(node.record(), &mut segments)? {
                            break;
                        }
                    }
                    self.position = entry.position + 1;
                }
            }
            Source::Durable(reader) => {
                'read: while self.position < reader.end {
                    let records = reader.read(self.position).await?;
                    for frame in records {
                        if frame.data.is_logical() {
                            let record = Record {
                                lsn: frame.lsn,
                                kind: logical_kind(&frame.data)?,
                            };
                            if !append(&record, &mut segments)? {
                                break 'read;
                            }
                        }
                        self.position = frame.next_position;
                    }
                    if !segments.is_empty() {
                        break;
                    }
                }
            }
        }
        Ok((!segments.is_empty()).then_some(segments))
    }
}
