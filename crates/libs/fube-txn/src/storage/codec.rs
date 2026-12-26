// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF logrecordlib: LogRecord::WriteRecord and the physical sections added
//! by TransactionLogRecord, PhysicalLogRecord and LogHeadRecord.

use super::{backup::History, InformationEvent, LogHead, Operation, PhysicalRecord, RecordData};
use crate::kernel::{
    copy_codec::read_vector,
    memory_log::vector_bytes,
    native_bytes::{invalid, put_epoch, unsupported, Reader},
    record::{check_size, PhysicalRecordType, Record, RecordKind},
};
use crate::{Error, OperationData, Result};

#[derive(Clone, Copy, Default)]
pub(crate) struct Layout {
    pub position: u64,
    pub psn: i64,
    pub previous: Option<u64>,
    pub linked: Option<u64>,
}

pub(super) fn section(fields: &[u8]) -> Vec<u8> {
    [(fields.len() as u32 + 4).to_le_bytes().as_slice(), fields].concat()
}

// Size of a buffered kernel record without re-encoding its payload. Includes
// both frame lengths, the physical section and transaction parent offset.
pub(crate) fn buffered_size(kind: &RecordKind) -> u64 {
    const LOGICAL: u64 = 8 + 16 + 20 + 4;
    const TRANSACTION: u64 = LOGICAL + 12 + 12 + 5;
    match kind {
        RecordKind::Begin {
            metadata,
            redo,
            undo,
            ..
        }
        | RecordKind::Operation {
            metadata,
            redo,
            undo,
            ..
        } => {
            let payload = |data: &Option<OperationData>| {
                4 + data
                    .as_ref()
                    .map_or(0, |d| d.bytes() + 4 * d.segments().len()) as u64
            };
            let undo_bytes = if matches!(
                kind,
                RecordKind::Operation {
                    redo_only: true,
                    ..
                }
            ) {
                0
            } else {
                payload(undo)
            };
            TRANSACTION + payload(metadata) + payload(redo) + undo_bytes
        }
        RecordKind::End { .. } => TRANSACTION,
        RecordKind::Barrier { .. } => LOGICAL + 12,
        RecordKind::Backup(_) => LOGICAL + 52,
        RecordKind::UpdateEpoch { .. } => LOGICAL + 36,
        RecordKind::Information(_) => 8 + 16 + 20 + 12 + 8,
        RecordKind::BeginCheckpoint => unreachable!("checkpoint inserted by the durable drain"),
    }
}

pub(crate) fn frame(sections: Vec<Vec<u8>>) -> Result<Vec<u8>> {
    let length: usize = sections.iter().map(Vec::len).sum();
    let size = u32::try_from(length)
        .map_err(|_| Error::ResourceLimit("physical frame too large"))?
        .to_le_bytes();
    let mut bytes = Vec::with_capacity(length + 8);
    bytes.extend(size);
    for part in sections {
        bytes.extend(part);
    }
    bytes.extend(size);
    Ok(bytes)
}

impl Layout {
    fn offset(&self, target: Option<u64>) -> Result<[u8; 8]> {
        match target {
            None => Ok(0_u64.to_le_bytes()),
            Some(p) if p < self.position => Ok((self.position - p).to_le_bytes()),
            _ => Err(Error::InvalidInput("invalid V2 backward reference")),
        }
    }

    fn common(&self) -> Result<Vec<u8>> {
        Ok(section(
            &[self.psn.to_le_bytes(), self.offset(self.previous)?].concat(),
        ))
    }

    pub(crate) fn logical(&self, record: &Record, parent: Option<u64>) -> Result<Vec<Vec<u8>>> {
        let mut sections = record.encode()?.to_segments();
        sections.insert(1, self.common()?);
        if record.transaction_id().is_some() {
            sections.insert(4, section(&self.offset(parent)?));
        }
        Ok(sections)
    }

    fn head(&self, head: &LogHead) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        put_epoch(&mut bytes, head.epoch);
        bytes.extend(head.lsn.to_le_bytes());
        bytes.extend(head.psn.to_le_bytes());
        bytes.extend(self.offset(Some(head.position))?);
        Ok(section(&bytes))
    }

    pub(crate) fn sections(
        &self,
        lsn: i64,
        data: &RecordData,
        parent: Option<u64>,
    ) -> Result<Vec<Vec<u8>>> {
        use RecordData::*;
        let mut fields = Vec::new();
        let mut head = None;
        let kind = match data {
            Indexing(epoch) => {
                put_epoch(&mut fields, *epoch);
                PhysicalRecordType::Indexing
            }
            Information(event) => {
                fields.extend((*event as i32).to_le_bytes());
                PhysicalRecordType::Information
            }
            BeginCheckpoint {
                vector,
                earliest_pending,
                epoch,
                history,
                periodic_times,
            } => {
                fields = vector_bytes(vector);
                fields.extend(self.offset(*earliest_pending)?);
                put_epoch(&mut fields, *epoch);
                history.write(&mut fields);
                fields.extend(periodic_times.0.to_le_bytes());
                fields.extend(periodic_times.1.to_le_bytes());
                PhysicalRecordType::BeginCheckpoint
            }
            EndCheckpoint {
                head: index,
                begin,
                stable,
            } => {
                head = Some(index);
                fields.extend(stable.to_le_bytes());
                fields.extend(self.offset(Some(*begin))?);
                PhysicalRecordType::EndCheckpoint
            }
            CompleteCheckpoint(index) => {
                head = Some(index);
                PhysicalRecordType::CompleteCheckpoint
            }
            TruncateHead {
                head: index,
                stable,
                ticks,
            } => {
                head = Some(index);
                fields.push(u8::from(*stable));
                fields.extend(ticks.to_le_bytes());
                PhysicalRecordType::TruncateHead
            }
            TruncateTail => PhysicalRecordType::TruncateTail,
            _ => {
                let kind = logical_kind(data)?;
                return self.logical(&Record { lsn, kind }, parent);
            }
        };
        let mut common = (kind as i32).to_le_bytes().to_vec();
        common.extend(lsn.to_le_bytes());
        let mut sections = vec![
            section(&common),
            self.common()?,
            section(&self.offset(self.linked)?),
        ];
        if let Some(head) = head {
            sections.push(self.head(head)?);
        }
        sections.push(section(&fields));
        Ok(sections)
    }
}

pub(crate) fn logical_kind(data: &RecordData) -> Result<RecordKind> {
    use RecordData::*;
    Ok(match data {
        Begin {
            transaction_id,
            single,
            operation,
        } => RecordKind::Begin {
            transaction_id: *transaction_id,
            single: *single,
            metadata: operation.metadata.clone(),
            redo: operation.redo.clone(),
            undo: operation.undo.clone(),
        },
        Operation {
            transaction_id,
            operation,
        }
        | Atomic {
            transaction_id,
            operation,
            ..
        } => RecordKind::Operation {
            transaction_id: *transaction_id,
            redo_only: matches!(
                data,
                Atomic {
                    redo_only: true,
                    ..
                }
            ),
            metadata: operation.metadata.clone(),
            redo: operation.redo.clone(),
            undo: operation.undo.clone(),
        },
        End {
            transaction_id,
            committed,
        } => RecordKind::End {
            transaction_id: *transaction_id,
            committed: *committed,
        },
        Barrier(last_stable_lsn) => RecordKind::Barrier {
            last_stable_lsn: *last_stable_lsn,
        },
        Backup(history) => RecordKind::Backup(*history),
        UpdateEpoch {
            epoch,
            primary_replica_id,
            timestamp_ticks,
        } => RecordKind::UpdateEpoch {
            epoch: *epoch,
            primary_replica_id: *primary_replica_id,
            timestamp_ticks: *timestamp_ticks,
        },
        _ => return Err(invalid()),
    })
}

pub(super) fn fields<'a>(reader: &mut Reader<'a>) -> Result<Reader<'a>> {
    let size = (reader.u32()? as usize)
        .checked_sub(4)
        .ok_or_else(invalid)?;
    Ok(Reader::new(reader.take(size)?))
}

fn reference(reader: &mut Reader<'_>, position: u64) -> Result<Option<u64>> {
    let offset = u64::from_le_bytes(reader.take(8)?.try_into().unwrap());
    if offset == 0 {
        return Ok(None);
    }
    Ok(Some(position.checked_sub(offset).ok_or_else(invalid)?))
}

pub(super) fn flag(reader: &mut Reader<'_>) -> Result<bool> {
    match reader.byte()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(invalid()),
    }
}

fn payload(reader: &mut Reader<'_>, segments: &mut usize) -> Result<Option<OperationData>> {
    let count = reader.u32()?;
    *segments += 1;
    check_size(*segments, 0)?;
    if count == u32::MAX {
        return Ok(None);
    }
    *segments += count as usize;
    check_size(*segments, 0)?;
    let mut buffers = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let size = reader.u32()? as usize;
        if size > 0 {
            *segments += 1;
            check_size(*segments, 0)?;
        }
        buffers.push(reader.take(size)?.to_vec());
    }
    Ok(Some(OperationData::new(buffers)?))
}

fn operation(reader: &mut Reader<'_>, redo_only: bool) -> Result<Operation> {
    let mut segments = 4; // logical common, logical base, transaction and flag
    Ok(Operation {
        metadata: payload(reader, &mut segments)?,
        redo: payload(reader, &mut segments)?,
        undo: if redo_only {
            None
        } else {
            payload(reader, &mut segments)?
        },
    })
}

pub(super) fn event(code: i32) -> Result<InformationEvent> {
    match code {
        1 => Ok(InformationEvent::Recovered),
        2 => Ok(InformationEvent::CopyFinished),
        3 => Ok(InformationEvent::ReplicationFinished),
        4 => Ok(InformationEvent::Closed),
        5 => Ok(InformationEvent::PrimarySwap),
        6 => Ok(InformationEvent::RestoredFromBackup),
        7 => Ok(InformationEvent::RemovingState),
        _ => Err(unsupported("V2 information event")),
    }
}

// TransactionLogRecord includes its parent section only in a physical stream.
pub(super) fn read_logical(
    reader: &mut Reader<'_>,
    kind: i32,
    position: Option<u64>,
) -> Result<(RecordData, Option<u64>)> {
    use RecordData::*;
    let mut parent = None;
    fields(reader)?;
    let transaction_id = if kind <= 3 {
        let id = fields(reader)?.i64()?;
        if id == 0 || id == i64::MIN || (id < 0 && kind != 2) {
            return Err(invalid());
        }
        if let Some(position) = position {
            parent = reference(&mut fields(reader)?, position)?;
            // A restored, checkpoint-covered suffix may lack its original
            // Begin. The history scan verifies where a null parent is legal.
            if parent.is_some() && (kind == 1 || id < 0) {
                return Err(invalid());
            }
        }
        id
    } else {
        0
    };
    let mut body = fields(reader)?;
    let data = match kind {
        1 => Begin {
            transaction_id,
            single: flag(&mut body)?,
            operation: operation(reader, false)?,
        },
        2 if transaction_id < 0 => {
            let redo_only = flag(&mut body)?;
            Atomic {
                transaction_id,
                redo_only,
                operation: operation(reader, redo_only)?,
            }
        }
        2 => {
            if flag(&mut body)? {
                return Err(invalid());
            }
            Operation {
                transaction_id,
                operation: operation(reader, false)?,
            }
        }
        3 => End {
            transaction_id,
            committed: flag(&mut body)?,
        },
        4 => Barrier(body.i64()?),
        6 => Backup(History::read(&mut body)?),
        5 => UpdateEpoch {
            epoch: body.epoch()?,
            primary_replica_id: body.i64()?,
            timestamp_ticks: body.i64()?,
        },
        _ => return Err(invalid()),
    };
    Ok((data, parent))
}

pub(super) fn decode(position: u64, bytes: &[u8]) -> Result<PhysicalRecord> {
    use RecordData::*;
    let mut reader = Reader::new(bytes);
    let mut common = fields(&mut reader)?;
    let kind = common.i32()?;
    let lsn = common.i64()?;
    let mut physical = fields(&mut reader)?;
    let psn = physical.i64()?;
    let previous_physical = reference(&mut physical, position)?;
    if lsn < 0 || psn <= 0 {
        return Err(invalid());
    }
    let mut parent = None;
    let mut linked_physical = None;
    let data = if (1..=6).contains(&kind) {
        let (data, previous) = read_logical(&mut reader, kind, Some(position))?;
        if let Backup(history) = data {
            history.validate_marker(lsn)?;
        }
        parent = previous;
        data
    } else {
        linked_physical = reference(&mut fields(&mut reader)?, position)?;
        let mut body = fields(&mut reader)?;
        match kind {
            7 => {
                let vector = read_vector(&mut body)?;
                let earliest_pending = reference(&mut body, position)?;
                let epoch = body.epoch()?;
                let history = History::read(&mut body)?;
                if history != History::EMPTY {
                    history.validate_marker(lsn)?;
                }
                let periodic_times = if body.remaining() == 0 {
                    (0, 0)
                } else {
                    (body.i64()?, body.i64()?)
                };
                BeginCheckpoint {
                    vector,
                    earliest_pending,
                    epoch,
                    history,
                    periodic_times,
                }
            }
            9 => Indexing(body.epoch()?),
            11 => TruncateTail,
            12 => Information(event(body.i32()?)?),
            8 | 10 | 13 => {
                let head = LogHead {
                    epoch: body.epoch()?,
                    lsn: body.i64()?,
                    psn: body.i64()?,
                    position: reference(&mut body, position)?.ok_or_else(invalid)?,
                };
                let mut extra = fields(&mut reader)?;
                match kind {
                    8 => EndCheckpoint {
                        head,
                        stable: extra.i64()?,
                        begin: reference(&mut extra, position)?.ok_or_else(invalid)?,
                    },
                    10 => TruncateHead {
                        head,
                        stable: flag(&mut extra)?,
                        ticks: if extra.remaining() == 0 {
                            0
                        } else {
                            extra.i64()?
                        },
                    },
                    _ => CompleteCheckpoint(head),
                }
            }
            _ => return Err(unsupported("V2 physical record kind")),
        }
    };
    reader.finish()?;
    Ok(PhysicalRecord {
        position,
        next_position: position + bytes.len() as u64 + 8,
        psn,
        lsn,
        previous_physical,
        linked_physical,
        parent,
        data,
    })
}
