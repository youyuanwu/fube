// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! LogRecord::WriteRecord with isPhysicalWrite=false. The offsets that
//! survive serialization refer to the source log, not the backup stream.

use crate::{
    kernel::{
        copy_codec::{read_vector, valid_vector},
        memory_log::vector_bytes,
        native_bytes::{invalid, put_epoch, unsupported, Reader},
        record::{check_size, PhysicalRecordType, Record},
    },
    storage::{
        codec::{event, fields, flag, frame, logical_kind, read_logical, section},
        InformationEvent, LogHead, PhysicalRecord, ProgressEntry, RecordData,
    },
    BackupVersion, Epoch, Result,
};
use uuid::Uuid;

/// Completion fields shared by BackupLogRecord and BeginCheckpointLogRecord.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct History {
    /// Completed backup, or the empty GUID for the initial checkpoint.
    pub backup_id: Uuid,
    /// Highest backed-up epoch and LSN.
    pub version: BackupVersion,
    /// Number of backed-up log records.
    pub count: u32,
    /// Accumulated log size in KiB.
    pub size_kb: u32,
}

impl History {
    /// Native zero backup record. Only valid as checkpoint history.
    pub const EMPTY: Self = Self {
        backup_id: Uuid::nil(),
        version: BackupVersion {
            epoch: Epoch::ZERO,
            lsn: 0,
        },
        count: 0,
        size_kb: 0,
    };

    pub(crate) fn validate_marker(&self, lsn: i64) -> Result<()> {
        if self.backup_id.is_nil()
            || self.version.epoch.data_loss_number < 0
            || self.version.epoch.configuration_number < 0
            || self.version.lsn < 0
            || (lsn != -1 && self.version.lsn >= lsn)
            || self.count == 0
            || self.size_kb == 0
        {
            return Err(crate::Error::InvalidInput("invalid V2 backup completion"));
        }
        Ok(())
    }

    pub(crate) fn read(reader: &mut Reader<'_>) -> Result<Self> {
        Ok(Self {
            backup_id: Uuid::from_bytes_le(reader.take(16)?.try_into().unwrap()),
            version: BackupVersion {
                epoch: reader.epoch()?,
                lsn: reader.i64()?,
            },
            count: reader.u32()?,
            size_kb: reader.u32()?,
        })
    }

    pub(crate) fn write(&self, bytes: &mut Vec<u8>) {
        bytes.extend(self.backup_id.to_bytes_le());
        put_epoch(bytes, self.version.epoch);
        bytes.extend(self.version.lsn.to_le_bytes());
        bytes.extend(self.count.to_le_bytes());
        bytes.extend(self.size_kb.to_le_bytes());
    }
}

/// LogHeadRecord without the physical head offset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    /// Epoch at the head index.
    pub epoch: Epoch,
    /// Logical sequence number of the index.
    pub lsn: i64,
    /// Physical sequence number of the source index.
    pub psn: i64,
}

impl From<LogHead> for Head {
    fn from(head: LogHead) -> Self {
        Self {
            epoch: head.epoch,
            lsn: head.lsn,
            psn: head.psn,
        }
    }
}

/// Backup record fields. Physical links omitted by SF are deliberately
/// absent rather than fabricated as positions in a new log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordBody {
    /// Transaction, atomic operation, barrier or epoch update.
    Logical(RecordData),
    /// Backup completion marker, logical record type 6.
    Backup(History),
    /// Physical epoch index.
    Indexing(Epoch),
    /// Checkpoint prepare.
    BeginCheckpoint {
        /// Progress at prepare.
        vector: Vec<ProgressEntry>,
        /// Backward byte distance to the earliest pending Begin, or zero.
        pending_offset: u64,
        /// Epoch at the replay start.
        epoch: Epoch,
        /// Last completed backup at prepare.
        history: History,
        /// Periodic checkpoint and truncation timestamps.
        periodic_times: (i64, i64),
    },
    /// Checkpoint prepared, without a physical Begin offset.
    EndCheckpoint {
        /// Head at prepare.
        head: Head,
        /// Last stable LSN.
        stable: i64,
    },
    /// Checkpoint published.
    CompleteCheckpoint(Head),
    /// Head truncation.
    TruncateHead {
        /// New head index.
        head: Head,
        /// Native stability flag.
        stable: bool,
        /// Periodic truncation timestamp.
        ticks: i64,
    },
    /// Physical tail truncation.
    TruncateTail,
    /// Replica lifecycle boundary.
    Information(InformationEvent),
}

impl RecordBody {
    pub(super) fn is_logical(&self) -> bool {
        matches!(self, Self::Logical(_) | Self::Backup(_))
    }
}

/// One native backup frame, not a physical KTL log record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogRecord {
    /// Logical tail at this record.
    pub lsn: i64,
    /// Source linked-physical distance, zero for logical or unlinked records.
    pub linked_offset: u64,
    /// Record-specific fields.
    pub data: RecordBody,
}

impl TryFrom<PhysicalRecord> for LogRecord {
    type Error = crate::Error;

    fn try_from(record: PhysicalRecord) -> Result<Self> {
        let offset = |target| match target {
            None => Ok(0),
            Some(p) if p < record.position => Ok(record.position - p),
            _ => Err(invalid()),
        };
        let data = match record.data {
            RecordData::Backup(history) => RecordBody::Backup(history),
            RecordData::Indexing(epoch) => RecordBody::Indexing(epoch),
            RecordData::BeginCheckpoint {
                vector,
                earliest_pending,
                epoch,
                history,
                periodic_times,
            } => RecordBody::BeginCheckpoint {
                vector,
                pending_offset: offset(earliest_pending)?,
                epoch,
                periodic_times,
                history,
            },
            RecordData::EndCheckpoint { head, stable, .. } => RecordBody::EndCheckpoint {
                head: head.into(),
                stable,
            },
            RecordData::CompleteCheckpoint(head) => RecordBody::CompleteCheckpoint(head.into()),
            RecordData::TruncateHead {
                head,
                stable,
                ticks,
            } => RecordBody::TruncateHead {
                head: head.into(),
                stable,
                ticks,
            },
            RecordData::TruncateTail => RecordBody::TruncateTail,
            RecordData::Information(event) => RecordBody::Information(event),
            data => RecordBody::Logical(data),
        };
        Ok(Self {
            lsn: record.lsn,
            linked_offset: offset(record.linked_physical)?,
            data,
        })
    }
}

impl LogRecord {
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        use RecordBody::*;
        if self.data.is_logical() && self.linked_offset != 0 {
            return Err(invalid());
        }
        let mut body = Vec::new();
        let mut head = None;
        let kind = match &self.data {
            Logical(data) => {
                match data {
                    RecordData::Backup(_) => return Err(invalid()),
                    RecordData::Atomic { transaction_id, .. }
                        if *transaction_id >= 0 || *transaction_id == i64::MIN =>
                    {
                        return Err(invalid())
                    }
                    RecordData::Begin { transaction_id, .. }
                    | RecordData::Operation { transaction_id, .. }
                    | RecordData::End { transaction_id, .. }
                        if *transaction_id <= 0 =>
                    {
                        return Err(invalid())
                    }
                    _ => {}
                }
                let record = Record {
                    lsn: self.lsn,
                    kind: logical_kind(data)?,
                };
                return frame(record.encode()?.to_segments());
            }
            Backup(history) => {
                let record = Record {
                    lsn: self.lsn,
                    kind: crate::kernel::record::RecordKind::Backup(*history),
                };
                return frame(record.encode()?.to_segments());
            }
            Indexing(epoch) => {
                put_epoch(&mut body, *epoch);
                PhysicalRecordType::Indexing as i32
            }
            BeginCheckpoint {
                vector,
                pending_offset,
                epoch,
                history,
                periodic_times,
            } => {
                if !valid_vector(vector) {
                    return Err(invalid());
                }
                body = vector_bytes(vector);
                body.extend(pending_offset.to_le_bytes());
                put_epoch(&mut body, *epoch);
                history.write(&mut body);
                body.extend(periodic_times.0.to_le_bytes());
                body.extend(periodic_times.1.to_le_bytes());
                PhysicalRecordType::BeginCheckpoint as i32
            }
            EndCheckpoint {
                head: index,
                stable,
            } => {
                head = Some(index);
                body.extend(stable.to_le_bytes());
                PhysicalRecordType::EndCheckpoint as i32
            }
            CompleteCheckpoint(index) => {
                head = Some(index);
                PhysicalRecordType::CompleteCheckpoint as i32
            }
            TruncateHead {
                head: index,
                stable,
                ticks,
            } => {
                head = Some(index);
                body.push(u8::from(*stable));
                body.extend(ticks.to_le_bytes());
                PhysicalRecordType::TruncateHead as i32
            }
            TruncateTail => PhysicalRecordType::TruncateTail as i32,
            Information(event) => {
                body.extend((*event as i32).to_le_bytes());
                PhysicalRecordType::Information as i32
            }
        };
        let mut common = kind.to_le_bytes().to_vec();
        common.extend(self.lsn.to_le_bytes());
        let mut sections = vec![section(&common)];
        sections.push(section(&self.linked_offset.to_le_bytes()));
        if let Some(head) = head {
            let mut fields = Vec::new();
            put_epoch(&mut fields, head.epoch);
            fields.extend(head.lsn.to_le_bytes());
            fields.extend(head.psn.to_le_bytes());
            sections.push(section(&fields));
        }
        sections.push(section(&body));
        frame(sections)
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        use RecordBody::*;
        check_size(1, bytes.len())?;
        let mut reader = Reader::new(bytes);
        let mut common = fields(&mut reader)?;
        let kind = common.i32()?;
        let lsn = common.i64()?;
        let mut linked_offset = 0;
        let data = match kind {
            1..=6 => match read_logical(&mut reader, kind, None)?.0 {
                RecordData::Backup(history) => {
                    history.validate_marker(lsn)?;
                    Backup(history)
                }
                data => Logical(data),
            },
            7..=13 => {
                linked_offset = fields(&mut reader)?.i64()? as u64;
                let mut body = fields(&mut reader)?;
                match kind {
                    7 => BeginCheckpoint {
                        vector: read_vector(&mut body)?,
                        pending_offset: body.i64()? as u64,
                        epoch: body.epoch()?,
                        history: History::read(&mut body)?,
                        periodic_times: if body.remaining() == 0 {
                            (0, 0)
                        } else {
                            (body.i64()?, body.i64()?)
                        },
                    },
                    9 => Indexing(body.epoch()?),
                    11 => TruncateTail,
                    12 => Information(event(body.i32()?)?),
                    8 | 10 | 13 => {
                        let head = Head {
                            epoch: body.epoch()?,
                            lsn: body.i64()?,
                            psn: body.i64()?,
                        };
                        let mut extra = fields(&mut reader)?;
                        match kind {
                            8 => EndCheckpoint {
                                head,
                                stable: extra.i64()?,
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
                    _ => unreachable!(),
                }
            }
            _ => return Err(unsupported("V2 backup record kind")),
        };
        reader.finish()?;
        Ok(Self {
            lsn,
            linked_offset,
            data,
        })
    }
}
