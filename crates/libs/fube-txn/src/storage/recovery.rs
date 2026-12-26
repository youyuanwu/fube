// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF RecoveryManager::OpenAsync / PerformRecoveryAsync, LogRecordsMap and
//! OperationProcessor::ApplyCallback for the standalone ordinary-record profile.

use super::{
    writer::State, InformationEvent, LogHead, Operation, PhysicalLogReader, PhysicalRecord,
    ProgressEntry, RecordData,
};
use crate::{
    kernel::{
        copy_codec::{epoch_key, valid_vector},
        native_bytes::invalid,
    },
    Epoch, Error, Result, TransactionId,
};
use std::collections::BTreeMap;

/// Open-time disposition of a marked V2 log.
pub enum Recovery<'a> {
    /// The service was removing its local state. Do not replay it.
    RemovingState,
    /// Validated checkpoint and forward replay boundaries.
    Replay(RecoveryPlan<'a>),
}

/// Reconstructed log state, not proof that provider files have been published.
#[derive(Debug)]
pub struct RecoveryInfo {
    /// Current indexing record, possibly newer than the head in EndCheckpoint.
    pub head: LogHead,
    /// Position of the BeginCheckpoint selected by the last EndCheckpoint.
    pub begin_checkpoint: u64,
    /// Position of that EndCheckpoint.
    pub end_checkpoint: u64,
    /// Matching CompleteCheckpoint, absent if publication must be finished.
    pub complete_checkpoint: Option<u64>,
    /// Provider snapshot LSN, distinct from both EndCheckpoint and the tail.
    pub checkpoint_lsn: i64,
    /// Earliest pending Begin, or BeginCheckpoint when none was pending.
    pub replay_start: u64,
    /// Epoch at the replay boundary, before any intervening epoch changes.
    pub replay_epoch: Epoch,
    /// Last logical sequence number in the marked log.
    pub tail_lsn: i64,
    /// Last physical sequence number in the marked log.
    pub tail_psn: i64,
    /// Last stability observation from EndCheckpoint or a later barrier.
    pub stable_lsn: i64,
    /// Last retained redo-only atomic operation, or zero if none was recovered.
    pub last_atomic_redo_lsn: i64,
    /// Last backup from the selected checkpoint or a subsequent marker.
    pub last_backup: super::backup::History,
    /// Checkpoint progress vector extended by subsequent epoch records.
    pub vector: Vec<ProgressEntry>,
    /// Open transactions mapped to (Begin, latest operation) byte positions.
    pub pending: BTreeMap<TransactionId, (u64, u64)>,
}

/// A validated replay range tied to the same locked, marked log.
pub struct RecoveryPlan<'a> {
    reader: &'a PhysicalLogReader<'a>,
    info: Box<RecoveryInfo>,
    highest_transaction_id: TransactionId,
}

/// One committed operation. A multi-operation transaction shares one commit LSN.
#[derive(Debug, PartialEq, Eq)]
pub struct RecoveryOperation {
    /// Original signed transaction identity.
    pub transaction_id: TransactionId,
    /// LSN of the individual Begin or Operation.
    pub lsn: i64,
    /// LSN of the committed End or single-operation Begin.
    pub commit_lsn: i64,
    /// Original segmented data, without interpreting provider metadata.
    pub operation: Operation,
}

impl PhysicalLogReader<'_> {
    /// Locate the last ended checkpoint and reconstruct the retained log.
    /// Does not write completion records, create live transactions or run Apply.
    pub fn recover(&self) -> Result<Recovery<'_>> {
        let tail = self.read_previous(self.end())?.ok_or_else(invalid)?;
        if matches!(
            tail.data,
            RecordData::Information(InformationEvent::RemovingState)
        ) {
            return Ok(Recovery::RemovingState);
        }
        let mut info = self.discover(tail)?;
        let (state, highest_transaction_id) = State::restore(self, info.head.position, &mut info)?;
        info.pending = state.pending;
        Ok(Recovery::Replay(RecoveryPlan {
            reader: self,
            info: Box::new(info),
            highest_transaction_id,
        }))
    }

    pub(super) fn discover(&self, tail: PhysicalRecord) -> Result<RecoveryInfo> {
        use RecordData::*;
        let (tail_lsn, tail_psn) = (tail.lsn, tail.psn);
        let mut record = if tail.data.is_logical() {
            self.required(tail.previous_physical.ok_or_else(invalid)?)?
        } else {
            tail
        };
        if !matches!(
            record.data,
            TruncateHead { .. } | CompleteCheckpoint(_) | EndCheckpoint { .. }
        ) {
            record = self.required(record.linked_physical.ok_or_else(invalid)?)?;
        }
        let mut head = None;
        let mut complete_checkpoint = None;
        // Decoded links are strictly backward, including through consecutive trims.
        let (begin_checkpoint, stable_lsn) = loop {
            match record.data {
                TruncateHead { head: index, .. } => {
                    head.get_or_insert(index);
                }
                CompleteCheckpoint(index) if complete_checkpoint.is_none() => {
                    head.get_or_insert(index);
                    complete_checkpoint = Some(record.position);
                }
                EndCheckpoint {
                    head: index,
                    begin,
                    stable,
                } => {
                    head.get_or_insert(index);
                    break (begin, stable);
                }
                _ => return Err(invalid()),
            }
            record = self.required(record.linked_physical.ok_or_else(invalid)?)?;
        };
        let head = head.ok_or_else(invalid)?;
        let begin = self.required(begin_checkpoint)?;
        let BeginCheckpoint {
            earliest_pending,
            vector,
            epoch,
            history,
            ..
        } = begin.data
        else {
            return Err(invalid());
        };
        let replay_start = earliest_pending.unwrap_or(begin_checkpoint);
        if head.position < self.start() || head.position >= replay_start || stable_lsn < begin.lsn {
            return Err(Error::InvalidInput("invalid V2 recovery checkpoint"));
        }
        Ok(RecoveryInfo {
            head,
            begin_checkpoint,
            end_checkpoint: record.position,
            complete_checkpoint,
            checkpoint_lsn: begin.lsn,
            replay_start,
            replay_epoch: epoch,
            tail_lsn,
            tail_psn,
            stable_lsn,
            last_atomic_redo_lsn: 0,
            last_backup: history,
            vector,
            pending: BTreeMap::new(),
        })
    }

    pub(super) fn required(&self, position: u64) -> Result<PhysicalRecord> {
        self.read_at(position)?.ok_or_else(invalid)
    }

    pub(crate) fn undo_batch(&self, record: PhysicalRecord) -> Result<Option<ReplayBatch<'_>>> {
        let (transaction_id, single, positions) = match record.data {
            RecordData::Begin {
                transaction_id,
                single: true,
                operation,
            }
            | RecordData::Atomic {
                transaction_id,
                redo_only: false,
                operation,
            } => (transaction_id, Some(operation), Positions::Undo(None)),
            RecordData::Atomic {
                redo_only: true, ..
            } => return Err(invalid()),
            RecordData::End {
                transaction_id,
                committed: true,
            } => (
                transaction_id,
                None,
                Positions::Undo(Some(record.parent.ok_or_else(invalid)?)),
            ),
            _ => return Ok(None),
        };
        Ok(Some(ReplayBatch {
            reader: self,
            transaction_id,
            commit_lsn: record.lsn,
            single,
            positions,
        }))
    }
}

impl RecordData {
    pub(super) fn transaction_id(&self) -> Option<TransactionId> {
        match self {
            Self::Begin { transaction_id, .. }
            | Self::Operation { transaction_id, .. }
            | Self::Atomic { transaction_id, .. }
            | Self::End { transaction_id, .. } => Some(*transaction_id),
            _ => None,
        }
    }
}

impl RecoveryInfo {
    pub(super) fn observe(&mut self, record: &PhysicalRecord, epoch: &mut Epoch) -> Result<()> {
        use RecordData::*;
        if record.position < self.replay_start {
            return Ok(());
        }
        match record.data {
            UpdateEpoch {
                epoch: next,
                primary_replica_id,
                timestamp_ticks,
            } => {
                let slot = self
                    .vector
                    .partition_point(|e| epoch_key(e.epoch) < epoch_key(next));
                if record.position < self.begin_checkpoint {
                    if !self
                        .vector
                        .get(slot)
                        .is_some_and(|e| e.epoch == next && e.lsn == record.lsn)
                    {
                        return Err(invalid());
                    }
                } else {
                    self.vector.insert(
                        slot,
                        ProgressEntry {
                            epoch: next,
                            lsn: record.lsn,
                            primary: primary_replica_id,
                            ticks: timestamp_ticks,
                        },
                    );
                    if !valid_vector(&self.vector) {
                        return Err(invalid());
                    }
                }
                if epoch_key(next) > epoch_key(*epoch) {
                    *epoch = next;
                }
            }
            BeginCheckpoint { .. } if record.position == self.begin_checkpoint => {
                if self.vector.last().is_none_or(|entry| entry.epoch != *epoch) {
                    return Err(invalid());
                }
            }
            Indexing(index) if index != *epoch => return Err(invalid()),
            Backup(history) if record.position > self.begin_checkpoint => {
                self.last_backup = history
            }
            Barrier(stable) if record.position > self.end_checkpoint => self.stable_lsn = stable,
            _ => {}
        }
        Ok(())
    }
}

impl RecoveryPlan<'_> {
    /// Inspect the recovery frontiers before deciding how to open providers.
    pub fn info(&self) -> &RecoveryInfo {
        &self.info
    }

    pub(crate) fn into_info(self) -> RecoveryInfo {
        *self.info
    }

    pub(crate) fn highest_transaction_id(&self) -> Result<TransactionId> {
        let mut highest = self.highest_transaction_id;
        // A selected head may still await physical reclamation. Its retained
        // prefix also contributes to the hosted replica's identity frontier.
        if self.reader.start() < self.info.head.position {
            for record in self.reader.records() {
                let record = record?;
                if record.position >= self.info.head.position {
                    break;
                }
                highest = highest.max(record.data.transaction_id().unwrap_or(0).abs());
            }
        }
        Ok(highest)
    }

    pub(crate) fn records(&self) -> impl Iterator<Item = Result<PhysicalRecord>> + '_ {
        self.reader.records_from(self.info.head.position)
    }

    pub(crate) fn pending_head(&self, head: LogHead) -> bool {
        head == self.info.head && head.position > self.reader.start()
    }

    pub(crate) fn completing_first_checkpoint(&self) -> Result<bool> {
        Ok(self.info.complete_checkpoint.is_none()
            && self
                .reader
                .required(self.info.end_checkpoint)?
                .linked_physical
                .is_none())
    }

    /// Visit committed redo in commit order, then constituent order. The caller
    /// must first restore the selected checkpoint, finishing publication if needed.
    /// Stops on the first error; previous callbacks are not rolled back.
    pub fn replay(&self, mut apply: impl FnMut(RecoveryOperation) -> Result<()>) -> Result<()> {
        for commit in self.commits() {
            for operation in commit? {
                apply(operation?)?;
            }
        }
        Ok(())
    }

    pub(crate) fn commits(&self) -> impl Iterator<Item = Result<ReplayBatch<'_>>> {
        use RecordData::*;
        let mut pending = BTreeMap::<TransactionId, Vec<u64>>::new();
        self.reader
            .records_from(self.info.replay_start)
            .filter_map(move |record| {
                let record = match record {
                    Ok(record) => record,
                    Err(error) => return Some(Err(error)),
                };
                let covered = record.lsn <= self.info.checkpoint_lsn;
                let (transaction_id, single, positions) = match record.data {
                    Begin {
                        transaction_id,
                        single: true,
                        operation,
                    }
                    | Atomic {
                        transaction_id,
                        operation,
                        ..
                    } if !covered => (transaction_id, Some(operation), Vec::new()),
                    Begin {
                        transaction_id,
                        single: false,
                        ..
                    } => {
                        pending.insert(transaction_id, vec![record.position]);
                        return None;
                    }
                    Operation { transaction_id, .. } => {
                        if let Some(chain) = pending.get_mut(&transaction_id) {
                            chain.push(record.position);
                        } else if !covered {
                            return Some(Err(invalid()));
                        }
                        return None;
                    }
                    End {
                        transaction_id,
                        committed,
                    } => {
                        let chain = pending.remove(&transaction_id);
                        if !committed || covered {
                            return None;
                        }
                        let Some(chain) = chain else {
                            return Some(Err(invalid()));
                        };
                        (transaction_id, None, chain)
                    }
                    _ => return None,
                };
                Some(Ok(ReplayBatch {
                    reader: self.reader,
                    transaction_id,
                    commit_lsn: record.lsn,
                    single,
                    positions: Positions::Redo(positions.into_iter()),
                }))
            })
    }
}

// Forward replay collects positions until End; undo follows parent links
// directly, including any constituents before the retained tail.
enum Positions {
    Redo(std::vec::IntoIter<u64>),
    Undo(Option<u64>),
}

pub(crate) struct ReplayBatch<'a> {
    reader: &'a PhysicalLogReader<'a>,
    transaction_id: TransactionId,
    commit_lsn: i64,
    single: Option<Operation>,
    positions: Positions,
}

impl Iterator for ReplayBatch<'_> {
    type Item = Result<RecoveryOperation>;

    fn next(&mut self) -> Option<Self::Item> {
        let part = if let Some(operation) = self.single.take() {
            Ok((self.commit_lsn, operation))
        } else {
            let position = match &mut self.positions {
                Positions::Redo(chain) => chain.next()?,
                Positions::Undo(parent) => parent.take()?,
            };
            self.reader.required(position).and_then(|part| {
                if let Positions::Undo(parent) = &mut self.positions {
                    *parent = part.parent;
                }
                match part.data {
                    RecordData::Begin {
                        transaction_id,
                        single: false,
                        operation,
                    }
                    | RecordData::Operation {
                        transaction_id,
                        operation,
                    } if transaction_id == self.transaction_id => Ok((part.lsn, operation)),
                    _ => Err(invalid()),
                }
            })
        };
        Some(part.map(|(lsn, operation)| RecoveryOperation {
            transaction_id: self.transaction_id,
            commit_lsn: self.commit_lsn,
            lsn,
            operation,
        }))
    }
}
