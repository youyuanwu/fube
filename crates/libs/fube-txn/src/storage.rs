// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Standalone V2 physical log and State Manager registry checkpoints.
//!
//! These APIs do not construct a replica or establish quorum. Provider callbacks
//! run only through explicit [`RecoveredProviders::recover`].
//! The runtime's volatile profile is unchanged. [`StateManagerCheckpoint`]
//! publishes registry files separately from the KTL log. Log positions are zero-based logical
//! stream bytes, not RVD addresses. File work is blocking unless submitted
//! through [`AsyncPhysicalLogWriter`].

pub mod backup;
mod checkpoint;
mod checkpoint_files;
pub(crate) mod codec;
pub mod file_block;
mod reader;
mod recovery;
mod writer;

pub use crate::kernel::{
    memory_log::ProgressEntry, record::InformationEvent,
    registry_codec::Metadata as RegistryMetadata, state_manager::ProviderMode, RecoveredProviders,
};
pub use checkpoint::StateManagerCheckpoint;
pub use checkpoint_files::CheckpointFiles;
pub use reader::PhysicalLogReader;
pub(crate) use reader::ReadWindow;
pub use recovery::{Recovery, RecoveryInfo, RecoveryOperation, RecoveryPlan};
pub(crate) use writer::LogReader;
pub use writer::{AsyncPhysicalLogWriter, PhysicalLogWriter};

use crate::{Epoch, OperationData, TransactionId};

pub(crate) const DEFAULT_READ_AHEAD: usize = 1024 * 1024;

/// Serialized operation buffers. Null, empty and empty-segment data are distinct.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Operation {
    /// Provider metadata.
    pub metadata: Option<OperationData>,
    /// Forward operation.
    pub redo: Option<OperationData>,
    /// Reverse operation.
    pub undo: Option<OperationData>,
}

impl Operation {
    /// Encode a State Manager insert. Replay assigns the creation LSN from
    /// the operation, not the row's checkpoint LSN fields.
    pub fn insert_provider(row: &RegistryMetadata) -> crate::Result<Self> {
        row.validate()?;
        let (metadata, redo) = row.insert_data()?;
        Self {
            metadata: Some(metadata),
            redo: Some(redo),
            undo: None,
        }
        .named(crate::kernel::state_manager::REGISTRY_ID)
    }

    /// Encode a State Manager soft delete by provider name and identity.
    pub fn remove_provider(row: &RegistryMetadata) -> crate::Result<Self> {
        Self {
            metadata: Some(row.remove_data()?),
            ..Self::default()
        }
        .named(crate::kernel::state_manager::REGISTRY_ID)
    }

    /// Wrap the user metadata in the native envelope for State Manager Apply.
    pub fn named(mut self, provider: crate::StateProviderId) -> crate::Result<Self> {
        if provider == 0 {
            return Err(crate::Error::InvalidInput("empty Apply provider identity"));
        }
        self.metadata = Some(crate::kernel::named::encode(
            provider,
            self.metadata.as_ref(),
        )?);
        Ok(self)
    }
}

/// Identity of a retained indexing record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogHead {
    /// Byte position of the indexing record.
    pub position: u64,
    /// Physical sequence number.
    pub psn: i64,
    /// Logical sequence number.
    pub lsn: i64,
    /// Epoch at this index.
    pub epoch: Epoch,
}

/// Supported V2 record bodies. All references are absolute byte positions;
/// the codec converts them to and from native relative offsets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordData {
    /// Start an ordinary transaction or commit a single operation.
    Begin {
        /// Positive transaction identity.
        transaction_id: TransactionId,
        /// Whether the Begin is itself the commit.
        single: bool,
        /// First operation.
        operation: Operation,
    },
    /// Append to an open transaction.
    Operation {
        /// Positive transaction identity.
        transaction_id: TransactionId,
        /// Additional operation.
        operation: Operation,
    },
    /// A standalone OperationLogRecord, with no parent or subsequent End.
    Atomic {
        /// Negative, representable transaction identity.
        transaction_id: TransactionId,
        /// If true, the record omits the undo field and cannot be rolled back.
        redo_only: bool,
        /// Operation committed at the record's own LSN.
        operation: Operation,
    },
    /// End an open transaction.
    End {
        /// Positive transaction identity.
        transaction_id: TransactionId,
        /// Commit rather than abort.
        committed: bool,
    },
    /// Replicated barrier and its previously stable LSN.
    Barrier(i64),
    /// Logical completion of a previously uploaded backup.
    Backup(backup::History),
    /// Epoch update at the current logical tail.
    UpdateEpoch {
        /// New epoch.
        epoch: Epoch,
        /// Primary replica identity.
        primary_replica_id: i64,
        /// Native DateTime ticks.
        timestamp_ticks: i64,
    },
    /// Physical index at this epoch.
    Indexing(Epoch),
    /// Checkpoint snapshot and last completed backup.
    BeginCheckpoint {
        /// Epoch progress at prepare.
        vector: Vec<ProgressEntry>,
        /// Earliest outstanding multi-operation Begin, if any.
        earliest_pending: Option<u64>,
        /// Epoch at the replay start.
        epoch: Epoch,
        /// Last completed backup, or [`backup::History::EMPTY`].
        history: backup::History,
        /// Periodic checkpoint and truncation timestamps.
        periodic_times: (i64, i64),
    },
    /// Provider checkpoint files have been prepared.
    EndCheckpoint {
        /// Current log head.
        head: LogHead,
        /// Corresponding BeginCheckpoint position.
        begin: u64,
        /// Last stable LSN.
        stable: i64,
    },
    /// Provider checkpoint publication completed.
    CompleteCheckpoint(LogHead),
    /// Record a new head. Does not itself reclaim KTL bytes.
    TruncateHead {
        /// New indexing record.
        head: LogHead,
        /// Native stability flag.
        stable: bool,
        /// Native periodic truncation timestamp.
        ticks: i64,
    },
    /// Physical record following a successful logical tail cut. Not redo data.
    TruncateTail,
    /// Physical lifecycle event.
    Information(InformationEvent),
}

/// One decoded V2 record with its physical chain links.
#[derive(Debug, PartialEq, Eq)]
pub struct PhysicalRecord {
    /// Start of the leading length word.
    pub position: u64,
    /// Exclusive end, after the trailing length word.
    pub next_position: u64,
    /// Increases for every frame.
    pub psn: i64,
    /// Logical tail; several physical frames can share it.
    pub lsn: i64,
    /// Previous nonlogical record.
    pub previous_physical: Option<u64>,
    /// Previous EndCheckpoint, CompleteCheckpoint or TruncateHead for physical records.
    pub linked_physical: Option<u64>,
    /// Previous operation in the same transaction.
    pub parent: Option<u64>,
    /// Decoded record body.
    pub data: RecordData,
}
