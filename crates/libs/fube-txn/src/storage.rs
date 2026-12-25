// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Standalone, blocking V2 physical log and State Manager registry checkpoints.
//!
//! These APIs do not construct a replica, replay providers or establish quorum.
//! The runtime's volatile profile is unchanged. [`StateManagerCheckpoint`]
//! publishes registry files separately from the KTL log. Log positions are zero-based logical
//! stream bytes, not RVD addresses. Only an explicit [`PhysicalLogWriter::flush`]
//! marks a batch for recovery.

mod checkpoint;
pub(crate) mod codec;
mod reader;
mod recovery;
mod writer;

pub use crate::kernel::{
    memory_log::ProgressEntry, provider::ProviderMode, record::InformationEvent,
    registry_codec::Metadata as RegistryMetadata,
};
pub use checkpoint::StateManagerCheckpoint;
pub use reader::PhysicalLogReader;
pub use recovery::{Recovery, RecoveryInfo, RecoveryOperation, RecoveryPlan};
pub use writer::PhysicalLogWriter;

use crate::{Epoch, OperationData, TransactionId};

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
    /// End an open transaction.
    End {
        /// Positive transaction identity.
        transaction_id: TransactionId,
        /// Commit rather than abort.
        committed: bool,
    },
    /// Replicated barrier and its previously stable LSN.
    Barrier(i64),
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
    /// Checkpoint snapshot with no backup history.
    BeginCheckpoint {
        /// Epoch progress at prepare.
        vector: Vec<ProgressEntry>,
        /// Earliest outstanding multi-operation Begin, if any.
        earliest_pending: Option<u64>,
        /// Epoch at the replay start.
        epoch: Epoch,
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
