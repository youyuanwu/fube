// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF LogTruncationManager.cpp:106-462. Use byte positions, not logical LSNs.

use super::{map::TransactionMap, memory_log::MemoryLog, status::Status};
use crate::{Result, TransactionId, VolatileLogSettings};

pub(super) struct LogTruncationManager {
    checkpoint: u64,
    minimum: u64,
    truncate: u64,
    throttle: u64,
}

impl LogTruncationManager {
    pub(super) fn new(settings: &VolatileLogSettings) -> Result<Self> {
        if !(1..=1024).contains(&settings.checkpoint_mb)
            || !(1..=1024).contains(&settings.min_log_mb)
            || settings.truncate_factor < 2
            || settings.throttle_factor <= settings.truncate_factor
        {
            return Err(Status::InvalidParameter.error());
        }
        let checkpoint = settings.checkpoint_mb * 1024 * 1024;
        let minimum = settings.min_log_mb * 1024 * 1024;
        let truncate = minimum
            .checked_mul(settings.truncate_factor)
            .ok_or_else(|| Status::InvalidParameter.error())?;
        let throttle = checkpoint
            .max(minimum)
            .checked_mul(settings.throttle_factor)
            .ok_or_else(|| Status::InvalidParameter.error())?;
        Ok(Self {
            checkpoint,
            minimum,
            truncate,
            throttle,
        })
    }

    pub(super) fn index_interval(&self) -> u64 {
        self.checkpoint / 50
    }

    pub(super) fn should_checkpoint(&self, log: &MemoryLog) -> bool {
        log.completed
            .as_ref()
            .is_some_and(|cp| self.checkpoint_due(log.tail_position, cp.begin_position))
    }

    pub(super) fn checkpoint_due(&self, tail: u64, begin: u64) -> bool {
        tail.saturating_sub(begin) > self.checkpoint
    }

    pub(super) fn old_transactions(
        &self,
        log: &MemoryLog,
        map: &TransactionMap,
    ) -> Vec<TransactionId> {
        let Some(cutoff) = log.tail_position.checked_sub(self.checkpoint / 2) else {
            return Vec::new();
        };
        map.pending()
            .into_iter()
            .take_while(|node| log.position_of(node).is_some_and(|pos| pos < cutoff))
            .filter_map(|node| node.transaction_id())
            .collect()
    }

    pub(super) fn should_throttle(&self, log: &MemoryLog) -> bool {
        log.tail_position - log.head_identity().0 > self.throttle
    }

    pub(super) fn truncation_candidate(&self, log: &MemoryLog) -> Option<u64> {
        self.select_head(
            log.head_identity().0,
            log.tail_position,
            log.completed.as_ref()?.reader_position,
            log.index_positions()
                .rev()
                .filter(|&p| p < log.flushed_position),
        )
    }

    pub(super) fn select_head(
        &self,
        head: u64,
        tail: u64,
        anchor: u64,
        mut newest_first: impl Iterator<Item = u64>,
    ) -> Option<u64> {
        if tail - head < self.truncate {
            return None;
        }
        // Preserve the completed checkpoint's earliest pending Begin. Live
        // readers delay physical reclamation, not this logical selection.
        newest_first.find(|&position| {
            position < anchor
                && position.saturating_sub(head) >= self.checkpoint / 2
                && tail - position >= self.minimum
        })
    }
}
