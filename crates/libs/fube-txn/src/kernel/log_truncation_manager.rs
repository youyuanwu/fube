// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF LogTruncationManager.cpp:106-462. Use byte positions, not logical LSNs.

use super::{
    map::{RecordNode, TransactionMap},
    memory_log::MemoryLog,
    status::Status,
};
use crate::{LogSettings, Result};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

pub(super) struct LogTruncationManager {
    pub(super) max_record_bytes: u64,
    pub(super) truncation_interval: Duration,
    checkpoint: u64,
    minimum: u64,
    truncate: u64,
    throttle: u64,
}

#[test]
fn derived_minimum_and_strict_throttle_boundary_use_the_effective_stream_size() {
    let mut settings = LogSettings {
        checkpoint_mb: 51,
        max_stream_size_mb: 204,
        max_accumulated_backup_log_mb: 100,
        ..Default::default()
    };
    let policy = LogTruncationManager::new(&settings).unwrap();
    assert_eq!(policy.minimum, 25 << 20);
    assert_eq!(policy.truncate, 50 << 20);
    assert!(!policy.should_throttle_range(0, 204 << 20));
    assert!(policy.should_throttle_range(0, (204 << 20) + 1));
    settings.optimize_log_for_lower_disk_usage = false;
    assert!(LogTruncationManager::new(&settings).is_err());
    settings.max_stream_size_mb += 1;
    assert!(LogTruncationManager::new(&settings).is_ok());
    settings.min_log_mb = 52;
    assert!(LogTruncationManager::new(&settings).is_err());
    settings.min_log_mb = 0;
    settings.checkpoint_mb = 1;
    assert_eq!(
        LogTruncationManager::new(&settings).unwrap().minimum,
        1 << 20
    );
    settings.checkpoint_mb = u64::MAX;
    assert!(LogTruncationManager::new(&settings).is_err());
}

impl LogTruncationManager {
    pub(super) fn new(settings: &LogSettings) -> Result<Self> {
        let minimum_mb = match settings.min_log_mb {
            0 => (settings.checkpoint_mb / 2).max(1),
            mb => mb,
        };
        let stream_mb = settings.effective_stream_mb();
        let timer_range = Duration::from_millis(1)..=Duration::from_millis(u32::MAX.into());
        if settings.checkpoint_mb == 0
            || (!settings.truncation_interval.is_zero()
                && !timer_range.contains(&settings.truncation_interval))
            || stream_mb > u64::from(u32::MAX)
            || settings.truncate_factor < 2
            || settings.throttle_factor <= settings.truncate_factor
        {
            return Err(Status::InvalidParameter.error());
        }
        // The throttle dominates both checkpoint and truncation thresholds.
        let throttle_mb = settings
            .checkpoint_mb
            .max(minimum_mb)
            .checked_mul(settings.throttle_factor)
            .filter(|&mb| mb < stream_mb)
            .ok_or_else(|| Status::InvalidParameter.error())?;
        Ok(Self {
            max_record_bytes: u64::from(settings.max_record_size_kb) << 10,
            truncation_interval: settings.truncation_interval,
            checkpoint: settings.checkpoint_mb << 20,
            minimum: minimum_mb << 20,
            truncate: (minimum_mb * settings.truncate_factor) << 20,
            throttle: throttle_mb << 20,
        })
    }

    pub(super) fn index_interval(&self) -> u64 {
        self.checkpoint / 50
    }

    pub(super) fn checkpoint_due(&self, tail: u64, begin: u64) -> bool {
        tail.saturating_sub(begin) > self.checkpoint
    }

    pub(super) fn old_transactions(&self, tail: u64, map: &TransactionMap) -> Vec<Arc<RecordNode>> {
        let Some(cutoff) = tail.checked_sub(self.checkpoint / 2) else {
            return Vec::new();
        };
        map.pending()
            .into_iter()
            // An unassigned or out-of-order Begin has no physical position yet.
            .filter(|node| node.physical_position.load(Ordering::Acquire) < cutoff)
            .collect()
    }

    pub(super) fn should_throttle_range(&self, head: u64, tail: u64) -> bool {
        tail.saturating_sub(head) > self.throttle
    }

    pub(super) fn truncation_candidate(&self, log: &MemoryLog, periodic: bool) -> Option<u64> {
        self.select_head(
            periodic,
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
        periodic: bool,
        head: u64,
        tail: u64,
        anchor: u64,
        mut newest_first: impl Iterator<Item = u64>,
    ) -> Option<u64> {
        if !periodic && tail - head < self.truncate {
            return None;
        }
        // Preserve the completed checkpoint's earliest pending Begin. Live
        // readers delay physical reclamation, not this logical selection.
        newest_first.find(|&position| {
            head < position
                && position < anchor
                && (periodic
                    || (position - head >= self.checkpoint / 2 && tail - position >= self.minimum))
        })
    }
}
