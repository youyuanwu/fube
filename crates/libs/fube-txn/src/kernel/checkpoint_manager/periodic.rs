// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF CheckpointManager.cpp:1835-1940, LogTruncationManager.cpp:468-585.

use super::{CheckpointManager, ProcessingRole};
use crate::{kernel::identity::native_system_time, Cancellation, Result};
use std::time::Duration;

#[derive(Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Idle,
    Ready,
    Checkpoint(i64),
    CheckpointCompleted,
    Truncating,
}

#[derive(Default)]
pub(super) struct Periodic {
    phase: Phase,
    times: (i64, i64),
}

impl Periodic {
    fn delay(&self, interval: Duration, now: i64) -> Duration {
        let last = match self.phase {
            Phase::Checkpoint(ticks) => ticks,
            _ => self.times.0,
        };
        let elapsed = now.saturating_sub(last).max(0) as u64;
        let remaining = interval.saturating_sub(Duration::from_millis(elapsed / 10_000));
        if remaining.is_zero() && self.phase != Phase::Idle {
            interval
        } else {
            remaining
        }
    }

    pub(super) fn ready(&self) -> bool {
        self.phase == Phase::Ready
    }

    pub(super) fn checkpoint_started(&self) -> bool {
        matches!(self.phase, Phase::Checkpoint(_))
    }

    pub(super) fn begin(&self, first_copy: bool) -> Result<(i64, i64)> {
        if !first_copy && self.ready() {
            return Ok((native_system_time()?, self.times.1));
        }
        Ok(self.times)
    }

    pub(super) fn started(&mut self, ticks: i64) {
        self.phase = Phase::Checkpoint(ticks);
    }

    pub(super) fn checkpoint_finished(&mut self, failed: bool) {
        if let Phase::Checkpoint(ticks) = self.phase {
            if failed {
                self.phase = Phase::Ready;
            } else {
                self.times.0 = ticks;
                self.phase = Phase::CheckpointCompleted;
            }
        }
    }

    pub(super) fn truncate_due(&self) -> bool {
        self.phase == Phase::CheckpointCompleted
    }

    pub(super) fn select(&mut self, position: Option<u64>) -> Result<Option<(u64, i64)>> {
        let Some(position) = position else {
            // A tiny log or a spanning transaction can leave only the current
            // head before the anchor. Don't stall all subsequent intervals.
            if self.truncate_due() {
                self.phase = Phase::Idle;
            }
            return Ok(None);
        };
        if self.truncate_due() {
            self.times.1 = native_system_time()?;
            self.phase = Phase::Truncating;
        }
        Ok(Some((position, self.times.1)))
    }

    pub(super) fn truncated(&mut self) {
        if self.phase == Phase::Truncating {
            self.phase = Phase::Idle;
        }
    }
}

impl CheckpointManager {
    pub(in crate::kernel) fn recover_periodic(&self, times: (i64, i64)) {
        let phase = if times.1 < times.0 {
            Phase::CheckpointCompleted
        } else {
            Phase::Idle
        };
        self.pending.lock().unwrap().periodic = Periodic { phase, times };
    }

    pub(crate) fn resume(&self) {
        let cancel = Cancellation::default();
        self.pending.lock().unwrap().cancel = cancel.clone();
        let interval = self.policy.truncation_interval;
        if interval.is_zero() {
            return;
        }
        let weak = self.weak.clone();
        let guard = self.work();
        drop(tokio::spawn(async move {
            let _guard = guard;
            let mut expired = false;
            while let Some(delay) = weak.upgrade().and_then(|owner| owner.arm_timer(expired)) {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(delay) => expired = true,
                }
            }
        }));
    }

    fn arm_timer(&self, expired: bool) -> Option<Duration> {
        let manager = self.kernel.upgrade()?;
        if manager.faults.is_closing() {
            return None;
        }
        let now = native_system_time()
            .map_err(|error| manager.faults.report_checkpoint_fault(error))
            .ok()?;
        let mut pending = self.pending.lock().unwrap();
        if pending.cancel.is_cancelled() {
            return None;
        }
        if expired && pending.periodic.phase == Phase::Idle {
            pending.periodic.phase = Phase::Ready;
        }
        let delay = pending.periodic.delay(self.policy.truncation_interval, now);
        drop(pending);
        if expired && manager.role() == ProcessingRole::Primary {
            if let Some(runtime) = manager.runtime() {
                runtime.request_group(manager);
            }
        }
        Some(delay)
    }

    pub(in crate::kernel) fn durable_checkpoint_due(&self, tail: u64, last_begin: u64) -> bool {
        self.policy.checkpoint_due(tail, last_begin)
            || (!self.policy.truncation_interval.is_zero()
                && self.pending.lock().unwrap().periodic.ready())
    }

    pub(in crate::kernel) fn durable_head(
        &self,
        head: u64,
        tail: u64,
        anchor: u64,
        indices: impl Iterator<Item = u64>,
    ) -> Result<Option<(u64, i64)>> {
        let mut pending = self.pending.lock().unwrap();
        let periodic = &mut pending.periodic;
        let position =
            self.policy
                .select_head(periodic.truncate_due(), head, tail, anchor, indices);
        periodic.select(position)
    }

    pub(in crate::kernel) fn head_reclaimed(&self) {
        self.pending.lock().unwrap().periodic.truncated();
    }
}

#[test]
fn periodic_deadline_uses_recovered_time_and_does_not_spin_during_retry() {
    let interval = Duration::from_secs(10);
    let mut cycle = Periodic {
        times: (10_000_000, 10_000_000),
        ..Default::default()
    };
    assert_eq!(cycle.delay(interval, 50_000_000), Duration::from_secs(6));
    assert_eq!(cycle.delay(interval, 120_000_000), Duration::ZERO);
    cycle.started(120_000_000);
    assert_eq!(cycle.delay(interval, 230_000_000), interval);
    cycle.checkpoint_finished(true);
    assert!(cycle.ready());
    assert!(!cycle.truncate_due());
    assert_eq!(cycle.delay(interval, 230_000_000), interval);
}
