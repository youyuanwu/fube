// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! KTL ThrottledKIoBufferAllocator admission for live logical streams.

use super::{Arc, ErrorKind, Mutex, MutexGuard, Result};
use std::{
    collections::VecDeque,
    sync::{Condvar, OnceLock},
    time::Duration,
};

#[cfg(test)]
mod tests;

pub(super) const EXTENT: usize = 64 * 1024;

/// KTL write-buffer limits in bytes. `None` represents the native no-limit
/// value. A zero allocation timeout waits indefinitely.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryThrottleLimits {
    pub write_buffer_memory_pool_min: Option<u64>,
    pub write_buffer_memory_pool_max: Option<u64>,
    pub write_buffer_memory_pool_per_stream: u32,
    pub allocation_timeout_in_ms: u32,
    pub periodic_flush_time_in_sec: u32,
    pub periodic_timer_interval_in_sec: u32,
}

impl Default for MemoryThrottleLimits {
    fn default() -> Self {
        Self {
            write_buffer_memory_pool_min: Some(8 << 30),
            write_buffer_memory_pool_max: None,
            write_buffer_memory_pool_per_stream: 1 << 20,
            allocation_timeout_in_ms: 300_000,
            periodic_flush_time_in_sec: 60,
            periodic_timer_interval_in_sec: 10,
        }
    }
}

/// Snapshot of coalescing I/O reservations, not process resident memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryThrottleUsage {
    pub configured_limits: MemoryThrottleLimits,
    pub total_allocation_limit: Option<u64>,
    pub current_allocations: u64,
    pub is_under_memory_pressure: bool,
}

struct State {
    limit: Option<u64>,
    used: u64,
    next_ticket: u64,
    waiters: VecDeque<u64>,
}

/// One KTL manager's write-buffer budget. Containers share the process
/// default unless explicitly assigned another pool before opening streams.
pub struct WriteBufferPool {
    pub(super) limits: MemoryThrottleLimits,
    state: Mutex<State>,
    changed: Condvar,
}

impl WriteBufferPool {
    /// Create an empty budget. No memory is preallocated.
    pub fn new(limits: MemoryThrottleLimits) -> Result<Self> {
        let min = limits.write_buffer_memory_pool_min;
        let max = limits.write_buffer_memory_pool_max;
        let growth = limits.write_buffer_memory_pool_per_stream;
        if min.is_some_and(|n| !(16 << 20..=i64::MAX as u64).contains(&n))
            || max.is_some_and(|n| n > i64::MAX as u64 || min.is_none_or(|m| m > n))
            || (growth != 0 && !(1 << 20..=i32::MAX as u32).contains(&growth))
            || limits.allocation_timeout_in_ms > 3_600_000
            || !(15..=300).contains(&limits.periodic_flush_time_in_sec)
            || !(1..=60).contains(&limits.periodic_timer_interval_in_sec)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            limits,
            state: Mutex::new(State {
                limit: min,
                used: 0,
                next_ticket: 0,
                waiters: VecDeque::new(),
            }),
            changed: Condvar::new(),
        })
    }

    /// The in-process logger's default pool, shared across containers.
    pub fn process_default() -> Arc<Self> {
        static POOL: OnceLock<Arc<WriteBufferPool>> = OnceLock::new();
        POOL.get_or_init(|| Arc::new(Self::new(MemoryThrottleLimits::default()).unwrap()))
            .clone()
    }

    /// Read the configured limits, effective budget and waiting state together.
    pub fn query_memory_throttle_usage(&self) -> MemoryThrottleUsage {
        let state = self.state.lock().unwrap();
        MemoryThrottleUsage {
            configured_limits: self.limits,
            total_allocation_limit: state.limit,
            current_allocations: state.used,
            is_under_memory_pressure: !state.waiters.is_empty(),
        }
    }

    pub(super) fn under_pressure(&self) -> bool {
        !self.state.lock().unwrap().waiters.is_empty()
    }

    pub(super) fn open(self: &Arc<Self>) -> StreamBudget {
        let mut state = self.state.lock().unwrap();
        let growth = u64::from(self.limits.write_buffer_memory_pool_per_stream);
        let max = self
            .limits
            .write_buffer_memory_pool_max
            .unwrap_or(i64::MAX as u64);
        let mut added = 0;
        if let Some(limit) = &mut state.limit {
            if growth != 0 && *limit + growth <= max {
                *limit += growth;
                added = growth;
                self.changed.notify_all();
            }
        }
        StreamBudget {
            pool: self.clone(),
            added,
        }
    }

    fn wait_for_space<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        bytes: u64,
    ) -> Result<MutexGuard<'a, State>> {
        let ticket = state.next_ticket;
        state.next_ticket = ticket.wrapping_add(1);
        state.waiters.push_back(ticket);
        // A smaller request cannot bypass the oldest allocation. If a stream
        // closes and the request no longer fits even an empty pool, fail it.
        let blocked = |state: &mut State| {
            let limit = state.limit.unwrap();
            bytes <= limit
                && (state.waiters.front() != Some(&ticket)
                    || bytes > limit.saturating_sub(state.used))
        };
        let timeout = self.limits.allocation_timeout_in_ms;
        let timed_out = if timeout == 0 {
            state = self.changed.wait_while(state, blocked).unwrap();
            false
        } else {
            let (guard, status) = self
                .changed
                .wait_timeout_while(state, Duration::from_millis(timeout.into()), blocked)
                .unwrap();
            state = guard;
            status.timed_out()
        };
        let too_large = bytes > state.limit.unwrap();
        if timed_out || too_large {
            state.waiters.retain(|&n| n != ticket);
            self.changed.notify_all();
            let kind = if too_large {
                ErrorKind::InvalidInput
            } else {
                ErrorKind::TimedOut
            };
            return Err(kind.into());
        }
        state.waiters.pop_front();
        self.changed.notify_all();
        Ok(state)
    }

    pub(super) fn reserve(self: &Arc<Self>, size: usize) -> Result<Option<Allocation>> {
        if size == 0 {
            return Ok(None);
        }
        let bytes = size.next_multiple_of(EXTENT) as u64;
        let mut state = self.state.lock().unwrap();
        if let Some(limit) = state.limit {
            if bytes > limit {
                return Err(ErrorKind::InvalidInput.into());
            }
            if !state.waiters.is_empty() || bytes > limit.saturating_sub(state.used) {
                state = self.wait_for_space(state, bytes)?;
            }
        }
        state.used += bytes;
        Ok(Some(Allocation {
            pool: self.clone(),
            bytes,
        }))
    }
}

pub(super) struct StreamBudget {
    pub pool: Arc<WriteBufferPool>,
    added: u64,
}

impl Drop for StreamBudget {
    fn drop(&mut self) {
        if self.added != 0 {
            let mut state = self.pool.state.lock().unwrap();
            *state.limit.as_mut().unwrap() -= self.added;
            self.pool.changed.notify_all();
        }
    }
}

pub(super) struct Allocation {
    pool: Arc<WriteBufferPool>,
    bytes: u64,
}

impl Drop for Allocation {
    fn drop(&mut self) {
        let mut state = self.pool.state.lock().unwrap();
        state.used -= self.bytes;
        if !state.waiters.is_empty() {
            self.pool.changed.notify_all();
        }
    }
}
