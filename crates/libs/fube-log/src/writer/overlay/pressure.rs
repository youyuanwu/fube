// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! OverlayLog::ShouldThrottleSharedLog and OverlayStream::ThrottleWriteIfNeeded.

use super::{ErrorKind, Result, SharedContainer, SharedLog, Uuid};
use std::{
    collections::{HashMap, VecDeque},
    sync::mpsc,
};

struct Waiter {
    id: Uuid,
    bytes: u64,
    threshold: Option<u64>,
    ready: mpsc::Sender<()>,
}

pub(super) struct Pressure {
    limit: u32,
    pending: HashMap<Uuid, u64>,
    waiters: VecDeque<Waiter>,
}

impl Default for Pressure {
    fn default() -> Self {
        Self {
            limit: 90,
            pending: HashMap::new(),
            waiters: VecDeque::new(),
        }
    }
}

impl Pressure {
    fn stream_blocked(&self, id: Uuid, threshold: Option<u64>) -> bool {
        threshold.is_some_and(|limit| self.pending.get(&id).copied().unwrap_or(0) >= limit)
    }
}

impl SharedContainer {
    pub(super) fn has_waiters(&self) -> bool {
        !self.pressure.waiters.is_empty()
    }

    fn request_flush(&self, id: Uuid, stream_blocked: bool) {
        let target = if stream_blocked {
            id
        } else {
            // Accelerate the stream pinning the oldest shared user record.
            self.writer
                .streams
                .iter()
                .filter(|s| self.pressure.pending.contains_key(&s.id))
                .filter_map(|s| {
                    s.asns
                        .first_key_value()
                        .map(|(_, (_, loc))| (loc.lsn, s.id))
                })
                .min()
                .map_or(id, |(_, stream)| stream)
        };
        if let Some(flusher) = self.active.get(&target) {
            flusher.request();
        }
    }

    fn throttled(&self) -> bool {
        if self.pressure.limit == 100 || self.writer.faulted {
            return false;
        }
        let (total, free) = self.writer.shared_space();
        free < (total / 100) * u64::from(100 - self.pressure.limit)
    }

    fn wake(&mut self, mut release_one: bool) {
        let throttled = self.throttled();
        let pressure = &mut self.pressure;
        // A dedicated completion grants one waiter even at high pressure.
        // A stream at its own byte cap must not block unrelated streams.
        for _ in 0..pressure.waiters.len() {
            if throttled && !release_one && !pressure.pending.is_empty() {
                break;
            }
            let waiter = pressure.waiters.pop_front().unwrap();
            if pressure.stream_blocked(waiter.id, waiter.threshold) {
                pressure.waiters.push_back(waiter);
            } else if waiter.ready.send(()).is_ok() {
                *pressure.pending.entry(waiter.id).or_default() += waiter.bytes;
                release_one = false;
            }
        }
    }
}

/// Held by the dedicated worker, not by the observer of the first sync.
pub(super) struct Permit {
    log: SharedLog,
    id: Uuid,
    bytes: u64,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let Ok(mut shared) = self.log.lock() else {
            return;
        };
        let pending = &mut shared.pressure.pending;
        let bytes = pending.get_mut(&self.id).unwrap();
        *bytes -= self.bytes;
        if *bytes == 0 {
            pending.remove(&self.id);
        }
        shared.wake(true);
    }
}

impl SharedLog {
    /// Set the container-wide KTL shared usage limit in percent, returning
    /// the previous value. The default is 90; 100 disables throttling.
    pub fn set_shared_log_throttle_limit(&self, percent: u32) -> Result<u32> {
        if !(1..=100).contains(&percent) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut shared = self.lock()?;
        let old = std::mem::replace(&mut shared.pressure.limit, percent);
        shared.wake(false);
        Ok(old)
    }

    pub(super) fn admit(&self, id: Uuid, bytes: usize, threshold: Option<u64>) -> Result<Permit> {
        // A zero-byte tail marker is still an outstanding operation.
        let bytes = bytes.max(1) as u64;
        let mut shared = self.lock()?;
        // Never wait for a completion that cannot arrive. An unrecoverable
        // shared backlog can still make progress through dedicated writes.
        let stream_blocked = shared.pressure.stream_blocked(id, threshold);
        if (!shared.pressure.pending.is_empty() && shared.throttled()) || stream_blocked {
            let (ready, wait) = mpsc::channel();
            shared.pressure.waiters.push_back(Waiter {
                id,
                bytes,
                threshold,
                ready,
            });
            shared.request_flush(id, stream_blocked);
            drop(shared);
            wait.recv().map_err(|_| ErrorKind::BrokenPipe)?;
        } else {
            *shared.pressure.pending.entry(id).or_default() += bytes;
        }
        Ok(Permit {
            log: SharedLog {
                inner: self.inner.clone(),
            },
            id,
            bytes,
        })
    }

    #[cfg(test)]
    pub(super) fn waiting_writes(&self) -> usize {
        self.lock().unwrap().pressure.waiters.len()
    }
}
