// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! One primary's group barriers. SF CheckpointManager.cpp:833-861,986-1036,1144-1232.

use super::{
    logging_replicator::{LoggingReplicator, ProcessingRole},
    record::Record,
    runtime_lower::RuntimeLower,
};
use crate::Cancellation;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const INITIAL_DELAY_MS: u64 = 2;

enum Trigger {
    Flush(Option<u64>),
    Retry(u64),
}

struct Schedule {
    needed: bool,
    running: bool,
    last_admitted: i64,
    delay_ms: u64,
}

pub(super) struct GroupCommitManager(Mutex<Schedule>);

impl Default for GroupCommitManager {
    fn default() -> Self {
        Self(Mutex::new(Schedule {
            needed: false,
            running: false,
            last_admitted: 0,
            delay_ms: INITIAL_DELAY_MS,
        }))
    }
}

impl GroupCommitManager {
    /// Only the caller that arms the schedule starts a worker.
    pub(super) fn request(&self) -> bool {
        let mut group = self.0.lock().unwrap();
        group.needed = true;
        !std::mem::replace(&mut group.running, true)
    }

    pub(super) async fn run(
        &self,
        runtime: &Arc<RuntimeLower>,
        manager: &Arc<LoggingReplicator>,
        retired: &Cancellation,
        flush: Option<u64>,
    ) {
        let mut trigger = Trigger::Flush(flush);
        loop {
            #[cfg(test)]
            {
                let paused = runtime.group_pause.lock().unwrap().clone();
                if let Some(paused) = paused {
                    tokio::select! {
                        _ = retired.cancelled() => return,
                        _ = paused.wait() => {}
                    }
                }
            }
            match trigger {
                Trigger::Flush(None) => {}
                Trigger::Flush(Some(position)) => tokio::select! {
                    _ = retired.cancelled() => return,
                    result = manager.log.inner.wait_for_marker(position, &manager.faults) => {
                        if result.is_err() {
                            return;
                        }
                    }
                },
                Trigger::Retry(delay) => tokio::select! {
                    _ = retired.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_millis(delay)) => {}
                },
            }
            if retired.is_cancelled()
                || manager.faults.is_closing()
                || manager.role() != ProcessingRole::Primary
            {
                return;
            }
            self.0.lock().unwrap().needed = false;
            let advertised = manager.stable();
            let barrier = runtime
                .admit_async(manager.clone(), Record::barrier(advertised), None, None)
                .await;
            #[cfg(test)]
            {
                let mut attempts = runtime.group_attempts.lock().unwrap();
                if attempts.len() == 64 {
                    let _ = attempts.remove(0);
                }
                let delay = match trigger {
                    Trigger::Flush(_) => 0,
                    Trigger::Retry(delay) => delay,
                };
                attempts.push((
                    delay,
                    barrier.as_ref().map(|a| a.node.lsn()).map_err(Clone::clone),
                ));
            }
            let Ok(barrier) = barrier else {
                if retired.is_cancelled()
                    || manager.faults.is_closing()
                    || manager.role() != ProcessingRole::Primary
                {
                    return;
                }
                let mut group = self.0.lock().unwrap();
                group.delay_ms = (group.delay_ms * 2).min(5000);
                trigger = Trigger::Retry(group.delay_ms);
                continue;
            };
            // Release the slot before Apply/quorum: a later End may need a
            // second barrier while this one's replication is outstanding.
            let lsn = barrier.node.lsn();
            {
                let mut group = self.0.lock().unwrap();
                group.last_admitted = lsn;
                group.running = false;
            }
            let result = barrier.result.wait().await;
            // Overlapping barriers can complete consecutively but advertise
            // the same stale frontier. Only the newest one owns the idle retry.
            let consecutive = result.is_ok() && advertised == lsn - 1;
            let mut group = self.0.lock().unwrap();
            group.delay_ms = INITIAL_DELAY_MS;
            if group.running || group.last_admitted != lsn || (!group.needed && consecutive) {
                return;
            }
            // An idle primary advertises newly stable progress once more.
            group.running = true;
            drop(group);
            trigger = Trigger::Flush(manager.log.inner.current_flush());
        }
    }
}
