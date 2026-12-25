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
    sync::{atomic::Ordering, Arc, Mutex},
    time::Duration,
};

const INITIAL_DELAY_MS: u64 = 2;

struct Schedule {
    needed: bool,
    running: bool,
    delay_ms: u64,
}

pub(super) struct GroupCommitManager(Mutex<Schedule>);

impl Default for GroupCommitManager {
    fn default() -> Self {
        Self(Mutex::new(Schedule {
            needed: false,
            running: false,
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
    ) {
        loop {
            #[cfg(test)]
            {
                let paused = runtime.group_pause.lock().unwrap().clone();
                if let Some(paused) = paused {
                    let _ = paused.wait().await;
                }
            }
            // The volatile writer flushes inline. Coalesce requests on a short
            // timer instead of waiting for a native asynchronous flush task.
            let delay = self.0.lock().unwrap().delay_ms;
            tokio::select! {
                _ = retired.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_millis(delay)) => {}
            }
            if manager.faults.is_closing() || manager.role() != ProcessingRole::Primary {
                return;
            }
            self.0.lock().unwrap().needed = false;
            let barrier = runtime
                .admit_async(
                    manager.clone(),
                    Record::barrier(manager.stable()),
                    None,
                    None,
                )
                .await;
            #[cfg(test)]
            {
                let mut attempts = runtime.group_attempts.lock().unwrap();
                if attempts.len() == 64 {
                    let _ = attempts.remove(0);
                }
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
                continue;
            };
            // Release the slot before Apply/quorum: a later End may need a
            // second barrier while this one's replication is outstanding.
            self.0.lock().unwrap().running = false;
            let result = barrier.result.wait().await;
            let consecutive = result.is_ok()
                && barrier.previous_stable.load(Ordering::Acquire) == barrier.node.lsn() - 1;
            let mut group = self.0.lock().unwrap();
            group.delay_ms = INITIAL_DELAY_MS;
            if group.running || (!group.needed && consecutive) {
                return;
            }
            // An idle primary advertises newly stable progress once more.
            group.running = true;
        }
    }
}
