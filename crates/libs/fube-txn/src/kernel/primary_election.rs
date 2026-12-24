// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! One logging primary generation. LoggingReplicatorImpl.cpp:611-672,989-1245.
use super::{
    map::RecordNode,
    operation_processor::FaultState,
    processor::{Activity, KernelManager},
    record::{Record, RecordKind},
    runtime_lower::RuntimeLower,
};
use crate::{Cancellation, Error, Result};
use std::{sync::Arc, time::Duration};

#[derive(Default)]
pub(super) struct PrimaryElection {
    established: tokio::sync::Mutex<bool>,
    retired: Cancellation,
}

impl PrimaryElection {
    pub(super) fn retire(&self) {
        self.retired.cancel();
    }

    // Both a client write and the promotion task may win. Only the latter
    // waits for processing, and neither holds the election lock during quorum.
    pub(super) async fn establish(
        &self,
        logging: &RuntimeLower,
        manager: &Arc<KernelManager>,
    ) -> Result<Option<Arc<Activity>>> {
        let mut established = self.established.lock().await;
        if self.retired.is_cancelled() {
            return Err(Error::Closed);
        }
        if *established {
            return Ok(None);
        }
        let barrier = logging
            .admit_async(
                manager.clone(),
                Record {
                    lsn: -1,
                    kind: RecordKind::Barrier {
                        last_stable_lsn: manager.stable(),
                    },
                },
                None,
                None,
            )
            .await?;
        *established = true;
        Ok(Some(barrier))
    }

    pub(super) async fn reconcile(
        &self,
        logging: &RuntimeLower,
        manager: &Arc<KernelManager>,
        pending: Vec<Arc<RecordNode>>,
    ) {
        let mut delay = Duration::from_millis(100);
        let mut pending = pending.into_iter();
        let mut begin = pending.next();
        let mut wait = begin.is_some();
        while !self.retired.is_cancelled() && !manager.faults.is_closing() {
            if wait {
                tokio::select! {
                    _ = self.retired.cancelled() => return,
                    _ = tokio::time::sleep(delay) => {}
                }
                if manager.faults.is_closing() {
                    return;
                }
            }
            let attempt = if let Some(begin) = &begin {
                // Native EndTransactionAsync(false, false) bypasses the
                // first-client-write barrier and needs no local Tx handle.
                logging.abort_inherited(manager, begin).await.map(Some)
            } else {
                self.establish(logging, manager).await
            };
            match attempt {
                Ok(None) => return,
                Ok(Some(barrier)) if begin.is_none() => {
                    barrier.processing.wait().await;
                    return;
                }
                Ok(Some(end)) => {
                    // Admission already removed this chain. A failed accepted
                    // End cannot be submitted a second time.
                    if end.result.wait().await.is_err() {
                        return;
                    }
                    begin = pending.next();
                    if begin.is_none() {
                        return;
                    }
                    wait = false;
                }
                Err(error) => {
                    // Unlike a client transaction, election retries while
                    // primary. Surface local admission failures that never
                    // entered the lower replication error path.
                    if !FaultState::expected_replication_error(&error) {
                        if !self.retired.is_cancelled() && !manager.faults.is_closing() {
                            manager.faults.replication_error(&error);
                        }
                        return;
                    }
                    delay = (delay * 2).min(Duration::from_secs(5));
                    wait = true;
                }
            }
        }
    }
}
