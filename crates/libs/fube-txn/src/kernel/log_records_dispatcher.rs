// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF ParallelLogRecordsDispatcher.cpp:111-383 and LogRecordsDispatcher.cpp:185-285.
//! A flush publishes records, not a transaction boundary. One drain owns
//! the queue; only independent transaction chains within a group overlap.

use super::{
    checkpoint::await_all, operation_processor::OperationProcessor, processor::Activity,
    record::RecordKind, version::Completion,
};
use crate::{ApiFuture, Result, TransactionId};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

type Chains = BTreeMap<TransactionId, Vec<Arc<Activity>>>;

#[derive(Default)]
struct Queue {
    flushed: VecDeque<(Arc<Activity>, Result<()>)>,
    pending: Chains,
    running: bool,
    last_barrier: Option<Completion<()>>,
}

struct Group {
    chains: Chains,
    boundary: Arc<Activity>,
    flush: Result<()>,
}

#[derive(Default)]
pub(super) struct LogRecordsDispatcher {
    queue: Mutex<Queue>,
    pause: tokio::sync::Mutex<()>,
}

impl LogRecordsDispatcher {
    pub(super) fn reset(&self) {
        // The final record can complete before its drain returns to next_group.
        // Do not start a second drain if copy resets the log in that window.
        let mut queue = self.queue.lock().unwrap();
        queue.pending.clear();
        queue.flushed.clear();
        queue.last_barrier = None;
    }

    /// Called under the log ordering lock. Only the caller that transitions
    /// an idle queue to running starts a drain, after releasing that lock.
    pub(super) fn enqueue(&self, batch: Vec<Arc<Activity>>, flush: Result<()>) -> bool {
        let mut queue = self.queue.lock().unwrap();
        queue
            .flushed
            .extend(batch.into_iter().map(|activity| (activity, flush.clone())));
        if queue.running || queue.flushed.is_empty() {
            return false;
        }
        queue.running = true;
        true
    }

    pub(super) async fn drain_and_pause(&self) -> Result<impl Drop + '_> {
        let pause = self.pause.lock().await;
        let last = self.queue.lock().unwrap().last_barrier.clone();
        if let Some(apply) = last {
            apply.wait().await.as_ref().clone()?;
        }
        Ok(pause)
    }

    fn next_group(&self) -> Option<Group> {
        let mut queue = self.queue.lock().unwrap();
        while let Some((activity, flush)) = queue.flushed.pop_front() {
            // Failed records release a successful prefix but never publish
            // an Apply fence or advance the sampled barrier version.
            if flush.is_err()
                || matches!(
                    activity.node.record().kind,
                    RecordKind::Barrier { .. }
                        | RecordKind::UpdateEpoch { .. }
                        | RecordKind::Physical {
                            native_type: 7 | 12,
                            ..
                        }
                )
            {
                return Some(Group {
                    chains: std::mem::take(&mut queue.pending),
                    boundary: activity,
                    flush,
                });
            }
            let id = activity
                .node
                .transaction_id()
                .expect("ordinary transaction");
            queue.pending.entry(id).or_default().push(activity);
        }
        queue.running = false;
        None
    }

    pub(super) async fn run(&self, processor: &Arc<OperationProcessor>) {
        while let Some(group) = self.next_group() {
            if !group.chains.is_empty() {
                let _permit = self.pause.lock().await;
                if group.flush.is_ok() {
                    let apply = group.boundary.apply.clone();
                    self.queue.lock().unwrap().last_barrier = Some(apply.clone());
                    processor.versions.update_dispatching_barrier(apply);
                }
                Self::process_chains(processor, group.chains).await;
            }
            // A pending pause can wait on this very boundary. Its processing
            // must not require another dispatch permit.
            processor
                .process_immediately(&group.boundary, group.flush)
                .await;
        }
    }

    async fn process_chains(processor: &Arc<OperationProcessor>, chains: Chains) {
        let mut chains = chains.into_values();
        if chains.len() == 1 {
            Self::process_chain(processor, chains.next().unwrap()).await;
            return;
        }
        let work = chains
            .map(|chain| -> ApiFuture<'static, ()> {
                let processor = processor.clone();
                Box::pin(async move {
                    Self::process_chain(&processor, chain).await;
                    Ok(())
                })
            })
            .collect();
        await_all(work)
            .await
            .expect("record errors are published on their activities");
    }

    async fn process_chain(processor: &OperationProcessor, chain: Vec<Arc<Activity>>) {
        for activity in chain {
            processor.process_logged_record(&activity).await;
        }
    }
}
