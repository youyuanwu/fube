// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF ParallelLogRecordsDispatcher.cpp:111-383 and LogRecordsDispatcher.cpp:185-285.
//! A flush publishes records, not a transaction boundary. One drain owns
//! the queue; only independent transaction chains within a group overlap.

use super::{
    logging_replicator::Activity, map::RecordNode, operation_processor::OperationProcessor,
    record::RecordKind, transaction::own, version::Completion,
};
use crate::{Result, TransactionId};
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    sync::{Arc, Mutex},
};

// Start chains in encounter order, but do not serialize their completions.
pub(super) struct Chains<T> {
    by_id: BTreeMap<TransactionId, usize>,
    ordered: Vec<Vec<Arc<T>>>,
}

impl<T> Default for Chains<T> {
    fn default() -> Self {
        Self {
            by_id: BTreeMap::new(),
            ordered: Vec::new(),
        }
    }
}

impl<T> Chains<T> {
    pub(super) fn push(&mut self, id: TransactionId, record: Arc<T>) {
        let index = *self.by_id.entry(id).or_insert_with(|| {
            self.ordered.push(Vec::new());
            self.ordered.len() - 1
        });
        self.ordered[index].push(record);
    }

    async fn process<F>(self, run: impl Fn(Vec<Arc<T>>) -> F) -> Result<()>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let mut chains = self.ordered.into_iter().map(run);
        if chains.len() == 1 {
            return chains.next().unwrap().await;
        }
        let work: Vec<_> = chains.map(|chain| own(Box::pin(chain))).collect();
        let mut result = Ok(());
        for chain in work {
            // Failed Open cannot release the provider or log locks until
            // every already-started Apply and its Unlocks have settled.
            result = result.and(chain.await);
        }
        result
    }
}

#[derive(Default)]
struct Queue {
    flushed: VecDeque<(Arc<Activity>, Result<()>)>,
    pending: Chains<Activity>,
    running: bool,
    last_barrier: Option<Completion<()>>,
}

struct Group {
    chains: Chains<Activity>,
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
        queue.pending = Chains::default();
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

    fn next_group(&self, commit_as_barrier: bool) -> Option<Group> {
        let mut queue = self.queue.lock().unwrap();
        while let Some((activity, flush)) = queue.flushed.pop_front() {
            // Failed records release a successful prefix but never publish
            // an Apply fence or advance the sampled barrier version.
            if flush.is_err()
                || (commit_as_barrier && activity.node.record().is_commit())
                || matches!(
                    activity.node.record().kind,
                    RecordKind::Barrier { .. }
                        | RecordKind::UpdateEpoch { .. }
                        | RecordKind::BeginCheckpoint
                        | RecordKind::Information(_)
                )
            {
                return Some(Group {
                    chains: std::mem::take(&mut queue.pending),
                    boundary: activity,
                    flush,
                });
            }
            // Backup is not a barrier. Serialize markers in a separate chain;
            // zero is never a valid native transaction identity.
            let id = match activity.node.record().kind {
                RecordKind::Backup(_) => 0,
                _ => activity
                    .node
                    .transaction_id()
                    .expect("ordinary transaction"),
            };
            queue.pending.push(id, activity);
        }
        queue.running = false;
        None
    }

    pub(super) async fn run(&self, processor: &Arc<OperationProcessor>, commit_as_barrier: bool) {
        while let Some(group) = self.next_group(commit_as_barrier) {
            let commit = group.flush.is_ok() && group.boundary.node.record().is_commit();
            if commit || !group.chains.ordered.is_empty() {
                let _permit = self.pause.lock().await;
                if group.flush.is_ok() {
                    let apply = group.boundary.apply.clone();
                    self.queue.lock().unwrap().last_barrier = Some(apply.clone());
                    processor.versions.update_dispatching_barrier(apply);
                }
                group
                    .chains
                    .process(|chain| {
                        let processor = processor.clone();
                        async move {
                            for activity in chain {
                                processor.process_logged_record(&activity).await;
                            }
                            Ok(())
                        }
                    })
                    .await
                    .expect("record errors are published on their activities");
                if commit {
                    // The primary can disappear before its next Barrier.
                    // Dispatch the commit itself, even with no preceding chain.
                    processor.process_commit_boundary(&group.boundary).await;
                    continue;
                }
            }
            // A pending pause can wait on this very boundary. Its processing
            // must not require another dispatch permit.
            processor
                .process_immediately(&group.boundary, group.flush)
                .await;
        }
    }

    // Each mapped decision already owns its ordered chain. Recovery has no
    // live receipts or visibility barrier to publish, even for the last group.
    pub(super) async fn dispatch_recovered(
        &self,
        processor: &Arc<OperationProcessor>,
        decisions: &mut Chains<RecordNode>,
    ) -> Result<()> {
        if decisions.ordered.is_empty() {
            return Ok(());
        }
        let _permit = self.pause.lock().await;
        std::mem::take(decisions)
            .process(|chain| {
                let processor = processor.clone();
                async move {
                    for node in chain {
                        processor.process_recovered_commit(&node).await?;
                    }
                    Ok(())
                }
            })
            .await
    }
}
