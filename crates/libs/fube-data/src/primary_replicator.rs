// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/PrimaryReplicator.cpp and
// PrimaryReplicator.{Replicate,Catchup,Close}AsyncOperation.cpp at
// 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Primary protocol state. The owner gates entry by role and lends the queue;
//! session identities survive demotion, but pending operations never do.

use std::{collections::BTreeMap, time::Duration};

use fube_core::{hosting::EpochDomains, ErrorKind};
use tokio::{sync::watch, time::Instant};

use super::{
    defer_reply, replica_manager::ReplicaManager, replication_session::ReplicationSession,
    CatchUpMode, Replication, Reply,
};
use crate::{
    extensions::ReplayOperation,
    replication_queue_manager::ReplicationQueueManager,
    wire::{Actor, Body},
    Cancellation, Epoch, Error, OperationData, Result, Settings,
};

struct CatchUp {
    mode: CatchUpMode,
    cancellation: Cancellation,
    reply: Reply<()>,
}

enum Replay {
    ReadyAt(Instant),
    Running,
    AwaitingPublication,
}

pub(super) struct PrimaryReplicator {
    pub(super) replicas: ReplicaManager,
    completions: BTreeMap<i64, watch::Sender<Option<Result<i64>>>>,
    catch_up: Option<CatchUp>,
    replay: Replay,
}

impl PrimaryReplicator {
    pub(super) fn new(local: Actor, settings: Settings) -> Self {
        Self {
            replicas: ReplicaManager::new(local, settings),
            completions: BTreeMap::new(),
            catch_up: None,
            replay: Replay::ReadyAt(Instant::now()),
        }
    }

    pub(super) fn write_epoch(
        &self,
        active_epoch: Option<Epoch>,
        assigned: i64,
    ) -> std::result::Result<Epoch, ErrorKind> {
        let epoch = active_epoch.ok_or(ErrorKind::ReconfigurationPending)?;
        if !self.replicas.write_configured(epoch) {
            return Err(ErrorKind::ReconfigurationPending);
        }
        if !self.replicas.has_quorum(assigned) {
            return Err(ErrorKind::NoWriteQuorum);
        }
        Ok(epoch)
    }

    pub(super) fn replicate(
        &mut self,
        queue: &mut ReplicationQueueManager,
        active_epoch: Option<Epoch>,
        expected_epoch: Option<Epoch>,
        access_deadline: Option<std::time::Instant>,
        data: OperationData,
    ) -> Result<Replication> {
        let epoch = self
            .write_epoch(active_epoch, queue.progress().assigned)
            .map_err(|kind| Error::new(kind, "primary is not write ready"))?;
        if expected_epoch.is_some_and(|expected| expected != epoch) {
            return Err(Error::InvalidInput("native admission epoch changed"));
        }
        if access_deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
            return Err(Error::Timeout);
        }
        let sequence = queue.enqueue(epoch.primary(), data)?;
        let (completion, receiver) = watch::channel(None);
        self.completions.insert(sequence, completion);
        Ok(Replication {
            sequence,
            completion: receiver,
        })
    }

    pub(super) fn update_commit(
        &mut self,
        queue: &mut ReplicationQueueManager,
    ) -> Result<Option<i64>> {
        let Some(update) = self.replicas.update_progress(queue)? else {
            return Ok(None);
        };
        for sequence in update.newly_committed {
            if let Some(completion) = self.completions.remove(&sequence) {
                complete_replication(completion, Ok(sequence));
            }
        }
        Ok(update.released_through)
    }

    pub(super) fn begin_catch_up(
        &mut self,
        mode: CatchUpMode,
        cancellation: Cancellation,
        reply: Reply<()>,
    ) {
        self.prune_catch_up();
        let error = if mode == CatchUpMode::Invalid {
            Error::InvalidInput("invalid quorum mode")
        } else if !self.replicas.configured() {
            Error::InvalidInput("catch-up requires configured primary")
        } else if cancellation.is_cancelled() {
            canceled_catch_up()
        } else if self.catch_up.is_some() {
            Error::new(ErrorKind::InvalidState, "catch-up already in progress")
        } else {
            self.catch_up = Some(CatchUp {
                mode,
                cancellation,
                reply,
            });
            return;
        };
        let _ = reply.send(Err(error));
    }

    pub(super) async fn catch_up_cancelled(&self) {
        match &self.catch_up {
            Some(waiter) => waiter.cancellation.cancelled().await,
            None => std::future::pending().await,
        }
    }

    fn prune_catch_up(&mut self) {
        if self
            .catch_up
            .as_ref()
            .is_some_and(|waiter| waiter.cancellation.is_cancelled() || waiter.reply.is_closed())
        {
            self.cancel_catch_up();
        }
    }

    fn cancel_catch_up(&mut self) {
        if let Some(waiter) = self.catch_up.take() {
            let _ = waiter.reply.send(Err(canceled_catch_up()));
        }
    }

    pub(super) fn update_catch_up(&mut self, queue: &ReplicationQueueManager) {
        self.prune_catch_up();
        let Some(waiter) = &self.catch_up else { return };
        let progress = self.replicas.catch_up(queue);
        let ready = match waiter.mode {
            CatchUpMode::All => progress.all,
            CatchUpMode::Write => progress.write,
            CatchUpMode::Invalid => unreachable!("invalid catch-up rejected at admission"),
        };
        if ready {
            let _ = self.catch_up.take().unwrap().reply.send(Ok(()));
        }
    }

    fn cancel_replications(&mut self, error: &Error) {
        for (_, completion) in std::mem::take(&mut self.completions) {
            complete_replication(completion, Err(error.clone()));
        }
    }

    pub(super) fn cancel_pending(&mut self, error: Error) {
        self.cancel_replications(&error);
        if let Some(waiter) = self.catch_up.take() {
            let _ = waiter.reply.send(Err(error));
        }
    }

    pub(super) fn begin_close(&mut self) {
        self.cancel_catch_up();
        // Retire observers before removing a voter could create a quorum of one.
        self.cancel_replications(&Error::Closed);
        self.replicas.clear_configuration();
        for peer in self.replicas.sessions_mut() {
            peer.retire_completed_copy();
            if let Some(build) = &mut peer.build {
                build.cancellation.cancel();
                peer.cleanup_required = true;
            }
        }
    }

    pub(super) fn retry_at(
        &self,
        queue: &ReplicationQueueManager,
        has_replay: bool,
    ) -> Option<Instant> {
        self.replicas
            .sessions()
            .filter_map(ReplicationSession::retry_at)
            .chain(self.replay_at(queue, has_replay))
            .min()
    }

    pub(super) fn drive(
        &mut self,
        settings: &Settings,
        epoch: Epoch,
        queue: &ReplicationQueueManager,
        send: impl Fn(Actor, Body) -> Result<()>,
    ) {
        let now = Instant::now();
        for peer in self.replicas.sessions_mut() {
            let actor = peer.endpoint.actor;
            peer.drive(settings, now, epoch, queue, |body| send(actor, body));
        }
    }

    fn replay_at(&self, queue: &ReplicationQueueManager, has_replay: bool) -> Option<Instant> {
        let Replay::ReadyAt(at) = self.replay else {
            return None;
        };
        let progress = queue.progress();
        (has_replay
            && progress.assigned > 0
            && progress.completed == progress.assigned
            && queue.history().get(progress.assigned).is_none()
            && self
                .replicas
                .sessions()
                .any(ReplicationSession::needs_replay))
        .then_some(at)
    }

    pub(super) fn replay_running(&self) -> bool {
        matches!(self.replay, Replay::Running)
    }

    pub(super) fn begin_replay(
        &mut self,
        queue: &ReplicationQueueManager,
        has_replay: bool,
    ) -> bool {
        if self
            .replay_at(queue, has_replay)
            .is_none_or(|at| Instant::now() < at)
        {
            return false;
        }
        self.replay = Replay::Running;
        true
    }

    pub(super) fn defer_replay(&mut self) {
        self.replay = Replay::AwaitingPublication;
    }

    pub(super) fn needs_rearm(&self) -> bool {
        matches!(self.replay, Replay::AwaitingPublication)
    }

    pub(super) fn rearm_replay(&mut self, retry: Duration) -> Instant {
        let next = Instant::now() + retry;
        self.replay = Replay::ReadyAt(next);
        next
    }

    pub(super) fn replay(
        &mut self,
        epoch: Epoch,
        sequence: i64,
        operation: &ReplayOperation,
        send: impl Fn(Actor, Body) -> Result<()>,
    ) {
        for peer in self.replicas.sessions_mut() {
            let actor = peer.endpoint.actor;
            peer.replay(epoch, sequence, operation, |body| send(actor, body));
        }
    }
}

fn canceled_catch_up() -> Error {
    Error::new(ErrorKind::Canceled, "primary catch-up canceled")
}

fn complete_replication(completion: watch::Sender<Option<Result<i64>>>, result: Result<i64>) {
    defer_reply(Box::new(move || {
        completion.send_replace(Some(result));
    }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queue::OperationQueue;
    use uuid::Uuid;

    #[test]
    fn rejected_admission_consumes_no_lsn_and_retirement_preserves_completed_writes() {
        let local = Actor {
            partition: Uuid::new_v4(),
            replica: 1,
            incarnation: Uuid::new_v4(),
        };
        let settings = Settings::default();
        let mut primary = PrimaryReplicator::new(local, settings.clone());
        let mut queue = ReplicationQueueManager::new(OperationQueue::new(settings, 0).unwrap());
        let data = OperationData::new(vec![vec![1]]).unwrap();
        let epoch = Some(Epoch::ZERO);
        assert!(primary
            .replicate(&mut queue, epoch, None, None, data.clone())
            .is_err());
        primary.replicas.install_singleton(Epoch::ZERO, &mut queue);
        assert!(primary
            .replicate(&mut queue, epoch, Some(Epoch::INVALID), None, data.clone())
            .is_err());
        let first = primary
            .replicate(&mut queue, epoch, epoch, None, data.clone())
            .unwrap();
        assert_eq!(first.sequence, 1);
        assert!(first.completion.borrow().is_none());
        primary.update_commit(&mut queue).unwrap();
        let second = primary
            .replicate(&mut queue, epoch, epoch, None, data)
            .unwrap();
        primary.begin_close();
        assert!(matches!(&*first.completion.borrow(), Some(Ok(1))));
        assert!(matches!(
            &*second.completion.borrow(),
            Some(Err(Error::Closed))
        ));
        assert_eq!(queue.progress().committed, 1);
    }
}
