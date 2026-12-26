// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/ReplicationSession.cpp and RemoteSession.cpp
// at 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Primary-side protocol state for one remote replica incarnation.

use tokio::time::Instant;

use super::{copy_sender::CopySender, provider_jobs::ProviderJobs, PeerSnapshot, Reply, Shared};
use crate::{
    extensions::ReplayOperation,
    reliable_operation_sender::ReliableOperationSender,
    replication_queue_manager::ReplicationQueueManager,
    wire::{Body, Endpoint, NativeOperationKind, WireOperation},
    Cancellation, Epoch, Error, OperationData, Result, Settings,
};

pub(super) struct ReplicationSession {
    pub(super) endpoint: Endpoint,
    pub(super) native_version: i64,
    pub(super) session: u64,
    pub(super) configured: bool,
    // Adoption outlives the configured flag across primary role changes.
    pub(super) adopted: bool,
    pub(super) native_catchup_prefix: i64,
    replication: ReliableOperationSender,
    pub(super) cleanup_required: bool,
    pub(super) build: Option<CopySender>,
}

impl ReplicationSession {
    pub(super) fn new(
        settings: &Settings,
        endpoint: Endpoint,
        native_version: i64,
        session: u64,
        completed: i64,
        issued_prefix: Option<i64>,
    ) -> Self {
        let initial = issued_prefix.unwrap_or(0);
        let mut replication = ReliableOperationSender::new(settings, initial);
        if issued_prefix.is_none() {
            replication.allow_prefix(completed);
        }
        Self {
            endpoint,
            native_version,
            session,
            configured: false,
            adopted: false,
            native_catchup_prefix: initial,
            replication,
            cleanup_required: false,
            build: None,
        }
    }

    pub(super) fn matches(&self, endpoint: &Endpoint) -> bool {
        self.endpoint.actor == endpoint.actor && self.endpoint.address == endpoint.address
    }

    pub(super) fn adopt(&mut self, endpoint: Endpoint) {
        self.endpoint = endpoint;
        self.configured = true;
        self.adopted = true;
        self.retire_completed_copy();
    }

    pub(super) fn reset_for_promotion(&mut self, settings: &Settings, boundary: i64) {
        self.replication = ReliableOperationSender::new(settings, 0);
        self.replication.allow_prefix(boundary);
        self.configured = false;
        self.native_catchup_prefix = 0;
    }

    pub(super) fn start_copy(
        &mut self,
        settings: &Settings,
        epoch: Epoch,
        horizon: i64,
        persisted: bool,
        cancellation: Cancellation,
        reply: Reply<()>,
    ) {
        self.replication = ReliableOperationSender::new(settings, 0);
        self.native_catchup_prefix = 0;
        self.build = Some(CopySender::new(
            settings,
            epoch,
            horizon,
            persisted,
            cancellation,
            reply,
        ));
    }

    pub(super) fn retire_completed_copy(&mut self) {
        if self.build.as_ref().is_some_and(|build| {
            !build.building() && !build.enumerating() && build.complete(self.replication.applied())
        }) {
            self.build = None;
        }
    }

    pub(super) fn build_complete(&self) -> bool {
        self.build
            .as_ref()
            .is_some_and(|build| build.complete(self.replication.applied()))
    }

    pub(super) fn advance_build(
        &mut self,
        settings: &Settings,
        shared: &Shared,
        provider: &std::sync::Arc<crate::supervised::OwnedProvider>,
        jobs: &mut ProviderJobs,
    ) -> Result<()> {
        let complete = self.build_complete();
        let Some(build) = &mut self.build else {
            return Ok(());
        };
        let cleanup = build.cleanup();
        let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
        if build.cancelled() {
            self.cleanup_required = true;
            build.fail(Error::Closed);
        }
        if self.cleanup_required {
            build.discard_cancelled(&shared.disposal);
        } else if complete {
            if !build.publish_success() {
                self.cleanup_required = true;
            } else if self.adopted {
                self.retire_completed_copy();
            }
        } else {
            build.enumerate(
                self.endpoint.actor,
                self.session,
                settings,
                shared,
                provider,
                jobs,
            )?;
        }
        Ok(())
    }

    pub(super) fn received(&self) -> i64 {
        self.replication.received()
    }

    pub(super) fn voting_applied(&self) -> i64 {
        // Independent tail ACKs do not prove application of the snapshot.
        if self
            .build
            .as_ref()
            .is_some_and(|build| !build.snapshot_applied())
        {
            0
        } else {
            self.replication.applied()
        }
    }

    pub(super) fn idle_progress(&self) -> Option<i64> {
        let build = self.build.as_ref()?;
        if self.adopted && build.complete(self.replication.applied()) {
            return None;
        }
        let received = self.received();
        let through = build
            .finish()
            .map_or(received, |finish| received.min(finish));
        Some(through.max(self.replication.applied()).max(build.horizon))
    }

    pub(super) fn snapshot(&self) -> PeerSnapshot {
        let (copy_received, copy_applied) = match &self.build {
            Some(build) => build.progress(),
            None if self.replication.receipt_seen() => (-1, -1),
            None => (0, 0),
        };
        PeerSnapshot {
            replica: self.endpoint.actor.replica,
            incarnation: self.endpoint.actor.incarnation.to_string(),
            address: self.endpoint.to_string(),
            received: self.received(),
            applied: self.replication.applied(),
            maximum_sent: self.replication.maximum_sent(),
            copy_received,
            copy_applied,
            copy_horizon: self.build.as_ref().map(|b| b.horizon),
            copy_finish: self.build.as_ref().and_then(CopySender::finish),
            configured: self.configured,
            building: self.build.as_ref().is_some_and(CopySender::building),
            cleanup_required: self.cleanup_required,
            native_catchup_prefix: self.native_catchup_prefix,
        }
    }

    pub(super) fn acknowledge(
        &mut self,
        settings: &Settings,
        from: &Endpoint,
        (received, applied): (i64, i64),
        (copy_received, copy_applied): (i64, i64),
        error: i32,
    ) {
        // ACKs carry no epoch. Validate both halves before advancing either.
        if !self.matches(from)
            || self.cleanup_required
            || !self.replication.accepts_ack(received, applied)
        {
            return;
        }
        let copy_ack = if let Some(build) = &self.build {
            let Some(ack) = build.validate_ack(copy_received, copy_applied) else {
                return;
            };
            Some(ack)
        } else if (copy_received, copy_applied) == (-1, -1) {
            None
        } else {
            return;
        };
        if error != 0 {
            self.fail(Error::Remote {
                code: i64::from(error),
                message: "secondary replication error".into(),
            });
            return;
        }
        self.replication.acknowledge(settings, received, applied);
        if let (Some(build), Some(ack)) = (&mut self.build, copy_ack) {
            build.acknowledge(settings, ack, received);
        }
    }

    pub(super) fn fail(&mut self, error: Error) {
        self.cleanup_required = true;
        if let Some(build) = &mut self.build {
            build.fail(error);
        }
    }

    fn active(&self) -> bool {
        !self.cleanup_required && (self.configured || self.build.is_some())
    }

    pub(super) fn retry_at(&self) -> Option<Instant> {
        if !self.active() {
            return None;
        }
        self.replication
            .retry_at()
            .into_iter()
            .chain(self.build.as_ref().and_then(CopySender::retry_at))
            .min()
    }

    pub(super) fn drive(
        &mut self,
        settings: &Settings,
        now: Instant,
        primary_epoch: Epoch,
        queue: &ReplicationQueueManager,
        send: impl Fn(Body) -> Result<()>,
    ) {
        if !self.active() {
            return;
        }
        let mut request_ack = false;
        if let Some(build) = &mut self.build {
            request_ack = build.drive(settings, now, self.endpoint.actor.replica, &send);
            if build.establishing() {
                if build.start_sent() {
                    self.replication.allow_prefix(build.horizon);
                }
                return;
            }
        }
        let progress = queue.progress();
        let mut from = self.received().saturating_add(1);
        if let Some(build) = &self.build {
            // Context can establish copy before the combined StartCopy ACK.
            from = from.max(build.horizon + 1);
        }
        if from < progress.first_retained && from <= progress.assigned {
            if self.needs_replay()
                || self
                    .replication
                    .awaiting_receipt(progress.first_retained - 1, now)
            {
                from = progress.first_retained;
            } else {
                self.fail(Error::ResourceLimit("replication history unavailable"));
                return;
            }
        }
        request_ack |= self.replication.drive(
            settings,
            now,
            from..=progress.assigned,
            self.build.is_none(),
            |sequence| {
                let entry = queue
                    .history()
                    .get(sequence)
                    .expect("contiguous primary history");
                send(replication_body(
                    primary_epoch,
                    entry.epoch,
                    sequence,
                    &entry.data,
                    progress.completed,
                ))
            },
        );
        if request_ack {
            let _ = send(Body::RequestAck);
        }
    }

    pub(super) fn needs_replay(&self) -> bool {
        self.configured
            && !self.cleanup_required
            && self.build.is_none()
            && !self.replication.receipt_seen()
    }

    pub(super) fn replay(
        &mut self,
        epoch: Epoch,
        sequence: i64,
        operation: &ReplayOperation,
        send: impl FnOnce(Body) -> Result<()>,
    ) {
        // A genuine duplicate establishes a route but cannot supply a vote.
        if self.needs_replay()
            && send(replication_body(
                epoch,
                operation.epoch,
                sequence,
                &operation.data,
                sequence,
            ))
            .is_ok()
        {
            self.replication.allow_prefix(sequence);
        }
    }
}

fn replication_body(
    primary_epoch: Epoch,
    operation_epoch: Epoch,
    sequence: i64,
    data: &OperationData,
    completed: i64,
) -> Body {
    Body::Replication {
        primary_epoch,
        operation_epoch,
        operations: vec![WireOperation {
            sequence,
            kind: NativeOperationKind::Normal,
            atomic_group: -1,
            data: data.to_segments(),
        }],
        batch_end: sequence,
        completed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{engine::Budget, queue::OperationQueue, wire::Actor};
    use std::sync::Arc;
    use tokio::sync::{oneshot, Semaphore};
    use uuid::Uuid;

    #[test]
    fn combined_receipts_are_atomic_and_copy_completion_is_not_adoption() {
        let settings = Settings::default();
        let target = Endpoint {
            actor: Actor {
                partition: Uuid::new_v4(),
                replica: 2,
                incarnation: Uuid::new_v4(),
            },
            address: "127.0.0.1:1234".into(),
            transport_id: None,
        };
        let mut peer = ReplicationSession::new(&settings, target.clone(), 1, 1, 3, Some(3));
        let mut queue =
            ReplicationQueueManager::new(OperationQueue::new(settings.clone(), 3).unwrap());
        let (reply, _result) = oneshot::channel();
        peer.start_copy(
            &settings,
            Epoch::ZERO,
            3,
            false,
            Cancellation::default(),
            reply.into(),
        );
        assert_eq!(peer.voting_applied(), 0);
        let now = Instant::now();
        peer.drive(&settings, now, Epoch::ZERO, &queue, |body| {
            assert!(matches!(body, Body::StartCopy { start: 4, .. }));
            Ok(())
        });
        peer.acknowledge(&settings, &target, (3, 0), (-1, -1), 0);
        let copy = peer.build.as_mut().unwrap();
        assert_eq!(
            copy.progress(),
            (0, 0),
            "old copy ACK only establishes contact"
        );
        let budget = Budget {
            operations: Arc::new(Semaphore::new(2)),
            bytes: Arc::new(Semaphore::new(1024)),
        };
        let empty = OperationData::new(vec![]).unwrap();
        copy.enqueue(
            &settings,
            Some(empty.clone()),
            budget.acquire(512).unwrap(),
            3,
        )
        .unwrap();
        copy.enqueue(&settings, None, budget.acquire(512).unwrap(), 3)
            .unwrap();
        assert_eq!(
            budget.bytes.available_permits(),
            1024 - 2 * empty.retained_bytes()
        );
        queue.enqueue(Epoch::ZERO, empty).unwrap();
        peer.drive(&settings, now, Epoch::ZERO, &queue, |body| match body {
            Body::Copy {
                sequence: 1,
                last: false,
                ..
            }
            | Body::Replication { .. } => Ok(()),
            Body::Copy {
                sequence: 2,
                last: true,
                ..
            } => Err(Error::ResourceLimit("outgoing peer queue")),
            _ => panic!("unexpected packet: {body:?}"),
        });
        peer.acknowledge(&settings, &target, (4, 4), (-1, -1), 0);
        assert_eq!(peer.received(), 3, "unsent EOS invalidates the entire ACK");
        peer.drive(&settings, now, Epoch::ZERO, &queue, |_| Ok(()));
        peer.acknowledge(&settings, &target, (5, 5), (-1, -1), 0);
        assert_eq!(
            budget.operations.available_permits(),
            0,
            "impossible replication ACK freed copy data"
        );
        peer.acknowledge(&settings, &target, (4, 3), (-1, 0), 0);
        assert_eq!(budget.operations.available_permits(), 2);
        assert_eq!(peer.voting_applied(), 0);
        assert!(!peer.build_complete());
        peer.acknowledge(&settings, &target, (4, 3), (-1, -1), 0);
        assert!(peer.build_complete());
        assert_eq!(
            peer.idle_progress(),
            Some(3),
            "receipt alone cannot release past finish"
        );
        peer.acknowledge(&settings, &target, (4, 4), (-1, -1), 0);
        assert_eq!(peer.idle_progress(), Some(4));
        peer.adopt(target);
        assert_eq!(peer.idle_progress(), None);
        assert_eq!(peer.voting_applied(), 4);
    }
}
