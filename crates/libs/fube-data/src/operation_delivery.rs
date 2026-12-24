//! Bounded service delivery for one generation of copy and replication streams.
//! The receivers decide order and EOS; delivery owns the application captures.

use std::{
    collections::BTreeMap,
    sync::{atomic::Ordering, Arc},
};

use tokio::{
    sync::{mpsc, OwnedSemaphorePermit, TryAcquireError},
    time::Instant,
};

use super::{Charge, Shared, StreamViews};
use crate::{
    queue::Entry, secondary_replicator::StreamKind, Acknowledgment, Error, Operation,
    OperationStream, Result,
};

#[derive(Clone, Copy)]
pub(super) struct ApplyAck {
    pub revision: u64,
    pub stream: StreamKind,
    pub sequence: i64,
}

struct PendingApply {
    started: Instant,
    _permit: Arc<OwnedSemaphorePermit>,
}

pub(super) struct OperationDelivery {
    copy: Option<mpsc::Sender<Operation>>,
    replication: Option<mpsc::Sender<Operation>>,
    acks: mpsc::Sender<ApplyAck>,
    pending: BTreeMap<(StreamKind, i64), PendingApply>,
    blocked: bool,
}

impl OperationDelivery {
    pub(super) fn new(capacity: usize, acks: mpsc::Sender<ApplyAck>) -> (Self, StreamViews) {
        let (copy, copy_rx) = mpsc::channel(capacity);
        let (replication, replication_rx) = mpsc::channel(capacity);
        (
            Self {
                copy: Some(copy),
                replication: Some(replication),
                acks,
                pending: BTreeMap::new(),
                blocked: false,
            },
            StreamViews {
                copy: Arc::new(OperationStream::new(copy_rx)),
                replication: Arc::new(OperationStream::new(replication_rx)),
            },
        )
    }

    pub(super) fn transferred(&mut self, capacity: usize) -> StreamViews {
        // A demoted primary already owns the snapshot. Never reopen a stream
        // handed to a service in an earlier secondary lifetime.
        let (mut next, views) = Self::new(capacity, self.acks.clone());
        next.finish_copy();
        *self = next;
        views
    }

    pub(super) fn finish_copy(&mut self) {
        self.copy.take();
    }

    pub(super) fn finish_dispatch(&mut self) {
        self.finish_copy();
        self.replication.take();
    }

    pub(super) fn clear_pending(&mut self) {
        self.pending.clear();
        self.blocked = false;
    }

    pub(super) fn oldest_pending(&self) -> Option<Instant> {
        self.pending.values().map(|apply| apply.started).min()
    }

    pub(super) fn acknowledged(&mut self, ack: ApplyAck) {
        self.pending.remove(&(ack.stream, ack.sequence));
    }

    pub(super) async fn capacity_available(&mut self, shared: &Shared) {
        if !self.blocked {
            return std::future::pending().await;
        }
        // The service can retain the operation after ACK. The last reference
        // then frees its slot without producing another engine event.
        let _slot = shared
            .callbacks
            .acquire()
            .await
            .expect("engine semaphore never closes");
        self.blocked = false;
    }

    pub(super) fn try_dispatch(
        &mut self,
        shared: &Arc<Shared>,
        stream: StreamKind,
        entry: &Entry,
        charges: &BTreeMap<i64, Arc<Charge>>,
    ) -> Result<bool> {
        let permit = match shared.callbacks.clone().try_acquire_owned() {
            Ok(permit) => Arc::new(permit),
            Err(TryAcquireError::NoPermits) => {
                self.blocked = true;
                return Ok(false);
            }
            Err(TryAcquireError::Closed) => return Err(Error::Closed),
        };
        let sender = match stream {
            StreamKind::Copy => &self.copy,
            StreamKind::Replication => &self.replication,
        }
        .as_ref()
        .ok_or(Error::Closed)?;
        let sequence = entry.sequence;
        let charge = charges
            .get(&sequence)
            .cloned()
            .ok_or(Error::Protocol("dispatch lost its data ownership charge"))?;
        let ack = ApplyAck {
            revision: shared.revision.load(Ordering::Acquire),
            stream,
            sequence,
        };
        let shared = Arc::downgrade(shared);
        let acks = self.acks.clone();
        let capture = permit.clone();
        let operation = Operation {
            sequence,
            epoch: entry.epoch,
            data: entry.data.clone(),
            acknowledgment: Acknowledgment::new(move || {
                let _hold_until_disposal = (&charge, &capture);
                let shared = shared.upgrade().ok_or(Error::Closed)?;
                if shared.stopped.load(Ordering::Acquire)
                    || shared.revision.load(Ordering::Acquire) != ack.revision
                {
                    return Err(Error::Closed);
                }
                acks.try_send(ack).map_err(|_| Error::Closed)
            }),
        };
        // Each channel can hold the entire shared permit budget. A permit
        // therefore guarantees a channel slot while the stream is live.
        sender.try_send(operation).map_err(|error| match error {
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
            mpsc::error::TrySendError::Full(_) => {
                Error::Protocol("stream exhausted before capture budget")
            }
        })?;
        self.pending.insert(
            (stream, sequence),
            PendingApply {
                started: Instant::now(),
                _permit: permit,
            },
        );
        Ok(true)
    }
}
