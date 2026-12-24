// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/SecondaryReplicationReceiver.cpp at
// 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Secondary delivery policy. Borrow the transferable replication history;
//! neither a provider epoch update nor a role change makes a second copy.

use crate::{
    queue::{Entry, OperationQueue},
    replication_queue_manager::ReplicationQueueManager,
    Epoch, Error, Progress, Result,
};

pub(crate) struct SecondaryReplicationReceiver {
    start_epoch: Epoch,
    dispatched: i64,
    provider_epoch: Option<Epoch>,
    waiting_for_acks: bool,
    announced_completed: i64,
}

pub(crate) enum Dispatch<'a> {
    Operation(&'a Entry),
    UpdateEpoch {
        epoch: Epoch,
        boundary: i64,
        after_ack: bool,
    },
}

impl SecondaryReplicationReceiver {
    pub fn start_copy(epoch: Epoch, horizon: i64) -> Self {
        Self {
            start_epoch: epoch,
            dispatched: horizon,
            provider_epoch: None,
            waiting_for_acks: false,
            announced_completed: 0,
        }
    }

    pub fn transferred(epoch: Epoch, progress: Progress) -> Self {
        Self {
            start_epoch: epoch,
            dispatched: progress.applied,
            provider_epoch: Some(epoch),
            waiting_for_acks: false,
            announced_completed: progress.completed,
        }
    }

    pub fn should_receive(
        &self,
        history: &OperationQueue,
        sequence: i64,
        epoch: Epoch,
        data: &[Vec<u8>],
    ) -> Result<bool> {
        if sequence <= self.dispatched {
            if let Some(old) = history.get(sequence) {
                if old.epoch != epoch
                    || !old
                        .data
                        .segments()
                        .iter()
                        .map(AsRef::as_ref)
                        .eq(data.iter().map(Vec::as_slice))
                {
                    return Err(Error::Protocol("conflicting dispatched replication"));
                }
            }
            return Ok(false);
        }
        Ok(self.provider_epoch.is_none_or(|minimum| epoch >= minimum))
    }

    pub fn next<'a>(
        &mut self,
        history: &'a OperationQueue,
        boundary: i64,
    ) -> Result<Option<Dispatch<'a>>> {
        let next = self.dispatched + 1;
        let progress = history.progress();
        if next > progress.received.min(boundary) {
            return Ok(None);
        }
        let entry = history
            .get(next)
            .ok_or(Error::Protocol("missing received dispatch entry"))?;
        // A cancelled swap can replay an operation older than StartCopy.
        // Only the first in-order operation establishes the provider baseline.
        let previous = *self
            .provider_epoch
            .get_or_insert(entry.epoch.min(self.start_epoch));
        if entry.epoch < previous {
            return Err(Error::Protocol("operation original epoch regressed"));
        }
        if entry.epoch > previous {
            // A gap in service ACKs makes this a full barrier. Otherwise
            // native SF queues the update for the next stream read.
            if progress.applied < self.dispatched {
                self.waiting_for_acks = true;
                return Ok(None);
            }
            return Ok(Some(Dispatch::UpdateEpoch {
                epoch: entry.epoch,
                boundary: self.dispatched,
                after_ack: self.waiting_for_acks,
            }));
        }
        Ok(Some(Dispatch::Operation(entry)))
    }

    pub fn finish_epoch(&mut self, epoch: Epoch, boundary: i64, applied: i64) -> Result<()> {
        if boundary != self.dispatched
            || applied != boundary
            || self.provider_epoch.is_none_or(|previous| epoch <= previous)
        {
            return Err(Error::Protocol(
                "invalid replication epoch barrier completion",
            ));
        }
        self.provider_epoch = Some(epoch);
        self.waiting_for_acks = false;
        Ok(())
    }

    pub fn mark_dispatched(&mut self, sequence: i64) -> Result<()> {
        if sequence != self.dispatched + 1 {
            return Err(Error::Protocol("out-of-order replication dispatch"));
        }
        self.dispatched = sequence;
        Ok(())
    }

    pub fn dispatched_through(&self, boundary: i64) -> bool {
        self.dispatched >= boundary
    }

    pub fn pending_apply(&self, progress: Progress) -> usize {
        (self.dispatched - progress.applied) as usize
    }

    pub fn acknowledge(&self, queue: &mut ReplicationQueueManager, sequence: i64) -> Result<()> {
        if sequence > self.dispatched {
            return Err(Error::Protocol("replication ACK beyond dispatch"));
        }
        queue.acknowledge(sequence)?;
        Ok(())
    }

    pub fn announce_completed(&mut self, completed: i64) {
        self.announced_completed = self.announced_completed.max(completed);
    }

    pub fn release(&self, queue: &mut ReplicationQueueManager) -> Result<Option<i64>> {
        queue.release_secondary(self.announced_completed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OperationData, Settings};

    const OLD: Epoch = Epoch {
        data_loss_number: 1,
        configuration_number: 1 << 32,
    };
    const NEW: Epoch = Epoch {
        data_loss_number: 1,
        configuration_number: 2 << 32,
    };

    fn data() -> OperationData {
        OperationData::new(vec![vec![1]]).unwrap()
    }

    #[test]
    fn historical_replay_waits_for_the_contiguous_ack_prefix_and_provider_completion() {
        let mut queue =
            ReplicationQueueManager::new(OperationQueue::new(Settings::default(), 5).unwrap());
        let mut receiver = SecondaryReplicationReceiver::start_copy(NEW, 5);
        queue.receive(8, NEW, data()).unwrap();
        assert!(receiver.next(queue.history(), 8).unwrap().is_none());
        for sequence in [6, 7] {
            queue.receive(sequence, OLD, data()).unwrap();
            assert!(matches!(receiver.next(queue.history(), 8).unwrap(),
                Some(Dispatch::Operation(op)) if op.sequence == sequence));
            receiver.mark_dispatched(sequence).unwrap();
        }
        receiver.acknowledge(&mut queue, 7).unwrap();
        assert!(receiver.next(queue.history(), 8).unwrap().is_none());
        assert!(receiver.acknowledge(&mut queue, 8).is_err());
        receiver.acknowledge(&mut queue, 6).unwrap();
        assert!(matches!(
            receiver.next(queue.history(), 8).unwrap(),
            Some(Dispatch::UpdateEpoch {
                epoch: NEW,
                boundary: 7,
                after_ack: true
            })
        ));
        assert!(receiver.finish_epoch(NEW, 6, 7).is_err());
        receiver.finish_epoch(NEW, 7, 7).unwrap();
        assert!(receiver.next(queue.history(), 7).unwrap().is_none());
        assert!(matches!(receiver.next(queue.history(), 8).unwrap(),
            Some(Dispatch::Operation(op)) if op.sequence == 8));
    }

    #[test]
    fn first_newer_epoch_needs_a_reader_but_demotion_preserves_the_epoch() {
        let mut history = OperationQueue::new(Settings::default(), 10).unwrap();
        let mut demoted = SecondaryReplicationReceiver::transferred(NEW, history.progress());
        let mut copying = SecondaryReplicationReceiver::start_copy(OLD, 10);
        history.receive(11, NEW, data()).unwrap();
        assert!(matches!(
            copying.next(&history, 11).unwrap(),
            Some(Dispatch::UpdateEpoch {
                epoch: NEW,
                boundary: 10,
                after_ack: false
            })
        ));
        assert!(matches!(demoted.next(&history, 11).unwrap(),
            Some(Dispatch::Operation(op)) if op.sequence == 11));
    }
}
