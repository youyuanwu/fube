// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/ReplicationQueueManager.{h,cpp} and
// SecondaryReplicationReceiver.cpp at 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Primary policy over the replication history. Role transfers reuse the
//! same queue; copy operations have their own independent sequence space.

use crate::{queue::OperationQueue, Epoch, Error, OperationData, Progress, Result};
use std::ops::RangeInclusive;

pub(crate) struct ReplicationQueueManager {
    history: OperationQueue,
    catch_up_target: i64,
    previous_commit: i64,
}

pub(crate) struct QueueUpdate {
    pub newly_committed: RangeInclusive<i64>,
    pub released_through: Option<i64>,
}

impl ReplicationQueueManager {
    pub fn new(history: OperationQueue) -> Self {
        Self {
            history,
            catch_up_target: 0,
            previous_commit: 0,
        }
    }

    pub fn progress(&self) -> Progress {
        self.history.progress()
    }

    pub fn history(&self) -> &OperationQueue {
        &self.history
    }

    pub fn initialize(&mut self, initial: i64) -> Result<()> {
        self.history.initialize(initial)
    }

    pub fn reset(&mut self, authoritative: i64) -> Result<()> {
        self.history.reset(authoritative)?;
        self.catch_up_target = authoritative;
        self.previous_commit = authoritative;
        Ok(())
    }

    pub fn retire(&mut self) {
        self.history.retire();
    }

    pub fn enqueue(&mut self, epoch: Epoch, data: OperationData) -> Result<i64> {
        self.history.enqueue(epoch, data)
    }

    /// Snapshot before applying the new configuration's votes. Live PC ACKs
    /// alone cannot raise the prefix guaranteed to be available for copy.
    pub fn snapshot_configuration(&mut self) {
        let progress = self.progress();
        self.catch_up_target = self.catch_up_target.max(progress.assigned);
        self.previous_commit = self.previous_commit.max(progress.committed);
    }

    pub fn catch_up_target(&self) -> i64 {
        self.catch_up_target
    }

    pub fn copy_horizon(&self, supports_latest: bool) -> Result<i64> {
        let progress = self.progress();
        let horizon = if supports_latest {
            progress.assigned
        } else {
            progress.committed.max(self.previous_commit)
        };
        if horizon > progress.assigned {
            return Err(Error::Protocol("copy horizon beyond assigned history"));
        }
        if horizon < progress.assigned && horizon + 1 < progress.first_retained {
            return Err(Error::ResourceLimit("copy replication history unavailable"));
        }
        Ok(horizon)
    }

    /// Commitment may retreat, but released history and successful client
    /// completions cannot. The owner delivers replies and releases byte charges.
    pub fn update(&mut self, quorum: i64, release_limit: i64) -> Result<QueueUpdate> {
        let completed = self.progress().completed;
        let committed = quorum.max(completed);
        let newly_committed = self.history.commit(committed)?;
        let release = committed.min(release_limit);
        let released_through = if release > completed {
            self.history.complete(release)?;
            self.history.release_through(release)?;
            Some(release)
        } else {
            None
        };
        Ok(QueueUpdate {
            newly_committed,
            released_through,
        })
    }

    pub fn validate_demotion(&self) -> Result<()> {
        let progress = self.progress();
        if progress.assigned != progress.committed {
            return Err(Error::InvalidInput(
                "primary demotion requires all assigned operations committed",
            ));
        }
        Ok(())
    }

    pub fn demote(&mut self) -> Result<()> {
        self.validate_demotion()?;
        self.history.mark_committed_applied();
        Ok(())
    }

    pub fn promote(&mut self, boundary: i64) -> Result<()> {
        if self.progress().applied != boundary {
            return Err(Error::Protocol("promotion before service ACK drain"));
        }
        self.history.truncate_after(boundary)?;
        self.history.commit(boundary)?;
        self.catch_up_target = boundary;
        self.previous_commit = boundary;
        Ok(())
    }

    pub fn receive(&mut self, sequence: i64, epoch: Epoch, data: OperationData) -> Result<bool> {
        self.history.receive(sequence, epoch, data)
    }

    pub fn acknowledge(&mut self, sequence: i64) -> Result<i64> {
        self.history.acknowledge(sequence)
    }

    pub fn discard_out_of_order(&mut self, boundary: i64) -> Result<()> {
        self.history.truncate_after(boundary)
    }

    /// Demotion can leave a full queue of already-applied entries. Release
    /// only what is needed before the engine reserves the new payload charge.
    pub fn prepare_receive(&mut self, sequence: i64, data: &OperationData) -> Result<Option<i64>> {
        match self.history.release_needed(sequence, data) {
            Some(through) => self.release_secondary(through),
            None => Ok(None),
        }
    }

    pub fn release_secondary(&mut self, announced: i64) -> Result<Option<i64>> {
        let progress = self.progress();
        let release = announced.min(progress.applied);
        if release <= progress.completed {
            return Ok(None);
        }
        self.history.commit(progress.committed.max(release))?;
        self.history.complete(release)?;
        self.history.release_through(release)?;
        Ok(Some(release))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Settings;

    fn data(byte: u8) -> OperationData {
        OperationData::new(vec![vec![byte]]).unwrap()
    }

    #[test]
    fn configuration_captures_distinct_assigned_and_committed_high_water_marks() {
        let mut manager =
            ReplicationQueueManager::new(OperationQueue::new(Settings::default(), 0).unwrap());
        for n in 1..=4 {
            manager.enqueue(Epoch::ZERO, data(n)).unwrap();
        }
        assert_eq!(manager.copy_horizon(false).unwrap(), 0);
        assert_eq!(manager.copy_horizon(true).unwrap(), 4);
        let update = manager.update(3, 1).unwrap();
        assert_eq!(update.newly_committed, 1..=3);
        assert_eq!(update.released_through, Some(1));
        manager.snapshot_configuration();
        manager.enqueue(Epoch::ZERO, data(5)).unwrap();
        assert!(manager.update(1, 1).unwrap().newly_committed.is_empty());
        assert_eq!(manager.catch_up_target(), 4);
        assert_eq!(manager.copy_horizon(false).unwrap(), 3);
        assert_eq!(manager.copy_horizon(true).unwrap(), 5);

        manager.snapshot_configuration();
        assert_eq!(manager.catch_up_target(), 5);
        assert_eq!(manager.copy_horizon(false).unwrap(), 3);
        let update = manager.update(4, 5).unwrap();
        assert_eq!(update.newly_committed, 4..=4);
        assert_eq!(update.released_through, Some(4));
        assert_eq!(manager.copy_horizon(false).unwrap(), 4);

        manager.reset(1).unwrap();
        assert_eq!(manager.catch_up_target(), 1);
        assert_eq!(manager.copy_horizon(false).unwrap(), 1);
        assert_eq!(manager.enqueue(Epoch::ZERO, data(2)).unwrap(), 2);
    }

    #[test]
    fn transfer_preserves_original_operations_and_trims_only_applied_history() {
        let settings = Settings {
            operation_bytes: 32,
            queue_bytes: data(1).retained_bytes() * 2,
            ..Settings::default()
        };
        let mut manager = ReplicationQueueManager::new(OperationQueue::new(settings, 0).unwrap());
        manager.enqueue(Epoch::ZERO, data(1)).unwrap();
        manager.enqueue(Epoch::ZERO, data(2)).unwrap();
        manager.update(1, 0).unwrap();
        assert!(manager.demote().is_err());
        assert_eq!(manager.progress().applied, 0);
        manager.update(2, 0).unwrap();
        manager.demote().unwrap();
        assert_eq!(manager.progress().applied, 2);
        assert_eq!(manager.prepare_receive(3, &data(3)).unwrap(), Some(1));
        manager.receive(3, Epoch::ZERO, data(3)).unwrap();
        assert!(manager.promote(3).is_err());
        manager.acknowledge(3).unwrap();
        manager.promote(3).unwrap();
        assert_eq!(manager.history().get(2).unwrap().data, data(2));
        assert_eq!(manager.copy_horizon(false).unwrap(), 3);
        assert!(manager.update(3, 3).unwrap().newly_committed.is_empty());
        assert_eq!(manager.enqueue(Epoch::ZERO, data(4)).unwrap(), 4);
    }
}
