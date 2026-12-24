// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/SecondaryCopyReceiver.cpp at
// 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Ordered copy delivery for the legacy null-EOS, explicit-service-ACK profile.

use crate::{
    queue::{Entry, OperationQueue},
    Epoch, Error, OperationData, Result, Settings,
};

pub(crate) struct SecondaryCopyReceiver {
    queue: OperationQueue,
    dispatched: i64,
    // The null marker names the sequence AFTER the last data item. It never
    // consumes a queue slot, a dispatch permit or a service ACK.
    last_data: Option<i64>,
}

impl SecondaryCopyReceiver {
    pub fn new(settings: Settings) -> Result<Self> {
        Ok(Self {
            queue: OperationQueue::new(settings, 0)?,
            dispatched: 0,
            last_data: None,
        })
    }

    pub fn already_copied(settings: Settings) -> Result<Self> {
        Ok(Self {
            last_data: Some(0),
            ..Self::new(settings)?
        })
    }

    pub fn receive_end(&mut self, sequence: i64) -> Result<()> {
        if sequence <= 0 || sequence == i64::MAX || sequence <= self.queue.progress().assigned {
            return Err(Error::Protocol("copy EOS conflicts with buffered data"));
        }
        let last = sequence - 1;
        if self.last_data.is_some_and(|previous| previous != last) {
            return Err(Error::Protocol("conflicting copy EOS"));
        }
        self.last_data = Some(last);
        Ok(())
    }

    pub fn needs_charge(&self, sequence: i64) -> bool {
        sequence > self.queue.progress().completed && self.queue.get(sequence).is_none()
    }

    pub fn receive(&mut self, sequence: i64, epoch: Epoch, data: OperationData) -> Result<bool> {
        if self.last_data.is_some_and(|last| sequence > last) {
            return Err(Error::Protocol("copy after EOS"));
        }
        self.queue.receive(sequence, epoch, data)
    }

    pub fn next(&self) -> Option<&Entry> {
        self.queue.get(self.dispatched + 1)
    }

    pub fn mark_dispatched(&mut self, sequence: i64) -> Result<()> {
        if sequence != self.dispatched + 1 || sequence > self.queue.progress().received {
            return Err(Error::Protocol("copy dispatch outside received prefix"));
        }
        self.dispatched = sequence;
        Ok(())
    }

    pub fn dispatch_finished(&self) -> bool {
        self.last_data == Some(self.dispatched)
    }

    pub fn pending_apply(&self) -> usize {
        (self.dispatched - self.queue.progress().applied) as usize
    }

    pub fn is_complete(&self) -> bool {
        self.last_data == Some(self.queue.progress().applied)
    }

    /// Return the prefix whose payload charges the owner can now release.
    pub fn acknowledge(&mut self, sequence: i64) -> Result<Option<i64>> {
        if sequence > self.dispatched {
            return Err(Error::Protocol("copy ACK beyond dispatch"));
        }
        let applied = self.queue.acknowledge(sequence)?;
        if applied == self.queue.progress().completed {
            return Ok(None);
        }
        self.queue.commit(applied)?;
        self.queue.complete(applied)?;
        self.queue.release_through(applied)?;
        Ok(Some(applied))
    }

    /// Native ACK fields independently use -1 for all received and all applied.
    pub fn ack_progress(&self) -> (i64, i64) {
        let progress = self.queue.progress();
        let encode = |lsn| if self.last_data == Some(lsn) { -1 } else { lsn };
        (encode(progress.received), encode(progress.applied))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_dispatch_and_application_finish_independently() {
        let mut copy = SecondaryCopyReceiver::new(Settings::default()).unwrap();
        let empty = OperationData::new(vec![]).unwrap();
        copy.receive(2, Epoch::ZERO, empty.clone()).unwrap();
        copy.receive_end(3).unwrap();
        assert_eq!(copy.ack_progress(), (0, 0));
        assert!(copy.next().is_none());
        assert!(!copy.dispatch_finished());

        copy.receive(1, Epoch::ZERO, empty.clone()).unwrap();
        assert_eq!(copy.ack_progress(), (-1, 0));
        assert!(copy.acknowledge(1).is_err());
        for sequence in 1..=2 {
            assert!(!copy.dispatch_finished());
            assert_eq!(copy.next().unwrap().sequence, sequence);
            copy.mark_dispatched(sequence).unwrap();
        }
        assert!(copy.dispatch_finished());
        assert!(copy.next().is_none());
        assert_eq!(copy.acknowledge(2).unwrap(), None);
        assert_eq!(copy.ack_progress(), (-1, 0));
        assert!(!copy.is_complete());
        assert_eq!(copy.acknowledge(1).unwrap(), Some(2));
        assert_eq!(copy.ack_progress(), (-1, -1));
        assert!(copy.is_complete());
        assert!(!copy.receive(1, Epoch::ZERO, empty).unwrap());
        copy.receive_end(3).unwrap();
        assert!(copy.next().is_none());
    }

    #[test]
    fn marker_cannot_replace_data_or_change_the_copy_boundary() {
        let mut copy = SecondaryCopyReceiver::new(Settings::default()).unwrap();
        let data = OperationData::new(vec![vec![]]).unwrap();
        copy.receive(1, Epoch::ZERO, data.clone()).unwrap();
        assert!(copy.receive_end(1).is_err());
        copy.receive_end(2).unwrap();
        assert!(copy.receive_end(3).is_err());
        assert!(copy.receive(2, Epoch::ZERO, data).is_err());
        assert_eq!(copy.ack_progress(), (-1, 0));
    }
}
