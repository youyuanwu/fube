// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/ReliableOperationSender.cpp at
// 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! One ordered stream to one peer. The queue retains the payloads; the sender
//! retains only send times for the unreceived portion of the current window.

use std::{collections::BTreeMap, ops::RangeInclusive};
use tokio::time::Instant;

use crate::{Result, Settings};

pub(crate) struct ReliableOperationSender {
    received: i64,
    applied: i64,
    maximum_sent: i64,
    receipt_seen: bool,
    sent_at: BTreeMap<i64, Instant>,
    window: usize,
    awaiting_progress: bool,
    retry_at: Option<Instant>,
}

impl ReliableOperationSender {
    pub fn new(settings: &Settings, initial: i64) -> Self {
        Self {
            received: initial,
            applied: initial,
            maximum_sent: initial,
            receipt_seen: false,
            sent_at: BTreeMap::new(),
            // Native InitialPrimaryReplicationQueueSize and InitialCopyQueueSize.
            window: 64.min(settings.queue_operations),
            awaiting_progress: false,
            retry_at: None,
        }
    }

    pub fn received(&self) -> i64 {
        self.received
    }

    pub fn applied(&self) -> i64 {
        self.applied
    }

    pub fn maximum_sent(&self) -> i64 {
        self.maximum_sent
    }

    pub fn receipt_seen(&self) -> bool {
        self.receipt_seen
    }

    pub fn retry_at(&self) -> Option<Instant> {
        self.retry_at
    }

    /// A reconciled prefix or admitted StartCopy bounds possible receipts.
    /// Neither is evidence that this peer has received or applied the prefix.
    pub fn allow_prefix(&mut self, through: i64) {
        self.maximum_sent = self.maximum_sent.max(through);
    }

    /// Quorum one may release a payload while its receipt is in flight.
    /// Missing history is a failure only when a resend is actually due.
    pub fn awaiting_receipt(&self, through: i64, now: Instant) -> bool {
        through <= self.maximum_sent && self.retry_at.is_none_or(|deadline| now < deadline)
    }

    pub fn accepts_ack(&self, received: i64, applied: i64) -> bool {
        received >= self.received
            && received <= self.maximum_sent
            && applied >= self.applied
            && applied <= received
    }

    /// Both streams in a combined ACK must be validated before either advances.
    pub fn acknowledge(&mut self, settings: &Settings, received: i64, applied: i64) {
        debug_assert!(self.accepts_ack(received, applied));
        self.receipt_seen = true;
        if received == self.received && applied == self.applied {
            return;
        }
        self.received = received;
        self.applied = applied;
        self.awaiting_progress = false;
        self.window = (self.window * 2).min(settings.queue_operations);
        self.retry_at = None;
        self.discard_before(received.saturating_add(1));
    }

    fn discard_before(&mut self, first: i64) {
        while self
            .sent_at
            .first_key_value()
            .is_some_and(|(&lsn, _)| lsn < first)
        {
            self.sent_at.pop_first();
        }
    }

    /// Return whether the timer calls for RequestAck instead of sending data.
    /// `probe` also allows an existing peer to confirm a reconciled prefix.
    pub fn drive(
        &mut self,
        settings: &Settings,
        now: Instant,
        available: RangeInclusive<i64>,
        probe: bool,
        mut send: impl FnMut(i64) -> Result<()>,
    ) -> bool {
        let first = (*available.start()).max(self.received.saturating_add(1));
        let last = *available.end();
        self.discard_before(first);
        let needs_probe = (probe && !self.receipt_seen) || self.received < self.maximum_sent;
        if first > last && self.applied == self.received && !needs_probe {
            self.retry_at = None;
            self.awaiting_progress = false;
            return false;
        }

        let expired = self.retry_at.is_some_and(|at| at <= now);
        if expired {
            if self.awaiting_progress {
                self.window = (self.window / 2).max(1);
            }
            self.awaiting_progress = true;
        }
        let check_retries = expired || self.retry_at.is_none();
        if check_retries {
            self.retry_at = Some(now + settings.retry);
        }
        if first > last {
            return expired;
        }

        let end = last.min(first.saturating_add(self.window as i64 - 1));
        let start = if check_retries {
            first
        } else {
            self.sent_at
                .last_key_value()
                .map_or(first, |(&lsn, _)| lsn.saturating_add(1))
        };
        let mut sent = 0;
        for sequence in start..=end {
            if self
                .sent_at
                .get(&sequence)
                .is_some_and(|at| *at + settings.retry > now)
            {
                continue;
            }

            if send(sequence).is_err() {
                // Local admission failed. Do not authorize an ACK for this
                // sequence or skip over it to send the rest of the suffix.
                break;
            }
            self.sent_at.insert(sequence, now);
            self.maximum_sent = self.maximum_sent.max(sequence);
            sent += 1;
            if sent == settings.provider_operations {
                break;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;

    #[test]
    fn retry_window_halves_only_on_repeated_stalls_and_reopens_on_progress() {
        let settings = Settings {
            queue_operations: 8,
            ..Settings::default()
        };
        let mut sender = ReliableOperationSender::new(&settings, 0);
        let start = Instant::now();
        let drive = |sender: &mut ReliableOperationSender, tick| {
            let mut attempts = Vec::new();
            assert!(!sender.drive(
                &settings,
                start + settings.retry * tick,
                1..=8,
                false,
                |lsn| {
                    attempts.push(lsn);
                    Ok(())
                }
            ));
            attempts
        };
        assert_eq!(drive(&mut sender, 0), (1..=8).collect::<Vec<_>>());
        assert_eq!(drive(&mut sender, 1), (1..=8).collect::<Vec<_>>());
        sender.acknowledge(&settings, 0, 0);
        assert_eq!(drive(&mut sender, 2), vec![1, 2, 3, 4]);
        assert_eq!(drive(&mut sender, 3), vec![1, 2]);
        sender.acknowledge(&settings, 2, 0);
        assert_eq!(drive(&mut sender, 3), vec![3, 4, 5, 6]);
        sender.acknowledge(&settings, 2, 2);
        assert_eq!(drive(&mut sender, 3), vec![7, 8]);
    }

    #[test]
    fn released_in_flight_history_is_needed_only_at_retry() {
        let settings = Settings::default();
        let mut sender = ReliableOperationSender::new(&settings, 0);
        let now = Instant::now();
        sender.drive(&settings, now, 1..=1, false, |_| Ok(()));
        let first_retained = 2;
        sender.drive(&settings, now, first_retained..=1, false, |_| {
            panic!("released payload")
        });
        assert!(sender.awaiting_receipt(1, now));
        assert!(!sender.awaiting_receipt(1, now + settings.retry));
        assert!(sender.accepts_ack(1, 1));
    }

    #[test]
    fn only_admitted_operations_extend_the_ack_bound_and_each_ages_independently() {
        let settings = Settings::default();
        let mut sender = ReliableOperationSender::new(&settings, 0);
        sender.allow_prefix(4);
        assert_eq!((sender.received(), sender.applied()), (0, 0));
        assert!(sender.accepts_ack(4, 0));
        sender.acknowledge(&settings, 4, 0);
        let start = Instant::now();
        sender.drive(&settings, start, 5..=7, false, |lsn| match lsn {
            5 => Ok(()),
            6 => Err(Error::ResourceLimit("outgoing peer queue")),
            _ => panic!("skipped an unsuccessful send"),
        });
        assert!(!sender.accepts_ack(6, 0));
        assert!(!sender.accepts_ack(5, 6));
        assert!(!sender.accepts_ack(3, 0));
        let mut attempts = Vec::new();
        for at in [start + settings.retry / 2, start + settings.retry] {
            sender.drive(&settings, at, 5..=7, false, |lsn| {
                attempts.push(lsn);
                Ok(())
            });
        }
        assert_eq!(attempts, vec![6, 7, 5]);
        sender.acknowledge(&settings, 7, 4);
        let poll = |sender: &mut ReliableOperationSender, tick| {
            sender.drive(
                &settings,
                start + settings.retry * tick,
                5..=7,
                false,
                |_| panic!("resent received data"),
            )
        };
        assert!(!poll(&mut sender, 1));
        assert!(poll(&mut sender, 2));
        sender.acknowledge(&settings, 7, 7);
        assert!(!poll(&mut sender, 3));
        assert_eq!(sender.retry_at(), None);
    }
}
