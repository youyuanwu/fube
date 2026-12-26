// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/SecondaryReplicator.cpp at
// 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! One secondary lifetime. The receivers survive primary changes; the reply
//! grant belongs only to the current primary and its admitted connection.

use crate::{
    ack_sender::AckSender,
    queue::OperationQueue,
    replication_queue_manager::ReplicationQueueManager,
    secondary_copy_receiver::SecondaryCopyReceiver,
    secondary_replication_receiver::{Dispatch, SecondaryReplicationReceiver},
    transport::{PeerTransport, SourceTarget},
    wire::{Body, Endpoint, Packet},
    Epoch, Error, Progress, Result, Settings,
};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum StreamKind {
    Copy,
    Replication,
}

pub(crate) struct SecondaryReplicator {
    start_epoch: Epoch,
    horizon: i64,
    primary_epoch: Epoch,
    acks: Option<AckSender>,
    copy_error: i32,
    pub copy: SecondaryCopyReceiver,
    pub replication: SecondaryReplicationReceiver,
}

impl SecondaryReplicator {
    pub fn start_copy(
        settings: Settings,
        epoch: Epoch,
        horizon: i64,
        from: Endpoint,
        source: SourceTarget,
    ) -> Result<Self> {
        Ok(Self {
            start_epoch: epoch,
            horizon,
            primary_epoch: epoch,
            acks: Some(AckSender::new(from, Some(source))),
            copy_error: 0,
            copy: SecondaryCopyReceiver::new(settings)?,
            replication: SecondaryReplicationReceiver::start_copy(epoch, horizon),
        })
    }

    pub fn transferred(settings: Settings, epoch: Epoch, progress: Progress) -> Result<Self> {
        Ok(Self {
            start_epoch: epoch,
            horizon: progress.applied,
            primary_epoch: epoch,
            acks: None,
            copy_error: 0,
            copy: SecondaryCopyReceiver::already_copied(settings)?,
            replication: SecondaryReplicationReceiver::transferred(epoch, progress),
        })
    }

    pub fn primary(&self) -> Option<&Endpoint> {
        self.acks.as_ref().map(AckSender::primary)
    }

    pub fn primary_epoch(&self) -> Epoch {
        self.primary_epoch
    }

    pub fn repeat_start_copy(
        &mut self,
        epoch: Epoch,
        horizon: i64,
        from: &Endpoint,
        source: SourceTarget,
    ) -> Result<()> {
        if epoch > self.start_epoch {
            return Err(Error::Protocol(
                "new copy epoch requires a new secondary lifetime",
            ));
        }
        if epoch == self.start_epoch && horizon == self.horizon {
            self.request_ack(from, source);
        }
        Ok(())
    }

    pub fn accepts_copy(&self, from: &Endpoint, epoch: Epoch) -> Result<bool> {
        if self.primary() != Some(from) {
            return Ok(false);
        }
        if epoch > self.start_epoch {
            return Err(Error::Protocol("copy operation newer than StartCopy"));
        }
        Ok(epoch == self.start_epoch)
    }

    pub fn request_ack(&mut self, from: &Endpoint, source: SourceTarget) {
        if let Some(sender) = self.acks.as_mut().filter(|sender| sender.primary() == from) {
            sender.reply(source);
        }
    }

    fn allows_replication(
        &self,
        from: &Endpoint,
        epoch: Epoch,
        node_epoch: Epoch,
        active: bool,
    ) -> bool {
        if epoch < node_epoch || epoch < self.primary_epoch {
            return false;
        }
        // Changing identity requires a node-accepted epoch. A transferred
        // replica can learn its first route in the demotion epoch itself.
        self.primary() == Some(from)
            || (active
                && self.copy.is_complete()
                && epoch == node_epoch
                && (self.acks.is_none() || epoch > self.primary_epoch))
    }

    pub fn admit_replication(
        &mut self,
        from: Endpoint,
        source: SourceTarget,
        epoch: Epoch,
        node_epoch: Epoch,
        active: bool,
        transport: &PeerTransport,
    ) -> bool {
        if !self.allows_replication(&from, epoch, node_epoch, active) {
            return false;
        }
        if self.primary() == Some(&from) {
            self.request_ack(&from, source);
        } else {
            if transport.register_peer(&from).is_err() {
                return false;
            }
            self.acks = Some(AckSender::new(from, Some(source)));
        }
        self.primary_epoch = epoch;
        true
    }

    pub fn project_primary(
        &mut self,
        epoch: Epoch,
        endpoint: Endpoint,
        transport: &PeerTransport,
    ) -> Result<()> {
        if epoch < self.primary_epoch {
            return Ok(());
        }
        if let Some(sender) = &mut self.acks {
            if sender.primary() == &endpoint {
                if epoch > self.primary_epoch {
                    self.primary_epoch = epoch;
                    sender.schedule();
                }
                return Ok(());
            }
            if sender.primary().actor != endpoint.actor {
                transport.unregister_peer(&sender.primary().actor)?;
            }
        }
        transport.register_peer(&endpoint)?;
        self.acks = Some(AckSender::new(endpoint, None));
        self.primary_epoch = epoch;
        Ok(())
    }

    pub fn next_replication<'a>(
        &mut self,
        history: &'a OperationQueue,
        boundary: i64,
        draining: bool,
        reader_waiting: impl FnOnce() -> bool,
    ) -> Result<Option<Dispatch<'a>>> {
        let Some(next) = self.replication.next(history, boundary)? else {
            return Ok(None);
        };
        // Copy-first services must not lose their last capture slot to unread
        // replication. An epoch barrier without preceding ACKs is reader-driven
        // unless a role/epoch transition already owns the drain.
        let needs_reader = match &next {
            Dispatch::Operation(_) => !self.copy.is_complete(),
            Dispatch::UpdateEpoch { after_ack, .. } => !draining && !after_ack,
        };
        Ok((!needs_reader || reader_waiting()).then_some(next))
    }

    pub fn acknowledge(
        &mut self,
        queue: &mut ReplicationQueueManager,
        stream: StreamKind,
        sequence: i64,
    ) -> Result<Option<i64>> {
        let release = match stream {
            StreamKind::Copy => self.copy.acknowledge(sequence)?,
            StreamKind::Replication => {
                self.replication.acknowledge(queue, sequence)?;
                None
            }
        };
        if let Some(sender) = &mut self.acks {
            sender.schedule();
        }
        Ok(release)
    }

    pub fn progress(&self, mut progress: Progress) -> Progress {
        if !self.copy.is_complete() {
            // StartCopy's horizon is not an apply ACK. Actual replication
            // service ACKs beyond the horizon are independently observable.
            if progress.applied <= self.horizon {
                progress.applied = 0;
            }
            progress.committed = 0;
            progress.completed = 0;
            progress.client_completed = 0;
        }
        progress
    }

    pub fn pending_apply(&self, progress: Progress) -> usize {
        self.replication.pending_apply(progress) + self.copy.pending_apply()
    }

    pub fn retry_ack(&mut self) {
        if let Some(sender) = &mut self.acks {
            sender.retry();
        }
    }

    pub fn fail_context(&mut self, error: i32) {
        self.copy_error = error;
        if let Some(sender) = &mut self.acks {
            sender.schedule();
        }
    }

    pub fn flush_ack(
        &mut self,
        transport: &PeerTransport,
        local: &Endpoint,
        progress: Progress,
    ) -> Result<()> {
        let progress = self.progress(progress);
        let Some(sender) = &mut self.acks else {
            return Ok(());
        };
        sender.flush(|primary, source| {
            let (copy_received, copy_applied) = self.copy.ack_progress();
            let packet = Packet {
                from: local.clone(),
                to: primary.actor,
                body: Body::Ack {
                    received: progress.received,
                    applied: progress.applied,
                    copy_received,
                    copy_applied,
                    error: self.copy_error,
                },
            };
            match source {
                Some(source) => transport.send_bound(packet, source),
                None => transport.send(packet),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Actor;
    use uuid::Uuid;

    #[test]
    fn transferred_history_needs_no_route_until_a_primary_is_admitted() {
        let next = Epoch {
            configuration_number: 0x1_0000_0000,
            ..Epoch::ZERO
        };
        let primary = Endpoint {
            address: "127.0.0.1:1".into(),
            actor: Actor {
                partition: Uuid::new_v4(),
                replica: 1,
                incarnation: Uuid::new_v4(),
            },
            transport_id: None,
        };
        let progress = Progress {
            applied: 7,
            received: 7,
            ..Progress::default()
        };
        let mut secondary =
            SecondaryReplicator::transferred(Settings::default(), Epoch::ZERO, progress).unwrap();
        assert_eq!(secondary.progress(progress), progress);
        assert!(secondary.primary().is_none());
        assert!(!secondary.allows_replication(&primary, next, Epoch::ZERO, true));
        assert!(secondary.allows_replication(&primary, Epoch::ZERO, Epoch::ZERO, true));

        secondary.acks = Some(AckSender::new(primary.clone(), None));
        let mut replacement = primary.clone();
        replacement.actor.incarnation = Uuid::new_v4();
        assert!(!secondary.allows_replication(&replacement, Epoch::ZERO, Epoch::ZERO, true));
        assert!(!secondary.allows_replication(&replacement, next, Epoch::ZERO, true));
        assert!(secondary.allows_replication(&replacement, next, next, true));
        assert!(!secondary.allows_replication(&primary, Epoch::ZERO, next, true));
    }
}
