// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/ReplicaManager.cpp and
// PrimaryReplicator.CatchupAsyncOperation.cpp at 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Primary membership and progress. Current and previous configurations share
//! sessions but vote separately. The engine lends the transferable queue.

use std::collections::{HashMap, HashSet};

use fube_core::hosting::EpochDomains;

use super::replication_session::ReplicationSession;
use crate::{
    hosting::{Configuration, PreWrite, Removal, Replica},
    quorum::{configuration_progress, ConfigurationProgress, PeerProgress},
    replication_queue_manager::{QueueUpdate, ReplicationQueueManager},
    transport::PeerTransport,
    wire::{Actor, Endpoint},
    Epoch, Error, Result, Settings,
};

pub(super) struct ReplicaManager {
    local: Actor,
    settings: Settings,
    current: Option<Configuration>,
    previous: Option<Configuration>,
    sessions: HashMap<i64, ReplicationSession>,
    tombstones: HashSet<(Actor, i64)>,
    generation: u64,
}

pub(super) struct ConfigurationChange {
    pub current: Configuration,
    pub previous: Option<Configuration>,
    pub native_prewrite: Option<PreWrite>,
    pub issued: bool,
}

#[derive(Default)]
struct Membership<'a> {
    // Down members stay selected but do not create a live session.
    selected: HashSet<i64>,
    desired: HashMap<i64, (&'a Replica, Endpoint)>,
}

#[derive(Default)]
pub(super) struct CatchUpProgress {
    pub write: bool,
    pub all: bool,
}

pub(super) enum RemovalStatus {
    Complete,
    WaitingForDisposal,
}

impl ReplicaManager {
    pub(super) fn new(local: Actor, settings: Settings) -> Self {
        Self {
            local,
            settings,
            current: None,
            previous: None,
            sessions: HashMap::new(),
            tombstones: HashSet::new(),
            generation: 0,
        }
    }

    pub(super) fn sessions(&self) -> impl Iterator<Item = &ReplicationSession> {
        self.sessions.values()
    }

    pub(super) fn sessions_mut(&mut self) -> impl Iterator<Item = &mut ReplicationSession> {
        self.sessions.values_mut()
    }

    pub(super) fn session_mut(&mut self, id: i64) -> Option<&mut ReplicationSession> {
        self.sessions.get_mut(&id)
    }

    pub(super) fn take_sessions(&mut self) -> HashMap<i64, ReplicationSession> {
        std::mem::take(&mut self.sessions)
    }

    pub(super) fn configured(&self) -> bool {
        self.current.is_some()
    }

    pub(super) fn clear_configuration(&mut self) {
        self.current = None;
        self.previous = None;
    }

    pub(super) fn promote(&mut self, boundary: i64) {
        self.clear_configuration();
        for peer in self.sessions.values_mut() {
            peer.reset_for_promotion(&self.settings, boundary);
        }
    }

    pub(super) fn install_singleton(&mut self, epoch: Epoch, queue: &mut ReplicationQueueManager) {
        debug_assert!(self.current.is_none());
        queue.snapshot_configuration();
        self.current = Some(Configuration {
            epoch,
            replicas: Vec::new(),
            write_quorum: 1,
            local_member: true,
        });
    }

    pub(super) fn validate_replica(&self, replica: &Replica) -> Result<Endpoint> {
        let endpoint: Endpoint = replica.address.parse()?;
        if endpoint.actor.partition != self.local.partition
            || endpoint.actor.replica != replica.replica_id
            || endpoint.actor == self.local
        {
            return Err(Error::InvalidInput("replica endpoint identity mismatch"));
        }
        if self.tombstones.iter().any(|(actor, version)| {
            *actor == endpoint.actor
                || actor.replica == endpoint.actor.replica && *version >= replica.incarnation
        }) {
            return Err(Error::InvalidInput("removed replica incarnation"));
        }
        if let Some(old) = self.sessions.get(&replica.replica_id) {
            if replica.incarnation < old.native_version {
                return Err(Error::InvalidInput("stale native replica incarnation"));
            }
            if old.endpoint.actor == endpoint.actor && old.native_version != replica.incarnation {
                return Err(Error::InvalidInput(
                    "native incarnation reused replication actor",
                ));
            }
        }
        Ok(endpoint)
    }

    fn validate_epochs(&self, epoch: Epoch, change: &ConfigurationChange) -> Result<()> {
        let current = &change.current;
        let current_epoch = current.epoch.primary();
        // RAP PreWriteRevoke may install a future CC before UpdateEpoch.
        let prewrite = current_epoch > epoch
            && change.native_prewrite.is_some_and(|proof| {
                proof.current == current_epoch
                    && change
                        .previous
                        .as_ref()
                        .filter(|pc| pc.write_quorum != 0)
                        .is_none_or(|pc| proof.previous == pc.epoch.primary())
            });
        if current.epoch.data_loss_number < 0
            || current.epoch.configuration_number < 0
            || (current_epoch != epoch && !prewrite)
            || self
                .current
                .as_ref()
                .is_some_and(|old| current_epoch < old.epoch.primary())
        {
            return Err(Error::InvalidInput("configuration epoch"));
        }
        if let Some(pc) = &change.previous {
            let absent = pc.write_quorum == 0 && pc.epoch == Epoch::INVALID;
            if !absent
                && (pc.epoch.data_loss_number < 0
                    || pc.epoch.configuration_number < 0
                    || pc.epoch.primary() > current_epoch
                    || (pc.write_quorum != 0 && pc.epoch.primary() == Epoch::INVALID))
            {
                return Err(Error::InvalidInput("previous configuration epoch"));
            }
        }
        Ok(())
    }

    fn membership<'a>(&self, change: &'a ConfigurationChange) -> Result<Membership<'a>> {
        let mut members = Membership::default();
        self.collect_members(&change.current, true, &mut members)?;
        if let Some(pc) = &change.previous {
            self.collect_members(pc, pc.write_quorum != 0, &mut members)?;
        }
        Ok(members)
    }

    fn collect_members<'a>(
        &self,
        configuration: &'a Configuration,
        active: bool,
        members: &mut Membership<'a>,
    ) -> Result<()> {
        if configuration.replicas.len() > self.settings.connections
            || configuration.write_quorum > 65
        {
            return Err(Error::InvalidInput("configuration role, epoch or limit"));
        }
        let mut ids = HashSet::new();
        for replica in &configuration.replicas {
            let id = replica.replica_id;
            if id == self.local.replica || !ids.insert(id) {
                return Err(Error::InvalidInput(
                    "duplicate/local remote configuration member",
                ));
            }
            if active {
                members.selected.insert(id);
            }
            if replica.address.is_empty() {
                if replica.up && replica.ready {
                    return Err(Error::InvalidInput(
                        "ready member lacks replication endpoint",
                    ));
                }
                continue;
            }
            let endpoint = self.validate_replica(replica)?;
            if !active || !replica.up || !replica.ready {
                continue;
            }
            if let Some((old, address)) = members.desired.get(&id) {
                if old.incarnation != replica.incarnation || address.actor != endpoint.actor {
                    return Err(Error::InvalidInput("current/previous incarnation conflict"));
                }
                // Native creates a shared session from CC, not PC's older prefix.
                continue;
            }
            members.desired.insert(id, (replica, endpoint));
        }
        Ok(())
    }

    pub(super) fn configure(
        &mut self,
        epoch: Epoch,
        change: ConfigurationChange,
        queue: &mut ReplicationQueueManager,
        transport: &PeerTransport,
    ) -> Result<()> {
        self.validate_epochs(epoch, &change)?;
        let Membership { selected, desired } = self.membership(&change)?;

        let mut retiring = Vec::new();
        let mut retained = 0;
        for (&id, peer) in &mut self.sessions {
            let replacing = match desired.get(&id) {
                Some((_, endpoint)) if peer.matches(endpoint) => continue,
                Some(_) => true,
                None if !peer.adopted || selected.contains(&id) => {
                    retained += 1;
                    continue;
                }
                None => false,
            };
            if let Some(build) = peer
                .build
                .as_mut()
                .filter(|b| b.job || !b.disposal.is_complete())
            {
                if replacing {
                    return Err(Error::ResourceLimit(
                        "old incarnation enumeration requires cleanup",
                    ));
                }
                // Cancellation isn't disposal. A retry can retire this session
                // only after the provider callback and its captures have joined.
                build.cancellation.cancel();
                peer.cleanup_required = true;
                return Err(Error::ResourceLimit(
                    "retired configuration enumeration requires disposal",
                ));
            }
            retiring.push(peer.endpoint.actor);
        }
        if retained + desired.len() > self.settings.connections {
            return Err(Error::ResourceLimit("peer sessions"));
        }
        transport.update_peers(&retiring, desired.values().map(|(_, endpoint)| endpoint))?;
        for actor in retiring {
            self.retire(actor.replica);
        }
        for peer in self.sessions.values_mut() {
            peer.configured = false;
        }
        for (id, (replica, endpoint)) in desired {
            if !self.sessions.contains_key(&id) {
                // Only an entered runtime invocation can supply an initial vote.
                let prefix = change.issued.then_some(replica.progress.last.max(0));
                self.insert(
                    endpoint.clone(),
                    replica.incarnation,
                    queue.progress().completed,
                    prefix,
                );
            }
            self.sessions.get_mut(&id).unwrap().adopt(endpoint);
        }
        queue.snapshot_configuration();
        self.current = Some(change.current);
        self.previous = change.previous.filter(|pc| pc.write_quorum != 0);
        Ok(())
    }

    fn insert(&mut self, endpoint: Endpoint, version: i64, completed: i64, prefix: Option<i64>) {
        self.generation += 1;
        self.sessions.insert(
            endpoint.actor.replica,
            ReplicationSession::new(
                &self.settings,
                endpoint,
                version,
                self.generation,
                completed,
                prefix,
            ),
        );
    }

    pub(super) fn validate_build(&self, replica: &Replica) -> Result<Endpoint> {
        let endpoint = self.validate_replica(replica)?;
        let existing = self.sessions.get(&replica.replica_id);
        if existing.is_some_and(|peer| peer.build.is_some() || peer.cleanup_required) {
            return Err(Error::InvalidInput("previous build requires cleanup"));
        }
        if self
            .sessions()
            .filter(|peer| peer.build.as_ref().is_some_and(|build| build.holds_slot()))
            .count()
            >= self.settings.copies
        {
            return Err(Error::ResourceLimit("copy enumerations"));
        }
        if existing.is_none() && self.sessions.len() >= self.settings.connections {
            return Err(Error::ResourceLimit("peer sessions"));
        }
        Ok(endpoint)
    }

    pub(super) fn add_idle(
        &mut self,
        endpoint: Endpoint,
        version: i64,
        transport: &PeerTransport,
    ) -> Result<()> {
        let id = endpoint.actor.replica;
        let retiring = self
            .sessions
            .get(&id)
            .filter(|peer| !peer.matches(&endpoint))
            .map(|peer| peer.endpoint.actor);
        transport.update_peers(retiring.as_slice(), [&endpoint])?;
        if retiring.is_some() {
            self.retire(id);
        }
        if !self.sessions.contains_key(&id) {
            self.insert(endpoint, version, 0, None);
        }
        Ok(())
    }

    pub(super) fn remove(
        &mut self,
        replica: &Replica,
        reason: Removal,
        transport: &PeerTransport,
    ) -> Result<RemovalStatus> {
        let endpoint: Endpoint = replica.address.parse()?;
        let id = replica.replica_id;
        if endpoint.actor.partition != self.local.partition || endpoint.actor.replica != id {
            return Err(Error::InvalidInput("remove identity mismatch"));
        }
        let key = (endpoint.actor, replica.incarnation);
        if reason == Removal::Idle && self.tombstones.contains(&key) {
            return Ok(RemovalStatus::Complete);
        }
        if let Some(peer) = self.sessions.get(&id) {
            if peer.endpoint.actor != endpoint.actor || peer.native_version != replica.incarnation {
                return Err(Error::InvalidInput("stale remove incarnation"));
            }
            // A delayed RemoveIdle no longer owns an adopted session.
            if peer.adopted && !peer.cleanup_required {
                return Ok(RemovalStatus::Complete);
            }
        }
        if reason == Removal::Idle && self.tombstones.len() >= self.settings.queue_operations {
            return Err(Error::ResourceLimit("replica removal tombstones"));
        }
        if let Some(peer) = self.sessions.get_mut(&id) {
            if let Some(build) = peer.build.as_mut() {
                build.cancellation.cancel();
                if build.job || !build.disposal.is_complete() {
                    peer.cleanup_required = true;
                    return Ok(RemovalStatus::WaitingForDisposal);
                }
            }
            transport.unregister_peer(&endpoint.actor)?;
            self.retire(id);
        }
        if reason == Removal::Idle {
            self.tombstones.insert(key);
        }
        Ok(RemovalStatus::Complete)
    }

    fn retire(&mut self, id: i64) {
        if let Some(mut build) = self.sessions.remove(&id).and_then(|peer| peer.build) {
            build.cancellation.cancel();
            if let Some(reply) = build.reply.take() {
                let _ = reply.send(Err(Error::Closed));
            }
        }
    }

    pub(super) fn retire_all(&mut self, transport: &PeerTransport) -> Result<()> {
        let actors: Vec<_> = self.sessions().map(|peer| peer.endpoint.actor).collect();
        transport.update_peers(&actors, [])?;
        for actor in actors {
            self.retire(actor.replica);
        }
        self.clear_configuration();
        Ok(())
    }

    pub(super) fn write_configured(&self, epoch: Epoch) -> bool {
        self.current
            .as_ref()
            .is_some_and(|cc| cc.local_member && cc.write_quorum > 0 && cc.epoch.primary() == epoch)
    }

    fn progress(
        &self,
        config: &Configuration,
        latest: i64,
        previous: bool,
    ) -> Option<ConfigurationProgress> {
        configuration_progress(config, latest, previous, |id| {
            self.sessions
                .get(&id)
                .filter(|peer| !peer.cleanup_required)
                .map(|peer| PeerProgress {
                    received: peer.received(),
                    applied: peer.voting_applied(),
                })
        })
    }

    fn joint_progress(&self, latest: i64) -> Option<(i64, i64)> {
        let cc = self.progress(self.current.as_ref()?, latest, false)?;
        let mut quorum = cc.quorum;
        let mut release = cc.all_received;
        if let Some(pc) = &self.previous {
            let previous = self.progress(pc, latest, true)?;
            quorum = quorum.min(previous.quorum);
            release = release.min(previous.all_received);
        }
        Some((quorum, release))
    }

    pub(super) fn has_quorum(&self, latest: i64) -> bool {
        self.joint_progress(latest).is_some()
    }

    pub(super) fn update_progress(
        &self,
        queue: &mut ReplicationQueueManager,
    ) -> Result<Option<QueueUpdate>> {
        let Some((quorum, release)) = self.joint_progress(queue.progress().assigned) else {
            return Ok(None);
        };
        let release = self
            .sessions()
            .filter_map(ReplicationSession::idle_progress)
            .fold(release, i64::min);
        queue.update(quorum, release).map(Some)
    }

    pub(super) fn catch_up(&self, queue: &ReplicationQueueManager) -> CatchUpProgress {
        let Some(cc) = &self.current else {
            return CatchUpProgress::default();
        };
        let latest = queue.progress().assigned;
        let Some(progress) = self.progress(cc, latest, false) else {
            return CatchUpProgress::default();
        };
        // WRITE follows the configuration fence plus required CC members.
        // ALL follows the live CC tail, independent of PC write commitment.
        let write = progress.quorum >= queue.catch_up_target()
            && cc
                .replicas
                .iter()
                .filter(|replica| replica.must_catch_up)
                .all(|replica| {
                    replica.up
                        && replica.ready
                        && self.sessions.get(&replica.replica_id).is_some_and(|peer| {
                            peer.configured
                                && !peer.cleanup_required
                                && peer.voting_applied() >= progress.quorum
                        })
                });
        CatchUpProgress {
            write,
            all: progress.all_applied >= latest,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hosting::Progress;
    use uuid::Uuid;

    #[test]
    fn joint_membership_uses_current_prefix_and_rejects_conflicting_incarnations() {
        let local = Actor {
            partition: Uuid::new_v4(),
            replica: 1,
            incarnation: Uuid::new_v4(),
        };
        let manager = ReplicaManager::new(local, Settings::default());
        let endpoint = Endpoint {
            actor: Actor {
                replica: 2,
                incarnation: Uuid::new_v4(),
                ..local
            },
            address: "127.0.0.1:1234".into(),
            transport_id: None,
        };
        let config = |last| Configuration {
            epoch: Epoch::ZERO,
            replicas: vec![Replica {
                replica_id: 2,
                incarnation: 1,
                up: true,
                ready: true,
                address: endpoint.to_string(),
                progress: Progress { first: 1, last },
                must_catch_up: false,
            }],
            write_quorum: 2,
            local_member: true,
        };
        for previous in [12, 25] {
            let mut change = ConfigurationChange {
                current: config(20),
                previous: Some(config(previous)),
                native_prewrite: None,
                issued: true,
            };
            let members = manager.membership(&change).unwrap();
            assert_eq!(members.desired.len(), 1);
            assert_eq!(members.desired[&2].0.progress.last, 20);
            change.previous.as_mut().unwrap().replicas[0].incarnation += 1;
            assert!(matches!(
                manager.membership(&change),
                Err(Error::InvalidInput("current/previous incarnation conflict"))
            ));
        }
    }
}
