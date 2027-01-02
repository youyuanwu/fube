//! Shared capability admission and native FM/peer dispatch for an owned Node.
use super::{err, wire, Result, SemanticAck};
use crate::local::{Error, FmWork, Node};
use fube_hosting::local::Profile as HostProfile;
use fube_ra::{entity as ra, protocol::*};
use furpc::Message;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Profile {
    Stateless,
    StatefulSingleton,
    StatefulPeerIdle,
    StatefulThree,
    Stateful { target: i32, minimum: i32 },
}

impl Profile {
    pub fn stateful(self) -> bool {
        self != Self::Stateless
    }

    pub fn peer_replicas(self) -> bool {
        matches!(self, Self::StatefulPeerIdle | Self::StatefulThree)
            || matches!(self, Self::Stateful { target, .. } if target > 1)
    }

    pub fn configured_sizes(self) -> Option<(i32, i32)> {
        match self {
            Self::Stateful { target, minimum } => Some((target, minimum)),
            _ => None,
        }
    }

    pub fn mesh_peers(self) -> bool {
        matches!(self, Self::StatefulThree | Self::Stateful { .. })
    }

    pub fn validate(self) -> Result<()> {
        if self.configured_sizes().is_some_and(|(target, minimum)| {
            minimum < 1 || target < minimum || target as usize > ra::MAX_CONFIGURATION_REPLICAS
        }) {
            return Err("stateful sizes require 1 <= minimum <= target <= 64".into());
        }
        Ok(())
    }

    pub fn node_count(self) -> usize {
        match self {
            Self::Stateful { target, .. } => target as usize,
            Self::StatefulThree => 3,
            _ => 2,
        }
    }

    pub fn validate_node_pool(self, count: usize) -> Result<()> {
        self.validate()?;
        let valid = if self.configured_sizes().is_some() {
            (self.node_count()..=ra::MAX_CONFIGURATION_REPLICAS).contains(&count)
        } else {
            count == self.node_count()
        };
        if !valid {
            return Err("Node pool must cover target and contain at most 64 known Nodes".into());
        }
        Ok(())
    }

    pub fn check_service_sizes(self, unit: &FailoverUnit, service: &Service) -> Result<()> {
        if self.configured_sizes().is_some_and(|(target, minimum)| {
            unit.target != target
                || unit.minimum != minimum
                || service.target != target
                || service.minimum != minimum
        }) {
            return Err("replica-set settings are immutable for this service".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    pub node: NodeInstance,
    pub replica: i64,
    pub incarnation: i64,
}

impl Placement {
    pub(super) fn matches(&self, replica: &Replica) -> bool {
        self.node == replica.node
            && self.replica == replica.id
            && self.incarnation == replica.instance
    }
}

pub enum Admission {
    /// Keep the original incoming frame until admission can retry.
    /// Correlated replies progress independently of this bounded domain inbox.
    Retained,
    Submitted(Option<(u64, SemanticAck)>),
}

impl Admission {
    fn from_submission(submission: Option<(u64, Option<SemanticAck>)>) -> Self {
        match submission {
            None => Self::Retained,
            Some((id, ack)) => Self::Submitted(ack.map(|ack| (id, ack))),
        }
    }
}

pub(super) enum Update {
    Retained,
    Reject(GenerationNumber),
    Accepted,
}

pub struct Ingress {
    profile: Profile,
    coordinating: bool,
    pub(super) partition: PartitionId,
    pub(super) fm: NodeInstance,
    pub(super) local: Placement,
    pub(super) peers: Vec<Placement>,
}

impl Ingress {
    pub(super) fn replacement(&self, previous: &NodeInstance, next: Placement) -> Result<Self> {
        let mut peers = self.peers.clone();
        let slot = peers
            .iter_mut()
            .find(|p| &p.node == previous)
            .ok_or("unknown predecessor")?;
        if next.replica <= slot.replica || next.incarnation <= slot.incarnation {
            return Err("replacement must advance the replica lifetime".into());
        }
        *slot = next;
        Self::new(
            self.profile,
            self.coordinating,
            self.partition.clone(),
            self.fm.clone(),
            self.local.clone(),
            peers,
        )
    }

    pub fn new(
        profile: Profile,
        coordinating: bool,
        partition: PartitionId,
        fm: NodeInstance,
        local: Placement,
        peers: Vec<Placement>,
    ) -> Result<Self> {
        profile.validate()?;
        let valid_peers = if profile.configured_sizes().is_some() {
            profile.validate_node_pool(peers.len() + 1).is_ok()
        } else if profile.peer_replicas() {
            peers.len() == profile.node_count() - 1
        } else {
            peers.is_empty()
        };
        if !valid_peers
            || fm.instance == 0
            || std::iter::once(&local)
                .chain(&peers)
                .enumerate()
                .any(|(index, placement)| {
                    placement.node.instance == 0
                        || placement.node.id == fm.id
                        || placement.replica < 0
                        || placement.incarnation <= 0
                        || std::iter::once(&local)
                            .chain(&peers)
                            .take(index)
                            .any(|prior| {
                                prior.node.id == placement.node.id
                                    || prior.replica == placement.replica
                            })
                })
        {
            return Err("invalid original Node control topology".into());
        }

        Ok(Self {
            profile,
            coordinating,
            partition,
            fm,
            local,
            peers,
        })
    }

    fn successor(&self) -> Result<(i64, i64)> {
        if self.profile != Profile::StatefulPeerIdle {
            return Err("replacement outside the original two-node profile is gated".into());
        }
        let peer = self.peers.first().ok_or("missing original peer")?;
        let destination_instance = if self.coordinating {
            peer.incarnation
        } else {
            self.local.incarnation
        };
        let next = self
            .local
            .replica
            .max(peer.replica)
            .max(destination_instance)
            .checked_add(1)
            .ok_or("Idle replica identity exhausted")?;
        Ok((next, next))
    }

    fn description(&self, unit: &FailoverUnit, service: &Service) -> Result<()> {
        if unit.id != self.partition {
            return Err("partition is outside the original Node control topology".into());
        }
        self.profile.check_service_sizes(unit, service)
    }

    fn initial_target(&self, node: &Node, body: &AddInstance, deleting: bool) -> Result<()> {
        self.description(&body.unit, &body.service)?;
        // A restored predecessor tombstone is not the first Add of this launch.
        let initial = node
            .snapshot(body.unit.id.guid.0)
            .committed
            .is_none_or(|state| {
                self.profile == Profile::Stateless
                    && state.phase == ra::Phase::Closed
                    && state.local_deleted
                    && state.open_token == 0
                    && state.body.replica.instance < self.local.incarnation
            });
        if initial
            && (body.replica.node != self.local.node
                || body.replica.id != self.local.replica
                || if deleting {
                    !(0..=self.local.incarnation).contains(&body.replica.instance)
                } else {
                    body.replica.instance != self.local.incarnation
                })
        {
            return Err("initial replica is outside the original Node control topology".into());
        }
        Ok(())
    }

    fn fixed_target(
        &self,
        partition: &PartitionId,
        replica: &Replica,
        placement: &Placement,
        identity: (i64, i64),
    ) -> Result<()> {
        if partition != &self.partition
            || replica.node != placement.node
            || (replica.id, replica.instance) != identity
        {
            return Err(
                "peer body is outside the original fixed partition/replica topology".into(),
            );
        }
        Ok(())
    }

    fn idle_target(
        &self,
        node: &Node,
        partition: &PartitionId,
        replica: &Replica,
        placement: &Placement,
    ) -> Result<()> {
        let original = (placement.replica, placement.incarnation);
        let incoming = (replica.id, replica.instance);
        let expected = if node.activation().profile() == HostProfile::PersistedStatefulQuorum {
            original
        } else if incoming == original
            || (self.profile.mesh_peers() && incoming.0 > original.0 && incoming.1 > original.1)
        {
            // The Node/RA validates the exact current or freshly admitted lifetime.
            incoming
        } else {
            self.successor()?
        };
        self.fixed_target(partition, replica, placement, expected)
    }

    fn activation_members(
        &self,
        profile: HostProfile,
        peer: &Placement,
        members: &[Replica],
    ) -> Result<()> {
        if profile.persisted_replicated()
            && !members
                .iter()
                .any(|r| peer.matches(r) && r.current_role == NativeReplicaRole::Primary)
        {
            return Err("Activate requires the bound persisted Primary".into());
        }
        if profile == HostProfile::PersistedStatefulQuorum
            && (members.len() != 3
                || members
                    .iter()
                    .any(|r| !self.local.matches(r) && !self.peers.iter().any(|p| p.matches(r))))
        {
            return Err("Activate requires the original persisted members".into());
        }
        Ok(())
    }

    /// Original configured-FM fixtures; live sessions use `fm_incoming`.
    pub fn fm(&self, node: &mut Node, message: &Message, stopping: bool) -> Result<Admission> {
        let (action, incoming) = wire::FmIncoming::decode(message)?;
        self.fm_typed(
            node,
            &self.fm,
            message.headers(),
            &action,
            &incoming,
            stopping,
        )
        .map(Admission::from_submission)
    }

    pub fn fm_incoming(
        &self,
        node: &mut Node,
        link: &wire::Link,
        incoming: &wire::Incoming,
        stopping: bool,
    ) -> Result<Admission> {
        let prepared = incoming.prepared_on(link)?;
        if matches!(prepared.call, wire::OneWayCall::ServiceBusy(_)) {
            incoming.process_ra_operation(
                link,
                node.executor(),
                &FabricVersionInstance::default(),
            )?;
            return Ok(Admission::Submitted(None));
        }
        self.submit_fm(node, link, incoming, stopping)
            .map(Admission::from_submission)
    }

    pub(super) fn submit_fm(
        &self,
        node: &mut Node,
        link: &wire::Link,
        incoming: &wire::Incoming,
        stopping: bool,
    ) -> Result<Option<(u64, Option<SemanticAck>)>> {
        let prepared = incoming.prepared_on(link)?;
        let wire::OneWayCall::Fm(call) = &prepared.call else {
            return Err("original typed invocation is not FM control".into());
        };
        self.fm_typed(
            node,
            link.remote(),
            &prepared.headers,
            &prepared.action,
            call,
            stopping,
        )
    }

    fn fm_typed(
        &self,
        node: &mut Node,
        source: &NodeInstance,
        headers: &furpc::Headers,
        action: &str,
        incoming: &wire::FmIncoming,
        stopping: bool,
    ) -> Result<Option<(u64, Option<SemanticAck>)>> {
        let (generation, duplicate) = wire::fm_generation(headers)?;
        if duplicate {
            return Err("duplicate FM generation header".into());
        }
        node.admit_fm(source, &generation).map_err(err)?;
        if stopping
            && !matches!(
                incoming,
                wire::FmIncoming::DeleteReplica(_)
                    | wire::FmIncoming::RemoveInstance(_)
                    | wire::FmIncoming::ReplicaUpReply(_)
                    | wire::FmIncoming::ServiceTypeNotificationReply(_)
                    | wire::FmIncoming::ServiceTypeEnabledReply(_)
                    | wire::FmIncoming::ServiceTypeDisabledReply(_)
                    | wire::FmIncoming::ReplicaEndpointUpdatedReply(_)
            )
        {
            return Err("new lifecycle intent is not admitted during shutdown".into());
        }
        let mut acknowledgement = None;
        let result = match incoming.clone() {
            wire::FmIncoming::ServiceTypeEnabledReply(payload)
            | wire::FmIncoming::ServiceTypeDisabledReply(payload) => {
                let (body, generation) = payload.into_parts()?;
                node.fm_work(FmWork::TypeStatusReply(
                    matches!(incoming, wire::FmIncoming::ServiceTypeEnabledReply(_)),
                    body,
                    source.clone(),
                    generation,
                ))
            }
            wire::FmIncoming::NodeActivateRequest(payload) => {
                let (body, generation) = payload.into_parts()?;
                node.fm_work(FmWork::NodeActivate(body, source.clone(), generation))
            }
            wire::FmIncoming::NodeDeactivateRequest(payload) => {
                let (body, generation) = payload.into_parts()?;
                node.fm_work(FmWork::NodeDeactivate(body, source.clone(), generation))
            }
            wire::FmIncoming::NodeUpdateServiceRequest(payload) => {
                let (body, generation) = payload.into_parts()?;
                node.fm_work(FmWork::NodeUpdateService(
                    Box::new(body),
                    source.clone(),
                    generation,
                ))
            }
            wire::FmIncoming::AddInstance(payload) => {
                let (body, generation) = payload.into_parts()?;
                self.initial_target(node, &body, false)?;
                node.add_from_fm(body, source, &generation)
            }
            wire::FmIncoming::AddPrimary(payload) => {
                let (body, generation) = payload.into_parts()?;
                self.initial_target(node, &body, false)?;
                node.add_primary_from_fm(body, source, &generation)
            }
            wire::FmIncoming::DoReconfiguration(payload) => {
                if !self.profile.peer_replicas()
                    && !(self.profile == Profile::StatefulSingleton
                        && self.coordinating
                        && node.activation().profile()
                            == fube_hosting::local::Profile::PersistedStatefulPrimaryLifecycle)
                {
                    return Err("DoReconfiguration requires a replicated stateful profile".into());
                }
                let (body, generation) = payload.into_parts()?;
                self.description(&body.configuration.unit, &body.configuration.service)?;
                node.reconfigure_from_fm(body, source, &generation)
            }
            wire::FmIncoming::ReplicaEndpointUpdatedReply(payload) => {
                let (body, generation) = payload.into_parts()?;
                node.endpoint_reply_from_fm(body, source, &generation)
            }
            wire::FmIncoming::AddReplica(payload) | wire::FmIncoming::RemoveReplica(payload) => {
                let (body, generation) = payload.into_parts()?;
                self.description(&body.unit, &body.service)?;
                let peer = self
                    .peers
                    .iter()
                    .find(|peer| peer.node == body.replica.node)
                    .filter(|_| self.coordinating || self.profile.mesh_peers())
                    .ok_or("replica control requires the original coordinating Primary")?;
                self.idle_target(node, &body.unit.id, &body.replica, peer)?;
                if matches!(incoming, wire::FmIncoming::RemoveReplica(_)) {
                    node.remove_replica_from_fm(body, source, &generation)
                } else {
                    node.add_replica_from_fm(body, source, &generation)
                }
            }
            wire::FmIncoming::RemoveInstance(payload) => {
                let (body, generation) = payload.into_parts()?;
                self.description(&body.replica.0.unit, &body.replica.0.service)?;
                node.fm_work(FmWork::Remove(Box::new(body), source.clone(), generation))
            }
            wire::FmIncoming::DeleteReplica(payload) => {
                let (body, generation) = payload.into_parts()?;
                self.initial_target(node, &body.replica.0, true)?;
                if self.profile == Profile::StatefulPeerIdle && !self.coordinating {
                    let incoming = &body.replica.0;
                    let (id, expected_instance) = if incoming.replica.id == self.local.replica {
                        (self.local.replica, self.local.incarnation)
                    } else {
                        self.successor()?
                    };
                    let instance = if incoming.replica.instance < expected_instance
                        && node
                            .snapshot(incoming.unit.id.guid.0)
                            .committed
                            .is_some_and(|state| state.peer_creation.is_some())
                    {
                        incoming.replica.instance
                    } else {
                        expected_instance
                    };
                    self.fixed_target(
                        &incoming.unit.id,
                        &incoming.replica,
                        &self.local,
                        (id, instance),
                    )?;
                }
                node.fm_work(FmWork::DeleteReplica(
                    Box::new(body),
                    source.clone(),
                    generation,
                ))
            }
            wire::FmIncoming::ReplicaUpReply(payload) => {
                let (body, generation) = payload.into_parts()?;
                acknowledgement = Some(SemanticAck::Report(body.clone()));
                node.fm_work(FmWork::ReplicaUpReply(body, source.clone(), generation))
            }
            wire::FmIncoming::ServiceTypeNotificationReply(payload) => {
                let (body, generation) = payload.into_parts()?;
                acknowledgement = Some(SemanticAck::Notification(body.clone()));
                node.fm_work(FmWork::ServiceTypeReply(body, source.clone(), generation))
            }
            wire::FmIncoming::Unsupported => {
                return Err(format!("unsupported FM command: {action}"))
            }
        };
        match result {
            Ok(id) => Ok(Some((id, acknowledgement))),
            Err(Error::Capacity) => Ok(None),
            Err(error) => Err(format!("{action}: {}", err(error))),
        }
    }

    /// Codec-backed message fixtures/composition; live sessions use `peer_incoming`.
    pub fn peer(
        &self,
        node: &mut Node,
        source: &NodeInstance,
        message: &Message,
        stopping: bool,
    ) -> Result<Option<u64>> {
        let (action, incoming) = wire::PeerIncoming::decode(message)?;
        self.peer_typed(node, source, &action, &incoming, stopping)
    }

    pub fn peer_incoming(
        &self,
        node: &mut Node,
        source: &NodeInstance,
        incoming: &wire::Incoming,
        stopping: bool,
    ) -> Result<Option<u64>> {
        let prepared = incoming.prepared()?;
        let wire::OneWayCall::Peer(call) = &prepared.call else {
            return Err("original typed invocation is not peer control".into());
        };
        self.peer_typed(node, source, &prepared.action, call, stopping)
    }

    fn peer_typed(
        &self,
        node: &mut Node,
        source: &NodeInstance,
        action: &str,
        incoming: &wire::PeerIncoming,
        stopping: bool,
    ) -> Result<Option<u64>> {
        let peer = self
            .peers
            .iter()
            .find(|peer| &peer.node == source)
            .ok_or("unbound peer ingress")?;
        if stopping
            && !matches!(
                incoming,
                wire::PeerIncoming::CreateReplicaReply(_)
                    | wire::PeerIncoming::GetLsnReply(_)
                    | wire::PeerIncoming::DeactivateReply(_)
                    | wire::PeerIncoming::ActivateReply(_)
            )
        {
            return Err("new peer lifecycle intent is not admitted during shutdown".into());
        }
        let result = match incoming.clone() {
            wire::PeerIncoming::DoReconfiguration(payload) if self.profile.peer_replicas() => {
                let (body, generation) = payload.into_parts()?;
                self.description(&body.configuration.unit, &body.configuration.service)?;
                node.continue_swap_from_peer(body, source, &generation)
            }
            wire::PeerIncoming::GetLsn(payload) if self.profile.peer_replicas() => {
                let (body, generation) = payload.into_parts()?;
                self.description(&body.unit, &body.service)?;
                if body.replica.node != self.local.node {
                    return Err("GetLSN target is not this node incarnation".into());
                }
                node.get_lsn_from_peer(body, source, &generation)
            }
            wire::PeerIncoming::GetLsnReply(payload) => {
                let (body, generation) = payload.into_parts()?;
                node.get_lsn_reply_from_peer(body, source, &generation)
            }
            wire::PeerIncoming::Deactivate(payload)
                if !self.coordinating || self.profile.mesh_peers() =>
            {
                let (body, generation) = payload.into_parts()?;
                self.description(&body.configuration.unit, &body.configuration.service)?;
                node.deactivate_replica_from_peer(body, source, &generation)
            }
            wire::PeerIncoming::DeactivateReply(payload)
                if self.coordinating || self.profile.mesh_peers() =>
            {
                let (body, generation) = payload.into_parts()?;
                self.idle_target(node, &body.unit.id, &body.replica, peer)?;
                node.deactivate_reply_from_peer(body, source, &generation)
            }
            wire::PeerIncoming::Activate(payload) => {
                let (body, generation) = payload.into_parts()?;
                self.description(&body.configuration.unit, &body.configuration.service)?;
                self.activation_members(
                    node.activation().profile(),
                    peer,
                    &body.configuration.replicas.0,
                )?;
                node.activate_replica_from_peer(body, source, &generation)
            }
            wire::PeerIncoming::ActivateReply(payload) => {
                let (body, generation) = payload.into_parts()?;
                self.idle_target(node, &body.unit.id, &body.replica, peer)?;
                node.activate_reply_from_peer(body, source, &generation)
            }
            wire::PeerIncoming::CreateReplica(payload)
                if !self.coordinating || self.profile.mesh_peers() =>
            {
                let (body, generation) = payload.into_parts()?;
                self.description(&body.replica.0.unit, &body.replica.0.service)?;
                self.idle_target(
                    node,
                    &body.replica.0.unit.id,
                    &body.replica.0.replica,
                    &self.local,
                )?;
                node.create_replica_from_peer(body, source, &generation)
            }
            wire::PeerIncoming::CreateReplicaReply(payload)
                if self.coordinating || self.profile.mesh_peers() =>
            {
                let (body, generation) = payload.into_parts()?;
                self.idle_target(node, &body.unit.id, &body.replica, peer)?;
                node.create_replica_reply_from_peer(body, source, &generation)
            }
            _ => {
                return Err(format!(
                    "unsupported peer action for original placement: {action}"
                ))
            }
        };
        match result {
            Ok(id) => Ok(Some(id)),
            Err(Error::Capacity) => Ok(None),
            Err(Error::Busy) if matches!(incoming, wire::PeerIncoming::CreateReplica(_)) => {
                Ok(None)
            }
            Err(error) => Err(format!("{action}: {}", err(error))),
        }
    }

    pub(super) fn generation_update(
        executor: &ra::Executor,
        link: &wire::Link,
        incoming: &mut wire::Incoming,
    ) -> Result<Update> {
        let wire::OneWayCall::GenerationUpdate(payload) = &incoming.prepared_on(link)?.call else {
            return Err("original typed invocation is not GenerationUpdate".into());
        };
        let (body, header) = wire::generation_parts(payload.clone(), link.manager_owner()?)?;
        let outcome = if let Some((lifetime, check)) = &incoming.fm_check {
            if !lifetime.belongs_to(executor) {
                return Err("FM epoch check belongs to a different executor".into());
            }
            let Some(result) = check.try_result() else {
                return Ok(Update::Retained);
            };
            incoming.fm_check = None;
            result
        } else {
            executor.process_generation_update(link.remote(), &body, &header)
        };
        match outcome {
            Ok(ra::GenerationUpdateOutcome::CheckingFmReplica(check)) => {
                incoming.fm_check = Some((executor.consumer_lifetime(), check));
                return Ok(Update::Retained);
            }
            Err(ra::Failure::Capacity) => return Ok(Update::Retained),
            Err(error) => return Err(err(error)),
            Ok(ra::GenerationUpdateOutcome::Rejected(proposed)) => {
                return Ok(Update::Reject(proposed))
            }
            Ok(ra::GenerationUpdateOutcome::UploadRequired) => link.advance_generation(&header),
            Ok(_) => {}
        }
        Ok(Update::Accepted)
    }

    pub async fn generation(
        &self,
        node: &Node,
        link: &wire::Link,
        incoming: &mut wire::Incoming,
    ) -> Result<Option<Admission>> {
        Self::generation_ra(node.executor(), link, incoming).await
    }

    /// Drive generation negotiation on the executor that owns this manager session.
    /// A retained update must be polled again on its original link.
    pub async fn generation_ra(
        executor: &ra::Executor,
        link: &wire::Link,
        incoming: &mut wire::Incoming,
    ) -> Result<Option<Admission>> {
        link.ra_owner(executor)?;
        if incoming.bootstrap_method() == Some(wire::BootstrapMethod::GenerationProposal) {
            incoming
                .reply
                .take()
                .ok_or("GenerationProposal missing consuming request context")?
                .generation_proposal(link, |header| {
                    executor
                        .process_generation_proposal(link.remote(), &header)
                        .map_err(err)
                })
                .await?;
        } else if incoming.is_generation_update() {
            match Self::generation_update(executor, link, incoming)? {
                Update::Retained => return Ok(Some(Admission::Retained)),
                Update::Reject(proposed) => {
                    let mut client = wire::FmClient::new(link)?;
                    client.generation_update_reject(&proposed).await?;
                }
                Update::Accepted => {}
            }
        } else {
            return Ok(None);
        }
        Ok(Some(Admission::Submitted(None)))
    }
}
