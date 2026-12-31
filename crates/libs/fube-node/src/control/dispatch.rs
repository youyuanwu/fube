//! Logical RA actions, independent of transport links and delivery attempts.

mod core;
mod eligibility;

pub(super) use core::{Core, Head, Reservation};
pub use core::{Escrow, SemanticAck};
use fube_ra::{entity as ra, protocol::*};
use std::collections::VecDeque;

pub use fube_ra::protocol::Owner as ManagerId;

/// Position in one Node's handoff stream, not a wire ID or replay token.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ActionId(pub(crate) u128);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Destination {
    Manager(ManagerId),
    Peer(NodeInstance),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActionScope {
    Node,
    Entity {
        partition: PartitionId,
        epoch: Option<Epoch>,
    },
    Batch,
}

impl ActionScope {
    fn unit(unit: &FailoverUnit) -> Self {
        Self::Entity {
            partition: unit.id.clone(),
            epoch: Some(unit.current),
        }
    }

    pub(crate) fn load(body: &ReportLoad) -> Self {
        let reports = &body.reports.0;
        match reports.first() {
            Some(first)
                if body.legacy.0.is_empty()
                    && reports.iter().all(|r| r.partition == first.partition) =>
            {
                Self::Entity {
                    partition: PartitionId {
                        guid: first.partition,
                    },
                    epoch: None,
                }
            }
            _ => Self::Batch,
        }
    }

    pub(crate) fn replica_up(body: &ReplicaUp) -> Self {
        match (body.replicas.0.as_slice(), body.dropped.0.as_slice()) {
            ([info], []) | ([], [info]) => Self::unit(&info.unit),
            _ => Self::Batch,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActionKind {
    NodeActivateReply,
    NodeDeactivateReply,
    NodeUpdateServiceReply,
    AddInstanceReply,
    AddPrimaryReply,
    AddReplicaReply,
    RemoveReplicaReply,
    RemoveInstanceReply,
    DeleteReplicaReply,
    ChangeConfiguration,
    DataLossReport,
    DoReconfigurationReply,
    ReplicaEndpointUpdated,
    ReplicaUp,
    ServiceTypeEnabled,
    ServiceTypeDisabled,
    ServiceTypeNotification,
    ReportLoad,
    CreateReplica,
    CreateReplicaReply,
    Activate,
    ActivateReply,
    Deactivate,
    DeactivateReply,
    DoReconfiguration,
    GetLsn,
    GetLsnReply,
}

/// Read-only description of retained work. Visibility does not imply eligibility.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingAction {
    pub id: ActionId,
    pub operation: u64,
    pub destination: Destination,
    pub kind: ActionKind,
    pub scope: ActionScope,
}

fn peer_action(effect: &ra::Effect) -> Option<(&NodeInstance, ActionKind, &FailoverUnit)> {
    use ra::Effect as E;
    use ActionKind as K;

    Some(match effect {
        E::PeerCreateReplica { target, body } => (target, K::CreateReplica, &body.replica.0.unit),
        E::PeerCreateReplicaReply { target, body } => (target, K::CreateReplicaReply, &body.unit),
        E::PeerActivate { target, body } => (target, K::Activate, &body.configuration.unit),
        E::PeerActivateReply { target, body } => (target, K::ActivateReply, &body.unit),
        E::PeerDeactivate { target, body } => (target, K::Deactivate, &body.configuration.unit),
        E::PeerDeactivateReply { target, body } => (target, K::DeactivateReply, &body.unit),
        E::PeerContinueSwap { target, body } => {
            (target, K::DoReconfiguration, &body.configuration.unit)
        }
        E::PeerGetLsn { target, body } => (target, K::GetLsn, &body.unit),
        E::PeerGetLsnReply { target, body } => (target, K::GetLsnReply, &body.replica.unit),
        _ => return None,
    })
}

pub fn peer_target(effect: &ra::Effect) -> Option<&NodeInstance> {
    peer_action(effect).map(|(target, _, _)| target)
}

impl PendingAction {
    pub(super) fn describe(id: ActionId, dispatch: &ra::Dispatched) -> Option<Self> {
        use ra::Effect as E;
        use ActionKind as K;
        use ActionScope::Node;

        let unit = ActionScope::unit;
        let mut destination = Destination::Manager(ManagerId::Fm);
        let (kind, scope) = match &dispatch.effect {
            E::NodeActivateReply(_) => (K::NodeActivateReply, Node),
            E::NodeDeactivateReply(_) => (K::NodeDeactivateReply, Node),
            E::NodeUpdateServiceReply(_) => (K::NodeUpdateServiceReply, Node),
            E::Reply(body) => (K::AddInstanceReply, unit(&body.unit)),
            E::PrimaryReply(body) => (K::AddPrimaryReply, unit(&body.unit)),
            E::AddReplicaReply(body) => (K::AddReplicaReply, unit(&body.unit)),
            E::RemoveReplicaReply(body) => (K::RemoveReplicaReply, unit(&body.unit)),
            E::RemoveReply(body) => (K::RemoveInstanceReply, unit(&body.unit)),
            E::DeleteReplicaReply(body) => (K::DeleteReplicaReply, unit(&body.unit)),
            E::ChangeConfiguration(body) => (K::ChangeConfiguration, unit(&body.unit)),
            E::DataLossReport(body) => (K::DataLossReport, unit(&body.unit)),
            E::DoReconfigurationReply(body) => (K::DoReconfigurationReply, unit(&body.unit)),
            E::ReplicaEndpointUpdated(body) => (K::ReplicaEndpointUpdated, unit(&body.unit)),
            E::ServiceTypeStatus { enabled, .. } => (
                if *enabled {
                    K::ServiceTypeEnabled
                } else {
                    K::ServiceTypeDisabled
                },
                Node,
            ),
            E::ServiceTypeWorkCaptured { body: Some(_), .. } => (K::ServiceTypeNotification, Node),
            E::ReportLoad(body) => (K::ReportLoad, ActionScope::load(body)),
            E::ReplicaUp(body) => {
                if body.from_fmm {
                    destination = Destination::Manager(ManagerId::Fmm);
                }
                (K::ReplicaUp, ActionScope::replica_up(body))
            }
            _ => {
                let (peer, kind, body) = peer_action(&dispatch.effect)?;
                destination = Destination::Peer(peer.clone());
                (kind, unit(body))
            }
        };
        Some(Self {
            id,
            operation: dispatch.operation,
            destination,
            kind,
            scope,
        })
    }
}

/// Keep the original payload collection available to existing read-only callers.
#[derive(Default)]
pub(crate) struct Queue {
    payloads: VecDeque<ra::Dispatched>,
    ids: VecDeque<ActionId>,
}

impl Queue {
    fn front_id(&self) -> Option<ActionId> {
        self.ids.front().copied()
    }

    pub(crate) fn push(&mut self, id: ActionId, dispatch: ra::Dispatched) {
        self.payloads.push_back(dispatch);
        self.ids.push_back(id);
        self.payloads.make_contiguous();
    }

    pub(crate) fn as_slice(&self) -> &[ra::Dispatched] {
        let (items, tail) = self.payloads.as_slices();
        debug_assert!(tail.is_empty());
        items
    }

    pub(crate) fn take_up_to(
        &mut self,
        count: usize,
    ) -> impl Iterator<Item = (ActionId, ra::Dispatched)> + '_ {
        let n = count.min(self.len());
        self.ids.drain(..n).zip(self.payloads.drain(..n))
    }

    pub(super) fn pop_front(&mut self) -> Option<ra::Dispatched> {
        self.ids.pop_front();
        self.payloads.pop_front()
    }

    pub(super) fn retain(&mut self, mut keep: impl FnMut(&ra::Dispatched) -> bool) {
        for index in (0..self.payloads.len()).rev() {
            if !keep(&self.payloads[index]) {
                self.payloads.remove(index);
                self.ids.remove(index);
            }
        }
    }

    pub(crate) fn entries(&self) -> impl Iterator<Item = (ActionId, &ra::Dispatched)> {
        self.ids.iter().copied().zip(&self.payloads)
    }

    pub(super) fn pending(&self) -> impl Iterator<Item = PendingAction> + '_ {
        self.entries()
            .filter_map(|(id, dispatch)| PendingAction::describe(id, dispatch))
    }
}

impl std::ops::Deref for Queue {
    type Target = VecDeque<ra::Dispatched>;

    fn deref(&self) -> &Self::Target {
        &self.payloads
    }
}
