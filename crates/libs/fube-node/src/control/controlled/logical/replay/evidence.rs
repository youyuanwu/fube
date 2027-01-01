//! Committed RA state and operation tickets required for logical FM recovery.
use super::*;

enum LostPeer {
    Original,
    RepairIdle,
}

impl LogicalNode {
    pub(super) fn applied_repair_drop(&self, request: &RemoveReplica, command: u64) -> bool {
        let Some(state) = self.inner.snapshot().committed else {
            return false;
        };
        let Some(old) = self
            .inner
            .ingress
            .peers
            .iter()
            .find(|p| p.matches(&request.replica))
        else {
            return false;
        };
        let Some(removal) = self.repair_removal(&state, old) else {
            return false;
        };
        if removal.fm_request.as_deref() != Some(request)
            || self.inner.node.applied_intent != removal.fm_operation.map(|op| (command, op))
        {
            return false;
        }
        let mut replies = self.inner.core.fm_replies();
        match replies.next() {
            None => removal.result != Some(0),
            Some((_, result)) => {
                replies.next().is_none()
                    && removal.rap_operation == Some(result.operation)
                    && matches!(result.effect, ra::Effect::RemoveReplicaReply(_))
                    && self.completed_result(&state, result, Some(old))
            }
        }
    }

    // LFUM reports committed InBuild or InDrop. Neither is a completion.
    pub(in super::super) fn reportable_repair_idle(
        &self,
        state: &ra::EntityState,
        idle: &ra::RemoteIdle,
    ) -> bool {
        let Some(opened) = idle.reply.as_ref().filter(|r| r.error == 0) else {
            return false;
        };
        let Some(peer) = self
            .inner
            .peers
            .iter()
            .find(|p| p.closed() && p.link.remote() == &idle.target)
        else {
            return false;
        };
        let request = &idle.body.replica.0;
        let Some(old) = self
            .inner
            .ingress
            .peers
            .iter()
            .find(|p| p.node == idle.target)
        else {
            return false;
        };
        if !matches!(
            self.phase,
            RoutePhase::Negotiating | RoutePhase::Reconciling
        ) || !state.fm_primary
            || state.body.service.persisted
            || state.body.replica.current_role != NativeReplicaRole::Primary
            || !state.body.replica.up
            || state.body.replica.state != NativeReplicaState::Ready
            || idle.ready
            || idle.fm_request.as_deref() != Some(request)
            || request.unit != state.body.unit
            || request.service != state.body.service
            || !old.matches(&request.replica)
            || !old.matches(&opened.replica)
            || !self.recovery_ready(Some(peer.id))
            || self.inner.pending_fm_replies().next().is_some()
        {
            return false;
        }
        let applied = self.inner.node.applied_intent.map(|(_, op)| op);
        if let Some(removal) = &idle.removal {
            return removal.fm_request.as_ref().is_some_and(|body| {
                !body.replica.up
                    && body.replica.state == NativeReplicaState::Dropped
                    && old.matches(&body.replica)
            }) && removal.fm_operation == applied
                && self.repair_removal(state, old) == Some(removal);
        }
        idle.fm_operation.is_some()
            && idle.fm_operation == applied
            && idle
                .build
                .as_ref()
                .is_some_and(|b| b.body == state.body && b.result.is_none())
            && opened.replica.current_role == NativeReplicaRole::Idle
            && opened.replica.state == NativeReplicaState::InBuild
            && self.repair_survivors(state, old, Some(&opened.replica))
    }

    pub(super) fn matches_pending_removal(
        &self,
        state: &ra::EntityState,
        predecessor: &Placement,
        request: &RemoveReplica,
    ) -> bool {
        request.replica.state != NativeReplicaState::Dropped
            && self.repair_removal(state, predecessor).is_some_and(|m| {
                state.pending_repair_removal() == Some(m)
                    && m.fm_request.as_deref() == Some(request)
                    && m.fm_operation == self.inner.node.applied_intent.map(|(_, op)| op)
            })
    }

    fn repair_removal<'a>(
        &self,
        state: &'a ra::EntityState,
        old: &Placement,
    ) -> Option<&'a ra::RemoteRemoval> {
        let idle = state.remote_idle(&old.node)?;
        let removal = idle.removal.as_ref()?;
        let opened = idle.reply.as_ref()?;
        if !state.fm_primary
            || state.body.service.persisted
            || state.body.replica.current_role != NativeReplicaRole::Primary
            || idle.ready
            || idle.fm_request.as_deref() != Some(&idle.body.replica.0)
            || idle.body.replica.0.unit != state.body.unit
            || idle.body.replica.0.service != state.body.service
            || opened.error != 0
            || !old.matches(&opened.replica)
            || removal.body != state.body
            || !old.matches(&removal.replica)
            || removal.replica.current_role != NativeReplicaRole::Idle
            || removal.replica.state != NativeReplicaState::Dropped
            || removal.fm_operation.is_none()
        {
            return None;
        }
        let in_drop = (removal.result != Some(0)).then_some(&removal.replica);
        self.repair_survivors(state, old, in_drop)
            .then_some(removal)
    }

    fn repair_survivors(
        &self,
        state: &ra::EntityState,
        old: &Placement,
        extra: Option<&Replica>,
    ) -> bool {
        let Some(mut stable) = state.configuration.clone() else {
            return false;
        };
        if state.phase != ra::Phase::Ready
            || !self.inner.ingress.local.matches(&state.body.replica)
            || stable.unit != state.body.unit
            || stable.service != state.body.service
        {
            return false;
        }
        // InBuild, Ready and InDrop Idles still appear in the Primary's configuration.
        // Exclude only the exact descriptor when proving the two survivors.
        if let Some(replica) = extra {
            let Some(index) = stable.replicas.0.iter().position(|r| r == replica) else {
                return false;
            };
            stable.replicas.0.remove(index);
        }
        self.completed_peer_loss(state, old, &stable, LostPeer::RepairIdle)
    }

    fn completed_peer_loss(
        &self,
        state: &ra::EntityState,
        old: &Placement,
        stable: &Configuration,
        lost: LostPeer,
    ) -> bool {
        let ingress = &self.inner.ingress;
        if (stable.unit.target, stable.unit.minimum) != (3, 2)
            || ingress.peers.len() != 2
            || !ingress.peers.contains(old)
        {
            return false;
        }
        let (intent, previous) = if let Some(s) = state
            .swap
            .as_ref()
            .filter(|s| s.body.unit.current == stable.unit.current)
        {
            if !ra::completed_primary_failover(state) || s.error != 0 || &s.body != stable {
                return false;
            }
            (&s.intent, NativeReplicaRole::Primary)
        } else {
            let Some(c) = state.reconfiguration.as_ref().filter(|c| {
                c.secondary_loss && c.stage == ra::ConfigurationStage::Complete && c.error == 0
            }) else {
                return false;
            };
            (&c.request, NativeReplicaRole::Secondary)
        };
        let mut unit = intent.unit.clone();
        unit.previous = Epoch::default();
        unit == stable.unit
            && intent.service == stable.service
            && intent.replicas.0.len() == 3
            && intent.replicas.0.iter().any(|r| {
                (match lost {
                    LostPeer::RepairIdle => {
                        old.node.id == r.node.id
                            && old.node.instance > r.node.instance
                            && old.replica > r.id
                            && old.incarnation > r.instance
                    }
                    LostPeer::Original => old.matches(r),
                }) && r.previous_role == previous
                    && r.current_role == NativeReplicaRole::None
                    && !r.up
                    && r.state == NativeReplicaState::Dropped
            })
            && stable.replicas.0.len() == 2
            && std::iter::once(&ingress.local)
                .chain(&ingress.peers)
                .filter(|p| p.node != old.node)
                .all(|p| Self::surviving_member(p, intent, stable))
    }

    fn surviving_member(peer: &Placement, intent: &Configuration, stable: &Configuration) -> bool {
        let Some(member) = stable.replicas.0.iter().find(|r| peer.matches(r)) else {
            return false;
        };
        member.up
            && member.state == NativeReplicaState::Ready
            && member.current_role.is_active()
            && intent
                .replicas
                .0
                .iter()
                .any(|r| peer.matches(r) && r.up && r.current_role == member.current_role)
    }

    pub(super) fn completed_result(
        &self,
        state: &ra::EntityState,
        result: &ra::Dispatched,
        exited: Option<&Placement>,
    ) -> bool {
        if result.entity != self.inner.ingress.partition.guid.0
            || !self.inner.node.matches_rap_result(result)
            || !state.fm_primary
            || state.body.service.persisted
            || state.body.replica.node != self.inner.ingress.local.node
            || state.body.replica.current_role != NativeReplicaRole::Primary
            || !state.body.replica.up
            || state.body.replica.state != NativeReplicaState::Ready
        {
            return false;
        }
        let applied = self.inner.node.applied_intent.map(|(_, op)| op);
        match &result.effect {
            ra::Effect::RemoveReplicaReply(reply) if reply.error == 0 => {
                exited.is_some_and(|old| {
                    old.matches(&reply.replica)
                        && self.repair_removal(state, old).is_some_and(|m| {
                            let intent = if m.rap_operation == Some(result.operation) {
                                m.fm_operation
                            } else {
                                Some(result.operation)
                            };
                            intent == applied
                        })
                })
            }
            ra::Effect::AddReplicaReply(reply) if reply.error == 0 => {
                state.remote_idle(&reply.replica.node).is_some_and(|r| {
                    r.fm_operation.is_some()
                        && r.fm_operation == applied
                        && r.fm_request.as_ref().is_some_and(|request| {
                            request.unit == state.body.unit && request.service == state.body.service
                        })
                        && r.ready
                        && r.build
                            .as_ref()
                            .is_some_and(|b| b.result == Some(0) && b.body == state.body)
                        && r.add_reply().as_ref() == Some(reply)
                        && exited.is_none_or(|old| {
                            old.matches(&reply.replica)
                                && old.matches(&r.body.replica.0.replica)
                                && reply.replica.current_role == NativeReplicaRole::Idle
                                && reply.replica.state == NativeReplicaState::Ready
                                && r.fm_request.as_deref() == Some(&r.body.replica.0)
                                && self.repair_survivors(state, old, Some(&reply.replica))
                        })
                })
            }
            ra::Effect::DoReconfigurationReply(reply) if reply.error == 0 => {
                state.configuration.as_ref().is_some_and(|stable| {
                    stable.unit == state.body.unit
                        && stable.service == state.body.service
                        && stable.unit.previous == Epoch::default()
                        && stable.unit == reply.unit
                        && stable.replicas == reply.replicas
                        && stable.replicas.0.contains(&state.body.replica)
                        && exited.is_none_or(|old| {
                            self.completed_peer_loss(state, old, stable, LostPeer::Original)
                        })
                })
            }
            _ => false,
        }
    }
}
