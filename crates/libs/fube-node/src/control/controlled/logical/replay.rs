use super::*;
use std::sync::Arc;

pub(super) struct Replay {
    binding: BindingId,
    session: ra::FmSession,
    held: Arc<[ActionId]>,
    state: Arc<ra::EntityState>,
    exited: Option<BindingId>,
    command: Option<u64>,
}

// Evidence only. A new binding must independently negotiate and authorize.
pub(super) struct InterruptedRemoval {
    binding: BindingId,
    generation: GenerationNumber,
    held: Arc<[ActionId]>,
    state: Arc<ra::EntityState>,
    exited: BindingId,
    command: u64,
}

impl LogicalNode {
    pub(super) fn revoke_replay(&mut self) {
        let Some(replay) = self.replay.take() else {
            return;
        };
        let (Some(command), Some(exited)) = (replay.command, replay.exited) else {
            return;
        };
        // Each earlier action was proven before we submitted this command.
        // Only the newest ticket can still be pending when the route closes.
        if self
            .inner
            .core
            .fm_replies()
            .next()
            .is_some_and(|(id, result)| {
                id == replay.held[0] && matches!(result.effect, ra::Effect::RemoveReplicaReply(_))
            })
        {
            self.interrupted_removal = Some(InterruptedRemoval {
                binding: replay.binding,
                generation: replay.session.generation,
                held: replay.held,
                state: replay.state,
                exited,
                command,
            });
        }
    }

    fn replay_ready(&self, exited: Option<BindingId>) -> bool {
        self.phase == RoutePhase::Reconciling
            && self.recovery_ready(exited)
            && self.inner.negotiation_ready(&self.session())
            && matches!(self.inner.continuation(), Ok(None))
    }

    fn recovery_ready(&self, exited: Option<BindingId>) -> bool {
        self.inner.shutdown.is_none()
            && self.inner.transport_drained()
            && self.inner.core.drained_except_fm_replies(&self.inner.node)
            && self.inner.held.is_empty()
            && self.inner.peer_command_error().is_none()
            && self
                .active_generation
                .older_than(&self.session().generation)
            && self.recovery_peers.len() == self.inner.ingress.peers.len()
            && self.inner.peers.len() == self.recovery_peers.len()
            && self.inner.peers.iter().all(|p| {
                if Some(p.id) == exited {
                    p.closed() && self.recovery_peers.iter().any(|&(id, _)| id == p.id)
                } else {
                    p.live() && self.recovery_peers.contains(&(p.id, true))
                }
            })
    }

    fn closed_peer(&self, id: BindingId, old: &Placement) -> bool {
        self.inner
            .peers
            .iter()
            .any(|p| p.id == id && p.closed() && p.link.remote() == &old.node)
    }

    /// After confirming physical exit and committing the exact loss, the host
    /// may retry the original RAP work after cancellation or a RAP error.
    /// This neither admits successor FM input nor authorizes result replay.
    pub fn retry_pending_removal_after_peer_exit(
        &mut self,
        binding: BindingId,
        closed: BindingId,
        predecessor: &Placement,
        request: &RemoveReplica,
    ) -> Result<()> {
        if self.phase != RoutePhase::Negotiating
            || self.inner.fm.id != binding
            || self.inner.node.generation_state().proposed != self.session().generation
            || !self.recovery_ready(Some(closed))
            || !self.closed_peer(closed, predecessor)
            || self.inner.pending_fm_replies().next().is_some()
        {
            return Err("pending removal requires a fresh proposal and fenced peer".into());
        }
        self.check_route()?;
        let snapshot = self.inner.snapshot();
        if snapshot.fenced
            || !snapshot.committed.is_some_and(|state| {
                self.repair_removal(&state, predecessor).is_some_and(|m| {
                    state.pending_repair_removal() == Some(m)
                        && m.fm_request.as_deref() == Some(request)
                        && m.fm_operation == self.inner.node.applied_intent.map(|(_, op)| op)
                })
            })
        {
            return Err("expected the exact pending repair removal".into());
        }
        self.inner.node.retry_pending_removal(request).map_err(err)
    }

    /// After the host's inventory probe, allow one native retry for this
    /// specific unsent result. This does not submit, retire or offer anything.
    pub fn authorize_replay(&mut self, binding: BindingId, held: ActionId) -> Result<()> {
        self.authorize(binding, &[held], None)
    }

    /// The host must confirm physical exit and commit the loss of this exact
    /// placement. A closed link alone does not authorize replay or replacement.
    pub fn authorize_replay_after_peer_exit(
        &mut self,
        binding: BindingId,
        held: ActionId,
        closed: BindingId,
        predecessor: &Placement,
    ) -> Result<()> {
        self.authorize(binding, &[held], Some((closed, predecessor)))
    }

    /// Maximum number of held removal results that still leaves room for a retry.
    pub const MAX_INTERRUPTED_REMOVAL_ACTIONS: usize = local::SLOTS - 1;

    /// After interrupted removal retries, attest the same exit and name all
    /// unsent actions in FIFO order. Leave one slot for the fresh result.
    pub fn authorize_interrupted_removal_after_peer_exit(
        &mut self,
        binding: BindingId,
        actions: impl AsRef<[ActionId]>,
        closed: BindingId,
        predecessor: &Placement,
    ) -> Result<()> {
        let actions = actions.as_ref();
        if !(2..=Self::MAX_INTERRUPTED_REMOVAL_ACTIONS).contains(&actions.len()) {
            return Err("expected interrupted removal results and room for one retry".into());
        }
        self.authorize(binding, actions, Some((closed, predecessor)))
    }

    fn held_result(
        &self,
        held: &[ActionId],
        exited: Option<BindingId>,
        state: &ra::EntityState,
    ) -> Result<&ra::Dispatched> {
        if let [only] = held {
            return self.inner.core.sole_fm_reply(*only);
        }
        let (last, prefix) = held.split_last().ok_or("missing held result")?;
        let proof = self
            .interrupted_removal
            .as_ref()
            .ok_or("no interrupted removal")?;
        if proof.binding == self.inner.fm.id
            || !proof.generation.older_than(&self.session().generation)
            || proof.held.as_ref() != prefix
            || Some(proof.exited) != exited
            || proof.state.as_ref() != state
        {
            return Err("interrupted removal evidence changed".into());
        }
        self.inner
            .core
            .interrupted_removal(&self.inner.node, prefix, *last, proof.command)
    }

    fn authorize(
        &mut self,
        binding: BindingId,
        held: &[ActionId],
        loss: Option<(BindingId, &Placement)>,
    ) -> Result<()> {
        let exited = loss.map(|(id, _)| id);
        if self.inner.fm.id != binding || self.replay.is_some() || !self.replay_ready(exited) {
            return Err("logical FM replay is not ready".into());
        }
        self.check_route()?;
        let state = self
            .inner
            .snapshot()
            .committed
            .ok_or("missing committed replica")?;
        let result = self.held_result(held, exited, &state)?;
        if result.entity != self.inner.ingress.partition.guid.0
            || !self.inner.node.matches_rap_result(result)
            || !state.fm_primary
            || state.body.service.persisted
            || state.body.replica.node != self.inner.ingress.local.node
            || state.body.replica.current_role != NativeReplicaRole::Primary
            || !state.body.replica.up
            || state.body.replica.state != NativeReplicaState::Ready
            || !self.completed_result(&state, result, loss.map(|(_, old)| old))
        {
            return Err("expected one committed successful RAP result".into());
        }
        if loss.is_some_and(|(id, old)| !self.closed_peer(id, old)) {
            return Err("expected the exact exited peer binding".into());
        }
        self.replay = Some(Replay {
            binding,
            session: self.session(),
            held: Arc::from(held),
            state,
            exited,
            command: None,
        });
        Ok(())
    }

    fn repair_removal<'a>(
        &self,
        state: &'a ra::EntityState,
        old: &Placement,
    ) -> Option<&'a ra::RemoteRemoval> {
        let idle = state.remote_idle(&old.node)?;
        let removal = idle.removal.as_ref()?;
        let opened = idle.reply.as_ref()?;
        let mut stable = state.configuration.clone()?;
        if state.phase != ra::Phase::Ready
            || !state.fm_primary
            || state.body.service.persisted
            || !self.inner.ingress.local.matches(&state.body.replica)
            || state.body.replica.current_role != NativeReplicaRole::Primary
            || stable.unit != state.body.unit
            || stable.service != state.body.service
            || idle.ready
            || idle.fm_request.as_deref() != Some(&idle.body.replica.0)
            || idle.body.replica.0.unit != stable.unit
            || idle.body.replica.0.service != stable.service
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
        // InDrop is still in the Primary's view until RAP succeeds. Compare
        // the other two members with the completed original loss, not A.2.
        if removal.result != Some(0) {
            let index = stable
                .replicas
                .0
                .iter()
                .position(|r| r == &removal.replica)?;
            stable.replicas.0.remove(index);
        }
        self.completed_peer_loss(state, old, &stable, true)
            .then_some(removal)
    }

    fn completed_peer_loss(
        &self,
        state: &ra::EntityState,
        old: &Placement,
        stable: &Configuration,
        repair: bool,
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
                (if repair {
                    old.node.id == r.node.id
                        && old.node.instance > r.node.instance
                        && old.replica > r.id
                        && old.incarnation > r.instance
                } else {
                    old.matches(r)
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

    fn completed_result(
        &self,
        state: &ra::EntityState,
        result: &ra::Dispatched,
        exited: Option<&Placement>,
    ) -> bool {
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
                            intent == self.inner.node.applied_intent.map(|(_, op)| op)
                        })
                })
            }
            ra::Effect::AddReplicaReply(reply) if reply.error == 0 && exited.is_none() => {
                state.remote_idle(&reply.replica.node).is_some_and(|r| {
                    r.fm_operation.is_some()
                        && r.fm_operation == self.inner.node.applied_intent.map(|(_, op)| op)
                        && r.fm_request.as_ref().is_some_and(|request| {
                            request.unit == state.body.unit && request.service == state.body.service
                        })
                        && r.ready
                        && r.build
                            .as_ref()
                            .is_some_and(|b| b.result == Some(0) && b.body == state.body)
                        && r.add_reply().as_ref() == Some(reply)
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
                        && exited
                            .is_none_or(|old| self.completed_peer_loss(state, old, stable, false))
                })
            }
            _ => false,
        }
    }

    fn current_replay(&self) -> Result<&Replay> {
        let replay = self.replay.as_ref().ok_or("no authorized recovery retry")?;
        if replay.binding != self.inner.fm.id
            || replay.session != self.session()
            || !self.replay_ready(replay.exited)
            || self.inner.snapshot().committed.as_ref() != Some(&replay.state)
        {
            return Err("recovery grant or committed state changed".into());
        }
        Ok(replay)
    }

    pub(super) fn admit_replay(&mut self, frame: Incoming) -> Result<()> {
        let replay = self.current_replay()?;
        let link = &self.inner.fm.link;
        let held = self.held_result(&replay.held, replay.exited, &replay.state)?;
        if replay.command.is_some() || !self.inner.exact_replay(&frame, Some(&held.effect))? {
            return Err("expected the exact completed FM intent".into());
        }
        match self
            .inner
            .ingress
            .submit_fm(&mut self.inner.node, link, &frame, false)?
        {
            Some((id, None)) => self.replay.as_mut().unwrap().command = Some(id),
            Some((_, Some(_))) => unreachable!("recovery intent is not an ACK"),
            None => self.retained = Some(Box::new(frame)),
        }
        Ok(())
    }

    pub(super) fn finish_replay(&mut self) -> Result<()> {
        let replay = self.current_replay()?;
        let held = replay.held.clone();
        let command = replay.command.ok_or("recovery retry not submitted")?;
        self.inner
            .core
            .supersede(&self.inner.node, &held, command)?;
        self.replay = None;
        self.interrupted_removal = None;
        Ok(())
    }
}
