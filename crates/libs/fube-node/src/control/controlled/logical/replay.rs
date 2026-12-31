use super::*;
use std::sync::Arc;

pub(super) struct Replay {
    binding: BindingId,
    session: ra::FmSession,
    held: ActionId,
    state: Arc<ra::EntityState>,
    exited: Option<BindingId>,
    command: Option<u64>,
}

impl LogicalNode {
    fn replay_ready(&self, exited: Option<BindingId>) -> bool {
        self.phase == RoutePhase::Reconciling
            && self.inner.shutdown.is_none()
            && self.inner.transport_drained()
            && self.inner.core.drained_except_fm_replies(&self.inner.node)
            && self.inner.held.is_empty()
            && self.inner.peer_command_error().is_none()
            && self.inner.negotiation_ready(&self.session())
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
            && matches!(self.inner.continuation(), Ok(None))
    }

    /// After the host's inventory probe, allow one native retry for this
    /// specific unsent result. This does not submit, retire or offer anything.
    pub fn authorize_replay(&mut self, binding: BindingId, held: ActionId) -> Result<()> {
        self.authorize(binding, held, None)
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
        self.authorize(binding, held, Some((closed, predecessor)))
    }

    fn authorize(
        &mut self,
        binding: BindingId,
        held: ActionId,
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
        let result = self.inner.core.sole_fm_reply(held)?;
        if result.entity != self.inner.ingress.partition.guid.0
            || self.inner.node.completed_rap != Some(result.operation)
            || !state.fm_primary
            || state.body.service.persisted
            || state.body.replica.node != self.inner.ingress.local.node
            || state.body.replica.current_role != NativeReplicaRole::Primary
            || !state.body.replica.up
            || state.body.replica.state != NativeReplicaState::Ready
            || !self.completed_result(&state, &result.effect)
        {
            return Err("expected one committed successful RAP result".into());
        }
        if let Some((id, old)) = loss {
            if !matches!(result.effect, ra::Effect::DoReconfigurationReply(_))
                || !self
                    .inner
                    .peers
                    .iter()
                    .any(|p| p.id == id && p.closed() && p.link.remote() == &old.node)
                || !self.completed_peer_loss(&state, old)
            {
                return Err("expected the exact exited peer of a completed configuration".into());
            }
        }
        self.replay = Some(Replay {
            binding,
            session: self.session(),
            held,
            state,
            exited,
            command: None,
        });
        Ok(())
    }

    fn completed_peer_loss(&self, state: &ra::EntityState, old: &Placement) -> bool {
        let Some(stable) = &state.configuration else {
            return false;
        };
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
                old.matches(r)
                    && r.previous_role == previous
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

    fn completed_result(&self, state: &ra::EntityState, effect: &ra::Effect) -> bool {
        match effect {
            ra::Effect::AddReplicaReply(reply) if reply.error == 0 => {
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
        let held = self.inner.core.sole_fm_reply(replay.held)?;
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
        let held = replay.held;
        let command = replay.command.ok_or("recovery retry not submitted")?;
        self.inner.core.supersede(&self.inner.node, held, command)?;
        self.replay = None;
        Ok(())
    }
}
