use super::*;
use std::sync::Arc;

mod evidence;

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
            || !snapshot
                .committed
                .is_some_and(|state| self.matches_pending_removal(&state, predecessor, request))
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
    /// Replaying a completed repair Add only regenerates the held result.
    /// The exited Idle still requires explicit removal, not admission.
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
        if !self.completed_result(&state, result, loss.map(|(_, old)| old)) {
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
