//! OpenSF Test.StateMachine.cpp BuildSecondary_EndToEnd: the existing
//! Secondary returns to the same CC. No election or new epoch is involved.
use super::*;
use NativeReplicaRole::Idle;
use NativeReplicaState::{InBuild, Ready, StandBy};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Removing,
    Removed,
    Preparing { updated: bool, created: bool },
    Build,
    Activate,
    Refresh,
    Complete,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Rejoin {
    request: AddReplica,
    step: Step,
}

impl Rejoin {
    pub(super) fn stage(&self) -> Option<PairRecoveryStage> {
        match self.step {
            Step::Removing => Some(PairRecoveryStage::RemoveIdle),
            Step::Removed => None,
            Step::Preparing { .. } => Some(PairRecoveryStage::OpenIdle),
            Step::Build => Some(PairRecoveryStage::Build),
            Step::Activate => Some(PairRecoveryStage::Activate),
            Step::Refresh => Some(PairRecoveryStage::Refresh),
            Step::Complete => None,
        }
    }
}

impl PairBinding {
    pub(in crate::entity) fn matches_rejoining_survivor(
        &self,
        state: &EntityState,
        generation: &GenerationNumber,
        old: &AddInstance,
        peer: &PersistedPeer,
    ) -> bool {
        let Some(round) = &state.pair_recovery else {
            return false;
        };
        if !self.rejoin
            || self.candidate
            || !self.active(state, generation)
            || round.generation != *generation
        {
            return false;
        }
        let request = match &round.work {
            Round::Idle(build) if interrupted_secondary(&state.body) => {
                // The Primary retains N/S while the opened destination is S/I.
                let create = &build.request.replica.0;
                let mut primary = self.peer.clone();
                primary.previous_role = Primary;
                return peer.remote.state == InBuild
                    && state
                        .persisted_membership()
                        .is_some_and(|c| c.replicas.0[0] == primary)
                    && create.unit == old.unit
                    && create.service == old.service
                    && create.replica == peer.remote
                    && build.request.deactivation == peer.history;
            }
            Round::Activating(request) if peer.remote.state == InBuild => request,
            Round::Active(request) => request,
            _ => return false,
        };
        state.persisted_membership() == Some(&request.configuration)
            && request.configuration.replicas.0[0] == self.peer
    }

    pub(in crate::entity::replica_upload::standby) fn matches_prior_rejoin(
        &self,
        state: &EntityState,
        remote: &Replica,
        generation: &GenerationNumber,
    ) -> bool {
        let Some(round) = &state.pair_recovery else {
            return false;
        };
        let Round::Rejoin(rejoin) = &round.work else {
            return false;
        };
        let mut prior = self.peer.clone();
        prior.state = match rejoin.step {
            Step::Build | Step::Activate => InBuild,
            Step::Refresh | Step::Complete => Ready,
            _ => return false,
        };
        self.rejoin
            && self.candidate
            && round.generation == self.generation
            && self.generation.older_than(generation)
            && self.active(state, &self.generation)
            && prior == *remote
    }

    fn add(&self, state: &EntityState, request: &AddReplica) -> bool {
        if !self.rejoin || !self.candidate {
            return false;
        }
        if let Some(round) = state
            .pair_recovery
            .as_ref()
            .filter(|r| r.generation == self.generation)
        {
            return matches!(&round.work, Round::Rejoin(r) if r.request == *request);
        }
        let mut remote = self.peer.clone();
        remote.state = InBuild;
        remote.replication_endpoint.clear();
        request.unit == state.body.unit
            && request.service == state.body.service
            && request.replica == remote
    }

    fn create(&self, state: &EntityState, request: &CreateReplica) -> bool {
        if !self.rejoin
            || self.candidate
            || state.pair_recovery.is_some()
            || state.body.replica.state != StandBy
        {
            return false;
        }
        let mut expected = (*state.body).clone();
        expected.replica.state = InBuild;
        request.replica.0 == expected
            && state.primary_deactivation
                == Some((request.deactivation.epoch, request.deactivation.catchup_lsn))
    }
}

impl Executor {
    pub fn accepts_secondary_rejoin(&self, request: &AddReplica) -> bool {
        lock(&self.shared.view)
            .active_pair(request.unit.id.guid.0)
            .is_some_and(|(binding, state)| binding.add(state, request))
    }

    pub fn accepts_rejoin_create(&self, request: &CreateReplica) -> bool {
        lock(&self.shared.view)
            .active_pair(request.replica.0.unit.id.guid.0)
            .is_some_and(|(binding, state)| binding.create(state, request))
    }
}

impl EntityState {
    pub(in crate::entity::replica_upload::standby) fn opened_rejoin_idle(&self) -> bool {
        matches!(
            self.pair_recovery.as_ref().map(|r| &r.work),
            Some(Round::Idle(_))
        )
    }

    pub fn rejoining_secondary(&self) -> bool {
        matches!(
            self.pair_recovery.as_ref().map(|r| &r.work),
            Some(Round::Rejoin(_))
        )
    }

    pub(super) fn rejoin_effects(
        &self,
        rejoin: &Rejoin,
        member: &Membership,
        registration: &RuntimeRegistration,
    ) -> Vec<Effect> {
        let target = member.remote.node.clone();
        let mut effects = vec![];
        match rejoin.step {
            Step::Removing => {
                let mut idle = member.remote.clone();
                idle.current_role = Idle;
                effects.push(Effect::RemoveIdle {
                    body: self.body.clone(),
                    replica: Box::new(idle),
                    registration: registration.clone(),
                });
            }
            Step::Removed => {}
            Step::Preparing { updated, created } => {
                if !updated {
                    effects.push(self.pair_update(NativeProxyFlags::NONE));
                }
                if !created {
                    let mut request = rejoin.request.clone();
                    request.replica = member.remote.clone();
                    effects.push(Effect::PeerCreateReplica {
                        target,
                        body: Box::new(CreateReplica::new(request, member.history.clone())),
                    });
                }
            }
            Step::Build => {
                let mut idle = member.remote.clone();
                idle.current_role = Idle;
                effects.push(Effect::BuildIdle {
                    body: self.body.clone(),
                    replica: Box::new(idle),
                    registration: registration.clone(),
                });
            }
            Step::Activate => {
                let mut configuration = self.configuration.clone().expect("stable pair");
                configuration.replicas.0[1].state = Ready;
                configuration.replicas.0[0].first_lsn = -1;
                configuration.replicas.0[0].last_lsn = -1;
                effects.push(Effect::PeerActivate {
                    target,
                    body: Box::new(Activate {
                        configuration,
                        deactivation: member.history.clone(),
                    }),
                });
            }
            Step::Refresh | Step::Complete => {
                if rejoin.step == Step::Refresh {
                    effects.push(self.pair_update(NativeProxyFlags::NONE));
                }
                effects.push(Effect::AddReplicaReply(AddReplicaReply {
                    unit: self.body.unit.clone(),
                    replica: member.remote.clone(),
                    error: 0,
                }));
            }
        }
        effects
    }

    pub(super) fn rejoin_step(
        &self,
        work: &Submission,
        admission: &Admission,
        binding: &PairBinding,
    ) -> Result<Transition> {
        let generation = &admission.generation;
        let stale = || Ok(Transition::ignored(Disposition::IgnoredStale));
        let invalid = |_| Failure::Admission("invalid Secondary rejoin message");
        let peer = |source: &NodeInstance, header: &GenerationHeader| {
            *source == binding.peer.node && !header.for_fm_replica && header.number == *generation
        };
        let active = self
            .pair_recovery
            .as_ref()
            .filter(|r| r.generation == *generation)
            .map(|r| &r.work);
        let mut member = storage_load::live_membership(self)?;
        let mut body = (*self.body).clone();
        if !binding.candidate {
            if let Kind::CreateReplica {
                source,
                generation: header,
                deactivation,
            } = &work.kind
            {
                if !peer(source, header) {
                    return stale();
                }
                let request = CreateReplica::new(
                    from_slice(&work.bytes).map_err(invalid)?,
                    deactivation.clone(),
                );
                if binding.create(self, &request) {
                    body.unit.previous = body.unit.current;
                    body.replica.previous_role = Secondary;
                    body.replica.current_role = Idle;
                    body.replica.state = InBuild;
                    body.replica.replication_endpoint.clear();
                    member.remote = binding.peer.clone();
                    member.remote.previous_role = Primary;
                    return self.advance_pair(
                        body,
                        member,
                        Round::Opening(Box::new(IdleBuild {
                            request,
                            last_lsn: deactivation.catchup_lsn,
                        })),
                        generation,
                        true,
                    );
                }
            }
            return match work.kind {
                Kind::CreateReplica { .. }
                | Kind::Complete
                | Kind::Activate { .. }
                | Kind::CompleteConfiguration(_)
                | Kind::RetryConfiguration => self.pair_step(work, admission, binding),
                _ => stale(),
            };
        }
        let replay = || {
            Ok(Transition {
                update: Update::None,
                effects: self.pair_recovery_actions(generation).unwrap_or_default(),
                disposition: Disposition::Applied,
            })
        };
        if let Kind::AddReplica {
            source,
            generation: header,
        } = &work.kind
        {
            let request: AddReplica = from_slice(&work.bytes).map_err(invalid)?;
            if *source != admission.fm_source
                || header.for_fm_replica
                || header.number != *generation
                || !binding.add(self, &request)
            {
                return stale();
            }
            if active
                .is_some_and(|round| !matches!(round, Round::Rejoin(r) if r.step == Step::Removed))
            {
                return replay();
            }
            // A new binding fences replies, but does not retire the old RAP
            // session. Only an exact FM retry after removal can replace it.
            if active.is_none() && member.remote.state == InBuild {
                return self.advance_pair(
                    body,
                    member,
                    Round::Rejoin(Box::new(Rejoin {
                        request,
                        step: Step::Removing,
                    })),
                    generation,
                    false,
                );
            }
            member.remote = binding.peer.clone();
            member.remote.state = InBuild;
            return self.advance_pair(
                body,
                member,
                Round::Rejoin(Box::new(Rejoin {
                    request,
                    step: Step::Preparing {
                        updated: false,
                        created: false,
                    },
                })),
                generation,
                true,
            );
        }
        let Some(Round::Rejoin(round)) = active else {
            return stale();
        };
        let mut next = round.clone();
        match (&work.kind, &mut next.step) {
            (Kind::RetryConfiguration, _) if round.stage().is_some() => return replay(),
            (Kind::CompleteRemoval, Step::Removing) => {
                let reply: RemovalCompletion = from_slice(&work.bytes).map_err(invalid)?;
                let mut idle = member.remote.clone();
                idle.current_role = Idle;
                if !peer::matches_local(&body, &reply) || reply.error != 0 || reply.remote != idle {
                    return stale();
                }
                next.step = Step::Removed;
                return self.advance_pair(body, member, Round::Rejoin(next), generation, false);
            }
            (
                Kind::CreateReplicaReply {
                    source,
                    generation: header,
                },
                Step::Preparing { created, .. },
            ) if !*created && peer(source, header) => {
                let reply: CreateReplicaReply = from_slice(&work.bytes).map_err(invalid)?;
                let mut unit = body.unit.clone();
                unit.previous = unit.current;
                let mut idle = member.remote.clone();
                idle.previous_role = Secondary;
                idle.current_role = Idle;
                if reply.error != 0 || reply.unit != unit || reply.replica != idle {
                    return stale();
                }
                *created = true;
            }
            (Kind::CompleteConfiguration(_), step) => {
                let reply: ConfigurationCompletion = from_slice(&work.bytes).map_err(invalid)?;
                let mut local = reply.local;
                local.first_lsn = body.replica.first_lsn;
                local.last_lsn = body.replica.last_lsn;
                if reply.unit != body.unit
                    || reply.error != 0
                    || !reply.flags.is_empty()
                    || local != body.replica
                    || reply.replicas != self.configuration.as_ref().unwrap().replicas
                {
                    return stale();
                }
                match step {
                    Step::Preparing { updated, .. } if !*updated => *updated = true,
                    Step::Refresh => {
                        next.step = Step::Complete;
                        let mut state = self.clone();
                        state.pair_recovery.as_mut().unwrap().work = Round::Rejoin(next);
                        return Ok(lifecycle::changed(state, vec![], false));
                    }
                    _ => return stale(),
                }
            }
            (Kind::CompleteBuild, Step::Build) => {
                let reply: BuildCompletion = from_slice(&work.bytes).map_err(invalid)?;
                let mut idle = member.remote.clone();
                idle.current_role = Idle;
                if !peer::matches_local(&body, &reply) || reply.error != 0 || reply.remote != idle {
                    return stale();
                }
                next.step = Step::Activate;
            }
            (
                Kind::ActivateReply {
                    source,
                    generation: header,
                },
                Step::Activate,
            ) if peer(source, header) => {
                let reply: ActivateReply = from_slice(&work.bytes).map_err(invalid)?;
                member.remote.state = Ready;
                if reply.unit != body.unit || reply.error != 0 || reply.replica != member.remote {
                    return stale();
                }
                next.step = Step::Refresh;
            }
            _ => return stale(),
        }
        if let Step::Preparing { updated, created } = next.step {
            if !(updated && created) {
                let mut state = self.clone();
                state.pair_recovery.as_mut().unwrap().work = Round::Rejoin(next);
                return Ok(lifecycle::changed(state, vec![], false));
            }
            next.step = Step::Build;
        }
        self.advance_pair(body, member, Round::Rejoin(next), generation, true)
    }
}
