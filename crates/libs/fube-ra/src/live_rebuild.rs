//! Build the S/S or P/S voter during Phase 2. Copy, the peer's deactivation
//! acknowledgment, the configuration refresh and catch-up are distinct.
use super::*;
use NativeReplicaRole::Idle;
use NativeReplicaState::{InBuild, Ready};

impl EntityState {
    pub(super) fn rebuild_effect(
        &self,
        round: &Round,
        member: &Membership,
        config: &Configuration,
        registration: &RuntimeRegistration,
    ) -> Effect {
        let target = member.remote.node.clone();
        let reply = |replica| {
            Box::new(AddInstanceReply {
                unit: self.body.unit.clone(),
                replica,
                error: 0,
            })
        };
        match round {
            Round::Opening(_) => Effect::RuntimeOpen {
                token: self.open_token,
                body: self.body.clone(),
                registration: registration.clone(),
                flags: NativeProxyFlags::NONE,
            },
            Round::Idle(_) => Effect::PeerCreateReplicaReply {
                target,
                body: reply(self.body.replica.clone()),
            },
            Round::Candidate(_, Stage::Build) => Effect::BuildIdle {
                body: self.body.clone(),
                replica: Box::new(member.remote.clone()),
                registration: registration.clone(),
            },
            Round::Candidate(_, Stage::Deactivate) | Round::Phase3(_) => {
                let Action::Deactivate(target, body) =
                    recovery::action(Stage::Deactivate, &self.body, member, || config.clone())
                else {
                    unreachable!()
                };
                Effect::PeerDeactivate { target, body }
            }
            Round::Confirmed(_) => Effect::PeerDeactivateReply {
                target,
                body: reply(membership::identity(&self.body.replica)),
            },
            Round::Refresh(refresh) => self.pair_update(if refresh.refreshed {
                NativeProxyFlags::CATCH_UP
            } else {
                NativeProxyFlags::NONE
            }),
            _ => unreachable!("not a rebuild phase"),
        }
    }

    pub fn accepts_recovery_create(&self, request: &CreateReplica) -> bool {
        match self.pair_recovery.as_ref().map(|r| &r.work) {
            Some(Round::Opening(old) | Round::Idle(old)) => old.request == *request,
            Some(Round::Destination(Some(progress), history)) => {
                let mut expected = (*self.body).clone();
                expected.replica.current_role = Secondary;
                expected.replica.state = InBuild;
                if request.replica.0 != expected {
                    return false;
                }
                let old = &progress.deactivation;
                let incoming = &request.deactivation;
                if incoming == old {
                    return *history != LiveHistory::PrimaryAdvanced;
                }
                // Create advertises the candidate's prior catch-up, not
                // progress for the new CC. Deactivate must confirm it after copy.
                *history != LiveHistory::Shared
                    && self
                        .intermediate_configuration
                        .as_ref()
                        .is_some_and(|ic| ic.unit.current == incoming.epoch)
                    && old.epoch.primary().older_than(incoming.epoch.primary())
                    && incoming.catchup_lsn >= old.catchup_lsn
            }
            _ => false,
        }
    }

    pub(super) fn rebuild_step(
        &self,
        work: &Submission,
        binding: &PairBinding,
        generation: &GenerationNumber,
    ) -> Result<Transition> {
        let stale = || Ok(Transition::ignored(Disposition::IgnoredStale));
        let invalid = |_| Failure::Admission("invalid paired rebuild payload");
        let Some(active) = self.pair_recovery.as_ref().map(|r| &r.work) else {
            return stale();
        };
        let mut member = storage_load::live_membership(self)?;
        let mut body = (*self.body).clone();
        let replay = || {
            Ok(Transition {
                update: Update::None,
                effects: self.pair_recovery_actions(generation).unwrap_or_default(),
                disposition: Disposition::Applied,
            })
        };
        match &work.kind {
            Kind::CreateReplica {
                source,
                generation: header,
                ..
            }
            | Kind::CreateReplicaReply {
                source,
                generation: header,
            }
            | Kind::Deactivate {
                source,
                generation: header,
            }
            | Kind::DeactivateReply {
                source,
                generation: header,
            } if *source != binding.peer.node
                || header.for_fm_replica
                || header.number != *generation =>
            {
                return stale()
            }
            _ => {}
        }
        let next = match (&work.kind, active) {
            (Kind::CreateReplica { deactivation, .. }, _) => {
                let request = CreateReplica::new(
                    from_slice(&work.bytes).map_err(invalid)?,
                    deactivation.clone(),
                );
                if !self.accepts_recovery_create(&request) {
                    return stale();
                }
                let Round::Destination(Some(progress), _) = active else {
                    return replay();
                };
                body.replica.current_role = Idle;
                body.replica.state = InBuild;
                body.replica.replication_endpoint.clear();
                Round::Opening(Box::new(IdleBuild {
                    request,
                    last_lsn: if deactivation == &member.history {
                        progress.replica.replica.last_lsn
                    } else {
                        deactivation.catchup_lsn
                    },
                }))
            }
            (Kind::Complete, Round::Opening(build)) => {
                let reply: OpenCompletion = from_slice(&work.bytes).map_err(invalid)?;
                let mut expected = body.replica.clone();
                expected
                    .replication_endpoint
                    .clone_from(&build.request.replica.0.replica.replication_endpoint);
                // GetStatus may have initialized RAP progress; it is not a new GetLSN.
                expected.first_lsn = reply.replica.first_lsn;
                expected.last_lsn = reply.replica.last_lsn;
                if reply.unit != body.unit
                    || !reply.flags.is_empty()
                    || reply.error != 0
                    || reply.replica != expected
                    || expected.replication_endpoint.is_empty()
                {
                    return stale();
                }
                body.replica.replication_endpoint = expected.replication_endpoint;
                Round::Idle(build.clone())
            }
            (Kind::CreateReplicaReply { .. }, Round::Candidate(intent, Stage::Catchup)) => {
                let reply: CreateReplicaReply = from_slice(&work.bytes).map_err(invalid)?;
                let mut expected = member.remote.clone();
                expected.current_role = Idle;
                if reply.unit != body.unit || reply.error != 0 || reply.replica != expected {
                    return stale();
                }
                Round::Candidate(intent.clone(), Stage::Build)
            }
            (Kind::CompleteBuild, Round::Candidate(intent, Stage::Build)) => {
                let mut reply: BuildCompletion = from_slice(&work.bytes).map_err(invalid)?;
                // Promotion may have produced a service endpoint, but only
                // catch-up completion can publish it to the FT.
                reply.local.service_endpoint.clear();
                if !peer::matches_local(&body, &reply)
                    || reply.remote != member.remote
                    || reply.error != 0
                {
                    return stale();
                }
                Round::Candidate(intent.clone(), Stage::Deactivate)
            }
            (Kind::Deactivate { .. }, Round::Confirmed(old)) => {
                let request: Deactivate = from_slice(&work.bytes).map_err(invalid)?;
                if **old == request {
                    return replay();
                }
                if request.force
                    || request.deactivation.epoch == old.deactivation.epoch
                    || !Self::matches_new_history(
                        old,
                        &request.configuration,
                        &request.deactivation,
                    )
                {
                    return stale();
                }
                member.remote = request.configuration.replicas.0[0].clone();
                member.history = request.deactivation.clone();
                Round::Confirmed(Box::new(request))
            }
            (Kind::Deactivate { .. }, Round::Idle(build)) => {
                let request: Deactivate = from_slice(&work.bytes).map_err(invalid)?;
                let config = &request.configuration;
                let [primary, secondary] = config.replicas.0.as_slice() else {
                    return stale();
                };
                let mut expected = binding.peer.clone();
                expected.previous_role = member.remote.previous_role;
                expected.current_role = Primary;
                expected.state = InBuild;
                expected.first_lsn = primary.first_lsn;
                expected.last_lsn = primary.last_lsn;
                let mut local = body.replica.clone();
                local.current_role = Secondary;
                local.state = Ready;
                if request.force
                    || request.deactivation != build.request.deactivation
                    || config.unit != body.unit
                    || config.service != body.service
                    || *primary != expected
                    || *secondary != local
                    || primary.first_lsn < 0
                    || primary.last_lsn < build.last_lsn
                {
                    return stale();
                }
                body.replica.state = Ready;
                member.remote = primary.clone();
                member.history = request.deactivation.clone();
                member.intermediate = body.unit.current;
                Round::Confirmed(Box::new(request))
            }
            (
                Kind::DeactivateReply { .. },
                Round::Candidate(intent, Stage::Deactivate) | Round::Phase3(intent),
            ) => {
                let reply: DeactivateReply = from_slice(&work.bytes).map_err(invalid)?;
                if reply.unit != body.unit
                    || reply.error != 0
                    || reply.replica != membership::identity(&member.remote)
                {
                    return stale();
                }
                if matches!(active, Round::Phase3(_)) {
                    // Both Deactivate replies carry only identity. Keep the old
                    // history until the stable ActivateReply confirms the peer.
                    return self.advance_pair(
                        body,
                        member,
                        Round::Candidate(intent.clone(), Stage::Activate),
                        generation,
                        true,
                    );
                }
                member.remote.state = Ready;
                member.unconfirmed_peer = None;
                Round::Refresh(Box::new(Refresh {
                    original: self
                        .configuration
                        .clone()
                        .expect("original catch-up vector"),
                    intent: intent.clone(),
                    refreshed: false,
                    caught_up: None,
                }))
            }
            _ => return stale(),
        };
        self.advance_pair(body, member, next, generation, true)
    }

    pub(super) fn finish_refresh(
        &self,
        pending: &Refresh,
        reply: &ConfigurationCompletion,
        generation: &GenerationNumber,
    ) -> Result<Transition> {
        let config = self.configuration.as_ref().expect("refreshed membership");
        let mut next = pending.clone();
        // The no-flags refresh and the original wait can return in either
        // order. Neither result is evidence for the other operation.
        if reply.flags.is_empty() && reply.replicas == config.replicas && !pending.refreshed {
            if reply.error != 0 {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            next.refreshed = true;
        } else if reply.flags == NativeProxyFlags::CATCH_UP
            && pending.caught_up.is_none()
            && (reply.replicas == pending.original.replicas
                || (pending.refreshed && reply.replicas == config.replicas))
        {
            if reply.error != 0 {
                return Ok(lifecycle::changed(self.clone(), vec![], false));
            }
            let r = &reply.local;
            if r.last_lsn != self.body.replica.last_lsn
                || r.first_lsn < 0
                || !matches!(r.state, InBuild | Ready)
                || r.service_endpoint.is_empty()
                || r.replication_endpoint != self.body.replica.replication_endpoint
            {
                return Err(Failure::Admission("invalid paired catch-up result"));
            }
            next.caught_up = Some(r.clone());
        } else {
            return Ok(Transition::ignored(Disposition::IgnoredStale));
        }
        if !next.refreshed || next.caught_up.is_none() {
            let mut state = self.clone();
            state.pair_recovery.as_mut().unwrap().work = Round::Refresh(Box::new(next));
            return Ok(lifecycle::changed(state, vec![], false));
        }
        let mut body = (*self.body).clone();
        body.replica = next.caught_up.unwrap();
        body.replica.state = Ready;
        let mut member = storage_load::live_membership(self)?;
        member.unconfirmed_peer = Some(member.history.clone());
        member.history = ReplicaDeactivationInfo {
            epoch: body.unit.current,
            catchup_lsn: body.replica.last_lsn,
        };
        member.intermediate = body.unit.current;
        self.advance_pair(body, member, Round::Phase3(next.intent), generation, true)
    }
}

#[test]
fn refresh_and_catchup_are_independent_commit_barriers_in_either_order() {
    let mut body = AddInstance::default();
    body.unit.previous = Epoch {
        configuration: 0x1_0000_0001,
        data_loss: 1,
    };
    body.unit.current = Epoch {
        configuration: 0x2_0000_0002,
        data_loss: 1,
    };
    body.unit.target = 2;
    body.unit.minimum = 1;
    body.service.persisted = true;
    body.service.stateful = true;
    body.service.target = 2;
    body.service.minimum = 1;
    body.replica = Replica {
        node: NodeInstance {
            id: [1; 16],
            instance: 2,
        },
        id: 10,
        instance: 3,
        previous_role: Primary,
        current_role: Primary,
        state: InBuild,
        first_lsn: 1,
        last_lsn: 42,
        replication_endpoint: "p".into(),
        ..Default::default()
    };
    let mut original = Configuration {
        unit: body.unit.clone(),
        service: body.service.clone(),
        ..Default::default()
    };
    original.replicas.0 = vec![
        body.replica.clone(),
        Replica {
            node: NodeInstance {
                id: [2; 16],
                instance: 3,
            },
            id: 20,
            instance: 4,
            previous_role: Secondary,
            current_role: Secondary,
            state: InBuild,
            replication_endpoint: "s".into(),
            ..Default::default()
        },
    ];
    let mut config = original.clone();
    config.replicas.0[1].state = Ready;
    let mut catchup = ConfigurationCompletion {
        unit: body.unit.clone(),
        local: body.replica.clone(),
        replicas: original.replicas.clone(),
        flags: NativeProxyFlags::CATCH_UP,
        error: 0,
    };
    catchup.local.service_endpoint = "service".into();
    let refresh = ConfigurationCompletion {
        flags: NativeProxyFlags::NONE,
        replicas: config.replicas.clone(),
        ..catchup.clone()
    };
    let generation = GenerationNumber::default();
    let mut state = lifecycle::closed_state(body, false);
    state.phase = Phase::Ready;
    state.runtime = Some(RuntimeRegistration::default());
    state.primary_deactivation = Some((config.unit.previous, 20));
    state.configuration = Some(config);
    let pending = Refresh {
        intent: Box::default(),
        original,
        refreshed: false,
        caught_up: None,
    };
    state.pair_recovery = Some(Box::new(PairRecovery {
        generation: generation.clone(),
        work: Round::Refresh(Box::new(pending.clone())),
    }));
    let mut stale = refresh.clone();
    stale.replicas.0[1].instance -= 1;
    assert_eq!(
        state
            .finish_refresh(&pending, &stale, &generation)
            .unwrap()
            .disposition,
        Disposition::IgnoredStale
    );
    for (first, second) in [(&catchup, &refresh), (&refresh, &catchup)] {
        let accepted = state.finish_refresh(&pending, first, &generation).unwrap();
        assert!(accepted.effects.is_empty());
        let Update::Memory(waiting) = accepted.update else {
            panic!("premature commit")
        };
        assert_eq!(waiting.primary_deactivation, state.primary_deactivation);
        assert!(waiting.body.replica.service_endpoint.is_empty());
        let Round::Refresh(held) = &waiting.pair_recovery.as_ref().unwrap().work else {
            unreachable!()
        };
        assert_eq!(
            waiting
                .finish_refresh(held, first, &generation)
                .unwrap()
                .disposition,
            Disposition::IgnoredStale
        );
        let finished = waiting.finish_refresh(held, second, &generation).unwrap();
        let Update::Durable(done) = finished.update else {
            panic!("missing history commit")
        };
        assert_eq!(
            done.primary_deactivation,
            Some((done.body.unit.current, 42))
        );
        assert_eq!(done.body.replica.service_endpoint, "service");
        assert!(matches!(
            finished.effects.as_slice(),
            [Effect::PeerDeactivate { .. }]
        ));
    }
}
