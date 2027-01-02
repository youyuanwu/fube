//! Phase 3 history confirmation and Phase 4 activation of a rebuilt pair.
use super::*;
use NativeReplicaState::Ready;

impl PersistedPeer {
    pub fn validate_rejoin_activation(&self, idle: &AddInstance, request: &Activate) -> Result<()> {
        if !interrupted_secondary(idle) {
            return Err(Failure::Admission("expected an opened rejoin Idle"));
        }
        let config = Configuration {
            unit: idle.unit.clone(),
            service: idle.service.clone(),
            replicas: fubst::serde::ObjectArray(vec![self.remote.clone(), idle.replica.clone()]),
        };
        if !matches_rejoin_activation(&config, &self.history, request) {
            return Err(Failure::Admission("unexpected rejoin Activate"));
        }
        Ok(())
    }
}

fn matches_rejoin_activation(
    config: &Configuration,
    history: &ReplicaDeactivationInfo,
    request: &Activate,
) -> bool {
    let mut expected = reconfiguration::stable(config);
    expected.replicas.0[1].current_role = Secondary;
    expected.replicas.0[1].state = Ready;
    request.configuration == expected && request.deactivation == *history
}

impl EntityState {
    pub(super) fn matches_new_history(
        confirmed: &Deactivate,
        config: &Configuration,
        history: &ReplicaDeactivationInfo,
    ) -> bool {
        if history.epoch != config.unit.current {
            return false;
        }
        if confirmed.deactivation.epoch == config.unit.current {
            return confirmed.configuration == *config && confirmed.deactivation == *history;
        }
        let [primary, _] = config.replicas.0.as_slice() else {
            return false;
        };
        let mut expected = confirmed.configuration.clone();
        let candidate = &mut expected.replicas.0[0];
        // Only catch-up may publish the service address and advance history.
        if primary.service_endpoint.is_empty()
            || primary.first_lsn < 0
            || history.catchup_lsn != candidate.last_lsn
        {
            return false;
        }
        candidate.state = Ready;
        candidate.first_lsn = primary.first_lsn;
        candidate
            .service_endpoint
            .clone_from(&primary.service_endpoint);
        expected == *config
    }

    pub fn accepts_recovery_activation(&self, request: &Activate) -> bool {
        match self.pair_recovery.as_ref().map(|r| &r.work) {
            Some(Round::Idle(build)) if self.body.unit.previous == self.body.unit.current => {
                let Some(config) = self.configuration.as_ref() else {
                    return false;
                };
                matches_rejoin_activation(config, &build.request.deactivation, request)
            }
            Some(Round::Confirmed(old)) => {
                Self::matches_new_history(old, &request.configuration, &request.deactivation)
            }
            Some(Round::Activating(old) | Round::Active(old)) => old.as_ref() == request,
            _ => false,
        }
    }

    pub(super) fn activation_step(
        &self,
        work: &Submission,
        binding: &PairBinding,
        generation: &GenerationNumber,
    ) -> Result<Transition> {
        let stale = || Ok(Transition::ignored(Disposition::IgnoredStale));
        let Some(active) = self.pair_recovery.as_ref().map(|r| &r.work) else {
            return stale();
        };
        let mut body = (*self.body).clone();
        let mut member = storage_load::live_membership(self)?;
        let peer = |source: &NodeInstance, header: &GenerationHeader| {
            *source == binding.peer.node && !header.for_fm_replica && header.number == *generation
        };
        let next = match &work.kind {
            Kind::Activate {
                source,
                generation: header,
            } if peer(source, header) => {
                let request: Activate = from_slice(&work.bytes)
                    .map_err(|_| Failure::Admission("invalid recovery Activate"))?;
                if !self.accepts_recovery_activation(&request) {
                    return stale();
                }
                if matches!(active, Round::Activating(_) | Round::Active(_)) {
                    return Ok(Transition {
                        update: Update::None,
                        effects: self.pair_recovery_actions(generation).unwrap_or_default(),
                        disposition: Disposition::Applied,
                    });
                }
                // Like native Activate, install the exact new history even if
                // the Phase 3 Deactivate was overtaken by a delayed Phase 2 ACK.
                member.history = request.deactivation.clone();
                member.remote = request.configuration.replicas.0[0].clone();
                member.intermediate = Epoch::default();
                body.unit = request.configuration.unit.clone();
                body.replica = request.configuration.replicas.0[1].clone();
                Round::Activating(Box::new(request))
            }
            Kind::ActivateReply {
                source,
                generation: header,
            } if peer(source, header) => {
                let Round::Candidate(intent, Stage::Activate) = active else {
                    return stale();
                };
                let reply: ActivateReply = from_slice(&work.bytes)
                    .map_err(|_| Failure::Admission("invalid recovery ActivateReply"))?;
                let stable = reconfiguration::stable(self.configuration.as_ref().expect("pair"));
                if reply.error != 0
                    || reply.unit != stable.unit
                    || reply.replica != stable.replicas.0[1]
                {
                    return stale();
                }
                member.unconfirmed_peer = None;
                Round::Candidate(intent.clone(), Stage::End)
            }
            _ => return stale(),
        };
        self.advance_pair(body, member, next, generation, true)
    }

    pub(super) fn finish_activation(
        &self,
        active: &Round,
        reply: &ConfigurationCompletion,
        generation: &GenerationNumber,
    ) -> Result<Transition> {
        let config = self.configuration.as_ref().expect("pending pair update");
        let (flags, next) = match active {
            Round::Activating(request) => (NativeProxyFlags::NONE, Round::Active(request.clone())),
            Round::Candidate(intent, Stage::End) => (
                NativeProxyFlags::END_RECONFIGURATION,
                Round::Candidate(intent.clone(), Stage::Complete),
            ),
            _ => unreachable!(),
        };
        let local = &self.body.replica;
        let r = &reply.local;
        if reply.flags != flags
            || reply.replicas != config.replicas
            || reply.error != 0
            || r.state != Ready
            || r.replication_endpoint != local.replication_endpoint
            || r.service_endpoint != local.service_endpoint
            || (local.current_role == Primary && r.last_lsn != local.last_lsn)
        {
            return Ok(Transition::ignored(Disposition::IgnoredStale));
        }
        let mut body = (*self.body).clone();
        body.unit.previous = Epoch::default();
        body.replica.previous_role = NativeReplicaRole::None;
        let mut member = storage_load::live_membership(self)?;
        member.remote.previous_role = NativeReplicaRole::None;
        member.intermediate = Epoch::default();
        self.advance_pair(body, member, next, generation, true)
    }
}

#[test]
fn only_the_exact_successful_role_completion_releases_a_durable_reply() {
    let replica = |id: u8, role| Replica {
        node: NodeInstance {
            id: [id; 16],
            instance: 2,
        },
        id: i64::from(id),
        instance: 3,
        current_role: role,
        previous_role: role,
        replication_endpoint: format!("remote-{id}"),
        ..Replica::default()
    };
    let mut primary = replica(1, Primary);
    primary.service_endpoint = "service".into();
    primary.last_lsn = 42;
    let secondary = replica(2, Secondary);
    let mut config = Configuration::default();
    config.unit.previous = Epoch {
        configuration: 0x1_0000_0001,
        data_loss: 1,
    };
    config.unit.current = Epoch {
        configuration: 0x2_0000_0002,
        data_loss: 1,
    };
    config.unit.target = 2;
    config.unit.minimum = 1;
    config.service.stateful = true;
    config.service.persisted = true;
    config.service.target = 2;
    config.service.minimum = 1;
    config.replicas.0 = vec![primary.clone(), secondary.clone()];
    for (local, active, flags) in [
        (
            secondary,
            Round::Activating(Box::default()),
            NativeProxyFlags::NONE,
        ),
        (
            primary,
            Round::Candidate(Box::default(), Stage::End),
            NativeProxyFlags::END_RECONFIGURATION,
        ),
    ] {
        let mut state = lifecycle::closed_state(
            AddInstance {
                unit: config.unit.clone(),
                service: config.service.clone(),
                replica: local.clone(),
            },
            false,
        );
        state.phase = Phase::Ready;
        state.runtime = Some(RuntimeRegistration::default());
        state.primary_deactivation = Some((config.unit.current, 42));
        state.configuration = Some(config.clone());
        if local.current_role == Primary {
            state.intermediate_configuration = Some(config.clone());
        }
        let reply = ConfigurationCompletion {
            unit: config.unit.clone(),
            local,
            replicas: config.replicas.clone(),
            flags,
            error: 0,
        };
        let finish = |r: &ConfigurationCompletion| {
            state
                .finish_activation(&active, r, &GenerationNumber::default())
                .unwrap()
        };
        for change in [
            |r: &mut ConfigurationCompletion| r.error = -1,
            |r: &mut ConfigurationCompletion| r.flags = NativeProxyFlags::CATCH_UP,
            |r: &mut ConfigurationCompletion| r.replicas.0[1].instance -= 1,
            |r: &mut ConfigurationCompletion| r.local.replication_endpoint.clear(),
        ] {
            let mut stale = reply.clone();
            change(&mut stale);
            let rejected = finish(&stale);
            assert!(matches!(rejected.update, Update::None));
            assert!(rejected.effects.is_empty());
        }
        let completed = finish(&reply);
        let Update::Durable(stable) = completed.update else {
            panic!("missing stable membership commit")
        };
        assert_eq!(
            stable.configuration.unwrap(),
            reconfiguration::stable(&config)
        );
        assert!(stable.intermediate_configuration.is_none());
        assert!(matches!(
            (reply.local.current_role, completed.effects.as_slice()),
            (Primary, [Effect::DoReconfigurationReply(_)])
                | (Secondary, [Effect::PeerActivateReply { .. }])
        ));
    }
}
