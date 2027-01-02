//! Persisted StandBy promotion and Idle admission. FM supplies intent, not progress or endpoints.
use super::*;
use ConfigurationStage::{Catchup, Complete, End, Status};

pub(super) fn validate_intent(body: &AddInstance, request: &DoReconfiguration) -> Result<()> {
    let config = &request.configuration;
    let [member] = config.replicas.0.as_slice() else {
        return Err(Failure::Unsupported("expected singleton Primary"));
    };
    let mut expected = body.unit.clone();
    expected.previous = expected.current;
    expected.current.configuration = expected
        .current
        .configuration
        .checked_add(0x1_0000_0001)
        .ok_or(Failure::Capacity)?;
    let local = &body.replica;
    if request.phase0_duration != i64::MAX
        || config.unit != expected
        || config.unit.minimum != 1
        || config.unit.consistency.kind != NativePartitionKind::Singleton
        || config.service.partitions != 1
        || config.service != body.service
        || member.node != local.node
        || member.id != local.id
        || member.instance != local.instance
        || member.version != local.version
        || !member.up
        || member.previous_role != NativeReplicaRole::Primary
        || member.current_role != NativeReplicaRole::Primary
        || member.state != NativeReplicaState::InBuild
    {
        return Err(Failure::Unsupported(
            "not a persisted StandBy Primary promotion",
        ));
    }
    Ok(())
}

/// Apply an already correlated, successful RAP result to a proposal, never the FM vector.
pub(super) fn apply_result(
    body: &mut AddInstance,
    r: &Replica,
    next: ConfigurationStage,
) -> Result<()> {
    let local = &body.replica;
    if r.first_lsn < 0
        || r.last_lsn < 0
        || (r.state != local.state && r.state != NativeReplicaState::Ready)
        || (next != Catchup
            && (r.last_lsn != local.last_lsn
                || r.service_endpoint.is_empty()
                || r.replication_endpoint.is_empty()))
        || (next == Complete
            && (r.service_endpoint != local.service_endpoint
                || r.replication_endpoint != local.replication_endpoint))
    {
        return Err(Failure::Admission(
            "invalid persisted Primary progress or endpoint",
        ));
    }
    if next == Catchup {
        body.replica.state = NativeReplicaState::InBuild;
        body.replica.first_lsn = r.first_lsn;
        body.replica.last_lsn = r.last_lsn;
    } else {
        body.replica = r.clone();
        body.replica.state = NativeReplicaState::Ready;
        if next == Complete {
            body.replica.previous_role = NativeReplicaRole::None;
            body.unit.previous = Epoch::default();
        }
    }
    Ok(())
}

impl EntityState {
    pub fn persisted_membership(&self) -> Option<&Configuration> {
        self.configuration.as_ref().filter(|c| {
            if !self.body.service.persisted {
                return false;
            }
            if self.body.unit.target == 3 {
                return matches!(c.replicas.0.len(), 2 | 3)
                    && c.replicas.0.iter().all(|r| {
                        r.current_role.is_active()
                            || (c.unit.previous != Epoch::default()
                                && r.previous_role == NativeReplicaRole::Primary
                                && r.current_role == NativeReplicaRole::None
                                && !r.up)
                    });
            }
            c.replicas.0.len() == 2
                && c.replicas.0.iter().all(|r| {
                    r.current_role.is_active()
                        // The PC-only peer survives the loss of the volatile
                        // failover round, including Restart and host teardown.
                        || (c.unit.previous != Epoch::default()
                            && self.body.replica.previous_role == NativeReplicaRole::Secondary
                            && self.body.replica.current_role == NativeReplicaRole::Primary
                            && r.node != self.body.replica.node
                            && r.previous_role == NativeReplicaRole::Primary
                            && r.current_role == NativeReplicaRole::None)
                        || (r.node == self.body.replica.node
                            && c.unit.previous != Epoch::default()
                            && r.previous_role.is_active()
                            && r.current_role == NativeReplicaRole::Idle)
                })
        })
    }

    fn idle_admission(&self, request: &DoReconfiguration) -> Option<(AddInstance, Vec<Replica>)> {
        if !self.persisted_build_primary() {
            return None;
        }
        let mut idles = self
            .remote_idles
            .iter()
            .map(|slot| {
                slot.add_reply()
                    .filter(|reply| reply.error == 0)
                    .map(|r| r.replica)
            })
            .collect::<Option<Vec<_>>>()?;
        if let Some(base) = self.quorum_repair_base() {
            if idles.len() != 1 {
                return None;
            }
            let retained = base
                .replicas
                .0
                .iter()
                .find(|r| r.current_role == NativeReplicaRole::Secondary)?;
            idles.insert(0, retained.clone());
        }
        let local = replica_upload::admit_idles(&self.body, &mut idles, request).ok()?;
        Some((local, idles))
    }

    pub fn accepts_persisted_promotion(&self, request: &DoReconfiguration) -> bool {
        let body = &self.body;
        self.phase == Phase::Ready
            && self.runtime.is_some()
            && self.usage.is_some()
            && body.service.persisted
            && body.replica.up
            && body.replica.current_role == NativeReplicaRole::Primary
            && request.phase0_duration == i64::MAX
            && match &self.reconfiguration {
                Some(active) => {
                    active.request == request.configuration
                        || self.idle_admission(request).is_some()
                }
                None if body.unit.target == 3 => self.idle_admission(request).is_some(),
                None => {
                    matches!(body.unit.target, 1 | 2)
                        && self.persisted_membership().is_none()
                        && body.replica.state == NativeReplicaState::StandBy
                        && validate_intent(body, request).is_ok()
                }
            }
    }
}

pub(super) fn commit(mut state: EntityState) -> Transition {
    let mut configuration = Configuration {
        unit: state.body.unit.clone(),
        service: state.body.service.clone(),
        ..Default::default()
    };
    configuration.replicas.0.push(state.body.replica.clone());
    if state.persisted_failover_pending() {
        let request = &state.reconfiguration.as_ref().unwrap().request;
        configuration.replicas.0.push(request.replicas.0[1].clone());
    }
    state.configuration = Some(configuration);
    let effects = reconfiguration::pending_effects(&state);
    lifecycle::changed(state, effects, true)
}

pub(super) fn acknowledge_endpoint(
    work: &Submission,
    state: &EntityState,
    unit: &FailoverUnit,
    catching_up: bool,
) -> Result<Transition> {
    let local = &state.body.replica;
    let update: AddInstance =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid proxy endpoint"))?;
    if &update.unit != unit
        || update.service != state.body.service
        || update.replica.node != local.node
        || update.replica.id != local.id
        || update.replica.instance != local.instance
        || update.replica.current_role != NativeReplicaRole::Primary
        || update.replica.service_endpoint.is_empty()
        || update.replica.replication_endpoint != local.replication_endpoint
        || (!catching_up && update.replica.service_endpoint != local.service_endpoint)
    {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    // Acknowledge RAP's notification without publishing an early FM result.
    Ok(Transition {
        update: Update::None,
        disposition: Disposition::Applied,
        effects: vec![Effect::AcknowledgeEndpoint {
            body: Arc::new(update),
            registration: state.runtime.clone().expect("open Primary"),
        }],
    })
}

pub(super) fn transition(
    work: &Submission,
    current: &EntityState,
    admission: &Admission,
) -> Result<Transition> {
    let stale = || Ok(Transition::ignored(Disposition::IgnoredStale));
    if current.runtime.is_none() {
        return stale();
    }
    if current.phase != Phase::Ready || !current.body.replica.up {
        return stale();
    }
    if !admission.node_open
        || !admission.owner_ready
        || !admission.node_activated
        || admission.fabric_upgrading
    {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    let retry = || {
        Ok(Transition {
            update: Update::None,
            effects: reconfiguration::pending_effects(current),
            disposition: Disposition::Applied,
        })
    };
    if let Kind::DoReconfiguration {
        origin,
        source,
        generation,
    } = &work.kind
    {
        if *origin != ReconfigurationOrigin::Fm
            || *source != admission.fm_source
            || generation.for_fm_replica
            || generation.number != admission.generation
        {
            return Err(Failure::Admission(
                "expected current ordinary FM for persisted promotion",
            ));
        }
        let request: DoReconfiguration =
            from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid DoReconfiguration"))?;
        if let Some((local, remotes)) = current.idle_admission(&request) {
            let mut state = current.clone();
            let mut configuration = request.configuration.clone();
            configuration.replicas.0 = vec![local.replica.clone()];
            configuration.replicas.0.extend(remotes);
            state.body = Arc::new(local);
            state.configuration = Some(configuration);
            state.remote_idles.clear();
            state.reconfiguration = Some(Reconfiguration {
                request: request.configuration,
                stage: Catchup,
                error: 0,
                secondary_loss: false,
                history: vec![],
                activated: vec![],
                deactivated: vec![],
            });
            let effects = reconfiguration::pending_effects(&state);
            return Ok(lifecycle::changed(state, effects, true));
        }
        if !current.accepts_persisted_promotion(&request) {
            return stale();
        }
        if current.reconfiguration.is_some() {
            return retry();
        }
        let mut state = current.clone();
        lifecycle::mutate_body(&mut state, |body| {
            body.unit = request.configuration.unit.clone();
            body.replica.previous_role = NativeReplicaRole::Primary;
        });
        state.reconfiguration = Some(Reconfiguration {
            request: request.configuration,
            stage: Status,
            error: 0,
            secondary_loss: false,
            history: vec![],
            activated: vec![],
            deactivated: vec![],
        });
        return Ok(commit(state));
    }
    if current.persisted_build_primary() && matches!(work.kind, Kind::CompleteConfiguration(_)) {
        return peer::refresh_build(work, current);
    }
    let Some(active) = &current.reconfiguration else {
        return stale();
    };
    let body = &current.body;
    let local = &body.replica;
    if matches!(work.kind, Kind::ProxyEndpoint) {
        if active.stage == Status {
            return stale();
        }
        return acknowledge_endpoint(work, current, &active.request.unit, active.stage == Catchup);
    }
    if active.stage == Complete {
        return stale();
    }
    if matches!(work.kind, Kind::RetryConfiguration) {
        return retry();
    }
    let reply: ConfigurationCompletion = from_slice(&work.bytes)
        .map_err(|_| Failure::Admission("invalid persisted promotion completion"))?;
    let r = &reply.local;
    if reply.unit != body.unit
        || r.node != local.node
        || r.id != local.id
        || r.instance != local.instance
        || !r.up
        || r.version != local.version
        || r.current_role != local.current_role
        || r.previous_role != local.previous_role
    {
        return stale();
    }
    let failover = current.persisted_failover_pending();
    let exact = current
        .configuration
        .as_ref()
        .is_some_and(|c| c.replicas == reply.replicas);
    let next = match (&work.kind, active.stage) {
        (Kind::CompleteStatus, Status)
            if failover && reply.flags.is_empty() && reply.replicas.0.is_empty() =>
        {
            Catchup
        }
        (Kind::CompleteStandbyStatus, Status)
            if !failover && reply.flags.is_empty() && reply.replicas.0.is_empty() =>
        {
            Catchup
        }
        (Kind::CompleteConfiguration(_), Catchup)
            if exact && reply.flags == NativeProxyFlags::CATCH_UP =>
        {
            End
        }
        (Kind::CompleteConfiguration(_), End)
            if exact && reply.flags == NativeProxyFlags::END_RECONFIGURATION =>
        {
            Complete
        }
        _ => return stale(),
    };
    let mut state = current.clone();
    let config = state.reconfiguration.as_mut().unwrap();
    config.error = reply.error;
    if reply.error != 0 {
        return Ok(lifecycle::changed(state, vec![], false));
    }
    config.stage = next;
    if failover
        && next == Catchup
        && state
            .primary_deactivation
            .is_none_or(|(_, floor)| r.last_lsn < floor)
    {
        return Err(Failure::Admission(
            "persisted survivor is below the catch-up floor",
        ));
    }
    apply_result(Arc::make_mut(&mut state.body), r, next)?;
    if failover && next == Catchup {
        // Status supplies progress, not completion of an InBuild promotion.
        Arc::make_mut(&mut state.body).replica.state = local.state;
    }
    if next == End {
        state.primary_deactivation = Some((body.unit.current, r.last_lsn));
    }
    Ok(commit(state))
}
