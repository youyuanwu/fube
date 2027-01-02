use super::*;
use crate::protocol::{NativeReplicaRole, NativeReplicaState};
use fube_core::protocol::NativeProxyFlags;
use fube_core::protocol::STATE_CHANGED_ON_DATA_LOSS;
use std::time::Instant;

#[path = "abort_demote.rs"]
mod abort_demote;
#[path = "data_loss.rs"]
mod data_loss;
#[path = "failover_update.rs"]
mod failover_update;
#[path = "redirect.rs"]
mod redirect;
pub use redirect::RedirectEvidence;
#[path = "supersession.rs"]
mod supersession;

const PRIMARY_STEP: i64 = 0x1_0000_0001;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SwapStage {
    Demote,
    AbortDemote,
    DemoteCancelled,
    DemoteCompleted,
    Continue,
    GetLsn,
    DataLoss,
    DataLossDeclared,
    ChangeConfiguration,
    Catchup,
    Deactivate,
    Deactivated,
    Superseded,
    Activate,
    Secondary,
    End,
    Complete,
}
impl SwapStage {
    pub fn retry_pending(self) -> bool {
        !matches!(
            self,
            Self::Complete
                | Self::ChangeConfiguration
                | Self::Superseded
                | Self::DemoteCancelled
                | Self::DemoteCompleted
                | Self::DataLossDeclared
        )
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PrimarySwap {
    pub failover: bool,
    pub intent: Configuration,
    pub body: Configuration,
    pub stage: SwapStage,
    pub error: i64,
    pub forwarded: Option<DoReconfiguration>,
    pub local_progress: Option<Replica>,
    pub remote_progress: Vec<GetLsnReply>,
    pub restarting: Vec<NodeInstance>,
    pub deactivated: Vec<NodeInstance>,
    pub activated: Vec<NodeInstance>,
    pub change: Option<Configuration>,
    pub lsn_reply: Option<GetLsnReply>,
    pub endpoint: EndpointPublishState,
    pub endpoint_available: bool,
    started: Instant,
    rap: Configuration,
    refresh_pending: bool,
}
#[derive(Debug, Clone, PartialEq)]
pub struct ProgressQuery {
    pub source: NodeInstance,
    pub request: AddInstance,
    pub reply: Option<GetLsnReply>,
    pub error: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ForcedDeactivation {
    pub source: NodeInstance,
    pub request: Deactivate,
}

pub(super) fn forced_deactivation_reply(state: &EntityState) -> Option<Effect> {
    let owner = state.forced_deactivation.as_ref()?;
    (state.phase == Phase::Closed).then(|| Effect::PeerDeactivateReply {
        target: owner.source.clone(),
        body: Box::new(DeactivateReply {
            unit: owner.request.configuration.unit.clone(),
            replica: lifecycle::dropped_description(state),
            error: 0,
        }),
    })
}

fn forced_deactivation(
    work: &Submission,
    current: &EntityState,
    admission: &Admission,
    peers: &[NodeInstance],
) -> Result<Option<Transition>> {
    let Kind::Deactivate {
        source,
        generation: header,
    } = &work.kind
    else {
        return Ok(None);
    };
    let request: Deactivate =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid forced Deactivate"))?;
    if !request.force {
        return Ok(None);
    }
    if !peers.contains(source) {
        return Err(Failure::Admission("unbound forced Deactivate source"));
    }
    if !generation(source, source, header, admission)?
        || request
            .configuration
            .unit
            .current
            .older_than(current.body.unit.current)
        || replica(&request.configuration, &admission.local_node)?.instance
            < current.body.replica.instance
    {
        return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
    }
    if !ready(current, admission) {
        return Ok(Some(Transition::ignored(Disposition::IgnoredNotReady)));
    }
    let local = replica(&request.configuration, &admission.local_node)?;
    if current.body.service.persisted
        || request.deactivation != ReplicaDeactivationInfo::default()
        || !local.up
        || local.state != NativeReplicaState::Ready
        || local.current_role != NativeReplicaRole::Secondary
        || local.id != current.body.replica.id
        || local.instance != current.body.replica.instance
        || replica(&request.configuration, source)?.current_role != NativeReplicaRole::Primary
        || request
            .configuration
            .replicas
            .0
            .iter()
            .any(|r| r.previous_role != NativeReplicaRole::None)
        || current
            .progress_query
            .as_ref()
            .is_some_and(|q| q.source != *source || q.request.unit != request.configuration.unit)
        || current.swap.as_ref().is_some_and(|s| {
            !matches!(s.stage, SwapStage::Complete | SwapStage::Superseded)
                && (s.stage != SwapStage::Continue || s.intent.unit != request.configuration.unit)
        })
    {
        return Err(Failure::Admission(
            "forced Deactivate changed the transition owner",
        ));
    }
    let mut intent = request.configuration.clone();
    let (active, removal) = failover_membership(current, &intent.unit)?;
    for r in &mut intent.replicas.0 {
        let previous = replica(active, &r.node)?;
        r.previous_role = if removal {
            previous.previous_role
        } else {
            previous.current_role
        };
        if r.node == *source {
            r.service_endpoint = previous.service_endpoint.clone();
        }
    }
    if abort_demote::primary_return(&intent) {
        abort_demote::validate_survivor_membership(current, source, &intent)?;
    } else if is_failover(&intent) {
        if current.body.replica.current_role != NativeReplicaRole::Secondary
            || current
                .swap
                .as_ref()
                .is_some_and(|s| s.stage == SwapStage::Continue)
        {
            return Err(Failure::Admission("not a failover Secondary"));
        }
        data_loss::validate_peer(&intent, current, source)?;
    } else {
        validate(&intent, current)?;
    }
    let mut state = current.clone();
    state.forced_deactivation = Some(ForcedDeactivation {
        source: source.clone(),
        request,
    });
    let mut body = (*state.body).clone();
    body.unit = intent.unit;
    state.body = Arc::new(body);
    let mut out = vec![];
    lifecycle::start_close(&mut state, CloseMode::Deactivate, work.id, &mut out);
    Ok(Some(lifecycle::changed(state, out, true)))
}

fn deactivation(state: &EntityState) -> Result<ReplicaDeactivationInfo> {
    state
        .primary_deactivation
        .map(|(epoch, catchup_lsn)| ReplicaDeactivationInfo { epoch, catchup_lsn })
        .or_else(|| state.peer_creation.as_ref().map(|p| p.deactivation.clone()))
        .ok_or(Failure::Admission("missing original replica history"))
}

fn failover_membership<'a>(
    state: &'a EntityState,
    unit: &FailoverUnit,
) -> Result<(&'a Configuration, bool)> {
    if let Some(previous) = supersession::previous(state, unit) {
        return Ok((previous, true));
    }
    let completed = reconfiguration::completed_configuration(state);
    if let Some(active) = state.reconfiguration.as_ref().filter(|c| {
        completed.is_none_or(|latest| !c.request.unit.current.older_than(latest.unit.current))
    }) {
        if active.stage != ConfigurationStage::Complete
            && !reconfiguration::secondary_removal_in_progress(state)
        {
            return Err(Failure::Unsupported(
                "failover cannot interrupt this membership change",
            ));
        }
        if active.request.replicas.0.len() >= 2 && retains_removal_pc(unit, active) {
            return Ok((&active.request, true));
        }
    }
    completed
        .filter(|c| c.replicas.0.len() >= 2)
        .map(|c| (c, false))
        .ok_or(Failure::Unsupported(
            "failover requires completed membership or exact Secondary removal",
        ))
}

fn retains_removal_pc(unit: &FailoverUnit, active: &Reconfiguration) -> bool {
    // Local Secondary completion can precede the Primary/FM's final completion.
    active.secondary_loss
        && reconfiguration::secondary_removal(&active.request)
        && (active.stage != ConfigurationStage::Complete
            || unit.previous == active.request.unit.previous)
}

fn failover_epoch(
    unit: &FailoverUnit,
    active: &Configuration,
    retain_pc: bool,
    interrupted: bool,
) -> bool {
    let old = &active.unit;
    unit.previous == if retain_pc { old.previous } else { old.current }
        && unit.current.data_loss == old.current.data_loss
        && unit
            .current
            .configuration
            .checked_sub(old.current.configuration)
            .and_then(|d| d.checked_sub(i64::from(interrupted && !retain_pc)))
            .is_some_and(|d| d > 0 && d % PRIMARY_STEP == 0)
}

fn cold_data_loss(body: &Configuration) -> bool {
    body.service.stateful
        && !body.service.persisted
        && valid_stateful_sizes(&body.service)
        && body.service.target >= 2
        && body.unit.target == body.service.target
        && body.unit.minimum == body.service.minimum
        && body.unit.previous.data_loss < body.unit.current.data_loss
        && body.unit.previous.configuration.checked_add(0x1_0000_0001)
            == Some(body.unit.current.configuration)
        && body.replicas.0.len() >= 2
        && body.replicas.0.len() <= body.unit.target as usize
        && body.replicas.0.iter().filter(|r| r.up).count() == 1
        && body
            .replicas
            .0
            .iter()
            .filter(|r| r.current_role.is_active())
            .count()
            == 1
        && body.replicas.0.iter().any(|r| {
            r.previous_role == NativeReplicaRole::Primary
                && !r.up
                && r.current_role == NativeReplicaRole::None
        })
}

fn validate_cold_data_loss(body: &Configuration, state: &EntityState) -> Result<()> {
    let active = reconfiguration::completed_configuration(state).ok_or(Failure::Unsupported(
        "cold recovery requires completed membership",
    ))?;
    let mut active = reconfiguration::stable(active);
    active
        .replicas
        .0
        .retain(|replica| replica.current_role.is_active());
    if !cold_data_loss(body)
        || body.unit.previous.data_loss.checked_add(1) != Some(body.unit.current.data_loss)
        || body.service != active.service
        || body.unit.previous != active.unit.current
        || body.unit.id != active.unit.id
        || body.unit.consistency != active.unit.consistency
        || body.replicas.0.len() != active.replicas.0.len()
    {
        return Err(Failure::Unsupported(
            "only declared volatile single-Secondary cold data-loss recovery is enabled",
        ));
    }
    for (index, actual) in body.replicas.0.iter().enumerate() {
        let expected = replica(&active, &actual.node)?;
        let mut normalized = actual.clone();
        normalized.previous_role = expected.previous_role;
        normalized.current_role = expected.current_role;
        normalized.up = expected.up;
        normalized.state = expected.state;
        if !same_replica(&normalized, expected)
            || actual.previous_role != expected.current_role
            || !expected.up
            || expected.state != NativeReplicaState::Ready
            || body.replicas.0[..index]
                .iter()
                .any(|r| r.node.id == actual.node.id || r.id == actual.id)
            || if actual.up {
                expected.current_role != NativeReplicaRole::Secondary
                    || actual.current_role != NativeReplicaRole::Primary
                    || actual.state != NativeReplicaState::Ready
            } else {
                !expected.current_role.is_active()
                    || actual.current_role != NativeReplicaRole::None
                    || actual.state != NativeReplicaState::Dropped
            }
        {
            return Err(Failure::Admission(
                "cold recovery changed original member identity or survivor",
            ));
        }
    }
    Ok(())
}

fn is_failover(body: &Configuration) -> bool {
    body.replicas.0.iter().any(|r| {
        r.previous_role == NativeReplicaRole::Primary
            && matches!(
                r.current_role,
                NativeReplicaRole::None | NativeReplicaRole::Secondary
            )
            && !r.up
    })
}

fn validate_failover(body: &Configuration, state: &EntityState, from_peer: bool) -> Result<()> {
    if let Some(previous) = supersession::previous(state, &body.unit) {
        return supersession::validate(previous, body, from_peer);
    }
    if body.unit.current.data_loss != body.unit.previous.data_loss {
        return validate_cold_data_loss(body, state);
    }
    let (active, removal) = failover_membership(state, &body.unit)?;
    let mut stable;
    let old = if !removal {
        stable = reconfiguration::stable(active);
        stable.replicas.0.retain(|r| r.current_role.is_active());
        &stable
    } else {
        active
    };
    // Ordinary failover can also retain the down former Primary to preserve minimum.
    let interrupted = removal || failover_epoch(&body.unit, active, removal, true);
    if body.replicas.0.len() != old.replicas.0.len()
        || body.service != old.service
        || !valid_stateful_sizes(&body.service)
        || body.unit.target != old.unit.target
        || body.unit.minimum != old.unit.minimum
        || body.unit.id != old.unit.id
        || body.unit.consistency != old.unit.consistency
        || !failover_epoch(&body.unit, active, removal, interrupted)
        || (interrupted
            && (body.replicas.0.len() != body.service.target as usize
                || !reconfiguration::secondary_removal(body)
                || body
                    .replicas
                    .0
                    .iter()
                    .filter(|r| r.previous_role.is_active())
                    .count()
                    != body.replicas.0.len()
                || body
                    .replicas
                    .0
                    .iter()
                    .filter(|r| r.current_role.is_active())
                    .count()
                    != body.replicas.0.len() - 1
                || body.replicas.0.iter().filter(|r| !r.up).count() != 2
                || body.service.minimum >= body.service.target))
    {
        return Err(Failure::Unsupported(
            "only unchanged-service no-data-loss Primary failover is enabled",
        ));
    }
    let mut primaries = 0;
    for (i, r) in body.replicas.0.iter().enumerate() {
        let expected = replica(old, &r.node)?;
        let mut normalized = r.clone();
        if from_peer
            && !interrupted
            && r.node != state.body.replica.node
            && failover_update::dropped_successor(expected, r)
        {
            normalized.instance = expected.instance;
            normalized.replication_endpoint = expected.replication_endpoint.clone();
        }
        normalized.previous_role = expected.previous_role;
        normalized.current_role = expected.current_role;
        normalized.up = expected.up;
        normalized.state = expected.state;
        if !same_replica(&normalized, expected)
            || r.previous_role
                != if removal {
                    expected.previous_role
                } else {
                    expected.current_role
                }
            || body.replicas.0[..i]
                .iter()
                .any(|other| other.node.id == r.node.id || other.id == r.id)
            || if expected.current_role == NativeReplicaRole::Primary {
                r.up || r.state
                    != if body.service.persisted {
                        NativeReplicaState::Ready
                    } else {
                        NativeReplicaState::Dropped
                    }
                    || !matches!(
                        r.current_role,
                        NativeReplicaRole::None | NativeReplicaRole::Secondary
                    )
                    || (interrupted && r.current_role != NativeReplicaRole::Secondary)
            } else if removal && expected.current_role == NativeReplicaRole::None {
                r.up || r.state != NativeReplicaState::Dropped
                    || r.current_role != NativeReplicaRole::None
            } else if interrupted {
                if r.up {
                    r.state != NativeReplicaState::Ready
                        || !matches!(
                            r.current_role,
                            NativeReplicaRole::Secondary | NativeReplicaRole::Primary
                        )
                } else {
                    removal
                        || r.state != NativeReplicaState::Dropped
                        || r.current_role != NativeReplicaRole::None
                }
            } else {
                if r.up {
                    r.state != NativeReplicaState::Ready
                        || !matches!(
                            r.current_role,
                            NativeReplicaRole::Secondary | NativeReplicaRole::Primary
                        )
                } else {
                    !matches!(
                        r.state,
                        NativeReplicaState::Ready | NativeReplicaState::Dropped
                    ) || !matches!(
                        r.current_role,
                        NativeReplicaRole::None | NativeReplicaRole::Secondary
                    )
                }
            }
        {
            return Err(Failure::Admission(
                "failover changed original membership or surviving replica identity",
            ));
        }
        primaries += usize::from(r.current_role == NativeReplicaRole::Primary);
    }
    if primaries != 1 {
        return Err(Failure::Admission(
            "failover must have exactly one surviving candidate",
        ));
    }
    Ok(())
}

/// A closed FT remembers its own identity and PC. Only CC advances; the
/// reply uses the requester's instance even if our tombstone is newer.
pub(super) fn inactive_get_lsn(
    bytes: &[u8],
    source: &NodeInstance,
    generation: &GenerationHeader,
    current: Option<&EntityState>,
    admission: &Admission,
    peers: &[NodeInstance],
) -> Result<Transition> {
    peer::admit(
        source,
        generation,
        admission,
        peers.iter().find(|p| *p == source),
    )?;
    if !admission.owner_ready || !admission.node_open {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    if generation.number.older_than(&admission.generation) {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let request: GetLsn = from_slice(bytes).map_err(|_| Failure::Admission("invalid GetLSN"))?;
    if request.unit.id.guid.0 == FM_SERVICE_ID
        || request.unit.id != request.unit.consistency.id
        || request.replica.node != admission.local_node
        || request.replica.id < 0
        || request.replica.instance < 0
        || !request.service.stateful
        || request.service.persisted
        || request.service.group
        || request.service.partitions != 1
        || !valid_stateful_sizes(&request.service)
        || request.unit.target != request.service.target
        || request.unit.minimum != request.service.minimum
    {
        return Err(Failure::Unsupported(
            "expected local volatile GetLSN target",
        ));
    }
    let mut reply = GetLsnReply {
        replica: AddInstanceReply {
            unit: request.unit,
            replica: request.replica,
            error: GET_LSN_NOT_FOUND,
        },
        deactivation: ReplicaDeactivationInfo::default(),
    };
    let update = if let Some(current) = current {
        if current.body.service != request.service
            || current.body.unit.consistency != reply.replica.unit.consistency
        {
            return Err(Failure::Unsupported(
                "closed GetLSN service update is gated",
            ));
        }
        let mut state = current.clone();
        Arc::make_mut(&mut state.body).unit.current = reply.replica.unit.current;
        if state.body.replica.id == reply.replica.replica.id {
            reply.replica = AddInstanceReply {
                unit: state.body.unit.clone(),
                replica: Replica {
                    node: admission.local_node.clone(),
                    id: state.body.replica.id,
                    instance: reply.replica.replica.instance,
                    state: NativeReplicaState::Dropped,
                    ..Replica::default()
                },
                error: 0,
            };
        }
        Update::Durable(state)
    } else {
        Update::None
    };
    Ok(Transition {
        update,
        effects: vec![Effect::PeerGetLsnReply {
            target: source.clone(),
            body: Box::new(reply),
        }],
        disposition: Disposition::Applied,
    })
}

fn progress_query(
    work: &Submission,
    current: &EntityState,
    admission: &Admission,
    peers: &[NodeInstance],
) -> Result<Option<Transition>> {
    if current.swap.as_ref().is_some_and(|s| {
        !matches!(
            s.stage,
            SwapStage::Complete | SwapStage::ChangeConfiguration | SwapStage::Superseded
        ) && !(matches!(work.kind, Kind::GetLsn { .. })
            && matches!(s.stage, SwapStage::Deactivated | SwapStage::Secondary))
    }) {
        return Ok(None);
    }
    match &work.kind {
        Kind::GetLsn {
            source,
            generation: header,
        } => {
            if !peers.contains(source) {
                return Err(Failure::Admission("unbound survivor progress source"));
            }
            if !generation(source, source, header, admission)? {
                return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
            }
            let request: GetLsn = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid failover progress query"))?;
            if current.reconfiguration.as_ref().is_some_and(|c| {
                c.redirected_activation() && c.request.unit.current == request.unit.current
            }) {
                return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
            }
            if current
                .swap
                .as_ref()
                .is_some_and(|s| !s.body.unit.current.older_than(request.unit.current))
            {
                return Ok(None);
            }
            // CopyCCToPC preserves an existing PC, including an unfinished I/S.
            let activating = reconfiguration::pending_idle_activation(current);
            let redirected = abort_demote::redirected_query(current, source, &request);
            let interrupted = supersession::previous(current, &request.unit);
            if interrupted.is_none()
                && current.swap.as_ref().is_some_and(|s| {
                    matches!(
                        s.stage,
                        SwapStage::Deactivated | SwapStage::Secondary | SwapStage::Superseded
                    )
                })
            {
                return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
            }
            let (membership, retain_pc) = match activating.or(redirected).or(interrupted) {
                Some(pending) => (pending, true),
                None => failover_membership(current, &request.unit)?,
            };
            if request.unit.current.older_than(current.body.unit.current) {
                return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
            }
            let candidate = replica(membership, source)?;
            let returning = !retain_pc
                && candidate.current_role == NativeReplicaRole::Primary
                && abort_demote::survivor_epoch(membership, &request.unit);
            if (!returning && candidate.current_role != NativeReplicaRole::Secondary)
                || (interrupted.is_some()
                    && (!candidate.up || candidate.state != NativeReplicaState::Ready))
                || (activating.is_some() && candidate.previous_role != NativeReplicaRole::Secondary)
                || (redirected.is_none()
                    && current.body.replica.current_role != NativeReplicaRole::Secondary)
                || request.replica.node != admission.local_node
                || request.replica.id != current.body.replica.id
                || request.replica.instance != current.body.replica.instance
                || request.service != membership.service
                || request.unit.id != membership.unit.id
                || request.unit.consistency != membership.unit.consistency
                || request.unit.target != membership.unit.target
                || request.unit.minimum != membership.unit.minimum
                || !(redirected.is_some()
                    || failover_epoch(&request.unit, membership, retain_pc, false)
                    || (!retain_pc
                        && !returning
                        && data_loss::refresh_query(current, membership, source, &request))
                    || (membership.replicas.0.len() == membership.service.target as usize
                        && membership.service.minimum < membership.service.target
                        && failover_epoch(&request.unit, membership, retain_pc, true)))
            {
                return Err(Failure::Unsupported(
                    "not the exact original survivor progress query",
                ));
            }
            if let Some(query) = current
                .progress_query
                .as_ref()
                .filter(|q| !q.request.unit.current.older_than(request.unit.current))
            {
                if query.source != *source || query.request != request {
                    return Err(Failure::Unsupported("progress-query supersession is gated"));
                }
                return Ok(Some(Transition {
                    update: Update::None,
                    effects: query.reply.as_ref().map_or_else(
                        || vec![query_effect(current)],
                        |reply| {
                            vec![Effect::PeerGetLsnReply {
                                target: source.clone(),
                                body: Box::new(reply.clone()),
                            }]
                        },
                    ),
                    disposition: Disposition::Applied,
                }));
            }
            let mut state = current.clone();
            if let Some(previous) = interrupted {
                state.swap.as_mut().expect("interrupted promotion").stage = SwapStage::Superseded;
                state.configuration = Some(previous.clone());
            }
            // Keep completed membership as the baseline for the next Activate.
            if state
                .swap
                .as_ref()
                .is_some_and(|s| s.stage == SwapStage::ChangeConfiguration)
            {
                state.swap = None;
            }
            let mut body = (*state.body).clone();
            body.unit = request.unit.clone();
            body.unit.previous = if retain_pc {
                membership.unit.previous
            } else {
                membership.unit.current
            };
            if let Some(configuration) = &mut state.configuration {
                configuration.unit = body.unit.clone();
                for r in &mut configuration.replicas.0 {
                    r.previous_role = if retain_pc {
                        replica(membership, &r.node)?.previous_role
                    } else {
                        r.current_role
                    };
                }
            }
            body.replica.previous_role = if retain_pc {
                replica(membership, &body.replica.node)?.previous_role
            } else {
                body.replica.current_role
            };
            state.body = Arc::new(body);
            state.progress_query = Some(ProgressQuery {
                source: source.clone(),
                request,
                reply: None,
                error: 0,
            });
            let effect = query_effect(&state);
            Ok(Some(lifecycle::changed(state, vec![effect], true)))
        }
        Kind::CompleteStatus if current.progress_query.is_some() => {
            let event: ConfigurationCompletion = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid progress completion"))?;
            let query = current.progress_query.as_ref().expect("query");
            if query.reply.is_some()
                || event.unit != current.body.unit
                || !event.flags.is_empty()
                || !event.replicas.0.is_empty()
                || !same_replica(&event.local, &current.body.replica)
            {
                return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
            }
            if event.error != 0 {
                let mut state = current.clone();
                state.progress_query.as_mut().expect("query").error = event.error;
                return Ok(Some(lifecycle::changed(state, vec![], false)));
            }
            if event.local.first_lsn < 0 || event.local.last_lsn < 0 {
                return Err(Failure::Admission("uninitialized survivor progress"));
            }
            let reply = GetLsnReply {
                replica: AddInstanceReply {
                    unit: event.unit,
                    replica: event.local,
                    error: 0,
                },
                deactivation: deactivation(current)?,
            };
            let mut state = current.clone();
            state.progress_query.as_mut().expect("query").reply = Some(reply.clone());
            state.progress_query.as_mut().expect("query").error = 0;
            Ok(Some(lifecycle::changed(
                state,
                vec![Effect::PeerGetLsnReply {
                    target: query.source.clone(),
                    body: Box::new(reply),
                }],
                true,
            )))
        }
        Kind::Activate {
            source,
            generation: header,
        } if current
            .swap
            .as_ref()
            .is_none_or(|s| s.stage == SwapStage::Complete) =>
        {
            let body: Activate = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid planned activation"))?;
            if let (Some(pending), Some(query)) = (
                reconfiguration::pending_idle_activation(current),
                &current.progress_query,
            ) {
                return reconfiguration::redirect_activation(current, pending, query, source, body)
                    .map(Some);
            }
            let Some(active) = reconfiguration::completed_configuration(current).filter(|c| {
                current.body.replica.current_role == NativeReplicaRole::Secondary
                    && body.configuration.unit.current.configuration & !0xffff_ffff
                        != c.unit.current.configuration & !0xffff_ffff
            }) else {
                return Ok(None);
            };
            if !peers.contains(source) {
                return Err(Failure::Admission("unbound planned activation source"));
            }
            if !generation(source, source, header, admission)? {
                return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
            }
            if body
                .configuration
                .unit
                .current
                .older_than(current.body.unit.current)
            {
                return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
            }
            let primary = replica(&body.configuration, source)?;
            let mut intent = body.configuration.clone();
            for r in &mut intent.replicas.0 {
                if !r.up
                    && r.state == NativeReplicaState::Dropped
                    && r.current_role == NativeReplicaRole::Secondary
                    && r.node != admission.local_node
                {
                    r.up = true;
                    r.state = NativeReplicaState::Ready;
                }
            }
            let mut original_endpoint = primary.clone();
            original_endpoint.service_endpoint = replica(active, source)?.service_endpoint.clone();
            replace(&mut intent, original_endpoint)?;
            validate(&intent, current)?;
            if current.progress_query.as_ref().is_some_and(|query| {
                body.configuration.unit != query.request.unit || *source != query.source
            }) || primary.current_role != NativeReplicaRole::Primary
                || primary.service_endpoint.is_empty()
                || replica(&body.configuration, &admission.local_node)?.current_role
                    != NativeReplicaRole::Secondary
                || body.deactivation.epoch != body.configuration.unit.current
                || body.deactivation.catchup_lsn < 0
            {
                return Err(Failure::Admission(
                    "planned activation requires exact unchanged membership and current history",
                ));
            }
            let mut state = current.clone();
            let mut swap = new_transition(body.configuration, false, SwapStage::Complete);
            swap.body = reconfiguration::stable(&swap.body);
            swap.lsn_reply = current
                .progress_query
                .as_ref()
                .and_then(|query| query.reply.clone());
            state.swap = Some(swap);
            state.primary_deactivation =
                Some((body.deactivation.epoch, body.deactivation.catchup_lsn));
            state.progress_query = None;
            apply(&mut state, &admission.local_node)?;
            let out = effects(&state);
            Ok(Some(lifecycle::changed(state, out, true)))
        }
        Kind::Deactivate {
            source,
            generation: header,
        } if current.progress_query.is_some()
            || current
                .swap
                .as_ref()
                .is_none_or(|s| s.stage == SwapStage::Complete) =>
        {
            if !peers.contains(source) {
                return Err(Failure::Admission("unbound survivor Deactivate source"));
            }
            if !generation(source, source, header, admission)? {
                return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
            }
            let body: Deactivate = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid survivor Deactivate"))?;
            if abort_demote::primary_return(&body.configuration) {
                return abort_demote::survivor_deactivate(current, source, body).map(Some);
            }
            let Some(query) = &current.progress_query else {
                return Ok(None);
            };
            if body
                .configuration
                .unit
                .current
                .older_than(query.request.unit.current)
            {
                return Ok(Some(Transition::ignored(Disposition::IgnoredStale)));
            }
            data_loss::validate_peer(&body.configuration, current, source)?;
            if body.force
                || body.configuration.unit != query.request.unit
                || *source != query.source
                || query.reply.is_none()
                || replica(&body.configuration, source)?.current_role != NativeReplicaRole::Primary
                || !replica(&body.configuration, &admission.local_node)?.up
                || replica(&body.configuration, &admission.local_node)?.current_role
                    != NativeReplicaRole::Secondary
                || body.deactivation.epoch != body.configuration.unit.current
                || body.deactivation.catchup_lsn
                    < query
                        .reply
                        .as_ref()
                        .expect("progress")
                        .replica
                        .replica
                        .last_lsn
            {
                return Err(Failure::Unsupported(
                    "Deactivate requires the exact queried survivor and nondecreasing history",
                ));
            }
            let mut state = current.clone();
            state.swap = Some(new_transition(
                body.configuration,
                true,
                SwapStage::Deactivated,
            ));
            state.primary_deactivation =
                Some((body.deactivation.epoch, body.deactivation.catchup_lsn));
            state.progress_query = None;
            apply(&mut state, &admission.local_node)?;
            let out = effects(&state);
            Ok(Some(lifecycle::changed(state, out, true)))
        }
        _ => Ok(None),
    }
}

fn new_transition(body: Configuration, failover: bool, stage: SwapStage) -> PrimarySwap {
    PrimarySwap {
        failover,
        intent: body.clone(),
        rap: body.clone(),
        body,
        stage,
        error: 0,
        forwarded: None,
        local_progress: None,
        remote_progress: vec![],
        restarting: vec![],
        deactivated: vec![],
        activated: vec![],
        change: None,
        lsn_reply: None,
        endpoint: EndpointPublishState::default(),
        endpoint_available: false,
        started: Instant::now(),
        refresh_pending: false,
    }
}
fn elapsed(swap: &PrimarySwap) -> i64 {
    i64::try_from(swap.started.elapsed().as_nanos() / 100).unwrap_or(i64::MAX)
}

pub(super) fn handles(work: &Submission, state: Option<&EntityState>) -> Result<bool> {
    if matches!(work.kind, Kind::Deactivate { .. }) {
        let body = from_slice::<Deactivate>(&work.bytes)
            .map_err(|_| Failure::Admission("invalid Deactivate"))?;
        if body.force || abort_demote::primary_return(&body.configuration) {
            return Ok(true);
        }
    }
    if state.is_some_and(|s| {
        s.swap
            .as_ref()
            .is_some_and(|s| s.stage == SwapStage::Complete)
    }) {
        let s = state.expect("completed failover");
        let epoch = s.swap.as_ref().expect("swap").body.unit.current;
        let newer = match work.kind {
            Kind::DoReconfiguration { .. } => {
                from_slice::<DoReconfiguration>(&work.bytes)
                    .map_err(|_| Failure::Admission("invalid repair configuration"))?
                    .configuration
                    .unit
                    .current
            }
            Kind::Activate { .. } => {
                from_slice::<Activate>(&work.bytes)
                    .map_err(|_| Failure::Admission("invalid repair activation"))?
                    .configuration
                    .unit
                    .current
            }
            Kind::Deactivate { .. } => {
                from_slice::<Deactivate>(&work.bytes)
                    .map_err(|_| Failure::Admission("invalid repair deactivation"))?
                    .configuration
                    .unit
                    .current
            }
            Kind::ActivateReply { .. }
            | Kind::DeactivateReply { .. }
            | Kind::CompleteConfiguration(_)
            | Kind::RetryConfiguration => s
                .reconfiguration
                .as_ref()
                .map_or(epoch, |c| c.request.unit.current),
            _ => epoch,
        };
        if epoch.older_than(newer)
            && epoch.data_loss == newer.data_loss
            && epoch.configuration & !0xffff_ffff == newer.configuration & !0xffff_ffff
        {
            return Ok(false);
        }
    }
    Ok(match &work.kind {
        Kind::GetLsn { .. }
        | Kind::GetLsnReply { .. }
        | Kind::CompleteStatus
        | Kind::CompleteCancelCatchup(_)
        | Kind::ProxyEndpoint
        | Kind::EndpointReply { .. } => true,
        Kind::DoReconfiguration { .. } => {
            let body: DoReconfiguration = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid swap configuration"))?;
            state.is_some_and(|s| {
                s.swap.is_some()
                    || body.configuration.unit.current.configuration & !0xffff_ffff
                        != s.body.unit.current.configuration & !0xffff_ffff
            })
        }
        Kind::Activate { .. } => {
            let body: Activate = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid swap activation"))?;
            state.is_some_and(|s| {
                s.swap.is_some()
                    || s.progress_query.is_some()
                    || (s.body.replica.current_role == NativeReplicaRole::Secondary
                        && body.configuration.unit.current.configuration & !0xffff_ffff
                            != s.body.unit.current.configuration & !0xffff_ffff)
            })
        }
        Kind::Deactivate { .. }
        | Kind::DeactivateReply { .. }
        | Kind::ActivateReply { .. }
        | Kind::CompleteConfiguration(_)
        | Kind::RetryConfiguration => {
            state.is_some_and(|s| s.swap.is_some() || s.progress_query.is_some())
        }
        _ => false,
    })
}
fn replica<'a>(body: &'a Configuration, node: &NodeInstance) -> Result<&'a Replica> {
    body.replicas
        .0
        .iter()
        .find(|r| &r.node == node)
        .ok_or(Failure::Admission("swap omitted exact replica owner"))
}
fn replace(body: &mut Configuration, value: Replica) -> Result<()> {
    let target = body
        .replicas
        .0
        .iter_mut()
        .find(|r| r.node == value.node)
        .ok_or(Failure::Admission("swap changed replica owner"))?;
    *target = value;
    Ok(())
}
fn apply(state: &mut EntityState, node: &NodeInstance) -> Result<()> {
    let swap = state.swap.as_ref().expect("swap");
    let body = &swap.body;
    if swap.stage != SwapStage::ChangeConfiguration {
        state.body = Arc::new(AddInstance {
            unit: body.unit.clone(),
            service: body.service.clone(),
            replica: replica(body, node)?.clone(),
        });
    }
    state.configuration = Some(if swap.stage == SwapStage::ChangeConfiguration {
        redirect::reverted(body, node)
    } else {
        body.clone()
    });
    state.intermediate_configuration = matches!(
        swap.stage,
        SwapStage::Deactivate | SwapStage::Deactivated | SwapStage::Activate | SwapStage::End
    )
    .then(|| body.clone());
    Ok(())
}
fn generation(
    source: &NodeInstance,
    expected: &NodeInstance,
    header: &GenerationHeader,
    admission: &Admission,
) -> Result<bool> {
    if source != expected || header.for_fm_replica {
        return Err(Failure::Admission("swap source/owner mismatch"));
    }
    if header.number.older_than(&admission.generation) {
        return Ok(false);
    }
    Ok(true)
}
fn same_replica(actual: &Replica, expected: &Replica) -> bool {
    let mut actual = actual.clone();
    actual.first_lsn = expected.first_lsn;
    actual.last_lsn = expected.last_lsn;
    actual.service_endpoint = expected.service_endpoint.clone();
    actual == *expected
}
fn ready(state: &EntityState, admission: &Admission) -> bool {
    state.phase == Phase::Ready
        && state.runtime.is_some()
        && admission.owner_ready
        && admission.node_open
        && admission.node_activated
}
fn validate(body: &Configuration, state: &EntityState) -> Result<()> {
    if state
        .reconfiguration
        .as_ref()
        .is_some_and(|c| c.stage != ConfigurationStage::Complete)
    {
        return Err(Failure::Unsupported(
            "swap cannot interrupt membership changes",
        ));
    }
    let active = reconfiguration::completed_configuration(state).ok_or(Failure::Unsupported(
        "swap requires completed active membership",
    ))?;
    let mut old = reconfiguration::stable(active);
    old.replicas.0.retain(|r| r.current_role.is_active());
    if !matches!((old.unit.target, old.unit.minimum), (2, 1) | (3, 2))
        || body.replicas.0.len() != old.unit.target as usize
        || old.replicas.0.len() != body.replicas.0.len()
        || body.service != old.service
        || body.unit.target != old.unit.target
        || body.unit.minimum != old.unit.minimum
        || body.unit.id != old.unit.id
        || body.unit.consistency != old.unit.consistency
        || body.unit.previous != old.unit.current
        || body.unit.current.data_loss != old.unit.current.data_loss
        || body.unit.current.configuration
            != old
                .unit
                .current
                .configuration
                .checked_add(0x1_0000_0001)
                .ok_or(Failure::Capacity)?
    {
        return Err(Failure::Unsupported(
            "only healthy unchanged-membership 2/1 and 3/2 planned swaps are enabled",
        ));
    }
    if old
        .replicas
        .0
        .iter()
        .filter(|r| r.current_role == NativeReplicaRole::Primary)
        .count()
        != 1
        || body
            .replicas
            .0
            .iter()
            .filter(|r| r.current_role == NativeReplicaRole::Primary)
            .count()
            != 1
    {
        return Err(Failure::Admission(
            "planned swap requires exactly one Primary",
        ));
    }
    for (index, r) in body.replicas.0.iter().enumerate() {
        let expected = replica(&old, &r.node)?;
        let mut normalized = r.clone();
        normalized.previous_role = expected.previous_role;
        normalized.current_role = expected.current_role;
        normalized.first_lsn = expected.first_lsn;
        normalized.last_lsn = expected.last_lsn;
        if r.service_endpoint == expected.service_endpoint
            || (expected.current_role == NativeReplicaRole::Primary
                && r.current_role == NativeReplicaRole::Secondary
                && r.service_endpoint.is_empty())
        {
            normalized.service_endpoint = expected.service_endpoint.clone();
        }
        if normalized != *expected
            || r.previous_role != expected.current_role
            || !matches!(
                expected.current_role,
                NativeReplicaRole::Secondary | NativeReplicaRole::Primary
            )
            || if expected.current_role == NativeReplicaRole::Primary {
                r.current_role != NativeReplicaRole::Secondary
            } else {
                !matches!(
                    r.current_role,
                    NativeReplicaRole::Secondary | NativeReplicaRole::Primary
                )
            }
            || !r.up
            || r.state != NativeReplicaState::Ready
            || body.replicas.0[..index]
                .iter()
                .any(|other| other.node.id == r.node.id || other.id == r.id)
        {
            return Err(Failure::Admission(
                "swap changed original membership/identity/endpoints",
            ));
        }
    }
    Ok(())
}
fn configuration_effect(state: &EntityState, flags: NativeProxyFlags) -> Effect {
    let body = &state.swap.as_ref().expect("swap").rap;
    Effect::UpdateConfiguration {
        body: Box::new(body.clone()),
        local: Box::new(
            replica(body, &state.body.replica.node)
                .expect("local")
                .clone(),
        ),
        flags,
        registration: state.runtime.clone().expect("runtime"),
    }
}
fn query_effect(state: &EntityState) -> Effect {
    Effect::QueryReplicaStatus {
        body: state.body.clone(),
        registration: state.runtime.clone().expect("runtime"),
    }
}

impl EntityState {
    /// Project the completed Primary result without erasing progress needed by later repair.
    pub fn completed_swap_reply(&self) -> Option<ConfigurationReply> {
        let swap = self.swap.as_ref()?;
        if swap.stage != SwapStage::Complete
            || swap.error != 0
            || self.body.replica.current_role != NativeReplicaRole::Primary
            || self.body.unit != swap.body.unit
        {
            return None;
        }
        let mut replicas = swap.body.replicas.clone();
        if swap.ordinary_failover() {
            for r in &mut replicas.0 {
                r.first_lsn = -1;
                r.last_lsn = -1;
            }
        }
        Some(ConfigurationReply {
            unit: swap.body.unit.clone(),
            replicas,
            error: 0,
        })
    }
}

fn get_lsn_request(state: &EntityState, remote: &Replica) -> Effect {
    let swap = state.swap.as_ref().expect("swap");
    Effect::PeerGetLsn {
        target: remote.node.clone(),
        body: Box::new(AddInstance {
            unit: swap.body.unit.clone(),
            service: swap.body.service.clone(),
            replica: Replica {
                node: remote.node.clone(),
                id: remote.id,
                instance: remote.instance,
                ..Replica::default()
            },
        }),
    }
}
fn effects(state: &EntityState) -> Vec<Effect> {
    let swap = state.swap.as_ref().expect("swap");
    let mut result = match swap.stage {
        SwapStage::AbortDemote => vec![Effect::CancelCatchupReplicaSet {
            body: state.body.clone(),
            registration: state.runtime.clone().expect("demoting runtime"),
        }],
        SwapStage::DemoteCancelled | SwapStage::DemoteCompleted | SwapStage::Superseded => vec![],
        SwapStage::DataLoss => vec![Effect::DataLossReport(Box::new(
            swap.data_loss_report().expect("phase 1 data loss"),
        ))],
        SwapStage::DataLossDeclared => vec![],
        SwapStage::Demote | SwapStage::Catchup => {
            vec![configuration_effect(state, NativeProxyFlags::CATCH_UP)]
        }
        SwapStage::Continue => vec![Effect::PeerContinueSwap {
            target: swap
                .body
                .replicas
                .0
                .iter()
                .find(|r| r.current_role == NativeReplicaRole::Primary)
                .expect("new Primary")
                .node
                .clone(),
            body: Box::new(swap.forwarded.clone().expect("demote completion")),
        }],
        SwapStage::GetLsn => {
            let mut work = vec![];
            if swap.local_progress.is_none() {
                work.push(query_effect(state));
            }
            for remote in swap.body.replicas.0.iter().filter(|r| {
                r.node != state.body.replica.node
                    && r.up
                    && r.current_role.is_active()
                    && !swap
                        .remote_progress
                        .iter()
                        .any(|p| p.replica.replica.node == r.node)
            }) {
                work.push(get_lsn_request(state, remote));
            }
            work
        }
        SwapStage::ChangeConfiguration => {
            vec![Effect::ChangeConfiguration(Box::new(
                swap.change.clone().expect("selection"),
            ))]
        }
        SwapStage::Activate => {
            let (epoch, catchup_lsn) = state.primary_deactivation.expect("new Primary history");
            swap.body
                .replicas
                .0
                .iter()
                .filter(|r| {
                    r.current_role == NativeReplicaRole::Secondary
                        && r.up
                        && !swap.restarting.contains(&r.node)
                        && !swap.activated.contains(&r.node)
                })
                .map(|target| Effect::PeerActivate {
                    target: target.node.clone(),
                    body: Box::new(Activate {
                        configuration: swap.body.clone(),
                        deactivation: ReplicaDeactivationInfo { epoch, catchup_lsn },
                    }),
                })
                .collect()
        }
        SwapStage::Deactivate => {
            let (epoch, catchup_lsn) = state.primary_deactivation.expect("new Primary history");
            swap.body
                .replicas
                .0
                .iter()
                .filter(|r| {
                    r.current_role == NativeReplicaRole::Secondary
                        && r.up
                        && !swap.restarting.contains(&r.node)
                        && !swap.deactivated.contains(&r.node)
                })
                .map(|target| Effect::PeerDeactivate {
                    target: target.node.clone(),
                    body: Box::new(Deactivate {
                        configuration: swap.body.clone(),
                        force: false,
                        deactivation: ReplicaDeactivationInfo { epoch, catchup_lsn },
                    }),
                })
                .collect()
        }
        SwapStage::Deactivated => {
            let target = swap
                .body
                .replicas
                .0
                .iter()
                .find(|r| r.current_role == NativeReplicaRole::Primary)
                .expect("new Primary");
            vec![Effect::PeerDeactivateReply {
                target: target.node.clone(),
                body: Box::new(DeactivateReply {
                    unit: state.body.unit.clone(),
                    replica: Replica {
                        node: state.body.replica.node.clone(),
                        id: state.body.replica.id,
                        instance: state.body.replica.instance,
                        ..Replica::default()
                    },
                    error: 0,
                }),
            }]
        }
        SwapStage::Secondary => vec![configuration_effect(state, NativeProxyFlags::NONE)],
        SwapStage::End => vec![configuration_effect(
            state,
            NativeProxyFlags::END_RECONFIGURATION,
        )],
        SwapStage::Complete if state.body.replica.current_role == NativeReplicaRole::Primary => {
            state
                .completed_swap_reply()
                .into_iter()
                .map(Effect::DoReconfigurationReply)
                .collect()
        }
        SwapStage::Complete => vec![Effect::PeerActivateReply {
            target: swap
                .body
                .replicas
                .0
                .iter()
                .find(|r| r.current_role == NativeReplicaRole::Primary)
                .expect("Primary")
                .node
                .clone(),
            body: Box::new(ActivateReply {
                unit: state.body.unit.clone(),
                replica: state.body.replica.clone(),
                error: 0,
            }),
        }],
    };
    if matches!(
        swap.stage,
        SwapStage::Catchup | SwapStage::Deactivate | SwapStage::Activate
    ) {
        for target in &swap.restarting {
            let mut configuration = swap.intent.clone();
            for r in &mut configuration.replicas.0 {
                r.previous_role = NativeReplicaRole::None;
            }
            result.push(Effect::PeerDeactivate {
                target: target.clone(),
                body: Box::new(Deactivate {
                    configuration,
                    force: true,
                    deactivation: ReplicaDeactivationInfo::default(),
                }),
            });
        }
    }
    if swap.refresh_pending {
        result.push(configuration_effect(state, NativeProxyFlags::NONE));
    }
    if swap.endpoint_available {
        result.push(Effect::ReplicaEndpointUpdated(Box::new(
            (*state.body).clone(),
        )));
    }
    result
}
fn advance_get_lsn(state: &mut EntityState, config: &NativeConfig) -> Result<()> {
    let history = deactivation(state)?;
    let swap = state.swap.as_mut().expect("swap");
    let Some(local) = &swap.local_progress else {
        return Ok(());
    };
    let progress: Vec<_> = std::iter::once((local.clone(), history))
        .chain(
            swap.remote_progress
                .iter()
                .filter(|p| p.replica.error == 0 && !p.is_closed())
                .map(|p| (p.replica.replica.clone(), p.deactivation.clone())),
        )
        .collect();
    if progress.iter().any(|(r, h)| {
        r.first_lsn < 0 || r.last_lsn < 0 || h.catchup_lsn < 0 || !swap.accepts_history(h.epoch)
    }) {
        return Err(Failure::Admission("invalid no-data-loss progress/history"));
    }
    match data_loss::quorum(swap, config) {
        data_loss::Quorum::Wait => return Ok(()),
        data_loss::Quorum::Lost => {
            swap.stage = SwapStage::DataLoss;
            return Ok(());
        }
        data_loss::Quorum::Ready => {}
    }
    let latest = progress
        .iter()
        .filter(|(r, h)| r.last_lsn >= h.catchup_lsn)
        .map(|(_, h)| h.epoch.primary())
        .max_by_key(|epoch| (epoch.data_loss, epoch.configuration));
    if latest.is_none() && swap.body.unit.current.data_loss == swap.body.unit.previous.data_loss {
        return Ok(());
    }
    // After declared loss, no survivor may have completed its old catch-up.
    // In that case compare all known LSNs rather than waiting forever.
    let eligible: Vec<_> = progress
        .iter()
        .filter(|(_, h)| latest.is_none_or(|epoch| !h.epoch.primary().older_than(epoch)))
        .collect();
    let highest = eligible
        .iter()
        .map(|(r, _)| r.last_lsn)
        .max()
        .expect("eligible history");
    // A completed GetLSN still counts after a replica goes Down. If only
    // Down replicas have the highest progress, wait rather than lose data.
    let Some(mut candidate) = eligible.iter().find(|(r, _)| r.up && r.last_lsn == highest) else {
        return Ok(());
    };
    if swap.failover && candidate.0.node == local.node {
        let lowest = eligible
            .iter()
            .map(|(r, _)| r.last_lsn)
            .min()
            .expect("eligible");
        if lowest < highest && (local.first_lsn == 0 || local.first_lsn > lowest + 1) {
            for other in &eligible {
                if other.0.up
                    && other.0.last_lsn == highest
                    && other.0.first_lsn > 0
                    && (candidate.0.first_lsn == 0 || other.0.first_lsn < candidate.0.first_lsn)
                {
                    candidate = other;
                }
            }
        }
    }
    let selected = candidate.0.clone();
    let local_node = local.node.clone();
    if !swap.failover && selected.node != local_node {
        return Err(Failure::Admission(
            "forwarded swap candidate must retain the latest eligible progress",
        ));
    }
    for (r, _) in progress {
        replace(&mut swap.body, r.clone())?;
    }
    if selected.node != local_node {
        swap.change = Some(redirect::recommendation(&swap.body, &selected.node));
        swap.stage = SwapStage::ChangeConfiguration;
        let active = if swap.is_primary_return() {
            &swap.body
        } else {
            &state
                .reconfiguration
                .as_ref()
                .expect("completed membership")
                .request
        };
        let original = replica(active, &state.body.replica.node)?.clone();
        state.body = Arc::new(AddInstance {
            unit: swap.intent.unit.clone(),
            replica: Replica {
                previous_role: original.current_role,
                first_lsn: -1,
                last_lsn: -1,
                ..original
            },
            service: active.service.clone(),
        });
    } else {
        swap.restarting = secondary_restarts(swap);
        if swap.body.service.persisted && !swap.restarting.is_empty() {
            return Err(Failure::Unsupported(
                "persisted survivor requires a separate rebuild",
            ));
        }
        swap.project_rap();
        swap.stage = SwapStage::Catchup;
    }
    Ok(())
}

fn secondary_restarts(swap: &PrimarySwap) -> Vec<NodeInstance> {
    let local = swap
        .local_progress
        .as_ref()
        .expect("selected swap candidate");
    swap.body
        .replicas
        .0
        .iter()
        .filter(|r| {
            r.up && r.state == NativeReplicaState::Ready
                && r.current_role == NativeReplicaRole::Secondary
        })
        .filter(|r| {
            swap.remote_progress
                .iter()
                .find(|p| p.replica.replica.node == r.node)
                .is_none_or(|p| {
                    let last = p.replica.replica.last_lsn;
                    p.replica.error == GET_LSN_NOT_FOUND
                        || (last < local.last_lsn
                            && (local.first_lsn == 0 || last < local.first_lsn - 1))
                })
        })
        .map(|r| r.node.clone())
        .collect()
}

fn finish_deactivation(swap: &mut PrimarySwap) {
    let mut members: usize = 0;
    let mut completed = 0;
    for r in &swap.body.replicas.0 {
        if !r.previous_role.is_active() {
            continue;
        }
        members += 1;
        if r.current_role == NativeReplicaRole::Primary
            || r.state == NativeReplicaState::Dropped
            || swap.deactivated.contains(&r.node)
        {
            completed += 1;
        } else if r.up && !swap.restarting.contains(&r.node) {
            return;
        }
    }
    if completed >= members.div_ceil(2) {
        swap.stage = SwapStage::Activate;
        finish_activation(swap);
    }
}

fn finish_restart(swap: &mut PrimarySwap, node: &NodeInstance) -> Result<()> {
    let mut dropped = replica(&swap.body, node)?.clone();
    dropped.up = false;
    dropped.state = NativeReplicaState::Dropped;
    replace(&mut swap.body, dropped)?;
    swap.restarting.retain(|n| n != node);
    match swap.stage {
        SwapStage::Deactivate => finish_deactivation(swap),
        SwapStage::Activate => finish_activation(swap),
        _ => {}
    }
    Ok(())
}

fn finish_activation(swap: &mut PrimarySwap) {
    if swap.restarting.is_empty()
        && swap
            .body
            .replicas
            .0
            .iter()
            .filter(|r| r.up && r.current_role == NativeReplicaRole::Secondary)
            .all(|r| swap.activated.contains(&r.node))
    {
        swap.stage = SwapStage::End;
        swap.refresh_pending = false;
        swap.rap = swap.body.clone();
    }
}

pub(super) fn transition(
    work: &Submission,
    current: Option<&EntityState>,
    admission: &Admission,
    config: &NativeConfig,
    peers: &[NodeInstance],
) -> Result<Transition> {
    if let Kind::GetLsn { source, generation } = &work.kind {
        if current.is_none_or(|s| s.phase == Phase::Closed) {
            return inactive_get_lsn(&work.bytes, source, generation, current, admission, peers);
        }
    }
    let Some(current) = current else {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    };
    if let Some(result) = forced_deactivation(work, current, admission, peers)? {
        return Ok(result);
    }
    if !ready(current, admission) {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    if matches!(work.kind, Kind::CompleteCancelCatchup(_)) {
        return abort_demote::complete(current, &work.bytes);
    }
    if let Some(result) = progress_query(work, current, admission, peers)? {
        return Ok(result);
    }
    let decoded = if matches!(work.kind, Kind::DoReconfiguration { .. }) {
        Some(
            from_slice::<DoReconfiguration>(&work.bytes)
                .map_err(|_| Failure::Admission("invalid Primary transition"))?,
        )
    } else {
        None
    };
    let transition_body = decoded
        .as_ref()
        .map(|b| &b.configuration)
        .or_else(|| current.swap.as_ref().map(|s| &s.intent));
    let incoming_peer = match &work.kind {
        Kind::DoReconfiguration {
            origin: ReconfigurationOrigin::Peer,
            source,
            ..
        } => Some(source),
        Kind::GetLsn { source, .. }
        | Kind::GetLsnReply { source, .. }
        | Kind::Deactivate { source, .. }
        | Kind::DeactivateReply { source, .. }
        | Kind::Activate { source, .. }
        | Kind::ActivateReply { source, .. } => Some(source),
        _ => None,
    };
    let peer = if let Some(source) = incoming_peer {
        peers.iter().find(|p| *p == source)
    } else if peers.len() == 1 {
        peers.first()
    } else {
        transition_body.and_then(|body| {
            body.replicas
                .0
                .iter()
                .find(|r| {
                    r.current_role == NativeReplicaRole::Primary && r.node != admission.local_node
                })
                .or_else(|| {
                    body.replicas.0.iter().find(|r| {
                        r.up && r.current_role.is_active() && r.node != admission.local_node
                    })
                })
                .and_then(|r| peers.iter().find(|p| **p == r.node))
        })
    }
    .or_else(|| {
        if incoming_peer.is_none() {
            peers.first()
        } else {
            None
        }
    })
    .ok_or(Failure::Admission(
        "Primary transition requires an original surviving peer",
    ))?;
    let stale = || Ok(Transition::ignored(Disposition::IgnoredStale));
    let mut state = current.clone();
    match &work.kind {
        Kind::DoReconfiguration {
            origin,
            source,
            generation: header,
        } => {
            let body: DoReconfiguration =
                from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid swap"))?;
            let from_fm = *origin == ReconfigurationOrigin::Fm;
            if !generation(
                source,
                if from_fm { &admission.fm_source } else { peer },
                header,
                admission,
            )? {
                return stale();
            }
            if body
                .configuration
                .unit
                .current
                .older_than(current.body.unit.current)
            {
                return stale();
            }
            let superseding = from_fm
                && current
                    .body
                    .unit
                    .current
                    .older_than(body.configuration.unit.current)
                && is_failover(&body.configuration)
                && supersession::previous(current, &body.configuration.unit).is_some();
            if let Some(swap) = current.swap.as_ref().filter(|s| {
                !superseding
                    && (!matches!(
                        s.stage,
                        SwapStage::Complete | SwapStage::ChangeConfiguration
                    ) || !s
                        .body
                        .unit
                        .current
                        .older_than(body.configuration.unit.current))
            }) {
                if swap.stage == SwapStage::ChangeConfiguration
                    && (!from_fm
                        || body.phase0_duration != i64::MAX
                        || body.configuration != swap.intent)
                {
                    return stale();
                }
                if from_fm
                    && swap.failover
                    && failover_update::stale_instance(swap, &body.configuration)
                {
                    return stale();
                }
                if matches!(
                    swap.stage,
                    SwapStage::DataLoss | SwapStage::DataLossDeclared
                ) {
                    return data_loss::reconfigure(current, swap, body, from_fm);
                }
                if let Some(result) = abort_demote::handle(current, swap, &body, from_fm)? {
                    return Ok(result);
                }
                let expected = if from_fm {
                    &swap.intent
                } else {
                    &swap
                        .forwarded
                        .as_ref()
                        .ok_or(Failure::Unsupported("no continuation"))?
                        .configuration
                };
                if &body.configuration != expected {
                    if !from_fm || !swap.failover || body.phase0_duration != i64::MAX {
                        return Err(Failure::Unsupported("swap supersession is gated"));
                    }
                    if failover_update::apply_losses(&mut state, &body.configuration, config)? {
                        apply(&mut state, &admission.local_node)?;
                        let out = effects(&state);
                        return Ok(lifecycle::changed(state, out, true));
                    }
                }
                let replay = if from_fm
                    && !swap.failover
                    && swap.forwarded.is_some()
                    && replica(&swap.intent, &admission.local_node)?.previous_role
                        == NativeReplicaRole::Primary
                {
                    let mut copy = current.clone();
                    copy.swap.as_mut().expect("swap").stage = SwapStage::Continue;
                    effects(&copy)
                } else {
                    effects(current)
                };
                return Ok(Transition {
                    update: Update::None,
                    effects: replay,
                    disposition: Disposition::Applied,
                });
            }
            if abort_demote::primary_return(&body.configuration) {
                return abort_demote::resume_primary(current, &body, from_fm);
            }
            let failover = is_failover(&body.configuration);
            if failover {
                validate_failover(&body.configuration, current, false)?;
            } else {
                validate(&body.configuration, current)?;
            }
            let local = replica(&body.configuration, &admission.local_node)?;
            if failover {
                if !from_fm
                    || local.previous_role != NativeReplicaRole::Secondary
                    || local.current_role != NativeReplicaRole::Primary
                    || body.phase0_duration != i64::MAX
                {
                    return Err(Failure::Unsupported(
                        "failover requires FM promotion of an original ActiveSecondary",
                    ));
                }
            } else if (from_fm
                && (local.previous_role != NativeReplicaRole::Primary
                    || body.phase0_duration != i64::MAX))
                || (!from_fm
                    && (local.current_role != NativeReplicaRole::Primary
                        || replica(&body.configuration, source)?.previous_role
                            != NativeReplicaRole::Primary
                        || replica(&body.configuration, source)?.current_role
                            != NativeReplicaRole::Secondary
                        || body.phase0_duration <= 0
                        || body.phase0_duration == i64::MAX))
            {
                return Err(Failure::Unsupported(
                    "swap requires old Primary demotion before peer continuation",
                ));
            }
            state.swap = Some(new_transition(
                body.configuration.clone(),
                failover,
                if from_fm && !failover {
                    SwapStage::Demote
                } else {
                    SwapStage::GetLsn
                },
            ));
            state.swap.as_mut().expect("swap").forwarded = (!from_fm).then_some(body);
            state.progress_query = None;
            if failover {
                state.remote_idles.clear();
            }
            if superseding {
                let next = state.swap.as_mut().expect("new promotion");
                for r in &mut next.body.replicas.0 {
                    r.first_lsn = -1;
                    r.last_lsn = -1;
                    r.service_endpoint.clear();
                }
                next.project_rap();
            }
            apply(&mut state, &admission.local_node)?;
        }
        Kind::GetLsn {
            source,
            generation: header,
        } => {
            if !generation(source, peer, header, admission)? {
                return stale();
            }
            let body: GetLsn =
                from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid GetLSN"))?;
            let Some(swap) = &current.swap else {
                return stale();
            };
            if body.unit != swap.intent.unit
                || swap.is_primary_return()
                || body.service != swap.intent.service
                || body.replica.node != admission.local_node
                || body.replica.id != current.body.replica.id
                || body.replica.instance != current.body.replica.instance
                || !matches!(
                    swap.stage,
                    SwapStage::Continue | SwapStage::Secondary | SwapStage::Complete
                )
            {
                return stale();
            }
            let replies = if let Some(reply) = &swap.lsn_reply {
                vec![Effect::PeerGetLsnReply {
                    target: peer.clone(),
                    body: Box::new(reply.clone()),
                }]
            } else {
                vec![query_effect(current)]
            };
            return Ok(Transition {
                update: Update::None,
                effects: replies,
                disposition: Disposition::Applied,
            });
        }
        Kind::CompleteStatus => {
            let body: ConfigurationCompletion = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid status completion"))?;
            let Some(swap) = &current.swap else {
                return stale();
            };
            if !matches!(swap.stage, SwapStage::GetLsn | SwapStage::Continue)
                || body.unit != current.body.unit
                || !body.flags.is_empty()
                || !body.replicas.0.is_empty()
                || !same_replica(&body.local, &current.body.replica)
            {
                return stale();
            }
            state.swap.as_mut().expect("swap").error = body.error;
            if body.error != 0 {
                return Ok(lifecycle::changed(state, vec![], false));
            }
            if body.local.first_lsn < 0 || body.local.last_lsn < 0 {
                return Err(Failure::Admission("uninitialized swap progress"));
            }
            if swap.stage == SwapStage::Continue {
                let (epoch, catchup_lsn) = current
                    .primary_deactivation
                    .ok_or(Failure::Admission("missing old Primary history"))?;
                let reply = GetLsnReply {
                    replica: AddInstanceReply {
                        unit: body.unit,
                        replica: body.local,
                        error: 0,
                    },
                    deactivation: ReplicaDeactivationInfo { epoch, catchup_lsn },
                };
                state.swap.as_mut().expect("swap").lsn_reply = Some(reply.clone());
                return Ok(lifecycle::changed(
                    state,
                    vec![Effect::PeerGetLsnReply {
                        target: peer.clone(),
                        body: Box::new(reply),
                    }],
                    true,
                ));
            }
            replace(
                &mut state.swap.as_mut().expect("swap").body,
                body.local.clone(),
            )?;
            state.swap.as_mut().expect("swap").local_progress = Some(body.local);
            apply(&mut state, &admission.local_node)?;
            advance_get_lsn(&mut state, config)?;
        }
        Kind::GetLsnReply {
            source,
            generation: header,
        } => {
            if !generation(source, peer, header, admission)? {
                return stale();
            }
            let mut body: GetLsnReply =
                from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid GetLSNReply"))?;
            let Some(swap) = current
                .swap
                .as_ref()
                .filter(|s| s.stage == SwapStage::GetLsn)
            else {
                return stale();
            };
            let expected = replica(&swap.body, peer)?;
            // A survivor reports its own PC, not the candidate's requested PC.
            let mut reported_unit = body.replica.unit.clone();
            reported_unit.previous = swap.body.unit.previous;
            if reported_unit != swap.body.unit
                || !expected.up
                || expected.current_role != NativeReplicaRole::Secondary
                || swap
                    .remote_progress
                    .iter()
                    .any(|r| r.replica.replica.node == *peer)
            {
                return stale();
            }
            let remote = &body.replica.replica;
            let identity = Replica {
                node: expected.node.clone(),
                id: expected.id,
                instance: expected.instance,
                ..Replica::default()
            };
            if body.is_closed() {
                if *remote
                    != (Replica {
                        state: NativeReplicaState::Dropped,
                        ..identity
                    })
                    || body.deactivation != ReplicaDeactivationInfo::default()
                {
                    return stale();
                }
                // MarkAsDropped retains the member's roles for quorum counts.
                let mut dropped = expected.clone();
                dropped.up = false;
                dropped.state = NativeReplicaState::Dropped;
                replace(&mut state.swap.as_mut().expect("swap").body, dropped)?;
            } else if body.replica.error == GET_LSN_NOT_FOUND {
                // The wire carries the request echo and invalid (-1) history.
                // SetLSNToUnknown uses the dropped (-2) sentinel locally.
                if (*remote != identity && (swap.failover || !same_replica(remote, expected)))
                    || body.deactivation.epoch != Epoch::default()
                    || !matches!(body.deactivation.catchup_lsn, -1 | -2)
                {
                    return stale();
                }
                body.deactivation.catchup_lsn = -2;
                if remote.last_lsn == -1 {
                    body.replica.replica.first_lsn = -2;
                    body.replica.replica.last_lsn = -2;
                }
            } else if body.replica.error != 0
                || !same_replica(remote, expected)
                || remote.first_lsn < 0
                || remote.last_lsn < 0
                || !swap.accepts_history(body.deactivation.epoch)
                || body.deactivation.catchup_lsn < 0
            {
                return stale();
            }
            state
                .swap
                .as_mut()
                .expect("swap")
                .remote_progress
                .push(body);
            advance_get_lsn(&mut state, config)?;
        }
        Kind::CompleteConfiguration(_) => {
            let body: ConfigurationCompletion = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid swap completion"))?;
            let Some(swap) = &current.swap else {
                return stale();
            };
            let flags = match swap.stage {
                SwapStage::Demote | SwapStage::Catchup => NativeProxyFlags::CATCH_UP,
                SwapStage::Deactivate | SwapStage::Activate if swap.refresh_pending => {
                    NativeProxyFlags::NONE
                }
                SwapStage::Secondary => NativeProxyFlags::NONE,
                SwapStage::End => NativeProxyFlags::END_RECONFIGURATION,
                _ => return stale(),
            };
            let expected = replica(&swap.rap, &admission.local_node)?;
            if body.unit != swap.rap.unit
                || body.flags != flags
                || body.replicas != swap.rap.replicas
                || !same_replica(&body.local, expected)
            {
                return stale();
            }
            let changed = body.error == STATE_CHANGED_ON_DATA_LOSS
                && swap.failover
                && swap.intent.unit.current.data_loss > swap.intent.unit.previous.data_loss
                && swap.stage == SwapStage::Catchup;
            state.swap.as_mut().expect("swap").error = if changed { 0 } else { body.error };
            if body.error != 0 && !changed {
                return Ok(lifecycle::changed(state, vec![], false));
            }
            if swap.refresh_pending {
                state.swap.as_mut().expect("swap").refresh_pending = false;
                return Ok(lifecycle::changed(state, vec![], false));
            }
            let unchanged_primary = swap.is_primary_return() && !swap.failover;
            if (body.local.current_role == NativeReplicaRole::Primary
                && body.local.service_endpoint.is_empty())
                || (body.local.current_role == NativeReplicaRole::Secondary
                    && !body.local.service_endpoint.is_empty())
                || !swap.valid_progress(&body.local, expected)
            {
                return Err(Failure::Admission(
                    "swap RAP completion omitted role endpoint/progress",
                ));
            }
            if swap.stage == SwapStage::Catchup
                && !changed
                && !unchanged_primary
                && swap
                    .local_progress
                    .as_ref()
                    .is_none_or(|p| p.last_lsn != body.local.last_lsn)
            {
                return Err(Failure::Admission(
                    "Primary catch-up changed progress without a data-loss exchange",
                ));
            }
            replace(
                &mut state.swap.as_mut().expect("swap").body,
                body.local.clone(),
            )?;
            match swap.stage {
                SwapStage::Demote => {
                    let s = state.swap.as_mut().expect("swap");
                    s.forwarded = Some(DoReconfiguration {
                        configuration: s.body.clone(),
                        phase0_duration: elapsed(s).clamp(1, i64::MAX - 1),
                    });
                    s.stage = SwapStage::Continue;
                }
                SwapStage::Catchup => {
                    if body.local.last_lsn >= 0 {
                        state.primary_deactivation = Some((body.unit.current, body.local.last_lsn));
                    }
                    let s = state.swap.as_mut().expect("swap");
                    if changed {
                        // OnDataLoss replaced the Primary's state. Even a
                        // caught-up Secondary now needs a fresh build.
                        s.restarting = s
                            .body
                            .replicas
                            .0
                            .iter()
                            .filter(|r| {
                                r.node != admission.local_node
                                    && r.up
                                    && r.state == NativeReplicaState::Ready
                                    && (r.previous_role.is_active() || r.current_role.is_active())
                            })
                            .map(|r| r.node.clone())
                            .collect();
                    }
                    if swap.failover || unchanged_primary {
                        s.stage = SwapStage::Deactivate;
                        finish_deactivation(s);
                    } else {
                        s.stage = SwapStage::Activate;
                        finish_activation(s);
                    }
                }
                _ => {
                    let s = state.swap.as_mut().expect("swap");
                    s.body = reconfiguration::stable(&s.body);
                    if s.failover {
                        s.body.replicas.0.retain(|r| r.current_role.is_active());
                    }
                    s.endpoint.clear(&mut s.endpoint_available);
                    s.stage = SwapStage::Complete;
                }
            }
            apply(&mut state, &admission.local_node)?;
            if state
                .swap
                .as_ref()
                .is_some_and(|s| s.stage == SwapStage::Complete)
                && state.body.replica.current_role == NativeReplicaRole::Primary
            {
                state.fm_primary = !state.body.service.persisted;
            }
        }
        Kind::Activate {
            source,
            generation: header,
        } => {
            if !generation(source, peer, header, admission)? {
                return stale();
            }
            let body: Activate =
                from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid swap Activate"))?;
            let Some(swap) = &current.swap else {
                return stale();
            };
            if replica(&swap.intent, source)?.current_role != NativeReplicaRole::Primary
                || body.configuration.unit != swap.intent.unit
                || body.configuration.service != swap.intent.service
                || body.configuration.replicas.0.len() != swap.intent.replicas.0.len()
                || (swap.is_primary_return() && body.configuration != swap.intent)
                || (!swap.is_primary_return()
                    && body.deactivation.epoch != swap.intent.unit.current)
                || body.deactivation.catchup_lsn < 0
                || (swap.failover && body.deactivation != deactivation(current)?)
            {
                return stale();
            }
            let mut replaced = false;
            for (index, r) in body.configuration.replicas.0.iter().enumerate() {
                if body.configuration.replicas.0[..index]
                    .iter()
                    .any(|other| other.node == r.node)
                {
                    return stale();
                }
                let expected = replica(&swap.rap, &r.node)?;
                if swap.ordinary_failover()
                    && expected.previous_role == NativeReplicaRole::Secondary
                    && r.node != admission.local_node
                    && failover_update::dropped_successor(expected, r)
                {
                    replaced = true;
                    continue;
                }
                let mut actual = r.clone();
                if failover_update::is_loss(expected, r)
                    && (swap.failover || r.state == NativeReplicaState::Dropped)
                    && r.node != admission.local_node
                {
                    actual.up = expected.up;
                    actual.state = expected.state;
                }
                if !same_replica(&actual, expected) {
                    return stale();
                }
            }
            match swap.stage {
                SwapStage::Secondary if replaced => {}
                SwapStage::Secondary | SwapStage::Complete => {
                    return Ok(Transition {
                        update: Update::None,
                        effects: effects(current),
                        disposition: Disposition::Applied,
                    });
                }
                SwapStage::Deactivated if swap.failover => {}
                SwapStage::Continue if !swap.failover => {}
                _ => return stale(),
            }
            let s = state.swap.as_mut().expect("swap");
            s.body = body.configuration.clone();
            s.rap = body.configuration;
            s.stage = if s.failover {
                SwapStage::Secondary
            } else {
                s.body = reconfiguration::stable(&s.body);
                SwapStage::Complete
            };
            state.primary_deactivation =
                Some((body.deactivation.epoch, body.deactivation.catchup_lsn));
            apply(&mut state, &admission.local_node)?;
        }
        Kind::Deactivate {
            source,
            generation: header,
        } => {
            if !generation(source, peer, header, admission)? {
                return stale();
            }
            let body: Deactivate = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid Deactivate retry"))?;
            let Some(swap) = current
                .swap
                .as_ref()
                .filter(|s| s.failover && s.stage == SwapStage::Deactivated)
            else {
                return stale();
            };
            let Ok(losses) = failover_update::losses(&swap.intent, &body.configuration) else {
                return stale();
            };
            if body.force
                || replica(&swap.intent, source)?.current_role != NativeReplicaRole::Primary
                || losses.iter().any(|r| r.node == admission.local_node)
                || deactivation(current)? != body.deactivation
            {
                return stale();
            }
            if losses
                .iter()
                .any(|r| replica(&swap.intent, &r.node).is_ok_and(|old| old.instance < r.instance))
            {
                if !swap.ordinary_failover() {
                    return stale();
                }
                let s = state.swap.as_mut().expect("deactivated");
                s.intent = body.configuration.clone();
                s.body = body.configuration;
                s.project_rap();
                apply(&mut state, &admission.local_node)?;
                let out = effects(&state);
                return Ok(lifecycle::changed(state, out, true));
            }
            return Ok(Transition {
                update: Update::None,
                effects: effects(current),
                disposition: Disposition::Applied,
            });
        }
        Kind::DeactivateReply {
            source,
            generation: header,
        } => {
            if !generation(source, peer, header, admission)? {
                return stale();
            }
            let body: DeactivateReply = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid survivor DeactivateReply"))?;
            if let Some(swap) = current.swap.as_ref().filter(|s| {
                matches!(
                    s.stage,
                    SwapStage::Catchup | SwapStage::Deactivate | SwapStage::Activate
                ) && s.restarting.contains(source)
            }) {
                let remote = replica(&swap.body, source)?;
                if !reconfiguration::matches_deactivate_reply(&body, &swap.body.unit, remote) {
                    return stale();
                }
                finish_restart(state.swap.as_mut().expect("swap"), source)?;
                apply(&mut state, &admission.local_node)?;
                let out = effects(&state);
                return Ok(lifecycle::changed(state, out, true));
            }
            let Some(swap) = current.swap.as_ref().filter(|s| {
                (s.failover || s.is_primary_return()) && s.stage == SwapStage::Deactivate
            }) else {
                return stale();
            };
            let remote = replica(&swap.body, peer)?;
            if !remote.up
                || remote.current_role != NativeReplicaRole::Secondary
                || swap.deactivated.contains(peer)
                || (swap.body.service.persisted
                    && (body.unit != swap.body.unit
                        || body.replica != reconfiguration::identity(remote)))
                || !reconfiguration::matches_deactivate_reply(&body, &swap.body.unit, remote)
            {
                return stale();
            }
            let s = state.swap.as_mut().expect("failover");
            s.deactivated.push(peer.clone());
            finish_deactivation(s);
        }
        Kind::ActivateReply {
            source,
            generation: header,
        } => {
            if !generation(source, peer, header, admission)? {
                return stale();
            }
            let body: ActivateReply = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid swap ActivateReply"))?;
            let Some(swap) = current
                .swap
                .as_ref()
                .filter(|s| s.stage == SwapStage::Activate)
            else {
                return stale();
            };
            let expected = reconfiguration::stable(&swap.body);
            let remote = replica(&expected, peer)?;
            let identity_only =
                reconfiguration::matches_identity_reply(&body, &expected.unit, remote);
            if !remote.up
                || remote.current_role != NativeReplicaRole::Secondary
                || remote.state != NativeReplicaState::Ready
                || swap.restarting.contains(peer)
                || swap.activated.contains(peer)
                || body.error != 0
                || (identity_only && swap.body.service.persisted)
                || (!identity_only
                    && (body.unit != expected.unit
                        || !same_replica(&body.replica, remote)
                        || !swap.valid_progress(&body.replica, remote)
                        || !body.replica.service_endpoint.is_empty()))
            {
                return stale();
            }
            let s = state.swap.as_mut().expect("swap");
            if !identity_only {
                // EndReconfiguration still needs the transition's PC roles.
                let mut reported = body.replica;
                reported.previous_role = replica(&s.intent, peer)?.previous_role;
                replace(&mut s.body, reported)?;
            }
            s.activated.push(peer.clone());
            finish_activation(s);
        }
        Kind::ProxyEndpoint => {
            let body: AddInstance = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid proxy endpoint"))?;
            let ack = Effect::AcknowledgeEndpoint {
                body: Arc::new(body.clone()),
                registration: current.runtime.clone().expect("runtime"),
            };
            let Some(swap) = current.swap.as_ref().filter(|s| {
                s.stage == SwapStage::Catchup
                    && current.body.replica.current_role == NativeReplicaRole::Primary
            }) else {
                return Ok(Transition {
                    update: Update::None,
                    effects: vec![ack],
                    disposition: Disposition::IgnoredStale,
                });
            };
            if body.unit.current != swap.body.unit.current
                || !same_replica(&body.replica, &current.body.replica)
                || body.replica.service_endpoint.is_empty()
            {
                return Ok(Transition {
                    update: Update::None,
                    effects: vec![ack],
                    disposition: Disposition::IgnoredStale,
                });
            }
            let s = state.swap.as_mut().expect("swap");
            let mut local = current.body.replica.clone();
            local.service_endpoint = body.replica.service_endpoint;
            replace(&mut s.body, local)?;
            s.endpoint.endpoint_updated(
                elapsed(s),
                config.node(NodeProperty::EndpointPublishTimeoutTicks),
                &mut s.endpoint_available,
            );
            apply(&mut state, &admission.local_node)?;
            let mut out = vec![ack];
            if state.swap.as_ref().expect("swap").endpoint_available {
                out.push(Effect::ReplicaEndpointUpdated(Box::new(
                    (*state.body).clone(),
                )));
            }
            return Ok(lifecycle::changed(state, out, true));
        }
        Kind::EndpointReply {
            source,
            generation: header,
        } => {
            if !generation(source, &admission.fm_source, header, admission)? {
                return stale();
            }
            let body: AddInstanceReply =
                from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid endpoint ACK"))?;
            if body.unit != current.body.unit
                || body.replica != current.body.replica
                || body.error != 0
            {
                return stale();
            }
            let s = state
                .swap
                .as_mut()
                .ok_or(Failure::Unsupported("no endpoint publication"))?;
            s.endpoint.acknowledge(&mut s.endpoint_available);
            return Ok(lifecycle::changed(state, vec![], true));
        }
        Kind::RetryConfiguration => {
            let Some(s) = &mut state.swap else {
                return stale();
            };
            if !s.stage.retry_pending() {
                return stale();
            }
            s.endpoint.timer(
                elapsed(s),
                config.node(NodeProperty::EndpointPublishTimeoutTicks),
                &mut s.endpoint_available,
            );
            if s.stage == SwapStage::GetLsn {
                advance_get_lsn(&mut state, config)?;
            }
            if state.swap == current.swap {
                return Ok(Transition {
                    update: Update::None,
                    effects: effects(current),
                    disposition: Disposition::Applied,
                });
            }
        }
        _ => unreachable!(),
    }
    apply(&mut state, &admission.local_node)?;
    let out = effects(&state);
    Ok(lifecycle::changed(state, out, true))
}
