use super::*;
use crate::protocol::{NativeReplicaRole, NativeReplicaState};
use fube_core::protocol::NativeProxyFlags;
use fubst::serde::ObjectArray;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigurationStage {
    Status,
    Catchup,
    Deactivate,
    Deactivated,
    Retiring,
    Activate,
    End,
    Secondary,
    Complete,
}
#[derive(Debug, Clone, PartialEq)]
pub struct Reconfiguration {
    pub request: Configuration,
    pub secondary_loss: bool,
    pub stage: ConfigurationStage,
    pub error: i64,
    pub history: Vec<Configuration>,
    pub deactivated: Vec<NodeInstance>,
    pub activated: Vec<NodeInstance>,
}
impl Reconfiguration {
    pub(super) fn redirected_activation(&self) -> bool {
        self.request.unit.previous.primary() != self.request.unit.current.primary()
            && matches!(
                self.stage,
                ConfigurationStage::Secondary | ConfigurationStage::Complete
            )
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigurationCompletion {
    pub unit: FailoverUnit,
    pub local: Replica,
    pub replicas: ObjectArray<Vec<Replica>>,
    pub flags: NativeProxyFlags,
    pub error: i64,
}

pub fn secondary_service(old: &Service, new: &Service) -> bool {
    let mut expected = old.clone();
    expected.target = if old.target == 1 { 2 } else { 1 };
    let Some(version) = old.update_version.checked_add(1) else {
        return false;
    };
    expected.update_version = version;
    if matches!(old.target, 1 | 2) && old.minimum == 1 && *new == expected {
        return true;
    }
    expected.target = 3;
    expected.minimum = 2;
    old.target == 1 && old.minimum == 1 && *new == expected
}
pub fn retired_configuration(state: &EntityState) -> bool {
    state.reconfiguration.as_ref().is_some_and(|config| {
        config.stage == ConfigurationStage::Complete && config.request.unit.target == 1
    })
}
pub(super) fn secondary_removal(body: &Configuration) -> bool {
    let removed = body
        .replicas
        .0
        .iter()
        .filter(|r| {
            r.previous_role == NativeReplicaRole::Secondary
                && r.current_role == NativeReplicaRole::None
                && !r.up
                && r.state == NativeReplicaState::Dropped
        })
        .count();
    removed == 1
        || (removed == 0
            && body.replicas.0.len() == body.unit.minimum as usize
            && body.replicas.0.iter().all(|r| r.current_role.is_active())
            && body
                .replicas
                .0
                .iter()
                .filter(|r| {
                    r.previous_role == NativeReplicaRole::Secondary
                        && r.current_role == NativeReplicaRole::Secondary
                        && !r.up
                        && r.state == NativeReplicaState::Dropped
                })
                .count()
                == 1)
}

fn fenced_replacement(old: &Replica, fresh: &Replica) -> bool {
    old.node.id == fresh.node.id
        && old.node.instance < fresh.node.instance
        && old.previous_role == NativeReplicaRole::Secondary
        && old.current_role == NativeReplicaRole::None
        && !old.up
        && old.state == NativeReplicaState::Dropped
        && fresh.previous_role == NativeReplicaRole::Idle
        && fresh.current_role == NativeReplicaRole::Secondary
        && fresh.up
        && fresh.state == NativeReplicaState::Ready
        && fresh.id > old.id
        && fresh.instance > old.instance
}
pub fn completed_secondary_removal(state: &EntityState) -> bool {
    state.reconfiguration.as_ref().is_some_and(|c| {
        c.secondary_loss && c.stage == ConfigurationStage::Complete && secondary_removal(&c.request)
    })
}
pub fn secondary_removal_in_progress(state: &EntityState) -> bool {
    state.reconfiguration.as_ref().is_some_and(|c| {
        c.secondary_loss
            && secondary_removal(&c.request)
            && matches!(
                c.stage,
                ConfigurationStage::Deactivated | ConfigurationStage::Secondary
            )
    })
}
pub fn replica_replacement_metadata(state: &EntityState) -> bool {
    state.reconfiguration.as_ref().is_some_and(|c| {
        valid_stateful_sizes(&c.request.service)
            && c.request.unit.target >= 2
            && (c.stage == ConfigurationStage::Complete
                || (state.fm_primary
                    && c.secondary_loss
                    && secondary_removal(&c.request)
                    && c.request.replicas.0.iter().any(|r| {
                        r.node == state.body.replica.node
                            && r.previous_role == NativeReplicaRole::Primary
                            && r.current_role == NativeReplicaRole::Primary
                    })))
    })
}
pub(super) fn completed_configuration(state: &EntityState) -> Option<&Configuration> {
    let configuration = state
        .reconfiguration
        .as_ref()
        .filter(|c| c.stage == ConfigurationStage::Complete);
    let swap = state
        .swap
        .as_ref()
        .filter(|s| s.stage == SwapStage::Complete);
    match (configuration, swap) {
        (Some(c), Some(s)) if c.request.unit.current.older_than(s.body.unit.current) => {
            Some(&s.body)
        }
        (Some(c), _) => Some(&c.request),
        (None, Some(s)) => Some(&s.body),
        _ => None,
    }
}
fn secondary_transition(body: &Configuration, old: &EntityState) -> bool {
    secondary_removal(body)
        || completed_secondary_removal(old)
        || old.reconfiguration.as_ref().is_some_and(|c| {
            c.secondary_loss
                && (c.request == *body
                    || (c.stage == ConfigurationStage::Deactivated
                        && admission_drop(&c.request, body))
                    || (c.stage == ConfigurationStage::Complete
                        && c.request.unit.current == old.body.unit.current
                        && body.service == old.body.service
                        && c.request
                            .replicas
                            .0
                            .iter()
                            .filter(|r| r.current_role.is_active())
                            .count()
                            < body.service.target as usize))
        })
        || (body.service == old.body.service
            && old.body.replica.current_role == NativeReplicaRole::Idle
            && old.peer_creation.as_ref().is_some_and(|p| {
                p.deactivation.epoch != old.body.unit.current
                    && p.deactivation.epoch.data_loss == old.body.unit.current.data_loss
                    && p.deactivation.epoch.configuration & !0xffff_ffff
                        == old.body.unit.current.configuration & !0xffff_ffff
            }))
}
pub(super) fn stable(request: &Configuration) -> Configuration {
    let mut body = request.clone();
    body.unit.previous = Epoch::default();
    for replica in &mut body.replicas.0 {
        replica.previous_role = NativeReplicaRole::None;
    }
    body
}
fn local<'a>(body: &'a Configuration, node: &NodeInstance) -> Result<&'a Replica> {
    body.replicas
        .0
        .iter()
        .find(|replica| &replica.node == node)
        .ok_or(Failure::Admission("configuration omitted exact local node"))
}
fn initial_configuration(body: &Configuration, old: &EntityState) -> bool {
    old.reconfiguration.is_none()
        && old.body.replica.current_role
            == if old.fm_primary {
                NativeReplicaRole::Primary
            } else {
                NativeReplicaRole::Idle
            }
        && body.service == old.body.service
        && valid_stateful_sizes(&body.service)
        && body.replicas.0.len() == body.service.target as usize
        && body.replicas.0.len() >= 2
        && body.replicas.0.iter().all(|r| {
            matches!(
                (r.previous_role, r.current_role),
                (NativeReplicaRole::Primary, NativeReplicaRole::Primary)
                    | (NativeReplicaRole::Idle, NativeReplicaRole::Secondary)
            )
        })
}
fn shape(body: &Configuration, old: &EntityState, primary: &NodeInstance) -> Result<()> {
    let old_epoch = old.body.unit.current;
    if secondary_removal(body) {
        let fresh = body
            .replicas
            .0
            .iter()
            .filter(|r| {
                r.previous_role == NativeReplicaRole::Idle
                    && r.current_role == NativeReplicaRole::Secondary
            })
            .count();
        let prior = completed_configuration(old);
        let removed = body
            .replicas
            .0
            .iter()
            .filter(|r| r.current_role == NativeReplicaRole::None)
            .count();
        let retaining = removed == 0;
        if prior.is_none()
            && !(fresh == 1 && old.body.replica.current_role == NativeReplicaRole::Idle)
        {
            return Err(Failure::Unsupported(
                "Secondary removal requires completed membership or the fresh Idle",
            ));
        }
        let members: Vec<_> = prior
            .unwrap_or(body)
            .replicas
            .0
            .iter()
            .filter(|r| {
                if prior.is_some() {
                    r.current_role.is_active()
                } else {
                    r.previous_role.is_active()
                }
            })
            .collect();
        if body.service != old.body.service
            || !valid_stateful_sizes(&body.service)
            || body.unit.target != body.service.target
            || body.unit.minimum != body.service.minimum
            || body.unit.id != old.body.unit.id
            || body.unit.consistency != old.body.unit.consistency
            || body.unit.previous != old_epoch
            || body.unit.current.data_loss != old_epoch.data_loss
            || Some(body.unit.current.configuration) != old_epoch.configuration.checked_add(1)
            || body.unit.current.configuration & !0xffff_ffff
                != old_epoch.configuration & !0xffff_ffff
            || fresh > 1
            || body.replicas.0.len() != members.len() + fresh
            || members.len() > body.service.target as usize
            || members.len() + fresh - removed < body.service.minimum as usize
            || members.len() + fresh - removed > body.service.target as usize
            || local(body, primary)?.previous_role != NativeReplicaRole::Primary
            || local(body, primary)?.current_role != NativeReplicaRole::Primary
            || body.replicas.0.iter().enumerate().any(|(i, r)| {
                r.id < 0
                    || r.instance < 0
                    || r.version != body.service.version
                    || (r.current_role == NativeReplicaRole::Primary && r.node != *primary)
                    || body.replicas.0[..i].iter().any(|old| {
                        old.id == r.id
                            || (old.node.id == r.node.id
                                && !fenced_replacement(old, r)
                                && !fenced_replacement(r, old))
                    })
                    || if r.current_role == NativeReplicaRole::None {
                        r.previous_role != NativeReplicaRole::Secondary
                            || r.up
                            || r.state != NativeReplicaState::Dropped
                    } else if retaining && r.current_role == NativeReplicaRole::Secondary && !r.up {
                        r.previous_role != NativeReplicaRole::Secondary
                            || r.state != NativeReplicaState::Dropped
                    } else {
                        !r.up
                            || r.state != NativeReplicaState::Ready
                            || r.replication_endpoint.is_empty()
                            || !matches!(
                                (r.previous_role, r.current_role),
                                (NativeReplicaRole::Primary, NativeReplicaRole::Primary)
                                    | (NativeReplicaRole::Secondary, NativeReplicaRole::Secondary)
                                    | (NativeReplicaRole::Idle, NativeReplicaRole::Secondary)
                            )
                    }
            })
        {
            return Err(Failure::Unsupported(
                "Secondary removal must preserve sizes, Primary and minimum",
            ));
        }
        if prior.is_none() {
            return Ok(());
        }
        for expected in members {
            let actual = local(body, &expected.node)?;
            let mut normalized = actual.clone();
            normalized.previous_role = expected.previous_role;
            normalized.current_role = expected.current_role;
            normalized.up = expected.up;
            normalized.state = expected.state;
            normalized.first_lsn = expected.first_lsn;
            normalized.last_lsn = expected.last_lsn;
            if normalized != *expected
                || actual.previous_role != expected.current_role
                || body.replicas.0.iter().any(|r| {
                    r.node.id == expected.node.id
                        && r.node != expected.node
                        && !fenced_replacement(actual, r)
                })
                || if actual.current_role == NativeReplicaRole::None {
                    expected.current_role != NativeReplicaRole::Secondary
                        || actual.up
                        || actual.state != NativeReplicaState::Dropped
                } else {
                    actual.current_role != expected.current_role
                        || if retaining && !actual.up {
                            actual.state != NativeReplicaState::Dropped
                        } else {
                            !actual.up || actual.state != NativeReplicaState::Ready
                        }
                }
            {
                return Err(Failure::Admission(
                    "Secondary removal changed a replica owner or live role",
                ));
            }
        }
        return Ok(());
    }
    let initial = initial_configuration(body, old);
    let repair = !initial
        && valid_stateful_sizes(&body.service)
        && body.unit.target >= 2
        && body.service == old.body.service;
    let prior = completed_configuration(old);
    let repair_count = prior.map_or(body.replicas.0.len(), |c| {
        c.replicas
            .0
            .iter()
            .filter(|r| r.current_role.is_active())
            .count()
            + 1
    });
    let three = body.unit.target == 3 && old.body.service.target == 1;
    if (!initial
        && body.replicas.0.len()
            != if repair {
                repair_count
            } else if three {
                3
            } else {
                2
            })
        || body.unit.id != old.body.unit.id
        || body.unit.consistency != old.body.unit.consistency
        || body.unit.previous != old_epoch
        || body.unit.current.data_loss != old_epoch.data_loss
        || body.unit.current.configuration
            != old_epoch
                .configuration
                .checked_add(1)
                .ok_or(Failure::Capacity)?
        || body.unit.current.configuration & !0xffff_ffff != old_epoch.configuration & !0xffff_ffff
        || body.unit.target != body.service.target
        || (repair && body.replicas.0.len() > body.service.target as usize)
        || (!initial && !repair && body.unit.minimum != if three { 2 } else { 1 })
        || body.unit.minimum != body.service.minimum
        || (!initial && !repair && !secondary_service(&old.body.service, &body.service))
    {
        return Err(Failure::Unsupported(
            "only initial configured admission, unchanged-size repair or qualified legacy configuration is enabled",
        ));
    }
    let p = local(body, primary)?;
    if p.current_role != NativeReplicaRole::Primary
        || p.previous_role != NativeReplicaRole::Primary
        || body.replicas.0.iter().enumerate().any(|(i, r)| {
            !r.up
                || r.state != NativeReplicaState::Ready
                || r.id < 0
                || r.instance < 0
                || r.version != body.service.version
                || r.replication_endpoint.is_empty()
                || body.replicas.0[..i]
                    .iter()
                    .any(|old| old.id == r.id || old.node.id == r.node.id)
                || (r.node != *primary
                    && if body.unit.target >= 2 {
                        r.current_role != NativeReplicaRole::Secondary
                            || !(r.previous_role == NativeReplicaRole::Idle
                                || (repair && r.previous_role == NativeReplicaRole::Secondary))
                    } else {
                        r.current_role != NativeReplicaRole::None
                            || r.previous_role != NativeReplicaRole::Secondary
                    })
        })
    {
        return Err(Failure::Unsupported(
            "not the exact ready P/P and I/S configuration",
        ));
    }
    if repair {
        if body
            .replicas
            .0
            .iter()
            .filter(|r| r.previous_role == NativeReplicaRole::Idle)
            .count()
            != 1
            || body
                .replicas
                .0
                .iter()
                .filter(|r| r.previous_role == NativeReplicaRole::Secondary)
                .count()
                != body.replicas.0.len() - 2
        {
            return Err(Failure::Admission(
                "repair must retain P/P and every S/S and admit one I/S",
            ));
        }
        if let Some(prior) = prior {
            for expected in prior
                .replicas
                .0
                .iter()
                .filter(|r| r.current_role.is_active())
            {
                let mut actual = local(body, &expected.node)?.clone();
                if actual.previous_role != expected.current_role {
                    return Err(Failure::Admission(
                        "repair changed the surviving previous configuration",
                    ));
                }
                actual.previous_role = expected.previous_role;
                actual.first_lsn = expected.first_lsn;
                actual.last_lsn = expected.last_lsn;
                if actual != *expected {
                    return Err(Failure::Admission(
                        "repair changed a surviving replica owner",
                    ));
                }
            }
            if let Some(lost) = prior
                .replicas
                .0
                .iter()
                .find(|r| r.current_role == NativeReplicaRole::None)
            {
                let fresh = body
                    .replicas
                    .0
                    .iter()
                    .find(|r| r.node.id == lost.node.id)
                    .ok_or(Failure::Admission("repair omitted the lost logical Node"))?;
                if fresh.previous_role != NativeReplicaRole::Idle
                    || fresh.node.instance < lost.node.instance
                    || fresh.id <= lost.id
                    || fresh.instance <= lost.instance
                {
                    return Err(Failure::Admission(
                        "Secondary repair requires a fresh incarnation",
                    ));
                }
            }
        } else if old.body.replica.current_role != NativeReplicaRole::Idle {
            return Err(Failure::Unsupported(
                "repair requires completed failover or fresh Idle",
            ));
        }
    }
    Ok(())
}
fn apply_body(state: &mut EntityState, body: &Configuration, node: &NodeInstance) -> Result<()> {
    state.body = Arc::new(AddInstance {
        unit: body.unit.clone(),
        replica: local(body, node)?.clone(),
        service: body.service.clone(),
    });
    state.configuration = Some(body.clone());
    state.intermediate_configuration = None;
    Ok(())
}
pub(super) fn pending_idle_activation(state: &EntityState) -> Option<&Configuration> {
    let config = state.reconfiguration.as_ref()?;
    let local = &state.body.replica;
    (config.stage == ConfigurationStage::Secondary
        && !config.secondary_loss
        && state.swap.is_none()
        && state.peer_creation.is_some()
        && local.previous_role == NativeReplicaRole::Idle
        && local.current_role == NativeReplicaRole::Secondary
        && config.request.unit.previous.primary() == config.request.unit.current.primary()
        && config
            .request
            .replicas
            .0
            .iter()
            .all(|r| r.up && r.state == NativeReplicaState::Ready))
    .then_some(&config.request)
}

pub(super) fn redirect_activation(
    current: &EntityState,
    pending: &Configuration,
    query: &ProgressQuery,
    source: &NodeInstance,
    body: Activate,
) -> Result<Transition> {
    let next = &body.configuration;
    let history = &body.deactivation;
    if source != &query.source
        || next.unit != query.request.unit
        || next.service != pending.service
        || next.replicas.0.len() != pending.replicas.0.len()
        || history.epoch.primary() != next.unit.current.primary()
        || next.unit.current.older_than(history.epoch)
        || history.catchup_lsn < 0
    {
        return Err(Failure::Admission(
            "Activate changed the queried owner or history",
        ));
    }
    for old in &pending.replicas.0 {
        let member = local(next, &old.node)?;
        let mut expected = old.clone();
        if member.node == *source {
            expected.current_role = NativeReplicaRole::Primary;
            expected.service_endpoint = member.service_endpoint.clone();
        } else if old.current_role == NativeReplicaRole::Primary {
            expected.current_role = NativeReplicaRole::Secondary;
            if !member.up {
                expected.up = false;
                expected.state = NativeReplicaState::Dropped;
            }
        }
        expected.first_lsn = member.first_lsn;
        expected.last_lsn = member.last_lsn;
        if member != &expected {
            return Err(Failure::Admission(
                "Activate changed pending I/S membership",
            ));
        }
    }
    let mut state = current.clone();
    state.progress_query = None;
    state.primary_deactivation = Some((history.epoch, history.catchup_lsn));
    let config = state.reconfiguration.as_mut().expect("pending activation");
    config.request = body.configuration;
    config.error = 0;
    let effects = pending_effects(&state);
    Ok(lifecycle::changed(state, effects, true))
}

fn rap_configuration(state: &EntityState) -> &Configuration {
    if state.body.service.persisted {
        return state
            .configuration
            .as_ref()
            .expect("committed persisted configuration");
    }
    let config = state.reconfiguration.as_ref().expect("owned configuration");
    if config.stage == ConfigurationStage::Secondary {
        // A redirected I/S retries the original role update at GetLSN's CC.
        // Install the new coordinator's roles only after RAP succeeds.
        state.configuration.as_ref().expect("pending activation")
    } else {
        &config.request
    }
}

fn configuration_effect(state: &EntityState, flags: NativeProxyFlags) -> Effect {
    Effect::UpdateConfiguration {
        body: Box::new(rap_configuration(state).clone()),
        local: Box::new(state.body.replica.clone()),
        flags,
        registration: state.runtime.clone().expect("open runtime"),
    }
}
fn reply(state: &EntityState) -> Effect {
    let mut body = stable(rap_configuration(state));
    if state.body.replica.current_role == NativeReplicaRole::Primary {
        body.replicas.0.retain(|r| r.current_role.is_active());
        Effect::DoReconfigurationReply(ConfigurationReply {
            unit: body.unit,
            replicas: body.replicas,
            error: 0,
        })
    } else {
        Effect::PeerActivateReply {
            target: local_primary(state),
            body: Box::new(ActivateReply {
                unit: body.unit,
                replica: state.body.replica.clone(),
                error: 0,
            }),
        }
    }
}
fn local_primary(state: &EntityState) -> NodeInstance {
    state
        .reconfiguration
        .as_ref()
        .and_then(|c| {
            c.request
                .replicas
                .0
                .iter()
                .find(|r| r.current_role == NativeReplicaRole::Primary)
        })
        .map(|r| r.node.clone())
        .or_else(|| state.peer_creation.as_ref().map(|p| p.source.clone()))
        .expect("admitted configuration Primary")
}

pub(super) fn identity(replica: &Replica) -> Replica {
    Replica {
        node: replica.node.clone(),
        id: replica.id,
        instance: replica.instance,
        ..Replica::default()
    }
}

/// Both native processors look up the stored ID, not the instance. Neither
/// starts a role change or closes the replica again.
pub(super) fn closed_configuration(
    current: &EntityState,
    source: &NodeInstance,
    body: Configuration,
    admission: &Admission,
    activate: bool,
) -> Result<Transition> {
    if !admission.owner_ready || !admission.node_open {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    let members = &body.replicas.0;
    if body.unit.id.guid.0 == FM_SERVICE_ID
        || body.unit.id != body.unit.consistency.id
        || body.unit.consistency != current.body.unit.consistency
        || !body.service.stateful
        || body.service.persisted
        || body.service.group
        || body.service.partitions != 1
        || !valid_stateful_sizes(&body.service)
        || body.unit.target != body.service.target
        || body.unit.minimum != body.service.minimum
        || (body.service != current.body.service
            && !secondary_service(&current.body.service, &body.service))
        || members.len() > MAX_CONFIGURATION_REPLICAS
        || local(&body, source)?.current_role != NativeReplicaRole::Primary
        || members.iter().enumerate().any(|(i, r)| {
            r.id < 0
                || r.instance < 0
                || (r.current_role == NativeReplicaRole::Primary && r.node != *source)
                || (r.id == current.body.replica.id && r.node.id != admission.local_node.id)
                || members[..i]
                    .iter()
                    .any(|other| other.id == r.id || other.node == r.node)
        })
    {
        return Err(Failure::Unsupported("invalid closed peer configuration"));
    }
    let mut state = current.clone();
    let mut effects = vec![];
    description::update(&mut state, &body.service, &mut effects);
    Arc::make_mut(&mut state.body).unit.current = body.unit.current;
    if let Some(requested) = members.iter().find(|r| r.id == state.body.replica.id) {
        let mut replica = identity(&state.body.replica);
        replica.instance = requested.instance;
        let target = source.clone();
        let body = Box::new(AddInstanceReply {
            unit: state.body.unit.clone(),
            replica,
            error: 0,
        });
        effects.push(if activate {
            Effect::PeerActivateReply { target, body }
        } else {
            Effect::PeerDeactivateReply { target, body }
        });
    }
    Ok(lifecycle::changed(state, effects, true))
}

pub(super) fn matches_identity_reply(
    reply: &AddInstanceReply,
    unit: &FailoverUnit,
    target: &Replica,
) -> bool {
    if reply.error != 0 || reply.replica != identity(target) {
        return false;
    }
    // A closed recipient retains its own PC. A tombstone created by
    // DeleteReplica before CreateReplica has no replica-set sizes.
    let mut reported = reply.unit.clone();
    reported.previous = unit.previous;
    if reported.target == 0 && reported.minimum == 0 {
        reported.target = unit.target;
        reported.minimum = unit.minimum;
    }
    reported == *unit
}

pub(super) fn matches_deactivate_reply(
    reply: &DeactivateReply,
    unit: &FailoverUnit,
    target: &Replica,
) -> bool {
    matches_identity_reply(reply, unit, target)
        || (reply.error == 0
            && reply.unit == *unit
            && reply.replica == lifecycle::dropped_replica(target))
}

pub(super) fn deactivate_reply(state: &EntityState) -> Effect {
    Effect::PeerDeactivateReply {
        target: local_primary(state),
        body: Box::new(DeactivateReply {
            unit: state.body.unit.clone(),
            replica: if state.phase == Phase::Closed {
                lifecycle::dropped_description(state)
            } else {
                identity(&state.body.replica)
            },
            error: 0,
        }),
    }
}
pub(super) fn pending_admission_removal(state: &EntityState) -> Option<&RemoteRemoval> {
    let config = state.reconfiguration.as_ref()?;
    state
        .remote_idles
        .iter()
        .filter_map(|r| r.removal.as_ref())
        .find(|removal| {
            removal.result != Some(0)
                && removal.fm_request.is_none()
                && removal.body.unit == config.request.unit
                && removal.replica.previous_role == NativeReplicaRole::Idle
                && removal.replica.current_role == NativeReplicaRole::Secondary
                && config.request.replicas.0.contains(&removal.replica)
        })
}

pub(super) fn pending_effects(state: &EntityState) -> Vec<Effect> {
    let Some(removal) = pending_admission_removal(state) else {
        return phase_effects(state);
    };
    // The first catch-up may never adopt this Idle. Retire its RAP session
    // independently of the survivor exchange, before granting final access.
    let mut effects = vec![Effect::RemoveIdle {
        body: removal.body.clone(),
        replica: Box::new(removal.replica.clone()),
        registration: state.runtime.clone().expect("open runtime"),
    }];
    if state.reconfiguration.as_ref().expect("admission").stage != ConfigurationStage::End {
        effects.extend(phase_effects(state));
    }
    effects
}

fn phase_effects(state: &EntityState) -> Vec<Effect> {
    let config = state.reconfiguration.as_ref().expect("owned configuration");
    let effect = match config.stage {
        ConfigurationStage::Status => Effect::QueryReplicaStatus {
            body: state.body.clone(),
            registration: state.runtime.clone().expect("open StandBy"),
        },
        ConfigurationStage::Catchup => configuration_effect(state, NativeProxyFlags::CATCH_UP),
        ConfigurationStage::End => {
            configuration_effect(state, NativeProxyFlags::END_RECONFIGURATION)
        }
        ConfigurationStage::Secondary => configuration_effect(state, NativeProxyFlags::NONE),
        ConfigurationStage::Retiring => {
            if state.phase == Phase::Closed {
                deactivate_reply(state)
            } else {
                unreachable!("retiring Close uses the lifecycle retry owner")
            }
        }
        ConfigurationStage::Deactivated => deactivate_reply(state),
        ConfigurationStage::Deactivate => {
            let (epoch, catchup_lsn) = state.primary_deactivation.expect("Primary deactivation");
            let configuration = rap_configuration(state);
            return configuration
                .replicas
                .0
                .iter()
                .filter(|r| {
                    r.previous_role == NativeReplicaRole::Secondary
                        && r.up
                        && !config.deactivated.contains(&r.node)
                })
                .map(|target| Effect::PeerDeactivate {
                    target: target.node.clone(),
                    body: Box::new(Deactivate {
                        configuration: configuration.clone(),
                        force: false,
                        deactivation: ReplicaDeactivationInfo { epoch, catchup_lsn },
                    }),
                })
                .collect();
        }
        ConfigurationStage::Activate => {
            let (epoch, catchup_lsn) = state.primary_deactivation.expect("Primary deactivation");
            let configuration = rap_configuration(state);
            return configuration
                .replicas
                .0
                .iter()
                .filter(|target| {
                    target.current_role == NativeReplicaRole::Secondary
                        && target.up
                        && !config.activated.contains(&target.node)
                })
                .map(|target| Effect::PeerActivate {
                    target: target.node.clone(),
                    body: Box::new(Activate {
                        configuration: configuration.clone(),
                        deactivation: ReplicaDeactivationInfo { epoch, catchup_lsn },
                    }),
                })
                .collect();
        }
        ConfigurationStage::Complete => reply(state),
    };
    vec![effect]
}

// UpdateRemoteReplicaStates: a repeated FM request may mark the fresh I/S
// down without changing the admission epoch, roles or replica lifetimes.
fn admission_drop(original: &Configuration, update: &Configuration) -> bool {
    if (original.unit.target, original.unit.minimum) != (3, 2)
        || original.service.persisted
        || original.replicas.0.len() != 3
        || original.unit != update.unit
        || original.service != update.service
        || !original.replicas.0.iter().any(|r| {
            r.previous_role == NativeReplicaRole::Secondary
                && r.current_role == NativeReplicaRole::Secondary
                && r.up
        })
    {
        return false;
    }
    let Some(index) = original.replicas.0.iter().position(|r| {
        r.previous_role == NativeReplicaRole::Idle
            && r.current_role == NativeReplicaRole::Secondary
            && r.up
            && r.state == NativeReplicaState::Ready
    }) else {
        return false;
    };
    let mut expected = original.replicas.clone();
    expected.0[index].up = false;
    expected.0[index].state = NativeReplicaState::Dropped;
    expected == update.replicas
}

// Validate the underlying Ready admission, never install it in place of the drop.
fn ready_admission(body: &Configuration) -> Option<Configuration> {
    let index = body.replicas.0.iter().position(|r| {
        r.previous_role == NativeReplicaRole::Idle
            && r.current_role == NativeReplicaRole::Secondary
            && !r.up
            && r.state == NativeReplicaState::Dropped
    })?;
    let mut original = body.clone();
    original.replicas.0[index].up = true;
    original.replicas.0[index].state = NativeReplicaState::Ready;
    admission_drop(&original, body).then_some(original)
}

fn start_admission_removal(state: &mut EntityState, body: &Configuration) -> Result<()> {
    let target = body
        .replicas
        .0
        .iter()
        .find(|r| r.previous_role == NativeReplicaRole::Idle)
        .expect("validated I/S admission");
    let remote = state
        .remote_idles
        .iter_mut()
        .find(|r| r.target == target.node)
        .ok_or(Failure::Admission("missing dropped admission build"))?;
    // The Idle was built at the stable PC, even when the up admission
    // has already advanced the Primary's local FT to the new epoch.
    let build_unit = FailoverUnit {
        current: body.unit.previous,
        previous: Epoch::default(),
        ..body.unit.clone()
    };
    let built = remote
        .add_reply()
        .filter(|r| r.error == 0 && r.unit == build_unit)
        .ok_or(Failure::Admission(
            "dropped admission requires the current Ready Idle",
        ))?;
    let mut expected = built.replica;
    expected.previous_role = NativeReplicaRole::Idle;
    expected.current_role = NativeReplicaRole::Secondary;
    expected.up = false;
    expected.state = NativeReplicaState::Dropped;
    if *target != expected {
        return Err(Failure::Admission(
            "dropped admission changed the built Idle",
        ));
    }
    remote.ready = false;
    remote.removal = Some(RemoteRemoval {
        body: Arc::new(AddInstance {
            unit: body.unit.clone(),
            service: body.service.clone(),
            replica: local(body, &state.body.replica.node)?.clone(),
        }),
        replica: target.clone(),
        fm_request: None,
        fm_operation: None,
        rap_operation: None,
        result: None,
        detail: ProxyErrorDetail::default(),
    });
    Ok(())
}

fn matches_deactivated(
    state: &EntityState,
    source: &NodeInstance,
    configuration: &Configuration,
    deactivation: &ReplicaDeactivationInfo,
) -> bool {
    state.reconfiguration.as_ref().is_some_and(|c| {
        c.stage == ConfigurationStage::Deactivated
            && (c.request == *configuration || admission_drop(&c.request, configuration))
            && local_primary(state) == *source
            && (state.primary_deactivation == Some((deactivation.epoch, deactivation.catchup_lsn))
                || state
                    .peer_creation
                    .as_ref()
                    .is_some_and(|p| p.deactivation == *deactivation))
    })
}

fn update_admission(
    current: &EntityState,
    config: &Reconfiguration,
    update: Configuration,
) -> Result<Transition> {
    let stage = match config.stage {
        // Refresh both quorums. Only a matching Catchup completion can
        // advance to Deactivate, not the overlapping refresh reply.
        ConfigurationStage::Catchup => ConfigurationStage::Catchup,
        ConfigurationStage::Deactivate => ConfigurationStage::Deactivate,
        ConfigurationStage::Activate => {
            // Never synthesize an ActivateReply. The unchanged S/S still
            // owes its original activation before End can be issued.
            if update.replicas.0.iter().any(|r| {
                r.up && r.current_role == NativeReplicaRole::Secondary
                    && !config.activated.contains(&r.node)
            }) {
                return Ok(Transition::ignored(Disposition::IgnoredPending));
            }
            ConfigurationStage::End
        }
        // Do not replace an in-flight final RAP operation or rewrite its
        // committed result when activation won the race with NodeDown.
        ConfigurationStage::End | ConfigurationStage::Complete => {
            return Ok(Transition {
                update: Update::None,
                effects: pending_effects(current),
                disposition: Disposition::Applied,
            });
        }
        _ => return Ok(Transition::ignored(Disposition::IgnoredPending)),
    };
    let mut state = current.clone();
    if stage == ConfigurationStage::Catchup {
        // RAP may not have adopted the Idle yet. An adopted session can
        // acknowledge this removal without invoking the replicator again.
        start_admission_removal(&mut state, &update)?;
    }
    state.configuration = Some(update.clone());
    let active = state.reconfiguration.as_mut().expect("pending admission");
    active.request = update;
    active.stage = stage;
    let mut effects = pending_effects(&state);
    if stage == ConfigurationStage::Deactivate {
        // Refresh RAP without ending reconfiguration or satisfying the S/S reply.
        effects.push(configuration_effect(&state, NativeProxyFlags::NONE));
    }
    Ok(lifecycle::changed(state, effects, true))
}

fn activate_persisted(
    current: &EntityState,
    admission: &Admission,
    view: &View,
    source: &NodeInstance,
    generation: &GenerationHeader,
    body: Activate,
) -> Result<Transition> {
    let stale = || Ok(Transition::ignored(Disposition::IgnoredStale));
    if !admission.owner_ready
        || !admission.node_open
        || !admission.node_activated
        || admission.fabric_upgrading
    {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    if generation.number != admission.generation
        || !current.body.replica.up
        || current.usage.is_none()
        || current.peer_creation.as_ref().is_none_or(|origin| {
            origin.source != *source || origin.deactivation != body.deactivation
        })
    {
        return stale();
    }
    let repair = view
        .persisted_return
        .as_ref()
        .filter(|r| r.retained.is_some());
    if repair.is_some_and(|r| {
        r.generation != generation.number
            || r.primary.node != *source
            || !r.accepts_activation(&body)
    }) {
        return stale();
    }
    let config = body.configuration;
    if matches_deactivated(current, source, &config, &body.deactivation) {
        let mut state = current.clone();
        state.reconfiguration.as_mut().expect("deactivated").stage = ConfigurationStage::Secondary;
        let effects = pending_effects(&state);
        return Ok(lifecycle::changed(state, effects, true));
    }
    if let Some(active) = &current.reconfiguration {
        if active.request != config
            || !matches!(
                active.stage,
                ConfigurationStage::Secondary | ConfigurationStage::Complete
            )
        {
            return stale();
        }
        return Ok(Transition {
            update: Update::None,
            effects: pending_effects(current),
            disposition: Disposition::Applied,
        });
    }
    let old = &current.body.replica;
    if !matches!(current.body.unit.target, 2 | 3)
        || old.current_role != NativeReplicaRole::Idle
        || old.state != NativeReplicaState::InBuild
        || config.service != current.body.service
        || config.replicas.0.len() != current.body.unit.target as usize
        || (repair.is_none() && !initial_configuration(&config, current))
        || config.replicas.0.iter().any(|r| {
            (r.node != admission.local_node && !view.peers.contains(&r.node))
                || (r.node != *source && !r.service_endpoint.is_empty())
        })
    {
        return stale();
    }
    shape(&config, current, source)?;
    let primary = local(&config, source)?;
    let mut secondary = old.clone();
    secondary.previous_role = NativeReplicaRole::Idle;
    secondary.current_role = NativeReplicaRole::Secondary;
    secondary.state = NativeReplicaState::Ready;
    if local(&config, &admission.local_node)? != &secondary || primary.service_endpoint.is_empty() {
        return stale();
    }
    let mut state = current.clone();
    apply_body(&mut state, &config, &admission.local_node)?;
    state.reconfiguration = Some(Reconfiguration {
        request: config,
        stage: ConfigurationStage::Secondary,
        error: 0,
        secondary_loss: false,
        history: vec![],
        activated: vec![],
        deactivated: vec![],
    });
    let effects = pending_effects(&state);
    Ok(lifecycle::changed(state, effects, true))
}

fn admitted(
    source: &NodeInstance,
    generation: &GenerationHeader,
    expected: &NodeInstance,
    admission: &Admission,
) -> Result<bool> {
    if source != expected || generation.for_fm_replica {
        return Err(Failure::Admission("configuration source/owner mismatch"));
    }
    if generation.number.older_than(&admission.generation) {
        return Ok(false);
    }
    Ok(true)
}
pub(super) fn transition(
    work: &Submission,
    current: Option<&EntityState>,
    admission: &Admission,
    view: &View,
    peer: Option<&NodeInstance>,
) -> Result<Transition> {
    let peers = &view.peers;
    let Some(current) = current else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    if current.phase != Phase::Ready || current.runtime.is_none() {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    match &work.kind {
        Kind::DoReconfiguration {
            origin,
            source,
            generation,
        } => {
            if *origin != ReconfigurationOrigin::Fm {
                return Err(Failure::Admission(
                    "peer reconfiguration requires a Primary swap",
                ));
            }
            if !admitted(source, generation, &admission.fm_source, admission)? {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let body: DoReconfiguration = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid DoReconfiguration"))?;
            let secondary_loss = secondary_transition(&body.configuration, current);
            let repair = completed_primary_change(current)
                && body.configuration.service == current.body.service
                && valid_stateful_sizes(&body.configuration.service);
            if !current.fm_primary || body.phase0_duration != i64::MAX {
                return Err(Failure::Unsupported("primary transfer is gated"));
            }
            if let Some(config) = &current.reconfiguration {
                if body.configuration != config.request {
                    if admission_drop(&config.request, &body.configuration) {
                        if !admission.owner_ready
                            || !admission.node_open
                            || !admission.node_activated
                        {
                            return Ok(Transition::ignored(Disposition::IgnoredNotReady));
                        }
                        return update_admission(current, config, body.configuration);
                    }
                    if admission_drop(&body.configuration, &config.request) {
                        return Ok(Transition::ignored(Disposition::IgnoredStale));
                    }
                    if body
                        .configuration
                        .unit
                        .current
                        .older_than(config.request.unit.current)
                    {
                        return Ok(Transition::ignored(Disposition::IgnoredStale));
                    }
                    if (config.stage != ConfigurationStage::Complete
                        && !current.swap.as_ref().is_some_and(|s| {
                            s.stage == SwapStage::Complete
                                && config.request.unit.current.older_than(s.body.unit.current)
                        }))
                        || (!secondary_loss && !repair && config.history.len() >= 2)
                        || (body.configuration.unit.target == 1 && !config.history.is_empty())
                    {
                        return Err(Failure::Unsupported("configuration supersession is gated"));
                    }
                } else {
                    return Ok(Transition {
                        update: Update::None,
                        effects: pending_effects(current),
                        disposition: Disposition::Applied,
                    });
                }
            }
            if !admission.owner_ready || !admission.node_open || !admission.node_activated {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            let ready = ready_admission(&body.configuration);
            let requested = ready.as_ref().unwrap_or(&body.configuration);
            shape(requested, current, &admission.local_node)?;
            let mut state = current.clone();
            if ready.is_some() {
                start_admission_removal(&mut state, &body.configuration)?;
            }
            if secondary_loss {
                if local(&body.configuration, &admission.local_node)?.id != current.body.replica.id
                    || local(&body.configuration, &admission.local_node)?.instance
                        != current.body.replica.instance
                {
                    return Err(Failure::Admission(
                        "Secondary repair changed the Primary owner",
                    ));
                }
                if body.configuration.replicas.0.iter().any(|r| {
                    r.previous_role == NativeReplicaRole::Idle
                        && r.current_role == NativeReplicaRole::Secondary
                }) {
                    let fresh: Vec<_> = current
                        .remote_idles
                        .iter()
                        .filter(|r| {
                            r.ready
                                && r.removal.is_none()
                                && r.fm_request.is_some()
                                && r.body.replica.0.unit == current.body.unit
                        })
                        .collect();
                    let [fresh] = fresh.as_slice() else {
                        return Err(Failure::Unsupported(
                            "Secondary repair requires one fresh Ready Idle",
                        ));
                    };
                    let actual = local(requested, &fresh.target)?;
                    let mut expected = fresh.reply.as_ref().expect("Ready Idle").replica.clone();
                    expected.previous_role = NativeReplicaRole::Idle;
                    expected.current_role = NativeReplicaRole::Secondary;
                    expected.state = NativeReplicaState::Ready;
                    if actual != &expected {
                        return Err(Failure::Admission(
                            "Secondary repair changed its fresh build owner",
                        ));
                    }
                }
                apply_body(&mut state, &body.configuration, &admission.local_node)?;
                state.reconfiguration = Some(Reconfiguration {
                    request: body.configuration,
                    secondary_loss: true,
                    stage: ConfigurationStage::Catchup,
                    error: 0,
                    history: current
                        .reconfiguration
                        .as_ref()
                        .map_or_else(Vec::new, |c| vec![c.request.clone()]),
                    deactivated: vec![],
                    activated: vec![],
                });
                let effects = pending_effects(&state);
                return Ok(lifecycle::changed(state, effects, true));
            }
            let initial = initial_configuration(&body.configuration, current);
            let remote_idles: Vec<_> = current
                .remote_idles
                .iter()
                .filter(|remote| !repair || remote.body.replica.0.unit == current.body.unit)
                .collect();
            if repair
                && (body.configuration.replicas.0.iter().any(|replica| {
                    replica.node != admission.local_node && !peers.contains(&replica.node)
                }) || remote_idles.len() != 1)
            {
                return Err(Failure::Unsupported(
                    "repair requires exactly one freshly built Idle and every surviving peer",
                ));
            }
            if !initial
                && !repair
                && body.configuration.unit.target == 3
                && (peers.len() != 2
                    || current.reconfiguration.is_some()
                    || current.remote_idles.len() != 2)
            {
                return Err(Failure::Unsupported(
                    "three-member admission requires both original built Idles",
                ));
            }
            for remote in &remote_idles {
                if !remote.ready || remote.removal.is_some() {
                    return Err(Failure::Unsupported(
                        "configuration requires a successfully built FM Idle",
                    ));
                }
                let opened = remote
                    .reply
                    .as_ref()
                    .ok_or(Failure::Unsupported("missing peer Open"))?;
                let secondary = local(&body.configuration, &remote.target)?;
                let expected_remote = if body.configuration.unit.target == 1 {
                    current
                        .reconfiguration
                        .as_ref()
                        .filter(|c| {
                            c.stage == ConfigurationStage::Complete && c.request.unit.target == 2
                        })
                        .and_then(|c| {
                            c.request
                                .replicas
                                .0
                                .iter()
                                .find(|r| r.node == remote.target)
                        })
                        .ok_or(Failure::Unsupported(
                            "retirement requires completed active membership",
                        ))?
                } else {
                    &opened.replica
                };
                if !peers.contains(&remote.target)
                    || remote.fm_request.is_none()
                    || secondary.id != expected_remote.id
                    || secondary.instance != expected_remote.instance
                    || secondary.replication_endpoint != expected_remote.replication_endpoint
                    || secondary.service_endpoint != expected_remote.service_endpoint
                    || local(&body.configuration, &admission.local_node)?.id
                        != current.body.replica.id
                    || local(&body.configuration, &admission.local_node)?.instance
                        != current.body.replica.instance
                    || local(&body.configuration, &admission.local_node)?.replication_endpoint
                        != current.body.replica.replication_endpoint
                    || local(&body.configuration, &admission.local_node)?.service_endpoint
                        != current.body.replica.service_endpoint
                {
                    return Err(Failure::Admission(
                        "configuration changed original replica ownership",
                    ));
                }
            }
            if !repair && current.remote_idles.len() != body.configuration.replicas.0.len() - 1 {
                return Err(Failure::Admission(
                    "configuration omitted a remote build owner",
                ));
            }
            let mut effects = vec![];
            description::update(&mut state, &body.configuration.service, &mut effects);
            apply_body(&mut state, &body.configuration, &admission.local_node)?;
            state.reconfiguration = Some(Reconfiguration {
                request: body.configuration,
                secondary_loss: false,
                stage: ConfigurationStage::Catchup,
                error: 0,
                history: current.reconfiguration.as_ref().map_or_else(Vec::new, |c| {
                    let mut history = if repair { vec![] } else { c.history.clone() };
                    history.push(c.request.clone());
                    history
                }),
                deactivated: vec![],
                activated: vec![],
            });
            effects.extend(pending_effects(&state));
            Ok(lifecycle::changed(state, effects, true))
        }
        Kind::Activate { source, generation } => {
            if !admitted(
                source,
                generation,
                peer.ok_or(Failure::Admission("no configured peer"))?,
                admission,
            )? {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let body: Activate =
                from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid Activate"))?;
            if current.body.service.persisted {
                return activate_persisted(current, admission, view, source, generation, body);
            }
            if current
                .reconfiguration
                .as_ref()
                .is_some_and(|c| c.redirected_activation() && c.request == body.configuration)
            {
                if local_primary(current) != *source
                    || current.primary_deactivation
                        != Some((body.deactivation.epoch, body.deactivation.catchup_lsn))
                {
                    return Ok(Transition::ignored(Disposition::IgnoredStale));
                }
                return Ok(Transition {
                    update: Update::None,
                    effects: pending_effects(current),
                    disposition: Disposition::Applied,
                });
            }
            let secondary_loss = secondary_transition(&body.configuration, current);
            let repair = body.configuration.unit.target >= 2
                && valid_stateful_sizes(&body.configuration.service)
                && body.configuration.service == current.body.service
                && (completed_primary_change(current)
                    || current.reconfiguration.as_ref().is_some_and(|config| {
                        matches!(
                            config.stage,
                            ConfigurationStage::Complete | ConfigurationStage::Deactivated
                        ) && config.request.replicas.0.iter().any(|replica| {
                            replica.node == *source
                                && replica.current_role == NativeReplicaRole::Primary
                        })
                    })
                    || current.body.replica.current_role == NativeReplicaRole::Idle)
                && body.deactivation.epoch == body.configuration.unit.current
                && body.deactivation.catchup_lsn >= 0;
            let continued_secondary = completed_primary_change(current)
                && current.body.replica.current_role == NativeReplicaRole::Secondary
                && completed_configuration(current).is_some_and(|c| {
                    c.replicas
                        .0
                        .iter()
                        .any(|r| r.node == *source && r.current_role == NativeReplicaRole::Primary)
                })
                && current.primary_deactivation
                    == Some((body.deactivation.epoch, body.deactivation.catchup_lsn));
            if (current.fm_primary
                && !(completed_primary_change(current)
                    && current.body.replica.current_role == NativeReplicaRole::Secondary))
                || (!repair
                    && !continued_secondary
                    && current.peer_creation.as_ref().is_none_or(|origin| {
                        &origin.source != source || origin.deactivation != body.deactivation
                    }))
            {
                return Err(Failure::Unsupported(
                    "Activate requires the original built Idle source",
                ));
            }
            let deactivated =
                matches_deactivated(current, source, &body.configuration, &body.deactivation);
            if let Some(config) = &current.reconfiguration {
                if !deactivated && config.request != body.configuration {
                    if admission_drop(&body.configuration, &config.request)
                        || body
                            .configuration
                            .unit
                            .current
                            .older_than(config.request.unit.current)
                    {
                        return Ok(Transition::ignored(Disposition::IgnoredStale));
                    }
                    if (!repair && !secondary_loss) || config.stage != ConfigurationStage::Complete
                    {
                        return Err(Failure::Unsupported(
                            "secondary configuration supersession is gated",
                        ));
                    }
                } else if !deactivated {
                    return Ok(Transition {
                        update: Update::None,
                        effects: pending_effects(current),
                        disposition: Disposition::Applied,
                    });
                }
            }
            if !admission.owner_ready || !admission.node_open || !admission.node_activated {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            if !deactivated {
                shape(&body.configuration, current, source)?;
            }
            let expected = local(&body.configuration, &admission.local_node)?;
            if (!repair
                && !secondary_loss
                && current.body.replica.current_role != NativeReplicaRole::Idle)
                || expected.id != current.body.replica.id
                || expected.instance != current.body.replica.instance
                || expected.replication_endpoint != current.body.replica.replication_endpoint
                || expected.service_endpoint != current.body.replica.service_endpoint
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let mut state = current.clone();
            if repair {
                if !peers.contains(source)
                    || local(&body.configuration, source)?.current_role
                        != NativeReplicaRole::Primary
                    || (!completed_primary_change(current)
                        && current
                            .peer_creation
                            .as_ref()
                            .is_none_or(|p| p.source != *source))
                    || (completed_primary_change(current)
                        && current.swap.as_ref().is_none_or(|s| {
                            !s.body.replicas.0.iter().any(|r| {
                                r.node == *source && r.current_role == NativeReplicaRole::Primary
                            })
                        }))
                {
                    return Err(Failure::Admission(
                        "repair Activate requires the surviving Primary",
                    ));
                }
                if let Some(origin) = &mut state.peer_creation {
                    origin.source = source.clone();
                    origin.deactivation = body.deactivation.clone();
                }
                state.primary_deactivation =
                    Some((body.deactivation.epoch, body.deactivation.catchup_lsn));
            }
            let mut effects = vec![];
            description::update(&mut state, &body.configuration.service, &mut effects);
            apply_body(&mut state, &body.configuration, &admission.local_node)?;
            state.reconfiguration = Some(Reconfiguration {
                request: body.configuration,
                secondary_loss,
                stage: ConfigurationStage::Secondary,
                error: 0,
                history: vec![],
                deactivated: vec![],
                activated: vec![],
            });
            effects.extend(pending_effects(&state));
            Ok(lifecycle::changed(state, effects, true))
        }
        Kind::Deactivate { source, generation } => {
            if !admitted(
                source,
                generation,
                peer.ok_or(Failure::Admission("no configured peer"))?,
                admission,
            )? {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let body: Deactivate =
                from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid Deactivate"))?;
            if current.body.service.persisted
                && view.persisted_return.as_ref().is_none_or(|r| {
                    r.primary.node != *source
                        || r.generation != generation.number
                        || r.generation != admission.generation
                        || r.retained.as_ref().is_none_or(|(s, history)| {
                            s.node != admission.local_node || *history != body.deactivation
                        })
                        || !r.matches_quorum_admission(&body.configuration)
                })
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            if current
                .reconfiguration
                .as_ref()
                .is_some_and(|c| admission_drop(&body.configuration, &c.request))
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let secondary_loss = secondary_transition(&body.configuration, current);
            if (completed_configuration(current).is_some() || secondary_loss)
                && valid_stateful_sizes(&body.configuration.service)
                && body.configuration.service == current.body.service
                && body.configuration.unit.current.data_loss == current.body.unit.current.data_loss
                && body.configuration.unit.current.configuration & !0xffff_ffff
                    == current.body.unit.current.configuration & !0xffff_ffff
            {
                // A same-epoch retry replays the acknowledgement without rewriting
                // the survivor's intermediate configuration. Activate installs the drop.
                if !body.force
                    && matches_deactivated(current, source, &body.configuration, &body.deactivation)
                {
                    return Ok(Transition {
                        update: Update::None,
                        effects: vec![deactivate_reply(current)],
                        disposition: Disposition::Applied,
                    });
                }
                if current.reconfiguration.as_ref().is_some_and(|c| {
                    c.request == body.configuration
                        && matches!(
                            c.stage,
                            ConfigurationStage::Secondary | ConfigurationStage::Complete
                        )
                }) {
                    return Ok(Transition::ignored(Disposition::IgnoredStale));
                }
                if current.phase != Phase::Ready
                    || current.runtime.is_none()
                    || !admission.owner_ready
                    || !admission.node_open
                    || !admission.node_activated
                {
                    return Ok(Transition::ignored(Disposition::IgnoredNotReady));
                }
                let ready = ready_admission(&body.configuration);
                shape(
                    ready.as_ref().unwrap_or(&body.configuration),
                    current,
                    source,
                )?;
                let expected = local(&body.configuration, &admission.local_node)?;
                if body.force
                    || (current.fm_primary
                        && !(completed_primary_change(current)
                            && current.body.replica.current_role == NativeReplicaRole::Secondary))
                    || expected.previous_role != NativeReplicaRole::Secondary
                    || expected.current_role != NativeReplicaRole::Secondary
                    || expected.id != current.body.replica.id
                    || expected.instance != current.body.replica.instance
                    || (!secondary_loss
                        && !current.body.service.persisted
                        && body.deactivation.epoch != body.configuration.unit.current)
                    || (secondary_loss
                        && (completed_configuration(current).is_none_or(|c| {
                            !c.replicas.0.iter().any(|r| {
                                r.node == *source && r.current_role == NativeReplicaRole::Primary
                            })
                        }) || current.primary_deactivation.map_or_else(
                            || {
                                current
                                    .peer_creation
                                    .as_ref()
                                    .is_none_or(|p| p.deactivation != body.deactivation)
                            },
                            |(epoch, catchup_lsn)| {
                                body.deactivation != ReplicaDeactivationInfo { epoch, catchup_lsn }
                            },
                        )))
                    || current.primary_deactivation.map_or_else(
                        || {
                            current.peer_creation.as_ref().is_none_or(|p| {
                                body.deactivation.catchup_lsn < p.deactivation.catchup_lsn
                            })
                        },
                        |(_, lsn)| body.deactivation.catchup_lsn < lsn,
                    )
                    || (!secondary_loss
                        && completed_configuration(current).is_none_or(|configuration| {
                            !configuration.replicas.0.iter().any(|r| {
                                r.node == *source && r.current_role == NativeReplicaRole::Primary
                            })
                        }))
                {
                    return Err(Failure::Admission(
                        "repair Deactivate requires the exact surviving S/S and history",
                    ));
                }
                let mut state = current.clone();
                if let Some(origin) = &mut state.peer_creation {
                    origin.source = source.clone();
                    origin.deactivation = body.deactivation.clone();
                }
                state.primary_deactivation =
                    Some((body.deactivation.epoch, body.deactivation.catchup_lsn));
                apply_body(&mut state, &body.configuration, &admission.local_node)?;
                state.reconfiguration = Some(Reconfiguration {
                    request: body.configuration,
                    secondary_loss,
                    stage: ConfigurationStage::Deactivated,
                    error: 0,
                    history: vec![],
                    deactivated: vec![],
                    activated: vec![],
                });
                state.intermediate_configuration = Some(
                    state
                        .reconfiguration
                        .as_ref()
                        .expect("configuration")
                        .request
                        .clone(),
                );
                let reply = deactivate_reply(&state);
                return Ok(lifecycle::changed(state, vec![reply], true));
            }
            if body
                .configuration
                .unit
                .current
                .older_than(current.body.unit.current)
                || local(&body.configuration, &admission.local_node)?.instance
                    < current.body.replica.instance
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            if !admission.owner_ready || !admission.node_open || !admission.node_activated {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            if body.force
                || current.fm_primary
                || current.phase != Phase::Ready
                || current.runtime.is_none()
                || current.peer_creation.as_ref().is_none_or(|p| {
                    p.source != *source || p.deactivation != body.deactivation || p.host_down
                })
                || current.reconfiguration.as_ref().is_none_or(|c| {
                    c.stage != ConfigurationStage::Complete || c.request.unit.target != 2
                })
            {
                return Err(Failure::Unsupported(
                    "only healthy original S/N retirement is enabled",
                ));
            }
            shape(&body.configuration, current, source)?;
            let replica = local(&body.configuration, &admission.local_node)?;
            let mut expected = current.body.replica.clone();
            expected.previous_role = NativeReplicaRole::Secondary;
            expected.current_role = NativeReplicaRole::None;
            if replica != &expected {
                return Err(Failure::Admission(
                    "retirement changed Secondary identity/endpoints",
                ));
            }
            let prior = current
                .reconfiguration
                .as_ref()
                .expect("active configuration");
            if local(&body.configuration, source)? != local(&prior.request, source)? {
                return Err(Failure::Admission(
                    "retirement changed Primary identity/endpoints",
                ));
            }
            let mut state = current.clone();
            let mut effects = vec![];
            description::update(&mut state, &body.configuration.service, &mut effects);
            apply_body(&mut state, &body.configuration, &admission.local_node)?;
            state.reconfiguration = Some(Reconfiguration {
                request: body.configuration,
                secondary_loss: false,
                stage: ConfigurationStage::Retiring,
                error: 0,
                history: vec![prior.request.clone()],
                deactivated: vec![],
                activated: vec![],
            });
            state.intermediate_configuration = Some(
                state
                    .reconfiguration
                    .as_ref()
                    .expect("configuration")
                    .request
                    .clone(),
            );
            lifecycle::start_close(&mut state, CloseMode::Deactivate, work.id, &mut effects);
            Ok(lifecycle::changed(state, effects, true))
        }
        Kind::DeactivateReply { source, generation } => {
            if !admitted(
                source,
                generation,
                peer.ok_or(Failure::Admission("no configured peer"))?,
                admission,
            )? {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let body: DeactivateReply = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid DeactivateReply"))?;
            let Some(config) = current
                .reconfiguration
                .as_ref()
                .filter(|c| c.stage == ConfigurationStage::Deactivate)
            else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            let target = local(&config.request, source)?;
            let returning = current.body.service.persisted
                && view.persisted_return.as_ref().is_some_and(|r| {
                    r.generation == generation.number
                        && r.generation == admission.generation
                        && r.primary.node == admission.local_node
                        && r.retained.as_ref().is_some_and(|(s, _)| s.node == *source)
                        && body.unit == config.request.unit
                        && body.replica == identity(target)
                });
            if !(current.fm_primary || returning)
                || !matches_deactivate_reply(&body, &config.request.unit, target)
                || target.previous_role != NativeReplicaRole::Secondary
                || !target.up
                || config.deactivated.contains(source)
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let mut state = current.clone();
            let config = state.reconfiguration.as_mut().expect("owned configuration");
            config.deactivated.push(source.clone());
            if config
                .request
                .replicas
                .0
                .iter()
                .filter(|r| r.previous_role == NativeReplicaRole::Secondary && r.up)
                .all(|r| config.deactivated.contains(&r.node))
            {
                config.stage = if config.request.unit.target == 1 {
                    ConfigurationStage::End
                } else if config
                    .request
                    .replicas
                    .0
                    .iter()
                    .any(|r| r.up && r.current_role == NativeReplicaRole::Secondary)
                {
                    ConfigurationStage::Activate
                } else {
                    ConfigurationStage::End
                };
            }
            Ok(lifecycle::changed(
                state.clone(),
                pending_effects(&state),
                true,
            ))
        }
        Kind::ActivateReply { source, generation } => {
            if !admitted(
                source,
                generation,
                peer.ok_or(Failure::Admission("no configured peer"))?,
                admission,
            )? {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let body: ActivateReply =
                from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid ActivateReply"))?;
            let Some(config) = &current.reconfiguration else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            let persisted = current.persisted_membership().is_some();
            if !(current.fm_primary
                || (persisted
                    && current.body.replica.current_role == NativeReplicaRole::Primary
                    && generation.number == admission.generation))
                || config.stage != ConfigurationStage::Activate
                || body.error != 0
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let stable = stable(rap_configuration(current));
            let expected = local(&stable, source)?;
            if !expected.up
                || expected.current_role != NativeReplicaRole::Secondary
                || expected.state != NativeReplicaState::Ready
                || ((persisted || !matches_identity_reply(&body, &stable.unit, expected))
                    && (body.unit != stable.unit || body.replica != *expected))
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let mut state = current.clone();
            let config = state.reconfiguration.as_mut().expect("owned configuration");
            if config.activated.contains(source) {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            config.activated.push(source.clone());
            if config
                .request
                .replicas
                .0
                .iter()
                .filter(|r| r.current_role == NativeReplicaRole::Secondary && r.up)
                .all(|r| config.activated.contains(&r.node))
            {
                config.stage = ConfigurationStage::End;
            }
            Ok(lifecycle::changed(
                state.clone(),
                pending_effects(&state),
                true,
            ))
        }
        Kind::CompleteConfiguration(_) => {
            let body: ConfigurationCompletion = from_slice(&work.bytes)
                .map_err(|_| Failure::Admission("invalid RAP configuration completion"))?;
            let Some(config) = &current.reconfiguration else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            let flags = match config.stage {
                ConfigurationStage::Catchup => NativeProxyFlags::CATCH_UP,
                ConfigurationStage::End if pending_admission_removal(current).is_none() => {
                    NativeProxyFlags::END_RECONFIGURATION
                }
                ConfigurationStage::Secondary => NativeProxyFlags::NONE,
                _ => return Ok(Transition::ignored(Disposition::IgnoredStale)),
            };
            let mut local = body.local.clone();
            local.first_lsn = current.body.replica.first_lsn;
            local.last_lsn = current.body.replica.last_lsn;
            let rap = rap_configuration(current);
            if body.unit != rap.unit
                || body.flags != flags
                || local != current.body.replica
                || body.replicas != rap.replicas
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let mut state = current.clone();
            state
                .reconfiguration
                .as_mut()
                .expect("owned configuration")
                .error = body.error;
            if body.error != 0 {
                return Ok(lifecycle::changed(state, vec![], false));
            }
            if config.stage == ConfigurationStage::Catchup {
                let repair = completed_primary_change(current) && !config.secondary_loss;
                if repair && !current.body.service.persisted {
                    if body.local.last_lsn < 0 {
                        return Err(Failure::Admission(
                            "repair catch-up requires actual initialized progress",
                        ));
                    }
                    state.primary_deactivation = Some((body.unit.current, body.local.last_lsn));
                }
                state
                    .reconfiguration
                    .as_mut()
                    .expect("owned configuration")
                    .stage = if config.request.unit.target == 1
                    || ((repair || config.secondary_loss)
                        && config
                            .request
                            .replicas
                            .0
                            .iter()
                            .any(|r| r.previous_role == NativeReplicaRole::Secondary && r.up))
                {
                    ConfigurationStage::Deactivate
                } else if config
                    .request
                    .replicas
                    .0
                    .iter()
                    .any(|r| r.up && r.current_role == NativeReplicaRole::Secondary)
                {
                    ConfigurationStage::Activate
                } else {
                    ConfigurationStage::End
                };
                state.intermediate_configuration = state.configuration.clone();
            } else {
                let stable = stable(if current.body.service.persisted {
                    rap
                } else {
                    &config.request
                });
                apply_body(&mut state, &stable, &admission.local_node)?;
                // The restored 3/2 CC replaces the two-voter election only
                // when this owner's Secondary update or Primary End commits.
                if stable.service.persisted && stable.unit.target == 3 {
                    state.swap = None;
                }
                state
                    .configuration
                    .as_mut()
                    .expect("configuration")
                    .replicas
                    .0
                    .retain(|replica| replica.current_role.is_active());
                if state.fm_primary && config.request.unit.target == 1 {
                    state.remote_idles.clear();
                }
                if state.fm_primary && config.secondary_loss && secondary_removal(&config.request) {
                    state.remote_idles.retain(|idle| {
                        config
                            .request
                            .replicas
                            .0
                            .iter()
                            .any(|r| r.node == idle.target && r.current_role.is_active())
                    });
                }
                state
                    .reconfiguration
                    .as_mut()
                    .expect("owned configuration")
                    .stage = ConfigurationStage::Complete;
            }
            Ok(lifecycle::changed(
                state.clone(),
                pending_effects(&state),
                true,
            ))
        }
        Kind::RetryConfiguration => {
            if current
                .reconfiguration
                .as_ref()
                .is_some_and(|c| c.stage != ConfigurationStage::Complete)
            {
                Ok(Transition {
                    update: Update::None,
                    effects: pending_effects(current),
                    disposition: Disposition::Applied,
                })
            } else {
                Ok(Transition::ignored(Disposition::IgnoredStale))
            }
        }
        _ => unreachable!(),
    }
}
