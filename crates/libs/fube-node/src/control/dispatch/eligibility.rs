//! Revalidate committed state before handing off a retained reply.
use crate::local::Node;
use fube_ra::{
    entity as ra,
    protocol::{NativeReplicaRole, NativeReplicaState},
};

pub(super) fn peer_obsolete(node: &Node, reply: &ra::Dispatched) -> bool {
    if ((node.activation().is_persisted_successor()
        && !node
            .snapshot(reply.entity)
            .committed
            .is_some_and(|s| s.peer_creation.is_some()))
        || node
            .snapshot(reply.entity)
            .committed
            .is_some_and(|state| state.rejoining_secondary()))
        && matches!(
            reply.effect,
            ra::Effect::PeerGetLsn { .. }
                | ra::Effect::PeerGetLsnReply { .. }
                | ra::Effect::PeerCreateReplica { .. }
                | ra::Effect::PeerCreateReplicaReply { .. }
                | ra::Effect::PeerDeactivate { .. }
                | ra::Effect::PeerDeactivateReply { .. }
                | ra::Effect::PeerActivate { .. }
                | ra::Effect::PeerActivateReply { .. }
        )
    {
        return recovery_obsolete(node, reply);
    }
    if let ra::Effect::PeerCreateReplica { target, body } = &reply.effect {
        if body.replica.0.service.persisted {
            let snapshot = node.snapshot(reply.entity);
            return snapshot.fenced
                || snapshot.committed.is_none_or(|state| {
                    !state.persisted_build_primary()
                        || state.remote_idle(target).is_none_or(|remote| {
                            remote.body.as_ref() != body.as_ref() || remote.reply.is_some()
                        })
                });
        }
    }
    if let ra::Effect::PeerCreateReplicaReply { target, body } = &reply.effect {
        if body.error == 0 {
            let snapshot = node.snapshot(reply.entity);
            return snapshot.fenced
                || snapshot.committed.is_none_or(|state| {
                    state.phase != ra::Phase::Ready
                        || state.body.unit != body.unit
                        || state.body.replica != body.replica
                        || state
                            .peer_creation
                            .as_ref()
                            .is_none_or(|p| p.source != *target)
                });
        }
    }
    if let ra::Effect::PeerGetLsnReply { body, .. } = &reply.effect {
        let missing = body.replica.error == fube_ra::protocol::GET_LSN_NOT_FOUND;
        if missing || body.is_closed() {
            let snapshot = node.snapshot(reply.entity);
            return snapshot.fenced
                || match snapshot.committed {
                    None => !missing,
                    Some(state) => {
                        state.phase != ra::Phase::Closed
                            || state.body.unit.current != body.replica.unit.current
                            || (state.body.replica.id == body.replica.replica.id)
                                != body.is_closed()
                    }
                };
        }
    }
    let swap_unit = match &reply.effect {
        ra::Effect::PeerContinueSwap { body, .. } => Some(&body.configuration.unit),
        ra::Effect::PeerGetLsn { body, .. } => Some(&body.unit),
        ra::Effect::PeerGetLsnReply { body, .. } => Some(&body.replica.unit),
        ra::Effect::PeerDeactivate { body, .. } if body.force => Some(&body.configuration.unit),
        _ => None,
    };
    if let Some(unit) = swap_unit {
        let snapshot = node.snapshot(reply.entity);
        if snapshot.fenced || snapshot.committed.is_none_or(|s| {
            s.phase != ra::Phase::Ready
                || (s.swap.is_none() && s.progress_query.is_none())
                || s.body.unit.current != unit.current
                || matches!(&reply.effect, ra::Effect::PeerGetLsn { target, .. }
                if s.swap.as_ref().is_none_or(|swap| {
                    swap.stage != ra::SwapStage::GetLsn
                        || !swap.body.replicas.0.iter().any(|r| r.node == *target && r.up)
                        || swap.remote_progress.iter().any(|p| p.replica.replica.node == *target)
                }))
                || matches!(&reply.effect, ra::Effect::PeerDeactivate { target, .. }
                if s.swap.as_ref().is_none_or(|swap| {
                    swap.intent.unit != *unit || !swap.restarting.contains(target)
                }))
        }) {
            return true;
        }
    }
    if let ra::Effect::PeerActivate { target, body } = &reply.effect {
        if body.configuration.service.persisted {
            let snapshot = node.snapshot(reply.entity);
            return snapshot.fenced
                || snapshot.committed.is_none_or(|state| {
                    state.phase != ra::Phase::Ready
                        || state
                            .reconfiguration
                            .as_ref()
                            .is_none_or(|c| c.stage != ra::ConfigurationStage::Activate)
                        || state.persisted_membership() != Some(&body.configuration)
                        || state.primary_deactivation
                            != Some((body.deactivation.epoch, body.deactivation.catchup_lsn))
                        || !body.configuration.replicas.0.iter().any(|r| {
                            r.node == *target && r.current_role == NativeReplicaRole::Secondary
                        })
                });
        }
    }
    let phase_request = match &reply.effect {
        ra::Effect::PeerDeactivate { target, body } if !body.force => {
            Some((target, &body.configuration, ra::SwapStage::Deactivate))
        }
        ra::Effect::PeerActivate { target, body } => {
            Some((target, &body.configuration, ra::SwapStage::Activate))
        }
        _ => None,
    };
    if let Some((target, request, stage)) = phase_request {
        let snapshot = node.snapshot(reply.entity);
        if let Some(swap) = snapshot
            .committed
            .as_ref()
            .and_then(|s| s.swap.as_ref())
            .filter(|s| s.failover && s.intent.unit == request.unit)
        {
            return snapshot.fenced
                || swap.stage != stage
                || swap.body != *request
                || !swap
                    .body
                    .replicas
                    .0
                    .iter()
                    .any(|r| r.node == *target && r.up);
        }
    }
    if let ra::Effect::PeerDeactivateReply { body, .. }
    | ra::Effect::PeerActivateReply { body, .. } = &reply.effect
    {
        // Closed metadata replies echo the requester's instance. A new
        // lifetime must invalidate the reply even at the same CC epoch.
        if body.replica.up
            && body.replica.state == NativeReplicaState::Ready
            && body.replica.current_role == NativeReplicaRole::None
        {
            let snapshot = node.snapshot(reply.entity);
            if let Some(state) = snapshot.committed.filter(|s| s.phase == ra::Phase::Closed) {
                return snapshot.fenced
                    || state.body.unit != body.unit
                    || state.body.replica.node != body.replica.node
                    || state.body.replica.id != body.replica.id;
            }
        }
    }
    if let ra::Effect::PeerDeactivateReply { body, target } = &reply.effect {
        let snapshot = node.snapshot(reply.entity);
        if snapshot.fenced
            || snapshot.committed.is_none_or(|state| {
                let survivor_ack = state.phase == ra::Phase::Ready
                    && (state
                        .reconfiguration
                        .as_ref()
                        .is_some_and(|c| c.stage == ra::ConfigurationStage::Deactivated)
                        || state
                            .swap
                            .as_ref()
                            .is_some_and(|s| s.failover && s.stage == ra::SwapStage::Deactivated));
                (!survivor_ack && state.phase != ra::Phase::Closed)
                    || state.body.unit != body.unit
                    || state.body.replica.id != body.replica.id
                    || state.body.replica.instance != body.replica.instance
                    || (!survivor_ack
                        && !state.forced_deactivation.as_ref().is_some_and(|owner| {
                            owner.source == *target && owner.request.configuration.unit == body.unit
                        })
                        && state
                            .peer_creation
                            .as_ref()
                            .is_none_or(|p| !p.close_completed || p.host_down))
            })
        {
            return true;
        }
    }
    if let ra::Effect::PeerActivateReply { body, target } = &reply.effect {
        let snapshot = node.snapshot(reply.entity);
        if snapshot.fenced
            || snapshot.committed.is_none_or(|state| {
                state.phase != ra::Phase::Ready
                    || state.body.unit != body.unit
                    || state.body.replica != body.replica
                    || if state
                        .reconfiguration
                        .as_ref()
                        .is_some_and(|c| c.request.unit.current == body.unit.current)
                    {
                        state.reconfiguration.as_ref().is_none_or(|config| {
                            config.stage != ra::ConfigurationStage::Complete
                                || !config.request.replicas.0.iter().any(|r| {
                                    r.node == *target
                                        && r.current_role == NativeReplicaRole::Primary
                                })
                        })
                    } else {
                        state
                            .swap
                            .as_ref()
                            .is_none_or(|swap| swap.stage != ra::SwapStage::Complete)
                    }
            })
        {
            return true;
        }
    }

    false
}

fn recovery_obsolete(node: &Node, reply: &ra::Dispatched) -> bool {
    let snapshot = node.snapshot(reply.entity);
    snapshot.fenced
        || snapshot.committed.is_none_or(|state| {
            state
                .pair_recovery_actions(&node.generation_state().receive)
                .is_none_or(|effects| !effects.contains(&reply.effect))
        })
}

pub(super) fn fm_obsolete(node: &Node, reply: &ra::Dispatched) -> bool {
    if let ra::Effect::DataLossReport(body) = &reply.effect {
        let snapshot = node.snapshot(reply.entity);
        return snapshot.fenced
            || snapshot.committed.is_none_or(|state| {
                state.phase != ra::Phase::Ready
                    || state.body.unit != body.unit
                    || state
                        .swap
                        .as_ref()
                        .and_then(ra::PrimarySwap::data_loss_report)
                        .as_ref()
                        != Some(body.as_ref())
            });
    }
    if let ra::Effect::ReplicaEndpointUpdated(body) = &reply.effect {
        let snapshot = node.snapshot(reply.entity);
        if snapshot.fenced
            || snapshot.committed.is_none_or(|s| {
                s.phase != ra::Phase::Ready
                    || s.body.as_ref() != body.as_ref()
                    || s.body.replica.current_role != NativeReplicaRole::Primary
                    || s.swap.as_ref().is_none_or(|swap| !swap.endpoint_available)
            })
        {
            return true;
        }
    }
    if let ra::Effect::DoReconfigurationReply(body) = &reply.effect {
        if node.activation().is_persisted_successor() && body.unit.target == 2 {
            return recovery_obsolete(node, reply);
        }
        let snapshot = node.snapshot(reply.entity);
        if snapshot.fenced
            || snapshot.committed.is_none_or(|state| {
                state.phase != ra::Phase::Ready
                    || state.body.replica.current_role != NativeReplicaRole::Primary
                    || state.body.unit != body.unit
                    || if state
                        .reconfiguration
                        .as_ref()
                        .is_some_and(|config| config.request.unit.current == body.unit.current)
                    {
                        state
                            .reconfiguration
                            .as_ref()
                            .is_none_or(|config| config.stage != ra::ConfigurationStage::Complete)
                    } else {
                        state.swap.as_ref().is_none_or(|swap| {
                            swap.stage != ra::SwapStage::Complete || swap.body.unit != body.unit
                        })
                    }
            })
        {
            return true;
        }
    }
    if let ra::Effect::ChangeConfiguration(body) = &reply.effect {
        if body.service.persisted {
            return recovery_obsolete(node, reply);
        }
        let snapshot = node.snapshot(reply.entity);
        if snapshot.fenced
            || snapshot.committed.is_none_or(|s| {
                s.phase != ra::Phase::Ready
                    || s.swap.as_ref().is_none_or(|swap| {
                        swap.stage != ra::SwapStage::ChangeConfiguration
                            || swap.change.as_ref() != Some(body.as_ref())
                    })
            })
        {
            return true;
        }
    }
    if let ra::Effect::AddReplicaReply(body) | ra::Effect::RemoveReplicaReply(body) = &reply.effect
    {
        let removing = matches!(reply.effect, ra::Effect::RemoveReplicaReply(_));
        let snapshot = node.snapshot(reply.entity);
        if !removing
            && snapshot
                .committed
                .as_ref()
                .is_some_and(|state| state.rejoining_secondary())
        {
            return recovery_obsolete(node, reply);
        }
        if snapshot.fenced
            || snapshot.committed.as_ref().is_none_or(|state| {
                state.phase != ra::Phase::Ready
                    || (!state.fm_primary && (removing || !state.persisted_build_primary()))
                    || match state.remote_idle(&body.replica.node) {
                        Some(remote) if removing => {
                            !remote.matches_remove_reply(reply.operation, body)
                        }
                        Some(remote) => remote.add_reply().as_ref() != Some(body),
                        None => {
                            !removing
                                || body.error != 0
                                || body.unit != state.body.unit
                                || !node.executor().is_peer(&body.replica.node)
                                || !state.absent_idle(&body.replica)
                        }
                    }
            })
        {
            return true;
        }
    }

    false
}
