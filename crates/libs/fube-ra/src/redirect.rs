//! A completed Phase 1 recommendation is not a completed promotion.
use super::*;

pub(super) fn recommendation(body: &Configuration, selected: &NodeInstance) -> Configuration {
    let mut change = body.clone();
    for r in &mut change.replicas.0 {
        r.previous_role = NativeReplicaRole::None;
        if r.node != *selected {
            r.first_lsn = -1;
            r.last_lsn = -1;
        }
    }
    change
}

pub(super) fn reverted(body: &Configuration, node: &NodeInstance) -> Configuration {
    let mut configuration = body.clone();
    for r in &mut configuration.replicas.0 {
        r.current_role = r.previous_role;
        r.first_lsn = -1;
        r.last_lsn = -1;
    }
    configuration
        .replicas
        .0
        .retain(|r| r.node == *node || r.previous_role != NativeReplicaRole::Idle);
    configuration
}

impl EntityState {
    fn reverted_secondary(&self) -> bool {
        let local = &self.body.replica;
        self.phase == Phase::Ready
            && !self.fm_primary
            && self.fm_stage == FmStage::None
            && self.peer_opened_lifetime()
            && !self.peer_terminal_report()
            && !self.local_deleted
            && self.close_mode.is_none()
            && self.role_error.is_none()
            && self.remote_idles.is_empty()
            && self.progress_query.is_none()
            && self.forced_deactivation.is_none()
            && self.intermediate_configuration.is_none()
            && local.service_endpoint.is_empty()
            && local.current_role == NativeReplicaRole::Secondary
            && local.previous_role == NativeReplicaRole::Secondary
            && local.up
            && local.state == NativeReplicaState::Ready
    }

    /// Selected peer of a reverted, first-round volatile 3/2 recommendation.
    /// This proves neither delivery to FM nor acceptance of the redirect.
    pub fn redirect_survivor(&self) -> Option<&Replica> {
        use NativeReplicaRole::{Primary, Secondary};
        let swap = self.swap.as_ref()?;
        let admission = self.reconfiguration.as_ref()?;
        let intent = &swap.intent;
        if swap.stage != SwapStage::ChangeConfiguration
            || !self.reverted_secondary()
            || self.body.service.persisted
            || !self.body.service.stateful
            || (intent.unit.target, intent.unit.minimum) != (3, 2)
            || self.body.unit != intent.unit
            || self.body.service != intent.service
            || admission.stage != ConfigurationStage::Complete
            || admission.error != 0
            || admission.secondary_loss
            || admission.request.unit.current != intent.unit.previous
            || intent.unit.previous.configuration.checked_add(PRIMARY_STEP)
                != Some(intent.unit.current.configuration)
            || swap.error != 0
            || !swap.ordinary_failover()
            || swap.endpoint_available
            || swap.refresh_pending
            || intent.replicas.0.len() != 3
            || validate_failover(intent, self, false).is_err()
        {
            return None;
        }

        let [reply] = swap.remote_progress.as_slice() else {
            return None;
        };
        let local = &self.body.replica;
        let peer = &reply.replica.replica;
        let sample = swap.local_progress.as_ref()?;
        let history = deactivation(self).ok()?;
        if sample.node != local.node
            || sample.current_role != Primary
            || peer.current_role != Secondary
            || !peer.up
            || reply.replica.unit != intent.unit
            || reply.replica.error != 0
            || !swap.accepts_history(history.epoch)
            || history.catchup_lsn < 0
            || !swap.accepts_history(reply.deactivation.epoch)
            || reply.deactivation.catchup_lsn < 0
            || !intent.replicas.0.iter().any(|r| {
                r.previous_role == Primary
                    && r.current_role == NativeReplicaRole::None
                    && !r.up
                    && r.state == NativeReplicaState::Dropped
            })
        {
            return None;
        }
        let mut attempted = intent.clone();
        for progress in [sample, peer] {
            if progress.first_lsn < 0
                || progress.last_lsn < 0
                || !same_replica(progress, replica(intent, &progress.node).ok()?)
            {
                return None;
            }
            replace(&mut attempted, progress.clone()).ok()?;
        }
        let restored = self.configuration.as_ref()?;
        (attempted == swap.body
            && swap.change.as_ref()? == &recommendation(&attempted, &peer.node)
            && *restored == reverted(&attempted, &local.node)
            && replica(restored, &local.node).ok()? == local)
            .then_some(peer)
    }
}
