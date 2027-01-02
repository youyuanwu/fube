//! Both configured replicas have reopened. Each FM selection requires
//! fresh status on both replicas, even when returning to an earlier candidate.
use super::*;
use live_recovery::LiveHistory;
use NativeReplicaRole::{Idle, Primary, Secondary};
use NativeReplicaState::{InBuild, Ready, StandBy as StandByState};
use StandbyPrimaryAction as Work;

enum CopyRound<'a> {
    Redirect,
    Retry,
    Watched(ObservedMember<'a>),
}

enum LocalUpload {
    Acknowledged,
    Pending(u64),
}

pub(in crate::entity::replica_upload::standby) fn valid_recovery_peer(
    saved: &Replica,
    peer: &Replica,
) -> bool {
    peer.node.id == saved.node.id
        && peer.node.instance >= saved.node.instance
        && peer.id == saved.id
        && peer.instance > saved.instance
        && peer.version == saved.version
        && peer.up
        && peer.state == StandByState
        && peer.service_endpoint.is_empty()
        && !peer.replication_endpoint.is_empty()
        && (peer.first_lsn, peer.last_lsn) == (-1, -1)
}

fn recovered_member(view: &View) -> Result<&EntityState> {
    if !view.accepting
        || !view.node.activation.activated
        || !view.activation_seeded
        || !view.peers.is_empty()
        || view.stats.outstanding != 0
        || view.entities.len() != 1
    {
        return Err(Failure::Admission("expected an unbound recovered owner"));
    }
    view.entities
        .values()
        .next()
        .filter(|s| !s.fenced)
        .and_then(|s| s.committed.as_deref())
        .filter(|s| {
            s.phase == Phase::Ready
                && s.runtime.is_some()
                && s.usage.is_some()
                && s.primary_deactivation.is_some()
                && s.peer_creation.is_none()
                && s.reconfiguration.is_none()
                && s.pair_recovery.is_none()
        })
        .ok_or(Failure::Admission("expected a reopened configured replica"))
}

fn stable_member(saved: &Replica, peer: &Replica) -> bool {
    peer.previous_role == NativeReplicaRole::None
        && peer.current_role == saved.current_role
        && saved.up
        && saved.node.instance != 0
        && saved.state == Ready
        && saved.previous_role == NativeReplicaRole::None
        && saved.service_endpoint.is_empty()
        && saved.replication_endpoint.is_empty()
        && (saved.first_lsn, saved.last_lsn) == (-1, -1)
}

// The failed candidate reports [S/P, P/N Down] at E/E1. The former
// Primary reports [N/P, N/S InBuild] at E. Both reports are local-first.
fn validate_failed_election(
    view: &View,
    state: &EntityState,
    unit: &FailoverUnit,
    peer: &Replica,
    prior: &Replica,
    source: &NodeInstance,
) -> Option<()> {
    let local = &state.body.replica;
    let member = storage_load::live_membership(state).ok()?;
    member.validate(&state.body).ok()?;
    let mut observed = view.interrupted_rejoin.as_deref()?.clone();
    let (former, candidate, saved_former, saved_candidate) = if view.former_primary {
        if *unit != membership::recovery_unit(&state.body, false).ok()? {
            return None;
        }
        observed.previous_role = Primary;
        observed.current_role = NativeReplicaRole::None;
        observed.up = false;
        (local, peer, prior, &member.remote)
    } else {
        let mut stable = state.body.unit.clone();
        stable.current = stable.previous;
        stable.previous = Epoch::default();
        if *unit != stable || state.body.unit.previous.older_than(member.history.epoch) {
            return None;
        }
        observed.previous_role = NativeReplicaRole::None;
        observed.current_role = Secondary;
        observed.state = InBuild;
        observed.up = true;
        (peer, local, &member.remote, prior)
    };
    observed.first_lsn = -1;
    observed.last_lsn = -1;
    observed.service_endpoint.clear();
    observed.replication_endpoint.clear();
    if peer.node != *source
        || observed != *prior
        || former.previous_role != NativeReplicaRole::None
        || former.current_role != Primary
        || candidate.previous_role != Secondary
        || candidate.current_role != Primary
        || saved_former.previous_role != Primary
        || saved_former.current_role != NativeReplicaRole::None
        || saved_former.up
        || saved_former.state != Ready
        || saved_candidate.previous_role != NativeReplicaRole::None
        || saved_candidate.current_role != Secondary
        || !saved_candidate.up
        || saved_candidate.state != InBuild
    {
        return None;
    }
    for (current, saved) in [(former, saved_former), (candidate, saved_candidate)] {
        if current.node.instance <= saved.node.instance
            || !valid_recovery_peer(saved, current)
            || saved.instance.checked_add(1) != Some(current.instance)
        {
            return None;
        }
    }
    Some(())
}

// Both owners were fenced in the unchanged CC. Only the old Primary
// recorded its peer InBuild; neither StandBy can supply a saved vote.
fn interrupted_copy_assignment(
    view: &View,
    state: &EntityState,
    unit: &FailoverUnitInfo,
    source: &NodeInstance,
) -> Option<(Replica, bool, LiveHistory)> {
    let [p, s] = unit.replicas.0.as_slice() else {
        return None;
    };
    let candidate = view.former_primary;
    let local = &state.body.replica;
    let member = storage_load::live_membership(state).ok()?;
    member.validate(&state.body).ok()?;
    let (peer, previous) = if candidate {
        (&s.description, &p.description)
    } else {
        (&p.description, &s.description)
    };
    if unit.unit != state.body.unit
        || unit.unit.previous != Epoch::default()
        || [p, s]
            .iter()
            .any(|r| r.description.previous_role != NativeReplicaRole::None)
        || p.description.current_role != Primary
        || s.description.current_role != Secondary
        || peer.node != *source
    {
        return None;
    }
    for (current, saved) in [(local, previous), (peer, &member.remote)] {
        let expected = if current.current_role == Primary {
            Ready
        } else {
            InBuild
        };
        if saved.state != expected
            || current.current_role != saved.current_role
            || !membership::reopened_from(current, saved)
            || current.node.instance <= saved.node.instance
            || current.replication_endpoint.is_empty()
            || !current.service_endpoint.is_empty()
            || (current.first_lsn, current.last_lsn) != (-1, -1)
        {
            return None;
        }
    }
    let mut observed = view.interrupted_rejoin.as_deref()?.clone();
    observed.first_lsn = -1;
    observed.last_lsn = -1;
    observed.service_endpoint.clear();
    observed.replication_endpoint.clear();
    if observed != *previous {
        return None;
    }
    Some((peer.clone(), candidate, LiveHistory::Shared))
}

fn live_assignment(
    state: &EntityState,
    report: &FailoverUnitInfo,
    source: &NodeInstance,
) -> Option<(Replica, bool, LiveHistory)> {
    let local = &state.body.replica;
    let member = state.reopenable_membership()?;
    let saved = &member.remote;
    let mut other = report.clone();
    // LFUM uses configuration order, whereas membership comparisons use
    // the reporting owner first. A saved peer is never the reporter.
    if other.replicas.0.first()?.description.node != *source {
        other.replicas.0.reverse();
    }
    let [peer, old_local] = other.replicas.0.as_slice() else {
        return None;
    };
    let peer = &peer.description;
    let old = &old_local.description;
    if peer.node != *source
        || saved.instance < 0
        || old.instance < 0
        || peer.node.instance <= saved.node.instance
        || local.node.instance <= old.node.instance
        || !valid_recovery_peer(saved, peer)
        || !valid_recovery_peer(old, local)
    {
        return None;
    }
    if state.body.unit.previous == Epoch::default() && report.unit.previous == Epoch::default() {
        return (report.unit == state.body.unit
            && report.intermediate == Epoch::default()
            && report
                .replicas
                .0
                .iter()
                .all(|r| r.intermediate_role == NativeReplicaRole::None)
            && stable_member(saved, peer)
            && stable_member(old, local))
        .then(|| {
            (
                peer.clone(),
                local.current_role == Primary,
                LiveHistory::Shared,
            )
        });
    }
    let mut own = FailoverUnitInfo {
        unit: state.body.unit.clone(),
        service: state.body.service.clone(),
        replicas: ObjectArray(vec![ReplicaInfo {
            description: local.clone(),
            intermediate_role: NativeReplicaRole::None,
        }]),
        ..Default::default()
    };
    member.append_report(&mut own);
    let (candidate, history) = match (
        membership::live_pair(&own, &other),
        membership::live_pair(&other, &own),
    ) {
        (Some(history), None) => (true, history),
        (None, Some(history)) => (false, history),
        _ => return None,
    };
    let s = if candidate { &other } else { &own };
    if candidate {
        if own.intermediate == own.unit.current && saved.previous_role != Idle {
            // Only a stable ActivateReply can retire format 6 before End.
            if member.unconfirmed_peer.is_none() && s.unit.previous != Epoch::default() {
                return None;
            }
        } else if member.unconfirmed_peer.is_some()
            && s.intermediate != s.unit.current
            && s.intermediate != member.history.epoch
        {
            return None;
        }
    }
    let history = match history {
        membership::PairHistory::PrimaryAdvanced => LiveHistory::PrimaryAdvanced,
        membership::PairHistory::Shared
            if s.intermediate != Epoch::default() && s.intermediate != s.unit.current =>
        {
            LiveHistory::RetainedVote
        }
        membership::PairHistory::Shared => LiveHistory::Shared,
    };
    Some((peer.clone(), candidate, history))
}

impl Executor {
    /// Trusted composition supplies the authenticated source separately from
    /// its ordinary-FM inventory. Retain the exact lifetime for fresh control,
    /// without publishing it as membership or supplying any progress.
    pub fn bind_persisted_recovery_peer(
        &self,
        source: &NodeInstance,
        inventory: &LfumInventory,
    ) -> Result<()> {
        let mut view = lock(&self.shared.view);
        let state = recovered_member(&view)?;
        let binding =
            self.recovery_binding(&view, state, source, inventory, LocalUpload::Acknowledged)?;
        view.recovery_peer = Some(binding);
        view.peers.push(source.clone());
        Ok(())
    }

    pub fn unbound_copy_election_peer(
        &self,
        body: &AddInstance,
        source: &NodeInstance,
        inventory: &LfumInventory,
    ) -> Result<PersistedPeer> {
        self.observe_copy_candidate(body, source, inventory, LocalUpload::Acknowledged)
    }

    /// Observe only the current claimed upload. Its reply and ownership
    /// remain with this incarnation; no route is installed.
    pub fn pending_copy_upload_peer(
        &self,
        body: &AddInstance,
        upload: u64,
        source: &NodeInstance,
        inventory: &LfumInventory,
    ) -> Result<PersistedPeer> {
        self.observe_copy_candidate(body, source, inventory, LocalUpload::Pending(upload))
    }

    fn observe_copy_candidate(
        &self,
        body: &AddInstance,
        source: &NodeInstance,
        inventory: &LfumInventory,
        upload: LocalUpload,
    ) -> Result<PersistedPeer> {
        let view = lock(&self.shared.view);
        let state = recovered_member(&view)?;
        let binding = self.recovery_binding(&view, state, source, inventory, upload)?;
        if view.recovery_peer.is_some()
            || !binding.candidate
            || binding.failed_election != Some(body.unit.current)
            || state.body.as_ref() != body
        {
            return Err(Failure::Admission(
                "expected unbound copy election candidate",
            ));
        }
        let mut peer = PersistedPeer::from(storage_load::live_membership(state)?);
        peer.retry_peer.0 = Some(Box::new(binding.peer));
        peer.unbound_generation.0 = Some(binding.generation);
        if !peer.observed_copy_candidate(body) {
            return Err(Failure::Admission("expected failed copy election"));
        }
        Ok(peer)
    }

    fn recovery_binding(
        &self,
        view: &View,
        state: &EntityState,
        source: &NodeInstance,
        inventory: &LfumInventory,
        upload: LocalUpload,
    ) -> Result<PairBinding> {
        let local = &state.body.replica;
        let [unit] = inventory.units.0.as_slice() else {
            return Err(Failure::Admission("expected one recovered FT"));
        };
        if !self.shared.settings.persisted_pair
            || inventory.owner != Owner::Fm
            || inventory.source != self.shared.fm_authority.source()
            || inventory.source.id == source.id
            || inventory.generation != view.generations.receive
            || !inventory.any_replica_found
            || unit.report_from_primary
            || unit.local_deleted
            || unit.service != state.body.service
            || to_vec(unit).map_err(|_| Failure::Capacity)?.len()
                > self.shared.settings.max_command_bytes
        {
            return Err(Failure::Admission("inconsistent persisted recovery pair"));
        }
        let mut failed_election = None;
        let (peer, candidate, history) =
            if view.former_primary || view.interrupted_rejoin.is_some() {
                let local_inventory = match upload {
                    LocalUpload::Acknowledged => {
                        !view.generations.upload_pending
                            && view.generations.receive == view.generations.send
                    }
                    LocalUpload::Pending(id) => {
                        view.matches_pending_fm_upload(id, &inventory.source, state)
                    }
                };
                if inventory.upload == 0
                    || view.lfum_sequence == 0
                    || view.stats.effects != 0
                    || !local_inventory
                    || unit.intermediate != Epoch::default()
                    || unit
                        .replicas
                        .0
                        .iter()
                        .any(|r| r.intermediate_role != NativeReplicaRole::None)
                {
                    return Err(Failure::Admission("missing interrupted copy inventory"));
                }
                if unit.unit == state.body.unit {
                    interrupted_copy_assignment(view, state, unit, source)
                } else {
                    failed_election = Some(if view.former_primary {
                        unit.unit.current
                    } else {
                        state.body.unit.current
                    });
                    let [live, prior] = unit.replicas.0.as_slice() else {
                        return Err(Failure::Admission("expected failed election pair"));
                    };
                    validate_failed_election(
                        view,
                        state,
                        &unit.unit,
                        &live.description,
                        &prior.description,
                        source,
                    )
                    .map(|()| {
                        (
                            live.description.clone(),
                            !view.former_primary,
                            LiveHistory::Shared,
                        )
                    })
                }
            } else {
                live_assignment(state, unit, source)
            }
            .ok_or(Failure::Admission(
                "inconsistent persisted recovery reports",
            ))?;
        Ok(PairBinding {
            rejoin: false,
            failed_election,
            local_instance: local.instance,
            peer,
            candidate,
            history,
            generation: inventory.generation.clone(),
        })
    }

    fn returning_pair<'a>(
        &self,
        view: &'a View,
        inventory: &LfumInventory,
        unit: &FailoverUnitInfo,
    ) -> Result<(&'a EntityState, Membership)> {
        let invalid = || Failure::Admission("inconsistent persisted Secondary inventory");
        let state = view
            .entities
            .get(&unit.unit.id.guid.0)
            .filter(|snapshot| !snapshot.fenced)
            .and_then(|snapshot| snapshot.committed.as_deref())
            .ok_or_else(invalid)?;
        let member = storage_load::live_membership(state)?;
        member.validate(&state.body)?;
        if !self.shared.settings.persisted_pair
            || !view.accepting
            || !view.node.activation.activated
            || view.stats.outstanding != 0
            || view.persisted_failover.is_some()
            || view.persisted_return.is_some()
            || view.lfum_sequence == 0
            || view.generations.upload_pending
            || view.generations.send != view.generations.receive
            || state.phase != Phase::Ready
            || !state.body.replica.up
            || state.runtime.is_none()
            || state.usage.is_none()
            || state
                .reconfiguration
                .as_ref()
                .is_some_and(|r| r.stage != ConfigurationStage::Complete)
            || inventory.owner != Owner::Fm
            || inventory.upload == 0
            || inventory.source != self.shared.fm_authority.source()
            || inventory.generation != view.generations.receive
            || !inventory.any_replica_found
            || unit.local_deleted
            || unit.service != state.body.service
            || unit.intermediate != Epoch::default()
            || unit
                .replicas
                .0
                .iter()
                .any(|r| r.intermediate_role != NativeReplicaRole::None)
            || to_vec(unit).map_err(|_| Failure::Capacity)?.len()
                > self.shared.settings.max_command_bytes
        {
            return Err(invalid());
        }
        Ok((state, member))
    }

    /// The former Primary answered GetLSN and stayed open. Only the sender
    /// of the PC-only redirect restarted, after reverting both roles to PC.
    pub fn bind_persisted_redirect(
        &self,
        previous: &NodeInstance,
        source: &NodeInstance,
        inventory: &LfumInventory,
    ) -> Result<()> {
        self.bind_copy_round(previous, source, inventory, CopyRound::Redirect)
    }

    /// The candidate never committed a redirect. Only the restarted CC
    /// candidate can retry, whether or not the former Primary saw GetLSN.
    pub fn bind_persisted_copy_retry(
        &self,
        previous: &NodeInstance,
        source: &NodeInstance,
        inventory: &LfumInventory,
    ) -> Result<()> {
        self.bind_copy_round(previous, source, inventory, CopyRound::Retry)
    }

    pub fn bind_persisted_issued_retry(
        &self,
        watch: ObservedMember<'_>,
        source: &NodeInstance,
        inventory: &LfumInventory,
    ) -> Result<()> {
        if watch.rejoin_promotion.is_none() || watch.unissued_copy_retry.is_some() {
            return Err(Failure::Admission("missing issued copy retry"));
        }
        self.bind_copy_round(
            &watch.local.replica.node,
            source,
            inventory,
            CopyRound::Watched(watch),
        )
    }

    pub fn bind_persisted_unissued_retry(
        &self,
        watch: ObservedMember<'_>,
        source: &NodeInstance,
        inventory: &LfumInventory,
    ) -> Result<()> {
        let Some((fm, unit)) = watch.unissued_copy_retry else {
            return Err(Failure::Admission("missing FM copy retry confirmation"));
        };
        if watch.rejoin_promotion.is_some()
            || fm.source != inventory.source
            || fm.generation.owner != fm.source.id
            || !fm.generation.older_than(&inventory.generation)
            || unit != &watch.local.unit
            || !watch.peer.observed_copy_candidate(watch.local)
            || watch
                .peer
                .unbound_generation
                .0
                .as_ref()
                .is_some_and(|g| g.owner != fm.source.id || !g.older_than(&fm.generation))
        {
            return Err(Failure::Admission(
                "inconsistent FM copy retry confirmation",
            ));
        }
        self.bind_copy_round(
            &watch.local.replica.node,
            source,
            inventory,
            CopyRound::Watched(watch),
        )
    }

    fn bind_copy_round(
        &self,
        previous: &NodeInstance,
        source: &NodeInstance,
        inventory: &LfumInventory,
        round: CopyRound<'_>,
    ) -> Result<()> {
        let retry = !matches!(round, CopyRound::Redirect);
        let mut view = lock(&self.shared.view);
        let invalid = || Failure::Admission("inconsistent persisted copy election");
        let [unit] = inventory.units.0.as_slice() else {
            return Err(invalid());
        };
        let [first, second] = unit.replicas.0.as_slice() else {
            return Err(invalid());
        };
        let (state, member) = self.returning_pair(&view, inventory, unit)?;
        let local = &state.body.replica;
        let former = view.former_primary;
        let (survivor_unit, election) = if former {
            (&state.body.unit, &unit.unit)
        } else {
            (&unit.unit, &state.body.unit)
        };
        let missed = survivor_unit.previous == Epoch::default();
        if missed {
            let mut stable = election.clone();
            stable.current = stable.previous;
            stable.previous = Epoch::default();
            if !retry || *survivor_unit != stable {
                return Err(invalid());
            }
        } else if survivor_unit != election {
            return Err(invalid());
        }
        // LFUM is CC Primary first. Only B's unredirected report lists
        // B S/P before A P/N. A lists itself first even if it missed GetLSN.
        let (p, s) = if former && retry {
            (second, first)
        } else {
            (first, second)
        };
        let returning_role = if retry { Primary } else { Secondary };
        if view.stats.effects != 0
            || unit.report_from_primary
            || member.intermediate != Epoch::default()
        {
            return Err(invalid());
        }
        let (live, saved, returning, old, observed) = if former {
            let observed = if let Some(prior) = &view.recovery_peer {
                if view.peers.as_slice() != std::slice::from_ref(previous)
                    || !prior.matches_failed_election(state, &inventory.generation, retry)
                {
                    return Err(invalid());
                }
                if let CopyRound::Watched(watch) = &round {
                    if !watch.peer.matches_observation_generation(&prior.generation) {
                        return Err(invalid());
                    }
                }
                &prior.peer
            } else {
                // No prior route: validate the fenced candidate against
                // A's original Build observation before checking its successor.
                let CopyRound::Watched(watch) = &round else {
                    return Err(invalid());
                };
                recovered_member(&view)?;
                if watch.unissued_copy_retry.is_none() {
                    return Err(invalid());
                }
                validate_failed_election(
                    &view,
                    state,
                    &watch.local.unit,
                    &watch.local.replica,
                    &watch.peer.remote,
                    previous,
                )
                .ok_or_else(invalid)?;
                &watch.local.replica
            };
            (
                local,
                &p.description,
                &s.description,
                &member.remote,
                observed,
            )
        } else {
            recovered_member(&view)?;
            let observed = view.interrupted_rejoin.as_deref().ok_or_else(invalid)?;
            if observed.current_role != returning_role || observed.state != StandByState {
                return Err(invalid());
            }
            (
                &p.description,
                &member.remote,
                local,
                &s.description,
                observed,
            )
        };
        // Until GetLSN arrives A still lists the original N/S InBuild
        // lifetime, one replica instance behind the fenced S/P candidate.
        let prior_matches = if missed {
            live.previous_role == NativeReplicaRole::None
                && old.previous_role == NativeReplicaRole::None
                && old.current_role == Secondary
                && old.state == InBuild
                && old.node.instance < previous.instance
                && membership::reopened_from(observed, old)
        } else {
            let mut expected = observed.clone();
            expected.current_role = Secondary;
            expected.state = InBuild;
            expected.replication_endpoint.clear();
            live.previous_role == Primary && expected == *old
        };
        let fence = if let CopyRound::Watched(watch) = &round {
            // B's E1 row lists A's Down predecessor. The watch identifies
            // the live A; the surviving FM determines whether E2 was issued.
            if !missed
                || watch.rejoin_activation.is_some()
                || watch.local.unit != *election
                || watch.local.service != unit.service
                || watch.local.replica != *observed
                || watch.peer.remote != *saved
                || watch.peer.retry_peer.0.as_deref() != Some(live)
            {
                return Err(invalid());
            }
            if let Some(issued) = watch.rejoin_promotion {
                watch.peer.validate_copy_retry(watch.local, issued)?;
                issued.configuration.unit.current
            } else {
                election.current
            }
        } else {
            let mut stripped = live.clone();
            stripped.replication_endpoint.clear();
            if retry {
                stripped.previous_role = Primary;
                stripped.current_role = NativeReplicaRole::None;
            }
            if membership::recovery_round(election.previous, election.current) != 2
                || stripped != *saved
            {
                return Err(invalid());
            }
            election.current
        };
        let peer = if former { returning } else { live };
        if peer.node != *source
            || live.current_role != Primary
            || live.state != StandByState
            || !live.up
            || live.replication_endpoint.is_empty()
            || observed.node != *previous
            || !prior_matches
            || returning.previous_role != Secondary
            || returning.current_role != returning_role
            || returning.node.instance <= previous.instance
            || observed.instance.checked_add(1) != Some(returning.instance)
            || !valid_recovery_peer(observed, returning)
        {
            return Err(invalid());
        }
        view.recovery_peer = Some(PairBinding {
            rejoin: false,
            failed_election: retry.then_some(fence),
            local_instance: local.instance,
            peer: peer.clone(),
            generation: inventory.generation.clone(),
            candidate: if retry { !former } else { former },
            history: LiveHistory::Shared,
        });
        view.peers = vec![source.clone()];
        Ok(())
    }

    /// Unchanged CC only. The supervisor independently fences `previous` and
    /// authenticates the opposite owner's current ordinary-FM inventory.
    pub fn bind_persisted_rejoin(
        &self,
        previous: &NodeInstance,
        source: &NodeInstance,
        inventory: &LfumInventory,
    ) -> Result<()> {
        let mut view = lock(&self.shared.view);
        let invalid = || Failure::Admission("inconsistent persisted Secondary rejoin");
        let [unit] = inventory.units.0.as_slice() else {
            return Err(invalid());
        };
        let [p, s] = unit.replicas.0.as_slice() else {
            return Err(invalid());
        };
        let (state, member) = self.returning_pair(&view, inventory, unit)?;
        let local = &state.body.replica;
        let primary = local.current_role == Primary;
        if view.former_primary
            || unit.report_from_primary == primary
            || unit.unit != state.body.unit
            || unit.unit.previous != Epoch::default()
        {
            return Err(invalid());
        }
        let (live, saved, returning, old) = if primary {
            if view.peers.as_slice() != std::slice::from_ref(previous)
                || s.description.node != *source
            {
                return Err(invalid());
            }
            (local, &p.description, &s.description, &member.remote)
        } else {
            if !view.activation_seeded || !view.peers.is_empty() || p.description.node != *source {
                return Err(invalid());
            }
            (&p.description, &member.remote, local, &s.description)
        };
        let mut expected = live.clone();
        expected.first_lsn = -1;
        expected.last_lsn = -1;
        expected.service_endpoint.clear();
        expected.replication_endpoint.clear();
        let prior_matches = if let Some(binding) = &view.recovery_peer {
            primary
                && view.stats.effects == 0
                && binding.matches_prior_rejoin(state, old, &inventory.generation)
        } else if state.pair_recovery.is_some() {
            false
        } else if let Some(observed) = &view.interrupted_rejoin {
            // Activate can commit locally before the Primary hears its reply.
            let mut prior = observed.as_ref().clone();
            if old.state == InBuild {
                prior.state = InBuild;
            }
            !primary && prior == *old
        } else {
            old.state == Ready
        };
        if expected != *saved
            || live.current_role != Primary
            || !live.up
            || live.state != Ready
            || (!primary && (live.first_lsn, live.last_lsn) != (-1, -1))
            || live.service_endpoint.is_empty()
            || live.replication_endpoint.is_empty()
            || old.node != *previous
            || !prior_matches
            || !old.up
            || !old.service_endpoint.is_empty()
            || (!primary && (old.first_lsn, old.last_lsn) != (-1, -1))
            || old.current_role != Secondary
            || old.previous_role != NativeReplicaRole::None
            || returning.previous_role != NativeReplicaRole::None
            || returning.current_role != Secondary
            || !valid_recovery_peer(old, returning)
            || returning.node.instance <= previous.instance
            || old.instance.checked_add(1) != Some(returning.instance)
        {
            return Err(invalid());
        }
        let binding = PairBinding {
            failed_election: None,
            local_instance: local.instance,
            peer: if primary {
                returning.clone()
            } else {
                live.clone()
            },
            candidate: primary,
            history: LiveHistory::Shared,
            generation: inventory.generation.clone(),
            rejoin: true,
        };
        view.recovery_peer = Some(binding);
        view.peers = vec![source.clone()];
        Ok(())
    }
}

impl StandbyDiscovery {
    /// Bind an independently authenticated peer's fresh StandBy description.
    /// Never use the remote description in a saved ReplicaUp as a route.
    pub fn bind_recovery_peer(&mut self, id: EntityId, peer: Replica) -> Result<()> {
        self.bind_pair(id, peer, None)
    }

    /// Bind a fresh, independently authenticated StandBy report after an
    /// interrupted round. The peer's self-report, not our saved remote
    /// description, distinguishes activation from a pending role change.
    pub fn bind_interrupted_peer(&mut self, id: EntityId, report: &FailoverUnitInfo) -> Result<()> {
        let [peer, _] = report.replicas.0.as_slice() else {
            return Err(Failure::Admission("expected a paired StandBy report"));
        };
        if to_vec(report).map_err(|_| Failure::Capacity)?.len() > self.settings.max_command_bytes {
            return Err(Failure::Capacity);
        }
        self.bind_pair(id, peer.description.clone(), Some(report))
    }

    fn bind_pair(
        &mut self,
        id: EntityId,
        peer: Replica,
        report: Option<&FailoverUnitInfo>,
    ) -> Result<()> {
        let ft = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown recovery FT"))?;
        let member = ft
            .membership
            .as_ref()
            .ok_or(Failure::Admission("no saved membership"))?;
        let saved = &member.remote;
        if !matches!(ft.reopen, Reopen::Open)
            || !ft.registration.held()
            || ft.delete.started()
            || ft.restarting
            || ft.primary.writing()
            || ft.primary.peer.is_some()
            || ft.rebuild.is_some()
            || ft.body.replica.state != StandByState
            || !valid_recovery_peer(saved, &peer)
            || to_vec(&peer).map_err(|_| Failure::Capacity)?.len() > self.settings.max_command_bytes
        {
            return Err(Failure::Admission("invalid recovered peer lifetime"));
        }
        let (candidate, history) = if let Some(report) = report {
            let local = ft.report();
            let own = &local.replicas.0[0];
            match (
                membership::interrupted_pair(own, report),
                membership::interrupted_pair(report, own),
            ) {
                (Some(history), None) => (true, history),
                (None, Some(history)) => (false, history),
                _ => {
                    return Err(Failure::Admission(
                        "inconsistent interrupted recovery reports",
                    ))
                }
            }
        } else if ft.body.unit.previous != Epoch::default()
            || peer.previous_role != NativeReplicaRole::None
            || peer.current_role != saved.current_role
        {
            return Err(Failure::Admission(
                "interrupted recovery requires both reports",
            ));
        } else {
            (
                peer.current_role != Primary,
                membership::PairHistory::Shared,
            )
        };
        if !candidate {
            ft.rebuild = Some(rebuild::State::recovered(
                peer,
                member.history.clone(),
                history,
            ));
        } else {
            if history == membership::PairHistory::PrimaryAdvanced
                && member.unconfirmed_peer.is_none()
            {
                return Err(Failure::Admission("missing pre-catch-up history"));
            }
            if history == membership::PairHistory::PrimaryAdvanced
                || member.intermediate == Epoch::default()
            {
                ft.primary.older_peer_history = member.unconfirmed_peer.clone();
            }
            ft.primary.peer = Some(Box::new(peer));
        }
        Ok(())
    }
}

fn in_build(replica: &Replica, role: NativeReplicaRole) -> Replica {
    let mut result = replica.clone();
    result.current_role = role;
    result.state = InBuild;
    result
}

fn matches_intent(config: &Configuration, mut expected: Replica, echo: Option<&Replica>) -> bool {
    let Some(actual) = config.replicas.0.iter().find(|r| r.node == expected.node) else {
        return false;
    };
    if actual.replication_endpoint.is_empty() {
        expected.replication_endpoint.clear();
    }
    // ChangeConfigurationProcessor can retain the selected LSNs. They
    // identify the old answer, never the progress for this new epoch.
    if let Some(previous) = echo {
        if (actual.first_lsn, actual.last_lsn) != (-1, -1) {
            expected.first_lsn = previous.first_lsn;
            expected.last_lsn = previous.last_lsn;
        }
    }
    *actual == expected
}

pub(super) fn start(
    ft: &mut Standby,
    request: &DoReconfiguration,
    limit: usize,
) -> Result<Disposition> {
    let (mut peer, echo) = if let Some(peer) = ft.primary.peer.as_deref() {
        (peer.clone(), None)
    } else {
        let (peer, progress) = ft
            .rebuild
            .as_ref()
            .and_then(|state| state.redirect_candidate())
            .ok_or(Failure::Admission("no completed recovery progress query"))?;
        (peer.clone(), Some(progress))
    };
    let mut member = ft.membership.clone().expect("recovered pair");
    let mut body = ft.body.clone();
    if ft.primary.stage != Stage::StandBy {
        return Err(Failure::Admission("unexpected StandBy recovery membership"));
    }
    prepare(&mut body, &mut member, &mut peer, echo, request)?;
    member.unconfirmed_peer = ft.primary.older_peer_history.clone();
    member.check_size(&body, limit)?;
    ft.primary.peer = Some(Box::new(peer));
    ft.rebuild = None;
    ft.primary.intent = Some(Box::new(request.clone()));
    ft.primary.propose(Stage::Status, body, Some(member));
    Ok(Disposition::Applied)
}

pub(in crate::entity::replica_upload::standby) fn prepare_failed_election(
    body: &mut AddInstance,
    member: &mut Membership,
    peer: &Replica,
    request: &DoReconfiguration,
) -> Result<()> {
    let config = &request.configuration;
    let mut previous = peer.clone();
    previous.previous_role = Primary;
    previous.current_role = NativeReplicaRole::None;
    if request.phase0_duration != i64::MAX
        || config.replicas.0.len() != 2
        || config.unit != membership::recovery_unit(body, true)?
        || config.service != body.service
        || !matches_intent(config, in_build(&body.replica, Primary), None)
        || !matches_intent(config, previous.clone(), None)
    {
        return Err(Failure::Admission("unexpected failed election retry"));
    }
    body.unit = config.unit.clone();
    member.remote = previous;
    Ok(())
}

pub(in crate::entity::replica_upload::standby) fn prepare(
    body: &mut AddInstance,
    member: &mut Membership,
    peer: &mut Replica,
    echo: Option<&Replica>,
    request: &DoReconfiguration,
) -> Result<()> {
    let config = &request.configuration;
    let retain_pc = peer.previous_role != NativeReplicaRole::None || echo.is_some();
    if !retain_pc {
        body.replica.previous_role = Primary;
        peer.previous_role = Secondary;
    } else if echo.is_some() {
        // ChangeConfiguration reverted the sender's CC roles to PC.
        peer.previous_role = member.remote.previous_role;
        peer.current_role = peer.previous_role;
    }
    let remote = in_build(peer, Secondary);
    if request.phase0_duration != i64::MAX
        || config.replicas.0.len() != 2
        || config.unit != membership::recovery_unit(body, retain_pc)?
        || config.service != body.service
        || !matches_intent(config, in_build(&body.replica, Primary), echo)
        || !matches_intent(config, remote.clone(), None)
    {
        return Err(Failure::Admission("unexpected StandBy recovery membership"));
    }
    body.unit = config.unit.clone();
    body.replica.current_role = Primary;
    member.intermediate = Epoch::default();
    member.remote = remote;
    Ok(())
}

pub(in crate::entity::replica_upload::standby) fn action(
    stage: Stage,
    body: &AddInstance,
    member: &Membership,
    configuration: impl FnOnce() -> Configuration,
) -> Work {
    let remote = &member.remote;
    match stage {
        Stage::GetLsn { .. } => Work::GetLsn(
            remote.node.clone(),
            Box::new(membership::query(body, remote)),
        ),
        Stage::Redirect {
            first,
            last,
            attempted_role,
        } => {
            // The local row reverted to PC; FM needs the attempted CC.
            let mut config = configuration();
            let members = &mut config.replicas.0;
            // The live vector is Primary-first even after reverting to PC.
            if members[0].node != body.replica.node {
                members.swap(0, 1);
            }
            members[0].current_role = Primary;
            members[1].current_role = attempted_role;
            members[1].first_lsn = first;
            members[1].last_lsn = last;
            for replica in members {
                replica.previous_role = NativeReplicaRole::None;
            }
            Work::ChangeConfiguration(Box::new(config))
        }
        Stage::Create => Work::CreateReplica(Box::new(CreateReplica::new(
            AddInstance {
                unit: body.unit.clone(),
                service: body.service.clone(),
                replica: remote.clone(),
            },
            member.history.clone(),
        ))),
        Stage::Build => Work::BuildIdle(Box::new(body.clone()), Box::new(remote.clone())),
        Stage::Deactivate => {
            // A built S/S is advertised as Ready to the peer, not yet to RAP.
            let mut config = configuration();
            config.replicas.0[1].state = Ready;
            Work::Deactivate(
                remote.node.clone(),
                Box::new(Deactivate {
                    configuration: config,
                    deactivation: member.history.clone(),
                    force: false,
                }),
            )
        }
        _ => unreachable!("not a recovery action"),
    }
}

pub(in crate::entity::replica_upload::standby) fn status(
    member: &Membership,
    r: &Replica,
) -> Result<Stage> {
    if r.first_lsn < 0
        || r.last_lsn < member.history.catchup_lsn
        || !matches!(r.state, StandByState | Ready)
    {
        return Err(Failure::Admission("invalid recovered Primary status"));
    }
    Ok(Stage::GetLsn {
        first: r.first_lsn,
        last: r.last_lsn,
    })
}

pub(super) fn completion(
    ft: &mut Standby,
    reply: &ConfigurationCompletion,
    limit: usize,
) -> Result<Disposition> {
    let local = &ft.body.replica;
    let mut member = ft.membership.clone().expect("recovered pair");
    let r = &reply.local;
    match ft.primary.stage {
        Stage::Status if reply.flags.is_empty() && reply.replicas.0.is_empty() => {
            if reply.error == 0 {
                ft.primary.stage = status(&member, r)?;
            }
        }
        Stage::Catchup
            if reply.flags == NativeProxyFlags::CATCH_UP
                && matches!(reply.replicas.0.as_slice(), [p, s] if p == local && *s == member.remote) =>
        {
            if reply.error == 0 {
                if r.last_lsn != local.last_lsn
                    || r.first_lsn < 0
                    || !matches!(r.state, InBuild | Ready)
                    || r.replication_endpoint.is_empty()
                    || r.service_endpoint.is_empty()
                {
                    return Err(Failure::Admission("invalid recovery catch-up"));
                }
                let mut body = ft.body.clone();
                body.replica = r.clone();
                body.replica.state = Ready;
                if member.unconfirmed_peer.is_none() {
                    member.unconfirmed_peer = Some(member.history.clone());
                }
                member.history = ReplicaDeactivationInfo {
                    epoch: body.unit.current,
                    catchup_lsn: r.last_lsn,
                };
                member.intermediate = body.unit.current;
                member.check_size(&body, limit)?;
                ft.primary.propose(Stage::Create, body, Some(member));
            }
        }
        _ => return Ok(Disposition::IgnoredStale),
    }
    Ok(Disposition::Applied)
}

impl Standby {
    fn awaiting_recovery(&self, stage: Stage) -> bool {
        self.primary.stage == stage
            && !self.primary.writing()
            && self.registration.held()
            && !self.delete.started()
            && !self.restarting
    }
}

impl StandbyDiscovery {
    fn recovery_target(
        &mut self,
        id: EntityId,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<Option<&mut Standby>> {
        if header.for_fm_replica || header.number != self.owner.generation {
            return Err(Failure::Admission("foreign recovery generation"));
        }
        Ok(self
            .units
            .get_mut(&id)
            .filter(|ft| ft.primary.peer.as_ref().is_some_and(|p| p.node == *source)))
    }

    pub fn primary_get_lsn_reply(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        reply: &GetLsnReply,
    ) -> Result<Disposition> {
        let limit = self.settings.max_command_bytes;
        let result = &reply.replica;
        let Some(ft) = self.recovery_target(result.unit.id.guid.0, source, header)? else {
            return Ok(Disposition::IgnoredStale);
        };
        let Stage::GetLsn { first, last } = ft.primary.stage else {
            return Ok(Disposition::IgnoredStale);
        };
        if !ft.awaiting_recovery(ft.primary.stage)
            || result.unit != ft.body.unit
            || result.error != 0
        {
            return Ok(Disposition::IgnoredStale);
        }
        let expected = ft.primary.peer.as_deref().expect("bound peer").clone();
        let mut member = ft.membership.clone().expect("recovered pair");
        let mut body = ft.body.clone();
        let stage = select(&mut body, &mut member, expected, first, last, reply)?;
        member.check_size(&body, limit)?;
        ft.primary.propose(stage, body, Some(member));
        Ok(Disposition::Applied)
    }
}

pub(in crate::entity::replica_upload::standby) fn select(
    body: &mut AddInstance,
    member: &mut Membership,
    mut expected: Replica,
    first: i64,
    last: i64,
    reply: &GetLsnReply,
) -> Result<Stage> {
    let result = &reply.replica;
    expected.first_lsn = result.replica.first_lsn;
    expected.last_lsn = result.replica.last_lsn;
    let peer_history = member.unconfirmed_peer.as_ref().unwrap_or(&member.history);
    if result.replica != expected
        || reply.deactivation != *peer_history
        || expected.first_lsn < 0
        || expected.last_lsn < peer_history.catchup_lsn
    {
        return Err(Failure::Admission(
            "foreign or incomplete Secondary progress",
        ));
    }
    // Both status replies met their own catch-up floor. OpenSF filters
    // older Primary epochs before comparing last LSNs.
    let same_epoch = peer_history.epoch.primary() == member.history.epoch.primary();
    if member.remote.current_role == NativeReplicaRole::None
        && (!same_epoch || expected.last_lsn <= last)
    {
        return Err(Failure::Admission(
            "expected higher progress from the previous Primary",
        ));
    }
    let stage = if same_epoch && expected.last_lsn > last {
        let attempted_role = member.remote.current_role;
        body.replica.current_role = body.replica.previous_role;
        member.remote.current_role = member.remote.previous_role;
        Stage::Redirect {
            first: expected.first_lsn,
            last: expected.last_lsn,
            attempted_role,
        }
    } else {
        body.replica.state = InBuild;
        body.replica.first_lsn = first;
        body.replica.last_lsn = last;
        Stage::Catchup
    };
    Ok(stage)
}

impl StandbyDiscovery {
    pub fn primary_create_reply(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        reply: &CreateReplicaReply,
    ) -> Result<Disposition> {
        let limit = self.settings.max_command_bytes;
        let Some(ft) = self.recovery_target(reply.unit.id.guid.0, source, header)? else {
            return Ok(Disposition::IgnoredStale);
        };
        if !ft.awaiting_recovery(Stage::Create) || reply.unit != ft.body.unit || reply.error != 0 {
            return Ok(Disposition::IgnoredStale);
        }
        let mut member = ft.membership.clone().expect("recovered pair");
        let mut expected = member.remote.clone();
        expected.current_role = Idle;
        expected
            .replication_endpoint
            .clone_from(&reply.replica.replication_endpoint);
        if reply.replica != expected || expected.replication_endpoint.is_empty() {
            return Ok(Disposition::IgnoredStale);
        }
        member.remote.replication_endpoint = expected.replication_endpoint;
        member.check_size(&ft.body, limit)?;
        ft.primary
            .propose(Stage::Build, ft.body.clone(), Some(member));
        Ok(Disposition::Applied)
    }

    pub fn primary_build_reply(&mut self, reply: &BuildCompletion) -> Result<Disposition> {
        let Some(ft) = self.units.get_mut(&reply.unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        if !ft.awaiting_recovery(Stage::Build)
            || !peer::matches_local(&ft.body, reply)
            || ft
                .membership
                .as_ref()
                .is_none_or(|m| m.remote != reply.remote)
        {
            return Ok(Disposition::IgnoredStale);
        }
        if reply.error == 0 {
            ft.primary
                .propose(Stage::Deactivate, ft.body.clone(), ft.membership.clone());
        }
        Ok(Disposition::Applied)
    }

    pub fn primary_deactivate_reply(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        reply: &DeactivateReply,
    ) -> Result<Disposition> {
        let Some(ft) = self.recovery_target(reply.unit.id.guid.0, source, header)? else {
            return Ok(Disposition::IgnoredStale);
        };
        if !ft.awaiting_recovery(Stage::Deactivate)
            || reply.unit != ft.body.unit
            || reply.error != 0
        {
            return Ok(Disposition::IgnoredStale);
        }
        let mut member = ft.membership.clone().expect("recovered pair");
        if reply.replica != membership::identity(&member.remote) {
            return Ok(Disposition::IgnoredStale);
        }
        member.remote.state = Ready;
        member.unconfirmed_peer = None;
        ft.primary
            .propose(Stage::Activate, ft.body.clone(), Some(member));
        Ok(Disposition::Applied)
    }
}
