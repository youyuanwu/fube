//! Recovery rounds for a configured persisted pair. The model and live
//! executor share the progress decisions; only the executor dispatches RAP.
use super::*;
use primary::{recovery, Stage};
use NativeReplicaRole::{Primary, Secondary};
use StandbyPrimaryAction as Action;

#[path = "live_activation.rs"]
mod live_activation;
#[path = "live_rebuild.rs"]
mod live_rebuild;
#[path = "live_rejoin.rs"]
mod live_rejoin;
use live_rejoin::Rejoin;

pub(in crate::entity) struct PairBinding {
    pub(super) rejoin: bool,
    pub(super) failed_election: Option<Epoch>,
    pub(super) local_instance: i64,
    pub(super) peer: Replica,
    pub(super) generation: GenerationNumber,
    pub(super) candidate: bool,
    pub(super) history: LiveHistory,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LiveHistory {
    Shared,
    PrimaryAdvanced,
    // A second interruption cleared the candidate IC. Only its own row
    // knows whether it completed catch-up at the destination's retained IC.
    RetainedVote,
}

#[derive(Debug, Clone, PartialEq)]
pub(in crate::entity) struct PairRecovery {
    generation: GenerationNumber,
    work: Round,
}

#[derive(Debug, Clone, PartialEq)]
enum Round {
    Rejoin(Box<Rejoin>),
    Selecting(Box<DoReconfiguration>, NativeReplicaRole, Stage),
    Candidate(Box<DoReconfiguration>, Stage),
    Destination(Option<Box<GetLsnReply>>, LiveHistory),
    Opening(Box<IdleBuild>),
    Idle(Box<IdleBuild>),
    Confirmed(Box<Deactivate>),
    Refresh(Box<Refresh>),
    Phase3(Box<DoReconfiguration>),
    Activating(Box<Activate>),
    Active(Box<Activate>),
}

#[derive(Debug, Clone, PartialEq)]
struct IdleBuild {
    request: CreateReplica,
    last_lsn: i64,
}

#[derive(Debug, Clone, PartialEq)]
struct Refresh {
    intent: Box<DoReconfiguration>,
    original: Configuration,
    refreshed: bool,
    caught_up: Option<Replica>,
}

impl Round {
    fn intent(&self) -> Option<&DoReconfiguration> {
        match self {
            Self::Selecting(request, ..) | Self::Candidate(request, _) | Self::Phase3(request) => {
                Some(request)
            }
            Self::Refresh(refresh) => Some(&refresh.intent),
            _ => None,
        }
    }
}

impl PairBinding {
    pub(super) fn matches_failed_election(
        &self,
        state: &EntityState,
        generation: &GenerationNumber,
        retry: bool,
    ) -> bool {
        if self.candidate
            || self.failed_election.is_none()
            || !self.active(state, &self.generation)
            || !self.generation.older_than(generation)
        {
            return false;
        }
        match state.pair_recovery.as_deref() {
            // Before GetLSN delivery only the original E1 binding can
            // account for the survivor still reporting stable E.
            None => {
                retry
                    && state.body.unit.previous == Epoch::default()
                    && membership::recovery_unit(&state.body, false)
                        .is_ok_and(|unit| Some(unit.current) == self.failed_election)
            }
            Some(round) => {
                let Round::Destination(answer, LiveHistory::Shared) = &round.work else {
                    return false;
                };
                round.generation == self.generation && (retry || answer.is_some())
            }
        }
    }

    fn active(&self, state: &EntityState, generation: &GenerationNumber) -> bool {
        self.generation == *generation
            && self.local_instance == state.body.replica.instance
            && state.phase == Phase::Ready
            && state.body.replica.up
            && state.runtime.is_some()
            && state.usage.is_some()
            && state.persisted_membership().is_some()
    }

    fn start(
        &self,
        state: &EntityState,
        request: &DoReconfiguration,
    ) -> Result<(AddInstance, Membership, NativeReplicaRole)> {
        if self.rejoin {
            return Err(Failure::Admission("Secondary rejoin requires AddReplica"));
        }
        let echo = match state.pair_recovery.as_ref().map(|r| &r.work) {
            None if self.candidate => None,
            Some(Round::Destination(Some(answer), history))
                if *history != LiveHistory::PrimaryAdvanced
                    && self.failed_election != Some(state.body.unit.current) =>
            {
                Some(&answer.replica.replica)
            }
            _ => return Err(Failure::Admission("unexpected recovery candidate")),
        };
        let mut body = (*state.body).clone();
        let mut member = storage_load::live_membership(state)?;
        // A committed peer vote can confirm history even if its reply was lost.
        if self.history == LiveHistory::Shared {
            member.unconfirmed_peer = None;
        }
        // GetLSN must match the reopened role (possibly S/I), or the
        // reverted PC role after redirect, not the proposed S/S vector.
        let mut peer = self.peer.clone();
        if let Some(failed) = self.failed_election.filter(|_| echo.is_none()) {
            // The surviving FM can have issued E2 before the E1 owner died.
            // Validate the next command against that fence, not E1 again.
            body.unit.current = failed;
            recovery::prepare_failed_election(&mut body, &mut member, &peer, request)?;
            return Ok((body, member, peer.current_role));
        }
        recovery::prepare(&mut body, &mut member, &mut peer, echo, request)?;
        Ok((body, member, peer.current_role))
    }

    fn query(
        &self,
        state: &EntityState,
        request: &GetLsn,
    ) -> Result<Option<(AddInstance, Membership)>> {
        if self.rejoin {
            return Err(Failure::Admission("not a recovery election"));
        }
        match state.pair_recovery.as_deref() {
            None if !self.candidate => {}
            // Only the replacement candidate can supersede the old query.
            // Its query must advance CC below, never replay the frozen LSN.
            Some(round) if round.generation != self.generation => {
                if self.candidate
                    || self.failed_election != Some(state.body.unit.current)
                    || !round.generation.older_than(&self.generation)
                    || !matches!(round.work, Round::Destination(_, LiveHistory::Shared))
                {
                    return Err(Failure::Admission("stale recovery query"));
                }
            }
            Some(round) if matches!(round.work, Round::Candidate(_, Stage::Redirect { .. })) => {}
            Some(round)
                if matches!(round.work, Round::Destination(..))
                    && *request == membership::query(&state.body, &state.body.replica) =>
            {
                return Ok(None);
            }
            _ => return Err(Failure::Admission("unexpected recovery query")),
        }
        let mut body = (*state.body).clone();
        let mut member = storage_load::live_membership(state)?;
        if let Some(failed) = self
            .failed_election
            .filter(|_| state.pair_recovery.is_none())
        {
            // Only the acknowledged S/P inventory can bridge the elections
            // the old Primary missed. The incoming GetLSN must be the next one.
            body.unit.previous = body.unit.current;
            body.unit.current = failed;
            body.replica.previous_role = Primary;
            member.remote.previous_role = Secondary;
        }
        rebuild::prepare_query(&mut body, &mut member, &self.peer, request)?;
        Ok(Some((body, member)))
    }
}

impl Executor {
    pub fn bound_copy_election_peer(&self, body: &AddInstance) -> Result<PersistedPeer> {
        let view = lock(&self.shared.view);
        let invalid = || Failure::Admission("expected bound copy election candidate");
        let (binding, state) = view.active_pair(body.unit.id.guid.0).ok_or_else(invalid)?;
        if !binding.candidate
            || binding.failed_election != Some(body.unit.current)
            || state.body.as_ref() != body
            || state.pair_recovery.is_some()
            || view.stats.outstanding != 0
            || view.stats.effects != 0
        {
            return Err(invalid());
        }
        let mut peer = PersistedPeer::from(storage_load::live_membership(state)?);
        peer.retry_peer.0 = Some(Box::new(binding.peer.clone()));
        if !peer.copy_election_member(body) {
            return Err(invalid());
        }
        Ok(peer)
    }

    pub fn accepts_pair_query(&self, request: &GetLsn) -> bool {
        let view = lock(&self.shared.view);
        let Some((binding, state)) = view.active_pair(request.unit.id.guid.0) else {
            return false;
        };
        binding.query(state, request).is_ok()
    }

    pub fn accepts_pair_recovery(&self, request: &DoReconfiguration) -> bool {
        let view = lock(&self.shared.view);
        let Some((binding, state)) = view.active_pair(request.configuration.unit.id.guid.0) else {
            return false;
        };
        match state.pair_recovery.as_ref().and_then(|r| r.work.intent()) {
            None => binding.start(state, request).is_ok(),
            Some(intent) => intent == request,
        }
    }
}

impl View {
    fn active_pair(&self, id: EntityId) -> Option<(&PairBinding, &EntityState)> {
        let binding = self.recovery_peer.as_ref()?;
        let snapshot = self.entities.get(&id)?;
        let state = snapshot.committed.as_deref()?;
        (self.accepting && !snapshot.fenced && binding.active(state, &self.generations.receive))
            .then_some((binding, state))
    }
}

impl EntityState {
    fn copy_election_peer(&self) -> Result<PersistedPeer> {
        let peer = PersistedPeer::from(storage_load::live_membership(self)?);
        if !peer.copy_election_member(&self.body) {
            return Err(Failure::Admission("expected PC-only copy election"));
        }
        Ok(peer)
    }

    pub fn pending_copy_election_peer(&self) -> Result<PersistedPeer> {
        if !matches!(
            self.pair_recovery.as_ref().map(|r| &r.work),
            Some(Round::Selecting(
                _,
                Primary,
                Stage::Status | Stage::GetLsn { .. }
            ))
        ) {
            return Err(Failure::Admission("expected pending PC-only election"));
        }
        self.copy_election_peer()
    }

    pub fn redirected_secondary_peer(&self) -> Result<PersistedPeer> {
        if !matches!(
            self.pair_recovery.as_ref().map(|r| &r.work),
            Some(Round::Candidate(
                _,
                Stage::Redirect {
                    attempted_role: NativeReplicaRole::None,
                    ..
                }
            ))
        ) {
            return Err(Failure::Admission("expected committed PC-only redirect"));
        }
        self.copy_election_peer()
    }

    pub(super) fn install_pair_membership(&mut self, member: Membership) {
        let mut config = Configuration {
            unit: self.body.unit.clone(),
            service: self.body.service.clone(),
            ..Default::default()
        };
        config.replicas.0 = vec![self.body.replica.clone(), member.remote];
        if self.body.replica.current_role != Primary {
            config.replicas.0.swap(0, 1);
        }
        self.primary_deactivation = Some((member.history.epoch, member.history.catchup_lsn));
        self.unconfirmed_peer_history = member.unconfirmed_peer;
        self.intermediate_configuration = (member.intermediate != Epoch::default()).then(|| {
            let mut ic = config.clone();
            ic.unit.current = member.intermediate;
            ic.replicas.0[1].current_role = Secondary;
            ic
        });
        self.configuration = Some(config);
    }

    pub(super) fn reopenable_membership(&self) -> Option<Membership> {
        let local = &self.body.replica;
        // Local validation is necessary but not sufficient. Only the two
        // fresh reports together can establish the next candidate and PC.
        let member = storage_load::live_membership(self).ok()?;
        member.validate(&self.body).ok()?;
        if !member.remote.up {
            return (self.down_standby()
                && member.remote.current_role == NativeReplicaRole::None
                && !self.body.unit.previous.older_than(member.history.epoch))
            .then_some(member);
        }
        if self.body.unit.previous == Epoch::default() {
            return (member.remote.state == NativeReplicaState::Ready).then_some(member);
        }
        if self.body.unit.previous == self.body.unit.current {
            return None;
        }
        if member.remote.previous_role == NativeReplicaRole::Idle {
            // Interrupted admission is recoverable only with the candidate's
            // IC and the other owner's stable activation report.
            return (local.current_role == Primary && self.intermediate_configuration.is_some())
                .then_some(member);
        }
        (local.previous_role.is_active()
            && member.remote.previous_role.is_active()
            && (member.history.epoch != self.body.unit.current
                || member.remote.state == NativeReplicaState::Ready))
            .then_some(member)
    }

    fn pair_update(&self, flags: NativeProxyFlags) -> Effect {
        Effect::UpdateConfiguration {
            body: Box::new(self.configuration.clone().expect("paired membership")),
            local: Box::new(self.body.replica.clone()),
            flags,
            registration: self.runtime.clone().expect("open pair member"),
        }
    }

    /// The same committed actions drive retries and dispatch revalidation.
    pub fn pair_recovery_actions(&self, generation: &GenerationNumber) -> Option<Vec<Effect>> {
        let round = self.pair_recovery.as_ref()?;
        if self.phase != Phase::Ready || round.generation != *generation {
            return None;
        }
        let registration = self.runtime.as_ref()?;
        let member = storage_load::live_membership(self).ok()?;
        let config = self.configuration.as_ref()?;
        let effect = match &round.work {
            Round::Rejoin(rejoin) => {
                return Some(self.rejoin_effects(rejoin, &member, registration))
            }
            Round::Destination(None, _) | Round::Selecting(_, _, Stage::Status) => {
                Effect::QueryReplicaStatus {
                    body: self.body.clone(),
                    registration: registration.clone(),
                }
            }
            Round::Destination(Some(body), _) => Effect::PeerGetLsnReply {
                target: member.remote.node,
                body: body.clone(),
            },
            Round::Candidate(_, Stage::Activate) => Effect::PeerActivate {
                target: member.remote.node,
                body: Box::new(Activate {
                    configuration: config.clone(),
                    deactivation: member.history,
                }),
            },
            Round::Activating(_) => self.pair_update(NativeProxyFlags::NONE),
            Round::Active(_) => Effect::PeerActivateReply {
                target: member.remote.node,
                body: Box::new(ActivateReply {
                    unit: self.body.unit.clone(),
                    replica: self.body.replica.clone(),
                    error: 0,
                }),
            },
            Round::Candidate(_, Stage::End) => {
                self.pair_update(NativeProxyFlags::END_RECONFIGURATION)
            }
            Round::Candidate(_, Stage::Complete) => {
                Effect::DoReconfigurationReply(ConfigurationReply {
                    unit: config.unit.clone(),
                    replicas: config.replicas.clone(),
                    error: 0,
                })
            }
            Round::Candidate(_, Stage::Catchup) => {
                // FailoverUnit::ProcessReplicaMessageResend and ProcessPhaseMessageResends:
                // an InBuild voter cannot supply the second vote until rebuilt.
                let Action::CreateReplica(body) =
                    recovery::action(Stage::Create, &self.body, &member, || config.clone())
                else {
                    unreachable!()
                };
                return Some(vec![
                    self.pair_update(NativeProxyFlags::CATCH_UP),
                    Effect::PeerCreateReplica {
                        target: member.remote.node,
                        body,
                    },
                ]);
            }
            Round::Selecting(_, _, stage @ Stage::GetLsn { .. })
            | Round::Candidate(_, stage @ Stage::Redirect { .. }) => {
                match recovery::action(*stage, &self.body, &member, || config.clone()) {
                    Action::GetLsn(target, body) => Effect::PeerGetLsn { target, body },
                    Action::ChangeConfiguration(body) => Effect::ChangeConfiguration(body),
                    _ => unreachable!("unsupported live recovery phase"),
                }
            }
            _ => self.rebuild_effect(&round.work, &member, config, registration),
        };
        Some(vec![effect])
    }

    pub(in crate::entity) fn pair_reconfiguring(&self) -> bool {
        // Answering a peer GetLSN needs RAP status, not local Phase 1.
        self.pair_recovery_stage().is_some()
            && !matches!(
                self.pair_recovery.as_ref().map(|r| &r.work),
                Some(Round::Destination(..))
            )
    }

    pub fn pair_recovery_stage(&self) -> Option<PairRecoveryStage> {
        match &self.pair_recovery.as_ref()?.work {
            Round::Rejoin(rejoin) => rejoin.stage(),
            Round::Destination(None, _) | Round::Selecting(_, _, Stage::Status) => {
                Some(PairRecoveryStage::Status)
            }
            Round::Selecting(_, _, Stage::GetLsn { .. }) => Some(PairRecoveryStage::GetLsn),
            Round::Candidate(_, Stage::Catchup) => Some(PairRecoveryStage::Catchup),
            Round::Opening(_) => Some(PairRecoveryStage::OpenIdle),
            Round::Candidate(_, Stage::Build) => Some(PairRecoveryStage::Build),
            Round::Candidate(_, Stage::Deactivate) => Some(PairRecoveryStage::ConfirmBuild),
            Round::Refresh(_) => Some(PairRecoveryStage::Refresh),
            Round::Phase3(_) => Some(PairRecoveryStage::Deactivate),
            Round::Candidate(_, Stage::Activate) => Some(PairRecoveryStage::Activate),
            Round::Activating(_) => Some(PairRecoveryStage::Secondary),
            Round::Candidate(_, Stage::End) => Some(PairRecoveryStage::End),
            // Completed answers replay only on a matching request.
            _ => None,
        }
    }

    /// A late peer reply still belongs to this round. The serialized handler
    /// ignores it after selection rather than failing the bound peer channel.
    pub fn owns_pair_progress(&self, generation: &GenerationNumber) -> bool {
        self.pair_recovery
            .as_ref()
            .is_some_and(|round| round.generation == *generation && round.work.intent().is_some())
    }

    fn advance_pair(
        &self,
        body: AddInstance,
        member: Membership,
        work: Round,
        generation: &GenerationNumber,
        durable: bool,
    ) -> Result<Transition> {
        member.validate(&body)?;
        let mut state = self.clone();
        state.reconfiguration = None;
        state.body = Arc::new(body);
        state.install_pair_membership(member);
        state.pair_recovery = Some(Box::new(PairRecovery {
            generation: generation.clone(),
            work,
        }));
        let effects = state
            .pair_recovery_actions(generation)
            .expect("live pair action");
        Ok(lifecycle::changed(state, effects, durable))
    }

    pub(in crate::entity) fn recover_pair(
        &self,
        work: &Submission,
        admission: &Admission,
        view: &View,
    ) -> Option<Result<Transition>> {
        let binding = view.recovery_peer.as_ref()?;
        if !(binding.rejoin && matches!(work.kind, Kind::AddReplica { .. } | Kind::CompleteRemoval))
            && !matches!(
                work.kind,
                Kind::DoReconfiguration { .. }
                    | Kind::GetLsn { .. }
                    | Kind::GetLsnReply { .. }
                    | Kind::CreateReplica { .. }
                    | Kind::CreateReplicaReply { .. }
                    | Kind::Complete
                    | Kind::CompleteBuild
                    | Kind::Deactivate { .. }
                    | Kind::DeactivateReply { .. }
                    | Kind::Activate { .. }
                    | Kind::ActivateReply { .. }
                    | Kind::CompleteStandbyStatus
                    | Kind::CompleteConfiguration(_)
                    | Kind::RetryConfiguration
                    | Kind::ProxyEndpoint
            )
        {
            return None;
        }
        if !binding.active(self, &admission.generation)
            || !admission.node_activated
            || !admission.node_open
            || !admission.owner_ready
            || admission.fabric_upgrading
        {
            return Some(Ok(Transition::ignored(Disposition::IgnoredNotReady)));
        }
        if binding.rejoin {
            return Some(self.rejoin_step(work, admission, binding));
        }
        Some(self.pair_step(work, admission, binding))
    }

    fn pair_step(
        &self,
        work: &Submission,
        admission: &Admission,
        binding: &PairBinding,
    ) -> Result<Transition> {
        let stale = || Ok(Transition::ignored(Disposition::IgnoredStale));
        let invalid = |_| Failure::Admission("invalid persisted recovery payload");
        let generation = &admission.generation;
        // A new binding can precede its first command. Never complete or
        // replay the previous sender's work against the replacement route.
        if self
            .pair_recovery
            .as_ref()
            .is_some_and(|r| r.generation != *generation)
            && !matches!(
                work.kind,
                Kind::DoReconfiguration { .. } | Kind::GetLsn { .. }
            )
        {
            return stale();
        }
        let active = self.pair_recovery.as_ref().map(|r| &r.work);
        let replay = || {
            let Some(mut effects) = self.pair_recovery_actions(generation) else {
                return stale();
            };
            // A Create reply can arrive even if RAP missed the original
            // promotion. Retry both obligations until the peer is confirmed.
            if matches!(
                active,
                Some(Round::Candidate(_, Stage::Build | Stage::Deactivate))
            ) {
                effects.insert(0, self.pair_update(NativeProxyFlags::CATCH_UP));
            }
            Ok(Transition {
                update: Update::None,
                effects,
                disposition: Disposition::Applied,
            })
        };
        let local = &self.body.replica;
        let peer_message = |source: &NodeInstance, header: &GenerationHeader| {
            *source == binding.peer.node && !header.for_fm_replica && header.number == *generation
        };
        match &work.kind {
            Kind::DoReconfiguration {
                origin,
                source,
                generation: header,
            } => {
                if *origin != ReconfigurationOrigin::Fm
                    || *source != admission.fm_source
                    || header.for_fm_replica
                    || header.number != *generation
                {
                    return stale();
                }
                let request: DoReconfiguration = from_slice(&work.bytes).map_err(invalid)?;
                if let Some(intent) = active.and_then(Round::intent) {
                    return if intent == &request {
                        replay()
                    } else {
                        stale()
                    };
                }
                let (body, member, peer_role) = match binding.start(self, &request) {
                    Err(Failure::Admission(_)) if active.is_some() => return stale(),
                    result => result?,
                };
                self.advance_pair(
                    body,
                    member,
                    Round::Selecting(Box::new(request), peer_role, Stage::Status),
                    generation,
                    true,
                )
            }
            Kind::GetLsn {
                source,
                generation: header,
            } => {
                if !peer_message(source, header) {
                    return stale();
                }
                let request: GetLsn = from_slice(&work.bytes).map_err(invalid)?;
                let (body, member) = match binding.query(self, &request) {
                    Ok(Some(next)) => next,
                    Ok(None) => return replay(),
                    Err(Failure::Admission(_)) => return stale(),
                    Err(e) => return Err(e),
                };
                self.advance_pair(
                    body,
                    member,
                    Round::Destination(None, binding.history),
                    generation,
                    true,
                )
            }
            Kind::GetLsnReply {
                source,
                generation: header,
            } => {
                let Some(Round::Selecting(request, peer_role, Stage::GetLsn { first, last })) =
                    active
                else {
                    return stale();
                };
                let reply: GetLsnReply = from_slice(&work.bytes).map_err(invalid)?;
                if !peer_message(source, header)
                    || reply.replica.unit != self.body.unit
                    || reply.replica.error != 0
                {
                    return stale();
                }
                let mut body = (*self.body).clone();
                let mut member = storage_load::live_membership(self)?;
                let mut expected = binding.peer.clone();
                expected.previous_role = member.remote.previous_role;
                expected.current_role = *peer_role;
                let next =
                    recovery::select(&mut body, &mut member, expected, *first, *last, &reply)?;
                self.advance_pair(
                    body,
                    member,
                    Round::Candidate(request.clone(), next),
                    generation,
                    true,
                )
            }
            Kind::CompleteStandbyStatus | Kind::CompleteConfiguration(_) => {
                let reply: ConfigurationCompletion = from_slice(&work.bytes).map_err(invalid)?;
                let r = &reply.local;
                if reply.unit != self.body.unit
                    || !r.up
                    || r.node != local.node
                    || r.id != local.id
                    || r.instance != local.instance
                    || r.version != local.version
                    || r.previous_role != local.previous_role
                    || r.current_role != local.current_role
                {
                    return stale();
                }
                if matches!(work.kind, Kind::CompleteConfiguration(_)) {
                    if let Some(Round::Refresh(refresh)) = active {
                        return self.finish_refresh(refresh, &reply, generation);
                    }
                    if let Some(round @ (Round::Activating(_) | Round::Candidate(_, Stage::End))) =
                        active
                    {
                        return self.finish_activation(round, &reply, generation);
                    }
                    // The InBuild peer cannot vote. Only a failure can settle
                    // a role attempt before the peer is rebuilt and refreshed.
                    return if matches!(
                        active,
                        Some(Round::Candidate(
                            _,
                            Stage::Catchup | Stage::Build | Stage::Deactivate
                        ))
                    ) && reply.error != 0
                        && reply.flags == NativeProxyFlags::CATCH_UP
                        && self
                            .configuration
                            .as_ref()
                            .is_some_and(|c| c.replicas == reply.replicas)
                    {
                        Ok(lifecycle::changed(self.clone(), vec![], false))
                    } else {
                        stale()
                    };
                }
                if !reply.flags.is_empty() || !reply.replicas.0.is_empty() || reply.error != 0 {
                    return stale();
                }
                let member = storage_load::live_membership(self)?;
                let next = match active {
                    Some(Round::Destination(None, history)) => Round::Destination(
                        Some(rebuild::progress_reply(&self.body, &member.history, r)?),
                        *history,
                    ),
                    Some(Round::Selecting(request, peer_role, Stage::Status)) => {
                        Round::Selecting(request.clone(), *peer_role, recovery::status(&member, r)?)
                    }
                    _ => return stale(),
                };
                self.advance_pair((*self.body).clone(), member, next, generation, false)
            }
            Kind::ProxyEndpoint => {
                if !matches!(
                    active,
                    Some(
                        Round::Candidate(_, Stage::Catchup | Stage::Build | Stage::Deactivate)
                            | Round::Refresh(_)
                            | Round::Phase3(_)
                            | Round::Candidate(_, Stage::Activate | Stage::End | Stage::Complete)
                    )
                ) {
                    return stale();
                }
                persisted_primary::acknowledge_endpoint(
                    work,
                    self,
                    &self.body.unit,
                    matches!(
                        active,
                        Some(
                            Round::Candidate(_, Stage::Catchup | Stage::Build | Stage::Deactivate)
                                | Round::Refresh(_)
                        )
                    ),
                )
            }
            Kind::Activate { .. } | Kind::ActivateReply { .. } => {
                self.activation_step(work, binding, generation)
            }
            Kind::CreateReplica { .. }
            | Kind::CreateReplicaReply { .. }
            | Kind::Complete
            | Kind::CompleteBuild
            | Kind::Deactivate { .. }
            | Kind::DeactivateReply { .. } => self.rebuild_step(work, binding, generation),
            Kind::RetryConfiguration if self.pair_recovery_stage().is_some() => replay(),
            Kind::RetryConfiguration => stale(),
            _ => unreachable!(),
        }
    }
}
