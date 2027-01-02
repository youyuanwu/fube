//! Same-deployment restart for the reporting model, not Federation membership.
use super::*;
use std::path::Path;

const RECORD_TYPE: &str = "ra/node/v1";

/// The supervisor freezes this observation before a promotion is sent.
pub(super) struct SingletonRecovery {
    pub(super) observed: AddInstance,
    promotion: Option<FailoverUnit>,
}

impl SingletonRecovery {
    pub(super) fn matches(&self, saved: &Stored<AddInstance>) -> bool {
        if saved.format != ENTITY_FORMAT {
            return false;
        }
        let mut expected = self.observed.clone();
        if saved.phase == Phase::Opening as i64 {
            return self.promotion.is_none()
                && expected.replica.replication_endpoint.is_empty()
                && saved.open_token == 0
                && saved.body == expected;
        }
        if saved.phase != Phase::Ready as i64 || saved.open_token != expected.replica.node.instance
        {
            return false;
        }
        let local = &saved.body.replica;
        if local.replication_endpoint.is_empty() {
            return false;
        }
        if expected.replica.replication_endpoint.is_empty() {
            expected
                .replica
                .replication_endpoint
                .clone_from(&local.replication_endpoint);
        }
        if saved.body == expected {
            return true;
        }
        let Some(unit) = &self.promotion else {
            return false;
        };
        expected.unit = unit.clone();
        expected.replica.previous_role = NativeReplicaRole::Primary;
        // Status, catch-up, End and completed promotion differ only in
        // committed RAP progress, endpoint publication and PC retirement.
        if local.state != NativeReplicaState::StandBy {
            if local.first_lsn < 0 || local.last_lsn < 0 {
                return false;
            }
            expected.replica.first_lsn = local.first_lsn;
            expected.replica.last_lsn = local.last_lsn;
            expected.replica.state = NativeReplicaState::InBuild;
            if local.state == NativeReplicaState::Ready {
                if local.service_endpoint.is_empty() {
                    return false;
                }
                expected.replica.state = NativeReplicaState::Ready;
                expected
                    .replica
                    .service_endpoint
                    .clone_from(&local.service_endpoint);
                if local.previous_role == NativeReplicaRole::None {
                    expected.replica.previous_role = NativeReplicaRole::None;
                    expected.unit.previous = Epoch::default();
                }
            }
        }
        saved.body == expected
    }
}

#[derive(Serialize, Deserialize)]
struct SavedNode {
    format: u32,
    local: NodeInstance,
    fm: NodeInstance,
    generation: i64,
}

impl SavedNode {
    fn new(local: &NodeInstance, fm: &FmSession) -> Self {
        Self {
            format: 1,
            local: local.clone(),
            fm: fm.source.clone(),
            generation: fm.generation.generation,
        }
    }

    fn record(&self) -> Result<Record> {
        Ok(Record {
            key: RecordId::new(RECORD_TYPE, "incarnation"),
            value: to_vec(self).map_err(|_| Failure::Capacity)?,
        })
    }
}

impl From<Membership> for PersistedPeer {
    fn from(member: Membership) -> Self {
        Self {
            remote: member.remote,
            history: member.history,
            retry_peer: fubst::serde::Trailing(None),
            unbound_generation: fubst::serde::Trailing(None),
        }
    }
}

impl PersistedPeer {
    fn membership(&self) -> Membership {
        Membership {
            remote: self.remote.clone(),
            history: self.history.clone(),
            intermediate: Epoch::default(),
            unconfirmed_peer: None,
        }
    }

    pub fn redirected_secondary(&self, body: &AddInstance) -> bool {
        body.replica.current_role == NativeReplicaRole::Secondary && self.copy_election_member(body)
    }

    pub fn bound_copy_candidate(&self, body: &AddInstance) -> bool {
        self.unbound_generation.0.is_none() && self.observed_copy_candidate(body)
    }

    pub fn observed_copy_candidate(&self, body: &AddInstance) -> bool {
        self.retry_peer.0.is_some() && self.copy_election_member(body)
    }

    pub fn matches_observation_generation(&self, generation: &GenerationNumber) -> bool {
        self.unbound_generation
            .0
            .as_ref()
            .is_none_or(|g| g == generation)
    }

    pub fn copy_election_member(&self, body: &AddInstance) -> bool {
        let local = &body.replica;
        if !valid_persisted_replica(body, 2)
            || !local.up
            || local.state != NativeReplicaState::StandBy
            || local.previous_role != NativeReplicaRole::Secondary
            || local.version != body.service.version
            || local.replication_endpoint.is_empty()
            || !local.service_endpoint.is_empty()
            || (self.remote.first_lsn, self.remote.last_lsn) != (-1, -1)
            || self.membership().validate(body).is_err()
        {
            return false;
        }
        let round = membership::recovery_round(body.unit.previous, body.unit.current);
        if let Some(peer) = self.retry_peer.0.as_deref() {
            return round == 1
                && local.current_role == NativeReplicaRole::Primary
                && self.remote.current_role == NativeReplicaRole::None
                && !self.remote.up
                && !body.unit.previous.older_than(self.history.epoch)
                && peer.previous_role == NativeReplicaRole::None
                && peer.current_role == NativeReplicaRole::Primary
                && peer.node.instance > self.remote.node.instance
                && self.remote.instance.checked_add(1) == Some(peer.instance)
                && primary::recovery::valid_recovery_peer(&self.remote, peer);
        }
        round == 2
            && matches!(
                (local.current_role, self.remote.current_role),
                (NativeReplicaRole::Secondary, NativeReplicaRole::Primary)
                    | (NativeReplicaRole::Primary, NativeReplicaRole::None)
            )
            && self.remote.state == NativeReplicaState::StandBy
            && !self.remote.replication_endpoint.is_empty()
    }

    pub fn validate_copy_retry(
        &self,
        body: &AddInstance,
        request: &DoReconfiguration,
    ) -> Result<()> {
        self.copy_retry_record(body, request).map(|_| ())
    }

    fn copy_retry_record(
        &self,
        body: &AddInstance,
        request: &DoReconfiguration,
    ) -> Result<(AddInstance, Membership)> {
        let bound = self
            .retry_peer
            .0
            .as_deref()
            .filter(|_| self.bound_copy_candidate(body))
            .ok_or(Failure::Admission("missing bound copy retry"))?;
        let mut body = body.clone();
        let mut member = self.membership();
        primary::recovery::prepare_failed_election(&mut body, &mut member, bound, request)?;
        Ok((body, member))
    }
}

impl EntityState {
    pub fn interrupted_secondary_peer(&self) -> Result<PersistedPeer> {
        if !self.opened_rejoin_idle() || !interrupted_secondary(&self.body) {
            return Err(Failure::Admission("expected an opened rejoin Idle"));
        }
        let member = live_membership(self)?;
        member.validate(&self.body)?;
        Ok(member.into())
    }

    pub fn building_primary_peer(&self) -> Result<PersistedPeer> {
        if !self.rejoining_secondary()
            || self.pair_recovery_stage() != Some(PairRecoveryStage::Build)
            || self.phase != Phase::Ready
            || !ready_persisted_pair(&self.body)
            || self.body.replica.current_role != NativeReplicaRole::Primary
        {
            return Err(Failure::Admission(
                "expected a Primary building a returning Secondary",
            ));
        }
        let member = live_membership(self)?;
        member.validate(&self.body)?;
        if member.remote.state != NativeReplicaState::InBuild
            || member.remote.replication_endpoint.is_empty()
        {
            return Err(Failure::Admission("expected an opened InBuild peer"));
        }
        Ok(member.into())
    }

    pub fn persisted_secondary_peer(&self) -> Result<PersistedPeer> {
        if !ready_persisted_secondary(&self.body) {
            return Err(Failure::Admission("expected stable persisted Secondary"));
        }
        self.persisted_pair_peer()
    }

    pub fn persisted_pair_peer(&self) -> Result<PersistedPeer> {
        self.checked_pair_peer(false)
    }

    pub(in crate::entity) fn primary_loss_peer(&self) -> Result<PersistedPeer> {
        if interrupted_secondary(&self.body) {
            return self.interrupted_secondary_peer();
        }
        self.checked_pair_peer(true)
    }

    fn checked_pair_peer(&self, primary_loss: bool) -> Result<PersistedPeer> {
        let invalid = || Failure::Admission("expected stable persisted pair");
        if !ready_persisted_pair(&self.body)
            || self.phase != Phase::Ready
            || self
                .reconfiguration
                .as_ref()
                .is_some_and(|r| r.stage != ConfigurationStage::Complete)
        {
            return Err(invalid());
        }
        let expected = match self.pair_recovery_stage() {
            None => NativeReplicaState::Ready,
            // Pending Activate is evidence for supersession, not a stable report.
            Some(PairRecoveryStage::Secondary) if primary_loss => NativeReplicaState::Ready,
            Some(PairRecoveryStage::Refresh) if self.rejoining_secondary() => {
                NativeReplicaState::Ready
            }
            Some(PairRecoveryStage::Activate) if self.rejoining_secondary() => {
                NativeReplicaState::InBuild
            }
            _ => return Err(invalid()),
        };
        let member = live_membership(self)?;
        member.validate(&self.body)?;
        if !member.remote.up || member.remote.state != expected {
            return Err(invalid());
        }
        Ok(member.into())
    }
}

impl RestartBinding {
    /// A second loss after a committed singleton reopen. The old owners
    /// must be fenced again. Only the surviving FM's exact promotion, if
    /// issued, can account for a change from the observed StandBy epoch.
    pub async fn open_interrupted_singleton(
        &self,
        path: impl AsRef<Path>,
        observed: &AddInstance,
        promotion: Option<&DoReconfiguration>,
        now_ticks: u64,
        node: NodeDescription,
        settings: Settings,
    ) -> Result<(store::Store, PersistedReopen)> {
        if settings.max_entities != 1
            || !settings.persisted_local_primary
            || observed.replica.node != self.local
            || !reopening_singleton(observed)
        {
            return Err(Failure::Admission(
                "expected interrupted persisted singleton",
            ));
        }
        if let Some(request) = promotion {
            validate_reopen_promotion(observed, request)?;
        }
        let recovery = SingletonRecovery {
            observed: observed.clone(),
            promotion: promotion.map(|r| r.configuration.unit.clone()),
        };
        let (store, discovery) = self
            .open_inventory(
                path,
                Default::default(),
                now_ticks,
                node,
                settings,
                Some(Predecessor::Interrupted(&recovery)),
            )
            .await?;
        Ok(PersistedReopen::new(
            store,
            discovery,
            observed.unit.id.guid.0,
            false,
        ))
    }

    /// The supervisor must first fence the old Node and application and retain
    /// the surviving FM's exact Ready Primary description. No clean Close or
    /// in-memory executor state is required. This is not a pair recovery path.
    pub async fn open_crashed_singleton(
        &self,
        path: impl AsRef<Path>,
        ready: &AddInstance,
        now_ticks: u64,
        node: NodeDescription,
        settings: Settings,
    ) -> Result<(store::Store, PersistedReopen)> {
        if settings.max_entities != 1
            || !settings.persisted_local_primary
            || ready.replica.node != self.local
            || !ready_persisted_singleton(ready)
        {
            return Err(Failure::Unsupported(
                "expected a stable persisted singleton",
            ));
        }
        let (store, discovery) = self
            .open_inventory(
                path,
                Default::default(),
                now_ticks,
                node,
                settings,
                Some(Predecessor::CrashedPrimary(ready)),
            )
            .await?;
        Ok(PersistedReopen::new(
            store,
            discovery,
            ready.unit.id.guid.0,
            false,
        ))
    }

    /// After physical fencing, compare the entire stable Secondary record,
    /// including the historical Primary and its deactivation information.
    pub async fn open_crashed_secondary(
        &self,
        path: impl AsRef<Path>,
        ready: &AddInstance,
        peer: &PersistedPeer,
        now_ticks: u64,
        node: NodeDescription,
        settings: Settings,
    ) -> Result<(store::Store, PersistedReopen)> {
        if !ready_persisted_secondary(ready) {
            return Err(Failure::Unsupported(
                "expected a stable persisted Secondary",
            ));
        }
        self.open_crashed_member(path, ready, peer, now_ticks, node, settings)
            .await
    }

    /// Reopen the exact observed stable member or same-CC rejoin Idle.
    /// A former Primary has no serving authority and must be rebuilt as an Idle.
    pub async fn open_crashed_member(
        &self,
        path: impl AsRef<Path>,
        ready: &AddInstance,
        peer: &PersistedPeer,
        now_ticks: u64,
        node: NodeDescription,
        settings: Settings,
    ) -> Result<(store::Store, PersistedReopen)> {
        self.open_observed_member(
            path,
            ObservedMember {
                local: ready,
                peer,
                rejoin_activation: None,
                rejoin_promotion: None,
                unissued_copy_retry: None,
            },
            now_ticks,
            node,
            settings,
        )
        .await
    }

    /// An issued Activate or failover may or may not have committed before loss.
    /// Only the exact corresponding durable record can advance the observation.
    pub async fn open_observed_member(
        &self,
        path: impl AsRef<Path>,
        observed: ObservedMember<'_>,
        now_ticks: u64,
        node: NodeDescription,
        settings: Settings,
    ) -> Result<(store::Store, PersistedReopen)> {
        let ObservedMember {
            local: ready,
            peer,
            rejoin_activation,
            rejoin_promotion,
            unissued_copy_retry,
        } = observed;
        let interrupted = interrupted_secondary(ready);
        let election = peer.copy_election_member(ready);
        let before_retry = peer.retry_peer.0.is_some();
        // The same E1 row is possible on either side of FM issuance. A
        // missing request alone cannot distinguish those two cases.
        let retry_confirmed = match (before_retry, rejoin_promotion, unissued_copy_retry) {
            (false, _, None) => true,
            (true, Some(_), None) => election && peer.unbound_generation.0.is_none(),
            (true, None, Some((fm, unit))) => {
                election
                    && rejoin_activation.is_none()
                    && fm == &self.fm
                    && unit == &ready.unit
                    && peer
                        .unbound_generation
                        .0
                        .as_ref()
                        .is_none_or(|g| g.owner == fm.source.id && g.older_than(&fm.generation))
            }
            _ => false,
        };
        if settings.max_entities != 1
            || ready.replica.node != self.local
            || !settings.persisted_pair
            || !retry_confirmed
            || (rejoin_activation.is_some() && rejoin_promotion.is_some())
            || !(ready_persisted_pair(ready) || interrupted || election)
        {
            return Err(Failure::Unsupported("expected a stable persisted replica"));
        }
        let member = peer.membership();
        let expected = Record {
            key: entity_key(ready.unit.id.guid.0),
            value: encode_membership(ready, Phase::Ready, &member)?,
        };
        let alternate = if let Some(request) = rejoin_activation {
            peer.validate_rejoin_activation(ready, request)?;
            let config = &request.configuration;
            let body = AddInstance {
                unit: config.unit.clone(),
                service: config.service.clone(),
                replica: config.replicas.0[1].clone(),
            };
            Some((body, config.replicas.0[0].clone()))
        } else if let Some(request) = rejoin_promotion {
            if before_retry {
                let (body, retry) = peer.copy_retry_record(ready, request)?;
                Some((body, retry.remote))
            } else {
                peer.validate_rejoin_promotion(ready, request)?;
                let mut body = ready.clone();
                body.unit = request.configuration.unit.clone();
                body.replica.current_role = NativeReplicaRole::Primary;
                Some((body, request.configuration.replicas.0[1].clone()))
            }
        } else {
            None
        };
        let changed = if let Some((body, remote)) = alternate {
            let member = Membership { remote, ..member };
            let record = Record {
                key: expected.key.clone(),
                value: encode_membership(&body, Phase::Ready, &member)?,
            };
            Some((record, body.replica.state))
        } else {
            None
        };
        let mut prior = (interrupted || before_retry).then(|| {
            let mut old = ready.replica.clone();
            if interrupted {
                old.previous_role = NativeReplicaRole::None;
                old.current_role = NativeReplicaRole::Secondary;
            }
            Box::new(old)
        });
        let predecessor = if let Some(observed) = prior.as_deref_mut() {
            Predecessor::InterruptedSecondary {
                original: &expected,
                changed: changed.as_ref().map(|(row, state)| (row, *state)),
                observed,
            }
        } else {
            Predecessor::Reserved(&expected, self.local.instance)
        };
        let (store, discovery) = self
            .open_inventory(
                path,
                Default::default(),
                now_ticks,
                node,
                settings,
                Some(predecessor),
            )
            .await?;
        let id = ready.unit.id.guid.0;
        let (store, mut reopen) = PersistedReopen::new(
            store,
            discovery,
            id,
            !election && ready.replica.current_role == NativeReplicaRole::Primary,
        );
        reopen.interrupted_rejoin = if election
            || (reopen.former_primary && peer.remote.state == NativeReplicaState::InBuild)
        {
            Some(Box::new(ready.replica.clone()))
        } else {
            prior
        };
        Ok((store, reopen))
    }

    pub async fn open_persisted_singleton(
        &self,
        path: impl AsRef<Path>,
        previous: &EntityState,
        now_ticks: u64,
        node: NodeDescription,
        settings: Settings,
    ) -> Result<(store::Store, PersistedReopen)> {
        if !settings.persisted_local_primary || settings.persisted_pair {
            return Err(Failure::Unsupported(
                "expected a retired persisted singleton",
            ));
        }
        self.open_persisted_replica(path, previous, now_ticks, node, settings)
            .await
    }

    /// The predecessor's committed Down StandBy is a fence, not a source of
    /// authority. Accept only its exact fixed record on the new incarnation.
    pub async fn open_persisted_replica(
        &self,
        path: impl AsRef<Path>,
        previous: &EntityState,
        now_ticks: u64,
        node: NodeDescription,
        settings: Settings,
    ) -> Result<(store::Store, PersistedReopen)> {
        if settings.max_entities != 1
            || !previous.down_standby()
            || previous.usage.is_some()
            || previous.body.replica.node != self.local
        {
            return Err(Failure::Unsupported("expected a retired persisted replica"));
        }
        let quorum_primary = settings.persisted_quorum
            && valid_persisted_replica(&previous.body, 3)
            && previous.body.replica.current_role == NativeReplicaRole::Primary
            && previous.body.unit.previous == Epoch::default()
            && previous
                .persisted_membership()
                .is_some_and(|c| c.replicas.0.len() == 3);
        let value = if settings.persisted_local_primary
            && valid_persisted_primary(&previous.body)
            && previous.body.replica.previous_role == NativeReplicaRole::None
        {
            encode_entity(previous)?
        } else if quorum_primary
            || (settings.persisted_pair
                && valid_persisted_replica(&previous.body, 2)
                && previous.reopenable_membership().is_some())
        {
            encode_live_members(previous)?
        } else {
            return Err(Failure::Unsupported(
                "expected a reopenable persisted replica",
            ));
        };
        let id = previous.body.unit.id.guid.0;
        let expected = Record {
            key: entity_key(id),
            value,
        };
        let (store, discovery) = self
            .open_inventory(
                path,
                Default::default(),
                now_ticks,
                node,
                settings,
                Some(Predecessor::Retired(&expected)),
            )
            .await?;
        let (store, mut reopen) = PersistedReopen::new(store, discovery, id, quorum_primary);
        if previous.persisted_membership().is_some_and(|c| {
            c.replicas
                .0
                .iter()
                .any(|r| r.current_role == NativeReplicaRole::None && !r.up)
        }) {
            reopen.interrupted_rejoin = Some(Box::new(previous.body.replica.clone()));
        }
        Ok((store, reopen))
    }

    fn identity(&self) -> Result<store::Identity> {
        if self.local.instance == 0
            || self.fm.source.instance == 0
            || self.local.id == self.fm.source.id
            || self.fm.generation.owner != self.fm.source.id
            || self.fm.generation.generation <= 0
        {
            return Err(Failure::Admission("invalid restart binding"));
        }

        Ok(store::Identity {
            deployment: self.deployment.clone(),
            node: format!("{:032x}", u128::from_be_bytes(self.local.id)),
        })
    }
}

impl PersistedReopen {
    fn new(
        store: store::Store,
        discovery: StandbyDiscovery,
        id: EntityId,
        former_primary: bool,
    ) -> (store::Store, Self) {
        (
            store.clone(),
            Self {
                discovery,
                store,
                id,
                former_primary,
                interrupted_rejoin: None,
            },
        )
    }

    /// Retire a startup that never released Hosting. Drop the
    /// external Store handle first, without closing it. Never reuse this
    /// incarnation, even when the replica increment was not yet committed.
    pub async fn restart_before_launch(
        mut self,
        fm: FmSession,
        now_ticks: u64,
        node: NodeDescription,
    ) -> Result<(store::Store, Self)> {
        let previous = &self.discovery.owner;
        if fm.source != previous.source
            || fm.generation.owner != fm.source.id
            || fm.generation.generation <= previous.generation.generation
        {
            return Err(Failure::Admission("expected a fresh startup session"));
        }
        // Join a cancelled observer's original instance update. Do not
        // interpret an unknown result as either Down or Opening.
        if matches!(self.discovery.units[&self.id].reopen, Reopen::Writing(_)) {
            self.commit_reopen().await?;
        }
        let ft = &self.discovery.units[&self.id];
        let phase = match ft.reopen {
            Reopen::Down | Reopen::Proposed => Phase::Ready,
            Reopen::Opening => Phase::Opening,
            _ => return Err(Failure::Unknown),
        };
        let value = match ft.membership.as_deref() {
            None if self.discovery.settings.persisted_local_primary => {
                encode(&ft.body, phase, None, false)?
            }
            Some(member)
                if self.discovery.settings.persisted_pair
                    && phase == Phase::Ready
                    && ft.body.unit.previous == Epoch::default()
                    && member.remote.state == NativeReplicaState::Ready =>
            {
                encode_membership(&ft.body, phase, member)?
            }
            _ => {
                return Err(Failure::Unsupported(
                    "cannot skip a paired replica incarnation",
                ))
            }
        };
        let expected = Record {
            key: ft.key.clone(),
            value,
        };
        let StandbyDiscovery {
            local,
            settings,
            store,
            ..
        } = self.discovery;
        drop(store);
        let discovery = StandbyDiscovery::load_inventory(
            &local,
            fm,
            node,
            &mut self.store,
            settings,
            Some(now_ticks),
            Some(Predecessor::Reserved(&expected, local.instance)),
        )
        .await?;
        let (store, mut reopen) = Self::new(self.store, discovery, self.id, self.former_primary);
        reopen.interrupted_rejoin = self.interrupted_rejoin;
        Ok((store, reopen))
    }

    pub fn local_node(&self) -> &NodeInstance {
        self.discovery.local_node()
    }

    pub fn registration(&self) -> &NodeUp {
        self.discovery.registration()
    }

    pub fn accept_node_up_ack(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        ack: &NodeUpAck,
    ) -> Result<()> {
        if !ack.activated || self.discovery.node_up_ack(source, header, ack, 0)? != [self.id] {
            return Err(Failure::Admission("expected activated persisted NodeUpAck"));
        }
        Ok(())
    }

    /// Cancellation leaves the original write with the startup owner. Only a
    /// definite rejection allows another submission for this activation.
    pub async fn commit_reopen(&mut self) -> Result<()> {
        let model = &mut self.discovery;
        let operation = match &model.units[&self.id].reopen {
            Reopen::Writing(operation) => operation.clone(),
            Reopen::Opening => return Ok(()),
            Reopen::Fenced => return Err(Failure::Unknown),
            _ => model.submit_stored_reopen(self.id)?,
        };
        // poll_reopen accounts for the definitive result, including vetoes.
        let _ = operation.wait().await;
        if model.poll_reopen(self.id, 0)? != Disposition::Applied {
            return Err(Failure::Unknown);
        }
        Ok(())
    }

    /// Only the committed instance may reach a registration lookup. Startup
    /// does not restore a service role, registration, usage or FM reply.
    pub fn into_executor(self) -> Result<(Executor, Admission, AddInstance)> {
        let model = self.discovery;
        let body = model
            .reopening()
            .next()
            .ok_or(Failure::Admission("missing committed reopen"))?
            .clone();
        let activation = model.activation().ok_or(Failure::Unknown)?;
        let admission = Admission {
            local_node: model.local,
            fm_source: model.owner.source,
            generation: model.owner.generation,
            owner_ready: true,
            node_open: true,
            node_activated: activation.activated,
            fabric_upgrading: false,
        };
        let executor = Executor::new(model.store, admission.clone(), model.settings)?;
        executor.seed_fresh_node_activation(activation)?;
        let mut state = lifecycle::closed_state(body.clone(), false);
        state.phase = Phase::Opening;
        state.open_token = admission.local_node.instance;
        state.fm_primary = false;
        state.primary_deactivation = None;
        if let Some(member) = &model.units[&self.id].membership {
            // The saved peer is configuration history, never a live creation
            // owner. Both members retain the last Primary's catch-up history.
            state.install_pair_membership((**member).clone());
        }
        if let Some(quorum) = &model.units[&self.id].quorum {
            let mut replicas = vec![body.replica.clone()];
            replicas.extend_from_slice(&quorum.remotes.0);
            state.configuration = Some(Configuration {
                unit: body.unit.clone(),
                service: body.service.clone(),
                replicas: ObjectArray(replicas),
            });
            state.primary_deactivation = Some((quorum.history.epoch, quorum.history.catchup_lsn));
        }
        let mut view = lock(&executor.shared.view);
        view.former_primary = self.former_primary;
        view.interrupted_rejoin = self.interrupted_rejoin;
        view.entities.insert(
            self.id,
            Snapshot {
                committed: Some(Arc::new(state)),
                fenced: false,
            },
        );
        drop(view);
        Ok((executor, admission, body))
    }
}

impl RestartBinding {
    /// Provision once, before admitting the initial incarnation. Never adopt
    /// an existing database, even if it contains no FTs.
    pub async fn create_new(
        &self,
        path: impl AsRef<Path>,
        settings: store::Settings,
    ) -> Result<store::Store> {
        let record = SavedNode::new(&self.local, &self.fm).record()?;
        let store = store::Store::create_new(path, self.identity()?, settings)
            .await
            .map_err(store_error)?;
        if let Err(error) = write(&store, Request::Insert(record)).await {
            store.close().await.map_err(store_error)?;
            return Err(error);
        }
        Ok(store)
    }
}

// The singleton grant is in the node namespace so another reservation cannot
// race a handoff. Its tail is the exact canonical zero-or-one FT snapshot.
fn grant(session: &RestartSession, node: &Record, ft: &[u8]) -> Result<Record> {
    if session.id == 0 {
        return Err(Failure::Admission("missing restart session"));
    }
    // Preserve the original stateless grant. Bind even an empty singleton
    // inventory to the requested profile.
    let mut value = session.id.to_be_bytes().to_vec();
    value.extend_from_slice(&node.value);
    match &session.profile {
        RestartProfile::Stateless => {}
        RestartProfile::VolatileSingleton => value.extend_from_slice(b"volatile-singleton/v1"),
        RestartProfile::VolatileSecondary(owner) => {
            value.extend_from_slice(b"volatile-secondary/v2");
            value.extend(to_vec(owner).map_err(|_| Failure::Capacity)?);
        }
    }
    value.extend_from_slice(ft);
    Ok(Record {
        key: RecordId::new(RECORD_TYPE, "handoff"),
        value,
    })
}

impl SecondaryRestart {
    fn matches_epoch(&self, body: &AddInstance) -> bool {
        let next = |from: Epoch, to: Epoch| {
            from.primary() == to.primary()
                && from.configuration.checked_add(1) == Some(to.configuration)
        };
        let local = body.unit.current;
        let role = body.replica.current_role;
        if let Some(admission) = self.dropped_admission.0 {
            if !next(admission, self.survivor_epoch)
                || body.replica.up
                || body.replica.state != NativeReplicaState::Dropped
            {
                return false;
            }
            // Only a confirmed down admission can bridge a local Idle
            // that missed Activate and the subsequent member removal.
            if local != admission {
                return role == NativeReplicaRole::None
                    && body.unit.previous == Epoch::default()
                    && next(local, admission);
            }
            if body.unit.previous != Epoch::default() {
                return role == NativeReplicaRole::None && next(body.unit.previous, local);
            }
        }
        body.unit.previous == Epoch::default()
            && self.survivor_epoch.data_loss == local.data_loss
            && matches!(
                (
                    role,
                    self.survivor_epoch
                        .configuration
                        .checked_sub(local.configuration)
                ),
                // A removed, unadmitted Idle never changed membership.
                (NativeReplicaRole::None | NativeReplicaRole::Idle, Some(0))
                    | (
                        NativeReplicaRole::None | NativeReplicaRole::Secondary,
                        Some(1)
                    )
                    | (
                        NativeReplicaRole::None | NativeReplicaRole::Primary,
                        Some(0x1_0000_0001)
                    )
            )
    }
}

impl RestartProfile {
    /// Apply the same service and partition limits to the FM predecessor
    /// and the RA's fixed record. Neither one confers a live replica role.
    pub fn validate_slot(&self, body: &AddInstance) -> Result<()> {
        let supported = match self {
            Self::Stateless => !body.service.stateful,
            Self::VolatileSingleton => {
                body.service.stateful
                    && body.service.partitions == 1
                    && (body.service.target, body.service.minimum) == (1, 1)
                    && (body.unit.target, body.unit.minimum) == (1, 1)
                    && body.unit.consistency.kind == NativePartitionKind::Singleton
            }
            Self::VolatileSecondary(owner) => {
                body.service.stateful
                    && body.service.partitions == 1
                    && (body.service.target, body.service.minimum) == (3, 2)
                    && (body.unit.target, body.unit.minimum) == (3, 2)
                    && body.unit.consistency.kind == NativePartitionKind::Singleton
                    && owner.matches_epoch(body)
                    && owner.primary.id != owner.secondary.id
                    && [&owner.primary, &owner.secondary]
                        .iter()
                        .all(|node| node.instance != 0 && node.id != body.replica.node.id)
                    && owner.replica > body.replica.id
                    && owner.instance > body.replica.instance
            }
        };
        if !supported || body.service.persisted || body.service.group {
            return Err(Failure::Unsupported(
                "foreign or unsupported restart profile",
            ));
        }
        Ok(())
    }
}

impl StandbyDiscovery {
    /// The single stateless slot and its local deletion fence, if present.
    pub fn stateless_tombstone(&self) -> Result<Option<(&AddInstance, bool)>> {
        self.volatile_tombstone(RestartProfile::Stateless)
    }

    pub fn volatile_tombstone(
        &self,
        profile: RestartProfile,
    ) -> Result<Option<(&AddInstance, bool)>> {
        let slot = self.inspect_volatile_tombstone()?;
        if matches!(profile, RestartProfile::VolatileSecondary(_)) && slot.is_none() {
            return Err(Failure::Admission("Secondary handoff requires a drop"));
        }
        if let Some((body, _)) = slot {
            profile.validate_slot(body)?;
        }
        Ok(slot)
    }

    /// Inspect a fixed local slot without authorizing a handoff. The closed
    /// description has no role; only the surviving FM can identify its owner.
    pub fn inspect_volatile_tombstone(&self) -> Result<Option<(&AddInstance, bool)>> {
        if self.activation.is_some() || self.units.len() > 1 {
            return Err(Failure::Admission(
                "expected unregistered single-slot restart",
            ));
        }
        match self.units.values().next() {
            Some(unit) if unit.body.service.persisted => {
                Err(Failure::Unsupported("expected volatile inventory"))
            }
            Some(unit) => Ok(Some((&unit.body, unit.delete.deleted()))),
            None => Ok(None),
        }
    }

    /// Transfer an unpublished reservation to one trusted child session.
    /// The supervisor must close this store before the child can claim it.
    pub async fn stage_stateless_restart(&mut self, session: u128) -> Result<()> {
        self.stage_volatile_restart(RestartSession::stateless(session))
            .await
    }

    pub async fn stage_volatile_restart(&mut self, session: RestartSession) -> Result<()> {
        let ft = match self.volatile_tombstone(session.profile.clone())? {
            Some((body, deleted)) => encode(body, Phase::Closed, None, deleted)?,
            None => vec![],
        };
        let node = SavedNode::new(&self.local, &self.owner).record()?;
        let snapshot = execute(&*self.store, Request::Enumerate(RECORD_TYPE.into())).await?;
        if !matches!(&*snapshot, Output::Snapshot(rows) if rows.as_slice() == std::slice::from_ref(&node))
        {
            return Err(Failure::Admission("missing or transferred reservation"));
        }
        write(&*self.store, Request::Insert(grant(&session, &node, &ft)?)).await?;
        self.staged_session = Some(session);
        Ok(())
    }
}

impl RestartBinding {
    /// Claim an already fixed stateless inventory exactly once. This does not
    /// allocate another incarnation. Run initial discovery before live dispatch.
    pub async fn claim_stateless(
        &self,
        path: impl AsRef<Path>,
        session: u128,
        settings: Settings,
    ) -> Result<(store::Store, Executor)> {
        self.claim_volatile(path, RestartSession::stateless(session), settings)
            .await
    }

    pub async fn claim_volatile(
        &self,
        path: impl AsRef<Path>,
        session: RestartSession,
        settings: Settings,
    ) -> Result<(store::Store, Executor)> {
        settings.validate()?;
        let store = store::Store::open_existing(path, self.identity()?, Default::default())
            .await
            .map_err(store_error)?;
        match self.claim(&store, session, settings).await {
            Ok(executor) => Ok((store, executor)),
            Err(error) => {
                store.close().await.map_err(store_error)?;
                Err(error)
            }
        }
    }

    /// After the original supervisor fences the child and any app before profile
    /// admission, retire its exact grant (if unclaimed). Never lower the counter.
    /// Returns whether the retained tombstone is now locally deleted.
    pub async fn retire_stateless_handoff(
        &self,
        path: impl AsRef<Path>,
        session: u128,
        prepared: &mut StandbyDiscovery,
        progress: RestartProgress,
    ) -> Result<bool> {
        self.retire_volatile_handoff(path, RestartSession::stateless(session), prepared, progress)
            .await
    }

    pub async fn retire_volatile_handoff(
        &self,
        path: impl AsRef<Path>,
        session: RestartSession,
        prepared: &mut StandbyDiscovery,
        progress: RestartProgress,
    ) -> Result<bool> {
        if self.local != prepared.local
            || self.fm != prepared.owner
            || prepared.staged_session.as_ref() != Some(&session)
        {
            return Err(Failure::Admission("foreign failed RA reservation"));
        }
        let slot = prepared.volatile_tombstone(session.profile.clone())?;
        if progress == RestartProgress::AwaitingRemoval && !matches!(slot, Some((_, false))) {
            return Err(Failure::Admission("no reported tombstone to remove"));
        }
        let node = SavedNode::new(&self.local, &self.fm).record()?;
        let fixed = match slot {
            Some((body, deleted)) => encode(body, Phase::Closed, None, deleted)?,
            None => vec![],
        };
        let transfer = grant(&session, &node, &fixed)?;
        let store = store::Store::open_existing(path, self.identity()?, Default::default())
            .await
            .map_err(store_error)?;
        let result = async {
            let saved = execute(&store, Request::Enumerate(RECORD_TYPE.into())).await?;
            let Output::Snapshot(records) = &*saved else {
                return Err(Failure::Admission("missing failed RA reservation"));
            };
            let unclaimed = records.len() == 2
                && records.contains(&transfer)
                && progress == RestartProgress::BeforeNodeUp;
            if !records.contains(&node) || (records.len() != 1 && !unclaimed) {
                return Err(Failure::Admission(
                    "foreign or inconsistent failed RA grant",
                ));
            }
            let snapshot = execute(&store, Request::Enumerate(ENTITY_RECORD_TYPE.into())).await?;
            let Output::Snapshot(entities) = &*snapshot else {
                return Err(Failure::Admission("missing failed RA inventory"));
            };
            let deleted = match (slot, entities.as_slice()) {
                (None, []) => false,
                (Some((body, deleted)), [row]) if row.key == entity_key(body.unit.id.guid.0) => {
                    if matches!(
                        progress,
                        RestartProgress::AwaitingProfile | RestartProgress::BindingPeers
                    ) {
                        // FM could only have reached this phase with an empty
                        // upload or the reply following a committed deletion.
                        if row.value != encode(body, Phase::Closed, None, true)? {
                            return Err(Failure::Admission("missing confirmed RA deletion"));
                        }
                        true
                    } else if row.value == fixed {
                        deleted
                    } else if !deleted
                        && progress == RestartProgress::AwaitingRemoval
                        && row.value == encode(body, Phase::Closed, None, true)?
                    {
                        true
                    } else {
                        return Err(Failure::Admission("failed RA changed its fixed FT"));
                    }
                }
                _ => return Err(Failure::Admission("failed RA slot mismatch")),
            };
            if unclaimed {
                write(&store, Request::Delete(transfer.key)).await?;
            }
            Ok(deleted)
        }
        .await;
        store.close().await.map_err(store_error)?;
        if result.is_ok() {
            prepared.staged_session = None;
        }
        result
    }

    async fn claim(
        &self,
        store: &store::Store,
        session: RestartSession,
        settings: Settings,
    ) -> Result<Executor> {
        let snapshot = execute(store, Request::Enumerate(ENTITY_RECORD_TYPE.into())).await?;
        let Output::Snapshot(records) = &*snapshot else {
            return Err(Failure::Admission("missing restart inventory"));
        };
        let state = match records.as_slice() {
            [] if matches!(session.profile, RestartProfile::VolatileSecondary(_)) => {
                return Err(Failure::Admission("missing Secondary tombstone"));
            }
            [] => None,
            [record] => {
                if record.value.len() > settings.max_command_bytes
                    || record.value.len()
                        + SUBMISSION_OVERHEAD
                        + record.key.id.len()
                        + record.key.record_type.len()
                        > settings.max_queued_bytes
                {
                    return Err(Failure::Capacity);
                }
                let mut budget = settings.max_queued_bytes;
                let (body, fixed) =
                    fixup(record, &self.local, self.local.instance, &mut budget, None)?;
                let Fixed::Closed { deleted } = fixed else {
                    return Err(Failure::Unsupported("expected closed restart inventory"));
                };
                session.profile.validate_slot(&body)?;
                if encode(&body, Phase::Closed, None, deleted)? != record.value {
                    return Err(Failure::Admission("expected fixed volatile tombstone"));
                }
                let mut state = lifecycle::closed_state(body, deleted);
                if let RestartProfile::VolatileSecondary(owner) = &session.profile {
                    if owner.primary.id == self.fm.source.id
                        || owner.secondary.id == self.fm.source.id
                    {
                        return Err(Failure::Admission("invalid Secondary handoff"));
                    }
                    state.fm_primary = false;
                    state.primary_deactivation = None;
                    state.recovered_secondary = Some(owner.clone());
                }
                Some(state)
            }
            _ => return Err(Failure::Unsupported("multiple restart FTs")),
        };
        let node = SavedNode::new(&self.local, &self.fm).record()?;
        let transfer = grant(
            &session,
            &node,
            records.first().map_or(&[], |r| r.value.as_slice()),
        )?;
        let saved = execute(store, Request::Enumerate(RECORD_TYPE.into())).await?;
        if !matches!(&*saved, Output::Snapshot(rows) if rows.len() == 2 && rows.contains(&node) && rows.contains(&transfer))
        {
            return Err(Failure::Admission("foreign or consumed restart grant"));
        }
        write(store, Request::Delete(transfer.key)).await?;
        let executor = Executor::new(Arc::new(store.clone()), self.initial_admission(), settings)?;
        if let RestartProfile::VolatileSecondary(owner) = session.profile {
            executor.bind_peers(vec![owner.primary, owner.secondary])?;
        }
        if let Some(state) = state {
            lock(&executor.shared.view).entities.insert(
                state.body.unit.id.guid.0,
                Snapshot {
                    committed: Some(Arc::new(state)),
                    fenced: false,
                },
            );
        }
        Ok(executor)
    }

    /// Fixed-owner executor inputs; not a substitute for the NodeUp exchange.
    pub fn initial_admission(&self) -> Admission {
        Admission {
            local_node: self.local.clone(),
            fm_source: self.fm.source.clone(),
            generation: self.fm.generation.clone(),
            owner_ready: true,
            node_open: true,
            node_activated: true,
            fabric_upgrading: false,
        }
    }

    /// Caller must first fence the old RA and hosts and obtain the surviving
    /// FM's current session. `now_ticks` is UTC in SF DateTime ticks. A failed
    /// or cancelled attempt can burn an incarnation; never reuse it manually.
    pub async fn open_existing(
        &self,
        path: impl AsRef<Path>,
        limits: store::Settings,
        now_ticks: u64,
        node: NodeDescription,
        settings: Settings,
    ) -> Result<(store::Store, StandbyDiscovery)> {
        self.open_inventory(path, limits, now_ticks, node, settings, None)
            .await
    }

    async fn open_inventory(
        &self,
        path: impl AsRef<Path>,
        limits: store::Settings,
        now_ticks: u64,
        node: NodeDescription,
        settings: Settings,
        expected: Option<Predecessor<'_>>,
    ) -> Result<(store::Store, StandbyDiscovery)> {
        let mut store = store::Store::open_existing(path, self.identity()?, limits)
            .await
            .map_err(store_error)?;
        match StandbyDiscovery::load_inventory(
            &self.local,
            self.fm.clone(),
            node,
            &mut store,
            settings,
            Some(now_ticks),
            expected,
        )
        .await
        {
            Ok(model) => Ok((store, model)),
            Err(error) => {
                store.close().await.map_err(store_error)?;
                Err(error)
            }
        }
    }
}

pub(super) async fn prepare(
    store: &store::Store,
    local: &NodeInstance,
    owner: &FmSession,
    now_ticks: Option<u64>,
    require_new_generation: bool,
) -> Result<(NodeInstance, u64, Option<Record>)> {
    let snapshot = execute(store, Request::Enumerate(RECORD_TYPE.into())).await?;
    let Output::Snapshot(records) = &*snapshot else {
        return Err(Failure::Admission("expected node snapshot"));
    };
    let Some(ticks) = now_ticks else {
        if !records.is_empty() {
            return Err(Failure::Admission("bound store requires RestartBinding"));
        }
        let previous = local
            .instance
            .checked_sub(1)
            .ok_or(Failure::Admission("expected a fresh node incarnation"))?;
        return Ok((local.clone(), previous, None));
    };
    let [record] = records.as_slice() else {
        return Err(Failure::Admission("expected one saved node"));
    };
    let mut budget = 1024usize;
    let mut saved: SavedNode = from_slice_with_budget(&record.value, &mut |bytes| {
        budget = budget
            .checked_sub(bytes)
            .ok_or(fubst::Error::ResourceLimit("saved node"))?;
        Ok(())
    })
    .map_err(|_| Failure::Admission("invalid saved node"))?;
    if saved.format != 1
        || saved.record()? != *record
        || saved.local.id != local.id
        || saved.local.instance < local.instance
        || saved.fm != owner.source
        || saved.generation <= 0
        || saved.generation > owner.generation.generation
        || (require_new_generation && saved.generation == owner.generation.generation)
    {
        return Err(Failure::Admission("foreign or stale saved node"));
    }
    // Federation/SiteNode.cpp:1347-1348. An unpublished attempt may have
    // advanced the store beyond both FM's observation and the local clock.
    let previous = saved.local.instance;
    saved.local.instance = previous.checked_add(1).ok_or(Failure::Capacity)?.max(ticks);
    saved.generation = owner.generation.generation;
    let reservation = saved.record()?;
    Ok((saved.local, previous, Some(reservation)))
}
