use super::*;
use crate::protocol::{NativeReplicaRole, NativeReplicaState};
use fubst::serde::ObjectArray;
use std::sync::OnceLock;

/// Host-supplied FM source and native receive fence; not leadership proof.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FmSession {
    pub source: NodeInstance,
    pub generation: GenerationNumber,
}

/// Session-only generations for one manager; these do not restore runtime authority.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GenerationState {
    pub proposed: GenerationNumber,
    pub receive: GenerationNumber,
    pub send: GenerationNumber,
    pub upload_pending: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GenerationUpdateOutcome {
    IgnoredStale,
    IgnoredNotReady,
    Rejected(GenerationNumber),
    /// The remote FM's epoch must be checked in the FM service FT's queue.
    CheckingFmReplica(FmReplicaCheck),
    /// A newer FM service epoch blocks this update until a fresh broadcast.
    FmReplicaPending,
    /// Update accepted; its owned per-entity snapshot must complete before upload.
    UploadRequired,
}

#[derive(Clone)]
pub struct FmReplicaCheck {
    ticket: Ticket,
    decision: Arc<OnceLock<GenerationUpdateOutcome>>,
}

impl std::fmt::Debug for FmReplicaCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("FmReplicaCheck")
            .field(&self.ticket.id)
            .finish()
    }
}

impl PartialEq for FmReplicaCheck {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.decision, &other.decision)
    }
}

impl Eq for FmReplicaCheck {}

impl FmReplicaCheck {
    /// Poll a retained transport invocation without submitting another FT job.
    pub fn try_result(&self) -> Option<Result<GenerationUpdateOutcome>> {
        match self.ticket.observation() {
            TicketObservation::Status(Status::Complete(result)) => {
                Some(result.map(|_| self.decision()))
            }
            TicketObservation::OwnerLost => Some(Err(Failure::Unknown)),
            _ => None,
        }
    }

    /// A private ForceAbort decision is not observable until its write commits.
    pub async fn wait(&self, budget: Duration) -> Result<GenerationUpdateOutcome> {
        self.observe(budget, false).await
    }

    /// Continue observing this same job after an uncertain store result.
    pub async fn resolve(&self, budget: Duration) -> Result<GenerationUpdateOutcome> {
        self.observe(budget, true).await
    }

    async fn observe(&self, budget: Duration, resolve: bool) -> Result<GenerationUpdateOutcome> {
        self.ticket.observe(budget, resolve).await?;
        Ok(self.decision())
    }

    fn decision(&self) -> GenerationUpdateOutcome {
        self.decision
            .get()
            .expect("completed FM replica check")
            .clone()
    }
}

pub(super) struct FmReplicaJob {
    source: NodeInstance,
    header: GenerationHeader,
    decision: Arc<OnceLock<GenerationUpdateOutcome>>,
}

impl FmReplicaJob {
    pub(super) fn process(
        &self,
        shared: &Shared,
        work: &Submission,
        current: Option<&EntityState>,
    ) -> Result<Transition> {
        let body: GenerationUpdate =
            from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid FM epoch check"))?;
        let mut view = lock(&shared.view);
        shared.fm_authority.admit(
            &self.source,
            &self.header,
            FmMessage::GenerationUpdate,
            &view.generations,
        )?;
        // The proposal may have changed while this job waited for a private FT commit.
        let mut transition = Transition::ignored(Disposition::Applied);
        let decision = if let Some(outcome) = view.generations.reject_update(&self.header.number) {
            outcome
        } else if let Some(state) = current.filter(|state| {
            state.phase != Phase::Closed
                && state.body.unit.current.older_than(body.fm_service_epoch)
        }) {
            if view.uploads.get(Owner::Fmm).is_some()
                && state.phase == Phase::Ready
                && state.runtime.is_some()
                && state.body.replica.up
            {
                transition = lifecycle::close_transition(state, CloseMode::ForceAbort, work.id);
            }
            GenerationUpdateOutcome::FmReplicaPending
        } else {
            shared.start_lfum(&mut view, &self.source, &self.header)?
        };
        self.decision
            .set(decision)
            .expect("one decision per FM replica check");
        Ok(transition)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LfumInventory {
    /// Local upload ownership, not a native wire field or generation.
    pub upload: u64,
    pub owner: Owner,
    pub source: NodeInstance,
    pub generation: GenerationNumber,
    pub units: ObjectArray<Vec<FailoverUnitInfo>>,
    pub any_replica_found: bool,
}

pub(super) struct LfumSnapshot {
    pub(super) owner: Owner,
    source: NodeInstance,
    generation: GenerationNumber,
    any_replica_found: bool,
    entries: BTreeMap<EntityId, bool>,
    remaining: usize,
    units: BTreeMap<EntityId, FailoverUnitInfo>,
    claimed: bool,
}

impl LfumSnapshot {
    fn new(source: NodeInstance, header: &GenerationHeader, view: &View) -> Self {
        let mut entries = BTreeMap::new();
        if header.for_fm_replica {
            if view.entities.contains_key(&FM_SERVICE_ID) {
                entries.insert(FM_SERVICE_ID, false);
            }
        } else {
            entries.extend(
                view.entities
                    .keys()
                    .copied()
                    .filter(|id| *id != FM_SERVICE_ID)
                    .map(|id| (id, false)),
            );
        }
        // AnyReplicaFound(!IsForFMReplica) counts the entire map for FMM,
        // even though only the FM service FT is eligible for its upload.
        let any_replica_found = if header.for_fm_replica {
            !view.entities.is_empty()
        } else {
            !entries.is_empty()
        };
        Self {
            owner: header.owner(),
            source,
            generation: header.number.clone(),
            any_replica_found,
            remaining: entries.len(),
            entries,
            units: BTreeMap::new(),
            claimed: false,
        }
    }

    pub(super) fn complete(&mut self, id: EntityId, state: Option<&EntityState>) {
        if self.entries.get(&id) != Some(&true) {
            return;
        }
        if let Some(info) = configuration(state) {
            self.units.insert(id, info);
        }
        self.remaining -= 1;
    }

    fn inventory(&self, upload: u64) -> Option<LfumInventory> {
        (self.remaining == 0).then(|| LfumInventory {
            upload,
            owner: self.owner,
            source: self.source.clone(),
            generation: self.generation.clone(),
            units: ObjectArray(self.units.values().cloned().collect()),
            any_replica_found: self.any_replica_found,
        })
    }
}

pub(super) fn configuration(state: Option<&EntityState>) -> Option<FailoverUnitInfo> {
    let state = state.filter(|state| !state.local_deleted)?;
    let dropped =
        state.phase == Phase::Closed || state.body.replica.state == NativeReplicaState::Dropped;
    let intermediate = state
        .intermediate_configuration
        .as_ref()
        .map_or(Epoch::default(), |configuration| configuration.unit.current);
    let replicas = if dropped {
        vec![lifecycle::dropped_description(state)]
    } else {
        state.configuration.as_ref().map_or_else(
            || vec![state.body.replica.clone()],
            |configuration| {
                configuration
                    .replicas
                    .0
                    .iter()
                    .map(|replica| {
                        if replica.node == state.body.replica.node {
                            state.body.replica.clone()
                        } else {
                            replica.clone()
                        }
                    })
                    .collect()
            },
        )
    };
    let reconfiguring = state.pair_reconfiguring()
        || state.reconfiguration.as_ref().is_some_and(|configuration| {
            matches!(
                configuration.stage,
                ConfigurationStage::Status
                    | ConfigurationStage::Catchup
                    | ConfigurationStage::Deactivate
                    | ConfigurationStage::Activate
                    | ConfigurationStage::End
            ) && configuration.request.unit == state.body.unit
        })
        || state.swap.as_ref().is_some_and(|swap| {
            matches!(
                swap.stage,
                SwapStage::Demote
                    | SwapStage::AbortDemote
                    | SwapStage::GetLsn
                    | SwapStage::DataLoss
                    | SwapStage::DataLossDeclared
                    | SwapStage::Catchup
                    | SwapStage::Deactivate
                    | SwapStage::Activate
                    | SwapStage::End
            ) && swap.body.unit == state.body.unit
        });
    let local = &state.body.replica;
    let report_from_primary = !dropped
        && local.up
        && matches!(
            local.state,
            NativeReplicaState::StandBy | NativeReplicaState::InBuild | NativeReplicaState::Ready
        )
        && !(state.runtime.is_none() && local.state == NativeReplicaState::StandBy)
        && (local.previous_role == NativeReplicaRole::Primary
            || local.current_role == NativeReplicaRole::Primary)
        && (reconfiguring
            || (local.current_role == NativeReplicaRole::Primary
                && local.state != NativeReplicaState::StandBy));
    let in_drop = state.pending_repair_removal().map(|m| &m.replica);
    Some(FailoverUnitInfo {
        service: state.body.service.clone(),
        unit: state.body.unit.clone(),
        intermediate,
        report_from_primary,
        replicas: ObjectArray(
            replicas
                .into_iter()
                .map(|mut description| {
                    // SF Replica::GetDescription reports InDrop as Dropped/down
                    // even while the Primary's RAP removal is outstanding.
                    if in_drop == Some(&description) {
                        description.up = false;
                    }
                    description.first_lsn = -1;
                    description.last_lsn = -1;
                    let intermediate_role = if dropped {
                        NativeReplicaRole::None
                    } else {
                        state
                            .intermediate_configuration
                            .as_ref()
                            .and_then(|configuration| {
                                configuration.replicas.0.iter().find(|replica| {
                                    replica.node == description.node
                                        && replica.id == description.id
                                        && replica.instance == description.instance
                                })
                            })
                            .map_or(NativeReplicaRole::None, |replica| replica.current_role)
                    };
                    if description.node == local.node && !dropped {
                        if local.up
                            && ((report_from_primary
                                && description.state == NativeReplicaState::StandBy)
                                || (!report_from_primary
                                    && description.state == NativeReplicaState::Ready
                                    && (description.previous_role == NativeReplicaRole::Primary
                                        || intermediate_role == NativeReplicaRole::Primary)))
                        {
                            description.state = NativeReplicaState::InBuild;
                        }
                        // Registration does not complete StatefulServiceReopen.
                        // Until RAP succeeds, FM still knows the prior instance.
                        if state.phase == Phase::Opening
                            && state.body.service.persisted
                            && local.state == NativeReplicaState::StandBy
                        {
                            description.instance = local.instance - 1;
                            description.up = false;
                        } else if state.runtime.is_none()
                            && local.up
                            && description.state == NativeReplicaState::StandBy
                        {
                            description.up = false;
                        }
                    }
                    ReplicaInfo {
                        description,
                        intermediate_role,
                    }
                })
                .collect(),
        ),
        local_deleted: false,
    })
}

impl GenerationState {
    fn reject_update(&self, number: &GenerationNumber) -> Option<GenerationUpdateOutcome> {
        if number.older_than(&self.receive) {
            Some(GenerationUpdateOutcome::IgnoredStale)
        } else if number != &self.proposed {
            Some(GenerationUpdateOutcome::Rejected(self.proposed.clone()))
        } else {
            None
        }
    }

    pub(super) fn seeded(number: GenerationNumber) -> Self {
        Self {
            proposed: number.clone(),
            receive: number.clone(),
            send: number,
            upload_pending: false,
        }
    }
}

impl View {
    pub(super) fn matches_pending_fm_upload(
        &self,
        upload: u64,
        source: &NodeInstance,
        state: &EntityState,
    ) -> bool {
        self.generations.upload_pending
            && self.lfum.get(&upload).is_some_and(|snapshot| {
                snapshot.claimed
                    && snapshot.owner == Owner::Fm
                    && snapshot.source == *source
                    && snapshot.generation == self.generations.receive
                    && snapshot.units.len() == 1
                    && snapshot.units.get(&state.body.unit.id.guid.0)
                        == configuration(Some(state)).as_ref()
            })
    }

    pub(super) fn generations_mut(&mut self, owner: Owner) -> &mut GenerationState {
        match owner {
            Owner::Fm => &mut self.generations,
            Owner::Fmm => &mut self.fmm_generations,
        }
    }
}

impl Executor {
    pub fn local_node(&self) -> &NodeInstance {
        &self.shared.local_node
    }

    pub fn fmm_source(&self) -> Option<&NodeInstance> {
        self.shared.fmm_source.as_ref()
    }

    pub fn fm_session(&self) -> FmSession {
        let view = lock(&self.shared.view);
        FmSession {
            source: self.shared.fm_authority.source(),
            generation: view.generations.receive.clone(),
        }
    }

    pub fn generation_state(&self) -> GenerationState {
        lock(&self.shared.view).generations.clone()
    }

    pub fn fmm_generation_state(&self) -> Option<GenerationState> {
        self.shared.fmm_source.as_ref()?;
        Some(lock(&self.shared.view).fmm_generations.clone())
    }

    fn admit_generation(
        &self,
        view: &View,
        source: &NodeInstance,
        header: &GenerationHeader,
        message: FmMessage,
    ) -> Result<()> {
        match header.owner() {
            Owner::Fm => self
                .shared
                .fm_authority
                .admit(source, header, message, &view.generations),
            Owner::Fmm => self
                .shared
                .fmm_source
                .as_ref()
                .ok_or(Failure::Unsupported("FMM generation negotiation is gated"))?
                .admit(source, header, message, &view.fmm_generations),
        }
    }

    /// Native common-layer request preprocessing bypasses receive-generation
    /// admission and updates proposed even before the RA is ready.
    pub fn process_generation_proposal(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<GenerationProposalReply> {
        let mut view = lock(&self.shared.view);
        self.admit_generation(&view, source, header, FmMessage::GenerationProposal)?;
        if !view.accepting {
            return Err(Failure::Closed);
        }
        view.generations_touched = true;
        let generations = view.generations_mut(header.owner());
        if generations.proposed.older_than(&header.number) {
            generations.proposed = header.number.clone();
        }
        Ok(GenerationProposalReply {
            proposed: header.number.clone(),
            current: generations.proposed.clone(),
            error: if self.shared.node_open {
                0
            } else {
                RA_NOT_READY
            },
        })
    }

    /// Serialize with entity admission. Already-running commits retain their ownership.
    pub fn process_generation_update(
        &self,
        source: &NodeInstance,
        body: &GenerationUpdate,
        header: &GenerationHeader,
    ) -> Result<GenerationUpdateOutcome> {
        let mut view = lock(&self.shared.view);
        self.admit_generation(&view, source, header, FmMessage::GenerationUpdate)?;
        if !view.accepting {
            return Err(Failure::Closed);
        }
        view.generations_touched = true;
        if !self.shared.node_open {
            return Ok(GenerationUpdateOutcome::IgnoredNotReady);
        }
        if let Some(outcome) = view
            .generations_mut(header.owner())
            .reject_update(&header.number)
        {
            return Ok(outcome);
        }
        if !header.for_fm_replica && view.entities.contains_key(&FM_SERVICE_ID) {
            if self.shared.fmm_source.is_none() {
                return Err(Failure::Unsupported(
                    "FM-service generation check requires FMM",
                ));
            }
            if source != &self.shared.local_node {
                let decision = Arc::new(OnceLock::new());
                let ticket = self.enqueue_locked(
                    FM_SERVICE_ID,
                    Kind::CheckFmReplica(FmReplicaJob {
                        source: source.clone(),
                        header: header.clone(),
                        decision: decision.clone(),
                    }),
                    to_vec(body),
                    &mut view,
                )?;
                return Ok(GenerationUpdateOutcome::CheckingFmReplica(FmReplicaCheck {
                    ticket,
                    decision,
                }));
            }
        }
        self.shared.start_lfum(&mut view, source, header)
    }
}

impl Shared {
    fn start_lfum(
        &self,
        view: &mut View,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<GenerationUpdateOutcome> {
        if view.lfum.len() >= self.settings.max_outstanding {
            return Err(Failure::Capacity);
        }
        let upload = view.lfum_sequence.checked_add(1).ok_or(Failure::Capacity)?;
        let snapshot = LfumSnapshot::new(source.clone(), header, view);
        view.lfum.insert(upload, snapshot);
        view.lfum_sequence = upload;
        let generations = view.generations_mut(header.owner());
        generations.receive = header.number.clone();
        generations.upload_pending = true;
        if !header.for_fm_replica {
            self.fm_authority.generation_updated(source, header);
        }
        Ok(GenerationUpdateOutcome::UploadRequired)
    }
}

impl Executor {
    /// Observe the newest ordinary FM inventory without claiming its upload.
    /// Read jobs wait behind admitted work, including private/uncertain commits.
    pub fn lfum_inventory(&self) -> Result<Option<LfumInventory>> {
        self.lfum_inventory_for(Owner::Fm)
    }

    pub fn lfum_inventory_for(&self, owner: Owner) -> Result<Option<LfumInventory>> {
        let mut view = lock(&self.shared.view);
        self.prepare_lfum(&mut view, owner)?;
        Ok(view
            .lfum
            .iter()
            .rfind(|(_, snapshot)| snapshot.owner == owner)
            .and_then(|(upload, snapshot)| snapshot.inventory(*upload)))
    }

    /// Transfer each completed update's inventory to one request/retry owner.
    pub fn take_lfum_inventory(&self) -> Result<Option<LfumInventory>> {
        self.take_lfum_inventory_for(Owner::Fm)
    }

    pub fn take_lfum_inventory_for(&self, owner: Owner) -> Result<Option<LfumInventory>> {
        let mut view = lock(&self.shared.view);
        self.prepare_lfum(&mut view, owner)?;
        for (upload, snapshot) in &mut view.lfum {
            if snapshot.owner == owner && !snapshot.claimed {
                if let Some(inventory) = snapshot.inventory(*upload) {
                    snapshot.claimed = true;
                    return Ok(Some(inventory));
                }
            }
        }
        Ok(None)
    }

    pub fn pending_lfum_uploads(&self) -> usize {
        lock(&self.shared.view).lfum.len()
    }

    fn prepare_lfum(&self, view: &mut View, owner: Owner) -> Result<()> {
        if !view.accepting {
            return Err(Failure::Closed);
        }
        loop {
            let next = view.lfum.iter().find_map(|(upload, snapshot)| {
                if snapshot.owner != owner {
                    return None;
                }
                snapshot
                    .entries
                    .iter()
                    .find_map(|(id, queued)| (!queued).then_some((*upload, *id)))
            });
            let Some((upload, id)) = next else {
                return Ok(());
            };
            match self.enqueue_locked(id, Kind::GetLfum { upload }, to_vec(&upload), view) {
                Ok(_) => {
                    *view
                        .lfum
                        .get_mut(&upload)
                        .unwrap()
                        .entries
                        .get_mut(&id)
                        .unwrap() = true;
                }
                Err(Failure::Capacity) => return Ok(()),
                Err(error) => return Err(error),
            }
        }
    }

    /// Native generation-state callback; tracked request owners use
    /// `complete_lfum_upload` to also retire their own upload.
    pub fn process_lfum_upload_reply(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<bool> {
        let mut view = lock(&self.shared.view);
        self.admit_generation(&view, source, header, FmMessage::LfumUploadReply)?;
        if !view.accepting {
            return Err(Failure::Closed);
        }
        Ok(Self::acknowledge_lfum(&mut view, header))
    }

    /// A correlated semantic reply ends its upload even when its generation is
    /// now stale. Other same-generation requests retain independent ownership.
    pub fn complete_lfum_upload(
        &self,
        upload: u64,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<bool> {
        let mut view = lock(&self.shared.view);
        Self::finish_lfum_upload(&mut view, upload, source, header)
    }

    /// A logical FM route needs current authority, not just retirement of a
    /// correlated request. Check the grant and publish send under the same lock.
    pub fn complete_current_fm_upload(
        &self,
        upload: u64,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<()> {
        let mut view = lock(&self.shared.view);
        if header.for_fm_replica
            || header.number != view.generations.receive
            || source != &self.shared.fm_authority.source()
        {
            return Err(Failure::Admission("LFUM reply outside current FM session"));
        }
        self.admit_generation(&view, source, header, FmMessage::LfumUploadReply)?;
        Self::finish_lfum_upload(&mut view, upload, source, header).map(drop)
    }

    fn finish_lfum_upload(
        view: &mut View,
        upload: u64,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<bool> {
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if view.lfum.get(&upload).is_none_or(|snapshot| {
            !snapshot.claimed
                || &snapshot.source != source
                || snapshot.generation != header.number
                || snapshot.owner != header.owner()
        }) {
            return Err(Failure::Admission(
                "LFUM reply requires its original owner, source, generation and completed upload",
            ));
        }
        let advanced = Self::acknowledge_lfum(view, header);
        view.lfum.remove(&upload);
        Ok(advanced)
    }

    fn acknowledge_lfum(view: &mut View, header: &GenerationHeader) -> bool {
        let generations = view.generations_mut(header.owner());
        if header.number != generations.receive {
            return false;
        }
        generations.send = header.number.clone();
        generations.upload_pending = false;
        true
    }
}
