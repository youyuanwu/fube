use super::*;
use crate::protocol::{NativeReplicaRole, NativeReplicaState};
use fubst::serde::ObjectArray;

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
    /// Update accepted; its owned per-entity snapshot must complete before upload.
    UploadRequired,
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

fn configuration(state: Option<&EntityState>) -> Option<FailoverUnitInfo> {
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
    let reconfiguring = state.reconfiguration.as_ref().is_some_and(|configuration| {
        matches!(
            configuration.stage,
            ConfigurationStage::Catchup
                | ConfigurationStage::Deactivate
                | ConfigurationStage::Activate
                | ConfigurationStage::End
        ) && configuration.request.unit == state.body.unit
    }) || state.swap.as_ref().is_some_and(|swap| {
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
    Some(FailoverUnitInfo {
        service: state.body.service.clone(),
        unit: state.body.unit.clone(),
        intermediate,
        report_from_primary,
        replicas: ObjectArray(
            replicas
                .into_iter()
                .map(|mut description| {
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
                        if state.runtime.is_none()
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
    pub(super) fn generations_mut(&mut self, owner: Owner) -> &mut GenerationState {
        match owner {
            Owner::Fm => &mut self.generations,
            Owner::Fmm => &mut self.fmm_generations,
        }
    }
}

impl Executor {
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
        _body: &GenerationUpdate,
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
        let generations = view.generations_mut(header.owner());
        if header.number.older_than(&generations.receive) {
            return Ok(GenerationUpdateOutcome::IgnoredStale);
        }
        if header.number != generations.proposed {
            return Ok(GenerationUpdateOutcome::Rejected(
                generations.proposed.clone(),
            ));
        }
        // The dual-owner profile can skip the FM-service epoch job for a local FM.
        if !header.for_fm_replica
            && (self.shared.fmm_source.is_none() || source != &self.shared.local_node)
            && view.entities.contains_key(&FM_SERVICE_ID)
        {
            return Err(Failure::Unsupported(
                "generation update requires FM-service epoch handling",
            ));
        }
        if view.lfum.len() >= self.shared.settings.max_outstanding {
            return Err(Failure::Capacity);
        }
        let upload = view.lfum_sequence.checked_add(1).ok_or(Failure::Capacity)?;
        let snapshot = LfumSnapshot::new(source.clone(), header, &view);
        view.lfum.insert(upload, snapshot);
        view.lfum_sequence = upload;
        let generations = view.generations_mut(header.owner());
        generations.receive = header.number.clone();
        generations.upload_pending = true;
        if !header.for_fm_replica {
            self.shared.fm_authority.generation_updated(source, header);
        }
        Ok(GenerationUpdateOutcome::UploadRequired)
    }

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
        let advanced = Self::acknowledge_lfum(&mut view, header);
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
