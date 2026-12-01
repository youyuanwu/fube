use super::*;
use crate::protocol::{NativeReplicaRole, NativeReplicaState};
use fubst::serde::ObjectArray;

/// Exact logical FM authority, not a transport capability or authentication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FmSession {
    pub source: NodeInstance,
    pub generation: GenerationNumber,
}

/// Session-only ordinary-FM generations; these do not restore runtime authority.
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
    pub generation: GenerationNumber,
    pub units: ObjectArray<Vec<FailoverUnitInfo>>,
    pub any_replica_found: bool,
}

pub(super) struct LfumSnapshot {
    generation: GenerationNumber,
    entries: BTreeMap<EntityId, bool>,
    remaining: usize,
    units: BTreeMap<EntityId, FailoverUnitInfo>,
    claimed: bool,
}

impl LfumSnapshot {
    fn new(generation: GenerationNumber, entries: impl Iterator<Item = EntityId>) -> Self {
        let entries: BTreeMap<_, _> = entries.map(|id| (id, false)).collect();
        Self {
            generation,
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
            generation: self.generation.clone(),
            units: ObjectArray(self.units.values().cloned().collect()),
            any_replica_found: !self.entries.is_empty(),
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
                | SwapStage::GetLsn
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

impl Executor {
    pub fn fm_session(&self) -> FmSession {
        let view = lock(&self.shared.view);
        FmSession {
            source: view.fm_source.clone(),
            generation: view.generations.receive.clone(),
        }
    }

    /// Trusted owner authorization, never inferred from a remote message.
    ///
    /// The caller must first authorize the exact successor through its own
    /// authority boundary. This grants only native generation negotiation;
    /// GenerationUpdate atomically switches source/receive admission without
    /// cancelling already-running entity commits. The caller must validate fresh
    /// LFUM and any required native outcomes before resuming configuration effects.
    pub fn authorize_fm_successor(&self, expected: &FmSession, successor: FmSession) -> Result<()> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if expected.source != view.fm_source || expected.generation != view.generations.receive {
            return Err(Failure::Admission(
                "FM successor requires the exact predecessor",
            ));
        }
        if let Some(authorized) = &view.fm_successor {
            return if authorized == &successor {
                Ok(())
            } else {
                Err(Failure::Admission(
                    "a different FM successor is already authorized",
                ))
            };
        }
        if expected.source.id == [0; 16]
            || expected.source.instance == 0
            || expected.generation.owner != expected.source.id
            || successor.source.id != expected.source.id
            || successor.source.instance <= expected.source.instance
            || successor.generation.owner != expected.source.id
            || successor.generation.generation <= 0
            || !view.generations.proposed.older_than(&successor.generation)
            || !view.generations.receive.older_than(&successor.generation)
        {
            return Err(Failure::Admission(
                "FM successor must advance the configured incarnation and generation",
            ));
        }
        if !self.shared.node_open || view.generations.upload_pending || !view.lfum.is_empty() {
            return Err(Failure::Unsupported(
                "FM successor requires an open Node with previous LFUM uploads completed",
            ));
        }
        view.generations_touched = true;
        view.fm_successor = Some(successor);
        Ok(())
    }

    pub fn generation_state(&self) -> GenerationState {
        lock(&self.shared.view).generations.clone()
    }

    fn admit_generation(
        view: &View,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<()> {
        if source != &view.fm_source {
            return Err(Failure::Admission("configured FM session mismatch"));
        }
        if header.for_fm_replica {
            return Err(Failure::Unsupported("FMM generation negotiation is gated"));
        }
        Ok(())
    }

    fn admit_generation_negotiation(
        view: &View,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<()> {
        if let Some(successor) = &view.fm_successor {
            if source != &successor.source || header.number != successor.generation {
                return Err(Failure::Admission(
                    "generation negotiation requires the exact authorized FM successor",
                ));
            }
            if header.for_fm_replica {
                return Err(Failure::Unsupported("FMM generation negotiation is gated"));
            }
            Ok(())
        } else {
            Self::admit_generation(view, source, header)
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
        Self::admit_generation_negotiation(&view, source, header)?;
        if !view.accepting {
            return Err(Failure::Closed);
        }
        view.generations_touched = true;
        if view.generations.proposed.older_than(&header.number) {
            view.generations.proposed = header.number.clone();
        }
        Ok(GenerationProposalReply {
            proposed: header.number.clone(),
            current: view.generations.proposed.clone(),
            error: if self.shared.node_open {
                0
            } else {
                RA_NOT_READY
            },
        })
    }

    /// Native application-FT path only. The same lock gates entity admission;
    /// already-running entity commits retain their original ownership.
    pub fn process_generation_update(
        &self,
        source: &NodeInstance,
        _body: &GenerationUpdate,
        header: &GenerationHeader,
    ) -> Result<GenerationUpdateOutcome> {
        let mut view = lock(&self.shared.view);
        Self::admit_generation_negotiation(&view, source, header)?;
        if !view.accepting {
            return Err(Failure::Closed);
        }
        view.generations_touched = true;
        if !self.shared.node_open {
            return Ok(GenerationUpdateOutcome::IgnoredNotReady);
        }
        if header.number.older_than(&view.generations.receive) {
            return Ok(GenerationUpdateOutcome::IgnoredStale);
        }
        if header.number != view.generations.proposed {
            return Ok(GenerationUpdateOutcome::Rejected(
                view.generations.proposed.clone(),
            ));
        }
        // Constants::FMServiceGuid: 00000000-0000-0000-0000-000000000001.
        // Its epoch/ForceAbort branch requires the stage-7 FM-service owner.
        let mut fm_service = [0; 16];
        fm_service[15] = 1;
        if view.entities.contains_key(&fm_service) {
            return Err(Failure::Unsupported(
                "local FM-service generation update requires FMM support",
            ));
        }
        if view.lfum.len() >= self.shared.settings.max_outstanding {
            return Err(Failure::Capacity);
        }
        let upload = view.lfum_sequence.checked_add(1).ok_or(Failure::Capacity)?;
        let snapshot = LfumSnapshot::new(header.number.clone(), view.entities.keys().copied());
        view.lfum.insert(upload, snapshot);
        view.lfum_sequence = upload;
        view.generations.receive = header.number.clone();
        view.generations.upload_pending = true;
        if let Some(successor) = view.fm_successor.take() {
            view.fm_source = successor.source;
        }
        Ok(GenerationUpdateOutcome::UploadRequired)
    }

    /// Observe the newest update's inventory without claiming its upload.
    /// Read jobs wait behind admitted work, including private/uncertain commits.
    pub fn lfum_inventory(&self) -> Result<Option<LfumInventory>> {
        let mut view = lock(&self.shared.view);
        self.prepare_lfum(&mut view)?;
        Ok(view
            .lfum
            .last_key_value()
            .and_then(|(upload, snapshot)| snapshot.inventory(*upload)))
    }

    /// Transfer each completed update's inventory to one request/retry owner.
    pub fn take_lfum_inventory(&self) -> Result<Option<LfumInventory>> {
        let mut view = lock(&self.shared.view);
        self.prepare_lfum(&mut view)?;
        for (upload, snapshot) in &mut view.lfum {
            if !snapshot.claimed {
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

    fn prepare_lfum(&self, view: &mut View) -> Result<()> {
        if !view.accepting {
            return Err(Failure::Closed);
        }
        loop {
            let next = view.lfum.iter().find_map(|(upload, snapshot)| {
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
        Self::admit_generation(&view, source, header)?;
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
        Self::admit_generation(&view, source, header)?;
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if view
            .lfum
            .get(&upload)
            .is_none_or(|snapshot| !snapshot.claimed)
        {
            return Err(Failure::Admission(
                "LFUM reply requires an owned completed upload",
            ));
        }
        let advanced = Self::acknowledge_lfum(&mut view, header);
        view.lfum.remove(&upload);
        Ok(advanced)
    }

    fn acknowledge_lfum(view: &mut View, header: &GenerationHeader) -> bool {
        if header.number != view.generations.receive {
            return false;
        }
        view.generations.send = header.number.clone();
        view.generations.upload_pending = false;
        true
    }
}
