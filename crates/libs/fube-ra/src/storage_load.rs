//! LocalStorageInitializer and UpdateStateOnLFUMLoad for Fube's local
//! aggregate, not a native database importer or a live executor restart.
use super::*;
use fubst::serde::{from_slice_with_budget, Inline, ObjectArray};

#[path = "restart.rs"]
mod restart;
use restart::SingletonRecovery;

enum Predecessor<'a> {
    Retired(&'a Record),
    CrashedPrimary(&'a AddInstance),
    Reserved(&'a Record, u64),
    InterruptedSecondary {
        original: &'a Record,
        changed: Option<(&'a Record, NativeReplicaState)>,
        observed: &'a mut Replica,
    },
    Interrupted(&'a SingletonRecovery),
}

pub(super) enum Fixed {
    Closed { deleted: bool },
    Open(StandbyLoad),
    Member(Box<Membership>),
    Quorum(Box<QuorumMembership>),
}

const REBUILD_FORMAT: u32 = 3;
const BUILD_FORMAT: u32 = 4;
const MEMBERSHIP_FORMAT: u32 = 5;
const UNCONFIRMED_PEER_FORMAT: u32 = 6;
const QUORUM_FORMAT: u32 = 7;
const QUORUM_ADMISSION_FORMAT: u32 = 8;
const QUORUM_SURVIVORS_FORMAT: u32 = 9;

#[derive(Serialize, Deserialize)]
struct MembershipRecord<T, M = Membership> {
    base: Inline<Stored<T>>,
    membership: M,
}

#[derive(Serialize, Deserialize)]
struct UnconfirmedPeerRecord<T> {
    base: Inline<Stored<T>>,
    membership: Membership,
    peer_history: ReplicaDeactivationInfo,
}

#[derive(Serialize)]
struct QuorumAdmissionRecord<'a> {
    base: Inline<Stored<&'a AddInstance>>,
    remotes: ObjectArray<Vec<Replica>>,
    intermediate: Epoch,
    history: ReplicaDeactivationInfo,
}

fn encode_quorum(
    body: &AddInstance,
    phase: Phase,
    membership: &QuorumMembership,
) -> Result<Vec<u8>> {
    membership.validate(body, phase)?;
    let mut base = stored(body, phase, None, false);
    base.format = if membership.remotes.0.len() == 1 {
        QUORUM_SURVIVORS_FORMAT
    } else {
        QUORUM_FORMAT
    };
    to_vec(&MembershipRecord {
        base: Inline(base),
        membership,
    })
    .map_err(|_| Failure::Capacity)
}

pub(super) fn encode_membership(
    body: &AddInstance,
    phase: Phase,
    membership: &Membership,
) -> Result<Vec<u8>> {
    membership.validate(body)?;
    let mut base = stored(body, phase, None, false);
    if let Some(peer_history) = &membership.unconfirmed_peer {
        base.format = UNCONFIRMED_PEER_FORMAT;
        return to_vec(&UnconfirmedPeerRecord {
            base: Inline(base),
            membership: membership.clone(),
            peer_history: peer_history.clone(),
        })
        .map_err(|_| Failure::Capacity);
    }
    base.format = MEMBERSHIP_FORMAT;
    to_vec(&MembershipRecord {
        base: Inline(base),
        membership: membership.clone(),
    })
    .map_err(|_| Failure::Capacity)
}

#[derive(Serialize, Deserialize)]
struct RebuildRecord<T> {
    base: Inline<Stored<T>>,
    history: ReplicaDeactivationInfo,
}

#[derive(Serialize, Deserialize)]
struct BuildRecord<T> {
    base: Inline<Stored<T>>,
    history: ReplicaDeactivationInfo,
    idles: ObjectArray<Vec<Replica>>,
}

fn build_record(
    mut base: Stored<&AddInstance>,
    history: &ReplicaDeactivationInfo,
    idle: Option<&Replica>,
) -> Result<Vec<u8>> {
    base.format = BUILD_FORMAT;
    to_vec(&BuildRecord {
        base: Inline(base),
        history: history.clone(),
        idles: ObjectArray(idle.into_iter().cloned().collect()),
    })
    .map_err(|_| Failure::Capacity)
}

pub(super) fn encode_build(
    body: &AddInstance,
    phase: Phase,
    history: &ReplicaDeactivationInfo,
    idle: Option<&Replica>,
) -> Result<Vec<u8>> {
    build_record(stored(body, phase, None, false), history, idle)
}

fn stored(
    body: &AddInstance,
    phase: Phase,
    mode: Option<CloseMode>,
    deleted: bool,
) -> Stored<&AddInstance> {
    Stored {
        format: ENTITY_FORMAT,
        body,
        phase: phase as i64,
        open_token: 0,
        deleted,
        cleanup_pending: phase == Phase::Closed && deleted,
        close_mode: mode.map_or(0, |mode| mode as i64),
        close_token: 0,
        fm_stage: FmStage::None as i64,
    }
}

fn rebuild_record(
    mut base: Stored<&AddInstance>,
    history: ReplicaDeactivationInfo,
) -> Result<Vec<u8>> {
    base.format = REBUILD_FORMAT;
    to_vec(&RebuildRecord {
        base: Inline(base),
        history,
    })
    .map_err(|_| Failure::Capacity)
}

pub(super) fn encode_rebuild(
    body: &AddInstance,
    phase: Phase,
    history: &ReplicaDeactivationInfo,
) -> Result<Vec<u8>> {
    rebuild_record(stored(body, phase, None, false), history.clone())
}

pub(in crate::entity) fn encode_live_members(state: &EntityState) -> Result<Vec<u8>> {
    let mut body = state.body.as_ref();
    let mut phase = state.phase;
    let down;
    if state.phase == Phase::Closed {
        return encode(body, state.phase, None, state.local_deleted);
    }
    if state.phase == Phase::Closing {
        // An interrupted ordinary Close is not InDrop. Preserve the prior
        // history and recover Down, without restoring a remote Idle session.
        if !matches!(
            state.close_mode,
            Some(CloseMode::Close | CloseMode::DeactivateNode)
        ) {
            return encode(body, state.phase, state.close_mode, state.local_deleted);
        }
        down = AddInstance {
            replica: lifecycle::standby_replica(state),
            ..body.clone()
        };
        body = &down;
        phase = Phase::Ready;
    }
    if body.unit.target == 3 {
        let remotes = ObjectArray(
            state
                .configuration
                .iter()
                .flat_map(|c| &c.replicas.0)
                .filter(|r| r.node != body.replica.node)
                .cloned()
                .collect(),
        );
        let history = match state.primary_deactivation {
            Some((epoch, catchup_lsn)) => ReplicaDeactivationInfo { epoch, catchup_lsn },
            None => local_history(state)?,
        };
        if state.persisted_membership().is_some() && body.unit.previous == Epoch::default() {
            return encode_quorum(body, phase, &QuorumMembership { remotes, history });
        }
        // Neither a copied Idle nor a pending Activate is stable membership.
        let mut base = stored(body, phase, None, false);
        base.format = QUORUM_ADMISSION_FORMAT;
        return to_vec(&QuorumAdmissionRecord {
            base: Inline(base),
            remotes,
            intermediate: state
                .intermediate_configuration
                .as_ref()
                .map_or(Epoch::default(), |ic| ic.unit.current),
            history,
        })
        .map_err(|_| Failure::Capacity);
    }
    if state.persisted_membership().is_some() {
        return encode_membership(body, phase, &live_membership(state)?);
    }
    if let Some(origin) = &state.peer_creation {
        return encode_rebuild(body, phase, &origin.deactivation);
    }
    let (epoch, catchup_lsn) = state
        .primary_deactivation
        .ok_or(Failure::Admission("missing persisted Primary history"))?;
    let idle = match state.remote_idles.as_slice() {
        [] => None,
        [remote] if remote.creation_failed() => None,
        [remote] => {
            let mut replica = remote
                .reply
                .as_ref()
                .map_or(&remote.body.replica.0.replica, |r| &r.replica)
                .clone();
            if remote.ready {
                replica.state = NativeReplicaState::Ready;
            }
            Some(replica)
        }
        _ => return Err(Failure::Capacity),
    };
    encode_build(
        body,
        phase,
        &ReplicaDeactivationInfo { epoch, catchup_lsn },
        idle.as_ref(),
    )
}

fn local_history(state: &EntityState) -> Result<ReplicaDeactivationInfo> {
    if let Some(origin) = &state.peer_creation {
        return Ok(origin.deactivation.clone());
    }
    let (epoch, catchup_lsn) = state
        .primary_deactivation
        .ok_or(Failure::Admission("missing persisted Primary history"))?;
    Ok(ReplicaDeactivationInfo { epoch, catchup_lsn })
}

pub(super) fn live_membership(state: &EntityState) -> Result<Membership> {
    let remote = state
        .persisted_membership()
        .filter(|c| c.unit.target == 2)
        .and_then(|c| {
            c.replicas
                .0
                .iter()
                .find(|r| r.node != state.body.replica.node)
        })
        .ok_or(Failure::Admission("missing persisted peer"))?;
    Ok(Membership {
        remote: remote.clone(),
        intermediate: state
            .intermediate_configuration
            .as_ref()
            .map_or(Epoch::default(), |ic| ic.unit.current),
        history: local_history(state)?,
        unconfirmed_peer: state.unconfirmed_peer_history.clone(),
    })
}

fn store_error(error: store::Error) -> Failure {
    if error.kind == store::ErrorKind::Unknown {
        Failure::Unknown
    } else {
        Failure::Store(error)
    }
}

async fn execute(store: &dyn KeyValueStore, request: Request) -> Result<Arc<Output>> {
    store
        .submit(request)
        .map_err(store_error)?
        .wait()
        .await
        .map_err(store_error)
}

async fn write(store: &dyn KeyValueStore, request: Request) -> Result<()> {
    if *execute(store, request).await? != Output::Written {
        return Err(Failure::Unknown);
    }
    Ok(())
}

pub(super) fn encode(
    body: &AddInstance,
    phase: Phase,
    mode: Option<CloseMode>,
    deleted: bool,
) -> Result<Vec<u8>> {
    let base = stored(body, phase, mode, deleted);
    if phase == Phase::Closing && body.service.persisted && body.unit.target == 2 {
        // A committed InDrop can only resume disposal, never rebuild.
        if body.replica.current_role == NativeReplicaRole::Primary {
            return build_record(base, &ReplicaDeactivationInfo::default(), None);
        }
        return rebuild_record(base, ReplicaDeactivationInfo::default());
    }
    to_vec(&base).map_err(|_| Failure::Capacity)
}

fn fixup(
    record: &Record,
    local: &NodeInstance,
    previous: u64,
    budget: &mut usize,
    observed: Option<&Predecessor<'_>>,
) -> Result<(AddInstance, Fixed)> {
    #[derive(Deserialize)]
    struct Header {
        format: u32,
    }
    let invalid = |error| match error {
        fubst::Error::ResourceLimit(_) => Failure::Capacity,
        _ => Failure::Admission("invalid stored FT"),
    };
    let mut charge = |bytes| {
        *budget = budget
            .checked_sub(bytes)
            .ok_or(fubst::Error::ResourceLimit("LFUM load"))?;
        Ok(())
    };
    let header: Header = from_slice_with_budget(&record.value, &mut charge).map_err(invalid)?;
    // The native wire decoder tolerates missing trailing fields. Local records
    // must instead have the complete, canonical representation for this format.
    let mut membership = None;
    let mut quorum = None;
    let (saved, history, canonical) = match header.format {
        ENTITY_FORMAT => {
            let saved: Stored<AddInstance> =
                from_slice_with_budget(&record.value, &mut charge).map_err(invalid)?;
            let canonical = to_vec(&saved);
            (saved, None, canonical)
        }
        REBUILD_FORMAT => {
            let decoded: RebuildRecord<AddInstance> =
                from_slice_with_budget(&record.value, &mut charge).map_err(invalid)?;
            if decoded.base.0.body.replica.current_role == NativeReplicaRole::Primary {
                return Err(Failure::Admission("Primary in destination record"));
            }
            let canonical = to_vec(&decoded);
            (decoded.base.0, Some(decoded.history), canonical)
        }
        BUILD_FORMAT => {
            let decoded: BuildRecord<AddInstance> =
                from_slice_with_budget(&record.value, &mut charge).map_err(invalid)?;
            let base = &decoded.base.0;
            if base.body.replica.current_role != NativeReplicaRole::Primary
                || decoded.idles.0.len() > 1
                || decoded.idles.0.iter().any(|idle| {
                    base.phase != Phase::Ready as i64
                        || base.body.replica.state != NativeReplicaState::Ready
                        || !base.body.replica.up
                        || base.body.replica.previous_role != NativeReplicaRole::None
                        || !build::valid_idle(&base.body, idle)
                        || (idle.state != NativeReplicaState::InBuild
                            && idle.replication_endpoint.is_empty())
                })
            {
                return Err(Failure::Admission("invalid persisted Primary or Idle"));
            }
            // UpdateStateOnLocalReplicaDown clears remote Idles. Never
            // recreate a RAP session or a reply from a prior Node's row.
            let canonical = to_vec(&decoded);
            (decoded.base.0, Some(decoded.history), canonical)
        }
        MEMBERSHIP_FORMAT => {
            let decoded: MembershipRecord<AddInstance> =
                from_slice_with_budget(&record.value, &mut charge).map_err(invalid)?;
            let canonical = to_vec(&decoded);
            decoded.membership.validate(&decoded.base.0.body)?;
            membership = Some(Box::new(decoded.membership));
            (decoded.base.0, None, canonical)
        }
        UNCONFIRMED_PEER_FORMAT => {
            let mut decoded: UnconfirmedPeerRecord<AddInstance> =
                from_slice_with_budget(&record.value, &mut charge).map_err(invalid)?;
            let canonical = to_vec(&decoded);
            decoded.membership.unconfirmed_peer = Some(decoded.peer_history);
            decoded.membership.validate(&decoded.base.0.body)?;
            membership = Some(Box::new(decoded.membership));
            (decoded.base.0, None, canonical)
        }
        QUORUM_FORMAT | QUORUM_SURVIVORS_FORMAT => {
            let decoded: MembershipRecord<AddInstance, QuorumMembership> =
                from_slice_with_budget(&record.value, &mut charge).map_err(invalid)?;
            let expected = if header.format == QUORUM_FORMAT { 2 } else { 1 };
            if decoded.membership.remotes.0.len() != expected {
                return Err(Failure::Admission("wrong persisted quorum member count"));
            }
            let canonical = to_vec(&decoded);
            quorum = Some(Box::new(decoded.membership));
            (decoded.base.0, None, canonical)
        }
        QUORUM_ADMISSION_FORMAT => {
            return Err(Failure::Unsupported("interrupted persisted 3/2 transition"));
        }
        _ => return Err(Failure::Unsupported("unsupported stored FT format")),
    };
    if canonical.map_err(|_| Failure::Capacity)? != record.value {
        return Err(Failure::Admission("noncanonical stored FT"));
    }
    // Compare before LFUM load rewrites the incarnation, roles and endpoints.
    let matches = match observed {
        Some(Predecessor::CrashedPrimary(ready)) => {
            saved.format == ENTITY_FORMAT
                && saved.phase == Phase::Ready as i64
                && saved.body == **ready
        }
        Some(Predecessor::Interrupted(recovery)) => recovery.matches(&saved),
        _ => true,
    };
    if !matches {
        return Err(Failure::Admission("persisted predecessor mismatch"));
    }
    let mut body = saved.body;
    let id = body.unit.id.guid.0;
    let replica = &body.replica;
    if record.key != entity_key(id)
        || body.unit.id != body.unit.consistency.id
        || replica.node.id != local.id
        || replica.node.instance == 0
        || replica.node.instance > previous
        || replica.id < 0
        || replica.instance < 0
    {
        return Err(Failure::Admission(
            "invalid stored FT identity or stale node incarnation",
        ));
    }
    if id == FM_SERVICE_ID
        || body.service.group
        || (body.service.persisted && !body.service.stateful)
    {
        return Err(Failure::Unsupported("unsupported stored service"));
    }
    let phase = [Phase::Opening, Phase::Ready, Phase::Closing, Phase::Closed]
        .into_iter()
        .find(|phase| *phase as i64 == saved.phase)
        .ok_or(Failure::Admission("unknown stored FT phase"))?;
    if !replica.current_role.is_known()
        || !replica.previous_role.is_known()
        || replica.current_role == NativeReplicaRole::Unknown
        || replica.previous_role == NativeReplicaRole::Unknown
        || !replica.state.is_known()
        || body.unit.current.configuration < 0
        || body.unit.current.data_loss < 0
        || !(0..=2).contains(&saved.fm_stage)
        || saved.cleanup_pending != (phase == Phase::Closed && saved.deleted)
        || ((saved.deleted || phase != Phase::Closed) && saved.fm_stage != 0)
    {
        return Err(Failure::Admission("invalid stored FT state"));
    }
    let mode = if saved.close_mode == 0 {
        None
    } else {
        Some(CloseMode::from_code(saved.close_mode)?)
    };
    let valid = match phase {
        Phase::Opening | Phase::Ready => {
            mode.is_none()
                && !saved.deleted
                && saved.close_token == 0
                && replica.state != NativeReplicaState::Dropped
                && (replica.up
                    || (body.service.persisted && replica.state == NativeReplicaState::StandBy))
        }
        Phase::Closing => {
            mode.is_some()
                && replica.state == NativeReplicaState::Dropped
                && (!matches!(mode, Some(CloseMode::Delete | CloseMode::ForceDelete))
                    || saved.deleted)
        }
        Phase::Closed => {
            mode.is_none() && !replica.up && replica.state == NativeReplicaState::Dropped
        }
    };
    if !valid {
        return Err(Failure::Admission("inconsistent stored lifecycle"));
    }
    if let Some(quorum) = &quorum {
        if saved.open_token != 0 {
            return Err(Failure::Admission("invalid persisted quorum runtime state"));
        }
        quorum.validate(&body, phase)?;
    } else if saved.format != ENTITY_FORMAT
        && (!body.service.persisted
            || body.service.target != 2
            || phase == Phase::Closed
            || (phase == Phase::Closing && history != Some(ReplicaDeactivationInfo::default()))
            || saved.open_token != 0
            || saved.close_token != 0)
    {
        return Err(Failure::Admission("invalid persisted rebuild record"));
    }
    let replica = &mut body.replica;
    if phase != Phase::Closed {
        // FixupServiceDescriptionOnLfumLoad selects the higher instance.
        if body.service.version.instance > replica.version.instance {
            replica.version = body.service.version.clone();
        } else if replica.version.instance > body.service.version.instance {
            body.service.version = replica.version.clone();
        }
    }
    replica.node = local.clone();
    if phase == Phase::Closed || !body.service.persisted {
        *replica = lifecycle::dropped_replica(replica);
        return Ok((
            body,
            Fixed::Closed {
                deleted: saved.deleted,
            },
        ));
    }
    // InDrop discards the configured vector. An ordinary format-2 row
    // without that vector can never reopen a 3/2 replica.
    let quorum_drop = saved.format == ENTITY_FORMAT
        && phase == Phase::Closing
        && membership::quorum_profile(&body)
        && matches!(
            mode,
            Some(
                CloseMode::Drop | CloseMode::ForceDelete | CloseMode::Abort | CloseMode::ForceAbort
            )
        );
    let (target, minimum) = match saved.format {
        QUORUM_FORMAT | QUORUM_SURVIVORS_FORMAT => (3, 2),
        ENTITY_FORMAT if quorum_drop => (3, 2),
        ENTITY_FORMAT => (1, 1),
        _ => (2, 1),
    };
    if body.unit.target != target
        || body.service.target != target
        || body.unit.minimum != minimum
        || body.service.partitions != 1
        || body.unit.consistency.kind != NativePartitionKind::Singleton
    {
        return Err(Failure::Unsupported(
            "unsupported persisted inventory profile",
        ));
    }
    let replica = &mut body.replica;
    replica.up = false;
    // A singleton interrupted during P/P promotion has no remote PC members.
    // Keep the epoch fence, not the unfinished role transition.
    if membership.is_none()
        && replica.previous_role == NativeReplicaRole::Primary
        && replica.current_role == NativeReplicaRole::Primary
        && body.unit.previous.data_loss == body.unit.current.data_loss
        && body.unit.previous.configuration.checked_add(0x1_0000_0001)
            == Some(body.unit.current.configuration)
    {
        replica.previous_role = NativeReplicaRole::None;
    }
    replica.first_lsn = -1;
    replica.last_lsn = -1;
    replica.service_endpoint.clear();
    replica.replication_endpoint.clear();
    if let Some(mut quorum) = quorum {
        quorum.clear_remote_runtime();
        replica.state = NativeReplicaState::StandBy;
        return Ok((body, Fixed::Quorum(quorum)));
    }
    if let Some(mut member) = membership {
        if matches!(observed, Some(Predecessor::InterruptedSecondary { .. }))
            && replica.current_role == NativeReplicaRole::Idle
        {
            // S/I with PC == CC is a temporary build role, not a new
            // configuration. Reopen the original voter without a vote.
            body.unit.previous = Epoch::default();
            replica.previous_role = NativeReplicaRole::None;
            replica.current_role = NativeReplicaRole::Secondary;
            member.remote.previous_role = NativeReplicaRole::None;
        }
        member.clear_remote_runtime();
        replica.state = NativeReplicaState::StandBy;
        return Ok((body, Fixed::Member(member)));
    }
    let load = match mode {
        Some(
            CloseMode::Drop
            | CloseMode::Delete
            | CloseMode::ForceDelete
            | CloseMode::ForceAbort
            | CloseMode::Abort
            | CloseMode::Obliterate
            | CloseMode::Deactivate,
        ) => StandbyLoad::InDrop {
            local_deleted: saved.deleted,
        },
        _ if saved.deleted => {
            return Err(Failure::Admission("deleted persisted FT outside InDrop"))
        }
        _ => {
            replica.state = NativeReplicaState::StandBy;
            if saved.format == BUILD_FORMAT {
                let history = history.expect("build history");
                StandbyLoad::BuildPrimary {
                    epoch: history.epoch,
                    catchup_lsn: history.catchup_lsn,
                }
            } else if let Some(history) = history {
                StandbyLoad::Rebuild {
                    epoch: history.epoch,
                    catchup_lsn: history.catchup_lsn,
                }
            } else {
                StandbyLoad::StandBy
            }
        }
    };
    Ok((body, Fixed::Open(load)))
}

impl StandbyDiscovery {
    /// The incarnation to use for this model's NodeUp and initial reports.
    pub fn local_node(&self) -> &NodeInstance {
        &self.local
    }

    /// Load an exclusively owned, already identity-checked store for a fresh
    /// incarnation. The caller fences the old owners and serializes startup.
    /// No registration is exposed until every fixup has committed. On error
    /// or cancellation drain the store; a partial load needs a newer incarnation.
    pub async fn load(
        local: &NodeInstance,
        owner: FmSession,
        node: NodeDescription,
        store: &mut store::Store,
        settings: Settings,
    ) -> Result<Self> {
        Self::load_inventory(local, owner, node, store, settings, None, None).await
    }

    async fn load_inventory(
        local: &NodeInstance,
        owner: FmSession,
        node: NodeDescription,
        store: &mut store::Store,
        settings: Settings,
        now_ticks: Option<u64>,
        mut expected: Option<Predecessor<'_>>,
    ) -> Result<Self> {
        settings.validate()?;
        let stats = store.stats();
        if !store.is_exclusive()
            || stats.lifecycle != store::Lifecycle::Open
            || stats.outstanding != 0
        {
            return Err(Failure::Admission(
                "LFUM load requires an exclusive, quiescent open store",
            ));
        }
        let interrupted = matches!(
            expected,
            Some(Predecessor::Interrupted(_) | Predecessor::InterruptedSecondary { .. })
        );
        let (local, previous, reservation) =
            restart::prepare(store, local, &owner, now_ticks, interrupted).await?;
        let snapshot = execute(store, Request::Enumerate(ENTITY_RECORD_TYPE.into())).await?;
        let Output::Snapshot(records) = &*snapshot else {
            return Err(Failure::Admission("expected LFUM snapshot"));
        };
        if let Some(check) = &mut expected {
            let [record] = records.as_slice() else {
                return Err(Failure::Admission("persisted predecessor mismatch"));
            };
            let matches = match check {
                Predecessor::Retired(row) => record == *row,
                Predecessor::Reserved(row, instance) => previous == *instance && record == *row,
                Predecessor::InterruptedSecondary {
                    original,
                    changed,
                    observed,
                } => {
                    // Keep the pre-fixup evidence, not the reopened StandBy state.
                    if previous != observed.node.instance {
                        false
                    } else if let Some((_, state)) = changed.filter(|(row, _)| *row == record) {
                        observed.state = state;
                        true
                    } else {
                        record == *original
                    }
                }
                Predecessor::CrashedPrimary(ready) => previous == ready.replica.node.instance,
                Predecessor::Interrupted(recovery) => {
                    previous == recovery.observed.replica.node.instance
                }
            };
            if !matches {
                return Err(Failure::Admission("persisted predecessor mismatch"));
            }
        }
        if records.len() > settings.max_entities {
            return Err(Failure::Capacity);
        }
        let mut bytes = settings.max_queued_bytes;
        let mut budget = settings.max_queued_bytes;
        let mut inventory = Vec::with_capacity(records.len());
        let mut seen = BTreeSet::new();
        let mut updates = Vec::with_capacity(records.len());
        for record in records {
            if record.value.len() > settings.max_command_bytes {
                return Err(Failure::Capacity);
            }
            let overhead = SUBMISSION_OVERHEAD + record.key.id.len() + record.key.record_type.len();
            bytes = bytes
                .checked_sub(overhead + record.value.len())
                .ok_or(Failure::Capacity)?;
            let (body, load) = fixup(record, &local, previous, &mut budget, expected.as_ref())?;
            let id = body.unit.id.guid.0;
            if !seen.insert(id) {
                return Err(Failure::Admission("duplicate stored FT"));
            }
            let value = match load {
                Fixed::Member(ref member) => encode_membership(&body, Phase::Ready, member)?,
                Fixed::Quorum(ref quorum) => encode_quorum(&body, Phase::Ready, quorum)?,
                Fixed::Closed { deleted } => encode(&body, Phase::Closed, None, deleted)?,
                Fixed::Open(StandbyLoad::StandBy) => encode(&body, Phase::Ready, None, false)?,
                Fixed::Open(StandbyLoad::BuildPrimary { epoch, catchup_lsn }) => encode_build(
                    &body,
                    Phase::Ready,
                    &ReplicaDeactivationInfo { epoch, catchup_lsn },
                    None,
                )?,
                Fixed::Open(StandbyLoad::Rebuild { epoch, catchup_lsn }) => encode_rebuild(
                    &body,
                    Phase::Ready,
                    &ReplicaDeactivationInfo { epoch, catchup_lsn },
                )?,
                Fixed::Open(StandbyLoad::InDrop {
                    local_deleted: deleted,
                }) => encode(
                    &body,
                    Phase::Closing,
                    Some(if deleted {
                        CloseMode::ForceDelete
                    } else {
                        CloseMode::Drop
                    }),
                    deleted,
                )?,
            };
            if value.len() > settings.max_command_bytes {
                return Err(Failure::Capacity);
            }
            bytes = bytes
                .checked_sub(value.len().saturating_sub(record.value.len()))
                .ok_or(Failure::Capacity)?;
            updates.push(Record {
                key: record.key.clone(),
                value,
            });
            inventory.push((record.key.clone(), body, load));
        }
        drop(snapshot);
        let model = Self::from_records(
            &local,
            owner,
            node,
            Arc::new(store.clone()),
            inventory,
            settings,
        )?;
        if let Some(record) = reservation {
            write(&*model.store, Request::Update(record)).await?;
        }
        for update in updates {
            write(&*model.store, Request::Update(update)).await?;
        }
        Ok(model)
    }

    /// Persist the next instance in the same aggregate format as `load`.
    pub fn submit_stored_reopen(&mut self, id: EntityId) -> Result<store::Operation> {
        if let Some(quorum) = self.units.get(&id).and_then(|ft| ft.quorum.clone()) {
            return self.submit_reopen(id, |body| encode_quorum(body, Phase::Opening, &quorum));
        }
        if let Some(member) = self.units.get(&id).and_then(|ft| ft.membership.clone()) {
            return self.submit_reopen(id, |body| encode_membership(body, Phase::Opening, &member));
        }
        if let Some(build) = self.units.get(&id).and_then(|ft| ft.build.as_ref()) {
            let history = build.history.clone();
            return self.submit_reopen(id, |body| {
                encode_build(body, Phase::Opening, &history, None)
            });
        }
        let history = self.rebuild_history(id).cloned();
        self.submit_reopen(id, |body| match history {
            Some(info) => encode_rebuild(body, Phase::Opening, &info),
            None => encode(body, Phase::Opening, None, false),
        })
    }

    /// Keep the InDrop/deleted distinction across another process loss.
    pub fn submit_stored_delete(&mut self, id: EntityId) -> Result<store::Operation> {
        self.submit_delete(id, |update| {
            use StandbyDeleteStage::*;
            let (mode, deleted) = match update.stage {
                InDrop | Drop => (Some(CloseMode::Drop), false),
                Abort => (Some(CloseMode::Abort), false),
                QueuedDelete | ForceDelete => (Some(CloseMode::ForceDelete), true),
                ForceAbort { local_deleted } => (Some(CloseMode::ForceAbort), local_deleted),
                Dropped => (None, false),
                Closed => (None, true),
            };
            encode(
                &update.body,
                if mode.is_some() {
                    Phase::Closing
                } else {
                    Phase::Closed
                },
                mode,
                deleted,
            )
        })
    }
}
