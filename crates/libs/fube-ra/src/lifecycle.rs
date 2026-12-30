//! Selected stateless native helper closure. Source baseline and branch/scenario
//! mappings are in docs/cluster/RaStatelessRemoval.md; these are trusted adapter
//! events, not a live Hosting/RAP implementation.
use super::*;
use crate::protocol::{NativeReplicaRole, NativeReplicaState};
use fubst::serde::ObjectArray;

pub const APPLICATION_HOST_CRASH: i64 = -2_147_017_573;
pub const STALE_REQUEST: i64 = SERVICE_TYPE_NOT_REGISTERED + 50;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeRegistration {
    /// Actual Hosting registration identifier, not requested descriptor spelling.
    /// The trusted lookup adapter certifies semantic matching to its request.
    pub service_type: ServiceType,
    pub host: String,
    pub runtime: String,
    /// Reference acquisition identity, equal to the issued lookup ID.
    pub acquisition: u64,
    pub code_package: String,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RegistrationCompletion {
    pub unit: PartitionId,
    pub token: u64,
    pub lookup: u64,
    pub registration: RuntimeRegistration,
    pub error: i64,
    /// Legacy adapter diagnostic; classification comes from the actual native
    /// new/existing-replica error lists, not this bool. Exactly one acquired
    /// result per issued lookup; replay MUST NOT acquire again. Unissued
    /// lookup ownership remains with the caller.
    pub retryable: bool,
    pub version: VersionInstance,
    /// Native upgrade-version map entry used in mismatch selection, if present.
    pub required_upgrade: u64,
    pub upgrade_present: bool,
    /// A separately acquired usage lease owned by this issued lookup.
    pub usage_acquired: bool,
    /// Failed Hosting increment is retryable without incrementing FSR count.
    pub usage_error: i64,
    pub error_message: String,
}
/// Success certifies matching RAP cleanup INCLUDING queued/in-flight Open:
/// cancelled/drained operations, closed proxy and resources. A termination
/// callback alone does not satisfy this contract.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloseCompletion {
    pub unit: FailoverUnit,
    pub replica: Replica,
    pub error: i64,
}
/// Normalized RAReportFault. The local adapter supplies the runtime acquisition,
/// never the sender. Native IPC staleness deliberately ignores the FT epoch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyFault {
    pub unit: PartitionId,
    pub node: NodeInstance,
    pub replica: i64,
    pub instance: i64,
    pub fault: NativeFaultType,
    pub acquisition: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostDown {
    pub unit: PartitionId,
    pub host: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub enum CloseMode {
    Delete = 1,
    Obliterate = 2,
    ForceDelete = 3,
    ForceAbort = 4,
    Drop = 5,
    AppHostDown = 6,
    /// Native ordinary Close (including matching RuntimeClosed).
    Close = 7,
    /// Native non-force Abort: RAP Abort, without ForceAbort's admission rules.
    Abort = 8,
    DeactivateNode = 9,
    Deactivate = 10,
    /// In-memory ReportFault intent only. Never accepted as a local or stored Close.
    Restart = 11,
}
impl Serialize for CloseMode {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_i64(*self as i64)
    }
}
#[derive(Serialize)]
pub(super) struct LocalCloseRequest {
    pub unit: PartitionId,
    pub mode: CloseMode,
}
impl LocalCloseRequest {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        #[derive(Deserialize)]
        struct Wire {
            unit: PartitionId,
            mode: i64,
        }
        let wire: Wire = from_slice(bytes)
            .map_err(|_| Failure::Admission("invalid native lifecycle payload"))?;
        Ok(Self {
            unit: wire.unit,
            mode: CloseMode::from_code(wire.mode)?,
        })
    }
}
impl CloseMode {
    pub(super) fn from_code(code: i64) -> Result<Self> {
        match code {
            1 => Ok(Self::Delete),
            2 => Ok(Self::Obliterate),
            3 => Ok(Self::ForceDelete),
            4 => Ok(Self::ForceAbort),
            5 => Ok(Self::Drop),
            6 => Ok(Self::AppHostDown),
            7 => Ok(Self::Close),
            8 => Ok(Self::Abort),
            9 => Ok(Self::DeactivateNode),
            10 => Ok(Self::Deactivate),
            _ => Err(Failure::Unsupported("unsupported local Close mode")),
        }
    }
    fn deletes(self) -> bool {
        matches!(self, Self::Delete | Self::ForceDelete)
    }
    fn force(self) -> bool {
        matches!(
            self,
            Self::Obliterate | Self::ForceDelete | Self::ForceAbort
        )
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub enum FmStage {
    None = 0,
    ReplicaDropped = 1,
    ReplicaDown = 2,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthEvent {
    Close,
    CloseWarning,
    ClearCloseWarning,
    ServiceTypeRegistrationWarning,
    ClearServiceTypeRegistrationWarning,
    OpenWarning,
    ClearOpenWarning,
}

pub(super) fn changed(state: EntityState, effects: Vec<Effect>, durable: bool) -> Transition {
    Transition {
        update: if durable {
            Update::Durable(state)
        } else {
            Update::Memory(state)
        },
        effects,
        disposition: Disposition::Applied,
    }
}
pub(super) fn canonical(state: &EntityState, dropped: bool) -> Replica {
    if state.body.service.stateful {
        let mut replica = state.body.replica.clone();
        replica.up = !dropped;
        if dropped {
            replica.state = NativeReplicaState::Dropped;
            replica.service_endpoint.clear();
            replica.replication_endpoint.clear();
        }
        return replica;
    }
    Replica {
        node: state.body.replica.node.clone(),
        id: state.body.replica.id,
        instance: state.body.replica.instance,
        up: !dropped,
        state: if dropped {
            NativeReplicaState::Dropped
        } else {
            NativeReplicaState::Ready
        },
        ..Replica::default()
    }
}
pub(super) fn mutate_body(state: &mut EntityState, f: impl FnOnce(&mut AddInstance)) {
    let mut body = (*state.body).clone();
    f(&mut body);
    state.body = Arc::new(body);
}
fn mark_deleted(state: &mut EntityState) {
    state.local_deleted = true;
    state.fm_stage = FmStage::None;
    if state.phase == Phase::Closed {
        state.cleanup_pending = true;
    }
}
pub(super) fn closed_state(body: AddInstance, deleted: bool) -> EntityState {
    EntityState {
        requested_version: body.service.version.clone(),
        fm_primary: body.service.stateful,
        recovered_secondary: None,
        primary_deactivation: body.service.stateful.then_some((Epoch::default(), -2)),
        unconfirmed_peer_history: None,
        pair_recovery: None,
        body: Arc::new(body),
        peer_creation: None,
        remote_idles: vec![],
        reconfiguration: None,
        swap: None,
        progress_query: None,
        forced_deactivation: None,
        configuration: None,
        intermediate_configuration: None,
        phase: Phase::Closed,
        open_token: 0,
        retry_attempts: 0,
        open_failures: 0,
        role_failures: 0,
        role_error: None,
        usage: None,
        last_retry_error: 0,
        runtime: None,
        close_mode: None,
        close_token: 0,
        local_deleted: deleted,
        cleanup_pending: deleted,
        close_failures: 0,
        registration_failures: 0,
        close_warning: false,
        registration_warning: false,
        fm_stage: FmStage::None,
        report_sequence: 0,
        service_description_pending: false,
        registration_lookups: BTreeMap::new(),
    }
}
pub(super) fn dropped_description(state: &EntityState) -> Replica {
    dropped_replica(&state.body.replica)
}
pub(super) fn dropped_replica(local: &Replica) -> Replica {
    // Native CreateDroppedReplicaDescription resets roles, package, LSNs and endpoints.
    Replica {
        node: local.node.clone(),
        id: local.id,
        instance: local.instance,
        up: false,
        state: NativeReplicaState::Dropped,
        ..Replica::default()
    }
}
pub(super) fn report(state: &EntityState) -> ReplicaUp {
    let mut report = dropped_report(&state.body);
    report.from_fmm = state.body.unit.id.guid.0 == FM_SERVICE_ID;
    report
}
pub(super) fn dropped_report(body: &AddInstance) -> ReplicaUp {
    ReplicaUp {
        dropped: ObjectArray(vec![FailoverUnitInfo {
            service: body.service.clone(),
            unit: body.unit.clone(),
            intermediate: Epoch::default(), // native Epoch::InvalidEpoch() == (0,0)
            report_from_primary: false,
            replicas: ObjectArray(vec![ReplicaInfo {
                description: dropped_replica(&body.replica),
                intermediate_role: NativeReplicaRole::None,
            }]),
            // Native TryGetConfigurationInternal deliberately uses false here.
            local_deleted: false,
        }]),
        ..ReplicaUp::default()
    }
}
fn semantic_reply(state: &EntityState, mode: CloseMode, effects: &mut Vec<Effect>) {
    if mode == CloseMode::Deactivate && state.phase == Phase::Closed {
        effects.push(
            swap::forced_deactivation_reply(state)
                .unwrap_or_else(|| reconfiguration::deactivate_reply(state)),
        );
    }
    if mode == CloseMode::Delete && state.phase == Phase::Closed && state.local_deleted {
        let body = Box::new(RemoveInstanceReply {
            unit: state.body.unit.clone(),
            replica: dropped_description(state),
            error: 0,
        });
        effects.push(if state.body.service.stateful {
            Effect::DeleteReplicaReply(body)
        } else {
            Effect::RemoveReply(body)
        });
    }
}
impl EntityState {
    fn restart_waits_for_host(&self) -> bool {
        self.close_mode == Some(CloseMode::Restart)
            && self.last_retry_error == APPLICATION_HOST_CRASH
    }

    pub fn down_standby(&self) -> bool {
        self.body.service.persisted
            && self.phase == Phase::Ready
            && !self.body.replica.up
            && self.body.replica.state == NativeReplicaState::StandBy
            && self.runtime.is_none()
            && !self.local_deleted
    }
}

pub(super) fn standby_replica(state: &EntityState) -> Replica {
    let mut replica = canonical(state, true);
    replica.state = NativeReplicaState::StandBy;
    replica.first_lsn = -1;
    replica.last_lsn = -1;
    replica
}

// Retain committed PC/IC/CC, but never carry live addresses or progress into
// another runtime lifetime. Unconfigured remote Idles have no membership.
fn retire_persisted_runtime(state: &mut EntityState) {
    state.pair_recovery = None;
    state.reconfiguration = None;
    if state.phase == Phase::Closed || state.persisted_membership().is_none() {
        state.configuration = None;
        state.intermediate_configuration = None;
        return;
    }
    for config in state
        .configuration
        .iter_mut()
        .chain(&mut state.intermediate_configuration)
    {
        for replica in &mut config.replicas.0 {
            if replica.node == state.body.replica.node {
                let role = replica.current_role;
                *replica = state.body.replica.clone();
                replica.current_role = role;
            } else {
                replica.first_lsn = -1;
                replica.last_lsn = -1;
                replica.service_endpoint.clear();
                replica.replication_endpoint.clear();
            }
        }
    }
}

fn finish_close(state: &mut EntityState, effects: &mut Vec<Effect>) {
    let mode = state.close_mode.expect("pending close mode");
    let health = state.phase != Phase::Closed && state.body.replica.up;
    state.phase = Phase::Closed;
    state.service_description_pending = false;
    state.close_mode = None;
    state.close_failures = 0;
    state.open_failures = 0;
    state.role_failures = 0;
    state.role_error = None;
    state.registration_failures = 0;
    state.close_warning = false;
    state.registration_warning = false;
    state.cleanup_pending = state.local_deleted;
    // A persisted non-drop Close retires the runtime, not the FT. Use the
    // same Down StandBy representation as the startup store fixup.
    let replica = if state.body.service.persisted
        && matches!(
            mode,
            CloseMode::Close | CloseMode::DeactivateNode | CloseMode::AppHostDown
        ) {
        state.phase = Phase::Ready;
        state.close_token = 0;
        standby_replica(state)
    } else {
        canonical(state, true)
    };
    mutate_body(state, |body| body.replica = replica);
    if state.body.service.persisted {
        retire_persisted_runtime(state);
    }
    if let Some(registration) = state.runtime.take() {
        effects.push(Effect::ReleaseRegistration(registration));
    }
    // OnReplicaDown releases registration only; OnReplicaClosed releases usage.
    if !state.down_standby() {
        opening::release_usage(state, effects);
    }
    if state.body.service.stateful {
        if state.fm_primary {
            state.primary_deactivation = Some((Epoch::default(), -2));
        }
        if !state.body.service.persisted
            && (state.fm_primary || state.peer_terminal_report())
            && matches!(
                mode,
                CloseMode::Close
                    | CloseMode::DeactivateNode
                    | CloseMode::AppHostDown
                    | CloseMode::Drop
                    | CloseMode::Abort
                    | CloseMode::ForceAbort
                    | CloseMode::Obliterate
                    | CloseMode::Deactivate
            )
        {
            // Close/AppHostDown use OnReplicaDown; other terminal origins use OnDropped.
            // Both serialize the closed volatile FT in ReplicaUp's dropped list.
            state.fm_stage = if state.local_deleted {
                FmStage::None
            } else if matches!(
                mode,
                CloseMode::Close | CloseMode::DeactivateNode | CloseMode::AppHostDown
            ) {
                FmStage::ReplicaDown
            } else {
                FmStage::ReplicaDropped
            };
            if !state.local_deleted {
                effects.push(Effect::RequestReportRetry);
            }
        } else if !state.fm_primary && mode != CloseMode::Delete && !state.local_deleted {
            effects.push(Effect::StatefulClosePending {
                body: state.body.clone(),
                mode,
            });
        }
    } else if !state.local_deleted {
        state.fm_stage = if matches!(mode, CloseMode::AppHostDown | CloseMode::DeactivateNode) {
            FmStage::ReplicaDown
        } else {
            FmStage::ReplicaDropped
        };
        effects.push(Effect::RequestReportRetry);
    }
    if health {
        effects.push(Effect::Health(HealthEvent::Close));
    }
}
pub(super) fn close_retry(state: &EntityState, effects: &mut Vec<Effect>) {
    if state.phase != Phase::Closing
        || state.close_mode == Some(CloseMode::Obliterate)
        || state.restart_waits_for_host()
    {
        return;
    }
    if let Some(registration) = &state.runtime {
        let body = AddInstance {
            unit: state.body.unit.clone(),
            replica: if state.body.service.persisted {
                reconfiguration::identity(&state.body.replica)
            } else {
                canonical(state, false)
            },
            service: state.body.service.clone(),
        };
        effects.push(Effect::Close {
            token: state.close_token,
            body: Arc::new(body),
            registration: registration.clone(),
            flags: if state
                .close_mode
                .is_some_and(|mode| mode.force() || mode == CloseMode::Abort)
            {
                NativeProxyFlags::ABORT
            } else if matches!(
                state.close_mode,
                Some(CloseMode::Close | CloseMode::DeactivateNode | CloseMode::Restart)
            ) {
                NativeProxyFlags::NONE
            } else {
                NativeProxyFlags::DROP
            },
        });
    } else {
        effects.push(Effect::FindRegistration {
            token: state.close_token,
            lookup: 0,
            body: state.body.clone(),
            usage: state.usage,
        });
    }
}
fn can_close(state: &EntityState, mode: CloseMode) -> bool {
    if state.phase == Phase::Closed {
        return mode != CloseMode::AppHostDown;
    }
    if !state.body.replica.up {
        return mode.force();
    }
    if state.phase == Phase::Closing {
        return mode == CloseMode::AppHostDown
            || (mode == CloseMode::Obliterate && state.close_mode != Some(mode))
            || (mode.force() && state.runtime.is_none());
    }
    true
}
pub(super) fn start_close(
    state: &mut EntityState,
    mode: CloseMode,
    token: u64,
    effects: &mut Vec<Effect>,
) -> bool {
    if !can_close(state, mode) {
        return false;
    }
    start_close_inner(state, mode, token, effects, true);
    true
}
fn start_close_inner(
    state: &mut EntityState,
    mode: CloseMode,
    token: u64,
    effects: &mut Vec<Effect>,
    dispatch_retry: bool,
) {
    if matches!(
        mode,
        CloseMode::Delete | CloseMode::ForceDelete | CloseMode::Obliterate
    ) {
        if let Some(peer) = &mut state.peer_creation {
            if peer.delete_operation == 0 {
                peer.delete_operation = token;
            }
        }
    }
    if state.phase == Phase::Closed {
        if mode.deletes() {
            mark_deleted(state);
        }
        let replica = canonical(state, true);
        mutate_body(state, |body| body.replica = replica);
        semantic_reply(state, mode, effects);
        return;
    }
    if mode == CloseMode::AppHostDown && state.close_mode == Some(CloseMode::Obliterate) {
        finish_close(state, effects);
        return;
    }
    let was_creating = state.phase == Phase::Opening;
    if (matches!(
        state.body.replica.current_role,
        NativeReplicaRole::Idle | NativeReplicaRole::Secondary
    ) || (state.body.replica.current_role == NativeReplicaRole::Primary
        && state.swap.is_some())
        || (state.body.replica.current_role == NativeReplicaRole::None
            && state
                .reconfiguration
                .as_ref()
                .is_some_and(|c| c.stage == ConfigurationStage::Retiring)))
        && state.runtime.is_some()
        && state.usage.is_some()
    {
        if let Some(peer) = &mut state.peer_creation {
            if matches!(
                mode,
                CloseMode::Close | CloseMode::Drop | CloseMode::Abort | CloseMode::Deactivate
            ) && state.phase == Phase::Ready
            {
                peer.close_started_open = true;
            }
            if mode == CloseMode::AppHostDown
                && (state.phase == Phase::Ready
                    || (state.phase == Phase::Closing
                        && ((matches!(
                            state.close_mode,
                            Some(CloseMode::Close | CloseMode::Drop | CloseMode::Deactivate)
                        ) && peer.close_started_open)
                            || peer.delete_operation != 0)))
            {
                peer.host_down = true;
            }
        }
    }
    if mode.deletes() {
        mark_deleted(state);
    }
    state.phase = Phase::Closing;
    state.remote_idles.clear();
    state.pair_recovery = None;
    state.progress_query = None;
    state.service_description_pending = false;
    state.close_mode = Some(mode);
    state.close_token = token;
    state.close_failures = 0;
    state.close_warning = false;
    mutate_body(state, |body| {
        body.replica.state = NativeReplicaState::Dropped
    });
    if mode == CloseMode::AppHostDown || (state.runtime.is_none() && (mode.force() || was_creating))
    {
        finish_close(state, effects);
        semantic_reply(state, mode, effects);
    } else if mode == CloseMode::Obliterate {
        effects.push(Effect::TerminateHost {
            registration: state.runtime.clone().expect("active host"),
        });
    } else if dispatch_retry {
        close_retry(state, effects);
    }
}
fn admit(
    source: &NodeInstance,
    generation: &GenerationHeader,
    admission: &Admission,
) -> Result<()> {
    if source != &admission.fm_source {
        return Err(Failure::Admission("configured FM session mismatch"));
    }
    if generation.for_fm_replica {
        return Err(Failure::Unsupported("FMM profile is disabled"));
    }
    Ok(())
}
fn check_stateless(body: &AddInstance, admission: &Admission) -> Result<()> {
    if body.replica.node != admission.local_node {
        return Err(Failure::Admission(
            "configured local node incarnation mismatch",
        ));
    }
    if body.service.stateful
        || body.service.persisted
        || body.service.group
        || body.replica.id < 0
        || body.replica.instance < 0
    {
        return Err(Failure::Unsupported(
            "only admitted stateless removal is enabled",
        ));
    }
    Ok(())
}

/// Native Add processor after generic TCP admission. No replacement payload is
/// retained: Drop's actual finish consumer does not reopen; FM must resend.
pub(super) fn add_existing(
    work: &Submission,
    current: &EntityState,
    body: &AddInstance,
) -> Result<Transition> {
    let mut state = current.clone();
    let mut effects = Vec::new();
    let mut durable = description::update(&mut state, &body.service, &mut effects);
    if state.phase == Phase::Ready {
        if state.body.replica.id < body.replica.id {
            start_close(&mut state, CloseMode::Drop, work.id, &mut effects);
            durable = true;
        } else if state.body.replica.instance == body.replica.instance {
            effects.push(reply(&state.body, 0, state.fm_primary));
        }
    } else {
        debug_assert_eq!(state.phase, Phase::Closed);
        if body.replica.instance > current.body.replica.instance {
            state.requested_version = body.service.version.clone();
            // No application-upgrade table entry in this bounded profile.
            // Creation uses THIS resent request, not the old retained description.
            state.body = Arc::new(create_body(body.clone()));
            state.configuration = None;
            state.intermediate_configuration = None;
            state.phase = Phase::Opening;
            state.open_token = work.id;
            state.runtime = None;
            state.close_mode = None;
            state.close_token = 0;
            state.local_deleted = false;
            state.cleanup_pending = false;
            state.fm_stage = FmStage::None;
            state.report_sequence = 0;
            if state.fm_primary {
                state.primary_deactivation = Some((state.body.unit.current, 0));
            }
            state.retry_attempts = 0;
            state.open_failures = 0;
            state.registration_failures = 0;
            state.registration_warning = false;
            state.close_failures = 0;
            state.close_warning = false;
            state.service_description_pending = false;
            state.usage = None;
            state.last_retry_error = 0;
            effects.push(Effect::Open {
                token: work.id,
                lookup: 0,
                body: state.body.clone(),
                usage: None,
            });
            return Ok(changed(state, effects, true));
        }

        if !state.local_deleted {
            effects.push(Effect::ReplicaUp(Box::new(report(&state))));
        }
        if body.replica.instance < state.body.replica.instance {
            let mut reply_body = body.clone();
            reply_body.unit = state.body.unit.clone();
            effects.push(reply(&reply_body, STALE_REQUEST, state.fm_primary));
        }
    }
    Ok(if durable {
        changed(state, effects, true)
    } else {
        Transition {
            update: Update::None,
            effects,
            disposition: Disposition::Applied,
        }
    })
}

/// StartCreateLocalReplica + InternalSetServiceDescription share this
/// normalization for initial creation and recreation, not just removal tests.
pub(super) fn create_body(mut body: AddInstance) -> AddInstance {
    body.unit.previous = Epoch::default();
    body.unit.target = body.service.target;
    body.unit.minimum = body.service.minimum;
    body
}

/// ReconfigurationAgent.cpp:1731-1821 shares Add's Drop/resend/closed-report rules.
pub(super) fn primary_existing(
    work: &Submission,
    current: &EntityState,
    body: &AddPrimary,
) -> Result<Transition> {
    if body.service != current.body.service {
        return Err(Failure::Unsupported(
            "stateful description changes are gated",
        ));
    }
    add_existing(work, current, body)
}

pub(super) fn close_transition(current: &EntityState, mode: CloseMode, token: u64) -> Transition {
    let mut state = current.clone();
    let mut effects = Vec::new();
    if !start_close(&mut state, mode, token, &mut effects) {
        return Transition::ignored(Disposition::IgnoredPending);
    }
    changed(state, effects, true)
}

pub(super) fn restart(current: &EntityState, token: u64) -> Result<Transition> {
    if current.phase != Phase::Ready || current.usage.is_none() || current.runtime.is_none() {
        return Ok(Transition::ignored(Disposition::IgnoredPending));
    }
    if current.body.replica.instance == i64::MAX {
        return Err(Failure::Capacity);
    }
    // Restart is not InDrop. The first durable change is the successor instance.
    let mut state = current.clone();
    state.phase = Phase::Closing;
    state.close_mode = Some(CloseMode::Restart);
    state.pair_recovery = None;
    state.remote_idles.clear();
    state.reconfiguration = None;
    state.role_failures = 0;
    state.role_error = None;
    state.close_token = token;
    state.last_retry_error = 0;
    let mut effects = vec![];
    close_retry(&state, &mut effects);
    Ok(changed(state, effects, false))
}

fn reopen(
    mut state: EntityState,
    token: u64,
    mut effects: Vec<Effect>,
    config: &NativeConfig,
) -> Result<Transition> {
    let registration = state
        .runtime
        .take()
        .ok_or(Failure::Admission("restart without runtime"))?;
    effects.push(Effect::ReleaseRegistration(registration));
    let replica = standby_replica(&state);
    mutate_body(&mut state, |body| body.replica = replica);
    effects.push(Effect::StatefulClosePending {
        body: state.body.clone(),
        mode: CloseMode::Restart,
    });
    let next = state
        .body
        .replica
        .instance
        .checked_add(1)
        .ok_or(Failure::Capacity)?;
    let paired = state.persisted_membership().is_some();
    mutate_body(&mut state, |body| {
        if !paired {
            body.unit.previous = Epoch::default();
            body.replica.previous_role = NativeReplicaRole::None;
        }
        body.replica.instance = next;
        body.replica.up = true;
    });
    state.phase = Phase::Opening;
    retire_persisted_runtime(&mut state);
    state.open_token = token;
    state.close_token = 0;
    state.close_mode = None;
    state.close_failures = 0;
    state.close_warning = false;
    state.last_retry_error = 0;
    state.retry_attempts = 0;
    effects.push(opening::request(&state, config));
    Ok(changed(state, effects, true))
}

pub(super) fn transition(
    work: &Submission,
    current: Option<&EntityState>,
    admission: &Admission,
    config: &NativeConfig,
) -> Result<Transition> {
    let invalid = |_| Failure::Admission("invalid native lifecycle payload");
    match &work.kind {
        Kind::ReportFault => {
            let event: ProxyFault = from_slice(&work.bytes).map_err(invalid)?;
            if !admission.owner_ready || !admission.node_open {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            let Some(current) = current else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            let local = &current.body.replica;
            if current.phase == Phase::Closed
                || !local.up
                || event.unit != current.body.unit.id
                || event.node != local.node
                || event.replica != local.id
                || event.instance != local.instance
                || current
                    .runtime
                    .as_ref()
                    .is_none_or(|r| r.acquisition != event.acquisition)
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            if current.phase == Phase::Closing {
                return Ok(Transition::ignored(Disposition::IgnoredPending));
            }
            let mode = match event.fault {
                NativeFaultType::Permanent => CloseMode::Abort,
                NativeFaultType::Transient if current.body.service.persisted => {
                    if !admission.node_activated || admission.fabric_upgrading {
                        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
                    }
                    return restart(current, work.id);
                }
                NativeFaultType::Transient => CloseMode::Drop,
                _ => return Ok(Transition::ignored(Disposition::IgnoredStale)),
            };
            Ok(close_transition(current, mode, work.id))
        }
        Kind::LocalClose => {
            let request = LocalCloseRequest::decode(&work.bytes)?;
            let mode = match request.mode {
                mode @ (CloseMode::ForceAbort
                | CloseMode::Drop
                | CloseMode::Close
                | CloseMode::Abort) => mode,
                _ => return Err(Failure::Unsupported("unsupported local Close mode")),
            };
            if !admission.owner_ready || !admission.node_open {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            let Some(current) = current else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            if current.body.service.persisted && mode != CloseMode::Close {
                return Err(Failure::Unsupported("persisted local removal is gated"));
            }
            if mode == CloseMode::Abort && !current.fm_primary && !current.peer_opened_lifetime() {
                return Err(Failure::Unsupported(
                    "local-only or unopened peer Abort is gated",
                ));
            }
            Ok(close_transition(current, mode, work.id))
        }
        Kind::Remove { source, generation } | Kind::DeleteReplica { source, generation } => {
            admit(source, generation, admission)?;
            if generation.number.older_than(&admission.generation) {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let request: RemoveInstance = from_slice(&work.bytes).map_err(invalid)?;
            let body = request.replica.0;
            let stateful = matches!(work.kind, Kind::DeleteReplica { .. });
            if stateful {
                // Native DeleteLocalReplica closes open active replicas too.
                // Enable only exact completed owners in the admitted profile.
                let active_delete = config.allow_active_replica_delete
                    && !request.deletion.0.force
                    && current.is_some_and(|state| {
                        (state.fm_primary || state.peer_creation.is_some())
                            && state.body.service == body.service
                            && state.body.unit.current == body.unit.current
                            && state.body.replica.id == body.replica.id
                            && body.replica.instance <= state.body.replica.instance
                            && reconfiguration::completed_configuration(state).is_some_and(
                                |configuration| {
                                    configuration.unit.current == state.body.unit.current
                                },
                            )
                    });
                let idle_delete = current.is_some_and(|state| {
                    state.peer_creation.is_some()
                        && state.body.replica.current_role == NativeReplicaRole::Idle
                        && state.reconfiguration.is_none()
                        && state.swap.is_none()
                        && state.body.service == body.service
                        && state.body.unit == body.unit
                        && state.body.replica.id == body.replica.id
                        && body.replica.instance <= state.body.replica.instance
                });
                // FM can retry DeleteReplica after a terminal report even
                // when host loss interrupted the configuration before END.
                let reported_delete = !request.deletion.0.force
                    && current.is_some_and(|state| {
                        state.phase == Phase::Closed
                            && state.report_sequence != 0
                            && (state.fm_primary || state.peer_host_loss())
                            && state.reconfiguration.is_some()
                            && state.body.unit == body.unit
                            && state.body.service == body.service
                            && state.body.replica.id == body.replica.id
                            && state.body.replica.instance == body.replica.instance
                    });
                if current.is_some_and(|s| {
                    s.peer_creation.is_some()
                        && body.unit.current.older_than(s.body.unit.current)
                        && body.replica.id < s.body.replica.id
                        && body.replica.instance < s.body.replica.instance
                }) {
                    return Ok(Transition::ignored(Disposition::IgnoredStale));
                }
                if !body.service.stateful
                    || body.service.persisted
                    || body.service.group
                    || body.service.partitions != 1
                    || !valid_stateful_sizes(&body.service)
                    || ((body.service.target != 1 || body.service.minimum != 1)
                        && !active_delete
                        && !idle_delete
                        && !reported_delete
                        && current.is_none_or(|s| {
                            s.phase != Phase::Closed
                                || s.reconfiguration
                                    .as_ref()
                                    .is_none_or(|c| c.stage != ConfigurationStage::Complete)
                        }))
                    || body.service.activation_mode
                        != NativeServicePackageActivationMode::SharedProcess
                    || !body.service.scaling.0.is_empty()
                    || body.replica.node != admission.local_node
                    || body.unit.consistency.id != body.unit.id
                    || body.unit.consistency.kind != NativePartitionKind::Singleton
                    || current.is_some_and(|original| {
                        (!original.fm_primary && original.peer_creation.is_none())
                            || body.service != original.body.service
                            || body.unit.consistency != original.body.unit.consistency
                    })
                    || body.replica.id < 0
                    || body.replica.instance < 0
                {
                    return Err(Failure::Unsupported(
                        "only admitted original volatile replica deletion is enabled",
                    ));
                }
                if let Some(original) = current.filter(|state| state.peer_creation.is_some()) {
                    if original.body.replica.current_role != NativeReplicaRole::Idle
                        && !active_delete
                        && !reported_delete
                        && !(original.phase == Phase::Closed
                            && original.reconfiguration.as_ref().is_some_and(|c| {
                                c.stage == ConfigurationStage::Retiring
                                    || (c.stage == ConfigurationStage::Complete
                                        && (original.peer_host_loss()
                                            || original.forced_deactivation.is_some()))
                            }))
                    {
                        return Err(Failure::Unsupported(
                            "peer deletion requires an original opening or opened Idle",
                        ));
                    }
                    if body.replica.id != original.body.replica.id {
                        return Ok(Transition::ignored(Disposition::IgnoredStale));
                    }
                }
            } else {
                check_stateless(&body, admission)?;
                if current.is_some_and(|state| state.body.service.stateful) {
                    return Err(Failure::Unsupported("stateful RemoveInstance is disabled"));
                }
            }
            if !admission.node_open || !admission.owner_ready {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            if let Some(current) = current {
                if current.phase != Phase::Closed
                    && body.replica.id == current.body.replica.id
                    && body.replica.instance > current.body.replica.instance
                {
                    return Err(Failure::Admission(
                        "native impossible newer replica instance",
                    ));
                }
            }
            let mut state = current.cloned().unwrap_or_else(|| {
                // TryCreateFailoverUnit constructs from ID, consistency and
                // service, NOT the incoming previous epoch/target/minimum.
                closed_state(
                    AddInstance {
                        unit: FailoverUnit {
                            id: body.unit.id.clone(),
                            consistency: body.unit.consistency.clone(),
                            ..FailoverUnit::default()
                        },
                        replica: Replica {
                            node: admission.local_node.clone(),
                            ..Replica::default()
                        },
                        service: body.service.clone(),
                    },
                    false,
                )
            });
            let mut durable = current.is_none();
            // UpdateInstanceForClosedReplica executes BEFORE epoch/ID guards.
            if state.phase == Phase::Closed {
                let mut local = (*state.body).clone();
                if local.unit.current.older_than(body.unit.current) {
                    local.unit.current = body.unit.current;
                }
                if body.replica.id > local.replica.id {
                    local.replica.id = body.replica.id;
                    local.replica.instance = body.replica.instance;
                }
                durable |= local != *state.body;
                state.body = Arc::new(local);
            }
            if (!request.deletion.0.force && body.unit.current.older_than(state.body.unit.current))
                || body.replica.id != state.body.replica.id
            {
                return Ok(if durable {
                    changed(state, vec![], true)
                } else {
                    Transition::ignored(Disposition::IgnoredStale)
                });
            }
            let mode = if state.phase == Phase::Closed || !request.deletion.0.force {
                CloseMode::Delete
            } else {
                CloseMode::Obliterate
            };
            let mut effects = Vec::new();
            let before = state.clone();
            let started = start_close(&mut state, mode, work.id, &mut effects);
            durable |= state != before;
            if !started && !durable {
                return Ok(Transition::ignored(Disposition::IgnoredPending));
            }
            Ok(if durable {
                changed(state, effects, true)
            } else {
                Transition {
                    update: Update::None,
                    effects,
                    disposition: Disposition::Applied,
                }
            })
        }
        Kind::Registered => {
            let event: RegistrationCompletion = from_slice(&work.bytes).map_err(invalid)?;
            let Some(current) = current else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            let Some(&(token, close_lookup)) = current.registration_lookups.get(&event.lookup)
            else {
                // Consumed callback replay has no new acquired ownership.
                // Unissued results are not transferred to this executor.
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            let acquired = event.error == 0
                || (event.error == HOSTING_REGISTRATION_VERSION_MISMATCH
                    && !event.registration.host.is_empty());
            if token != event.token
                || (!acquired && event.usage_acquired)
                || (acquired
                    && (event.registration.acquisition != event.lookup
                        || event.registration.host.is_empty()
                        || event.registration.runtime.is_empty()))
            {
                return Err(Failure::Admission(
                    "registration result must match issued acquisition",
                ));
            }
            let mut state = current.clone();
            state.registration_lookups.remove(&event.lookup);
            let valid =
                (!close_lookup && state.phase == Phase::Opening && event.token == state.open_token)
                    || (close_lookup
                        && state.phase == Phase::Closing
                        && state.close_mode != Some(CloseMode::Obliterate)
                        && event.token == state.close_token);
            if !valid {
                // No RAP Open was authorized for an uncommitted registration.
                // Release the acquired lookup reference; never open a closed FT.
                let effects = opening::dispose(&event);
                return Ok(Transition {
                    update: Update::Memory(state),
                    effects,
                    disposition: Disposition::IgnoredStale,
                });
            }
            if state.runtime.is_some() {
                // Even identical host/runtime strings can own a DIFFERENT
                // acquired reference. Dispose the unused acquisition, never the
                // adopted reference. Replayed callbacks were filtered above.
                let effects = opening::dispose(&event);
                return Ok(changed(state, effects, false));
            }
            if state.phase == Phase::Opening {
                return opening::registered(state, event, config);
            }
            let mut effects = Vec::new();
            if opening::registration_success(&event) {
                if event.registration.host.is_empty() || event.registration.runtime.is_empty() {
                    return Err(Failure::Admission(
                        "active registration requires host and runtime IDs",
                    ));
                }
                if event.usage_error != 0 && state.usage.is_none() {
                    if event.usage_acquired {
                        return Err(Failure::Admission("failed usage cannot transfer lease"));
                    }
                    return Ok(changed(
                        state,
                        vec![Effect::ReleaseRegistration(event.registration)],
                        false,
                    ));
                }
                opening::adopt_usage(&mut state, &event, &mut effects)?;
                if config
                    .policy(RetryState::RegistrationAtDrop)
                    .clear(state.registration_failures)
                {
                    effects.push(Effect::Health(
                        HealthEvent::ClearServiceTypeRegistrationWarning,
                    ));
                }
                state.registration_warning = false;
                state.registration_failures = 0;
                state.runtime = Some(event.registration.clone());
                mutate_body(&mut state, |body| {
                    body.service.version = event.version.clone();
                    body.replica.version = event.version;
                });
                close_retry(&state, &mut effects);
                return Ok(changed(state, effects, false));
            }
            effects.extend(opening::dispose(&event));
            // Existing-replica Hosting policy retries every error except deleted
            // application, unlike the new-instance closed allowlist.
            if event.error != APPLICATION_INSTANCE_DELETED {
                let action = config
                    .policy(RetryState::RegistrationAtDrop)
                    .failure(&mut state.registration_failures)?;
                if matches!(action, opening::Action::Warning) {
                    state.registration_warning = true;
                    effects.push(Effect::Health(HealthEvent::ServiceTypeRegistrationWarning));
                } else if matches!(action, opening::Action::Drop) {
                    let mode = state.close_mode.unwrap();
                    finish_close(&mut state, &mut effects);
                    semantic_reply(&state, mode, &mut effects);
                    return Ok(changed(state, effects, true));
                }
                return Ok(changed(state, effects, false));
            }
            let mode = state.close_mode.unwrap();
            finish_close(&mut state, &mut effects);
            semantic_reply(&state, mode, &mut effects);
            Ok(changed(state, effects, true))
        }
        Kind::CompleteClose => {
            let event: CloseCompletion = from_slice(&work.bytes).map_err(invalid)?;
            let Some(current) = current else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            if current.phase != Phase::Closing
                || current.close_mode == Some(CloseMode::Obliterate)
                || current.restart_waits_for_host()
                || !current.body.replica.up
                || event.replica.id != current.body.replica.id
                || event.replica.instance != current.body.replica.instance
                || event.unit.current.older_than(current.body.unit.current)
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            if current.body.service.stateful
                && (event.unit != current.body.unit
                    || event.replica.node != current.body.replica.node
                    || event.replica.current_role
                        != if current.body.service.persisted {
                            NativeReplicaRole::None
                        } else {
                            current.body.replica.current_role
                        })
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let mut state = current.clone();
            let mode = state.close_mode.unwrap();
            let mut effects = Vec::new();
            if event.error == 0 {
                if matches!(
                    mode,
                    CloseMode::Close | CloseMode::Drop | CloseMode::Abort | CloseMode::Deactivate
                ) && state.runtime.is_some()
                    && state.usage.is_some()
                {
                    if let Some(peer) = &mut state.peer_creation {
                        peer.close_completed = peer.close_started_open;
                    }
                }
                if config
                    .policy(if state.local_deleted {
                        RetryState::Deleting
                    } else {
                        RetryState::Closing
                    })
                    .clear(state.close_failures)
                {
                    effects.push(Effect::Health(HealthEvent::ClearCloseWarning));
                }
                if mode == CloseMode::Restart {
                    return reopen(state, work.id, effects, config);
                }
                finish_close(&mut state, &mut effects);
                semantic_reply(&state, mode, &mut effects);
                return Ok(changed(state, effects, true));
            }
            if event.error == APPLICATION_HOST_CRASH && mode == CloseMode::Restart {
                // Retain the host identity until an independent Hosting event.
                state.last_retry_error = APPLICATION_HOST_CRASH;
            } else if event.error == APPLICATION_HOST_CRASH {
                if let Some(registration) = state.runtime.take() {
                    effects.push(Effect::ReleaseRegistration(registration));
                }
                state.registration_failures = 0;
                state.registration_warning = false;
            }
            let action = config
                .policy(if state.local_deleted {
                    RetryState::Deleting
                } else {
                    RetryState::Closing
                })
                .failure(&mut state.close_failures)?;
            if matches!(action, opening::Action::Warning) {
                state.close_warning = true;
                effects.push(Effect::Health(HealthEvent::CloseWarning));
            } else if matches!(action, opening::Action::Drop) {
                // Native error helper calls StartClose directly, not the RA
                // CanClose wrapper. RAP Abort is sent by the next close retry.
                if state.restart_waits_for_host() {
                    if let Some(registration) = state.runtime.take() {
                        effects.push(Effect::ReleaseRegistration(registration));
                    }
                }
                start_close_inner(
                    &mut state,
                    CloseMode::ForceAbort,
                    work.id,
                    &mut effects,
                    false,
                );
                semantic_reply(&state, mode, &mut effects);
                return Ok(changed(state, effects, true));
            }
            Ok(changed(state, effects, false))
        }
        Kind::HostDown => {
            let event: HostDown = from_slice(&work.bytes).map_err(invalid)?;
            let Some(current) = current else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            if current.phase == Phase::Closed
                || !current
                    .runtime
                    .as_ref()
                    .is_some_and(|r| r.host == event.host)
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            if current.phase == Phase::Opening {
                return opening::runtime_failure(
                    current.clone(),
                    APPLICATION_HOST_CRASH,
                    ProxyErrorDetail::default(),
                    config,
                );
            }
            let mut state = current.clone();
            let mut effects = Vec::new();
            start_close(&mut state, CloseMode::AppHostDown, work.id, &mut effects);
            Ok(changed(state, effects, true))
        }
        Kind::RetryClose => {
            if !admission.owner_ready {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            let Some(state) = current.filter(|s| s.phase == Phase::Closing) else {
                return Ok(Transition::ignored(Disposition::IgnoredPending));
            };
            let mut effects = Vec::new();
            close_retry(state, &mut effects);
            Ok(Transition {
                update: Update::None,
                effects,
                disposition: Disposition::Applied,
            })
        }
        Kind::RetryReport => {
            if !admission.owner_ready {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            let Some(current) = current.filter(|s| s.fm_stage != FmStage::None && !s.local_deleted)
            else {
                return Ok(Transition::ignored(Disposition::IgnoredPending));
            };
            let mut state = current.clone();
            state.report_sequence = state
                .report_sequence
                .checked_add(1)
                .ok_or(Failure::Capacity)?;
            let effects = vec![Effect::ReplicaUp(Box::new(report(&state)))];
            Ok(changed(state, effects, false))
        }
        Kind::ReplicaUpReply { initial, .. } => {
            // The worker rechecks the sender and its receive generation under the view lock.
            if !admission.owner_ready {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            let body: ReplicaUp = from_slice(&work.bytes).map_err(invalid)?;
            let dropped = !body.dropped.0.is_empty();
            let info = body
                .replicas
                .0
                .first()
                .or_else(|| body.dropped.0.first())
                .unwrap();
            let Some(current) = current else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            if body.from_fmm
                && !initial
                && (current.phase != Phase::Closed
                    || current.fm_stage != FmStage::ReplicaDropped
                    || current.report_sequence == 0
                    || report(current).dropped.0.first() != Some(info))
            {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            if info.replicas.0.len() != 1 {
                return Err(Failure::Unsupported("one local replica per FT is enabled"));
            }
            let replica = &info.replicas.0[0].description;
            if replica.id != current.body.replica.id {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            if current.body.service.stateful {
                if !current.fm_primary
                    && !current.peer_terminal_report()
                    && !(*initial && current.recovered_secondary.is_some())
                {
                    return Err(Failure::Unsupported(
                        "local stateful terminal-report ACK is gated",
                    ));
                }
                // Initial discovery tracks the sent FT in PendingUpload, not
                // in the live report sequence of a newly loaded tombstone.
                if current.phase != Phase::Closed
                    || (!*initial
                        && !matches!(
                            current.fm_stage,
                            FmStage::ReplicaDown | FmStage::ReplicaDropped
                        )
                        && current.report_sequence == 0)
                    || info.unit != current.body.unit
                    || replica.node != current.body.replica.node
                    || replica.instance != current.body.replica.instance
                    || replica.up
                    || ((dropped || current.fm_stage == FmStage::ReplicaDropped)
                        && replica.state != NativeReplicaState::Dropped)
                {
                    return Ok(Transition::ignored(Disposition::IgnoredStale));
                }
                if info.service != current.body.service {
                    return Err(Failure::Unsupported(
                        "stateful terminal-report description changes are gated",
                    ));
                }
            }
            let mut state = current.clone();
            let mut effects = Vec::new();
            // Same directly required helper as Add. Delayed acknowledgments may
            // carry an older description; ineligible update is not ack rejection.
            let description_changed = description::update(&mut state, &info.service, &mut effects);
            if (state.fm_stage == FmStage::ReplicaDropped
                && replica.state == NativeReplicaState::Dropped)
                || (state.fm_stage == FmStage::ReplicaDown
                    && !replica.up
                    && replica.instance == state.body.replica.instance)
            {
                state.fm_stage = FmStage::None;
            }
            let before = state.clone();
            let started = if dropped {
                start_close(&mut state, CloseMode::ForceDelete, work.id, &mut effects)
            } else if state.phase == Phase::Closed && replica.state == NativeReplicaState::Dropped {
                start_close(&mut state, CloseMode::Delete, work.id, &mut effects)
            } else {
                false
            };
            let durable = description_changed || (started && state != before);
            Ok(changed(state, effects, durable))
        }
        _ => unreachable!("non-lifecycle command"),
    }
}
