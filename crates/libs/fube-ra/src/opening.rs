//! Native stateless creation policy. Source decisions and evidence classes:
//! SpecResearch.md and docs/cluster/RaStatelessOpening.md.
use super::*;
use crate::protocol::{NativeReplicaRole, NativeReplicaState};

const fn hr(value: u32) -> i64 {
    value as i32 as i64
}
pub const HOSTING_SERVICE_TYPE_NOT_REGISTERED: i64 = hr(0x80071bd2);
pub const HOSTING_DEPLOYMENT_IN_PROGRESS: i64 = hr(0x80071d34);
pub const HOSTING_ACTIVATION_IN_PROGRESS: i64 = hr(0x80071d35);
pub const HOSTING_APPLICATION_VERSION_MISMATCH: i64 = hr(0x80071d2c);
pub const HOSTING_PACKAGE_VERSION_MISMATCH: i64 = hr(0x80071d2b);
pub const HOSTING_REGISTRATION_VERSION_MISMATCH: i64 = hr(0x80071d2a);
pub const HOSTING_RUNTIME_NOT_REGISTERED: i64 = hr(0x80071d30);
pub const HOSTING_NOT_FOUND: i64 = hr(0x80071cf0);
pub const HOSTING_SERVICE_TYPE_DISABLED: i64 = hr(0x80071d33);
pub const APPLICATION_INSTANCE_DELETED: i64 = hr(0x80071cca);
pub const PROXY_STATE_CHANGED_ON_DATA_LOSS: i64 = hr(0x80071d28);
pub const ABORT: NativeProxyFlags = NativeProxyFlags::ABORT;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    pub warning: i32,
    pub drop: i32,
    pub restart: i32,
    pub error: i32,
}
impl RetryPolicy {
    pub const fn registration() -> Self {
        Self {
            warning: i32::MAX,
            drop: i32::MAX,
            restart: i32::MAX,
            error: i32::MAX,
        }
    }
    pub const fn open() -> Self {
        Self {
            warning: 10,
            drop: 40,
            ..Self::registration()
        }
    }
    pub fn read(mut get: impl FnMut(Threshold) -> i32) -> Self {
        Self {
            warning: get(Threshold::Warning),
            drop: get(Threshold::Drop),
            restart: get(Threshold::Restart),
            error: get(Threshold::Error),
        }
    }
    pub fn failure(self, count: &mut u64) -> Result<Action> {
        *count = count.checked_add(1).ok_or(Failure::Capacity)?;
        if *count > i32::MAX as u64 {
            return Err(Failure::Capacity);
        }
        Ok(if i128::from(*count) == i128::from(self.warning) {
            Action::Warning
        } else if i128::from(*count) == i128::from(self.drop) {
            Action::Drop
        } else {
            Action::None
        }) // Restart/error actions are not consumed by these native handlers.
    }
    pub fn clear(self, count: u64) -> bool {
        i128::from(count) >= i128::from(self.warning) || i128::from(count) >= i128::from(self.error)
    }
    pub fn flags(self, count: u64) -> NativeProxyFlags {
        if i128::from(count) == i128::from(self.drop) - 1 {
            ABORT
        } else {
            NativeProxyFlags::NONE
        }
    }
}
pub enum Action {
    None,
    Warning,
    Drop,
}

/// Trusted ProxyErrorCode detail, not a newly enabled proxy wire codec.
pub use fube_core::protocol::NativeApiDescription as ApiNameDescription;
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyErrorDetail {
    pub message: String,
    pub api: ApiNameDescription,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpeningHealthReport {
    pub event: HealthEvent,
    pub error: i64,
    pub detail: ProxyErrorDetail,
}
fn health(event: HealthEvent, error: i64, detail: ProxyErrorDetail) -> Effect {
    Effect::OpeningHealth(Box::new(OpeningHealthReport {
        event,
        error,
        detail,
    }))
}
pub fn registration_retryable(error: i64) -> bool {
    // Hosting.FindServiceTypeRegistrationErrorList.cpp:35-65: closed allowlist.
    matches!(
        error,
        HOSTING_DEPLOYMENT_IN_PROGRESS
            | HOSTING_ACTIVATION_IN_PROGRESS
            | HOSTING_SERVICE_TYPE_NOT_REGISTERED
            | HOSTING_NOT_FOUND
            | HOSTING_APPLICATION_VERSION_MISMATCH
            | HOSTING_PACKAGE_VERSION_MISMATCH
            | HOSTING_REGISTRATION_VERSION_MISMATCH
            | HOSTING_RUNTIME_NOT_REGISTERED
    )
}
pub(super) fn dispose(event: &RegistrationCompletion) -> Vec<Effect> {
    let mut effects = Vec::new();
    if event.error == 0
        || (event.error == HOSTING_REGISTRATION_VERSION_MISMATCH
            && !event.registration.host.is_empty())
    {
        effects.push(Effect::ReleaseRegistration(event.registration.clone()));
        if event.usage_acquired {
            effects.push(Effect::ReleaseUsage {
                acquisition: event.lookup,
            });
        }
    }
    effects
}
pub(super) fn adopt_usage(
    state: &mut EntityState,
    event: &RegistrationCompletion,
    effects: &mut Vec<Effect>,
) -> Result<()> {
    match (state.usage, event.usage_acquired) {
        (None, true) => state.usage = Some(event.lookup),
        (Some(_), false) => {}
        (Some(_), true) => effects.push(Effect::ReleaseUsage {
            acquisition: event.lookup,
        }),
        _ => {
            return Err(Failure::Admission(
                "registration must transfer required usage or retain existing lease",
            ))
        }
    }
    Ok(())
}
pub(super) fn release_usage(state: &mut EntityState, effects: &mut Vec<Effect>) {
    if let Some(acquisition) = state.usage.take() {
        effects.push(Effect::ReleaseUsage { acquisition });
    }
}
fn fail(state: &mut EntityState, error: i64, effects: &mut Vec<Effect>) {
    // FailoverUnit.cpp:5212-5235,5610-5657: capture reply before cleanup.
    let captured = state.body.clone();
    state.phase = Phase::Closed;
    state.service_description_pending = false;
    state.open_failures = 0;
    state.registration_failures = 0;
    state.registration_warning = false;
    state.last_retry_error = 0;
    state.close_mode = None;
    state.fm_stage = FmStage::None;
    state.cleanup_pending = state.local_deleted;
    let replica = lifecycle::canonical(state, true);
    lifecycle::mutate_body(state, |body| body.replica = replica);
    if let Some(registration) = state.runtime.take() {
        effects.push(Effect::ReleaseRegistration(registration));
    }
    release_usage(state, effects);
    effects.push(Effect::Health(HealthEvent::Close));
    effects.push(peer::creation_reply(state, &captured, error));
    if state.peer_creation.is_some() {
        effects.push(Effect::StatefulClosePending {
            body: state.body.clone(),
            mode: CloseMode::Drop,
        });
    }
}
pub(super) fn registration_success(event: &RegistrationCompletion) -> bool {
    event.error == 0
        || (event.error == HOSTING_REGISTRATION_VERSION_MISMATCH
            && !event.registration.host.is_empty()
            && (!event.upgrade_present || event.required_upgrade <= event.version.instance))
}
fn fail_registration(state: &mut EntityState, error: i64, effects: &mut Vec<Effect>) {
    if state.runtime.is_none() && state.usage.is_none() {
        if let Some(peer) = &mut state.peer_creation {
            peer.registration_error = Some(error);
        }
    }
    fail(state, error, effects);
}
fn reopening(state: &EntityState) -> bool {
    state.body.service.persisted && state.body.replica.state == NativeReplicaState::StandBy
}

fn policy(state: &EntityState, config: &NativeConfig) -> RetryPolicy {
    config.policy(if reopening(state) {
        RetryState::Reopening
    } else {
        RetryState::Opening
    })
}

pub(super) fn request(state: &EntityState, config: &NativeConfig) -> Effect {
    match &state.runtime {
        Some(registration) => Effect::RuntimeOpen {
            token: state.open_token,
            body: state.body.clone(),
            registration: registration.clone(),
            flags: policy(state, config).flags(state.open_failures),
        },
        None => Effect::Open {
            token: state.open_token,
            lookup: 0,
            body: state.body.clone(),
            usage: state.usage,
        },
    }
}

pub(super) fn registered(
    mut state: EntityState,
    event: RegistrationCompletion,
    config: &NativeConfig,
) -> Result<Transition> {
    let mut effects = Vec::new();
    // ReconfigurationAgent.cpp:986-1033: use returned version when no upgrade
    // entry exists or its instance is no greater than the returned candidate.
    let success = registration_success(&event);
    if success {
        if event.usage_error != 0 && state.usage.is_none() {
            if event.usage_acquired {
                return Err(Failure::Admission(
                    "failed usage increment cannot transfer usage",
                ));
            }
            effects.push(Effect::ReleaseRegistration(event.registration));
            return Ok(lifecycle::changed(state, effects, false));
        }
        adopt_usage(&mut state, &event, &mut effects)?;
        if config
            .policy(RetryState::Registration)
            .clear(state.registration_failures)
        {
            effects.push(health(
                HealthEvent::ClearServiceTypeRegistrationWarning,
                0,
                ProxyErrorDetail::default(),
            ));
        }
        state.registration_failures = 0;
        state.registration_warning = false;
        state.last_retry_error = 0;
        lifecycle::mutate_body(&mut state, |body| {
            body.service.version = event.version.clone();
            body.replica.version = event.version;
        });
        state.runtime = Some(event.registration);
        effects.push(request(&state, config));
        return Ok(lifecycle::changed(state, effects, false));
    }
    effects.extend(dispose(&event));
    state.last_retry_error = event.error;
    let existing = reopening(&state);
    if registration_retryable(event.error)
        || (existing && event.error != APPLICATION_INSTANCE_DELETED)
    {
        match config
            .policy(RetryState::Registration)
            .failure(&mut state.registration_failures)?
        {
            Action::Warning => {
                state.registration_warning = true;
                effects.push(health(
                    HealthEvent::ServiceTypeRegistrationWarning,
                    event.error,
                    ProxyErrorDetail {
                        message: event.error_message,
                        ..ProxyErrorDetail::default()
                    },
                ));
            }
            Action::Drop => fail_registration(&mut state, event.error, &mut effects),
            Action::None => {}
        }
    } else {
        fail_registration(&mut state, event.error, &mut effects);
    }
    // Losing an existing persisted replica requires a durable terminal write.
    let durable = existing && state.phase == Phase::Closed;
    Ok(lifecycle::changed(state, effects, durable))
}
pub(super) fn runtime_failure(
    mut state: EntityState,
    error: i64,
    detail: ProxyErrorDetail,
    config: &NativeConfig,
) -> Result<Transition> {
    state.last_retry_error = error;
    let mut effects = Vec::new();
    match policy(&state, config).failure(&mut state.open_failures)? {
        Action::Drop => {
            if error != APPLICATION_HOST_CRASH && state.runtime.is_some() && state.usage.is_some() {
                if let Some(peer) = &mut state.peer_creation {
                    peer.open_error = Some(error);
                }
            }
            fail(&mut state, error, &mut effects);
        }
        Action::Warning => effects.push(health(HealthEvent::OpenWarning, error, detail)),
        Action::None => {}
    }
    if error == APPLICATION_HOST_CRASH && state.phase == Phase::Opening {
        effects.push(Effect::ReleaseRegistration(
            state.runtime.take().expect("matched registration"),
        ));
        state.registration_failures = 0;
        state.registration_warning = false;
    }
    Ok(lifecycle::changed(state, effects, true))
}
pub(super) fn complete(
    work: &Submission,
    current: Option<&EntityState>,
    config: &NativeConfig,
) -> Result<Transition> {
    let event: OpenCompletion =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid Open completion"))?;
    let Some(current) = current else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    let reopen = reopening(current);
    if current.phase != Phase::Opening
        || !current.body.replica.up
        || event.unit.current.older_than(current.body.unit.current)
        || event.replica.instance != current.body.replica.instance
        || reopen != matches!(work.kind, Kind::CompleteReopen)
        || reopen != (event.replica.state == NativeReplicaState::StandBy)
    {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    let retry = policy(current, config);
    let flags = retry.flags(current.open_failures);
    if current.runtime.is_none() || ((reopen || flags == ABORT) && event.flags != flags) {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    if current.body.service.stateful {
        if event.replica.node != current.body.replica.node
            || event.replica.id != current.body.replica.id
            || event.replica.current_role != current.body.replica.current_role
            || event.replica.previous_role != current.body.replica.previous_role
            || !event.replica.up
            || event.unit != current.body.unit
        {
            return Ok(Transition::ignored(Disposition::IgnoredStale));
        }
        if reopen {
            if (event.error == 0 || event.error == PROXY_STATE_CHANGED_ON_DATA_LOSS)
                && (!event.replica.service_endpoint.is_empty()
                    || event.replica.replication_endpoint.is_empty())
            {
                return Err(Failure::Admission(
                    "reopen requires only a replication endpoint",
                ));
            }
        } else if event.error == PROXY_STATE_CHANGED_ON_DATA_LOSS
            || (event.error == 0
                && (event.replica.state != NativeReplicaState::InBuild
                    || if current.body.replica.current_role == NativeReplicaRole::Primary {
                        event.replica.service_endpoint.is_empty()
                            || event.replica.replication_endpoint.is_empty()
                    } else if current.peer_creation.is_some() {
                        !event.replica.service_endpoint.is_empty()
                            || event.replica.replication_endpoint.is_empty()
                    } else {
                        !event.replica.service_endpoint.is_empty()
                    }))
        {
            return Err(Failure::Admission(
                "local Open requires exact initial role/endpoints without data-loss change",
            ));
        }
    }
    if event.error != 0 && event.error != PROXY_STATE_CHANGED_ON_DATA_LOSS {
        return runtime_failure(current.clone(), event.error, event.detail, config);
    }
    let mut state = current.clone();
    let mut effects = Vec::new();
    // Reopen completes OpenReplicator, not service role change or promotion.
    state.phase = Phase::Ready;
    lifecycle::mutate_body(&mut state, |body| {
        body.replica.state = if reopen {
            NativeReplicaState::StandBy
        } else if body.service.stateful && body.replica.current_role == NativeReplicaRole::Idle {
            NativeReplicaState::InBuild
        } else {
            NativeReplicaState::Ready
        };
        body.replica.service_endpoint = event.replica.service_endpoint;
        body.replica.replication_endpoint = event.replica.replication_endpoint;
    });
    if reopen && state.persisted_membership().is_some() {
        let local = &state.body.replica;
        let configuration = state.configuration.as_mut().expect("paired reopen");
        let member = configuration
            .replicas
            .0
            .iter_mut()
            .find(|r| r.node == local.node)
            .ok_or(Failure::Admission("missing local persisted member"))?;
        *member = local.clone();
    }
    if retry.clear(state.open_failures) {
        effects.push(health(
            HealthEvent::ClearOpenWarning,
            0,
            ProxyErrorDetail::default(),
        ));
    }
    state.open_failures = 0;
    state.last_retry_error = 0;
    if state.fm_primary {
        state.primary_deactivation = Some((state.body.unit.current, 0));
    }
    effects.push(if reopen {
        reply(&state.body, 0, false)
    } else {
        peer::creation_reply(&state, &state.body, 0)
    });
    Ok(lifecycle::changed(state, effects, true))
}
