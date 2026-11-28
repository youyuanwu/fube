use super::*;
use fube_core::protocol::{
    NativeProxyFlags, NativeReplicaRole, NativeReplicaState, NativeReplicatorOperation,
    NativeServiceOperation,
};

const DEMOTE_COMPLETED: i64 = 0x80071d24u32 as i32 as i64;
use fube_core::protocol::STATE_CHANGED_ON_DATA_LOSS as STATE_CHANGED;
const REPLICA_DOES_NOT_EXIST: i64 = 0x80071be8u32 as i32 as i64;
const MAX_REMOTE_TOMBSTONES: usize = 256;
#[derive(Clone, PartialEq, Eq)]
pub(super) struct AppliedConfiguration {
    epoch: Epoch,
    revision: u64,
    current: NativeReplicaSetConfiguration,
    previous: Option<NativeReplicaSetConfiguration>,
    observations: Vec<NativeReplicaDescriptor>,
}

pub(super) struct Pending {
    pub(super) cancel: Cancellation,
    sequence: u64,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum RemotePhase {
    Building,
    Ready,
    CleanupRequired,
    Retryable,
    Retired,
    Dropped,
}
pub(super) struct Remote {
    pub(super) descriptor: w::Replica,
    phase: RemotePhase,
    pub(super) busy: bool,
    pub(super) cancel: Cancellation,
    pub(super) sequence: u64,
}
impl Remote {
    pub(super) fn building(&self) -> bool {
        self.busy && self.phase == RemotePhase::Building
    }
}

impl Registry {
    pub(super) fn validate_control(&self, action: &str, request: &w::ProxyRequest) -> Result<()> {
        let empty_runtime = matches!(
            action,
            "UpdateConfiguration" | "ReplicatorBuildIdleReplica" | "ReplicatorRemoveIdleReplica"
        );
        if (empty_runtime && !request.runtime.is_empty())
            || (!empty_runtime && request.runtime != self.current.snapshot().runtime.id)
            || !request.service.name.is_empty()
            || !request.service.application.is_empty()
            || !request.service.service_type.name.is_empty()
            || request.service.stateful
            || request.service.persisted
            || request.service.group
            || request.remote.0.len() > MAX_REPLICA_SET_SIZE
            || request.unit.current.configuration < 0
            || request.unit.current.data_loss < 0
            || (request.unit.current.configuration == 0 && request.unit.current.data_loss != 0)
        {
            return Err(Error::Protocol("invalid native stateful control context"));
        }
        let valid_shape = match action {
            "UpdateConfiguration" => {
                request
                    .flags
                    .difference(NativeProxyFlags::END_RECONFIGURATION | NativeProxyFlags::CATCH_UP)
                    .is_empty()
                    && !request.remote.0.is_empty()
            }
            "ReplicatorBuildIdleReplica" | "ReplicatorRemoveIdleReplica" => {
                request.flags.is_empty() && request.remote.0.len() == 1
            }
            _ => request.flags.is_empty() && request.remote.0.is_empty(),
        };
        if !valid_shape {
            return Err(Error::Protocol(
                "invalid stateful action flags/replica vector",
            ));
        }
        Ok(())
    }

    pub(super) async fn control(
        &self,
        unit: &Arc<Unit>,
        action: &str,
        request: w::ProxyRequest,
    ) -> Result<()> {
        {
            let state = unit.state.lock().unwrap();
            if stale(&state.request, &request) || !state.valid.load(Ordering::Acquire) {
                return Ok(());
            }
            if state.request.local.instance < request.local.instance {
                return Err(Error::Protocol(
                    "stateful control overlaps newer local incarnation",
                ));
            }
            let status = state.status.lock().unwrap();
            if status.lifecycle != ReplicaLifecycle::Open {
                return Ok(());
            }
        }
        match action {
            "ProxyReplicaEndpointUpdatedReply" => {
                let mut state = unit.state.lock().unwrap();
                let status = state.status.lock().unwrap();
                let matches = request.local.id == state.request.local.id
                    && request.local.instance == state.request.local.instance
                    && role(request.local.current_role)? == status.current_role
                    && request.local.service_endpoint == status.service_address;
                drop(status);
                if matches {
                    if let Some(pending) = state.endpoint_pending.take() {
                        pending.cancel();
                    }
                }
                Ok(())
            }
            "ReplicatorBuildIdleReplica" => self.build(unit, request).await,
            "ReplicatorRemoveIdleReplica" => self.remove(unit, request, true, None).await,
            "CancelCatchupReplicaSet" => self.cancel_catch_up(unit, request).await,
            "UpdateConfiguration" => self.reconfigure(unit, request).await,
            "ReplicatorGetStatus" | "ReplicatorUpdateEpochAndGetStatus" => {
                let Ok(_gate) = unit.gate.clone().try_acquire_owned() else {
                    return Ok(());
                };
                let (replicator, cancel) = participants(unit)?;
                let mut failed_api =
                    NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::UpdateEpoch);
                let mut revision = primary_fence(unit);
                let result = async {
                    if action == "ReplicatorUpdateEpochAndGetStatus" {
                        if !self.admit_epoch(unit, &request)? {
                            return Err(Error::Closed);
                        }
                        revision = primary_fence(unit);
                        self.update_epoch(unit, &replicator, &cancel).await?;
                    }
                    failed_api =
                        NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::GetStatus);
                    self.progress(unit, replicator).await
                }
                .await;
                if matches!(result, Err(Error::Closed)) {
                    return Ok(());
                }
                let mut response = request;
                if let Ok(progress) = &result {
                    response.local.first_lsn = progress.first;
                    response.local.last_lsn = progress.last;
                }
                self.reply_guarded(
                    unit,
                    if action == "ReplicatorGetStatus" {
                        ProxyReplyKind::GetStatus
                    } else {
                        ProxyReplyKind::UpdateEpochAndGetStatus
                    },
                    response,
                    result.err(),
                    ReplyControl {
                        api: Some(failed_api),
                        revision: Some(revision),
                    },
                )
                .await
            }
            _ => Err(Error::Protocol("unsupported stateful control")),
        }
    }

    fn admit_epoch(&self, unit: &Unit, request: &w::ProxyRequest) -> Result<bool> {
        let mut state = unit.state.lock().unwrap();
        if stale(&state.request, request) || !state.valid.load(Ordering::Acquire) {
            return Ok(false);
        }
        let epoch = api_epoch(&request.unit.current);
        if epoch == Epoch::INVALID {
            return Err(Error::Protocol("invalid stateful current epoch"));
        }
        if state
            .cancellation_epoch
            .is_some_and(|cancelled| epoch <= cancelled)
        {
            return Ok(false);
        }
        if epoch > api_epoch(&state.request.unit.current) {
            advance(&state.full_revision)?;
            if epoch.primary() != api_epoch(&state.request.unit.current).primary() {
                advance(&state.primary_revision)?;
            }
            state.cancellation_epoch = None;
            let mut status = state.status.lock().unwrap();
            status.configuration_stage =
                if role(request.local.current_role)? == ReplicaRole::ActiveSecondary {
                    ConfigurationStage::PreWriteRevoke
                } else {
                    ConfigurationStage::CatchUp
                };
        }
        state.request.unit = request.unit.clone();
        state.request.local.current_role = request.local.current_role;
        state.request.local.previous_role = request.local.previous_role;
        if let Some(reporting) = &state.reporting {
            reporting.update(&state.request);
        }
        let mut status = state.status.lock().unwrap();
        status.current_epoch = epoch;
        status.previous_epoch = api_epoch(&request.unit.previous);
        status.current_role = role(request.local.current_role)?;
        Ok(true)
    }

    async fn update_epoch(
        &self,
        unit: &Unit,
        replicator: &Arc<dyn IPrimaryReplicator>,
        cancel: &Cancellation,
    ) -> Result<()> {
        let epoch = {
            let mut state = unit.state.lock().unwrap();
            let epoch = api_epoch(&state.request.unit.current).primary();
            if epoch <= state.last_primary_epoch {
                return Ok(());
            }
            if !state.valid.load(Ordering::Acquire)
                || state.status.lock().unwrap().lifecycle != ReplicaLifecycle::Open
                || state.role_changing
                || state.configuring
                || state.removing
                || state.remotes.values().any(|remote| remote.busy)
            {
                return Err(Error::Closed);
            }
            state.role_changing = true;
            state.error_api =
                NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::UpdateEpoch);
            state.replicator_operation = NativeReplicatorOperation::UPDATE_EPOCH;
            epoch
        };
        let replicator = replicator.clone();
        let operation_cancel = cancel.clone();
        let result = self
            .complete(async move { replicator.update_epoch(epoch, operation_cancel).await })
            .await;
        let mut state = unit.state.lock().unwrap();
        state.role_changing = false;
        if !state.valid.load(Ordering::Acquire) || cancel.is_cancelled() {
            return Err(Error::Closed);
        }
        if result.is_ok() {
            state.last_primary_epoch = epoch;
        }
        state.replicator_operation = NativeReplicatorOperation::NONE;
        result
    }

    pub(super) async fn progress(
        &self,
        unit: &Unit,
        replicator: Arc<dyn IPrimaryReplicator>,
    ) -> Result<ReplicationProgress> {
        let native = {
            let mut state = unit.state.lock().unwrap();
            if state.role_changing
                || state.configuring
                || state.remotes.values().any(|remote| remote.busy)
            {
                return Err(Error::Closed);
            }
            state.role_changing = true;
            state.error_api =
                NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::GetStatus);
            state.native.clone()
        };
        let progress = self
            .complete(async move {
                if let Some(native) = native {
                    if let Some(source) = native.progress_source()? {
                        let progress = source.sample_progress()?;
                        native.validate()?;
                        return Ok(progress);
                    }
                }
                // Generic SDK implementations need only the separate getters.
                let last = replicator.get_current_progress()?;
                let first = replicator.get_catch_up_capability()?;
                Ok(ReplicationProgress { first, last })
            })
            .await;
        unit.state.lock().unwrap().role_changing = false;
        let progress = progress?;
        progress.ensure_initialized()?;
        let mut state = unit.state.lock().unwrap();
        if !state.valid.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        state.status.lock().unwrap().progress = progress;
        state.progress_initialized = true;
        Ok(progress)
    }

    async fn reconfigure(&self, unit: &Arc<Unit>, request: w::ProxyRequest) -> Result<()> {
        // A membership update is compatible with an existing catch-up wait,
        // but cannot launch a second wait or run configuration callbacks twice.
        let requested = role(request.local.current_role)?;
        let pending = {
            let state = unit.state.lock().unwrap();
            if state.catch_up_operation.is_some() {
                let status = state.status.lock().unwrap();
                if status.service_role != requested || status.replicator_role != requested {
                    return Ok(());
                }
                true
            } else {
                false
            }
        };
        if pending {
            if !self.admit_epoch(unit, &request)? {
                return Ok(());
            }
            let Ok(_configuration) = unit.configuration_gate.clone().try_acquire_owned() else {
                return Ok(());
            };
            let (replicator, cancel) = participants(unit)?;
            let revision = full_fence(unit);
            let result = self
                .configuration(unit, &replicator, &request, false, &cancel)
                .await;
            if cancel.is_cancelled() || matches!(result, Err(Error::Closed)) {
                return Ok(());
            }
            let mut response = request;
            response.flags = NativeProxyFlags::NONE;
            #[cfg(test)]
            {
                let hook = self.configuration_reply_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook.reached.notify_one();
                    hook.release.notified().await;
                }
            }
            return self
                .reply_guarded(
                    unit,
                    ProxyReplyKind::UpdateConfiguration,
                    response,
                    result.err(),
                    ReplyControl {
                        api: Some(NativeApi::new(
                            NativeInterfaceName::Replicator,
                            NativeApiName::UpdateCatchupConfiguration,
                        )),
                        revision: Some(revision),
                    },
                )
                .await;
        }
        let Ok(_gate) = unit.gate.clone().try_acquire_owned() else {
            return Ok(());
        };
        let same_epoch = {
            let state = unit.state.lock().unwrap();
            api_epoch(&state.request.unit.current) == api_epoch(&request.unit.current)
        };
        if !self.admit_epoch(unit, &request)? {
            return Ok(());
        }
        if !matches!(
            requested,
            ReplicaRole::Primary | ReplicaRole::ActiveSecondary
        ) {
            return Ok(());
        }
        let (replicator, cancel) = participants(unit)?;
        let (old_service, old_replicator) = {
            let state = unit.state.lock().unwrap();
            let status = state.status.lock().unwrap();
            (status.service_role, status.replicator_role)
        };
        let revision = full_fence(unit);
        let (data_loss_reported, late_catch_up, completed_catch_up) = {
            let state = unit.state.lock().unwrap();
            let status = state.status.lock().unwrap();
            let primary = requested == ReplicaRole::Primary
                && old_service == requested
                && old_replicator == requested
                && !request
                    .flags
                    .contains(NativeProxyFlags::END_RECONFIGURATION);
            (
                primary
                    && same_epoch
                    && request.flags.contains(NativeProxyFlags::CATCH_UP)
                    && status.catch_up == CatchUpResult::DataLossReported,
                primary
                    && request.flags.contains(NativeProxyFlags::CATCH_UP)
                    && status.configuration_stage == ConfigurationStage::Current,
                primary
                    && same_epoch
                    && request.flags.contains(NativeProxyFlags::CATCH_UP)
                    && status.catch_up == CatchUpResult::Completed,
            )
        };
        if late_catch_up {
            return Ok(());
        }
        if data_loss_reported {
            return self
                .reply_guarded(
                    unit,
                    ProxyReplyKind::UpdateConfiguration,
                    request,
                    Some(Error::Remote {
                        code: STATE_CHANGED,
                        message: "state changed on data loss".into(),
                    }),
                    ReplyControl {
                        api: Some(NativeApi::default()),
                        revision: Some(revision),
                    },
                )
                .await;
        }
        if completed_catch_up {
            let (current, previous, observations) = project(&request)?;
            let receipt = AppliedConfiguration {
                epoch: api_epoch(&request.unit.current),
                revision: revision.1,
                current,
                previous: Some(previous),
                observations,
            };
            let unchanged =
                unit.state.lock().unwrap().applied_configuration.as_ref() == Some(&receipt);
            let result = if unchanged {
                Ok(())
            } else {
                self.configuration(unit, &replicator, &request, false, &cancel)
                    .await
            };
            if matches!(result, Err(Error::Closed)) {
                return Ok(());
            }
            return self
                .reply_guarded(
                    unit,
                    ProxyReplyKind::UpdateConfiguration,
                    request,
                    result.err(),
                    ReplyControl {
                        api: Some(NativeApi::new(
                            NativeInterfaceName::Replicator,
                            NativeApiName::UpdateCatchupConfiguration,
                        )),
                        revision: Some(revision),
                    },
                )
                .await;
        }
        // Native API admission blocks actual replicator ChangeRole while Build
        // runs. Ordinary role transitions do not implicitly cancel those builds.
        if old_replicator != requested
            && unit.state.lock().unwrap().remotes.values().any(|r| r.busy)
        {
            return Ok(());
        }
        let mut failed_api = NativeApi::default();
        let result = async {
            if requested == ReplicaRole::ActiveSecondary && old_replicator == ReplicaRole::Primary {
                {
                    let state = unit.state.lock().unwrap();
                    let mut status = state.status.lock().unwrap();
                    status.catch_up = CatchUpResult::NotStarted;
                    // Only a newer native epoch can enter PreWriteRevoke.
                    // A retry must not undo an already completed revocation.
                }
                failed_api = NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::UpdateCatchupConfiguration,
                );
                self.configuration(unit, &replicator, &request, false, &cancel)
                    .await?;
                failed_api = NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::CatchupReplicaSet,
                );
                self.catch_up(unit, &replicator, ReplicaSetQuorumMode::All, true, &cancel)
                    .await?;
                failed_api =
                    NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::UpdateEpoch);
                self.update_epoch(unit, &replicator, &cancel).await?;
                failed_api = NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::UpdateCatchupConfiguration,
                );
                self.configuration(unit, &replicator, &request, false, &cancel)
                    .await?;
                failed_api = NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::CatchupReplicaSet,
                );
                self.catch_up(unit, &replicator, ReplicaSetQuorumMode::All, false, &cancel)
                    .await?;
                let changed = self
                    .change_role(
                        unit,
                        requested,
                        api_epoch(&request.unit.current).primary(),
                        cancel.clone(),
                    )
                    .await;
                failed_api = role_failure_api(unit, requested);
                changed?;
                {
                    let state = unit.state.lock().unwrap();
                    state.status.lock().unwrap().configuration_stage = ConfigurationStage::Current;
                }
                failed_api =
                    NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::GetStatus);
                self.progress(unit, replicator.clone()).await?;
            } else if requested == ReplicaRole::Primary
                && (old_replicator != ReplicaRole::Primary || old_service != ReplicaRole::Primary)
            {
                {
                    let mut state = unit.state.lock().unwrap();
                    state.ready = false;
                    state.status.lock().unwrap().catch_up = CatchUpResult::NotStarted;
                }
                self.promote(unit, &replicator, &request, &cancel, &mut failed_api)
                    .await?;
                failed_api = NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::UpdateCatchupConfiguration,
                );
                self.configuration(unit, &replicator, &request, false, &cancel)
                    .await?;
                failed_api = NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::CatchupReplicaSet,
                );
                self.catch_up(
                    unit,
                    &replicator,
                    ReplicaSetQuorumMode::Write,
                    false,
                    &cancel,
                )
                .await?;
            } else if requested == ReplicaRole::ActiveSecondary {
                let changed = self
                    .change_role(
                        unit,
                        requested,
                        api_epoch(&request.unit.current).primary(),
                        cancel.clone(),
                    )
                    .await;
                failed_api = role_failure_api(unit, requested);
                changed?;
                if request.flags.contains(NativeProxyFlags::CATCH_UP) {
                    failed_api =
                        NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::GetStatus);
                    self.progress(unit, replicator.clone()).await?;
                }
            } else if request
                .flags
                .contains(NativeProxyFlags::END_RECONFIGURATION)
            {
                failed_api = NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::UpdateCurrentConfiguration,
                );
                self.configuration(unit, &replicator, &request, true, &cancel)
                    .await?;
                let state = unit.state.lock().unwrap();
                let mut status = state.status.lock().unwrap();
                status.catch_up = CatchUpResult::Completed;
                status.configuration_stage = ConfigurationStage::Current;
            } else if request.flags.contains(NativeProxyFlags::CATCH_UP) {
                {
                    let state = unit.state.lock().unwrap();
                    let mut status = state.status.lock().unwrap();
                    status.catch_up = CatchUpResult::NotStarted;
                }
                failed_api =
                    NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::UpdateEpoch);
                self.update_epoch(unit, &replicator, &cancel).await?;
                failed_api = NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::UpdateCatchupConfiguration,
                );
                self.configuration(unit, &replicator, &request, false, &cancel)
                    .await?;
                failed_api = NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::CatchupReplicaSet,
                );
                self.catch_up(
                    unit,
                    &replicator,
                    ReplicaSetQuorumMode::Write,
                    false,
                    &cancel,
                )
                .await?;
            } else {
                let current = unit
                    .state
                    .lock()
                    .unwrap()
                    .status
                    .lock()
                    .unwrap()
                    .configuration_stage
                    == ConfigurationStage::Current;
                failed_api = NativeApi::new(
                    NativeInterfaceName::Replicator,
                    if current {
                        NativeApiName::UpdateCurrentConfiguration
                    } else {
                        NativeApiName::UpdateCatchupConfiguration
                    },
                );
                self.configuration(unit, &replicator, &request, current, &cancel)
                    .await?;
            }
            Ok(())
        }
        .await;
        if matches!(result, Err(Error::Closed))
            || cancel.is_cancelled()
            || unit.state.lock().unwrap().cancellation_epoch.is_some()
        {
            return Ok(());
        }
        let control_error =
            matches!(&result, Err(Error::Remote { code, .. }) if *code == STATE_CHANGED);
        self.reply_guarded(
            unit,
            ProxyReplyKind::UpdateConfiguration,
            request,
            result.err(),
            ReplyControl {
                api: Some(if control_error {
                    NativeApi::default()
                } else {
                    failed_api
                }),
                revision: Some(revision),
            },
        )
        .await
    }

    async fn promote(
        &self,
        unit: &Arc<Unit>,
        replicator: &Arc<dyn IPrimaryReplicator>,
        request: &w::ProxyRequest,
        cancel: &Cancellation,
        failed_api: &mut NativeApi,
    ) -> Result<()> {
        let epoch = api_epoch(&request.unit.current).primary();
        let old = unit
            .state
            .lock()
            .unwrap()
            .status
            .lock()
            .unwrap()
            .replicator_role;
        if old != ReplicaRole::Primary {
            *failed_api =
                NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::ChangeRole);
            {
                let mut state = unit.state.lock().unwrap();
                state.error_api =
                    NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::ChangeRole);
                state.replicator_operation = NativeReplicatorOperation::CHANGE_ROLE;
            }
            self.change_replicator_role(unit, ReplicaRole::Primary, epoch, cancel)
                .await?;
        }
        *failed_api = NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::UpdateEpoch);
        self.update_epoch(unit, replicator, cancel).await?;
        let service = unit
            .state
            .lock()
            .unwrap()
            .service
            .clone()
            .ok_or(Error::Closed)?;
        {
            let mut state = unit.state.lock().unwrap();
            state.error_api = NativeApi::new(
                NativeInterfaceName::StatefulServiceReplica,
                NativeApiName::ChangeRole,
            );
            state.operation = NativeServiceOperation::ChangeRole;
            state.operation_start = super::super::lifecycle::filetime();
        }
        *failed_api = NativeApi::new(
            NativeInterfaceName::StatefulServiceReplica,
            NativeApiName::ChangeRole,
        );
        let operation_cancel = cancel.clone();
        let changed = self
            .complete(async move {
                service
                    .change_role(ReplicaRole::Primary, operation_cancel)
                    .await
            })
            .await;
        unit.state.lock().unwrap().operation = NativeServiceOperation::None;
        let address = changed?;
        if address.is_empty() {
            return Err(Error::InvalidInput(
                "Primary returned empty service endpoint",
            ));
        }
        {
            let state = unit.state.lock().unwrap();
            let mut status = state.status.lock().unwrap();
            status.service_role = ReplicaRole::Primary;
            status.service_address = address;
        }
        self.notify_endpoint(unit, request).await?;
        let previous = api_epoch(&request.unit.previous);
        if previous != Epoch::INVALID && previous.data_loss_number != request.unit.current.data_loss
        {
            *failed_api =
                NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::OnDataLoss);
            if self.data_loss(unit, replicator, cancel).await? {
                {
                    let state = unit.state.lock().unwrap();
                    state.status.lock().unwrap().catch_up = CatchUpResult::DataLossReported;
                }
                self.progress(unit, replicator.clone()).await?;
                return Err(Error::Remote {
                    code: STATE_CHANGED,
                    message: "state changed on data loss".into(),
                });
            }
        }
        unit.state.lock().unwrap().ready = true;
        Ok(())
    }

    pub(super) async fn report_data_loss_fault(&self, unit: &Unit) -> Result<()> {
        let reporting = unit
            .state
            .lock()
            .unwrap()
            .reporting
            .clone()
            .ok_or(Error::Closed)?;
        reporting.fault(crate::FaultType::Transient).await?;
        Ok(())
    }

    pub(super) async fn data_loss(
        &self,
        unit: &Unit,
        replicator: &Arc<dyn IPrimaryReplicator>,
        cancel: &Cancellation,
    ) -> Result<bool> {
        {
            let mut state = unit.state.lock().unwrap();
            if state.role_changing
                || state.configuring
                || state.remotes.values().any(|remote| remote.busy)
            {
                return Err(Error::Closed);
            }
            state.role_changing = true;
            state.ready = false;
            state.error_api =
                NativeApi::new(NativeInterfaceName::Replicator, NativeApiName::OnDataLoss);
            state.replicator_operation = NativeReplicatorOperation::ON_DATA_LOSS;
        }
        let replicator = replicator.clone();
        let operation_cancel = cancel.clone();
        let result = self
            .complete(async move { replicator.on_data_loss(operation_cancel).await })
            .await;
        {
            let mut state = unit.state.lock().unwrap();
            state.role_changing = false;
            state.replicator_operation = NativeReplicatorOperation::NONE;
            if result.is_ok() && !cancel.is_cancelled() {
                state.ready = true;
            }
        }
        if result.is_err() && !cancel.is_cancelled() {
            self.report_data_loss_fault(unit).await?;
        }
        result
    }

    async fn configuration(
        &self,
        unit: &Unit,
        replicator: &Arc<dyn IPrimaryReplicator>,
        request: &w::ProxyRequest,
        current_only: bool,
        cancel: &Cancellation,
    ) -> Result<()> {
        let (current, previous, remotes) = project(request)?;
        let mut receipt = AppliedConfiguration {
            epoch: api_epoch(&request.unit.current),
            revision: 0,
            current: current.clone(),
            previous: (!current_only).then(|| previous.clone()),
            observations: remotes.clone(),
        };
        {
            let state = unit.state.lock().unwrap();
            let status = state.status.lock().unwrap();
            if status.replicator_role != ReplicaRole::Primary {
                return Err(Error::Closed);
            }
            for incoming in &remotes {
                if let Some(old) = status
                    .configuration
                    .iter()
                    .find(|r| r.node_id == incoming.node_id)
                {
                    if incoming.incarnation < old.incarnation
                        || (incoming.incarnation == old.incarnation
                            && ((old.ready
                                && request.remote.0.iter().any(|r| {
                                    r.node.id.0.as_slice() == incoming.node_id
                                        && matches!(
                                            r.state,
                                            NativeReplicaState::StandBy
                                                | NativeReplicaState::InBuild
                                        )
                                }))
                                || (!old.up && incoming.up)))
                    {
                        return Err(Error::Closed);
                    }
                }
            }
        }
        let revision = {
            let mut state = unit.state.lock().unwrap();
            if state.configuring
                || state.role_changing
                || !state.valid.load(Ordering::Acquire)
                || state.cancellation_epoch.is_some()
            {
                return Err(Error::Closed);
            }
            state.configuring = true;
            state.applied_configuration = None;
            state.error_api = NativeApi::new(
                NativeInterfaceName::Replicator,
                if current_only {
                    NativeApiName::UpdateCurrentConfiguration
                } else {
                    NativeApiName::UpdateCatchupConfiguration
                },
            );
            state.status.lock().unwrap().configuration = remotes;
            let revision = state.full_revision.load(Ordering::Acquire);
            receipt.revision = revision;
            revision
        };
        let revision_token = unit.state.lock().unwrap().full_revision.clone();
        let bound = super::binding::issue(
            unit,
            request,
            super::binding::IssueInput {
                kind: if current_only {
                    super::binding::NativeInvocationKind::CurrentConfiguration
                } else {
                    super::binding::NativeInvocationKind::CatchUpConfiguration
                },
                current: Some(current.clone()),
                previous: (!current_only).then(|| previous.clone()),
                replica: None,
                revision: (revision_token, revision),
                remote: None,
                cancellation: cancel.clone(),
            },
        )
        .and_then(|invocation| {
            super::binding::bind(invocation.clone(), replicator.clone())
                .map(|control| (invocation, control))
        });
        let result = match bound {
            Err(error) => Err(error),
            Ok((invocation, replicator)) => self
                .complete(async move {
                    if current_only {
                        replicator.update_current_replica_set_configuration(current.sdk()?)
                    } else {
                        replicator.update_catch_up_replica_set_configuration(
                            current.sdk()?,
                            previous.sdk()?,
                        )
                    }
                })
                .await
                .and_then(|()| invocation.validate()),
        };
        let mut state = unit.state.lock().unwrap();
        state.configuring = false;
        if cancel.is_cancelled()
            || !state.valid.load(Ordering::Acquire)
            || state.full_revision.load(Ordering::Acquire) != revision
            || state
                .cancellation_epoch
                .is_some_and(|epoch| api_epoch(&request.unit.current) <= epoch)
        {
            return Err(Error::Closed);
        }
        if result.is_ok() {
            // Native transfers accepted Ready idle owners into configuration
            // ownership without calling custom Remove. Retain the tombstone
            // to suppress delayed Build/RemoveIdle for that exact incarnation.
            for remote in state.remotes.values_mut() {
                let accepted = receipt.current.replicas.iter().any(|r| {
                    r.node_id == remote.descriptor.node.id.0.as_slice()
                        && r.incarnation == remote.descriptor.instance
                        && r.replica_id == remote.descriptor.id
                        && r.node_instance == remote.descriptor.node.instance
                }) || receipt.previous.as_ref().is_some_and(|pc| {
                    pc.replicas.iter().any(|r| {
                        r.node_id == remote.descriptor.node.id.0.as_slice()
                            && r.incarnation == remote.descriptor.instance
                            && r.replica_id == remote.descriptor.id
                            && r.node_instance == remote.descriptor.node.instance
                            && receipt
                                .observations
                                .iter()
                                .any(|o| o.node_id == r.node_id && o.role == ReplicaRole::None)
                    })
                });
                if accepted && remote.phase == RemotePhase::Ready && !remote.busy {
                    remote.phase = RemotePhase::Retired;
                    remote.cancel.cancel();
                }
            }
            state.applied_configuration = Some(receipt);
        }
        result
    }

    async fn catch_up(
        &self,
        unit: &Unit,
        replicator: &Arc<dyn IPrimaryReplicator>,
        mode: ReplicaSetQuorumMode,
        pre_revoke: bool,
        lifetime: &Cancellation,
    ) -> Result<()> {
        let (cancel, sequence, revision) = {
            let mut state = unit.state.lock().unwrap();
            if state.cancellation_epoch.is_some() {
                return Err(Error::Closed);
            }
            state.sequence = state
                .sequence
                .checked_add(1)
                .ok_or(Error::ResourceLimit("stateful operations"))?;
            let sequence = state.sequence;
            let cancel = Cancellation::default();
            state.catch_up_operation = Some(Pending {
                cancel: cancel.clone(),
                sequence,
            });
            state.error_api = NativeApi::new(
                NativeInterfaceName::Replicator,
                NativeApiName::CatchupReplicaSet,
            );
            state.replicator_operation = NativeReplicatorOperation::WAIT_FOR_CATCH_UP;
            (
                cancel,
                sequence,
                state.full_revision.load(Ordering::Acquire),
            )
        };
        let replicator = replicator.clone();
        let operation_cancel = cancel.clone();
        let result = self
            .complete(async move {
                replicator
                    .wait_for_catch_up_quorum(mode, operation_cancel)
                    .await
            })
            .await;
        let mut state = unit.state.lock().unwrap();
        if state
            .catch_up_operation
            .as_ref()
            .is_some_and(|pending| pending.sequence == sequence)
        {
            state.catch_up_operation = None;
        }
        state.replicator_operation = NativeReplicatorOperation::NONE;
        let current = state.full_revision.load(Ordering::Acquire) == revision;
        if result.is_ok() && !cancel.is_cancelled() && !lifetime.is_cancelled() && current {
            let mut status = state.status.lock().unwrap();
            if pre_revoke {
                status.configuration_stage = ConfigurationStage::CatchUp;
            } else {
                status.catch_up = CatchUpResult::Completed;
            }
        }
        if cancel.is_cancelled() || lifetime.is_cancelled() || !current {
            Err(Error::Closed)
        } else {
            result
        }
    }

    async fn cancel_catch_up(&self, unit: &Arc<Unit>, request: w::ProxyRequest) -> Result<()> {
        let (pending, revision) = {
            let mut state = unit.state.lock().unwrap();
            if stale(&state.request, &request) || !state.valid.load(Ordering::Acquire) {
                return Ok(());
            }
            let epoch = api_epoch(&state.request.unit.current);
            if state.cancellation_epoch != Some(epoch) {
                advance(&state.full_revision)?;
                state.cancellation_epoch = Some(epoch);
            }
            let draining = if let Some(pending) = &state.catch_up_operation {
                pending.cancel.cancel();
                true
            } else {
                state.configuring
            };
            (
                draining,
                (
                    state.full_revision.clone(),
                    state.full_revision.load(Ordering::Acquire),
                    None,
                ),
            )
        };
        if pending {
            return Ok(());
        }
        let Ok(_gate) = unit.gate.clone().try_acquire_owned() else {
            return Ok(());
        };
        let (service_role, replicator_role, requested, result) = {
            let state = unit.state.lock().unwrap();
            if stale(&state.request, &request)
                || !state.valid.load(Ordering::Acquire)
                || state.configuring
                || !Arc::ptr_eq(&state.full_revision, &revision.0)
                || state.full_revision.load(Ordering::Acquire) != revision.1
            {
                return Ok(());
            }
            let status = state.status.lock().unwrap();
            (
                status.service_role,
                status.replicator_role,
                status.current_role,
                status.catch_up,
            )
        };
        if result == CatchUpResult::Completed
            && requested == ReplicaRole::ActiveSecondary
            && (replicator_role != ReplicaRole::ActiveSecondary
                || service_role != ReplicaRole::ActiveSecondary)
        {
            let (_, cancel) = participants(unit)?;
            let changed = self
                .change_role(
                    unit,
                    ReplicaRole::ActiveSecondary,
                    api_epoch(&request.unit.current).primary(),
                    cancel,
                )
                .await;
            if matches!(changed, Err(Error::Closed)) {
                return Ok(());
            }
            changed?;
        } else if service_role != replicator_role {
            return Ok(());
        }
        let secondary = unit
            .state
            .lock()
            .unwrap()
            .status
            .lock()
            .unwrap()
            .service_role
            == ReplicaRole::ActiveSecondary;
        let error = secondary.then(|| Error::Remote {
            code: DEMOTE_COMPLETED,
            message: "demotion completed".into(),
        });
        self.reply_guarded(
            unit,
            ProxyReplyKind::CancelCatchupReplicaSet,
            request,
            error,
            ReplyControl {
                api: Some(NativeApi::default()),
                revision: Some(revision),
            },
        )
        .await
    }

    async fn build(&self, unit: &Arc<Unit>, request: w::ProxyRequest) -> Result<()> {
        let descriptor = request.remote.0[0].clone();
        let info = information(&descriptor, false)?;
        let mut revision = primary_fence(unit);
        let replacement = {
            let state = unit.state.lock().unwrap();
            state
                .remotes
                .get(&info.node_id)
                .filter(|old| {
                    (descriptor.instance > old.descriptor.instance
                        || descriptor.instance == old.descriptor.instance
                            && old.phase == RemotePhase::CleanupRequired)
                        && !old.busy
                        && !matches!(old.phase, RemotePhase::Dropped | RemotePhase::Retryable)
                })
                .map(|old| (old.descriptor.clone(), old.sequence))
        };
        if let Some((old, sequence)) = replacement {
            #[cfg(test)]
            self.hold_build_cleanup().await;
            let mut cleanup = request;
            cleanup.remote.0[0] = old;
            self.remove(unit, cleanup, false, Some(sequence)).await?;
            #[cfg(test)]
            self.hold_remote_reply().await;
            return Ok(());
        }
        let (cancel, sequence, cached) = {
            let mut state = unit.state.lock().unwrap();
            if stale(&state.request, &request) {
                return Ok(());
            }
            {
                let status = state.status.lock().unwrap();
                if !state.valid.load(Ordering::Acquire)
                    || status.lifecycle != ReplicaLifecycle::Open
                    || state.role_changing
                    || state.configuring
                    || !state.ready
                    || state.last_primary_epoch != api_epoch(&request.unit.current).primary()
                    || status.service_role != ReplicaRole::Primary
                    || status.replicator_role != ReplicaRole::Primary
                {
                    return Ok(());
                }
            }
            let key = info.node_id;
            if let Some(remote) = state.remotes.get(&key) {
                if remote.descriptor.instance > descriptor.instance
                    || matches!(remote.phase, RemotePhase::Dropped | RemotePhase::Retired)
                        && remote.descriptor.instance == descriptor.instance
                {
                    return Ok(());
                }
                if remote.busy {
                    if descriptor.instance > remote.descriptor.instance
                        && remote.phase == RemotePhase::Building
                    {
                        remote.cancel.cancel();
                    }
                    return Ok(());
                }
                if descriptor.instance > remote.descriptor.instance
                    && remote.phase == RemotePhase::Ready
                {
                    // Native removes the old custom-replicator resource before
                    // accepting a replacement; require explicit remove retry.
                    return Ok(());
                }
                if descriptor.instance == remote.descriptor.instance
                    && remote.phase == RemotePhase::Ready
                {
                    (remote.cancel.clone(), remote.sequence, true)
                } else {
                    state.sequence = state
                        .sequence
                        .checked_add(1)
                        .ok_or(Error::ResourceLimit("stateful operations"))?;
                    let sequence = state.sequence;
                    let cancel = Cancellation::default();
                    state.remotes.insert(
                        key,
                        Remote {
                            descriptor: descriptor.clone(),
                            phase: RemotePhase::Building,
                            busy: true,
                            cancel: cancel.clone(),
                            sequence,
                        },
                    );
                    (cancel, sequence, false)
                }
            } else {
                if state.remotes.len() >= MAX_REMOTE_TOMBSTONES {
                    return Err(Error::ResourceLimit("remote tombstones"));
                }
                state.sequence = state
                    .sequence
                    .checked_add(1)
                    .ok_or(Error::ResourceLimit("stateful operations"))?;
                let sequence = state.sequence;
                let cancel = Cancellation::default();
                state.remotes.insert(
                    key,
                    Remote {
                        descriptor: descriptor.clone(),
                        phase: RemotePhase::Building,
                        busy: true,
                        cancel: cancel.clone(),
                        sequence,
                    },
                );
                (cancel, sequence, false)
            }
        };
        revision.2 = Some(cancel.clone());
        if cached {
            return self
                .reply_guarded(
                    unit,
                    ProxyReplyKind::BuildIdleReplica,
                    request,
                    None,
                    ReplyControl {
                        api: Some(NativeApi::default()),
                        revision: Some(revision),
                    },
                )
                .await;
        }
        let Some((replicator, lifetime)) =
            remote_participants(unit, info.node_id, sequence, false)?
        else {
            return Ok(());
        };
        let operation_cancel = cancel.clone();
        let operation_info = info.clone();
        let bound = super::binding::issue(
            unit,
            &request,
            super::binding::IssueInput {
                kind: super::binding::NativeInvocationKind::Build,
                current: None,
                previous: None,
                replica: Some(info.clone()),
                revision: (revision.0.clone(), revision.1),
                remote: Some((info.node_id, sequence)),
                cancellation: cancel.clone(),
            },
        )
        .and_then(|invocation| {
            super::binding::bind(invocation.clone(), replicator)
                .map(|control| (invocation, control))
        });
        let result = match bound {
            Err(error) => Err(error),
            Ok((invocation, replicator)) => self
                .complete(async move {
                    replicator
                        .build_replica(operation_info.sdk(), operation_cancel)
                        .await
                })
                .await
                .and_then(|()| invocation.validate()),
        };
        {
            let mut state = unit.state.lock().unwrap();
            if let Some(remote) = state.remotes.get_mut(&info.node_id) {
                if remote.sequence == sequence {
                    remote.busy = false;
                    remote.phase = if result.is_ok()
                        && !cancel.is_cancelled()
                        && !lifetime.is_cancelled()
                        && revision.0.load(Ordering::Acquire) == revision.1
                    {
                        RemotePhase::Ready
                    } else {
                        RemotePhase::CleanupRequired
                    };
                }
            }
        }
        if cancel.is_cancelled() || lifetime.is_cancelled() {
            return Ok(());
        }
        self.reply_guarded(
            unit,
            ProxyReplyKind::BuildIdleReplica,
            request,
            result.err(),
            ReplyControl {
                api: Some(NativeApi::default()),
                revision: Some(revision),
            },
        )
        .await
    }

    async fn remove(
        &self,
        unit: &Arc<Unit>,
        request: w::ProxyRequest,
        emit_reply: bool,
        expected_sequence: Option<u64>,
    ) -> Result<()> {
        let descriptor = request.remote.0[0].clone();
        let info = information(&descriptor, false)?;
        let revision = primary_fence(unit);
        let (sequence, cancel, absent) = {
            let mut state = unit.state.lock().unwrap();
            if stale(&state.request, &request) {
                return Ok(());
            }
            // A queued Build retry cannot clean up a later remote operation.
            if expected_sequence.is_some_and(|expected| {
                state
                    .remotes
                    .get(&info.node_id)
                    .is_none_or(|remote| remote.sequence != expected)
            }) {
                return Ok(());
            }
            if !state.valid.load(Ordering::Acquire)
                || state.status.lock().unwrap().lifecycle != ReplicaLifecycle::Open
                || state.role_changing
                || state.configuring
                || state.removing
            {
                return Ok(());
            }
            if state
                .remotes
                .get(&info.node_id)
                .is_some_and(|remote| remote.descriptor.instance > descriptor.instance)
            {
                return Ok(());
            }
            // Removing a peer revokes any cached or queued proof that could
            // count it. This is bookkeeping, not a native membership change.
            if emit_reply {
                if let Some(remote) = state.remotes.get_mut(&info.node_id) {
                    if remote.descriptor.instance == descriptor.instance
                        && remote.phase == RemotePhase::Retryable
                    {
                        // Cleanup already completed, but only this native
                        // RemoveIdle commits the terminal system tombstone.
                        remote.phase = RemotePhase::Dropped;
                        remote.cancel.cancel();
                    }
                }
            }
            let retired = state.remotes.get(&info.node_id).is_some_and(|r| {
                r.descriptor.instance == descriptor.instance
                    && (r.phase == RemotePhase::Dropped
                        || r.phase == RemotePhase::Retired && emit_reply)
            });
            if !retired {
                advance(&state.full_revision)?;
                state.applied_configuration = None;
            }
            if let Some(remote) = state.remotes.get(&info.node_id) {
                if remote.descriptor.instance > descriptor.instance {
                    return Ok(());
                }
                if remote.busy {
                    if remote.phase == RemotePhase::Building {
                        remote.cancel.cancel();
                    }
                    return Ok(());
                }
                if (remote.phase == RemotePhase::Dropped
                    || remote.phase == RemotePhase::Retired && emit_reply)
                    && remote.descriptor.instance == descriptor.instance
                {
                    (remote.sequence, Cancellation::default(), true)
                } else {
                    state.sequence = state
                        .sequence
                        .checked_add(1)
                        .ok_or(Error::ResourceLimit("stateful operations"))?;
                    let sequence = state.sequence;
                    let cancel = Cancellation::default();
                    state.remotes.insert(
                        info.node_id,
                        Remote {
                            descriptor: descriptor.clone(),
                            phase: RemotePhase::CleanupRequired,
                            busy: true,
                            cancel: cancel.clone(),
                            sequence,
                        },
                    );
                    state.removing = true;
                    (sequence, cancel, false)
                }
            } else {
                if state.remotes.len() >= MAX_REMOTE_TOMBSTONES {
                    return Err(Error::ResourceLimit("remote tombstones"));
                }
                state.sequence = state
                    .sequence
                    .checked_add(1)
                    .ok_or(Error::ResourceLimit("stateful operations"))?;
                let sequence = state.sequence;
                state.remotes.insert(
                    info.node_id,
                    Remote {
                        descriptor: descriptor.clone(),
                        phase: RemotePhase::Dropped,
                        busy: false,
                        cancel: Cancellation::default(),
                        sequence,
                    },
                );
                (sequence, Cancellation::default(), true)
            }
        };
        if absent {
            if !emit_reply {
                return Ok(());
            }
            return self
                .reply_guarded(
                    unit,
                    ProxyReplyKind::RemoveIdleReplica,
                    request,
                    None,
                    ReplyControl {
                        api: Some(NativeApi::default()),
                        revision: Some(revision),
                    },
                )
                .await;
        }
        let Some((replicator, lifetime)) = remote_participants(unit, info.node_id, sequence, true)?
        else {
            return Ok(());
        };
        unit.state.lock().unwrap().error_api = NativeApi::new(
            NativeInterfaceName::Replicator,
            NativeApiName::RemoveReplica,
        );
        let operation_info = info.clone();
        let purpose = if emit_reply {
            ReplicaRemoval::Idle
        } else {
            ReplicaRemoval::BuildRetryCleanup
        };
        let bound = super::binding::issue(
            unit,
            &request,
            super::binding::IssueInput {
                kind: super::binding::NativeInvocationKind::Remove(purpose),
                current: None,
                previous: None,
                replica: Some(info.clone()),
                revision: (revision.0.clone(), revision.1),
                remote: Some((info.node_id, sequence)),
                cancellation: cancel.clone(),
            },
        )
        .and_then(|invocation| {
            super::binding::bind(invocation.clone(), replicator)
                .map(|control| (invocation, control))
        });
        let result = match bound {
            Err(error) => Err(error),
            Ok((invocation, replicator)) => self
                .complete(async move {
                    replicator
                        .remove_replica(operation_info.replica_id)
                        .or_else(|error| {
                            if !error.is_uncertain()
                                && error.native_code() == Some(REPLICA_DOES_NOT_EXIST)
                            {
                                Ok(())
                            } else {
                                Err(error)
                            }
                        })
                })
                .await
                .and_then(|()| invocation.validate()),
        };
        {
            let mut state = unit.state.lock().unwrap();
            state.removing = false;
            advance(&state.full_revision)?;
            state.applied_configuration = None;
            if let Some(remote) = state.remotes.get_mut(&info.node_id) {
                if remote.sequence == sequence {
                    remote.busy = false;
                    remote.phase = if result.is_ok() {
                        if emit_reply {
                            RemotePhase::Dropped
                        } else {
                            RemotePhase::Retryable
                        }
                    } else {
                        RemotePhase::CleanupRequired
                    };
                }
            }
        }
        if cancel.is_cancelled() || lifetime.is_cancelled() {
            return Ok(());
        }
        if !emit_reply {
            return Ok(());
        }
        self.reply_guarded(
            unit,
            ProxyReplyKind::RemoveIdleReplica,
            request,
            result.err(),
            ReplyControl {
                api: Some(NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::RemoveReplica,
                )),
                revision: Some(revision),
            },
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn republish_endpoint(&self, id: [u8; 16]) -> Result<()> {
        let unit = self.get(id).ok_or(Error::Closed)?;
        let request = unit.state.lock().unwrap().request.clone();
        self.notify_endpoint(&unit, &request).await
    }

    async fn notify_endpoint(&self, unit: &Arc<Unit>, request: &w::ProxyRequest) -> Result<()> {
        let completed = {
            let mut retries = self.retries.lock().unwrap();
            let mut completed = Vec::new();
            let mut index = 0;
            while index < retries.len() {
                if retries[index].is_finished() {
                    completed.push(retries.swap_remove(index));
                } else {
                    index += 1;
                }
            }
            completed
        };
        for task in completed {
            if task.await.is_err() {
                self.authority.retire();
                self.connection.abort();
                return Err(Error::Protocol("endpoint retry worker panicked"));
            }
        }
        let mut state = unit.state.lock().unwrap();
        let body = {
            let status = state.status.lock().unwrap();
            let mut local = request.local.clone();
            local.service_endpoint = status.service_address.clone();
            local.replication_endpoint = status.replication_address.clone();
            #[cfg(test)]
            if let Some(error) = self.endpoint_prepare_error.lock().unwrap().take() {
                return Err(error);
            }
            crate::ipc_client::ReplicaEndpointUpdate::prepare(w::ReplicaMessage {
                unit: request.unit.clone(),
                local,
                service: state.request.service.clone(),
            })?
        };
        // Preparation and retry-owner admission must both succeed before supersession.
        let mut retries = self.retries.lock().unwrap();
        if retries.len() >= crate::MAX_SERVICE_UNITS * 2 {
            return Err(Error::ResourceLimit("endpoint retry owners"));
        }
        let cancel = Cancellation::default();
        if let Some(old) = state.endpoint_pending.replace(cancel.clone()) {
            old.cancel();
        }
        let valid = state.valid.clone();
        drop(state);
        let connection = self.connection.clone();
        let authority = self.authority.clone();
        let task = self.core.spawn(async move {
            let mut rap = connection.rap();
            loop {
                let fence_authority = Arc::downgrade(&authority);
                let fence_valid = valid.clone();
                let fence_cancel = cancel.clone();
                let sent = rap
                    .notify_replica_endpoint_updated(
                        body.clone(),
                        match deadline_after(Duration::from_secs(5)) {
                            Ok(d) => d,
                            Err(_) => {
                                authority.retire();
                                return;
                            }
                        },
                        Arc::new(move || {
                            fence_authority.upgrade().is_some_and(|a| a.check().is_ok())
                                && fence_valid.load(Ordering::Acquire)
                                && !fence_cancel.is_cancelled()
                        }),
                    )
                    .await;
                if cancel.is_cancelled() || !valid.load(Ordering::Acquire) {
                    return;
                }
                if let Err(error) = sent {
                    authority.retire();
                    connection.abort_with_error(error);
                    return;
                }
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                }
            }
        });
        retries.push(task);
        Ok(())
    }
}

// Acquire participants only after callback ownership is busy, and move them
// directly into supervised execution. Cached replies/cleanup bookkeeping must
// never retain an unused Arc behind transport backpressure.
fn remote_participants(
    unit: &Unit,
    node: [u8; 16],
    sequence: u64,
    removing: bool,
) -> Result<Option<(Arc<dyn IPrimaryReplicator>, Cancellation)>> {
    match participants(unit) {
        Ok(participants) => Ok(Some(participants)),
        Err(Error::Closed) => {
            let mut state = unit.state.lock().unwrap();
            if removing {
                state.removing = false;
            }
            if let Some(remote) = state.remotes.get_mut(&node) {
                if remote.sequence == sequence {
                    remote.busy = false;
                    remote.phase = RemotePhase::CleanupRequired;
                }
            }
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn participants(unit: &Unit) -> Result<(Arc<dyn IPrimaryReplicator>, Cancellation)> {
    let state = unit.state.lock().unwrap();
    if !state.valid.load(Ordering::Acquire) || !state.status.lock().unwrap().replicator_open {
        return Err(Error::Closed);
    }
    Ok((
        state.replicator.clone().ok_or(Error::Closed)?,
        state.cancel.clone(),
    ))
}
pub(super) fn advance(revision: &AtomicU64) -> Result<()> {
    revision
        .try_update(Ordering::AcqRel, Ordering::Acquire, |value| {
            value.checked_add(1)
        })
        .map(|_| ())
        .map_err(|_| Error::ResourceLimit("stateful revision"))
}
fn full_fence(unit: &Unit) -> RevisionFence {
    let state = unit.state.lock().unwrap();
    (
        state.full_revision.clone(),
        state.full_revision.load(Ordering::Acquire),
        None,
    )
}
fn primary_fence(unit: &Unit) -> RevisionFence {
    let state = unit.state.lock().unwrap();
    (
        state.primary_revision.clone(),
        state.primary_revision.load(Ordering::Acquire),
        None,
    )
}
fn role_failure_api(unit: &Unit, requested: ReplicaRole) -> NativeApi {
    let state = unit.state.lock().unwrap();
    let role = state.status.lock().unwrap().replicator_role;
    NativeApi::new(
        if role == requested {
            NativeInterfaceName::StatefulServiceReplica
        } else {
            NativeInterfaceName::Replicator
        },
        NativeApiName::ChangeRole,
    )
}
fn information(replica: &w::Replica, must_catch_up: bool) -> Result<NativeReplicaDescriptor> {
    if replica.id <= 0
        || replica.instance <= 0
        || replica.node.id.0.len() != 16
        || !replica.state.is_known()
    {
        return Err(Error::Protocol("invalid remote replica descriptor"));
    }
    Ok(NativeReplicaDescriptor {
        node_id: replica
            .node
            .id
            .0
            .as_slice()
            .try_into()
            .map_err(|_| Error::Protocol("invalid node ID"))?,
        node_instance: replica.node.instance,
        replica_id: replica.id,
        incarnation: replica.instance,
        role: role(replica.current_role)?,
        previous_role: role(replica.previous_role)?,
        up: replica.up,
        ready: replica.state == NativeReplicaState::Ready,
        address: replica.replication_endpoint.clone(),
        progress: ReplicationProgress {
            first: replica.first_lsn,
            last: replica.last_lsn,
        },
        must_catch_up,
    })
}
fn project(
    request: &w::ProxyRequest,
) -> Result<(
    NativeReplicaSetConfiguration,
    NativeReplicaSetConfiguration,
    Vec<NativeReplicaDescriptor>,
)> {
    let mut cc = vec![];
    let mut pc = vec![];
    let (mut ncc, mut ndcc, mut npc, mut ndpc) = (0, 0, 0, 0);
    let mut remotes = vec![];
    let mut ids = std::collections::HashSet::new();
    let mut nodes = std::collections::HashMap::<_, (&w::Replica, usize)>::new();
    let mut local_seen = false;
    let (mut local_cc, mut local_pc) = (false, false);
    for replica in &request.remote.0 {
        let mut info = information(replica, replica.current_role == NativeReplicaRole::Primary)?;
        let (previous, count) = nodes.entry(info.node_id).or_insert((replica, 0));
        *count += 1;
        let fenced_replacement = |old: &w::Replica, fresh: &w::Replica| {
            old.node.instance < fresh.node.instance
                && old.previous_role == NativeReplicaRole::Secondary
                && old.current_role == NativeReplicaRole::None
                && !old.up
                && old.state == NativeReplicaState::Dropped
                && fresh.previous_role == NativeReplicaRole::Idle
                && fresh.current_role == NativeReplicaRole::Secondary
                && fresh.up
                && fresh.state == NativeReplicaState::Ready
                && old.id < fresh.id
                && old.instance < fresh.instance
        };
        if !ids.insert(replica.id)
            || *count > 2
            || (*count == 2
                && !fenced_replacement(previous, replica)
                && !fenced_replacement(replica, previous))
        {
            return Err(Error::Protocol("duplicate configuration identity/node"));
        }
        if replica.current_role.is_active() {
            ncc += 1;
            ndcc += usize::from(replica.state != NativeReplicaState::Dropped);
        }
        if replica.previous_role.is_active() {
            npc += 1;
            ndpc += usize::from(replica.state != NativeReplicaState::Dropped);
        }
        if replica.id == request.local.id {
            if replica.instance != request.local.instance
                || replica.node.id.0 != request.local.node.id.0
                || replica.node.instance != request.local.node.instance
                || replica.current_role != request.local.current_role
            {
                return Err(Error::Protocol("configuration changed local owner"));
            }
            local_seen = true;
            local_cc =
                replica.current_role.is_active() && replica.state != NativeReplicaState::Dropped;
            local_pc =
                replica.previous_role.is_active() && replica.state != NativeReplicaState::Dropped;
            continue;
        }
        remotes.push(info.clone());
        if !replica.up || replica.state != NativeReplicaState::Ready {
            continue;
        }
        info.role = ReplicaRole::ActiveSecondary;
        if replica.current_role.is_active() {
            cc.push(info.clone());
        }
        if replica.previous_role.is_active() {
            let primary_change = api_epoch(&request.unit.current).primary()
                != api_epoch(&request.unit.previous).primary();
            if primary_change && !replica.current_role.is_active() && replica.last_lsn < 0 {
                continue;
            }
            info.must_catch_up = false;
            pc.push(info);
        }
    }
    if !local_seen {
        return Err(Error::Protocol("configuration omitted local member"));
    }
    Ok((
        NativeReplicaSetConfiguration {
            epoch: api_epoch(&request.unit.current).primary(),
            replicas: cc,
            write_quorum: (ncc / 2 + 1).min(ndcc),
            local_member: local_cc,
        },
        NativeReplicaSetConfiguration {
            epoch: api_epoch(&request.unit.previous).primary(),
            replicas: pc,
            write_quorum: (npc / 2 + 1).min(ndpc),
            local_member: local_pc,
        },
        remotes,
    ))
}
