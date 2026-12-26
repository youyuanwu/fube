//! Native stateful RAP lifecycle. Wire records are never the public API.
use crate::extensions::EpochDomains;
use crate::ipc_client::{deadline_after, ProxyReplyKind};
use crate::ipc_server::RapAction;
use crate::{
    lease::Authority, stateful_api::*, wire as w, ActivationContextHandle, Cancellation,
    PartitionKind, RuntimeMetrics,
};
use crate::{Error, OpenMode, Result};
use fubst::serde::{Guid, ObjectArray, Pointer};
use std::{
    collections::HashMap,
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use w::{
    NativeApi, NativeApiName, NativeInterfaceName, NativePartitionKind, NativeProxyFlags,
    NativeReplicatorOperation, NativeServiceKind, NativeServiceOperation,
    NativeServicePartitionAccessStatus,
};
#[path = "stateful_binding.rs"]
pub(crate) mod binding;
#[path = "endpoint_publisher.rs"]
mod endpoint_publisher;
use endpoint_publisher::Endpoint;
#[path = "stateful_reconfiguration.rs"]
mod reconfiguration;
#[path = "reconfiguration_plan.rs"]
mod reconfiguration_plan;
#[path = "remote_replicas.rs"]
mod remote_replicas;
#[path = "replica_lifecycle.rs"]
mod replica_lifecycle;
#[path = "replicator_operations.rs"]
mod replicator_operations;
use replicator_operations::{ReplicatorOperations, RevisionFence};

const CALLBACK_TIMEOUT: Duration = Duration::from_secs(30);
const CLOSED: i64 = 0x80071bfeu32 as i32 as i64;

struct State {
    request: w::ProxyRequest,
    status: Arc<Mutex<ReplicaDiagnostics>>,
    valid: Arc<AtomicBool>,
    cancel: Cancellation,
    service: Option<Arc<dyn IStatefulServiceReplica>>,
    replicator: Option<Arc<dyn IPrimaryReplicator>>,
    service_open: bool,
    open_mode: OpenMode,
    generation: u64,
    live: Option<OwnedSemaphorePermit>,
    operation: NativeServiceOperation,
    operation_start: i64,
    close_through: i64,
    last_primary_epoch: Epoch,
    operations: ReplicatorOperations,
    remotes: remote_replicas::RemoteReplicas,
    endpoint: Endpoint,
    error_api: NativeApi,
    ready: bool,
    progress_initialized: bool,
    reporting: Option<Arc<crate::reporting::Reporting>>,
    open_retry: bool,
    pending_configuration: Option<ConfigurationStage>,
    applied_configuration: Option<reconfiguration::AppliedConfiguration>,
    native: Option<binding::NativeRuntimeIntegration>,
}
struct Unit {
    state: Arc<Mutex<State>>,
    gate: Arc<Semaphore>,
    configuration_gate: Arc<Semaphore>,
}
#[derive(Default)]
struct ReplyControl {
    api: Option<NativeApi>,
    revision: Option<RevisionFence>,
}

pub(crate) struct Registry {
    units: Mutex<HashMap<[u8; 16], Arc<Unit>>>,
    factories: Mutex<HashMap<String, Arc<dyn IStatefulServiceFactory>>>,
    current: ActivationContextHandle,
    authority: Arc<Authority>,
    connection: crate::ipc_client::IpcClient,
    live: Arc<Semaphore>,
    metrics: Arc<RuntimeMetrics>,
    reports: Arc<Semaphore>,
    endpoint_retries: Mutex<tokio::task::JoinSet<()>>,
    callback_timeout_millis: AtomicU64,
    execution: crate::extensions::ExecutionRuntime,
    core: tokio::runtime::Handle,
    #[cfg(test)]
    open_admission_hook: Mutex<Option<Arc<OpenAdmissionHook>>>,
    #[cfg(test)]
    close_admission_hook: Mutex<Option<Arc<OpenAdmissionHook>>>,
    #[cfg(test)]
    configuration_reply_hook: Mutex<Option<Arc<OpenAdmissionHook>>>,
    #[cfg(test)]
    remote_reply_hook: Mutex<Option<Arc<OpenAdmissionHook>>>,
    #[cfg(test)]
    build_cleanup_hook: Mutex<Option<Arc<OpenAdmissionHook>>>,
    #[cfg(test)]
    endpoint_prepare_error: Mutex<Option<Error>>,
}
#[cfg(test)]
#[derive(Default)]
pub(crate) struct OpenAdmissionHook {
    pub(crate) reached: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
}
impl Registry {
    pub(crate) fn native_integration(
        &self,
        partition: uuid::Uuid,
        replica_id: i64,
    ) -> Result<binding::NativeRuntimeIntegration> {
        let unit = self
            .units
            .lock()
            .unwrap()
            .get(&partition.to_bytes_le())
            .cloned()
            .ok_or(Error::Closed)?;
        let state = unit.state.lock().unwrap();
        if state.request.local.id != replica_id {
            return Err(Error::Closed);
        }
        let native = state.native.clone().ok_or_else(|| {
            Error::new(
                crate::ErrorKind::Unsupported,
                "native issuer is unavailable",
            )
        })?;
        drop(state);
        native.validate()?;
        Ok(native)
    }
    pub(crate) fn new(
        current: ActivationContextHandle,
        authority: Arc<Authority>,
        connection: crate::ipc_client::IpcClient,
        live: Arc<Semaphore>,
        metrics: Arc<RuntimeMetrics>,
        reports: Arc<Semaphore>,
        execution: crate::extensions::ExecutionRuntime,
    ) -> Self {
        Self {
            units: Mutex::new(HashMap::new()),
            factories: Mutex::new(HashMap::new()),
            current,
            authority,
            connection,
            live,
            metrics,
            reports,
            endpoint_retries: Mutex::new(tokio::task::JoinSet::new()),
            callback_timeout_millis: AtomicU64::new(CALLBACK_TIMEOUT.as_millis() as u64),
            execution,
            core: tokio::runtime::Handle::current(),
            #[cfg(test)]
            open_admission_hook: Mutex::new(None),
            #[cfg(test)]
            close_admission_hook: Mutex::new(None),
            #[cfg(test)]
            configuration_reply_hook: Mutex::new(None),
            #[cfg(test)]
            remote_reply_hook: Mutex::new(None),
            #[cfg(test)]
            build_cleanup_hook: Mutex::new(None),
            #[cfg(test)]
            endpoint_prepare_error: Mutex::new(None),
        }
    }
    #[cfg(test)]
    pub(crate) fn pause_open_admission(&self) -> Arc<OpenAdmissionHook> {
        let hook = Arc::new(OpenAdmissionHook::default());
        *self.open_admission_hook.lock().unwrap() = Some(hook.clone());
        hook
    }
    #[cfg(test)]
    pub(crate) fn pause_configuration_reply(&self) -> Arc<OpenAdmissionHook> {
        let hook = Arc::new(OpenAdmissionHook::default());
        *self.configuration_reply_hook.lock().unwrap() = Some(hook.clone());
        hook
    }
    #[cfg(test)]
    pub(crate) fn pause_remote_reply(&self) -> Arc<OpenAdmissionHook> {
        let hook = Arc::new(OpenAdmissionHook::default());
        *self.remote_reply_hook.lock().unwrap() = Some(hook.clone());
        hook
    }
    #[cfg(test)]
    pub(crate) fn pause_build_cleanup(&self) -> Arc<OpenAdmissionHook> {
        let hook = Arc::new(OpenAdmissionHook::default());
        *self.build_cleanup_hook.lock().unwrap() = Some(hook.clone());
        hook
    }
    #[cfg(test)]
    async fn hold_build_cleanup(&self) {
        let hook = self.build_cleanup_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook.reached.notify_one();
            hook.release.notified().await;
        }
    }
    #[cfg(test)]
    pub(crate) async fn run_build_retry(
        &self,
        id: [u8; 16],
        request: w::ProxyRequest,
    ) -> Result<()> {
        let unit = self.get(id).ok_or(Error::Closed)?;
        self.control(&unit, "ReplicatorBuildIdleReplica", request)
            .await
    }
    #[cfg(test)]
    async fn hold_remote_reply(&self) {
        let hook = self.remote_reply_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook.reached.notify_one();
            hook.release.notified().await;
        }
    }
    #[cfg(test)]
    pub(crate) fn close_through(&self, id: [u8; 16]) -> i64 {
        self.get(id).unwrap().state.lock().unwrap().close_through
    }
    #[cfg(test)]
    pub(crate) fn pause_close_admission(&self) -> Arc<OpenAdmissionHook> {
        let hook = Arc::new(OpenAdmissionHook::default());
        *self.close_admission_hook.lock().unwrap() = Some(hook.clone());
        hook
    }
    #[cfg(test)]
    pub(crate) async fn wait_idle(&self, id: [u8; 16]) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while self.get(id).unwrap().gate.available_permits() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    #[cfg(test)]
    pub(crate) async fn wait_remote_idle(&self, id: [u8; 16], node: [u8; 16]) {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let busy = self
                    .get(id)
                    .unwrap()
                    .state
                    .lock()
                    .unwrap()
                    .remotes
                    .busy_on(node);
                if !busy {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    #[cfg(test)]
    pub(crate) fn catchup_is_cancelled(&self, id: [u8; 16]) -> bool {
        self.get(id)
            .unwrap()
            .state
            .lock()
            .unwrap()
            .operations
            .catch_up_cancelled()
    }
    #[cfg(test)]
    pub(crate) fn configuring(&self, id: [u8; 16]) -> bool {
        self.get(id)
            .unwrap()
            .state
            .lock()
            .unwrap()
            .operations
            .configuring()
    }
    #[cfg(test)]
    pub(crate) fn revisions(&self, id: [u8; 16]) -> (u64, u64) {
        let unit = self.get(id).unwrap();
        let state = unit.state.lock().unwrap();
        (
            state.operations.full_fence().expected,
            state.operations.primary_fence().expected,
        )
    }
    #[cfg(test)]
    pub(crate) fn set_callback_timeout(&self, timeout: Duration) {
        self.callback_timeout_millis
            .store(timeout.as_millis() as u64, Ordering::Release);
    }

    /// Supervise invocation and destruction separately. Cancellation is only a
    /// signal; dropping a user's future is not proof of operation completion.
    async fn complete<T: Send + 'static>(
        &self,
        operation: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let timeout = Duration::from_millis(self.callback_timeout_millis.load(Ordering::Acquire));
        self.execution.invoke(timeout, operation).await
    }
    async fn complete_creation<T: Send + 'static>(
        &self,
        operation: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<(T, crate::execution::PublicationBatch)> {
        let timeout = Duration::from_millis(self.callback_timeout_millis.load(Ordering::Acquire));
        self.execution.invoke_creation(timeout, operation).await
    }

    pub(crate) fn insert_factory(
        &self,
        name: String,
        factory: Arc<dyn IStatefulServiceFactory>,
    ) -> Result<()> {
        let factory = crate::managed_participants::stateful_factory(&self.execution, factory)?;
        let mut factories = self.factories.lock().unwrap();
        if factories.contains_key(&name) {
            return Err(Error::InvalidInput(
                "service type already registered locally",
            ));
        }
        factories.insert(name, factory);
        Ok(())
    }
    fn get(&self, id: [u8; 16]) -> Option<Arc<Unit>> {
        self.units.lock().unwrap().get(&id).cloned()
    }

    pub(crate) fn query_reply(&self, request: &w::ProxyRequest) -> Result<w::QueryReply> {
        self.authority.check()?;
        if request.runtime != self.current.snapshot().runtime.id
            || !request.flags.is_empty()
            || !request.remote.0.is_empty()
            || request.local.node.id.0.len() != 16
        {
            return Err(Error::Protocol("invalid stateful RAPQuery context"));
        }
        self.metrics.queries.fetch_add(1, Ordering::Relaxed);
        self.query(request)
    }

    pub(crate) async fn dispatch(&self, kind: RapAction, request: w::ProxyRequest) -> Result<()> {
        self.authority.check()?;
        let action = kind.action();
        let full = match action {
            "ReplicaOpen"
            | "StatefulServiceReopen"
            | "ReplicaClose"
            | "ProxyUpdateServiceDescription" => {
                self.validate_service(kind, &request)?;
                true
            }
            "UpdateConfiguration"
            | "ReplicatorBuildIdleReplica"
            | "ReplicatorRemoveIdleReplica"
            | "ReplicatorGetStatus"
            | "ReplicatorUpdateEpochAndGetStatus"
            | "CancelCatchupReplicaSet"
            | "ProxyReplicaEndpointUpdatedReply" => {
                self.validate_control(action, &request)?;
                false
            }
            _ => return Err(Error::Protocol("unsupported stateful RAP action")),
        };
        if request.local.node.id.0.len() != 16
            || request.local.id <= 0
            || request.local.instance <= 0
        {
            return Err(Error::Protocol("invalid stateful replica identity"));
        }
        let unit = match self.get(request.unit.id.id.0) {
            Some(unit) => unit,
            None if matches!(
                action,
                "ReplicaOpen" | "StatefulServiceReopen" | "ReplicaClose"
            ) =>
            {
                let mut units = self.units.lock().unwrap();
                units
                    .entry(request.unit.id.id.0)
                    .or_insert_with(|| Arc::new(Unit::new(&request)))
                    .clone()
            }
            None => return Ok(()),
        };
        {
            let state = unit.state.lock().unwrap();
            if stale(&state.request, &request) {
                return Ok(());
            }
            if request.service.persisted
                && state.request.local.id != request.local.id
                && state.status.lock().unwrap().lifecycle != ReplicaLifecycle::Closed
            {
                return Err(Error::Protocol(
                    "persisted command targets a different live replica",
                ));
            }
            self.execution.set_current_generation(state.generation);
            if (full
                && (state.request.service.name != request.service.name
                    || state.request.service.instance != request.service.instance
                    || state.request.service.persisted != request.service.persisted
                    || state.request.service.service_type.name
                        != request.service.service_type.name))
                || state.request.local.node.id.0 != request.local.node.id.0
                || state.request.local.node.instance != request.local.node.instance
            {
                return Err(Error::Protocol("stateful command changed owner identity"));
            }
        }
        if action == "ReplicaClose" {
            self.metrics.closes.fetch_add(1, Ordering::Relaxed);
            if request.flags.contains(NativeProxyFlags::ABORT) {
                self.metrics.aborts.fetch_add(1, Ordering::Relaxed);
            }
            // Close-for-business and cancel before trying operation ownership.
            // Native retries until the old callback owner drains.
            #[cfg(test)]
            {
                let hook = self.close_admission_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook.reached.notify_one();
                    hook.release.notified().await;
                }
            }
            if !unit.state.lock().unwrap().begin_close(&request) {
                return Ok(());
            }
        }
        if !full {
            let result = self.control(&unit, action, request).await;
            if matches!(result, Err(Error::Closed))
                && self.authority.check().is_ok()
                && !unit.state.lock().unwrap().valid.load(Ordering::Acquire)
            {
                // Close-for-business raced a read-only admission snapshot.
                // Suppress incompatible work; do not retire unrelated units.
                return Ok(());
            }
            return result;
        }
        let Ok(_gate) = unit.gate.clone().try_acquire_owned() else {
            return Ok(());
        };
        // A compatible configuration dispatcher may retain participants after
        // its callback flag clears (e.g. behind a queued semantic reply).
        // Its gate covers that entire reference lifetime, not just the callback.
        let _configuration_drain = if action == "ReplicaClose" {
            let Ok(permit) = unit.configuration_gate.clone().try_acquire_owned() else {
                return Ok(());
            };
            Some(permit)
        } else {
            None
        };
        if stale(&unit.state.lock().unwrap().request, &request) {
            return Ok(());
        }
        if action == "ReplicaClose" && !unit.state.lock().unwrap().can_start_exclusive() {
            return Ok(());
        }
        match action {
            "ReplicaOpen" => self.open(&unit, request, ProxyReplyKind::ReplicaOpen).await,
            "StatefulServiceReopen" => {
                self.open(&unit, request, ProxyReplyKind::StatefulServiceReopen)
                    .await
            }
            "ReplicaClose" => self.close(&unit, request).await,
            "ProxyUpdateServiceDescription" => self.update(&unit, request).await,
            _ => unreachable!(),
        }
    }

    fn validate_service(&self, kind: RapAction, request: &w::ProxyRequest) -> Result<()> {
        if kind == RapAction::StatefulServiceReopen
            && !(request.service.persisted && request.local.state == w::NativeReplicaState::StandBy)
        {
            return Err(Error::Protocol("Reopen requires a persisted standby"));
        }
        let current = self.current.snapshot();
        if request.runtime != current.runtime.id
            || !request.service.stateful
            || current.packages.as_ref().is_some_and(|packages| {
                packages.has_persisted_state(&request.service.service_type.name)
                    != request.service.persisted
            })
            || request.service.group
            || request.service.service_type.package != current.runtime.code.id.package.package
            || request.service.application != current.application_name
            || !request.remote.0.is_empty()
            || !request.flags.difference(NativeProxyFlags::all()).is_empty()
            || request.service.minimum < 1
            || request.service.target < request.service.minimum
            || request.service.target as usize > MAX_REPLICA_SET_SIZE
            || request.unit.current.configuration < 0
            || request.unit.current.data_loss < 0
            || (request.unit.current.configuration == 0 && request.unit.current.data_loss != 0)
        {
            return Err(Error::Protocol("unsupported/mismatched stateful context"));
        }
        match request.unit.consistency.kind {
            NativePartitionKind::Singleton | NativePartitionKind::Named => {}
            NativePartitionKind::Int64Range
                if request.unit.consistency.low <= request.unit.consistency.high => {}
            _ => return Err(Error::Protocol("invalid stateful partition kind/range")),
        }
        Ok(())
    }

    async fn change_role(
        &self,
        unit: &Unit,
        role: ReplicaRole,
        epoch: Epoch,
        cancel: Cancellation,
    ) -> Result<()> {
        self.change_replicator_role(unit, role, epoch, &cancel)
            .await?;
        self.change_service_role(unit, role, cancel).await
    }

    async fn change_service_role(
        &self,
        unit: &Unit,
        role: ReplicaRole,
        cancel: Cancellation,
    ) -> Result<()> {
        let (service, status) = {
            let mut state = unit.state.lock().unwrap();
            if state.status.lock().unwrap().service_role == role {
                return Ok(());
            }
            let service = state.service.clone().ok_or(Error::Closed)?;
            state.error_api = NativeApi::new(
                NativeInterfaceName::StatefulServiceReplica,
                NativeApiName::ChangeRole,
            );
            state.operation = NativeServiceOperation::ChangeRole;
            state.operation_start = super::lifecycle::filetime();
            (service, state.status.clone())
        };
        let result = self
            .complete(async move { service.change_role(role, cancel).await })
            .await;
        let mut state = unit.state.lock().unwrap();
        state.operation = NativeServiceOperation::None;
        if role != ReplicaRole::None && !state.valid.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        let endpoint = result?;
        if role == ReplicaRole::Primary && endpoint.is_empty() {
            return Err(Error::InvalidInput(
                "stateful Primary returned empty service endpoint",
            ));
        }
        let mut snapshot = status.lock().unwrap();
        snapshot.service_role = role;
        snapshot.service_address = endpoint;
        if role == ReplicaRole::Primary && snapshot.lifecycle == ReplicaLifecycle::Open {
            state.endpoint = Endpoint::Required;
        }
        Ok(())
    }

    async fn change_replicator_role(
        &self,
        unit: &Unit,
        role: ReplicaRole,
        epoch: Epoch,
        cancel: &Cancellation,
    ) -> Result<()> {
        let replicator = {
            let mut state = unit.state.lock().unwrap();
            if state.status.lock().unwrap().replicator_role == role {
                return Ok(());
            }
            let replicator = state.replicator.clone().ok_or(Error::Closed)?;
            state.start_exclusive(NativeApiName::ChangeRole)?;
            replicator
        };
        let operation_cancel = cancel.clone();
        let result = self
            .complete(async move { replicator.change_role(epoch, role, operation_cancel).await })
            .await;
        let mut state = unit.state.lock().unwrap();
        state.operations.finish_exclusive();
        if role != ReplicaRole::None
            && (cancel.is_cancelled() || !state.valid.load(Ordering::Acquire))
        {
            return Err(Error::Closed);
        }
        if result.is_ok() {
            state.status.lock().unwrap().replicator_role = role;
            state.last_primary_epoch = epoch;
            if role != ReplicaRole::Primary {
                state.operations.revoke_primary()?;
                state.remotes.clear();
                state.status.lock().unwrap().configuration.clear();
                state.pending_configuration = None;
                state.applied_configuration = None;
                state.endpoint.clear();
            }
        }
        result
    }

    async fn update(&self, unit: &Unit, request: w::ProxyRequest) -> Result<()> {
        if !request.flags.is_empty() {
            return Err(Error::Protocol("invalid stateful service update flags"));
        }
        let (response, valid) = {
            let mut state = unit.state.lock().unwrap();
            if !state.valid.load(Ordering::Acquire)
                || state.status.lock().unwrap().lifecycle != ReplicaLifecycle::Open
            {
                return Ok(());
            }
            if state.request.local.id != request.local.id
                || state.request.local.instance != request.local.instance
                || request.service.update_version < state.request.service.update_version
            {
                return Ok(());
            }
            if state.request.service.name != request.service.name
                || state.request.service.service_type.name != request.service.service_type.name
                || state.request.service.instance != request.service.instance
            {
                return Err(Error::Protocol(
                    "stateful update changed immutable identity",
                ));
            }
            if request.service.update_version > state.request.service.update_version {
                state.status.lock().unwrap().minimum_replica_set_size =
                    usize::try_from(request.service.minimum)
                        .map_err(|_| Error::Protocol("invalid stateful minimum size"))?;
                state.request.service = request.service.clone();
                if let Some(reporting) = &state.reporting {
                    reporting.update(&state.request);
                }
            }
            self.metrics.updates.fetch_add(1, Ordering::Relaxed);
            (
                w::UpdateServiceReply {
                    error: 0,
                    unit: state.request.unit.clone(),
                    local: state.request.local.clone(),
                    service: state.request.service.clone(),
                },
                state.valid.clone(),
            )
        };
        let authority = Arc::downgrade(&self.authority);
        let frame_valid = valid.clone();
        let sent = self
            .connection
            .rap()
            .send_stateful_service_update_reply(
                response,
                deadline_after(Duration::from_secs(5))?,
                Arc::new(move || {
                    frame_valid.load(Ordering::Acquire)
                        && authority
                            .upgrade()
                            .is_some_and(|authority| authority.check().is_ok())
                }),
            )
            .await;
        match sent {
            Err(Error::Closed)
                if !valid.load(Ordering::Acquire) && self.authority.check().is_ok() =>
            {
                Ok(())
            }
            result => result,
        }
    }

    fn query(&self, request: &w::ProxyRequest) -> Result<w::QueryReply> {
        let mut error = 0x80071d4au32 as i32 as i64;
        let mut local = request.local.clone();
        let mut detail = w::ReplicaDetail {
            kind: NativeServiceKind::Stateful,
            service: String::new(),
            partition: Guid([0; 16]),
            replica_id: -1,
            instance_id: -1,
            operation: NativeServiceOperation::Invalid,
            operation_start: 0,
            replicator_operation: NativeReplicatorOperation::INVALID,
            loads: ObjectArray(vec![]),
            read_status: NativeServicePartitionAccessStatus::Invalid,
            write_status: NativeServicePartitionAccessStatus::Invalid,
            replicator: Pointer(None),
            replica: Pointer(None),
            deployed_replica: Pointer(None),
        };
        if let Some(unit) = self.get(request.unit.id.id.0) {
            let state = unit.state.lock().unwrap();
            let status = state.status.lock().unwrap();
            if !stale(&state.request, request) {
                error = if status.lifecycle == ReplicaLifecycle::Closed {
                    CLOSED
                } else if !state.service_open || state.replicator.is_none() {
                    0x80071bc7u32 as i32 as i64 // NotReady, before replicator owner exists.
                } else {
                    0
                };
                local = state.request.local.clone();
                local.service_endpoint = status.service_address.clone();
                local.replication_endpoint = status.replication_address.clone();
                detail.service = state.request.service.name.clone();
                detail.partition = state.request.unit.id.id;
                detail.replica_id = local.id;
                detail.operation = state.operation;
                detail.operation_start = state.operation_start;
                detail.replicator_operation = state.operations.query(state.remotes.building());
                let (read, write) = status.access();
                detail.read_status = NativeServicePartitionAccessStatus::from(read);
                detail.write_status = NativeServicePartitionAccessStatus::from(write);
            }
        }
        Ok(w::QueryReply {
            error,
            timestamp: super::lifecycle::stopwatch(),
            unit: request.unit.clone(),
            local,
            detail,
        })
    }

    async fn reply(
        &self,
        unit: &Unit,
        kind: ProxyReplyKind,
        request: w::ProxyRequest,
        error: Option<Error>,
        api: Option<NativeApi>,
    ) -> Result<()> {
        self.reply_guarded(
            unit,
            kind,
            request,
            error,
            ReplyControl {
                api,
                revision: None,
            },
        )
        .await
    }

    async fn reply_guarded(
        &self,
        unit: &Unit,
        kind: ProxyReplyKind,
        request: w::ProxyRequest,
        error: Option<Error>,
        control: ReplyControl,
    ) -> Result<()> {
        self.authority.check()?;
        let revision = control.revision;
        let (endpoint, address, valid, failed_api, progress) = {
            let state = unit.state.lock().unwrap();
            let status = state.status.lock().unwrap();
            (
                status.service_address.clone(),
                status.replication_address.clone(),
                state.valid.clone(),
                control.api.unwrap_or(state.error_api),
                state.progress_initialized.then_some(status.progress),
            )
        };
        let mut local = request.local;
        local.service_endpoint = endpoint;
        local.replication_endpoint = address;
        if let Some(progress) = progress {
            local.first_lsn = progress.first;
            local.last_lsn = progress.last;
        }
        let failed = error.is_some();
        let reply = w::ProxyReply {
            unit: request.unit,
            local,
            remote: request.remote,
            flags: request.flags,
            error: w::ProxyError {
                error: error.as_ref().map_or(0, native_error),
                message: error.map_or_else(String::new, |error| error.to_string()),
                api: if failed {
                    failed_api
                } else {
                    NativeApi::default()
                }
                .into(),
            },
        };
        let authority = Arc::downgrade(&self.authority);
        let publish = kind != ProxyReplyKind::ReplicaClose && !failed;
        let frame_valid = valid.clone();
        let frame_revision = revision.clone();
        #[cfg(test)]
        if matches!(
            kind,
            ProxyReplyKind::BuildIdleReplica | ProxyReplyKind::RemoveIdleReplica
        ) {
            self.hold_remote_reply().await;
        }
        let sent = self
            .connection
            .rap()
            .send_stateful_reply(
                kind,
                reply,
                deadline_after(Duration::from_secs(5))?,
                Arc::new(move || {
                    authority
                        .upgrade()
                        .is_some_and(|authority| authority.check().is_ok())
                        && (!publish || frame_valid.load(Ordering::Acquire))
                        && frame_revision
                            .as_ref()
                            .is_none_or(RevisionFence::is_current)
                }),
            )
            .await;
        match sent {
            // A locally revoked queued Open reply is suppressed, not a
            // successful endpoint publication or a process-wide fault.
            Err(Error::Closed)
                if (publish && !valid.load(Ordering::Acquire)
                    || revision.as_ref().is_some_and(|fence| !fence.is_current()))
                    && self.authority.check().is_ok() =>
            {
                Ok(())
            }
            result => result,
        }
    }

    pub(crate) async fn quiesce(&self) -> Result<()> {
        let participants: Vec<_> = self
            .units
            .lock()
            .unwrap()
            .values()
            .map(|unit| {
                let mut state = unit.state.lock().unwrap();
                state.revoke();
                state.live = None;
                state.status.lock().unwrap().lifecycle = ReplicaLifecycle::Closed;
                if let Some(native) = &state.native {
                    native.retire_ledger();
                }
                (
                    state.replicator.take(),
                    state.service.take(),
                    state.reporting.clone(),
                )
            })
            .collect();
        for (replicator, service, reporting) in participants {
            if let Some(reporting) = reporting {
                reporting.quiesce().await?;
            }
            dispose(replicator, service, None, self.execution.clone()).await?;
        }
        self.stop_endpoint_retries().await?;
        let factories = std::mem::take(&mut *self.factories.lock().unwrap());
        final_release(factories, self.execution.clone()).await?;
        Ok(())
    }
}

async fn final_release<T: Send + 'static>(
    owned: T,
    execution: crate::extensions::ExecutionRuntime,
) -> Result<()> {
    execution
        .reserve_cleanup(Duration::from_millis(250))?
        .dispose(owned)
        .wait()
        .await
}

async fn dispose(
    replicator: Option<Arc<dyn IPrimaryReplicator>>,
    service: Option<Arc<dyn IStatefulServiceReplica>>,
    monitor: Option<Arc<Mutex<State>>>,
    execution: crate::extensions::ExecutionRuntime,
) -> Result<()> {
    let cleanup = execution.clone();
    execution
        .invoke_cleanup(Duration::from_millis(250), async move {
            if let Some(replicator) = &replicator {
                if let Some(state) = &monitor {
                    let mut state = state.lock().unwrap();
                    state.operation = NativeServiceOperation::None;
                    state.operations.track_lifecycle(NativeApiName::Abort);
                }
                replicator.abort();
                if let Some(state) = &monitor {
                    state.lock().unwrap().operations.finish_exclusive();
                }
            }
            if let Some(service) = &service {
                if let Some(state) = &monitor {
                    let mut state = state.lock().unwrap();
                    state.operation = NativeServiceOperation::Abort;
                    state.operation_start = super::lifecycle::filetime();
                }
                service.abort();
                if let Some(state) = &monitor {
                    state.lock().unwrap().operation = NativeServiceOperation::None;
                }
            }
            cleanup
                .reserve_cleanup(Duration::from_millis(250))?
                .dispose((replicator, service))
                .wait()
                .await
        })
        .await
}
fn initial_status(request: &w::ProxyRequest) -> ReplicaDiagnostics {
    ReplicaDiagnostics {
        lifecycle: ReplicaLifecycle::Closed,
        service_role: ReplicaRole::Unknown,
        replicator_role: ReplicaRole::Unknown,
        replicator_open: false,
        current_role: ReplicaRole::Unknown,
        current_epoch: api_epoch(&request.unit.current),
        previous_epoch: api_epoch(&request.unit.previous),
        configuration_stage: ConfigurationStage::Current,
        catch_up: CatchUpResult::NotStarted,
        minimum_replica_set_size: request.service.minimum as usize,
        configuration: vec![],
        service_address: String::new(),
        replication_address: String::new(),
        progress: ReplicationProgress::EMPTY,
    }
}
pub(crate) fn api_epoch(epoch: &w::Epoch) -> Epoch {
    if epoch.data_loss == 0 && epoch.configuration == 0 {
        Epoch::INVALID
    } else {
        Epoch {
            data_loss_number: epoch.data_loss,
            configuration_number: epoch.configuration,
        }
    }
}
fn role(value: w::NativeReplicaRole) -> Result<ReplicaRole> {
    value.try_into()
}
fn stale(current: &w::ProxyRequest, incoming: &w::ProxyRequest) -> bool {
    api_epoch(&current.unit.current) > api_epoch(&incoming.unit.current)
        || current.local.instance > incoming.local.instance
        || (current.local.instance == incoming.local.instance
            && current.local.id != incoming.local.id)
}
fn native_error(error: &Error) -> i64 {
    error.native_result_code()
}
