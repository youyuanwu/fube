//! Production, caller-driven bounded local RA/RAP on one owned activation.
//!
//! This is trusted local command authority, not FM/HM serving readiness.
//! `drive` advances retained adapter work; observation/drop never cancels it.
//! RA, IPC, lease and process supervision remain independently owned. Retain
//! this owner on Busy, Unknown or error; abandonment is not a cleanup receipt.
use super::{command, service_type, version};
use crate::control::dispatch::{ActionId, ActionScope, Queue};
use fube_hosting::{self as h, ipc, local::Activation};
use fube_ra::protocol::NativeProxyFlags;
use fube_ra::protocol::{NativeReplicaRole, NativeReplicaState};
use fube_ra::{entity as ra, protocol::*};
use fube_ra_store::KeyValueStore;
use fubst::serde::{from_slice_with_budget, to_vec, ObjectArray};
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

pub(crate) const SLOTS: usize = 32;
const MAX_HOST_REPLACEMENT_HISTORY: usize = 32;
const BODY: usize = 64 * 1024;
// Includes native RAP's runtime/remote/flags wrapper, RA normalization and full
// transport headers/CRC. Never acquire usage for an unsendable near-limit Add.
const ADD_BODY: usize = BODY - 4096;
const RETRY: Duration = Duration::from_secs(15);
#[cfg(feature = "qualification")]
pub const QUALIFICATION_RETRY_INTERVAL: Duration = RETRY;

mod rap_client;
mod rap_intake;
mod restart;
use rap_client::RapClient;
use rap_intake::Incoming;
pub use restart::{
    PersistedNodeReport, PersistedNodeReport as PersistedSingletonReport, PersistedNodeWatch,
    PersistedNodeWatch as PersistedSingletonWatch, PersistedStartup, VolatileStartup,
    VolatileStartup as StatelessStartup,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Activation(h::local::LocalError),
    Hosting(h::Error),
    Ra(ra::Failure),
    Capacity,
    Unsupported,
    Protocol,
    OwnerLost,
    Busy,
}
pub type Result<T> = std::result::Result<T, Error>;
impl From<ra::Failure> for Error {
    fn from(v: ra::Failure) -> Self {
        Self::Ra(v)
    }
}
impl From<h::Error> for Error {
    fn from(v: h::Error) -> Self {
        Self::Hosting(v)
    }
}
impl From<h::local::LocalError> for Error {
    fn from(v: h::local::LocalError) -> Self {
        Self::Activation(v)
    }
}

/// Native ProxyRequest/ProxyReply shapes. These are production codecs, not the
/// runtime's private records or a dependency on a test host.
pub mod rap {
    use super::*;
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Request {
        pub runtime: String,
        pub unit: FailoverUnit,
        pub local: Replica,
        pub remote: ObjectArray<Vec<Replica>>,
        pub service: Service,
        pub flags: NativeProxyFlags,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ProxyError {
        pub error: i64,
        pub message: String,
        pub api: ra::ApiNameDescription,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Reply {
        pub unit: FailoverUnit,
        pub local: Replica,
        pub remote: ObjectArray<Vec<Replica>>,
        pub error: ProxyError,
        pub flags: NativeProxyFlags,
    }
    pub fn request(
        registration: &ra::RuntimeRegistration,
        body: &AddInstance,
        flags: NativeProxyFlags,
    ) -> Request {
        Request {
            runtime: registration.runtime.clone(),
            unit: body.unit.clone(),
            local: body.replica.clone(),
            remote: ObjectArray(vec![]),
            service: body.service.clone(),
            flags,
        }
    }
    pub fn idle_request(body: &AddInstance, replica: &Replica) -> Request {
        Request {
            runtime: String::new(),
            unit: body.unit.clone(),
            local: body.replica.clone(),
            remote: ObjectArray(vec![replica.clone()]),
            service: Service::default(),
            flags: NativeProxyFlags::NONE,
        }
    }
    pub use idle_request as build_request;
}

struct Gate {
    live: Arc<AtomicBool>,
    ra: ra::ConsumerLifetime,
}
impl ipc::RegistrationConsumerGate for Gate {
    fn is_accepting(&self) -> bool {
        self.live.load(Ordering::SeqCst) && self.ra.is_accepting()
    }
}
#[derive(Debug)]
pub enum LocalDisposition {
    /// Transport write only; the semantic RA completion is a separate command.
    Written,
    WriteFailed,
    ExactUsageReleased,
    /// Exact original app host physically retired; logical H2 cleanup may remain.
    HostTerminated,
    RegistrationReferenceReleased,
    /// Constructed local health work under explicitly disabled HM processing.
    HealthProcessingDisabled,
    /// Trusted local semantic response; not an FM network send or ACK.
    LocalResponse,
    /// FM send/ACK is unsupported: original work remains in `external_pending`.
    ExternalPending,
}
#[derive(Debug)]
pub struct EffectReceipt {
    pub dispatch: ra::Dispatched,
    pub disposition: LocalDisposition,
}
#[derive(Debug)]
pub struct CommandReceipt {
    pub id: u64,
    pub result: ra::Result<ra::Disposition>,
}
#[derive(Debug, Clone)]
pub struct PackageRegistration {
    pub registered: bool,
    pub unregistered_at: Option<Instant>,
    pub health_sources_released: u64,
}
#[derive(Clone)]
enum Work {
    GetLsn(Arc<GetLsn>, NodeInstance, GenerationHeader),
    GetLsnReply(Arc<GetLsnReply>, NodeInstance, GenerationHeader),
    ReplicaStatus(ra::ConfigurationCompletion),
    StandbyStatus(ra::ConfigurationCompletion),
    CancelledCatchup(
        ra::ConfigurationCompletion,
        fube_ra::protocol::NativeInterfaceName,
    ),
    Endpoint(Arc<AddInstance>),
    EndpointAck(Arc<AddInstanceReply>, NodeInstance, GenerationHeader),
    Reconfigure(
        Arc<DoReconfiguration>,
        NodeInstance,
        GenerationHeader,
        ra::ReconfigurationOrigin,
    ),
    Deactivate(Arc<Deactivate>, NodeInstance, GenerationHeader),
    Deactivated(Arc<DeactivateReply>, NodeInstance, GenerationHeader),
    Activate(Arc<Activate>, NodeInstance, GenerationHeader),
    Activated(Arc<ActivateReply>, NodeInstance, GenerationHeader),
    Configured(
        ra::ConfigurationCompletion,
        fube_ra::protocol::NativeInterfaceName,
    ),
    RetryConfiguration(PartitionId),
    BuildIdle(PartitionId),
    Built(ra::BuildCompletion),
    RemoveIdle(PartitionId),
    Removed(ra::RemovalCompletion),
    PeerIdle(PartitionId, Replica),
    PeerCreate(Arc<CreateReplica>, NodeInstance, GenerationHeader),
    PeerReply(Arc<CreateReplicaReply>, NodeInstance, GenerationHeader),
    Status(ServiceType, u64, bool),
    Load(Box<ReportLoad>),
    Fault(Box<ra::ProxyFault>),
    Description(Box<ra::ServiceDescriptionCompletion>),
    Add(Arc<AddInstance>, NodeInstance, GenerationHeader),
    StatefulOpen(Arc<AddInstance>),
    PrimaryOpen(Arc<AddInstance>),
    AddPrimary(Arc<AddPrimary>, NodeInstance, GenerationHeader),
    AddReplica(Arc<AddReplica>, NodeInstance, GenerationHeader),
    RemoveReplica(Arc<RemoveReplica>, NodeInstance, GenerationHeader),
    Fm(FmWork),
    Close(PartitionId, ra::CloseMode),
    ReleaseStandbyUsage(PartitionId, u64),
    Registered(ra::RegistrationCompletion),
    Open(ra::OpenCompletion),
    Reopen(ra::OpenCompletion),
    Closed(ra::CloseCompletion),
    Event(ipc::Delivery, ra::EntityId),
    Retry(PartitionId, bool),
    RetryDescription(PartitionId),
}
impl Work {
    fn native_control(&self) -> bool {
        matches!(
            self,
            Self::GetLsn(..)
                | Self::GetLsnReply(..)
                | Self::EndpointAck(..)
                | Self::Reconfigure(..)
                | Self::Deactivate(..)
                | Self::Deactivated(..)
                | Self::Activate(..)
                | Self::Activated(..)
                | Self::PeerCreate(..)
                | Self::PeerReply(..)
                | Self::Add(..)
                | Self::AddPrimary(..)
                | Self::AddReplica(..)
                | Self::RemoveReplica(..)
                | Self::Fm(
                    FmWork::TypeStatusReply(..)
                        | FmWork::NodeActivate(..)
                        | FmWork::NodeDeactivate(..)
                        | FmWork::NodeUpdateService(..)
                        | FmWork::Remove(..)
                        | FmWork::DeleteReplica(..)
                        | FmWork::ReplicaUpReply(..)
                        | FmWork::ServiceTypeReply(..)
                )
        )
    }
}
/// Narrow network adapter commands. The adapter owns the admitted session;
/// source/generation are still validated here and by the RA. Captured work is
/// never semantic acknowledgement.
#[derive(Clone)]
pub enum FmWork {
    CaptureTypeStatus,
    CleanupTypeStatus,
    CheckNodeDeactivation(i64),
    TypeStatusReply(bool, ServiceTypeUpdateReply, NodeInstance, GenerationHeader),
    NodeActivate(NodeActivateRequest, NodeInstance, GenerationHeader),
    NodeDeactivate(NodeDeactivateRequest, NodeInstance, GenerationHeader),
    NodeUpdateService(
        Box<NodeUpdateServiceRequest>,
        NodeInstance,
        GenerationHeader,
    ),
    CloseNodeUnit(PartitionId, i64),
    UpdateNodeUnit(PartitionId, u64, Box<NodeUpdateServiceRequest>),
    Remove(Box<RemoveInstance>, NodeInstance, GenerationHeader),
    DeleteReplica(Box<DeleteReplica>, NodeInstance, GenerationHeader),
    ReplicaUpReply(ReplicaUp, NodeInstance, GenerationHeader),
    ServiceTypeReply(ServiceTypeNotification, NodeInstance, GenerationHeader),
    CaptureServiceTypeWork(u64),
    CompleteServiceTypeWork(u64),
    ServiceTypeRetryTimer(u64),
    RetryReport(PartitionId),
}
struct Pending {
    id: u64,
    work: Work,
    ticket: Option<ra::Ticket>,
    pre_open: Option<u64>,
}
struct Usage {
    lookup: u64,
    owner: Option<h::Acquisition>,
    paired: bool,
}
struct Sending {
    dispatch: ra::Dispatched,
    send: ipc::LifecycleSend,
    previous_route: Option<Route>,
}
struct Route {
    runtime: String,
    client: RapClient,
}

/// Positive original-runtime instance-disposal lineage. This is a trusted-local
/// observation, not a native reply or permission to adopt a process. IDs belong
/// to distinct namespaces; only the retained original owners authorize release.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceDisposal {
    #[serde(with = "disposal_body")]
    pub body: AddInstance,
    pub host: String,
    pub runtime: String,
    pub command: u64,
    pub ra_operation: u64,
    pub lookup: u64,
    pub acquisition: u64,
}
/// An applied Delete of an original peer replica that never issued Open/Close.
/// This certifies committed absence, not disposal of a runtime/service object.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaAbsence {
    #[serde(with = "disposal_body")]
    pub body: AddInstance,
    pub command: u64,
    pub ra_operation: u64,
}
/// Original peer creation cancelled before registration adoption/RAP Open.
/// Outstanding lookup offers must drain before this can be published.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreOpenCancellation {
    #[serde(with = "disposal_body")]
    pub body: AddInstance,
    pub creation: u64,
    pub command: u64,
    pub ra_operation: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreOpenRegistrationFailure {
    #[serde(with = "disposal_body")]
    pub body: AddInstance,
    pub creation: u64,
    pub lookup: u64,
    pub command: u64,
    pub ra_operation: u64,
    pub error: i64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailedRegistrationDeletion {
    pub failure: PreOpenRegistrationFailure,
    pub command: u64,
    pub ra_operation: u64,
}
/// An original runtime's failed Open reply follows Abort and final release,
/// not a successful Close. Its Applied failure and usage release are separate.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeOpenFailure {
    pub disposal: InstanceDisposal,
    pub creation: u64,
    pub error: i64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailedOpenDeletion {
    pub failure: RuntimeOpenFailure,
    pub command: u64,
    pub ra_operation: u64,
}
/// Committed metadata deletion after actual original app-process loss.
/// This certifies neither graceful disposal nor permission to reuse a lifetime.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaLoss {
    #[serde(with = "disposal_body")]
    pub body: AddInstance,
    pub creation: u64,
    pub operation: u64,
    pub host: String,
    pub app_pid: u32,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaHostReplacement {
    #[serde(with = "disposal_body")]
    pub predecessor: AddInstance,
    pub old_host: String,
    pub new_host: String,
    pub old_app_pid: u32,
    pub old_runtime_root: PathBuf,
    pub old_app_reaped: bool,
    pub old_group_drained: bool,
    pub old_root_removed: bool,
    pub old_cleanup_forced: bool,
    pub app_pid: u32,
    pub runtime_root: PathBuf,
}
struct ActivationPlan {
    package: PathBuf,
    application: String,
    parameters: Vec<(String, String)>,
}
fn lost_replica_metadata(state: &ra::EntityState) -> bool {
    (state.fm_primary
        || state
            .peer_creation
            .as_ref()
            .is_some_and(|p| p.host_down && p.delete_operation != 0))
        && state.phase == ra::Phase::Closed
        && state.local_deleted
        && state.cleanup_pending
        && state.fm_stage == ra::FmStage::None
        && (!state.fm_primary || state.primary_deactivation == Some((Epoch::default(), -2)))
        && state.runtime.is_none()
        && state.usage.is_none()
        && state.registration_lookups.is_empty()
        && ra::replica_replacement_metadata(state)
}
fn pre_open_cancelled(state: &ra::EntityState, creation: u64) -> bool {
    state.phase == ra::Phase::Closed
        && state.local_deleted
        && state.cleanup_pending
        && state.open_token == creation
        && creation != 0
        && state.close_token != 0
        && state.runtime.is_none()
        && state.usage.is_none()
        && state.peer_creation.is_some()
        && state.remote_idles.is_empty()
        && state.fm_stage == ra::FmStage::None
}
fn never_created(state: &ra::EntityState) -> bool {
    state.phase == ra::Phase::Closed
        && state.local_deleted
        && state.cleanup_pending
        && state.open_token == 0
        && state.close_token == 0
        && state.runtime.is_none()
        && state.usage.is_none()
        && state.peer_creation.is_none()
        && state.remote_idles.is_empty()
        && state.registration_lookups.is_empty()
        && state.fm_stage == ra::FmStage::None
}
mod disposal_body {
    use super::*;
    pub fn serialize<S: serde::Serializer>(
        body: &AddInstance,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        to_vec(body)
            .map_err(serde::ser::Error::custom)?
            .serialize(serializer)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<AddInstance, D::Error> {
        let bytes = Vec::<u8>::deserialize(deserializer)?;
        decode(&bytes).map_err(|error| serde::de::Error::custom(format!("{error:?}")))
    }
}
struct DisposalWitness {
    proof: InstanceDisposal,
    close_token: u64,
    applied: bool,
    released: bool,
}
struct OpenFailureWitness {
    disposal: DisposalWitness,
    creation: u64,
    error: i64,
}

/// One singleton service/package owner. Finite adapter escrow: 32 commands,
/// effects/receipts and acquisitions each, 64KiB wire bodies, 32 external pending
/// obligations. Canonical decode bounds allocation before command acceptance.
pub struct Node {
    activation: Activation,
    ra: Arc<ra::Executor>,
    authority: Arc<dyn ra::FmAuthority>,
    admission: ra::Admission,
    live: Arc<AtomicBool>,
    failure_fenced: bool,
    pending: VecDeque<Pending>,
    commands: VecDeque<CommandReceipt>,
    // Session-local witnesses only. Neither a callback nor an enqueued command
    // proves which FM command produced an emitted operation.
    pub(crate) applied_intent: Option<(u64, u64)>,
    completed_rap: Option<u64>,
    effects: VecDeque<ra::Dispatched>,
    receipts: VecDeque<EffectReceipt>,
    receipt_base: u128,
    external: Queue,
    usage: Vec<Usage>,
    sending: Option<Sending>,
    selected: Option<AddInstance>,
    next: u64,
    retry_at: Instant,
    statuses: ra::LocalStatusConsumer,
    package_registration: PackageRegistration,
    retained_delivery: Option<ipc::Delivery>,
    last_error: Option<Error>,
    route: Option<Route>,
    held_reply: Option<ipc::LifecycleReply>,
    rejected_reply: Option<ipc::LifecycleReply>,
    disposal: Option<DisposalWitness>,
    absence: Option<ReplicaAbsence>,
    pre_open: Option<PreOpenCancellation>,
    registration_failure: Option<PreOpenRegistrationFailure>,
    failed_registration: Option<FailedRegistrationDeletion>,
    open_failure: Option<OpenFailureWitness>,
    failed_open: Option<FailedOpenDeletion>,
    host_predecessors: Vec<Arc<AddInstance>>,
    activation_plan: Option<ActivationPlan>,
    activation_predecessor: Option<Arc<AddInstance>>,
    host_replacements: Vec<ReplicaHostReplacement>,
    host_replacement_count: usize,
    #[cfg(feature = "qualification")]
    hold_replies: bool,
}
impl Node {
    fn persisted_pair(&self) -> bool {
        self.activation.profile() == h::local::Profile::PersistedStatefulPair
    }

    fn fm_primary_profile(&self) -> bool {
        matches!(
            self.activation.profile(),
            h::local::Profile::VolatileStatefulFmPrimary
                | h::local::Profile::VolatileStatefulExternalFm { .. }
        )
    }

    fn peer_profile(&self) -> bool {
        matches!(
            self.activation.profile(),
            h::local::Profile::VolatileStatefulLifecycle
                | h::local::Profile::VolatileStatefulExternalFm { .. }
        )
    }

    /// Takes an unstarted Activation and creates its dedicated RA executor.
    /// The original lifetime gate is installed before process/session admission.
    pub fn new(
        activation: Activation,
        store: Arc<dyn KeyValueStore>,
        admission: ra::Admission,
        settings: ra::Settings,
    ) -> Result<Self> {
        let authority = Arc::new(admission.fm_source.clone());
        Self::new_with_fm_authority(activation, store, admission, settings, authority)
    }

    pub fn new_with_fm_authority(
        activation: Activation,
        store: Arc<dyn KeyValueStore>,
        admission: ra::Admission,
        mut settings: ra::Settings,
        authority: Arc<dyn ra::FmAuthority>,
    ) -> Result<Self> {
        if activation.profile() == h::local::Profile::VolatileStatefulRegistration
            || activation.identity().is_some()
            || activation.is_persisted_successor()
            || !admission.owner_ready
            || !admission.node_open
            || !admission.node_activated
            || admission.fabric_upgrading
        {
            return Err(Error::Unsupported);
        }
        Self::limit_settings(&mut settings, activation.profile());
        let ra = ra::Executor::new_with_fm_authority(
            store,
            admission.clone(),
            settings,
            authority.clone(),
        )?;
        Self::from_executor(activation, ra, admission, authority)
    }

    fn limit_settings(settings: &mut ra::Settings, profile: h::local::Profile) {
        settings.max_entities = 1;
        settings.persisted_pair = profile == h::local::Profile::PersistedStatefulPair;
        settings.persisted_quorum = profile == h::local::Profile::PersistedStatefulQuorum;
        settings.persisted_local_primary =
            profile == h::local::Profile::PersistedStatefulPrimaryLifecycle;
        settings.allow_active_replica_delete = matches!(
            profile,
            h::local::Profile::VolatileStatefulExternalFm { .. }
        );
        settings.max_command_bytes = settings.max_command_bytes.min(BODY);
        settings.max_effects = settings.max_effects.min(SLOTS);
        settings.max_registration_lookups = settings.max_registration_lookups.min(SLOTS);
    }

    fn from_executor(
        mut activation: Activation,
        ra: ra::Executor,
        admission: ra::Admission,
        authority: Arc<dyn ra::FmAuthority>,
    ) -> Result<Self> {
        let ra = Arc::new(ra);
        let live = Arc::new(AtomicBool::new(true));
        activation.bind_consumer(Arc::new(Gate {
            live: live.clone(),
            ra: ra.consumer_lifetime(),
        }))?;
        Ok(Self {
            activation,
            ra,
            authority,
            admission,
            live,
            failure_fenced: false,
            pending: VecDeque::new(),
            commands: VecDeque::new(),
            applied_intent: None,
            completed_rap: None,
            effects: VecDeque::new(),
            receipts: VecDeque::new(),
            receipt_base: 0,
            external: Queue::default(),
            usage: vec![],
            sending: None,
            selected: None,
            next: 0,
            retry_at: Instant::now() + RETRY,
            statuses: ra::LocalStatusConsumer::new(1, BODY)?,
            package_registration: PackageRegistration {
                registered: false,
                unregistered_at: None,
                health_sources_released: 0,
            },
            retained_delivery: None,
            last_error: None,
            route: None,
            held_reply: None,
            rejected_reply: None,
            disposal: None,
            absence: None,
            pre_open: None,
            registration_failure: None,
            failed_registration: None,
            open_failure: None,
            failed_open: None,
            host_predecessors: Vec::new(),
            activation_plan: None,
            activation_predecessor: None,
            host_replacements: Vec::new(),
            host_replacement_count: 0,
            #[cfg(feature = "qualification")]
            hold_replies: false,
        })
    }
    pub fn start(
        &mut self,
        package: &Path,
        application: &str,
        parameters: &[(String, String)],
    ) -> Result<()> {
        if !self.live.load(Ordering::SeqCst) || !self.ra.consumer_lifetime().is_accepting() {
            return Err(Error::OwnerLost);
        }
        self.activation.start(package, application, parameters)?;
        self.activation_plan = Some(ActivationPlan {
            package: package.to_owned(),
            application: application.to_owned(),
            parameters: parameters.to_owned(),
        });
        Ok(())
    }
    pub fn activation(&self) -> &Activation {
        &self.activation
    }
    /// Latest physical replacement observations; older diagnostics may be evicted.
    pub fn host_replacements(&self) -> &[ReplicaHostReplacement] {
        &self.host_replacements
    }
    pub fn host_replacement_count(&self) -> usize {
        self.host_replacement_count
    }
    fn record_host_replacement(&mut self, receipt: ReplicaHostReplacement) {
        if self.host_replacements.len() == MAX_HOST_REPLACEMENT_HISTORY {
            self.host_replacements.remove(0);
        }
        self.host_replacements.push(receipt);
        self.host_replacement_count += 1;
    }
    pub fn retire_lost_primary_host(&mut self) -> Result<bool> {
        self.retire_lost_replica_host()
    }
    pub fn replace_lost_primary_host(&mut self, activation: Activation) -> Result<()> {
        self.replace_lost_replica_host(activation)
    }
    /// Retire the physically lost volatile replica owner without replacing RA.
    pub fn retire_lost_replica_host(&mut self) -> Result<bool> {
        let selected = self.selected.as_ref().ok_or(Error::Unsupported)?;
        let snapshot = self.ra.snapshot(selected.unit.id.guid.0);
        let state = snapshot.committed.ok_or(Error::Busy)?;
        if !matches!(
            self.activation.profile(),
            h::local::Profile::VolatileStatefulFmPrimary
                | h::local::Profile::VolatileStatefulLifecycle
                | h::local::Profile::VolatileStatefulExternalFm { .. }
        ) || snapshot.fenced
            || !lost_replica_metadata(&state)
            || self.last_error.is_some()
            || self.rejected_reply.is_some()
        {
            return Err(Error::Unsupported);
        }
        if self.activation.observe_process_exit()?.is_none() {
            return Ok(false);
        }
        self.stop_admission();
        let cleaned = match self.activation.terminate() {
            Ok(cleaned) => cleaned,
            Err(h::local::LocalError::Busy) => false,
            Err(error) => return Err(error.into()),
        };
        Ok(cleaned && self.quiescent() && self.commands.is_empty() && self.receipts.is_empty())
    }

    /// Install a new, unstarted host only after exact old-owner physical cleanup.
    pub fn replace_lost_replica_host(&mut self, mut activation: Activation) -> Result<()> {
        if self.failure_fenced {
            return Err(Error::OwnerLost);
        }
        if !self.retire_lost_replica_host()?
            || !self.activation.producers_stopped()
            || !self.activation.deliveries_drained()
            || !self.activation.cleanup_status().directory_released
            || self
                .activation
                .process_status()
                .is_none_or(|p| !p.reaped || !p.group_drained)
            || activation.identity().is_some()
            || activation.profile() != h::local::Profile::VolatileStatefulLifecycle
        {
            return Err(Error::Busy);
        }
        // Never revive the gate retained by the old IPC session.
        let live = Arc::new(AtomicBool::new(true));
        activation.bind_consumer(Arc::new(Gate {
            live: live.clone(),
            ra: self.ra.consumer_lifetime(),
        }))?;
        let entity = self
            .selected
            .as_ref()
            .ok_or(Error::Unsupported)?
            .unit
            .id
            .guid
            .0;
        self.host_predecessors.push(
            self.ra
                .snapshot(entity)
                .committed
                .ok_or(Error::Busy)?
                .body
                .clone(),
        );
        self.activation = activation;
        self.live = live;
        self.route = None;
        self.held_reply = None;
        self.selected = None;
        self.package_registration.registered = false;
        Ok(())
    }
    pub fn snapshot(&self, unit: ra::EntityId) -> ra::Snapshot {
        self.ra.snapshot(unit)
    }
    pub fn retained_usage(&self) -> usize {
        self.usage.len()
    }
    pub fn external_pending(&self) -> &[ra::Dispatched] {
        self.external.as_slice()
    }
    /// Transfer original external obligations into a bounded FM adapter escrow.
    /// This does not acknowledge them. The caller must retain each transferred
    /// item until its scheduling/send responsibility completes; semantic
    /// notification/report pending state remains in RA until a matched reply.
    pub fn take_external_up_to(&mut self, maximum: usize) -> Vec<ra::Dispatched> {
        self.external
            .take_up_to(maximum)
            .map(|(_, dispatch)| dispatch)
            .collect()
    }
    pub(crate) fn take_ordered_external(
        &mut self,
        maximum: usize,
    ) -> Vec<(ActionId, ra::Dispatched)> {
        // An uncollected receipt may still precede this external action.
        let ready = self
            .external
            .entries()
            .take(maximum)
            .take_while(|(id, _)| id.0 < self.receipt_base)
            .count();
        self.external.take_up_to(ready).collect()
    }
    pub(crate) fn admit_fm(
        &self,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<()> {
        match self.ra.admit_fm(source, generation)? {
            ra::FmAdmission::Admitted => Ok(()),
            ra::FmAdmission::Stale => Err(Error::Protocol),
        }
    }
    /// A fixed-profile FM session cannot silently widen local Add authority.
    pub fn add_from_fm(
        &mut self,
        body: AddInstance,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        if self.activation.profile() != h::local::Profile::Stateless {
            return Err(Error::Unsupported);
        }
        self.admit_fm(source, generation)?;
        self.authorize_open(
            body,
            NativeReplicaRole::None,
            Some((source.clone(), generation.clone())),
        )
    }
    pub fn fm_work(&mut self, work: FmWork) -> Result<u64> {
        let stateless = self.activation.profile() == h::local::Profile::Stateless;
        let peer_work = self.peer_profile()
            && self.ra.peer().is_some()
            && matches!(
                work,
                FmWork::NodeDeactivate(..)
                    | FmWork::CheckNodeDeactivation(..)
                    | FmWork::CloseNodeUnit(..)
                    | FmWork::CaptureTypeStatus
                    | FmWork::CleanupTypeStatus
                    | FmWork::TypeStatusReply(..)
                    | FmWork::ServiceTypeReply(..)
                    | FmWork::CaptureServiceTypeWork(_)
                    | FmWork::CompleteServiceTypeWork(_)
                    | FmWork::ServiceTypeRetryTimer(_)
                    | FmWork::DeleteReplica(..)
                    | FmWork::RetryReport(_)
                    | FmWork::ReplicaUpReply(..)
            );
        if !stateless && !self.fm_primary_profile() && !peer_work {
            return Err(Error::Unsupported);
        }
        if !stateless
            && !matches!(
                work,
                FmWork::NodeActivate(..)
                    | FmWork::CaptureTypeStatus
                    | FmWork::CleanupTypeStatus
                    | FmWork::CheckNodeDeactivation(..)
                    | FmWork::TypeStatusReply(..)
                    | FmWork::NodeDeactivate(..)
                    | FmWork::NodeUpdateService(..)
                    | FmWork::CloseNodeUnit(..)
                    | FmWork::UpdateNodeUnit(..)
                    | FmWork::DeleteReplica(..)
                    | FmWork::ReplicaUpReply(..)
                    | FmWork::RetryReport(_)
                    | FmWork::ServiceTypeReply(..)
                    | FmWork::CaptureServiceTypeWork(_)
                    | FmWork::CompleteServiceTypeWork(_)
                    | FmWork::ServiceTypeRetryTimer(_)
            )
        {
            return Err(Error::Unsupported);
        }
        if stateless && matches!(work, FmWork::DeleteReplica(..)) {
            return Err(Error::Unsupported);
        }
        match &work {
            FmWork::NodeActivate(_, source, generation)
            | FmWork::TypeStatusReply(_, _, source, generation)
            | FmWork::NodeDeactivate(_, source, generation) => self.admit_fm(source, generation)?,
            FmWork::Remove(body, source, generation) => {
                self.admit_fm(source, generation)?;
                if self
                    .selected
                    .as_ref()
                    .is_none_or(|b| b.unit.id != body.replica.0.unit.id)
                {
                    return Err(Error::Unsupported);
                }
            }
            FmWork::NodeUpdateService(body, source, generation) => {
                self.admit_fm(source, generation)?;
                if let Some(selected) = &self.selected {
                    let service = &body.service;
                    if service.name == selected.service.name
                        && service.instance == selected.service.instance
                        && (service.stateful != selected.service.stateful
                            || service.persisted
                            || service.group
                            || service.service_type != selected.service.service_type
                            || service.application != selected.service.application
                            || service.version != selected.service.version
                            || service.target != 1
                            || service.minimum != 1
                            || service.partitions != 1
                            || service.activation_mode
                                != NativeServicePackageActivationMode::SharedProcess
                            || !service.scaling.0.is_empty())
                    {
                        return Err(Error::Unsupported);
                    }
                }
            }
            FmWork::DeleteReplica(body, source, generation) => {
                self.admit_fm(source, generation)?;
                let incoming = &body.replica.0;
                self.check_service(incoming, true)?;
                let current = self.ra.snapshot(incoming.unit.id.guid.0).committed;
                let closed = current
                    .as_ref()
                    .is_some_and(|state| state.phase == ra::Phase::Closed);
                let stale_host = self.host_predecessors.iter().any(|old| {
                    incoming.unit == old.unit
                        && incoming.service == old.service
                        && incoming.replica.node == old.replica.node
                        && incoming.replica.id == old.replica.id
                        && incoming.replica.instance == old.replica.instance
                        && current.as_ref().is_some_and(|s| {
                            incoming.replica.id < s.body.replica.id
                                && incoming.replica.instance < s.body.replica.instance
                                && incoming.unit.current.older_than(s.body.unit.current)
                        })
                });
                // Whole-service teardown may delete an original active member.
                // Legacy peer profiles still require their retirement/loss gates.
                let external_active = matches!(
                    self.activation.profile(),
                    h::local::Profile::VolatileStatefulExternalFm { .. }
                ) && current.as_ref().is_some_and(|state| {
                    matches!(
                        state.body.replica.current_role,
                        NativeReplicaRole::Secondary | NativeReplicaRole::Primary
                    ) && (state.fm_primary || state.peer_creation.is_some())
                        && state.body.replica.node == incoming.replica.node
                        && state.body.replica.id == incoming.replica.id
                        && incoming.replica.instance <= state.body.replica.instance
                        && state.body.unit.current == incoming.unit.current
                        && state.body.service == incoming.service
                });
                if peer_work && !stale_host && !external_active {
                    let eligible = match &current {
                        None => self.selected.is_none() || self.pending.iter().any(|pending| {
                            matches!(&pending.work, Work::Fm(FmWork::DeleteReplica(original, ..))
                                if original == body)
                        }),
                        Some(state) => {
                            (state.body.replica.id == incoming.replica.id
                                || self.selected.as_ref().is_some_and(|selected| {
                                    incoming.replica.id == selected.replica.id
                                        && incoming.replica.instance <= selected.replica.instance
                                        && state.body.replica.id > selected.replica.id
                                        && state.body.replica.instance > selected.replica.instance
                                }))
                                && ((never_created(state)
                                    && state.body.replica.instance == incoming.replica.instance)
                                    || (state.peer_creation.is_some()
                                        && (state.body.replica.current_role
                                            == NativeReplicaRole::Idle
                                            || (incoming.replica.id < state.body.replica.id
                                                && incoming.replica.instance
                                                    < state.body.replica.instance)
                                            || (state.phase == ra::Phase::Closed
                                                && state.reconfiguration.as_ref().is_some_and(
                                                    |c| {
                                                        c.stage == ra::ConfigurationStage::Retiring
                                                            || (c.stage
                                                                == ra::ConfigurationStage::Complete
                                                                && state.peer_host_loss())
                                                    },
                                                )))))
                        }
                    };
                    if !eligible
                        || (current.is_none()
                            && (incoming.replica.current_role != NativeReplicaRole::Idle
                                || incoming.replica.previous_role != NativeReplicaRole::None
                                || incoming.replica.state != NativeReplicaState::InBuild
                                || !incoming.replica.up
                                || incoming.replica.version != incoming.service.version
                                || !incoming.replica.service_endpoint.is_empty()
                                || !incoming.replica.replication_endpoint.is_empty()))
                    {
                        return Err(Error::Unsupported);
                    }
                }
                let retained_delete = current.as_ref().is_some_and(|state| {
                    state
                        .peer_creation
                        .as_ref()
                        .is_some_and(|peer| peer.delete_operation != 0)
                });
                if (!self.live.load(Ordering::SeqCst) && !closed && !retained_delete)
                    || !self.ra.consumer_lifetime().is_accepting()
                    || self.selected.as_ref().is_some_and(|selected| {
                        incoming.unit.id != selected.unit.id
                            || incoming.unit.consistency != selected.unit.consistency
                            || (incoming.service != selected.service
                                && current.as_ref().is_none_or(|s| {
                                    incoming.service != s.body.service
                                        && s.reconfiguration.as_ref().is_none_or(|c| {
                                            !c.history.iter().any(|b| b.service == incoming.service)
                                        })
                                }))
                    })
                    || incoming.replica.id < 0
                    || incoming.replica.instance < 0
                    || to_vec(body).map_err(|_| Error::Protocol)?.len() > ADD_BODY
                {
                    return Err(Error::Unsupported);
                }
            }
            FmWork::ReplicaUpReply(_, source, generation)
            | FmWork::ServiceTypeReply(_, source, generation) => {
                self.admit_fm(source, generation)?;
            }
            _ => {}
        }
        if !stateless {
            match &work {
                FmWork::RetryReport(unit) => {
                    if self
                        .selected
                        .as_ref()
                        .is_none_or(|body| &body.unit.id != unit)
                    {
                        return Err(Error::Unsupported);
                    }
                }
                FmWork::ReplicaUpReply(body, ..) => {
                    let info = body.replicas.0.first().or_else(|| body.dropped.0.first());
                    if body.last
                        || body.from_fmm
                        || body.replicas.0.len() + body.dropped.0.len() != 1
                        || self.selected.as_ref().is_none_or(|selected| {
                            info.is_none_or(|info| info.unit.id != selected.unit.id)
                        })
                    {
                        return Err(Error::Unsupported);
                    }
                }
                _ => {}
            }
        }
        let selected = match &work {
            FmWork::DeleteReplica(body, ..) if self.selected.is_none() => {
                Some(body.replica.0.clone())
            }
            _ => None,
        };
        let id = self.enqueue(Work::Fm(work))?;
        if let Some(selected) = selected {
            self.selected = Some(selected);
        }
        Ok(id)
    }
    pub fn package_registration(&self) -> &PackageRegistration {
        &self.package_registration
    }
    pub fn has_service_type_status(&self) -> bool {
        self.ra.has_service_type_status()
    }
    pub fn native_config(&self) -> Arc<ra::NativeConfig> {
        self.ra.config()
    }
    pub fn pending_node_deactivation(&self) -> Option<i64> {
        self.ra.pending_node_deactivation()
    }
    pub fn generation_state(&self) -> ra::GenerationState {
        self.ra.generation_state()
    }
    pub fn bind_peer(&self, source: NodeInstance) -> Result<()> {
        Ok(self.ra.bind_peer(source)?)
    }
    pub fn bind_peers(&self, sources: Vec<NodeInstance>) -> Result<()> {
        Ok(self.ra.bind_peers(sources)?)
    }

    /// Pin a common first election after the original local Primary has
    /// drained. The caller still owns FM retirement and explicit dispatch.
    pub fn bind_persisted_quorum_loss(
        &self,
        retired: &Node,
        candidate: &NodeInstance,
    ) -> Result<DoReconfiguration> {
        if self.activation.profile() != h::local::Profile::PersistedStatefulQuorum
            || retired.activation.profile() != self.activation.profile()
            || !self.live.load(Ordering::SeqCst)
            || self.failure_fenced
            || !self.execution_quiescent()
            || !retired.quiescent()
            || !retired.ra.closed_cleanly()
            || retired.fm_session() != self.fm_session()
        {
            return Err(Error::Unsupported);
        }
        retired.activation.check_persisted_retirement()?;
        let selected = self.selected.as_ref().ok_or(Error::Unsupported)?;
        let snapshot = retired.snapshot(selected.unit.id.guid.0);
        if snapshot.fenced {
            return Err(Error::Busy);
        }
        let old = snapshot.committed.ok_or(Error::Unsupported)?;
        Ok(self
            .ra
            .bind_persisted_quorum_loss(&old, candidate, &self.fm_session())?)
    }

    /// Check all three acknowledged local inventories before installing any route.
    pub fn bind_persisted_quorum_return(
        primary: (&mut Self, &ra::LfumInventory),
        secondary: (&mut Self, &ra::LfumInventory),
        former: (&mut Self, &ra::LfumInventory),
    ) -> Result<AddReplica> {
        for node in [&mut *primary.0, &mut *secondary.0, &mut *former.0] {
            if node.activation.profile() != h::local::Profile::PersistedStatefulQuorum
                || node.failure_fenced
                || !node.live.load(Ordering::SeqCst)
                || !node.execution_quiescent()
                || node.last_error.is_some()
                || !node.activation.poll_registration()?
            {
                return Err(Error::Busy);
            }
        }
        Ok(ra::Executor::bind_persisted_quorum_return(
            (&primary.0.ra, primary.1),
            (&secondary.0.ra, secondary.1),
            (&former.0.ra, former.1),
        )?)
    }

    fn admit_quorum_peer(
        &self,
        unit: &FailoverUnit,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<()> {
        if !self.live.load(Ordering::SeqCst)
            || self.failure_fenced
            || generation.for_fm_replica
            || generation.number != self.generation_state().receive
            || !self.ra.quorum_survivor(unit.id.guid.0, source)
        {
            return Err(Error::Unsupported);
        }
        Ok(())
    }

    fn admit_quorum_deactivation(
        &self,
        unit: &FailoverUnit,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<()> {
        if self.live.load(Ordering::SeqCst)
            && !self.failure_fenced
            && self.ra.quorum_return_peer(source, generation)
        {
            return Ok(());
        }
        self.admit_quorum_peer(unit, source, generation)
    }

    pub fn replace_peer_after_fencing(
        &self,
        previous: &NodeInstance,
        replacement: NodeInstance,
    ) -> Result<()> {
        self.replace_peer_binding(previous, replacement)
            .map_err(Into::into)
    }
    pub(crate) fn replace_peer_binding(
        &self,
        previous: &NodeInstance,
        replacement: NodeInstance,
    ) -> ra::Result<()> {
        self.ra.replace_peer_after_fencing(previous, replacement)
    }
    pub fn create_idle_on_peer(&mut self, replica: Replica) -> Result<u64> {
        if !self.fm_primary_profile()
            || !self.live.load(Ordering::SeqCst)
            || !self.ra.is_peer(&replica.node)
        {
            return Err(Error::Unsupported);
        }
        let unit = self
            .selected
            .as_ref()
            .ok_or(Error::Unsupported)?
            .unit
            .id
            .clone();
        if !self.ra.node_activation().activated
            || self
                .ra
                .snapshot(unit.guid.0)
                .committed
                .is_none_or(|state| state.phase != ra::Phase::Ready || !state.fm_primary)
        {
            return Err(Error::Busy);
        }
        self.enqueue(Work::PeerIdle(unit, replica))
    }
    /// Copy into the already opened original peer; no FM or quorum completion.
    pub fn build_idle_on_peer(&mut self) -> Result<u64> {
        self.control_idle_on_peer(false)
    }
    /// Remove only the original Primary's Idle session, not the remote service.
    pub fn remove_idle_on_peer(&mut self) -> Result<u64> {
        self.control_idle_on_peer(true)
    }
    fn control_idle_on_peer(&mut self, remove: bool) -> Result<u64> {
        if !self.fm_primary_profile()
            || !self.live.load(Ordering::SeqCst)
            || self.ra.peer().is_none()
        {
            return Err(Error::Unsupported);
        }
        let unit = self
            .selected
            .as_ref()
            .ok_or(Error::Unsupported)?
            .unit
            .id
            .clone();
        self.enqueue(if remove {
            Work::RemoveIdle(unit)
        } else {
            Work::BuildIdle(unit)
        })
    }
    fn recovery_peer_state(
        &self,
        unit: &PartitionId,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<Arc<ra::EntityState>> {
        let snapshot = self.snapshot(unit.guid.0);
        if !self.persisted_pair()
            || !self.activation.is_persisted_successor()
            || !self.live.load(Ordering::SeqCst)
            || !self.ra.consumer_lifetime().is_accepting()
            || generation.for_fm_replica
            || generation.number != self.generation_state().receive
            || !self.ra.is_peer(source)
            || snapshot.fenced
        {
            return Err(Error::Unsupported);
        }
        snapshot
            .committed
            .filter(|s| {
                s.phase == ra::Phase::Ready
                    && s.body.replica.up
                    && s.persisted_membership().is_some()
            })
            .ok_or(Error::Unsupported)
    }

    pub fn create_replica_from_peer(
        &mut self,
        body: CreateReplica,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        let base = &body.replica.0;
        if self.activation.is_persisted_successor() {
            if self.live.load(Ordering::SeqCst)
                && self.ra.consumer_lifetime().is_accepting()
                && self.ra.accepts_return_create(&body, source)
                && !generation.for_fm_replica
                && generation.number == self.generation_state().receive
            {
                return self.enqueue(Work::PeerCreate(
                    Arc::new(body),
                    source.clone(),
                    generation.clone(),
                ));
            }
            let state = self.recovery_peer_state(&base.unit.id, source, generation)?;
            if !state.accepts_recovery_create(&body) && !self.ra.accepts_rejoin_create(&body) {
                return Err(Error::Unsupported);
            }
            return self.enqueue(Work::PeerCreate(
                Arc::new(body),
                source.clone(),
                generation.clone(),
            ));
        }
        let snapshot = self.ra.snapshot(base.unit.id.guid.0);
        let current = snapshot.committed;
        if self.activation.profile().persisted_replicated()
            && (generation.number != self.generation_state().receive
                || base.replica.current_role != NativeReplicaRole::Idle
                || body.deactivation.epoch != base.unit.current
                || body.deactivation.catchup_lsn < 0
                || (self.activation.profile() == h::local::Profile::PersistedStatefulQuorum
                    && body.deactivation.catchup_lsn != 0)
                || self
                    .selected
                    .as_ref()
                    .is_some_and(|selected| selected != base))
        {
            return Err(Error::Unsupported);
        }
        let lost_host = !snapshot.fenced
            && self.activation_plan.is_some()
            && self
                .activation
                .process_status()
                .is_some_and(|p| p.exit_observed)
            && current.as_ref().is_some_and(|state| {
                lost_replica_metadata(state)
                    && base.replica.id > state.body.replica.id
                    && base.replica.instance > state.body.replica.instance
            });
        let activating = self.activation_predecessor.is_some()
            && current.as_ref().is_some_and(|state| {
                state.phase == ra::Phase::Opening
                    && state.body.unit == base.unit
                    && state.body.service == base.service
                    && state.body.replica.node == base.replica.node
                    && state.body.replica.id == base.replica.id
                    && state.body.replica.instance == base.replica.instance
                    && state
                        .peer_creation
                        .as_ref()
                        .is_some_and(|p| p.source == *source)
            });
        let retired_original = current.as_ref().is_some_and(|state| {
            state.phase == ra::Phase::Closed
                && state.local_deleted
                && state.body.replica.node == base.replica.node
                && state.body.replica.id == base.replica.id
                && state.body.replica.instance == base.replica.instance
                && state.body.unit == base.unit
        });
        if self.failure_fenced
            || (!self.peer_profile()
                && !self.activation.profile().persisted_replicated()
                && !(self.fm_primary_profile() && (lost_host || activating)))
            || !self.ra.is_peer(source)
            || generation.for_fm_replica
            || (!self.live.load(Ordering::SeqCst) && !retired_original && !activating)
            || !self.ra.consumer_lifetime().is_accepting()
        {
            return Err(Error::Unsupported);
        }

        if let Some(current) = current.as_ref().filter(|state| {
            state.phase == ra::Phase::Closed && base.replica.instance > state.body.replica.instance
        }) {
            let admitted_retry = self.pending.iter().any(|pending| {
                matches!(&pending.work, Work::PeerCreate(approved, ..) if approved.as_ref() == &body)
                    && pending.ticket.as_ref().is_none_or(|ticket| {
                        matches!(
                            ticket.observation(),
                            ra::TicketObservation::Status(
                                ra::Status::Pending | ra::Status::Unknown | ra::Status::Complete(Ok(_))
                            )
                        )
                    })
            });
            if !current.local_deleted
                || current.fm_stage != ra::FmStage::None
                || base.replica.id <= current.body.replica.id
                || (!lost_host
                    && (self
                        .activation
                        .session_status()?
                        .is_none_or(|session| !session.connected)
                        || self
                            .activation
                            .process_status()
                            .is_none_or(|process| process.exit_observed)))
                || (!admitted_retry
                    && ((!lost_host
                        && !current.accepts_secondary_rebuild(base, source, &body.deactivation)
                        && self.host_predecessors.is_empty()
                        && self.instance_disposal().is_none())
                        || !self.quiescent()
                        || !self.commands.is_empty()
                        || self
                            .external
                            .iter()
                            .any(|work| work.effect.is_replica_reporting())))
            {
                return Err(Error::Busy);
            }
        }
        self.check_service(base, true)?;
        if to_vec(&body).map_err(|_| Error::Protocol)?.len() > ADD_BODY
            || self.selected.as_ref().is_some_and(|selected| {
                selected.unit.id != base.unit.id
                    || (selected.service != base.service
                        && current
                            .as_ref()
                            .is_none_or(|s| s.body.service != base.service))
            })
        {
            return Err(Error::Unsupported);
        }
        let selected = base.clone();
        let predecessor =
            lost_host.then(|| current.as_ref().expect("closed predecessor").body.clone());
        let id = self.enqueue(Work::PeerCreate(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))?;
        if !generation
            .number
            .older_than(&self.ra.generation_state().receive)
        {
            if let Some(predecessor) = predecessor {
                self.activation_predecessor = Some(predecessor);
            }
        }
        if self.selected.is_none()
            && !generation
                .number
                .older_than(&self.ra.generation_state().receive)
        {
            self.selected = Some(selected);
        }
        Ok(id)
    }
    pub fn create_replica_reply_from_peer(
        &mut self,
        body: CreateReplicaReply,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        if self.persisted_pair()
            && self.activation.is_persisted_successor()
            && !self.ra.accepts_return_reply(&body, source, generation)
        {
            let state = self.recovery_peer_state(&body.unit.id, source, generation)?;
            if !state.owns_pair_progress(&generation.number) {
                return Err(Error::Unsupported);
            }
        } else if (self.activation.profile().persisted_replicated()
            && generation.number != self.generation_state().receive)
            || (!self.fm_primary_profile()
                && !self
                    .ra
                    .snapshot(body.unit.id.guid.0)
                    .committed
                    .is_some_and(|s| {
                        s.persisted_build_primary()
                            || s.rejoining_secondary()
                            || s.fm_primary
                                && s.body.replica.current_role == NativeReplicaRole::Primary
                                && ra::completed_primary_change(&s)
                    }))
            || !self.ra.is_peer(source)
            || generation.for_fm_replica
        {
            return Err(Error::Unsupported);
        }
        self.enqueue(Work::PeerReply(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))
    }
    pub fn fm_session(&self) -> ra::FmSession {
        self.ra.fm_session()
    }
    pub(crate) fn control_topology(
        &self,
        local: &NodeInstance,
        peers: &[crate::control::ingress::Placement],
    ) -> bool {
        &self.admission.local_node == local
            && self.ra.peer_count() == peers.len()
            && peers.iter().all(|p| self.ra.is_peer(&p.node))
    }
    pub(crate) fn control_receipts(&self) -> (usize, usize) {
        (self.commands.len(), self.receipts.len())
    }

    /// Charge commands still executing and effects not yet visible to dispatch.
    /// Completed commands occupy observation slots until collection.
    pub(crate) fn control_load(&self) -> usize {
        let effects = self.ra.statistics().effects
            + self.effects.len()
            + self.receipts.len()
            + usize::from(self.sending.is_some());
        self.pending.len() + self.commands.len().max(effects)
    }
    pub(crate) fn check_candidate(&self, target: &ra::FmSession) -> Result<()> {
        self.with_generation_state(|state| {
            self.authority.admit(
                &target.source,
                &GenerationHeader {
                    number: target.generation.clone(),
                    for_fm_replica: false,
                },
                ra::FmMessage::GenerationProposal,
                state,
            )
        })
    }
    /// Coordinate bounded host-authority state with native generation admission.
    /// The callback must not block or call back into this Node.
    pub fn with_generation_state<T>(
        &self,
        apply: impl FnOnce(&ra::GenerationState) -> ra::Result<T>,
    ) -> Result<T> {
        if !self.live.load(Ordering::SeqCst) {
            return Err(Error::Unsupported);
        }
        Ok(self.ra.with_generation_state(apply)?)
    }
    pub(crate) fn executor(&self) -> &ra::Executor {
        &self.ra
    }
    pub fn process_generation_proposal(
        &self,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<GenerationProposalReply> {
        Ok(self.ra.process_generation_proposal(source, generation)?)
    }
    pub fn process_generation_update(
        &self,
        source: &NodeInstance,
        body: &GenerationUpdate,
        generation: &GenerationHeader,
    ) -> Result<ra::GenerationUpdateOutcome> {
        Ok(self
            .ra
            .process_generation_update(source, body, generation)?)
    }
    pub fn lfum_inventory(&self) -> Result<Option<ra::LfumInventory>> {
        Ok(self.ra.lfum_inventory()?)
    }
    pub fn take_lfum_inventory(&self) -> Result<Option<ra::LfumInventory>> {
        Ok(self.ra.take_lfum_inventory()?)
    }
    pub fn pending_lfum_uploads(&self) -> usize {
        self.ra.pending_lfum_uploads()
    }
    pub fn complete_lfum_upload(
        &self,
        upload: u64,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<bool> {
        Ok(self.ra.complete_lfum_upload(upload, source, generation)?)
    }
    pub fn process_lfum_upload_reply(
        &self,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<bool> {
        Ok(self.ra.process_lfum_upload_reply(source, generation)?)
    }
    pub fn apply_fresh_node_up_ack(
        &self,
        body: &NodeUpAck,
        generation: &GenerationHeader,
    ) -> Result<()> {
        self.admit_fm(&self.admission.fm_source, generation)?;
        self.ra.seed_fresh_node_activation(ra::NodeActivationInfo {
            activated: body.activated,
            sequence: body.activation_sequence,
        })?;
        Ok(())
    }
    pub fn pending_status(&self) -> &[ra::PendingStatus] {
        // Diagnostic local Hosting projection; the RA owns FM pending/ACK state.
        self.statuses.pending()
    }
    pub fn last_error(&self) -> Option<&Error> {
        self.last_error.as_ref()
    }
    pub fn take_command_receipts(&mut self) -> Vec<CommandReceipt> {
        self.commands.drain(..).collect()
    }
    pub fn take_effect_receipts(&mut self) -> Vec<EffectReceipt> {
        self.receipt_base += self.receipts.len() as u128;
        self.receipts.drain(..).collect()
    }
    pub(crate) fn front_receipt(&self) -> Option<(ActionId, &EffectReceipt)> {
        Some((ActionId(self.receipt_base), self.receipts.front()?))
    }
    pub(crate) fn pop_receipt(&mut self) -> EffectReceipt {
        let receipt = self.receipts.pop_front().expect("reserved receipt head");
        self.receipt_base += 1;
        receipt
    }
    pub fn pending_commands(&self) -> usize {
        self.pending.len()
    }
    pub fn statistics(&self) -> ra::Statistics {
        self.ra.statistics()
    }
    /// Local execution is drained; externally pending FM obligations are still
    /// explicitly retained, not acknowledged by this observation.
    pub fn quiescent(&self) -> bool {
        self.usage.is_empty() && self.execution_quiescent()
    }

    /// Local commands/effects are drained; live replicas may retain Hosting usage.
    /// External protocol obligations are checked separately by their adapter owner.
    pub fn execution_quiescent(&self) -> bool {
        let stats = self.ra.statistics();
        self.pending.is_empty()
            && self.sending.is_none()
            && self.effects.is_empty()
            && self.held_reply.is_none()
            && self.retained_delivery.is_none()
            && stats.outstanding == 0
            && stats.effects == 0
            && self.activation.deliveries_drained()
    }

    /// The original runtime awaited owned disposal before its successful Close
    /// reply. Publish only after that exact command committed and the original
    /// paired acquisition was released. Replica FM escrow is separately owned
    /// by the caller and must also retire before admitting a successor.
    /// Once deleted, proven cleanup history survives later app exit, not Node-owner loss.
    pub fn instance_disposal(&self) -> Option<InstanceDisposal> {
        let witness = self.disposal.as_ref()?;
        if !witness.applied
            || !witness.released
            || !self.live.load(Ordering::SeqCst)
            || !self.ra.consumer_lifetime().is_accepting()
            || !self.quiescent()
            || !self.commands.is_empty()
            || !self.receipts.is_empty()
            || self.rejected_reply.is_some()
            || self.last_error.is_some()
        {
            return None;
        }
        let snapshot = self.ra.snapshot(witness.proof.body.unit.id.guid.0);
        let state = snapshot.committed?;
        let old = &witness.proof.body;
        // A closed peer can commit a newer CC on GetLSN/Deactivate. Keep
        // the original disposal receipt, never reissue it for the new epoch.
        let mut expected = old.unit.clone();
        if old.service.stateful
            && state.close_token == witness.close_token
            && !state.body.unit.current.older_than(old.unit.current)
        {
            expected.current = state.body.unit.current;
        }
        if snapshot.fenced
            || state.phase != ra::Phase::Closed
            || (!state.local_deleted
                && (!self.activation.session_status().ok().flatten()?.connected
                    || self.activation.process_status()?.exit_observed))
            || state.body.unit != expected
            || state.body.service != old.service
            || state.body.replica.node != old.replica.node
            || state.body.replica.id != old.replica.id
            || state.body.replica.instance != old.replica.instance
            || state.runtime.is_some()
            || state.usage.is_some()
            || !state.registration_lookups.is_empty()
            || !self.usage.is_empty()
            || self.route.as_ref()?.runtime != witness.proof.runtime
            || self.activation.identity()?.host_id != witness.proof.host
        {
            return None;
        }
        Some(witness.proof.clone())
    }

    /// Positive original-process exit and Applied Delete with drained local ownership.
    pub fn replica_loss(&self) -> Option<ReplicaLoss> {
        if !self.peer_profile()
            || self.ra.peer().is_none()
            || !self.ra.consumer_lifetime().is_accepting()
            || !self.quiescent()
            || !self.commands.is_empty()
            || !self.receipts.is_empty()
            || self.rejected_reply.is_some()
            || self.last_error.is_some()
        {
            return None;
        }
        let process = self.activation.process_status()?;
        if !process.exit_observed {
            return None;
        }
        let selected = self.selected.as_ref()?;
        let snapshot = self.ra.snapshot(selected.unit.id.guid.0);
        let state = snapshot.committed?;
        let peer = state.peer_creation.as_ref()?;
        if snapshot.fenced
            || state.phase != ra::Phase::Closed
            || !state.local_deleted
            || !state.cleanup_pending
            || state.fm_stage != ra::FmStage::None
            || state.open_token == 0
            || peer.delete_operation == 0
            || state.runtime.is_some()
            || state.usage.is_some()
            || !state.registration_lookups.is_empty()
        {
            return None;
        }
        if self.instance_disposal().is_some()
            || self.pre_open_cancellation().is_some()
            || self.failed_registration_deletion().is_some()
            || self.failed_open_deletion().is_some()
        {
            return None;
        }
        Some(ReplicaLoss {
            body: (*state.body).clone(),
            creation: state.open_token,
            operation: peer.delete_operation,
            host: self.activation.identity()?.host_id.clone(),
            app_pid: process.pid,
        })
    }

    /// Publish applied absent-Delete lineage only while the never-opened
    /// tombstone remains committed and all original local work is drained.
    pub fn replica_absence(&self) -> Option<ReplicaAbsence> {
        let proof = self.absence.as_ref()?;
        if !self.peer_profile()
            || self.ra.peer().is_none()
            || !self.live.load(Ordering::SeqCst)
            || !self.ra.consumer_lifetime().is_accepting()
            || !self.quiescent()
            || !self.commands.is_empty()
            || !self.receipts.is_empty()
            || self.rejected_reply.is_some()
            || self.last_error.is_some()
            || self.route.is_some()
            || self.disposal.is_some()
            || self.pre_open.is_some()
        {
            return None;
        }
        let snapshot = self.ra.snapshot(proof.body.unit.id.guid.0);
        let state = snapshot.committed?;
        (!snapshot.fenced && never_created(&state) && *state.body == proof.body)
            .then(|| proof.clone())
    }

    /// Certify the applied pre-registration Delete only after every original
    /// lookup offer and exact acquisition has drained without a RAP route.
    pub fn pre_open_cancellation(&self) -> Option<PreOpenCancellation> {
        let proof = self.pre_open.as_ref()?;
        if !self.peer_profile()
            || self.ra.peer().is_none()
            || !self.live.load(Ordering::SeqCst)
            || !self.ra.consumer_lifetime().is_accepting()
            || !self.quiescent()
            || !self.commands.is_empty()
            || !self.receipts.is_empty()
            || self.rejected_reply.is_some()
            || self.last_error.is_some()
            || self.route.is_some()
            || self.disposal.is_some()
            || self.absence.is_some()
        {
            return None;
        }
        let snapshot = self.ra.snapshot(proof.body.unit.id.guid.0);
        let state = snapshot.committed?;
        (!snapshot.fenced
            && pre_open_cancelled(&state, proof.creation)
            && state.close_token == proof.ra_operation
            && state.registration_lookups.is_empty()
            && *state.body == proof.body)
            .then(|| proof.clone())
    }

    /// Applied native registration failure, not a cleanup or Delete receipt.
    pub fn pre_open_registration_failure(&self) -> Option<PreOpenRegistrationFailure> {
        let failure = self.registration_failure.as_ref()?;
        let snapshot = self.ra.snapshot(failure.body.unit.id.guid.0);
        let state = snapshot.committed?;
        (!snapshot.fenced
            && self.live.load(Ordering::SeqCst)
            && self.ra.consumer_lifetime().is_accepting()
            && state.failed_registration_error() == Some(failure.error)
            && state.open_token == failure.creation
            && *state.body == failure.body
            && self.route.is_none()
            && self.last_error.is_none())
        .then(|| failure.clone())
    }

    pub fn failed_registration_deletion(&self) -> Option<FailedRegistrationDeletion> {
        let proof = self.failed_registration.as_ref()?;
        let failure = self.pre_open_registration_failure()?;
        let snapshot = self.ra.snapshot(failure.body.unit.id.guid.0);
        let state = snapshot.committed?;
        (!snapshot.fenced
            && state.local_deleted
            && state.cleanup_pending
            && state.registration_lookups.is_empty()
            && self.quiescent()
            && self.commands.is_empty()
            && self.receipts.is_empty()
            && self.rejected_reply.is_none()
            && self.disposal.is_none()
            && self.absence.is_none()
            && self.pre_open.is_none())
        .then(|| proof.clone())
    }

    pub fn runtime_open_failure(&self) -> Option<RuntimeOpenFailure> {
        let witness = self.open_failure.as_ref()?;
        let disposal = &witness.disposal;
        let proof = &disposal.proof;
        let snapshot = self.ra.snapshot(proof.body.unit.id.guid.0);
        let state = snapshot.committed?;
        let mut closed = proof.body.clone();
        closed.replica.state = NativeReplicaState::Dropped;
        closed.replica.up = false;
        (!snapshot.fenced
            && disposal.applied
            && disposal.released
            && state.failed_open_error() == Some(witness.error)
            && state.open_token == witness.creation
            && *state.body == closed
            && state.registration_lookups.is_empty()
            && self.usage.is_empty()
            && self.live.load(Ordering::SeqCst)
            && self.ra.consumer_lifetime().is_accepting()
            && self.rejected_reply.is_none()
            && self.last_error.is_none()
            && self.route.as_ref()?.runtime == proof.runtime
            && self.activation.identity()?.host_id == proof.host)
            .then(|| RuntimeOpenFailure {
                disposal: proof.clone(),
                creation: witness.creation,
                error: witness.error,
            })
    }

    pub fn failed_open_deletion(&self) -> Option<FailedOpenDeletion> {
        let proof = self.failed_open.as_ref()?;
        let failure = self.runtime_open_failure()?;
        let snapshot = self.ra.snapshot(failure.disposal.body.unit.id.guid.0);
        let state = snapshot.committed?;
        (!snapshot.fenced
            && state.local_deleted
            && state.cleanup_pending
            && self.quiescent()
            && self.commands.is_empty()
            && self.receipts.is_empty()
            && self.disposal.is_none()
            && self.absence.is_none()
            && self.pre_open.is_none()
            && self.failed_registration.is_none())
        .then(|| proof.clone())
    }

    fn room(&self) -> bool {
        self.pending.len() + self.commands.len() < SLOTS
    }
    fn enqueue(&mut self, work: Work) -> Result<u64> {
        if !self.room() {
            return Err(Error::Capacity);
        }
        let id = self.next.checked_add(1).ok_or(Error::Capacity)?;
        self.pending.push_back(Pending {
            id,
            work,
            ticket: None,
            pre_open: None,
        });
        self.next = id;
        Ok(id)
    }
    /// Authorize a supported local Add, never registration-as-readiness.
    /// Description updates and foreign package/profile inputs reject before RA.
    pub fn add(&mut self, body: AddInstance) -> Result<u64> {
        if self.activation.profile() != h::local::Profile::Stateless {
            return Err(Error::Unsupported);
        }
        self.authorize_open(body, NativeReplicaRole::None, None)
    }
    /// One volatile Idle lifetime. No primary, replacement, build or FM/peer authority.
    pub fn open_stateful(&mut self, body: AddInstance) -> Result<u64> {
        if self.activation.profile() != h::local::Profile::VolatileStatefulLifecycle {
            return Err(Error::Unsupported);
        }
        self.authorize_open(body, NativeReplicaRole::Idle, None)
    }
    /// One fresh local Primary lifetime, never promotion/adoption or FM authority.
    pub fn open_stateful_primary(&mut self, body: AddInstance) -> Result<u64> {
        if !matches!(
            self.activation.profile(),
            h::local::Profile::VolatileStatefulPrimaryLifecycle
                | h::local::Profile::PersistedStatefulPrimaryLifecycle
                | h::local::Profile::PersistedStatefulPair
                | h::local::Profile::PersistedStatefulQuorum
        ) {
            return Err(Error::Unsupported);
        }
        self.authorize_open(body, NativeReplicaRole::Primary, None)
    }
    pub fn add_primary_from_fm(
        &mut self,
        body: AddPrimary,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        if !self.fm_primary_profile() {
            return Err(Error::Unsupported);
        }
        self.admit_fm(source, generation)?;
        self.authorize_open(
            body,
            NativeReplicaRole::Primary,
            Some((source.clone(), generation.clone())),
        )
    }
    pub fn add_replica_from_fm(
        &mut self,
        body: AddReplica,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        self.admit_remote_control(&body, source, generation)?;
        self.enqueue(Work::AddReplica(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))
    }
    pub fn continue_swap_from_peer(
        &mut self,
        body: DoReconfiguration,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        if (!self.peer_profile()
            && !(self.fm_primary_profile()
                && self.active_stateful_configuration(body.configuration.unit.id.guid.0)))
            || !self.ra.is_peer(source)
            || generation.for_fm_replica
        {
            return Err(Error::Unsupported);
        }
        self.admit_configuration(&body.configuration)?;
        self.enqueue(Work::Reconfigure(
            Arc::new(body),
            source.clone(),
            generation.clone(),
            ra::ReconfigurationOrigin::Peer,
        ))
    }
    pub fn get_lsn_from_peer(
        &mut self,
        body: GetLsn,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        if self.activation.profile() == h::local::Profile::PersistedStatefulQuorum {
            self.admit_quorum_peer(&body.unit, source, generation)?;
        } else if self.persisted_pair() {
            if !self.live.load(Ordering::SeqCst)
                || generation.for_fm_replica
                || generation.number != self.generation_state().receive
                || !self.ra.is_peer(source)
                || !self.ra.accepts_pair_query(&body)
            {
                return Err(Error::Unsupported);
            }
        } else if !(self.peer_profile() || self.fm_primary_profile())
            || !self.ra.is_peer(source)
            || generation.for_fm_replica
            || self
                .selected
                .as_ref()
                .is_some_and(|b| b.unit.id != body.unit.id)
            || self
                .ra
                .snapshot(body.unit.id.guid.0)
                .committed
                .is_some_and(|s| {
                    s.phase == ra::Phase::Ready && s.swap.is_none() && s.reconfiguration.is_none()
                })
        {
            return Err(Error::Unsupported);
        }
        self.enqueue(Work::GetLsn(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))
    }
    pub fn get_lsn_reply_from_peer(
        &mut self,
        body: GetLsnReply,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        if self.activation.profile() == h::local::Profile::PersistedStatefulQuorum {
            self.admit_quorum_peer(&body.replica.unit, source, generation)?;
        } else if self.persisted_pair() {
            let snapshot = self.snapshot(body.replica.unit.id.guid.0);
            if !self.live.load(Ordering::SeqCst)
                || generation.for_fm_replica
                || generation.number != self.generation_state().receive
                || !self.ra.is_peer(source)
                || snapshot.fenced
                || snapshot
                    .committed
                    .is_none_or(|s| !s.owns_pair_progress(&generation.number))
            {
                return Err(Error::Unsupported);
            }
        } else if !self.ra.is_peer(source)
            || generation.for_fm_replica
            || self
                .ra
                .snapshot(body.replica.unit.id.guid.0)
                .committed
                .is_none_or(|s| s.swap.is_none() && s.reconfiguration.is_none())
        {
            return Err(Error::Unsupported);
        }
        self.enqueue(Work::GetLsnReply(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))
    }
    pub fn endpoint_reply_from_fm(
        &mut self,
        body: AddInstanceReply,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        self.admit_fm(source, generation)?;
        self.enqueue(Work::EndpointAck(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))
    }
    pub fn reconfigure_from_fm(
        &mut self,
        body: DoReconfiguration,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        self.admit_fm(source, generation)?;
        if self.activation.profile().persisted() {
            let config = &body.configuration;
            let snapshot = self.ra.snapshot(config.unit.id.guid.0);
            if !self.live.load(Ordering::SeqCst)
                || !self.ra.consumer_lifetime().is_accepting()
                || generation.number != self.ra.generation_state().receive
                || snapshot.fenced
                || snapshot.committed.is_none_or(|s| {
                    !s.accepts_persisted_promotion(&body)
                        && !self.ra.accepts_pair_recovery(&body)
                        && !self.ra.accepts_persisted_failover(&body)
                        && !self.ra.accepts_quorum_failover(&body)
                })
                || to_vec(&body).map_err(|_| Error::Protocol)?.len() > ADD_BODY
            {
                return Err(Error::Unsupported);
            }
            return self.enqueue(Work::Reconfigure(
                Arc::new(body),
                source.clone(),
                generation.clone(),
                ra::ReconfigurationOrigin::Fm,
            ));
        }
        // Host loss must not turn a former Primary's old FM work into link loss.
        let closed_replay = self.peer_profile()
            && self
                .ra
                .snapshot(body.configuration.unit.id.guid.0)
                .committed
                .is_some_and(|state| {
                    state.phase == ra::Phase::Closed
                        && state.fm_primary
                        && !state
                            .body
                            .unit
                            .current
                            .older_than(body.configuration.unit.current)
                });
        let retained_configuration =
            self.ra
                .snapshot(body.configuration.unit.id.guid.0)
                .committed
                .is_some_and(|state| {
                    state.phase == ra::Phase::Ready
                        && state.fm_primary
                        && state.body.replica.current_role == NativeReplicaRole::Primary
                        && state.reconfiguration.as_ref().is_some_and(|configuration| {
                            configuration.request == body.configuration
                        })
                });
        if !self.fm_primary_profile()
            && !(self.peer_profile()
                && self.active_stateful_configuration(body.configuration.unit.id.guid.0))
            && !closed_replay
            && !retained_configuration
        {
            return Err(Error::Unsupported);
        }
        self.admit_configuration(&body.configuration)?;
        self.enqueue(Work::Reconfigure(
            Arc::new(body),
            source.clone(),
            generation.clone(),
            ra::ReconfigurationOrigin::Fm,
        ))
    }
    pub fn activate_replica_from_peer(
        &mut self,
        body: Activate,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        if self.activation.is_persisted_successor()
            && !self
                .snapshot(body.configuration.unit.id.guid.0)
                .committed
                .is_some_and(|s| s.peer_creation.is_some())
        {
            let state =
                self.recovery_peer_state(&body.configuration.unit.id, source, generation)?;
            if !state.accepts_recovery_activation(&body)
                || to_vec(&body).map_err(|_| Error::Protocol)?.len() > ADD_BODY
            {
                return Err(Error::Unsupported);
            }
        } else if self.activation.profile() == h::local::Profile::PersistedStatefulQuorum
            && body
                .configuration
                .replicas
                .0
                .iter()
                .any(|r| r.previous_role == NativeReplicaRole::Primary && !r.up)
        {
            self.admit_configuration(&body.configuration)?;
            self.admit_quorum_peer(&body.configuration.unit, source, generation)?;
        } else if self.activation.profile().persisted_replicated() {
            self.admit_configuration(&body.configuration)?;
            let snapshot = self.ra.snapshot(body.configuration.unit.id.guid.0);
            if generation.for_fm_replica
                || generation.number != self.generation_state().receive
                || !self.ra.is_peer(source)
                || !self.ra.accepts_return_activation(&body)
                || snapshot.fenced
                || snapshot.committed.is_none_or(|s| {
                    s.peer_creation
                        .as_ref()
                        .is_none_or(|p| p.source != *source || p.deactivation != body.deactivation)
                })
                || to_vec(&body).map_err(|_| Error::Protocol)?.len() > ADD_BODY
            {
                return Err(Error::Unsupported);
            }
        } else {
            self.admit_peer_configuration(&body.configuration, source, generation, &body)?;
        }
        self.enqueue(Work::Activate(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))
    }
    pub fn deactivate_replica_from_peer(
        &mut self,
        body: Deactivate,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        if self.activation.profile() == h::local::Profile::PersistedStatefulQuorum {
            self.admit_configuration(&body.configuration)?;
            self.admit_quorum_deactivation(&body.configuration.unit, source, generation)?;
            if body.force {
                return Err(Error::Unsupported);
            }
        } else if self.activation.is_persisted_successor() {
            let state =
                self.recovery_peer_state(&body.configuration.unit.id, source, generation)?;
            // A delayed Phase 3 message can arrive after Activate. Let the
            // serialized RA retire it as stale on the same owned channel.
            let late = state.body.replica.current_role == NativeReplicaRole::Secondary
                && state.body.replica.state == NativeReplicaState::Ready
                && body.configuration.unit.current == state.body.unit.current;
            if body.force
                || (state.body.replica.current_role != NativeReplicaRole::Idle && !late)
                || body.configuration.replicas.0.len() != 2
                || to_vec(&body).map_err(|_| Error::Protocol)?.len() > ADD_BODY
            {
                return Err(Error::Unsupported);
            }
        } else {
            self.admit_peer_configuration(&body.configuration, source, generation, &body)?;
        }
        self.enqueue(Work::Deactivate(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))
    }
    fn admit_peer_configuration(
        &self,
        config: &Configuration,
        source: &NodeInstance,
        generation: &GenerationHeader,
        body: &impl Serialize,
    ) -> Result<()> {
        let current = self.ra.snapshot(config.unit.id.guid.0).committed;
        let inactive = current
            .as_ref()
            .is_none_or(|s| s.phase == ra::Phase::Closed);
        if (!self.peer_profile()
            && !(inactive && self.fm_primary_profile())
            && !current.as_ref().is_some_and(|s| s.swap.is_some()))
            || !self.ra.is_peer(source)
            || generation.for_fm_replica
        {
            return Err(Error::Unsupported);
        }
        if inactive {
            if !self.ra.consumer_lifetime().is_accepting()
                || self
                    .selected
                    .as_ref()
                    .is_some_and(|b| b.unit.id != config.unit.id)
                || !(1..=ra::MAX_CONFIGURATION_REPLICAS).contains(&config.replicas.0.len())
                || to_vec(body).map_err(|_| Error::Protocol)?.len() > ADD_BODY
            {
                return Err(Error::Unsupported);
            }
        } else {
            self.admit_configuration(config)?;
        }
        Ok(())
    }
    pub fn deactivate_reply_from_peer(
        &mut self,
        body: DeactivateReply,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        if self.activation.profile() == h::local::Profile::PersistedStatefulQuorum {
            self.admit_quorum_deactivation(&body.unit, source, generation)?;
        } else if self.activation.is_persisted_successor() {
            let state = self.recovery_peer_state(&body.unit.id, source, generation)?;
            if !state.owns_pair_progress(&generation.number) {
                return Err(Error::Unsupported);
            }
        } else if (!self.fm_primary_profile()
            && !self.active_stateful_configuration(body.unit.id.guid.0)
            && !self
                .ra
                .snapshot(body.unit.id.guid.0)
                .committed
                .is_some_and(|s| {
                    s.fm_primary
                        && s.body.replica.current_role == NativeReplicaRole::Primary
                        && ra::completed_primary_change(&s)
                }))
            || !self.ra.is_peer(source)
            || generation.for_fm_replica
        {
            return Err(Error::Unsupported);
        }
        self.enqueue(Work::Deactivated(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))
    }
    pub fn activate_reply_from_peer(
        &mut self,
        body: ActivateReply,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        let snapshot = self.ra.snapshot(body.unit.id.guid.0);
        let authorized = if self.persisted_pair()
            && self.activation.is_persisted_successor()
            && !self.ra.accepts_return_reply(&body, source, generation)
        {
            self.recovery_peer_state(&body.unit.id, source, generation)?
                .owns_pair_progress(&generation.number)
        } else if self.activation.profile().persisted_replicated() {
            generation.number == self.generation_state().receive
                && !snapshot.fenced
                && snapshot.committed.is_some_and(|s| {
                    s.persisted_membership().is_some()
                        && s.body.replica.current_role == NativeReplicaRole::Primary
                })
        } else {
            snapshot.committed.is_some_and(|s| s.swap.is_some())
                || self.fm_primary_profile()
                || self.active_stateful_configuration(body.unit.id.guid.0)
        };
        if !authorized || !self.ra.is_peer(source) || generation.for_fm_replica {
            return Err(Error::Unsupported);
        }
        self.enqueue(Work::Activated(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))
    }
    fn admit_configuration(&self, body: &Configuration) -> Result<()> {
        let current = self.ra.snapshot(body.unit.id.guid.0).committed;
        if !self.live.load(Ordering::SeqCst)
            || !self.ra.consumer_lifetime().is_accepting()
            || !(2..=ra::MAX_CONFIGURATION_REPLICAS).contains(&body.replicas.0.len())
            || to_vec(body).map_err(|_| Error::Protocol)?.len() > ADD_BODY
        {
            return Err(Error::Unsupported);
        }
        let current = current.ok_or(Error::Unsupported)?;
        if current.body.unit.id != body.unit.id
            || current.body.unit.consistency != body.unit.consistency
            || (!body.unit.current.older_than(current.body.unit.current)
                && body.service != current.body.service
                && !ra::secondary_service(&current.body.service, &body.service))
        {
            return Err(Error::Unsupported);
        }
        Ok(())
    }
    fn active_stateful_configuration(&self, entity: ra::EntityId) -> bool {
        self.ra.peer_count() >= 1
            && self.ra.snapshot(entity).committed.is_some_and(|s| {
                s.phase == ra::Phase::Ready
                    && s.reconfiguration.as_ref().is_some_and(|c| {
                        (c.stage == ra::ConfigurationStage::Complete
                            || ra::secondary_removal_in_progress(&s))
                            && c.request.replicas.0.len() >= 2
                            && ra::valid_stateful_sizes(&c.request.service)
                    })
            })
    }
    pub fn remove_replica_from_fm(
        &mut self,
        body: RemoveReplica,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<u64> {
        if self.activation.profile().persisted_replicated() {
            return Err(Error::Unsupported);
        }
        self.admit_remote_control(&body, source, generation)?;
        self.enqueue(Work::RemoveReplica(
            Arc::new(body),
            source.clone(),
            generation.clone(),
        ))
    }
    fn admit_remote_control(
        &self,
        body: &AddInstance,
        source: &NodeInstance,
        generation: &GenerationHeader,
    ) -> Result<()> {
        self.admit_fm(source, generation)?;
        if self.activation.profile().persisted_replicated() {
            let snapshot = self.ra.snapshot(body.unit.id.guid.0);
            if !self.live.load(Ordering::SeqCst)
                || snapshot.fenced
                || !self.ra.is_peer(&body.replica.node)
                || !self.ra.accepts_return_target(body)
                || generation.number != self.generation_state().receive
                || snapshot.committed.is_none_or(|s| {
                    !s.accepts_persisted_build(body) && !self.ra.accepts_secondary_rejoin(body)
                })
                || to_vec(body).map_err(|_| Error::Protocol)?.len() > ADD_BODY
            {
                return Err(Error::Unsupported);
            }
            return Ok(());
        }
        if (!self.fm_primary_profile()
            && !self
                .ra
                .snapshot(body.unit.id.guid.0)
                .committed
                .is_some_and(|s| {
                    s.fm_primary
                        && s.body.replica.current_role == NativeReplicaRole::Primary
                        && ra::completed_primary_change(&s)
                }))
            || !self.live.load(Ordering::SeqCst)
            || !self.ra.is_peer(&body.replica.node)
            || self
                .ra
                .snapshot(body.unit.id.guid.0)
                .committed
                .as_ref()
                .is_none_or(|current| {
                    let stale = body.unit.id == current.body.unit.id
                        && body.unit.consistency == current.body.unit.consistency
                        && body.unit.current.older_than(current.body.unit.current)
                        && body.service == current.body.service;
                    !stale
                        && (body.unit != current.body.unit || body.service != current.body.service)
                        && self.selected.as_ref().is_none_or(|selected| {
                            body.unit != selected.unit || body.service != selected.service
                        })
                        && current
                            .remote_idle(&body.replica.node)
                            .is_none_or(|remote| remote.fm_request.as_deref() != Some(body))
                })
            || to_vec(&body).map_err(|_| Error::Protocol)?.len() > ADD_BODY
        {
            return Err(Error::Unsupported);
        }
        Ok(())
    }
    fn check_service(&self, body: &AddInstance, stateful: bool) -> Result<()> {
        let premise = self.activation.premise().ok_or(Error::Unsupported)?;
        let expected = self.activation.declared_type().ok_or(Error::Unsupported)?;
        if service_type(&expected) != body.service.service_type
            || body.service.version != version(&premise.version)
            || body.service.application != premise.application_name
            || body.service.name != premise.service_name
            || body.replica.node != self.admission.local_node
            || body.service.stateful != stateful
            || body.service.persisted != self.activation.profile().persisted()
            || (body.service.persisted
                && if self.persisted_pair() {
                    self.ra.peer_count() != 1 || !ra::valid_persisted_pair_open(body)
                } else if self.activation.profile() == h::local::Profile::PersistedStatefulQuorum {
                    self.ra.peer_count() != 2 || !ra::valid_persisted_quorum_open(body)
                } else {
                    !ra::valid_persisted_primary(body)
                })
            || body.service.group
            || body.service.activation_mode != NativeServicePackageActivationMode::SharedProcess
            || !body.service.scaling.0.is_empty()
            || body.service.partitions != 1
            || matches!(self.activation.profile(),
                h::local::Profile::VolatileStatefulExternalFm { target, minimum }
                if body.service.target != target || body.service.minimum != minimum)
            || (self.host_predecessors.is_empty()
                && ((stateful && !ra::valid_stateful_sizes(&body.service))
                    || (!stateful && (body.service.target != 1 || body.service.minimum != 1))))
            || self
                .host_predecessors
                .last()
                .is_some_and(|old| !stateful || body.service != old.service)
            || body.unit.consistency.kind != NativePartitionKind::Singleton
            || !body.unit.consistency.name.is_empty()
            || body.unit.consistency.low != 0
            || body.unit.consistency.high != 0
            || body.unit.consistency.id != body.unit.id
        {
            return Err(Error::Unsupported);
        }
        Ok(())
    }
    fn authorize_open(
        &mut self,
        body: AddInstance,
        role: NativeReplicaRole,
        fm: Option<(NodeInstance, GenerationHeader)>,
    ) -> Result<u64> {
        let stateful = role != NativeReplicaRole::None;
        let current = self.ra.snapshot(body.unit.id.guid.0).committed;
        let closed_request = fm.is_some()
            && current.as_ref().is_some_and(|state| {
                state.phase == ra::Phase::Closed
                    && body.replica.instance <= state.body.replica.instance
            });
        if (!self.live.load(Ordering::SeqCst) && !closed_request)
            || !self.ra.consumer_lifetime().is_accepting()
        {
            return Err(Error::Busy);
        }
        let bytes = to_vec(&body).map_err(|_| Error::Unsupported)?;
        if bytes.len() > ADD_BODY {
            return Err(Error::Capacity);
        }
        let body: AddInstance = decode(&bytes)?;
        self.check_service(&body, stateful)?;
        let premise = self.activation.premise().ok_or(Error::Unsupported)?;
        let identity = self.activation.identity().ok_or(Error::Unsupported)?;
        let expected = self.activation.declared_type().ok_or(Error::Unsupported)?;
        let lookup = self.activation.lookup_registration(&h::LookupRequest {
            service_type: expected.clone(),
            version: premise.version.clone(),
            activation: h::Activation::SHARED,
            service_name: premise.service_name.clone(),
            application_name: premise.application_name.clone(),
            should_activate: false,
        })?;
        // Type admission can precede registration; the declared package/type is
        // still exact. An arbitrary unregistered type is not an allowed profile.
        if (lookup.result == Err(h::Error::InvalidServiceType) && !closed_request)
            || body.replica.version != version(&premise.version)
            || body.replica.current_role != role
            || body.replica.state != NativeReplicaState::InBuild
            || !body.replica.up
            || body.replica.id < 0
            || body.replica.instance < 0
            || identity.code.package_sequence <= 0
        {
            return Err(Error::Unsupported);
        }
        if role == NativeReplicaRole::Primary
            && fm.is_none()
            && body.unit.previous != Epoch::default()
        {
            return Err(Error::Unsupported);
        }
        if stateful
            && (body.replica.previous_role != NativeReplicaRole::None
                || body.unit.current.configuration <= 0
                || body.unit.current.data_loss < 0
                || !body.replica.service_endpoint.is_empty()
                || !body.replica.replication_endpoint.is_empty())
        {
            return Err(Error::Unsupported);
        }
        if let Some(selected) = &self.selected {
            if body.unit.id != selected.unit.id || body.service != selected.service {
                return Err(Error::Unsupported);
            }
        }
        if stateful
            && fm.is_none()
            && (self
                .selected
                .as_ref()
                .is_some_and(|selected| selected != &body)
                || current.as_ref().is_some_and(|state| {
                    state.phase == ra::Phase::Closed || !state.body.replica.up
                }))
        {
            return Err(Error::Unsupported);
        }
        if fm.is_some() {
            if let Some(current) = &current {
                let admitted_retry = self.pending.iter().any(|pending| {
                    matches!(&pending.work, Work::AddPrimary(approved, ..) if approved.as_ref() == &body)
                        && pending.ticket.as_ref().is_none_or(|ticket| {
                            matches!(
                                ticket.observation(),
                                ra::TicketObservation::Status(
                                    ra::Status::Pending
                                        | ra::Status::Unknown
                                        | ra::Status::Complete(Ok(_))
                                )
                            )
                        })
                });
                if current.phase != ra::Phase::Closed && body.replica.id > current.body.replica.id {
                    return Err(Error::Unsupported);
                }
                if current.phase == ra::Phase::Closed
                    && body.replica.instance > current.body.replica.instance
                    && (!current.local_deleted
                        || current.fm_stage != ra::FmStage::None
                        || body.replica.id <= current.body.replica.id
                        || (!admitted_retry
                            && ((self.instance_disposal().is_none() && current.open_token != 0)
                                || !self.quiescent()
                                || !self.commands.is_empty()
                                || self
                                    .external
                                    .iter()
                                    .any(|work| work.effect.is_replica_reporting()))))
                {
                    return Err(Error::Busy);
                }
            }
        }
        // `selected` is the immutable admitted profile, NOT current replica
        // authority. An ignored stale Add cannot replace committed identity.
        let reference = current
            .as_ref()
            .filter(|s| s.phase != ra::Phase::Closed)
            .map(|s| &s.body.replica)
            .or_else(|| {
                if current.is_none() {
                    self.selected.as_ref().map(|b| &b.replica)
                } else {
                    None
                }
            });
        if reference.is_some_and(|r| body.replica.id == r.id && body.replica.instance > r.instance)
        {
            return Err(Error::Unsupported);
        }
        let work = match (role, fm) {
            (NativeReplicaRole::Primary, Some((source, generation))) => {
                Work::AddPrimary(Arc::new(body.clone()), source, generation)
            }
            (NativeReplicaRole::Primary, None) => Work::PrimaryOpen(Arc::new(body.clone())),
            (NativeReplicaRole::Idle, _) => Work::StatefulOpen(Arc::new(body.clone())),
            (_, fm) => {
                let (source, generation) = fm.unwrap_or_else(|| {
                    let session = self.ra.fm_session();
                    (
                        session.source,
                        GenerationHeader {
                            number: session.generation,
                            for_fm_replica: false,
                        },
                    )
                });
                Work::Add(Arc::new(body.clone()), source, generation)
            }
        };
        let id = self.enqueue(work)?;
        if self.disposal.as_ref().is_some_and(|witness| {
            body.replica.id > witness.proof.body.replica.id
                && body.replica.instance > witness.proof.body.replica.instance
        }) {
            self.disposal = None;
        }
        if self.selected.is_none() {
            self.selected = Some(body);
        }
        Ok(id)
    }
    pub fn close(&mut self, unit: PartitionId, mode: ra::CloseMode) -> Result<u64> {
        if self.activation.profile().persisted() && mode != ra::CloseMode::Close {
            return Err(Error::Unsupported);
        }
        // Withdrawal forbids new serving work, not the existing owner's native
        // Drop after matching host retirement. Never decrement on process exit.
        let cleanup = mode == ra::CloseMode::Drop
            && self.activation.cleanup_status().logical_retired
            && self.ra.snapshot(unit.guid.0).committed.is_some_and(|s| {
                s.phase == ra::Phase::Opening
                    && s.runtime.is_none()
                    && s.usage
                        .is_some_and(|id| self.usage.iter().any(|u| u.lookup == id))
            });
        if (!self.live.load(Ordering::SeqCst) && !cleanup)
            || !self.ra.consumer_lifetime().is_accepting()
            || !matches!(
                mode,
                ra::CloseMode::Close
                    | ra::CloseMode::Drop
                    | ra::CloseMode::Abort
                    | ra::CloseMode::ForceAbort
            )
            || (mode == ra::CloseMode::Abort
                && !self.fm_primary_profile()
                && !(self.peer_profile()
                    && self.ra.peer().is_some()
                    && self
                        .ra
                        .snapshot(unit.guid.0)
                        .committed
                        .is_some_and(|state| state.peer_opened_lifetime())))
            || self.selected.as_ref().is_none_or(|b| b.unit.id != unit)
        {
            return Err(Error::Unsupported);
        }
        self.enqueue(Work::Close(unit, mode))
    }
    /// Explicit local retry uses current committed RA policy/identity.
    pub fn retry(&mut self, unit: PartitionId) -> Result<u64> {
        if !self.live.load(Ordering::SeqCst)
            || !self.ra.consumer_lifetime().is_accepting()
            || (self.activation.is_persisted_successor() && self.activation.identity().is_none())
        {
            return Err(Error::Busy);
        }
        let state = self
            .ra
            .snapshot(unit.guid.0)
            .committed
            .ok_or(Error::Unsupported)?;
        if !matches!(state.phase, ra::Phase::Opening | ra::Phase::Closing) {
            return Err(Error::Unsupported);
        }
        self.enqueue(Work::Retry(unit, state.phase == ra::Phase::Closing))
    }
    fn build(&self, work: &Work) -> ra::Command {
        match work {
            Work::GetLsn(body, source, generation) => ra::Command::GetLsn {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::GetLsnReply(body, source, generation) => ra::Command::GetLsnReply {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::ReplicaStatus(body) => ra::Command::CompleteStatus(Box::new(body.clone())),
            Work::StandbyStatus(body) => ra::Command::CompleteStandbyStatus(Box::new(body.clone())),
            Work::CancelledCatchup(body, interface) | Work::Configured(body, interface) => {
                ra::Command::CompleteRole {
                    body: Box::new(body.clone()),
                    cancel: matches!(work, Work::CancelledCatchup(..)),
                    interface: *interface,
                }
            }
            Work::Endpoint(body) => ra::Command::ProxyEndpoint(Box::new((**body).clone())),
            Work::EndpointAck(body, source, generation) => ra::Command::EndpointReply {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::Deactivate(body, source, generation) => ra::Command::Deactivate {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::Deactivated(body, source, generation) => ra::Command::DeactivateReply {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::Reconfigure(body, source, generation, origin) => ra::Command::DoReconfiguration {
                origin: *origin,
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::Activate(body, source, generation) => ra::Command::Activate {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::Activated(body, source, generation) => ra::Command::ActivateReply {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::RetryConfiguration(unit) => ra::Command::RetryConfiguration(unit.clone()),
            Work::BuildIdle(unit) => ra::Command::BuildRemoteIdle(unit.clone()),
            Work::Built(event) => ra::Command::CompleteBuild(Box::new(event.clone())),
            Work::AddReplica(body, source, generation) => ra::Command::AddReplica {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::RemoveReplica(body, source, generation) => ra::Command::RemoveReplica {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::RemoveIdle(unit) => ra::Command::RemoveRemoteIdle(unit.clone()),
            Work::Removed(event) => ra::Command::CompleteRemoval(Box::new(event.clone())),
            Work::PeerIdle(unit, replica) => ra::Command::CreateRemoteIdle {
                unit: unit.clone(),
                replica: replica.clone(),
            },
            Work::PeerCreate(body, source, generation) => ra::Command::CreateReplica {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::PeerReply(body, source, generation) => ra::Command::CreateReplicaReply {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::Status(id, sequence, enabled) => ra::Command::HostingServiceTypeStatus {
                service_type: id.clone(),
                sequence: *sequence,
                enabled: *enabled,
            },
            Work::Load(body) => ra::Command::ReportLoad(body.clone()),
            Work::Fault(body) => ra::Command::ReportFault(body.clone()),
            Work::Description(body) => ra::Command::CompleteServiceDescription(body.clone()),
            Work::StatefulOpen(body) => ra::Command::OpenLocalStateful(Box::new((**body).clone())),
            Work::PrimaryOpen(body) => ra::Command::OpenLocalPrimary(Box::new((**body).clone())),
            Work::AddPrimary(body, source, generation) => ra::Command::AddPrimary {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::Add(body, source, generation) => ra::Command::Add {
                body: Box::new((**body).clone()),
                source: source.clone(),
                generation: generation.clone(),
            },
            Work::Fm(work) => match work {
                FmWork::CaptureTypeStatus => ra::Command::CaptureServiceTypeStatus,
                FmWork::CleanupTypeStatus => ra::Command::CleanupServiceTypeStatus,
                FmWork::CheckNodeDeactivation(sequence) => ra::Command::CheckNodeDeactivation {
                    sequence: *sequence,
                },
                FmWork::TypeStatusReply(enabled, body, source, generation) => {
                    ra::Command::ServiceTypeStatusReply {
                        enabled: *enabled,
                        body: body.clone(),
                        source: source.clone(),
                        generation: generation.clone(),
                    }
                }
                FmWork::NodeActivate(body, source, generation) => ra::Command::NodeActivate {
                    body: body.clone(),
                    source: source.clone(),
                    generation: generation.clone(),
                },
                FmWork::NodeDeactivate(body, source, generation) => ra::Command::NodeDeactivate {
                    body: body.clone(),
                    source: source.clone(),
                    generation: generation.clone(),
                },
                FmWork::NodeUpdateService(body, source, generation) => {
                    ra::Command::NodeUpdateService {
                        body: body.clone(),
                        source: source.clone(),
                        generation: generation.clone(),
                    }
                }
                FmWork::CloseNodeUnit(unit, sequence) => ra::Command::CloseForNodeDeactivation {
                    unit: unit.clone(),
                    sequence: *sequence,
                },
                FmWork::UpdateNodeUnit(unit, work, body) => ra::Command::UpdateServiceForNode {
                    unit: unit.clone(),
                    work: *work,
                    body: body.clone(),
                },
                FmWork::Remove(body, source, generation) => ra::Command::Remove {
                    body: body.clone(),
                    source: source.clone(),
                    generation: generation.clone(),
                },
                FmWork::DeleteReplica(body, source, generation) => ra::Command::DeleteReplica {
                    body: body.clone(),
                    source: source.clone(),
                    generation: generation.clone(),
                },
                FmWork::ReplicaUpReply(body, source, generation) => ra::Command::ReplicaUpReply {
                    body: Box::new(body.clone()),
                    source: source.clone(),
                    generation: generation.clone(),
                },
                FmWork::ServiceTypeReply(body, source, generation) => {
                    ra::Command::ServiceTypeReply {
                        body: Box::new(body.clone()),
                        source: source.clone(),
                        generation: generation.clone(),
                    }
                }
                FmWork::CaptureServiceTypeWork(work) => {
                    ra::Command::CaptureServiceTypeWork { work: *work }
                }
                FmWork::CompleteServiceTypeWork(work) => {
                    ra::Command::CompleteServiceTypeWork { work: *work }
                }
                FmWork::ServiceTypeRetryTimer(timer) => {
                    ra::Command::ServiceTypeRetryTimer { timer: *timer }
                }
                FmWork::RetryReport(unit) => ra::Command::RetryReport(unit.clone()),
            },
            Work::Close(unit, mode) => ra::Command::CloseLocal {
                unit: unit.clone(),
                mode: *mode,
            },
            Work::ReleaseStandbyUsage(unit, acquisition) => ra::Command::ReleaseStandbyUsage {
                unit: unit.clone(),
                acquisition: *acquisition,
            },
            Work::Registered(v) => ra::Command::Registered(Box::new(v.clone())),
            Work::Open(v) => ra::Command::CompleteOpen(Box::new(v.clone())),
            Work::Reopen(v) => ra::Command::CompleteReopen(Box::new(v.clone())),
            Work::Closed(v) => ra::Command::CompleteClose(Box::new(v.clone())),
            Work::Retry(unit, true) => ra::Command::RetryClose(unit.clone()),
            Work::Retry(unit, false) => ra::Command::RetryOpen(unit.clone()),
            Work::RetryDescription(unit) => ra::Command::RetryServiceDescription(unit.clone()),
            Work::Event(v, id) => command(
                v,
                *id,
                &ra::HostingReadiness {
                    local_lifecycle: true,
                    fm_ready: false,
                    node_active: true,
                    ra_open: true,
                    ..Default::default()
                },
            ),
        }
    }
    /// A removal echo belongs to the retry's ticket, but must still
    /// trace back to this Idle's successful RAP completion on the same Node.
    pub(crate) fn matches_rap_result(&self, result: &ra::Dispatched) -> bool {
        let Some(rap) = self.completed_rap else {
            return false;
        };
        let ra::Effect::RemoveReplicaReply(reply) = &result.effect else {
            return result.operation == rap;
        };
        let snapshot = self.snapshot(result.entity);
        !snapshot.fenced
            && result.operation >= rap
            && snapshot.committed.is_some_and(|state| {
                state.remote_idle(&reply.replica.node).is_some_and(|idle| {
                    idle.matches_remove_reply(result.operation, reply)
                        && idle.removal.as_ref().is_some_and(|m| {
                            m.rap_operation == Some(rap)
                                && m.fm_operation.is_some_and(|op| op < rap)
                        })
                })
            })
    }

    // An exact retry during copy still belongs to the original FM admission.
    // After Ready the retry must instead prove its own reply's ticket.
    fn retries_pending_build(&self, request: &AddReplica) -> bool {
        let Some((_, original)) = self.applied_intent else {
            return false;
        };
        if request.service.persisted {
            return false;
        }
        let snapshot = self.ra.snapshot(request.unit.id.guid.0);
        let Some(idle) = snapshot
            .committed
            .as_ref()
            .and_then(|state| state.remote_idle(&request.replica.node))
        else {
            return false;
        };
        !snapshot.fenced
            && idle.fm_operation == Some(original)
            && idle.fm_request.as_deref() == Some(request)
            && idle.removal.is_none()
            && !idle.ready
            && idle
                .build
                .as_ref()
                .is_some_and(|build| build.result.is_none())
    }

    fn pending(&mut self) -> Result<()> {
        let Some(front) = self.pending.front() else {
            return Ok(());
        };
        if front.ticket.is_none() {
            let command = self.build(&front.work);
            let pre_open = match &front.work {
                Work::Fm(FmWork::DeleteReplica(body, ..))
                    if self.peer_profile() && self.ra.peer().is_some() && self.route.is_none() =>
                {
                    self.ra
                        .snapshot(body.replica.0.unit.id.guid.0)
                        .committed
                        .filter(|state| {
                            state.phase == ra::Phase::Opening
                                && state.runtime.is_none()
                                && state.usage.is_none()
                                && state.peer_creation.is_some()
                                && state.close_token == 0
                        })
                        .map(|state| state.open_token)
                }
                _ => None,
            };
            match self.ra.submit(command) {
                Ok(ticket) => {
                    let pending = self.pending.front_mut().unwrap();
                    pending.ticket = Some(ticket);
                    pending.pre_open = pre_open;
                }
                Err(ra::Failure::Capacity) => return Ok(()),
                Err(error @ (ra::Failure::Admission(_) | ra::Failure::Unsupported(_)))
                    if front.work.native_control() =>
                {
                    let front = self.pending.pop_front().unwrap();
                    self.commands.push_back(CommandReceipt {
                        id: front.id,
                        result: Err(error),
                    });
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
            }
        }
        let front = self.pending.front().unwrap();
        match front.ticket.as_ref().unwrap().observation() {
            ra::TicketObservation::OwnerLost => return Err(Error::OwnerLost),
            ra::TicketObservation::Status(ra::Status::Complete(result)) => {
                // A definite store refusal can retry the frozen completion, not
                // the RAP callback. Unknown stays on its original ticket.
                if let Err(ra::Failure::Store(error)) = &result {
                    use fube_ra_store::ErrorKind;
                    let retryable = match &front.work {
                        Work::Reopen(_) | Work::StandbyStatus(_) => true,
                        Work::Configured(..) | Work::Reconfigure(..) => {
                            self.activation.profile().persisted()
                        }
                        Work::ReplicaStatus(_) => {
                            self.activation.profile() == h::local::Profile::PersistedStatefulQuorum
                        }
                        Work::GetLsn(..)
                        | Work::GetLsnReply(..)
                        | Work::Deactivate(..)
                        | Work::Deactivated(..)
                        | Work::Activate(..)
                        | Work::Activated(..)
                        | Work::AddReplica(..)
                        | Work::PeerCreate(..)
                        | Work::PeerReply(..)
                        | Work::Built(..)
                        | Work::Open(..) => self.activation.profile().persisted_replicated(),
                        Work::Closed(event) => self
                            .ra
                            .snapshot(event.unit.id.guid.0)
                            .committed
                            .is_some_and(|s| s.close_mode == Some(ra::CloseMode::Restart)),
                        _ => false,
                    };
                    if retryable
                        && matches!(
                            error.kind,
                            ErrorKind::Busy | ErrorKind::Capacity | ErrorKind::NotExecuted
                        )
                    {
                        self.pending.front_mut().unwrap().ticket = None;
                        return Ok(());
                    }
                }
                // Rejected native control and faults own no registration offer.
                // Surface failure without stranding unrelated cleanup callbacks.
                if let Err(error) = &result {
                    if (front.work.native_control()
                        && matches!(
                            error,
                            ra::Failure::Admission(_) | ra::Failure::Unsupported(_)
                        ))
                        || matches!(
                            front.work,
                            Work::Fault(..)
                                | Work::PeerIdle(..)
                                | Work::PeerCreate(..)
                                | Work::PeerReply(..)
                                | Work::BuildIdle(..)
                                | Work::RemoveIdle(..)
                        )
                    {
                        let front = self.pending.pop_front().unwrap();
                        self.commands.push_back(CommandReceipt {
                            id: front.id,
                            result,
                        });
                        return Ok(());
                    }
                    return Err(error.clone().into());
                }
                if let Work::Registered(event) = &front.work {
                    if let Some(i) = self
                        .usage
                        .iter()
                        .position(|u| u.lookup == event.lookup && !u.paired)
                    {
                        let consumed = self
                            .ra
                            .snapshot(event.unit.guid.0)
                            .committed
                            .is_some_and(|s| !s.registration_lookups.contains_key(&event.lookup));
                        if consumed {
                            self.release(i)?;
                        }
                    }
                }
                let front = self.pending.pop_front().unwrap();
                if matches!(result, Ok(ra::Disposition::Applied)) {
                    let operation = front.ticket.as_ref().unwrap().id;
                    match &front.work {
                        Work::AddReplica(request, ..) if self.retries_pending_build(request) => {}
                        Work::AddReplica(..)
                        | Work::RemoveReplica(..)
                        | Work::Reconfigure(_, _, _, ra::ReconfigurationOrigin::Fm) => {
                            self.applied_intent = Some((front.id, operation));
                        }
                        Work::Built(event) | Work::Removed(event) if event.error == 0 => {
                            self.completed_rap = Some(operation);
                        }
                        Work::Configured(event, _)
                            if event.error == 0
                                && event.flags == NativeProxyFlags::END_RECONFIGURATION =>
                        {
                            self.completed_rap = Some(operation);
                        }
                        _ => {}
                    }
                }
                if let Work::Open(event) = &front.work {
                    if let Some(witness) = &mut self.open_failure {
                        if witness.disposal.proof.command == front.id {
                            let snapshot = self.ra.snapshot(event.unit.id.guid.0);
                            if result == Ok(ra::Disposition::Applied)
                                && !snapshot.fenced
                                && snapshot.committed.is_some_and(|state| {
                                    state.failed_open_error() == Some(event.error)
                                        && state.open_token == witness.creation
                                        && !state.local_deleted
                                })
                            {
                                witness.disposal.proof.ra_operation =
                                    front.ticket.as_ref().unwrap().id;
                                witness.disposal.applied = true;
                            } else {
                                self.open_failure = None;
                            }
                        }
                    }
                }
                if result == Ok(ra::Disposition::Applied) {
                    if let Work::Fm(FmWork::DeleteReplica(body, ..)) = &front.work {
                        if let Some(failure) = self.runtime_open_failure() {
                            let snapshot = self.ra.snapshot(body.replica.0.unit.id.guid.0);
                            if !snapshot.fenced
                                && snapshot.committed.is_some_and(|state| {
                                    state.local_deleted
                                        && state.cleanup_pending
                                        && state.body.unit == failure.disposal.body.unit
                                })
                                && self.failed_open.is_none()
                            {
                                self.failed_open = Some(FailedOpenDeletion {
                                    failure,
                                    command: front.id,
                                    ra_operation: front.ticket.as_ref().unwrap().id,
                                });
                            }
                        }
                    }
                }
                if result == Ok(ra::Disposition::Applied)
                    && self.peer_profile()
                    && self.ra.peer().is_some()
                    && self.route.is_none()
                {
                    if let Work::Registered(event) = &front.work {
                        let snapshot = self.ra.snapshot(event.unit.guid.0);
                        if let Some(state) = snapshot.committed.filter(|_| !snapshot.fenced) {
                            if !state.local_deleted
                                && state.failed_registration_error() == Some(event.error)
                                && state.open_token == event.token
                                && self.registration_failure.is_none()
                            {
                                self.registration_failure = Some(PreOpenRegistrationFailure {
                                    body: (*state.body).clone(),
                                    creation: event.token,
                                    lookup: event.lookup,
                                    command: front.id,
                                    ra_operation: front.ticket.as_ref().unwrap().id,
                                    error: event.error,
                                });
                            }
                        }
                    }
                    if let Work::Fm(FmWork::DeleteReplica(body, ..)) = &front.work {
                        if let Some(failure) = self.pre_open_registration_failure() {
                            let state = self.ra.snapshot(body.replica.0.unit.id.guid.0);
                            if !state.fenced
                                && state
                                    .committed
                                    .is_some_and(|s| s.local_deleted && s.cleanup_pending)
                                && self.failed_registration.is_none()
                            {
                                self.failed_registration = Some(FailedRegistrationDeletion {
                                    failure,
                                    command: front.id,
                                    ra_operation: front.ticket.as_ref().unwrap().id,
                                });
                            }
                        }
                    }
                }
                if result == Ok(ra::Disposition::Applied) && self.pre_open.is_none() {
                    if let (Some(creation), Work::Fm(FmWork::DeleteReplica(body, ..))) =
                        (front.pre_open, &front.work)
                    {
                        let ticket = front.ticket.as_ref().unwrap();
                        let snapshot = self.ra.snapshot(body.replica.0.unit.id.guid.0);
                        if let Some(state) = snapshot.committed.filter(|_| !snapshot.fenced) {
                            if (pre_open_cancelled(&state, creation)
                                || (body.deletion.0.force
                                    && state.phase == ra::Phase::Closed
                                    && state.open_token == creation
                                    && state.runtime.is_none()
                                    && state.usage.is_none()))
                                && state.close_token == ticket.id
                            {
                                self.pre_open = Some(PreOpenCancellation {
                                    body: (*state.body).clone(),
                                    creation,
                                    command: front.id,
                                    ra_operation: ticket.id,
                                });
                            }
                        }
                    }
                }
                if result == Ok(ra::Disposition::Applied)
                    && self.absence.is_none()
                    && self.peer_profile()
                    && self.ra.peer().is_some()
                {
                    if let Work::Fm(FmWork::DeleteReplica(body, ..)) = &front.work {
                        let snapshot = self.ra.snapshot(body.replica.0.unit.id.guid.0);
                        if let Some(state) = snapshot.committed.filter(|_| !snapshot.fenced) {
                            if never_created(&state) {
                                self.absence = Some(ReplicaAbsence {
                                    body: (*state.body).clone(),
                                    command: front.id,
                                    ra_operation: front.ticket.as_ref().unwrap().id,
                                });
                            }
                        }
                    }
                }
                if let Some(witness) = &mut self.disposal {
                    if witness.proof.command == front.id
                        && matches!(front.work, Work::Closed(_))
                        && result == Ok(ra::Disposition::Applied)
                    {
                        witness.proof.ra_operation = front.ticket.as_ref().unwrap().id;
                        witness.applied = true;
                    }
                }
                self.commands.push_back(CommandReceipt {
                    id: front.id,
                    result,
                });
            }
            _ => {} // Pending/Unknown retain this original accepted ticket.
        }
        Ok(())
    }
    /// Bounded cooperative progress. Capacity returns without losing original
    /// work; drain receipts to provide downstream room. Errors retain this owner.
    pub fn drive(&mut self) -> Result<()> {
        if !self.ra.consumer_lifetime().is_accepting() {
            self.live.store(false, Ordering::SeqCst);
            if let Some(lease) = self.activation.host_lease() {
                lease.revoke();
            }
            self.last_error = Some(Error::OwnerLost);
            return Err(Error::OwnerLost);
        }
        let result = self.drive_inner();
        if let Err(error) = &result {
            self.last_error = Some(error.clone());
            if matches!(
                error,
                Error::Protocol | Error::Unsupported | Error::OwnerLost
            ) {
                if self.rejected_reply.is_none() {
                    self.rejected_reply = self.held_reply.take();
                }
                self.stop_admission();
            }
        }
        result
    }
    fn complete_send(
        &mut self,
        dispatch: ra::Dispatched,
        previous_route: Option<Route>,
        result: furpc::Result<()>,
    ) -> Result<()> {
        if let Err(furpc::Error::Codec {
            phase: "encode",
            source,
        }) = &result
        {
            // No submission occurred: preserve original work and reply routing.
            self.route = previous_route;
            self.effects.push_front(dispatch);
            return Err(match source {
                furpc::CodecError::ResourceLimit { .. } => Error::Capacity,
                furpc::CodecError::InvalidPayload { .. } => Error::Protocol,
            });
        }
        self.receipts.push_back(EffectReceipt {
            dispatch,
            disposition: if result.is_ok() {
                LocalDisposition::Written
            } else {
                LocalDisposition::WriteFailed
            },
        });
        Ok(())
    }
    fn drive_inner(&mut self) -> Result<()> {
        // Observation failure withdraws new activation use, not existing owners.
        let _ = self.activation.poll_registration();
        self.pending()?;
        if let Some(sending) = &self.sending {
            if let Some(result) = sending.send.result() {
                let sending = self.sending.take().unwrap();
                self.complete_send(sending.dispatch, sending.previous_route, result)?;
            }
        }
        let occupied =
            self.effects.len() + self.receipts.len() + usize::from(self.sending.is_some());
        self.effects
            .extend(self.ra.take_effects_up_to(SLOTS.saturating_sub(occupied)));
        if self.receipts.len() < SLOTS && self.sending.is_none() {
            self.effect()?;
        }
        if self.room() {
            self.reply()?;
        }
        // A configured Node can negotiate control before starting its application.
        if self.room() && self.activation.identity().is_some() {
            self.delivery()?;
        }
        if self.live.load(Ordering::SeqCst)
            && self.pending.is_empty()
            && (!self.activation.is_persisted_successor() || self.activation.identity().is_some())
            && Instant::now() >= self.retry_at
        {
            self.retry_at = Instant::now() + RETRY;
            if let Some(body) = &self.selected {
                let state = self.ra.snapshot(body.unit.id.guid.0);
                if let Some(state) = state.committed {
                    let unit = body.unit.id.clone();
                    if matches!(state.phase, ra::Phase::Opening | ra::Phase::Closing) {
                        self.retry(unit)?;
                    } else if state.swap.as_ref().is_some_and(|s| s.stage.retry_pending())
                        || state.pair_recovery_stage().is_some()
                        || state.reconfiguration.as_ref().is_some_and(|config| {
                            config.request.unit.current == state.body.unit.current
                                && config.stage != ra::ConfigurationStage::Complete
                        })
                    {
                        self.enqueue(Work::RetryConfiguration(unit))?;
                    } else if state.service_description_pending {
                        self.enqueue(Work::RetryDescription(unit))?;
                    }
                }
            }
        }
        Ok(())
    }
    fn release(&mut self, index: usize) -> Result<()> {
        let use_ = &mut self.usage[index];
        let owner = use_.owner.take().ok_or(Error::Protocol)?;
        let lineage = (use_.lookup, owner.id(), use_.paired);
        let result = if use_.paired {
            self.activation.release_usage(owner)
        } else {
            self.activation.compensate_usage(owner)
        };
        match result {
            h::UsageRelease::Released => {
                self.usage.remove(index);
                if let Some(witness) = &mut self.disposal {
                    if lineage == (witness.proof.lookup, witness.proof.acquisition, true) {
                        witness.released = true;
                    }
                }
                if let Some(witness) = &mut self.open_failure {
                    if lineage
                        == (
                            witness.disposal.proof.lookup,
                            witness.disposal.proof.acquisition,
                            true,
                        )
                    {
                        witness.disposal.released = true;
                    }
                }
                Ok(())
            }
            h::UsageRelease::Unresolved { ownership, .. } => {
                self.usage[index].owner = Some(ownership);
                Err(Error::Busy)
            }
        }
    }
    fn activate_for_registration(
        &mut self,
        token: u64,
        lookup: u64,
        body: &AddInstance,
    ) -> Result<bool> {
        let Some(predecessor) = self.activation_predecessor.clone() else {
            return Ok(true);
        };
        let snapshot = self.ra.snapshot(body.unit.id.guid.0);
        if snapshot.fenced
            || snapshot.committed.as_ref().is_none_or(|state| {
                state.phase != ra::Phase::Opening
                    || state.open_token != token
                    || state
                        .registration_lookups
                        .get(&lookup)
                        .is_none_or(|(issued, _)| *issued != token)
                    || state.body.replica.id != body.replica.id
                    || state.body.replica.instance != body.replica.instance
                    || state.body.service != body.service
                    || state.runtime.is_some()
                    || state.usage.is_some()
            })
            || body.unit.id != predecessor.unit.id
            || body.service != predecessor.service
            || body.replica.node != predecessor.replica.node
            || body.replica.id <= predecessor.replica.id
            || body.replica.instance <= predecessor.replica.instance
            || self.last_error.is_some()
            || self.rejected_reply.is_some()
            || !self.usage.is_empty()
        {
            return Err(Error::Unsupported);
        }
        if self.activation.observe_process_exit()?.is_none() {
            return Err(Error::Unsupported);
        }
        if self.host_replacement_count == usize::MAX {
            return Err(Error::Capacity);
        }
        self.stop_admission();
        let cleaned = match self.activation.terminate() {
            Ok(cleaned) => cleaned,
            Err(h::local::LocalError::Busy) => false,
            Err(error) => return Err(error.into()),
        };
        if !cleaned || !self.activation.deliveries_drained() {
            return Ok(false);
        }
        let old_host = self
            .activation
            .identity()
            .ok_or(Error::Protocol)?
            .host_id
            .clone();
        let old_process = self.activation.process_status().ok_or(Error::Protocol)?;
        let old_app_pid = old_process.pid;
        let old_runtime_root = self.activation.root().ok_or(Error::Protocol)?.to_owned();
        let old_root_removed = !old_runtime_root.exists();
        if !old_process.reaped || !old_process.group_drained || !old_root_removed {
            return Err(Error::Unsupported);
        }
        let profile = if matches!(
            self.activation.profile(),
            h::local::Profile::VolatileStatefulExternalFm { .. }
        ) {
            self.activation.profile()
        } else {
            h::local::Profile::VolatileStatefulLifecycle
        };
        let mut activation = self.activation.successor(profile)?;
        let live = Arc::new(AtomicBool::new(true));
        activation.bind_consumer(Arc::new(Gate {
            live: live.clone(),
            ra: self.ra.consumer_lifetime(),
        }))?;
        self.activation = activation;
        self.live = live;
        self.route = None;
        self.held_reply = None;
        self.selected = Some(body.clone());
        self.package_registration.registered = false;
        self.host_predecessors.push(predecessor.clone());
        self.activation_predecessor = None;
        let plan = self.activation_plan.as_ref().ok_or(Error::Unsupported)?;
        self.activation
            .start(&plan.package, &plan.application, &plan.parameters)?;
        self.record_host_replacement(ReplicaHostReplacement {
            predecessor: (*predecessor).clone(),
            old_host,
            old_app_pid,
            old_runtime_root,
            old_app_reaped: old_process.reaped,
            old_group_drained: old_process.group_drained,
            old_root_removed,
            old_cleanup_forced: old_process.cleanup_forced,
            new_host: self
                .activation
                .identity()
                .ok_or(Error::Protocol)?
                .host_id
                .clone(),
            app_pid: self.activation.process_status().ok_or(Error::Protocol)?.pid,
            runtime_root: self.activation.root().ok_or(Error::Protocol)?.to_owned(),
        });
        Ok(true)
    }
    fn lookup(
        &mut self,
        token: u64,
        lookup: u64,
        body: &AddInstance,
        usage: Option<u64>,
    ) -> Result<bool> {
        if self.usage.iter().any(|u| u.lookup == lookup) {
            return Err(Error::Protocol);
        }
        if !self.room() || (usage.is_none() && self.usage.len() == SLOTS) {
            return Err(Error::Capacity);
        }
        // An issued lookup can outlive Delete; complete its explicit failure to drain RA.
        let retired_lookup = (self.activation.cleanup_status().logical_retired
            || self.activation_predecessor.is_some())
            && self
                .ra
                .snapshot(body.unit.id.guid.0)
                .committed
                .is_some_and(|state| {
                    matches!(state.phase, ra::Phase::Closing | ra::Phase::Closed)
                        && state.runtime.is_none()
                        && state
                            .registration_lookups
                            .get(&lookup)
                            .is_some_and(|(issued, _)| *issued == token)
                });
        // A queued lookup can otherwise replace the revoked gate and launch
        // a successor during cleanup. Settle the exact lookup through RA.
        if self.failure_fenced || retired_lookup {
            self.enqueue(Work::Registered(ra::RegistrationCompletion {
                unit: body.unit.id.clone(),
                token,
                lookup,
                error: ra::HOSTING_SERVICE_TYPE_NOT_REGISTERED,
                ..Default::default()
            }))?;
            return Ok(true);
        }
        if !self.activate_for_registration(token, lookup, body)? {
            return Ok(false);
        }
        let premise = self.activation.premise().ok_or(Error::Protocol)?;
        let result = self.activation.lookup_registration(&h::LookupRequest {
            service_type: h::ServiceTypeId {
                package: premise.package.package.clone(),
                name: body.service.service_type.name.clone(),
            },
            version: premise.version.clone(),
            activation: h::Activation::SHARED,
            service_name: premise.service_name.clone(),
            application_name: premise.application_name.clone(),
            should_activate: false,
        })?;
        let mut event = ra::RegistrationCompletion {
            unit: body.unit.id.clone(),
            token,
            lookup,
            ..Default::default()
        };
        match result.result {
            Err(h::Error::TypeNotRegistered) => {
                event.error = ra::HOSTING_SERVICE_TYPE_NOT_REGISTERED
            }
            Err(h::Error::TypeDisabled) => event.error = 0x80071d33u32 as i32 as i64,
            Err(error) => return Err(error.into()),
            Ok(()) => {
                let registration = result.candidate.ok_or(Error::Protocol)?;
                let identity = self.activation.identity().ok_or(Error::Protocol)?;
                if registration.host_id != identity.host_id
                    || registration.package_instance_sequence != identity.code.package_sequence
                    || registration.version != premise.version
                    || service_type(&registration.type_instance.service_type)
                        != body.service.service_type
                {
                    return Err(Error::Protocol);
                }
                // A registration can arrive before readiness or outlive its host.
                match self.activation.poll_registration() {
                    Ok(true) => {}
                    Ok(false)
                    | Err(
                        h::local::LocalError::ProcessExited(_)
                        | h::local::LocalError::SessionLost
                        | h::local::LocalError::RegistrationTimeout,
                    ) => {
                        event.error = ra::HOSTING_SERVICE_TYPE_NOT_REGISTERED;
                        self.enqueue(Work::Registered(event))?;
                        return Ok(true);
                    }
                    Err(error) => return Err(error.into()),
                }
                event.registration = ra::RuntimeRegistration {
                    service_type: service_type(&registration.type_instance.service_type),
                    host: registration.host_id,
                    runtime: registration.runtime_id,
                    acquisition: lookup,
                    code_package: registration.code_package,
                };
                event.version = version(&registration.version);
                if let Some(existing) = usage {
                    let owner = self
                        .usage
                        .iter()
                        .find(|u| u.lookup == existing && u.paired)
                        .and_then(|u| u.owner.as_ref())
                        .ok_or(Error::Protocol)?;
                    if owner.target().type_instance != registration.type_instance
                        || owner.target().version != registration.version
                        || owner.target().package_instance_id
                            != registration.package_instance_sequence
                    {
                        return Err(Error::Protocol);
                    }
                } else {
                    match self.activation.acquire_usage() {
                        h::UsageIncrement::Acquired(owner) => {
                            event.usage_acquired = true;
                            self.usage.push(Usage {
                                lookup,
                                owner: Some(owner),
                                paired: true,
                            });
                        }
                        h::UsageIncrement::Unresolved { ownership, .. } => {
                            event.usage_error = -1;
                            self.usage.push(Usage {
                                lookup,
                                owner: Some(ownership),
                                paired: false,
                            });
                        }
                        h::UsageIncrement::Rejected(error) => return Err(error.into()),
                        h::UsageIncrement::Unmanaged => return Err(Error::Unsupported),
                    }
                }
            }
        }
        // Capacity was reserved before increment; no fallible operation between
        // the acquisition and placing its frozen completion in owned escrow.
        self.enqueue(Work::Registered(event))?;
        Ok(true)
    }
    fn effect(&mut self) -> Result<()> {
        let Some(dispatch) = self.effects.front().cloned() else {
            return Ok(());
        };
        let disposition = match &dispatch.effect {
            ra::Effect::NodeDeactivateUnits { sequence, units } => {
                if units.len() > 1 {
                    return Err(Error::Unsupported);
                }
                if !self.room() {
                    return Ok(());
                }
                for unit in units {
                    self.enqueue(Work::Fm(FmWork::CloseNodeUnit(
                        PartitionId {
                            guid: fubst::serde::Guid(*unit),
                        },
                        *sequence,
                    )))?;
                }
                LocalDisposition::LocalResponse
            }
            ra::Effect::NodeUpdateServiceUnits { work, body, units } => {
                if units.len() > 1 {
                    return Err(Error::Unsupported);
                }
                if !self.room() {
                    return Ok(());
                }
                for unit in units {
                    self.enqueue(Work::Fm(FmWork::UpdateNodeUnit(
                        PartitionId {
                            guid: fubst::serde::Guid(*unit),
                        },
                        *work,
                        body.clone(),
                    )))?;
                }
                LocalDisposition::LocalResponse
            }
            ra::Effect::Open {
                token,
                lookup,
                body,
                usage,
            }
            | ra::Effect::FindRegistration {
                token,
                lookup,
                body,
                usage,
            } => {
                if !self.room() {
                    return Ok(());
                }
                if self.disposal.as_ref().is_some_and(|witness| {
                    body.replica.id > witness.proof.body.replica.id
                        && body.replica.instance > witness.proof.body.replica.instance
                }) {
                    self.disposal = None;
                }
                if !self.lookup(*token, *lookup, body, *usage)? {
                    return Ok(());
                }
                LocalDisposition::LocalResponse
            }
            ra::Effect::UpdateConfiguration { registration, .. } => {
                let Some(lease) = self.activation.host_lease() else {
                    return Err(Error::OwnerLost);
                };
                if self
                    .activation
                    .identity()
                    .is_none_or(|id| id.host_id != registration.host)
                {
                    return Err(Error::Protocol);
                }
                let client = RapClient::new(lease);
                let request = RapClient::prepare(&dispatch.effect)?;
                match client.send(request) {
                    Ok(send) => {
                        let previous_route = self.route.replace(Route {
                            runtime: registration.runtime.clone(),
                            client,
                        });
                        self.effects.pop_front();
                        self.sending = Some(Sending {
                            dispatch,
                            send,
                            previous_route,
                        });
                        return Ok(());
                    }
                    Err(furpc::Error::ResourceLimit(_)) => return Ok(()),
                    Err(furpc::Error::Protocol(_)) => return Err(Error::Protocol),
                    Err(_) => LocalDisposition::WriteFailed,
                }
            }
            ra::Effect::RuntimeOpen { registration, .. }
            | ra::Effect::Close { registration, .. }
            | ra::Effect::UpdateServiceDescription { registration, .. }
            | ra::Effect::BuildIdle { registration, .. }
            | ra::Effect::RemoveIdle { registration, .. }
            | ra::Effect::QueryReplicaStatus { registration, .. }
            | ra::Effect::CancelCatchupReplicaSet { registration, .. }
            | ra::Effect::AcknowledgeEndpoint { registration, .. } => {
                let Some(lease) = self.activation.host_lease() else {
                    self.effects.pop_front();
                    self.receipts.push_back(EffectReceipt {
                        dispatch,
                        disposition: LocalDisposition::WriteFailed,
                    });
                    return Ok(());
                };
                let identity = self.activation.identity().ok_or(Error::Protocol)?;
                if registration.host != identity.host_id {
                    return Err(Error::Protocol);
                }
                let client = RapClient::new(lease);
                let request = RapClient::prepare(&dispatch.effect)?;
                match client.send(request) {
                    Ok(send) => {
                        let previous_route = self.route.replace(Route {
                            runtime: registration.runtime.clone(),
                            client,
                        });
                        self.effects.pop_front();
                        self.sending = Some(Sending {
                            dispatch,
                            send,
                            previous_route,
                        });
                        return Ok(());
                    }
                    Err(furpc::Error::ResourceLimit(_)) => return Ok(()),
                    // This is a local failed write observation, NOT a semantic
                    // outcome. HostClosed and RA retries remain authoritative.
                    Err(_) => LocalDisposition::WriteFailed,
                }
            }
            ra::Effect::ReleaseUsage { acquisition } => {
                let index = self
                    .usage
                    .iter()
                    .position(|u| u.lookup == *acquisition)
                    .ok_or(Error::Protocol)?;
                self.release(index)?;
                LocalDisposition::ExactUsageReleased
            }
            ra::Effect::ReleaseRegistration(_) => LocalDisposition::RegistrationReferenceReleased,
            ra::Effect::TerminateHost { registration } => {
                if self
                    .activation
                    .identity()
                    .is_none_or(|identity| identity.host_id != registration.host)
                    || self
                        .route
                        .as_ref()
                        .is_some_and(|route| route.runtime != registration.runtime)
                    || !self.usage.iter().any(|usage| {
                        usage.lookup == registration.acquisition
                            && usage.paired
                            && usage.owner.is_some()
                    })
                {
                    return Err(Error::Unsupported);
                }
                self.stop_admission();
                match self.activation.terminate() {
                    Ok(true) => {}
                    Err(h::local::LocalError::Busy)
                        if self.activation.cleanup_status().logical_retired => {}
                    Ok(false) | Err(h::local::LocalError::Busy) => return Ok(()),
                    Err(error) => return Err(error.into()),
                }
                LocalDisposition::HostTerminated
            }
            ra::Effect::Health(_) | ra::Effect::OpeningHealth(_) => {
                LocalDisposition::HealthProcessingDisabled
            }
            ra::Effect::NodeUpdateServiceReply(body) => {
                if let Some(selected) = &mut self.selected {
                    if body.service == selected.service.name
                        && body.instance == selected.service.instance
                    {
                        if let Some(state) = self.ra.snapshot(selected.unit.id.guid.0).committed {
                            if state.body.service.update_version == body.version {
                                selected.service = state.body.service.clone();
                            }
                        }
                    }
                }
                LocalDisposition::LocalResponse
            }
            ra::Effect::Reply(_)
            | ra::Effect::ChangeConfiguration(_)
            | ra::Effect::DataLossReport(_)
            | ra::Effect::DoReconfigurationReply(_)
            | ra::Effect::PeerActivate { .. }
            | ra::Effect::PeerActivateReply { .. }
            | ra::Effect::PeerDeactivate { .. }
            | ra::Effect::PeerDeactivateReply { .. }
            | ra::Effect::PeerContinueSwap { .. }
            | ra::Effect::PeerGetLsn { .. }
            | ra::Effect::PeerGetLsnReply { .. }
            | ra::Effect::ReplicaEndpointUpdated(_)
            | ra::Effect::PeerCreateReplica { .. }
            | ra::Effect::PeerCreateReplicaReply { .. }
            | ra::Effect::NodeActivateReply(_)
            | ra::Effect::NodeDeactivateReply(_)
            | ra::Effect::PrimaryReply(_)
            | ra::Effect::AddReplicaReply(_)
            | ra::Effect::RemoveReplicaReply(_)
            | ra::Effect::LocalStatefulOpenReply(_)
            | ra::Effect::RemoveReply(_)
            | ra::Effect::DeleteReplicaReply(_) => LocalDisposition::LocalResponse,
            // Final inventory is a separate bootstrap exchange, not a live RA report.
            ra::Effect::ReplicaUp(body)
                if body.from_fmm
                    || body.last
                    || ActionScope::replica_up(body) == ActionScope::Batch =>
            {
                return Err(Error::Unsupported);
            }
            ra::Effect::ReportLoad(body) if ActionScope::load(body) == ActionScope::Batch => {
                return Err(Error::Unsupported);
            }
            ra::Effect::RequestReportRetry
            | ra::Effect::ServiceTypeStatusWork
            | ra::Effect::ServiceTypeStatus { .. }
            | ra::Effect::ArmNodeDeactivationCheck { .. }
            | ra::Effect::ReportLoad(_)
            | ra::Effect::StatefulClosePending { .. }
            | ra::Effect::StatefulDroppedPending(_)
            | ra::Effect::ReplicaUp(_)
            | ra::Effect::RequestServiceTypeWork { .. }
            | ra::Effect::ServiceTypeWorkCaptured { .. }
            | ra::Effect::ArmServiceTypeRetry { .. }
            | ra::Effect::CancelServiceTypeRetry { .. } => {
                if self.external.len() == SLOTS {
                    return Ok(());
                }
                // The escrow copy and its observation share one handoff position.
                let id = ActionId(self.receipt_base + self.receipts.len() as u128);
                self.external.push(id, dispatch.clone());
                LocalDisposition::ExternalPending
            } // These are outside the preflighted local command/action allowlist.
              // Retain original effect, fail explicitly, never acknowledge success.
        };
        self.effects.pop_front();
        self.receipts.push_back(EffectReceipt {
            dispatch,
            disposition,
        });
        Ok(())
    }
    fn reply(&mut self) -> Result<()> {
        #[cfg(feature = "qualification")]
        if self.hold_replies && self.held_reply.is_none() {
            return Ok(());
        }
        // Retain first malformed input diagnostically without blocking required
        // HostClosed/cleanup consumers after authority retirement.
        if self.rejected_reply.is_some() {
            return Ok(());
        }
        let Some(route) = &self.route else {
            return Ok(());
        };
        if self.held_reply.is_none() {
            self.held_reply = route.client.take_reply();
        }
        let Some(reply) = &self.held_reply else {
            return Ok(());
        };
        let proxy = match Incoming::decode(&route.client, reply, self.activation.profile())? {
            Incoming::Command(work) => {
                self.enqueue(work)?;
                self.held_reply = None;
                return Ok(());
            }
            Incoming::Proxy(proxy) => proxy,
        };
        let Some(state) = self.ra.snapshot(proxy.unit().id.guid.0).committed else {
            self.held_reply = None;
            return Ok(());
        };
        let Some(registration) = &state.runtime else {
            self.held_reply = None;
            return Ok(());
        };
        if self
            .activation
            .identity()
            .is_none_or(|id| id.host_id != registration.host)
            || registration.runtime != route.runtime
        {
            return Err(Error::Protocol);
        }
        let work = proxy.into_work(registration.acquisition)?;
        // The original runtime replies only after disposal/final release.
        // Failed Open and successful Close keep separate Applied lineage.
        let closed = matches!(&work, Work::Closed(event) if event.error == 0
            && event.unit == state.body.unit
            && event.replica.node == state.body.replica.node
            && event.replica.id == state.body.replica.id
            && event.replica.instance == state.body.replica.instance
            && event.replica.current_role == state.body.replica.current_role)
            && state.phase == ra::Phase::Closing
            && state.close_mode != Some(ra::CloseMode::Obliterate)
            && state.body.replica.up
            && self.disposal.is_none();
        let failed_open = matches!(&work, Work::Open(event) if event.error != 0
            && event.error != ra::APPLICATION_HOST_CRASH
            && event.error != ra::PROXY_STATE_CHANGED_ON_DATA_LOSS
            && event.unit == state.body.unit
            && event.replica.node == state.body.replica.node
            && event.replica.id == state.body.replica.id
            && event.replica.instance == state.body.replica.instance
            && event.replica.current_role == state.body.replica.current_role
            && event.replica.previous_role == state.body.replica.previous_role
            && event.replica.up && event.replica.state != NativeReplicaState::StandBy)
            && state.phase == ra::Phase::Opening
            && state.peer_creation.is_some()
            && state.close_token == 0
            && self.peer_profile()
            && self.open_failure.is_none()
            && self.disposal.is_none();
        let witness = if closed || failed_open {
            state.usage.and_then(|lookup| {
                self.usage
                    .iter()
                    .find(|use_| use_.lookup == lookup && use_.paired)
                    .and_then(|use_| use_.owner.as_ref())
                    .map(|owner| DisposalWitness {
                        close_token: state.close_token,
                        proof: InstanceDisposal {
                            body: (*state.body).clone(),
                            host: registration.host.clone(),
                            runtime: registration.runtime.clone(),
                            command: 0,
                            ra_operation: 0,
                            lookup,
                            acquisition: owner.id(),
                        },
                        applied: false,
                        released: false,
                    })
            })
        } else {
            None
        };
        let error = match &work {
            Work::Open(event) => event.error,
            _ => 0,
        };
        let id = self.enqueue(work)?;
        if let Some(mut witness) = witness {
            witness.proof.command = id;
            if failed_open {
                self.open_failure = Some(OpenFailureWitness {
                    disposal: witness,
                    creation: state.open_token,
                    error,
                });
            } else {
                self.disposal = Some(witness);
            }
        }
        self.held_reply = None;
        Ok(())
    }
    fn delivery(&mut self) -> Result<()> {
        if self.retained_delivery.is_none() {
            for lane in [
                ipc::DeliveryLane::Registration,
                ipc::DeliveryLane::Status,
                ipc::DeliveryLane::Obligation,
            ] {
                if let Some(delivery) = self.activation.next_delivery(lane, BODY)? {
                    self.retained_delivery = Some(delivery);
                    break;
                }
            }
        }
        let Some(delivery) = self.retained_delivery.clone() else {
            return Ok(());
        };
        match &delivery {
            ipc::Delivery::Registration(event) => {
                if matches!(event, h::ClosedRegisteredEvent::Registered { .. }) {
                    self.package_registration.registered = true;
                    self.package_registration.unregistered_at = None;
                }
                if let Some(body) = &self.selected {
                    self.enqueue(Work::Event(delivery.clone(), body.unit.id.guid.0))?;
                }
            }
            ipc::Delivery::Status(status) => {
                let (sequence, id, enabled) = match status {
                    h::EnabledDisabledEvent::Enabled {
                        sequence,
                        type_instance,
                    } => (*sequence, &type_instance.service_type, true),
                    h::EnabledDisabledEvent::Disabled {
                        sequence,
                        type_instance,
                    } => (*sequence, &type_instance.service_type, false),
                };
                self.statuses
                    .consume_local(service_type(id), sequence, enabled, 0)?;
                self.enqueue(Work::Status(service_type(id), sequence, enabled))?;
            }
            ipc::Delivery::Obligation(h::Obligation::TypesUnregistered { types }) => {
                let premise = self.activation.premise().ok_or(Error::Protocol)?;
                if types.iter().any(|t| {
                    t.service_type.package != premise.package.package
                        || t.activation != h::Activation::SHARED
                }) {
                    return Err(Error::Unsupported);
                }
                self.package_registration.registered = false;
                self.package_registration.unregistered_at = Some(Instant::now());
            }
            ipc::Delivery::Obligation(h::Obligation::HealthSourceReleased { .. }) => {
                // remove_declaration already performed the bounded disabled-health
                // source removal. This is its local completion, not a second HM send.
                self.package_registration.health_sources_released = self
                    .package_registration
                    .health_sources_released
                    .checked_add(1)
                    .ok_or(Error::Capacity)?;
            }
            ipc::Delivery::Obligation(_) => return Err(Error::Unsupported),
        }
        self.retained_delivery = None;
        Ok(())
    }
    /// Withdraw new user work; retained original work remains driveable.
    pub fn stop_admission(&self) {
        self.live.store(false, Ordering::SeqCst);
        if let Some(lease) = self.activation.host_lease() {
            lease.revoke();
        }
    }
    pub(crate) fn fence_failure(&mut self) {
        self.failure_fenced = true;
        self.stop_admission();
    }
    /// Explicit physical cleanup, not implied by service Close. Busy/error
    /// retains this owner; drive HostClosed/exact release and retry.
    pub fn terminate(&mut self) -> Result<bool> {
        self.stop_admission();
        if let Some(body) = self.selected.as_ref().filter(|b| b.service.persisted) {
            let snapshot = self.ra.snapshot(body.unit.id.guid.0);
            if let Some(acquisition) = snapshot
                .committed
                .as_ref()
                .filter(|s| !snapshot.fenced && s.down_standby())
                .and_then(|s| s.usage)
            {
                if self.pending.is_empty() && self.room() {
                    self.enqueue(Work::ReleaseStandbyUsage(body.unit.id.clone(), acquisition))?;
                }
                return Ok(false);
            }
        }
        self.activation.terminate().map_err(Into::into)
    }
    pub async fn close_executor(&self, budget: Duration) -> Result<()> {
        if !self.activation.producers_stopped() || !self.quiescent() {
            return Err(Error::Busy);
        }
        self.ra.close(budget).await?;
        Ok(())
    }
    /// Deliberate RA-owner failure injection, never a production shutdown API.
    #[cfg(feature = "qualification")]
    #[doc(hidden)]
    pub async fn qualification_close_owner(&self, budget: Duration) -> Result<()> {
        self.ra.close(budget).await?;
        Ok(())
    }
    /// Qualification-only input replacement using an opaque real Entry token.
    /// Production delivery still comes exclusively from Hosting's inbox.
    #[cfg(feature = "qualification")]
    #[doc(hidden)]
    pub fn qualification_ingress(&mut self, reply: ipc::LifecycleReply) -> Result<()> {
        if self.held_reply.is_some() || !self.room() {
            return Err(Error::Capacity);
        }
        self.held_reply = Some(reply);
        Ok(())
    }
    #[cfg(feature = "qualification")]
    #[doc(hidden)]
    pub fn qualification_hold_replies(&mut self, hold: bool) {
        self.hold_replies = hold;
    }
}
fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > BODY {
        return Err(Error::Capacity);
    }
    let mut budget = 4 * BODY;
    from_slice_with_budget(bytes, &mut |capacity| {
        budget = budget
            .checked_sub(capacity)
            .ok_or(fubst::Error::ResourceLimit("local RAP decode"))?;
        Ok(())
    })
    .map_err(|_| Error::Protocol)
}

#[cfg(test)]
mod ingress_tests {
    use super::*;
    use crate::control::{
        dispatch::{ActionKind, Destination, ManagerId},
        ingress::{Admission, Ingress, Placement, Profile},
        wire::tests::links,
        Adapter, SemanticAck,
    };
    use fube_hosting::local::Options;
    use fube_ra_store::{Settings as StoreSettings, Store};

    async fn drain_control(node: &mut Node) {
        let deadline = Instant::now() + Duration::from_secs(3);
        while !node.quiescent() || node.pending_commands() != 0 {
            assert!(Instant::now() < deadline, "shared ingress did not drain");
            node.pending().unwrap();
            for receipt in node.take_command_receipts() {
                receipt.result.unwrap();
            }
            tokio::task::yield_now().await;
        }
    }

    async fn fm_links(
        local: &NodeInstance,
        fm: &NodeInstance,
        generation: &GenerationHeader,
    ) -> (crate::control::wire::Link, crate::control::wire::Link) {
        use crate::control::wire;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (sender, receiver) = tokio::join!(
            wire::connect(
                listener.local_addr().unwrap(),
                wire::Role::Fm,
                wire::deadline()
            ),
            async {
                let (stream, _) = listener.accept().await.unwrap();
                wire::accept(stream, wire::Role::Node, wire::deadline()).await
            }
        );
        (
            wire::Link::new(
                sender.unwrap(),
                fm.clone(),
                local.clone(),
                generation.clone(),
            )
            .unwrap(),
            wire::Link::new(
                receiver.unwrap(),
                local.clone(),
                fm.clone(),
                generation.clone(),
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn host_authority_replacement_uses_its_original_channel_while_old_tcp_is_live() {
        use crate::control::wire::{self, NodeClient, NodeRequest};
        use tokio::time::Instant;
        struct Authority(std::sync::Mutex<NodeInstance>);
        impl ra::FmAuthority for Authority {
            fn source(&self) -> NodeInstance {
                self.0.lock().unwrap().clone()
            }
        }
        let local = Placement {
            node: NodeInstance {
                id: [1; 16],
                instance: 1,
            },
            replica: 10,
            incarnation: 1,
        };
        let previous = ra::FmSession {
            source: NodeInstance {
                id: [2; 16],
                instance: 1,
            },
            generation: GenerationNumber {
                owner: [2; 16],
                generation: 1,
            },
        };
        let successor = ra::FmSession {
            source: NodeInstance {
                id: [3; 16],
                instance: 1,
            },
            generation: GenerationNumber {
                generation: 2,
                owner: [3; 16],
            },
        };
        let header = |session: &ra::FmSession| GenerationHeader {
            number: session.generation.clone(),
            for_fm_replica: false,
        };
        let store = Arc::new(Store::memory(StoreSettings::default()).await.unwrap());
        let authority = Arc::new(Authority(std::sync::Mutex::new(previous.source.clone())));
        let mut node = Node::new_with_fm_authority(
            Activation::new(Options::new(std::env::temp_dir())).unwrap(),
            store.clone(),
            ra::Admission {
                local_node: local.node.clone(),
                fm_source: previous.source.clone(),
                generation: previous.generation.clone(),
                owner_ready: true,
                node_open: true,
                node_activated: true,
                fabric_upgrading: false,
            },
            ra::Settings::default(),
            authority.clone(),
        )
        .unwrap();
        let ingress = Ingress::new(
            Profile::Stateless,
            true,
            PartitionId::default(),
            previous.source.clone(),
            local.clone(),
            vec![],
        )
        .unwrap();
        let (old_fm, old_node) = fm_links(&local.node, &previous.source, &header(&previous)).await;
        let (new_fm, new_node) = fm_links(&local.node, &successor.source, &header(&previous)).await;
        let notification = ServiceTypeNotification::default();
        new_fm
            .send(
                service_type_notification_reply_message(&notification, &header(&successor))
                    .unwrap(),
            )
            .await
            .unwrap();
        let premature = new_node.receive(wire::deadline()).await.unwrap().unwrap();
        assert!(ingress
            .fm_incoming(&mut node, &new_node, &premature, false)
            .is_err());
        node.process_generation_update(
            &previous.source,
            &GenerationUpdate::default(),
            &header(&previous),
        )
        .unwrap();
        let mut uploads = crate::control::LfumUploadState::default();
        uploads
            .advance(
                &node,
                &NodeDescription::default(),
                Some(&old_node),
                Instant::now(),
            )
            .unwrap();
        let mut old_upload = tokio::select! {
            reply = uploads.receive() => panic!("LFUM completed before its reply: {reply:?}"),
            incoming = old_fm.receive(wire::deadline()) => incoming.unwrap().unwrap(),
        };
        old_fm
            .send(
                service_type_notification_reply_message(&notification, &header(&previous)).unwrap(),
            )
            .await
            .unwrap();
        let queued_old = old_node.receive(wire::deadline()).await.unwrap().unwrap();
        node.with_generation_state(|_| {
            *authority.0.lock().unwrap() = successor.source.clone();
            Ok(())
        })
        .unwrap();
        let proposed = header(&successor);
        let (proposal, ()) = tokio::join!(new_fm.generation_proposal(&proposed), async {
            let mut incoming = new_node.receive(wire::deadline()).await.unwrap().unwrap();
            assert!(matches!(
                ingress
                    .generation(&node, &new_node, &mut incoming)
                    .await
                    .unwrap(),
                Some(Admission::Submitted(None))
            ));
        });
        assert_eq!(proposal.unwrap().current, successor.generation);
        NodeClient::new(&new_fm)
            .unwrap()
            .send(NodeRequest::generation_update(&GenerationUpdate::default(), &proposed).unwrap())
            .await
            .unwrap();
        let mut update = new_node.receive(wire::deadline()).await.unwrap().unwrap();
        assert!(matches!(
            ingress
                .generation(&node, &new_node, &mut update)
                .await
                .unwrap(),
            Some(Admission::Submitted(None))
        ));
        assert_eq!(node.fm_session(), successor);
        assert!(old_fm.is_live() && old_node.is_live());
        assert!(ingress
            .fm_incoming(&mut node, &old_node, &queued_old, false)
            .is_err());
        assert!(ingress
            .fm_incoming(&mut node, &new_node, &queued_old, false)
            .is_err());
        old_fm
            .send(service_type_notification_reply_message(&notification, &proposed).unwrap())
            .await
            .unwrap();
        let forged = old_node.receive(wire::deadline()).await.unwrap().unwrap();
        assert!(ingress
            .fm_incoming(&mut node, &old_node, &forged, false)
            .is_err());
        assert_eq!(node.pending_commands(), 0);
        uploads
            .advance(
                &node,
                &NodeDescription::default(),
                Some(&new_node),
                Instant::now(),
            )
            .unwrap();
        old_upload
            .reply
            .take()
            .unwrap()
            .lfum_upload(&old_fm, |actual| {
                assert_eq!(actual.generation, previous.generation);
                Ok(header(&previous))
            })
            .await
            .unwrap();
        let completed = uploads.receive().await;
        uploads.complete(&node, completed, Instant::now()).unwrap();
        assert_eq!(node.pending_lfum_uploads(), 1);
        assert_eq!(node.generation_state().send, previous.generation);
        let (reply, ()) = tokio::join!(uploads.receive(), async {
            let mut incoming = new_fm.receive(wire::deadline()).await.unwrap().unwrap();
            incoming
                .reply
                .take()
                .unwrap()
                .lfum_upload(&new_fm, |actual| {
                    assert_eq!(actual.generation, successor.generation);
                    Ok(proposed.clone())
                })
                .await
                .unwrap();
        });
        uploads.complete(&node, reply, Instant::now()).unwrap();
        assert_eq!(node.pending_lfum_uploads(), 0);
        assert_eq!(node.generation_state().send, successor.generation);
        new_fm
            .send(service_type_notification_reply_message(&notification, &proposed).unwrap())
            .await
            .unwrap();
        let accepted = new_node.receive(wire::deadline()).await.unwrap().unwrap();
        assert!(matches!(
            ingress
                .fm_incoming(&mut node, &new_node, &accepted, false)
                .unwrap(),
            Admission::Submitted(Some((_, SemanticAck::Notification(_))))
        ));
        drain_control(&mut node).await;
        assert!(old_fm.is_live() && old_node.is_live());
        for link in [&old_node, &old_fm, &new_node, &new_fm] {
            link.close().await.unwrap();
        }
        assert!(node.terminate().unwrap());
        assert!(node.with_generation_state(|_| Ok(())).is_err());
        node.close_executor(Duration::from_secs(3)).await.unwrap();
        assert!(store.close().await.unwrap().is_clean());
    }

    async fn control_node(generation: GenerationNumber) -> (Node, Arc<Store>) {
        let store = Arc::new(Store::memory(StoreSettings::default()).await.unwrap());
        let node = Node::new(
            Activation::new(Options::new(std::env::temp_dir())).unwrap(),
            store.clone(),
            ra::Admission {
                local_node: NodeInstance::default(),
                fm_source: NodeInstance::default(),
                generation,
                owner_ready: true,
                node_open: true,
                node_activated: true,
                fabric_upgrading: false,
            },
            ra::Settings::default(),
        )
        .unwrap();
        (node, store)
    }

    async fn close_control_node(mut node: Node, store: Arc<Store>) {
        assert!(node.terminate().unwrap());
        node.close_executor(Duration::from_secs(3)).await.unwrap();
        assert!(store.close().await.unwrap().is_clean());
    }

    fn local_response(operation: u64, effect: ra::Effect) -> EffectReceipt {
        EffectReceipt {
            dispatch: ra::Dispatched {
                operation,
                entity: [1; 16],
                effect,
            },
            disposition: LocalDisposition::LocalResponse,
        }
    }

    impl Node {
        pub(crate) fn queue_test_response(&mut self, operation: u64, effect: ra::Effect) {
            self.receipts.push_back(local_response(operation, effect));
        }

        pub(crate) fn record_test_replacement(&mut self, pid: u32) {
            self.record_host_replacement(ReplicaHostReplacement {
                predecessor: AddInstance::default(),
                old_host: (pid - 1).to_string(),
                new_host: pid.to_string(),
                old_app_pid: pid - 1,
                old_runtime_root: PathBuf::from((pid - 1).to_string()),
                old_app_reaped: true,
                old_group_drained: true,
                old_root_removed: true,
                old_cleanup_forced: false,
                app_pid: pid,
                runtime_root: PathBuf::from(pid.to_string()),
            });
        }
    }

    #[tokio::test]
    async fn adapter_preserves_handoff_order_across_queues_and_peer_retirement() {
        let (mut node, store) = control_node(GenerationNumber::default()).await;
        let mut adapter = Adapter::default();
        let old = NodeInstance {
            id: [2; 16],
            instance: 1,
        };
        let other = NodeInstance {
            id: [3; 16],
            instance: 1,
        };
        let mut info = FailoverUnitInfo::default();
        info.unit.id.guid.0 = [1; 16];
        info.unit.current.configuration = 42;
        let scope = ActionScope::Entity {
            partition: info.unit.id.clone(),
            epoch: Some(info.unit.current),
        };
        let mut report = ReplicaUp::default();
        report.dropped.0.push(info);
        for effect in [
            ra::Effect::PeerCreateReplica {
                target: old.clone(),
                body: Box::default(),
            },
            ra::Effect::LocalStatefulOpenReply(Box::default()),
            ra::Effect::ReplicaUp(Box::new(report)),
            ra::Effect::PeerCreateReplica {
                target: other.clone(),
                body: Box::default(),
            },
        ] {
            node.effects.push_back(ra::Dispatched {
                operation: 8,
                entity: [1; 16],
                effect,
            });
            node.effect().unwrap();
        }
        adapter.capture(&mut node);
        let first = adapter.pending_actions();
        assert_eq!(first.len(), 3);
        assert!(first.iter().all(|action| action.operation == 8));
        assert!(first.windows(2).all(|pair| pair[0].id < pair[1].id));
        assert_eq!(first[0].destination, Destination::Peer(old.clone()));
        assert_eq!(first[1].kind, ActionKind::ReplicaUp);
        assert_eq!(first[1].destination, Destination::Manager(ManagerId::Fm));
        assert_eq!(first[1].scope, scope);
        assert_eq!(first[2].destination, Destination::Peer(other.clone()));

        // Both FM receipts transfer while the original peer batch is still held.
        for effect in [
            ra::Effect::NodeDeactivateReply(NodeActivationReply { sequence: 2 }),
            ra::Effect::ServiceTypeStatus {
                enabled: true,
                body: Box::default(),
            },
        ] {
            node.effects.push_back(ra::Dispatched {
                operation: 9,
                entity: [0; 16],
                effect,
            });
            node.effect().unwrap();
        }
        adapter.capture(&mut node);
        adapter.retire_peer(&old).unwrap();
        let held = adapter.pending_actions();
        assert_eq!(held[..2], first[1..]);
        assert_eq!(held[2].kind, ActionKind::NodeDeactivateReply);
        assert_eq!(held[2].scope, ActionScope::Node);
        assert_eq!(held[3].kind, ActionKind::ServiceTypeEnabled);
        assert!(held[2].id < held[3].id);
        adapter.retire_peer(&other).unwrap();
        adapter.capture(&mut node);
        let remaining = adapter.pending_actions();
        assert_eq!(remaining.len(), 3);
        assert_eq!(remaining[0], first[1]);
        assert_eq!(remaining[1..], held[2..]);
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn mixed_receipts_stop_at_capacity_and_resume_without_skipping_the_suffix() {
        let (sender, fm) = links(false).await;
        let (mut node, store) = control_node(sender.generation().number).await;
        let mut adapter = Adapter::default();
        let reply = ra::Effect::NodeActivateReply(NodeActivationReply { sequence: 1 });
        for op in 0..SLOTS - 1 {
            node.queue_test_response(op as u64, reply.clone());
        }
        adapter.capture(&mut node);
        let peer = ra::Effect::PeerCreateReplica {
            target: NodeInstance::default(),
            body: Box::default(),
        };
        for effect in [
            reply.clone(),
            peer.clone(),
            ra::Effect::LocalStatefulOpenReply(Box::default()),
            reply,
            peer,
            ra::Effect::ServiceTypeStatus {
                enabled: true,
                body: Box::default(),
            },
        ] {
            node.effects.push_back(ra::Dispatched {
                operation: 99,
                entity: [1; 16],
                effect,
            });
            node.effect().unwrap();
        }
        adapter.capture(&mut node);
        assert_eq!(adapter.replies().len(), SLOTS);
        assert_eq!(adapter.peer_replies().len(), 1);
        assert_eq!(node.control_receipts(), (0, 3));
        assert_eq!(node.external_pending().len(), 1);
        let before = adapter.pending_actions();
        adapter.advance(&mut node, Some(&sender)).await.unwrap();
        fm.receive(crate::control::wire::deadline())
            .await
            .unwrap()
            .unwrap();
        adapter.capture(&mut node);
        adapter.capture(&mut node);
        let after = adapter.pending_actions();
        assert_eq!(after[..SLOTS], before[1..]);
        assert_eq!(after[SLOTS].id, ActionId(SLOTS as u128 + 2));
        assert_eq!(after[SLOTS].kind, ActionKind::NodeActivateReply);
        assert_eq!(after[SLOTS + 1].kind, ActionKind::CreateReplica);
        assert_eq!(after[SLOTS + 2].kind, ActionKind::ServiceTypeEnabled);
        assert_eq!(after.len(), SLOTS + 3);
        assert!(after.windows(2).all(|pair| pair[0].id < pair[1].id));
        assert_eq!(node.control_receipts(), (0, 0));
        assert!(node.external_pending().is_empty());
        sender.close().await.unwrap();
        fm.close().await.unwrap();
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn unsupported_reports_stay_with_the_original_node() {
        let (mut node, store) = control_node(GenerationNumber::default()).await;
        let mut fmm = ReplicaUp {
            from_fmm: true,
            ..Default::default()
        };
        fmm.replicas.0.push(FailoverUnitInfo::default());
        let mut batch = ReplicaUp::default();
        batch.replicas.0.push(FailoverUnitInfo::default());
        batch.dropped.0.push(FailoverUnitInfo::default());
        let mut load = ReportLoad::default();
        for partition in [1, 2] {
            load.reports.0.push(LoadDescription {
                partition: fubst::serde::Guid([partition; 16]),
                ..Default::default()
            });
        }
        for effect in [
            ra::Effect::ReplicaUp(Box::new(fmm)),
            ra::Effect::ReplicaUp(Box::new(batch)),
            ra::Effect::ReportLoad(Box::new(load)),
        ] {
            let original = ra::Dispatched {
                operation: 1,
                entity: [0; 16],
                effect,
            };
            node.effects.push_back(original.clone());
            assert_eq!(node.effect(), Err(Error::Unsupported));
            assert!(node.external_pending().is_empty());
            assert!(node.take_effect_receipts().is_empty());
            assert_eq!(node.effects.pop_front(), Some(original));
        }
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn cancelled_peer_waiter_resumes_the_original_action_before_another_send() {
        let (sender, peer) = links(true).await;
        let (mut node, store) = control_node(sender.generation().number).await;
        let mut adapter = Adapter::default();
        for operation in [1, 2] {
            node.receipts.push_back(local_response(
                operation,
                ra::Effect::PeerCreateReplica {
                    target: sender.remote().clone(),
                    body: Box::default(),
                },
            ));
        }
        // The single-threaded transport driver cannot finish the write in this poll.
        tokio::select! {
            biased;
            result = adapter.advance_with_peer(&mut node, None, Some(&sender), Some(sender.remote())) => {
                panic!("peer write unexpectedly settled: {result:?}");
            }
            _ = std::future::ready(()) => {}
        }
        let pending = adapter.pending_actions();
        assert_eq!(pending.len(), 2);
        assert!(adapter.retire_peer(sender.remote()).is_err());
        assert!(!adapter.fm_quiescent(&node));
        adapter.advance(&mut node, None).await.unwrap();
        assert_eq!(adapter.pending_actions(), pending[1..]);
        let incoming = peer
            .receive(crate::control::wire::deadline())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(incoming.action().unwrap(), "CreateReplica");
        adapter.retire_peer(sender.remote()).unwrap();
        assert!(adapter.fm_quiescent(&node));
        sender.close().await.unwrap();
        peer.close().await.unwrap();
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn failed_notification_encoding_preserves_work_without_adding_ack_debt() {
        let (sender, fm) = links(false).await;
        let (mut node, store) = control_node(sender.generation().number).await;
        let mut adapter = Adapter::default();
        let mut body = ServiceTypeNotification::default();
        body.infos.0.push(ServiceTypeInfo {
            code_package: "x".repeat(crate::control::MAX_BODY_BYTES),
            ..Default::default()
        });
        node.effects.push_back(ra::Dispatched {
            operation: 1,
            entity: [0; 16],
            effect: ra::Effect::ServiceTypeWorkCaptured {
                work: 3,
                body: Some(Box::new(body)),
            },
        });
        node.effect().unwrap();
        adapter.capture(&mut node);
        let before = adapter.pending_actions();
        assert_eq!(before.len(), 1);
        assert!(adapter
            .advance(&mut node, Some(&sender))
            .await
            .unwrap_err()
            .contains("ResourceLimit"));
        assert!(adapter.notification_pending().is_none());
        assert_eq!(adapter.pending_actions(), before);
        assert_eq!(node.pending_commands(), 0);
        assert!(sender.is_live());
        sender.close().await.unwrap();
        fm.close().await.unwrap();
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn notification_ack_before_write_observation_is_not_recreated_by_settlement() {
        let (sender, fm) = links(false).await;
        let (mut node, store) = control_node(sender.generation().number).await;
        let mut adapter = Adapter::default();
        let mut body = ServiceTypeNotification::default();
        let mut info = ServiceTypeInfo::default();
        info.versioned.id.name = "ExampleType".into();
        body.infos.0.push(info);
        node.effects.push_back(ra::Dispatched {
            operation: 1,
            entity: [0; 16],
            effect: ra::Effect::ServiceTypeWorkCaptured {
                work: 3,
                body: Some(Box::new(body.clone())),
            },
        });
        node.effect().unwrap();
        adapter.advance(&mut node, None).await.unwrap();
        assert!(adapter.notification_pending().is_none());
        tokio::select! {
            biased;
            result = adapter.advance(&mut node, Some(&sender)) => {
                panic!("notification unexpectedly settled: {result:?}");
            }
            _ = std::future::ready(()) => {}
        }
        assert_eq!(adapter.notification_pending(), Some(&body));
        let mut stale = body.clone();
        stale.infos.0[0].versioned.version.instance += 1;
        adapter
            .track_acknowledgement((19, SemanticAck::Notification(stale)))
            .unwrap();
        node.commands.push_back(CommandReceipt {
            id: 19,
            result: Ok(ra::Disposition::Applied),
        });
        adapter.commands(&mut node).unwrap();
        assert_eq!(adapter.notification_pending(), Some(&body));
        body.infos.0[0].versioned.id.name = "exampletype".into();
        body.infos.0[0].versioned.version.version.value.major += 1;
        body.infos.0[0].code_package = "different".into();
        adapter
            .track_acknowledgement((20, SemanticAck::Notification(body)))
            .unwrap();
        node.commands.push_back(CommandReceipt {
            id: 20,
            result: Ok(ra::Disposition::Applied),
        });
        adapter.commands(&mut node).unwrap();
        assert!(adapter.notification_pending().is_none());
        adapter.advance(&mut node, None).await.unwrap();
        assert!(adapter.notification_pending().is_none());
        assert!(adapter.pending_actions().is_empty());
        let incoming = fm
            .receive(crate::control::wire::deadline())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(incoming.action().unwrap(), "ServiceTypeNotification");
        let work = node.pending.pop_front().unwrap();
        assert!(matches!(
            work.work,
            Work::Fm(FmWork::CompleteServiceTypeWork(3))
        ));
        node.commands.push_back(CommandReceipt {
            id: work.id,
            result: Ok(ra::Disposition::Applied),
        });
        adapter.commands(&mut node).unwrap();
        assert!(adapter.fm_quiescent(&node));
        sender.close().await.unwrap();
        fm.close().await.unwrap();
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn adapter_accounts_for_the_entire_command_batch_after_failure() {
        let (mut node, store) = control_node(GenerationNumber::default()).await;
        let mut adapter = Adapter::default();
        for id in [1, 2] {
            adapter
                .track_acknowledgement((id, SemanticAck::Notification(Default::default())))
                .unwrap();
        }
        adapter.track_peer_command(3).unwrap();
        node.commands.extend([
            CommandReceipt {
                id: 1,
                result: Err(ra::Failure::Closed),
            },
            CommandReceipt {
                id: 2,
                result: Ok(ra::Disposition::Applied),
            },
            CommandReceipt {
                id: 3,
                result: Err(ra::Failure::Capacity),
            },
            CommandReceipt {
                id: 4,
                result: Err(ra::Failure::Unknown),
            },
        ]);
        assert_eq!(adapter.commands(&mut node).unwrap_err(), "Closed");
        assert!(adapter.acknowledgements().is_empty());
        assert!(adapter.peer_commands().is_empty());
        assert_eq!(adapter.peer_command_error(), Some("Capacity"));
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn adapter_suppresses_obsolete_configuration_reports_without_losing_next_reply() {
        let (sender, fm) = links(false).await;
        let (mut node, store) = control_node(sender.generation().number).await;
        let mut adapter = Adapter::default();
        node.receipts.extend([
            local_response(1, ra::Effect::ChangeConfiguration(Box::default())),
            local_response(2, ra::Effect::DataLossReport(Box::default())),
            local_response(
                3,
                ra::Effect::NodeActivateReply(NodeActivationReply { sequence: 4 }),
            ),
        ]);
        for _ in 0..3 {
            adapter.advance(&mut node, Some(&sender)).await.unwrap();
        }
        let incoming = fm
            .receive(crate::control::wire::deadline())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(incoming.action().unwrap(), "NodeActivateReply");
        assert!(adapter.replies().is_empty());
        sender.close().await.unwrap();
        fm.close().await.unwrap();
        close_control_node(node, store).await;
    }

    async fn submit_control(node: &Node, command: ra::Command) -> Vec<ra::Dispatched> {
        node.ra
            .submit(command)
            .unwrap()
            .wait(Duration::from_secs(3))
            .await
            .unwrap();
        node.ra.take_effects()
    }

    async fn pending_secondary(
        node: &Node,
        header: &GenerationHeader,
        new: &NodeInstance,
    ) -> Configuration {
        let old = NodeInstance {
            id: [3; 16],
            instance: 30,
        };
        node.bind_peers(vec![old.clone(), new.clone()]).unwrap();
        let submit = |command| submit_control(node, command);
        let mut idle = AddInstance::default();
        idle.unit.id.guid.0 = [1; 16];
        idle.unit.consistency.id = idle.unit.id.clone();
        idle.unit.target = 3;
        idle.unit.minimum = 2;
        idle.unit.current.configuration = 0x1_0000_0001;
        idle.service.stateful = true;
        idle.service.partitions = 1;
        idle.service.target = 3;
        idle.service.minimum = 2;
        idle.replica.id = 10;
        idle.replica.instance = 20;
        idle.replica.version = idle.service.version.clone();
        idle.replica.current_role = NativeReplicaRole::Idle;
        idle.replica.state = NativeReplicaState::InBuild;
        let history = ReplicaDeactivationInfo {
            epoch: idle.unit.current,
            catchup_lsn: 0,
        };
        let opened = submit(ra::Command::CreateReplica {
            source: old.clone(),
            generation: header.clone(),
            body: Box::new(CreateReplica::new(idle.clone(), history.clone())),
        })
        .await;
        let ra::Effect::Open { token, lookup, .. } = opened[0].effect else {
            panic!()
        };
        submit(ra::Command::Registered(Box::new(
            ra::RegistrationCompletion {
                unit: idle.unit.id.clone(),
                token,
                lookup,
                registration: ra::RuntimeRegistration {
                    acquisition: lookup,
                    host: "host".into(),
                    runtime: "runtime".into(),
                    code_package: "Code".into(),
                    service_type: idle.service.service_type.clone(),
                },
                usage_acquired: true,
                ..Default::default()
            },
        )))
        .await;
        idle.replica.replication_endpoint = "localhost:5010".into();
        submit(ra::Command::CompleteOpen(Box::new(ra::OpenCompletion {
            unit: idle.unit.clone(),
            replica: idle.replica.clone(),
            error: 0,
            flags: NativeProxyFlags::NONE,
            detail: Default::default(),
        })))
        .await;
        let member = |node, id, previous_role, current_role| Replica {
            node,
            id,
            instance: id + 10,
            previous_role,
            current_role,
            version: VersionInstance::default(),
            replication_endpoint: format!("localhost:50{id}"),
            ..Default::default()
        };
        use NativeReplicaRole::{Idle, Primary, Secondary};
        let mut config = Configuration {
            unit: idle.unit,
            service: idle.service,
            replicas: ObjectArray(vec![
                member(old.clone(), 11, Primary, Primary),
                member(idle.replica.node, 10, Idle, Secondary),
                member(new.clone(), 12, Secondary, Secondary),
            ]),
        };
        config.unit.previous = config.unit.current;
        config.unit.current.configuration += 1;
        submit(ra::Command::Activate {
            source: old,
            generation: header.clone(),
            body: Box::new(Activate {
                configuration: config.clone(),
                deactivation: history,
            }),
        })
        .await;
        config
    }

    async fn failover_intent(
        node: &Node,
        header: &GenerationHeader,
        target: &NodeInstance,
    ) -> Configuration {
        let mut config = pending_secondary(node, header, target).await;
        submit_control(
            node,
            ra::Command::CompleteConfiguration(Box::new(ra::ConfigurationCompletion {
                unit: config.unit.clone(),
                local: config.replicas.0[1].clone(),
                replicas: config.replicas.clone(),
                flags: NativeProxyFlags::NONE,
                error: 0,
            })),
        )
        .await;
        config.unit.previous = config.unit.current;
        config.unit.current.configuration += 0x1_0000_0001;
        for r in &mut config.replicas.0 {
            r.previous_role = r.current_role;
        }
        config.replicas.0[0].up = false;
        config.replicas.0[0].state = NativeReplicaState::Dropped;
        config.replicas.0[0].current_role = NativeReplicaRole::None;
        config.replicas.0[1].current_role = NativeReplicaRole::Primary;
        config
    }

    fn failover_request(header: &GenerationHeader, configuration: Configuration) -> ra::Command {
        ra::Command::DoReconfiguration {
            source: NodeInstance::default(),
            generation: header.clone(),
            origin: ra::ReconfigurationOrigin::Fm,
            body: Box::new(DoReconfiguration {
                configuration,
                phase0_duration: i64::MAX,
            }),
        }
    }

    #[tokio::test]
    async fn same_epoch_secondary_loss_retires_queued_get_lsn_before_peer_send() {
        let (sender, peer) = links(true).await;
        let header = sender.generation();
        let target = sender.remote().clone();
        let (mut node, store) = control_node(header.number.clone()).await;
        let mut config = failover_intent(&node, &header, &target).await;
        let actions = submit_control(&node, failover_request(&header, config.clone())).await;
        assert!(
            matches!(&actions[1].effect, ra::Effect::PeerGetLsn { target: t, .. } if *t == target)
        );
        let mut adapter = Adapter::default();
        node.receipts
            .push_back(local_response(1, actions[1].effect.clone()));
        node.receipts.push_back(local_response(
            2,
            ra::Effect::PeerCreateReplicaReply {
                target: target.clone(),
                body: Box::new(CreateReplicaReply {
                    error: -1,
                    ..Default::default()
                }),
            },
        ));
        adapter.capture(&mut node);
        config.replicas.0[2].up = false;
        let refreshed = submit_control(&node, failover_request(&header, config)).await;
        assert!(matches!(
            refreshed.as_slice(),
            [ra::Dispatched {
                effect: ra::Effect::QueryReplicaStatus { .. },
                ..
            }]
        ));
        for _ in 0..2 {
            adapter
                .advance_with_peer(&mut node, None, Some(&sender), Some(&target))
                .await
                .unwrap();
        }
        let frame = peer
            .receive(crate::control::wire::deadline())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(frame.action().unwrap(), "CreateReplicaReply");
        assert!(adapter.peer_replies().is_empty());
        sender.close().await.unwrap();
        peer.close().await.unwrap();
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn data_loss_report_retries_over_the_link_but_a_new_version_retires_queued_work() {
        let (sender, fm) = links(false).await;
        let header = sender.generation();
        let (mut node, store) = control_node(header.number.clone()).await;
        let mut config = failover_intent(
            &node,
            &header,
            &NodeInstance {
                id: [7; 16],
                instance: 70,
            },
        )
        .await;
        config.replicas.0[2].up = false;
        config.replicas.0[2].current_role = NativeReplicaRole::None;
        config.replicas.0[2].state = NativeReplicaState::Dropped;
        let actions = submit_control(&node, failover_request(&header, config.clone())).await;
        let ra::Effect::QueryReplicaStatus { body, .. } = &actions[0].effect else {
            panic!("expected phase 1")
        };
        let mut local = body.replica.clone();
        local.first_lsn = 1;
        local.last_lsn = 8;
        let mut command = ra::Command::CompleteStatus(Box::new(ra::ConfigurationCompletion {
            unit: config.unit.clone(),
            local,
            replicas: ObjectArray(vec![]),
            flags: NativeProxyFlags::NONE,
            error: 0,
        }));
        let mut adapter = Adapter::default();
        for attempt in 0..3 {
            let [dispatch]: [ra::Dispatched; 1] =
                submit_control(&node, command).await.try_into().unwrap();
            assert!(matches!(dispatch.effect, ra::Effect::DataLossReport(_)));
            node.receipts.push_back(EffectReceipt {
                dispatch,
                disposition: LocalDisposition::LocalResponse,
            });
            adapter.capture(&mut node);
            if attempt == 2 {
                config.unit.current.data_loss += 1;
                let resumed =
                    submit_control(&node, failover_request(&header, config.clone())).await;
                assert!(matches!(
                    resumed[0].effect,
                    ra::Effect::QueryReplicaStatus { .. }
                ));
            }
            adapter.advance(&mut node, Some(&sender)).await.unwrap();
            assert!(adapter.replies().is_empty());
            if attempt < 2 {
                let frame = fm
                    .receive(crate::control::wire::deadline())
                    .await
                    .unwrap()
                    .unwrap();
                let (report, owner) = decode_data_loss_report(&frame.message).unwrap();
                assert_eq!(owner, Owner::Fm);
                assert_eq!(report.unit, config.unit);
                assert_eq!(report.replicas.0.len(), 1);
                assert_eq!(report.replicas.0[0].last_lsn, 8);
            }
            command = ra::Command::RetryConfiguration(config.unit.id.clone());
        }
        node.receipts.push_back(local_response(
            10,
            ra::Effect::NodeActivateReply(NodeActivationReply { sequence: 9 }),
        ));
        adapter.advance(&mut node, Some(&sender)).await.unwrap();
        let frame = fm
            .receive(crate::control::wire::deadline())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(frame.action().unwrap(), "NodeActivateReply");
        sender.close().await.unwrap();
        fm.close().await.unwrap();
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn redirected_activation_only_sends_the_committed_coordinators_reply() {
        use NativeReplicaRole::{Primary, Secondary};
        let (sender, peer) = links(true).await;
        let header = sender.generation();
        let (mut node, store) = control_node(header.number.clone()).await;
        let new = sender.remote().clone();
        let mut config = pending_secondary(&node, &header, &new).await;
        let old = config.replicas.0[0].node.clone();
        let submit = |command| submit_control(&node, command);
        let activate = |source, configuration, deactivation| ra::Command::Activate {
            source,
            generation: header.clone(),
            body: Box::new(Activate {
                configuration,
                deactivation,
            }),
        };
        config.unit.current.configuration += 0x1_0000_0001;
        submit(ra::Command::GetLsn {
            source: new.clone(),
            generation: header.clone(),
            body: Box::new(GetLsn {
                unit: config.unit.clone(),
                service: config.service.clone(),
                replica: config.replicas.0[1].clone(),
            }),
        })
        .await;
        config.replicas.0[0].current_role = Secondary;
        config.replicas.0[2].current_role = Primary;
        let epoch = config.unit.current;
        let update = submit(activate(
            new.clone(),
            config,
            ReplicaDeactivationInfo {
                epoch,
                catchup_lsn: 8,
            },
        ))
        .await;
        let ra::Effect::UpdateConfiguration {
            body, local, flags, ..
        } = &update[0].effect
        else {
            panic!("missing RAP retry")
        };
        let reply = submit(ra::Command::CompleteConfiguration(Box::new(
            ra::ConfigurationCompletion {
                unit: body.unit.clone(),
                local: *local.clone(),
                replicas: body.replicas.clone(),
                flags: *flags,
                error: 0,
            },
        )))
        .await;
        let ra::Effect::PeerActivateReply { target, body } = &reply[0].effect else {
            panic!("missing activation reply")
        };
        assert_eq!(target, &new);
        node.receipts.push_back(local_response(
            1,
            ra::Effect::PeerActivateReply {
                target: old,
                body: body.clone(),
            },
        ));
        node.receipts
            .push_back(local_response(2, reply[0].effect.clone()));
        let mut adapter = Adapter::default();
        for _ in 0..2 {
            adapter
                .advance_with_peer(&mut node, None, Some(&sender), Some(&new))
                .await
                .unwrap();
        }
        assert!(adapter.peer_replies().is_empty());
        let frame = peer
            .receive(crate::control::wire::deadline())
            .await
            .unwrap()
            .unwrap();
        let (ack, generation) = decode_activate_reply(&frame.message).unwrap();
        assert_eq!(generation, header);
        assert_eq!(ack.unit.current, epoch);
        assert_eq!(ack.replica.current_role, Secondary);
        sender.close().await.unwrap();
        peer.close().await.unwrap();
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn closed_peer_configuration_replies_revalidate_epoch_but_echo_the_requested_instance() {
        let (sender, peer) = links(true).await;
        let header = sender.generation();
        let (mut node, store) = control_node(header.number.clone()).await;
        node.bind_peer(sender.remote().clone()).unwrap();
        let mut old = AddInstance::default();
        old.unit.id.guid.0 = [1; 16];
        old.unit.consistency.id = old.unit.id.clone();
        old.service.stateful = true;
        old.service.partitions = 1;
        old.service.target = 1;
        old.service.minimum = 1;
        old.replica.id = 10;
        old.replica.instance = 20;
        let wait = Duration::from_secs(3);
        node.ra
            .submit(ra::Command::DeleteReplica {
                body: Box::new(DeleteReplica::new(old.clone(), false)),
                source: NodeInstance::default(),
                generation: header.clone(),
            })
            .unwrap()
            .wait(wait)
            .await
            .unwrap();
        node.ra.take_effects();
        let mut adapter = Adapter::default();
        old.unit.target = 1;
        old.unit.minimum = 1;
        old.replica.instance -= 1;
        for (epoch, activate) in [(11, true), (11, false), (12, true), (12, false)] {
            old.unit.current.configuration = epoch;
            let configuration = Configuration {
                unit: old.unit.clone(),
                service: old.service.clone(),
                replicas: ObjectArray(vec![
                    Replica {
                        node: sender.remote().clone(),
                        id: 30,
                        instance: 40,
                        current_role: NativeReplicaRole::Primary,
                        ..Default::default()
                    },
                    old.replica.clone(),
                ]),
            };
            let command = if activate {
                ra::Command::Activate {
                    source: sender.remote().clone(),
                    generation: header.clone(),
                    body: Box::new(Activate {
                        configuration,
                        deactivation: Default::default(),
                    }),
                }
            } else {
                ra::Command::Deactivate {
                    source: sender.remote().clone(),
                    generation: header.clone(),
                    body: Box::new(Deactivate {
                        configuration,
                        force: false,
                        deactivation: Default::default(),
                    }),
                }
            };
            node.ra.submit(command).unwrap().wait(wait).await.unwrap();
            node.drive().unwrap();
        }
        adapter.capture(&mut node);
        assert_eq!(adapter.peer_replies().len(), 4);
        for _ in 0..4 {
            adapter
                .advance_with_peer(&mut node, None, Some(&sender), Some(sender.remote()))
                .await
                .unwrap();
        }
        assert!(adapter.peer_replies().is_empty());
        for decode in [decode_activate_reply, decode_deactivate_reply] {
            let frame = peer
                .receive(crate::control::wire::deadline())
                .await
                .unwrap()
                .unwrap();
            let (reply, generation) = decode(&frame.message).unwrap();
            assert_eq!(generation, header);
            assert_eq!(reply.unit.current.configuration, 12);
            assert_eq!(reply.replica, old.replica);
        }
        assert_eq!(
            node.snapshot([1; 16])
                .committed
                .unwrap()
                .body
                .replica
                .instance,
            20
        );
        sender.close().await.unwrap();
        peer.close().await.unwrap();
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn adapter_uses_ra_send_generation_even_when_peer_link_is_ahead() {
        let (sender, peer) = links(true).await;
        let expected = sender.generation();
        let (mut node, store) = control_node(expected.number.clone()).await;
        let mut newer = expected.clone();
        newer.number.generation += 1;
        sender.advance_generation(&newer);
        let mut adapter = Adapter::default();
        node.receipts.push_back(local_response(
            1,
            ra::Effect::PeerCreateReplica {
                target: sender.remote().clone(),
                body: Box::default(),
            },
        ));
        adapter
            .advance_with_peer(&mut node, None, Some(&sender), Some(sender.remote()))
            .await
            .unwrap();
        let incoming = peer
            .receive(crate::control::wire::deadline())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            decode_create_replica(&incoming.message).unwrap().1,
            expected
        );
        assert_eq!(sender.generation(), newer);
        sender.close().await.unwrap();
        peer.close().await.unwrap();
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn encoding_failure_retains_the_original_rap_effect_without_a_failed_write_receipt() {
        let (mut node, store) = control_node(GenerationNumber::default()).await;
        let dispatch = |operation| ra::Dispatched {
            operation,
            entity: [1; 16],
            effect: ra::Effect::RuntimeOpen {
                token: operation,
                body: Arc::new(AddInstance::default()),
                registration: ra::RuntimeRegistration::default(),
                flags: NativeProxyFlags::ABORT,
            },
        };
        for (source, expected) in [
            (
                furpc::CodecError::resource_limit("encoded body bytes"),
                Error::Capacity,
            ),
            (
                furpc::CodecError::invalid_payload("invalid RAP payload"),
                Error::Protocol,
            ),
        ] {
            node.effects.push_back(dispatch(8));
            assert_eq!(
                node.complete_send(
                    dispatch(7),
                    None,
                    Err(furpc::Error::Codec {
                        phase: "encode",
                        source,
                    }),
                ),
                Err(expected)
            );
            assert!(node.take_effect_receipts().is_empty());
            assert!(node.route.is_none());
            assert_eq!(node.effects.len(), 2);
            let original = node.effects.pop_front().unwrap();
            assert_eq!(original.operation, 7);
            assert!(matches!(
                original.effect,
                ra::Effect::RuntimeOpen {
                    token: 7,
                    flags: NativeProxyFlags::ABORT,
                    ..
                }
            ));
            node.complete_send(original, None, Ok(())).unwrap();
            let later = node.effects.pop_front().unwrap();
            assert_eq!(later.operation, 8);
            node.complete_send(later, None, Err(furpc::Error::Closed))
                .unwrap();
            let receipts = node.take_effect_receipts();
            assert!(matches!(receipts[0].disposition, LocalDisposition::Written));
            assert!(matches!(
                receipts[1].disposition,
                LocalDisposition::WriteFailed
            ));
            assert!(node.effects.is_empty());
        }
        close_control_node(node, store).await;
    }

    #[tokio::test]
    async fn fm_capacity_retains_semantic_ack_and_rejects_unadmitted_generation_before_mutation() {
        use crate::control::{err, wire};
        use furpc::{header, Body, HeaderId, Message};

        let local = Placement {
            node: NodeInstance {
                id: [1; 16],
                instance: 1,
            },
            replica: 10,
            incarnation: 1,
        };
        let fm = NodeInstance {
            id: [2; 16],
            instance: 1,
        };
        let generation = GenerationHeader {
            number: GenerationNumber {
                owner: fm.id,
                generation: 1,
            },
            for_fm_replica: false,
        };
        let store = Arc::new(Store::memory(StoreSettings::default()).await.unwrap());
        let mut node = Node::new(
            Activation::new(Options::new(std::env::temp_dir())).unwrap(),
            store.clone(),
            ra::Admission {
                local_node: local.node.clone(),
                fm_source: fm.clone(),
                generation: generation.number.clone(),
                owner_ready: true,
                node_open: true,
                node_activated: true,
                fabric_upgrading: false,
            },
            ra::Settings::default(),
        )
        .unwrap();
        let ingress = Ingress::new(
            Profile::Stateless,
            true,
            PartitionId::default(),
            fm.clone(),
            local.clone(),
            vec![],
        )
        .unwrap();
        let without = |message: &Message, id: HeaderId| {
            let mut builder = Message::builder().body(message.body().clone());
            for header in message
                .headers()
                .records()
                .filter(|header| header.id() != id)
            {
                builder = builder.append_header(header.to_owned());
            }
            builder.build().unwrap()
        };
        let activation =
            node_activate_request_message(&NodeActivateRequest::default(), &generation).unwrap();
        let missing_actor = without(&activation, header::ACTOR);
        assert_eq!(
            ingress.fm(&mut node, &missing_actor, true).err().unwrap(),
            "new lifecycle intent is not admitted during shutdown"
        );
        assert_eq!(
            ingress.fm(&mut node, &missing_actor, false).err().unwrap(),
            err(decode_node_activate_request(&missing_actor).unwrap_err())
        );
        let missing_generation = without(&missing_actor, HeaderId::new(GENERATION_HEADER).unwrap());
        assert_eq!(
            ingress
                .fm(&mut node, &missing_generation, true)
                .err()
                .unwrap(),
            "missing FM generation"
        );
        let mut builder = Message::builder().body(Body::from_bytes(vec![0xff]).unwrap());
        for header in missing_generation.headers().records() {
            builder = builder.append_header(header.to_owned());
        }
        let malformed = builder.build().unwrap();
        assert_eq!(
            ingress.fm(&mut node, &malformed, true).err().unwrap(),
            wire::predecode(&malformed).unwrap_err()
        );
        let reconfiguration =
            do_reconfiguration_message(&DoReconfiguration::default(), &generation).unwrap();
        let missing_actor = without(&reconfiguration, header::ACTOR);
        assert_eq!(
            ingress.fm(&mut node, &missing_actor, false).err().unwrap(),
            "DoReconfiguration requires a replicated stateful profile"
        );
        assert_eq!(node.pending_commands(), 0);
        let mut foreign = AddInstance::default();
        foreign.unit.id.guid.0[0] = 1;
        let message = add_instance_message(&foreign, &generation).unwrap();
        assert!(
            matches!(ingress.fm(&mut node, &message, false), Err(error) if error.contains("partition is outside"))
        );
        foreign.unit.id = PartitionId::default();
        foreign.replica.node = NodeInstance {
            id: [1; 16],
            instance: 1,
        };
        foreign.replica.id = 11;
        foreign.replica.instance = 1;
        let message = add_instance_message(&foreign, &generation).unwrap();
        assert!(
            matches!(ingress.fm(&mut node, &message, false), Err(error) if error.contains("initial replica is outside"))
        );
        assert_eq!(node.pending_commands(), 0);
        let reply = service_type_enabled_reply_message(
            &ServiceTypeUpdateReply { sequence: 1 },
            &generation,
        )
        .unwrap();
        for _ in 0..32 {
            assert!(matches!(
                ingress.fm(&mut node, &reply, false).unwrap(),
                Admission::Submitted(None)
            ));
        }
        let body = ServiceTypeNotification::default();
        let acknowledgement = service_type_notification_reply_message(&body, &generation).unwrap();
        let (sender, receiver) = fm_links(&local.node, &fm, &generation).await;
        sender.send(acknowledgement.clone()).await.unwrap();
        let mut incoming = receiver
            .receive_checked(wire::deadline())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            ingress
                .fm_incoming(&mut node, &receiver, &incoming, false)
                .unwrap(),
            Admission::Retained
        ));
        incoming.message = Message::builder()
            .body(Body::from_bytes(vec![0xff]).unwrap())
            .build()
            .unwrap();
        assert!(matches!(
            ingress
                .fm_incoming(&mut node, &receiver, &incoming, false)
                .unwrap(),
            Admission::Retained
        ));
        assert_eq!(node.pending_commands(), 32);
        for case in 0..3 {
            let mut foreign = generation.clone();
            match case {
                0 => foreign.number.generation -= 1,
                1 => foreign.number.owner = [0; 16],
                _ => foreign.for_fm_replica = true,
            }
            let invalid = service_type_notification_reply_message(&body, &foreign).unwrap();
            assert!(ingress.fm(&mut node, &invalid, false).is_err());
        }
        for owner_only in [false, true] {
            let mut higher = generation.clone();
            if owner_only {
                higher.number.owner = [99; 16];
            } else {
                higher.number.generation += 1;
            }
            let valid = service_type_notification_reply_message(&body, &higher).unwrap();
            assert!(matches!(
                ingress.fm(&mut node, &valid, false).unwrap(),
                Admission::Retained
            ));
        }
        assert_eq!(node.pending_commands(), 32);
        drain_control(&mut node).await;
        match ingress
            .fm_incoming(&mut node, &receiver, &incoming, false)
            .unwrap()
        {
            Admission::Submitted(Some((_, SemanticAck::Notification(actual)))) => {
                assert_eq!(actual, body)
            }
            _ => panic!("retry must admit the original semantic acknowledgement"),
        }
        drain_control(&mut node).await;
        receiver.close().await.unwrap();
        sender.close().await.unwrap();
        assert!(node.terminate().unwrap());
        node.close_executor(Duration::from_secs(3)).await.unwrap();
        assert!(store.close().await.unwrap().is_clean());
    }
}
