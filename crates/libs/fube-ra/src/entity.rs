//! Bounded entity/node execution, not full RA/Federation or a durable outbox.
//! Stateless native messages and separate trusted-local volatile Idle lifecycle.
//!
//! One owned supervisor hosts bounded per-entity workers independently of caller
//! runtimes. Native source grounding: EntityState/LockedEntityPtr, EntityMap and
//! EntityJobItem; see the catalog's selected stateless decision/test tables.
use crate::protocol::*;
use crate::protocol::{NativeReplicaRole, NativeReplicaState};
use fube_core::protocol::NativeProxyFlags;
use fube_ra_store::{self as store, KeyValueStore, Output, Record, RecordId, Request};
use fubst::serde::{from_slice, to_vec};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::sync::{mpsc, watch, Notify};
#[path = "lifecycle.rs"]
mod lifecycle;
pub use lifecycle::*;
#[path = "notification.rs"]
mod notification;
pub use notification::{
    compare_service_types, native_upper_unit, NotificationClock, ServiceTypeEntry,
};
#[path = "opening.rs"]
mod opening;
pub use opening::*;
#[path = "description.rs"]
mod description;
pub use description::ServiceDescriptionCompletion;
#[path = "config.rs"]
mod config;
pub use config::*;
#[path = "node_coordination.rs"]
mod node_coordination;
pub use node_coordination::NodeActivationInfo;
#[path = "upgrade.rs"]
mod upgrade;
pub use upgrade::*;
#[path = "operations.rs"]
mod operations;
pub use operations::*;
#[path = "reporting.rs"]
mod reporting;
pub use reporting::*;
#[path = "endpoint_publish.rs"]
mod endpoint_publish;
pub use endpoint_publish::EndpointPublishState;
#[path = "hosting_events.rs"]
mod hosting_events;
pub use hosting_events::*;
#[path = "generation.rs"]
mod generation;
pub use generation::{
    FmReplicaCheck, FmSession, GenerationState, GenerationUpdateOutcome, LfumInventory,
};
#[path = "replica_upload.rs"]
mod replica_upload;
pub use replica_upload::{
    ActivationWork, InitialDiscovery, MixedDiscovery, ReplicaUploadStatus, StandbyBuildAction,
    StandbyDelete, StandbyDeleteStage, StandbyDiscovery, StandbyLoad, StandbyPrimaryAction,
    StandbyRebuildAction, StandbyRegistration,
};
#[path = "admission.rs"]
mod admission;
pub use admission::{FmAdmission, FmAuthority, FmMessage};
#[path = "peer.rs"]
mod peer;
#[path = "persisted_failover.rs"]
mod persisted_failover;
#[path = "persisted_primary.rs"]
mod persisted_primary;
#[path = "persisted_quorum.rs"]
mod persisted_quorum;
#[path = "reconfiguration.rs"]
mod reconfiguration;
#[path = "swap.rs"]
mod swap;
pub use peer::{
    completed_primary_change, completed_primary_failover, BuildCompletion, PeerCreation,
    RemoteBuild, RemoteIdle, RemoteRemoval, RemovalCompletion,
};
pub use reconfiguration::{
    replica_replacement_metadata, retired_configuration, secondary_removal_in_progress,
    secondary_service, ConfigurationCompletion, ConfigurationStage, Reconfiguration,
};
pub use swap::{ForcedDeactivation, PrimarySwap, ProgressQuery, RedirectEvidence, SwapStage};

pub type EntityId = [u8; 16];
const FM_SERVICE_ID: EntityId = 1u128.to_be_bytes();
const SUBMISSION_OVERHEAD: usize = 256;
pub type Result<T> = std::result::Result<T, Failure>;
pub const RA_NOT_READY: i64 = -2_147_017_447;
pub const SERVICE_TYPE_NOT_REGISTERED: i64 = -2_147_017_448;
pub const MAX_CONFIGURATION_REPLICAS: usize = 64;

/// Extra constraints for a fresh persisted local Primary, not a reopen request.
pub fn valid_persisted_primary(body: &AddInstance) -> bool {
    valid_persisted_open(body, 1) && body.replica.current_role == NativeReplicaRole::Primary
}

/// Stable persisted 1/1 inventory, including a completed StandBy promotion.
pub fn ready_persisted_singleton(body: &AddInstance) -> bool {
    ready_persisted(body, 1)
        && body.replica.current_role == NativeReplicaRole::Primary
        && !body.replica.service_endpoint.is_empty()
}

/// Before Existing Open the replication address is empty. After Open it
/// identifies StandBy, never a service endpoint or a vote.
pub fn reopening_singleton(body: &AddInstance) -> bool {
    let replica = &body.replica;
    let previous = body.unit.previous;
    valid_persisted_replica(body, 1)
        && replica.current_role == NativeReplicaRole::Primary
        && replica.previous_role == NativeReplicaRole::None
        && replica.state == NativeReplicaState::StandBy
        && replica.up
        && replica.service_endpoint.is_empty()
        && replica.version == body.service.version
        && (previous == Epoch::default()
            || (previous.data_loss == body.unit.current.data_loss
                && previous.configuration.checked_add(0x1_0000_0001)
                    == Some(body.unit.current.configuration)))
}

pub fn validate_reopen_promotion(body: &AddInstance, request: &DoReconfiguration) -> Result<()> {
    if !reopening_singleton(body) || body.replica.replication_endpoint.is_empty() {
        return Err(Failure::Admission("promotion before StandBy"));
    }
    persisted_primary::validate_intent(body, request)?;
    let mut expected = body.replica.clone();
    expected.previous_role = NativeReplicaRole::Primary;
    expected.state = NativeReplicaState::InBuild;
    expected.replication_endpoint.clear();
    if request.configuration.replicas.0[0] != expected {
        return Err(Failure::Admission("expected an identity-only promotion"));
    }
    Ok(())
}

fn ready_persisted(body: &AddInstance, target: i32) -> bool {
    let replica = &body.replica;
    body.service.persisted
        && body.service.stateful
        && body.service.target == target
        && body.service.minimum == 1
        && body.unit.target == target
        && body.unit.minimum == 1
        && body.unit.previous == Epoch::default()
        && replica.instance < i64::MAX
        && replica.previous_role == NativeReplicaRole::None
        && replica.state == NativeReplicaState::Ready
        && replica.up
        && replica.version == body.service.version
        && !replica.replication_endpoint.is_empty()
}

pub fn ready_persisted_secondary(body: &AddInstance) -> bool {
    ready_persisted(body, 2)
        && body.replica.current_role == NativeReplicaRole::Secondary
        && body.replica.service_endpoint.is_empty()
}

pub fn ready_persisted_pair(body: &AddInstance) -> bool {
    ready_persisted_secondary(body)
        || (ready_persisted(body, 2)
            && body.replica.current_role == NativeReplicaRole::Primary
            && !body.replica.service_endpoint.is_empty())
}

/// Same-CC Secondary after its Idle Open, before activation.
pub fn interrupted_secondary(body: &AddInstance) -> bool {
    let replica = &body.replica;
    valid_persisted_replica(body, 2)
        && body.unit.previous == body.unit.current
        && body.unit.current != Epoch::default()
        && replica.previous_role == NativeReplicaRole::Secondary
        && replica.current_role == NativeReplicaRole::Idle
        && replica.state == NativeReplicaState::InBuild
        && replica.up
        && replica.version == body.service.version
        && replica.service_endpoint.is_empty()
        && !replica.replication_endpoint.is_empty()
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct PersistedPeer {
    remote: Replica,
    history: ReplicaDeactivationInfo,
    // Supervisor evidence only: the live StandBy is not yet in the E1 row.
    retry_peer: fubst::serde::Trailing<Box<Replica>>,
    unbound_generation: fubst::serde::Trailing<GenerationNumber>,
}

/// Supervisor evidence frozen before a persisted Node is lost.
pub struct ObservedMember<'a> {
    pub local: &'a AddInstance,
    pub peer: &'a PersistedPeer,
    pub rejoin_activation: Option<&'a Activate>,
    pub rejoin_promotion: Option<&'a DoReconfiguration>,
    pub unissued_copy_retry: Option<(&'a FmSession, &'a FailoverUnit)>,
}

pub fn valid_persisted_pair_open(body: &AddInstance) -> bool {
    valid_persisted_open(body, 2)
        && matches!(
            body.replica.current_role,
            NativeReplicaRole::Primary | NativeReplicaRole::Idle
        )
}

pub fn valid_persisted_quorum_open(body: &AddInstance) -> bool {
    valid_persisted_open(body, 3)
        && body.service.partitions == 1
        && body.unit.consistency.kind == NativePartitionKind::Singleton
        && body.unit.id == body.unit.consistency.id
        && body.unit.current != Epoch::default()
        && body.unit.current.configuration >= 0
        && body.unit.current.data_loss >= 0
        && body.replica.previous_role == NativeReplicaRole::None
        && matches!(
            body.replica.current_role,
            NativeReplicaRole::Primary | NativeReplicaRole::Idle
        )
        && body.replica.service_endpoint.is_empty()
        && body.replica.replication_endpoint.is_empty()
}

fn valid_persisted_open(body: &AddInstance, target: i32) -> bool {
    body.unit.previous == Epoch::default() && valid_persisted_replica(body, target)
}

fn valid_persisted_replica(body: &AddInstance, target: i32) -> bool {
    let minimum = if target == 3 { 2 } else { 1 };
    body.service.persisted
        && body.service.stateful
        && body.service.target == target
        && body.unit.target == target
        && body.service.minimum == minimum
        && body.unit.minimum == minimum
        && body.unit.id.guid.0 != FM_SERVICE_ID
        && body.replica.instance < i64::MAX
        && body.replica.first_lsn == -1
        && body.replica.last_lsn == -1
}

pub fn valid_stateful_sizes(service: &Service) -> bool {
    service.minimum >= 1
        && service.target >= service.minimum
        && service.target as usize <= MAX_CONFIGURATION_REPLICAS
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    Admission(&'static str),
    Unsupported(&'static str),
    Capacity,
    Closed,
    Store(store::Error),
    /// Observation is uncertain, not rollback or permission to replace a worker.
    Unknown,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    Applied,
    IgnoredStale,
    IgnoredPending,
    IgnoredNotReady,
    HostingMatchedNoWork,
    HostingReopenRequired,
    HostingOpenRetryRequired,
    HostingCloseRetryRequired,
    HostingRuntimeCloseRequired,
    HostingHostCrashRequired,
    HostingStatusProcessed,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    Pending,
    Unknown,
    Complete(Result<Disposition>),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TicketObservation {
    Status(Status),
    OwnerLost,
}
#[derive(Clone)]
pub struct Ticket {
    pub id: u64,
    receiver: watch::Receiver<Status>,
}
impl Ticket {
    pub fn observation(&self) -> TicketObservation {
        self.observe_ownership(|| {})
    }
    fn observe_ownership(&self, between: impl FnOnce()) -> TicketObservation {
        let first = self.status();
        between();
        if matches!(first, Status::Complete(_)) {
            return TicketObservation::Status(first);
        }
        if self.owner_closed() {
            // Completion publication precedes sender destruction. Once closed,
            // the final watch value is stable; never classify from a stale
            // Pending sample taken before that publication.
            let final_status = self.status();
            if matches!(final_status, Status::Complete(_)) {
                TicketObservation::Status(final_status)
            } else {
                TicketObservation::OwnerLost
            }
        } else {
            TicketObservation::Status(first)
        }
    }
    /// Sender loss is terminal ownership loss, not a living store-unknown fence.
    /// Check Complete status first: ordinary completed tickets also close.
    pub fn owner_closed(&self) -> bool {
        self.receiver.has_changed().is_err()
    }
    pub fn status(&self) -> Status {
        self.receiver.borrow().clone()
    }

    /// Finite caller observation. Cancellation never owns/retracts accepted work.
    pub async fn wait(&self, budget: Duration) -> Result<Disposition> {
        self.observe(budget, false).await
    }
    /// Continue observing the same accepted work after an unknown report.
    pub async fn resolve(&self, budget: Duration) -> Result<Disposition> {
        self.observe(budget, true).await
    }
    async fn observe(&self, budget: Duration, resolve: bool) -> Result<Disposition> {
        let mut receiver = self.receiver.clone();
        tokio::time::timeout(budget, async {
            loop {
                match receiver.borrow().clone() {
                    Status::Complete(result) => return result,
                    Status::Unknown if !resolve => return Err(Failure::Unknown),
                    _ => {}
                }
                receiver.changed().await.map_err(|_| Failure::Unknown)?;
            }
        })
        .await
        .map_err(|_| Failure::Unknown)?
    }
}

#[derive(Clone)]
pub struct ConsumerLifetime {
    accepting: Arc<AtomicBool>,
}
impl ConsumerLifetime {
    /// Cloned executor handles share a lifetime; a restarted executor never does.
    pub fn belongs_to(&self, executor: &Executor) -> bool {
        Arc::ptr_eq(
            &self.accepting,
            &executor.shared.consumer_lifetime.accepting,
        )
    }

    /// Read-only, lock-free and terminal: this incarnation is never reenabled.
    pub fn is_accepting(&self) -> bool {
        self.accepting.load(Ordering::SeqCst)
    }
}

/// Trusted configured-session admission, additional to native fields.
/// This is not cryptographic source authentication or Federation membership.
#[derive(Debug, Clone)]
pub struct Admission {
    pub local_node: NodeInstance,
    pub fm_source: NodeInstance,
    pub generation: GenerationNumber,
    pub owner_ready: bool,
    pub node_open: bool,
    pub node_activated: bool,
    pub fabric_upgrading: bool,
}

/// Trusted deployment and surviving ordinary FM. `local` is the initial
/// incarnation at creation, or the last incarnation known to FM on restart.
#[derive(Debug, Clone)]
pub struct RestartBinding {
    pub deployment: String,
    pub local: NodeInstance,
    pub fm: FmSession,
}

/// A single fixed, bound SQLite inventory awaiting activation by its ordinary FM.
pub struct PersistedReopen {
    discovery: StandbyDiscovery,
    store: store::Store,
    id: EntityId,
    former_primary: bool,
    interrupted_rejoin: Option<Box<Replica>>,
}

/// Profiles for the separate volatile handoff protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestartProfile {
    Stateless,
    VolatileSingleton,
    VolatileSecondary(SecondaryRestart),
}

/// Session-only successor identity, not a recovered runtime or membership.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SecondaryRestart {
    pub primary: NodeInstance,
    pub secondary: NodeInstance,
    /// Completed removal or promotion, not the failed Node's historical FT.
    pub survivor_epoch: Epoch,
    pub replica: i64,
    pub instance: i64,
    /// Admission that completed with this destination already down.
    pub dropped_admission: fubst::serde::Trailing<Epoch>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartSession {
    pub profile: RestartProfile,
    pub id: u128,
}

impl RestartSession {
    pub fn stateless(id: u128) -> Self {
        Self {
            profile: RestartProfile::Stateless,
            id,
        }
    }
}

/// Last confirmed FM progress when the supervisor fenced a pre-admission child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestartProgress {
    BeforeNodeUp,
    AwaitingInventory,
    AwaitingRemoval,
    AwaitingProfile,
    BindingPeers,
}

#[derive(Debug, Clone)]
pub struct Settings {
    /// Fresh persisted 2/1 build profile with one pre-bound peer.
    pub persisted_pair: bool,
    /// Fresh 3/2 admission with two pre-bound peers, not pair recovery.
    pub persisted_quorum: bool,
    /// Local lifecycle capability only; never enables FM or peer persisted admission.
    pub persisted_local_primary: bool,
    /// Rust execution-profile capability, not a native dynamic property.
    pub allow_active_replica_delete: bool,
    pub max_entities: usize,
    pub max_outstanding: usize,
    pub max_command_bytes: usize,
    pub max_queued_bytes: usize,
    pub max_effects: usize,
    pub resolution_poll: Duration,
    pub close_warning: u64,
    pub delete_drop: u64,
    pub close_drop: u64,
    pub registration_warning: u64,
    pub registration_drop: u64,
    /// Outstanding acquired-result obligations retained even across recreation.
    pub max_registration_lookups: usize,
    pub max_service_types: usize,
    pub notification_batch_count: usize,
    pub notification_batch_bytes: usize,
    pub notification_node_ms: u64,
    pub notification_type_ms: u64,
    pub notification_retry_ms: u64,
    pub remote_replica_progress_query_wait_ms: u32,
    pub open_retry: RetryPolicy,
    pub open_registration: RetryPolicy,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            persisted_pair: false,
            persisted_quorum: false,
            persisted_local_primary: false,
            allow_active_replica_delete: false,
            max_entities: 32,
            max_outstanding: 64,
            max_command_bytes: 256 * 1024,
            max_queued_bytes: 8 * 1024 * 1024,
            max_effects: 64,
            resolution_poll: Duration::from_millis(20),
            close_warning: 10,
            delete_drop: 40,
            close_drop: 40320,
            registration_warning: 240,
            registration_drop: 1920,
            max_registration_lookups: 64,
            max_service_types: 64,
            notification_batch_count: 100,
            notification_batch_bytes: 256 * 1024,
            notification_node_ms: 5_000,
            notification_type_ms: 45_000,
            notification_retry_ms: 30_000,
            remote_replica_progress_query_wait_ms: 30_000,
            open_retry: RetryPolicy::open(),
            open_registration: RetryPolicy::registration(),
        }
    }
}
impl Settings {
    fn validate(&self) -> Result<()> {
        if (self.persisted_pair && self.persisted_local_primary)
            || (self.persisted_quorum && (self.persisted_pair || self.persisted_local_primary))
        {
            return Err(Failure::Admission("conflicting persisted profiles"));
        }
        if self.max_entities == 0
            || self.max_entities > 1024
            || self.max_outstanding == 0
            || self.max_outstanding > 65536
            || self.max_command_bytes == 0
            || self.max_command_bytes > 4 * 1024 * 1024
            || self.max_queued_bytes == 0
            || self.max_queued_bytes > 64 * 1024 * 1024
            || self.max_effects == 0
            || self.max_effects > 65536
            || self.resolution_poll.is_zero()
            || self.resolution_poll > Duration::from_secs(60)
            || self.max_registration_lookups == 0
            || self.max_registration_lookups > 65536
            || self.max_service_types == 0
            || self.max_service_types > 65536
            || self.notification_batch_bytes == 0
            || self.notification_batch_bytes > 4 * 1024 * 1024
        {
            return Err(Failure::Admission("invalid finite executor settings"));
        }
        Ok(())
    }
}

/// Result supplied by a trusted future Hosting/RAP adapter (tests supply it now).
/// It does not itself grant application authority.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenCompletion {
    pub unit: FailoverUnit,
    pub replica: Replica,
    pub error: i64,
    pub flags: NativeProxyFlags,
    pub detail: ProxyErrorDetail,
}
/// Trusted intake provenance, independent of the sender's current identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconfigurationOrigin {
    Fm,
    Peer,
}

pub enum Command {
    GetLsn {
        body: Box<GetLsn>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    GetLsnReply {
        body: Box<GetLsnReply>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    CompleteStatus(Box<ConfigurationCompletion>),
    CompleteStandbyStatus(Box<ConfigurationCompletion>),
    CompleteCancelCatchup(Box<ConfigurationCompletion>),
    ProxyEndpoint(Box<AddInstance>),
    EndpointReply {
        body: Box<AddInstanceReply>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    Deactivate {
        body: Box<Deactivate>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    DeactivateReply {
        body: Box<DeactivateReply>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    DoReconfiguration {
        origin: ReconfigurationOrigin,
        body: Box<DoReconfiguration>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    Activate {
        body: Box<Activate>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    ActivateReply {
        body: Box<ActivateReply>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    CompleteConfiguration(Box<ConfigurationCompletion>),
    CompleteRole {
        body: Box<ConfigurationCompletion>,
        cancel: bool,
        interface: NativeInterfaceName,
    },
    RetryConfiguration(PartitionId),
    HostingServiceTypeStatus {
        service_type: ServiceType,
        sequence: u64,
        enabled: bool,
    },
    CaptureServiceTypeStatus,
    CleanupServiceTypeStatus,
    ServiceTypeStatusReply {
        enabled: bool,
        body: ServiceTypeUpdateReply,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    ReportLoad(Box<ReportLoad>),
    NodeActivate {
        body: NodeActivateRequest,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    NodeDeactivate {
        body: NodeDeactivateRequest,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    CheckNodeDeactivation {
        sequence: i64,
    },
    NodeUpdateService {
        body: Box<NodeUpdateServiceRequest>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    CloseForNodeDeactivation {
        unit: PartitionId,
        sequence: i64,
    },
    UpdateServiceForNode {
        unit: PartitionId,
        work: u64,
        body: Box<NodeUpdateServiceRequest>,
    },
    #[cfg(feature = "qualification")]
    QualificationTerminate(PartitionId),
    Add {
        body: Box<AddInstance>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    AddPrimary {
        body: Box<AddPrimary>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    AddReplica {
        body: Box<AddReplica>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    RemoveReplica {
        body: Box<RemoveReplica>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    CreateReplica {
        body: Box<CreateReplica>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    /// Trusted local authorization to open a learner, not FM AddReplica.
    CreateRemoteIdle {
        unit: PartitionId,
        replica: Replica,
    },
    /// Trusted local authorization to copy into the opened original peer Idle.
    BuildRemoteIdle(PartitionId),
    CompleteBuild(Box<BuildCompletion>),
    /// Terminal Primary-side Idle removal, not destination DeleteReplica.
    RemoveRemoteIdle(PartitionId),
    CompleteRemoval(Box<RemovalCompletion>),
    CreateReplicaReply {
        body: Box<CreateReplicaReply>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    /// Trusted local volatile Idle Open, not AddPrimary/CreateReplica network admission.
    OpenLocalStateful(Box<AddInstance>),
    /// Trusted local fresh 1/1 Primary Open, not promotion or FM AddPrimary admission.
    OpenLocalPrimary(Box<AddInstance>),
    CompleteOpen(Box<OpenCompletion>),
    CompleteReopen(Box<OpenCompletion>),
    /// Explicit new retry work, not an automatic duplicate dispatch.
    RetryOpen(PartitionId),
    Remove {
        body: Box<RemoveInstance>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    DeleteReplica {
        body: Box<DeleteReplica>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    ReplicaUpReply {
        body: Box<ReplicaUp>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    Registered(Box<RegistrationCompletion>),
    CompleteClose(Box<CloseCompletion>),
    /// One-way RAP report, not the client ReportFault request.
    ReportFault(Box<ProxyFault>),
    HostDown(Box<HostDown>),
    /// Trusted local lifecycle authorization, not an FM network request.
    CloseLocal {
        unit: PartitionId,
        mode: CloseMode,
    },
    /// Terminal local Node teardown, not replica Drop or a restart command.
    ReleaseStandbyUsage {
        unit: PartitionId,
        acquisition: u64,
    },
    HostingRegistered(Box<HostingRegistered>),
    HostingRuntimeClosed(Box<HostingRuntimeClosed>),
    HostingHostClosed(Box<HostingHostClosed>),
    RetryClose(PartitionId),
    RetryReport(PartitionId),
    /// Honor pending Add-carried RAP description work; not an FM replacement retry.
    RetryServiceDescription(PartitionId),
    CompleteServiceDescription(Box<ServiceDescriptionCompletion>),
    /// Explicit BGM Request, independent of the periodic retry timer.
    RequestServiceTypeWork,
    /// Honor RequestServiceTypeWork's obligation; capture before simulated send.
    CaptureServiceTypeWork {
        work: u64,
    },
    /// Record the send and complete the same captured pass, even for an empty body.
    CompleteServiceTypeWork {
        work: u64,
    },
    /// Honor the currently armed periodic retry timer.
    ServiceTypeRetryTimer {
        timer: u64,
    },
    /// Native BackgroundWorkManagerWithRetry::SetTimer, not a work request.
    SetServiceTypeRetryTimer,
    ServiceTypeReply {
        body: Box<ServiceTypeNotification>,
        source: NodeInstance,
        generation: GenerationHeader,
    },
}
#[derive(Serialize, Deserialize)]
struct HostingTypeStatus {
    id: ServiceType,
    sequence: u64,
    enabled: bool,
}

enum Kind {
    ClientFault(Arc<std::sync::OnceLock<ClientReportFaultReply>>),
    UpgradeReplica,
    CheckFmReplica(generation::FmReplicaJob),
    GetLfum {
        upload: u64,
    },
    MissingGetLsn {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    GetLsn {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    GetLsnReply {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    CompleteStatus,
    CompleteStandbyStatus,
    CompleteCancelCatchup(NativeInterfaceName),
    ProxyEndpoint,
    EndpointReply {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    Deactivate {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    DeactivateReply {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    DoReconfiguration {
        origin: ReconfigurationOrigin,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    Activate {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    ActivateReply {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    CompleteConfiguration(NativeInterfaceName),
    RetryConfiguration,
    RemoveReplica {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    AddReplica {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    CreateReplica {
        source: NodeInstance,
        generation: GenerationHeader,
        deactivation: ReplicaDeactivationInfo,
    },
    CreateRemoteIdle,
    BuildRemoteIdle,
    CompleteBuild,
    RemoveRemoteIdle,
    CompleteRemoval,
    CreateReplicaReply {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    HostingServiceTypeStatus,
    CaptureServiceTypeStatus,
    CleanupServiceTypeStatus,
    ServiceTypeStatusReply {
        enabled: bool,
        source: NodeInstance,
        generation: GenerationHeader,
    },
    ReportLoad,
    NodeActivate {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    NodeDeactivate {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    CheckNodeDeactivation,
    NodeUpdateService {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    CloseForNodeDeactivation,
    UpdateServiceForNode {
        work: u64,
    },
    #[cfg(feature = "qualification")]
    QualificationTerminate,
    Add {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    AddPrimary {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    OpenLocalStateful,
    OpenLocalPrimary,
    Complete,
    CompleteReopen,
    Retry,
    Remove {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    DeleteReplica {
        source: NodeInstance,
        generation: GenerationHeader,
    },
    ReplicaUpReply {
        source: NodeInstance,
        generation: GenerationHeader,
        initial: bool,
    },
    Registered,
    CompleteClose,
    ReportFault,
    HostDown,
    LocalClose,
    ReleaseStandbyUsage(u64),
    HostingRegistered,
    HostingRuntimeClosed,
    HostingHostClosed,
    RetryClose,
    RetryReport,
    RetryServiceDescription,
    CompleteServiceDescription,
    NotificationRequest,
    NotificationCapture,
    NotificationComplete,
    NotificationTimer,
    NotificationSetTimer,
    NotificationReply {
        source: NodeInstance,
        generation: GenerationHeader,
    },
}
impl Kind {
    fn node_work(&self) -> bool {
        matches!(
            self,
            Self::HostingServiceTypeStatus
                | Self::MissingGetLsn { .. }
                | Self::CaptureServiceTypeStatus
                | Self::CleanupServiceTypeStatus
                | Self::ServiceTypeStatusReply { .. }
                | Self::ReportLoad
                | Self::NodeActivate { .. }
                | Self::NodeDeactivate { .. }
                | Self::CheckNodeDeactivation
                | Self::NodeUpdateService { .. }
                | Self::NotificationRequest
                | Self::NotificationCapture
                | Self::NotificationComplete
                | Self::NotificationTimer
                | Self::NotificationSetTimer
                | Self::NotificationReply { .. }
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub enum Phase {
    Opening = 0,
    /// Open FT, not serving authority. Includes InBuild Idle and Down StandBy.
    Ready = 1,
    Closing = 2,
    Closed = 3,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairRecoveryStage {
    Status,
    GetLsn,
    Catchup,
    OpenIdle,
    RemoveIdle,
    Build,
    ConfirmBuild,
    Refresh,
    Deactivate,
    Activate,
    Secondary,
    End,
}
#[derive(Debug, Clone, PartialEq)]
pub struct EntityState {
    pub body: Arc<AddInstance>,
    /// Admitted creation package, distinct from Hosting's selected version.
    /// Reconstructed from the fixed service version on persisted reopen.
    pub requested_version: VersionInstance,
    /// Original reply responsibility survives async registration/Open and retries.
    /// Session-only: persisted reopen does not restore reply responsibility.
    pub fm_primary: bool,
    /// A closed inventory slot, never a live peer creation or Primary.
    pub recovered_secondary: Option<SecondaryRestart>,
    /// Native FM Primary deactivation info, including the dropped tombstone sentinel.
    pub primary_deactivation: Option<(Epoch, i64)>,
    /// The peer still owns the old history until it confirms Phase 3.
    pub unconfirmed_peer_history: Option<ReplicaDeactivationInfo>,
    pair_recovery: Option<Box<replica_upload::PairRecovery>>,
    /// Session-only original peer responsibility; never restored by metadata.
    pub peer_creation: Option<PeerCreation>,
    /// Session-only remote Open/build observations, never active membership.
    pub remote_idles: Vec<RemoteIdle>,
    /// Session-only phase ownership; persisted descriptions cannot restore authority.
    pub reconfiguration: Option<Reconfiguration>,
    pub swap: Option<PrimarySwap>,
    pub progress_query: Option<ProgressQuery>,
    pub forced_deactivation: Option<ForcedDeactivation>,
    /// Committed replica-store view, independent of retained operation history.
    pub configuration: Option<Configuration>,
    /// IC roles survive independently of subsequent CC descriptions.
    pub intermediate_configuration: Option<Configuration>,
    pub phase: Phase,
    pub open_token: u64,
    /// Volatile retry bookkeeping; not a native disk record or durable outbox.
    pub retry_attempts: u64,
    pub open_failures: u64,
    pub role_failures: u64,
    pub role_error: Option<i64>,
    /// Separately owned package usage, retained across opening host crashes.
    pub usage: Option<u64>,
    pub last_retry_error: i64,
    pub runtime: Option<RuntimeRegistration>,
    pub close_mode: Option<CloseMode>,
    pub close_token: u64,
    pub local_deleted: bool,
    pub cleanup_pending: bool,
    pub close_failures: u64,
    pub registration_failures: u64,
    pub close_warning: bool,
    pub registration_warning: bool,
    pub fm_stage: FmStage,
    pub report_sequence: u64,
    /// Volatile RAP obligation, independent of FM Add reply and cleared by Close.
    pub service_description_pending: bool,
    /// lookup ID -> (owning lifecycle token, close rather than open lookup).
    /// Consumed once by Registered; callback replay acquires no second reference.
    pub registration_lookups: BTreeMap<u64, (u64, bool)>,
}
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub committed: Option<Arc<EntityState>>,
    pub fenced: bool,
}
#[derive(Debug, Clone, PartialEq)]
pub enum Effect {
    ChangeConfiguration(Box<Configuration>),
    DataLossReport(Box<Configuration>),
    PeerContinueSwap {
        target: NodeInstance,
        body: Box<DoReconfiguration>,
    },
    PeerGetLsn {
        target: NodeInstance,
        body: Box<GetLsn>,
    },
    PeerGetLsnReply {
        target: NodeInstance,
        body: Box<GetLsnReply>,
    },
    QueryReplicaStatus {
        body: Arc<AddInstance>,
        registration: RuntimeRegistration,
    },
    CancelCatchupReplicaSet {
        body: Arc<AddInstance>,
        registration: RuntimeRegistration,
    },
    AcknowledgeEndpoint {
        body: Arc<AddInstance>,
        registration: RuntimeRegistration,
    },
    ReplicaEndpointUpdated(Box<AddInstance>),
    PeerDeactivate {
        target: NodeInstance,
        body: Box<Deactivate>,
    },
    PeerDeactivateReply {
        target: NodeInstance,
        body: Box<DeactivateReply>,
    },
    DoReconfigurationReply(ConfigurationReply),
    PeerActivate {
        target: NodeInstance,
        body: Box<Activate>,
    },
    PeerActivateReply {
        target: NodeInstance,
        body: Box<ActivateReply>,
    },
    UpdateConfiguration {
        body: Box<Configuration>,
        local: Box<Replica>,
        flags: NativeProxyFlags,
        registration: RuntimeRegistration,
    },
    AddReplicaReply(AddReplicaReply),
    RemoveReplicaReply(RemoveReplicaReply),
    RemoveIdle {
        body: Arc<AddInstance>,
        replica: Box<Replica>,
        registration: RuntimeRegistration,
    },
    BuildIdle {
        body: Arc<AddInstance>,
        replica: Box<Replica>,
        registration: RuntimeRegistration,
    },
    PeerCreateReplica {
        target: NodeInstance,
        body: Box<CreateReplica>,
    },
    PeerCreateReplicaReply {
        target: NodeInstance,
        body: Box<CreateReplicaReply>,
    },
    ServiceTypeStatusWork,
    ServiceTypeStatus {
        enabled: bool,
        body: Box<ServiceTypeUpdate>,
    },
    ReportLoad(Box<ReportLoad>),
    NodeActivateReply(NodeActivateReply),
    NodeDeactivateReply(NodeDeactivateReply),
    NodeUpdateServiceReply(NodeUpdateServiceReply),
    NodeDeactivateUnits {
        sequence: i64,
        units: Vec<EntityId>,
    },
    ArmNodeDeactivationCheck {
        sequence: i64,
        after_ticks: i64,
    },
    NodeUpdateServiceUnits {
        work: u64,
        body: Box<NodeUpdateServiceRequest>,
        units: Vec<EntityId>,
    },
    /// Resolve service-type registration. RAP Open may run only after Registered
    /// has published RuntimeOpen for this token.
    Open {
        token: u64,
        lookup: u64,
        body: Arc<AddInstance>,
        /// None requests a new usage lease; Some retains this existing lease.
        usage: Option<u64>,
    },
    Reply(Box<AddInstanceReply>),
    PrimaryReply(Box<AddPrimaryReply>),
    /// Local observation only; never serialize this as AddInstance/CreateReplicaReply.
    LocalStatefulOpenReply(Box<AddInstanceReply>),
    /// Retained Down or terminal reporting for local-only stateful profiles.
    StatefulClosePending {
        body: Arc<AddInstance>,
        mode: CloseMode,
    },
    /// Legacy gated observation; enabled closed AddPrimary sends ReplicaUp directly.
    StatefulDroppedPending(Arc<AddPrimary>),
    RuntimeOpen {
        token: u64,
        body: Arc<AddInstance>,
        registration: RuntimeRegistration,
        flags: NativeProxyFlags,
    },
    Close {
        token: u64,
        body: Arc<AddInstance>,
        registration: RuntimeRegistration,
        flags: NativeProxyFlags,
    },
    /// Owned original-session RAP obligation, independent of the node/FM reply.
    /// The captured body remains sendable even if a subsequent Close clears pending.
    UpdateServiceDescription {
        body: Arc<AddInstance>,
        registration: RuntimeRegistration,
    },
    FindRegistration {
        token: u64,
        lookup: u64,
        body: Arc<AddInstance>,
        usage: Option<u64>,
    },
    TerminateHost {
        registration: RuntimeRegistration,
    },
    ReleaseRegistration(RuntimeRegistration),
    Health(HealthEvent),
    RequestReportRetry,
    ReplicaUp(Box<ReplicaUp>),
    RemoveReply(Box<RemoveInstanceReply>),
    DeleteReplicaReply(Box<DeleteReplicaReply>),
    /// Zero enqueues immediately; otherwise arm the BGM's remaining-delay timer.
    RequestServiceTypeWork {
        work: u64,
        after_ticks: i64,
    },
    /// This owned old body may still be sent after replacement/removal. Always
    /// complete this work ID once, including when body is None (native count=0).
    ServiceTypeWorkCaptured {
        work: u64,
        body: Option<Box<ServiceTypeNotification>>,
    },
    /// Separate one-shot periodic timer. i64::MAX is native TimeSpan::MaxValue
    /// (disabled); zero/negative configuration due-times have been clamped to 1.
    ArmServiceTypeRetry {
        timer: u64,
        after_ticks: i64,
    },
    CancelServiceTypeRetry {
        timer: u64,
    },
    ReleaseUsage {
        acquisition: u64,
    },
    OpeningHealth(Box<OpeningHealthReport>),
}
impl Effect {
    /// Per-replica report obligations, distinct from node-wide type notifications.
    pub fn is_replica_reporting(&self) -> bool {
        matches!(
            self,
            Self::RequestReportRetry
                | Self::ReplicaUp(_)
                | Self::StatefulClosePending { .. }
                | Self::StatefulDroppedPending(_)
        )
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct Dispatched {
    pub operation: u64,
    pub entity: EntityId,
    pub effect: Effect,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Statistics {
    pub accepted: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub outstanding: usize,
    pub queued_bytes: usize,
    pub effects: usize,
}
#[derive(Default)]
struct View {
    upgrades: upgrade::Table,
    reporting: reporting::Reports,
    peers: Vec<NodeInstance>,
    recovery_peer: Option<replica_upload::PairBinding>,
    persisted_failover: Option<persisted_failover::Loss>,
    quorum_loss: Option<persisted_quorum::Loss>,
    persisted_return: Option<persisted_failover::Return>,
    former_primary: bool,
    interrupted_rejoin: Option<Box<Replica>>,
    generations: GenerationState,
    fmm_generations: GenerationState,
    generations_touched: bool,
    lfum: BTreeMap<u64, generation::LfumSnapshot>,
    lfum_sequence: u64,
    statuses: Option<LocalStatusConsumer>,
    entities: BTreeMap<EntityId, Snapshot>,
    effects: VecDeque<Dispatched>,
    stats: Statistics,
    reserved_effects: usize,
    accepting: bool,
    activation_seeded: bool,
    uploads: replica_upload::InitialUploads,
    notification: notification::Coordinator,
    node: node_coordination::Coordinator,
}

fn completed(view: &mut View, disposition: Disposition) -> Result<Ticket> {
    let id = view
        .stats
        .accepted
        .checked_add(1)
        .ok_or(Failure::Capacity)?;
    view.stats.accepted = id;
    view.stats.succeeded += 1;
    let (_, receiver) = watch::channel(Status::Complete(Ok(disposition)));
    Ok(Ticket { id, receiver })
}

struct Shared {
    local_node: NodeInstance,
    initially_ready: bool,
    node_open: bool,
    fabric_upgrading: bool,
    fm_authority: Arc<dyn FmAuthority>,
    fmm_source: Option<NodeInstance>,
    consumer_lifetime: ConsumerLifetime,
    view: Mutex<View>,
    settings: Settings,
    config: Arc<NativeConfig>,
    notification_clock: Arc<dyn NotificationClock>,
    shutdown: Notify,
    #[cfg(test)]
    resolution_polls: std::sync::atomic::AtomicUsize,
}
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}
struct Submission {
    id: u64,
    entity: EntityId,
    kind: Kind,
    bytes: Box<[u8]>,
    charge: usize,
    reserved_effects: usize,
    result: watch::Sender<Status>,
}

/// Cloneable admission/observation handle. Dropping every handle closes admission
/// and drains accepted work; unknown work may retain its supervisor indefinitely.
#[derive(Clone)]
pub struct Executor {
    shared: Arc<Shared>,
    sender: mpsc::Sender<Submission>,
    closed: watch::Receiver<Option<Result<Statistics>>>,
}
impl Executor {
    pub fn new(
        store: Arc<dyn KeyValueStore>,
        admission: Admission,
        settings: Settings,
    ) -> Result<Self> {
        Self::new_with_clock(store, admission, settings, notification::native_clock())
    }

    pub fn new_with_clock(
        store: Arc<dyn KeyValueStore>,
        admission: Admission,
        settings: Settings,
        notification_clock: Arc<dyn NotificationClock>,
    ) -> Result<Self> {
        let fm_authority = Arc::new(admission.fm_source.clone());
        Self::new_with_extensions(
            store,
            admission,
            settings,
            notification_clock,
            fm_authority,
            None,
        )
    }

    pub fn new_with_fm_authority(
        store: Arc<dyn KeyValueStore>,
        admission: Admission,
        settings: Settings,
        fm_authority: Arc<dyn FmAuthority>,
    ) -> Result<Self> {
        Self::new_with_extensions(
            store,
            admission,
            settings,
            notification::native_clock(),
            fm_authority,
            None,
        )
    }

    /// Opt in to a fixed FMM generation and startup session, not live FMM control or Hosting.
    pub fn new_with_fmm_session(
        store: Arc<dyn KeyValueStore>,
        admission: Admission,
        settings: Settings,
        fmm: FmSession,
    ) -> Result<Self> {
        let fm_authority = Arc::new(admission.fm_source.clone());
        Self::new_with_extensions(
            store,
            admission,
            settings,
            notification::native_clock(),
            fm_authority,
            Some(fmm),
        )
    }

    fn new_with_extensions(
        store: Arc<dyn KeyValueStore>,
        admission: Admission,
        settings: Settings,
        notification_clock: Arc<dyn NotificationClock>,
        fm_authority: Arc<dyn FmAuthority>,
        fmm: Option<FmSession>,
    ) -> Result<Self> {
        settings.validate()?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| Failure::Admission("cannot create owned executor runtime"))?;
        let (sender, receiver) = mpsc::channel(settings.max_outstanding);
        let (done, closed) = watch::channel(None);
        let shared = Arc::new(Shared {
            local_node: admission.local_node.clone(),
            initially_ready: admission.owner_ready,
            node_open: admission.node_open,
            fabric_upgrading: admission.fabric_upgrading,
            fm_authority,
            fmm_source: fmm.as_ref().map(|session| session.source.clone()),
            consumer_lifetime: ConsumerLifetime {
                accepting: Arc::new(AtomicBool::new(true)),
            },
            config: Arc::new(NativeConfig::new(&settings)),
            notification_clock: notification_clock.clone(),
            view: Mutex::new(View {
                reporting: reporting::Reports::new(notification_clock.now_ticks()),
                generations: GenerationState::seeded(admission.generation.clone()),
                fmm_generations: fmm.map_or_else(GenerationState::default, |session| {
                    GenerationState::seeded(session.generation)
                }),
                statuses: Some(LocalStatusConsumer::new(
                    settings.max_service_types,
                    settings.max_command_bytes,
                )?),
                accepting: true,
                node: node_coordination::Coordinator::new(admission.node_activated),
                ..View::default()
            }),
            settings,
            shutdown: Notify::new(),
            #[cfg(test)]
            resolution_polls: std::sync::atomic::AtomicUsize::new(0),
        });
        let owned = shared.clone();
        std::thread::Builder::new()
            .name("ra-entities".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    runtime.block_on(supervise(owned.clone(), receiver, store, admission))
                }))
                .unwrap_or(Err(Failure::Unknown));
                // Fence new composition admission even if the following view
                // publication itself encounters a poisoned worker mutex.
                owned
                    .consumer_lifetime
                    .accepting
                    .store(false, Ordering::SeqCst);
                let mut view = lock(&owned.view);
                view.accepting = false;
                if result.is_err() {
                    for entry in view.entities.values_mut() {
                        entry.fenced = true;
                    }
                }
                drop(view);
                done.send_replace(Some(result));
            })
            .map_err(|_| Failure::Admission("cannot start owned executor"))?;
        Ok(Self {
            shared,
            sender,
            closed,
        })
    }

    pub fn submit(&self, command: Command) -> Result<Ticket> {
        let (entity, kind, bytes) = match command {
            Command::HostingServiceTypeStatus {
                service_type,
                sequence,
                enabled,
            } => (
                [0; 16],
                Kind::HostingServiceTypeStatus,
                to_vec(&HostingTypeStatus {
                    id: service_type,
                    sequence,
                    enabled,
                }),
            ),
            Command::CaptureServiceTypeStatus => {
                ([0; 16], Kind::CaptureServiceTypeStatus, to_vec(&0u64))
            }
            Command::CleanupServiceTypeStatus => {
                ([0; 16], Kind::CleanupServiceTypeStatus, to_vec(&0u64))
            }
            Command::ServiceTypeStatusReply {
                enabled,
                body,
                source,
                generation,
            } => (
                [0; 16],
                Kind::ServiceTypeStatusReply {
                    enabled,
                    source,
                    generation,
                },
                to_vec(&body),
            ),
            Command::ReportLoad(body) => ([0; 16], Kind::ReportLoad, to_vec(&body)),
            Command::NodeActivate {
                body,
                source,
                generation,
            } => (
                [0; 16],
                Kind::NodeActivate { source, generation },
                to_vec(&body),
            ),
            Command::NodeDeactivate {
                body,
                source,
                generation,
            } => (
                [0; 16],
                Kind::NodeDeactivate { source, generation },
                to_vec(&body),
            ),
            Command::CheckNodeDeactivation { sequence } => {
                ([0; 16], Kind::CheckNodeDeactivation, to_vec(&sequence))
            }
            Command::NodeUpdateService {
                body,
                source,
                generation,
            } => (
                [0; 16],
                Kind::NodeUpdateService { source, generation },
                to_vec(&body),
            ),
            Command::CloseForNodeDeactivation { unit, sequence } => (
                unit.guid.0,
                Kind::CloseForNodeDeactivation,
                to_vec(&sequence),
            ),
            Command::UpdateServiceForNode { unit, work, body } => (
                unit.guid.0,
                Kind::UpdateServiceForNode { work },
                to_vec(&body),
            ),
            #[cfg(feature = "qualification")]
            Command::QualificationTerminate(unit) => {
                (unit.guid.0, Kind::QualificationTerminate, to_vec(&unit))
            }
            Command::Add {
                body,
                source,
                generation,
            } => {
                let entity = body.unit.id.guid.0;
                (entity, Kind::Add { source, generation }, to_vec(&body))
            }
            Command::AddPrimary {
                body,
                source,
                generation,
            } => (
                body.unit.id.guid.0,
                Kind::AddPrimary { source, generation },
                to_vec(&body),
            ),
            Command::GetLsn {
                body,
                source,
                generation,
            } => (
                body.unit.id.guid.0,
                Kind::GetLsn { source, generation },
                to_vec(&body),
            ),
            Command::GetLsnReply {
                body,
                source,
                generation,
            } => (
                body.replica.unit.id.guid.0,
                Kind::GetLsnReply { source, generation },
                to_vec(&body),
            ),
            Command::CompleteStatus(body) => {
                (body.unit.id.guid.0, Kind::CompleteStatus, to_vec(&body))
            }
            Command::CompleteStandbyStatus(body) => (
                body.unit.id.guid.0,
                Kind::CompleteStandbyStatus,
                to_vec(&body),
            ),
            Command::CompleteCancelCatchup(body) => (
                body.unit.id.guid.0,
                Kind::CompleteCancelCatchup(NativeInterfaceName::Invalid),
                to_vec(&body),
            ),
            Command::ProxyEndpoint(body) => {
                (body.unit.id.guid.0, Kind::ProxyEndpoint, to_vec(&body))
            }
            Command::EndpointReply {
                body,
                source,
                generation,
            } => (
                body.unit.id.guid.0,
                Kind::EndpointReply { source, generation },
                to_vec(&body),
            ),
            Command::Deactivate {
                body,
                source,
                generation,
            } => (
                body.configuration.unit.id.guid.0,
                Kind::Deactivate { source, generation },
                to_vec(&body),
            ),
            Command::DeactivateReply {
                body,
                source,
                generation,
            } => (
                body.unit.id.guid.0,
                Kind::DeactivateReply { source, generation },
                to_vec(&body),
            ),
            Command::DoReconfiguration {
                origin,
                body,
                source,
                generation,
            } => (
                body.configuration.unit.id.guid.0,
                Kind::DoReconfiguration {
                    origin,
                    source,
                    generation,
                },
                to_vec(&body),
            ),
            Command::Activate {
                body,
                source,
                generation,
            } => (
                body.configuration.unit.id.guid.0,
                Kind::Activate { source, generation },
                to_vec(&body),
            ),
            Command::ActivateReply {
                body,
                source,
                generation,
            } => (
                body.unit.id.guid.0,
                Kind::ActivateReply { source, generation },
                to_vec(&body),
            ),
            Command::CompleteConfiguration(body) => (
                body.unit.id.guid.0,
                Kind::CompleteConfiguration(NativeInterfaceName::Invalid),
                to_vec(&body),
            ),
            Command::CompleteRole {
                body,
                cancel,
                interface,
            } => (
                body.unit.id.guid.0,
                if cancel {
                    Kind::CompleteCancelCatchup(interface)
                } else {
                    Kind::CompleteConfiguration(interface)
                },
                to_vec(&body),
            ),
            Command::RetryConfiguration(unit) => {
                (unit.guid.0, Kind::RetryConfiguration, to_vec(&unit))
            }
            Command::AddReplica {
                body,
                source,
                generation,
            } => (
                body.unit.id.guid.0,
                Kind::AddReplica { source, generation },
                to_vec(&body),
            ),
            Command::RemoveReplica {
                body,
                source,
                generation,
            } => (
                body.unit.id.guid.0,
                Kind::RemoveReplica { source, generation },
                to_vec(&body),
            ),
            Command::CreateReplica {
                body,
                source,
                generation,
            } => (
                body.replica.0.unit.id.guid.0,
                Kind::CreateReplica {
                    source,
                    generation,
                    deactivation: body.deactivation.clone(),
                },
                to_vec(&body.replica.0),
            ),
            Command::CreateRemoteIdle { unit, replica } => {
                (unit.guid.0, Kind::CreateRemoteIdle, to_vec(&replica))
            }
            Command::BuildRemoteIdle(unit) => (unit.guid.0, Kind::BuildRemoteIdle, to_vec(&unit)),
            Command::CompleteBuild(body) => {
                (body.unit.id.guid.0, Kind::CompleteBuild, to_vec(&body))
            }
            Command::RemoveRemoteIdle(unit) => (unit.guid.0, Kind::RemoveRemoteIdle, to_vec(&unit)),
            Command::CompleteRemoval(body) => {
                (body.unit.id.guid.0, Kind::CompleteRemoval, to_vec(&body))
            }
            Command::CreateReplicaReply {
                body,
                source,
                generation,
            } => (
                body.unit.id.guid.0,
                Kind::CreateReplicaReply { source, generation },
                to_vec(&body),
            ),
            Command::CompleteOpen(body) => (body.unit.id.guid.0, Kind::Complete, to_vec(&body)),
            Command::CompleteReopen(body) => {
                (body.unit.id.guid.0, Kind::CompleteReopen, to_vec(&body))
            }
            Command::OpenLocalStateful(body) => {
                (body.unit.id.guid.0, Kind::OpenLocalStateful, to_vec(&body))
            }
            Command::OpenLocalPrimary(body) => {
                (body.unit.id.guid.0, Kind::OpenLocalPrimary, to_vec(&body))
            }
            Command::RetryOpen(unit) => (unit.guid.0, Kind::Retry, to_vec(&unit)),
            Command::Remove {
                body,
                source,
                generation,
            } => (
                body.replica.0.unit.id.guid.0,
                Kind::Remove { source, generation },
                to_vec(&body),
            ),
            Command::DeleteReplica {
                body,
                source,
                generation,
            } => (
                body.replica.0.unit.id.guid.0,
                Kind::DeleteReplica { source, generation },
                to_vec(&body),
            ),
            Command::ReplicaUpReply {
                body,
                source,
                generation,
            } => {
                let mut view = lock(&self.shared.view);
                if body.from_fmm != generation.for_fm_replica {
                    return Err(Failure::Admission("ReplicaUpReply owner mismatch"));
                }
                if view
                    .uploads
                    .get(generation.owner())
                    .is_some_and(|upload| upload.handles(&body))
                {
                    return self.submit_upload_reply(&mut view, *body, source, generation);
                }
                if body.last || body.replicas.0.len() + body.dropped.0.len() != 1 {
                    return Err(Failure::Unsupported(
                        "only one-FT non-last ReplicaUpReply is enabled",
                    ));
                }
                let info = body
                    .replicas
                    .0
                    .first()
                    .or_else(|| body.dropped.0.first())
                    .unwrap();
                if body.from_fmm {
                    if info.unit.id.guid.0 != FM_SERVICE_ID
                        || view.uploads.get(Owner::Fmm).is_none()
                    {
                        return Err(Failure::Admission(
                            "FMM reply requires the acknowledged FM service owner",
                        ));
                    }
                    if self.shared.admit_reporting(&source, &generation, &view)?
                        == FmAdmission::Stale
                        || !view.entities.contains_key(&FM_SERVICE_ID)
                    {
                        return completed(&mut view, Disposition::IgnoredStale);
                    }
                } else if info.unit.id.guid.0 == FM_SERVICE_ID && self.shared.fmm_source.is_some() {
                    return Err(Failure::Admission("FM service replica requires FMM"));
                }
                return self.enqueue_locked(
                    info.unit.id.guid.0,
                    Kind::ReplicaUpReply {
                        source,
                        generation,
                        initial: false,
                    },
                    to_vec(&body),
                    &mut view,
                );
            }
            Command::Registered(mut body) => {
                let mut view = lock(&self.shared.view);
                view.upgrades.check_registration(&mut body);
                return self.enqueue_locked(
                    body.unit.guid.0,
                    Kind::Registered,
                    to_vec(&body),
                    &mut view,
                );
            }
            Command::CompleteClose(body) => {
                (body.unit.id.guid.0, Kind::CompleteClose, to_vec(&body))
            }
            Command::ReportFault(body) => (body.unit.guid.0, Kind::ReportFault, to_vec(&body)),
            Command::HostDown(body) => (body.unit.guid.0, Kind::HostDown, to_vec(&body)),
            Command::CloseLocal { unit, mode } => (
                unit.guid.0,
                Kind::LocalClose,
                to_vec(&lifecycle::LocalCloseRequest { unit, mode }),
            ),
            Command::ReleaseStandbyUsage { unit, acquisition } => (
                unit.guid.0,
                Kind::ReleaseStandbyUsage(acquisition),
                to_vec(&unit),
            ),
            Command::HostingRegistered(body) => {
                (body.unit.guid.0, Kind::HostingRegistered, to_vec(&body))
            }
            Command::HostingRuntimeClosed(body) => {
                (body.unit.guid.0, Kind::HostingRuntimeClosed, to_vec(&body))
            }
            Command::HostingHostClosed(body) => {
                (body.unit.guid.0, Kind::HostingHostClosed, to_vec(&body))
            }
            Command::RetryClose(unit) => (unit.guid.0, Kind::RetryClose, to_vec(&unit)),
            Command::RetryReport(unit) => (unit.guid.0, Kind::RetryReport, to_vec(&unit)),
            Command::RetryServiceDescription(unit) => {
                (unit.guid.0, Kind::RetryServiceDescription, to_vec(&unit))
            }
            Command::CompleteServiceDescription(body) => (
                body.unit.id.guid.0,
                Kind::CompleteServiceDescription,
                to_vec(&body),
            ),
            Command::RequestServiceTypeWork => ([0; 16], Kind::NotificationRequest, to_vec(&0_u64)),
            Command::CaptureServiceTypeWork { work } => {
                ([0; 16], Kind::NotificationCapture, to_vec(&work))
            }
            Command::CompleteServiceTypeWork { work } => {
                ([0; 16], Kind::NotificationComplete, to_vec(&work))
            }
            Command::ServiceTypeRetryTimer { timer } => {
                ([0; 16], Kind::NotificationTimer, to_vec(&timer))
            }
            Command::SetServiceTypeRetryTimer => {
                ([0; 16], Kind::NotificationSetTimer, to_vec(&0_u64))
            }
            Command::ServiceTypeReply {
                body,
                source,
                generation,
            } => (
                [0; 16],
                Kind::NotificationReply { source, generation },
                to_vec(&body),
            ),
        };
        let mut view = lock(&self.shared.view);
        self.enqueue_locked(entity, kind, bytes, &mut view)
    }

    fn enqueue_locked(
        &self,
        entity: EntityId,
        kind: Kind,
        bytes: fubst::Result<Vec<u8>>,
        view: &mut View,
    ) -> Result<Ticket> {
        // A previously deleted Secondary still owes the fresh empty final upload.
        if matches!(kind, Kind::CreateReplica { .. })
            && view
                .entities
                .get(&entity)
                .and_then(|s| s.committed.as_ref())
                .is_some_and(|s| s.recovered_secondary.is_some())
            && view
                .uploads
                .get(Owner::Fm)
                .is_none_or(|upload| upload.status() != ReplicaUploadStatus::Complete)
        {
            return Err(Failure::Admission("Secondary inventory is not reconciled"));
        }
        // The lock orders absence against the first Create. Never consume an
        // entity/worker slot for a query on a cleaned-up FT.
        let kind = match kind {
            Kind::GetLsn { source, generation } if !view.entities.contains_key(&entity) => {
                Kind::MissingGetLsn { source, generation }
            }
            other => other,
        };
        // Add may report a closed replica then return StaleRequest. Lifecycle
        // commands may release, clear warnings, report health, schedule FM work
        // and reply. Bounds are checked again before any persistence/effects.
        let reserved_effects = match &kind {
            // Add can capture update + Close (or duplicate reply), but cannot
            // release resources synchronously. Down StandBy rejects fresh Open.
            Kind::Add { .. }
            | Kind::AddPrimary { .. }
            | Kind::CreateReplica { .. }
            | Kind::OpenLocalStateful
            | Kind::OpenLocalPrimary => 2,
            Kind::Retry
            | Kind::ReleaseStandbyUsage(_)
            | Kind::RetryReport
            | Kind::RetryServiceDescription
            | Kind::CheckFmReplica(_) => 1,
            Kind::CompleteServiceDescription | Kind::GetLfum { .. } => 0,
            Kind::HostingRegistered | Kind::HostingRuntimeClosed | Kind::HostingHostClosed => 8,
            Kind::NodeDeactivate { .. } => 3,
            Kind::CheckNodeDeactivation => self.shared.settings.max_entities + 1,
            Kind::DoReconfiguration { .. }
            | Kind::CompleteConfiguration(_)
            | Kind::ActivateReply { .. }
            | Kind::DeactivateReply { .. }
            | Kind::CompleteStatus
            | Kind::CompleteStandbyStatus
            | Kind::GetLsnReply { .. }
            | Kind::RetryConfiguration => (view.peers.len() + 1).max(8),
            kind if kind.node_work() => 2,
            _ => 8,
        };
        let node_work = kind.node_work();
        let bytes = bytes
            .map_err(|_| Failure::Admission("unsupported/oversized native shape"))?
            .into_boxed_slice();
        let settings = &self.shared.settings;
        if bytes.len() > settings.max_command_bytes {
            return Err(Failure::Capacity);
        }
        let charge = bytes.len() + SUBMISSION_OVERHEAD;
        if !view.accepting {
            return Err(Failure::Closed);
        }
        // Keep the reported closed lifetime stable until its metadata ACK
        // commits. Unrelated FTs and read-only generation snapshots can run.
        if !node_work
            && !matches!(kind, Kind::GetLfum { .. } | Kind::CheckFmReplica(_))
            && view.uploads.pending(&entity)
        {
            return Err(Failure::Capacity);
        }
        let new_entity = !node_work && !view.entities.contains_key(&entity);
        if new_entity
            && matches!(
                kind,
                Kind::ReportFault
                    | Kind::CompleteCancelCatchup(_)
                    | Kind::GetLsnReply { .. }
                    | Kind::Activate { .. }
                    | Kind::ActivateReply { .. }
                    | Kind::Deactivate { .. }
                    | Kind::DeactivateReply { .. }
            )
        {
            return completed(view, Disposition::IgnoredStale);
        }
        if new_entity
            && matches!(
                kind,
                Kind::AddReplica { .. }
                    | Kind::RemoveReplica { .. }
                    | Kind::DoReconfiguration { .. }
            )
        {
            return Err(Failure::Admission(
                "replica command requires an existing FT",
            ));
        }
        if view.stats.outstanding >= settings.max_outstanding
            || view.stats.queued_bytes + charge > settings.max_queued_bytes
            || view.effects.len() + view.reserved_effects + reserved_effects > settings.max_effects
            || (new_entity && view.entities.len() >= settings.max_entities)
            || view.stats.accepted == u64::MAX
        {
            return Err(Failure::Capacity);
        }
        let id = view.stats.accepted + 1;
        let (result, receiver) = watch::channel(Status::Pending);
        let work = Submission {
            id,
            entity,
            kind,
            bytes,
            charge,
            reserved_effects,
            result,
        };
        // Reservation and enqueue are atomic with all other submitters.
        self.sender.try_send(work).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Failure::Capacity,
            mpsc::error::TrySendError::Closed(_) => Failure::Closed,
        })?;
        if !node_work {
            view.entities.entry(entity).or_default();
        }
        view.stats.accepted = id;
        view.stats.outstanding += 1;
        view.stats.queued_bytes += charge;
        view.reserved_effects += reserved_effects;
        Ok(Ticket { id, receiver })
    }

    pub fn snapshot(&self, entity: EntityId) -> Snapshot {
        lock(&self.shared.view)
            .entities
            .get(&entity)
            .cloned()
            .unwrap_or_default()
    }
    pub fn node_activation(&self) -> NodeActivationInfo {
        lock(&self.shared.view).node.activation
    }
    pub fn fmm_node_activation(&self) -> Option<NodeActivationInfo> {
        self.shared.fmm_source.as_ref()?;
        Some(lock(&self.shared.view).node.fmm_activation)
    }
    pub fn pending_node_deactivation(&self) -> Option<i64> {
        lock(&self.shared.view).node.pending_deactivation()
    }
    pub fn has_service_type_status(&self) -> bool {
        lock(&self.shared.view)
            .statuses
            .as_ref()
            .is_some_and(|state| !state.pending().is_empty())
    }
    pub fn seed_fresh_node_activation(&self, info: NodeActivationInfo) -> Result<()> {
        let mut view = lock(&self.shared.view);
        if !view.accepting
            || !view.entities.is_empty()
            || view.activation_seeded
            || view.uploads.get(Owner::Fmm).is_some()
            || view.generations_touched
            || view.stats.accepted != 0
        {
            return Err(Failure::Unsupported(
                "nonempty node activation bootstrap is gated",
            ));
        }
        view.node.activation = info;
        view.activation_seeded = true;
        Ok(())
    }
    /// Bounded current routing inventory; the serialized worker still performs
    /// final committed-state validation after this potentially stale snapshot.
    pub fn entity_ids(&self) -> Vec<EntityId> {
        lock(&self.shared.view).entities.keys().copied().collect()
    }
    pub fn consumer_lifetime(&self) -> ConsumerLifetime {
        self.shared.consumer_lifetime.clone()
    }
    pub fn terminal_result(&self) -> Option<Result<Statistics>> {
        self.closed.borrow().clone()
    }
    pub fn statistics(&self) -> Statistics {
        lock(&self.shared.view).stats.clone()
    }
    pub fn config(&self) -> Arc<NativeConfig> {
        self.shared.config.clone()
    }
    pub fn service_types(&self) -> Vec<ServiceTypeEntry> {
        lock(&self.shared.view).notification.snapshot()
    }
    /// Transfer each dispatched action once. Sending/ack/retry policy is separate.
    pub fn take_effects(&self) -> Vec<Dispatched> {
        let mut view = lock(&self.shared.view);
        let effects = view.effects.drain(..).collect();
        view.stats.effects = 0;
        effects
    }
    /// Transfer only pre-reserved downstream slots; the remainder retains its
    /// original RA budget and ownership. No effects are skipped or re-created.
    pub fn take_effects_up_to(&self, count: usize) -> Vec<Dispatched> {
        let mut view = lock(&self.shared.view);
        let count = count.min(view.effects.len());
        let effects = view.effects.drain(..count).collect();
        view.stats.effects = view.effects.len();
        effects
    }
    pub fn closed_cleanly(&self) -> bool {
        matches!(&*self.closed.borrow(), Some(Ok(_)))
    }

    /// Close only this executor, not the caller-owned shared store.
    pub async fn close(&self, budget: Duration) -> Result<Statistics> {
        self.stop_admission();
        let mut receiver = self.closed.clone();
        tokio::time::timeout(budget, async {
            loop {
                if let Some(result) = receiver.borrow().clone() {
                    return result;
                }
                receiver.changed().await.map_err(|_| Failure::Unknown)?;
            }
        })
        .await
        .map_err(|_| Failure::Unknown)?
    }

    fn stop_admission(&self) {
        self.shared
            .consumer_lifetime
            .accepting
            .store(false, Ordering::SeqCst);
        lock(&self.shared.view).accepting = false;
        self.shared.shutdown.notify_one();
    }
}

async fn supervise(
    shared: Arc<Shared>,
    mut receiver: mpsc::Receiver<Submission>,
    store: Arc<dyn KeyValueStore>,
    admission: Admission,
) -> Result<Statistics> {
    let mut entities = BTreeMap::<EntityId, mpsc::UnboundedSender<Submission>>::new();
    let mut workers = tokio::task::JoinSet::new();
    loop {
        if !lock(&shared.view).accepting {
            receiver.close();
        }
        tokio::select! {
            work = receiver.recv() => {
                let Some(work) = work else { break; };
                if work.kind.node_work() {
                    finish_node(&shared, work, &admission);
                    continue;
                }
                let worker = entities.entry(work.entity).or_insert_with(|| {
                    // This internal channel is bounded by global outstanding count
                    // AND retained-byte admission, held through actual completion.
                    let (sender, receiver) = mpsc::unbounded_channel();
                    let initial = lock(&shared.view).entities[&work.entity].committed.clone();
                    workers.spawn(entity_worker(shared.clone(), receiver, store.clone(), admission.clone(), initial));
                    sender
                });
                if worker.send(work).is_err() { return Err(Failure::Unknown); }
            }
            _ = shared.shutdown.notified() => { receiver.close(); }
            result = workers.join_next(), if !workers.is_empty() => {
                if result.is_some() { return Err(Failure::Unknown); }
            }
        }
    }
    drop(entities); // close each worker after all accepted submissions dispatched
    while let Some(result) = workers.join_next().await {
        result.map_err(|_| Failure::Unknown)?;
    }
    let view = lock(&shared.view);
    if view.stats.outstanding != 0 {
        return Err(Failure::Unknown);
    }
    Ok(view.stats.clone())
}

fn finish_node(shared: &Shared, work: Submission, admission: &Admission) {
    let mut view = lock(&shared.view);
    let mut admission = admission.clone();
    admission.fm_source = shared.fm_authority.source();
    admission.generation = view.generations.receive.clone();
    admission.owner_ready |= view.uploads.get(Owner::Fm).is_some();
    let admission = &admission;
    // Work/byte/effect admission is already reserved. A fallible clock/counter/
    // codec preparation never publishes a partially advanced coordinator.
    let mut notification = view.notification.clone();
    let mut node = view.node.clone();
    let mut statuses = view
        .statuses
        .clone()
        .expect("initialized node status owner");
    statuses.configure_history(&shared.config);
    let mut disposition = Disposition::Applied;
    let admission_result = shared.admit_fm_work(&work.kind, &view);
    let outcome = if let Err(error) = admission_result {
        Err(error)
    } else if admission_result == Ok(Some(FmAdmission::Stale)) {
        disposition = Disposition::IgnoredStale;
        Ok(vec![])
    } else if !admission.owner_ready {
        disposition = Disposition::IgnoredNotReady;
        Ok(vec![])
    } else {
        match &work.kind {
            Kind::MissingGetLsn { source, generation } => swap::inactive_get_lsn(
                &work.bytes,
                source,
                generation,
                None,
                admission,
                &view.peers,
            )
            .map(|reply| {
                disposition = reply.disposition;
                reply.effects
            }),
            Kind::HostingServiceTypeStatus => from_slice::<HostingTypeStatus>(&work.bytes)
                .map_err(|_| Failure::Admission("invalid Hosting type status"))
                .and_then(
                    |HostingTypeStatus {
                         id,
                         sequence,
                         enabled,
                     }| {
                        let previous = statuses.message_sequence();
                        let result = statuses.consume(
                            id,
                            sequence,
                            enabled,
                            admission.owner_ready,
                            shared.notification_clock.now_ticks(),
                        )?;
                        disposition = result;
                        Ok(if statuses.message_sequence() != previous {
                            vec![Effect::ServiceTypeStatusWork]
                        } else {
                            vec![]
                        })
                    },
                ),
            Kind::CaptureServiceTypeStatus => statuses.capture().map(|body| {
                body.map_or_else(Vec::new, |(enabled, body)| {
                    vec![Effect::ServiceTypeStatus {
                        enabled,
                        body: Box::new(body),
                    }]
                })
            }),
            Kind::CleanupServiceTypeStatus => statuses
                .cleanup(shared.notification_clock.now_ticks())
                .map(|_| vec![]),
            Kind::CheckNodeDeactivation => from_slice::<i64>(&work.bytes)
                .map_err(|_| Failure::Admission("invalid node deactivation monitor"))
                .map(|sequence| {
                    node.check(
                        sequence,
                        &view.entities,
                        shared.notification_clock.now_ticks(),
                        &shared.config,
                    )
                }),
            Kind::ServiceTypeStatusReply {
                enabled,
                source,
                generation,
            } => node_coordination::admit(source, generation, admission).and_then(|ready| {
                if !ready {
                    disposition = Disposition::IgnoredStale;
                    return Ok(vec![]);
                }
                let body: ServiceTypeUpdateReply = from_slice(&work.bytes)
                    .map_err(|_| Failure::Admission("invalid type status reply"))?;
                if !statuses.acknowledge(*enabled, body.sequence) {
                    disposition = Disposition::IgnoredStale;
                }
                Ok(vec![])
            }),
            Kind::ReportLoad => from_slice::<ReportLoad>(&work.bytes)
                .map_err(|_| Failure::Admission("invalid RAP load report"))
                .and_then(|body| {
                    if !body.legacy.0.is_empty()
                        || body.reports.0.is_empty()
                        || body.reports.0.iter().any(|report| {
                            view.entities.get(&report.partition.0).is_none_or(|entry| {
                                entry.committed.as_ref().is_none_or(|state| {
                                    entry.fenced
                                        || state.runtime.is_none()
                                        || state.body.service.name != report.service
                                        || state.body.service.stateful != report.stateful
                                })
                            })
                        })
                    {
                        return Err(Failure::Admission(
                            "load report is outside current runtime ownership",
                        ));
                    }
                    Ok(vec![Effect::ReportLoad(Box::new(body))])
                }),
            Kind::NodeActivate { source, generation }
            | Kind::NodeDeactivate { source, generation }
            | Kind::NodeUpdateService { source, generation } => {
                node_coordination::admit(source, generation, admission).and_then(|ready| {
                    if !ready {
                        disposition = Disposition::IgnoredStale;
                        return Ok(vec![]);
                    }
                    match &work.kind {
                        Kind::NodeActivate { .. } | Kind::NodeDeactivate { .. } => {
                            let body: NodeActivationRequest = from_slice(&work.bytes)
                                .map_err(|_| Failure::Admission("invalid node activation body"))?;
                            if body.from_fmm {
                                return Err(Failure::Unsupported("FMM node control is gated"));
                            }
                            if matches!(work.kind, Kind::NodeActivate { .. }) {
                                Ok(node.activate(&body))
                            } else {
                                let units = view.entities.keys().copied().collect();
                                let mut effects = node.deactivate(&body, units);
                                if effects.iter().any(|effect| {
                                    matches!(effect, Effect::NodeDeactivateUnits { .. })
                                }) {
                                    effects.push(Effect::ArmNodeDeactivationCheck {
                                        sequence: body.sequence,
                                        after_ticks: shared
                                            .config
                                            .node(NodeProperty::DeactivationCheckIntervalTicks)
                                            .max(1),
                                    });
                                }
                                Ok(effects)
                            }
                        }
                        Kind::NodeUpdateService { .. } => {
                            let body: NodeUpdateServiceRequest = from_slice(&work.bytes)
                                .map_err(|_| Failure::Admission("invalid node service update"))?;
                            // Include accepted entries whose first commit is private.
                            // Each serialized job rechecks service identity/version.
                            let units = view.entities.keys().copied().collect();
                            node.update_service(
                                work.id,
                                body,
                                units,
                                shared.settings.max_outstanding,
                            )
                        }
                        _ => unreachable!(),
                    }
                })
            }
            Kind::NotificationRequest => {
                notification.request(&shared.config, &*shared.notification_clock)
            }
            Kind::NotificationSetTimer => notification.set_timer(&shared.config),
            Kind::NotificationCapture | Kind::NotificationComplete | Kind::NotificationTimer => {
                from_slice::<u64>(&work.bytes)
                    .map_err(|_| Failure::Admission("invalid notification obligation"))
                    .and_then(|id| match work.kind {
                        Kind::NotificationCapture => notification.capture(
                            id,
                            &shared.settings,
                            &shared.config,
                            &*shared.notification_clock,
                        ),
                        Kind::NotificationComplete => {
                            notification.complete(id, &shared.config, &*shared.notification_clock)
                        }
                        Kind::NotificationTimer => {
                            notification.timer(id, &shared.config, &*shared.notification_clock)
                        }
                        _ => unreachable!(),
                    })
                    .map(|effects| {
                        effects.unwrap_or_else(|| {
                            disposition = Disposition::IgnoredStale;
                            vec![]
                        })
                    })
            }
            Kind::NotificationReply { source, generation } => {
                if source != &admission.fm_source || generation.for_fm_replica {
                    Err(Failure::Admission(
                        "notification requires configured normal FM",
                    ))
                } else if generation.number.older_than(&admission.generation) {
                    // Generic MessageHandler admission occurs before node routing.
                    view.stats.succeeded += 1;
                    view.stats.outstanding -= 1;
                    view.stats.queued_bytes -= work.charge;
                    view.reserved_effects -= work.reserved_effects;
                    work.result
                        .send_replace(Status::Complete(Ok(Disposition::IgnoredStale)));
                    return;
                } else {
                    from_slice::<ServiceTypeNotification>(&work.bytes)
                        .map_err(|_| Failure::Admission("invalid notification reply"))
                        .map(|body| {
                            notification.acknowledge(&body);
                            vec![]
                        })
                }
            }
            _ => unreachable!(),
        }
    };
    let result = match outcome {
        Ok(effects) => {
            let retained = node.reserved_replies();
            let previous = view.node.reserved_replies();
            assert!(effects.len() + retained.saturating_sub(previous) <= work.reserved_effects);
            view.reserved_effects = view.reserved_effects + retained - previous;
            view.notification = notification;
            view.node = node;
            view.statuses = Some(statuses);
            for effect in effects {
                view.effects.push_back(Dispatched {
                    operation: work.id,
                    entity: work.entity,
                    effect,
                });
            }
            view.stats.succeeded += 1;
            Ok(disposition)
        }
        Err(error) => {
            view.stats.failed += 1;
            Err(error)
        }
    };
    view.stats.outstanding -= 1;
    view.stats.queued_bytes -= work.charge;
    view.reserved_effects -= work.reserved_effects;
    view.stats.effects = view.effects.len();
    drop(view);
    work.result.send_replace(Status::Complete(result));
}

enum Update {
    None,
    Memory(EntityState),
    Durable(EntityState),
}
struct Transition {
    update: Update,
    effects: Vec<Effect>,
    disposition: Disposition,
}
impl Transition {
    fn ignored(disposition: Disposition) -> Self {
        Self {
            update: Update::None,
            effects: Vec::new(),
            disposition,
        }
    }
}
fn reply(body: &AddInstance, error: i64, fm_primary: bool) -> Effect {
    let reply = Box::new(AddInstanceReply {
        unit: body.unit.clone(),
        replica: body.replica.clone(),
        error,
    });
    if fm_primary {
        Effect::PrimaryReply(reply)
    } else if body.service.stateful {
        Effect::LocalStatefulOpenReply(reply)
    } else {
        Effect::Reply(reply)
    }
}
fn transition(
    work: &Submission,
    state: Option<&EntityState>,
    admission: &Admission,
    config: &NativeConfig,
    view: &View,
) -> Result<Transition> {
    let peers = &view.peers;
    let decode_error = |_| Failure::Admission("invalid native command payload");
    let peer = peer::selected_peer(work, peers)?;
    let epoch = match &work.kind {
        Kind::DoReconfiguration {
            origin: ReconfigurationOrigin::Fm,
            ..
        } => Some(
            from_slice::<DoReconfiguration>(&work.bytes)
                .map_err(decode_error)?
                .configuration
                .unit
                .current,
        ),
        Kind::Activate { source, generation } | Kind::Deactivate { source, generation } => {
            peer::admit(source, generation, admission, peer)?;
            if generation.number.older_than(&admission.generation) {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            let Some(current) = state else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            let activate = matches!(work.kind, Kind::Activate { .. });
            let body = if activate {
                from_slice::<Activate>(&work.bytes)
                    .map_err(decode_error)?
                    .configuration
            } else {
                from_slice::<Deactivate>(&work.bytes)
                    .map_err(decode_error)?
                    .configuration
            };
            if body.unit.current.older_than(current.body.unit.current) {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            }
            match current.phase {
                Phase::Opening | Phase::Closing => {
                    return Ok(Transition::ignored(Disposition::IgnoredPending));
                }
                Phase::Closed => {
                    return reconfiguration::closed_configuration(
                        current, source, body, admission, activate,
                    );
                }
                Phase::Ready => {
                    if body.replicas.0.iter().any(|r| {
                        r.node == admission.local_node && r.instance < current.body.replica.instance
                    }) {
                        return Ok(Transition::ignored(Disposition::IgnoredStale));
                    }
                }
            }
            None
        }
        Kind::GetLsn { .. } if peer.is_some() => Some(
            from_slice::<GetLsn>(&work.bytes)
                .map_err(decode_error)?
                .unit
                .current,
        ),
        Kind::GetLsnReply { .. } if peer.is_some() => Some(
            from_slice::<GetLsnReply>(&work.bytes)
                .map_err(decode_error)?
                .replica
                .unit
                .current,
        ),
        Kind::ActivateReply { .. } | Kind::DeactivateReply { .. } if peer.is_some() => Some(
            from_slice::<AddInstanceReply>(&work.bytes)
                .map_err(decode_error)?
                .unit
                .current,
        ),
        _ => None,
    };
    if state.is_some_and(|s| epoch.is_some_and(|epoch| epoch.older_than(s.body.unit.current))) {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    if let Some(current) = state.filter(|s| s.body.service.persisted) {
        if config.persisted_quorum {
            if let Some(result) =
                persisted_quorum::transition(work, current, admission, config, view)
            {
                return result;
            }
        }
        if let Some(result) = persisted_failover::transition(work, current, admission, view) {
            return result;
        }
        if let Some(result) = current.recover_pair(work, admission, view) {
            return result;
        }
        if matches!(
            work.kind,
            Kind::Activate { .. } | Kind::ActivateReply { .. }
        ) || (config.persisted_quorum
            && matches!(
                work.kind,
                Kind::Deactivate { .. } | Kind::DeactivateReply { .. }
            ))
            || (current.persisted_membership().is_some()
                && matches!(
                    work.kind,
                    Kind::CompleteConfiguration(_) | Kind::RetryConfiguration
                ))
        {
            return reconfiguration::transition(work, state, admission, view, peer);
        }
        if matches!(work.kind, Kind::CompleteStatus) {
            return Ok(Transition::ignored(Disposition::IgnoredStale));
        }
        if matches!(
            work.kind,
            Kind::DoReconfiguration { .. }
                | Kind::CompleteStandbyStatus
                | Kind::CompleteConfiguration(_)
                | Kind::RetryConfiguration
                | Kind::ProxyEndpoint
        ) {
            return persisted_primary::transition(work, current, admission);
        }
    }
    if matches!(work.kind, Kind::CompleteStandbyStatus) {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    }
    if swap::handles(work, state)? {
        return swap::transition(work, state, admission, config, peers);
    }
    match &work.kind {
        Kind::ClientFault(reply) => operations::client_fault(work, state, reply),
        Kind::UpgradeReplica => upgrade::transition(work, state),
        Kind::GetLfum { .. } => Ok(Transition::ignored(Disposition::Applied)),
        #[cfg(feature = "qualification")]
        Kind::QualificationTerminate => panic!("explicit qualification worker termination"),
        Kind::CreateRemoteIdle => peer::start_remote(work, state, admission, peer),
        Kind::DoReconfiguration { .. }
        | Kind::Deactivate { .. }
        | Kind::DeactivateReply { .. }
        | Kind::GetLsn { .. }
        | Kind::GetLsnReply { .. }
        | Kind::EndpointReply { .. }
        | Kind::Activate { .. }
        | Kind::ActivateReply { .. }
        | Kind::CompleteConfiguration(_)
        | Kind::RetryConfiguration => {
            reconfiguration::transition(work, state, admission, view, peer)
        }
        Kind::AddReplica { source, generation } => {
            peer::add_from_fm(work, state, source, generation, admission, peer)
        }
        Kind::RemoveReplica { source, generation } => {
            peer::remove_from_fm(work, state, source, generation, admission, peer)
        }
        Kind::BuildRemoteIdle if config.persisted_pair || config.persisted_quorum => Err(
            Failure::Unsupported("persisted build requires FM AddReplica"),
        ),
        Kind::BuildRemoteIdle => peer::start_build(state, admission, peer),
        Kind::CompleteBuild => peer::complete_build(work, state),
        Kind::RemoveRemoteIdle => peer::start_removal(state, admission, peer),
        Kind::CompleteRemoval => peer::complete_removal(work, state),
        Kind::CreateReplicaReply { source, generation } => {
            peer::complete_remote(work, state, source, generation, admission, peer)
        }
        Kind::Add { .. }
        | Kind::AddPrimary { .. }
        | Kind::CreateReplica { .. }
        | Kind::OpenLocalStateful
        | Kind::OpenLocalPrimary => {
            let body: AddInstance = from_slice(&work.bytes).map_err(decode_error)?;
            let persisted_build = config.persisted_pair || config.persisted_quorum;
            if persisted_build {
                if config.persisted_quorum {
                    if peers.len() != 2 || !valid_persisted_quorum_open(&body) {
                        return Err(Failure::Unsupported(
                            "persisted quorum requires a bound 3/2 open",
                        ));
                    }
                } else if peers.len() != 1 || !valid_persisted_pair_open(&body) {
                    return Err(Failure::Unsupported(
                        "persisted pair requires a bound 2/1 open",
                    ));
                }
                match &work.kind {
                    Kind::OpenLocalPrimary => {}
                    Kind::CreateReplica {
                        source,
                        generation,
                        deactivation,
                    } => {
                        if generation.number != admission.generation
                            || deactivation.epoch != body.unit.current
                            || deactivation.catchup_lsn < 0
                            || (config.persisted_quorum && deactivation.catchup_lsn != 0)
                            || state.is_some_and(|s| {
                                !s.body.replica.up
                                    || s.body.unit != body.unit
                                    || s.body.service != body.service
                                    || s.body.replica.id != body.replica.id
                                    || s.body.replica.instance != body.replica.instance
                                    || s.peer_creation.as_ref().is_none_or(|origin| {
                                        origin.source != *source
                                            || origin.deactivation != *deactivation
                                    })
                            })
                        {
                            return Err(Failure::Admission("changed persisted Idle creation"));
                        }
                    }
                    _ => return Err(Failure::Unsupported("unsupported persisted creation")),
                }
            }
            let mut idle_retry = None;
            let peer_creation = match &work.kind {
                Kind::CreateReplica {
                    source,
                    generation,
                    deactivation,
                } => {
                    peer::admit(source, generation, admission, peer)?;
                    if generation.number.older_than(&admission.generation) {
                        return Ok(Transition::ignored(Disposition::IgnoredStale));
                    }
                    if state.is_some_and(|s| body.unit.current.older_than(s.body.unit.current)) {
                        return Ok(Transition::ignored(Disposition::IgnoredStale));
                    }
                    if state.is_some_and(|s| matches!(s.phase, Phase::Opening | Phase::Closing)) {
                        return Ok(Transition::ignored(Disposition::IgnoredPending));
                    }
                    idle_retry =
                        state.and_then(|s| peer::idle_epoch_retry(s, &body, source, deactivation));
                    let retired_peer = state.is_some_and(|s| {
                        s.phase == Phase::Closed
                            && s.local_deleted
                            && s.reconfiguration
                                .as_ref()
                                .is_some_and(|c| c.stage == ConfigurationStage::Retiring)
                            && s.peer_creation
                                .as_ref()
                                .is_some_and(|p| p.deactivation == *deactivation)
                            && s.body.unit.current == body.unit.current
                    });
                    let lost_primary = state.is_some_and(|s| {
                        peer::lost_replica_replacement(s, &body, source, deactivation)
                    });
                    let retained_peer = state.is_some_and(|s| {
                        s.peer_creation
                            .as_ref()
                            .is_some_and(|p| p.source == *source && p.deactivation == *deactivation)
                            && peer::same_create_unit(&body.unit, &s.body.unit)
                            && body.service == s.body.service
                            && body.replica.node == s.body.replica.node
                            && ((s.phase == Phase::Closed
                                && body.replica.instance <= s.body.replica.instance)
                                || (body.replica.id == s.body.replica.id
                                    && body.replica.instance == s.body.replica.instance)
                                || (s.phase == Phase::Ready
                                    && body.replica.id > s.body.replica.id
                                    && body.replica.instance > s.body.replica.instance))
                            && body.replica.current_role == NativeReplicaRole::Idle
                    });
                    let fresh_idle = state.is_none()
                        && valid_stateful_sizes(&body.service)
                        && body.unit.target >= 2
                        && body.unit.previous == Epoch::default()
                        && deactivation.catchup_lsn >= 0
                        && deactivation.epoch.data_loss == body.unit.current.data_loss
                        && !body.unit.current.older_than(deactivation.epoch)
                        && deactivation.epoch.configuration & !0xffff_ffff
                            == body.unit.current.configuration & !0xffff_ffff;
                    if idle_retry.is_none()
                        && !retired_peer
                        && !lost_primary
                        && !retained_peer
                        && !fresh_idle
                        && (deactivation.epoch != body.unit.current
                            || deactivation.catchup_lsn != 0)
                    {
                        return Err(Failure::Unsupported(
                            "peer creation requires admitted Primary history",
                        ));
                    }
                    Some(PeerCreation {
                        source: source.clone(),
                        deactivation: deactivation.clone(),
                        registration_error: None,
                        open_error: None,
                        host_down: false,
                        close_started_open: false,
                        close_completed: false,
                        delete_operation: 0,
                    })
                }
                _ => None,
            };
            let fm_primary = matches!(work.kind, Kind::AddPrimary { .. });
            let local_stateful = fm_primary
                || peer_creation.is_some()
                || matches!(work.kind, Kind::OpenLocalStateful | Kind::OpenLocalPrimary);
            let role = match work.kind {
                Kind::OpenLocalStateful | Kind::CreateReplica { .. } => NativeReplicaRole::Idle,
                Kind::OpenLocalPrimary | Kind::AddPrimary { .. } => NativeReplicaRole::Primary,
                _ => NativeReplicaRole::None,
            };
            if body.replica.node != admission.local_node {
                return Err(Failure::Admission(
                    "configured session/node incarnation mismatch",
                ));
            }
            if let Kind::Add { source, generation } | Kind::AddPrimary { source, generation } =
                &work.kind
            {
                if source != &admission.fm_source {
                    return Err(Failure::Admission(
                        "configured session/node incarnation mismatch",
                    ));
                }
                if generation.for_fm_replica {
                    return Err(Failure::Unsupported(
                        "FM-service/FMM is outside the admitted application profile",
                    ));
                }
                if generation.number.older_than(&admission.generation) {
                    return Ok(Transition::ignored(Disposition::IgnoredStale));
                }
            }
            if !admission.node_open || !admission.owner_ready {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            let persisted =
                config.persisted_local_primary && matches!(work.kind, Kind::OpenLocalPrimary);
            if body.service.stateful != local_stateful
                || body.service.persisted != (persisted || persisted_build)
                || (persisted && !valid_persisted_primary(&body))
                || body.service.group
                || (body.replica.current_role != role && idle_retry != Some(peer::IdleRetry::Drop))
                || body.replica.state != NativeReplicaState::InBuild
                || !body.replica.up
                || body.replica.id < 0
                || body.replica.instance < 0
                || body.replica.version != body.service.version
            {
                return Err(Failure::Unsupported(if local_stateful {
                    "not the admitted local stateful InBuild package profile"
                } else {
                    "not the admitted stateless InBuild package profile"
                }));
            }
            let rebuilding_secondary = idle_retry == Some(peer::IdleRetry::Drop)
                && body.replica.current_role == NativeReplicaRole::Secondary
                && body.replica.previous_role == NativeReplicaRole::Secondary
                && body.unit.previous != Epoch::default();
            if local_stateful
                && ((body.replica.previous_role != NativeReplicaRole::None
                    && !rebuilding_secondary)
                    || body.service.partitions != 1
                    || !valid_stateful_sizes(&body.service)
                    || body.service.activation_mode
                        != NativeServicePackageActivationMode::SharedProcess
                    || !body.service.scaling.0.is_empty()
                    || body.unit.consistency.kind != NativePartitionKind::Singleton
                    || body.unit.consistency.id != body.unit.id
                    || !body.unit.consistency.name.is_empty()
                    || body.unit.consistency.low != 0
                    || body.unit.consistency.high != 0
                    || body.unit.current.configuration <= 0
                    || body.unit.current.data_loss < 0
                    || !body.replica.service_endpoint.is_empty()
                    || !body.replica.replication_endpoint.is_empty())
            {
                return Err(Failure::Unsupported(
                    "only local initial Open with valid configured sizes",
                ));
            }
            if role == NativeReplicaRole::Primary
                && !fm_primary
                && body.unit.previous != Epoch::default()
            {
                return Err(Failure::Unsupported(
                    "initial Primary cannot inherit a previous configuration",
                ));
            }
            if let Some(origin) = &peer_creation {
                if admission.fabric_upgrading {
                    return Ok(Transition::ignored(Disposition::IgnoredNotReady));
                }
                if !admission.node_activated {
                    return Ok(Transition {
                        update: Update::None,
                        effects: vec![Effect::PeerCreateReplicaReply {
                            target: origin.source.clone(),
                            body: Box::new(CreateReplicaReply {
                                unit: body.unit.clone(),
                                replica: body.replica.clone(),
                                error: RA_NOT_READY,
                            }),
                        }],
                        disposition: Disposition::Applied,
                    });
                }
            }
            // Native locked-entity TCP admission precedes processor prechecks,
            // description updates and identity decisions. No receipt-time latch.
            let mut replacing_peer = false;
            if let Some(current) = state {
                if let Some(retry) = idle_retry {
                    return Ok(match retry {
                        peer::IdleRetry::Drop => {
                            lifecycle::close_transition(current, CloseMode::Drop, work.id)
                        }
                        peer::IdleRetry::Reply => Transition {
                            update: Update::None,
                            effects: vec![peer::creation_reply(current, &current.body, 0)],
                            disposition: Disposition::Applied,
                        },
                    });
                }
                if let Some(origin) = peer_creation
                    .as_ref()
                    .filter(|_| current.phase == Phase::Closed)
                {
                    let mut service = body.service.clone();
                    if service.version == current.requested_version {
                        service.version = current.body.service.version.clone();
                    }
                    if body.replica.instance <= current.body.replica.instance
                        && body.unit.consistency == current.body.unit.consistency
                        && service == current.body.service
                    {
                        return peer::closed_create_retry(current, &body, &origin.source);
                    }
                    replacing_peer = peer::lost_replica_replacement(
                        current,
                        &body,
                        &origin.source,
                        &origin.deactivation,
                    ) || (current.local_deleted
                        && current.fm_stage == FmStage::None
                        && current.close_token != 0
                        && current.runtime.is_none()
                        && current.usage.is_none()
                        && current.registration_lookups.is_empty()
                        && current.peer_creation.as_ref().is_some_and(|origin| {
                            !origin.host_down
                                && origin.registration_error.is_none()
                                && origin.open_error.is_none()
                                && origin.delete_operation != 0
                        })
                        && body.replica.id > current.body.replica.id
                        && body.replica.instance > current.body.replica.instance
                        && body.unit.current == current.body.unit.current
                        && service == current.body.service);
                    if !replacing_peer {
                        return Err(Failure::Unsupported(
                            "peer recreation requires a deleted original runtime lifetime",
                        ));
                    }
                }
                if !replacing_peer
                    && current.peer_creation.as_ref().map(|origin| &origin.source)
                        != peer_creation.as_ref().map(|origin| &origin.source)
                {
                    return Err(Failure::Unsupported(
                        "cannot change original peer creation authority",
                    ));
                }
                if current.body.service.stateful != local_stateful {
                    return Err(Failure::Unsupported(
                        "cannot change entity lifecycle profile",
                    ));
                }
                if !replacing_peer && current.fm_primary != fm_primary {
                    return Err(Failure::Unsupported(
                        "cannot change original reply authority",
                    ));
                }
                if local_stateful
                    && !fm_primary
                    && peer_creation.is_none()
                    && (current.body.replica.id != body.replica.id
                        || current.body.replica.instance != body.replica.instance
                        || current.body.replica.current_role != role
                        || current.body.service != body.service
                        || current.body.unit.current != body.unit.current
                        || current.phase == Phase::Closed
                        || !current.body.replica.up)
                {
                    return Err(Failure::Unsupported(
                        "stateful replacement/reopen/configuration is disabled",
                    ));
                }
                if matches!(current.phase, Phase::Opening | Phase::Closing) {
                    return Ok(Transition::ignored(Disposition::IgnoredPending));
                }
                if !(current.phase == Phase::Closed && current.local_deleted)
                    && body.unit.current.older_than(current.body.unit.current)
                {
                    return Ok(Transition::ignored(Disposition::IgnoredStale));
                }
                if current.phase != Phase::Closed {
                    if body.replica.instance < current.body.replica.instance {
                        return Ok(Transition::ignored(Disposition::IgnoredStale));
                    }
                    if let Some(origin) = &peer_creation {
                        if current
                            .reconfiguration
                            .as_ref()
                            .is_some_and(Reconfiguration::redirected_activation)
                        {
                            return Ok(Transition::ignored(Disposition::IgnoredStale));
                        }
                        let mut requested_service = body.service.clone();
                        if requested_service.version == current.requested_version {
                            requested_service.version = current.body.service.version.clone();
                        }
                        if body.replica.id > current.body.replica.id
                            && body.replica.instance > current.body.replica.instance
                            && current.body.replica.current_role == NativeReplicaRole::Idle
                            && current.reconfiguration.is_none()
                            && current.swap.is_none()
                            && peer::same_create_unit(&body.unit, &current.body.unit)
                            && requested_service == current.body.service
                            && current
                                .peer_creation
                                .as_ref()
                                .is_some_and(|p| p.deactivation == origin.deactivation)
                            && current.runtime.is_some()
                            && current.usage.is_some()
                        {
                            return Ok(lifecycle::close_transition(
                                current,
                                CloseMode::Drop,
                                work.id,
                            ));
                        }
                        if requested_service != current.body.service
                            || body.replica.id != current.body.replica.id
                            || body.unit.current != current.body.unit.current
                        {
                            return Err(Failure::Unsupported(
                                "peer restart/replacement/reconfiguration is gated",
                            ));
                        }
                    }
                    if body.replica.id == current.body.replica.id
                        && body.replica.instance > current.body.replica.instance
                    {
                        return Err(Failure::Admission(
                            "native impossible newer replica instance",
                        ));
                    }
                }
            }
            if admission.fabric_upgrading {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            if !admission.node_activated {
                return Ok(Transition {
                    update: Update::None,
                    effects: vec![reply(&body, RA_NOT_READY, fm_primary)],
                    disposition: Disposition::Applied,
                });
            }
            if let Some(current) = state.filter(|_| !replacing_peer) {
                if fm_primary {
                    return lifecycle::primary_existing(work, current, &body);
                }
                if local_stateful {
                    return Ok(Transition {
                        update: Update::None,
                        effects: vec![peer::creation_reply(current, &current.body, 0)],
                        disposition: Disposition::Applied,
                    });
                }
                return lifecycle::add_existing(work, current, &body);
            }
            let body = Arc::new(lifecycle::create_body(body));
            Ok(Transition {
                update: Update::Durable(EntityState {
                    body: body.clone(),
                    requested_version: body.service.version.clone(),
                    fm_primary,
                    recovered_secondary: None,
                    primary_deactivation: (fm_primary
                        || (persisted_build && peer_creation.is_none()))
                    .then_some((body.unit.current, 0)),
                    unconfirmed_peer_history: None,
                    pair_recovery: None,
                    peer_creation,
                    remote_idles: vec![],
                    reconfiguration: None,
                    swap: None,
                    progress_query: None,
                    forced_deactivation: None,
                    configuration: None,
                    intermediate_configuration: None,
                    phase: Phase::Opening,
                    open_token: work.id,
                    retry_attempts: 0,
                    open_failures: 0,
                    role_failures: 0,
                    role_error: None,
                    usage: None,
                    last_retry_error: 0,
                    runtime: None,
                    close_mode: None,
                    close_token: 0,
                    local_deleted: false,
                    cleanup_pending: false,
                    close_failures: 0,
                    registration_failures: 0,
                    close_warning: false,
                    registration_warning: false,
                    fm_stage: FmStage::None,
                    report_sequence: 0,
                    service_description_pending: false,
                    registration_lookups: BTreeMap::new(),
                }),
                effects: vec![Effect::Open {
                    token: work.id,
                    lookup: 0, // assigned atomically by track_lookups before persistence
                    body,
                    usage: None,
                }],
                disposition: Disposition::Applied,
            })
        }
        Kind::Complete | Kind::CompleteReopen => opening::complete(work, state, config),
        Kind::ReleaseStandbyUsage(acquisition) => {
            let Some(current) = state.filter(|s| s.down_standby() && s.usage == Some(*acquisition))
            else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            let mut state = current.clone();
            let mut effects = vec![];
            opening::release_usage(&mut state, &mut effects);
            Ok(lifecycle::changed(state, effects, false))
        }
        Kind::CloseForNodeDeactivation => {
            let Some(current) = state.filter(|state| state.phase != Phase::Closed) else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            let mut state = current.clone();
            let mut effects = vec![];
            if !lifecycle::start_close(&mut state, CloseMode::DeactivateNode, work.id, &mut effects)
            {
                return Ok(Transition::ignored(Disposition::IgnoredPending));
            }
            Ok(lifecycle::changed(state, effects, true))
        }
        Kind::UpdateServiceForNode { .. } => {
            let body: NodeUpdateServiceRequest = from_slice(&work.bytes).map_err(decode_error)?;
            let Some(current) = state else {
                return Ok(Transition::ignored(Disposition::IgnoredStale));
            };
            let mut state = current.clone();
            let mut effects = vec![];
            if description::update(&mut state, &body.service, &mut effects) {
                Ok(lifecycle::changed(state, effects, true))
            } else {
                Ok(Transition {
                    update: Update::None,
                    effects,
                    disposition: Disposition::Applied,
                })
            }
        }
        Kind::CompleteServiceDescription | Kind::RetryServiceDescription => {
            description::transition(work, state, admission)
        }
        Kind::Retry => {
            if !admission.owner_ready {
                return Ok(Transition::ignored(Disposition::IgnoredNotReady));
            }
            let current = state.ok_or(Failure::Admission("memory-only insert is forbidden"))?;
            if current.phase != Phase::Opening {
                return Ok(Transition::ignored(Disposition::IgnoredPending));
            }
            let mut proposed = current.clone();
            proposed.retry_attempts = proposed
                .retry_attempts
                .checked_add(1)
                .ok_or(Failure::Capacity)?;
            Ok(Transition {
                effects: vec![opening::request(current, config)],
                update: Update::Memory(proposed),
                disposition: Disposition::Applied,
            })
        }
        Kind::HostingRegistered | Kind::HostingRuntimeClosed | Kind::HostingHostClosed => {
            hosting_events::consume(work, state, admission, config)
        }
        _ => lifecycle::transition(work, state, admission, config),
    }
}

const ENTITY_RECORD_TYPE: &str = "ra/entity/v1";
const ENTITY_FORMAT: u32 = 2;

#[derive(Serialize, Deserialize)]
struct Stored<T> {
    format: u32,
    body: T,
    phase: i64,
    open_token: u64,
    deleted: bool,
    cleanup_pending: bool,
    close_mode: i64,
    close_token: u64,
    fm_stage: i64,
}
fn encode_entity(state: &EntityState) -> Result<Vec<u8>> {
    to_vec(&Stored {
        format: ENTITY_FORMAT,
        body: state.body.as_ref(),
        phase: state.phase as i64,
        open_token: state.open_token,
        deleted: state.local_deleted,
        cleanup_pending: state.cleanup_pending,
        close_mode: state.close_mode.map_or(0, |mode| mode as i64),
        close_token: state.close_token,
        fm_stage: state.fm_stage as i64,
    })
    .map_err(|_| Failure::Capacity)
}

fn entity_key(entity: EntityId) -> RecordId {
    RecordId::new(
        ENTITY_RECORD_TYPE,
        entity
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>(),
    )
}

async fn persist(
    store: &dyn KeyValueStore,
    shared: &Shared,
    work: &Submission,
    state: &EntityState,
    insert: bool,
) -> Result<()> {
    if state.close_mode == Some(CloseMode::Restart) {
        return Err(Failure::Admission(
            "restart close is not a durable FT state",
        ));
    }
    let value = if state.body.service.persisted && matches!(state.body.unit.target, 2 | 3) {
        replica_upload::encode_live_members(state)?
    } else {
        encode_entity(state)?
    };
    let record = Record {
        key: entity_key(work.entity),
        value,
    };
    // Exactly one submit; uncertainty never resubmits/reopens a conflicting write.
    let operation = match store.submit(if insert {
        Request::Insert(record)
    } else {
        Request::Update(record)
    }) {
        Ok(operation) => operation,
        Err(error) if error.kind == store::ErrorKind::Unknown => {
            lock(&shared.view)
                .entities
                .get_mut(&work.entity)
                .unwrap()
                .fenced = true;
            work.result.send_replace(Status::Unknown);
            return std::future::pending().await;
        }
        Err(error) => return Err(Failure::Store(error)),
    };
    if let Err(error) = operation.wait().await {
        if error.kind != store::ErrorKind::Unknown {
            return Err(Failure::Store(error));
        }
        lock(&shared.view)
            .entities
            .get_mut(&work.entity)
            .unwrap()
            .fenced = true;
        work.result.send_replace(Status::Unknown);
    }
    loop {
        match operation.status() {
            store::Status::Complete(Ok(output)) if *output == Output::Written => return Ok(()),
            store::Status::Complete(Ok(_)) => {
                lock(&shared.view)
                    .entities
                    .get_mut(&work.entity)
                    .unwrap()
                    .fenced = true;
                work.result.send_replace(Status::Unknown);
                // A trusted backend violated the mutation-result contract.
                // A completed read is not proof this write committed or rolled back.
                return std::future::pending().await;
            }
            store::Status::Complete(Err(error)) if error.kind != store::ErrorKind::Unknown => {
                return Err(Failure::Store(error))
            }
            _ => {}
        }
        // Retain the SAME ticket/fence through supervisor timeout or lost result.
        let next_poll = tokio::time::Instant::now() + shared.settings.resolution_poll;
        #[cfg(test)]
        shared
            .resolution_polls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let _ = operation.resolve(shared.settings.resolution_poll).await;
        match operation.status() {
            store::Status::Complete(Ok(_)) => {}
            store::Status::Complete(Err(error)) if error.kind != store::ErrorKind::Unknown => {}
            // Observation loss can leave Pending/Unknown with an already closed
            // channel. Resolve then returns immediately: retain the fence AND
            // honor the polling interval rather than relying on cooperative yield.
            _ => tokio::time::sleep_until(next_poll).await,
        }
    }
}

/// Bind every issued lookup to a unique accepted operation. Tracking is private
/// with the same proposal, survives removal/recreation, and is logically bounded.
fn track_lookups(
    work: &Submission,
    current: Option<&EntityState>,
    transition: &mut Transition,
    settings: &Settings,
) -> Result<()> {
    let mut purpose = None;
    for effect in &mut transition.effects {
        let (token, lookup, close) = match effect {
            Effect::Open { token, lookup, .. } => (*token, lookup, false),
            Effect::FindRegistration { token, lookup, .. } => (*token, lookup, true),
            _ => continue,
        };
        if purpose.replace((token, close)).is_some() {
            return Err(Failure::Capacity);
        }
        *lookup = work.id;
    }
    let Some(purpose) = purpose else {
        return Ok(());
    };
    if matches!(transition.update, Update::None) {
        transition.update = Update::Memory(
            current
                .ok_or(Failure::Admission("lookup needs an entity"))?
                .clone(),
        );
    }
    let (Update::Memory(state) | Update::Durable(state)) = &mut transition.update else {
        unreachable!()
    };
    if state.registration_lookups.len() >= settings.max_registration_lookups {
        return Err(Failure::Capacity);
    }
    state.registration_lookups.insert(work.id, purpose);
    Ok(())
}

async fn entity_worker(
    shared: Arc<Shared>,
    mut receiver: mpsc::UnboundedReceiver<Submission>,
    store: Arc<dyn KeyValueStore>,
    admission: Admission,
    mut committed: Option<Arc<EntityState>>,
) {
    while let Some(work) = receiver.recv().await {
        let binding = match &work.kind {
            Kind::CloseForNodeDeactivation => from_slice::<i64>(&work.bytes)
                .map_err(|_| Failure::Admission("invalid deactivation job"))
                .map(|sequence| lock(&shared.view).node.admits_close(sequence, work.entity)),
            Kind::UpdateServiceForNode { work: parent } => {
                from_slice::<NodeUpdateServiceRequest>(&work.bytes)
                    .map_err(|_| Failure::Admission("invalid node service job"))
                    .and_then(|body| {
                        if lock(&shared.view)
                            .node
                            .admits_update(*parent, work.entity, &body)
                        {
                            Ok(true)
                        } else {
                            Err(Failure::Admission("service job does not match owned group"))
                        }
                    })
            }
            _ => Ok(true),
        };
        let bound = binding == Ok(true);
        let mut outcome = if let Kind::CheckFmReplica(job) = &work.kind {
            job.process(&shared, &work, committed.as_deref())
        } else if bound {
            let view = lock(&shared.view);
            let mut effective_admission = admission.clone();
            effective_admission.fabric_upgrading |= view.upgrades.fabric_closing();
            effective_admission.fm_source = shared.fm_authority.source();
            effective_admission.node_activated = view.node.activation.activated;
            effective_admission.owner_ready |= view.uploads.get(Owner::Fm).is_some();
            effective_admission.generation = view.generations.receive.clone();
            if work.entity == FM_SERVICE_ID
                && matches!(work.kind, Kind::RetryReport | Kind::ReplicaUpReply { .. })
            {
                effective_admission.owner_ready = view.uploads.get(Owner::Fmm).is_some();
            }
            match shared.admit_fm_work(&work.kind, &view) {
                Err(error) => Err(error),
                Ok(Some(FmAdmission::Stale)) => Ok(Transition::ignored(Disposition::IgnoredStale)),
                Ok(_) => transition(
                    &work,
                    committed.as_deref(),
                    &effective_admission,
                    &shared.config,
                    &view,
                )
                .map(|mut proposal| {
                    view.upgrades.select_creation_version(&mut proposal);
                    proposal
                }),
            }
        } else {
            binding.map(|_| Transition::ignored(Disposition::IgnoredStale))
        };
        if let Ok(proposal) = &mut outcome {
            if let Err(error) = reporting::role_transition(&work, proposal, &shared.config) {
                outcome = Err(error);
            }
        }
        let service_changed = matches!(work.kind, Kind::UpdateServiceForNode { .. })
            && outcome
                .as_ref()
                .is_ok_and(|transition| matches!(transition.update, Update::Durable(_)));
        if let Ok(transition) = &mut outcome {
            if let Err(error) =
                track_lookups(&work, committed.as_deref(), transition, &shared.settings)
            {
                outcome = Err(error);
            }
        }
        if outcome
            .as_ref()
            .is_ok_and(|t| t.effects.len() > work.reserved_effects)
        {
            outcome = Err(Failure::Capacity);
        }
        // All enabled attachments are memory-only. They project the ACTUAL
        // retained map under the publication lock below, without any await.
        // A future durable attach must introduce an equivalent precommit
        // reservation; never discover a fallible capacity check after writing.
        if let Ok(Transition {
            update: Update::Durable(state),
            ..
        }) = &outcome
        {
            if state.runtime.is_some()
                && committed.as_ref().and_then(|s| s.runtime.as_ref()) != state.runtime.as_ref()
            {
                outcome = Err(Failure::Unsupported(
                    "durable registration attachment requires precommit reservation",
                ));
            }
        }

        if let Ok(Transition {
            update: Update::Durable(state),
            ..
        }) = &outcome
        {
            if let Err(error) = persist(&*store, &shared, &work, state, committed.is_none()).await {
                outcome = Err(error);
            }
        }
        let mut view = lock(&shared.view);
        let mut prepared_notification = None;
        if let Ok(Transition {
            update: Update::Memory(state),
            effects,
            ..
        }) = &mut outcome
        {
            let before = committed.as_ref().and_then(|s| s.runtime.as_ref());
            if before != state.runtime.as_ref() && state.runtime.is_some() {
                let mut proposed = view.notification.clone();
                if let Some(before) = before {
                    proposed.remove(&before.service_type);
                }
                match proposed.add(
                    notification::info(state),
                    &shared.settings,
                    &shared.config,
                    &*shared.notification_clock,
                ) {
                    Ok(mut requests) if effects.len() + requests.len() <= work.reserved_effects => {
                        requests.append(effects);
                        *effects = requests;
                        prepared_notification = Some(proposed);
                    }
                    Ok(_) => outcome = Err(Failure::Capacity),
                    Err(error) => outcome = Err(error),
                }
            }
        }
        let result = match outcome {
            Ok(transition) => {
                let effects = transition.effects;
                match transition.update {
                    Update::None => {}
                    Update::Memory(state) | Update::Durable(state) => {
                        let before = committed.as_ref().and_then(|s| s.runtime.as_ref());
                        if before != state.runtime.as_ref() {
                            if let Some(proposed) = prepared_notification.take() {
                                view.notification = proposed;
                            } else if let Some(before) = before {
                                view.notification.remove(&before.service_type);
                            }
                        }
                        assert!(effects.len() <= work.reserved_effects);
                        view.reporting.publish(
                            &state,
                            &effects,
                            shared.notification_clock.now_ticks(),
                        );
                        committed = Some(Arc::new(state));
                        view.entities.get_mut(&work.entity).unwrap().committed = committed.clone();
                    }
                }
                for effect in effects {
                    view.effects.push_back(Dispatched {
                        operation: work.id,
                        entity: work.entity,
                        effect,
                    });
                }
                view.stats.succeeded += 1;
                Ok(transition.disposition)
            }
            Err(error) => {
                view.stats.failed += 1;
                Err(error)
            }
        };
        if let Kind::GetLfum { upload } = &work.kind {
            if result.is_ok() {
                if let Some(snapshot) = view.lfum.get_mut(upload) {
                    snapshot.complete(work.entity, committed.as_deref());
                }
            }
        }
        view.entities.get_mut(&work.entity).unwrap().fenced = false;
        let reserved_node_replies = view.node.reserved_replies();
        if bound && matches!(work.kind, Kind::CloseForNodeDeactivation) {
            if let Ok(sequence) = from_slice(&work.bytes) {
                view.node.complete_deactivation_job(
                    sequence,
                    work.entity,
                    shared.notification_clock.now_ticks(),
                );
            }
        }
        if let Kind::UpdateServiceForNode { work: parent } = work.kind {
            if bound {
                if let Some(effect) =
                    view.node
                        .complete_update(parent, work.entity, service_changed, result.is_ok())
                {
                    view.effects.push_back(Dispatched {
                        operation: work.id,
                        entity: [0; 16],
                        effect,
                    });
                }
            }
        }
        let entities = view.entities.clone();
        if let Some(effect) = view.node.check_closed(&entities) {
            view.effects.push_back(Dispatched {
                operation: work.id,
                entity: [0; 16],
                effect,
            });
        }
        view.reserved_effects =
            view.reserved_effects + view.node.reserved_replies() - reserved_node_replies;
        view.stats.outstanding -= 1;
        view.stats.queued_bytes -= work.charge;
        view.reserved_effects -= work.reserved_effects;
        view.stats.effects = view.effects.len();
        if let Kind::ReplicaUpReply {
            initial: true,
            generation,
            ..
        } = &work.kind
        {
            let open = view.accepting;
            let upload = view
                .uploads
                .slot_mut(generation.owner())
                .as_mut()
                .expect("accepted upload reply");
            if let Some(joined) = upload.finish(work.entity, result, open) {
                work.result.send_replace(Status::Complete(joined));
            }
            continue;
        }
        drop(view);
        work.result.send_replace(Status::Complete(result));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Serialize)]
    struct RawLocalCloseRequest<'a> {
        unit: &'a PartitionId,
        mode: i64,
    }

    #[test]
    fn local_close_request_preserves_signed_long64_codes_and_decode_errors() {
        let unit = PartitionId {
            guid: fubst::serde::Guid([7; 16]),
        };
        for (mode, code) in [
            (CloseMode::Delete, 1),
            (CloseMode::Obliterate, 2),
            (CloseMode::ForceDelete, 3),
            (CloseMode::ForceAbort, 4),
            (CloseMode::Drop, 5),
            (CloseMode::AppHostDown, 6),
            (CloseMode::Close, 7),
            (CloseMode::Abort, 8),
            (CloseMode::DeactivateNode, 9),
            (CloseMode::Deactivate, 10),
        ] {
            let bytes = to_vec(&lifecycle::LocalCloseRequest {
                unit: unit.clone(),
                mode,
            })
            .unwrap();
            let expected = to_vec(&RawLocalCloseRequest {
                unit: &unit,
                mode: code,
            })
            .unwrap();
            assert_eq!(bytes, expected);
            let decoded = lifecycle::LocalCloseRequest::decode(&bytes).unwrap();
            assert_eq!(decoded.unit, unit);
            assert_eq!(decoded.mode, mode);
            for end in 0..bytes.len() {
                assert!(matches!(
                    lifecycle::LocalCloseRequest::decode(&bytes[..end]),
                    Err(Failure::Admission("invalid native lifecycle payload"))
                ));
            }
        }
        for mode in [i64::MIN, -1, 0, 11, i64::MAX] {
            let bytes = to_vec(&RawLocalCloseRequest { unit: &unit, mode }).unwrap();
            assert!(matches!(
                lifecycle::LocalCloseRequest::decode(&bytes),
                Err(Failure::Unsupported("unsupported local Close mode"))
            ));
        }
    }

    #[test]
    fn local_close_mode_rejection_precedes_readiness_and_missing_entity_checks() {
        let unit = PartitionId::default();
        let config = NativeConfig::new(&Settings::default());
        for (owner_ready, node_open) in [(false, false), (false, true), (true, false), (true, true)]
        {
            let admission = Admission {
                local_node: NodeInstance::default(),
                fm_source: NodeInstance::default(),
                generation: GenerationNumber::default(),
                owner_ready,
                node_open,
                node_activated: true,
                fabric_upgrading: false,
            };
            for mode in [i64::MIN, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, i64::MAX] {
                let (result, _) = watch::channel(Status::Pending);
                let mut work = Submission {
                    id: 1,
                    entity: unit.guid.0,
                    kind: Kind::LocalClose,
                    bytes: to_vec(&RawLocalCloseRequest { unit: &unit, mode })
                        .unwrap()
                        .into_boxed_slice(),
                    charge: 0,
                    reserved_effects: 8,
                    result,
                };
                let result = transition(&work, None, &admission, &config, &View::default());
                if matches!(mode, 4 | 5 | 7 | 8) {
                    let result = result.unwrap();
                    assert_eq!(
                        result.disposition,
                        if owner_ready && node_open {
                            Disposition::IgnoredStale
                        } else {
                            Disposition::IgnoredNotReady
                        }
                    );
                    assert!(matches!(result.update, Update::None));
                    assert!(result.effects.is_empty());
                } else {
                    assert!(matches!(
                        result,
                        Err(Failure::Unsupported("unsupported local Close mode"))
                    ));
                }
                work.bytes = Box::new([]);
                assert!(matches!(
                    transition(&work, None, &admission, &config, &View::default()),
                    Err(Failure::Admission("invalid native lifecycle payload"))
                ));
            }
        }
    }

    #[test]
    fn completed_ticket_sender_close_after_pending_sample_is_not_owner_loss() {
        let (sender, receiver) = watch::channel(Status::Pending);
        let ticket = Ticket { id: 1, receiver };
        let observation = ticket.observe_ownership(move || {
            sender.send_replace(Status::Complete(Ok(Disposition::HostingMatchedNoWork)));
            drop(sender);
        });
        assert_eq!(
            observation,
            TicketObservation::Status(Status::Complete(Ok(Disposition::HostingMatchedNoWork)))
        );
        assert!(ticket.owner_closed());
        assert_eq!(ticket.observation(), observation);

        let (sender, receiver) = watch::channel(Status::Unknown);
        let live_unknown = Ticket { id: 2, receiver };
        assert_eq!(
            live_unknown.observation(),
            TicketObservation::Status(Status::Unknown)
        );
        drop(sender);
        assert_eq!(live_unknown.observation(), TicketObservation::OwnerLost);
    }
    use std::sync::atomic::{AtomicBool, Ordering};
    use store::{Backend, BackendContext, MemoryBackend, Store, StoreFuture};

    struct FaultBackend {
        inner: MemoryBackend,
        fault: Arc<AtomicBool>,
        terminal: bool,
    }
    impl Backend for FaultBackend {
        fn initialize(
            &mut self,
            settings: store::Settings,
            context: BackendContext,
        ) -> StoreFuture<'_, ()> {
            self.inner.initialize(settings, context)
        }
        fn execute(&mut self, request: Request) -> StoreFuture<'_, Output> {
            Box::pin(async move {
                if self.fault.load(Ordering::SeqCst) {
                    if self.terminal {
                        return Err(store::Error::new(
                            store::ErrorKind::Unknown,
                            "terminal uncertainty",
                        ));
                    }
                    panic!("injected loss of observation owner");
                }
                self.inner.execute(request).await
            })
        }
        fn close(&mut self) -> StoreFuture<'_, ()> {
            self.inner.close()
        }
    }
    // Return a REAL public store ticket while dropping its last client on fault.
    // P1 then loses the observation sender on its panic path. No fabricated
    // Operation or private store constructor is used.
    struct ReleasedOwner {
        inner: Mutex<Option<Store>>,
        fault: Arc<AtomicBool>,
        observed: Arc<Mutex<Option<store::Operation>>>,
    }
    impl KeyValueStore for ReleasedOwner {
        fn submit(&self, request: Request) -> store::Result<store::Operation> {
            let mut inner = lock(&self.inner);
            let operation = inner.as_ref().unwrap().submit(request)?;
            if self.fault.load(Ordering::SeqCst) {
                *lock(&self.observed) = Some(operation.clone());
                inner.take();
            }
            Ok(operation)
        }
        fn stats(&self) -> store::Stats {
            store::Stats {
                lifecycle: store::Lifecycle::Fenced,
                outstanding: 0,
                queued_bytes: 0,
            }
        }
        fn close(&self) -> StoreFuture<'_, store::CloseReport> {
            Box::pin(async {
                Err(store::Error::new(
                    store::ErrorKind::Unknown,
                    "owner released",
                ))
            })
        }
    }
    fn body(id: u8, node: &NodeInstance) -> AddInstance {
        let mut body = AddInstance::default();
        body.unit.id.guid.0 = [id; 16];
        body.unit.consistency.id = body.unit.id.clone();
        body.replica.node = node.clone();
        body.replica.id = 1;
        body.replica.instance = 1;
        body.replica.state = NativeReplicaState::InBuild;
        body.replica.version = body.service.version.clone();
        body
    }

    #[test]
    fn pending_add_is_checked_before_processor_deactivation_and_upgrade() {
        // Native MessageContext.h:109–124; entity traits:166–178; RA:4313–4342.
        // Pure transition fixture permits changing node context between jobs;
        // the public executor's configured admission remains immutable.
        let mut admission = Admission {
            local_node: NodeInstance::default(),
            fm_source: NodeInstance::default(),
            generation: GenerationNumber::default(),
            owner_ready: true,
            node_open: true,
            node_activated: true,
            fabric_upgrading: false,
        };
        let config = NativeConfig::new(&Settings::default());
        let request = body(1, &admission.local_node);
        let (result, _) = watch::channel(Status::Pending);
        let mut work = Submission {
            id: 1,
            entity: [1; 16],
            kind: Kind::Add {
                source: admission.fm_source.clone(),
                generation: GenerationHeader::default(),
            },
            bytes: to_vec(&request).unwrap().into_boxed_slice(),
            charge: 0,
            reserved_effects: 2,
            result,
        };
        let Update::Durable(mut state) =
            transition(&work, None, &admission, &config, &View::default())
                .unwrap()
                .update
        else {
            panic!("creation");
        };
        let mut changed = request;
        changed.replica.id += 1;
        changed.replica.instance = 0;
        changed.unit.current.configuration = -1;
        changed.service.update_version += 1;
        work.bytes = to_vec(&changed).unwrap().into_boxed_slice();
        for phase in [Phase::Opening, Phase::Closing] {
            state.phase = phase;
            for upgrading in [false, true] {
                admission.node_activated = false;
                admission.fabric_upgrading = upgrading;
                let result =
                    transition(&work, Some(&state), &admission, &config, &View::default()).unwrap();
                assert_eq!(result.disposition, Disposition::IgnoredPending);
                assert!(matches!(result.update, Update::None));
                assert!(result.effects.is_empty());
            }
        }
    }

    #[test]
    fn permanent_uncertainty_child() {
        let Ok(mode) = std::env::var("FUBE_RA_UNCERTAINTY_CHILD") else {
            return;
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let fault = Arc::new(AtomicBool::new(false));
            let observed = Arc::new(Mutex::new(None));
            let store = Store::new(
                FaultBackend {
                    inner: MemoryBackend::new(),
                    fault: fault.clone(),
                    terminal: mode == "terminal",
                },
                store::Settings::default(),
            )
            .await
            .unwrap();
            let local = NodeInstance {
                id: [4; 16],
                instance: 1,
            };
            let source = NodeInstance {
                id: [8; 16],
                instance: 1,
            };
            let executor = Executor::new(
                Arc::new(ReleasedOwner {
                    inner: Mutex::new(Some(store)),
                    fault: fault.clone(),
                    observed: observed.clone(),
                }),
                Admission {
                    local_node: local.clone(),
                    fm_source: source.clone(),
                    generation: GenerationNumber::default(),
                    owner_ready: true,
                    node_open: true,
                    node_activated: true,
                    fabric_upgrading: false,
                },
                Settings {
                    resolution_poll: Duration::from_secs(60),
                    ..Settings::default()
                },
            )
            .unwrap();
            let add = |id| Command::Add {
                body: Box::new(body(id, &local)),
                source: source.clone(),
                generation: GenerationHeader::default(),
            };
            let budget = Duration::from_secs(3);
            executor.submit(add(2)).unwrap().wait(budget).await.unwrap();
            executor.take_effects();
            fault.store(true, Ordering::SeqCst);
            let uncertain = executor.submit(add(1)).unwrap();
            assert_eq!(uncertain.wait(budget).await, Err(Failure::Unknown));
            let operation = lock(&observed).as_ref().unwrap().clone();
            let error = operation.resolve(budget).await.unwrap_err();
            if mode == "closed" {
                assert_eq!(error.message, "supervisor lost");
            } else {
                assert!(matches!(operation.status(), store::Status::Complete(Err(e))
                    if e.kind == store::ErrorKind::Unknown));
            }
            tokio::time::timeout(budget, async {
                while executor.shared.resolution_polls.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let conflicting = executor
                .submit(Command::RetryOpen(body(1, &local).unit.id))
                .unwrap();
            let unrelated = executor
                .submit(Command::RetryOpen(body(2, &local).unit.id))
                .unwrap();
            unrelated.wait(budget).await.unwrap();
            assert_eq!(
                executor.close(Duration::from_millis(10)).await,
                Err(Failure::Unknown)
            );
            assert_eq!(uncertain.status(), Status::Unknown);
            assert_eq!(conflicting.status(), Status::Pending);
            let snapshot = executor.snapshot([1; 16]);
            assert!(snapshot.fenced && snapshot.committed.is_none());
            assert_eq!(executor.statistics().outstanding, 2);
            assert!(executor.statistics().queued_bytes > 0);
            let effects = executor.take_effects();
            assert_eq!(effects.len(), 1);
            assert_eq!(effects[0].entity, [2; 16]);
            // Instrumented backoff assertion, not a CPU-usage threshold:
            // both immediate-error shapes have polled once and parked for the
            // configured interval while the unrelated operation completed.
            assert_eq!(executor.shared.resolution_polls.load(Ordering::SeqCst), 1);
            assert!(executor.take_effects().is_empty());
        });
        // Permanent uncertainty is intentionally retained until process exit.
        // This bounded child exits; no unknown owner is replaced or "cleaned".
    }

    #[test]
    fn permanent_observation_loss_and_terminal_unknown_back_off_without_releasing_ownership() {
        for mode in ["closed", "terminal"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "entity::tests::permanent_uncertainty_child",
                    "--nocapture",
                ])
                .env("FUBE_RA_UNCERTAINTY_CHILD", mode)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{mode}: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed;"));
        }
    }
}
