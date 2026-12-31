//! Configured wire metadata. Admission, effect selection and retry policy live
//! with the handlers, not in the operation declarations.
use super::{
    bootstrap::decode_body, peer_intake::Payload, FmClient, Headers, NodeRequest, Properties,
    Result, Role, LIMIT,
};
use fube_ra::protocol::*;
use furpc::{CodecError, DecodeBuf};
use serde::de::DeserializeOwned;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    NodeUp,
    LfumUpload,
    GenerationProposal,
}

impl Method {
    pub(super) const fn action(self) -> &'static str {
        match self {
            Self::NodeUp => "NodeUp",
            Self::LfumUpload => "LFUMUpload",
            Self::GenerationProposal => "GenerationProposal",
        }
    }

    pub(super) fn reply(self) -> (i64, &'static str) {
        match self {
            Self::NodeUp => (RS_ACTOR, "NodeUpAck"),
            Self::LfumUpload => (RA_ACTOR, "LFUMUploadReply"),
            // The original response context does not rewrite FM to FMM.
            Self::GenerationProposal => (FM_ACTOR, "GenerationProposalReply"),
        }
    }

    pub(super) fn accepts_reply(self, props: &Properties) -> bool {
        (props.actor, props.action.as_str()) == self.reply()
            && !props.expects_reply
            && !props.uncorrelated_reply
            && props.high_priority
    }
}

#[derive(Clone, Copy)]
enum Managers {
    FmOnly,
    Both,
}
use Managers::*;

#[derive(Clone, Copy)]
pub(super) struct Route {
    pub action: &'static str,
    pub high_priority: bool,
    pub request: Option<Method>,
    managers: Managers,
    check: fn(&mut DecodeBuf<'_>) -> std::result::Result<(), CodecError>,
}

fn check<T: DeserializeOwned>(src: &mut DecodeBuf<'_>) -> std::result::Result<(), CodecError> {
    decode_body::<T>(src, 4 * LIMIT).map(drop)
}

impl Route {
    const fn message<T: DeserializeOwned>(
        action: &'static str,
        high_priority: bool,
        managers: Managers,
    ) -> Self {
        Self {
            action,
            high_priority,
            request: None,
            managers,
            check: check::<T>,
        }
    }

    const fn request<T: DeserializeOwned>(method: Method) -> Self {
        Self {
            request: Some(method),
            ..Self::message::<T>(method.action(), true, Both)
        }
    }
}

macro_rules! commands {
    ($name:ident, $routes:ident; $($action:ident($body:ty) => $method:ident, $priority:literal, $scope:ident $(, $check:ident)?;)*) => {
        const $routes: &[Route] = &[
            $(Route::message::<$body>(stringify!($action), $priority, $scope),)*
        ];
        #[derive(Clone)]
        pub(in crate::control) enum $name {
            $($action(Payload<$body>),)*
            Unsupported,
        }
        impl $name {
            pub(super) fn decode_action(action: &str, headers: &Headers, src: &mut DecodeBuf<'_>) -> std::result::Result<Self, CodecError> {
                Ok(match action {
                    $(stringify!($action) => Self::$action(Payload::decode_parts(headers, src, stringify!($action))?),)*
                    _ => Self::Unsupported,
                })
            }
        }
        $(impl NodeRequest<$body> {
            pub fn $method(body: &$body, generation: &GenerationHeader) -> Result<Self> {
                $(Self::$check(body, generation)?;)?
                Self::new(body, stringify!($action), $priority, generation)
            }
        })*
    };
}

commands! {
    Incoming, COMMANDS;
    AddInstance(AddInstance) => add_instance, true, FmOnly;
    AddPrimary(AddPrimary) => add_primary, true, FmOnly;
    AddReplica(AddReplica) => add_replica, true, FmOnly;
    RemoveReplica(RemoveReplica) => remove_replica, true, FmOnly;
    RemoveInstance(RemoveInstance) => remove_instance, true, FmOnly;
    DeleteReplica(DeleteReplica) => delete_replica, true, FmOnly;
    DoReconfiguration(DoReconfiguration) => do_reconfiguration, true, FmOnly;
    ReplicaUpReply(ReplicaUp) => replica_up_reply, true, Both, check_replica_owner;
    ReplicaEndpointUpdatedReply(AddInstanceReply) => replica_endpoint_updated_reply, false, FmOnly;
    ServiceTypeNotificationReply(ServiceTypeNotificationReply) => service_type_notification_reply, false, FmOnly;
    ServiceTypeEnabledReply(ServiceTypeUpdateReply) => service_type_enabled_reply, false, FmOnly;
    ServiceTypeDisabledReply(ServiceTypeUpdateReply) => service_type_disabled_reply, false, FmOnly;
    NodeActivateRequest(NodeActivateRequest) => node_activate, false, FmOnly;
    NodeDeactivateRequest(NodeDeactivateRequest) => node_deactivate, false, FmOnly;
    NodeUpdateServiceRequest(NodeUpdateServiceRequest) => node_update_service, false, FmOnly;
}

commands! {
    ManagerCommand, MANAGER_COMMANDS;
    NodeUpgradeRequest(UpgradeDescription) => node_upgrade_request, false, FmOnly;
    CancelApplicationUpgradeRequest(UpgradeDescription) => cancel_application_upgrade_request, false, FmOnly;
    NodeFabricUpgradeRequest(FabricUpgradeSpecification) => node_fabric_upgrade_request, true, FmOnly;
    CancelFabricUpgradeRequest(FabricUpgradeSpecification) => cancel_fabric_upgrade_request, true, FmOnly;
    PartitionNotificationReply(ServiceTypeUpdateReply) => partition_notification_reply, false, FmOnly;
}

macro_rules! reports {
    ($name:ident, $routes:ident; $($action:ident($body:ty) => $method:ident, $priority:literal, $scope:ident;)*) => {
        const $routes: &[Route] = &[
            $(Route::message::<$body>(stringify!($action), $priority, $scope),)*
        ];
        pub(super) enum $name { $($action(Payload<$body>),)* }
        impl $name {
            pub(super) fn decode_action(action: &str, headers: &Headers, src: &mut DecodeBuf<'_>) -> std::result::Result<Self, CodecError> {
                Ok(match action {
                    $(stringify!($action) => Self::$action(Payload::decode_parts(headers, src, stringify!($action))?),)*
                    _ => return Err(CodecError::invalid_payload("unsupported native ingress; no successful ACK")),
                })
            }
        }
        impl FmClient {
            $(pub(super) async fn $method(&mut self, body: &$body) -> Result<()> {
                self.send_body(body, stringify!($action), $priority).await
            })*
        }
    };
}

reports! {
    WireReport, REPORTS;
    AddReplicaReply(AddReplicaReply) => add_replica_reply, true, FmOnly;
    RemoveReplicaReply(RemoveReplicaReply) => remove_replica_reply, true, FmOnly;
    AddInstanceReply(AddInstanceReply) => add_instance_reply, true, FmOnly;
    AddPrimaryReply(AddPrimaryReply) => add_primary_reply, true, FmOnly;
    RemoveInstanceReply(RemoveInstanceReply) => remove_instance_reply, true, Both;
    DeleteReplicaReply(DeleteReplicaReply) => delete_replica_reply, true, Both;
    ReplicaEndpointUpdated(AddInstance) => replica_endpoint_updated, false, FmOnly;
    DoReconfigurationReply(ConfigurationReply) => do_reconfiguration_reply, true, FmOnly;
    ChangeConfiguration(Configuration) => change_configuration, true, FmOnly;
    DatalossReport(Configuration) => data_loss_report, true, FmOnly;
    GenerationUpdateReject(GenerationNumber) => send_generation_reject, true, Both;
    ReplicaUp(ReplicaUp) => send_replica_up, true, Both;
    NodeActivateReply(NodeActivateReply) => node_activate_reply, false, FmOnly;
    NodeDeactivateReply(NodeDeactivateReply) => node_deactivate_reply, false, FmOnly;
    NodeUpdateServiceReply(NodeUpdateServiceReply) => node_update_service_reply, false, FmOnly;
    ReportLoad(ReportLoad) => report_load, false, FmOnly;
    ServiceTypeNotification(ServiceTypeNotification) => service_type_notification, false, FmOnly;
    ServiceTypeEnabled(ServiceTypeUpdate) => service_type_enabled, false, FmOnly;
    ServiceTypeDisabled(ServiceTypeUpdate) => service_type_disabled, false, FmOnly;
}

reports! {
    ManagerResult, MANAGER_RESULTS;
    NodeUpgradeReply(NodeUpgradeReply) => node_upgrade_reply, false, FmOnly;
    CancelApplicationUpgradeReply(NodeUpgradeReply) => cancel_application_upgrade_reply, false, FmOnly;
    NodeFabricUpgradeReply(NodeFabricUpgradeReply) => node_fabric_upgrade_reply, true, FmOnly;
    CancelFabricUpgradeReply(NodeFabricUpgradeReply) => cancel_fabric_upgrade_reply, true, FmOnly;
    PartitionNotification(PartitionNotification) => partition_notification, false, FmOnly;
}

pub(super) const GENERATION_UPDATE: Route =
    Route::message::<GenerationUpdate>("GenerationUpdate", true, Both);
pub(super) const SERVICE_BUSY: Route = Route::message::<()>("ServiceBusy", true, Both);
pub(super) const DEPRECATED_REPLY: Route =
    Route::message::<FailoverUnitReply>("ChangeConfigurationReply", true, FmOnly);

const NODE_ROUTES: &[Route] = &[
    Route::request::<()>(Method::GenerationProposal),
    GENERATION_UPDATE,
    SERVICE_BUSY,
    DEPRECATED_REPLY,
];
const FM_ROUTES: &[Route] = &[
    Route::request::<NodeUp>(Method::NodeUp),
    Route::request::<LfumUpload>(Method::LfumUpload),
];

macro_rules! peers {
    ($($action:ident($body:ident) => $send:ident;)*) => {
        const PEER_ROUTES: &[Route] = &[$(Route::message::<$body>(stringify!($action), true, Both),)*];
        #[derive(Clone)]
        pub(in crate::control) enum PeerIncoming {
            $($body(Payload<$body>),)*
            Unsupported,
        }
        impl PeerIncoming {
            pub(super) fn decode_action(action: &str, headers: &Headers, src: &mut DecodeBuf<'_>) -> std::result::Result<Self, CodecError> {
                Ok(match action {
                    $(stringify!($action) => Self::$body(Payload::decode_parts(headers, src, stringify!($action))?),)*
                    _ => Self::Unsupported,
                })
            }
        }
        impl super::PeerClient {
            $(pub(super) async fn $send(&mut self, target: &NodeInstance, body: &$body, generation: &GenerationHeader) -> Result<()> {
                let route = Route::message::<$body>(stringify!($action), true, Both);
                self.sender.send_peer(target, body, route, generation).await
            })*
        }
    };
}

peers! {
    CreateReplica(CreateReplica) => create_replica;
    CreateReplicaReply(CreateReplicaReply) => create_replica_reply;
    Activate(Activate) => activate;
    ActivateReply(ActivateReply) => activate_reply;
    Deactivate(Deactivate) => deactivate;
    DeactivateReply(DeactivateReply) => deactivate_reply;
    GetLSN(GetLsn) => get_lsn;
    GetLSNReply(GetLsnReply) => get_lsn_reply;
    DoReconfiguration(DoReconfiguration) => continue_swap;
}

pub(super) fn manager_command(action: &str) -> bool {
    MANAGER_COMMANDS.iter().any(|r| r.action == action)
}

pub(super) fn manager_result(action: &str) -> bool {
    MANAGER_RESULTS.iter().any(|r| r.action == action)
}

impl Role {
    pub(super) fn counterpart(self) -> Self {
        match self {
            Self::Fm => Self::Node,
            Self::Node => Self::Fm,
            Self::Fmm => Self::NodeToFmm,
            Self::NodeToFmm => Self::Fmm,
            Self::Peer => Self::Peer,
        }
    }

    pub(super) fn receiver_actor(self) -> i64 {
        match self {
            Self::Fm | Self::Fmm => self.manager_actor(),
            Self::Node | Self::NodeToFmm | Self::Peer => RA_ACTOR,
        }
    }

    pub(super) fn routes(self) -> impl Iterator<Item = &'static Route> {
        let (typed, manager, other) = match self {
            Self::Fm | Self::Fmm => (REPORTS, MANAGER_RESULTS, FM_ROUTES),
            Self::Node | Self::NodeToFmm => (COMMANDS, MANAGER_COMMANDS, NODE_ROUTES),
            Self::Peer => (PEER_ROUTES, &[][..], &[][..]),
        };
        typed
            .iter()
            .chain(manager)
            .chain(other)
            .filter(move |route| !self.is_master() || matches!(route.managers, Both))
    }

    pub(super) fn route(self, props: &Properties) -> Option<&'static Route> {
        if props.actor != self.receiver_actor() || props.uncorrelated_reply {
            return None;
        }
        self.routes().find(|route| {
            route.action == props.action
                && route.request.is_some() == props.expects_reply
                && route.high_priority == props.high_priority
        })
    }
}

pub(super) fn check_body(
    action: &str,
    src: &mut DecodeBuf<'_>,
) -> std::result::Result<(), CodecError> {
    match action {
        "NodeUpAck" => check::<NodeUpAck>(src),
        "GenerationProposalReply" => check::<GenerationProposalReply>(src),
        "GenerationProposal" | "LFUMUploadReply" | "ServiceBusy" if src.is_empty() => Ok(()),
        "GenerationProposal" | "LFUMUploadReply" | "ServiceBusy" => Err(
            CodecError::invalid_payload(format!("{action} must be bodyless")),
        ),
        _ => {
            let route = [Role::Node, Role::Fm, Role::Peer]
                .into_iter()
                .flat_map(Role::routes)
                .find(|r| r.action == action)
                .ok_or_else(|| {
                    CodecError::invalid_payload("unsupported native action retained at boundary")
                })?;
            (route.check)(src)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{inbound, outbound};
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn configured_routes_cover_the_selected_boundary_and_deprecated_rejection() {
        let mut expected = HashSet::new();
        for line in include_str!("../../../../../../docs/cluster/NativeRaRegistry.csv")
            .lines()
            .skip(1)
        {
            let fields: Vec<_> = line.splitn(11, ',').collect();
            let (action, actor, class) = (fields[1], fields[3], fields[5]);
            if fields[4] != "true"
                || !(fields[10].contains("selected") || class == "explicitly-deprecated")
            {
                continue;
            }
            if !class.starts_with("peer-") {
                expected.insert((action, actor, false));
            }
            if class.starts_with("peer-") || class == "dual-direction-reconfiguration" {
                expected.insert((action, actor, true));
            }
        }
        let mut actual = HashSet::new();
        for role in [Role::Node, Role::Fm, Role::NodeToFmm, Role::Fmm, Role::Peer] {
            let mut seen = HashSet::new();
            for route in role.routes() {
                assert!(seen.insert(route.action), "duplicate {}", route.action);
                // The registry records the factory actor, before the FMM rewrite.
                let actor = match role.receiver_actor() {
                    FM_ACTOR | FMM_ACTOR => "FM",
                    RA_ACTOR => "RA",
                    _ => unreachable!(),
                };
                actual.insert((route.action, actor, role == Role::Peer));
                if let Some(method) = route.request {
                    let (actor, action) = method.reply();
                    let receiver = match actor {
                        FM_ACTOR => "FM",
                        RA_ACTOR => "RA",
                        RS_ACTOR => "RS",
                        _ => panic!("unexpected correlated reply actor for {action}"),
                    };
                    actual.insert((action, receiver, false));
                    assert!(!role.counterpart().routes().any(|r| r.action == action));
                }
            }
        }
        assert_eq!(actual, expected);
    }

    #[test]
    fn replica_control_cannot_cross_domains_or_become_a_correlated_call() {
        let command =
            add_replica_message(&AddReplica::default(), &GenerationHeader::default()).unwrap();
        let result = add_replica_reply_message(&AddReplicaReply::default(), Owner::Fm).unwrap();
        for (message, sender, receiver, master) in [
            (command, Role::Fm, Role::Node, Role::NodeToFmm),
            (result, Role::Node, Role::Fm, Role::Fmm),
        ] {
            inbound(receiver, &message).unwrap();
            outbound(sender, &message, false).unwrap();
            assert!(outbound(sender, &message, true).is_err());
            assert!(inbound(sender, &message).is_err());
            let mut props = Properties::new(&message).unwrap();
            props.high_priority = false;
            assert!(receiver.route(&props).is_none());
            props.high_priority = true;
            props.actor = master.receiver_actor();
            assert!(master.route(&props).is_none());
        }
    }
}
