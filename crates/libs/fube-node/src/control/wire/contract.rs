//! Configured FM/RA operations. Direction fixes the actor and generation policy:
//! commands carry the FM's generation; one-way reports do not inherit it.
use super::{
    one_way,
    operations::{self, Operation},
    peer_intake::Payload,
    FmClient, FmPayload, FmReport, Headers, ManagerReport, NodeRequest, Properties, Result, Role,
};
use fube_ra::entity::Upgrade;
use fube_ra::protocol::*;
use furpc::{CodecError, DecodeBuf, Decoder};

mod exchanges;
pub use exchanges::Method;
pub(super) use exchanges::{
    check_exchange, Exchange, Propose, Register, RequestGeneration, Upload,
};

#[derive(Clone, Copy)]
enum Managers {
    FmOnly,
    Both,
}
use Managers::*;

pub(super) struct Route {
    pub action: &'static str,
    pub high_priority: bool,
    pub request: Option<Method>,
    managers: Managers,
}

impl Route {
    const fn one_way(action: &'static str, high_priority: bool, managers: Managers) -> Self {
        Self {
            action,
            high_priority,
            request: None,
            managers,
        }
    }

    const fn request(method: Method) -> Self {
        Self {
            request: Some(method),
            ..Self::one_way(method.action(), true, Both)
        }
    }

    const fn peer(action: &'static str) -> Self {
        Self::one_way(action, true, Both)
    }
}

// Raw predecode and foreign-action checks must use the same bounded body codecs.
macro_rules! body_check {
    ($name:ident, $($action:ident($body:ty);)*) => {
        pub(super) fn $name(
            action: &str,
            src: &mut DecodeBuf<'_>,
        ) -> Option<std::result::Result<(), CodecError>> {
            match action {
                $(stringify!($action) => Some(one_way::Budgeted::<$body>::default().decode(src).map(drop)),)*
                _ => None,
            }
        }
    };
}

macro_rules! node_request {
    ($action:ident, $body:ty, $method:ident, $priority:literal $(, $check:ident)?) => {
        impl NodeRequest<$body> {
            pub fn $method(body: &$body, generation: &GenerationHeader) -> Result<Self> {
                $(Self::$check(body, generation)?;)?
                Self::new(body, stringify!($action), $priority, generation)
            }
        }
    };
}

macro_rules! commands {
    ($($action:ident($body:ty) => $method:ident, $priority:literal, $managers:ident $(, $check:ident)?;)*
     @operations
     $($op:ident($input:ty) => $send:ident, $high:literal, $wrap:expr;)*) => {
        body_check!(check_command, $($action($body);)* $($op($input);)*);
        const COMMANDS: &[Route] = &[
            $(Route::one_way(stringify!($action), $priority, $managers),)*
            $(Route::one_way(stringify!($op), $high, FmOnly),)*
        ];

        $(node_request!($action, $body, $method, $priority $(, $check)?);)*
        $(node_request!($op, $input, $send, $high);)*

        #[derive(Clone)]
        pub(in crate::control) enum Incoming {
            $($action(Payload<$body>),)*
            Unsupported,
        }

        impl Incoming {
            pub(super) fn decode_parts(
                headers: &Headers,
                src: &mut DecodeBuf<'_>,
            ) -> std::result::Result<(String, Self), CodecError> {
                let action = Properties::from_headers(headers)
                    .map_err(CodecError::invalid_payload)?.action;
                let incoming = Self::decode_action(&action, headers, src)?;
                Ok((action, incoming))
            }

            fn decode_action(
                action: &str,
                headers: &Headers,
                src: &mut DecodeBuf<'_>,
            ) -> std::result::Result<Self, CodecError> {
                Ok(match action {
                    $(stringify!($action) => Self::$action(
                        Payload::decode_parts(headers, src, stringify!($action))?
                    ),)*
                    _ => {
                        // Keep foreign action failures at their original admission points.
                        one_way::discard(headers, src)?;
                        Self::Unsupported
                    }
                })
            }
        }

        // Manager operations validate generation before body decode. Ordinary
        // entity commands defer factory checks until after placement admission.
        pub(super) fn node_call(
            action: &str,
            headers: &Headers,
            src: &mut DecodeBuf<'_>,
        ) -> std::result::Result<one_way::Call, CodecError> {
            let operation = match action {
                $(stringify!($op) => {
                    let header = operations::generation(headers)?;
                    let body = one_way::Budgeted::<$input>::default().decode(src)?;
                    let wrap = $wrap;
                    wrap(body, header)
                },)*
                _ => return Incoming::decode_action(action, headers, src).map(one_way::Call::Fm),
            };
            Ok(one_way::Call::Operation(Box::new(operation)))
        }
    };
}

commands! {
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

    @operations
    NodeUpgradeRequest(UpgradeDescription) => node_upgrade_request, false,
        |body, header| Operation::Upgrade(Upgrade::Application(Box::new(body)), false, header);
    CancelApplicationUpgradeRequest(UpgradeDescription) => cancel_application_upgrade_request, false,
        |body, header| Operation::Upgrade(Upgrade::Application(Box::new(body)), true, header);
    NodeFabricUpgradeRequest(FabricUpgradeSpecification) => node_fabric_upgrade_request, true,
        |body, header| Operation::Upgrade(Upgrade::Fabric(body), false, header);
    CancelFabricUpgradeRequest(FabricUpgradeSpecification) => cancel_fabric_upgrade_request, true,
        |body, header| Operation::Upgrade(Upgrade::Fabric(body), true, header);
    PartitionNotificationReply(ServiceTypeUpdateReply) => partition_notification_reply, false,
        Operation::Partition;
}

// Keep the public FmReport shape, including the grouped lifecycle variants.
macro_rules! reports {
    ($($action:ident($body:ty) => $method:ident, $priority:literal, $managers:ident, $wrap:expr;)*
     @operations
     $($op:ident($input:ty) => $send:ident, $high:literal, $report:expr;)*) => {
        body_check!(check_report, $($action($body);)* $($op($input);)*);
        const REPORTS: &[Route] = &[
            $(Route::one_way(stringify!($action), $priority, $managers),)*
            $(Route::one_way(stringify!($op), $high, FmOnly),)*
        ];

        impl FmReport {
            #[deny(unreachable_patterns)]
            fn decode_action(
                action: &str,
                headers: &Headers,
                src: &mut DecodeBuf<'_>,
            ) -> std::result::Result<Self, CodecError> {
                Ok(match action {
                    $(stringify!($action) => {
                        let wrap = $wrap;
                        wrap(FmPayload::<$body>::decode(headers, src, stringify!($action))?)
                    },)*
                    _ => return Err(CodecError::invalid_payload(
                        "unsupported native ingress; no successful ACK",
                    )),
                })
            }
        }

        impl FmClient {
            $(pub(super) async fn $method(&mut self, body: &$body) -> Result<()> {
                self.send_body(body, stringify!($action), $priority).await
            })*
            $(pub(super) async fn $send(&mut self, body: &$input) -> Result<()> {
                self.send_body(body, stringify!($op), $high).await
            })*
        }

        pub(super) fn fm_call(
            headers: &Headers,
            src: &mut DecodeBuf<'_>,
        ) -> std::result::Result<one_way::Call, CodecError> {
            let action = Properties::from_headers(headers)
                .map_err(CodecError::invalid_payload)?.action;
            let report = match action.as_str() {
                $(stringify!($op) => {
                    operations::check(headers)?;
                    let wrap = $report;
                    wrap(one_way::Budgeted::<$input>::default().decode(src)?)
                },)*
                _ => return FmReport::decode_action(&action, headers, src).map(one_way::Call::Report),
            };
            Ok(one_way::Call::ManagerReport(Box::new(report)))
        }
    };
}

reports! {
    AddReplicaReply(AddReplicaReply) => add_replica_reply, true, FmOnly, Self::AddReplicaReply;
    RemoveReplicaReply(RemoveReplicaReply) => remove_replica_reply, true, FmOnly, Self::RemoveReplicaReply;
    AddInstanceReply(AddInstanceReply) => add_instance_reply, true, FmOnly,
        |payload| Self::LifecycleReply { primary: false, removing: false, payload };
    AddPrimaryReply(AddPrimaryReply) => add_primary_reply, true, FmOnly,
        |payload| Self::LifecycleReply { primary: true, removing: false, payload };
    RemoveInstanceReply(RemoveInstanceReply) => remove_instance_reply, true, Both,
        |payload| Self::LifecycleReply { primary: false, removing: true, payload };
    DeleteReplicaReply(DeleteReplicaReply) => delete_replica_reply, true, Both,
        |payload| Self::LifecycleReply { primary: true, removing: true, payload };
    ReplicaEndpointUpdated(AddInstance) => replica_endpoint_updated, false, FmOnly, Self::ReplicaEndpointUpdated;
    DoReconfigurationReply(ConfigurationReply) => do_reconfiguration_reply, true, FmOnly, Self::DoReconfigurationReply;
    ChangeConfiguration(Configuration) => change_configuration, true, FmOnly, Self::ChangeConfiguration;
    DatalossReport(Configuration) => data_loss_report, true, FmOnly, Self::DataLossReport;
    GenerationUpdateReject(GenerationNumber) => send_generation_reject, true, Both, Self::GenerationUpdateReject;
    ReplicaUp(ReplicaUp) => send_replica_up, true, Both, Self::ReplicaUp;
    NodeActivateReply(NodeActivateReply) => node_activate_reply, false, FmOnly,
        |payload| Self::NodeActivationReply { activate: true, payload };
    NodeDeactivateReply(NodeDeactivateReply) => node_deactivate_reply, false, FmOnly,
        |payload| Self::NodeActivationReply { activate: false, payload };
    NodeUpdateServiceReply(NodeUpdateServiceReply) => node_update_service_reply, false, FmOnly, Self::NodeUpdateServiceReply;
    ReportLoad(ReportLoad) => report_load, false, FmOnly, Self::ReportLoad;
    ServiceTypeNotification(ServiceTypeNotification) => service_type_notification, false, FmOnly, Self::ServiceTypeNotification;
    ServiceTypeEnabled(ServiceTypeUpdate) => service_type_enabled, false, FmOnly,
        |payload| Self::ServiceTypeStatus { enabled: true, payload };
    ServiceTypeDisabled(ServiceTypeUpdate) => service_type_disabled, false, FmOnly,
        |payload| Self::ServiceTypeStatus { enabled: false, payload };

    @operations
    NodeUpgradeReply(NodeUpgradeReply) => node_upgrade_reply, false,
        |body| ManagerReport::Application { cancel: false, body };
    CancelApplicationUpgradeReply(NodeUpgradeReply) => cancel_application_upgrade_reply, false,
        |body| ManagerReport::Application { cancel: true, body };
    NodeFabricUpgradeReply(NodeFabricUpgradeReply) => node_fabric_upgrade_reply, true,
        |body| ManagerReport::Fabric { cancel: false, body };
    CancelFabricUpgradeReply(NodeFabricUpgradeReply) => cancel_fabric_upgrade_reply, true,
        |body| ManagerReport::Fabric { cancel: true, body };
    PartitionNotification(PartitionNotification) => partition_notification, false,
        ManagerReport::Partitions;
}

pub(super) const GENERATION_UPDATE: Route = Route::one_way("GenerationUpdate", true, Both);
pub(super) const SERVICE_BUSY: Route = Route::one_way("ServiceBusy", true, Both);

const NODE_ROUTES: &[Route] = &[
    Route::request(Method::GenerationProposal),
    GENERATION_UPDATE,
    Route::one_way("ChangeConfigurationReply", true, FmOnly),
    SERVICE_BUSY,
];

const FM_ROUTES: &[Route] = &[
    Route::request(Method::NodeUp),
    Route::request(Method::LfumUpload),
];

const PEER_ROUTES: &[Route] = &[
    Route::peer("CreateReplica"),
    Route::peer("CreateReplicaReply"),
    Route::peer("Activate"),
    Route::peer("ActivateReply"),
    Route::peer("Deactivate"),
    Route::peer("DeactivateReply"),
    Route::peer("GetLSN"),
    Route::peer("GetLSNReply"),
    Route::peer("DoReconfiguration"),
];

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
        let (typed, other) = match self {
            Self::Fm | Self::Fmm => (REPORTS, FM_ROUTES),
            Self::Node | Self::NodeToFmm => (COMMANDS, NODE_ROUTES),
            Self::Peer => (PEER_ROUTES, &[][..]),
        };
        typed
            .iter()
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

#[cfg(test)]
mod tests {
    use super::super::{inbound, outbound};
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn configured_routes_are_unique_native_boundary_actions_for_the_receiver() {
        let registry: HashSet<_> =
            include_str!("../../../../../../docs/cluster/NativeRaRegistry.csv")
                .lines()
                .filter_map(|line| {
                    let mut fields = line.splitn(6, ',');
                    let action = fields.nth(1)?;
                    let actor = fields.nth(1)?;
                    (fields.next()? == "true").then_some((action, actor))
                })
                .collect();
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
                assert!(
                    registry.contains(&(route.action, actor)),
                    "missing native {actor} route for {}",
                    route.action
                );
                if let Some(method) = route.request {
                    let (actor, action) = method.reply();
                    let receiver = match actor {
                        FM_ACTOR => "FM",
                        RA_ACTOR => "RA",
                        RS_ACTOR => "RS",
                        _ => panic!("unexpected correlated reply actor for {action}"),
                    };
                    assert!(
                        registry.contains(&(action, receiver)),
                        "missing native {receiver} reply for {action}"
                    );
                    assert!(!role.counterpart().routes().any(|r| r.action == action));
                }
            }
        }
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
