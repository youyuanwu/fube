//! Configured FM/RA operations. Direction fixes the actor and generation policy:
//! commands carry the FM's generation; one-way reports do not inherit it.
use super::{
    one_way, peer_intake::Payload, FmClient, FmPayload, FmReport, Headers, NodeRequest, Properties,
    Result, Role,
};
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

macro_rules! commands {
    ($($action:ident($body:ty) => $method:ident, $priority:literal, $managers:ident $(, $check:ident)?;)*) => {
        body_check!(check_command, $($action($body);)*);
        const COMMANDS: &[Route] = &[
            $(Route::one_way(stringify!($action), $priority, $managers),)*
        ];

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
                let incoming = match action.as_str() {
                    $(stringify!($action) => Self::$action(
                        Payload::decode_parts(headers, src, stringify!($action))?
                    ),)*
                    _ => {
                        // Keep foreign action failures at their original admission points.
                        one_way::discard(headers, src)?;
                        Self::Unsupported
                    }
                };
                Ok((action, incoming))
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

// Keep the public FmReport shape, including the grouped lifecycle variants.
macro_rules! reports {
    ($($action:ident($body:ty) => $method:ident, $priority:literal, $managers:ident, $wrap:expr;)*) => {
        body_check!(check_report, $($action($body);)*);
        const REPORTS: &[Route] = &[
            $(Route::one_way(stringify!($action), $priority, $managers),)*
        ];

        impl FmReport {
            #[deny(unreachable_patterns)]
            pub(super) fn decode_parts(
                headers: &Headers,
                src: &mut DecodeBuf<'_>,
            ) -> std::result::Result<Self, CodecError> {
                let action = Properties::from_headers(headers)
                    .map_err(CodecError::invalid_payload)?.action;
                Ok(match action.as_str() {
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
}

pub(super) const GENERATION_UPDATE: Route = Route::one_way("GenerationUpdate", true, Both);

const NODE_ROUTES: &[Route] = &[
    Route::request(Method::GenerationProposal),
    GENERATION_UPDATE,
    Route::one_way("ChangeConfigurationReply", true, FmOnly),
    Route::one_way("ServiceBusy", true, Both),
    Route::one_way("PartitionNotificationReply", false, FmOnly),
    Route::one_way("NodeUpgradeRequest", false, FmOnly),
    Route::one_way("CancelApplicationUpgradeRequest", false, FmOnly),
    Route::one_way("NodeFabricUpgradeRequest", true, FmOnly),
    Route::one_way("CancelFabricUpgradeRequest", true, FmOnly),
];

const FM_ROUTES: &[Route] = &[
    Route::request(Method::NodeUp),
    Route::request(Method::LfumUpload),
    Route::one_way("NodeUpgradeReply", false, FmOnly),
    Route::one_way("CancelApplicationUpgradeReply", false, FmOnly),
    Route::one_way("NodeFabricUpgradeReply", true, FmOnly),
    Route::one_way("CancelFabricUpgradeReply", true, FmOnly),
    Route::one_way("PartitionNotification", false, FmOnly),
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
