//! Node upgrades are distinct from the administrative requests sent to FM.
use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityId {
    pub guid: Guid,
    pub index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityDescription {
    pub id: ActivityId,
    pub kind: fube_core::protocol::NativeActivityType,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientReportFaultRequest {
    pub node_name: String,
    pub fault: NativeFaultType,
    pub replica: i64,
    pub partition: Guid,
    pub force: bool,
    pub activity: ActivityDescription,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientReportFaultReply {
    pub error: i64,
    pub message: String,
}

pub fn client_report_fault_request_message(body: &ClientReportFaultRequest) -> Result<Message> {
    reliability_message(body, "ClientReportFaultRequest", RA_ACTOR, true, None)
}
pub fn decode_client_report_fault_request(message: &Message) -> Result<ClientReportFaultRequest> {
    check_factory(message, "ClientReportFaultRequest", &[RA_ACTOR])?;
    decode_body(message)
}
pub fn client_report_fault_reply_message(body: &ClientReportFaultReply) -> Result<Message> {
    reliability_message(body, "ClientReportFaultReply", RS_ACTOR, true, None)
}
pub fn decode_client_report_fault_reply(message: &Message) -> Result<ClientReportFaultReply> {
    check_factory(message, "ClientReportFaultReply", &[RS_ACTOR])?;
    decode_body(message)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FabricUpgradeSpecification {
    pub version: FabricVersion,
    pub instance: u64,
    pub upgrade_type: NativeUpgradeType,
    pub monitored: bool,
    pub manual: bool,
}

impl FabricUpgradeSpecification {
    pub fn target(&self) -> FabricVersionInstance {
        FabricVersionInstance {
            version: self.version.clone(),
            instance: self.instance,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeUpgradeReply {
    pub application: ApplicationId,
    pub instance: u64,
    pub replicas: ReplicaUp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeFabricUpgradeReply {
    pub version: FabricVersionInstance,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionNotification {
    pub disabled: ObjectArray<Vec<PartitionId>>,
    pub sequence: u64,
}

fn generation(message: &Message, action: &str) -> Result<GenerationHeader> {
    check_factory(message, action, &[RA_ACTOR])?;
    from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())
}

macro_rules! to_ra {
    ($encode:ident, $decode:ident, $action:literal, $ty:ty, $priority:literal) => {
        pub fn $encode(body: &$ty, header: &GenerationHeader) -> Result<Message> {
            reliability_message(body, $action, RA_ACTOR, $priority, Some(header))
        }
        pub fn $decode(message: &Message) -> Result<($ty, GenerationHeader)> {
            let header = generation(message, $action)?;
            Ok((decode_body(message)?, header))
        }
    };
}
macro_rules! to_fm {
    ($encode:ident, $decode:ident, $action:literal, $ty:ty, $priority:literal) => {
        pub fn $encode(body: &$ty) -> Result<Message> {
            reliability_message(body, $action, FM_ACTOR, $priority, None)
        }
        pub fn $decode(message: &Message) -> Result<$ty> {
            check_factory(message, $action, &[FM_ACTOR])?;
            decode_body(message)
        }
    };
}

to_ra!(
    node_upgrade_request_message,
    decode_node_upgrade_request,
    "NodeUpgradeRequest",
    UpgradeDescription,
    false
);
to_fm!(
    node_upgrade_reply_message,
    decode_node_upgrade_reply,
    "NodeUpgradeReply",
    NodeUpgradeReply,
    false
);
to_ra!(
    cancel_application_upgrade_request_message,
    decode_cancel_application_upgrade_request,
    "CancelApplicationUpgradeRequest",
    UpgradeDescription,
    false
);
to_fm!(
    cancel_application_upgrade_reply_message,
    decode_cancel_application_upgrade_reply,
    "CancelApplicationUpgradeReply",
    NodeUpgradeReply,
    false
);
to_ra!(
    node_fabric_upgrade_request_message,
    decode_node_fabric_upgrade_request,
    "NodeFabricUpgradeRequest",
    FabricUpgradeSpecification,
    true
);
to_fm!(
    node_fabric_upgrade_reply_message,
    decode_node_fabric_upgrade_reply,
    "NodeFabricUpgradeReply",
    NodeFabricUpgradeReply,
    true
);
to_ra!(
    cancel_fabric_upgrade_request_message,
    decode_cancel_fabric_upgrade_request,
    "CancelFabricUpgradeRequest",
    FabricUpgradeSpecification,
    true
);
to_fm!(
    cancel_fabric_upgrade_reply_message,
    decode_cancel_fabric_upgrade_reply,
    "CancelFabricUpgradeReply",
    NodeFabricUpgradeReply,
    true
);
to_fm!(
    partition_notification_message,
    decode_partition_notification,
    "PartitionNotification",
    PartitionNotification,
    false
);
to_ra!(
    partition_notification_reply_message,
    decode_partition_notification_reply,
    "PartitionNotificationReply",
    ServiceTypeUpdateReply,
    false
);

pub fn service_busy_message(header: &GenerationHeader) -> Result<Message> {
    envelope(
        vec![
            header::actor(ActorId::new(RA_ACTOR)?)?,
            header::action("ServiceBusy")?,
            priority(true)?,
            header.header()?,
        ],
        Vec::new(),
    )
}

pub fn decode_service_busy(message: &Message) -> Result<GenerationHeader> {
    let header = generation(message, "ServiceBusy")?;
    if !message.body().is_empty() {
        return Err(Error::Protocol("ServiceBusy must be bodyless"));
    }
    Ok(header)
}
