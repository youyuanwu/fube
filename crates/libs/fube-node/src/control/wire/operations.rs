//! One-way RA operations on the original manager link. Hosting completions
//! and retry scheduling remain with the caller, not the transport.
use super::{
    bootstrap::unique,
    contract::{ManagerCommand, ManagerResult},
    err, one_way, FmClient, Headers, Incoming, Link, Result,
};
use fube_ra::{
    entity::{Disposition, Executor, Upgrade, UpgradeProgress},
    protocol::*,
};
use furpc::{header, CodecError, DecodeBuf, HeaderId};

#[derive(Clone)]
pub(in crate::control) enum Operation {
    Upgrade(Upgrade, bool, GenerationHeader),
    Partition(ServiceTypeUpdateReply, GenerationHeader),
}

#[derive(Debug, Clone, PartialEq)]
pub enum ManagerReport {
    Application {
        cancel: bool,
        body: NodeUpgradeReply,
    },
    Fabric {
        cancel: bool,
        body: NodeFabricUpgradeReply,
    },
    Partitions(PartitionNotification),
}

pub enum OperationResult {
    Upgrade(UpgradeProgress),
    Partition(Disposition),
    ServiceBusy,
}

pub(super) fn check(headers: &Headers) -> std::result::Result<(), CodecError> {
    for id in [header::ACTOR, header::ACTION, header::HIGH_PRIORITY] {
        unique(headers, id).map_err(CodecError::invalid_payload)?;
    }
    Ok(())
}

pub(super) fn generation(headers: &Headers) -> std::result::Result<GenerationHeader, CodecError> {
    check(headers)?;
    let record = unique(
        headers,
        HeaderId::new(GENERATION_HEADER).map_err(CodecError::invalid_payload)?,
    )
    .map_err(CodecError::invalid_payload)?;
    super::decode(record.value()).map_err(CodecError::invalid_payload)
}

pub(super) fn command(
    action: &str,
    headers: &Headers,
    src: &mut DecodeBuf<'_>,
) -> std::result::Result<Operation, CodecError> {
    use ManagerCommand::*;
    let header = generation(headers)?;
    Ok(match ManagerCommand::decode_action(action, headers, src)? {
        NodeUpgradeRequest(body) => Operation::Upgrade(
            Upgrade::Application(Box::new(body.into_body())),
            false,
            header,
        ),
        CancelApplicationUpgradeRequest(body) => Operation::Upgrade(
            Upgrade::Application(Box::new(body.into_body())),
            true,
            header,
        ),
        NodeFabricUpgradeRequest(body) => {
            Operation::Upgrade(Upgrade::Fabric(body.into_body()), false, header)
        }
        CancelFabricUpgradeRequest(body) => {
            Operation::Upgrade(Upgrade::Fabric(body.into_body()), true, header)
        }
        PartitionNotificationReply(body) => Operation::Partition(body.into_body(), header),
        Unsupported => return Err(CodecError::invalid_payload("unsupported manager command")),
    })
}

pub(super) fn report(
    action: &str,
    headers: &Headers,
    src: &mut DecodeBuf<'_>,
) -> std::result::Result<ManagerReport, CodecError> {
    use ManagerResult::*;
    check(headers)?;
    Ok(match ManagerResult::decode_action(action, headers, src)? {
        NodeUpgradeReply(body) => ManagerReport::Application {
            cancel: false,
            body: body.into_body(),
        },
        CancelApplicationUpgradeReply(body) => ManagerReport::Application {
            cancel: true,
            body: body.into_body(),
        },
        NodeFabricUpgradeReply(body) => ManagerReport::Fabric {
            cancel: false,
            body: body.into_body(),
        },
        CancelFabricUpgradeReply(body) => ManagerReport::Fabric {
            cancel: true,
            body: body.into_body(),
        },
        PartitionNotification(body) => ManagerReport::Partitions(body.into_body()),
    })
}

impl Incoming {
    pub fn manager_report(&self, link: &Link) -> Result<ManagerReport> {
        match &self.prepared_on(link)?.call {
            one_way::Call::ManagerReport(body) => Ok(*body.clone()),
            _ => Err("not a manager operation report".into()),
        }
    }

    pub fn process_ra_operation(
        &self,
        link: &Link,
        executor: &Executor,
        version: &FabricVersionInstance,
    ) -> Result<OperationResult> {
        link.ra_owner(executor)?;
        let source = link.remote();
        let operation = match &self.prepared_on(link)?.call {
            one_way::Call::Operation(operation) => operation.as_ref(),
            one_way::Call::ServiceBusy(header) => {
                executor.service_busy(source, header).map_err(err)?;
                return Ok(OperationResult::ServiceBusy);
            }
            _ => return Err("not a manager operation".into()),
        };
        match operation {
            Operation::Upgrade(body, cancel, header) => executor
                .process_upgrade(source, header, body.clone(), *cancel, version)
                .map(OperationResult::Upgrade)
                .map_err(err),
            Operation::Partition(body, header) => executor
                .partition_notification_reply(source, header, body.clone())
                .map(OperationResult::Partition)
                .map_err(err),
        }
    }
}

impl Link {
    pub async fn upgrade_reply(&self, progress: &UpgradeProgress) -> Result<()> {
        let mut client = FmClient::new(self)?;
        match progress {
            UpgradeProgress::ApplicationReply {
                cancel: false,
                body,
            } => client.node_upgrade_reply(body).await,
            UpgradeProgress::ApplicationReply { cancel: true, body } => {
                client.cancel_application_upgrade_reply(body).await
            }
            UpgradeProgress::FabricReply {
                cancel: false,
                body,
            } => client.node_fabric_upgrade_reply(body).await,
            UpgradeProgress::FabricReply { cancel: true, body } => {
                client.cancel_fabric_upgrade_reply(body).await
            }
            _ => Err("upgrade has no semantic reply".into()),
        }
    }

    pub async fn partition_notification(&self, body: &PartitionNotification) -> Result<()> {
        FmClient::new(self)?.partition_notification(body).await
    }
}
