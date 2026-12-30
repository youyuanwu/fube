//! One-way RA operations on the original manager link. Hosting completions
//! and retry scheduling remain with the caller, not the transport.
use super::{
    bootstrap::{decode_body, unique},
    err, one_way, Headers, Incoming, Link, Result, LIMIT,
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
    Busy(GenerationHeader),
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

fn check(headers: &Headers) -> std::result::Result<(), CodecError> {
    for id in [header::ACTOR, header::ACTION, header::HIGH_PRIORITY] {
        unique(headers, id).map_err(CodecError::invalid_payload)?;
    }
    Ok(())
}

pub(super) fn operation(
    headers: &Headers,
    src: &mut DecodeBuf<'_>,
    action: &str,
) -> std::result::Result<Operation, CodecError> {
    check(headers)?;
    let record = unique(
        headers,
        HeaderId::new(GENERATION_HEADER).map_err(CodecError::invalid_payload)?,
    )
    .map_err(CodecError::invalid_payload)?;
    let header = super::decode(record.value()).map_err(CodecError::invalid_payload)?;
    let cancel = action.starts_with("Cancel");
    Ok(match action {
        "NodeUpgradeRequest" | "CancelApplicationUpgradeRequest" => Operation::Upgrade(
            Upgrade::Application(Box::new(decode_body(src, 4 * LIMIT)?)),
            cancel,
            header,
        ),
        "NodeFabricUpgradeRequest" | "CancelFabricUpgradeRequest" => Operation::Upgrade(
            Upgrade::Fabric(decode_body(src, 4 * LIMIT)?),
            cancel,
            header,
        ),
        "PartitionNotificationReply" => Operation::Partition(decode_body(src, 4 * LIMIT)?, header),
        "ServiceBusy" if src.is_empty() => Operation::Busy(header),
        _ => {
            return Err(CodecError::invalid_payload(
                "unsupported RA operation or body",
            ))
        }
    })
}

pub(super) fn report(
    headers: &Headers,
    src: &mut DecodeBuf<'_>,
    action: &str,
) -> std::result::Result<ManagerReport, CodecError> {
    check(headers)?;
    let cancel = action.starts_with("Cancel");
    Ok(match action {
        "NodeUpgradeReply" | "CancelApplicationUpgradeReply" => ManagerReport::Application {
            cancel,
            body: decode_body(src, 4 * LIMIT)?,
        },
        "NodeFabricUpgradeReply" | "CancelFabricUpgradeReply" => ManagerReport::Fabric {
            cancel,
            body: decode_body(src, 4 * LIMIT)?,
        },
        "PartitionNotification" => ManagerReport::Partitions(decode_body(src, 4 * LIMIT)?),
        _ => return Err(CodecError::invalid_payload("unsupported manager report")),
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
        let one_way::Call::Operation(operation) = &self.prepared_on(link)?.call else {
            return Err("not a manager operation".into());
        };
        let source = link.remote();
        match operation.as_ref() {
            Operation::Upgrade(body, cancel, header) => executor
                .process_upgrade(source, header, body.clone(), *cancel, version)
                .map(OperationResult::Upgrade)
                .map_err(err),
            Operation::Partition(body, header) => executor
                .partition_notification_reply(source, header, body.clone())
                .map(OperationResult::Partition)
                .map_err(err),
            Operation::Busy(header) => {
                executor.service_busy(source, header).map_err(err)?;
                Ok(OperationResult::ServiceBusy)
            }
        }
    }
}

impl Link {
    pub async fn upgrade_reply(&self, progress: &UpgradeProgress) -> Result<()> {
        let mut sender = one_way::Sender::new(self)?;
        match progress {
            UpgradeProgress::ApplicationReply { cancel, body } => {
                let action = if *cancel {
                    "CancelApplicationUpgradeReply"
                } else {
                    "NodeUpgradeReply"
                };
                sender
                    .send(one_way::request(body, action, FM_ACTOR, false, None)?)
                    .await
            }
            UpgradeProgress::FabricReply { cancel, body } => {
                let action = if *cancel {
                    "CancelFabricUpgradeReply"
                } else {
                    "NodeFabricUpgradeReply"
                };
                sender
                    .send(one_way::request(body, action, FM_ACTOR, true, None)?)
                    .await
            }
            _ => Err("upgrade has no semantic reply".into()),
        }
    }

    pub async fn partition_notification(&self, body: &PartitionNotification) -> Result<()> {
        one_way::Sender::new(self)?
            .send(one_way::request(
                body,
                "PartitionNotification",
                FM_ACTOR,
                false,
                None,
            )?)
            .await
    }
}
