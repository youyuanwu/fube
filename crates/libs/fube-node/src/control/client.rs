//! RA client request/reply boundary. The caller retains the correlated
//! receiver context and submits detail work to the captured RAP host.
use super::{err, Result};
use fube_ra::{
    entity as ra,
    protocol::{self, query::*, NativeReplicaRole},
};
use fubst::serde::{Guid, Pointer};
use furpc::Message;
use std::{collections::BTreeMap, time::Duration};

const INVALID_ARGUMENT: i64 = 0x80070057u32 as i32 as i64;
const INVALID_OPERATION: i64 = 0x80071bfdu32 as i32 as i64;

pub enum ClientOperation {
    Reply(Message),
    Fault(ra::ClientFaultTicket),
    Detail(Box<ra::ReplicaDetailQuery>),
}

fn role(value: NativeReplicaRole) -> i64 {
    match value {
        NativeReplicaRole::None => 1,
        NativeReplicaRole::Primary => 2,
        NativeReplicaRole::Idle => 3,
        NativeReplicaRole::Secondary => 4,
        _ => 0,
    }
}

fn project(item: ra::DeployedReplica) -> ReplicaResult {
    use ra::{ConfigurationStage as C, SwapStage as S};
    let phase = match (item.swap, item.reconfiguration) {
        (Some(S::Demote), _) => 2,
        (Some(S::AbortDemote), _) => 7,
        (Some(S::GetLsn | S::DataLoss), _) => 3,
        (Some(S::Catchup), _) | (_, Some(C::Catchup)) => 4,
        (Some(S::Deactivate), _) | (_, Some(C::Deactivate)) => 5,
        (Some(S::Activate | S::End), _) | (_, Some(C::Activate | C::End)) => 6,
        _ => 1,
    };
    let reconfiguration = if item.stateful {
        ReconfigurationInformation {
            previous_role: item.roles.map_or(0, |roles| role(roles.0)),
            phase,
            kind: if phase == 1 {
                4
            } else if item.failover {
                2
            } else if item.swap.is_some() {
                1
            } else {
                3
            },
            started: 0,
        }
    } else {
        ReconfigurationInformation::default()
    };
    ReplicaResult {
        kind: if item.stateful { 2 } else { 1 },
        service: item.service,
        service_type: item.service_type,
        manifest_version: String::new(),
        code_package: item.code_package,
        partition: Guid(item.unit),
        replica: if item.stateful { item.replica } else { 0 },
        instance: if item.stateful { 0 } else { item.replica },
        role: if item.stateful {
            item.roles.map_or(0, |roles| role(roles.1))
        } else {
            1
        },
        status: match item.status {
            ra::ReplicaStatus::InBuild => 1,
            ra::ReplicaStatus::StandBy => 2,
            ra::ReplicaStatus::Ready => 3,
            ra::ReplicaStatus::Down => 4,
            ra::ReplicaStatus::Dropped => 5,
        },
        address: item.location,
        manifest: item.manifest,
        activation: Pointer(None),
        host_pid: 0,
        reconfiguration,
    }
}

pub fn admit(executor: &ra::Executor, request: &Message) -> Result<ClientOperation> {
    super::wire::bounded(request).map_err(err)?;
    match super::wire::action(request)?.as_str() {
        "ClientReportFaultRequest" => {
            let fault = protocol::decode_client_report_fault_request(request).map_err(err)?;
            executor
                .client_report_fault(fault)
                .map(ClientOperation::Fault)
                .map_err(err)
        }
        "QueryRequest" => {
            let query = decode_request(request).map_err(err)?;
            let error = |code| error_message(code).map(ClientOperation::Reply).map_err(err);
            if query.kind != 0 || !matches!(query.name, LIST | DETAIL) {
                return error(INVALID_OPERATION);
            }
            let mut args = BTreeMap::new();
            for Argument(key, value) in query.arguments.values.0 {
                if args.insert(key.name.to_ascii_lowercase(), value).is_some() {
                    return error(INVALID_ARGUMENT);
                }
            }
            let get = |key: &str| args.get(key).map(String::as_str);
            let manifest = get("servicemanifestname");
            let partition = match get("partitionid").map(uuid::Uuid::parse_str).transpose() {
                Ok(id) => id.map(|id| id.to_bytes_le()),
                Err(_) => return error(INVALID_ARGUMENT),
            };
            if query.name == LIST {
                let Some(application) = get("applicationname") else {
                    return error(INVALID_ARGUMENT);
                };
                match executor.deployed_replicas(application, manifest, partition) {
                    Ok(list) => list_message(list.into_iter().map(project).collect())
                        .map(ClientOperation::Reply)
                        .map_err(err),
                    Err(_) => error(INVALID_ARGUMENT),
                }
            } else {
                let Some(id) = partition else {
                    return error(INVALID_ARGUMENT);
                };
                let replica = match get("replicaid").map(str::parse).transpose() {
                    Ok(id) => id.unwrap_or(0),
                    Err(_) => return error(INVALID_ARGUMENT),
                };
                match executor.replica_detail(id, replica, manifest) {
                    Ok(detail) => Ok(ClientOperation::Detail(Box::new(detail))),
                    Err(ra::ReplicaQueryError::ObjectClosed) => error(0x80071bfeu32 as i32 as i64),
                    Err(ra::ReplicaQueryError::ReplicaDoesNotExist) => {
                        error(0x80071be8u32 as i32 as i64)
                    }
                    Err(ra::ReplicaQueryError::InvalidArgument) => error(INVALID_ARGUMENT),
                }
            }
        }
        _ => Err("unsupported RA client action".into()),
    }
}

pub async fn fault_reply(ticket: &ra::ClientFaultTicket, budget: Duration) -> Result<Message> {
    protocol::client_report_fault_reply_message(&ticket.resolve(budget).await.map_err(err)?)
        .map_err(err)
}

pub fn detail_reply<R: serde::Serialize, S: serde::Serialize>(
    executor: &ra::Executor,
    query: ra::ReplicaDetailQuery,
    mut result: DetailResult<R, S>,
) -> Result<Message> {
    let body = query.body();
    let stateful = body.service.stateful;
    if result.partition != body.unit.id.guid
        || result.service != body.service.name
        || result.kind != if stateful { 2 } else { 1 }
        || (if stateful {
            result.replica
        } else {
            result.instance
        }) != body.replica.id
    {
        return Err("foreign RAP query result".into());
    }
    let (item, ()) = query.complete(executor, ()).map_err(err)?;
    result.deployed = Pointer(Some(project(item)));
    detail_message(result).map_err(err)
}
