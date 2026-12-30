//! Internal single-node RA queries, not the gateway's name-based query body.
use super::*;
use fubst::serde::FixedTag;

pub const LIST: i64 = 27;
pub const DETAIL: i64 = 34;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryRequest {
    pub name: i64,
    pub arguments: Arguments,
    pub kind: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Arguments {
    pub values: ObjectArray<Vec<Argument>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Argument(pub ArgumentKey, pub String);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArgumentKey {
    pub name: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReconfigurationInformation {
    pub previous_role: i64,
    pub phase: i64,
    pub kind: i64,
    pub started: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StringValue {
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicaResult {
    pub kind: i64,
    pub service: String,
    pub service_type: String,
    pub manifest_version: String,
    pub code_package: String,
    pub partition: Guid,
    pub replica: i64,
    pub instance: i64,
    pub role: i64,
    pub status: i64,
    pub address: String,
    pub manifest: String,
    pub activation: Pointer<StringValue>,
    pub host_pid: i64,
    pub reconfiguration: ReconfigurationInformation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Metric {
    pub name: String,
    pub value: u32,
    pub last_reported: i64,
    pub current: f64,
}

/// The two optional status payloads belong to the RAP/replicator adapter.
#[derive(Serialize, Deserialize)]
pub struct DetailResult<R, S> {
    pub kind: i64,
    pub service: String,
    pub partition: Guid,
    pub replica: i64,
    pub instance: i64,
    pub service_operation: i64,
    pub started: i64,
    pub replicator_operation: i64,
    pub load: ObjectArray<Vec<Metric>>,
    pub read_status: i64,
    pub write_status: i64,
    pub replicator: Pointer<R>,
    pub status: Pointer<S>,
    pub deployed: Pointer<ReplicaResult>,
}

#[derive(Serialize, Deserialize)]
pub struct Empty {}

#[derive(Serialize, Deserialize)]
pub struct Payload<T> {
    pub items: ObjectArray<Vec<T>>,
    pub item: Pointer<T>,
}

#[derive(Serialize, Deserialize)]
pub struct Reply<T> {
    pub kind: i64,
    pub payload: Pointer<T>,
    pub error: i64,
    pub paging: Pointer<Empty>,
}

pub fn request_message(body: &QueryRequest) -> Result<Message> {
    reliability_message(body, "QueryRequest", RA_ACTOR, false, None)
}

pub fn decode_request(message: &Message) -> Result<QueryRequest> {
    check_factory(message, "QueryRequest", &[RA_ACTOR])?;
    decode_body(message)
}

fn reply<T: Serialize>(body: &Reply<T>) -> Result<Message> {
    reliability_message(body, "QueryReply", RS_ACTOR, false, None)
}

pub fn error_message(error: i64) -> Result<Message> {
    reply(&Reply::<Empty> {
        kind: 0,
        payload: Pointer(None),
        error,
        paging: Pointer(None),
    })
}

pub fn list_message(items: Vec<ReplicaResult>) -> Result<Message> {
    let list = Payload {
        items: ObjectArray(items),
        item: Pointer(None),
    };
    reply(&Reply {
        kind: 2,
        payload: Pointer(Some(FixedTag::<_, 12>(list))),
        error: 0,
        paging: Pointer(None),
    })
}

pub fn detail_message<R: Serialize, S: Serialize>(item: DetailResult<R, S>) -> Result<Message> {
    let detail = Payload {
        items: ObjectArray(vec![]),
        item: Pointer(Some(item)),
    };
    reply(&Reply {
        kind: 1,
        payload: Pointer(Some(FixedTag::<_, 32>(detail))),
        error: 0,
        paging: Pointer(None),
    })
}
