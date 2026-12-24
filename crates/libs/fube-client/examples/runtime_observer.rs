//! Independent native resolution and application RPC oracle, not runtime state.
use clap::Parser;
use fube_client::{
    DeployedCodePackageQueryDescription, DeployedCodePackageQueryParameters,
    DeployedReplicaQueryDescription, DeployedReplicaQueryParameters, FurpcClient,
    MovePrimaryQueryDescription, MovePrimaryQueryParameters, NamingUri, PartitionKey,
    PartitionQueryDescription, PartitionQueryParameters, ReplicaQueryDescription,
    ReplicaQueryParameters, ResolutionRequest, ServiceEndpointRole, ServiceKind,
};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
type ObserverResult<T> = Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
#[command(about = "Independently observe a native service and its sample RPC endpoint",
    group(clap::ArgGroup::new("mode").args(["deployed_replicas", "move_primary", "stateful"])))]
struct Arguments {
    gateway: SocketAddr,
    service: NamingUri,
    #[arg(value_parser = partition_key, conflicts_with = "mode")]
    partition: Option<PartitionKey>,
    #[arg(value_parser = report_query, requires = "partition", conflicts_with = "mode")]
    report_query: Option<String>,
    #[arg(long, value_name = "NODE")]
    deployed_replicas: Option<String>,
    #[arg(long, value_name = "NODE")]
    move_primary: Option<String>,
    #[arg(long)]
    stateful: bool,
}

fn partition_key(value: &str) -> Result<PartitionKey, String> {
    match value {
        "-" => Ok(PartitionKey::Singleton),
        value if value.starts_with("int:") => value[4..]
            .parse()
            .map(PartitionKey::Int64)
            .map_err(|error| format!("invalid Int64 partition key: {error}")),
        value => Ok(PartitionKey::Named(value.into())),
    }
}

fn report_query(value: &str) -> Result<String, String> {
    if value.len() > 1024
        || value
            .bytes()
            .any(|b| !b.is_ascii_alphanumeric() && !b"-_=&".contains(&b))
    {
        return Err("unsupported bounded sample report query".into());
    }
    Ok(value.into())
}

async fn http_status(address: &str) -> ObserverResult<(u16, serde_json::Value)> {
    http_status_limit(address, 16_384).await
}
async fn http_status_limit(address: &str, limit: u64) -> ObserverResult<(u16, serde_json::Value)> {
    let (status, value, _) = http_status_extent(address, limit).await?;
    Ok((status, value))
}
async fn http_status_extent(
    address: &str,
    limit: u64,
) -> ObserverResult<(u16, serde_json::Value, usize)> {
    let (authority, path) = address
        .strip_prefix("http://")
        .and_then(|v| v.split_once('/'))
        .ok_or("not an HTTP endpoint")?;
    let mut stream =
        tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(authority)).await??;
    stream
        .write_all(
            format!("GET /{path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
    let mut bytes = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        (&mut stream).take(limit + 1).read_to_end(&mut bytes),
    )
    .await??;
    if bytes.len() as u64 > limit {
        return Err("HTTP response bound".into());
    }
    let extent = bytes.len();
    let reply = String::from_utf8(bytes)?;
    let status = reply
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("HTTP/1.1 "))
        .and_then(|line| line.split_whitespace().next())
        .ok_or("HTTP status")?
        .parse()?;
    Ok((
        status,
        serde_json::from_str(reply.split_once("\r\n\r\n").ok_or("HTTP framing")?.1)?,
        extent,
    ))
}
async fn stateful_http(address: &str) -> ObserverResult<serde_json::Value> {
    // Data diagnostics include a bounded map/result ledger, separately from
    // the historical stateless and empty-control response profile.
    let (status, value, extent) = http_status_extent(address, 512 * 1024).await?;
    if status != 200 {
        return Err(format!("endpoint not ready: HTTP {status}").into());
    }
    if value["profile"] != "fube-data-v1" && extent > 16_384 {
        return Err("non-data response exceeds historical profile".into());
    }
    Ok(value)
}
async fn http(address: &str) -> ObserverResult<serde_json::Value> {
    let (status, value) = http_status(address).await?;
    if status != 200 {
        return Err(format!("endpoint not ready: HTTP {status}").into());
    }
    Ok(value)
}

async fn stateful_snapshot(
    reads: &mut FurpcClient,
    name: &NamingUri,
) -> ObserverResult<serde_json::Value> {
    let mut description =
        PartitionQueryDescription::new(PartitionQueryParameters::new(name.clone()));
    let mut partitions = Vec::new();
    for _ in 0..8 {
        let page = reads
            .get_partition_list(
                furpc::Request::new(description.clone()),
                tokio::time::Instant::now() + Duration::from_secs(10),
            )
            .await?
            .into_body();
        partitions.extend(page.items);
        if partitions.len() > 32 {
            return Err("partition observation bound".into());
        }
        description.paging.continuation_token = page.continuation_token;
        if description.paging.continuation_token.is_none() {
            break;
        }
    }
    if description.paging.continuation_token.is_some() || partitions.len() != 1 {
        return Err("singleton partition observation incomplete".into());
    }
    let partition = partitions.remove(0);
    if partition.kind != ServiceKind::Stateful {
        return Err("service is not natively stateful".into());
    }
    let id = partition.partition_information.id;
    let mut description = ReplicaQueryDescription::new(ReplicaQueryParameters::new(id));
    let mut replicas = Vec::new();
    for _ in 0..8 {
        let page = reads
            .get_replica_list(
                furpc::Request::new(description.clone()),
                tokio::time::Instant::now() + Duration::from_secs(10),
            )
            .await?
            .into_body();
        replicas.extend(page.items);
        if replicas.len() > 64 {
            return Err("replica observation bound".into());
        }
        description.paging.continuation_token = page.continuation_token;
        if description.paging.continuation_token.is_none() {
            break;
        }
    }
    if description.paging.continuation_token.is_some() {
        return Err("replica observation incomplete".into());
    }
    let service = name.to_string();
    let application: NamingUri = service
        .rsplit_once('/')
        .ok_or("service application")?
        .0
        .parse()?;
    let mut observations = Vec::new();
    for replica in replicas {
        let mut item = serde_json::json!({"replica":replica.replica_id,"role":format!("{:?}",replica.role),
            "status":format!("{:?}",replica.status),"node":replica.node_name,"address":replica.address});
        if replica.status == fube_client::ReplicaStatus::Ready && !replica.address.is_empty() {
            let mut query =
                DeployedReplicaQueryParameters::new(&replica.node_name, application.clone());
            query.partition_id = Some(id);
            query.service_manifest_name = Some("RustRuntimeService".into());
            let deployed = reads
                .get_deployed_replica_list(
                    furpc::Request::new(DeployedReplicaQueryDescription::new(query)),
                    tokio::time::Instant::now() + Duration::from_secs(10),
                )
                .await?
                .into_body();
            let deployed = deployed
                .into_iter()
                .find(|r| r.replica_id == replica.replica_id && r.kind == ServiceKind::Stateful)
                .ok_or("native deployed replica missing")?;
            let base = replica
                .address
                .strip_suffix("/service")
                .ok_or("stateful service-address profile")?;
            let rpc = stateful_http(&format!("{base}/diagnostics")).await?;
            let data = rpc["profile"] == "fube-data-v1";
            let txn = rpc["profile"] == "fube-txn-v2";
            if (if data {
                rpc["service_address"] != replica.address
                    || deployed.service_name != service
                    || !matches!(
                        rpc["engine_kind"].as_str(),
                        Some("rust" | "native-classic-v1")
                    )
            } else if txn {
                rpc["service_address"] != replica.address
                    || rpc["service"] != service
                    || deployed.service_name != service
            } else {
                rpc["service"] != service
            }) || rpc["partition"] != id.to_string()
                || rpc["replica"].as_i64() != Some(replica.replica_id)
                || rpc["node"] != replica.node_name
                || rpc["pid"].as_i64() != Some(deployed.host_process_id)
                || deployed.service_type_name
                    != if txn {
                        "RustTxnType"
                    } else {
                        "RustStatefulRuntimeType"
                    }
            {
                return Err("independent replica/deployment/HTTP identity mismatch".into());
            }
            item["deployed"] = serde_json::to_value(&deployed)?;
            item["service_http_status"] = serde_json::json!(
                http_status_limit(&replica.address, if data { 512 * 1024 } else { 16_384 })
                    .await?
                    .0
            );
            if data {
                if rpc["replication_address"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("http"))
                {
                    return Err("data replication address is HTTP".into());
                }
                item["control"] = serde_json::json!({"protocol":"FabricTCP-classic-V1",
                    "published_replication_address":rpc["replication_address"],
                    "observed_primary":rpc["observed_primary"],"fixture_contacted":false});
            } else if txn {
                item["control"] = serde_json::json!({"protocol":"TransactionalReplicator-V2",
                    "fixture_contacted":false});
            } else {
                let control = rpc["replication_address"]
                    .as_str()
                    .ok_or("missing separate control address")?;
                if control == replica.address {
                    return Err("client and replication address conflated".into());
                }
                item["control"] = http(control).await?;
            }
            item["rpc"] = rpc;
        }
        observations.push(item);
    }
    let resolved = reads
        .resolve_service_partition(
            furpc::Request::new(ResolutionRequest::new(
                name,
                &PartitionKey::Singleton,
                None,
            )?),
            tokio::time::Instant::now() + Duration::from_secs(10),
        )
        .await?
        .into_body();
    if resolved.kind != ServiceKind::Stateful || resolved.partition_information.id != id {
        return Err("native discovery partition/kind mismatch".into());
    }
    let primaries: Vec<_> = resolved
        .endpoints
        .into_iter()
        .filter(|e| e.role == ServiceEndpointRole::StatefulPrimary)
        .collect();
    if primaries.len() != 1 {
        return Err("native discovery does not have exactly one primary".into());
    }
    let address = &primaries[0].address;
    let rpc = stateful_http(address).await?;
    let native = observations
        .iter()
        .find(|r| r["role"] == "Primary" && r["address"] == *address)
        .ok_or("native placement does not corroborate discovered primary")?;
    if rpc["replica"] != native["replica"] || rpc["node"] != native["node"] {
        return Err("primary HTTP identity mismatch".into());
    }
    let packages = reads
        .get_deployed_code_package_list(
            furpc::Request::new(DeployedCodePackageQueryDescription::new(
                DeployedCodePackageQueryParameters::new(
                    native["node"].as_str().ok_or("node")?,
                    application,
                ),
            )),
            tokio::time::Instant::now() + Duration::from_secs(10),
        )
        .await?
        .into_body();
    let package = packages
        .iter()
        .find(|p| {
            p.name == "Code"
                && p.service_manifest_name == "RustRuntimeService"
                && Some(p.main_entry_point.process_id) == rpc["pid"].as_i64()
        })
        .ok_or("native primary code package PID mismatch")?;
    let primary = serde_json::json!({"endpoint":address,"rpc":rpc,"native_pid":package.main_entry_point.process_id,
        "native_entry_point_instance":package.main_entry_point.instance_id,
        "native_activation_count":package.main_entry_point.statistics.activation_count,
        "native_entry_point":package.main_entry_point.entry_point_location,"native_code_version":package.version,
        "resolver":"fube-client"});
    Ok(
        serde_json::json!({"observer":"fube-client","service":service,"partition":id.to_string(),
        "native_partition":{"target":partition.target_replica_set_size,"minimum":partition.min_replica_set_size,
            "epoch_kind":"FMPrimaryEpoch",
            "status":format!("{:?}",partition.status),"epoch":{"data_loss":partition.current_configuration_epoch.data_loss_version,
                "configuration":partition.current_configuration_epoch.configuration_version}},
        "replicas":observations,"primary":primary,"best_effort_non_atomic":true}),
    )
}

async fn run(args: Arguments) -> Result<(), Box<dyn std::error::Error>> {
    let channel = FurpcClient::endpoint_clear(args.gateway)?
        .connect_timeout(Duration::from_secs(10))
        .connect()
        .await?;
    let mut reads = FurpcClient::new(channel);
    let name = args.service;
    let service = name.as_str();
    if let Some(node) = args.deployed_replicas {
        let application: NamingUri = service
            .rsplit_once('/')
            .ok_or("service application")?
            .0
            .parse()?;
        let values = reads
            .get_deployed_replica_list(
                furpc::Request::new(DeployedReplicaQueryDescription::new(
                    DeployedReplicaQueryParameters::new(&node, application),
                )),
                tokio::time::Instant::now() + Duration::from_secs(10),
            )
            .await?
            .into_body();
        if values.len() > 64 {
            return Err("deployed inventory bound".into());
        }
        let values: Vec<_> = values
            .into_iter()
            .filter(|v| v.service_name == service)
            .collect();
        println!(
            "{}",
            serde_json::json!({"observer":"fube-client","node":node,"service":service,
            "deployed":values,"fixture_contacted":false})
        );
        return Ok(());
    }
    if let Some(target) = args.move_primary {
        let before = stateful_snapshot(&mut reads, &name).await?;
        let partition = before["partition"].as_str().ok_or("partition")?.parse()?;
        if !before["replicas"]
            .as_array()
            .ok_or("native replicas")?
            .iter()
            .any(|replica| replica["node"] == target && replica["role"] == "ActiveSecondary")
        {
            return Err("target is not an independently observed active secondary".into());
        }
        reads
            .move_primary(
                furpc::Request::new(MovePrimaryQueryDescription::new(
                    MovePrimaryQueryParameters::new(partition, &target),
                )),
                tokio::time::Instant::now() + Duration::from_secs(60),
            )
            .await?;
        println!(
            "{}",
            serde_json::json!({"request":"MovePrimary","partition":partition.to_string(),
            "target":target,"constraints":"enforced","native_request_completed":true})
        );
        return Ok(());
    }
    if args.stateful {
        let snapshot = stateful_snapshot(&mut reads, &name).await?;
        println!("{snapshot}");
        return Ok(());
    }
    let key = args.partition.unwrap_or(PartitionKey::Singleton);
    let query = args.report_query.as_deref().unwrap_or("");
    let resolved = reads
        .resolve_service_partition(
            furpc::Request::new(ResolutionRequest::new(&name, &key, None)?),
            tokio::time::Instant::now() + Duration::from_secs(10),
        )
        .await?
        .into_body();
    if resolved.endpoints.is_empty() {
        return Err("no resolved endpoints".into());
    }
    for endpoint in resolved.endpoints {
        let (authority, path) = endpoint
            .address
            .strip_prefix("http://")
            .and_then(|v| v.split_once('/'))
            .ok_or("sample endpoint is not HTTP")?;
        let mut stream =
            tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(authority)).await??;
        stream
            .write_all(
                format!(
                    "GET /{path}{}{} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n",
                    if query.is_empty() { "" } else { "?" },
                    query
                )
                .as_bytes(),
            )
            .await?;
        let mut response = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(35),
            (&mut stream).take(16_385).read_to_end(&mut response),
        )
        .await??;
        if response.len() > 16_384 {
            return Err("RPC response limit".into());
        }
        let response = String::from_utf8(response)?;
        if !response.starts_with("HTTP/1.1 200 ") {
            return Err(format!("RPC did not succeed: {response}").into());
        }
        let (_, body) = response.split_once("\r\n\r\n").ok_or("missing RPC body")?;
        let rpc: serde_json::Value = serde_json::from_str(body)?;
        let application = service
            .rsplit_once('/')
            .ok_or("service must belong to app")?
            .0;
        let packages = reads
            .get_deployed_code_package_list(
                furpc::Request::new(DeployedCodePackageQueryDescription::new(
                    DeployedCodePackageQueryParameters::new(
                        rpc["node"].as_str().ok_or("missing node")?,
                        application.parse()?,
                    ),
                )),
                tokio::time::Instant::now() + Duration::from_secs(10),
            )
            .await?
            .into_body();
        let package = packages
            .iter()
            .find(|p| {
                p.service_manifest_name == "RustRuntimeService"
                    && p.name == "Code"
                    && p.main_entry_point.process_id == rpc["pid"].as_i64().unwrap_or(-1)
            })
            .ok_or("native code package does not confirm serving PID")?;
        println!(
            "{}",
            serde_json::json!({
                "endpoint":endpoint.address,"rpc":rpc,"native_pid":package.main_entry_point.process_id,
                "native_entry_point_instance":package.main_entry_point.instance_id,
                "native_activation_count":package.main_entry_point.statistics.activation_count,
                "native_entry_point":package.main_entry_point.entry_point_location,
                "native_code_version":package.version,
                "resolver":"fube-client",
            })
        );
    }
    Ok(())
}
#[tokio::main]
async fn main() {
    if let Err(error) = run(Arguments::parse()).await {
        eprintln!("{error}");
        std::process::exit(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(suffix: &str) -> Result<Arguments, clap::Error> {
        let input = format!("runtime_observer 127.0.0.1:19000 fabric:/App/Service {suffix}");
        Arguments::try_parse_from(input.split_whitespace())
    }

    #[test]
    fn parses_legacy_observer_modes_and_partition_queries() {
        assert!(parse("").unwrap().partition.is_none());
        assert!(parse("--stateful").unwrap().stateful);
        assert_eq!(
            parse("--move-primary N1").unwrap().move_primary.as_deref(),
            Some("N1")
        );
        assert_eq!(
            parse("--deployed-replicas N2")
                .unwrap()
                .deployed_replicas
                .as_deref(),
            Some("N2")
        );
        let args = parse("- report=bounded").unwrap();
        assert!(matches!(args.partition, Some(PartitionKey::Singleton)));
        assert_eq!(args.report_query.as_deref(), Some("report=bounded"));
        assert!(matches!(
            parse("int:-42").unwrap().partition,
            Some(PartitionKey::Int64(-42))
        ));
        assert!(
            matches!(parse("named").unwrap().partition, Some(PartitionKey::Named(name)) if name == "named")
        );
    }

    #[test]
    fn rejects_conflicting_modes_and_unbounded_queries_before_connecting() {
        for suffix in [
            "--stateful --move-primary N1",
            "named --stateful",
            "--deployed-replicas",
            "--unknown",
            "int:invalid",
            "- report=invalid?",
            "- query extra",
        ] {
            assert!(parse(suffix).is_err(), "{suffix}");
        }
        assert!(parse(&format!("- {}", "a".repeat(1025))).is_err());
    }

    async fn serve(body: String, padding: usize) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).await;
            let response=format!("HTTP/1.1 200 OK\r\nX-Pad: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}","x".repeat(padding),body.len());
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        });
        format!("http://{address}/diagnostics")
    }
    #[tokio::test]
    async fn nondata_raw_json_whitespace_and_header_bounds_are_preserved() {
        for (body, padding) in [
            (format!("{{\"state\":\"empty\"}}{}", " ".repeat(20_000)), 0),
            ("{\"state\":\"empty\"}".into(), 20_000),
        ] {
            let address = serve(body, padding).await;
            assert!(stateful_http(&address).await.is_err());
        }
        let address = serve("{\"state\":\"empty\"}".into(), 0).await;
        assert_eq!(stateful_http(&address).await.unwrap()["state"], "empty");
    }
    #[tokio::test]
    async fn data_has_a_separate_finite_raw_bound_without_relaxing_stateless() {
        let body = format!(
            "{{\"profile\":\"fube-data-v1\",\"state\":\"{}\"}}",
            "v".repeat(20_000)
        );
        let address = serve(body.clone(), 0).await;
        assert!(stateful_http(&address).await.is_ok());
        let address = serve(body, 0).await;
        assert!(http_status(&address).await.is_err());
        let address = serve(
            format!(
                "{{\"profile\":\"fube-data-v1\",\"state\":\"{}\"}}",
                "v".repeat(512 * 1024)
            ),
            0,
        )
        .await;
        assert!(stateful_http(&address).await.is_err());
    }
}
