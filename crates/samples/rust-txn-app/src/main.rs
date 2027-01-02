//! Transactional onebox fixture: a single partition, one replica per ExeHost.
mod provider;
mod store;

use fube_data::extensions::ReplicationEndpointOptions;
use fube_runtime::{
    extensions::{NativeIntegrationProvider, NativeRuntimeIntegration, ReplicaLifecycle},
    IPrimaryReplicator, IStatefulServiceFactory, IStatefulServiceReplica, OpenMode, Runtime,
    ServicePartitionAccessStatus as Access,
};
use fube_txn::*;
use serde_json::{json, Value};
use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
};
use uuid::Uuid;

const SERVICE_TYPE: &str = "RustTxnType";
const TIMEOUT: Duration = Duration::from_secs(10);

struct DataLoss;
impl IDataLossHandler for DataLoss {
    fn data_loss(&self, _: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
}

struct Factory {
    native: NativeIntegrationProvider,
    persisted: bool,
    rpc: SocketAddr,
    node: String,
    host: String,
    work: PathBuf,
}
struct Replica {
    native: NativeRuntimeIntegration,
    persisted: bool,
    rpc: SocketAddr,
    node: String,
    host: String,
    work: PathBuf,
    server: Mutex<Option<Server>>,
}
struct Server {
    route: Arc<Route>,
    task: JoinHandle<Result<()>>,
}
struct Route {
    native: NativeRuntimeIntegration,
    local_restart: bool,
    node: String,
    host: String,
    base: String,
    settings: Value,
    replicator: Arc<TransactionalReplicator>,
    providers: Providers,
    pending: Mutex<Option<Arc<Transaction>>>,
    stopped: Cancellation,
}

enum Providers {
    Markers(Arc<provider::Factory>),
    Store(Arc<store::Factory>),
}

impl IStatefulServiceFactory for Factory {
    fn create_replica(
        &self,
        service_type: String,
        service: String,
        _: &[u8],
        partition: Uuid,
        id: i64,
    ) -> Result<Box<dyn IStatefulServiceReplica>> {
        let native = self.native.capture(partition, id)?;
        if native.identity().service_type != service_type
            || native.identity().service_name != service
        {
            return Err(Error::InvalidInput(
                "transaction activation identity mismatch",
            ));
        }
        Ok(Box::new(Replica {
            native,
            persisted: self.persisted,
            rpc: self.rpc,
            node: self.node.clone(),
            host: self.host.clone(),
            work: self.work.clone(),
            server: Mutex::new(None),
        }))
    }
}

impl IStatefulServiceReplica for Replica {
    fn open(
        &self,
        mode: OpenMode,
        partition: Arc<dyn IStatefulServicePartition>,
        cancel: Cancellation,
    ) -> ApiFuture<'_, Box<dyn IPrimaryReplicator>> {
        Box::pin(async move {
            self.native.validate()?;
            let listener = TcpListener::bind(self.rpc).await?;
            let incarnation = Uuid::new_v4();
            let lower = fube_data::Settings {
                provider_operations: 1,
                callback_timeout: Duration::from_secs(30),
                ..Default::default()
            };
            let mut upper = TransactionalReplicatorSettings {
                work_folder: self.work.clone(),
                ..Default::default()
            };
            let local_restart = self.persisted
                && self.rpc.ip().is_loopback()
                && std::env::args().nth(1).as_deref() == Some("--local-restart");
            if local_restart
                && mode == OpenMode::New
                && std::env::args().nth(2).as_deref() == Some("--retain-prefix")
            {
                // Keep the initial Secondary's suffix entirely in the log for
                // the fixture's offline cut, even as the Primary truncates.
                upper.log.checkpoint_mb = 16;
                upper.log.min_log_mb = 16;
            }
            let hold = self.work.join("hold-copy-apply");
            let hold_lsn = if local_restart && mode == OpenMode::Existing && hold.is_file() {
                Some(
                    std::fs::read_to_string(hold)?
                        .parse::<i64>()
                        .map_err(|_| Error::InvalidInput("copy Apply LSN"))?,
                )
            } else {
                None
            };
            if hold_lsn.is_some() {
                upper.log.enable_secondary_commit_apply_acknowledgement = true;
            }
            if self.persisted {
                mode.validate()?;
                upper.storage = RuntimeStorage::Ktl(mode);
            } else {
                mode.validate_volatile()?;
            }
            let mut settings = json!({
                "provider_operations":lower.provider_operations, "queue_operations":lower.queue_operations,
                "queue_bytes":lower.queue_bytes, "callback_timeout_seconds":lower.callback_timeout.as_secs(),
                "checkpoint_mb":upper.log.checkpoint_mb, "min_log_mb":upper.log.min_log_mb,
                "truncate_factor":upper.log.truncate_factor, "throttle_factor":upper.log.throttle_factor,
            });
            let providers = match upper.storage {
                RuntimeStorage::Memory(bytes) => {
                    settings["memory_bytes"] = json!(bytes);
                    Providers::Markers(Arc::default())
                }
                RuntimeStorage::Ktl(mode) => {
                    settings["storage"] = json!("ktl");
                    Providers::Store(Arc::new(store::Factory::new(mode, hold_lsn)))
                }
            };
            let replicator = TransactionalReplicator::create(
                partition,
                self.native.clone(),
                ReplicationEndpointOptions {
                    listen_address: SocketAddr::new(self.rpc.ip(), 0).to_string(),
                    advertised_ip: None,
                    actor_incarnation: incarnation,
                },
                lower,
                match &providers {
                    Providers::Markers(factory) => factory.clone(),
                    Providers::Store(factory) => factory.clone(),
                },
                Arc::new(DataLoss),
                upper,
            )?;
            let control = replicator.into_service_replicator();
            let route = Arc::new(Route {
                native: self.native.clone(),
                local_restart,
                node: self.node.clone(),
                host: self.host.clone(),
                base: format!("http://{}/txn/{incarnation}", listener.local_addr()?),
                settings,
                replicator,
                providers,
                pending: Mutex::new(None),
                stopped: Cancellation::default(),
            });
            let mut server = self.server.lock().unwrap();
            if server.is_some() || cancel.is_cancelled() {
                return Err(Error::Closed);
            }
            if local_restart && mode == OpenMode::Existing {
                // StandBy has no published service endpoint. The fixture observes
                // recovery notifications on this private loopback route only.
                println!("LOCAL_TXN_REOPEN {}/service", route.base);
            }
            let task = tokio::spawn(route.clone().serve(listener));
            *server = Some(Server { route, task });
            Ok(control)
        })
    }

    fn change_role(&self, role: ReplicaRole, _: Cancellation) -> ApiFuture<'_, String> {
        Box::pin(async move {
            let route = {
                let server = self.server.lock().unwrap();
                server.as_ref().ok_or(Error::Closed)?.route.clone()
            };
            if route.local_restart
                && role == ReplicaRole::ActiveSecondary
                && self.work.join("hold-activation").is_file()
            {
                println!("LOCAL_TXN_ACTIVATION_HELD");
                tokio::time::timeout(TIMEOUT * 2, async {
                    while self.work.join("hold-activation").is_file() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .map_err(|_| Error::Timeout)?;
            }
            if role != ReplicaRole::Primary {
                route.dispose_pending()?;
            }
            if route.local_restart && role == ReplicaRole::IdleSecondary {
                // Keep collecting copy notifications; Idle has no service endpoint.
                println!("LOCAL_TXN_IDLE {}/service", route.base);
                return Ok(String::new());
            }
            if let Providers::Store(factory) = &route.providers {
                factory.finish_recovery();
            }
            println!(
                "ROLE node={} role={role:?} endpoint={}",
                self.node, route.base
            );
            if route.local_restart && role == ReplicaRole::ActiveSecondary {
                return Ok(String::new());
            }
            Ok(format!("{}/service", route.base))
        })
    }

    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let server = self.server.lock().unwrap().take();
            if let Some(server) = server {
                server.route.stopped.cancel();
                server
                    .task
                    .await
                    .map_err(|_| Error::InvalidInput("transaction listener failed"))??;
                server.route.dispose_pending()?;
            }
            Ok(())
        })
    }

    fn abort(&self) {
        if let Some(server) = self.server.lock().unwrap().take() {
            server.route.stopped.cancel();
            server.task.abort();
            if let Err(error) = server.route.dispose_pending() {
                eprintln!("transaction abort cleanup: {error}");
            }
        }
    }
}

impl Route {
    fn dispose_pending(&self) -> Result<()> {
        if let Some(tx) = self.pending.lock().unwrap().take() {
            tx.dispose()?;
        }
        Ok(())
    }

    fn writable(&self) -> Result<bool> {
        let status = self.native.status()?;
        let root = &self.replicator;
        Ok(!self.stopped.is_cancelled()
            && status.lifecycle == ReplicaLifecycle::Open
            && status.replicator_open
            && status.current_role == ReplicaRole::Primary
            && status.service_role == ReplicaRole::Primary
            && status.replicator_role == ReplicaRole::Primary
            && root.get_role() == ReplicaRole::Primary
            && root.get_is_readable()
            && root.get_stateful_partition().get_write_status()? == Access::Granted)
    }

    async fn diagnostics(&self) -> Result<Value> {
        let root = &self.replicator;
        let id = self.native.identity();
        let epoch = root.get_current_epoch()?;
        let provider = match &self.providers {
            Providers::Markers(factory) => factory.current().map(|p| p.diagnostics()),
            Providers::Store(factory) => Some(factory.diagnostics(root.as_ref()).await?),
        };
        let mut result = json!({
            "profile":"fube-txn-v2", "node":self.node, "host":self.host, "pid":std::process::id(),
            "service":id.service_name, "partition":id.partition_id.to_string(), "replica":id.replica_id,
            "incarnation":id.incarnation, "service_address":format!("{}/service",self.base),
            "role":format!("{:?}",root.get_role()), "writable":self.writable()?,
            "readable":root.get_is_readable(), "tail":root.get_last_committed_sequence_number()?,
            "stable":root.get_last_stable_sequence_number()?,
            "epoch":[epoch.data_loss_number, epoch.configuration_number], "settings":self.settings,
            "pending":self.pending.lock().unwrap().as_ref().map(|t|t.get_transaction_id()),
            "provider":provider,
        });
        if self.local_restart {
            let (read, write) = self.native.access_status()?;
            result["access"] = json!([format!("{read:?}"), format!("{write:?}")]);
        }
        Ok(result)
    }

    async fn command(&self, path: &str) -> Result<Value> {
        let root = &self.replicator;
        if path == "commit" {
            let tx = self
                .pending
                .lock()
                .unwrap()
                .take()
                .ok_or(Error::InvalidInput("no pending transaction"))?;
            return self.commit(tx).await;
        }
        if matches!(path, "hold-copy" | "release-copy") {
            let Providers::Markers(factory) = &self.providers else {
                return Err(Error::InvalidInput("copy gate requires marker provider"));
            };
            factory
                .current()
                .ok_or(Error::Closed)?
                .hold_copy(path == "hold-copy")?;
            return Ok(json!({"command":path}));
        }
        let tx = root.create_transaction()?;
        let accepted = async {
            if path == "register" {
                let (name, schema) = match &self.providers {
                    Providers::Markers(_) => (provider::NAME, provider::TYPE),
                    Providers::Store(_) => (store::NAME, store::TYPE),
                };
                root.add(
                    tx.clone(),
                    name.into(),
                    schema.into(),
                    None,
                    Some(TIMEOUT),
                    self.stopped.clone(),
                )
                .await?;
                return Ok(false);
            }
            let (action, value) = path
                .split_once('/')
                .ok_or(Error::InvalidInput("transaction action"))?;
            let marker = value
                .parse::<u8>()
                .map_err(|_| Error::InvalidInput("transaction marker"))?;
            let (count, width) = match action {
                "write" => (1, 1),
                "large" => (1, provider::LARGE),
                "begin" => (2, 1),
                _ => return Err(Error::InvalidInput("unknown transaction action")),
            };
            if marker == 0 || marker.checked_add(count - 1).is_none() {
                return Err(Error::InvalidInput("transaction marker range"));
            }
            let Providers::Markers(factory) = &self.providers else {
                if action != "large" {
                    return Err(Error::InvalidInput("expected large TStore write"));
                }
                store::add(root.as_ref(), tx.clone(), marker, self.stopped.clone()).await?;
                return Ok(false);
            };
            let provider = factory.current().ok_or(Error::Closed)?;
            let id = provider.id;
            let registered: Arc<dyn IStateProvider2> = provider;
            if !Arc::ptr_eq(&registered, &root.get(provider::NAME)?) {
                return Err(Error::InvalidInput("provider identity mismatch"));
            }
            let input = tx.clone();
            self.native
                .execution()
                .try_reserve()?
                .run_owned(move || {
                    for i in 0..count {
                        input.add_operation(
                            None,
                            None,
                            Some(OperationData::new(vec![vec![marker + i; width]])?),
                            id,
                            None,
                        )?;
                    }
                    Ok(())
                })
                .await?;
            Ok(action == "begin")
        }
        .await;
        match accepted {
            Ok(true) => {
                let mut pending = self.pending.lock().unwrap();
                let writable = self.writable();
                if pending.is_some() || !matches!(writable, Ok(true)) {
                    tx.dispose()?;
                    writable?;
                    return Err(Error::InvalidInput("pending slot unavailable"));
                }
                let id = tx.get_transaction_id();
                *pending = Some(tx);
                Ok(json!({"pending":id, "tail":root.get_last_committed_sequence_number()?}))
            }
            Ok(false) => self.commit(tx).await,
            Err(error) => {
                tx.dispose()?;
                Err(error)
            }
        }
    }

    async fn commit(&self, tx: Arc<Transaction>) -> Result<Value> {
        let result = tx
            .commit_with_options(Some(TIMEOUT), self.stopped.clone())
            .await;
        let disposal = tx.dispose();
        result?;
        disposal?;
        Ok(json!({"transaction":tx.get_transaction_id(),"commit":tx.get_commit_sequence_number()}))
    }

    async fn serve(self: Arc<Self>, listener: TcpListener) -> Result<()> {
        let mut requests = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = self.stopped.cancelled() => break,
                result = requests.join_next(), if !requests.is_empty() => {
                    result.unwrap().map_err(|_| Error::InvalidInput("transaction request task failed"))?;
                }
                incoming = listener.accept(), if requests.len() < 8 => {
                    let (socket, _) = incoming?;
                    let route = self.clone();
                    requests.spawn(async move {
                        match tokio::time::timeout(Duration::from_secs(35), route.request(socket)).await {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => eprintln!("transaction RPC: {error}"),
                            Err(_) => eprintln!("transaction RPC timeout; outcome uncertain"),
                        }
                    });
                }
            }
        }
        requests.shutdown().await;
        Ok(())
    }

    async fn request(&self, mut socket: TcpStream) -> Result<()> {
        let mut buf = [0; 4096];
        let mut size = 0;
        while !buf[..size].windows(4).any(|w| w == b"\r\n\r\n") {
            let n = socket.read(&mut buf[size..]).await?;
            if n == 0 {
                return Err(Error::InvalidInput("incomplete transaction HTTP header"));
            }
            size += n;
        }
        let request = std::str::from_utf8(&buf[..size])
            .map_err(|_| Error::InvalidInput("transaction HTTP encoding"))?;
        let (method, path) = request
            .lines()
            .next()
            .and_then(|line| line.strip_suffix(" HTTP/1.1"))
            .and_then(|line| line.split_once(' '))
            .ok_or(Error::InvalidInput("transaction HTTP request"))?;
        let prefix = self
            .base
            .strip_prefix("http://")
            .unwrap()
            .split_once('/')
            .unwrap()
            .1;
        let path = path
            .strip_prefix('/')
            .and_then(|p| p.strip_prefix(prefix))
            .and_then(|p| p.strip_prefix('/'));
        let (status, body) = match (method, path) {
            ("GET", Some("diagnostics")) => (200, self.diagnostics().await?),
            ("GET", Some("service")) if self.writable()? => (200, self.diagnostics().await?),
            ("POST", Some("transient")) if self.local_restart && self.writable()? => {
                self.native.report_fault(FaultType::Transient).await?;
                (200, json!({"reported":"Transient"}))
            }
            ("POST", Some(action)) if self.writable()? => match self.command(action).await {
                Ok(body) if self.writable()? => (200, body),
                Ok(_) => (503, json!({"outcome":"uncertain"})),
                Err(error) => (
                    503,
                    json!({"outcome":"uncertain","error":error.to_string()}),
                ),
            },
            (_, Some(_)) => (503, json!({"outcome":"not-writable"})),
            _ => (404, json!({"error":"unknown route"})),
        };
        let body = body.to_string();
        let response = format!("HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
        socket.write_all(response.as_bytes()).await?;
        socket.shutdown().await?;
        Ok(())
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let runtime = Runtime::attach().await?;
    let activation = runtime.activation_context();
    let port = *activation
        .endpoints
        .get("Rpc")
        .ok_or(Error::InvalidInput("missing SF Rpc endpoint"))?;
    let factory = Factory {
        native: runtime.native_integration_provider(),
        persisted: activation.packages()?.has_persisted_state(SERVICE_TYPE),
        rpc: SocketAddr::new(
            activation
                .node_ip
                .parse()
                .map_err(|_| Error::InvalidInput("node IP"))?,
            port,
        ),
        node: runtime.node_context().name.clone(),
        host: activation.host_id.clone(),
        work: PathBuf::from(&activation.work_directory),
    };
    let runtime = runtime
        .execution_runtime()
        .try_reserve()?
        .run_owned(move || {
            runtime.register_stateful_service_factory(SERVICE_TYPE, Box::new(factory))?;
            Ok(runtime)
        })
        .await?;
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = term.recv() => {},
        _ = tokio::signal::ctrl_c() => {},
        error = runtime.closed() => return Err(error),
    }
    runtime.shutdown().await
}
