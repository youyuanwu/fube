//! Persisted local RA lifecycle using the same transactional ExeHost as onebox.
#[path = "persisted_singleton/crash.rs"]
mod crash;
#[path = "persisted_singleton/pair.rs"]
mod pair;
#[path = "persisted_singleton/quorum.rs"]
mod quorum;
use fube_hosting::local::{Activation, Options, Profile};
use fube_node::local::Node;
use fube_ra::{entity as ra, protocol::*};
use fube_ra_store::{self as store, Identity, Store};
use serde_json::Value;
use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::Instant,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);

struct RefuseOnce {
    inner: Arc<Store>,
    armed: AtomicBool,
}

impl store::KeyValueStore for RefuseOnce {
    fn submit(&self, request: store::Request) -> store::Result<store::Operation> {
        if matches!(request, store::Request::Update(_)) && self.armed.swap(false, Ordering::SeqCst)
        {
            return Err(store::Error::new(
                store::ErrorKind::Busy,
                "injected store veto",
            ));
        }
        self.inner.submit(request)
    }
    fn stats(&self) -> store::Stats {
        self.inner.stats()
    }
    fn close(&self) -> store::StoreFuture<'_, store::CloseReport> {
        store::KeyValueStore::close(self.inner.as_ref())
    }
}

struct Fixture(PathBuf);

impl Fixture {
    fn new(target: i32) -> Self {
        Self::with_arguments(target, "--local-restart")
    }

    fn with_arguments(target: i32, arguments: &str) -> Self {
        let root = std::env::temp_dir().join(format!("txn-singleton-{}", Uuid::new_v4()));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let service = root.join("pkg/RustRuntimeService");
        fs::create_dir_all(service.join("Code")).unwrap();
        fs::copy(
            std::env::var_os("CARGO_BIN_EXE_rust-txn-app").unwrap(),
            service.join("Code/rust-txn-app"),
        )
        .unwrap();
        let minimum = if target == 3 { 2 } else { 1 };
        let app = include_str!("../pkg/ApplicationManifest.xml")
            .replace(
                "TargetReplicaSetSize=\"3\"",
                &format!("TargetReplicaSetSize=\"{target}\""),
            )
            .replace(
                "MinReplicaSetSize=\"2\"",
                &format!("MinReplicaSetSize=\"{minimum}\""),
            );
        fs::write(root.join("pkg/ApplicationManifest.xml"), app).unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let manifest = format!(
            r#"
<ServiceManifest Name="RustRuntimeService" Version="1.0" xmlns="http://schemas.microsoft.com/2011/01/fabric">
  <ServiceTypes><StatefulServiceType ServiceTypeName="RustTxnType" HasPersistedState="true"/></ServiceTypes>
  <CodePackage Name="Code" Version="1.0"><EntryPoint><ExeHost><Program>rust-txn-app</Program><Arguments>{arguments}</Arguments></ExeHost></EntryPoint></CodePackage>
  <Resources><Endpoints><Endpoint Name="Rpc" Protocol="tcp" Type="Internal" Port="{port}"/></Endpoints></Resources>
</ServiceManifest>"#
        );
        fs::write(service.join("ServiceManifest.xml"), manifest).unwrap();
        Self(root)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn primary(node: &Node, partition: Uuid, local: NodeInstance) -> AddInstance {
    let mut body = AddInstance::default();
    body.unit.id.guid.0 = partition.to_bytes_le();
    body.unit.consistency.id = body.unit.id.clone();
    body.unit.current = Epoch {
        configuration: (1 << 32) + 1,
        data_loss: 1,
    };
    (body.unit.target, body.unit.minimum) = match node.activation().profile() {
        Profile::PersistedStatefulPair => (2, 1),
        Profile::PersistedStatefulQuorum => (3, 2),
        _ => (1, 1),
    };
    let service = &mut body.service;
    service.stateful = true;
    service.persisted = true;
    service.partitions = 1;
    service.target = body.unit.target;
    service.minimum = body.unit.minimum;
    service.instance = 1;
    service.name = "fabric:/Local/Transactions".into();
    service.application = "fabric:/Local".into();
    service.service_type.name = "RustTxnType".into();
    service.service_type.package.name = "RustRuntimeService".into();
    service.service_type.package.application.type_name = "FubeTxnTemplateType".into();
    service.service_type.package.application.number = 1;
    service.version.instance = node.activation().premise().unwrap().version.instance;
    body.replica.node = local;
    body.replica.id = 40;
    body.replica.instance = 50;
    body.replica.current_role = NativeReplicaRole::Primary;
    body.replica.state = NativeReplicaState::InBuild;
    body.replica.version = service.version.clone();
    body
}

struct PausedHost(u32);

impl PausedHost {
    fn pause(node: &Node) -> Self {
        let pid = node.activation().process_status().unwrap().pid;
        assert!(std::process::Command::new("kill")
            .args(["-STOP", &pid.to_string()])
            .status()
            .unwrap()
            .success());
        Self(pid)
    }
}

impl Drop for PausedHost {
    fn drop(&mut self) {
        let _ = std::process::Command::new("kill")
            .args(["-CONT", &self.0.to_string()])
            .status();
    }
}

fn drive(node: &mut Node) -> Vec<ra::Effect> {
    node.drive()
        .unwrap_or_else(|e| panic!("{e:?} {:?}", node.activation().logs()));
    for command in node.take_command_receipts() {
        command.result.unwrap();
    }
    node.take_effect_receipts()
        .into_iter()
        .map(|r| r.dispatch.effect)
        .collect()
}

async fn drive_until(node: &mut Node, ready: impl Fn(&Node) -> bool) {
    let until = Instant::now() + WAIT;
    loop {
        drive(node);
        if ready(node) {
            return;
        }
        assert!(Instant::now() < until, "{:?}", node.activation().logs());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn request(endpoint: &str, method: &str, action: &str) -> Value {
    response(endpoint, method, action, 200).await
}

async fn response(endpoint: &str, method: &str, action: &str, expected: u16) -> Value {
    let (address, prefix) = endpoint
        .strip_prefix("http://")
        .unwrap()
        .strip_suffix("/service")
        .unwrap()
        .split_once('/')
        .unwrap();
    tokio::time::timeout(WAIT, async {
        let mut stream = TcpStream::connect(address).await.unwrap();
        let request = format!(
            "{method} /{prefix}/{action} HTTP/1.1\r\nHost: {address}\r\nContent-Length: 0\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(
            response.starts_with(&format!("HTTP/1.1 {expected} ")),
            "{response}"
        );
        serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn fresh_primary_commits_to_ktl_and_closes_to_down_standby() {
    singleton(Scenario::Fresh).await;
}

#[tokio::test]
async fn transient_fault_reopens_the_same_ktl_store_without_serving() {
    singleton(Scenario::Restart).await;
}

#[tokio::test]
async fn fm_promotes_the_reopened_singleton_and_replays_the_result() {
    singleton(Scenario::Promote).await;
}

#[derive(PartialEq)]
enum Scenario {
    Fresh,
    Restart,
    Promote,
    Build,
    Activate,
    Rejoin(Option<Stop>),
    RecoverPair(Recovery),
}

#[derive(Clone, Copy, PartialEq)]
enum Recovery {
    Rounds(&'static [Stop]),
    AdmissionEnd,
    AfterCatchup,
    Complete,
    DelayedPhase2Reply,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Stop {
    Redirect,
    Progress,
    Opening,
    Idle,
    Build,
    MidPartialCopy,
    MidFullCopy,
    Copy,
    Confirm,
    Refresh,
    Phase3,
    Deactivated,
    Activate,
    Secondary,
    Activated,
    End,
    Completed,
}

fn promotion_intent(opened: &AddInstance) -> DoReconfiguration {
    let mut intent = DoReconfiguration::default();
    let config = &mut intent.configuration;
    config.unit = opened.unit.clone();
    config.unit.previous = config.unit.current;
    config.unit.current.configuration += 0x1_0000_0001;
    config.service = opened.service.clone();
    let mut member = opened.replica.clone();
    member.previous_role = NativeReplicaRole::Primary;
    member.state = NativeReplicaState::InBuild;
    member.replication_endpoint.clear();
    config.replicas.0.push(member);
    intent
}

async fn promote(
    node: &mut Node,
    opened: &AddInstance,
    header: &GenerationHeader,
    commit: i64,
    diagnostics: &str,
    gate: Option<&RefuseOnce>,
) {
    use fube_node::control::ingress::{self, Admission, Ingress, Placement};
    let fm = node.fm_session().source;
    let ingress = Ingress::new(
        if opened.unit.target == 2 {
            pair::PROFILE
        } else {
            ingress::Profile::StatefulSingleton
        },
        true,
        opened.unit.id.clone(),
        fm.clone(),
        Placement {
            node: opened.replica.node.clone(),
            replica: opened.replica.id,
            incarnation: opened.replica.instance,
        },
        if opened.unit.target == 2 {
            vec![pair::idle()]
        } else {
            vec![]
        },
    )
    .unwrap();
    let intent = promotion_intent(opened);
    let mut stale = intent.clone();
    stale.configuration.replicas.0[0].instance -= 1;
    assert!(node.reconfigure_from_fm(stale, &fm, header).is_err());
    let message = do_reconfiguration_message(&intent, header).unwrap();
    let id = opened.unit.id.guid.0;
    let mut result = None;
    let mut armed = false;
    let mut observed_veto = false;
    for replay in [false, true] {
        assert!(matches!(
            ingress.fm(node, &message, false).unwrap(),
            Admission::Submitted(None)
        ));
        let until = Instant::now() + WAIT;
        let reply = loop {
            node.drive()
                .unwrap_or_else(|e| panic!("{e:?} {:?}", node.activation().logs()));
            for receipt in node.take_command_receipts() {
                receipt.result.unwrap();
            }
            if let Some(gate) = gate {
                if !armed
                    && node.snapshot(id).committed.is_some_and(|s| {
                        s.reconfiguration
                            .as_ref()
                            .is_some_and(|c| c.stage == ra::ConfigurationStage::Catchup)
                    })
                {
                    // Reject the transition that would release END, after RAP promotes.
                    gate.armed.store(true, Ordering::SeqCst);
                    armed = true;
                }
                if armed && !observed_veto && !gate.armed.load(Ordering::SeqCst) {
                    let pending = node.snapshot(id).committed.unwrap();
                    assert_eq!(
                        pending.reconfiguration.as_ref().unwrap().stage,
                        ra::ConfigurationStage::Catchup
                    );
                    assert!(pending.body.replica.service_endpoint.is_empty());
                    let info = request(diagnostics, "GET", "diagnostics").await;
                    assert_eq!(info["access"][1], "ReconfigurationPending");
                    response(diagnostics, "POST", "large/8", 503).await;
                    observed_veto = true;
                }
            }
            let mut reply = None;
            for receipt in node.take_effect_receipts() {
                match receipt.dispatch.effect {
                    ra::Effect::DoReconfigurationReply(body) => reply = Some(body),
                    ra::Effect::QueryReplicaStatus { .. }
                    | ra::Effect::UpdateConfiguration { .. } => assert!(!replay),
                    _ => {}
                }
            }
            if let Some(body) = reply {
                break body;
            }
            assert!(
                Instant::now() < until,
                "promotion stalled: {:?} {:?}",
                node.snapshot(id).committed,
                node.activation().logs()
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        };
        if let Some(original) = &result {
            assert_eq!(&reply, original);
            continue;
        }
        let stable = node.snapshot(id).committed.unwrap();
        assert_eq!(observed_veto, gate.is_some());
        assert_eq!(reply.error, 0);
        assert_eq!(reply.unit.current, intent.configuration.unit.current);
        assert_eq!(reply.unit.previous, Epoch::default());
        assert_eq!(
            reply.replicas.0.as_slice(),
            std::slice::from_ref(&stable.body.replica)
        );
        let primary = &reply.replicas.0[0];
        assert_eq!(primary.state, NativeReplicaState::Ready);
        assert_eq!(primary.previous_role, NativeReplicaRole::None);
        assert!(primary.last_lsn >= commit);
        let address = &primary.service_endpoint;
        let read = request(address, "GET", "service").await;
        assert_eq!(read["provider"]["rows"]["7"], commit);
        assert_eq!(read["access"], serde_json::json!(["Granted", "Granted"]));
        let next = request(address, "POST", "large/8").await["commit"]
            .as_i64()
            .unwrap();
        assert!(next > commit);
        assert_eq!(
            request(address, "GET", "service").await["provider"]["rows"]["8"],
            next
        );
        result = Some(reply);
    }
}

async fn singleton(scenario: Scenario) {
    let restart = scenario != Scenario::Fresh;
    let pair = matches!(
        scenario,
        Scenario::Build | Scenario::Activate | Scenario::Rejoin(_) | Scenario::RecoverPair(_)
    );
    let fixture = Fixture::new(if pair { 2 } else { 1 });
    let work = fixture.0.join("data");
    let db = fixture.0.join("ra.sqlite");
    let identity = Identity {
        deployment: "local".into(),
        node: "node1".into(),
    };
    let mut options = Options::new(fixture.0.clone());
    if pair {
        options.profile = Profile::PersistedStatefulPair;
        options.service_package_version_instance = Some(1);
    } else {
        options.profile = Profile::PersistedStatefulPrimaryLifecycle;
    }
    assert!(Activation::new(options.clone()).is_err());
    options.persisted_work_directory = Some(work.clone());
    let local = NodeInstance {
        id: [4; 16],
        instance: 20,
    };
    let fm = ra::FmSession {
        source: NodeInstance {
            id: [8; 16],
            instance: 30,
        },
        generation: GenerationNumber {
            owner: [8; 16],
            generation: 7,
        },
    };
    let admission = ra::Admission {
        local_node: local.clone(),
        fm_source: fm.source.clone(),
        generation: fm.generation.clone(),
        owner_ready: true,
        node_open: true,
        node_activated: true,
        fabric_upgrading: false,
    };
    let store = Arc::new(if matches!(scenario, Scenario::RecoverPair(_)) {
        ra::RestartBinding {
            deployment: identity.deployment.clone(),
            local: local.clone(),
            fm: fm.clone(),
        }
        .create_new(&db, Default::default())
        .await
        .unwrap()
    } else {
        Store::create_new(&db, identity.clone(), Default::default())
            .await
            .unwrap()
    });
    let store_gate = Arc::new(RefuseOnce {
        inner: store.clone(),
        armed: AtomicBool::new(false),
    });
    let mut node = Node::new(
        Activation::new(options.clone()).unwrap(),
        store_gate.clone(),
        admission.clone(),
        Default::default(),
    )
    .unwrap();
    if pair {
        node.bind_peer(pair::idle().node).unwrap();
    }
    node.start(&fixture.0.join("pkg"), "fabric:/Local", &[])
        .unwrap();
    let deployment = node.activation().root().unwrap().to_owned();
    drive_until(&mut node, |n| n.package_registration().registered).await;
    let partition = Uuid::new_v4();
    let body = primary(&node, partition, local.clone());
    let id = body.unit.id.guid.0;
    let header = GenerationHeader {
        number: fm.generation.clone(),
        for_fm_replica: false,
    };
    assert!(node
        .add_primary_from_fm(body.clone(), &fm.source, &header)
        .is_err());
    for change in [
        |b: &mut AddInstance| b.service.persisted = false,
        |b: &mut AddInstance| b.service.target += 1,
        |b: &mut AddInstance| b.unit.minimum = 0,
        |b: &mut AddInstance| b.replica.last_lsn = 7,
        |b: &mut AddInstance| b.unit.previous = b.unit.current,
    ] {
        let mut bad = body.clone();
        change(&mut bad);
        assert!(node.open_stateful_primary(bad).is_err());
    }
    assert!(node.snapshot(id).committed.is_none());
    assert_eq!(node.retained_usage(), 0);
    node.open_stateful_primary(body.clone()).unwrap();
    drive_until(&mut node, |n| {
        n.snapshot(id)
            .committed
            .is_some_and(|s| s.phase == ra::Phase::Ready)
    })
    .await;
    let state = node.snapshot(id).committed.unwrap();
    assert_eq!(state.body.replica.state, NativeReplicaState::Ready);
    assert!(state.runtime.is_some() && state.usage.is_some());
    let endpoint = &state.body.replica.service_endpoint;
    let info = request(endpoint, "GET", "service").await;
    assert_eq!(info["settings"]["storage"], "ktl");
    assert_eq!(info["provider"]["open"], "New");
    assert_eq!(info["partition"], partition.to_string());
    assert_eq!(info["writable"], true);
    assert_eq!(info["role"], "Primary");
    request(endpoint, "POST", "register").await;
    let commit = request(endpoint, "POST", "large/7").await["commit"]
        .as_i64()
        .unwrap();
    assert!(commit > 0);
    let read = request(endpoint, "GET", "service").await;
    assert_eq!(read["provider"]["rows"]["7"], commit);

    if restart {
        let pid = node.activation().process_status().unwrap().pid;
        store_gate.armed.store(true, Ordering::SeqCst);
        assert_eq!(
            request(endpoint, "POST", "transient").await["reported"],
            "Transient"
        );
        drive_until(&mut node, |n| {
            n.snapshot(id).committed.is_some_and(|s| {
                s.phase == ra::Phase::Ready
                    && s.body.replica.up
                    && s.body.replica.state == NativeReplicaState::StandBy
            }) && n
                .activation()
                .logs()
                .iter()
                .any(|line| line.starts_with("LOCAL_TXN_REOPEN "))
        })
        .await;
        let reopened = node.snapshot(id).committed.unwrap();
        assert!(!store_gate.armed.load(Ordering::SeqCst));
        assert_eq!(reopened.body.unit, state.body.unit);
        let r = &reopened.body.replica;
        assert_eq!((r.id, r.instance), (40, 51));
        assert!(r.service_endpoint.is_empty() && !r.replication_endpoint.is_empty());
        assert_eq!(node.activation().process_status().unwrap().pid, pid);
        assert_eq!(reopened.usage, state.usage);
        assert_ne!(
            reopened.runtime.as_ref().unwrap().acquisition,
            state.runtime.as_ref().unwrap().acquisition
        );
        assert_eq!(node.retained_usage(), 1);
        let logs = node.activation().logs();
        let diagnostics = logs
            .iter()
            .find_map(|line| line.strip_prefix("LOCAL_TXN_REOPEN "))
            .unwrap();
        let info = request(diagnostics, "GET", "diagnostics").await;
        assert_eq!(info["provider"]["open"], "Existing");
        assert_eq!(info["partition"], partition.to_string());
        assert_eq!(info["replica"], 40);
        assert_eq!(
            info["access"],
            serde_json::json!(["NotPrimary", "NotPrimary"])
        );
        assert_eq!(info["writable"], false);
        let provider = &info["provider"];
        assert!(
            provider["replayed"]["7"] == commit || provider["rebuilt"]["7"] == commit,
            "{info}"
        );
        assert_eq!(
            response(diagnostics, "POST", "large/8", 503).await["outcome"],
            "not-writable"
        );
        response(diagnostics, "GET", "service", 503).await;
        response(endpoint, "GET", "service", 404).await;
        if scenario == Scenario::Promote || pair {
            promote(
                &mut node,
                &reopened.body,
                &header,
                commit,
                diagnostics,
                Some(&store_gate),
            )
            .await;
        }
        if pair {
            if let Scenario::Rejoin(cut) = scenario {
                crash::rejoin::run(&mut node, id, &header, cut, &work).await;
                node.close(body.unit.id, ra::CloseMode::Close).unwrap();
                drive_until(&mut node, |n| {
                    n.snapshot(id).committed.is_some_and(|s| s.down_standby())
                })
                .await;
                crash::retire(&mut node, &store).await;
                return;
            }
            pair::build(
                &mut node,
                &admission,
                &header,
                id,
                &store_gate,
                &scenario,
                &fixture,
            )
            .await;
            if matches!(scenario, Scenario::RecoverPair(_)) {
                return;
            }
        }
    }

    assert!(node
        .close(body.unit.id.clone(), ra::CloseMode::Drop)
        .is_err());
    node.close(body.unit.id.clone(), ra::CloseMode::Close)
        .unwrap();
    drive_until(&mut node, |n| {
        n.execution_quiescent() && n.snapshot(id).committed.is_some_and(|s| !s.body.replica.up)
    })
    .await;
    let down = node.snapshot(id).committed.unwrap();
    assert_eq!(down.body.replica.state, NativeReplicaState::StandBy);
    assert!(
        down.body.replica.service_endpoint.is_empty()
            && down.body.replica.replication_endpoint.is_empty()
    );
    assert!(down.runtime.is_none() && down.usage == state.usage && !down.local_deleted);
    if scenario == Scenario::Activate {
        let members = &down.persisted_membership().unwrap().replicas.0;
        assert_eq!(members[0], down.body.replica);
        assert!(members[1].replication_endpoint.is_empty());
    }
    assert_eq!(node.retained_usage(), 1);
    assert!(node.open_stateful_primary(body).is_err());
    assert!(!node.terminate().unwrap());
    drive_until(&mut node, Node::quiescent).await;
    assert!(node.terminate().unwrap());
    drive_until(&mut node, Node::quiescent).await;
    node.close_executor(WAIT).await.unwrap();
    assert!(store.close().await.unwrap().is_clean());
    drop(node);
    drop(store_gate);
    drop(store);
    assert!(!deployment.exists());
    assert!(work.join(format!("{}_40", partition.simple())).is_dir());
    // The overlay owns the alias; the dedicated container filename is a stream UUID.
    let log = fs::read_dir(&work)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "SFLog"))
        .unwrap();
    assert!(log.metadata().unwrap().len() > 0);
    let fresh = Arc::new(Store::memory(Default::default()).await.unwrap());
    let mut second = Node::new(
        Activation::new(options).unwrap(),
        fresh.clone(),
        admission,
        Default::default(),
    )
    .unwrap();
    assert!(second
        .start(&fixture.0.join("pkg"), "fabric:/Local", &[])
        .is_err());
    assert!(second.activation().process_status().is_none());
    assert!(second.terminate().unwrap());
    second.close_executor(WAIT).await.unwrap();
    assert!(fresh.close().await.unwrap().is_clean());
    assert!(log.exists());

    let mut store = Store::open_existing(&db, identity, Default::default())
        .await
        .unwrap();
    let mut loaded = ra::StandbyDiscovery::load(
        &NodeInstance {
            instance: 21,
            ..local
        },
        fm.clone(),
        NodeDescription::default(),
        &mut store,
        Default::default(),
    )
    .await
    .unwrap();
    loaded
        .node_up_ack(
            &fm.source,
            &header,
            &NodeUpAck {
                activated: false,
                activation_sequence: 1,
                ..Default::default()
            },
            0,
        )
        .unwrap();
    let report = loaded.take_report(0).unwrap().unwrap();
    assert!(report.dropped.0.is_empty());
    assert_eq!(report.replicas.0.len(), 1);
    assert_eq!(report.replicas.0[0].unit.id.guid.0, id);
    if scenario == Scenario::Activate {
        let members = &report.replicas.0[0].replicas.0;
        assert_eq!(members.len(), 2);
        assert_eq!(members[1].description.node, pair::idle().node);
        assert_eq!(
            members[1].description.current_role,
            NativeReplicaRole::Secondary
        );
    }
    let replica = &report.replicas.0[0].replicas.0[0].description;
    assert_eq!(replica.state, NativeReplicaState::StandBy);
    assert!(!replica.up);
    assert_eq!(
        (replica.id, replica.instance),
        (40, if restart { 51 } else { 50 })
    );
    drop(loaded);
    assert!(store.close().await.unwrap().is_clean());
}
