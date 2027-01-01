use super::*;
use fube_hosting::local::{LocalError, ProcessStatus};
use fube_local_host::process::OwnedApp;
use fube_node::local::{
    Error, PersistedSingletonReport, PersistedSingletonWatch, PersistedStartup,
};

const CHILD_ROOT: &str = "FUBE_PERSISTED_NODE_CHILD";
const INTERRUPT: &str = "FUBE_INTERRUPTED_REOPEN";

async fn run_node(root: PathBuf) {
    let partition = Uuid::parse_str(&std::env::var("FUBE_TEST_PARTITION").unwrap()).unwrap();
    let (mut node, _store, _) = start_singleton(&root, partition).await;
    let report = node.persisted_singleton_report().unwrap();
    let host = &node.activation().identity().unwrap().host_id;
    fs::write(
        root.join("pending"),
        serde_json::to_vec(&(report, host)).unwrap(),
    )
    .unwrap();
    fs::rename(root.join("pending"), root.join("ready")).unwrap();
    // No Close, AppHostDown or handoff. The supervisor kills this process.
    drive_until(&mut node, |_| false).await;
}

async fn prepare(
    watch: &mut PersistedSingletonWatch,
    process: ProcessStatus,
    binding: &ra::RestartBinding,
    db: &std::path::Path,
) -> Result<(PersistedStartup, Store), Error> {
    watch
        .prepare_after_node_down(
            process,
            binding,
            db,
            21,
            Default::default(),
            Default::default(),
        )
        .await
}

async fn launch_original(root: &std::path::Path) -> (OwnedApp, Vec<u8>, Uuid) {
    let partition = Uuid::new_v4();
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "crash::process::killed_node_reopens_committed_singleton_only_after_fencing",
            "--nocapture",
        ])
        .env(CHILD_ROOT, root)
        .env("FUBE_TEST_PARTITION", partition.to_string());
    let mut child = None;
    OwnedApp::start(&mut child, command).unwrap();
    let mut child = child.unwrap();
    let until = Instant::now() + WAIT;
    while !root.join("ready").exists() {
        assert!(
            child.check_alive().is_ok() && Instant::now() < until,
            "{:?}",
            child.logs()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let bytes = fs::read(root.join("ready")).unwrap();
    (child, bytes, partition)
}

#[tokio::test]
async fn killed_node_reopens_committed_singleton_only_after_fencing() {
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        return run_node(root.into()).await;
    }
    let fixture = Fixture::new(1);
    let root = &fixture.0;
    let (mut child, bytes, partition) = launch_original(root).await;
    let report = || serde_json::from_slice::<(PersistedSingletonReport, String)>(&bytes).unwrap();
    let mut binding = singleton_binding();
    let mut foreign = binding.clone();
    foreign.fm.source.instance += 1;
    assert!(matches!(
        PersistedSingletonWatch::observe(
            singleton_options(root),
            child.status(),
            foreign,
            report().0
        ),
        Err(Error::Unsupported)
    ));
    let (original, old_host) = report();
    let mut watch = PersistedSingletonWatch::observe(
        singleton_options(root),
        child.status(),
        binding.clone(),
        original,
    )
    .unwrap();
    let ready = watch.ready().clone();
    assert_eq!(ready.unit.id.guid.0, partition.to_bytes_le());
    let db = root.join("ra.sqlite");
    assert!(matches!(
        prepare(&mut watch, child.status(), &binding, &db).await,
        Err(Error::Activation(LocalError::Busy))
    ));
    let endpoint = &ready.replica.service_endpoint;
    request(endpoint, "POST", "register").await;
    let commit = request(endpoint, "POST", "large/7").await["commit"]
        .as_i64()
        .unwrap();
    assert!(commit > 0);

    child.check_alive().unwrap();
    child.cleanup().unwrap();
    let dead = child.status();
    assert!(dead.cleanup_forced && dead.group_drained && dead.reaped);
    assert!(PersistedSingletonWatch::observe(
        singleton_options(root),
        dead,
        binding.clone(),
        report().0
    )
    .is_err());
    binding.fm.generation.generation += 1;
    let mut stale = binding.clone();
    stale.local.instance += 1;
    assert!(matches!(
        prepare(&mut watch, dead, &stale, &db).await,
        Err(Error::Unsupported)
    ));
    let work = root.join("data");
    let moved = root.join("original");
    fs::rename(&work, &moved).unwrap();
    fs::create_dir(&work).unwrap();
    let until = Instant::now() + WAIT;
    loop {
        match prepare(&mut watch, dead, &binding, &db).await {
            Err(Error::Activation(LocalError::Busy)) if Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(5)).await
            }
            Err(Error::Activation(LocalError::Mechanics(message))) => {
                assert!(message.contains("persisted work directory changed"));
                break;
            }
            Err(error) => panic!("{error:?}"),
            Ok(_) => panic!("adopted replacement directory"),
        }
    }
    fs::remove_dir(&work).unwrap();
    fs::rename(&moved, &work).unwrap();
    let (startup, store) = prepare(&mut watch, dead, &binding, &db).await.unwrap();
    assert_eq!(startup.local_node().instance, 21);
    assert!(startup.registration().any_replica_found);
    assert!(matches!(
        prepare(&mut watch, dead, &binding, &db).await,
        Err(Error::Activation(LocalError::Busy))
    ));
    verify_singleton_reopen(&fixture, binding, startup, store, ready, commit, &old_host).await;
}

async fn fenced_startup(
    watch: &mut PersistedSingletonWatch,
    process: ProcessStatus,
    binding: &ra::RestartBinding,
    root: &std::path::Path,
) -> (PersistedStartup, Store) {
    let until = Instant::now() + WAIT;
    loop {
        match prepare(watch, process, binding, &root.join("ra.sqlite")).await {
            Ok(pair) => return pair,
            Err(Error::Activation(LocalError::Busy)) if Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(error) => panic!("{error:?}"),
        }
    }
}

fn replacement_binding() -> ra::RestartBinding {
    let mut binding = singleton_binding();
    binding.local.instance += 1;
    binding.fm.generation.generation += 1;
    binding
}

#[tokio::test]
async fn abandoned_singleton_startups_burn_only_committed_instances() {
    let fixture = Fixture::new(1);
    let root = &fixture.0;
    let (mut child, bytes, _) = launch_original(root).await;
    let (report, host): (PersistedSingletonReport, String) =
        serde_json::from_slice(&bytes).unwrap();
    let mut binding = singleton_binding();
    let mut watch = PersistedSingletonWatch::observe(
        singleton_options(root),
        child.status(),
        binding.clone(),
        report,
    )
    .unwrap();
    let mut expected = watch.ready().clone();
    let address = &expected.replica.service_endpoint;
    request(address, "POST", "register").await;
    let commit = request(address, "POST", "large/7").await["commit"]
        .as_i64()
        .unwrap();
    child.cleanup().unwrap();
    binding.fm.generation.generation += 1;
    let (mut startup, mut store) = fenced_startup(&mut watch, child.status(), &binding, root).await;
    for (instance, activate, increment) in [(21, false, false), (22, true, false), (23, true, true)]
    {
        assert_eq!(startup.local_node().instance, instance);
        let header = GenerationHeader {
            number: binding.fm.generation.clone(),
            for_fm_replica: false,
        };
        let ack = NodeUpAck {
            activated: true,
            activation_sequence: 1,
            ..Default::default()
        };
        if activate {
            startup
                .accept_node_up_ack(&binding.fm.source, &header, &ack)
                .unwrap();
        }
        if increment {
            // Poll once to submit, then abandon only the observer. Retirement
            // must join this operation, not issue another instance increment.
            tokio::select! {
                biased;
                result = startup.commit_reopen() => result.unwrap(),
                _ = std::future::ready(()) => {}
            }
            expected.replica.instance += 1;
        }
        binding.local = startup.local_node().clone();
        binding.fm.generation.generation += 1;
        drop(store);
        (startup, store) = startup
            .restart_before_launch(binding.fm.clone(), 1, Default::default())
            .await
            .unwrap();
        assert!(startup
            .accept_node_up_ack(&binding.fm.source, &header, &ack)
            .is_err());
        assert!(startup.commit_reopen().await.is_err());
    }
    assert_eq!(startup.local_node().instance, 24);
    assert_eq!(expected.replica.instance, 51);
    verify_singleton_reopen(&fixture, binding, startup, store, expected, commit, &host).await;
}

async fn recover_in_child(root: PathBuf, stage: &str) {
    let (mut original, bytes, partition) = launch_original(&root).await;
    let (report, _): (PersistedSingletonReport, String) = serde_json::from_slice(&bytes).unwrap();
    let mut down = singleton_binding();
    let mut watch = PersistedSingletonWatch::observe(
        singleton_options(&root),
        original.status(),
        down.clone(),
        report,
    )
    .unwrap();
    let address = &watch.ready().replica.service_endpoint;
    request(address, "POST", "register").await;
    let commit = request(address, "POST", "large/7").await["commit"]
        .as_i64()
        .unwrap();
    original.cleanup().unwrap();
    let binding = replacement_binding();
    down.fm = binding.fm.clone();
    let (mut startup, _store) = fenced_startup(&mut watch, original.status(), &down, &root).await;
    assert_eq!(startup.local_node(), &binding.local);
    let header = GenerationHeader {
        number: binding.fm.generation,
        for_fm_replica: false,
    };
    startup
        .accept_node_up_ack(
            &binding.fm.source,
            &header,
            &NodeUpAck {
                activated: true,
                activation_sequence: 1,
                ..Default::default()
            },
        )
        .unwrap();
    startup.commit_reopen().await.unwrap();
    let mut node = startup.into_node().unwrap();
    node.start(&root.join("pkg"), "fabric:/Local", &[]).unwrap();
    let id = partition.to_bytes_le();
    if stage != "opening" {
        drive_until(&mut node, |n| {
            n.snapshot(id).committed.is_some_and(|s| {
                s.phase == ra::Phase::Ready && s.body.replica.state == NativeReplicaState::StandBy
            })
        })
        .await;
    }
    assert!(node.persisted_node_report().is_err());
    let report = node.interrupted_singleton_report().unwrap();
    let host = &node.activation().identity().unwrap().host_id;
    fs::write(
        root.join("pending"),
        serde_json::to_vec(&(report, host, commit)).unwrap(),
    )
    .unwrap();
    fs::rename(root.join("pending"), root.join("replacement")).unwrap();
    let until = Instant::now() + WAIT;
    while !root.join("release").exists() {
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    if !matches!(stage, "opening" | "standby") {
        let intent = promotion_intent(&node.snapshot(id).committed.unwrap().body);
        node.reconfigure_from_fm(intent, &binding.fm.source, &header)
            .unwrap();
        let expected = match stage {
            "status" => ra::ConfigurationStage::Status,
            "catchup" => ra::ConfigurationStage::Catchup,
            "end" => ra::ConfigurationStage::End,
            "complete" => ra::ConfigurationStage::Complete,
            _ => unreachable!(),
        };
        drive_until(&mut node, |n| {
            n.snapshot(id)
                .committed
                .unwrap()
                .reconfiguration
                .as_ref()
                .is_some_and(|c| c.stage == expected)
        })
        .await;
    }
    // Stop pumping RA: even a queued RAP reply cannot advance the stored FT.
    fs::write(root.join("interrupt"), stage).unwrap();
    tokio::time::sleep(WAIT).await;
    panic!("supervisor did not interrupt the replacement");
}

#[tokio::test]
async fn repeated_loss_requires_a_new_incarnation_and_fresh_promotion() {
    if let Some(stage) = std::env::var_os(INTERRUPT) {
        let root = std::env::var_os("FUBE_RECOVERY_ROOT").unwrap();
        return recover_in_child(root.into(), stage.to_str().unwrap()).await;
    }
    for stage in ["opening", "standby", "status", "catchup", "end", "complete"] {
        interrupt(stage).await;
    }
}

async fn interrupt(stage: &str) {
    let fixture = Fixture::new(1);
    let root = &fixture.0;
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "crash::process::repeated_loss_requires_a_new_incarnation_and_fresh_promotion",
            "--nocapture",
        ])
        .env(INTERRUPT, stage)
        .env("FUBE_RECOVERY_ROOT", root);
    let mut child = None;
    OwnedApp::start(&mut child, command).unwrap();
    let mut child = child.unwrap();
    let until = Instant::now() + WAIT;
    while !root.join("replacement").exists() {
        assert!(
            child.check_alive().is_ok() && Instant::now() < until,
            "{stage}: {:?}",
            child.logs()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (report, host, commit): (PersistedSingletonReport, String, i64) =
        serde_json::from_slice(&fs::read(root.join("replacement")).unwrap()).unwrap();
    let mut binding = replacement_binding();
    let mut options = singleton_options(root);
    options.node.as_mut().unwrap().instance = binding.local.instance;
    let mut watch =
        PersistedSingletonWatch::observe(options, child.status(), binding.clone(), report).unwrap();
    let mut expected = watch.ready().clone();
    let intent = promotion_intent(&expected);
    if stage == "opening" {
        assert!(watch.track_promotion(&binding.fm, &intent).is_err());
    } else if stage != "standby" {
        let mut stale = intent.clone();
        stale.configuration.replicas.0[0].instance -= 1;
        assert!(watch.track_promotion(&binding.fm, &stale).is_err());
        watch.track_promotion(&binding.fm, &intent).unwrap();
        expected.unit = intent.configuration.unit;
        if stage == "complete" {
            expected.unit.previous = Epoch::default();
        }
    }
    fs::write(root.join("release"), []).unwrap();
    while !root.join("interrupt").exists() {
        assert!(
            child.check_alive().is_ok() && Instant::now() < until,
            "{stage}: {:?}",
            child.logs()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    child.cleanup().unwrap();
    assert!(prepare(
        &mut watch,
        child.status(),
        &binding,
        &root.join("ra.sqlite")
    )
    .await
    .is_err());
    binding.fm.generation.generation += 1;
    let (startup, store) = fenced_startup(&mut watch, child.status(), &binding, root).await;
    assert_eq!(startup.local_node().instance, 22);
    assert_eq!(expected.replica.instance, 51);
    verify_singleton_reopen(&fixture, binding, startup, store, expected, commit, &host).await;
}
