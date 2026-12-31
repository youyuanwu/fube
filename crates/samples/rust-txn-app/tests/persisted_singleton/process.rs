use super::*;
use fube_hosting::local::{LocalError, ProcessStatus};
use fube_local_host::process::OwnedApp;
use fube_node::local::{
    Error, PersistedSingletonReport, PersistedSingletonWatch, PersistedStartup,
};

const CHILD_ROOT: &str = "FUBE_PERSISTED_NODE_CHILD";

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

#[tokio::test]
async fn killed_node_reopens_committed_singleton_only_after_fencing() {
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        return run_node(root.into()).await;
    }
    let fixture = Fixture::new(1);
    let root = &fixture.0;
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
