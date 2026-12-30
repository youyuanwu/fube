use super::*;

#[tokio::test]
async fn killed_primary_reopens_existing_data_only_after_fenced_handoff() {
    let fixture = Fixture::new(1);
    let db = fixture.0.join("ra.sqlite");
    let work = fixture.0.join("data");
    let package = fixture.0.join("pkg");
    let mut binding = ra::RestartBinding {
        deployment: "local".into(),
        local: NodeInstance {
            id: [4; 16],
            instance: 20,
        },
        fm: ra::FmSession {
            source: NodeInstance {
                id: [8; 16],
                instance: 30,
            },
            generation: GenerationNumber {
                owner: [8; 16],
                generation: 7,
            },
        },
    };
    let store = Arc::new(binding.create_new(&db, Default::default()).await.unwrap());
    let mut options = Options::new(fixture.0.clone());
    options.profile = Profile::PersistedStatefulPrimaryLifecycle;
    options.node = Some(fube_hosting::local::NodeContext {
        id: "04".repeat(16),
        instance: binding.local.instance,
        name: "node1".into(),
        ip: std::net::Ipv4Addr::LOCALHOST.into(),
    });
    options.persisted_work_directory = Some(work.clone());
    let mut old = Node::new(
        Activation::new(options).unwrap(),
        store.clone(),
        binding.initial_admission(),
        Default::default(),
    )
    .unwrap();
    old.start(&package, "fabric:/Local", &[]).unwrap();
    drive_until(&mut old, |n| n.package_registration().registered).await;
    let partition = Uuid::new_v4();
    let body = primary(&old, partition, binding.local.clone());
    let id = body.unit.id.guid.0;
    old.open_stateful_primary(body.clone()).unwrap();
    drive_until(&mut old, |n| {
        n.snapshot(id)
            .committed
            .is_some_and(|s| s.phase == ra::Phase::Ready)
    })
    .await;
    let ready = old.snapshot(id).committed.unwrap();
    let endpoint = &ready.body.replica.service_endpoint;
    request(endpoint, "POST", "register").await;
    let commit = request(endpoint, "POST", "large/7").await["commit"]
        .as_i64()
        .unwrap();
    assert!(commit > 0);
    let pid = old.activation().process_status().unwrap().pid;
    let root = old.activation().root().unwrap().to_owned();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
    drive_until(&mut old, |n| {
        n.activation().process_status().unwrap().exit_observed
            && n.snapshot(id).committed.is_some_and(|s| s.down_standby())
    })
    .await;
    assert_eq!(old.retained_usage(), 1);
    assert!(old
        .prepare_persisted_restart(&binding, &db, 21, Default::default(), Default::default())
        .await
        .is_err());
    assert!(!old.terminate().unwrap());
    drive_until(&mut old, Node::quiescent).await;
    assert!(old.terminate().unwrap());
    drive_until(&mut old, Node::quiescent).await;
    let process = old.activation().process_status().unwrap();
    assert!(process.reaped && process.group_drained && !root.exists());
    old.close_executor(WAIT).await.unwrap();
    assert!(store.close().await.unwrap().is_clean());

    // A path replacement is not the fenced directory, even if it is empty.
    let moved = fixture.0.join("original");
    fs::rename(&work, &moved).unwrap();
    fs::create_dir(&work).unwrap();
    assert!(old
        .prepare_persisted_restart(&binding, &db, 21, Default::default(), Default::default())
        .await
        .is_err());
    fs::remove_dir(&work).unwrap();
    fs::rename(&moved, &work).unwrap();
    let mut wrong = (*old.snapshot(id).committed.unwrap()).clone();
    Arc::make_mut(&mut wrong.body).replica.instance -= 1;
    let settings = ra::Settings {
        persisted_local_primary: true,
        max_entities: 1,
        ..Default::default()
    };
    assert!(matches!(
        binding
            .open_persisted_singleton(&db, &wrong, 99, Default::default(), settings)
            .await,
        Err(ra::Failure::Admission("persisted predecessor mismatch"))
    ));
    binding.fm.generation.generation += 1;
    let (mut startup, store) = old
        .prepare_persisted_restart(&binding, &db, 21, Default::default(), Default::default())
        .await
        .unwrap();
    assert_eq!(startup.local_node().instance, 21);
    assert!(startup.registration().any_replica_found);
    assert_eq!(
        startup.registration().packages.0[0].version,
        body.service.version
    );
    assert!(old.activation().check_persisted_retirement().is_err());
    let header = GenerationHeader {
        number: binding.fm.generation.clone(),
        for_fm_replica: false,
    };
    let mut stale = header.clone();
    stale.number.generation -= 1;
    let fm = &binding.fm.source;
    let ack = NodeUpAck {
        activated: true,
        activation_sequence: 1,
        ..Default::default()
    };
    assert!(startup.accept_node_up_ack(fm, &stale, &ack).is_err());
    assert!(startup
        .accept_node_up_ack(&binding.local, &header, &ack)
        .is_err());
    assert!(startup
        .accept_node_up_ack(
            fm,
            &header,
            &NodeUpAck {
                activated: false,
                ..ack.clone()
            }
        )
        .is_err());
    assert!(startup.commit_reopen().await.is_err());
    startup.accept_node_up_ack(fm, &header, &ack).unwrap();
    assert!(startup.accept_node_up_ack(fm, &header, &ack).is_err());
    startup.commit_reopen().await.unwrap();
    startup.commit_reopen().await.unwrap();
    let mut node = startup.into_node().unwrap();
    let opening = node.snapshot(id).committed.unwrap();
    assert_eq!(opening.phase, ra::Phase::Opening);
    assert!(opening.runtime.is_none() && opening.usage.is_none());
    assert_eq!(opening.body.replica.node.instance, 21);
    assert_eq!(opening.body.replica.instance, 51);
    assert!(node.retry(body.unit.id.clone()).is_err());
    assert!(node.start(&package, "fabric:/Different", &[]).is_err());
    assert!(node.activation().process_status().is_none());
    node.start(&package, "fabric:/Local", &[]).unwrap();
    assert!(node.open_stateful_primary(body.clone()).is_err());
    drive_until(&mut node, |n| {
        n.snapshot(id)
            .committed
            .is_some_and(|s| s.phase == ra::Phase::Ready && s.body.replica.up)
            && n.activation()
                .logs()
                .iter()
                .any(|s| s.starts_with("LOCAL_TXN_REOPEN "))
    })
    .await;
    let reopened = node.snapshot(id).committed.unwrap();
    assert_ne!(
        reopened.runtime.as_ref().unwrap().host,
        ready.runtime.as_ref().unwrap().host
    );
    assert_eq!(reopened.body.replica.state, NativeReplicaState::StandBy);
    assert!(reopened.body.replica.service_endpoint.is_empty());
    assert_eq!(reopened.body.unit, body.unit);
    let logs = node.activation().logs();
    let diagnostics = logs
        .iter()
        .find_map(|s| s.strip_prefix("LOCAL_TXN_REOPEN "))
        .unwrap();
    let info = request(diagnostics, "GET", "diagnostics").await;
    assert_eq!(info["provider"]["open"], "Existing");
    assert_eq!(info["partition"], partition.to_string());
    assert_eq!(info["replica"], 40);
    let provider = &info["provider"];
    assert!(
        provider["replayed"]["7"] == commit || provider["rebuilt"]["7"] == commit,
        "{info}"
    );
    assert_eq!(
        info["access"],
        serde_json::json!(["NotPrimary", "NotPrimary"])
    );
    response(diagnostics, "GET", "service", 503).await;
    response(diagnostics, "POST", "large/8", 503).await;
    promote(
        &mut node,
        &reopened.body,
        &header,
        commit,
        diagnostics,
        None,
    )
    .await;
    node.close(body.unit.id, ra::CloseMode::Close).unwrap();
    drive_until(&mut node, |n| {
        n.snapshot(id).committed.is_some_and(|s| s.down_standby())
    })
    .await;
    assert!(!node.terminate().unwrap());
    drive_until(&mut node, Node::quiescent).await;
    assert!(node.terminate().unwrap());
    drive_until(&mut node, Node::quiescent).await;
    node.close_executor(WAIT).await.unwrap();
    assert!(store.close().await.unwrap().is_clean());
}
