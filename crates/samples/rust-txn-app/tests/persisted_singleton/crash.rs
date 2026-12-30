use super::*;

fn kill_host(node: &Node) {
    let pid = node.activation().process_status().unwrap().pid;
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
}

async fn retire(node: &mut Node, store: &Store) {
    let root = node.activation().root().unwrap().to_owned();
    assert!(!node.terminate().unwrap());
    drive_until(node, Node::quiescent).await;
    assert!(node.terminate().unwrap());
    drive_until(node, Node::quiescent).await;
    let process = node.activation().process_status().unwrap();
    assert!(process.reaped && process.group_drained && !root.exists());
    node.close_executor(WAIT).await.unwrap();
    assert!(store.close().await.unwrap().is_clean());
}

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
    kill_host(&old);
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
    retire(&mut old, &store).await;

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
    retire(&mut node, &store).await;
}

type Member<'a> = (&'a mut Node, &'a Store, &'a Fixture);

async fn replace_member((old, store, fixture): Member<'_>, id: ra::EntityId) -> (Node, Store) {
    drive_until(old, |n| {
        n.activation().process_status().unwrap().exit_observed
            && n.execution_quiescent()
            && n.snapshot(id).committed.is_some_and(|s| s.down_standby())
    })
    .await;
    retire(old, store).await;
    let down = old.snapshot(id).committed.unwrap();
    let local = &down.body.replica;
    let mut binding = ra::RestartBinding {
        deployment: "local".into(),
        local: local.node.clone(),
        fm: old.fm_session(),
    };
    binding.fm.generation.generation += 1;
    let db = fixture.0.join("ra.sqlite");
    let (mut startup, store) = old
        .prepare_persisted_restart(
            &binding,
            &db,
            local.node.instance + 1,
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();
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
    let opening = node.snapshot(id).committed.unwrap();
    assert_eq!(opening.body.unit, down.body.unit);
    assert_eq!(opening.body.replica.id, local.id);
    assert_eq!(opening.body.replica.node.instance, local.node.instance + 1);
    assert_eq!(opening.body.replica.instance, local.instance + 1);
    assert_eq!(opening.body.replica.current_role, local.current_role);
    assert!(opening.peer_creation.is_none() && opening.reconfiguration.is_none());
    assert!(opening.runtime.is_none() && opening.usage.is_none());
    let saved = down.persisted_membership().unwrap();
    let remote = saved
        .replicas
        .0
        .iter()
        .find(|r| r.node != local.node)
        .unwrap();
    assert!(remote.replication_endpoint.is_empty() && remote.service_endpoint.is_empty());
    assert!(opening
        .persisted_membership()
        .unwrap()
        .replicas
        .0
        .contains(remote));
    assert!(node.bind_peer(remote.node.clone()).is_err());
    node.start(&fixture.0.join("pkg"), "fabric:/Local", &[])
        .unwrap();
    (node, store)
}

async fn standby(node: &mut Node, id: ra::EntityId, commit: i64) -> String {
    drive_until(node, |n| {
        n.execution_quiescent()
            && n.snapshot(id)
                .committed
                .is_some_and(|s| s.phase == ra::Phase::Ready && s.body.replica.up)
            && n.activation()
                .logs()
                .iter()
                .any(|s| s.starts_with("LOCAL_TXN_REOPEN "))
    })
    .await;
    let state = node.snapshot(id).committed.unwrap();
    let local = &state.body.replica;
    assert_eq!(local.state, NativeReplicaState::StandBy);
    assert!(local.service_endpoint.is_empty() && !local.replication_endpoint.is_empty());
    assert!(state
        .persisted_membership()
        .unwrap()
        .replicas
        .0
        .contains(local));
    assert!(!state.persisted_build_primary());
    let address = node
        .activation()
        .logs()
        .iter()
        .find_map(|line| line.strip_prefix("LOCAL_TXN_REOPEN "))
        .unwrap()
        .to_owned();
    let info = request(&address, "GET", "diagnostics").await;
    assert_eq!(info["provider"]["open"], "Existing");
    assert_eq!(info["replica"], local.id);
    let provider = &info["provider"];
    assert!(
        provider["replayed"]["9"] == commit || provider["rebuilt"]["9"] == commit,
        "{info}"
    );
    assert_eq!(
        info["access"],
        serde_json::json!(["NotPrimary", "NotPrimary"])
    );
    address
}

async fn upload_pair_inventory(
    node: &mut Node,
    id: ra::EntityId,
    header: &GenerationHeader,
) -> ra::LfumInventory {
    let fm = node.fm_session().source;
    node.process_generation_proposal(&fm, header).unwrap();
    assert!(matches!(
        node.process_generation_update(&fm, &GenerationUpdate::default(), header)
            .unwrap(),
        ra::GenerationUpdateOutcome::UploadRequired
    ));
    drive_until(node, |n| {
        n.lfum_inventory().unwrap().is_some() && n.execution_quiescent()
    })
    .await;
    let inventory = node.take_lfum_inventory().unwrap().unwrap();
    let [unit] = inventory.units.0.as_slice() else {
        panic!("missing pair inventory")
    };
    let state = node.snapshot(id).committed.unwrap();
    assert!(!unit.report_from_primary);
    assert_eq!(unit.unit, state.body.unit);
    assert_eq!(unit.replicas.0.len(), 2);
    for member in &unit.replicas.0 {
        let replica = &member.description;
        if replica.node == state.body.replica.node {
            assert_eq!(replica, &state.body.replica);
        } else {
            assert!(replica.replication_endpoint.is_empty() && replica.service_endpoint.is_empty());
            assert_eq!((replica.first_lsn, replica.last_lsn), (-1, -1));
            assert_eq!(replica.state, NativeReplicaState::Ready);
        }
    }
    assert!(node
        .complete_lfum_upload(inventory.upload, &fm, header)
        .unwrap());
    inventory
}

pub(super) async fn recover_pair(
    primary: Member<'_>,
    secondary: Member<'_>,
    id: ra::EntityId,
    commit: i64,
) {
    let previous = primary.0.snapshot(id).committed.unwrap();
    let history = previous.primary_deactivation.unwrap();
    kill_host(primary.0);
    kill_host(secondary.0);
    let (mut p, p_store) = replace_member(primary, id).await;
    let p_address = standby(&mut p, id, commit).await;
    let session = p.fm_session();
    let mut header = GenerationHeader {
        number: session.generation,
        for_fm_replica: false,
    };
    header.number.generation += 1;
    let p_report = upload_pair_inventory(&mut p, id, &header).await;
    let p_node = p.snapshot(id).committed.unwrap().body.replica.node.clone();
    let (mut s, s_store) = replace_member(secondary, id).await;
    assert!(s.bind_persisted_recovery_peer(&p_node, &p_report).is_err());
    let s_address = standby(&mut s, id, commit).await;
    assert!(s.bind_persisted_recovery_peer(&p_node, &p_report).is_err());
    let s_report = upload_pair_inventory(&mut s, id, &header).await;
    let s_node = s.snapshot(id).committed.unwrap().body.replica.node.clone();
    assert!(s
        .bind_persisted_recovery_peer(&previous.body.replica.node, &p_report)
        .is_err());
    let mut wrong = p_report.clone();
    wrong.units.0[0].replicas.0[0].description.current_role = NativeReplicaRole::Secondary;
    assert!(s.bind_persisted_recovery_peer(&p_node, &wrong).is_err());
    s.bind_persisted_recovery_peer(&p_node, &p_report).unwrap();
    let mut wrong = s_report.clone();
    wrong.units.0[0].replicas.0[0].description.instance += 1;
    assert!(p.bind_persisted_recovery_peer(&s_node, &wrong).is_err());
    let mut wrong = s_report.clone();
    wrong.units.0[0].replicas.0[1].description.instance = pair::idle().incarnation;
    assert!(p.bind_persisted_recovery_peer(&s_node, &wrong).is_err());
    p.bind_persisted_recovery_peer(&s_node, &s_report).unwrap();
    assert!(p.bind_persisted_recovery_peer(&s_node, &s_report).is_err());
    let mut promotion = DoReconfiguration::default();
    let config = &mut promotion.configuration;
    let candidate = p.snapshot(id).committed.unwrap();
    config.unit = candidate.body.unit.clone();
    config.unit.previous = config.unit.current;
    config.unit.current.configuration += 0x1_0000_0001;
    config.service = candidate.body.service.clone();
    let mut member = candidate.body.replica.clone();
    member.previous_role = NativeReplicaRole::Primary;
    member.state = NativeReplicaState::InBuild;
    config.replicas.0.push(member);
    assert!(p
        .reconfigure_from_fm(promotion, &session.source, &header)
        .is_err());
    for (node, store, address) in [(&mut p, p_store, p_address), (&mut s, s_store, s_address)] {
        let state = node.snapshot(id).committed.unwrap();
        assert_eq!(state.primary_deactivation, Some(history));
        assert_eq!(state.body.unit, previous.body.unit);
        assert!(state.reconfiguration.is_none() && state.remote_idles.is_empty());
        response(&address, "GET", "service", 503).await;
        response(&address, "POST", "large/10", 503).await;
        node.close(state.body.unit.id.clone(), ra::CloseMode::Close)
            .unwrap();
        drive_until(node, |n| {
            n.snapshot(id).committed.is_some_and(|s| s.down_standby())
        })
        .await;
        retire(node, &store).await;
    }
}
