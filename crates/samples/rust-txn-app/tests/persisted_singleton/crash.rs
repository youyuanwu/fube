use super::*;
use fube_node::control::ingress::{Ingress, Placement};

#[path = "activation.rs"]
mod activation;
#[path = "process.rs"]
mod process;
#[path = "rejoin.rs"]
pub(super) mod rejoin;

pub(super) fn kill_host(node: &Node) {
    let pid = node.activation().process_status().unwrap().pid;
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
}

pub(super) async fn retire(node: &mut Node, store: &Store) {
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

pub(super) fn singleton_binding() -> ra::RestartBinding {
    ra::RestartBinding {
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
    }
}

fn singleton_options(root: &std::path::Path) -> Options {
    let mut options = Options::new(root.to_owned());
    options.profile = Profile::PersistedStatefulPrimaryLifecycle;
    options.node = Some(fube_hosting::local::NodeContext {
        id: "04".repeat(16),
        instance: singleton_binding().local.instance,
        name: "node1".into(),
        ip: std::net::Ipv4Addr::LOCALHOST.into(),
    });
    options.persisted_work_directory = Some(root.join("data"));
    options
}

async fn start_singleton(
    root: &std::path::Path,
    partition: Uuid,
) -> (Node, Arc<Store>, AddInstance) {
    let binding = singleton_binding();
    let store = Arc::new(
        binding
            .create_new(root.join("ra.sqlite"), Default::default())
            .await
            .unwrap(),
    );
    let mut old = Node::new(
        Activation::new(singleton_options(root)).unwrap(),
        store.clone(),
        binding.initial_admission(),
        Default::default(),
    )
    .unwrap();
    old.start(&root.join("pkg"), "fabric:/Local", &[]).unwrap();
    drive_until(&mut old, |n| n.package_registration().registered).await;
    let body = primary(&old, partition, binding.local.clone());
    let id = body.unit.id.guid.0;
    old.open_stateful_primary(body.clone()).unwrap();
    drive_until(&mut old, |n| {
        n.snapshot(id)
            .committed
            .is_some_and(|s| s.phase == ra::Phase::Ready)
    })
    .await;
    (old, store, body)
}

#[tokio::test]
async fn killed_primary_reopens_existing_data_only_after_fenced_handoff() {
    let fixture = Fixture::new(1);
    let db = fixture.0.join("ra.sqlite");
    let work = fixture.0.join("data");
    let mut binding = singleton_binding();
    let partition = Uuid::new_v4();
    let (mut old, store, body) = start_singleton(&fixture.0, partition).await;
    let id = body.unit.id.guid.0;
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
    let (startup, store) = old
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
    verify_singleton_reopen(
        &fixture,
        binding,
        startup,
        store,
        body,
        commit,
        &ready.runtime.as_ref().unwrap().host,
    )
    .await;
}

async fn verify_singleton_reopen(
    fixture: &Fixture,
    binding: ra::RestartBinding,
    mut startup: fube_node::local::PersistedStartup,
    store: Store,
    body: AddInstance,
    commit: i64,
    old_host: &str,
) {
    let id = body.unit.id.guid.0;
    let partition = Uuid::from_bytes_le(id);
    let package = fixture.0.join("pkg");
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
    assert_eq!(
        opening.body.replica.node.instance,
        binding.local.instance + 1
    );
    assert_eq!(opening.body.replica.instance, body.replica.instance + 1);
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
    assert_ne!(reopened.runtime.as_ref().unwrap().host, old_host);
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
    reopen_retired(old, fixture, id).await
}

pub(super) async fn reopen_retired(
    old: &mut Node,
    fixture: &Fixture,
    id: ra::EntityId,
) -> (Node, Store) {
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
    standby_key(node, id, "9", commit).await
}

pub(super) async fn standby_key(
    node: &mut Node,
    id: ra::EntityId,
    key: &str,
    commit: i64,
) -> String {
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
        provider["replayed"][key] == commit || provider["rebuilt"][key] == commit,
        "{info}"
    );
    assert_eq!(
        info["access"],
        serde_json::json!(["NotPrimary", "NotPrimary"])
    );
    address
}

async fn begin_pair_inventory(node: &mut Node, header: &GenerationHeader) {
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
}

pub(super) async fn pair_inventory(
    node: &mut Node,
    id: ra::EntityId,
    header: &GenerationHeader,
) -> ra::LfumInventory {
    begin_pair_inventory(node, header).await;
    let fm = node.fm_session().source;
    let inventory = node.take_lfum_inventory().unwrap().unwrap();
    assert!(node
        .complete_lfum_upload(inventory.upload, &fm, header)
        .unwrap());
    assert_eq!(inventory.units.0[0].unit.id.guid.0, id);
    inventory
}

async fn upload_pair_inventory(
    node: &mut Node,
    id: ra::EntityId,
    header: &GenerationHeader,
) -> ra::LfumInventory {
    let inventory = pair_inventory(node, id, header).await;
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
            assert!(state
                .persisted_membership()
                .unwrap()
                .replicas
                .0
                .contains(replica));
        }
    }
    inventory
}

struct Reopened {
    primary: (Node, Store, String),
    secondary: (Node, Store, String),
    header: GenerationHeader,
    promotion: DoReconfiguration,
}

async fn reopen_pair(
    primary: Member<'_>,
    secondary: Member<'_>,
    id: ra::EntityId,
    commit: i64,
) -> Reopened {
    let previous = primary.0.snapshot(id).committed.unwrap();
    let destination = secondary.0.snapshot(id).committed.unwrap();
    let ic = |state: &ra::EntityState| {
        state
            .intermediate_configuration
            .as_ref()
            .map_or(Epoch::default(), |ic| ic.unit.current)
    };
    let prior_ic = ic(&destination);
    let interrupted = previous.body.unit.previous != Epoch::default();
    let retain_pc = destination.body.unit.previous != Epoch::default();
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
    assert_eq!(s_report.units.0[0].intermediate, prior_ic);
    assert_eq!(p_report.units.0[0].intermediate, ic(&previous));
    let s_node = s.snapshot(id).committed.unwrap().body.replica.node.clone();
    assert!(s
        .bind_persisted_recovery_peer(&previous.body.replica.node, &p_report)
        .is_err());
    let mut wrong = p_report.clone();
    wrong.units.0[0].replicas.0[0].description.current_role = NativeReplicaRole::Secondary;
    assert!(s.bind_persisted_recovery_peer(&p_node, &wrong).is_err());
    if interrupted {
        let mut wrong = p_report.clone();
        wrong.units.0[0].unit.previous = Epoch::default();
        assert!(s.bind_persisted_recovery_peer(&p_node, &wrong).is_err());
        let mut wrong = p_report.clone();
        wrong.units.0[0].replicas.0[1].description.previous_role = NativeReplicaRole::None;
        assert!(s.bind_persisted_recovery_peer(&p_node, &wrong).is_err());
        let mut wrong = p_report.clone();
        wrong.units.0[0].replicas.0[1].description.state = if prior_ic == previous.body.unit.current
        {
            NativeReplicaState::StandBy
        } else if ic(&previous) == Epoch::default() {
            NativeReplicaState::Ready
        } else {
            NativeReplicaState::InBuild
        };
        assert!(s.bind_persisted_recovery_peer(&p_node, &wrong).is_err());
        let mut wrong = p_report.clone();
        wrong.units.0[0].replicas.0[0].description.instance += 1;
        assert!(s.bind_persisted_recovery_peer(&p_node, &wrong).is_err());
    }
    s.bind_persisted_recovery_peer(&p_node, &p_report).unwrap();
    let mut wrong = s_report.clone();
    wrong.units.0[0]
        .replicas
        .0
        .iter_mut()
        .find(|r| r.description.node != s_node)
        .unwrap()
        .description
        .instance += 1;
    assert!(p.bind_persisted_recovery_peer(&s_node, &wrong).is_err());
    let mut wrong = s_report.clone();
    wrong.units.0[0]
        .replicas
        .0
        .iter_mut()
        .find(|r| r.description.node == s_node)
        .unwrap()
        .description
        .instance -= 1;
    assert!(p.bind_persisted_recovery_peer(&s_node, &wrong).is_err());
    if s.snapshot(id).committed.unwrap().body.replica.current_role == NativeReplicaRole::Idle {
        let [candidate, idle] = s_report.units.0[0].replicas.0.as_slice() else {
            panic!("missing interrupted build membership");
        };
        assert_eq!(
            idle.description.previous_role,
            destination.body.replica.previous_role
        );
        if prior_ic == Epoch::default() {
            assert_eq!(idle.intermediate_role, NativeReplicaRole::None);
        } else {
            assert_eq!(idle.intermediate_role, NativeReplicaRole::Secondary);
            assert_eq!(candidate.intermediate_role, NativeReplicaRole::Primary);
            for change in [
                |u: &mut FailoverUnitInfo| u.intermediate = u.unit.previous,
                |u: &mut FailoverUnitInfo| {
                    u.intermediate.configuration = u.unit.current.configuration + 0x1_0000_0001
                },
                |u: &mut FailoverUnitInfo| {
                    u.replicas.0[0].intermediate_role = NativeReplicaRole::None
                },
                |u: &mut FailoverUnitInfo| {
                    u.replicas.0[1].description.current_role = NativeReplicaRole::Secondary
                },
            ] {
                let mut wrong = s_report.clone();
                change(&mut wrong.units.0[0]);
                assert!(p.bind_persisted_recovery_peer(&s_node, &wrong).is_err());
            }
        }
        assert_eq!(idle.description.current_role, NativeReplicaRole::Idle);
        let mut wrong = s_report.clone();
        wrong.units.0[0].replicas.0[1].description.previous_role = NativeReplicaRole::None;
        assert!(p.bind_persisted_recovery_peer(&s_node, &wrong).is_err());
        let mut wrong = s_report.clone();
        wrong.units.0[0].replicas.0[1].intermediate_role = if prior_ic == Epoch::default() {
            NativeReplicaRole::Secondary
        } else {
            NativeReplicaRole::None
        };
        assert!(p.bind_persisted_recovery_peer(&s_node, &wrong).is_err());
    }
    p.bind_persisted_recovery_peer(&s_node, &s_report).unwrap();
    assert!(p.bind_persisted_recovery_peer(&s_node, &s_report).is_err());
    let mut promotion = DoReconfiguration::default();
    let config = &mut promotion.configuration;
    let candidate = p.snapshot(id).committed.unwrap();
    config.unit = candidate.body.unit.clone();
    if !retain_pc {
        config.unit.previous = config.unit.current;
    }
    config.unit.current.configuration += 0x1_0000_0001;
    config.service = candidate.body.service.clone();
    let mut member = candidate.body.replica.clone();
    if !retain_pc {
        member.previous_role = NativeReplicaRole::Primary;
    }
    member.state = NativeReplicaState::InBuild;
    config.replicas.0.push(member);
    assert!(p
        .reconfigure_from_fm(promotion.clone(), &session.source, &header)
        .is_err());
    for (node, address, old) in [
        (&mut p, &p_address, previous),
        (&mut s, &s_address, destination),
    ] {
        let state = node.snapshot(id).committed.unwrap();
        let history = old
            .peer_creation
            .as_ref()
            .map_or(old.primary_deactivation, |created| {
                Some((created.deactivation.epoch, created.deactivation.catchup_lsn))
            });
        assert_eq!(state.primary_deactivation, history);
        assert_eq!(state.unconfirmed_peer_history, old.unconfirmed_peer_history);
        assert_eq!(state.body.unit, old.body.unit);
        assert!(state.pair_recovery_actions(&header.number).is_none());
        assert!(state.reconfiguration.is_none() && state.remote_idles.is_empty());
        response(address, "GET", "service", 503).await;
        response(address, "POST", "large/10", 503).await;
    }
    let mut secondary = s.snapshot(id).committed.unwrap().body.replica.clone();
    if !retain_pc {
        secondary.previous_role = NativeReplicaRole::Secondary;
    }
    secondary.current_role = NativeReplicaRole::Secondary;
    secondary.state = NativeReplicaState::InBuild;
    promotion.configuration.replicas.0.push(secondary);
    for r in &mut promotion.configuration.replicas.0 {
        r.replication_endpoint.clear();
    }
    Reopened {
        primary: (p, p_store, p_address),
        secondary: (s, s_store, s_address),
        header,
        promotion,
    }
}

async fn interrupt_pair(
    mut pair: Reopened,
    p_fixture: &Fixture,
    s_fixture: &Fixture,
    commit: i64,
    stop: Stop,
) -> Reopened {
    let id = pair.promotion.configuration.unit.id.guid.0;
    let (p, p_store, _) = &mut pair.primary;
    let (s, s_store, _) = &mut pair.secondary;
    let mode = if stop == Stop::Progress {
        Progress::Interrupt
    } else {
        Progress::Select
    };
    let (from_s, from_p, decision) =
        progress(p, s, &pair.promotion, &pair.header, commit, mode).await;
    let withheld = match decision {
        Decision::Interrupted(answer) => {
            assert_eq!(
                p.snapshot(id).committed.unwrap().pair_recovery_stage(),
                Some(ra::PairRecoveryStage::GetLsn)
            );
            Withheld::Progress(answer)
        }
        Decision::Build(create) => {
            let effect =
                match rebuild(p, s, &from_s, &from_p, &pair.header, create, Some(stop)).await {
                    Rebuild::Withheld(effect) => effect,
                    Rebuild::Phase3(body, _) if stop == Stop::Phase3 => Withheld::Copied(body),
                    Rebuild::Phase3(body, _) => Box::pin(activation::finish(
                        p,
                        s,
                        [&from_s, &from_p],
                        &pair.header,
                        &pair.promotion,
                        &body,
                        activation::Mode::Interrupt(stop),
                    ))
                    .await
                    .expect_err("unexpected completed activation"),
                };
            let state = s.snapshot(id).committed.unwrap();
            let primary = p.snapshot(id).committed.unwrap();
            if matches!(stop, Stop::Confirm | Stop::Refresh | Stop::Phase3) {
                assert_eq!(state.body.replica.current_role, NativeReplicaRole::Idle);
                assert_eq!(state.body.replica.state, NativeReplicaState::Ready);
                assert_eq!(
                    state
                        .intermediate_configuration
                        .as_ref()
                        .unwrap()
                        .unit
                        .current,
                    state.body.unit.current
                );
                assert_eq!(
                    primary.intermediate_configuration.is_some(),
                    stop == Stop::Phase3
                );
                assert_eq!(
                    primary.persisted_membership().unwrap().replicas.0[1].state,
                    if stop == Stop::Confirm {
                        NativeReplicaState::InBuild
                    } else {
                        NativeReplicaState::Ready
                    }
                );
            } else if matches!(stop, Stop::Opening | Stop::Idle | Stop::Build | Stop::Copy) {
                assert_eq!(state.body.replica.current_role, NativeReplicaRole::Idle);
                assert_eq!(state.body.replica.state, NativeReplicaState::InBuild);
            }
            if let Some(old) = &primary.unconfirmed_peer_history {
                assert_eq!(
                    state.primary_deactivation,
                    if matches!(
                        stop,
                        Stop::Confirm
                            | Stop::Deactivated
                            | Stop::Activate
                            | Stop::Secondary
                            | Stop::Activated
                    ) {
                        primary.primary_deactivation
                    } else {
                        Some((old.epoch, old.catchup_lsn))
                    }
                );
            } else {
                assert_eq!(state.primary_deactivation, primary.primary_deactivation);
            }
            effect
        }
        Decision::Redirect(_) => panic!("unexpected redirect"),
    };
    let mut next = reopen_pair((p, p_store, p_fixture), (s, s_store, s_fixture), id, commit).await;
    let old = &pair.promotion.configuration;
    let config = &next.promotion.configuration;
    let activated = matches!(stop, Stop::Activated | Stop::End | Stop::Completed);
    assert_eq!(
        config.unit.previous,
        if activated {
            old.unit.current
        } else {
            old.unit.previous
        }
    );
    assert_eq!(
        config.unit.current.configuration,
        old.unit.current.configuration + 0x1_0000_0001
    );
    let p = &mut next.primary.0;
    let fm = p.fm_session().source;
    let interrupted = old.unit.current;
    assert!(p
        .reconfigure_from_fm(pair.promotion.clone(), &fm, &next.header)
        .is_err());
    assert!(p
        .reconfigure_from_fm(next.promotion.clone(), &fm, &pair.header)
        .is_err());
    let mut wrong = next.promotion.clone();
    wrong.configuration.unit.previous = if activated {
        old.unit.previous
    } else {
        interrupted
    };
    assert!(p.reconfigure_from_fm(wrong, &fm, &next.header).is_err());
    let mut wrong = next.promotion.clone();
    wrong.configuration.unit.current = interrupted;
    assert!(p.reconfigure_from_fm(wrong, &fm, &next.header).is_err());
    if stop != Stop::Progress {
        let mut wrong = next.promotion.clone();
        wrong.configuration.replicas.0[1].current_role = NativeReplicaRole::Idle;
        assert!(p.reconfigure_from_fm(wrong, &fm, &next.header).is_err());
    }
    match withheld {
        Withheld::Progress(body) => {
            let old_peer = body.replica.replica.node.clone();
            assert!(p
                .get_lsn_reply_from_peer(*body, &old_peer, &next.header)
                .is_err());
        }
        Withheld::Opened(body) => {
            let old_peer = body.replica.node.clone();
            assert!(p
                .create_replica_reply_from_peer(*body, &old_peer, &next.header)
                .is_err());
        }
        Withheld::Copied(body) => {
            let source = &next.promotion.configuration.replicas.0[0].node;
            let s = &mut next.secondary.0;
            let token = s
                .deactivate_replica_from_peer(*body, source, &next.header)
                .unwrap();
            activation::ignored(s, token).await;
        }
        Withheld::Confirmed(body) => {
            let old_peer = body.replica.node.clone();
            assert!(p
                .deactivate_reply_from_peer(*body, &old_peer, &next.header)
                .is_err());
        }
        Withheld::Activate(body) => {
            let source = &next.promotion.configuration.replicas.0[0].node;
            assert!(next
                .secondary
                .0
                .activate_replica_from_peer(*body, source, &next.header)
                .is_err());
        }
        Withheld::Activated(body) => {
            let source = body.replica.node.clone();
            assert!(p
                .activate_reply_from_peer(*body, &source, &next.header)
                .is_err());
        }
        Withheld::Pending | Withheld::FmReply => {}
    }
    next
}

pub(super) async fn recover_pair(
    primary: Member<'_>,
    secondary: Member<'_>,
    id: ra::EntityId,
    commit: i64,
    recovery: Recovery,
) {
    let complete = recovery != Recovery::AfterCatchup;
    let (mut p_fixture, mut s_fixture) = (primary.2, secondary.2);
    let mut pair = reopen_pair(primary, secondary, id, commit).await;
    let rounds = match recovery {
        Recovery::Rounds(rounds) => rounds,
        _ => &[],
    };
    let mut redirects = 0;
    for &stop in rounds {
        if stop != Stop::Redirect {
            // Each handoff holds both generations of Nodes across awaits.
            pair = Box::pin(interrupt_pair(pair, p_fixture, s_fixture, commit, stop)).await;
            continue;
        }
        let (_, _, Decision::Redirect(answer)) = progress(
            &mut pair.primary.0,
            &mut pair.secondary.0,
            &pair.promotion,
            &pair.header,
            commit,
            Progress::Redirect,
        )
        .await
        else {
            panic!("expected redirect");
        };
        for address in [&pair.primary.2, &pair.secondary.2] {
            let info = request(address, "GET", "diagnostics").await;
            assert_eq!(info["access"][1], "NotPrimary", "{info}");
        }
        std::mem::swap(&mut pair.primary, &mut pair.secondary);
        std::mem::swap(&mut p_fixture, &mut s_fixture);
        let promotion = &mut pair.promotion;
        let config = &mut promotion.configuration;
        config.unit.current.configuration += 0x1_0000_0001;
        config.replicas.0.swap(0, 1);
        config.replicas.0[0].current_role = NativeReplicaRole::Primary;
        config.replicas.0[1].current_role = NativeReplicaRole::Secondary;
        for member in &mut config.replicas.0 {
            member.first_lsn = -1;
            member.last_lsn = -1;
        }
        // Exercise both FM forms: omitted progress or an exact echo of
        // the frozen answer, never the artificially inflated wire tail.
        redirects += 1;
        if redirects % 2 == 0 {
            config.replicas.0[0].first_lsn = answer.replica.replica.first_lsn;
            config.replicas.0[0].last_lsn = answer.replica.replica.last_lsn;
        }
        for change in [
            |c: &mut Configuration| c.unit.previous = c.unit.current,
            |c: &mut Configuration| c.unit.current.configuration += 0x1_0000_0001,
            |c: &mut Configuration| c.replicas.0[0].last_lsn = 9999,
            |c: &mut Configuration| c.replicas.0[1].replication_endpoint = "other".into(),
        ] {
            let mut wrong = promotion.clone();
            change(&mut wrong.configuration);
            let candidate = &mut pair.primary.0;
            assert!(candidate
                .reconfigure_from_fm(wrong, &candidate.fm_session().source, &pair.header)
                .is_err());
        }
    }
    let Reopened {
        primary: (mut p, p_store, p_address),
        secondary: (mut s, s_store, s_address),
        header,
        promotion,
    } = pair;
    let p_db = p_fixture.0.join("ra.sqlite");
    let s_db = s_fixture.0.join("ra.sqlite");
    let unit_id = promotion.configuration.unit.id.clone();
    let (candidate, destination) = (&mut p, &mut s);
    let (primary_address, secondary_address) = (&p_address, &s_address);
    let (from_s, from_p, Decision::Build(create)) = progress(
        candidate,
        destination,
        &promotion,
        &header,
        commit,
        Progress::Select,
    )
    .await
    else {
        panic!("expected build");
    };
    drive_until(candidate, |n| {
        n.activation()
            .logs()
            .iter()
            .any(|line| line.contains("role=Primary"))
    })
    .await;
    let info = request(primary_address, "GET", "diagnostics").await;
    assert_eq!(info["access"][1], "ReconfigurationPending", "{info}");
    if matches!(
        rounds,
        [Stop::Confirm] | [Stop::Confirm, Stop::Progress] | [Stop::Refresh]
    ) {
        let state = destination.snapshot(id).committed.unwrap();
        let ic = state.intermediate_configuration.as_ref().unwrap();
        assert_eq!(
            ic.unit.current.configuration + rounds.len() as i64 * 0x1_0000_0001,
            state.body.unit.current.configuration
        );
        assert_eq!(ic.replicas.0[1].current_role, NativeReplicaRole::Secondary);
        assert_eq!(state.body.replica.current_role, NativeReplicaRole::Idle);
        assert_eq!(state.body.replica.state, NativeReplicaState::StandBy);
        assert!(state
            .primary_deactivation
            .unwrap()
            .0
            .older_than(ic.unit.current));
    }
    let Rebuild::Phase3(phase3, earlier) = rebuild(
        candidate,
        destination,
        &from_s,
        &from_p,
        &header,
        create,
        None,
    )
    .await
    else {
        panic!("expected Phase 3");
    };
    let info = request(secondary_address, "GET", "diagnostics").await;
    assert_eq!(info["role"], "IdleSecondary");
    assert_eq!(info["provider"]["open"], "Existing");
    assert_eq!(info["writable"], false);
    if complete {
        let reply = activation::finish(
            candidate,
            destination,
            [&from_s, &from_p],
            &header,
            &promotion,
            &phase3,
            if recovery == Recovery::DelayedPhase2Reply {
                activation::Mode::Delayed(earlier)
            } else {
                activation::Mode::Complete
            },
        )
        .await
        .unwrap();
        assert_eq!(&reply.replicas.0[0].service_endpoint, primary_address);
        activation::replicate(primary_address, secondary_address, commit).await;
    }
    for (node, store, address, db) in [
        (&mut p, p_store, p_address, p_db),
        (&mut s, s_store, s_address, s_db),
    ] {
        let before = node.snapshot(id).committed.unwrap();
        if !complete || before.body.replica.current_role != NativeReplicaRole::Primary {
            response(&address, "POST", "large/10", 503).await;
        }
        node.close(unit_id.clone(), ra::CloseMode::Close).unwrap();
        // The first Close cancels an outstanding RAP catch-up. Retry after
        // the original action drains instead of waiting for the 15s timer.
        let until = Instant::now() + WAIT;
        while !node.snapshot(id).committed.unwrap().down_standby() {
            drive_until(node, Node::execution_quiescent).await;
            if node.snapshot(id).committed.unwrap().phase == ra::Phase::Closing {
                assert!(Instant::now() < until);
                tokio::time::sleep(Duration::from_millis(25)).await;
                node.retry(unit_id.clone()).unwrap();
            }
        }
        retire(node, &store).await;
        let binding = ra::RestartBinding {
            deployment: "local".into(),
            local: before.body.replica.node.clone(),
            fm: node.fm_session(),
        };
        let (store, mut loaded) = binding
            .open_existing(
                &db,
                Default::default(),
                binding.local.instance + 1,
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();
        loaded
            .node_up_ack(
                &binding.fm.source,
                &header,
                &NodeUpAck {
                    activated: false,
                    activation_sequence: 2,
                    ..Default::default()
                },
                0,
            )
            .unwrap();
        let report = loaded.take_report(0).unwrap().unwrap();
        let unit = &report.replicas.0[0];
        assert_eq!(unit.unit, before.body.unit);
        assert_eq!(
            unit.intermediate,
            if complete {
                Epoch::default()
            } else {
                unit.unit.current
            }
        );
        if complete {
            assert_eq!(unit.unit.previous, Epoch::default());
            assert!(unit
                .replicas
                .0
                .iter()
                .all(|r| r.description.previous_role == NativeReplicaRole::None
                    && r.intermediate_role == NativeReplicaRole::None));
            assert_eq!(
                unit.replicas.0[0].description.current_role,
                if before.body.replica.node == promotion.configuration.replicas.0[0].node {
                    NativeReplicaRole::Primary
                } else {
                    NativeReplicaRole::Secondary
                }
            );
        }
        let local = &unit.replicas.0[0];
        assert_eq!(local.description.state, NativeReplicaState::StandBy);
        assert!(!local.description.up);
        assert_eq!(
            local.description.current_role,
            before.body.replica.current_role
        );
        assert_eq!(local.intermediate_role, before.body.replica.previous_role);
        assert!(unit
            .replicas
            .0
            .iter()
            .all(|r| r.description.replication_endpoint.is_empty()
                && r.description.service_endpoint.is_empty()));
        drop(loaded);
        assert!(store.close().await.unwrap().is_clean());
    }
}

#[derive(Debug)]
enum Withheld {
    Progress(Box<GetLsnReply>),
    Opened(Box<CreateReplicaReply>),
    Copied(Box<Deactivate>),
    Confirmed(Box<DeactivateReply>),
    Activate(Box<Activate>),
    Activated(Box<ActivateReply>),
    Pending,
    FmReply,
}

// Submit the peer message, then let the executor commit without pumping
// the next Node dispatch. The RAP reply cannot race the crash boundary.
pub(super) async fn wait_committed(
    node: &mut Node,
    id: ra::EntityId,
    committed: impl Fn(&ra::EntityState) -> bool,
) {
    node.drive().unwrap();
    let until = Instant::now() + WAIT;
    while !committed(&node.snapshot(id).committed.unwrap()) {
        assert!(
            Instant::now() < until,
            "missing commit: {:?}",
            node.snapshot(id).committed
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(node.take_effect_receipts().is_empty());
}

async fn before_dispatch(
    node: &mut Node,
    id: ra::EntityId,
    stage: ra::PairRecoveryStage,
) -> Withheld {
    wait_committed(node, id, |state| state.pair_recovery_stage() == Some(stage)).await;
    Withheld::Pending
}

enum Rebuild {
    Withheld(Withheld),
    Phase3(Box<Deactivate>, Box<DeactivateReply>),
}

async fn rebuild(
    p: &mut Node,
    s: &mut Node,
    from_s: &Ingress,
    from_p: &Ingress,
    header: &GenerationHeader,
    create: Box<CreateReplica>,
    stop: Option<Stop>,
) -> Rebuild {
    let unit = &create.replica.0.unit;
    let id = unit.id.guid.0;
    let candidate = p.snapshot(id).committed.unwrap();
    let standby = s.snapshot(id).committed.unwrap();
    let p_node = &candidate.body.replica.node;
    let s_node = &standby.body.replica.node;
    let mut wrong = (*create).clone();
    if standby.primary_deactivation == candidate.primary_deactivation {
        wrong.deactivation.catchup_lsn += 1;
    } else {
        wrong.deactivation.epoch = unit.current;
    }
    assert!(s.create_replica_from_peer(wrong, p_node, header).is_err());
    let frame = create_replica_message(&create, header).unwrap();
    from_p.peer(s, p_node, &frame, false).unwrap().unwrap();
    if stop == Some(Stop::Opening) {
        return Rebuild::Withheld(before_dispatch(s, id, ra::PairRecoveryStage::OpenIdle).await);
    }
    let mut opened = None;
    let mut confirmation = None;
    let mut confirmed = None;
    let until = Instant::now() + WAIT;
    let mut steps = Vec::new();
    loop {
        for node in [&mut *p, &mut *s] {
            node.drive()
                .unwrap_or_else(|e| panic!("{steps:?}: {e:?}: {:?}", node.activation().logs()));
            for receipt in node.take_command_receipts() {
                receipt.result.unwrap();
            }
        }
        for receipt in s.take_effect_receipts() {
            match receipt.dispatch.effect {
                ra::Effect::RuntimeOpen { body, .. } => {
                    assert_eq!(body.replica.current_role, NativeReplicaRole::Idle);
                    assert_eq!(
                        body.replica.previous_role,
                        standby.body.replica.previous_role
                    );
                    steps.push("open");
                }
                ra::Effect::PeerCreateReplicaReply { target, body } => {
                    assert_eq!(&target, p_node);
                    let state = s.snapshot(id).committed.unwrap();
                    assert_eq!(state.runtime, standby.runtime);
                    assert_eq!(state.usage, standby.usage);
                    assert_eq!(state.primary_deactivation, standby.primary_deactivation);
                    assert_eq!(body.replica, state.body.replica);
                    assert_eq!(body.replica.state, NativeReplicaState::InBuild);
                    assert_eq!(
                        state
                            .intermediate_configuration
                            .as_ref()
                            .map(|ic| ic.unit.current),
                        standby
                            .intermediate_configuration
                            .as_ref()
                            .map(|ic| ic.unit.current)
                    );
                    if stop == Some(Stop::Idle) {
                        assert_eq!(steps, ["open"]);
                        return Rebuild::Withheld(Withheld::Opened(body));
                    }
                    if opened.is_none() {
                        opened = Some(body);
                        from_p.peer(s, p_node, &frame, false).unwrap().unwrap();
                        continue;
                    }
                    assert_eq!(opened.as_ref(), Some(&body));
                    steps.push("opened");
                    let reply = create_replica_reply_message(&body, header).unwrap();
                    from_s.peer(p, s_node, &reply, false).unwrap().unwrap();
                    if stop == Some(Stop::Build) {
                        return Rebuild::Withheld(
                            before_dispatch(p, id, ra::PairRecoveryStage::Build).await,
                        );
                    }
                }
                ra::Effect::PeerDeactivateReply { target, body } => {
                    assert_eq!(&target, p_node);
                    assert_eq!(body.replica.current_role, NativeReplicaRole::None);
                    let state = s.snapshot(id).committed.unwrap();
                    assert_eq!(state.body.replica.current_role, NativeReplicaRole::Idle);
                    assert_eq!(state.primary_deactivation, candidate.primary_deactivation);
                    assert_eq!(
                        state
                            .intermediate_configuration
                            .as_ref()
                            .unwrap()
                            .unit
                            .current,
                        unit.current
                    );
                    if stop == Some(Stop::Confirm) {
                        assert_eq!(steps, ["open", "opened", "build", "confirm"]);
                        return Rebuild::Withheld(Withheld::Confirmed(body));
                    }
                    if confirmed.is_none() {
                        if let Some(ic) = &standby.intermediate_configuration {
                            let mut stale = (*body).clone();
                            stale.unit.current = ic.unit.current;
                            let token =
                                p.deactivate_reply_from_peer(stale, s_node, header).unwrap();
                            activation::ignored(p, token).await;
                        }
                        confirmed = Some(body);
                        from_p
                            .peer(s, p_node, confirmation.as_ref().unwrap(), false)
                            .unwrap()
                            .unwrap();
                        continue;
                    }
                    assert_eq!(confirmed.as_ref(), Some(&body));
                    steps.push("confirmed");
                    let reply = deactivate_reply_message(&body, header).unwrap();
                    from_s.peer(p, s_node, &reply, false).unwrap().unwrap();
                    if stop == Some(Stop::Refresh) {
                        return Rebuild::Withheld(
                            before_dispatch(p, id, ra::PairRecoveryStage::Refresh).await,
                        );
                    }
                }
                _ => {}
            }
        }
        for receipt in p.take_effect_receipts() {
            match receipt.dispatch.effect {
                ra::Effect::BuildIdle { replica, .. } => {
                    assert_eq!(replica.instance, standby.body.replica.instance);
                    assert!(!replica.replication_endpoint.is_empty());
                    steps.push("build");
                }
                ra::Effect::PeerDeactivate { target, body } => {
                    assert_eq!(&target, s_node);
                    let state = p.snapshot(id).committed.unwrap();
                    assert!(!body.force);
                    if body.deactivation.epoch == unit.current {
                        assert_eq!(
                            steps,
                            ["open", "opened", "build", "confirm", "confirmed", "refresh"]
                        );
                        assert_eq!(
                            body.deactivation.catchup_lsn,
                            candidate.body.replica.last_lsn
                        );
                        assert_eq!(
                            state.unconfirmed_peer_history.as_ref(),
                            Some(&create.deactivation)
                        );
                        assert_eq!(state.body.replica.state, NativeReplicaState::Ready);
                        assert!(state.intermediate_configuration.is_some());
                        return Rebuild::Phase3(body, confirmed.unwrap());
                    }
                    assert_eq!(create.deactivation, body.deactivation);
                    assert_eq!(
                        state.persisted_membership().unwrap().replicas.0[1].state,
                        NativeReplicaState::InBuild
                    );
                    assert_eq!(
                        body.configuration.replicas.0[1].state,
                        NativeReplicaState::Ready
                    );
                    if stop == Some(Stop::Copy) {
                        assert_eq!(steps, ["open", "opened", "build"]);
                        return Rebuild::Withheld(Withheld::Copied(body));
                    }
                    steps.push("confirm");
                    if standby.primary_deactivation != candidate.primary_deactivation {
                        let mut wrong = (*body).clone();
                        wrong.deactivation.catchup_lsn += 1;
                        let token = s
                            .deactivate_replica_from_peer(wrong, p_node, header)
                            .unwrap();
                        activation::ignored(s, token).await;
                        assert_eq!(
                            s.snapshot(id).committed.unwrap().primary_deactivation,
                            standby.primary_deactivation
                        );
                    }
                    let frame = deactivate_message(&body, header).unwrap();
                    from_p.peer(s, p_node, &frame, false).unwrap().unwrap();
                    confirmation = Some(frame);
                }
                ra::Effect::UpdateConfiguration { flags, body, .. } => {
                    assert_eq!(flags, NativeProxyFlags::NONE);
                    assert_eq!(body.replicas.0[1].state, NativeReplicaState::Ready);
                    steps.push("refresh");
                }
                ra::Effect::PeerActivate { .. } | ra::Effect::DoReconfigurationReply(_) => {
                    panic!("premature completion")
                }
                _ => {}
            }
        }
        assert!(
            Instant::now() < until,
            "stalled {steps:?}: {:?} {:?} {:?} {:?}",
            p.snapshot(id).committed.unwrap().pair_recovery_stage(),
            s.snapshot(id).committed.unwrap().pair_recovery_stage(),
            p.activation().logs(),
            s.activation().logs()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[derive(PartialEq)]
enum Progress {
    Interrupt,
    Redirect,
    PreviousPrimary,
    Select,
}

enum Decision {
    Interrupted(Box<GetLsnReply>),
    Redirect(Box<GetLsnReply>),
    Build(Box<CreateReplica>),
}

async fn progress(
    p: &mut Node,
    s: &mut Node,
    request: &DoReconfiguration,
    header: &GenerationHeader,
    commit: i64,
    mode: Progress,
) -> (Ingress, Ingress, Decision) {
    let redirect = matches!(mode, Progress::Redirect | Progress::PreviousPrimary);
    let config = &request.configuration;
    let id = config.unit.id.guid.0;
    let placement = |r: &Replica| Placement {
        node: r.node.clone(),
        replica: r.id,
        incarnation: r.instance,
    };
    let [a, b] = config.replicas.0.as_slice() else {
        unreachable!()
    };
    let fm = p.fm_session().source;
    let ingress = |local, remote, primary| {
        Ingress::new(
            pair::PROFILE,
            primary,
            config.unit.id.clone(),
            fm.clone(),
            placement(local),
            vec![placement(remote)],
        )
        .unwrap()
    };
    let from_s = ingress(a, b, true);
    let from_p = ingress(b, a, false);
    let (p_node, s_node) = (a.node.clone(), b.node.clone());
    let unit = config.unit.clone();
    let mut stale = request.clone();
    stale.configuration.replicas.0[1].instance -= 1;
    assert!(p.reconfigure_from_fm(stale, &fm, header).is_err());
    let message = do_reconfiguration_message(request, header).unwrap();
    from_s.fm(p, &message, false).unwrap();
    let until = Instant::now() + WAIT;
    let mut steps = vec![];
    let mut change = None;
    let mut query = None;
    let mut answer: Option<Box<GetLsnReply>> = None;
    loop {
        for node in [&mut *p, &mut *s] {
            node.drive()
                .unwrap_or_else(|e| panic!("{e:?}: {:?}", node.activation().logs()));
            for receipt in node.take_command_receipts() {
                receipt.result.unwrap();
            }
        }
        for receipt in p.take_effect_receipts() {
            match receipt.dispatch.effect {
                ra::Effect::QueryReplicaStatus { body, .. } => {
                    assert_eq!(body.unit, unit);
                    assert_eq!(body.replica.state, NativeReplicaState::StandBy);
                    assert_eq!((body.replica.first_lsn, body.replica.last_lsn), (-1, -1));
                    assert!(!body.replica.replication_endpoint.is_empty());
                    steps.push("status");
                }
                ra::Effect::PeerGetLsn { target, body } => {
                    assert_eq!(target, s_node);
                    assert_eq!(body.unit, unit);
                    let mut wrong = (*body).clone();
                    wrong.replica.instance -= 1;
                    assert!(s.get_lsn_from_peer(wrong, &p_node, header).is_err());
                    let mut skipped = (*body).clone();
                    skipped.unit.current.configuration += 0x1_0000_0001;
                    assert!(s.get_lsn_from_peer(skipped, &p_node, header).is_err());
                    if mode == Progress::PreviousPrimary {
                        let mut stale = (*body).clone();
                        stale.unit.current.configuration -= 0x1_0000_0001;
                        assert!(s.get_lsn_from_peer(stale, &p_node, header).is_err());
                    }
                    // The peer cannot reverse the query before this candidate
                    // has committed a redirect, even at the exact next epoch.
                    let mut reverse = (*body).clone();
                    reverse.unit.current.configuration += 0x1_0000_0001;
                    reverse.replica.node = p_node.clone();
                    reverse.replica.id = a.id;
                    reverse.replica.instance = a.instance;
                    assert!(p.get_lsn_from_peer(reverse, &s_node, header).is_err());
                    let frame = get_lsn_message(&body, header).unwrap();
                    from_p.peer(s, &p_node, &frame, false).unwrap().unwrap();
                    query = Some(frame);
                    steps.push("query");
                }
                ra::Effect::UpdateConfiguration {
                    body, local, flags, ..
                } => {
                    assert!(!redirect);
                    assert_eq!(flags, NativeProxyFlags::CATCH_UP);
                    assert!(local.last_lsn >= commit);
                    assert!(body
                        .replicas
                        .0
                        .iter()
                        .all(|r| r.state == NativeReplicaState::InBuild));
                    steps.push("catchup");
                }
                ra::Effect::PeerCreateReplica { target, body } => {
                    assert_eq!(
                        steps,
                        ["status", "query", "peer-status", "progress", "catchup"]
                    );
                    assert_eq!(target, s_node);
                    assert_eq!(body.replica.0.unit, unit);
                    assert_eq!(
                        body.replica.0.replica.current_role,
                        NativeReplicaRole::Secondary
                    );
                    let state = p.snapshot(id).committed.unwrap();
                    assert_eq!(
                        Some((body.deactivation.epoch, body.deactivation.catchup_lsn)),
                        state.primary_deactivation
                    );
                    assert!(state.intermediate_configuration.is_none());
                    assert!(state.body.replica.service_endpoint.is_empty());
                    return (from_s, from_p, Decision::Build(body));
                }
                ra::Effect::ChangeConfiguration(body) => {
                    assert!(redirect);
                    assert_eq!(steps, ["status", "query", "peer-status", "progress"]);
                    assert_eq!(body.unit, unit);
                    let [local, peer] = body.replicas.0.as_slice() else {
                        unreachable!()
                    };
                    assert_eq!((local.first_lsn, local.last_lsn), (-1, -1));
                    assert_eq!(local.node, p_node);
                    assert_eq!(local.current_role, NativeReplicaRole::Primary);
                    if mode == Progress::PreviousPrimary {
                        let real = &answer.as_ref().unwrap().replica.replica;
                        assert_eq!(peer.current_role, NativeReplicaRole::None);
                        assert_eq!(
                            (peer.first_lsn, peer.last_lsn),
                            (real.first_lsn, real.last_lsn)
                        );
                    } else {
                        assert_eq!(peer.current_role, NativeReplicaRole::Secondary);
                        assert_eq!(peer.last_lsn, commit + 1000);
                    }
                    assert_eq!(peer.node, s_node);
                    assert!(body
                        .replicas
                        .0
                        .iter()
                        .all(|r| r.previous_role == NativeReplicaRole::None));
                    if let Some(original) = change {
                        assert_eq!(original, body);
                        return (from_s, from_p, Decision::Redirect(answer.unwrap()));
                    }
                    change = Some(body);
                    // A previously delayed progress reply cannot revive Phase 1.
                    let late = get_lsn_reply_message(answer.as_deref().unwrap(), header).unwrap();
                    from_s.peer(p, &s_node, &late, false).unwrap().unwrap();
                    from_s.fm(p, &message, false).unwrap();
                }
                ra::Effect::DoReconfigurationReply(_) | ra::Effect::BuildIdle { .. } => {
                    panic!("unexpected pair decision")
                }
                _ => {}
            }
        }
        for receipt in s.take_effect_receipts() {
            match receipt.dispatch.effect {
                ra::Effect::QueryReplicaStatus { body, .. } => {
                    assert_eq!(body.unit, unit);
                    assert_eq!(body.replica.state, NativeReplicaState::StandBy);
                    steps.push("peer-status");
                }
                ra::Effect::PeerGetLsnReply { target, mut body } => {
                    assert_eq!(target, p_node);
                    assert_eq!(body.replica.unit, unit);
                    assert!(body.replica.replica.last_lsn >= commit);
                    let candidate = p.snapshot(id).committed.unwrap();
                    let (epoch, catchup_lsn) = candidate.primary_deactivation.unwrap();
                    let older = body.deactivation.epoch.older_than(epoch);
                    assert_eq!(older, candidate.unconfirmed_peer_history.is_some());
                    if mode == Progress::Interrupt {
                        assert_eq!(steps, ["status", "query", "peer-status"]);
                        return (from_s, from_p, Decision::Interrupted(body));
                    }
                    if answer.is_none() {
                        let mut stale = (*body).clone();
                        stale.replica.unit.current.configuration -= 0x1_0000_0001;
                        let token = p.get_lsn_reply_from_peer(stale, &s_node, header).unwrap();
                        activation::ignored(p, token).await;
                        let mut wrong = (*body).clone();
                        if mode == Progress::PreviousPrimary {
                            assert!(!older);
                            // No higher tail means no authority for this PC-only redirect.
                            wrong.replica.replica.first_lsn = 0;
                            wrong.replica.replica.last_lsn = catchup_lsn;
                        } else if older {
                            wrong.deactivation = ReplicaDeactivationInfo { epoch, catchup_lsn };
                        } else if wrong.replica.replica.current_role == NativeReplicaRole::Idle {
                            // The proposed S/S vector is not the S/I StandBy's status.
                            wrong.replica.replica.current_role = NativeReplicaRole::Secondary;
                        } else {
                            wrong.deactivation.catchup_lsn += 1;
                        }
                        let token = p.get_lsn_reply_from_peer(wrong, &s_node, header).unwrap();
                        loop {
                            p.drive().unwrap();
                            assert!(p.take_effect_receipts().is_empty());
                            if let Some(receipt) = p.take_command_receipts().pop() {
                                assert_eq!(receipt.id, token);
                                assert!(matches!(receipt.result, Err(ra::Failure::Admission(_))));
                                break;
                            }
                            assert!(Instant::now() < until);
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                        // A lost answer replays the frozen result, not another RAP query.
                        answer = Some(body);
                        from_p
                            .peer(s, &p_node, query.as_ref().unwrap(), false)
                            .unwrap()
                            .unwrap();
                        continue;
                    }
                    assert_eq!(answer.as_ref(), Some(&body));
                    if mode == Progress::Redirect || older {
                        // The same higher wire tail wins only on shared history.
                        body.replica.replica.last_lsn = commit + 1000;
                    }
                    let frame = get_lsn_reply_message(&body, header).unwrap();
                    from_s.peer(p, &s_node, &frame, false).unwrap().unwrap();
                    steps.push("progress");
                }
                _ => {}
            }
        }
        assert!(
            Instant::now() < until,
            "{steps:?}: {:?} {:?}",
            p.activation().logs(),
            s.activation().logs()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}
