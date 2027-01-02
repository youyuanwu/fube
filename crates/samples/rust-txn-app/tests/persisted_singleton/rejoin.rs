use super::*;
use fube_local_host::process::OwnedApp;
use fube_node::local::{Error, PersistedNodeWatch, PersistedStartup};
use fubst::serde::{from_slice, to_vec};
use std::path::Path;

#[path = "failover.rs"]
mod failover;
#[path = "interrupted_rejoin.rs"]
mod interrupted;

const CHILD: &str = "FUBE_SECONDARY_CHILD";

fn log_catalog(root: &Path, id: ra::EntityId, replica: i64) -> (fube_log::OverlayLog, String) {
    let partition = Uuid::from_bytes_le(id);
    let work = root.join("data");
    let log = fube_log::OverlayLog::resume(
        &work.join(format!("{partition}_{replica}.stlog")),
        partition,
    )
    .unwrap();
    (log, format!("Log_{partition}_{replica}"))
}

fn current_log(root: &Path, id: ra::EntityId, replica: i64) -> Uuid {
    let (log, alias) = log_catalog(root, id, replica);
    log.resolve_alias(&alias).unwrap().unwrap()
}

fn sole_stream(root: &Path) -> Uuid {
    let mut logs = fs::read_dir(root.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "SFLog"));
    let path = logs.next().expect("missing dedicated stream");
    assert!(logs.next().is_none(), "unexpected replacement stream");
    Uuid::parse_str(path.file_stem().unwrap().to_str().unwrap()).unwrap()
}

fn binding() -> ra::RestartBinding {
    ra::RestartBinding {
        local: pair::idle().node,
        ..singleton_binding()
    }
}

fn options(root: &Path) -> Options {
    let mut options = singleton_options(root);
    options.profile = Profile::PersistedStatefulPair;
    options.service_package_version_instance = Some(1);
    let context = options.node.as_mut().unwrap();
    context.id = "05".repeat(16);
    context.name = "node2".into();
    context.instance = binding().local.instance;
    options
}

fn publish(root: &Path, name: &str, data: Vec<u8>) {
    let temporary = root.join(format!("{name}.tmp"));
    fs::write(&temporary, data).unwrap();
    fs::rename(temporary, root.join(name)).unwrap();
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

async fn secondary(
    root: &Path,
    control: &Path,
    mut primary: Option<&mut OwnedApp>,
) -> (Node, Arc<Store>) {
    let binding = binding();
    let store = binding
        .create_new(root.join("ra.sqlite"), Default::default())
        .await
        .unwrap();
    let store = Arc::new(store);
    let mut node = Node::new(
        Activation::new(options(root)).unwrap(),
        store.clone(),
        binding.initial_admission(),
        Default::default(),
    )
    .unwrap();
    let source = singleton_binding().local;
    node.bind_peer(source.clone()).unwrap();
    node.start(&root.join("pkg"), "fabric:/Local", &[]).unwrap();
    drive_until(&mut node, |n| n.package_registration().registered).await;
    let header = GenerationHeader {
        number: binding.fm.generation,
        for_fm_replica: false,
    };
    let until = Instant::now() + WAIT * 2;
    let mut created = false;
    let mut activated = false;
    loop {
        if let Some(child) = primary.as_deref_mut() {
            assert!(child.check_alive().is_ok(), "{:?}", child.logs());
        }
        if !created && control.join("create").exists() {
            let request = from_slice(&fs::read(control.join("create")).unwrap()).unwrap();
            node.create_replica_from_peer(request, &source, &header)
                .unwrap();
            created = true;
        }
        if !activated && control.join("activate").exists() {
            let request = from_slice(&fs::read(control.join("activate")).unwrap()).unwrap();
            node.activate_replica_from_peer(request, &source, &header)
                .unwrap();
            activated = true;
        }
        for effect in drive(&mut node) {
            match effect {
                ra::Effect::PeerCreateReplicaReply { body, .. } => {
                    publish(control, "created", to_vec(&body).unwrap())
                }
                ra::Effect::PeerActivateReply { body, .. } => {
                    let logs = node.activation().logs();
                    let diagnostics = logs
                        .iter()
                        .find_map(|s| s.strip_prefix("LOCAL_TXN_IDLE "))
                        .unwrap();
                    publish(
                        root,
                        "host",
                        serde_json::to_vec(&(node.persisted_node_report().unwrap(), diagnostics))
                            .unwrap(),
                    );
                    publish(control, "activated", to_vec(&body).unwrap());
                    return (node, store);
                }
                _ => {}
            }
        }
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test]
async fn secondary_process_rejoins_the_surviving_primary() {
    if let Some(root) = std::env::var_os(CHILD) {
        let root = PathBuf::from(root);
        let (mut node, _store) = secondary(&root, &root, None).await;
        return drive_until(&mut node, |_| false).await;
    }
    singleton(Scenario::Rejoin(None)).await;
}

fn add(body: &AddInstance, placement: &Placement, role: NativeReplicaRole) -> AddReplica {
    AddReplica {
        replica: Replica {
            node: placement.node.clone(),
            id: placement.replica,
            instance: placement.incarnation,
            version: body.service.version.clone(),
            current_role: role,
            state: NativeReplicaState::InBuild,
            ..Default::default()
        },
        ..body.clone()
    }
}

fn admission_intent(source: &AddInstance, ready: AddReplicaReply) -> DoReconfiguration {
    let mut intent = DoReconfiguration::default();
    let config = &mut intent.configuration;
    config.service = source.service.clone();
    config.unit = ready.unit;
    config.unit.previous = config.unit.current;
    config.unit.current.configuration += 1;
    let mut p = source.replica.clone();
    p.previous_role = NativeReplicaRole::Primary;
    let mut s = ready.replica;
    s.previous_role = NativeReplicaRole::Idle;
    s.current_role = NativeReplicaRole::Secondary;
    config.replicas.0 = vec![p, s];
    for member in &mut config.replicas.0 {
        member.first_lsn = -1;
        member.last_lsn = -1;
        member.service_endpoint.clear();
        member.replication_endpoint.clear();
    }
    intent
}

async fn admit(
    primary: &mut Node,
    mut child: Option<&mut OwnedApp>,
    root: &Path,
    id: ra::EntityId,
    header: &GenerationHeader,
) {
    let fm = primary.fm_session().source;
    let old = pair::idle();
    let source = primary.snapshot(id).committed.unwrap();
    primary
        .add_replica_from_fm(
            add(&source.body, &old, NativeReplicaRole::Idle),
            &fm,
            header,
        )
        .unwrap();
    let until = Instant::now() + WAIT;
    let mut created = false;
    let mut activated = false;
    loop {
        if let Some(child) = child.as_deref_mut() {
            assert!(child.check_alive().is_ok(), "{:?}", child.logs());
        }
        assert!(Instant::now() < until);
        if !created && root.join("created").exists() {
            let reply = from_slice(&fs::read(root.join("created")).unwrap()).unwrap();
            primary
                .create_replica_reply_from_peer(reply, &old.node, header)
                .unwrap();
            created = true;
        }
        if !activated && root.join("activated").exists() {
            let reply = from_slice(&fs::read(root.join("activated")).unwrap()).unwrap();
            primary
                .activate_reply_from_peer(reply, &old.node, header)
                .unwrap();
            activated = true;
        }
        for effect in drive(primary) {
            match effect {
                ra::Effect::PeerCreateReplica { body, .. } => {
                    publish(root, "create", to_vec(&body).unwrap())
                }
                ra::Effect::AddReplicaReply(ready) => {
                    assert_eq!(ready.error, 0);
                    let intent = admission_intent(&source.body, ready);
                    primary.reconfigure_from_fm(intent, &fm, header).unwrap();
                }
                ra::Effect::PeerActivate { body, .. } => {
                    publish(root, "activate", to_vec(&body).unwrap())
                }
                ra::Effect::DoReconfigurationReply(reply) => {
                    assert_eq!(reply.error, 0);
                    return;
                }
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn retry_unlaunched(
    mut startup: PersistedStartup,
    store: Store,
    fm: &NodeInstance,
    header: &GenerationHeader,
) -> (PersistedStartup, Store, GenerationHeader) {
    let previous = startup.local_node().instance;
    let ack = NodeUpAck {
        activated: true,
        activation_sequence: 1,
        ..Default::default()
    };
    startup.accept_node_up_ack(fm, header, &ack).unwrap();
    let mut next = header.clone();
    next.number.generation += 1;
    drop(store);
    let session = ra::FmSession {
        source: fm.clone(),
        generation: next.number.clone(),
    };
    let (mut startup, store) = startup
        .restart_before_launch(session, 1, Default::default())
        .await
        .unwrap();
    assert_eq!(startup.local_node().instance, previous + 1);
    assert!(startup.accept_node_up_ack(fm, header, &ack).is_err());
    assert!(startup.commit_reopen().await.is_err());
    (startup, store, next)
}

fn launch(root: &Path, replacement: bool) -> OwnedApp {
    launch_test(
        root,
        if replacement {
            "crash::rejoin::interrupted::secondary_lost_again_at_build"
        } else {
            "crash::rejoin::secondary_process_rejoins_the_surviving_primary"
        },
    )
}

fn launch_test(root: &Path, test: &str) -> OwnedApp {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, root);
    let mut child = None;
    OwnedApp::start(&mut child, command).unwrap();
    child.unwrap()
}

async fn fenced(
    root: &Path,
    child: &mut OwnedApp,
    watch: &mut PersistedNodeWatch,
    down: &ra::RestartBinding,
) -> (PersistedStartup, Store) {
    try_fenced(root, child, watch, down).await.unwrap()
}

async fn try_fenced(
    root: &Path,
    child: &mut OwnedApp,
    watch: &mut PersistedNodeWatch,
    down: &ra::RestartBinding,
) -> Result<(PersistedStartup, Store), Error> {
    child.cleanup().unwrap();
    let until = Instant::now() + WAIT;
    loop {
        match watch
            .prepare_after_node_down(
                child.status(),
                down,
                &root.join("ra.sqlite"),
                22,
                Default::default(),
                Default::default(),
            )
            .await
        {
            Err(Error::Activation(fube_hosting::local::LocalError::Busy))
                if Instant::now() < until =>
            {
                tokio::time::sleep(Duration::from_millis(2)).await
            }
            result => return result,
        }
    }
}

pub(crate) async fn run(
    primary: &mut Node,
    id: ra::EntityId,
    header: &GenerationHeader,
    cut: Option<Stop>,
    primary_work: &Path,
) {
    let mid_copy = matches!(cut, Some(Stop::MidPartialCopy | Stop::MidFullCopy));
    let fixture = if mid_copy {
        Fixture::with_arguments(2, "--local-restart --retain-prefix")
    } else {
        Fixture::new(2)
    };
    let root = &fixture.0;
    let mut child = launch(root, cut.is_some());
    admit(primary, Some(&mut child), root, id, header).await;
    let (report, diagnostics): (fube_node::local::PersistedNodeReport, String) =
        serde_json::from_slice(&fs::read(root.join("host")).unwrap()).unwrap();
    let original = primary.snapshot(id).committed.unwrap();
    let address = &original.body.replica.service_endpoint;
    let commit = request(address, "POST", "large/9").await["commit"]
        .as_i64()
        .unwrap();
    let until = Instant::now() + WAIT;
    while request(&diagnostics, "GET", "diagnostics").await["provider"]["rows"]["9"] != commit {
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let full = cut == Some(Stop::MidFullCopy);
    let versions = if mid_copy {
        let partition = Uuid::from_bytes_le(id);
        let registry = primary_work.join(format!(
            "{}_{}/StateManager.cpt",
            partition.simple(),
            original.body.replica.id
        ));
        Some(
            interrupted::write_suffix(
                root,
                address,
                &diagnostics,
                full.then_some(registry.as_path()),
            )
            .await,
        )
    } else {
        None
    };
    let mut down = binding();
    let (mut watch, withheld) = if let Some(cut) = cut {
        interrupted::interrupt(primary, root, &mut child, &mut down, cut, commit).await
    } else {
        let watch =
            PersistedNodeWatch::observe(options(root), child.status(), down.clone(), report)
                .unwrap();
        (watch, None)
    };
    let (startup, store) = fenced(root, &mut child, &mut watch, &down).await;
    if cut == Some(Stop::Refresh) {
        interrupted::drain_refresh(primary, id, &down.local).await;
    }
    if cut == Some(Stop::Secondary) {
        fs::remove_file(root.join("data/hold-activation")).unwrap();
    }
    let original_log = if cut.is_some() {
        Uuid::from_slice(&fs::read(root.join("original-stream")).unwrap()).unwrap()
    } else {
        sole_stream(root)
    };
    let abandoned_copy = if let Some(versions) = &versions {
        fs::remove_file(root.join("data/hold-copy-apply")).unwrap();
        let suffix = [versions[&12], versions[&13]];
        interrupted::check_interrupted_copy(root, id, original_log, commit, suffix, full)
    } else {
        assert_eq!(sole_stream(root), original_log);
        None
    };
    let fm = primary.fm_session().source;
    let header = GenerationHeader {
        number: down.fm.generation,
        for_fm_replica: false,
    };
    let (mut startup, store, mut header) = retry_unlaunched(startup, store, &fm, &header).await;
    startup
        .accept_node_up_ack(
            &fm,
            &header,
            &NodeUpAck {
                activated: true,
                activation_sequence: 1,
                ..Default::default()
            },
        )
        .unwrap();
    startup.commit_reopen().await.unwrap();
    let mut secondary = startup.into_node().unwrap();
    secondary
        .start(&root.join("pkg"), "fabric:/Local", &[])
        .unwrap();
    let diagnostics = standby(&mut secondary, id, commit).await;
    if let Some(versions) = &versions {
        let info = request(&diagnostics, "GET", "diagnostics").await;
        let provider = &info["provider"];
        for &key in versions.keys() {
            let marker = key.to_string();
            if key <= 9 || (key == 12 && !full) {
                assert_eq!(provider["replayed"][marker], versions[&key]);
            } else {
                assert!(provider["replayed"][&marker].is_null(), "{info}");
                assert!(provider["rebuilt"][&marker].is_null(), "{info}");
            }
        }
    }
    header.number.generation += 1;
    let p = pair_inventory(primary, id, &header).await;
    let s = upload_pair_inventory(&mut secondary, id, &header).await;
    let old = down.local;
    let survivor = &original.body.replica.node;
    let local = secondary.snapshot(id).committed.unwrap();
    let returning = &local.body.replica.node;
    if matches!(cut, Some(Stop::Copy | Stop::Build)) {
        let mut wrong = p.clone();
        wrong.units.0[0].replicas.0[1].description.state = NativeReplicaState::Ready;
        assert!(secondary
            .bind_persisted_rejoin(&old, survivor, &wrong)
            .is_err());
    }
    if cut.is_some() {
        let mut wrong = p.clone();
        wrong.units.0[0].replicas.0[1]
            .description
            .replication_endpoint
            .clear();
        assert!(secondary
            .bind_persisted_rejoin(&old, survivor, &wrong)
            .is_err());
        assert!(secondary
            .bind_persisted_recovery_peer(survivor, &p)
            .is_err());
    }
    let mut wrong = p.clone();
    wrong.units.0[0].replicas.0[0].description.instance += 1;
    assert!(secondary
        .bind_persisted_rejoin(&old, survivor, &wrong)
        .is_err());
    let mut wrong = s.clone();
    wrong.units.0[0].replicas.0[1].description.instance += 1;
    assert!(primary
        .bind_persisted_rejoin(&old, returning, &wrong)
        .is_err());
    assert!(primary
        .bind_persisted_rejoin(returning, returning, &s)
        .is_err());
    secondary.bind_persisted_rejoin(&old, survivor, &p).unwrap();
    primary.bind_persisted_rejoin(&old, returning, &s).unwrap();
    let placement = Placement {
        node: returning.clone(),
        replica: local.body.replica.id,
        incarnation: local.body.replica.instance,
    };
    let intent = add(&original.body, &placement, NativeReplicaRole::Secondary);
    let mut stale = intent.clone();
    stale.replica.instance -= 1;
    assert!(primary.add_replica_from_fm(stale, &fm, &header).is_err());
    let pending = request(address, "POST", "large/11");
    tokio::pin!(pending);
    let ready_predecessor = cut.is_none() || cut == Some(Stop::Refresh);
    if ready_predecessor {
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut pending)
                .await
                .is_err()
        );
    } else {
        assert_eq!(
            response(address, "POST", "large/11", 503).await["outcome"],
            "not-writable"
        );
    }
    rebuild(
        primary,
        &mut secondary,
        &intent,
        &header,
        withheld,
        ready_predecessor.then_some(&mut pending),
    )
    .await;
    let version = pending.await["commit"].as_i64().unwrap();
    assert!(version > commit);
    activation::replicate(address, &diagnostics, commit).await;
    if let Some(versions) = &versions {
        let info = request(&diagnostics, "GET", "diagnostics").await;
        let provider = &info["provider"];
        let primary = request(address, "GET", "service").await;
        assert_eq!(provider["rows"], primary["provider"]["rows"]);
        for (key, &version) in versions {
            assert_eq!(provider["rows"][key.to_string()], version, "{info}");
        }
        if full {
            assert_eq!(provider["rebuilt"]["20"], versions[&20]);
        }
    }
    assert_eq!(
        request(&diagnostics, "GET", "diagnostics").await["provider"]["rows"]["11"],
        version
    );
    let logs = secondary.activation().logs();
    assert_eq!(
        logs.iter()
            .filter(|line| line.starts_with("ROLE node=") && line.contains(" role=ActiveSecondary "))
            .count(),
        1,
        "{logs:?}"
    );
    secondary
        .close(original.body.unit.id.clone(), ra::CloseMode::Close)
        .unwrap();
    drive_until(&mut secondary, |n| {
        n.snapshot(id).committed.is_some_and(|s| s.down_standby())
    })
    .await;
    retire(&mut secondary, &store).await;
    let replica = pair::idle().replica;
    let (catalog, alias) = log_catalog(root, id, replica);
    let current = catalog.resolve_alias(&alias).unwrap().unwrap();
    if let Some(abandoned) = abandoned_copy {
        assert_ne!(current, abandoned);
        assert_ne!(current, original_log);
        assert!(!catalog.stream_ids().unwrap().contains(&abandoned));
        assert_eq!(
            catalog.resolve_alias(&format!("{alias}_Backup")).unwrap(),
            Some(original_log)
        );
        assert_eq!(
            catalog.resolve_alias(&format!("{alias}_Copy")).unwrap(),
            None
        );
    } else {
        assert_eq!(current, original_log, "unexpected full copy");
    }
    drop(catalog);
    if let Some(versions) = versions {
        let log = failover::dedicated(root, id, replica, current);
        failover::verify_copy(log, current, commit, versions[&13], version, false);
    }
}

async fn rebuild(
    p: &mut Node,
    s: &mut Node,
    intent: &AddReplica,
    header: &GenerationHeader,
    mut withheld: Option<ActivateReply>,
    mut pending: Option<&mut (impl std::future::Future<Output = Value> + Unpin)>,
) {
    let id = intent.unit.id.guid.0;
    let fm = p.fm_session().source;
    let before = p.snapshot(id).committed.unwrap();
    let primary = &before.body.replica.node;
    let secondary = &intent.replica.node;
    let placement = |r: &Replica| Placement {
        node: r.node.clone(),
        replica: r.id,
        incarnation: r.instance,
    };
    let from_fm = Ingress::new(
        pair::PROFILE,
        true,
        intent.unit.id.clone(),
        fm,
        placement(&before.body.replica),
        vec![placement(&intent.replica)],
    )
    .unwrap();
    let message = add_replica_message(intent, header).unwrap();
    from_fm.fm(p, &message, false).unwrap();
    let until = Instant::now() + WAIT;
    let mut retry = Instant::now() + Duration::from_millis(100);
    let mut dropped = None;
    let mut completed = None;
    let interrupted =
        before.persisted_membership().unwrap().replicas.0[1].state == NativeReplicaState::InBuild;
    let mut removed = false;
    let mut activation = None;
    let mut opens = 0;
    loop {
        for effect in drive(p) {
            match effect {
                ra::Effect::RemoveIdle { replica, .. } => {
                    assert!(interrupted);
                    assert_eq!(
                        replica.node,
                        before.persisted_membership().unwrap().replicas.0[1].node
                    );
                    assert_eq!(replica.instance + 1, intent.replica.instance);
                    removed = true;
                }
                ra::Effect::PeerCreateReplica { body, .. } => {
                    assert_eq!(removed, interrupted);
                    let mut stale = (*body).clone();
                    stale.deactivation.catchup_lsn += 1;
                    assert!(s.create_replica_from_peer(stale, primary, header).is_err());
                    s.create_replica_from_peer(*body, primary, header).unwrap();
                }
                ra::Effect::PeerActivate { body, .. } => {
                    assert_eq!(body.configuration.unit, intent.unit);
                    assert_eq!(
                        p.snapshot(id)
                            .committed
                            .unwrap()
                            .persisted_membership()
                            .unwrap()
                            .replicas
                            .0[1]
                            .state,
                        NativeReplicaState::InBuild
                    );
                    let mut stale = (*body).clone();
                    stale.configuration.replicas.0[1].instance -= 1;
                    assert!(s
                        .activate_replica_from_peer(stale, primary, header)
                        .is_err());
                    if let Some(expected) = &activation {
                        assert_eq!(expected, &body.configuration);
                    } else {
                        activation = Some(body.configuration.clone());
                        if interrupted {
                            // An Add retry racing Build completion can resend Activate
                            // before the first RAP update completes.
                            s.activate_replica_from_peer((*body).clone(), primary, header)
                                .unwrap();
                        }
                    }
                    s.activate_replica_from_peer(*body, primary, header)
                        .unwrap();
                }
                ra::Effect::AddReplicaReply(reply) => {
                    assert!(dropped.is_some());
                    assert_eq!(reply.error, 0);
                    assert_eq!(reply.unit, intent.unit);
                    assert_eq!(
                        reply.replica,
                        s.snapshot(id).committed.unwrap().body.replica
                    );
                    completed = Some(reply);
                }
                _ => {}
            }
        }
        for effect in drive(s) {
            match effect {
                ra::Effect::RuntimeOpen { .. } => opens += 1,
                ra::Effect::UpdateConfiguration { body, flags, .. } => {
                    assert!(dropped.is_none(), "completed activation restarted RAP work");
                    assert_eq!(flags, NativeProxyFlags::NONE);
                    assert_eq!(activation.as_ref(), Some(body.as_ref()));
                }
                ra::Effect::PeerCreateReplicaReply { body, .. } => {
                    assert!(p
                        .create_replica_reply_from_peer((*body).clone(), &pair::idle().node, header)
                        .is_err());
                    p.create_replica_reply_from_peer(*body, secondary, header)
                        .unwrap();
                }
                ra::Effect::PeerActivateReply { body, .. } => {
                    if dropped.is_none() {
                        if let Some(old) = withheld.take() {
                            interrupted::reject_late_activation(p, header, old, &body).await;
                        }
                        // Even the new ActiveSecondary cannot vote until the
                        // Primary accepts the reply and refreshes RAP.
                        if let Some(pending) = pending.as_deref_mut() {
                            assert!(tokio::time::timeout(Duration::from_millis(100), pending)
                                .await
                                .is_err());
                        } else {
                            assert_eq!(
                                response(
                                    &before.body.replica.service_endpoint,
                                    "POST",
                                    "large/11",
                                    503
                                )
                                .await["outcome"],
                                "not-writable"
                            );
                        }
                        dropped = Some(body);
                        from_fm.fm(p, &message, false).unwrap();
                        continue;
                    }
                    assert_eq!(dropped.as_ref(), Some(&body));
                    p.activate_reply_from_peer(*body, secondary, header)
                        .unwrap();
                }
                _ => {}
            }
        }
        let state = p.snapshot(id).committed.unwrap();
        if completed.is_some() && state.pair_recovery_stage().is_none() {
            assert_eq!(state.body, before.body);
            assert_eq!(state.primary_deactivation, before.primary_deactivation);
            assert_eq!(opens, 1);
            break;
        }
        if (matches!(
            state.pair_recovery_stage(),
            Some(ra::PairRecoveryStage::Build | ra::PairRecoveryStage::RemoveIdle)
        ) || (removed && completed.is_none() && state.pair_recovery_stage().is_none()))
            && Instant::now() >= retry
        {
            from_fm.fm(p, &message, false).unwrap();
            retry = Instant::now() + Duration::from_millis(100);
        }
        assert!(
            Instant::now() < until,
            "stalled {:?} {:?} {:?} {:?}",
            state.pair_recovery_stage(),
            s.snapshot(id).committed.unwrap().pair_recovery_stage(),
            p.activation().logs(),
            s.activation().logs()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    from_fm.fm(p, &message, false).unwrap();
    loop {
        for effect in drive(p) {
            match effect {
                ra::Effect::AddReplicaReply(reply) => {
                    assert_eq!(Some(reply), completed);
                    return;
                }
                ra::Effect::PeerCreateReplica { .. }
                | ra::Effect::BuildIdle { .. }
                | ra::Effect::PeerActivate { .. }
                | ra::Effect::UpdateConfiguration { .. } => {
                    panic!("completed AddReplica restarted work")
                }
                _ => {}
            }
        }
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}
