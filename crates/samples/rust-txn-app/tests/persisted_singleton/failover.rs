use super::*;
use fube_txn::storage::{
    InformationEvent, PhysicalLogReader, PhysicalLogWriter, RecordData, Recovery,
};

const PRIMARY: &str = "FUBE_PRIMARY_CHILD";
const CONTROL: &str = "FUBE_REJOIN_CONTROL";

#[path = "copy_loss.rs"]
mod copy_loss;

pub(super) fn dedicated(
    root: &Path,
    id: ra::EntityId,
    replica: i64,
    stream: Uuid,
) -> fube_log::RvdWriter {
    let partition = Uuid::from_bytes_le(id);
    let work = root.join("data");
    let log = fube_log::OverlayLog::resume(
        &work.join(format!("{partition}_{replica}.stlog")),
        partition,
    )
    .unwrap();
    let writer = log.open_container(stream).unwrap();
    writer
        .check_dedicated(&work.join(format!("{stream}.SFLog")), stream)
        .unwrap();
    writer
}

pub(super) fn verify_copy(
    log: fube_log::RvdWriter,
    stream: Uuid,
    shared: i64,
    missed: i64,
    live: i64,
    divergent: bool,
) {
    let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!("missing restored log")
    };
    assert!(plan.info().tail_lsn >= live);
    let mut cuts = vec![];
    let mut copies = vec![];
    for record in reader.records().map(Result::unwrap) {
        match record.data {
            RecordData::TruncateTail => cuts.push(record.lsn),
            RecordData::Information(InformationEvent::CopyFinished) if record.lsn > shared => {
                copies.push(record.lsn)
            }
            _ => {}
        }
    }
    assert_eq!(cuts, if divergent { vec![shared] } else { vec![] });
    assert!(
        matches!(copies.as_slice(), [lsn] if (missed..live).contains(lsn)),
        "{copies:?}"
    );
}

fn primary_options(root: &Path) -> Options {
    let mut options = singleton_options(root);
    options.profile = Profile::PersistedStatefulPair;
    options.service_package_version_instance = Some(1);
    options
}

async fn original_primary(root: PathBuf) {
    let binding = singleton_binding();
    let store = binding
        .create_new(root.join("ra.sqlite"), Default::default())
        .await
        .unwrap();
    let mut node = Node::new(
        Activation::new(primary_options(&root)).unwrap(),
        Arc::new(store),
        binding.initial_admission(),
        Default::default(),
    )
    .unwrap();
    node.bind_peer(pair::idle().node).unwrap();
    node.start(&root.join("pkg"), "fabric:/Local", &[]).unwrap();
    drive_until(&mut node, |n| n.package_registration().registered).await;
    let body = primary(&node, Uuid::new_v4(), binding.local);
    let id = body.unit.id.guid.0;
    node.open_stateful_primary(body).unwrap();
    drive_until(&mut node, |n| {
        n.snapshot(id)
            .committed
            .is_some_and(|s| s.phase == ra::Phase::Ready)
    })
    .await;
    let initial = node.snapshot(id).committed.unwrap();
    let endpoint = &initial.body.replica.service_endpoint;
    request(endpoint, "POST", "register").await;
    let commit = request(endpoint, "POST", "large/7").await["commit"]
        .as_i64()
        .unwrap();
    request(endpoint, "POST", "transient").await;
    let diagnostics = standby_address(&mut node, id).await;
    let header = GenerationHeader {
        number: binding.fm.generation,
        for_fm_replica: false,
    };
    let reopened = node.snapshot(id).committed.unwrap();
    promote(
        &mut node,
        &reopened.body,
        &header,
        commit,
        &diagnostics,
        None,
    )
    .await;
    let control = std::env::var_os(CONTROL).map(PathBuf::from);
    let shared = control.as_deref().unwrap_or(&root);
    admit(&mut node, None, shared, id, &header).await;
    publish(
        &root,
        "primary",
        serde_json::to_vec(&node.persisted_node_report().unwrap()).unwrap(),
    );
    drive_until(&mut node, |_| shared.join("secondary-lfum").exists()).await;
    let mut down = super::binding();
    if control.is_some() {
        down.fm.generation.generation += 1;
        let cut = if shared.join("full-copy").exists() {
            Stop::MidFullCopy
        } else {
            Stop::MidPartialCopy
        };
        interrupted::rejoin_source(&mut node, shared, &mut down, cut, None).await;
        assert!(node.persisted_node_report().is_err());
        publish(
            &root,
            "building-primary",
            serde_json::to_vec(&node.building_primary_report().unwrap()).unwrap(),
        );
        tokio::time::sleep(WAIT).await;
        panic!("Primary was not terminated during Build");
    }
    down.fm.generation.generation += 2;
    let cut = if root.join("withhold-activate").exists() {
        Stop::Copy
    } else if root.join("hold-activation").exists() {
        Stop::Secondary
    } else if root.join("withhold-activate-reply").exists() {
        Stop::Activated
    } else {
        Stop::Refresh
    };
    let (_, withheld) = interrupted::rejoin_source(&mut node, &root, &mut down, cut, None).await;
    let state = node.snapshot(id).committed.unwrap();
    let peer = &state.persisted_membership().unwrap().replicas.0[1];
    if matches!(cut, Stop::Copy | Stop::Secondary | Stop::Activated) {
        assert_eq!(
            state.pair_recovery_stage(),
            Some(ra::PairRecoveryStage::Activate)
        );
        assert_eq!(peer.state, NativeReplicaState::InBuild);
        if cut == Stop::Activated {
            let mut expected = peer.clone();
            expected.state = NativeReplicaState::Ready;
            assert_eq!(withheld.unwrap().replica, expected);
        } else {
            assert!(withheld.is_none());
        }
    } else {
        assert_eq!(
            state.pair_recovery_stage(),
            Some(ra::PairRecoveryStage::Refresh)
        );
        assert_eq!(peer.state, NativeReplicaState::Ready);
    }
    publish(
        &root,
        "rejoining-primary",
        serde_json::to_vec(&node.persisted_node_report().unwrap()).unwrap(),
    );
    // Don't deliver the withheld reply or pump the refresh completion.
    tokio::time::sleep(WAIT).await;
    panic!("Primary was not terminated during rejoin");
}

async fn standby_address(node: &mut Node, id: ra::EntityId) -> String {
    drive_until(node, |n| {
        n.snapshot(id).committed.is_some_and(|s| {
            s.phase == ra::Phase::Ready
                && s.body.replica.up
                && s.body.replica.state == NativeReplicaState::StandBy
        }) && n
            .activation()
            .logs()
            .iter()
            .any(|l| l.starts_with("LOCAL_TXN_REOPEN "))
    })
    .await;
    node.activation()
        .logs()
        .iter()
        .find_map(|l| l.strip_prefix("LOCAL_TXN_REOPEN "))
        .unwrap()
        .to_owned()
}

fn loss_intent(state: &ra::EntityState) -> DoReconfiguration {
    let mut intent = DoReconfiguration::default();
    let config = &mut intent.configuration;
    *config = state.persisted_membership().unwrap().clone();
    config.unit.previous = config.unit.current;
    config.unit.current.configuration += 0x1_0000_0001;
    config.replicas.0.swap(0, 1);
    for r in &mut config.replicas.0 {
        r.first_lsn = -1;
        r.last_lsn = -1;
        r.service_endpoint.clear();
        r.replication_endpoint.clear();
        if r.current_role == NativeReplicaRole::Primary {
            r.previous_role = NativeReplicaRole::Primary;
            r.current_role = NativeReplicaRole::None;
            r.up = false;
        } else {
            r.previous_role = NativeReplicaRole::Secondary;
            r.current_role = NativeReplicaRole::Primary;
        }
    }
    intent
}

async fn supersede_activation(
    node: &mut Node,
    intent: &DoReconfiguration,
    header: &GenerationHeader,
    root: &Path,
    before_intent: bool,
) {
    let id = intent.configuration.unit.id.guid.0;
    let before = node.snapshot(id).committed.unwrap();
    assert_eq!(
        before.pair_recovery_stage(),
        Some(ra::PairRecoveryStage::Secondary)
    );
    assert!(node.persisted_node_report().is_err());
    let token = if before_intent {
        fs::remove_file(root.join("data/hold-activation")).unwrap();
        None
    } else {
        let fm = node.fm_session().source;
        Some(
            node.reconfigure_from_fm(intent.clone(), &fm, header)
                .unwrap(),
        )
    };
    let until = Instant::now() + WAIT;
    let mut issued = false;
    loop {
        node.drive().unwrap();
        for command in node.take_command_receipts() {
            let result = command.result.unwrap();
            if Some(command.id) == token {
                assert_eq!(result, ra::Disposition::Applied);
            } else {
                // The old role change cannot answer the new epoch's status query.
                assert_eq!(issued, !before_intent);
                assert_eq!(result, ra::Disposition::IgnoredStale);
                assert!(node.take_effect_receipts().is_empty());
                let state = node.snapshot(id).committed.unwrap();
                if before_intent {
                    assert_eq!(state, before);
                    return;
                }
                assert_eq!(
                    state.reconfiguration.as_ref().unwrap().stage,
                    ra::ConfigurationStage::Status
                );
                assert!(state.pair_recovery_stage().is_none());
                return;
            }
        }
        for receipt in node.take_effect_receipts() {
            let ra::Effect::QueryReplicaStatus { body, .. } = receipt.dispatch.effect else {
                panic!("unexpected effect during activation supersession")
            };
            assert!(!issued);
            assert!(matches!(
                receipt.disposition,
                fube_node::local::LocalDisposition::Written
            ));
            assert_eq!(body.unit, intent.configuration.unit);
            assert_eq!(body.replica.state, NativeReplicaState::Ready);
            issued = true;
            fs::remove_file(root.join("data/hold-activation")).unwrap();
        }
        assert!(Instant::now() < until, "{:?}", node.activation().logs());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn failover(
    node: &mut Node,
    intent: &DoReconfiguration,
    header: &GenerationHeader,
) -> String {
    let fm = node.fm_session().source;
    let id = intent.configuration.unit.id.guid.0;
    let initial_state = node.snapshot(id).committed.unwrap().body.replica.state;
    for change in [
        |c: &mut Configuration| c.replicas.0[1].state = NativeReplicaState::Dropped,
        |c: &mut Configuration| c.replicas.0[1].up = true,
        |c: &mut Configuration| c.unit.current.data_loss += 1,
        |c: &mut Configuration| c.replicas.0[0].last_lsn = 999,
        |c: &mut Configuration| c.replicas.0[0].instance += 1,
    ] {
        let mut wrong = intent.clone();
        change(&mut wrong.configuration);
        assert!(node.reconfigure_from_fm(wrong, &fm, header).is_err());
    }
    let mut result = None;
    for replay in [false, true] {
        node.reconfigure_from_fm(intent.clone(), &fm, header)
            .unwrap();
        let until = Instant::now() + WAIT;
        let mut steps = vec![];
        let reply = 'wait: loop {
            for effect in drive(node) {
                match effect {
                    ra::Effect::QueryReplicaStatus { body, .. } => {
                        assert_eq!(body.replica.state, initial_state);
                        steps.push("status");
                    }
                    ra::Effect::UpdateConfiguration { flags, local, .. }
                        if flags == NativeProxyFlags::CATCH_UP =>
                    {
                        assert_eq!(local.state, initial_state);
                        steps.push("catchup")
                    }
                    ra::Effect::UpdateConfiguration { flags, local, .. }
                        if flags == NativeProxyFlags::END_RECONFIGURATION =>
                    {
                        assert_eq!(local.state, NativeReplicaState::Ready);
                        steps.push("end")
                    }
                    ra::Effect::DoReconfigurationReply(reply) => break 'wait reply,
                    _ => {}
                }
            }
            assert!(
                Instant::now() < until,
                "failover stalled: {steps:?} {:?} {:?}",
                node.snapshot(id).committed.unwrap().reconfiguration,
                node.activation().logs()
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        };
        if replay {
            assert!(steps.is_empty());
            assert_eq!(result.as_ref(), Some(&reply));
        } else {
            assert_eq!(steps, ["status", "catchup", "end"]);
            assert_eq!(reply.error, 0);
            assert_eq!(reply.replicas.0.len(), 1);
            assert_eq!(
                reply.replicas.0[0].node,
                intent.configuration.replicas.0[0].node
            );
            result = Some(reply);
        }
    }
    result.unwrap().replicas.0[0].service_endpoint.clone()
}

#[tokio::test]
async fn fenced_primary_returns_as_idle_after_survivor_promotion() {
    if let Some(root) = std::env::var_os(PRIMARY) {
        return original_primary(root.into()).await;
    }
    run_failover(Loss::Stable).await;
}

#[tokio::test]
async fn former_primary_discards_a_marked_unreplicated_suffix() {
    run_failover(Loss::Divergent).await;
}

#[tokio::test]
async fn rejoined_secondary_survives_primary_loss_during_refresh() {
    run_failover(Loss::Refresh).await;
}

#[tokio::test]
async fn rejoined_secondary_survives_primary_loss_before_activate_reply_acceptance() {
    run_failover(Loss::WithheldActivateReply).await;
}

#[tokio::test]
async fn rejoining_secondary_survives_primary_loss_during_activation_callback() {
    run_failover(Loss::PendingActivation).await;
}

#[tokio::test]
async fn late_activation_after_primary_fencing_waits_for_fm_intent() {
    run_failover(Loss::ActivationBeforeIntent).await;
}

#[tokio::test]
async fn copied_secondary_survives_primary_loss_before_activate_delivery() {
    run_failover(Loss::BeforeActivate).await;
}

#[derive(PartialEq)]
enum Loss {
    Stable,
    Divergent,
    Refresh,
    WithheldActivateReply,
    PendingActivation,
    ActivationBeforeIntent,
    BeforeActivate,
}

fn launch_primary(root: &Path, control: Option<&Path>) -> OwnedApp {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "crash::rejoin::failover::fenced_primary_returns_as_idle_after_survivor_promotion",
            "--nocapture",
        ])
        .env(PRIMARY, root);
    if let Some(control) = control {
        command.env(CONTROL, control);
    }
    let mut child = None;
    OwnedApp::start(&mut child, command).unwrap();
    child.unwrap()
}

async fn run_failover(loss: Loss) {
    let divergent = loss == Loss::Divergent;
    let callback_pending = matches!(loss, Loss::PendingActivation | Loss::ActivationBeforeIntent);
    let in_build =
        matches!(loss, Loss::WithheldActivateReply | Loss::BeforeActivate) || callback_pending;
    let first = Fixture::new(2);
    let second = Fixture::new(2);
    let root = &first.0;
    let mut child = launch_primary(root, None);
    let (mut survivor, mut survivor_store) = secondary(&second.0, root, Some(&mut child)).await;
    let until = Instant::now() + WAIT;
    while !root.join("primary").exists() {
        assert!(
            child.check_alive().is_ok() && Instant::now() < until,
            "{:?}",
            child.logs()
        );
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    let report = serde_json::from_slice(&fs::read(root.join("primary")).unwrap()).unwrap();
    let mut binding = singleton_binding();
    let mut watch = PersistedNodeWatch::observe(
        primary_options(root),
        child.status(),
        binding.clone(),
        report,
    )
    .unwrap();
    let original = watch.ready().clone();
    let id = original.unit.id.guid.0;
    let commit = request(&original.replica.service_endpoint, "POST", "large/9").await["commit"]
        .as_i64()
        .unwrap();
    let logs = survivor.activation().logs();
    let diagnostics = logs
        .iter()
        .find_map(|l| l.strip_prefix("LOCAL_TXN_IDLE "))
        .unwrap();
    while request(diagnostics, "GET", "diagnostics").await["provider"]["rows"]["9"] != commit {
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    let mut stale_watch = None;
    if loss == Loss::Refresh || in_build {
        kill_host(&survivor);
        let (mut replacement, store) =
            replace_member((&mut survivor, &survivor_store, &second), id).await;
        standby(&mut replacement, id, commit).await;
        binding.fm.generation.generation += 2;
        let header = GenerationHeader {
            number: binding.fm.generation.clone(),
            for_fm_replica: false,
        };
        if loss == Loss::BeforeActivate {
            publish(root, "withhold-activate", vec![]);
        } else if loss == Loss::WithheldActivateReply {
            publish(root, "withhold-activate-reply", vec![]);
        } else if callback_pending {
            publish(root, "hold-activation", vec![]);
            fs::write(second.0.join("data/hold-activation"), []).unwrap();
        }
        interrupted::rejoin_destination(&mut replacement, root, id, &header).await;
        let report =
            serde_json::from_slice(&interrupted::read(root, "rejoining-primary").await).unwrap();
        stale_watch = Some(watch);
        watch = PersistedNodeWatch::observe(
            primary_options(root),
            child.status(),
            binding.clone(),
            report,
        )
        .unwrap();
        assert_eq!(watch.ready(), &original);
        survivor = replacement;
        survivor_store = Arc::new(store);
    }
    let mut intent = loss_intent(&survivor.snapshot(id).committed.unwrap());
    if loss == Loss::BeforeActivate {
        let state = survivor.snapshot(id).committed.unwrap();
        assert!(ra::interrupted_secondary(&state.body));
        assert_eq!(
            intent.configuration.replicas.0[0].state,
            NativeReplicaState::InBuild
        );
    } else if in_build {
        assert_eq!(
            intent.configuration.replicas.0[0].state,
            NativeReplicaState::Ready
        );
        intent.configuration.replicas.0[0].state = NativeReplicaState::InBuild;
    }
    let header = GenerationHeader {
        number: binding.fm.generation.clone(),
        for_fm_replica: false,
    };
    assert!(survivor
        .bind_persisted_primary_loss(&watch, child.status(), &binding)
        .is_err());
    child.cleanup().unwrap();
    assert!(survivor
        .reconfigure_from_fm(intent.clone(), &binding.fm.source, &header)
        .is_err());
    let until = Instant::now() + WAIT;
    loop {
        let observation = stale_watch.as_ref().unwrap_or(&watch);
        match survivor.bind_persisted_primary_loss(observation, child.status(), &binding) {
            Ok(()) if stale_watch.is_none() => break,
            Ok(()) => panic!("accepted membership from before rejoin"),
            Err(Error::Ra(ra::Failure::Admission("mismatched persisted Primary loss")))
                if stale_watch.is_some() =>
            {
                stale_watch = None
            }
            Err(Error::Activation(fube_hosting::local::LocalError::Busy))
                if Instant::now() < until =>
            {
                tokio::time::sleep(Duration::from_millis(2)).await
            }
            Err(error) => panic!("{error:?}"),
        }
    }
    assert!(survivor
        .bind_persisted_primary_loss(&watch, child.status(), &binding)
        .is_err());
    if in_build {
        let mut guessed = intent.clone();
        guessed.configuration.replicas.0[0].state = NativeReplicaState::Ready;
        assert!(survivor
            .reconfigure_from_fm(guessed, &binding.fm.source, &header)
            .is_err());
    }
    if loss == Loss::BeforeActivate {
        let delayed = from_slice(&interrupted::read(root, "undelivered-activate").await).unwrap();
        assert!(survivor
            .activate_replica_from_peer(delayed, &binding.local, &header)
            .is_err());
    }
    if callback_pending {
        supersede_activation(
            &mut survivor,
            &intent,
            &header,
            &second.0,
            loss == Loss::ActivationBeforeIntent,
        )
        .await;
    }
    let address = failover(&mut survivor, &intent, &header).await;
    if loss == Loss::BeforeActivate {
        assert!(!survivor
            .activation()
            .logs()
            .iter()
            .any(|line| line.contains(" role=ActiveSecondary ")));
    }
    let shared = survivor
        .snapshot(id)
        .committed
        .unwrap()
        .body
        .replica
        .last_lsn;
    assert!(shared >= commit);
    assert_eq!(
        request(&address, "GET", "service").await["provider"]["rows"]["9"],
        commit
    );
    let missed = request(&address, "POST", "large/11").await["commit"]
        .as_i64()
        .unwrap();
    assert!(missed > commit);

    // Only now does the supervisor need the old SQLite and KTL files.
    let (startup, store) = watch
        .prepare_after_node_down(
            child.status(),
            &binding,
            &root.join("ra.sqlite"),
            22,
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();
    let original_log = current_log(root, id, original.replica.id);
    if divergent {
        // Model an extra locally marked but unreplicated old-epoch record
        // after both predecessor processes have been fenced.
        let mut log = dedicated(root, id, original.replica.id, original_log);
        let mut writer = PhysicalLogWriter::resume(&mut log, original_log).unwrap();
        let extra = writer.append(RecordData::Barrier(commit)).unwrap();
        assert_eq!(extra.lsn, shared + 1);
        writer.flush().unwrap();
    }
    let (mut startup, store, mut header) = if divergent {
        retry_unlaunched(startup, store, &binding.fm.source, &header).await
    } else {
        (startup, store, header)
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
    let mut former = startup.into_node().unwrap();
    former
        .start(&root.join("pkg"), "fabric:/Local", &[])
        .unwrap();
    let diagnostics = standby(&mut former, id, commit).await;
    let info = request(&diagnostics, "GET", "diagnostics").await;
    assert_eq!(info["tail"], shared + i64::from(divergent));
    response(&diagnostics, "POST", "large/12", 503).await;
    header.number.generation += 1;
    let p = pair_inventory(&mut survivor, id, &header).await;
    let s = upload_pair_inventory(&mut former, id, &header).await;
    let old = former.snapshot(id).committed.unwrap();
    let returning = &old.body.replica;
    let local = &intent.configuration.replicas.0[0].node;
    assert_eq!(returning.id, original.replica.id);
    assert_eq!(returning.instance, original.replica.instance + 1);
    assert_eq!(returning.current_role, NativeReplicaRole::Primary);
    assert!(former
        .reconfigure_from_fm(intent.clone(), &binding.fm.source, &header)
        .is_err());
    let mut wrong = s.clone();
    wrong.units.0[0].replicas.0[0].description.instance -= 1;
    assert!(survivor
        .bind_persisted_return(&returning.node, &wrong)
        .is_err());
    if in_build {
        let mut wrong = s.clone();
        let saved = &mut wrong.units.0[0].replicas.0[1].description;
        assert_eq!(saved.state, NativeReplicaState::InBuild);
        saved.state = NativeReplicaState::Ready;
        assert!(survivor
            .bind_persisted_return(&returning.node, &wrong)
            .is_err());
        let mut wrong = p.clone();
        wrong.units.0[0].replicas.0[0].description.state = NativeReplicaState::InBuild;
        assert!(former.bind_persisted_return(local, &wrong).is_err());
    }
    let mut wrong = p.clone();
    wrong.units.0[0].unit.current.configuration += 1;
    assert!(former.bind_persisted_return(local, &wrong).is_err());
    assert!(survivor
        .bind_persisted_return(&original.replica.node, &s)
        .is_err());
    survivor.bind_persisted_return(&returning.node, &s).unwrap();
    former.bind_persisted_return(local, &p).unwrap();
    let target = Placement {
        node: returning.node.clone(),
        replica: returning.id,
        incarnation: returning.instance,
    };
    restore(&mut survivor, &mut former, &header, &target, id).await;
    activation::replicate(&address, &diagnostics, commit).await;
    let info = request(&diagnostics, "GET", "diagnostics").await;
    assert_eq!(info["provider"]["rows"]["11"], missed);
    let live = info["provider"]["rows"]["10"].as_i64().unwrap();
    for (node, store) in [
        (&mut former, &store),
        (&mut survivor, survivor_store.as_ref()),
    ] {
        node.close(original.unit.id.clone(), ra::CloseMode::Close)
            .unwrap();
        drive_until(node, |n| {
            n.snapshot(id).committed.is_some_and(|s| s.down_standby())
        })
        .await;
        retire(node, store).await;
    }
    assert_eq!(current_log(root, id, original.replica.id), original_log);
    verify_copy(
        dedicated(root, id, original.replica.id, original_log),
        original_log,
        shared,
        missed,
        live,
        divergent,
    );
}

async fn restore(
    p: &mut Node,
    s: &mut Node,
    header: &GenerationHeader,
    target: &Placement,
    id: ra::EntityId,
) {
    let fm = p.fm_session().source;
    let source = p.snapshot(id).committed.unwrap();
    let primary = &source.body.replica.node;
    let request = add(&source.body, target, NativeReplicaRole::Idle);
    let mut wrong = request.clone();
    wrong.replica.id += 1;
    assert!(p.add_replica_from_fm(wrong, &fm, header).is_err());
    p.add_replica_from_fm(request.clone(), &fm, header).unwrap();
    let until = Instant::now() + WAIT;
    let mut steps = vec![];
    let mut lost_create = None;
    let mut lost_ready = None;
    let mut opens = 0;
    loop {
        for effect in drive(p) {
            match effect {
                ra::Effect::PeerCreateReplica { body, .. } => {
                    steps.push("create");
                    let mut wrong = (*body).clone();
                    wrong.deactivation.epoch = Epoch::default();
                    assert!(s.create_replica_from_peer(wrong, primary, header).is_err());
                    s.create_replica_from_peer(*body, primary, header).unwrap();
                }
                ra::Effect::BuildIdle { .. } => steps.push("build"),
                ra::Effect::AddReplicaReply(ready) => {
                    assert_eq!(ready.error, 0);
                    steps.push("ready");
                    if lost_ready.is_none() {
                        lost_ready = Some(ready);
                        p.add_replica_from_fm(request.clone(), &fm, header).unwrap();
                        continue;
                    }
                    assert_eq!(lost_ready.as_ref(), Some(&ready));
                    assert_eq!(ready.replica.current_role, NativeReplicaRole::Idle);
                    assert!(p
                        .snapshot(id)
                        .committed
                        .unwrap()
                        .persisted_membership()
                        .is_none());
                    let intent = admission_intent(&source.body, ready);
                    p.reconfigure_from_fm(intent, &fm, header).unwrap();
                }
                ra::Effect::PeerActivate { body, .. } => {
                    steps.push("activate");
                    let mut wrong = (*body).clone();
                    wrong.configuration.replicas.0[0].instance += 1;
                    assert!(s
                        .activate_replica_from_peer(wrong, primary, header)
                        .is_err());
                    s.activate_replica_from_peer(*body, primary, header)
                        .unwrap();
                }
                ra::Effect::DoReconfigurationReply(reply) => {
                    assert_eq!(reply.error, 0);
                    assert_eq!(reply.replicas.0.len(), 2);
                    assert_eq!(
                        steps,
                        ["create", "create", "build", "ready", "ready", "activate"]
                    );
                    assert_eq!(opens, 1);
                    return;
                }
                _ => {}
            }
        }
        for effect in drive(s) {
            match effect {
                ra::Effect::RuntimeOpen { .. } => opens += 1,
                ra::Effect::PeerCreateReplicaReply { body, .. } => {
                    if lost_create.is_none() {
                        if p.activation().is_persisted_successor() {
                            let mut stale = (*body).clone();
                            stale.replica.instance -= 1;
                            assert!(p
                                .create_replica_reply_from_peer(stale, &target.node, header)
                                .is_err());
                        }
                        lost_create = Some(body);
                        p.add_replica_from_fm(request.clone(), &fm, header).unwrap();
                        continue;
                    }
                    assert_eq!(lost_create.as_ref(), Some(&body));
                    p.create_replica_reply_from_peer(*body, &target.node, header)
                        .unwrap();
                }
                ra::Effect::PeerActivateReply { body, .. } => {
                    if p.activation().is_persisted_successor() {
                        let mut stale = (*body).clone();
                        stale.replica.instance -= 1;
                        assert!(p
                            .activate_reply_from_peer(stale, &target.node, header)
                            .is_err());
                    }
                    p.activate_reply_from_peer(*body, &target.node, header)
                        .unwrap();
                }
                _ => {}
            }
        }
        assert!(
            Instant::now() < until,
            "restore stalled: {steps:?} {:?} {:?}",
            p.activation().logs(),
            s.activation().logs()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}
