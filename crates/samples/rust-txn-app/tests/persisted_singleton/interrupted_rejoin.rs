use super::*;
use fube_txn::storage::{InformationEvent, PhysicalLogReader, RecordData, Recovery};
use std::collections::BTreeMap;

#[tokio::test]
async fn secondary_lost_again_at_build() {
    if let Some(root) = std::env::var_os(CHILD) {
        return replacement(&PathBuf::from(root)).await;
    }
    singleton(Scenario::Rejoin(Some(Stop::Build))).await;
}

#[tokio::test]
async fn secondary_lost_again_during_partial_copy_apply() {
    singleton(Scenario::Rejoin(Some(Stop::MidPartialCopy))).await;
}

#[tokio::test]
async fn secondary_lost_again_during_full_copy_apply() {
    singleton(Scenario::Rejoin(Some(Stop::MidFullCopy))).await;
}

#[tokio::test]
async fn secondary_lost_again_before_activate_delivery() {
    singleton(Scenario::Rejoin(Some(Stop::Copy))).await;
}

#[tokio::test]
async fn secondary_lost_again_during_activation_callback() {
    singleton(Scenario::Rejoin(Some(Stop::Secondary))).await;
}

#[tokio::test]
async fn secondary_lost_again_before_activate_reply_acceptance() {
    singleton(Scenario::Rejoin(Some(Stop::Activated))).await;
}

#[tokio::test]
async fn secondary_lost_again_during_primary_refresh() {
    singleton(Scenario::Rejoin(Some(Stop::Refresh))).await;
}

pub(super) async fn write_suffix(
    root: &Path,
    primary: &str,
    secondary: &str,
    registry: Option<&Path>,
) -> BTreeMap<u8, i64> {
    let info = request(primary, "GET", "service").await;
    let mut versions: BTreeMap<u8, i64> =
        serde_json::from_value(info["provider"]["rows"].clone()).unwrap();
    assert_eq!(versions.keys().copied().collect::<Vec<_>>(), [7, 8, 9]);
    let write = |key: u8| async move {
        request(primary, "POST", &format!("large/{key}")).await["commit"]
            .as_i64()
            .unwrap()
    };
    if let Some(registry) = registry {
        // Six 200 KiB writes cross 1 MiB. Wait for each registry publication
        // separately, so the next two writes cannot enter the copied checkpoint.
        for batch in [20..23, 23..29] {
            let previous = fs::read(registry).unwrap();
            for key in batch {
                versions.insert(key, write(key).await);
            }
            let until = Instant::now() + WAIT;
            while !fs::read(registry).is_ok_and(|current| current != previous) {
                assert!(Instant::now() < until, "waiting for Primary checkpoint");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
    for key in [12, 13] {
        versions.insert(key, write(key).await);
    }
    let expected = serde_json::to_value(&versions).unwrap();
    let until = Instant::now() + WAIT;
    loop {
        let info = request(secondary, "GET", "diagnostics").await;
        if info["provider"]["rows"] == expected {
            break;
        }
        assert!(Instant::now() < until, "{info}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    publish(
        root,
        "suffix",
        serde_json::to_vec(&[versions[&12], versions[&13]]).unwrap(),
    );
    versions
}

fn is_commit(data: &RecordData) -> bool {
    matches!(
        data,
        RecordData::Begin { single: true, .. }
            | RecordData::End {
                committed: true,
                ..
            }
    )
}

fn retain_prefix(root: &Path, id: ra::EntityId, stream: Uuid, commit: i64) {
    // Only the fenced original is edited. No provider checkpoint may contain
    // the suffix, and the cut must end on the exact committed frame.
    let mut log = failover::dedicated(root, id, pair::idle().replica, stream);
    let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!("missing original Secondary log")
    };
    assert!(plan.info().checkpoint_lsn < commit);
    let end = reader
        .records()
        .map(Result::unwrap)
        .find(|r| r.lsn == commit && is_commit(&r.data))
        .expect("missing prefix commit");
    log.resume_logical_stream(stream)
        .unwrap()
        .truncate_tail(end.next_position)
        .unwrap();
}

fn inspect_crash<T>(root: &Path, inspect: impl FnOnce() -> T) -> T {
    // OverlayLog::resume reconciles even staged streams. The catalog embeds
    // absolute paths, so put sparse copies there while keeping the original
    // inodes offline. Never move the locked work directory or provider tree.
    let work = root.join("data");
    let saved = root.join("crashed-logs");
    fs::create_dir(&saved).unwrap();
    let files: Vec<_> = fs::read_dir(&work)
        .unwrap()
        .map(Result::unwrap)
        .filter(|entry| entry.file_type().unwrap().is_file())
        .map(|entry| entry.file_name())
        .collect();
    for name in &files {
        fs::rename(work.join(name), saved.join(name)).unwrap();
    }
    assert!(std::process::Command::new("cp")
        .args(["-a", "--sparse=always", "--"])
        .args(files.iter().map(|name| saved.join(name)))
        .arg(&work)
        .status()
        .unwrap()
        .success());
    let result = inspect();
    for name in files {
        fs::rename(saved.join(&name), work.join(name)).unwrap();
    }
    result
}

pub(super) fn check_interrupted_copy(
    root: &Path,
    id: ra::EntityId,
    original: Uuid,
    shared: i64,
    [first, last]: [i64; 2],
    full: bool,
) -> Option<Uuid> {
    inspect_crash(root, || {
        let (catalog, alias) = log_catalog(root, id, pair::idle().replica);
        assert_eq!(catalog.resolve_alias(&alias).unwrap(), Some(original));
        assert_eq!(
            catalog.resolve_alias(&format!("{alias}_Backup")).unwrap(),
            None
        );
        let staged = catalog.resolve_alias(&format!("{alias}_Copy")).unwrap();
        assert_eq!(staged.is_some(), full);
        let stream = staged.unwrap_or(original);
        let log = catalog.open_container(stream).unwrap();
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        if !full {
            let Recovery::Replay(plan) = reader.recover().unwrap() else {
                panic!("missing interrupted copy log")
            };
            assert!((first..last).contains(&plan.info().tail_lsn));
        }
        let mut held = false;
        for record in reader
            .records()
            .map(Result::unwrap)
            .filter(|r| r.lsn > shared)
        {
            assert!(record.lsn < last, "copy passed the held commit");
            held |= record.lsn == first && is_commit(&record.data);
            match record.data {
                RecordData::CompleteCheckpoint(_) if full => {
                    panic!("premature Full copy publication")
                }
                RecordData::Information(InformationEvent::CopyFinished) => {
                    panic!("premature copy completion")
                }
                RecordData::TruncateTail => panic!("unexpected rollback at {}", record.lsn),
                _ => {}
            }
        }
        assert!(held, "missing held commit in the interrupted log");
        staged
    })
}

pub(super) async fn read(root: &Path, name: &str) -> Vec<u8> {
    let until = Instant::now() + WAIT;
    while !root.join(name).exists() {
        assert!(Instant::now() < until, "waiting for {name}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    fs::read(root.join(name)).unwrap()
}

pub(super) fn send_inventory(
    root: &Path,
    name: &str,
    inventory: &ra::LfumInventory,
    header: &GenerationHeader,
) {
    assert_eq!(inventory.owner, Owner::Fm);
    assert_eq!(inventory.source, binding().fm.source);
    assert_eq!(inventory.generation, header.number);
    assert!(inventory.any_replica_found);
    assert_eq!(inventory.units.0.len(), 1);
    let unit = to_vec(&inventory.units.0[0]).unwrap();
    publish(
        root,
        name,
        serde_json::to_vec(&(inventory.upload, unit)).unwrap(),
    );
}

pub(super) async fn receive_inventory(
    root: &Path,
    name: &str,
    header: &GenerationHeader,
) -> ra::LfumInventory {
    let (upload, unit): (u64, Vec<u8>) = serde_json::from_slice(&read(root, name).await).unwrap();
    ra::LfumInventory {
        upload,
        source: binding().fm.source,
        generation: header.number.clone(),
        owner: Owner::Fm,
        units: fubst::serde::ObjectArray(vec![from_slice(&unit).unwrap()]),
        any_replica_found: true,
    }
}

async fn replacement(root: &Path) {
    let mut original = launch(root, false);
    let (mut node, _store) = reopen_destination(root, &mut original).await;
    drive_until(&mut node, |_| false).await;
}

pub(super) async fn reopen_destination(root: &Path, original: &mut OwnedApp) -> (Node, Store) {
    let (report, _): (_, String) = serde_json::from_slice(&read(root, "host").await).unwrap();
    let mut watch =
        PersistedNodeWatch::observe(options(root), original.status(), binding(), report).unwrap();
    let id = watch.ready().unit.id.guid.0;
    let commit = serde_json::from_slice(&read(root, "commit").await).unwrap();
    let (mut startup, store) = fenced(root, original, &mut watch, &binding()).await;
    let suffix = root.join("suffix");
    let stream = sole_stream(root);
    if suffix.exists() {
        let [first, _]: [i64; 2] = serde_json::from_slice(&fs::read(&suffix).unwrap()).unwrap();
        retain_prefix(root, id, stream, commit);
        fs::write(root.join("data/hold-copy-apply"), first.to_string()).unwrap();
    }
    publish(root, "original-stream", stream.as_bytes().to_vec());
    let mut header = GenerationHeader {
        number: binding().fm.generation,
        for_fm_replica: false,
    };
    startup
        .accept_node_up_ack(
            &binding().fm.source,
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
    let address = standby(&mut node, id, commit).await;
    if suffix.exists() {
        let info = request(&address, "GET", "diagnostics").await;
        for key in ["12", "13"] {
            assert!(info["provider"]["replayed"][key].is_null());
            assert!(info["provider"]["rebuilt"][key].is_null());
        }
    }
    assert!(node.interrupted_secondary_report().is_err());
    header.number.generation += 1;
    rejoin_destination(&mut node, root, id, &header).await;
    (node, store)
}

pub(super) async fn rejoin_destination(
    node: &mut Node,
    root: &Path,
    id: ra::EntityId,
    header: &GenerationHeader,
) {
    let inventory = upload_pair_inventory(node, id, header).await;
    send_inventory(root, "secondary-lfum", &inventory, header);
    let p = receive_inventory(root, "primary-lfum", header).await;
    let primary = &p.units.0[0].replicas.0[0].description.node;
    node.bind_persisted_rejoin(&binding().local, primary, &p)
        .unwrap();
    let create = from_slice(&read(root, "recreate").await).unwrap();
    node.create_replica_from_peer(create, primary, header)
        .unwrap();
    let until = Instant::now() + WAIT;
    loop {
        for effect in drive(node) {
            if let ra::Effect::PeerCreateReplicaReply { body, .. } = effect {
                assert!(node.persisted_node_report().is_err());
                let report = node.interrupted_secondary_report().unwrap();
                publish(root, "replacement", serde_json::to_vec(&report).unwrap());
                publish(root, "recreated", to_vec(&body).unwrap());
                if root.join("suffix").exists() {
                    drive_until(node, |n| {
                        n.activation()
                            .logs()
                            .iter()
                            .any(|line| line.starts_with("LOCAL_TXN_APPLY_HELD "))
                    })
                    .await;
                    let logs = node.activation().logs();
                    let held = logs
                        .iter()
                        .find_map(|line| line.strip_prefix("LOCAL_TXN_APPLY_HELD "))
                        .unwrap();
                    publish(root, "held", held.as_bytes().to_vec());
                    return;
                }
                drive_until(node, |_| {
                    root.join("reactivate").exists() || root.join("undelivered-activate").exists()
                })
                .await;
                if root.join("undelivered-activate").exists() {
                    assert!(node.interrupted_secondary_report().is_ok());
                    assert!(node.persisted_node_report().is_err());
                    return;
                }
                return activate_replacement(node, root, primary, header).await;
            }
        }
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn activate_replacement(
    node: &mut Node,
    root: &Path,
    primary: &NodeInstance,
    header: &GenerationHeader,
) {
    let request: Activate = from_slice(&read(root, "reactivate").await).unwrap();
    let id = request.configuration.unit.id.guid.0;
    node.activate_replica_from_peer(request.clone(), primary, header)
        .unwrap();
    if root.join("hold-activation").exists() {
        drive_until(node, |n| {
            n.activation()
                .logs()
                .iter()
                .any(|line| line == "LOCAL_TXN_ACTIVATION_HELD")
        })
        .await;
        let state = node.snapshot(id).committed.unwrap();
        assert_eq!(
            state.pair_recovery_stage(),
            Some(ra::PairRecoveryStage::Secondary)
        );
        assert_eq!(state.persisted_membership(), Some(&request.configuration));
        assert!(node.persisted_node_report().is_err());
        publish(root, "activation-held", vec![]);
        return;
    }
    let until = Instant::now() + WAIT;
    loop {
        for effect in drive(node) {
            if let ra::Effect::PeerActivateReply { target, body } = effect {
                assert_eq!(&target, primary);
                assert_eq!(body.error, 0);
                assert_eq!(body.unit, request.configuration.unit);
                assert_eq!(body.replica, request.configuration.replicas.0[1]);
                node.persisted_node_report().unwrap();
                publish(root, "reactivated", to_vec(&body).unwrap());
                return;
            }
        }
        assert!(Instant::now() < until, "{:?}", node.activation().logs());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

pub(super) async fn reject_late_activation(
    primary: &mut Node,
    header: &GenerationHeader,
    old: ActivateReply,
    current: &ActivateReply,
) {
    assert_eq!(old.unit, current.unit);
    assert_eq!(old.replica.id, current.replica.id);
    assert_eq!(old.replica.instance + 1, current.replica.instance);
    assert!(primary
        .activate_reply_from_peer(old.clone(), &old.replica.node, header)
        .is_err());

    // Check RA's instance fence independently of the retired route and endpoint.
    let mut stale = current.clone();
    stale.replica.instance = old.replica.instance;
    for reply in [old, stale] {
        let token = primary
            .activate_reply_from_peer(reply, &current.replica.node, header)
            .unwrap();
        activation::ignored(primary, token).await;
    }
    let state = primary.snapshot(current.unit.id.guid.0).committed.unwrap();
    assert_eq!(
        state.pair_recovery_stage(),
        Some(ra::PairRecoveryStage::Activate)
    );
    assert_eq!(
        state.persisted_membership().unwrap().replicas.0[1].state,
        NativeReplicaState::InBuild
    );
}

pub(super) async fn interrupt(
    primary: &mut Node,
    root: &Path,
    child: &mut OwnedApp,
    down: &mut ra::RestartBinding,
    cut: Stop,
    commit: i64,
) -> (PersistedNodeWatch, Option<ActivateReply>) {
    if cut == Stop::Secondary {
        publish(root, "hold-activation", vec![]);
        fs::write(root.join("data/hold-activation"), []).unwrap();
    }
    publish(root, "commit", serde_json::to_vec(&commit).unwrap());
    down.fm.generation.generation += 1;
    let (watch, withheld) = rejoin_source(primary, root, down, cut, Some(child)).await;
    let mut watch = watch.unwrap();
    assert!(matches!(
        watch
            .prepare_after_node_down(
                child.status(),
                down,
                &root.join("ra.sqlite"),
                1,
                Default::default(),
                Default::default()
            )
            .await,
        Err(Error::Unsupported)
    ));
    down.fm.generation.generation += 1;
    (watch, withheld)
}

fn track_activation(
    watch: &mut PersistedNodeWatch,
    source: &NodeInstance,
    header: &GenerationHeader,
    body: &Activate,
) {
    let destination = &body.configuration.replicas.0[1].node;
    assert!(watch
        .track_rejoin_activation(destination, header, body)
        .is_err());
    let mut stale = header.clone();
    stale.number.generation -= 1;
    assert!(watch.track_rejoin_activation(source, &stale, body).is_err());
    let mut wrong = body.clone();
    wrong.deactivation.catchup_lsn += 1;
    assert!(watch
        .track_rejoin_activation(source, header, &wrong)
        .is_err());
    watch.track_rejoin_activation(source, header, body).unwrap();
    let mut wrong = body.clone();
    wrong.configuration.replicas.0[1]
        .replication_endpoint
        .clear();
    assert!(watch
        .track_rejoin_activation(source, header, &wrong)
        .is_err());
}

pub(super) async fn rejoin_source(
    primary: &mut Node,
    root: &Path,
    down: &mut ra::RestartBinding,
    cut: Stop,
    mut child: Option<&mut OwnedApp>,
) -> (Option<PersistedNodeWatch>, Option<ActivateReply>) {
    let header = GenerationHeader {
        number: down.fm.generation.clone(),
        for_fm_replica: false,
    };
    let s = receive_inventory(root, "secondary-lfum", &header).await;
    let id = s.units.0[0].unit.id.guid.0;
    let replica = &s.units.0[0].replicas.0[1].description;
    let p = pair_inventory(primary, id, &header).await;
    send_inventory(root, "primary-lfum", &p, &header);
    primary
        .bind_persisted_rejoin(&down.local, &replica.node, &s)
        .unwrap();
    down.local = replica.node.clone();
    let mut intent = (*primary.snapshot(id).committed.unwrap().body).clone();
    intent.replica = replica.clone();
    intent.replica.state = NativeReplicaState::InBuild;
    intent.replica.replication_endpoint.clear();
    primary
        .add_replica_from_fm(intent.clone(), &down.fm.source, &header)
        .unwrap();
    let until = Instant::now() + WAIT;
    let mut retry = Instant::now() + Duration::from_millis(100);
    let mut watch = None;
    let mut withheld = None;
    let mut created = false;
    'drive: loop {
        if let Some(child) = child.as_deref_mut() {
            assert!(child.check_alive().is_ok(), "{:?}", child.logs());
        }
        assert!(Instant::now() < until, "{:?}", primary.activation().logs());
        for effect in drive(primary) {
            match effect {
                ra::Effect::PeerCreateReplica { body, .. } if !created => {
                    created = true;
                    publish(root, "recreate", to_vec(&body).unwrap());
                    let reply = from_slice(&read(root, "recreated").await).unwrap();
                    if let Some(child) = child.as_deref() {
                        let report =
                            serde_json::from_slice(&read(root, "replacement").await).unwrap();
                        let mut opts = options(root);
                        opts.node.as_mut().unwrap().instance = down.local.instance;
                        watch = Some(
                            PersistedNodeWatch::observe(opts, child.status(), down.clone(), report)
                                .unwrap(),
                        );
                    }
                    primary
                        .create_replica_reply_from_peer(reply, &down.local, &header)
                        .unwrap();
                }
                ra::Effect::BuildIdle { .. } if cut == Stop::Build => break 'drive,
                ra::Effect::PeerActivate { body, .. }
                    if matches!(
                        cut,
                        Stop::Copy | Stop::Secondary | Stop::Activated | Stop::Refresh
                    ) =>
                {
                    if let Some(watch) = &mut watch {
                        let source = &p.units.0[0].replicas.0[0].description.node;
                        track_activation(watch, source, &header, &body);
                    }
                    if cut == Stop::Copy {
                        publish(root, "undelivered-activate", to_vec(&body).unwrap());
                        break 'drive;
                    }
                    publish(root, "reactivate", to_vec(&body).unwrap());
                    if cut == Stop::Secondary {
                        read(root, "activation-held").await;
                    } else {
                        let reply: ActivateReply =
                            from_slice(&read(root, "reactivated").await).unwrap();
                        assert_eq!(reply.replica, body.configuration.replicas.0[1]);
                        if cut == Stop::Refresh {
                            // Drain any Add retry that raced Build completion.
                            drive_until(primary, Node::execution_quiescent).await;
                            primary
                                .activate_reply_from_peer(reply, &down.local, &header)
                                .unwrap();
                            wait_committed(primary, id, |state| {
                                state.pair_recovery_stage() == Some(ra::PairRecoveryStage::Refresh)
                            })
                            .await;
                            // Dispatch the Ready vector, but don't pump its completion.
                            primary.drive().unwrap();
                            break 'drive;
                        }
                        withheld = Some(reply);
                    }
                    let state = primary.snapshot(id).committed.unwrap();
                    assert_eq!(
                        state.pair_recovery_stage(),
                        Some(ra::PairRecoveryStage::Activate)
                    );
                    assert_eq!(
                        state.persisted_membership().unwrap().replicas.0[1].state,
                        NativeReplicaState::InBuild
                    );
                    break 'drive;
                }
                ra::Effect::PeerActivate { .. } => panic!("copy finished before interruption"),
                ra::Effect::AddReplicaReply(_) => panic!("rejoin completed without activation"),
                _ => {}
            }
        }
        let stage = primary
            .snapshot(id)
            .committed
            .unwrap()
            .pair_recovery_stage();
        if matches!(cut, Stop::MidPartialCopy | Stop::MidFullCopy) && root.join("held").exists() {
            let [first, _]: [i64; 2] =
                serde_json::from_slice(&fs::read(root.join("suffix")).unwrap()).unwrap();
            assert_eq!(
                fs::read_to_string(root.join("held")).unwrap(),
                format!("12 {first}")
            );
            assert_eq!(stage, Some(ra::PairRecoveryStage::Build));
            break;
        }
        if stage == Some(ra::PairRecoveryStage::Build) && Instant::now() >= retry {
            primary
                .add_replica_from_fm(intent.clone(), &down.fm.source, &header)
                .unwrap();
            retry = Instant::now() + Duration::from_millis(100);
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    (watch, withheld)
}

pub(super) async fn drain_refresh(primary: &mut Node, id: ra::EntityId, old: &NodeInstance) {
    let state = primary.snapshot(id).committed.unwrap();
    assert_eq!(
        state.pair_recovery_stage(),
        Some(ra::PairRecoveryStage::Refresh)
    );
    let config = state.persisted_membership().unwrap();
    let secondary = &config.replicas.0[1];
    assert_eq!(secondary.node, *old);
    assert_eq!(secondary.state, NativeReplicaState::Ready);
    let mut updated = false;
    let mut replied = false;
    let until = Instant::now() + WAIT;
    loop {
        primary.drive().unwrap();
        for command in primary.take_command_receipts() {
            command.result.unwrap();
        }
        for receipt in primary.take_effect_receipts() {
            match receipt.dispatch.effect {
                ra::Effect::UpdateConfiguration { body, flags, .. } => {
                    assert!(matches!(
                        receipt.disposition,
                        fube_node::local::LocalDisposition::Written
                    ));
                    assert_eq!(body.as_ref(), config);
                    assert_eq!(flags, NativeProxyFlags::NONE);
                    updated = true;
                }
                ra::Effect::AddReplicaReply(reply) => {
                    assert_eq!(reply.error, 0);
                    assert_eq!(reply.replica, *secondary);
                    replied = true;
                }
                other => panic!("unexpected refresh action: {other:?}"),
            }
        }
        if primary
            .snapshot(id)
            .committed
            .unwrap()
            .pair_recovery_stage()
            .is_none()
            && primary.execution_quiescent()
        {
            assert!(updated && replied);
            return;
        }
        assert!(Instant::now() < until, "{:?}", primary.activation().logs());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}
