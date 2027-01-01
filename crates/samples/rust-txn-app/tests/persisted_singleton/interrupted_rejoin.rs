use super::*;

#[tokio::test]
async fn secondary_lost_again_at_build() {
    if let Some(root) = std::env::var_os(CHILD) {
        return replacement(&PathBuf::from(root)).await;
    }
    singleton(Scenario::Rejoin(Some(Stop::Build))).await;
}

#[tokio::test]
async fn secondary_lost_again_before_activate_delivery() {
    singleton(Scenario::Rejoin(Some(Stop::Copy))).await;
}

async fn read(root: &Path, name: &str) -> Vec<u8> {
    let until = Instant::now() + WAIT;
    while !root.join(name).exists() {
        assert!(Instant::now() < until, "waiting for {name}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    fs::read(root.join(name)).unwrap()
}

fn send_inventory(root: &Path, name: &str, inventory: &ra::LfumInventory) {
    assert_eq!(inventory.owner, Owner::Fm);
    assert_eq!(inventory.source, binding().fm.source);
    assert_eq!(
        inventory.generation.generation,
        binding().fm.generation.generation + 1
    );
    assert!(inventory.any_replica_found);
    assert_eq!(inventory.units.0.len(), 1);
    let unit = to_vec(&inventory.units.0[0]).unwrap();
    publish(
        root,
        name,
        serde_json::to_vec(&(inventory.upload, unit)).unwrap(),
    );
}

async fn receive_inventory(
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
    let (report, _): (_, String) = serde_json::from_slice(&read(root, "host").await).unwrap();
    let mut watch =
        PersistedNodeWatch::observe(options(root), original.status(), binding(), report).unwrap();
    let id = watch.ready().unit.id.guid.0;
    let commit = serde_json::from_slice(&read(root, "commit").await).unwrap();
    let (mut startup, _store) = fenced(root, &mut original, &mut watch, &binding()).await;
    let stream = current_log(root, id, pair::idle().replica);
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
    standby(&mut node, id, commit).await;
    assert!(node.interrupted_secondary_report().is_err());
    header.number.generation += 1;
    let inventory = upload_pair_inventory(&mut node, id, &header).await;
    send_inventory(root, "secondary-lfum", &inventory);
    let p = receive_inventory(root, "primary-lfum", &header).await;
    let primary = &p.units.0[0].replicas.0[0].description.node;
    node.bind_persisted_rejoin(&binding().local, primary, &p)
        .unwrap();
    let create = from_slice(&read(root, "recreate").await).unwrap();
    node.create_replica_from_peer(create, primary, &header)
        .unwrap();
    let until = Instant::now() + WAIT;
    loop {
        for effect in drive(&mut node) {
            if let ra::Effect::PeerCreateReplicaReply { body, .. } = effect {
                assert!(node.persisted_node_report().is_err());
                let report = node.interrupted_secondary_report().unwrap();
                publish(root, "replacement", serde_json::to_vec(&report).unwrap());
                publish(root, "recreated", to_vec(&body).unwrap());
                return drive_until(&mut node, |_| false).await;
            }
        }
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

pub(super) async fn interrupt(
    primary: &mut Node,
    root: &Path,
    child: &mut OwnedApp,
    down: &mut ra::RestartBinding,
    cut: Stop,
    commit: i64,
) -> PersistedNodeWatch {
    publish(root, "commit", serde_json::to_vec(&commit).unwrap());
    down.fm.generation.generation += 1;
    let header = GenerationHeader {
        number: down.fm.generation.clone(),
        for_fm_replica: false,
    };
    let s = receive_inventory(root, "secondary-lfum", &header).await;
    let id = s.units.0[0].unit.id.guid.0;
    let replica = &s.units.0[0].replicas.0[1].description;
    let p = pair_inventory(primary, id, &header).await;
    send_inventory(root, "primary-lfum", &p);
    primary
        .bind_persisted_rejoin(&down.local, &replica.node, &s)
        .unwrap();
    down.local = replica.node.clone();
    let mut intent = (*primary.snapshot(id).committed.unwrap().body).clone();
    intent.replica = replica.clone();
    intent.replica.state = NativeReplicaState::InBuild;
    intent.replica.replication_endpoint.clear();
    primary
        .add_replica_from_fm(intent, &down.fm.source, &header)
        .unwrap();
    let until = Instant::now() + WAIT;
    let mut watch = None;
    'drive: loop {
        assert!(
            child.check_alive().is_ok() && Instant::now() < until,
            "{:?}",
            child.logs()
        );
        for effect in drive(primary) {
            match effect {
                ra::Effect::PeerCreateReplica { body, .. } if watch.is_none() => {
                    publish(root, "recreate", to_vec(&body).unwrap());
                    let reply = from_slice(&read(root, "recreated").await).unwrap();
                    let report = serde_json::from_slice(&read(root, "replacement").await).unwrap();
                    let mut opts = options(root);
                    opts.node.as_mut().unwrap().instance = down.local.instance;
                    watch = Some(
                        PersistedNodeWatch::observe(opts, child.status(), down.clone(), report)
                            .unwrap(),
                    );
                    primary
                        .create_replica_reply_from_peer(reply, &down.local, &header)
                        .unwrap();
                }
                ra::Effect::BuildIdle { .. } if cut == Stop::Build => break 'drive,
                ra::Effect::PeerActivate { .. } if cut == Stop::Copy => break 'drive,
                ra::Effect::AddReplicaReply(_) => panic!("rejoin completed without activation"),
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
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
    watch
}
