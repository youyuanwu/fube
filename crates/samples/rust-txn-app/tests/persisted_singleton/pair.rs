use super::*;
use fube_node::control::ingress::{self, Admission, Ingress, Placement};

pub(super) const PROFILE: ingress::Profile = ingress::Profile::Stateful {
    target: 2,
    minimum: 1,
};

pub(super) fn idle() -> Placement {
    Placement {
        node: NodeInstance {
            id: [5; 16],
            instance: 21,
        },
        replica: 60,
        incarnation: 70,
    }
}

#[tokio::test]
async fn promoted_primary_copies_persisted_data_to_a_non_voting_idle() {
    singleton(Scenario::Build).await;
}

pub(super) async fn build(
    primary: &mut Node,
    admission: &ra::Admission,
    header: &GenerationHeader,
    id: ra::EntityId,
    gate: &RefuseOnce,
) {
    let fixture = Fixture::new(2);
    let work = fixture.0.join("data");
    let db = fixture.0.join("ra.sqlite");
    let identity = Identity {
        deployment: "local".into(),
        node: "node2".into(),
    };
    let store = Arc::new(
        Store::create_new(&db, identity.clone(), Default::default())
            .await
            .unwrap(),
    );
    let mut options = Options::new(fixture.0.clone());
    options.profile = Profile::PersistedStatefulPair;
    options.service_package_version_instance = Some(1);
    options.persisted_work_directory = Some(work.clone());
    let mut destination = Node::new(
        Activation::new(options).unwrap(),
        store.clone(),
        ra::Admission {
            local_node: idle().node,
            ..admission.clone()
        },
        Default::default(),
    )
    .unwrap();
    destination.bind_peer(admission.local_node.clone()).unwrap();
    destination
        .start(&fixture.0.join("pkg"), "fabric:/Local", &[])
        .unwrap();
    drive_until(&mut destination, |n| n.package_registration().registered).await;
    let source = primary.snapshot(id).committed.unwrap();
    let owner = Placement {
        node: admission.local_node.clone(),
        replica: source.body.replica.id,
        incarnation: source.body.replica.instance,
    };
    let partition = source.body.unit.id.clone();
    let from_fm = Ingress::new(
        PROFILE,
        true,
        partition.clone(),
        admission.fm_source.clone(),
        owner.clone(),
        vec![idle()],
    )
    .unwrap();
    let from_primary = Ingress::new(
        PROFILE,
        false,
        partition.clone(),
        admission.fm_source.clone(),
        idle(),
        vec![owner],
    )
    .unwrap();
    let mut add = (*source.body).clone();
    add.replica = Replica {
        node: idle().node,
        id: idle().replica,
        instance: idle().incarnation,
        current_role: NativeReplicaRole::Idle,
        state: NativeReplicaState::InBuild,
        version: add.service.version.clone(),
        ..Default::default()
    };
    let message = add_replica_message(&add, header).unwrap();
    let mut ready = None;
    let mut creates = 0;
    let mut builds = 0;
    for replay in [false, true] {
        assert!(matches!(
            from_fm.fm(primary, &message, false).unwrap(),
            Admission::Submitted(None)
        ));
        let until = Instant::now() + WAIT;
        let result = loop {
            for node in [&mut *primary, &mut destination] {
                node.drive()
                    .unwrap_or_else(|e| panic!("{e:?}: {:?}", node.activation().logs()));
                for command in node.take_command_receipts() {
                    command.result.unwrap();
                }
            }
            let mut result = None;
            for receipt in primary.take_effect_receipts() {
                match receipt.dispatch.effect {
                    ra::Effect::PeerCreateReplica { target, body } => {
                        assert_eq!(target, idle().node);
                        assert_eq!(body.replica.0, add);
                        assert_eq!(
                            Some((body.deactivation.epoch, body.deactivation.catchup_lsn)),
                            source.primary_deactivation
                        );
                        creates += 1;
                        let frame = create_replica_message(&body, header).unwrap();
                        from_primary
                            .peer(&mut destination, &admission.local_node, &frame, false)
                            .unwrap()
                            .unwrap();
                    }
                    ra::Effect::BuildIdle { replica, .. } => {
                        assert!(!replica.replication_endpoint.is_empty());
                        assert_eq!(replica.state, NativeReplicaState::InBuild);
                        builds += 1;
                    }
                    ra::Effect::AddReplicaReply(reply) => result = Some(reply),
                    _ => {}
                }
            }
            for receipt in destination.take_effect_receipts() {
                if let ra::Effect::PeerCreateReplicaReply { target, body } = receipt.dispatch.effect
                {
                    assert_eq!(target, admission.local_node);
                    assert_eq!(body.error, 0);
                    assert_eq!(body.replica.state, NativeReplicaState::InBuild);
                    assert_eq!(builds, 0);
                    assert!(result.is_none());
                    gate.armed.store(true, Ordering::SeqCst);
                    let frame = create_replica_reply_message(&body, header).unwrap();
                    from_fm
                        .peer(primary, &idle().node, &frame, false)
                        .unwrap()
                        .unwrap();
                }
            }
            if let Some(reply) = result {
                break reply;
            }
            assert!(
                Instant::now() < until,
                "pair stalled {:?} {:?} {:?} {:?}",
                primary.snapshot(id).committed,
                destination.snapshot(id).committed,
                primary.activation().logs(),
                destination.activation().logs()
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        };
        assert_eq!(result.error, 0);
        assert_eq!(result.replica.current_role, NativeReplicaRole::Idle);
        assert_eq!(result.replica.state, NativeReplicaState::Ready);
        assert_eq!((creates, builds), (1, 1));
        if replay {
            assert_eq!(ready.as_ref(), Some(&result));
        }
        ready = Some(result);
    }
    assert!(!gate.armed.load(Ordering::SeqCst));
    let logs = destination.activation().logs();
    let diagnostics = logs
        .iter()
        .find_map(|line| line.strip_prefix("LOCAL_TXN_IDLE "))
        .unwrap();
    let expected = request(&source.body.replica.service_endpoint, "GET", "service").await;
    let info = request(diagnostics, "GET", "diagnostics").await;
    assert_eq!(info["role"], "IdleSecondary");
    assert_eq!(info["writable"], false);
    assert_eq!(
        info["access"],
        serde_json::json!(["NotPrimary", "NotPrimary"])
    );
    assert_eq!(info["partition"], expected["partition"]);
    assert_eq!(info["provider"]["id"], expected["provider"]["id"]);
    assert_ne!(info["pid"], expected["pid"]);
    assert_eq!(info["settings"]["storage"], "ktl");
    let provider = &info["provider"];
    for key in ["7", "8"] {
        let version = expected["provider"]["rows"][key].as_i64().unwrap();
        assert!(
            provider["rebuilt"][key] == version || provider["replayed"][key] == version,
            "{info}"
        );
    }
    response(diagnostics, "POST", "large/9", 503).await;
    response(diagnostics, "GET", "service", 503).await;
    destination.close(partition, ra::CloseMode::Close).unwrap();
    drive_until(&mut destination, |n| {
        n.execution_quiescent() && n.snapshot(id).committed.is_some_and(|s| s.down_standby())
    })
    .await;
    assert!(!destination.terminate().unwrap());
    drive_until(&mut destination, Node::quiescent).await;
    assert!(destination.terminate().unwrap());
    drive_until(&mut destination, Node::quiescent).await;
    destination.close_executor(WAIT).await.unwrap();
    assert!(store.close().await.unwrap().is_clean());
    drop(destination);
    drop(store);
    let mut store = Store::open_existing(&db, identity, Default::default())
        .await
        .unwrap();
    let loaded = ra::StandbyDiscovery::load(
        &NodeInstance {
            instance: 22,
            ..idle().node
        },
        primary.fm_session(),
        NodeDescription::default(),
        &mut store,
        Default::default(),
    )
    .await
    .unwrap();
    assert!(loaded.registration().any_replica_found);
    let history = loaded.rebuild_history(id).unwrap();
    assert_eq!(
        Some((history.epoch, history.catchup_lsn)),
        source.primary_deactivation
    );
    drop(loaded);
    assert!(store.close().await.unwrap().is_clean());
}
