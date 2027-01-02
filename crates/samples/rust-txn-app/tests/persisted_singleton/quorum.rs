use super::*;
use fube_node::control::ingress::{self, Admission, Ingress, Placement};

struct Member {
    node: Node,
    ingress: Ingress,
    placement: Placement,
    store: Arc<Store>,
    _fixture: Fixture,
}

impl Member {
    async fn start(index: usize, placements: &[Placement], partition: &PartitionId) -> Self {
        let fixture = Fixture::new(3);
        let mut peers = placements.to_vec();
        let placement = peers.remove(index);
        let mut binding = crash::singleton_binding();
        binding.local = placement.node.clone();
        let store = Arc::new(
            binding
                .create_new(fixture.0.join("ra.sqlite"), Default::default())
                .await
                .unwrap(),
        );
        let mut options = Options::new(fixture.0.clone());
        options.profile = Profile::PersistedStatefulQuorum;
        options.service_package_version_instance = Some(1);
        options.persisted_work_directory = Some(fixture.0.join("data"));
        options.node = Some(fube_hosting::local::NodeContext {
            id: format!("{:032x}", u128::from_be_bytes(binding.local.id)),
            instance: binding.local.instance,
            name: format!("node{}", index + 1),
            ip: std::net::Ipv4Addr::LOCALHOST.into(),
        });
        let mut node = Node::new(
            Activation::new(options).unwrap(),
            store.clone(),
            binding.initial_admission(),
            Default::default(),
        )
        .unwrap();
        node.bind_peers(peers.iter().map(|p| p.node.clone()).collect())
            .unwrap();
        let ingress = Ingress::new(
            ingress::Profile::Stateful {
                target: 3,
                minimum: 2,
            },
            index == 0,
            partition.clone(),
            binding.fm.source,
            placement.clone(),
            peers,
        )
        .unwrap();
        node.start(&fixture.0.join("pkg"), "fabric:/Local", &[])
            .unwrap();
        drive_until(&mut node, |n| n.package_registration().registered).await;
        Self {
            node,
            ingress,
            placement,
            store,
            _fixture: fixture,
        }
    }

    fn diagnostics(&self) -> String {
        self.node
            .activation()
            .logs()
            .iter()
            .find_map(|line| line.strip_prefix("LOCAL_TXN_IDLE ").map(str::to_owned))
            .expect("Idle diagnostics")
    }

    async fn stop(&mut self, partition: &PartitionId) {
        self.node
            .close(partition.clone(), ra::CloseMode::Close)
            .unwrap();
        drive_until(&mut self.node, |n| {
            n.execution_quiescent()
                && n.snapshot(partition.guid.0)
                    .committed
                    .is_some_and(|s| s.down_standby())
        })
        .await;
        let down = self.node.snapshot(partition.guid.0).committed.unwrap();
        assert!(down.persisted_membership().is_some());
        crash::retire(&mut self.node, &self.store).await;
    }
}

async fn exchange(members: &mut [Member], header: &GenerationHeader) -> ra::Effect {
    let until = Instant::now() + WAIT;
    loop {
        for i in 0..members.len() {
            for effect in drive(&mut members[i].node) {
                let (target, frame) = match effect {
                    ra::Effect::PeerCreateReplica { target, body } => {
                        (target, create_replica_message(&body, header).unwrap())
                    }
                    ra::Effect::PeerCreateReplicaReply { target, body } => {
                        (target, create_replica_reply_message(&body, header).unwrap())
                    }
                    ra::Effect::PeerGetLsn { target, body } => {
                        (target, get_lsn_message(&body, header).unwrap())
                    }
                    ra::Effect::PeerGetLsnReply { target, body } => {
                        (target, get_lsn_reply_message(&body, header).unwrap())
                    }
                    ra::Effect::PeerDeactivate { target, body } => {
                        assert!(!body.force);
                        (target, deactivate_message(&body, header).unwrap())
                    }
                    ra::Effect::PeerDeactivateReply { target, body } => {
                        (target, deactivate_reply_message(&body, header).unwrap())
                    }
                    ra::Effect::PeerActivate { target, body } => {
                        (target, activate_message(&body, header).unwrap())
                    }
                    ra::Effect::PeerActivateReply { target, body } => {
                        (target, activate_reply_message(&body, header).unwrap())
                    }
                    ra::Effect::AddReplicaReply(_) | ra::Effect::DoReconfigurationReply(_) => {
                        assert_eq!(i, 0);
                        return effect;
                    }
                    _ => continue,
                };
                let source = members[i].placement.node.clone();
                let dest = members
                    .iter_mut()
                    .find(|m| m.placement.node == target)
                    .unwrap();
                dest.ingress
                    .peer(&mut dest.node, &source, &frame, false)
                    .unwrap()
                    .unwrap();
            }
        }
        assert!(
            Instant::now() < until,
            "stalled: {:?}",
            members
                .iter()
                .map(|m| m.node.activation().logs())
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn wait_row(endpoint: &str, key: &str, commit: i64) {
    let until = Instant::now() + WAIT;
    loop {
        let info = request(endpoint, "GET", "diagnostics").await;
        assert_eq!(info["role"], "ActiveSecondary");
        assert_eq!(info["writable"], false);
        if info["provider"]["rows"][key] == commit {
            return;
        }
        assert!(Instant::now() < until, "missing version {commit}: {info}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn admitted() -> (Vec<Member>, PartitionId, GenerationHeader, String, i64) {
    let binding = crash::singleton_binding();
    let placements = [
        Placement {
            node: binding.local.clone(),
            replica: 40,
            incarnation: 50,
        },
        pair::idle(),
        Placement {
            node: NodeInstance {
                id: [6; 16],
                instance: 22,
            },
            replica: 80,
            incarnation: 90,
        },
    ];
    let uuid = Uuid::new_v4();
    let mut partition = PartitionId::default();
    partition.guid.0 = uuid.to_bytes_le();
    let header = GenerationHeader {
        number: binding.fm.generation,
        for_fm_replica: false,
    };
    let mut members = Vec::new();
    for index in 0..3 {
        members.push(Member::start(index, &placements, &partition).await);
    }

    let node = &mut members[0].node;
    let open = primary(node, uuid, binding.local);
    node.open_stateful_primary(open).unwrap();
    let id = partition.guid.0;
    drive_until(node, |n| {
        n.snapshot(id)
            .committed
            .is_some_and(|s| s.phase == ra::Phase::Ready)
    })
    .await;
    let source = node.snapshot(id).committed.unwrap();
    let endpoint = &source.body.replica.service_endpoint;
    let info = request(endpoint, "GET", "diagnostics").await;
    assert_eq!(info["access"][1], "NoWriteQuorum");
    assert_eq!(info["settings"]["storage"], "ktl");
    response(endpoint, "POST", "register", 503).await;
    let mut ready = vec![];
    for placement in &placements[1..] {
        let mut add = (*source.body).clone();
        add.replica = Replica {
            node: placement.node.clone(),
            id: placement.replica,
            instance: placement.incarnation,
            current_role: NativeReplicaRole::Idle,
            state: NativeReplicaState::InBuild,
            version: add.service.version.clone(),
            ..Default::default()
        };
        let frame = add_replica_message(&add, &header).unwrap();
        let a = &mut members[0];
        let mut replacement = add.clone();
        replacement.replica.id += 1;
        replacement.replica.instance += 1;
        let changed = add_replica_message(&replacement, &header).unwrap();
        assert!(a.ingress.fm(&mut a.node, &changed, false).is_err());
        assert!(matches!(
            a.ingress.fm(&mut a.node, &frame, false).unwrap(),
            Admission::Submitted(None)
        ));
        let ra::Effect::AddReplicaReply(reply) = exchange(&mut members, &header).await else {
            panic!("expected a built Idle");
        };
        assert_eq!(reply.error, 0);
        assert_eq!(reply.replica.node, placement.node);
        assert_eq!(reply.replica.current_role, NativeReplicaRole::Idle);
        assert_eq!(reply.replica.state, NativeReplicaState::Ready);
        ready.push(reply);
    }
    response(endpoint, "POST", "register", 503).await;
    let intent = pair::admission_intent(&source.body, ready);
    let frame = do_reconfiguration_message(&intent, &header).unwrap();
    let a = &mut members[0];
    assert!(matches!(
        a.ingress.fm(&mut a.node, &frame, false).unwrap(),
        Admission::Submitted(None)
    ));
    let ra::Effect::DoReconfigurationReply(reply) = exchange(&mut members, &header).await else {
        panic!("expected admission completion");
    };
    assert_eq!(reply.error, 0);
    assert_eq!(reply.replicas.0.len(), 3);
    for member in &members {
        let state = member.node.snapshot(id).committed.unwrap();
        let stable = state.persisted_membership().unwrap();
        assert_eq!(stable.unit.previous, Epoch::default());
        assert_eq!(stable.replicas, reply.replicas);
    }
    let b = members[1].diagnostics();
    let c = members[2].diagnostics();
    request(endpoint, "POST", "register").await;
    let first = request(endpoint, "POST", "large/7").await["commit"]
        .as_i64()
        .unwrap();
    wait_row(&b, "7", first).await;
    wait_row(&c, "7", first).await;
    (members, partition, header, endpoint.clone(), first)
}

#[tokio::test]
async fn persisted_three_over_two_writes_with_one_secondary_offline() {
    let (mut members, partition, _, endpoint, first) = admitted().await;
    let b = members[1].diagnostics();
    members[2].stop(&partition).await;
    let paused = PausedHost::pause(&members[1].node);
    let write = request(&endpoint, "POST", "large/8");
    tokio::pin!(write);
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut write)
            .await
            .is_err(),
        "the Primary committed without a second voter"
    );
    drop(paused);
    let second = write.await["commit"].as_i64().unwrap();
    assert!(second > first);
    wait_row(&b, "8", second).await;
    assert_eq!(
        request(&endpoint, "GET", "service").await["provider"]["rows"]["8"],
        second
    );
    members[0].stop(&partition).await;
    members[1].stop(&partition).await;
}

#[tokio::test]
async fn persisted_primary_loss_promotes_only_after_both_survivors_report_progress() {
    let (mut members, partition, header, _, first) = admitted().await;
    let mut old = members.remove(0);
    let candidate = members[0].placement.node.clone();
    assert!(members[0]
        .node
        .bind_persisted_quorum_loss(&old.node, &candidate)
        .is_err());
    crash::kill_host(&old.node);
    drive_until(&mut old.node, |n| {
        n.activation().process_status().unwrap().exit_observed
            && n.execution_quiescent()
            && n.snapshot(partition.guid.0)
                .committed
                .is_some_and(|s| s.down_standby())
    })
    .await;
    assert!(members[0]
        .node
        .bind_persisted_quorum_loss(&old.node, &candidate)
        .is_err());
    crash::retire(&mut old.node, &old.store).await;
    for member in &mut members {
        drive_until(&mut member.node, Node::execution_quiescent).await;
    }
    let intent = members[0]
        .node
        .bind_persisted_quorum_loss(&old.node, &candidate)
        .unwrap();
    assert_eq!(
        intent,
        members[1]
            .node
            .bind_persisted_quorum_loss(&old.node, &candidate)
            .unwrap()
    );
    let fm = do_reconfiguration_message(&intent, &header).unwrap();
    let b = &mut members[0];
    assert!(matches!(
        b.ingress.fm(&mut b.node, &fm, false).unwrap(),
        Admission::Submitted(None)
    ));
    let ra::Effect::DoReconfigurationReply(reply) = exchange(&mut members, &header).await else {
        panic!("expected completed promotion");
    };
    assert_eq!(reply.error, 0);
    assert_eq!(reply.unit.previous, Epoch::default());
    assert_eq!(reply.unit.current, intent.configuration.unit.current);
    assert_eq!(reply.replicas.0.len(), 2);
    let promoted = members[0]
        .node
        .snapshot(partition.guid.0)
        .committed
        .unwrap();
    let election = promoted.swap.as_ref().unwrap();
    assert_eq!(election.stage, ra::SwapStage::Complete);
    assert!(election.local_progress.as_ref().unwrap().last_lsn >= first);
    assert_eq!(election.remote_progress.len(), 1);
    assert!(election.remote_progress[0].replica.replica.last_lsn >= first);
    let endpoint = &promoted.body.replica.service_endpoint;
    assert_eq!(
        request(endpoint, "GET", "service").await["provider"]["rows"]["7"],
        first
    );
    let second = request(endpoint, "POST", "large/8").await["commit"]
        .as_i64()
        .unwrap();
    assert!(second > first);
    wait_row(&members[1].diagnostics(), "8", second).await;
    for member in &mut members {
        member.stop(&partition).await;
    }
}
