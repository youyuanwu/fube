use super::*;
use fube_node::control::ingress::{self, Admission, Ingress, Placement};

struct Member {
    node: Node,
    ingress: Ingress,
    placement: Placement,
    store: Arc<Store>,
    fixture: Fixture,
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
            fixture,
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

async fn retire_primary(members: &mut Vec<Member>, partition: &PartitionId) -> Member {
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
    for member in members {
        drive_until(&mut member.node, Node::execution_quiescent).await;
    }
    old
}

async fn elect(
    members: &mut [Member],
    old: &Member,
    partition: &PartitionId,
    header: &GenerationHeader,
    floor: i64,
) -> String {
    let candidate = members[0].placement.node.clone();
    let previous = old.node.snapshot(partition.guid.0).committed.unwrap();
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
    assert_eq!(
        intent.configuration.unit.previous,
        previous.body.unit.current
    );
    assert_eq!(
        intent.configuration.unit.current.data_loss,
        previous.body.unit.current.data_loss
    );
    assert_eq!(
        intent.configuration.unit.current.configuration,
        previous.body.unit.current.configuration + 0x1_0000_0001
    );
    let fm = do_reconfiguration_message(&intent, header).unwrap();
    let leader = &mut members[0];
    assert!(matches!(
        leader.ingress.fm(&mut leader.node, &fm, false).unwrap(),
        Admission::Submitted(None)
    ));
    let ra::Effect::DoReconfigurationReply(reply) = exchange(members, header).await else {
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
    assert!(election.local_progress.as_ref().unwrap().last_lsn >= floor);
    assert_eq!(election.remote_progress.len(), 1);
    assert!(election.remote_progress[0].replica.replica.last_lsn >= floor);
    assert_eq!(
        election.remote_progress[0].replica.replica.node,
        members[1].placement.node
    );
    promoted.body.replica.service_endpoint.clone()
}

async fn promoted() -> (Vec<Member>, Member, PartitionId, GenerationHeader, i64, i64) {
    let (mut members, partition, header, _, first) = admitted().await;
    let old = retire_primary(&mut members, &partition).await;
    let endpoint = elect(&mut members, &old, &partition, &header, first).await;
    assert_eq!(
        request(&endpoint, "GET", "service").await["provider"]["rows"]["7"],
        first
    );
    let second = request(&endpoint, "POST", "large/8").await["commit"]
        .as_i64()
        .unwrap();
    assert!(second > first);
    wait_row(&members[1].diagnostics(), "8", second).await;
    (members, old, partition, header, first, second)
}

#[tokio::test]
async fn lone_survivor_cannot_promote_or_write_after_progress_timeout() {
    let (mut members, partition, header, _, first) = admitted().await;
    let mut absent = members.pop().unwrap();
    absent.stop(&partition).await;
    let old = retire_primary(&mut members, &partition).await;
    let survivor = &mut members[0];
    let diagnostics = survivor.diagnostics();
    let node = &mut survivor.node;
    let intent = node
        .bind_persisted_quorum_loss(&old.node, &survivor.placement.node)
        .unwrap();
    let mut alone = intent.clone();
    alone
        .configuration
        .replicas
        .0
        .retain(|r| r.node != absent.placement.node);
    let fm = node.fm_session().source;
    assert!(node.reconfigure_from_fm(alone, &fm, &header).is_err());
    node.native_config()
        .set_node(ra::NodeProperty::RemoteReplicaProgressQueryWaitTicks, 0);
    for _ in 0..2 {
        node.reconfigure_from_fm(intent.clone(), &fm, &header)
            .unwrap();
        let until = Instant::now() + WAIT;
        let mut queried = false;
        loop {
            for effect in drive(node) {
                match effect {
                    ra::Effect::PeerGetLsn { target, .. } => {
                        assert_eq!(target, absent.placement.node);
                        queried = true;
                    }
                    ra::Effect::UpdateConfiguration { .. }
                    | ra::Effect::DoReconfigurationReply(_)
                    | ra::Effect::ChangeConfiguration(_)
                    | ra::Effect::DataLossReport(_) => panic!("advanced without a read quorum"),
                    _ => {}
                }
            }
            let state = node.snapshot(partition.guid.0).committed.unwrap();
            if let Some(round) = &state.swap {
                assert_eq!(round.stage, ra::SwapStage::GetLsn);
                assert!(round.remote_progress.is_empty());
                if queried && node.execution_quiescent() && round.local_progress.is_some() {
                    assert!(round.local_progress.as_ref().unwrap().last_lsn >= first);
                    break;
                }
            }
            assert!(
                Instant::now() < until,
                "missing local progress or peer query"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let info = request(&diagnostics, "GET", "diagnostics").await;
        assert_eq!(info["role"], "ActiveSecondary");
        assert_eq!(info["writable"], false);
        assert_eq!(
            response(&diagnostics, "POST", "large/8", 503).await["outcome"],
            "not-writable"
        );
    }
    survivor.stop(&partition).await;
}

#[tokio::test]
async fn persisted_primary_loss_promotes_only_after_both_survivors_report_progress() {
    let (mut members, _old, partition, ..) = promoted().await;
    for member in &mut members {
        member.stop(&partition).await;
    }
}

#[tokio::test]
async fn former_primary_rejoins_persisted_quorum_by_partial_copy() {
    return_primary(false).await;
}

#[tokio::test]
async fn former_primary_rejoins_persisted_quorum_by_full_copy() {
    return_primary(true).await;
}

async fn advance_copy_floor(primary: &Member, id: ra::EntityId, endpoint: &str) {
    let registry = primary.fixture.0.join("data").join(format!(
        "{}_{}/StateManager.cpt",
        Uuid::from_bytes_le(id).simple(),
        primary.placement.replica
    ));
    // Cross the default checkpoint threshold twice while A is offline.
    for batch in [20..26, 26..32] {
        let prior = fs::read(&registry).unwrap();
        for key in batch {
            request(endpoint, "POST", &format!("large/{key}")).await;
        }
        let until = Instant::now() + WAIT;
        while !fs::read(&registry).is_ok_and(|bytes| bytes != prior) {
            assert!(Instant::now() < until, "waiting for checkpoint publication");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

async fn bind_return(
    members: &mut [Member],
    partition: &PartitionId,
    header: &GenerationHeader,
) -> AddReplica {
    let id = partition.guid.0;
    let mut inventories = vec![];
    let placements: Vec<_> = members.iter().map(|m| m.placement.clone()).collect();
    for (index, member) in members.iter_mut().enumerate() {
        let mut peers = placements.clone();
        let local = peers.remove(index);
        member.ingress = Ingress::new(
            ingress::Profile::Stateful {
                target: 3,
                minimum: 2,
            },
            index == 0,
            partition.clone(),
            member.node.fm_session().source,
            local,
            peers,
        )
        .unwrap();
        inventories.push(crash::pair_inventory(&mut member.node, id, header).await);
    }
    let [p, s, a] = members else { unreachable!() };
    let mut wrong = inventories[1].clone();
    wrong.units.0[0].replicas.0[0]
        .description
        .replication_endpoint
        .clear();
    assert!(Node::bind_persisted_quorum_return(
        (&mut p.node, &inventories[0]),
        (&mut s.node, &wrong),
        (&mut a.node, &inventories[2]),
    )
    .is_err());
    let mut stale = inventories[2].clone();
    stale.units.0[0].replicas.0[0].description.instance -= 1;
    assert!(Node::bind_persisted_quorum_return(
        (&mut p.node, &inventories[0]),
        (&mut s.node, &inventories[1]),
        (&mut a.node, &stale),
    )
    .is_err());
    let add = Node::bind_persisted_quorum_return(
        (&mut p.node, &inventories[0]),
        (&mut s.node, &inventories[1]),
        (&mut a.node, &inventories[2]),
    )
    .unwrap();
    assert!(p
        .node
        .snapshot(id)
        .committed
        .unwrap()
        .remote_idles
        .is_empty());
    let mut invalid = add.clone();
    invalid.replica.instance -= 1;
    let fm = p.node.fm_session().source;
    assert!(p.node.add_replica_from_fm(invalid, &fm, header).is_err());
    let (epoch, catchup_lsn) = p
        .node
        .snapshot(id)
        .committed
        .unwrap()
        .primary_deactivation
        .unwrap();
    let changed = CreateReplica::new(
        add.clone(),
        ReplicaDeactivationInfo {
            epoch,
            catchup_lsn: catchup_lsn + 1,
        },
    );
    assert!(a
        .node
        .create_replica_from_peer(changed, &p.placement.node, header)
        .is_err());
    add
}

async fn readmit(
    members: &mut [Member],
    header: &GenerationHeader,
    add: AddReplica,
    diagnostics: &str,
) -> ConfigurationReply {
    let id = add.unit.id.guid.0;
    let p = &mut members[0];
    let fm = p.node.fm_session().source;
    let source = p.node.snapshot(id).committed.unwrap();
    let frame = add_replica_message(&add, header).unwrap();
    assert!(matches!(
        p.ingress.fm(&mut p.node, &frame, false).unwrap(),
        Admission::Submitted(None)
    ));
    let ra::Effect::AddReplicaReply(ready) = exchange(members, header).await else {
        panic!("expected rebuilt Idle");
    };
    assert_eq!(ready.error, 0);
    assert_eq!(ready.replica.state, NativeReplicaState::Ready);
    assert_eq!(ready.replica.current_role, NativeReplicaRole::Idle);
    assert_eq!(ready.replica.node, add.replica.node);
    response(diagnostics, "POST", "large/9", 503).await;
    let p = &mut members[0];
    p.ingress.fm(&mut p.node, &frame, false).unwrap();
    let ra::Effect::AddReplicaReply(replayed) = exchange(members, header).await else {
        panic!("missing completed copy replay");
    };
    assert_eq!(replayed, ready);
    let mut request_body = pair::admission_intent(&source.body, [ready]);
    let mut retained = members[1]
        .node
        .snapshot(id)
        .committed
        .unwrap()
        .body
        .replica
        .clone();
    retained.previous_role = NativeReplicaRole::Secondary;
    retained.first_lsn = -1;
    retained.last_lsn = -1;
    retained.replication_endpoint.clear();
    request_body.configuration.replicas.0.insert(1, retained);
    let mut changed = request_body.clone();
    changed.configuration.replicas.0[1].previous_role = NativeReplicaRole::Idle;
    let p = &mut members[0];
    assert!(p.node.reconfigure_from_fm(changed, &fm, header).is_err());
    let frame = do_reconfiguration_message(&request_body, header).unwrap();
    assert!(matches!(
        p.ingress.fm(&mut p.node, &frame, false).unwrap(),
        Admission::Submitted(None)
    ));
    let ra::Effect::DoReconfigurationReply(reply) = exchange(members, header).await else {
        panic!("expected restored membership");
    };
    assert_eq!(reply.error, 0);
    assert_eq!(reply.replicas.0.len(), 3);
    assert_eq!(reply.unit.current, request_body.configuration.unit.current);
    assert_eq!(
        members[0]
            .node
            .snapshot(id)
            .committed
            .unwrap()
            .primary_deactivation,
        source.primary_deactivation
    );
    reply
}

async fn restored(full: bool) -> (Vec<Member>, PartitionId, GenerationHeader, i64, Uuid) {
    let (mut members, mut old, partition, mut header, first, missed) = promoted().await;
    let id = partition.guid.0;
    let original_log = crash::rejoin::current_log(&old.fixture.0, id, old.placement.replica);
    let source = members[0].node.snapshot(id).committed.unwrap();
    let endpoint = &source.body.replica.service_endpoint;
    if full {
        advance_copy_floor(&members[0], id, endpoint).await;
    }
    let expected = request(endpoint, "GET", "service").await["provider"]["rows"].clone();
    let (mut former, store) = crash::reopen_retired(&mut old.node, &old.fixture, id).await;
    let diagnostics = crash::standby_key(&mut former, id, "7", first).await;
    response(&diagnostics, "POST", "large/9", 503).await;
    let reopened = former.snapshot(id).committed.unwrap();
    old.placement.node = reopened.body.replica.node.clone();
    old.placement.incarnation = reopened.body.replica.instance;
    old.node = former;
    old.store = Arc::new(store);
    members.push(old);
    header.number.generation = members[2].node.fm_session().generation.generation + 1;
    let add = bind_return(&mut members, &partition, &header).await;
    let reply = readmit(&mut members, &header, add, &diagnostics).await;
    wait_row(&diagnostics, "8", missed).await;
    let restored = request(&diagnostics, "GET", "diagnostics").await;
    assert_eq!(restored["provider"]["rows"], expected);
    if full {
        assert_eq!(restored["provider"]["rebuilt"]["20"], expected["20"]);
    } else {
        assert_eq!(restored["provider"]["replayed"]["8"], missed);
    }
    let paused = PausedHost::pause(&members[1].node);
    let live = request(endpoint, "POST", "large/9").await["commit"]
        .as_i64()
        .unwrap();
    assert!(live > missed);
    wait_row(&diagnostics, "9", live).await;
    drop(paused);
    wait_row(&members[1].diagnostics(), "9", live).await;
    for member in &members {
        let state = member.node.snapshot(id).committed.unwrap();
        assert_eq!(
            state.persisted_membership().unwrap().replicas,
            reply.replicas
        );
    }
    (members, partition, header, live, original_log)
}

async fn return_primary(full: bool) {
    let (mut members, partition, _, _, original_log) = restored(full).await;
    for member in &mut members {
        member.stop(&partition).await;
    }
    let id = partition.guid.0;
    let log = crash::rejoin::current_log(&members[2].fixture.0, id, members[2].placement.replica);
    assert_eq!(log != original_log, full);
}

#[tokio::test]
async fn rejoined_primary_can_win_the_next_persisted_election() {
    let (mut members, partition, header, live, _) = restored(false).await;
    let previous = members[0]
        .node
        .snapshot(partition.guid.0)
        .committed
        .unwrap();
    let before = request(&previous.body.replica.service_endpoint, "GET", "service").await;
    assert_eq!(before["provider"]["rows"]["9"], live);
    // B fails. The reopened A, not the retained C, is the new candidate.
    members.swap(1, 2);
    let old = retire_primary(&mut members, &partition).await;
    let endpoint = elect(&mut members, &old, &partition, &header, live).await;
    let info = request(&endpoint, "GET", "service").await;
    assert_eq!(info["provider"]["rows"], before["provider"]["rows"]);
    assert_eq!(info["incarnation"], members[0].placement.incarnation);
    let next = request(&endpoint, "POST", "large/10").await["commit"]
        .as_i64()
        .unwrap();
    assert!(next > live);
    wait_row(&members[1].diagnostics(), "10", next).await;
    for member in &mut members {
        member.stop(&partition).await;
    }
}
