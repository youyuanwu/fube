use super::*;

fn nodes() -> [NodeInstance; 3] {
    [
        admission().local_node,
        peer_source(),
        NodeInstance {
            id: [7; 16],
            instance: 60,
        },
    ]
}

async fn owner(index: usize) -> Member {
    let (store, hooks) = controlled_store(WAIT).await;
    let mut peers = nodes().to_vec();
    let local_node = peers.remove(index);
    let executor = Executor::new(
        Arc::new(store.clone()),
        Admission {
            local_node,
            ..admission()
        },
        Settings {
            persisted_quorum: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(executor.bind_peer(peers[0].clone()).is_err());
    executor.bind_peers(peers).unwrap();
    (store, executor, hooks)
}

async fn primary() -> Member {
    let member = owner(0).await;
    let executor = &member.1;
    let mut body = primary_body();
    body.service.persisted = true;
    body.unit.target = 3;
    body.service.target = 3;
    body.unit.minimum = 2;
    body.service.minimum = 2;
    run(executor, Command::OpenLocalPrimary(Box::new(body.clone()))).await;
    effects(executor);
    let token = state(executor).open_token;
    registered(executor, &body, token).await;
    let mut reply = complete(&body, token);
    reply.replica.replication_endpoint = "primary".into();
    run(executor, Command::CompleteOpen(Box::new(reply))).await;
    effects(executor);
    member
}

async fn start_copy(primary: &Executor, idle: &Executor, index: usize) -> AddReplica {
    let mut add = fm_idle_request(&state(primary));
    add.replica.node = nodes()[index].clone();
    add.replica.id = 40 + index as i64;
    run(primary, fm_add_idle(add.clone())).await;
    let [Effect::PeerCreateReplica { body, target }] = &effects(primary)[..] else {
        panic!("expected CreateReplica");
    };
    assert_eq!(*target, add.replica.node);
    run(
        idle,
        Command::CreateReplica {
            source: admission().local_node,
            generation: generation_header(7),
            body: body.clone(),
        },
    )
    .await;
    effects(idle);
    let token = state(idle).open_token;
    registered(idle, &add, token).await;
    let mut reply = complete(&add, token);
    reply.replica.service_endpoint.clear();
    reply.replica.replication_endpoint = "idle".into();
    run(idle, Command::CompleteOpen(Box::new(reply))).await;
    let [Effect::PeerCreateReplicaReply { body, .. }] = &effects(idle)[..] else {
        panic!("missing Idle Open reply");
    };
    run(
        primary,
        Command::CreateReplicaReply {
            source: target.clone(),
            generation: generation_header(7),
            body: body.clone(),
        },
    )
    .await;
    assert!(
        matches!(&effects(primary)[..], [Effect::BuildIdle { replica, .. }] if replica.node == *target)
    );
    add
}

fn intent(primary: &Executor, first: &AddReplica, second: &AddReplica) -> Configuration {
    let state = state(primary);
    let mut config = secondary_configuration(&state.body, &opened(first).replica);
    config.unit.target = 3;
    config.service = state.body.service.clone();
    config.replicas.0.push(
        secondary_configuration(&state.body, &opened(second).replica)
            .replicas
            .0
            .remove(1),
    );
    for r in &mut config.replicas.0 {
        r.replication_endpoint.clear();
        r.service_endpoint.clear();
    }
    config
}

async fn reload((mut store, executor, _): Member, node: NodeInstance) {
    executor.close(WAIT).await.unwrap();
    let mut model = StandbyDiscovery::load(
        &NodeInstance {
            instance: node.instance + 1,
            ..node
        },
        executor.fm_session(),
        NodeDescription::default(),
        &mut store,
        Settings::default(),
    )
    .await
    .unwrap();
    assert!(storage_load::start(&mut model, false).is_empty());
    let report = model.take_report(0).unwrap().unwrap();
    let info = &report.replicas.0[0];
    assert_eq!(info.replicas.0.len(), 3);
    assert_eq!(info.replicas.0[0].description.node.id, node.id);
    assert_eq!(
        info.replicas.0[0].description.state,
        NativeReplicaState::StandBy
    );
    assert!(info
        .replicas
        .0
        .iter()
        .all(|r| r.description.replication_endpoint.is_empty()));
    store.close().await.unwrap();
}

#[tokio::test]
async fn both_copies_and_both_activation_commits_precede_end_and_stable_reload() {
    let a = primary().await;
    let b = owner(1).await;
    let c = owner(2).await;
    let primary = &a.1;
    let first = start_copy(primary, &b.1, 1).await;
    let second = start_copy(primary, &c.1, 2).await;
    let request = intent(primary, &first, &second);
    run(primary, completion(primary, &second, 0)).await;
    effects(primary);
    assert_eq!(
        run(primary, reconfigure(request.clone())).await,
        Disposition::IgnoredStale
    );
    assert!(state(primary).persisted_membership().is_none());
    run(primary, completion(primary, &first, 0)).await;
    effects(primary);
    let mut changed = request.clone();
    changed.replicas.0[2].instance += 1;
    assert_eq!(
        run(primary, reconfigure(changed)).await,
        Disposition::IgnoredStale
    );
    let actions = committed(primary, &a.2, reconfigure(request.clone()), false).await;
    let catchup = configured(&actions);
    assert_eq!(catchup.flags, NativeProxyFlags::CATCH_UP);
    assert!(catchup
        .replicas
        .0
        .iter()
        .all(|r| !r.replication_endpoint.is_empty()));
    let actions = committed(
        primary,
        &a.2,
        Command::CompleteConfiguration(Box::new(catchup)),
        false,
    )
    .await;
    assert_eq!(actions.len(), 2);
    for (i, member) in [(2, &c), (1, &b)] {
        let Effect::PeerActivate { target, body } = &actions[i - 1] else {
            panic!("expected activation");
        };
        assert_eq!(*target, nodes()[i]);
        let send = |body| Command::Activate {
            source: admission().local_node,
            generation: generation_header(7),
            body,
        };
        let mut foreign = body.clone();
        foreign.configuration.replicas.0[3 - i].node.instance += 1;
        assert_eq!(
            run(&member.1, send(foreign)).await,
            Disposition::IgnoredStale
        );
        let update = committed(&member.1, &member.2, send(body.clone()), false).await;
        let role = configured(&update);
        let reply = committed(
            &member.1,
            &member.2,
            Command::CompleteConfiguration(Box::new(role)),
            false,
        )
        .await;
        let [Effect::PeerActivateReply { body, .. }] = &reply[..] else {
            panic!("missing activation ACK");
        };
        let ack = Command::ActivateReply {
            source: target.clone(),
            generation: generation_header(7),
            body: body.clone(),
        };
        let next = committed(primary, &a.2, ack, false).await;
        if i == 2 {
            assert!(
                matches!(&next[..], [Effect::PeerActivate { target, .. }] if *target == nodes()[1])
            );
        } else {
            let end = configured(&next);
            assert_eq!(end.flags, NativeProxyFlags::END_RECONFIGURATION);
            let done = committed(
                primary,
                &a.2,
                Command::CompleteConfiguration(Box::new(end)),
                false,
            )
            .await;
            assert!(
                matches!(&done[..], [Effect::DoReconfigurationReply(r)] if r.replicas.0.len() == 3)
            );
            run(primary, reconfigure(request.clone())).await;
            assert_eq!(effects(primary), done);
        }
    }
    let stable = state(primary);
    assert!(stable.persisted_membership().is_some());
    assert_eq!(
        stable.persisted_membership(),
        state(&b.1).persisted_membership()
    );
    assert_eq!(
        stable.persisted_membership(),
        state(&c.1).persisted_membership()
    );
    for (member, node) in [a, b, c].into_iter().zip(nodes()) {
        reload(member, node).await;
    }
}

#[tokio::test]
async fn refresh_retries_only_the_second_idle_and_does_not_admit_an_interrupted_build() {
    let (mut store, primary, _) = primary().await;
    let b = owner(1).await;
    let c = owner(2).await;
    let first = start_copy(&primary, &b.1, 1).await;
    let second = start_copy(&primary, &c.1, 2).await;
    for add in [&first, &second] {
        run(
            &primary,
            completion(&primary, add, 0x8007_1bfd_u32 as i32 as i64),
        )
        .await;
    }
    run(&primary, fm_add_idle(second.clone())).await;
    let refresh = configured(&effects(&primary));
    assert_eq!(
        run(&primary, fm_add_idle(first.clone())).await,
        Disposition::IgnoredPending
    );
    run(&primary, Command::CompleteConfiguration(Box::new(refresh))).await;
    assert!(effects(&primary).is_empty());
    assert!(state(&primary)
        .remote_idle(&first.replica.node)
        .unwrap()
        .build
        .is_some());
    assert!(state(&primary)
        .remote_idle(&second.replica.node)
        .unwrap()
        .build
        .is_none());
    run(&primary, fm_add_idle(second.clone())).await;
    assert!(
        matches!(&effects(&primary)[..], [Effect::BuildIdle { replica, .. }] if replica.node == second.replica.node)
    );
    primary.close(WAIT).await.unwrap();
    assert!(matches!(
        storage_load::load(&mut store, 21).await,
        Err(Failure::Unsupported(_))
    ));
    store.close().await.unwrap();
    finish(&b.0, &b.1).await;
    finish(&c.0, &c.1).await;
}
