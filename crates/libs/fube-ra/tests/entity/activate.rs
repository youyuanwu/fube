//! OpenSF ReconfigurationAgent.cpp:2245-2319,2683-2735.
use super::*;

fn activate(configuration: Configuration) -> Command {
    Command::Activate {
        body: Box::new(Activate {
            configuration,
            deactivation: Default::default(),
        }),
        source: peer_source(),
        generation: generation_header(7),
    }
}

#[tokio::test]
async fn activate_does_not_create_or_reopen_and_waits_for_the_closed_epoch_commit() {
    let (store, executor, hooks) = setup(WAIT).await;
    executor.bind_peer(peer_source()).unwrap();
    let request = peer_request();
    let mut config = deactivate::request(&request.replica.0, false).configuration;
    config.unit.target = 1;
    config.unit.minimum = 1;
    assert_eq!(
        run(&executor, activate(config.clone())).await,
        Disposition::IgnoredStale
    );
    assert!(executor.entity_ids().is_empty());
    run(&executor, primary_delete(request.replica.0, false)).await;
    effects(&executor);
    let old = state(&executor);
    let (entered, release) = hooks.pause(true);
    let ticket = executor.submit(activate(config.clone())).unwrap();
    entered.await.unwrap();
    assert!(effects(&executor).is_empty());
    assert_eq!(state(&executor), old);
    release.send(()).unwrap();
    assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
    assert_eq!(state(&executor), old);
    assert!(effects(&executor).is_empty());
    run(&executor, activate(config.clone())).await;
    let mut expected = (*old).clone();
    Arc::make_mut(&mut expected.body).unit.current = config.unit.current;
    assert_eq!(*state(&executor), expected);
    let identity = Replica {
        node: admission().local_node,
        id: old.body.replica.id,
        instance: config.replicas.0[1].instance,
        ..Default::default()
    };
    assert!(matches!(effects(&executor).as_slice(),
        [Effect::PeerActivateReply { target, body }]
        if *target == peer_source() && body.unit == expected.body.unit
            && body.replica == identity && body.error == 0));
    config.unit.current.configuration += 1;
    config.replicas.0[1].id += 1;
    run(&executor, activate(config.clone())).await;
    Arc::make_mut(&mut expected.body).unit.current = config.unit.current;
    assert_eq!(*state(&executor), expected);
    assert!(effects(&executor).is_empty());
    finish(&store, &executor).await;
}

#[tokio::test]
async fn identity_only_activation_ack_requires_pending_secondary_and_preserves_endpoints() {
    let (store, executor, _) = setup(WAIT).await;
    let config = built_fm_idle(&executor).await;
    run(&executor, reconfigure(config.clone())).await;
    let catchup = configured(&effects(&executor));
    let target = &config.replicas.0[1];
    let reply = ActivateReply {
        unit: config.unit.clone(),
        replica: Replica {
            node: target.node.clone(),
            id: target.id,
            instance: target.instance,
            ..Default::default()
        },
        error: 0,
    };
    let ack = |body| Command::ActivateReply {
        source: target.node.clone(),
        generation: generation_header(7),
        body: Box::new(body),
    };
    assert_eq!(
        run(&executor, ack(reply.clone())).await,
        Disposition::IgnoredStale
    );
    run(&executor, Command::CompleteConfiguration(Box::new(catchup))).await;
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::PeerActivate { .. }]
    ));
    for bad in 0..4 {
        let mut stale = reply.clone();
        match bad {
            0 => stale.replica.instance -= 1,
            1 => stale.unit.current.configuration += 1,
            2 => stale.replica.replication_endpoint = "foreign".into(),
            _ => stale.error = -1,
        }
        assert_eq!(run(&executor, ack(stale)).await, Disposition::IgnoredStale);
        assert!(effects(&executor).is_empty());
    }
    assert_eq!(run(&executor, ack(reply)).await, Disposition::Applied);
    let end = configured(&effects(&executor));
    assert_eq!(end.flags, NativeProxyFlags::END_RECONFIGURATION);
    assert_eq!(end.replicas.0[1], *target);
    finish(&store, &executor).await;
}
