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

// OpenSF Test.StateMachine.Reconfiguration.cpp:148-164.
#[tokio::test]
async fn pending_idle_activation_redirects_only_after_the_new_coordinator_commits() {
    let (store, executor, hooks) = setup(Duration::from_millis(100)).await;
    let mut first = configured_survivor_activation(&executor, 3, 2, 3).await;
    first.configuration.replicas.0[2].previous_role = NativeReplicaRole::Secondary;
    run(
        &executor,
        Command::Activate {
            body: Box::new(first),
            source: peer_source(),
            generation: generation_header(7),
        },
    )
    .await;
    let old = configured(&effects(&executor));
    let original = state(&executor);
    let mut next = original.configuration.clone().unwrap();
    next.unit.current.configuration += 0x1_0000_0001;
    let candidate = next.replicas.0[2].node.clone();
    next.replicas.0[0].current_role = NativeReplicaRole::Secondary;
    next.replicas.0[0].up = false;
    next.replicas.0[0].state = NativeReplicaState::Dropped;
    next.replicas.0[2].current_role = NativeReplicaRole::Primary;
    next.replicas.0[2].service_endpoint = "tcp://promoted".into();
    let query = || Command::GetLsn {
        source: candidate.clone(),
        generation: generation_header(7),
        body: Box::new(AddInstance {
            unit: next.unit.clone(),
            replica: next.replicas.0[1].clone(),
            service: next.service.clone(),
        }),
    };
    let mut history = ReplicaDeactivationInfo {
        epoch: next.unit.current,
        catchup_lsn: 8,
    };
    history.epoch.configuration -= 1;
    let retry = |source, configuration| Command::Activate {
        source,
        generation: generation_header(7),
        body: Box::new(Activate {
            configuration,
            deactivation: history.clone(),
        }),
    };
    let redirect = || retry(candidate.clone(), next.clone());
    run(&executor, query()).await;
    let status = status_completion(&effects(&executor));
    assert_eq!(status.unit, next.unit);
    assert_eq!(status.local.previous_role, NativeReplicaRole::Idle);
    assert_eq!(
        run(
            &executor,
            Command::CompleteConfiguration(Box::new(old.clone()))
        )
        .await,
        Disposition::IgnoredStale
    );
    assert!(effects(&executor).is_empty());
    run(&executor, Command::CompleteStatus(Box::new(status.clone()))).await;
    assert!(matches!(effects(&executor).as_slice(),
        [Effect::PeerGetLsnReply { target, body }] if *target == candidate
        && body.deactivation == original.peer_creation.as_ref().unwrap().deactivation));
    let queried = state(&executor);
    let mut forged = next.clone();
    forged.replicas.0[2].instance += 1;
    for invalid in [
        retry(peer_source(), next.clone()),
        retry(candidate.clone(), forged),
    ] {
        assert!(executor.submit(invalid).unwrap().wait(WAIT).await.is_err());
    }
    let (entered, release) = hooks.pause(true);
    let ticket = executor.submit(redirect()).unwrap();
    entered.await.unwrap();
    release.send(()).unwrap();
    assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
    assert_eq!(state(&executor), queried);
    assert!(effects(&executor).is_empty());
    let (entered, release) = hooks.pause(false);
    let ticket = executor.submit(redirect()).unwrap();
    entered.await.unwrap();
    assert_eq!(state(&executor), queried);
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    ticket.resolve(WAIT).await.unwrap();
    let completion = configured(&effects(&executor));
    assert_eq!(completion.unit, next.unit);
    assert_eq!(completion.replicas, old.replicas);
    assert_eq!(completion.local, old.local);
    let pending = state(&executor);
    assert_eq!(pending.primary_deactivation, Some((history.epoch, 8)));
    assert_eq!(pending.peer_creation, original.peer_creation);
    assert!(pending.progress_query.is_none());
    for late in [
        Command::CompleteConfiguration(Box::new(old)),
        Command::CompleteStatus(Box::new(status)),
        query(),
        activate(original.configuration.clone().unwrap()),
        retry(peer_source(), next.clone()),
    ] {
        assert_eq!(run(&executor, late).await, Disposition::IgnoredStale);
    }
    assert!(effects(&executor).is_empty());
    run(&executor, redirect()).await;
    assert_eq!(configured(&effects(&executor)).unit, next.unit);
    let (entered, release) = hooks.pause(false);
    let ticket = executor
        .submit(Command::CompleteConfiguration(Box::new(completion)))
        .unwrap();
    entered.await.unwrap();
    assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
    assert_eq!(state(&executor), pending);
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    ticket.resolve(WAIT).await.unwrap();
    let reply = effects(&executor);
    assert!(
        matches!(reply.as_slice(), [Effect::PeerActivateReply { target, body }]
        if *target == candidate && body.unit.current == next.unit.current
        && body.unit.previous == Epoch::default() && body.replica.id == original.body.replica.id)
    );
    let complete = state(&executor);
    assert_eq!(complete.runtime, original.runtime);
    assert_eq!(complete.usage, original.usage);
    assert_eq!(
        complete.configuration.as_ref().unwrap().replicas.0[2].current_role,
        NativeReplicaRole::Primary
    );
    run(&executor, redirect()).await;
    assert_eq!(effects(&executor), reply);
    finish(&store, &executor).await;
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
