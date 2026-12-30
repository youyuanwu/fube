use super::*;

async fn promoted(timeout: Duration) -> (Store, Executor, Arc<Hooks>, AddReplica) {
    let (store, executor, hooks, intent) = fault::promotion_with_target(timeout, 2).await;
    run(&executor, reconfigure(intent)).await;
    effects(&executor);
    let local = state(&executor);
    let mut progress = ConfigurationCompletion {
        unit: local.body.unit.clone(),
        local: local.body.replica.clone(),
        replicas: Default::default(),
        flags: NativeProxyFlags::NONE,
        error: 0,
    };
    progress.local.first_lsn = 1;
    progress.local.last_lsn = 42;
    run(
        &executor,
        Command::CompleteStandbyStatus(Box::new(progress)),
    )
    .await;
    for _ in 0..2 {
        let mut reply = configured(&effects(&executor));
        let mut premature = fm_idle_request(&state(&executor));
        premature.replica.first_lsn = -1;
        premature.replica.last_lsn = -1;
        assert_eq!(
            run(&executor, fm_add_idle(premature)).await,
            Disposition::IgnoredStale
        );
        reply.local.service_endpoint = "promoted".into();
        run(&executor, Command::CompleteConfiguration(Box::new(reply))).await;
    }
    assert!(matches!(
        &effects(&executor)[..],
        [Effect::DoReconfigurationReply(_)]
    ));
    let mut add = fm_idle_request(&state(&executor));
    add.replica.first_lsn = -1;
    add.replica.last_lsn = -1;
    (store, executor, hooks, add)
}

fn opened(add: &AddReplica) -> CreateReplicaReply {
    let mut replica = add.replica.clone();
    replica.replication_endpoint = "idle".into();
    CreateReplicaReply {
        unit: add.unit.clone(),
        replica,
        error: 0,
    }
}

fn completion(executor: &Executor, add: &AddReplica, error: i64) -> Command {
    Command::CompleteBuild(Box::new(BuildCompletion {
        unit: add.unit.clone(),
        local: state(executor).body.replica.clone(),
        remote: opened(add).replica,
        error,
        detail: ProxyErrorDetail::default(),
    }))
}

#[tokio::test]
async fn persisted_idle_creation_copy_and_ready_are_separate_commits() {
    let (store, executor, hooks, add) = promoted(Duration::from_millis(75)).await;
    let mut changed = add.clone();
    changed.replica.node.instance += 1;
    assert!(executor
        .submit(fm_add_idle(changed))
        .unwrap()
        .wait(WAIT)
        .await
        .is_err());
    assert!(effects(&executor).is_empty());
    let mut result = None;
    for (i, command) in [
        fm_add_idle(add.clone()),
        peer_opened(opened(&add)),
        completion(&executor, &add, 0),
    ]
    .into_iter()
    .enumerate()
    {
        let prior = state(&executor);
        let (entered, release) = hooks.pause(false);
        let ticket = executor.submit(command).unwrap();
        tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
        if i == 2 {
            assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
            assert!(executor.snapshot([1; 16]).fenced);
        }
        assert_eq!(state(&executor), prior);
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        ticket.resolve(WAIT).await.unwrap();
        let actions = effects(&executor);
        match (i, &actions[..]) {
            (0, [Effect::PeerCreateReplica { body, .. }]) => {
                assert_eq!(body.deactivation.catchup_lsn, 42);
                assert_eq!(body.deactivation.epoch, add.unit.current);
            }
            (1, [Effect::BuildIdle { replica, .. }]) => assert_eq!(**replica, opened(&add).replica),
            (2, [Effect::AddReplicaReply(reply)]) => {
                assert_eq!(reply.replica.state, NativeReplicaState::Ready);
                assert_eq!(reply.replica.current_role, NativeReplicaRole::Idle);
                result = Some(actions);
            }
            _ => panic!("unexpected build stage {i}: {actions:?}"),
        }
    }
    let writes = operations(&hooks);
    run(&executor, fm_add_idle(add)).await;
    assert_eq!(effects(&executor), result.unwrap());
    assert_eq!(operations(&hooks), writes);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn persisted_build_failure_waits_for_fm_and_already_exists_requires_refresh() {
    let (store, executor, _, add) = promoted(WAIT).await;
    run(&executor, fm_add_idle(add.clone())).await;
    effects(&executor);
    run(&executor, peer_opened(opened(&add))).await;
    assert!(matches!(
        &effects(&executor)[..],
        [Effect::BuildIdle { .. }]
    ));
    for error in [-1, 0x8007_1bfd_u32 as i32 as i64] {
        run(&executor, completion(&executor, &add, error)).await;
        run(&executor, peer_opened(opened(&add))).await;
        run(&executor, completion(&executor, &add, 0)).await;
        assert!(effects(&executor).is_empty());
        assert!(!state(&executor).remote_idle(&peer_source()).unwrap().ready);
        run(&executor, fm_add_idle(add.clone())).await;
        if error != -1 {
            let refresh = configured(&effects(&executor));
            assert!(refresh.flags.is_empty());
            assert_eq!(refresh.replicas.0.len(), 1);
            assert_eq!(refresh.replicas.0[0], state(&executor).body.replica);
            run(&executor, Command::CompleteConfiguration(Box::new(refresh))).await;
            assert!(effects(&executor).is_empty());
            run(&executor, fm_add_idle(add.clone())).await;
        }
        assert!(matches!(
            &effects(&executor)[..],
            [Effect::BuildIdle { .. }]
        ));
    }
    run(&executor, completion(&executor, &add, 0)).await;
    assert!(matches!(
        &effects(&executor)[..],
        [Effect::AddReplicaReply(_)]
    ));
    finish(&store, &executor).await;
}
