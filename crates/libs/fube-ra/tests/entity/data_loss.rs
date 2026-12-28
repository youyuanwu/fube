//! FailoverUnit.cpp:2968-3089,3470-3484,3774,4138-4151.
use super::*;

fn resolved(intent: &Configuration, closed: bool) -> Command {
    let member = &intent.replicas.0[2];
    let mut reply = GetLsnReply::default();
    reply.replica.unit = intent.unit.clone();
    reply.replica.replica = Replica {
        node: member.node.clone(),
        id: member.id,
        instance: member.instance,
        ..Default::default()
    };
    if closed {
        reply.replica.replica.state = NativeReplicaState::Dropped;
        reply.replica.unit.previous = Epoch::default();
    } else {
        reply.replica.error = GET_LSN_NOT_FOUND;
    }
    Command::GetLsnReply {
        source: member.node.clone(),
        generation: generation_header(7),
        body: Box::new(reply),
    }
}

#[tokio::test]
async fn only_resolved_loss_reports_and_only_committed_fm_version_advance_retires_it() {
    for closed in [false, true] {
        let (store, executor, hooks) = setup(WAIT).await;
        active_configured_survivor(&executor, 3, 2).await;
        let original = state(&executor);
        let intent = failover_configuration(&original, &admission().local_node);
        run(&executor, reconfigure(intent.clone())).await;
        let status = status_completion(&effects(&executor));
        run(&executor, Command::CompleteStatus(Box::new(status.clone()))).await;
        effects(&executor);
        executor
            .config()
            .set_node(NodeProperty::RemoteReplicaProgressQueryWaitTicks, 0);
        let retry = || Command::RetryConfiguration(intent.unit.id.clone());
        run(&executor, retry()).await;
        assert!(matches!(
            effects(&executor).as_slice(),
            [Effect::PeerGetLsn { .. }]
        ));
        let waiting = state(&executor);
        let (entered, release) = hooks.pause(true);
        let ticket = executor.submit(resolved(&intent, closed)).unwrap();
        entered.await.unwrap();
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
        assert_eq!(state(&executor), waiting);
        assert!(effects(&executor).is_empty());
        run(&executor, resolved(&intent, closed)).await;
        let report = effects(&executor);
        let [Effect::DataLossReport(body)] = report.as_slice() else {
            panic!("expected only a report")
        };
        assert_eq!(body.unit, intent.unit);
        assert_eq!(body.replicas.0.len(), 2);
        let remote = &body.replicas.0[1];
        assert_eq!(remote.id, intent.replicas.0[2].id);
        assert_eq!(remote.previous_role, NativeReplicaRole::None);
        assert_eq!(remote.up, !closed);
        assert_eq!(remote.state == NativeReplicaState::Dropped, closed);
        if !closed {
            assert_eq!((remote.first_lsn, remote.last_lsn), (-2, -2));
        }
        let reporting = state(&executor);
        let writes = operations(&hooks);
        for command in [retry(), reconfigure(intent.clone())] {
            run(&executor, command).await;
            assert_eq!(effects(&executor), report);
        }
        assert_eq!(operations(&hooks), writes);
        assert_eq!(
            run(&executor, Command::CompleteStatus(Box::new(status.clone()))).await,
            Disposition::IgnoredStale
        );
        let mut same_version = intent.clone();
        same_version.unit.current.configuration += 1;
        assert_eq!(
            run(&executor, reconfigure(same_version)).await,
            Disposition::IgnoredPending
        );
        let mut declared = intent.clone();
        declared.unit.current.data_loss += 100;
        let mut foreign = declared.clone();
        foreign.replicas.0[2].instance += 1;
        assert!(executor
            .submit(reconfigure(foreign))
            .unwrap()
            .wait(WAIT)
            .await
            .is_err());
        assert_eq!(
            run(&executor, reconfigure_at(declared.clone(), 6)).await,
            Disposition::IgnoredStale
        );
        assert_eq!(state(&executor), reporting);
        assert!(effects(&executor).is_empty());
        if closed {
            declared.replicas.0[2].up = false;
            declared.replicas.0[2].state = NativeReplicaState::Dropped;
            declared.replicas.0[2].current_role = NativeReplicaRole::None;
        }
        let (entered, release) = hooks.pause(true);
        let ticket = executor.submit(reconfigure(declared.clone())).unwrap();
        entered.await.unwrap();
        assert_eq!(state(&executor), reporting);
        release.send(()).unwrap();
        assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
        run(&executor, retry()).await;
        assert_eq!(effects(&executor), report);
        run(&executor, reconfigure(declared.clone())).await;
        let out = effects(&executor);
        if closed {
            let fresh = status_completion(&out);
            assert_eq!(fresh.unit, declared.unit);
            assert_eq!(
                run(&executor, Command::CompleteStatus(Box::new(status))).await,
                Disposition::IgnoredStale
            );
            run(&executor, Command::CompleteStatus(Box::new(fresh))).await;
            assert_eq!(
                configured(&effects(&executor)).flags,
                NativeProxyFlags::CATCH_UP
            );
        } else {
            assert!(out.is_empty());
            assert_eq!(
                state(&executor).swap.as_ref().unwrap().stage,
                SwapStage::DataLossDeclared
            );
        }
        assert_eq!(
            run(&executor, reconfigure(intent.clone())).await,
            Disposition::IgnoredStale
        );
        run(&executor, retry()).await;
        assert!(!effects(&executor)
            .iter()
            .any(|e| matches!(e, Effect::DataLossReport(_))));
        assert_eq!(state(&executor).runtime, original.runtime);
        assert_eq!(state(&executor).usage, original.usage);
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn unknown_store_outcome_cannot_publish_a_data_loss_report_early() {
    let (store, executor, hooks) = setup(Duration::from_millis(100)).await;
    active_configured_survivor(&executor, 3, 2).await;
    let mut intent = failover_configuration(&state(&executor), &admission().local_node);
    intent.replicas.0[2].up = false;
    intent.replicas.0[2].state = NativeReplicaState::Dropped;
    run(&executor, reconfigure(intent)).await;
    let status = status_completion(&effects(&executor));
    let (entered, release) = hooks.pause(false);
    let ticket = executor
        .submit(Command::CompleteStatus(Box::new(status)))
        .unwrap();
    entered.await.unwrap();
    assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
    assert_eq!(
        state(&executor).swap.as_ref().unwrap().stage,
        SwapStage::GetLsn
    );
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    ticket.resolve(WAIT).await.unwrap();
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::DataLossReport(_)]
    ));
    finish(&store, &executor).await;
}

#[tokio::test]
async fn quorate_failover_requeries_unknown_member_without_reporting_or_granting_a_vote() {
    let (store, executor, _) = setup(WAIT).await;
    active_configured_survivor(&executor, 4, 2).await;
    let original = state(&executor);
    let intent = failover_configuration(&original, &admission().local_node);
    run(&executor, reconfigure(intent.clone())).await;
    let status = status_completion(&effects(&executor));
    run(&executor, Command::CompleteStatus(Box::new(status))).await;
    effects(&executor);
    run(&executor, resolved(&intent, false)).await;
    effects(&executor);
    let history = original
        .peer_creation
        .as_ref()
        .unwrap()
        .deactivation
        .clone();
    run(
        &executor,
        failover_progress(&intent, &intent.replicas.0[3], history.clone(), 8),
    )
    .await;
    assert!(effects(&executor).is_empty());
    executor
        .config()
        .set_node(NodeProperty::RemoteReplicaProgressQueryWaitTicks, 0);
    run(
        &executor,
        Command::RetryConfiguration(intent.unit.id.clone()),
    )
    .await;
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::PeerGetLsn { target, .. }]
        if *target == intent.replicas.0[2].node)
    );
    run(
        &executor,
        failover_progress(&intent, &intent.replicas.0[2], history, 8),
    )
    .await;
    assert_eq!(
        configured(&effects(&executor)).flags,
        NativeProxyFlags::CATCH_UP
    );
    finish(&store, &executor).await;
}

#[tokio::test]
async fn down_ready_member_is_still_waiting_even_after_the_progress_timeout() {
    let (store, executor, _) = setup(WAIT).await;
    active_configured_survivor(&executor, 3, 2).await;
    let mut intent = failover_configuration(&state(&executor), &admission().local_node);
    intent.replicas.0[2].up = false;
    run(&executor, reconfigure(intent.clone())).await;
    let status = status_completion(&effects(&executor));
    run(&executor, Command::CompleteStatus(Box::new(status))).await;
    executor
        .config()
        .set_node(NodeProperty::RemoteReplicaProgressQueryWaitTicks, 0);
    run(&executor, Command::RetryConfiguration(intent.unit.id)).await;
    assert!(effects(&executor).is_empty());
    assert_eq!(
        state(&executor).swap.as_ref().unwrap().stage,
        SwapStage::GetLsn
    );
    finish(&store, &executor).await;
}
