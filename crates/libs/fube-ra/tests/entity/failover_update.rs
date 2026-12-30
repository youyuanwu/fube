//! FailoverUnit.cpp:1440-1505,1691-1728,2178-2203,2968-3008.
use super::data_loss::{deactivate_ack, identity_reply};
use super::*;

async fn start(executor: &Executor, target: i32) -> Configuration {
    active_configured_survivor(executor, target, 2).await;
    let intent = failover_configuration(&state(executor), &admission().local_node);
    run(executor, reconfigure(intent.clone())).await;
    let status = status_completion(&effects(executor));
    run(executor, Command::CompleteStatus(Box::new(status))).await;
    effects(executor);
    intent
}

fn progress(executor: &Executor, intent: &Configuration, index: usize, last: i64) -> Command {
    let history = state(executor)
        .peer_creation
        .as_ref()
        .unwrap()
        .deactivation
        .clone();
    failover_progress(intent, &intent.replicas.0[index], history, last)
}

fn down(intent: &Configuration, dropped: bool) -> Configuration {
    let mut next = intent.clone();
    next.replicas.0[2].up = false;
    if dropped {
        next.replicas.0[2].state = NativeReplicaState::Dropped;
    }
    next
}

#[tokio::test]
async fn down_before_progress_stops_queries_but_only_dropped_can_resolve_loss() {
    let (store, executor, hooks) = setup(WAIT).await;
    let intent = start(&executor, 3).await;
    let update = down(&intent, true);
    let before = state(&executor);
    for invalid in 0..5 {
        let mut bad = update.clone();
        match invalid {
            0 => bad.unit.current.configuration += 1,
            1 => bad.replicas.0[2].instance += 1,
            2 => bad.replicas.0[2].current_role = NativeReplicaRole::None,
            3 => bad.replicas.0[1].up = false,
            _ => bad.service.update_version += 1,
        }
        assert!(executor
            .submit(reconfigure(bad))
            .unwrap()
            .wait(WAIT)
            .await
            .is_err());
    }
    assert_eq!(state(&executor), before);
    run(&executor, reconfigure(update.clone())).await;
    let waiting = state(&executor);
    let s = waiting.swap.as_ref().unwrap();
    assert_eq!(s.stage, SwapStage::GetLsn);
    assert!(!s.body.replicas.0[2].up);
    assert_eq!(s.body.replicas.0[2].state, NativeReplicaState::Ready);
    assert_eq!(
        run(&executor, progress(&executor, &intent, 2, 10)).await,
        Disposition::IgnoredStale
    );
    run(&executor, reconfigure(intent.clone())).await;
    run(
        &executor,
        Command::RetryConfiguration(intent.unit.id.clone()),
    )
    .await;
    assert_eq!(state(&executor), waiting);
    assert!(effects(&executor).is_empty());
    let (entered, release) = hooks.pause(true);
    let ticket = executor.submit(reconfigure(update.clone())).unwrap();
    entered.await.unwrap();
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
    assert_eq!(state(&executor), waiting);
    run(&executor, reconfigure(update.clone())).await;
    let report = effects(&executor);
    assert!(matches!(report.as_slice(), [Effect::DataLossReport(body)]
        if body.replicas.0[1].state == NativeReplicaState::Dropped));
    let writes = operations(&hooks);
    run(&executor, reconfigure(update)).await;
    assert_eq!(effects(&executor), report);
    assert_eq!(operations(&hooks), writes);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn completed_progress_survives_down_but_only_an_up_replica_can_be_selected() {
    for highest in [8, 11] {
        let (store, executor, _) = setup(WAIT).await;
        let intent = start(&executor, 4).await;
        run(&executor, progress(&executor, &intent, 2, highest)).await;
        effects(&executor);
        run(&executor, reconfigure(down(&intent, false))).await;
        assert!(
            matches!(effects(&executor).as_slice(), [Effect::PeerGetLsn { target, .. }]
            if *target == intent.replicas.0[3].node)
        );
        run(&executor, progress(&executor, &intent, 3, 8)).await;
        if highest > 8 {
            assert!(effects(&executor).is_empty());
            assert_eq!(
                state(&executor).swap.as_ref().unwrap().stage,
                SwapStage::GetLsn
            );
            run(&executor, reconfigure(down(&intent, true))).await;
        }
        let catchup = configured(&effects(&executor));
        let member = &catchup.replicas.0[2];
        assert!(!member.up);
        assert_eq!(member.state == NativeReplicaState::Dropped, highest > 8);
        assert_eq!(member.previous_role, NativeReplicaRole::Secondary);
        assert_eq!(member.current_role, NativeReplicaRole::Secondary);
        assert_eq!(catchup.local.node, admission().local_node);
        finish(&store, &executor).await;
    }
}

fn ack(intent: &Configuration, index: usize, activate: bool) -> Command {
    let reply = identity_reply(intent, &intent.replicas.0[index]);
    if activate {
        Command::ActivateReply {
            source: reply.replica.node.clone(),
            generation: generation_header(7),
            body: Box::new(reply),
        }
    } else {
        deactivate_ack(reply)
    }
}

async fn reach(executor: &Executor, intent: &Configuration, stage: SwapStage) -> Vec<Effect> {
    for i in [2, 3] {
        effects(executor);
        run(executor, progress(executor, intent, i, 8)).await;
    }
    let work = effects(executor);
    if stage == SwapStage::Catchup {
        return work;
    }
    let mut catchup = configured(&work);
    catchup.local.service_endpoint = "127.0.0.1:12349".into();
    run(executor, Command::CompleteConfiguration(Box::new(catchup))).await;
    for (phase, activate) in [(SwapStage::Deactivate, false), (SwapStage::Activate, true)] {
        if stage == phase {
            break;
        }
        for i in [2, 3] {
            effects(executor);
            run(executor, ack(intent, i, activate)).await;
        }
    }
    effects(executor)
}

#[tokio::test]
async fn uncertain_loss_fences_the_original_end_reply_until_the_new_vector_commits() {
    let (store, executor, hooks) = setup(Duration::from_millis(100)).await;
    let intent = start(&executor, 4).await;
    let end = configured(&reach(&executor, &intent, SwapStage::End).await);
    let before = state(&executor);
    let (entered, release) = hooks.pause(false);
    let update = executor.submit(reconfigure(down(&intent, false))).unwrap();
    entered.await.unwrap();
    let late = executor
        .submit(Command::CompleteConfiguration(Box::new(end)))
        .unwrap();
    assert_eq!(update.wait(WAIT).await, Err(Failure::Unknown));
    assert_eq!(state(&executor), before);
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    update.resolve(WAIT).await.unwrap();
    assert_eq!(late.wait(WAIT).await, Ok(Disposition::IgnoredStale));
    let actions = effects(&executor);
    assert!(
        matches!(actions.as_slice(), [Effect::UpdateConfiguration { flags, body, .. }]
        if *flags == NativeProxyFlags::END_RECONFIGURATION && !body.replicas.0[2].up)
    );
    finish(&store, &executor).await;
}

#[tokio::test]
async fn same_epoch_loss_refreshes_rap_without_completing_the_wrong_phase() {
    use SwapStage::*;
    for stage in [Catchup, Deactivate, Activate, End] {
        let (store, executor, hooks) = setup(WAIT).await;
        let intent = start(&executor, 4).await;
        let original = reach(&executor, &intent, stage).await;
        let before = state(&executor);
        assert_eq!(before.swap.as_ref().unwrap().stage, stage);
        let update = down(&intent, false);
        let (entered, release) = hooks.pause(true);
        let ticket = executor.submit(reconfigure(update.clone())).unwrap();
        entered.await.unwrap();
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
        assert_eq!(state(&executor), before);
        run(&executor, reconfigure(update.clone())).await;
        let refreshed = effects(&executor);
        let mut rap = configured(&refreshed);
        assert!(!rap.replicas.0[2].up);
        assert!(rap.replicas.0[3].up);
        assert_eq!(rap.unit, intent.unit);
        assert_eq!(
            rap.flags,
            match stage {
                Catchup => NativeProxyFlags::CATCH_UP,
                End => NativeProxyFlags::END_RECONFIGURATION,
                _ => NativeProxyFlags::NONE,
            }
        );
        let writes = operations(&hooks);
        for request in [&intent, &update] {
            run(&executor, reconfigure(request.clone())).await;
            assert_eq!(effects(&executor), refreshed);
        }
        assert_eq!(operations(&hooks), writes);
        if matches!(stage, Catchup | End) {
            let old = configured(&original);
            assert_eq!(
                run(&executor, Command::CompleteConfiguration(Box::new(old))).await,
                Disposition::IgnoredStale
            );
        } else {
            assert_eq!(
                run(&executor, ack(&intent, 2, stage == Activate)).await,
                Disposition::IgnoredStale
            );
            let mut failure = rap.clone();
            failure.error = -7;
            run(&executor, Command::CompleteConfiguration(Box::new(failure))).await;
            run(
                &executor,
                Command::RetryConfiguration(intent.unit.id.clone()),
            )
            .await;
            assert_eq!(effects(&executor), refreshed);
        }
        if stage == Catchup {
            rap.local.service_endpoint = "127.0.0.1:12349".into();
            let mut overlap = rap.clone();
            overlap.flags = NativeProxyFlags::NONE;
            assert_eq!(
                run(&executor, Command::CompleteConfiguration(Box::new(overlap))).await,
                Disposition::IgnoredStale
            );
        }
        if stage != End {
            run(&executor, Command::CompleteConfiguration(Box::new(rap))).await;
            if matches!(stage, Deactivate | Activate) {
                assert!(effects(&executor).is_empty());
                assert_eq!(state(&executor).swap.as_ref().unwrap().stage, stage);
                run(
                    &executor,
                    Command::RetryConfiguration(intent.unit.id.clone()),
                )
                .await;
            }
            if stage != Activate {
                assert!(
                    matches!(effects(&executor).as_slice(), [Effect::PeerDeactivate { target, body }]
                    if *target == intent.replicas.0[3].node && !body.configuration.replicas.0[2].up)
                );
                run(&executor, ack(&intent, 3, false)).await;
            }
            assert!(
                matches!(effects(&executor).as_slice(), [Effect::PeerActivate { target, body }]
                if *target == intent.replicas.0[3].node && !body.configuration.replicas.0[2].up)
            );
            run(&executor, ack(&intent, 3, true)).await;
            rap = configured(&effects(&executor));
        }
        assert_eq!(rap.flags, NativeProxyFlags::END_RECONFIGURATION);
        assert!(!rap.replicas.0[2].up);
        run(&executor, Command::CompleteConfiguration(Box::new(rap))).await;
        let result = effects(&executor);
        assert!(
            matches!(result.as_slice(), [Effect::DoReconfigurationReply(reply)]
            if reply.replicas.0.iter().any(|r| r.node == intent.replicas.0[2].node && !r.up))
        );
        for replay in [update, down(&intent, true)] {
            run(&executor, reconfigure(replay)).await;
            assert_eq!(effects(&executor), result);
        }
        finish(&store, &executor).await;
    }
}
