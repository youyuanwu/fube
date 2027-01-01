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

fn successor(intent: &Configuration) -> Configuration {
    let mut next = down(intent, true);
    next.replicas.0[2].instance += 1;
    next.replicas.0[2].replication_endpoint.clear();
    next
}

#[tokio::test]
async fn newer_dropped_instance_retires_old_progress_but_not_the_quorum_slot() {
    let (store, executor, hooks) = setup(WAIT).await;
    let intent = start(&executor, 4).await;
    run(&executor, progress(&executor, &intent, 2, 11)).await;
    effects(&executor);
    run(&executor, reconfigure(down(&intent, false))).await;
    effects(&executor);
    let before = state(&executor);
    let update = successor(&intent);
    for invalid in 0..7 {
        let mut bad = update.clone();
        let r = &mut bad.replicas.0[2];
        match invalid {
            0 => r.node.instance += 1,
            1 => r.id += 5,
            2 => r.up = true,
            3 => r.state = NativeReplicaState::Ready,
            4 => r.current_role = NativeReplicaRole::None,
            5 => r.version.instance += 1,
            _ => r.replication_endpoint = "tcp://foreign".into(),
        }
        assert!(executor
            .submit(reconfigure(bad))
            .unwrap()
            .wait(WAIT)
            .await
            .is_err());
    }
    assert_eq!(state(&executor), before);
    let (entered, release) = hooks.pause(true);
    let ticket = executor.submit(reconfigure(update.clone())).unwrap();
    entered.await.unwrap();
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
    assert_eq!(state(&executor), before);
    run(&executor, reconfigure(update.clone())).await;
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::PeerGetLsn { target, .. }]
            if *target == intent.replicas.0[3].node)
    );
    assert_eq!(
        run(&executor, reconfigure(intent.clone())).await,
        Disposition::IgnoredStale
    );
    assert_eq!(
        run(&executor, progress(&executor, &intent, 2, 12)).await,
        Disposition::IgnoredStale
    );
    assert!(effects(&executor).is_empty());
    run(&executor, progress(&executor, &intent, 3, 8)).await;
    let actions = effects(&executor);
    let rap = configured(&actions);
    let dropped = &rap.replicas.0[2];
    assert_eq!(dropped.instance, update.replicas.0[2].instance);
    assert_eq!((dropped.first_lsn, dropped.last_lsn), (0, 11));
    assert!(!dropped.up && dropped.state == NativeReplicaState::Dropped);
    assert_eq!(rap.replicas.0.len(), 4);
    assert_eq!(dropped.previous_role, NativeReplicaRole::Secondary);
    assert_eq!(dropped.current_role, NativeReplicaRole::Secondary);
    let writes = operations(&hooks);
    run(&executor, reconfigure(update)).await;
    assert_eq!(effects(&executor), actions);
    assert_eq!(operations(&hooks), writes);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn newer_dropped_instance_resolves_forced_restart_without_reusing_its_catchup() {
    let (store, executor, _) = setup(WAIT).await;
    let intent = start(&executor, 4).await;
    executor
        .config()
        .set_node(NodeProperty::RemoteReplicaProgressQueryWaitTicks, 0);
    run(&executor, progress(&executor, &intent, 3, 8)).await;
    let actions = effects(&executor);
    assert!(matches!(&actions[1], Effect::PeerDeactivate { body, .. } if body.force));
    let mut old = configured(&actions);
    old.local.service_endpoint = "127.0.0.1:12349".into();
    let next = successor(&intent);
    run(&executor, reconfigure(next.clone())).await;
    let refreshed = effects(&executor);
    assert_eq!(refreshed.len(), 1);
    let mut fresh = configured(&refreshed);
    assert_eq!(fresh.replicas.0[2], next.replicas.0[2]);
    assert_eq!(
        run(&executor, ack(&intent, 2, false)).await,
        Disposition::IgnoredStale
    );
    assert_eq!(
        run(&executor, Command::CompleteConfiguration(Box::new(old))).await,
        Disposition::IgnoredStale
    );
    assert!(effects(&executor).is_empty());
    fresh.local.service_endpoint = "127.0.0.1:12349".into();
    run(&executor, Command::CompleteConfiguration(Box::new(fresh))).await;
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::PeerDeactivate { body, target }]
            if !body.force && *target == intent.replicas.0[3].node)
    );
    finish(&store, &executor).await;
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

pub(super) async fn promote_three(executor: &Executor) {
    let intent = start(executor, 3).await;
    run(executor, progress(executor, &intent, 2, 8)).await;
    let mut catchup = configured(&effects(executor));
    catchup.local.service_endpoint = "127.0.0.1:12349".into();
    run(executor, Command::CompleteConfiguration(Box::new(catchup))).await;
    for activate in [false, true] {
        effects(executor);
        run(executor, ack(&intent, 2, activate)).await;
    }
    let end = configured(&effects(executor));
    assert_eq!(end.flags, NativeProxyFlags::END_RECONFIGURATION);
    run(executor, Command::CompleteConfiguration(Box::new(end))).await;
    assert!(matches!(
        effects(executor).as_slice(),
        [Effect::DoReconfigurationReply(_)]
    ));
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
async fn data_loss_report_and_declaration_use_the_committed_successor() {
    let (store, executor, _) = setup(WAIT).await;
    let intent = start(&executor, 3).await;
    run(&executor, reconfigure(down(&intent, false))).await;
    assert!(effects(&executor).is_empty());
    let mut next = successor(&intent);
    run(&executor, reconfigure(next.clone())).await;
    let report = effects(&executor);
    assert!(matches!(report.as_slice(), [Effect::DataLossReport(body)]
        if body.replicas.0[1].instance == next.replicas.0[2].instance
            && body.replicas.0[1].state == NativeReplicaState::Dropped));
    assert_eq!(
        run(&executor, reconfigure(intent)).await,
        Disposition::IgnoredStale
    );
    next.unit.current.data_loss += 1;
    next.replicas.0[2].current_role = NativeReplicaRole::None;
    let mut stale = next.clone();
    stale.replicas.0[2].instance -= 1;
    assert!(executor
        .submit(reconfigure(stale))
        .unwrap()
        .wait(WAIT)
        .await
        .is_err());
    run(&executor, Command::RetryConfiguration(next.unit.id.clone())).await;
    assert_eq!(effects(&executor), report);
    run(&executor, reconfigure(next.clone())).await;
    assert_eq!(status_completion(&effects(&executor)).unit, next.unit);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn uncertain_loss_fences_the_original_end_reply_until_the_new_vector_commits() {
    for replace in [false, true] {
        uncertain_end_update(replace).await;
    }
}

async fn uncertain_end_update(replace: bool) {
    let (store, executor, hooks) = setup(Duration::from_millis(100)).await;
    let intent = start(&executor, 4).await;
    let mut end = configured(&reach(&executor, &intent, SwapStage::End).await);
    let mut next = down(&intent, false);
    if replace {
        run(&executor, reconfigure(next)).await;
        end = configured(&effects(&executor));
        next = successor(&intent);
    }
    let before = state(&executor);
    let (entered, release) = hooks.pause(false);
    let update = executor.submit(reconfigure(next.clone())).unwrap();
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
        if *flags == NativeProxyFlags::END_RECONFIGURATION && !body.replicas.0[2].up
            && body.replicas.0[2].instance == next.replicas.0[2].instance)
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
