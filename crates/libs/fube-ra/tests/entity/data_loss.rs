//! FailoverUnit.cpp:2968-3089,3470-3484,3774,4138-4151.
use super::*;

#[path = "data_loss/survivors.rs"]
mod survivors;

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

pub(super) fn identity_reply(intent: &Configuration, member: &Replica) -> AddInstanceReply {
    AddInstanceReply {
        unit: intent.unit.clone(),
        replica: Replica {
            node: member.node.clone(),
            id: member.id,
            instance: member.instance,
            ..Default::default()
        },
        error: 0,
    }
}

pub(super) fn deactivate_ack(reply: DeactivateReply) -> Command {
    Command::DeactivateReply {
        source: reply.replica.node.clone(),
        generation: generation_header(7),
        body: Box::new(reply),
    }
}

// FailoverUnit.cpp:1128-1170,1596-1609,2275-2350,2566-2593,3130-3186.
#[tokio::test]
async fn quorate_failover_fences_restarting_secondaries_until_dropped() {
    for case in ["missing", "timeout", "behind", "no-log"] {
        let (store, executor, hooks) = setup(Duration::from_millis(100)).await;
        active_configured_survivor(&executor, 4, 2).await;
        let original = state(&executor);
        let intent = failover_configuration(&original, &admission().local_node);
        let restart = &intent.replicas.0[2];
        let healthy = &intent.replicas.0[3];
        let history = original
            .peer_creation
            .as_ref()
            .unwrap()
            .deactivation
            .clone();
        let retry = || Command::RetryConfiguration(intent.unit.id.clone());
        run(&executor, reconfigure(intent.clone())).await;
        let mut status = status_completion(&effects(&executor));
        status.local.first_lsn = if case == "no-log" { 0 } else { 7 };
        run(&executor, Command::CompleteStatus(Box::new(status))).await;
        effects(&executor);
        let progress = |member, last| failover_progress(&intent, member, history.clone(), last);
        match case {
            "missing" => {
                run(&executor, resolved(&intent, false)).await;
                assert_eq!(
                    run(&executor, progress(restart, 8)).await,
                    Disposition::IgnoredStale
                );
                effects(&executor);
                run(&executor, retry()).await;
                assert!(matches!(effects(&executor).as_slice(),
                    [Effect::PeerGetLsn { target, .. }] if *target == healthy.node));
            }
            "timeout" => {
                run(&executor, progress(healthy, 8)).await;
                executor
                    .config()
                    .set_node(NodeProperty::RemoteReplicaProgressQueryWaitTicks, 0);
            }
            _ => {
                run(&executor, progress(restart, 5)).await;
            }
        }
        effects(&executor);
        let advance = || {
            if case == "timeout" {
                return retry();
            }
            // Keep the local candidate preferable. A tie with more history
            // on the peer would redirect instead of entering catch-up.
            let mut reply = progress(healthy, if case == "behind" { 6 } else { 8 });
            if case == "no-log" {
                let Command::GetLsnReply { body, .. } = &mut reply else {
                    unreachable!()
                };
                body.replica.replica.first_lsn = 0;
            }
            reply
        };
        let waiting = state(&executor);
        let (entered, release) = hooks.pause(true);
        let ticket = executor.submit(advance()).unwrap();
        entered.await.unwrap();
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
        assert_eq!(state(&executor), waiting);
        run(&executor, advance()).await;
        let actions = effects(&executor);
        let mut catchup = configured(&actions);
        assert_eq!(catchup.flags, NativeProxyFlags::CATCH_UP);
        let down = catchup_replica(&actions, &restart.node);
        assert!(!down.up);
        assert_eq!(down.previous_role, NativeReplicaRole::Secondary);
        assert_eq!(down.current_role, NativeReplicaRole::Secondary);
        assert_eq!(down.state, NativeReplicaState::Ready);
        assert!(
            matches!(&actions[1..], [Effect::PeerDeactivate { target, body }]
            if *target == restart.node && body.force
                && body.deactivation == ReplicaDeactivationInfo::default()
                && body.configuration.replicas.0.iter().all(|r| r.previous_role == NativeReplicaRole::None))
        );
        let force = actions[1].clone();
        assert_eq!(
            run(&executor, progress(restart, 8)).await,
            Disposition::IgnoredStale
        );
        run(&executor, retry()).await;
        assert_eq!(effects(&executor), actions);
        let ack = || deactivate_ack(identity_reply(&intent, restart));
        let mut stale = identity_reply(&intent, restart);
        stale.replica.instance += 1;
        assert_eq!(
            run(&executor, deactivate_ack(stale)).await,
            Disposition::IgnoredStale
        );
        if case == "timeout" {
            run(&executor, ack()).await;
            assert_eq!(effects(&executor), actions[..1]);
        }
        catchup.local.service_endpoint = "127.0.0.1:23456".into();
        run(&executor, Command::CompleteConfiguration(Box::new(catchup))).await;
        let phase3 = effects(&executor);
        assert!(matches!(&phase3[0], Effect::PeerDeactivate { target, body }
            if !body.force && *target == healthy.node));
        assert_eq!(phase3.contains(&force), case != "timeout");
        if case == "behind" {
            run(&executor, ack()).await;
            assert!(
                matches!(effects(&executor).as_slice(), [Effect::PeerDeactivate { target, body }]
                if *target == healthy.node && !body.force)
            );
        }
        run(&executor, deactivate_ack(identity_reply(&intent, healthy))).await;
        let phase4 = effects(&executor);
        assert!(
            matches!(&phase4[0], Effect::PeerActivate { target, .. } if *target == healthy.node)
        );
        let pending = matches!(case, "missing" | "no-log");
        assert_eq!(phase4.contains(&force), pending);
        let activate = |member: &Replica| Command::ActivateReply {
            source: member.node.clone(),
            generation: generation_header(7),
            body: Box::new(identity_reply(&intent, member)),
        };
        assert_eq!(
            run(&executor, activate(restart)).await,
            Disposition::IgnoredStale
        );
        run(&executor, activate(healthy)).await;
        let mut confirmed = intent.clone();
        confirmed.replicas.0[2].up = false;
        confirmed.replicas.0[2].state = NativeReplicaState::Dropped;
        if pending {
            assert_eq!(effects(&executor), vec![force]);
            let before = state(&executor);
            let mut bad = confirmed.clone();
            bad.replicas.0[3].instance += 1;
            assert!(executor
                .submit(reconfigure(bad))
                .unwrap()
                .wait(WAIT)
                .await
                .is_err());
            assert_eq!(state(&executor), before);
            let (entered, release) = hooks.pause(false);
            let ticket = executor
                .submit(if case == "missing" {
                    reconfigure(confirmed.clone())
                } else {
                    ack()
                })
                .unwrap();
            entered.await.unwrap();
            if case == "no-log" {
                assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
            }
            assert_eq!(state(&executor), before);
            assert!(effects(&executor).is_empty());
            release.send(()).unwrap();
            ticket.resolve(WAIT).await.unwrap();
        }
        let end = configured(&effects(&executor));
        assert_eq!(end.flags, NativeProxyFlags::END_RECONFIGURATION);
        if case == "no-log" {
            // An unknown write fences new store admission even after resolution.
            assert!(end.replicas.0.iter().any(|r| r.node == restart.node
                && !r.up
                && r.state == NativeReplicaState::Dropped));
            finish(&store, &executor).await;
            continue;
        }
        run(&executor, Command::CompleteConfiguration(Box::new(end))).await;
        let result = effects(&executor);
        assert!(
            matches!(result.as_slice(), [Effect::DoReconfigurationReply(reply)]
            if reply.replicas.0.len() == 3 && reply.replicas.0.iter().any(|r|
                r.node == restart.node && !r.up && r.state == NativeReplicaState::Dropped
                    && r.current_role == NativeReplicaRole::Secondary))
        );
        assert_eq!(run(&executor, ack()).await, Disposition::IgnoredStale);
        run(&executor, reconfigure(confirmed)).await;
        assert_eq!(effects(&executor), result);
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn survivor_replays_deactivation_when_another_secondary_drops_before_retry() {
    let (store, executor, hooks) = setup(WAIT).await;
    active_configured_survivor(&executor, 4, 2).await;
    let original = state(&executor);
    let source = original.configuration.as_ref().unwrap().replicas.0[2]
        .node
        .clone();
    let mut intent = failover_configuration(&original, &source);
    run(
        &executor,
        Command::GetLsn {
            source: source.clone(),
            generation: generation_header(7),
            body: Box::new(AddInstance {
                unit: intent.unit.clone(),
                service: intent.service.clone(),
                replica: intent.replicas.0[1].clone(),
            }),
        },
    )
    .await;
    let status = status_completion(&effects(&executor));
    run(&executor, Command::CompleteStatus(Box::new(status))).await;
    effects(&executor);
    let deactivate = |configuration: &Configuration| Command::Deactivate {
        source: source.clone(),
        generation: generation_header(7),
        body: Box::new(Deactivate {
            configuration: configuration.clone(),
            force: false,
            deactivation: ReplicaDeactivationInfo {
                epoch: configuration.unit.current,
                catchup_lsn: 8,
            },
        }),
    };
    run(&executor, deactivate(&intent)).await;
    let ack = effects(&executor);
    assert!(matches!(
        ack.as_slice(),
        [Effect::PeerDeactivateReply { .. }]
    ));
    let writes = operations(&hooks);
    intent.replicas.0[3].up = false;
    intent.replicas.0[3].state = NativeReplicaState::Dropped;
    run(&executor, deactivate(&intent)).await;
    assert_eq!(effects(&executor), ack);
    intent.replicas.0[1].up = false;
    intent.replicas.0[1].state = NativeReplicaState::Dropped;
    assert_eq!(
        run(&executor, deactivate(&intent)).await,
        Disposition::IgnoredStale
    );
    assert!(effects(&executor).is_empty());
    assert_eq!(operations(&hooks), writes);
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
