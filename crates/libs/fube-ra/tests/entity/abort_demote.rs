//! OpenSF Test.StateMachine.DoReconfiguration.cpp:167-182,235-270.
use super::*;
use fube_core::protocol::DEMOTE_COMPLETED;
use NativeReplicaRole::{Primary, Secondary};

fn intents(mut active: Configuration, target: &NodeInstance) -> (Configuration, Configuration) {
    active.unit.previous = active.unit.current;
    active.unit.current.configuration += 0x1_0000_0001;
    for r in &mut active.replicas.0 {
        r.previous_role = r.current_role;
        r.current_role = if r.node == *target {
            Primary
        } else {
            Secondary
        };
    }
    let mut restore = active.clone();
    restore.unit.current.configuration += 0x1_0000_0001;
    for r in &mut restore.replicas.0 {
        r.current_role = r.previous_role;
        r.up = r.node != *target;
    }
    (active, restore)
}

fn cancelled(actions: &[Effect], error: i64) -> Command {
    let [Effect::CancelCatchupReplicaSet { body, .. }] = actions else {
        panic!("expected cancellation, got {actions:?}")
    };
    Command::CompleteCancelCatchup(Box::new(ConfigurationCompletion {
        unit: body.unit.clone(),
        local: body.replica.clone(),
        replicas: fubst::serde::ObjectArray(vec![]),
        flags: NativeProxyFlags::NONE,
        error,
    }))
}

#[tokio::test]
async fn uncertain_abort_keeps_the_demoting_epoch_private_and_serializes_late_success() {
    let (store, executor, hooks) = setup(Duration::from_millis(100)).await;
    let active = built_fm_idle(&executor).await;
    complete_primary_activation(&executor, &active).await;
    let (swap, restore) = intents(active, &peer_source());
    run(&executor, reconfigure(swap)).await;
    let mut demote = configured(&effects(&executor));
    demote.local.first_lsn = 1;
    demote.local.last_lsn = 8;
    demote.local.service_endpoint.clear();
    let before = state(&executor);
    let (entered, release) = hooks.pause(false);
    let ticket = executor.submit(reconfigure(restore)).unwrap();
    entered.await.unwrap();
    let late = executor
        .submit(Command::CompleteConfiguration(Box::new(demote)))
        .unwrap();
    assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
    assert_eq!(state(&executor), before);
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    ticket.resolve(WAIT).await.unwrap();
    assert_eq!(late.wait(WAIT).await, Ok(Disposition::IgnoredStale));
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::CancelCatchupReplicaSet { .. }]
    ));
    finish(&store, &executor).await;
}

#[tokio::test]
async fn completed_demotion_requires_both_read_quorums_before_returning_to_primary() {
    let (store, executor, _) = setup(WAIT).await;
    let active = built_three_idles(&executor).await;
    complete_primary_activation(&executor, &active).await;
    let (swap, restore) = intents(active, &peer_source());
    run(&executor, reconfigure(swap)).await;
    let mut demote = configured(&effects(&executor));
    demote.local.first_lsn = 1;
    demote.local.last_lsn = 8;
    demote.local.service_endpoint.clear();
    run(&executor, Command::CompleteConfiguration(Box::new(demote))).await;
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::PeerContinueSwap { .. }]
    ));
    run(&executor, reconfigure(restore.clone())).await;
    let out = effects(&executor);
    let survivor = restore
        .replicas
        .0
        .iter()
        .find(|r| r.up && r.current_role == Secondary)
        .unwrap();
    assert!(matches!(&out[1..], [Effect::PeerGetLsn { target, .. }] if *target == survivor.node));
    run(
        &executor,
        Command::CompleteStatus(Box::new(status_completion(&out))),
    )
    .await;
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::PeerGetLsn { .. }]
    ));
    let history = ReplicaDeactivationInfo {
        epoch: restore.unit.previous,
        catchup_lsn: 1,
    };
    let down = restore.replicas.0.iter().find(|r| !r.up).unwrap();
    assert_eq!(
        run(
            &executor,
            failover_progress(&restore, down, history.clone(), 8)
        )
        .await,
        Disposition::IgnoredStale
    );
    assert!(effects(&executor).is_empty());
    run(&executor, failover_progress(&restore, survivor, history, 8)).await;
    let catchup = configured(&effects(&executor));
    assert_eq!(catchup.flags, NativeProxyFlags::CATCH_UP);
    assert_eq!(catchup.replicas.0.len(), 3);
    assert_eq!(catchup.replicas.0.iter().filter(|r| r.up).count(), 2);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn cancelled_return_keeps_history_and_waits_for_the_up_secondary_before_end() {
    let (store, executor, _) = setup(WAIT).await;
    let active = built_three_idles(&executor).await;
    complete_primary_activation(&executor, &active).await;
    let history = state(&executor).primary_deactivation.unwrap();
    let (swap, restore) = intents(active, &peer_source());
    run(&executor, reconfigure(swap)).await;
    effects(&executor);
    run(&executor, reconfigure(restore.clone())).await;
    run(&executor, cancelled(&effects(&executor), 0)).await;
    assert!(effects(&executor).is_empty());
    run(&executor, reconfigure(restore.clone())).await;
    let catchup = configured(&effects(&executor));
    assert_eq!((catchup.local.first_lsn, catchup.local.last_lsn), (-1, -1));
    run(&executor, Command::CompleteConfiguration(Box::new(catchup))).await;
    let [Effect::PeerDeactivate { target, body }]: [Effect; 1] =
        effects(&executor).try_into().unwrap()
    else {
        panic!("missing survivor Deactivate")
    };
    assert_eq!(
        (body.deactivation.epoch, body.deactivation.catchup_lsn),
        history
    );
    let remote = restore
        .replicas
        .0
        .iter()
        .find(|r| r.node == target)
        .unwrap();
    assert!(remote.up && remote.current_role == Secondary);
    run(
        &executor,
        Command::DeactivateReply {
            source: target.clone(),
            generation: generation_header(7),
            body: Box::new(DeactivateReply {
                unit: restore.unit.clone(),
                replica: Replica {
                    node: target.clone(),
                    id: remote.id,
                    instance: remote.instance,
                    ..Default::default()
                },
                error: 0,
            }),
        },
    )
    .await;
    let [Effect::PeerActivate { body, .. }]: [Effect; 1] = effects(&executor).try_into().unwrap()
    else {
        panic!("missing survivor Activate")
    };
    let mut unit = body.configuration.unit.clone();
    unit.previous = Epoch::default();
    let mut replica = body
        .configuration
        .replicas
        .0
        .iter()
        .find(|r| r.node == target)
        .unwrap()
        .clone();
    replica.previous_role = NativeReplicaRole::None;
    run(
        &executor,
        Command::ActivateReply {
            source: target,
            generation: generation_header(7),
            body: Box::new(ActivateReply {
                unit,
                replica,
                error: 0,
            }),
        },
    )
    .await;
    let end = configured(&effects(&executor));
    assert_eq!(end.flags, NativeProxyFlags::END_RECONFIGURATION);
    assert_eq!(end.replicas.0.len(), 3);
    run(&executor, Command::CompleteConfiguration(Box::new(end))).await;
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::DoReconfigurationReply(_)]
    ));
    assert_eq!(state(&executor).primary_deactivation, Some(history));
    finish(&store, &executor).await;
}

#[tokio::test]
async fn returning_primary_can_force_restart_the_unchanged_secondary_without_updating_history() {
    let (store, executor, _) = setup(WAIT).await;
    active_configured_survivor(&executor, 3, 2).await;
    let before = state(&executor);
    let active = before.configuration.clone().unwrap();
    let (_, mut restore) = intents(active.clone(), &active.replicas.0[2].node);
    for r in &mut restore.replicas.0 {
        r.previous_role = NativeReplicaRole::None;
    }
    run(
        &executor,
        Command::Deactivate {
            source: peer_source(),
            generation: generation_header(7),
            body: Box::new(Deactivate {
                configuration: restore,
                force: true,
                deactivation: ReplicaDeactivationInfo::default(),
            }),
        },
    )
    .await;
    assert_eq!(state(&executor).phase, Phase::Closing);
    assert_eq!(
        state(&executor).primary_deactivation,
        before.primary_deactivation
    );
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::Close { .. }]
    ));
    finish(&store, &executor).await;
}

#[tokio::test]
async fn unchanged_secondary_accepts_return_only_from_its_primary_with_original_membership() {
    for queried in [false, true] {
        let (store, executor, _) = setup(WAIT).await;
        active_configured_survivor(&executor, 3, 2).await;
        let active = state(&executor).configuration.clone().unwrap();
        let (_, restore) = intents(active.clone(), &active.replicas.0[2].node);
        if queried {
            run(
                &executor,
                Command::GetLsn {
                    source: peer_source(),
                    generation: generation_header(7),
                    body: Box::new(AddInstance {
                        unit: restore.unit.clone(),
                        replica: restore.replicas.0[1].clone(),
                        service: restore.service.clone(),
                    }),
                },
            )
            .await;
            let status = status_completion(&effects(&executor));
            run(&executor, Command::CompleteStatus(Box::new(status))).await;
            assert!(matches!(
                effects(&executor).as_slice(),
                [Effect::PeerGetLsnReply { .. }]
            ));
        }
        let history = if queried {
            ReplicaDeactivationInfo {
                epoch: restore.unit.current,
                catchup_lsn: 8,
            }
        } else {
            state(&executor)
                .peer_creation
                .as_ref()
                .unwrap()
                .deactivation
                .clone()
        };
        let deactivate = |configuration| Command::Deactivate {
            source: peer_source(),
            generation: generation_header(7),
            body: Box::new(Deactivate {
                configuration,
                force: false,
                deactivation: history.clone(),
            }),
        };
        let mut forged = restore.clone();
        forged.replicas.0[2].instance += 1;
        assert!(executor
            .submit(deactivate(forged))
            .unwrap()
            .wait(WAIT)
            .await
            .is_err());
        assert!(effects(&executor).is_empty());
        run(&executor, deactivate(restore.clone())).await;
        assert!(
            matches!(effects(&executor).as_slice(), [Effect::PeerDeactivateReply { target, .. }]
            if *target == peer_source())
        );
        run(
            &executor,
            Command::Activate {
                source: peer_source(),
                generation: generation_header(7),
                body: Box::new(Activate {
                    configuration: restore.clone(),
                    deactivation: history.clone(),
                }),
            },
        )
        .await;
        let mut ack = configured(&effects(&executor));
        if queried {
            ack.local.first_lsn = 1;
            ack.local.last_lsn = 8;
        }
        run(&executor, Command::CompleteConfiguration(Box::new(ack))).await;
        assert!(
            matches!(effects(&executor).as_slice(), [Effect::PeerActivateReply { target, .. }]
            if *target == peer_source())
        );
        assert_eq!(
            run(&executor, deactivate(restore)).await,
            Disposition::IgnoredStale
        );
        assert!(effects(&executor).is_empty());
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn abort_retries_the_original_epoch_and_only_resumes_on_new_fm_intent() {
    for outcome in [0, DEMOTE_COMPLETED] {
        let (store, executor, hooks) = setup(WAIT).await;
        let active = built_fm_idle(&executor).await;
        complete_primary_activation(&executor, &active).await;
        let (swap, restore) = intents(active, &peer_source());
        run(&executor, reconfigure(swap.clone())).await;
        let demote = configured(&effects(&executor));
        let before = state(&executor);
        let mut wrong = restore.clone();
        wrong.replicas.0[1].instance += 1;
        assert!(executor
            .submit(reconfigure(wrong))
            .unwrap()
            .wait(WAIT)
            .await
            .is_err());
        assert_eq!(
            run(&executor, reconfigure_at(restore.clone(), 6)).await,
            Disposition::IgnoredStale
        );
        let (entered, release) = hooks.pause(true);
        let ticket = executor.submit(reconfigure(restore.clone())).unwrap();
        entered.await.unwrap();
        assert_eq!(state(&executor), before);
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
        assert_eq!(state(&executor), before);
        assert!(effects(&executor).is_empty());
        run(&executor, reconfigure(restore.clone())).await;
        let cancel = effects(&executor);
        assert!(
            matches!(cancel.as_slice(), [Effect::CancelCatchupReplicaSet { body, registration }]
            if body.unit == swap.unit && Some(registration) == before.runtime.as_ref())
        );
        capture_committed_lfum(&executor, &swap, Epoch::default(), true).await;
        for config in [&swap, &restore] {
            assert_eq!(
                run(&executor, reconfigure(config.clone())).await,
                Disposition::IgnoredPending
            );
        }
        assert_eq!(
            run(&executor, Command::CompleteConfiguration(Box::new(demote))).await,
            Disposition::IgnoredStale
        );
        for invalid in 0..4 {
            let Command::CompleteCancelCatchup(mut event) = cancelled(&cancel, outcome) else {
                unreachable!()
            };
            match invalid {
                0 => event.unit = restore.unit.clone(),
                1 => event.local.instance -= 1,
                2 => event.flags = NativeProxyFlags::CATCH_UP,
                _ => event.replicas.0.push(event.local.clone()),
            }
            assert_eq!(
                run(&executor, Command::CompleteCancelCatchup(event)).await,
                Disposition::IgnoredStale
            );
        }
        run(&executor, cancelled(&cancel, -99)).await;
        assert_eq!(state(&executor).swap.as_ref().unwrap().error, -99);
        assert!(effects(&executor).is_empty());
        run(&executor, Command::RetryConfiguration(swap.unit.id.clone())).await;
        assert_eq!(effects(&executor), cancel);
        let (entered, release) = hooks.pause(false);
        let ticket = executor.submit(cancelled(&cancel, outcome)).unwrap();
        entered.await.unwrap();
        assert_eq!(
            state(&executor).swap.as_ref().unwrap().stage,
            SwapStage::AbortDemote
        );
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        ticket.wait(WAIT).await.unwrap();
        let stopped = state(&executor);
        assert_eq!(stopped.body.unit, swap.unit);
        assert_eq!(stopped.usage, before.usage);
        assert_eq!(stopped.runtime, before.runtime);
        assert_eq!(stopped.primary_deactivation, before.primary_deactivation);
        assert_eq!(
            stopped.body.replica.current_role,
            if outcome == 0 { Primary } else { Secondary }
        );
        assert_eq!(
            run(&executor, cancelled(&cancel, 0)).await,
            Disposition::IgnoredStale
        );
        assert_eq!(
            run(&executor, Command::RetryConfiguration(swap.unit.id.clone())).await,
            Disposition::IgnoredStale
        );
        assert!(effects(&executor).is_empty());
        let replay = run(&executor, reconfigure(swap.clone())).await;
        if outcome == DEMOTE_COMPLETED {
            assert_eq!(replay, Disposition::Applied);
            assert!(
                matches!(effects(&executor).as_slice(), [Effect::PeerContinueSwap { body, target }]
                if *target == peer_source() && body.configuration == swap
                    && (1..i64::MAX).contains(&body.phase0_duration))
            );
        } else {
            assert_eq!(replay, Disposition::IgnoredStale);
            assert!(effects(&executor).is_empty());
        }
        run(&executor, reconfigure(restore.clone())).await;
        if outcome == DEMOTE_COMPLETED {
            let status = status_completion(&effects(&executor));
            assert_eq!(status.unit, restore.unit);
            run(&executor, Command::CompleteStatus(Box::new(status))).await;
        }
        let mut catchup = configured(&effects(&executor));
        assert_eq!(catchup.unit, restore.unit);
        assert_eq!(catchup.flags, NativeProxyFlags::CATCH_UP);
        assert!(!catchup.replicas.0[1].up);
        assert_eq!(catchup.replicas.0[1].current_role, Secondary);
        catchup.local.service_endpoint = "tcp://return".into();
        run(&executor, Command::CompleteConfiguration(Box::new(catchup))).await;
        let end = configured(&effects(&executor));
        assert_eq!(end.flags, NativeProxyFlags::END_RECONFIGURATION);
        run(&executor, Command::CompleteConfiguration(Box::new(end))).await;
        let reply = effects(&executor);
        assert!(
            matches!(reply.as_slice(), [Effect::DoReconfigurationReply(body)]
            if body.unit.current == restore.unit.current && body.unit.previous == Epoch::default()
            && body.replicas.0.len() == 2 && !body.replicas.0[1].up)
        );
        run(&executor, reconfigure(restore)).await;
        assert_eq!(effects(&executor), reply);
        finish(&store, &executor).await;
    }
}
