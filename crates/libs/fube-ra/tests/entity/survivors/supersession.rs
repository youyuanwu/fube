//! ReconfigurationTask.cpp:325-354; FailoverUnit.cpp:624-643,1729-1752,3427-3440.
use super::*;
use NativeReplicaRole::{Primary, Secondary};

fn replacement(first: &Configuration, candidate: &NodeInstance) -> Configuration {
    let mut next = first.clone();
    next.unit.current.configuration += 0x1_0000_0001;
    for r in &mut next.replicas.0 {
        if r.current_role == Primary {
            r.current_role = Secondary;
            r.up = false;
            r.state = NativeReplicaState::Dropped;
        } else if r.node == *candidate {
            r.current_role = Primary;
        }
    }
    next
}

async fn interrupt(
    executor: &Executor,
    first: &Configuration,
    stage: SwapStage,
) -> Option<ConfigurationCompletion> {
    let source = first.replicas.0[3].node.clone();
    let owner = state(executor);
    run(
        executor,
        Command::GetLsn {
            source: source.clone(),
            generation: generation_header(7),
            body: Box::new(GetLsn {
                unit: first.unit.clone(),
                service: first.service.clone(),
                replica: Replica {
                    node: owner.body.replica.node.clone(),
                    id: owner.body.replica.id,
                    instance: owner.body.replica.instance,
                    ..Default::default()
                },
            }),
        },
    )
    .await;
    let status = status_completion(&effects(executor));
    run(executor, Command::CompleteStatus(Box::new(status))).await;
    effects(executor);
    if stage == SwapStage::GetLsn {
        return None;
    }
    let history = ReplicaDeactivationInfo {
        epoch: first.unit.current,
        catchup_lsn: 8,
    };
    run(
        executor,
        Command::Deactivate {
            source: source.clone(),
            generation: generation_header(7),
            body: Box::new(Deactivate {
                configuration: first.clone(),
                deactivation: history.clone(),
                force: false,
            }),
        },
    )
    .await;
    assert!(matches!(
        effects(executor).as_slice(),
        [Effect::PeerDeactivateReply { .. }]
    ));
    if stage == SwapStage::Deactivated {
        return None;
    }
    run(
        executor,
        Command::Activate {
            source,
            generation: generation_header(7),
            body: Box::new(Activate {
                configuration: first.clone(),
                deactivation: history,
            }),
        },
    )
    .await;
    let mut completion = configured(&effects(executor));
    completion.local.first_lsn = 1;
    completion.local.last_lsn = 8;
    if stage == SwapStage::Complete {
        run(
            executor,
            Command::CompleteConfiguration(Box::new(completion.clone())),
        )
        .await;
        assert!(matches!(
            effects(executor).as_slice(),
            [Effect::PeerActivateReply { .. }]
        ));
        assert_eq!(
            state(executor)
                .configuration
                .as_ref()
                .unwrap()
                .replicas
                .0
                .len(),
            3
        );
    }
    Some(completion)
}

#[tokio::test]
async fn failed_candidate_keeps_original_pc_and_cc_across_partial_activation() {
    use SwapStage::{Complete, Deactivated, Secondary};
    for (local_stage, peer_stage) in [
        (Deactivated, Secondary),
        (Secondary, Complete),
        (Complete, Deactivated),
    ] {
        let (store, candidate, hooks) = setup(WAIT).await;
        let (peer_store, peer) = open_survivor(&candidate, 4, 2, 0).await;
        let active = state(&candidate);
        let first = failover_configuration(
            &active,
            &active.configuration.as_ref().unwrap().replicas.0[3].node,
        );
        let late_local = interrupt(&candidate, &first, local_stage).await;
        let late_peer = interrupt(&peer, &first, peer_stage).await;
        let next = replacement(&first, &admission().local_node);
        let before = state(&candidate);
        for invalid in 0..5 {
            let mut bad = next.clone();
            match invalid {
                0 => bad.replicas.0[3].current_role = NativeReplicaRole::None,
                1 => bad.replicas.0[3].up = true,
                2 => bad.replicas.0[2].instance += 1,
                3 => bad.replicas.0[0].previous_role = NativeReplicaRole::None,
                _ => bad.unit.current.data_loss += 1,
            }
            assert!(candidate
                .submit(reconfigure(bad))
                .unwrap()
                .wait(WAIT)
                .await
                .is_err());
        }
        assert_eq!(state(&candidate), before);
        let (entered, release) = hooks.pause(true);
        let ticket = candidate.submit(reconfigure(next.clone())).unwrap();
        entered.await.unwrap();
        assert!(effects(&candidate).is_empty());
        release.send(()).unwrap();
        assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
        assert_eq!(state(&candidate), before);
        run(&candidate, reconfigure(next.clone())).await;
        let queries = effects(&candidate);
        let pending = state(&candidate);
        assert_eq!(pending.body.unit.previous, first.unit.previous);
        assert_eq!(pending.primary_deactivation, Some((first.unit.current, 8)));
        assert!(pending.intermediate_configuration.is_none());
        assert_eq!(pending.runtime, active.runtime);
        assert_eq!(pending.usage, active.usage);
        if let Some(old) = late_local {
            assert_eq!(
                run(&candidate, Command::CompleteConfiguration(Box::new(old))).await,
                Disposition::IgnoredStale
            );
        }
        let reply = query_pair(&candidate, &peer, &queries).await;
        assert_eq!(reply.deactivation.epoch, first.unit.current);
        assert_eq!(reply.replica.unit, next.unit);
        assert_eq!(
            state(&peer).swap.as_ref().unwrap().stage,
            SwapStage::Superseded
        );
        if let Some(old) = late_peer {
            assert_eq!(
                run(&peer, Command::CompleteConfiguration(Box::new(old))).await,
                Disposition::IgnoredStale
            );
        }
        assert!(effects(&peer).is_empty());
        let mut future = reply.clone();
        future.deactivation.epoch = next.unit.current;
        assert_eq!(
            run(&candidate, progress(future)).await,
            Disposition::IgnoredStale
        );
        run(&candidate, progress(reply)).await;
        let mut catchup = configured(&effects(&candidate));
        assert_eq!(catchup.flags, NativeProxyFlags::CATCH_UP);
        assert_eq!(catchup.replicas.0.len(), 4);
        assert_eq!(catchup.replicas.0[0].previous_role, Primary);
        assert_eq!(catchup.replicas.0[0].current_role, NativeReplicaRole::None);
        assert_eq!(
            catchup.replicas.0[3].current_role,
            NativeReplicaRole::Secondary
        );
        assert!(!catchup.replicas.0[3].up);
        catchup.local.service_endpoint = "127.0.0.1:12349".into();
        complete_pair(&candidate, &peer, catchup, false).await;
        let result = effects(&candidate);
        assert!(
            matches!(result.as_slice(), [Effect::DoReconfigurationReply(body)]
            if body.unit.current == next.unit.current && body.replicas.0.len() == 3
                && body.replicas.0.iter().filter(|r| r.up).count() == 2)
        );
        run(&candidate, reconfigure(next)).await;
        assert_eq!(effects(&candidate), result);
        finish(&peer_store, &peer).await;
        finish(&store, &candidate).await;
    }
}

#[tokio::test]
async fn intermediate_deactivation_history_redirects_an_uninformed_candidate() {
    let (store, candidate, _) = setup(WAIT).await;
    let (peer_store, peer) = open_survivor(&candidate, 4, 2, 0).await;
    let active = state(&candidate);
    let first = failover_configuration(
        &active,
        &active.configuration.as_ref().unwrap().replicas.0[3].node,
    );
    interrupt(&candidate, &first, SwapStage::GetLsn).await;
    interrupt(&peer, &first, SwapStage::Deactivated).await;
    let next = replacement(&first, &admission().local_node);
    run(&candidate, reconfigure(next.clone())).await;
    let reply = query_pair(&candidate, &peer, &effects(&candidate)).await;
    assert_eq!(reply.deactivation.epoch, first.unit.current);
    assert_eq!(reply.replica.replica.last_lsn, 8);
    let mut foreign = reply.clone();
    foreign.deactivation.epoch.configuration += 1;
    assert_eq!(
        run(&candidate, progress(foreign)).await,
        Disposition::IgnoredStale
    );
    run(&candidate, progress(reply)).await;
    assert!(
        matches!(effects(&candidate).as_slice(), [Effect::ChangeConfiguration(body)]
        if body.unit == next.unit && body.replicas.0[1].last_lsn == -1
            && body.replicas.0[2].last_lsn == 8)
    );
    assert_eq!(state(&candidate).body.replica.current_role, Secondary);
    assert!(!state(&candidate).fm_primary);
    let mut follow = next.clone();
    follow.unit.current.configuration += 0x1_0000_0001;
    follow.replicas.0[1].current_role = Secondary;
    follow.replicas.0[2].current_role = Primary;
    run(&peer, reconfigure(follow.clone())).await;
    let reply = query_pair(&peer, &candidate, &effects(&peer)).await;
    assert_eq!(reply.replica.unit, follow.unit);
    run(&peer, progress(reply)).await;
    let mut catchup = configured(&effects(&peer));
    assert_eq!(catchup.unit.previous, first.unit.previous);
    catchup.local.service_endpoint = "127.0.0.1:12350".into();
    complete_pair(&peer, &candidate, catchup, false).await;
    assert!(
        matches!(effects(&peer).as_slice(), [Effect::DoReconfigurationReply(body)]
        if body.unit.current == follow.unit.current)
    );
    finish(&peer_store, &peer).await;
    finish(&store, &candidate).await;
}

#[tokio::test]
async fn uncertain_supersession_fences_old_activation_and_releases_one_progress_round() {
    let (store, executor, hooks) = setup(Duration::from_millis(100)).await;
    active_configured_survivor(&executor, 4, 2).await;
    let active = state(&executor);
    let first = failover_configuration(
        &active,
        &active.configuration.as_ref().unwrap().replicas.0[3].node,
    );
    let old = interrupt(&executor, &first, SwapStage::Secondary)
        .await
        .unwrap();
    let before = state(&executor);
    let next = replacement(&first, &admission().local_node);
    let (entered, release) = hooks.pause(false);
    let ticket = executor.submit(reconfigure(next.clone())).unwrap();
    entered.await.unwrap();
    let late = executor
        .submit(Command::CompleteConfiguration(Box::new(old)))
        .unwrap();
    assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
    assert_eq!(state(&executor), before);
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    ticket.resolve(WAIT).await.unwrap();
    assert_eq!(late.wait(WAIT).await, Ok(Disposition::IgnoredStale));
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::QueryReplicaStatus { body, .. }, Effect::PeerGetLsn { body: remote, .. }]
        if body.unit == next.unit && remote.unit == next.unit)
    );
    finish(&store, &executor).await;
}
