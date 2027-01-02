//! FailoverUnit.cpp:735-820,2094-2176,3009-3089.
use super::data_loss::{deactivate_ack, identity_reply, resolved};
use super::*;
use fube_core::protocol::STATE_CHANGED_ON_DATA_LOSS;

#[path = "survivors/instance.rs"]
mod instance;
#[path = "survivors/supersession.rs"]
mod supersession;

fn loss_intent(executor: &Executor, survivors: usize) -> Configuration {
    let mut intent = failover_configuration(&state(executor), &admission().local_node);
    for r in &mut intent.replicas.0[1 + survivors..] {
        r.up = false;
        r.state = NativeReplicaState::Dropped;
    }
    intent
}

async fn open_survivor(
    candidate: &Executor,
    target: i32,
    minimum: i32,
    catchup_lsn: i64,
) -> (Store, Executor) {
    let activation =
        configured_survivor_with_history(candidate, target, minimum, target, catchup_lsn).await;
    let members = &activation.configuration.replicas.0;
    let remote = &members[2];
    let (store, _) = controlled_store(WAIT).await;
    let peer = Executor::new(
        Arc::new(store.clone()),
        Admission {
            local_node: remote.node.clone(),
            ..admission()
        },
        Settings::default(),
    )
    .unwrap();
    let mut request = peer_request();
    request.deactivation = activation.deactivation.clone();
    let open = &mut request.replica.0;
    open.service = activation.configuration.service.clone();
    open.unit.target = open.service.target;
    open.unit.minimum = open.service.minimum;
    open.replica.node = remote.node.clone();
    open.replica.id = remote.id;
    open.replica.instance = remote.instance;
    let peers = members
        .iter()
        .filter(|r| r.node != remote.node)
        .map(|r| r.node.clone())
        .collect();
    open_peer_request_at(&peer, peers, request, &remote.replication_endpoint).await;
    for executor in [candidate, &peer] {
        run(
            executor,
            Command::Activate {
                source: peer_source(),
                generation: generation_header(7),
                body: Box::new(activation.clone()),
            },
        )
        .await;
        let completion = configured(&effects(executor));
        run(
            executor,
            Command::CompleteConfiguration(Box::new(completion)),
        )
        .await;
        effects(executor);
    }
    (store, peer)
}

async fn query_pair(candidate: &Executor, peer: &Executor, actions: &[Effect]) -> GetLsnReply {
    query_pair_at(candidate, peer, actions, 8, 8).await
}

pub(super) async fn query_pair_at(
    candidate: &Executor,
    peer: &Executor,
    actions: &[Effect],
    local_last: i64,
    peer_last: i64,
) -> GetLsnReply {
    let mut local = status_completion(actions);
    local.local.last_lsn = local_last;
    let [_, Effect::PeerGetLsn { target, body }] = actions else {
        panic!("expected local and survivor progress work")
    };
    assert_eq!(*target, state(peer).body.replica.node);
    run(candidate, Command::CompleteStatus(Box::new(local))).await;
    assert!(matches!(
        effects(candidate).as_slice(),
        [Effect::PeerGetLsn { .. }]
    ));
    let query = || Command::GetLsn {
        source: state(candidate).body.replica.node.clone(),
        generation: generation_header(7),
        body: body.clone(),
    };
    run(peer, query()).await;
    let mut status = status_completion(&effects(peer));
    status.local.last_lsn = peer_last;
    assert_eq!(status.unit, body.unit);
    run(peer, Command::CompleteStatus(Box::new(status))).await;
    let reply = effects(peer);
    run(peer, query()).await;
    assert_eq!(effects(peer), reply);
    let [Effect::PeerGetLsnReply { body, .. }]: [Effect; 1] = reply.try_into().unwrap() else {
        panic!("expected survivor progress")
    };
    *body
}

pub(super) fn progress(reply: GetLsnReply) -> Command {
    Command::GetLsnReply {
        source: reply.replica.replica.node.clone(),
        generation: generation_header(7),
        body: Box::new(reply),
    }
}

#[tokio::test]
async fn redirected_survivor_requeries_both_replicas_before_completing_the_new_epoch() {
    let (store, b, _) = setup(WAIT).await;
    let (peer_store, c) = open_survivor(&b, 3, 2, 0).await;
    let first = loss_intent(&b, 2);
    run(&b, reconfigure(first.clone())).await;
    assert!(state(&b).redirect_survivor().is_none());
    let sample = query_pair_at(&b, &c, &effects(&b), 7, 8).await;
    run(&b, progress(sample)).await;
    let [Effect::ChangeConfiguration(change)]: [Effect; 1] = effects(&b).try_into().unwrap() else {
        panic!("expected B to recommend C");
    };
    let selected = &change.replicas.0[2];
    assert_eq!((selected.first_lsn, selected.last_lsn), (1, 8));
    assert_eq!(selected.previous_role, NativeReplicaRole::None);
    assert_eq!(selected.current_role, NativeReplicaRole::Secondary);
    let retained = state(&b);
    assert_eq!(retained.redirect_survivor().unwrap().node, selected.node);
    let mut snapshot = b.snapshot(first.unit.id.guid.0);
    Arc::make_mut(snapshot.committed.as_mut().unwrap()).service_description_pending = true;
    let evidence = RedirectEvidence::capture(snapshot.clone()).unwrap();
    Arc::make_mut(snapshot.committed.as_mut().unwrap()).service_description_pending = false;
    assert_eq!(evidence.current(&snapshot).unwrap().1.node, selected.node);
    snapshot.fenced = true;
    assert!(evidence.current(&snapshot).is_none());
    snapshot.fenced = false;
    Arc::make_mut(snapshot.committed.as_mut().unwrap()).open_token += 1;
    assert!(evidence.current(&snapshot).is_none());
    for invalid in 0..7 {
        let mut bad = (*retained).clone();
        let swap = bad.swap.as_mut().unwrap();
        match invalid {
            0 => swap.local_progress = None,
            1 => swap.remote_progress.clear(),
            2 => swap.remote_progress[0].replica.replica.last_lsn += 1,
            3 => swap.change.as_mut().unwrap().replicas.0[2].instance += 1,
            4 => bad.intermediate_configuration = Some(first.clone()),
            5 => {
                bad.configuration.as_mut().unwrap().replicas.0[1].current_role =
                    NativeReplicaRole::Primary
            }
            _ => swap.intent.replicas.0[0].up = true,
        }
        assert!(bad.redirect_survivor().is_none());
        snapshot.committed = Some(Arc::new(bad));
        assert!(evidence.current(&snapshot).is_none());
    }

    let mut next = first;
    next.unit.current.configuration += 0x1_0000_0001;
    next.replicas.0[0].first_lsn = 0;
    next.replicas.0[1].current_role = NativeReplicaRole::Secondary;
    next.replicas.0[2].current_role = NativeReplicaRole::Primary;
    next.replicas.0[2].first_lsn = selected.first_lsn;
    next.replicas.0[2].last_lsn = selected.last_lsn;
    run(&c, reconfigure(next.clone())).await;
    let sample = query_pair_at(&c, &b, &effects(&c), 8, 7).await;
    assert!(state(&b).redirect_survivor().is_none());
    assert_eq!(sample.replica.unit, next.unit);
    run(&c, progress(sample)).await;
    let mut catchup = configured(&effects(&c));
    assert_eq!(catchup.flags, NativeProxyFlags::CATCH_UP);
    catchup.local.service_endpoint = "127.0.0.1:12350".into();
    complete_pair(&c, &b, catchup, false).await;
    let result = effects(&c);
    assert!(
        matches!(result.as_slice(), [Effect::DoReconfigurationReply(reply)]
        if reply.unit.current == next.unit.current && reply.unit.previous == Epoch::default()
            && reply.replicas.0.len() == 2 && reply.replicas.0.iter().all(|r|
                r.previous_role == NativeReplicaRole::None && (r.first_lsn, r.last_lsn) == (-1, -1)))
    );
    let promoted = state(&c);
    let swap = promoted.swap.as_ref().unwrap();
    assert_eq!(swap.intent, next);
    assert_eq!(swap.local_progress.as_ref().unwrap().last_lsn, 8);
    assert_eq!(swap.remote_progress[0].replica.replica.last_lsn, 7);
    run(&c, reconfigure(next)).await;
    assert_eq!(effects(&c), result);
    finish(&peer_store, &c).await;
    finish(&store, &b).await;
}

#[tokio::test]
async fn declared_loss_requeries_both_survivors_and_honors_the_provider_result() {
    // In the second case neither survivor reached the old catch-up LSN.
    for (minimum, changed, previous_catchup) in [(3, false, 0), (5, true, 10)] {
        let (store, candidate, hooks) = setup(WAIT).await;
        let (peer_store, peer) = open_survivor(&candidate, 5, minimum, previous_catchup).await;
        let intent = loss_intent(&candidate, 2);
        let mut declared = intent.clone();
        declared.unit.current.data_loss += 100;
        // The higher version alone does not authorize multi-survivor recovery.
        assert!(candidate
            .submit(reconfigure(declared.clone()))
            .unwrap()
            .wait(WAIT)
            .await
            .is_err());
        run(&candidate, reconfigure(intent.clone())).await;
        let first = query_pair(&candidate, &peer, &effects(&candidate)).await;
        run(&candidate, progress(first.clone())).await;
        let report = effects(&candidate);
        assert!(matches!(report.as_slice(), [Effect::DataLossReport(_)]));
        let (entered, release) = hooks.pause(true);
        let ticket = candidate.submit(reconfigure(declared.clone())).unwrap();
        entered.await.unwrap();
        assert_eq!(state(&candidate).body.unit, intent.unit);
        assert!(effects(&candidate).is_empty());
        release.send(()).unwrap();
        assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
        run(&candidate, reconfigure(intent)).await;
        assert_eq!(effects(&candidate), report);
        run(&candidate, reconfigure(declared.clone())).await;
        let refresh = effects(&candidate);
        let Effect::PeerGetLsn { body, .. } = &refresh[1] else {
            panic!("expected a fresh GetLSN")
        };
        let before = state(&peer);
        assert!(peer
            .submit(Command::GetLsn {
                source: declared.replicas.0[3].node.clone(),
                generation: generation_header(7),
                body: body.clone(),
            })
            .unwrap()
            .wait(WAIT)
            .await
            .is_err());
        assert_eq!(state(&peer), before);
        assert!(effects(&peer).is_empty());
        assert_eq!(
            run(&candidate, progress(first)).await,
            Disposition::IgnoredStale
        );
        assert!(effects(&candidate).is_empty());
        let fresh = query_pair(&candidate, &peer, &refresh).await;
        assert_eq!(fresh.replica.unit, declared.unit);
        assert_eq!(fresh.deactivation.catchup_lsn, previous_catchup);
        run(&candidate, progress(fresh)).await;
        let mut catchup = configured(&effects(&candidate));
        assert_eq!(catchup.flags, NativeProxyFlags::CATCH_UP);
        assert_eq!(catchup.replicas.0.len(), 5);
        assert_eq!(catchup.replicas.0.iter().filter(|r| r.up).count(), 2);
        catchup.local.service_endpoint = "127.0.0.1:12349".into();
        if changed {
            catchup.error = STATE_CHANGED_ON_DATA_LOSS;
            catchup.local.last_lsn = 4;
        }
        complete_pair(&candidate, &peer, catchup, changed).await;
        let result = effects(&candidate);
        let target = state(&peer).body.replica.node.clone();
        assert!(
            matches!(result.as_slice(), [Effect::DoReconfigurationReply(reply)]
            if reply.error == 0 && reply.replicas.0.iter().any(|r| r.node == target
                && r.up != changed && (r.state == NativeReplicaState::Dropped) == changed))
        );
        run(&candidate, reconfigure(declared)).await;
        assert_eq!(effects(&candidate), result);
        finish(&peer_store, &peer).await;
        finish(&store, &candidate).await;
    }
}

#[tokio::test]
async fn unresolved_declaration_waits_for_fm_then_redirects_on_fresh_progress() {
    let (store, executor, _) = setup(WAIT).await;
    active_configured_survivor(&executor, 5, 3).await;
    let history = state(&executor)
        .peer_creation
        .as_ref()
        .unwrap()
        .deactivation
        .clone();
    let mut intent = loss_intent(&executor, 3);
    run(&executor, reconfigure(intent.clone())).await;
    let local = status_completion(&effects(&executor));
    run(&executor, Command::CompleteStatus(Box::new(local))).await;
    run(&executor, resolved(&intent, false)).await;
    effects(&executor);
    run(
        &executor,
        failover_progress(&intent, &intent.replicas.0[3], history.clone(), 7),
    )
    .await;
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::DataLossReport(_)]
    ));
    intent.unit.current.data_loss += 1;
    run(&executor, reconfigure(intent.clone())).await;
    assert_eq!(
        state(&executor).swap.as_ref().unwrap().stage,
        SwapStage::DataLossDeclared
    );
    assert!(effects(&executor).is_empty());
    let mut invalid = intent.clone();
    invalid.replicas.0[3].up = false;
    invalid.replicas.0[3].state = NativeReplicaState::Dropped;
    assert!(executor
        .submit(reconfigure(invalid))
        .unwrap()
        .wait(WAIT)
        .await
        .is_err());
    intent.replicas.0[2].up = false;
    intent.replicas.0[2].state = NativeReplicaState::Dropped;
    run(&executor, reconfigure(intent.clone())).await;
    let local = status_completion(&effects(&executor));
    executor
        .config()
        .set_node(NodeProperty::RemoteReplicaProgressQueryWaitTicks, 0);
    run(&executor, Command::CompleteStatus(Box::new(local))).await;
    let survivor = &intent.replicas.0[3];
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::PeerGetLsn { target, .. }]
                if *target == survivor.node)
    );
    run(&executor, failover_progress(&intent, survivor, history, 11)).await;
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::ChangeConfiguration(body)]
                if body.unit == intent.unit && body.replicas.0[3].last_lsn == 11)
    );
    assert!(!state(&executor).fm_primary);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn changed_state_restarts_every_ready_survivor_only_after_commit() {
    let (store, executor, hooks) = setup(Duration::from_millis(100)).await;
    active_configured_survivor(&executor, 7, 4).await;
    let history = state(&executor)
        .peer_creation
        .as_ref()
        .unwrap()
        .deactivation
        .clone();
    let mut intent = loss_intent(&executor, 3);
    for declared in [false, true] {
        if declared {
            intent.unit.current.data_loss += 1;
        }
        run(&executor, reconfigure(intent.clone())).await;
        let status = status_completion(&effects(&executor));
        run(&executor, Command::CompleteStatus(Box::new(status))).await;
        for r in &intent.replicas.0[2..4] {
            effects(&executor);
            run(&executor, failover_progress(&intent, r, history.clone(), 8)).await;
        }
        if !declared {
            assert!(matches!(
                effects(&executor).as_slice(),
                [Effect::DataLossReport(_)]
            ));
        }
    }
    let mut catchup = configured(&effects(&executor));
    catchup.local.service_endpoint = "127.0.0.1:12349".into();
    catchup.local.last_lsn = 4;
    assert!(executor
        .submit(Command::CompleteConfiguration(Box::new(catchup.clone())))
        .unwrap()
        .wait(WAIT)
        .await
        .is_err());
    catchup.error = STATE_CHANGED_ON_DATA_LOSS;
    let (entered, release) = hooks.pause(true);
    let ticket = executor
        .submit(Command::CompleteConfiguration(Box::new(catchup.clone())))
        .unwrap();
    entered.await.unwrap();
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
    assert_eq!(
        state(&executor).swap.as_ref().unwrap().stage,
        SwapStage::Catchup
    );
    run(&executor, Command::CompleteConfiguration(Box::new(catchup))).await;
    let forced = effects(&executor);
    assert_eq!(forced.len(), 2);
    for member in &intent.replicas.0[2..4] {
        assert!(forced.iter().any(|effect| matches!(effect,
                    Effect::PeerDeactivate { target, body } if *target == member.node && body.force)));
    }
    let ack = |i| deactivate_ack(identity_reply(&intent, &intent.replicas.0[i]));
    run(&executor, ack(2)).await;
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::PeerDeactivate { target, body }]
                if *target == intent.replicas.0[3].node && body.force)
    );
    assert_eq!(run(&executor, ack(2)).await, Disposition::IgnoredStale);
    let (entered, release) = hooks.pause(false);
    let ticket = executor.submit(ack(3)).unwrap();
    entered.await.unwrap();
    assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    ticket.resolve(WAIT).await.unwrap();
    let end = configured(&effects(&executor));
    assert_eq!(end.flags, NativeProxyFlags::END_RECONFIGURATION);
    assert_eq!(end.replicas.0.iter().filter(|r| r.up).count(), 1);
    assert_eq!(
        state(&executor).primary_deactivation,
        Some((intent.unit.current, 4))
    );
    finish(&store, &executor).await;
}

pub(super) async fn complete_pair(
    candidate: &Executor,
    peer: &Executor,
    catchup: ConfigurationCompletion,
    changed: bool,
) {
    let source = state(candidate).body.replica.node.clone();
    run(candidate, Command::CompleteConfiguration(Box::new(catchup))).await;
    let [Effect::PeerDeactivate { target, body }]: [Effect; 1] =
        effects(candidate).try_into().unwrap()
    else {
        panic!("expected only survivor deactivation")
    };
    assert_eq!(target, state(peer).body.replica.node);
    assert_eq!(body.force, changed);
    let history = state(peer).primary_deactivation;
    run(
        peer,
        Command::Deactivate {
            source: source.clone(),
            generation: generation_header(7),
            body,
        },
    )
    .await;
    if changed {
        let closing = state(peer);
        assert_eq!(closing.primary_deactivation, history);
        assert!(matches!(effects(peer).as_slice(), [Effect::Close { .. }]));
        run(
            peer,
            Command::CompleteClose(Box::new(CloseCompletion {
                unit: closing.body.unit.clone(),
                replica: closing.body.replica.clone(),
                error: 0,
            })),
        )
        .await;
    }
    let reply = effects(peer)
        .into_iter()
        .find_map(|effect| match effect {
            Effect::PeerDeactivateReply { body, .. } => Some(*body),
            _ => None,
        })
        .unwrap();
    let delayed = reply.clone();
    run(candidate, deactivate_ack(reply)).await;
    if !changed {
        let [Effect::PeerActivate { body, .. }]: [Effect; 1] =
            effects(candidate).try_into().unwrap()
        else {
            panic!("unchanged state must activate the surviving Secondary")
        };
        if body.configuration.service.persisted {
            // A closed/identity-only response cannot confirm an active voter.
            assert_eq!(
                run(
                    candidate,
                    Command::ActivateReply {
                        source: target.clone(),
                        generation: generation_header(7),
                        body: Box::new(delayed),
                    }
                )
                .await,
                Disposition::IgnoredStale
            );
            assert!(effects(candidate).is_empty());
        }
        run(
            peer,
            Command::Activate {
                source,
                generation: generation_header(7),
                body,
            },
        )
        .await;
        let completion = configured(&effects(peer));
        run(peer, Command::CompleteConfiguration(Box::new(completion))).await;
        let [Effect::PeerActivateReply { body, .. }]: [Effect; 1] =
            effects(peer).try_into().unwrap()
        else {
            panic!("expected committed activation")
        };
        run(
            candidate,
            Command::ActivateReply {
                source: target,
                generation: generation_header(7),
                body,
            },
        )
        .await;
    }
    let end = configured(&effects(candidate));
    assert_eq!(end.flags, NativeProxyFlags::END_RECONFIGURATION);
    assert_eq!(end.local.last_lsn, if changed { 4 } else { 8 });
    assert!(!state(candidate).fm_primary);
    run(candidate, Command::CompleteConfiguration(Box::new(end))).await;
}
