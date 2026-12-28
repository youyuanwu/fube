//! OpenSF Test.StateMachine.cpp:3500-3515,3928-3947.
use super::*;

#[tokio::test]
async fn closed_create_reports_stored_replica_but_replies_to_current_sender_with_request() {
    let (store, executor, hooks) = setup(WAIT).await;
    let other = survivor_peer();
    let original =
        make_peer_idle_ready_with_peers(&executor, vec![peer_source(), other.clone()]).await;
    run(
        &executor,
        Command::CloseLocal {
            unit: original.replica.0.unit.id.clone(),
            mode: CloseMode::Drop,
        },
    )
    .await;
    effects(&executor);
    close_done(&executor, 0).await;
    effects(&executor);
    let old = state(&executor);
    let writes = operations(&hooks);
    for same_id in [true, false] {
        for equal in [true, false] {
            let mut request = original.clone();
            request.replica.0.replica.id += i64::from(!same_id);
            request.replica.0.replica.instance -= i64::from(!equal);
            let action = || Command::CreateReplica {
                body: Box::new(request.clone()),
                source: other.clone(),
                generation: generation_header(7),
            };
            assert_eq!(run(&executor, action()).await, Disposition::Applied);
            let out = effects(&executor);
            assert!(matches!(&out[0], Effect::ReplicaUp(report)
                if report.dropped.0[0].replicas.0[0].description.id == old.body.replica.id
                && report.dropped.0[0].replicas.0[0].description.instance == old.body.replica.instance));
            if equal {
                assert_eq!(out.len(), 1);
            } else {
                assert!(
                    matches!(&out[1..], [Effect::PeerCreateReplicaReply { target, body }]
                    if *target == other && body.error == STALE_REQUEST
                    && body.unit == old.body.unit && body.replica == request.replica.0.replica)
                );
            }
            assert_eq!(state(&executor), old);
        }
    }
    assert_eq!(operations(&hooks), writes);
    run(&executor, primary_delete(original.replica.0.clone(), false)).await;
    effects(&executor);
    let mut older = original;
    older.replica.0.replica.instance -= 1;
    run(&executor, peer_create(older)).await;
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::PeerCreateReplicaReply { body, .. }]
        if body.error == STALE_REQUEST)
    );
    finish(&store, &executor).await;
}

#[tokio::test]
async fn newer_create_commits_drop_without_capturing_successor_or_replacing_early() {
    let (store, executor, hooks) = setup(WAIT).await;
    let original = make_peer_idle_ready(&executor).await;
    let before = state(&executor);
    let mut next = original.clone();
    next.replica.0.replica.id += 1;
    next.replica.0.replica.instance += 1;
    let (entered, release) = hooks.pause(true);
    let ticket = executor.submit(peer_create(next.clone())).unwrap();
    entered.await.unwrap();
    assert_eq!(state(&executor), before);
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
    assert_eq!(state(&executor), before);
    assert!(effects(&executor).is_empty());
    let (entered, release) = hooks.pause(false);
    let first = executor.submit(peer_create(next.clone())).unwrap();
    entered.await.unwrap();
    let duplicate = executor.submit(peer_create(next.clone())).unwrap();
    release.send(()).unwrap();
    assert_eq!(first.wait(WAIT).await, Ok(Disposition::Applied));
    assert_eq!(duplicate.wait(WAIT).await, Ok(Disposition::IgnoredPending));
    let closing = state(&executor);
    assert_eq!(closing.close_mode, Some(CloseMode::Drop));
    assert_eq!(closing.usage, before.usage);
    assert!(matches!(effects(&executor).as_slice(),
        [Effect::Close { body, flags: NativeProxyFlags::DROP, .. }]
        if body.replica.id == before.body.replica.id));
    close_done(&executor, 0).await;
    let closed = state(&executor);
    assert_eq!(closed.phase, Phase::Closed);
    assert!(!closed.local_deleted && closed.peer_terminal_report());
    assert!(!effects(&executor).iter().any(|e| matches!(
        e,
        Effect::Open { .. } | Effect::PeerCreateReplicaReply { .. }
    )));
    assert!(matches!(
        executor
            .submit(peer_create(next.clone()))
            .unwrap()
            .wait(WAIT)
            .await,
        Err(Failure::Unsupported(_))
    ));
    assert_eq!(state(&executor), closed);
    run(&executor, peer_create(original.clone())).await;
    let [Effect::ReplicaUp(report)]: [Effect; 1] = effects(&executor).try_into().unwrap() else {
        panic!("expected dropped report")
    };
    run(&executor, ack(*report, true)).await;
    assert!(state(&executor).local_deleted);
    assert!(effects(&executor).is_empty());
    run(&executor, peer_create(next.clone())).await;
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::Open { body, .. }] if body.replica == next.replica.0.replica)
    );
    assert_eq!(
        run(&executor, peer_create(original)).await,
        Disposition::IgnoredPending
    );
    assert!(effects(&executor).is_empty());
    finish(&store, &executor).await;
}
