//! OpenSF ReconfigurationAgent.cpp:2495-2548 and FailoverUnit.cpp:1101-1234.
use super::*;

pub(super) fn assert_identity_reply(
    executor: &Executor,
    source: &NodeInstance,
    unit: &FailoverUnit,
    requested: &Replica,
) {
    let expected = Replica {
        node: admission().local_node,
        id: requested.id,
        instance: requested.instance,
        ..Default::default()
    };
    assert!(matches!(effects(executor).as_slice(),
        [Effect::PeerDeactivateReply { target, body }]
        if target == source && body.unit == *unit && body.replica == expected && body.error == 0));
}

pub(super) async fn assert_fenced_replay(executor: &Executor, command: Command) {
    let before = state(executor);
    // The supervisor publishes the late result before finishing backend close.
    assert!(matches!(executor.submit(command).unwrap().wait(WAIT).await,
        Err(Failure::Store(error)) if matches!(error.kind, ErrorKind::Fenced | ErrorKind::Closed)));
    assert_eq!(state(executor), before);
    assert!(effects(executor).is_empty());
}

pub(super) fn request(body: &AddInstance, force: bool) -> Deactivate {
    let mut configuration = Configuration {
        unit: body.unit.clone(),
        service: body.service.clone(),
        ..Default::default()
    };
    configuration.unit.previous = configuration.unit.current;
    configuration.unit.current.configuration += 1;
    configuration.replicas.0.push(Replica {
        node: peer_source(),
        id: 90,
        instance: 91,
        current_role: NativeReplicaRole::Primary,
        ..Default::default()
    });
    configuration.replicas.0.push(Replica {
        node: body.replica.node.clone(),
        id: body.replica.id,
        instance: body.replica.instance - 1,
        previous_role: NativeReplicaRole::Secondary,
        ..Default::default()
    });
    Deactivate {
        configuration,
        force,
        deactivation: ReplicaDeactivationInfo::default(),
    }
}

fn command(body: &Deactivate) -> Command {
    Command::Deactivate {
        body: Box::new(body.clone()),
        source: peer_source(),
        generation: generation_header(7),
    }
}

#[tokio::test]
async fn absent_deactivate_is_not_a_creation_intent() {
    let (store, executor, hooks) = setup(WAIT).await;
    executor.bind_peer(peer_source()).unwrap();
    let body = request(&peer_request().replica.0, false);
    assert_eq!(
        run(&executor, command(&body)).await,
        Disposition::IgnoredStale
    );
    assert!(executor.entity_ids().is_empty());
    assert!(effects(&executor).is_empty());
    assert!(operations(&hooks).is_empty());
    finish(&store, &executor).await;
}

#[tokio::test]
async fn closed_deactivate_advances_only_cc_and_replies_only_for_the_stored_id() {
    for force in [false, true] {
        let (store, executor, hooks) = setup(WAIT).await;
        make_peer_idle_ready(&executor).await;
        run(
            &executor,
            Command::CloseLocal {
                unit: body(1).unit.id,
                mode: CloseMode::Drop,
            },
        )
        .await;
        effects(&executor);
        close_done(&executor, 0).await;
        effects(&executor);
        let old = state(&executor);
        let mut query = request(&old.body, force);
        let (entered, release) = hooks.pause(true);
        let ticket = executor.submit(command(&query)).unwrap();
        entered.await.unwrap();
        assert_eq!(state(&executor), old);
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
        assert_eq!(state(&executor), old);
        assert!(effects(&executor).is_empty());
        for invalid in 0..4 {
            let mut bad = command(&query);
            let Command::Deactivate {
                source,
                generation,
                body,
            } = &mut bad
            else {
                unreachable!()
            };
            match invalid {
                0 => source.instance += 1,
                1 => generation.for_fm_replica = true,
                2 => body.configuration.replicas.0[1].node.id = [9; 16],
                _ => generation.number.generation -= 1,
            }
            let result = executor.submit(bad).unwrap().wait(WAIT).await;
            if invalid == 3 {
                assert_eq!(result, Ok(Disposition::IgnoredStale));
            } else {
                assert!(result.is_err());
            }
            assert_eq!(state(&executor), old);
            assert!(effects(&executor).is_empty());
        }
        let mut expected = (*old).clone();
        for matches in [true, false] {
            assert_eq!(run(&executor, command(&query)).await, Disposition::Applied);
            Arc::make_mut(&mut expected.body).unit.current = query.configuration.unit.current;
            assert_eq!(*state(&executor), expected);
            if matches {
                assert_identity_reply(
                    &executor,
                    &peer_source(),
                    &expected.body.unit,
                    &query.configuration.replicas.0[1],
                );
                query.configuration.replicas.0[1].id += 1;
                query.configuration.unit.current.configuration += 1;
            } else {
                assert!(effects(&executor).is_empty());
            }
        }
        query.configuration.unit.current = old.body.unit.current;
        assert_eq!(
            run(&executor, command(&query)).await,
            Disposition::IgnoredStale
        );
        assert_eq!(*state(&executor), expected);
        assert!(effects(&executor).is_empty());
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn queued_deactivate_uses_committed_winner_of_peer_replacement() {
    for veto in [false, true] {
        let (store, executor, hooks) = setup(WAIT).await;
        let mut next = make_peer_idle_ready(&executor).await;
        run(&executor, primary_delete(next.replica.0.clone(), false)).await;
        effects(&executor);
        let late = close_completion(&executor, 0);
        close_done(&executor, 0).await;
        effects(&executor);
        let old = state(&executor);
        let query = request(&old.body, true);
        next.replica.0.replica.id += 1;
        next.replica.0.replica.instance += 1;
        let (entered, release) = hooks.pause(veto);
        let replacement = executor.submit(peer_create(next.clone())).unwrap();
        entered.await.unwrap();
        let pending = executor.submit(command(&query)).unwrap();
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        if veto {
            assert!(matches!(
                replacement.wait(WAIT).await,
                Err(Failure::Store(_))
            ));
            assert_eq!(pending.wait(WAIT).await, Ok(Disposition::Applied));
            let closed = state(&executor);
            assert!(closed.local_deleted && closed.cleanup_pending);
            assert_eq!(closed.body.replica, old.body.replica);
            assert_identity_reply(
                &executor,
                &peer_source(),
                &closed.body.unit,
                &query.configuration.replicas.0[1],
            );
        } else {
            assert_eq!(replacement.wait(WAIT).await, Ok(Disposition::Applied));
            assert_eq!(pending.wait(WAIT).await, Ok(Disposition::IgnoredPending));
            assert!(matches!(
                effects(&executor).as_slice(),
                [Effect::Open { .. }]
            ));
            let opening = state(&executor);
            registered(&executor, &next.replica.0, opening.open_token).await;
            let mut opened = complete(&opening.body, opening.open_token);
            opened.replica.service_endpoint.clear();
            opened.replica.replication_endpoint = "127.0.0.1:12345".into();
            run(&executor, Command::CompleteOpen(Box::new(opened))).await;
            effects(&executor);
            let ready = state(&executor);
            assert_eq!(ready.phase, Phase::Ready);
            assert_eq!(
                run(&executor, command(&query)).await,
                Disposition::IgnoredStale
            );
            assert_eq!(
                run(&executor, Command::CompleteClose(Box::new(late))).await,
                Disposition::IgnoredStale
            );
            assert_eq!(state(&executor), ready);
            assert!(effects(&executor).is_empty());
        }
        finish(&store, &executor).await;
    }
}
