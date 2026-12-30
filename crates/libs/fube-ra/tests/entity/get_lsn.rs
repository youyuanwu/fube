//! OpenSF Test.StateMachine.GetLsn.cpp:155-175.
use super::*;

fn query(body: &GetLsn) -> Command {
    Command::GetLsn {
        body: Box::new(body.clone()),
        source: peer_source(),
        generation: generation_header(7),
    }
}

fn reply(executor: &Executor) -> GetLsnReply {
    let mut out = effects(executor);
    assert_eq!(out.len(), 1);
    let Effect::PeerGetLsnReply { target, body } = out.pop().unwrap() else {
        panic!("expected only a peer reply")
    };
    assert_eq!(target, peer_source());
    assert_eq!(body.deactivation, ReplicaDeactivationInfo::default());
    *body
}

#[tokio::test]
async fn missing_get_lsn_echoes_the_request_without_allocating_a_worker_or_writing() {
    let (store, executor, hooks) = setup(WAIT).await;
    executor.bind_peer(peer_source()).unwrap();
    let mut request = primary_body();
    request.unit.target = 1;
    request.unit.minimum = 1;
    request.replica.current_role = NativeReplicaRole::Secondary;
    request.replica.previous_role = NativeReplicaRole::Secondary;
    for invalid in 0..4 {
        let mut command = query(&request);
        let Command::GetLsn {
            source,
            generation,
            body,
        } = &mut command
        else {
            unreachable!()
        };
        match invalid {
            0 => source.instance += 1,
            1 => generation.for_fm_replica = true,
            2 => body.replica.node.instance += 1,
            _ => generation.number.generation -= 1,
        }
        let result = executor.submit(command).unwrap().wait(WAIT).await;
        if invalid == 3 {
            assert_eq!(result, Ok(Disposition::IgnoredStale));
        } else {
            assert!(result.is_err());
        }
        assert!(effects(&executor).is_empty());
    }
    assert_eq!(run(&executor, query(&request)).await, Disposition::Applied);
    let missing = reply(&executor);
    assert_eq!(missing.replica.unit, request.unit);
    assert_eq!(missing.replica.replica, request.replica);
    assert_eq!(missing.replica.error, GET_LSN_NOT_FOUND);
    assert!(executor.entity_ids().is_empty());
    assert!(operations(&hooks).is_empty());
    finish(&store, &executor).await;
}

#[tokio::test]
async fn closed_get_lsn_commits_cc_only_and_echoes_requested_instance_for_same_id() {
    for same in [true, false] {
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
        let mut request = (*old.body).clone();
        request.unit.previous = old.body.unit.current;
        request.unit.current.configuration += 1 << 32;
        request.replica = Replica {
            node: admission().local_node,
            id: old.body.replica.id + i64::from(!same),
            instance: old.body.replica.instance - 1,
            current_role: NativeReplicaRole::Secondary,
            previous_role: NativeReplicaRole::Secondary,
            state: NativeReplicaState::InBuild,
            ..Default::default()
        };
        let (entered, release) = hooks.pause(true);
        let ticket = executor.submit(query(&request)).unwrap();
        entered.await.unwrap();
        assert_eq!(state(&executor), old);
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
        assert!(effects(&executor).is_empty());
        assert_eq!(state(&executor), old);
        assert_eq!(run(&executor, query(&request)).await, Disposition::Applied);
        let actual = reply(&executor);
        let mut expected = (*old).clone();
        Arc::make_mut(&mut expected.body).unit.current = request.unit.current;
        assert_eq!(*state(&executor), expected);
        if same {
            assert_eq!(actual.replica.unit, expected.body.unit);
            assert_eq!(actual.replica.error, 0);
            assert_eq!(
                actual.replica.replica,
                Replica {
                    node: admission().local_node,
                    id: request.replica.id,
                    instance: request.replica.instance,
                    state: NativeReplicaState::Dropped,
                    ..Default::default()
                }
            );
        } else {
            assert_eq!(actual.replica.error, GET_LSN_NOT_FOUND);
            assert_eq!(actual.replica.unit, request.unit);
            assert_eq!(actual.replica.replica, request.replica);
        }
        request.unit.current = old.body.unit.current;
        assert_eq!(
            run(&executor, query(&request)).await,
            Disposition::IgnoredStale
        );
        assert!(effects(&executor).is_empty());
        finish(&store, &executor).await;
    }
}
