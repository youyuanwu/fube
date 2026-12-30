use super::*;

async fn deactivate(peer: &Executor, actions: &[Effect]) -> DeactivateReply {
    let Effect::PeerDeactivate { body, .. } = &actions[0] else {
        panic!("expected survivor deactivation");
    };
    run(
        peer,
        Command::Deactivate {
            source: admission().local_node,
            generation: generation_header(7),
            body: body.clone(),
        },
    )
    .await;
    let [Effect::PeerDeactivateReply { body, .. }]: [Effect; 1] = effects(peer).try_into().unwrap()
    else {
        panic!("expected deactivation reply");
    };
    *body
}

async fn activate(peer: &Executor, actions: &[Effect]) -> ConfigurationCompletion {
    let Effect::PeerActivate { body, .. } = &actions[0] else {
        panic!("expected survivor activation");
    };
    run(
        peer,
        Command::Activate {
            source: admission().local_node,
            generation: generation_header(7),
            body: body.clone(),
        },
    )
    .await;
    configured(&effects(peer))
}

#[tokio::test]
async fn surviving_secondary_observes_the_later_dropped_instance_before_final_completion() {
    use SwapStage::{Deactivate, Deactivated, Secondary};
    for stage in [Deactivate, Deactivated, Secondary] {
        let (store, candidate, _) = setup(WAIT).await;
        let (peer_store, peer) = open_survivor(&candidate, 4, 2, 0).await;
        let mut intent = failover_configuration(&state(&candidate), &admission().local_node);
        intent.replicas.0[3].up = false;
        run(&candidate, reconfigure(intent.clone())).await;
        let reply = query_pair(&candidate, &peer, &effects(&candidate)).await;
        run(&candidate, progress(reply)).await;
        let mut catchup = configured(&effects(&candidate));
        catchup.local.service_endpoint = "127.0.0.1:12349".into();
        run(
            &candidate,
            Command::CompleteConfiguration(Box::new(catchup)),
        )
        .await;
        let phase3 = effects(&candidate);
        let mut old = None;
        if stage != Deactivate {
            let ack = deactivate(&peer, &phase3).await;
            if stage == Secondary {
                run(&candidate, deactivate_ack(ack)).await;
                old = Some(activate(&peer, &effects(&candidate)).await);
            }
        }
        let mut update = intent.clone();
        let lost = &mut update.replicas.0[3];
        lost.instance += 1;
        lost.state = NativeReplicaState::Dropped;
        lost.replication_endpoint.clear();
        run(&candidate, reconfigure(update.clone())).await;
        let mut actions = effects(&candidate);
        let refresh = configured(&actions);
        assert_eq!(refresh.flags, NativeProxyFlags::NONE);
        assert_eq!(refresh.replicas.0[3], update.replicas.0[3]);
        run(
            &candidate,
            Command::CompleteConfiguration(Box::new(refresh)),
        )
        .await;
        assert!(effects(&candidate).is_empty());
        if stage != Secondary {
            let ack = deactivate(&peer, &actions).await;
            assert_eq!(state(&peer).body.unit, update.unit);
            assert_eq!(
                state(&peer).configuration.as_ref().unwrap().replicas.0[3],
                update.replicas.0[3]
            );
            run(&candidate, deactivate_ack(ack)).await;
            actions = effects(&candidate);
        }
        let fresh = activate(&peer, &actions).await;
        assert_eq!(fresh.replicas.0[3], update.replicas.0[3]);
        if let Some(old) = old {
            assert_eq!(
                run(&peer, Command::CompleteConfiguration(Box::new(old))).await,
                Disposition::IgnoredStale
            );
            assert!(effects(&peer).is_empty());
        }
        run(&peer, Command::CompleteConfiguration(Box::new(fresh))).await;
        let [Effect::PeerActivateReply { body, .. }]: [Effect; 1] =
            effects(&peer).try_into().unwrap()
        else {
            panic!("expected survivor acknowledgement");
        };
        run(
            &candidate,
            Command::ActivateReply {
                source: body.replica.node.clone(),
                generation: generation_header(7),
                body,
            },
        )
        .await;
        let end = configured(&effects(&candidate));
        assert_eq!(end.flags, NativeProxyFlags::END_RECONFIGURATION);
        assert_eq!(end.replicas.0[3], update.replicas.0[3]);
        run(&candidate, Command::CompleteConfiguration(Box::new(end))).await;
        let result = effects(&candidate);
        assert!(
            matches!(result.as_slice(), [Effect::DoReconfigurationReply(body)]
            if body.replicas.0.iter().any(|r| r.node == update.replicas.0[3].node
                && r.instance == update.replicas.0[3].instance && !r.up && r.state == NativeReplicaState::Dropped))
        );
        assert_eq!(
            run(&candidate, reconfigure(intent)).await,
            Disposition::IgnoredStale
        );
        run(&candidate, reconfigure(update)).await;
        assert_eq!(effects(&candidate), result);
        finish(&peer_store, &peer).await;
        finish(&store, &candidate).await;
    }
}
