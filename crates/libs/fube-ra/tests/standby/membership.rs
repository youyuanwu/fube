//! Persisted admission: OpenSF Test.StateMachine.cpp:5401-5419, FailoverUnit.cpp:2726-2825.
use super::*;
use NativeReplicaRole::{Idle, Primary, Secondary};
use StandbyPrimaryAction as Action;
use StandbyRebuildAction as Peer;

#[path = "pair.rs"]
mod pair;

fn destination() -> (AddInstance, StandbyLoad) {
    let mut body = saved().0;
    body.replica.node = admission().local_node;
    body.replica.id = 40;
    body.replica.current_role = Idle;
    let load = StandbyLoad::Rebuild {
        epoch: body.unit.current,
        catchup_lsn: 5,
    };
    (body, load)
}

fn intent(local: &AddInstance, idle: &Replica) -> DoReconfiguration {
    let mut unit = local.unit.clone();
    unit.previous = unit.current;
    unit.current.configuration += 1;
    let mut p = local.replica.clone();
    p.previous_role = Primary;
    p.first_lsn = -1;
    p.last_lsn = -1;
    p.service_endpoint.clear();
    let mut s = idle.clone();
    s.previous_role = Idle;
    s.current_role = Secondary;
    s.state = NativeReplicaState::Ready;
    DoReconfiguration {
        configuration: Configuration {
            unit,
            service: local.service.clone(),
            replicas: fubst::serde::ObjectArray(vec![p, s]),
        },
        phase0_duration: i64::MAX,
    }
}

async fn ready(primary: &mut StandbyDiscovery, peer: &mut StandbyDiscovery) -> DoReconfiguration {
    let local = promote(primary).await;
    peer.bind_rebuild_primary(ID, local.replica.clone())
        .unwrap();
    open(peer).await;
    let request = idle(&local);
    add_idle(primary, &request).unwrap();
    let Work::CreateReplica(create) = advance(primary).await else {
        panic!("missing create")
    };
    let opened = rebuild::built(peer, &create).await;
    primary
        .create_replica_reply(&opened.replica.node, &generation_header(7), &opened)
        .unwrap();
    let build = completion(&advance(primary).await);
    let early = intent(&local, &opened.replica);
    assert!(lifecycle::promote(primary, &early).is_err());
    primary.build_idle_reply(&build).unwrap();
    assert_eq!(
        lifecycle::promote(primary, &early),
        Ok(Disposition::IgnoredPending)
    );
    let Work::AddReplicaReply(ready) = advance(primary).await else {
        panic!("not built")
    };
    intent(&local, &ready.replica)
}

async fn activate(peer: &mut StandbyDiscovery, action: &Action) -> ActivateReply {
    let Action::Activate(target, request) = action else {
        panic!("not activating")
    };
    assert_eq!(*target, admission().local_node);
    assert_eq!(
        request.deactivation.epoch,
        request.configuration.unit.previous
    );
    assert_eq!(request.deactivation.catchup_lsn, 9);
    let send = |peer: &mut StandbyDiscovery| {
        peer.activate_rebuild(&peer_source(), &generation_header(7), request)
    };
    assert_eq!(send(peer), Ok(Disposition::Applied));
    let Peer::UpdateConfiguration(config) = rebuild::commit_action(peer).await else {
        panic!("missing Secondary RAP update")
    };
    assert_eq!(*config, request.configuration);
    let completion = ConfigurationCompletion {
        unit: config.unit,
        local: config.replicas.0[1].clone(),
        replicas: config.replicas,
        flags: NativeProxyFlags::NONE,
        error: 0,
    };
    peer.rebuild_activation_reply(&completion).unwrap();
    let ack = rebuild::commit_action(peer).await;
    assert_eq!(send(peer), Ok(Disposition::Applied));
    assert_eq!(peer.rebuild_action(ID), Some(ack.clone()));
    let Peer::ActivateReply(target, reply) = ack else {
        panic!("missing activation reply")
    };
    assert_eq!(target, peer_source());
    *reply
}

#[tokio::test]
async fn only_the_built_idle_can_join_and_each_side_waits_for_its_own_commit() {
    let (mut primary, store, hooks) = post_fixup_at(&peer_source(), [saved()], WAIT).await;
    let (mut peer, other, _) = post_fixup([destination()], WAIT).await;
    let request = ready(&mut primary, &mut peer).await;
    for invalid in 0..7 {
        let mut bad = request.clone();
        let c = &mut bad.configuration;
        match invalid {
            0 => c.unit.current.configuration += 1,
            1 => c.unit.previous.data_loss += 1,
            2 => c.replicas.0[1].instance += 1,
            3 => c.replicas.0[1].previous_role = Secondary,
            4 => c.replicas.0[0].service_endpoint = "tcp://other".into(),
            5 => c.replicas.0[1].node.instance += 1,
            _ => c.service.minimum = 2,
        }
        assert!(lifecycle::promote(&mut primary, &bad).is_err());
    }
    assert!(matches!(
        primary.build_action(ID),
        Some(Work::AddReplicaReply(_))
    ));
    lifecycle::promote(&mut primary, &request).unwrap();
    assert!(primary.build_action(ID).is_none());
    let (entered, release) = hooks.pause(true);
    let write = primary.submit_stored_primary(ID).unwrap();
    entered.await.unwrap();
    assert!(primary.primary_action(ID).is_none());
    release.send(()).unwrap();
    assert!(write.wait().await.is_err());
    assert!(matches!(primary.poll_primary(ID), Err(Failure::Store(_))));
    let catchup = lifecycle::advance(&mut primary).await;
    let mut rap = lifecycle::completion(&catchup);
    assert_eq!(rap.flags, NativeProxyFlags::CATCH_UP);
    assert_eq!(rap.replicas.0[0].service_endpoint, "tcp://promoted");
    assert_eq!(rap.replicas.0[1].previous_role, Idle);
    let mut stale = rap.clone();
    stale.replicas.0[1].instance -= 1;
    assert_eq!(
        primary.primary_completion(&stale),
        Ok(Disposition::IgnoredStale)
    );
    rap.error = -7;
    primary.primary_completion(&rap).unwrap();
    assert_eq!(primary.primary_action(ID), Some(catchup));
    rap.error = 0;
    primary.primary_completion(&rap).unwrap();
    let action = lifecycle::advance(&mut primary).await;
    assert_eq!(
        primary.primary_completion(&rap),
        Ok(Disposition::IgnoredStale)
    );
    let reply = activate(&mut peer, &action).await;
    let ack = |primary: &mut StandbyDiscovery, body| {
        primary.primary_activate_reply(&admission().local_node, &generation_header(7), body)
    };
    let mut wrong = reply.clone();
    wrong.replica.instance -= 1;
    assert_eq!(ack(&mut primary, &wrong), Ok(Disposition::IgnoredStale));
    assert_eq!(
        primary.primary_activate_reply(&peer_source(), &generation_header(7), &reply),
        Ok(Disposition::IgnoredStale)
    );
    assert!(primary
        .primary_activate_reply(&admission().local_node, &generation_header(6), &reply)
        .is_err());
    assert_eq!(primary.primary_action(ID), Some(action));
    ack(&mut primary, &reply).unwrap();
    let end = lifecycle::advance(&mut primary).await;
    assert_eq!(ack(&mut primary, &reply), Ok(Disposition::IgnoredStale));
    let mut final_reply = lifecycle::completion(&end);
    assert_eq!(final_reply.flags, NativeProxyFlags::END_RECONFIGURATION);
    assert_eq!(final_reply.replicas, rap.replicas);
    final_reply.error = -9;
    primary.primary_completion(&final_reply).unwrap();
    assert_eq!(primary.primary_action(ID), Some(end));
    final_reply.error = 0;
    primary.primary_completion(&final_reply).unwrap();
    let result = lifecycle::advance(&mut primary).await;
    assert!(
        matches!(&result, Action::Reply(r) if r.unit.previous == Epoch::default()
        && r.replicas.0.len() == 2 && r.replicas.0[1] == reply.replica
        && r.replicas.0[0].previous_role == NativeReplicaRole::None)
    );
    let writes = operations(&hooks);
    assert_eq!(
        lifecycle::promote(&mut primary, &request),
        Ok(Disposition::Applied)
    );
    assert_eq!(primary.primary_action(ID), Some(result));
    assert_eq!(operations(&hooks), writes);
    assert!(primary.build_action(ID).is_none());
    other.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn uncertain_end_cannot_publish_a_membership_reply_early() {
    let (mut primary, store, hooks) =
        post_fixup_at(&peer_source(), [saved()], Duration::from_millis(100)).await;
    let (mut peer, other, _) = post_fixup([destination()], WAIT).await;
    let request = ready(&mut primary, &mut peer).await;
    lifecycle::promote(&mut primary, &request).unwrap();
    let catchup = lifecycle::advance(&mut primary).await;
    primary
        .primary_completion(&lifecycle::completion(&catchup))
        .unwrap();
    let reply = activate(&mut peer, &lifecycle::advance(&mut primary).await).await;
    primary
        .primary_activate_reply(&admission().local_node, &generation_header(7), &reply)
        .unwrap();
    let end = lifecycle::advance(&mut primary).await;
    primary
        .primary_completion(&lifecycle::completion(&end))
        .unwrap();
    let (entered, release) = hooks.pause(false);
    let write = primary.submit_stored_primary(ID).unwrap();
    entered.await.unwrap();
    assert!(write.wait().await.is_err());
    assert_eq!(primary.poll_primary(ID), Err(Failure::Unknown));
    assert_eq!(
        lifecycle::promote(&mut primary, &request),
        Ok(Disposition::IgnoredPending)
    );
    assert!(primary.primary_action(ID).is_none());
    assert!(primary.submit_stored_primary(ID).is_err());
    release.send(()).unwrap();
    write.resolve(WAIT).await.unwrap();
    assert_eq!(primary.poll_primary(ID), Ok(Disposition::Applied));
    assert!(matches!(primary.primary_action(ID), Some(Action::Reply(_))));
    other.close().await.unwrap();
    store.close().await.unwrap();
}

fn owner() -> FmSession {
    FmSession {
        source: admission().fm_source,
        generation: admission().generation,
    }
}

async fn seed(
    path: &std::path::Path,
    identity: &Identity,
    (body, load): (AddInstance, StandbyLoad),
) -> (StandbyDiscovery, Store) {
    let store = Store::create_new(path, identity.clone(), StoreSettings::default())
        .await
        .unwrap();
    let key = RecordId::new("ra/entity/v1", "01".repeat(16));
    store
        .submit(Request::Insert(Record {
            key: key.clone(),
            value: encode(&body).unwrap(),
        }))
        .unwrap()
        .wait()
        .await
        .unwrap();
    let node = body.replica.node.clone();
    let model = StandbyDiscovery::from_post_fixup(
        &node,
        owner(),
        NodeDescription::default(),
        Arc::new(store.clone()),
        [(key, body, load)],
        Settings::default(),
    )
    .unwrap();
    (model, store)
}

async fn verify_recovery(
    path: &std::path::Path,
    identity: Identity,
    config: &Configuration,
    index: usize,
    stable: bool,
    intermediate: bool,
) {
    let mut store = Store::open_existing(path, identity, StoreSettings::default())
        .await
        .unwrap();
    let mut node = config.replicas.0[index].node.clone();
    node.instance += 1;
    let mut model = StandbyDiscovery::load(
        &node,
        owner(),
        NodeDescription::default(),
        &mut store,
        Settings::default(),
    )
    .await
    .unwrap();
    assert!(
        model.primary_action(ID).is_none()
            && model.build_action(ID).is_none()
            && model.rebuild_action(ID).is_none()
    );
    start(&mut model, false);
    let down = model.take_report(0).unwrap().unwrap();
    let info = &down.replicas.0[0];
    assert!(down.last && !info.report_from_primary);
    assert_eq!(info.unit.current, config.unit.current);
    assert_eq!(
        info.unit.previous,
        if stable {
            Epoch::default()
        } else {
            config.unit.previous
        }
    );
    assert_eq!(
        info.intermediate,
        if intermediate {
            config.unit.current
        } else {
            Epoch::default()
        }
    );
    assert_eq!(info.replicas.0.len(), 2);
    for (i, member) in info.replicas.0.iter().enumerate() {
        let expected = &config.replicas.0[if i == 0 { index } else { 1 - index }];
        let replica = &member.description;
        assert_eq!(replica.id, expected.id);
        assert_eq!(replica.current_role, expected.current_role);
        assert_eq!(
            replica.previous_role,
            if stable {
                NativeReplicaRole::None
            } else {
                expected.previous_role
            }
        );
        assert_eq!(
            member.intermediate_role,
            if intermediate {
                expected.current_role
            } else {
                NativeReplicaRole::None
            }
        );
        assert_eq!((replica.first_lsn, replica.last_lsn), (-1, -1));
        assert!(replica.service_endpoint.is_empty() && replica.replication_endpoint.is_empty());
        if i == 0 {
            assert_eq!(replica.node, node);
            assert!(!replica.up && replica.state == NativeReplicaState::StandBy);
        } else {
            assert_eq!(replica.node, expected.node);
        }
    }
    let mut foreign = down.clone();
    foreign.replicas.0[0].replicas.0[1].description.instance += 1;
    assert!(reply(&mut model, &foreign).is_err());
    let mut wrong_role = down.clone();
    wrong_role.replicas.0[0].replicas.0[0]
        .description
        .current_role = Idle;
    assert!(reply(&mut model, &wrong_role).is_err());
    assert_eq!(reply(&mut model, &down), Ok(Disposition::Applied));
    model
        .node_activate(
            &admission().fm_source,
            &generation_header(7),
            &activation(5),
        )
        .unwrap();
    model
        .submit_stored_reopen(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    model.poll_reopen(ID, TIMER).unwrap();
    let open = model.reopening().next().unwrap().clone();
    model.reopen_reply(&reopened(&open)).unwrap();
    let up = model.take_report(TIMER).unwrap().unwrap();
    assert_eq!(up.replicas.0[0].replicas.0.len(), 2);
    assert_eq!(up.replicas.0[0].replicas.0[1], info.replicas.0[1]);
    assert!(lifecycle::promote(&mut model, &lifecycle::intent(&open)).is_err());
    drop(model);
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_keeps_membership_and_only_the_committed_intermediate_epoch() {
    for step in 1..=5 {
        let dir = private_directory();
        let p = dir.0.join("primary.sqlite");
        let s = dir.0.join("secondary.sqlite");
        let primary_id = Identity {
            deployment: "admission".into(),
            node: "primary".into(),
        };
        let peer_id = Identity {
            deployment: "admission".into(),
            node: "secondary".into(),
        };
        let (mut primary, store) = seed(&p, &primary_id, saved()).await;
        let (mut peer, other) = seed(&s, &peer_id, destination()).await;
        let request = ready(&mut primary, &mut peer).await;
        lifecycle::promote(&mut primary, &request).unwrap();
        let catchup = lifecycle::advance(&mut primary).await;
        if step > 1 {
            primary
                .primary_completion(&lifecycle::completion(&catchup))
                .unwrap();
            let action = lifecycle::advance(&mut primary).await;
            if step == 3 {
                let Action::Activate(_, body) = action else {
                    panic!("missing Activate")
                };
                peer.activate_rebuild(&peer_source(), &generation_header(7), &body)
                    .unwrap();
                rebuild::commit_action(&mut peer).await;
            } else if step >= 4 {
                let ack = activate(&mut peer, &action).await;
                primary
                    .primary_activate_reply(&admission().local_node, &generation_header(7), &ack)
                    .unwrap();
                let end = lifecycle::advance(&mut primary).await;
                if step == 5 {
                    primary
                        .primary_completion(&lifecycle::completion(&end))
                        .unwrap();
                    lifecycle::advance(&mut primary).await;
                }
            }
        }
        drop((primary, peer));
        store.close().await.unwrap();
        other.close().await.unwrap();
        verify_recovery(
            &p,
            primary_id,
            &request.configuration,
            0,
            step == 5,
            (2..=4).contains(&step),
        )
        .await;
        if step >= 3 {
            verify_recovery(&s, peer_id, &request.configuration, 1, step >= 4, false).await;
        }
    }
}
