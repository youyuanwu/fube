//! Reopen a real committed pair, not a fabricated configuration or a saved binding.
use super::*;
use std::path::Path;
use NativeReplicaState::{InBuild, Ready, StandBy};

#[path = "interrupted.rs"]
mod interrupted;
#[path = "redirect.rs"]
mod redirect;

async fn admit(primary: &mut StandbyDiscovery, peer: &mut StandbyDiscovery) -> ConfigurationReply {
    let request = ready(primary, peer).await;
    lifecycle::promote(primary, &request).unwrap();
    let catchup = lifecycle::advance(primary).await;
    primary
        .primary_completion(&lifecycle::completion(&catchup))
        .unwrap();
    let reply = activate(peer, &lifecycle::advance(primary).await).await;
    primary
        .primary_activate_reply(&admission().local_node, &generation_header(7), &reply)
        .unwrap();
    let end = lifecycle::advance(primary).await;
    primary
        .primary_completion(&lifecycle::completion(&end))
        .unwrap();
    let Action::Reply(result) = lifecycle::advance(primary).await else {
        panic!("missing admission reply")
    };
    *result
}

async fn load(
    path: &Path,
    identity: &Identity,
    mut node: NodeInstance,
) -> (StandbyDiscovery, Store) {
    node.instance += 1;
    let mut store = Store::open_existing(path, identity.clone(), StoreSettings::default())
        .await
        .unwrap();
    let model = StandbyDiscovery::load(
        &node,
        owner(),
        NodeDescription::default(),
        &mut store,
        Settings::default(),
    )
    .await
    .unwrap();
    assert!(model.primary_action(ID).is_none() && model.rebuild_action(ID).is_none());
    (model, store)
}

async fn reopen(model: &mut StandbyDiscovery, now: i64) -> AddInstance {
    reopen_report(model, now).await.0
}

async fn reopen_report(model: &mut StandbyDiscovery, now: i64) -> (AddInstance, FailoverUnitInfo) {
    model
        .submit_stored_reopen(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    model.poll_reopen(ID, now).unwrap();
    let mut body = model.reopening().next().unwrap().clone();
    model.registered(&body.unit, &body.replica).unwrap();
    model.reopen_reply(&reopened(&body)).unwrap();
    let report = model.take_report(now).unwrap().unwrap();
    body.replica = local(&report).clone();
    reply(model, &report).unwrap();
    (body, report.replicas.0.into_iter().next().unwrap())
}

fn bind(
    primary: &mut StandbyDiscovery,
    peer: &mut StandbyDiscovery,
    p: &AddInstance,
    s: &AddInstance,
) -> DoReconfiguration {
    let mut request = lifecycle::intent(p);
    let mut remote = s.replica.clone();
    remote.previous_role = Secondary;
    remote.state = InBuild;
    request.configuration.replicas.0.push(remote);
    assert!(lifecycle::promote(primary, &request).is_err());
    let mut stale = s.replica.clone();
    stale.instance -= 1;
    assert!(primary.bind_recovery_peer(ID, stale).is_err());
    primary.bind_recovery_peer(ID, s.replica.clone()).unwrap();
    peer.bind_recovery_peer(ID, p.replica.clone()).unwrap();
    assert!(primary.primary_action(ID).is_none() && peer.rebuild_action(ID).is_none());
    for i in 0..4 {
        let mut wrong = request.clone();
        let config = &mut wrong.configuration;
        match i {
            0 => config.unit.current.data_loss += 1,
            1 => config.replicas.0[1].instance -= 1,
            2 => config.replicas.0[1].state = Ready,
            _ => config.replicas.0[0].last_lsn = 99,
        }
        assert!(lifecycle::promote(primary, &wrong).is_err());
    }
    lifecycle::promote(primary, &request).unwrap();
    request
}

async fn progress(
    primary: &mut StandbyDiscovery,
    peer: &mut StandbyDiscovery,
    local_last: i64,
    last: i64,
) -> GetLsnReply {
    let status = lifecycle::advance(primary).await;
    let mut result = lifecycle::completion(&status);
    assert_eq!(result.local.current_role, Primary);
    let Action::GetStatus(local) = status else {
        panic!("missing local status")
    };
    assert_eq!((local.replica.first_lsn, local.replica.last_lsn), (-1, -1));
    result.local.last_lsn = local_last;
    primary.primary_completion(&result).unwrap();
    let Action::GetLsn(target, query) = primary.primary_action(ID).unwrap() else {
        panic!("missing GetLSN")
    };
    assert_eq!(&target, peer.local_node());
    let source = &primary.local_node().clone();
    let header = generation_header(7);
    let mut wrong = *query.clone();
    wrong.replica.instance -= 1;
    assert!(peer.rebuild_get_lsn(source, &header, &wrong).is_err());
    peer.rebuild_get_lsn(source, &header, &query).unwrap();
    let Peer::GetStatus(body) = rebuild::commit_action(peer).await else {
        panic!("missing status")
    };
    let history = peer.rebuild_history(ID).unwrap().clone();
    let mut status = lifecycle::completion(&Action::GetStatus(body));
    status.local.last_lsn = last;
    status.error = -7;
    peer.rebuild_status_reply(&status).unwrap();
    assert!(matches!(peer.rebuild_action(ID), Some(Peer::GetStatus(_))));
    status.error = 0;
    peer.rebuild_status_reply(&status).unwrap();
    peer.rebuild_get_lsn(source, &header, &query).unwrap();
    let Peer::GetLsnReply(to, reply) = peer.rebuild_action(ID).unwrap() else {
        panic!("missing progress")
    };
    assert_eq!(&to, source);
    assert_eq!(reply.deactivation, history);
    assert_eq!(reply.replica.replica.last_lsn, last);
    let mut stale = *reply.clone();
    stale.deactivation.catchup_lsn -= 1;
    assert!(primary
        .primary_get_lsn_reply(&target, &header, &stale)
        .is_err());
    let mut wrong_epoch = *reply.clone();
    wrong_epoch.deactivation.epoch.configuration += 1;
    assert!(primary
        .primary_get_lsn_reply(&target, &header, &wrong_epoch)
        .is_err());
    assert_eq!(
        primary.primary_get_lsn_reply(source, &header, &reply),
        Ok(Disposition::IgnoredStale)
    );
    assert!(primary
        .primary_get_lsn_reply(&target, &generation_header(6), &reply)
        .is_err());
    primary
        .primary_get_lsn_reply(&target, &header, &reply)
        .unwrap();
    assert!(primary.primary_action(ID).is_none());
    *reply
}

async fn catchup_pair(
    primary: &mut StandbyDiscovery,
    peer: &mut StandbyDiscovery,
    progress: &GetLsnReply,
) -> Box<CreateReplica> {
    let header = generation_header(7);
    let s = peer.local_node().clone();
    let catchup = lifecycle::advance(primary).await;
    assert_eq!(
        primary.primary_get_lsn_reply(&s, &header, progress),
        Ok(Disposition::IgnoredStale)
    );
    let mut rap = lifecycle::completion(&catchup);
    assert_eq!(rap.flags, NativeProxyFlags::CATCH_UP);
    assert!(rap.replicas.0.iter().all(|r| r.state == InBuild));
    assert!(primary.primary_completion(&rap).is_err());
    rap.local.last_lsn = rap.replicas.0[0].last_lsn;
    rap.local.replication_endpoint = "tcp://new-primary".into();
    primary.primary_completion(&rap).unwrap();
    let Action::CreateReplica(create) = lifecycle::advance(primary).await else {
        panic!("missing Secondary create")
    };
    assert_eq!(create.deactivation.epoch, rap.unit.current);
    assert_eq!(create.deactivation.catchup_lsn, rap.local.last_lsn);
    create
}

async fn build_pair(
    primary: &mut StandbyDiscovery,
    peer: &mut StandbyDiscovery,
    progress: &GetLsnReply,
    create: &CreateReplica,
) -> Box<Deactivate> {
    let build = open_pair(primary, peer, progress, create).await;
    let Action::BuildIdle(local, remote) = &build else {
        panic!("missing build")
    };
    assert_eq!(remote.replication_endpoint, "tcp://idle");
    let mut built = BuildCompletion {
        local: local.replica.clone(),
        unit: local.unit.clone(),
        remote: *remote.clone(),
        error: -7,
        detail: Default::default(),
    };
    primary.primary_build_reply(&built).unwrap();
    assert_eq!(primary.primary_action(ID), Some(build));
    built.error = 0;
    primary.primary_build_reply(&built).unwrap();
    let Action::Deactivate(_, deactivate) = lifecycle::advance(primary).await else {
        panic!("missing deactivate")
    };
    assert_eq!(deactivate.configuration.replicas.0[1].state, Ready);
    assert_eq!(deactivate.deactivation, create.deactivation);
    deactivate
}

async fn open_pair(
    primary: &mut StandbyDiscovery,
    peer: &mut StandbyDiscovery,
    progress: &GetLsnReply,
    create: &CreateReplica,
) -> Action {
    let header = generation_header(7);
    let p = primary.local_node().clone();
    let s = peer.local_node().clone();
    let mut regressive = create.clone();
    regressive.deactivation.catchup_lsn = progress.deactivation.catchup_lsn - 1;
    assert_eq!(
        peer.create_replica(&p, &header, &regressive),
        Ok(Disposition::IgnoredPending)
    );
    assert!(peer.rebuild_updates().next().is_none());
    assert_eq!(
        peer.create_replica(&p, &header, create),
        Ok(Disposition::Applied)
    );
    let open = rebuild::commit_action(peer).await;
    let completion = rebuild::completion(&open);
    assert_eq!(
        completion.replica.previous_role,
        progress.replica.replica.previous_role
    );
    assert_eq!(completion.replica.current_role, Idle);
    peer.rebuild_open_reply(&completion).unwrap();
    let Peer::CreateReplicaReply(_, opened) = rebuild::commit_action(peer).await else {
        panic!("missing create reply")
    };
    assert_eq!(peer.rebuild_history(ID), Some(&progress.deactivation));
    primary.primary_create_reply(&s, &header, &opened).unwrap();
    lifecycle::advance(primary).await
}

async fn deactivate_pair(
    primary: &StandbyDiscovery,
    peer: &mut StandbyDiscovery,
    deactivate: &Deactivate,
) -> Box<DeactivateReply> {
    let header = generation_header(7);
    let p = primary.local_node().clone();
    let mut wrong = deactivate.clone();
    wrong.deactivation.catchup_lsn += 1;
    assert!(peer.deactivate_rebuild(&p, &header, &wrong).is_err());
    peer.deactivate_rebuild(&p, &header, deactivate).unwrap();
    let Peer::DeactivateReply(_, ack) = rebuild::commit_action(peer).await else {
        panic!("missing deactivate reply")
    };
    assert_eq!(peer.rebuild_history(ID), Some(&deactivate.deactivation));
    ack
}

async fn rebuild_pair(
    primary: &mut StandbyDiscovery,
    peer: &mut StandbyDiscovery,
    progress: &GetLsnReply,
) -> Action {
    let create = catchup_pair(primary, peer, progress).await;
    let deactivate = build_pair(primary, peer, progress, &create).await;
    let ack = deactivate_pair(primary, peer, &deactivate).await;
    primary
        .primary_deactivate_reply(peer.local_node(), &generation_header(7), &ack)
        .unwrap();
    lifecycle::advance(primary).await
}

async fn activate_pair(
    primary: &mut StandbyDiscovery,
    peer: &mut StandbyDiscovery,
    action: Action,
) -> Box<ActivateReply> {
    let Action::Activate(_, activate) = action else {
        panic!("missing activate")
    };
    let header = generation_header(7);
    peer.activate_rebuild(primary.local_node(), &header, &activate)
        .unwrap();
    let Peer::UpdateConfiguration(config) = rebuild::commit_action(peer).await else {
        panic!("missing role change")
    };
    peer.rebuild_activation_reply(&ConfigurationCompletion {
        unit: config.unit,
        local: config.replicas.0[1].clone(),
        replicas: config.replicas,
        flags: NativeProxyFlags::NONE,
        error: 0,
    })
    .unwrap();
    let Peer::ActivateReply(_, ack) = rebuild::commit_action(peer).await else {
        panic!("missing ActivateReply")
    };
    primary
        .primary_activate_reply(peer.local_node(), &header, &ack)
        .unwrap();
    ack
}

async fn finish_pair(primary: &mut StandbyDiscovery, peer: &mut StandbyDiscovery, action: Action) {
    let ack = activate_pair(primary, peer, action).await;
    let end = lifecycle::advance(primary).await;
    let mut rap = lifecycle::completion(&end);
    assert_eq!(rap.flags, NativeProxyFlags::END_RECONFIGURATION);
    rap.local.last_lsn = rap.replicas.0[0].last_lsn;
    primary.primary_completion(&rap).unwrap();
    let Action::Reply(result) = lifecycle::advance(primary).await else {
        panic!("missing FM reply")
    };
    assert_eq!(result.unit.previous, Epoch::default());
    assert_eq!(result.replicas.0[1], ack.replica);
    assert!(result
        .replicas
        .0
        .iter()
        .all(|r| r.state == Ready && r.previous_role == NativeReplicaRole::None));
}

#[tokio::test]
async fn uncertain_progress_selection_blocks_catchup_and_restart_until_resolution() {
    let (mut primary, store, hooks) =
        post_fixup_at(&peer_source(), [saved()], Duration::from_millis(100)).await;
    let (mut peer, other, _) = post_fixup([destination()], WAIT).await;
    let result = admit(&mut primary, &mut peer).await;
    for (model, replica) in [
        (&mut primary, &result.replicas.0[0]),
        (&mut peer, &result.replicas.0[1]),
    ] {
        model.transient_fault(ID, replica).unwrap();
        assert_eq!(model.restart_host_down(ID, replica), Disposition::Applied);
    }
    let p = reopen(&mut primary, TIMER).await;
    let s = reopen(&mut peer, TIMER).await;
    let request = bind(&mut primary, &mut peer, &p, &s);
    let (entered, release) = hooks.pause(true);
    let write = primary.submit_stored_primary(ID).unwrap();
    entered.await.unwrap();
    assert!(primary.primary_action(ID).is_none());
    release.send(()).unwrap();
    assert!(write.wait().await.is_err());
    assert!(matches!(primary.poll_primary(ID), Err(Failure::Store(_))));
    let progress = progress(&mut primary, &mut peer, 12, 12).await;
    let (entered, release) = hooks.pause(false);
    let write = primary.submit_stored_primary(ID).unwrap();
    entered.await.unwrap();
    assert!(write.wait().await.is_err());
    assert_eq!(primary.poll_primary(ID), Err(Failure::Unknown));
    assert_eq!(
        lifecycle::promote(&mut primary, &request),
        Ok(Disposition::IgnoredPending)
    );
    assert_eq!(
        primary.transient_fault(ID, &p.replica),
        Err(Failure::Capacity)
    );
    assert!(primary.submit_stored_primary(ID).is_err());
    assert!(primary.primary_action(ID).is_none());
    release.send(()).unwrap();
    write.resolve(WAIT).await.unwrap();
    assert_eq!(primary.poll_primary(ID), Ok(Disposition::Applied));
    assert!(matches!(
        primary.primary_action(ID),
        Some(Action::UpdateConfiguration(_, NativeProxyFlags::CATCH_UP))
    ));
    assert_eq!(
        primary.primary_get_lsn_reply(&s.replica.node, &generation_header(7), &progress),
        Ok(Disposition::IgnoredStale)
    );
    other.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_recovery_redirects_or_rebuilds_and_only_reports_committed_roles() {
    for step in 0..3 {
        let dir = private_directory();
        let p = dir.0.join("primary.sqlite");
        let s = dir.0.join("secondary.sqlite");
        let pid = Identity {
            deployment: "pair".into(),
            node: "primary".into(),
        };
        let sid = Identity {
            deployment: "pair".into(),
            node: "secondary".into(),
        };
        let (mut primary, store) = seed(&p, &pid, saved()).await;
        let (mut peer, other) = seed(&s, &sid, destination()).await;
        admit(&mut primary, &mut peer).await;
        drop((primary, peer));
        store.close().await.unwrap();
        other.close().await.unwrap();
        let (mut primary, store) = load(&p, &pid, peer_source()).await;
        let (mut peer, other) = load(&s, &sid, admission().local_node).await;
        start(&mut primary, true);
        start(&mut peer, true);
        let local = reopen(&mut primary, 0).await;
        let remote = reopen(&mut peer, 0).await;
        let request = bind(&mut primary, &mut peer, &local, &remote);
        let progress = progress(&mut primary, &mut peer, 12, if step == 0 { 13 } else { 10 }).await;
        if step == 0 {
            let Action::ChangeConfiguration(change) = lifecycle::advance(&mut primary).await else {
                panic!("missing redirect")
            };
            assert_eq!(change.replicas.0[0].last_lsn, -1);
            assert_eq!(change.replicas.0[1].last_lsn, 13);
        } else {
            let activate = rebuild_pair(&mut primary, &mut peer, &progress).await;
            if step == 2 {
                finish_pair(&mut primary, &mut peer, activate).await;
            }
        }
        drop((primary, peer));
        store.close().await.unwrap();
        other.close().await.unwrap();
        for (path, identity, owner) in [(&p, &pid, local), (&s, &sid, remote)] {
            let (mut model, store) = load(path, identity, owner.replica.node).await;
            start(&mut model, false);
            let down = model.take_report(0).unwrap().unwrap();
            let info = &down.replicas.0[0];
            assert_eq!(info.unit.current, request.configuration.unit.current);
            assert_eq!(
                info.unit.previous,
                if step == 2 {
                    Epoch::default()
                } else {
                    owner.unit.current
                }
            );
            assert_eq!(
                info.intermediate,
                if step == 1 {
                    info.unit.current
                } else {
                    Epoch::default()
                }
            );
            assert_eq!(info.replicas.0.len(), 2);
            let r = &info.replicas.0[0];
            assert_eq!(r.description.state, StandBy);
            if step == 1 && owner.replica.current_role == Secondary {
                assert_eq!(r.description.current_role, Idle);
                assert_eq!(r.intermediate_role, Secondary);
            }
            assert!(info.replicas.0.iter().all(|r| r.description.last_lsn == -1));
            drop(model);
            store.close().await.unwrap();
        }
    }
}
