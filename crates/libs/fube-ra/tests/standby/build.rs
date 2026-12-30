//! ReconfigurationAgent.cpp:1848-2140,2850-2938,4027-4150 and
//! Test.StateMachine.cpp:5575-5615.
use super::*;
use StandbyBuildAction as Work;

#[path = "membership.rs"]
mod membership;

const ID: EntityId = [1; 16];

fn saved() -> (AddInstance, StandbyLoad) {
    let mut body = down(1);
    body.replica.node = peer_source();
    body.replica.id = 71;
    body.unit.target = 2;
    body.unit.minimum = 1;
    body.service.target = 2;
    body.service.version = body.replica.version.clone();
    let load = StandbyLoad::BuildPrimary {
        epoch: body.unit.current,
        catchup_lsn: 5,
    };
    (body, load)
}

async fn open(model: &mut StandbyDiscovery) -> AddInstance {
    assert_eq!(start(model, true), [ID]);
    model
        .submit_stored_reopen(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    model.poll_reopen(ID, 0).unwrap();
    let open = model.reopening().next().unwrap().clone();
    model.registered(&open.unit, &open.replica).unwrap();
    model.reopen_reply(&reopened(&open)).unwrap();
    let up = model.take_report(0).unwrap().unwrap();
    reply(model, &up).unwrap();
    open
}

async fn promote(model: &mut StandbyDiscovery) -> AddInstance {
    model.bind_build_peer(ID, admission().local_node).unwrap();
    let mut local = open(model).await;
    let request = lifecycle::intent(&local);
    lifecycle::promote(model, &request).unwrap();
    let mut action = lifecycle::advance(model).await;
    for _ in 0..3 {
        model
            .primary_completion(&lifecycle::completion(&action))
            .unwrap();
        action = lifecycle::advance(model).await;
    }
    let StandbyPrimaryAction::Reply(reply) = action else {
        panic!("not promoted")
    };
    local.unit = reply.unit;
    local.replica = reply.replicas.0[0].clone();
    local
}

fn idle(primary: &AddInstance) -> AddReplica {
    let mut request = primary.clone();
    request.replica = Replica {
        node: admission().local_node,
        id: 40,
        instance: 51,
        current_role: NativeReplicaRole::Idle,
        state: NativeReplicaState::InBuild,
        version: request.service.version.clone(),
        ..Default::default()
    };
    request
}

fn add_idle(model: &mut StandbyDiscovery, request: &AddReplica) -> Result<Disposition> {
    model.add_replica(&admission().fm_source, &generation_header(7), request)
}

fn remove_idle(model: &mut StandbyDiscovery, request: &RemoveReplica) -> Result<Disposition> {
    model.remove_replica(&admission().fm_source, &generation_header(7), request)
}

async fn advance(model: &mut StandbyDiscovery) -> Work {
    assert!(model.build_action(ID).is_none());
    assert_eq!(model.build_updates().collect::<Vec<_>>(), [ID]);
    model.submit_stored_build(ID).unwrap().wait().await.unwrap();
    assert_eq!(model.poll_build(ID), Ok(Disposition::Applied));
    model.build_action(ID).unwrap()
}

fn completion(work: &Work) -> BuildCompletion {
    let (Work::BuildIdle(local, remote) | Work::RemoveIdle(local, remote)) = work else {
        panic!("expected RAP work")
    };
    BuildCompletion {
        unit: local.unit.clone(),
        local: local.replica.clone(),
        remote: *remote.clone(),
        error: 0,
        detail: Default::default(),
    }
}

async fn building(model: &mut StandbyDiscovery, request: &AddReplica) -> Work {
    add_idle(model, request).unwrap();
    let Work::CreateReplica(create) = advance(model).await else {
        panic!("missing create")
    };
    let mut remote = create.replica.0.replica;
    remote.replication_endpoint = "tcp://idle".into();
    model
        .create_replica_reply(
            &remote.node.clone(),
            &generation_header(7),
            &CreateReplicaReply {
                unit: request.unit.clone(),
                replica: remote,
                error: 0,
            },
        )
        .unwrap();
    advance(model).await
}

#[tokio::test]
async fn persisted_pair_waits_for_copy_and_removal_commits_and_replays_only_the_owned_reply() {
    let (mut primary, store, hooks) = post_fixup_at(&peer_source(), [saved()], WAIT).await;
    let local = promote(&mut primary).await;
    let mut dest = saved().0;
    dest.replica.node = admission().local_node;
    dest.replica.id = 40;
    dest.replica.current_role = NativeReplicaRole::Idle;
    let load = StandbyLoad::Rebuild {
        epoch: dest.unit.current,
        catchup_lsn: 5,
    };
    let (mut peer, peer_store, _) = post_fixup([(dest, load)], WAIT).await;
    peer.bind_rebuild_primary(ID, local.replica.clone())
        .unwrap();
    let remote = open(&mut peer).await;
    let request = idle(&local);
    assert_eq!(remote.replica.instance, request.replica.instance);
    assert!(primary
        .add_replica(&peer_source(), &generation_header(7), &request)
        .is_err());
    assert!(primary
        .add_replica(&admission().fm_source, &generation_header(6), &request)
        .is_err());
    assert_eq!(add_idle(&mut primary, &request), Ok(Disposition::Applied));
    let create = advance(&mut primary).await;
    let Work::CreateReplica(body) = &create else {
        panic!("expected CreateReplica")
    };
    assert_eq!(body.deactivation.epoch, local.unit.current);
    assert_eq!(body.deactivation.catchup_lsn, 9);
    add_idle(&mut primary, &request).unwrap();
    assert_eq!(primary.build_action(ID), Some(create.clone()));
    let opened = rebuild::built(&mut peer, body).await;
    let node = &opened.replica.node;
    let mut stale = opened.clone();
    stale.replica.instance -= 1;
    assert_eq!(
        primary.create_replica_reply(node, &generation_header(7), &stale),
        Ok(Disposition::IgnoredStale)
    );
    primary
        .create_replica_reply(node, &generation_header(7), &opened)
        .unwrap();
    let build = advance(&mut primary).await;
    let mut done = completion(&build);
    done.error = -7;
    primary.build_idle_reply(&done).unwrap();
    assert!(primary.build_action(ID).is_none());
    add_idle(&mut primary, &request).unwrap();
    assert_eq!(primary.build_action(ID), Some(build.clone()));
    done.error = 0;
    primary.build_idle_reply(&done).unwrap();
    let (entered, release) = hooks.pause(true);
    let ticket = primary.submit_stored_build(ID).unwrap();
    entered.await.unwrap();
    assert!(primary.build_action(ID).is_none());
    assert_eq!(
        remove_idle(&mut primary, &request),
        Ok(Disposition::IgnoredPending)
    );
    release.send(()).unwrap();
    assert!(ticket.wait().await.is_err());
    assert!(matches!(primary.poll_build(ID), Err(Failure::Store(_))));
    let result = advance(&mut primary).await;
    let Work::AddReplicaReply(ready) = &result else {
        panic!("expected AddReplicaReply")
    };
    assert_eq!(ready.replica.state, NativeReplicaState::Ready);
    assert_eq!(ready.replica.current_role, NativeReplicaRole::Idle);
    assert_eq!(
        ready.replica.replication_endpoint,
        opened.replica.replication_endpoint
    );
    let writes = operations(&hooks);
    add_idle(&mut primary, &request).unwrap();
    assert_eq!(primary.build_action(ID), Some(result.clone()));
    assert_eq!(operations(&hooks), writes);
    let mut remove = request.clone();
    remove.replica = ready.replica.clone();
    remove_idle(&mut primary, &remove).unwrap();
    let removal = advance(&mut primary).await;
    assert_eq!(
        primary.build_idle_reply(&done),
        Ok(Disposition::IgnoredStale)
    );
    let mut removed = completion(&removal);
    assert_eq!(removed.remote.state, NativeReplicaState::Dropped);
    removed.error = -9;
    primary.remove_idle_reply(&removed).unwrap();
    assert!(primary.build_action(ID).is_none());
    remove_idle(&mut primary, &remove).unwrap();
    assert_eq!(primary.build_action(ID), Some(removal));
    removed.error = 0;
    removed.remote.state = NativeReplicaState::Ready;
    primary.remove_idle_reply(&removed).unwrap();
    let result = advance(&mut primary).await;
    assert!(matches!(&result, Work::RemoveReplicaReply(reply) if reply.replica == removed.remote));
    remove_idle(&mut primary, &remove).unwrap();
    assert_eq!(primary.build_action(ID), Some(result));
    assert_eq!(
        add_idle(&mut primary, &request),
        Ok(Disposition::IgnoredStale)
    );
    assert!(matches!(
        peer.rebuild_action(ID),
        Some(StandbyRebuildAction::CreateReplicaReply(..))
    ));
    peer_store.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn higher_instance_add_retires_the_original_build_before_explicit_retry() {
    let (mut model, store, _) = post_fixup_at(&peer_source(), [saved()], WAIT).await;
    let original = idle(&promote(&mut model).await);
    let build = building(&mut model, &original).await;
    let mut next = original.clone();
    next.replica.instance += 1;
    add_idle(&mut model, &next).unwrap();
    let remove = advance(&mut model).await;
    let removed = completion(&remove);
    assert_eq!(removed.remote.instance, original.replica.instance);
    let mut wrong = removed.clone();
    wrong.remote.instance += 1;
    assert_eq!(
        model.remove_idle_reply(&wrong),
        Ok(Disposition::IgnoredStale)
    );
    assert_eq!(
        model.build_idle_reply(&completion(&build)),
        Ok(Disposition::IgnoredStale)
    );
    model.remove_idle_reply(&removed).unwrap();
    assert!(
        matches!(advance(&mut model).await, Work::RemoveReplicaReply(body)
        if body.replica.instance == original.replica.instance)
    );
    add_idle(&mut model, &next).unwrap();
    assert!(
        matches!(advance(&mut model).await, Work::CreateReplica(body)
        if body.replica.0.replica == next.replica)
    );
    assert_eq!(
        remove_idle(&mut model, &original),
        Ok(Disposition::IgnoredStale)
    );
    assert_eq!(
        model.remove_idle_reply(&removed),
        Ok(Disposition::IgnoredStale)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn already_exists_requires_an_exact_current_configuration_refresh_before_retry() {
    let (mut model, store, _) = post_fixup_at(&peer_source(), [saved()], WAIT).await;
    let request = idle(&promote(&mut model).await);
    let build = building(&mut model, &request).await;
    let mut result = completion(&build);
    let mut foreign = result.clone();
    foreign.local.instance += 1;
    assert_eq!(
        model.build_idle_reply(&foreign),
        Ok(Disposition::IgnoredStale)
    );
    result.error = 0x8007_1bfd_u32 as i32 as i64;
    model.build_idle_reply(&result).unwrap();
    assert!(model.build_action(ID).is_none());
    add_idle(&mut model, &request).unwrap();
    let Some(Work::RefreshConfiguration(config, target)) = model.build_action(ID) else {
        panic!("expected an update, not another copy or FM reply")
    };
    assert_eq!(config.replicas.0, [result.local.clone()]);
    result.error = 0;
    assert_eq!(
        model.build_idle_reply(&result),
        Ok(Disposition::IgnoredStale)
    );
    let mut refresh = ConfigurationCompletion {
        unit: config.unit,
        local: result.local.clone(),
        replicas: config.replicas,
        flags: NativeProxyFlags::CATCH_UP,
        error: 0,
    };
    assert_eq!(
        model.build_refresh_reply(&target, &refresh),
        Ok(Disposition::IgnoredStale)
    );
    refresh.flags = NativeProxyFlags::NONE;
    let mut stale = *target.clone();
    stale.instance -= 1;
    assert_eq!(
        model.build_refresh_reply(&stale, &refresh),
        Ok(Disposition::IgnoredStale)
    );
    refresh.error = -7;
    model.build_refresh_reply(&target, &refresh).unwrap();
    assert!(model.build_action(ID).is_none());
    add_idle(&mut model, &request).unwrap();
    assert!(matches!(
        model.build_action(ID),
        Some(Work::RefreshConfiguration(..))
    ));
    refresh.error = 0;
    model.build_refresh_reply(&target, &refresh).unwrap();
    assert!(model.build_action(ID).is_none());
    add_idle(&mut model, &request).unwrap();
    assert_eq!(model.build_action(ID), Some(build));
    model.build_idle_reply(&result).unwrap();
    assert!(matches!(advance(&mut model).await, Work::AddReplicaReply(reply) if reply.error == 0));
    store.close().await.unwrap();
}

#[tokio::test]
async fn missing_creating_and_failed_idles_remove_without_rap() {
    for phase in ["missing", "creating", "failed"] {
        let (mut model, store, _) = post_fixup_at(&peer_source(), [saved()], WAIT).await;
        let request = idle(&promote(&mut model).await);
        let mut reply = CreateReplicaReply {
            unit: request.unit.clone(),
            replica: request.replica.clone(),
            error: -19,
        };
        if phase != "missing" {
            add_idle(&mut model, &request).unwrap();
            assert!(matches!(advance(&mut model).await, Work::CreateReplica(_)));
        }
        if phase == "failed" {
            model
                .create_replica_reply(&request.replica.node, &generation_header(7), &reply)
                .unwrap();
            assert!(
                matches!(advance(&mut model).await, Work::AddReplicaReply(body) if *body == reply)
            );
        }
        remove_idle(&mut model, &request).unwrap();
        assert!(
            matches!(advance(&mut model).await, Work::RemoveReplicaReply(body)
            if body.replica == request.replica && body.error == 0)
        );
        reply.error = 0;
        reply.replica.replication_endpoint = "tcp://late".into();
        assert_eq!(
            model.create_replica_reply(&request.replica.node, &generation_header(7), &reply),
            Ok(Disposition::IgnoredStale)
        );
        assert_eq!(
            add_idle(&mut model, &request),
            Ok(Disposition::IgnoredStale)
        );
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn sqlite_restart_drops_remote_idle_state_and_requires_fresh_primary_and_peer_authority() {
    for stage in ["building", "ready", "removing"] {
        let dir = private_directory();
        let path = dir.0.join("ra.sqlite");
        let identity = Identity {
            deployment: "primary".into(),
            node: "node".into(),
        };
        let store = Store::create_new(&path, identity.clone(), StoreSettings::default())
            .await
            .unwrap();
        let key = RecordId::new("ra/entity/v1", "01".repeat(16));
        let (body, load) = saved();
        store
            .submit(Request::Insert(Record {
                key: key.clone(),
                value: encode(&body).unwrap(),
            }))
            .unwrap()
            .wait()
            .await
            .unwrap();
        let owner = FmSession {
            source: admission().fm_source,
            generation: admission().generation,
        };
        let mut model = StandbyDiscovery::from_post_fixup(
            &peer_source(),
            owner.clone(),
            NodeDescription::default(),
            Arc::new(store.clone()),
            [(key, body, load)],
            Settings::default(),
        )
        .unwrap();
        let request = idle(&promote(&mut model).await);
        let old = completion(&building(&mut model, &request).await);
        if stage == "ready" {
            model.build_idle_reply(&old).unwrap();
            assert!(matches!(
                advance(&mut model).await,
                Work::AddReplicaReply(_)
            ));
        } else if stage == "removing" {
            remove_idle(&mut model, &request).unwrap();
            assert!(matches!(advance(&mut model).await, Work::RemoveIdle(..)));
        }
        drop(model);
        store.close().await.unwrap();
        let mut store = Store::open_existing(&path, identity, StoreSettings::default())
            .await
            .unwrap();
        let mut local = peer_source();
        local.instance += 1;
        let mut loaded = StandbyDiscovery::load(
            &local,
            owner,
            NodeDescription::default(),
            &mut store,
            Settings::default(),
        )
        .await
        .unwrap();
        assert!(loaded.build_action(ID).is_none());
        assert_eq!(
            add_idle(&mut loaded, &request),
            Ok(Disposition::IgnoredNotReady)
        );
        let open = open(&mut loaded).await;
        assert_eq!(open.unit, request.unit);
        assert_eq!(open.replica.instance, old.local.instance + 1);
        assert_eq!(
            add_idle(&mut loaded, &request),
            Ok(Disposition::IgnoredNotReady)
        );
        assert_eq!(loaded.build_idle_reply(&old), Ok(Disposition::IgnoredStale));
        let intent = lifecycle::intent(&open);
        lifecycle::promote(&mut loaded, &intent).unwrap();
        let mut action = lifecycle::advance(&mut loaded).await;
        for _ in 0..3 {
            loaded
                .primary_completion(&lifecycle::completion(&action))
                .unwrap();
            action = lifecycle::advance(&mut loaded).await;
        }
        let StandbyPrimaryAction::Reply(reply) = action else {
            panic!("expected promotion")
        };
        let mut newer = request;
        newer.unit = reply.unit;
        assert!(add_idle(&mut loaded, &newer).is_err());
        assert!(loaded.build_action(ID).is_none());
        drop(loaded);
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn uncertain_remove_keeps_late_copy_fenced_and_does_not_reissue() {
    let (mut model, store, hooks) =
        post_fixup_at(&peer_source(), [saved()], Duration::from_millis(100)).await;
    let request = idle(&promote(&mut model).await);
    let build = building(&mut model, &request).await;
    remove_idle(&mut model, &request).unwrap();
    let removal = advance(&mut model).await;
    model.remove_idle_reply(&completion(&removal)).unwrap();
    let (entered, release) = hooks.pause(false);
    let op = model.submit_stored_build(ID).unwrap();
    entered.await.unwrap();
    assert!(op.wait().await.is_err());
    assert_eq!(model.poll_build(ID), Err(Failure::Unknown));
    assert!(model.build_action(ID).is_none());
    assert!(model.submit_stored_build(ID).is_err());
    assert_eq!(
        model.transient_fault(ID, &completion(&build).local),
        Err(Failure::Capacity)
    );
    assert_eq!(
        model.build_idle_reply(&completion(&build)),
        Ok(Disposition::IgnoredStale)
    );
    release.send(()).unwrap();
    op.resolve(WAIT).await.unwrap();
    assert_eq!(model.poll_build(ID), Ok(Disposition::Applied));
    assert!(matches!(
        model.build_action(ID),
        Some(Work::RemoveReplicaReply(_))
    ));
    assert_eq!(
        model.build_idle_reply(&completion(&build)),
        Ok(Disposition::IgnoredStale)
    );
    store.close().await.unwrap();
}
