//! OpenSF Test.StateMachine.cpp:6318-6360,6796-6833,6860-6924.
use super::*;
use NativeReplicaRole::{Idle, Primary, Secondary};
use StandbyRebuildAction as Work;

const ID: EntityId = [1; 16];

#[tokio::test]
async fn forced_deactivate_restarts_the_bound_secondary_without_a_history_update_or_peer_reply() {
    let (mut model, store, _) = post_fixup([saved(Secondary)], WAIT).await;
    let body = open(&mut model).await;
    let history = model.rebuild_history(ID).unwrap().clone();
    let mut primary = primary();
    primary.previous_role = NativeReplicaRole::None;
    let mut local = body.replica.clone();
    local.state = NativeReplicaState::Ready;
    let mut unit = body.unit.clone();
    unit.previous = unit.current;
    unit.current.configuration += 0x1_0000_0001;
    let mut request = Deactivate {
        configuration: Configuration {
            unit,
            service: body.service.clone(),
            replicas: fubst::serde::ObjectArray(vec![primary, local]),
        },
        force: true,
        deactivation: history.clone(),
    };
    let send = |model: &mut StandbyDiscovery, request: &Deactivate| {
        model.deactivate_rebuild(&peer_source(), &generation_header(7), request)
    };
    assert!(send(&mut model, &request).is_err());
    request.deactivation = ReplicaDeactivationInfo::default();
    assert_eq!(send(&mut model, &request), Ok(Disposition::Applied));
    let (close, flags) = model.restart_closes().next().unwrap();
    assert_eq!(close.unit, body.unit);
    assert!(flags.is_empty());
    model
        .restart_close_reply(&CloseCompletion {
            unit: close.unit,
            replica: close.replica,
            error: 0,
        })
        .unwrap();
    model
        .submit_stored_reopen(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    model.poll_reopen(ID, TIMER).unwrap();
    let next = model.reopening().next().unwrap().clone();
    model.registered(&next.unit, &next.replica).unwrap();
    model.reopen_reply(&reopened(&next)).unwrap();
    assert_eq!(model.rebuild_history(ID), Some(&history));
    assert!(model.rebuild_action(ID).is_none());
    assert!(send(&mut model, &request).is_err());
    assert!(model.restart_closes().next().is_none());
    store.close().await.unwrap();
}

#[tokio::test]
async fn data_loss_restarts_the_available_idle_and_requires_a_fresh_create() {
    let (mut model, store, _) = post_fixup([saved(Idle)], WAIT).await;
    let body = open(&mut model).await;
    let original = create(body, Idle);
    let idle = built(&mut model, &original).await;
    let mut next = original.clone();
    next.replica.0.unit.previous = idle.unit.current;
    next.replica.0.unit.current.data_loss += 1;
    next.replica.0.replica.previous_role = Secondary;
    next.replica.0.replica.current_role = Secondary;
    next.deactivation.epoch = next.replica.0.unit.current;
    assert_eq!(submit(&mut model, &next), Ok(Disposition::Applied));
    assert!(model.rebuild_action(ID).is_none());
    let (close, flags) = model.restart_closes().next().unwrap();
    assert_eq!(close.unit, idle.unit);
    assert!(flags.is_empty());
    model
        .restart_close_reply(&CloseCompletion {
            unit: close.unit,
            replica: close.replica,
            error: 0,
        })
        .unwrap();
    model
        .submit_stored_reopen(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    model.poll_reopen(ID, TIMER).unwrap();
    let reopen = model.reopening().next().unwrap().clone();
    assert_eq!(reopen.replica.instance, idle.replica.instance + 1);
    assert_eq!(reopen.unit, idle.unit);
    let down = model.take_report(TIMER).unwrap().unwrap();
    assert!(!local(&down).up);
    assert_eq!(local(&down).instance, idle.replica.instance);
    model.registered(&reopen.unit, &reopen.replica).unwrap();
    model.reopen_reply(&reopened(&reopen)).unwrap();
    assert!(model.rebuild_action(ID).is_none());
    assert_eq!(submit(&mut model, &next), Ok(Disposition::IgnoredStale));
    let up = model.take_report(2 * TIMER).unwrap().unwrap();
    assert_eq!(local(&up).instance, reopen.replica.instance);
    assert!(local(&up).up);
    next.replica.0.replica.instance = reopen.replica.instance;
    let rebuilt = built(&mut model, &next).await;
    assert_eq!(rebuilt.unit.current, next.replica.0.unit.current);
    assert_eq!(model.rebuild_history(ID), Some(&original.deactivation));
    store.close().await.unwrap();
}

#[tokio::test]
async fn reopen_policy_retries_change_role_then_aborts_the_still_open_replica() {
    let (mut model, store, _) = post_fixup([saved(Secondary)], WAIT).await;
    let body = open(&mut model).await;
    model
        .config()
        .set(RetryState::Reopening, Threshold::Warning, 1);
    model
        .config()
        .set(RetryState::Reopening, Threshold::Drop, 2);
    submit(&mut model, &create(body, Secondary)).unwrap();
    let mut failed = completion(&commit_action(&mut model).await);
    failed.error = -7;
    model.rebuild_open_reply(&failed).unwrap();
    assert_eq!(
        model.reopen_health(ID).unwrap().event,
        HealthEvent::OpenWarning
    );
    let last = model.rebuild_action(ID).unwrap();
    assert_eq!(completion(&last).flags, NativeProxyFlags::ABORT);
    assert_eq!(
        model.rebuild_open_reply(&failed),
        Ok(Disposition::IgnoredStale)
    );
    failed.flags = NativeProxyFlags::ABORT;
    model.rebuild_open_reply(&failed).unwrap();
    assert!(model.rebuild_action(ID).is_none());
    assert!(model.delete_closes().next().is_none());
    model
        .submit_stored_delete(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    model.poll_delete(ID, TIMER).unwrap();
    assert_eq!(model.delete_stage(ID), Some(StandbyDeleteStage::Abort));
    assert_eq!(
        model.delete_closes().next().unwrap().1,
        NativeProxyFlags::ABORT
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn uncertain_change_role_write_keeps_the_old_history_and_releases_only_once() {
    let (mut model, store, hooks) = post_fixup([saved(Idle)], Duration::from_millis(100)).await;
    let body = open(&mut model).await;
    let original = model.rebuild_history(ID).unwrap().clone();
    let request = create(body.clone(), Idle);
    submit(&mut model, &request).unwrap();
    let (entered, release) = hooks.pause(false);
    let op = model.submit_stored_rebuild(ID).unwrap();
    entered.await.unwrap();
    assert!(op.wait().await.is_err());
    assert_eq!(model.poll_rebuild(ID), Err(Failure::Unknown));
    assert!(model.submit_stored_rebuild(ID).is_err());
    assert_eq!(
        model.transient_fault(ID, &body.replica),
        Err(Failure::Capacity)
    );
    assert_eq!(model.rebuild_history(ID), Some(&original));
    assert!(model.rebuild_action(ID).is_none());
    release.send(()).unwrap();
    op.resolve(WAIT).await.unwrap();
    assert_eq!(model.poll_rebuild(ID), Ok(Disposition::Applied));
    assert_eq!(model.poll_rebuild(ID), Ok(Disposition::IgnoredStale));
    assert_eq!(model.rebuild_history(ID), Some(&request.deactivation));
    assert!(matches!(
        model.rebuild_action(ID),
        Some(Work::ReplicaOpen(..))
    ));
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_reload_retains_rebuild_history_without_restoring_the_peer_or_activation() {
    for (role, closing) in [(Idle, false), (Secondary, false), (Secondary, true)] {
        let dir = private_directory();
        let path = dir.0.join("ra.sqlite");
        let identity = Identity {
            deployment: "peer".into(),
            node: "node".into(),
        };
        let store = Store::create_new(&path, identity.clone(), StoreSettings::default())
            .await
            .unwrap();
        let key = RecordId::new("ra/entity/v1", "01".repeat(16));
        let (body, load) = saved(role);
        store
            .submit(Request::Insert(Record {
                key: key.clone(),
                value: encode(&body).unwrap(),
            }))
            .unwrap()
            .wait()
            .await
            .unwrap();
        let mut model = StandbyDiscovery::from_post_fixup(
            &admission().local_node,
            FmSession {
                source: admission().fm_source,
                generation: admission().generation,
            },
            NodeDescription::default(),
            Arc::new(store.clone()),
            [(key, body, load)],
            Settings::default(),
        )
        .unwrap();
        let open = open(&mut model).await;
        let request = create(open, role);
        let idle = if closing {
            model
                .config()
                .set(RetryState::Reopening, Threshold::Drop, 1);
            submit(&mut model, &request).unwrap();
            let mut failed = completion(&commit_action(&mut model).await);
            failed.error = -7;
            model.rebuild_open_reply(&failed).unwrap();
            model
                .submit_stored_delete(ID)
                .unwrap()
                .wait()
                .await
                .unwrap();
            model.poll_delete(ID, TIMER).unwrap();
            None
        } else {
            Some(built(&mut model, &request).await)
        };
        let history = model.rebuild_history(ID).cloned();
        drop(model);
        store.close().await.unwrap();
        let mut store = Store::open_existing(&path, identity, StoreSettings::default())
            .await
            .unwrap();
        let mut loaded = crate::storage_load::load(&mut store, 21).await.unwrap();
        assert_eq!(loaded.rebuild_history(ID), history.as_ref());
        assert!(loaded.rebuild_action(ID).is_none());
        start(&mut loaded, true);
        let Some(idle) = idle else {
            assert_eq!(loaded.delete_stage(ID), Some(StandbyDeleteStage::InDrop));
            assert_eq!(loaded.delete_updates().collect::<Vec<_>>(), [ID]);
            assert!(loaded.submit_stored_reopen(ID).is_err());
            drop(loaded);
            store.close().await.unwrap();
            continue;
        };
        loaded
            .submit_stored_reopen(ID)
            .unwrap()
            .wait()
            .await
            .unwrap();
        loaded.poll_reopen(ID, 0).unwrap();
        let reopening = loaded.reopening().next().unwrap().clone();
        assert_eq!(reopening.unit, idle.unit);
        assert_eq!(reopening.replica.previous_role, idle.replica.previous_role);
        assert_eq!(reopening.replica.instance, idle.replica.instance + 1);
        assert!(reopening.replica.replication_endpoint.is_empty());
        loaded.reopen_reply(&reopened(&reopening)).unwrap();
        assert!(submit(&mut loaded, &create(reopening, role)).is_err());
        drop(loaded);
        store.close().await.unwrap();
    }
}

fn saved(role: NativeReplicaRole) -> (AddInstance, StandbyLoad) {
    let mut body = down(1);
    body.unit.target = 2;
    body.unit.minimum = 1;
    body.service.target = 2;
    body.service.version = body.replica.version.clone();
    body.replica.current_role = role;
    let load = StandbyLoad::Rebuild {
        epoch: body.unit.current,
        catchup_lsn: 5,
    };
    (body, load)
}

fn primary() -> Replica {
    Replica {
        node: peer_source(),
        id: 71,
        instance: 72,
        current_role: Primary,
        previous_role: Primary,
        replication_endpoint: "tcp://primary".into(),
        ..Default::default()
    }
}

async fn open(model: &mut StandbyDiscovery) -> AddInstance {
    model.bind_rebuild_primary(ID, primary()).unwrap();
    assert_eq!(start(model, true), [ID]);
    model
        .submit_stored_reopen(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    model.poll_reopen(ID, 0).unwrap();
    let body = model.reopening().next().unwrap().clone();
    model.registered(&body.unit, &body.replica).unwrap();
    model.reopen_reply(&reopened(&body)).unwrap();
    let report = model.take_report(0).unwrap().unwrap();
    assert_eq!(local(&report).current_role, body.replica.current_role);
    reply(model, &report).unwrap();
    body
}

fn create(mut body: AddInstance, role: NativeReplicaRole) -> CreateReplica {
    body.replica.state = NativeReplicaState::InBuild;
    body.replica.current_role = role;
    if role == Secondary {
        body.unit.previous = body.unit.current;
        body.replica.previous_role = Secondary;
    }
    body.unit.current.configuration += 0x1_0000_0001;
    let epoch = body.unit.current;
    CreateReplica::new(
        body,
        ReplicaDeactivationInfo {
            epoch,
            catchup_lsn: 9,
        },
    )
}

fn submit(model: &mut StandbyDiscovery, request: &CreateReplica) -> Result<Disposition> {
    model.create_replica(&peer_source(), &generation_header(7), request)
}

pub(super) async fn commit_action(model: &mut StandbyDiscovery) -> Work {
    assert!(model.rebuild_action(ID).is_none());
    assert_eq!(model.rebuild_updates().collect::<Vec<_>>(), [ID]);
    model
        .submit_stored_rebuild(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(model.poll_rebuild(ID), Ok(Disposition::Applied));
    model.rebuild_action(ID).unwrap()
}

pub(super) fn completion(action: &Work) -> OpenCompletion {
    let Work::ReplicaOpen(body, flags) = action else {
        panic!("expected change role")
    };
    let mut result = complete(body, 0);
    result.flags = *flags;
    result.replica.service_endpoint.clear();
    result.replica.replication_endpoint = "tcp://idle".into();
    result
}

pub(super) async fn built(
    model: &mut StandbyDiscovery,
    request: &CreateReplica,
) -> CreateReplicaReply {
    assert_eq!(submit(model, request), Ok(Disposition::Applied));
    let change = commit_action(model).await;
    let result = completion(&change);
    assert_eq!(result.replica.current_role, Idle);
    assert_eq!(submit(model, request), Ok(Disposition::Applied));
    assert_eq!(model.rebuild_action(ID), Some(change));
    assert_eq!(model.rebuild_open_reply(&result), Ok(Disposition::Applied));
    let Work::CreateReplicaReply(target, body) = commit_action(model).await else {
        panic!("expected peer creation reply")
    };
    assert_eq!(target, peer_source());
    assert_eq!(body.replica.state, NativeReplicaState::InBuild);
    assert_eq!(body.replica.current_role, Idle);
    assert!(model.take_report(TIMER).unwrap().is_none());
    *body
}

#[tokio::test]
async fn create_rebuild_preserves_pc_only_for_a_configured_secondary_and_history_only_for_secondary_intent(
) {
    for (previous, requested) in [
        (Idle, Idle),
        (Secondary, Idle),
        (Idle, Secondary),
        (Secondary, Secondary),
    ] {
        let (mut model, store, hooks) = post_fixup([saved(previous)], WAIT).await;
        let body = open(&mut model).await;
        let history = model.rebuild_history(ID).unwrap().clone();
        let request = create(body.clone(), requested);
        let mut foreign = peer_source();
        foreign.instance += 1;
        assert!(model
            .create_replica(&foreign, &generation_header(7), &request)
            .is_err());
        assert!(model
            .create_replica(&peer_source(), &generation_header(6), &request)
            .is_err());
        let mut stale = request.clone();
        stale.replica.0.replica.instance -= 1;
        assert_eq!(submit(&mut model, &stale), Ok(Disposition::IgnoredStale));
        let reply = built(&mut model, &request).await;
        if previous == Secondary && requested == Secondary {
            assert_eq!(reply.unit.previous, body.unit.current);
            assert_eq!(reply.replica.previous_role, Secondary);
        } else {
            assert_eq!(reply.unit.previous, Epoch::default());
            assert_eq!(reply.replica.previous_role, NativeReplicaRole::None);
        }
        assert_eq!(
            model.rebuild_history(ID),
            Some(if requested == Idle {
                &request.deactivation
            } else {
                &history
            })
        );
        let writes = operations(&hooks);
        submit(&mut model, &request).unwrap();
        assert_eq!(
            model.rebuild_action(ID),
            Some(Work::CreateReplicaReply(peer_source(), Box::new(reply)))
        );
        assert_eq!(operations(&hooks), writes);
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn secondary_build_confirmation_and_idle_admission_both_require_rap_activation() {
    for role in [Idle, Secondary] {
        let (mut model, store, hooks) = post_fixup([saved(role)], WAIT).await;
        let open = open(&mut model).await;
        let request = create(open, role);
        let reply = built(&mut model, &request).await;
        let mut local = reply.replica;
        local.previous_role = role;
        local.current_role = Secondary;
        local.state = NativeReplicaState::Ready;
        let mut unit = reply.unit;
        if role == Idle {
            unit.previous = unit.current;
            unit.current.configuration += 1;
        }
        let history = ReplicaDeactivationInfo {
            epoch: unit.current,
            catchup_lsn: 12,
        };
        let config = Configuration {
            unit: unit.clone(),
            replicas: fubst::serde::ObjectArray(vec![primary(), local.clone()]),
            service: request.replica.0.service.clone(),
        };
        let activate = Activate {
            configuration: config.clone(),
            deactivation: history.clone(),
        };
        let send = |model: &mut StandbyDiscovery| {
            model.activate_rebuild(&peer_source(), &generation_header(7), &activate)
        };
        if role == Secondary {
            assert_eq!(send(&mut model), Ok(Disposition::IgnoredStale));
            let deactivate = Deactivate {
                configuration: config.clone(),
                deactivation: history.clone(),
                force: false,
            };
            model
                .deactivate_rebuild(&peer_source(), &generation_header(7), &deactivate)
                .unwrap();
            assert_ne!(model.rebuild_history(ID), Some(&history));
            assert!(
                matches!(commit_action(&mut model).await, Work::DeactivateReply(target, ack)
                if target == peer_source() && ack.replica.instance == local.instance)
            );
            assert_eq!(model.rebuild_history(ID), Some(&history));
        }
        send(&mut model).unwrap();
        let action = commit_action(&mut model).await;
        assert!(matches!(&action, Work::UpdateConfiguration(c) if **c == config));
        let mut completion = ConfigurationCompletion {
            unit,
            local,
            replicas: config.replicas,
            flags: NativeProxyFlags::NONE,
            error: -7,
        };
        model.rebuild_activation_reply(&completion).unwrap();
        assert_eq!(model.rebuild_action(ID), Some(action));
        completion.error = 0;
        let mut stale = completion.clone();
        stale.replicas.0[0].instance += 1;
        assert_eq!(
            model.rebuild_activation_reply(&stale),
            Ok(Disposition::IgnoredStale)
        );
        model.rebuild_activation_reply(&completion).unwrap();
        let (entered, release) = hooks.pause(true);
        let op = model.submit_stored_rebuild(ID).unwrap();
        entered.await.unwrap();
        assert!(model.rebuild_action(ID).is_none());
        release.send(()).unwrap();
        assert!(op.wait().await.is_err());
        assert!(matches!(model.poll_rebuild(ID), Err(Failure::Store(_))));
        let result = commit_action(&mut model).await;
        assert!(matches!(&result, Work::ActivateReply(target, ack)
            if *target == peer_source() && ack.unit.previous == Epoch::default()
                && ack.replica.current_role == Secondary && ack.replica.previous_role == NativeReplicaRole::None));
        send(&mut model).unwrap();
        assert_eq!(model.rebuild_action(ID), Some(result));
        store.close().await.unwrap();
    }
}
