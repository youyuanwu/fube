//! OpenSF Test.StateMachine.LastReplicaUp and Test.StateMachine.NodeUpAckProcessing.
use super::*;
use fube_ra_store::{Record, RecordId};

mod build;
mod delete;
mod lifecycle;
mod rebuild;
mod recovery;

const TIMER: i64 = 150_000_000;
const WAIT_FOR_REOPEN: i64 = 3_000_000_000;

fn activation(sequence: i64) -> NodeActivateRequest {
    NodeActivateRequest {
        sequence,
        from_fmm: false,
    }
}

#[tokio::test]
async fn activation_reopens_once_without_resetting_initial_reporting() {
    // Node.NodeDeactivationMessageProcessor.cpp:43-60; Node.NodeDeactivationState.cpp:23-76.
    for acknowledged in [false, true] {
        let (mut model, store, hooks) = discovery(vec![down(1)], WAIT).await;
        let header = generation_header(7);
        let fm = admission().fm_source;
        let activate = |model: &mut StandbyDiscovery, sequence| {
            model
                .node_activate(&fm, &header, &activation(sequence))
                .unwrap()
        };
        assert!(activate(&mut model, 5).is_none());
        start(&mut model, false);
        let old = model.take_report(0).unwrap().unwrap();
        if acknowledged {
            reply(&mut model, &old).unwrap();
        }
        let status = model.status();
        for seq in [3, 4] {
            let work = activate(&mut model, seq).unwrap();
            assert_eq!(work.reply.sequence, seq);
            assert!(work.updates.is_empty());
            assert!(!model.activation().unwrap().activated);
        }
        let mut foreign = activation(5);
        foreign.from_fmm = true;
        assert!(model.node_activate(&fm, &header, &foreign).is_err());
        assert!(model
            .node_activate(&fm, &generation_header(6), &activation(5))
            .is_err());
        let work = activate(&mut model, 5).unwrap();
        assert_eq!(work.reply.sequence, 5);
        assert_eq!(work.updates, [[1; 16]]);
        assert_eq!(model.status(), status);
        assert!(model.reopening().next().is_none());
        let (entered, release) = hooks.pause(false);
        let op = model.submit_reopen([1; 16], encode).unwrap();
        entered.await.unwrap();
        for seq in [5, 6] {
            assert!(activate(&mut model, seq).unwrap().updates.is_empty());
        }
        assert_eq!(model.activation().unwrap().sequence, 6);
        release.send(()).unwrap();
        op.wait().await.unwrap();
        model.poll_reopen([1; 16], TIMER).unwrap();
        assert_eq!(model.status(), status);
        let update = model.reopening().next().unwrap().clone();
        model.reopen_reply(&reopened(&update)).unwrap();
        let up = model.take_report(TIMER).unwrap().unwrap();
        assert_eq!(up.last, !acknowledged);
        assert_eq!(local(&up).instance, 51);
        reply(&mut model, &old).unwrap();
        assert_eq!(model.status(), ReplicaUploadStatus::Complete);
        let retry = model.take_report(3 * TIMER).unwrap().unwrap();
        assert!(!retry.last);
        reply(&mut model, &retry).unwrap();
        assert!(activate(&mut model, 7).unwrap().updates.is_empty());
        assert_eq!(operations(&hooks), ["Insert", "Update"]);
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn mixed_startup_joins_lists_and_retries_only_failed_closed_metadata() {
    let (store, mut executor, hooks) = setup(WAIT).await;
    closed_for_upload(&executor, 2).await;
    closed_for_upload(&executor, 3).await;
    run(&executor, remove(body(4), false)).await;
    effects(&executor);
    let (model, persisted, _) = discovery(vec![down(1)], WAIT).await;
    let header = generation_header(7);
    let mut mixed = model.with_volatile(&mut executor).unwrap();
    let registration = mixed.registration().unwrap();
    assert!(registration.any_replica_found);
    assert_eq!(registration.packages.0.len(), 1);
    assert_eq!(
        mixed
            .node_up_ack(&header, &NodeUpAck::default(), 0)
            .unwrap(),
        [[1; 16]]
    );
    assert!(mixed
        .node_activate(&header, &activation(1))
        .unwrap()
        .is_none());
    assert!(mixed.take_report(TIMER).unwrap().is_none());
    mixed
        .submit_reopen([1; 16], encode)
        .unwrap()
        .wait()
        .await
        .unwrap();
    mixed.poll_reopen([1; 16], TIMER).unwrap();
    let open = mixed.reopening().next().unwrap().clone();
    mixed.reopen_reply(&reopened(&open)).unwrap();
    let mut report = mixed.take_report(TIMER).unwrap().unwrap();
    assert!(report.last);
    assert_eq!(report.dropped.0.len(), 2);
    assert_eq!(report.replicas.0.len(), 1);
    assert!(report.replicas.0[0].replicas.0[0].description.up);
    let mut invalid = report.clone();
    invalid.replicas.0.push(invalid.dropped.0[0].clone());
    assert!(mixed.submit_reply(invalid, header.clone()).is_err());
    assert_eq!(mixed.status(), ReplicaUploadStatus::Pending { replicas: 3 });
    report.replicas.0.push(report.dropped.0.pop().unwrap());
    let (entered, release) = hooks.pause(true);
    mixed.submit_reply(report.clone(), header.clone()).unwrap();
    entered.await.unwrap();
    assert_eq!(
        mixed.finish_reply(Duration::ZERO).await,
        Err(Failure::Unknown)
    );
    assert_eq!(
        mixed.submit_reply(report, header.clone()),
        Err(Failure::Capacity)
    );
    assert!(mixed.take_report(3 * TIMER).unwrap().is_none());
    release.send(()).unwrap();
    assert!(matches!(
        mixed.finish_reply(WAIT).await,
        Err(Failure::Store(_))
    ));
    assert_eq!(mixed.status(), ReplicaUploadStatus::Pending { replicas: 1 });
    let mut retry = mixed.take_report(3 * TIMER).unwrap().unwrap();
    assert!(retry.last && retry.replicas.0.is_empty());
    assert_eq!(retry.dropped.0.len(), 1);
    if retry.dropped.0[0].unit.id.guid.0 == [3; 16] {
        retry.replicas = std::mem::take(&mut retry.dropped);
    }
    mixed.submit_reply(retry, header).unwrap();
    assert_eq!(mixed.finish_reply(WAIT).await, Ok(Disposition::Applied));
    assert_eq!(mixed.status(), ReplicaUploadStatus::Complete);
    let effect = mixed.pending_effect().unwrap();
    assert!(matches!(effect.effect, Effect::RemoveReply(_)));
    assert_eq!(effect.entity, [3; 16]);
    mixed.effect_written(effect.operation).unwrap();
    assert!(mixed.pending_effect().is_none());
    drop(mixed);
    assert!(!executor.consumer_lifetime().is_accepting());
    finish(&store, &executor).await;
    persisted.close().await.unwrap();
}

#[tokio::test]
async fn mixed_deferred_ft_prevents_early_final_even_after_the_closed_ack() {
    let (store, mut executor, _) = setup(WAIT).await;
    closed_for_upload(&executor, 2).await;
    let (overlap, other, _) = discovery(vec![down(2)], WAIT).await;
    assert!(matches!(
        overlap.with_volatile(&mut executor),
        Err(Failure::Admission(_))
    ));
    other.close().await.unwrap();
    let (model, persisted, _) = discovery(vec![down(1)], WAIT).await;
    let mut mixed = model.with_volatile(&mut executor).unwrap();
    let header = generation_header(7);
    mixed
        .node_up_ack(&header, &NodeUpAck::default(), 0)
        .unwrap();
    mixed
        .submit_reopen([1; 16], encode)
        .unwrap()
        .wait()
        .await
        .unwrap();
    mixed.poll_reopen([1; 16], 0).unwrap();
    let mut first = mixed.take_report(0).unwrap().unwrap();
    assert!(!first.last && first.replicas.0.is_empty());
    assert_eq!(first.dropped.0.len(), 1);
    first.last = true;
    mixed.submit_reply(first, header.clone()).unwrap();
    mixed.finish_reply(WAIT).await.unwrap();
    assert_eq!(mixed.status(), ReplicaUploadStatus::Pending { replicas: 1 });
    assert!(mixed.take_report(WAIT_FOR_REOPEN).unwrap().is_none());
    let old = mixed.take_report(WAIT_FOR_REOPEN + TIMER).unwrap().unwrap();
    assert!(old.last && !local(&old).up);
    assert_eq!(local(&old).instance, 50);
    mixed.submit_reply(old, header).unwrap();
    mixed.finish_reply(WAIT).await.unwrap();
    assert_eq!(mixed.status(), ReplicaUploadStatus::Complete);
    drop(mixed);
    finish(&store, &executor).await;
    persisted.close().await.unwrap();
}

#[tokio::test]
async fn mixed_activation_does_not_reintroduce_acknowledged_closed_units() {
    let (store, mut executor, _) = setup(WAIT).await;
    closed_for_upload(&executor, 2).await;
    let (model, persisted, _) = discovery(vec![down(1)], WAIT).await;
    let mut mixed = model.with_volatile(&mut executor).unwrap();
    let header = generation_header(7);
    let ack = NodeUpAck {
        activated: false,
        activation_sequence: 4,
        ..Default::default()
    };
    assert!(mixed.node_up_ack(&header, &ack, 0).unwrap().is_empty());
    let mut report = mixed.take_report(0).unwrap().unwrap();
    assert!(report.last && !report.replicas.0[0].replicas.0[0].description.up);
    report.replicas.0.clear();
    mixed.submit_reply(report, header.clone()).unwrap();
    mixed.finish_reply(WAIT).await.unwrap();
    assert_eq!(mixed.status(), ReplicaUploadStatus::Pending { replicas: 1 });
    let work = mixed
        .node_activate(&header, &activation(5))
        .unwrap()
        .unwrap();
    assert_eq!(work.updates, [[1; 16]]);
    mixed
        .submit_reopen([1; 16], encode)
        .unwrap()
        .wait()
        .await
        .unwrap();
    mixed.poll_reopen([1; 16], TIMER).unwrap();
    let open = mixed.reopening().next().unwrap().clone();
    mixed.reopen_reply(&reopened(&open)).unwrap();
    let up = mixed.take_report(TIMER).unwrap().unwrap();
    assert!(up.last && local(&up).up);
    mixed.submit_reply(up, header).unwrap();
    mixed.finish_reply(WAIT).await.unwrap();
    assert_eq!(mixed.status(), ReplicaUploadStatus::Complete);
    drop(mixed);
    assert_eq!(
        executor.node_activation(),
        NodeActivationInfo {
            activated: true,
            sequence: 5
        }
    );
    finish(&store, &executor).await;
    persisted.close().await.unwrap();
}

fn down(id: u8) -> AddInstance {
    let mut ft = primary_body();
    ft.unit.id.guid.0 = [id; 16];
    ft.unit.consistency.id = ft.unit.id.clone();
    ft.service.persisted = true;
    ft.service.service_type.package.name = "Package".into();
    ft.replica.version.instance = 3;
    ft.replica.up = false;
    ft.replica.state = NativeReplicaState::StandBy;
    ft.replica.first_lsn = 10;
    ft.replica.last_lsn = 50;
    ft.replica.service_endpoint = "old".into();
    ft.replica.replication_endpoint = "old".into();
    ft
}

fn encode(unit: &AddInstance) -> Result<Vec<u8>> {
    Ok(fubst::serde::to_vec(unit).unwrap())
}

async fn discovery(
    units: Vec<AddInstance>,
    timeout: Duration,
) -> (StandbyDiscovery, Store, Arc<Hooks>) {
    post_fixup(
        units.into_iter().map(|u| (u, StandbyLoad::StandBy)),
        timeout,
    )
    .await
}

async fn post_fixup(
    units: impl IntoIterator<Item = (AddInstance, StandbyLoad)>,
    timeout: Duration,
) -> (StandbyDiscovery, Store, Arc<Hooks>) {
    post_fixup_at(&admission().local_node, units, timeout).await
}

async fn post_fixup_at(
    local: &NodeInstance,
    units: impl IntoIterator<Item = (AddInstance, StandbyLoad)>,
    timeout: Duration,
) -> (StandbyDiscovery, Store, Arc<Hooks>) {
    let hooks = Arc::new(Hooks::default());
    let store = Store::new(
        Controlled {
            inner: MemoryBackend::new(),
            hooks: hooks.clone(),
        },
        StoreSettings {
            operation_timeout: timeout,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut records = vec![];
    for (unit, load) in units {
        let key = RecordId::new("standby-test", unit.unit.id.guid.0[0].to_string());
        let record = Record {
            key: key.clone(),
            value: encode(&unit).unwrap(),
        };
        store
            .submit(Request::Insert(record))
            .unwrap()
            .wait()
            .await
            .unwrap();
        records.push((key, unit, load));
    }
    let model = StandbyDiscovery::from_post_fixup(
        local,
        FmSession {
            source: admission().fm_source,
            generation: admission().generation,
        },
        NodeDescription::default(),
        Arc::new(store.clone()),
        records,
        Settings::default(),
    )
    .unwrap();
    (model, store, hooks)
}

async fn commit(model: &mut StandbyDiscovery, id: EntityId, now: i64) -> AddInstance {
    let op = model.submit_reopen(id, encode).unwrap();
    op.wait().await.unwrap();
    assert_eq!(model.poll_reopen(id, now), Ok(Disposition::Applied));
    model
        .reopening()
        .find(|u| u.unit.id.guid.0 == id)
        .unwrap()
        .clone()
}

fn start(model: &mut StandbyDiscovery, activated: bool) -> Vec<EntityId> {
    model
        .node_up_ack(
            &admission().fm_source,
            &generation_header(7),
            &NodeUpAck {
                activated,
                activation_sequence: 4,
                ..Default::default()
            },
            0,
        )
        .unwrap()
}

fn reopened(update: &AddInstance) -> OpenCompletion {
    let mut result = complete(update, 0);
    result.replica.replication_endpoint = "new".into();
    result
}

fn reply(model: &mut StandbyDiscovery, report: &ReplicaUp) -> Result<Disposition> {
    model.replica_up_reply(&admission().fm_source, &generation_header(7), report)
}

fn local(report: &ReplicaUp) -> &Replica {
    assert!(report.dropped.0.is_empty());
    assert_eq!(report.replicas.0.len(), 1);
    let info = &report.replicas.0[0];
    assert!(!info.report_from_primary);
    let replica = &info.replicas.0[0].description;
    assert_eq!(replica.state, NativeReplicaState::StandBy);
    assert_eq!((replica.first_lsn, replica.last_lsn), (-1, -1));
    assert!(replica.service_endpoint.is_empty());
    replica
}

#[tokio::test]
async fn registration_uses_lowest_package_and_waits_for_all_reopen_commits() {
    let mut second = down(2);
    second.service.service_type.package.name = "PACKAGE".into();
    second.replica.version.instance = 1;
    let (mut model, store, hooks) = discovery(vec![down(1), second], WAIT).await;
    assert!(model.registration().any_replica_found);
    let packages = &model.registration().packages.0;
    assert_eq!(packages.len(), 1);
    assert_eq!(
        (
            packages[0].package.name.as_str(),
            packages[0].version.instance
        ),
        ("PACKAGE", 1)
    );
    let updates = start(&mut model, true);
    assert!(model.reopening().next().is_none());
    assert_eq!(
        model.reopen_reply(&reopened(&down(1))).unwrap(),
        Disposition::IgnoredStale
    );
    let first_update = commit(&mut model, updates[0], 0).await;
    model.reopen_reply(&reopened(&first_update)).unwrap();
    let (entered, release) = hooks.pause(true);
    let op = model.submit_reopen(updates[1], encode).unwrap();
    entered.await.unwrap();
    assert_eq!(
        model.poll_reopen(updates[1], 0),
        Ok(Disposition::IgnoredPending)
    );
    release.send(()).unwrap();
    assert_eq!(op.wait().await.unwrap_err().kind, ErrorKind::Io);
    assert!(matches!(
        model.poll_reopen(updates[1], 0),
        Err(Failure::Store(_))
    ));
    assert_eq!(model.activation(), None);
    let now = WAIT_FOR_REOPEN + TIMER;
    assert!(model.take_report(now).unwrap().is_none());
    let second_update = commit(&mut model, updates[1], now).await;
    assert_eq!(
        model.activation(),
        Some(NodeActivationInfo {
            activated: true,
            sequence: 4
        })
    );
    let first = model.take_report(now).unwrap().unwrap();
    assert!(!first.last);
    assert!(local(&first).up);
    assert_eq!(local(&first).replication_endpoint, "new");
    reply(&mut model, &first).unwrap();
    assert!(model.take_report(now + TIMER).unwrap().is_none());
    model.reopen_reply(&reopened(&second_update)).unwrap();
    let last = model.take_report(now + TIMER).unwrap().unwrap();
    assert!(last.last);
    assert_eq!(last.replicas.0[0].unit.id, second_update.unit.id);
    reply(&mut model, &last).unwrap();
    assert_eq!(model.status(), ReplicaUploadStatus::Complete);
    store.close().await.unwrap();
}

#[tokio::test]
async fn unknown_reopen_update_keeps_the_original_instance_and_operation() {
    let (mut model, store, hooks) = discovery(vec![down(1)], Duration::from_millis(50)).await;
    let id = start(&mut model, true)[0];
    let (entered, release) = hooks.pause(false);
    let op = model.submit_reopen(id, encode).unwrap();
    entered.await.unwrap();
    assert_eq!(op.wait().await.unwrap_err().kind, ErrorKind::Unknown);
    assert_eq!(model.poll_reopen(id, 0), Err(Failure::Unknown));
    assert!(model.submit_reopen(id, encode).is_err());
    assert!(model.reopening().next().is_none());
    assert!(model
        .take_report(WAIT_FOR_REOPEN + TIMER)
        .unwrap()
        .is_none());
    release.send(()).unwrap();
    op.resolve(WAIT).await.unwrap();
    drop(op);
    model.poll_reopen(id, WAIT_FOR_REOPEN + TIMER).unwrap();
    assert_eq!(model.reopening().next().unwrap().replica.instance, 51);
    assert_eq!(operations(&hooks), ["Insert", "Update"]);
    store.close().await.unwrap();
}

#[tokio::test]
async fn slow_reopen_reports_old_down_once_and_late_ack_cannot_clear_new_up() {
    for ack_before_reopen in [false, true] {
        let (mut model, store, _) = discovery(vec![down(1)], WAIT).await;
        let id = start(&mut model, true)[0];
        let update = commit(&mut model, id, 0).await;
        assert_eq!(update.replica.instance, 51);
        assert!(model.take_report(WAIT_FOR_REOPEN).unwrap().is_none());
        assert!(model
            .take_report(WAIT_FOR_REOPEN + TIMER - 1)
            .unwrap()
            .is_none());
        let now = WAIT_FOR_REOPEN + TIMER;
        let old = model.take_report(now).unwrap().unwrap();
        assert!(old.last);
        assert!(!local(&old).up);
        assert_eq!(local(&old).instance, 50);
        assert!(local(&old).replication_endpoint.is_empty());
        assert!(model.take_report(now + TIMER).unwrap().is_none());
        if ack_before_reopen {
            reply(&mut model, &old).unwrap();
        }
        let mut stale = reopened(&update);
        stale.replica.instance -= 1;
        assert_eq!(
            model.reopen_reply(&stale).unwrap(),
            Disposition::IgnoredStale
        );
        model.reopen_reply(&reopened(&update)).unwrap();
        let up = model.take_report(now + TIMER).unwrap().unwrap();
        assert_eq!(up.last, !ack_before_reopen);
        assert!(local(&up).up);
        assert_eq!(local(&up).instance, 51);
        reply(&mut model, &old).unwrap();
        assert_eq!(model.status(), ReplicaUploadStatus::Complete);
        let retry = model.take_report(now + 3 * TIMER).unwrap().unwrap();
        assert!(!retry.last);
        assert_eq!(retry.replicas, up.replicas);
        reply(&mut model, &retry).unwrap();
        assert!(model.take_report(now + 5 * TIMER).unwrap().is_none());
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn final_timer_does_not_wait_for_the_new_up_retry() {
    let (mut model, store, _) = discovery(vec![down(1)], WAIT).await;
    let id = start(&mut model, true)[0];
    let update = commit(&mut model, id, 0).await;
    model
        .config()
        .set_node(NodeProperty::ReopenSuccessWaitIntervalTicks, 0);
    let mut old = model.take_report(TIMER).unwrap().unwrap();
    old.last = false;
    model.reopen_reply(&reopened(&update)).unwrap();
    let up = model.take_report(TIMER + 200_000).unwrap().unwrap();
    reply(&mut model, &old).unwrap();
    assert_eq!(model.status(), ReplicaUploadStatus::Pending { replicas: 0 });
    let empty = model.take_report(2 * TIMER).unwrap().unwrap();
    assert_eq!(
        empty,
        ReplicaUp {
            last: true,
            ..Default::default()
        }
    );
    reply(&mut model, &empty).unwrap();
    assert_eq!(model.status(), ReplicaUploadStatus::Complete);
    let retry = model.take_report(3 * TIMER + 200_000).unwrap().unwrap();
    assert_eq!(retry.replicas, up.replicas);
    assert!(!retry.last);
    store.close().await.unwrap();
}

#[tokio::test]
async fn deactivated_node_reports_down_immediately_but_still_requires_final_ack() {
    let (mut model, store, _) = discovery(vec![down(1)], WAIT).await;
    assert!(start(&mut model, false).is_empty());
    assert!(model.reopening().next().is_none());
    let mut report = model.take_report(0).unwrap().unwrap();
    assert!(report.last);
    assert!(!local(&report).up);
    let mut invalid = report.clone();
    invalid.dropped = invalid.replicas.clone();
    assert!(reply(&mut model, &invalid).is_err());
    assert!(model
        .replica_up_reply(&admission().fm_source, &generation_header(8), &report)
        .is_err());
    assert_eq!(model.status(), ReplicaUploadStatus::Pending { replicas: 1 });
    report.last = false;
    reply(&mut model, &report).unwrap();
    assert_eq!(model.status(), ReplicaUploadStatus::Pending { replicas: 0 });
    let empty = model.take_report(TIMER).unwrap().unwrap();
    assert_eq!(
        empty,
        ReplicaUp {
            last: true,
            ..Default::default()
        }
    );
    reply(&mut model, &empty).unwrap();
    assert_eq!(model.status(), ReplicaUploadStatus::Complete);
    store.close().await.unwrap();
}
