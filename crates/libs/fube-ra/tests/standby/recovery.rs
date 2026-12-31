//! OpenSF Test.StateMachine.ReplicaLifecycle.cpp:2611-2632 and
//! Test.StateMachine.cpp:2965-3058.
use super::*;
use delete::encode_delete;
use StandbyDeleteStage::{Closed, Dropped, ForceDelete, InDrop, QueuedDelete};

#[path = "retry.rs"]
mod retry;

const ID: EntityId = [1; 16];

fn in_drop(local_deleted: bool) -> (AddInstance, StandbyLoad) {
    let mut unit = down(1);
    unit.replica.state = NativeReplicaState::Dropped;
    (unit, StandbyLoad::InDrop { local_deleted })
}

async fn persist(model: &mut StandbyDiscovery, expected: StandbyDeleteStage) {
    model
        .submit_delete(ID, |update| {
            assert_eq!(update.stage, expected);
            assert_eq!(update.body.replica.instance, 51);
            encode_delete(update)
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(model.poll_delete(ID, TIMER), Ok(Disposition::Applied));
}

fn dropped(report: &ReplicaUp, instance: i64) {
    assert!(report.replicas.0.is_empty());
    assert_eq!(report.dropped.0.len(), 1);
    let info = &report.dropped.0[0];
    assert!(!info.local_deleted && !info.report_from_primary);
    let replica = &info.replicas.0[0].description;
    assert_eq!(replica.instance, instance);
    assert!(!replica.up);
    assert_eq!(replica.state, NativeReplicaState::Dropped);
    assert_eq!(replica.current_role, NativeReplicaRole::None);
    assert!(replica.replication_endpoint.is_empty());
}

#[tokio::test]
async fn restored_indrop_resumes_the_right_close_and_reports_only_if_not_deleted() {
    for deleted in [false, true] {
        let (mut model, store, _) = post_fixup([in_drop(deleted)], WAIT).await;
        assert!(model.registration().any_replica_found);
        assert_eq!(model.registration().packages.0.len(), 1);
        assert!(start(&mut model, true).is_empty());
        assert_eq!(
            model.delete_stage(ID),
            Some(if deleted { QueuedDelete } else { InDrop })
        );
        assert!(model.activation().is_none());
        assert!(model.reopening().next().is_none());
        assert!(model.delete_registrations().next().is_none());
        assert!(model.take_report(WAIT_FOR_REOPEN).unwrap().is_none());
        persist(
            &mut model,
            if deleted {
                ForceDelete
            } else {
                StandbyDeleteStage::Drop
            },
        )
        .await;
        assert!(model.activation().unwrap().activated);
        let body = model.delete_registrations().next().unwrap().clone();
        assert!(body.replica.up);
        assert_eq!(body.replica.instance, 51);
        assert!(model.delete_closes().next().is_none());
        model.registered(&body.unit, &body.replica).unwrap();
        let (request, flags) = model.delete_closes().next().unwrap();
        assert_eq!(
            flags,
            if deleted {
                NativeProxyFlags::ABORT
            } else {
                NativeProxyFlags::DROP
            }
        );
        if deleted {
            let empty = model.take_report(TIMER).unwrap().unwrap();
            assert_eq!(
                empty,
                ReplicaUp {
                    last: true,
                    ..Default::default()
                }
            );
            reply(&mut model, &empty).unwrap();
        } else {
            assert!(model.take_report(TIMER).unwrap().is_none());
        }
        let close = CloseCompletion {
            unit: request.unit,
            replica: request.replica,
            error: 0,
        };
        assert_eq!(model.delete_close_reply(&close), Ok(Disposition::Applied));
        assert!(model.take_report(TIMER).unwrap().is_none());
        persist(&mut model, if deleted { Closed } else { Dropped }).await;
        if !deleted {
            let mut report = model.take_report(TIMER).unwrap().unwrap();
            dropped(&report, 51);
            assert!(report.last);
            report.replicas = std::mem::take(&mut report.dropped);
            reply(&mut model, &report).unwrap();
            assert!(model.take_delete_reply().is_none());
            assert_eq!(model.status(), ReplicaUploadStatus::Pending { replicas: 1 });
            persist(&mut model, Closed).await;
            assert_eq!(model.take_delete_reply().unwrap().replica.instance, 51);
        }
        assert!(model.take_delete_reply().is_none());
        assert_eq!(model.status(), ReplicaUploadStatus::Complete);
        assert!(model.take_report(WAIT_FOR_REOPEN).unwrap().is_none());
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn reopen_retry_loses_registration_on_crash_and_requires_final_abort_echo() {
    let (mut model, store, hooks) = discovery(vec![down(1)], WAIT).await;
    model
        .config()
        .set(RetryState::Reopening, Threshold::Warning, 1);
    model
        .config()
        .set(RetryState::Reopening, Threshold::Drop, 3);
    start(&mut model, true);
    let body = commit(&mut model, ID, 0).await;
    assert!(model.reopen_requests().next().is_none());
    model.registered(&body.unit, &body.replica).unwrap();
    assert_eq!(
        model.reopen_requests().next(),
        Some((&body, NativeProxyFlags::NONE))
    );
    let mut failed = reopened(&body);
    failed.error = APPLICATION_HOST_CRASH;
    failed.detail.message = "lost host".into();
    assert_eq!(model.reopen_reply(&failed), Ok(Disposition::Applied));
    let warning = model.reopen_health(ID).unwrap();
    assert_eq!(warning.event, HealthEvent::OpenWarning);
    assert_eq!(warning.detail, failed.detail);
    assert!(model.reopen_requests().next().is_none());
    assert_eq!(model.reopen_reply(&failed), Ok(Disposition::IgnoredStale));
    model.registered(&body.unit, &body.replica).unwrap();
    failed.error = 1;
    model.reopen_reply(&failed).unwrap();
    assert_eq!(
        model.reopen_requests().next(),
        Some((&body, NativeProxyFlags::ABORT))
    );
    assert_eq!(model.reopen_reply(&failed), Ok(Disposition::IgnoredStale));
    assert_eq!(
        model.reopen_reply(&reopened(&body)),
        Ok(Disposition::IgnoredStale)
    );
    assert!(model.take_report(0).unwrap().is_none());
    let mut success = reopened(&body);
    success.flags = NativeProxyFlags::ABORT;
    assert_eq!(model.reopen_reply(&success), Ok(Disposition::Applied));
    assert_eq!(
        model.reopen_health(ID).unwrap().event,
        HealthEvent::ClearOpenWarning
    );
    let up = model.take_report(0).unwrap().unwrap();
    assert!(local(&up).up);
    assert_eq!(local(&up).instance, 51);
    assert_eq!(operations(&hooks), ["Insert", "Update"]);
    store.close().await.unwrap();
}

#[tokio::test]
async fn failed_reopen_waits_for_original_drop_write_and_old_down_ack_cannot_clear_it() {
    let (mut model, store, hooks) = discovery(vec![down(1)], Duration::from_millis(50)).await;
    model
        .config()
        .set(RetryState::Reopening, Threshold::Drop, 1);
    start(&mut model, true);
    let body = commit(&mut model, ID, 0).await;
    let now = WAIT_FOR_REOPEN + TIMER;
    let down = model.take_report(now).unwrap().unwrap();
    assert_eq!(local(&down).instance, 50);
    let mut failed = reopened(&body);
    failed.error = 1;
    failed.flags = NativeProxyFlags::ABORT;
    model.reopen_reply(&failed).unwrap();
    assert!(model.reopening().next().is_none());
    assert!(model.delete_closes().next().is_none());
    let (entered, release) = hooks.pause(false);
    let op = model.submit_delete(ID, encode_delete).unwrap();
    entered.await.unwrap();
    assert_eq!(op.wait().await.unwrap_err().kind, ErrorKind::Unknown);
    assert_eq!(model.poll_delete(ID, now), Err(Failure::Unknown));
    assert!(model.delete_updates().next().is_none());
    assert!(model.take_report(now + TIMER).unwrap().is_none());
    assert!(model.reopen_health(ID).is_none());
    assert_eq!(reply(&mut model, &down), Err(Failure::Capacity));
    release.send(()).unwrap();
    op.resolve(WAIT).await.unwrap();
    model.poll_delete(ID, now).unwrap();
    assert_eq!(model.reopen_health(ID).unwrap().event, HealthEvent::Close);
    assert_eq!(model.reopen_reply(&failed), Ok(Disposition::IgnoredStale));
    let report = model.take_report(now + TIMER).unwrap().unwrap();
    dropped(&report, 51);
    assert!(report.last);
    reply(&mut model, &down).unwrap();
    assert_eq!(model.status(), ReplicaUploadStatus::Complete);
    let retry = model.take_report(now + 3 * TIMER).unwrap().unwrap();
    assert!(!retry.last);
    dropped(&retry, 51);
    reply(&mut model, &retry).unwrap();
    // The late result is published before backend close finishes. Neither
    // state admits another write after the timeout.
    assert!(matches!(model.submit_delete(ID, encode_delete),
        Err(Failure::Store(error)) if matches!(error.kind, ErrorKind::Fenced | ErrorKind::Closed)));
    assert_eq!(model.delete_stage(ID), Some(Dropped));
    assert_eq!(model.delete_updates().collect::<Vec<_>>(), [ID]);
    assert!(model.take_delete_reply().is_none());
    assert_eq!(operations(&hooks), ["Insert", "Update", "Update"]);
    store.close().await.unwrap();
}

#[tokio::test]
async fn mixed_restored_close_veto_blocks_startup_and_slow_drop_joins_volatile_upload() {
    let (store, mut executor, _) = setup(WAIT).await;
    closed_for_upload(&executor, 2).await;
    let (model, persisted, hooks) = post_fixup([in_drop(false)], WAIT).await;
    let mut mixed = model.with_volatile(&mut executor).unwrap();
    let header = generation_header(7);
    mixed
        .node_up_ack(&header, &NodeUpAck::default(), 0)
        .unwrap();
    let (entered, release) = hooks.pause(true);
    let op = mixed.submit_delete(ID, encode_delete).unwrap();
    entered.await.unwrap();
    release.send(()).unwrap();
    op.wait().await.unwrap_err();
    assert!(matches!(mixed.poll_delete(ID, 0), Err(Failure::Store(_))));
    assert_eq!(mixed.status(), ReplicaUploadStatus::AwaitingNodeUpAck);
    assert!(mixed.take_report(TIMER).unwrap().is_none());
    assert!(mixed.delete_registrations().next().is_none());
    mixed
        .submit_delete(ID, encode_delete)
        .unwrap()
        .wait()
        .await
        .unwrap();
    mixed.poll_delete(ID, TIMER).unwrap();
    let first = mixed.take_report(TIMER).unwrap().unwrap();
    assert!(!first.last);
    assert_eq!(first.dropped.0.len(), 1);
    assert_eq!(first.dropped.0[0].unit.id.guid.0, [2; 16]);
    mixed.submit_reply(first, header.clone()).unwrap();
    mixed.finish_reply(WAIT).await.unwrap();
    assert!(mixed
        .take_report(WAIT_FOR_REOPEN + TIMER)
        .unwrap()
        .is_none());
    let now = WAIT_FOR_REOPEN + 2 * TIMER;
    let report = mixed.take_report(now).unwrap().unwrap();
    assert!(report.last);
    dropped(&report, 51);
    mixed.submit_reply(report, header).unwrap();
    assert_eq!(
        mixed.finish_reply(WAIT).await,
        Ok(Disposition::IgnoredPending)
    );
    mixed
        .submit_delete(ID, encode_delete)
        .unwrap()
        .wait()
        .await
        .unwrap();
    mixed.poll_delete(ID, now).unwrap();
    assert_eq!(mixed.finish_reply(WAIT).await, Ok(Disposition::Applied));
    assert_eq!(mixed.status(), ReplicaUploadStatus::Complete);
    assert_eq!(mixed.delete_stage(ID), Some(Closed));
    assert!(mixed.delete_registrations().next().is_none());
    assert!(mixed.take_delete_reply().is_none());
    drop(mixed);
    finish(&store, &executor).await;
    persisted.close().await.unwrap();
}

#[tokio::test]
async fn old_indrop_ack_does_not_retire_closed_report_from_activated_instance() {
    let (mut model, store, _) = post_fixup([in_drop(false)], WAIT).await;
    start(&mut model, false);
    let mut old = model.take_report(0).unwrap().unwrap();
    dropped(&old, 50);
    old.replicas = std::mem::take(&mut old.dropped);
    model
        .node_activate(
            &admission().fm_source,
            &generation_header(7),
            &activation(5),
        )
        .unwrap();
    persist(&mut model, StandbyDeleteStage::Drop).await;
    let body = model.delete_registrations().next().unwrap().clone();
    model.registered(&body.unit, &body.replica).unwrap();
    model
        .delete_close_reply(&CloseCompletion {
            unit: body.unit,
            replica: body.replica,
            error: 0,
        })
        .unwrap();
    persist(&mut model, Dropped).await;
    dropped(&model.take_report(TIMER).unwrap().unwrap(), 51);
    reply(&mut model, &old).unwrap();
    assert_eq!(model.status(), ReplicaUploadStatus::Complete);
    assert!(model.delete_updates().next().is_none());
    let retry = model.take_report(3 * TIMER).unwrap().unwrap();
    assert!(!retry.last);
    dropped(&retry, 51);
    reply(&mut model, &retry).unwrap();
    persist(&mut model, Closed).await;
    assert!(model.take_delete_reply().is_none());
    store.close().await.unwrap();
}

#[tokio::test]
async fn deactivated_indrop_is_reported_before_activation_or_queued_for_deletion() {
    for force in [false, true] {
        let (mut model, store, _) = post_fixup([in_drop(false)], WAIT).await;
        start(&mut model, false);
        assert!(model.delete_updates().next().is_none());
        let mut report = model.take_report(0).unwrap().unwrap();
        dropped(&report, 50);
        if !force {
            report.replicas = std::mem::take(&mut report.dropped);
        }
        reply(&mut model, &report).unwrap();
        if force {
            model
                .submit_delete(ID, |update| {
                    assert_eq!(update.stage, QueuedDelete);
                    assert_eq!(update.body.replica.instance, 50);
                    encode_delete(update)
                })
                .unwrap()
                .wait()
                .await
                .unwrap();
            model.poll_delete(ID, 0).unwrap();
        }
        assert_eq!(model.status(), ReplicaUploadStatus::Complete);
        model
            .node_activate(
                &admission().fm_source,
                &generation_header(7),
                &activation(5),
            )
            .unwrap();
        persist(
            &mut model,
            if force {
                ForceDelete
            } else {
                StandbyDeleteStage::Drop
            },
        )
        .await;
        assert!(model.reopening().next().is_none());
        assert!(model.take_report(2 * TIMER).unwrap().is_none());
        store.close().await.unwrap();
    }
}
