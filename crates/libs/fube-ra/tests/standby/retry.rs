//! OpenSF Test.StateMachine.cpp:2874-2963, Test.StateMachine.Close.cpp:759-854.
use super::*;
use StandbyDeleteStage::{Drop, ForceAbort};
use StandbyRegistration::{LookupFailed, UsageIncrementFailed};

fn lookup(model: &mut StandbyDiscovery, body: &AddInstance, result: StandbyRegistration) {
    assert_eq!(
        model.registration_result(&body.unit, &body.replica, result),
        Ok(Disposition::Applied)
    );
}

#[tokio::test]
async fn existing_replica_retries_unknown_and_disabled_but_usage_failure_does_not_count() {
    let (mut model, store, _) = discovery(vec![down(1)], WAIT).await;
    model
        .config()
        .set(RetryState::Registration, Threshold::Warning, 2);
    model
        .config()
        .set(RetryState::Registration, Threshold::Drop, 3);
    start(&mut model, true);
    let body = commit(&mut model, ID, 0).await;
    assert_eq!(
        model.registration_result(
            &body.unit,
            &down(1).replica,
            LookupFailed(APPLICATION_INSTANCE_DELETED)
        ),
        Ok(Disposition::IgnoredStale)
    );
    lookup(&mut model, &body, LookupFailed(-1));
    lookup(&mut model, &body, UsageIncrementFailed);
    assert!(model.registration_health(ID).is_none());
    lookup(
        &mut model,
        &body,
        LookupFailed(HOSTING_SERVICE_TYPE_DISABLED),
    );
    assert_eq!(
        model.registration_health(ID),
        Some((
            HealthEvent::ServiceTypeRegistrationWarning,
            HOSTING_SERVICE_TYPE_DISABLED
        ))
    );
    assert!(model.reopen_requests().next().is_none());
    assert_eq!(
        model.reopen_reply(&reopened(&body)),
        Ok(Disposition::IgnoredStale)
    );
    model.registered(&body.unit, &body.replica).unwrap();
    assert_eq!(
        model.registration_health(ID),
        Some((HealthEvent::ClearServiceTypeRegistrationWarning, 0))
    );
    assert_eq!(
        model.reopen_requests().next(),
        Some((&body, NativeProxyFlags::NONE))
    );
    assert_eq!(
        model.registration_result(
            &body.unit,
            &body.replica,
            LookupFailed(APPLICATION_INSTANCE_DELETED)
        ),
        Ok(Disposition::IgnoredStale)
    );
    model.reopen_reply(&reopened(&body)).unwrap();
    let report = model.take_report(0).unwrap().unwrap();
    assert!(local(&report).up);
    store.close().await.unwrap();
}

#[tokio::test]
async fn terminal_reopen_lookup_requires_dropped_commit_without_rap() {
    for fatal in [false, true] {
        let (mut model, store, _) = discovery(vec![down(1)], WAIT).await;
        model
            .config()
            .set(RetryState::Registration, Threshold::Drop, 2);
        start(&mut model, true);
        let body = commit(&mut model, ID, 0).await;
        if fatal {
            lookup(
                &mut model,
                &body,
                LookupFailed(APPLICATION_INSTANCE_DELETED),
            );
        } else {
            lookup(&mut model, &body, LookupFailed(HOSTING_NOT_FOUND));
            assert!(model.delete_updates().next().is_none());
            lookup(&mut model, &body, LookupFailed(-1));
        }
        assert!(model.reopening().next().is_none());
        assert!(model.delete_closes().next().is_none());
        assert!(model.take_report(0).unwrap().is_none());
        assert!(model.reopen_health(ID).is_none());
        assert_eq!(
            model.registered(&body.unit, &body.replica),
            Err(Failure::Capacity)
        );
        persist(&mut model, Dropped).await;
        assert_eq!(model.reopen_health(ID).unwrap().event, HealthEvent::Close);
        let report = model.take_report(TIMER).unwrap().unwrap();
        dropped(&report, 51);
        assert!(report.last);
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn failed_drop_lookup_uses_its_own_threshold_and_preserves_local_deletion() {
    for deleted in [false, true] {
        let (store, mut executor, _) = setup(WAIT).await;
        closed_for_upload(&executor, 2).await;
        let (model, persisted, _) = post_fixup([in_drop(deleted)], WAIT).await;
        let mut mixed = model.with_volatile(&mut executor).unwrap();
        let header = generation_header(7);
        mixed
            .config()
            .set(RetryState::RegistrationAtDrop, Threshold::Warning, 1);
        mixed
            .config()
            .set(RetryState::RegistrationAtDrop, Threshold::Drop, 2);
        mixed
            .node_up_ack(&header, &NodeUpAck::default(), 0)
            .unwrap();
        mixed
            .submit_delete(ID, encode_delete)
            .unwrap()
            .wait()
            .await
            .unwrap();
        mixed.poll_delete(ID, 0).unwrap();
        let body = mixed.delete_registrations().next().unwrap().clone();
        mixed
            .registration_result(&body.unit, &body.replica, LookupFailed(-1))
            .unwrap();
        assert_eq!(
            mixed.registration_health(ID),
            Some((HealthEvent::ServiceTypeRegistrationWarning, -1))
        );
        assert!(mixed.delete_updates().next().is_none());
        mixed
            .registration_result(
                &body.unit,
                &body.replica,
                LookupFailed(HOSTING_SERVICE_TYPE_DISABLED),
            )
            .unwrap();
        assert!(mixed.delete_registrations().next().is_none());
        assert!(mixed.delete_closes().next().is_none());
        mixed
            .submit_delete(ID, encode_delete)
            .unwrap()
            .wait()
            .await
            .unwrap();
        mixed.poll_delete(ID, TIMER).unwrap();
        assert_eq!(
            mixed.delete_stage(ID),
            Some(if deleted { Closed } else { Dropped })
        );
        let report = mixed.take_report(TIMER).unwrap().unwrap();
        assert!(report.last);
        assert_eq!(report.dropped.0.len(), if deleted { 1 } else { 2 });
        assert!(mixed.take_delete_reply().is_none());
        drop(mixed);
        finish(&store, &executor).await;
        persisted.close().await.unwrap();
    }
}

async fn closing(deleted: bool) -> (StandbyDiscovery, Store, Arc<Hooks>, CloseCompletion) {
    let (mut model, store, hooks) = post_fixup([in_drop(deleted)], WAIT).await;
    start(&mut model, true);
    persist(&mut model, if deleted { ForceDelete } else { Drop }).await;
    let body = model.delete_registrations().next().unwrap().clone();
    model.registered(&body.unit, &body.replica).unwrap();
    let (request, _) = model.delete_closes().next().unwrap();
    (
        model,
        store,
        hooks,
        CloseCompletion {
            unit: request.unit,
            replica: request.replica,
            error: -1,
        },
    )
}

#[tokio::test]
async fn registered_close_escalates_only_after_commit_and_does_not_change_deletion() {
    for deleted in [false, true] {
        let (mut model, store, hooks, mut result) = closing(deleted).await;
        let policy = if deleted {
            RetryState::Deleting
        } else {
            RetryState::Closing
        };
        model.config().set(policy, Threshold::Warning, 1);
        model.config().set(policy, Threshold::Drop, 2);
        model.delete_close_reply(&result).unwrap();
        assert_eq!(
            model.close_health(ID),
            Some((HealthEvent::CloseWarning, -1))
        );
        assert!(model.delete_updates().next().is_none());
        model.delete_close_reply(&result).unwrap();
        assert!(model.delete_closes().next().is_none());
        assert_eq!(
            model.delete_close_reply(&result),
            Ok(Disposition::IgnoredStale)
        );
        let (entered, release) = hooks.pause(true);
        let op = model.submit_delete(ID, encode_delete).unwrap();
        entered.await.unwrap();
        release.send(()).unwrap();
        op.wait().await.unwrap_err();
        assert!(matches!(
            model.poll_delete(ID, TIMER),
            Err(Failure::Store(_))
        ));
        assert_eq!(
            model.delete_stage(ID),
            Some(if deleted { ForceDelete } else { Drop })
        );
        assert!(model.delete_closes().next().is_none());
        persist(
            &mut model,
            ForceAbort {
                local_deleted: deleted,
            },
        )
        .await;
        let (request, flags) = model.delete_closes().next().unwrap();
        assert_eq!(flags, NativeProxyFlags::ABORT);
        assert_eq!(request.replica, result.replica);
        // ForceAbort enters a fresh close/delete retry state.
        result.error = -2;
        model.delete_close_reply(&result).unwrap();
        assert_eq!(
            model.close_health(ID),
            Some((HealthEvent::CloseWarning, -2))
        );
        result.error = 0;
        model.delete_close_reply(&result).unwrap();
        assert_eq!(
            model.close_health(ID),
            Some((HealthEvent::CloseWarning, -2))
        );
        persist(&mut model, if deleted { Closed } else { Dropped }).await;
        assert_eq!(
            model.close_health(ID),
            Some((HealthEvent::ClearCloseWarning, 0))
        );
        assert!(model.take_delete_reply().is_none());
        let report = model.take_report(TIMER).unwrap().unwrap();
        assert!(report.last);
        assert_eq!(report.dropped.0.len(), usize::from(!deleted));
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn force_abort_before_sibling_commit_keeps_initial_upload_deferred() {
    let (mut model, store, _) =
        post_fixup([in_drop(false), (down(2), StandbyLoad::StandBy)], WAIT).await;
    model.config().set(RetryState::Closing, Threshold::Drop, 1);
    assert_eq!(start(&mut model, true), [[2; 16]]);
    persist(&mut model, Drop).await;
    let body = model.delete_registrations().next().unwrap().clone();
    model.registered(&body.unit, &body.replica).unwrap();
    model
        .delete_close_reply(&CloseCompletion {
            unit: body.unit,
            replica: body.replica,
            error: -1,
        })
        .unwrap();
    persist(
        &mut model,
        ForceAbort {
            local_deleted: false,
        },
    )
    .await;
    assert!(model.activation().is_none());
    let second = commit(&mut model, [2; 16], TIMER).await;
    model.reopen_reply(&reopened(&second)).unwrap();
    let first = model.take_report(TIMER).unwrap().unwrap();
    assert!(!first.last && local(&first).up);
    reply(&mut model, &first).unwrap();
    assert!(model
        .take_report(TIMER + WAIT_FOR_REOPEN)
        .unwrap()
        .is_none());
    let last = model
        .take_report(2 * TIMER + WAIT_FOR_REOPEN)
        .unwrap()
        .unwrap();
    assert!(last.last);
    dropped(&last, 51);
    store.close().await.unwrap();
}

#[tokio::test]
async fn host_crash_requires_registration_until_close_threshold_then_finishes_without_abort() {
    let (mut model, store, _, mut result) = closing(false).await;
    model
        .config()
        .set(RetryState::Closing, Threshold::Warning, 1);
    model.config().set(RetryState::Closing, Threshold::Drop, 2);
    result.error = APPLICATION_HOST_CRASH;
    model.delete_close_reply(&result).unwrap();
    assert_eq!(
        model.close_health(ID),
        Some((HealthEvent::CloseWarning, APPLICATION_HOST_CRASH))
    );
    assert!(model.delete_closes().next().is_none());
    assert_eq!(
        model.delete_close_reply(&result),
        Ok(Disposition::IgnoredStale)
    );
    let body = model.delete_registrations().next().unwrap().clone();
    lookup(&mut model, &body, LookupFailed(-1));
    model.registered(&body.unit, &body.replica).unwrap();
    assert_eq!(
        model.delete_closes().next().unwrap().1,
        NativeProxyFlags::DROP
    );
    model.delete_close_reply(&result).unwrap();
    assert!(model.delete_registrations().next().is_none());
    assert!(model.delete_closes().next().is_none());
    persist(&mut model, Dropped).await;
    dropped(&model.take_report(TIMER).unwrap().unwrap(), 51);
    store.close().await.unwrap();
}
