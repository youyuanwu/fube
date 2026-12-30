//! Test.StateMachine.ReplicaLifecycle.cpp:1970-1975 and
//! Test.StateMachine.Reconfiguration.cpp:131-145.
use super::*;
use StandbyPrimaryAction::{GetStatus, Reply, UpdateConfiguration};

const ID: EntityId = [1; 16];

async fn opened(timeout: Duration) -> (StandbyDiscovery, Store, Arc<Hooks>, AddInstance) {
    let mut unit = down(1);
    unit.unit.target = 1;
    unit.unit.minimum = 1;
    let (mut model, store, hooks) = discovery(vec![unit], timeout).await;
    start(&mut model, true);
    let open = commit(&mut model, ID, 0).await;
    model.reopen_reply(&reopened(&open)).unwrap();
    (model, store, hooks, open)
}

fn restart(model: &mut StandbyDiscovery, replica: &Replica) -> CloseCompletion {
    assert_eq!(model.transient_fault(ID, replica), Ok(Disposition::Applied));
    assert_eq!(
        model.transient_fault(ID, replica),
        Ok(Disposition::IgnoredPending)
    );
    let (close, flags) = model.restart_closes().next().unwrap();
    assert!(flags.is_empty());
    assert!(model.delete_updates().next().is_none());
    assert_eq!(close.replica.current_role, NativeReplicaRole::None);
    assert_eq!(close.replica.instance, replica.instance);
    CloseCompletion {
        unit: close.unit,
        replica: close.replica,
        error: 0,
    }
}

#[tokio::test]
async fn restart_releases_one_successor_only_after_commit_and_requires_fresh_registration() {
    let (mut model, store, hooks, mut open) = opened(WAIT).await;
    let initial = model.take_report(0).unwrap().unwrap();
    reply(&mut model, &initial).unwrap();
    model
        .config()
        .set(RetryState::Closing, Threshold::Warning, 1);
    for now in [TIMER, 5 * TIMER] {
        let close = restart(&mut model, &open.replica);
        let mut stale = close.clone();
        stale.replica.instance -= 1;
        assert_eq!(
            model.restart_close_reply(&stale),
            Ok(Disposition::IgnoredStale)
        );
        let mut failed = close.clone();
        failed.error = -7;
        model.restart_close_reply(&failed).unwrap();
        assert_eq!(
            model.close_health(ID),
            Some((HealthEvent::CloseWarning, -7))
        );
        assert_eq!(
            model.restart_closes().next().unwrap().0.replica,
            close.replica
        );
        model.restart_close_reply(&close).unwrap();
        assert_eq!(
            model.restart_close_reply(&close),
            Ok(Disposition::IgnoredStale)
        );
        assert!(model.restart_closes().next().is_none());
        let (entered, release) = hooks.pause(true);
        let op = model.submit_stored_reopen(ID).unwrap();
        entered.await.unwrap();
        assert!(model.reopening().next().is_none());
        assert!(model.take_report(now).unwrap().is_none());
        release.send(()).unwrap();
        assert!(op.wait().await.is_err());
        assert!(matches!(model.poll_reopen(ID, now), Err(Failure::Store(_))));
        assert!(model.take_report(now).unwrap().is_none());
        model
            .submit_stored_reopen(ID)
            .unwrap()
            .wait()
            .await
            .unwrap();
        model.poll_reopen(ID, now).unwrap();
        assert_eq!(
            model.close_health(ID),
            Some((HealthEvent::ClearCloseWarning, 0))
        );
        let next = model.reopening().next().unwrap().clone();
        assert_eq!(next.replica.id, open.replica.id);
        assert_eq!(next.replica.instance, open.replica.instance + 1);
        assert!(next.replica.replication_endpoint.is_empty());
        let down = model.take_report(now).unwrap().unwrap();
        assert!(!down.last && !local(&down).up);
        assert_eq!(local(&down).instance, open.replica.instance);
        assert_eq!(
            model.reopen_reply(&reopened(&next)),
            Ok(Disposition::IgnoredStale)
        );
        assert_eq!(
            model.registered(&open.unit, &open.replica),
            Ok(Disposition::IgnoredStale)
        );
        model.registered(&next.unit, &next.replica).unwrap();
        model.reopen_reply(&reopened(&next)).unwrap();
        assert_eq!(reply(&mut model, &down), Ok(Disposition::IgnoredStale));
        let up = model.take_report(now + TIMER).unwrap().unwrap();
        assert!(!up.last && local(&up).up);
        assert_eq!(local(&up).instance, next.replica.instance);
        reply(&mut model, &up).unwrap();
        assert_eq!(model.status(), ReplicaUploadStatus::Complete);
        open = next;
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn exhausted_restart_close_forces_abort_instead_of_reopening() {
    let (mut model, store, _, open) = opened(WAIT).await;
    model.config().set(RetryState::Closing, Threshold::Drop, 1);
    let mut close = restart(&mut model, &open.replica);
    close.error = -7;
    model.restart_close_reply(&close).unwrap();
    assert!(model.restart_closes().next().is_none());
    assert!(model.submit_stored_reopen(ID).is_err());
    assert_eq!(model.delete_updates().collect::<Vec<_>>(), [ID]);
    model
        .submit_stored_delete(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    model.poll_delete(ID, TIMER).unwrap();
    let (abort, flags) = model.delete_closes().next().unwrap();
    assert_eq!(flags, NativeProxyFlags::ABORT);
    assert_eq!(abort.replica, close.replica);
    close.error = 0;
    assert_eq!(
        model.restart_close_reply(&close),
        Ok(Disposition::IgnoredStale)
    );
    model.delete_close_reply(&close).unwrap();
    model
        .submit_stored_delete(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    model.poll_delete(ID, TIMER).unwrap();
    let dropped = model.take_report(TIMER).unwrap().unwrap();
    assert_eq!(
        dropped.dropped.0[0].replicas.0[0].description.instance,
        open.replica.instance
    );
    assert!(model.reopening().next().is_none());
    store.close().await.unwrap();
}

#[tokio::test]
async fn host_loss_and_uncertain_restart_do_not_publish_an_early_down_or_reopen() {
    let (mut model, store, hooks, open) = opened(Duration::from_millis(100)).await;
    let mut close = restart(&mut model, &open.replica);
    close.error = APPLICATION_HOST_CRASH;
    model.restart_close_reply(&close).unwrap();
    assert!(model.restart_closes().next().is_none());
    assert!(model.submit_stored_reopen(ID).is_err());
    assert_eq!(
        model.restart_host_down(ID, &open.replica),
        Disposition::Applied
    );
    let (entered, release) = hooks.pause(false);
    let op = model.submit_stored_reopen(ID).unwrap();
    entered.await.unwrap();
    assert!(op.wait().await.is_err());
    assert_eq!(model.poll_reopen(ID, TIMER), Err(Failure::Unknown));
    assert!(model
        .take_report(WAIT_FOR_REOPEN + TIMER)
        .unwrap()
        .is_none());
    assert!(model.submit_stored_reopen(ID).is_err());
    assert!(model.reopening().next().is_none());
    release.send(()).unwrap();
    op.resolve(WAIT).await.unwrap();
    model.poll_reopen(ID, WAIT_FOR_REOPEN + TIMER).unwrap();
    let report = model.take_report(WAIT_FOR_REOPEN + TIMER).unwrap().unwrap();
    assert!(report.last && !local(&report).up);
    assert_eq!(local(&report).instance, open.replica.instance);
    assert_eq!(
        model.reopening().next().unwrap().replica.instance,
        open.replica.instance + 1
    );
    store.close().await.unwrap();
}

pub(super) fn intent(open: &AddInstance) -> DoReconfiguration {
    let mut config = Configuration {
        unit: open.unit.clone(),
        service: open.service.clone(),
        ..Default::default()
    };
    config.unit.previous = config.unit.current;
    config.unit.current.configuration += 0x1_0000_0001;
    let mut member = open.replica.clone();
    member.previous_role = NativeReplicaRole::Primary;
    member.state = NativeReplicaState::InBuild;
    config.replicas.0.push(member);
    DoReconfiguration {
        configuration: config,
        phase0_duration: i64::MAX,
    }
}

pub(super) fn promote(
    model: &mut StandbyDiscovery,
    request: &DoReconfiguration,
) -> Result<Disposition> {
    model.reconfigure_primary(&admission().fm_source, &generation_header(7), request)
}

pub(super) async fn advance(model: &mut StandbyDiscovery) -> StandbyPrimaryAction {
    assert!(model.primary_action(ID).is_none());
    assert_eq!(model.primary_updates().collect::<Vec<_>>(), [ID]);
    model
        .submit_stored_primary(ID)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(model.poll_primary(ID), Ok(Disposition::Applied));
    model.primary_action(ID).unwrap()
}

pub(super) fn completion(action: &StandbyPrimaryAction) -> ConfigurationCompletion {
    let (unit, local, replicas, flags) = match action {
        GetStatus(body) => (
            body.unit.clone(),
            body.replica.clone(),
            Default::default(),
            NativeProxyFlags::NONE,
        ),
        UpdateConfiguration(body, flags) => (
            body.unit.clone(),
            body.replicas.0[0].clone(),
            body.replicas.clone(),
            *flags,
        ),
        Reply(_) | StandbyPrimaryAction::Activate(..) => panic!("expected RAP work"),
    };
    let mut reply = ConfigurationCompletion {
        unit,
        local,
        replicas,
        flags,
        error: 0,
    };
    reply.local.first_lsn = 1;
    reply.local.last_lsn = 9;
    reply.local.state = NativeReplicaState::Ready;
    reply.local.service_endpoint = "tcp://promoted".into();
    reply
}

#[tokio::test]
async fn sqlite_reload_during_promotion_keeps_the_epoch_but_never_restores_ready() {
    for steps in 1..=4 {
        let dir = private_directory();
        let path = dir.0.join("ra.sqlite");
        let identity = Identity {
            deployment: "test".into(),
            node: "node".into(),
        };
        let mut store = Store::create_new(&path, identity.clone(), StoreSettings::default())
            .await
            .unwrap();
        crate::storage_load::insert_persisted(&store, 1).await;
        let mut model = crate::storage_load::load(&mut store, 21).await.unwrap();
        start(&mut model, true);
        model
            .submit_stored_reopen(ID)
            .unwrap()
            .wait()
            .await
            .unwrap();
        model.poll_reopen(ID, 0).unwrap();
        let open = model.reopening().next().unwrap().clone();
        model.reopen_reply(&reopened(&open)).unwrap();
        let request = intent(&open);
        promote(&mut model, &request).unwrap();
        let mut action = advance(&mut model).await;
        for _ in 1..steps {
            model.primary_completion(&completion(&action)).unwrap();
            action = advance(&mut model).await;
        }
        drop(model);
        store.close().await.unwrap();
        let mut store = Store::open_existing(&path, identity, StoreSettings::default())
            .await
            .unwrap();
        let mut loaded = crate::storage_load::load(&mut store, 22).await.unwrap();
        assert!(loaded.primary_action(ID).is_none());
        start(&mut loaded, false);
        let report = loaded.take_report(0).unwrap().unwrap();
        assert_eq!(
            report.replicas.0[0].unit.current,
            request.configuration.unit.current
        );
        let replica = local(&report);
        assert!(!replica.up);
        assert_eq!(replica.node.instance, 22);
        assert_eq!(replica.instance, open.replica.instance);
        assert_eq!(replica.previous_role, NativeReplicaRole::None);
        assert!(replica.replication_endpoint.is_empty());
        drop(loaded);
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn uncertain_inbuild_update_keeps_the_original_operation_and_blocks_restart() {
    let (mut model, store, hooks, open) = opened(Duration::from_millis(100)).await;
    promote(&mut model, &intent(&open)).unwrap();
    let status = advance(&mut model).await;
    model.primary_completion(&completion(&status)).unwrap();
    let (entered, release) = hooks.pause(false);
    let op = model.submit_stored_primary(ID).unwrap();
    entered.await.unwrap();
    assert!(op.wait().await.is_err());
    assert_eq!(model.poll_primary(ID), Err(Failure::Unknown));
    assert_eq!(
        model.transient_fault(ID, &open.replica),
        Err(Failure::Capacity)
    );
    assert!(model.primary_action(ID).is_none());
    assert!(model.primary_updates().next().is_none());
    assert!(model.submit_stored_primary(ID).is_err());
    release.send(()).unwrap();
    op.resolve(WAIT).await.unwrap();
    model.poll_primary(ID).unwrap();
    assert!(
        matches!(model.primary_action(ID), Some(UpdateConfiguration(_, flags))
        if flags == NativeProxyFlags::CATCH_UP)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn only_committed_progress_changes_standby_to_inbuild_and_final_rap_completes_promotion() {
    let (mut model, store, hooks, open) = opened(WAIT).await;
    let request = intent(&open);
    let mut stale = request.clone();
    stale.configuration.replicas.0[0].instance -= 1;
    assert_eq!(promote(&mut model, &stale), Ok(Disposition::IgnoredStale));
    assert!(model
        .reconfigure_primary(&admission().fm_source, &generation_header(6), &request)
        .is_err());
    promote(&mut model, &request).unwrap();
    let status = advance(&mut model).await;
    assert!(
        matches!(&status, GetStatus(body) if body.replica.state == NativeReplicaState::StandBy)
    );
    let last = model.take_report(0).unwrap().unwrap();
    assert!(last.last && last.replicas.0.is_empty());
    reply(&mut model, &last).unwrap();
    let progress = completion(&status);
    let mut bad = progress.clone();
    bad.local.instance += 1;
    assert_eq!(
        model.primary_completion(&bad),
        Ok(Disposition::IgnoredStale)
    );
    model.primary_completion(&progress).unwrap();
    let (entered, release) = hooks.pause(true);
    let op = model.submit_stored_primary(ID).unwrap();
    entered.await.unwrap();
    assert!(model.primary_action(ID).is_none());
    assert_eq!(
        promote(&mut model, &request),
        Ok(Disposition::IgnoredPending)
    );
    release.send(()).unwrap();
    assert!(op.wait().await.is_err());
    assert!(matches!(model.poll_primary(ID), Err(Failure::Store(_))));
    let catchup = advance(&mut model).await;
    assert!(matches!(&catchup, UpdateConfiguration(c, flags)
        if *flags == NativeProxyFlags::CATCH_UP && c.replicas.0[0].state == NativeReplicaState::InBuild
            && c.replicas.0[0].service_endpoint.is_empty()));
    assert_eq!(
        model.primary_completion(&progress),
        Ok(Disposition::IgnoredStale)
    );
    let mut failed = completion(&catchup);
    failed.error = -7;
    model.primary_completion(&failed).unwrap();
    assert_eq!(model.primary_action(ID), Some(catchup.clone()));
    model.primary_completion(&completion(&catchup)).unwrap();
    let end = advance(&mut model).await;
    assert!(matches!(&end, UpdateConfiguration(c, flags)
        if *flags == NativeProxyFlags::END_RECONFIGURATION && c.replicas.0[0].state == NativeReplicaState::Ready));
    model.primary_completion(&completion(&end)).unwrap();
    let result = advance(&mut model).await;
    let Reply(body) = &result else {
        panic!("missing final FM reply")
    };
    assert_eq!(body.unit.previous, Epoch::default());
    assert_eq!(body.replicas.0[0].previous_role, NativeReplicaRole::None);
    assert_eq!(body.replicas.0[0].last_lsn, 9);
    promote(&mut model, &request).unwrap();
    assert_eq!(model.primary_action(ID), Some(result.clone()));
    let close = restart(&mut model, &body.replicas.0[0]);
    model.restart_close_reply(&close).unwrap();
    let next = commit(&mut model, ID, TIMER).await;
    assert_eq!(next.replica.state, NativeReplicaState::StandBy);
    assert_eq!(next.replica.last_lsn, -1);
    assert!(next.replica.service_endpoint.is_empty());
    assert!(model.primary_action(ID).is_none());
    assert_eq!(
        model.primary_completion(&completion(&end)),
        Ok(Disposition::IgnoredStale)
    );
    store.close().await.unwrap();
}
