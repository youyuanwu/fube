//! OpenSF Test.StateMachine.ReplicaUpReply.cpp:336-470.
use super::*;
use StandbyDeleteStage::{Closed, ForceDelete, QueuedDelete};

const ID: EntityId = [1; 16];

fn dropped(mut report: ReplicaUp) -> ReplicaUp {
    report.dropped = std::mem::take(&mut report.replicas);
    report
}

pub(super) fn encode_delete(update: &StandbyDelete) -> Result<Vec<u8>> {
    let mut bytes = encode(&update.body)?;
    bytes.push(match update.stage {
        QueuedDelete => 1,
        ForceDelete => 2,
        Closed => 3,
        StandbyDeleteStage::InDrop => 4,
        StandbyDeleteStage::Drop => 5,
        StandbyDeleteStage::Dropped => 6,
        StandbyDeleteStage::ForceAbort { local_deleted } => 7 + u8::from(local_deleted),
        StandbyDeleteStage::Abort => 9,
    });
    Ok(bytes)
}

async fn write(model: &mut StandbyDiscovery, stage: StandbyDeleteStage, instance: i64) {
    assert_eq!(model.delete_updates().collect::<Vec<_>>(), [ID]);
    let op = model
        .submit_delete(ID, |update| {
            assert_eq!(update.stage, stage);
            assert_eq!(update.body.replica.instance, instance);
            assert_eq!(update.body.replica.up, stage == ForceDelete);
            encode_delete(update)
        })
        .unwrap();
    op.wait().await.unwrap();
    assert_eq!(model.poll_delete(ID, 0), Ok(Disposition::Applied));
    assert_eq!(model.delete_stage(ID), Some(stage));
}

async fn finish_abort(model: &mut StandbyDiscovery) {
    let (body, flags) = model.delete_closes().next().unwrap();
    assert_eq!(flags, NativeProxyFlags::ABORT);
    assert_eq!(body.replica.instance, 51);
    let mut result = CloseCompletion {
        unit: body.unit,
        replica: body.replica,
        error: 0,
    };
    result.replica.instance -= 1;
    assert_eq!(
        model.delete_close_reply(&result),
        Ok(Disposition::IgnoredStale)
    );
    result.replica.instance += 1;
    result.error = 1;
    assert_eq!(model.delete_close_reply(&result), Ok(Disposition::Applied));
    assert!(model.delete_closes().next().is_some());
    result.error = 0;
    assert_eq!(model.delete_close_reply(&result), Ok(Disposition::Applied));
    assert_eq!(model.delete_stage(ID), Some(ForceDelete));
    assert!(model.delete_closes().next().is_none());
    write(model, Closed, 51).await;
    assert_eq!(
        model.delete_close_reply(&result),
        Ok(Disposition::IgnoredStale)
    );
    assert!(model.take_report(10 * TIMER).unwrap().is_none());
}

#[tokio::test]
async fn down_delete_queues_until_activation_then_aborts_instead_of_reopening() {
    let (mut model, store, hooks) = discovery(vec![down(1)], WAIT).await;
    start(&mut model, false);
    let report = dropped(model.take_report(0).unwrap().unwrap());
    let mut stale = report.clone();
    stale.dropped.0[0].replicas.0[0].description.id += 1;
    assert_eq!(reply(&mut model, &stale), Ok(Disposition::IgnoredStale));
    assert!(model.delete_updates().next().is_none());
    assert_eq!(reply(&mut model, &report), Ok(Disposition::Applied));
    let (entered, release) = hooks.pause(false);
    let op = model.submit_delete(ID, encode_delete).unwrap();
    entered.await.unwrap();
    assert_eq!(model.poll_delete(ID, 0), Ok(Disposition::IgnoredPending));
    assert_eq!(model.delete_stage(ID), None);
    assert_eq!(model.status(), ReplicaUploadStatus::Pending { replicas: 1 });
    assert_eq!(reply(&mut model, &report), Err(Failure::Capacity));
    release.send(()).unwrap();
    op.wait().await.unwrap();
    model.poll_delete(ID, 0).unwrap();
    assert_eq!(model.delete_stage(ID), Some(QueuedDelete));
    assert_eq!(model.status(), ReplicaUploadStatus::Complete);
    assert!(model.delete_registrations().next().is_none());
    assert!(model.delete_closes().next().is_none());
    for sequence in [4, 5, 5] {
        let work = model
            .node_activate(
                &admission().fm_source,
                &generation_header(7),
                &activation(sequence),
            )
            .unwrap()
            .unwrap();
        assert!(work.updates.is_empty());
        assert_eq!(model.delete_updates().count(), usize::from(sequence > 4));
    }
    assert!(model.reopening().next().is_none());
    write(&mut model, ForceDelete, 51).await;
    let pending = model.delete_registrations().next().unwrap().clone();
    assert!(model.delete_closes().next().is_none());
    assert_eq!(
        model.registered(&pending.unit, &down(1).replica),
        Ok(Disposition::IgnoredStale)
    );
    model.registered(&pending.unit, &pending.replica).unwrap();
    finish_abort(&mut model).await;
    assert_eq!(operations(&hooks), ["Insert", "Update", "Update", "Update"]);
    store.close().await.unwrap();
}

#[tokio::test]
async fn dropped_pre_reopen_instance_deletes_current_with_or_without_registration() {
    for (registered, opened) in [(false, false), (true, false), (false, true)] {
        let (mut model, store, _) = discovery(vec![down(1)], WAIT).await;
        start(&mut model, true);
        let update = commit(&mut model, ID, 0).await;
        let old = model.take_report(WAIT_FOR_REOPEN + TIMER).unwrap().unwrap();
        assert_eq!(local(&old).instance, 50);
        if registered {
            model.registered(&update.unit, &update.replica).unwrap();
        }
        if opened {
            model.reopen_reply(&reopened(&update)).unwrap();
        }
        let instruction = dropped(old);
        reply(&mut model, &instruction).unwrap();
        assert_eq!(
            model.reopen_reply(&reopened(&update)),
            Err(Failure::Capacity)
        );
        let stage = if registered || opened {
            ForceDelete
        } else {
            Closed
        };
        write(&mut model, stage, 51).await;
        assert_eq!(model.status(), ReplicaUploadStatus::Complete);
        assert!(model.reopening().next().is_none());
        assert_eq!(
            model.reopen_reply(&reopened(&update)),
            Ok(Disposition::IgnoredStale)
        );
        assert_eq!(
            reply(&mut model, &instruction),
            Ok(Disposition::IgnoredStale)
        );
        if stage == ForceDelete {
            finish_abort(&mut model).await;
        } else {
            assert!(model.delete_closes().next().is_none());
        }
        assert!(model.take_report(2 * WAIT_FOR_REOPEN).unwrap().is_none());
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn unknown_force_delete_retains_original_write_and_matches_only_its_late_result() {
    let (mut model, store, hooks) = discovery(vec![down(1)], Duration::from_millis(50)).await;
    start(&mut model, true);
    let update = commit(&mut model, ID, 0).await;
    model.reopen_reply(&reopened(&update)).unwrap();
    let instruction = dropped(model.take_report(0).unwrap().unwrap());
    reply(&mut model, &instruction).unwrap();
    let (entered, release) = hooks.pause(false);
    let op = model.submit_delete(ID, encode_delete).unwrap();
    entered.await.unwrap();
    assert_eq!(op.wait().await.unwrap_err().kind, ErrorKind::Unknown);
    assert_eq!(model.poll_delete(ID, 0), Err(Failure::Unknown));
    assert!(matches!(
        model.submit_delete(ID, encode_delete),
        Err(Failure::Capacity)
    ));
    assert!(model.delete_closes().next().is_none());
    assert_eq!(model.status(), ReplicaUploadStatus::Pending { replicas: 1 });
    release.send(()).unwrap();
    op.resolve(WAIT).await.unwrap();
    drop(op);
    model.poll_delete(ID, 0).unwrap();
    assert_eq!(model.status(), ReplicaUploadStatus::Complete);
    assert!(model.delete_closes().next().is_some());
    assert_eq!(operations(&hooks), ["Insert", "Update", "Update"]);
    store.close().await.unwrap();
}

#[tokio::test]
async fn persisted_group_waits_for_all_deletes_and_does_not_reapply_committed_siblings() {
    let (mut model, store, hooks) = discovery(vec![down(1), down(2), down(3)], WAIT).await;
    start(&mut model, false);
    let mut report = dropped(model.take_report(0).unwrap().unwrap());
    report.replicas.0.push(report.dropped.0.pop().unwrap());
    assert_eq!(reply(&mut model, &report), Ok(Disposition::Applied));
    assert_eq!(model.status(), ReplicaUploadStatus::Pending { replicas: 2 });
    write_one(&mut model, ID).await;
    assert_eq!(model.status(), ReplicaUploadStatus::Pending { replicas: 1 });
    assert!(model.take_report(2 * TIMER).unwrap().is_none());
    let second = [2; 16];
    let (entered, release) = hooks.pause(true);
    let op = model.submit_delete(second, encode_delete).unwrap();
    entered.await.unwrap();
    release.send(()).unwrap();
    op.wait().await.unwrap_err();
    assert!(matches!(
        model.poll_delete(second, 0),
        Err(Failure::Store(_))
    ));
    let retry = model.take_report(2 * TIMER).unwrap().unwrap();
    assert!(retry.last);
    assert_eq!(retry.replicas.0.len(), 1);
    assert_eq!(retry.replicas.0[0].unit.id.guid.0, second);
    reply(&mut model, &report).unwrap();
    assert_eq!(model.delete_updates().collect::<Vec<_>>(), [second]);
    write_one(&mut model, second).await;
    assert_eq!(model.status(), ReplicaUploadStatus::Complete);
    assert_eq!(model.delete_stage(ID), Some(QueuedDelete));
    assert_eq!(model.delete_stage([3; 16]), None);
    store.close().await.unwrap();
}

async fn write_one(model: &mut StandbyDiscovery, id: EntityId) {
    model
        .submit_delete(id, encode_delete)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(model.poll_delete(id, 0), Ok(Disposition::Applied));
}

#[tokio::test]
async fn mixed_drop_veto_retries_only_the_persisted_record() {
    let (store, mut executor, _) = setup(WAIT).await;
    closed_for_upload(&executor, 2).await;
    let (model, persisted, hooks) = discovery(vec![down(1)], WAIT).await;
    let mut mixed = model.with_volatile(&mut executor).unwrap();
    let header = generation_header(7);
    let ack = NodeUpAck {
        activated: false,
        ..Default::default()
    };
    mixed.node_up_ack(&header, &ack, 0).unwrap();
    let mut report = mixed.take_report(0).unwrap().unwrap();
    std::mem::swap(&mut report.replicas, &mut report.dropped);
    mixed.submit_reply(report, header.clone()).unwrap();
    assert_eq!(
        mixed.finish_reply(WAIT).await,
        Ok(Disposition::IgnoredPending)
    );
    let (entered, release) = hooks.pause(true);
    let op = mixed.submit_delete(ID, encode_delete).unwrap();
    entered.await.unwrap();
    release.send(()).unwrap();
    op.wait().await.unwrap_err();
    assert!(matches!(mixed.poll_delete(ID, 0), Err(Failure::Store(_))));
    assert!(matches!(
        mixed.finish_reply(WAIT).await,
        Err(Failure::Store(_))
    ));
    assert_eq!(mixed.status(), ReplicaUploadStatus::Pending { replicas: 1 });
    let retry = mixed.take_report(2 * TIMER).unwrap().unwrap();
    assert!(retry.last && retry.dropped.0.is_empty());
    assert_eq!(local(&retry).instance, 50);
    mixed.submit_reply(dropped(retry), header).unwrap();
    mixed
        .submit_delete(ID, encode_delete)
        .unwrap()
        .wait()
        .await
        .unwrap();
    mixed.poll_delete(ID, 0).unwrap();
    assert_eq!(mixed.finish_reply(WAIT).await, Ok(Disposition::Applied));
    assert_eq!(mixed.status(), ReplicaUploadStatus::Complete);
    let effect = mixed.pending_effect().unwrap();
    assert_eq!(effect.entity, [2; 16]);
    assert!(matches!(effect.effect, Effect::RemoveReply(_)));
    mixed.effect_written(effect.operation).unwrap();
    assert!(mixed.pending_effect().is_none());
    drop(mixed);
    finish(&store, &executor).await;
    persisted.close().await.unwrap();
}
