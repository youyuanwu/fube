//! OpenSF Test.StateMachine.LastReplicaUp and Test.StateMachine.NodeUpAckProcessing.
use super::*;
use fube_ra_store::{Record, RecordId};

const TIMER: i64 = 150_000_000;
const WAIT_FOR_REOPEN: i64 = 3_000_000_000;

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
    for unit in units {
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
        records.push((key, unit));
    }
    let model = StandbyDiscovery::new(
        &admission().local_node,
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
