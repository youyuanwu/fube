//! Stable persisted 3/2 inventory. No live peer or vote survives startup.
use super::*;
use fubst::serde::{from_slice, to_vec, Inline, ObjectArray};
use NativeReplicaRole::{Primary, Secondary};

#[derive(serde::Serialize, serde::Deserialize)]
struct Row {
    base: Inline<StoredAggregate>,
    membership: Membership,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Membership {
    remotes: ObjectArray<Vec<Replica>>,
    history: ReplicaDeactivationInfo,
}

fn stable(role: NativeReplicaRole) -> Row {
    let mut base = persisted(2);
    base.format = 7;
    base.open_token = 0;
    let body = &mut base.body;
    body.service.target = 3;
    body.unit.target = 3;
    body.service.minimum = 2;
    body.unit.minimum = 2;
    body.replica.version = body.service.version.clone();
    body.replica.current_role = role;
    if role == Secondary {
        body.replica.service_endpoint.clear();
    }
    let mut first = body.replica.clone();
    first.node = peer_source();
    first.id += 1;
    first.current_role = Secondary;
    first.service_endpoint.clear();
    let mut second = first.clone();
    second.node.id = [7; 16];
    second.id += 1;
    if role == Secondary {
        second.current_role = Primary;
        second.service_endpoint = "old-primary".into();
    }
    let mut epoch = body.unit.current;
    epoch.configuration -= 1;
    Row {
        base: Inline(base),
        membership: Membership {
            remotes: ObjectArray(vec![first, second]),
            history: ReplicaDeactivationInfo {
                epoch,
                catchup_lsn: 9,
            },
        },
    }
}

fn row(saved: &Row) -> Record {
    Record {
        key: RecordId::new("ra/entity/v1", "02".repeat(16)),
        value: to_vec(saved).unwrap(),
    }
}

fn ack(model: &mut StandbyDiscovery, report: &ReplicaUp) -> Result<Disposition> {
    model.replica_up_reply(&admission().fm_source, &generation_header(7), report)
}

#[tokio::test]
async fn configured_owners_keep_both_peers_and_history_across_reopen_and_reload() {
    for role in [Primary, Secondary] {
        let mut store = Store::memory(StoreSettings::default()).await.unwrap();
        let saved = stable(role);
        insert(&store, row(&saved)).await;
        let mut model = load(&mut store, 21).await.unwrap();
        assert_eq!(start(&mut model, true), [[2; 16]]);
        model
            .submit_stored_reopen([2; 16])
            .unwrap()
            .wait()
            .await
            .unwrap();
        model.poll_reopen([2; 16], 0).unwrap();
        let mut reply = complete(model.reopening().next().unwrap(), 0);
        reply.replica.replication_endpoint = "new-address".into();
        model.reopen_reply(&reply).unwrap();
        let report = model.take_report(0).unwrap().unwrap();
        let info = &report.replicas.0[0];
        assert!(!info.report_from_primary);
        assert_eq!(info.unit, saved.base.0.body.unit);
        let [local, first, second] = info.replicas.0.as_slice() else {
            panic!("missing configured peer");
        };
        assert!(local.description.up);
        assert_eq!(local.description.state, NativeReplicaState::StandBy);
        assert_eq!(local.description.instance, 51);
        assert_eq!(local.description.current_role, role);
        assert_eq!(local.description.replication_endpoint, "new-address");
        assert!(local.description.service_endpoint.is_empty());
        for (remote, original) in [first, second].into_iter().zip(&saved.membership.remotes.0) {
            let mut expected = original.clone();
            expected.service_endpoint.clear();
            expected.replication_endpoint.clear();
            expected.first_lsn = -1;
            expected.last_lsn = -1;
            assert_eq!(remote.description, expected);
        }
        let mut short = report.clone();
        short.replicas.0[0].replicas.0.pop();
        assert!(ack(&mut model, &short).is_err());
        let mut changed = report.clone();
        changed.replicas.0[0].replicas.0[2].description.instance += 1;
        assert!(ack(&mut model, &changed).is_err());
        assert_eq!(ack(&mut model, &report), Ok(Disposition::Applied));
        assert_eq!(model.status(), ReplicaUploadStatus::Complete);
        let mut intent = DoReconfiguration::default();
        intent.configuration.unit = info.unit.clone();
        intent.configuration.service = info.service.clone();
        intent
            .configuration
            .replicas
            .0
            .push(local.description.clone());
        assert!(matches!(
            model.reconfigure_primary(&admission().fm_source, &generation_header(7), &intent),
            Err(Failure::Unsupported(_))
        ));
        assert!(model.primary_action([2; 16]).is_none());
        drop(model);

        let mut next = load(&mut store, 22).await.unwrap();
        assert!(start(&mut next, false).is_empty());
        let down = next.take_report(0).unwrap().unwrap();
        let members = &down.replicas.0[0].replicas.0;
        assert_eq!(members[1..], info.replicas.0[1..]);
        assert_eq!(members[0].description.instance, 51);
        assert_eq!(members[0].description.node.instance, 22);
        assert!(!members[0].description.up);
        assert!(members[0].description.replication_endpoint.is_empty());
        let snapshot = store
            .submit(Request::Enumerate("ra/entity/v1".into()))
            .unwrap()
            .wait()
            .await
            .unwrap();
        let Output::Snapshot(records) = &*snapshot else {
            unreachable!()
        };
        let row: Row = from_slice(&records[0].value).unwrap();
        assert_eq!(row.membership.history, saved.membership.history);
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn malformed_quorum_rows_fail_before_any_fixup() {
    for case in 0..12 {
        let mut store = Store::memory(StoreSettings::default()).await.unwrap();
        let first = record(persisted(1));
        insert(&store, first.clone()).await;
        let mut saved = stable(Primary);
        let body = &mut saved.base.0.body;
        let peers = &mut saved.membership.remotes.0;
        match case {
            0 => peers.truncate(1),
            1 => peers[1].id = peers[0].id,
            2 => peers[1].node.id = body.replica.node.id,
            3 => peers[1].current_role = Primary,
            4 => peers[0].state = NativeReplicaState::InBuild,
            5 => peers[1].up = false,
            6 => body.service.minimum = 1,
            7 => body.unit.previous = body.unit.current,
            8 => peers[1].previous_role = Secondary,
            9 => saved.membership.history.epoch.configuration += 2,
            10 => saved.membership.history.epoch.configuration -= 1 << 32,
            _ => saved.membership.history.catchup_lsn = -1,
        }
        insert(&store, row(&saved)).await;
        assert!(load(&mut store, 21).await.is_err(), "case {case}");
        let snapshot = store
            .submit(Request::Enumerate("ra/entity/v1".into()))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(matches!(&*snapshot, Output::Snapshot(records) if records[0] == first));
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn committed_quorum_delete_reloads_for_disposal_not_reopen() {
    let mut store = Store::memory(StoreSettings::default()).await.unwrap();
    insert(&store, row(&stable(Secondary))).await;
    let mut model = load(&mut store, 21).await.unwrap();
    assert!(start(&mut model, false).is_empty());
    let mut report = model.take_report(0).unwrap().unwrap();
    report.dropped.0 = std::mem::take(&mut report.replicas.0);
    assert_eq!(ack(&mut model, &report), Ok(Disposition::Applied));
    model
        .submit_stored_delete([2; 16])
        .unwrap()
        .wait()
        .await
        .unwrap();
    model.poll_delete([2; 16], 0).unwrap();
    drop(model);
    let mut next = load(&mut store, 22).await.unwrap();
    assert!(start(&mut next, true).is_empty());
    assert_eq!(next.delete_updates().collect::<Vec<_>>(), [[2; 16]]);
    assert!(next.reopening().next().is_none());
    store.close().await.unwrap();
}
