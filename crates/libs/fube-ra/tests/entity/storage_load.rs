//! OpenSF LocalStorageInitializer.cpp:34-169, FailoverUnit.cpp:3962-3998.
use super::*;
use fube_ra_store::{Record, RecordId};

#[path = "storage_load/quorum.rs"]
mod quorum;
#[path = "storage_load/restart.rs"]
mod restart;

fn owner() -> FmSession {
    FmSession {
        source: admission().fm_source,
        generation: admission().generation,
    }
}

pub(super) async fn load(store: &mut Store, instance: u64) -> Result<StandbyDiscovery> {
    StandbyDiscovery::load(
        &NodeInstance {
            instance,
            ..admission().local_node
        },
        owner(),
        NodeDescription::default(),
        store,
        Settings::default(),
    )
    .await
}

pub(super) fn start(model: &mut StandbyDiscovery, activated: bool) -> Vec<EntityId> {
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

fn persisted(id: u8) -> StoredAggregate {
    let mut body = primary_body();
    body.unit.id.guid.0 = [id; 16];
    body.unit.consistency.id = body.unit.id.clone();
    body.unit.target = 1;
    body.unit.minimum = 1;
    body.service.persisted = true;
    body.service.version.instance = 4;
    body.replica.version.instance = 2;
    body.replica.state = NativeReplicaState::Ready;
    body.replica.first_lsn = 3;
    body.replica.last_lsn = 50;
    body.replica.service_endpoint = "old-service".into();
    body.replica.replication_endpoint = "old-replicator".into();
    StoredAggregate {
        format: 2,
        body,
        phase: 1,
        open_token: 82,
        deleted: false,
        cleanup_pending: false,
        close_mode: 0,
        close_token: 0,
        fm_stage: 0,
    }
}

fn record(saved: StoredAggregate) -> Record {
    Record {
        key: RecordId::new(
            "ra/entity/v1",
            format!("{:02x}", saved.body.unit.id.guid.0[0]).repeat(16),
        ),
        value: fubst::serde::to_vec(&saved).unwrap(),
    }
}

pub(super) async fn insert_persisted(store: &Store, id: u8) {
    insert(store, record(persisted(id))).await;
}

async fn insert(store: &Store, row: Record) {
    store
        .submit(Request::Insert(row))
        .unwrap()
        .wait()
        .await
        .unwrap();
}

async fn rows(store: &Store) -> Vec<StoredAggregate> {
    let out = store
        .submit(Request::Enumerate("ra/entity/v1".into()))
        .unwrap()
        .wait()
        .await
        .unwrap();
    let Output::Snapshot(records) = &*out else {
        unreachable!()
    };
    records
        .iter()
        .map(|r| fubst::serde::from_slice(&r.value).unwrap())
        .collect()
}

#[tokio::test]
async fn mixed_load_clears_volatile_authority_and_reconciles_persisted_versions() {
    let (mut store, executor, _) = setup(WAIT).await;
    make_ready(&executor, &primary_body()).await;
    run(&executor, add(body(2))).await;
    effects(&executor);
    make_ready(&executor, &body(3)).await;
    run(&executor, remove(body(3), false)).await;
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::Close { .. }]
    ));
    assert_eq!(
        executor.snapshot([3; 16]).committed.unwrap().phase,
        Phase::Closing
    );
    assert!(matches!(
        load(&mut store, 21).await,
        Err(Failure::Admission(_))
    ));
    executor.close(WAIT).await.unwrap();
    insert(&store, record(persisted(4))).await;
    let mut higher = persisted(5);
    higher.body.replica.version.instance = 8;
    insert(&store, record(higher)).await;
    let mut closing = persisted(6);
    closing.phase = 2;
    closing.close_mode = CloseMode::Abort as i64;
    closing.close_token = 91;
    closing.body.replica.state = NativeReplicaState::Dropped;
    insert(&store, record(closing)).await;
    let mut deleted = persisted(7);
    deleted.phase = 2;
    deleted.close_mode = CloseMode::ForceDelete as i64;
    deleted.deleted = true;
    deleted.body.replica.state = NativeReplicaState::Dropped;
    insert(&store, record(deleted)).await;
    let mut closed = persisted(8);
    closed.phase = 3;
    closed.body.replica.up = false;
    closed.body.replica.state = NativeReplicaState::Dropped;
    closed.body.service.version.instance = 1;
    insert(&store, record(closed)).await;

    let mut model = load(&mut store, 21).await.unwrap();
    assert!(matches!(
        load(&mut store, 22).await,
        Err(Failure::Admission(_))
    ));
    assert_eq!(model.registration().packages.0.len(), 1);
    assert_eq!(model.registration().packages.0[0].version.instance, 4);
    assert_eq!(model.status(), ReplicaUploadStatus::AwaitingNodeUpAck);
    assert!(model.take_report(0).unwrap().is_none());
    assert!(start(&mut model, false).is_empty());
    let report = model.take_report(0).unwrap().unwrap();
    assert!(report.last);
    let ids = |entries: &[FailoverUnitInfo]| {
        entries
            .iter()
            .map(|ft| ft.unit.id.guid.0[0])
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&report.replicas.0), [4, 5]);
    assert_eq!(ids(&report.dropped.0), [1, 2, 6, 8]);
    for info in &report.replicas.0 {
        let r = &info.replicas.0[0].description;
        assert_eq!(r.state, NativeReplicaState::StandBy);
        assert_eq!(r.version, info.service.version);
        assert_eq!(r.instance, 50);
        assert!(!r.up && !info.report_from_primary);
    }
    let saved = rows(&store).await;
    assert_eq!(saved.len(), 8);
    for ft in &saved {
        let r = &ft.body.replica;
        assert_eq!(r.node.instance, 21);
        assert!(!r.up && r.service_endpoint.is_empty() && r.replication_endpoint.is_empty());
        assert_eq!((r.first_lsn, r.last_lsn), (-1, -1));
        assert_eq!((ft.open_token, ft.close_token, ft.fm_stage), (0, 0, 0));
    }
    assert_eq!(saved[0].body.replica.current_role, NativeReplicaRole::None);
    assert!(saved[2].deleted && saved[2].cleanup_pending);
    assert_eq!(saved[4].body.service.version.instance, 8);
    assert_eq!(saved[7].body.service.version.instance, 1);
    assert!(model.reopening().next().is_none());
    assert!(model.delete_registrations().next().is_none());
    drop(model);

    let mut restarted = load(&mut store, 22).await.unwrap();
    assert_eq!(start(&mut restarted, true), [[4; 16], [5; 16]]);
    assert_eq!(
        restarted.delete_updates().collect::<Vec<_>>(),
        [[6; 16], [7; 16]]
    );
    for id in [[4; 16], [5; 16]] {
        restarted
            .submit_stored_reopen(id)
            .unwrap()
            .wait()
            .await
            .unwrap();
        restarted.poll_reopen(id, 0).unwrap();
    }
    for id in [[6; 16], [7; 16]] {
        restarted
            .submit_stored_delete(id)
            .unwrap()
            .wait()
            .await
            .unwrap();
        restarted.poll_delete(id, 0).unwrap();
    }
    assert_eq!(
        restarted.delete_stage([6; 16]),
        Some(StandbyDeleteStage::Drop)
    );
    assert_eq!(
        restarted.delete_stage([7; 16]),
        Some(StandbyDeleteStage::ForceDelete)
    );
    assert!(restarted.reopen_requests().next().is_none());
    drop(restarted);
    let mut again = load(&mut store, 23).await.unwrap();
    assert!(start(&mut again, false).is_empty());
    let report = again.take_report(0).unwrap().unwrap();
    assert_eq!(ids(&report.dropped.0), [1, 2, 6, 8]);
    assert_eq!(report.replicas.0[0].replicas.0[0].description.instance, 51);
    assert_eq!(
        again.delete_stage([7; 16]),
        Some(StandbyDeleteStage::QueuedDelete)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn reject_invalid_or_over_budget_inventory_before_any_fixup() {
    for case in 0..12 {
        let mut store = Store::memory(StoreSettings::default()).await.unwrap();
        let first = record(persisted(1));
        insert(&store, first.clone()).await;
        let mut saved = persisted(2);
        let mut settings = Settings::default();
        match case {
            0 => saved.format = 3,
            1 => saved.body.replica.node.id = [9; 16],
            2 => saved.body.replica.node.instance = 21,
            3 => saved.body.service.target = 2,
            4 => saved.phase = 99,
            5 => settings.max_entities = 1,
            8 => saved.body.unit.target = 2,
            9 => saved.body.unit.consistency.id.guid.0 = [3; 16],
            10 => settings.max_queued_bytes = first.value.len(),
            11 => saved.body.replica.instance = i64::MAX,
            _ => {}
        }
        let mut second = record(saved);
        if case == 6 {
            second.value.pop();
        } else if case == 7 {
            second.key.id = "03".repeat(16);
        }
        insert(&store, second).await;
        let result = StandbyDiscovery::load(
            &NodeInstance {
                instance: 21,
                ..admission().local_node
            },
            owner(),
            NodeDescription::default(),
            &mut store,
            settings,
        )
        .await;
        assert!(result.is_err(), "case {case}");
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
async fn publication_waits_for_all_fixups_and_never_reissues_an_uncertain_write() {
    for (veto, unknown) in [(false, false), (true, false), (false, true)] {
        let (mut store, executor, hooks) = setup(if unknown {
            Duration::from_millis(100)
        } else {
            WAIT
        })
        .await;
        executor.close(WAIT).await.unwrap();
        insert(&store, record(persisted(1))).await;
        insert(&store, record(persisted(2))).await;
        let (binding, resume_binding) = hooks.pause(false);
        let task = tokio::spawn(async move {
            let result = load(&mut store, 21).await;
            (store, result)
        });
        binding.await.unwrap();
        let (read, resume_read) = hooks.pause(false);
        resume_binding.send(()).unwrap();
        read.await.unwrap();
        let (first, resume_first) = hooks.pause(false);
        resume_read.send(()).unwrap();
        first.await.unwrap();
        let (last, resume_last) = hooks.pause(veto);
        resume_first.send(()).unwrap();
        last.await.unwrap();
        assert!(!task.is_finished());
        let (mut store, result) = if unknown {
            let outcome = task.await.unwrap();
            resume_last.send(()).unwrap();
            outcome
        } else {
            resume_last.send(()).unwrap();
            task.await.unwrap()
        };
        if unknown {
            assert!(matches!(result, Err(Failure::Unknown)));
        } else if veto {
            assert!(matches!(result, Err(Failure::Store(_))));
            assert!(load(&mut store, 21).await.is_err());
            assert!(load(&mut store, 22).await.is_ok());
        } else {
            assert!(result.unwrap().registration().any_replica_found);
        }
        store.close().await.unwrap();
        if !veto {
            assert_eq!(
                operations(&hooks),
                ["Insert", "Insert", "other", "other", "Update", "Update"]
            );
        }
    }
}
