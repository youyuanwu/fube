use super::fmm_generation::{dual, fmm_header};
use super::*;

fn reply(report: ReplicaUp, source: &NodeInstance, generation: GenerationHeader) -> Command {
    Command::ReplicaUpReply {
        body: Box::new(report),
        source: source.clone(),
        generation,
    }
}

fn fm_service() -> AddInstance {
    let mut request = body(2);
    request.unit.id.guid.0 = 1u128.to_be_bytes();
    request.unit.consistency.id = request.unit.id.clone();
    request
}

#[tokio::test]
async fn uncertain_or_failed_fmm_delete_does_not_hold_or_complete_fm_startup() {
    for fail in [true, false] {
        let (store, hooks) = controlled_store(Duration::from_millis(50)).await;
        let master = admission().local_node;
        let header = fmm_header(4);
        let executor = Executor::new_with_fmm_session(
            Arc::new(store.clone()),
            admission(),
            Settings::default(),
            FmSession {
                source: master.clone(),
                generation: header.number.clone(),
            },
        )
        .unwrap();
        close_for_upload(&executor, fm_service()).await;
        let ack = NodeUpAck {
            version: FabricVersionInstance {
                instance: 42,
                ..FabricVersionInstance::default()
            },
            ..NodeUpAck::default()
        };
        // FMM cannot initiate a Fabric upgrade during NodeUp.
        assert_eq!(
            executor.process_node_up_ack(&master, &header, &ack, &FabricVersionInstance::default()),
            Ok(Disposition::Applied)
        );
        let report = executor
            .take_initial_replica_up_for(Owner::Fmm)
            .unwrap()
            .unwrap();
        let command = || reply(report.clone(), &master, header.clone());
        let (entered, release) = hooks.pause(fail);
        let ticket = executor.submit(command()).unwrap();
        entered.await.unwrap();
        if !fail {
            assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
        }
        assert!(matches!(executor.submit(command()), Err(Failure::Capacity)));
        assert_eq!(startup(&executor), Ok(Disposition::Applied));
        let empty = executor.take_initial_replica_up().unwrap().unwrap();
        assert!(empty.last && empty.dropped.0.is_empty());
        assert_eq!(
            run(&executor, super::ack(empty, true)).await,
            Disposition::Applied
        );
        assert_eq!(
            executor.replica_upload_status(),
            ReplicaUploadStatus::Complete
        );
        let pending = ReplicaUploadStatus::Pending { replicas: 1 };
        assert_eq!(executor.replica_upload_status_for(Owner::Fmm), pending);
        release.send(()).unwrap();
        if fail {
            assert!(matches!(ticket.resolve(WAIT).await, Err(Failure::Store(_))));
            assert_eq!(executor.replica_upload_status_for(Owner::Fmm), pending);
            assert_eq!(run(&executor, command()).await, Disposition::Applied);
        } else {
            assert_eq!(ticket.resolve(WAIT).await, Ok(Disposition::Applied));
        }
        assert_eq!(
            executor.replica_upload_status_for(Owner::Fmm),
            ReplicaUploadStatus::Complete
        );
        assert_eq!(
            executor.replica_upload_status(),
            ReplicaUploadStatus::Complete
        );
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn activation_does_not_acknowledge_the_other_manager_or_complete_its_upload() {
    for master_first in [true, false] {
        let mut initial = admission();
        initial.owner_ready = false;
        let source = initial.fm_source.clone();
        let (store, executor) = dual(initial, source.clone()).await;
        let ack = |owner: Owner| {
            let header = if owner == Owner::Fm {
                generation_header(7)
            } else {
                fmm_header(7)
            };
            executor.process_node_up_ack(
                &source,
                &header,
                &NodeUpAck {
                    activated: owner == Owner::Fm,
                    activation_sequence: if owner == Owner::Fm { 10 } else { 5 },
                    ..NodeUpAck::default()
                },
                &FabricVersionInstance::default(),
            )
        };
        let (first, second) = if master_first {
            (Owner::Fmm, Owner::Fm)
        } else {
            (Owner::Fm, Owner::Fmm)
        };
        assert_eq!(ack(first), Ok(Disposition::Applied));
        assert_eq!(ack(first), Ok(Disposition::IgnoredStale));
        assert_eq!(
            executor.replica_upload_status_for(second),
            ReplicaUploadStatus::AwaitingNodeUpAck
        );
        assert!(executor
            .take_initial_replica_up_for(second)
            .unwrap()
            .is_none());
        if master_first {
            assert!(!executor.fmm_node_activation().unwrap().activated);
            assert_eq!(executor.node_activation().sequence, -1);
            assert_eq!(
                run(&executor, add(body(1))).await,
                Disposition::IgnoredNotReady
            );
        } else {
            assert_eq!(executor.fmm_node_activation().unwrap().sequence, 10);
        }
        assert_eq!(ack(second), Ok(Disposition::Applied));
        assert_eq!(
            executor.fmm_node_activation(),
            Some(executor.node_activation())
        );
        let pending = ReplicaUploadStatus::Pending { replicas: 0 };
        let fm = executor.take_initial_replica_up().unwrap().unwrap();
        let master = executor
            .take_initial_replica_up_for(Owner::Fmm)
            .unwrap()
            .unwrap();
        assert!(fm.last && !fm.from_fmm && master.last && master.from_fmm);
        assert!(executor
            .submit(reply(master.clone(), &source, generation_header(7)))
            .is_err());
        assert!(executor
            .submit(reply(fm.clone(), &source, fmm_header(7)))
            .is_err());
        assert_eq!(
            run(&executor, reply(master.clone(), &source, fmm_header(6))).await,
            Disposition::IgnoredStale
        );
        assert_eq!(executor.replica_upload_status_for(Owner::Fmm), pending);
        assert_eq!(
            run(&executor, reply(master, &source, fmm_header(7))).await,
            Disposition::Applied
        );
        assert_eq!(
            executor.replica_upload_status_for(Owner::Fmm),
            ReplicaUploadStatus::Complete
        );
        assert_eq!(executor.replica_upload_status(), pending);
        assert_eq!(
            run(&executor, reply(fm, &source, generation_header(7))).await,
            Disposition::Applied
        );
        assert_eq!(
            executor.replica_upload_status(),
            ReplicaUploadStatus::Complete
        );
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn node_up_presence_and_report_membership_use_distinct_native_filters() {
    for only_service in [true, false] {
        let master = admission().local_node;
        let (store, mut executor) = dual(admission(), master.clone()).await;
        close_for_upload(&executor, if only_service { fm_service() } else { body(1) }).await;
        for (source, header) in [
            (admission().fm_source, generation_header(7)),
            (master.clone(), fmm_header(4)),
        ] {
            let discovery = executor
                .initial_discovery(
                    &admission().local_node,
                    &source,
                    &header,
                    NodeDescription::default(),
                )
                .unwrap();
            let registration = discovery.registration().unwrap();
            assert_eq!(
                registration.any_replica_found,
                !only_service || header.for_fm_replica
            );
            assert!(registration.packages.0.is_empty());
            let message = node_up_message_for(registration, header.owner()).unwrap();
            assert_eq!(
                decode_node_up_for(&message, header.owner()).unwrap(),
                *registration
            );
            if header.for_fm_replica {
                assert_eq!(message.headers().effective().actor.get(), FMM_ACTOR);
                assert!(decode_node_up(&message).is_err());
            }
            assert_eq!(
                discovery.accept_node_up_ack(&NodeUpAck::default(), &header),
                Ok(Disposition::Applied)
            );
            let report = discovery.take_report(65536).unwrap().unwrap();
            assert!(report.last);
            assert_eq!(report.from_fmm, header.for_fm_replica);
            assert_eq!(
                report.dropped.0.len(),
                usize::from(only_service == header.for_fm_replica)
            );
            assert_eq!(
                discovery
                    .submit_reply(report, header)
                    .unwrap()
                    .wait(WAIT)
                    .await
                    .unwrap(),
                Disposition::Applied
            );
            assert_eq!(discovery.next_report_in(), Ok(None));
        }
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn mixed_inventory_rejects_cross_owner_deletion_before_starting_any_job() {
    let master = admission().local_node;
    let (store, executor) = dual(admission(), master.clone()).await;
    closed_for_upload(&executor, 1).await;
    close_for_upload(&executor, fm_service()).await;
    let header = fmm_header(4);
    let ack = |source: &NodeInstance| {
        executor.process_node_up_ack(
            source,
            &header,
            &NodeUpAck::default(),
            &FabricVersionInstance::default(),
        )
    };
    assert!(ack(&admission().fm_source).is_err());
    assert_eq!(ack(&master), Ok(Disposition::Applied));
    assert_eq!(startup(&executor), Ok(Disposition::Applied));
    let fm = executor.take_initial_replica_up().unwrap().unwrap();
    let fmm = executor
        .take_initial_replica_up_for(Owner::Fmm)
        .unwrap()
        .unwrap();
    assert_eq!(fm.dropped.0[0].unit, body(1).unit);
    assert_eq!(fmm.dropped.0[0].unit, fm_service().unit);
    let mut mixed = fmm.clone();
    mixed.replicas.0.push(fm.dropped.0[0].clone());
    let before = executor.statistics().accepted;
    assert!(executor
        .submit(reply(mixed, &master, header.clone()))
        .is_err());
    assert!(executor
        .submit(reply(fmm.clone(), &admission().fm_source, header.clone()))
        .is_err());
    assert_eq!(executor.statistics().accepted, before);
    assert_eq!(
        run(&executor, super::ack(fm, true)).await,
        Disposition::Applied
    );
    assert_eq!(
        executor.replica_upload_status(),
        ReplicaUploadStatus::Complete
    );
    assert_eq!(
        executor.replica_upload_status_for(Owner::Fmm),
        ReplicaUploadStatus::Pending { replicas: 1 }
    );
    assert!(
        !executor
            .snapshot(fm_service().unit.id.guid.0)
            .committed
            .unwrap()
            .local_deleted
    );
    assert_eq!(
        run(&executor, reply(fmm, &master, header)).await,
        Disposition::Applied
    );
    assert!(
        executor
            .snapshot(fm_service().unit.id.guid.0)
            .committed
            .unwrap()
            .local_deleted
    );
    assert_eq!(
        executor.replica_upload_status_for(Owner::Fmm),
        ReplicaUploadStatus::Complete
    );
    finish(&store, &executor).await;
}
