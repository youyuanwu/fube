use super::*;

pub(super) fn fmm_header(number: i64) -> GenerationHeader {
    GenerationHeader {
        for_fm_replica: true,
        ..generation_header(number)
    }
}

pub(super) async fn dual(initial: Admission, master: NodeInstance) -> (Store, Executor) {
    let store = Store::new(MemoryBackend::new(), StoreSettings::default())
        .await
        .unwrap();
    let executor = Executor::new_with_fmm_session(
        Arc::new(store.clone()),
        initial,
        Settings::default(),
        FmSession {
            source: master,
            generation: generation_header(3).number,
        },
    )
    .unwrap();
    (store, executor)
}

fn start_master(executor: &Executor, source: &NodeInstance, number: i64) {
    let header = fmm_header(number);
    let proposal = executor
        .process_generation_proposal(source, &header)
        .unwrap();
    assert_eq!(proposal.current, header.number);
    assert_eq!(
        executor.process_generation_update(source, &GenerationUpdate::default(), &header),
        Ok(GenerationUpdateOutcome::UploadRequired)
    );
}

#[tokio::test]
async fn same_source_and_number_cannot_cross_acknowledge_manager_uploads() {
    let source = admission().fm_source;
    let (store, executor) = dual(admission(), source.clone()).await;
    start_master(&executor, &source, 8);
    assert_eq!(executor.generation_state().proposed, admission().generation);
    assert!(executor.take_lfum_inventory().unwrap().is_none());
    start_lfum(&executor, 8);
    let fm = executor.take_lfum_inventory().unwrap().unwrap();
    let fmm = executor
        .take_lfum_inventory_for(Owner::Fmm)
        .unwrap()
        .unwrap();
    assert!(!fm.any_replica_found && !fmm.any_replica_found);
    assert_eq!(fm.generation, fmm.generation);
    assert_ne!(fm.upload, fmm.upload);
    for (upload, wrong) in [
        (fm.upload, fmm_header(8)),
        (fmm.upload, generation_header(8)),
    ] {
        assert!(matches!(
            executor.complete_lfum_upload(upload, &source, &wrong),
            Err(Failure::Admission(_))
        ));
    }
    assert_eq!(executor.pending_lfum_uploads(), 2);
    assert_eq!(executor.generation_state().send, admission().generation);
    assert_eq!(
        executor.fmm_generation_state().unwrap().send,
        generation_header(3).number
    );

    start_master(&executor, &source, 9);
    assert!(!executor
        .complete_lfum_upload(fmm.upload, &source, &fmm_header(8))
        .unwrap());
    assert!(executor
        .complete_lfum_upload(fm.upload, &source, &generation_header(8))
        .unwrap());
    let ordinary = executor.generation_state();
    assert!(!ordinary.upload_pending);
    assert_eq!(ordinary.send, generation_header(8).number);
    assert!(executor.fmm_generation_state().unwrap().upload_pending);
    let current = executor
        .take_lfum_inventory_for(Owner::Fmm)
        .unwrap()
        .unwrap();
    assert!(executor
        .complete_lfum_upload(current.upload, &source, &fmm_header(9))
        .unwrap());
    assert_eq!(
        executor.fmm_generation_state().unwrap().send,
        generation_header(9).number
    );
    assert_eq!(executor.generation_state(), ordinary);
    assert_eq!(executor.pending_lfum_uploads(), 0);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn master_generation_is_source_bound_and_does_not_open_ordinary_control() {
    let mut initial = admission();
    initial.owner_ready = false;
    let master = initial.local_node.clone();
    let fm = initial.fm_source.clone();
    let (store, executor) = dual(initial, master.clone()).await;
    let update = GenerationUpdate::default();
    let header = fmm_header(5);
    assert!(executor.process_generation_proposal(&fm, &header).is_err());
    assert_eq!(
        executor.process_generation_update(&master, &update, &header),
        Ok(GenerationUpdateOutcome::Rejected(
            generation_header(3).number
        ))
    );
    start_master(&executor, &master, 5);
    assert_eq!(
        executor.process_generation_update(&master, &update, &fmm_header(4)),
        Ok(GenerationUpdateOutcome::IgnoredStale)
    );
    assert!(executor.process_lfum_upload_reply(&fm, &header).is_err());
    assert!(executor.fmm_generation_state().unwrap().upload_pending);
    assert!(executor
        .process_lfum_upload_reply(&master, &header)
        .unwrap());
    assert_eq!(executor.generation_state().receive, admission().generation);
    assert_eq!(
        executor.replica_upload_status(),
        ReplicaUploadStatus::AwaitingNodeUpAck
    );
    assert_eq!(
        executor
            .submit(add(body(1)))
            .unwrap()
            .wait(WAIT)
            .await
            .unwrap(),
        Disposition::IgnoredNotReady
    );
    finish(&store, &executor).await;
}

#[tokio::test]
async fn lfum_selects_only_the_owners_units_but_fmm_presence_counts_the_whole_map() {
    let mut initial = admission();
    initial.local_node = initial.fm_source.clone();
    let master = admission().local_node;
    let (store, executor) = dual(initial, master.clone()).await;
    let mut app = body(2);
    app.replica.node = admission().fm_source;
    let mut service = app.clone();
    service.unit.id.guid.0 = 1u128.to_be_bytes();
    service.unit.consistency.id = service.unit.id.clone();
    for request in [&app, &service] {
        assert_eq!(
            executor
                .submit(add(request.clone()))
                .unwrap()
                .wait(WAIT)
                .await
                .unwrap(),
            Disposition::Applied
        );
        if request == &app {
            start_master(&executor, &master, 4);
            let empty = executor
                .take_lfum_inventory_for(Owner::Fmm)
                .unwrap()
                .unwrap();
            assert!(empty.units.0.is_empty() && empty.any_replica_found);
            assert!(executor
                .complete_lfum_upload(empty.upload, &master, &fmm_header(4))
                .unwrap());
        }
    }
    start_lfum(&executor, 8);
    start_master(&executor, &master, 5);
    let ordinary = wait_lfum(&executor).await;
    assert_eq!(ordinary.units.0.len(), 1);
    assert_eq!(ordinary.units.0[0].unit, app.unit);
    let inventory = wait_lfum_for(&executor, Owner::Fmm).await;
    assert_eq!(inventory.owner, Owner::Fmm);
    assert_eq!(inventory.units.0.len(), 1);
    assert_eq!(inventory.units.0[0].unit, service.unit);
    finish(&store, &executor).await;
}
