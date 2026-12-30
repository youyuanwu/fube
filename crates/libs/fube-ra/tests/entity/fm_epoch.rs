use super::fmm_generation::{dual, fmm_header};
use super::*;
use GenerationUpdateOutcome::*;

const SERVICE: EntityId = 1u128.to_be_bytes();

fn service() -> AddPrimary {
    let mut request = primary_body();
    request.unit.id.guid.0 = SERVICE;
    request.unit.consistency.id = request.unit.id.clone();
    request
}

fn replica(executor: &Executor) -> Arc<EntityState> {
    executor.snapshot(SERVICE).committed.unwrap()
}

fn assert_abort(executor: &Executor) {
    let closing = replica(executor);
    assert_eq!(closing.close_mode, Some(CloseMode::ForceAbort));
    assert!(!closing.local_deleted);
    assert!(matches!(
        effects(executor).as_slice(),
        [Effect::Close { token, body, registration, flags }]
            if *token == closing.close_token
                && *body == closing.body
                && Some(registration) == closing.runtime.as_ref()
                && *flags == NativeProxyFlags::ABORT
    ));
}

fn master_ack(report: ReplicaUp) -> Command {
    Command::ReplicaUpReply {
        body: Box::new(report),
        source: admission().local_node,
        generation: fmm_header(3),
    }
}

async fn setup_service(timeout: Duration) -> (Store, Executor, Arc<Hooks>) {
    let (store, hooks) = controlled_store(timeout).await;
    let executor = Executor::new_with_fmm_session(
        Arc::new(store.clone()),
        admission(),
        Settings::default(),
        FmSession {
            source: admission().local_node,
            generation: fmm_header(3).number,
        },
    )
    .unwrap();
    assert_eq!(
        executor.process_node_up_ack(
            &admission().local_node,
            &fmm_header(3),
            &NodeUpAck::default(),
            &FabricVersionInstance::default(),
        ),
        Ok(Disposition::Applied)
    );
    let empty = executor
        .take_initial_replica_up_for(Owner::Fmm)
        .unwrap()
        .unwrap();
    assert_eq!(
        run(&executor, master_ack(empty)).await,
        Disposition::Applied
    );
    executor
        .process_generation_proposal(&admission().fm_source, &generation_header(8))
        .unwrap();
    (store, executor, hooks)
}

fn check(executor: &Executor, epoch: Epoch) -> FmReplicaCheck {
    let result = executor
        .process_generation_update(
            &admission().fm_source,
            &GenerationUpdate {
                fm_service_epoch: epoch,
            },
            &generation_header(8),
        )
        .unwrap();
    let CheckingFmReplica(check) = result else {
        panic!("expected queued epoch check: {result:?}")
    };
    check
}

fn newer() -> Epoch {
    Epoch {
        data_loss: service().unit.current.data_loss + 1,
        configuration: 1,
    }
}

#[tokio::test]
async fn newer_remote_epoch_aborts_without_deletion_or_generation_progress() {
    let (store, executor, _) = setup_service(WAIT).await;
    make_ready(&executor, &service()).await;
    let before = executor.generation_state();
    let master = executor.fmm_generation_state();
    assert_eq!(
        check(&executor, newer()).wait(WAIT).await,
        Ok(FmReplicaPending)
    );
    let closing = replica(&executor);
    assert_abort(&executor);
    assert_eq!(
        check(&executor, newer()).wait(WAIT).await,
        Ok(FmReplicaPending)
    );
    assert!(effects(&executor).is_empty());
    assert_eq!(executor.generation_state(), before);
    assert_eq!(executor.fmm_generation_state(), master);
    assert_eq!(executor.pending_lfum_uploads(), 0);

    let completion = CloseCompletion {
        unit: closing.body.unit.clone(),
        replica: closing.body.replica.clone(),
        error: 0,
    };
    assert_eq!(
        run(&executor, Command::CompleteClose(Box::new(completion))).await,
        Disposition::Applied
    );
    let closed = replica(&executor);
    assert_eq!(closed.phase, Phase::Closed);
    assert_eq!(closed.fm_stage, FmStage::ReplicaDropped);
    assert!(!closed.local_deleted && !closed.cleanup_pending);
    assert!(effects(&executor).contains(&Effect::RequestReportRetry));
    assert_eq!(executor.generation_state(), before);
    assert_eq!(executor.pending_lfum_uploads(), 0);
    assert_eq!(
        check(&executor, newer()).wait(WAIT).await,
        Ok(UploadRequired)
    );
    let upload = executor.take_lfum_inventory().unwrap().unwrap();
    assert!(upload.units.0.is_empty() && !upload.any_replica_found);
    assert_eq!(executor.generation_state().send, before.send);
    assert_eq!(
        executor.generation_state().receive,
        generation_header(8).number
    );

    run(&executor, Command::RetryReport(service().unit.id)).await;
    let Effect::ReplicaUp(report) = effects(&executor).remove(0) else {
        panic!("missing drop")
    };
    assert!(report.from_fmm && !report.last);
    assert_eq!(report.dropped.0[0].unit, closing.body.unit);
    let mut foreign = (*report).clone();
    foreign.from_fmm = false;
    assert!(executor.submit(ack(foreign, true)).is_err());
    let mut stale = (*report).clone();
    stale.dropped.0[0].replicas.0[0].description.instance += 1;
    let mut wrong = master_ack((*report).clone());
    if let Command::ReplicaUpReply { source, .. } = &mut wrong {
        source.instance += 1;
    }
    assert!(matches!(executor.submit(wrong), Err(Failure::Admission(_))));
    assert_eq!(
        run(&executor, master_ack(stale)).await,
        Disposition::IgnoredStale
    );
    assert!(!replica(&executor).local_deleted);
    assert_eq!(
        run(&executor, master_ack(*report)).await,
        Disposition::Applied
    );
    assert!(replica(&executor).local_deleted);
    assert_eq!(executor.fmm_generation_state(), master);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn newer_epoch_cannot_abort_before_fmm_registration_or_from_the_local_fm() {
    for local in [false, true] {
        let mut initial = admission();
        if local {
            initial.local_node = initial.fm_source.clone();
        }
        let mut request = service();
        request.replica.node = initial.local_node.clone();
        let (store, executor) = dual(initial, admission().local_node).await;
        make_ready(&executor, &request).await;
        executor
            .process_generation_proposal(&admission().fm_source, &generation_header(8))
            .unwrap();
        if local {
            assert_eq!(
                executor.process_generation_update(
                    &admission().fm_source,
                    &GenerationUpdate {
                        fm_service_epoch: newer()
                    },
                    &generation_header(8)
                ),
                Ok(UploadRequired)
            );
        } else {
            assert_eq!(
                check(&executor, newer()).wait(WAIT).await,
                Ok(FmReplicaPending)
            );
            assert_eq!(executor.generation_state().receive, admission().generation);
            assert_eq!(executor.pending_lfum_uploads(), 0);
        }
        assert_eq!(replica(&executor).phase, Phase::Ready);
        assert!(effects(&executor).is_empty());
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn equal_and_lower_epochs_upload_without_disturbing_the_local_primary() {
    let (store, executor, _) = setup_service(WAIT).await;
    make_ready(&executor, &service()).await;
    let original = replica(&executor);
    let current = original.body.unit.current;
    for epoch in [
        current,
        Epoch {
            configuration: i64::MAX,
            data_loss: current.data_loss - 1,
        },
    ] {
        assert_eq!(check(&executor, epoch).wait(WAIT).await, Ok(UploadRequired));
    }
    assert_eq!(executor.pending_lfum_uploads(), 2);
    assert_eq!(
        executor.process_generation_update(
            &admission().local_node,
            &GenerationUpdate {
                fm_service_epoch: newer()
            },
            &fmm_header(3)
        ),
        Ok(UploadRequired)
    );
    assert_eq!(
        wait_lfum_for(&executor, Owner::Fmm).await.units.0[0].unit,
        original.body.unit
    );
    assert_eq!(replica(&executor), original);
    assert!(effects(&executor).is_empty());
    finish(&store, &executor).await;
}

#[tokio::test]
async fn queued_epoch_check_revalidates_after_private_open_and_never_aborts_unopened_service() {
    let (store, executor, hooks) = setup_service(WAIT).await;
    let (entered, release) = hooks.pause(false);
    let open = executor.submit(primary_add(service())).unwrap();
    entered.await.unwrap();
    let queued = check(&executor, newer());
    assert_eq!(queued.wait(Duration::ZERO).await, Err(Failure::Unknown));
    executor
        .process_generation_proposal(&admission().fm_source, &generation_header(9))
        .unwrap();
    release.send(()).unwrap();
    assert_eq!(open.resolve(WAIT).await, Ok(Disposition::Applied));
    assert_eq!(
        queued.resolve(WAIT).await,
        Ok(Rejected(generation_header(9).number))
    );
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::Open { .. }]
    ));
    let update = GenerationUpdate {
        fm_service_epoch: newer(),
    };
    let CheckingFmReplica(check) = executor
        .process_generation_update(&admission().fm_source, &update, &generation_header(9))
        .unwrap()
    else {
        panic!("expected queued check")
    };
    assert_eq!(check.wait(WAIT).await, Ok(FmReplicaPending));
    assert_eq!(replica(&executor).phase, Phase::Opening);
    assert!(effects(&executor).is_empty());
    assert_eq!(executor.pending_lfum_uploads(), 0);
    assert_eq!(executor.generation_state().receive, admission().generation);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn force_abort_waits_for_the_original_write_and_retries_only_after_definite_failure() {
    for fail in [true, false] {
        let (store, executor, hooks) = setup_service(Duration::from_millis(50)).await;
        make_ready(&executor, &service()).await;
        let original = replica(&executor);
        let (entered, release) = hooks.pause(fail);
        let job = check(&executor, newer());
        entered.await.unwrap();
        if !fail {
            assert_eq!(job.wait(WAIT).await, Err(Failure::Unknown));
            assert!(executor.snapshot(SERVICE).fenced);
        }
        assert_eq!(replica(&executor), original);
        assert!(effects(&executor).is_empty());
        assert_eq!(executor.pending_lfum_uploads(), 0);
        release.send(()).unwrap();
        if fail {
            assert!(matches!(job.resolve(WAIT).await, Err(Failure::Store(_))));
            assert_eq!(replica(&executor), original);
            assert!(effects(&executor).is_empty());
            assert_eq!(
                check(&executor, newer()).wait(WAIT).await,
                Ok(FmReplicaPending)
            );
        } else {
            assert_eq!(job.resolve(WAIT).await, Ok(FmReplicaPending));
        }
        assert_abort(&executor);
        assert_eq!(executor.generation_state().receive, admission().generation);
        finish(&store, &executor).await;
    }
}
