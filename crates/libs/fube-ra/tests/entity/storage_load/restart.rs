use super::*;
use std::path::Path;

fn binding() -> RestartBinding {
    RestartBinding {
        deployment: "original".into(),
        local: admission().local_node,
        fm: owner(),
    }
}

async fn restart(
    binding: &RestartBinding,
    path: &Path,
    ticks: u64,
) -> Result<(Store, StandbyDiscovery)> {
    binding
        .open_existing(
            path,
            StoreSettings::default(),
            ticks,
            NodeDescription::default(),
            Settings::default(),
        )
        .await
}

async fn saved_node(store: &Store) -> Record {
    let snapshot = store
        .submit(Request::Enumerate("ra/node/v1".into()))
        .unwrap()
        .wait()
        .await
        .unwrap();
    let Output::Snapshot(records) = &*snapshot else {
        unreachable!()
    };
    records[0].clone()
}

#[tokio::test]
async fn crashed_singleton_requires_exact_ready_row_before_reserving_or_fixing_up() {
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let binding = binding();
    let store = binding.create_new(&path, Default::default()).await.unwrap();
    let mut saved = persisted(1);
    saved.body.replica.version = saved.body.service.version.clone();
    saved.body.replica.up = true;
    let ready = saved.body.clone();
    insert(&store, record(saved)).await;
    store.close().await.unwrap();
    let settings = || Settings {
        persisted_local_primary: true,
        max_entities: 1,
        ..Default::default()
    };
    let mut stale = ready.clone();
    stale.replica.service_endpoint = "another-service".into();
    assert!(matches!(
        binding
            .open_crashed_singleton(&path, &stale, 99, Default::default(), settings())
            .await,
        Err(Failure::Admission("persisted predecessor mismatch"))
    ));
    let (store, mut startup) = binding
        .open_crashed_singleton(&path, &ready, 21, Default::default(), settings())
        .await
        .unwrap();
    assert_eq!(startup.local_node().instance, 21);
    assert!(startup.commit_reopen().await.is_err());
    let fixed = rows(&store).await.pop().unwrap().body.replica;
    assert_eq!(fixed.node, *startup.local_node());
    assert_eq!(fixed.instance, ready.replica.instance);
    assert!(!fixed.up);
    assert_eq!(fixed.state, NativeReplicaState::StandBy);
    assert_eq!((fixed.first_lsn, fixed.last_lsn), (-1, -1));
    assert!(fixed.service_endpoint.is_empty() && fixed.replication_endpoint.is_empty());
    store.close().await.unwrap();
    assert!(binding
        .open_crashed_singleton(&path, &ready, 22, Default::default(), settings())
        .await
        .is_err());
}

#[tokio::test]
async fn interrupted_startup_cannot_launch_after_rejected_increment_or_foreign_fixup() {
    for changed in [false, true] {
        let dir = private_directory();
        let path = dir.0.join("ra.sqlite");
        let binding = binding();
        let store = binding.create_new(&path, Default::default()).await.unwrap();
        let mut saved = persisted(1);
        saved.body.replica.version = saved.body.service.version.clone();
        let ready = saved.body.clone();
        insert(&store, record(saved)).await;
        store.close().await.unwrap();
        let (store, mut startup) = binding
            .open_crashed_singleton(
                &path,
                &ready,
                21,
                Default::default(),
                Settings {
                    persisted_local_primary: true,
                    max_entities: 1,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        startup
            .accept_node_up_ack(
                &binding.fm.source,
                &generation_header(7),
                &NodeUpAck {
                    activated: true,
                    activation_sequence: 1,
                    ..Default::default()
                },
            )
            .unwrap();
        if changed {
            let mut fixed = rows(&store).await.pop().unwrap();
            fixed.body.replica.instance += 1;
            store
                .submit(Request::Update(record(fixed)))
                .unwrap()
                .wait()
                .await
                .unwrap();
            drop(store);
            let mut next = binding.fm.clone();
            next.generation.generation += 1;
            assert!(matches!(
                startup
                    .restart_before_launch(next, 99, Default::default())
                    .await,
                Err(Failure::Admission("persisted predecessor mismatch"))
            ));
        } else {
            store.close().await.unwrap();
            assert!(matches!(
                startup.commit_reopen().await,
                Err(Failure::Store(_))
            ));
            assert!(startup.into_executor().is_err());
        }
    }
}

#[tokio::test]
async fn interrupted_singleton_needs_fresh_fm_and_exact_issued_promotion_before_fixup() {
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let mut binding = binding();
    let store = binding.create_new(&path, Default::default()).await.unwrap();
    let mut saved = persisted(1);
    saved.open_token = binding.local.instance;
    saved.body.replica.version = saved.body.service.version.clone();
    saved.body.replica.service_endpoint.clear();
    saved.body.replica.state = NativeReplicaState::StandBy;
    saved.body.replica.first_lsn = -1;
    saved.body.replica.last_lsn = -1;
    let observed = saved.body.clone();
    saved.body.unit.previous = observed.unit.current;
    saved.body.unit.current.configuration += 0x1_0000_0001;
    saved.body.replica.previous_role = NativeReplicaRole::Primary;
    saved.body.replica.state = NativeReplicaState::InBuild;
    let mut request = DoReconfiguration::default();
    request.configuration.unit = saved.body.unit.clone();
    request.configuration.service = saved.body.service.clone();
    let mut member = saved.body.replica.clone();
    member.replication_endpoint.clear();
    request.configuration.replicas.0.push(member);
    saved.body.replica.first_lsn = 3;
    saved.body.replica.last_lsn = 50;
    insert(&store, record(saved)).await;
    store.close().await.unwrap();
    let settings = || Settings {
        persisted_local_primary: true,
        max_entities: 1,
        ..Default::default()
    };
    assert!(binding
        .open_interrupted_singleton(
            &path,
            &observed,
            Some(&request),
            99,
            Default::default(),
            settings()
        )
        .await
        .is_err());
    binding.fm.generation.generation += 1;
    assert!(binding
        .open_interrupted_singleton(&path, &observed, None, 99, Default::default(), settings())
        .await
        .is_err());
    let mut wrong = observed.clone();
    wrong.replica.replication_endpoint = "replacement".into();
    assert!(binding
        .open_interrupted_singleton(
            &path,
            &wrong,
            Some(&request),
            99,
            Default::default(),
            settings()
        )
        .await
        .is_err());
    let mut guessed = request.clone();
    guessed.configuration.replicas.0[0].last_lsn = 50;
    assert!(binding
        .open_interrupted_singleton(
            &path,
            &observed,
            Some(&guessed),
            99,
            Default::default(),
            settings()
        )
        .await
        .is_err());
    let (store, startup) = binding
        .open_interrupted_singleton(
            &path,
            &observed,
            Some(&request),
            1,
            Default::default(),
            settings(),
        )
        .await
        .unwrap();
    assert_eq!(startup.local_node().instance, 21);
    let fixed = rows(&store).await.pop().unwrap().body;
    assert_eq!(fixed.unit.current, request.configuration.unit.current);
    assert_eq!(fixed.replica.instance, observed.replica.instance);
    assert_eq!(fixed.replica.previous_role, NativeReplicaRole::None);
    assert_eq!(fixed.replica.state, NativeReplicaState::StandBy);
    assert!(!fixed.replica.up && fixed.replica.replication_endpoint.is_empty());
    assert_eq!((fixed.replica.first_lsn, fixed.replica.last_lsn), (-1, -1));
    store.close().await.unwrap();
}

#[tokio::test]
async fn stateless_handoff_is_single_use_and_binds_the_exact_fixed_slot() {
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let mut current = binding();
    let store = current
        .create_new(&path, StoreSettings::default())
        .await
        .unwrap();
    let executor =
        Executor::new(Arc::new(store.clone()), admission(), Settings::default()).unwrap();
    make_ready(&executor, &body(1)).await;
    finish(&store, &executor).await;
    let (store, mut model) = restart(&current, &path, 30).await.unwrap();
    current.local = model.local_node().clone();
    assert!(model.stage_stateless_restart(0).await.is_err());
    model.stage_stateless_restart(15).await.unwrap();
    assert!(model.stage_stateless_restart(16).await.is_err());
    let (fixed, deleted) = model.stateless_tombstone().unwrap().unwrap();
    assert!(!deleted);
    let expected = fixed.clone();
    let snapshot = store
        .submit(Request::Enumerate("ra/entity/v1".into()))
        .unwrap()
        .wait()
        .await
        .unwrap();
    let Output::Snapshot(records) = &*snapshot else {
        unreachable!()
    };
    let row = records[0].clone();
    store
        .submit(Request::Delete(row.key.clone()))
        .unwrap()
        .wait()
        .await
        .unwrap();
    store.close().await.unwrap();
    assert!(current
        .claim_stateless(&path, 15, Settings::default())
        .await
        .is_err());
    let store = Store::open_existing(
        &path,
        Identity {
            deployment: current.deployment.clone(),
            node: "04".repeat(16),
        },
        StoreSettings::default(),
    )
    .await
    .unwrap();
    insert(&store, row).await;
    store.close().await.unwrap();
    assert!(restart(&current, &path, 31).await.is_err());
    assert!(current
        .claim_stateless(&path, 16, Settings::default())
        .await
        .is_err());
    let mut wrong = current.clone();
    wrong.fm.generation.generation += 1;
    assert!(wrong
        .claim_stateless(&path, 15, Settings::default())
        .await
        .is_err());
    let (store, executor) = current
        .claim_stateless(&path, 15, Settings::default())
        .await
        .unwrap();
    let state = executor.snapshot([1; 16]).committed.unwrap();
    assert_eq!(*state.body, expected);
    assert_eq!(state.phase, Phase::Closed);
    assert!(state.runtime.is_none() && state.usage.is_none());
    finish(&store, &executor).await;
    assert!(current
        .retire_stateless_handoff(&path, 15, &mut model, RestartProgress::AwaitingProfile)
        .await
        .is_err());
    assert!(current
        .claim_stateless(&path, 15, Settings::default())
        .await
        .is_err());
}

#[tokio::test]
async fn empty_handoff_binds_the_profile_even_without_an_ft() {
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let mut current = binding();
    let store = current
        .create_new(&path, StoreSettings::default())
        .await
        .unwrap();
    store.close().await.unwrap();
    let (store, mut model) = restart(&current, &path, 30).await.unwrap();
    current.local = model.local_node().clone();
    let session = RestartSession {
        profile: RestartProfile::VolatileSingleton,
        id: 15,
    };
    model.stage_volatile_restart(session.clone()).await.unwrap();
    store.close().await.unwrap();
    assert!(current
        .claim_stateless(&path, session.id, Settings::default())
        .await
        .is_err());
    assert!(current
        .retire_stateless_handoff(&path, session.id, &mut model, RestartProgress::BeforeNodeUp)
        .await
        .is_err());
    let (store, executor) = current
        .claim_volatile(&path, session, Settings::default())
        .await
        .unwrap();
    finish(&store, &executor).await;
}

#[tokio::test]
async fn loaded_singleton_only_deletes_on_its_sent_roleless_drop() {
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let mut current = binding();
    let store = current
        .create_new(&path, StoreSettings::default())
        .await
        .unwrap();
    let mut saved = persisted(1);
    saved.body.service.persisted = false;
    insert(&store, record(saved)).await;
    store.close().await.unwrap();
    let (store, mut model) = restart(&current, &path, 30).await.unwrap();
    let session = RestartSession {
        profile: RestartProfile::VolatileSingleton,
        id: 15,
    };
    current.local = model.local_node().clone();
    model.stage_volatile_restart(session.clone()).await.unwrap();
    store.close().await.unwrap();
    let (store, mut executor) = current
        .claim_volatile(&path, session, Settings::default())
        .await
        .unwrap();
    let generation = generation_header(7);
    {
        let upload = executor
            .initial_discovery(
                &current.local,
                &current.fm.source,
                &generation,
                NodeDescription::default(),
            )
            .unwrap();
        upload
            .accept_node_up_ack(&NodeUpAck::default(), &generation)
            .unwrap();
        let mut processed = upload.take_report(65536).unwrap().unwrap();
        processed.replicas = std::mem::take(&mut processed.dropped);
        let mut stale = processed.clone();
        stale.replicas.0[0].replicas.0[0].description.current_role = NativeReplicaRole::Primary;
        assert_eq!(
            upload
                .submit_reply(stale, generation.clone())
                .unwrap()
                .wait(WAIT)
                .await
                .unwrap(),
            Disposition::IgnoredStale
        );
        assert!(upload.pending_effect().is_none());
        assert_eq!(
            upload
                .submit_reply(processed, generation)
                .unwrap()
                .wait(WAIT)
                .await
                .unwrap(),
            Disposition::Applied
        );
        assert!(rows(&store).await[0].deleted);
        assert!(matches!(
            upload.pending_effect().unwrap().effect,
            Effect::DeleteReplicaReply(_)
        ));
    }
    finish(&store, &executor).await;
}

#[tokio::test]
async fn secondary_grant_binds_peers_and_only_the_reserved_new_idle() {
    for role in [
        NativeReplicaRole::Idle,
        NativeReplicaRole::Secondary,
        NativeReplicaRole::Primary,
    ] {
        check_secondary_grant(role, false).await;
    }
}

#[tokio::test]
async fn idle_that_missed_activate_requires_the_exact_intervening_epoch() {
    check_secondary_grant(NativeReplicaRole::Idle, true).await;
}

async fn check_secondary_grant(role: NativeReplicaRole, missed_activation: bool) {
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let mut current = binding();
    let store = current
        .create_new(&path, StoreSettings::default())
        .await
        .unwrap();
    let mut saved = persisted(1);
    saved.body.service.persisted = false;
    saved.body.service.target = 3;
    saved.body.service.minimum = 2;
    saved.body.unit.target = 3;
    saved.body.unit.minimum = 2;
    saved.body.replica.current_role = role;
    let old_epoch = saved.body.unit.current;
    let mut removal = old_epoch;
    removal.configuration += 1;
    let mut promotion = old_epoch;
    promotion.configuration += 0x1_0000_0001;
    let (survivor_epoch, wrong_epoch) = match role {
        NativeReplicaRole::Idle => {
            saved.body.replica.state = NativeReplicaState::InBuild;
            if missed_activation {
                let mut after_removal = removal;
                after_removal.configuration += 1;
                (after_removal, removal)
            } else {
                (old_epoch, removal)
            }
        }
        NativeReplicaRole::Primary => (promotion, removal),
        _ => (removal, promotion),
    };
    insert(&store, record(saved)).await;
    store.close().await.unwrap();
    let (store, mut model) = restart(&current, &path, 30).await.unwrap();
    current.local = model.local_node().clone();
    let owner = SecondaryRestart {
        survivor_epoch,
        dropped_admission: fubst::serde::Trailing(missed_activation.then_some(removal)),
        primary: peer_source(),
        secondary: NodeInstance {
            id: [7; 16],
            instance: 42,
        },
        replica: 60,
        instance: 61,
    };
    let session = |owner| RestartSession {
        profile: RestartProfile::VolatileSecondary(owner),
        id: 15,
    };
    if missed_activation {
        let mut wrong_loss = removal;
        wrong_loss.data_loss += 1;
        for epoch in [
            None,
            Some(old_epoch),
            Some(wrong_loss),
            Some(survivor_epoch),
        ] {
            let mut foreign = owner.clone();
            foreign.dropped_admission.0 = epoch;
            assert!(model
                .stage_volatile_restart(session(foreign))
                .await
                .is_err());
        }
    }
    model
        .stage_volatile_restart(session(owner.clone()))
        .await
        .unwrap();
    store.close().await.unwrap();
    let mut foreign = owner.clone();
    foreign.survivor_epoch = wrong_epoch;
    assert!(current
        .claim_volatile(&path, session(foreign), Settings::default())
        .await
        .is_err());
    let mut foreign = owner.clone();
    foreign.primary.instance += 1;
    assert!(current
        .claim_volatile(&path, session(foreign), Settings::default())
        .await
        .is_err());
    let (store, mut executor) = current
        .claim_volatile(&path, session(owner.clone()), Settings::default())
        .await
        .unwrap();
    let generation = generation_header(7);
    let mut idle = (*state(&executor).body).clone();
    idle.unit.current = survivor_epoch;
    idle.replica = Replica {
        node: current.local.clone(),
        id: owner.replica,
        instance: owner.instance,
        current_role: NativeReplicaRole::Idle,
        state: NativeReplicaState::InBuild,
        version: idle.service.version.clone(),
        ..Default::default()
    };
    let history = ReplicaDeactivationInfo {
        epoch: idle.unit.current,
        catchup_lsn: 0,
    };
    assert!(!state(&executor).accepts_secondary_rebuild(&idle, &owner.primary, &history));
    {
        let upload = executor
            .initial_discovery(
                &current.local,
                &current.fm.source,
                &generation,
                NodeDescription::default(),
            )
            .unwrap();
        upload
            .accept_node_up_ack(&NodeUpAck::default(), &generation)
            .unwrap();
        let mut reply = upload.take_report(65536).unwrap().unwrap();
        reply.replicas = std::mem::take(&mut reply.dropped);
        upload
            .submit_reply(reply, generation.clone())
            .unwrap()
            .wait(WAIT)
            .await
            .unwrap();
        let effect = upload.pending_effect().unwrap();
        assert!(matches!(effect.effect, Effect::DeleteReplicaReply(_)));
        upload.effect_written(effect.operation).unwrap();
    }
    let closed = state(&executor);
    assert!(closed.local_deleted && !closed.fm_primary && closed.peer_creation.is_none());
    for case in 0..5 {
        let mut bad = idle.clone();
        let mut source = owner.primary.clone();
        let mut deactivation = history.clone();
        match case {
            0 => source = owner.secondary.clone(),
            1 => bad.replica.instance += 1,
            2 => bad.unit.current.configuration += 1,
            3 => bad.unit.current.data_loss += 1,
            _ => {
                bad.unit.current = wrong_epoch;
                deactivation.epoch = wrong_epoch;
            }
        }
        let command = Command::CreateReplica {
            body: Box::new(CreateReplica::new(bad, deactivation)),
            source,
            generation: generation.clone(),
        };
        assert!(executor.submit(command).unwrap().wait(WAIT).await.is_err());
        assert_eq!(state(&executor), closed);
    }
    run(&executor, peer_create(CreateReplica::new(idle, history))).await;
    assert_eq!(state(&executor).phase, Phase::Opening);
    assert!(state(&executor).recovered_secondary.is_none());
    finish(&store, &executor).await;
}

#[tokio::test]
async fn deleted_secondary_must_finish_empty_upload_before_accepting_peer_creation() {
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let mut current = binding();
    let store = current
        .create_new(&path, StoreSettings::default())
        .await
        .unwrap();
    let mut saved = persisted(1);
    saved.body.service.persisted = false;
    saved.body.service.target = 3;
    saved.body.service.minimum = 2;
    saved.body.unit.target = 3;
    saved.body.unit.minimum = 2;
    saved.body.replica.up = false;
    saved.body.replica.state = NativeReplicaState::Dropped;
    saved.phase = Phase::Closed as i64;
    saved.deleted = true;
    saved.cleanup_pending = true;
    let mut survivor_epoch = saved.body.unit.current;
    survivor_epoch.configuration += 1;
    insert(&store, record(saved)).await;
    store.close().await.unwrap();
    let (store, mut model) = restart(&current, &path, 30).await.unwrap();
    current.local = model.local_node().clone();
    let session = RestartSession {
        profile: RestartProfile::VolatileSecondary(SecondaryRestart {
            survivor_epoch,
            dropped_admission: fubst::serde::Trailing(None),
            primary: peer_source(),
            secondary: NodeInstance {
                id: [7; 16],
                instance: 42,
            },
            replica: 60,
            instance: 61,
        }),
        id: 16,
    };
    model.stage_volatile_restart(session.clone()).await.unwrap();
    store.close().await.unwrap();
    let (store, mut executor) = current
        .claim_volatile(&path, session, Settings::default())
        .await
        .unwrap();
    let mut idle = (*state(&executor).body).clone();
    idle.unit.current.configuration += 1;
    idle.replica = Replica {
        node: current.local.clone(),
        id: 60,
        instance: 61,
        current_role: NativeReplicaRole::Idle,
        state: NativeReplicaState::InBuild,
        version: idle.service.version.clone(),
        ..Default::default()
    };
    let history = ReplicaDeactivationInfo {
        epoch: idle.unit.current,
        catchup_lsn: 0,
    };
    let create = || peer_create(CreateReplica::new(idle.clone(), history.clone()));
    assert!(executor.submit(create()).is_err());
    let generation = generation_header(7);
    {
        let upload = executor
            .initial_discovery(
                &current.local,
                &current.fm.source,
                &generation,
                NodeDescription::default(),
            )
            .unwrap();
        assert!(upload.registration().unwrap().any_replica_found);
        upload
            .accept_node_up_ack(&NodeUpAck::default(), &generation)
            .unwrap();
        let report = upload.take_report(65536).unwrap().unwrap();
        assert!(report.last && report.dropped.0.is_empty() && report.replicas.0.is_empty());
        upload
            .submit_reply(report, generation)
            .unwrap()
            .wait(WAIT)
            .await
            .unwrap();
        assert!(upload.pending_effect().is_none());
    }
    run(&executor, create()).await;
    assert_eq!(state(&executor).phase, Phase::Opening);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn singleton_handoff_rejects_persisted_and_configured_volatile_records() {
    for persisted_service in [true, false] {
        let dir = private_directory();
        let path = dir.0.join("ra.sqlite");
        let current = binding();
        let store = current
            .create_new(&path, StoreSettings::default())
            .await
            .unwrap();
        let mut saved = persisted(1);
        if !persisted_service {
            saved.body.service.persisted = false;
            saved.body.service.target = 3;
            saved.body.unit.target = 3;
        }
        insert(&store, record(saved)).await;
        store.close().await.unwrap();
        let (store, mut model) = restart(&current, &path, 30).await.unwrap();
        let session = RestartSession {
            profile: RestartProfile::VolatileSingleton,
            id: 15,
        };
        assert!(model.stage_volatile_restart(session).await.is_err());
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn refence_checks_exact_grant_and_only_accepts_deletion_after_inventory() {
    use RestartProgress::*;
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let mut current = binding();
    let store = current
        .create_new(&path, StoreSettings::default())
        .await
        .unwrap();
    let executor =
        Executor::new(Arc::new(store.clone()), admission(), Settings::default()).unwrap();
    make_ready(&executor, &body(1)).await;
    finish(&store, &executor).await;
    let (store, mut model) = restart(&current, &path, 30).await.unwrap();
    current.local = model.local_node().clone();
    model.stage_stateless_restart(15).await.unwrap();
    store.close().await.unwrap();
    assert!(current
        .retire_stateless_handoff(&path, 16, &mut model, BeforeNodeUp)
        .await
        .is_err());
    assert!(current
        .retire_stateless_handoff(&path, 15, &mut model, AwaitingInventory)
        .await
        .is_err());
    assert!(!current
        .retire_stateless_handoff(&path, 15, &mut model, BeforeNodeUp)
        .await
        .unwrap());
    assert!(current
        .claim_stateless(&path, 15, Settings::default())
        .await
        .is_err());

    let (store, mut model) = restart(&current, &path, 1).await.unwrap();
    assert_eq!(model.local_node().instance, 31);
    current.local = model.local_node().clone();
    model.stage_stateless_restart(17).await.unwrap();
    store.close().await.unwrap();
    let (store, mut executor) = current
        .claim_stateless(&path, 17, Settings::default())
        .await
        .unwrap();
    let generation = generation_header(7);
    {
        let upload = executor
            .initial_discovery(
                &current.local,
                &current.fm.source,
                &generation,
                NodeDescription::default(),
            )
            .unwrap();
        upload
            .accept_node_up_ack(&NodeUpAck::default(), &generation)
            .unwrap();
        let mut report = upload.take_report(65536).unwrap().unwrap();
        report.replicas = std::mem::take(&mut report.dropped);
        upload
            .submit_reply(report, generation)
            .unwrap()
            .wait(WAIT)
            .await
            .unwrap();
        assert!(matches!(
            upload.pending_effect().unwrap().effect,
            Effect::RemoveReply(_)
        ));
    }
    finish(&store, &executor).await;
    assert!(current
        .retire_stateless_handoff(&path, 17, &mut model, AwaitingInventory)
        .await
        .is_err());
    assert!(current
        .retire_stateless_handoff(&path, 15, &mut model, AwaitingRemoval)
        .await
        .is_err());
    assert!(current
        .retire_stateless_handoff(&path, 17, &mut model, AwaitingRemoval)
        .await
        .unwrap());
    let (store, model) = restart(&current, &path, 1).await.unwrap();
    assert!(model.stateless_tombstone().unwrap().unwrap().1);
    store.close().await.unwrap();
}

#[tokio::test]
async fn empty_inventory_reserves_each_incarnation_and_fences_stale_sessions() {
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let mut current = binding();
    assert!(restart(&current, &path, 1).await.is_err());
    assert!(!path.exists());
    let mut store = current
        .create_new(&path, StoreSettings::default())
        .await
        .unwrap();
    assert!(matches!(
        restart(&current, &path, 100).await,
        Err(Failure::Store(error)) if error.kind == ErrorKind::Busy
    ));
    assert!(matches!(
        load(&mut store, 21).await,
        Err(Failure::Admission(_))
    ));
    store.close().await.unwrap();
    assert!(current
        .create_new(&path, StoreSettings::default())
        .await
        .is_err());

    for case in 0..7 {
        let mut foreign = current.clone();
        match case {
            0 => foreign.deployment = "replacement".into(),
            1 => foreign.local.id = [9; 16],
            2 => foreign.local.instance += 1,
            3 => foreign.fm.source.instance += 1,
            4 => {
                foreign.fm.source.id = [9; 16];
                foreign.fm.generation.owner = foreign.fm.source.id;
            }
            5 => foreign.fm.generation.owner = [9; 16],
            _ => foreign.fm.generation.generation -= 1,
        }
        assert!(restart(&foreign, &path, 100).await.is_err(), "case {case}");
    }
    current.fm.generation.generation += 1;
    let (store, mut model) = restart(&current, &path, 10).await.unwrap();
    assert_eq!(model.local_node().instance, 21);
    assert!(!model.registration().any_replica_found);
    assert!(model
        .node_up_ack(
            &current.fm.source,
            &generation_header(7),
            &NodeUpAck::default(),
            0
        )
        .is_err());
    model
        .node_up_ack(
            &current.fm.source,
            &generation_header(8),
            &NodeUpAck::default(),
            0,
        )
        .unwrap();
    drop(model);
    store.close().await.unwrap();
    assert!(matches!(
        restart(&binding(), &path, 200).await,
        Err(Failure::Admission(_))
    ));
    for (ticks, expected) in [(100, 100), (100, 101), (1, 102), (u64::MAX, u64::MAX)] {
        let (store, model) = restart(&current, &path, ticks).await.unwrap();
        assert_eq!(model.local_node().instance, expected);
        drop(model);
        store.close().await.unwrap();
    }
    assert!(matches!(
        restart(&current, &path, 1).await,
        Err(Failure::Capacity)
    ));
}

#[tokio::test]
async fn failed_reservation_withholds_even_an_empty_registration() {
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let current = binding();
    let store = current
        .create_new(&path, StoreSettings::default())
        .await
        .unwrap();
    let size = saved_node(&store).await.value.len();
    store.close().await.unwrap();
    let result = current
        .open_existing(
            &path,
            StoreSettings {
                max_value_bytes: size,
                ..StoreSettings::default()
            },
            638_000_000_000_000_000,
            NodeDescription::default(),
            Settings::default(),
        )
        .await;
    assert!(matches!(result, Err(Failure::Store(error)) if error.kind == ErrorKind::InvalidInput));
    let (store, model) = restart(&current, &path, 1).await.unwrap();
    assert_eq!(model.local_node().instance, 21);
    drop(model);
    store.close().await.unwrap();
}

#[tokio::test]
async fn invalid_or_missing_node_record_never_bootstraps_on_reopen() {
    let dir = private_directory();
    let current = binding();
    for case in 0..4 {
        let path = dir.0.join(format!("{case}.sqlite"));
        let store = current
            .create_new(&path, StoreSettings::default())
            .await
            .unwrap();
        let mut row = saved_node(&store).await;
        match case {
            0 => {
                store
                    .submit(Request::Delete(row.key))
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
            }
            1 => {
                row.key.id = "another".into();
                insert(&store, row).await;
            }
            2 => {
                row.value.pop();
                store
                    .submit(Request::Update(row))
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
            }
            _ => {
                let mut future = persisted(1);
                future.body.replica.node.instance = 21;
                insert(&store, record(future)).await;
            }
        }
        store.close().await.unwrap();
        assert!(
            matches!(
                restart(&current, &path, 500).await,
                Err(Failure::Admission(_))
            ),
            "case {case}"
        );
    }
}

#[tokio::test]
async fn validate_before_reservation_but_never_reuse_an_instance_after_failed_fixup() {
    let dir = private_directory();
    let path = dir.0.join("ra.sqlite");
    let current = binding();
    let store = current
        .create_new(&path, StoreSettings::default())
        .await
        .unwrap();
    let mut old = persisted(1);
    old.body.replica.service_endpoint.clear();
    old.body.replica.replication_endpoint.clear();
    old.body.replica.first_lsn = -1;
    old.body.replica.last_lsn = -1;
    old.open_token = 0;
    let row = record(old);
    let size = row.value.len();
    insert(&store, row).await;
    store.close().await.unwrap();

    let ticks = 638_000_000_000_000_000;
    let before = current
        .open_existing(
            &path,
            StoreSettings::default(),
            ticks + 100,
            NodeDescription::default(),
            Settings {
                max_command_bytes: size - 1,
                ..Settings::default()
            },
        )
        .await;
    assert!(matches!(before, Err(Failure::Capacity)));
    // The larger node instance expands the encoded FT past the store limit,
    // but the smaller reservation fits and commits before that update.
    let after = current
        .open_existing(
            &path,
            StoreSettings {
                max_value_bytes: size,
                ..StoreSettings::default()
            },
            ticks,
            NodeDescription::default(),
            Settings::default(),
        )
        .await;
    assert!(
        matches!(after, Err(Failure::Store(ref error)) if error.kind == ErrorKind::InvalidInput),
        "unexpected fixup result: {:?}",
        after.err()
    );
    let (store, mut model) = restart(&current, &path, 1).await.unwrap();
    assert_eq!(model.local_node().instance, ticks + 1);
    assert!(start(&mut model, false).is_empty());
    let report = model.take_report(0).unwrap().unwrap();
    let replica = &report.replicas.0[0].replicas.0[0].description;
    assert_eq!(&replica.node, model.local_node());
    assert!(!replica.up);
    assert_eq!(rows(&store).await[0].body.replica.node, replica.node);
    drop(model);
    store.close().await.unwrap();
}
