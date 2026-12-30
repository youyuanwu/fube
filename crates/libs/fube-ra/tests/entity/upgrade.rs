use super::*;
use fubst::serde::ObjectArray;
use UpgradeProgress::*;

fn application(instance: u64) -> Upgrade {
    let spec = ApplicationUpgradeSpecification {
        instance,
        packages: ObjectArray(vec![ServicePackageUpgradeSpecification {
            package_name: String::new(),
            rollout: Rollout { major: 2, minor: 3 },
            code_package_info_included: false,
            code_package_names: fubst::serde::CountedStrings(vec![]),
        }]),
        ..Default::default()
    };
    Upgrade::Application(Box::new(UpgradeDescription {
        specification: spec,
    }))
}
fn fabric(instance: u64) -> Upgrade {
    Upgrade::Fabric(FabricUpgradeSpecification {
        instance,
        version: FabricVersion::native_default(),
        upgrade_type: NativeUpgradeType::Rolling,
        monitored: true,
        manual: false,
    })
}
fn begin(executor: &Executor, upgrade: Upgrade, cancel: bool) -> UpgradeProgress {
    executor
        .process_upgrade(
            &admission().fm_source,
            &generation_header(7),
            upgrade,
            cancel,
            &FabricVersionInstance::native_default(),
        )
        .unwrap()
}
fn hosting(progress: UpgradeProgress, expected: HostingStep) -> HostingUpgrade {
    let Hosting(work) = progress else {
        panic!("missing {expected:?}")
    };
    assert_eq!(work.step(), expected);
    work
}
async fn drain(executor: &Executor) {
    tokio::time::timeout(WAIT, async {
        while executor.statistics().outstanding != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn application_cancel_replay_and_version_floor_for_later_creates() {
    let (store, executor, _) = setup(WAIT).await;
    make_ready(&executor, &body(1)).await;
    let download = hosting(
        begin(&executor, application(2), false),
        HostingStep::Download,
    );
    assert!(matches!(begin(&executor, application(2), false), Ignored));
    assert!(matches!(
        begin(&executor, application(2), true),
        ApplicationReply { cancel: true, .. }
    ));
    assert!(!download.is_cancelled());
    assert!(matches!(
        begin(&executor, application(3), true),
        ApplicationReply { cancel: true, .. }
    ));
    assert!(download.is_cancelled());
    assert!(matches!(
        executor
            .complete_hosting_upgrade(&download, HostingResult::Downloaded)
            .unwrap(),
        Ignored
    ));
    assert!(matches!(begin(&executor, application(2), false), Ignored));
    assert!(matches!(
        begin(&executor, application(3), false),
        Hosting(_)
    ));
    assert_eq!(run(&executor, add(body(2))).await, Disposition::Applied);
    let Effect::Open { body: opened, .. } = effects(&executor).remove(0) else {
        panic!("missing Open")
    };
    assert_eq!(opened.replica.version, opened.service.version);
    assert_eq!(opened.service.version.instance, 3);
    assert_eq!(opened.service.version.version.value.minor, 3);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn application_upgrade_waits_for_local_close_down_ack_and_hosting_apply() {
    let (store, executor, _) = setup(WAIT).await;
    make_ready(&executor, &primary_body()).await;
    let key = application(5).key();
    let download = hosting(
        begin(&executor, application(5), false),
        HostingStep::Download,
    );
    let analyze = hosting(
        executor
            .complete_hosting_upgrade(&download, HostingResult::Downloaded)
            .unwrap(),
        HostingStep::AnalyzeApplication,
    );
    assert!(matches!(
        executor
            .complete_hosting_upgrade(
                &analyze,
                HostingResult::Analyzed {
                    affected_runtimes: vec![registration().runtime],
                }
            )
            .unwrap(),
        Waiting
    ));
    drain(&executor).await;
    assert_eq!(state(&executor).body.replica.version.instance, 5);
    assert_eq!(state(&executor).body.service.version.instance, 5);
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::Close { flags, .. }] if *flags == NativeProxyFlags::NONE)
    );
    assert!(matches!(executor.poll_upgrade(&key).unwrap(), Waiting));
    assert!(matches!(begin(&executor, application(6), true), Ignored));
    close_done(&executor, 0).await;
    effects(&executor);
    assert_eq!(state(&executor).fm_stage, FmStage::ReplicaDown);
    assert!(matches!(executor.poll_upgrade(&key).unwrap(), Waiting));
    run(&executor, Command::RetryReport(primary_body().unit.id)).await;
    let Effect::ReplicaUp(report) = effects(&executor).remove(0) else {
        panic!("missing Down")
    };
    run(&executor, ack(*report, true)).await;
    let apply = hosting(executor.poll_upgrade(&key).unwrap(), HostingStep::Apply);
    assert!(matches!(begin(&executor, application(5), false), Ignored));
    for result in [
        executor
            .complete_hosting_upgrade(&apply, HostingResult::ApplicationApplied)
            .unwrap(),
        begin(&executor, application(5), false),
    ] {
        assert!(
            matches!(result, ApplicationReply {cancel:false, body} if body.instance == 5 && body.replicas == ReplicaUp::default())
        );
    }
    finish(&store, &executor).await;
}

#[tokio::test]
async fn failed_version_commit_is_private_and_rollback_waits_for_the_original_job() {
    let (store, executor, hooks) = setup(WAIT).await;
    make_ready(&executor, &body(1)).await;
    let key = application(3).key();
    let download = hosting(
        begin(&executor, application(3), false),
        HostingStep::Download,
    );
    let analyze = hosting(
        executor
            .complete_hosting_upgrade(&download, HostingResult::Downloaded)
            .unwrap(),
        HostingStep::AnalyzeApplication,
    );
    let (entered, release) = hooks.pause(true);
    assert!(matches!(
        executor
            .complete_hosting_upgrade(
                &analyze,
                HostingResult::Analyzed {
                    affected_runtimes: vec![]
                }
            )
            .unwrap(),
        Waiting
    ));
    entered.await.unwrap();
    assert!(matches!(begin(&executor, application(4), false), Waiting));
    assert!(matches!(begin(&executor, application(5), false), Ignored));
    assert_eq!(state(&executor).body.replica.version.instance, 0);
    release.send(()).unwrap();
    drain(&executor).await;
    assert!(matches!(
        executor.poll_upgrade(&key),
        Err(Failure::Store(_))
    ));
    assert_eq!(state(&executor).body.replica.version.instance, 0);
    assert!(matches!(executor.poll_upgrade(&key).unwrap(), Waiting));
    drain(&executor).await;
    let newer = hosting(executor.poll_upgrade(&key).unwrap(), HostingStep::Download);
    assert_eq!(newer.request(), &application(4));
    assert_eq!(state(&executor).body.replica.version.instance, 3);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn fabric_restart_fences_creation_and_requires_the_installed_version() {
    let (store, executor, _) = setup(WAIT).await;
    make_ready(&executor, &body(1)).await;
    let download = hosting(begin(&executor, fabric(2), false), HostingStep::Download);
    let validate = hosting(
        executor
            .complete_hosting_upgrade(&download, HostingResult::Downloaded)
            .unwrap(),
        HostingStep::ValidateFabric,
    );
    assert!(matches!(
        executor
            .complete_hosting_upgrade(
                &validate,
                HostingResult::Validated {
                    restart_replicas: true
                }
            )
            .unwrap(),
        Waiting
    ));
    drain(&executor).await;
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::Close { .. }]
    ));
    assert_eq!(
        run(&executor, add(body(2))).await,
        Disposition::IgnoredNotReady
    );
    assert!(matches!(begin(&executor, fabric(3), false), Ignored));
    assert!(matches!(begin(&executor, fabric(3), true), Ignored));
    close_done(&executor, 0).await;
    effects(&executor);
    let apply = hosting(
        executor.poll_upgrade(&UpgradeKey::Fabric).unwrap(),
        HostingStep::Apply,
    );
    assert!(executor
        .complete_hosting_upgrade(
            &apply,
            HostingResult::FabricApplied(FabricVersionInstance::default())
        )
        .is_err());
    let target = FabricVersionInstance {
        version: FabricVersion::native_default(),
        instance: 2,
    };
    assert!(
        matches!(executor.complete_hosting_upgrade(&apply, HostingResult::FabricApplied(target.clone())).unwrap(),
        FabricReply {cancel:false,body} if body.version == target)
    );
    assert_eq!(run(&executor, add(body(2))).await, Disposition::Applied);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn node_up_fabric_upgrade_retries_then_registers_instead_of_replying() {
    let store = Store::new(MemoryBackend::new(), StoreSettings::default())
        .await
        .unwrap();
    let clock = TestClock::new();
    let mut initial = admission();
    initial.owner_ready = false;
    let executor = Executor::new_with_clock(
        Arc::new(store.clone()),
        initial,
        Settings::default(),
        clock.clone(),
    )
    .unwrap();
    let target = FabricVersionInstance {
        version: FabricVersion::native_default(),
        instance: 3,
    };
    let ack = NodeUpAck::fresh_activated(target.clone(), 1).unwrap();
    assert!(matches!(begin(&executor, fabric(3), false), Ignored));
    let download = hosting(
        executor
            .node_up_fabric_upgrade(
                &admission().fm_source,
                &generation_header(7),
                &ack,
                &FabricVersionInstance::native_default(),
            )
            .unwrap(),
        HostingStep::Download,
    );
    assert!(matches!(
        executor
            .complete_hosting_upgrade(&download, HostingResult::Failed)
            .unwrap(),
        Waiting
    ));
    clock.set(CLOCK_ORIGIN + 599_999_999);
    assert!(matches!(
        executor.poll_upgrade(&UpgradeKey::Fabric).unwrap(),
        Waiting
    ));
    clock.set(CLOCK_ORIGIN + 600_000_000);
    let retry = hosting(
        executor.poll_upgrade(&UpgradeKey::Fabric).unwrap(),
        HostingStep::Download,
    );
    assert!(matches!(
        executor
            .complete_hosting_upgrade(&download, HostingResult::Downloaded)
            .unwrap(),
        Ignored
    ));
    let apply = hosting(
        executor
            .complete_hosting_upgrade(&retry, HostingResult::Downloaded)
            .unwrap(),
        HostingStep::Apply,
    );
    assert!(matches!(
        executor
            .complete_hosting_upgrade(&apply, HostingResult::FabricApplied(target))
            .unwrap(),
        RegisterAgain
    ));
    assert_eq!(
        executor.replica_upload_status(),
        ReplicaUploadStatus::AwaitingNodeUpAck
    );
    finish(&store, &executor).await;
}
