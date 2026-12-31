//! OpenSF Test.StateMachine.Close.cpp:315-349,386-395,466-480.
use super::*;

fn fault(executor: &Executor, fault: NativeFaultType) -> ProxyFault {
    let current = state(executor);
    ProxyFault {
        unit: current.body.unit.id.clone(),
        node: current.body.replica.node.clone(),
        replica: current.body.replica.id,
        instance: current.body.replica.instance,
        fault,
        acquisition: current.runtime.as_ref().unwrap().acquisition,
    }
}

fn report(event: &ProxyFault) -> Command {
    Command::ReportFault(Box::new(event.clone()))
}

async fn persisted_primary(timeout: Duration) -> (Store, Executor, Arc<Hooks>) {
    persisted_primary_with_target(timeout, 1).await
}

async fn persisted_primary_with_target(
    timeout: Duration,
    target: i32,
) -> (Store, Executor, Arc<Hooks>) {
    let (store, hooks) = controlled_store(timeout).await;
    let settings = Settings {
        persisted_local_primary: target == 1,
        persisted_pair: target == 2,
        ..Default::default()
    };
    let executor = Executor::new(Arc::new(store.clone()), admission(), settings).unwrap();
    if target == 2 {
        executor.bind_peer(peer_source()).unwrap();
    }
    let mut primary = primary_body();
    primary.service.persisted = true;
    primary.unit.target = target;
    primary.service.target = target;
    primary.unit.minimum = 1;
    let ticket = executor
        .submit(Command::OpenLocalPrimary(Box::new(primary.clone())))
        .unwrap();
    ticket.wait(WAIT).await.unwrap();
    effects(&executor);
    registered(&executor, &primary, ticket.id).await;
    let mut reply = complete(&primary, ticket.id);
    reply.replica.replication_endpoint = "old".into();
    run(&executor, Command::CompleteOpen(Box::new(reply))).await;
    effects(&executor);
    (store, executor, hooks)
}

fn restart_close(executor: &Executor) -> CloseCompletion {
    let [Effect::Close {
        body,
        flags: NativeProxyFlags::NONE,
        ..
    }] = &effects(executor)[..]
    else {
        panic!("expected only an ordinary close");
    };
    assert_eq!(
        body.replica,
        Replica {
            node: admission().local_node,
            id: 40,
            instance: 50,
            ..Default::default()
        }
    );
    CloseCompletion {
        unit: body.unit.clone(),
        replica: body.replica.clone(),
        error: 0,
    }
}

#[tokio::test]
async fn persisted_restart_increment_survives_veto_and_uncertainty_without_early_reopen() {
    for veto in [true, false] {
        let (store, executor, hooks) = persisted_primary(if veto {
            WAIT
        } else {
            Duration::from_millis(50)
        })
        .await;
        let event = fault(&executor, NativeFaultType::Transient);
        let usage = state(&executor).usage;
        assert_eq!(run(&executor, report(&event)).await, Disposition::Applied);
        let close = restart_close(&executor);
        assert_eq!(
            run(&executor, report(&event)).await,
            Disposition::IgnoredPending
        );
        assert_eq!(operations(&hooks), ["Insert", "Update"]);
        let closing = state(&executor);
        assert_eq!(closing.close_mode, Some(CloseMode::Restart));
        let done = || Command::CompleteClose(Box::new(close.clone()));
        let (entered, release) = hooks.pause(veto);
        let ticket = executor.submit(done()).unwrap();
        tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
        if !veto {
            assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
            assert!(executor.snapshot([1; 16]).fenced);
        }
        assert_eq!(state(&executor), closing);
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        if veto {
            assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
            assert_eq!(state(&executor), closing);
            assert!(effects(&executor).is_empty());
            run(&executor, done()).await;
        } else {
            ticket.resolve(WAIT).await.unwrap();
        }
        assert!(matches!(&effects(&executor)[..], [
            Effect::ReleaseRegistration(_),
            Effect::StatefulClosePending { body: old, mode: CloseMode::Restart },
            Effect::Open { body: next, usage: retained, .. }
        ] if !old.replica.up && old.replica.instance == 50
            && old.replica.state == NativeReplicaState::StandBy
            && next.replica.up && next.replica.instance == 51 && *retained == usage));
        assert_eq!(run(&executor, done()).await, Disposition::IgnoredStale);
        assert_eq!(
            run(&executor, report(&event)).await,
            Disposition::IgnoredStale
        );
        assert!(effects(&executor).is_empty());
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn persisted_restart_close_error_never_authorizes_reopen() {
    for crash in [true, false] {
        let (store, executor, _) = persisted_primary(WAIT).await;
        executor
            .config()
            .set(RetryState::Closing, Threshold::Drop, 2);
        let event = fault(&executor, NativeFaultType::Transient);
        run(&executor, report(&event)).await;
        let mut close = restart_close(&executor);
        close.error = if crash { APPLICATION_HOST_CRASH } else { -1 };
        run(&executor, Command::CompleteClose(Box::new(close.clone()))).await;
        let retry = || Command::RetryClose(event.unit.clone());
        run(&executor, retry()).await;
        if crash {
            assert!(effects(&executor).is_empty());
            close.error = 0;
            assert_eq!(
                run(&executor, Command::CompleteClose(Box::new(close))).await,
                Disposition::IgnoredStale
            );
            let host = state(&executor).runtime.as_ref().unwrap().host.clone();
            run(
                &executor,
                Command::HostDown(Box::new(HostDown {
                    unit: event.unit,
                    host,
                })),
            )
            .await;
            assert!(state(&executor).down_standby());
            assert!(!effects(&executor)
                .iter()
                .any(|e| matches!(e, Effect::Open { .. } | Effect::RuntimeOpen { .. })));
        } else {
            restart_close(&executor);
            run(&executor, Command::CompleteClose(Box::new(close))).await;
            assert_eq!(state(&executor).close_mode, Some(CloseMode::ForceAbort));
            run(&executor, retry()).await;
            assert!(matches!(
                &effects(&executor)[..],
                [Effect::Close {
                    flags: NativeProxyFlags::ABORT,
                    ..
                }]
            ));
        }
        assert_eq!(state(&executor).body.replica.instance, event.instance);
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn persisted_reopen_requires_exact_action_flags_and_instance_before_standby_up() {
    let (store, executor, _) = persisted_primary(WAIT).await;
    let event = fault(&executor, NativeFaultType::Transient);
    run(&executor, report(&event)).await;
    let close = restart_close(&executor);
    run(&executor, Command::CompleteClose(Box::new(close))).await;
    effects(&executor);
    let opening = state(&executor);
    let lookup = *opening.registration_lookups.keys().next().unwrap();
    run(
        &executor,
        Command::Registered(Box::new(RegistrationCompletion {
            unit: opening.body.unit.id.clone(),
            token: opening.open_token,
            lookup,
            error: HOSTING_SERVICE_TYPE_DISABLED,
            ..Default::default()
        })),
    )
    .await;
    assert_eq!(state(&executor).phase, Phase::Opening);
    run(&executor, Command::RetryOpen(opening.body.unit.id.clone())).await;
    assert!(
        matches!(&effects(&executor)[..], [Effect::Open { usage, .. }] if *usage == opening.usage)
    );
    registered(&executor, &opening.body, opening.open_token).await;
    start_lfum(&executor, 8);
    let inventory = wait_lfum(&executor).await;
    assert_eq!(
        executor.take_lfum_inventory().unwrap(),
        Some(inventory.clone())
    );
    let old = &inventory.units.0[0].replicas.0[0].description;
    assert_eq!(
        (old.instance, old.up, old.state),
        (50, false, NativeReplicaState::StandBy)
    );
    let mut reply = complete(&opening.body, opening.open_token);
    reply.replica.service_endpoint.clear();
    reply.replica.replication_endpoint = "new".into();
    let mut stale = reply.clone();
    stale.replica.instance -= 1;
    for command in [
        Command::CompleteOpen(Box::new(reply.clone())),
        Command::CompleteReopen(Box::new(stale)),
    ] {
        assert_eq!(run(&executor, command).await, Disposition::IgnoredStale);
    }
    executor
        .config()
        .set(RetryState::Reopening, Threshold::Drop, 2);
    let mut failed = reply.clone();
    failed.error = -1;
    run(&executor, Command::CompleteReopen(Box::new(failed))).await;
    run(&executor, Command::RetryOpen(reply.unit.id.clone())).await;
    assert!(
        matches!(&effects(&executor)[..], [Effect::RuntimeOpen { flags: NativeProxyFlags::ABORT, body, .. }] if body.replica.instance == 51)
    );
    assert_eq!(
        run(&executor, Command::CompleteReopen(Box::new(reply.clone()))).await,
        Disposition::IgnoredStale
    );
    reply.flags = NativeProxyFlags::ABORT;
    let reopen = || Command::CompleteReopen(Box::new(reply.clone()));
    assert_eq!(run(&executor, reopen()).await, Disposition::Applied);
    assert_eq!(run(&executor, reopen()).await, Disposition::IgnoredStale);
    let standby = state(&executor);
    assert_eq!(standby.body.replica, reply.replica);
    assert_eq!(standby.usage, opening.usage);
    assert_eq!(
        run(&executor, report(&event)).await,
        Disposition::IgnoredStale
    );
    start_lfum(&executor, 9);
    let up = wait_lfum(&executor).await;
    assert!(!up.units.0[0].report_from_primary);
    assert_eq!(up.units.0[0].replicas.0[0].description, reply.replica);
    finish(&store, &executor).await;
}

async fn promotion_fixture(timeout: Duration) -> (Store, Executor, Arc<Hooks>, Configuration) {
    promotion_with_target(timeout, 1).await
}

pub(super) async fn promotion_with_target(
    timeout: Duration,
    target: i32,
) -> (Store, Executor, Arc<Hooks>, Configuration) {
    let (store, executor, hooks) = persisted_primary_with_target(timeout, target).await;
    let original = fault(&executor, NativeFaultType::Transient);
    run(&executor, report(&original)).await;
    let close = restart_close(&executor);
    run(&executor, Command::CompleteClose(Box::new(close))).await;
    effects(&executor);
    let opening = state(&executor);
    registered(&executor, &opening.body, opening.open_token).await;
    let mut reply = complete(&opening.body, opening.open_token);
    reply.replica.service_endpoint.clear();
    reply.replica.replication_endpoint = "reopened".into();
    run(&executor, Command::CompleteReopen(Box::new(reply))).await;
    effects(&executor);
    let standby = state(&executor);
    let mut intent = Configuration {
        unit: standby.body.unit.clone(),
        service: standby.body.service.clone(),
        ..Default::default()
    };
    intent.unit.previous = intent.unit.current;
    intent.unit.current.configuration += 0x1_0000_0001;
    let mut member = standby.body.replica.clone();
    member.state = NativeReplicaState::InBuild;
    member.previous_role = NativeReplicaRole::Primary;
    // FM fields are not evidence of local progress or a live endpoint.
    member.last_lsn = 1000;
    member.service_endpoint = "not-from-rap".into();
    intent.replicas.0.push(member);
    (store, executor, hooks, intent)
}

#[tokio::test]
async fn persisted_promotion_commits_each_action_and_replays_only_the_exact_result() {
    let (store, executor, hooks, intent) = promotion_fixture(Duration::from_millis(75)).await;
    let standby = state(&executor);
    let mut changed = intent.clone();
    changed.replicas.0[0].instance -= 1;
    assert_eq!(
        run(&executor, reconfigure(changed.clone())).await,
        Disposition::IgnoredStale
    );
    assert_eq!(
        run(&executor, reconfigure_at(intent.clone(), 6)).await,
        Disposition::IgnoredStale
    );
    assert!(executor
        .submit(reconfigure_at(intent.clone(), 8))
        .unwrap()
        .wait(WAIT)
        .await
        .is_err());
    assert_eq!(state(&executor), standby);
    assert!(effects(&executor).is_empty());

    let mut actions = vec![];
    for step in 0..4 {
        let before = state(&executor);
        let command = match step {
            0 => reconfigure(intent.clone()),
            1 => {
                let [Effect::QueryReplicaStatus { body, .. }] = &actions[..] else {
                    panic!("missing status query")
                };
                assert_eq!(body.replica.last_lsn, -1);
                assert!(body.replica.service_endpoint.is_empty());
                let mut status = ConfigurationCompletion {
                    unit: body.unit.clone(),
                    local: body.replica.clone(),
                    replicas: Default::default(),
                    flags: NativeProxyFlags::NONE,
                    error: 0,
                };
                status.local.first_lsn = 1;
                status.local.last_lsn = 42;
                assert_eq!(
                    run(&executor, Command::CompleteStatus(Box::new(status.clone()))).await,
                    Disposition::IgnoredStale
                );
                Command::CompleteStandbyStatus(Box::new(status))
            }
            _ => {
                let mut reply = configured(&actions);
                assert_eq!(reply.local.last_lsn, 42);
                assert_eq!(
                    reply.flags,
                    if step == 2 {
                        NativeProxyFlags::CATCH_UP
                    } else {
                        NativeProxyFlags::END_RECONFIGURATION
                    }
                );
                let mut stale = reply.clone();
                stale.replicas.0[0].instance -= 1;
                assert_eq!(
                    run(&executor, Command::CompleteConfiguration(Box::new(stale))).await,
                    Disposition::IgnoredStale
                );
                assert!(effects(&executor).is_empty());
                reply.local.service_endpoint = "promoted".into();
                Command::CompleteConfiguration(Box::new(reply))
            }
        };
        let (entered, release) = hooks.pause(false);
        let ticket = executor.submit(command).unwrap();
        tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
        if step == 3 {
            assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
            assert!(executor.snapshot([1; 16]).fenced);
        }
        assert_eq!(state(&executor), before);
        assert!(effects(&executor).is_empty());
        release.send(()).unwrap();
        ticket.resolve(WAIT).await.unwrap();
        actions = effects(&executor);
        assert_eq!(actions.len(), 1);
        let writes = operations(&hooks);
        run(&executor, reconfigure(intent.clone())).await;
        assert_eq!(effects(&executor), actions);
        assert_eq!(operations(&hooks), writes);
    }
    let [Effect::DoReconfigurationReply(reply)] = &actions[..] else {
        panic!("missing promotion reply")
    };
    assert_eq!(reply.unit.previous, Epoch::default());
    assert_eq!(reply.replicas.0[0].service_endpoint, "promoted");
    assert_eq!(reply.replicas.0[0].last_lsn, 42);
    assert_eq!(reply.replicas.0[0].previous_role, NativeReplicaRole::None);
    assert_eq!(
        run(&executor, reconfigure(changed)).await,
        Disposition::IgnoredStale
    );
    assert!(effects(&executor).is_empty());
    let next = fault(&executor, NativeFaultType::Transient);
    run(&executor, report(&next)).await;
    assert!(matches!(
        &effects(&executor)[..],
        [Effect::Close {
            flags: NativeProxyFlags::NONE,
            ..
        }]
    ));
    assert!(state(&executor).reconfiguration.is_none());
    assert_eq!(
        run(&executor, reconfigure(intent)).await,
        Disposition::IgnoredStale
    );
    assert!(effects(&executor).is_empty());
    finish(&store, &executor).await;
}

#[tokio::test]
async fn persisted_promotion_role_failure_restarts_without_dropping_or_replaying_old_intent() {
    let (store, executor, hooks, intent) = promotion_fixture(WAIT).await;
    run(&executor, reconfigure(intent.clone())).await;
    effects(&executor);
    let body = state(&executor).body.clone();
    let mut status = ConfigurationCompletion {
        unit: body.unit.clone(),
        local: body.replica.clone(),
        replicas: Default::default(),
        flags: NativeProxyFlags::NONE,
        error: 0,
    };
    status.local.first_lsn = 1;
    status.local.last_lsn = 42;
    run(&executor, Command::CompleteStandbyStatus(Box::new(status))).await;
    let mut reply = configured(&effects(&executor));
    let mut notification = (*state(&executor).body).clone();
    notification.replica.service_endpoint = "candidate".into();
    run(&executor, Command::ProxyEndpoint(Box::new(notification))).await;
    assert!(matches!(
        &effects(&executor)[..],
        [Effect::AcknowledgeEndpoint { .. }]
    ));
    assert!(state(&executor).body.replica.service_endpoint.is_empty());
    executor
        .config()
        .set(RetryState::ChangeRole, Threshold::Restart, 1);
    reply.error = -1;
    let writes = operations(&hooks);
    run(
        &executor,
        Command::CompleteRole {
            body: Box::new(reply.clone()),
            cancel: false,
            interface: NativeInterfaceName::Replicator,
        },
    )
    .await;
    assert_eq!(state(&executor).close_mode, Some(CloseMode::Restart));
    assert_eq!(operations(&hooks), writes);
    assert!(matches!(
        &effects(&executor)[..],
        [Effect::Close {
            flags: NativeProxyFlags::NONE,
            ..
        }]
    ));
    reply.error = 0;
    run(&executor, Command::CompleteConfiguration(Box::new(reply))).await;
    run(&executor, reconfigure(intent)).await;
    assert!(effects(&executor).is_empty());
    finish(&store, &executor).await;
}

#[tokio::test]
async fn faults_require_the_same_registered_lifetime_and_cannot_supersede_delete() {
    let (store, executor, hooks) = setup(WAIT).await;
    let request = body(1);
    make_ready(&executor, &request).await;
    let original = state(&executor);
    let valid = fault(&executor, NativeFaultType::Permanent);
    let mut old_node = valid.clone();
    old_node.node.instance -= 1;
    for stale in [
        old_node,
        ProxyFault {
            unit: body(9).unit.id,
            ..valid.clone()
        },
        ProxyFault {
            replica: valid.replica + 1,
            ..valid.clone()
        },
        ProxyFault {
            instance: valid.instance - 1,
            ..valid.clone()
        },
        ProxyFault {
            instance: valid.instance + 1,
            ..valid.clone()
        },
        ProxyFault {
            acquisition: valid.acquisition + 1,
            ..valid.clone()
        },
        ProxyFault {
            fault: NativeFaultType::Invalid,
            ..valid.clone()
        },
        ProxyFault {
            fault: NativeFaultType::from(-1),
            ..valid.clone()
        },
    ] {
        assert_eq!(
            run(&executor, report(&stale)).await,
            Disposition::IgnoredStale
        );
    }
    assert_eq!(state(&executor), original);
    assert!(effects(&executor).is_empty());
    assert_eq!(operations(&hooks), ["Insert", "Update"]);
    run(&executor, remove(request, false)).await;
    let closing = state(&executor);
    assert_close(&effects(&executor), NativeProxyFlags::DROP, &closing);
    for kind in [NativeFaultType::Permanent, NativeFaultType::Transient] {
        assert_eq!(
            run(&executor, report(&fault(&executor, kind))).await,
            Disposition::IgnoredPending
        );
    }
    assert_eq!(state(&executor), closing);
    assert!(effects(&executor).is_empty());
    close_done(&executor, 0).await;
    assert!(effects(&executor)
        .iter()
        .any(|e| matches!(e, Effect::RemoveReply(_))));
    assert_eq!(
        run(&executor, report(&valid)).await,
        Disposition::IgnoredStale
    );
    assert!(effects(&executor).is_empty());
    finish(&store, &executor).await;
}

#[tokio::test]
async fn fault_waits_for_commit_retries_the_same_close_and_reports_after_completion() {
    let (store, executor, hooks) = setup(WAIT).await;
    let request = body(1);
    make_ready(&executor, &request).await;
    let event = fault(&executor, NativeFaultType::Permanent);
    let (entered, release) = hooks.pause(true);
    let ticket = executor.submit(report(&event)).unwrap();
    entered.await.unwrap();
    assert_eq!(state(&executor).phase, Phase::Ready);
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    assert!(matches!(ticket.wait(WAIT).await, Err(Failure::Store(_))));
    assert_eq!(state(&executor).phase, Phase::Ready);
    assert!(effects(&executor).is_empty());
    assert_eq!(run(&executor, report(&event)).await, Disposition::Applied);
    let closing = state(&executor);
    assert_eq!(closing.close_mode, Some(CloseMode::Abort));
    assert_close(&effects(&executor), NativeProxyFlags::ABORT, &closing);
    assert_eq!(
        run(&executor, report(&event)).await,
        Disposition::IgnoredPending
    );
    assert!(effects(&executor).is_empty());
    run(&executor, Command::RetryClose(request.unit.id.clone())).await;
    assert_close(&effects(&executor), NativeProxyFlags::ABORT, &closing);
    close_done(&executor, 0).await;
    assert!(effects(&executor)
        .iter()
        .any(|e| matches!(e, Effect::RequestReportRetry)));
    assert_eq!(state(&executor).fm_stage, FmStage::ReplicaDropped);
    run(&executor, Command::RetryReport(request.unit.id)).await;
    assert!(
        matches!(effects(&executor).as_slice(), [Effect::ReplicaUp(body)]
        if body.dropped.0[0].replicas.0[0].description.instance == event.instance)
    );
    finish(&store, &executor).await;
}

#[tokio::test]
async fn volatile_fm_primary_and_peer_faults_follow_their_terminal_report_paths() {
    for peer in [false, true] {
        let (store, executor, _) = setup(WAIT).await;
        if peer {
            make_peer_idle_ready(&executor).await;
        } else {
            make_ready(&executor, &primary_body()).await;
        }
        let kind = if peer {
            NativeFaultType::Permanent
        } else {
            NativeFaultType::Transient
        };
        let event = fault(&executor, kind);
        assert_eq!(run(&executor, report(&event)).await, Disposition::Applied);
        let expected = if peer {
            NativeProxyFlags::ABORT
        } else {
            NativeProxyFlags::DROP
        };
        assert!(
            matches!(effects(&executor).as_slice(), [Effect::Close { flags, .. }] if *flags == expected)
        );
        close_done(&executor, 0).await;
        assert_eq!(state(&executor).fm_stage, FmStage::ReplicaDropped);
        assert!(!state(&executor).local_deleted);
        assert!(effects(&executor)
            .iter()
            .any(|e| matches!(e, Effect::RequestReportRetry)));
        finish(&store, &executor).await;
    }
}
