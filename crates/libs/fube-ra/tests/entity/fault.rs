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
