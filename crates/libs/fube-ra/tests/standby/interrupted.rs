//! Restart both replicas at different durable boundaries of the same round.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Stop {
    AdmissionEnd,
    Catchup,
    BeforeCreate,
    Opening,
    Building,
    BeforeDeactivate,
    BeforeAck,
    Deactivated,
    Activating,
    RecoveryEnd,
}

async fn interrupt(
    p: &mut StandbyDiscovery,
    s: &mut StandbyDiscovery,
    stop: Stop,
    redirected: bool,
) {
    if stop == Stop::AdmissionEnd {
        let request = ready(p, s).await;
        lifecycle::promote(p, &request).unwrap();
        let catchup = lifecycle::advance(p).await;
        p.primary_completion(&lifecycle::completion(&catchup))
            .unwrap();
        let ack = activate(s, &lifecycle::advance(p).await).await;
        p.primary_activate_reply(s.local_node(), &generation_header(7), &ack)
            .unwrap();
        lifecycle::advance(p).await;
        return;
    }
    let stable = admit(p, s).await;
    for (model, replica) in [
        (&mut *p, &stable.replicas.0[0]),
        (&mut *s, &stable.replicas.0[1]),
    ] {
        model.transient_fault(ID, replica).unwrap();
        assert_eq!(model.restart_host_down(ID, replica), Disposition::Applied);
    }
    let a = reopen(p, TIMER).await;
    let b = reopen(s, TIMER).await;
    let first = bind(p, s, &a, &b);
    let (primary, peer, answer) = if redirected {
        let next = redirect::redirect(p, s, &first).await;
        lifecycle::promote(s, &next).unwrap();
        let answer = progress(s, p, 15, 14).await;
        (s, p, answer)
    } else {
        let answer = progress(p, s, 12, 10).await;
        (p, s, answer)
    };
    if stop == Stop::Catchup {
        let catchup = lifecycle::advance(primary).await;
        assert!(matches!(
            catchup,
            Action::UpdateConfiguration(_, NativeProxyFlags::CATCH_UP)
        ));
        return;
    }
    if matches!(
        stop,
        Stop::BeforeCreate
            | Stop::Opening
            | Stop::Building
            | Stop::BeforeDeactivate
            | Stop::BeforeAck
    ) {
        let create = catchup_pair(primary, peer, &answer).await;
        match stop {
            Stop::BeforeCreate => {}
            Stop::Opening => {
                peer.create_replica(primary.local_node(), &generation_header(7), &create)
                    .unwrap();
                assert!(matches!(
                    rebuild::commit_action(peer).await,
                    Peer::ReplicaOpen(..)
                ));
            }
            Stop::Building => {
                assert!(matches!(
                    open_pair(primary, peer, &answer, &create).await,
                    Action::BuildIdle(..)
                ));
            }
            _ => {
                let deactivate = build_pair(primary, peer, &answer, &create).await;
                if stop == Stop::BeforeAck {
                    deactivate_pair(primary, peer, &deactivate).await;
                }
            }
        }
        return;
    }
    let action = rebuild_pair(primary, peer, &answer).await;
    if stop == Stop::Deactivated {
        return;
    }
    if stop == Stop::Activating {
        let Action::Activate(_, activate) = action else {
            panic!("missing activation")
        };
        peer.activate_rebuild(primary.local_node(), &generation_header(7), &activate)
            .unwrap();
        assert!(matches!(
            rebuild::commit_action(peer).await,
            Peer::UpdateConfiguration(_)
        ));
        return;
    }
    activate_pair(primary, peer, action).await;
    let end = lifecycle::advance(primary).await;
    assert!(matches!(
        end,
        Action::UpdateConfiguration(_, NativeProxyFlags::END_RECONFIGURATION)
    ));
}

fn bind_reports(
    primary: &mut StandbyDiscovery,
    peer: &mut StandbyDiscovery,
    p: &FailoverUnitInfo,
    s: &FailoverUnitInfo,
) {
    assert!(primary
        .bind_recovery_peer(ID, s.replicas.0[0].description.clone())
        .is_err());
    for i in 0..9 {
        let mut bad = s.clone();
        match i {
            0 => bad.unit.current.configuration += 1,
            1 => bad.replicas.0[1].description.instance -= 1,
            2 => bad.replicas.0[0].description.instance -= 1,
            3 => bad.replicas.0[0].intermediate_role = Primary,
            4 => bad.replicas.0[1].description.current_role = Idle,
            5 => bad.report_from_primary = true,
            6 => bad.replicas.0[0].description.previous_role = Idle,
            7 => bad.replicas.0[1].description.previous_role = Idle,
            _ => bad.replicas.0[0].description.up = false,
        }
        assert!(primary.bind_interrupted_peer(ID, &bad).is_err());
    }
    let mut bad = p.clone();
    bad.intermediate = if p.intermediate == Epoch::default() {
        p.unit.current
    } else {
        Epoch::default()
    };
    assert!(peer.bind_interrupted_peer(ID, &bad).is_err());
    primary.bind_interrupted_peer(ID, s).unwrap();
    peer.bind_interrupted_peer(ID, p).unwrap();
    assert!(primary.primary_action(ID).is_none() && peer.rebuild_action(ID).is_none());
    assert!(primary.primary_updates().next().is_none() && peer.rebuild_updates().next().is_none());
}

async fn start_recovery(
    primary: &mut StandbyDiscovery,
    peer: &mut StandbyDiscovery,
    stop: Stop,
    now: i64,
) -> DoReconfiguration {
    let (p, p_info) = reopen_report(primary, now).await;
    let (s, s_info) = reopen_report(peer, now).await;
    assert_ne!(p.unit.previous, Epoch::default());
    assert_eq!(p.unit.current, s.unit.current);
    let retain_pc = !matches!(stop, Stop::AdmissionEnd | Stop::RecoveryEnd);
    assert_eq!(
        p_info.intermediate == Epoch::default(),
        stop == Stop::Catchup
    );
    assert_eq!(s.unit.previous == Epoch::default(), !retain_pc);
    assert_eq!(
        s.replica.current_role == Idle,
        matches!(
            stop,
            Stop::Opening
                | Stop::Building
                | Stop::BeforeDeactivate
                | Stop::BeforeAck
                | Stop::Deactivated
        )
    );
    bind_reports(primary, peer, &p_info, &s_info);
    let mut next = lifecycle::intent(&p);
    let mut remote = s.replica.clone();
    remote.previous_role = Secondary;
    remote.current_role = Secondary;
    remote.state = InBuild;
    next.configuration.replicas.0.push(remote);
    if retain_pc {
        next.configuration.unit.previous = p.unit.previous;
        next.configuration.replicas.0[0].previous_role = p.replica.previous_role;
        next.configuration.replicas.0[1].previous_role = s.replica.previous_role;
        if p.replica.previous_role == Secondary {
            let mut wrong = next.clone();
            wrong.configuration.replicas.0[0].previous_role = Primary;
            wrong.configuration.replicas.0[1].previous_role = Secondary;
            assert!(lifecycle::promote(primary, &wrong).is_err());
        }
    }
    let mut wrong = next.clone();
    wrong.configuration.unit.previous = if retain_pc {
        p.unit.current
    } else {
        p.unit.previous
    };
    assert!(lifecycle::promote(primary, &wrong).is_err());
    lifecycle::promote(primary, &next).unwrap();
    next
}

async fn recover(primary: &mut StandbyDiscovery, peer: &mut StandbyDiscovery, stop: Stop) {
    start(primary, true);
    start(peer, true);
    let next = start_recovery(primary, peer, stop, 0).await;
    let redirected = primary.local_node().id != peer_source().id;
    let peer_last = match stop {
        // Older history: a larger tail cannot force a redirect, and a
        // smaller tail need only have reached its own catch-up threshold.
        Stop::BeforeCreate => 10,
        Stop::Opening | Stop::Building | Stop::BeforeDeactivate | Stop::BeforeAck => 25,
        _ => 18,
    };
    let answer = progress(primary, peer, 20, peer_last).await;
    assert_eq!(answer.replica.unit, next.configuration.unit);
    assert_eq!(
        answer.deactivation.catchup_lsn,
        match stop {
            Stop::Catchup
            | Stop::AdmissionEnd
            | Stop::BeforeCreate
            | Stop::Opening
            | Stop::Building
            | Stop::BeforeDeactivate => 9,
            _ if redirected => 15,
            _ => 12,
        }
    );
    if stop == Stop::BeforeAck {
        let Action::ChangeConfiguration(config) = lifecycle::advance(primary).await else {
            panic!("committed Deactivate should make the higher tail eligible")
        };
        let intent = redirect::follow(&next, &config);
        lifecycle::promote(peer, &intent).unwrap();
        let fresh = progress(peer, primary, 28, 23).await;
        assert_eq!(fresh.deactivation, answer.deactivation);
        let action = rebuild_pair(peer, primary, &fresh).await;
        finish_pair(peer, primary, action).await;
        return;
    }
    let activate = rebuild_pair(primary, peer, &answer).await;
    finish_pair(primary, peer, activate).await;
    let Some(Action::Reply(reply)) = primary.primary_action(ID) else {
        panic!("no FM reply")
    };
    assert_eq!(reply.unit.current, next.configuration.unit.current);
    assert_eq!(&reply.replicas.0[0].node, primary.local_node());
    assert_eq!(&reply.replicas.0[1].node, peer.local_node());
}

#[tokio::test]
async fn repeated_redirected_builds_keep_the_last_confirmed_peer_history() {
    for initial in [Stop::BeforeDeactivate, Stop::BeforeAck] {
        let (mut peer, store, _) = post_fixup_at(&peer_source(), [saved()], WAIT).await;
        let (mut primary, other, _) = post_fixup([destination()], WAIT).await;
        interrupt(&mut peer, &mut primary, initial, true).await;
        let Some(Action::Deactivate(_, first)) = primary.primary_action(ID) else {
            panic!("expected redirected deactivation")
        };
        let expected = peer.rebuild_history(ID).unwrap().clone();
        assert_eq!(expected == first.deactivation, initial == Stop::BeforeAck);
        let mut previous = first;
        for (round, stop) in [initial, Stop::BeforeDeactivate, Stop::BeforeDeactivate]
            .into_iter()
            .enumerate()
        {
            let replicas = &previous.configuration.replicas.0;
            for (model, replica) in [(&mut primary, &replicas[0]), (&mut peer, &replicas[1])] {
                model.transient_fault(ID, replica).unwrap();
                assert_eq!(model.restart_host_down(ID, replica), Disposition::Applied);
            }
            let now = (round as i64 + 2) * TIMER;
            let next = start_recovery(&mut primary, &mut peer, stop, now).await;
            assert_eq!(
                next.configuration.unit.previous,
                previous.configuration.unit.previous
            );
            let tail = if stop == Stop::BeforeAck { 18 } else { 30 };
            let answer = progress(&mut primary, &mut peer, 20 + round as i64, tail).await;
            assert_eq!(answer.deactivation, expected);
            assert_eq!(
                peer.deactivate_rebuild(primary.local_node(), &generation_header(7), &previous),
                Ok(Disposition::IgnoredStale)
            );
            if round == 2 {
                let action = rebuild_pair(&mut primary, &mut peer, &answer).await;
                finish_pair(&mut primary, &mut peer, action).await;
                assert_eq!(
                    peer.rebuild_history(ID).unwrap().epoch,
                    next.configuration.unit.current
                );
            } else {
                let create = catchup_pair(&mut primary, &mut peer, &answer).await;
                previous = build_pair(&mut primary, &mut peer, &answer, &create).await;
            }
        }
        store.close().await.unwrap();
        other.close().await.unwrap();
    }
}

#[tokio::test]
async fn only_committed_deactivation_makes_a_larger_peer_lsn_eligible() {
    for stop in [Stop::BeforeDeactivate, Stop::BeforeAck] {
        let (mut primary, store, hooks) =
            post_fixup_at(&peer_source(), [saved()], Duration::from_millis(100)).await;
        let (mut peer, other, _) = post_fixup([destination()], WAIT).await;
        interrupt(&mut primary, &mut peer, stop, false).await;
        let Some(Action::Deactivate(_, old)) = primary.primary_action(ID) else {
            panic!("expected outstanding deactivation")
        };
        let replicas = &old.configuration.replicas.0;
        for (model, replica) in [(&mut primary, &replicas[0]), (&mut peer, &replicas[1])] {
            model.transient_fault(ID, replica).unwrap();
            assert_eq!(model.restart_host_down(ID, replica), Disposition::Applied);
        }
        let request = start_recovery(&mut primary, &mut peer, stop, 2 * TIMER).await;
        let answer = progress(&mut primary, &mut peer, 20, 25).await;
        assert_eq!(
            answer.deactivation == old.deactivation,
            stop == Stop::BeforeAck
        );
        let (entered, release) = hooks.pause(false);
        let write = primary.submit_stored_primary(ID).unwrap();
        entered.await.unwrap();
        assert!(write.wait().await.is_err());
        assert_eq!(primary.poll_primary(ID), Err(Failure::Unknown));
        assert_eq!(
            lifecycle::promote(&mut primary, &request),
            Ok(Disposition::IgnoredPending)
        );
        assert!(primary.primary_action(ID).is_none());
        assert!(primary.submit_stored_primary(ID).is_err());
        release.send(()).unwrap();
        write.resolve(WAIT).await.unwrap();
        assert_eq!(primary.poll_primary(ID), Ok(Disposition::Applied));
        match primary.primary_action(ID).unwrap() {
            Action::UpdateConfiguration(config, NativeProxyFlags::CATCH_UP) => {
                assert_eq!(stop, Stop::BeforeDeactivate);
                assert_eq!(config.replicas.0[0].last_lsn, 20);
                assert_eq!(config.replicas.0[1].last_lsn, -1);
            }
            Action::ChangeConfiguration(config) => {
                assert_eq!(stop, Stop::BeforeAck);
                assert_eq!(config.replicas.0[0].last_lsn, -1);
                assert_eq!(config.replicas.0[1].last_lsn, 25);
            }
            other => panic!("unexpected selection {other:?}"),
        }
        other.close().await.unwrap();
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn replacing_a_stale_pc_waits_for_the_original_operation_and_rejects_old_end() {
    let (mut primary, store, hooks) =
        post_fixup_at(&peer_source(), [saved()], Duration::from_millis(100)).await;
    let (mut peer, other, _) = post_fixup([destination()], WAIT).await;
    interrupt(&mut primary, &mut peer, Stop::AdmissionEnd, false).await;
    let old_end = lifecycle::completion(&primary.primary_action(ID).unwrap());
    for (model, replica) in [
        (&mut primary, &old_end.replicas.0[0]),
        (&mut peer, &old_end.replicas.0[1]),
    ] {
        model.transient_fault(ID, replica).unwrap();
        assert_eq!(model.restart_host_down(ID, replica), Disposition::Applied);
    }
    let (p, p_info) = reopen_report(&mut primary, TIMER).await;
    let (s, s_info) = reopen_report(&mut peer, TIMER).await;
    bind_reports(&mut primary, &mut peer, &p_info, &s_info);
    let mut next = lifecycle::intent(&p);
    let mut remote = s.replica;
    remote.previous_role = Secondary;
    remote.state = InBuild;
    next.configuration.replicas.0.push(remote);
    lifecycle::promote(&mut primary, &next).unwrap();
    let (entered, release) = hooks.pause(false);
    let write = primary.submit_stored_primary(ID).unwrap();
    entered.await.unwrap();
    assert!(write.wait().await.is_err());
    assert_eq!(primary.poll_primary(ID), Err(Failure::Unknown));
    assert_eq!(
        lifecycle::promote(&mut primary, &next),
        Ok(Disposition::IgnoredPending)
    );
    assert!(primary.primary_action(ID).is_none() && primary.submit_stored_primary(ID).is_err());
    assert_eq!(
        primary.primary_completion(&old_end),
        Ok(Disposition::IgnoredStale)
    );
    release.send(()).unwrap();
    write.resolve(WAIT).await.unwrap();
    assert_eq!(primary.poll_primary(ID), Ok(Disposition::Applied));
    assert_eq!(
        primary.primary_completion(&old_end),
        Ok(Disposition::IgnoredStale)
    );
    let Some(Action::GetStatus(status)) = primary.primary_action(ID) else {
        panic!("missing new status request")
    };
    assert_eq!(status.unit.previous, old_end.unit.current);
    assert_eq!(status.unit, next.configuration.unit);
    assert_eq!(
        (status.replica.first_lsn, status.replica.last_lsn),
        (-1, -1)
    );
    other.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_interruption_requires_fresh_reports_and_fm_selection_of_the_correct_pc() {
    let stops = [
        Stop::AdmissionEnd,
        Stop::Catchup,
        Stop::BeforeCreate,
        Stop::Opening,
        Stop::Building,
        Stop::BeforeDeactivate,
        Stop::BeforeAck,
        Stop::Deactivated,
        Stop::Activating,
        Stop::RecoveryEnd,
    ];
    for (stop, redirected) in stops
        .into_iter()
        .map(|stop| (stop, false))
        .chain(stops.into_iter().skip(1).map(|stop| (stop, true)))
    {
        let dir = private_directory();
        let p = dir.0.join("primary.sqlite");
        let s = dir.0.join("secondary.sqlite");
        let pid = Identity {
            deployment: "interrupted".into(),
            node: "primary".into(),
        };
        let sid = Identity {
            deployment: "interrupted".into(),
            node: "secondary".into(),
        };
        let (mut primary, store) = seed(&p, &pid, saved()).await;
        let (mut peer, other) = seed(&s, &sid, destination()).await;
        interrupt(&mut primary, &mut peer, stop, redirected).await;
        drop((primary, peer));
        store.close().await.unwrap();
        other.close().await.unwrap();
        let (mut primary, store) = load(&p, &pid, peer_source()).await;
        let (mut peer, other) = load(&s, &sid, admission().local_node).await;
        if redirected {
            recover(&mut peer, &mut primary, stop).await;
        } else {
            recover(&mut primary, &mut peer, stop).await;
        }
        drop((primary, peer));
        store.close().await.unwrap();
        other.close().await.unwrap();
    }
}
