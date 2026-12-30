//! FM ChangeConfigurationProcessor retains the original PC and the selected
//! LSNs, but the new candidate runs its own GetLSN round.
use super::*;

pub(super) fn follow(previous: &DoReconfiguration, change: &Configuration) -> DoReconfiguration {
    assert_eq!(change.unit, previous.configuration.unit);
    let [sender, selected] = change.replicas.0.as_slice() else {
        panic!("expected two voters")
    };
    assert_eq!((sender.first_lsn, sender.last_lsn), (-1, -1));
    assert_eq!(sender.current_role, Primary);
    assert_eq!(selected.current_role, Secondary);
    let mut next = previous.clone();
    next.configuration.unit.current.configuration += 0x1_0000_0001;
    for member in &mut next.configuration.replicas.0 {
        if member.node == selected.node {
            member.current_role = Primary;
            member.first_lsn = selected.first_lsn;
            member.last_lsn = selected.last_lsn;
        } else {
            assert_eq!(member.node, sender.node);
            member.current_role = Secondary;
            member.first_lsn = -1;
            member.last_lsn = -1;
        }
    }
    next
}

pub(super) async fn redirect(
    former: &mut StandbyDiscovery,
    candidate: &mut StandbyDiscovery,
    first: &DoReconfiguration,
) -> DoReconfiguration {
    let old = progress(former, candidate, 12, 13).await;
    let Action::ChangeConfiguration(change) = lifecycle::advance(former).await else {
        panic!("missing redirect")
    };
    let next = follow(first, &change);
    assert_eq!(next.configuration.replicas.0[1].last_lsn, 13);
    for i in 0..7 {
        let mut bad = next.clone();
        let config = &mut bad.configuration;
        match i {
            0 => config.unit.previous = first.configuration.unit.current,
            1 => config.unit.current.configuration += 1,
            2 => config.replicas.0[0].previous_role = Secondary,
            3 => config.replicas.0[1].last_lsn += 1,
            4 => config.replicas.0[0].last_lsn = 12,
            5 => config.replicas.0[0].node.instance += 1,
            _ => config.replicas.0[1].instance += 1,
        }
        assert!(lifecycle::promote(candidate, &bad).is_err());
    }
    assert!(
        matches!(candidate.rebuild_action(ID), Some(Peer::GetLsnReply(_, reply)) if *reply == old)
    );
    assert_eq!(lifecycle::promote(former, first), Ok(Disposition::Applied));
    assert_eq!(
        former.primary_action(ID),
        Some(Action::ChangeConfiguration(change))
    );
    next
}

#[tokio::test]
async fn repeated_redirects_keep_the_original_votes_and_require_fresh_progress() {
    let (mut a, store, _) = post_fixup_at(&peer_source(), [saved()], WAIT).await;
    let (mut b, other, _) = post_fixup([destination()], WAIT).await;
    let result = admit(&mut a, &mut b).await;
    for (model, replica) in [
        (&mut a, &result.replicas.0[0]),
        (&mut b, &result.replicas.0[1]),
    ] {
        model.transient_fault(ID, replica).unwrap();
        assert_eq!(model.restart_host_down(ID, replica), Disposition::Applied);
    }
    let p = reopen(&mut a, TIMER).await;
    let s = reopen(&mut b, TIMER).await;
    let mut intent = bind(&mut a, &mut b, &p, &s);
    let (mut candidate, mut peer) = (&mut a, &mut b);
    for last in [12, 15, 18, 21] {
        let answer = progress(candidate, peer, last, last + 1).await;
        let Action::ChangeConfiguration(change) = lifecycle::advance(candidate).await else {
            panic!("expected another FM selection")
        };
        assert_eq!(change.unit.previous, result.unit.current);
        assert_eq!(change.replicas.0[1].last_lsn, last + 1);
        let next = follow(&intent, &change);
        let mut wrong = next.clone();
        wrong.configuration.unit.current.configuration += 0x1_0000_0001;
        assert!(lifecycle::promote(peer, &wrong).is_err());
        wrong = next.clone();
        wrong.configuration.unit.previous = intent.configuration.unit.current;
        assert!(lifecycle::promote(peer, &wrong).is_err());
        assert!(matches!(peer.rebuild_action(ID), Some(Peer::GetLsnReply(_, r)) if *r == answer));
        assert_eq!(lifecycle::promote(peer, &next), Ok(Disposition::Applied));
        assert!(peer.rebuild_action(ID).is_none() && peer.primary_action(ID).is_none());
        assert!(matches!(
            candidate.primary_action(ID),
            Some(Action::ChangeConfiguration(_))
        ));
        std::mem::swap(&mut candidate, &mut peer);
        intent = next;
    }
    let answer = progress(candidate, peer, 26, 26).await;
    let action = rebuild_pair(candidate, peer, &answer).await;
    finish_pair(candidate, peer, action).await;
    let Some(Action::Reply(reply)) = candidate.primary_action(ID) else {
        panic!("missing final FM reply")
    };
    assert_eq!(reply.unit.current, intent.configuration.unit.current);
    assert_eq!(reply.replicas.0[0].node, p.replica.node);
    assert_eq!(reply.replicas.0[0].last_lsn, 26);
    other.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn new_round_fences_old_actions_and_waits_for_each_sides_original_write() {
    let (mut former, store, former_hooks) =
        post_fixup_at(&peer_source(), [saved()], Duration::from_millis(100)).await;
    let (mut candidate, other, candidate_hooks) = post_fixup([destination()], WAIT).await;
    let result = admit(&mut former, &mut candidate).await;
    for (model, replica) in [
        (&mut former, &result.replicas.0[0]),
        (&mut candidate, &result.replicas.0[1]),
    ] {
        model.transient_fault(ID, replica).unwrap();
        assert_eq!(model.restart_host_down(ID, replica), Disposition::Applied);
    }
    let a = reopen(&mut former, TIMER).await;
    let b = reopen(&mut candidate, TIMER).await;
    let first = bind(&mut former, &mut candidate, &a, &b);
    let mut next = redirect(&mut former, &mut candidate, &first).await;
    next.configuration.replicas.0[1].first_lsn = -1;
    next.configuration.replicas.0[1].last_lsn = -1;
    let Peer::GetLsnReply(_, old) = candidate.rebuild_action(ID).unwrap() else {
        panic!("missing old answer")
    };
    lifecycle::promote(&mut candidate, &next).unwrap();
    let (entered, release) = candidate_hooks.pause(true);
    let write = candidate.submit_stored_primary(ID).unwrap();
    entered.await.unwrap();
    assert!(candidate.primary_action(ID).is_none() && candidate.rebuild_action(ID).is_none());
    release.send(()).unwrap();
    assert!(write.wait().await.is_err());
    assert!(matches!(candidate.poll_primary(ID), Err(Failure::Store(_))));
    assert_eq!(
        lifecycle::promote(&mut candidate, &next),
        Ok(Disposition::IgnoredPending)
    );
    let status = lifecycle::advance(&mut candidate).await;
    let mut current = lifecycle::completion(&status);
    let mut stale = current.clone();
    stale.unit = first.configuration.unit.clone();
    assert_eq!(
        candidate.primary_completion(&stale),
        Ok(Disposition::IgnoredStale)
    );
    current.local.last_lsn = 15;
    candidate.primary_completion(&current).unwrap();
    let Action::GetLsn(_, query) = candidate.primary_action(ID).unwrap() else {
        panic!("missing second query")
    };
    let header = generation_header(7);
    assert_eq!(
        candidate.primary_get_lsn_reply(&a.replica.node, &header, &old),
        Ok(Disposition::IgnoredStale)
    );
    assert!(former
        .rebuild_get_lsn(&a.replica.node, &header, &query)
        .is_err());
    assert!(matches!(
        former.primary_action(ID),
        Some(Action::ChangeConfiguration(_))
    ));
    former
        .rebuild_get_lsn(&b.replica.node, &header, &query)
        .unwrap();
    let (entered, release) = former_hooks.pause(false);
    let write = former.submit_stored_rebuild(ID).unwrap();
    entered.await.unwrap();
    assert!(write.wait().await.is_err());
    assert_eq!(former.poll_rebuild(ID), Err(Failure::Unknown));
    assert_eq!(
        lifecycle::promote(&mut former, &first),
        Ok(Disposition::IgnoredPending)
    );
    assert!(former.primary_action(ID).is_none() && former.rebuild_action(ID).is_none());
    assert!(former.submit_stored_rebuild(ID).is_err());
    release.send(()).unwrap();
    write.resolve(WAIT).await.unwrap();
    assert_eq!(former.poll_rebuild(ID), Ok(Disposition::Applied));
    let Peer::GetStatus(body) = former.rebuild_action(ID).unwrap() else {
        panic!("missing former Primary status")
    };
    let mut callback = lifecycle::completion(&Action::GetStatus(body));
    callback.unit = first.configuration.unit;
    assert_eq!(
        former.rebuild_status_reply(&callback),
        Ok(Disposition::IgnoredStale)
    );
    assert!(matches!(
        former.rebuild_action(ID),
        Some(Peer::GetStatus(_))
    ));
    assert!(matches!(
        candidate.primary_action(ID),
        Some(Action::GetLsn(..))
    ));
    other.close().await.unwrap();
    store.close().await.unwrap();
}

#[derive(Clone, Copy, PartialEq)]
enum Stop {
    RedirectBack,
    Deactivated,
    Complete,
}

#[tokio::test]
async fn redirected_pair_uses_new_progress_and_recovers_each_nodes_committed_roles() {
    for stop in [Stop::RedirectBack, Stop::Deactivated, Stop::Complete] {
        let dir = private_directory();
        let p = dir.0.join("primary.sqlite");
        let s = dir.0.join("secondary.sqlite");
        let pid = Identity {
            deployment: "redirect".into(),
            node: "primary".into(),
        };
        let sid = Identity {
            deployment: "redirect".into(),
            node: "secondary".into(),
        };
        let (mut former, store) = seed(&p, &pid, saved()).await;
        let (mut candidate, other) = seed(&s, &sid, destination()).await;
        admit(&mut former, &mut candidate).await;
        drop((former, candidate));
        store.close().await.unwrap();
        other.close().await.unwrap();
        let (mut former, store) = load(&p, &pid, peer_source()).await;
        let (mut candidate, other) = load(&s, &sid, admission().local_node).await;
        start(&mut former, true);
        start(&mut candidate, true);
        let a = reopen(&mut former, 0).await;
        let b = reopen(&mut candidate, 0).await;
        let first = bind(&mut former, &mut candidate, &a, &b);
        let next = redirect(&mut former, &mut candidate, &first).await;
        lifecycle::promote(&mut candidate, &next).unwrap();
        assert!(candidate.rebuild_action(ID).is_none());
        let fresh = progress(
            &mut candidate,
            &mut former,
            15,
            if stop == Stop::RedirectBack { 16 } else { 14 },
        )
        .await;
        assert_eq!(fresh.replica.replica.previous_role, Primary);
        assert_eq!(fresh.replica.replica.current_role, Primary);
        assert_eq!(fresh.replica.unit, next.configuration.unit);
        assert_eq!(
            lifecycle::promote(&mut former, &first),
            Ok(Disposition::IgnoredStale)
        );
        assert!(former.primary_action(ID).is_none());
        if stop == Stop::RedirectBack {
            let Action::ChangeConfiguration(change) = lifecycle::advance(&mut candidate).await
            else {
                panic!("must redirect back, not promote")
            };
            assert_eq!(change.replicas.0[0].last_lsn, -1);
            assert_eq!(change.replicas.0[1].last_lsn, 16);
            assert_eq!(change.replicas.0[1].current_role, Secondary);
        } else {
            let action = rebuild_pair(&mut candidate, &mut former, &fresh).await;
            let Action::Activate(_, ref activate) = action else {
                panic!("missing Activate")
            };
            assert_eq!(activate.deactivation.catchup_lsn, 15);
            assert_eq!(
                activate.configuration.replicas.0[0].previous_role,
                Secondary
            );
            assert_eq!(activate.configuration.replicas.0[1].previous_role, Primary);
            if stop == Stop::Complete {
                finish_pair(&mut candidate, &mut former, action).await;
                let result = candidate.primary_action(ID);
                assert_eq!(
                    lifecycle::promote(&mut candidate, &next),
                    Ok(Disposition::Applied)
                );
                assert_eq!(candidate.primary_action(ID), result);
            }
        }
        drop((former, candidate));
        store.close().await.unwrap();
        other.close().await.unwrap();
        for (path, identity, owner) in [(&p, &pid, a), (&s, &sid, b)] {
            let (mut model, store) = load(path, identity, owner.replica.node).await;
            start(&mut model, false);
            let down = model.take_report(0).unwrap().unwrap();
            let info = &down.replicas.0[0];
            assert_eq!(info.unit.current, next.configuration.unit.current);
            assert_eq!(
                info.unit.previous,
                if stop == Stop::Complete {
                    Epoch::default()
                } else {
                    owner.unit.current
                }
            );
            assert_eq!(
                info.intermediate,
                if stop == Stop::Deactivated {
                    info.unit.current
                } else {
                    Epoch::default()
                }
            );
            for (index, member) in info.replicas.0.iter().enumerate() {
                let r = &member.description;
                let previous = if r.node.id == peer_source().id {
                    Primary
                } else {
                    Secondary
                };
                let current = if previous == Primary {
                    Secondary
                } else {
                    Primary
                };
                assert_eq!(
                    r.previous_role,
                    if stop == Stop::Complete {
                        NativeReplicaRole::None
                    } else {
                        previous
                    }
                );
                assert_eq!(
                    member.intermediate_role,
                    if stop == Stop::Deactivated {
                        current
                    } else {
                        NativeReplicaRole::None
                    }
                );
                assert_eq!(
                    r.current_role,
                    match stop {
                        Stop::RedirectBack => previous,
                        Stop::Deactivated if index == 0 && previous == Primary => Idle,
                        _ => current,
                    }
                );
                assert_eq!((r.first_lsn, r.last_lsn), (-1, -1));
            }
            drop(model);
            store.close().await.unwrap();
        }
    }
}
