use super::*;

pub(super) async fn interrupted_retry(
    primary: &mut Participant,
    voter: &mut Participant,
    cut: Retry,
    (closed, old): &(BindingId, Placement),
    stable: &Configuration,
    remove: &RemoveReplica,
    expected: &RemoveReplicaReply,
) -> Result<()> {
    let previous = primary.fm_id;
    let echo = removal_echo(remove);
    let check_replies = |p: &Participant| {
        let mut replies = p.owner.control().pending_fm_replies();
        assert!(replies.next().unwrap().matches_remove_replica(expected));
        assert!(replies.all(|r| r.matches_remove_replica(&echo)));
    };
    let pair_ready = |p: &Participant, v: &Participant| {
        p.owner.inventory_ready()
            && v.owner.inventory_ready()
            && p.owner.pending().actions.len() == 2
    };
    if cut != Retry::UnprovenPair {
        reconcile_survivors(primary, voter, stable).await?;
        let original = primary.owner.pending().actions[0].id;
        primary
            .owner
            .authorize_replay_after_peer_exit(previous, original, *closed, old)?;
        primary
            .input(remove_replica_message(remove, &primary.launch.generation).map_err(err)?)
            .await?;
        if cut == Retry::Applied {
            pump(primary, voter, pair_ready).await?;
        } else {
            assert!(!primary.owner.inventory_ready());
        }
        primary.reconnect().await?;
        voter.reconnect().await?;
    }
    pump(primary, voter, pair_ready).await?;
    let pair = primary.owner.pending().actions;
    let ids = [pair[0].id, pair[1].id];
    assert!(pair[0].operation < pair[1].operation);
    check_replies(primary);
    reconcile_survivors(primary, voter, stable).await?;
    let fm = primary.fm_id;
    assert!(primary.owner.activate_fm(fm).is_err());
    for id in ids {
        assert!(primary
            .owner
            .authorize_replay_after_peer_exit(fm, id, *closed, old)
            .is_err());
    }
    if cut != Retry::UnprovenPair {
        assert!(primary
            .owner
            .authorize_interrupted_removal_after_peer_exit(previous, ids, *closed, old)
            .is_err());
    }
    let mut stale = old.clone();
    stale.incarnation += 1;
    for (actions, peer, placement) in [
        ([ids[1], ids[0]], *closed, old),
        ([ids[0], ids[0]], *closed, old),
        (ids, primary.peer_id, old),
        (ids, *closed, &stale),
    ] {
        assert!(primary
            .owner
            .authorize_interrupted_removal_after_peer_exit(fm, actions, peer, placement)
            .is_err());
    }
    let grant = primary
        .owner
        .authorize_interrupted_removal_after_peer_exit(fm, ids, *closed, old);
    assert_eq!(primary.owner.pending().actions, pair);
    assert!(primary.owner.control().offers().is_empty());
    if cut == Retry::UnprovenPair {
        assert!(grant.is_err());
        return Ok(());
    }
    grant?;
    if cut == Retry::Applied {
        reject_changed_removal(primary, voter, remove, &pair).await?;
        reconcile_survivors(primary, voter, stable).await?;
        primary
            .owner
            .authorize_interrupted_removal_after_peer_exit(primary.fm_id, ids, *closed, old)?;
    }
    let mut held = pair;
    loop {
        let fm = primary.fm_id;
        assert!(primary.owner.activate_fm(fm).is_err());
        primary
            .input(remove_replica_message(remove, &primary.launch.generation).map_err(err)?)
            .await?;
        let count = held.len() + 1;
        let full = count == LogicalNode::MAX_INTERRUPTED_REMOVAL_ACTIONS + 1;
        let interrupt = cut == Retry::Full || (cut == Retry::Chain && !full);
        // Alternate revocation before execution and after collection.
        let early = interrupt && count % 2 == 1;
        if early {
            assert!(!primary.owner.inventory_ready());
            primary.reconnect().await?;
            voter.reconnect().await?;
        }
        pump(primary, voter, |p, v| {
            p.owner.inventory_ready()
                && v.owner.inventory_ready()
                && p.owner.pending().actions.len() == count
        })
        .await?;
        let all = primary.owner.pending().actions;
        assert_eq!(&all[..held.len()], held);
        assert!(all[held.len()].operation > held.last().unwrap().operation);
        assert!(primary.owner.control().offers().is_empty());
        check_replies(primary);
        if !interrupt {
            primary.owner.activate_fm(fm)?;
            assert_eq!(primary.owner.control().offers(), all[held.len()..]);
            break;
        }
        if !early {
            primary.reconnect().await?;
            voter.reconnect().await?;
        }
        reconcile_survivors(primary, voter, stable).await?;
        let ids: Vec<_> = all.iter().map(|action| action.id).collect();
        let fm = primary.fm_id;
        assert!(primary.owner.activate_fm(fm).is_err());
        let mut reordered = ids.clone();
        reordered.swap(1, 2);
        for invalid in [&ids[1..], &ids[..held.len()], &reordered] {
            assert!(primary
                .owner
                .authorize_interrupted_removal_after_peer_exit(fm, invalid, *closed, old)
                .is_err());
        }
        let grant = primary
            .owner
            .authorize_interrupted_removal_after_peer_exit(fm, &ids, *closed, old);
        assert_eq!(primary.owner.pending().actions, all);
        assert!(primary.owner.control().offers().is_empty());
        if full {
            assert!(grant.is_err());
            assert!(primary.owner.activate_fm(fm).is_err());
            assert_eq!(
                primary
                    .owner
                    .replace_peer_after_fencing(&old.node, replacement(old)),
                Err(PeerReplacementError::NotActive)
            );
            return Ok(());
        }
        grant?;
        held = all;
    }
    assert_eq!(
        primary
            .owner
            .replace_peer_after_fencing(&old.node, replacement(old)),
        Err(PeerReplacementError::Busy)
    );
    Ok(())
}
