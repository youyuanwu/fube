use super::*;

mod retry;

pub(super) async fn recover_before_removal(
    primary: &mut Participant,
    voter: &mut Participant,
    exited: &(BindingId, Placement),
    survivors: &Configuration,
    build: &AddReplica,
    stage: Build,
) -> Result<()> {
    let (closed, old) = exited;
    let state = primary.owner.control().snapshot().committed.unwrap();
    let idle = state.remote_idle(&old.node).unwrap();
    assert!(idle.removal.is_none());
    let reported = if stage == Build::Copying {
        assert!(!idle.ready && idle.add_reply().is_none());
        assert_eq!(idle.build.as_ref().unwrap().result, None);
        assert!(!primary.owner.inventory_ready());
        let opened = &idle.reply.as_ref().unwrap().replica;
        assert_eq!(opened.state, NativeReplicaState::InBuild);
        opened.clone()
    } else {
        assert!(idle.ready);
        idle.add_reply().unwrap().replica
    };
    assert_eq!(reported.node, old.node);
    assert_eq!(idle.fm_request.as_deref(), Some(build));
    let before = primary.owner.pending();
    assert_eq!(before.drained, stage != Build::Unsent);
    let prior = primary.launch.generation.clone();
    primary.reconnect().await?;
    voter.reconnect().await?;
    pump(primary, voter, |p, v| {
        p.owner.inventory_ready() && v.owner.inventory_ready()
    })
    .await?;
    assert_eq!(primary.launch.generation, voter.launch.generation);
    assert_eq!(
        primary.owner.control().generation_state().receive,
        prior.number
    );
    assert_eq!(
        voter.owner.control().generation_state().receive,
        prior.number
    );
    // No removal was applied by the old FM. A local retry cannot create one.
    assert!(primary
        .owner
        .retry_pending_removal_after_peer_exit(primary.fm_id, *closed, old, build)
        .is_err());
    reconcile_inventories(primary, voter, survivors, Some(reported)).await?;
    if stage == Build::Unsent {
        assert_eq!(primary.owner.pending().actions, before.actions);
        assert!(primary.owner.activate_fm(primary.fm_id).is_err());
    } else {
        primary.owner.activate_fm(primary.fm_id)?;
    }
    if stage == Build::Copying {
        assert!(primary.work().join("local-copy-state.held").exists());
        assert!(!primary.work().join("local-copy-state.retired").exists());
        assert!(primary.traffic.idle_adds.is_empty());
        assert!(primary.traffic.idle_removals.is_empty());
    }
    assert_eq!(
        primary.owner.control().snapshot().committed.as_ref(),
        Some(&state)
    );
    assert!(primary.owner.control().offers().is_empty());
    assert!(primary
        .owner
        .replace_peer_after_fencing(&old.node, replacement(old))
        .is_err());
    Ok(())
}

pub(super) async fn retry_in_drop(
    primary: &mut Participant,
    voter: &mut Participant,
    survivors: &Configuration,
    exited: &(BindingId, Placement),
    remove: &RemoveReplica,
) -> Result<()> {
    // The first successor lost its route after cancellation. The next
    // successor's native retry reaches RAP but fails before removal.
    recover_in_drop(primary, voter, survivors, exited, remove).await?;
    begin_removal(
        primary,
        voter,
        Removal::ErrorBeforeProposal,
        &exited.1,
        remove,
    )
    .await?;
    fail_removal(primary, voter, &exited.1, remove).await?;
    recover_in_drop(primary, voter, survivors, exited, remove).await?;
    primary
        .input(remove_replica_message(remove, &primary.launch.generation).map_err(err)?)
        .await?;
    let work = primary.work();
    pump(primary, voter, |_, _| {
        fs::read_to_string(work.join("local-idle-removal-retry.held"))
            .is_ok_and(|id| id == exited.1.replica.to_string())
    })
    .await?;
    assert!(primary.traffic.idle_removals.is_empty());
    fs::write(work.join("local-idle-removal-retry.release"), b"finish").map_err(err)
}

async fn recover_in_drop(
    primary: &mut Participant,
    voter: &mut Participant,
    survivors: &Configuration,
    (closed, old): &(BindingId, Placement),
    remove: &RemoveReplica,
) -> Result<()> {
    let state = primary.owner.control().snapshot().committed.unwrap();
    let pending = state.pending_repair_removal().unwrap();
    assert_eq!(pending.fm_request.as_deref(), Some(remove));
    assert!(pending.rap_operation.is_none());
    let mut reported = pending.replica.clone();
    assert_eq!(reported.state, NativeReplicaState::Dropped);
    reported.up = false;
    primary.reconnect().await?;
    voter.reconnect().await?;
    pump(primary, voter, |p, v| {
        p.owner.inventory_ready() && v.owner.inventory_ready()
    })
    .await?;
    assert!(primary
        .owner
        .retry_pending_removal_after_peer_exit(primary.fm_id, *closed, old, remove)
        .is_err());
    reconcile_inventories(primary, voter, survivors, Some(reported)).await?;
    primary.owner.activate_fm(primary.fm_id)?;
    assert_eq!(
        primary.owner.control().snapshot().committed.as_ref(),
        Some(&state)
    );
    assert!(primary.owner.pending().drained);
    assert!(primary.traffic.idle_removals.is_empty());
    assert!(primary
        .owner
        .replace_peer_after_fencing(&old.node, replacement(old))
        .is_err());
    Ok(())
}

async fn authorize_add_removal(
    primary: &mut Participant,
    voter: &mut Participant,
    exited: &(BindingId, Placement),
    survivors: &Configuration,
    build: &AddReplica,
    remove: &RemoveReplica,
) -> Result<(PendingAction, AddReplicaReply)> {
    let state = primary.owner.control().snapshot().committed.unwrap();
    let ready = state
        .remote_idle(&exited.1.node)
        .unwrap()
        .add_reply()
        .unwrap();
    let [held] = primary
        .owner
        .pending()
        .actions
        .try_into()
        .map_err(|_| "expected one unsent repair Add")?;
    assert_eq!(held.kind, ActionKind::AddReplicaReply);
    assert!(primary.owner.control().offers().is_empty());
    let mut stale = exited.1.clone();
    stale.incarnation += 1;
    assert!(primary
        .owner
        .authorize_replay(primary.fm_id, held.id)
        .is_err());
    assert!(primary
        .owner
        .authorize_replay_after_peer_exit(primary.fm_id, held.id, exited.0, &stale)
        .is_err());
    assert!(primary
        .owner
        .authorize_replay_after_peer_exit(primary.fm_id, held.id, primary.peer_id, &exited.1)
        .is_err());
    let mut changed = remove.clone();
    changed.replica.instance += 1;
    for (message, body) in [
        (
            add_replica_message as fn(&AddReplica, &GenerationHeader) -> _,
            build,
        ),
        (remove_replica_message, build),
        (remove_replica_message, &changed),
    ] {
        primary.owner.authorize_replay_after_peer_exit(
            primary.fm_id,
            held.id,
            exited.0,
            &exited.1,
        )?;
        let invalid = message(body, &primary.launch.generation).map_err(err)?;
        reject_replay(primary, voter, invalid, std::slice::from_ref(&held)).await?;
        reconcile_inventories(primary, voter, survivors, Some(ready.replica.clone())).await?;
        assert_eq!(
            primary.owner.control().snapshot().committed.as_ref(),
            Some(&state)
        );
    }
    primary
        .owner
        .authorize_replay_after_peer_exit(primary.fm_id, held.id, exited.0, &exited.1)?;
    assert!(primary.owner.activate_fm(primary.fm_id).is_err());
    Ok((held, ready))
}

pub(super) async fn remove_exited_add(
    primary: &mut Participant,
    voter: &mut Participant,
    exited: &(BindingId, Placement),
    survivors: &Configuration,
    build: &AddReplica,
    remove: &RemoveReplica,
    point: HeldAdd,
) -> Result<AddReplicaReply> {
    let builds = primary.calls("build_replica");
    let (held, ready) =
        authorize_add_removal(primary, voter, exited, survivors, build, remove).await?;
    let work = primary.work();
    if point == HeldAdd::InDrop {
        fs::write(work.join("local-idle-removal.block"), b"hold").map_err(err)?;
    }
    primary
        .input(remove_replica_message(remove, &primary.launch.generation).map_err(err)?)
        .await?;
    assert_eq!(primary.owner.pending().actions, std::slice::from_ref(&held));
    assert!(primary.owner.activate_fm(primary.fm_id).is_err());
    if point == HeldAdd::Revoked {
        primary.reconnect().await?;
        voter.reconnect().await?;
    }
    pump(primary, voter, |p, v| {
        p.owner.inventory_ready()
            && v.owner.inventory_ready()
            && if point == HeldAdd::InDrop {
                fs::read_to_string(work.join("local-idle-removal.held"))
                    .is_ok_and(|id| id == exited.1.replica.to_string())
            } else {
                p.owner
                    .control()
                    .pending_fm_replies()
                    .next()
                    .is_some_and(|r| r.action().kind == ActionKind::RemoveReplicaReply)
            }
    })
    .await?;
    assert!(primary.owner.control().offers().is_empty());
    let removed = primary.owner.pending().actions;
    if point == HeldAdd::InDrop {
        assert!(removed.is_empty());
        let pending = primary.owner.control().snapshot().committed.unwrap();
        assert_eq!(
            pending
                .pending_repair_removal()
                .unwrap()
                .fm_request
                .as_deref(),
            Some(remove)
        );
        primary.owner.activate_fm(primary.fm_id)?;
        assert!(primary.owner.control().offers().is_empty());
        assert!(primary
            .owner
            .replace_peer_after_fencing(&exited.1.node, replacement(&exited.1))
            .is_err());
        fs::write(work.join("local-idle-removal.release"), b"finish").map_err(err)?;
    } else {
        assert_eq!(removed.len(), 1);
        assert!(removed[0].operation > held.operation);
        if point == HeldAdd::Revoked {
            reconcile_survivors(primary, voter, survivors).await?;
            replay(
                primary,
                voter,
                Loss::Unsent,
                Some(exited),
                &removed,
                |header, _| remove_replica_message(remove, header).map_err(err),
            )
            .await?;
        } else {
            primary.owner.activate_fm(primary.fm_id)?;
            assert_eq!(primary.owner.control().offers(), removed);
        }
    }
    assert!(primary
        .owner
        .start_send(held.id, primary.fm_id, wire::deadline())
        .is_err());
    assert!(primary.traffic.idle_adds.is_empty());
    assert_eq!(primary.calls("build_replica"), builds);
    Ok(ready)
}

pub(super) async fn recover_removal(
    primary: &mut Participant,
    voter: &mut Participant,
    cut: Removal,
    exited: &(BindingId, Placement),
    predecessor: &(BindingId, Placement),
    remove: &RemoveReplica,
    expected: &RemoveReplicaReply,
) -> Result<()> {
    let (closed, old) = exited;
    let operation = begin_removal(primary, voter, cut, old, remove).await?;
    if matches!(cut, Removal::Written | Removal::Received) {
        Box::pin(recover_written(
            primary, voter, cut, exited, remove, expected,
        ))
        .await?;
        if cut == Removal::Written {
            return Ok(());
        }
        // Lose the successor as well, after the retry emitted a fresh
        // result but before it submitted that result to transport.
    }
    if cut == Removal::Retry(Retry::UnprovenPair) {
        // An ordinary duplicate request produces the same two typed results
        // as a revoked recovery command, but has no replay authorization.
        primary
            .input(remove_replica_message(remove, &primary.launch.generation).map_err(err)?)
            .await?;
    }
    let prior = primary.launch.generation.clone();
    reconnect_during_removal(
        primary,
        voter,
        cut,
        exited,
        predecessor.0,
        remove,
        operation,
    )
    .await?;
    pump(primary, voter, |p, v| {
        p.owner.inventory_ready()
            && v.owner.inventory_ready()
            && p.owner
                .control()
                .pending_fm_replies()
                .any(|r| r.matches_remove_replica(expected))
    })
    .await?;
    assert!(primary
        .owner
        .retry_pending_removal_after_peer_exit(primary.fm_id, *closed, old, remove)
        .is_err());
    assert_eq!(
        primary.owner.control().generation_state().receive,
        prior.number
    );
    assert_eq!(
        voter.owner.control().generation_state().receive,
        prior.number
    );
    assert!(primary.owner.control().offers().is_empty());
    let state = primary.owner.control().snapshot().committed.unwrap();
    let stable = state.configuration.as_ref().unwrap();
    assert_eq!(stable.unit, remove.unit);
    assert_eq!(stable.replicas.0.len(), 2);
    if let Removal::Retry(point) = cut {
        return Box::pin(retry::interrupted_retry(
            primary, voter, point, exited, stable, remove, expected,
        ))
        .await;
    }
    replay_removal(primary, voter, cut, exited, predecessor, stable, remove).await?;
    assert!(primary
        .owner
        .control()
        .pending_fm_replies()
        .next()
        .unwrap()
        .matches_remove_replica(expected));
    Ok(())
}

async fn begin_removal(
    primary: &mut Participant,
    voter: &mut Participant,
    cut: Removal,
    old: &Placement,
    remove: &RemoveReplica,
) -> Result<Option<u64>> {
    let work = primary.work();
    let blocked = cut == Removal::Removing || cut.fails();
    if blocked {
        fs::write(work.join("local-idle-removal.block"), b"hold").map_err(err)?;
    }
    if cut != Removal::Cancelled {
        primary
            .input(remove_replica_message(remove, &primary.launch.generation).map_err(err)?)
            .await?;
        pump(primary, voter, |p, _| {
            if blocked {
                fs::read_to_string(work.join("local-idle-removal.held"))
                    .is_ok_and(|id| id == old.replica.to_string())
            } else {
                p.owner
                    .control()
                    .offers()
                    .iter()
                    .any(|a| a.kind == ActionKind::RemoveReplicaReply)
            }
        })
        .await?;
    }
    let state = primary.owner.control().snapshot().committed.unwrap();
    let removal = state
        .remote_idle(&old.node)
        .unwrap()
        .removal
        .as_ref()
        .unwrap();
    assert_eq!(removal.fm_request.as_deref(), Some(remove));
    let complete = !blocked && cut != Removal::Cancelled;
    assert_eq!(removal.result, complete.then_some(0));
    assert_eq!(primary.owner.inventory_ready(), complete);
    assert!(primary.traffic.idle_removals.is_empty());
    if complete {
        assert_eq!(
            primary
                .owner
                .replace_peer_after_fencing(&old.node, replacement(old)),
            Err(PeerReplacementError::Busy)
        );
    }
    Ok(removal.fm_operation)
}

async fn reconnect_during_removal(
    primary: &mut Participant,
    voter: &mut Participant,
    cut: Removal,
    (closed, old): &(BindingId, Placement),
    predecessor: BindingId,
    remove: &RemoveReplica,
    operation: Option<u64>,
) -> Result<()> {
    let work = primary.work();
    let previous_fm = primary.fm_id;
    if cut == Removal::ErrorBeforeProposal {
        fail_removal(primary, voter, old, remove).await?;
    }
    primary.reconnect().await?;
    voter.reconnect().await?;
    assert_eq!(primary.launch.generation, voter.launch.generation);
    if cut == Removal::ErrorAfterProposal {
        fail_removal(primary, voter, old, remove).await?;
    }
    if cut == Removal::Cancelled || cut.fails() {
        let mut changed = remove.clone();
        changed.replica.state = if remove.replica.state == NativeReplicaState::Ready {
            NativeReplicaState::InBuild
        } else {
            NativeReplicaState::Ready
        };
        for (fm, peer, request) in [
            (previous_fm, *closed, remove),
            (primary.fm_id, predecessor, remove),
            (primary.fm_id, primary.peer_id, remove),
            (primary.fm_id, *closed, &changed),
        ] {
            assert!(primary
                .owner
                .retry_pending_removal_after_peer_exit(fm, peer, old, request)
                .is_err());
        }
        primary
            .owner
            .retry_pending_removal_after_peer_exit(primary.fm_id, *closed, old, remove)?;
        if cut.fails() {
            pump(primary, voter, |_, _| {
                fs::read_to_string(work.join("local-idle-removal-retry.held"))
                    .is_ok_and(|id| id == old.replica.to_string())
            })
            .await?;
            let retry = primary.owner.control().snapshot().committed.unwrap();
            let pending = retry.pending_repair_removal().unwrap();
            assert_eq!(pending.fm_operation, operation);
            assert_eq!(pending.fm_request.as_deref(), Some(remove));
            assert_eq!(pending.result, None);
            assert!(!primary.owner.inventory_ready());
            assert!(primary
                .owner
                .control()
                .pending_fm_replies()
                .next()
                .is_none());
            fs::write(work.join("local-idle-removal-retry.release"), b"finish").map_err(err)?;
        }
    } else if cut == Removal::Removing {
        assert!(!primary.owner.inventory_ready());
        fs::write(work.join("local-idle-removal.release"), b"finish").map_err(err)?;
    }
    Ok(())
}

async fn replay_removal(
    primary: &mut Participant,
    voter: &mut Participant,
    cut: Removal,
    exited: &(BindingId, Placement),
    predecessor: &(BindingId, Placement),
    stable: &Configuration,
    remove: &RemoveReplica,
) -> Result<()> {
    let (closed, old) = exited;
    let before = primary.owner.pending().actions;
    let mut reject_changed = matches!(cut, Removal::Unsent | Removal::Received);
    loop {
        reconcile_survivors(primary, voter, stable).await?;
        assert!(primary.owner.activate_fm(primary.fm_id).is_err());
        assert_eq!(primary.owner.pending().actions, before);
        assert!(primary
            .owner
            .authorize_replay_after_peer_exit(
                primary.fm_id,
                before[0].id,
                predecessor.0,
                &predecessor.1,
            )
            .is_err());
        if !reject_changed {
            break;
        }
        primary.owner.authorize_replay_after_peer_exit(
            primary.fm_id,
            before[0].id,
            *closed,
            old,
        )?;
        reject_changed_removal(primary, voter, remove, &before).await?;
        reject_changed = false;
    }
    replay(
        primary,
        voter,
        Loss::Unsent,
        Some(exited),
        &before,
        |header, _| remove_replica_message(remove, header).map_err(err),
    )
    .await
}

async fn fail_removal(
    primary: &mut Participant,
    voter: &mut Participant,
    old: &Placement,
    remove: &RemoveReplica,
) -> Result<()> {
    let work = primary.work();
    fs::write(work.join("local-idle-removal.fail"), b"fail before removal").map_err(err)?;
    fs::write(work.join("local-idle-removal-retry.block"), b"hold retry").map_err(err)?;
    fs::remove_file(work.join("local-idle-removal.block")).map_err(err)?;
    fs::write(
        work.join("local-idle-removal.release"),
        b"finish first call",
    )
    .map_err(err)?;
    pump(primary, voter, |p, _| {
        !p.owner.pending().executing
            && p.owner.control().snapshot().committed.is_some_and(|s| {
                s.remote_idle(&old.node)
                    .and_then(|r| r.removal.as_ref())
                    .is_some_and(|m| m.result == Some(0x80004005u32 as i32 as i64))
            })
    })
    .await?;
    let state = primary.owner.control().snapshot().committed.unwrap();
    let failed = state.pending_repair_removal().unwrap();
    assert_eq!(failed.fm_request.as_deref(), Some(remove));
    assert_eq!(failed.rap_operation, None);
    assert!(state
        .configuration
        .as_ref()
        .unwrap()
        .replicas
        .0
        .contains(&failed.replica));
    assert!(!primary.owner.inventory_ready());
    assert!(primary
        .owner
        .control()
        .pending_fm_replies()
        .next()
        .is_none());
    assert!(!work.join("local-idle-removal-retry.held").exists());
    assert!(primary
        .owner
        .replace_peer_after_fencing(&old.node, replacement(old))
        .is_err());
    Ok(())
}

async fn reject_changed_removal(
    primary: &mut Participant,
    voter: &mut Participant,
    remove: &RemoveReplica,
    before: &[PendingAction],
) -> Result<()> {
    // InBuild could have started removal, but cannot replace a retained
    // Ready request, even for the same incarnation.
    assert_eq!(remove.replica.state, NativeReplicaState::Ready);
    let mut changed = remove.clone();
    changed.replica.state = NativeReplicaState::InBuild;
    changed.replica.replication_endpoint.clear();
    let message = remove_replica_message(&changed, &primary.launch.generation).map_err(err)?;
    reject_replay(primary, voter, message, before).await
}

async fn reject_replay(
    primary: &mut Participant,
    voter: &mut Participant,
    message: furpc::Message,
    before: &[PendingAction],
) -> Result<()> {
    assert!(primary.input(message).await.is_err());
    primary
        .expect(RouteEvent::Control(ControlEvent::Closed(primary.fm_id)))
        .await?;
    assert_eq!(primary.owner.pending().actions, before);
    assert!(primary.owner.control().offers().is_empty());
    primary.connect_successor().await?;
    voter.reconnect().await
}

async fn reconcile_survivors(
    primary: &mut Participant,
    voter: &mut Participant,
    stable: &Configuration,
) -> Result<()> {
    reconcile_inventories(primary, voter, stable, None).await
}

async fn reconcile_inventories(
    primary: &mut Participant,
    voter: &mut Participant,
    stable: &Configuration,
    exited_idle: Option<Replica>,
) -> Result<()> {
    assert!(primary.owner.inventory_ready() && voter.owner.inventory_ready());
    let mut leader = primary
        .inventory()
        .await?
        .ok_or("missing Primary inventory")?;
    let secondary = voter.inventory().await?.ok_or("missing voter inventory")?;
    assert!(leader.report_from_primary && !secondary.report_from_primary);
    if let Some(mut expected) = exited_idle {
        let index = leader
            .replicas
            .0
            .iter()
            .position(|r| r.description.node == expected.node)
            .ok_or("missing exited repair Idle")?;
        let reported = leader.replicas.0.remove(index).description;
        expected.first_lsn = -1;
        expected.last_lsn = -1;
        assert_eq!(reported, expected);
        assert_eq!(reported.current_role, NativeReplicaRole::Idle);
        assert_eq!(reported.up, reported.state != NativeReplicaState::Dropped);
    }
    check_membership(&leader, stable)?;
    check_membership(&secondary, stable)?;
    voter.owner.activate_fm(voter.fm_id)
}

async fn recover_written(
    primary: &mut Participant,
    voter: &mut Participant,
    cut: Removal,
    (closed, old): &(BindingId, Placement),
    remove: &RemoveReplica,
    expected: &RemoveReplicaReply,
) -> Result<()> {
    let state = primary.owner.control().snapshot().committed.unwrap();
    let stable = state.configuration.as_ref().unwrap();
    assert_eq!(stable.unit, remove.unit);
    assert_eq!(stable.replicas.0.len(), 2);
    let [written] = primary
        .owner
        .control()
        .offers()
        .try_into()
        .map_err(|_| "expected one removal")?;
    assert_eq!(written.kind, ActionKind::RemoveReplicaReply);
    let removal = state
        .remote_idle(&old.node)
        .unwrap()
        .removal
        .as_ref()
        .unwrap();
    assert_eq!(removal.rap_operation, Some(written.operation));
    if cut == Removal::Written {
        primary.write_action(&written).await?;
    } else {
        primary.dispatch(None, written.clone()).await?;
        assert_eq!(primary.traffic.idle_removals.remove(0), *expected);
    }
    assert!(primary.owner.pending().drained);
    primary.reconnect().await?;
    voter.reconnect().await?;
    assert_eq!(primary.launch.generation, voter.launch.generation);
    reconcile_survivors(primary, voter, stable).await?;
    assert!(primary
        .owner
        .authorize_replay_after_peer_exit(primary.fm_id, written.id, *closed, old)
        .is_err());
    primary.owner.activate_fm(primary.fm_id)?;
    assert!(primary.owner.pending().drained);
    assert!(primary.owner.control().offers().is_empty());
    assert!(primary
        .owner
        .start_send(written.id, primary.fm_id, wire::deadline())
        .is_err());

    primary
        .input(remove_replica_message(remove, &primary.launch.generation).map_err(err)?)
        .await?;
    pump(primary, voter, |p, _| {
        p.owner.inventory_ready()
            && p.owner
                .control()
                .offers()
                .iter()
                .any(|a| a.kind == ActionKind::RemoveReplicaReply)
    })
    .await?;
    let offers = primary.owner.control().offers();
    let [retry] = offers.as_slice() else {
        return Err("expected one regenerated removal result".into());
    };
    assert!(retry.id > written.id && retry.operation > written.operation);
    assert_eq!(retry.scope, written.scope);
    assert_eq!(
        primary.owner.control().snapshot().committed.as_ref(),
        Some(&state)
    );
    assert!(primary
        .owner
        .control()
        .pending_fm_replies()
        .next()
        .unwrap()
        .matches_remove_replica(expected));
    assert_eq!(
        primary
            .owner
            .replace_peer_after_fencing(&old.node, replacement(old)),
        Err(PeerReplacementError::Busy)
    );
    Ok(())
}
