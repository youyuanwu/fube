//! R12-R20: replacements exit before admission. Keep the two
//! voters through explicit removal and reassignment, with or without FM loss.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cut {
    Copy,
    Unaccepted,
    Ready,
    Cancelled,
    Removing,
    Unsent,
    DisconnectedCopy,
    DisconnectedReady,
    Written,
    Received,
    RetrySubmitted,
    RetryApplied,
    UnprovenPair,
    RetryChain,
    RetryFull,
    FailedRemoval,
    LateRemovalError,
    BeforeRemovalUnaccepted,
    BeforeRemovalReady,
}

impl Cut {
    pub(super) fn blocks_replacement(self) -> bool {
        matches!(self, Self::UnprovenPair | Self::RetryFull)
    }
}

pub(super) async fn exercise(
    ledger: &mut Ledger,
    lost: usize,
    primary: &mut Participant,
    voter: &mut Participant,
    executable: &Path,
    cut: Cut,
    predecessor: &(BindingId, Placement),
) -> Result<(BindingId, Placement)> {
    let survivors = ledger.current_membership()?;
    let leader = usize::from(primary.launch.placement - 1);
    let prior_exit = ledger.placements[lost]
        .node_down
        .clone()
        .ok_or("missing prior exit")?;
    assert_eq!(prior_exit.node, predecessor.1.node);
    let (launch, _) = assign(ledger, lost, primary, voter)?;
    // StatefulThree uses bootstrap slot one for the Primary-only host.
    // Order this child launch by current role, not the lost owner's role.
    // FM keeps its original indexes and all wire identities stay unchanged.
    let mut topology = [primary.launch.clone(), voter.launch.clone(), launch.clone()];
    for (index, host) in topology.iter_mut().enumerate() {
        host.placement = index as u8 + 1;
    }
    let (mut idle, _) = Original::spawn(&topology, executable, 2).await?;
    idle.connect(primary).await?;
    idle.connect(voter).await?;
    let destination = &mut ledger.placements[lost];
    destination.bootstrap = Bootstrap::Metadata;
    destination.link_alive = true;
    destination.admit_profile(idle.metadata.profile.clone().ok_or("missing Idle app")?)?;
    assert!(ledger.begin_node_replica_rebuild(lost, lost)?);
    let build = ledger.repair.as_ref().unwrap().build.body.clone();
    assert!(ledger.record_node_down(lost, prior_exit)?.is_none());
    assert!(ledger.placements[lost].node_down.is_none());
    if let Some(ready) = ledger
        .repair_history
        .last()
        .and_then(|r| r.build.reply.clone())
    {
        assert_eq!(ready.replica.node, predecessor.1.node);
        ledger.idle_reply(leader, ready)?;
        assert!(ledger.repair.as_ref().unwrap().build.reply.is_none());
        assert!(ledger.start_repair_configuration(Instant::now())?.is_none());
    }
    let work = primary.work();
    let copying = matches!(cut, Cut::Copy | Cut::Cancelled | Cut::DisconnectedCopy);
    let accepted = matches!(
        cut,
        Cut::Ready
            | Cut::Unsent
            | Cut::DisconnectedReady
            | Cut::Received
            | Cut::RetryApplied
            | Cut::RetryChain
            | Cut::LateRemovalError
            | Cut::BeforeRemovalReady
    );
    if copying {
        fs::write(work.join("local-copy-state.block"), b"hold").map_err(err)?;
    }
    let reached = |p: &Participant| {
        if copying {
            work.join("local-copy-state.held").exists()
        } else {
            !p.traffic.idle_adds.is_empty()
        }
    };
    let mut tick = Instant::now();
    for attempt in 0..4 {
        primary
            .input(add_replica_message(&build, &launch.generation).map_err(err)?)
            .await?;
        let retry_at = Instant::now() + Duration::from_millis(100);
        idle.drive_until(primary, voter, |_, p| {
            reached(p)
                || (leader == 0
                    && attempt < 3
                    && Instant::now() >= retry_at
                    && p.owner.control().snapshot().committed.is_some_and(|s| {
                        s.remote_idle(&launch.node)
                            .is_some_and(|r| r.build.is_some() && !r.ready)
                    }))
        })
        .await
        .map_err(|error| {
            format!(
                "repair Add {attempt}: {error}; Idle logs: {:?}",
                idle.process.logs()
            )
        })?;
        if reached(primary) {
            break;
        }
        // The original Primary may first clean up the old Secondary's session.
        tick += Duration::from_secs(11);
        assert_eq!(ledger.idle_retry(leader, tick).as_ref(), Some(&build));
    }
    assert!(reached(primary));
    let state = primary.owner.control().snapshot().committed.unwrap();
    assert_eq!(
        state
            .remote_idles
            .iter()
            .filter(|r| r.body.replica.0.unit == build.unit)
            .count(),
        1
    );
    let remote = state
        .remote_idle(&launch.node)
        .ok_or("missing repair Idle")?;
    assert_eq!(remote.fm_request.as_deref(), Some(&build));
    let opened = remote.reply.as_ref().ok_or("missing peer Open")?;
    assert_eq!(opened.error, 0);
    assert_eq!(remote.ready, !copying);
    let mut late = primary.traffic.idle_adds.pop();
    assert_eq!(late, remote.add_reply());
    assert!(primary.traffic.idle_adds.is_empty());
    if accepted {
        ledger.idle_reply(leader, late.take().unwrap())?;
    }
    let before_removal = matches!(cut, Cut::BeforeRemovalUnaccepted | Cut::BeforeRemovalReady);
    let repair = ledger.repair.as_mut().unwrap();
    assert!(!repair.unknown && !repair.build.cancelled && repair.configuration.is_none());
    if !before_removal {
        repair.build.cancelled = true;
        assert!(ledger.start_repair_configuration(Instant::now())?.is_none());
    }
    assert_eq!(ledger.current_membership()?, survivors);

    let placement = Placement {
        node: launch.node.clone(),
        replica: launch.replica,
        incarnation: launch.incarnation,
    };
    let (proof, closed) = if matches!(cut, Cut::DisconnectedCopy | Cut::DisconnectedReady) {
        let closed = primary.close_extra().await?;
        voter.close_extra().await?;
        // The links have joined, but the Idle and its app are still running.
        // Even a structurally correct claim of exit fails physical verification.
        idle.process.check_alive().map_err(err)?;
        let claimed = idle.receipt(true)?;
        claimed
            .profile
            .as_ref()
            .unwrap()
            .observe_live(claimed.node_pid)?;
        assert!(crate::restart::verify_fencing(&claimed).is_err());
        assert!(ledger.placements[lost].node_down.is_none());
        assert!(ledger.prepare_node_restart(lost).is_err());
        assert!(primary
            .owner
            .replace_peer_after_fencing(&launch.node, replacement(&placement))
            .is_err());
        assert_eq!(
            primary.owner.control().snapshot().committed.as_ref(),
            Some(&state)
        );
        assert!(primary.traffic.idle_removals.is_empty());
        let proof = idle.kill().await?;
        for change in [
            |r: &mut NodeDownReceipt| r.node_group_drained = false,
            |r: &mut NodeDownReceipt| r.app_group_drained = false,
            |r: &mut NodeDownReceipt| r.profile = None,
            |r: &mut NodeDownReceipt| r.profile.as_mut().unwrap().app_pid += 1,
            |r: &mut NodeDownReceipt| r.session.clear(),
        ] {
            let mut incomplete = proof.clone();
            change(&mut incomplete);
            assert!(ledger.record_node_down(lost, incomplete).is_err());
            assert!(ledger.placements[lost].node_down.is_none());
            assert!(ledger.prepare_node_restart(lost).is_err());
            assert_eq!(ledger.current_membership()?, survivors);
        }
        (proof, closed)
    } else {
        let proof = idle.kill().await?;
        let closed = primary.close_extra().await?;
        voter.close_extra().await?;
        (proof, closed)
    };
    ledger.record_node_down(lost, proof)?;
    let exited = (closed, placement);
    assert!(primary
        .owner
        .replace_peer_after_fencing(&launch.node, replacement(&exited.1))
        .is_err());
    assert!(ledger.prepare_node_restart(lost).is_err());
    if before_removal {
        assert!(!ledger.repair.as_ref().unwrap().build.cancelled);
        assert!(ledger.start_repair_configuration(Instant::now())?.is_none());
        Box::pin(recover_before_removal(
            primary, voter, &exited, &survivors, &build,
        ))
        .await?;
        assert!(ledger.prepare_node_restart(lost).is_err());
    }
    if let Some(reply) = late {
        ledger.idle_reply(leader, reply)?;
        assert!(ledger.repair.as_ref().unwrap().build.reply.is_none());
    }
    assert!(ledger.start_repair_configuration(Instant::now())?.is_none());
    let repair = ledger.repair.as_mut().unwrap();
    assert!(!repair.unknown && repair.configuration.is_none());
    let mut remove = repair.build.body.clone();
    remove.replica = repair
        .idle_description()
        .ok_or("missing FM Idle descriptor")?
        .clone();
    if accepted {
        assert_eq!(remove.replica, remote.add_reply().unwrap().replica);
    } else {
        assert_eq!(remove, build);
    }
    if before_removal {
        repair.build.cancelled = true;
    }
    let generation = primary.launch.generation.clone();
    let message = || remove_replica_message(&remove, &generation).map_err(err);
    if copying {
        primary.input(message()?).await?;
        let retired = work.join("local-copy-state.retired");
        pump(primary, voter, |_, _| {
            fs::read_to_string(&retired).is_ok_and(|s| s == "cancelled")
        })
        .await?;
        assert!(primary.traffic.idle_adds.is_empty());
        fs::remove_file(work.join("local-copy-state.block")).map_err(err)?;
        fs::remove_file(work.join("local-copy-state.held")).map_err(err)?;
        fs::remove_file(retired).map_err(err)?;
    }
    let mut dropped = opened.replica.clone();
    dropped.state = NativeReplicaState::Dropped;
    let expected = RemoveReplicaReply {
        unit: build.unit,
        replica: dropped,
        error: 0,
    };
    if matches!(
        cut,
        Cut::Cancelled
            | Cut::Removing
            | Cut::Unsent
            | Cut::Written
            | Cut::Received
            | Cut::RetrySubmitted
            | Cut::RetryApplied
            | Cut::UnprovenPair
            | Cut::RetryChain
            | Cut::RetryFull
            | Cut::FailedRemoval
            | Cut::LateRemovalError
    ) {
        Box::pin(recover_removal(
            primary,
            voter,
            cut,
            &exited,
            predecessor,
            &remove,
            &expected,
        ))
        .await?;
        assert!(ledger.prepare_node_restart(lost).is_err());
        if cut.blocks_replacement() {
            assert!(primary.traffic.idle_removals.is_empty());
            assert_eq!(ledger.current_membership()?, survivors);
            return Ok(exited);
        }
    } else {
        // Lose the first success and retry on the original FM session.
        primary.input(message()?).await?;
        pump(primary, voter, |p, _| !p.traffic.idle_removals.is_empty()).await?;
        assert_eq!(primary.traffic.idle_removals.remove(0), expected);
        assert!(primary.traffic.idle_adds.is_empty());
        assert!(ledger.prepare_node_restart(lost).is_err());
        primary.input(message()?).await?;
    }
    pump(primary, voter, |p, _| !p.traffic.idle_removals.is_empty()).await?;
    assert_eq!(primary.traffic.idle_removals.remove(0), expected);
    assert!(primary.traffic.idle_adds.is_empty());
    assert!(ledger.prepare_node_restart(lost).is_err());
    ledger
        .catalog
        .dropped(&expected.unit.id, &expected.replica.node)?;
    ledger.repair_history.push(ledger.repair.take().unwrap());
    assert_eq!(ledger.current_membership()?, survivors);
    let barriers: &[&str] = match cut {
        Cut::Removing => &[".block", ".held", ".release"],
        Cut::FailedRemoval | Cut::LateRemovalError => &[
            ".held",
            ".fail",
            ".release",
            "-retry.block",
            "-retry.held",
            "-retry.release",
        ],
        _ => &[],
    };
    for suffix in barriers {
        fs::remove_file(work.join(format!("local-idle-removal{suffix}"))).map_err(err)?;
    }
    Ok(exited)
}

async fn recover_before_removal(
    primary: &mut Participant,
    voter: &mut Participant,
    (closed, old): &(BindingId, Placement),
    survivors: &Configuration,
    build: &AddReplica,
) -> Result<()> {
    let state = primary.owner.control().snapshot().committed.unwrap();
    let idle = state.remote_idle(&old.node).unwrap();
    assert!(idle.ready && idle.removal.is_none());
    let ready = idle.add_reply().unwrap();
    assert_eq!(idle.fm_request.as_deref(), Some(build));
    assert!(primary.owner.pending().drained);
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
    let mut leader = primary
        .inventory()
        .await?
        .ok_or("missing Primary inventory")?;
    let secondary = voter.inventory().await?.ok_or("missing voter inventory")?;
    assert!(leader.report_from_primary && !secondary.report_from_primary);
    let index = leader
        .replicas
        .0
        .iter()
        .position(|r| r.description.node == old.node)
        .ok_or("missing exited repair Idle")?;
    let reported = leader.replicas.0.remove(index).description;
    let mut expected = ready.replica;
    expected.first_lsn = -1;
    expected.last_lsn = -1;
    assert_eq!(reported, expected);
    assert_eq!(reported.current_role, NativeReplicaRole::Idle);
    assert_eq!(reported.state, NativeReplicaState::Ready);
    check_membership(&leader, survivors)?;
    check_membership(&secondary, survivors)?;
    voter.owner.activate_fm(voter.fm_id)?;
    primary.owner.activate_fm(primary.fm_id)?;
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

async fn recover_removal(
    primary: &mut Participant,
    voter: &mut Participant,
    cut: Cut,
    exited: &(BindingId, Placement),
    predecessor: &(BindingId, Placement),
    remove: &RemoveReplica,
    expected: &RemoveReplicaReply,
) -> Result<()> {
    let (closed, old) = exited;
    let work = primary.work();
    let failing = matches!(cut, Cut::FailedRemoval | Cut::LateRemovalError);
    let blocked = cut == Cut::Removing || failing;
    if blocked {
        fs::write(work.join("local-idle-removal.block"), b"hold").map_err(err)?;
    }
    if cut != Cut::Cancelled {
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
    let complete = !blocked && cut != Cut::Cancelled;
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
    if matches!(cut, Cut::Written | Cut::Received) {
        Box::pin(recover_written(
            primary, voter, cut, exited, remove, expected,
        ))
        .await?;
        if cut == Cut::Written {
            return Ok(());
        }
        // Lose the successor as well, after the retry emitted a fresh
        // result but before it submitted that result to transport.
    }
    if cut == Cut::UnprovenPair {
        // An ordinary duplicate request produces the same two typed results
        // as a revoked recovery command, but has no replay authorization.
        primary
            .input(remove_replica_message(remove, &primary.launch.generation).map_err(err)?)
            .await?;
    }
    let prior = primary.launch.generation.clone();
    let previous_fm = primary.fm_id;
    if cut == Cut::FailedRemoval {
        fail_removal(primary, voter, old, remove).await?;
    }
    primary.reconnect().await?;
    voter.reconnect().await?;
    assert_eq!(primary.launch.generation, voter.launch.generation);
    if cut == Cut::LateRemovalError {
        fail_removal(primary, voter, old, remove).await?;
    }
    if cut == Cut::Cancelled || failing {
        let mut changed = remove.clone();
        changed.replica.state = if remove.replica.state == NativeReplicaState::Ready {
            NativeReplicaState::InBuild
        } else {
            NativeReplicaState::Ready
        };
        for (fm, peer, request) in [
            (previous_fm, *closed, remove),
            (primary.fm_id, predecessor.0, remove),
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
        if failing {
            pump(primary, voter, |_, _| {
                fs::read_to_string(work.join("local-idle-removal-retry.held"))
                    .is_ok_and(|id| id == old.replica.to_string())
            })
            .await?;
            let retry = primary.owner.control().snapshot().committed.unwrap();
            let pending = retry.pending_repair_removal().unwrap();
            assert_eq!(pending.fm_operation, removal.fm_operation);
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
    } else if cut == Cut::Removing {
        assert!(!primary.owner.inventory_ready());
        fs::write(work.join("local-idle-removal.release"), b"finish").map_err(err)?;
    }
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
    let before = primary.owner.pending().actions;
    assert!(primary.owner.control().offers().is_empty());
    let state = primary.owner.control().snapshot().committed.unwrap();
    let stable = state.configuration.as_ref().unwrap();
    assert_eq!(stable.unit, remove.unit);
    assert_eq!(stable.replicas.0.len(), 2);
    if matches!(
        cut,
        Cut::RetrySubmitted
            | Cut::RetryApplied
            | Cut::UnprovenPair
            | Cut::RetryChain
            | Cut::RetryFull
    ) {
        return Box::pin(interrupted_retry(
            primary, voter, cut, exited, stable, remove, expected,
        ))
        .await;
    }
    let mut reject_changed = matches!(cut, Cut::Unsent | Cut::Received);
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
    .await?;
    assert!(primary
        .owner
        .control()
        .pending_fm_replies()
        .next()
        .unwrap()
        .matches_remove_replica(expected));
    Ok(())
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
    assert!(primary
        .input(remove_replica_message(&changed, &primary.launch.generation).map_err(err)?)
        .await
        .is_err());
    primary
        .expect(RouteEvent::Control(ControlEvent::Closed(primary.fm_id)))
        .await?;
    assert_eq!(primary.owner.pending().actions, before);
    assert!(primary.owner.control().offers().is_empty());
    primary.connect_successor().await?;
    voter.reconnect().await
}

async fn interrupted_retry(
    primary: &mut Participant,
    voter: &mut Participant,
    cut: Cut,
    (closed, old): &(BindingId, Placement),
    stable: &Configuration,
    remove: &RemoveReplica,
    expected: &RemoveReplicaReply,
) -> Result<()> {
    let previous = primary.fm_id;
    let pair_ready = |p: &Participant, v: &Participant| {
        p.owner.inventory_ready()
            && v.owner.inventory_ready()
            && p.owner.pending().actions.len() == 2
    };
    if cut != Cut::UnprovenPair {
        reconcile_survivors(primary, voter, stable).await?;
        let original = primary.owner.pending().actions[0].id;
        primary
            .owner
            .authorize_replay_after_peer_exit(previous, original, *closed, old)?;
        primary
            .input(remove_replica_message(remove, &primary.launch.generation).map_err(err)?)
            .await?;
        if cut == Cut::RetryApplied {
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
    assert!(primary
        .owner
        .control()
        .pending_fm_replies()
        .all(|r| r.matches_remove_replica(expected)));
    reconcile_survivors(primary, voter, stable).await?;
    let fm = primary.fm_id;
    assert!(primary.owner.activate_fm(fm).is_err());
    for id in ids {
        assert!(primary
            .owner
            .authorize_replay_after_peer_exit(fm, id, *closed, old)
            .is_err());
    }
    if cut != Cut::UnprovenPair {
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
    if cut == Cut::UnprovenPair {
        assert!(grant.is_err());
        return Ok(());
    }
    grant?;
    if cut == Cut::RetryApplied {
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
        let interrupt = cut == Cut::RetryFull || (cut == Cut::RetryChain && !full);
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
        assert!(primary
            .owner
            .control()
            .pending_fm_replies()
            .all(|r| r.matches_remove_replica(expected)));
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

async fn reconcile_survivors(
    primary: &mut Participant,
    voter: &mut Participant,
    stable: &Configuration,
) -> Result<()> {
    assert!(primary.owner.inventory_ready() && voter.owner.inventory_ready());
    let leader = primary
        .inventory()
        .await?
        .ok_or("missing Primary inventory")?;
    let secondary = voter.inventory().await?.ok_or("missing voter inventory")?;
    assert!(leader.report_from_primary && !secondary.report_from_primary);
    check_membership(&leader, stable)?;
    check_membership(&secondary, stable)?;
    voter.owner.activate_fm(voter.fm_id)
}

async fn recover_written(
    primary: &mut Participant,
    voter: &mut Participant,
    cut: Cut,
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
    if cut == Cut::Written {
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
