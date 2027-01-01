use super::*;

pub(super) struct Attempt {
    pub idle: Original,
    pub request: AddReplica,
    pub reply: Option<AddReplicaReply>,
    pub expected: RemoveReplicaReply,
}

pub(super) async fn start(
    ledger: &mut Ledger,
    lost: usize,
    primary: &mut Participant,
    voter: &mut Participant,
    executable: &Path,
    stage: Build,
    predecessor: &(BindingId, Placement),
) -> Result<Attempt> {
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
    let copying = stage == Build::Copying;
    if copying {
        fs::write(work.join("local-copy-state.block"), b"hold").map_err(err)?;
    }
    let hold = (stage == Build::Unsent).then_some(ActionKind::AddReplicaReply);
    let reached = |p: &Participant| match stage {
        Build::Copying => work.join("local-copy-state.held").exists(),
        Build::Unsent => p
            .owner
            .control()
            .offers()
            .iter()
            .any(|a| Some(a.kind) == hold),
        Build::Unaccepted | Build::Accepted => !p.traffic.idle_adds.is_empty(),
    };
    let mut tick = Instant::now();
    for attempt in 0..4 {
        primary
            .input(add_replica_message(&build, &launch.generation).map_err(err)?)
            .await?;
        let retry_at = Instant::now() + Duration::from_millis(100);
        idle.drive_until(primary, voter, hold, |_, p| {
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
        retry_build(ledger, leader, &mut tick, &build)?;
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
    let reply = primary.traffic.idle_adds.pop();
    if stage == Build::Unsent {
        assert!(reply.is_none());
        let ready = remote.add_reply().unwrap();
        let mut held = primary.owner.control().pending_fm_replies();
        assert!(held.next().unwrap().matches_add_replica(&ready));
        assert!(held.next().is_none());
    } else {
        assert_eq!(reply, remote.add_reply());
    }
    assert!(primary.traffic.idle_adds.is_empty());
    let mut dropped = opened.replica.clone();
    dropped.state = NativeReplicaState::Dropped;
    let expected = RemoveReplicaReply {
        unit: build.unit.clone(),
        replica: dropped,
        error: 0,
    };
    Ok(Attempt {
        idle,
        request: build,
        reply,
        expected,
    })
}

pub(super) async fn exit(
    ledger: &mut Ledger,
    lost: usize,
    primary: &mut Participant,
    voter: &mut Participant,
    idle: &mut Original,
    survivors: &Configuration,
    disconnect_first: bool,
) -> Result<(BindingId, Placement)> {
    let placement = Placement {
        node: idle.launch.node.clone(),
        replica: idle.launch.replica,
        incarnation: idle.launch.incarnation,
    };
    let (proof, closed) = if disconnect_first {
        let state = primary.owner.control().snapshot().committed.unwrap();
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
            .replace_peer_after_fencing(&placement.node, replacement(&placement))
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
            assert_eq!(&ledger.current_membership()?, survivors);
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
        .replace_peer_after_fencing(&exited.1.node, replacement(&exited.1))
        .is_err());
    assert!(ledger.prepare_node_restart(lost).is_err());
    Ok(exited)
}

pub(super) async fn cancel_copy(
    primary: &mut Participant,
    voter: &mut Participant,
    remove: &RemoveReplica,
) -> Result<()> {
    let work = primary.work();
    primary
        .input(remove_replica_message(remove, &primary.launch.generation).map_err(err)?)
        .await?;
    let retired = work.join("local-copy-state.retired");
    pump(primary, voter, |_, _| {
        fs::read_to_string(&retired).is_ok_and(|s| s == "cancelled")
    })
    .await?;
    assert!(primary.traffic.idle_adds.is_empty());
    assert!(primary.traffic.idle_removals.is_empty());
    let state = primary.owner.control().snapshot().committed.unwrap();
    let pending = state.pending_repair_removal().unwrap();
    assert_eq!(pending.fm_request.as_deref(), Some(remove));
    assert!(pending.result.is_none());
    fs::remove_file(work.join("local-copy-state.block")).map_err(err)?;
    fs::remove_file(work.join("local-copy-state.held")).map_err(err)?;
    fs::remove_file(retired).map_err(err)?;
    Ok(())
}
