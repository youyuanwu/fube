//! R12: the first replacement exits before admission. Keep the two voters
//! and the same logical FM session through explicit removal and reassignment.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cut {
    Copy,
    Unaccepted,
    Ready,
}

pub(super) async fn exercise(
    ledger: &mut Ledger,
    lost: usize,
    primary: &mut Participant,
    voter: &mut Participant,
    executable: &Path,
    cut: Cut,
) -> Result<()> {
    let survivors = ledger.current_membership()?;
    let leader = usize::from(primary.launch.placement - 1);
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
    let work = primary.work();
    if cut == Cut::Copy {
        fs::write(work.join("local-copy-state.block"), b"hold").map_err(err)?;
    }
    let reached = |p: &Participant| match cut {
        Cut::Copy => work.join("local-copy-state.held").exists(),
        _ => !p.traffic.idle_adds.is_empty(),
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
    let remote = state
        .remote_idle(&launch.node)
        .ok_or("missing repair Idle")?;
    let opened = remote.reply.as_ref().ok_or("missing peer Open")?;
    assert_eq!(opened.error, 0);
    assert_eq!(remote.ready, cut != Cut::Copy);
    let mut late = primary.traffic.idle_adds.pop();
    assert_eq!(late, remote.add_reply());
    assert!(primary.traffic.idle_adds.is_empty());
    if cut == Cut::Ready {
        ledger.idle_reply(leader, late.take().unwrap())?;
    }
    let repair = ledger.repair.as_mut().unwrap();
    assert!(!repair.unknown && repair.configuration.is_none());
    let mut remove = build.clone();
    if let Some(ready) = &repair.build.reply {
        remove.replica = ready.replica.clone();
    }
    assert_eq!(
        remove.replica.state == NativeReplicaState::Ready,
        cut == Cut::Ready
    );
    repair.build.cancelled = true;
    assert!(ledger.start_repair_configuration(Instant::now())?.is_none());
    assert_eq!(ledger.current_membership()?, survivors);

    let proof = idle.kill().await?;
    primary.close_extra().await?;
    voter.close_extra().await?;
    ledger.record_node_down(lost, proof)?;
    let previous = Placement {
        node: launch.node.clone(),
        replica: launch.replica,
        incarnation: launch.incarnation,
    };
    assert!(primary
        .owner
        .replace_peer_after_fencing(&launch.node, replacement(&previous))
        .is_err());
    assert!(ledger.prepare_node_restart(lost).is_err());
    if let Some(reply) = late {
        ledger.idle_reply(leader, reply)?;
        assert!(ledger.repair.as_ref().unwrap().build.reply.is_none());
    }
    let message = || remove_replica_message(&remove, &launch.generation).map_err(err);
    if cut == Cut::Copy {
        primary.input(message()?).await?;
        let retired = work.join("local-copy-state.retired");
        pump(primary, voter, |_, _| {
            fs::read_to_string(&retired).is_ok_and(|s| s == "cancelled")
        })
        .await?;
        assert!(primary.traffic.idle_adds.is_empty());
        fs::remove_file(work.join("local-copy-state.block")).map_err(err)?;
    }
    let mut dropped = opened.replica.clone();
    dropped.state = NativeReplicaState::Dropped;
    let expected = RemoveReplicaReply {
        unit: build.unit,
        replica: dropped,
        error: 0,
    };
    // Discard the first success. RA completion cannot authorize allocation
    // until this scripted FM accepts the matching replay.
    for _ in 0..2 {
        primary.input(message()?).await?;
        pump(primary, voter, |p, _| !p.traffic.idle_removals.is_empty()).await?;
        assert_eq!(primary.traffic.idle_removals.remove(0), expected);
        assert!(primary.traffic.idle_adds.is_empty());
        assert!(ledger.prepare_node_restart(lost).is_err());
    }
    ledger
        .catalog
        .dropped(&expected.unit.id, &expected.replica.node)?;
    ledger.repair_history.push(ledger.repair.take().unwrap());
    assert_eq!(ledger.current_membership()?, survivors);
    Ok(())
}
