//! R12-R26: replacements exit before admission. Keep the two
//! voters through explicit removal and reassignment, with or without FM loss.
use super::*;

mod build;
mod takeover;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Build {
    Copying,
    Unsent,
    Unaccepted,
    Accepted,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Interruption {
    None,
    Disconnected,
    BeforeRemoval,
    BeforeAndDuringRemoval,
    HeldAdd(HeldAdd),
    DuringRemoval(Removal),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HeldAdd {
    InDrop,
    Removed,
    Revoked,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Removal {
    Cancelled,
    Removing,
    Unsent,
    Written,
    Received,
    Retry(Retry),
    ErrorBeforeProposal,
    ErrorAfterProposal,
}

impl Removal {
    fn fails(self) -> bool {
        matches!(self, Self::ErrorBeforeProposal | Self::ErrorAfterProposal)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Retry {
    Submitted,
    Applied,
    UnprovenPair,
    Chain,
    Full,
}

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
    BeforeRemovalUnsent,
    UnsentAddInDrop,
    InterruptedUnsentAdd,
    BeforeRemovalCopy,
    CopyThenInDrop,
    FrozenInBuild,
    FrozenReady,
}

impl Cut {
    fn scenario(self) -> (Build, Interruption) {
        use self::Interruption::{BeforeRemoval, Disconnected, DuringRemoval};
        use Build::{Accepted, Copying, Unaccepted};
        match self {
            Self::Copy => (Copying, Interruption::None),
            Self::Unaccepted => (Unaccepted, Interruption::None),
            Self::Ready => (Accepted, Interruption::None),
            Self::DisconnectedCopy => (Copying, Disconnected),
            Self::DisconnectedReady => (Accepted, Disconnected),
            Self::BeforeRemovalUnaccepted => (Unaccepted, BeforeRemoval),
            Self::BeforeRemovalReady => (Accepted, BeforeRemoval),
            Self::BeforeRemovalUnsent => (Build::Unsent, Interruption::HeldAdd(HeldAdd::Removed)),
            Self::UnsentAddInDrop => (Build::Unsent, Interruption::HeldAdd(HeldAdd::InDrop)),
            Self::InterruptedUnsentAdd => (Build::Unsent, Interruption::HeldAdd(HeldAdd::Revoked)),
            Self::BeforeRemovalCopy => (Copying, BeforeRemoval),
            Self::CopyThenInDrop => (Copying, Interruption::BeforeAndDuringRemoval),
            Self::FrozenInBuild => (Unaccepted, DuringRemoval(Removal::Removing)),
            Self::FrozenReady => (Accepted, DuringRemoval(Removal::Unsent)),
            Self::Cancelled => (Copying, DuringRemoval(Removal::Cancelled)),
            Self::Removing => (Unaccepted, DuringRemoval(Removal::Removing)),
            Self::Unsent => (Accepted, DuringRemoval(Removal::Unsent)),
            Self::Written => (Unaccepted, DuringRemoval(Removal::Written)),
            Self::Received => (Accepted, DuringRemoval(Removal::Received)),
            Self::RetrySubmitted => (Unaccepted, DuringRemoval(Removal::Retry(Retry::Submitted))),
            Self::RetryApplied => (Accepted, DuringRemoval(Removal::Retry(Retry::Applied))),
            Self::UnprovenPair => (
                Unaccepted,
                DuringRemoval(Removal::Retry(Retry::UnprovenPair)),
            ),
            Self::RetryChain => (Accepted, DuringRemoval(Removal::Retry(Retry::Chain))),
            Self::RetryFull => (Unaccepted, DuringRemoval(Removal::Retry(Retry::Full))),
            Self::FailedRemoval => (Unaccepted, DuringRemoval(Removal::ErrorBeforeProposal)),
            Self::LateRemovalError => (Accepted, DuringRemoval(Removal::ErrorAfterProposal)),
        }
    }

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
    let (stage, interruption) = cut.scenario();
    let survivors = ledger.current_membership()?;
    let leader = usize::from(primary.launch.placement - 1);
    let build::Attempt {
        mut idle,
        request,
        reply,
        expected,
    } = build::start(ledger, lost, primary, voter, executable, stage, predecessor).await?;
    if stage == Build::Accepted {
        ledger.idle_reply(leader, reply.clone().unwrap())?;
    }
    let repair = ledger.repair.as_ref().unwrap();
    assert!(!repair.unknown && !repair.build.cancelled && repair.configuration.is_none());
    let before_removal = matches!(
        interruption,
        Interruption::BeforeRemoval
            | Interruption::BeforeAndDuringRemoval
            | Interruption::HeldAdd(_)
    );
    if !before_removal {
        cancel_build(ledger)?;
    }
    assert_eq!(ledger.current_membership()?, survivors);

    let exited = build::exit(
        ledger,
        lost,
        primary,
        voter,
        &mut idle,
        &survivors,
        interruption == Interruption::Disconnected,
    )
    .await?;
    if before_removal {
        assert!(!ledger.repair.as_ref().unwrap().build.cancelled);
        assert!(ledger.start_repair_configuration(Instant::now())?.is_none());
        assert!(ledger
            .idle_retry(leader, Instant::now() + Duration::from_secs(11))
            .is_none());
        Box::pin(takeover::recover_before_removal(
            primary, voter, &exited, &survivors, &request, stage,
        ))
        .await?;
        assert!(ledger.prepare_node_restart(lost).is_err());
    }
    let mut remove = removal_request(ledger, leader, stage, &request, reply)?;
    // An embedding FM can have frozen its request before recording NodeDown.
    if matches!(cut, Cut::FrozenInBuild | Cut::FrozenReady) {
        remove.replica = ledger
            .repair
            .as_ref()
            .unwrap()
            .idle_description()
            .unwrap()
            .clone();
    }
    let echo = removal_echo(&remove);
    assert_ne!(expected, echo);
    let mut final_reply = &expected;
    if before_removal && stage != Build::Unsent {
        cancel_build(ledger)?;
    }
    if stage == Build::Copying {
        build::cancel_copy(primary, voter, &remove).await?;
    }
    if let Interruption::HeldAdd(point) = interruption {
        if point == HeldAdd::Revoked {
            final_reply = &echo;
        }
        let late = Box::pin(takeover::remove_exited_add(
            primary, voter, &exited, &survivors, &request, &remove, point,
        ))
        .await?;
        // Model a delayed copy of the old success. NodeDown alone must
        // prevent admission, independently of the fixture's cancellation.
        assert!(!ledger.repair.as_ref().unwrap().build.cancelled);
        ledger.idle_reply(leader, late)?;
        assert!(ledger.repair.as_ref().unwrap().build.reply.is_none());
        assert!(ledger.start_repair_configuration(Instant::now())?.is_none());
        assert_eq!(pending_drop(ledger, &request)?, remove.replica);
        assert_eq!(ledger.current_membership()?, survivors);
        cancel_build(ledger)?;
    } else if interruption == Interruption::BeforeAndDuringRemoval {
        Box::pin(takeover::retry_in_drop(
            primary, voter, &survivors, &exited, &remove,
        ))
        .await?;
        assert_eq!(pending_drop(ledger, &request)?, remove.replica);
        assert!(ledger.prepare_node_restart(lost).is_err());
    } else if let Interruption::DuringRemoval(point) = interruption {
        if point == Removal::Cancelled || point.fails() {
            Box::pin(takeover::retry_pending_drop(
                primary, voter, &survivors, &exited, &remove, point,
            ))
            .await?;
            assert_eq!(pending_drop(ledger, &request)?, remove.replica);
        } else {
            final_reply = &echo;
            Box::pin(takeover::recover_removal(
                primary,
                voter,
                point,
                &exited,
                predecessor,
                &remove,
                &expected,
            ))
            .await?;
        }
        assert!(ledger.prepare_node_restart(lost).is_err());
        if cut.blocks_replacement() {
            assert!(primary.traffic.idle_removals.is_empty());
            assert_eq!(ledger.current_membership()?, survivors);
            return Ok(exited);
        }
    } else {
        // Lose the first success and retry on the same FM session.
        let generation = primary.launch.generation.clone();
        let message = || remove_replica_message(&remove, &generation).map_err(err);
        primary.input(message()?).await?;
        receive_removal(ledger, lost, primary, voter, &expected).await?;
        primary.input(message()?).await?;
        final_reply = &echo;
    }
    let received = receive_removal(ledger, lost, primary, voter, final_reply).await?;
    accept_removal(ledger, &remove, &received)?;
    assert_eq!(ledger.current_membership()?, survivors);
    if let Interruption::DuringRemoval(point) = interruption {
        clear_barriers(&primary.work(), point)?;
    } else if interruption == Interruption::HeldAdd(HeldAdd::InDrop) {
        clear_barriers(&primary.work(), Removal::Removing)?;
    } else if interruption == Interruption::BeforeAndDuringRemoval {
        clear_barriers(&primary.work(), Removal::ErrorBeforeProposal)?;
    }
    Ok(exited)
}

// The volatile process fixture scripts FM cancellation and acceptance, not
// the SQLite restart ledger's cancellation protocol.
fn cancel_build(ledger: &mut Ledger) -> Result<()> {
    ledger.repair.as_mut().unwrap().build.cancelled = true;
    assert!(ledger.start_repair_configuration(Instant::now())?.is_none());
    Ok(())
}

fn pending_drop(ledger: &Ledger, build: &AddReplica) -> Result<Replica> {
    let record = ledger
        .catalog
        .replica(&build.unit.id, &build.replica.node)
        .ok_or("missing fenced repair Idle")?;
    let mut down = ledger
        .repair
        .as_ref()
        .unwrap()
        .idle_description()
        .ok_or("missing FM Idle descriptor")?
        .clone();
    down.up = false;
    down.state = NativeReplicaState::Dropped;
    down.current_role = NativeReplicaRole::None;
    assert_eq!(record.description, down);
    assert!(record.flags.pending_remove);
    Ok(record.description.clone())
}

fn removal_request(
    ledger: &mut Ledger,
    leader: usize,
    stage: Build,
    build: &AddReplica,
    reply: Option<AddReplicaReply>,
) -> Result<RemoveReplica> {
    match stage {
        Build::Copying | Build::Unsent => assert!(reply.is_none()),
        Build::Unaccepted => {
            ledger.idle_reply(leader, reply.unwrap())?;
            assert!(ledger.repair.as_ref().unwrap().build.reply.is_none());
        }
        Build::Accepted => assert_eq!(ledger.repair.as_ref().unwrap().build.reply, reply),
    }
    assert!(ledger.start_repair_configuration(Instant::now())?.is_none());
    let repair = ledger.repair.as_ref().unwrap();
    assert!(!repair.unknown && repair.configuration.is_none());
    let mut remove = repair.build.body.clone();
    remove.replica = pending_drop(ledger, build)?;
    Ok(remove)
}

fn removal_echo(request: &RemoveReplica) -> RemoveReplicaReply {
    RemoveReplicaReply {
        unit: request.unit.clone(),
        replica: request.replica.clone(),
        error: 0,
    }
}

async fn receive_removal(
    ledger: &mut Ledger,
    lost: usize,
    primary: &mut Participant,
    voter: &mut Participant,
    expected: &RemoveReplicaReply,
) -> Result<RemoveReplicaReply> {
    pump(primary, voter, |p, _| !p.traffic.idle_removals.is_empty()).await?;
    let reply = primary.traffic.idle_removals.remove(0);
    assert_eq!(&reply, expected);
    assert!(primary.traffic.idle_adds.is_empty());
    assert!(ledger.prepare_node_restart(lost).is_err());
    Ok(reply)
}

fn accept_removal(
    ledger: &mut Ledger,
    request: &RemoveReplica,
    reply: &RemoveReplicaReply,
) -> Result<()> {
    assert!(ledger.matches_pending_removal(request, reply));
    ledger
        .catalog
        .edit_replica(&reply.unit.id, &reply.replica.node, |record| {
            assert!(record.flags.pending_remove && !record.description.up);
            assert_eq!(record.description.state, NativeReplicaState::Dropped);
            record.flags.pending_remove = false;
        })?;
    assert!(!ledger.matches_pending_removal(request, reply));
    ledger.repair_history.push(ledger.repair.take().unwrap());
    Ok(())
}

fn clear_barriers(work: &Path, cut: Removal) -> Result<()> {
    let barriers: &[&str] = match cut {
        Removal::Removing => &[".block", ".held", ".release"],
        point if point.fails() => &[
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
    Ok(())
}
