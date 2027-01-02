//! Two real application children driven only through the configured control API.
use super::*;
use crate::fm::{Bootstrap, Command, Ledger};
use fube_node::control::{
    controlled::{Admission, BindingId, ControlEvent, RebindPermit},
    dispatch::{ActionKind, Destination, PendingAction},
    ControlledNode,
};
use std::sync::atomic::{AtomicUsize, Ordering};

pub(crate) mod logical;

// Only the next preconfigured successor can advance the round. Ordinary
// control changes source at the accepted update, not at connection time.
struct Authority {
    // Include the original FM and one candidate after the reply FIFO fills.
    sessions: [ra::FmSession; fube_node::control::LogicalNode::MAX_INTERRUPTED_REMOVAL_ACTIONS + 2],
    current: AtomicUsize,
}

impl ra::FmAuthority for Authority {
    fn source(&self) -> NodeInstance {
        self.sessions[self.current.load(Ordering::SeqCst)]
            .source
            .clone()
    }

    fn admit(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
        message: ra::FmMessage,
        state: &ra::GenerationState,
    ) -> ra::Result<()> {
        let allowed = match message {
            ra::FmMessage::GenerationProposal | ra::FmMessage::GenerationUpdate => {
                let current = self.current.load(Ordering::SeqCst);
                self.sessions
                    .iter()
                    .enumerate()
                    .skip(1)
                    .any(|(i, session)| {
                        (i == current || i == current + 1)
                            && source == &session.source
                            && header.number == session.generation
                    })
            }
            _ => source == &self.source() && header.number == state.receive,
        };
        if allowed && !header.for_fm_replica {
            Ok(())
        } else {
            Err(ra::Failure::Admission("ungranted FM"))
        }
    }

    fn generation_updated(&self, source: &NodeInstance, _: &GenerationHeader) {
        let accepted = self
            .sessions
            .iter()
            .position(|s| &s.source == source)
            .unwrap();
        self.current.store(accepted, Ordering::SeqCst);
    }
}

fn successor(launch: &Launch) -> ra::FmSession {
    session_at(launch, 1)
}

fn session_at(launch: &Launch, round: usize) -> ra::FmSession {
    let mut source = launch.fm.clone();
    source.instance += round as u64;
    let mut generation = launch.generation.number.clone();
    generation.generation += round as i64;
    ra::FmSession { source, generation }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Interruption {
    FmPressure,
    Copy,
    BuildReply,
    Activation,
    ActivationPeerLoss,
    End,
    FencedReplacement,
    Replacement,
    Startup,
    Serving,
}

struct Host<O = ControlledNode> {
    launch: Launch,
    owner: O,
    store: Arc<Store>,
    profile: ActualProfile,
    fm: Link,
    local: Link,
    fm_id: BindingId,
    peer: Link,
    peer_id: BindingId,
    extra_peer: Option<(BindingId, Link)>,
    traffic: Traffic,
    creates: usize,
    failed: bool,
}

impl<O> Host<O> {
    async fn attach(
        launch: &Launch,
        peer: Link,
        lease: Option<Duration>,
        idle: bool,
        attach: impl FnOnce(Node, &Link, &Link) -> Result<(O, BindingId, BindingId)>,
    ) -> Result<Self> {
        let (fm, local) = links(launch).await?;
        let authority = Arc::new(Authority {
            sessions: std::array::from_fn(|round| session_at(launch, round)),
            current: AtomicUsize::new(0),
        });
        let (mut node, store) =
            create_node_with_authority(launch, 32, authority, lease, idle).await?;
        let arguments = if idle {
            "--stateful-lifecycle --data-replicator"
        } else {
            "--stateful-primary"
        };
        node.start(
            &launch.package,
            APPLICATION,
            &[("Arguments".into(), arguments.into())],
        )
        .map_err(err)?;
        let profile = actual_profile(&node)?;
        let (owner, fm_id, peer_id) = attach(node, &local, &peer)?;
        Ok(Self {
            launch: launch.clone(),
            owner,
            store,
            profile,
            fm,
            local,
            fm_id,
            peer,
            peer_id,
            extra_peer: None,
            traffic: Traffic::default(),
            creates: 0,
            failed: false,
        })
    }

    fn work(&self) -> std::path::PathBuf {
        self.profile
            .runtime_root
            .join("deployment/HostingLocalStatefulApp_App1/work")
    }
}

fn idle_observation(owner: &ControlledNode) -> Option<crate::status::ProviderObservation> {
    owner
        .application_logs()
        .iter()
        .rev()
        .find_map(|line| line.split_once("LOCAL_IDLE_DATA ").map(|(_, data)| data))
        .and_then(|data| serde_json::from_str(data).ok())
}

impl Host {
    async fn new(launch: &Launch, peer: Link, lease: Option<Duration>) -> Result<Self> {
        Self::attach(
            launch,
            peer,
            lease,
            launch.placement != 1,
            |node, local, peer| {
                let (mut owner, fm_id) =
                    ControlledNode::new(node, launch.ingress()?, NodeDescription::default(), local)
                        .map_err(err)?;
                let peer_id = owner.register_peer(peer.remote(), peer.clone())?;
                Ok((owner, fm_id, peer_id))
            },
        )
        .await
    }

    async fn command(&mut self, message: furpc::Message) -> Result<()> {
        self.fm.send(message).await?;
        self.read_command().await
    }

    async fn read_command(&mut self) -> Result<()> {
        let frame = self
            .local
            .receive(wire::deadline())
            .await?
            .ok_or("missing FM input")?;
        match self.owner.admit_fm(self.fm_id, frame)? {
            Admission::Accepted => Ok(()),
            Admission::Retained(_) => {
                Err("unexpected FM backpressure in single-command fixture".into())
            }
        }
    }

    fn drive(&mut self) -> Result<()> {
        self.owner.drive()?;
        self.owner.collect(Instant::now())?;
        self.owner.advance(Instant::now())?;
        if let Some(error) = self.owner.peer_command_error() {
            return Err(format!("peer command failed: {error}"));
        }
        Ok(())
    }

    async fn event(&mut self) -> Result<ControlEvent> {
        tokio::time::timeout_at(wire::deadline(), self.owner.next_event())
            .await
            .map_err(err)?
    }

    async fn fence_fm(&mut self) -> Result<()> {
        let deadline = wire::deadline();
        while !self.owner.pending().drained {
            if Instant::now() >= deadline {
                return Err(format!(
                    "predecessor did not drain: {:?}",
                    self.owner.pending()
                ));
            }
            self.drive()?;
            tokio::task::yield_now().await;
        }
        self.owner.begin_fm_drain(self.fm_id, wire::deadline())?;
        self.owner.revoke_fm(self.fm_id, wire::deadline())?;
        if self.event().await? != ControlEvent::Closed(self.fm_id) {
            return Err("FM join not observed".into());
        }
        self.fm.close().await
    }

    async fn negotiate(&mut self, permit: RebindPermit) -> Result<()> {
        let previous = self.owner.fm_session();
        let next = successor(&self.launch);
        self.launch.fm = next.source.clone();
        self.launch.generation.number = next.generation.clone();
        let (fm, local) = links(&self.launch).await?;
        self.fm_id = self.owner.rebind_fm(permit, local.clone())?;
        self.fm = fm;
        self.local = local;
        let header = self.launch.generation.clone();
        let fm = self.fm.clone();
        let (reply, result) = tokio::join!(fm.generation_proposal(&header), async {
            self.read_command().await?;
            if self.event().await? != ControlEvent::ProposalApplied
                || self.event().await? != ControlEvent::GenerationReply
            {
                return Err("generation proposal did not complete in order".to_string());
            }
            Ok(())
        });
        result?;
        if reply?.current != next.generation
            || self.owner.fm_session() != previous
            || self.owner.generation_state().send != previous.generation
        {
            return Err("wrong proposed generation".into());
        }
        let mut wrong = header.clone();
        wrong.number.generation += 1;
        if self
            .command(generation_update_message(&GenerationUpdate::default(), &wrong).map_err(err)?)
            .await
            .is_ok()
            || self.owner.fm_session() != previous
        {
            return Err("candidate changed round before update".into());
        }
        self.command(
            generation_update_message(&GenerationUpdate::default(), &header).map_err(err)?,
        )
        .await?;
        if self.owner.fm_session() != next
            || self.owner.generation_state().send == next.generation
            || self.owner.activate_fm(self.fm_id).is_ok()
        {
            return Err("generation update incorrectly completed inventory".into());
        }
        let until = wire::deadline();
        let mut upload = loop {
            self.drive()?;
            tokio::select! {
                result = self.owner.next_event() => return Err(format!("unexpected event before LFUM: {result:?}")),
                frame = fm.receive(until) => break frame?.ok_or("missing LFUM")?,
                _ = tokio::time::sleep(Duration::from_millis(2)) => {}
            }
        };
        let unit = self
            .owner
            .snapshot()
            .committed
            .ok_or("missing replica")?
            .body
            .unit
            .id
            .clone();
        upload
            .reply
            .take()
            .ok_or("missing LFUM context")?
            .lfum_upload(&fm, |body| {
                if body.generation != next.generation
                    || body.units.0.len() != 1
                    || body.units.0[0].unit.id != unit
                {
                    return Err("wrong inventory for new FM".into());
                }
                Ok(header.clone())
            })
            .await?;
        if !matches!(self.event().await?, ControlEvent::Upload(_))
            || self.owner.generation_state().send != next.generation
        {
            return Err("matching upload did not advance send generation".into());
        }
        Ok(())
    }

    fn observed(&self, role: &str, last: i64) -> bool {
        idle_observation(&self.owner).is_some_and(|data| {
            data.details["role"] == role
                && data.details["write"] != "Granted"
                && data.provider.last == last
                && !data.provider.copy_in_progress
                && data.provider.results.get("primary-write") == Some(&1)
        })
    }

    fn callbacks(&self, name: &str) -> usize {
        let marker = format!("LOCAL_CALLBACK {name}");
        self.owner
            .application_logs()
            .iter()
            .filter(|line| line.contains(&marker))
            .count()
    }

    async fn send(&mut self, offer: PendingAction, destination: &mut Host) -> Result<()> {
        let route = match offer.destination {
            Destination::Manager(Owner::Fm) => self.fm_id,
            Destination::Peer(ref target) if target == &destination.launch.node => self.peer_id,
            _ => return Err("unexpected destination".into()),
        };
        self.owner.start_send(offer.id, route, wire::deadline())?;
        let event = self.event().await?;
        if event != ControlEvent::Written(offer.id) {
            return Err(format!("unexpected control completion {event:?}"));
        }
        if route == self.peer_id {
            let frame = destination
                .peer
                .receive(wire::deadline())
                .await?
                .ok_or("missing peer input")?;
            if !matches!(
                destination.owner.admit_peer(destination.peer_id, frame)?,
                Admission::Accepted
            ) {
                return Err("unexpected peer backpressure".into());
            }
            self.creates += usize::from(offer.kind == ActionKind::CreateReplica);
        } else {
            receive_report(&self.launch, &self.fm, &mut self.traffic, wire::deadline()).await?;
            if matches!(
                offer.kind,
                ActionKind::ServiceTypeNotification
                    | ActionKind::ServiceTypeEnabled
                    | ActionKind::ServiceTypeDisabled
            ) {
                self.read_command().await?;
            }
        }
        Ok(())
    }

    async fn cleanup(&mut self) -> Result<()> {
        let until = Instant::now() + Duration::from_secs(12);
        let root = self.owner.local_status().runtime_root.map(Path::to_owned);
        self.owner.begin_shutdown(until);
        if !self.failed
            && self
                .owner
                .snapshot()
                .committed
                .is_some_and(|s| !matches!(s.phase, ra::Phase::Closed | ra::Phase::Closing))
        {
            self.owner.close(ra::CloseMode::Drop)?;
        }
        loop {
            self.owner.drive()?;
            self.owner.collect(Instant::now())?;
            if Instant::now() >= until {
                return Err(format!("cleanup timed out: {:?}", self.owner.pending()));
            }
            if (self.failed
                || self
                    .owner
                    .snapshot()
                    .committed
                    .is_none_or(|s| s.phase == ra::Phase::Closed))
                && self.owner.terminate()?
                && self
                    .owner
                    .try_close_executor(until.saturating_duration_since(Instant::now()))
                    .await?
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        if !self.store.close().await.map_err(err)?.is_clean()
            || !self.owner.cleanup_status().directory_released
            || self.profile.runtime_root.exists()
            || root.is_some_and(|path| path.exists())
            || !self
                .owner
                .process_status()
                .is_some_and(|p| p.reaped && p.group_drained)
        {
            return Err("application or store cleanup not confirmed".into());
        }
        self.owner.retire_peer_link(self.peer_id, until)?;
        if self.event().await? != ControlEvent::Closed(self.peer_id) {
            return Err("peer cleanup did not join its link".into());
        }
        if self.local.is_live() {
            self.owner.revoke_fm(self.fm_id, until)?;
            if self.event().await? != ControlEvent::Closed(self.fm_id) {
                return Err("FM cleanup did not join its link".into());
            }
        }
        self.fm.closed(until).await
    }
}

async fn until(
    primary: &mut Host,
    secondary: &mut Host,
    ready: impl Fn(&Host, &Host) -> bool,
) -> Result<()> {
    let end = Instant::now() + Duration::from_secs(12);
    loop {
        primary.drive()?;
        secondary.drive()?;
        if ready(primary, secondary) {
            return Ok(());
        }
        if Instant::now() >= end {
            return Err(format!(
                "control deadline: {:?} / {:?}",
                primary.owner.pending(),
                secondary.owner.pending()
            ));
        }
        if let Some(offer) = primary.owner.offers().into_iter().next() {
            primary.send(offer, secondary).await?;
        }
        if let Some(offer) = secondary.owner.offers().into_iter().next() {
            secondary.send(offer, primary).await?;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

const PRESSURE_LEASE: Duration = Duration::from_secs(2);

async fn build_under_fm_pressure(
    primary: &mut Host,
    secondary: &mut Host,
    build: &AddReplica,
) -> Result<()> {
    let generation = primary.launch.generation.clone();
    let activate = |sequence| {
        node_activate_request_message(
            &NodeActivationRequest {
                sequence,
                from_fmm: false,
            },
            &generation,
        )
        .map_err(err)
    };
    for sequence in 1..=29 {
        primary.command(activate(sequence)?).await?;
    }
    let end = Instant::now() + Duration::from_secs(12);
    for message in [
        add_replica_message(build, &generation).map_err(err)?,
        activate(30)?,
    ] {
        primary.command(message).await?;
        while primary.owner.pending().executing {
            primary.drive()?;
            if Instant::now() >= end {
                return Err("FM pressure fixture did not settle".into());
            }
            tokio::task::yield_now().await;
        }
    }
    primary.fm.send(activate(31)?).await?;
    let frame = primary
        .local
        .receive(end)
        .await?
        .ok_or("missing FM input")?;
    let Admission::Retained(_input) = primary.owner.admit_fm(primary.fm_id, frame)? else {
        return Err("ordinary FM work consumed completion capacity".into());
    };
    let held: Vec<_> = primary
        .owner
        .pending_fm_replies()
        .map(|r| r.action())
        .collect();
    if held.len() != 30 || held.iter().any(|r| r.kind != ActionKind::NodeActivateReply) {
        return Err("missing held FM responses".into());
    }

    // A successful RAP build after the original lease would expire requires renewal.
    tokio::time::sleep(PRESSURE_LEASE + Duration::from_millis(100)).await;
    loop {
        primary.drive()?;
        secondary.drive()?;
        if let Some(offer) = primary
            .owner
            .offers()
            .into_iter()
            .find(|a| matches!(a.destination, Destination::Peer(_)))
        {
            primary.send(offer, secondary).await?;
        }
        if let Some(offer) = secondary.owner.offers().into_iter().next() {
            secondary.send(offer, primary).await?;
        }
        let replies: Vec<_> = primary.owner.pending_fm_replies().collect();
        if replies.len() > held.len() {
            let result = primary
                .owner
                .snapshot()
                .committed
                .and_then(|s| s.remote_idle(&secondary.launch.node)?.add_reply())
                .ok_or("missing completed build")?;
            if replies.len() != held.len() + 1
                || !replies.iter().take(held.len()).map(|r| r.action()).eq(held)
                || result.error != 0
                || !replies.last().unwrap().matches_add_replica(&result)
                || primary.creates != 1
                || primary.callbacks("build_replica") != 1
                || primary.owner.pending().drained
            {
                return Err("FM pressure lost or duplicated work".into());
            }
            return Ok(());
        }
        if Instant::now() >= end {
            return Err(format!(
                "build stalled behind FM: {:?}",
                primary.owner.pending()
            ));
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn refuse_late_reply(
    primary: &mut Host,
    secondary: &mut Host,
    barrier: &str,
    expected: ActionKind,
) -> Result<()> {
    let work = primary.work();
    let held = work.join(format!("{barrier}.held"));
    until(primary, secondary, |p, _| {
        held.exists() && p.owner.pending().drained
    })
    .await?;
    let state = primary
        .owner
        .snapshot()
        .committed
        .ok_or("missing active Primary")?;
    let pending = match expected {
        ActionKind::AddReplicaReply => state
            .remote_idle(&secondary.launch.node)
            .is_some_and(|r| !r.ready && r.build.as_ref().is_some_and(|b| b.result.is_none())),
        ActionKind::DoReconfigurationReply => state
            .reconfiguration
            .as_ref()
            .is_some_and(|c| c.stage == ra::ConfigurationStage::End),
        _ => false,
    };
    if !pending {
        return Err(format!("wrong native stage at {barrier}"));
    }
    primary.fence_fm().await?;
    let target = successor(&primary.launch);
    if primary
        .owner
        .prepare_fm_rebind(primary.fm_id, target.clone())
        .is_ok()
    {
        return Err("transport drain incorrectly completed a pending callback".into());
    }
    fs::write(
        work.join(format!("{barrier}.release")),
        b"finish original callback",
    )
    .map_err(err)?;
    until(primary, secondary, |p, _| {
        let work = p.owner.pending();
        !work.executing && work.actions.iter().any(|a| a.kind == expected)
    })
    .await?;
    let completed = primary
        .owner
        .snapshot()
        .committed
        .ok_or("lost completed Primary")?;
    let mut replies = primary.owner.pending_fm_replies();
    let reply = replies.next().ok_or("missing offline FM response")?;
    if replies.count() != 0
        || reply.entity() != completed.body.unit.id.guid.0
        || reply.action().kind != expected
    {
        return Err("ambiguous offline FM response".into());
    }
    let successful =
        match expected {
            ActionKind::AddReplicaReply => completed
                .remote_idle(&secondary.launch.node)
                .is_some_and(|r| {
                    r.ready
                        && r.add_reply()
                            .is_some_and(|body| body.error == 0 && reply.matches_add_replica(&body))
                }),
            ActionKind::DoReconfigurationReply => {
                completed.configuration.as_ref().is_some_and(|c| {
                    reply.matches_reconfiguration(&ConfigurationReply {
                        unit: c.unit.clone(),
                        replicas: c.replicas.clone(),
                        error: 0,
                    })
                }) && completed
                    .reconfiguration
                    .as_ref()
                    .is_some_and(|c| c.stage == ra::ConfigurationStage::Complete && c.error == 0)
            }
            _ => false,
        };
    let retained = primary.owner.pending().actions;
    if !successful
        || primary
            .owner
            .prepare_fm_rebind(primary.fm_id, target)
            .is_ok()
        || primary.owner.pending().actions != retained
        || !primary.owner.offers().is_empty()
    {
        return Err(format!("late {expected:?} lost or retargeted"));
    }
    Ok(())
}

async fn handover(
    primary: &mut Host,
    secondary: &mut Host,
    interruption: Interruption,
) -> Result<()> {
    let old = primary.fm_id;
    primary.fence_fm().await?;
    let mut permit = primary
        .owner
        .prepare_fm_rebind(old, successor(&primary.launch))?;
    if interruption != Interruption::BuildReply {
        // Deliver the old-generation peer reply only after the initial drain.
        let ack = secondary
            .owner
            .offers()
            .into_iter()
            .find(|a| a.kind == ActionKind::ActivateReply)
            .ok_or("lost deferred activation reply")?;
        secondary.send(ack, primary).await?;
        if interruption == Interruption::ActivationPeerLoss {
            primary
                .owner
                .retire_peer_link(primary.peer_id, wire::deadline())?;
            secondary
                .owner
                .retire_peer_link(secondary.peer_id, wire::deadline())?;
            if primary.owner.pending().held_replies != 1
                || primary.event().await? != ControlEvent::Closed(primary.peer_id)
                || secondary.event().await? != ControlEvent::Closed(secondary.peer_id)
                || primary.owner.pending().held_replies != 0
                || !primary.owner.snapshot().committed.is_some_and(|s| {
                    s.reconfiguration.as_ref().is_some_and(|c| {
                        c.stage == ra::ConfigurationStage::Activate && c.activated.is_empty()
                    })
                })
            {
                return Err("peer join lost the fence or manufactured activation".into());
            }
            let (source, target) = peer_links(&primary.launch, &secondary.launch).await?;
            primary.peer_id = primary
                .owner
                .register_peer(source.remote(), source.clone())?;
            secondary.peer_id = secondary
                .owner
                .register_peer(target.remote(), target.clone())?;
            primary.peer = source;
            secondary.peer = target;
        } else {
            // Reject a failed connection without consuming the held peer result.
            if primary
                .owner
                .rebind_fm(permit, primary.local.clone())
                .is_ok()
                || primary.owner.pending().held_replies != 1
            {
                return Err("failed FM installation lost its activation hold".into());
            }
            permit = primary
                .owner
                .prepare_fm_rebind(old, successor(&primary.launch))?;
        }
    }
    secondary.fence_fm().await?;
    let secondary_permit = secondary
        .owner
        .prepare_fm_rebind(secondary.fm_id, successor(&secondary.launch))?;
    secondary.negotiate(secondary_permit).await?;
    secondary.owner.activate_fm(secondary.fm_id)?;
    primary.negotiate(permit).await
}

async fn exercise(
    primary: &mut Host,
    secondary: &mut Host,
    interruption: Interruption,
) -> Result<()> {
    let mut ledger = Ledger::new([primary.launch.clone(), secondary.launch.clone()]);
    for (placement, host) in ledger.placements.iter_mut().zip([&*primary, &*secondary]) {
        placement.bootstrap = Bootstrap::Metadata;
        placement.admit_profile(host.profile.clone())?;
    }
    ledger.accept(Command {
        op: "primary".into(),
        action: "create".into(),
        node: Some(1),
        ..Command::default()
    })?;
    let mut generation = primary.launch.generation.clone();
    let body = add_body(&primary.launch, &primary.profile);
    primary
        .command(add_primary_message(&body, &generation).map_err(err)?)
        .await?;
    until(primary, secondary, |p, _| {
        p.traffic.added && p.owner.pending().drained
    })
    .await?;
    let reply = primary
        .traffic
        .add_reply
        .take()
        .ok_or("missing Primary reply")?;
    if !primary.owner.local_status().package_registered
        || primary.owner.local_status().runtime_root != Some(primary.profile.runtime_root.as_path())
        || primary.owner.local_status().host_replacement_count != 0
        || primary
            .owner
            .try_close_executor(Duration::from_secs(1))
            .await?
    {
        return Err("live Primary lost registration or allowed premature executor close".into());
    }
    let endpoint = reply.replica.service_endpoint.clone();
    ledger.reply(0, reply, false)?;
    let ready = wire::deadline();
    while !data_request(&endpoint, b"read\n").await?.starts_with("OK ") {
        if Instant::now() >= ready {
            return Err("Primary did not become ready".into());
        }
        primary.drive()?;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    if !data_request(&endpoint, b"write\n")
        .await?
        .contains("committed=1")
    {
        return Err("failed to seed nonempty state".into());
    }

    if interruption == Interruption::Serving {
        primary.failed = true;
        primary.owner.fence_failure();
        if primary.owner.with_generation_state(|_| Ok(())).is_ok()
            || primary.owner.cleanup_status().directory_released
            || primary
                .owner
                .try_close_executor(Duration::from_secs(1))
                .await?
        {
            return Err("fencing kept admission live or fabricated cleanup".into());
        }
        return Ok(());
    }
    let build = ledger.request_idle(Instant::now())?;
    if interruption == Interruption::FmPressure {
        return build_under_fm_pressure(primary, secondary, &build).await;
    }
    if interruption == Interruption::Copy {
        fs::write(primary.work().join("local-copy-state.block"), b"hold copy").map_err(err)?;
        primary
            .command(add_replica_message(&build, &generation).map_err(err)?)
            .await?;
        return refuse_late_reply(
            primary,
            secondary,
            "local-copy-state",
            ActionKind::AddReplicaReply,
        )
        .await;
    }
    // The first result is written but withheld from the FM ledger. Retry the
    // committed intent and check the application, not just the peer wire count.
    for count in 1..=2 {
        let recovering = count == 2 && interruption == Interruption::BuildReply;
        if recovering {
            until(primary, secondary, |p, s| {
                p.owner.pending().drained && s.owner.pending().drained
            })
            .await?;
            handover(primary, secondary, interruption).await?;
            generation = primary.launch.generation.clone();
            let mut changed = build.clone();
            changed.replica.instance += 1;
            if primary
                .command(add_replica_message(&changed, &generation).map_err(err)?)
                .await
                .is_ok()
            {
                return Err("successor adopted a different build".into());
            }
        }
        primary
            .command(add_replica_message(&build, &generation).map_err(err)?)
            .await?;
        if recovering {
            primary.owner.activate_fm(primary.fm_id)?;
        }
        until(primary, secondary, |p, s| {
            p.traffic.idle_adds.len() == count && s.observed("IdleSecondary", 1)
        })
        .await?;
    }
    let replies = &primary.traffic.idle_adds;
    if replies[0] != replies[1]
        || replies[0].error != 0
        || primary.creates != 1
        || primary.callbacks("build_replica") != 1
    {
        return Err("lost build reply did not replay the original ready Idle".into());
    }
    ledger.idle_reply(0, replies[1].clone())?;
    let request = ledger.request_configuration(Instant::now())?;
    if interruption == Interruption::End {
        fs::write(
            primary.work().join("local-current-configuration.block"),
            b"hold End",
        )
        .map_err(err)?;
    }
    primary
        .command(do_reconfiguration_message(&request, &generation).map_err(err)?)
        .await?;
    if interruption == Interruption::End {
        return refuse_late_reply(
            primary,
            secondary,
            "local-current-configuration",
            ActionKind::DoReconfigurationReply,
        )
        .await;
    }
    if matches!(
        interruption,
        Interruption::Activation | Interruption::ActivationPeerLoss
    ) {
        until(primary, secondary, |_, s| {
            s.owner
                .offers()
                .iter()
                .any(|a| a.kind == ActionKind::ActivateReply)
        })
        .await?;

        handover(primary, secondary, interruption).await?;
        generation = primary.launch.generation.clone();
        let mut changed = request.clone();
        changed.configuration.replicas.0[1].instance += 1;
        if primary
            .command(do_reconfiguration_message(&changed, &generation).map_err(err)?)
            .await
            .is_ok()
            || primary.owner.activate_fm(primary.fm_id).is_ok()
            || primary.owner.pending().held_replies
                != usize::from(interruption == Interruption::Activation)
        {
            return Err("nonmatching replay released activation".into());
        }
        primary
            .command(do_reconfiguration_message(&request, &generation).map_err(err)?)
            .await?;
        primary.owner.activate_fm(primary.fm_id)?;
    }
    until(primary, secondary, |p, _| p.traffic.configuration.is_some()).await?;
    ledger.configuration_reply(0, primary.traffic.configuration.take().unwrap())?;
    if ledger.configuration_status()["ready"] != true
        || primary.owner.pending().held_replies != 0
        || !data_request(&endpoint, b"write-more\n")
            .await?
            .contains("committed=2")
    {
        return Err("replication did not resume after activation replay".into());
    }
    until(primary, secondary, |_, s| s.observed("ActiveSecondary", 2)).await?;
    if primary.callbacks("open") != 1
        || secondary.callbacks("open") != 1
        || secondary.callbacks("role ActiveSecondary") != 1
    {
        return Err("application reopened or reactivated during replay".into());
    }
    if matches!(
        interruption,
        Interruption::FencedReplacement | Interruption::Replacement
    ) {
        replace_secondary(
            primary,
            secondary,
            build,
            interruption == Interruption::FencedReplacement,
        )
        .await?;
    }
    Ok(())
}

async fn replace_secondary(
    primary: &mut Host,
    secondary: &mut Host,
    mut build: AddReplica,
    fence: bool,
) -> Result<()> {
    let old = &secondary.profile;
    old.observe_live(std::process::id())?;
    if !std::process::Command::new("kill")
        .args(["-KILL", &old.app_pid.to_string()])
        .status()
        .map_err(err)?
        .success()
    {
        return Err("could not stop the original Secondary".into());
    }
    until(primary, secondary, |_, s| !s.traffic.reports.is_empty()).await?;
    let lost = secondary
        .owner
        .snapshot()
        .committed
        .ok_or("missing lost Secondary")?;
    let report = &secondary.traffic.reports[0];
    if !lost.peer_host_loss() || report.dropped.0.len() != 1 {
        return Err("missing Secondary host-loss report".into());
    }
    let generation = secondary.launch.generation.clone();
    let ack = ReplicaUp {
        replicas: report.dropped.clone(),
        ..ReplicaUp::default()
    };
    secondary
        .command(replica_up_reply_message(&ack, &generation).map_err(err)?)
        .await?;
    until(primary, secondary, |_, s| s.owner.pending().drained).await?;
    let delete = DeleteReplica::new((*lost.body).clone(), false);
    secondary
        .command(delete_replica_message(&delete, &generation).map_err(err)?)
        .await?;
    until(primary, secondary, |_, s| {
        s.traffic.removed && s.owner.pending().drained
    })
    .await?;

    let next = build
        .replica
        .id
        .max(build.replica.instance)
        .max(primary.launch.replica)
        + 1;
    build.replica.id = next;
    build.replica.instance = next;
    build.service = lost.body.service.clone();
    build.unit = lost.body.unit.clone();
    build.unit.previous = Epoch::default();
    build.unit.current.configuration += 1;
    let history = lost
        .peer_creation
        .as_ref()
        .ok_or("missing peer history")?
        .deactivation
        .clone();
    let create = CreateReplica::new(build, history);
    primary
        .peer
        .send(create_replica_message(&create, &generation).map_err(err)?)
        .await?;
    let frame = secondary
        .peer
        .receive(wire::deadline())
        .await?
        .ok_or("missing replacement")?;
    if !matches!(
        secondary.owner.admit_peer(secondary.peer_id, frame)?,
        Admission::Accepted
    ) {
        return Err("replacement not accepted before fence".into());
    }
    if fence {
        secondary.failed = true;
        secondary.owner.fence_failure();
        secondary.owner.fence_failure();
    }
    let until = wire::deadline();
    loop {
        if fence {
            secondary.owner.terminate()?;
        }
        secondary.owner.drive()?;
        secondary.owner.collect(Instant::now())?;
        let status = secondary.owner.local_status();
        let state = secondary
            .owner
            .snapshot()
            .committed
            .ok_or("lost replacement state")?;
        if fence {
            if status.host_replacement_count != 0
                || !status.host_replacements.is_empty()
                || secondary
                    .owner
                    .process_status()
                    .is_none_or(|p| p.pid != secondary.profile.app_pid)
            {
                return Err("cleanup launched a fenced successor".into());
            }
            if !secondary.owner.pending().executing
                && state.body.replica.id == next
                && state.phase == ra::Phase::Opening
                && state.registration_lookups.is_empty()
                && state.usage.is_none()
                && state.runtime.is_none()
            {
                return Ok(());
            }
        } else if state.body.replica.id == next && state.phase == ra::Phase::Ready {
            let [receipt] = status.host_replacements else {
                return Err("missing replacement receipt".into());
            };
            if status.host_replacement_count != 1
                || !status.package_registered
                || receipt.old_app_pid != secondary.profile.app_pid
                || !receipt.old_app_reaped
                || !receipt.old_group_drained
                || !receipt.old_root_removed
                || receipt.old_runtime_root != secondary.profile.runtime_root
                || status.runtime_root != Some(receipt.runtime_root.as_path())
                || secondary
                    .owner
                    .process_status()
                    .is_none_or(|p| p.pid != receipt.app_pid)
            {
                return Err("replacement did not preserve physical evidence".into());
            }
            return Ok(());
        }
        if Instant::now() >= until {
            return Err(format!(
                "replacement deadline: {:?}, {:?}, {:?}",
                state.phase,
                secondary.owner.peer_command_error(),
                secondary.owner.pending()
            ));
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn attach_before_start(launch: &Launch, fail_early: bool) -> Result<()> {
    let (fm, local) = links(launch).await?;
    let (node, store) = create_node(launch).await?;
    let (mut owner, id) =
        ControlledNode::new(node, launch.ingress()?, NodeDescription::default(), &local)
            .map_err(err)?;
    assert!(owner.local_status().runtime_root.is_none());
    assert!(!owner.local_status().package_registered);
    let arguments = if fail_early {
        "--stateful-primary --block-registration"
    } else {
        "--stateful-lifecycle --data-replicator"
    };
    owner.start(
        &launch.package,
        APPLICATION,
        &[("Arguments".into(), arguments.into())],
    )?;
    let root = owner
        .local_status()
        .runtime_root
        .ok_or("missing acquired root")?
        .to_owned();
    assert!(root.is_dir() && root.starts_with(launch.directory.join("hosting")));
    assert!(!owner.local_status().package_registered);
    assert!(!owner.try_close_executor(Duration::from_secs(1)).await?);
    let until = wire::deadline();
    if fail_early {
        owner.fence_failure();
        assert!(owner.start(&launch.package, APPLICATION, &[]).is_err());
    } else {
        while !owner.local_status().package_registered {
            owner.drive()?;
            owner.collect(Instant::now())?;
            assert!(Instant::now() < until);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    owner.begin_shutdown(until);
    loop {
        owner.drive()?;
        owner.collect(Instant::now())?;
        assert!(Instant::now() < until);
        if owner.terminate()?
            && owner
                .try_close_executor(until.saturating_duration_since(Instant::now()))
                .await?
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(owner.cleanup_status().directory_released && !root.exists());
    assert!(owner
        .process_status()
        .is_some_and(|p| p.reaped && p.group_drained));
    assert_eq!(owner.local_status().host_replacement_count, 0);
    assert!(owner.local_status().host_replacements.is_empty());
    owner.revoke_fm(id, until)?;
    assert_eq!(
        tokio::time::timeout_at(until, owner.next_event())
            .await
            .map_err(err)??,
        ControlEvent::Closed(id)
    );
    fm.closed(until).await?;
    assert!(store.close().await.map_err(err)?.is_clean());
    Ok(())
}

async fn peer_links(primary: &Launch, secondary: &Launch) -> Result<(Link, Link)> {
    let listener = TcpListener::bind("127.0.0.1:0").await.map_err(err)?;
    let address = listener.local_addr().map_err(err)?;
    let peer = primary
        .peers
        .iter()
        .find(|p| p.node == secondary.node)
        .ok_or("missing destination")?;
    let origin = secondary
        .peers
        .iter()
        .find(|p| p.node == primary.node)
        .ok_or("missing source")?;
    let (source, target) = tokio::join!(dial_peer_to(primary, peer, address), async {
        let (stream, _) = listener.accept().await.map_err(err)?;
        accept_peer_from(secondary, origin, stream).await
    });
    Ok((source?, target?))
}

pub(crate) async fn run(launches: &[Launch; 2], interruption: Interruption) -> Result<()> {
    if interruption == Interruption::Startup {
        attach_before_start(&launches[0], true).await?;
        return attach_before_start(&launches[1], false).await;
    }
    let (source, target) = peer_links(&launches[0], &launches[1]).await?;
    let lease = (interruption == Interruption::FmPressure).then_some(PRESSURE_LEASE);
    let mut primary = Host::new(&launches[0], source, lease).await?;
    let mut secondary = match Host::new(&launches[1], target, None).await {
        Ok(host) => host,
        Err(error) => {
            primary.cleanup().await?;
            return Err(error);
        }
    };
    let result = exercise(&mut primary, &mut secondary, interruption).await;
    if result.is_err() {
        for name in ["local-copy-state", "local-current-configuration"] {
            let _ = fs::write(primary.work().join(format!("{name}.release")), b"cleanup");
        }
    }
    let (first, second) = tokio::join!(primary.cleanup(), secondary.cleanup());
    result.and(first).and(second)
}
