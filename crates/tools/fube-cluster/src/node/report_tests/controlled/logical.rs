use super::*;
use fube_node::control::{
    controlled::{PeerReplacementError, RouteEvent, RoutePhase},
    ingress::Placement,
    LogicalNode,
};

type Participant = Host<LogicalNode>;

pub(crate) mod process;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Loss {
    Copy,
    Unsent,
    Admission,
    Retirement,
    Promotion,
    Peer(ActionKind, bool),
    PrimaryExit,
    SecondaryExit,
    SurvivorBeforeRetry,
    SurvivorRebound,
    Redirect(process::Redirect),
    Refuse(Refusal),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    ChangedInstance,
    Duplicate,
    Revoked,
    Ambiguous,
    ReplaceReadyIdle,
}

impl Participant {
    async fn logical(launch: &Launch, peer: Link) -> Result<Self> {
        Self::attach_logical(launch, peer, launch.placement != 1).await
    }

    async fn attach_logical(launch: &Launch, peer: Link, idle: bool) -> Result<Self> {
        Self::attach(launch, peer, None, idle, |node, local, peer| {
            let (mut owner, id) = LogicalNode::new(
                node,
                launch.ingress()?,
                NodeDescription::default(),
                local.clone(),
            )
            .map_err(err)?;
            let peer_id = owner.register_peer(peer.remote(), peer.clone())?;
            Ok((owner, id, peer_id))
        })
        .await
    }

    async fn expect(&mut self, expected: RouteEvent) -> Result<()> {
        let event = tokio::time::timeout_at(wire::deadline(), self.owner.next_event())
            .await
            .map_err(err)??;
        if event != expected {
            return Err(format!("expected {expected:?}, got {event:?}"));
        }
        Ok(())
    }

    async fn input(&mut self, message: furpc::Message) -> Result<()> {
        self.fm.send(message).await?;
        self.expect(RouteEvent::Received(self.fm_id)).await
    }

    fn bind_extra(&mut self, link: Link) -> Result<()> {
        let id = self.owner.register_peer(link.remote(), link.clone())?;
        self.extra_peer = Some((id, link));
        Ok(())
    }

    async fn close_extra(&mut self) -> Result<BindingId> {
        let (id, _) = self.extra_peer.take().ok_or("missing predecessor link")?;
        self.owner.retire_peer_link(id, wire::deadline())?;
        self.expect(RouteEvent::Control(ControlEvent::Closed(id)))
            .await?;
        Ok(id)
    }

    fn route_to(&self, node: &NodeInstance) -> Result<(BindingId, &Link)> {
        if self.peer.remote() == node {
            return Ok((self.peer_id, &self.peer));
        }
        self.extra_peer
            .as_ref()
            .filter(|(_, link)| link.remote() == node)
            .map(|(id, link)| (*id, link))
            .ok_or("missing exact peer route".into())
    }

    async fn write_action(&mut self, action: &PendingAction) -> Result<()> {
        let route = match &action.destination {
            Destination::Peer(target) => self.route_to(target)?.0,
            Destination::Manager(_) => self.fm_id,
        };
        self.owner.start_send(action.id, route, wire::deadline())?;
        self.expect(RouteEvent::Control(ControlEvent::Written(action.id)))
            .await
    }

    async fn dispatch(
        &mut self,
        other: Option<&mut Participant>,
        action: PendingAction,
    ) -> Result<()> {
        self.write_action(&action).await?;
        if let Some(other) = other {
            let (id, link) = other.route_to(&self.launch.node)?;
            let frame = link
                .receive(wire::deadline())
                .await?
                .ok_or("missing peer frame")?;
            if !matches!(other.owner.admit_peer(id, frame)?, Admission::Accepted) {
                return Err("unexpected peer backpressure".into());
            }
            self.creates += usize::from(action.kind == ActionKind::CreateReplica);
        } else {
            receive_report(&self.launch, &self.fm, &mut self.traffic, wire::deadline()).await?;
            if action.kind == ActionKind::ReplicaUp && !self.launch.profile.mesh_peers() {
                let report = self.traffic.reports.last().ok_or("missing report")?;
                self.input(replica_up_reply_message(report, &self.launch.generation).map_err(err)?)
                    .await?;
            }
            if matches!(
                action.kind,
                ActionKind::ServiceTypeNotification
                    | ActionKind::ServiceTypeEnabled
                    | ActionKind::ServiceTypeDisabled
            ) {
                self.expect(RouteEvent::Received(self.fm_id)).await?;
            }
        }
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.owner.revoke_fm(self.fm_id, wire::deadline())?;
        self.expect(RouteEvent::Control(ControlEvent::Closed(self.fm_id)))
            .await
    }

    async fn reconnect(&mut self) -> Result<()> {
        self.disconnect().await?;
        self.connect_successor().await
    }

    async fn connect_successor(&mut self) -> Result<()> {
        self.fm.close().await?;
        let target = successor(&self.launch);
        let listener = TcpListener::bind("127.0.0.1:0").await.map_err(err)?;
        self.fm_id = self.owner.grant_fm(
            self.fm_id,
            target.clone(),
            listener.local_addr().map_err(err)?,
            Instant::now() + Duration::from_secs(20),
        )?;
        let (connected, session) =
            tokio::join!(self.expect(RouteEvent::Connected(self.fm_id)), async {
                let (stream, _) = listener.accept().await.map_err(err)?;
                wire::accept(stream, wire::Role::Fm, wire::deadline()).await
            });
        connected?;
        self.launch.fm = target.source;
        self.launch.generation.number = target.generation;
        let header = self.launch.generation.clone();
        self.fm = Link::new(
            session?,
            self.launch.fm.clone(),
            self.launch.node.clone(),
            header.clone(),
        )?;
        let fm = self.fm.clone();
        let (proposal, events) = tokio::join!(fm.generation_proposal(&header), async {
            self.expect(RouteEvent::Received(self.fm_id)).await?;
            self.expect(RouteEvent::Control(ControlEvent::ProposalApplied))
                .await?;
            self.expect(RouteEvent::Control(ControlEvent::GenerationReply))
                .await
        });
        events?;
        if proposal?.current != header.number
            || self.owner.control().generation_state().receive == header.number
        {
            return Err("proposal switched generation before the pair drained".into());
        }
        Ok(())
    }

    async fn inventory(&mut self) -> Result<Option<FailoverUnitInfo>> {
        let header = self.launch.generation.clone();
        self.input(generation_update_message(&GenerationUpdate::default(), &header).map_err(err)?)
            .await?;
        let until = wire::deadline();
        let mut upload = loop {
            self.owner.drive(Instant::now())?;
            tokio::select! {
                event = self.owner.next_event() => return Err(format!("unexpected LFUM event: {event:?}")),
                frame = self.fm.receive(until) => break frame?.ok_or("missing LFUM")?,
                _ = tokio::time::sleep(Duration::from_millis(2)) => {}
            }
        };
        let (mut body, reply) = upload
            .reply
            .take()
            .ok_or("missing LFUM context")?
            .prepare_lfum_upload(&self.fm)
            .await?;
        let deleted = self
            .owner
            .control()
            .snapshot()
            .committed
            .is_some_and(|s| s.local_deleted);
        if body.generation != header.number || body.units.0.len() != usize::from(!deleted) {
            return Err("wrong successor inventory".into());
        }
        reply.send((), header).await?;
        let event = tokio::time::timeout_at(until, self.owner.next_event())
            .await
            .map_err(err)??;
        if !matches!(event, RouteEvent::Control(ControlEvent::Upload(_)))
            || self.owner.route().1 != RoutePhase::Reconciling
        {
            return Err(format!("upload not accepted: {event:?}"));
        }
        Ok(body.units.0.pop())
    }

    fn calls(&self, name: &str) -> usize {
        let marker = format!("LOCAL_CALLBACK {name}");
        self.owner
            .control()
            .application_logs()
            .iter()
            .filter(|line| line.contains(&marker))
            .count()
    }

    async fn shutdown(&mut self) -> Result<()> {
        let until = Instant::now() + Duration::from_secs(12);
        if self.owner.route().1 != RoutePhase::Disconnected {
            self.owner.revoke_fm(self.fm_id, until)?;
            self.expect(RouteEvent::Control(ControlEvent::Closed(self.fm_id)))
                .await?;
        }
        self.owner.begin_shutdown(until)?;
        if self
            .owner
            .control()
            .snapshot()
            .committed
            .is_some_and(|s| s.phase == ra::Phase::Ready)
        {
            self.owner.close(ra::CloseMode::Drop)?;
        }
        loop {
            self.owner.drive(Instant::now())?;
            if self
                .owner
                .control()
                .snapshot()
                .committed
                .is_none_or(|s| s.phase == ra::Phase::Closed)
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
            || self.profile.runtime_root.exists()
            || !self
                .owner
                .control()
                .process_status()
                .is_some_and(|p| p.reaped && p.group_drained)
        {
            return Err("logical host cleanup incomplete".into());
        }
        self.owner.retire_peer_link(self.peer_id, until)?;
        self.expect(RouteEvent::Control(ControlEvent::Closed(self.peer_id)))
            .await?;
        if self.extra_peer.is_some() {
            self.close_extra().await?;
        }
        self.fm.closed(until).await
    }
}

async fn pump(
    a: &mut Participant,
    b: &mut Participant,
    ready: impl Fn(&Participant, &Participant) -> bool,
) -> Result<()> {
    drive_group(&mut [a, b], |hosts| ready(hosts[0], hosts[1])).await
}

async fn drive_group(
    hosts: &mut [&mut Participant],
    ready: impl Fn(&[&mut Participant]) -> bool,
) -> Result<()> {
    let until = Instant::now() + Duration::from_secs(12);
    loop {
        for host in hosts.iter_mut() {
            host.owner.drive(Instant::now())?;
            if let Some(error) = host.owner.control().peer_command_error() {
                return Err(format!("peer command failed: {error}"));
            }
        }
        if ready(hosts) {
            return Ok(());
        }
        if Instant::now() >= until {
            return Err(format!(
                "logical participants stalled: {:?}",
                hosts
                    .iter()
                    .map(|h| {
                        let state = h.owner.control().snapshot().committed;
                        (
                            h.owner.pending(),
                            state.map(|s| {
                                (
                                    s.body.replica.current_role,
                                    s.reconfiguration.as_ref().map(|r| r.stage),
                                    s.swap.as_ref().map(|r| r.stage),
                                )
                            }),
                        )
                    })
                    .collect::<Vec<_>>()
            ));
        }
        for index in 0..hosts.len() {
            // A pending RA commit can invalidate an offer before start_send
            // rechecks it. Keep driving the sender until its local work settles.
            if hosts[index].owner.pending().executing {
                continue;
            }
            let Some(action) = hosts[index].owner.control().offers().into_iter().next() else {
                continue;
            };
            if let Destination::Peer(target) = &action.destination {
                let destination = hosts
                    .iter()
                    .position(|h| h.launch.node == *target)
                    .ok_or("missing peer")?;
                let [from, to] = hosts.get_disjoint_mut([index, destination]).map_err(err)?;
                from.dispatch(Some(to), action).await?;
            } else {
                hosts[index].dispatch(None, action).await?;
            }
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn close_pair(primary: &mut Participant, other: &mut Participant) -> Result<()> {
    for host in [primary, other] {
        host.owner
            .retire_peer_link(host.peer_id, wire::deadline())?;
        host.expect(RouteEvent::Control(ControlEvent::Closed(host.peer_id)))
            .await?;
    }
    Ok(())
}

async fn reconnect_pair(primary: &mut Participant, other: &mut Participant) -> Result<()> {
    let (source, target) = peer_links(&primary.launch, &other.launch).await?;
    for (host, link) in [(primary, source), (other, target)] {
        host.peer_id = host.owner.register_peer(link.remote(), link.clone())?;
        host.peer = link;
    }
    Ok(())
}

async fn rebind_survivors(primary: &mut Participant, other: &mut Participant) -> Result<()> {
    close_pair(primary, other).await?;
    assert!(primary.owner.activate_fm(primary.fm_id).is_err());
    reconnect_pair(primary, other).await
}

fn check_membership(inventory: &FailoverUnitInfo, stable: &Configuration) -> Result<()> {
    if inventory.unit != stable.unit
        || inventory.service != stable.service
        || inventory.local_deleted
        || inventory.replicas.0.len() != stable.replicas.0.len()
        || !stable.replicas.0.iter().all(|member| {
            inventory.replicas.0.iter().any(|info| {
                let r = &info.description;
                r.node == member.node
                    && r.id == member.id
                    && r.instance == member.instance
                    && r.current_role == member.current_role
                    && r.up
                    && r.state == NativeReplicaState::Ready
            })
        })
    {
        return Err(format!(
            "inventory disagrees with completed membership: {inventory:?}"
        ));
    }
    Ok(())
}

async fn recover(
    primary: &mut Participant,
    other: &mut Participant,
    loss: Loss,
    exited: Option<&(BindingId, Placement)>,
    retry: impl FnOnce(&GenerationHeader, &ControlledNode) -> Result<furpc::Message>,
) -> Result<()> {
    let build = matches!(loss, Loss::Copy | Loss::Unsent);
    let kind = if build {
        ActionKind::AddReplicaReply
    } else {
        ActionKind::DoReconfigurationReply
    };
    let barrier = match loss {
        Loss::Copy => Some("local-copy-state"),
        Loss::Admission | Loss::Retirement | Loss::Promotion => Some("local-current-configuration"),
        _ => None,
    };
    pump(primary, other, |p, s| match loss {
        Loss::Peer(peer_kind, _) => s
            .owner
            .control()
            .offers()
            .iter()
            .any(|a| a.kind == peer_kind),
        Loss::Unsent
        | Loss::PrimaryExit
        | Loss::SecondaryExit
        | Loss::SurvivorRebound
        | Loss::SurvivorBeforeRetry => p.owner.control().offers().iter().any(|a| a.kind == kind),
        _ => {
            p.work().join(format!("{}.held", barrier.unwrap())).exists()
                && (loss != Loss::Retirement || s.owner.pending().drained)
        }
    })
    .await?;
    let prior = primary.owner.control().generation_state().receive;
    let reverse = matches!(loss, Loss::Peer(_, true));
    if reverse {
        other.reconnect().await?;
        primary.reconnect().await?;
    } else {
        primary.reconnect().await?;
        other.reconnect().await?;
    }
    let state = primary
        .owner
        .control()
        .snapshot()
        .committed
        .ok_or("lost Primary")?;
    let stage = state.swap.as_ref().map(|swap| swap.stage);
    let interrupted = match loss {
        Loss::Peer(ActionKind::GetLsnReply, _) => stage == Some(ra::SwapStage::GetLsn),
        Loss::Peer(ActionKind::DeactivateReply, _) => stage == Some(ra::SwapStage::Deactivate),
        Loss::Peer(ActionKind::ActivateReply, _) => stage == Some(ra::SwapStage::Activate),
        Loss::Promotion => stage == Some(ra::SwapStage::End),
        Loss::Admission | Loss::Retirement => state
            .reconfiguration
            .as_ref()
            .is_some_and(|c| c.stage == ra::ConfigurationStage::End),
        Loss::Copy => state
            .remote_idle(&other.launch.node)
            .is_some_and(|r| !r.ready && r.build.as_ref().is_some_and(|b| b.result.is_none())),
        Loss::Unsent
        | Loss::PrimaryExit
        | Loss::SecondaryExit
        | Loss::SurvivorRebound
        | Loss::SurvivorBeforeRetry => true,
        _ => false,
    };
    if !interrupted
        || ((barrier.is_some() || matches!(loss, Loss::Peer(..)))
            && primary.owner.inventory_ready())
    {
        return Err(format!(
            "wrong native phase at interruption {loss:?}: {stage:?}"
        ));
    }
    if loss == Loss::Copy {
        let end = wire::deadline();
        pump(primary, other, |_, _| Instant::now() > end).await?;
        if primary.owner.inventory_ready()
            || primary.owner.control().generation_state().receive != prior
        {
            return Err("copy wait expired into a partial inventory".into());
        }
    }
    if let Some(name) = barrier {
        fs::write(
            primary.work().join(format!("{name}.release")),
            b"finish original",
        )
        .map_err(err)?;
    }
    pump(primary, other, |p, s| {
        p.owner.inventory_ready()
            && s.owner.inventory_ready()
            && p.owner
                .control()
                .pending_fm_replies()
                .any(|r| r.action().kind == kind)
    })
    .await?;
    let before = primary.owner.pending().actions;
    if before.len() != 1
        || before[0].kind != kind
        || primary.owner.control().generation_state().send != prior
        || other.owner.control().generation_state().receive != prior
    {
        return Err(format!("unexpected result before negotiation: {before:?}"));
    }
    let (leader, follower) = if reverse {
        let follower = other.inventory().await?;
        (primary.inventory().await?, follower)
    } else {
        (primary.inventory().await?, other.inventory().await?)
    };
    let leader = leader.ok_or("missing Primary inventory")?;
    let local = |unit: &FailoverUnitInfo| {
        unit.replicas
            .0
            .iter()
            .find(|r| r.description.node == other.launch.node)
            .map(|r| r.description.clone())
    };
    if !leader.report_from_primary
        || follower
            .as_ref()
            .is_some_and(|f| f.report_from_primary || leader.unit.id != f.unit.id)
        || (loss != Loss::Retirement
            && follower
                .as_ref()
                .is_none_or(|f| leader.unit != f.unit || leader.service != f.service))
        || (build
            && !matches!((local(&leader), follower.as_ref().and_then(local)), (Some(ready), Some(open))
                        if ready.state == NativeReplicaState::Ready && open.state == NativeReplicaState::InBuild
                            && Replica { state: NativeReplicaState::InBuild, ..ready.clone() } == open))
        || primary.owner.pending().actions != before
        || !primary.owner.control().offers().is_empty()
        || primary.owner.activate_fm(primary.fm_id).is_ok()
    {
        return Err(format!(
            "bad recovery probe for {loss:?}: {leader:?} / {follower:?}"
        ));
    }
    if exited.is_some() {
        let state = primary
            .owner
            .control()
            .snapshot()
            .committed
            .ok_or("missing survivor state")?;
        let stable = state
            .configuration
            .as_ref()
            .ok_or("missing stable configuration")?;
        assert_eq!(stable.replicas.0.len(), 2);
        check_membership(&leader, stable)?;
        check_membership(
            follower.as_ref().ok_or("missing survivor inventory")?,
            stable,
        )?;
    }
    other.owner.activate_fm(other.fm_id)?;
    replay(primary, other, loss, exited, &before, retry).await
}

async fn replay(
    primary: &mut Participant,
    other: &mut Participant,
    loss: Loss,
    exited: Option<&(BindingId, Placement)>,
    before: &[PendingAction],
    retry: impl FnOnce(&GenerationHeader, &ControlledNode) -> Result<furpc::Message>,
) -> Result<()> {
    let [held] = before else {
        return Err("expected exactly one held result".into());
    };
    if let Some(&(closed, ref old)) = exited {
        let owner = &mut primary.owner;
        assert!(owner.authorize_replay(primary.fm_id, held.id).is_err());
        let mut stale = old.clone();
        stale.incarnation += 1;
        assert!(owner
            .authorize_replay_after_peer_exit(primary.fm_id, held.id, closed, &stale)
            .is_err());
        assert!(owner
            .authorize_replay_after_peer_exit(primary.fm_id, held.id, primary.peer_id, old)
            .is_err());
        assert_eq!(owner.pending().actions, before);
        owner.authorize_replay_after_peer_exit(primary.fm_id, held.id, closed, old)?;
        assert_eq!(
            owner.replace_peer_after_fencing(&old.node, replacement(old)),
            Err(PeerReplacementError::NotActive)
        );
    } else {
        if let Some((id, link)) = &primary.extra_peer {
            let peer = primary
                .launch
                .peers
                .iter()
                .find(|p| p.node == *link.remote())
                .unwrap();
            let live = Placement {
                node: peer.node.clone(),
                replica: peer.replica,
                incarnation: peer.incarnation,
            };
            assert!(primary
                .owner
                .authorize_replay_after_peer_exit(primary.fm_id, held.id, *id, &live)
                .is_err());
        }
        primary.owner.authorize_replay(primary.fm_id, held.id)?;
    }
    if primary
        .owner
        .authorize_replay(primary.fm_id, held.id)
        .is_ok()
        || primary.owner.activate_fm(primary.fm_id).is_ok()
    {
        return Err("replay permit acted as completion".into());
    }
    let message = retry(&primary.launch.generation, other.owner.control())?;
    if loss == Loss::SurvivorBeforeRetry {
        rebind_survivors(primary, other).await?;
        assert!(primary.input(message).await.is_err());
        primary
            .expect(RouteEvent::Control(ControlEvent::Closed(primary.fm_id)))
            .await?;
        assert_eq!(primary.owner.pending().actions, before);
        assert!(primary.owner.control().offers().is_empty());
        return Ok(());
    }
    primary.input(message).await?;
    if primary.owner.activate_fm(primary.fm_id).is_ok() {
        return Err("queued retry acted as completion".into());
    }
    pump(primary, other, |p, _| {
        p.owner.inventory_ready() && p.owner.pending().actions.len() == 2
    })
    .await?;
    if loss == Loss::SurvivorRebound {
        let pending = primary.owner.pending().actions;
        rebind_survivors(primary, other).await?;
        assert!(primary.owner.activate_fm(primary.fm_id).is_err());
        assert_eq!(primary.owner.pending().actions, pending);
        assert!(primary.owner.control().offers().is_empty());
        return Ok(());
    }
    primary.owner.activate_fm(primary.fm_id)?;
    let offers = primary.owner.control().offers();
    if let Some((_, old)) = exited {
        let result = primary
            .owner
            .replace_peer_after_fencing(&old.node, replacement(old));
        if result != Err(PeerReplacementError::Busy) || primary.owner.control().offers() != offers {
            return Err(format!(
                "replacement did not preserve the unsent replay: {result:?}"
            ));
        }
    }
    if offers.len() != 1
        || offers[0].kind != held.kind
        || offers[0].scope != held.scope
        || offers[0].id <= held.id
    {
        return Err(format!("unexpected replay offer {offers:?}"));
    }
    Ok(())
}

fn admitted(hosts: &[&Participant]) -> Result<Ledger> {
    let mut ledger = Ledger::new(hosts.iter().map(|h| h.launch.clone()));
    for (placement, host) in ledger.placements.iter_mut().zip(hosts) {
        placement.bootstrap = Bootstrap::Metadata;
        placement.admit_profile(host.profile.clone())?;
    }
    Ok(ledger)
}

async fn seed(ledger: &mut Ledger, p: &mut Participant, s: &mut Participant) -> Result<String> {
    ledger.accept(Command {
        op: "primary".into(),
        action: "create".into(),
        node: Some(1),
        ..Command::default()
    })?;
    p.input(
        add_primary_message(&add_body(&p.launch, &p.profile), &p.launch.generation).map_err(err)?,
    )
    .await?;
    pump(p, s, |p, _| p.traffic.added && p.owner.pending().drained).await?;
    let reply = p.traffic.add_reply.take().ok_or("missing Primary reply")?;
    let endpoint = reply.replica.service_endpoint.clone();
    ledger.reply(0, reply, false)?;
    seed_write(p, &endpoint).await?;
    Ok(endpoint)
}

async fn seed_write(p: &mut Participant, endpoint: &str) -> Result<()> {
    let end = wire::deadline();
    while !data_request(endpoint, b"read\n").await?.starts_with("OK ") {
        if Instant::now() >= end {
            return Err("Primary not ready".into());
        }
        p.owner.drive(Instant::now())?;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    if !data_request(endpoint, b"write\n")
        .await?
        .contains("committed=1")
    {
        return Err("seed write failed".into());
    }
    Ok(())
}

async fn replace_idle(
    ledger: &mut Ledger,
    p: &mut Participant,
    s: &mut Participant,
) -> Result<AddReplica> {
    let first = ledger.request_idle(Instant::now())?;
    p.input(add_replica_message(&first, &p.launch.generation).map_err(err)?)
        .await?;
    pump(p, s, |p, _| !p.traffic.idle_adds.is_empty()).await?;
    ledger.idle_reply(0, p.traffic.idle_adds.remove(0))?;
    let remove = ledger.request_idle_removal(Instant::now())?;
    p.input(remove_replica_message(&remove, &p.launch.generation).map_err(err)?)
        .await?;
    pump(p, s, |p, _| !p.traffic.idle_removals.is_empty()).await?;
    ledger.idle_removal_reply(0, p.traffic.idle_removals.remove(0))?;
    let delete =
        ledger.request_idle_deletion(Instant::now(), crate::fm::IdleDeleteTarget::Runtime)?;
    s.input(delete_replica_message(&delete, &s.launch.generation).map_err(err)?)
        .await?;
    pump(p, s, |_, s| s.traffic.removed && s.owner.pending().drained).await?;
    ledger.idle_deletion_reply(1, s.traffic.remove_reply.take().unwrap())?;
    let pid = std::process::id();
    ledger.retirement(
        1,
        RetirementReceipt {
            deployment: s.launch.deployment.clone(),
            session: s.launch.session.clone(),
            node: s.launch.node.clone(),
            fm: s.launch.fm.clone(),
            generation: s.launch.generation.clone(),
            node_pid: pid,
            app_pid: s.profile.app_pid,
            runtime_root: s.profile.runtime_root.clone(),
            disposal: s
                .owner
                .control()
                .instance_disposal()
                .ok_or("missing predecessor disposal")?,
        },
        pid,
    )?;
    let next = ledger.request_idle_replacement(Instant::now())?;
    if first.replica.instance >= next.replica.instance || first.replica.id >= next.replica.id {
        return Err("replacement reused the retired lifetime".into());
    }
    Ok(next)
}

async fn refuse(
    p: &mut Participant,
    s: &mut Participant,
    mut build: AddReplica,
    reason: Refusal,
) -> Result<()> {
    if reason == Refusal::ReplaceReadyIdle {
        pump(p, s, |p, _| {
            !p.traffic.idle_adds.is_empty() && p.owner.pending().drained
        })
        .await?;
        let ready = &p.traffic.idle_adds[0].replica;
        assert_eq!(ready.current_role, NativeReplicaRole::Idle);
        assert_eq!(ready.state, NativeReplicaState::Ready);
        let old = Placement {
            node: ready.node.clone(),
            replica: ready.id,
            incarnation: ready.instance,
        };
        close_pair(p, s).await?;
        assert!(matches!(
            p.owner
                .replace_peer_after_fencing(&old.node, replacement(&old)),
            Err(PeerReplacementError::Rejected(ra::Failure::Unsupported(_)))
        ));
        return reconnect_pair(p, s).await;
    }
    let count = 1 + usize::from(reason == Refusal::Ambiguous);
    pump(p, s, |p, s| {
        p.owner.control().pending_fm_replies().count() == 1 && s.owner.inventory_ready()
    })
    .await?;
    if reason == Refusal::Ambiguous {
        p.input(add_replica_message(&build, &p.launch.generation).map_err(err)?)
            .await?;
    }
    p.reconnect().await?;
    pump(p, s, |p, _| {
        p.owner.inventory_ready() && p.owner.pending().actions.len() == count
    })
    .await?;
    let before = p.owner.pending().actions;
    let held = &before[0];
    p.inventory().await?;
    let permit = p.owner.authorize_replay(p.fm_id, held.id);
    if reason == Refusal::Ambiguous {
        let state = p
            .owner
            .control()
            .snapshot()
            .committed
            .ok_or("missing Primary")?;
        let reply = state
            .remote_idle(&build.replica.node)
            .and_then(|r| r.add_reply())
            .ok_or("missing build")?;
        if before[0].operation == before[1].operation
            || !p
                .owner
                .control()
                .pending_fm_replies()
                .all(|r| r.matches_add_replica(&reply))
            || permit.is_ok()
            || p.owner.pending().actions != before
            || p.owner.activate_fm(p.fm_id).is_ok()
        {
            return Err("ambiguous original results were consumed".into());
        }
        return Ok(());
    }
    permit?;
    if reason == Refusal::ChangedInstance {
        build.replica.instance += 1;
    } else {
        p.input(add_replica_message(&build, &p.launch.generation).map_err(err)?)
            .await?;
        pump(p, s, |p, _| {
            p.owner.inventory_ready() && p.owner.pending().actions.len() == 2
        })
        .await?;
    }
    let retained = p.owner.pending().actions;
    if reason == Refusal::Revoked {
        p.owner.revoke_fm(p.fm_id, wire::deadline())?;
    } else if p
        .input(add_replica_message(&build, &p.launch.generation).map_err(err)?)
        .await
        .is_ok()
    {
        return Err("accepted invalid or duplicate recovery input".into());
    }
    p.expect(RouteEvent::Control(ControlEvent::Closed(p.fm_id)))
        .await?;
    if p.owner.activate_fm(p.fm_id).is_ok()
        || p.owner.pending().actions != retained
        || retained.first() != Some(held)
        || !p.owner.control().offers().is_empty()
        || p.creates != 1
        || p.calls("build_replica") != 1
    {
        return Err("fenced retry lost the original obligation".into());
    }
    Ok(())
}

async fn exercise_pair(p: &mut Participant, s: &mut Participant, loss: Loss) -> Result<()> {
    let mut ledger = admitted(&[p, s])?;
    let endpoint = seed(&mut ledger, p, s).await?;
    let replacing = matches!(loss, Loss::Copy | Loss::Unsent);
    let build = if replacing {
        replace_idle(&mut ledger, p, s).await?
    } else {
        ledger.request_idle(Instant::now())?
    };
    let builds = 1 + usize::from(replacing);
    if loss == Loss::Copy {
        fs::write(p.work().join("local-copy-state.block"), b"hold").map_err(err)?;
    }
    p.input(add_replica_message(&build, &p.launch.generation).map_err(err)?)
        .await?;
    if let Loss::Refuse(reason) = loss {
        return refuse(p, s, build, reason).await;
    }
    if replacing {
        recover(p, s, loss, None, |header, _| {
            add_replica_message(&build, header).map_err(err)
        })
        .await?;
    }
    pump(p, s, |p, _| !p.traffic.idle_adds.is_empty()).await?;
    if p.traffic.idle_adds.len() != 1 || p.creates != builds || p.calls("build_replica") != builds {
        return Err("build was repeated".into());
    }
    ledger.idle_reply(0, p.traffic.idle_adds[0].clone())?;
    if ledger.idle_status()["ready"] != true
        || ledger.configuration.is_some()
        || s.calls("role ActiveSecondary") != 0
    {
        return Err("completed copy did not remain a nonvoting Idle".into());
    }
    let admission = ledger.request_configuration(Instant::now())?;
    if loss == Loss::Admission {
        fs::write(p.work().join("local-current-configuration.block"), b"hold").map_err(err)?;
    }
    p.input(do_reconfiguration_message(&admission, &p.launch.generation).map_err(err)?)
        .await?;
    if loss == Loss::Admission {
        recover(p, s, loss, None, |header, _| {
            do_reconfiguration_message(&admission, header).map_err(err)
        })
        .await?;
    }
    pump(p, s, |p, _| p.traffic.configuration.is_some()).await?;
    ledger.configuration_reply(0, p.traffic.configuration.take().unwrap())?;
    if ledger.configuration_status()["ready"] != true
        || s.calls("role ActiveSecondary") != 1
        || !data_request(&endpoint, b"write-more\n")
            .await?
            .contains("committed=2")
    {
        return Err("admission or replication failed".into());
    }
    if loss == Loss::Retirement {
        let removal = ledger.request_secondary_retirement(Instant::now())?;
        fs::write(p.work().join("local-current-configuration.block"), b"hold").map_err(err)?;
        p.input(do_reconfiguration_message(&removal, &p.launch.generation).map_err(err)?)
            .await?;
        recover(p, s, loss, None, |header, _| {
            do_reconfiguration_message(&removal, header).map_err(err)
        })
        .await?;
        pump(p, s, |p, _| p.traffic.configuration.is_some()).await?;
        ledger.configuration_reply(0, p.traffic.configuration.take().unwrap())?;
        if ledger
            .configuration
            .as_ref()
            .is_none_or(|c| c.reply.is_none())
            || !data_request(&endpoint, b"write-final\n")
                .await?
                .contains("committed=3")
        {
            return Err("retirement did not preserve writes".into());
        }
        return Ok(());
    }
    let swap = ledger.request_primary_transfer(Instant::now())?;
    if loss == Loss::Promotion {
        fs::write(s.work().join("local-current-configuration.block"), b"hold").map_err(err)?;
    }
    p.input(do_reconfiguration_message(&swap, &p.launch.generation).map_err(err)?)
        .await?;
    if matches!(loss, Loss::Promotion | Loss::Peer(..)) {
        recover(s, p, loss, None, |header, old| {
            let state = old.snapshot().committed.ok_or("missing demotion")?;
            let forwarded = state
                .swap
                .as_ref()
                .filter(|prior| {
                    prior.intent == swap.configuration && prior.stage == ra::SwapStage::Complete
                })
                .and_then(|prior| prior.forwarded.as_ref())
                .ok_or("missing swap continuation")?;
            let retry = DoReconfiguration {
                configuration: forwarded.configuration.clone(),
                phase0_duration: i64::MAX,
            };
            do_reconfiguration_message(&retry, header).map_err(err)
        })
        .await?;
    }
    pump(p, s, |_, s| s.traffic.configuration.is_some()).await?;
    let result = s.traffic.configuration.take().unwrap();
    let promoted = &result
        .replicas
        .0
        .iter()
        .find(|r| r.node == s.launch.node)
        .ok_or("missing promoted replica")?
        .service_endpoint;
    if ledger.placements.iter().any(|p| p.endpoint.is_some())
        || !data_request(&endpoint, b"write-final\n")
            .await?
            .contains("NotPrimary")
        || !data_request(promoted, b"read\n")
            .await?
            .contains("committed=2")
        || !data_request(promoted, b"write-final\n")
            .await?
            .contains("committed=3")
    {
        return Err("promotion lost data or published the writer early".into());
    }
    ledger.configuration_reply(1, result)?;
    let promoted = ledger.placements[1]
        .endpoint
        .as_ref()
        .ok_or("FM rejected promotion")?;
    if !data_request(promoted, b"read\n")
        .await?
        .contains("committed=3")
        || p.calls("open") != 1
        || s.calls("open") != builds
        || s.calls("role Primary") != 1
        || s.calls("role ActiveSecondary") != 1
        || p.calls("build_replica") != builds
        || p.creates != builds
    {
        return Err("promotion repeated lifecycle work or lost an acknowledged write".into());
    }
    Ok(())
}

pub(crate) async fn partial_start([launch, other]: &[Launch; 2]) -> Result<()> {
    let (fm, local) = links(launch).await?;
    let (peer, remote) = peer_links(launch, other).await?;
    let (node, store) = create_node(launch).await?;
    let (mut owner, id) =
        LogicalNode::new(node, launch.ingress()?, NodeDescription::default(), local)
            .map_err(err)?;
    let peer_id = owner.register_peer(&other.node, peer)?;
    owner.start(
        &launch.package,
        APPLICATION,
        &[(
            "Arguments".into(),
            "--stateful-primary --block-registration".into(),
        )],
    )?;
    let status = owner.control().local_status();
    let root = status
        .runtime_root
        .ok_or("missing acquired root")?
        .to_owned();
    assert!(root.is_dir() && !status.package_registered);
    owner.fence_failure();
    assert!(owner.start(&launch.package, APPLICATION, &[]).is_err());

    let until = wire::deadline();
    owner.begin_shutdown(until)?;
    owner.revoke_fm(id, until)?;
    owner.retire_peer_link(peer_id, until)?;
    let mut closing = vec![id, peer_id];
    while !closing.is_empty() {
        let event = tokio::time::timeout_at(until, owner.next_event())
            .await
            .map_err(err)??;
        let RouteEvent::Control(ControlEvent::Closed(binding)) = event else {
            return Err(format!("unexpected startup cleanup event: {event:?}"));
        };
        closing.retain(|&id| id != binding);
    }
    loop {
        owner.drive(Instant::now())?;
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
    assert!(!root.exists() && owner.control().cleanup_status().directory_released);
    assert!(owner
        .control()
        .process_status()
        .is_some_and(|p| p.reaped && p.group_drained));
    assert!(store.close().await.map_err(err)?.is_clean());
    remote.closed(until).await?;
    fm.closed(until).await
}

pub(crate) async fn run(launches: &[Launch; 2], loss: Loss) -> Result<()> {
    let (source, target) = peer_links(&launches[0], &launches[1]).await?;
    let mut p = Participant::logical(&launches[0], source).await?;
    let mut s = match Participant::logical(&launches[1], target).await {
        Ok(host) => host,
        Err(error) => {
            p.shutdown().await?;
            return Err(error);
        }
    };
    let result = exercise_pair(&mut p, &mut s, loss).await;
    if result.is_err() {
        for host in [&p, &s] {
            for name in ["local-copy-state", "local-current-configuration"] {
                let _ = fs::write(host.work().join(format!("{name}.release")), b"cleanup");
            }
        }
    }
    let (first, second) = tokio::join!(p.shutdown(), s.shutdown());
    result.and(first).and(second)
}

async fn admit_three(
    old: &mut Participant,
    candidate: &mut Participant,
    voter: &mut Participant,
) -> Result<Ledger> {
    let mut ledger = admitted(&[old, candidate, voter])?;
    let endpoint = seed(&mut ledger, old, candidate).await?;
    for destination in 1..=2 {
        let build = ledger.request_idle_on(destination, Instant::now())?;
        old.input(add_replica_message(&build, &old.launch.generation).map_err(err)?)
            .await?;
        drive_group(&mut [old, candidate, voter], |hosts| {
            hosts[0].traffic.idle_adds.len() == destination
        })
        .await?;
        ledger.idle_reply(0, old.traffic.idle_adds[destination - 1].clone())?;
    }
    let admission = ledger.request_configuration(Instant::now())?;
    old.input(do_reconfiguration_message(&admission, &old.launch.generation).map_err(err)?)
        .await?;
    drive_group(&mut [old, candidate, voter], |hosts| {
        hosts[0].traffic.configuration.is_some()
    })
    .await?;
    ledger.configuration_reply(0, old.traffic.configuration.take().unwrap())?;
    if ledger.configuration_status()["ready"] != true
        || !data_request(&endpoint, b"write-more\n")
            .await?
            .contains("committed=2")
    {
        return Err("three-replica admission failed".into());
    }
    if old.creates != 2 || old.calls("build_replica") != 2 {
        return Err("unexpected initial build count".into());
    }
    Ok(ledger)
}

fn replacement(old: &Placement) -> Placement {
    let mut next = old.clone();
    next.node.instance += 1;
    next.replica += 100;
    next.incarnation += 100;
    next
}

async fn failover(
    departing: &mut Option<Participant>,
    candidate: &mut Participant,
    voter: &mut Participant,
    loss: Loss,
) -> Result<()> {
    let old = departing.as_mut().unwrap();
    let secondary = loss == Loss::SecondaryExit;
    let (mut ledger, lost, leader) = if secondary {
        (admit_three(candidate, voter, old).await?, 2, 0)
    } else {
        (admit_three(old, candidate, voter).await?, 0, 1)
    };
    if secondary {
        if !std::process::Command::new("kill")
            .args(["-KILL", &old.profile.app_pid.to_string()])
            .status()
            .map_err(err)?
            .success()
        {
            return Err("could not stop the Secondary application".into());
        }
    } else {
        old.owner.close(ra::CloseMode::Drop)?;
    }
    drive_group(&mut [old, candidate, voter], |hosts| {
        !hosts[0].traffic.reports.is_empty()
    })
    .await?;
    let ack = ledger
        .report(lost, &old.traffic.reports[0])?
        .ok_or("unprocessed loss")?;
    old.input(replica_up_reply_message(&ack, &old.launch.generation).map_err(err)?)
        .await?;
    drive_group(&mut [old, candidate, voter], |hosts| {
        hosts[0].owner.pending().drained
    })
    .await?;
    let intent = if secondary {
        let state = old
            .owner
            .control()
            .snapshot()
            .committed
            .ok_or("missing closed Secondary")?;
        let delete = DeleteReplica::new((*state.body).clone(), false);
        old.input(delete_replica_message(&delete, &old.launch.generation).map_err(err)?)
            .await?;
        drive_group(&mut [old, candidate, voter], |hosts| {
            hosts[0].traffic.removed
        })
        .await?;
        ledger.reply(
            lost,
            old.traffic
                .remove_reply
                .take()
                .ok_or("missing deletion reply")?,
            true,
        )?;
        ledger.begin_secondary_repair(lost, Instant::now())?
    } else {
        ledger.start_primary_failover(Instant::now())?
    }
    .ok_or("no removal or failover intent")?;
    let exited = if matches!(
        loss,
        Loss::PrimaryExit | Loss::SecondaryExit | Loss::SurvivorRebound
    ) {
        let placement = Placement {
            node: old.launch.node.clone(),
            replica: old.launch.replica,
            incarnation: old.launch.incarnation,
        };
        departing.take().unwrap().shutdown().await?;
        voter.close_extra().await?;
        Some((candidate.close_extra().await?, placement))
    } else {
        None
    };
    candidate
        .input(do_reconfiguration_message(&intent, &candidate.launch.generation).map_err(err)?)
        .await?;
    recover(candidate, voter, loss, exited.as_ref(), |header, _| {
        do_reconfiguration_message(&intent, header).map_err(err)
    })
    .await?;
    if loss == Loss::SurvivorRebound {
        return Ok(());
    }
    pump(candidate, voter, |p, _| p.traffic.configuration.is_some()).await?;
    let reply = candidate.traffic.configuration.take().unwrap();
    ledger.configuration_reply(leader, reply.clone())?;
    let promoted = ledger.placements[leader]
        .endpoint
        .as_ref()
        .ok_or("FM rejected failover")?;
    let accepted = if secondary {
        ledger.repair.as_ref().and_then(|r| r.removal.as_ref())
    } else {
        ledger.swap.as_ref()
    };
    if accepted.and_then(|s| s.reply.as_ref()) != Some(&reply)
        || !data_request(promoted, b"read\n")
            .await?
            .contains("committed=2")
        || !data_request(promoted, b"write-final\n")
            .await?
            .contains("committed=3")
        || candidate.calls("role Primary") != 1
        || voter.calls("role ActiveSecondary") != 1
        || candidate.calls("open") != 1
        || voter.calls("open") != 1
    {
        return Err("failover repeated work or lost committed data".into());
    }
    if let Some((_, old)) = exited {
        for survivor in [candidate, voter] {
            survivor
                .owner
                .replace_peer_after_fencing(&old.node, replacement(&old))
                .map_err(err)?;
        }
    }
    Ok(())
}

pub(crate) async fn run_three(launches: &[Launch; 3], loss: Loss) -> Result<()> {
    let [first, second, third] = launches;
    let (a, b, c) = if loss == Loss::SecondaryExit {
        (third, first, second)
    } else {
        (first, second, third)
    };
    let (ab, ba) = peer_links(a, b).await?;
    let (bc, cb) = peer_links(b, c).await?;
    let (ac, ca) = peer_links(a, c).await?;
    let mut old = Some(Participant::logical(a, ab).await?);
    let result = async {
        let mut candidate = Participant::logical(b, bc).await?;
        let result = async {
            let mut voter = Participant::logical(c, cb).await?;
            let result = async {
                old.as_mut().unwrap().bind_extra(ac)?;
                candidate.bind_extra(ba)?;
                voter.bind_extra(ca)?;
                Box::pin(failover(&mut old, &mut candidate, &mut voter, loss)).await
            }
            .await;
            result.and(voter.shutdown().await)
        }
        .await;
        result.and(candidate.shutdown().await)
    }
    .await;
    match old {
        Some(mut host) => result.and(host.shutdown().await),
        None => result,
    }
}
