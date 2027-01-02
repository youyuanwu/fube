//! The lost Node runs the standalone binary. The two logical owners stay
//! here so the fixture can stop at an exact unsent peer or FM action.
use super::*;
use crate::manager::{Connection, Manager};
use fube_local_host::process::OwnedApp;

mod retirement;
pub(crate) use retirement::Cut;
mod redirect;
pub(crate) use redirect::Redirect;

struct Original {
    launch: Launch,
    process: OwnedApp,
    metadata: Metadata,
    fm: Link,
    traffic: Traffic,
}

impl Original {
    async fn spawn(
        launches: &[Launch; 3],
        executable: &Path,
        lost: usize,
    ) -> Result<(Self, Ledger)> {
        let mut manager = Manager::new(launches.to_vec())?;
        let mut processes = Vec::new();
        for launch in &launches[..=lost] {
            manager.children.push(Connection {
                launch: launch.clone(),
                node_pid: 0,
                link: None,
                metadata: None,
            });
            processes.push(None);
        }
        crate::Cluster::spawn_owned(&mut manager, &mut processes, None, executable, lost, false)
            .await?;
        let child = &mut manager.children[lost];
        Ok((
            Self {
                launch: child.launch.clone(),
                process: processes[lost].take().ok_or("missing Node owner")?,
                metadata: child.metadata.take().ok_or("missing Node metadata")?,
                fm: child.link.take().ok_or("missing FM link")?,
                traffic: Traffic::default(),
            },
            manager.ledger,
        ))
    }

    async fn connect(&self, host: &mut Participant) -> Result<()> {
        let slot = self
            .launch
            .peers
            .iter()
            .position(|p| p.node == host.launch.node)
            .ok_or("missing survivor slot")?;
        let peer = host
            .launch
            .peers
            .iter()
            .find(|p| p.node == self.launch.node)
            .ok_or("missing original peer")?;
        let link = dial_peer_to(&host.launch, peer, self.metadata.peer_addresses[slot]).await?;
        host.bind_extra(link)
    }

    fn receipt(&self, node_group_drained: bool) -> Result<NodeDownReceipt> {
        let receipt = NodeDownReceipt {
            deployment: self.launch.deployment.clone(),
            session: self.launch.session.clone(),
            node: self.launch.node.clone(),
            node_pid: self.process.pid(),
            profile: self.metadata.profile.clone(),
            node_group_drained,
            app_group_drained: true,
        };
        receipt.validate(
            &self.launch,
            self.metadata.pid,
            self.metadata.profile.as_ref(),
        )?;
        Ok(receipt)
    }

    async fn kill(&mut self) -> Result<NodeDownReceipt> {
        self.process.check_alive().map_err(err)?;
        self.process.cleanup().map_err(err)?;
        let status = self.process.status();
        let proof = self.receipt(status.reaped && status.group_drained && status.exit_observed)?;
        let until = wire::deadline();
        while !crate::restart::group_stopped(
            proof
                .profile
                .as_ref()
                .ok_or("missing original app")?
                .app_pid,
        )? {
            if Instant::now() >= until {
                return Err("application outlived its Node".into());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        crate::restart::verify_fencing(&proof)?;
        self.fm.closed(until).await?;
        Ok(proof)
    }

    async fn primary_command<'a>(
        &'a mut self,
        primary: &'a mut Participant,
        voter: &mut Participant,
        message: furpc::Message,
        done: impl Fn(&Traffic) -> bool,
    ) -> Result<&'a mut Traffic> {
        let remote_primary = self.launch.placement == 1;
        if remote_primary {
            self.fm.send(message).await?;
        } else {
            primary.input(message).await?;
        }
        self.drive_until(primary, voter, None, |traffic, host| {
            done(if remote_primary {
                traffic
            } else {
                &host.traffic
            })
        })
        .await?;
        Ok(if remote_primary {
            &mut self.traffic
        } else {
            &mut primary.traffic
        })
    }

    async fn drive_until(
        &mut self,
        primary: &mut Participant,
        voter: &mut Participant,
        hold_primary: Option<ActionKind>,
        done: impl Fn(&Traffic, &Participant) -> bool,
    ) -> Result<()> {
        let until = Instant::now() + Duration::from_secs(12);
        loop {
            self.process.check_alive().map_err(err)?;
            for reverse in [false, true] {
                let (host, other) = if reverse {
                    (&mut *voter, &mut *primary)
                } else {
                    (&mut *primary, &mut *voter)
                };
                host.owner.drive(Instant::now())?;
                if let Some(error) = host.owner.control().peer_command_error() {
                    return Err(error.into());
                }
                let (id, link) = host.route_to(&self.launch.node)?;
                if let Some(frame) = link.receive(Instant::now()).await? {
                    if !matches!(host.owner.admit_peer(id, frame)?, Admission::Accepted) {
                        return Err("unexpected process peer backpressure".into());
                    }
                }

                if let Some(action) = host.owner.control().offers().into_iter().next() {
                    if !reverse && Some(action.kind) == hold_primary {
                        continue;
                    }
                    match &action.destination {
                        Destination::Peer(target) if target == &self.launch.node => {
                            host.write_action(&action).await?;
                        }
                        Destination::Peer(_) => host.dispatch(Some(other), action).await?,
                        Destination::Manager(_) => host.dispatch(None, action).await?,
                    }
                }
            }
            receive_report(&self.launch, &self.fm, &mut self.traffic, Instant::now()).await?;
            if done(&self.traffic, primary) {
                return Ok(());
            }
            if Instant::now() >= until {
                return Err(format!(
                    "process admission stalled: {:?} / {:?}",
                    primary.owner.pending(),
                    voter.owner.pending()
                ));
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

async fn exercise(
    old: &mut Original,
    primary: &mut Participant,
    voter: &mut Participant,
    ledger: &mut Ledger,
    loss: Loss,
    executable: &Path,
    retirements: &[Cut],
) -> Result<()> {
    for host in [&mut *primary, &mut *voter] {
        old.connect(host).await?;
        let placement = &mut ledger.placements[usize::from(host.launch.placement - 1)];
        placement.bootstrap = Bootstrap::Metadata;
        placement.admit_profile(host.profile.clone())?;
    }
    let lost = usize::from(old.launch.placement - 1);
    let leader = usize::from(primary.launch.placement - 1);
    let generation = old.launch.generation.clone();
    let initial = &ledger.placements[0];
    let add = add_body(
        &initial.launch,
        initial.profile.as_ref().ok_or("missing app")?,
    );
    ledger.accept(Command {
        op: "primary".into(),
        action: "create".into(),
        node: Some(1),
        ..Command::default()
    })?;
    let traffic = old
        .primary_command(
            primary,
            voter,
            add_primary_message(&add, &generation).map_err(err)?,
            |t| t.added,
        )
        .await?;
    let reply = traffic.add_reply.take().ok_or("missing AddPrimaryReply")?;
    let endpoint = reply.replica.service_endpoint.clone();
    let redirect = matches!(loss, Loss::Redirect(_));
    if redirect {
        fs::write(
            primary
                .work()
                .join(fube_data::provider::fixture::DROP_REPLICATION_FROM_FILE),
            &reply.replica.replication_endpoint,
        )
        .map_err(err)?;
    }
    ledger.reply(0, reply, false)?;
    if !redirect {
        seed_write(primary, &endpoint).await?;
    }
    for destination in 1..=2 {
        let build = ledger.request_idle_on(destination, Instant::now())?;
        let traffic = old
            .primary_command(
                primary,
                voter,
                add_replica_message(&build, &generation).map_err(err)?,
                |t| !t.idle_adds.is_empty(),
            )
            .await?;
        ledger.idle_reply(0, traffic.idle_adds.remove(0))?;
    }
    let initial = ledger.request_configuration(Instant::now())?;
    let traffic = old
        .primary_command(
            primary,
            voter,
            do_reconfiguration_message(&initial, &generation).map_err(err)?,
            |t| t.configuration.is_some(),
        )
        .await?;
    ledger.configuration_reply(0, traffic.configuration.take().unwrap())?;
    if ledger.configuration_status()["ready"] != true {
        return Err("three-voter admission failed".into());
    }
    if redirect {
        seed_write(primary, &endpoint).await?;
    } else if !data_request(&endpoint, b"write-more\n")
        .await?
        .contains("committed=2")
    {
        return Err("three-voter write failed".into());
    }
    let proof = old.kill().await?;
    let closed = primary.close_extra().await?;
    voter.close_extra().await?;
    let placement = Placement {
        node: old.launch.node.clone(),
        replica: old.launch.replica,
        incarnation: old.launch.incarnation,
    };
    ledger.record_node_down(lost, proof)?;
    let intent = ledger
        .reconfigure_node_down(lost)?
        .ok_or("missing NodeDown intent")?;
    if matches!(loss, Loss::Promotion | Loss::Admission) {
        fs::write(
            primary.work().join("local-current-configuration.block"),
            b"hold",
        )
        .map_err(err)?;
    }
    primary
        .input(do_reconfiguration_message(&intent, &generation).map_err(err)?)
        .await?;
    if let Loss::Redirect(cut) = loss {
        return Box::pin(redirect::exercise(primary, voter, ledger, intent, cut)).await;
    }
    let exited = (closed, placement);
    if retirements.is_empty() {
        recover(primary, voter, loss, Some(&exited), |header, _| {
            do_reconfiguration_message(&intent, header).map_err(err)
        })
        .await?;
    }
    if loss == Loss::SurvivorBeforeRetry {
        assert!(ledger.prepare_node_restart(lost).is_err());
        return Ok(());
    }
    pump(primary, voter, |p, _| p.traffic.configuration.is_some()).await?;
    let reply = primary.traffic.configuration.take().unwrap();
    ledger.configuration_reply(leader, reply.clone())?;
    if ledger.swap.as_ref().and_then(|s| s.reply.as_ref()) != Some(&reply) {
        return Err("FM rejected the replayed NodeDown result".into());
    }
    let endpoint = ledger.placements[leader]
        .endpoint
        .as_ref()
        .ok_or("no new Primary")?;
    if !data_request(endpoint, b"read\n")
        .await?
        .contains("committed=2")
        || !data_request(endpoint, b"write-final\n")
            .await?
            .contains("committed=3")
        || primary.calls("role Primary") != 1
        || voter.calls("role ActiveSecondary") != 1
    {
        return Err("lost committed state or repeated a survivor role change".into());
    }
    let second = if !retirements.is_empty() {
        let mut previous = exited;
        for &cut in retirements {
            previous = Box::pin(retirement::exercise(
                ledger, lost, primary, voter, executable, cut, &previous,
            ))
            .await?;
            if cut.blocks_replacement() {
                return Ok(());
            }
        }
        RepairLoss::None
    } else {
        match loss {
            Loss::PrimaryExit | Loss::SecondaryExit => RepairLoss::Activation(exited),
            Loss::Promotion | Loss::Admission => RepairLoss::Build(exited),
            _ => RepairLoss::None,
        }
    };
    Box::pin(replace(ledger, lost, primary, voter, second)).await
}

enum RepairLoss {
    None,
    Build((BindingId, Placement)),
    Activation((BindingId, Placement)),
}

fn assign(
    ledger: &mut Ledger,
    lost: usize,
    primary: &mut Participant,
    voter: &mut Participant,
) -> Result<(Launch, AddInstance)> {
    let predecessor = ledger.placements[lost].observed_body()?;
    let old = predecessor.replica.node.clone();
    let mut launch = ledger.prepare_node_restart(lost)?;
    assert_eq!(launch.node.id, old.id);
    assert!(launch.node.instance > old.instance);
    assert!(launch.replica > predecessor.replica.id);
    assert!(launch.incarnation > predecessor.replica.instance);
    launch.fm = primary.launch.fm.clone();
    launch.generation = primary.launch.generation.clone();
    ledger.install_node_restart(lost, launch.clone())?;
    for survivor in [&mut *primary, &mut *voter] {
        let peer = survivor
            .launch
            .peers
            .iter_mut()
            .find(|p| p.node == old)
            .ok_or("missing old placement")?;
        survivor
            .owner
            .replace_peer_after_fencing(
                &old,
                Placement {
                    node: launch.node.clone(),
                    replica: launch.replica,
                    incarnation: launch.incarnation,
                },
            )
            .map_err(err)?;
        peer.node = launch.node.clone();
        peer.session = launch.session.clone();
        peer.replica = launch.replica;
        peer.incarnation = launch.incarnation;
    }
    Ok((launch, predecessor))
}

async fn replace(
    ledger: &mut Ledger,
    lost: usize,
    primary: &mut Participant,
    voter: &mut Participant,
    second: RepairLoss,
) -> Result<()> {
    let (launch, predecessor) = assign(ledger, lost, primary, voter)?;
    let (source, target) = peer_links(&primary.launch, &launch).await?;
    let (voter_link, extra) = peer_links(&voter.launch, &launch).await?;
    primary.bind_extra(source)?;
    voter.bind_extra(voter_link)?;
    // Even on the new Channel with a current generation, the predecessor's
    // reply cannot be admitted as evidence about the new incarnation.
    let stale = CreateReplicaReply {
        unit: predecessor.unit,
        replica: predecessor.replica,
        error: 0,
    };
    target
        .send(create_replica_reply_message(&stale, &launch.generation).map_err(err)?)
        .await?;
    let (id, link) = primary.route_to(&launch.node)?;
    let frame = link
        .receive(wire::deadline())
        .await?
        .ok_or("missing stale reply")?;
    if primary.owner.admit_peer(id, frame).is_ok() {
        return Err("replacement admitted the predecessor reply".into());
    }
    let mut fresh = Participant::attach_logical(&launch, target, true).await?;
    let result = async {
        fresh.bind_extra(extra)?;
        rebuild(ledger, primary, voter, &mut fresh, second).await
    }
    .await;
    result.and(fresh.shutdown().await)
}

fn retry_build(
    ledger: &mut Ledger,
    leader: usize,
    tick: &mut Instant,
    build: &AddReplica,
) -> Result<AddReplica> {
    *tick += Duration::from_secs(11);
    let retry = ledger
        .idle_retry(leader, *tick)
        .ok_or("missing FM repair retry")?;
    assert_eq!(&retry, build);
    Ok(retry)
}

async fn rebuild(
    ledger: &mut Ledger,
    primary: &mut Participant,
    voter: &mut Participant,
    fresh: &mut Participant,
    second: RepairLoss,
) -> Result<()> {
    let launch = fresh.launch.clone();
    let lost = usize::from(launch.placement - 1);
    let destination = &mut ledger.placements[lost];
    destination.bootstrap = Bootstrap::Metadata;
    destination.link_alive = true;
    destination.admit_profile(fresh.profile.clone())?;
    if !ledger.begin_node_replica_rebuild(lost, lost)? {
        return Err("no fresh rebuild".into());
    }
    let build = ledger.repair.as_ref().unwrap().build.body.clone();
    let leader = usize::from(primary.launch.placement - 1);
    let builds = primary.calls("build_replica");
    let creates = primary.creates;
    primary
        .input(add_replica_message(&build, &launch.generation).map_err(err)?)
        .await?;
    let mut tick = Instant::now();
    let build_held = |p: &Participant| {
        p.owner
            .control()
            .offers()
            .iter()
            .any(|a| a.kind == ActionKind::AddReplicaReply)
    };
    if leader == 0 {
        // The unchanged Primary's first RAP request cleans the retired
        // remote. Only a later exact FM retry starts the replacement copy.
        for _ in 0..4 {
            let retry_at = Instant::now() + Duration::from_millis(100);
            drive_group(&mut [primary, voter, fresh], |hosts| {
                build_held(hosts[0])
                    || (Instant::now() >= retry_at
                        && hosts[0]
                            .owner
                            .control()
                            .snapshot()
                            .committed
                            .is_some_and(|state| {
                                state
                                    .remote_idle(&launch.node)
                                    .is_some_and(|r| r.build.is_some())
                            }))
            })
            .await?;
            if build_held(primary) {
                break;
            }
            let retry = retry_build(ledger, leader, &mut tick, &build)?;
            primary
                .input(add_replica_message(&retry, &launch.generation).map_err(err)?)
                .await?;
        }
    }
    if let RepairLoss::Build(ref exited) = second {
        drive_group(&mut [primary, voter, fresh], |hosts| build_held(hosts[0])).await?;
        let before = Box::pin(reconcile_repair(
            primary,
            voter,
            fresh,
            exited,
            ActionKind::AddReplicaReply,
        ))
        .await?;
        let retry = retry_build(ledger, leader, &mut tick, &build)?;
        replay(primary, voter, Loss::Unsent, None, &before, |header, _| {
            add_replica_message(&retry, header).map_err(err)
        })
        .await?;
    }
    drive_group(&mut [primary, voter, fresh], |hosts| {
        !hosts[0].traffic.idle_adds.is_empty()
    })
    .await
    .map_err(|e| format!("build: {e}"))?;
    let ready = primary.traffic.idle_adds.remove(0);
    ledger.idle_reply(leader, ready)?;
    let stable = primary
        .owner
        .control()
        .snapshot()
        .committed
        .ok_or("missing Primary")?;
    let mut repairs = stable
        .remote_idles
        .iter()
        .filter(|r| r.body.replica.0.unit == build.unit);
    let membership = ledger.current_membership()?;
    if !repairs
        .next()
        .is_some_and(|r| r.target == launch.node && r.ready)
        || repairs.next().is_some()
        || stable.body.unit != build.unit
        || membership.unit != build.unit
        || membership.replicas.0.len() != 2
    {
        return Err("expected one fresh repair Idle at the survivor epoch".into());
    }
    if fresh
        .owner
        .control()
        .snapshot()
        .committed
        .is_none_or(|s| s.body.replica.current_role != NativeReplicaRole::Idle)
        || fresh.calls("role ActiveSecondary") != 0
        || fresh.calls("role Primary") != 0
        || membership
            .replicas
            .0
            .iter()
            .any(|r| r.node == launch.node && r.current_role.is_active())
    {
        return Err("build admitted a voter".into());
    }
    let admission = ledger
        .start_repair_configuration(Instant::now())?
        .ok_or("FM refused repair admission")?;
    assert_eq!(admission.configuration.unit.previous, build.unit.current);
    assert_eq!(
        admission.configuration.unit.current.configuration,
        build.unit.current.configuration + 1
    );
    primary
        .input(do_reconfiguration_message(&admission, &primary.launch.generation).map_err(err)?)
        .await?;
    if let RepairLoss::Activation(ref exited) = second {
        Box::pin(recover_activation(
            ledger, primary, voter, fresh, exited, &admission,
        ))
        .await?;
    }
    drive_group(&mut [primary, voter, fresh], |hosts| {
        hosts[0].traffic.configuration.is_some()
    })
    .await
    .map_err(|e| format!("admission: {e}"))?;
    ledger.configuration_reply(leader, primary.traffic.configuration.take().unwrap())?;
    if ledger
        .repair
        .as_ref()
        .and_then(|r| r.configuration.as_ref())
        .is_none_or(|c| c.reply.is_none())
        || primary.calls("build_replica") != builds + 1
        || primary.creates != creates + 1
        || fresh.calls("open") != 1
        || fresh.calls("role ActiveSecondary") != 1
    {
        return Err("replacement was not admitted exactly once".into());
    }
    let transfer = ledger.request_primary_transfer_to(lost, Instant::now())?;
    primary
        .input(do_reconfiguration_message(&transfer, &primary.launch.generation).map_err(err)?)
        .await?;
    drive_group(&mut [primary, voter, fresh], |hosts| {
        hosts[2].traffic.configuration.is_some()
    })
    .await
    .map_err(|e| format!("transfer: {e}"))?;
    ledger.configuration_reply(lost, fresh.traffic.configuration.take().unwrap())?;
    let endpoint = ledger.placements[lost]
        .endpoint
        .as_ref()
        .ok_or("FM rejected transfer to replacement")?;
    if !data_request(endpoint, b"read\n")
        .await?
        .contains("committed=3")
        || !data_request(endpoint, b"write 4\n")
            .await?
            .contains("committed=4")
    {
        return Err("replacement lost acknowledged data".into());
    }
    Ok(())
}

async fn recover_activation(
    ledger: &mut Ledger,
    primary: &mut Participant,
    voter: &mut Participant,
    fresh: &mut Participant,
    exited: &(BindingId, Placement),
    admission: &DoReconfiguration,
) -> Result<()> {
    drive_group(&mut [primary, voter, fresh], |hosts| {
        hosts[2]
            .owner
            .control()
            .offers()
            .iter()
            .any(|a| a.kind == ActionKind::ActivateReply)
    })
    .await?;
    let state = primary
        .owner
        .control()
        .snapshot()
        .committed
        .ok_or("missing repair Primary")?;
    if primary.owner.inventory_ready()
        || !state.reconfiguration.as_ref().is_some_and(|c| {
            c.stage == ra::ConfigurationStage::Activate && c.request == admission.configuration
        })
    {
        return Err("expected pending replacement activation".into());
    }
    let before = reconcile_repair(
        primary,
        voter,
        fresh,
        exited,
        ActionKind::DoReconfigurationReply,
    )
    .await?;
    let retry = ledger
        .configuration_retry(Instant::now() + Duration::from_secs(11))
        .ok_or("missing exact repair retry")?;
    assert_eq!(&retry, admission);
    replay(
        primary,
        voter,
        Loss::Admission,
        None,
        &before,
        |header, _| do_reconfiguration_message(&retry, header).map_err(err),
    )
    .await
}

async fn reconcile_repair(
    primary: &mut Participant,
    voter: &mut Participant,
    fresh: &mut Participant,
    (closed, old): &(BindingId, Placement),
    kind: ActionKind,
) -> Result<Vec<PendingAction>> {
    let prior = primary.launch.generation.number.clone();
    let previous_fm = primary.fm_id;
    // A.2 joined on the first successor; B and C have already handed over once.
    fresh.reconnect().await?;
    primary.reconnect().await?;
    voter.reconnect().await?;
    drive_group(&mut [primary, voter, fresh], |hosts| {
        hosts.iter().all(|h| h.owner.inventory_ready())
            && hosts[0]
                .owner
                .control()
                .pending_fm_replies()
                .next()
                .is_some()
    })
    .await?;
    let state = primary
        .owner
        .control()
        .snapshot()
        .committed
        .ok_or("missing completed repair")?;
    let stable = state
        .configuration
        .as_ref()
        .ok_or("missing completed membership")?;
    let before = primary.owner.pending().actions;
    let [held] = before.as_slice() else {
        return Err("expected a single held repair result".into());
    };
    if stable.replicas.0.len() != 3
        || held.kind != kind
        || !primary.owner.control().offers().is_empty()
    {
        return Err("replacement did not finish on the original generation".into());
    }
    let successor = primary.launch.generation.clone();
    for host in [&*primary, &*voter, &*fresh] {
        let generation = host.owner.control().generation_state();
        if generation.receive != prior
            || generation.send != prior
            || host.launch.generation != successor
            || host.launch.fm != primary.launch.fm
        {
            return Err("mixed replacement recovery rounds".into());
        }
    }
    let idle = fresh
        .inventory()
        .await?
        .ok_or("missing replacement inventory")?;
    let secondary = voter.inventory().await?.ok_or("missing voter inventory")?;
    let leader = primary
        .inventory()
        .await?
        .ok_or("missing Primary inventory")?;
    assert!(
        leader.report_from_primary && !secondary.report_from_primary && !idle.report_from_primary
    );
    check_membership(&leader, stable)?;
    if kind == ActionKind::AddReplicaReply {
        let mut voters = stable.clone();
        voters.replicas.0.retain(|r| r.node != fresh.launch.node);
        check_membership(&secondary, &voters)?;
        let mut opened = stable
            .replicas
            .0
            .iter()
            .find(|r| r.node == fresh.launch.node)
            .unwrap()
            .clone();
        assert_eq!(opened.current_role, NativeReplicaRole::Idle);
        opened.state = NativeReplicaState::InBuild;
        opened.first_lsn = -1;
        opened.last_lsn = -1;
        assert!(!idle.local_deleted);
        assert_eq!(idle.unit, stable.unit);
        assert_eq!(idle.service, stable.service);
        assert_eq!(idle.replicas.0.len(), 1);
        assert_eq!(idle.replicas.0[0].description, opened);
    } else {
        check_membership(&secondary, stable)?;
        check_membership(&idle, stable)?;
    }
    voter.owner.activate_fm(voter.fm_id)?;
    fresh.owner.activate_fm(fresh.fm_id)?;
    assert!(primary
        .owner
        .authorize_replay(previous_fm, held.id)
        .is_err());
    assert!(primary
        .owner
        .authorize_replay_after_peer_exit(primary.fm_id, held.id, *closed, old)
        .is_err());
    assert!(primary.owner.activate_fm(primary.fm_id).is_err());
    assert_eq!(primary.owner.pending().actions, before);
    Ok(before)
}

pub(crate) async fn run(
    launches: &[Launch; 3],
    executable: &Path,
    loss: Loss,
    retirements: &[Cut],
) -> Result<()> {
    let (lost, leader, survivor) = if matches!(loss, Loss::SecondaryExit | Loss::Admission) {
        (2, 0, 1)
    } else {
        (0, 1, 2)
    };
    let (mut old, mut ledger) = Original::spawn(launches, executable, lost).await?;
    let (source, target) = peer_links(&launches[leader], &launches[survivor]).await?;
    let mut primary = Participant::logical(&launches[leader], source).await?;
    let result = async {
        let mut voter = Participant::logical(&launches[survivor], target).await?;
        let result = Box::pin(exercise(
            &mut old,
            &mut primary,
            &mut voter,
            &mut ledger,
            loss,
            executable,
            retirements,
        ))
        .await;
        if result.is_err() {
            let _ = fs::write(primary.work().join("local-copy-state.release"), b"cleanup");
            let _ = fs::write(
                primary.work().join("local-idle-removal.release"),
                b"cleanup",
            );
            let _ = fs::write(
                primary.work().join("local-idle-removal-retry.release"),
                b"cleanup",
            );
            let _ = fs::write(
                primary.work().join("local-current-configuration.release"),
                b"cleanup",
            );
        }
        result.and(voter.shutdown().await)
    }
    .await;
    result.and(primary.shutdown().await)
}
