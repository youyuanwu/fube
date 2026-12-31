use crate::{
    fm::{self, Accepted, AppLaunch, Bootstrap, Command, Ledger},
    profile::*,
    wire,
};
use fube_ra::protocol::*;
use fube_ra::protocol::{NativeReplicaRole, NativeReplicaState};
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use tokio::time::Instant;
use wire::{FmReport, Link, NodeClient, NodeRequest, Target, Targets};

mod commit;
mod reopen;
use commit::{Action, CommitQueue};

pub(crate) enum RecoveryStep<'a> {
    Phase(&'a Bootstrap),
    CheckSurvivors(&'a Manager),
    #[cfg(test)]
    LostRemovalReply,
    AppRequested,
    Launch,
    HostReported,
    Registered(&'a RecoveredHost),
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RaCrash {
    Phase(Bootstrap),
    LostRemovalReply,
    BeforeLaunch,
    BeforeObservation,
    Registered,
    PeerReady(usize),
    PeerConnected(usize),
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum HostingGate {
    Prepare,
    Launch,
    Publish,
    Admit,
    BindPeer(usize),
    AcceptPeer(usize),
    ConfirmPeer(usize),
    FencePeer(usize),
}

#[cfg(test)]
pub(crate) struct HostingPause {
    pub(crate) gate: HostingGate,
    pub(crate) reached: tokio::sync::oneshot::Sender<()>,
    pub(crate) resume: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(test)]
impl RaCrash {
    pub(crate) fn matches(&self, step: &RecoveryStep<'_>) -> bool {
        match (self, step) {
            (Self::Phase(expected), RecoveryStep::Phase(actual)) => expected == *actual,
            (Self::BeforeLaunch, RecoveryStep::AppRequested)
            | (Self::BeforeObservation, RecoveryStep::HostReported)
            | (Self::Registered, RecoveryStep::Registered(_)) => true,
            _ => false,
        }
    }
}

pub(crate) struct Connection {
    pub(crate) launch: Launch,
    pub(crate) node_pid: u32,
    pub(crate) link: Option<Link>,
    pub(crate) metadata: Option<Metadata>,
}
impl Connection {
    pub(crate) fn generation(&self) -> GenerationHeader {
        self.link
            .as_ref()
            .map(Link::generation)
            .unwrap_or_else(|| self.launch.generation.clone())
    }
}

#[derive(Clone)]
struct MessageTask {
    index: usize,
    node: NodeInstance,
    link: Link,
    generation: GenerationHeader,
    report: FmReport,
}

struct MessageUpdate {
    next: Box<Ledger>,
    actions: Vec<Action>,
}

/// Deployment-bound FM authority over native Node sessions; never spawns a Node.
pub struct Manager {
    pub(crate) profile: ServiceProfile,
    pub(crate) deployment: String,
    pub(crate) ledger: Ledger,
    pub(crate) children: Vec<Connection>,
    pub(crate) finished: Option<Value>,
    pub(crate) targets: Targets,
    pub(crate) progressing_io: bool,
    #[cfg(test)]
    pub(crate) crash_ra_at: Option<RaCrash>,
    #[cfg(test)]
    pub(crate) hosting_pause: Option<HostingPause>,
    commits: CommitQueue,
}
impl Manager {
    /// Move the only FM owner into the retained RA restart. The supervisor
    /// serves a frozen status snapshot and fences commands until it returns.
    pub(crate) fn take_for_ra_restart(&mut self) -> Result<Self> {
        self.check_update_admission()?;
        let inactive = Self {
            profile: self.profile,
            deployment: self.deployment.clone(),
            ledger: Ledger::new([]),
            children: Vec::new(),
            finished: None,
            targets: Targets::new(self.children[0].launch.fm.clone(), vec![])?,
            progressing_io: false,
            #[cfg(test)]
            crash_ra_at: None,
            #[cfg(test)]
            hosting_pause: None,
            commits: CommitQueue::new(),
        };
        Ok(std::mem::replace(self, inactive))
    }

    // Fence prior ordered ingress without claiming native completion or cancelling a consuming pump.
    pub(crate) async fn quiesce(&mut self) -> Result<()> {
        self.commits.advance(&mut self.ledger, true).await?;
        if self.commits.retry_task().is_some() {
            self.process_message_task().await?;
        }
        self.finished = Some(json!({"state":"closing"}));
        for index in 0..self.children.len() {
            if !self.ledger.placements[index].link_alive {
                continue;
            }
            let Some(link) = self.children[index].link.clone() else {
                continue;
            };
            let generation = link.generation();
            let request = link.generation_proposal(&generation);
            tokio::pin!(request);
            let reply = loop {
                tokio::select! {
                    biased;
                    reply = &mut request => break reply?,
                    _ = std::future::ready(()) => {}
                }
                for peer in 0..self.children.len() {
                    if self.ledger.placements[peer].link_alive {
                        self.pump(peer).await?;
                    }
                }
            };
            if reply.proposed != generation.number || reply.error != 0 {
                return Err(
                    "FM shutdown ingress fence was not processed by the original Node".into(),
                );
            }
        }
        Ok(())
    }

    pub(crate) fn host_cleanup_owners(&self) -> Vec<HostCleanupOwner> {
        self.ledger
            .placements
            .iter()
            .enumerate()
            .flat_map(|(node, placement)| {
                self.ledger
                    .repair_history
                    .iter()
                    .chain(self.ledger.repair.iter())
                    .filter(move |repair| {
                        !repair.uses_spare()
                            && repair.predecessor.replica.node == placement.launch.node
                    })
                    .map(move |repair| HostCleanupOwner {
                        node,
                        replica: repair.predecessor.replica.id,
                        incarnation: repair.predecessor.replica.instance,
                        old_profile: repair.old_profile.clone(),
                        host_admitted: repair.profile.is_some(),
                    })
            })
            .collect()
    }

    pub(crate) async fn close(&mut self) -> Result<()> {
        self.finished = Some(json!({"state":"closed"}));
        let mut errors = Vec::new();
        if let Err(error) = self.commits.close(&mut self.ledger).await {
            errors.push(error);
        }
        self.synchronize_metadata();
        for child in &mut self.children {
            if let Some(link) = child.link.take() {
                if let Err(error) = link.close().await {
                    errors.push(error);
                }
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
    pub(crate) fn new(launches: Vec<Launch>) -> Result<Self> {
        let first = launches
            .first()
            .ok_or("FM requires a nonempty static Node pool")?;
        first
            .profile
            .control_profile()
            .validate_node_pool(launches.len())?;
        for (index, launch) in launches.iter().enumerate() {
            launch.validate()?;
            if usize::from(launch.placement) != index + 1
                || launch.profile != first.profile
                || launch.deployment != first.deployment
                || launch.parent_pid != first.parent_pid
                || launch.fm != first.fm
                || launch.generation != first.generation
                || launches[..index].iter().any(|prior| {
                    prior.node.id == launch.node.id
                        || prior.session == launch.session
                        || prior.directory == launch.directory
                })
                || launch.peers.iter().any(|peer| {
                    !launches.iter().any(|other| {
                        other.node == peer.node
                            && other.session == peer.session
                            && other.partition == peer.partition
                            && other.replica == peer.replica
                            && other.incarnation == peer.incarnation
                    })
                })
            {
                return Err("FM requires one exact ordered original topology".into());
            }
        }
        let targets = Targets::new(
            first.fm.clone(),
            launches
                .iter()
                .map(|launch| {
                    Target::new(
                        launch.node.clone(),
                        wire::Role::Fm,
                        None,
                        launch.generation.clone(),
                    )
                })
                .collect::<Result<Vec<_>>>()?,
        )?;
        Ok(Self {
            profile: first.profile,
            deployment: first.deployment.clone(),
            ledger: Ledger::new(launches),
            children: Vec::new(),
            finished: None,
            targets,
            progressing_io: false,
            #[cfg(test)]
            crash_ra_at: None,
            #[cfg(test)]
            hosting_pause: None,
            commits: CommitQueue::new(),
        })
    }

    pub(crate) async fn attach(&mut self, index: usize, metadata: Metadata) -> Result<Metadata> {
        self.attach_with_progress(index, metadata, |_| {
            Err("missing recovered Hosting owner".into())
        })
        .await
    }

    #[cfg(test)]
    pub(crate) async fn pause_hosting(&mut self, gate: HostingGate) -> Result<()> {
        if let Some(pause) = self.hosting_pause.take_if(|p| p.gate == gate) {
            let _ = pause.reached.send(());
            pause.resume.await.map_err(err)?;
        }
        Ok(())
    }

    pub(crate) async fn attach_with_progress(
        &mut self,
        index: usize,
        metadata: Metadata,
        mut recovered: impl FnMut(RecoveryStep<'_>) -> Result<()> + Send,
    ) -> Result<Metadata> {
        if self.commits.busy() {
            return Err("FM update owner is awaiting its original commit/actions".into());
        }
        let launch = self
            .ledger
            .placements
            .get(index)
            .ok_or("all original Nodes already attached")?
            .launch
            .clone();
        if metadata.pid == 0
            || self.finished.is_some()
            || index > self.children.len()
            || self.ledger.placements[index].bootstrap != Bootstrap::NodeUp
            || self.children.get(index).is_some_and(|child| {
                child.link.is_some() || (child.node_pid != 0 && child.node_pid != metadata.pid)
            })
        {
            return Err("invalid original Node attachment".into());
        }
        if index == self.children.len() {
            let connection = Connection {
                launch: launch.clone(),
                node_pid: metadata.pid,
                link: None,
                metadata: None,
            };
            Self::check_metadata(&connection, &metadata, false)?;
            self.children.push(connection);
        } else if self.children[index].node_pid == 0 {
            let expected = Connection {
                launch: launch.clone(),
                node_pid: metadata.pid,
                link: None,
                metadata: None,
            };
            Self::check_metadata(&expected, &metadata, false)?;
            self.children[index].node_pid = metadata.pid;
        }
        self.validate_metadata(index, &metadata, false)?;
        self.children[index].metadata = Some(metadata.clone());
        let end = Instant::now()
            + if self.ledger.placements[index].restart_inventory.is_some() {
                crate::restart::RA_BOOTSTRAP_TIMEOUT + Duration::from_secs(10)
            } else {
                Duration::from_secs(30)
            };
        let resuming = self.ledger.placements[index].restart_inventory.is_some();
        let mut phase = Bootstrap::NodeUp;
        if resuming {
            recovered(RecoveryStep::Phase(&phase))?;
        }
        self.targets.set_address(&launch.node, metadata.address)?;
        self.children[index].link = Some(self.targets.connect(&launch.node, end).await?);
        self.ledger.placements[index].link_alive = true;
        loop {
            if let Err(error) = self.pump(index).await {
                if self.commits.reply_failed {
                    eprintln!("FM bootstrap reply retired after commit: {error}");
                } else {
                    return Err(error);
                }
            }
            if resuming && phase != self.ledger.placements[index].bootstrap {
                phase = self.ledger.placements[index].bootstrap.clone();
                #[cfg(test)]
                if phase == Bootstrap::RestartRemoval
                    && self.crash_ra_at == Some(RaCrash::LostRemovalReply)
                {
                    self.crash_ra_at = None;
                    let link = self.children[index].link.as_ref().unwrap();
                    let reply = link.receive(end).await?.ok_or("missing deletion reply")?;
                    assert_eq!(reply.action()?, "DeleteReplicaReply");
                    recovered(RecoveryStep::LostRemovalReply)?;
                }
                if phase == Bootstrap::Metadata {
                    let inventory = self.ledger.placements[index]
                        .restart_inventory
                        .as_mut()
                        .ok_or("missing recovered inventory")?;
                    if !matches!(inventory.app_launch, AppLaunch::NotPrepared) {
                        return Err("duplicate recovered Hosting preparation".into());
                    }
                    inventory.app_launch = AppLaunch::Withheld(Box::new(metadata.clone()));
                    #[cfg(test)]
                    self.pause_hosting(HostingGate::Prepare).await?;
                    if launch.profile.configured_inventory() {
                        recovered(RecoveryStep::CheckSurvivors(self))?;
                    }
                }
                recovered(RecoveryStep::Phase(&phase))?;
                #[cfg(test)]
                if phase == Bootstrap::Metadata {
                    self.pause_hosting(HostingGate::Launch).await?;
                }
            }
            if resuming && phase == Bootstrap::Metadata {
                self.advance_recovered_app(index, &mut recovered).await?;
            }
            if self.ledger.placements[index].bootstrap == Bootstrap::Metadata
                && launch
                    .directory
                    .join("profile.json")
                    .try_exists()
                    .map_err(err)?
            {
                let metadata: Metadata = read_json(&launch.directory.join("profile.json"))?;
                self.validate_metadata(index, &metadata, true)?;
                if resuming {
                    #[cfg(test)]
                    self.pause_hosting(HostingGate::Admit).await?;
                    let host = self.recovered_host(index)?;
                    if host.metadata != metadata {
                        return Err("profile changed after recovered host observation".into());
                    }
                    host.observe_live(&launch)?;
                    if launch.profile.configured_inventory() {
                        recovered(RecoveryStep::CheckSurvivors(self))?;
                    }
                }
                self.ledger.placements[index]
                    .admit_profile(metadata.profile.clone().ok_or("missing actual profile")?)?;
                self.children[index].metadata = Some(metadata.clone());
                return Ok(metadata);
            }
            if Instant::now() >= end {
                return Err("native bootstrap/profile startup deadline".into());
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    fn recovered_host(&self, index: usize) -> Result<&RecoveredHost> {
        self.ledger.placements[index]
            .restart_inventory
            .as_ref()
            .and_then(|inventory| inventory.host.as_deref())
            .ok_or_else(|| "missing recovered host owner".into())
    }

    async fn advance_recovered_app(
        &mut self,
        index: usize,
        recovered: &mut impl FnMut(RecoveryStep<'_>) -> Result<()>,
    ) -> Result<()> {
        let owner = &self.children[index];
        let inventory = self.ledger.placements[index]
            .restart_inventory
            .as_mut()
            .ok_or("missing recovered inventory")?;
        match &inventory.app_launch {
            AppLaunch::NotPrepared => return Err("recovered Hosting was not prepared".into()),
            AppLaunch::Withheld(listener) => {
                let path = owner.launch.directory.join("app-request.json");
                if !path.try_exists().map_err(err)? {
                    return Ok(());
                }
                let request: Metadata = read_json(&path)?;
                Self::check_metadata(owner, &request, false)?;
                if &request != listener.as_ref() {
                    return Err("recovered app request changed listener".into());
                }
                recovered(RecoveryStep::AppRequested)?;
                if owner.launch.profile.configured_inventory() {
                    recovered(RecoveryStep::CheckSurvivors(self))?;
                }
                // Even an uncertain pipe write burns the permission.
                self.ledger.placements[index]
                    .restart_inventory
                    .as_mut()
                    .expect("withheld launch")
                    .app_launch = AppLaunch::Issued;
                recovered(RecoveryStep::Launch)?;
                #[cfg(test)]
                self.pause_hosting(HostingGate::Publish).await?;
                return Ok(());
            }
            AppLaunch::Issued => {}
        }
        let path = owner.launch.directory.join("recovered-host.json");
        if inventory.host.is_some() || !path.try_exists().map_err(err)? {
            return Ok(());
        }
        recovered(RecoveryStep::HostReported)?;
        let host: RecoveredHost = read_json(&path)?;
        Self::check_metadata(owner, &host.metadata, true)?;
        host.observe_live(&owner.launch)?;
        // Re-fencing needs the live app owner even if publication is refused.
        inventory.host = Some(Box::new(host));
        if owner.launch.profile.configured_inventory() {
            recovered(RecoveryStep::CheckSurvivors(self))?;
        }
        recovered(RecoveryStep::Registered(self.recovered_host(index)?))
    }

    pub(crate) fn validate_metadata(
        &self,
        index: usize,
        metadata: &Metadata,
        profile: bool,
    ) -> Result<()> {
        Self::check_metadata(&self.children[index], metadata, profile)
    }

    fn check_metadata(owner: &Connection, metadata: &Metadata, profile: bool) -> Result<()> {
        if metadata.pid != owner.node_pid
            || metadata.deployment != owner.launch.deployment
            || metadata.session != owner.launch.session
            || metadata.node != owner.launch.node
            || !metadata.address.ip().is_loopback()
            || metadata.address.port() == 0
            || profile != metadata.profile.is_some()
            || metadata
                .peer_address
                .is_some_and(|address| !address.ip().is_loopback() || address.port() == 0)
            || metadata.peer_addresses.len() != owner.launch.peers.len()
            || metadata.peer_address != metadata.peer_addresses.first().copied()
            || metadata
                .peer_addresses
                .iter()
                .enumerate()
                .any(|(i, address)| {
                    !address.ip().is_loopback()
                        || address.port() == 0
                        || metadata.peer_addresses[..i].contains(address)
                })
            || owner.metadata.as_ref().is_some_and(|prior| {
                prior.address != metadata.address || prior.peer_addresses != metadata.peer_addresses
            })
        {
            return Err(
                "startup metadata not from the exact original expected child/session".into(),
            );
        }
        Ok(())
    }
    pub(crate) async fn pump(&mut self, index: usize) -> Result<()> {
        if self.commits.busy() {
            return Err("FM update owner is awaiting its original commit/actions".into());
        }
        self.commits.store_failed = false;
        self.commits.reply_failed = false;
        let Some(link) = self.children[index].link.as_ref() else {
            return Ok(());
        };
        let incoming = link
            .receive(Instant::now() + Duration::from_millis(1))
            .await?;
        let Some(incoming) = incoming else {
            return Ok(());
        };
        self.progressing_io = true;
        let result = self.receive_message(index, incoming).await;
        self.progressing_io = false;
        result
    }
    pub(crate) async fn receive_message(
        &mut self,
        index: usize,
        mut incoming: wire::Incoming,
    ) -> Result<()> {
        let link = self.children[index]
            .link
            .as_ref()
            .ok_or("original node link absent")?
            .clone();
        let action = incoming.action()?;
        let generation = self.children[index].generation();
        match action.as_str() {
            "LFUMUpload" => {
                let (body, reply) = incoming
                    .reply
                    .take()
                    .ok_or("LFUMUpload missing consuming reply authority")?
                    .prepare_lfum_upload(&link)
                    .await?;
                self.update(
                    |ledger| ledger.lfum_upload(index, body),
                    |_, ledger, header| {
                        let header = header.clone();
                        let advance = ledger.generation.as_ref().is_some_and(|round| {
                            round.number == header.number && round.uploads[index].is_some()
                        });
                        Ok(vec![Action::owned(index, async move {
                            let outcome = reply.send((), header.clone()).await?;
                            if advance && outcome == wire::ReplyOutcome::HandedOff {
                                link.advance_generation(&header);
                            }
                            Ok(outcome)
                        })])
                    },
                )
                .await
                .map_err(|error| format!("FM LFUMUpload completion: {error}"))?;
                return Ok(());
            }
            "NodeUp" => {
                let metadata = self.children[index]
                    .metadata
                    .as_ref()
                    .ok_or("missing original listener")?;
                let address = metadata.address;
                let (body, reply) = incoming
                    .reply
                    .take()
                    .ok_or("NodeUp missing consuming reply authority")?
                    .prepare_node_up(&link)
                    .await?;
                self.update(
                    |ledger| {
                        let placement = &mut ledger.placements[index];
                        let mut expected = NodeUp::fresh_stateless(
                            placement.launch.name(),
                            "fube-cluster-local".into(),
                            address,
                            FabricVersionInstance::native_default(),
                        )
                        .map_err(err)?;
                        if let Some(inventory) = &placement.restart_inventory {
                            expected.any_replica_found = inventory.tombstone.is_some();
                        } else {
                            body.validate_fresh_stateless().map_err(err)?;
                        }
                        if body != expected {
                            return Err(
                                "unexpected/stale native NodeUp identity or recovery contents"
                                    .into(),
                            );
                        }
                        let key = crate::model::node_key(&placement.launch.node);
                        if placement.bootstrap == Bootstrap::NodeUp {
                            let previous = ledger.catalog.nodes.get(&key);
                            if previous.is_some_and(|node| {
                                node.instance.instance > placement.launch.node.instance
                            }) {
                                return Err(
                                    "NodeUp cannot regress the canonical Node incarnation".into()
                                );
                            }
                            let (activated, sequence, intent) =
                                previous.map_or((true, 1, None), |node| {
                                    (
                                        node.activated,
                                        node.activation_sequence,
                                        node.activation_intent.clone(),
                                    )
                                });
                            placement.node_description = Some(body.node.clone());
                            placement.activation_sequence =
                                intent.as_ref().map_or(sequence, |intent| intent.sequence);
                            placement.activated =
                                intent.as_ref().map_or(activated, |intent| intent.activate);
                            ledger.catalog.nodes.insert(
                                key.clone(),
                                crate::model::NodeInfo {
                                    instance: placement.launch.node.clone(),
                                    description: placement
                                        .node_description
                                        .clone()
                                        .expect("validated NodeUp"),
                                    is_up: true,
                                    replica_uploaded: false,
                                    activated,
                                    activation_sequence: sequence,
                                    activation_intent: intent,
                                    state_removed: false,
                                    last_updated: std::time::SystemTime::now(),
                                },
                            );
                            placement.bootstrap = Bootstrap::FinalUpload;
                        }
                        let node = ledger
                            .catalog
                            .nodes
                            .get(&key)
                            .ok_or("NodeUp reply requires its canonical Node record")?;
                        let (activated, sequence) = node.activation_intent.as_ref().map_or(
                            (placement.activated, placement.activation_sequence),
                            |intent| (intent.activate, intent.sequence),
                        );
                        let mut ack =
                            NodeUpAck::fresh_activated(body.node.version, sequence).map_err(err)?;
                        ack.activated = activated;
                        Ok(ack)
                    },
                    |_, _, ack| {
                        let ack = ack.clone();
                        Ok(vec![Action::owned(index, async move {
                            reply.send(ack, generation).await
                        })])
                    },
                )
                .await?;
                return Ok(());
            }
            _ => {}
        }
        let report = incoming.fm_report(&link)?;
        self.commits.admit_task(MessageTask {
            index,
            node: self.children[index].launch.node.clone(),
            link,
            generation,
            report,
        })?;
        self.process_message_task().await
    }

    async fn process_message_task(&mut self) -> Result<()> {
        let task = self
            .commits
            .retry_task()
            .ok_or("FM message task is not ready")?;
        match self.build_message_update(task) {
            Ok(Some(update)) => self.submit_task_update(update.next, update.actions).await,
            Ok(None) => {
                self.commits.discard_task();
                Ok(())
            }
            Err(error) => {
                self.commits.discard_task();
                Err(error)
            }
        }
    }

    fn build_message_update(&self, task: MessageTask) -> Result<Option<MessageUpdate>> {
        let MessageTask {
            index,
            node,
            link,
            generation,
            report,
        } = task;
        if self
            .children
            .get(index)
            .is_none_or(|child| child.launch.node != node)
        {
            return Err("retained FM message belongs to a different Node incarnation".into());
        }
        let mut next = Box::new(self.ledger.clone());
        if matches!(report, FmReport::AddReplicaReply(_)) {
            if let Some((receipt, pid)) = self.repair_host_receipt()? {
                next.repaired_host(&receipt, pid)?;
            }
        }
        let mut actions = Vec::new();
        match report {
            FmReport::ReplicaEndpointUpdated(payload) => {
                let (body, owner) = payload.into_parts()?;
                if owner != Owner::Fm {
                    return Err("FMM endpoint publication is gated".into());
                }
                if let Some(reply) = next.endpoint_updated(index, body)? {
                    let request = NodeRequest::replica_endpoint_updated_reply(&reply, &generation)?;
                    actions.push(Action::send(index, &link, request)?);
                }
            }
            FmReport::DoReconfigurationReply(payload) => {
                let (body, owner) = payload.into_parts()?;
                if owner != Owner::Fm {
                    return Err("FMM configuration reply is gated".into());
                }
                if let Some(destination) = next.restart_admission_to_observe() {
                    if self.verify_bound_survivor_apps(destination).is_err() {
                        next.fence_restart_build();
                    }
                }
                next.configuration_reply(index, body)?;
            }
            FmReport::ChangeConfiguration(payload) => {
                let (body, owner) = payload.into_parts()?;
                if owner != Owner::Fm {
                    return Err("FMM candidate redirection is gated".into());
                }
                if let Some(reply) = next.change_configuration(index, body, Instant::now())? {
                    let request = NodeRequest::change_configuration_reply(&reply, &generation)?;
                    actions.push(Action::send(index, &link, request)?);
                    if self.finished.is_none() {
                        let body = &next
                            .swap
                            .as_ref()
                            .ok_or("missing redirected failover")?
                            .body;
                        actions.push(self.configuration_action(&next, body)?);
                    }
                }
            }
            FmReport::DataLossReport(payload) => {
                let (_, owner) = payload.into_parts()?;
                if owner != Owner::Fm {
                    return Err("FMM data-loss reporting is gated".into());
                }
                // A report is not scenario authorization to accept data loss.
                return Ok(None);
            }
            FmReport::GenerationUpdateReject(payload) => {
                let (current, _) = payload.into_parts()?;
                if let Some(round) = &mut next.generation {
                    round.reject(&current)?;
                }
            }
            FmReport::ServiceTypeStatus { enabled, payload } => {
                let (body, _) = payload.into_parts()?;
                let reply = next.type_status(index, enabled, &body)?;
                let request = if enabled {
                    NodeRequest::service_type_enabled_reply(&reply, &generation)
                } else {
                    NodeRequest::service_type_disabled_reply(&reply, &generation)
                }?;
                actions.push(Action::send(index, &link, request)?);
            }
            FmReport::NodeActivationReply { activate, payload } => {
                let (body, owner) = payload.into_parts()?;
                if owner != Owner::Fm {
                    return Err("FMM activation unsupported".into());
                }
                next.node_control_reply(index, activate, body)?;
            }
            FmReport::NodeUpdateServiceReply(payload) => {
                let (body, owner) = payload.into_parts()?;
                if owner != Owner::Fm {
                    return Err("FMM service update unsupported".into());
                }
                next.service_reply(index, body)?;
            }
            FmReport::ReportLoad(payload) => {
                next.load(index, payload.into_parts()?.0)?;
            }
            FmReport::ReplicaUp(payload) => {
                let (body, owner) = payload.into_parts()?;
                if owner != Owner::Fm {
                    return Err("FMM report unsupported".into());
                }
                if next.generation_pending() {
                    return Ok(None); // Rebuild cannot acknowledge inventory without LFUM support.
                }
                let response = next.report(index, &body)?;
                let Some(response) = response else {
                    return Ok(None); // Known retired lifetime: no semantic ACK or link loss.
                };
                if !body.replicas.0.is_empty()
                    && next.placements[index].bootstrap == Bootstrap::Admitted
                {
                    next.down(index);
                }
                let request = NodeRequest::replica_up_reply(&response, &generation)?;
                actions.push(Action::send(index, &link, request)?);
                if next.placements[index].bootstrap == Bootstrap::FinalUpload {
                    next.placements[index].bootstrap =
                        if next.placements[index].restart_inventory.is_some()
                            && !response.replicas.0.is_empty()
                        {
                            Bootstrap::RestartRemoval
                        } else {
                            Bootstrap::Metadata
                        };
                }
            }
            FmReport::ServiceTypeNotification(payload) => {
                let (body, _) = payload.into_parts()?;
                let admitted = next.placements[index].notification(&body)?;
                if !admitted.infos.0.is_empty() {
                    next.placements[index].catalog_notified = true;
                }
                let request = NodeRequest::service_type_notification_reply(&admitted, &generation)?;
                actions.push(Action::send(index, &link, request)?);
            }
            FmReport::AddReplicaReply(payload) => {
                let (body, owner) = payload.into_parts()?;
                if owner != Owner::Fm || !self.profile.peer_replicas() {
                    return Err("AddReplicaReply requires the original peer-idle FM profile".into());
                }
                if let Some(destination) = next.restart_idle_in_state(NativeReplicaState::InBuild) {
                    if self.verify_bound_survivor_apps(destination).is_err() {
                        next.fence_restart_build();
                    }
                }
                next.idle_reply(index, body)?;
            }
            FmReport::RemoveReplicaReply(payload) => {
                let (body, owner) = payload.into_parts()?;
                if owner != Owner::Fm || !self.profile.peer_replicas() {
                    return Err(
                        "RemoveReplicaReply requires the original peer-idle FM profile".into(),
                    );
                }
                next.idle_removal_reply(index, body)?;
            }
            FmReport::LifecycleReply {
                primary,
                removing,
                payload,
            } => {
                if primary != self.children[index].launch.profile.stateful() {
                    return Err("reply action does not match admitted lifecycle profile".into());
                }
                let (body, owner) = payload.into_parts()?;
                if owner != Owner::Fm {
                    return Err("FMM semantic reply unsupported".into());
                }
                let placement = &mut next.placements[index];
                if removing && placement.bootstrap == Bootstrap::RestartRemoval {
                    if !placement
                        .restart_inventory
                        .as_ref()
                        .is_some_and(|inventory| inventory.removed(&body))
                    {
                        return Err("restart needs the exact processed removal reply".into());
                    }
                    next.catalog
                        .edit_replica(&body.unit.id, &body.replica.node, |replica| {
                            replica.flags.deleted = true;
                        })?;
                    placement.bootstrap = Bootstrap::Metadata;
                } else {
                    next.reply(index, body, removing)?;
                }
            }
        }
        next.complete_service_updates();
        Ok(Some(MessageUpdate { next, actions }))
    }
    pub async fn drive(&mut self) {
        if self.finished.is_some() {
            return;
        }
        if self.commits.busy() {
            let result = self.commits.advance(&mut self.ledger, false).await;
            self.synchronize_metadata();
            match result {
                Ok(true) => self.progressing_io = false,
                Ok(false) => return,
                Err(error) => {
                    eprintln!("FM commit/action completion failed: {error}");
                    self.progressing_io = false;
                    return;
                }
            }
            if let Some(task) = self.commits.retry_task() {
                self.progressing_io = false;
                if let Err(error) = self.process_message_task().await {
                    eprintln!("FM retained message task failed: {error}");
                    if !self.commits.store_failed
                        && !self.commits.reply_failed
                        && !self.commits.busy()
                    {
                        self.ledger.lost(task.index, error);
                        task.link.retire();
                    }
                    return;
                }
            }
        }
        if self.progressing_io {
            self.interrupt_progress(
                "previous FM progress was interrupted; original control authority is unknown",
            );
            return;
        }
        if self.ledger.reopening {
            for index in 0..self.children.len() {
                if !self.ledger.placements[index].link_alive {
                    continue;
                }
                let result = match self.pump(index).await {
                    Ok(()) if self.ledger.reopening => self.retry_generation(index).await,
                    result => result,
                };
                if let Err(error) = result {
                    if self.commits.store_failed || self.commits.reply_failed || self.commits.busy()
                    {
                        eprintln!("FM restart inventory update not published: {error}");
                    } else {
                        self.ledger.lost(index, error);
                        if let Some(link) = &self.children[index].link {
                            link.retire();
                        }
                    }
                    return;
                }
            }
            return;
        }
        for index in 0..self.children.len() {
            if !self.ledger.placements[index].link_alive {
                continue;
            }
            let result = self.pump(index).await;
            self.progressing_io = true;
            let result = match result {
                Ok(()) => self.read_retirement(index).await,
                Err(error) => Err(error),
            };
            let result = match result {
                Ok(()) if self.ledger.generation_pending() => self.retry_generation(index).await,
                Ok(()) => self.retry_primary(index).await,
                Err(error) => Err(error),
            };
            let result = match result {
                Ok(()) => self.retry_deletion(index).await,
                Err(error) => Err(error),
            };
            let result = match result {
                Ok(()) => self.retry_node_work(index).await,
                Err(error) => Err(error),
            };
            let result = match result {
                Ok(()) => self.retry_idle(index).await,
                Err(error) => Err(error),
            };
            let result = match result {
                Ok(()) => self.retry_idle_removal(index).await,
                Err(error) => Err(error),
            };
            let result = match result {
                Ok(()) => self.retry_idle_deletion(index).await,
                Err(error) => Err(error),
            };
            let result = match result {
                Ok(()) if index == self.ledger.primary_index() => {
                    if let Some(body) = self.ledger.configuration_retry(Instant::now()) {
                        self.send_configuration(&body).await
                    } else {
                        Ok(())
                    }
                }
                result => result,
            };
            if let Err(error) = result {
                if self.commits.store_failed || self.commits.reply_failed || self.commits.busy() {
                    eprintln!("FM update not published: {error}");
                    self.progressing_io = false;
                    return;
                }
                self.ledger.lost(index, error);
                if let Some(link) = &self.children[index].link {
                    link.retire();
                }
                self.progressing_io = false;
            }
            self.progressing_io = true;
        }
        if let Err(error) = self.advance_initial_membership().await {
            if self.commits.store_failed || self.commits.reply_failed || self.commits.busy() {
                eprintln!("FM membership update not published: {error}");
                self.progressing_io = false;
                return;
            }
            self.ledger.lost(0, error);
        }
        if let Err(error) = self.advance_repair().await {
            if self.commits.store_failed || self.commits.reply_failed || self.commits.busy() {
                eprintln!("FM repair update not published: {error}");
                self.progressing_io = false;
                return;
            }
            self.ledger
                .lost(self.ledger.repair_destination_index().unwrap_or(0), error);
        }
        self.ledger.refresh_scenario_operations();
        self.progressing_io = false;
    }

    pub(crate) fn interrupt_progress(&mut self, error: &str) {
        eprintln!("{error}");
        if self.commits.busy() {
            self.progressing_io = false;
            return;
        }
        for index in 0..self.children.len() {
            if self.ledger.placements[index].link_alive {
                self.ledger.lost(index, error.into());
                if let Some(link) = &self.children[index].link {
                    link.retire();
                }
            }
        }
        self.ledger.refresh_scenario_operations();
        self.progressing_io = false;
    }
    pub(crate) async fn advance_initial_membership(&mut self) -> Result<()> {
        if self.profile.configured_sizes().is_none()
            || self.ledger.generation_pending()
            || self.profile.node_count() <= 1
            || self.ledger.configuration.is_some()
            || self.ledger.placements[0].observed != fm::Observed::Running
            || self
                .ledger
                .placements
                .iter()
                .any(|p| !p.link_alive || p.loss_reported)
        {
            return Ok(());
        }
        if let Some(destination) = (1..self.profile.node_count()).find(|index| {
            !self
                .ledger
                .idles
                .iter()
                .any(|idle| idle.body.replica.node == self.children[*index].launch.node)
        }) {
            if self
                .ledger
                .idles
                .iter()
                .all(|idle| idle.reply.as_ref().is_some_and(|reply| reply.error == 0))
            {
                self.update(
                    |ledger| ledger.request_idle_on(destination, Instant::now()),
                    |manager, ledger, body| Ok(vec![manager.idle_action(ledger, body)?]),
                )
                .await?;
            }
        } else if self.ledger.idle_view().ready {
            self.update(
                |ledger| ledger.request_configuration(Instant::now()),
                |manager, ledger, body| Ok(vec![manager.configuration_action(ledger, body)?]),
            )
            .await?;
        }
        Ok(())
    }
    /// Restore one lost volatile Primary as a fresh Secondary on its original live Node.
    pub async fn repair_primary_replica(&mut self) -> Result<Value> {
        if self.finished.is_some()
            || !self.profile.mesh_peers()
            || self.children.len() != self.ledger.placements.len()
        {
            return Err("Primary repair requires the original running configured cluster".into());
        }
        if self
            .update_only(|ledger| ledger.begin_primary_repair(Instant::now()))
            .await?
        {
            self.request_repair_build().await?;
        }
        Ok(self.ledger.repair_status())
    }

    /// Restore a lost Secondary without moving or reopening the current Primary.
    pub async fn repair_secondary_replica(&mut self, destination: u8) -> Result<Value> {
        if self.finished.is_some()
            || destination == 0
            || self.children.len() != self.ledger.placements.len()
        {
            return Err("Secondary repair requires the original running cluster".into());
        }
        self.update(
            |ledger| ledger.begin_secondary_repair(usize::from(destination - 1), Instant::now()),
            |manager, ledger, body| {
                body.as_ref()
                    .map(|body| manager.configuration_action(ledger, body))
                    .transpose()
                    .map(|action| action.into_iter().collect())
            },
        )
        .await?;
        Ok(self.ledger.repair_status())
    }

    /// Cancel one fresh repair Idle without authorizing another replica lifetime.
    pub async fn cancel_repair_build(&mut self) -> Result<Value> {
        if self.finished.is_some() {
            return Err("repair cancellation requires the original running cluster".into());
        }
        self.update(
            |ledger| ledger.cancel_repair_build(Instant::now()),
            |manager, ledger, body| Ok(vec![manager.removal_action(ledger, body)?]),
        )
        .await?;
        Ok(self.ledger.repair_status())
    }

    /// Delete the exact cancelled destination independently of Primary removal.
    pub async fn delete_cancelled_repair(&mut self) -> Result<Value> {
        if self.finished.is_some() {
            return Err("repair deletion requires the original running cluster".into());
        }
        let destination = self
            .ledger
            .repair_destination_index()
            .ok_or("missing repair destination")?;
        self.update(
            |ledger| ledger.delete_cancelled_repair(),
            |manager, _, body| Ok(vec![manager.deletion_action(destination, body)?]),
        )
        .await?;
        Ok(self.ledger.repair_status())
    }

    /// Replace one processed lost member on an explicitly selected unused Node.
    pub async fn replace_replica_on(&mut self, destination: u8) -> Result<Value> {
        if self.finished.is_some()
            || destination == 0
            || self.children.len() != self.ledger.placements.len()
        {
            return Err("replacement requires the original running Node pool".into());
        }
        if self
            .update_only(|ledger| {
                ledger.begin_spare_replacement(usize::from(destination - 1), None, Instant::now())
            })
            .await?
        {
            self.request_repair_build().await?;
        }
        Ok(self.ledger.repair_status())
    }

    pub(crate) async fn request_repair_build(&mut self) -> Result<()> {
        self.update(
            |ledger| {
                let repair = ledger.repair.as_mut().ok_or("missing repair owner")?;
                repair.host_requested = true;
                Ok(repair.build.body.clone())
            },
            |manager, ledger, body| Ok(vec![manager.idle_action(ledger, body)?]),
        )
        .await
        .map(|_| ())
    }

    fn repair_host_receipt(&self) -> Result<Option<(HostReplacementReceipt, u32)>> {
        if self
            .ledger
            .repair
            .as_ref()
            .is_some_and(|r| r.profile.is_none())
        {
            let destination = self
                .ledger
                .repair_destination_index()
                .ok_or("missing failed replica")?;
            let predecessor = &self
                .ledger
                .repair
                .as_ref()
                .expect("repair")
                .predecessor
                .replica;
            let path = self.children[destination]
                .launch
                .host_replacement_path(predecessor.id, predecessor.instance);
            if path.try_exists().map_err(err)? {
                let receipt: HostReplacementReceipt = read_json(&path)?;
                if receipt.predecessor.runtime_root.exists()
                    || Path::new(&format!("/proc/{}", receipt.predecessor.app_pid)).exists()
                    || !receipt.profile.runtime_root.exists()
                    || !Path::new(&format!("/proc/{}", receipt.profile.app_pid)).exists()
                {
                    return Err("physical host replacement is not independently observable".into());
                }
                let pid = self.children[destination].node_pid;
                return Ok(Some((receipt, pid)));
            }
        }
        Ok(None)
    }

    pub(crate) async fn read_repair_host(&mut self) -> Result<()> {
        if let Some((receipt, pid)) = self.repair_host_receipt()? {
            self.update_only(|ledger| ledger.repaired_host(&receipt, pid))
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn advance_repair(&mut self) -> Result<()> {
        if self
            .ledger
            .repair
            .as_ref()
            .is_some_and(|r| r.removal.as_ref().is_some_and(|c| c.reply.is_none()) || r.unknown)
        {
            return Ok(());
        }
        if self
            .ledger
            .repair
            .as_ref()
            .is_some_and(|r| !r.host_requested)
        {
            self.request_repair_build().await?;
        }
        self.read_repair_host().await?;
        let lost_survivor = self
            .ledger
            .restart_idle_in_state(NativeReplicaState::Ready)
            .is_some_and(|destination| self.verify_bound_survivor_apps(destination).is_err());
        self.update(
            |ledger| {
                if lost_survivor {
                    ledger.fence_restart_build();
                    return Ok(None);
                }
                ledger.start_repair_configuration(Instant::now())
            },
            |manager, ledger, body| {
                body.as_ref()
                    .map(|body| manager.configuration_action(ledger, body))
                    .transpose()
                    .map(|action| action.into_iter().collect())
            },
        )
        .await?;
        Ok(())
    }
    /// Begin one live-session ordinary-FM inventory reconciliation. New
    /// mutations remain gated until all native LFUM uploads are processed.
    pub fn begin_generation_handshake(&mut self) -> Result<Value> {
        if self.commits.busy() {
            return Err("FM update owner is awaiting its original commit/actions".into());
        }
        if self.finished.is_some() || self.children.len() != self.ledger.placements.len() {
            return Err("generation handshake requires the original running cluster".into());
        }
        self.ledger.begin_generation()?;
        Ok(self.status()["generation_handshake"].clone())
    }
    pub(crate) async fn retry_generation(&mut self, index: usize) -> Result<()> {
        if let Some(number) = self
            .ledger
            .generation
            .as_ref()
            .map(|round| round.number.clone())
        {
            if self
                .ledger
                .catalog
                .metadata
                .get("Generation")
                .map(|record| &record.number)
                != Some(&number)
            {
                self.update_only(|ledger| {
                    ledger
                        .catalog
                        .metadata
                        .insert("Generation".into(), crate::model::Generation { number });
                    Ok(())
                })
                .await?;
            }
        }
        let Some(work) = self
            .ledger
            .generation
            .as_mut()
            .and_then(|round| round.next(index, Instant::now()))
        else {
            return Ok(());
        };
        let link = self.children[index]
            .link
            .as_ref()
            .ok_or("original generation link absent")?;
        match work {
            fm::GenerationWork::Propose(header) => {
                if let Some(body) = link.generation_proposal_optional(&header).await? {
                    self.ledger
                        .generation
                        .as_mut()
                        .ok_or("generation owner lost")?
                        .proposal_reply(index, &body)?;
                }
            }
            fm::GenerationWork::Update(header) => {
                NodeClient::new(link)?
                    .send(NodeRequest::generation_update(
                        &GenerationUpdate {
                            fm_service_epoch: Epoch::default(),
                        },
                        &header,
                    )?)
                    .await?;
                link.advance_generation(&header);
            }
        }
        Ok(())
    }
    pub(crate) async fn retry_node_work(&mut self, index: usize) -> Result<()> {
        if self.ledger.generation_pending() {
            return Ok(());
        }
        self.update(
            |ledger| {
                let now = Instant::now();
                Ok((
                    ledger.node_control_retry(index, now),
                    ledger.service_update_retry(index, now),
                ))
            },
            |manager, _, (control, service)| {
                let mut actions = Vec::new();
                let generation = manager.children[index].generation();
                if let Some((activate, body)) = control {
                    let request = if *activate {
                        NodeRequest::node_activate(body, &generation)
                    } else {
                        NodeRequest::node_deactivate(body, &generation)
                    }?;
                    actions.push(Action::send(index, manager.link(index)?, request)?);
                }
                if let Some(body) = service {
                    actions.push(Action::send(
                        index,
                        manager.link(index)?,
                        NodeRequest::node_update_service(body, &generation)?,
                    )?);
                }
                Ok(actions)
            },
        )
        .await
        .map(|_| ())
    }
    pub(crate) async fn retry_primary(&mut self, index: usize) -> Result<()> {
        self.update(
            |ledger| ledger.primary_retry(index, Instant::now()),
            |manager, _, body| {
                body.as_ref()
                    .map(|body| {
                        Action::send(
                            index,
                            manager.link(index)?,
                            NodeRequest::add_primary(body, &manager.children[index].generation())?,
                        )
                    })
                    .transpose()
                    .map(|action| action.into_iter().collect())
            },
        )
        .await
        .map(|_| ())
    }
    pub(crate) async fn retry_idle(&mut self, index: usize) -> Result<()> {
        self.update(
            |ledger| Ok(ledger.idle_retry(index, Instant::now())),
            |manager, ledger, body| {
                body.as_ref()
                    .map(|body| manager.idle_action(ledger, body))
                    .transpose()
                    .map(|action| action.into_iter().collect())
            },
        )
        .await
        .map(|_| ())
    }
    fn idle_action(&self, ledger: &Ledger, body: &AddReplica) -> Result<Action> {
        let index = ledger.primary_index();
        let child = self
            .children
            .get(index)
            .ok_or("missing original Primary owner")?;
        let link = child.link.as_ref().ok_or("original Primary link absent")?;
        Action::send(
            index,
            link,
            NodeRequest::add_replica(body, &child.generation())?,
        )
    }
    #[cfg(test)]
    pub(crate) async fn send_idle(&mut self, body: &AddReplica) -> Result<()> {
        self.update(
            |_| Ok(()),
            |manager, ledger, _| Ok(vec![manager.idle_action(ledger, body)?]),
        )
        .await
    }
    pub(crate) async fn retry_idle_removal(&mut self, index: usize) -> Result<()> {
        self.update(
            |ledger| Ok(ledger.idle_removal_retry(index, Instant::now())),
            |manager, ledger, body| {
                body.as_ref()
                    .map(|body| manager.removal_action(ledger, body))
                    .transpose()
                    .map(|action| action.into_iter().collect())
            },
        )
        .await
        .map(|_| ())
    }
    fn removal_action(&self, ledger: &Ledger, body: &RemoveReplica) -> Result<Action> {
        let index = ledger.primary_index();
        let child = self
            .children
            .get(index)
            .ok_or("missing original Primary owner")?;
        let link = child.link.as_ref().ok_or("original Primary link absent")?;
        Action::send(
            index,
            link,
            NodeRequest::remove_replica(body, &child.generation())?,
        )
    }
    #[cfg(test)]
    pub(crate) async fn send_idle_removal(&mut self, body: &RemoveReplica) -> Result<()> {
        self.update(
            |_| Ok(()),
            |manager, ledger, _| Ok(vec![manager.removal_action(ledger, body)?]),
        )
        .await
    }
    pub(crate) async fn retry_deletion(&mut self, index: usize) -> Result<()> {
        if self.ledger.generation_pending() {
            return Ok(());
        }
        self.update(
            |ledger| ledger.deletion_retry(index, Instant::now()),
            |manager, _, body| {
                body.as_ref()
                    .map(|body| manager.deletion_action(index, body))
                    .transpose()
                    .map(|action| action.into_iter().collect())
            },
        )
        .await
        .map(|_| ())
    }
    pub(crate) async fn retry_idle_deletion(&mut self, index: usize) -> Result<()> {
        self.update(
            |ledger| {
                Ok(ledger
                    .repair_deletion_retry(index, Instant::now())
                    .map(|body| (index, body))
                    .or_else(|| {
                        ledger
                            .idle_deletion_retry(index, Instant::now())
                            .map(|body| (1, body))
                    }))
            },
            |manager, _, body| {
                body.as_ref()
                    .map(|(index, body)| manager.deletion_action(*index, body))
                    .transpose()
                    .map(|action| action.into_iter().collect())
            },
        )
        .await
        .map(|_| ())
    }
    fn deletion_action(&self, index: usize, body: &DeleteReplica) -> Result<Action> {
        let child = self
            .children
            .get(index)
            .ok_or("missing original destination owner")?;
        let link = child
            .link
            .as_ref()
            .ok_or("original destination link absent")?;
        Action::send(
            index,
            link,
            NodeRequest::delete_replica(body, &child.generation())?,
        )
    }
    #[cfg(test)]
    pub(crate) async fn send_idle_deletion(&mut self, body: &DeleteReplica) -> Result<()> {
        self.update(
            |_| Ok(()),
            |manager, _, _| Ok(vec![manager.deletion_action(1, body)?]),
        )
        .await
    }
    pub(crate) async fn read_retirement(&mut self, index: usize) -> Result<()> {
        let child = &self.children[index];
        let path = child.launch.directory.join("retirement.json");
        let node_pid = child.node_pid;
        let directory = child.launch.directory.clone();
        self.update_only(|ledger| {
            ledger.read_retirement(index, &path, node_pid)?;
            ledger.read_absence(index, &directory.join("absence.json"), node_pid)?;
            ledger.read_pre_open_cancellation(
                index,
                &directory.join("pre-open-cancellation.json"),
                node_pid,
            )?;
            ledger.read_failed_registration(
                index,
                &directory.join("failed-registration-deletion.json"),
                node_pid,
            )?;
            ledger.read_failed_open(
                index,
                &directory.join("failed-open-deletion.json"),
                node_pid,
            )?;
            ledger.read_host_loss(index, &directory.join("host-loss.json"), node_pid)
        })
        .await
    }
    pub fn status(&self) -> Value {
        self.status_typed().json()
    }

    pub fn status_typed(&self) -> crate::status::ClusterStatus {
        use crate::status::{ConfigurationKind, NodeObservation, PeerIdleState, PeerIdleStatus};
        let mut status = self.ledger.status_typed();
        status
            .details
            .insert("deployment".into(), json!(self.deployment));
        status
            .details
            .insert("fm_store".into(), self.commits.status());
        {
            for (index, node) in status.nodes.iter_mut().enumerate() {
                if let Some(child) = self.children.get(index) {
                    node.details
                        .insert("node_pid".into(), json!(child.node_pid));
                    let path = child.launch.directory.join("observation.json");
                    if path.exists() {
                        match read_json::<NodeObservation>(&path) {
                            Ok(observation)
                                if observation.deployment == child.launch.deployment
                                    && observation.session == child.launch.session
                                    && observation.node_pid == child.node_pid =>
                            {
                                node.retained_work = Some(observation);
                            }
                            _ => {
                                node.details.insert(
                                    "observation_error".into(),
                                    json!("invalid source-bound observation"),
                                );
                            }
                        }
                    }
                }
            }
        }
        if self.profile == ServiceProfile::StatefulPeerIdle {
            let source = status.nodes[0].retained_work.as_ref();
            let target = status.nodes[1].retained_work.as_ref();
            let peer = source.and_then(|source| source.peer_idle.as_ref());
            let local = target.and_then(|target| target.local_replica.as_ref());
            let reply = peer.and_then(|peer| peer.reply.as_ref());
            let failed =
                self.ledger.peer_idle_requested && reply.is_some_and(|reply| reply.error != 0);
            let opened = self.ledger.peer_idle_requested
                && reply.is_some_and(|reply| {
                    reply.error == 0
                        && reply.replica.id == self.ledger.placements[1].replica
                        && reply.replica.instance == self.ledger.placements[1].incarnation
                        && reply.replica.current_role == NativeReplicaRole::Idle
                        && reply.replica.state == NativeReplicaState::InBuild
                        && !reply.replica.replication_endpoint.is_empty()
                })
                && local.is_some_and(|local| local.open);
            let removal = peer.and_then(|peer| peer.removal.as_ref());
            let removing = removal.is_some();
            let removed = removal.is_some_and(|removal| removal.result == Some(0));
            let destination_lost = self.ledger.placements[1].loss_reported;
            let configuration = self.ledger.configuration_view();
            let configured = configuration.ready
                && configuration.kind == Some(ConfigurationKind::SamePrimaryConfiguration);
            let retired = configuration.ready
                && configuration.kind == Some(ConfigurationKind::SamePrimaryRetirement)
                && self.ledger.idle_predecessor.is_none();
            let built = !destination_lost
                && opened
                && !removing
                && peer
                    .and_then(|peer| peer.build.as_ref())
                    .is_some_and(|build| build.result == Some(0));
            let observation_detail = |observation: Option<&NodeObservation>, key: &str| {
                observation
                    .and_then(|observation| observation.details.get(key))
                    .cloned()
                    .unwrap_or(Value::Null)
            };
            status.peer_idle = Some(PeerIdleStatus {
                state: if configured {
                    PeerIdleState::ActiveSecondary
                } else if retired {
                    PeerIdleState::RetiredSecondary
                } else if destination_lost {
                    PeerIdleState::Lost
                } else if removed {
                    PeerIdleState::Removed
                } else if removing {
                    PeerIdleState::Removing
                } else if failed {
                    PeerIdleState::Failed
                } else if opened {
                    PeerIdleState::Open
                } else if self.ledger.peer_idle_requested {
                    PeerIdleState::Pending
                } else {
                    PeerIdleState::Absent
                },
                built,
                ready: !destination_lost && peer.is_some_and(|peer| peer.ready),
                source: peer.cloned(),
                target: local.cloned(),
                details: [
                    ("requested".into(), json!(self.ledger.peer_idle_requested)),
                    (
                        "error".into(),
                        json!(if failed {
                            reply.map(|reply| reply.error)
                        } else {
                            None
                        }),
                    ),
                    ("serving".into(), json!(false)),
                    ("active_secondary".into(), json!(configured)),
                    (
                        "build".into(),
                        json!(peer.and_then(|peer| peer.build.as_ref())),
                    ),
                    ("fm".into(), json!(self.ledger.idle_view())),
                    ("fm_removal".into(), json!(self.ledger.idle_removal_view())),
                    (
                        "fm_deletion".into(),
                        json!(self.ledger.idle_deletion_view()),
                    ),
                    ("destination_lost".into(), json!(destination_lost)),
                    ("removal".into(), json!(removal)),
                    (
                        "peer_link_alive".into(),
                        json!([
                            observation_detail(source, "peer_link_alive"),
                            observation_detail(target, "peer_link_alive")
                        ]),
                    ),
                    (
                        "peer_error".into(),
                        json!([
                            observation_detail(source, "peer_error"),
                            observation_detail(target, "peer_error")
                        ]),
                    ),
                    (
                        "command_error".into(),
                        json!([
                            observation_detail(source, "peer_command_error"),
                            observation_detail(target, "peer_command_error")
                        ]),
                    ),
                ]
                .into_iter()
                .collect(),
            });
        }
        status
    }
    /// FM AddReplica owns peer creation, RAP build and semantic Ready-Idle completion.
    pub async fn add_idle_replica(&mut self) -> Result<Value> {
        let current = self.ledger.idle_view();
        if self.ledger.configuration.is_some()
            || self.finished.is_some()
            || self.children.len() != 2
            || self.profile != ServiceProfile::StatefulPeerIdle
            || (self.ledger.idle_removal.is_some()
                && current.state != crate::status::IdleState::Failed)
            || self.ledger.peer_idle_requested && self.ledger.idles.is_empty()
        {
            return Err("FM AddReplica requires the original unused peer-idle profile".into());
        }
        if !matches!(
            current.state,
            crate::status::IdleState::Absent | crate::status::IdleState::Pending
        ) {
            return Ok(json!(current));
        }
        self.update(
            |ledger| {
                let body = ledger.request_idle(Instant::now())?;
                ledger.peer_idle_requested = true;
                Ok(body)
            },
            |manager, ledger, body| Ok(vec![manager.idle_action(ledger, body)?]),
        )
        .await?;
        Ok(self.ledger.idle_status())
    }
    /// Build one original Secondary destination selected by its one-based node number.
    pub async fn add_idle_replica_on(&mut self, destination: u8) -> Result<Value> {
        if !(self.profile == ServiceProfile::StatefulThree
            || self.profile.configured_sizes().is_some())
            || self.finished.is_some()
            || self.children.len() != self.ledger.placements.len()
            || !(2..=self.children.len()).contains(&usize::from(destination))
        {
            return Err(
                "targeted build requires an original configured Secondary destination".into(),
            );
        }
        self.update(
            |ledger| ledger.request_idle_on(usize::from(destination - 1), Instant::now()),
            |manager, ledger, body| Ok(vec![manager.idle_action(ledger, body)?]),
        )
        .await?;
        Ok(self.ledger.idle_status())
    }
    /// Explicitly authorize one fresh Idle after original FM removal and proved disposal.
    pub async fn replace_idle_replica(&mut self) -> Result<Value> {
        if self.finished.is_some()
            || self.children.len() != 2
            || self.profile != ServiceProfile::StatefulPeerIdle
        {
            return Err("Idle replacement requires the original peer-idle profile".into());
        }
        let current = self.ledger.idle_view();
        if self.ledger.idle_predecessor.is_some()
            && current.state == crate::status::IdleState::Ready
        {
            return Ok(json!(current));
        }
        self.update(
            |ledger| {
                let body = ledger.request_idle_replacement(Instant::now())?;
                ledger.peer_idle_requested = true;
                Ok(body)
            },
            |manager, ledger, body| Ok(vec![manager.idle_action(ledger, body)?]),
        )
        .await?;
        Ok(self.ledger.idle_status())
    }
    pub async fn activate_idle_replica(&mut self) -> Result<Value> {
        if self.finished.is_some() || self.children.len() != self.ledger.placements.len() {
            return Err("configuration requires the original running cluster".into());
        }
        self.update(
            |ledger| ledger.request_configuration(Instant::now()),
            |manager, ledger, body| {
                if ledger.configuration_view().ready {
                    Ok(Vec::new())
                } else {
                    Ok(vec![manager.configuration_action(ledger, body)?])
                }
            },
        )
        .await?;
        Ok(self.ledger.configuration_status())
    }
    pub async fn transfer_primary(&mut self) -> Result<Value> {
        if self.finished.is_some() || self.children.len() != self.ledger.placements.len() {
            return Err("Primary transfer requires the original running cluster".into());
        }
        self.update(
            |ledger| ledger.request_primary_transfer(Instant::now()),
            |manager, ledger, body| {
                if ledger.configuration_view().ready {
                    Ok(Vec::new())
                } else {
                    Ok(vec![manager.configuration_action(ledger, body)?])
                }
            },
        )
        .await?;
        Ok(self.ledger.configuration_status())
    }
    /// Request a handoff to a one-based current Secondary; retrying the same
    /// destination replays that transition until another handoff is requested.
    pub async fn transfer_primary_to(&mut self, destination: u8) -> Result<Value> {
        if self.finished.is_some()
            || destination == 0
            || self.children.len() != self.ledger.placements.len()
        {
            return Err(
                "Primary transfer requires a running cluster and explicit destination".into(),
            );
        }
        self.update(
            |ledger| {
                ledger.request_primary_transfer_to(usize::from(destination - 1), Instant::now())
            },
            |manager, ledger, body| {
                if ledger.configuration_view().ready {
                    Ok(Vec::new())
                } else {
                    Ok(vec![manager.configuration_action(ledger, body)?])
                }
            },
        )
        .await?;
        Ok(self.ledger.configuration_status())
    }
    pub async fn retire_secondary_replica(&mut self) -> Result<Value> {
        if self.finished.is_some() || self.children.len() != 2 {
            return Err("Secondary retirement requires the original running cluster".into());
        }
        self.update(
            |ledger| ledger.request_secondary_retirement(Instant::now()),
            |manager, ledger, body| {
                if ledger.configuration_view().ready {
                    Ok(Vec::new())
                } else {
                    Ok(vec![manager.configuration_action(ledger, body)?])
                }
            },
        )
        .await?;
        Ok(self.ledger.configuration_status())
    }
    pub(crate) fn configuration_action(
        &self,
        ledger: &Ledger,
        body: &DoReconfiguration,
    ) -> Result<Action> {
        let index = ledger.configuration_target_index();
        let child = self
            .children
            .get(index)
            .ok_or("missing original Primary owner")?;
        let link = child.link.as_ref().ok_or("missing original Primary link")?;
        let send = Action::send(
            index,
            link,
            NodeRequest::do_reconfiguration(body, &child.generation())?,
        )?;
        Ok(match ledger.restart_admission_target(body) {
            Some(destination) => send.guard_admission(self.admission_survivors_live(destination)),
            None => send,
        })
    }
    pub(crate) async fn send_configuration(&mut self, body: &DoReconfiguration) -> Result<()> {
        self.update(
            |_| Ok(()),
            |manager, ledger, _| Ok(vec![manager.configuration_action(ledger, body)?]),
        )
        .await
    }
    /// FM retires original creation or removes the opened/lost Idle's replication session.
    /// Only RemoveReplicaReply clears pending_remove, never destination deletion.
    pub async fn remove_idle_replica_via_fm(&mut self) -> Result<Value> {
        if self.finished.is_some()
            || self.children.len() != 2
            || self.profile != ServiceProfile::StatefulPeerIdle
        {
            return Err("FM RemoveReplica requires the original peer-idle profile".into());
        }
        let current = self.ledger.idle_removal_view();
        if matches!(
            current.state,
            crate::status::RemovalState::Removed | crate::status::RemovalState::Unknown
        ) {
            return Ok(json!(current));
        }
        if self.ledger.idle_removal.is_none()
            && !matches!(
                self.ledger.idle_view().state,
                crate::status::IdleState::Pending
                    | crate::status::IdleState::Ready
                    | crate::status::IdleState::Failed
                    | crate::status::IdleState::Lost
            )
            && !self
                .status_typed()
                .peer_idle
                .is_some_and(|peer| peer.state == crate::status::PeerIdleState::Open)
        {
            return Err("FM removal requires original FM creation or an opened/lost Idle".into());
        }
        self.update(
            |ledger| ledger.request_idle_removal(Instant::now()),
            |manager, ledger, body| Ok(vec![manager.removal_action(ledger, body)?]),
        )
        .await?;
        Ok(self.ledger.idle_removal_status())
    }
    /// Delete the original abandoned destination independently of Primary Remove.
    /// Cleanup joins the native reply with original disposal, pre-Open
    /// cancellation, known creation failure or never-created absence;
    /// none authorizes a successor.
    pub async fn delete_idle_replica_via_fm_with_force(&mut self, force: bool) -> Result<Value> {
        if self.finished.is_some()
            || self.children.len() != 2
            || self.profile != ServiceProfile::StatefulPeerIdle
        {
            return Err("FM Idle deletion requires the original peer-idle profile".into());
        }
        let current = self.ledger.idle_deletion_view();
        if matches!(
            current.state,
            crate::status::DeletionState::Deleted | crate::status::DeletionState::Unknown
        ) {
            return Ok(json!(current));
        }
        let mut target_kind = fm::IdleDeleteTarget::Runtime;
        if self.ledger.idle_deletion.is_none() {
            use crate::status::ReplicaPhase;
            let status = self.status_typed();
            let target = status
                .peer_idle
                .as_ref()
                .and_then(|peer| peer.target.as_ref());
            let unobserved = target.is_none() && self.ledger.idle_absence_allowed();
            let registered_open = target.is_some_and(|target| {
                target.phase == ReplicaPhase::Opening
                    && target.registration.as_ref().is_some_and(Value::is_object)
                    && target.retained_usage == 1
            });
            let pre_registration = target.is_some_and(|target| {
                target.phase == ReplicaPhase::Opening
                    && target.registration.is_none()
                    && target.retained_usage == 0
            }) && self.ledger.idle_absence_allowed();
            let failed_registration = target.is_some_and(|target| {
                target.phase == ReplicaPhase::Closed
                    && target.pre_open_failure.as_ref().is_some_and(|failure| {
                        self.ledger.idle_failed_creation_error() == Some(failure.error)
                    })
            });
            let failed_open = target.is_some_and(|target| {
                target.phase == ReplicaPhase::Closed
                    && target.runtime_open_failure.as_ref().is_some_and(|failure| {
                        self.ledger.idle_failed_creation_error() == Some(failure.error)
                    })
            });
            let terminal = target.is_some_and(|target| {
                matches!(
                    target.phase,
                    ReplicaPhase::Closed | ReplicaPhase::Closing | ReplicaPhase::Opening
                )
            });
            if !target.is_some_and(|target| target.open)
                && !registered_open
                && !pre_registration
                && !unobserved
                && !failed_registration
                && !failed_open
                && !terminal
            {
                return Err("FM Idle deletion requires an original opening/opened or known creation-failed destination, or an absent unanswered FM Add".into());
            }
            target_kind = if unobserved {
                fm::IdleDeleteTarget::Unobserved
            } else if pre_registration {
                fm::IdleDeleteTarget::PreRegistration
            } else if failed_registration {
                fm::IdleDeleteTarget::FailedRegistration
            } else if failed_open {
                fm::IdleDeleteTarget::FailedOpen
            } else {
                fm::IdleDeleteTarget::Runtime
            };
        }
        self.update(
            |ledger| {
                if force {
                    ledger.request_idle_deletion_with_force(Instant::now(), target_kind, true)
                } else {
                    ledger.request_idle_deletion(Instant::now(), target_kind)
                }
            },
            |manager, _, body| Ok(vec![manager.deletion_action(1, body)?]),
        )
        .await?;
        Ok(self.ledger.idle_deletion_status())
    }
    /// Returns the retained operation outcome, never transport-write success.
    /// `quit` is accepted here; the foreground then calls owned shutdown.
    pub async fn execute(&mut self, command: Command) -> Result<Value> {
        self.execute_with_rebuild_guard(command, |_, _| {
            Err("configured SQLite rebuild requires the original Node supervisor".into())
        })
        .await
    }

    pub(crate) async fn execute_with_rebuild_guard(
        &mut self,
        command: Command,
        verify_survivors: impl FnOnce(&Self, usize) -> Result<()> + Send,
    ) -> Result<Value> {
        if self.finished.is_some() {
            return Err("deployment already shut down".into());
        }
        let op = command.op.clone();
        let accepted = self
            .update(
                |ledger| {
                    let accepted = ledger.accept(command)?;
                    if matches!(accepted, Accepted::Build) {
                        ledger
                            .repair
                            .as_mut()
                            .ok_or("missing repair owner")?
                            .host_requested = true;
                    }
                    Ok(accepted)
                },
                |manager, ledger, accepted| {
                    let action = match accepted {
                        Accepted::NodeControl(index, activate, body) => {
                            let generation = manager.children[*index].generation();
                            let request = if *activate {
                                NodeRequest::node_activate(body, &generation)
                            } else {
                                NodeRequest::node_deactivate(body, &generation)
                            }?;
                            Action::send(*index, manager.link(*index)?, request)?
                        }
                        Accepted::Create(index, body) => {
                            let factory = if manager.profile.stateful() {
                                NodeRequest::add_primary
                            } else {
                                NodeRequest::add_instance
                            };
                            Action::send(
                                *index,
                                manager.link(*index)?,
                                factory(body, &manager.children[*index].generation())?,
                            )?
                        }
                        Accepted::Delete(index, body) => {
                            let factory = if manager.profile.stateful() {
                                NodeRequest::delete_replica
                            } else {
                                NodeRequest::remove_instance
                            };
                            Action::send(
                                *index,
                                manager.link(*index)?,
                                factory(body, &manager.children[*index].generation())?,
                            )?
                        }
                        Accepted::Reconfigure(body) => {
                            manager.configuration_action(ledger, body)?
                        }
                        Accepted::Build => {
                            // Only a new build needs live owners. Replays use the retained outcome.
                            if manager.profile.configured_inventory() {
                                let destination = ledger
                                    .repair_destination_index()
                                    .ok_or("missing repair destination")?;
                                if ledger.placements[destination].restart_inventory.is_some() {
                                    verify_survivors(manager, destination)?;
                                }
                            }
                            let repair = ledger.repair.as_ref().ok_or("missing repair owner")?;
                            manager.idle_action(ledger, &repair.build.body)?
                        }
                        Accepted::Cancel(body) => manager.removal_action(ledger, body)?,
                        _ => return Ok(Vec::new()),
                    };
                    Ok(vec![action])
                },
            )
            .await?;
        match accepted {
            Accepted::Duplicate(outcome) => return Ok(outcome.json()),
            Accepted::Progress => {}
            Accepted::Status => {
                self.ledger.complete(
                    &op,
                    crate::OperationOutcome::new(&op, crate::OperationState::Complete)
                        .detail("kind", "status"),
                );
                let outcome = crate::OperationOutcome::new(&op, crate::OperationState::Complete)
                    .detail("status", self.status_typed());
                self.ledger.complete(&op, outcome.clone());
                return Ok(outcome.json());
            }
            _ => {}
        }
        self.ledger.refresh_scenario_operations();
        Ok(self.ledger.result(&op))
    }
    pub async fn update_service(&mut self, index: usize, service: Service) -> Result<()> {
        if self.profile.peer_replicas() {
            return Err("peer-idle service description is fixed for the original lifetime".into());
        }
        if self.ledger.generation_pending() {
            return Err("service update is gated while generation upload is pending".into());
        }
        self.update(
            |ledger| {
                let placement = ledger.placements.get_mut(index).ok_or("node index out of range")?;
                if !placement.can_update_service() {
                    return Err("service update requires an admitted node without pending service or replica lifecycle work".into());
                }
                let expected = placement.observed_body()?.service;
                if service.name != expected.name
            || service.instance != expected.instance
            || service.stateful != expected.stateful
            || service.persisted
            || service.group
            || service.service_type != expected.service_type
            || service.application != expected.application
            || service.version != expected.version
            || service.target != expected.target
            || service.minimum != expected.minimum
            || service.partitions != expected.partitions
            || service.activation_mode != expected.activation_mode
            || !service.scaling.0.is_empty()
            || service.update_version < expected.update_version
                {
                    return Err("service update is outside admitted fixed profile/version".into());
                }
                ledger.catalog.update_service(&service);
                ledger.catalog.services.get_mut(&service.name)
                    .expect("admitted service update").update_needed = true;
                placement.service_update = Some(service.clone());
                placement.service_retry_at = Some(Instant::now() + Duration::from_secs(5));
                Ok(NodeUpdateServiceRequest { service })
            },
            |manager, _, body| Ok(vec![Action::send(
                index,
                manager.link(index)?,
                NodeRequest::node_update_service(body, &manager.children[index].generation())?,
            )?]),
        ).await?;
        Ok(())
    }
}
