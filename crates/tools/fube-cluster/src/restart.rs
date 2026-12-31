use crate::status::{NodeDownStatus, RepairState, ReplicaReconfiguration};
use crate::{
    fm::Desired,
    management::Operation,
    manager::{Connection, Manager},
    process_control::{self, NodeControl},
    profile::*,
    wire::{self, Target},
    Cluster, Command, CommandAction, Observed, OperationOutcome, OperationState, ReplicaRecovery,
};
use serde_json::{json, Value};
use std::{fs, time::Duration};
use tokio::time::Instant;

mod ra;
pub(crate) use ra::{RaStores, Transfer};
pub(crate) const RA_BOOTSTRAP_TIMEOUT: Duration = Duration::from_secs(45);

/// Read-only observation. Numeric PIDs are never reconstructed into signal authority.
pub(super) fn group_stopped(group: u32) -> Result<bool> {
    for entry in fs::read_dir("/proc").map_err(err)? {
        let entry = entry.map_err(err)?;
        if entry.file_name().to_string_lossy().parse::<u32>().is_err() {
            continue;
        }
        let stat = match fs::read_to_string(entry.path().join("stat")) {
            Ok(stat) => stat,
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    || error.raw_os_error() == Some(libc::ESRCH) =>
            {
                continue
            }
            Err(error) => return Err(err(error)),
        };
        let (_, fields) = stat.rsplit_once(')').ok_or("invalid process observation")?;
        let mut fields = fields.split_whitespace();
        let state = fields.next().ok_or("missing process state")?;
        fields.next().ok_or("missing process parent")?;
        let pgid: i64 = fields
            .next()
            .ok_or("missing process group")?
            .parse()
            .map_err(err)?;
        if pgid == i64::from(group) && !matches!(state, "Z" | "X") {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) fn verify_fencing(receipt: &NodeDownReceipt) -> Result<()> {
    if !fencing_observed(receipt)? {
        return Err("owned Node or application process group is not fenced".into());
    }
    Ok(())
}

fn fencing_observed(receipt: &NodeDownReceipt) -> Result<bool> {
    Ok(receipt.node_group_drained
        && receipt.app_group_drained
        && group_stopped(receipt.node_pid)?
        && receipt
            .profile
            .as_ref()
            .map(|profile| group_stopped(profile.app_pid))
            .transpose()?
            .is_none_or(|stopped| stopped))
}

impl Connection {
    fn request_peer_down(
        &self,
        process: &mut fube_local_host::process::OwnedApp,
        slot: usize,
        proof: &NodeDownReceipt,
    ) -> Result<std::path::PathBuf> {
        let name = format!("peer-down-{slot}-{}", proof.node.instance);
        let ready = self.launch.directory.join(format!("{name}-ready.json"));
        if !ready.try_exists().map_err(err)? {
            write_json(&self.launch.directory.join(format!("{name}.json")), proof)?;
            process_control::send(
                process,
                &self.launch,
                NodeControl::PeerDown {
                    slot,
                    instance: proof.node.instance,
                },
            )?;
        }
        Ok(ready)
    }

    fn peer_update_receipt(&self, slot: usize, replacement: &Launch) -> Result<PeerUpdateReceipt> {
        let path = self.launch.directory.join(format!(
            "peer-update-{slot}-{}-ready.json",
            replacement.node.instance
        ));
        let receipt: PeerUpdateReceipt = read_json(&path)?;
        if receipt.deployment != self.launch.deployment
            || receipt.session != self.launch.session
            || receipt.node_pid != self.node_pid
            || receipt.previous != self.launch.peers[slot].node
            || receipt.replacement != replacement.node
            || !receipt.address.ip().is_loopback()
            || receipt.address.port() == 0
        {
            return Err("peer replacement receipt is not from the original surviving owner".into());
        }
        Ok(receipt)
    }

    fn verify_peer_down(&self, slot: usize, proof: &NodeDownReceipt) -> Result<()> {
        let path = self.launch.directory.join(format!(
            "peer-down-{slot}-{}-ready.json",
            proof.node.instance
        ));
        let receipt: PeerDownReceipt = read_json(&path)?;
        if receipt.deployment != self.launch.deployment
            || receipt.session != self.launch.session
            || receipt.node_pid != self.node_pid
            || receipt.peer != proof.node
        {
            return Err("peer fencing receipt has a foreign owner".into());
        }
        Ok(())
    }
}

impl Manager {
    // A partial rebind can leave the two survivors on different retired
    // incarnations. Each route must have its own original physical fence.
    fn route_fence<'a>(
        &self,
        index: usize,
        peer: &Peer,
        fenced: &'a [NodeDownReceipt],
    ) -> Result<&'a NodeDownReceipt> {
        let proof = fenced
            .iter()
            .find(|proof| {
                proof.node == peer.node
                    && proof.session == peer.session
                    && proof.deployment == self.deployment
            })
            .ok_or("missing exact retired peer owner")?;
        if !self
            .ledger
            .node_failures
            .iter()
            .any(|f| f.index == index && f.receipt == *proof)
        {
            return Err("retired peer is not in the committed failure history".into());
        }
        verify_fencing(proof)?;
        Ok(proof)
    }

    pub(crate) async fn node_down(
        &mut self,
        index: usize,
        receipt: NodeDownReceipt,
    ) -> Result<Value> {
        self.node_down_typed(index, receipt)
            .await
            .map(|status| json!(status))
    }

    pub(crate) async fn node_down_typed(
        &mut self,
        index: usize,
        receipt: NodeDownReceipt,
    ) -> Result<NodeDownStatus> {
        if let Some(failure) = self
            .ledger
            .node_failures
            .iter()
            .find(|f| f.receipt.node == receipt.node)
        {
            if failure.receipt != receipt || failure.index != index {
                return Err("NodeDown receipt changed for a fenced incarnation".into());
            }
            return Ok(NodeDownStatus {
                state: OperationState::Down,
                node: (index + 1) as u8,
                duplicate: Some(true),
                replica_reconfiguration: if failure.recovery_error.is_some() {
                    ReplicaReconfiguration::Blocked
                } else if failure.desired == Desired::Absent
                    || failure
                        .body
                        .as_ref()
                        .is_none_or(|body| !body.service.stateful)
                {
                    ReplicaReconfiguration::NotRequired
                } else {
                    ReplicaReconfiguration::Recorded
                },
                error: failure.recovery_error.clone(),
            });
        }
        if self.finished.is_some() {
            return Err("NodeDown requires the live original FM".into());
        }
        let child = self
            .children
            .get(index)
            .ok_or("unknown NodeDown placement")?;
        receipt.validate(
            &child.launch,
            child.node_pid,
            child
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.profile.as_ref()),
        )?;
        verify_fencing(&receipt)?;
        let body = self
            .update(
                |ledger| ledger.record_node_down(index, receipt),
                |manager, ledger, body| {
                    body.as_ref()
                        .map(|body| manager.configuration_action(ledger, body))
                        .transpose()
                        .map(|action| action.into_iter().collect())
                },
            )
            .await?;
        if let Some(link) = self.children[index].link.take() {
            self.children[index].launch.generation = link.generation();
            link.close().await?;
        }
        let failure = self.ledger.node_failures.last().unwrap();
        Ok(NodeDownStatus {
            state: OperationState::Down,
            node: (index + 1) as u8,
            duplicate: None,
            replica_reconfiguration: if failure.recovery_error.is_some() {
                ReplicaReconfiguration::Blocked
            } else if body.is_some() {
                ReplicaReconfiguration::Pending
            } else if failure
                .body
                .as_ref()
                .is_some_and(|body| body.service.stateful)
                && failure.desired == Desired::Running
            {
                ReplicaReconfiguration::NotRequested
            } else {
                ReplicaReconfiguration::NotRequired
            },
            error: failure.recovery_error.clone(),
        })
    }

    pub(crate) async fn prepare_node_restart(&mut self, index: usize) -> Result<Launch> {
        let mut launch = self
            .update_only(|ledger| ledger.prepare_node_restart(index))
            .await?;
        launch.generation = self.children[index].generation();
        self.install_restart(index, launch, None).await
    }

    async fn install_restart(
        &mut self,
        index: usize,
        launch: Launch,
        inventory: Option<crate::fm::RestartInventory>,
    ) -> Result<Launch> {
        let previous = self.children[index].launch.node.clone();
        self.targets
            .replace_after_fencing(
                &previous,
                Target::new(
                    launch.node.clone(),
                    wire::Role::Fm,
                    None,
                    launch.generation.clone(),
                )?,
                wire::deadline(),
            )
            .await?;
        self.update_only(|ledger| {
            ledger.install_node_restart(index, launch.clone())?;
            ledger.placements[index].restart_inventory = inventory;
            Ok(())
        })
        .await?;
        self.children[index] = Connection {
            launch: launch.clone(),
            node_pid: 0,
            link: None,
            metadata: None,
        };
        Ok(launch)
    }

    pub(crate) async fn finish_node_restart(&mut self, index: usize) -> Result<Value> {
        if self.finished.is_some()
            || self.children.get(index).is_none()
            || self.ledger.placements.get(index).is_none_or(|placement| {
                !placement.link_alive || placement.bootstrap != crate::fm::Bootstrap::Admitted
            })
        {
            return Err("restart completion requires an admitted current Node incarnation".into());
        }
        let restore_replica = self.ledger.restart_desired(index)? == Desired::Running;
        let mut rebuild_operation = None;
        if restore_replica {
            let launch = self.children[index].launch.clone();
            let failure = self
                .ledger
                .node_failures
                .iter()
                .find(|failure| {
                    failure
                        .replacement
                        .as_ref()
                        .is_some_and(|replacement| replacement.node == launch.node)
                })
                .ok_or("missing restarted replica predecessor")?;
            let body = failure
                .body
                .as_ref()
                .ok_or("restarted Node had no replica to restore")?;
            let op = format!("restart-rebuild-{}", launch.session);
            self.execute(Command::new(
                &op,
                CommandAction::RebuildReplica {
                    node: (index + 1) as u8,
                    partition: launch.partition,
                    predecessor: crate::ReplicaRef {
                        node: (index + 1) as u8,
                        node_instance: failure.receipt.node.instance,
                        replica: body.replica.id,
                        incarnation: body.replica.instance,
                    },
                },
            ))
            .await?;
            rebuild_operation = Some(op);
        }
        Ok(
            json!({"state":if restore_replica { OperationState::Pending } else { OperationState::Complete },"kind":"node_restart","node":index + 1,
            "node_instance":self.children[index].launch.node.instance,
            "rebuild_operation":rebuild_operation,
            "replica_recovery":if restore_replica { ReplicaRecovery::Pending } else { ReplicaRecovery::NotRequired }}),
        )
    }
}

impl Cluster {
    pub(crate) async fn terminate_node_owned(&mut self, node: u8, force: bool) -> Result<Value> {
        let index = self.node_index(node)?;
        let child = &self.manager.children[index];
        let launch = child.launch.clone();
        let process = self.processes[index]
            .as_mut()
            .ok_or("missing original Node process owner")?;
        if child.node_pid != process.pid() || launch.parent_pid != std::process::id() {
            return Err("Node process slot does not match its original launch owner".into());
        }
        let pid = process.pid();
        if force {
            process.cleanup().map_err(err)?;
        } else {
            if process.observed_exit().map_err(err)?.is_none() {
                process_control::send(process, &launch, NodeControl::Stop {})?;
            }
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                if let Some(exit) = process.observed_exit().map_err(err)? {
                    if !exit.success() {
                        return Err(format!(
                            "Node exited abnormally during graceful stop: {exit}"
                        ));
                    }
                    if group_stopped(pid)? {
                        process.cleanup().map_err(err)?;
                        break;
                    }
                }
                if Instant::now() >= deadline {
                    return Err("graceful Node stop deadline; use an explicit kill-node control to force termination".into());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        let status = process.status();
        if !status.reaped || !status.group_drained || !status.exit_observed {
            return Err("owned Node termination did not prove process-group retirement".into());
        }
        Ok(
            json!({"state":OperationState::Complete,"kind":if force {"node_kill"} else {"node_stop"},
            "node":node,"node_instance":launch.node.instance,"node_pid":pid,
            "node_group_drained":true,"forced":status.cleanup_forced,"node_down":"not_reported"}),
        )
    }

    pub(crate) fn refresh_node_controls(&mut self) {
        if !self.driver_commands.iter().any(|(command, result)| {
            matches!(command.action, CommandAction::RestartNode { .. })
                && matches!(result, Some(Ok(outcome)) if outcome.state == OperationState::Pending)
        }) {
            return;
        }
        let status = self.remote.as_ref().map_or_else(
            || self.manager.status_typed(),
            crate::management::Client::status_typed,
        );
        for (command, result) in &mut self.driver_commands {
            let Some(Ok(outcome)) = result else {
                continue;
            };
            if !matches!(command.action, CommandAction::RestartNode { .. })
                || outcome.state != OperationState::Pending
            {
                continue;
            }
            let node = status.nodes.get(usize::from(command.node().unwrap() - 1));
            if node.is_none_or(|node| {
                Some(node.node_instance) != outcome.node_instance
                    || matches!(node.observed, Observed::Down | Observed::Unknown)
            }) {
                outcome.state = OperationState::Unknown;
                outcome.error = Some(json!(
                    "restarted Node lost authority before recovery completed"
                ));
            } else if node.is_some_and(|node| {
                node.admitted
                    && (node.desired == Desired::Absent
                        || (node.observed == Observed::Running
                            && (!self.config.profile.stateful() || status.repair.ready)))
            }) {
                outcome.state = OperationState::Complete;
                outcome.replica_recovery = Some(ReplicaRecovery::Ready);
            }
        }
    }

    fn node_index(&self, node: u8) -> Result<usize> {
        self.check_fm_restart()?;
        let index = usize::from(node.checked_sub(1).ok_or("Node numbers start at one")?);
        if self.manager.finished.is_some() || index >= self.manager.children.len() {
            return Err("Node control requires an existing live cluster placement".into());
        }
        Ok(index)
    }

    /// Report a terminated, independently fenced original owner. Never kills a live Node.
    pub async fn node_down(&mut self, node: u8) -> Result<Value> {
        self.node_down_typed(node).await.map(|status| json!(status))
    }

    pub(crate) async fn node_down_typed(&mut self, node: u8) -> Result<NodeDownStatus> {
        let index = self.node_index(node)?;
        if self
            .ra_stores
            .as_ref()
            .is_some_and(|stores| stores.transferred(index))
        {
            return Err("failed SQLite RA launch requires explicit incarnation re-fencing".into());
        }
        let launch = self.manager.children[index].launch.clone();
        let metadata: Metadata = if let Some(remote) = &mut self.remote {
            serde_json::from_value(remote.request(Operation::NodeOwner { index }).await?)
                .map_err(err)?
        } else {
            self.manager.children[index]
                .metadata
                .clone()
                .ok_or("Node metadata is not admitted")?
        };
        if metadata.node != launch.node
            || metadata.session != launch.session
            || metadata.deployment != launch.deployment
        {
            return Err("Node owner metadata does not match the retained driver capability".into());
        }
        let process = self.processes[index]
            .as_mut()
            .ok_or("missing original Node process owner")?;
        if metadata.pid != process.pid() {
            return Err("Node metadata does not identify the original owned child".into());
        }
        if process.observed_exit().map_err(err)?.is_none() {
            return Err("Node is still alive; NodeDown does not initiate a kill".into());
        }
        process.cleanup().map_err(err)?;
        let status = process.status();
        let receipt = NodeDownReceipt {
            deployment: launch.deployment.clone(),
            session: launch.session.clone(),
            node: launch.node.clone(),
            node_pid: process.pid(),
            profile: metadata.profile.clone(),
            node_group_drained: status.reaped && status.group_drained && status.exit_observed,
            app_group_drained: true,
        };
        let until = Instant::now() + Duration::from_secs(3);
        while !fencing_observed(&receipt)? {
            if Instant::now() >= until {
                return Err("owned app process group has not retired after Node exit".into());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        receipt.validate(&launch, process.pid(), receipt.profile.as_ref())?;
        self.manager.children[index].metadata = Some(metadata);
        if !self.fenced_nodes.iter().any(|old| old.node == receipt.node) {
            if self.fenced_nodes.len() == 64 {
                return Err("64 fenced Node incarnations retained; capacity exhausted".into());
            }
            self.fenced_nodes.push(receipt.clone());
        }
        let acknowledgement = if let Some(remote) = &mut self.remote {
            serde_json::from_value::<NodeDownStatus>(
                remote
                    .request(Operation::NodeDown {
                        index,
                        receipt: receipt.clone(),
                    })
                    .await?,
            )
            .map_err(err)?
        } else {
            self.manager.node_down_typed(index, receipt.clone()).await?
        };
        self.fence_peer_routes(index, &receipt).await?;
        Ok(acknowledgement)
    }

    async fn fence_peer_routes(&mut self, index: usize, proof: &NodeDownReceipt) -> Result<()> {
        for survivor in 0..self.manager.children.len() {
            if survivor == index {
                continue;
            }
            let local = self.manager.children[survivor].launch.clone();
            let Some(slot) = local.peers.iter().position(|peer| peer.node == proof.node) else {
                continue;
            };
            if self
                .fenced_nodes
                .iter()
                .any(|proof| proof.node == local.node)
            {
                continue;
            }
            if self.processes[survivor]
                .as_mut()
                .ok_or("missing surviving Node owner")?
                .observed_exit()
                .map_err(err)?
                .is_some()
            {
                continue;
            }
            let ready = self.manager.children[survivor].request_peer_down(
                self.processes[survivor]
                    .as_mut()
                    .ok_or("missing surviving Node owner")?,
                slot,
                proof,
            )?;
            if !ready.try_exists().map_err(err)? {
                #[cfg(test)]
                self.manager
                    .pause_hosting(crate::manager::HostingGate::FencePeer(survivor))
                    .await?;
                let until = Instant::now() + Duration::from_secs(10);
                while !ready.try_exists().map_err(err)? {
                    self.drive().await;
                    if Instant::now() >= until {
                        return Err("surviving Node did not fence the failed peer route".into());
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            }
            self.manager.children[survivor].verify_peer_down(slot, proof)?;
        }
        Ok(())
    }

    /// Explicitly retire an old owner and rejoin with fresh Node/runtime/replica identities.
    pub async fn restart_node(&mut self, node: u8) -> Result<Value> {
        self.restart_node_owned(node, true).await
    }

    pub(crate) async fn restart_node_owned(&mut self, node: u8, restore: bool) -> Result<Value> {
        if self.ra_stores.is_some() {
            if restore {
                return Err(
                    "durable RA restart requires explicit infrastructure-only intent".into(),
                );
            }
            return self.restart_prepared_ra(node, None).await;
        }
        let index = self.node_index(node)?;
        if !restore
            && !self
                .fenced_nodes
                .iter()
                .any(|proof| proof.node == self.manager.children[index].launch.node)
        {
            return Err("infrastructure restart requires previously confirmed NodeDown".into());
        }
        if let Some(remote) = &mut self.remote {
            remote.request(Operation::Status).await?;
        } else {
            self.manager.drive().await;
        }
        let status = self.status_typed();
        if self.config.profile.stateful()
            && status.nodes.iter().any(|node| node.created_lifetime)
            && (!status.configuration.ready
                || (status.repair.state != RepairState::Absent && !status.repair.ready)
                || status
                    .generation_handshake
                    .as_ref()
                    .is_some_and(|generation| !generation.complete))
            && self.processes[index]
                .as_mut()
                .ok_or("missing original Node owner")?
                .observed_exit()
                .map_err(err)?
                .is_none()
        {
            return Err(
                "live Node restart requires completed membership, repair and inventory work".into(),
            );
        }
        let process = self.processes[index]
            .as_mut()
            .ok_or("missing original Node owner")?;
        if process.observed_exit().map_err(err)?.is_none() {
            process_control::send(
                process,
                &self.manager.children[index].launch,
                NodeControl::Stop {},
            )?;
            if let Err(error) =
                process.wait_exit(std::time::Instant::now() + Duration::from_secs(20))
            {
                eprintln!("explicit Node restart is fencing the original owner after stop failed: {error}");
                process.cleanup().map_err(err)?;
            }
        }
        let mut down = self.node_down_typed(node).await?;
        if restore
            && matches!(
                down.replica_reconfiguration,
                ReplicaReconfiguration::NotRequested | ReplicaReconfiguration::Recorded
            )
        {
            let launch = self.manager.children[index].launch.clone();
            let predecessor = crate::ReplicaRef {
                node,
                node_instance: launch.node.instance,
                replica: self.manager.ledger.placements[index].replica,
                incarnation: self.manager.ledger.placements[index].incarnation,
            };
            let result = self
                .reconfigure_partition(
                    &format!("restart-reconfigure-{}", launch.session),
                    &launch.partition,
                    predecessor,
                )
                .await?;
            let result: OperationOutcome = serde_json::from_value(result).map_err(err)?;
            down.replica_reconfiguration = result.state.into();
        }
        if restore && down.replica_reconfiguration == ReplicaReconfiguration::Blocked {
            return Err(format!(
                "NodeDown recorded, restart recovery blocked: {}",
                json!(down.error)
            ));
        }
        if restore
            && self.config.profile.stateful()
            && down.replica_reconfiguration == ReplicaReconfiguration::Pending
        {
            let until = Instant::now() + Duration::from_secs(30);
            while !self.status_typed().configuration.ready {
                self.drive().await;
                if Instant::now() >= until {
                    return Err("restart is waiting for survivor reconfiguration completion".into());
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
        let predecessor = self.manager.children[index].launch.clone();
        let fencing = self
            .fenced_nodes
            .iter()
            .find(|proof| proof.node == predecessor.node)
            .cloned()
            .ok_or("missing predecessor fencing receipt")?;
        let launch: Launch = if let Some(remote) = &mut self.remote {
            serde_json::from_value(
                remote
                    .request(Operation::PrepareNodeRestart { index })
                    .await?,
            )
            .map_err(err)?
        } else {
            self.manager.prepare_node_restart(index).await?
        };
        if launch.node.id != predecessor.node.id
            || launch.node.instance <= predecessor.node.instance
            || launch.deployment != predecessor.deployment
            || launch.fm != predecessor.fm
        {
            return Err("FM returned an invalid restart incarnation".into());
        }
        self.processes[index].take();
        if self.remote.is_some() {
            // The remote FM owns the reliability ledger; this is only its driver mirror.
            self.manager.ledger.placements[index] = crate::fm::Placement::new(launch.clone());
            self.manager.children[index] = Connection {
                launch: launch.clone(),
                node_pid: 0,
                link: None,
                metadata: None,
            };
            private_dir(&launch.directory)?;
            private_dir(&launch.directory.join("scratch"))?;
            write_json(&launch.directory.join("launch.json"), &launch)?;
        }
        self.spawn(index).await?;
        rebind_node_peers(
            &mut self.manager,
            &mut self.processes,
            self.remote.as_mut(),
            &self.fenced_nodes,
            index,
            &predecessor,
            &fencing,
        )
        .await?;
        if !restore {
            self.finish_node_infrastructure(index).await
        } else if let Some(remote) = &mut self.remote {
            remote.request(Operation::FinishNodeRestart { index }).await
        } else {
            self.manager.finish_node_restart(index).await
        }
    }
}

async fn rebind_node_peers(
    manager: &mut Manager,
    processes: &mut [Option<fube_local_host::process::OwnedApp>],
    mut remote: Option<&mut crate::management::Client>,
    fenced_nodes: &[NodeDownReceipt],
    index: usize,
    predecessor: &Launch,
    fencing: &NodeDownReceipt,
) -> Result<()> {
    let replacement = manager.children[index].launch.clone();
    let recovered = manager.ledger.placements[index].restart_inventory.is_some();
    for survivor in 0..manager.children.len() {
        if survivor == index {
            continue;
        }
        let local = manager.children[survivor].launch.clone();
        if fenced_nodes.iter().any(|proof| proof.node == local.node) {
            continue;
        }
        let Some(slot) = local
            .peers
            .iter()
            .position(|peer| peer.node.id == predecessor.node.id)
        else {
            if recovered {
                return Err("survivor is missing the retired Secondary route".into());
            }
            continue;
        };
        let prior = if recovered {
            manager.check_update_admission()?;
            let proof = manager.route_fence(index, &local.peers[slot], fenced_nodes)?;
            manager.children[survivor].verify_peer_down(slot, proof)?;
            proof
        } else {
            fencing
        };
        let peer = Peer {
            node: replacement.node.clone(),
            session: replacement.session.clone(),
            partition: replacement.partition.clone(),
            replica: replacement.replica,
            incarnation: replacement.incarnation,
        };
        let update = PeerUpdate {
            deployment: local.deployment.clone(),
            session: local.session.clone(),
            previous: local.peers[slot].clone(),
            replacement: peer.clone(),
            fencing: prior.clone(),
        };
        let name = format!("peer-update-{slot}-{}", replacement.node.instance);
        if recovered {
            #[cfg(test)]
            manager
                .pause_hosting(crate::manager::HostingGate::BindPeer(survivor))
                .await?;
            Cluster::guard_rejoin_survivors(manager, processes, index)?;
        }
        write_json(&local.directory.join(format!("{name}.json")), &update)?;
        if let Some(inventory) = &mut manager.ledger.placements[index].restart_inventory {
            inventory.pending_peer = Some(survivor);
        }
        process_control::send(
            processes[survivor]
                .as_mut()
                .ok_or("missing surviving Node owner")?,
            &local,
            NodeControl::PeerUpdate {
                slot,
                instance: replacement.node.instance,
            },
        )?;
        let until = Instant::now() + Duration::from_secs(10);
        let path = local.directory.join(format!("{name}-ready.json"));
        while !path.try_exists().map_err(err)? {
            if let Some(remote) = remote.as_mut() {
                let _ = remote.request(Operation::Status).await;
            } else {
                manager.drive().await;
            }
            if Instant::now() >= until {
                return Err("surviving Node did not admit the peer incarnation update".into());
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        #[cfg(test)]
        if manager.crash_ra_at == Some(crate::manager::RaCrash::PeerReady(survivor)) {
            manager.crash_ra_at = None;
            processes[index].as_mut().unwrap().cleanup().map_err(err)?;
            return Err("owned Secondary exited before observing the peer receipt".into());
        }
        let receipt = manager.children[survivor].peer_update_receipt(slot, &replacement)?;
        if recovered {
            #[cfg(test)]
            manager
                .pause_hosting(crate::manager::HostingGate::AcceptPeer(survivor))
                .await?;
            // The listener may already be installed. Keep its update pending on loss.
            Cluster::guard_rejoin_survivors(manager, processes, index)?;
            manager.check_update_admission()?;
        }
        manager.children[survivor].launch.peers[slot] = peer;
        if let Some(inventory) = &mut manager.ledger.placements[index].restart_inventory {
            inventory.pending_peer = None;
        }
        let outgoing = replacement
            .peers
            .iter()
            .position(|peer| peer.node == local.node)
            .ok_or("restarted Node is missing the current survivor binding")?;
        process_control::send(
            processes[index]
                .as_mut()
                .ok_or("missing restarted Node owner")?,
            &replacement,
            NodeControl::DialPeer {
                slot: outgoing,
                address: receipt.address,
            },
        )?;
        if recovered {
            #[cfg(test)]
            manager
                .pause_hosting(crate::manager::HostingGate::ConfirmPeer(survivor))
                .await?;
            let path = replacement
                .directory
                .join(format!("peer-connected-{outgoing}.json"));
            while !path.try_exists().map_err(err)? {
                Cluster::guard_rejoin_survivors(manager, processes, index)?;
                processes[index]
                    .as_mut()
                    .ok_or("missing restarted Node")?
                    .check_alive()
                    .map_err(err)?;
                manager.drive().await;
                if Instant::now() >= until {
                    return Err("restarted Secondary did not confirm the peer connection".into());
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let connected: PeerDialReceipt = read_json(&path)?;
            if connected.deployment != replacement.deployment
                || connected.session != replacement.session
                || connected.node_pid != manager.children[index].node_pid
                || connected.peer != local.node
                || connected.address != receipt.address
            {
                return Err("foreign Secondary peer connection receipt".into());
            }
            Cluster::guard_rejoin_survivors(manager, processes, index)?;
            #[cfg(test)]
            if manager.crash_ra_at == Some(crate::manager::RaCrash::PeerConnected(survivor)) {
                manager.crash_ra_at = None;
                processes[index].as_mut().unwrap().cleanup().map_err(err)?;
                return Err("owned Secondary exited after peer connection".into());
            }
        }
    }
    Ok(())
}
