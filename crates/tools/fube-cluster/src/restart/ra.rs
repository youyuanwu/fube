//! Fenced single-slot volatile restart under the original embedded supervisor.
use super::*;
use fube_local_host::process::OwnedApp;
use fube_ra::{
    entity::{FmSession, RestartBinding, RestartProfile, RestartSession, StandbyDiscovery},
    protocol::{NodeDescription, NodeInstance},
};
use fube_ra_store::Store;
use std::{
    collections::BTreeMap,
    future::Future,
    path::PathBuf,
    pin::Pin,
    task::Poll,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::task::JoinHandle;

mod refence;

impl ServiceProfile {
    pub(crate) fn configured_inventory(self) -> bool {
        self.configured_sizes() == Some((3, 2))
    }

    pub(crate) fn restart_profile(self) -> Result<RestartProfile> {
        match self {
            Self::Stateless => Ok(RestartProfile::Stateless),
            Self::StatefulSingleton => Ok(RestartProfile::VolatileSingleton),
            _ => Err("SQLite RA handoff requires stateless or volatile singleton Nodes".into()),
        }
    }
}

impl Launch {
    pub(crate) fn restart_session(&self) -> Result<RestartSession> {
        let profile = if self.profile.configured_inventory() {
            let [primary, secondary] = self.peers.as_slice() else {
                return Err("configured restart requires two original peers".into());
            };
            RestartProfile::VolatileSecondary(fube_ra::entity::SecondaryRestart {
                primary: primary.node.clone(),
                secondary: secondary.node.clone(),
                survivor_epoch: self.survivor_epoch.ok_or("missing survivor epoch")?,
                dropped_admission: fubst::serde::Trailing(self.dropped_admission),
                replica: self.replica,
                instance: self.incarnation,
            })
        } else {
            self.profile.restart_profile()?
        };
        Ok(RestartSession {
            profile,
            id: uuid::Uuid::parse_str(&self.session).map_err(err)?.as_u128(),
        })
    }

    pub(crate) fn ra_path(&self) -> PathBuf {
        self.directory
            .with_file_name(format!("node{}", self.placement))
            .join("ra.sqlite")
    }

    pub(crate) fn ra_binding(&self) -> RestartBinding {
        RestartBinding {
            deployment: self.deployment.clone(),
            local: self.node.clone(),
            fm: FmSession {
                source: self.fm.clone(),
                generation: self.generation.number.clone(),
            },
        }
    }
}

type Loaded = Result<(Store, StandbyDiscovery)>;

struct Completion {
    manager: Manager,
    processes: Vec<Option<OwnedApp>>,
    loaded: Box<Loaded>,
    outcome: Result<Value>,
}

/// Polling an admitted transfer never moves it out of the supervisor. In
/// particular a cancelled observer cannot drop a half-connected child or FM.
pub(crate) struct Transfer {
    pub(crate) op: Option<String>,
    refence: Option<NodeDownReceipt>,
    pub(crate) status: crate::status::ClusterStatus,
    index: usize,
    work: Pin<Box<dyn Future<Output = Completion> + Send>>,
}

enum Load {
    Pending(JoinHandle<Loaded>),
    Finished(Box<Loaded>),
    Abandoning(NodeInstance, Store),
}

impl Load {
    async fn resolve(&mut self) -> Result<&(Store, StandbyDiscovery)> {
        if let Self::Pending(task) = self {
            *self = Self::Finished(Box::new(task.await.unwrap_or_else(|e| Err(err(e)))));
        }
        match self {
            Self::Finished(result) => (**result).as_ref().map_err(Clone::clone),
            Self::Abandoning(..) => Err("RA reservation is being abandoned".into()),
            Self::Pending(_) => unreachable!(),
        }
    }

    async fn close(&mut self) -> Result<()> {
        let store = match self {
            Self::Abandoning(_, store) => store,
            _ => &self.resolve().await?.0,
        };
        let report = store.close().await.map_err(err)?;
        if report.is_clean() {
            Ok(())
        } else {
            Err(err(report))
        }
    }
}

#[derive(Default)]
pub(crate) struct RaStores {
    loads: BTreeMap<usize, Load>,
    transferring: std::collections::BTreeSet<usize>,
}

impl RaStores {
    pub(super) fn transferred(&self, index: usize) -> bool {
        self.transferring.contains(&index)
    }

    pub(crate) async fn close(&mut self) -> Result<()> {
        let mut failures = vec![];
        for (index, load) in &mut self.loads {
            if let Err(error) = load.close().await {
                failures.push(format!("node {}: {error}", index + 1));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("; "))
        }
    }
}

impl Manager {
    fn verify_configured_survivors(
        &self,
        index: usize,
        processes: &mut [Option<OwnedApp>],
        fenced: &[NodeDownReceipt],
    ) -> Result<()> {
        let placement = &self.ledger.placements[index];
        let proof = placement
            .node_down
            .as_ref()
            .ok_or("missing configured NodeDown")?;
        let inventory = placement.restart_inventory.as_ref();
        let interrupted = inventory.is_some_and(|i| i.interrupted());
        let registered = inventory.map_or(&proof.node, |inventory| &inventory.catalog_node);
        if self.children.len() != self.ledger.placements.len()
            || self
                .ledger
                .catalog
                .nodes
                .get(&crate::model::node_key(&proof.node))
                .is_none_or(|node| {
                    &node.instance != registered
                        || node.is_up
                        || node.state_removed
                        || (!node.replica_uploaded && !interrupted)
                })
        {
            return Err("failed Node is not the current fenced FM owner".into());
        }
        for (i, child) in self.children.iter().enumerate() {
            if i == index {
                continue;
            }
            self.verify_survivor(i, processes)?;
            let slot = child
                .launch
                .peers
                .iter()
                .position(|peer| peer.node.id == proof.node.id)
                .ok_or("survivor does not own the fenced Node route")?;
            let previous = self.route_fence(index, &child.launch.peers[slot], fenced)?;
            if !interrupted && previous != proof {
                return Err("survivor route does not match the latest NodeDown".into());
            }
            child.verify_peer_down(slot, previous)?;
        }
        Ok(())
    }

    pub(crate) fn verify_rejoin_survivors(
        &self,
        index: usize,
        processes: &mut [Option<OwnedApp>],
    ) -> Result<()> {
        self.ledger.placements[index]
            .restart_inventory
            .as_ref()
            .ok_or("missing configured restart inventory")?
            .check_pending_binding(&self.ledger.catalog)?;
        self.verify_bound_survivors(index, processes)
    }

    pub(crate) fn verify_bound_survivors(
        &self,
        index: usize,
        processes: &mut [Option<OwnedApp>],
    ) -> Result<()> {
        self.check_bound_survivors(index, |i| self.verify_survivor(i, processes))
    }

    pub(crate) fn verify_bound_survivor_apps(&self, index: usize) -> Result<()> {
        self.check_bound_survivors(index, |i| self.verify_survivor_app(i))
    }

    pub(crate) fn admission_survivors_live(
        &self,
        index: usize,
    ) -> impl FnOnce() -> bool + Send + 'static {
        // FM serializes changes to the bindings, but links and apps can exit during commit.
        let mut owners = Vec::with_capacity(2);
        let bound = self.check_bound_survivors(index, |i| {
            self.verify_survivor_app(i)?;
            let child = &self.children[i];
            let link = child.link.clone().ok_or("missing survivor link")?;
            let profile = self.ledger.placements[i]
                .profile
                .clone()
                .ok_or("missing survivor profile")?;
            owners.push((link, child.node_pid, profile));
            Ok(())
        });
        move || {
            bound.is_ok()
                && owners.len() == 2
                && owners.iter().all(|(link, pid, profile)| {
                    link.is_live() && profile.observe_live(*pid).is_ok()
                })
        }
    }

    fn check_bound_survivors(
        &self,
        index: usize,
        mut check: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        for peer in &self.ledger.placements[index].launch.peers {
            let i = self
                .ledger
                .placements
                .iter()
                .position(|p| {
                    p.launch.node == peer.node
                        && p.launch.session == peer.session
                        && p.replica == peer.replica
                        && p.incarnation == peer.incarnation
                })
                .ok_or("configured survivor does not match the restart binding")?;
            check(i)?;
        }
        Ok(())
    }

    fn verify_survivor(&self, i: usize, processes: &mut [Option<OwnedApp>]) -> Result<()> {
        let process = processes
            .get_mut(i)
            .and_then(Option::as_mut)
            .ok_or("missing surviving Node owner")?;
        if self.children[i].node_pid != process.pid() {
            return Err("missing original live survivor session".into());
        }
        process.check_alive().map_err(err)?;
        self.verify_survivor_app(i)
    }

    fn verify_survivor_app(&self, i: usize) -> Result<()> {
        let child = &self.children[i];
        let placement = &self.ledger.placements[i];
        let node = self
            .ledger
            .catalog
            .nodes
            .get(&crate::model::node_key(&child.launch.node))
            .ok_or("missing canonical survivor")?;
        if child.launch.node != placement.launch.node
            || child.launch.session != placement.launch.session
            || child.launch.deployment != self.deployment
            || node.instance != child.launch.node
            || !node.is_up
            || !node.replica_uploaded
            || node.state_removed
            || !placement.link_alive
            || placement.observed != Observed::Running
            || child.link.as_ref().is_none_or(|link| !link.is_live())
        {
            return Err("missing original live survivor session".into());
        }
        let metadata = child.metadata.as_ref().ok_or("missing survivor metadata")?;
        self.validate_metadata(i, metadata, true)?;
        let profile = placement
            .profile
            .as_ref()
            .filter(|profile| metadata.profile.as_ref() == Some(*profile))
            .ok_or("missing or changed survivor app profile")?;
        profile.validate(&child.launch)?;
        profile
            .observe_live(child.node_pid)
            .map_err(|error| format!("survivor app is not live under its Node: {error}"))
    }
}

impl Cluster {
    /// Opt in before launching the original Nodes. The embedded FM
    /// stays alive; this profile does not support fresh-empty replacement.
    pub async fn start_with_ra_store(&mut self) -> Result<()> {
        if self.config.profile.configured_inventory() {
            if self.manager.ledger.placements.len() != 3 {
                return Err("configured SQLite inventory requires exactly three Nodes".into());
            }
        } else {
            self.config.profile.restart_profile()?;
        }
        if self.manager.finished.is_some()
            || !self.manager.children.is_empty()
            || self.remote.is_some()
            || self.ra_stores.is_some()
        {
            return Err("SQLite RA requires a fresh embedded cluster".into());
        }
        self.ra_stores = Some(RaStores::default());
        self.start().await
    }

    fn fenced_ra_owner(&self, index: usize) -> Result<(&Launch, NodeDescription)> {
        self.manager.check_update_admission()?;
        let child = &self.manager.children[index];
        let launch = &child.launch;
        let placement = &self.manager.ledger.placements[index];
        let generation = self
            .manager
            .ledger
            .generation
            .as_ref()
            .map_or(&placement.launch.generation.number, |round| &round.number);
        let proof = placement
            .node_down
            .as_ref()
            .ok_or("FM has not confirmed NodeDown")?;
        let process = self
            .processes
            .get(index)
            .and_then(Option::as_ref)
            .ok_or("missing original Node process owner")?;
        let status = process.status();
        let interrupted = placement
            .restart_inventory
            .as_ref()
            .is_some_and(|inventory| inventory.interrupted());
        if let Some(metadata) = &child.metadata {
            self.manager.validate_metadata(
                index,
                metadata,
                !interrupted || proof.profile.is_some(),
            )?;
        } else if !interrupted || proof.profile.is_some() {
            return Err("missing original app owner".into());
        }
        proof.validate(
            launch,
            process.pid(),
            child.metadata.as_ref().and_then(|m| m.profile.as_ref()),
        )?;
        if self.remote.is_some()
            || self.manager.progressing_io
            || self.manager.ledger.reopening
            || self.manager.ledger.generation_pending()
            || launch.deployment != self.interlock.deployment
            || launch.deployment != self.manager.deployment
            || launch.deployment != placement.launch.deployment
            || launch.parent_pid != std::process::id()
            || child.node_pid != process.pid()
            || launch.profile != self.manager.profile
            || launch.profile != placement.launch.profile
            || launch.placement as usize != index + 1
            || launch.node != placement.launch.node
            || launch.fm != placement.launch.fm
            || launch.session != placement.launch.session
            || launch.directory != placement.launch.directory
            || launch.generation.for_fm_replica
            || launch.generation.number != *generation
            || child.link.is_some()
            || placement.link_alive
            || placement.observed != Observed::Down
            || placement.endpoint.is_some()
            || placement.service_update.is_some()
            || placement.owned_profile() != proof.profile.as_ref()
            || !self.fenced_nodes.contains(proof)
            || !status.exit_observed
            || !status.reaped
            || !status.group_drained
        {
            return Err("RA restart requires the exact retired Node and app owners".into());
        }
        verify_fencing(proof)?;
        // The retired listener is not a candidate endpoint for a new NodeUp.
        let mut node = placement
            .node_description
            .clone()
            .or_else(|| {
                if !interrupted {
                    return None;
                }
                let prior = self
                    .manager
                    .ledger
                    .catalog
                    .nodes
                    .get(&crate::model::node_key(&launch.node))?;
                Some(prior.description.clone())
            })
            .ok_or("missing original NodeUp")?;
        node.address.clear();
        node.cluster_connection_port = 0;
        node.http_gateway_port = 0;
        Ok((launch, node))
    }

    /// After explicit NodeDown, load the original store once for inspection.
    /// No replacement is spawned, registered or authorized to serve.
    pub async fn prepare_ra_restart(&mut self, node: u8) -> Result<&StandbyDiscovery> {
        let index = self.node_index(node)?;
        let (launch, description) = self.fenced_ra_owner(index)?;
        let path = launch.ra_path();
        let binding = launch.ra_binding();
        let configured = if launch.profile.configured_inventory() {
            let previous = self.manager.ledger.configured_restart_predecessor(index)?;
            self.manager.verify_configured_survivors(
                index,
                &mut self.processes,
                &self.fenced_nodes,
            )?;
            Some(previous)
        } else {
            None
        };
        let stores = self
            .ra_stores
            .as_mut()
            .ok_or("SQLite RA was not provisioned")?;
        if stores.transferring.contains(&index) {
            return Err("restart reservation already handed off".into());
        }
        let load = stores.loads.entry(index).or_insert_with(|| {
            Load::Pending(tokio::spawn(async move {
                let elapsed = SystemTime::now().duration_since(UNIX_EPOCH).map_err(err)?;
                // Common/DateTime.cpp: UnixTimeToFileTime, 100 ns since 1601.
                let ticks = u64::try_from(elapsed.as_nanos() / 100 + 116_444_736_000_000_000)
                    .map_err(err)?;
                binding
                    .open_existing(
                        path,
                        Default::default(),
                        ticks,
                        description,
                        Default::default(),
                    )
                    .await
                    .map_err(err)
            }))
        });
        let model = &load.resolve().await?.1;
        if let Some(previous) = configured {
            self.manager.verify_configured_survivors(
                index,
                &mut self.processes,
                &self.fenced_nodes,
            )?;
            let deleted = self.manager.ledger.placements[index]
                .restart_inventory
                .as_ref()
                .is_some_and(|inventory| inventory.locally_deleted());
            if !model
                .inspect_volatile_tombstone()
                .map_err(err)?
                .is_some_and(|(fixed, removed)| {
                    removed == deleted
                        && crate::fm::RestartInventory::matches_drop(
                            previous,
                            fixed,
                            model.local_node(),
                        )
                })
            {
                return Err("recovered FT does not match the fenced replica".into());
            }
        }
        Ok(model)
    }

    /// Retire an exact, unpublished reservation before a handoff is admitted.
    /// The durable high-water mark remains consumed even if the clock rolls back.
    pub async fn abandon_ra_restart(&mut self, node: u8, reserved: &NodeInstance) -> Result<()> {
        let index = self.node_index(node)?;
        self.fenced_ra_owner(index)?;
        let stores = self
            .ra_stores
            .as_mut()
            .ok_or("SQLite RA was not provisioned")?;
        if stores.transferring.contains(&index) {
            return Err("cannot abandon a transferred reservation".into());
        }
        let load = stores
            .loads
            .get_mut(&index)
            .ok_or("no prepared RA reservation")?;
        match load {
            Load::Finished(result) => {
                let (store, model) = result.as_ref().as_ref().map_err(Clone::clone)?;
                if model.local_node() != reserved {
                    return Err("stale RA reservation".into());
                }
                *load = Load::Abandoning(reserved.clone(), store.clone());
            }
            Load::Abandoning(owner, _) if owner == reserved => {}
            _ => return Err("no matching completed RA reservation".into()),
        }
        load.close().await?;
        stores.loads.remove(&index);
        Ok(())
    }

    pub(crate) async fn restart_prepared_ra(
        &mut self,
        node: u8,
        op: Option<String>,
    ) -> Result<Value> {
        if let Some(transfer) = &self.ra_restart {
            if transfer.refence.is_none()
                && transfer.op == op
                && transfer.index + 1 == usize::from(node)
            {
                return self.finish_ra_transfer().await;
            }
            return Err("another RA restart owns the original handoff".into());
        }
        let index = self.node_index(node)?;
        let (original, _) = self.fenced_ra_owner(index)?;
        let original = original.clone();
        if original.profile.configured_inventory() {
            self.manager.ledger.configured_restart_predecessor(index)?;
            self.manager.verify_configured_survivors(
                index,
                &mut self.processes,
                &self.fenced_nodes,
            )?;
        }
        let policy = self
            .manager
            .ledger
            .catalog
            .nodes
            .get(&crate::model::node_key(&original.node))
            .ok_or("missing canonical NodeDown")?;
        let placement = &self.manager.ledger.placements[index];
        let before_node_up = placement.bootstrap == crate::fm::Bootstrap::NodeUp
            && placement
                .restart_inventory
                .as_ref()
                .is_some_and(|inventory| {
                    inventory.interrupted() && inventory.catalog_node == policy.instance
                });
        if (policy.instance != original.node && !before_node_up)
            || policy.is_up
            || policy.state_removed
            || !policy.activated
            || policy.activation_intent.is_some()
        {
            return Err("RA handoff requires a settled, activated predecessor policy".into());
        }
        let generation = original.generation.clone();
        let stores = self
            .ra_stores
            .as_mut()
            .ok_or("SQLite RA was not provisioned")?;
        let Some(Load::Finished(loaded)) = stores.loads.get(&index) else {
            return Err("complete prepare_ra_restart before infrastructure restart".into());
        };
        let (_, model) = loaded.as_ref().as_ref().map_err(Clone::clone)?;
        let mut launch = self
            .manager
            .ledger
            .prepare_restart_at(index, Some(model.local_node().instance))?;
        launch.generation = generation;
        let failure = self
            .manager
            .ledger
            .node_failures
            .iter()
            .find(|failure| {
                failure.index == index
                    && Some(&failure.receipt)
                        == self.manager.ledger.placements[index].node_down.as_ref()
            })
            .ok_or("missing confirmed RA predecessor")?;
        let session = launch.restart_session()?;
        let mut inventory = crate::fm::RestartInventory::new(
            failure,
            self.manager.ledger.placements[index]
                .restart_inventory
                .as_ref(),
            &launch,
            model
                .volatile_tombstone(session.profile.clone())
                .map_err(err)?,
        )?;
        if launch.profile.configured_inventory() {
            inventory.bind_survivors(&launch, self.manager.ledger.current_membership()?)?;
        }
        inventory.validate_predecessor(&self.manager.ledger.catalog)?;
        let fencing = failure.receipt.clone();
        let fenced = self.fenced_nodes.clone();
        if stores.transferring.contains(&index) {
            return Err("restart reservation already handed off".into());
        }
        let executable = self.config.executable.clone();
        let mut status = self.manager.status_typed();
        status.details.insert(
            "ra_restart".into(),
            json!({
                "node":node, "reserved_instance":launch.node.instance, "op":op
            }),
        );
        let mut manager = self.manager.take_for_ra_restart()?;
        let mut processes = std::mem::take(&mut self.processes);
        let Some(Load::Finished(mut loaded)) = stores.loads.remove(&index) else {
            unreachable!()
        };
        stores.transferring.insert(index);
        let work = Box::pin(async move {
            let outcome = async {
                let (store, model) = loaded.as_mut().as_mut().map_err(|error| error.clone())?;
                model.stage_volatile_restart(session).await.map_err(err)?;
                if !store.close().await.map_err(err)?.is_clean() {
                    return Err("RA store handoff did not drain cleanly".into());
                }
                if original.profile.configured_inventory() {
                    manager.verify_configured_survivors(index, &mut processes, &fenced)?;
                }
                manager
                    .install_restart(index, launch, Some(inventory))
                    .await?;
                processes[index].take();
                Self::spawn_owned(&mut manager, &mut processes, None, &executable, index, true)
                    .await?;
                if original.profile.configured_inventory() {
                    rebind_node_peers(
                        &mut manager,
                        &mut processes,
                        None,
                        &fenced,
                        index,
                        &original,
                        &fencing,
                    )
                    .await?;
                    manager.check_update_admission()?;
                    for (i, child) in manager.children.iter().enumerate() {
                        let owner = processes[i].as_mut().ok_or("missing rebound Node owner")?;
                        owner.check_alive().map_err(err)?;
                        if owner.pid() != child.node_pid
                            || child.link.as_ref().is_none_or(|link| !link.is_live())
                            || !manager.ledger.placements[i].link_alive
                        {
                            return Err("Node session lost during Secondary peer binding".into());
                        }
                    }
                    let slot = &mut manager.ledger.placements[index];
                    slot.restart_inventory
                        .as_mut()
                        .ok_or("missing Secondary inventory")?
                        .finish_peer_binding(&manager.ledger.catalog)?;
                }
                manager.finish_node_infrastructure(index)
            }
            .await;
            Completion {
                manager,
                processes,
                loaded,
                outcome,
            }
        });
        self.ra_restart = Some(Transfer {
            op,
            refence: None,
            index,
            status,
            work,
        });
        self.finish_ra_transfer().await
    }

    pub(crate) async fn finish_ra_transfer(&mut self) -> Result<Value> {
        let transfer = self.ra_restart.as_mut().expect("admitted RA restart");
        let completion = transfer.work.as_mut().await;
        self.publish_transfer(completion)
    }

    pub(crate) async fn advance_ra_transfer(&mut self) {
        let transfer = self.ra_restart.as_mut().expect("admitted RA restart");
        let ready = std::future::poll_fn(|cx| Poll::Ready(transfer.work.as_mut().poll(cx))).await;
        if let Poll::Ready(completion) = ready {
            let _ = self.publish_transfer(completion);
        }
    }

    fn publish_transfer(&mut self, completion: Completion) -> Result<Value> {
        let Transfer {
            index, op, refence, ..
        } = self.ra_restart.take().expect("completed RA restart");
        self.manager = completion.manager;
        self.processes = completion.processes;
        let stores = self.ra_stores.as_mut().expect("SQLite RA");
        if completion.outcome.is_ok() {
            stores.transferring.remove(&index);
            if let Some(proof) = refence {
                self.fenced_nodes.push(proof);
            }
        } else if refence.is_some() {
            // An uncertain retirement cannot authorize a second grant mutation.
            stores.loads.insert(
                index,
                Load::Finished(Box::new(Err("failed RA retirement remains fenced".into()))),
            );
        } else {
            stores
                .loads
                .insert(index, Load::Finished(completion.loaded));
        }
        let Some(op) = op else {
            return completion.outcome;
        };
        let outcome = completion
            .outcome
            .and_then(|mut outcome| {
                outcome["op"] = json!(op);
                serde_json::from_value::<OperationOutcome>(outcome).map_err(err)
            })
            .unwrap_or_else(|error| {
                OperationOutcome::new(&op, OperationState::Unknown).with_error(error)
            });
        self.driver_commands
            .iter_mut()
            .find(|(request, _)| request.op == op)
            .expect("admitted restart command")
            .1 = Some(Ok(outcome.clone()));
        Ok(outcome.json())
    }
}
