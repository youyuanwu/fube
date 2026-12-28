//! Fenced, reporting-only restart under the original embedded supervisor.
use super::*;
use fube_ra::{
    entity::{FmSession, RestartBinding, StandbyDiscovery},
    protocol::NodeDescription,
};
use fube_ra_store::Store;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::task::JoinHandle;

impl Launch {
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

enum Load {
    Pending(JoinHandle<Loaded>),
    Finished(Box<Loaded>),
}

impl Load {
    async fn resolve(&mut self) -> Result<&(Store, StandbyDiscovery)> {
        if let Self::Pending(task) = self {
            *self = Self::Finished(Box::new(task.await.unwrap_or_else(|e| Err(err(e)))));
        }
        let Self::Finished(result) = self else {
            unreachable!()
        };
        (**result).as_ref().map_err(Clone::clone)
    }
}

#[derive(Default)]
pub(crate) struct RaStores {
    loads: BTreeMap<usize, Load>,
    transferring: std::collections::BTreeSet<usize>,
}

impl RaStores {
    pub(crate) async fn close(&mut self) -> Result<()> {
        let mut failures = vec![];
        for (index, load) in &mut self.loads {
            let result = match load.resolve().await {
                Ok((store, _)) => store.close().await.map_err(err).and_then(|report| {
                    if report.is_clean() {
                        Ok(())
                    } else {
                        Err(err(report))
                    }
                }),
                Err(error) => Err(error),
            };
            if let Err(error) = result {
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

impl Cluster {
    /// Opt in before launching the original stateless Nodes. The embedded FM
    /// stays alive; this profile does not support fresh-empty replacement.
    pub async fn start_with_ra_store(&mut self) -> Result<()> {
        if self.config.profile != ServiceProfile::Stateless
            || self.manager.finished.is_some()
            || !self.manager.children.is_empty()
            || self.remote.is_some()
            || self.ra_stores.is_some()
        {
            return Err("SQLite RA requires a fresh stateless embedded cluster".into());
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
        let metadata = child
            .metadata
            .as_ref()
            .ok_or("missing original app owner")?;
        self.manager.validate_metadata(index, metadata, true)?;
        proof.validate(launch, process.pid(), metadata.profile.as_ref())?;
        if self.remote.is_some()
            || self.manager.progressing_io
            || self.manager.ledger.reopening
            || self.manager.ledger.generation_pending()
            || launch.deployment != self.interlock.deployment
            || launch.deployment != self.manager.deployment
            || launch.deployment != placement.launch.deployment
            || launch.parent_pid != std::process::id()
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
            || placement.profile != proof.profile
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
        Ok(&load.resolve().await?.1)
    }

    pub(super) async fn restart_prepared_ra(&mut self, node: u8) -> Result<Value> {
        let index = self.node_index(node)?;
        let (original, _) = self.fenced_ra_owner(index)?;
        let policy = self
            .manager
            .ledger
            .catalog
            .nodes
            .get(&crate::model::node_key(&original.node))
            .ok_or("missing canonical NodeDown")?;
        if policy.instance != original.node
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
        let (store, model) = loaded.as_ref().as_ref().map_err(Clone::clone)?;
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
        let inventory = crate::fm::RestartInventory::new(
            failure,
            self.manager.ledger.placements[index]
                .restart_inventory
                .as_ref(),
            &launch.node,
            model.stateless_tombstone().map_err(err)?,
        )?;
        if !stores.transferring.insert(index) {
            return Err("restart reservation already handed off".into());
        }
        // From here cancellation cannot grant a second process the same slot.
        model
            .stage_stateless_restart(
                uuid::Uuid::parse_str(&launch.session)
                    .map_err(err)?
                    .as_u128(),
            )
            .await
            .map_err(err)?;
        if !store.close().await.map_err(err)?.is_clean() {
            return Err("RA store handoff did not drain cleanly".into());
        }
        self.manager
            .install_restart(index, launch, Some(inventory))
            .await?;
        self.processes[index].take();
        self.spawn(index).await?;
        let stores = self.ra_stores.as_mut().unwrap();
        stores.loads.remove(&index);
        stores.transferring.remove(&index);
        self.finish_node_infrastructure(index).await
    }
}
