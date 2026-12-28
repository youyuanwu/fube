use super::*;
use crate::fm::{AppLaunch, Bootstrap};
use fube_ra::entity::RestartProgress;

impl RecoveredHost {
    pub(crate) fn confirmation(&self, launch: &Launch) -> Result<NodeControl> {
        Ok(NodeControl::PublishRecoveredProfile {
            app_pid: self.profile(launch)?.app_pid,
            runtime_id: self.runtime_id.clone(),
        })
    }

    fn profile(&self, launch: &Launch) -> Result<&ActualProfile> {
        let profile = self
            .metadata
            .profile
            .as_ref()
            .ok_or("missing recovered app")?;
        profile.validate(launch)?;
        uuid::Uuid::parse_str(&self.host_id).map_err(err)?;
        uuid::Uuid::parse_str(&self.runtime_id).map_err(err)?;
        if profile.app_pid == self.metadata.pid
            || profile.runtime_root.parent() != Some(launch.directory.join("hosting").as_path())
        {
            return Err("invalid recovered app owner".into());
        }
        Ok(profile)
    }

    // A file alone is not a process capability. Observe the registered app
    // while it is still the original Node's child and its own group leader.
    pub(crate) fn observe_live(&self, launch: &Launch) -> Result<()> {
        let profile = self.profile(launch)?;
        let path = PathBuf::from(format!("/proc/{}", profile.app_pid));
        let stat = fs::read_to_string(path.join("stat")).map_err(err)?;
        let (_, fields) = stat.rsplit_once(')').ok_or("invalid app observation")?;
        let mut fields = fields.split_whitespace();
        if matches!(fields.next(), None | Some("Z" | "X"))
            || fields.next().and_then(|s| s.parse().ok()) != Some(self.metadata.pid)
            || fields.next().and_then(|s| s.parse().ok()) != Some(profile.app_pid)
            || !fs::read_link(path.join("exe"))
                .map_err(err)?
                .starts_with(&profile.runtime_root)
        {
            return Err("recovered app does not belong to the live Node".into());
        }
        Ok(())
    }
}

impl Cluster {
    /// Confirm the exit of an exact failed replacement before profile
    /// admission. This operation neither kills a child nor starts a new one.
    pub async fn refence_ra_restart(&mut self, node: u8, failed: &NodeInstance) -> Result<()> {
        if let Some(transfer) = &self.ra_restart {
            if transfer.index + 1 == usize::from(node)
                && transfer
                    .refence
                    .as_ref()
                    .is_some_and(|proof| &proof.node == failed)
            {
                return self.finish_ra_transfer().await.map(|_| ());
            }
            return Err("another operation owns the RA transfer".into());
        }
        let index = self.node_index(node)?;
        self.manager.check_update_admission()?;
        let child = &self.manager.children[index];
        let launch = &child.launch;
        let ledger = &self.manager.ledger;
        let placement = &ledger.placements[index];
        if &launch.node == failed
            && placement
                .restart_inventory
                .as_ref()
                .is_some_and(|inventory| inventory.interrupted())
        {
            self.fenced_ra_owner(index)?;
            return Ok(());
        }
        let progress = match placement.bootstrap {
            Bootstrap::NodeUp => RestartProgress::BeforeNodeUp,
            Bootstrap::FinalUpload => RestartProgress::AwaitingInventory,
            Bootstrap::RestartRemoval => RestartProgress::AwaitingRemoval,
            Bootstrap::Metadata => RestartProgress::AwaitingProfile,
            Bootstrap::Admitted => return Err("profile already admitted".into()),
        };
        let canonical = ledger
            .catalog
            .nodes
            .get(&crate::model::node_key(failed))
            .ok_or("missing canonical predecessor")?;
        let current = match progress {
            RestartProgress::BeforeNodeUp => {
                !canonical.is_up
                    && canonical.instance.id == failed.id
                    && canonical.instance.instance < failed.instance
            }
            RestartProgress::AwaitingInventory
            | RestartProgress::AwaitingRemoval
            | RestartProgress::AwaitingProfile => {
                canonical.is_up
                    && &canonical.instance == failed
                    && canonical.replica_uploaded
                        == (progress != RestartProgress::AwaitingInventory)
            }
        };
        if !current || canonical.state_removed {
            return Err("failed RA does not match committed FM bootstrap progress".into());
        }
        let stores = self
            .ra_stores
            .as_mut()
            .ok_or("SQLite RA was not provisioned")?;
        let Some(Load::Finished(loaded)) = stores.loads.get(&index) else {
            return Err("missing failed RA reservation".into());
        };
        let (_, model) = loaded.as_ref().as_ref().map_err(Clone::clone)?;
        if !stores.transferred(index)
            || !matches!(launch.profile, ServiceProfile::Stateless)
            || self.remote.is_some()
            || ledger.reopening
            || ledger.generation_pending()
            || self.manager.progressing_io
            || self.fenced_nodes.len() >= 64
            || launch.parent_pid != std::process::id()
            || launch.deployment != self.interlock.deployment
            || launch.deployment != self.manager.deployment
            || launch.placement as usize != index + 1
            || &launch.node != failed
            || model.local_node() != failed
            || placement.launch.node != *failed
            || placement.launch.session != launch.session
            || placement.launch.fm != launch.fm
            || placement.launch.generation != launch.generation
            || placement.launch.directory != launch.directory
            || placement.launch.deployment != launch.deployment
            || placement.profile.is_some()
            || placement.created
            || placement.node_down.is_some()
            || !ledger.node_failures.iter().any(|failure| {
                failure.index == index
                    && self.fenced_nodes.contains(&failure.receipt)
                    && failure.replacement.as_ref().is_some_and(|replacement| {
                        replacement.node == *failed && replacement.session == launch.session
                    })
            })
        {
            return Err("not the exact failed pre-admission RA owner".into());
        }
        if let Some(metadata) = &child.metadata {
            self.manager.validate_metadata(index, metadata, false)?;
        }
        let inventory = placement
            .restart_inventory
            .as_ref()
            .ok_or("missing restart inventory")?;
        let profile = match (&inventory.app_launch, &inventory.host, progress) {
            (AppLaunch::Withheld(listener), None, RestartProgress::AwaitingProfile)
                if child.metadata.as_ref() == Some(listener.as_ref()) =>
            {
                None
            }
            (AppLaunch::Issued, Some(host), RestartProgress::AwaitingProfile)
                if child.metadata.is_some() =>
            {
                self.manager
                    .validate_metadata(index, &host.metadata, true)?;
                Some(host.profile(launch)?)
            }
            (_, _, RestartProgress::AwaitingProfile) => {
                return Err("Hosting release lacks a live-observed app owner".into())
            }
            (AppLaunch::NotPrepared, None, _) => None,
            _ => return Err("app owner predates Hosting release".into()),
        };
        let process = self.processes[index]
            .as_mut()
            .ok_or("missing launched RA child")?;
        if process.pid() != child.node_pid || process.observed_exit().map_err(err)?.is_none() {
            return Err("failed RA child has not exited under its original owner".into());
        }
        process.cleanup().map_err(err)?;
        let physical = process.status();
        let proof = NodeDownReceipt {
            deployment: launch.deployment.clone(),
            session: launch.session.clone(),
            node: launch.node.clone(),
            node_pid: process.pid(),
            profile: profile.cloned(),
            node_group_drained: physical.exit_observed && physical.reaped && physical.group_drained,
            // As in node_down_typed, verify_fencing checks both groups below.
            app_group_drained: true,
        };
        verify_fencing(&proof)?;
        proof.validate(launch, child.node_pid, profile)?;
        let mut status = self.manager.status_typed();
        status.details.insert(
            "ra_restart".into(),
            json!({
                "node":node, "reserved_instance":failed.instance, "phase":"refencing"
            }),
        );
        let mut manager = self.manager.take_for_ra_restart()?;
        let process = self.processes[index].take();
        let Some(Load::Finished(mut loaded)) = stores.loads.remove(&index) else {
            unreachable!()
        };
        let receipt = proof.clone();
        let work = Box::pin(async move {
            let outcome = async {
                let child = &mut manager.children[index];
                if let Some(link) = &child.link {
                    link.close().await?;
                }
                child.link = None;
                let launch = &child.launch;
                let (_, model) = loaded.as_mut().as_mut().map_err(|e| e.clone())?;
                let session = uuid::Uuid::parse_str(&launch.session)
                    .map_err(err)?
                    .as_u128();
                let deleted = launch
                    .ra_binding()
                    .retire_stateless_handoff(launch.ra_path(), session, model, progress)
                    .await
                    .map_err(err)?;
                manager
                    .update_only(|ledger| {
                        ledger.record_node_down(index, receipt)?;
                        let slot = &mut ledger.placements[index];
                        slot.restart_inventory
                            .as_mut()
                            .expect("validated restart")
                            .interrupt(&slot.launch.node, &slot.bootstrap, deleted);
                        Ok(())
                    })
                    .await?;
                Ok(Value::Null)
            }
            .await;
            Completion {
                manager,
                process,
                loaded,
                outcome,
            }
        });
        self.ra_restart = Some(Transfer {
            op: None,
            refence: Some(proof),
            index,
            status,
            work,
        });
        self.finish_ra_transfer().await.map(|_| ())
    }
}
