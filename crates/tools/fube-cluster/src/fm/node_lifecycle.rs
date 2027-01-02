use super::*;
use crate::profile::{Metadata, NodeDownReceipt, Peer, RecoveredHost};
use fube_ra::protocol::{NativeReplicaRole, NativeReplicaState};

#[derive(Clone)]
pub(crate) enum AppLaunch {
    NotPrepared,
    Withheld(Box<Metadata>),
    Issued,
}

/// One closed volatile slot on an explicitly fenced successor. A deleted
/// tombstone still contributes to NodeUp but has no ReplicaUp entry.
#[derive(Clone)]
pub(crate) struct RestartInventory {
    pub(crate) tombstone: Option<Box<AddInstance>>,
    pub(crate) origin: NodeInstance,
    pub(crate) app_launch: AppLaunch,
    pub(crate) host: Option<Box<RecoveredHost>>,
    survivors: Option<Box<Configuration>>,
    peers_bound: bool,
    pub(crate) pending_peer: Option<usize>,
    // NodeUp and ReplicaUp advance independent owners across failed attempts.
    pub(crate) catalog_node: NodeInstance,
    predecessor: NodeInstance,
    deleted: bool,
    pending_delete: bool,
    interrupted: bool,
}

impl RestartInventory {
    pub(crate) fn matches_drop(
        previous: &AddInstance,
        fixed: &AddInstance,
        successor: &NodeInstance,
    ) -> bool {
        let mut expected = previous.clone();
        // A destination that committed Activate but never replied can retain
        // the admission PC. Do not replace its historical FT with FM's CC.
        if previous.replica.current_role == NativeReplicaRole::Secondary
            && !previous.replica.up
            && previous.replica.state == NativeReplicaState::Dropped
            && (previous.unit.target, previous.unit.minimum) == (3, 2)
        {
            if fixed.unit.previous == Epoch::default()
                && node_down_epoch(fixed.unit.current, false).ok() == Some(previous.unit.current)
            {
                // The Node never committed Activate. Its closed slot still
                // names the original Idle build, not the admission epoch.
                expected.unit.current = fixed.unit.current;
            } else if node_down_epoch(fixed.unit.previous, false).ok()
                == Some(previous.unit.current)
            {
                expected.unit.previous = fixed.unit.previous;
            }
        }
        expected.replica = dropped_replica(&previous.replica);
        expected.replica.node = successor.clone();
        &expected == fixed
    }

    pub(crate) fn new(
        failure: &NodeFailure,
        prior: Option<&Self>,
        launch: &Launch,
        slot: Option<(&AddInstance, bool)>,
    ) -> Result<Self> {
        let profile = launch.restart_session()?.profile;
        let successor = &launch.node;
        if failure.receipt.node.id != successor.id
            || failure.receipt.node.instance >= successor.instance
            || failure.replacement.is_some()
        {
            return Err("stale RA restart predecessor".into());
        }
        // A second restart before a rebuild has no new creation in the FM
        // ledger. The last admitted tombstone still owns that deleted slot.
        let retained = prior.filter(|inventory| {
            inventory.interrupted || (inventory.peers_bound && failure.body.is_none())
        });
        // A failed Idle is absent from membership, not deleted from SQLite.
        let lost_idle = failure
            .body
            .as_ref()
            .is_some_and(|body| body.replica.current_role == NativeReplicaRole::Idle);
        let expected_deleted = retained
            .map_or(failure.desired == Desired::Absent && !lost_idle, |prior| {
                prior.deleted
            });
        let previous = failure
            .body
            .as_ref()
            .or_else(|| prior?.tombstone.as_deref());
        let tombstone = match (previous, slot) {
            (None, None) if failure.desired == Desired::Absent => None,
            (Some(previous), Some((fixed, deleted))) => {
                profile
                    .validate_slot(previous)
                    .map_err(crate::profile::err)?;
                if previous.replica.node != failure.receipt.node
                    || !Self::matches_drop(previous, fixed, successor)
                    || deleted != expected_deleted
                {
                    return Err("recovered FT does not match the fenced volatile lifetime".into());
                }
                Some(Box::new(fixed.clone()))
            }
            _ => return Err("recovered FT presence differs from the fenced placement".into()),
        };
        Ok(Self {
            tombstone,
            app_launch: AppLaunch::NotPrepared,
            host: None,
            survivors: None,
            peers_bound: false,
            pending_peer: None,
            origin: retained
                .map_or(&failure.receipt.node, |prior| &prior.origin)
                .clone(),
            catalog_node: retained
                .map_or(&failure.receipt.node, |prior| &prior.catalog_node)
                .clone(),
            predecessor: retained
                .map_or(&failure.receipt.node, |prior| &prior.predecessor)
                .clone(),
            deleted: expected_deleted,
            pending_delete: retained.is_some_and(|prior| prior.pending_delete),
            interrupted: false,
        })
    }

    pub(crate) fn interrupt(&mut self, child: &NodeInstance, phase: &Bootstrap, deleted: bool) {
        if *phase != Bootstrap::NodeUp {
            self.catalog_node = child.clone();
        }
        // Before ReplicaUp commits the catalog still owns the older Node.
        // After it commits a retry must instead retire this child's description.
        if matches!(
            phase,
            Bootstrap::RestartRemoval | Bootstrap::Metadata | Bootstrap::Admitted
        ) && self.dropped().is_some()
        {
            self.predecessor = child.clone();
            self.pending_delete =
                self.survivors.is_some() && *phase == Bootstrap::RestartRemoval && deleted;
        }
        self.deleted = deleted;
        self.pending_peer = None;
        self.interrupted = true;
    }

    pub(crate) fn interrupted(&self) -> bool {
        self.interrupted
    }

    pub(crate) fn locally_deleted(&self) -> bool {
        self.deleted
    }

    fn dropped(&self) -> Option<&AddInstance> {
        self.tombstone.as_deref().filter(|_| !self.deleted)
    }

    pub(crate) fn bind_survivors(&mut self, launch: &Launch, current: Configuration) -> Result<()> {
        let slot = self
            .tombstone
            .as_deref()
            .ok_or("missing configured replica drop")?;
        let mut expected = slot.unit.clone();
        expected.previous = Epoch::default();
        expected.current = launch.survivor_epoch.ok_or("missing survivor epoch")?;
        if current.unit != expected
            || current.service != slot.service
            || current.replicas.0.len() != 2
            || launch.peers.len() != 2
            || launch
                .peers
                .iter()
                .zip([NativeReplicaRole::Primary, NativeReplicaRole::Secondary])
                .any(|(peer, role)| {
                    !current.replicas.0.iter().any(|r| {
                        r.node == peer.node
                            && r.id == peer.replica
                            && r.instance == peer.incarnation
                            && r.current_role == role
                            && r.up
                            && r.state == NativeReplicaState::Ready
                    })
                })
        {
            return Err("restart requires the original surviving Primary and Secondary".into());
        }
        self.survivors = Some(Box::new(current));
        Ok(())
    }

    pub(crate) fn validate_predecessor(&self, catalog: &crate::model::Catalog) -> Result<()> {
        if self.deleted && self.survivors.is_some() {
            return self.check_configured_drop(catalog);
        }
        let Some(info) = self.dropped() else {
            return Ok(());
        };
        let reported = &info.replica;
        if let Some(survivors) = &self.survivors {
            if catalog.configuration(&info.unit.id).as_ref() != Some(survivors)
                || catalog
                    .replica(&info.unit.id, &self.predecessor)
                    .is_none_or(|old| {
                        !old.flags.to_be_dropped_by_fm
                            || old.description.up
                            || old.description.state != NativeReplicaState::Dropped
                            || old.description.current_role != NativeReplicaRole::None
                    })
            {
                return Err("configured survivor membership changed before inventory".into());
            }
        } else if info.service.stateful {
            let unit = catalog
                .units
                .get(&crate::model::partition_key(&info.unit.id))
                .ok_or("missing fenced singleton partition")?;
            if unit.description != info.unit
                || unit.service_name != info.service.name
                || !unit.flags.stateful
                || unit.flags.persisted
                || catalog
                    .services
                    .get(&unit.service_name)
                    .is_none_or(|service| service.description != info.service)
            {
                return Err("restart cannot replace a different singleton configuration".into());
            }
        }
        let previous = catalog
            .replica(&info.unit.id, &self.predecessor)
            .ok_or("missing fenced volatile replica")?;
        if previous.description.id != reported.id
            || previous.description.instance != reported.instance
        {
            return Err("restart inventory cannot retire a different replica".into());
        }
        Ok(())
    }

    pub(crate) fn finish_peer_binding(&mut self, catalog: &crate::model::Catalog) -> Result<()> {
        self.check_pending_binding(catalog)?;
        if self.pending_peer.is_some() {
            return Err("unfinished survivor peer update".into());
        }
        // A later NodeDown can retire this Node before any Idle was created.
        // Empty uploads advance NodeUp, but not the last reported drop.
        let slot = self.tombstone.as_ref().ok_or("missing configured drop")?;
        self.catalog_node = slot.replica.node.clone();
        if !self.deleted {
            self.predecessor = self.catalog_node.clone();
            self.deleted = true;
        }
        self.peers_bound = true;
        Ok(())
    }

    fn check_configured_drop(&self, catalog: &crate::model::Catalog) -> Result<()> {
        let slot = self
            .tombstone
            .as_deref()
            .ok_or("missing recovered replica drop")?;
        // A deleted tombstone is omitted from later uploads. The catalog
        // still names the last child whose drop was actually processed.
        let mut expected = slot.replica.clone();
        if self.deleted {
            expected.node = self.predecessor.clone();
        }
        if self.survivors.is_none()
            || catalog.configuration(&slot.unit.id).as_ref() != self.survivors.as_deref()
            || catalog
                .replica(&slot.unit.id, &expected.node)
                .is_none_or(|record| {
                    record.description != expected
                        || !record.flags.to_be_dropped_by_fm
                        || record.flags.deleted == self.pending_delete
                        || record.flags.endpoint_available
                })
        {
            return Err("missing exact configured drop or surviving membership".into());
        }
        Ok(())
    }

    pub(crate) fn check_pending_binding(&self, catalog: &crate::model::Catalog) -> Result<()> {
        if self.peers_bound || self.interrupted || self.pending_delete {
            return Err("Secondary peer binding is not pending".into());
        }
        self.check_configured_drop(catalog)
    }

    fn check_rebuild(&self, catalog: &crate::model::Catalog) -> Result<()> {
        self.check_configured_drop(catalog)?;
        if !self.peers_bound || self.pending_delete {
            return Err(
                "rebuild requires the reconciled membership and rebound peer routes".into(),
            );
        }
        Ok(())
    }

    // ReplicaUpdateTask::ProcessDroppedReplica: retire the old replica and
    // advance its Node instance in the same FM update as the upload barrier.
    pub(crate) fn reconcile(&mut self, catalog: &mut crate::model::Catalog) -> Result<()> {
        self.validate_predecessor(catalog)?;
        // StateUpdateTask::CheckFailoverUnit: only a newer Node's completed
        // upload proves an omitted, locally deleted replica is gone.
        if self.pending_delete {
            let slot = self.tombstone.as_ref().ok_or("missing deleted slot")?;
            let successor = &slot.replica.node;
            if !self.deleted
                || self.predecessor.id != successor.id
                || self.predecessor.instance >= successor.instance
                || catalog
                    .nodes
                    .get(&crate::model::node_key(successor))
                    .is_none_or(|node| {
                        node.instance != *successor
                            || !node.is_up
                            || node.state_removed
                            || node.replica_uploaded
                    })
            {
                return Err("missing newer NodeUp for omitted replica".into());
            }
            catalog.edit_replica(&slot.unit.id, &self.predecessor, |replica| {
                replica.flags.deleted = true;
            })?;
            self.pending_delete = false;
            return Ok(());
        }
        let Some(info) = self.dropped() else {
            return Ok(());
        };
        catalog.edit_replica(&info.unit.id, &self.predecessor, |replica| {
            replica.description = info.replica.clone();
            replica.flags.endpoint_available = false;
        })?;
        Ok(())
    }

    pub(crate) fn reply(&self, body: &ReplicaUp) -> Result<ReplicaUp> {
        let matches = match (self.dropped(), body.dropped.0.as_slice()) {
            (None, []) => true,
            (Some(expected), [info]) => {
                info.unit == expected.unit
                    && info.service == expected.service
                    && !info.local_deleted
                    && !info.report_from_primary
                    && info.intermediate == Epoch::default()
                    && matches!(info.replicas.0.as_slice(), [local]
                        if local.description == expected.replica && local.intermediate_role == NativeReplicaRole::None)
            }
            _ => false,
        };
        if !body.last || body.from_fmm || !body.replicas.0.is_empty() || !matches {
            return Err("unexpected volatile restart inventory".into());
        }
        // ProcessDroppedReplica appends to processed_, not the force-drop list.
        Ok(ReplicaUp {
            replicas: body.dropped.clone(),
            last: true,
            ..Default::default()
        })
    }

    pub(crate) fn removed(&self, body: &RemoveInstanceReply) -> bool {
        self.dropped().is_some_and(|info| {
            body.error == 0 && body.unit == info.unit && body.replica == info.replica
        })
    }
}

#[derive(Clone)]
pub(crate) struct NodeFailure {
    pub index: usize,
    pub receipt: NodeDownReceipt,
    pub body: Option<AddInstance>,
    pub desired: Desired,
    pub replacement: Option<Launch>,
    pub recovery_error: Option<String>,
}

// OpenSF FailoverUnit::UpdateEpochForConfigurationChange preserves data loss.
fn node_down_epoch(mut epoch: Epoch, primary_changed: bool) -> Result<Epoch> {
    epoch.configuration = epoch
        .configuration
        .checked_add(if primary_changed { 0x1_0000_0001 } else { 1 })
        .ok_or("NodeDown configuration epoch exhausted")?;
    Ok(epoch)
}

impl Ledger {
    pub(crate) fn begin_cold_data_loss_recovery(
        &mut self,
        partition: &str,
        losses: &[crate::ReplicaRef],
    ) -> Result<DoReconfiguration> {
        self.validate_partition(partition)?;
        if self.generation_pending()
            || self.repair.as_ref().is_some_and(|repair| {
                repair
                    .configuration
                    .as_ref()
                    .is_none_or(|configuration| configuration.reply.is_none())
            })
            || self.swap.as_ref().is_some_and(|swap| swap.reply.is_none())
        {
            return Err("cold recovery requires stable completed membership and no pending recovery or inventory work".into());
        }
        let active = self
            .latest_completed_configuration()
            .cloned()
            .ok_or("cold recovery requires completed membership")?;
        let previous = self.current_membership()?;
        if !fube_ra::entity::valid_stateful_sizes(&previous.service)
            || previous.unit.target < 2
            || previous.unit.target != previous.service.target
            || previous.unit.minimum != previous.service.minimum
            || previous.service.persisted
            || previous.replicas.0.len() < 2
            || previous.replicas.0.len() > previous.unit.target as usize
            || losses.len() + 1 != previous.replicas.0.len()
            || losses
                .iter()
                .enumerate()
                .any(|(index, loss)| losses[..index].iter().any(|old| old.node == loss.node))
            || previous.replicas.0.iter().any(|replica| {
                !replica.up
                    || replica.state != NativeReplicaState::Ready
                    || !replica.current_role.is_active()
            })
        {
            return Err(
                "cold data-loss recovery requires a volatile configured membership and every failed member except one survivor".into(),
            );
        }
        let mut failed = Vec::new();
        for loss in losses {
            let index = self.predecessor_index(partition, loss)?;
            let placement = &self.placements[index];
            let receipt = placement
                .node_down
                .as_ref()
                .ok_or("cold data-loss recovery requires physically fenced NodeDown")?;
            if !receipt.node_group_drained
                || !receipt.app_group_drained
                || !previous.replicas.0.iter().any(|replica| {
                    replica.node == receipt.node
                        && replica.id == loss.replica
                        && replica.instance == loss.incarnation
                })
            {
                return Err("cold recovery loss does not own the current fenced member".into());
            }
            failed.push(receipt.node.clone());
        }
        if !previous.replicas.0.iter().any(|replica| {
            failed.contains(&replica.node) && replica.current_role == NativeReplicaRole::Primary
        }) {
            return Err("cold recovery requires loss of the current Primary".into());
        }
        let survivor = previous
            .replicas
            .0
            .iter()
            .find(|replica| !failed.contains(&replica.node))
            .ok_or("cold recovery requires one surviving member")?;
        let placement = self
            .placements
            .iter()
            .find(|placement| placement.launch.node == survivor.node)
            .ok_or("unknown cold recovery survivor")?;
        if survivor.current_role != NativeReplicaRole::Secondary
            || !placement.link_alive
            || placement.loss_reported
            || placement.observed != Observed::Running
            || placement.bootstrap != Bootstrap::Admitted
        {
            return Err("cold recovery requires a live admitted Secondary survivor".into());
        }
        let mut body = active.body.clone();
        body.configuration.service = previous.service.clone();
        body.configuration.unit = previous.unit.clone();
        body.configuration.unit.previous = previous.unit.current;
        body.configuration.unit.current.data_loss = previous
            .unit
            .current
            .data_loss
            .checked_add(1)
            .ok_or("data-loss epoch exhausted")?;
        body.configuration.unit.current.configuration = previous
            .unit
            .current
            .configuration
            .checked_add(0x1_0000_0001)
            .ok_or("cold recovery configuration epoch exhausted")?;
        body.configuration.replicas = previous.replicas.clone();
        for replica in &mut body.configuration.replicas.0 {
            replica.previous_role = replica.current_role;
            replica.first_lsn = -1;
            replica.last_lsn = -1;
            if failed.contains(&replica.node) {
                replica.current_role = NativeReplicaRole::None;
                replica.up = false;
                replica.state = NativeReplicaState::Dropped;
            } else {
                replica.current_role = NativeReplicaRole::Primary;
            }
        }
        body.phase0_duration = i64::MAX;
        self.install_primary_failover(body.clone(), Instant::now())?;
        self.node_reconfiguration = Some(body.configuration.unit.current);
        Ok(body)
    }

    pub(super) fn latest_completed_configuration(&self) -> Option<&ActiveConfiguration> {
        self.repair
            .iter()
            .filter_map(|repair| repair.configuration.as_ref())
            .chain(self.swap.iter())
            .chain(self.configuration.iter())
            .filter(|configuration| configuration.reply.as_ref().is_some_and(|r| r.error == 0))
            .max_by_key(|configuration| {
                let epoch = configuration.reply.as_ref().unwrap().unit.current;
                (epoch.data_loss, epoch.configuration)
            })
    }

    pub(crate) fn record_node_down(
        &mut self,
        index: usize,
        receipt: NodeDownReceipt,
    ) -> Result<Option<DoReconfiguration>> {
        if let Some(old) = self
            .node_failures
            .iter()
            .find(|f| f.receipt.node == receipt.node)
        {
            return if old.receipt == receipt && old.index == index {
                Ok(None)
            } else {
                Err("NodeDown receipt changed for an already fenced incarnation".into())
            };
        }
        if self.node_failures.len() == 64 {
            return Err("64 fenced Node incarnations retained; capacity exhausted".into());
        }
        let affects_membership = self
            .latest_completed_configuration()
            .map(|_| {
                self.current_membership().map(|configuration| {
                    configuration
                        .replicas
                        .0
                        .iter()
                        .any(|replica| replica.node == receipt.node)
                })
            })
            .transpose()?;
        let placement = self
            .placements
            .get_mut(index)
            .ok_or("unknown NodeDown placement")?;
        // An interrupted Hosting release can have a witnessed app before
        // its profile is admitted. It still needs independent exit evidence.
        if let Some(inventory) = placement.restart_inventory.as_ref().filter(|inventory| {
            placement.profile.is_none() && matches!(inventory.app_launch, AppLaunch::Issued)
        }) {
            let owner = &inventory
                .host
                .as_ref()
                .ok_or("missing live-observed app owner")?
                .metadata;
            let profile = owner
                .profile
                .as_ref()
                .ok_or("missing recovered app profile")?;
            receipt.validate(&placement.launch, owner.pid, Some(profile))?;
        } else {
            receipt.validate_placement(&placement.launch, placement.profile.as_ref())?;
        }
        let failure = NodeFailure {
            index,
            body: placement
                .created
                .then(|| placement.observed_body())
                .transpose()?,
            desired: if placement.launch.profile.stateful() && affects_membership == Some(false) {
                Desired::Absent
            } else {
                placement.desired
            },
            receipt: receipt.clone(),
            replacement: None,
            recovery_error: None,
        };
        if let Some(node) = self
            .catalog
            .nodes
            .get_mut(&crate::model::node_key(&receipt.node))
        {
            node.is_up = false;
            node.last_updated = std::time::SystemTime::now();
        }
        placement.node_down = Some(receipt);
        placement.link_alive = false;
        placement.loss_reported = true;
        placement.endpoint = None;
        placement.observed = Observed::Down;
        placement.pending = None;
        placement.error = None;
        let control = placement.node_control.take().map(|(op, _, _)| op);
        placement.node_control_retry_at = None;
        let operations = [
            placement.create_op.clone(),
            placement.delete_op.clone(),
            control,
        ];
        // A lost volatile Idle never voted. Retire it from the Primary's
        // replicator, not by starting a membership reconfiguration.
        if let Some(body) = failure.body.as_ref().filter(|body| {
            (placement.restart_inventory.is_some()
                || (!body.service.persisted && (body.unit.target, body.unit.minimum) == (3, 2)))
                && affects_membership == Some(false)
                && body.replica.current_role == NativeReplicaRole::Idle
                && self.repair.as_ref().is_some_and(|repair| {
                    repair.matches_unadmitted_idle(body) && repair.has_current_idle(&self.catalog)
                })
        }) {
            self.catalog
                .edit_replica(&body.unit.id, &body.replica.node, |record| {
                    if placement.restart_inventory.is_some() {
                        record.description = dropped_replica(&body.replica);
                        record.flags.to_be_dropped_by_fm = true;
                    } else {
                        // SF OnReplicaDown preserves the lifetime and package
                        // version, but clears the volatile non-member's role.
                        record.description.up = false;
                        record.description.state = NativeReplicaState::Dropped;
                        record.description.current_role = NativeReplicaRole::None;
                    }
                    record.flags.pending_remove = true;
                })?;
        }
        // After admission starts the destination belongs to the proposed CC,
        // not the Idle cancellation path. Keep its role until the Primary
        // confirms the configuration, but never count it as up again.
        if let Some(body) = failure.body.as_ref().filter(|body| {
            placement.restart_inventory.is_some()
                && affects_membership == Some(true)
                && self.repair.as_ref().is_some_and(|repair| {
                    !repair.unknown
                        && repair.pending_admission(body).is_some_and(|request| {
                            self.catalog
                                .replica(&body.unit.id, &body.replica.node)
                                .is_some_and(|record| {
                                    request.replicas.0.contains(&record.description)
                                })
                        })
                })
        }) {
            self.catalog
                .edit_replica(&body.unit.id, &body.replica.node, |record| {
                    record.description.up = false;
                    record.description.state = NativeReplicaState::Dropped;
                    record.flags.pending_remove = true;
                })?;
        }
        self.node_failures.push(failure);
        for operation in operations.into_iter().flatten() {
            self.complete(
                &operation,
                crate::OperationOutcome::new(&operation, crate::OperationState::Unknown)
                    .with_error("owned Node incarnation is confirmed down"),
            );
        }
        if !self.placements[index].launch.profile.stateful()
            || !self.placements[index].created
            || affects_membership == Some(false)
        {
            return Ok(None);
        }
        if let Some(configuration) = &mut self.configuration {
            configuration.unknown = true;
        }
        if let Some(swap) = &mut self.swap {
            swap.unknown = true;
        }
        if let Some(repair) = &mut self.repair {
            repair.unknown = true;
        }
        Ok(None)
    }

    // The failed build operation stays unknown. Only the original admission
    // can still complete, with the exact two surviving sessions.
    pub(super) fn fenced_admission_loss(&self) -> Option<usize> {
        let repair = self.repair.as_ref()?;
        let index = self.repair_destination_index()?;
        let target = &self.placements[index];
        let inventory = target.restart_inventory.as_ref()?;
        let survivors = inventory.survivors.as_deref()?;
        let receipt = target.node_down.as_ref()?;
        let failure = self
            .node_failures
            .iter()
            .rposition(|f| f.index == index && &f.receipt == receipt && f.replacement.is_none())?;
        let idle = self.node_failures[failure].body.as_ref()?;
        let request = repair.pending_admission(idle)?;
        let current = self.current_membership().ok()?;
        let record = self.catalog.replica(&idle.unit.id, &receipt.node)?;
        let mut dropped = request
            .replicas
            .0
            .iter()
            .find(|r| r.node == receipt.node)?
            .clone();
        dropped.up = false;
        dropped.state = NativeReplicaState::Dropped;
        if !target.launch.profile.configured_inventory()
            || !inventory.peers_bound
            || inventory.catalog_node != receipt.node
            || receipt.node != idle.replica.node
            || target.link_alive
            || target.observed != Observed::Down
            || repair.profile.as_ref()? != target.profile.as_ref()?
            || self.generation_pending()
            || survivors.unit != idle.unit
            || survivors.service != idle.service
            || !self.healthy_transfer_members(&survivors.replicas.0)
            || current.unit != request.unit
            || current.service != request.service
            || current.replicas.0.len() != 3
            || !record.flags.pending_remove
            || record.flags.deleted
            || record.description != dropped
            || survivors.replicas.0.iter().any(|member| {
                let mut expected = member.clone();
                expected.previous_role = member.current_role;
                !request.replicas.0.contains(&expected)
                    || !current.replicas.0.contains(&expected)
                    || !self.placements.iter().any(|p| {
                        p.launch.node == member.node
                            && p.replica == member.id
                            && p.incarnation == member.instance
                            && p.observed_unit.as_ref() == Some(&survivors.unit)
                            && p.observed_replica.as_ref() == Some(member)
                    })
            })
        {
            return None;
        }
        Some(failure)
    }

    pub(crate) fn restart_idle_in_state(&self, state: NativeReplicaState) -> Option<usize> {
        let repair = self.repair.as_ref()?;
        if repair.unknown
            || repair.build.cancelled
            || repair.configuration.is_some()
            || repair.idle_description()?.state != state
            || !repair.has_current_idle(&self.catalog)
        {
            return None;
        }
        self.restart_repair_destination()
    }

    pub(crate) fn restart_build_to_observe(&self) -> Option<usize> {
        self.restart_admission_to_observe()
            .or_else(|| self.restart_idle_in_state(NativeReplicaState::InBuild))
    }

    pub(crate) fn restart_admission_to_observe(&self) -> Option<usize> {
        let repair = self.repair.as_ref()?;
        let admission = repair.configuration.as_ref()?;
        // After commit the catalog proposes a Secondary, but the Ready Idle
        // has not completed admission and still depends on both survivors.
        if repair.unknown || admission.unknown || admission.reply.is_some() {
            return None;
        }
        self.restart_repair_destination()
    }

    pub(crate) fn restart_admission_target(&self, body: &DoReconfiguration) -> Option<usize> {
        let admission = self.repair.as_ref()?.configuration.as_ref()?;
        if admission.reply.is_some() || &admission.body != body {
            return None;
        }
        self.restart_repair_destination()
    }

    fn restart_repair_destination(&self) -> Option<usize> {
        let index = self.repair_destination_index()?;
        let target = &self.placements[index];
        (target.launch.profile.configured_inventory()
            && target.restart_inventory.is_some()
            && target.node_down.is_none())
        .then_some(index)
    }

    pub(crate) fn fence_restart_build(&mut self) {
        // App loss can precede the Node's drop report. Fence only the build.
        let repair = self.repair.as_mut().expect("restart build");
        repair.unknown = true;
        if let Some(admission) = &mut repair.configuration {
            admission.unknown = true;
        }
        self.refresh_scenario_operations();
    }

    pub(super) fn fenced_restart_idle(&self) -> Result<usize> {
        let repair = self.repair.as_ref().ok_or("no restart build")?;
        let index = self
            .repair_destination_index()
            .ok_or("missing restart destination")?;
        let target = &self.placements[index];
        let inventory = target
            .restart_inventory
            .as_ref()
            .ok_or("not a SQLite rejoin")?;
        let build = &repair.build.body;
        let current = self.current_membership()?;
        if !target.launch.profile.configured_inventory()
            || !inventory.peers_bound
            || inventory.catalog_node != build.replica.node
            || inventory.survivors.as_deref() != Some(&current)
            || current.unit != build.unit
            || current.service != build.service
            || !self.healthy_transfer_members(&current.replicas.0)
            || self.generation_pending()
            || repair.unknown
            || repair.base.is_none()
            || repair.profile != target.profile
            || build.replica.current_role != NativeReplicaRole::Idle
            || build.replica.state != NativeReplicaState::InBuild
            || target.link_alive
            || target.observed != Observed::Down
            || !self.node_failures.iter().any(|failure| {
                failure.index == index
                    && Some(&failure.receipt) == target.node_down.as_ref()
                    && failure.receipt.node == build.replica.node
                    && failure
                        .body
                        .as_ref()
                        .is_some_and(|body| repair.matches_unadmitted_idle(body))
                    && failure.replacement.is_none()
            })
            || self
                .catalog
                .replica(&build.unit.id, &build.replica.node)
                .is_none_or(|r| {
                    r.description != dropped_replica(&build.replica)
                        || !r.flags.pending_remove
                        || !r.flags.to_be_dropped_by_fm
                        || r.flags.deleted
                })
        {
            return Err("restart cancellation requires the exact fenced unadmitted Idle".into());
        }
        Ok(index)
    }

    pub(crate) fn reconfigure_node_down(
        &mut self,
        index: usize,
    ) -> Result<Option<DoReconfiguration>> {
        let failure = self
            .node_failures
            .iter()
            .rposition(|failure| failure.index == index)
            .ok_or("reconfiguration requires confirmed NodeDown")?;
        let lost = &self.node_failures[failure].receipt.node;
        if self.swap.as_ref().is_some_and(|configuration| {
            self.node_reconfiguration == Some(configuration.body.configuration.unit.current)
                && configuration
                    .body
                    .configuration
                    .replicas
                    .0
                    .iter()
                    .any(|r| r.node == *lost && !r.up)
        }) {
            return Ok(None);
        }
        match self.node_down_configuration(&self.node_failures[failure]) {
            Ok(body) => {
                self.install_primary_failover(body.clone(), Instant::now())?;
                self.node_reconfiguration = Some(body.configuration.unit.current);
                self.node_failures[failure].recovery_error = None;
                Ok(Some(body))
            }
            Err(error) => {
                eprintln!("NodeDown recorded; replica recovery blocked: {error}");
                self.node_failures[failure].recovery_error = Some(error.clone());
                Err(error)
            }
        }
    }

    fn node_down_configuration(&self, failure: &NodeFailure) -> Result<DoReconfiguration> {
        if !self.placements[failure.index].launch.profile.mesh_peers()
            || self.generation_pending()
            || self
                .repair
                .as_ref()
                .is_some_and(|r| r.configuration.as_ref().is_none_or(|c| c.reply.is_none()))
            || self.swap.as_ref().is_some_and(|c| c.reply.is_none())
        {
            return Err(
                "node failure requires stable replicated membership without another transition"
                    .into(),
            );
        }
        let active = self
            .latest_completed_configuration()
            .ok_or("missing completed membership")?;
        let previous = self.current_membership()?;
        let lost = &failure.receipt.node;
        let member = previous
            .replicas
            .0
            .iter()
            .find(|r| &r.node == lost)
            .ok_or("failed Node is not in the latest completed membership")?;
        // A rebuilt Secondary can be promoted without changing its lifetime.
        // Its earlier role and epoch cannot authorize a later failover.
        if failure.body.as_ref().is_none_or(|body| {
            body.unit != previous.unit
                || body.replica.node != member.node
                || body.replica.id != member.id
                || body.replica.instance != member.instance
                || body.replica.current_role != member.current_role
        }) {
            return Err("NodeDown replica does not match the latest completed membership".into());
        }
        let available = |r: &&Replica| {
            r.up && r.state == NativeReplicaState::Ready
                && self.placements.iter().any(|p| {
                    p.launch.node == r.node
                        && p.replica == r.id
                        && p.incarnation == r.instance
                        && p.observed_unit.as_ref() == Some(&previous.unit)
                        && p.link_alive
                        && !p.loss_reported
                        && p.observed == Observed::Running
                        && p.bootstrap == Bootstrap::Admitted
                })
        };
        let survivors: Vec<_> = previous.replicas.0.iter().filter(available).collect();
        if survivors.len() < previous.replicas.0.len() / 2 + 1 {
            return Err("insufficient surviving quorum/minimum for volatile Node recovery".into());
        }
        if survivors.len() + 1 != previous.replicas.0.len() {
            return Err(
                "Node recovery requires one confirmed failure and every other member live".into(),
            );
        }
        let primary = survivors
            .iter()
            .find(|r| r.current_role == NativeReplicaRole::Primary)
            .or_else(|| {
                survivors
                    .iter()
                    .find(|r| r.current_role == NativeReplicaRole::Secondary)
            })
            .ok_or("no surviving Primary candidate")?;
        let primary_changed = member.current_role == NativeReplicaRole::Primary;
        let mut body = active.body.clone();
        body.configuration.service = previous.service.clone();
        body.configuration.unit = previous.unit.clone();
        body.configuration.unit.previous = previous.unit.current;
        body.configuration.unit.current = node_down_epoch(previous.unit.current, primary_changed)?;
        body.configuration.replicas = previous.replicas.clone();
        for replica in &mut body.configuration.replicas.0 {
            replica.previous_role = replica.current_role;
            if &replica.node == lost {
                replica.current_role = if survivors.len() >= previous.unit.minimum as usize {
                    NativeReplicaRole::None
                } else {
                    NativeReplicaRole::Secondary
                };
                replica.up = false;
                replica.state = NativeReplicaState::Dropped;
            } else if replica.node == primary.node {
                replica.current_role = NativeReplicaRole::Primary;
            }
            replica.first_lsn = -1;
            replica.last_lsn = -1;
        }
        body.phase0_duration = i64::MAX;
        Ok(body)
    }

    // A same-Primary removal cannot replace a survivor or revive a reported
    // drop. Check the pending membership before either retry or completion.
    pub(super) fn removal_survivors_live(&self, request: &Configuration) -> bool {
        let Ok(current) = self.current_membership() else {
            return false;
        };
        current.unit == request.unit
            && current.service == request.service
            && request
                .replicas
                .0
                .iter()
                .filter(|r| r.up && r.current_role.is_active())
                .all(|r| {
                    current.replicas.0.contains(r)
                        && self.placements.iter().any(|p| {
                            p.launch.node == r.node
                                && p.replica == r.id
                                && p.incarnation == r.instance
                                && p.observed_unit.as_ref() == Some(&request.unit)
                                && p.observed_replica.as_ref() == Some(r)
                                && p.link_alive
                                && !p.loss_reported
                                && p.observed == Observed::Running
                                && p.bootstrap == Bootstrap::Admitted
                        })
                })
    }

    /// Match the exact member removal or the completed cancellation of a
    /// non-voting Idle at the unchanged survivor epoch.
    pub(crate) fn configured_restart_predecessor(&self, index: usize) -> Result<&AddInstance> {
        let placement = self
            .placements
            .get(index)
            .ok_or("unknown configured placement")?;
        let proof = placement
            .node_down
            .as_ref()
            .ok_or("missing configured NodeDown")?;
        let failure = self
            .node_failures
            .iter()
            .find(|f| f.index == index && &f.receipt == proof)
            .ok_or("missing fenced replica lineage")?;
        let retained = placement.restart_inventory.as_ref();
        if let Some(inventory) = retained {
            if placement.created || failure.body.is_some() || failure.desired != Desired::Absent {
                return Err("configured rejoin requires an absent replica".into());
            }
            if !inventory.interrupted()
                && (placement.bootstrap != Bootstrap::Admitted
                    || inventory.catalog_node != proof.node
                    || !inventory.deleted
                    || !inventory.peers_bound
                    || inventory.pending_peer.is_some()
                    || inventory.pending_delete)
            {
                return Err("previous configured rejoin did not complete".into());
            }
        }
        let origin = match retained {
            Some(inventory) => self
                .node_failures
                .iter()
                .find(|f| f.index == index && f.receipt.node == inventory.origin)
                .ok_or("missing original replica failure")?,
            None => failure,
        };
        let old = origin.body.as_ref().ok_or("no failed configured replica")?;
        let idle = old.replica.current_role == NativeReplicaRole::Idle;
        // An admission completed with the I/S already down is not evidence
        // that it ever acknowledged activation. Require its exact FM history.
        let dropped_admission = !old.replica.up
            && old.replica.current_role == NativeReplicaRole::Secondary
            && old.replica.state == NativeReplicaState::Dropped
            && self
                .repair_history
                .last()
                .is_some_and(|repair| repair.confirms_dropped_admission(old));
        let valid_loss = if idle {
            origin.desired == Desired::Absent
                && matches!(
                    old.replica.state,
                    NativeReplicaState::InBuild | NativeReplicaState::Ready
                )
        } else {
            origin.desired == Desired::Running
                && old.replica.current_role.is_active()
                && (old.replica.state == NativeReplicaState::Ready || dropped_admission)
        };
        if self.placements.len() != 3
            || !placement.launch.profile.configured_inventory()
            || self.repair.is_some()
            || self.restoration.is_some()
            || self.generation_pending()
            || failure.replacement.is_some()
            || failure.recovery_error.is_some()
            || !valid_loss
            || old.replica.node != origin.receipt.node
            || old.replica.previous_role != NativeReplicaRole::None
            || (!old.replica.up && !dropped_admission)
            || !old.service.stateful
            || old.service.persisted
            || old.service.group
            || (old.service.target, old.service.minimum) != (3, 2)
            || (old.unit.target, old.unit.minimum) != (3, 2)
            || old.unit.previous != Epoch::default()
        {
            return Err("SQLite inventory requires one fenced volatile 3/2 member".into());
        }
        let removal = self
            .swap
            .as_ref()
            .filter(|swap| {
                !swap.unknown
                    && self.node_reconfiguration == Some(swap.body.configuration.unit.current)
            })
            .ok_or("inventory requires explicit survivor reconfiguration")?;
        let reply = removal
            .reply
            .as_ref()
            .filter(|r| r.error == 0)
            .ok_or("inventory waits for survivor reconfiguration completion")?;
        let request = &removal.body.configuration;
        let promotion = primary_failover_configuration(request);
        let mut unit = old.unit.clone();
        let mut lost = if idle {
            // The previous member removal still owns the survivor epoch. Only
            // the exact completed Primary removal retires this later Idle.
            if !self.repair_history.last().is_some_and(|repair| {
                !repair.unknown
                    && repair.build.cancelled
                    && repair.matches_unadmitted_idle(old)
                    && repair.cancellation.as_ref().is_some_and(|c| c.body == *old)
                    && repair.replicator_removed()
                    && repair.base.as_ref().and_then(|base| base.reply.as_ref()) == Some(reply)
            }) {
                return Err("Idle inventory requires completed Primary removal".into());
            }
            dropped_replica(&old.replica)
        } else {
            unit.previous = old.unit.current;
            unit.current = node_down_epoch(old.unit.current, promotion)?;
            let mut lost = old.replica.clone();
            lost.previous_role = lost.current_role;
            lost.current_role = NativeReplicaRole::None;
            lost.up = false;
            lost.state = NativeReplicaState::Dropped;
            lost.first_lsn = -1;
            lost.last_lsn = -1;
            if request.unit != unit || !request.replicas.0.contains(&lost) {
                return Err("failed replica does not match the removal epoch or lifetime".into());
            }
            unit.previous = Epoch::default();
            lost.previous_role = NativeReplicaRole::None;
            lost
        };
        let current = self.current_membership()?;
        let retired_node = retained.map_or(&proof.node, |i| &i.predecessor);
        let retired = self
            .catalog
            .replica(&unit.id, retired_node)
            .ok_or("missing retired configured replica")?;
        if let Some(inventory) = retained {
            if inventory.deleted {
                inventory.check_configured_drop(&self.catalog)?;
            }
            if inventory.predecessor != inventory.origin {
                lost = dropped_replica(&lost);
                lost.node = inventory.predecessor.clone();
            }
        }
        if request.service != old.service
            || request.replicas.0.len() != 3
            || reply.unit != unit
            || current.unit != unit
            || current.service != old.service
            || retired.description != lost
            || !retired.flags.to_be_dropped_by_fm
            || retired.flags.pending_remove
            || current.replicas.0.len() != 2
            || reply.replicas.0.len() != 2
            || !self.healthy_transfer_members(&current.replicas.0)
            || current
                .replicas
                .0
                .iter()
                .filter(|r| r.current_role == NativeReplicaRole::Primary)
                .count()
                != 1
            || current.replicas.0.iter().any(|r| {
                let previous_role = if promotion {
                    NativeReplicaRole::Secondary
                } else {
                    r.current_role
                };
                !reply.replicas.0.contains(r)
                    || r.previous_role != NativeReplicaRole::None
                    || (promotion && (r.first_lsn, r.last_lsn) != (-1, -1))
                    || !self.placements.iter().any(|p| {
                        p.launch.node == r.node
                            && p.replica == r.id
                            && p.incarnation == r.instance
                            && p.observed_unit.as_ref() == Some(&unit)
                            && p.observed_replica.as_ref() == Some(r)
                            && p.endpoint.as_ref()
                                == (r.current_role == NativeReplicaRole::Primary)
                                    .then_some(&r.service_endpoint)
                    })
                    || !request.replicas.0.iter().any(|before| {
                        before.node == r.node
                            && before.id == r.id
                            && before.instance == r.instance
                            && before.previous_role == previous_role
                            && before.current_role == r.current_role
                            && before.up
                            && before.state == NativeReplicaState::Ready
                    })
            })
        {
            return Err("inventory requires the exact surviving Primary and Secondary".into());
        }
        Ok(old)
    }

    pub(crate) fn prepare_node_restart(&mut self, index: usize) -> Result<Launch> {
        self.prepare_restart_at(index, None)
    }

    pub(crate) fn prepare_restart_at(&self, index: usize, reserved: Option<u64>) -> Result<Launch> {
        let placement = self
            .placements
            .get(index)
            .ok_or("unknown restart placement")?;
        let proof = placement
            .node_down
            .as_ref()
            .ok_or("restart requires confirmed NodeDown")?;
        let failure = self
            .node_failures
            .iter()
            .find(|failure| failure.receipt == *proof)
            .ok_or("missing original Node fencing owner")?;
        if self.generation_pending()
            || self
                .configuration
                .as_ref()
                .is_some_and(|configuration| configuration.reply.is_none())
            || self
                .swap
                .as_ref()
                .is_some_and(|configuration| configuration.reply.is_none())
            || self.repair.as_ref().is_some_and(|repair| {
                repair
                    .configuration
                    .as_ref()
                    .is_none_or(|configuration| configuration.reply.is_none())
            })
        {
            return Err("Node restart waits for completed membership and inventory work".into());
        }
        if placement.launch.profile.mesh_peers()
            && failure.body.is_some()
            && (self.latest_completed_configuration().is_none()
                || self
                    .current_membership()?
                    .replicas
                    .0
                    .iter()
                    .any(|replica| replica.node == proof.node && replica.up))
        {
            return Err(
                "manual infrastructure restart waits for completed survivor failure metadata"
                    .into(),
            );
        }
        let next = self
            .placements
            .iter()
            .flat_map(|p| {
                std::iter::once((p.replica, p.incarnation)).chain(p.retired.iter().copied())
            })
            .fold(0, |n, (id, instance)| n.max(id).max(instance))
            .checked_add(1)
            .ok_or("restart replica identity exhausted")?;
        let mut launch = placement.launch.clone();
        // A survivor may itself have rejoined since this Node was launched.
        // Refresh its incarnation before ordering peers for the restart grant.
        for peer in &mut launch.peers {
            let current = self
                .placements
                .iter()
                .find(|p| p.launch.node.id == peer.node.id)
                .ok_or("missing configured peer")?;
            *peer = Peer {
                node: current.launch.node.clone(),
                session: current.launch.session.clone(),
                partition: current.launch.partition.clone(),
                replica: current.replica,
                incarnation: current.incarnation,
            };
        }
        launch.node.instance = match reserved {
            Some(instance) if instance > launch.node.instance => {
                if launch.profile.configured_inventory() {
                    let previous = self.configured_restart_predecessor(index)?;
                    launch.dropped_admission =
                        (!previous.replica.up).then_some(previous.unit.current);
                    let current = self.current_membership()?;
                    let primary = current
                        .replicas
                        .0
                        .iter()
                        .find(|r| r.current_role == NativeReplicaRole::Primary)
                        .ok_or("missing surviving Primary")?;
                    // The grant and the child use Primary, Secondary order,
                    // independent of the original placement numbers.
                    launch.peers.sort_by_key(|peer| peer.node != primary.node);
                    launch.survivor_epoch = Some(current.unit.current);
                } else {
                    launch.profile.restart_profile()?;
                }
                instance
            }
            Some(_) => return Err("invalid volatile restart reservation".into()),
            None => launch
                .node
                .instance
                .checked_add(1)
                .ok_or("Node incarnation exhausted")?,
        };
        launch.session = uuid::Uuid::new_v4().to_string();
        launch.capability = uuid::Uuid::new_v4().to_string();
        launch.directory = launch
            .directory
            .parent()
            .ok_or("missing deployment directory")?
            .join(format!(
                "node{}-instance-{}",
                launch.placement, launch.node.instance
            ));
        launch.replica = next;
        launch.incarnation = next;
        launch.validate()?;
        Ok(launch)
    }

    pub(crate) fn install_node_restart(&mut self, index: usize, launch: Launch) -> Result<()> {
        let previous = self.placements[index].launch.node.clone();
        let failure = self
            .node_failures
            .iter_mut()
            .find(|f| f.receipt.node == previous)
            .ok_or("missing NodeDown owner")?;
        failure.replacement = Some(launch.clone());
        let mut placement = Placement::new(launch);
        placement.link_alive = false;
        placement.retired = self.placements[index].retired.clone();
        placement.retired.push((
            self.placements[index].replica,
            self.placements[index].incarnation,
        ));
        self.placements[index] = placement;
        Ok(())
    }

    pub(crate) fn restart_desired(&self, index: usize) -> Result<Desired> {
        let node = &self.placements[index].launch.node;
        self.node_failures
            .iter()
            .find(|f| f.replacement.as_ref().is_some_and(|l| &l.node == node))
            .map(|f| f.desired)
            .ok_or("Node is not an admitted restart")
            .map_err(str::to_owned)
    }

    pub(crate) fn begin_node_replica_rebuild(
        &mut self,
        index: usize,
        destination: usize,
    ) -> Result<bool> {
        let target = self
            .placements
            .get(destination)
            .ok_or("unknown rebuild destination")?;
        if self
            .repair
            .as_ref()
            .is_some_and(|r| r.build.body.replica.node == target.launch.node)
        {
            if target.node_down.is_some() {
                return Err("a fenced repair destination cannot own a new rebuild".into());
            }
            return Ok(false);
        }
        let failure = self
            .node_failures
            .iter()
            .rev()
            .find(|f| f.index == index)
            .ok_or("missing rejoined Node lineage")?;
        let origin = match &target.restart_inventory {
            Some(inventory) => self
                .node_failures
                .iter()
                .find(|f| f.index == index && f.receipt.node == inventory.origin)
                .ok_or("missing original rebuild predecessor")?,
            None => failure,
        };
        let predecessor = origin.body.clone().ok_or("restarted Node had no replica")?;
        let active = self
            .latest_completed_configuration()
            .cloned()
            .ok_or("missing completed failure reconfiguration")?;
        let previous = self.current_membership()?;
        if let Some(inventory) = &target.restart_inventory {
            inventory.check_rebuild(&self.catalog)?;
        }
        if self.generation_pending()
            || self
                .repair
                .as_ref()
                .is_some_and(|r| r.configuration.as_ref().is_none_or(|c| c.reply.is_none()))
            || target.bootstrap != Bootstrap::Admitted
            || !target.link_alive
            || !target.activated
            || !target.type_enabled
            || target.node_control.is_some()
            || target.pending.is_some()
            || target.service_update.is_some()
            || active.unknown
            || previous
                .replicas
                .0
                .iter()
                .any(|r| r.node.id == target.launch.node.id && r.up)
            || target.created
            || (destination == index
                && failure
                    .replacement
                    .as_ref()
                    .is_none_or(|l| l.node != target.launch.node))
            || previous
                .replicas
                .0
                .iter()
                .filter(|r| r.up && r.current_role.is_active())
                .any(|r| {
                    self.placements
                        .iter()
                        .find(|p| p.launch.node == r.node)
                        .is_none_or(|p| {
                            !p.link_alive || p.loss_reported || p.observed != Observed::Running
                        })
                })
            || previous
                .replicas
                .0
                .iter()
                .filter(|r| r.up && r.current_role.is_active())
                .count()
                < previous.replicas.0.len() / 2 + 1
        {
            return Err("rebuild requires admitted fresh inventory, completed failure reconfiguration and a live majority".into());
        }
        let mut build = target.observed_body()?;
        build.unit = previous.unit.clone();
        build.service = previous.service.clone();
        build.replica.previous_role = NativeReplicaRole::None;
        build.replica.current_role = NativeReplicaRole::Idle;
        build.replica.state = NativeReplicaState::InBuild;
        let repair = ReplicaRepair {
            predecessor,
            old_profile: origin
                .receipt
                .profile
                .clone()
                .ok_or("missing predecessor host identity")?,
            profile: target.profile.clone(),
            build: IdleBuild {
                body: build.clone(),
                reply: None,
                cancelled: false,
                unknown: false,
                started: Instant::now(),
                last: Instant::now(),
            },
            configuration: None,
            removal: None,
            cancellation: None,
            deletion: None,
            base: Some(active),
            host_requested: false,
            superseded_by: None,
            unknown: false,
        };
        self.catalog.propose_replica(&build)?;
        let placement = &mut self.placements[destination];
        placement.observed_unit = Some(build.unit);
        placement.observed_service = Some(build.service);
        placement.observed_replica = Some(build.replica);
        placement.created = true;
        placement.desired = Desired::Running;
        placement.observed = Observed::Pending;
        if let Some(old) = self.repair.replace(repair) {
            self.repair_history.push(old);
        }
        Ok(true)
    }
}
