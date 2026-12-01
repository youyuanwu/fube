use super::*;
use crate::{management::RestartHandoff, model};

impl Ledger {
    pub(crate) fn check_restart(&self) -> Result<()> {
        self.check_restart_state(true)
    }

    pub(crate) fn check_restart_candidate(&self) -> Result<()> {
        self.check_restart_state(false)
    }

    fn check_restart_state(&self, require_versions: bool) -> Result<()> {
        if self.reopening
            || self.generation_pending()
            || self.placements.iter().any(|placement| {
                placement.bootstrap != Bootstrap::Admitted
                    || !placement.link_alive
                    || placement.loss_reported
                    || placement.pending.is_some()
                    || placement.node_control.is_some()
                    || placement.service_update.is_some()
                    || !placement.type_enabled
                    || !placement.retired.is_empty()
                    || placement.node_down.is_some()
                    || !matches!(placement.observed, Observed::Running | Observed::Absent)
                    || (placement.created && placement.observed != Observed::Running)
            })
            || self.operations.iter().any(|operation| {
                matches!(
                    operation.outcome.state,
                    OperationState::Pending | OperationState::Unknown | OperationState::Lost
                )
            })
            || self.idles.iter().any(|idle| {
                idle.unknown
                    || idle.cancelled
                    || idle.reply.as_ref().is_none_or(|reply| reply.error != 0)
            })
            || self.repair.is_some()
            || !self.repair_history.is_empty()
            || self.idle_removal.is_some()
            || self.idle_deletion.is_some()
            || self.restoration.is_some()
            || !self.node_failures.is_empty()
        {
            return Err("planned FM restart requires quiescent, healthy admitted Nodes and no interrupted lifecycle or recovery work".into());
        }
        for configuration in self.configuration.iter().chain(&self.swap) {
            if configuration.unknown
                || configuration
                    .reply
                    .as_ref()
                    .is_none_or(|reply| reply.error != 0)
            {
                return Err("planned FM restart cannot interrupt a reconfiguration".into());
            }
        }
        self.check_loaded_catalog(require_versions)
    }

    fn check_loaded_catalog(&self, require_versions: bool) -> Result<()> {
        if self.catalog.nodes.len() != self.placements.len()
            || self.catalog.metadata.len() != 1
            || !self.catalog.metadata.contains_key("Generation")
        {
            return Err(
                "FM restart requires a complete identity-bound catalog and generation".into(),
            );
        }
        for placement in &self.placements {
            let node = self
                .catalog
                .nodes
                .get(&model::node_key(&placement.launch.node))
                .ok_or("FM catalog is missing a configured Node")?;
            if node.instance != placement.launch.node
                || !node.is_up
                || !node.replica_uploaded
                || node.state_removed
                || node.activation_intent.is_some()
            {
                return Err("FM restart cannot adopt a changed, down or unconfirmed Node".into());
            }
        }
        for service in self.catalog.services.values() {
            if service.to_be_deleted
                || service.deleted
                || service.update_needed
                || service.description.name != self.placements[0].launch.profile.service()
                || service.failover_unit_ids.iter().any(|id| {
                    self.catalog
                        .units
                        .get(&model::partition_key(id))
                        .is_none_or(|unit| unit.service_name != service.description.name)
                })
            {
                return Err("FM restart requires complete, stable service records".into());
            }
        }
        for unit in self.catalog.units.values() {
            let service = self
                .catalog
                .services
                .get(&unit.service_name)
                .ok_or("loaded FU has no service")?;
            if unit.flags.to_be_deleted
                || unit.flags.swapping_primary
                || unit.flags.orphaned
                || unit.flags.no_data
                || unit.description.previous != Epoch::default()
                || unit.flags.stateful != service.description.stateful
                || unit.flags.persisted != service.description.persisted
                || unit.description.target != service.description.target
                || unit.description.minimum != service.description.minimum
                || unit.replicas.is_empty()
                || (self.placements[0].launch.profile.peer_replicas()
                    && unit.replicas.len() != unit.description.target as usize)
                || (!self.placements[0].launch.profile.peer_replicas() && unit.replicas.len() != 1)
                || (unit.flags.stateful
                    && unit
                        .replicas
                        .iter()
                        .filter(|replica| {
                            replica.description.current_role == NativeReplicaRole::Primary
                        })
                        .count()
                        != 1)
                || !service.failover_unit_ids.contains(&unit.description.id)
                || !self.placements.iter().any(|placement| {
                    placement.launch.partition == model::partition_key(&unit.description.id)
                })
                || unit.replicas.iter().any(|replica| {
                    let description = &replica.description;
                    !description.up
                        || description.state != NativeReplicaState::Ready
                        || description.previous_role != NativeReplicaRole::None
                        || (unit.flags.stateful && !description.current_role.is_active())
                        || (!unit.flags.stateful
                            && description.current_role != NativeReplicaRole::None)
                        || replica.flags.deleted
                        || replica.flags.pending_remove
                        || replica.flags.to_be_dropped_by_fm
                        || replica.flags.to_be_promoted
                        || replica.service_update_version > service.description.update_version
                        || (require_versions
                            && replica.service_update_version != service.description.update_version)
                        || !self.placements.iter().any(|placement| {
                            placement.launch.node == description.node
                                && placement.launch.partition
                                    == model::partition_key(&unit.description.id)
                        })
                })
            {
                return Err("FM restart requires stable current replica lifetimes without retained retired members".into());
            }
        }
        Ok(())
    }

    pub(crate) fn restart_handoff(
        &self,
        metadata: Vec<crate::profile::Metadata>,
    ) -> Result<RestartHandoff> {
        self.check_restart()?;
        let configuration_reply = self
            .latest_completed_configuration()
            .and_then(|configuration| configuration.reply.as_ref())
            .map(fubst::serde::to_vec)
            .transpose()
            .map_err(crate::profile::err)?;
        Ok(RestartHandoff {
            metadata,
            operations: self.operations.clone(),
            configuration_reply,
        })
    }

    pub(crate) fn restore_catalog(&mut self, handoff: &RestartHandoff) -> Result<()> {
        self.check_loaded_catalog(true)?;
        if handoff.metadata.len() != self.placements.len()
            || handoff.operations.len() > 64
            || handoff
                .operations
                .iter()
                .enumerate()
                .any(|(index, operation)| {
                    operation.command.op != operation.outcome.op
                        || Command::from(operation.command.clone()).validate().is_err()
                        || handoff.operations[..index]
                            .iter()
                            .any(|old| old.command.op == operation.command.op)
                        || matches!(
                            operation.outcome.state,
                            OperationState::Pending
                                | OperationState::Unknown
                                | OperationState::Lost
                        )
                })
        {
            return Err("invalid terminal command history in planned FM handoff".into());
        }
        for (placement, metadata) in self.placements.iter_mut().zip(&handoff.metadata) {
            let profile = metadata
                .profile
                .clone()
                .ok_or("FM handoff lacks actual host profile")?;
            profile.validate(&placement.launch)?;
            let node = &self.catalog.nodes[&model::node_key(&placement.launch.node)];
            placement.profile = Some(profile);
            placement.bootstrap = Bootstrap::Admitted;
            placement.node_description = Some(node.description.clone());
            placement.activated = node.activated;
            placement.activation_sequence = node.activation_sequence;
            placement.link_alive = false;
            placement.observed = Observed::Unknown;
            let unit = self.catalog.units.get(&placement.launch.partition);
            if let Some((unit, replica)) = unit.and_then(|unit| {
                unit.replicas
                    .iter()
                    .find(|replica| replica.description.node == placement.launch.node)
                    .map(|replica| (unit, replica))
            }) {
                placement.created = true;
                placement.desired = Desired::Running;
                placement.replica = replica.description.id;
                placement.incarnation = replica.description.instance;
                placement.observed_unit = Some(unit.description.clone());
                placement.observed_replica = Some(replica.description.clone());
                let mut service = self.catalog.services[&unit.service_name]
                    .description
                    .clone();
                // Native RA retains its local replica's package incarnation when
                // applying a service-description update.
                service.version = replica.description.version.clone();
                placement.observed_service = Some(service);
            }
        }
        if let Some(bytes) = &handoff.configuration_reply {
            let reply: ConfigurationReply =
                fubst::serde::from_slice(bytes).map_err(crate::profile::err)?;
            let configuration = self
                .catalog
                .configuration(&reply.unit.id)
                .ok_or("historical configuration receipt has no loaded FU")?;
            if reply.error != 0
                || reply.unit != configuration.unit
                || reply.replicas != configuration.replicas
            {
                return Err(
                    "historical configuration receipt does not match the loaded catalog".into(),
                );
            }
            self.configuration = Some(ActiveConfiguration {
                body: DoReconfiguration {
                    configuration,
                    ..Default::default()
                },
                reply: Some(reply),
                unknown: false,
                started: Instant::now(),
                last: Instant::now(),
            });
        } else if self.placements[0].launch.profile.peer_replicas()
            && !self.catalog.units.is_empty()
        {
            return Err(
                "replicated FM restart requires its original completed configuration receipt"
                    .into(),
            );
        }
        self.operations = handoff.operations.clone();
        self.begin_restart_inventory();
        self.peer_idle_requested = self.configuration.is_some();
        Ok(())
    }

    pub(crate) fn begin_restart_inventory(&mut self) {
        let number = self.catalog.metadata["Generation"].number.clone();
        let nodes = self.placements.len();
        let round = GenerationHandshake {
            number,
            phase: GenerationPhase::AwaitingUpload,
            proposed: vec![true; nodes],
            updates_sent: vec![false; nodes],
            uploads: vec![None; nodes],
            initial_membership: None,
            initial_builds: None,
            failover: None,
            transfer: None,
            repair: None,
            removal: None,
            retry_at: vec![Instant::now(); nodes],
        };
        self.generation = Some(round);
        self.reopening = true;
    }

    pub(crate) fn reconcile_restart_upload(
        &mut self,
        index: usize,
        body: LfumUpload,
    ) -> Result<GenerationHeader> {
        let placement = &self.placements[index];
        let round = self
            .generation
            .as_ref()
            .ok_or("missing FM restart inventory owner")?;
        if body.generation != round.number
            || !round.updates_sent[index]
            || placement.node_description.as_ref() != Some(&body.node)
            || !placement.link_alive
        {
            return Err(
                "FM restart upload is not from its current admitted Node/generation".into(),
            );
        }
        if round.uploads[index].is_some() {
            if round.uploads[index].as_ref() != Some(&body) {
                return Err("FM restart duplicate upload changed its frozen inventory".into());
            }
            return Ok(GenerationHeader {
                number: body.generation,
                for_fm_replica: false,
            });
        }
        let expected = placement
            .created
            .then(|| placement.observed_body())
            .transpose()?;
        if body.any_replica_found != expected.is_some()
            || body.units.0.len() != usize::from(expected.is_some())
        {
            return Err("FM restart inventory differs from the persisted replica set".into());
        }
        if let Some(expected) = &expected {
            let info = &body.units.0[0];
            let mut replicas = if placement.launch.profile.peer_replicas() {
                self.catalog
                    .configuration(&expected.unit.id)
                    .ok_or("missing persisted FM configuration")?
                    .replicas
                    .0
            } else {
                vec![expected.replica.clone()]
            };
            for replica in &mut replicas {
                replica.first_lsn = -1;
                replica.last_lsn = -1;
            }
            if info.unit != expected.unit
                || info.service != expected.service
                || info.local_deleted
                || info.intermediate != Epoch::default()
                || info.report_from_primary
                    != (expected.service.stateful
                        && expected.replica.current_role == NativeReplicaRole::Primary)
                || info.replicas.0.len() != replicas.len()
                || replicas.iter().any(|expected| {
                    info.replicas
                        .0
                        .iter()
                        .filter(|replica| {
                            &replica.description == expected
                                && replica.intermediate_role == NativeReplicaRole::None
                        })
                        .count()
                        != 1
                })
            {
                return Err("FM restart LFUM does not match persisted service, epoch, membership or lifetime".into());
            }
        }
        let placement = &mut self.placements[index];
        placement.observed = if expected.is_some() {
            Observed::Running
        } else {
            Observed::Absent
        };
        placement.endpoint = expected.as_ref().and_then(|body| {
            (!body.replica.service_endpoint.is_empty())
                .then(|| body.replica.service_endpoint.clone())
        });
        if let Some(expected) = &expected {
            self.catalog
                .edit_replica(&expected.unit.id, &placement.launch.node, |replica| {
                    replica.service_update_version = expected.service.update_version;
                })?;
            self.complete_service_updates();
        }
        let header = GenerationHeader {
            number: body.generation.clone(),
            for_fm_replica: false,
        };
        let round = self
            .generation
            .as_mut()
            .expect("checked restart inventory owner");
        round.uploads[index] = Some(body);
        if round.uploads.iter().all(Option::is_some) {
            round.phase = GenerationPhase::Complete;
            self.reopening = false;
        }
        Ok(header)
    }
}
