use super::*;
use crate::management::RestartHandoff;

impl Manager {
    pub(crate) fn check_fm_restart_candidate(&self) -> Result<()> {
        self.check_update_admission()?;
        if self.finished.is_some()
            || self.progressing_io
            || self.children.len() != self.ledger.placements.len()
            || self.children.iter().any(|child| {
                child.metadata.is_none() || child.link.as_ref().is_none_or(|link| !link.is_live())
            })
        {
            return Err("planned FM restart requires complete, quiescent original sessions".into());
        }
        self.ledger.check_restart_candidate()
    }

    pub(crate) async fn reconcile_fm_restart(&mut self) -> Result<()> {
        self.check_fm_restart_candidate()?;
        if self.ledger.catalog.units.values().any(|unit| {
            let service = &self.ledger.catalog.services[&unit.service_name];
            unit.replicas
                .iter()
                .any(|replica| replica.service_update_version != service.description.update_version)
        }) {
            self.update_only(|ledger| {
                ledger.begin_restart_inventory();
                Ok(())
            })
            .await?;
        }
        Ok(())
    }

    pub(crate) fn prepare_fm_restart(&self) -> Result<RestartHandoff> {
        self.check_update_admission()?;
        if self.progressing_io || self.children.len() != self.ledger.placements.len() {
            return Err("planned FM restart requires complete, quiescent original sessions".into());
        }
        self.ledger.restart_handoff(
            self.children
                .iter()
                .map(|child| {
                    if child.link.as_ref().is_none_or(|link| !link.is_live()) {
                        return Err("planned FM restart requires every current Node session".into());
                    }
                    child
                        .metadata
                        .clone()
                        .ok_or("missing current Node metadata".into())
                })
                .collect::<Result<Vec<_>>>()?,
        )
    }

    pub(crate) async fn restore_fm(&mut self, handoff: &RestartHandoff) -> Result<()> {
        if !self.children.is_empty() || self.finished.is_some() {
            return Err("FM reconstruction requires a new process owner".into());
        }
        self.ledger.restore_catalog(handoff)?;
        let generation = GenerationHeader {
            number: self.ledger.catalog.metadata["Generation"].number.clone(),
            for_fm_replica: false,
        };
        let local = self.ledger.placements[0].launch.fm.clone();
        if generation.number.owner != local.id {
            return Err("loaded FM generation belongs to another authority".into());
        }
        self.targets = Targets::new(
            local,
            self.ledger
                .placements
                .iter()
                .map(|placement| {
                    Target::new(
                        placement.launch.node.clone(),
                        wire::Role::Fm,
                        None,
                        generation.clone(),
                    )
                })
                .collect::<Result<Vec<_>>>()?,
        )?;
        for (placement, metadata) in self.ledger.placements.iter_mut().zip(&handoff.metadata) {
            if metadata.pid == 0 {
                return Err("FM restart requires an original nonzero Node process owner".into());
            }
            let connection = Connection {
                launch: placement.launch.clone(),
                node_pid: metadata.pid,
                link: None,
                metadata: None,
            };
            Self::check_metadata(&connection, metadata, true)?;
            placement.launch.generation = generation.clone();
            self.children.push(Connection {
                launch: placement.launch.clone(),
                node_pid: metadata.pid,
                link: None,
                metadata: Some(metadata.clone()),
            });
        }
        for index in 0..self.children.len() {
            let child = &mut self.children[index];
            self.targets
                .set_address(&child.launch.node, handoff.metadata[index].address)?;
            child.link = Some(
                self.targets
                    .connect(&child.launch.node, wire::deadline())
                    .await?,
            );
            self.ledger.placements[index].link_alive = true;
        }
        Ok(())
    }
}
