//! Post-load ReplicaUpReply deletion (ReconfigurationAgent.cpp:3344-3408).
//! InDrop is local state, not a new NativeReplicaState wire value.
use super::*;

/// All three stages imply LocalReplicaDeleted. Only Closed is cleanup-pending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StandbyDeleteStage {
    /// Down, InDrop. Wait for activation before acquiring a runtime.
    QueuedDelete,
    /// Up, InDrop. Obtain registration if needed and request RAP Abort.
    ForceDelete,
    /// Closed metadata. This alone is not evidence of physical disposal.
    Closed,
}

/// Proposed durable after-image for the original FT key. The storage adapter
/// must encode the stage as well as the replica identity.
#[derive(Debug, Clone, PartialEq)]
pub struct StandbyDelete {
    pub body: AddInstance,
    pub stage: StandbyDeleteStage,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) committed: Option<StandbyDeleteStage>,
    proposed: Option<StandbyDeleteStage>,
    operation: Option<store::Operation>,
    fenced: bool,
    registered: bool,
}

pub(super) struct DropGroup {
    remaining: usize,
    failed: bool,
    last: bool,
}

impl State {
    pub(super) fn started(&self) -> bool {
        self.committed.is_some() || self.proposed.is_some()
    }

    pub(super) fn activate(&mut self) -> bool {
        if self.committed == Some(StandbyDeleteStage::QueuedDelete) && self.proposed.is_none() {
            self.proposed = Some(StandbyDeleteStage::ForceDelete);
        }
        self.started()
    }
}

impl Standby {
    fn delete_update(&self) -> Option<StandbyDelete> {
        let stage = self.delete.proposed?;
        let mut body = if self.delete.committed == Some(StandbyDeleteStage::QueuedDelete) {
            self.proposal()
        } else {
            self.body.clone()
        };
        body.replica.state = NativeReplicaState::Dropped;
        body.replica.up = stage == StandbyDeleteStage::ForceDelete;
        body.replica.service_endpoint.clear();
        body.replica.replication_endpoint.clear();
        Some(StandbyDelete { body, stage })
    }
}

impl StandbyDiscovery {
    pub(super) fn plan_drops(
        &self,
        reply: &ReplicaUp,
    ) -> Result<Vec<(EntityId, StandbyDeleteStage)>> {
        let mut seen: BTreeSet<_> = reply.replicas.0.iter().map(|i| i.unit.id.guid.0).collect();
        let mut drops = Vec::new();
        for info in &reply.dropped.0 {
            let id = info.unit.id.guid.0;
            let Some(unit) = self.units.get(&id) else {
                continue;
            };
            if !seen.insert(id) || info.replicas.0.len() != 1 {
                return Err(Failure::Admission("invalid persisted dropped-list group"));
            }
            let desc = &info.replicas.0[0].description;
            let local = &unit.body.replica;
            // Unlike a normal Up ACK, a drop for the pre-reopen instance
            // deletes the current instance of the same replica too.
            if info.unit != unit.body.unit
                || desc.node != local.node
                || desc.id != local.id
                || (desc.instance != local.instance && desc.instance != unit.down_instance)
                || unit.delete.started()
            {
                continue;
            }
            if info.service != unit.body.service {
                return Err(Failure::Unsupported("StandBy service updates are gated"));
            }
            let stage = match unit.reopen {
                Reopen::Writing(_) | Reopen::Proposed => return Err(Failure::Capacity),
                Reopen::Fenced => return Err(Failure::Unknown),
                Reopen::Down => StandbyDeleteStage::QueuedDelete,
                Reopen::Opening if !unit.delete.registered => StandbyDeleteStage::Closed,
                Reopen::Opening | Reopen::Open => StandbyDeleteStage::ForceDelete,
            };
            drops.push((id, stage));
        }
        Ok(drops)
    }

    pub(super) fn begin_drops(&mut self, drops: Vec<(EntityId, StandbyDeleteStage)>, last: bool) {
        self.drop_group = Some(DropGroup {
            remaining: drops.len(),
            failed: false,
            last,
        });
        for (id, stage) in drops {
            self.units.get_mut(&id).unwrap().delete.proposed = Some(stage);
        }
    }

    /// Record a trusted registration for an outstanding reopen, or for a
    /// queued deletion that has advanced to ForceDelete on activation.
    pub fn registered(&mut self, unit: &FailoverUnit, replica: &Replica) -> Result<Disposition> {
        let Some(ft) = self.units.get_mut(&unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        let local = &ft.body.replica;
        if unit != &ft.body.unit
            || replica.node != local.node
            || replica.id != local.id
            || replica.instance != local.instance
            || ft.delete.registered
            || !(ft.delete.committed == Some(StandbyDeleteStage::ForceDelete)
                || (ft.delete.committed.is_none() && matches!(ft.reopen, Reopen::Opening)))
        {
            return Ok(Disposition::IgnoredStale);
        }
        if ft.delete.proposed.is_some() {
            return Err(Failure::Capacity);
        }
        ft.delete.registered = true;
        Ok(Disposition::Applied)
    }

    pub fn delete_stage(&self, id: EntityId) -> Option<StandbyDeleteStage> {
        self.units.get(&id)?.delete.committed
    }

    /// Only unsubmitted writes. An uncertain operation remains owned.
    pub fn delete_updates(&self) -> impl Iterator<Item = EntityId> + '_ {
        self.units.iter().filter_map(|(&id, unit)| {
            let state = &unit.delete;
            (state.proposed.is_some() && state.operation.is_none() && !state.fenced).then_some(id)
        })
    }

    pub fn submit_delete(
        &mut self,
        id: EntityId,
        encode: impl FnOnce(&StandbyDelete) -> Result<Vec<u8>>,
    ) -> Result<store::Operation> {
        let unit = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown delete FT"))?;
        if unit.delete.fenced {
            return Err(Failure::Unknown);
        }
        if unit.delete.operation.is_some() {
            return Err(Failure::Capacity);
        }
        let update = unit
            .delete_update()
            .ok_or(Failure::Admission("no pending delete"))?;
        let record = Record {
            key: unit.key.clone(),
            value: encode(&update)?,
        };
        match self.store.submit(Request::Update(record)) {
            Ok(op) => {
                unit.delete.operation = Some(op.clone());
                Ok(op)
            }
            Err(error) if error.kind == store::ErrorKind::Unknown => {
                unit.delete.fenced = true;
                Err(Failure::Unknown)
            }
            Err(error) => Err(Failure::Store(error)),
        }
    }

    /// Initial delete commits retire upload and FM retry state. Neither
    /// QueuedDelete nor ForceDelete produces DeleteReplicaReply.
    pub fn poll_delete(&mut self, id: EntityId) -> Result<Disposition> {
        let unit = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown delete FT"))?;
        if unit.delete.fenced {
            return Err(Failure::Unknown);
        }
        let Some(operation) = &unit.delete.operation else {
            return Ok(Disposition::IgnoredStale);
        };
        let result = match operation.status() {
            store::Status::Pending => return Ok(Disposition::IgnoredPending),
            store::Status::Complete(Ok(output)) if *output == Output::Written => {
                Ok(Disposition::Applied)
            }
            store::Status::Complete(Err(error)) if error.kind != store::ErrorKind::Unknown => {
                Err(Failure::Store(error))
            }
            _ => return Err(Failure::Unknown),
        };
        let initial = unit.delete.committed.is_none();
        unit.delete.operation = None;
        if result.is_ok() {
            let update = unit.delete_update().unwrap();
            unit.body = update.body;
            unit.delete.committed = Some(update.stage);
            unit.delete.proposed = None;
            unit.delete.registered |= matches!(unit.reopen, Reopen::Open);
        } else if initial {
            // A veto on the original FM instruction restores its report.
            // Later activation and RAP completion writes retain their proposal.
            unit.delete.proposed = None;
        }
        if initial {
            let upload = self.upload.as_mut().unwrap();
            if result.is_ok() {
                upload.pending.remove(&id);
                upload.sent.remove(&id);
            }
            let group = self.drop_group.as_mut().unwrap();
            group.remaining -= 1;
            group.failed |= result.is_err();
            if group.remaining == 0 {
                if group.last && !group.failed && upload.final_sent && upload.pending.is_empty() {
                    upload.complete = true;
                }
                self.drop_group = None;
            }
        }
        result
    }

    /// Committed ForceDelete intents needing registration before RAP close.
    pub fn delete_registrations(&self) -> impl Iterator<Item = &AddInstance> {
        self.units
            .values()
            .filter(|unit| {
                unit.delete.committed == Some(StandbyDeleteStage::ForceDelete)
                    && !unit.delete.registered
            })
            .map(|unit| &unit.body)
    }

    /// Retryable native ReplicaClose requests. No request for QueuedDelete.
    pub fn delete_closes(&self) -> impl Iterator<Item = (AddInstance, NativeProxyFlags)> + '_ {
        self.units
            .values()
            .filter(|unit| {
                unit.delete.committed == Some(StandbyDeleteStage::ForceDelete)
                    && unit.delete.registered
                    && unit.delete.proposed.is_none()
            })
            .map(|unit| {
                let mut body = unit.body.clone();
                body.replica = Replica {
                    node: body.replica.node,
                    id: body.replica.id,
                    instance: body.replica.instance,
                    ..Replica::default()
                };
                (body, NativeProxyFlags::ABORT)
            })
    }

    pub fn delete_close_reply(&mut self, reply: &CloseCompletion) -> Result<Disposition> {
        let Some(unit) = self.units.get_mut(&reply.unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        let local = &unit.body.replica;
        if unit.delete.committed != Some(StandbyDeleteStage::ForceDelete)
            || !unit.delete.registered
            || unit.delete.proposed.is_some()
            || reply.unit != unit.body.unit
            || reply.replica.node != local.node
            || reply.replica.id != local.id
            || reply.replica.instance != local.instance
        {
            return Ok(Disposition::IgnoredStale);
        }
        if reply.error != 0 {
            return Err(Failure::Unsupported("unsuccessful persisted RAP close"));
        }
        unit.delete.proposed = Some(StandbyDeleteStage::Closed);
        Ok(Disposition::Applied)
    }
}
