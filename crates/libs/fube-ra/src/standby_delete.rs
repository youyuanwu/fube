//! Post-load ReplicaUpReply deletion (ReconfigurationAgent.cpp:3344-3408).
//! InDrop is local state, not a new NativeReplicaState wire value.
use super::*;

/// Only QueuedDelete, ForceDelete and Closed imply LocalReplicaDeleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StandbyDeleteStage {
    /// Restored Down, InDrop. Activation resumes Drop, not reopen.
    InDrop,
    /// Up, InDrop. Obtain registration and request RAP Drop.
    Drop,
    /// Closed, not deleted. FM must still acknowledge the dropped replica.
    Dropped,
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
    pub(super) proposed: Option<StandbyDeleteStage>,
    operation: Option<store::Operation>,
    fenced: bool,
    reply_pending: bool,
}

pub(super) struct DropGroup {
    // A processed-list delete, unlike ForceDelete, owes DeleteReplicaReply.
    remaining: BTreeMap<EntityId, bool>,
    failed: bool,
    last: bool,
}

impl State {
    pub(super) fn restore(load: StandbyLoad) -> Self {
        Self {
            committed: match load {
                StandbyLoad::StandBy => None,
                StandbyLoad::InDrop {
                    local_deleted: true,
                } => Some(StandbyDeleteStage::QueuedDelete),
                StandbyLoad::InDrop {
                    local_deleted: false,
                } => Some(StandbyDeleteStage::InDrop),
            },
            ..Self::default()
        }
    }

    pub(super) fn deleted(&self) -> bool {
        use StandbyDeleteStage::*;
        matches!(self.committed, Some(QueuedDelete | ForceDelete | Closed))
    }

    pub(super) fn activating(&self) -> bool {
        use StandbyDeleteStage::*;
        matches!(
            (self.committed, self.proposed),
            (Some(InDrop), Some(Drop)) | (Some(QueuedDelete), Some(ForceDelete))
        )
    }

    fn closing(&self) -> bool {
        matches!(
            self.committed,
            Some(StandbyDeleteStage::Drop | StandbyDeleteStage::ForceDelete)
        )
    }

    pub(super) fn started(&self) -> bool {
        self.committed.is_some() || self.proposed.is_some()
    }

    pub(super) fn activate(&mut self) -> bool {
        if self.proposed.is_none() {
            self.proposed = match self.committed {
                Some(StandbyDeleteStage::QueuedDelete) => Some(StandbyDeleteStage::ForceDelete),
                Some(StandbyDeleteStage::InDrop) => Some(StandbyDeleteStage::Drop),
                _ => None,
            };
        }
        self.started()
    }
}

impl Standby {
    fn delete_update(&self) -> Option<StandbyDelete> {
        let stage = self.delete.proposed?;
        let mut body = if self.delete.activating() {
            self.proposal()
        } else {
            self.body.clone()
        };
        body.replica.state = NativeReplicaState::Dropped;
        body.replica.up = matches!(
            stage,
            StandbyDeleteStage::ForceDelete | StandbyDeleteStage::Drop
        );
        body.replica.service_endpoint.clear();
        body.replica.replication_endpoint.clear();
        Some(StandbyDelete { body, stage })
    }
}

impl StandbyDiscovery {
    pub(super) fn plan_reply(
        &self,
        reply: &ReplicaUp,
        upload: &PendingUpload,
    ) -> Result<ReplyPlan> {
        use StandbyDeleteStage::*;
        let mut seen = BTreeSet::new();
        let mut plan = ReplyPlan::default();
        for (dropped, info) in reply
            .replicas
            .0
            .iter()
            .map(|i| (false, i))
            .chain(reply.dropped.0.iter().map(|i| (true, i)))
        {
            let id = info.unit.id.guid.0;
            if !seen.insert(id) || info.replicas.0.len() != 1 {
                return Err(Failure::Admission("invalid replica reply group"));
            }
            let Some(unit) = self.units.get(&id) else {
                continue;
            };
            let desc = &info.replicas.0[0].description;
            let local = &unit.body.replica;
            // Unlike a normal Up ACK, a drop for the pre-reopen instance
            // deletes the current instance of the same replica too.
            if info.unit != unit.body.unit
                || desc.node != local.node
                || desc.id != local.id
                || (desc.instance != local.instance && desc.instance != unit.down_instance)
                || unit.delete.deleted()
            {
                continue;
            }
            if info.service != unit.body.service {
                return Err(Failure::Unsupported("StandBy service updates are gated"));
            }
            if unit.delete.proposed.is_some() {
                return Err(Failure::Capacity);
            }
            let sent = matches!(upload.sent.get(&id), Some(Some(_)));
            let old_down = unit.down_sent && desc.instance == unit.down_instance && !desc.up;
            let current_dropped = sent
                && desc.instance == local.instance
                && desc.state == NativeReplicaState::Dropped
                && !desc.up;
            let stage = match unit.delete.committed {
                Some(Dropped) if dropped || current_dropped => Closed,
                Some(InDrop) if dropped => QueuedDelete,
                Some(Drop) if dropped && !unit.registered => Closed,
                // A registered Drop is already closing. The FM cannot
                // override it; completion will issue a fresh Dropped report.
                Some(_) => {
                    if old_down || current_dropped {
                        plan.matched.push((id, current_dropped));
                    }
                    continue;
                }
                None if !dropped => {
                    let up = matches!(unit.reopen, Reopen::Open);
                    let current_up = up && desc.instance == local.instance && sent;
                    if old_down || current_up {
                        plan.matched.push((id, !up || current_up));
                    }
                    continue;
                }
                None => match unit.reopen {
                    Reopen::Writing(_) | Reopen::Proposed => return Err(Failure::Capacity),
                    Reopen::Fenced => return Err(Failure::Unknown),
                    Reopen::Down => QueuedDelete,
                    Reopen::Opening if !unit.registered => Closed,
                    Reopen::Opening | Reopen::Open => ForceDelete,
                },
            };
            plan.drops.push((id, stage, !dropped));
        }
        Ok(plan)
    }

    pub(super) fn begin_drops(
        &mut self,
        drops: Vec<(EntityId, StandbyDeleteStage, bool)>,
        last: bool,
    ) {
        let mut remaining = BTreeMap::new();
        for (id, stage, processed) in drops {
            self.units.get_mut(&id).unwrap().delete.proposed = Some(stage);
            remaining.insert(id, processed);
        }
        self.drop_group = Some(DropGroup {
            remaining,
            failed: false,
            last,
        });
    }

    pub(super) fn reply_write(&self, id: EntityId) -> bool {
        self.drop_group
            .as_ref()
            .is_some_and(|g| g.remaining.contains_key(&id))
    }

    /// Record a trusted registration for an outstanding reopen or close.
    pub fn registered(&mut self, unit: &FailoverUnit, replica: &Replica) -> Result<Disposition> {
        let Some(ft) = self.units.get_mut(&unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        let local = &ft.body.replica;
        if unit != &ft.body.unit
            || replica.node != local.node
            || replica.id != local.id
            || replica.instance != local.instance
            || ft.registered
            || !(ft.delete.closing()
                || (ft.delete.committed.is_none() && matches!(ft.reopen, Reopen::Opening)))
        {
            return Ok(Disposition::IgnoredStale);
        }
        if ft.delete.proposed.is_some() {
            return Err(Failure::Capacity);
        }
        ft.registered = true;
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
    pub fn poll_delete(&mut self, id: EntityId, now: i64) -> Result<Disposition> {
        let initial = self.reply_write(id);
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
        unit.delete.operation = None;
        if result.is_ok() {
            let update = unit.delete_update().unwrap();
            unit.body = update.body;
            unit.delete.committed = Some(update.stage);
            unit.delete.proposed = None;
            if !unit.delete.closing() {
                unit.registered = false;
            }
            if update.stage == StandbyDeleteStage::Dropped {
                if matches!(unit.reopen, Reopen::Opening) {
                    unit.health = Some(OpeningHealthReport {
                        event: HealthEvent::Close,
                        error: 0,
                        detail: ProxyErrorDetail::default(),
                    });
                }
                if let Some(upload) = &mut self.upload {
                    upload.sent.insert(id, None);
                }
            }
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
            unit.delete.reply_pending = group.remaining.remove(&id).unwrap() && result.is_ok();
            group.failed |= result.is_err();
            if group.remaining.is_empty() {
                if group.last && !group.failed && upload.final_sent && upload.pending.is_empty() {
                    upload.complete = true;
                }
                self.drop_group = None;
            }
        } else if result.is_ok() {
            self.try_start_upload(now);
        }
        result
    }

    /// Only a committed processed-list delete of an already closed FT replies.
    pub fn take_delete_reply(&mut self) -> Option<DeleteReplicaReply> {
        let unit = self.units.values_mut().find(|u| u.delete.reply_pending)?;
        unit.delete.reply_pending = false;
        Some(DeleteReplicaReply {
            unit: unit.body.unit.clone(),
            replica: lifecycle::dropped_replica(&unit.body.replica),
            error: 0,
        })
    }

    /// Committed Drop or ForceDelete intents needing registration before RAP close.
    pub fn delete_registrations(&self) -> impl Iterator<Item = &AddInstance> {
        self.units
            .values()
            .filter(|unit| {
                unit.delete.closing() && unit.delete.proposed.is_none() && !unit.registered
            })
            .map(|unit| &unit.body)
    }

    /// Retryable native ReplicaClose requests. No request for QueuedDelete.
    pub fn delete_closes(&self) -> impl Iterator<Item = (AddInstance, NativeProxyFlags)> + '_ {
        self.units
            .values()
            .filter(|unit| {
                unit.delete.closing() && unit.registered && unit.delete.proposed.is_none()
            })
            .map(|unit| {
                let mut body = unit.body.clone();
                body.replica = Replica {
                    node: body.replica.node,
                    id: body.replica.id,
                    instance: body.replica.instance,
                    ..Replica::default()
                };
                let flags = if unit.delete.deleted() {
                    NativeProxyFlags::ABORT
                } else {
                    NativeProxyFlags::DROP
                };
                (body, flags)
            })
    }

    pub fn delete_close_reply(&mut self, reply: &CloseCompletion) -> Result<Disposition> {
        let Some(unit) = self.units.get_mut(&reply.unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        let local = &unit.body.replica;
        if !unit.delete.closing()
            || !unit.registered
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
        unit.delete.proposed = Some(if unit.delete.deleted() {
            StandbyDeleteStage::Closed
        } else {
            StandbyDeleteStage::Dropped
        });
        Ok(Disposition::Applied)
    }
}

#[derive(Default)]
pub(super) struct ReplyPlan {
    pub(super) matched: Vec<(EntityId, bool)>,
    pub(super) drops: Vec<(EntityId, StandbyDeleteStage, bool)>,
}
