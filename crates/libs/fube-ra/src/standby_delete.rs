//! Post-load ReplicaUpReply deletion (ReconfigurationAgent.cpp:3344-3408).
//! InDrop is local state, not a new NativeReplicaState wire value.
use super::*;

/// Local close stage. ForceAbort preserves the prior LocalReplicaDeleted bit.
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
    /// ChangeRole failed on an already-open StandBy; RAP still owns it.
    Abort,
    /// Retry exhaustion with a live registration. Retry Abort after commit.
    ForceAbort { local_deleted: bool },
    /// Closed metadata. This alone is not evidence of physical disposal.
    Closed,
}

impl StandbyDeleteStage {
    fn closing(self) -> bool {
        matches!(
            self,
            Self::Drop | Self::ForceDelete | Self::Abort | Self::ForceAbort { .. }
        )
    }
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
    failures: u64,
    health: Option<(HealthEvent, i64)>,
    clear_on_commit: bool,
}

pub(super) struct DropGroup {
    // A processed-list delete, unlike ForceDelete, owes DeleteReplicaReply.
    remaining: BTreeMap<EntityId, bool>,
    failed: bool,
    last: bool,
}

impl State {
    pub(super) fn closed(deleted: bool) -> Self {
        Self {
            committed: Some(if deleted {
                StandbyDeleteStage::Closed
            } else {
                StandbyDeleteStage::Dropped
            }),
            ..Self::default()
        }
    }

    pub(super) fn restore(load: StandbyLoad) -> Self {
        Self {
            committed: match load {
                StandbyLoad::StandBy
                | StandbyLoad::Rebuild { .. }
                | StandbyLoad::BuildPrimary { .. } => None,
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
        matches!(
            self.committed,
            Some(
                QueuedDelete
                    | ForceDelete
                    | Closed
                    | ForceAbort {
                        local_deleted: true
                    }
            )
        )
    }

    pub(super) fn activating(&self) -> bool {
        use StandbyDeleteStage::*;
        matches!(
            (self.committed, self.proposed),
            (Some(InDrop), Some(Drop)) | (Some(QueuedDelete), Some(ForceDelete))
        )
    }

    pub(super) fn closing(&self) -> bool {
        self.committed.is_some_and(StandbyDeleteStage::closing)
    }

    pub(super) fn finish(&mut self) {
        self.proposed = Some(if self.deleted() {
            StandbyDeleteStage::Closed
        } else {
            StandbyDeleteStage::Dropped
        });
    }

    pub(super) fn reset_close_retry(&mut self) {
        self.failures = 0;
        if std::mem::take(&mut self.clear_on_commit) {
            self.health = Some((HealthEvent::ClearCloseWarning, 0));
        }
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
    pub(super) fn close_body(&self) -> AddInstance {
        let mut body = self.body.clone();
        body.replica = Replica {
            node: body.replica.node,
            id: body.replica.id,
            instance: body.replica.instance,
            ..Replica::default()
        };
        body
    }

    fn delete_update(&self) -> Option<StandbyDelete> {
        let stage = self.delete.proposed?;
        let mut body = if self.delete.activating() {
            self.proposal()
        } else {
            self.body.clone()
        };
        body.replica.state = NativeReplicaState::Dropped;
        body.replica.up = stage.closing();
        if self.membership.is_some() {
            body.unit.previous = Epoch::default();
            body.replica.previous_role = NativeReplicaRole::None;
        }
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
            if !seen.insert(id) || info.replicas.0.is_empty() || info.replicas.0.len() > 3 {
                return Err(Failure::Admission("invalid replica reply group"));
            }
            let Some(unit) = self.units.get(&id) else {
                continue;
            };
            if let Some(quorum) = &unit.quorum {
                if !quorum.matches_report(info, &unit.body.replica) {
                    return Err(Failure::Admission("mismatched persisted quorum ACK"));
                }
            } else if let Some(member) = &unit.membership {
                if !member.matches_report(info, &unit.body.replica) {
                    return Err(Failure::Admission("mismatched persisted membership ACK"));
                }
            } else if info.replicas.0.len() != 1 {
                return Err(Failure::Admission("unexpected remote replica in ACK"));
            }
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
            if unit.delete.proposed.is_some()
                || unit.restarting
                || unit.primary.busy()
                || unit.build.as_ref().is_some_and(|b| b.writing())
                || unit.rebuild.as_ref().is_some_and(|r| r.writing())
            {
                return Err(Failure::Capacity);
            }
            let sent = matches!(upload.sent.get(&id), Some(Some(_)));
            let old_down = unit.down_sent && desc.instance == unit.down_instance && !desc.up;
            let current_dropped = sent
                && desc.instance == local.instance
                && desc.state == NativeReplicaState::Dropped
                && !desc.up;
            // A loaded tombstone, unlike an open InDrop, has no earlier
            // Down lifetime for the FM to acknowledge.
            if local.current_role == NativeReplicaRole::None && !current_dropped {
                continue;
            }
            let stage = match unit.delete.committed {
                Some(Dropped) if dropped || current_dropped => Closed,
                Some(InDrop) if dropped => QueuedDelete,
                Some(Drop | Abort | ForceAbort { .. }) if dropped && !unit.registration.held() => {
                    Closed
                }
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
                    Reopen::Opening if !unit.registration.held() => Closed,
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
            unit.delete.reset_close_retry();
            unit.primary = primary::State::default();
            unit.build = None;
            unit.membership = None;
            unit.quorum = None;
            unit.rebuild = None;
            if !update.stage.closing() {
                unit.registration.lost();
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
        self.take_closed_reply(true)
    }

    /// Processed-list ACK of a recovered stateless tombstone.
    pub fn take_remove_reply(&mut self) -> Option<RemoveInstanceReply> {
        self.take_closed_reply(false)
    }

    fn take_closed_reply(&mut self, stateful: bool) -> Option<RemoveInstanceReply> {
        let unit = self
            .units
            .values_mut()
            .find(|u| u.delete.reply_pending && u.body.service.stateful == stateful)?;
        unit.delete.reply_pending = false;
        Some(DeleteReplicaReply {
            unit: unit.body.unit.clone(),
            replica: lifecycle::dropped_replica(&unit.body.replica),
            error: 0,
        })
    }

    /// Committed close intents needing registration before RAP close.
    pub fn delete_registrations(&self) -> impl Iterator<Item = &AddInstance> {
        self.units
            .values()
            .filter(|unit| {
                unit.delete.closing() && unit.delete.proposed.is_none() && !unit.registration.held()
            })
            .map(|unit| &unit.body)
    }

    /// Retryable native ReplicaClose requests. No request for QueuedDelete.
    pub fn delete_closes(&self) -> impl Iterator<Item = (AddInstance, NativeProxyFlags)> + '_ {
        self.units
            .values()
            .filter(|unit| {
                unit.delete.closing() && unit.registration.held() && unit.delete.proposed.is_none()
            })
            .map(|unit| {
                let flags = if unit.delete.committed == Some(StandbyDeleteStage::Drop) {
                    NativeProxyFlags::DROP
                } else {
                    NativeProxyFlags::ABORT
                };
                (unit.close_body(), flags)
            })
    }

    pub fn close_health(&self, id: EntityId) -> Option<(HealthEvent, i64)> {
        self.units.get(&id)?.delete.health
    }

    pub fn delete_close_reply(&mut self, reply: &CloseCompletion) -> Result<Disposition> {
        self.close_reply(reply, false)
    }

    pub(super) fn close_reply(
        &mut self,
        reply: &CloseCompletion,
        restart: bool,
    ) -> Result<Disposition> {
        let Some(unit) = self.units.get_mut(&reply.unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        let local = &unit.body.replica;
        let closing = if restart {
            unit.restarting && matches!(unit.reopen, Reopen::Open)
        } else {
            unit.delete.closing()
        };
        if !closing
            || !unit.registration.held()
            || unit.delete.proposed.is_some()
            || reply.unit != unit.body.unit
            || reply.replica.node != local.node
            || reply.replica.id != local.id
            || reply.replica.instance != local.instance
        {
            return Ok(Disposition::IgnoredStale);
        }
        let close = &mut unit.delete;
        let policy = self.config.policy(if close.deleted() {
            RetryState::Deleting
        } else {
            RetryState::Closing
        });
        if reply.error == 0 {
            close.clear_on_commit = policy.clear(close.failures);
            if restart {
                unit.propose_restart();
            } else {
                close.finish();
            }
            return Ok(Disposition::Applied);
        }
        let mut failures = close.failures;
        let action = policy.failure(&mut failures)?;
        close.failures = failures;
        if matches!(action, Action::Drop) {
            unit.restarting = false;
        }
        if reply.error == APPLICATION_HOST_CRASH {
            unit.registration.lost();
        }
        match action {
            Action::Warning => close.health = Some((HealthEvent::CloseWarning, reply.error)),
            // StartClose(ForceAbort) completes synchronously without a runtime.
            Action::Drop if !unit.registration.held() => close.finish(),
            Action::Drop => {
                close.proposed = Some(StandbyDeleteStage::ForceAbort {
                    local_deleted: close.deleted(),
                });
            }
            Action::None => {}
        }
        Ok(Disposition::Applied)
    }
}

#[derive(Default)]
pub(super) struct ReplyPlan {
    pub(super) matched: Vec<(EntityId, bool)>,
    pub(super) drops: Vec<(EntityId, StandbyDeleteStage, bool)>,
}
