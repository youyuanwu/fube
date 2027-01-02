//! One initial upload over post-fixup StandBy records and the executor's
//! closed volatile FTs. The executor still owns durable metadata deletion.
use super::*;

/// Exclusive model lifetime. After NodeUpAck the volatile executor cannot
/// resume on its own: it has no persisted membership or newer Up obligations.
pub struct MixedDiscovery<'a> {
    standby: StandbyDiscovery,
    closed: InitialDiscovery<'a>,
    volatile: BTreeSet<EntityId>,
    group: Option<CommitGroup>,
}

struct CommitGroup {
    ticket: Ticket,
    last: bool,
    applied: bool,
    empty: bool,
    drop_error: Option<Failure>,
}

impl Drop for MixedDiscovery<'_> {
    fn drop(&mut self) {
        if self.standby.activation.is_some() {
            self.closed.executor.stop_admission();
        }
    }
}

impl StandbyDiscovery {
    /// Attach before registration. The closed executor must have the same
    /// local incarnation and FM, with disjoint FT identities and store keys.
    pub fn with_volatile(self, executor: &mut Executor) -> Result<MixedDiscovery<'_>> {
        if self.activation.is_some()
            || self.units.values().any(|u| {
                u.rebuild.is_some()
                    || u.build.is_some()
                    || u.membership.is_some()
                    || u.quorum.is_some()
            })
        {
            return Err(Failure::Admission(
                "mixed startup requires unregistered singleton inventory",
            ));
        }
        let header = GenerationHeader {
            number: self.owner.generation.clone(),
            for_fm_replica: false,
        };
        let mut closed = executor.initial_discovery(
            &self.local,
            &self.owner.source,
            &header,
            self.registration.node.clone(),
        )?;
        let shared = &closed.executor.shared;
        let view = lock(&shared.view);
        let volatile = closed.executor.startup_entities(&view, Owner::Fm)?;
        if self.units.len() + view.entities.len() > self.settings.max_entities {
            return Err(Failure::Capacity);
        }
        let keys: BTreeSet<_> = view.entities.keys().copied().map(entity_key).collect();
        if self
            .units
            .iter()
            .any(|(id, unit)| view.entities.contains_key(id) || keys.contains(&unit.key))
        {
            return Err(Failure::Admission("overlapping startup record ownership"));
        }
        drop(view);
        closed.registration.any_replica_found |= self.registration.any_replica_found;
        closed.registration.packages = self.registration.packages.clone();
        let mut standby = self;
        let settings = &mut standby.settings;
        settings.max_command_bytes = settings
            .max_command_bytes
            .min(shared.settings.max_command_bytes);
        settings.max_queued_bytes = settings
            .max_queued_bytes
            .min(shared.settings.max_queued_bytes);
        settings.max_effects = settings.max_effects.min(shared.settings.max_effects);
        settings.max_outstanding = settings
            .max_outstanding
            .min(shared.settings.max_outstanding);
        Ok(MixedDiscovery {
            standby,
            closed,
            volatile,
            group: None,
        })
    }
}

impl MixedDiscovery<'_> {
    pub fn registration(&self) -> Result<&NodeUp> {
        self.closed.registration()
    }

    pub fn config(&self) -> &NativeConfig {
        self.standby.config()
    }

    pub fn node_up_ack(
        &mut self,
        header: &GenerationHeader,
        ack: &NodeUpAck,
        now: i64,
    ) -> Result<Vec<EntityId>> {
        if self.closed.accept_node_up_ack(ack, header)? != Disposition::Applied {
            return Err(Failure::Admission("stale mixed NodeUpAck"));
        }
        let updates = self
            .standby
            .node_up_ack(&self.closed.source, header, ack, now)?;
        self.include_volatile();
        Ok(updates)
    }

    fn include_volatile(&mut self) {
        if let Some(upload) = &mut self.standby.upload {
            upload.pending.extend(&self.volatile);
            upload
                .sent
                .extend(self.volatile.iter().map(|&id| (id, None)));
        }
    }

    pub fn activation(&self) -> Option<NodeActivationInfo> {
        self.standby.activation()
    }

    pub fn node_activate(
        &mut self,
        header: &GenerationHeader,
        request: &NodeActivateRequest,
    ) -> Result<Option<ActivationWork>> {
        self.closed.registration()?;
        let work = self
            .standby
            .node_activate(&self.closed.source, header, request)?;
        if let Some(activation) = self.standby.activation() {
            lock(&self.closed.executor.shared.view).node.activation = activation;
        }
        Ok(work)
    }

    pub fn submit_reopen(
        &mut self,
        id: EntityId,
        encode: impl FnOnce(&AddInstance) -> Result<Vec<u8>>,
    ) -> Result<store::Operation> {
        self.closed.registration()?;
        self.standby.submit_reopen(id, encode)
    }

    pub fn poll_reopen(&mut self, id: EntityId, now: i64) -> Result<Disposition> {
        let starting = self.standby.upload.is_none();
        let result = self.standby.poll_reopen(id, now)?;
        if starting {
            self.include_volatile();
        }
        Ok(result)
    }

    pub fn reopening(&self) -> impl Iterator<Item = &AddInstance> {
        self.standby.reopening()
    }

    pub fn reopen_requests(&self) -> impl Iterator<Item = (&AddInstance, NativeProxyFlags)> {
        self.standby.reopen_requests()
    }

    pub fn reopen_health(&self, id: EntityId) -> Option<&OpeningHealthReport> {
        self.standby.reopen_health(id)
    }

    pub fn reopen_reply(&mut self, reply: &OpenCompletion) -> Result<Disposition> {
        self.standby.reopen_reply(reply)
    }

    pub fn status(&self) -> ReplicaUploadStatus {
        self.standby.status()
    }

    pub fn take_report(&mut self, now: i64) -> Result<Option<ReplicaUp>> {
        self.closed.registration()?;
        if self.group.is_some() {
            return Ok(None);
        }
        let mut view = lock(&self.closed.executor.shared.view);
        let body = self.standby.take_combined_report(now, &view.entities)?;
        if let Some(report) = &body {
            let closed = view.uploads.fm.as_mut().unwrap();
            for info in &report.dropped.0 {
                let id = info.unit.id.guid.0;
                if self.volatile.contains(&id) {
                    closed.sent.insert(id, Some(now));
                }
            }
        }
        Ok(body)
    }

    /// Admit the whole batch before applying any StandBy acknowledgments.
    /// `finish_reply` joins the original volatile jobs even if a waiter drops.
    pub fn submit_reply(&mut self, mut reply: ReplicaUp, header: GenerationHeader) -> Result<()> {
        if self.group.is_some() {
            return Err(Failure::Capacity);
        }
        self.standby.admit(&self.closed.source, &header)?;
        let upload = self
            .standby
            .upload
            .as_ref()
            .ok_or(Failure::Admission("mixed upload not ready"))?;
        if reply.replicas.0.len() + reply.dropped.0.len() > self.standby.settings.max_entities
            || encoded(&reply)?.len() > self.standby.settings.max_command_bytes
        {
            return Err(Failure::Capacity);
        }
        let delete::ReplyPlan { matched, drops } = self.standby.plan_reply(&reply, upload)?;
        let empty = reply.replicas.0.is_empty() && reply.dropped.0.is_empty();
        reply
            .replicas
            .0
            .retain(|info| !self.standby.units.contains_key(&info.unit.id.guid.0));
        reply
            .dropped
            .0
            .retain(|info| !self.standby.units.contains_key(&info.unit.id.guid.0));
        // Only the union may consume IsLast. Never let a volatile subset
        // certify completion while a persisted reopen is still pending.
        let last = std::mem::take(&mut reply.last);
        self.closed.registration()?;
        let ticket = self.closed.submit_reply(reply, header)?;
        let applied =
            StandbyDiscovery::apply_standbys(self.standby.upload.as_mut().unwrap(), matched);
        if !drops.is_empty() {
            self.standby.begin_drops(drops, false);
        }
        self.group = Some(CommitGroup {
            ticket,
            last,
            applied,
            empty,
            drop_error: None,
        });
        Ok(())
    }

    /// An unknown result retains the same ticket. A definite failure leaves
    /// committed items retired and only the uncommitted entries retryable.
    pub async fn finish_reply(&mut self, budget: Duration) -> Result<Disposition> {
        let Some(group) = &self.group else {
            return Ok(Disposition::IgnoredStale);
        };
        if self.standby.drop_group.is_some() {
            return Ok(Disposition::IgnoredPending);
        }
        let result = group.ticket.resolve(budget).await;
        if result == Err(Failure::Unknown) {
            return result;
        }
        let group = self.group.take().unwrap();
        let upload = self.standby.upload.as_mut().unwrap();
        let mut view = lock(&self.closed.executor.shared.view);
        let closed = view.uploads.fm.as_mut().unwrap();
        self.volatile.retain(|id| {
            if closed.pending.contains(id) {
                true
            } else {
                upload.pending.remove(id);
                upload.sent.remove(id);
                false
            }
        });
        if let Some(error) = group.drop_error {
            return Err(error);
        }
        let mut applied = result? == Disposition::Applied || group.applied;
        if (applied || group.empty)
            && group.last
            && upload.final_sent
            && upload.pending.is_empty()
            && !upload.complete
        {
            upload.complete = true;
            closed.complete = true;
            applied = true;
        }
        Ok(if applied {
            Disposition::Applied
        } else {
            Disposition::IgnoredStale
        })
    }

    pub fn pending_effect(&self) -> Option<Dispatched> {
        self.closed.pending_effect()
    }

    pub fn effect_written(&self, operation: u64) -> Result<()> {
        self.closed.effect_written(operation)
    }

    pub fn registered(&mut self, unit: &FailoverUnit, replica: &Replica) -> Result<Disposition> {
        self.standby.registered(unit, replica)
    }

    pub fn registration_result(
        &mut self,
        unit: &FailoverUnit,
        replica: &Replica,
        result: StandbyRegistration,
    ) -> Result<Disposition> {
        self.standby.registration_result(unit, replica, result)
    }

    pub fn registration_health(&self, id: EntityId) -> Option<(HealthEvent, i64)> {
        self.standby.registration_health(id)
    }

    pub fn close_health(&self, id: EntityId) -> Option<(HealthEvent, i64)> {
        self.standby.close_health(id)
    }

    pub fn delete_updates(&self) -> impl Iterator<Item = EntityId> + '_ {
        self.standby.delete_updates()
    }

    pub fn submit_delete(
        &mut self,
        id: EntityId,
        encode: impl FnOnce(&StandbyDelete) -> Result<Vec<u8>>,
    ) -> Result<store::Operation> {
        self.standby.submit_delete(id, encode)
    }

    pub fn poll_delete(&mut self, id: EntityId, now: i64) -> Result<Disposition> {
        let initial = self.standby.reply_write(id);
        let starting = self.standby.upload.is_none();
        let result = self.standby.poll_delete(id, now);
        if starting {
            self.include_volatile();
        }
        if let Some(group) = self.group.as_mut().filter(|_| initial) {
            match &result {
                Ok(Disposition::Applied) => group.applied = true,
                Err(error @ Failure::Store(_)) => group.drop_error = Some(error.clone()),
                _ => {}
            }
        }
        result
    }

    pub fn take_delete_reply(&mut self) -> Option<DeleteReplicaReply> {
        self.standby.take_delete_reply()
    }

    pub fn take_remove_reply(&mut self) -> Option<RemoveInstanceReply> {
        self.standby.take_remove_reply()
    }

    pub fn delete_stage(&self, id: EntityId) -> Option<StandbyDeleteStage> {
        self.standby.delete_stage(id)
    }

    pub fn delete_registrations(&self) -> impl Iterator<Item = &AddInstance> {
        self.standby.delete_registrations()
    }

    pub fn delete_closes(&self) -> impl Iterator<Item = (AddInstance, NativeProxyFlags)> + '_ {
        self.standby.delete_closes()
    }

    pub fn delete_close_reply(&mut self, reply: &CloseCompletion) -> Result<Disposition> {
        self.standby.delete_close_reply(reply)
    }
}
