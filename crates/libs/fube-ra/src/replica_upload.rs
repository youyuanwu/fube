//! Per-manager initial discovery and per-replica report scheduling.
//! This is independent of live generation/LFUM uploads and terminal FM stages.
use super::*;
use std::collections::BTreeSet;

#[path = "standby.rs"]
mod standby;
pub(super) use standby::{admit_idles, encode_live_members, valid_idle, PairBinding, PairRecovery};
pub use standby::{
    ActivationWork, MixedDiscovery, StandbyBuildAction, StandbyDelete, StandbyDeleteStage,
    StandbyDiscovery, StandbyLoad, StandbyPrimaryAction, StandbyRebuildAction, StandbyRegistration,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaUploadStatus {
    AwaitingNodeUpAck,
    Pending { replicas: usize },
    Complete,
}

/// Exclusive pre-Hosting exchange. The native registration and all reports
/// belong to the same executor, manager and configured generation.
pub struct InitialDiscovery<'a> {
    executor: &'a mut Executor,
    source: NodeInstance,
    header: GenerationHeader,
    registration: NodeUp,
}

impl InitialDiscovery<'_> {
    pub fn registration(&self) -> Result<&NodeUp> {
        let shared = &self.executor.shared;
        let view = lock(&shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if shared.admit_reporting(&self.source, &self.header, &view)? != FmAdmission::Admitted {
            return Err(Failure::Admission("stale initial registration"));
        }
        Ok(&self.registration)
    }

    pub fn accept_node_up_ack(
        &self,
        ack: &NodeUpAck,
        header: &GenerationHeader,
    ) -> Result<Disposition> {
        if header != &self.header {
            return Err(Failure::Admission("foreign NodeUpAck generation"));
        }
        self.executor.process_node_up_ack(
            &self.source,
            header,
            ack,
            &self.registration.node.version,
        )
    }

    pub fn submit_reply(&self, body: ReplicaUp, header: GenerationHeader) -> Result<Ticket> {
        if header != self.header {
            return Err(Failure::Admission(
                "foreign initial ReplicaUpReply generation",
            ));
        }
        let mut view = lock(&self.executor.shared.view);
        self.executor
            .submit_upload_reply(&mut view, body, self.source.clone(), header)
    }

    /// None means that the final ACK has committed. A pending reply group
    /// must be joined through its original ticket before polling again.
    pub fn next_report_in(&self) -> Result<Option<Duration>> {
        let shared = &self.executor.shared;
        let view = lock(&shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if shared.admit_reporting(&self.source, &self.header, &view)? != FmAdmission::Admitted {
            return Err(Failure::Admission("initial discovery generation changed"));
        }
        let upload = view
            .uploads
            .get(self.header.owner())
            .ok_or(Failure::Admission("missing NodeUpAck"))?;
        if upload.reply.is_some() {
            return Err(Failure::Capacity);
        }
        if upload.complete {
            return Ok(None);
        }
        let ticks = upload.delay(shared.notification_clock.now_ticks(), &shared.config);
        Ok(Some(
            Duration::from_secs(ticks / 10_000_000)
                + Duration::from_nanos(ticks % 10_000_000 * 100),
        ))
    }

    pub fn take_report(&self, max_bytes: usize) -> Result<Option<ReplicaUp>> {
        self.executor
            .take_initial_replica_up_bounded(self.header.owner(), max_bytes)
    }

    /// A processed-list ACK can commit a separate Remove/Delete reply.
    /// Leave it with the executor until the original write succeeds.
    pub fn pending_effect(&self) -> Option<Dispatched> {
        lock(&self.executor.shared.view).effects.front().cloned()
    }

    pub fn effect_written(&self, operation: u64) -> Result<()> {
        let mut view = lock(&self.executor.shared.view);
        if view
            .effects
            .front()
            .is_none_or(|e| e.operation != operation)
        {
            return Err(Failure::Admission("unexpected startup effect completion"));
        }
        view.effects.pop_front();
        view.stats.effects = view.effects.len();
        Ok(())
    }
}

struct ReplyGroup {
    remaining: usize,
    last: bool,
    outcome: Result<Disposition>,
}

#[derive(Default)]
pub(super) struct InitialUploads {
    fm: Option<PendingUpload>,
    fmm: Option<PendingUpload>,
}

impl InitialUploads {
    pub(super) fn get(&self, owner: Owner) -> Option<&PendingUpload> {
        match owner {
            Owner::Fm => self.fm.as_ref(),
            Owner::Fmm => self.fmm.as_ref(),
        }
    }

    pub(super) fn slot_mut(&mut self, owner: Owner) -> &mut Option<PendingUpload> {
        match owner {
            Owner::Fm => &mut self.fm,
            Owner::Fmm => &mut self.fmm,
        }
    }

    pub(super) fn pending(&self, entity: &EntityId) -> bool {
        let owner = if *entity == FM_SERVICE_ID {
            Owner::Fmm
        } else {
            Owner::Fm
        };
        self.get(owner).is_some_and(|upload| upload.pending(entity))
    }

    fn other_reply_jobs(&self, owner: Owner) -> usize {
        let other = match owner {
            Owner::Fm => Owner::Fmm,
            Owner::Fmm => Owner::Fm,
        };
        self.get(other)
            .and_then(|upload| upload.reply.as_ref())
            .map_or(0, |group| group.remaining)
    }
}

impl View {
    fn startup_started(&self, owner: Owner) -> bool {
        match owner {
            Owner::Fm => self.activation_seeded || self.node.activation.sequence >= 0,
            Owner::Fmm => self.uploads.fmm.is_some(),
        }
    }
}

pub(super) struct PendingUpload {
    owner: Owner,
    source: NodeInstance,
    // A deferred reopen is pending without a report. Conversely, an Up
    // report can remain outstanding after the initial Down was acknowledged.
    pending: BTreeSet<EntityId>,
    sent: BTreeMap<EntityId, Option<i64>>,
    last_batch: Option<i64>,
    last_timer: i64,
    final_sent: bool,
    complete: bool,
    reply: Option<ReplyGroup>,
}

impl PendingUpload {
    fn new(owner: Owner, source: NodeInstance, pending: BTreeSet<EntityId>, now: i64) -> Self {
        Self {
            owner,
            source,
            pending,
            sent: BTreeMap::new(),
            last_batch: None,
            last_timer: now,
            final_sent: false,
            complete: false,
            reply: None,
        }
    }

    fn delay(&self, now: i64, config: &NativeConfig) -> u64 {
        let remaining = |then: i64, property| {
            then.saturating_add(config.node(property).max(1))
                .saturating_sub(now)
                .max(0) as u64
        };
        let Some(last) = self.last_batch else {
            return 0;
        };
        if self.sent.is_empty() {
            return remaining(
                self.last_timer,
                NodeProperty::LastReplicaUpTimerIntervalTicks,
            );
        }
        let next = self
            .sent
            .values()
            .map(|sent| {
                sent.map_or(0, |then| {
                    remaining(then, NodeProperty::FmMessageRetryIntervalTicks)
                })
            })
            .min()
            .unwrap();
        next.max(remaining(
            last,
            NodeProperty::PerNodeMinimumIntervalBetweenMessageToFmTicks,
        ))
    }

    pub(super) fn status(&self) -> ReplicaUploadStatus {
        if self.complete {
            ReplicaUploadStatus::Complete
        } else {
            ReplicaUploadStatus::Pending {
                replicas: self.pending.len(),
            }
        }
    }

    pub(super) fn pending(&self, entity: &EntityId) -> bool {
        self.pending.contains(entity)
    }

    pub(super) fn handles(&self, body: &ReplicaUp) -> bool {
        body.last
            || body
                .replicas
                .0
                .iter()
                .chain(&body.dropped.0)
                .any(|info| self.pending(&info.unit.id.guid.0))
    }

    pub(super) fn finish(
        &mut self,
        entity: EntityId,
        result: Result<Disposition>,
        open: bool,
    ) -> Option<Result<Disposition>> {
        let group = self.reply.as_mut().expect("owned ReplicaUpReply group");
        if result == Ok(Disposition::Applied) {
            self.sent.remove(&entity);
            self.pending.remove(&entity);
        } else if group.outcome.is_ok() {
            group.outcome = result;
        }
        group.remaining -= 1;
        if group.remaining != 0 {
            return None;
        }
        let group = self.reply.take().unwrap();
        // ReconfigurationAgent.cpp:3287-3323: consume IsLast only after BOTH
        // lists have finished, not when the last item happens to be enqueued.
        if group.last && group.outcome == Ok(Disposition::Applied) && open {
            self.complete = self.final_sent && self.pending.is_empty();
        }
        Some(group.outcome)
    }
}

impl Executor {
    /// Capture NodeUp before submitting registration on the configured link.
    /// No other executor handle may enqueue work or drain effects mid-exchange.
    pub fn initial_discovery(
        &mut self,
        local: &NodeInstance,
        source: &NodeInstance,
        header: &GenerationHeader,
        node: NodeDescription,
    ) -> Result<InitialDiscovery<'_>> {
        if self.sender.strong_count() != 1 || local != &self.shared.local_node {
            return Err(Failure::Admission(
                "initial discovery requires the exclusive local RA",
            ));
        }
        let view = lock(&self.shared.view);
        if !view.accepting || !self.shared.node_open {
            return Err(Failure::Closed);
        }
        let owner = header.owner();
        if self.shared.admit_reporting(source, header, &view)? != FmAdmission::Admitted
            || view.startup_started(owner)
        {
            return Err(Failure::Admission("stale or duplicate initial discovery"));
        }
        // This exclusive exchange drains effects, including any Delete replies.
        if view.stats.outstanding != 0 {
            return Err(Failure::Capacity);
        }
        self.startup_entities(&view, owner)?;
        // NodeUpOperationFactory::AddClosedFailoverUnitFromLfumLoad marks
        // presence even for deleted records, but adds no open package.
        let any_replica_found = view.entities.iter().any(|(id, entry)| {
            entry.committed.is_some() && (owner == Owner::Fmm || *id != FM_SERVICE_ID)
        });
        drop(view);
        Ok(InitialDiscovery {
            executor: self,
            source: source.clone(),
            header: header.clone(),
            registration: NodeUp {
                node,
                any_replica_found,
                ..NodeUp::default()
            },
        })
    }

    pub fn replica_upload_status(&self) -> ReplicaUploadStatus {
        self.replica_upload_status_for(Owner::Fm)
    }

    pub fn replica_upload_status_for(&self, owner: Owner) -> ReplicaUploadStatus {
        lock(&self.shared.view).uploads.get(owner).map_or(
            ReplicaUploadStatus::AwaitingNodeUpAck,
            PendingUpload::status,
        )
    }

    /// Process the selected manager's acknowledgment. Closed FTs need only
    /// in-memory upload registration, so one quiescent publication suffices.
    /// Retry Capacity after accepted FT work drains. This does not reload a store.
    pub fn process_node_up_ack(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
        body: &NodeUpAck,
        version: &FabricVersionInstance,
    ) -> Result<Disposition> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        let owner = header.owner();
        if self.shared.admit_reporting(source, header, &view)? == FmAdmission::Stale {
            return Ok(Disposition::IgnoredStale);
        }
        if !self.shared.node_open {
            return Ok(Disposition::IgnoredNotReady);
        }
        if view.startup_started(owner) {
            return Ok(Disposition::IgnoredStale);
        }
        if body.activation_sequence < 0
            || (owner == Owner::Fm && &body.version != version)
            || !body.upgrades.0.is_empty()
        {
            return Err(Failure::Unsupported(
                "NodeUpAck version, upgrade or sequence",
            ));
        }
        let pending = self.startup_entities(&view, owner)?;
        let generations = view.generations_mut(owner);
        generations.receive = header.number.clone();
        generations.send = header.number.clone();
        if generations.proposed.older_than(&header.number) {
            generations.proposed = header.number.clone();
        }
        view.node.node_up_ack(
            owner,
            NodeActivationInfo {
                activated: body.activated,
                sequence: body.activation_sequence,
            },
        );
        if owner == Owner::Fm {
            view.activation_seeded = true;
        }
        let mut upload = PendingUpload::new(
            owner,
            source.clone(),
            pending,
            self.shared.notification_clock.now_ticks(),
        );
        upload
            .sent
            .extend(upload.pending.iter().map(|&id| (id, None)));
        *view.uploads.slot_mut(owner) = Some(upload);
        Ok(Disposition::Applied)
    }

    fn startup_entities(&self, view: &View, owner: Owner) -> Result<BTreeSet<EntityId>> {
        if self.shared.fabric_upgrading {
            return Err(Failure::Unsupported("startup during fabric upgrade"));
        }
        // Only the other manager's validated initial reply jobs are known
        // to touch a disjoint set of closed FTs. Never skip private creation.
        if view.stats.outstanding != view.uploads.other_reply_jobs(owner)
            || !view.effects.is_empty()
            || view.lfum.values().any(|snapshot| snapshot.owner == owner)
            || match owner {
                Owner::Fm => view.generations.upload_pending,
                Owner::Fmm => view.fmm_generations.upload_pending,
            }
        {
            return Err(Failure::Capacity);
        }
        let mut pending = BTreeSet::new();
        for (&id, snapshot) in &view.entities {
            let Some(state) = &snapshot.committed else {
                continue;
            };
            if id == FM_SERVICE_ID && self.shared.fmm_source.is_none() {
                return Err(Failure::Unsupported(
                    "FM-service startup requires FMM support",
                ));
            }
            if (id == FM_SERVICE_ID) != (owner == Owner::Fmm) {
                continue;
            }
            if state.phase != Phase::Closed || state.body.service.persisted {
                return Err(Failure::Unsupported(
                    "startup requires closed volatile replicas",
                ));
            }
            if !state.local_deleted {
                if state.body.service.stateful
                    && !state.fm_primary
                    && !state.peer_terminal_report()
                    && state.recovered_secondary.is_none()
                {
                    return Err(Failure::Unsupported("unowned stateful startup report"));
                }
                pending.insert(id);
            }
        }
        Ok(pending)
    }

    /// Take one due initial report. The caller owns delivery, not completion:
    /// a lost report remains eligible for retry until a committed reply.
    pub fn take_initial_replica_up(&self) -> Result<Option<ReplicaUp>> {
        self.take_initial_replica_up_for(Owner::Fm)
    }

    pub fn take_initial_replica_up_for(&self, owner: Owner) -> Result<Option<ReplicaUp>> {
        self.take_initial_replica_up_bounded(owner, self.shared.settings.max_command_bytes)
    }

    fn take_initial_replica_up_bounded(
        &self,
        owner: Owner,
        max_bytes: usize,
    ) -> Result<Option<ReplicaUp>> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        let View {
            uploads, entities, ..
        } = &mut *view;
        let Some(upload) = uploads.slot_mut(owner) else {
            return Ok(None);
        };
        if upload.complete || upload.reply.is_some() {
            return Ok(None);
        }
        if owner == Owner::Fm && self.shared.fm_authority.source() != upload.source {
            return Err(Failure::Admission("initial upload owner changed"));
        }
        upload.take_report(
            self.shared.notification_clock.now_ticks(),
            &self.shared.config,
            &self.shared.settings,
            max_bytes,
            |id| lifecycle::report(entities[&id].committed.as_ref().unwrap()),
        )
    }
}

impl PendingUpload {
    fn take_report(
        &mut self,
        now: i64,
        config: &NativeConfig,
        settings: &Settings,
        max_bytes: usize,
        compose: impl Fn(EntityId) -> ReplicaUp,
    ) -> Result<Option<ReplicaUp>> {
        if self.sent.is_empty() && (self.complete || !self.pending.is_empty()) {
            return Ok(None);
        }
        let due = |then, property| now.saturating_sub(then) >= config.node(property).max(1);
        let mut body = ReplicaUp {
            from_fmm: self.owner == Owner::Fmm,
            ..ReplicaUp::default()
        };
        let waiting = self.delay(now, config) != 0;
        // The last-upload timer is independent of per-replica retry. A late
        // Down ACK can empty the initial set while a newer Up is waiting.
        if waiting
            && (self.complete
                || !self.pending.is_empty()
                || !due(
                    self.last_timer,
                    NodeProperty::LastReplicaUpTimerIntervalTicks,
                ))
        {
            return Ok(None);
        }
        if self.sent.is_empty() || waiting {
            body.last = true;
            if encoded(&body)?.len() > max_bytes {
                return Err(Failure::Capacity);
            }
            self.last_timer = now;
        } else {
            let limit = (config
                .node(NodeProperty::MaxNumberOfReplicasInMessageToFm)
                .max(1) as usize)
                .min(settings.max_outstanding)
                .min(settings.max_effects);
            // Unsent entries precede retries even if the caller polls slowly.
            let mut ready: Vec<_> = self
                .sent
                .iter()
                .filter(|(_, sent)| {
                    sent.is_none_or(|then| due(then, NodeProperty::FmMessageRetryIntervalTicks))
                })
                .collect();
            ready.sort_by_key(|(_, sent)| **sent);
            let mut wire_bound = 0;
            for (&id, _) in ready.into_iter().take(limit) {
                let mut single = compose(id);
                single.from_fmm = body.from_fmm;
                // Budget a full echoed reply as individual serialized FT jobs.
                // The sum of single-entry messages bounds the combined body.
                wire_bound += encoded(&single)?.len();
                let count = body.replicas.0.len() + body.dropped.0.len();
                let queued = wire_bound + (count + 1) * SUBMISSION_OVERHEAD;
                if wire_bound > settings.max_command_bytes.min(max_bytes)
                    || queued > settings.max_queued_bytes
                {
                    if count == 0 {
                        return Err(Failure::Capacity);
                    }
                    break;
                }
                body.replicas.0.append(&mut single.replicas.0);
                body.dropped.0.append(&mut single.dropped.0);
            }
            if body.replicas.0.is_empty() && body.dropped.0.is_empty() {
                return Ok(None);
            }
        }
        // PendingReplicaUploadState::IsLastReplicaUpMessage tests whether the
        // batch covers the entire pending set, not whether the scan ended.
        let mut covered = 0;
        for info in body.replicas.0.iter().chain(&body.dropped.0) {
            let id = info.unit.id.guid.0;
            covered += usize::from(self.pending.contains(&id));
            self.sent.insert(id, Some(now));
        }
        body.last = !self.complete && covered == self.pending.len();
        self.last_batch = Some(now);
        self.final_sent |= body.last;
        Ok(Some(body))
    }
}

impl Executor {
    pub(super) fn submit_upload_reply(
        &self,
        view: &mut View,
        body: ReplicaUp,
        source: NodeInstance,
        generation: GenerationHeader,
    ) -> Result<Ticket> {
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if body.from_fmm != generation.for_fm_replica {
            return Err(Failure::Admission("ReplicaUpReply owner mismatch"));
        }
        let owner = generation.owner();
        let admission = self.shared.admit_reporting(&source, &generation, view)?;
        let upload = view
            .uploads
            .slot_mut(owner)
            .as_mut()
            .ok_or(Failure::Admission("ReplicaUpReply before NodeUpAck"))?;
        if source != upload.source {
            return Err(Failure::Admission("initial upload owner changed"));
        }
        if admission == FmAdmission::Stale || upload.complete {
            return completed(view, Disposition::IgnoredStale);
        }
        if upload.reply.is_some() {
            return Err(Failure::Capacity);
        }
        let settings = &self.shared.settings;
        if body.replicas.0.len() + body.dropped.0.len() > settings.max_entities
            || encoded(&body)?.len() > settings.max_command_bytes
        {
            return Err(Failure::Capacity);
        }
        let mut seen = BTreeSet::new();
        let mut jobs = Vec::new();
        let mut charge = 0;
        for (dropped, entries) in [(false, body.replicas.0), (true, body.dropped.0)] {
            for info in entries {
                let id = info.unit.id.guid.0;
                if (id == FM_SERVICE_ID) != body.from_fmm {
                    return Err(Failure::Admission(
                        "ReplicaUpReply contains another manager's FT",
                    ));
                }
                if !seen.insert(id) {
                    return Err(Failure::Admission("duplicate FT in ReplicaUpReply"));
                }
                let [local] = info.replicas.0.as_slice() else {
                    return Err(Failure::Unsupported("one local replica per closed FT"));
                };
                if !matches!(upload.sent.get(&id), Some(Some(_))) {
                    continue;
                }
                let current = view.entities[&id].committed.as_ref().unwrap();
                let replica = &local.description;
                let expected = &current.body.replica;
                if replica.node != expected.node
                    || replica.id != expected.id
                    || replica.instance != expected.instance
                    || replica.up
                    || replica.state != NativeReplicaState::Dropped
                    || info.unit != current.body.unit
                    || (current.body.service.stateful
                        && (replica != &lifecycle::dropped_description(current)
                            || local.intermediate_role != NativeReplicaRole::None
                            || info.intermediate != Epoch::default()
                            || info.report_from_primary
                            || info.local_deleted))
                {
                    continue;
                }
                let mut single = ReplicaUp {
                    from_fmm: body.from_fmm,
                    ..ReplicaUp::default()
                };
                if dropped {
                    single.dropped.0.push(info);
                } else {
                    single.replicas.0.push(info);
                }
                let bytes = encoded(&single)?.into_boxed_slice();
                charge += bytes.len() + SUBMISSION_OVERHEAD;
                jobs.push((id, bytes));
            }
        }
        if jobs.is_empty() {
            if body.last && upload.final_sent && upload.pending.is_empty() && seen.is_empty() {
                let ticket = completed(view, Disposition::Applied)?;
                view.uploads.slot_mut(owner).as_mut().unwrap().complete = true;
                return Ok(ticket);
            }
            return completed(view, Disposition::IgnoredStale);
        }

        // Reserve the whole group before publishing any job. Closed Delete
        // can emit one semantic reply; ForceDelete emits none.
        let count = jobs.len();
        if view.stats.outstanding + count > settings.max_outstanding
            || view.stats.queued_bytes + charge > settings.max_queued_bytes
            || view.effects.len() + view.reserved_effects + count > settings.max_effects
            || view.stats.accepted.checked_add(count as u64).is_none()
        {
            return Err(Failure::Capacity);
        }
        let permits = self.sender.try_reserve_many(count).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Failure::Capacity,
            mpsc::error::TrySendError::Closed(_) => Failure::Closed,
        })?;
        let (result, receiver) = watch::channel(Status::Pending);
        let id = view.stats.accepted + 1;
        upload.reply = Some(ReplyGroup {
            remaining: count,
            last: body.last,
            outcome: Ok(Disposition::Applied),
        });
        for (permit, (entity, bytes)) in permits.zip(jobs) {
            view.stats.accepted += 1;
            permit.send(Submission {
                id: view.stats.accepted,
                entity,
                kind: Kind::ReplicaUpReply {
                    source: source.clone(),
                    generation: generation.clone(),
                    initial: true,
                },
                charge: bytes.len() + SUBMISSION_OVERHEAD,
                bytes,
                reserved_effects: 1,
                result: result.clone(),
            });
        }
        view.stats.outstanding += count;
        view.stats.queued_bytes += charge;
        view.reserved_effects += count;
        Ok(Ticket { id, receiver })
    }
}

fn encoded(body: &ReplicaUp) -> Result<Vec<u8>> {
    to_vec(body).map_err(|_| Failure::Admission("invalid ReplicaUp shape"))
}
