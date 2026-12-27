//! Ordinary-FM initial discovery for committed, closed volatile FTs.
//! This is independent of live generation/LFUM uploads and terminal FM stages.
use super::*;
use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaUploadStatus {
    AwaitingNodeUpAck,
    Pending { replicas: usize },
    Complete,
}

struct ReplyGroup {
    remaining: usize,
    last: bool,
    outcome: Result<Disposition>,
}

pub(super) struct PendingUpload {
    source: NodeInstance,
    sent: BTreeMap<EntityId, Option<i64>>,
    last_batch: Option<i64>,
    last_timer: i64,
    final_sent: bool,
    complete: bool,
    reply: Option<ReplyGroup>,
}

impl PendingUpload {
    pub(super) fn status(&self) -> ReplicaUploadStatus {
        if self.complete {
            ReplicaUploadStatus::Complete
        } else {
            ReplicaUploadStatus::Pending {
                replicas: self.sent.len(),
            }
        }
    }

    pub(super) fn pending(&self, entity: &EntityId) -> bool {
        self.sent.contains_key(entity)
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
            self.complete = self.final_sent && self.sent.is_empty();
        }
        Some(group.outcome)
    }
}

impl Executor {
    pub fn replica_upload_status(&self) -> ReplicaUploadStatus {
        lock(&self.shared.view).initial_upload.as_ref().map_or(
            ReplicaUploadStatus::AwaitingNodeUpAck,
            PendingUpload::status,
        )
    }

    /// Process the initial ordinary-FM acknowledgment. Closed FTs need only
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
        if self.shared.admit_fm(source, header, &view.generations)? == FmAdmission::Stale {
            return Ok(Disposition::IgnoredStale);
        }
        if !self.shared.node_open {
            return Ok(Disposition::IgnoredNotReady);
        }
        if view.activation_seeded || view.node.activation.sequence >= 0 {
            return Ok(Disposition::IgnoredStale);
        }
        if self.shared.fabric_upgrading
            || body.activation_sequence < 0
            || &body.version != version
            || !body.upgrades.0.is_empty()
        {
            return Err(Failure::Unsupported(
                "NodeUpAck version, upgrade or sequence",
            ));
        }
        if view.stats.outstanding != 0
            || !view.effects.is_empty()
            || !view.lfum.is_empty()
            || view.generations.upload_pending
        {
            return Err(Failure::Capacity);
        }
        let mut sent = BTreeMap::new();
        for (&id, snapshot) in &view.entities {
            let Some(state) = &snapshot.committed else {
                continue;
            };
            if state.phase != Phase::Closed || state.body.service.persisted {
                return Err(Failure::Unsupported(
                    "startup requires closed volatile replicas",
                ));
            }
            if !state.local_deleted {
                if id == FM_SERVICE_ID {
                    return Err(Failure::Unsupported(
                        "FM-service startup requires FMM support",
                    ));
                }
                if state.body.service.stateful && !state.fm_primary && !state.peer_terminal_report()
                {
                    return Err(Failure::Unsupported("unowned stateful startup report"));
                }
                sent.insert(id, None);
            }
        }
        view.generations.receive = header.number.clone();
        view.generations.send = header.number.clone();
        if view.generations.proposed.older_than(&header.number) {
            view.generations.proposed = header.number.clone();
        }
        view.node.activation = NodeActivationInfo {
            activated: body.activated,
            sequence: body.activation_sequence,
        };
        view.activation_seeded = true;
        view.initial_upload = Some(PendingUpload {
            source: source.clone(),
            sent,
            last_batch: None,
            last_timer: self.shared.notification_clock.now_ticks(),
            final_sent: false,
            complete: false,
            reply: None,
        });
        Ok(Disposition::Applied)
    }

    /// Take one due initial report. The caller owns delivery, not completion:
    /// a lost report remains eligible for retry until a committed reply.
    pub fn take_initial_replica_up(&self) -> Result<Option<ReplicaUp>> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        let View {
            initial_upload,
            entities,
            ..
        } = &mut *view;
        let Some(upload) = initial_upload else {
            return Ok(None);
        };
        if upload.complete || upload.reply.is_some() {
            return Ok(None);
        }
        if self.shared.fm_authority.source() != upload.source {
            return Err(Failure::Admission("initial upload owner changed"));
        }
        let now = self.shared.notification_clock.now_ticks();
        let config = &self.shared.config;
        let due = |then, property| now.saturating_sub(then) >= config.node(property).max(1);
        let mut body = ReplicaUp::default();
        if upload.sent.is_empty() {
            if upload.last_batch.is_some()
                && !due(
                    upload.last_timer,
                    NodeProperty::LastReplicaUpTimerIntervalTicks,
                )
            {
                return Ok(None);
            }
            upload.last_timer = now;
        } else {
            if upload.last_batch.is_some_and(|then| {
                !due(
                    then,
                    NodeProperty::PerNodeMinimumIntervalBetweenMessageToFmTicks,
                )
            }) {
                return Ok(None);
            }
            let settings = &self.shared.settings;
            let limit = (config
                .node(NodeProperty::MaxNumberOfReplicasInMessageToFm)
                .max(1) as usize)
                .min(settings.max_outstanding)
                .min(settings.max_effects);
            // Unsent entries precede retries even if the caller polls slowly.
            let mut ready: Vec<_> = upload
                .sent
                .iter()
                .filter(|(_, sent)| {
                    sent.is_none_or(|then| due(then, NodeProperty::FmMessageRetryIntervalTicks))
                })
                .collect();
            ready.sort_by_key(|(_, sent)| **sent);
            let mut wire_bound = 0;
            for (&id, _) in ready.into_iter().take(limit) {
                let state = entities[&id].committed.as_ref().unwrap();
                let mut single = lifecycle::report(state);
                // Budget a full echoed reply as individual serialized FT jobs.
                // The sum of single-entry messages bounds the combined body.
                wire_bound += encoded(&single)?.len();
                let queued = wire_bound + (body.dropped.0.len() + 1) * SUBMISSION_OVERHEAD;
                if wire_bound > settings.max_command_bytes || queued > settings.max_queued_bytes {
                    if body.dropped.0.is_empty() {
                        return Err(Failure::Capacity);
                    }
                    break;
                }
                body.dropped.0.append(&mut single.dropped.0);
            }
            if body.dropped.0.is_empty() {
                return Ok(None);
            }
        }
        // PendingReplicaUploadState::IsLastReplicaUpMessage tests whether the
        // batch covers the entire pending set, not whether the scan ended.
        body.last = body.dropped.0.len() == upload.sent.len();
        for info in &body.dropped.0 {
            upload.sent.insert(info.unit.id.guid.0, Some(now));
        }
        upload.last_batch = Some(now);
        upload.final_sent |= body.last;
        Ok(Some(body))
    }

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
        if body.from_fmm {
            return Err(Failure::Unsupported("FMM replica upload is gated"));
        }
        let admission = self
            .shared
            .admit_fm(&source, &generation, &view.generations)?;
        let upload = view.initial_upload.as_mut().unwrap();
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
                {
                    continue;
                }
                let mut single = ReplicaUp::default();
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
            if body.last && upload.final_sent && upload.sent.is_empty() && seen.is_empty() {
                let ticket = completed(view, Disposition::Applied)?;
                view.initial_upload.as_mut().unwrap().complete = true;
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

fn completed(view: &mut View, disposition: Disposition) -> Result<Ticket> {
    let id = view
        .stats
        .accepted
        .checked_add(1)
        .ok_or(Failure::Capacity)?;
    view.stats.accepted = id;
    view.stats.succeeded += 1;
    let (_, receiver) = watch::channel(Status::Complete(Ok(disposition)));
    Ok(Ticket { id, receiver })
}

fn encoded(body: &ReplicaUp) -> Result<Vec<u8>> {
    to_vec(body).map_err(|_| Failure::Admission("invalid ReplicaUp shape"))
}
