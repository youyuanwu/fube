//! Post-load RA state machine for persisted singleton StandBy replicas.
//! Inputs are committed load fixups and trusted completion events, not a disk
//! loader, a RAP implementation or a path to serving authority.
use super::*;

#[path = "mixed.rs"]
mod mixed;
pub use mixed::MixedDiscovery;
#[path = "standby_delete.rs"]
mod delete;
pub use delete::{StandbyDelete, StandbyDeleteStage};

enum Reopen {
    Down,
    Proposed,
    Writing(store::Operation),
    Fenced,
    Opening,
    Open,
}

/// NodeActivateReply acknowledges the request, not the listed store updates.
#[derive(Debug, PartialEq, Eq)]
pub struct ActivationWork {
    pub reply: NodeActivateReply,
    pub updates: Vec<EntityId>,
}

struct Standby {
    key: RecordId,
    body: AddInstance,
    down_instance: i64,
    reopen: Reopen,
    down_sent: bool,
    delete: delete::State,
}

impl Standby {
    fn proposal(&self) -> AddInstance {
        let mut next = self.body.clone();
        next.replica.instance = self.down_instance + 1;
        next.replica.up = true;
        next
    }

    fn report(&self) -> ReplicaUp {
        let mut replica = self.body.replica.clone();
        // FailoverUnit::TryGetConfigurationInternal reports the pre-reopen
        // lifetime until the open actually succeeds, even after increment.
        if !matches!(self.reopen, Reopen::Open) {
            replica.instance = self.down_instance;
            replica.up = false;
        }
        replica.first_lsn = -1;
        replica.last_lsn = -1;
        let mut info = FailoverUnitInfo {
            service: self.body.service.clone(),
            unit: self.body.unit.clone(),
            ..Default::default()
        };
        info.replicas.0.push(ReplicaInfo {
            description: replica,
            intermediate_role: NativeReplicaRole::None,
        });
        let mut report = ReplicaUp::default();
        report.replicas.0.push(info);
        report
    }
}

/// Ordinary-FM reporting model. The caller serializes events and supplies
/// monotonic 100 ns ticks. This model never starts a host or enables access.
pub struct StandbyDiscovery {
    local: NodeInstance,
    registration: NodeUp,
    owner: FmSession,
    units: BTreeMap<EntityId, Standby>,
    store: Arc<dyn KeyValueStore>,
    settings: Settings,
    config: NativeConfig,
    upload: Option<PendingUpload>,
    deferred_since: Option<i64>,
    activation: Option<NodeActivationInfo>,
    drop_group: Option<delete::DropGroup>,
}

impl StandbyDiscovery {
    /// Accept only post-fixup Down replicas bound to this node incarnation.
    /// No saved role, endpoint, LSN or registration is restored as authority.
    pub fn new(
        local: &NodeInstance,
        owner: FmSession,
        node: NodeDescription,
        store: Arc<dyn KeyValueStore>,
        records: Vec<(RecordId, AddInstance)>,
        settings: Settings,
    ) -> Result<Self> {
        settings.validate()?;
        if records.len() > settings.max_entities {
            return Err(Failure::Capacity);
        }
        let mut registration = NodeUp {
            node,
            any_replica_found: !records.is_empty(),
            ..Default::default()
        };
        let mut units = BTreeMap::new();
        let mut bytes = 0;
        let mut keys = BTreeSet::new();
        for (key, mut body) in records {
            let id = body.unit.id.guid.0;
            let replica = &mut body.replica;
            if id == FM_SERVICE_ID
                || body.unit.id != body.unit.consistency.id
                || !body.service.stateful
                || !body.service.persisted
                || body.service.group
                || body.service.target != 1
                || body.service.minimum != 1
                || replica.current_role != NativeReplicaRole::Primary
                || replica.previous_role != NativeReplicaRole::None
                || replica.up
                || replica.state != NativeReplicaState::StandBy
                || &replica.node != local
                || replica.id < 0
                || replica.instance < 0
                || replica.instance == i64::MAX
                || units.contains_key(&id)
                || !keys.insert(key.clone())
            {
                return Err(Failure::Unsupported(
                    "expected unique local persisted Down StandBy",
                ));
            }
            replica.service_endpoint.clear();
            replica.replication_endpoint.clear();
            replica.first_lsn = -1;
            replica.last_lsn = -1;
            let size = to_vec(&body)
                .map_err(|_| Failure::Admission("invalid StandBy"))?
                .len();
            bytes += size + key.record_type.len() + key.id.len() + SUBMISSION_OVERHEAD;
            if size > settings.max_command_bytes || bytes > settings.max_queued_bytes {
                return Err(Failure::Capacity);
            }
            // NodeUpOperationFactory::AddServicePackage keeps the lowest
            // instance when an interrupted upgrade left mixed FT versions.
            let package = &body.service.service_type.package;
            let version = &body.replica.version;
            let packages = &mut registration.packages.0;
            if let Some(entry) = packages
                .iter_mut()
                .find(|p| notification::compare_packages(&p.package, package).is_eq())
            {
                if version.instance < entry.version.instance {
                    entry.package = package.clone();
                    entry.version = version.clone();
                }
            } else {
                packages.push(ServicePackageInfo {
                    package: package.clone(),
                    version: version.clone(),
                });
            }
            units.insert(
                id,
                Standby {
                    key,
                    down_instance: body.replica.instance,
                    body,
                    reopen: Reopen::Down,
                    down_sent: false,
                    delete: delete::State::default(),
                },
            );
        }
        Ok(Self {
            local: local.clone(),
            registration,
            owner,
            units,
            store,
            config: NativeConfig::new(&settings),
            settings,
            upload: None,
            deferred_since: None,
            activation: None,
            drop_group: None,
        })
    }

    pub fn registration(&self) -> &NodeUp {
        &self.registration
    }

    pub fn config(&self) -> &NativeConfig {
        &self.config
    }

    /// NodeUpAck processing ends after all instance updates commit. Neither
    /// this barrier nor the later final ACK establishes application access.
    pub fn activation(&self) -> Option<NodeActivationInfo> {
        self.activation.filter(|_| self.upload.is_some())
    }

    fn admit(&self, source: &NodeInstance, header: &GenerationHeader) -> Result<()> {
        if header.for_fm_replica
            || &self.owner.source != source
            || self.owner.generation != header.number
        {
            return Err(Failure::Admission(
                "foreign StandBy discovery owner or generation",
            ));
        }
        Ok(())
    }

    /// Return the FTs requiring a durable increment, not permission to send
    /// a StatefulServiceReopen request.
    pub fn node_up_ack(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        ack: &NodeUpAck,
        now: i64,
    ) -> Result<Vec<EntityId>> {
        self.admit(source, header)?;
        if self.activation.is_some() {
            return Err(Failure::Admission("duplicate NodeUpAck"));
        }
        if ack.activation_sequence < 0
            || ack.version != self.registration.node.version
            || !ack.upgrades.0.is_empty()
        {
            return Err(Failure::Unsupported(
                "NodeUpAck version, upgrade or sequence",
            ));
        }
        self.activation = Some(NodeActivationInfo {
            activated: ack.activated,
            sequence: ack.activation_sequence,
        });
        let updates = self.propose_reopens(ack.activated);
        self.try_start_upload(now);
        Ok(updates)
    }

    /// Before owner readiness the native RA ignores activation entirely.
    /// Afterwards even a stale sequence gets an immediate correlated reply.
    pub fn node_activate(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &NodeActivateRequest,
    ) -> Result<Option<ActivationWork>> {
        self.admit(source, header)?;
        if request.from_fmm {
            return Err(Failure::Unsupported("FMM node control is gated"));
        }
        if self.upload.is_none() {
            return Ok(None);
        }
        if self.drop_group.is_some() {
            return Err(Failure::Capacity);
        }
        let accepted = self.activation.as_mut().unwrap().activate(request.sequence);
        Ok(Some(ActivationWork {
            reply: NodeActivationReply {
                sequence: request.sequence,
            },
            updates: self.propose_reopens(accepted),
        }))
    }

    fn propose_reopens(&mut self, activated: bool) -> Vec<EntityId> {
        let mut updates = Vec::new();
        if activated {
            for (&id, unit) in &mut self.units {
                if unit.delete.activate() {
                    continue;
                }
                if matches!(unit.reopen, Reopen::Down) {
                    unit.reopen = Reopen::Proposed;
                    updates.push(id);
                }
            }
        }
        updates
    }

    /// The store adapter supplies the durable record encoding for the proposed
    /// update. Dropping the returned observer cannot withdraw or reissue it.
    pub fn submit_reopen(
        &mut self,
        id: EntityId,
        encode: impl FnOnce(&AddInstance) -> Result<Vec<u8>>,
    ) -> Result<store::Operation> {
        let unit = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown reopen FT"))?;
        if unit.delete.started() || !matches!(unit.reopen, Reopen::Proposed) {
            return Err(Failure::Admission("no unsubmitted reopen update"));
        }
        let record = Record {
            key: unit.key.clone(),
            value: encode(&unit.proposal())?,
        };
        let operation = match self.store.submit(Request::Update(record)) {
            Ok(op) => op,
            Err(error) if error.kind == store::ErrorKind::Unknown => {
                unit.reopen = Reopen::Fenced;
                return Err(Failure::Unknown);
            }
            Err(error) => return Err(Failure::Store(error)),
        };
        unit.reopen = Reopen::Writing(operation.clone());
        Ok(operation)
    }

    /// Poll only the original operation. A definite veto permits retry; an
    /// unknown result retains the same owner until actual resolution.
    pub fn poll_reopen(&mut self, id: EntityId, now: i64) -> Result<Disposition> {
        let unit = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown reopen FT"))?;
        let operation = match &unit.reopen {
            Reopen::Writing(op) => op,
            Reopen::Fenced => return Err(Failure::Unknown),
            _ => return Ok(Disposition::IgnoredStale),
        };
        match operation.status() {
            store::Status::Pending => return Ok(Disposition::IgnoredPending),
            store::Status::Complete(Ok(output)) if *output == Output::Written => {}
            store::Status::Complete(Err(error)) if error.kind != store::ErrorKind::Unknown => {
                unit.reopen = Reopen::Proposed;
                return Err(Failure::Store(error));
            }
            _ => return Err(Failure::Unknown),
        }
        unit.body = unit.proposal();
        unit.reopen = Reopen::Opening;
        self.try_start_upload(now);
        Ok(Disposition::Applied)
    }

    fn try_start_upload(&mut self, now: i64) {
        // Activation after deactivated startup cannot reset upload membership,
        // the final ACK, or the original report timers.
        if self.upload.is_some() {
            return;
        }
        if self.units.values().any(|u| {
            matches!(
                u.reopen,
                Reopen::Proposed | Reopen::Writing(_) | Reopen::Fenced
            )
        }) {
            return;
        }
        let mut upload = PendingUpload::new(
            self.owner.source.clone(),
            self.units.keys().copied().collect(),
            now,
        );
        for (&id, unit) in &self.units {
            if matches!(unit.reopen, Reopen::Opening) {
                self.deferred_since = Some(now);
            } else {
                upload.sent.insert(id, None);
            }
        }
        self.upload = Some(upload);
    }

    /// Committed, still outstanding RAP reopen intents. Never ordinary Open.
    pub fn reopening(&self) -> impl Iterator<Item = &AddInstance> {
        self.units
            .values()
            .filter(|u| !u.delete.started() && matches!(u.reopen, Reopen::Opening))
            .map(|u| &u.body)
    }

    /// A successful reopen establishes StandBy, not Ready or Primary access.
    pub fn reopen_reply(&mut self, reply: &OpenCompletion) -> Result<Disposition> {
        let id = reply.unit.id.guid.0;
        let Some(unit) = self.units.get_mut(&id) else {
            return Ok(Disposition::IgnoredStale);
        };
        if unit.delete.committed.is_some() {
            return Ok(Disposition::IgnoredStale);
        }
        if unit.delete.started() {
            return Err(Failure::Capacity);
        }
        let replica = &reply.replica;
        let local = &mut unit.body.replica;
        if !matches!(unit.reopen, Reopen::Opening)
            || reply.unit != unit.body.unit
            || replica.node != local.node
            || replica.id != local.id
            || replica.instance != local.instance
        {
            return Ok(Disposition::IgnoredStale);
        }
        if reply.error != 0
            || !reply.flags.is_empty()
            || !replica.up
            || replica.state != NativeReplicaState::StandBy
            || replica.current_role != local.current_role
            || replica.previous_role != local.previous_role
        {
            return Err(Failure::Unsupported(
                "expected successful StandBy reopen reply",
            ));
        }
        if replica.replication_endpoint.len() > self.settings.max_command_bytes {
            return Err(Failure::Capacity);
        }
        local
            .replication_endpoint
            .clone_from(&replica.replication_endpoint);
        unit.reopen = Reopen::Open;
        if let Some(upload) = &mut self.upload {
            upload.sent.insert(id, None);
        }
        Ok(Disposition::Applied)
    }

    pub fn status(&self) -> ReplicaUploadStatus {
        self.upload.as_ref().map_or(
            ReplicaUploadStatus::AwaitingNodeUpAck,
            PendingUpload::status,
        )
    }

    /// Poll the native last-upload timer and FM report scheduler.
    pub fn take_report(&mut self, now: i64) -> Result<Option<ReplicaUp>> {
        self.take_combined_report(now, &BTreeMap::new())
    }

    fn take_combined_report(
        &mut self,
        now: i64,
        closed: &BTreeMap<EntityId, Snapshot>,
    ) -> Result<Option<ReplicaUp>> {
        if self.drop_group.is_some() {
            return Ok(None);
        }
        let Some(upload) = &mut self.upload else {
            return Ok(None);
        };
        if let Some(start) = self.deferred_since {
            let interval = self
                .config
                .node(NodeProperty::LastReplicaUpTimerIntervalTicks)
                .max(1);
            if now.saturating_sub(upload.last_timer) >= interval && !upload.pending.is_empty() {
                upload.last_timer = now;
                if now.saturating_sub(start)
                    > self
                        .config
                        .node(NodeProperty::ReopenSuccessWaitIntervalTicks)
                {
                    self.deferred_since = None;
                    for &id in &upload.pending {
                        upload.sent.entry(id).or_insert(None);
                    }
                }
            }
        }
        let body = upload.take_report(
            now,
            &self.config,
            &self.settings,
            self.settings.max_command_bytes,
            |id| match self.units.get(&id) {
                Some(unit) => unit.report(),
                None => lifecycle::report(closed[&id].committed.as_ref().unwrap()),
            },
        )?;
        if let Some(report) = &body {
            for info in &report.replicas.0 {
                if !info.replicas.0[0].description.up {
                    self.units.get_mut(&info.unit.id.guid.0).unwrap().down_sent = true;
                }
            }
        }
        Ok(body)
    }

    /// Applied means admission, not durable completion. Drive `delete_updates`
    /// through `submit_delete` and `poll_delete` for dropped-list instructions.
    pub fn replica_up_reply(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        reply: &ReplicaUp,
    ) -> Result<Disposition> {
        self.admit(source, header)?;
        let Some(upload) = &self.upload else {
            return Ok(Disposition::IgnoredNotReady);
        };
        if self.drop_group.is_some() {
            return Err(Failure::Capacity);
        }
        if reply.from_fmm {
            return Err(Failure::Unsupported("unsupported StandBy reply list"));
        }
        if reply.replicas.0.len() + reply.dropped.0.len() > self.settings.max_entities
            || encoded(reply)?.len() > self.settings.max_command_bytes
        {
            return Err(Failure::Capacity);
        }
        let drops = self.plan_drops(reply)?;
        let matched = self.match_standbys(reply.replicas.0.iter(), upload)?;
        let upload = self.upload.as_mut().unwrap();
        let mut applied = Self::apply_standbys(upload, matched);
        if !drops.is_empty() {
            self.begin_drops(drops, reply.last);
            return Ok(Disposition::Applied);
        }
        if reply.last
            && upload.final_sent
            && upload.pending.is_empty()
            && !upload.complete
            && (applied || (reply.replicas.0.is_empty() && reply.dropped.0.is_empty()))
        {
            upload.complete = true;
            applied = true;
        }
        Ok(if applied {
            Disposition::Applied
        } else {
            Disposition::IgnoredStale
        })
    }

    fn match_standbys<'a>(
        &self,
        entries: impl Iterator<Item = &'a FailoverUnitInfo>,
        upload: &PendingUpload,
    ) -> Result<Vec<(EntityId, bool)>> {
        let mut seen = BTreeSet::new();
        let mut matched = Vec::new();
        for info in entries {
            let id = info.unit.id.guid.0;
            if !seen.insert(id) || info.replicas.0.len() != 1 {
                return Err(Failure::Admission("invalid StandBy reply group"));
            }
            let Some(unit) = self.units.get(&id) else {
                continue;
            };
            let desc = &info.replicas.0[0].description;
            let local = &unit.body.replica;
            if info.unit != unit.body.unit || desc.id != local.id || desc.node != local.node {
                continue;
            }
            if info.service != unit.body.service {
                return Err(Failure::Unsupported("StandBy service updates are gated"));
            }
            let up = matches!(unit.reopen, Reopen::Open);
            let old_down = unit.down_sent && desc.instance == unit.down_instance && !desc.up;
            let current_up = up
                && desc.instance == local.instance
                && matches!(upload.sent.get(&id), Some(Some(_)));
            if old_down || current_up {
                matched.push((id, !up || current_up));
            }
        }
        Ok(matched)
    }

    fn apply_standbys(upload: &mut PendingUpload, matched: Vec<(EntityId, bool)>) -> bool {
        let mut applied = false;
        for (id, clear_stage) in matched {
            // OnReplicaUploaded precedes the per-stage instance check. A late
            // Down ACK may finish discovery, but cannot retire a newer Up.
            applied |= upload.pending.remove(&id);
            if clear_stage {
                applied |= upload.sent.remove(&id).is_some();
            }
        }
        applied
    }
}
