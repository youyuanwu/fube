//! Serialized Hosting consumers: explicit local lifecycle executes native
//! transitions; the older decision-only/deployed/FM profile remains gated.
//! Neither local processing nor retained external work is an FM/HM ACK.
use super::*;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HostingReadiness {
    pub fm_ready: bool,
    /// Trusted locally owned lifecycle profile; never implies FM readiness.
    #[serde(default)]
    pub local_lifecycle: bool,
    pub node_active: bool,
    pub upgrading: bool,
    pub ra_open: bool,
    pub ra_closing: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostingRegistered {
    pub unit: PartitionId,
    pub readiness: HostingReadiness,
    pub service_type: ServiceType,
    pub version: VersionInstance,
    pub activation: PartitionId,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostingRuntimeClosed {
    pub unit: PartitionId,
    pub readiness: HostingReadiness,
    pub host: String,
    pub runtime: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostingHostClosed {
    pub unit: PartitionId,
    pub readiness: HostingReadiness,
    pub host: String,
    pub activity: String,
}

pub(super) fn consume(
    work: &Submission,
    current: Option<&EntityState>,
    admission: &Admission,
    config: &NativeConfig,
) -> Result<Transition> {
    let invalid = |_| Failure::Admission("invalid Hosting event input");
    let (ready, disposition) = match work.kind {
        Kind::HostingRegistered => {
            let event: HostingRegistered = from_slice(&work.bytes).map_err(invalid)?;
            let ready = event.readiness;
            let disposition = if !ready.node_active
                || ready.upgrading
                || !admission.node_open
                || !admission.node_activated
                || admission.fabric_upgrading
            {
                Disposition::IgnoredNotReady
            } else if let Some(s) = current.filter(|s| s.phase != Phase::Closed) {
                let exclusive = event.activation.guid.0 != [0; 16];
                if !compare_service_types(&s.body.service.service_type, &event.service_type).is_eq()
                    || s.body.replica.version != event.version
                    || (s.body.service.activation_mode
                        == NativeServicePackageActivationMode::ExclusiveProcess)
                        != exclusive
                    || (exclusive && event.activation.guid != event.unit.guid)
                {
                    Disposition::IgnoredStale
                } else if !s.body.replica.up {
                    // Native down-reopen requires persisted state, which this
                    // stateless consumer profile does not admit.
                    Disposition::HostingMatchedNoWork
                } else {
                    match s.phase {
                        Phase::Opening => Disposition::HostingOpenRetryRequired,
                        Phase::Closing => Disposition::HostingCloseRetryRequired,
                        Phase::Ready => Disposition::HostingMatchedNoWork,
                        Phase::Closed => unreachable!(),
                    }
                }
            } else {
                Disposition::IgnoredStale
            };
            (ready, disposition)
        }
        Kind::HostingRuntimeClosed => {
            let event: HostingRuntimeClosed = from_slice(&work.bytes).map_err(invalid)?;
            let disposition = if current.is_some_and(|s| {
                !matches!(s.phase, Phase::Closing | Phase::Closed)
                    && s.body.replica.up
                    && s.runtime
                        .as_ref()
                        .is_some_and(|r| r.host == event.host && r.runtime == event.runtime)
            }) {
                Disposition::HostingRuntimeCloseRequired
            } else {
                Disposition::IgnoredStale
            };
            (event.readiness, disposition)
        }
        Kind::HostingHostClosed => {
            let event: HostingHostClosed = from_slice(&work.bytes).map_err(invalid)?;
            let disposition = if current.is_some_and(|s| {
                s.phase != Phase::Closed && s.runtime.as_ref().is_some_and(|r| r.host == event.host)
            }) {
                Disposition::HostingHostCrashRequired
            } else {
                Disposition::IgnoredStale
            };
            (event.readiness, disposition)
        }
        _ => unreachable!(),
    };
    let can_run = if matches!(work.kind, Kind::HostingRegistered) {
        ready.ra_open
    } else {
        ready.ra_open || ready.ra_closing
    };
    if !admission.owner_ready || !(ready.fm_ready || ready.local_lifecycle) || !can_run {
        return Ok(Transition::ignored(Disposition::IgnoredNotReady));
    }
    if ready.local_lifecycle {
        let Some(current) = current else {
            return Ok(Transition::ignored(disposition));
        };
        let mut state = current.clone();
        let mut effects = Vec::new();
        match disposition {
            Disposition::HostingOpenRetryRequired => {
                state.retry_attempts = state
                    .retry_attempts
                    .checked_add(1)
                    .ok_or(Failure::Capacity)?;
                effects.push(if let Some(registration) = &state.runtime {
                    Effect::RuntimeOpen {
                        token: state.open_token,
                        body: state.body.clone(),
                        registration: registration.clone(),
                        flags: config
                            .policy(RetryState::Opening)
                            .flags(state.open_failures),
                    }
                } else {
                    Effect::Open {
                        token: state.open_token,
                        lookup: 0,
                        body: state.body.clone(),
                        usage: state.usage,
                    }
                });
                return Ok(lifecycle::changed(state, effects, false));
            }
            Disposition::HostingCloseRetryRequired => {
                lifecycle::close_retry(&state, &mut effects);
                return Ok(lifecycle::changed(state, effects, false));
            }
            Disposition::HostingRuntimeCloseRequired => {
                lifecycle::start_close(&mut state, CloseMode::Close, work.id, &mut effects);
                return Ok(lifecycle::changed(state, effects, true));
            }
            Disposition::HostingHostCrashRequired => {
                if state.phase == Phase::Opening {
                    return opening::runtime_failure(
                        state,
                        APPLICATION_HOST_CRASH,
                        ProxyErrorDetail::default(),
                        config,
                    );
                }
                lifecycle::start_close(&mut state, CloseMode::AppHostDown, work.id, &mut effects);
                return Ok(lifecycle::changed(state, effects, true));
            }
            _ => {}
        }
    }
    // The existing deployed/registration-only profile remains decision-only.
    Ok(Transition::ignored(disposition))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingStatus {
    pub service_type: ServiceType,
    pub enabled: bool,
}
#[derive(Debug, Clone)]
struct History {
    id: ServiceType,
    sequence: u64,
    updated: i64,
}
#[derive(Debug, Clone)]
pub struct LocalStatusConsumer {
    history: Vec<History>,
    pending: Vec<PendingStatus>,
    partition_history: BTreeMap<EntityId, (u64, i64)>,
    disabled: std::collections::BTreeSet<EntityId>,
    partition_pending: bool,
    partition_sent: Option<u64>,
    message_sequence: u64,
    now: i64,
    next_cleanup: i64,
    cleanup_interval: i64,
    history_ttl: i64,
    max_types: usize,
    max_bytes: usize,
}
impl LocalStatusConsumer {
    pub fn new(max_types: usize, max_bytes: usize) -> Result<Self> {
        if max_types == 0 || max_types > 65536 || max_bytes == 0 {
            return Err(Failure::Admission("invalid status bounds"));
        }
        Ok(Self {
            history: Vec::new(),
            pending: Vec::new(),
            partition_history: BTreeMap::new(),
            disabled: Default::default(),
            partition_pending: false,
            partition_sent: None,
            message_sequence: 0,
            now: 0,
            next_cleanup: 36_000_000_000,
            cleanup_interval: 36_000_000_000,
            history_ttl: 6_000_000_000,
            max_types,
            max_bytes,
        })
    }
    pub(super) fn configure_history(&mut self, config: &NativeConfig) {
        self.cleanup_interval = config.node(NodeProperty::StatusCleanupIntervalTicks).max(1);
        self.history_ttl = config.node(NodeProperty::StatusHistoryTtlTicks);
    }
    /// Native cleanup timer is hourly; sequence entries retain ten minutes.
    /// Cleanup removes history only, never pending unacknowledged status.
    pub fn tick(&mut self, now: i64) -> Result<()> {
        if now < self.now {
            return Err(Failure::Admission("status clock regressed"));
        }
        if now >= self.next_cleanup {
            return self.cleanup(now);
        }
        self.now = now;
        Ok(())
    }
    /// An actual timer callback performs cleanup even if clock/timer domains
    /// put it just before the lazy event-processing deadline.
    pub fn cleanup(&mut self, now: i64) -> Result<()> {
        if now < self.now {
            return Err(Failure::Admission("status clock regressed"));
        }
        let next = now
            .checked_add(self.cleanup_interval)
            .ok_or(Failure::Capacity)?;
        self.history
            .retain(|h| now.saturating_sub(h.updated) < self.history_ttl);
        self.partition_history
            .retain(|_, (_, updated)| now.saturating_sub(*updated) < self.history_ttl);
        self.next_cleanup = next;
        self.now = now;
        Ok(())
    }
    pub fn consume(
        &mut self,
        id: ServiceType,
        sequence: u64,
        enabled: bool,
        fm_ready: bool,
        now: i64,
    ) -> Result<Disposition> {
        if !fm_ready {
            return Ok(Disposition::IgnoredNotReady);
        }
        self.consume_local(id, sequence, enabled, now)
    }
    /// Local sequence/coalescing ownership only, without an FM readiness premise
    /// or any FM send/acknowledgment capability.
    pub fn consume_local(
        &mut self,
        id: ServiceType,
        sequence: u64,
        enabled: bool,
        now: i64,
    ) -> Result<Disposition> {
        let mut next = self.clone();
        next.tick(now)?;
        if let Some(h) = next
            .history
            .iter_mut()
            .find(|h| compare_service_types(&h.id, &id).is_eq())
        {
            if sequence <= h.sequence {
                return Ok(Disposition::IgnoredStale);
            }
            h.sequence = sequence;
            h.updated = now;
        } else {
            next.history.push(History {
                id: id.clone(),
                sequence,
                updated: now,
            });
        }
        let opposite = next.pending.iter().position(|p| {
            compare_service_types(&p.service_type, &id).is_eq() && p.enabled != enabled
        });
        if let Some(i) = opposite {
            next.pending.remove(i);
        }
        let should_increment =
            opposite.is_some() || !enabled || !next.pending.iter().any(|p| !p.enabled);
        if !next
            .pending
            .iter()
            .any(|p| compare_service_types(&p.service_type, &id).is_eq())
        {
            next.pending.push(PendingStatus {
                service_type: id,
                enabled,
            });
            if should_increment {
                next.message_sequence = next
                    .message_sequence
                    .checked_add(1)
                    .ok_or(Failure::Capacity)?;
            }
        }
        let bytes = next
            .history
            .iter()
            .map(|h| type_bytes(&h.id) + 64)
            .sum::<usize>()
            + next
                .pending
                .iter()
                .map(|p| type_bytes(&p.service_type) + 64)
                .sum::<usize>();
        if next.history.len() > next.max_types
            || next.pending.len() > next.max_types
            || bytes > next.max_bytes
        {
            return Err(Failure::Capacity);
        }
        *self = next;
        Ok(Disposition::HostingStatusProcessed)
    }
    pub fn partition_status(
        &mut self,
        id: EntityId,
        sequence: u64,
        enabled: bool,
        now: i64,
    ) -> Result<Disposition> {
        let mut next = self.clone();
        next.tick(now)?;
        if next
            .partition_history
            .get(&id)
            .is_some_and(|(previous, _)| *previous >= sequence)
        {
            return Ok(Disposition::IgnoredStale);
        }
        next.partition_history.insert(id, (sequence, now));
        let changed = if enabled {
            next.disabled.remove(&id)
        } else {
            next.disabled.insert(id)
        };
        if next.partition_history.len() > self.max_types
            || next.disabled.len() > self.max_types
            || next.partition_history.len() * 64 + next.disabled.len() * 32 > self.max_bytes
        {
            return Err(Failure::Capacity);
        }
        if changed {
            next.partition_pending = true;
            next.partition_sent = None;
            if next.pending.is_empty() {
                next.message_sequence = next
                    .message_sequence
                    .checked_add(1)
                    .ok_or(Failure::Capacity)?;
            }
        }
        *self = next;
        Ok(Disposition::HostingStatusProcessed)
    }

    pub fn capture_partitions(&mut self) -> Result<Option<PartitionNotification>> {
        if !self.pending.is_empty() || !self.partition_pending {
            return Ok(None);
        }
        let sequence = self
            .message_sequence
            .checked_add(1)
            .ok_or(Failure::Capacity)?;
        let body = PartitionNotification {
            disabled: fubst::serde::ObjectArray(
                self.disabled
                    .iter()
                    .map(|&id| PartitionId {
                        guid: fubst::serde::Guid(id),
                    })
                    .collect(),
            ),
            sequence,
        };
        if to_vec(&body).map_err(|_| Failure::Capacity)?.len() > self.max_bytes {
            return Err(Failure::Capacity);
        }
        self.partition_sent = Some(sequence);
        self.message_sequence = sequence;
        Ok(Some(body))
    }

    pub fn acknowledge_partitions(&mut self, sequence: u64) -> bool {
        if self.partition_sent != Some(sequence) || self.message_sequence != sequence {
            return false;
        }
        self.partition_sent = None;
        self.partition_pending = false;
        true
    }

    pub fn pending(&self) -> &[PendingStatus] {
        &self.pending
    }
    pub fn message_sequence(&self) -> u64 {
        self.message_sequence
    }
    pub fn next_enabled(&self) -> Option<bool> {
        if self.pending.iter().any(|p| !p.enabled) {
            Some(false)
        } else if self.pending.is_empty() {
            None
        } else {
            Some(true)
        }
    }
    pub fn capture(&mut self) -> Result<Option<(bool, ServiceTypeUpdate)>> {
        let Some(enabled) = self.next_enabled() else {
            return Ok(None);
        };
        let sequence = self
            .message_sequence
            .checked_add(1)
            .ok_or(Failure::Capacity)?;
        let mut types: Vec<_> = self
            .pending
            .iter()
            .filter(|entry| entry.enabled == enabled)
            .map(|entry| entry.service_type.clone())
            .collect();
        types.sort_by(compare_service_types);
        let body = ServiceTypeUpdate {
            types: fubst::serde::ObjectArray(types),
            sequence,
        };
        if fubst::serde::to_vec(&body)
            .map_err(|_| Failure::Capacity)?
            .len()
            > self.max_bytes
        {
            return Err(Failure::Capacity);
        }
        self.message_sequence = sequence;
        Ok(Some((enabled, body)))
    }
    pub fn acknowledge(&mut self, enabled: bool, sequence: u64) -> bool {
        if sequence != self.message_sequence || self.partition_sent == Some(sequence) {
            return false;
        }
        self.pending.retain(|entry| entry.enabled != enabled);
        true
    }
}
fn type_bytes(id: &ServiceType) -> usize {
    128 + id.package.application.type_name.len() + id.package.name.len() + id.name.len()
}
