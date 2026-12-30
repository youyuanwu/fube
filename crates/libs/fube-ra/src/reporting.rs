//! Health and resource projections from committed entities only.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum HealthProperty {
    Replica,
    Open,
    Close,
    Registration,
    ChangeRole,
    Reconfiguration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthState {
    Ok,
    Warning,
    Error,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaHealth {
    pub node: NodeInstance,
    pub unit: EntityId,
    pub replica: i64,
    /// Stateless health entities are keyed by instance ID alone.
    pub instance: Option<i64>,
    pub property: HealthProperty,
    pub state: HealthState,
    pub error: i64,
    pub ttl: Option<Duration>,
    pub description: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResourceUsage {
    pub unit: EntityId,
    pub cpu_cores: f64,
    pub memory_mb: u64,
    pub raw_cpu_cores: f64,
    pub raw_memory_mb: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResourceTrace {
    pub usage: ResourceUsage,
    pub replica: i64,
    pub role: NativeReplicaRole,
}

// Called only after the original FT handler accepts the epoch, flags and
// replica identities. A proxy status without an API is not a user failure.
pub(super) fn role_transition(
    work: &Submission,
    proposal: &mut Transition,
    config: &NativeConfig,
) -> Result<()> {
    let interface = match work.kind {
        Kind::CompleteCancelCatchup(interface) | Kind::CompleteConfiguration(interface) => {
            interface
        }
        _ => return Ok(()),
    };
    let (Update::Memory(state) | Update::Durable(state)) = &mut proposal.update else {
        return Ok(());
    };
    let completion: ConfigurationCompletion =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid role completion"))?;
    if matches!(work.kind, Kind::CompleteConfiguration(_))
        && completion.flags != NativeProxyFlags::CATCH_UP
    {
        return Ok(());
    }
    if interface == NativeInterfaceName::Invalid
        || completion.error == 0
        || completion.error == fube_core::protocol::STATE_CHANGED_ON_DATA_LOSS
    {
        state.role_failures = 0;
        state.role_error = None;
        return Ok(());
    }
    state.role_failures = state
        .role_failures
        .checked_add(1)
        .ok_or(Failure::Capacity)?;
    let limits = config.policy(RetryState::ChangeRole);
    if i128::from(state.role_failures) == i128::from(limits.restart) {
        *proposal = if state.body.service.persisted {
            lifecycle::restart(state, work.id)?
        } else {
            lifecycle::close_transition(state, CloseMode::Drop, work.id)
        };
    } else if i128::from(state.role_failures) == i128::from(limits.error) {
        state.role_error = Some(completion.error);
    }
    Ok(())
}

struct PhaseHealth {
    epoch: Epoch,
    stage: String,
    since: i64,
    reported: Option<String>,
    progress: String,
}

#[derive(Default)]
pub(super) struct Reports {
    health: BTreeMap<(EntityId, HealthProperty), ReplicaHealth>,
    open: BTreeMap<EntityId, (i64, i64)>,
    role_errors: std::collections::BTreeSet<EntityId>,
    phases: BTreeMap<EntityId, PhaseHealth>,
    last_trace: i64,
    traces: Vec<ResourceTrace>,
}

impl Reports {
    pub(super) fn new(now: i64) -> Self {
        Self {
            last_trace: now,
            ..Self::default()
        }
    }

    fn record(
        &mut self,
        state: &EntityState,
        property: HealthProperty,
        status: HealthState,
        error: i64,
        description: String,
    ) {
        let replica = &state.body.replica;
        let unit = state.body.unit.id.guid.0;
        let ttl = (status == HealthState::Ok && property != HealthProperty::Replica)
            .then_some(Duration::from_secs(300));
        self.health.insert(
            (unit, property),
            ReplicaHealth {
                node: replica.node.clone(),
                unit,
                replica: replica.id,
                instance: state.body.service.stateful.then_some(replica.instance),
                property,
                state: status,
                error,
                ttl,
                description,
            },
        );
    }

    pub(super) fn publish(&mut self, state: &EntityState, effects: &[Effect], now: i64) {
        use HealthProperty::*;
        use HealthState::*;
        let id = state.body.unit.id.guid.0;
        let identity = (state.body.replica.id, state.body.replica.instance);
        if state.phase == Phase::Ready
            && state.body.replica.up
            && self.open.insert(id, identity) != Some(identity)
        {
            self.record(state, Replica, Ok, 0, String::new());
        }
        if let Some(error) = state.role_error {
            if self.role_errors.insert(id) {
                self.record(state, ChangeRole, Error, error, "ChangeRole".into());
            }
        } else if self.role_errors.remove(&id) {
            self.record(state, ChangeRole, Ok, 0, String::new());
        }
        for effect in effects {
            let (event, error) = match effect {
                Effect::Health(event) => (*event, 0),
                Effect::OpeningHealth(report) => (report.event, report.error),
                _ => continue,
            };
            let (property, status) = match event {
                HealthEvent::Close => {
                    self.open.remove(&id);
                    self.health.retain(|(key, _), _| *key != id);
                    self.phases.remove(&id);
                    (Replica, Delete)
                }
                HealthEvent::OpenWarning => (Open, Warning),
                HealthEvent::ClearOpenWarning => (Open, Ok),
                HealthEvent::CloseWarning => (Close, Warning),
                HealthEvent::ClearCloseWarning => (Close, Ok),
                HealthEvent::ServiceTypeRegistrationWarning => (Registration, Warning),
                HealthEvent::ClearServiceTypeRegistrationWarning => (Registration, Ok),
            };
            self.record(state, property, status, error, format!("{event:?}"));
        }
        let phase = if state.phase != Phase::Ready {
            None
        } else if let Some(stage) = state.pair_recovery_stage() {
            Some((format!("{stage:?}"), "persisted pair recovery".into()))
        } else if let Some(s) = state.swap.as_ref().filter(|s| s.stage.retry_pending()) {
            Some((
                format!("{:?}", s.stage),
                format!(
                    "progress={} deactivated={} activated={} error={}",
                    s.remote_progress.len(),
                    s.deactivated.len(),
                    s.activated.len(),
                    s.error
                ),
            ))
        } else {
            state
                .reconfiguration
                .as_ref()
                .filter(|c| c.stage != ConfigurationStage::Complete)
                .map(|c| {
                    (
                        format!("{:?}", c.stage),
                        format!(
                            "deactivated={} activated={} error={}",
                            c.deactivated.len(),
                            c.activated.len(),
                            c.error
                        ),
                    )
                })
        };
        let epoch = state.body.unit.current;
        if let Some(old) = self.phases.get_mut(&id) {
            if let Some((stage, progress)) = &phase {
                if old.stage == *stage && old.epoch == epoch {
                    old.progress.clone_from(progress);
                    return;
                }
            }
            if old.reported.is_some() {
                self.record(state, Reconfiguration, Ok, 0, String::new());
            }
            self.phases.remove(&id);
        }
        if let Some((stage, progress)) = phase {
            self.phases.insert(
                id,
                PhaseHealth {
                    epoch,
                    stage,
                    since: now,
                    reported: None,
                    progress,
                },
            );
        }
    }
}

impl Executor {
    /// Coalesce by entity and property until the health adapter takes ownership.
    pub fn take_health_reports(&self) -> Vec<ReplicaHealth> {
        let mut view = lock(&self.shared.view);
        let now = self.shared.notification_clock.now_ticks();
        let threshold = self
            .shared
            .config
            .node(NodeProperty::ReconfigurationHealthThresholdTicks);
        let View {
            reporting,
            entities,
            ..
        } = &mut *view;
        for (id, entry) in entities {
            let Some(state) = entry.committed.as_deref().filter(|_| !entry.fenced) else {
                continue;
            };
            let Some(phase) = reporting.phases.get_mut(id) else {
                continue;
            };
            if now.saturating_sub(phase.since) <= threshold {
                continue;
            }
            let description = format!("{}: {}", phase.stage, phase.progress);
            if phase.reported.as_ref() != Some(&description) {
                phase.reported = Some(description.clone());
                reporting.record(
                    state,
                    HealthProperty::Reconfiguration,
                    HealthState::Warning,
                    0,
                    description,
                );
            }
        }
        std::mem::take(&mut reporting.health)
            .into_values()
            .collect()
    }

    pub fn take_resource_traces(&self) -> Vec<ResourceTrace> {
        std::mem::take(&mut lock(&self.shared.view).reporting.traces)
    }

    /// ResourceMonitor reports memory in MB and CPU in cores. PLB uses
    /// millionths of a core, rounded up, and node-specific Secondary loads.
    pub fn report_resources(&self, samples: &[ResourceUsage]) -> Result<Option<Ticket>> {
        if samples.len() > self.shared.settings.max_entities {
            return Err(Failure::Capacity);
        }
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if !self.shared.fm_ready(&view) {
            return Ok(None);
        }
        let now = self.shared.notification_clock.now_ticks();
        let trace = now.saturating_sub(view.reporting.last_trace)
            >= self
                .shared
                .config
                .node(NodeProperty::ResourceTracingIntervalTicks);
        let mut traces = vec![];
        let mut seen = std::collections::BTreeSet::new();
        let mut report = ReportLoad {
            time: now,
            ..ReportLoad::default()
        };
        for sample in samples {
            if !seen.insert(sample.unit) {
                return Err(Failure::Admission("duplicate partition resource usage"));
            }
            let Some(state) = view
                .entities
                .get(&sample.unit)
                .filter(|e| !e.fenced)
                .and_then(|e| e.committed.as_deref())
            else {
                continue;
            };
            let service = &state.body.service;
            let local = &state.body.replica;
            if state.phase == Phase::Closed
                || state.runtime.is_none()
                || service.activation_mode != NativeServicePackageActivationMode::ExclusiveProcess
            {
                continue;
            }
            let primary = match local.current_role {
                NativeReplicaRole::Primary if service.stateful => true,
                NativeReplicaRole::Secondary | NativeReplicaRole::Idle => false,
                NativeReplicaRole::None | NativeReplicaRole::Unknown if !service.stateful => false,
                _ => continue,
            };
            let cpu = (sample.cpu_cores * 1_000_000.0).ceil();
            if !cpu.is_finite()
                || !(0.0..=u32::MAX as f64).contains(&cpu)
                || sample.memory_mb > u32::MAX as u64
            {
                return Err(Failure::Admission("invalid resource usage"));
            }
            let metric = |name: &str, value: u32| LoadMetricStats {
                name: name.into(),
                value,
                count: 1,
                weighted_sum: f64::from(value),
                weight: 1.0,
                time: now,
            };
            let loads = fubst::serde::ObjectArray(vec![
                metric("servicefabric:/_MemoryInMB", sample.memory_mb as u32),
                metric("servicefabric:/_CpuCores", cpu as u32),
            ]);
            let mut load = LoadDescription {
                partition: state.body.unit.id.guid,
                service: service.name.clone(),
                stateful: service.stateful,
                ..LoadDescription::default()
            };
            if primary {
                load.primary = loads;
            } else {
                load.secondary = loads.clone();
                load.nodes.0.push(NodeLoads {
                    node: local.node.id,
                    loads,
                });
            }
            report.reports.0.push(load);
            if trace {
                traces.push(ResourceTrace {
                    usage: sample.clone(),
                    replica: local.id,
                    role: local.current_role,
                });
            }
        }
        let ticket = if report.reports.0.is_empty() {
            None
        } else {
            Some(self.enqueue_locked([0; 16], Kind::ReportLoad, to_vec(&report), &mut view)?)
        };
        if trace {
            view.reporting.last_trace = now;
            view.reporting.traces = traces;
        }
        Ok(ticket)
    }
}
