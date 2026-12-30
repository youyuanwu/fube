//! RA side of UpgradeMessageProcessor. Hosting work is returned to the
//! composition; no external call or FT commit runs under the admission lock.
use super::*;
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum UpgradeKey {
    Application(String, u32),
    Fabric,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Upgrade {
    Application(Box<UpgradeDescription>),
    Fabric(FabricUpgradeSpecification),
}

impl Upgrade {
    pub fn key(&self) -> UpgradeKey {
        match self {
            Self::Application(app) => {
                let id = &app.specification.application;
                UpgradeKey::Application(id.type_name.clone(), id.number)
            }
            Self::Fabric(_) => UpgradeKey::Fabric,
        }
    }

    fn instance(&self) -> u64 {
        match self {
            Self::Application(app) => app.specification.instance,
            Self::Fabric(spec) => spec.instance,
        }
    }

    fn reply(&self, cancel: bool) -> UpgradeProgress {
        match self {
            Self::Application(app) => UpgradeProgress::ApplicationReply {
                cancel,
                body: Box::new(NodeUpgradeReply {
                    application: app.specification.application.clone(),
                    instance: self.instance(),
                    replicas: ReplicaUp::default(),
                }),
            },
            Self::Fabric(spec) => UpgradeProgress::FabricReply {
                cancel,
                body: NodeFabricUpgradeReply {
                    version: spec.target(),
                },
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostingStep {
    Download,
    AnalyzeApplication,
    ValidateFabric,
    Apply,
}

/// A one-use completion capability, tied to one executor and Hosting attempt.
pub struct HostingUpgrade {
    lifetime: ConsumerLifetime,
    cancelled: Arc<AtomicBool>,
    attempt: u64,
    request: Upgrade,
    step: HostingStep,
}

impl HostingUpgrade {
    pub fn request(&self) -> &Upgrade {
        &self.request
    }
    pub fn step(&self) -> HostingStep {
        self.step
    }
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire) || !self.lifetime.is_accepting()
    }
}

pub enum HostingResult {
    Downloaded,
    Analyzed { affected_runtimes: Vec<String> },
    Validated { restart_replicas: bool },
    ApplicationApplied,
    FabricApplied(FabricVersionInstance),
    Failed,
}

pub enum UpgradeProgress {
    Ignored,
    Waiting,
    Hosting(HostingUpgrade),
    TerminateHosts(Vec<RuntimeRegistration>),
    ApplicationReply {
        cancel: bool,
        body: Box<NodeUpgradeReply>,
    },
    FabricReply {
        cancel: bool,
        body: NodeFabricUpgradeReply,
    },
    RegisterAgain,
}

#[derive(Default)]
pub(super) struct Table {
    entries: BTreeMap<UpgradeKey, Machine>,
    versions: Vec<(PackageId, VersionInstance)>,
    sequence: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Hosting(HostingStep),
    Update,
    WaitForClose,
    Completed,
    Cancelled,
}

struct Machine {
    request: Upgrade,
    cancelled: Arc<AtomicBool>,
    close_started: Option<i64>,
    terminated: bool,
    stage: Stage,
    attempt: Option<u64>,
    retry_at: Option<i64>,
    node_up: bool,
    restarting: bool,
    clear_after_close: bool,
    targets: Vec<Target>,
    removed: Vec<Identity>,
    index: usize,
    ticket: Option<Ticket>,
    queued: Option<Upgrade>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Identity {
    #[serde(with = "fubst::serde::guid")]
    unit: EntityId,
    replica: i64,
    instance: i64,
}

impl Identity {
    fn new(s: &EntityState) -> Self {
        Self {
            unit: s.body.unit.id.guid.0,
            replica: s.body.replica.id,
            instance: s.body.replica.instance,
        }
    }
    fn matches(&self, s: &EntityState) -> bool {
        self.replica == s.body.replica.id && self.instance == s.body.replica.instance
    }
}

#[derive(Serialize, Deserialize)]
struct Target {
    id: Identity,
    version: fubst::serde::Pointer<VersionInstance>,
    close: bool,
    clear_deactivation: bool,
}

fn package_version(
    spec: &ApplicationUpgradeSpecification,
    package: &ServicePackageUpgradeSpecification,
) -> VersionInstance {
    VersionInstance {
        version: PackageVersion {
            application: spec.version.clone(),
            value: package.rollout.clone(),
        },
        instance: spec.instance,
    }
}

impl Table {
    pub(super) fn check_registration(&self, event: &mut RegistrationCompletion) {
        if let Some((_, version)) = self
            .versions
            .iter()
            .find(|(id, _)| *id == event.registration.service_type.package)
        {
            event.upgrade_present = true;
            event.required_upgrade = event.required_upgrade.max(version.instance);
            if event.error == 0 && event.version.instance < event.required_upgrade {
                event.error = HOSTING_REGISTRATION_VERSION_MISMATCH;
            }
        }
    }

    pub(super) fn fabric_closing(&self) -> bool {
        self.entries
            .get(&UpgradeKey::Fabric)
            .is_some_and(|m| m.restarting && m.stage != Stage::Completed)
    }

    fn remember(&mut self, spec: &ApplicationUpgradeSpecification, limit: usize) -> Result<()> {
        let mut versions = self.versions.clone();
        for package in &spec.packages.0 {
            let key = PackageId {
                application: spec.application.clone(),
                name: package.package_name.clone(),
            };
            let target = package_version(spec, package);
            if let Some((_, version)) = versions.iter_mut().find(|(id, _)| id == &key) {
                *version = target;
            } else {
                if versions.len() == limit {
                    return Err(Failure::Capacity);
                }
                versions.push((key, target));
            }
        }
        self.versions = versions;
        Ok(())
    }

    pub(super) fn select_creation_version(&self, proposal: &mut Transition) {
        let Update::Durable(state) = &mut proposal.update else {
            return;
        };
        if state.phase != Phase::Opening || state.runtime.is_some() {
            return;
        }
        let Some((_, version)) = self
            .versions
            .iter()
            .find(|(id, _)| *id == state.body.service.service_type.package)
        else {
            return;
        };
        if version.instance < state.body.replica.version.instance {
            return;
        }
        for effect in &mut proposal.effects {
            if let Effect::Open { body, .. } = effect {
                set_version(state, version);
                *body = state.body.clone();
            }
        }
    }
}

fn set_version(state: &mut EntityState, version: &VersionInstance) {
    lifecycle::mutate_body(state, |body| {
        body.replica.version = version.clone();
        body.service.version = version.clone();
    });
}

pub(super) fn transition(work: &Submission, current: Option<&EntityState>) -> Result<Transition> {
    let target: Target =
        from_slice(&work.bytes).map_err(|_| Failure::Admission("invalid upgrade FT job"))?;
    let Some(current) = current.filter(|s| target.id.matches(s)) else {
        return Ok(Transition::ignored(Disposition::IgnoredStale));
    };
    let mut state = current.clone();
    let mut effects = vec![];
    if let Some(version) = target.version.0.filter(|v| {
        current.phase != Phase::Closed && v.instance > current.body.replica.version.instance
    }) {
        set_version(&mut state, &version);
    }
    if target.clear_deactivation {
        state.primary_deactivation = None;
    }
    if target.close && state.phase != Phase::Closed && state.body.replica.up {
        lifecycle::start_close(&mut state, CloseMode::Close, work.id, &mut effects);
    }
    if &state == current {
        return Ok(Transition::ignored(Disposition::IgnoredPending));
    }
    Ok(lifecycle::changed(state, effects, true))
}

impl Machine {
    fn new(request: Upgrade, node_up: bool) -> Self {
        Self {
            request,
            node_up,
            stage: Stage::Hosting(HostingStep::Download),
            cancelled: Arc::new(AtomicBool::new(false)),
            close_started: None,
            terminated: false,
            attempt: None,
            retry_at: None,
            restarting: false,
            clear_after_close: false,
            targets: vec![],
            removed: vec![],
            index: 0,
            ticket: None,
            queued: None,
        }
    }

    fn enumerate(&mut self, view: &View) {
        let Upgrade::Application(app) = &self.request else {
            return;
        };
        let spec = &app.specification;
        for state in view.entities.values().filter_map(|v| v.committed.as_ref()) {
            let ty = &state.body.service.service_type;
            if state.phase == Phase::Closed || ty.package.application != spec.application {
                continue;
            }
            if spec
                .removed_types
                .0
                .iter()
                .any(|r| r.package_name == ty.package.name && r.type_names.0.contains(&ty.name))
            {
                self.removed.push(Identity::new(state));
            } else if let Some(package) = spec
                .packages
                .0
                .iter()
                .find(|p| p.package_name == ty.package.name)
            {
                if state.body.replica.version.instance < spec.instance {
                    self.targets.push(Target {
                        id: Identity::new(state),
                        version: fubst::serde::Pointer(Some(package_version(spec, package))),
                        close: false,
                        clear_deactivation: false,
                    });
                }
            }
        }
        // Native enumeration does not wait on delete-only upgrades.
        if self.targets.is_empty() {
            self.stage = Stage::Completed;
        }
    }

    fn fabric_targets(&mut self, view: &View) {
        self.targets = view
            .entities
            .values()
            .filter_map(|entry| {
                let state = entry.committed.as_ref()?;
                Some(Target {
                    id: Identity::new(state),
                    version: fubst::serde::Pointer(None),
                    close: state.phase != Phase::Closed,
                    clear_deactivation: false,
                })
            })
            .collect();
        self.restarting = true;
        self.stage = Stage::Update;
    }

    fn waiting(&self, view: &View) -> bool {
        let current = |id: &Identity| {
            view.entities
                .get(&id.unit)
                .and_then(|v| v.committed.as_deref())
                .filter(|s| id.matches(s))
        };
        self.targets.iter().any(|t| {
            t.close
                && current(&t.id).is_some_and(|s| {
                    s.phase != Phase::Closed
                        || (!self.restarting && s.fm_stage == FmStage::ReplicaDown)
                })
        }) || self
            .removed
            .iter()
            .any(|id| current(id).is_some_and(|s| s.phase != Phase::Closed))
    }
}

/// NodeUp rejects a regressing Fabric instance; a normal upgrade instead
/// acknowledges an already installed (or newer) version.
pub fn fabric_upgrade_required(
    current: &FabricVersionInstance,
    incoming: &FabricVersionInstance,
    node_up: bool,
) -> Result<bool> {
    if *incoming == FabricVersionInstance::default()
        || *incoming == FabricVersionInstance::native_default()
    {
        return if node_up {
            Ok(false)
        } else {
            Err(Failure::Admission("invalid Fabric upgrade target"))
        };
    }
    if current.instance == 0 && incoming.instance == 0 {
        return Ok(current.version != incoming.version);
    }
    if current.instance > 0
        && (incoming.instance == 0 || (node_up && incoming.instance < current.instance))
    {
        return Err(Failure::Admission("regressing Fabric instance"));
    }
    Ok(incoming.instance > current.instance)
}

impl Executor {
    pub fn process_upgrade(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: Upgrade,
        cancel: bool,
        current: &FabricVersionInstance,
    ) -> Result<UpgradeProgress> {
        self.begin_upgrade(source, header, request, cancel, current, false)
    }

    pub fn node_up_fabric_upgrade(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
        ack: &NodeUpAck,
        current: &FabricVersionInstance,
    ) -> Result<UpgradeProgress> {
        self.begin_upgrade(
            source,
            header,
            Upgrade::Fabric(FabricUpgradeSpecification {
                version: ack.version.version.clone(),
                instance: ack.version.instance,
                upgrade_type: NativeUpgradeType::Rolling,
                monitored: true,
                manual: false,
            }),
            false,
            current,
            true,
        )
    }

    fn begin_upgrade(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: Upgrade,
        cancel: bool,
        current: &FabricVersionInstance,
        node_up: bool,
    ) -> Result<UpgradeProgress> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if self.shared.admit_fm(source, header, &view.generations)? == FmAdmission::Stale
            || !self.shared.node_open
            || (!node_up && !self.shared.ready(&view))
        {
            return Ok(UpgradeProgress::Ignored);
        }
        let key = request.key();
        let settings = &self.shared.settings;
        let encoded = match &request {
            Upgrade::Application(app) => to_vec(app),
            Upgrade::Fabric(spec) => to_vec(spec),
        }
        .map_err(|_| Failure::Capacity)?;
        if encoded.len() > settings.max_command_bytes
            || (!view.upgrades.entries.contains_key(&key)
                && view.upgrades.entries.len() >= settings.max_entities)
        {
            return Err(Failure::Capacity);
        }
        if let Upgrade::Fabric(spec) = &request {
            if !cancel && !fabric_upgrade_required(current, &spec.target(), node_up)? {
                return Ok(if node_up {
                    UpgradeProgress::Ignored
                } else {
                    request.reply(false)
                });
            }
        }
        if let Some(old) = view.upgrades.entries.get(&key) {
            if old.queued.is_some() || request.instance() < old.request.instance() {
                return Ok(UpgradeProgress::Ignored);
            }
            if old.stage != Stage::Cancelled && request.instance() == old.request.instance() {
                if node_up && old.stage == Stage::Completed {
                    return Ok(UpgradeProgress::RegisterAgain);
                }
                return Ok(if cancel || old.stage == Stage::Completed {
                    request.reply(cancel)
                } else {
                    UpgradeProgress::Ignored
                });
            }
            if cancel
                && !matches!(
                    old.stage,
                    Stage::Completed
                        | Stage::Cancelled
                        | Stage::Hosting(
                            HostingStep::Download
                                | HostingStep::AnalyzeApplication
                                | HostingStep::ValidateFabric
                        )
                )
            {
                return Ok(UpgradeProgress::Ignored);
            }
            if !cancel && old.restarting && matches!(old.stage, Stage::WaitForClose | Stage::Update)
            {
                return Ok(UpgradeProgress::Ignored);
            }
        }
        if cancel {
            let reply = request.reply(true);
            let mut cancelled = Machine::new(request, false);
            cancelled.stage = Stage::Cancelled;
            if let Some(old) = view.upgrades.entries.insert(key, cancelled) {
                old.cancelled.store(true, Ordering::Release);
            }
            return Ok(reply);
        }
        let defer = view
            .upgrades
            .entries
            .get(&key)
            .is_some_and(|m| m.stage == Stage::Update);
        if !defer && view.stats.outstanding != 0 {
            return Err(Failure::Capacity);
        }
        if let Upgrade::Application(app) = &request {
            view.upgrades
                .remember(&app.specification, settings.max_service_types)?;
        }
        if defer {
            view.upgrades.entries.get_mut(&key).unwrap().queued = Some(request);
            return Ok(UpgradeProgress::Waiting);
        }
        let mut machine = Machine::new(request, node_up);
        if let Upgrade::Fabric(spec) = &machine.request {
            let code = &spec.version.code;
            machine.clear_after_close = *code != current.version.code
                && (code.major, code.minor, code.build, code.hotfix) < (4, 0, 1402, 0);
        }
        machine.enumerate(&view);
        if let Some(old) = view.upgrades.entries.insert(key.clone(), machine) {
            old.cancelled.store(true, Ordering::Release);
        }
        self.advance_upgrade(&mut view, &key)
    }

    pub fn poll_upgrade(&self, key: &UpgradeKey) -> Result<UpgradeProgress> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        if view
            .upgrades
            .entries
            .get(key)
            .is_some_and(|m| m.stage == Stage::Completed)
        {
            return Ok(UpgradeProgress::Ignored);
        }
        self.advance_upgrade(&mut view, key)
    }

    fn advance_upgrade(&self, view: &mut View, key: &UpgradeKey) -> Result<UpgradeProgress> {
        let Some(mut machine) = view.upgrades.entries.remove(key) else {
            return Ok(UpgradeProgress::Ignored);
        };
        let result = self.drive_machine(view, &mut machine);
        view.upgrades.entries.insert(key.clone(), machine);
        result
    }

    fn drive_machine(&self, view: &mut View, m: &mut Machine) -> Result<UpgradeProgress> {
        if let Some(ticket) = &m.ticket {
            match ticket.observation() {
                TicketObservation::Status(Status::Complete(result)) => {
                    m.ticket = None;
                    result?;
                    m.index += 1;
                }
                TicketObservation::OwnerLost => return Err(Failure::Unknown),
                _ => return Ok(UpgradeProgress::Waiting),
            }
        }
        if m.stage == Stage::Update {
            if let Some(target) = m.targets.get(m.index) {
                m.ticket = Some(self.enqueue_locked(
                    target.id.unit,
                    Kind::UpgradeReplica,
                    to_vec(target),
                    view,
                )?);
                return Ok(UpgradeProgress::Waiting);
            }
            if let Some(next) = m.queued.take() {
                *m = Machine::new(next, false);
                m.enumerate(view);
            } else {
                m.stage = Stage::WaitForClose;
                m.close_started = Some(self.shared.notification_clock.now_ticks());
            }
        }
        if m.stage == Stage::WaitForClose {
            if m.waiting(view) {
                let now = self.shared.notification_clock.now_ticks();
                if !m.terminated
                    && m.close_started.is_some_and(|start| {
                        now.saturating_sub(start)
                            >= self
                                .shared
                                .config
                                .node(NodeProperty::UpgradeCloseTimeoutTicks)
                    })
                {
                    let mut seen = BTreeSet::new();
                    let hosts: Vec<_> = m
                        .targets
                        .iter()
                        .filter(|t| t.close)
                        .filter_map(|t| {
                            let s = view.entities.get(&t.id.unit)?.committed.as_ref()?;
                            let runtime = s.runtime.as_ref()?;
                            (t.id.matches(s)
                                && s.phase == Phase::Closing
                                && seen.insert(&runtime.host))
                            .then(|| runtime.clone())
                        })
                        .collect();
                    if !hosts.is_empty() {
                        m.terminated = true;
                        return Ok(UpgradeProgress::TerminateHosts(hosts));
                    }
                }
                return Ok(UpgradeProgress::Waiting);
            }
            // Closing itself updates deactivation information. A code downgrade
            // must clear it afterwards, not in the close proposal.
            if m.clear_after_close {
                m.clear_after_close = false;
                m.targets.retain_mut(|target| {
                    target.close = false;
                    target.clear_deactivation = true;
                    view.entities
                        .get(&target.id.unit)
                        .and_then(|s| s.committed.as_ref())
                        .is_some_and(|s| s.primary_deactivation.is_some())
                });
                m.index = 0;
                m.stage = Stage::Update;
                return self.drive_machine(view, m);
            }
            m.stage = Stage::Hosting(HostingStep::Apply);
        }
        match m.stage {
            Stage::Completed if m.node_up => Ok(UpgradeProgress::RegisterAgain),
            Stage::Completed => Ok(m.request.reply(false)),
            Stage::Cancelled => Ok(UpgradeProgress::Ignored),
            Stage::Hosting(step) => {
                if m.attempt.is_some()
                    || m.retry_at
                        .is_some_and(|t| self.shared.notification_clock.now_ticks() < t)
                {
                    return Ok(UpgradeProgress::Waiting);
                }
                let mut request = m.request.clone();
                if let (HostingStep::Download, Upgrade::Application(app)) = (step, &mut request) {
                    let packages: BTreeSet<_> = m
                        .targets
                        .iter()
                        .filter_map(|target| {
                            view.entities
                                .get(&target.id.unit)?
                                .committed
                                .as_ref()
                                .map(|s| &s.body.service.service_type.package.name)
                        })
                        .collect();
                    app.specification
                        .packages
                        .0
                        .retain(|p| packages.contains(&p.package_name));
                    app.specification.removed_types.0.clear();
                    app.specification.resource_governance.0.clear();
                    app.specification.container_images.0.clear();
                    app.specification.networks.0.clear();
                }
                let attempt = view
                    .upgrades
                    .sequence
                    .checked_add(1)
                    .ok_or(Failure::Capacity)?;
                view.upgrades.sequence = attempt;
                m.attempt = Some(attempt);
                Ok(UpgradeProgress::Hosting(HostingUpgrade {
                    lifetime: self.consumer_lifetime(),
                    cancelled: m.cancelled.clone(),
                    attempt,
                    request,
                    step,
                }))
            }
            _ => unreachable!(),
        }
    }

    pub fn complete_hosting_upgrade(
        &self,
        work: &HostingUpgrade,
        result: HostingResult,
    ) -> Result<UpgradeProgress> {
        let mut view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        let key = work.request.key();
        if !work.lifetime.belongs_to(self)
            || view
                .upgrades
                .entries
                .get(&key)
                .is_none_or(|m| m.attempt != Some(work.attempt))
        {
            return Ok(UpgradeProgress::Ignored);
        }
        let mut machine = view.upgrades.entries.remove(&key).unwrap();
        let stage = match (work.step, result) {
            (_, HostingResult::Failed) => {
                let interval = match (&machine.request, work.step) {
                    (Upgrade::Fabric(_), HostingStep::Download) => {
                        NodeProperty::FabricDownloadRetryTicks
                    }
                    (Upgrade::Fabric(_), HostingStep::ValidateFabric) => {
                        NodeProperty::FabricValidateRetryTicks
                    }
                    (Upgrade::Fabric(_), HostingStep::Apply) => NodeProperty::FabricApplyRetryTicks,
                    _ => NodeProperty::UpgradeProgressCheckIntervalTicks,
                };
                machine.retry_at = Some(
                    self.shared
                        .notification_clock
                        .now_ticks()
                        .saturating_add(self.shared.config.node(interval).max(1)),
                );
                Some(machine.stage)
            }
            (HostingStep::Download, HostingResult::Downloaded) if machine.node_up => {
                machine.fabric_targets(&view);
                Some(Stage::Update)
            }
            (HostingStep::Download, HostingResult::Downloaded) => {
                Some(Stage::Hosting(match machine.request {
                    Upgrade::Application(_) => HostingStep::AnalyzeApplication,
                    Upgrade::Fabric(_) => HostingStep::ValidateFabric,
                }))
            }
            (HostingStep::AnalyzeApplication, HostingResult::Analyzed { affected_runtimes }) => {
                for target in &mut machine.targets {
                    target.close = view
                        .entities
                        .get(&target.id.unit)
                        .and_then(|s| s.committed.as_ref())
                        .filter(|s| target.id.matches(s))
                        .and_then(|s| s.runtime.as_ref())
                        .is_some_and(|r| affected_runtimes.contains(&r.runtime));
                }
                Some(Stage::Update)
            }
            (
                HostingStep::ValidateFabric,
                HostingResult::Validated {
                    restart_replicas: true,
                },
            ) => {
                if view.stats.outstanding != 0 {
                    view.upgrades.entries.insert(key, machine);
                    return Err(Failure::Capacity);
                }
                machine.fabric_targets(&view);
                Some(Stage::Update)
            }
            (
                HostingStep::ValidateFabric,
                HostingResult::Validated {
                    restart_replicas: false,
                },
            ) => Some(Stage::Hosting(HostingStep::Apply)),
            (HostingStep::Apply, HostingResult::ApplicationApplied)
                if matches!(machine.request, Upgrade::Application(_)) =>
            {
                Some(Stage::Completed)
            }
            (HostingStep::Apply, HostingResult::FabricApplied(version)) if matches!(&machine.request, Upgrade::Fabric(spec) if spec.target() == version) => {
                Some(Stage::Completed)
            }
            _ => None,
        };
        if let Some(stage) = stage {
            machine.stage = stage;
            machine.attempt = None;
        }
        view.upgrades.entries.insert(key.clone(), machine);
        if stage.is_none() {
            return Err(Failure::Admission(
                "Hosting completion does not match upgrade step or version",
            ));
        }
        self.advance_upgrade(&mut view, &key)
    }
}
