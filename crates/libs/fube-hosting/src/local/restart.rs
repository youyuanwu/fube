use super::*;
use fube_local_host::deployment::WatchedWork;
use serde::{Deserialize, Serialize};

/// Sent only over the supervisor's trusted child channel, not an RA message.
#[derive(Serialize, Deserialize)]
pub struct PersistedHostReport {
    node_pid: u32,
    app_pid: u32,
    node_id: String,
    instance: u64,
    version: u64,
    package: Package,
    work: (u64, u64),
}

impl Activation {
    pub fn check_before_launch(&self) -> LocalResult<()> {
        if !self.is_persisted_successor()
            || !self.profile().persisted()
            || self.options.node.is_none()
            || self.started.is_some()
            || self.process.is_some()
            || self.consumer_gate.is_some()
        {
            return Err(LocalError::InvalidOptions);
        }
        self.persisted_work
            .as_ref()
            .ok_or(LocalError::Busy)?
            .path()?;
        Ok(())
    }

    pub fn advance_before_launch(mut self, instance: u64) -> LocalResult<Self> {
        self.check_before_launch()?;
        let node = self
            .options
            .node
            .as_mut()
            .ok_or(LocalError::InvalidOptions)?;
        if instance <= node.instance {
            return Err(LocalError::InvalidOptions);
        }
        node.instance = instance;
        Ok(self)
    }

    pub fn persisted_host_report(&self) -> LocalResult<PersistedHostReport> {
        if !self.registered {
            return Err(LocalError::Busy);
        }
        self.live_host_report()
    }

    /// Pin the replacement process even before its registration reaches RA.
    pub fn reopening_host_report(&self) -> LocalResult<PersistedHostReport> {
        if !self.is_persisted_successor()
            || self.profile() != Profile::PersistedStatefulPrimaryLifecycle
        {
            return Err(LocalError::InvalidOptions);
        }
        self.live_host_report()
    }

    fn live_host_report(&self) -> LocalResult<PersistedHostReport> {
        if !self.profile().persisted() || self.stopping || self.failure.is_some() {
            return Err(LocalError::Busy);
        }
        let node = self
            .options
            .node
            .as_ref()
            .ok_or(LocalError::InvalidOptions)?;
        let work = self.persisted_work.as_ref().ok_or(LocalError::NotStarted)?;
        work.path()?;
        Ok(PersistedHostReport {
            node_pid: std::process::id(),
            app_pid: self.process_status().ok_or(LocalError::NotStarted)?.pid,
            node_id: node.id.clone(),
            instance: node.instance,
            version: self
                .premise()
                .ok_or(LocalError::NotStarted)?
                .version
                .instance,
            package: self.package.as_ref().ok_or(LocalError::NotStarted)?.clone(),
            work: work.identity()?,
        })
    }
}

/// Retained by the original supervisor, independently of the Node's lifetime.
pub struct PersistedHostWatch {
    node_pid: u32,
    app_pid: u32,
    work: WatchedWork,
    successor: Option<Activation>,
}

impl PersistedHostWatch {
    pub fn observe(
        mut options: Options,
        node: ProcessStatus,
        report: PersistedHostReport,
    ) -> LocalResult<Self> {
        let context = options.node.as_ref().ok_or(LocalError::InvalidOptions)?;
        if !options.profile.persisted()
            || options.profile != report.package.profile
            || context.id != report.node_id
            || context.instance != report.instance
            || options
                .service_package_version_instance
                .is_some_and(|v| v != report.version)
            || node.pid != report.node_pid
            || node.exit_observed
            || node.termination_requested
            || report.app_pid == 0
            || report.app_pid == node.pid
        {
            return Err(LocalError::InvalidOptions);
        }
        options.service_package_version_instance = Some(report.version);
        let mut successor = Activation::new(options)?;
        successor.predecessor_package = Some(report.package);
        let path = successor
            .options
            .persisted_work_directory
            .as_ref()
            .ok_or(LocalError::InvalidOptions)?;
        let work = WatchedWork::observe(path, report.work)?;
        let deadline = Instant::now() + successor.options.cleanup_budget;
        if !OwnedApp::group_running(node.pid, deadline)?
            || !OwnedApp::group_running(report.app_pid, deadline)?
        {
            return Err(LocalError::Busy);
        }
        Ok(Self {
            node_pid: node.pid,
            app_pid: report.app_pid,
            work,
            successor: Some(successor),
        })
    }

    /// A surviving peer can fail over without opening the lost Node's storage.
    pub fn verify_exit(&self, node: ProcessStatus) -> LocalResult<()> {
        let next = self.successor.as_ref().ok_or(LocalError::Busy)?;
        let deadline = Instant::now() + next.options.cleanup_budget;
        if node.pid != self.node_pid
            || !node.exit_observed
            || !node.group_drained
            || !node.reaped
            || OwnedApp::group_running(self.node_pid, deadline)?
            || OwnedApp::group_running(self.app_pid, deadline)?
        {
            return Err(LocalError::Busy);
        }
        Ok(())
    }

    pub fn fence(&mut self, node: ProcessStatus) -> LocalResult<()> {
        self.verify_exit(node)?;
        let next = self.successor.as_mut().ok_or(LocalError::Busy)?;
        if next.persisted_work.is_none() {
            next.persisted_work = Some(self.work.claim()?);
        }
        next.persisted_work.as_ref().expect("claimed").path()?;
        Ok(())
    }

    pub fn take_successor(&mut self, instance: u64) -> LocalResult<Activation> {
        let next = self.successor.as_mut().ok_or(LocalError::Busy)?;
        next.persisted_work
            .as_ref()
            .ok_or(LocalError::Busy)?
            .path()?;
        let node = next
            .options
            .node
            .as_mut()
            .ok_or(LocalError::InvalidOptions)?;
        if instance <= node.instance {
            return Err(LocalError::InvalidOptions);
        }
        node.instance = instance;
        Ok(self.successor.take().expect("checked above"))
    }
}
