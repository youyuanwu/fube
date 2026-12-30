use crate::{
    management::{self, Client, RestartHandoff},
    process_control::{self, NodeControl},
    profile::*,
    status::ClusterStatus,
    Cluster, Command, CommandAction, Observed, OperationOutcome,
};
use serde_json::{json, Value};
use std::{future::Future, pin::Pin, task::Poll, time::Duration};
use tokio::time::Instant;

#[cfg(test)]
mod tests;

enum Completion {
    Checked(Client, Result<()>),
    Prepared(Client, Result<()>),
    Suspended(Client, Result<RestartHandoff>),
    Started(Client, Result<()>),
}

type Work = Pin<Box<dyn Future<Output = Completion> + Send>>;

enum Phase {
    Working(&'static str, Work),
    Waiting(Box<RestartHandoff>),
    OriginalInventory,
    Preparing,
    Reconciling,
    Failed(String),
}

pub(crate) struct Restart {
    op: String,
    phase: Phase,
    status: ClusterStatus,
    previous_pid: u32,
    sequence: u64,
    deadline: Instant,
    effects_started: bool,
}

impl Restart {
    pub(crate) fn pending(&self) -> bool {
        !matches!(self.phase, Phase::Failed(_))
    }

    pub(crate) fn status(&self, current: ClusterStatus) -> ClusterStatus {
        let mut status = if matches!(self.phase, Phase::Reconciling | Phase::Failed(_)) {
            current
        } else {
            self.status.clone()
        };
        for node in &mut status.nodes {
            node.observed = Observed::Unknown;
            node.endpoint = None;
            node.link_alive = false;
        }
        status.configuration.ready = false;
        status.details.insert(
            "fm_restart".into(),
            json!({
                "op":self.op,
                "phase":match &self.phase {
                    Phase::Working(phase, _) => *phase,
                    Phase::Waiting(_) => "waiting_for_nodes",
                    Phase::OriginalInventory => "reconciling_original_inventory",
                    Phase::Preparing => "draining_nodes",
                    Phase::Reconciling => "reconciling",
                    Phase::Failed(_) => "failed",
                },
                "previous_pid":self.previous_pid,
                "error":match &self.phase { Phase::Failed(error) => Some(error), _ => None },
            }),
        );
        status
    }
}

impl Cluster {
    pub(crate) fn check_fm_restart(&self) -> Result<()> {
        if self.ra_restart.is_some() {
            return Err("RA restart owns progress; lifecycle controls are fenced until reconciliation completes".into());
        }
        if self.fm_restart.is_some() {
            return Err("FM restart owns progress; lifecycle controls are fenced until reconciliation completes".into());
        }

        Ok(())
    }

    /// Restart only FM; the original Node/application owners remain alive.
    pub async fn restart_fm(&mut self, op: &str) -> Result<Value> {
        self.execute(Command::new(op, CommandAction::RestartFm))
            .await
    }

    pub(crate) async fn restart_fm_owned(&mut self, op: &str) -> Result<Value> {
        self.check_fm_restart()?;
        let previous_pid = self
            .remote
            .as_ref()
            .ok_or("FM restart requires separate-process mode")?
            .process
            .as_ref()
            .ok_or("FM process not started")?
            .pid();
        self.fm_restart_sequence = self
            .fm_restart_sequence
            .checked_add(1)
            .ok_or("FM restart sequence exhausted")?;
        let remote = self.remote.take().expect("checked original FM owner");
        let status = remote.status_typed();
        self.fm_restart = Some(Restart {
            op: op.into(),
            phase: Phase::Working(
                "checking",
                Box::pin(async move {
                    let mut remote = remote;
                    let result = remote
                        .request(management::Operation::CheckFmRestart)
                        .await
                        .map(|_| ());
                    Completion::Checked(remote, result)
                }),
            ),
            status,
            previous_pid,
            sequence: self.fm_restart_sequence,
            deadline: Instant::now() + Duration::from_secs(40),
            effects_started: false,
        });
        loop {
            self.advance_fm_restart().await;
            if let Some(result) = self
                .driver_commands
                .iter()
                .find(|(command, _)| command.op == op)
                .and_then(|(_, result)| result.as_ref())
            {
                return result.clone().map(|outcome| outcome.json());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    pub(crate) async fn advance_fm_restart(&mut self) {
        let Some(restart) = &mut self.fm_restart else {
            return;
        };
        if !restart.pending() {
            return;
        }
        let completion = match &mut restart.phase {
            Phase::Working(_, work) => {
                std::future::poll_fn(|context| {
                    Poll::Ready(match work.as_mut().poll(context) {
                        Poll::Ready(result) => Some(result),
                        Poll::Pending => None,
                    })
                })
                .await
            }
            _ => None,
        };
        let result = match completion {
            Some(Completion::Checked(remote, result)) => {
                self.remote = Some(remote);
                match result {
                    Ok(()) => {
                        let restart = self.fm_restart.as_mut().expect("retained restart");
                        restart.effects_started = true;
                        let mut remote = self.remote.take().expect("checked original FM owner");
                        restart.phase = Phase::Working(
                            "reconciling_original_inventory",
                            Box::pin(async move {
                                let result = remote
                                    .request(management::Operation::ReconcileFmRestart)
                                    .await
                                    .map(|_| ());
                                Completion::Prepared(remote, result)
                            }),
                        );
                        Ok(())
                    }
                    Err(error) => Err(error),
                }
            }
            Some(Completion::Prepared(remote, result)) => {
                self.remote = Some(remote);
                match result {
                    Ok(()) => {
                        let restart = self.fm_restart.as_mut().expect("retained restart");
                        restart.deadline = Instant::now() + Duration::from_secs(35);
                        restart.phase = Phase::OriginalInventory;
                        Ok(())
                    }
                    Err(error) => Err(error),
                }
            }
            Some(Completion::Suspended(remote, result)) => {
                self.remote = Some(remote);
                match result {
                    Ok(handoff) => {
                        let restart = self.fm_restart.as_mut().expect("retained restart");
                        restart.deadline = Instant::now() + Duration::from_secs(20);
                        restart.phase = Phase::Waiting(Box::new(handoff));
                        self.prepare_fm_reconnect()
                    }
                    Err(error) => Err(error),
                }
            }
            Some(Completion::Started(remote, result)) => {
                self.remote = Some(remote);
                match result {
                    Ok(()) => {
                        let restart = self.fm_restart.as_mut().expect("retained restart");
                        restart.deadline = Instant::now() + Duration::from_secs(35);
                        restart.phase = Phase::Reconciling;
                        Ok(())
                    }
                    Err(error) => Err(error),
                }
            }
            None => self.advance_fm_reconnect().await,
        };
        if let Err(error) = result {
            eprintln!("planned FM restart failed: {error}");
            let restart = self.fm_restart.as_mut().expect("failed retained restart");
            let op = restart.op.clone();
            let effects_started = restart.effects_started;
            restart.phase = Phase::Failed(error.clone());
            if let Some((_, result)) = self
                .driver_commands
                .iter_mut()
                .find(|(command, _)| command.op == op)
            {
                *result = Some(Err(error));
            }
            if !effects_started {
                self.fm_restart = None;
            }
        }
    }

    fn prepare_fm_reconnect(&mut self) -> Result<()> {
        let restart = self.fm_restart.as_ref().ok_or("missing FM restart owner")?;
        let Phase::Waiting(handoff) = &restart.phase else {
            return Err("FM reconnect requires positive predecessor close".into());
        };
        if handoff.metadata.len() != self.manager.children.len() {
            return Err("FM restart handoff changed the Node pool".into());
        }

        for (index, metadata) in handoff.metadata.iter().enumerate() {
            let child = &mut self.manager.children[index];
            if metadata.pid != child.node_pid
                || metadata.node != child.launch.node
                || metadata.deployment != child.launch.deployment
                || metadata.session != child.launch.session
                || child.metadata.as_ref().is_none_or(|old| {
                    old.address != metadata.address || old.peer_addresses != metadata.peer_addresses
                })
            {
                return Err("FM restart handoff is not from the original Node/host owners".into());
            }
            child.metadata = Some(metadata.clone());
            let process = self.processes[index]
                .as_mut()
                .ok_or("missing original Node process owner")?;
            process.check_alive().map_err(err)?;
            process_control::send(
                process,
                &child.launch,
                NodeControl::ReconnectFm {
                    sequence: restart.sequence,
                },
            )?;
        }
        Ok(())
    }

    fn prepare_nodes_to_drain(&mut self) -> Result<()> {
        let sequence = self
            .fm_restart
            .as_ref()
            .ok_or("missing FM restart owner")?
            .sequence;
        for (child, process) in self.manager.children.iter().zip(&mut self.processes) {
            process_control::send(
                process
                    .as_mut()
                    .ok_or("missing original Node process owner")?,
                &child.launch,
                NodeControl::PrepareFmReconnect { sequence },
            )?;
        }
        Ok(())
    }

    async fn advance_fm_reconnect(&mut self) -> Result<()> {
        let restart = self.fm_restart.as_ref().ok_or("missing FM restart owner")?;
        match &restart.phase {
            Phase::OriginalInventory => {
                if Instant::now() >= restart.deadline {
                    return Err("original FM live-inventory reconciliation deadline".into());
                }
                let remote = self.remote.as_mut().ok_or("missing original FM owner")?;
                remote
                    .poll_status_until(
                        (Instant::now() + Duration::from_millis(5)).min(restart.deadline),
                    )
                    .await?;
                let status = remote.status_typed();
                if status
                    .generation_handshake
                    .as_ref()
                    .is_none_or(|round| round.complete)
                    && status
                        .details
                        .get("fm_store")
                        .is_some_and(|store| store["state"] == "ready")
                {
                    let restart = self.fm_restart.as_mut().expect("retained restart");
                    restart.phase = Phase::Preparing;
                    restart.deadline = Instant::now() + Duration::from_secs(20);
                    self.prepare_nodes_to_drain()?;
                }
                Ok(())
            }
            Phase::Preparing => {
                if Instant::now() >= restart.deadline {
                    return Err("original Node/FM semantic drain deadline".into());
                }
                self.remote
                    .as_mut()
                    .ok_or("missing original FM owner")?
                    .poll_status_until(
                        (Instant::now() + Duration::from_millis(5)).min(restart.deadline),
                    )
                    .await?;
                for child in &self.manager.children {
                    let path = child.launch.directory.join("fm-prepared.json");
                    if !path.try_exists().map_err(err)? {
                        return Ok(());
                    }
                    let receipt: FmReconnectReceipt = read_json(&path)?;
                    if receipt.sequence < restart.sequence {
                        return Ok(());
                    }
                    if receipt.sequence != restart.sequence
                        || receipt.deployment != child.launch.deployment
                        || receipt.session != child.launch.session
                        || receipt.node != child.launch.node
                        || receipt.node_pid != child.node_pid
                    {
                        return Err("FM drain receipt is not from its original Node/attempt".into());
                    }
                }
                let mut remote = self.remote.take().ok_or("missing original FM owner")?;
                self.fm_restart.as_mut().expect("retained restart").phase = Phase::Working(
                    "suspending",
                    Box::pin(async move {
                        let result = remote.suspend().await;
                        Completion::Suspended(remote, result)
                    }),
                );
                Ok(())
            }
            Phase::Waiting(handoff) => {
                if Instant::now() >= restart.deadline {
                    return Err("original Node FM-reconnect quiescence deadline".into());
                }
                for (index, child) in self.manager.children.iter().enumerate() {
                    self.processes[index]
                        .as_mut()
                        .ok_or("missing original Node owner")?
                        .check_alive()
                        .map_err(err)?;
                    let path = child.launch.directory.join("fm-reconnect.json");
                    if !path.try_exists().map_err(err)? {
                        return Ok(());
                    }
                    let receipt: FmReconnectReceipt = read_json(&path)?;
                    if receipt.sequence < restart.sequence {
                        return Ok(());
                    }
                    if receipt.sequence != restart.sequence
                        || receipt.deployment != child.launch.deployment
                        || receipt.session != child.launch.session
                        || receipt.node != child.launch.node
                        || receipt.node_pid != child.node_pid
                    {
                        return Err(
                            "FM reconnect receipt is not from the original Node/attempt".into()
                        );
                    }
                }
                let executable = self
                    .fm_executable
                    .clone()
                    .ok_or("missing owned FM executable")?;
                let path = self.config.root.join("deployment/fm.json");
                write_json_bounded(
                    &path,
                    &management::Manifest {
                        schema_version: 1,
                        launches: self
                            .manager
                            .children
                            .iter()
                            .map(|child| child.launch.directory.join("launch.json"))
                            .collect(),
                        recovery_mode: self.manager.ledger.recovery_mode,
                        resume: Some((**handoff).clone()),
                    },
                    management::MAX_MANAGEMENT_RESPONSE_BYTES,
                )?;
                let mut client = Client::new(restart.status.clone());
                self.fm_restart.as_mut().expect("retained restart").phase = Phase::Working(
                    "starting",
                    Box::pin(async move {
                        let result = client.start(&executable, &path).await;
                        Completion::Started(client, result)
                    }),
                );
                Ok(())
            }
            Phase::Reconciling => {
                if Instant::now() >= restart.deadline {
                    return Err("FM restart live-inventory reconciliation deadline".into());
                }
                let remote = self.remote.as_mut().ok_or("missing replacement FM owner")?;
                remote
                    .poll_status_until(
                        (Instant::now() + Duration::from_millis(5)).min(restart.deadline),
                    )
                    .await?;
                let status = remote.status_typed();
                if status
                    .generation_handshake
                    .as_ref()
                    .is_some_and(|generation| generation.complete)
                    && status.nodes.iter().all(|node| {
                        node.link_alive
                            && matches!(node.observed, Observed::Running | Observed::Absent)
                    })
                {
                    let op = restart.op.clone();
                    let outcome: OperationOutcome = serde_json::from_value(json!({
                        "op":op,"state":"complete","kind":"fm_restart",
                        "previous_pid":restart.previous_pid,
                        "pid":remote.process.as_ref().map(|process| process.pid()),
                        "nodes_restarted":false,
                    }))
                    .map_err(err)?;
                    self.driver_commands
                        .iter_mut()
                        .find(|(command, _)| command.op == op)
                        .ok_or("FM restart lost its original supervisor operation")?
                        .1 = Some(Ok(outcome));
                    self.fm_restart = None;
                }
                Ok(())
            }
            Phase::Working(_, _) | Phase::Failed(_) => Ok(()),
        }
    }
}
