// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Replicator.ChangeRoleAsyncOperation, SecondaryReplicator.UpdateEpochAsyncOperation
//! and Replicator.OnDatalossAsyncOperation, serialized by the engine owner.

use super::*;
use crate::replicator_state::EpochPlan;

enum Kind {
    Epoch {
        epoch: Epoch,
        // UpdateEpoch has no target. In particular, an idle secondary may
        // become active while the update is waiting for application ACKs.
        target: Option<ReplicaRole>,
        boundary: i64,
        reply: Reply<()>,
    },
    Barrier {
        epoch: Epoch,
        boundary: i64,
    },
    Loss(Reply<bool>),
}

enum Work {
    Admit,
    Update(Epoch),
    Loss,
}

pub(super) enum ControlResult {
    Epoch,
    Loss(Option<i64>),
}

pub(super) struct Control {
    kind: Kind,
    pub(super) cancellation: Cancellation,
    pub(super) started: Instant,
    running: bool,
    // A frozen secondary drain may cross multiple original-operation epochs.
    drain_barrier: Option<(Epoch, i64)>,
    execution: Option<OwnedCallPermit>,
    disposal: DisposalBatch,
}

impl Control {
    fn new(kind: Kind, cancellation: Cancellation, execution: Option<OwnedCallPermit>) -> Self {
        Self {
            kind,
            cancellation,
            started: Instant::now(),
            running: false,
            drain_barrier: None,
            execution,
            disposal: DisposalBatch::default(),
        }
    }

    pub(super) fn barrier(pending: &mut Option<Self>, epoch: Epoch, boundary: i64) {
        if let Some(control) = pending {
            control.drain_barrier = Some((epoch, boundary));
        } else {
            *pending = Some(Self::new(
                Kind::Barrier { epoch, boundary },
                Cancellation::default(),
                None,
            ));
        }
    }

    pub(super) fn freezes_replication(&self) -> bool {
        matches!(self.kind, Kind::Epoch { .. })
    }

    pub(super) fn dispatch_through(&self) -> Option<i64> {
        match self.kind {
            Kind::Epoch { boundary, .. } if !self.running && self.drain_barrier.is_none() => {
                Some(boundary)
            }
            _ => None,
        }
    }

    pub(super) fn waiting_for_disposal(&self) -> bool {
        !self.disposal.is_complete()
    }

    pub(super) fn fail(self, error: Error) {
        match self.kind {
            Kind::Epoch { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Kind::Loss(reply) => {
                let _ = reply.send(Err(error));
            }
            Kind::Barrier { .. } => {}
        }
    }

    fn cleanup(&self) -> Option<Arc<CommandCleanup>> {
        match &self.kind {
            Kind::Epoch { reply, .. } => reply.cleanup.clone(),
            Kind::Loss(reply) => reply.cleanup.clone(),
            Kind::Barrier { .. } => None,
        }
    }

    fn work(&self, current: ReplicaRole, assigned: i64) -> (Work, i64) {
        if let Some((epoch, boundary)) = self.drain_barrier {
            return (Work::Update(epoch), boundary);
        }
        match self.kind {
            Kind::Epoch {
                epoch,
                target,
                boundary,
                ..
            } => {
                // A secondary admission epoch is not a provider epoch.
                let work = if target.unwrap_or(current) == ReplicaRole::Primary {
                    Work::Update(epoch)
                } else {
                    Work::Admit
                };
                (work, boundary)
            }
            Kind::Barrier { epoch, boundary } => (Work::Update(epoch), boundary),
            Kind::Loss(_) => (Work::Loss, assigned),
        }
    }
}

impl Owner {
    pub(super) fn begin_epoch(
        &mut self,
        epoch: Epoch,
        target: Option<ReplicaRole>,
        cancellation: Cancellation,
        reply: Reply<()>,
    ) {
        #[cfg(any(test, feature = "test-hooks"))]
        self.shared.epoch_entries.fetch_add(1, Ordering::AcqRel);
        if cancellation.is_cancelled() {
            let _ = reply.send(Err(Error::Closed));
            return;
        }
        let pending = self
            .control
            .as_ref()
            .and_then(|control| match control.kind {
                Kind::Epoch {
                    epoch,
                    target: None,
                    ..
                } => Some(epoch),
                _ => None,
            });
        let minimum = self
            .epoch
            .max(
                self.secondary
                    .as_ref()
                    .map(SecondaryReplicator::primary_epoch),
            )
            .max(pending);
        let (next, action) = match self.state.plan_epoch(epoch, minimum, target) {
            Ok(EpochPlan::Complete(state)) => {
                self.state = state;
                let _ = reply.send(Ok(()));
                return;
            }
            Ok(EpochPlan::Drain { next, action }) => (next, action),
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        };
        if self.control.is_some() {
            let _ = reply.send(Err(Error::ResourceLimit("provider control callback")));
            return;
        }
        if action == Some(RoleTransition::CreateInitialPrimary)
            && !self.queue.history().is_initialized()
        {
            let Some(initial) = self.initial_progress else {
                let _ = reply.send(Err(Error::InvalidInput(
                    "first primary progress is uninitialized",
                )));
                return;
            };
            if let Err(error) = self.queue.initialize(initial) {
                let _ = reply.send(Err(error.clone()));
                self.fail(error);
                return;
            }
        }
        if action != Some(RoleTransition::CloseSecondary)
            && self
                .secondary
                .as_ref()
                .is_some_and(|s| !s.copy.is_complete())
        {
            let error = Error::Protocol("epoch or promotion during unfinished copy");
            let _ = reply.send(Err(error.clone()));
            self.fail(error);
            return;
        }
        if action == Some(RoleTransition::DemotePrimaryToSecondary) {
            if let Err(error) = self.queue.validate_demotion() {
                let _ = reply.send(Err(error));
                return;
            }
        }
        let boundary = if self.state.role() == ReplicaRole::Primary {
            self.queue.progress().assigned
        } else {
            // A contiguous received operation may already have been
            // committed by the old primary and a different secondary.
            // Provider capture backpressure cannot authorize its loss.
            self.queue.progress().received
        };
        if matches!(
            action,
            Some(RoleTransition::ClosePrimary | RoleTransition::DemotePrimaryToSecondary)
        ) {
            self.primary.begin_close();
            if action == Some(RoleTransition::ClosePrimary) {
                self.jobs.cancel();
            }
        }
        self.state = next;
        self.control = Some(Control::new(
            Kind::Epoch {
                epoch: epoch.primary(),
                target,
                boundary,
                reply,
            },
            cancellation,
            None,
        ));
    }

    pub(super) fn begin_loss(
        &mut self,
        cancellation: Cancellation,
        reply: Reply<bool>,
        execution: Option<OwnedCallPermit>,
    ) {
        if cancellation.is_cancelled() {
            let _ = reply.send(Err(Error::Closed));
        } else if self.control.is_some() {
            let _ = reply.send(Err(Error::InvalidInput(
                "data loss requires an idle primary control slot",
            )));
        } else if let Err(error) = self.state.begin_data_loss() {
            let _ = reply.send(Err(error));
        } else {
            self.control = Some(Control::new(Kind::Loss(reply), cancellation, execution));
        }
    }

    pub(super) fn start_control(&mut self) -> Result<()> {
        let Some(control) = &mut self.control else {
            return Ok(());
        };
        if control.running {
            return Ok(());
        }
        let cleanup = control.cleanup();
        let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
        let current = self.state.role();
        let target = match control.kind {
            Kind::Epoch { target, .. } => target,
            _ => None,
        };
        let (work, boundary) = control.work(current, self.queue.progress().assigned);
        if matches!(target, Some(ReplicaRole::Primary | ReplicaRole::None)) {
            if let Some(sender) = &mut self.context_sender {
                sender.cancel();
                sender.discard_cancelled(&self.shared.disposal);
                if sender.busy() {
                    return Ok(());
                }
                self.context_sender = None;
            }
        }
        if current == ReplicaRole::Primary && target.is_some() {
            if target == Some(ReplicaRole::None)
                && (self.primary.replay_running() || self.jobs.busy())
            {
                return Ok(());
            }
            if self
                .primary
                .replicas
                .sessions()
                .any(|peer| peer.build.as_ref().is_some_and(|build| build.busy()))
            {
                return Ok(());
            }
            let capture = self.shared.disposal.capture();
            for peer in self.primary.replicas.sessions_mut() {
                if let Some(build) = peer.build.as_mut() {
                    build.discard();
                    build.fail(Error::Closed);
                }
            }
            control.disposal.append(capture.finish());
        }
        if control.waiting_for_disposal() {
            return Ok(());
        }
        if target == Some(ReplicaRole::Primary) && control.drain_barrier.is_none() {
            if self
                .secondary
                .as_ref()
                .is_some_and(|s| !s.replication.dispatched_through(boundary))
            {
                return Ok(());
            }
            // Successful dispatch EOS must precede the service processing/ACK
            // drain: upper consumers may flush held ACKs only after EOS.
            self.delivery.finish_dispatch();
        }
        if target != Some(ReplicaRole::None)
            && current != ReplicaRole::Primary
            && self.queue.progress().applied < boundary
        {
            return Ok(());
        }
        if matches!(work, Work::Admit) {
            return self.finish_control(Ok(ControlResult::Epoch));
        }
        let deadline = self
            .settings
            .callback_timeout
            .saturating_sub(control.started.elapsed());
        if deadline.is_zero() {
            control.cancellation.cancel();
            return Err(Error::Timeout);
        }
        let permit = match control.execution.take() {
            Some(permit) => permit,
            None => match self.shared.execution.reserve(
                CallLane::Provider,
                CallOrigin {
                    engine: self.shared.engine_id,
                    generation: self.shared.generation,
                    session: 0,
                },
                deadline,
                false,
            ) {
                Ok(permit) => permit,
                Err(Error::ResourceLimit(_)) => return Ok(()),
                Err(error) => return Err(error),
            },
        };
        control.running = true;
        let provider = self.provider.as_ref().unwrap().clone();
        let cancellation = control.cancellation.clone();
        if let Work::Update(epoch) = work {
            self.jobs.spawn(permit, deadline, async move {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => Err(Error::Closed),
                    result = async { provider.update_epoch(epoch, boundary, cancellation.clone()).await } => result,
                }
            }, Completion::Epoch);
        } else {
            self.jobs.spawn(
                permit,
                deadline,
                async move {
                    tokio::select! {
                        biased;
                        _ = cancellation.cancelled() => Err(Error::Closed),
                        result = async {
                            if provider.on_data_loss(cancellation.clone()).await? {
                                provider.get_last_committed_sequence_number().map(Some)
                            } else {
                                Ok(None)
                            }
                        } => result,
                    }
                },
                Completion::DataLoss,
            );
        }
        Ok(())
    }

    pub(super) fn finish_control(&mut self, result: Result<ControlResult>) -> Result<()> {
        let _capture = self.shared.disposal.capture();
        let cleanup = self.control.as_ref().and_then(Control::cleanup);
        let _enrollment = cleanup.as_ref().map(|cleanup| cleanup.enter());
        // Preserve the reply until disposal/terminal cleanup when a callback
        // fails, rather than accidentally dropping it as a successful barrier.
        if self
            .control
            .as_ref()
            .is_some_and(|control| control.started.elapsed() >= self.settings.callback_timeout)
        {
            if let Some(control) = &self.control {
                control.cancellation.cancel();
            }
            return Err(Error::Timeout);
        }
        let value = result?;
        if let Some(control) = self.control.as_mut() {
            if let Some((epoch, boundary)) = control.drain_barrier {
                if !matches!(value, ControlResult::Epoch) {
                    return Err(Error::Protocol("provider drain barrier result mismatch"));
                }
                if control.cancellation.is_cancelled() {
                    return Err(Error::Protocol("provider drain barrier canceled"));
                }
                self.secondary
                    .as_mut()
                    .ok_or(Error::Closed)?
                    .replication
                    .finish_epoch(epoch, boundary, self.queue.progress().applied)?;
                control.drain_barrier = None;
                control.running = false;
                return Ok(());
            }
        }
        let control = self
            .control
            .take()
            .ok_or(Error::Protocol("orphan provider control"))?;
        if control.cancellation.is_cancelled() {
            self.control = Some(control);
            return Err(Error::Protocol("provider control canceled at publication"));
        }
        match (control.kind, value) {
            (
                Kind::Epoch {
                    epoch,
                    target,
                    boundary,
                    reply,
                },
                ControlResult::Epoch,
            ) => {
                let role = target.unwrap_or(self.state.role());
                self.transfer_role(role, epoch, boundary)?;
                if control.started.elapsed() >= self.settings.callback_timeout {
                    let _ = reply.send(Err(Error::Timeout));
                    return Err(Error::Timeout);
                }
                if target.is_some() {
                    self.state.finish_change()?;
                }
                self.epoch = Some(epoch);
                let _ = reply.send(Ok(()));
            }
            (Kind::Barrier { epoch, boundary }, ControlResult::Epoch) => {
                self.secondary
                    .as_mut()
                    .ok_or(Error::Closed)?
                    .replication
                    .finish_epoch(epoch, boundary, self.queue.progress().applied)?;
            }
            (Kind::Loss(reply), ControlResult::Loss(authoritative)) => {
                if let Some(authoritative) = authoritative {
                    self.primary.cancel_pending(Error::Closed);
                    self.shared.revision.fetch_add(1, Ordering::AcqRel);
                    self.queue.reset(authoritative)?;
                    self.charges.clear();
                    if self
                        .primary
                        .replicas
                        .sessions()
                        .any(|peer| peer.build.as_ref().is_some_and(|build| build.enumerating()))
                    {
                        let _ =
                            reply.send(Err(Error::Protocol("data loss during copy enumeration")));
                        return Err(Error::Protocol("data loss during copy enumeration"));
                    }
                    self.primary.replicas.retire_all(&self.transport)?;
                }
                if control.started.elapsed() >= self.settings.callback_timeout {
                    let _ = reply.send(Err(Error::Timeout));
                    return Err(Error::Timeout);
                }
                self.state.finish_data_loss()?;
                let _ = reply.send(Ok(authoritative.is_some()));
            }
            (kind, _) => {
                self.control = Some(Control { kind, ..control });
                return Err(Error::Protocol("provider control result mismatch"));
            }
        }
        Ok(())
    }

    fn transfer_role(&mut self, role: ReplicaRole, epoch: Epoch, boundary: i64) -> Result<()> {
        if self.state.role() != ReplicaRole::Primary && role != ReplicaRole::None {
            if role == ReplicaRole::Primary {
                self.queue.promote(boundary)?;
                self.primary.replicas.promote(boundary);
            } else {
                self.queue.discard_out_of_order(boundary)?;
            }
            self.charges.retain(|sequence, _| *sequence <= boundary);
        }
        if role != self.state.role() || self.epoch != Some(epoch) {
            self.shared.revision.fetch_add(1, Ordering::AcqRel);
            self.delivery.clear_pending();
        }
        if role == ReplicaRole::ActiveSecondary && self.state.role() == ReplicaRole::Primary {
            self.queue.demote()?;
            self.secondary = Some(SecondaryReplicator::transferred(
                self.settings.clone(),
                epoch,
                self.queue.progress(),
            )?);
            *self.shared.streams.lock().unwrap() =
                self.delivery.transferred(self.settings.provider_operations);
        }
        if role == ReplicaRole::Primary {
            if self.state.role() != ReplicaRole::Primary {
                self.secondary = None;
                self.copy_charges.clear();
            }
        } else if role == ReplicaRole::None {
            // Removal aborts buffered delivery, unlike promotion. The
            // revision fence above rejects application-held late ACKs.
            self.shared.streams.lock().unwrap().shutdown();
            self.queue.retire();
            self.charges.clear();
            self.primary.replicas.retire_all(&self.transport)?;
            self.delivery.finish_dispatch();
            self.secondary = None;
            self.copy_charges.clear();
        }
        Ok(())
    }
}
