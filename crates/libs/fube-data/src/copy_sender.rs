// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/CopySender.cpp and CopyAsyncOperation.cpp
// at 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Forward copy and reverse copy context share bounded provider enumeration
//! and reliable delivery. Only forward copy owns the Build reply.

use std::{collections::BTreeMap, sync::Arc};

use fube_core::hosting::{
    CallLane, CallOrigin, CommandCleanup, DisposalBatch, DisposalTracker, ObjectPublication,
};
use tokio::time::Instant;

use super::{
    copy_context_receiver::CopyContextReceiver,
    maximum_copy_bytes,
    provider_jobs::{Completion, ProviderJobs},
    Charge, Reply, Shared,
};
use crate::{
    reliable_operation_sender::ReliableOperationSender,
    supervised::OwnedProvider,
    wire::{Actor, Body},
    Cancellation, Epoch, Error, IOperationDataStream, IStateProvider, OperationData, Result,
    Settings,
};

pub(super) enum CopyResult {
    Open(Result<(Arc<dyn IOperationDataStream>, ObjectPublication)>),
    Next(Result<(Option<OperationData>, Charge)>),
}

enum Stage {
    Establishing,
    Enumerating,
    Draining { finish: i64 },
}

enum Direction {
    State(Option<CopyContextReceiver>),
    Context,
}

struct PendingCopy {
    data: OperationData,
    _charge: Charge,
}

pub(super) struct CopySender {
    direction: Direction,
    epoch: Epoch,
    pub(super) horizon: i64,
    stage: Stage,
    sender: ReliableOperationSender,
    last: i64,
    pending: BTreeMap<i64, PendingCopy>,
    stream: Option<Arc<dyn IOperationDataStream>>,
    job: bool,
    disposal: DisposalBatch,
    cancellation: Cancellation,
    failed: Cancellation,
    reply: Option<Reply<()>>,
}

pub(super) enum CopyAck {
    Start,
    Progress { received: i64, applied: i64 },
}

impl CopySender {
    pub(super) fn new(
        settings: &Settings,
        epoch: Epoch,
        horizon: i64,
        persisted: bool,
        cancellation: Cancellation,
        reply: Reply<()>,
    ) -> Self {
        Self {
            direction: Direction::State(persisted.then(CopyContextReceiver::default)),
            epoch,
            horizon,
            stage: Stage::Establishing,
            cancellation,
            reply: Some(reply),
            ..Self::context(settings, epoch)
        }
    }

    pub(super) fn context(settings: &Settings, epoch: Epoch) -> Self {
        Self {
            direction: Direction::Context,
            epoch,
            horizon: 0,
            stage: Stage::Enumerating,
            sender: ReliableOperationSender::new(settings, 0),
            last: 0,
            pending: BTreeMap::new(),
            stream: None,
            job: false,
            disposal: DisposalBatch::default(),
            cancellation: Cancellation::default(),
            failed: Cancellation::default(),
            reply: None,
        }
    }

    pub(super) fn finish(&self) -> Option<i64> {
        match self.stage {
            Stage::Draining { finish } => Some(finish),
            _ => None,
        }
    }

    pub(super) fn snapshot_applied(&self) -> bool {
        self.finish().is_some() && self.sender.applied() == self.last
    }

    pub(super) fn complete(&self, replication_applied: i64) -> bool {
        self.snapshot_applied() && self.finish().is_some_and(|lsn| replication_applied >= lsn)
    }

    fn can_enumerate(&self) -> bool {
        matches!(self.stage, Stage::Enumerating) && !self.job
    }

    pub(super) fn holds_slot(&self) -> bool {
        self.building() || self.busy()
    }

    pub(super) fn building(&self) -> bool {
        self.reply.is_some()
    }

    pub(super) fn enumerating(&self) -> bool {
        self.job
    }

    pub(super) fn busy(&self) -> bool {
        self.job || !self.disposal.is_complete()
    }

    pub(super) fn cleanup(&self) -> Option<Arc<CommandCleanup>> {
        self.reply.as_ref().and_then(|reply| reply.cleanup.clone())
    }

    pub(super) fn cancel(&self) {
        self.cancellation.cancel();
    }

    pub(super) fn cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    pub(super) fn fail(&mut self, error: Error) {
        // Cancel enumeration, not RAP's command token: that would suppress
        // the failed Build reply as if the node had withdrawn the command.
        self.failed.cancel();
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(Err(error));
        }
    }

    pub(super) fn publish_success(&mut self) -> bool {
        if let Some(reply) = self.reply.take() {
            self.discard();
            if reply.send(Ok(())).is_err() {
                return false;
            }
            // The invocation token no longer owns this established session.
            self.cancellation = Cancellation::default();
        }
        true
    }

    pub(super) fn discard_cancelled(&mut self, disposal: &DisposalTracker) {
        if !self.job {
            let capture = disposal.capture();
            self.discard();
            self.disposal.append(capture.finish());
        }
    }

    pub(super) fn enumerate(
        &mut self,
        actor: Actor,
        session: u64,
        settings: &Settings,
        shared: &Shared,
        provider: &Arc<OwnedProvider>,
        jobs: &mut ProviderJobs,
    ) -> Result<()> {
        if !self.can_enumerate() {
            return Ok(());
        }
        let deadline = settings.callback_timeout;
        let origin = CallOrigin {
            engine: shared.engine_id,
            generation: shared.generation,
            session,
        };
        let permit = match shared
            .execution
            .reserve(CallLane::Provider, origin, deadline, false)
        {
            Ok(permit) => permit,
            Err(Error::ResourceLimit(_)) => return Ok(()),
            Err(error) => return Err(error),
        };
        let cancellation = self.cancellation.clone();
        let failed = self.failed.clone();
        let reverse = matches!(self.direction, Direction::Context);
        let complete = move |result| {
            if reverse {
                Completion::Context(result)
            } else {
                Completion::Copy {
                    actor,
                    session,
                    result,
                }
            }
        };
        if let Some(stream) = &self.stream {
            // Reserve the largest legal result before invoking GetNext.
            let budget = if reverse {
                &shared.context_budget
            } else {
                &shared.budget
            };
            let charge = match budget.acquire(maximum_copy_bytes(settings)) {
                Ok(charge) => charge,
                Err(Error::ResourceLimit(_)) => return Ok(()),
                Err(error) => return Err(error),
            };
            let stream = stream.clone();
            jobs.spawn(permit, deadline, async move {
                tokio::select! {
                    biased;
                    _ = failed.cancelled() => Err(Error::Closed),
                    _ = cancellation.cancelled() => Err(Error::Closed),
                    result = stream.get_next(cancellation.clone()) => result.map(|data| (data, charge)),
                }
            }, move |result| complete(CopyResult::Next(result)));
        } else {
            let provider = provider.clone();
            let horizon = self.horizon;
            let context = match &self.direction {
                Direction::State(Some(receiver)) => Some(receiver.stream()),
                _ => None,
            };
            jobs.spawn(
                permit,
                deadline,
                async move {
                    if cancellation.is_cancelled() || failed.is_cancelled() {
                        return Err(Error::Closed);
                    }
                    if reverse {
                        return provider.construct_copy_stream(|p| p.get_copy_context());
                    }
                    // Assignment can precede local Apply. Wait for the exact snapshot
                    // horizon within this callback's deadline, never rebase it.
                    while provider.get_last_committed_sequence_number()? < horizon {
                        tokio::select! {
                            _ = failed.cancelled() => return Err(Error::Closed),
                            _ = cancellation.cancelled() => return Err(Error::Closed),
                            _ = tokio::time::sleep(std::time::Duration::from_millis(2)) => {},
                        }
                    }
                    provider.construct_copy_stream(|p| p.get_copy_state(horizon, context))
                },
                move |result| complete(CopyResult::Open(result)),
            );
        }
        self.job = true;
        Ok(())
    }

    pub(super) fn finish_enumeration(
        &mut self,
        result: CopyResult,
        cleanup_required: bool,
        disposal: &DisposalTracker,
        settings: &Settings,
        assigned: i64,
    ) -> Result<()> {
        self.job = false;
        if cleanup_required || self.cancelled() {
            let capture = disposal.capture();
            drop(result);
            self.disposal.append(capture.finish());
            return Ok(());
        }
        match result {
            CopyResult::Open(result) => {
                let (stream, publication) = result?;
                publication.accept()?;
                self.stream = Some(stream);
                Ok(())
            }
            CopyResult::Next(result) => {
                let (data, charge) = result?;
                self.enqueue(settings, data, charge, assigned)
            }
        }
    }

    pub(super) fn enqueue(
        &mut self,
        settings: &Settings,
        data: Option<OperationData>,
        mut charge: Charge,
        assigned: i64,
    ) -> Result<()> {
        if !self.can_enumerate() {
            return Err(Error::Protocol("copy item outside enumeration"));
        }
        let last = data.is_none();
        let data = match data {
            Some(data) => data,
            None => OperationData::new(Vec::new())?,
        };
        if data.bytes() > settings.operation_bytes
            || data.segments().len() > settings.operation_segments
            || data.retained_bytes() > charge.bytes.num_permits()
        {
            return Err(Error::ResourceLimit("provider copy item"));
        }
        charge.bytes = charge.bytes.split(data.retained_bytes()).unwrap();
        self.last = self
            .last
            .checked_add(1)
            .filter(|lsn| *lsn < i64::MAX - 1)
            .ok_or(Error::InvalidInput("copy sequence exhausted"))?;
        if last {
            self.stage = Stage::Draining { finish: assigned };
            self.stream = None;
        }
        self.pending.insert(
            self.last,
            PendingCopy {
                data,
                _charge: charge,
            },
        );
        Ok(())
    }

    pub(super) fn discard(&mut self) {
        if let Direction::State(receiver) = &mut self.direction {
            receiver.take();
        }
        self.stream = None;
        self.pending.clear();
    }

    pub(super) fn retry_at(&self) -> Option<Instant> {
        self.sender.retry_at()
    }

    pub(super) fn establishing(&self) -> bool {
        matches!(self.stage, Stage::Establishing)
    }

    pub(super) fn start_sent(&self) -> bool {
        self.establishing() && self.sender.maximum_sent() > 0
    }

    pub(super) fn drive(
        &mut self,
        settings: &Settings,
        now: Instant,
        target: i64,
        send: &impl Fn(Body) -> Result<()>,
    ) -> bool {
        if self.establishing() {
            return self.sender.drive(settings, now, 1..=1, false, |_| {
                send(Body::StartCopy {
                    epoch: self.epoch,
                    target,
                    start: self.horizon + 1,
                })
            });
        }
        let eos = self.finish().map(|_| self.last);
        self.sender
            .drive(settings, now, 1..=self.last, false, |sequence| {
                let data = self.pending[&sequence].data.to_segments();
                let last = eos == Some(sequence);
                if matches!(self.direction, Direction::Context) {
                    return send(Body::CopyContext {
                        sequence,
                        data,
                        last,
                    });
                }
                send(Body::Copy {
                    epoch: self.epoch,
                    target,
                    sequence,
                    data,
                    last,
                })
            })
    }

    pub(super) fn receive_context(
        &mut self,
        settings: &Settings,
        shared: &Shared,
        sequence: i64,
        data: Vec<Vec<u8>>,
        last: bool,
    ) -> Result<Option<i64>> {
        let Direction::State(Some(receiver)) = &self.direction else {
            return Ok(None);
        };
        if !self.building() || self.cancelled() || (self.establishing() && !self.start_sent()) {
            return Ok(None);
        }
        let received = receiver.receive(settings, &shared.context_budget, sequence, data, last)?;
        if self.establishing() {
            self.sender = ReliableOperationSender::new(settings, 0);
            self.stage = Stage::Enumerating;
        }
        Ok(Some(received))
    }

    pub(super) fn acknowledge_context(&mut self, settings: &Settings, sequence: i64) {
        if self.sender.accepts_ack(sequence, sequence) {
            self.acknowledge(
                settings,
                CopyAck::Progress {
                    received: sequence,
                    applied: sequence,
                },
                0,
            );
            if self.snapshot_applied() {
                self.cancel();
            }
        }
    }

    pub(super) fn validate_ack(&self, received: i64, applied: i64) -> Option<CopyAck> {
        if received < -1
            || applied < -1
            || (applied == -1 && received != -1)
            || (received >= 0 && applied > received)
        {
            return None;
        }
        if self.establishing() {
            // A retry may report an old copy. It proves contact, not progress.
            return self.start_sent().then_some(CopyAck::Start);
        }
        let decode = |lsn| {
            if lsn == -1 {
                self.finish().map(|_| self.last)
            } else {
                Some(lsn)
            }
        };
        let (received, applied) = (decode(received)?, decode(applied)?);
        self.sender
            .accepts_ack(received, applied)
            .then_some(CopyAck::Progress { received, applied })
    }

    pub(super) fn acknowledge(
        &mut self,
        settings: &Settings,
        ack: CopyAck,
        replication_received: i64,
    ) {
        match ack {
            CopyAck::Start
                if replication_received >= self.horizon
                    && matches!(self.direction, Direction::State(None)) =>
            {
                self.sender = ReliableOperationSender::new(settings, 0);
                self.stage = Stage::Enumerating;
            }
            CopyAck::Start => {}
            CopyAck::Progress { received, applied } => {
                self.sender.acknowledge(settings, received, applied);
                while self
                    .pending
                    .first_key_value()
                    .is_some_and(|(&lsn, _)| lsn <= received)
                {
                    self.pending.pop_first();
                }
            }
        }
    }

    pub(super) fn progress(&self) -> (i64, i64) {
        let encode = |lsn| {
            if self.finish().is_some() && lsn == self.last {
                -1
            } else {
                lsn
            }
        };
        (
            encode(self.sender.received()),
            encode(self.sender.applied()),
        )
    }
}
