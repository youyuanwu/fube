// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/CopySender.cpp and CopyAsyncOperation.cpp
// at 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Primary-side volatile copy. StartCopy and the copy stream have separate
//! sequence spaces. The null item fixes both the copy EOS and replication tail.

use std::{collections::BTreeMap, sync::Arc};

use fube_core::hosting::DisposalBatch;
use tokio::time::Instant;

use super::{Charge, Reply};
use crate::{
    reliable_operation_sender::ReliableOperationSender, wire::Body, Cancellation, Epoch, Error,
    IOperationDataStream, OperationData, Result, Settings,
};

enum Stage {
    Establishing,
    Enumerating,
    Draining { finish: i64 },
}

struct PendingCopy {
    data: OperationData,
    _charge: Charge,
}

pub(super) struct CopySender {
    epoch: Epoch,
    pub(super) horizon: i64,
    stage: Stage,
    sender: ReliableOperationSender,
    last: i64,
    pending: BTreeMap<i64, PendingCopy>,
    // Physical provider work and invocation completion stay with the engine.
    pub(super) stream: Option<Arc<dyn IOperationDataStream>>,
    pub(super) job: bool,
    pub(super) disposal: DisposalBatch,
    pub(super) cancellation: Cancellation,
    pub(super) reply: Option<Reply<()>>,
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
        cancellation: Cancellation,
        reply: Reply<()>,
    ) -> Self {
        Self {
            epoch,
            horizon,
            stage: Stage::Establishing,
            sender: ReliableOperationSender::new(settings, 0),
            last: 0,
            pending: BTreeMap::new(),
            stream: None,
            job: false,
            disposal: DisposalBatch::default(),
            cancellation,
            reply: Some(reply),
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

    pub(super) fn can_enumerate(&self) -> bool {
        matches!(self.stage, Stage::Enumerating) && !self.job
    }

    pub(super) fn holds_slot(&self) -> bool {
        self.reply.is_some() || self.job || !self.disposal.is_complete()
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
                send(Body::Copy {
                    epoch: self.epoch,
                    target,
                    sequence,
                    data: self.pending[&sequence].data.to_segments(),
                    last: eos == Some(sequence),
                })
            })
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
            CopyAck::Start if replication_received >= self.horizon => {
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
