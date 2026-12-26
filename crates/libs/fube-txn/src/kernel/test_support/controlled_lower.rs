// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Scripted V2 admission for deterministic kernel tests.

use crate::{Error, OperationData, Result, SequenceNumber};
use std::{collections::VecDeque, sync::Mutex};

#[derive(Clone)]
pub(crate) struct LowerAttempt {
    pub(crate) wire: OperationData,
    pub(crate) assigned: Result<SequenceNumber>,
}

struct LowerState {
    next: SequenceNumber,
    scripted: VecDeque<Result<SequenceNumber>>,
    attempts: Vec<LowerAttempt>,
}

/// Controlled lower *admission* supplies the authoritative LSN, independently
/// of flush/apply/quorum. Default assignment is the lower's sequence, not a
/// transaction-local sequence or derived commit timestamp.
pub(crate) struct ControlledLower {
    state: Mutex<LowerState>,
}

impl ControlledLower {
    pub(crate) fn new(next_lsn: SequenceNumber) -> Self {
        Self {
            state: Mutex::new(LowerState {
                next: next_lsn,
                scripted: VecDeque::new(),
                attempts: Vec::new(),
            }),
        }
    }
    pub(crate) fn script(&self, outcomes: impl IntoIterator<Item = Result<SequenceNumber>>) {
        self.state
            .lock()
            .expect("lower poisoned")
            .scripted
            .extend(outcomes);
    }
    pub(crate) fn attempts(&self) -> Vec<LowerAttempt> {
        self.state.lock().expect("lower poisoned").attempts.clone()
    }
    pub(in crate::kernel) fn admit(&self, wire: OperationData) -> Result<SequenceNumber> {
        let mut lower = self.state.lock().expect("lower poisoned");
        let assigned = match lower.scripted.pop_front() {
            Some(outcome) => outcome,
            None => Ok(lower.next),
        }
        .and_then(|lsn| {
            if lsn <= 0 {
                Err(Error::InvalidInput("lower assigned nonpositive LSN"))
            } else {
                Ok(lsn)
            }
        });
        lower.attempts.push(LowerAttempt {
            wire,
            assigned: assigned.clone(),
        });
        if let Ok(lsn) = assigned {
            lower.next = lower.next.max(
                lsn.checked_add(1)
                    .ok_or(Error::ResourceLimit("lower LSN exhausted"))?,
            );
        }
        assigned
    }
}
