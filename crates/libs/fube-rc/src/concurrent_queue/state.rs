// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! ReliableConcurrentQueue.cs:518-616,1367-1586; DataStore.cs:132-155,970-1008.

use super::{checkpoint::Receiver, invalid, Operation};
use fube_txn::{ApplyContext, Error, ReplicaRole, Result};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

pub(super) type Bytes = Arc<[u8]>;
pub(super) type Snapshot = Arc<BTreeMap<i64, Bytes>>;

#[derive(PartialEq)]
enum Phase {
    Enqueuing(i64),
    AwaitingUnlock,
    Available,
    Dequeuing(i64),
    Removed(i64),
}

struct Item {
    bytes: Bytes,
    phase: Phase,
}

pub(super) struct State {
    items: BTreeMap<i64, Item>,
    available: VecDeque<i64>,
    next: i64,
    pub role: ReplicaRole,
    pub ready: bool,
    pub closed: bool,
    pub prepared: Option<Snapshot>,
    pub performed: Option<Snapshot>,
    pub current: Snapshot,
    pub receiving: Option<Receiver>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            items: BTreeMap::new(),
            available: VecDeque::new(),
            next: i64::MIN + 1,
            role: ReplicaRole::Unknown,
            ready: false,
            closed: false,
            prepared: None,
            performed: None,
            current: Snapshot::default(),
            receiving: None,
        }
    }
}

impl State {
    pub fn check(&self) -> Result<()> {
        if self.closed || !self.ready || self.receiving.is_some() {
            return Err(Error::Closed);
        }
        Ok(())
    }

    pub fn count(&self) -> usize {
        self.available.len()
    }

    pub fn enqueue(&mut self, tx: i64, bytes: Bytes) -> Result<i64> {
        let id = self.next;
        self.next = id
            .checked_add(1)
            .ok_or(Error::ResourceLimit("concurrent queue IDs"))?;
        self.items.insert(
            id,
            Item {
                bytes,
                phase: Phase::Enqueuing(tx),
            },
        );
        Ok(id)
    }

    pub fn dequeue(&mut self, tx: i64) -> Option<(i64, Bytes)> {
        let id = self.available.pop_front()?;
        let item = self.items.get_mut(&id).unwrap();
        item.phase = Phase::Dequeuing(tx);
        Some((id, item.bytes.clone()))
    }

    pub fn release(&mut self, id: i64, tx: i64) {
        let Some(item) = self.items.get_mut(&id) else {
            return;
        };
        match item.phase {
            Phase::Enqueuing(owner) if owner == tx => {
                self.items.remove(&id);
            }
            Phase::Dequeuing(owner) if owner == tx => {
                item.phase = Phase::Available;
                self.available.push_front(id);
            }
            _ => {}
        }
    }

    pub fn publish(&mut self, id: i64) -> Result<()> {
        let item = self.items.get_mut(&id).ok_or_else(invalid)?;
        if item.phase != Phase::AwaitingUnlock {
            return Err(invalid());
        }
        item.phase = Phase::Available;
        self.available.push_back(id);
        Ok(())
    }

    fn unlink(&mut self, id: i64) -> Result<()> {
        let index = self
            .available
            .iter()
            .position(|&key| key == id)
            .ok_or_else(invalid)?;
        self.available.remove(index);
        Ok(())
    }

    // True requests a primary Apply context. Only its provider Unlock can
    // expose the new item; transaction disposal is a separate callback.
    pub fn apply(
        &mut self,
        op: Operation,
        tx: i64,
        commit: i64,
        context: ApplyContext,
        stable: i64,
    ) -> Result<bool> {
        use ApplyContext::{PrimaryRedo, RecoveryRedo, SecondaryFalseProgress, SecondaryRedo};
        self.check()?;
        match (context, op) {
            (PrimaryRedo, Operation::Enqueue(id, bytes)) => {
                let item = self.items.get_mut(&id).ok_or_else(invalid)?;
                if item.phase != Phase::Enqueuing(tx) || item.bytes != bytes {
                    return Err(invalid());
                }
                item.phase = Phase::AwaitingUnlock;
                return Ok(true);
            }
            (PrimaryRedo, Operation::Dequeue(id)) => {
                let item = self.items.get_mut(&id).ok_or_else(invalid)?;
                if item.phase != Phase::Dequeuing(tx) {
                    return Err(invalid());
                }
                item.phase = Phase::Removed(commit);
            }
            (SecondaryRedo | RecoveryRedo, Operation::Enqueue(id, bytes)) => {
                if let Some(existing) = self.items.get(&id) {
                    if existing.phase != Phase::Available || existing.bytes != bytes {
                        return Err(invalid());
                    }
                    return Ok(false);
                }
                self.next = self.next.max(id.saturating_add(1));
                self.items.insert(
                    id,
                    Item {
                        bytes,
                        phase: Phase::Available,
                    },
                );
                self.available.push_back(id);
            }
            (SecondaryRedo | RecoveryRedo, Operation::Dequeue(id)) => {
                match self.items.get(&id).map(|item| &item.phase) {
                    None | Some(Phase::Removed(_)) => return Ok(false),
                    Some(Phase::Available) => {}
                    _ => return Err(invalid()),
                }
                self.unlink(id)?;
                self.items.get_mut(&id).unwrap().phase = Phase::Removed(commit);
            }
            (SecondaryFalseProgress, Operation::UndoEnqueue(id)) => {
                self.unlink(id)?;
                self.items.remove(&id);
            }
            (SecondaryFalseProgress, Operation::Dequeue(id)) => {
                let item = self.items.get_mut(&id).ok_or_else(invalid)?;
                if item.phase != Phase::Removed(commit) || commit <= stable {
                    return Err(invalid());
                }
                item.phase = Phase::Available;
                self.available.push_front(id);
            }
            _ => return Err(invalid()),
        }
        Ok(false)
    }

    pub fn prepare(&mut self, stable: i64) -> Result<()> {
        self.check()?;
        let mut snapshot = BTreeMap::new();
        self.items.retain(|&id, item| {
            match item.phase {
                Phase::Removed(lsn) => return lsn > stable,
                Phase::Enqueuing(_) => {}
                Phase::AwaitingUnlock | Phase::Available | Phase::Dequeuing(_) => {
                    snapshot.insert(id, item.bytes.clone());
                }
            }
            true
        });
        self.prepared = Some(Arc::new(snapshot));
        Ok(())
    }

    pub fn install(&mut self, snapshot: Snapshot) {
        // OpenSF rebuilds the linked list by ascending item ID, not by
        // reconstructing the timing of primary Unlock callbacks.
        self.available = snapshot.keys().copied().collect();
        self.next = snapshot
            .keys()
            .next_back()
            .copied()
            .unwrap_or(i64::MIN)
            .saturating_add(1);
        self.items = snapshot
            .iter()
            .map(|(&id, bytes)| {
                (
                    id,
                    Item {
                        bytes: bytes.clone(),
                        phase: Phase::Available,
                    },
                )
            })
            .collect();
        self.current = snapshot;
        self.ready = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ApplyContext::{SecondaryFalseProgress, SecondaryRedo};

    #[test]
    fn replay_and_false_progress_preserve_item_identity() -> Result<()> {
        let mut state = State::default();
        state.install(Snapshot::default());
        for id in [1, 2] {
            for _ in 0..2 {
                state.apply(
                    Operation::Enqueue(id, Arc::from([id as u8])),
                    id,
                    id,
                    SecondaryRedo,
                    0,
                )?;
            }
        }
        assert_eq!(state.count(), 2);
        state.apply(Operation::Dequeue(2), 3, 3, SecondaryRedo, 0)?;
        state.prepare(2)?;
        assert_eq!(state.prepared.as_ref().unwrap().len(), 1);
        state.apply(Operation::Dequeue(2), 3, 3, SecondaryFalseProgress, 2)?;
        assert_eq!(state.available, [2, 1]);
        state.apply(Operation::UndoEnqueue(2), 2, 2, SecondaryFalseProgress, 1)?;
        assert_eq!(state.available, [1]);
        state.apply(Operation::Dequeue(1), 4, 4, SecondaryRedo, 0)?;
        assert!(state
            .apply(Operation::Dequeue(1), 4, 4, SecondaryFalseProgress, 4)
            .is_err());
        state.prepare(4)?;
        assert!(state.items.is_empty());
        Ok(())
    }
}
