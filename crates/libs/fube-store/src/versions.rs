// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! DifferentialStoreComponent.h:116-228 and ConsolidationManager.h:537-625.
//! Only the current and previous versions stay in the differential index.

use crate::codec::Item;
use fube_txn::{EnumerationCompletionResult, Error, IVersionManager, Result};
use std::{collections::BTreeMap, sync::Arc};

struct Snapshot<K> {
    rows: BTreeMap<K, Item>,
    released: Option<Arc<dyn EnumerationCompletionResult>>,
}

impl<K> Default for Snapshot<K> {
    fn default() -> Self {
        Self {
            rows: BTreeMap::new(),
            released: None,
        }
    }
}

struct Snapshots<K> {
    by_visibility: BTreeMap<i64, Snapshot<K>>,
}

pub(crate) struct VersionIndex<K> {
    pub current: BTreeMap<K, Item>,
    previous: BTreeMap<K, Item>,
    snapshots: Snapshots<K>,
    count: usize,
}

impl<K: Ord + Clone> VersionIndex<K> {
    /// Copy installs only live rows from a completed checkpoint.
    pub fn new(current: BTreeMap<K, Item>) -> Self {
        Self {
            count: current.len(),
            current,
            previous: BTreeMap::new(),
            snapshots: Snapshots {
                by_visibility: BTreeMap::new(),
            },
        }
    }

    pub fn count(&self) -> usize {
        self.count
    }

    pub fn snapshot(&self, visibility: i64) -> Option<&BTreeMap<K, Item>> {
        self.snapshots
            .by_visibility
            .get(&visibility)
            .map(|s| &s.rows)
    }

    pub fn read(&self, key: &K, visibility: i64) -> Option<&Item> {
        self.current
            .get(key)
            .filter(|row| row.version <= visibility)
            .or_else(|| {
                self.previous
                    .get(key)
                    .filter(|row| row.version <= visibility)
            })
            .or_else(|| self.snapshot(visibility)?.get(key))
    }
}

impl<K: Ord + Clone> Snapshots<K> {
    fn reap(&mut self, owner: &dyn IVersionManager, id: i64) -> Result<()> {
        // V2 emits a notification only for the first (provider, VSN)
        // registration. If another caller owns it, recheck that exact VSN.
        let mut expired = Vec::new();
        for (&vsn, snapshot) in &self.by_visibility {
            let done = match &snapshot.released {
                Some(signal) => signal.get_is_notification_completed(),
                None => owner.try_remove_version(id, vsn, vsn + 1)?.can_be_removed,
            };
            if done {
                expired.push(vsn);
            }
        }
        for vsn in expired {
            self.by_visibility.remove(&vsn);
        }
        Ok(())
    }

    fn preserve(
        &mut self,
        owner: &dyn IVersionManager,
        id: i64,
        key: &K,
        old: &Item,
        next: i64,
    ) -> Result<()> {
        let result = owner.try_remove_version(id, old.version, next)?;
        if !result.can_be_removed {
            let readers = result
                .enumeration_set
                .filter(|s| !s.is_empty())
                .ok_or(Error::InvalidInput("missing TStore version retainers"))?;
            for signal in result
                .enumeration_completion_notifications
                .into_iter()
                .flatten()
            {
                let vsn = signal.get_visibility_sequence_number();
                self.by_visibility.entry(vsn).or_default().released = Some(signal);
            }
            // Native enumeration can include a reader at `next`. It sees
            // the successor, never this item (even if the successor is a delete).
            for vsn in readers.range(old.version..next) {
                let snapshot = self.by_visibility.entry(*vsn).or_default();
                snapshot.rows.insert(key.clone(), old.clone());
            }
        }
        Ok(())
    }
}

impl<K: Ord + Clone> VersionIndex<K> {
    pub fn apply(
        &mut self,
        owner: &dyn IVersionManager,
        id: i64,
        key: K,
        item: Item,
    ) -> Result<()> {
        self.snapshots.reap(owner, id)?;
        let current = self.current.get(&key);
        let present = current.is_some_and(|row| row.value.is_some());
        if let Some(current) = current {
            if current.version > item.version {
                return Err(Error::InvalidInput("regressing TStore version"));
            }
            // Repeated writes at the same End LSN replace only the current row.
            if current.version < item.version {
                if let Some(previous) = self.previous.get(&key) {
                    self.snapshots
                        .preserve(owner, id, &key, previous, current.version)?;
                }
                self.previous.insert(key.clone(), current.clone());
            }
        }
        let live = item.value.is_some();
        self.current.insert(key, item);
        self.count = self.count + usize::from(live) - usize::from(present);
        Ok(())
    }

    pub fn prepare(&self, lsn: i64) -> Arc<[Item]> {
        self.current
            .iter()
            .filter_map(|(key, row)| {
                if row.version <= lsn {
                    Some(row)
                } else {
                    self.read(key, lsn)
                }
            })
            .filter(|item| item.value.is_some())
            .cloned()
            .collect()
    }

    pub fn consolidate(&mut self, owner: &dyn IVersionManager, id: i64, lsn: i64) -> Result<()> {
        self.snapshots.reap(owner, id)?;
        // Apply may have advanced the differential after Prepare. Only fold
        // versions whose successor is covered by this checkpoint.
        for (key, previous) in &self.previous {
            let next = self.current[key].version;
            if next <= lsn {
                self.snapshots.preserve(owner, id, key, previous, next)?;
            }
        }
        self.previous
            .retain(|key, _| self.current[key].version > lsn);
        self.current
            .retain(|_, item| item.version > lsn || item.value.is_some());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::Kind;
    use fube_txn::{ApiFuture, Cancellation, TryRemoveVersionResult};
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Clone, Default)]
    struct Reader {
        released: Cancellation,
        notified: Arc<AtomicBool>,
    }

    impl EnumerationCompletionResult for Reader {
        fn get_visibility_sequence_number(&self) -> i64 {
            5
        }
        fn get_notification(&self) -> ApiFuture<'_, i64> {
            Box::pin(async move {
                self.released.cancelled().await;
                Ok(5)
            })
        }
        fn get_is_notification_completed(&self) -> bool {
            self.released.is_cancelled()
        }
    }

    impl IVersionManager for Reader {
        fn try_remove_checkpoint(&self, _: i64, _: i64) -> ApiFuture<'_, ()> {
            unreachable!("volatile versions do not remove checkpoint files")
        }
        fn try_remove_version(
            &self,
            _: i64,
            commit: i64,
            next: i64,
        ) -> Result<TryRemoveVersionResult> {
            assert!(commit < next);
            let pinned = !self.released.is_cancelled() && (commit..next).contains(&5);
            let notify = pinned && !self.notified.swap(true, Ordering::SeqCst);
            Ok(TryRemoveVersionResult {
                can_be_removed: !pinned,
                enumeration_set: pinned.then(|| [5, next].into()),
                enumeration_completion_notifications: notify
                    .then(|| vec![Arc::new(self.clone()) as Arc<dyn EnumerationCompletionResult>]),
            })
        }
    }

    fn item(key: u8, version: i64) -> Item {
        Item {
            kind: Kind::Update,
            key: Arc::from([key]),
            value: Some(crate::codec::Value::Memory(Arc::from([version as u8]))),
            version,
        }
    }

    #[test]
    fn hot_keys_release_unpinned_bytes_before_checkpoint_and_share_one_notification() {
        let reader = Reader::default();
        let mut index = VersionIndex::new(BTreeMap::new());
        let mut pinned = Vec::new();
        for key in [1, 2] {
            let first = item(key, 3);
            pinned.push(Arc::downgrade(first.memory_value().unwrap().unwrap()));
            index.apply(&reader, 7, key, first).unwrap();
            let second = item(key, 6);
            let unpinned = Arc::downgrade(second.memory_value().unwrap().unwrap());
            index.apply(&reader, 7, key, second).unwrap();
            index.apply(&reader, 7, key, item(key, 8)).unwrap();
            index.apply(&reader, 7, key, item(key, 8)).unwrap();
            assert!(unpinned.upgrade().is_some());
            index.apply(&reader, 7, key, item(key, 9)).unwrap();
            assert!(unpinned.upgrade().is_none());
            assert_eq!(index.read(&key, 5).unwrap().version, 3);
            assert!(index.snapshot(6).is_none());
        }
        reader.released.cancel();
        index.apply(&reader, 7, 3, item(3, 10)).unwrap();
        assert!(pinned.iter().all(|value| value.upgrade().is_none()));
    }

    #[test]
    fn consolidation_keeps_post_prepare_successors_out_of_the_copy() {
        let reader = Reader::default();
        let mut index = VersionIndex::new(BTreeMap::new());
        index.apply(&reader, 7, 1, item(1, 3)).unwrap();
        let prepared = index.prepare(4);
        let mut delete = item(1, 6);
        delete.kind = Kind::Remove;
        delete.value = None;
        index.apply(&reader, 7, 1, delete).unwrap();
        index.consolidate(&reader, 7, 4).unwrap();
        assert_eq!(prepared[0].version, 3);
        assert_eq!(index.read(&1, 5).unwrap().version, 3);
        assert!(!reader.notified.load(Ordering::SeqCst));
        index.consolidate(&reader, 7, 7).unwrap();
        assert!(index.current.is_empty());
        assert_eq!(index.read(&1, 5).unwrap().version, 3);
        assert!(index.read(&1, 6).is_none());
        assert!(index.prepare(7).is_empty());
    }
}
