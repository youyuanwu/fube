// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h:1799-1864,4265-4286, DifferentialStoreComponent.h:116-228 and
//! ConsolidationManager.h:130-169,537-625,1072-1100.

use crate::{
    checkpoint::ValueReference,
    codec::{Item, Kind, Value},
};
use fube_txn::{Cancellation, EnumerationCompletionResult, Error, IVersionManager, Result};
use std::{
    collections::BTreeMap,
    fs::File,
    ops::Bound::{Excluded, Unbounded},
    sync::Arc,
};

mod sweep;
pub(crate) use sweep::SweepManager;

// Constants::DefaultNumberOfDeltasTobeConsolidated.
pub(crate) const CONSOLIDATION_THRESHOLD: usize = 3;

struct Snapshot<K> {
    rows: BTreeMap<K, Item>,
    released: Option<Arc<dyn EnumerationCompletionResult>>,
    wait: Option<ReleaseWait>,
}

struct ReleaseWait(tokio::task::JoinHandle<()>);

impl Drop for ReleaseWait {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<K> Default for Snapshot<K> {
    fn default() -> Self {
        Self {
            rows: BTreeMap::new(),
            released: None,
            wait: None,
        }
    }
}

struct SnapshotContainer<K> {
    by_visibility: BTreeMap<i64, Snapshot<K>>,
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> crate::Store<K, V> {
    // Folded snapshots are private until install. Subscribe only after the
    // retained rows and their completion source are visible together.
    pub(crate) fn watch_snapshots(&self, versions: &mut VersionIndex<K>) {
        for (&vsn, snapshot) in &mut versions.snapshots.by_visibility {
            if snapshot.wait.is_some() {
                continue;
            }
            let Some(signal) = snapshot.released.clone() else {
                continue;
            };
            let store = self.this.clone();
            let runtime = self.runtime.get().expect("opened TStore");
            snapshot.wait = Some(ReleaseWait(runtime.spawn(async move {
                match signal.get_notification().await {
                    Ok(released) if released == vsn => {}
                    result => {
                        eprintln!("TStore: unexpected snapshot release for {vsn}: {result:?}");
                        return;
                    }
                }
                let Some(store) = store.upgrade() else { return };
                let retired = {
                    let mut state = store.state.lock().unwrap();
                    let snapshots = &mut state.versions.snapshots.by_visibility;
                    // A new reader or a replacement copy can reuse this VSN.
                    if !snapshots
                        .get(&vsn)
                        .and_then(|s| s.released.as_ref())
                        .is_some_and(|current| Arc::ptr_eq(current, &signal))
                    {
                        return;
                    }
                    snapshots.remove(&vsn)
                };
                drop(retired);
            })));
        }
    }
}

impl<K> VersionIndex<K> {
    pub fn clear_snapshots(&mut self) {
        self.snapshots.by_visibility.clear();
    }
}

#[derive(Clone)]
pub(crate) struct DifferentialStoreComponent<K> {
    pub(crate) current: Arc<BTreeMap<K, Item>>,
    pub(crate) clear_lsn: Option<i64>,
    previous: BTreeMap<K, Item>,
    highest: i64,
}

impl<K> Default for DifferentialStoreComponent<K> {
    fn default() -> Self {
        Self {
            current: Arc::default(),
            clear_lsn: None,
            previous: BTreeMap::new(),
            highest: 0,
        }
    }
}

struct ConsolidationManager<K> {
    consolidated: Arc<BTreeMap<K, Item>>,
    deltas: Vec<Arc<BTreeMap<K, Item>>>,
    frozen: Option<Arc<DifferentialStoreComponent<K>>>,
}

pub(crate) struct CheckpointView<K> {
    components: Vec<Arc<BTreeMap<K, Item>>>,
}

impl<K: Ord> CheckpointView<K> {
    pub fn live_rows(&self) -> impl Iterator<Item = &Item> {
        self.rows_after(None)
            .map(|(_, item)| item)
            .filter(|item| item.value.is_some())
    }

    // AggregatedStoreComponent::GetKeysAndValuesEnumerator, with one seek
    // per component per frame. Consume all equal keys, including tombstones.
    pub fn rows_after(&self, after: Option<&K>) -> impl Iterator<Item = (&K, &Item)> {
        let bounds = (after.map_or(Unbounded, Excluded), Unbounded);
        let mut sources: Vec<_> = self
            .components
            .iter()
            .map(|rows| rows.range::<K, _>(bounds).peekable())
            .collect();
        std::iter::from_fn(move || {
            let key = sources
                .iter_mut()
                .filter_map(|s| s.peek().map(|(key, _)| *key))
                .min()?;
            sources
                .iter_mut()
                .filter_map(|s| s.next_if(|(candidate, _)| *candidate == key))
                .max_by_key(|(_, item)| item.version)
        })
    }
}

pub(crate) struct Consolidation<K> {
    base: Arc<BTreeMap<K, Item>>,
    deltas: Vec<Arc<BTreeMap<K, Item>>>,
}

pub(crate) struct Folded<K> {
    pub rows: BTreeMap<K, Item>,
    snapshots: SnapshotContainer<K>,
    count: usize,
}

pub(crate) struct VersionIndex<K> {
    differential: DifferentialStoreComponent<K>,
    consolidation: ConsolidationManager<K>,
    before_clear: Option<ConsolidationManager<K>>,
    snapshots: SnapshotContainer<K>,
    count: usize,
}

impl<K: Ord + Clone> VersionIndex<K> {
    /// Copy installs only live rows from a completed checkpoint.
    pub fn new(current: BTreeMap<K, Item>) -> Self {
        Self {
            count: current.len(),
            differential: DifferentialStoreComponent::default(),
            before_clear: None,
            consolidation: ConsolidationManager {
                consolidated: Arc::new(current),
                deltas: Vec::new(),
                frozen: None,
            },
            snapshots: SnapshotContainer {
                by_visibility: BTreeMap::new(),
            },
        }
    }

    pub fn count(&self) -> usize {
        self.count
    }

    pub fn clear(&mut self, lsn: i64, persisted: bool) {
        let old = std::mem::replace(self, Self::new(BTreeMap::new()));
        self.differential.clear_lsn = Some(lsn);
        // Prepare, not Apply, moves the copy horizon. Keep an earlier frozen
        // delta for Perform, but never consult these components for live reads.
        let mut prepared = old.before_clear.unwrap_or(old.consolidation);
        if persisted {
            // File copy already pins the published metadata table.
            if prepared.frozen.is_none() {
                return;
            }
            prepared.consolidated = Arc::default();
            prepared.deltas.clear();
        }
        self.before_clear = Some(prepared);
    }

    /// Once the old cut is staged on disk, it needs no in-memory delta.
    pub fn discard_pre_clear_delta(&mut self) -> bool {
        self.before_clear.take().is_some()
    }

    fn snapshot(&self, visibility: i64) -> Option<&BTreeMap<K, Item>> {
        self.snapshots
            .by_visibility
            .get(&visibility)
            .map(|s| &s.rows)
    }

    pub fn read(&self, key: &K, visibility: i64) -> Option<&Item> {
        self.differential
            .read(key, visibility)
            .or_else(|| self.snapshot(visibility)?.get(key))
            .or_else(|| self.consolidation.frozen.as_ref()?.read(key, visibility))
            .or_else(|| self.consolidation.read(key, visibility))
    }

    pub fn key_sources(&self, visibility: i64) -> impl Iterator<Item = &BTreeMap<K, Item>> {
        let manager = &self.consolidation;
        std::iter::once(self.differential.current.as_ref())
            .chain(self.snapshot(visibility))
            .chain(manager.frozen.iter().map(|delta| delta.current.as_ref()))
            .chain(manager.deltas.iter().map(Arc::as_ref))
            .chain(std::iter::once(manager.consolidated.as_ref()))
    }
}

impl<K: Ord + Clone> DifferentialStoreComponent<K> {
    fn read(&self, key: &K, visibility: i64) -> Option<&Item> {
        self.current
            .get(key)
            .filter(|row| row.version <= visibility)
            .or_else(|| {
                self.previous
                    .get(key)
                    .filter(|row| row.version <= visibility)
            })
    }

    fn add(
        &mut self,
        owner: &dyn IVersionManager,
        id: i64,
        snapshots: &mut SnapshotContainer<K>,
        key: K,
        item: Item,
    ) -> Result<()> {
        if let Some(current) = self.current.get(&key) {
            if current.version > item.version {
                return Err(Error::InvalidInput("regressing TStore version"));
            }
            if current.version < item.version {
                if let Some(previous) = self.previous.get(&key) {
                    snapshots.preserve(owner, id, &key, previous, current.version)?;
                }
                self.previous.insert(key.clone(), current.clone());
            }
        }
        self.highest = self.highest.max(item.version);
        Arc::make_mut(&mut self.current).insert(key, item);
        Ok(())
    }

    // DifferentialStoreComponent.h:232-302. Same-commit writes share a
    // single version, so later undo callbacks for that key are duplicates.
    fn undo(&mut self, key: &K, commit: i64, kind: Kind) -> Result<bool> {
        let previous = self.previous.get(key).filter(|row| row.version == commit);
        let Some(item) =
            previous.or_else(|| self.current.get(key).filter(|row| row.version == commit))
        else {
            return Ok(false);
        };
        if item.kind != kind && !(kind == Kind::Update && item.kind == Kind::Add) {
            return Err(Error::InvalidInput("TStore undo modification mismatch"));
        }
        if previous.is_some() {
            self.previous.remove(key);
        } else if let Some(old) = self.previous.remove(key) {
            Arc::make_mut(&mut self.current).insert(key.clone(), old);
        } else {
            Arc::make_mut(&mut self.current).remove(key);
        }
        Ok(true)
    }

    fn exceeds(&self, lsn: i64) -> bool {
        // After rollback highest is an upper bound. Only a checkpoint
        // below that bound needs to inspect the remaining active rows.
        self.clear_lsn.is_some_and(|clear| clear > lsn)
            || (self.highest > lsn && self.current.values().any(|row| row.version > lsn))
    }
}

impl<K: Ord + Clone> SnapshotContainer<K> {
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
                let snapshot = self.by_visibility.entry(vsn).or_default();
                snapshot.wait = None;
                snapshot.released = Some(signal);
            }
            // Native enumeration can include a reader at `next`. It sees
            // the successor, never this item (even if the successor is a delete).
            for vsn in readers.range(old.version..next) {
                let snapshot = self.by_visibility.entry(*vsn).or_default();
                // Consolidating older deltas can visit the same VSN after
                // the differential has already retained a newer version.
                if snapshot
                    .rows
                    .get(key)
                    .is_none_or(|row| row.version < old.version)
                {
                    snapshot.rows.insert(key.clone(), old.clone());
                }
            }
        }
        Ok(())
    }
}

impl<K: Ord + Clone> VersionIndex<K> {
    // Store.h:3815-3830,3898-3915,3979-3995,4288-4301. The frozen
    // differential is already a delta in SF. Never deduplicate against
    // active writes: several operations can share the same End LSN.
    pub fn should_redo(&self, key: &K, item: &Item, idempotent: bool) -> Result<bool> {
        let checkpointed = || {
            self.consolidation
                .frozen
                .as_ref()
                .and_then(|delta| delta.current.get(key))
                .or_else(|| self.consolidation.read(key, i64::MAX))
        };
        if idempotent {
            return Ok(checkpointed().is_none_or(|row| row.version < item.version));
        }
        let present = self
            .differential
            .current
            .get(key)
            .or_else(checkpointed)
            .is_some_and(|row| row.value.is_some());
        match (item.kind, present) {
            (Kind::Add, true) => Err(Error::InvalidInput(
                "TStore secondary Add requires an absent key",
            )),
            (Kind::Update | Kind::Remove, false) => Err(Error::InvalidInput(
                "TStore secondary change requires a live key",
            )),
            _ => Ok(true),
        }
    }

    pub fn apply(
        &mut self,
        owner: &dyn IVersionManager,
        id: i64,
        key: K,
        item: Item,
        modification: Kind,
    ) -> Result<()> {
        self.snapshots.reap(owner, id)?;
        let current = self.read(&key, i64::MAX);
        if current.is_some_and(|row| row.version > item.version) {
            return Err(Error::InvalidInput("regressing TStore version"));
        }
        // The primary publishes the final write-set item on every Apply,
        // but count and callbacks follow each constituent modification.
        let count = match modification {
            Kind::Add => self.count.checked_add(1),
            Kind::Remove => self.count.checked_sub(1),
            Kind::Update => Some(self.count),
        }
        .ok_or(Error::InvalidInput("invalid TStore item count"))?;
        self.differential
            .add(owner, id, &mut self.snapshots, key, item)?;
        self.count = count;
        Ok(())
    }

    pub fn undo(
        &mut self,
        key: &K,
        commit: i64,
        kind: Kind,
    ) -> Result<Option<(Kind, Option<Value>)>> {
        let live = self
            .differential
            .current
            .get(key)
            .is_some_and(|row| row.value.is_some());
        if !self.differential.undo(key, commit, kind)? {
            return Ok(None);
        }
        let restored = self.read(key, i64::MAX).and_then(|row| row.value.clone());
        let change = match (live, restored.is_some()) {
            (true, false) => Kind::Remove,
            (true, true) => Kind::Update,
            (false, true) => Kind::Add,
            (false, false) => return Ok(None),
        };
        Ok(Some((change, restored)))
    }

    pub fn finish_undo(&mut self, change: Kind) {
        match change {
            Kind::Add => self.count += 1,
            Kind::Remove => self.count -= 1,
            Kind::Update => {}
        }
    }

    pub fn prepare(&mut self, owner: &dyn IVersionManager, id: i64, lsn: i64) -> Result<()> {
        // V2 fences Apply at BeginCheckpoint. Never rotate a future commit
        // into an earlier checkpoint.
        let frozen = &mut self.consolidation.frozen;
        if lsn < 0
            || self.differential.exceeds(lsn)
            || frozen.as_ref().is_some_and(|d| d.exceeds(lsn))
        {
            return Err(Error::InvalidInput("TStore checkpoint precedes Apply"));
        }
        if let Some(previous) = frozen {
            // Double Prepare after an abandoned checkpoint. Merge in version
            // order, preserving both components if a retention query fails.
            let mut merged = previous.as_ref().clone();
            for (key, current) in self.differential.current.iter() {
                for item in self
                    .differential
                    .previous
                    .get(key)
                    .into_iter()
                    .chain([current])
                {
                    merged.add(owner, id, &mut self.snapshots, key.clone(), item.clone())?;
                }
            }
            *previous = Arc::new(merged);
            self.differential = DifferentialStoreComponent::default();
        } else {
            *frozen = Some(Arc::new(std::mem::take(&mut self.differential)));
        }
        self.before_clear = None;
        Ok(())
    }

    pub fn prepared(&self) -> Result<Arc<DifferentialStoreComponent<K>>> {
        self.before_clear
            .as_ref()
            .unwrap_or(&self.consolidation)
            .frozen
            .clone()
            .ok_or(Error::InvalidInput("missing TStore PrepareCheckpoint"))
    }

    pub fn append_delta(&mut self, owner: &dyn IVersionManager, id: i64) -> Result<()> {
        let frozen = self.prepared()?;
        if let Some(previous) = &mut self.before_clear {
            // Volatile copy retains the old view until the next Prepare.
            previous.frozen = None;
            previous.deltas.push(frozen.current.clone());
            return Ok(());
        }
        self.snapshots.reap(owner, id)?;
        for (key, old) in &frozen.previous {
            self.snapshots
                .preserve(owner, id, key, old, frozen.current[key].version)?;
        }
        self.consolidation.frozen = None;
        self.consolidation.deltas.push(frozen.current.clone());
        Ok(())
    }

    pub fn consolidation(&self) -> Option<Consolidation<K>> {
        let manager = &self.consolidation;
        (manager.deltas.len() >= CONSOLIDATION_THRESHOLD).then(|| Consolidation {
            base: manager.consolidated.clone(),
            deltas: manager.deltas.clone(),
        })
    }

    pub fn install(
        &mut self,
        mut folded: Folded<K>,
        owner: &dyn IVersionManager,
        id: i64,
    ) -> Result<()> {
        // A release task can have removed the live VSN while the worker
        // held a private row for it without a second notification.
        folded.snapshots.reap(owner, id)?;
        for (vsn, snapshot) in folded.snapshots.by_visibility {
            let live = self.snapshots.by_visibility.entry(vsn).or_default();
            if live.released.is_none() {
                live.released = snapshot.released;
            }
            for (key, row) in snapshot.rows {
                if live
                    .rows
                    .get(&key)
                    .is_none_or(|old| old.version < row.version)
                {
                    live.rows.insert(key, row);
                }
            }
        }
        self.consolidation.consolidated = Arc::new(folded.rows);
        self.consolidation.deltas.drain(..folded.count);
        Ok(())
    }

    #[cfg(test)]
    fn consolidate(&mut self, owner: &dyn IVersionManager, id: i64) -> Result<()> {
        self.append_delta(owner, id)?;
        if let Some(work) = self.consolidation() {
            self.install(work.fold(owner, id, &Cancellation::default())?, owner, id)?;
        }
        Ok(())
    }

    // Perform binds the staged immutable pair before offering it for folding.
    pub fn bind_checkpoint(
        &mut self,
        key: &K,
        version: i64,
        file: Arc<File>,
        reference: ValueReference,
    ) -> Result<()> {
        let rows = self
            .consolidation
            .deltas
            .last_mut()
            .and_then(Arc::get_mut)
            .ok_or(Error::InvalidInput("missing writable TStore delta"))?;
        let value = rows
            .get_mut(key)
            .filter(|item| item.version == version)
            .and_then(|item| item.value.as_mut())
            .ok_or(Error::InvalidInput("published TStore version mismatch"))?;
        value.relocate(file, reference);
        Ok(())
    }

    /// Store.h:1837 makes the frozen delta visible at Prepare. Pin only
    /// current rows, never the active differential or reader history.
    pub fn checkpoint_view(&self) -> CheckpointView<K> {
        let manager = self.before_clear.as_ref().unwrap_or(&self.consolidation);
        CheckpointView {
            components: std::iter::once(&manager.consolidated)
                .chain(&manager.deltas)
                .chain(manager.frozen.iter().map(|delta| &delta.current))
                .cloned()
                .collect(),
        }
    }
}

impl<K: Ord + Clone> ConsolidationManager<K> {
    fn read(&self, key: &K, visibility: i64) -> Option<&Item> {
        self.deltas
            .iter()
            .rev()
            .chain([&self.consolidated])
            .find_map(|rows| rows.get(key).filter(|row| row.version <= visibility))
    }
}

impl<K: Ord + Clone> Consolidation<K> {
    pub fn is_current(&self, versions: &VersionIndex<K>) -> bool {
        Arc::ptr_eq(&self.base, &versions.consolidation.consolidated)
    }

    pub fn fold(
        &self,
        owner: &dyn IVersionManager,
        id: i64,
        cancel: &Cancellation,
    ) -> Result<Folded<K>> {
        let mut snapshots = SnapshotContainer {
            by_visibility: BTreeMap::new(),
        };
        crate::transaction::check_cancel(cancel)?;
        let mut rows = self.base.as_ref().clone();
        for delta in &self.deltas {
            for (key, next) in delta.iter() {
                crate::transaction::check_cancel(cancel)?;
                if let Some(old) = rows.get(key).filter(|row| row.version < next.version) {
                    snapshots.preserve(owner, id, key, old, next.version)?;
                }
                // Keep tombstones until all intervening snapshot intervals
                // (including a delete followed by a reinsert) are accounted for.
                rows.insert(key.clone(), next.clone());
            }
        }
        rows.retain(|_, row| row.value.is_some());
        Ok(Folded {
            rows,
            snapshots,
            count: self.deltas.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::Kind;
    use fube_txn::{ApiFuture, Cancellation, TryRemoveVersionResult};
    use std::sync::atomic::{AtomicBool, Ordering};

    pub(super) fn store() -> Arc<crate::Store<i32, Vec<u8>>> {
        let store = crate::StoreFactory::new(
            "map".into(),
            Arc::new(crate::Int32Serializer),
            Arc::new(crate::BufferSerializer),
        )
        .create_store(&fube_txn::FactoryArguments {
            name: "fabric:/map".into(),
            type_name: "map".into(),
            partition_id: uuid::Uuid::new_v4(),
            replica_id: 1,
            state_provider_id: 1,
            initialization_parameters: None,
            worker: Default::default(),
        })
        .unwrap();
        store
            .runtime
            .set(tokio::runtime::Handle::current())
            .unwrap();
        store.state.lock().unwrap().phase = crate::Phase::Ready;
        store
    }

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
            index.apply(&reader, 7, key, first, Kind::Add).unwrap();
            let second = item(key, 6);
            let unpinned = Arc::downgrade(second.memory_value().unwrap().unwrap());
            index.apply(&reader, 7, key, second, Kind::Update).unwrap();
            index
                .apply(&reader, 7, key, item(key, 8), Kind::Update)
                .unwrap();
            index
                .apply(&reader, 7, key, item(key, 8), Kind::Update)
                .unwrap();
            assert!(unpinned.upgrade().is_some());
            index
                .apply(&reader, 7, key, item(key, 9), Kind::Update)
                .unwrap();
            assert!(unpinned.upgrade().is_none());
            assert_eq!(index.read(&key, 5).unwrap().version, 3);
            assert!(index.snapshot(6).is_none());
        }
        reader.released.cancel();
        index.apply(&reader, 7, 3, item(3, 10), Kind::Add).unwrap();
        assert!(pinned.iter().all(|value| value.upgrade().is_none()));
    }

    #[tokio::test]
    async fn last_reader_releases_pinned_bytes_without_another_write_or_checkpoint() {
        let store = store();
        let reader = Reader::default();
        let first = item(1, 3);
        let pinned = Arc::downgrade(first.memory_value().unwrap().unwrap());
        let work = {
            let mut state = store.state.lock().unwrap();
            let index = &mut state.versions;
            index.apply(&reader, 1, 2, item(2, 1), Kind::Add).unwrap();
            index.prepare(&reader, 1, 2).unwrap();
            index.append_delta(&reader, 1).unwrap();
            index.apply(&reader, 1, 1, first, Kind::Add).unwrap();
            index
                .apply(&reader, 1, 2, item(2, 6), Kind::Update)
                .unwrap();
            for version in [6, 8] {
                index
                    .apply(&reader, 1, 1, item(1, version), Kind::Update)
                    .unwrap();
            }
            store.watch_snapshots(index);
            assert_eq!(index.read(&1, 5).unwrap().version, 3);
            for lsn in [9, 10] {
                index.prepare(&reader, 1, lsn).unwrap();
                index.append_delta(&reader, 1).unwrap();
            }
            index.consolidation().unwrap()
        };
        let folded = work.fold(&reader, 1, &Cancellation::default()).unwrap();
        assert!(folded.snapshots.by_visibility[&5].released.is_none());
        assert!(pinned.upgrade().is_some());
        reader.released.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while pinned.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut state = store.state.lock().unwrap();
        assert!(state.versions.snapshot(5).is_none());
        state.versions.install(folded, &reader, 1).unwrap();
        assert!(state.versions.snapshot(5).is_none());
    }

    #[test]
    fn false_progress_removes_only_the_matching_version_and_preserves_pinned_history() {
        let reader = Reader::default();
        let mut index = VersionIndex::new(BTreeMap::new());
        for (version, kind) in [(3, Kind::Add), (6, Kind::Update), (8, Kind::Update)] {
            index.apply(&reader, 7, 1, item(1, version), kind).unwrap();
        }
        assert!(index.undo(&1, 6, Kind::Remove).is_err());
        assert_eq!(index.read(&1, 6).unwrap().version, 6);
        assert_eq!(
            index.undo(&1, 6, Kind::Update).unwrap().unwrap().0,
            Kind::Update
        );
        assert!(index.undo(&1, 6, Kind::Update).unwrap().is_none());
        assert_eq!(index.read(&1, i64::MAX).unwrap().version, 8);
        assert!(index.read(&1, 6).is_none());
        assert_eq!(index.read(&1, 5).unwrap().version, 3);
        assert!(index.prepare(&reader, 7, 7).is_err());
        index.apply(&reader, 7, 2, item(2, 10), Kind::Add).unwrap();
        let (change, _) = index.undo(&2, 10, Kind::Update).unwrap().unwrap();
        index.finish_undo(change);
        assert!(index.prepare(&reader, 7, 7).is_err());
        index.prepare(&reader, 7, 9).unwrap();
        index.consolidate(&reader, 7).unwrap();
        assert_eq!(index.count(), 1);
        assert_eq!(index.read(&1, 5).unwrap().version, 3);
    }

    #[test]
    fn consolidation_keeps_post_prepare_successors_out_of_the_copy() {
        let reader = Reader::default();
        let mut index = VersionIndex::new(BTreeMap::new());
        index.apply(&reader, 7, 1, item(1, 3), Kind::Add).unwrap();
        index.prepare(&reader, 7, 4).unwrap();
        let original = index.checkpoint_view();
        let mut delete = item(1, 6);
        delete.kind = Kind::Remove;
        delete.value = None;
        index.apply(&reader, 7, 1, delete, Kind::Remove).unwrap();
        index.consolidate(&reader, 7).unwrap();
        assert_eq!(
            index.checkpoint_view().live_rows().next().unwrap().version,
            3
        );
        assert_eq!(index.read(&1, 5).unwrap().version, 3);
        assert!(!reader.notified.load(Ordering::SeqCst));
        index.prepare(&reader, 7, 7).unwrap();
        let removed = index.checkpoint_view();
        index.consolidate(&reader, 7).unwrap();
        assert!(index.checkpoint_view().live_rows().next().is_none());
        assert_eq!(original.live_rows().next().unwrap().version, 3);
        assert!(removed.live_rows().next().is_none());
        assert!(!reader.notified.load(Ordering::SeqCst));
        index.prepare(&reader, 7, 8).unwrap();
        index.consolidate(&reader, 7).unwrap();
        assert!(reader.notified.load(Ordering::SeqCst));
        assert_eq!(index.read(&1, 5).unwrap().version, 3);
        assert!(index.read(&1, 6).is_none());
        assert!(index.checkpoint_view().live_rows().next().is_none());
    }

    #[test]
    fn double_prepare_preserves_the_newest_pinned_version_across_consolidation() {
        let reader = Reader::default();
        let mut index = VersionIndex::new([(1, item(1, 1))].into());
        for version in [2, 3] {
            index
                .apply(&reader, 7, 1, item(1, version), Kind::Update)
                .unwrap();
            index.prepare(&reader, 7, version).unwrap();
            index.consolidate(&reader, 7).unwrap();
        }
        index
            .apply(&reader, 7, 1, item(1, 4), Kind::Update)
            .unwrap();
        index.prepare(&reader, 7, 4).unwrap();
        for version in [5, 6, 7] {
            index
                .apply(&reader, 7, 1, item(1, version), Kind::Update)
                .unwrap();
        }
        index.prepare(&reader, 7, 8).unwrap();
        assert_eq!(index.read(&1, 5).unwrap().version, 5);
        index
            .apply(&reader, 7, 1, item(1, 9), Kind::Update)
            .unwrap();
        index.consolidate(&reader, 7).unwrap();
        assert_eq!(index.read(&1, 5).unwrap().version, 5);
        assert_eq!(index.read(&1, i64::MAX).unwrap().version, 9);
        assert_eq!(
            index.checkpoint_view().live_rows().next().unwrap().version,
            7
        );
        assert_eq!(index.count(), 1);
    }

    #[test]
    fn sparse_prepare_copy_capture_and_perform_do_not_visit_consolidated_keys() {
        use std::sync::atomic::AtomicUsize;
        static ACCESSES: AtomicUsize = AtomicUsize::new(0);
        #[derive(Eq, PartialEq)]
        struct Key(u32);
        impl Clone for Key {
            fn clone(&self) -> Self {
                ACCESSES.fetch_add(1, Ordering::Relaxed);
                Self(self.0)
            }
        }
        impl Ord for Key {
            fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                ACCESSES.fetch_add(1, Ordering::Relaxed);
                self.0.cmp(&other.0)
            }
        }
        impl PartialOrd for Key {
            fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                Some(self.cmp(other))
            }
        }
        let reader = Reader::default();
        let mut index = VersionIndex::new((0..4096).map(|k| (Key(k), item(1, 1))).collect());
        index
            .apply(&reader, 7, Key(103), item(1, 2), Kind::Update)
            .unwrap();
        ACCESSES.store(0, Ordering::Relaxed);
        index.prepare(&reader, 7, 3).unwrap();
        assert_eq!(ACCESSES.load(Ordering::Relaxed), 0);
        assert_eq!(index.prepared().unwrap().current.len(), 1);
        assert_eq!(index.count(), 4096);
        let frozen = index.checkpoint_view();
        index.append_delta(&reader, 7).unwrap();
        let performed = index.checkpoint_view();
        assert_eq!(ACCESSES.load(Ordering::Relaxed), 0);
        for view in [frozen, performed] {
            let rows: Vec<_> = view
                .rows_after(Some(&Key(101)))
                .take(3)
                .map(|(key, item)| (key.0, item.version))
                .collect();
            assert_eq!(rows, [(102, 1), (103, 2), (104, 1)]);
        }
    }
}
