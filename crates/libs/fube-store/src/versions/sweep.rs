// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SweepManager.h:81-238, ConsolidationManager.h:624-695,1139-1155.

use super::VersionIndex;
use crate::{Item, Store};
use fube_txn::Cancellation;
use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Unbounded},
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::task::JoinHandle;

const INTERVAL: Duration = Duration::from_secs(5 * 60);
const MEMORY_BUFFER: usize = 600 << 20;
const VALUE_METADATA: usize = 24;
const BATCH: usize = 256;

pub(crate) struct SweepManager {
    cancel: Cancellation,
    task: JoinHandle<()>,
}

impl Drop for SweepManager {
    fn drop(&mut self) {
        // Replacement and shutdown hold the same state lock as each batch.
        // A task waiting for that lock must not enter the next copy generation.
        self.cancel.cancel();
        self.task.abort();
    }
}

impl SweepManager {
    pub fn start<K: Ord + Clone + Send + Sync + 'static, V: 'static>(
        store: Weak<Store<K, V>>,
    ) -> Self {
        let cancel = Cancellation::default();
        let token = cancel.clone();
        let task = tokio::spawn(async move {
            let mut previous = 0;
            loop {
                tokio::time::sleep(INTERVAL).await;
                let Some(size) = scan(&store, &token, false).await else {
                    continue;
                };
                let cycles = size.cycles(previous);
                previous = size.consolidated;
                for cycle in 1..=cycles {
                    let Some(pass) = scan(&store, &token, true).await else {
                        break;
                    };
                    if (size.total >= MEMORY_BUFFER && pass.total < MEMORY_BUFFER)
                        || (cycle > 2 && pass.evicted == 0)
                    {
                        break;
                    }
                }
            }
        });
        Self { cancel, task }
    }
}

#[derive(Default)]
struct Usage {
    total: usize,
    consolidated: usize,
    evicted: usize,
}

impl Usage {
    fn cycles(&self, previous: usize) -> usize {
        let growing = usize::from(self.consolidated > previous);
        if self.total < MEMORY_BUFFER / 2 {
            growing
        } else if self.total < MEMORY_BUFFER * 3 / 4 {
            1 + growing
        } else if self.total < MEMORY_BUFFER {
            2
        } else {
            6
        }
    }
}

#[derive(Clone, Copy)]
enum Component {
    Consolidated,
    LatestDelta,
    Differential,
    Previous,
    Snapshot,
}

impl<K> VersionIndex<K> {
    // SweepEnumerator.h:97-111. The newest delta can still be binding its
    // checkpoint file. Pin only the immutable components eligible for eviction.
    fn sweepable(&self) -> Vec<Arc<BTreeMap<K, Item>>> {
        let manager = &self.consolidation;
        std::iter::once(&manager.consolidated)
            .chain(manager.deltas.iter().rev().skip(1))
            .cloned()
            .collect()
    }

    fn unswept(&self) -> impl Iterator<Item = (&BTreeMap<K, Item>, Component)> {
        use Component::*;
        let manager = &self.consolidation;
        manager
            .deltas
            .last()
            .into_iter()
            .map(|rows| (rows.as_ref(), LatestDelta))
            .chain(
                std::iter::once(&self.differential)
                    .chain(manager.frozen.as_deref())
                    .flat_map(|d| [(d.current.as_ref(), Differential), (&d.previous, Previous)]),
            )
            .chain(
                self.snapshots
                    .by_visibility
                    .values()
                    .map(|s| (&s.rows, Snapshot)),
            )
    }
}

// The eviction range stays fixed across yields. Only the pressure estimate
// samples live components, whose sizes can change between batches.
async fn scan<K: Ord + Clone, V>(
    store: &Weak<Store<K, V>>,
    cancel: &Cancellation,
    sweep: bool,
) -> Option<Usage> {
    use Component::*;
    let mut usage = Usage::default();
    let eligible = {
        let store = store.upgrade()?;
        let state = store.state.lock().unwrap();
        if cancel.is_cancelled() || !state.ready() {
            return None;
        }
        state.versions.sweepable()
    };
    let mut index = 0;
    let mut after = None;
    loop {
        {
            let store = store.upgrade()?;
            let state = store.state.lock().unwrap();
            if cancel.is_cancelled() || !state.ready() {
                return None;
            }
            let mut remaining = BATCH;
            let components = eligible
                .iter()
                .map(|rows| (rows.as_ref(), Consolidated))
                .chain(state.versions.unswept());
            for (rows, component) in components.skip(index) {
                let start = after.take().map_or(Unbounded, Excluded);
                for (key, item) in rows.range((start, Unbounded)) {
                    let (bytes, evicted) = item.value.as_ref().map_or((0, false), |value| {
                        value.sweep(sweep && matches!(component, Consolidated))
                    });
                    let size = bytes
                        + match component {
                            Differential => item.key.len() + 2 * VALUE_METADATA,
                            Previous => 0,
                            _ => item.key.len() + VALUE_METADATA,
                        };
                    usage.total += size;
                    if matches!(component, Consolidated | LatestDelta) {
                        usage.consolidated += size;
                    }
                    usage.evicted += usize::from(evicted);
                    remaining -= 1;
                    if remaining == 0 {
                        after = Some(key.clone());
                        break;
                    }
                }
                if remaining == 0 {
                    break;
                }
                index += 1;
            }
            if remaining > 0 {
                return Some(usage);
            }
        }
        tokio::task::yield_now().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        checkpoint::ValueReference,
        codec::{Kind, Value},
    };
    use fube_txn::{storage::file_block::crc64, IStateProvider2};
    use std::{fs::File, sync::Arc};
    use uuid::Uuid;

    #[test]
    fn pressure_and_consolidated_growth_determine_the_pass_budget() {
        for (total, steady, growing) in [
            (MEMORY_BUFFER / 2 - 1, 0, 1),
            (MEMORY_BUFFER / 2, 1, 2),
            (MEMORY_BUFFER * 3 / 4, 2, 2),
            (MEMORY_BUFFER, 6, 6),
        ] {
            let usage = Usage {
                total,
                consolidated: 42,
                evicted: 0,
            };
            assert_eq!(usage.cycles(42), steady);
            assert_eq!(usage.cycles(41), growing);
        }
    }

    #[tokio::test]
    async fn batched_sweep_releases_bytes_not_readers_or_file_references() {
        let store = super::super::tests::store();
        let path = std::env::temp_dir().join(format!("store-sweep-{}", Uuid::new_v4()));
        let bytes = [1, 2, 3];
        std::fs::write(&path, bytes).unwrap();
        let file = Arc::new(File::open(&path).unwrap());
        std::fs::remove_file(path).unwrap();
        let reference = ValueReference {
            offset: 0,
            size: 3,
            checksum: crc64(&bytes),
        };
        let rows = (0..=BATCH as i32)
            .map(|key| {
                let value = Value::checkpoint(file.clone(), reference);
                value.bytes(true).unwrap();
                (
                    key,
                    Item {
                        key: Arc::from(key.to_le_bytes()),
                        version: 1,
                        kind: Kind::Add,
                        value: Some(value),
                    },
                )
            })
            .collect();
        let value = {
            let mut state = store.state.lock().unwrap();
            state.versions.consolidation.deltas = vec![Arc::new(rows), Arc::default()];
            state
                .versions
                .read(&(BATCH as i32), 1)
                .unwrap()
                .value
                .clone()
                .unwrap()
        };
        let held = value.resident().unwrap();
        let old = Arc::downgrade(&held);
        let weak = Arc::downgrade(&store);
        let manager = SweepManager::start(weak.clone());
        let cancel = manager.cancel.clone();
        store.state.lock().unwrap().sweep = Some(manager);
        let first = {
            let mut scan = std::pin::pin!(scan(&weak, &cancel, true));
            tokio::select! {
                biased;
                _ = &mut scan => panic!("sweep did not yield between batches"),
                _ = std::future::ready(()) => {}
            }
            // A newer delta shifts the live reverse-order index. The first
            // batch must not be visited again and lose its second chance.
            store
                .state
                .lock()
                .unwrap()
                .versions
                .consolidation
                .deltas
                .push(Arc::default());
            scan.await.unwrap()
        };
        assert_eq!(first.evicted, 0);
        let second = scan(&weak, &cancel, true).await.unwrap();
        assert_eq!(second.evicted, BATCH + 1);
        assert_eq!(first.total - second.total, (BATCH + 1) * bytes.len());
        assert_eq!(&*held, &bytes);
        drop(held);
        assert!(old.upgrade().is_none());
        assert_eq!(&*value.bytes(false).unwrap(), &bytes);
        assert!(value.resident().is_none());
        assert_eq!(&*value.bytes(true).unwrap(), &bytes);

        let mut pending = std::pin::pin!(scan(&weak, &cancel, true));
        tokio::select! {
            biased;
            _ = &mut pending => panic!("sweep did not yield between batches"),
            _ = std::future::ready(()) => {}
        }
        store.abort();
        assert!(pending.await.is_none());
        assert!(cancel.is_cancelled());
        assert_eq!(value.sweep(true), (3, false));
        drop(store);
        assert!(weak.upgrade().is_none());
    }
}
