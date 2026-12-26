// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h:1252-1354,4708-4855; StoreKeysEnumerator.h and StoreKeyValueEnumerator.h.

use super::{active, check_cancel, ReadIsolationLevel, StoreTransaction};
use fube_txn::{Cancellation, Error, ErrorKind, Result};
use std::{
    ops::Bound::{self, Excluded, Included, Unbounded},
    time::Duration,
};

/// A single-consumer snapshot cursor. Only the transaction's in-range write
/// keys are copied; committed keys are sought lazily in the version index.
pub struct KeyEnumerator<K, V> {
    view: StoreTransaction<K, V>,
    visibility: i64,
    start: Bound<K>,
    end: Bound<K>,
    pending: std::vec::IntoIter<K>,
    done: bool,
}

/// Values are read at advancement, not materialized when the cursor opens.
pub struct StoreEnumerator<K, V> {
    keys: KeyEnumerator<K, V>,
    current: Option<(i64, V)>,
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> StoreTransaction<K, V> {
    /// Enumerate keys in comparer order, including both optional endpoints.
    pub async fn create_key_enumerator(
        &self,
        first: Option<K>,
        last: Option<K>,
    ) -> Result<KeyEnumerator<K, V>> {
        let _guard = self.enter()?;
        if self.read_isolation_level() != ReadIsolationLevel::Snapshot {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "TStore enumeration requires snapshot isolation",
            ));
        }
        if matches!((&first, &last), (Some(a), Some(b)) if a > b) {
            return Err(Error::InvalidInput("reversed TStore enumeration range"));
        }
        self.check_readable()?;
        // The key cursor registers visibility without taking a store lock.
        // Only fetching values enters the normal point-read lock path.
        let visibility = self.tx.get_visibility_sequence_number().await?;
        active(self.tx.as_ref())?;
        self.check_readable()?;
        let start = first.map_or(Unbounded, Included);
        let end = last.map_or(Unbounded, Included);
        let state = self.store.state.lock().unwrap();
        let pending: Vec<_> = self
            .writes(&state)?
            .range::<K, _>((start.as_ref(), end.as_ref()))
            .map(|(key, _)| key.clone())
            .collect();
        Ok(KeyEnumerator {
            view: StoreTransaction {
                store: self.store.clone(),
                tx: self.tx.clone(),
                lease: self.lease.clone(),
            },
            visibility,
            start,
            end,
            pending: pending.into_iter(),
            done: false,
        })
    }

    /// Enumerate keys together with their version LSN and value.
    pub async fn create_enumerator(
        &self,
        first: Option<K>,
        last: Option<K>,
    ) -> Result<StoreEnumerator<K, V>> {
        Ok(StoreEnumerator {
            keys: self.create_key_enumerator(first, last).await?,
            current: None,
        })
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> KeyEnumerator<K, V> {
    pub fn move_next(&mut self) -> Result<bool> {
        if self.done {
            return Ok(false);
        }
        let _guard = self.view.enter()?;
        self.view.check_readable()?;
        let state = self.view.store.state.lock().unwrap();
        let writes = self.view.writes(&state)?;
        let bounds = (self.start.as_ref(), self.end.as_ref());
        let mut sources: Vec<_> = state
            .versions
            .key_sources(self.visibility)
            .map(|rows| rows.range::<K, _>(bounds).peekable())
            .collect();
        loop {
            let pending = self.pending.as_slice().first();
            let Some(key) = sources
                .iter_mut()
                .filter_map(|source| source.peek().map(|(k, _)| *k))
                .chain(pending)
                .min()
                .cloned()
            else {
                self.done = true;
                return Ok(false);
            };
            // Advance all sources on equality. A pending deletion shadows
            // the snapshot rather than falling back to its old value.
            if pending == Some(&key) {
                self.pending.next();
            }
            for source in &mut sources {
                source.next_if(|(k, _)| *k == &key);
            }
            let item = writes
                .get(&key)
                .or_else(|| state.versions.read(&key, self.visibility));
            if item.is_some_and(|item| item.value.is_some()) {
                self.start = Excluded(key);
                return Ok(true);
            }
        }
    }

    pub fn current(&self) -> Result<&K> {
        match &self.start {
            Excluded(key) if !self.done => Ok(key),
            _ => Err(Error::new(
                ErrorKind::InvalidState,
                "TStore cursor not positioned",
            )),
        }
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> StoreEnumerator<K, V> {
    pub async fn move_next(&mut self, cancel: Cancellation) -> Result<bool> {
        self.move_next_filtered(cancel, |_| true).await
    }

    /// Apply a key predicate outside the store lock, before fetching or
    /// deserializing a visible value (managed TStore.cs:6969-7040).
    pub async fn move_next_filtered(
        &mut self,
        cancel: Cancellation,
        mut filter: impl FnMut(&K) -> bool,
    ) -> Result<bool> {
        if self.keys.done {
            return Ok(false);
        }
        check_cancel(&cancel)?;
        self.current = None;
        while self.keys.move_next()? {
            let key = self.keys.current()?;
            let selected = filter(key);
            check_cancel(&cancel)?;
            if !selected {
                continue;
            }
            self.current = self
                .keys
                .view
                .read_value(
                    key,
                    Some(Duration::from_secs(4)),
                    cancel.clone(),
                    Some(self.keys.visibility),
                )
                .await?;
            if self.current.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn current(&self) -> Result<(&K, (i64, &V))> {
        let (version, value) = self
            .current
            .as_ref()
            .ok_or_else(|| Error::new(ErrorKind::InvalidState, "TStore cursor not positioned"))?;
        Ok((self.keys.current()?, (*version, value)))
    }
}
