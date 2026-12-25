// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h:1252-1354,4708-4855; StoreKeysEnumerator.h and StoreKeyValueEnumerator.h.

use super::{active, check_cancel, ReadIsolationLevel, StoreTransaction};
use fube_runtime::ErrorKind;
use fube_txn::{Cancellation, Error, Result};
use std::{
    ops::Bound::{self, Excluded, Included, Unbounded},
    time::Duration,
};

/// A single-consumer snapshot cursor. Only the transaction's in-range write
/// keys are copied; committed keys are sought lazily in the version index.
pub struct KeyEnumerator<'a, K, V> {
    view: &'a StoreTransaction<K, V>,
    visibility: i64,
    start: Bound<K>,
    end: Bound<K>,
    pending: std::vec::IntoIter<K>,
    done: bool,
}

/// Values are read at advancement, not materialized when the cursor opens.
pub struct StoreEnumerator<'a, K, V> {
    keys: KeyEnumerator<'a, K, V>,
    current: Option<(i64, V)>,
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> StoreTransaction<K, V> {
    /// Enumerate keys in comparer order, including both optional endpoints.
    pub async fn create_key_enumerator(
        &self,
        first: Option<K>,
        last: Option<K>,
    ) -> Result<KeyEnumerator<'_, K, V>> {
        let _guard = self.enter()?;
        if self.read_isolation_level != ReadIsolationLevel::Snapshot {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "TStore enumeration requires snapshot isolation",
            ));
        }
        if matches!((&first, &last), (Some(a), Some(b)) if a > b) {
            return Err(Error::InvalidInput("reversed TStore enumeration range"));
        }
        self.store.check_access(false)?;
        // The key cursor registers visibility without taking a store lock.
        // Only fetching values enters the normal point-read lock path.
        let visibility = self.tx.get_visibility_sequence_number().await?;
        active(self.tx.as_ref())?;
        self.store.check_access(false)?;
        let start = first.map_or(Unbounded, Included);
        let end = last.map_or(Unbounded, Included);
        let state = self.store.state.lock().unwrap();
        let pending: Vec<_> = self
            .writes(&state)?
            .into_iter()
            .flat_map(|writes| writes.range::<K, _>((start.as_ref(), end.as_ref())))
            .map(|(key, _)| key.clone())
            .collect();
        Ok(KeyEnumerator {
            view: self,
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
    ) -> Result<StoreEnumerator<'_, K, V>> {
        Ok(StoreEnumerator {
            keys: self.create_key_enumerator(first, last).await?,
            current: None,
        })
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> KeyEnumerator<'_, K, V> {
    pub fn move_next(&mut self) -> Result<bool> {
        if self.done {
            return Ok(false);
        }
        let _guard = self.view.enter()?;
        self.view.store.check_access(false)?;
        let state = self.view.store.state.lock().unwrap();
        let writes = self.view.writes(&state)?;
        let bounds = (self.start.as_ref(), self.end.as_ref());
        let mut stored = state.versions.current.range::<K, _>(bounds).peekable();
        let mut pinned = state
            .versions
            .snapshot(self.visibility)
            .into_iter()
            .flat_map(|rows| rows.range::<K, _>(bounds))
            .peekable();
        loop {
            let committed = stored.peek().map(|(k, _)| *k);
            let retained = pinned.peek().map(|(k, _)| *k);
            let pending = self.pending.as_slice().first();
            let Some(key) = committed
                .into_iter()
                .chain(retained)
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
            stored.next_if(|(k, _)| *k == &key);
            pinned.next_if(|(k, _)| *k == &key);
            let item = writes
                .and_then(|w| w.get(&key))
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

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> StoreEnumerator<'_, K, V> {
    pub async fn move_next(&mut self, cancel: Cancellation) -> Result<bool> {
        if self.keys.done {
            return Ok(false);
        }
        check_cancel(&cancel)?;
        self.current = None;
        while self.keys.move_next()? {
            self.current = self
                .keys
                .view
                .conditional_get(
                    self.keys.current()?,
                    Some(Duration::from_secs(4)),
                    cancel.clone(),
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
