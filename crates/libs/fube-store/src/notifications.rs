// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! IDictionaryChangeHandler.h and Store.h:4878-5057.

use crate::{
    codec::{Item, Kind},
    StateSerializer, Store,
};
use fube_txn::{ApiFuture, Error, Result, TransactionBase};
use std::sync::Arc;

bitflags::bitflags! {
    /// Native dictionary change mask.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct DictionaryChangeEventMask: u32 {
        const NONE = 0;
        const ADD = 0x1;
        const UPDATE = 0x2;
        const REMOVE = 0x4;
        const CLEAR = 0x8;
        const REBUILD = 0x10;
        const ALL = u32::MAX;
    }
}

impl From<Kind> for DictionaryChangeEventMask {
    fn from(kind: Kind) -> Self {
        match kind {
            Kind::Add => Self::ADD,
            Kind::Update => Self::UPDATE,
            Kind::Remove => Self::REMOVE,
        }
    }
}

/// Replica-local notifications during Apply, not a post-quorum commit receipt.
/// V2 awaits each callback and propagates failures through the provider path.
pub trait IDictionaryChangeHandler<K, V>: Send + Sync + 'static {
    fn on_added<'a>(
        &'a self,
        transaction: &'a dyn TransactionBase,
        key: K,
        value: V,
        sequence_number: i64,
        is_primary: bool,
    ) -> ApiFuture<'a, ()>;
    fn on_updated<'a>(
        &'a self,
        transaction: &'a dyn TransactionBase,
        key: K,
        value: V,
        sequence_number: i64,
        is_primary: bool,
    ) -> ApiFuture<'a, ()>;
    fn on_removed<'a>(
        &'a self,
        transaction: &'a dyn TransactionBase,
        key: K,
        sequence_number: i64,
        is_primary: bool,
    ) -> ApiFuture<'a, ()>;
    /// Managed NotifyDictionaryClearEventArgs carries only the commit LSN.
    fn on_cleared(&self, sequence_number: i64) -> ApiFuture<'_, ()>;
    fn on_rebuilt<'a>(&'a self, state: RebuiltState<'a, K, V>) -> ApiFuture<'a, ()>;
}

/// Ordered live (key, (commit LSN, value)) rows borrowed for one rebuild
/// callback. Persistent rows load verified bytes only when advanced.
pub struct RebuiltState<'a, K, V> {
    rows: Box<dyn Iterator<Item = &'a Item> + Send + Sync + 'a>,
    keys: &'a dyn StateSerializer<K>,
    values: &'a dyn StateSerializer<V>,
}

impl<K: 'static, V: 'static> Iterator for RebuiltState<'_, K, V> {
    type Item = Result<(K, (i64, V))>;

    fn next(&mut self) -> Option<Self::Item> {
        self.rows.next().map(|row| {
            let bytes = row
                .value
                .as_ref()
                .ok_or(Error::InvalidInput("deleted TStore rebuild row"))?
                .bytes(false)?;
            Ok((
                self.keys.read(&row.key)?,
                (row.version, self.values.read(&bytes)?),
            ))
        })
    }
}

impl<K, V> Store<K, V> {
    pub fn dictionary_change_handler(&self) -> Option<Arc<dyn IDictionaryChangeHandler<K, V>>> {
        self.state.lock().unwrap().handler.clone()
    }

    /// Replacing the handler does not cancel an already captured callback.
    pub fn set_dictionary_change_handler(
        &self,
        handler: Option<Arc<dyn IDictionaryChangeHandler<K, V>>>,
    ) {
        let old = std::mem::replace(&mut self.state.lock().unwrap().handler, handler);
        drop(old);
    }

    pub fn dictionary_change_handler_mask(&self) -> DictionaryChangeEventMask {
        self.state.lock().unwrap().mask
    }

    pub fn set_dictionary_change_handler_mask(&self, mask: DictionaryChangeEventMask) {
        self.state.lock().unwrap().mask = mask;
    }
}

impl<K: Ord + Clone + Sync + 'static, V: 'static> Store<K, V> {
    pub(crate) async fn notify_rebuilt(&self) -> Result<()> {
        let (handler, rows) = {
            let state = self.state.lock().unwrap();
            let Some(handler) = state
                .handler
                .as_ref()
                .filter(|_| state.mask.contains(DictionaryChangeEventMask::REBUILD))
            else {
                return Ok(());
            };
            (handler.clone(), state.versions.checkpoint_view())
        };
        handler
            .on_rebuilt(RebuiltState {
                rows: Box::new(rows.live_rows()),
                keys: self.keys.as_ref(),
                values: self.values.as_ref(),
            })
            .await
    }
}
