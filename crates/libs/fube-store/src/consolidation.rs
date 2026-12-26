// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Store.h:3212-3367 and ConsolidationManager.h:74-155,373-437.

use crate::{
    checkpoint::{MergePlan, PostMerge},
    versions::Consolidation,
    Store,
};
use fube_txn::{Cancellation, Error, Result};
use std::thread::{self, JoinHandle};

pub(crate) struct Task {
    cancel: Cancellation,
    thread: Option<JoinHandle<Result<Option<PostMerge>>>>,
}

impl Task {
    fn join(&mut self) -> Result<Option<PostMerge>> {
        self.thread
            .take()
            .unwrap()
            .join()
            .map_err(|_| Error::InvalidInput("TStore consolidation worker panicked"))?
    }

    pub fn cancel(mut self) -> Result<Option<PostMerge>> {
        self.cancel.cancel();
        match self.join() {
            Err(error) if error.kind() == fube_txn::ErrorKind::Canceled => Ok(None),
            result => result,
        }
    }

    pub fn process(task: &mut Option<Self>) -> Result<Option<PostMerge>> {
        if task
            .as_ref()
            .is_some_and(|task| task.thread.as_ref().unwrap().is_finished())
        {
            return task.take().unwrap().join();
        }
        Ok(None)
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        // A directory lock cannot be released while a writer is still using it.
        if let Some(worker) = &self.thread {
            self.cancel.cancel();
            if worker.thread().id() != thread::current().id() {
                if let Err(error) = self.join() {
                    if error.kind() != fube_txn::ErrorKind::Canceled {
                        eprintln!("TStore: consolidation failed during shutdown: {error}");
                    }
                }
            }
        }
    }
}

impl<K: Ord + Clone + Send + Sync + 'static, V: 'static> Store<K, V> {
    pub(crate) fn start_consolidation(
        &self,
        work: Consolidation<K>,
        merge: Option<MergePlan<K>>,
    ) -> Result<Task> {
        let cancel = Cancellation::default();
        let token = cancel.clone();
        let store = self.this.clone();
        let owner = self.owner()?;
        let id = self.id;
        let worker = thread::Builder::new()
            .name("tstore-fold".into())
            .spawn(move || {
                let mut folded = work.fold(owner.as_ref(), id, &token)?;
                let result = match merge {
                    Some(plan) => plan.run(Some(&mut folded.rows), &token)?,
                    None => None,
                };
                if let Some(store) = store.upgrade() {
                    let mut state = store.state.lock().unwrap();
                    if !token.is_cancelled() && state.ready() {
                        state.versions.install(folded);
                    }
                }
                Ok(result)
            })?;
        Ok(Task {
            cancel,
            thread: Some(worker),
        })
    }
}
