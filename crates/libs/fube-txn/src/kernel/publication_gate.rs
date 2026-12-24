//! V1 assignment and V2 publication retire before the final dispatch boundary.
//! Accepted drivers outlive that boundary until processing and disposal finish.

use super::{primary_election::PrimaryElection, status::Status};
use crate::{Error, Result};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::Notify;

pub(super) struct PublicationGate {
    state: Mutex<State>,
    changed: Notify,
}

struct State {
    accepting: bool,
    pending: usize,
    drivers: usize,
    election: Option<Arc<PrimaryElection>>,
}

pub(super) struct Publication(Arc<PublicationGate>);
pub(super) struct Driver(Arc<PublicationGate>);

impl Drop for Publication {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().pending -= 1;
        self.0.changed.notify_waiters();
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().drivers -= 1;
        self.0.changed.notify_waiters();
    }
}

thread_local! {
    static PUBLICATIONS: std::cell::RefCell<Vec<Weak<PublicationGate>>> = const { std::cell::RefCell::new(Vec::new()) };
}

struct ReentryScope;
impl Drop for ReentryScope {
    fn drop(&mut self) {
        PUBLICATIONS.with(|owners| {
            owners.borrow_mut().pop().expect("upper publication scope");
        });
    }
}

impl PublicationGate {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                accepting: true,
                pending: 0,
                drivers: 0,
                election: None,
            }),
            changed: Notify::new(),
        })
    }

    fn reject_reentry(&self) -> Result<()> {
        if PUBLICATIONS.with(|owners| {
            owners
                .borrow()
                .iter()
                .any(|owner| std::ptr::eq(owner.as_ptr(), self))
        }) {
            return Err(Error::InvalidInput("same-upper publication reentry"));
        }
        Ok(())
    }

    pub(super) fn publish<T>(self: &Arc<Self>, publish: impl FnOnce() -> Result<T>) -> Result<T> {
        self.reject_reentry()?;
        PUBLICATIONS.with(|owners| {
            let mut owners = owners.borrow_mut();
            if owners.len() >= 32 {
                return Err(Status::InsufficientResources.error());
            }
            owners.push(Arc::downgrade(self));
            Ok(())
        })?;
        let _scope = ReentryScope;
        publish()
    }

    pub(super) fn elect(self: &Arc<Self>) -> Result<(Arc<PrimaryElection>, Driver)> {
        let mut state = self.state.lock().unwrap();
        if state.election.is_some() || state.drivers != 0 || state.pending != 0 {
            return Err(Error::InvalidInput(
                "previous scheduling generation is not drained",
            ));
        }
        let election = Arc::new(PrimaryElection::default());
        state.election = Some(election.clone());
        state.accepting = true;
        state.drivers += 1;
        Ok((election, Driver(self.clone())))
    }

    pub(super) fn request_group(self: &Arc<Self>) -> Option<(Arc<PrimaryElection>, Driver)> {
        let mut state = self.state.lock().unwrap();
        let election = state.election.as_ref()?.clone();
        if !election.groups.request() {
            return None;
        }
        state.drivers += 1;
        Some((election, Driver(self.clone())))
    }

    pub(super) fn reserve(
        self: &Arc<Self>,
    ) -> Result<(Publication, Driver, Option<Arc<PrimaryElection>>)> {
        self.reject_reentry()?;
        let mut state = self.state.lock().unwrap();
        if !state.accepting {
            return Err(Error::Closed);
        }
        state.pending += 1;
        state.drivers += 1;
        Ok((
            Publication(self.clone()),
            Driver(self.clone()),
            state.election.clone(),
        ))
    }

    pub(super) fn fence(&self) {
        let mut state = self.state.lock().unwrap();
        state.accepting = false;
        if let Some(election) = state.election.take() {
            election.retire();
        }
    }

    #[cfg(test)]
    pub(super) fn fenced(&self) -> bool {
        !self.state.lock().unwrap().accepting
    }

    async fn wait(&self, done: impl Fn(&State) -> bool) {
        loop {
            let changed = self.changed.notified();
            if done(&self.state.lock().unwrap()) {
                return;
            }
            changed.await;
        }
    }

    pub(super) async fn published(&self) {
        self.wait(|state| state.pending == 0).await;
    }

    pub(super) async fn drained(&self) {
        self.wait(|state| state.drivers == 0).await;
    }
}
