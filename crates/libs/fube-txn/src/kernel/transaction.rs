// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Ordinary Transaction.cpp:238–485 and TransactionBase.cpp:140–190 at SF
//! 51a7703. Observation lifetime is separate from shared-self activity lifetime.

use super::{
    identity,
    map::RecordNode,
    state::{CommitFailure, RetryDelay, StateMachine},
    status::{retryable, Status},
    version::Completion,
};
use crate::{
    ApiFuture, Cancellation, Error, ITransaction, ITransactionManager, LockContext,
    OperationContext, OperationData, Result, SequenceNumber, StateProviderId, TransactionBase,
    TransactionId, TransactionState,
};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicI64, Ordering},
        Arc, Mutex, Weak,
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

/// Run the native no-suspension prefix now. Only pending work enters the executor.
/// The spawned future, not the returned observer, owns every captured activity.
pub(crate) fn own<T: Clone + Send + Sync + 'static>(
    mut work: ApiFuture<'static, T>,
) -> ApiFuture<'static, T> {
    match work.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => Box::pin(async move { result }),
        Poll::Pending => {
            let completion = Completion::new();
            let observer = completion.clone();
            let runtime = tokio::runtime::Handle::try_current()
                .expect("transaction activities require a Tokio executor");
            drop(runtime.spawn(async move {
                completion.complete(work.await);
            }));
            Box::pin(async move { observer.wait().await.as_ref().clone() })
        }
    }
}

/// Clock/timer side-effect seam; the native classifier and retry loop remain real.
pub(crate) struct RetryRuntime {
    pub(crate) now: Arc<dyn Fn() -> Duration + Send + Sync>,
    pub(crate) delay: Arc<dyn Fn(Duration) -> ApiFuture<'static, ()> + Send + Sync>,
}

impl Default for RetryRuntime {
    fn default() -> Self {
        let origin = Instant::now();
        Self {
            now: Arc::new(move || origin.elapsed()),
            delay: Arc::new(|delay| {
                Box::pin(async move {
                    tokio::time::sleep(delay).await;
                    Ok(())
                })
            }),
        }
    }
}

#[derive(Clone)]
struct FirstOperation {
    _retention: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    metadata: Option<OperationData>,
    undo: Option<OperationData>,
    redo: Option<OperationData>,
    provider: StateProviderId,
    context: Option<Arc<dyn OperationContext>>,
}

#[derive(Default)]
struct Writes {
    write: bool,
    first: Option<FirstOperation>,
}

/// Ordinary Service Fabric transaction. Obtain a shared instance from
/// [`ITransactionManager::create_transaction`]. It holds a weak manager reference.
/// Keep the returned `Arc` intact, use one operation at a time and call
/// [`TransactionBase::dispose`] explicitly.
/// [`ITransaction`] supplies commit and abort.
/// [Native class](https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/common/Transaction.h#L10-L51).
pub struct Transaction {
    limits: Mutex<Option<Arc<super::limits::Limits>>>,
    owner_capacity: Mutex<Option<tokio::sync::OwnedSemaphorePermit>>,
    lock_capacity: Mutex<Vec<Option<tokio::sync::OwnedSemaphorePermit>>>,
    self_weak: Weak<Self>,
    manager: Option<Weak<dyn ITransactionManager>>,
    id: TransactionId,
    primary: bool,
    state: StateMachine,
    commit_lsn: AtomicI64,
    visibility: AtomicI64,
    writes: Mutex<Writes>,
    locks: Mutex<Vec<Arc<dyn LockContext>>>,
    disposed: AtomicBool,
    processed: Mutex<Weak<RecordNode>>,
    delay: RetryDelay,
    retry: Arc<RetryRuntime>,
}

impl Transaction {
    pub(crate) fn create(
        manager: Weak<dyn ITransactionManager>,
        primary: bool,
        kind: identity::IdentityKind,
        retry: Arc<RetryRuntime>,
    ) -> Result<Arc<Self>> {
        let id = identity::generate()?;
        Ok(Self::allocate(
            Some(manager),
            match kind {
                identity::IdentityKind::Ordinary => id,
                identity::IdentityKind::Atomic => -id,
            },
            primary,
            retry,
        ))
    }

    /// Each decoded record receives its own Active transaction object.
    pub(crate) fn replay(id: TransactionId) -> Result<Arc<Self>> {
        identity::replay(id)?;
        Ok(Self::replay_object(id))
    }

    // Offline provider recovery must not move the live process ID generator.
    pub(crate) fn replay_object(id: TransactionId) -> Arc<Self> {
        Self::allocate(None, id, false, Arc::new(RetryRuntime::default()))
    }

    fn allocate(
        manager: Option<Weak<dyn ITransactionManager>>,
        id: TransactionId,
        primary: bool,
        retry: Arc<RetryRuntime>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|self_weak| Self {
            limits: Mutex::new(None),
            owner_capacity: Mutex::new(None),
            lock_capacity: Mutex::new(Vec::new()),
            self_weak: self_weak.clone(),
            manager,
            id,
            primary,
            state: StateMachine::new(),
            commit_lsn: AtomicI64::new(-1),
            visibility: AtomicI64::new(-1),
            writes: Mutex::new(Writes::default()),
            locks: Mutex::new(Vec::new()),
            disposed: AtomicBool::new(false),
            processed: Mutex::default(),
            delay: RetryDelay::new(),
            retry,
        })
    }

    pub(crate) fn bind_limits(&self, limits: Arc<super::limits::Limits>) -> Result<()> {
        *self.owner_capacity.lock().unwrap() = Some(limits.owner()?);
        *self.limits.lock().unwrap() = Some(limits);
        Ok(())
    }
    pub(super) fn shared(&self) -> Result<Arc<Self>> {
        self.self_weak
            .upgrade()
            .ok_or_else(|| Status::InvalidOperation.error())
    }

    pub(crate) fn manager(&self) -> Result<Arc<dyn ITransactionManager>> {
        self.manager
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(|| Status::ObjectClosed.error())
    }

    #[cfg(test)]
    pub(crate) fn has_cached_first(&self) -> bool {
        self.writes.lock().expect("writes poisoned").first.is_some()
    }

    pub(crate) fn is_write(&self) -> bool {
        self.writes.lock().expect("writes poisoned").write
    }

    pub(crate) fn is_disposed(&self) -> bool {
        self.disposed.load(Ordering::Acquire)
    }

    // Commit can finish before Dispose; a disposal-triggered abort does the
    // reverse. Keep the application owner until both obligations have ended.
    pub(super) fn processed(&self, terminal: &Arc<RecordNode>) {
        let mut slot = self.processed.lock().unwrap();
        if self.is_disposed() {
            drop(slot);
            terminal.release_primary_chain();
        } else {
            *slot = Arc::downgrade(terminal);
        }
    }

    pub(super) fn system_abort(self: Arc<Self>) -> Result<()> {
        self.state.system_begin_abort()?;
        self.start_abort();
        Ok(())
    }

    fn start_abort(self: Arc<Self>) {
        drop(own(Box::pin(self.abort_worker())));
    }

    async fn abort_worker(self: Arc<Self>) -> Result<()> {
        if !self.is_write() {
            self.state.abort_successful();
            return Ok(());
        }
        // Manager expiry deliberately leaves Aborting, before completion hooks.
        let manager = self.manager()?;
        let first = self.writes.lock().expect("writes poisoned").first.clone();
        if let Some(first) = first {
            if let Some(context) = first.context {
                manager
                    .single_operation_transaction_abort_unlock(first.provider, context.as_ref())
                    .expect("native cached abort wrapper must succeed after its activity gate");
            }
            self.writes.lock().expect("writes poisoned").first = None;
            self.state.abort_successful();
            return Ok(());
        }
        loop {
            match manager.abort_transaction(self.clone()).await {
                Ok(_) => {
                    self.state.abort_successful();
                    return Ok(());
                }
                Err(error) if retryable(&error) => {
                    (self.retry.delay)(self.delay.get())
                        .await
                        .expect("native abort retry timer succeeds");
                    self.delay.double();
                }
                Err(error) => {
                    self.state.abort_faulted();
                    return Err(error);
                }
            }
        }
    }

    async fn commit_worker(
        self: Arc<Self>,
        manager: Arc<dyn ITransactionManager>,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> Result<()> {
        if !self.is_write() {
            self.state.commit_successful();
            return Ok(());
        }
        let started = (self.retry.now)();
        loop {
            let first = self.writes.lock().expect("writes poisoned").first.clone();
            let attempted = if let Some(first) = first {
                manager
                    .begin_transaction_async(
                        self.clone(),
                        first.metadata,
                        first.undo,
                        first.redo,
                        first.provider,
                        first.context,
                    )
                    .await
            } else {
                manager.commit_transaction(self.clone()).await
            };
            match attempted {
                Ok(_) => {
                    // Native successful single commit retains firstOperation_.
                    self.state.commit_successful();
                    return Ok(());
                }
                Err(error) => {
                    // The watch/token are consulted only for classified errors.
                    let decision = if retryable(&error) {
                        let cancelled = cancellation.is_cancelled();
                        let elapsed = if cancelled {
                            Duration::ZERO
                        } else {
                            (self.retry.now)().saturating_sub(started)
                        };
                        self.state
                            .commit_failure(&error, cancelled, elapsed, timeout)
                    } else {
                        self.state.commit_faulted();
                        CommitFailure::Faulted
                    };
                    match decision {
                        CommitFailure::Cancelled => return Err(Status::Cancelled.error()),
                        CommitFailure::TimedOut => return Err(Status::Timeout.error()),
                        CommitFailure::Faulted => return Err(error),
                        CommitFailure::Retry => {
                            (self.retry.delay)(self.delay.get())
                                .await
                                .expect("native commit retry timer succeeds");
                            self.delay.double();
                        }
                    }
                }
            }
        }
    }
}

impl TransactionBase for Transaction {
    fn get_is_primary_transaction(&self) -> bool {
        self.primary
    }
    fn get_transaction_id(&self) -> TransactionId {
        self.id
    }
    fn get_is_atomic_operation(&self) -> bool {
        self.id < 0
    }
    fn get_is_valid_transaction(&self) -> bool {
        self.id != 0
    }
    fn get_state(&self) -> TransactionState {
        self.state.get_state()
    }
    fn get_commit_sequence_number(&self) -> SequenceNumber {
        self.commit_lsn.load(Ordering::Acquire)
    }
    fn set_commit_sequence_number(&self, value: SequenceNumber) -> Result<()> {
        if value <= 0 {
            return Err(Error::InvalidInput("nonpositive native commit LSN"));
        }
        self.commit_lsn
            .compare_exchange(-1, value, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| Error::InvalidInput("native commit LSN already assigned"))
    }
    fn add_lock_context(&self, context: Arc<dyn LockContext>) -> Result<()> {
        // TransactionBase.cpp:243-257 gates writes, not lock registration.
        // Secondary readers also retire provider contexts on Dispose.
        let mut locks = self.locks.lock().expect("locks poisoned");
        let limits = self.limits.lock().unwrap().clone();
        if limits.is_some() && locks.len() >= 64 {
            return Err(Error::ResourceLimit("retained transaction lock list"));
        }
        let permit = limits.map(|limits| limits.lock()).transpose()?;
        self.lock_capacity.lock().unwrap().push(permit);
        locks.push(context);
        Ok(())
    }
    fn dispose(&self) -> Result<()> {
        if self.is_disposed() {
            return Ok(());
        }
        if !self.get_is_atomic_operation() {
            let transaction = self.shared()?;
            let abort = self.state.dispose_begin_abort(|| {
                let version = self.visibility.load(Ordering::Acquire);
                if version == -1 {
                    Ok(())
                } else {
                    self.manager()?.unregister(version)
                }
            });
            if abort.is_ok() {
                transaction.start_abort();
            }
        }
        let locks = self.locks.lock().expect("locks poisoned");
        for (index, context) in locks.iter().enumerate() {
            if !context.is_tracking_context() {
                context.unlock()?;
                // Keep native list/retry behavior; retire only this successful
                // obligation. Failed and later slots remain charged.
                self.lock_capacity.lock().unwrap()[index].take();
            }
        }
        // Native tracking lists stay retained, but successful Dispose has no
        // remaining nontracking work obligation. Bound retained list separately.
        self.lock_capacity
            .lock()
            .unwrap()
            .iter_mut()
            .for_each(|slot| {
                slot.take();
            });
        self.disposed.store(true, Ordering::Release);
        let terminal = self.processed.lock().unwrap().upgrade();
        if let Some(terminal) = terminal {
            terminal.release_primary_chain();
        }
        Ok(())
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if !self.disposed.load(Ordering::Acquire) {
            for context in self.locks.get_mut().expect("locks poisoned").iter() {
                if !context.is_tracking_context() {
                    let _ = context.unlock();
                }
            }
        }
    }
}

impl ITransaction for Transaction {
    fn commit(&self) -> ApiFuture<'_, ()> {
        self.commit_with_options(None, Cancellation::default())
    }
    fn commit_with_options(
        &self,
        timeout: Option<Duration>,
        cancellation: Cancellation,
    ) -> ApiFuture<'_, ()> {
        let transaction = match self.shared() {
            Ok(transaction) => transaction,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        if let Err(error) = self.state.begin_commit() {
            return Box::pin(async move { Err(error) });
        }
        let manager = match self.manager() {
            Ok(manager) => manager,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        own(Box::pin(async move {
            transaction
                .commit_worker(manager, timeout, cancellation)
                .await
        }))
    }
    fn abort(&self) -> Result<()> {
        let transaction = self.shared()?;
        self.state.user_begin_abort()?;
        transaction.start_abort();
        Ok(())
    }
}

impl Transaction {
    /// Synchronously admit a write under the Active-state and creation-role checks.
    ///
    /// The first write validates registration and caches the payload and context.
    /// The second submits the cached Begin before its own Operation. Failure does
    /// not undo earlier admissions; success is neither Apply nor quorum/commit.
    /// [Admission](https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/common/Transaction.cpp#L238-L308).
    pub fn add_operation(
        &self,
        metadata: Option<OperationData>,
        undo: Option<OperationData>,
        redo: Option<OperationData>,
        provider: StateProviderId,
        context: Option<Arc<dyn OperationContext>>,
    ) -> Result<()> {
        self.state.add_operation(|| {
            if !self.primary {
                return Err(Status::TransactionNotActive.error());
            }
            let manager = self.manager()?;
            let mut writes = self.writes.lock().expect("writes poisoned");
            if !writes.write {
                self.shared()?;
                manager.error_if_state_provider_is_not_registered(provider, self.id)?;
                let retention = self
                    .limits
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|limits| {
                        let bytes = [&metadata, &undo, &redo]
                            .iter()
                            .filter_map(|data| data.as_ref())
                            .map(|data| data.retained_bytes())
                            .sum();
                        limits.cached(bytes)
                    })
                    .transpose()?;
                writes.write = true;
                writes.first = Some(FirstOperation {
                    _retention: retention,
                    metadata,
                    undo,
                    redo,
                    provider,
                    context,
                });
                return Ok(());
            }

            if let Some(first) = &writes.first {
                manager.begin_transaction(
                    self,
                    first.metadata.clone(),
                    first.undo.clone(),
                    first.redo.clone(),
                    first.provider,
                    first.context.clone(),
                )?;
                writes.first = None;
            }
            manager.add_operation(self, metadata, undo, redo, provider, context)
        })
    }
    /// Register and cache the snapshot version sampled at the dispatch barrier.
    /// This is not the commit LSN. Disposal unregisters the version; dropping
    /// the observation future does not release the registration.
    /// [Read](https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/common/Transaction.cpp#L387-L404);
    /// [registration](https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/data/txnreplicator/loggingreplicator/VersionManager.cpp#L276-L319).
    pub fn get_visibility_sequence_number(&self) -> ApiFuture<'_, SequenceNumber> {
        let transaction = match self.shared() {
            Ok(transaction) => transaction,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        if let Err(error) = self.state.begin_read() {
            return Box::pin(async move { Err(error) });
        }
        own(Box::pin(async move {
            let result = async {
                let manager = transaction.manager()?;
                let cached = transaction.visibility.load(Ordering::Acquire);
                if cached != -1 {
                    return Ok(cached);
                }
                let version = manager.register().await?;
                transaction.visibility.store(version, Ordering::Release);
                Ok(version)
            }
            .await;
            transaction.state.end_read();
            result
        }))
    }
}

impl Transaction {
    pub(super) fn atomic(
        self: Arc<Self>,
        submit: impl FnOnce() -> Result<ApiFuture<'static, i64>>,
    ) -> ApiFuture<'static, i64> {
        if !self.primary || self.is_disposed() || !self.get_is_atomic_operation() {
            return Box::pin(async { Err(Status::TransactionNotActive.error()) });
        }
        if let Err(error) = self.state.begin_atomic_operation() {
            return Box::pin(async move { Err(error) });
        }
        let admitted = submit();
        own(Box::pin(async move {
            let result = match admitted {
                Ok(completion) => completion.await,
                Err(error) => Err(error),
            };
            match &result {
                Ok(_) => self.state.commit_successful(),
                Err(error) if crate::is_retriable_admission_error(error) => {
                    self.state.atomic_retry()
                }
                Err(_) => self.state.commit_faulted(),
            }
            result
        }))
    }
}
