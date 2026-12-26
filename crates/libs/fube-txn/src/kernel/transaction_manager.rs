// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Ordinary primary transactions (SF loggingreplicator/TransactionManager.cpp).
//! Providers supply named data; the replicated log owns LSN ordering. Begin
//! and Add return admission, while single writes and End observe processing.

use super::{
    limits::Limits,
    logging_replicator::{Activity, LoggingReplicator, ProcessingRole},
    record::{Record, RecordKind},
    status::Status,
    transaction::{own, RetryRuntime},
};
use crate::{
    ApiFuture, ITransactionManager, OperationContext, OperationData, Result, SequenceNumber,
    Transaction, TransactionBase, TransactionId,
};
#[cfg(test)]
use std::sync::Mutex;
use std::sync::{Arc, OnceLock, Weak};

pub(super) struct TransactionManager {
    kernel: Weak<LoggingReplicator>,
    limits: OnceLock<Arc<Limits>>,
    retry: Arc<RetryRuntime>,
    #[cfg(test)]
    throttle: Mutex<std::collections::VecDeque<Result<()>>>,
}

pub(super) struct Operation {
    pub(super) metadata: OperationData,
    pub(super) undo: Option<OperationData>,
    pub(super) redo: Option<OperationData>,
    pub(super) context: Option<Arc<dyn OperationContext>>,
}

pub(super) enum Write {
    Begin,
    Operation,
}

impl Operation {
    fn begin(
        self,
        transaction_id: TransactionId,
        single: bool,
    ) -> (Record, Option<Arc<dyn OperationContext>>) {
        let kind = RecordKind::Begin {
            transaction_id,
            single,
            metadata: Some(self.metadata),
            undo: self.undo,
            redo: self.redo,
        };
        (Record { lsn: -1, kind }, self.context)
    }
}

impl TransactionManager {
    pub(super) fn new(kernel: Weak<LoggingReplicator>, retry: Arc<RetryRuntime>) -> Self {
        Self {
            kernel,
            limits: OnceLock::new(),
            retry,
            #[cfg(test)]
            throttle: Mutex::default(),
        }
    }

    fn kernel(&self) -> Arc<LoggingReplicator> {
        self.kernel
            .upgrade()
            .expect("transaction manager is owned by the kernel")
    }

    pub(super) fn enable_limits(&self) {
        self.limits.get_or_init(Limits::new);
    }

    pub(super) fn create(
        &self,
        manager: Weak<dyn ITransactionManager>,
    ) -> Result<Arc<Transaction>> {
        let kernel = self.kernel();
        kernel.gate()?;
        let transaction = Transaction::create(
            manager,
            kernel.role() == ProcessingRole::Primary,
            self.retry.clone(),
        )?;
        if let Some(limits) = self.limits.get() {
            transaction.bind_limits(limits.clone())?;
        }
        Ok(transaction)
    }

    pub(super) fn admit(
        &self,
        transaction: &Transaction,
        write: Write,
        operation: Operation,
    ) -> Result<()> {
        let transaction_id = transaction.get_transaction_id();
        let (record, context) = match write {
            Write::Begin => operation.begin(transaction_id, false),
            Write::Operation => {
                let kind = RecordKind::Operation {
                    transaction_id,
                    redo_only: false,
                    metadata: Some(operation.metadata),
                    undo: operation.undo,
                    redo: operation.redo,
                };
                (Record { lsn: -1, kind }, operation.context)
            }
        };
        self.kernel()
            .admit(record, Some(transaction.shared()?), context)
            .map(|_| ())
    }

    pub(super) fn single(
        &self,
        transaction: Arc<Transaction>,
        operation: Operation,
    ) -> ApiFuture<'static, SequenceNumber> {
        let (record, context) = operation.begin(transaction.get_transaction_id(), true);
        self.kernel()
            .observe_async(record, Some(transaction), context)
    }

    pub(super) fn end_record(transaction_id: TransactionId, committed: bool) -> Record {
        Record {
            lsn: -1,
            kind: RecordKind::End {
                transaction_id,
                committed,
            },
        }
    }

    pub(super) fn end(
        &self,
        transaction: Arc<Transaction>,
        committed: bool,
    ) -> ApiFuture<'static, SequenceNumber> {
        let record = Self::end_record(transaction.get_transaction_id(), committed);
        self.kernel().observe_async(record, Some(transaction), None)
    }

    #[cfg(test)]
    pub(super) fn script_throttle(&self, outcomes: impl IntoIterator<Item = Result<()>>) {
        let outcomes: Vec<_> = outcomes.into_iter().collect();
        assert!(outcomes.iter().all(|outcome| outcome
            .as_ref()
            .err()
            .is_none_or(|error| Status::ServiceTooBusy.matches(error))));
        self.throttle.lock().unwrap().extend(outcomes);
    }

    pub(super) fn preflight(&self, record: &Record) -> Result<()> {
        let kernel = self.kernel();
        kernel.gate()?;
        kernel.preflight_routing(record)?;
        if record.transaction_id().is_some_and(|id| id <= 0)
            || matches!(
                record.kind,
                RecordKind::Operation {
                    redo_only: true,
                    ..
                }
            )
        {
            return Err(Status::NotImplemented.error());
        }
        if kernel.role() == ProcessingRole::Primary
            && matches!(
                record.kind,
                RecordKind::Begin { .. } | RecordKind::Operation { .. }
            )
        {
            if let Some(checkpoints) = kernel.checkpoints() {
                checkpoints.throttle()?;
            }
            #[cfg(test)]
            if let Some(outcome) = self.throttle.lock().unwrap().pop_front() {
                outcome?;
            }
        }
        if kernel.faults.is_closing() {
            return Err(Status::ObjectClosed.error());
        }
        if kernel.role() != ProcessingRole::Primary {
            return Err(Status::NotPrimary.error());
        }
        Ok(())
    }

    pub(super) fn needs_group_commit(&self, record: &Record) -> bool {
        let kernel = self.kernel();
        let truncate_head = match kernel
            .checkpoints()
            .map_or(Ok(false), |manager| manager.after_record(record))
        {
            Ok(inserted) => inserted,
            Err(error) => {
                kernel.faults.report_checkpoint_fault(error);
                false
            }
        };
        truncate_head
            || matches!(
                record.kind,
                RecordKind::Begin { single: true, .. } | RecordKind::End { .. }
            )
    }

    pub(super) fn start_completion(&self, activity: Arc<Activity>) {
        let kernel = self.kernel();
        drop(own(Box::pin(async move {
            let result = activity.primary_result().await;
            // TransactionManager.cpp:498-518: Unlock also runs on failure.
            // Its own service fault does not replace the accepted result.
            kernel.operations.unlock(&activity.node);
            if matches!(
                activity.node.record().kind,
                RecordKind::Begin { single: true, .. } | RecordKind::End { .. }
            ) {
                if let Some(owner) = activity.node.primary_transaction() {
                    owner.processed(&activity.node);
                }
            }
            activity.processing.complete(Ok(()));
            activity
                .result
                .complete(result.map(|_| activity.node.lsn()));
            Ok(())
        })));
    }
}
