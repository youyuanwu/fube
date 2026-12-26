//! Bounded provider callbacks. The owner enrolls calls under admission, then
//! releases their start gates only after publishing outside the lock.

use std::{future::Future, time::Duration};

use fube_core::hosting::{OwnedCall, OwnedCallPermit, OwnedDisposition};
use tokio::{sync::oneshot, task::JoinSet, time::timeout};

use super::{copy_sender::CopyResult, Charge, Submit};
use crate::{extensions::ReplayOperation, wire::Actor, Epoch, Error, Result};

pub(super) enum Completion {
    Context(CopyResult),
    InitialProgress(Result<i64>),
    Epoch(Result<()>),
    DataLoss(Result<Option<i64>>),
    Replay {
        revision: u64,
        sequence: i64,
        epoch: Epoch,
        result: Result<(Option<ReplayOperation>, Charge)>,
    },
    Copy {
        actor: Actor,
        session: u64,
        result: CopyResult,
    },
}

pub(super) fn gated_call<T: Send + 'static>(
    permit: OwnedCallPermit,
    future: impl Future<Output = Result<T>> + Send + 'static,
) -> (oneshot::Sender<()>, OwnedCall<T>) {
    let (start, started) = oneshot::channel();
    let call = permit.run_future(async move {
        started.await.map_err(|_| Error::Closed)?;
        future.await
    });
    (start, call)
}

pub(super) async fn timed<T: Send + 'static>(
    mut call: OwnedCall<T>,
    deadline: Duration,
) -> Result<T> {
    match timeout(deadline, &mut call).await {
        Ok(result) => result,
        Err(_) => {
            call.cancel_and_wait().await;
            Err(Error::Timeout)
        }
    }
}

#[derive(Default)]
pub(super) struct ProviderJobs {
    tasks: JoinSet<Completion>,
    starts: Vec<oneshot::Sender<()>>,
    dispositions: Vec<OwnedDisposition>,
}

impl ProviderJobs {
    pub(super) fn enroll<T: Send + 'static>(
        &mut self,
        permit: OwnedCallPermit,
        future: impl Future<Output = Result<T>> + Send + 'static,
    ) -> OwnedCall<T> {
        let (start, call) = gated_call(permit, future);
        self.starts.push(start);
        self.dispositions.retain(|record| !record.is_finished());
        self.dispositions.push(call.disposition());
        call
    }

    pub(super) fn spawn<T: Send + 'static>(
        &mut self,
        permit: OwnedCallPermit,
        deadline: Duration,
        future: impl Future<Output = Result<T>> + Send + 'static,
        complete: impl FnOnce(Result<T>) -> Completion + Send + 'static,
    ) {
        let call = self.enroll(permit, future);
        self.tasks
            .spawn(async move { complete(timed(call, deadline).await) });
    }

    pub(super) fn publish(&mut self, healthy: bool) {
        for start in self.starts.drain(..) {
            if healthy {
                let _ = start.send(());
            }
        }
    }

    pub(super) fn len(&self) -> usize {
        self.tasks.len()
    }

    pub(super) async fn next(&mut self) -> Result<Completion> {
        self.tasks
            .join_next()
            .await
            .expect("pending provider job")
            .map_err(|_| Error::Protocol("provider callback panicked"))
    }

    pub(super) fn busy(&self) -> bool {
        self.dispositions.iter().any(|record| !record.is_finished())
    }

    pub(super) fn cancel(&self) {
        for record in &self.dispositions {
            record.cancel();
        }
    }

    pub(super) async fn drain(&mut self, access: &mut JoinSet<(Submit, Result<()>)>) {
        self.cancel();
        self.tasks.abort_all();
        access.abort_all();
        while self.tasks.join_next().await.is_some() {}
        while access.join_next().await.is_some() {}
        // Joining the Tokio observers alone does not retire provider captures.
        for record in self.dispositions.drain(..) {
            record.wait().await;
        }
    }
}
