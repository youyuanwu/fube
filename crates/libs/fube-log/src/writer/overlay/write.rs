// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! OverlayStream::ShouldSendToSharedStream and ProcessWriteCompletion.

use super::{
    memory::StreamBudget, Arc, Result, RvdWriter, SharedLog, Uuid, WriteMode, LOGICAL_STREAM,
};
use crate::{logical::BlockHeader, ErrorKind, UserRecord, BLOCK};
use std::{
    sync::{mpsc, OnceLock},
    thread,
    time::Duration,
};

mod coalesce;
use coalesce::{Dedicated, Write};

#[cfg(test)]
mod tests;

type Job<T> = Box<dyn FnOnce(&mut T) + Send>;
type Jobs<T> = mpsc::Receiver<Option<Job<T>>>;

struct Worker<T> {
    queue: mpsc::SyncSender<Option<Job<T>>>,
    thread: Option<thread::JoinHandle<T>>,
}

impl<T: Send + 'static> Worker<T> {
    fn start(name: &str, mut state: T, run: fn(&mut T, Jobs<T>)) -> Result<Self> {
        let (queue, jobs) = mpsc::sync_channel::<Option<Job<T>>>(2);
        let thread = thread::Builder::new().name(name.into()).spawn(move || {
            run(&mut state, jobs);
            state
        })?;
        Ok(Self {
            queue,
            thread: Some(thread),
        })
    }

    fn stop(&mut self) -> Option<T> {
        let _ = self.queue.send(None);
        self.thread.take()?.join().ok()
    }

    fn submit(&self, job: impl FnOnce(&mut T) + Send + 'static) -> Result<()> {
        self.queue
            .send(Some(Box::new(job)))
            .map_err(|_| ErrorKind::BrokenPipe.into())
    }

    fn call<R: Send + 'static>(
        &self,
        job: impl FnOnce(&mut T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        let (send, receive) = mpsc::channel();
        self.submit(move |state| {
            let _ = send.send(job(state));
        })?;
        receive.recv().map_err(|_| ErrorKind::BrokenPipe)?
    }
}

struct Block {
    header: BlockHeader,
    size: usize,
    metadata: Vec<u8>,
    io: Vec<u8>,
}

impl Block {
    fn append(&self, writer: &mut RvdWriter, id: Uuid, mode: WriteMode) -> Result<()> {
        writer
            .append_record(
                (id, LOGICAL_STREAM),
                self.header.asn,
                self.header.version,
                &self.metadata,
                &self.io,
                mode,
            )
            .map(|_| ())
    }
}

enum Notice {
    Flush,
    Done(Result<()>),
}

pub(super) struct Flusher(mpsc::SyncSender<Option<Job<Dedicated>>>);

impl Flusher {
    pub(super) fn request(&self) {
        // Admission holds the container lock. A full queue already has work
        // that will observe the waiting writers; never block the worker here.
        let _ = self.0.try_send(Some(Box::new(Dedicated::flush)));
    }
}

struct Staging {
    log: SharedLog,
    disabled: bool,
}

impl Staging {
    fn stage(
        &mut self,
        id: Uuid,
        block: &Block,
        dedicated: mpsc::Receiver<()>,
        complete: &mpsc::Sender<Notice>,
    ) -> Result<bool> {
        if self.disabled {
            return Ok(false);
        }
        loop {
            let mut shared = self.log.lock()?;
            let stream = shared
                .writer
                .streams
                .iter()
                .find(|s| s.id == id)
                .ok_or(ErrorKind::NotFound)?;
            if block.io.len() + BLOCK > shared.writer.geometry().max_record_size as usize
                || stream
                    .trim
                    .is_some_and(|trim| block.header.asn <= trim.through_asn)
            {
                return Ok(false);
            }
            // Shared reclamation follows dedicated completion, not the logical head.
            match block.append(&mut shared.writer, id, WriteMode::Shared) {
                Ok(()) => return Ok(true),
                Err(error) if error.kind() == ErrorKind::StorageFull => {
                    drop(shared);
                    let _ = complete.send(Notice::Flush);
                    // SharedLogFullTimerWaitCompletion: retry only while the
                    // dedicated write is outstanding. Never sleep under the lock.
                    if !matches!(
                        dedicated.recv_timeout(Duration::from_secs(3)),
                        Err(mpsc::RecvTimeoutError::Timeout)
                    ) {
                        return Ok(false);
                    }
                }
                Err(error) => {
                    self.disabled = error.kind() != ErrorKind::InvalidInput;
                    return Ok(false);
                }
            }
        }
    }
}

pub(crate) struct OverlayWriter {
    id: Uuid,
    log: SharedLog,
    shared: Worker<Staging>,
    dedicated: Worker<Dedicated>,
    budget: StreamBudget,
    failure: Arc<OnceLock<ErrorKind>>,
    pub(crate) throttle: Option<u64>,
    first: bool,
    pub(crate) dedicated_only: bool,
    pub(crate) coalescing: bool,
}

impl OverlayWriter {
    pub(crate) fn start(log: &SharedLog, id: Uuid, dedicated: RvdWriter) -> Result<Self> {
        let mut container = log.lock()?;
        if container.active.contains_key(&id) {
            return Err(ErrorKind::WouldBlock.into());
        }
        let handle = || SharedLog {
            inner: log.inner.clone(),
        };
        let shared = Worker::start(
            "ktl-shared",
            Staging {
                log: handle(),
                disabled: false,
            },
            |state, jobs| {
                while let Ok(Some(job)) = jobs.recv() {
                    job(state);
                }
            },
        )?;
        let failure = Arc::default();
        let budget = container.pool.open();
        let dedicated = Worker::start(
            "ktl-dedicated",
            Dedicated::new(
                dedicated,
                id,
                handle(),
                Arc::clone(&failure),
                budget.pool.clone(),
            ),
            Dedicated::run,
        )?;
        container
            .active
            .insert(id, Flusher(dedicated.queue.clone()));
        Ok(Self {
            id,
            log: handle(),
            shared,
            dedicated,
            budget,
            failure,
            throttle: None,
            first: true,
            dedicated_only: false,
            coalescing: true,
        })
    }

    pub(crate) fn check_failure(&self) -> Result<()> {
        self.failure.get().map_or(Ok(()), |&kind| Err(kind.into()))
    }

    pub(crate) fn write(
        &mut self,
        header: BlockHeader,
        metadata: &[u8],
        io: &[u8],
        new_head: Option<u64>,
        size: usize,
    ) -> Result<()> {
        self.check_failure()?;
        if size == 0 {
            self.drain()?;
        }
        let permit = if self.dedicated_only {
            None
        } else {
            let permit = self.log.admit(self.id, size, self.throttle)?;
            self.check_failure()?;
            Some(permit)
        };
        // Throttle before either path can acknowledge this operation.
        let allocation = self.budget.pool.reserve(size)?;
        self.check_failure()?;
        let block = Arc::new(Block {
            header,
            size,
            metadata: metadata.to_vec(),
            io: io.to_vec(),
        });
        // The first write probes the dedicated stream; tail cuts must settle
        // both indexes before a subsequent write can reuse the same ASN.
        let wait_both = self.first || size == 0;
        let (complete, receipt) = mpsc::channel();
        let id = self.id;
        let (staged, dedicated_done) = if self.dedicated_only {
            (None, None)
        } else {
            let (done, result) = mpsc::channel();
            let (dedicated_done, completed) = mpsc::channel();
            let block = block.clone();
            let complete = complete.clone();
            self.shared.submit(move |worker| {
                let written = worker
                    .stage(id, &block, completed, &complete)
                    .unwrap_or(false);
                if !wait_both {
                    let _ = complete.send(if written {
                        Notice::Done(Ok(()))
                    } else {
                        Notice::Flush
                    });
                }
                let _ = done.send(written);
            })?;
            (Some(result), Some(dedicated_done))
        };
        let write = Write {
            block,
            new_head,
            wait_both,
            force_flush: !self.coalescing,
            staged,
            dedicated_done,
            complete,
            allocation,
            _permit: permit,
        };
        self.dedicated.submit(move |worker| worker.push(write))?;
        self.first = false;
        // A delayed or failed shared path must not make the caller wait for
        // the idle timer. Request one flush, then wait for either durable path.
        match receipt.recv_timeout(Duration::from_secs(3)) {
            Ok(Notice::Done(result)) => return result,
            Err(mpsc::RecvTimeoutError::Disconnected) => return Err(ErrorKind::BrokenPipe.into()),
            _ => self.dedicated.submit(Dedicated::flush)?,
        }
        for notice in receipt {
            if let Notice::Done(result) = notice {
                return result;
            }
        }
        Err(ErrorKind::BrokenPipe.into())
    }

    pub(crate) fn drain(&self) -> Result<()> {
        self.dedicated.call(|worker| {
            worker.flush();
            Ok(())
        })?;
        self.check_failure()
    }

    pub(crate) fn finish(mut self) -> Result<RvdWriter> {
        self.drain()?;
        self.dedicated
            .stop()
            .map(|worker| worker.writer)
            .ok_or_else(|| ErrorKind::BrokenPipe.into())
    }

    pub(crate) fn logical_block(&self, asn: u64) -> Result<(UserRecord, Option<u64>)> {
        self.dedicated.call(move |worker| worker.read(asn))
    }
}

impl Drop for OverlayWriter {
    fn drop(&mut self) {
        self.dedicated.stop();
        self.shared.stop();
        if let Ok(mut shared) = self.log.lock() {
            shared.active.remove(&self.id);
        }
    }
}
