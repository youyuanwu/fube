// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! OverlayStream::ShouldSendToSharedStream and ProcessWriteCompletion.

use super::{Arc, Result, RvdWriter, SharedLog, Uuid, WriteMode, LOGICAL_STREAM};
use crate::{ErrorKind, UserRecord, BLOCK};
use std::{
    sync::{mpsc, OnceLock},
    thread,
    time::Duration,
};

#[cfg(test)]
mod tests;

type Job<T> = Box<dyn FnOnce(&mut T) + Send>;

struct Worker<T> {
    queue: mpsc::SyncSender<Option<Job<T>>>,
    thread: Option<thread::JoinHandle<T>>,
}

impl<T: Send + 'static> Worker<T> {
    fn start(name: &str, mut state: T) -> Result<Self> {
        let (queue, jobs) = mpsc::sync_channel::<Option<Job<T>>>(2);
        let thread = thread::Builder::new().name(name.into()).spawn(move || {
            while let Ok(Some(job)) = jobs.recv() {
                job(&mut state);
            }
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
    asn: u64,
    version: u64,
    metadata: Vec<u8>,
    io: Vec<u8>,
}

impl Block {
    fn append(&self, writer: &mut RvdWriter, id: Uuid, mode: WriteMode) -> Result<()> {
        writer
            .append_record(
                (id, LOGICAL_STREAM),
                self.asn,
                self.version,
                &self.metadata,
                &self.io,
                mode,
            )
            .map(|_| ())
    }
}

struct Staging {
    log: SharedLog,
    disabled: bool,
}

impl Staging {
    fn stage(&mut self, id: Uuid, block: &Block, dedicated: mpsc::Receiver<()>) -> Result<bool> {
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
                    .is_some_and(|trim| block.asn <= trim.through_asn)
            {
                return Ok(false);
            }
            // Shared reclamation follows dedicated completion, not the logical head.
            match block.append(&mut shared.writer, id, WriteMode::Shared) {
                Ok(()) => return Ok(true),
                Err(error) if error.kind() == ErrorKind::StorageFull => {
                    drop(shared);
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
    dedicated: Worker<RvdWriter>,
    failure: Arc<OnceLock<ErrorKind>>,
    pub(crate) throttle: Option<u64>,
    first: bool,
    pub(crate) dedicated_only: bool,
}

impl OverlayWriter {
    pub(crate) fn start(log: &SharedLog, id: Uuid, dedicated: RvdWriter) -> Result<Self> {
        let mut container = log.lock()?;
        let handle = || SharedLog {
            inner: log.inner.clone(),
        };
        let shared = Worker::start(
            "ktl-shared",
            Staging {
                log: handle(),
                disabled: false,
            },
        )?;
        let dedicated = Worker::start("ktl-dedicated", dedicated)?;
        if !container.active.insert(id) {
            return Err(ErrorKind::WouldBlock.into());
        }
        Ok(Self {
            id,
            log: handle(),
            shared,
            dedicated,
            failure: Arc::default(),
            throttle: None,
            first: true,
            dedicated_only: false,
        })
    }

    pub(crate) fn check_failure(&self) -> Result<()> {
        self.failure.get().map_or(Ok(()), |&kind| Err(kind.into()))
    }

    pub(crate) fn write(
        &mut self,
        asn: u64,
        version: u64,
        metadata: &[u8],
        io: &[u8],
        new_head: Option<u64>,
        size: usize,
    ) -> Result<()> {
        self.check_failure()?;
        let permit = if self.dedicated_only {
            None
        } else {
            let permit = self.log.admit(self.id, size, self.throttle)?;
            self.check_failure()?;
            Some(permit)
        };
        let block = Arc::new(Block {
            asn,
            version,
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
                let written = worker.stage(id, &block, completed).unwrap_or(false);
                if written && !wait_both {
                    let _ = complete.send(Ok(()));
                }
                let _ = done.send(written);
            })?;
            (Some(result), Some(dedicated_done))
        };
        let failure = self.failure.clone();
        let log = self.log.inner.clone();
        self.dedicated.submit(move |writer| {
            let _permit = permit;
            let result = match failure.get() {
                Some(&kind) => Err(kind.into()),
                None => block.append(writer, id, WriteMode::Logical { new_head }),
            };
            drop(dedicated_done);
            if let Err(error) = result {
                let _ = failure.set(error.kind());
                let _ = complete.send(Err(error));
                return;
            }
            if !wait_both {
                let _ = complete.send(Ok(()));
            }
            let written = staged.is_some_and(|rx| rx.recv().unwrap_or(false));
            if wait_both {
                let _ = complete.send(Ok(()));
            }
            // Both queues are ordered. If staging has run ahead, leave the
            // whole batch for the dedicated completion of its newest write.
            if !written {
                return;
            }
            let Ok(mut shared) = log.lock() else { return };
            // Shared cleanup cannot revoke dedicated durability. On an
            // uncertain I/O outcome persist/reclaim fences the shared writer.
            let _ = shared.retire_completed(id, version);
        })?;
        self.first = false;
        receipt.recv().map_err(|_| ErrorKind::BrokenPipe)?
    }

    pub(crate) fn drain(&self) -> Result<()> {
        self.dedicated.call(|_| Ok(()))?;
        self.check_failure()
    }

    pub(crate) fn finish(mut self) -> Result<RvdWriter> {
        self.drain()?;
        self.dedicated
            .stop()
            .ok_or_else(|| ErrorKind::BrokenPipe.into())
    }

    pub(crate) fn logical_block(&self, asn: u64) -> Result<(UserRecord, Option<u64>)> {
        let id = self.id;
        let failure = self.failure.clone();
        self.dedicated.call(move |writer| {
            if let Some(&kind) = failure.get() {
                return Err(kind.into());
            }
            writer.logical_block(id, asn)
        })
    }
}

impl Drop for OverlayWriter {
    fn drop(&mut self) {
        self.shared.stop();
        self.dedicated.stop();
        if let Ok(mut shared) = self.log.lock() {
            shared.active.remove(&self.id);
        }
    }
}
