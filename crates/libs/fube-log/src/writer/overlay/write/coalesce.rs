// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! OverlayStream::CoalesceRecords. Only the dedicated worker owns the batch.

use super::super::memory::{Allocation, WriteBufferPool, EXTENT};
use super::{
    super::pressure::Permit, mpsc, Arc, Block, Duration, ErrorKind, Jobs, Notice, OnceLock, Result,
    RvdWriter, SharedLog, UserRecord, Uuid, WriteMode, BLOCK, LOGICAL_STREAM,
};
use crate::{
    directory::checkpoint_size,
    logical::{INLINE, PREFIX},
};
use std::time::Instant;

const INLINE_DATA: usize = INLINE - PREFIX;
const MAX_PRESSURE_PADDING: usize = 32;
// Limit the number of retained completion channels even for one-byte writes.
const MAX_WRITES: usize = 1024;

impl Block {
    fn copy_data(&self, buffer: &mut Vec<u8>, start: usize, end: usize) {
        let inline = &self.metadata[PREFIX..];
        if start < inline.len() {
            buffer.extend_from_slice(&inline[start..end.min(inline.len())]);
        }
        if end > inline.len() {
            buffer.extend_from_slice(
                &self.io[start.saturating_sub(inline.len())..end - inline.len()],
            );
        }
    }
}

pub(super) struct Write {
    pub block: Arc<Block>,
    pub new_head: Option<u64>,
    pub wait_both: bool,
    pub force_flush: bool,
    pub staged: Option<mpsc::Receiver<bool>>,
    pub dedicated_done: Option<mpsc::Sender<()>>,
    pub complete: mpsc::Sender<Notice>,
    pub allocation: Option<Allocation>,
    pub _permit: Option<Permit>,
}

pub(super) struct Dedicated {
    pub writer: RvdWriter,
    id: Uuid,
    log: SharedLog,
    failure: Arc<OnceLock<ErrorKind>>,
    pool: Arc<WriteBufferPool>,
    limit: usize,
    pending: Vec<Write>,
    size: usize,
    // The first pending write may already have a prefix on disk. Keep the
    // original block for live reads and its permit until the suffix syncs.
    consumed: usize,
    capacity: usize,
    next_check: Instant,
    pub(super) deadline: Instant,
}

impl Dedicated {
    pub(super) fn new(
        writer: RvdWriter,
        id: Uuid,
        log: SharedLog,
        failure: Arc<OnceLock<ErrorKind>>,
        pool: Arc<WriteBufferPool>,
    ) -> Self {
        let geometry = writer.geometry();
        // Native MaxCoreLoggerRecordSize reserves a quarter for the stream
        // checkpoint, plus fixed metadata and the physical directory.
        let directory = (checkpoint_size(geometry.max_streams) as usize).next_multiple_of(BLOCK);
        let io = 3 * (geometry.max_record_size as usize / 4) / BLOCK * BLOCK - BLOCK - directory;
        Self {
            writer,
            id,
            log,
            failure,
            pool,
            limit: io + INLINE_DATA,
            pending: Vec::new(),
            size: 0,
            consumed: 0,
            capacity: INLINE_DATA,
            next_check: Instant::now(),
            deadline: Instant::now(),
        }
    }

    pub(super) fn run(&mut self, jobs: Jobs<Self>) {
        loop {
            let next = if self.pending.is_empty() {
                jobs.recv().ok()
            } else {
                let now = Instant::now();
                if now >= self.deadline {
                    self.flush();
                    continue;
                }
                if now >= self.next_check {
                    self.next_check = now + self.interval();
                    if self.pool.under_pressure()
                        || self.log.lock().is_ok_and(|shared| shared.has_waiters())
                    {
                        self.flush();
                        continue;
                    }
                }
                match jobs.recv_timeout(self.next_check.min(self.deadline) - now) {
                    Ok(job) => Some(job),
                    Err(mpsc::RecvTimeoutError::Disconnected) => None,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                }
            };
            let Some(Some(job)) = next else {
                self.flush();
                return;
            };
            job(self);
        }
    }

    fn interval(&self) -> Duration {
        Duration::from_secs(self.pool.limits.periodic_timer_interval_in_sec.into())
    }

    pub(super) fn push(&mut self, mut write: Write) {
        let direct = write.wait_both || write.staged.is_none();
        let force = direct || write.force_flush;
        let block = &write.block;
        if direct {
            self.flush();
        }
        if let Some(&kind) = self.failure.get() {
            let _ = write.complete.send(Notice::Done(Err(kind.into())));
            return;
        }
        if let Some(last) = self.pending.last() {
            let previous = &last.block;
            if previous.header.asn + previous.size as u64 != block.header.asn
                || previous.header.version.checked_add(1) != Some(block.header.version)
            {
                self.pending.push(write);
                self.fail(ErrorKind::InvalidData);
                return;
            }
        }
        // Direct writes and writes fitting already allocated space return
        // their speculative extent immediately, not at dedicated sync.
        if (force && self.pending.is_empty()) || self.size + block.size <= self.capacity {
            write.allocation.take();
        }
        let mut incoming = block.size;
        if self.size + incoming > self.limit {
            let prefix = self.limit - self.size;
            self.flush_with_prefix(Some((block, prefix)));
            if let Some(&kind) = self.failure.get() {
                let _ = write.complete.send(Notice::Done(Err(kind.into())));
                return;
            }
            self.consumed = prefix;
            incoming -= prefix;
        }
        self.size += incoming;
        if self.size > self.capacity {
            self.capacity = (self.capacity + incoming.next_multiple_of(EXTENT)).min(self.limit);
        }
        self.pending.push(write);
        let now = Instant::now();
        let limits = self.pool.limits;
        let idle = limits
            .periodic_flush_time_in_sec
            .next_multiple_of(limits.periodic_timer_interval_in_sec);
        self.deadline = now + Duration::from_secs(idle.into());
        self.next_check = now + self.interval();
        if force
            || self.size == self.capacity
            || self.pending.len() == MAX_WRITES
            || (self.capacity - self.size < MAX_PRESSURE_PADDING && self.pool.under_pressure())
            || self
                .log
                .inner
                .try_lock()
                .is_ok_and(|shared| shared.has_waiters())
        {
            self.flush();
        }
    }

    pub(super) fn persist(&mut self, prefix: Option<(&Block, usize)>) -> Result<()> {
        let first = &self.pending[0];
        if self.pending.len() == 1 && self.consumed == 0 && prefix.is_none() {
            return first.block.append(
                &mut self.writer,
                self.id,
                WriteMode::Logical {
                    new_head: first.new_head,
                },
            );
        }
        let mut header = first.block.header;
        header.asn += self.consumed as u64;
        header.marker = None;
        let mut new_head = None;
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(PREFIX + self.size + prefix.map_or(0, |(_, n)| n) + BLOCK)
            .map_err(|_| ErrorKind::OutOfMemory)?;
        buffer.resize(PREFIX, 0);
        let mut skip = self.consumed;
        for write in &self.pending {
            let block = &write.block;
            if let Some(marker) = block.header.marker.and_then(|m| m.checked_sub(skip as u32)) {
                header.marker = Some((buffer.len() - PREFIX) as u32 + marker);
            }
            header.version = block.header.version;
            header.head = block.header.head;
            new_head = write.new_head.or(new_head);
            block.copy_data(&mut buffer, skip, block.size);
            skip = 0;
        }
        // Only fully consumed writes contribute to HighestOperationId,
        // HeadTruncationPoint and RecordMarkerOffsetPlusOne.
        if let Some((block, count)) = prefix {
            block.copy_data(&mut buffer, 0, count);
        }
        let (metadata, io) = header.seal(self.id, &mut buffer);
        self.writer.append_record(
            (self.id, LOGICAL_STREAM),
            header.asn,
            header.version,
            metadata,
            io,
            WriteMode::Logical { new_head },
        )?;
        Ok(())
    }

    fn fail(&mut self, kind: ErrorKind) {
        let _ = self.failure.set(kind);
        self.size = 0;
        for write in self.pending.drain(..) {
            let _ = write.complete.send(Notice::Done(Err(kind.into())));
        }
    }

    pub(super) fn flush(&mut self) {
        self.flush_with_prefix(None);
    }

    fn flush_with_prefix(&mut self, prefix: Option<(&Block, usize)>) {
        if self.pending.is_empty() {
            return;
        }
        if let Err(error) = self.persist(prefix) {
            self.fail(error.kind());
            return;
        }
        self.size = 0;
        self.consumed = 0;
        self.capacity = INLINE_DATA;
        // Release full-log retries before waiting for staging. A newer
        // staged version keeps the entire shared prefix.
        for write in &mut self.pending {
            write.dedicated_done.take();
            if !write.wait_both {
                let _ = write.complete.send(Notice::Done(Ok(())));
            }
        }
        let mut staged = None;
        for write in &mut self.pending {
            if write
                .staged
                .take()
                .is_some_and(|rx| rx.recv().unwrap_or(false))
            {
                staged = Some(write.block.header.version);
            }
            if write.wait_both {
                let _ = write.complete.send(Notice::Done(Ok(())));
            }
        }
        if let Some(version) = staged {
            if let Ok(mut shared) = self.log.lock() {
                let _ = shared.retire_completed(self.id, version);
            }
        }
        self.pending.clear();
    }

    pub(super) fn read(&self, asn: u64) -> Result<(UserRecord, Option<u64>)> {
        if let Some(&kind) = self.failure.get() {
            return Err(kind.into());
        }
        let index = self
            .pending
            .partition_point(|write| write.block.header.asn <= asn);
        let next = self.pending.get(index).map(|write| write.block.header.asn);
        if index == 0 {
            let (record, following) = self.writer.logical_block(self.id, asn)?;
            return Ok((record, following.into_iter().chain(next).min()));
        }
        let block = &self.pending[index - 1].block;
        Ok((
            UserRecord {
                asn: block.header.asn,
                version: block.header.version,
                lsn: 0,
                metadata: block.metadata.clone(),
                io_buffer: block.io.clone(),
            },
            next,
        ))
    }
}
