// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! PhysicalLogWriter.cpp:349-496,558-823. One active flush, with the records
//! submitted during I/O collected for the next marked write.

use super::{LogHead, PhysicalLogWriter, PhysicalRecord, RecordData, State, DEFAULT_READ_AHEAD};
use crate::{storage::ReadWindow, ApiFuture, Epoch, Error, Result};
use fube_log::{LogicalLogWriter, RvdWriter};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

const QUEUE_DEPTH: usize = 8;

enum Open {
    Create,
    Copy(Epoch, i64),
    Resume,
    TruncateTail(i64),
}

struct Request {
    bytes: Vec<u8>,
    truncate_head: Option<u64>,
    receipt: oneshot::Sender<Result<u64>>,
}

struct Read {
    position: u64,
    end: u64,
    reply: oneshot::Sender<Result<ReadWindow>>,
}

#[derive(Clone)]
pub(crate) struct LogReader(mpsc::Sender<Read>);

impl LogReader {
    pub(crate) fn is_closed(&self) -> bool {
        self.0.is_closed()
    }

    pub(crate) async fn read(&self, position: u64, end: u64) -> Result<ReadWindow> {
        let (reply, result) = oneshot::channel();
        self.0
            .send(Read {
                position,
                end,
                reply,
            })
            .await
            .map_err(|_| Error::Closed)?;
        result.await.map_err(|_| Error::Closed)?
    }
}

/// Ordered local submission to a single KTL logical stream. The caller
/// assigns positions by submitting records; one worker owns all disk I/O.
/// Drop drains accepted writes in the background. Use [`Self::close`] to
/// observe the final result and regain exclusive ownership of the container.
pub struct AsyncPhysicalLogWriter {
    pub(crate) id: Uuid,
    pub(crate) read_ahead: usize,
    state: State,
    sender: mpsc::Sender<Request>,
    reader: LogReader,
    finished: oneshot::Receiver<Result<RvdWriter>>,
}

impl AsyncPhysicalLogWriter {
    pub(crate) const MAX_BATCH: usize = QUEUE_DEPTH;

    /// Bootstrap and mark a new V2 stream on the writer thread.
    pub async fn create(container: RvdWriter, id: Uuid) -> Result<Self> {
        Self::start(container, id, Open::Create, DEFAULT_READ_AHEAD).await
    }

    /// Validate the existing marked history and continue at its byte tail.
    pub async fn resume(container: RvdWriter, id: Uuid) -> Result<Self> {
        Self::resume_with_read_ahead(container, id, DEFAULT_READ_AHEAD).await
    }

    pub(crate) async fn resume_with_read_ahead(
        container: RvdWriter,
        id: Uuid,
        read_ahead: usize,
    ) -> Result<Self> {
        Self::start(container, id, Open::Resume, read_ahead).await
    }

    /// Run [`PhysicalLogWriter::truncate_tail`] on the writer thread before
    /// accepting new records. Use [`Self::close`] to drain a previous writer
    /// and transfer its locked container without reopening the file.
    pub async fn truncate_tail(container: RvdWriter, id: Uuid, target_lsn: i64) -> Result<Self> {
        Self::start(
            container,
            id,
            Open::TruncateTail(target_lsn),
            DEFAULT_READ_AHEAD,
        )
        .await
    }

    pub(crate) async fn create_copy(
        container: RvdWriter,
        epoch: Epoch,
        lsn: i64,
        read_ahead: usize,
    ) -> Result<Self> {
        let id = container
            .catalog()
            .map_or_else(Uuid::new_v4, |_| container.master().id);
        Self::start(container, id, Open::Copy(epoch, lsn), read_ahead).await
    }

    async fn start(
        mut container: RvdWriter,
        id: Uuid,
        mode: Open,
        read_ahead: usize,
    ) -> Result<Self> {
        let (sender, receiver) = mpsc::channel(QUEUE_DEPTH);
        let (reads, requests) = mpsc::channel(QUEUE_DEPTH);
        let (ready, opened) = oneshot::channel();
        let (done, finished) = oneshot::channel();
        std::thread::Builder::new()
            .name("v2-log-writer".into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread().build() {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        drop(container);
                        let _ = ready.send(Err(Error::from(error)));
                        return;
                    }
                };
                let open = match mode {
                    Open::Create => PhysicalLogWriter::create(&mut container, id),
                    Open::Copy(epoch, lsn) => {
                        PhysicalLogWriter::create_copy(&mut container, id, epoch, lsn)
                    }
                    Open::Resume => {
                        PhysicalLogWriter::resume_with_read_ahead(&mut container, id, read_ahead)
                    }
                    Open::TruncateTail(lsn) => {
                        PhysicalLogWriter::truncate_tail(&mut container, id, lsn)
                    }
                };
                let writer = match open {
                    Ok(writer) => writer,
                    Err(error) => {
                        drop(container);
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                let state = writer.state;
                drop(writer.stream);
                let result = container.run_logical_stream(id, |stream| {
                    if ready.send(Ok(state)).is_err() {
                        return Err(Error::Closed);
                    }
                    runtime.block_on(run(stream, receiver, requests, read_ahead))
                });
                let _ = done.send(result);
            })?;
        let state = opened.await.map_err(|_| Error::Closed.uncertain())??;
        Ok(Self {
            id,
            read_ahead,
            state,
            sender,
            reader: LogReader(reads),
            finished,
        })
    }

    /// Index named by subsequent checkpoints, including admitted head changes.
    pub fn head(&self) -> LogHead {
        self.state.head.expect("bootstrapped V2 log")
    }

    pub(crate) fn tail_position(&self) -> u64 {
        self.state.layout.position
    }

    pub(crate) fn reader(&self) -> LogReader {
        self.reader.clone()
    }

    pub(crate) fn completed_anchor(&self) -> Option<u64> {
        self.state.completed
    }

    pub(crate) fn pending_begin(&self, id: i64) -> Option<u64> {
        self.state.pending.get(&id).map(|&(begin, _)| begin)
    }

    pub(crate) fn indices(&self) -> &std::collections::BTreeMap<u64, LogHead> {
        &self.state.indices
    }

    /// Admit one record without waiting for disk. A full queue rejects the
    /// record before advancing any sequence number. The independent receipt
    /// yields the marked exclusive byte position covering this record, which
    /// can include later submissions. Dropping it does not cancel the write.
    pub fn submit(
        &mut self,
        data: RecordData,
    ) -> Result<(PhysicalRecord, ApiFuture<'static, u64>)> {
        self.submit_ordered(data, None, None)
    }

    pub(crate) fn submit_ordered(
        &mut self,
        data: RecordData,
        assigned: Option<i64>,
        truncate_head: Option<u64>,
    ) -> Result<(PhysicalRecord, ApiFuture<'static, u64>)> {
        let slot = self.sender.try_reserve().map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => Error::ResourceLimit("V2 flush queue full"),
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })?;
        let (record, bytes) = self.state.encode(data)?;
        if assigned.is_some_and(|lsn| lsn != record.lsn) {
            return Err(Error::InvalidInput(
                "V2 writer and replication tails differ",
            ));
        }
        if truncate_head.is_some_and(|p| p != self.head().position) {
            return Err(Error::InvalidInput("unselected V2 head"));
        }
        let (receipt, result) = oneshot::channel();
        slot.send(Request {
            bytes,
            truncate_head,
            receipt,
        });
        self.state.advance(&record);
        Ok((
            record,
            Box::pin(async move { result.await.map_err(|_| Error::Closed.uncertain())? }),
        ))
    }

    /// Drain all accepted records. On I/O failure return the first uncertain
    /// error, never the partially written container.
    pub async fn close(self) -> Result<RvdWriter> {
        drop(self.sender);
        self.finished.await.map_err(|_| Error::Closed.uncertain())?
    }
}

async fn run(
    stream: &mut LogicalLogWriter<'_>,
    mut receiver: mpsc::Receiver<Request>,
    mut reads: mpsc::Receiver<Read>,
    read_ahead: usize,
) -> Result<()> {
    let mut batch = Vec::with_capacity(QUEUE_DEPTH);
    loop {
        // Separate bounded admission keeps copy reads out of the writer's
        // eight submission slots. Readers cannot prolong writer shutdown.
        let first = tokio::select! {
            request = receiver.recv() => match request {
                Some(request) => request,
                None => break,
            },
            Some(read) = reads.recv() => {
                if !read.reply.is_closed() {
                    let _ = read.reply.send(ReadWindow::load(stream, read.position, read.end, read_ahead));
                }
                continue;
            }
        };
        batch.push(first);
        while batch.len() < QUEUE_DEPTH {
            let Ok(next) = receiver.try_recv() else { break };
            batch.push(next);
        }
        let result = batch
            .iter()
            .try_for_each(|r| {
                if let Some(position) = r.truncate_head {
                    stream.truncate_head(position)?;
                }
                stream.append(&r.bytes)
            })
            .and_then(|()| stream.flush_with_marker())
            .map(|()| stream.marked_position())
            .map_err(|error| Error::from(error).uncertain());
        if result.is_err() {
            receiver.close();
        }
        for request in batch.drain(..) {
            let _ = request.receipt.send(result.clone());
        }
        if let Err(error) = result {
            while let Some(request) = receiver.recv().await {
                let _ = request.receipt.send(Err(error.clone()));
            }
            return Err(error);
        }
    }
    stream
        .drain()
        .map_err(|error| Error::from(error).uncertain())
}

#[cfg(test)]
mod tests {
    use super::*;
    use fube_log::Geometry;

    #[tokio::test]
    async fn queued_records_share_a_marker_and_rejection_preserves_the_tail() {
        let id = Uuid::new_v4();
        let path = std::env::temp_dir().join(format!("v2-group-{id}.log"));
        let mut container =
            RvdWriter::create_sparse(&path, id, "V2", 256 << 20, Geometry::default()).unwrap();
        std::fs::remove_file(path).unwrap();
        let stream_id = Uuid::new_v4();
        let mut opened = PhysicalLogWriter::create(&mut container, stream_id).unwrap();
        let (sender, receiver) = mpsc::channel(2);
        let (reads, requests) = mpsc::channel(1);
        let (_, finished) = oneshot::channel();
        let mut writer = AsyncPhysicalLogWriter {
            id: stream_id,
            read_ahead: 0,
            state: opened.state,
            sender,
            reader: LogReader(reads),
            finished,
        };

        // Fill the queue before starting the disk worker so grouping does not
        // depend on the relative scheduling of two threads.
        let (_, first) = writer.submit(RecordData::Barrier(1)).unwrap();
        let (tail, last) = writer.submit(RecordData::Barrier(2)).unwrap();
        assert!(matches!(
            writer.submit(RecordData::Barrier(3)),
            Err(Error::ResourceLimit(_))
        ));
        drop(writer);
        run(&mut opened.stream, receiver, requests, 0)
            .await
            .unwrap();
        assert_eq!(first.await.unwrap(), tail.next_position);
        assert_eq!(last.await.unwrap(), tail.next_position);
        let stream = container.recovered_logical_stream(stream_id).unwrap();
        assert_eq!(stream.highest_operation_id(), 3);
        assert_eq!(stream.write_position(), tail.next_position);
    }
}
