// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! CopyContextReceiver.cpp: primary-side, ordered provider enumeration.
//! The contiguous receipt (including the null marker) is ACKed independently
//! of provider consumption. Unread data still owns its context budget.

use super::{defer_reply, Budget, Charge};
use crate::{Cancellation, Error, IOperationDataStream, OperationData, Result, Settings};
use fube_core::ApiFuture;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

#[derive(Default)]
struct Queue {
    pending: BTreeMap<i64, (OperationData, Charge)>,
    received: i64,
    delivered: i64,
    end: Option<i64>,
}

#[derive(Default)]
struct Stream {
    queue: Mutex<Queue>,
    ready: Notify,
    closed: Cancellation,
}

#[derive(Default)]
pub(super) struct CopyContextReceiver {
    stream: Arc<Stream>,
}

impl CopyContextReceiver {
    pub(super) fn stream(&self) -> Arc<dyn IOperationDataStream> {
        self.stream.clone()
    }

    pub(super) fn receive(
        &self,
        settings: &Settings,
        budget: &Budget,
        sequence: i64,
        data: Vec<Vec<u8>>,
        last: bool,
    ) -> Result<i64> {
        let mut queue = self.stream.queue.lock().unwrap();
        if !(1..i64::MAX).contains(&sequence) {
            return Err(Error::Protocol("invalid copy context sequence"));
        }
        if last {
            if !data.is_empty()
                || queue.end.is_some_and(|end| end != sequence)
                || queue.delivered >= sequence
                || queue.pending.range(sequence..).next().is_some()
            {
                return Err(Error::Protocol("conflicting copy context EOS"));
            }
            queue.end = Some(sequence);
        } else {
            if queue.end.is_some_and(|end| sequence >= end) {
                return Err(Error::Protocol("copy context after EOS"));
            }
            if sequence <= queue.delivered {
                return Ok(queue.received);
            }
            let data = OperationData::with_settings(data, settings)?;
            if let Some((old, _)) = queue.pending.get(&sequence) {
                if old != &data {
                    return Err(Error::Protocol("conflicting copy context retry"));
                }
            } else {
                let gap = sequence > queue.received + 1;
                if sequence - queue.received > settings.queue_operations as i64 {
                    return Ok(queue.received);
                }
                let charge = match budget.acquire_data(data.retained_bytes(), settings, gap) {
                    Ok(charge) => charge,
                    Err(Error::ResourceLimit(_)) => return Ok(queue.received),
                    Err(error) => return Err(error),
                };
                queue.pending.insert(sequence, (data, charge));
            }
        }
        while queue.pending.contains_key(&(queue.received + 1)) {
            queue.received += 1;
        }
        if queue.end == Some(queue.received + 1) {
            queue.received += 1;
        }
        let received = queue.received;
        drop(queue);
        let stream = self.stream.clone();
        defer_reply(Box::new(move || stream.ready.notify_waiters()));
        Ok(received)
    }
}

impl Drop for CopyContextReceiver {
    fn drop(&mut self) {
        self.stream.queue.lock().unwrap().pending.clear();
        let stream = self.stream.clone();
        defer_reply(Box::new(move || stream.closed.cancel()));
    }
}

impl IOperationDataStream for Stream {
    fn get_next(&self, cancel: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            loop {
                let ready = self.ready.notified();
                {
                    let mut queue = self.queue.lock().unwrap();
                    if cancel.is_cancelled() || self.closed.is_cancelled() {
                        return Err(Error::Closed);
                    }

                    let next = queue.delivered + 1;
                    if queue.end == Some(next) {
                        return Ok(None);
                    }
                    if let Some((data, _charge)) = queue.pending.remove(&next) {
                        queue.delivered = next;
                        return Ok(Some(data));
                    }
                }
                tokio::select! {
                    _ = ready => {},
                    _ = cancel.cancelled() => return Err(Error::Closed),
                    _ = self.closed.cancelled() => return Err(Error::Closed),
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn receipt_tracks_gaps_duplicates_and_eos_before_enumeration() {
        let settings = Settings {
            queue_operations: 2,
            ..Settings::default()
        };
        let budget = Budget::new(&settings);
        let receiver = CopyContextReceiver::default();
        let stream = receiver.stream();
        let receive = |n, data, end| receiver.receive(&settings, &budget, n, data, end);
        assert_eq!(receive(2, vec![vec![2]], false).unwrap(), 0);
        assert_eq!(receive(2, vec![vec![2]], false).unwrap(), 0);
        assert!(receive(2, vec![vec![3]], false).is_err());
        assert_eq!(receive(3, vec![], true).unwrap(), 0);
        assert_eq!(receive(1, vec![], false).unwrap(), 3);
        assert_eq!(receive(3, vec![], true).unwrap(), 3);
        assert!(receive(3, vec![], false).is_err());
        assert_eq!(budget.operations.available_permits(), 0);
        for data in [vec![], vec![vec![2]]] {
            assert_eq!(
                stream.get_next(Cancellation::default()).await.unwrap(),
                Some(OperationData::new(data).unwrap())
            );
        }
        assert_eq!(receive(1, vec![], false).unwrap(), 3);
        assert!(stream
            .get_next(Cancellation::default())
            .await
            .unwrap()
            .is_none());
        assert_eq!(budget.operations.available_permits(), 2);
    }

    #[tokio::test]
    async fn backpressure_does_not_ack_missing_data_and_close_wakes_the_reader() {
        let settings = Settings {
            queue_operations: 1,
            ..Settings::default()
        };
        let budget = Budget::new(&settings);
        let receiver = CopyContextReceiver::default();
        let stream = receiver.stream();
        for n in [1, 2] {
            assert_eq!(
                receiver
                    .receive(&settings, &budget, n, vec![], false)
                    .unwrap(),
                1
            );
        }
        assert!(stream
            .get_next(Cancellation::default())
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            receiver
                .receive(&settings, &budget, 2, vec![], false)
                .unwrap(),
            2
        );
        assert!(stream
            .get_next(Cancellation::default())
            .await
            .unwrap()
            .is_some());
        let mut waiting = stream.get_next(Cancellation::default());
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(
                waiting.as_mut().poll(cx).is_pending()
            ))
            .await
        );
        drop(receiver);
        assert!(waiting.await.is_err());
    }
}
