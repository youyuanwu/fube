//! Replies may be staged under producer admission, but are released only
//! after publication and the disposal of their own provider captures.

use std::{
    cell::RefCell,
    future::{poll_fn, Future},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc as std_mpsc, Arc,
    },
    task::{Context, Poll, Waker},
};

use crate::Result;
use fube_core::hosting::{CommandCleanup, DisposalBatch, DisposalTracker};
use tokio::sync::oneshot;

type SendReply = Box<dyn FnOnce(Result<()>) + Send>;
pub(super) type ReadyReply = (SendReply, Result<()>);

struct DeferredReply {
    ready: Pin<Box<dyn Future<Output = Result<()>> + Send>>,
    send: SendReply,
}

thread_local! {
    // Completion routing only, never native invocation/binding authority.
    static REPLIES: RefCell<Option<Vec<DeferredReply>>> = const { RefCell::new(None) };
}

pub(super) fn defer_reply(send: Box<dyn FnOnce() + Send>) {
    defer_disposed_reply(DisposalBatch::default(), Box::new(move |_| send()));
}

fn defer_disposed_reply(disposal: DisposalBatch, send: SendReply) {
    let immediate = REPLIES.with(|replies| {
        if let Some(replies) = replies.borrow_mut().as_mut() {
            replies.push(DeferredReply {
                ready: Box::pin(async move { disposal.wait().await }),
                send,
            });
            None
        } else {
            Some((disposal, send))
        }
    });
    if let Some((disposal, send)) = immediate {
        assert!(
            disposal.is_complete(),
            "owner teardown retained an unobserved disposal receipt"
        );
        send(disposal.result());
    }
}

pub(super) struct ReplyFlush;

impl ReplyFlush {
    pub(super) fn new() -> Self {
        REPLIES.with(|replies| {
            assert!(replies.borrow().is_none());
            *replies.borrow_mut() = Some(Vec::new());
        });
        Self
    }

    fn take(&self) -> Vec<DeferredReply> {
        REPLIES
            .with(|replies| replies.borrow_mut().take())
            .unwrap_or_default()
    }

    pub(super) fn publish(self, pending: &mut PendingReplies) {
        // Deliver accepted identities before the next stop-biased select.
        for mut reply in self.take() {
            match reply
                .ready
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            {
                Poll::Ready(outcome) => (reply.send)(outcome),
                Poll::Pending => pending.0.push(reply),
            }
        }
    }
}

impl Drop for ReplyFlush {
    fn drop(&mut self) {
        // Only a terminal owner panic bypasses publication. Never inline-drop
        // retained provider contexts while unwinding under producer admission.
        let replies = self.take();
        if !replies.is_empty() {
            std::mem::forget(replies);
        }
    }
}

#[derive(Default)]
pub(super) struct PendingReplies(Vec<DeferredReply>);

impl PendingReplies {
    pub(super) async fn ready(&mut self) -> Vec<ReadyReply> {
        poll_fn(|cx| {
            let mut ready = Vec::new();
            let mut index = 0;
            while index < self.0.len() {
                match self.0[index].ready.as_mut().poll(cx) {
                    Poll::Ready(result) => {
                        ready.push((self.0.swap_remove(index).send, result));
                    }
                    Poll::Pending => index += 1,
                }
            }
            if ready.is_empty() {
                Poll::Pending
            } else {
                Poll::Ready(ready)
            }
        })
        .await
    }

    pub(super) async fn drain(&mut self) {
        for reply in self.0.drain(..) {
            (reply.send)(reply.ready.await);
        }
    }
}

pub(super) struct Reply<T> {
    pub(super) sender: ReplySender<T>,
    pub(super) cleanup: Option<Arc<CommandCleanup>>,
    pub(super) disposal: DisposalTracker,
}
pub(super) enum ReplySender<T> {
    Async(oneshot::Sender<Result<T>>),
    Sync(std_mpsc::SyncSender<Result<T>>, Arc<AtomicBool>),
}
impl<T> ReplySender<T> {
    pub(super) fn is_closed(&self) -> bool {
        match self {
            Self::Async(sender) => sender.is_closed(),
            Self::Sync(_, closed) => closed.load(Ordering::Acquire),
        }
    }
    pub(super) fn send(self, value: Result<T>) {
        match self {
            Self::Async(sender) => {
                let _ = sender.send(value);
            }
            Self::Sync(sender, _) => {
                let _ = sender.send(value);
            }
        }
    }
}
impl<T: Send + 'static> Reply<T> {
    pub(super) fn send(self, value: Result<T>) -> std::result::Result<(), Result<T>> {
        if self.sender.is_closed() {
            return Err(value);
        }
        let disposal = self.disposal.current_batch();
        let send = Box::new(move |disposed: Result<()>| {
            self.sender.send(disposed.and(value));
            drop(self.cleanup);
        });
        defer_disposed_reply(disposal, send);
        Ok(())
    }
    pub(super) fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }
}
impl<T> From<oneshot::Sender<Result<T>>> for Reply<T> {
    fn from(sender: oneshot::Sender<Result<T>>) -> Self {
        Self {
            sender: ReplySender::Async(sender),
            cleanup: None,
            disposal: DisposalTracker::default(),
        }
    }
}
