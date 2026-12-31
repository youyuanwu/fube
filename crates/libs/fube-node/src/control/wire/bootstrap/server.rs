//! Deferred typed handlers; the caller keeps domain state and commit policy.
use super::{
    bounded_parts, err, unique, Body, CodecError, DecodeBuf, Decoder, Error, Exchange,
    GenerationHeader, GenerationProposalReply, LfumUpload, Link, Method, NodeUp, NodeUpAck,
    Properties, Propose, Register, Request, Result, Upload, GENERATION_HEADER, LIMIT,
};
use crate::control::wire::{contract::RequestGeneration, one_way, session::ResponseSlot};
use furpc::{header, HeaderId, Reply};
use std::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::sync::oneshot;
use tower_service::Service;

struct ServerDecoder<M> {
    marker: PhantomData<M>,
    budget: usize,
    generation: Option<GenerationHeader>,
}

impl<M: Exchange> ServerDecoder<M> {
    fn admitted(link: &Link, request: &Request<Body>) -> Result<Self> {
        let context = request
            .context()
            .ok_or("bootstrap missing original request context")?;
        if context.source().generation() != link.session.peer.info().generation {
            return Err("foreign Channel source capability".into());
        }
        bounded_parts(request.headers(), request.body()).map_err(err)?;
        let headers = request.headers();
        let props = Properties::from_headers(headers).map_err(err)?;
        let method = M::METHOD;
        if link
            .session
            .role()
            .route(&props)
            .and_then(|route| route.request)
            != Some(method)
        {
            return Err("unsupported bootstrap invocation".into());
        }
        let action = unique(headers, header::ACTION).map_err(err)?;
        unique(headers, header::ACTOR).map_err(err)?;
        unique(headers, header::HIGH_PRIORITY).map_err(err)?;
        if !link.is_current_parts(headers, request.body())? {
            return Err("foreign/stale/duplicate native FM generation".into());
        }
        let mut budget = 4 * LIMIT;
        if method == Method::NodeUp {
            budget = budget
                .checked_sub(action.value().len().saturating_mul(2))
                .ok_or("bootstrap decode allocation")?;
        }
        let generation = match M::GENERATION {
            RequestGeneration::Header => {
                if !request.body().is_empty() {
                    return Err("GenerationProposal must be bodyless".into());
                }
                Some(super::super::decode(
                    unique(headers, HeaderId::new(GENERATION_HEADER).map_err(err)?)
                        .map_err(err)?
                        .value(),
                )?)
            }
            RequestGeneration::InBody => {
                if headers
                    .records()
                    .any(|header| header.id().get() == GENERATION_HEADER)
                {
                    return Err("unexpected generation negotiation header".into());
                }
                None
            }
            RequestGeneration::Unspecified => None,
        };
        Ok(Self {
            marker: PhantomData,
            budget,
            generation,
        })
    }
}

impl<M: Exchange> Decoder for ServerDecoder<M> {
    type Item = M::Input;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> std::result::Result<Self::Item, CodecError> {
        M::decode(src, self.budget, self.generation.take())
    }
}

struct Handoff<I, T> {
    call: Option<oneshot::Sender<I>>,
    reply: Option<oneshot::Receiver<Result<Reply<T>>>>,
}

impl<I: Send, T: Send + 'static> Service<Request<I>> for Handoff<I, T> {
    type Response = Reply<T>;
    type Error = String;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<I>) -> Self::Future {
        let prepared = (|| {
            self.call
                .take()
                .ok_or("bootstrap handler already called")?
                .send(request.into_body())
                .map_err(|_| err(Error::Closed))?;
            self.reply
                .take()
                .ok_or_else(|| "bootstrap handler missing reply".to_owned())
        })();
        Box::pin(async move { prepared?.await.map_err(|_| err(Error::Closed))? })
    }
}

fn prepare_reply<T>(
    link: &Link,
    method: Method,
    body: T,
    generation: Option<&GenerationHeader>,
) -> Result<Reply<T>> {
    if generation.is_some() != method.reply_generation() {
        return Err("wrong bootstrap reply generation policy".into());
    }
    if generation.is_some_and(|header| header.for_fm_replica != link.session.role().is_master()) {
        return Err("bootstrap reply belongs to another manager".into());
    }
    let (actor, action) = method.reply();
    let mut headers = one_way::headers(action, actor, true, generation)?;
    link.seal_headers(&mut headers)?;
    let mut reply = Reply::new(body);
    for header in headers.records() {
        reply = reply.append_header(header.to_owned()).map_err(err)?;
    }
    Ok(reply)
}

/// A response handoff is not a local-write receipt or remote semantic completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplyOutcome {
    HandedOff,
    /// The original invocation retired; no response or replacement was authorized.
    Retired,
}

/// Original consuming reply authority retained while the domain commits its update.
pub struct DeferredReply<T> {
    link: Link,
    method: Method,
    reply: oneshot::Sender<Result<Reply<T>>>,
    work: Pin<Box<dyn Future<Output = Result<ReplyOutcome>> + Send>>,
}

impl<T: Send + 'static> DeferredReply<T> {
    pub async fn send(self, body: T, generation: GenerationHeader) -> Result<ReplyOutcome> {
        self.finish(body, Some(generation)).await
    }

    async fn finish(self, body: T, generation: Option<GenerationHeader>) -> Result<ReplyOutcome> {
        let prepared = prepare_reply(&self.link, self.method, body, generation.as_ref());
        // The owned runner reports why it retired, including a failed preparation.
        let _ = self.reply.send(prepared);
        self.work.await
    }
}

impl DeferredReply<GenerationProposalReply> {
    pub(in crate::control) async fn proposal(self, body: GenerationProposalReply) -> Result<()> {
        match self.finish(body, None).await? {
            ReplyOutcome::HandedOff => Ok(()),
            ReplyOutcome::Retired => Err(err(Error::Closed)),
        }
    }
}

impl ResponseSlot {
    pub(in crate::control) async fn prepare_proposal(
        self,
        link: &Link,
    ) -> Result<(GenerationHeader, DeferredReply<GenerationProposalReply>)> {
        self.prepare::<Propose>(link).await
    }

    pub async fn prepare_node_up(self, link: &Link) -> Result<(NodeUp, DeferredReply<NodeUpAck>)> {
        self.prepare::<Register>(link).await
    }

    pub async fn prepare_lfum_upload(self, link: &Link) -> Result<(LfumUpload, DeferredReply<()>)> {
        self.prepare::<Upload>(link).await
    }

    async fn prepare<M: Exchange>(
        self,
        link: &Link,
    ) -> Result<(M::Input, DeferredReply<M::Output>)> {
        let decoder = match ServerDecoder::<M>::admitted(link, &self.request) {
            Ok(decoder) => decoder,
            Err(source) => {
                let _ = self.response.send(Err(Error::Codec {
                    phase: "bootstrap admission",
                    source: CodecError::invalid_payload(source.clone()),
                }));
                return Err(source);
            }
        };
        let (send, mut receive) = oneshot::channel();
        let (reply, response) = oneshot::channel();
        let service = Handoff {
            call: Some(send),
            reply: Some(response),
        };
        let mut work: Pin<Box<dyn Future<Output = Result<ReplyOutcome>> + Send>> =
            Box::pin(async move {
                let encoded = furpc::server::unary(
                    service,
                    self.request,
                    decoder,
                    M::ReplyEncoder::default(),
                )
                .await;
                let error = encoded.as_ref().err().map(err);
                let sent = self.response.send(encoded);
                if let Some(error) = error {
                    return Err(error);
                }
                Ok(if sent.is_ok() {
                    ReplyOutcome::HandedOff
                } else {
                    ReplyOutcome::Retired
                })
            });
        let call = tokio::select! {
            biased;
            call = &mut receive => call.map_err(|_| err(Error::Closed))?,
            result = &mut work => {
                result?;
                return Err("bootstrap completed without a domain handoff".into());
            }
        };
        Ok((
            call,
            DeferredReply {
                link: link.clone(),
                method: M::METHOD,
                reply,
                work,
            },
        ))
    }

    pub async fn node_up(
        self,
        link: &Link,
        handler: impl FnOnce(NodeUp) -> Result<(NodeUpAck, GenerationHeader)> + Send,
    ) -> Result<(NodeUpAck, GenerationHeader)> {
        self.unary::<Register, _>(link, handler, |result| (result.0.clone(), Some(&result.1)))
            .await
    }

    pub async fn lfum_upload(
        self,
        link: &Link,
        handler: impl FnOnce(LfumUpload) -> Result<GenerationHeader> + Send,
    ) -> Result<GenerationHeader> {
        self.unary::<Upload, _>(link, handler, |generation| ((), Some(generation)))
            .await
    }

    pub async fn generation_proposal(
        self,
        link: &Link,
        handler: impl FnOnce(GenerationHeader) -> Result<GenerationProposalReply> + Send,
    ) -> Result<GenerationProposalReply> {
        self.unary::<Propose, _>(link, handler, |result| (result.clone(), None))
            .await
    }

    async fn unary<M: Exchange, R>(
        self,
        link: &Link,
        handler: impl FnOnce(M::Input) -> Result<R> + Send,
        parts: impl FnOnce(&R) -> (M::Output, Option<&GenerationHeader>) + Send,
    ) -> Result<R>
    where
        R: Send,
    {
        let decoder = match ServerDecoder::<M>::admitted(link, &self.request) {
            Ok(decoder) => decoder,
            Err(source) => {
                let error = Error::Codec {
                    phase: "bootstrap admission",
                    source: CodecError::invalid_payload(source.clone()),
                };
                // Retain the admission cause even if its original runner retired.
                let _ = self.response.send(Err(error));
                return Err(source);
            }
        };
        let (send, receive) = oneshot::channel();
        let (reply, response) = oneshot::channel();
        let service = Handoff {
            call: Some(send),
            reply: Some(response),
        };
        // Co-poll the typed service and borrowed domain handler, never spawn a task.
        let (encoded, handled) = tokio::join!(
            furpc::server::unary(service, self.request, decoder, M::ReplyEncoder::default()),
            async {
                let call = receive.await.map_err(|_| err(Error::Closed))?;
                let result = handler(call);
                let prepared = result.as_ref().map_err(Clone::clone).and_then(|result| {
                    let (body, generation) = parts(result);
                    prepare_reply(link, M::METHOD, body, generation)
                });
                reply.send(prepared).map_err(|_| err(Error::Closed))?;
                result
            }
        );
        let error = encoded.as_ref().err().map(err);
        let sent = self.response.send(encoded).map_err(|_| err(Error::Closed));
        if let Some(error) = error {
            return Err(error);
        }
        sent?;
        handled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::wire::{deadline, tests::links};
    use fube_ra::protocol::{
        generation_proposal_message, generation_proposal_reply_message, lfum_upload_message,
        lfum_upload_reply_message, node_up_ack_message, node_up_message,
    };

    #[tokio::test]
    async fn deferred_proposal_cannot_send_an_inventory_style_generation_header() {
        let (node, fm) = links(false).await;
        let generation = fm.generation();
        let (client, server) = tokio::join!(fm.generation_proposal(&generation), async {
            let incoming = node.receive(deadline()).await.unwrap().unwrap();
            let (_, reply) = incoming
                .reply
                .unwrap()
                .prepare_proposal(&node)
                .await
                .unwrap();
            reply
                .send(GenerationProposalReply::default(), generation.clone())
                .await
        });
        assert!(server
            .unwrap_err()
            .contains("wrong bootstrap reply generation policy"));
        assert!(client.is_err());
        node.close().await.unwrap();
        fm.close().await.unwrap();
    }

    #[tokio::test]
    async fn typed_bootstrap_replies_match_independent_native_factories_including_empty_lfum() {
        let (node, fm) = links(false).await;
        let generation = node.generation();
        let up = NodeUp::default();
        let ack = NodeUpAck::default();
        let inventory = LfumUpload {
            generation: generation.number.clone(),
            ..Default::default()
        };
        let proposal = GenerationProposalReply {
            proposed: generation.number.clone(),
            current: generation.number.clone(),
            error: -7,
        };
        for method in [
            Method::NodeUp,
            Method::LfumUpload,
            Method::GenerationProposal,
        ] {
            let (caller, receiver, request, expected) = match method {
                Method::NodeUp => (
                    &node,
                    &fm,
                    node_up_message(&up).unwrap(),
                    node_up_ack_message(&ack, &generation).unwrap(),
                ),
                Method::LfumUpload => (
                    &node,
                    &fm,
                    lfum_upload_message(&inventory).unwrap(),
                    lfum_upload_reply_message(&generation).unwrap(),
                ),
                Method::GenerationProposal => (
                    &fm,
                    &node,
                    generation_proposal_message(&generation).unwrap(),
                    generation_proposal_reply_message(&proposal).unwrap(),
                ),
            };
            let request = caller.seal(request).unwrap();
            let mut input = Request::new(request.body().clone());
            *input.headers_mut() = request.headers().clone();
            let (response, ()) =
                tokio::join!(caller.session.peer.request(input, deadline()), async {
                    let mut incoming = receiver.receive_checked(deadline()).await.unwrap().unwrap();
                    let slot = incoming.reply.take().unwrap();
                    match method {
                        Method::NodeUp => {
                            assert_eq!(
                                slot.node_up(receiver, |decoded| {
                                    assert_eq!(decoded, up);
                                    Ok((ack.clone(), generation.clone()))
                                })
                                .await
                                .unwrap(),
                                (ack.clone(), generation.clone())
                            );
                        }
                        Method::LfumUpload => {
                            assert_eq!(
                                slot.lfum_upload(receiver, |decoded| {
                                    assert_eq!(decoded, inventory);
                                    Ok(generation.clone())
                                })
                                .await
                                .unwrap(),
                                generation
                            );
                        }
                        Method::GenerationProposal => {
                            assert_eq!(
                                slot.generation_proposal(receiver, |decoded| {
                                    assert_eq!(decoded, generation);
                                    Ok(proposal.clone())
                                })
                                .await
                                .unwrap(),
                                proposal
                            );
                        }
                    }
                });
            let response = response.unwrap();
            assert!(response
                .body()
                .segments()
                .flatten()
                .eq(expected.body().segments().flatten()));
            for header in expected.headers().records() {
                assert_eq!(
                    response.headers().first_raw(header.id()).unwrap().value(),
                    header.value()
                );
            }
            if method == Method::LfumUpload {
                assert!(response.body().is_empty());
            }
            if method == Method::GenerationProposal {
                assert!(!response
                    .headers()
                    .records()
                    .any(|header| header.id().get() == GENERATION_HEADER));
            }
            assert!(!response.headers().effective().expects_reply);
            assert_ne!(
                response.headers().effective().relates_to,
                furpc::MessageId::default()
            );
        }
        node.close().await.unwrap();
        fm.close().await.unwrap();
    }
}
