//! Deferred typed handlers; the caller keeps domain state and commit policy.
use super::{
    bounded_parts, decode_body, err, generation_header, unique, Body, CodecError, DecodeBuf,
    Decoder, EmptyEncoder, Encoder, Error, FubstEncoder, GenerationHeader, GenerationProposalReply,
    LfumUpload, Link, Method, NodeUp, NodeUpAck, Properties, Request, Result, GENERATION_HEADER,
    LIMIT,
};
use crate::control::wire::{one_way, session::ResponseSlot};
use furpc::{header, HeaderId, Reply};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::sync::oneshot;
use tower_service::Service;

fn admit(method: Method, link: &Link, request: &Request<Body>) -> Result<()> {
    let context = request
        .context()
        .ok_or("bootstrap missing original request context")?;
    if context.source().generation() != link.session.peer.info().generation {
        return Err("foreign Channel source capability".into());
    }
    bounded_parts(request.headers(), request.body()).map_err(err)?;
    let headers = request.headers();
    let props = Properties::from_headers(headers).map_err(err)?;
    if link
        .session
        .role()
        .route(&props)
        .and_then(|route| route.request)
        != Some(method)
    {
        return Err("unsupported bootstrap invocation".into());
    }
    unique(headers, header::ACTION).map_err(err)?;
    unique(headers, header::ACTOR).map_err(err)?;
    unique(headers, header::HIGH_PRIORITY).map_err(err)?;
    if !link.is_current_parts(headers, request.body())? {
        return Err("foreign/stale/duplicate native FM generation".into());
    }
    match method {
        Method::GenerationProposal => {
            if !request.body().is_empty() {
                return Err("GenerationProposal must be bodyless".into());
            }
            unique(headers, HeaderId::new(GENERATION_HEADER).map_err(err)?).map_err(err)?;
        }
        Method::LfumUpload => {
            if headers
                .records()
                .any(|header| header.id().get() == GENERATION_HEADER)
            {
                return Err("unexpected generation negotiation header".into());
            }
        }
        Method::NodeUp => {}
    }
    Ok(())
}

fn proposal(src: &mut DecodeBuf<'_>) -> std::result::Result<GenerationHeader, CodecError> {
    generation_header(src.headers(), &mut (4 * LIMIT))
}

fn node_up(src: &mut DecodeBuf<'_>) -> std::result::Result<NodeUp, CodecError> {
    decode_body(src, super::node_up_budget(src.headers())?)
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
    let needs_generation = method != Method::GenerationProposal;
    if generation.is_some() != needs_generation {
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
        self.finish(Ok((body, Some(generation)))).await
    }

    async fn finish(self, result: Result<(T, Option<GenerationHeader>)>) -> Result<ReplyOutcome> {
        let prepared = result.and_then(|(body, generation)| {
            prepare_reply(&self.link, self.method, body, generation.as_ref())
        });
        // The owned runner reports why it retired, including a failed preparation.
        let _ = self.reply.send(prepared);
        self.work.await
    }

    async fn respond(self, result: Result<(T, Option<GenerationHeader>)>) -> Result<()> {
        match self.finish(result).await? {
            ReplyOutcome::HandedOff => Ok(()),
            ReplyOutcome::Retired => Err(err(Error::Closed)),
        }
    }
}

impl DeferredReply<GenerationProposalReply> {
    pub(in crate::control) async fn proposal(self, body: GenerationProposalReply) -> Result<()> {
        self.respond(Ok((body, None))).await
    }
}

impl ResponseSlot {
    pub(in crate::control) async fn prepare_proposal(
        self,
        link: &Link,
    ) -> Result<(GenerationHeader, DeferredReply<GenerationProposalReply>)> {
        self.prepare(
            link,
            Method::GenerationProposal,
            proposal,
            FubstEncoder::default(),
        )
        .await
    }

    pub async fn prepare_node_up(self, link: &Link) -> Result<(NodeUp, DeferredReply<NodeUpAck>)> {
        self.prepare(link, Method::NodeUp, node_up, FubstEncoder::default())
            .await
    }

    pub async fn prepare_lfum_upload(self, link: &Link) -> Result<(LfumUpload, DeferredReply<()>)> {
        self.prepare(
            link,
            Method::LfumUpload,
            one_way::Budgeted::default(),
            EmptyEncoder,
        )
        .await
    }

    async fn prepare<D, E>(
        self,
        link: &Link,
        method: Method,
        decoder: D,
        encoder: E,
    ) -> Result<(D::Item, DeferredReply<E::Item>)>
    where
        D: Decoder + Send + 'static,
        D::Item: Send + 'static,
        E: Encoder + Send + 'static,
        E::Item: Send + 'static,
    {
        if let Err(source) = admit(method, link, &self.request) {
            let _ = self.response.send(Err(Error::Codec {
                phase: "bootstrap admission",
                source: CodecError::invalid_payload(source.clone()),
            }));
            return Err(source);
        }
        let (send, mut receive) = oneshot::channel();
        let (reply, response) = oneshot::channel();
        let service = Handoff {
            call: Some(send),
            reply: Some(response),
        };
        let mut work: Pin<Box<dyn Future<Output = Result<ReplyOutcome>> + Send>> =
            Box::pin(async move {
                let encoded = furpc::server::unary(service, self.request, decoder, encoder).await;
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
                method,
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
        let (body, reply) = self.prepare_node_up(link).await?;
        let result = handler(body);
        reply
            .respond(
                result
                    .clone()
                    .map(|(ack, generation)| (ack, Some(generation))),
            )
            .await?;
        result
    }

    pub async fn lfum_upload(
        self,
        link: &Link,
        handler: impl FnOnce(LfumUpload) -> Result<GenerationHeader> + Send,
    ) -> Result<GenerationHeader> {
        let (body, reply) = self.prepare_lfum_upload(link).await?;
        let result = handler(body);
        reply
            .respond(result.clone().map(|generation| ((), Some(generation))))
            .await?;
        result
    }

    pub async fn generation_proposal(
        self,
        link: &Link,
        handler: impl FnOnce(GenerationHeader) -> Result<GenerationProposalReply> + Send,
    ) -> Result<GenerationProposalReply> {
        let (header, reply) = self.prepare_proposal(link).await?;
        let result = handler(header);
        reply
            .respond(result.clone().map(|body| (body, None)))
            .await?;
        result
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
