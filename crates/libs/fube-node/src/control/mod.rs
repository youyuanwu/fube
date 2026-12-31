//! One caller-driven FM/peer adapter per owned local Node.
//!
//! Transport writes, applied RA commands, semantic ACKs and physical cleanup
//! remain separate. Shared ingress owns capability admission and dispatch;
//! compositions retain original furpc sessions and process ownership. The adapter
//! owns physical attempts; the dispatch core owns native work and ACKs.

pub mod client;
pub mod controlled;
pub mod dispatch;
pub mod ingress;
pub mod wire;

use crate::local::Node;
pub use controlled::{ControlledNode, LogicalNode};
pub use dispatch::peer_target;
use dispatch::{ActionId, Core, Head, PendingAction, Reservation};
pub use dispatch::{Escrow, SemanticAck};
use fube_ra::{entity as ra, protocol::*};
use std::{collections::VecDeque, future::Future, pin::Pin, task::Poll, time::Duration};
use tokio::time::Instant;
use wire::{FmClient, LfumUploadRequest, Link, PeerClient};

pub const MAX_BODY_BYTES: usize = 64 * 1024;
pub type Result<T> = std::result::Result<T, String>;

pub(crate) fn err(error: impl std::fmt::Debug) -> String {
    format!("{error:?}")
}

#[derive(Default)]
pub struct Adapter {
    core: Core,
    in_flight: Option<Attempt>,
    peer_error: Option<String>,
    error: Option<String>,
    rejected_change_configuration_reply: Option<FailoverUnitReply>,
    retired_peers: Vec<NodeInstance>,
}

struct Attempt {
    id: ActionId,
    peer: Option<Link>,
    reservation: Option<Reservation>,
    // Keep Adapter Sync for observers. Only the exclusive driver polls the future.
    write: tokio::sync::Mutex<AttemptWrite>,
}

type Write = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
type AttemptWrite = Pin<Box<dyn Future<Output = std::result::Result<(), WriteFailure>> + Send>>;

struct WriteFailure {
    error: String,
    submitted: bool,
}

impl Attempt {
    fn fm(id: ActionId, effect: &ra::Effect, link: &Link, until: Instant) -> Result<Self> {
        let mut client = FmClient::new(link)?;
        client.sender.until = Some(until);
        let effect = effect.clone();
        Ok(Self {
            id,
            peer: None,
            reservation: None,
            write: tokio::sync::Mutex::new(Box::pin(async move {
                client.send(&effect).await.map_err(|error| WriteFailure {
                    error,
                    submitted: client.sender.submitted(),
                })
            })),
        })
    }

    fn peer(
        id: ActionId,
        effect: &ra::Effect,
        link: &Link,
        peer: &NodeInstance,
        generation: GenerationHeader,
        until: Instant,
    ) -> Result<Self> {
        if peer_target(effect) != Some(peer) || link.remote() != peer {
            return Err("peer receipt does not match the original bound peer".into());
        }
        let mut client = PeerClient::new(link)?;
        client.sender.until = Some(until);
        let effect = effect.clone();
        Ok(Self {
            id,
            peer: Some(link.clone()),
            reservation: None,
            write: tokio::sync::Mutex::new(Box::pin(async move {
                client
                    .send(&effect, &generation)
                    .await
                    .map_err(|error| WriteFailure {
                        error,
                        submitted: client.sender.submitted(),
                    })
            })),
        })
    }
}

type UploadRequest = Pin<Box<dyn Future<Output = Result<Option<GenerationHeader>>> + Send>>;

struct LfumRequest {
    upload: u64,
    owner: Owner,
    source: NodeInstance,
    request: Option<UploadRequest>,
    body: LfumUpload,
    retry_at: Instant,
}

#[derive(Default)]
pub struct LfumUploadState {
    lifetime: Option<ra::ConsumerLifetime>,
    uploads: Vec<LfumRequest>,
}

impl LfumUploadState {
    fn fm_joined(&mut self) {
        for upload in &mut self.uploads {
            if upload.owner == Owner::Fm {
                upload.request = None;
                upload.retry_at = Instant::now();
            }
        }
    }

    pub fn is_pending(&self) -> bool {
        !self.uploads.is_empty()
    }

    pub fn is_in_flight(&self) -> bool {
        self.uploads.iter().any(|upload| upload.request.is_some())
    }

    pub fn retry_at(&self, upload: u64) -> Option<Instant> {
        self.uploads
            .iter()
            .find(|request| request.upload == upload)
            .map(|request| request.retry_at)
    }

    pub fn frozen_body(&self, upload: u64) -> Option<&LfumUpload> {
        self.uploads
            .iter()
            .find(|request| request.upload == upload)
            .map(|request| &request.body)
    }

    /// Poll original requests independently, or wait while none is in flight.
    pub async fn receive(&mut self) -> (u64, Result<Option<GenerationHeader>>) {
        std::future::poll_fn(|context| {
            for upload in &mut self.uploads {
                if let Some(request) = &mut upload.request {
                    if let Poll::Ready(reply) = request.as_mut().poll(context) {
                        return Poll::Ready((upload.upload, reply));
                    }
                }
            }
            Poll::Pending
        })
        .await
    }

    pub fn complete(
        &mut self,
        node: &Node,
        completed: (u64, Result<Option<GenerationHeader>>),
        now: Instant,
    ) -> Result<()> {
        self.complete_ra(node.executor(), completed, now)
    }

    pub fn complete_ra(
        &mut self,
        executor: &ra::Executor,
        completed: (u64, Result<Option<GenerationHeader>>),
        now: Instant,
    ) -> Result<()> {
        self.settle(executor, completed, now, false)
    }

    fn settle(
        &mut self,
        executor: &ra::Executor,
        completed: (u64, Result<Option<GenerationHeader>>),
        now: Instant,
        current_fm: bool,
    ) -> Result<()> {
        if !self
            .lifetime
            .as_ref()
            .is_some_and(|lifetime| lifetime.belongs_to(executor))
        {
            return Err("LFUM completion requires its original executor".into());
        }
        let (upload, reply) = completed;
        let index = self
            .uploads
            .iter()
            .position(|request| request.upload == upload)
            .ok_or("LFUM completion has no original request owner")?;
        let request = &mut self.uploads[index];
        request.request = None;
        request.retry_at = now
            + ticks(
                executor
                    .config()
                    .node(ra::NodeProperty::LfumUploadRetryIntervalTicks)
                    .max(1),
            );
        if let Some(generation) = reply? {
            if current_fm {
                executor
                    .complete_current_fm_upload(upload, &request.source, &generation)
                    .map_err(err)?;
            } else {
                executor
                    .complete_lfum_upload(upload, &request.source, &generation)
                    .map_err(err)?;
            }
            self.uploads.remove(index);
            if self.uploads.is_empty() {
                self.lifetime = None;
            }
        }
        Ok(())
    }

    pub fn advance(
        &mut self,
        node: &Node,
        description: &NodeDescription,
        link: Option<&Link>,
        now: Instant,
    ) -> Result<()> {
        let Some(link) = link else { return Ok(()) };
        self.advance_for(
            node.executor(),
            description,
            link,
            link.manager_owner()?,
            now,
        )
    }

    /// Claim only this manager's snapshots. A colocated FM and FMM may
    /// have identical Node instances and generations but never share a request.
    pub fn advance_ra(
        &mut self,
        executor: &ra::Executor,
        description: &NodeDescription,
        link: &Link,
        now: Instant,
    ) -> Result<()> {
        self.advance_for(executor, description, link, link.ra_owner(executor)?, now)
    }

    fn advance_for(
        &mut self,
        executor: &ra::Executor,
        description: &NodeDescription,
        link: &Link,
        owner: Owner,
        now: Instant,
    ) -> Result<()> {
        if self
            .lifetime
            .as_ref()
            .is_some_and(|lifetime| !lifetime.belongs_to(executor))
        {
            return Err("LFUM uploads belong to a different executor".into());
        }
        while let Some(inventory) = executor.take_lfum_inventory_for(owner).map_err(err)? {
            self.lifetime
                .get_or_insert_with(|| executor.consumer_lifetime());
            self.uploads.push(LfumRequest {
                upload: inventory.upload,
                owner: inventory.owner,
                source: inventory.source,
                body: LfumUpload {
                    generation: inventory.generation,
                    node: description.clone(),
                    units: inventory.units,
                    any_replica_found: inventory.any_replica_found,
                },
                request: None,
                retry_at: now,
            });
        }
        for upload in &mut self.uploads {
            if upload.owner != owner
                || upload.request.is_some()
                || now < upload.retry_at
                || link.remote() != &upload.source
            {
                continue;
            }
            let request = LfumUploadRequest::new_for(&upload.body, owner)?;
            let link = link.clone();
            upload.request = Some(Box::pin(async move { link.lfum_upload(request).await }));
        }
        Ok(())
    }
}

pub fn ticks(ticks: i64) -> Duration {
    Duration::from_nanos((ticks.max(0) as u64).saturating_mul(100))
}
impl Adapter {
    /// Reestablish transport to the same FM only after all old obligations drained.
    /// This does not acknowledge, replay or move work from the retired Link.
    pub fn resume_fm_after_quiescence(&mut self, node: &Node) -> Result<()> {
        if !self.fm_quiescent(node) {
            return Err(
                "FM reconnect requires drained original execution and semantic work".into(),
            );
        }
        self.error = None;
        Ok(())
    }

    /// Discard unsent obligations to a fenced incarnation, never retarget them.
    pub fn retire_peer(&mut self, peer: &NodeInstance) -> Result<()> {
        if self
            .in_flight
            .as_ref()
            .and_then(|send| send.peer.as_ref())
            .is_some_and(|link| link.remote() == peer)
        {
            return Err("peer retirement requires settled delivery".into());
        }
        if !self.retired_peers.contains(peer) {
            if self.retired_peers.len() == 64 {
                return Err("retired peer incarnation capacity exhausted".into());
            }
            self.retired_peers.push(peer.clone());
        }
        self.core.discard_peer(peer);
        Ok(())
    }
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    pub fn peer_error(&self) -> Option<&str> {
        self.peer_error.as_deref()
    }

    pub fn record_error(&mut self, error: String) {
        self.error = Some(error);
    }

    pub fn record_peer_error(&mut self, error: String) {
        self.peer_error = Some(error);
    }

    pub fn rejected_change_configuration_reply(&self) -> Option<&FailoverUnitReply> {
        self.rejected_change_configuration_reply.as_ref()
    }

    pub fn reject_deprecated(&mut self, node: &Node, incoming: &wire::Incoming) -> Result<bool> {
        reject_deprecated(
            node,
            incoming,
            &mut self.rejected_change_configuration_reply,
        )
    }
}

fn reject_deprecated(
    node: &Node,
    incoming: &wire::Incoming,
    rejected: &mut Option<FailoverUnitReply>,
) -> Result<bool> {
    if !incoming.is_deprecated_reply() {
        return Ok(false);
    }
    let wire::OneWayCall::Deprecated(payload) = &incoming.prepared()?.call else {
        return Err("original typed invocation is not deprecated reply".into());
    };
    let (body, generation) = payload.clone().into_parts()?;
    if generation.for_fm_replica || generation.number != node.generation_state().receive {
        return Err("deprecated reply has a foreign FM generation".into());
    }
    if rejected.as_ref() != Some(&body) {
        eprintln!("rejected deprecated native action ChangeConfigurationReply");
        *rejected = Some(body);
    }
    Ok(true)
}

impl Adapter {
    pub fn fm_quiescent(&self, node: &Node) -> bool {
        self.in_flight.is_none() && self.core.fm_quiescent(node)
    }
    pub fn peer_command_error(&self) -> Option<&str> {
        self.core.peer_command_error()
    }
    pub fn record_peer_command_error(&mut self, error: String) {
        self.core.record_peer_command_error(error)
    }
    pub fn last_peer_reply(&self) -> Option<&CreateReplicaReply> {
        self.core.last_peer_reply()
    }
    pub fn notification_pending(&self) -> Option<&ServiceTypeNotification> {
        self.core.notification_pending()
    }
    pub fn report_pending(&self) -> Option<&ReplicaUp> {
        self.core.report_pending()
    }
    pub fn peer_commands(&self) -> &[u64] {
        self.core.peer_commands()
    }
    pub fn acknowledgements(&self) -> &[(u64, SemanticAck)] {
        self.core.acknowledgements()
    }
    pub fn peer_replies(&self) -> &VecDeque<ra::Dispatched> {
        self.core.peer_replies()
    }
    pub fn replies(&self) -> &VecDeque<ra::Dispatched> {
        self.core.replies()
    }
    /// Retained outbound actions in original Node handoff order, not send eligibility.
    pub fn pending_actions(&self) -> Vec<PendingAction> {
        self.core.pending_actions()
    }
    pub fn retained_effects(&self) -> impl Iterator<Item = &ra::Dispatched> {
        self.core.retained_effects()
    }
    pub fn report_retry_submitted(&self) -> bool {
        self.core.report_retry_submitted()
    }
    pub fn track_peer_command(&mut self, id: u64) -> Result<()> {
        self.core.track_peer_command(id)
    }
    pub fn track_acknowledgement(&mut self, acknowledgement: (u64, SemanticAck)) -> Result<()> {
        self.core.track_acknowledgement(acknowledgement)
    }
    #[cfg(feature = "qualification")]
    pub fn qualification_report_retry(&mut self) -> Result<&mut Escrow> {
        self.core.qualification_report_retry()
    }
    #[cfg(feature = "qualification")]
    pub fn qualification_take_peer_reply(&mut self) -> Option<ra::Dispatched> {
        if self
            .in_flight
            .as_ref()
            .is_some_and(|send| send.peer.is_some())
        {
            return None;
        }
        self.core.qualification_take_peer_reply()
    }
    pub fn capture(&mut self, node: &mut Node) {
        self.core.capture(node, &self.retired_peers, Instant::now())
    }
    pub fn commands(&mut self, node: &mut Node) -> Result<()> {
        self.core.commands(node, Instant::now())
    }
    pub fn pending(&self) -> usize {
        self.core.pending()
    }
    pub fn semantic_pending(&self) -> usize {
        self.core.semantic_pending()
    }
    pub fn replica_drained(&self, node: &Node) -> bool {
        self.core.replica_drained(node)
    }
    async fn settle(&mut self, node: &mut Node) -> Result<()> {
        // A cancelled waiter leaves the same future and its original link here.
        let attempt = self.in_flight.as_mut().expect("started write");
        if attempt.reservation.is_none() {
            match self.core.reserve_delivery(attempt.id) {
                Ok(reservation) => attempt.reservation = Some(reservation),
                Err(error) => {
                    self.in_flight = None;
                    return Err(error);
                }
            }
        }
        let result = attempt.write.get_mut().as_mut().await;
        let attempt = self.in_flight.take().unwrap();
        if matches!(&result, Err(failure) if !failure.submitted) {
            self.core
                .not_submitted(attempt.reservation.expect("reserved delivery"));
        }
        match (result, attempt.peer) {
            (Ok(()), _) => self.core.written(node, attempt.id, Instant::now()),
            (Err(WriteFailure { error, .. }), Some(link)) => {
                self.peer_error = Some(error);
                link.retire();
                Ok(())
            }
            (Err(failure), None) => Err(failure.error),
        }
    }

    pub async fn advance(&mut self, node: &mut Node, link: Option<&Link>) -> Result<()> {
        self.advance_with_peer(node, link, None, None).await
    }
    pub async fn advance_with_peer(
        &mut self,
        node: &mut Node,
        link: Option<&Link>,
        peer_link: Option<&Link>,
        peer: Option<&NodeInstance>,
    ) -> Result<()> {
        if self.in_flight.is_some() {
            return self.settle(node).await;
        }
        self.capture(node);
        self.commands(node)?;
        if let Some(peer_link) = peer_link {
            let generation = GenerationHeader {
                number: node.generation_state().send,
                for_fm_replica: false,
            };
            peer_link.advance_generation(&generation);
            if let Some(peer) = peer {
                match self.core.peer_reply(node) {
                    Head::Empty => {}
                    Head::Retired => return Ok(()),
                    Head::Ready(id, effect) => {
                        match Attempt::peer(
                            id,
                            effect,
                            peer_link,
                            peer,
                            generation,
                            wire::deadline(),
                        ) {
                            Ok(attempt) => {
                                self.in_flight = Some(attempt);
                                self.settle(node).await?;
                            }
                            Err(error) => {
                                self.peer_error = Some(error);
                                peer_link.retire();
                            }
                        }
                    }
                }
            }
        }
        self.core
            .advance_timers(node, Instant::now(), link.is_some())?;
        if let Some(link) = link {
            match self.core.fm_reply(node) {
                Head::Empty => {}
                Head::Retired => return Ok(()),
                Head::Ready(id, effect) => {
                    self.in_flight = Some(Attempt::fm(id, effect, link, wire::deadline())?);
                    self.settle(node).await?;
                }
            }
        }
        if let Some((id, effect)) = self
            .core
            .advance_work(node, Instant::now(), link.is_some())?
        {
            self.in_flight = Some(Attempt::fm(
                id,
                effect,
                link.expect("available FM route"),
                wire::deadline(),
            )?);
            self.settle(node).await?;
        }
        Ok(())
    }
}
