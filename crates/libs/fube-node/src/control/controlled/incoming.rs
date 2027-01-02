use super::{
    err, ra, wire, Admission, BindingId, ControlEvent, ControlledNode, Handover, Incoming, Result,
};
use crate::control::{
    ingress::{self, Ingress},
    reject_deprecated,
};
use crate::local::SLOTS;
use fube_ra::protocol::*;

fn matches_activation(config: &Configuration, source: &NodeInstance, body: &ActivateReply) -> bool {
    // The RA replies with the stable unit and roles, not the transition request.
    let mut unit = config.unit.clone();
    unit.previous = Epoch::default();
    body.error == 0
        && body.unit == unit
        && config.replicas.0.iter().any(|r| {
            if !r.up || r.current_role != NativeReplicaRole::Secondary || &r.node != source {
                return false;
            }
            let mut expected = r.clone();
            expected.previous_role = NativeReplicaRole::None;
            body.replica == expected
        })
}

impl ControlledNode {
    pub fn admit_fm(&mut self, binding: BindingId, mut frame: Incoming) -> Result<Admission> {
        if binding != self.fm.id || !self.fm.live() || self.fm_uncertain() {
            return Err("inactive FM binding".into());
        }
        let link = &self.fm.link;
        let proposal = frame.bootstrap_method() == Some(wire::BootstrapMethod::GenerationProposal);
        if !proposal {
            frame.prepared_on(link)?;
        }
        if self.proposal.is_some() {
            return Ok(Admission::Retained(Box::new(frame)));
        }
        if proposal || frame.is_generation_update() {
            if self.shutdown.is_some()
                || !matches!(
                    self.handover,
                    Handover::Active | Handover::Negotiating { .. } | Handover::LogicalPaused
                )
            {
                return Err("generation exchange outside active or negotiating binding".into());
            }
            if self.responses.len() == SLOTS {
                return Ok(Admission::Retained(Box::new(frame)));
            }
            if proposal {
                let slot = frame.reply.take().ok_or("missing proposal response slot")?;
                let link = link.clone();
                self.proposal = Some(Box::pin(async move { slot.prepare_proposal(&link).await }));
                return Ok(Admission::Accepted);
            }
            if let Handover::Negotiating { target, .. } = &self.handover {
                if wire::fm_generation(&frame.prepared_on(link)?.headers)?
                    .0
                    .number
                    != target.generation
                {
                    return Err("generation update outside candidate grant".into());
                }
            }
            match Ingress::generation_update(self.node.executor(), link, &mut frame)? {
                ingress::Update::Retained => return Ok(Admission::Retained(Box::new(frame))),
                ingress::Update::Reject(number) => {
                    let mut client = wire::FmClient::new(link)?;
                    self.responses.push(Box::pin(async move {
                        client.generation_update_reject(&number).await
                    }));
                }
                ingress::Update::Accepted => {}
            }
            return Ok(Admission::Accepted);
        }
        let stopping = self.shutdown.is_some();
        let completion = matches!(
            &frame.prepared_on(link)?.call,
            wire::OneWayCall::Fm(
                wire::FmIncoming::ReplicaUpReply(_)
                    | wire::FmIncoming::ServiceTypeNotificationReply(_)
                    | wire::FmIncoming::ServiceTypeEnabledReply(_)
                    | wire::FmIncoming::ServiceTypeDisabledReply(_)
                    | wire::FmIncoming::ReplicaEndpointUpdatedReply(_)
            )
        );
        match &self.handover {
            Handover::Negotiating {
                target,
                activation,
                replayed,
            } => {
                if stopping
                    || *replayed
                    || !self.negotiation_ready(target)
                    || !self.drained(activation.is_some())
                    || !self.exact_replay(&frame, None)?
                {
                    return Err("candidate requires a drained exact recovery replay".into());
                }
            }
            Handover::Draining(_) if !self.handover.ordinary() || !completion => {
                return Err("only completion traffic allowed during FM drain".into());
            }
            Handover::Fenced { .. } | Handover::Prepared { .. } | Handover::LogicalPaused => {
                return Err("fenced FM".into())
            }
            _ => {}
        }
        if reject_deprecated(&self.node, &frame, &mut self.rejected)? {
            return Ok(Admission::Accepted);
        }
        if self.core.acknowledgements().len() == SLOTS
            || (!completion
                && !stopping
                && matches!(self.handover, Handover::Active)
                && !self.core.ordinary_fm_room(&self.node))
        {
            return Ok(Admission::Retained(Box::new(frame)));
        }
        match self
            .ingress
            .fm_incoming(&mut self.node, link, &frame, stopping)?
        {
            ingress::Admission::Retained => Ok(Admission::Retained(Box::new(frame))),
            ingress::Admission::Submitted(ack) => {
                if let Some(ack) = ack {
                    self.core.track_acknowledgement(ack)?;
                }
                if let Handover::Negotiating { replayed, .. } = &mut self.handover {
                    *replayed = true;
                }
                Ok(Admission::Accepted)
            }
        }
    }

    pub(super) fn finish_proposal(
        &mut self,
        (header, reply): super::PreparedProposal,
    ) -> Result<ControlEvent> {
        if !self.fm.live()
            || self.shutdown.is_some()
            || (matches!(self.handover, Handover::LogicalPaused)
                && header != self.fm.link.generation())
            || matches!(&self.handover,
            Handover::Negotiating {target, ..} if header.number != target.generation)
        {
            return Err("proposal binding or grant retired".into());
        }
        let body = self
            .node
            .process_generation_proposal(self.fm.link.remote(), &header)
            .map_err(err)?;
        self.responses.push(Box::pin(reply.proposal(body)));
        Ok(ControlEvent::ProposalApplied)
    }

    pub(super) fn exact_replay(
        &self,
        frame: &Incoming,
        held: Option<&ra::Dispatched>,
    ) -> Result<bool> {
        let snapshot = self.snapshot();
        let Some(state) = snapshot.committed else {
            return Ok(false);
        };
        if snapshot.fenced || !state.fm_primary || state.phase != ra::Phase::Ready {
            return Ok(false);
        }
        let wire::OneWayCall::Fm(call) = &frame.prepared_on(&self.fm.link)?.call else {
            return Ok(false);
        };
        match call.clone() {
            wire::FmIncoming::RemoveReplica(payload) => {
                let Some(ra::Dispatched {
                    effect: ra::Effect::RemoveReplicaReply(reply),
                    operation,
                    ..
                }) = held
                else {
                    return Ok(false);
                };
                let (body, header) = payload.into_parts()?;
                Ok(header == self.fm.link.generation()
                    && body.unit == state.body.unit
                    && state.remote_idle(&body.replica.node).is_some_and(|r| {
                        r.removal.as_ref().and_then(|m| m.fm_request.as_deref()) == Some(&body)
                            && r.matches_remove_reply(*operation, reply)
                    }))
            }
            wire::FmIncoming::AddReplica(payload) if self.handover.activation().is_none() => {
                let (body, header) = payload.into_parts()?;
                Ok(header == self.fm.link.generation()
                    && body.unit == state.body.unit
                    && state.remote_idle(&body.replica.node).is_some_and(|r| {
                        r.fm_request.as_deref() == Some(&body)
                            && r.ready
                            && r.build.as_ref().is_some_and(|b| b.result == Some(0))
                            && r.add_reply().is_some_and(|reply| {
                                reply.error == 0 && held.is_none_or(|result| {
                                    matches!(&result.effect, ra::Effect::AddReplicaReply(body) if *body == reply)
                                })
                            })
                    }))
            }
            wire::FmIncoming::DoReconfiguration(payload) => {
                let (body, header) = payload.into_parts()?;
                let retained = state
                    .swap
                    .as_ref()
                    .filter(|s| {
                        s.stage == ra::SwapStage::Complete
                            && s.error == 0
                            && s.body.unit.current == state.body.unit.current
                    })
                    .map(|s| &s.intent)
                    .or_else(|| {
                        state
                            .reconfiguration
                            .as_ref()
                            .filter(|c| {
                                c.error == 0
                                    && matches!(
                                        c.stage,
                                        ra::ConfigurationStage::Activate
                                            | ra::ConfigurationStage::Complete
                                    )
                            })
                            .map(|c| &c.request)
                    });
                Ok(header == self.fm.link.generation()
                    && matches!(
                        held.map(|r| &r.effect),
                        None | Some(ra::Effect::DoReconfigurationReply(_))
                    )
                    && body.phase0_duration == i64::MAX
                    && body.configuration.unit.current == state.body.unit.current
                    && retained == Some(&body.configuration)
                    && self
                        .handover
                        .activation()
                        .is_none_or(|c| c == &body.configuration))
            }
            _ => Ok(false),
        }
    }

    pub fn admit_peer(&mut self, binding: BindingId, frame: Incoming) -> Result<Admission> {
        let route = self
            .peers
            .iter()
            .find(|p| p.id == binding && p.live())
            .ok_or("inactive peer binding")?;
        frame.prepared_on(&route.link)?;
        if let Some(config) = self.handover.activation() {
            if !self.matches_reply(config, binding, &frame) {
                return Err("peer traffic outside activation continuation".into());
            }
            if self.held.len() == SLOTS {
                return Ok(Admission::Retained(Box::new(frame)));
            }
            self.held.push_back((binding, frame));
            return Ok(Admission::Accepted);
        }
        if !self.handover.peers_allowed() {
            return Err("peer ingress paused during handover".into());
        }
        if !self.core.peer_room(&self.node) || !self.held.is_empty() {
            return Ok(Admission::Retained(Box::new(frame)));
        }
        match self.ingress.peer_incoming(
            &mut self.node,
            route.link.remote(),
            &frame,
            self.shutdown.is_some(),
        )? {
            Some(id) => {
                self.core.track_peer_command(id)?;
                Ok(Admission::Accepted)
            }
            None => Ok(Admission::Retained(Box::new(frame))),
        }
    }

    fn matches_reply(&self, config: &Configuration, id: BindingId, frame: &Incoming) -> bool {
        let Some(route) = self.peers.iter().find(|p| p.id == id && p.live()) else {
            return false;
        };
        let Ok(prepared) = frame.prepared_on(&route.link) else {
            return false;
        };
        let wire::OneWayCall::Peer(wire::PeerIncoming::ActivateReply(payload)) = &prepared.call
        else {
            return false;
        };
        let Ok((body, _)) = payload.clone().into_parts() else {
            return false;
        };
        matches_activation(config, route.link.remote(), &body)
    }

    pub(super) fn activation_traffic_matches(&self) -> bool {
        let Some(config) = self.handover.activation() else {
            return false;
        };
        let Some(state) = self.snapshot().committed else {
            return false;
        };
        self.core.peer_replies().iter().all(|item| {
            matches!(&item.effect, ra::Effect::PeerActivate { target, body }
                if body.configuration == *config
                    && state.primary_deactivation == Some((body.deactivation.epoch, body.deactivation.catchup_lsn))
                    && self.peers.iter().any(|p| p.live() && p.link.remote() == target)
                    && config.replicas.0.iter().any(|r| &r.node == target && r.up && r.current_role == NativeReplicaRole::Secondary))
        }) && self.held.iter().all(|(id, frame)| self.matches_reply(config, *id, frame))
    }

    pub(super) fn release_held(&mut self) -> Result<()> {
        if let Some((id, frame)) = self.held.front() {
            if !self.core.peer_room(&self.node) {
                return Ok(());
            }
            let Some(route) = self.peers.iter().find(|p| p.id == *id && p.live()) else {
                // Only a successful join can retire this original input.
                return Ok(());
            };
            frame.prepared_on(&route.link)?;
            if let Some(command) = self.ingress.peer_incoming(
                &mut self.node,
                route.link.remote(),
                frame,
                self.shutdown.is_some(),
            )? {
                self.core.track_peer_command(command)?;
                self.held.pop_front();
            }
        }
        Ok(())
    }
}
