use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::net::TcpListener;

#[derive(Default)]
struct Authority {
    changed: AtomicBool,
    revoked: AtomicBool,
}

impl ra::FmAuthority for Authority {
    fn source(&self) -> NodeInstance {
        NodeInstance {
            id: [2; 16],
            instance: if self.changed.load(Ordering::SeqCst) {
                21
            } else {
                20
            },
        }
    }

    fn admit(
        &self,
        source: &NodeInstance,
        _: &GenerationHeader,
        message: ra::FmMessage,
        _: &ra::GenerationState,
    ) -> ra::Result<()> {
        if message == ra::FmMessage::LfumUploadReply && self.revoked.load(Ordering::SeqCst) {
            return Err(ra::Failure::Admission("upload grant revoked"));
        }
        if source == &self.source()
            || (source.instance == 21 && !self.revoked.load(Ordering::SeqCst))
        {
            Ok(())
        } else {
            Err(ra::Failure::Admission("revoked"))
        }
    }

    fn generation_updated(&self, source: &NodeInstance, _: &GenerationHeader) {
        self.changed.store(source.instance == 21, Ordering::SeqCst);
    }
}

struct Pair {
    node: LogicalNode,
    fm: Link,
    listener: TcpListener,
    target: ra::FmSession,
    authority: Arc<Authority>,
    store: Arc<Store>,
}

async fn next(node: &mut LogicalNode) -> RouteEvent {
    timeout_at(deadline(), node.next_event())
        .await
        .unwrap()
        .unwrap()
}

impl Pair {
    async fn new() -> Self {
        let authority = Arc::new(Authority::default());
        let mut options = Options::new(std::env::temp_dir());
        options.profile = fube_hosting::local::Profile::VolatileStatefulFmPrimary;
        let (node, ingress, link, fm, store) =
            Fixture::unattached(Some(authority.clone()), options, |s| s).await;
        let mut target = node.fm_session();
        target.source.instance += 1;
        target.generation.generation += 1;
        let (node, id) = LogicalNode::new(node, ingress, NodeDescription::default(), link).unwrap();
        assert_eq!(node.route(), (id, RoutePhase::Active));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self {
            node,
            fm,
            listener,
            target,
            authority,
            store,
        }
    }

    fn grant(&mut self, until: Instant) -> Result<BindingId> {
        self.node.grant_fm(
            self.node.route().0,
            self.target.clone(),
            self.listener.local_addr().unwrap(),
            until,
        )
    }

    async fn disconnect(&mut self) {
        let id = self.node.route().0;
        self.node.revoke_fm(id, deadline()).unwrap();
        assert!(self.grant(deadline()).is_err());
        assert_eq!(
            next(&mut self.node).await,
            RouteEvent::Control(ControlEvent::Closed(id))
        );
        self.fm.close().await.unwrap();
    }

    async fn connect(&mut self) -> BindingId {
        self.connect_until(deadline()).await
    }

    async fn connect_until(&mut self, until: Instant) -> BindingId {
        let previous = self.node.route().0;
        let id = self.grant(until).unwrap();
        assert_ne!(id, previous);
        assert!(!self.node.pending().drained);
        let (event, session) = tokio::join!(next(&mut self.node), async {
            let (stream, _) = self.listener.accept().await.unwrap();
            wire::accept(stream, Role::Fm, deadline()).await.unwrap()
        });
        assert_eq!(event, RouteEvent::Connected(id));
        assert!(self.node.revoke_fm(previous, deadline()).is_err());
        self.fm = Link::new(
            session,
            self.target.source.clone(),
            self.fm.remote().clone(),
            GenerationHeader {
                number: self.target.generation.clone(),
                for_fm_replica: false,
            },
        )
        .unwrap();
        id
    }

    async fn negotiate(&mut self) {
        let (id, phase) = self.node.route();
        assert_eq!(phase, RoutePhase::Negotiating);
        let before = self.node.control().fm_session();
        let header = self.fm.generation();
        let (reply, ()) = tokio::join!(self.fm.generation_proposal(&header), async {
            assert_eq!(next(&mut self.node).await, RouteEvent::Received(id));
            for event in [ControlEvent::ProposalApplied, ControlEvent::GenerationReply] {
                assert_eq!(next(&mut self.node).await, RouteEvent::Control(event));
            }
        });
        assert_eq!(reply.unwrap().current, header.number);
        assert_eq!(self.node.control().fm_session(), before);
        self.fm
            .send(generation_update_message(&GenerationUpdate::default(), &header).unwrap())
            .await
            .unwrap();
        assert_eq!(next(&mut self.node).await, RouteEvent::Received(id));
        let end = deadline();
        while self.node.route().1 == RoutePhase::Negotiating {
            self.node.drive(Instant::now()).unwrap();
            assert!(Instant::now() < end, "{:?}", self.node.control().pending());
            tokio::task::yield_now().await;
        }
        assert_eq!(self.node.route(), (id, RoutePhase::Uploading));
        assert_eq!(self.node.control().fm_session(), self.target);
        assert!(self.node.activate_fm(id).is_err());
    }

    async fn upload(&mut self) -> (LfumUpload, wire::DeferredReply<()>) {
        self.node.drive(Instant::now()).unwrap();
        // Drop the waiter after the request has reached the original response slot.
        let mut invocation = tokio::select! {
            result = self.node.next_event() => panic!("premature upload completion: {result:?}"),
            frame = self.fm.receive(deadline()) => frame.unwrap().unwrap(),
        };
        invocation
            .reply
            .take()
            .unwrap()
            .prepare_lfum_upload(&self.fm)
            .await
            .unwrap()
    }

    async fn acknowledge(&mut self, reply: wire::DeferredReply<()>) {
        reply.send((), self.fm.generation()).await.unwrap();
        assert!(matches!(
            next(&mut self.node).await,
            RouteEvent::Control(ControlEvent::Upload(_))
        ));
        assert_eq!(self.node.route().1, RoutePhase::Reconciling);
    }

    async fn queue_reply(&mut self) -> PendingAction {
        let request = NodeActivationRequest {
            sequence: 42,
            from_fmm: false,
        };
        self.fm
            .send(node_activate_request_message(&request, &self.fm.generation()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            next(&mut self.node).await,
            RouteEvent::Received(self.node.route().0)
        );
        let end = deadline();
        while self.node.control().offers().is_empty() || self.node.pending().executing {
            self.node.drive(Instant::now()).unwrap();
            assert!(Instant::now() < end);
            tokio::task::yield_now().await;
        }
        self.node.control().offers()[0].clone()
    }

    async fn finish(mut self) {
        if self.node.route().1 != RoutePhase::Disconnected {
            self.disconnect().await;
        }
        self.node.begin_shutdown(deadline()).unwrap();
        assert!(self.node.terminate().unwrap());
        self.node
            .control()
            .close_executor(Duration::from_secs(3))
            .await
            .unwrap();
        assert!(self.store.close().await.unwrap().is_clean());
    }
}

#[tokio::test]
async fn closed_link_without_committed_membership_cannot_authorize_replacement() {
    let mut p = Pair::new().await;
    let (link, remote) = links_to(true, peer()).await;
    let id = p.node.register_peer(&peer(), link).unwrap();
    p.node.retire_peer_link(id, deadline()).unwrap();
    assert_eq!(
        next(&mut p.node).await,
        RouteEvent::Control(ControlEvent::Closed(id))
    );
    remote.close().await.unwrap();
    let replacement = Placement {
        node: NodeInstance {
            instance: 2,
            ..peer()
        },
        replica: 3,
        incarnation: 2,
    };
    assert!(matches!(
        p.node.replace_peer_after_fencing(&peer(), replacement),
        Err(PeerReplacementError::Rejected(ra::Failure::Unsupported(_)))
    ));
    let (original, remote) = links_to(true, peer()).await;
    let id = p.node.register_peer(&peer(), original).unwrap();
    p.node.retire_peer_link(id, deadline()).unwrap();
    assert_eq!(
        next(&mut p.node).await,
        RouteEvent::Control(ControlEvent::Closed(id))
    );
    remote.close().await.unwrap();
    p.finish().await;
}

#[tokio::test]
async fn logical_route_negotiates_behind_a_held_result_and_keeps_the_peer_live() {
    let mut p = Pair::new().await;
    let (link, remote) = links_to(true, peer()).await;
    let peer_id = p.node.register_peer(&peer(), link.clone()).unwrap();
    let held = p.queue_reply().await;
    let end = deadline();
    p.disconnect().await;
    assert!(p.node.control().offers().is_empty());
    remote
        .send(get_lsn_message(&missing_get_lsn(p.fm.remote()), &remote.generation()).unwrap())
        .await
        .unwrap();
    let input = link.receive(end).await.unwrap().unwrap();
    assert!(matches!(
        p.node.admit_peer(peer_id, input).unwrap(),
        Admission::Accepted
    ));
    while p.node.control().offers().is_empty() {
        p.node.drive(Instant::now()).unwrap();
        assert!(Instant::now() < end);
        tokio::task::yield_now().await;
    }
    let offer = p.node.control().offers()[0].clone();
    assert_eq!(offer.kind, ActionKind::GetLsnReply);
    p.node.start_send(offer.id, peer_id, end).unwrap();
    assert_eq!(
        next(&mut p.node).await,
        RouteEvent::Control(ControlEvent::Written(offer.id))
    );
    let reply = remote.receive(end).await.unwrap().unwrap();
    assert_eq!(
        decode_get_lsn_reply(&reply.message)
            .unwrap()
            .0
            .replica
            .error,
        GET_LSN_NOT_FOUND
    );
    let id = p.connect().await;
    p.negotiate().await;
    let (_, reply) = p.upload().await;
    p.acknowledge(reply).await;
    assert!(p.node.activate_fm(id).is_err());
    assert!(p.node.start_send(held.id, id, deadline()).is_err());
    assert_eq!(p.node.control().pending().actions, [held]);
    p.node.retire_peer_link(peer_id, deadline()).unwrap();
    assert_eq!(
        next(&mut p.node).await,
        RouteEvent::Control(ControlEvent::Closed(peer_id))
    );
    remote.close().await.unwrap();
    p.finish().await;
}

#[tokio::test]
async fn logical_route_retries_only_the_frozen_upload_and_requires_a_current_ack() {
    let mut p = Pair::new().await;
    p.disconnect().await;
    let first = p.connect().await;
    p.negotiate().await;
    let (body, late) = p.upload().await;
    p.disconnect().await;
    assert_eq!(p.node.control().fm_session(), p.target);
    let mut other = p.target.clone();
    other.generation.generation += 1;
    assert!(p
        .node
        .grant_fm(first, other, p.listener.local_addr().unwrap(), deadline())
        .is_err());
    let second = p.connect().await;
    let (retry, current) = p.upload().await;
    assert_eq!(body, retry);
    let _ = late.send((), p.fm.generation()).await;
    assert_ne!(
        p.node.control().generation_state().send,
        p.target.generation
    );
    assert!(p.node.activate_fm(second).is_err());
    p.acknowledge(current).await;
    assert!(p.node.activate_fm(first).is_err());
    p.node.activate_fm(second).unwrap();
    assert_eq!(p.node.route(), (second, RoutePhase::Active));
    let action = p.queue_reply().await;
    p.node.start_send(action.id, second, deadline()).unwrap();
    assert_eq!(
        next(&mut p.node).await,
        RouteEvent::Control(ControlEvent::Written(action.id))
    );
    let frame = p.fm.receive(deadline()).await.unwrap().unwrap();
    assert_eq!(
        decode_node_activate_reply(&frame.message)
            .unwrap()
            .0
            .sequence,
        42
    );
    p.disconnect().await;
    let third = p.connect().await;
    assert_eq!(
        p.node.control().generation_state().send,
        p.target.generation
    );
    assert!(p.node.activate_fm(third).is_err());
    p.finish().await;
}

#[tokio::test]
async fn stale_ack_fences_the_candidate_without_rolling_back_receive_authority() {
    let mut p = Pair::new().await;
    let old = p.fm.generation();
    p.disconnect().await;
    let id = p.connect().await;
    p.negotiate().await;
    let (_, reply) = p.upload().await;
    reply.send((), old.clone()).await.unwrap();
    assert!(timeout_at(deadline(), p.node.next_event())
        .await
        .unwrap()
        .is_err());
    assert_eq!(p.node.route(), (id, RoutePhase::Disconnected));
    assert_eq!(p.node.control().generation_state().send, old.number);
    assert_eq!(p.node.control().fm_session(), p.target);
    assert_eq!(p.node.pending().uploads, 1);
    assert_eq!(
        next(&mut p.node).await,
        RouteEvent::Control(ControlEvent::Closed(id))
    );
    p.fm.close().await.unwrap();
    let fresh = p.connect().await;
    let (_, retry) = p.upload().await;
    p.acknowledge(retry).await;
    p.node.activate_fm(fresh).unwrap();
    p.finish().await;
}

#[tokio::test]
async fn matching_ack_cannot_commit_after_the_upload_grant_is_revoked() {
    let mut p = Pair::new().await;
    p.disconnect().await;
    let id = p.connect().await;
    p.negotiate().await;
    let (_, reply) = p.upload().await;
    let before = p.node.control().generation_state();
    p.authority.revoked.store(true, Ordering::SeqCst);
    reply.send((), p.fm.generation()).await.unwrap();
    let error = timeout_at(deadline(), p.node.next_event())
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.contains("upload grant revoked"));
    assert_eq!(p.node.control().generation_state(), before);
    assert_eq!(p.node.pending().uploads, 1);
    assert_eq!(
        next(&mut p.node).await,
        RouteEvent::Control(ControlEvent::Closed(id))
    );
    p.fm.close().await.unwrap();
    p.finish().await;
}

#[tokio::test]
async fn negotiation_deadline_fences_without_resuming_the_predecessor() {
    let mut p = Pair::new().await;
    let original = p.node.control().fm_session();
    p.disconnect().await;
    let id = p
        .connect_until(Instant::now() + Duration::from_millis(250))
        .await;
    let error = timeout_at(deadline(), p.node.next_event())
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.contains("deadline"));
    assert_eq!(p.node.route(), (id, RoutePhase::Disconnected));
    assert_eq!(p.node.control().fm_session(), original);
    assert!(!p.node.pending().drained);
    assert_eq!(
        next(&mut p.node).await,
        RouteEvent::Control(ControlEvent::Closed(id))
    );
    p.fm.close().await.unwrap();
    p.finish().await;
}

#[tokio::test]
async fn losing_the_candidate_during_negotiation_does_not_reopen_either_route() {
    let mut p = Pair::new().await;
    let original = p.node.control().fm_session();
    p.disconnect().await;
    let id = p.connect().await;
    p.fm.close().await.unwrap();
    assert!(timeout_at(deadline(), p.node.next_event())
        .await
        .unwrap()
        .is_err());
    assert_eq!(p.node.route(), (id, RoutePhase::Disconnected));
    assert_eq!(p.node.control().fm_session(), original);
    assert!(p.node.activate_fm(id).is_err());
    assert_eq!(
        next(&mut p.node).await,
        RouteEvent::Control(ControlEvent::Closed(id))
    );
    p.finish().await;
}

#[tokio::test]
async fn possible_submission_blocks_logical_recovery_even_after_join() {
    let mut p = Pair::new().await;
    let held = p.queue_reply().await;
    let id = p.node.route().0;
    p.node.start_send(held.id, id, deadline()).unwrap();
    p.node.inner.delivery.as_mut().unwrap().write = Box::pin(async {
        Err(crate::control::WriteFailure {
            error: "lost write".into(),
            submitted: true,
        })
    });
    assert!(
        matches!(next(&mut p.node).await, RouteEvent::Control(ControlEvent::WriteFailed { binding, .. }) if binding == id)
    );
    assert_eq!(
        next(&mut p.node).await,
        RouteEvent::Control(ControlEvent::Closed(id))
    );
    assert!(p.grant(deadline()).is_err());
    assert_eq!(p.node.pending().uncertain, [held.id]);
    assert_eq!(p.node.pending().actions, [held]);
    p.fm.close().await.unwrap();
    p.finish().await;
}

#[tokio::test]
async fn revoked_dial_joins_its_late_connection_before_another_grant() {
    let mut p = Pair::new().await;
    p.disconnect().await;
    for explicit in [true, false] {
        let id = p.grant(deadline()).unwrap();
        let (stream, _) = tokio::select! {
            biased;
            result = p.node.next_event() => panic!("completed without a handshake: {result:?}"),
            result = p.listener.accept() => result.unwrap(),
        };
        if explicit {
            p.node.revoke_fm(id, deadline()).unwrap();
        } else {
            p.authority.revoked.store(true, Ordering::SeqCst);
        }
        let (event, remote) = tokio::join!(
            next(&mut p.node),
            wire::accept(stream, Role::Fm, deadline())
        );
        assert_eq!(event, RouteEvent::Fenced(id));
        p.authority.revoked.store(false, Ordering::SeqCst);
        assert!(p.grant(deadline()).is_err());
        assert_eq!(
            next(&mut p.node).await,
            RouteEvent::Control(ControlEvent::Closed(id))
        );
        if let Ok(remote) = remote {
            remote.closed(deadline()).await.unwrap();
        }
    }
    p.finish().await;
}
