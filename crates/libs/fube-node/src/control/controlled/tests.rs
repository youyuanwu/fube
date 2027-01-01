use super::*;
use crate::control::{
    dispatch::ActionKind,
    ingress::{Placement, Profile},
    wire::{
        deadline,
        tests::{links, links_to},
    },
};
use fube_hosting::local::{Activation, Options};
use fube_ra_store::{Settings, Store};
use std::sync::Arc;
use tokio::time::timeout_at;

mod logical;

struct Fixture {
    owner: ControlledNode,
    local: Link,
    fm: Link,
    id: BindingId,
    store: Arc<Store>,
}

fn peer() -> NodeInstance {
    NodeInstance {
        id: [3; 16],
        instance: 1,
    }
}

impl Fixture {
    async fn new() -> Self {
        Self::with_authority(None).await
    }

    async fn with_authority(authority: Option<Arc<dyn ra::FmAuthority>>) -> Self {
        Self::with_options(authority, Options::new(std::env::temp_dir())).await
    }

    async fn with_options(authority: Option<Arc<dyn ra::FmAuthority>>, options: Options) -> Self {
        Self::with_store(authority, options, |store| store).await
    }

    async fn with_store(
        authority: Option<Arc<dyn ra::FmAuthority>>,
        options: Options,
        executor_store: impl FnOnce(Arc<Store>) -> Arc<dyn fube_ra_store::KeyValueStore>,
    ) -> Self {
        let (node, ingress, local, fm, store) =
            Self::unattached(authority, options, executor_store).await;
        let (owner, id) =
            ControlledNode::new(node, ingress, NodeDescription::default(), &local).unwrap();
        Self {
            owner,
            local,
            fm,
            id,
            store,
        }
    }

    async fn unattached(
        authority: Option<Arc<dyn ra::FmAuthority>>,
        options: Options,
        executor_store: impl FnOnce(Arc<Store>) -> Arc<dyn fube_ra_store::KeyValueStore>,
    ) -> (Node, Ingress, Link, Link, Arc<Store>) {
        let (local, fm) = links(false).await;
        let store = Arc::new(Store::memory(Settings::default()).await.unwrap());
        let node = Node::new_with_fm_authority(
            Activation::new(options).unwrap(),
            executor_store(store.clone()),
            ra::Admission {
                local_node: fm.remote().clone(),
                fm_source: local.remote().clone(),
                generation: local.generation().number,
                owner_ready: true,
                node_open: true,
                node_activated: true,
                fabric_upgrading: false,
            },
            ra::Settings::default(),
            authority.unwrap_or_else(|| Arc::new(local.remote().clone())),
        )
        .unwrap();
        node.bind_peer(peer()).unwrap();
        let ingress = Ingress::new(
            Profile::StatefulPeerIdle,
            true,
            PartitionId::default(),
            local.remote().clone(),
            Placement {
                node: fm.remote().clone(),
                replica: 1,
                incarnation: 1,
            },
            vec![Placement {
                node: peer(),
                replica: 2,
                incarnation: 1,
            }],
        )
        .unwrap();
        (node, ingress, local, fm, store)
    }

    async fn request(&self, sequence: i64) -> Incoming {
        self.fm
            .send(
                node_activate_request_message(
                    &NodeActivationRequest {
                        sequence,
                        from_fmm: false,
                    },
                    &self.fm.generation(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        self.local.receive(deadline()).await.unwrap().unwrap()
    }

    async fn queue_reply(&mut self) -> ActionId {
        let frame = self.request(42).await;
        assert!(matches!(
            self.owner.admit_fm(self.id, frame).unwrap(),
            Admission::Accepted
        ));
        let until = deadline();
        loop {
            self.owner.drive().unwrap();
            self.owner.collect(Instant::now()).unwrap();
            if let Some(offer) = self
                .owner
                .offers()
                .first()
                .filter(|_| !self.owner.pending().executing)
            {
                assert_eq!(offer.kind, ActionKind::NodeActivateReply);
                return offer.id;
            }
            assert!(Instant::now() < until);
            tokio::task::yield_now().await;
        }
    }

    async fn finish(mut self) {
        self.owner.begin_shutdown(deadline());
        self.local.close().await.unwrap();
        self.fm.close().await.unwrap();
        assert!(self.owner.terminate().unwrap());
        self.owner
            .close_executor(Duration::from_secs(3))
            .await
            .unwrap();
        assert!(self.store.close().await.unwrap().is_clean());
    }
}

async fn event(owner: &mut ControlledNode) -> ControlEvent {
    timeout_at(deadline(), owner.next_event())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn local_status_retains_lifetime_count_after_history_rollover() {
    let mut f = Fixture::new().await;
    for pid in 2..=35 {
        f.owner.node.record_test_replacement(pid);
    }
    let status = f.owner.local_status();
    assert_eq!(status.host_replacement_count, 34);
    assert!(status
        .host_replacements
        .iter()
        .map(|r| r.app_pid)
        .eq(4..=35));
    f.finish().await;
}

#[tokio::test]
async fn executor_timeout_after_shutdown_is_not_a_retryable_refusal() {
    use fube_ra_store as store;
    use std::sync::{mpsc, Mutex};

    // Hold the executor's final store reference until the close wait has expired.
    struct HoldRelease(Arc<Store>, Mutex<mpsc::Receiver<()>>);
    impl store::KeyValueStore for HoldRelease {
        fn submit(&self, request: store::Request) -> store::Result<store::Operation> {
            self.0.submit(request)
        }
        fn stats(&self) -> store::Stats {
            self.0.stats()
        }
        fn close(&self) -> store::StoreFuture<'_, store::CloseReport> {
            store::KeyValueStore::close(self.0.as_ref())
        }
    }
    impl Drop for HoldRelease {
        fn drop(&mut self) {
            let _ = self
                .1
                .get_mut()
                .unwrap()
                .recv_timeout(Duration::from_secs(5));
        }
    }
    let (release, wait) = mpsc::channel();
    let mut f = Fixture::with_store(None, Options::new(std::env::temp_dir()), |store| {
        Arc::new(HoldRelease(store, Mutex::new(wait)))
    })
    .await;
    assert!(f.owner.terminate().unwrap());
    assert!(f.owner.try_close_executor(Duration::ZERO).await.is_err());
    assert!(!f.owner.node.executor().consumer_lifetime().is_accepting());
    release.send(()).unwrap();
    f.finish().await;
}

#[tokio::test]
async fn collected_fm_evidence_preserves_fifo_and_compares_entire_typed_results() {
    use ra::Effect;
    let mut f = Fixture::new().await;
    let mut build = AddReplicaReply::default();
    build.replica.instance = 13;
    let mut config = ConfigurationReply::default();
    config.replicas.0 = vec![Replica::default(), build.replica.clone()];
    for (i, effect) in [
        Effect::ChangeConfiguration(Box::default()),
        Effect::AddReplicaReply(build.clone()),
        Effect::RemoveReplicaReply(build.clone()),
        Effect::DataLossReport(Box::default()),
        Effect::DoReconfigurationReply(config.clone()),
        Effect::AddReplicaReply(build.clone()),
    ]
    .into_iter()
    .enumerate()
    {
        f.owner.node.queue_test_response(i as u64, effect);
    }
    assert_eq!(f.owner.pending_fm_replies().count(), 0);
    f.owner.collect(Instant::now()).unwrap();
    let before = f.owner.pending();
    let replies: Vec<_> = f.owner.pending_fm_replies().collect();
    assert_eq!(replies.len(), 6);
    for (i, reply) in replies.iter().enumerate() {
        assert_eq!(reply.action(), before.actions[i]);
        assert_eq!(reply.action().operation, i as u64);
        assert_eq!(reply.entity(), [1; 16]);
        assert_eq!(reply.matches_add_replica(&build), matches!(i, 1 | 5));
        assert_eq!(reply.matches_remove_replica(&build), i == 2);
        assert_eq!(reply.matches_reconfiguration(&config), i == 4);
    }
    build.replica.instance += 1;
    assert!(!replies.iter().any(|r| r.matches_add_replica(&build)));
    assert!(!replies.iter().any(|r| r.matches_remove_replica(&build)));
    for change in [
        |c: &mut ConfigurationReply| c.error = -1,
        |c: &mut ConfigurationReply| c.unit.current.configuration += 1,
        |c: &mut ConfigurationReply| c.replicas.0[1].instance += 1,
        |c: &mut ConfigurationReply| c.replicas.0[1].current_role = NativeReplicaRole::Secondary,
        |c: &mut ConfigurationReply| c.replicas.0.swap(0, 1),
        |c: &mut ConfigurationReply| c.replicas.0[1].service_endpoint.push('x'),
        |c: &mut ConfigurationReply| c.replicas.0[1].last_lsn += 1,
    ] {
        let mut changed = config.clone();
        change(&mut changed);
        assert!(!replies.iter().any(|r| r.matches_reconfiguration(&changed)));
    }
    assert_eq!(f.owner.pending(), before);
    f.owner.advance(Instant::now()).unwrap();
    assert_eq!(
        f.owner.pending_fm_replies().next().unwrap().action(),
        before.actions[1]
    );
    f.finish().await;
}

#[tokio::test]
async fn revoked_fm_preserves_obsolete_head_until_native_revalidation_is_allowed() {
    let mut f = Fixture::new().await;
    f.owner
        .node
        .queue_test_response(1, ra::Effect::ChangeConfiguration(Box::default()));
    f.owner.collect(Instant::now()).unwrap();
    f.owner.revoke_fm(f.id, deadline()).unwrap();
    let before = f.owner.pending();
    f.owner.advance(Instant::now()).unwrap();
    assert_eq!(
        f.owner.pending_fm_replies().next().unwrap().action(),
        before.actions[0]
    );
    assert_eq!(f.owner.pending(), before);
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(f.id));
    f.finish().await;
}

#[tokio::test]
async fn held_fm_head_exposes_later_results_but_only_the_head_is_eligible() {
    let mut f = Fixture::new().await;
    let first = f.queue_reply().await;
    let next = f.request(43).await;
    assert!(matches!(
        f.owner.admit_fm(f.id, next).unwrap(),
        Admission::Accepted
    ));
    assert_eq!(f.owner.local_status().pending_commands, 1);
    assert!(!f
        .owner
        .try_close_executor(Duration::from_secs(1))
        .await
        .unwrap());
    let until = deadline();
    while f.owner.pending().executing {
        assert!(Instant::now() < until);
        f.owner.drive().unwrap();
        tokio::task::yield_now().await;
    }
    assert_eq!(f.owner.local_status().pending_commands, 0);
    assert_eq!(f.owner.pending().command_receipts, 1);
    assert_eq!(f.owner.pending().effect_receipts, 1);
    let ids = |owner: &ControlledNode| {
        owner
            .pending_fm_replies()
            .map(|r| r.action().id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&f.owner), [first]);
    f.owner.collect(Instant::now()).unwrap();
    let [head, second] = ids(&f.owner)[..] else {
        panic!("expected both collected replies")
    };
    assert_eq!(head, first);
    assert!(first < second);
    assert!(f.owner.start_send(second, f.id, until).is_err());
    f.owner.start_send(first, f.id, until).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Written(first));
    assert_eq!(ids(&f.owner), [second]);
    assert_eq!(f.owner.pending().effect_receipts, 0);
    f.finish().await;
}

fn missing_get_lsn(local: &NodeInstance) -> GetLsn {
    let mut request = GetLsn::default();
    request.unit.target = 2;
    request.unit.minimum = 1;
    request.unit.current.configuration = 12;
    request.service.stateful = true;
    request.service.partitions = 1;
    request.service.target = 2;
    request.service.minimum = 1;
    request.replica.node = local.clone();
    request.replica.id = 1;
    request.replica.instance = 1;
    request
}

#[tokio::test]
async fn missing_get_lsn_uses_bound_peer_without_creating_a_local_replica() {
    let mut options = Options::new(std::env::temp_dir());
    options.profile = fube_hosting::local::Profile::VolatileStatefulLifecycle;
    let mut f = Fixture::with_options(None, options).await;
    let (link, remote) = links_to(true, peer()).await;
    let binding = f.owner.register_peer(&peer(), link.clone()).unwrap();
    let request = missing_get_lsn(f.fm.remote());
    remote
        .send(get_lsn_message(&request, &remote.generation()).unwrap())
        .await
        .unwrap();
    let input = link.receive(deadline()).await.unwrap().unwrap();
    assert!(matches!(
        f.owner.admit_peer(binding, input).unwrap(),
        Admission::Accepted
    ));
    let until = deadline();
    let action = loop {
        f.owner.drive().unwrap();
        f.owner.collect(Instant::now()).unwrap();
        if let Some(offer) = f
            .owner
            .offers()
            .first()
            .filter(|_| !f.owner.pending().executing)
        {
            assert_eq!(offer.kind, ActionKind::GetLsnReply);
            break offer.id;
        }
        assert!(f.owner.peer_command_error().is_none());
        assert!(Instant::now() < until);
        tokio::task::yield_now().await;
    };
    assert!(f.owner.snapshot().committed.is_none());
    assert!(f.owner.start_send(action, f.id, until).is_err());
    f.owner.start_send(action, binding, until).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Written(action));
    let frame = remote.receive(deadline()).await.unwrap().unwrap();
    let (reply, generation) = decode_get_lsn_reply(&frame.message).unwrap();
    assert_eq!(generation, link.generation());
    assert_eq!(reply.replica.unit, request.unit);
    assert_eq!(reply.replica.replica, request.replica);
    assert_eq!(reply.replica.error, GET_LSN_NOT_FOUND);
    assert_eq!(reply.deactivation, ReplicaDeactivationInfo::default());
    f.owner.retire_peer_link(binding, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(binding));
    remote.close().await.unwrap();
    f.finish().await;
}

#[tokio::test]
async fn peer_registration_checks_physical_source_and_fences_reused_addresses() {
    let mut f = Fixture::new().await;
    let (first, remote) = links_to(true, peer()).await;
    let (second, other) = links_to(true, peer()).await;
    let old = f.owner.register_peer(&peer(), first.clone()).unwrap();
    assert!(f.owner.register_peer(&peer(), second.clone()).is_err());
    let message = get_lsn_reply_message(&GetLsnReply::default(), &remote.generation()).unwrap();
    remote.send(message).await.unwrap();
    let held = first.receive(deadline()).await.unwrap().unwrap();
    f.owner.retire_peer_link(old, deadline()).unwrap();
    assert!(f.owner.register_peer(&peer(), second.clone()).is_err());
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(old));
    let current = f.owner.register_peer(&peer(), second.clone()).unwrap();
    assert_ne!(current, old);
    assert!(
        matches!(f.owner.admit_peer(current, held), Err(error) if error.contains("foreign Channel"))
    );
    assert!(f.owner.retire_peer_link(old, deadline()).is_err());
    let mut successor = peer();
    successor.instance += 1;
    let placement = Placement {
        node: successor.clone(),
        replica: 3,
        incarnation: 2,
    };
    assert_eq!(
        f.owner
            .replace_peer_after_fencing(&peer(), placement.clone()),
        Err(PeerReplacementError::Busy)
    );
    f.owner.retire_peer_link(current, deadline()).unwrap();
    assert_eq!(
        f.owner
            .replace_peer_after_fencing(&peer(), placement.clone()),
        Err(PeerReplacementError::Busy)
    );
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(current));
    f.owner
        .replace_peer_after_fencing(&peer(), placement)
        .unwrap();
    let (fresh, new_remote) = links_to(true, successor.clone()).await;
    let id = f.owner.register_peer(&successor, fresh).unwrap();
    f.owner.retire_peer_link(id, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(id));
    for link in [remote, other, new_remote] {
        link.close().await.unwrap();
    }
    f.finish().await;
}

#[tokio::test]
async fn peer_replacement_preserves_refusals_and_exhausts_only_on_success() {
    use PeerReplacementError::*;

    let mut f = Fixture::new().await;
    let mut old = peer();
    let mut next = Placement {
        node: old.clone(),
        replica: 2,
        incarnation: 1,
    };
    assert!(matches!(
        f.owner.replace_peer_after_fencing(&old, next.clone()),
        Err(InvalidPlacement(_))
    ));
    next.replica += 1;
    next.incarnation += 1;
    assert!(matches!(
        f.owner.replace_peer_after_fencing(&old, next.clone()),
        Err(Rejected(ra::Failure::Admission(_)))
    ));

    for _ in 0..64 {
        next.node.instance += 1;
        f.owner
            .replace_peer_after_fencing(&old, next.clone())
            .unwrap();
        old = next.node.clone();
        next.replica += 1;
        next.incarnation += 1;
    }
    next.node.instance += 1;
    assert_eq!(
        f.owner.replace_peer_after_fencing(&old, next),
        Err(RetiredPeerLimit)
    );
    let (link, remote) = links_to(true, old.clone()).await;
    let binding = f.owner.register_peer(&old, link).unwrap();
    f.owner.retire_peer_link(binding, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(binding));
    remote.close().await.unwrap();
    f.finish().await;
}

#[tokio::test]
async fn peer_replacement_during_fm_handover_is_not_retryable_capacity() {
    let mut f = Fixture::new().await;
    f.owner.begin_fm_drain(f.id, deadline()).unwrap();
    let next = Placement {
        node: NodeInstance {
            instance: 2,
            ..peer()
        },
        replica: 3,
        incarnation: 2,
    };
    assert_eq!(
        f.owner.replace_peer_after_fencing(&peer(), next),
        Err(PeerReplacementError::NotActive)
    );
    f.finish().await;
}

#[tokio::test]
async fn failed_fm_write_cannot_be_reoffered_or_rebound() {
    let mut f = Fixture::new().await;
    let id = f.queue_reply().await;
    f.owner.start_send(id, f.id, deadline()).unwrap();
    // Stand in for a driver reporting transport loss after possible submission.
    f.owner.delivery.as_mut().unwrap().write = Box::pin(async {
        Err(crate::control::WriteFailure {
            error: "lost write".into(),
            submitted: true,
        })
    });
    assert!(
        matches!(event(&mut f.owner).await, ControlEvent::WriteFailed { action, .. } if action == id)
    );
    assert_eq!(f.owner.pending().uncertain, [id]);
    assert_eq!(f.owner.pending_fm_replies().next().unwrap().action().id, id);
    assert!(f.owner.offers().is_empty());
    f.owner.revoke_fm(f.id, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(f.id));
    assert!(f
        .owner
        .prepare_fm_rebind(f.id, f.owner.fm_session())
        .is_err());
    f.finish().await;
}

#[tokio::test]
async fn expiry_before_first_poll_releases_only_the_claim() {
    let mut f = Fixture::new().await;
    let id = f.queue_reply().await;
    let until = Instant::now() + Duration::from_millis(20);
    f.owner.start_send(id, f.id, until).unwrap();
    tokio::time::sleep_until(until).await;
    assert_eq!(event(&mut f.owner).await, ControlEvent::NotSubmitted(id));
    assert!(f.owner.pending().uncertain.is_empty());
    assert_eq!(f.owner.offers()[0].id, id);
    f.owner.start_send(id, f.id, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Written(id));
    f.finish().await;
}

#[tokio::test]
async fn revocation_during_connection_invalidates_the_drain_permit() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Grant(AtomicBool);
    impl ra::FmAuthority for Grant {
        fn source(&self) -> NodeInstance {
            NodeInstance {
                id: [2; 16],
                instance: 20,
            }
        }
        fn admit(
            &self,
            source: &NodeInstance,
            _: &GenerationHeader,
            _: ra::FmMessage,
            _: &ra::GenerationState,
        ) -> ra::Result<()> {
            if source == &self.source() || self.0.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err(ra::Failure::Admission("revoked"))
            }
        }
    }
    let grant = Arc::new(Grant(AtomicBool::new(true)));
    let mut f = Fixture::with_authority(Some(grant.clone())).await;
    let mut target = f.owner.fm_session();
    target.source.instance += 1;
    target.generation.generation += 1;
    f.owner.revoke_fm(f.id, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(f.id));
    let permit = f.owner.prepare_fm_rebind(f.id, target.clone()).unwrap();
    let (candidate, remote) = links_to(false, target.source.clone()).await;
    candidate.advance_generation(&GenerationHeader {
        number: target.generation.clone(),
        for_fm_replica: false,
    });
    grant.0.store(false, Ordering::SeqCst);
    assert!(f
        .owner
        .rebind_fm(permit, candidate.clone())
        .unwrap_err()
        .contains("revoked"));
    assert_eq!(f.owner.fm_session().source, *f.local.remote());
    assert!(f.owner.prepare_fm_rebind(f.id, target.clone()).is_err());
    grant.0.store(true, Ordering::SeqCst);
    let fresh = f.owner.prepare_fm_rebind(f.id, target).unwrap();
    let rebound = f.owner.rebind_fm(fresh, candidate.clone()).unwrap();
    assert_ne!(rebound, f.id);
    assert!(f.owner.activate_fm(rebound).is_err());
    candidate.close().await.unwrap();
    remote.close().await.unwrap();
    f.finish().await;
}

#[tokio::test]
async fn cancelled_permit_cannot_consume_a_later_preparation() {
    let mut f = Fixture::new().await;
    let target = f.owner.fm_session();
    f.owner.revoke_fm(f.id, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(f.id));
    let abandoned = f.owner.prepare_fm_rebind(f.id, target.clone()).unwrap();
    f.owner.cancel_fm_rebind(f.id).unwrap();
    let current = f.owner.prepare_fm_rebind(f.id, target).unwrap();
    let (link, remote) = links(false).await;
    assert!(f.owner.rebind_fm(abandoned, link.clone()).is_err());
    let id = f.owner.rebind_fm(current, link.clone()).unwrap();
    f.owner.activate_fm(id).unwrap();
    link.close().await.unwrap();
    remote.close().await.unwrap();
    f.finish().await;
}

#[tokio::test]
async fn wire_deadlines_and_encode_failures_precede_possible_submission() {
    let mut f = Fixture::new().await;
    let id = f.queue_reply().await;
    let (link, remote) = links_to(true, peer()).await;
    let effect = ra::Effect::PeerCreateReplica {
        target: peer(),
        body: Box::default(),
    };
    let peer_send = Attempt::peer(
        id,
        &effect,
        &link,
        &peer(),
        link.generation(),
        Instant::now(),
    )
    .unwrap();
    let fm_send = Attempt::fm(
        id,
        f.owner
            .core
            .claim(&f.owner.node, id, Instant::now())
            .unwrap(),
        &f.local,
        Instant::now(),
    )
    .unwrap();
    for send in [fm_send, peer_send] {
        let failure = send.write.into_inner().await.unwrap_err();
        assert!(failure.error.contains("Timeout"), "{}", failure.error);
        assert!(!failure.submitted);
    }
    f.owner.start_send(id, f.id, deadline()).unwrap();
    let oversized = ra::Effect::NodeUpdateServiceReply(NodeUpdateServiceReply {
        service: "x".repeat(crate::control::MAX_BODY_BYTES),
        ..Default::default()
    });
    f.owner.delivery.as_mut().unwrap().write = Attempt::fm(id, &oversized, &f.local, deadline())
        .unwrap()
        .write
        .into_inner();
    assert!(f
        .owner
        .next_event()
        .await
        .unwrap_err()
        .contains("ResourceLimit"));
    assert!(f.owner.pending().uncertain.is_empty());
    assert_eq!(f.owner.offers()[0].id, id);
    f.owner.start_send(id, f.id, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Written(id));
    link.close().await.unwrap();
    remote.close().await.unwrap();
    f.finish().await;
}

#[tokio::test]
async fn drain_sends_only_the_original_reply_and_waiter_cancellation_preserves_it() {
    let mut f = Fixture::new().await;
    let action = f.queue_reply().await;
    let (link, remote) = links_to(true, peer()).await;
    let peer_id = f.owner.register_peer(&peer(), link).unwrap();
    f.owner.begin_fm_drain(f.id, deadline()).unwrap();
    let new_intent = f.request(43).await;
    assert!(f.owner.admit_fm(f.id, new_intent).is_err());
    assert!(f.owner.start_send(action, peer_id, deadline()).is_err());
    assert!(f.owner.start_send(action, f.id, Instant::now()).is_err());
    assert_eq!(f.owner.offers()[0].id, action);
    f.owner.start_send(action, f.id, deadline()).unwrap();
    assert!(f.owner.start_send(action, f.id, deadline()).is_err());
    tokio::select! {
        biased;
        result = f.owner.next_event() => panic!("write unexpectedly settled: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    assert_eq!(f.owner.pending().in_flight, Some(action));
    assert_eq!(
        f.owner.pending_fm_replies().next().unwrap().action().id,
        action
    );
    assert_eq!(event(&mut f.owner).await, ControlEvent::Written(action));
    assert!(f.owner.pending_fm_replies().next().is_none());
    let reply = f.fm.receive(deadline()).await.unwrap().unwrap();
    assert_eq!(
        decode_node_activate_reply(&reply.message)
            .unwrap()
            .0
            .sequence,
        42
    );
    assert!(f.owner.pending().drained);
    assert!(f.owner.start_send(action, f.id, deadline()).is_err());
    f.owner.retire_peer_link(peer_id, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(peer_id));
    remote.close().await.unwrap();
    f.finish().await;
}

#[tokio::test]
async fn closed_binding_and_pending_work_are_independent_rebind_barriers() {
    let mut f = Fixture::new().await;
    let target = f.owner.fm_session();
    let action = f.queue_reply().await;
    f.owner.revoke_fm(f.id, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(f.id));
    assert!(f.owner.prepare_fm_rebind(f.id, target).is_err());
    assert_eq!(f.owner.pending().actions[0].id, action);
    assert!(f.owner.offers().is_empty());
    f.finish().await;
}

#[tokio::test]
async fn reconnect_requires_owned_join_and_explicit_activation() {
    let mut f = Fixture::new().await;
    let target = f.owner.fm_session();
    let stale = f.request(10).await;
    f.owner.revoke_fm(f.id, deadline()).unwrap();
    assert!(!f.local.is_live());
    assert!(f.owner.prepare_fm_rebind(f.id, target.clone()).is_err());
    assert_eq!(event(&mut f.owner).await, ControlEvent::Closed(f.id));
    let permit = f.owner.prepare_fm_rebind(f.id, target).unwrap();
    let (next, remote) = links(false).await;
    let id = f.owner.rebind_fm(permit, next.clone()).unwrap();
    assert_ne!(id, f.id);
    assert!(f.owner.admit_fm(id, stale).is_err());
    assert!(f.owner.activate_fm(f.id).is_err());
    f.fm.close().await.unwrap();
    f.local = next;
    f.fm = remote;
    let premature = f.request(11).await;
    assert!(f.owner.admit_fm(id, premature).is_err());
    f.owner.activate_fm(id).unwrap();
    let foreign = f.request(12).await;
    assert!(f.owner.admit_fm(f.id, foreign).is_err());
    f.id = id;
    let action = f.queue_reply().await;
    f.owner.start_send(action, id, deadline()).unwrap();
    assert_eq!(event(&mut f.owner).await, ControlEvent::Written(action));
    f.finish().await;
}

#[tokio::test]
async fn fm_pressure_counts_hidden_receipts_and_retains_the_original_until_a_send() {
    let mut f = Fixture::new().await;
    for sequence in 1..=30 {
        let frame = f.request(sequence).await;
        assert!(matches!(
            f.owner.admit_fm(f.id, frame).unwrap(),
            Admission::Accepted
        ));
    }
    let frame = f.request(31).await;
    let Admission::Retained(frame) = f.owner.admit_fm(f.id, frame).unwrap() else {
        panic!("command accepted without capacity");
    };
    let until = deadline();
    while f.owner.pending().executing {
        assert!(Instant::now() < until);
        f.owner.drive().unwrap();
        tokio::task::yield_now().await;
    }
    assert_eq!(f.owner.pending().effect_receipts, 30);
    let Admission::Retained(frame) = f.owner.admit_fm(f.id, *frame).unwrap() else {
        panic!("uncollected results did not retain their slots");
    };
    f.owner.collect(Instant::now()).unwrap();
    let Admission::Retained(frame) = f.owner.admit_fm(f.id, *frame).unwrap() else {
        panic!("collection released unsent results");
    };
    let mut retained = Some(frame);
    for sequence in 1..=31 {
        loop {
            assert!(Instant::now() < until);
            f.owner.drive().unwrap();
            f.owner.collect(Instant::now()).unwrap();
            if let Some(offer) = f.owner.offers().first() {
                f.owner.start_send(offer.id, f.id, until).unwrap();
                assert_eq!(event(&mut f.owner).await, ControlEvent::Written(offer.id));
                let reply = f.fm.receive(until).await.unwrap().unwrap();
                assert_eq!(
                    decode_node_activate_reply(&reply.message)
                        .unwrap()
                        .0
                        .sequence,
                    sequence
                );
                if let Some(frame) = retained.take() {
                    assert!(matches!(
                        f.owner.admit_fm(f.id, *frame).unwrap(),
                        Admission::Accepted
                    ));
                }
                break;
            }
            tokio::task::yield_now().await;
        }
    }
    while !f.owner.pending().drained {
        assert!(Instant::now() < until);
        f.owner.drive().unwrap();
        f.owner.collect(Instant::now()).unwrap();
        tokio::task::yield_now().await;
    }
    f.finish().await;
}

#[tokio::test]
async fn proposal_decision_precedes_update_and_upload_completes_independently() {
    let mut f = Fixture::new().await;
    for sequence in 1..=30 {
        f.owner.node.queue_test_response(
            sequence as u64,
            ra::Effect::NodeActivateReply(NodeActivationReply { sequence }),
        );
    }
    f.owner.collect(Instant::now()).unwrap();
    let held = f.owner.pending();
    assert!(!held.drained);
    let mut header = f.local.generation();
    header.number.generation += 1;
    let fm = f.fm.clone();
    let proposed = header.clone();
    let request = tokio::spawn(async move { fm.generation_proposal(&proposed).await });
    let mut proposal = f.local.receive(deadline()).await.unwrap().unwrap();
    proposal.message = generation_update_message(&GenerationUpdate::default(), &header).unwrap();
    assert_eq!(
        proposal.bootstrap_method(),
        Some(wire::BootstrapMethod::GenerationProposal)
    );
    assert!(!proposal.is_generation_update());
    assert!(matches!(
        f.owner.admit_fm(f.id, proposal).unwrap(),
        Admission::Accepted
    ));
    f.fm.send(generation_update_message(&GenerationUpdate::default(), &header).unwrap())
        .await
        .unwrap();
    let mut update = f.local.receive(deadline()).await.unwrap().unwrap();
    update.message = generation_proposal_message(&header).unwrap();
    assert!(update.is_generation_update());
    assert_eq!(update.bootstrap_method(), None);
    let Admission::Retained(update) = f.owner.admit_fm(f.id, update).unwrap() else {
        panic!("update overtook proposal");
    };
    assert_eq!(event(&mut f.owner).await, ControlEvent::ProposalApplied);
    assert_eq!(f.owner.generation_state().proposed, header.number);
    assert!(matches!(
        f.owner.admit_fm(f.id, *update).unwrap(),
        Admission::Accepted
    ));
    assert_eq!(f.owner.generation_state().receive, header.number);
    assert_ne!(f.owner.generation_state().send, header.number);
    assert_eq!(event(&mut f.owner).await, ControlEvent::GenerationReply);
    assert_eq!(request.await.unwrap().unwrap().current, header.number);
    f.owner.advance(Instant::now()).unwrap();
    assert_eq!(f.owner.pending().uploads, 1);
    let (completed, ()) = tokio::join!(event(&mut f.owner), async {
        let mut upload = f.fm.receive(deadline()).await.unwrap().unwrap();
        upload
            .reply
            .take()
            .unwrap()
            .lfum_upload(&f.fm, |body| {
                assert_eq!(body.generation, header.number);
                Ok(header.clone())
            })
            .await
            .unwrap();
    });
    assert!(matches!(completed, ControlEvent::Upload(_)));
    assert_eq!(f.owner.generation_state().send, header.number);
    assert_eq!(f.owner.pending(), held);
    f.finish().await;
}
