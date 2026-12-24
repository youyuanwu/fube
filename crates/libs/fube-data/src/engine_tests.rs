// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
//
// Rust-only Fabric TCP source-contract fixtures; not native interoperability.

use super::*;
use crate as data_contract;
use crate::wire::WireOperation;
use crate::Operation;
#[path = "engine_disposal_tests.rs"]
mod disposal_tests;
#[path = "engine_transport_tests.rs"]
mod transport_tests;
#[path = "../tests/support/upper_log.rs"]
pub(super) mod upper_log;
async fn abort_owned(engine: &Arc<Engine>) {
    if engine
        .disposal_done
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(DisposalReceipt::is_complete)
    {
        return;
    }
    if engine.snapshot().closed {
        engine.close(cancel()).await.unwrap();
        return;
    }
    let execution = engine.shared.execution.clone();
    let owner = engine.clone();
    // Abort is a lifecycle call, not destructor cleanup.
    let permit = timeout(std::time::Duration::from_secs(5), async {
        loop {
            match execution.reserve(
                CallLane::Native,
                CallOrigin::default(),
                std::time::Duration::from_secs(30),
                false,
            ) {
                Ok(permit) => break permit,
                // User disposal can precede task-ticket reaping. No call or
                // application capture has been admitted at this point.
                Err(Error::ResourceLimit("execution scheduled tasks")) => {
                    tokio::task::yield_now().await;
                }
                Err(error) => panic!("Abort admission failed: {error}"),
            }
        }
    })
    .await
    .expect("disposed callback task reaped before Abort admission");
    permit
        .run_owned(move || {
            owner.abort();
            Ok(())
        })
        .await
        .unwrap();
    if engine.owns_execution {
        execution.finish_standalone().await.unwrap();
    }
}
use crate::{MemoryProvider, Mutation};
use std::sync::atomic::{AtomicI64, AtomicUsize};
use uuid::Uuid;

const EPOCH: Epoch = Epoch {
    data_loss_number: 1,
    configuration_number: 0x1_0000_0000,
};
const NEXT_EPOCH: Epoch = Epoch {
    data_loss_number: 1,
    configuration_number: 0x2_0000_0000,
};

async fn replay_deadline(
    observed: &mut broadcast::Receiver<crate::extensions::ReplicationEvent>,
) -> (std::time::Instant, std::time::Instant) {
    let event = timeout(std::time::Duration::from_secs(5), observed.recv())
        .await
        .expect("replay publication completed")
        .unwrap();
    match event {
        crate::extensions::ReplicationEvent::ReplayRetryScheduled {
            sequence_number,
            published_at,
            retry_at,
        } => {
            assert_eq!(sequence_number, 1);
            (published_at, retry_at)
        }
    }
}

#[tokio::test]
async fn promoted_prefix_without_retained_suffix_accepts_bounded_existing_peer_receipt() {
    let partition = Uuid::new_v4();
    let primary = engine(
        partition,
        1,
        Arc::new(Provider {
            last: AtomicI64::new(20),
            ..Provider::default()
        }),
    );
    primary
        .change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    let (transport, _incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let remote = endpoint(&transport, partition, 2);
    transport.register_peer(&primary.endpoint()).unwrap();
    let peer = ReplicaInformation {
        replica_id: 2,
        incarnation: 1,
        up: true,
        ready: true,
        address: remote.to_string(),
        progress: ReplicationProgress { first: 0, last: 20 },
        must_catch_up: false,
    };
    let cc = configuration(vec![peer], true, 2);
    primary
        .update_current_configuration(cc.clone(), cancel())
        .await
        .unwrap();
    until(|| primary.snapshot().peers.len() == 1).await;
    assert_eq!(primary.snapshot().progress.completed, 20);
    assert_eq!(
        primary.snapshot().peers[0].maximum_sent,
        20,
        "the reconciled prefix bounds receipts even when no retained operation needs resending"
    );
    raw_send(
        &transport,
        &remote,
        &primary,
        Body::Ack {
            received: 20,
            applied: 20,
            copy_received: -1,
            copy_applied: -1,
            error: 0,
        },
    );
    until(|| primary.snapshot().peers[0].applied == 20).await;
    primary
        .wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    raw_send(
        &transport,
        &remote,
        &primary,
        Body::Ack {
            received: 21,
            applied: 21,
            copy_received: -1,
            copy_applied: -1,
            error: 0,
        },
    );
    tokio::time::sleep(Settings::default().retry * 2).await;
    assert_eq!(primary.snapshot().peers[0].applied, 20);
    assert_eq!(primary.snapshot().progress.assigned, 20);
    primary
        .change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    primary
        .change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    let mut next = cc;
    next.epoch = NEXT_EPOCH;
    primary
        .update_current_configuration(next, cancel())
        .await
        .unwrap();
    until(|| {
        let snapshot = primary.snapshot();
        snapshot.role == ReplicaRole::Primary
            && snapshot.epoch == Some(NEXT_EPOCH)
            && snapshot.peers.len() == 1
            && snapshot.peers[0].configured
    })
    .await;
    assert_eq!(
        primary.snapshot().peers[0].maximum_sent,
        20,
        "retained peer promotion needs the same reconciled prefix bound"
    );
    raw_send(
        &transport,
        &remote,
        &primary,
        Body::Ack {
            received: 20,
            applied: 20,
            copy_received: -1,
            copy_applied: -1,
            error: 0,
        },
    );
    until(|| primary.snapshot().peers[0].applied == 20).await;
    primary
        .wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    abort_owned(&primary).await;
    transport.shutdown();
}

#[tokio::test]
async fn duplicate_open_does_not_replace_the_bound_endpoint() {
    let node = engine(Uuid::new_v4(), 1, Arc::new(Provider::default()));
    let published = node.endpoint().to_string();
    assert_eq!(
        node.open(cancel()).await.unwrap_err().kind(),
        fube_core::ErrorKind::InvalidState
    );
    // Native ReplicaInformation first finds the actor-incarnation ';', then
    // requires another ';' delimiting the transport ID (which may be empty).
    let first = published.find(';').unwrap();
    let second = published[first + 1..].find(';').unwrap() + first + 1;
    assert_eq!(second, published.len() - 1);
    assert_eq!(published.parse::<Endpoint>().unwrap(), node.endpoint());
    assert_eq!(node.endpoint().transport_id.as_deref(), Some(""));
    node.close(cancel()).await.unwrap();
}

#[tokio::test]
async fn rejected_role_changes_preserve_primary_state_and_do_not_invoke_the_provider() {
    let provider = Arc::new(Provider::default());
    let node = engine(Uuid::new_v4(), 1, provider.clone());
    node.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    node.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    let before = node.snapshot();
    for role in [ReplicaRole::IdleSecondary, ReplicaRole::Primary] {
        let error = node
            .change_role(NEXT_EPOCH, role, cancel())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), fube_core::ErrorKind::InvalidState);
        let after = node.snapshot();
        assert_eq!(after.role, ReplicaRole::Primary);
        assert_eq!(after.epoch, before.epoch);
        assert_eq!(after.progress, before.progress);
        assert!(after.ready);
    }
    assert_eq!(*provider.epochs.lock().unwrap(), [(EPOCH, 0)]);
    node.update_epoch(NEXT_EPOCH, cancel()).await.unwrap();
    assert_eq!(node.snapshot().epoch, Some(NEXT_EPOCH));
    node.close(cancel()).await.unwrap();
}

#[tokio::test]
async fn removing_secondary_cancels_copy_or_replication_without_acking_or_faulting() {
    for copying in [true, false] {
        let provider = Arc::new(Provider::default());
        let (node, network, primary, _incoming) = if copying {
            raw_secondary_started(provider, 1).await
        } else {
            initialized_raw_secondary(provider).await
        };
        let (stream, body) = if copying {
            (
                node.copy_stream(),
                copy_item(EPOCH, 1, vec![vec![1]], false),
            )
        } else {
            (node.replication_stream(), replication(EPOCH, EPOCH, 1, 1))
        };
        let held = retry_raw_operation(&node, &network, &primary, body, stream.clone()).await;
        node.change_role(NEXT_EPOCH, ReplicaRole::None, cancel())
            .await
            .unwrap();
        let retired = node.snapshot();
        assert_eq!(retired.role, ReplicaRole::None);
        assert!(retired.fault.is_none());
        assert_eq!(retired.progress.applied, 0);
        assert_eq!(retired.dispatched_unacknowledged, 0);
        assert!(node.secondary_streams().is_err());
        assert!(stream.next(cancel()).await.unwrap().is_none());
        assert!(matches!(held.acknowledge(), Err(Error::Closed)));
        drop(held);
        assert_eq!(node.snapshot().owned_operations, 0);
        node.close(cancel()).await.unwrap();
        network.shutdown_checked().unwrap();
    }
}

#[cfg(feature = "qualification")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qualification_packets_do_not_assign_change_membership_or_apply_obsolete_traffic() {
    let partition = Uuid::new_v4();
    let pp = Arc::new(Provider::default());
    let sp = Arc::new(Provider::default());
    let primary = engine(partition, 1, pp.clone());
    let secondary = engine(partition, 2, sp.clone());
    let bounded_unknown = "x".repeat(32);
    for kind in ["arbitrary", bounded_unknown.as_str()] {
        assert!(matches!(
            primary.qualification_probe(kind, None).await,
            Err(Error::Closed)
        ));
    }
    assert!(matches!(
        primary.qualification_probe(&"x".repeat(33), None).await,
        Err(Error::InvalidInput("probe kind bound"))
    ));
    primary
        .change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    primary
        .update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    assert!(matches!(
        primary.qualification_probe("arbitrary", None).await,
        Err(Error::InvalidInput(
            "probe requires native-selected live peer"
        ))
    ));
    secondary
        .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    primary
        .build_replica(descriptor(&secondary), cancel())
        .await
        .unwrap();
    secondary
        .change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    let mut member = descriptor(&secondary);
    member.ready = true;
    primary
        .update_current_configuration(configuration(vec![member], true, 2), cancel())
        .await
        .unwrap();
    let before = primary.snapshot();
    for kind in ["stale_epoch", "wrong_sender", "wrong_target"] {
        let receipt = primary.qualification_probe(kind, Some(2)).await.unwrap();
        assert_eq!(receipt["kind"], kind);
        assert_eq!(receipt["admission_only"], false);
        assert_eq!(
            receipt["delivery"]["classification"],
            "complete_local_socket_acceptance"
        );
        assert!(receipt["delivery"]["session"].as_u64().unwrap() > 0);
        assert!(!receipt["delivery"]["frame_hex"]
            .as_str()
            .unwrap()
            .is_empty());
    }
    for kind in ["stale_copy_ack", "wrong_sender", "wrong_target"] {
        let receipt = secondary.qualification_probe(kind, Some(1)).await.unwrap();
        assert_eq!(receipt["kind"], kind);
        assert_eq!(receipt["qualification_only"], true);
    }
    for (node, kind) in [
        (&primary, "arbitrary"),
        (&primary, bounded_unknown.as_str()),
        (&primary, "stale_copy_ack"),
        (&secondary, "stale_epoch"),
    ] {
        assert!(matches!(
            node.qualification_probe(kind, None).await,
            Err(Error::InvalidInput("unsupported role/probe kind"))
        ));
    }
    for kind in ["arbitrary", "stale_epoch"] {
        assert!(matches!(
            primary.qualification_probe(kind, Some(99)).await,
            Err(Error::InvalidInput(
                "probe requires native-selected live peer"
            ))
        ));
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(primary.snapshot().progress, before.progress);
    assert_eq!(primary.snapshot().peers.len(), before.peers.len());
    assert_eq!(secondary.snapshot().progress.received, 0);
    assert!(primary.snapshot().fault.is_none());
    assert!(secondary.snapshot().fault.is_none());
    let mut write = primary
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    assert_eq!(write.sequence, 1);
    pp.last.store(1, Ordering::Release);
    let operation = secondary
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.sequence, 1);
    sp.last.store(1, Ordering::Release);
    operation.acknowledge().unwrap();
    drop(operation);
    assert_eq!(write.wait(cancel()).await.unwrap(), 1);
    abort_owned(&primary).await;
    abort_owned(&secondary).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn successful_idle_build_retains_continuing_writes_until_cc_adoption() {
    let partition = Uuid::new_v4();
    let provider = Arc::new(SnapshotProvider::default());
    let primary = engine(partition, 1, provider.clone());
    let target_provider = Arc::new(Provider::default());
    let target = engine(partition, 2, target_provider.clone());
    primary
        .change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    primary
        .update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    target
        .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    let completed_build = cancel();
    primary
        .build_replica(descriptor(&target), completed_build.clone())
        .await
        .unwrap();
    // RAP retires a completed invocation's cancellation scope independently of
    // the established idle/configured session's lifetime.
    completed_build.cancel();
    tokio::time::sleep(Settings::default().retry * 2).await;
    assert!(!primary.snapshot().peers[0].cleanup_required);
    let started = std::time::Instant::now();
    let written_before = primary.transport.diagnostics()["events"]["written_data"][0]
        .as_u64()
        .unwrap_or(0);
    for sequence in 1..=100 {
        let mut accepted = primary
            .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
            .await
            .unwrap();
        provider.record(accepted.sequence);
        assert_eq!(accepted.wait(cancel()).await.unwrap(), sequence);
        let operation = timeout(
            std::time::Duration::from_secs(2),
            target.replication_stream().next(cancel()),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "idle handoff stalled at {sequence}: primary={:?}; target={:?}; pnet={}; tnet={}",
                primary.snapshot(),
                target.snapshot(),
                primary.transport.diagnostics(),
                target.transport.diagnostics()
            )
        })
        .unwrap()
        .unwrap();
        assert_eq!(operation.sequence, sequence);
        if sequence == 1 {
            until(|| target.snapshot().progress.received == sequence).await;
            assert_eq!(
                target.progress().unwrap(),
                ReplicationProgress { first: 0, last: 1 },
                "receive is not completed replay capability"
            );
        }
        let progress = primary.snapshot();
        assert!(progress.progress.first_retained <= sequence, "{progress:?}");
        assert!(!progress.peers[0].cleanup_required);
        target_provider.last.store(sequence, Ordering::Release);
        operation.acknowledge().unwrap();
        drop(operation);
        until(|| primary.snapshot().peers[0].applied == sequence).await;
        assert_eq!(
            primary.progress().unwrap(),
            ReplicationProgress {
                first: 0,
                last: sequence
            },
            "released committed history is not available replay data"
        );
    }
    let written_after = primary.transport.diagnostics()["events"]["written_data"][0]
        .as_u64()
        .unwrap_or(0);
    // At most one outstanding operation here. Legitimate timer retries scale
    // with elapsed time, not with the count of duplicate cumulative receipts.
    let retry_allowance =
        8 * (1 + started.elapsed().as_millis() / Settings::default().retry.as_millis());
    assert!(
        (written_after - written_before) as u128 <= 100 + retry_allowance,
        "duplicate receipts amplified data: {}",
        primary.transport.diagnostics()
    );
    let mut member = descriptor(&target);
    member.ready = true;
    target
        .change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    primary
        .update_current_configuration(configuration(vec![member], true, 2), cancel())
        .await
        .unwrap();
    primary
        .wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    abort_owned(&primary).await;
    abort_owned(&target).await;
}

struct SnapshotProvider {
    last: AtomicI64,
    history: Mutex<BTreeMap<i64, u64>>,
    snapshots: AtomicBool,
    requested: Mutex<Vec<i64>>,
    eos: Arc<Semaphore>,
}

impl Default for SnapshotProvider {
    fn default() -> Self {
        Self {
            last: AtomicI64::new(0),
            history: Mutex::new(BTreeMap::new()),
            snapshots: AtomicBool::new(false),
            requested: Mutex::new(Vec::new()),
            eos: Arc::new(Semaphore::new(0)),
        }
    }
}

impl SnapshotProvider {
    fn record(&self, sequence: i64) {
        self.history
            .lock()
            .unwrap()
            .insert(sequence, sequence as u64 * 10);
        self.last.store(sequence, Ordering::Release);
    }
}

struct SnapshotStream {
    snapshot: OperationData,
    next: AtomicUsize,
    eos: Arc<Semaphore>,
}

impl IOperationDataStream for SnapshotStream {
    fn get_next(&self, _: Cancellation) -> ServiceFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            if self.next.fetch_add(1, Ordering::AcqRel) == 0 {
                Ok(Some(self.snapshot.clone()))
            } else {
                let _permit = self
                    .eos
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| Error::Closed)?;
                Ok(None)
            }
        })
    }
}

impl IStateProvider for SnapshotProvider {
    fn get_last_committed_sequence_number(&self) -> Result<i64> {
        Ok(self.last.load(Ordering::Acquire))
    }
    fn update_epoch(&self, _: Epoch, previous: i64, _: Cancellation) -> ServiceFuture<'_, ()> {
        Box::pin(async move {
            self.history
                .lock()
                .unwrap()
                .retain(|sequence, _| *sequence <= previous);
            self.last.store(previous, Ordering::Release);
            Ok(())
        })
    }
    fn on_data_loss(&self, _: Cancellation) -> ServiceFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
    fn get_copy_context(&self) -> Result<Arc<dyn IOperationDataStream>> {
        Ok(Arc::new(Empty))
    }
    fn get_copy_state(
        &self,
        up_to: i64,
        context: Option<Arc<dyn IOperationDataStream>>,
    ) -> Result<Arc<dyn IOperationDataStream>> {
        assert!(context.is_none());
        self.requested.lock().unwrap().push(up_to);
        if !self.snapshots.load(Ordering::Acquire) {
            return Ok(Arc::new(Empty));
        }
        let history = self.history.lock().unwrap();
        if up_to > self.last.load(Ordering::Acquire)
            || (1..=up_to).any(|sequence| !history.contains_key(&sequence))
        {
            return Err(Error::ResourceLimit("fixture history unavailable"));
        }
        let mut bytes = up_to.to_le_bytes().to_vec();
        for (&sequence, &value) in history.range(..=up_to) {
            bytes.extend_from_slice(&sequence.to_le_bytes());
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        Ok(Arc::new(SnapshotStream {
            snapshot: OperationData::new(vec![bytes])?,
            next: AtomicUsize::new(0),
            eos: self.eos.clone(),
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn classic_copy_uses_joint_commit_not_live_previous_votes_and_waits_for_finish_ack() {
    let partition = Uuid::new_v4();
    let source = Arc::new(SnapshotProvider::default());
    // Completed idle replicas retain replication history, not enumeration slots.
    let p = engine_with_settings(
        partition,
        1,
        source.clone(),
        Settings {
            copies: 1,
            ..Settings::default()
        },
    );
    let slow_provider = Arc::new(Provider::default());
    let slow = engine(partition, 2, slow_provider.clone());
    let fast_provider = Arc::new(Provider::default());
    let fast = engine(partition, 3, fast_provider.clone());
    let target_provider = Arc::new(Provider::default());
    let target = engine(partition, 4, target_provider.clone());
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    for secondary in [&slow, &fast] {
        secondary
            .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
            .await
            .unwrap();
        p.build_replica(descriptor(secondary), cancel())
            .await
            .unwrap();
    }
    p.update_catch_up_configuration(
        configuration(vec![descriptor(&slow)], true, 2),
        configuration(vec![descriptor(&fast)], false, 1),
        cancel(),
    )
    .await
    .unwrap();
    for _ in 1..=10 {
        let write = p
            .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
            .await
            .unwrap();
        source.record(write.sequence);
    }
    for expected in 1..=10 {
        let operation = fast
            .replication_stream()
            .next(cancel())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(operation.sequence, expected);
        fast_provider.last.store(expected, Ordering::Release);
        operation.acknowledge().unwrap();
    }
    until(|| {
        p.snapshot()
            .peers
            .iter()
            .any(|peer| peer.replica == 3 && peer.applied == 10)
    })
    .await;
    // The previous configuration has applied 10, but only 1..=3 are
    // committed in both configurations. The rest must travel as replication.
    for expected in 1..=3 {
        let op = slow
            .replication_stream()
            .next(cancel())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(op.sequence, expected);
        slow_provider.last.store(expected, Ordering::Release);
        op.acknowledge().unwrap();
    }
    until(|| p.snapshot().progress.committed == 3).await;
    source.snapshots.store(true, Ordering::Release);
    target
        .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    let build = p.build_replica(descriptor(&target), cancel());
    tokio::pin!(build);
    assert!(timeout(std::time::Duration::from_millis(40), &mut build)
        .await
        .is_err());
    let snapshot = target.copy_stream().next(cancel()).await.unwrap().unwrap();
    let bytes = snapshot.data.to_segments().remove(0);
    let horizon = i64::from_le_bytes(bytes[..8].try_into().unwrap());
    assert_eq!(horizon, 3);
    assert_eq!(bytes.len(), 8 + 3 * 16);
    assert_eq!(*source.requested.lock().unwrap().last().unwrap(), 3);
    let copied: Vec<_> = bytes[8..]
        .as_chunks::<16>()
        .0
        .iter()
        .map(|entry| {
            (
                i64::from_le_bytes(entry[..8].try_into().unwrap()),
                u64::from_le_bytes(entry[8..].try_into().unwrap()),
            )
        })
        .collect();
    assert_eq!(
        copied,
        (1..=3).map(|n| (n, n as u64 * 10)).collect::<Vec<_>>()
    );
    for expected in 11..=110 {
        let write = p
            .submit(
                OperationData::new(vec![vec![expected as u8]]).unwrap(),
                cancel(),
            )
            .await
            .unwrap();
        assert_eq!(write.sequence, expected);
        source.record(write.sequence);
    }
    source.eos.add_permits(1);
    until(|| {
        p.snapshot()
            .peers
            .iter()
            .any(|peer| peer.replica == 4 && peer.copy_finish == Some(110))
    })
    .await;
    until(|| target.snapshot().progress.received == 110).await;
    assert!(!target.snapshot().copy_done);
    assert_eq!(target.snapshot().progress.applied, 0);
    assert!(timeout(std::time::Duration::from_millis(40), &mut build)
        .await
        .is_err());
    for expected in 111..=115 {
        let write = p
            .submit(
                OperationData::new(vec![vec![expected as u8]]).unwrap(),
                cancel(),
            )
            .await
            .unwrap();
        source.record(write.sequence);
    }
    // Adoption during the build transfers ownership away from RemoveIdle.
    p.update_catch_up_configuration(
        configuration(vec![descriptor(&slow), descriptor(&target)], true, 2),
        configuration(vec![descriptor(&fast)], false, 1),
        cancel(),
    )
    .await
    .unwrap();
    p.remove_replica(descriptor(&target), ReplicaRemoval::Idle, cancel())
        .await
        .unwrap();
    target_provider.last.store(horizon, Ordering::Release);
    // A provider can process the tail before acknowledging the snapshot.
    // That independent ACK is not a vote for an incomplete replica.
    let replication = target.replication_stream();
    let first = timeout(
        std::time::Duration::from_secs(2),
        replication.next(cancel()),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(first.sequence, 4);
    target_provider.last.store(4, Ordering::Release);
    first.acknowledge().unwrap();
    drop(first);
    until(|| {
        p.snapshot()
            .peers
            .iter()
            .any(|peer| peer.replica == 4 && peer.applied == 4)
    })
    .await;
    assert_eq!(p.snapshot().progress.committed, 3);
    snapshot.acknowledge().unwrap();
    drop(snapshot);
    until(|| target.snapshot().copy_done).await;
    assert!(target.copy_stream().next(cancel()).await.unwrap().is_none());
    for expected in 5..=110 {
        let operation = replication.next(cancel()).await.unwrap().unwrap();
        assert_eq!(operation.sequence, expected);
        target_provider.last.store(expected, Ordering::Release);
        operation.acknowledge().unwrap();
    }
    timeout(std::time::Duration::from_secs(3), &mut build)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p.snapshot().progress.assigned, 115);
    until(|| {
        p.snapshot()
            .peers
            .iter()
            .any(|peer| peer.replica == 4 && peer.applied == 110 && peer.copy_horizon.is_none())
    })
    .await;
    abort_owned(&p).await;
    abort_owned(&slow).await;
    abort_owned(&fast).await;
    abort_owned(&target).await;
}

struct FailureStream {
    mode: usize,
    active: Arc<AtomicUsize>,
    disposed: Arc<AtomicUsize>,
}

impl IOperationDataStream for FailureStream {
    fn get_next(&self, _: Cancellation) -> ServiceFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            self.active.fetch_add(1, Ordering::AcqRel);
            let _guard = CallbackGuard {
                active: self.active.clone(),
                disposed: self.disposed.clone(),
            };
            match self.mode {
                1 => Err(Error::Protocol("copy enumeration failed")),
                2 => panic!("copy enumeration panicked"),
                _ => std::future::pending().await,
            }
        })
    }
}

struct CopyFailureProvider {
    base: Provider,
    stream: Arc<FailureStream>,
}

impl IStateProvider for CopyFailureProvider {
    fn get_last_committed_sequence_number(&self) -> Result<i64> {
        self.base.get_last_committed_sequence_number()
    }
    fn update_epoch(
        &self,
        epoch: Epoch,
        previous: i64,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, ()> {
        self.base.update_epoch(epoch, previous, cancellation)
    }
    fn on_data_loss(&self, cancellation: Cancellation) -> ServiceFuture<'_, bool> {
        self.base.on_data_loss(cancellation)
    }
    fn get_copy_context(&self) -> Result<Arc<dyn IOperationDataStream>> {
        self.base.get_copy_context()
    }
    fn get_copy_state(
        &self,
        _: i64,
        context: Option<Arc<dyn IOperationDataStream>>,
    ) -> Result<Arc<dyn IOperationDataStream>> {
        assert!(context.is_none());
        if self.stream.mode == 4 {
            return Err(Error::ResourceLimit(
                "required provider history unavailable",
            ));
        }
        Ok(self.stream.clone())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_provider_error_panic_deadline_and_unavailable_history_fence_and_dispose() {
    for mode in [1, 2, 3, 4] {
        let stream = Arc::new(FailureStream {
            mode,
            active: Arc::new(AtomicUsize::new(0)),
            disposed: Arc::new(AtomicUsize::new(0)),
        });
        let source = Arc::new(CopyFailureProvider {
            base: Provider::default(),
            stream: stream.clone(),
        });
        let partition = Uuid::new_v4();
        let settings = Settings {
            callback_timeout: std::time::Duration::from_millis(150),
            ..Settings::default()
        };
        let p = Engine::bind(
            Actor {
                partition,
                replica: 1,
                incarnation: Uuid::new_v4(),
            },
            "127.0.0.1:0",
            source,
            settings,
        )
        .unwrap();
        let s = engine(partition, 2, Arc::new(Provider::default()));
        p.change_role(EPOCH, ReplicaRole::Primary, cancel())
            .await
            .unwrap();
        p.update_current_configuration(configuration(vec![], true, 1), cancel())
            .await
            .unwrap();
        s.change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
            .await
            .unwrap();
        assert!(p.build_replica(descriptor(&s), cancel()).await.is_err());
        until(|| p.snapshot().closed).await;
        assert!(!p.snapshot().ready);
        assert_eq!(stream.active.load(Ordering::Acquire), 0);
        assert_eq!(
            stream.disposed.load(Ordering::Acquire),
            usize::from(mode != 4)
        );
        abort_owned(&p).await;
        abort_owned(&s).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_sixty_four_copy_callbacks_allow_callback_free_terminal_retirement_and_join_cleanup() {
    let stream = Arc::new(FailureStream {
        mode: 3,
        active: Arc::new(AtomicUsize::new(0)),
        disposed: Arc::new(AtomicUsize::new(0)),
    });
    let source = Arc::new(CopyFailureProvider {
        base: Provider::default(),
        stream: stream.clone(),
    });
    let partition = Uuid::new_v4();
    let settings = Settings {
        operation_bytes: 1024,
        operation_segments: 1,
        ..Settings::default()
    };
    let p = Engine::bind(
        Actor {
            partition,
            replica: 1,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        source,
        settings,
    )
    .unwrap();
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    let (network, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    network.register_peer(&p.endpoint()).unwrap();
    let template = descriptor(&p);
    let mut builds = JoinSet::new();
    let mut replicas = Vec::new();
    timeout(std::time::Duration::from_secs(5), async {
        for id in 2..=65 {
            let destination = endpoint(&network, partition, id);
            let mut replica = template.clone();
            replica.replica_id = id;
            replica.address = destination.to_string();
            let owner = p.clone();
            let cancellation = cancel();
            let owned_cancellation = cancellation.clone();
            let owned_replica = replica.clone();
            builds.spawn(async move { owner.build_replica(owned_replica, owned_cancellation).await });
            replicas.push((replica, destination));
            // Pace setup handshakes without completing any pending provider callback.
            while stream.active.load(Ordering::Acquire) < replicas.len() {
                tokio::select! {
                    Some(packet) = incoming.recv_control() => {
                        if let Body::StartCopy { target, .. } = packet.body {
                            let destination = &replicas[(target - 2) as usize].1;
                            let written = network.send_observed(Packet {
                                from: destination.clone(),
                                to: p.endpoint.actor,
                                body: Body::Ack {
                                    received: 0, applied: 0, copy_received: 0, copy_applied: 0, error: 0,
                                },
                            }).unwrap();
                            // Local writing is not evidence of provider callback admission.
                            drop(timeout(std::time::Duration::from_secs(2), written).await.unwrap().unwrap());
                        }
                    },
                    _ = tokio::time::sleep(std::time::Duration::from_millis(5)) => {}
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(stream.active.load(Ordering::Acquire), 64);
    assert!(p.snapshot().provider_callbacks <= 65);
    let mut excess = template;
    excess.replica_id = 66;
    excess.address = endpoint(&network, partition, 66).to_string();
    assert!(p.build_replica(excess, cancel()).await.is_err());
    // Actual provider callbacks still need a slot; callback-free retirement
    // must cancel and join the callbacks occupying all of those slots.
    assert!(matches!(
        p.on_data_loss(cancel()).await,
        Err(Error::ResourceLimit(_))
    ));
    assert_eq!(stream.active.load(Ordering::Acquire), 64);
    p.change_role(EPOCH, ReplicaRole::None, cancel())
        .await
        .unwrap();
    assert_eq!(p.snapshot().role, ReplicaRole::None);
    assert!(p.snapshot().peers.is_empty());
    assert_eq!(stream.active.load(Ordering::Acquire), 0);
    assert_eq!(stream.disposed.load(Ordering::Acquire), 64);
    assert_eq!(
        p.shared.budget.operations.available_permits(),
        p.settings.queue_operations
    );
    while let Some(result) = builds.join_next().await {
        assert!(result.unwrap().is_err());
    }
    abort_owned(&p).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unfinished_copy_rejects_epoch_update_and_promotion_without_success() {
    for promote in [false, true] {
        let source = Arc::new(SnapshotProvider::default());
        source.snapshots.store(true, Ordering::Release);
        let partition = Uuid::new_v4();
        let p = engine(partition, 1, source);
        let s = engine(partition, 2, Arc::new(Provider::default()));
        p.change_role(EPOCH, ReplicaRole::Primary, cancel())
            .await
            .unwrap();
        p.update_current_configuration(configuration(vec![], true, 1), cancel())
            .await
            .unwrap();
        s.change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
            .await
            .unwrap();
        let cancellation = cancel();
        let build = p.build_replica(descriptor(&s), cancellation.clone());
        tokio::pin!(build);
        assert!(timeout(std::time::Duration::from_millis(40), &mut build)
            .await
            .is_err());
        let pending = s.copy_stream().next(cancel()).await.unwrap().unwrap();
        let next = Epoch {
            configuration_number: EPOCH.configuration_number * 2,
            ..EPOCH
        };
        let result = if promote {
            s.change_role(next, ReplicaRole::Primary, cancel()).await
        } else {
            s.update_epoch(next, cancel()).await
        };
        assert!(result.is_err());
        until(|| s.snapshot().closed).await;
        assert!(!s.snapshot().ready);
        assert!(pending.acknowledge().is_err());
        cancellation.cancel();
        assert!(build.await.is_err());
        p.remove_replica(descriptor(&s), ReplicaRemoval::BuildRetryCleanup, cancel())
            .await
            .unwrap();
        abort_owned(&p).await;
        abort_owned(&s).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promotion_drains_contiguous_received_before_discarding_only_out_of_order_tail() {
    let provider = Arc::new(Provider::default());
    let (secondary, network, primary, mut incoming) =
        initialized_raw_secondary(provider.clone()).await;
    let drainer = tokio::spawn(async move { while incoming.recv().await.is_some() {} });
    for sequence in 1..=64 {
        raw_send(
            &network,
            &primary,
            &secondary,
            replication(EPOCH, EPOCH, sequence, sequence as u8),
        );
    }
    let stream = secondary.replication_stream();
    let mut held = Vec::new();
    for expected in 1..=64 {
        let operation = stream.next(cancel()).await.unwrap().unwrap();
        assert_eq!(operation.sequence, expected);
        provider.last.store(expected, Ordering::Release);
        operation.acknowledge().unwrap();
        held.push(operation);
    }
    until(|| secondary.snapshot().progress.applied == 64).await;
    assert_eq!(secondary.shared.callbacks.available_permits(), 0);
    raw_send(
        &network,
        &primary,
        &secondary,
        replication(EPOCH, EPOCH, 65, 65),
    );
    raw_send(
        &network,
        &primary,
        &secondary,
        replication(NEXT_EPOCH, NEXT_EPOCH, 66, 66),
    );
    raw_send(
        &network,
        &primary,
        &secondary,
        replication(NEXT_EPOCH, NEXT_EPOCH, 68, 68),
    );
    until(|| secondary.snapshot().progress.assigned == 68).await;
    assert_eq!(secondary.snapshot().progress.received, 66);
    let next = Epoch {
        configuration_number: EPOCH.configuration_number * 2,
        ..EPOCH
    };
    let promotion = secondary.change_role(next, ReplicaRole::Primary, cancel());
    tokio::pin!(promotion);
    assert!(
        timeout(std::time::Duration::from_millis(80), &mut promotion)
            .await
            .is_err()
    );
    assert_eq!(secondary.snapshot().progress.received, 66);
    drop(held);
    let operation = stream.next(cancel()).await.unwrap().unwrap();
    assert_eq!(operation.sequence, 65);
    provider.last.store(65, Ordering::Release);
    operation.acknowledge().unwrap();
    drop(operation);
    let operation = stream.next(cancel()).await.unwrap().unwrap();
    assert_eq!(operation.sequence, 66);
    assert_eq!(operation.epoch, NEXT_EPOCH);
    assert!(provider.epochs.lock().unwrap().contains(&(NEXT_EPOCH, 65)));
    assert!(
        timeout(std::time::Duration::from_secs(1), stream.next(cancel()))
            .await
            .unwrap()
            .unwrap()
            .is_none(),
        "frozen dispatch EOS must precede the last service ACK"
    );
    assert!(
        timeout(std::time::Duration::from_millis(40), &mut promotion)
            .await
            .is_err()
    );
    assert_eq!(secondary.snapshot().progress.applied, 65);
    provider.last.store(66, Ordering::Release);
    operation.acknowledge().unwrap();
    drop(operation);
    promotion.await.unwrap();
    until(|| secondary.snapshot().role == ReplicaRole::Primary).await;
    assert_eq!(provider.get_last_committed_sequence_number().unwrap(), 66);
    assert!(provider.epochs.lock().unwrap().contains(&(next, 66)));
    assert_eq!(secondary.snapshot().progress.assigned, 66);
    assert_eq!(secondary.snapshot().progress.received, 66);
    let mut current = configuration(vec![], true, 1);
    current.epoch = next;
    secondary
        .update_current_configuration(current, cancel())
        .await
        .unwrap();
    let write = secondary
        .submit(OperationData::new(vec![vec![99]]).unwrap(), cancel())
        .await
        .unwrap();
    assert_eq!(write.sequence, 67);
    abort_owned(&secondary).await;
    network.shutdown();
    drainer.abort();
    let _ = drainer.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_and_nonempty_role_cycles_supply_fresh_streams_on_the_same_engine_without_recopy() {
    for nonempty in [false, true] {
        let provider = Arc::new(Provider::default());
        let (s, network, primary, _incoming) = initialized_raw_secondary(provider.clone()).await;
        let old_copy = s.copy_stream();
        let old_stream = s.replication_stream();
        let held = if nonempty {
            raw_send(&network, &primary, &s, replication(EPOCH, EPOCH, 1, 1));
            let operation = old_stream.next(cancel()).await.unwrap().unwrap();
            Some(operation)
        } else {
            None
        };
        let promotion = s.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel());
        tokio::pin!(promotion);
        // Poll the real role change while the consumer waits for successful
        // EOS; ACK deliberately remains withheld until after EOS.
        let promoted = tokio::select! {
            result = &mut promotion => {
                assert!(!nonempty);
                result.unwrap();
                true
            }
            eos = old_stream.next(cancel()) => {
                assert!(eos.unwrap().is_none());
                false
            },
        };
        if let Some(operation) = &held {
            assert_eq!(s.snapshot().progress.applied, 0);
            assert!(
                timeout(std::time::Duration::from_millis(40), &mut promotion)
                    .await
                    .is_err()
            );
            provider.last.store(1, Ordering::Release);
            operation.acknowledge().unwrap();
            promotion.await.unwrap();
        } else if !promoted {
            promotion.await.unwrap();
        }
        assert!(old_stream.next(cancel()).await.unwrap().is_none());
        assert!(old_copy.next(cancel()).await.unwrap().is_none());
        let prefix = i64::from(nonempty);
        s.change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
            .await
            .unwrap();
        let fresh = s.replication_stream();
        assert!(!Arc::ptr_eq(&old_stream, &fresh));
        assert!(!Arc::ptr_eq(&old_copy, &s.copy_stream()));
        assert!(s.copy_stream().next(cancel()).await.unwrap().is_none());
        assert!(s.snapshot().copy_done);
        assert_eq!(s.snapshot().progress.received, prefix);
        // A node update before the first packet from the new primary must
        // not overwrite the provider epoch established at demotion.
        let traffic_epoch = if nonempty {
            let later = Epoch {
                configuration_number: 3 << 32,
                ..NEXT_EPOCH
            };
            s.update_epoch(later, cancel()).await.unwrap();
            later
        } else {
            NEXT_EPOCH
        };
        raw_send(
            &network,
            &primary,
            &s,
            replication(traffic_epoch, traffic_epoch, prefix + 1, 2),
        );
        let operation = timeout(std::time::Duration::from_secs(2), fresh.next(cancel()))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(operation.sequence, prefix + 1);
        assert_eq!(
            provider.epochs.lock().unwrap().last(),
            Some(&(traffic_epoch, prefix))
        );
        if let Some(old) = &held {
            assert!(
                old.acknowledge().is_err(),
                "retired captures cannot ACK a new generation"
            );
        }
        assert_eq!(s.snapshot().progress.applied, prefix);
        provider.last.store(prefix + 1, Ordering::Release);
        operation.acknowledge().unwrap();
        until(|| s.snapshot().progress.applied == prefix + 1).await;
        assert!(old_stream.next(cancel()).await.unwrap().is_none());
        drop(held);
        drop(operation);
        abort_owned(&s).await;
        network.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promotion_preserves_an_old_quorum_acknowledged_but_undispatched_write() {
    let partition = Uuid::new_v4();
    let ap = MemoryProvider::new();
    let bp = MemoryProvider::new();
    let cp = MemoryProvider::new();
    let a = engine(partition, 1, ap.clone());
    let b = engine_with_settings(
        partition,
        2,
        bp.clone(),
        Settings {
            provider_operations: 1,
            ..Settings::default()
        },
    );
    let c = engine(partition, 3, cp.clone());
    initial_primary(&a).await;
    build_memory(&a, &b, &bp).await;
    build_memory(&a, &c, &cp).await;
    a.update_current_configuration(
        configuration(vec![descriptor(&b), descriptor(&c)], true, 2),
        cancel(),
    )
    .await
    .unwrap();
    let data = mutation("first", "base");
    let mut first = a.submit(data.clone(), cancel()).await.unwrap();
    ap.apply_replication(1, &data).unwrap();
    let held = apply_memory(&b, &bp, 1).await;
    drop(apply_memory(&c, &cp, 1).await);
    first.wait(cancel()).await.unwrap();
    let data = mutation("old-success", "old-value");
    let mut old = a.submit(data.clone(), cancel()).await.unwrap();
    ap.apply_replication(2, &data).unwrap();
    drop(apply_memory(&c, &cp, 2).await);
    assert_eq!(old.wait(cancel()).await.unwrap(), 2);
    until(|| b.snapshot().progress.received == 2).await;
    assert_eq!(bp.snapshot().last, 1);
    abort_owned(&a).await;
    c.update_epoch(NEXT_EPOCH, cancel()).await.unwrap();
    let promotion = b.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel());
    tokio::pin!(promotion);
    assert!(
        timeout(std::time::Duration::from_millis(80), &mut promotion)
            .await
            .is_err()
    );
    drop(held);
    drop(apply_memory(&b, &bp, 2).await);
    promotion.await.unwrap();
    assert_eq!(bp.snapshot().results, cp.snapshot().results);
    assert_eq!(bp.snapshot().values, cp.snapshot().values);
    let mut cc = configuration(vec![descriptor(&c)], true, 2);
    cc.epoch = NEXT_EPOCH;
    b.update_current_configuration(cc, cancel()).await.unwrap();
    let data = mutation("new-success", "new-value");
    let mut new = b.submit(data.clone(), cancel()).await.unwrap();
    assert_eq!(
        new.sequence, 3,
        "never recycle the previously successful LSN2"
    );
    bp.apply_replication(3, &data).unwrap();
    drop(apply_memory(&c, &cp, 3).await);
    assert_eq!(new.wait(cancel()).await.unwrap(), 3);
    assert_eq!(bp.snapshot().values, cp.snapshot().values);
    assert_eq!(bp.snapshot().results, cp.snapshot().results);
    abort_owned(&b).await;
    abort_owned(&c).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_catch_up_has_one_live_owner_and_cancellation_wakes_a_quiet_engine() {
    let p = engine_with_settings(
        Uuid::new_v4(),
        1,
        Arc::new(Provider::default()),
        Settings {
            retry: std::time::Duration::from_secs(2),
            ..Settings::default()
        },
    );
    initial_primary(&p).await;
    // No peer, ACK, write or provider job can wake this wait.
    p.update_current_configuration(configuration(vec![], true, 2), cancel())
        .await
        .unwrap();
    let cancellation = cancel();
    let first = p.wait_for_catch_up(CatchUpMode::All, cancellation.clone());
    tokio::pin!(first);
    assert!(timeout(std::time::Duration::from_millis(30), &mut first)
        .await
        .is_err());
    let overlap = timeout(
        std::time::Duration::from_millis(500),
        p.wait_for_catch_up(CatchUpMode::Write, cancel()),
    )
    .await
    .expect("a second catch-up must be rejected, not queued");
    assert_eq!(
        overlap.unwrap_err().kind(),
        fube_core::ErrorKind::InvalidState
    );
    cancellation.cancel();
    let result = timeout(std::time::Duration::from_millis(500), first)
        .await
        .expect("cancel must not wait for the retry tick");
    assert_eq!(result.unwrap_err().kind(), fube_core::ErrorKind::Canceled);

    // A dropped observer must not occupy the next invocation's slot.
    assert!(timeout(
        std::time::Duration::from_millis(30),
        p.wait_for_catch_up(CatchUpMode::All, cancel())
    )
    .await
    .is_err());
    let next = p.wait_for_catch_up(CatchUpMode::Write, cancel());
    tokio::pin!(next);
    assert!(timeout(std::time::Duration::from_millis(30), &mut next)
        .await
        .is_err());
    p.change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    assert_eq!(
        next.await.unwrap_err().kind(),
        fube_core::ErrorKind::Canceled
    );
    abort_owned(&p).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configuration_captures_preexisting_assigned_fence_but_not_later_writes() {
    for joint in [false, true] {
        let partition = Uuid::new_v4();
        let provider = Arc::new(Provider::default());
        let p = engine(partition, 1, provider.clone());
        initial_primary(&p).await;
        let (network, _incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
        let remote = endpoint(&network, partition, 2);
        network.register_peer(&p.endpoint()).unwrap();
        let mut replica = descriptor(&p);
        replica.replica_id = 2;
        replica.address = remote.to_string();
        let cc = configuration(vec![replica], true, 2);
        p.update_current_configuration(cc.clone(), cancel())
            .await
            .unwrap();
        let mut first = p
            .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
            .await
            .unwrap();
        provider.last.store(1, Ordering::Release);
        if joint {
            p.update_catch_up_configuration(cc.clone(), cc, cancel())
                .await
                .unwrap();
        } else {
            p.update_current_configuration(cc, cancel()).await.unwrap();
        }
        let wait = p.wait_for_catch_up(CatchUpMode::Write, cancel());
        tokio::pin!(wait);
        assert!(timeout(std::time::Duration::from_millis(80), &mut wait)
            .await
            .is_err());
        assert!(
            timeout(std::time::Duration::from_millis(30), first.wait(cancel()))
                .await
                .is_err()
        );
        raw_send(
            &network,
            &remote,
            &p,
            Body::Ack {
                received: 1,
                applied: 1,
                copy_received: -1,
                copy_applied: -1,
                error: 0,
            },
        );
        timeout(std::time::Duration::from_secs(2), &mut wait)
            .await
            .unwrap()
            .unwrap();
        first.wait(cancel()).await.unwrap();
        let mut second = p
            .submit(OperationData::new(vec![vec![2]]).unwrap(), cancel())
            .await
            .unwrap();
        provider.last.store(2, Ordering::Release);
        timeout(
            std::time::Duration::from_secs(1),
            p.wait_for_catch_up(CatchUpMode::Write, cancel()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(timeout(
            std::time::Duration::from_millis(50),
            p.wait_for_catch_up(CatchUpMode::All, cancel())
        )
        .await
        .is_err());
        assert!(
            timeout(std::time::Duration::from_millis(30), second.wait(cancel()))
                .await
                .is_err()
        );
        abort_owned(&p).await;
        network.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_route_set_preserves_current_voter_and_its_ack_path() {
    let partition = Uuid::new_v4();
    let p = engine_with_settings(
        partition,
        1,
        Arc::new(Provider::default()),
        Settings {
            connections: 2,
            ..Settings::default()
        },
    );
    initial_primary(&p).await;
    let (network, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    network.register_peer(&p.endpoint()).unwrap();
    let voter = endpoint(&network, partition, 2);
    let member = |endpoint: &Endpoint| ReplicaInformation {
        replica_id: endpoint.actor.replica,
        address: endpoint.to_string(),
        ..descriptor(&p)
    };
    p.update_current_configuration(configuration(vec![member(&voter)], true, 2), cancel())
        .await
        .unwrap();
    // A route independent of the current voter still occupies transport capacity.
    p.transport
        .register_peer(&endpoint(&network, partition, 3))
        .unwrap();
    let replacement = configuration(
        vec![
            member(&endpoint(&network, partition, 4)),
            member(&endpoint(&network, partition, 5)),
        ],
        true,
        2,
    );
    assert!(matches!(
        p.update_current_configuration(replacement, cancel()).await,
        Err(Error::ResourceLimit("peer routes"))
    ));
    let snapshot = p.snapshot();
    assert!(snapshot.ready);
    assert_eq!(snapshot.peers.len(), 1);
    assert_eq!(snapshot.peers[0].replica, 2);
    let mut write = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    let packet = timeout(std::time::Duration::from_secs(2), incoming.recv_data())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(packet.to, voter.actor);
    raw_send(
        &network,
        &voter,
        &p,
        Body::Ack {
            received: 1,
            applied: 1,
            copy_received: -1,
            copy_applied: -1,
            error: 0,
        },
    );
    assert_eq!(
        timeout(std::time::Duration::from_secs(2), write.wait(cancel()))
            .await
            .unwrap()
            .unwrap(),
        1
    );
    abort_owned(&p).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_peer_retirement_releases_session_capacity_before_replacement() {
    let partition = Uuid::new_v4();
    let p = engine_with_settings(
        partition,
        1,
        Arc::new(Provider::default()),
        Settings {
            connections: 2,
            ..Settings::default()
        },
    );
    initial_primary(&p).await;
    let mut networks = Vec::new();
    for id in 2..12 {
        let (network, mut incoming) =
            PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
        let mut remote = endpoint(&network, partition, id);
        if id % 2 == 0 {
            let port = remote
                .address
                .parse::<std::net::SocketAddr>()
                .unwrap()
                .port();
            remote.address = format!("localhost:{port}");
        }
        let mut peer = descriptor(&p);
        peer.replica_id = id;
        peer.address = remote.to_string();
        p.update_current_configuration(configuration(vec![peer], true, 2), cancel())
            .await
            .unwrap();
        until(|| p.snapshot().peers.len() == 1 && p.snapshot().peers[0].replica == id).await;
        assert_eq!(p.snapshot().peers[0].replica, id);
        assert!(matches!(
            timeout(std::time::Duration::from_secs(2), incoming.recv_control())
                .await
                .unwrap()
                .unwrap()
                .body,
            Body::RequestAck
        ));
        networks.push((network, incoming)); // departed remote processes remain alive
    }
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    until(|| p.snapshot().peers.is_empty()).await;
    abort_owned(&p).await;
    for (network, _) in networks {
        network.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promotion_total_deadline_covers_receive_drain_and_final_callback_publication() {
    let provider = Arc::new(Provider {
        epoch_delay: std::time::Duration::from_millis(150),
        ..Provider::default()
    });
    let settings = Settings {
        retry: std::time::Duration::from_secs(2),
        callback_timeout: std::time::Duration::from_millis(200),
        ..Settings::default()
    };
    let (secondary, network, primary, _incoming) =
        copying_raw_secondary(EPOCH, provider.clone(), settings).await;
    raw_send(
        &network,
        &primary,
        &secondary,
        copy_item(EPOCH, 1, vec![], true),
    );
    until(|| secondary.snapshot().copy_done).await;
    secondary
        .change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    raw_send(
        &network,
        &primary,
        &secondary,
        replication(EPOCH, EPOCH, 1, 1),
    );
    let operation = secondary
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    provider.last.store(1, Ordering::Release);
    network.shutdown();
    let started = Instant::now();
    let promotion = secondary.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel());
    tokio::pin!(promotion);
    assert!(
        timeout(std::time::Duration::from_millis(120), &mut promotion)
            .await
            .is_err()
    );
    operation.acknowledge().unwrap();
    drop(operation);
    assert!(
        timeout(std::time::Duration::from_millis(180), &mut promotion)
            .await
            .unwrap()
            .is_err()
    );
    until(|| secondary.snapshot().closed).await;
    assert!(started.elapsed() < std::time::Duration::from_millis(350));
    assert_ne!(secondary.snapshot().role, ReplicaRole::Primary);
    abort_owned(&secondary).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quiet_promotion_drain_wakes_on_absolute_deadline_or_cancellation_without_retry() {
    for cancel_early in [false, true] {
        let provider = Arc::new(Provider::default());
        let settings = Settings {
            retry: std::time::Duration::from_secs(2),
            callback_timeout: std::time::Duration::from_millis(200),
            ..Settings::default()
        };
        let (secondary, network, primary, _incoming) =
            copying_raw_secondary(EPOCH, provider.clone(), settings).await;
        raw_send(
            &network,
            &primary,
            &secondary,
            copy_item(EPOCH, 1, vec![], true),
        );
        until(|| secondary.snapshot().copy_done).await;
        secondary
            .change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
            .await
            .unwrap();
        raw_send(
            &network,
            &primary,
            &secondary,
            replication(EPOCH, EPOCH, 1, 1),
        );
        let held = secondary
            .replication_stream()
            .next(cancel())
            .await
            .unwrap()
            .unwrap();
        provider.last.store(1, Ordering::Release);
        network.shutdown();
        let cancellation = cancel();
        let promotion =
            secondary.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancellation.clone());
        tokio::pin!(promotion);
        assert!(
            timeout(std::time::Duration::from_millis(40), &mut promotion)
                .await
                .is_err()
        );
        if cancel_early {
            cancellation.cancel();
        }
        assert!(
            timeout(std::time::Duration::from_millis(260), &mut promotion)
                .await
                .unwrap()
                .is_err()
        );
        until(|| secondary.snapshot().closed).await;
        assert_ne!(secondary.snapshot().role, ReplicaRole::Primary);
        assert_eq!(secondary.snapshot().progress.applied, 0);
        assert!(held.acknowledge().is_err());
        drop(held);
        abort_owned(&secondary).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copied_primary_replays_only_authentic_prefix_to_an_unbound_native_behavior_peer() {
    let partition = Uuid::new_v4();
    let pp = MemoryProvider::new();
    let sp = MemoryProvider::new();
    let p = engine(partition, 1, pp.clone());
    let s = engine_with_replay(
        partition,
        2,
        sp.clone(),
        Settings {
            queue_operations: 1,
            retry: std::time::Duration::from_millis(30),
            ..Settings::default()
        },
    );
    initial_primary(&p).await;
    let original = Mutation {
        id: "original".into(),
        key: "key".into(),
        value: "value".into(),
    }
    .operation_for_epoch(EPOCH)
    .unwrap();
    let mut write = p
        .submit_in_epoch(EPOCH, original.clone(), cancel())
        .await
        .unwrap();
    pp.apply_replication(1, &original).unwrap();
    write.wait(cancel()).await.unwrap();
    build_memory(&p, &s, &sp).await;
    abort_owned(&p).await;
    s.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    assert_eq!(s.snapshot().progress.retained_operations, 0);
    let (network, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let remote = endpoint(&network, partition, 3);
    network.register_peer(&s.endpoint()).unwrap();
    let mut peer = descriptor(&s);
    peer.replica_id = 3;
    peer.address = remote.to_string();
    let mut cc = configuration(vec![peer], true, 2);
    cc.epoch = NEXT_EPOCH;
    s.update_current_configuration(cc, cancel()).await.unwrap();
    let all = s.wait_for_catch_up(CatchUpMode::All, cancel());
    tokio::pin!(all);
    assert!(timeout(std::time::Duration::from_millis(30), &mut all)
        .await
        .is_err());
    // Source-behavior fixture for SecondaryReplicator.cpp:1214-1395:
    // epoch-less RequestAck cannot bind a demoted native secondary. Only a
    // genuine replication packet sets its target; duplicate enqueue is harmless.
    let replay = timeout(std::time::Duration::from_secs(2), async {
        loop {
            let packet = incoming.recv().await.unwrap();
            match &packet.body {
                // No target, therefore no ACK and no invented progress.
                Body::RequestAck => {}
                Body::Replication { .. } | Body::Copy { .. } | Body::CopyContext { .. } => {
                    break packet
                }
                _ => panic!("unexpected replay control"),
            }
        }
    })
    .await
    .unwrap();
    match replay.body {
        Body::Replication {
            primary_epoch,
            operation_epoch,
            operations,
            ..
        } => {
            assert_eq!(primary_epoch, NEXT_EPOCH);
            assert_eq!(
                operation_epoch, EPOCH,
                "do not restamp the original operation"
            );
            assert_eq!(operations.len(), 1);
            assert_eq!(operations[0].sequence, 1);
            assert_eq!(operations[0].data, original.to_segments());
        }
        _ => panic!("a snapshot or new operation cannot establish the native target"),
    }
    assert_eq!(sp.snapshot().last, 1);
    assert_eq!(sp.snapshot().results.len(), 1);
    assert!(timeout(std::time::Duration::from_millis(40), &mut all)
        .await
        .is_err());
    raw_send(
        &network,
        &remote,
        &s,
        Body::Ack {
            received: 1,
            applied: 0,
            copy_received: -1,
            copy_applied: -1,
            error: 0,
        },
    );
    assert!(timeout(std::time::Duration::from_millis(40), &mut all)
        .await
        .is_err());
    raw_send(
        &network,
        &remote,
        &s,
        Body::Ack {
            received: 1,
            applied: 1,
            copy_received: -1,
            copy_applied: -1,
            error: 0,
        },
    );
    timeout(std::time::Duration::from_secs(1), &mut all)
        .await
        .unwrap()
        .unwrap();
    until(|| s.snapshot().peers[0].applied == 1 && s.snapshot().owned_operations == 0).await;
    assert_eq!(s.snapshot().peers[0].native_catchup_prefix, 0);
    // The one-operation budget was a temporary callback owner, not a forever
    // retained anchor that makes the next real assignment impossible.
    let next = Mutation {
        id: "next".into(),
        key: "key".into(),
        value: "next".into(),
    }
    .operation_for_epoch(NEXT_EPOCH)
    .unwrap();
    let accepted = s.submit_in_epoch(NEXT_EPOCH, next, cancel()).await.unwrap();
    assert_eq!(accepted.sequence, 2);
    abort_owned(&s).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn epoch_fenced_submission_rejects_before_assignment_or_checkpoint_restamping() {
    let provider = MemoryProvider::new();
    let p = engine(Uuid::new_v4(), 1, provider.clone());
    initial_primary(&p).await;
    let record = Mutation {
        id: "one".into(),
        key: "key".into(),
        value: "value".into(),
    };
    assert!(p
        .submit_in_epoch(
            NEXT_EPOCH,
            record.operation_for_epoch(NEXT_EPOCH).unwrap(),
            cancel()
        )
        .await
        .is_err());
    assert_eq!(p.snapshot().progress.assigned, 0);
    assert!(provider.snapshot().results.is_empty());
    let operation = record.operation_for_epoch(EPOCH).unwrap();
    let mut write = p
        .submit_in_epoch(EPOCH, operation.clone(), cancel())
        .await
        .unwrap();
    assert_eq!(write.sequence, 1);
    provider.apply_replication(1, &operation).unwrap();
    write.wait(cancel()).await.unwrap();
    let checkpoint = provider
        .replication_checkpoint(1, cancel())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.epoch, EPOCH);
    assert_eq!(checkpoint.data, operation);
    abort_owned(&p).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_none_some_and_transport_failure_are_paced_and_leave_one_slot_for_real_admission() {
    for mode in ["none", "some", "transport_failure"] {
        let data = Mutation {
            id: "original".into(),
            key: "key".into(),
            value: "value".into(),
        }
        .operation_for_epoch(EPOCH)
        .unwrap();
        let gate = Arc::new(Semaphore::new(0));
        let provider = Arc::new(Provider {
            last: AtomicI64::new(1),
            checkpoint: Mutex::new(
                (mode != "none").then_some(ReplayOperation { epoch: EPOCH, data }),
            ),
            checkpoint_gate: Mutex::new((mode == "transport_failure").then(|| gate.clone())),
            ..Provider::default()
        });
        let partition = Uuid::new_v4();
        let p = engine_with_replay(
            partition,
            1,
            provider.clone(),
            Settings {
                queue_operations: 1,
                retry: std::time::Duration::from_secs(1),
                ..Settings::default()
            },
        );
        let replicator = crate::FabricReplicator { engine: p.clone() };
        let mut observed = replicator.subscribe_events();
        let mut independent = replicator.clone().subscribe_events();
        initial_primary(&p).await;
        let (network, mut incoming) =
            PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
        let remote = endpoint(&network, partition, 2);
        let mut peer = descriptor(&p);
        peer.replica_id = 2;
        peer.address = remote.to_string();
        p.update_current_configuration(configuration(vec![peer], true, 2), cancel())
            .await
            .unwrap();
        until(|| provider.checkpoint_calls.load(Ordering::Acquire) == 1).await;
        if mode == "transport_failure" {
            p.transport.unregister_peer(&remote.actor).unwrap();
            gate.add_permits(1);
        }
        if mode == "some" {
            assert!(matches!(
                timeout(std::time::Duration::from_secs(1), incoming.recv_data())
                    .await
                    .unwrap()
                    .unwrap()
                    .body,
                Body::Replication { .. }
            ));
        }
        let (published_at, deadline) = replay_deadline(&mut observed).await;
        assert_eq!(
            replay_deadline(&mut independent).await,
            (published_at, deadline)
        );
        assert!(deadline >= published_at + p.settings.retry);
        assert_eq!(p.snapshot().progress.assigned, 1);
        assert!(timeout(
            std::time::Duration::from_millis(30),
            p.wait_for_catch_up(CatchUpMode::All, cancel())
        )
        .await
        .is_err());
        *provider.checkpoint_gate.lock().unwrap() = None;
        gate.add_permits(1);
        until(|| provider.checkpoint_calls.load(Ordering::Acquire) >= 2).await;
        assert!(
            provider.checkpoint_times.lock().unwrap()[1].into_std() >= deadline,
            "replay retried before its published cooldown deadline"
        );
        until(|| p.snapshot().owned_operations == 0).await;
        let next = Mutation {
            id: "next".into(),
            key: "key".into(),
            value: "next".into(),
        }
        .operation_for_epoch(EPOCH)
        .unwrap();
        let write = timeout(std::time::Duration::from_secs(5), async {
            loop {
                match p.submit_in_epoch(EPOCH, next.clone(), cancel()).await {
                    Ok(write) => break write,
                    // Retry only pre-admission backpressure while the peer is
                    // still unacknowledged, never an accepted operation.
                    Err(error) if error.kind() == fube_core::ErrorKind::ReplicationQueueFull => {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => panic!("write admission after replay failed: {error}"),
                }
            }
        })
        .await
        .expect("replay released its temporary admission charge");
        assert_eq!(
            write.sequence, 2,
            "replay cannot permanently monopolize the sole operation slot"
        );
        abort_owned(&p).await;
        network.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_cooldown_is_observable_after_provider_completion_and_publication() {
    let data = Mutation {
        id: "original".into(),
        key: "key".into(),
        value: "value".into(),
    }
    .operation_for_epoch(EPOCH)
    .unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let provider = Arc::new(Provider {
        last: AtomicI64::new(1),
        checkpoint: Mutex::new(Some(ReplayOperation { epoch: EPOCH, data })),
        checkpoint_gate: Mutex::new(Some(gate.clone())),
        ..Provider::default()
    });
    let partition = Uuid::new_v4();
    let p = engine_with_replay(
        partition,
        1,
        provider.clone(),
        Settings {
            queue_operations: 1,
            retry: std::time::Duration::from_millis(400),
            ..Settings::default()
        },
    );
    let mut observed = crate::FabricReplicator { engine: p.clone() }.subscribe_events();
    initial_primary(&p).await;
    let (network, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let remote = endpoint(&network, partition, 2);
    let mut peer = descriptor(&p);
    peer.replica_id = 2;
    peer.address = remote.to_string();
    p.update_current_configuration(configuration(vec![peer], true, 2), cancel())
        .await
        .unwrap();
    until(|| provider.checkpoint_calls.load(Ordering::Acquire) == 1).await;
    assert!(matches!(
        observed.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    let releasing = std::time::Instant::now();
    gate.add_permits(1);
    let replay = timeout(std::time::Duration::from_secs(1), incoming.recv_data())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(replay.body, Body::Replication { .. }));
    let (published_at, deadline) = replay_deadline(&mut observed).await;
    assert!(published_at >= releasing);
    assert!(
        deadline >= published_at + p.settings.retry,
        "publication time must not consume the producer's retry window"
    );
    abort_owned(&p).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopted_copy_retirement_does_not_pin_completed_writes_as_idle_history() {
    let partition = Uuid::new_v4();
    let pp = MemoryProvider::new();
    let sp = MemoryProvider::new();
    let p = engine_with_settings(
        partition,
        1,
        pp.clone(),
        Settings {
            queue_operations: 8,
            ..Settings::default()
        },
    );
    let s = engine(partition, 2, sp.clone());
    initial_primary(&p).await;
    let data = mutation("one", "copied");
    let mut one = p.submit(data.clone(), cancel()).await.unwrap();
    pp.apply_replication(1, &data).unwrap();
    one.wait(cancel()).await.unwrap();
    build_memory(&p, &s, &sp).await;
    p.update_current_configuration(configuration(vec![descriptor(&s)], true, 2), cancel())
        .await
        .unwrap();
    p.wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    abort_owned(&s).await;
    until(|| p.snapshot().peers.is_empty()).await;
    for sequence in 2..20 {
        let data = mutation(&format!("write-{sequence}"), &sequence.to_string());
        let mut write = p.submit(data.clone(), cancel()).await.unwrap();
        pp.apply_replication(sequence, &data).unwrap();
        assert_eq!(write.wait(cancel()).await.unwrap(), sequence);
    }
    until(|| p.snapshot().owned_operations == 0).await;
    assert_eq!(p.snapshot().progress.completed, 19);
    abort_owned(&p).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_copied_engines_complete_repeated_no_write_native_selected_promotions() {
    let partition = Uuid::new_v4();
    let providers = [
        MemoryProvider::new(),
        MemoryProvider::new(),
        MemoryProvider::new(),
    ];
    let mut engines = Vec::new();
    let mut views = Vec::new();
    for (index, provider) in providers.iter().enumerate() {
        let initial_status = FixtureFacts::default();
        let view = Arc::new(SourceNativeView(Mutex::new(Ok(initial_status))));
        let engine = Engine::bind_with_capabilities(
            Actor {
                partition,
                replica: index as i64 + 1,
                incarnation: Uuid::new_v4(),
            },
            "127.0.0.1:0",
            provider.clone(),
            Some(provider.clone()),
            Settings::default(),
            Some(view.clone()),
            crate::extensions::StateProviderCapabilities::default(),
        )
        .unwrap();
        engines.push(engine);
        views.push(view);
    }
    initial_primary(&engines[0]).await;
    let data = mutation("only-write", "copied-prefix");
    let mut write = engines[0].submit(data.clone(), cancel()).await.unwrap();
    providers[0].apply_replication(1, &data).unwrap();
    write.wait(cancel()).await.unwrap();
    build_memory(&engines[0], &engines[1], &providers[1]).await;
    build_memory(&engines[0], &engines[2], &providers[2]).await;
    engines[0]
        .update_current_configuration(
            configuration(
                vec![descriptor(&engines[1]), descriptor(&engines[2])],
                true,
                3,
            ),
            cancel(),
        )
        .await
        .unwrap();
    engines[0]
        .wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    let mut old_primary = 0;
    for (round, new_primary) in [1, 2, 0].into_iter().enumerate() {
        let epoch = Epoch {
            configuration_number: EPOCH.configuration_number * (round as i64 + 2),
            ..EPOCH
        };
        engines[old_primary]
            .change_role(epoch, ReplicaRole::ActiveSecondary, cancel())
            .await
            .unwrap();
        for (index, engine) in engines.iter().enumerate() {
            if index != new_primary && index != old_primary {
                engine.update_epoch(epoch, cancel()).await.unwrap();
            }
        }
        engines[new_primary]
            .change_role(epoch, ReplicaRole::Primary, cancel())
            .await
            .unwrap();
        for (index, view) in views.iter().enumerate() {
            let mut status = FixtureFacts::default();
            if index != new_primary {
                let mut primary = descriptor(&engines[new_primary]);
                primary.progress = ReplicationProgress::EMPTY;
                status.stable.primary = Some((epoch, primary));
            }
            *view.0.lock().unwrap() = Ok(status);
        }
        let mut cc = configuration(
            engines
                .iter()
                .enumerate()
                .filter(|(index, _)| *index != new_primary)
                .map(|(_, engine)| descriptor(engine))
                .collect(),
            true,
            3,
        );
        cc.epoch = epoch;
        engines[new_primary]
            .update_current_configuration(cc, cancel())
            .await
            .unwrap();
        timeout(
            std::time::Duration::from_secs(3),
            engines[new_primary].wait_for_catch_up(CatchUpMode::All, cancel()),
        )
        .await
        .unwrap()
        .unwrap();
        until(|| {
            engines[new_primary]
                .snapshot()
                .peers
                .iter()
                .all(|peer| peer.applied == 1 && peer.native_catchup_prefix == 0)
        })
        .await;
        let snapshot = engines[new_primary].snapshot();
        assert_eq!(snapshot.progress.assigned, 1);
        assert_eq!(snapshot.progress.retained_operations, 0);
        assert!(snapshot
            .peers
            .iter()
            .all(|peer| peer.applied == 1 && peer.native_catchup_prefix == 0));
        for provider in &providers {
            assert_eq!(provider.snapshot().results, providers[0].snapshot().results);
            assert_eq!(provider.snapshot().values, providers[0].snapshot().values);
        }
        let target = (new_primary + 1) % 3;
        let mut primary = engines[new_primary].endpoint();
        primary.transport_id = None;
        let expected = Some(primary.to_string());
        // Catch-up ACKs can precede the secondary's native-view snapshot publication.
        until(|| engines[target].snapshot().observed_primary == expected).await;
        // Epoch-less RequestAck from the old primary is never a rebind.
        engines[old_primary]
            .transport
            .register_peer(&engines[target].endpoint())
            .unwrap();
        raw_send(
            &engines[old_primary].transport,
            &engines[old_primary].endpoint(),
            &engines[target],
            Body::RequestAck,
        );
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        assert_eq!(engines[target].snapshot().observed_primary, expected);
        old_primary = new_primary;
    }
    for engine in &engines {
        abort_owned(engine).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diagnostic_prefix_cannot_initialize_sender_or_authorize_new_writes() {
    let partition = Uuid::new_v4();
    let view = Arc::new(SourceNativeView(Mutex::new(Err(Error::Closed))));
    let provider = Arc::new(Provider {
        last: AtomicI64::new(20),
        ..Provider::default()
    });
    let p = Engine::bind_with_native_control(
        Actor {
            partition,
            replica: 1,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        provider.clone(),
        Settings::default(),
        Some(view.clone()),
    )
    .unwrap();
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    let (network, _incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let remote = endpoint(&network, partition, 2);
    let mut peer = descriptor(&p);
    peer.replica_id = 2;
    peer.address = remote.to_string();
    peer.progress.last = 20;
    let status = FixtureFacts::default();
    *view.0.lock().unwrap() = Ok(status);
    p.update_current_configuration(configuration(vec![peer], true, 2), cancel())
        .await
        .unwrap();
    assert!(timeout(
        std::time::Duration::from_millis(50),
        p.wait_for_catch_up(CatchUpMode::Write, cancel()),
    )
    .await
    .is_err());
    assert_eq!(p.snapshot().peers[0].native_catchup_prefix, 0);
    assert_eq!(p.snapshot().peers[0].applied, 0);
    assert!(timeout(
        std::time::Duration::from_millis(50),
        p.wait_for_catch_up(CatchUpMode::All, cancel())
    )
    .await
    .is_err());
    let mut write = p
        .submit(OperationData::new(vec![vec![21]]).unwrap(), cancel())
        .await
        .unwrap();
    provider.last.store(21, Ordering::Release);
    assert!(
        timeout(std::time::Duration::from_millis(80), write.wait(cancel()))
            .await
            .is_err()
    );
    assert_eq!(p.snapshot().progress.committed, 20);
    assert_eq!(p.snapshot().peers[0].applied, 0);
    abort_owned(&p).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_directed_planned_swap_preserves_stream_and_reconciled_sequence() {
    let partition = Uuid::new_v4();
    let pp = Arc::new(Provider::default());
    let sp = Arc::new(Provider::default());
    let p = engine(partition, 1, pp.clone());
    let s = engine(partition, 2, sp.clone());
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    s.change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    p.build_replica(descriptor(&s), cancel()).await.unwrap();
    s.change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![descriptor(&s)], true, 2), cancel())
        .await
        .unwrap();
    for expected in 1..=10 {
        let mut write = p
            .submit(
                OperationData::new(vec![vec![expected as u8]]).unwrap(),
                cancel(),
            )
            .await
            .unwrap();
        pp.last.store(expected, Ordering::Release);
        let operation = s
            .replication_stream()
            .next(cancel())
            .await
            .unwrap()
            .unwrap();
        sp.last.store(expected, Ordering::Release);
        operation.acknowledge().unwrap();
        write.wait(cancel()).await.unwrap();
    }
    let next = Epoch {
        configuration_number: EPOCH.configuration_number * 2,
        ..EPOCH
    };
    p.change_role(next, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    s.change_role(next, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    let mut current = configuration(vec![descriptor(&p)], true, 2);
    current.epoch = next;
    s.update_current_configuration(current, cancel())
        .await
        .unwrap();
    let mut write = s
        .submit(OperationData::new(vec![vec![11]]).unwrap(), cancel())
        .await
        .unwrap();
    assert_eq!(write.sequence, 11);
    sp.last.store(11, Ordering::Release);
    let operation = timeout(
        std::time::Duration::from_secs(3),
        p.replication_stream().next(cancel()),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(operation.sequence, 11);
    assert_eq!(operation.epoch, next);
    pp.last.store(11, Ordering::Release);
    operation.acknowledge().unwrap();
    assert_eq!(write.wait(cancel()).await.unwrap(), 11);
    abort_owned(&p).await;
    abort_owned(&s).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_build_cleanup_allows_retry_but_actual_remove_tombstones_native_incarnation() {
    let stream = Arc::new(FailureStream {
        mode: 3,
        active: Arc::new(AtomicUsize::new(0)),
        disposed: Arc::new(AtomicUsize::new(0)),
    });
    let source = Arc::new(CopyFailureProvider {
        base: Provider::default(),
        stream: stream.clone(),
    });
    let partition = Uuid::new_v4();
    let p = engine(partition, 1, source);
    let s = engine(partition, 2, Arc::new(Provider::default()));
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    s.change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    for reason in [ReplicaRemoval::BuildRetryCleanup, ReplicaRemoval::Idle] {
        let cancellation = cancel();
        let build = p.build_replica(descriptor(&s), cancellation.clone());
        tokio::pin!(build);
        assert!(timeout(std::time::Duration::from_millis(40), &mut build)
            .await
            .is_err());
        until(|| stream.active.load(Ordering::Acquire) == 1).await;
        cancellation.cancel();
        assert!(build.await.is_err());
        assert!(p.build_replica(descriptor(&s), cancel()).await.is_err());
        p.remove_replica(descriptor(&s), reason, cancel())
            .await
            .unwrap();
        assert_eq!(stream.active.load(Ordering::Acquire), 0);
    }
    assert_eq!(stream.disposed.load(Ordering::Acquire), 2);
    assert!(p.build_replica(descriptor(&s), cancel()).await.is_err());
    // A changed wire UUID cannot launder the removed native incarnation.
    let mut stale = descriptor(&s);
    let mut stale_endpoint = s.endpoint();
    stale_endpoint.actor.incarnation = Uuid::new_v4();
    stale.address = stale_endpoint.to_string();
    assert!(p.build_replica(stale, cancel()).await.is_err());
    p.remove_replica(descriptor(&s), ReplicaRemoval::Idle, cancel())
        .await
        .unwrap();
    abort_owned(&p).await;
    abort_owned(&s).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_eos_closes_dispatch_before_the_last_service_ack() {
    let partition = Uuid::new_v4();
    let secondary = engine(partition, 2, Arc::new(Provider::default()));
    secondary
        .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    let (network, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let primary = endpoint(&network, partition, 1);
    network.register_peer(&secondary.endpoint()).unwrap();
    raw_send(
        &network,
        &primary,
        &secondary,
        Body::StartCopy {
            epoch: EPOCH,
            target: 2,
            start: 1,
        },
    );
    timeout(std::time::Duration::from_secs(2), incoming.recv_control())
        .await
        .unwrap()
        .unwrap();
    for (sequence, data, last) in [
        (2, vec![vec![]], false),
        (3, vec![], true),
        (1, vec![vec![9]], false),
    ] {
        raw_send(
            &network,
            &primary,
            &secondary,
            Body::Copy {
                epoch: EPOCH,
                target: 2,
                sequence,
                data,
                last,
            },
        );
    }
    let stream = secondary.copy_stream();
    let one = timeout(std::time::Duration::from_secs(2), stream.next(cancel()))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let two = stream.next(cancel()).await.unwrap().unwrap();
    assert_eq!((one.sequence, two.sequence), (1, 2));
    assert_eq!(two.data.to_segments(), vec![Vec::<u8>::new()]);
    two.acknowledge().unwrap();
    assert!(
        timeout(std::time::Duration::from_secs(2), stream.next(cancel()))
            .await
            .expect("EOS must not wait for a service that flushes after EOS")
            .unwrap()
            .is_none()
    );
    assert!(!secondary.snapshot().copy_done);
    timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Body::Ack {
                copy_received: -1,
                copy_applied,
                ..
            } = incoming.recv_control().await.unwrap().body
            {
                assert_eq!(copy_applied, 0, "out-of-order ACK must not fill the gap");
                break;
            }
        }
    })
    .await
    .unwrap();
    one.acknowledge().unwrap();
    until(|| secondary.snapshot().copy_done).await;
    assert!(stream.next(cancel()).await.unwrap().is_none());
    raw_send(
        &network,
        &primary,
        &secondary,
        Body::Copy {
            epoch: EPOCH,
            target: 2,
            sequence: 3,
            data: vec![],
            last: true,
        },
    );
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(secondary.snapshot().fault.is_none());
    abort_owned(&secondary).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_service_apply_deadline_fences_without_receipt_as_commit_and_disposes_owned_permits(
) {
    let partition = Uuid::new_v4();
    let p = engine(partition, 1, Arc::new(Provider::default()));
    let s = Engine::bind(
        Actor {
            partition,
            replica: 2,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        Arc::new(Provider::default()),
        Settings {
            callback_timeout: std::time::Duration::from_millis(200),
            ..Settings::default()
        },
    )
    .unwrap();
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    s.change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    p.build_replica(descriptor(&s), cancel()).await.unwrap();
    p.update_current_configuration(configuration(vec![descriptor(&s)], true, 2), cancel())
        .await
        .unwrap();
    let mut write = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    let operation = s
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    until(|| s.snapshot().closed).await;
    assert_eq!(p.snapshot().progress.committed, 0);
    assert!(s.snapshot().fault.unwrap().contains("deadline"));
    assert!(operation.acknowledge().is_err());
    let canceled = cancel();
    canceled.cancel();
    assert!(write.wait(canceled).await.is_err());
    assert_eq!(s.shared.callbacks.available_permits(), 63);
    assert_eq!(s.snapshot().owned_operations, 1);
    drop(operation);
    assert_eq!(s.shared.callbacks.available_permits(), 64);
    assert_eq!(s.snapshot().owned_operations, 0);
    abort_owned(&p).await;
    abort_owned(&s).await;
}

struct Empty;
impl IOperationDataStream for Empty {
    fn get_next(&self, _: Cancellation) -> ServiceFuture<'_, Option<OperationData>> {
        Box::pin(async { Ok(None) })
    }
}

#[derive(Default)]
pub(super) struct Provider {
    pub(super) last: AtomicI64,
    epochs: Mutex<Vec<(Epoch, i64)>>,
    horizons: Mutex<Vec<i64>>,
    epoch_delay: std::time::Duration,
    checkpoint_calls: AtomicUsize,
    checkpoint_times: Mutex<Vec<Instant>>,
    checkpoint: Mutex<Option<ReplayOperation>>,
    checkpoint_gate: Mutex<Option<Arc<Semaphore>>>,
}

impl ReplayCheckpointProvider for Provider {
    fn replication_checkpoint(
        &self,
        _: i64,
        cancellation: Cancellation,
    ) -> ServiceFuture<'_, Option<ReplayOperation>> {
        self.checkpoint_times.lock().unwrap().push(Instant::now());
        self.checkpoint_calls.fetch_add(1, Ordering::AcqRel);
        let value = self.checkpoint.lock().unwrap().clone();
        let gate = self.checkpoint_gate.lock().unwrap().clone();
        Box::pin(async move {
            if let Some(gate) = gate {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(Error::Closed),
                    permit = gate.acquire() => permit.map_err(|_| Error::Closed)?.forget(),
                }
            }
            if cancellation.is_cancelled() {
                Err(Error::Closed)
            } else {
                Ok(value)
            }
        })
    }
}
impl IStateProvider for Provider {
    fn get_last_committed_sequence_number(&self) -> Result<i64> {
        Ok(self.last.load(Ordering::Acquire))
    }
    fn update_epoch(&self, epoch: Epoch, previous: i64, _: Cancellation) -> ServiceFuture<'_, ()> {
        Box::pin(async move {
            if epoch == NEXT_EPOCH && !self.epoch_delay.is_zero() {
                tokio::time::sleep(self.epoch_delay).await;
            }
            self.epochs.lock().unwrap().push((epoch, previous));
            self.last.store(previous, Ordering::Release);
            Ok(())
        })
    }
    fn on_data_loss(&self, _: Cancellation) -> ServiceFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
    fn get_copy_context(&self) -> Result<Arc<dyn IOperationDataStream>> {
        Ok(Arc::new(Empty))
    }
    fn get_copy_state(
        &self,
        up_to: i64,
        context: Option<Arc<dyn IOperationDataStream>>,
    ) -> Result<Arc<dyn IOperationDataStream>> {
        assert!(context.is_none());
        self.horizons.lock().unwrap().push(up_to);
        Ok(Arc::new(Empty))
    }
}

fn cancel() -> Cancellation {
    Cancellation::default()
}

fn engine(partition: Uuid, id: i64, provider: Arc<dyn IStateProvider>) -> Arc<Engine> {
    engine_with_settings(partition, id, provider, Settings::default())
}
fn engine_with_replay<T: IStateProvider + ReplayCheckpointProvider>(
    partition: Uuid,
    id: i64,
    provider: Arc<T>,
    settings: Settings,
) -> Arc<Engine> {
    Engine::bind_with_capabilities(
        Actor {
            partition,
            replica: id,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        provider.clone(),
        Some(provider),
        settings,
        None,
        crate::extensions::StateProviderCapabilities::default(),
    )
    .unwrap()
}

fn engine_with_settings(
    partition: Uuid,
    id: i64,
    provider: Arc<dyn IStateProvider>,
    settings: Settings,
) -> Arc<Engine> {
    Engine::bind(
        Actor {
            partition,
            replica: id,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        provider,
        settings,
    )
    .unwrap()
}

fn descriptor(engine: &Engine) -> ReplicaInformation {
    ReplicaInformation {
        replica_id: engine.endpoint.actor.replica,
        incarnation: 1,
        up: true,
        ready: true,
        address: engine.endpoint.to_string(),
        progress: ReplicationProgress::EMPTY,
        must_catch_up: false,
    }
}

fn configuration(
    replicas: Vec<ReplicaInformation>,
    local: bool,
    quorum: usize,
) -> ReplicaSetConfiguration {
    ReplicaSetConfiguration {
        epoch: EPOCH,
        replicas,
        write_quorum: quorum,
        local_member: local,
    }
}

#[derive(Clone, Default)]
struct FixtureFacts {
    stable: StableFacts,
    prewrite: Option<NativePreWrite>,
}
struct SourceNativeView(Mutex<Result<FixtureFacts>>);

impl FixtureControl for SourceNativeView {
    fn observe(&self) -> Result<StableFacts> {
        self.0.lock().unwrap().clone().map(|facts| facts.stable)
    }
    fn prewrite(&self) -> Result<Option<NativePreWrite>> {
        self.0.lock().unwrap().clone().map(|facts| facts.prewrite)
    }
    fn report_fault(&self, _: fube_core::FaultType) -> ServiceFuture<'_, ()> {
        Box::pin(async { Err(Error::Closed) })
    }
}

fn prewrite_status() -> FixtureFacts {
    FixtureFacts {
        prewrite: Some(NativePreWrite {
            current: NEXT_EPOCH,
            previous: EPOCH,
        }),
        ..FixtureFacts::default()
    }
}

fn primary_status() -> FixtureFacts {
    FixtureFacts {
        stable: StableFacts {
            singleton: Some(EPOCH),
            primary: None,
        },
        prewrite: None,
    }
}

fn engine_with_native_view(
    partition: Uuid,
    id: i64,
    provider: Arc<dyn IStateProvider>,
    view: Arc<SourceNativeView>,
) -> Arc<Engine> {
    Engine::bind_with_native_control(
        Actor {
            partition,
            replica: id,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        provider,
        Settings::default(),
        Some(view),
    )
    .unwrap()
}

#[tokio::test]
async fn native_singleton_requires_stable_runtime_membership_not_primary_role_alone() {
    let mut native = primary_status();
    native.stable.singleton = None;
    let view = Arc::new(SourceNativeView(Mutex::new(Ok(native))));
    let provider = Arc::new(Provider::default());
    let node = engine_with_native_view(Uuid::new_v4(), 1, provider.clone(), view.clone());
    node.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    tokio::time::sleep(Settings::default().retry * 2).await;
    assert!(
        !node.snapshot().ready,
        "min2 cannot become a singleton from role"
    );
    // Host eligibility predicates are tested with the runtime projection.
    // The lower consumes only eligible values and checks their epoch.
    let variants: &[fn(&mut FixtureFacts)] = &[
        |s| s.stable.singleton = None,
        |s| s.stable.singleton = Some(NEXT_EPOCH),
    ];
    for mutate in variants {
        let mut status = primary_status();
        mutate(&mut status);
        *view.0.lock().unwrap() = Ok(status);
        tokio::time::sleep(Settings::default().retry * 2).await;
        assert!(!node.snapshot().ready);
    }
    *view.0.lock().unwrap() = Ok(primary_status());
    until(|| node.snapshot().ready).await;
    let mut write = node
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    provider.last.store(write.sequence, Ordering::Release);
    assert_eq!(write.wait(cancel()).await.unwrap(), 1);
    abort_owned(&node).await;
}

async fn until(mut condition: impl FnMut() -> bool) {
    timeout(std::time::Duration::from_secs(5), async {
        while !condition() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn listener_role_alone_is_not_readiness_and_singleton_admission_is_owned() {
    let provider = Arc::new(Provider::default());
    let engine = engine(Uuid::new_v4(), 1, provider);
    assert!(!engine.snapshot().ready);
    engine
        .change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    assert!(!engine.snapshot().ready);
    engine
        .update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    until(|| engine.snapshot().ready).await;
    let mut replication = engine
        .submit(OperationData::new(vec![vec![42]]).unwrap(), cancel())
        .await
        .unwrap();
    assert_eq!(replication.sequence, 1);
    assert_eq!(replication.wait(cancel()).await.unwrap(), 1);
    assert!(serde_json::to_value(engine.snapshot()).unwrap()["ready"]
        .as_bool()
        .unwrap());
    engine.close(cancel()).await.unwrap();
    assert!(engine.snapshot().closed);
    assert!(engine
        .submit(OperationData::new(vec![]).unwrap(), cancel())
        .await
        .is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_loopback_engines_require_explicit_apply_for_one_hundred_writes() {
    let partition = Uuid::new_v4();
    let p = engine(partition, 1, Arc::new(Provider::default()));
    let s1p = Arc::new(Provider::default());
    let s2p = Arc::new(Provider::default());
    let s1 = engine(partition, 2, s1p.clone());
    let s2 = engine(partition, 3, s2p.clone());
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    for secondary in [&s1, &s2] {
        secondary
            .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
            .await
            .unwrap();
        p.build_replica(descriptor(secondary), cancel())
            .await
            .unwrap();
        secondary
            .change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
            .await
            .unwrap();
    }
    p.update_current_configuration(
        configuration(vec![descriptor(&s1), descriptor(&s2)], true, 2),
        cancel(),
    )
    .await
    .unwrap();
    let mut accepted = Vec::new();
    for n in 1..=100_i64 {
        accepted.push(
            p.submit(
                OperationData::new(vec![vec![], n.to_le_bytes().to_vec()]).unwrap(),
                cancel(),
            )
            .await
            .unwrap(),
        );
    }
    until(|| s1.snapshot().progress.received >= 64 && s2.snapshot().progress.received >= 64).await;
    assert_eq!(s1.snapshot().progress.applied, 0);
    assert_eq!(p.snapshot().progress.committed, 0);
    let stream1 = s1.replication_stream();
    let stream2 = s2.replication_stream();
    for expected in 1..=100 {
        for (stream, provider) in [(&stream1, &s1p), (&stream2, &s2p)] {
            let operation = timeout(std::time::Duration::from_secs(5), stream.next(cancel()))
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(operation.sequence, expected);
            assert_eq!(
                operation.data.to_segments(),
                vec![vec![], expected.to_le_bytes().to_vec()]
            );
            provider.last.store(expected, Ordering::Release);
            operation.acknowledge().unwrap();
        }
    }
    for mut operation in accepted {
        assert_eq!(operation.wait(cancel()).await.unwrap(), operation.sequence);
    }
    until(|| {
        s1.snapshot().progress.applied == 100
            && s2.snapshot().progress.applied == 100
            && p.snapshot().progress.committed == 100
    })
    .await;
    assert_eq!(p.snapshot().progress.committed, 100);
    abort_owned(&p).await;
    abort_owned(&s1).await;
    abort_owned(&s2).await;
}

async fn pair() -> (Arc<Engine>, Arc<Engine>, Arc<Provider>) {
    pair_with_native_view(None).await
}

async fn pair_with_native_view(
    view: Option<Arc<SourceNativeView>>,
) -> (Arc<Engine>, Arc<Engine>, Arc<Provider>) {
    let partition = Uuid::new_v4();
    let primary = engine(partition, 1, Arc::new(Provider::default()));
    let provider = Arc::new(Provider::default());
    let secondary = match view {
        Some(view) => engine_with_native_view(partition, 2, provider.clone(), view),
        None => engine(partition, 2, provider.clone()),
    };
    primary
        .change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    primary
        .update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    secondary
        .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    primary
        .build_replica(descriptor(&secondary), cancel())
        .await
        .unwrap();
    secondary
        .change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    (primary, secondary, provider)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_prewrite_source_sequence_keeps_old_epoch_receipts_until_update_epoch_and_swap() {
    let partition = Uuid::new_v4();
    let pp = Arc::new(Provider::default());
    let sp = Arc::new(Provider::default());
    let view = Arc::new(SourceNativeView(Mutex::new(Ok(primary_status()))));
    let p = engine_with_native_view(partition, 1, pp.clone(), view.clone());
    let s = engine(partition, 2, sp.clone());
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    s.change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    p.build_replica(descriptor(&s), cancel()).await.unwrap();
    s.change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    let previous = configuration(vec![descriptor(&s)], true, 2);
    p.update_current_configuration(previous.clone(), cancel())
        .await
        .unwrap();
    let mut write = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    pp.last.store(1, Ordering::Release);
    let operation = s
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.epoch, EPOCH);
    let provider_epochs = pp.epochs.lock().unwrap().clone();
    let revision = p.shared.revision.load(Ordering::Acquire);
    let mut current = previous.clone();
    current.epoch = NEXT_EPOCH;
    let status = prewrite_status();
    *view.0.lock().unwrap() = Ok(status.clone());
    p.update_catch_up_configuration(current.clone(), previous.clone(), cancel())
        .await
        .unwrap();
    until(|| !p.snapshot().ready).await;
    assert_eq!(p.snapshot().epoch, Some(EPOCH));
    assert_eq!(pp.epochs.lock().unwrap().as_slice(), provider_epochs);
    assert_eq!(p.shared.revision.load(Ordering::Acquire), revision);
    assert!(p
        .submit(OperationData::new(vec![vec![2]]).unwrap(), cancel())
        .await
        .is_err());
    assert_eq!(p.snapshot().progress.assigned, 1);
    let first_all = p.wait_for_catch_up(CatchUpMode::All, cancel());
    tokio::pin!(first_all);
    assert!(
        timeout(std::time::Duration::from_millis(40), &mut first_all)
            .await
            .is_err()
    );
    // ACK has no epoch: the existing E1 session can drain the first native ALL,
    // even though installed membership metadata already describes E2.
    sp.last.store(1, Ordering::Release);
    operation.acknowledge().unwrap();
    drop(operation);
    timeout(std::time::Duration::from_secs(2), &mut first_all)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(write.wait(cancel()).await.unwrap(), 1);
    assert_eq!(p.snapshot().epoch, Some(EPOCH));
    assert!(!p.snapshot().ready);
    assert_eq!(s.snapshot().epoch, Some(EPOCH));
    assert_eq!(pp.epochs.lock().unwrap().as_slice(), provider_epochs);

    *view.0.lock().unwrap() = Ok(FixtureFacts::default());
    p.update_epoch(NEXT_EPOCH, cancel()).await.unwrap();
    until(|| p.snapshot().epoch == Some(NEXT_EPOCH) && p.snapshot().ready).await;
    assert!(pp.epochs.lock().unwrap().contains(&(NEXT_EPOCH, 1)));
    // Engine readiness after UpdateEpoch is not the independent native gate.
    p.update_catch_up_configuration(current, previous, cancel())
        .await
        .unwrap();
    p.wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    p.change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    *view.0.lock().unwrap() = Ok(FixtureFacts {
        stable: StableFacts {
            singleton: None,
            primary: Some((NEXT_EPOCH, descriptor(&s))),
        },
        prewrite: None,
    });
    s.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    let mut current = configuration(vec![descriptor(&p)], true, 2);
    current.epoch = NEXT_EPOCH;
    s.update_catch_up_configuration(
        current,
        configuration(vec![descriptor(&p)], true, 2),
        cancel(),
    )
    .await
    .unwrap();
    let mut write = s
        .submit(OperationData::new(vec![vec![2]]).unwrap(), cancel())
        .await
        .unwrap();
    sp.last.store(2, Ordering::Release);
    let operation = p
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.sequence, 2);
    assert_eq!(operation.epoch, NEXT_EPOCH);
    assert!(s.snapshot().progress.committed < write.sequence);
    pp.last.store(2, Ordering::Release);
    operation.acknowledge().unwrap();
    drop(operation);
    assert_eq!(write.wait(cancel()).await.unwrap(), 2);
    assert!(!p.snapshot().ready);
    abort_owned(&p).await;
    abort_owned(&s).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_prewrite_rejects_wrong_views_future_pc_and_stale_cc_without_mutation() {
    let partition = Uuid::new_v4();
    let provider = Arc::new(Provider::default());
    let view = Arc::new(SourceNativeView(Mutex::new(Ok(primary_status()))));
    let p = engine_with_native_view(partition, 1, provider.clone(), view.clone());
    let s = engine(partition, 2, Arc::new(Provider::default()));
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    let previous = configuration(vec![], true, 1);
    p.update_current_configuration(previous.clone(), cancel())
        .await
        .unwrap();
    until(|| p.snapshot().ready).await;
    let before = p.snapshot();
    let epochs = provider.epochs.lock().unwrap().clone();
    let revision = p.shared.revision.load(Ordering::Acquire);
    let mut current = configuration(vec![descriptor(&s)], true, 2);
    current.epoch = NEXT_EPOCH;
    let variants: &[fn(&mut FixtureFacts)] = &[
        |s| s.prewrite = None,
        |s| s.prewrite.as_mut().unwrap().current = EPOCH,
        |s| s.prewrite.as_mut().unwrap().current.configuration_number += 0x1_0000_0000,
        |s| s.prewrite.as_mut().unwrap().current.data_loss_number += 1,
        |s| s.prewrite.as_mut().unwrap().previous = NEXT_EPOCH,
        |s| s.prewrite.as_mut().unwrap().previous = Epoch::INVALID,
    ];
    for (index, change) in variants.iter().enumerate() {
        let mut status = prewrite_status();
        change(&mut status);
        *view.0.lock().unwrap() = Ok(status);
        assert!(
            p.update_catch_up_configuration(current.clone(), previous.clone(), cancel())
                .await
                .is_err(),
            "accepted invalid source view {index}"
        );
        // PC-less controls still require the complete stage/role/CC proof.
        if index < variants.len() - 2 {
            assert!(p
                .update_current_configuration(current.clone(), cancel())
                .await
                .is_err());
        }
        let after = p.snapshot();
        assert_eq!(after.progress, before.progress);
        assert_eq!(after.epoch, before.epoch);
        assert_eq!(after.role, before.role);
        assert!(after.ready);
        assert!(after.peers.is_empty());
        assert!(after.fault.is_none());
    }
    *view.0.lock().unwrap() = Err(Error::Closed);
    assert!(p
        .update_current_configuration(previous.clone(), cancel())
        .await
        .is_err());
    *view.0.lock().unwrap() = Ok(prewrite_status());
    for epoch in [
        NEXT_EPOCH,
        Epoch {
            data_loss_number: 2,
            configuration_number: 0,
        },
        Epoch {
            data_loss_number: -1,
            configuration_number: EPOCH.configuration_number,
        },
        Epoch {
            data_loss_number: 1,
            configuration_number: -1,
        },
        Epoch::INVALID,
    ] {
        let mut invalid_pc = previous.clone();
        invalid_pc.epoch = epoch;
        assert!(p
            .update_catch_up_configuration(previous.clone(), invalid_pc, cancel())
            .await
            .is_err());
        assert!(p.snapshot().peers.is_empty());
        assert_eq!(p.snapshot().progress, before.progress);
        assert!(p.snapshot().ready);
    }
    // The active PC must match native provenance even when it is an older,
    // otherwise valid epoch.
    let mut wrong_pc = previous.clone();
    wrong_pc.epoch.data_loss_number = 0;
    assert!(p
        .update_catch_up_configuration(current.clone(), wrong_pc, cancel())
        .await
        .is_err());
    p.update_catch_up_configuration(current.clone(), previous.clone(), cancel())
        .await
        .unwrap();
    p.update_current_configuration(current.clone(), cancel())
        .await
        .unwrap();
    until(|| !p.snapshot().ready && p.snapshot().peers.len() == 1).await;
    // E1 is still the engine epoch, but cannot undo installed E2 metadata.
    assert!(p
        .update_current_configuration(previous, cancel())
        .await
        .is_err());
    let mut future = current.clone();
    future.epoch.configuration_number += 0x1_0000_0000;
    assert!(p
        .update_current_configuration(future, cancel())
        .await
        .is_err());
    assert!(p.snapshot().peers[0].configured);
    assert!(!p.snapshot().ready);
    assert_eq!(p.snapshot().progress, before.progress);
    assert_eq!(p.snapshot().epoch, Some(EPOCH));
    assert_eq!(provider.epochs.lock().unwrap().as_slice(), epochs);
    assert_eq!(p.shared.revision.load(Ordering::Acquire), revision);
    abort_owned(&p).await;
    abort_owned(&s).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unqualified_configuration_cannot_advance_or_rewind_native_epoch() {
    let p = engine(Uuid::new_v4(), 1, Arc::new(Provider::default()));
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    until(|| p.snapshot().ready).await;
    for epoch in [
        NEXT_EPOCH,
        Epoch {
            data_loss_number: 2,
            configuration_number: 0,
        },
        Epoch {
            data_loss_number: 0,
            configuration_number: NEXT_EPOCH.configuration_number,
        },
    ] {
        let mut current = configuration(vec![], true, 1);
        current.epoch = epoch;
        assert!(p
            .update_current_configuration(current.clone(), cancel())
            .await
            .is_err());
        assert!(p
            .update_catch_up_configuration(current, configuration(vec![], true, 1), cancel())
            .await
            .is_err());
        assert!(p.snapshot().ready);
        assert_eq!(p.snapshot().epoch, Some(EPOCH));
        assert_eq!(p.snapshot().progress.assigned, 0);
    }
    abort_owned(&p).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_primary_e2_cc_and_e1_pc_keep_separate_ack_quorums_and_current_catchup() {
    let status = FixtureFacts::default();
    let view = Arc::new(SourceNativeView(Mutex::new(Ok(status))));
    let (old, p, provider) = pair_with_native_view(Some(view.clone())).await;
    old.change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    p.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    *view.0.lock().unwrap() = Ok(FixtureFacts::default());
    let mut current = configuration(vec![], true, 1);
    current.epoch = NEXT_EPOCH;
    let mut inactive = configuration(vec![], false, 0);
    inactive.epoch = Epoch::INVALID;
    p.update_catch_up_configuration(current.clone(), inactive, cancel())
        .await
        .unwrap();
    // Epoch ordering is lexicographic: a lower data-loss epoch may carry a
    // larger configuration number without becoming a future PC.
    let mut older = configuration(vec![], true, 1);
    older.epoch = Epoch {
        data_loss_number: 0,
        configuration_number: NEXT_EPOCH.configuration_number + 0x1_0000_0000,
    };
    p.update_catch_up_configuration(current.clone(), older, cancel())
        .await
        .unwrap();
    let previous = configuration(vec![descriptor(&old)], false, 1);
    p.update_catch_up_configuration(current.clone(), previous.clone(), cancel())
        .await
        .unwrap();
    let mut accepted = p
        .submit(OperationData::new(vec![vec![7]]).unwrap(), cancel())
        .await
        .unwrap();
    provider.last.store(1, Ordering::Release);
    let operation = old
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.epoch, NEXT_EPOCH);
    until(|| p.snapshot().peers[0].received == 1).await;
    assert_eq!(p.snapshot().progress.committed, 0);
    assert!(timeout(
        std::time::Duration::from_millis(40),
        accepted.wait(cancel())
    )
    .await
    .is_err());
    // Native catch-up uses CC plus the retained fence, not PC write commitment.
    p.wait_for_catch_up(CatchUpMode::Write, cancel())
        .await
        .unwrap();
    let mut required = current.clone();
    let mut target = descriptor(&old);
    target.must_catch_up = true;
    required.replicas.push(target);
    p.update_catch_up_configuration(required, previous.clone(), cancel())
        .await
        .unwrap();
    for mode in [CatchUpMode::Write] {
        assert!(timeout(
            std::time::Duration::from_millis(40),
            p.wait_for_catch_up(mode, cancel())
        )
        .await
        .is_err());
    }
    p.wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    let mut unavailable = previous.clone();
    unavailable.write_quorum = 3;
    p.update_catch_up_configuration(current.clone(), unavailable, cancel())
        .await
        .unwrap();
    until(|| !p.snapshot().ready).await;
    assert!(p
        .submit(OperationData::new(vec![vec![8]]).unwrap(), cancel())
        .await
        .is_err());
    assert_eq!(p.snapshot().progress.assigned, 1);
    p.wait_for_catch_up(CatchUpMode::Write, cancel())
        .await
        .unwrap();
    p.wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    let mut previous = previous;
    previous.local_member = true;
    p.update_catch_up_configuration(current, previous, cancel())
        .await
        .unwrap();
    assert_eq!(
        p.snapshot().progress.committed,
        0,
        "PC q1 cannot self-commit"
    );
    operation.acknowledge().unwrap();
    drop(operation);
    assert_eq!(accepted.wait(cancel()).await.unwrap(), 1);
    abort_owned(&p).await;
    abort_owned(&old).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn joint_quorums_previous_one_excludes_primary_and_catchup_is_not_write_commit() {
    let (p, s, provider) = pair().await;
    let mut remote = descriptor(&s);
    remote.address = Endpoint {
        transport_id: Some("fixture-transport-id".into()),
        ..s.endpoint()
    }
    .to_string();
    p.update_catch_up_configuration(
        configuration(vec![], true, 1),
        configuration(vec![remote.clone()], false, 1),
        cancel(),
    )
    .await
    .unwrap();
    let mut accepted = p
        .submit(OperationData::new(vec![vec![7]]).unwrap(), cancel())
        .await
        .unwrap();
    until(|| s.snapshot().progress.received == 1).await;
    assert_eq!(p.snapshot().progress.committed, 0);
    // Native WRITE_QUORUM uses CC and the prior catch-up fence, not both
    // configurations' write quorums.
    p.wait_for_catch_up(CatchUpMode::Write, cancel())
        .await
        .unwrap();
    let mut required = configuration(vec![remote.clone()], true, 1);
    required.replicas[0].must_catch_up = true;
    p.update_catch_up_configuration(
        required,
        configuration(vec![remote.clone()], false, 1),
        cancel(),
    )
    .await
    .unwrap();
    assert!(timeout(
        std::time::Duration::from_millis(40),
        p.wait_for_catch_up(CatchUpMode::Write, cancel())
    )
    .await
    .is_err());
    p.wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    // A native idle cleanup cannot remove a configured member to manufacture
    // a smaller PC, nor can a quorum larger than its available PC self-commit.
    p.remove_replica(remote.clone(), ReplicaRemoval::Idle, cancel())
        .await
        .unwrap();
    p.update_catch_up_configuration(
        configuration(vec![], true, 1),
        configuration(vec![remote.clone()], false, 3),
        cancel(),
    )
    .await
    .unwrap();
    until(|| !p.snapshot().ready).await;
    p.wait_for_catch_up(CatchUpMode::Write, cancel())
        .await
        .unwrap();
    assert!(p
        .submit(OperationData::new(vec![vec![8]]).unwrap(), cancel())
        .await
        .is_err());
    assert_eq!(p.snapshot().progress.assigned, 1);
    p.update_catch_up_configuration(
        configuration(vec![], true, 1),
        configuration(vec![remote.clone()], true, 1),
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(p.snapshot().progress.committed, 0);
    let operation = s
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    provider.last.store(1, Ordering::Release);
    operation.acknowledge().unwrap();
    assert_eq!(accepted.wait(cancel()).await.unwrap(), 1);
    p.wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    abort_owned(&p).await;
    abort_owned(&s).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_cancel_is_ambiguous_resource_rejection_consumes_no_lsn_and_old_captures_are_fenced(
) {
    let (p, s, provider) = pair().await;
    p.update_current_configuration(configuration(vec![descriptor(&s)], true, 2), cancel())
        .await
        .unwrap();
    let canceled = cancel();
    canceled.cancel();
    assert!(p
        .submit(OperationData::new(vec![vec![0]]).unwrap(), canceled.clone())
        .await
        .is_err());
    let mut one = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    assert!(one.wait(canceled).await.is_err());
    drop(one);
    let mut two = p
        .submit(OperationData::new(vec![vec![2]]).unwrap(), cancel())
        .await
        .unwrap();
    let stream = s.replication_stream();
    let op1 = stream.next(cancel()).await.unwrap().unwrap();
    let op2 = stream.next(cancel()).await.unwrap().unwrap();
    op2.acknowledge().unwrap();
    until(|| s.snapshot().progress.received == 2).await;
    assert_eq!(s.snapshot().progress.applied, 0);
    provider.last.store(2, Ordering::Release);
    op1.acknowledge().unwrap();
    assert_eq!(two.wait(cancel()).await.unwrap(), 2);
    drop(op1);
    drop(op2);
    let three = p
        .submit(OperationData::new(vec![vec![3]]).unwrap(), cancel())
        .await
        .unwrap();
    let late = stream.next(cancel()).await.unwrap().unwrap();
    let before = s.shared.callbacks.available_permits();
    assert!(before < s.settings.provider_operations);
    abort_owned(&s).await;
    assert!(late.acknowledge().is_err());
    assert_eq!(s.shared.callbacks.available_permits(), before);
    drop(late);
    assert_eq!(
        s.shared.callbacks.available_permits(),
        s.settings.provider_operations
    );
    assert_eq!(
        s.shared.budget.operations.available_permits(),
        s.settings.queue_operations
    );
    drop(three);
    abort_owned(&p).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_admission_and_callback_capture_exhaustion_preserve_control_capacity() {
    let partition = Uuid::new_v4();
    let settings = Settings {
        queue_operations: 2,
        provider_operations: 1,
        ..Settings::default()
    };
    let p = Engine::bind(
        Actor {
            partition,
            replica: 1,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        Arc::new(Provider::default()),
        settings,
    )
    .unwrap();
    let s = engine(partition, 2, Arc::new(Provider::default()));
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    s.change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    p.build_replica(descriptor(&s), cancel()).await.unwrap();
    p.update_current_configuration(configuration(vec![descriptor(&s)], true, 2), cancel())
        .await
        .unwrap();
    let a = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    let b = p
        .submit(OperationData::new(vec![vec![2]]).unwrap(), cancel())
        .await
        .unwrap();
    assert!(matches!(
        p.submit(OperationData::new(vec![vec![3]]).unwrap(), cancel())
            .await,
        Err(error) if error.kind() == fube_core::ErrorKind::ReplicationQueueFull
    ));
    assert_eq!(p.snapshot().progress.assigned, 2);
    let stream = s.replication_stream();
    for expected in [1, 2] {
        let operation = stream.next(cancel()).await.unwrap().unwrap();
        assert_eq!(operation.sequence, expected);
        operation.acknowledge().unwrap();
    }
    let mut a = a;
    let mut b = b;
    a.wait(cancel()).await.unwrap();
    b.wait(cancel()).await.unwrap();
    until(|| p.shared.budget.operations.available_permits() == 2).await;
    let c = p
        .submit(OperationData::new(vec![vec![3]]).unwrap(), cancel())
        .await
        .unwrap();
    assert_eq!(c.sequence, 3);
    assert_eq!(p.progress().unwrap().last, 2);
    abort_owned(&p).await;
    abort_owned(&s).await;
}

fn endpoint(transport: &PeerTransport, partition: Uuid, replica: i64) -> Endpoint {
    Endpoint {
        address: transport.address().to_owned(),
        actor: Actor {
            partition,
            replica,
            incarnation: Uuid::new_v4(),
        },
        transport_id: None,
    }
}

fn raw_send(transport: &PeerTransport, from: &Endpoint, to: &Engine, body: Body) {
    transport
        .send(Packet {
            from: from.clone(),
            to: to.endpoint.actor,
            body,
        })
        .unwrap();
}

async fn initialized_raw_secondary(
    provider: Arc<dyn IStateProvider>,
) -> (Arc<Engine>, PeerTransport, Endpoint, Incoming) {
    let (secondary, transport, primary, incoming) = raw_secondary_started(provider, 1).await;
    // The independently sequenced empty EOS is not delivered as provider data.
    raw_send(
        &transport,
        &primary,
        &secondary,
        Body::Copy {
            epoch: EPOCH,
            target: 2,
            sequence: 1,
            data: vec![],
            last: true,
        },
    );
    until(|| secondary.snapshot().copy_done).await;
    (secondary, transport, primary, incoming)
}

async fn raw_secondary_started(
    provider: Arc<dyn IStateProvider>,
    start: i64,
) -> (Arc<Engine>, PeerTransport, Endpoint, Incoming) {
    let partition = Uuid::new_v4();
    let secondary = engine(partition, 2, provider);
    secondary
        .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    let (transport, incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let primary = endpoint(&transport, partition, 1);
    transport.register_peer(&secondary.endpoint()).unwrap();
    raw_send(
        &transport,
        &primary,
        &secondary,
        Body::StartCopy {
            epoch: EPOCH,
            target: 2,
            start,
        },
    );
    until(|| {
        secondary.snapshot().observed_primary.is_some()
            && secondary.snapshot().progress.received == start - 1
    })
    .await;
    (secondary, transport, primary, incoming)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_activation_during_secondary_epoch_drain_does_not_finish_a_second_role_change() {
    let provider = Arc::new(Provider::default());
    let (secondary, network, primary, _incoming) = raw_secondary_started(provider.clone(), 1).await;
    raw_send(
        &network,
        &primary,
        &secondary,
        copy_item(EPOCH, 1, vec![], true),
    );
    until(|| secondary.snapshot().copy_done).await;
    raw_send(
        &network,
        &primary,
        &secondary,
        replication(EPOCH, EPOCH, 1, 1),
    );
    let operation = secondary
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    let entries = secondary.shared.epoch_entries.load(Ordering::Acquire);
    let update = secondary.update_epoch(NEXT_EPOCH, cancel());
    tokio::pin!(update);
    tokio::select! {
        result = &mut update => panic!("epoch drain passed a held ACK: {result:?}"),
        _ = until(|| secondary.shared.epoch_entries.load(Ordering::Acquire) > entries) => {}
    }
    secondary
        .change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    operation.acknowledge().unwrap();
    drop(operation);
    let result = update.await;
    let snapshot = secondary.snapshot();
    abort_owned(&secondary).await;
    network.shutdown();
    result.unwrap();
    assert_eq!(snapshot.role, ReplicaRole::ActiveSecondary);
    assert_eq!(snapshot.epoch, Some(NEXT_EPOCH));
    assert!(snapshot.fault.is_none());
    assert!(provider.epochs.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extended_upper100_lower90_duplicate_epoch_never_reconciles_or_gets_tail_and_overlap_drains(
) {
    let upper = upper_log::UpperLog::new(EPOCH, 1);
    let source = upper_log::UpperLog::new(EPOCH, 100);
    let (s, network, primary, _incoming) = raw_secondary_started(upper.clone(), 91).await;
    raw_send(
        &network,
        &primary,
        &s,
        Body::Copy {
            epoch: EPOCH,
            target: 2,
            sequence: 1,
            data: source.snapshot().to_segments(),
            last: false,
        },
    );
    raw_send(
        &network,
        &primary,
        &s,
        Body::Copy {
            epoch: EPOCH,
            target: 2,
            sequence: 2,
            data: vec![],
            last: true,
        },
    );
    let copy = s.copy_stream().next(cancel()).await.unwrap().unwrap();
    upper.apply_snapshot(&copy.data);
    assert_eq!(upper.tail(), 100);
    assert_eq!(s.snapshot().progress.received, 90);
    assert_eq!(
        s.snapshot().progress.applied,
        0,
        "copy-in-progress diagnostics do not expose an applied prefix yet"
    );
    let getters = upper.getters.load(Ordering::Acquire);
    let updates = upper.updates.load(Ordering::Acquire);
    assert!(!s.snapshot().copy_done);
    s.update_epoch(EPOCH, cancel()).await.unwrap();
    assert_eq!(upper.getters.load(Ordering::Acquire), getters);
    assert_eq!(upper.updates.load(Ordering::Acquire), updates);
    assert_eq!(upper.tail(), 100);
    copy.acknowledge().unwrap();
    drop(copy);
    until(|| s.snapshot().copy_done).await;
    s.change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    assert_eq!(
        upper.getters.load(Ordering::Acquire),
        getters,
        "role admission must not equate independent tails"
    );
    let stream = s.replication_stream();
    let mut held = Vec::new();
    for sequence in 91..=100 {
        raw_send(
            &network,
            &primary,
            &s,
            replication(EPOCH, EPOCH, sequence, sequence as u8),
        );
        let operation = stream.next(cancel()).await.unwrap().unwrap();
        upper.append(sequence, &operation.data); // validates the copied bytes, not a new log record
        held.push(operation);
    }
    assert_eq!(
        s.snapshot().progress.applied,
        90,
        "upper copy is not a lower service ACK"
    );
    s.update_epoch(EPOCH, cancel()).await.unwrap();
    assert_eq!(upper.getters.load(Ordering::Acquire), getters);
    assert_eq!(upper.updates.load(Ordering::Acquire), updates);
    for operation in held {
        operation.acknowledge().unwrap();
    }
    until(|| s.snapshot().progress.applied == 100).await;
    assert_eq!(upper.tail(), 100);
    assert!(s.snapshot().fault.is_none());
    abort_owned(&s).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn represented_provider_epochs_preserve_upper100_lower90_for_promotion_and_original_barriers()
{
    for promotion in [false, true] {
        let upper = upper_log::UpperLog::new(EPOCH, 1);
        let source = upper_log::UpperLog::new(NEXT_EPOCH, 100);
        let (s, network, primary, _incoming) = raw_secondary_started(upper.clone(), 91).await;
        for (sequence, data, last) in [
            (1, source.snapshot().to_segments(), false),
            (2, vec![], true),
        ] {
            raw_send(
                &network,
                &primary,
                &s,
                Body::Copy {
                    epoch: EPOCH,
                    target: 2,
                    sequence,
                    data,
                    last,
                },
            );
        }
        let copy = s.copy_stream().next(cancel()).await.unwrap().unwrap();
        upper.apply_snapshot(&copy.data);
        copy.acknowledge().unwrap();
        drop(copy);
        until(|| s.snapshot().copy_done).await;
        let getters = upper.getters.load(Ordering::Acquire);
        let stream = s.replication_stream();
        if promotion {
            s.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel())
                .await
                .unwrap();
            assert!(stream.next(cancel()).await.unwrap().is_none());
            assert_eq!(s.snapshot().progress.assigned, 90);
            assert_eq!(s.snapshot().progress.applied, 90);
        } else {
            raw_send(
                &network,
                &primary,
                &s,
                replication(NEXT_EPOCH, NEXT_EPOCH, 91, 91),
            );
            let operation = timeout(std::time::Duration::from_secs(2), stream.next(cancel()))
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(operation.sequence, 91);
            upper.append(operation.sequence, &operation.data);
            operation.acknowledge().unwrap();
            drop(operation);
            until(|| s.snapshot().progress.applied == 91).await;
        }
        assert_eq!(upper.updates.load(Ordering::Acquire), 1);
        assert_eq!(upper.getters.load(Ordering::Acquire), getters);
        assert_eq!(upper.tail(), 100);
        assert!(s.snapshot().fault.is_none());
        abort_owned(&s).await;
        network.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn genuinely_new_idle_copy_control_and_original_epoch_mismatch_keep_real_errors() {
    for original_barrier in [false, true] {
        let upper = upper_log::UpperLog::new(EPOCH, 1);
        let (s, network, primary, _incoming) = raw_secondary_started(upper.clone(), 91).await;
        let image = upper_log::UpperLog::new(EPOCH, 100).snapshot();
        raw_send(
            &network,
            &primary,
            &s,
            Body::Copy {
                epoch: EPOCH,
                target: 2,
                sequence: 1,
                data: image.to_segments(),
                last: false,
            },
        );
        raw_send(
            &network,
            &primary,
            &s,
            Body::Copy {
                epoch: EPOCH,
                target: 2,
                sequence: 2,
                data: vec![],
                last: true,
            },
        );
        let operation = s.copy_stream().next(cancel()).await.unwrap().unwrap();
        upper.apply_snapshot(&operation.data);
        if original_barrier {
            operation.acknowledge().unwrap();
            until(|| s.snapshot().copy_done).await;
            raw_send(
                &network,
                &primary,
                &s,
                replication(NEXT_EPOCH, NEXT_EPOCH, 91, 91),
            );
            until(|| s.snapshot().progress.received == 91).await;
            assert_eq!(upper.updates.load(Ordering::Acquire), 0);
            assert!(timeout(
                std::time::Duration::from_secs(2),
                s.replication_stream().next(cancel())
            )
            .await
            .unwrap()
            .unwrap()
            .is_none());
            until(|| s.snapshot().fault.is_some()).await;
            assert_eq!(upper.updates.load(Ordering::Acquire), 1);
            assert!(s
                .snapshot()
                .fault
                .unwrap()
                .contains("upper epoch boundary mismatch"));
        } else {
            assert!(s.update_epoch(NEXT_EPOCH, cancel()).await.is_err());
            assert_eq!(upper.updates.load(Ordering::Acquire), 0);
            assert!(operation.acknowledge().is_err());
        }
        assert_eq!(upper.tail(), 100);
        drop(operation);
        abort_owned(&s).await;
        network.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn latest_copy_capability_uses_assigned_horizon_and_real_finish_tail_ack() {
    let partition = Uuid::new_v4();
    let source = Arc::new(SnapshotProvider::default());
    let p = Engine::bind_with_capabilities(
        Actor {
            partition,
            replica: 1,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        source.clone(),
        None,
        Settings::default(),
        None,
        crate::extensions::StateProviderCapabilities {
            supports_copy_until_latest_lsn: true,
        },
    )
    .unwrap();
    let target = Arc::new(Provider::default());
    let s = engine(partition, 2, target.clone());
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    s.change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    let (network, _incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let mut remote = descriptor(&s);
    remote.replica_id = 3;
    remote.address = endpoint(&network, partition, 3).to_string();
    p.update_current_configuration(configuration(vec![remote], true, 2), cancel())
        .await
        .unwrap();
    for sequence in 1..=100 {
        let write = p
            .submit(
                OperationData::new(vec![vec![sequence as u8]]).unwrap(),
                cancel(),
            )
            .await
            .unwrap();
        assert_eq!(write.sequence, sequence);
        source.record(sequence);
    }
    assert_eq!(p.snapshot().progress.committed, 0);
    source.snapshots.store(true, Ordering::Release);
    let build = p.build_replica(descriptor(&s), cancel());
    tokio::pin!(build);
    tokio::select! {
        result = &mut build => panic!("build before copy ACK: {result:?}"),
        _ = until(|| source.requested.lock().unwrap().as_slice() == [100]) => {},
    }
    assert_eq!(
        s.snapshot().progress.received,
        100,
        "StartCopy uses assigned+1, not committed+1"
    );
    let copy = s.copy_stream().next(cancel()).await.unwrap().unwrap();
    assert_eq!(
        i64::from_le_bytes(copy.data.segments()[0][..8].try_into().unwrap()),
        100
    );
    target.last.store(100, Ordering::Release);
    copy.acknowledge().unwrap();
    drop(copy);
    let write = p
        .submit(OperationData::new(vec![vec![101]]).unwrap(), cancel())
        .await
        .unwrap();
    assert_eq!(write.sequence, 101);
    source.record(101);
    source.eos.add_permits(1);
    tokio::select! {
        result = &mut build => panic!("build before finish-tail ACK: {result:?}"),
        _ = until(|| p.snapshot().peers.iter().any(|peer| peer.replica == 2 && peer.copy_finish == Some(101))) => {},
    }
    let operation = s
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.sequence, 101);
    assert!(timeout(std::time::Duration::from_millis(40), &mut build)
        .await
        .is_err());
    target.last.store(101, Ordering::Release);
    operation.acknowledge().unwrap();
    drop(operation);
    build.await.unwrap();
    assert_eq!(source.requested.lock().unwrap().as_slice(), [100]);
    abort_owned(&p).await;
    abort_owned(&s).await;
    network.shutdown();
}

fn replication(epoch: Epoch, original: Epoch, sequence: i64, data: u8) -> Body {
    Body::Replication {
        primary_epoch: epoch,
        operation_epoch: original,
        operations: vec![WireOperation {
            sequence,
            kind: NativeOperationKind::Normal,
            atomic_group: -1,
            data: vec![vec![data]],
        }],
        batch_end: sequence,
        completed: 0,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_wire_metadata_does_not_enable_atomic_or_eos_service_operations() {
    let provider = Arc::new(Provider::default());
    let (secondary, network, primary, _incoming) =
        initialized_raw_secondary(provider.clone()).await;
    for (kind, atomic_group) in [
        (NativeOperationKind::EndOfStream, -1),
        (NativeOperationKind::CreateAtomicGroup, -1),
        (NativeOperationKind::AtomicGroupOperation, -1),
        (NativeOperationKind::CommitAtomicGroup, -1),
        (NativeOperationKind::RollbackAtomicGroup, -1),
        (NativeOperationKind::Normal, 0),
        (NativeOperationKind::Normal, 42),
    ] {
        raw_send(
            &network,
            &primary,
            &secondary,
            Body::Replication {
                primary_epoch: EPOCH,
                operation_epoch: EPOCH,
                operations: vec![WireOperation {
                    sequence: 1,
                    kind,
                    atomic_group,
                    data: vec![b"unsupported".to_vec()],
                }],
                batch_end: 1,
                completed: 0,
            },
        );
    }
    raw_send(
        &network,
        &primary,
        &secondary,
        replication(EPOCH, EPOCH, 1, 7),
    );
    let operation = timeout(
        std::time::Duration::from_secs(3),
        secondary.replication_stream().next(cancel()),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    let metadata = crate::IOperation::get_metadata(&operation).unwrap();
    assert_eq!(metadata.operation_type, crate::OperationType::Normal);
    assert_eq!(metadata.sequence_number, 1);
    assert_eq!(metadata.atomic_group_id, -1);
    assert_eq!(operation.data.to_segments(), vec![vec![7]]);
    until(|| secondary.snapshot().progress.received == 1).await;
    assert_eq!(secondary.snapshot().progress.applied, 0);
    assert!(secondary.snapshot().fault.is_none());
    provider.last.store(1, Ordering::Release);
    operation.acknowledge().unwrap();
    until(|| secondary.snapshot().progress.applied == 1).await;
    drop(operation);
    abort_owned(&secondary).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_copy_and_replication_gap_rejections_leave_engine_live_for_valid_retry() {
    let provider = Arc::new(Provider::default());
    let (s, network, primary, _incoming) = raw_secondary_started(provider.clone(), 1).await;
    for sequence in [1025, 1] {
        raw_send(
            &network,
            &primary,
            &s,
            Body::Copy {
                epoch: EPOCH,
                target: 2,
                sequence,
                data: vec![vec![1]],
                last: false,
            },
        );
    }
    raw_send(
        &network,
        &primary,
        &s,
        Body::Copy {
            epoch: EPOCH,
            target: 2,
            sequence: 2,
            data: vec![],
            last: true,
        },
    );
    let copy = s.copy_stream().next(cancel()).await.unwrap().unwrap();
    assert_eq!(copy.sequence, 1);
    copy.acknowledge().unwrap();
    drop(copy);
    until(|| s.snapshot().copy_done).await;
    for sequence in [1025, 1] {
        raw_send(
            &network,
            &primary,
            &s,
            replication(EPOCH, EPOCH, sequence, 1),
        );
    }
    let operation = s
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.sequence, 1);
    provider.last.store(1, Ordering::Release);
    operation.acknowledge().unwrap();
    until(|| s.snapshot().progress.applied == 1).await;
    assert!(s.snapshot().fault.is_none());
    assert_eq!(s.snapshot().progress.assigned, 1);
    drop(operation);
    abort_owned(&s).await;
    network.shutdown();
}

struct CallbackGuard {
    active: Arc<AtomicUsize>,
    disposed: Arc<AtomicUsize>,
}

impl Drop for CallbackGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
        self.disposed.fetch_add(1, Ordering::AcqRel);
    }
}

#[derive(Default)]
struct ControlledProvider {
    base: Provider,
    epoch_mode: AtomicUsize,
    loss_mode: AtomicUsize,
    changed: AtomicBool,
    recovered: AtomicI64,
    active: Arc<AtomicUsize>,
    disposed: Arc<AtomicUsize>,
    entered: AtomicUsize,
    release: tokio::sync::Notify,
}

impl ControlledProvider {
    async fn callback(&self, mode: usize) -> Result<()> {
        self.entered.fetch_add(1, Ordering::AcqRel);
        self.active.fetch_add(1, Ordering::AcqRel);
        let _guard = CallbackGuard {
            active: self.active.clone(),
            disposed: self.disposed.clone(),
        };
        match mode {
            1 => Err(Error::Protocol("injected provider failure")),
            2 => panic!("injected provider panic"),
            3 => {
                self.release.notified().await;
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

impl IStateProvider for ControlledProvider {
    fn get_last_committed_sequence_number(&self) -> Result<i64> {
        self.base.get_last_committed_sequence_number()
    }
    fn update_epoch(&self, epoch: Epoch, previous: i64, _: Cancellation) -> ServiceFuture<'_, ()> {
        Box::pin(async move {
            self.callback(self.epoch_mode.load(Ordering::Acquire))
                .await?;
            self.base.epochs.lock().unwrap().push((epoch, previous));
            self.base.last.store(previous, Ordering::Release);
            Ok(())
        })
    }
    fn on_data_loss(&self, _: Cancellation) -> ServiceFuture<'_, bool> {
        Box::pin(async move {
            self.callback(self.loss_mode.load(Ordering::Acquire))
                .await?;
            let changed = self.changed.load(Ordering::Acquire);
            if changed {
                self.base
                    .last
                    .store(self.recovered.load(Ordering::Acquire), Ordering::Release);
            }
            Ok(changed)
        })
    }
    fn get_copy_context(&self) -> Result<Arc<dyn IOperationDataStream>> {
        self.base.get_copy_context()
    }
    fn get_copy_state(
        &self,
        up_to: i64,
        context: Option<Arc<dyn IOperationDataStream>>,
    ) -> Result<Arc<dyn IOperationDataStream>> {
        self.base.get_copy_state(up_to, context)
    }
}

struct FaultNativeView {
    faults: Mutex<Vec<fube_core::FaultType>>,
    pending: bool,
    active: Arc<AtomicUsize>,
    disposed: Arc<AtomicUsize>,
}

impl FaultNativeView {
    fn new(pending: bool) -> Self {
        Self {
            faults: Mutex::new(Vec::new()),
            pending,
            active: Arc::new(AtomicUsize::new(0)),
            disposed: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl FixtureControl for FaultNativeView {
    fn observe(&self) -> Result<StableFacts> {
        Ok(primary_status().stable)
    }
    fn report_fault(&self, fault: fube_core::FaultType) -> ServiceFuture<'_, ()> {
        Box::pin(async move {
            self.faults.lock().unwrap().push(fault);
            self.active.fetch_add(1, Ordering::AcqRel);
            let _capture = CallbackGuard {
                active: self.active.clone(),
                disposed: self.disposed.clone(),
            };
            if self.pending {
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn internal_provider_fault_notifies_once_and_pending_receipt_cannot_block_joined_abort() {
    for mode in [1, 2] {
        for pending in [false, true] {
            let provider = Arc::new(ControlledProvider::default());
            let provider_weak = Arc::downgrade(&provider);
            let view = Arc::new(FaultNativeView::new(pending));
            let partition = Uuid::new_v4();
            let secondary = Engine::bind_with_native_control(
                Actor {
                    partition,
                    replica: 2,
                    incarnation: Uuid::new_v4(),
                },
                "127.0.0.1:0",
                provider.clone(),
                Settings::default(),
                Some(view.clone()),
            )
            .unwrap();
            secondary
                .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
                .await
                .unwrap();
            let (transport, _incoming) =
                PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
            let primary = endpoint(&transport, partition, 1);
            transport.register_peer(&secondary.endpoint()).unwrap();
            raw_send(
                &transport,
                &primary,
                &secondary,
                Body::StartCopy {
                    epoch: EPOCH,
                    target: 2,
                    start: 1,
                },
            );
            until(|| secondary.snapshot().epoch == Some(EPOCH)).await;
            raw_send(
                &transport,
                &primary,
                &secondary,
                Body::Copy {
                    epoch: EPOCH,
                    target: 2,
                    sequence: 1,
                    data: vec![],
                    last: true,
                },
            );
            until(|| secondary.snapshot().copy_done).await;
            let previous_disposed = provider.disposed.load(Ordering::Acquire);
            provider.epoch_mode.store(mode, Ordering::Release);
            // With no outstanding ACKs the stream reader triggers the
            // internal epoch barrier whose provider completion faults the owner.
            raw_send(
                &transport,
                &primary,
                &secondary,
                replication(NEXT_EPOCH, NEXT_EPOCH, 1, 7),
            );
            let stream = secondary.replication_stream();
            let read = tokio::spawn(async move { stream.next(cancel()).await });
            until(|| view.faults.lock().unwrap().len() == 1).await;
            assert!(secondary.snapshot().fault.is_some());
            assert!(!secondary.snapshot().ready);
            let active = provider.active.clone();
            let disposed = provider.disposed.clone();
            drop(provider);
            let closing = secondary.clone();
            timeout(std::time::Duration::from_secs(2), abort_owned(&closing))
                .await
                .unwrap();
            assert_eq!(
                *view.faults.lock().unwrap(),
                vec![fube_core::FaultType::Transient]
            );
            assert_eq!(view.active.load(Ordering::Acquire), 0);
            assert_eq!(view.disposed.load(Ordering::Acquire), 1);
            assert_eq!(active.load(Ordering::Acquire), 0);
            assert_eq!(disposed.load(Ordering::Acquire), previous_disposed + 1);
            assert!(provider_weak.upgrade().is_none());
            assert!(secondary.snapshot().closed);
            assert!(read.await.unwrap().unwrap().is_none());
            secondary.close(cancel()).await.unwrap();
            assert_eq!(view.faults.lock().unwrap().len(), 1);
            transport.shutdown();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn normal_shutdown_never_notifies_fault_and_standalone_has_no_native_view() {
    for abort in [false, true] {
        let view = Arc::new(FaultNativeView::new(true));
        let engine = Engine::bind_with_native_control(
            Actor {
                partition: Uuid::new_v4(),
                replica: 1,
                incarnation: Uuid::new_v4(),
            },
            "127.0.0.1:0",
            Arc::new(Provider::default()),
            Settings::default(),
            Some(view.clone()),
        )
        .unwrap();
        if abort {
            abort_owned(&engine).await;
        } else {
            engine.close(cancel()).await.unwrap();
        }
        assert!(view.faults.lock().unwrap().is_empty());
        assert_eq!(view.disposed.load(Ordering::Acquire), 0);
    }
    let standalone = engine(Uuid::new_v4(), 1, Arc::new(Provider::default()));
    assert!(standalone.fixture_control.is_none());
    abort_owned(&standalone).await;
    let view = Arc::new(FaultNativeView::new(true));
    let startup_error = Engine::bind_with_native_control(
        Actor {
            partition: Uuid::new_v4(),
            replica: 1,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        Arc::new(Provider {
            last: AtomicI64::new(-1),
            ..Provider::default()
        }),
        Settings::default(),
        Some(view.clone()),
    );
    assert!(startup_error.is_err());
    assert!(view.faults.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_epoch_barrier_waits_for_explicit_apply_then_provider_disposal() {
    let provider = Arc::new(ControlledProvider::default());
    let (secondary, transport, primary, _incoming) =
        initialized_raw_secondary(provider.clone()).await;
    let next = Epoch {
        configuration_number: EPOCH.configuration_number * 2,
        ..EPOCH
    };
    provider.epoch_mode.store(3, Ordering::Release);
    let initial_calls = provider.entered.load(Ordering::Acquire);
    raw_send(
        &transport,
        &primary,
        &secondary,
        replication(next, EPOCH, 1, 1),
    );
    raw_send(
        &transport,
        &primary,
        &secondary,
        replication(next, next, 2, 2),
    );
    let stream = secondary.replication_stream();
    let first = stream.next(cancel()).await.unwrap().unwrap();
    until(|| secondary.snapshot().progress.received == 2).await;
    assert_eq!(provider.entered.load(Ordering::Acquire), initial_calls);
    assert!(
        timeout(std::time::Duration::from_millis(40), stream.next(cancel()))
            .await
            .is_err()
    );
    provider.base.last.store(1, Ordering::Release);
    first.acknowledge().unwrap();
    until(|| provider.active.load(Ordering::Acquire) == 1).await;
    assert!(
        timeout(std::time::Duration::from_millis(40), stream.next(cancel()))
            .await
            .is_err()
    );
    // The established admission duplicate completes without admitting another
    // provider callback behind the active original-operation barrier.
    secondary.update_epoch(next, cancel()).await.unwrap();
    assert_eq!(provider.active.load(Ordering::Acquire), 1);
    assert_eq!(provider.entered.load(Ordering::Acquire), initial_calls + 1);
    provider.release.notify_one();
    let second = timeout(std::time::Duration::from_secs(2), stream.next(cancel()))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second.sequence, 2);
    assert_eq!(provider.active.load(Ordering::Acquire), 0);
    assert!(provider.base.epochs.lock().unwrap().contains(&(next, 1)));
    provider.base.last.store(2, Ordering::Release);
    second.acknowledge().unwrap();
    until(|| secondary.snapshot().progress.applied == 2).await;
    abort_owned(&secondary).await;
    transport.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_epoch_and_data_loss_errors_panics_deadlines_are_terminal_and_disposed() {
    for loss in [false, true] {
        for mode in [1, 2, 3] {
            let provider = Arc::new(ControlledProvider::default());
            let settings = Settings {
                callback_timeout: std::time::Duration::from_millis(100),
                ..Settings::default()
            };
            let e = Engine::bind(
                Actor {
                    partition: Uuid::new_v4(),
                    replica: 1,
                    incarnation: Uuid::new_v4(),
                },
                "127.0.0.1:0",
                provider.clone(),
                settings,
            )
            .unwrap();
            e.change_role(EPOCH, ReplicaRole::Primary, cancel())
                .await
                .unwrap();
            e.update_current_configuration(configuration(vec![], true, 1), cancel())
                .await
                .unwrap();
            let result = if loss {
                provider.loss_mode.store(mode, Ordering::Release);
                e.on_data_loss(cancel()).await.map(|_| ())
            } else {
                provider.epoch_mode.store(mode, Ordering::Release);
                e.update_epoch(
                    Epoch {
                        configuration_number: EPOCH.configuration_number * 2,
                        ..EPOCH
                    },
                    cancel(),
                )
                .await
            };
            assert!(result.is_err());
            until(|| e.snapshot().closed).await;
            assert!(!e.snapshot().ready);
            assert!(e.snapshot().fault.is_some());
            assert_eq!(provider.active.load(Ordering::Acquire), 0);
            assert_eq!(provider.disposed.load(Ordering::Acquire), 2);
            assert!(e
                .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
                .await
                .is_err());
            abort_owned(&e).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canceled_epoch_drain_faults_and_changed_data_loss_resets_assignment_from_provider() {
    let provider = Arc::new(Provider::default());
    let (s, transport, primary, _incoming) = initialized_raw_secondary(provider).await;
    raw_send(&transport, &primary, &s, replication(EPOCH, EPOCH, 1, 1));
    let outstanding = s
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    let cancellation = cancel();
    let update = s.update_epoch(
        Epoch {
            configuration_number: EPOCH.configuration_number * 2,
            ..EPOCH
        },
        cancellation.clone(),
    );
    tokio::pin!(update);
    assert!(timeout(std::time::Duration::from_millis(40), &mut update)
        .await
        .is_err());
    cancellation.cancel();
    assert!(update.await.is_err());
    until(|| s.snapshot().closed).await;
    assert!(outstanding.acknowledge().is_err());
    abort_owned(&s).await;
    transport.shutdown();

    let provider = Arc::new(ControlledProvider::default());
    let p = engine(Uuid::new_v4(), 1, provider.clone());
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    for expected in 1..=4 {
        let mut write = p
            .submit(
                OperationData::new(vec![vec![expected as u8]]).unwrap(),
                cancel(),
            )
            .await
            .unwrap();
        provider.base.last.store(expected, Ordering::Release);
        write.wait(cancel()).await.unwrap();
    }
    assert!(!p.on_data_loss(cancel()).await.unwrap());
    assert_eq!(p.snapshot().progress.assigned, 4);
    provider.recovered.store(1, Ordering::Release);
    provider.changed.store(true, Ordering::Release);
    assert!(p.on_data_loss(cancel()).await.unwrap());
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    let write = p
        .submit(OperationData::new(vec![vec![9]]).unwrap(), cancel())
        .await
        .unwrap();
    assert_eq!(write.sequence, 2);
    abort_owned(&p).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_requests_missing_apply_but_stops_after_full_ack() {
    let partition = Uuid::new_v4();
    let retry = std::time::Duration::from_millis(60);
    let p = engine_with_settings(
        partition,
        1,
        Arc::new(Provider::default()),
        Settings {
            retry,
            ..Settings::default()
        },
    );
    initial_primary(&p).await;
    let (network, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    network.register_peer(&p.endpoint()).unwrap();
    let target = endpoint(&network, partition, 2);
    let mut remote = descriptor(&p);
    remote.replica_id = 2;
    remote.address = target.to_string();
    p.update_current_configuration(configuration(vec![remote], true, 2), cancel())
        .await
        .unwrap();
    let mut write = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    let packet = timeout(std::time::Duration::from_secs(2), incoming.recv_data())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(packet.body, Body::Replication { .. }));
    let ack = |applied| {
        raw_send(
            &network,
            &target,
            &p,
            Body::Ack {
                received: 1,
                applied,
                copy_received: -1,
                copy_applied: -1,
                error: 0,
            },
        )
    };
    ack(0);
    until(|| p.snapshot().peers[0].received == 1).await;
    let request = timeout(std::time::Duration::from_secs(2), incoming.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(request.body, Body::RequestAck);
    assert_eq!(p.snapshot().progress.committed, 0);
    ack(1);
    assert_eq!(write.wait(cancel()).await.unwrap(), 1);
    assert!(
        timeout(retry * 3, incoming.recv()).await.is_err(),
        "idle sender kept polling"
    );
    abort_owned(&p).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_ack_does_not_resend_copy_before_its_retry_deadline() {
    let partition = Uuid::new_v4();
    let p = engine_with_settings(
        partition,
        1,
        Arc::new(Provider::default()),
        Settings {
            retry: std::time::Duration::from_secs(1),
            ..Settings::default()
        },
    );
    initial_primary(&p).await;
    let (network, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    network.register_peer(&p.endpoint()).unwrap();
    let target = endpoint(&network, partition, 2);
    let mut replica = descriptor(&p);
    replica.replica_id = 2;
    replica.address = target.to_string();
    let owner = p.clone();
    let build = tokio::spawn(async move { owner.build_replica(replica, cancel()).await });
    let start = timeout(std::time::Duration::from_secs(2), incoming.recv_control())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(start.body, Body::StartCopy { .. }));
    let ack = |copy| {
        raw_send(
            &network,
            &target,
            &p,
            Body::Ack {
                received: 0,
                applied: 0,
                copy_received: copy,
                copy_applied: copy,
                error: 0,
            },
        )
    };
    ack(0);
    let eos = timeout(std::time::Duration::from_secs(2), incoming.recv_data())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(eos.body, Body::Copy { last: true, .. }));
    ack(0);
    assert!(
        timeout(std::time::Duration::from_millis(100), incoming.recv_data())
            .await
            .is_err()
    );
    ack(-1);
    timeout(std::time::Duration::from_secs(2), build)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    abort_owned(&p).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retransmission_recovers_after_actual_tcp_disconnect_without_send_as_commit() {
    let partition = Uuid::new_v4();
    let p = engine(partition, 1, Arc::new(Provider::default()));
    let (peer, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let destination = endpoint(&peer, partition, 2);
    let mut remote = descriptor(&p);
    remote.replica_id = 2;
    remote.address = destination.to_string();
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![remote], true, 2), cancel())
        .await
        .unwrap();
    let mut write = p
        .submit(OperationData::new(vec![vec![4, 5, 6]]).unwrap(), cancel())
        .await
        .unwrap();
    let first = timeout(std::time::Duration::from_secs(3), incoming.recv_data())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(first.body, Body::Replication { .. }));
    assert_eq!(p.snapshot().progress.committed, 0);
    let address = peer.address().to_owned();
    peer.shutdown();
    let (replacement, mut incoming) = PeerTransport::bind(&address, Settings::default()).unwrap();
    replacement.register_peer(&p.endpoint()).unwrap();
    let retry = timeout(std::time::Duration::from_secs(4), incoming.recv_data())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(retry.body, Body::Replication { ref operations, .. } if operations[0].sequence == 1 && operations[0].data == vec![vec![4,5,6]])
    );
    raw_send(
        &replacement,
        &destination,
        &p,
        Body::Ack {
            received: 1,
            applied: 1,
            copy_received: -1,
            copy_applied: -1,
            error: 0,
        },
    );
    assert_eq!(write.wait(cancel()).await.unwrap(), 1);
    abort_owned(&p).await;
    replacement.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_wire_gaps_duplicates_stale_epochs_actors_and_impossible_receipts() {
    let provider = Arc::new(Provider::default());
    let (s, transport, primary, _incoming) = initialized_raw_secondary(provider.clone()).await;
    raw_send(&transport, &primary, &s, replication(EPOCH, EPOCH, 2, 2));
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert_eq!(s.snapshot().progress.received, 0);
    let older = Epoch {
        configuration_number: 0,
        ..EPOCH
    };
    raw_send(&transport, &primary, &s, replication(older, older, 1, 1));
    let mut impostor = primary.clone();
    impostor.actor.incarnation = Uuid::new_v4();
    raw_send(&transport, &impostor, &s, replication(EPOCH, EPOCH, 1, 1));
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert_eq!(s.snapshot().progress.received, 0);
    raw_send(&transport, &primary, &s, replication(EPOCH, EPOCH, 1, 1));
    raw_send(&transport, &primary, &s, replication(EPOCH, EPOCH, 2, 2));
    let stream = s.replication_stream();
    let first = stream.next(cancel()).await.unwrap().unwrap();
    let second = stream.next(cancel()).await.unwrap().unwrap();
    assert_eq!((first.sequence, second.sequence), (1, 2));
    until(|| s.snapshot().progress.received == 2).await;
    second.acknowledge().unwrap();
    assert_eq!(s.progress().unwrap().last, 2);
    assert_eq!(s.snapshot().progress.applied, 0);
    provider.last.store(2, Ordering::Release);
    first.acknowledge().unwrap();
    until(|| s.snapshot().progress.applied == 2).await;
    abort_owned(&s).await;
    transport.shutdown();

    let (p, s, _) = pair().await;
    p.update_current_configuration(configuration(vec![descriptor(&s)], true, 2), cancel())
        .await
        .unwrap();
    let accepted = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    until(|| s.snapshot().progress.received == 1).await;
    let ack = |received, applied| Body::Ack {
        received,
        applied,
        copy_received: -1,
        copy_applied: -1,
        error: 0,
    };
    s.transport
        .send(Packet {
            from: s.endpoint(),
            to: p.endpoint.actor,
            body: ack(100, 100),
        })
        .unwrap();
    let mut old = s.endpoint();
    old.actor.incarnation = Uuid::new_v4();
    s.transport
        .send(Packet {
            from: old,
            to: p.endpoint.actor,
            body: ack(1, 1),
        })
        .unwrap();
    s.transport
        .send(Packet {
            from: s.endpoint(),
            to: p.endpoint.actor,
            body: ack(0, 0),
        })
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    assert_eq!(p.snapshot().progress.committed, 0);
    assert_eq!(p.snapshot().peers[0].received, 1);
    drop(accepted);
    abort_owned(&p).await;
    abort_owned(&s).await;
}

// R1-R5 regressions promoted from reviews/phase2_repros.rs. The unsafe swap
// now exercises the explicit rejection policy rather than assuming success.
async fn initial_primary(primary: &Engine) {
    primary
        .change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    primary
        .update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
}

async fn build_memory(primary: &Engine, secondary: &Arc<Engine>, provider: &Arc<MemoryProvider>) {
    secondary
        .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    let target = secondary.clone();
    let provider = provider.clone();
    let copier = tokio::spawn(async move {
        while let Some(op) = target.copy_stream().next(cancel()).await.unwrap() {
            provider.apply_copy(&op.data).unwrap();
            op.acknowledge().unwrap();
        }
    });
    primary
        .build_replica(descriptor(secondary), cancel())
        .await
        .unwrap();
    copier.await.unwrap();
    secondary
        .change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
}

fn mutation(id: &str, value: &str) -> OperationData {
    Mutation {
        id: id.into(),
        key: "key".into(),
        value: value.into(),
    }
    .operation()
    .unwrap()
}

async fn apply_memory(engine: &Engine, provider: &MemoryProvider, sequence: i64) -> Operation {
    let op = timeout(
        std::time::Duration::from_secs(2),
        engine.replication_stream().next(cancel()),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(op.sequence, sequence);
    provider.apply_replication(op.sequence, &op.data).unwrap();
    op.acknowledge().unwrap();
    op
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_demotion_then_promotion_drains_the_pending_tail_without_sequence_reuse() {
    let partition = Uuid::new_v4();
    let ap = MemoryProvider::new();
    let bp = MemoryProvider::new();
    let a = engine(partition, 1, ap.clone());
    let b = Engine::bind(
        Actor {
            partition,
            replica: 2,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        bp.clone(),
        Settings {
            provider_operations: 1,
            ..Settings::default()
        },
    )
    .unwrap();
    initial_primary(&a).await;
    build_memory(&a, &b, &bp).await;
    a.update_current_configuration(configuration(vec![descriptor(&b)], true, 2), cancel())
        .await
        .unwrap();
    let one = mutation("one", "committed");
    let mut write = a.submit(one.clone(), cancel()).await.unwrap();
    ap.apply_replication(write.sequence, &one).unwrap();
    let held = apply_memory(&b, &bp, 1).await;
    write.wait(cancel()).await.unwrap();

    // Keep the already-ACKed capture, exactly as in the review reproduction:
    // B receives the old tail but its one-capture budget prevents dispatch.
    let old = mutation("old-tail", "old");
    let mut ambiguous = a.submit(old.clone(), cancel()).await.unwrap();
    ap.apply_replication(2, &old).unwrap();
    until(|| b.snapshot().progress.received == 2).await;
    assert_eq!(b.snapshot().progress.applied, 1);
    assert_eq!(a.snapshot().progress.committed, 1);
    assert!(a
        .change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .is_err());
    assert_eq!(a.snapshot().role, ReplicaRole::Primary);
    assert_eq!(a.snapshot().epoch, Some(EPOCH));
    assert_eq!(a.snapshot().progress.assigned, 2);
    assert!(a.snapshot().owned_operations > 0);
    assert!(a.snapshot().fault.is_none());

    let promotion = b.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel());
    tokio::pin!(promotion);
    assert!(
        timeout(std::time::Duration::from_millis(80), &mut promotion)
            .await
            .is_err()
    );
    drop(held);
    drop(apply_memory(&b, &bp, 2).await);
    assert_eq!(ambiguous.wait(cancel()).await.unwrap(), 2);
    promotion.await.unwrap();
    until(|| b.snapshot().role == ReplicaRole::Primary).await;
    assert_eq!(b.snapshot().progress.assigned, 2);
    let mut current = configuration(vec![descriptor(&a)], true, 2);
    current.epoch = NEXT_EPOCH;
    b.update_current_configuration(current, cancel())
        .await
        .unwrap();
    let replacement = mutation("new-tail", "new");
    let mut committed = b.submit(replacement.clone(), cancel()).await.unwrap();
    assert_eq!(committed.sequence, 3);
    bp.apply_replication(3, &replacement).unwrap();
    // The divergent real maps may exist as ambiguous local history, but can
    // never acquire the successful two-member result from the original repro.
    assert_ne!(ap.snapshot().values, bp.snapshot().values);
    assert!(timeout(
        std::time::Duration::from_millis(150),
        committed.wait(cancel())
    )
    .await
    .is_err());
    assert_eq!(a.snapshot().progress.committed, 2);
    assert!(b.snapshot().progress.committed <= 2);
    assert_eq!(b.snapshot().progress.client_completed, 2);
    assert_eq!(ap.snapshot().values["key"], "old");
    abort_owned(&a).await;
    abort_owned(&b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demoted_primary_retains_history_until_needed_for_new_secondary_traffic() {
    let partition = Uuid::new_v4();
    let provider = Arc::new(Provider::default());
    let p = engine_with_settings(
        partition,
        1,
        provider.clone(),
        Settings {
            queue_operations: 1,
            ..Settings::default()
        },
    );
    let (network, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let remote = endpoint(&network, partition, 2);
    network.register_peer(&p.endpoint()).unwrap();
    let mut peer = descriptor(&p);
    peer.replica_id = 2;
    peer.address = remote.to_string();
    // A missing receive vote pins history without a second sender competing
    // for the fixture's single outbound slot.
    let unavailable = ReplicaInformation {
        replica_id: 3,
        up: false,
        ready: false,
        address: String::new(),
        ..peer.clone()
    };
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![peer, unavailable], true, 2), cancel())
        .await
        .unwrap();
    let mut write = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    provider.last.store(1, Ordering::Release);
    timeout(std::time::Duration::from_secs(2), incoming.recv_data())
        .await
        .unwrap()
        .unwrap();
    raw_send(
        &network,
        &remote,
        &p,
        Body::Ack {
            received: 1,
            applied: 1,
            copy_received: -1,
            copy_applied: -1,
            error: 0,
        },
    );
    assert_eq!(
        timeout(std::time::Duration::from_secs(2), write.wait(cancel()))
            .await
            .unwrap()
            .unwrap(),
        1
    );
    p.change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    assert_eq!(
        p.progress().unwrap(),
        ReplicationProgress { first: 1, last: 1 }
    );
    assert_eq!(p.snapshot().owned_operations, 1);

    let operation = retry_raw_operation(
        &p,
        &network,
        &remote,
        replication(NEXT_EPOCH, NEXT_EPOCH, 2, 2),
        p.replication_stream(),
    )
    .await;
    assert_eq!(operation.sequence, 2);
    until(|| p.snapshot().progress.received == 2).await;
    assert_eq!(p.snapshot().progress.first_retained, 2);
    provider.last.store(2, Ordering::Release);
    operation.acknowledge().unwrap();
    drop(operation);
    p.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    assert_eq!(
        p.progress().unwrap(),
        ReplicationProgress { first: 2, last: 2 }
    );
    abort_owned(&p).await;
    network.shutdown_checked().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_demotion_preserves_accepted_completion_for_drain_and_retry() {
    let partition = Uuid::new_v4();
    let ap = MemoryProvider::new();
    let bp = MemoryProvider::new();
    let a = engine(partition, 1, ap.clone());
    let b = engine(partition, 2, bp.clone());
    initial_primary(&a).await;
    build_memory(&a, &b, &bp).await;
    a.update_current_configuration(configuration(vec![descriptor(&b)], true, 2), cancel())
        .await
        .unwrap();
    let one = mutation("accepted", "one");
    let mut write = a.submit(one.clone(), cancel()).await.unwrap();
    ap.apply_replication(1, &one).unwrap();
    until(|| b.snapshot().progress.received == 1).await;
    assert!(a
        .change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .is_err());
    let canceled = cancel();
    canceled.cancel();
    assert!(write.wait(canceled).await.is_err());
    drop(apply_memory(&b, &bp, 1).await);
    assert_eq!(
        timeout(std::time::Duration::from_secs(2), write.wait(cancel()))
            .await
            .unwrap()
            .unwrap(),
        1
    );
    a.change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    until(|| a.snapshot().role == ReplicaRole::ActiveSecondary).await;
    assert_eq!(a.snapshot().progress.applied, 1);
    assert_eq!(ap.snapshot().values, bp.snapshot().values);
    assert_eq!(ap.snapshot().results, bp.snapshot().results);
    abort_owned(&a).await;
    abort_owned(&b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_primary_none_cancels_pending_without_commit_or_provider_reconciliation() {
    let (p, s, provider) = pair().await;
    p.update_current_configuration(configuration(vec![descriptor(&s)], true, 2), cancel())
        .await
        .unwrap();
    let mut accepted = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    until(|| s.snapshot().progress.received == 1).await;
    assert_eq!(p.snapshot().progress.committed, 0);
    // The local provider has not applied the write either; terminal close must
    // not impose equality with assigned or call reconciliation to invent it.
    assert_eq!(provider.last.load(Ordering::Acquire), 0);
    p.change_role(NEXT_EPOCH, ReplicaRole::None, cancel())
        .await
        .unwrap();
    assert!(accepted.wait(cancel()).await.is_err());
    let snapshot = p.snapshot();
    assert_eq!(snapshot.role, ReplicaRole::None);
    assert_eq!(snapshot.progress.assigned, 1);
    assert_eq!(snapshot.progress.committed, 0);
    assert_eq!(snapshot.progress.retained_operations, 0);
    assert!(snapshot.peers.is_empty());
    assert_eq!(provider.last.load(Ordering::Acquire), 0);
    abort_owned(&p).await;
    abort_owned(&s).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continuing_third_secondary_accepts_the_new_primary() {
    let partition = Uuid::new_v4();
    let ap = MemoryProvider::new();
    let bp = MemoryProvider::new();
    let cp = MemoryProvider::new();
    let a = engine(partition, 1, ap.clone());
    let b = engine(partition, 2, bp.clone());
    let c = engine(partition, 3, cp.clone());
    initial_primary(&a).await;
    build_memory(&a, &b, &bp).await;
    build_memory(&a, &c, &cp).await;
    a.update_current_configuration(
        configuration(vec![descriptor(&b), descriptor(&c)], true, 3),
        cancel(),
    )
    .await
    .unwrap();
    let one = mutation("one", "committed");
    let mut write = a.submit(one.clone(), cancel()).await.unwrap();
    ap.apply_replication(1, &one).unwrap();
    drop(apply_memory(&b, &bp, 1).await);
    drop(apply_memory(&c, &cp, 1).await);
    write.wait(cancel()).await.unwrap();
    a.change_role(NEXT_EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    b.change_role(NEXT_EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    c.update_epoch(NEXT_EPOCH, cancel()).await.unwrap();
    let mut current = configuration(vec![descriptor(&a), descriptor(&c)], true, 3);
    current.epoch = NEXT_EPOCH;
    b.update_current_configuration(current, cancel())
        .await
        .unwrap();
    let two = mutation("two", "new-primary");
    let mut write = b.submit(two.clone(), cancel()).await.unwrap();
    bp.apply_replication(2, &two).unwrap();
    drop(apply_memory(&a, &ap, 2).await);
    drop(apply_memory(&c, &cp, 2).await);
    assert_eq!(
        timeout(std::time::Duration::from_secs(2), write.wait(cancel()))
            .await
            .unwrap()
            .unwrap(),
        2
    );
    assert_eq!(ap.snapshot().values, bp.snapshot().values);
    assert_eq!(cp.snapshot().values, bp.snapshot().values);
    assert_eq!(ap.snapshot().results, cp.snapshot().results);
    until(|| a.snapshot().progress.applied == 2 && c.snapshot().progress.applied == 2).await;
    assert_eq!(a.snapshot().progress.applied, 2);
    assert_eq!(c.snapshot().progress.applied, 2);
    abort_owned(&a).await;
    abort_owned(&b).await;
    abort_owned(&c).await;
}

async fn copying_raw_secondary(
    epoch: Epoch,
    provider: Arc<dyn IStateProvider>,
    settings: Settings,
) -> (Arc<Engine>, PeerTransport, Endpoint, Incoming) {
    let partition = Uuid::new_v4();
    let secondary = Engine::bind(
        Actor {
            partition,
            replica: 2,
            incarnation: Uuid::new_v4(),
        },
        "127.0.0.1:0",
        provider,
        settings,
    )
    .unwrap();
    secondary
        .change_role(epoch, ReplicaRole::IdleSecondary, cancel())
        .await
        .unwrap();
    let (network, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let primary = endpoint(&network, partition, 1);
    network.register_peer(&secondary.endpoint()).unwrap();
    raw_send(
        &network,
        &primary,
        &secondary,
        Body::StartCopy {
            epoch,
            target: 2,
            start: 1,
        },
    );
    timeout(std::time::Duration::from_secs(2), incoming.recv_control())
        .await
        .unwrap()
        .unwrap();
    (secondary, network, primary, incoming)
}

fn copy_item(epoch: Epoch, sequence: i64, data: Vec<Vec<u8>>, last: bool) -> Body {
    Body::Copy {
        epoch,
        target: 2,
        sequence,
        data,
        last,
    }
}

fn replication_data(primary: Epoch, original: Epoch, sequence: i64, data: &OperationData) -> Body {
    Body::Replication {
        primary_epoch: primary,
        operation_epoch: original,
        operations: vec![WireOperation {
            sequence,
            kind: NativeOperationKind::Normal,
            atomic_group: -1,
            data: data.to_segments(),
        }],
        batch_end: sequence,
        completed: 0,
    }
}

async fn retry_raw_operation(
    secondary: &Engine,
    network: &PeerTransport,
    primary: &Endpoint,
    body: Body,
    stream: Arc<OperationStream>,
) -> Operation {
    let next = stream.next(cancel());
    tokio::pin!(next);
    timeout(std::time::Duration::from_secs(5), async {
        let mut retry = interval(std::time::Duration::from_millis(20));
        loop {
            tokio::select! {
                result = &mut next => return result.unwrap().unwrap(),
                _ = retry.tick() => raw_send(network, primary, secondary, body.clone()),
            }
        }
    })
    .await
    .unwrap()
}

async fn retry_raw_eos(secondary: &Engine, network: &PeerTransport, primary: &Endpoint, end: i64) {
    timeout(std::time::Duration::from_secs(5), async {
        while !secondary.snapshot().copy_done {
            raw_send(
                network,
                primary,
                secondary,
                copy_item(EPOCH, end, vec![], true),
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_admitted_secondary_events_schedule_acknowledgments() {
    let (s, network, primary, mut incoming) = copying_raw_secondary(
        EPOCH,
        Arc::new(Provider::default()),
        Settings {
            retry: std::time::Duration::from_millis(20),
            ..Settings::default()
        },
    )
    .await;
    // The helper consumed the initial StartCopy ACK. Neither an unrelated
    // actor nor the retry clock should solicit another one.
    let mut other = primary.clone();
    other.actor.incarnation = Uuid::new_v4();
    raw_send(&network, &other, &s, Body::RequestAck);
    assert!(timeout(
        std::time::Duration::from_millis(80),
        incoming.recv_control()
    )
    .await
    .is_err());
    raw_send(&network, &primary, &s, Body::RequestAck);
    assert!(matches!(
        timeout(std::time::Duration::from_secs(2), incoming.recv_control())
            .await
            .unwrap()
            .unwrap()
            .body,
        Body::Ack {
            copy_received: 0,
            copy_applied: 0,
            ..
        }
    ));
    raw_send(&network, &primary, &s, copy_item(EPOCH, 1, vec![], true));
    assert!(matches!(
        timeout(std::time::Duration::from_secs(2), incoming.recv_control())
            .await
            .unwrap()
            .unwrap()
            .body,
        Body::Ack {
            copy_received: -1,
            copy_applied: -1,
            ..
        }
    ));
    abort_owned(&s).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_from_a_newer_epoch_faults_instead_of_continuing_the_old_snapshot() {
    let (s, network, primary, _incoming) =
        copying_raw_secondary(EPOCH, Arc::new(Provider::default()), Settings::default()).await;
    raw_send(
        &network,
        &primary,
        &s,
        copy_item(NEXT_EPOCH, 1, vec![], true),
    );
    until(|| s.snapshot().fault.is_some()).await;
    assert!(!s.snapshot().copy_done);
    abort_owned(&s).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_rebinding_requires_node_accepted_newer_epoch_and_fences_old_actor() {
    let provider = Arc::new(Provider::default());
    let (s, old_network, old_primary, _old_incoming) =
        initialized_raw_secondary(provider.clone()).await;
    s.change_role(EPOCH, ReplicaRole::ActiveSecondary, cancel())
        .await
        .unwrap();
    let (new_network, _new_incoming) =
        PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let new_primary = endpoint(&new_network, s.endpoint.actor.partition, 3);
    new_network.register_peer(&s.endpoint()).unwrap();
    for (epoch, original) in [(EPOCH, EPOCH), (NEXT_EPOCH, EPOCH)] {
        raw_send(
            &new_network,
            &new_primary,
            &s,
            replication(epoch, original, 1, 3),
        );
    }
    assert!(timeout(
        std::time::Duration::from_millis(60),
        s.replication_stream().next(cancel())
    )
    .await
    .is_err());
    assert_eq!(s.snapshot().progress.received, 0);
    s.update_epoch(NEXT_EPOCH, cancel()).await.unwrap();
    raw_send(
        &old_network,
        &old_primary,
        &s,
        replication(EPOCH, EPOCH, 1, 1),
    );
    let future = Epoch {
        configuration_number: NEXT_EPOCH.configuration_number + EPOCH.configuration_number,
        ..EPOCH
    };
    raw_send(
        &new_network,
        &new_primary,
        &s,
        replication(future, EPOCH, 1, 3),
    );
    assert!(timeout(
        std::time::Duration::from_millis(60),
        s.replication_stream().next(cancel())
    )
    .await
    .is_err());
    assert_eq!(s.snapshot().progress.received, 0);
    raw_send(
        &new_network,
        &new_primary,
        &s,
        replication(NEXT_EPOCH, EPOCH, 1, 3),
    );
    let op = timeout(
        std::time::Duration::from_secs(2),
        s.replication_stream().next(cancel()),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(op.data.to_segments(), vec![vec![3]]);
    provider.last.store(1, Ordering::Release);
    op.acknowledge().unwrap();
    until(|| s.snapshot().progress.applied == 1).await;
    // Even the formerly legitimate actor cannot take the binding back by
    // claiming the same accepted epoch after the new actor has been selected.
    raw_send(
        &old_network,
        &old_primary,
        &s,
        replication(NEXT_EPOCH, EPOCH, 2, 1),
    );
    assert!(timeout(
        std::time::Duration::from_millis(60),
        s.replication_stream().next(cancel())
    )
    .await
    .is_err());
    raw_send(
        &new_network,
        &new_primary,
        &s,
        replication(NEXT_EPOCH, EPOCH, 2, 3),
    );
    let op = s
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(op.sequence, 2);
    assert_eq!(op.data.to_segments(), vec![vec![3]]);
    assert!(s.snapshot().fault.is_none());
    abort_owned(&s).await;
    old_network.shutdown();
    new_network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_operation_epoch_may_precede_start_copy_primary_epoch() {
    // Exercise the real provider's monotonic epoch check, not a permissive
    // provider that accepts an accidental E2 -> E1 callback regression.
    let future = Epoch {
        configuration_number: NEXT_EPOCH.configuration_number + EPOCH.configuration_number,
        ..EPOCH
    };
    for (original, advance_node) in [
        (EPOCH, false),
        (EPOCH, true),
        (NEXT_EPOCH, false),
        (future, true),
    ] {
        let provider = MemoryProvider::new();
        let (s, network, primary, _incoming) =
            copying_raw_secondary(NEXT_EPOCH, provider.clone(), Settings::default()).await;
        assert_eq!(provider.snapshot().epoch_configuration, 0);
        raw_send(
            &network,
            &primary,
            &s,
            copy_item(NEXT_EPOCH, 1, vec![], true),
        );
        until(|| s.snapshot().copy_done).await;
        // A node epoch control (including a duplicate) is not a provider
        // original-epoch barrier. Stale primary packets are still rejected.
        let accepted = if advance_node { future } else { NEXT_EPOCH };
        s.update_epoch(accepted, cancel()).await.unwrap();
        assert_eq!(provider.snapshot().epoch_configuration, 0);
        let one = mutation("historical", "one");
        let stale = if advance_node { NEXT_EPOCH } else { EPOCH };
        raw_send(
            &network,
            &primary,
            &s,
            replication_data(stale, original.min(stale), 1, &one),
        );
        assert!(timeout(
            std::time::Duration::from_millis(40),
            s.replication_stream().next(cancel())
        )
        .await
        .is_err());
        raw_send(
            &network,
            &primary,
            &s,
            replication_data(accepted, original, 1, &one),
        );
        let first = timeout(
            std::time::Duration::from_secs(2),
            s.replication_stream().next(cancel()),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(first.epoch, original);
        assert_eq!(first.sequence, 1);
        assert_eq!(
            provider.snapshot().epoch_configuration,
            if original > NEXT_EPOCH {
                original.configuration_number
            } else {
                0
            }
        );
        let two = mutation("successor", "two");
        raw_send(
            &network,
            &primary,
            &s,
            replication_data(future, future, 2, &two),
        );
        until(|| s.snapshot().progress.received == 2).await;
        if original < future {
            assert!(timeout(
                std::time::Duration::from_millis(40),
                s.replication_stream().next(cancel())
            )
            .await
            .is_err());
            assert_eq!(provider.snapshot().epoch_configuration, 0);
        }
        provider.apply_replication(1, &first.data).unwrap();
        first.acknowledge().unwrap();
        drop(first);
        let second = timeout(
            std::time::Duration::from_secs(2),
            s.replication_stream().next(cancel()),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(second.sequence, 2);
        assert_eq!(
            provider.snapshot().epoch_configuration,
            future.configuration_number
        );
        provider.apply_replication(2, &second.data).unwrap();
        second.acknowledge().unwrap();
        until(|| s.snapshot().progress.applied == 2).await;
        assert_eq!(provider.snapshot().values["key"], "two");
        assert!(s.snapshot().fault.is_none());
        abort_owned(&s).await;
        network.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_an_acked_capture_wakes_blocked_delivery_without_network_or_retry() {
    let (s, network, primary, mut incoming) = copying_raw_secondary(
        EPOCH,
        Arc::new(Provider::default()),
        Settings {
            provider_operations: 1,
            retry: std::time::Duration::from_secs(2),
            ..Settings::default()
        },
    )
    .await;
    let stream = s.copy_stream();
    for sequence in 1..=2 {
        raw_send(
            &network,
            &primary,
            &s,
            copy_item(EPOCH, sequence, vec![vec![1]], false),
        );
    }
    let held = timeout(std::time::Duration::from_secs(2), stream.next(cancel()))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(held.sequence, 1);
    held.acknowledge().unwrap();
    // Wait for the owner to process both packets and the service ACK while
    // the application still owns the only capture slot.
    timeout(std::time::Duration::from_secs(2), async {
        loop {
            if matches!(
                incoming.recv_control().await.unwrap().body,
                Body::Ack {
                    copy_received: 2,
                    copy_applied: 1,
                    ..
                }
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    until(|| s.snapshot().dispatched_unacknowledged == 0).await;
    assert_eq!(s.snapshot().operation_captures, 1);
    drop(held);
    let next = timeout(std::time::Duration::from_millis(500), stream.next(cancel()))
        .await
        .expect("dispatch stalled until the retry timer")
        .unwrap()
        .unwrap();
    assert_eq!(next.sequence, 2);
    next.acknowledge().unwrap();
    drop(next);
    abort_owned(&s).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replication_drains_and_crosses_an_epoch_while_copy_is_still_open() {
    let provider = Arc::new(Provider::default());
    let (s, network, primary, mut incoming) =
        copying_raw_secondary(EPOCH, provider.clone(), Settings::default()).await;
    let copy = retry_raw_operation(
        &s,
        &network,
        &primary,
        copy_item(EPOCH, 1, vec![vec![7]], false),
        s.copy_stream(),
    )
    .await;
    raw_send(
        &network,
        &primary,
        &s,
        replication(NEXT_EPOCH, NEXT_EPOCH, 2, 2),
    );
    raw_send(&network, &primary, &s, replication(NEXT_EPOCH, EPOCH, 1, 1));
    until(|| s.snapshot().progress.received == 2).await;
    let stream = s.replication_stream();
    let first = timeout(std::time::Duration::from_secs(2), stream.next(cancel()))
        .await
        .expect("replication cannot depend on copy EOS")
        .unwrap()
        .unwrap();
    assert_eq!(first.sequence, 1);
    assert!(provider.epochs.lock().unwrap().is_empty());
    provider.last.store(1, Ordering::Release);
    first.acknowledge().unwrap();
    let second = timeout(std::time::Duration::from_secs(2), stream.next(cancel()))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second.sequence, 2);
    assert_eq!(*provider.epochs.lock().unwrap(), [(NEXT_EPOCH, 1)]);
    provider.last.store(2, Ordering::Release);
    second.acknowledge().unwrap();
    timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Body::Ack {
                received: 2,
                applied: 2,
                copy_received,
                copy_applied,
                ..
            } = incoming.recv_control().await.unwrap().body
            {
                assert_eq!((copy_received, copy_applied), (1, 0));
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(s.snapshot().progress.applied, 2);
    assert!(!s.snapshot().copy_done);
    raw_send(&network, &primary, &s, copy_item(EPOCH, 2, vec![], true));
    assert!(s.copy_stream().next(cancel()).await.unwrap().is_none());
    assert!(!s.snapshot().copy_done);
    copy.acknowledge().unwrap();
    until(|| s.snapshot().copy_done).await;
    abort_owned(&s).await;
    network.shutdown_checked().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_replication_cannot_starve_copy_eos_forever() {
    let (s, network, primary, _incoming) = copying_raw_secondary(
        EPOCH,
        Arc::new(Provider::default()),
        Settings {
            queue_operations: 2,
            ..Settings::default()
        },
    )
    .await;
    for sequence in 1..=2 {
        raw_send(
            &network,
            &primary,
            &s,
            replication(EPOCH, EPOCH, sequence, 42),
        );
    }
    until(|| s.snapshot().progress.received == 1).await;
    assert_eq!(s.shared.budget.operations.available_permits(), 1);
    for _ in 0..3 {
        raw_send(&network, &primary, &s, copy_item(EPOCH, 1, vec![], true));
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    until(|| s.snapshot().copy_done).await;
    assert_eq!(s.snapshot().progress.applied, 0);
    assert_eq!(s.snapshot().progress.received, 1);
    assert!(s.snapshot().owned_operations <= 2);
    assert!(!s.snapshot().closed);
    raw_send(&network, &primary, &s, replication(EPOCH, EPOCH, 2, 42));
    until(|| s.snapshot().progress.received == 2).await;
    let op = s
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(op.sequence, 1);
    abort_owned(&s).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_replication_cannot_starve_copy_items_under_operation_or_byte_exhaustion() {
    for (operation_limit, bytes_exhausted) in [(1, false), (2, false), (8, true)] {
        let settings = if bytes_exhausted {
            Settings {
                operation_bytes: 2048,
                queue_bytes: 4096,
                queue_operations: operation_limit,
                ..Settings::default()
            }
        } else {
            Settings {
                queue_operations: operation_limit,
                ..Settings::default()
            }
        };
        let bytes = if bytes_exhausted { 1800 } else { 1 };
        let data = OperationData::new(vec![vec![42; bytes]]).unwrap();
        let provider = Arc::new(Provider::default());
        let (s, network, primary, _incoming) =
            copying_raw_secondary(EPOCH, provider.clone(), settings.clone()).await;
        let total = operation_limit.min(2) as i64;
        let staged = if bytes_exhausted {
            0
        } else {
            operation_limit.saturating_sub(1).min(2) as i64
        };
        let sending_epoch = if bytes_exhausted { NEXT_EPOCH } else { EPOCH };
        for sequence in 1..=total {
            raw_send(
                &network,
                &primary,
                &s,
                replication_data(sending_epoch, EPOCH, sequence, &data),
            );
        }
        let copy = retry_raw_operation(
            &s,
            &network,
            &primary,
            copy_item(EPOCH, 1, data.to_segments(), false),
            s.copy_stream(),
        )
        .await;
        assert_eq!(copy.data, data);
        assert_eq!(s.snapshot().progress.received, staged);
        assert!(!s.snapshot().copy_done);
        assert_eq!(s.snapshot().owned_operations, staged as usize + 1);
        assert!(s.snapshot().owned_operations <= settings.queue_operations);
        assert!(s.snapshot().owned_bytes <= settings.queue_bytes);
        raw_send(&network, &primary, &s, copy_item(EPOCH, 2, vec![], true));
        assert!(timeout(
            std::time::Duration::from_secs(2),
            s.copy_stream().next(cancel())
        )
        .await
        .expect("the null marker must not require an extra data slot")
        .unwrap()
        .is_none());
        assert!(!s.snapshot().copy_done);
        assert_eq!(s.snapshot().progress.applied, 0);
        copy.acknowledge().unwrap();
        until(|| s.snapshot().copy_done).await;
        // Staged replication can now dispatch even while the caller holds
        // the acknowledged copy capture and its byte charge.
        assert_eq!(s.snapshot().dispatched_unacknowledged, staged as usize);
        assert_eq!(
            s.snapshot().owned_bytes,
            (staged as usize + 1) * data.retained_bytes()
        );
        drop(copy);
        assert!(s.copy_stream().next(cancel()).await.unwrap().is_none());
        for sequence in 1..=total {
            let op = retry_raw_operation(
                &s,
                &network,
                &primary,
                replication_data(sending_epoch, EPOCH, sequence, &data),
                s.replication_stream(),
            )
            .await;
            assert_eq!(op.sequence, sequence);
            assert_eq!(op.data, data);
            provider.last.store(sequence, Ordering::Release);
            op.acknowledge().unwrap();
        }
        until(|| s.snapshot().progress.applied == total).await;
        assert!(s.snapshot().owned_operations <= settings.queue_operations);
        assert!(s.snapshot().owned_bytes <= settings.queue_bytes);
        assert!(s.snapshot().fault.is_none());
        abort_owned(&s).await;
        assert_eq!(s.snapshot().owned_operations, 0);
        assert_eq!(s.snapshot().owned_bytes, 0);
        network.shutdown();
    }
}

async fn aggregate_copy_snapshot(settings: Settings, bytes: usize) -> EngineSnapshot {
    let (secondary, network, primary, _incoming) =
        copying_raw_secondary(EPOCH, MemoryProvider::new(), settings).await;
    let data = OperationData::new(vec![vec![42; bytes]]).unwrap();
    for sequence in 1..=2 {
        raw_send(
            &network,
            &primary,
            &secondary,
            replication_data(EPOCH, EPOCH, sequence, &data),
        );
    }
    let capture = retry_raw_operation(
        &secondary,
        &network,
        &primary,
        copy_item(EPOCH, 1, data.to_segments(), false),
        secondary.copy_stream(),
    )
    .await;
    let snapshot = secondary.snapshot();
    assert_eq!(capture.data, data);
    assert!(!snapshot.copy_done);
    assert_eq!(snapshot.progress.applied, 0);
    drop(capture);
    abort_owned(&secondary).await;
    assert_eq!(secondary.snapshot().owned_operations, 0);
    assert_eq!(secondary.snapshot().owned_bytes, 0);
    network.shutdown();
    snapshot
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregate_engine_operation_limit_is_not_doubled_during_copy() {
    let snapshot = aggregate_copy_snapshot(
        Settings {
            queue_operations: 2,
            // An unpolled replication stream must not take the only capture
            // away from a service that drains copy first.
            provider_operations: 1,
            ..Settings::default()
        },
        1,
    )
    .await;
    assert!(snapshot.owned_operations <= 2, "{snapshot:?}");
    assert_eq!(snapshot.progress.received, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregate_engine_byte_limit_is_not_doubled_during_copy() {
    let snapshot = aggregate_copy_snapshot(
        Settings {
            operation_bytes: 2048,
            queue_bytes: 4096,
            queue_operations: 8,
            ..Settings::default()
        },
        1800,
    )
    .await;
    assert!(snapshot.owned_bytes <= 4096, "{snapshot:?}");
    assert_eq!(snapshot.progress.received, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_submit_attempts_cannot_consume_incoming_copy_reservation_or_capture_charge() {
    for bytes_exhausted in [false, true] {
        let settings = if bytes_exhausted {
            Settings {
                operation_bytes: 2048,
                operation_segments: 64,
                queue_bytes: 4096,
                queue_operations: 8,
                ..Settings::default()
            }
        } else {
            Settings {
                queue_operations: 2,
                ..Settings::default()
            }
        };
        let (s, network, primary, _incoming) =
            copying_raw_secondary(EPOCH, MemoryProvider::new(), settings.clone()).await;
        let data =
            OperationData::new(vec![vec![42; if bytes_exhausted { 600 } else { 1 }]]).unwrap();
        let copy_data = if bytes_exhausted {
            let mut segments = vec![vec![42; settings.operation_bytes]];
            segments.resize(settings.operation_segments, vec![]);
            OperationData::with_settings(segments, &settings).unwrap()
        } else {
            data.clone()
        };
        raw_send(
            &network,
            &primary,
            &s,
            replication_data(EPOCH, EPOCH, 1, &data),
        );
        until(|| s.snapshot().progress.received == 1).await;
        let start = Arc::new(tokio::sync::Barrier::new(9));
        let captured = Arc::new(tokio::sync::Barrier::new(9));
        let mut attempts = JoinSet::new();
        for _ in 0..8 {
            let s = s.clone();
            let data = data.clone();
            let start = start.clone();
            let captured = captured.clone();
            let settings = settings.clone();
            attempts.spawn(async move {
                start.wait().await;
                for phase in 0..2 {
                    if phase == 1 {
                        captured.wait().await;
                    }
                    for _ in 0..32 {
                        assert!(s.submit(data.clone(), cancel()).await.is_err());
                        let snapshot = s.snapshot();
                        assert!(snapshot.owned_operations <= settings.queue_operations);
                        assert!(snapshot.owned_bytes <= settings.queue_bytes);
                        tokio::task::yield_now().await;
                    }
                }
            });
        }
        start.wait().await;
        raw_send(
            &network,
            &primary,
            &s,
            replication_data(EPOCH, EPOCH, 2, &data),
        );
        let copy = retry_raw_operation(
            &s,
            &network,
            &primary,
            copy_item(EPOCH, 1, copy_data.to_segments(), false),
            s.copy_stream(),
        )
        .await;
        assert_eq!(copy.data, copy_data);
        assert_eq!(s.snapshot().progress.received, 1);
        captured.wait().await;
        while let Some(result) = attempts.join_next().await {
            result.unwrap();
        }
        copy.acknowledge().unwrap();
        until(|| s.snapshot().dispatched_unacknowledged == 0).await;
        assert_eq!(s.snapshot().owned_operations, 2);
        assert_eq!(
            s.snapshot().owned_bytes,
            data.retained_bytes() + copy_data.retained_bytes()
        );
        drop(copy);
        retry_raw_eos(&s, &network, &primary, 2).await;
        abort_owned(&s).await;
        assert_eq!(s.snapshot().owned_operations, 0);
        assert_eq!(s.snapshot().owned_bytes, 0);
        network.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outgoing_budget_repro_requires_eos_or_explicit_preassignment_write_rejection() {
    let partition = Uuid::new_v4();
    let source = Arc::new(SnapshotProvider::default());
    source.snapshots.store(true, Ordering::Release);
    let settings = Settings {
        operation_bytes: 2048,
        operation_segments: 1024,
        queue_bytes: 4096,
        queue_operations: 8,
        retry: std::time::Duration::from_millis(20),
        ..Settings::default()
    };
    let p = engine_with_settings(partition, 1, source.clone(), settings.clone());
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    let (network, mut incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    network.register_peer(&p.endpoint()).unwrap();
    let target = endpoint(&network, partition, 2);
    let mut replica = descriptor(&p);
    replica.replica_id = 2;
    replica.address = target.to_string();
    let owner = p.clone();
    let build = tokio::spawn(async move { owner.build_replica(replica, cancel()).await });
    timeout(std::time::Duration::from_secs(2), async {
        loop {
            if matches!(
                incoming.recv_control().await.unwrap().body,
                Body::StartCopy { .. }
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    let ack = |received, copy_received| {
        raw_send(
            &network,
            &target,
            &p,
            Body::Ack {
                received,
                applied: received,
                copy_received,
                copy_applied: copy_received,
                error: 0,
            },
        )
    };
    ack(0, 0);
    let first = timeout(std::time::Duration::from_secs(2), incoming.recv_data())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        first.body,
        Body::Copy {
            sequence: 1,
            last: false,
            ..
        }
    ));
    let data = OperationData::new(vec![vec![7; 1800]]).unwrap();
    let accepted = match p.submit(data.clone(), cancel()).await {
        Ok(mut write) => {
            assert_eq!(write.sequence, 1);
            source.record(1);
            assert_eq!(write.wait(cancel()).await.unwrap(), 1);
            Some(write)
        }
        Err(error) if error.kind() == fube_core::ErrorKind::ReplicationQueueFull => {
            assert_eq!(p.snapshot().progress.assigned, 0);
            assert_eq!(p.snapshot().progress.committed, 0);
            None
        }
        Err(error) => panic!("unexpected admission failure: {error}"),
    };
    let assigned = i64::from(accepted.is_some());
    ack(0, 1);
    source.eos.add_permits(1);
    // This is the R8 oracle: withhold the replication receipt until actual EOS,
    // not indefinitely calling a stable permit cycle acceptable backpressure.
    timeout(std::time::Duration::from_secs(2), async {
        loop {
            let snapshot = p.snapshot();
            assert!(snapshot.owned_operations <= settings.queue_operations);
            assert!(snapshot.owned_bytes <= settings.queue_bytes);
            let packet = incoming.recv().await.expect("peer closed before copy EOS");
            if matches!(
                packet.body,
                Body::Copy {
                    sequence: 2,
                    last: true,
                    ..
                }
            ) {
                break;
            }
        }
    })
    .await
    .expect("retained write starved outgoing EOS enumeration");
    until(|| p.snapshot().peers[0].copy_finish == Some(assigned)).await;
    assert_eq!(p.snapshot().peers[0].copy_finish, Some(assigned));
    if accepted.is_some() {
        timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Body::Replication { operations, .. } =
                    incoming.recv_data().await.unwrap().body
                {
                    if operations
                        .iter()
                        .any(|op| op.sequence == 1 && op.data == data.to_segments())
                    {
                        break;
                    }
                }
            }
        })
        .await
        .unwrap();
    }
    ack(assigned, -1);
    timeout(std::time::Duration::from_secs(2), build)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    until(|| p.snapshot().owned_operations == 0).await;
    let mut next = p.submit(data, cancel()).await.unwrap();
    assert_eq!(
        next.sequence,
        assigned + 1,
        "rejected write consumed an LSN"
    );
    source.record(next.sequence);
    assert_eq!(next.wait(cancel()).await.unwrap(), assigned + 1);
    abort_owned(&p).await;
    assert_eq!(p.snapshot().owned_bytes, 0);
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outgoing_copy_and_real_idle_ack_progress_with_admitted_or_rejected_live_writes() {
    for (queue_bytes, operation_segments, queue_operations, admits) in [
        (8192, 1, 8, true),
        (4096, 1024, 8, false),
        (8192, 1, 2, false),
    ] {
        let settings = Settings {
            operation_bytes: 2048,
            operation_segments,
            queue_bytes,
            queue_operations,
            retry: std::time::Duration::from_millis(20),
            ..Settings::default()
        };
        let partition = Uuid::new_v4();
        let source = Arc::new(SnapshotProvider::default());
        source.snapshots.store(true, Ordering::Release);
        let target_provider = Arc::new(Provider::default());
        let p = engine_with_settings(partition, 1, source.clone(), settings.clone());
        let s = engine_with_settings(partition, 2, target_provider.clone(), settings.clone());
        p.change_role(EPOCH, ReplicaRole::Primary, cancel())
            .await
            .unwrap();
        p.update_current_configuration(configuration(vec![], true, 1), cancel())
            .await
            .unwrap();
        s.change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
            .await
            .unwrap();
        let owner = p.clone();
        let replica = descriptor(&s);
        let build = tokio::spawn(async move { owner.build_replica(replica, cancel()).await });
        let copy = timeout(
            std::time::Duration::from_secs(2),
            s.copy_stream().next(cancel()),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(copy.sequence, 1);
        // The gated EOS callback holds its full pre-enumeration charge while
        // real write admission competes with it.
        until(|| {
            p.snapshot().provider_callbacks == 1
                && p.snapshot().owned_bytes == maximum_copy_bytes(&settings)
        })
        .await;
        let data = OperationData::new(vec![vec![7; 1800]]).unwrap();
        let assigned = match p.submit(data.clone(), cancel()).await {
            Ok(mut write) => {
                assert!(admits);
                assert_eq!(write.sequence, 1);
                source.record(1);
                assert_eq!(write.wait(cancel()).await.unwrap(), 1);
                assert_eq!(p.snapshot().progress.completed, 0);
                1
            }
            Err(error) if error.kind() == fube_core::ErrorKind::ReplicationQueueFull => {
                assert!(!admits);
                assert_eq!(p.snapshot().progress.assigned, 0);
                assert_eq!(p.snapshot().progress.committed, 0);
                0
            }
            Err(error) => panic!("unexpected admission failure: {error}"),
        };
        source.eos.add_permits(1);
        until(|| p.snapshot().peers[0].copy_finish == Some(assigned)).await;
        assert!(!s.snapshot().copy_done);
        assert!(!build.is_finished());
        for owner in [&p, &s] {
            let snapshot = owner.snapshot();
            assert!(snapshot.owned_bytes <= queue_bytes);
            assert!(snapshot.owned_operations <= queue_operations);
        }
        copy.acknowledge().unwrap();
        drop(copy);
        assert!(timeout(
            std::time::Duration::from_secs(2),
            s.copy_stream().next(cancel())
        )
        .await
        .unwrap()
        .unwrap()
        .is_none());
        if admits {
            let op = timeout(
                std::time::Duration::from_secs(2),
                s.replication_stream().next(cancel()),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            assert_eq!(op.sequence, 1);
            assert_eq!(op.data, data);
            target_provider.last.store(1, Ordering::Release);
            op.acknowledge().unwrap();
        }
        timeout(std::time::Duration::from_secs(2), build)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        until(|| p.snapshot().owned_operations == 0).await;
        let mut next = p.submit(data.clone(), cancel()).await.unwrap();
        assert_eq!(next.sequence, assigned + 1);
        source.record(next.sequence);
        assert_eq!(next.wait(cancel()).await.unwrap(), assigned + 1);
        let op = timeout(
            std::time::Duration::from_secs(2),
            s.replication_stream().next(cancel()),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(op.sequence, assigned + 1);
        assert_eq!(op.data, data);
        target_provider.last.store(op.sequence, Ordering::Release);
        op.acknowledge().unwrap();
        drop(op);
        abort_owned(&p).await;
        abort_owned(&s).await;
        assert_eq!(p.snapshot().owned_bytes, 0);
        assert_eq!(s.snapshot().owned_bytes, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_primary_permanent_copy_headroom_rejection_is_not_retriable_queue_full() {
    let partition = Uuid::new_v4();
    let provider = Arc::new(Provider::default());
    let settings = Settings {
        operation_bytes: 2048,
        operation_segments: 1,
        queue_bytes: 4096,
        ..Settings::default()
    };
    let p = engine_with_settings(partition, 1, provider.clone(), settings);
    initial_primary(&p).await;
    let data = OperationData::new(vec![vec![7; 2000]]).unwrap();
    for _ in 0..2 {
        let error = p
            .submit(data.clone(), cancel())
            .await
            .err()
            .expect("permanent primary headroom cannot be recovered by retry");
        assert_eq!(error.kind(), fube_core::ErrorKind::ResourceExhausted);
        assert_eq!(p.snapshot().progress.assigned, 0);
        assert_eq!(p.snapshot().owned_bytes, 0);
    }
    let mut accepted = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    provider.last.store(accepted.sequence, Ordering::Release);
    assert_eq!(accepted.wait(cancel()).await.unwrap(), 1);
    abort_owned(&p).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outgoing_future_copy_headroom_survives_concurrent_build_and_write_admission() {
    let partition = Uuid::new_v4();
    let source = Arc::new(SnapshotProvider::default());
    let follower_provider = Arc::new(Provider::default());
    let target_provider = Arc::new(Provider::default());
    let settings = Settings {
        operation_bytes: 2048,
        operation_segments: 1,
        queue_bytes: 4096,
        queue_operations: 8,
        retry: std::time::Duration::from_millis(20),
        ..Settings::default()
    };
    let p = engine_with_settings(partition, 1, source.clone(), settings.clone());
    let follower = engine(partition, 2, follower_provider.clone());
    let target = engine_with_settings(partition, 3, target_provider.clone(), settings.clone());
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    for secondary in [&follower, &target] {
        secondary
            .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
            .await
            .unwrap();
    }
    p.build_replica(descriptor(&follower), cancel())
        .await
        .unwrap();
    p.update_current_configuration(
        configuration(vec![descriptor(&follower)], true, 2),
        cancel(),
    )
    .await
    .unwrap();
    let data = OperationData::new(vec![vec![7; 1700]]).unwrap();
    let mut write = p.submit(data.clone(), cancel()).await.unwrap();
    source.record(1);
    let held = follower
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    // No outgoing enumeration is active yet. Retained primary writes still
    // cannot consume the next copy slot, even before a future build is known.
    assert!(matches!(
        p.submit(data.clone(), cancel()).await,
        Err(error) if error.kind() == fube_core::ErrorKind::ReplicationQueueFull
    ));
    assert_eq!(p.snapshot().progress.assigned, 1);
    assert_eq!(p.snapshot().owned_bytes, data.retained_bytes());
    source.snapshots.store(true, Ordering::Release);
    let start = Arc::new(tokio::sync::Barrier::new(10));
    let mut attempts = JoinSet::new();
    for _ in 0..8 {
        let owner = p.clone();
        let data = data.clone();
        let start = start.clone();
        let settings = settings.clone();
        attempts.spawn(async move {
            start.wait().await;
            for _ in 0..32 {
                assert!(matches!(
                    owner.submit(data.clone(), cancel()).await,
                    Err(error) if error.kind() == fube_core::ErrorKind::ReplicationQueueFull
                ));
                let snapshot = owner.snapshot();
                assert!(snapshot.owned_operations <= settings.queue_operations);
                assert!(snapshot.owned_bytes <= settings.queue_bytes);
                tokio::task::yield_now().await;
            }
        });
    }
    let owner = p.clone();
    let replica = descriptor(&target);
    let build_start = start.clone();
    let build = tokio::spawn(async move {
        build_start.wait().await;
        owner.build_replica(replica, cancel()).await
    });
    start.wait().await;
    let copy = timeout(
        std::time::Duration::from_secs(2),
        target.copy_stream().next(cancel()),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    until(|| {
        p.snapshot().provider_callbacks == 1
            && p.snapshot().owned_bytes == data.retained_bytes() + maximum_copy_bytes(&settings)
    })
    .await;
    assert_eq!(p.snapshot().progress.committed, 0);
    source.eos.add_permits(1);
    until(|| {
        p.snapshot()
            .peers
            .iter()
            .any(|peer| peer.replica == 3 && peer.copy_finish == Some(1))
    })
    .await;
    assert!(!target.snapshot().copy_done);
    copy.acknowledge().unwrap();
    drop(copy);
    assert!(timeout(
        std::time::Duration::from_secs(2),
        target.copy_stream().next(cancel())
    )
    .await
    .unwrap()
    .unwrap()
    .is_none());
    let tail = timeout(
        std::time::Duration::from_secs(2),
        target.replication_stream().next(cancel()),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(tail.sequence, 1);
    assert_eq!(tail.data, data);
    target_provider.last.store(1, Ordering::Release);
    tail.acknowledge().unwrap();
    drop(tail);
    timeout(std::time::Duration::from_secs(2), build)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    while let Some(attempt) = attempts.join_next().await {
        attempt.unwrap();
    }
    assert_eq!(p.snapshot().progress.assigned, 1);
    assert_eq!(p.snapshot().progress.committed, 0);
    follower_provider.last.store(1, Ordering::Release);
    held.acknowledge().unwrap();
    drop(held);
    assert_eq!(write.wait(cancel()).await.unwrap(), 1);
    until(|| p.snapshot().owned_operations == 0).await;
    let mut next = p.submit(data.clone(), cancel()).await.unwrap();
    assert_eq!(next.sequence, 2, "concurrent rejected writes consumed LSNs");
    source.record(2);
    let op = timeout(
        std::time::Duration::from_secs(2),
        follower.replication_stream().next(cancel()),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(op.sequence, 2);
    assert_eq!(op.data, data);
    follower_provider.last.store(2, Ordering::Release);
    op.acknowledge().unwrap();
    drop(op);
    assert_eq!(next.wait(cancel()).await.unwrap(), 2);
    abort_owned(&p).await;
    abort_owned(&follower).await;
    abort_owned(&target).await;
    for owner in [&p, &follower, &target] {
        assert_eq!(owner.snapshot().owned_operations, 0);
        assert_eq!(owner.snapshot().owned_bytes, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outgoing_build_admission_counts_pending_writes_before_installing_any_peer() {
    for byte_limit in [false, true] {
        let settings = Settings {
            operation_bytes: 2048,
            operation_segments: if byte_limit { 1024 } else { 1 },
            queue_bytes: if byte_limit { 4096 } else { 8192 },
            queue_operations: if byte_limit { 8 } else { 2 },
            ..Settings::default()
        };
        let partition = Uuid::new_v4();
        let provider = Arc::new(Provider::default());
        let p = engine_with_settings(partition, 1, provider.clone(), settings.clone());
        let s = engine(partition, 2, Arc::new(Provider::default()));
        p.change_role(EPOCH, ReplicaRole::Primary, cancel())
            .await
            .unwrap();
        p.update_current_configuration(configuration(vec![], true, 1), cancel())
            .await
            .unwrap();
        s.change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
            .await
            .unwrap();
        let data = OperationData::new(vec![vec![7; 1800]]).unwrap();
        let mut replies = Vec::new();
        let (reply, result) = oneshot::channel();
        {
            let _admission = p.shared.admission.lock().unwrap();
            // Schedule the build first but keep the owner behind admission.
            // These are already-charged, not-yet-assigned Submit messages, just
            // as if producers won admission while the owner selected Build.
            p.commands
                .try_send(AuthorizedCommand {
                    command: Command::Build(descriptor(&s), cancel(), reply.into()),
                    proof: None,
                    cleanup: None,
                })
                .unwrap_or_else(|_| panic!("build command queue unexpectedly full"));
            for _ in 0..if byte_limit { 1 } else { 2 } {
                let charge = p
                    .shared
                    .budget
                    .acquire_reserved(
                        data.retained_bytes(),
                        0,
                        if byte_limit {
                            0
                        } else {
                            maximum_copy_bytes(&settings)
                        },
                    )
                    .unwrap();
                let (reply, result) = oneshot::channel();
                p.writes
                    .try_send(Submit {
                        expected_epoch: None,
                        access: None,
                        access_deadline: None,
                        data: Some(data.clone()),
                        charge: Some(charge),
                        cancellation: cancel(),
                        reply: Some(reply.into()),
                    })
                    .unwrap_or_else(|_| panic!("pending write queue unexpectedly full"));
                replies.push(result);
            }
            assert_eq!(p.snapshot().progress.assigned, 0);
        }
        assert!(matches!(
            timeout(std::time::Duration::from_secs(2), result)
                .await
                .unwrap()
                .unwrap(),
            Err(Error::ResourceLimit(_))
        ));
        let mut sequence = 0;
        for reply in replies {
            let mut write = reply.await.unwrap().unwrap();
            sequence += 1;
            assert_eq!(write.sequence, sequence);
            provider.last.store(sequence, Ordering::Release);
            assert_eq!(write.wait(cancel()).await.unwrap(), sequence);
        }
        until(|| p.snapshot().owned_operations == 0).await;
        assert!(
            p.snapshot().peers.is_empty(),
            "failed build partially installed a peer"
        );
        assert!(!s.snapshot().copy_done);
        // No cleanup obligation/tombstone was installed by the resource error.
        timeout(
            std::time::Duration::from_secs(2),
            p.build_replica(descriptor(&s), cancel()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(p.snapshot().progress.assigned, sequence);
        let mut next = p.submit(data, cancel()).await.unwrap();
        assert_eq!(next.sequence, sequence + 1);
        provider.last.store(next.sequence, Ordering::Release);
        next.wait(cancel()).await.unwrap();
        abort_owned(&p).await;
        abort_owned(&s).await;
        assert_eq!(p.snapshot().owned_bytes, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outgoing_build_on_retained_write_budget_fails_without_losing_write_or_cleanup_state() {
    let partition = Uuid::new_v4();
    let provider = Arc::new(Provider::default());
    let follower_provider = Arc::new(Provider::default());
    let settings = Settings {
        operation_bytes: 2048,
        operation_segments: 1024,
        queue_bytes: 4096,
        queue_operations: 8,
        retry: std::time::Duration::from_millis(20),
        ..Settings::default()
    };
    let p = engine_with_settings(partition, 1, provider.clone(), settings);
    let follower = engine(partition, 2, follower_provider.clone());
    let target = engine(partition, 3, Arc::new(Provider::default()));
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    p.update_current_configuration(configuration(vec![], true, 1), cancel())
        .await
        .unwrap();
    for secondary in [&follower, &target] {
        secondary
            .change_role(EPOCH, ReplicaRole::IdleSecondary, cancel())
            .await
            .unwrap();
    }
    p.build_replica(descriptor(&follower), cancel())
        .await
        .unwrap();
    p.update_current_configuration(
        configuration(vec![descriptor(&follower)], true, 2),
        cancel(),
    )
    .await
    .unwrap();
    let data = OperationData::new(vec![vec![7; 1800]]).unwrap();
    let mut write = p.submit(data.clone(), cancel()).await.unwrap();
    provider.last.store(1, Ordering::Release);
    let capture = follower
        .replication_stream()
        .next(cancel())
        .await
        .unwrap()
        .unwrap();
    let canceled = cancel();
    canceled.cancel();
    let error = write.wait(canceled).await.unwrap_err();
    assert_eq!(error.kind(), fube_core::ErrorKind::Canceled);
    assert!(error.is_uncertain());
    assert!(matches!(
        timeout(
            std::time::Duration::from_secs(2),
            p.build_replica(descriptor(&target), cancel())
        )
        .await
        .unwrap(),
        Err(Error::ResourceLimit(_))
    ));
    let snapshot = p.snapshot();
    assert_eq!(snapshot.progress.assigned, 1);
    assert_eq!(snapshot.progress.committed, 0);
    assert_eq!(snapshot.owned_bytes, data.retained_bytes());
    assert_eq!(snapshot.peers.len(), 1);
    assert!(!snapshot.peers[0].cleanup_required);
    assert!(!target.snapshot().copy_done);
    follower_provider.last.store(1, Ordering::Release);
    capture.acknowledge().unwrap();
    drop(capture);
    assert_eq!(write.wait(cancel()).await.unwrap(), 1);
    until(|| p.snapshot().owned_operations == 0).await;
    timeout(
        std::time::Duration::from_secs(2),
        p.build_replica(descriptor(&target), cancel()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(p.snapshot().peers.len(), 2);
    assert_eq!(p.snapshot().progress.assigned, 1);
    abort_owned(&p).await;
    abort_owned(&follower).await;
    abort_owned(&target).await;
    assert_eq!(p.snapshot().owned_bytes, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_disposes_operations_still_owned_by_stream_channels() {
    let (a, b, _) = pair().await;
    a.update_current_configuration(configuration(vec![descriptor(&b)], true, 2), cancel())
        .await
        .unwrap();
    let _one = a
        .submit(OperationData::new(vec![vec![42]]).unwrap(), cancel())
        .await
        .unwrap();
    let _two = a
        .submit(OperationData::new(vec![vec![42]]).unwrap(), cancel())
        .await
        .unwrap();
    until(|| b.snapshot().operation_captures == 2).await;
    let stream = b.replication_stream();
    abort_owned(&b).await;
    let snapshot = b.snapshot();
    assert_eq!(snapshot.operation_captures, 0, "{snapshot:?}");
    assert_eq!(snapshot.owned_operations, 0);
    assert_eq!(snapshot.owned_bytes, 0);
    assert!(stream.next(cancel()).await.unwrap().is_none());
    abort_owned(&a).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_stream_shutdown_drains_buffer_but_preserves_application_owned_capture() {
    for hold_capture in [false, true] {
        let (s, network, primary, _incoming) =
            copying_raw_secondary(EPOCH, Arc::new(Provider::default()), Settings::default()).await;
        for sequence in 1..=2 {
            raw_send(
                &network,
                &primary,
                &s,
                copy_item(EPOCH, sequence, vec![vec![42]], false),
            );
        }
        until(|| s.snapshot().operation_captures == 2).await;
        let stream = s.copy_stream();
        let held = if hold_capture {
            Some(stream.next(cancel()).await.unwrap().unwrap())
        } else {
            None
        };
        abort_owned(&s).await;
        let snapshot = s.snapshot();
        assert_eq!(snapshot.operation_captures, usize::from(hold_capture));
        assert_eq!(snapshot.owned_operations, usize::from(hold_capture));
        assert_eq!(
            snapshot.owned_bytes,
            held.as_ref().map_or(0, |op| op.data.retained_bytes())
        );
        assert!(stream.next(cancel()).await.unwrap().is_none());
        if let Some(op) = held.as_ref() {
            assert!(op.acknowledge().is_err());
        }
        drop(held);
        assert_eq!(s.snapshot().operation_captures, 0);
        assert_eq!(s.snapshot().owned_operations, 0);
        assert_eq!(s.snapshot().owned_bytes, 0);
        network.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_shutdown_wakes_pending_polls_and_linearizes_concurrent_publication() {
    let e = engine(Uuid::new_v4(), 1, Arc::new(Provider::default()));
    let mut polls = Vec::new();
    for stream in [e.copy_stream(), e.replication_stream()] {
        for _ in 0..2 {
            let stream = stream.clone();
            let pending = Arc::new(AtomicBool::new(false));
            let ready = pending.clone();
            let poll = tokio::spawn(async move {
                let next = stream.next(cancel());
                tokio::pin!(next);
                std::future::poll_fn(|cx| {
                    let result = std::future::Future::poll(next.as_mut(), cx);
                    if result.is_pending() {
                        ready.store(true, Ordering::Release);
                    }
                    result
                })
                .await
            });
            polls.push(poll);
            until(|| pending.load(Ordering::Acquire)).await;
        }
    }
    abort_owned(&e).await;
    for poll in polls {
        assert!(timeout(std::time::Duration::from_secs(2), poll)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .is_none());
    }

    let (a, b, _) = pair().await;
    a.update_current_configuration(configuration(vec![descriptor(&b)], true, 2), cancel())
        .await
        .unwrap();
    for _ in 0..8 {
        a.submit(OperationData::new(vec![vec![42]]).unwrap(), cancel())
            .await
            .unwrap();
    }
    until(|| b.snapshot().operation_captures == 8).await;
    let mut polls = Vec::new();
    for _ in 0..8 {
        let stream = b.replication_stream();
        polls.push(tokio::spawn(async move { stream.next(cancel()).await }));
    }
    abort_owned(&b).await;
    let mut held = Vec::new();
    for poll in polls {
        if let Some(op) = timeout(std::time::Duration::from_secs(2), poll)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            assert!(op.acknowledge().is_err());
            held.push(op);
        }
    }
    assert_eq!(b.snapshot().operation_captures, held.len());
    assert_eq!(b.snapshot().owned_operations, held.len());
    assert_eq!(
        b.snapshot().owned_bytes,
        held.iter()
            .map(|op| op.data.retained_bytes())
            .sum::<usize>()
    );
    drop(held);
    assert_eq!(b.snapshot().operation_captures, 0);
    assert_eq!(b.snapshot().owned_operations, 0);
    assert_eq!(b.snapshot().owned_bytes, 0);
    abort_owned(&a).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_none_cancels_and_joins_running_optional_replay_without_committing_pending_tail() {
    let partition = Uuid::new_v4();
    let provider = Arc::new(Provider {
        last: AtomicI64::new(20),
        checkpoint_gate: Mutex::new(Some(Arc::new(Semaphore::new(0)))),
        ..Provider::default()
    });
    let p = engine_with_replay(partition, 1, provider.clone(), Settings::default());
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    let (network, _incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let remote = endpoint(&network, partition, 2);
    let mut descriptor = descriptor(&p);
    descriptor.replica_id = 2;
    descriptor.address = remote.to_string();
    p.update_current_configuration(configuration(vec![descriptor], true, 2), cancel())
        .await
        .unwrap();
    until(|| {
        provider.checkpoint_calls.load(Ordering::Acquire) == 1
            && p.snapshot().provider_callbacks == 1
    })
    .await;
    let mut pending = p
        .submit(OperationData::new(vec![vec![21]]).unwrap(), cancel())
        .await
        .unwrap();
    timeout(
        std::time::Duration::from_secs(1),
        p.change_role(NEXT_EPOCH, ReplicaRole::None, cancel()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(pending.wait(cancel()).await.is_err());
    assert_eq!(p.snapshot().progress.assigned, 21);
    assert_eq!(p.snapshot().progress.committed, 20);
    assert_eq!(p.snapshot().provider_callbacks, 0);
    assert_eq!(p.snapshot().owned_operations, 0);
    assert_eq!(provider.last.load(Ordering::Acquire), 20);
    assert!(p.snapshot().fault.is_none());
    abort_owned(&p).await;
    network.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn current_quorum_one_releases_and_all_catches_up_without_remote_acks_or_idle_owner() {
    let partition = Uuid::new_v4();
    let provider = Arc::new(Provider::default());
    let p = engine(partition, 1, provider.clone());
    p.change_role(EPOCH, ReplicaRole::Primary, cancel())
        .await
        .unwrap();
    let (network, _incoming) = PeerTransport::bind("127.0.0.1:0", Settings::default()).unwrap();
    let mut remote = descriptor(&p);
    remote.replica_id = 2;
    let target = endpoint(&network, partition, 2);
    remote.address = target.to_string();
    p.update_current_configuration(configuration(vec![remote], true, 1), cancel())
        .await
        .unwrap();
    let mut write = p
        .submit(OperationData::new(vec![vec![1]]).unwrap(), cancel())
        .await
        .unwrap();
    provider.last.store(1, Ordering::Release);
    assert_eq!(write.wait(cancel()).await.unwrap(), 1);
    p.wait_for_catch_up(CatchUpMode::All, cancel())
        .await
        .unwrap();
    until(|| p.snapshot().progress.retained_operations == 0).await;
    assert_eq!(p.snapshot().progress.completed, 1);
    assert_eq!(p.snapshot().peers[0].received, 0);
    assert_eq!(p.snapshot().peers[0].applied, 0);
    assert_eq!(p.snapshot().peers[0].copy_horizon, None);
    // An admitted write can leave a quorum-one queue before its receipt
    // arrives. That is not yet a failed attempt to retransmit missing history.
    network.register_peer(&p.endpoint()).unwrap();
    let ack = |lsn| {
        raw_send(
            &network,
            &target,
            &p,
            Body::Ack {
                received: lsn,
                applied: lsn,
                copy_received: -1,
                copy_applied: -1,
                error: 0,
            },
        )
    };
    ack(1);
    until(|| p.snapshot().peers[0].applied == 1).await;
    let mut second = p
        .submit(OperationData::new(vec![vec![2]]).unwrap(), cancel())
        .await
        .unwrap();
    provider.last.store(2, Ordering::Release);
    assert_eq!(second.wait(cancel()).await.unwrap(), 2);
    assert!(!p.snapshot().peers[0].cleanup_required);
    ack(2);
    until(|| p.snapshot().peers[0].applied == 2).await;
    abort_owned(&p).await;
    network.shutdown();
}
