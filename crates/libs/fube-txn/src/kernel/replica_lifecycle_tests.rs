//! Role changes, stream draining and cleanup on runtime-created V1 replicas.
//! The controlled copy source exercises ownership, not Full copy negotiation.

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_state_eos_before_first_data_keeps_native_success_without_begin_or_end() {
    let partition = uuid::Uuid::new_v4();
    let target = Fixture::start(partition, 2, ReplicaRole::IdleSecondary, false, Spy::new()).await;
    let source = Source::start(partition, vec![header(3)], None).await;
    source
        .host
        .build(descriptor(&target), Cancellation::default())
        .await
        .unwrap();
    let generation = target.runtime.secondary.generation().unwrap();
    generation.copy_done.wait().await.as_ref().clone().unwrap();
    assert!(target
        .runtime
        .logging
        .state_manager
        .copy_progress()
        .is_none());
    assert!(!target.spy.point.events().iter().any(|e| matches!(
        e,
        PointEvent::Callback {
            kind: CallbackKind::BeginCopy | CallbackKind::EndCopy,
            ..
        }
    )));
    drop(source.host);
    drop(target.host);
    target
        .runtime
        .terminal
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_after_begin_state_eos_is_cancelled_without_replication_end_or_readiness() {
    let partition = uuid::Uuid::new_v4();
    let target = Fixture::start(partition, 2, ReplicaRole::IdleSecondary, false, Spy::new()).await;
    let version = OperationData::new(vec![vec![1, 0, 0, 0, 0]]).unwrap();
    let mut state = super::copy_codec::CopyMessage::State(
        super::named::encode_copy(super::state_manager::REGISTRY_ID, &version).unwrap(),
    )
    .encode()
    .unwrap()
    .to_segments();
    // DrainStateStream reads the stage prefix, unlike the exact log trailer.
    state.last_mut().unwrap().extend([8, 9]);
    let state = OperationData::new(state).unwrap();
    let source = Source::start(partition, vec![header(3), state], None).await;
    source
        .host
        .build(descriptor(&target), Cancellation::default())
        .await
        .unwrap();
    let generation = target.runtime.secondary.generation().unwrap();
    let error = generation
        .copy_done
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap_err();
    assert!(super::status::Status::Cancelled.matches(&error));
    assert!(generation.done.wait().await.is_err());
    assert!(!target.runtime.ready.load(Ordering::Acquire));
    assert!(!target.runtime.get_is_readable());
    assert!(target.runtime.create_transaction().is_err());
    assert!(target
        .runtime
        .logging
        .state_manager
        .copy_progress()
        .is_some());
    assert!(!target.spy.point.events().iter().any(|e| matches!(
        e,
        PointEvent::Callback {
            kind: CallbackKind::EndCopy,
            ..
        }
    )));
    let lower = target.runtime.composite();
    target
        .native
        .execution()
        .try_reserve()
        .unwrap()
        .run_owned(move || {
            lower.abort();
            Ok(())
        })
        .await
        .unwrap();
    assert!(target.runtime.terminal.wait().await.is_err());
    target
        .runtime
        .cleanup_done
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap();
    source.host.remove(descriptor(&target)).await.unwrap();
    drop(source.host);
    drop(target.host);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secondary_successful_prefix_processing_outlives_failed_copy_and_info() {
    for root in [false, true] {
        let partition = uuid::Uuid::new_v4();
        let target =
            Fixture::start(partition, 2, ReplicaRole::IdleSecondary, root, Spy::new()).await;
        let source = Source::start(partition, Vec::new(), None).await;
        let mut first = single(1000, 1);
        first.lsn = source.replicate(first.clone()).await;
        let mut failing = single(1001, 2);
        failing.lsn = source.replicate(failing.clone()).await;
        let update = Record {
            lsn: 1,
            kind: RecordKind::UpdateEpoch {
                epoch: epoch(),
                primary_replica_id: 1,
                timestamp_ticks: 0,
            },
        };
        let mut buffers = update.encode().unwrap().to_segments();
        buffers.extend(first.encode().unwrap().to_segments());
        buffers.extend(failing.encode().unwrap().to_segments());
        buffers.push(7i32.to_le_bytes().to_vec());
        *source.provider.records.lock().unwrap() =
            vec![header(7), OperationData::new(buffers).unwrap()];
        let apply = Completion::new();
        *target.spy.apply_gate.lock().unwrap() = Some(apply.clone());
        {
            let memory = target.runtime.logging.memory().unwrap();
            let mut memory = memory.lock().unwrap();
            memory.write_error = Some(Error::InvalidInput("failed copied suffix"));
            memory.write_error_after = 2;
        }
        let member = descriptor(&target);
        let sender = source.host.clone();
        let cancel = Cancellation::default();
        let token = cancel.clone();
        let building = tokio::spawn(async move { sender.build(member, token).await });
        until(|| target.spy.has("apply-start")).await;
        target
            .runtime
            .fault_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        let lower = target.runtime.composite();
        target
            .native
            .execution()
            .try_reserve()
            .unwrap()
            .run_owned(move || {
                lower.abort();
                Ok(())
            })
            .await
            .unwrap();
        assert!(target.runtime.terminal.wait().await.is_err());
        assert!(!target.runtime.cleanup_done.is_completed());
        assert!(
            !target.spy.has("close-start"),
            "failed Info construction does not erase secondary Apply ownership"
        );
        apply.complete(Ok(()));
        target
            .runtime
            .cleanup_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        assert!(target.spy.has("unlock") && target.spy.has("close"));
        assert!(
            target
                .runtime
                .logging
                .activity(2)
                .result
                .wait()
                .await
                .is_ok(),
            "genuine successful flushed prefix is retained"
        );
        cancel.cancel();
        let _ = building.await.unwrap();
        source.host.remove(descriptor(&target)).await.unwrap();
        drop(source.host);
        drop(target.host);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copied_epoch_after_failed_record_retains_failed_flush_and_batch_ack() {
    for root in [false, true] {
        let partition = uuid::Uuid::new_v4();
        let target =
            Fixture::start(partition, 2, ReplicaRole::IdleSecondary, root, Spy::new()).await;
        let source = Source::start(partition, Vec::new(), None).await;
        let mut copied = single(1100, 1);
        copied.lsn = source.replicate(copied.clone()).await;
        let next = Epoch {
            data_loss_number: 1,
            configuration_number: 2 << 32,
        };
        source.host.change_epoch(next).await.unwrap();
        let before = Record {
            lsn: 1,
            kind: RecordKind::UpdateEpoch {
                epoch: epoch(),
                primary_replica_id: 1,
                timestamp_ticks: 0,
            },
        };
        let after = Record {
            lsn: 2,
            kind: RecordKind::UpdateEpoch {
                epoch: next,
                primary_replica_id: 1,
                timestamp_ticks: 0,
            },
        };
        let mut buffers = before.encode().unwrap().to_segments();
        buffers.extend(copied.encode().unwrap().to_segments());
        buffers.extend(after.encode().unwrap().to_segments());
        buffers.push(7i32.to_le_bytes().to_vec());
        *source.provider.records.lock().unwrap() =
            vec![header(7), OperationData::new(buffers).unwrap()];
        {
            let memory = target.runtime.logging.memory().unwrap();
            let mut memory = memory.lock().unwrap();
            memory.write_error = Some(Error::InvalidInput("failed copy before UE"));
            memory.write_error_after = 1;
        }
        let member = descriptor(&target);
        let sender = source.host.clone();
        let cancel = Cancellation::default();
        let token = cancel.clone();
        let building = tokio::spawn(async move { sender.build(member, token).await });
        target
            .runtime
            .fault_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        until(|| {
            target
                .runtime
                .secondary
                .operation_events
                .lock()
                .unwrap()
                .contains(&("copy", 2, true))
        })
        .await;
        let records = target.runtime.logging.records();
        let epoch_record=records.iter().find(|a|matches!(a.node.record().kind,RecordKind::UpdateEpoch {epoch,..} if epoch==next)).unwrap();
        assert!(epoch_record.flush.wait().await.is_err());
        assert!(epoch_record.apply.wait().await.is_err());
        assert_eq!(target.runtime.logging.tail(), 2);
        assert!(!target.spy.has("apply-start"));
        let lower = target.runtime.composite();
        target
            .native
            .execution()
            .try_reserve()
            .unwrap()
            .run_owned(move || {
                lower.abort();
                Ok(())
            })
            .await
            .unwrap();
        assert!(target.runtime.terminal.wait().await.is_err());
        target
            .runtime
            .cleanup_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        cancel.cancel();
        let _ = building.await.unwrap();
        source.host.remove(descriptor(&target)).await.unwrap();
        drop(source.host);
        drop(target.host);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cached_abort_and_reader_disposal_use_service_cleanup_while_role_is_fenced() {
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        f.configure().await;
        let transaction = f.runtime.create_transaction().unwrap();
        let visibility = transaction.get_visibility_sequence_number().await.unwrap();
        assert_eq!(
            f.runtime.logging.versions.registered_versions(),
            [visibility]
        );
        f.spy.point.write(transaction.as_ref(), 10, 1, 10).unwrap();
        let gate = Completion::new();
        *f.spy.role_gate.lock().unwrap() = Some((ReplicaRole::ActiveSecondary, gate.clone()));
        let changing = f.host.clone();
        let role =
            tokio::spawn(async move { changing.change_role(ReplicaRole::ActiveSecondary).await });
        until(|| f.spy.has("role-start")).await;
        assert!(f.runtime.create_transaction().is_err());
        f.runtime
            .error_if_state_provider_is_not_registered(10, transaction.get_transaction_id())
            .unwrap();
        let before = f.runtime.logging.tail();
        transaction.abort().unwrap();
        assert_eq!(transaction.get_state(), TransactionState::Aborted);
        transaction.dispose().unwrap();
        assert!(f.runtime.logging.versions.registered_versions().is_empty());
        assert!(f.spy.has("unlock"));
        assert_eq!(
            f.runtime.logging.tail(),
            before,
            "cached abort has no replicated End"
        );
        gate.complete(Ok(()));
        role.await.unwrap().unwrap();
        drop(f.host);
        f.runtime.terminal.wait().await.as_ref().clone().unwrap();
        assert!(super::status::Status::ObjectClosed.matches(
            &f.runtime
                .error_if_state_provider_is_not_registered(10, transaction.get_transaction_id())
                .unwrap_err()
        ));
        let callback = f.spy.owner.lock().unwrap().clone().unwrap();
        drop(f.runtime);
        until(|| callback.upgrade().is_none()).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cached_unlock_error_directly_notifies_native_without_processor_latch() {
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        f.configure().await;
        let transaction = f.runtime.create_transaction().unwrap();
        f.spy.point.write(transaction.as_ref(), 10, 1, 10).unwrap();
        *f.spy.fail.lock().unwrap() = Some("unlock".into());
        transaction.abort().unwrap(); // wrapper masks inner callback failure
        f.runtime
            .provider_fault_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        assert_eq!(transaction.get_state(), TransactionState::Aborted);
        assert_eq!(f.runtime.provider_fault_reports.load(Ordering::Acquire), 1);
        assert_eq!(f.runtime.fault_reports.load(Ordering::Acquire), 0);
        assert!(!f.runtime.logging.faults.is_closing());
        assert!(f.runtime.logging.faults.service_error().is_none());
        assert!(f.runtime.composite().get_current_progress().is_ok());
        drop(f.host);
        f.runtime.terminal.wait().await.as_ref().clone().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn epoch_waits_accepted_unpublished_primary_prefix() {
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        f.configure().await;
        let warm = f.runtime.create_transaction().unwrap();
        warm.add_operation(None, None, Some(payload(0)), 10, None)
            .unwrap();
        warm.commit().await.unwrap();
        let logging = f.runtime.runtime_lower();
        logging.group_idle().await;
        let timer = Completion::new();
        *logging.group_pause.lock().unwrap() = Some(timer.clone());
        let next = f.runtime.admitted_lsn() + 1;
        let (entered, observed) = std::sync::mpsc::sync_channel(1);
        let (release, resume) = std::sync::mpsc::sync_channel(1);
        *logging.publication_pause.lock().unwrap() = Some((next, entered, resume));
        let transaction = f.runtime.create_transaction().unwrap();
        transaction
            .add_operation(None, None, Some(payload(1)), 10, None)
            .unwrap();
        drop(transaction.commit());
        tokio::task::spawn_blocking(move || observed.recv_timeout(Duration::from_secs(3)).unwrap())
            .await
            .unwrap();
        let changing = f.host.clone();
        let updated = tokio::spawn(async move {
            changing
                .change_epoch(Epoch {
                    data_loss_number: 1,
                    configuration_number: 2 << 32,
                })
                .await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!updated.is_finished());
        assert_eq!(f.runtime.logging.tail(), next - 1);
        release.send(()).unwrap();
        updated.await.unwrap().unwrap();
        assert_eq!(
            f.runtime.get_current_epoch().unwrap().configuration_number,
            2 << 32
        );
        timer.complete(Ok(()));
        logging.group_idle().await;
        drop(f.host);
        f.runtime.terminal.wait().await.as_ref().clone().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abort_dominates_inflight_provider_role_readiness_publication() {
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        f.configure().await;
        let gate = Completion::new();
        *f.spy.role_gate.lock().unwrap() = Some((ReplicaRole::ActiveSecondary, gate.clone()));
        let mut role = f.host.begin_role(ReplicaRole::ActiveSecondary).await;
        until(|| f.spy.has("role-start")).await;
        let lower = f.runtime.composite();
        f.native
            .execution()
            .try_reserve()
            .unwrap()
            .run_owned(move || {
                lower.abort();
                Ok(())
            })
            .await
            .unwrap();
        gate.complete(Ok(()));
        let _ = f.runtime.terminal.wait().await;
        f.runtime
            .cleanup_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        assert!(!f
            .runtime
            .role_events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.starts_with("done:ActiveSecondary:")));
        // An unacknowledged RAP caller is not an owned callback-cleanup barrier.
        assert!(!matches!(role.try_recv(), Ok(Ok(()))));
        drop(role);
        assert!(!f.runtime.get_is_readable());
        assert!(f.runtime.create_transaction().is_err());
        assert!(f.runtime.try_remove_checkpoint(0, 2).await.is_err());
        assert!(f.runtime.try_remove_version(10, 0, 2).is_err());
        drop(f.host);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn information_allocation_failure_reports_error_retains_real_cleanup() {
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        f.configure().await;
        let warm = f.runtime.create_transaction().unwrap();
        warm.add_operation(None, None, Some(payload(0)), 10, None)
            .unwrap();
        warm.commit().await.unwrap();
        let logging = f.runtime.runtime_lower();
        logging.group_idle().await;
        let timer = Completion::new();
        *logging.group_pause.lock().unwrap() = Some(timer.clone());
        let transaction = f.runtime.create_transaction().unwrap();
        transaction
            .add_operation(None, None, Some(payload(1)), 10, None)
            .unwrap();
        let before = f.runtime.logging.tail();
        drop(transaction.commit());
        until(|| f.runtime.logging.tail() > before).await;
        let memory = f.runtime.logging.memory().unwrap();
        let pressure = memory.lock().unwrap().occupy_remaining_allocation();
        let lower = f.runtime.composite();
        let native = f.native.clone();
        let close = native
            .execution()
            .try_reserve()
            .unwrap()
            .run_future(async move { lower.close(Cancellation::default()).await });
        let failure = tokio::time::timeout(Duration::from_secs(3), close)
            .await
            .unwrap()
            .unwrap_err();
        assert!(super::status::Status::InsufficientResources.matches(&failure));
        assert!(!f.runtime.cleanup_done.is_completed());
        assert!(!f.spy.has("close-start"));
        assert_eq!(transaction.get_state(), TransactionState::Committing);
        // Caller-driven native boundary after genuine allocation recovery is
        // private ownership evidence, NOT automatic retry/fairness or successful
        // completion of the already-failed terminal attempt.
        drop(pressure);
        let actual = f
            .runtime
            .logging
            .information(InformationEvent::Closed)
            .unwrap();
        actual.processing.wait().await.as_ref().clone().unwrap();
        timer.complete(Ok(()));
        f.runtime
            .cleanup_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        assert!(f.runtime.terminal.wait().await.is_err());
        assert!(f.spy.has("close"));
        drop(f.host);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_roles_start_all_peers_wait_all_and_preserve_first_array_failure() {
    for root in [false, true] {
        let first = Spy::named("fabric:/first");
        let second = Spy::named("fabric:/second");
        let (send, recv) = oneshot::channel();
        let a = first.clone();
        let b = second.clone();
        let host = rap::Host::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            move |native| {
                Box::new(Factory {
                    native,
                    created: Arc::new(Mutex::new(Some(send))),
                    provider: a,
                    extra: Some(b),
                    commit_apply_ack: false,
                    root,
                    settings: Default::default(),
                })
            },
        )
        .await;
        let (runtime, _) = recv.await.unwrap();
        *first.fail.lock().unwrap() = Some("role:ActiveSecondary".into());
        *second.fail.lock().unwrap() = Some("role:ActiveSecondary".into());
        let gate = Completion::new();
        *second.role_gate.lock().unwrap() = Some((ReplicaRole::ActiveSecondary, gate.clone()));
        let changing = host.clone();
        let changed =
            tokio::spawn(async move { changing.change_role(ReplicaRole::ActiveSecondary).await });
        until(|| second.has("role-start")).await;
        let first_started = first.has("role:ActiveSecondary");
        let all_pending = !changed.is_finished();
        gate.complete(Ok(()));
        let role_result = changed.await.unwrap();
        let first_error = runtime
            .logging
            .faults
            .service_error()
            .unwrap()
            .to_string()
            .contains("fabric:/first");
        let lower_live = runtime.composite().get_current_progress().is_ok();
        // The same native upper-role failure rule applies to peer fan-out:
        // ReportFault fences admission; only the actual later Close cleans up.
        drop(host);
        let terminal = runtime.terminal.wait().await;
        runtime.cleanup_done.wait().await.as_ref().clone().unwrap();
        assert!(
            first_started && all_pending,
            "array-first failure waits every peer effect"
        );
        assert!(role_result.is_err() && first_error && lower_live);
        assert!(terminal.is_err());
        assert!(first.has("close") && second.has("close"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_transient_write_revocation_allows_cache_then_original_lower_retry_status() {
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        f.host
            .configure(NativeReplicaSetConfiguration {
                epoch: epoch(),
                write_quorum: 2,
                local_member: true,
                replicas: vec![fube_runtime::extensions::NativeReplicaDescriptor {
                    node_id: [3; 16],
                    node_instance: 1,
                    replica_id: 3,
                    incarnation: 100,
                    role: ReplicaRole::ActiveSecondary,
                    previous_role: ReplicaRole::None,
                    up: false,
                    ready: false,
                    must_catch_up: false,
                    address: String::new(),
                    progress: fube_runtime::extensions::ReplicationProgress {
                        first: -1,
                        last: -1,
                    },
                }],
            })
            .await
            .unwrap();
        assert_eq!(
            f.runtime.partition.get_write_status().unwrap(),
            fube_runtime::ServicePartitionAccessStatus::NoWriteQuorum
        );
        let before = f.runtime.composite().get_current_progress().unwrap();
        let transaction = f.runtime.create_transaction().unwrap();
        transaction
            .add_operation(None, None, Some(payload(1)), 10, None)
            .unwrap();
        let writes = transaction.clone();
        let failure = f
            .native
            .execution()
            .try_reserve()
            .unwrap()
            .run_owned(move || writes.add_operation(None, None, Some(payload(2)), 10, None))
            .await
            .unwrap_err();
        assert!(super::status::Status::NoWriteQuorum.matches(&failure));
        assert_eq!(
            f.runtime.composite().get_current_progress().unwrap(),
            before
        );
        assert!(!f.runtime.logging.faults.is_closing());
        transaction.abort().unwrap();
        drop(f.host);
        f.runtime.terminal.wait().await.as_ref().clone().unwrap();
    }
}
use super::{
    record::{InformationEvent, Record, RecordKind},
    test_support::{CallbackKind, PointEvent, PointProvider},
    transactional_replicator::{RuntimeConfig, TransactionalReplicator},
    version::Completion,
};
use crate::*;
use fube_data::extensions::ReplicationEndpointOptions;
use fube_rap_test_support as rap;
use fube_runtime::{
    extensions::{
        NativeIntegrationProvider, NativeReplicaSetConfiguration, NativeRuntimeIntegration,
    },
    IPrimaryReplicator, IReplicator, IStatefulServiceFactory, IStatefulServiceReplica, OpenMode,
};
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use tokio::sync::oneshot;

fn epoch() -> Epoch {
    Epoch {
        data_loss_number: 1,
        configuration_number: 1 << 32,
    }
}
struct DataLoss;
impl IDataLossHandler for DataLoss {
    fn data_loss(&self, _: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
}
struct Spy {
    point: Arc<PointProvider>,
    owner: Mutex<Option<Weak<dyn ITransactionalReplicator>>>,
    runtime: Mutex<Weak<TransactionalReplicator>>,
    events: Mutex<Vec<String>>,
    fail: Mutex<Option<String>>,
    apply_gate: Mutex<Option<Completion<()>>>,
    close_gate: Mutex<Option<Completion<()>>>,
    role_gate: Mutex<Option<(ReplicaRole, Completion<()>)>>,
}
impl Spy {
    fn new() -> Arc<Self> {
        Self::named("fabric:/lifecycle")
    }
    fn named(name: &str) -> Arc<Self> {
        Arc::new(Self {
            point: PointProvider::preinitialized(name),
            owner: Mutex::new(None),
            runtime: Mutex::new(Weak::new()),
            events: Mutex::new(Vec::new()),
            fail: Mutex::new(None),
            apply_gate: Mutex::new(None),
            close_gate: Mutex::new(None),
            role_gate: Mutex::new(None),
        })
    }
    fn event(&self, event: impl Into<String>) -> Result<()> {
        let event = event.into();
        self.events.lock().unwrap().push(event.clone());
        if self.fail.lock().unwrap().as_ref() == Some(&event) {
            Err(Error::Remote {
                code: 0xc0000001u32 as i32 as i64,
                message: format!("controlled provider failure {}", self.get_name()),
            })
        } else {
            Ok(())
        }
    }
    fn has(&self, event: &str) -> bool {
        self.events.lock().unwrap().iter().any(|e| e == event)
    }
}
macro_rules! point {
    ($name:ident ($($arg:ident : $ty:ty),* $(,)?) -> $ret:ty) => { fn $name(&self, $($arg:$ty),*) -> $ret { self.point.$name($($arg),*) } };
}
impl IStateProvider2 for Spy {
    fn get_name(&self) -> &str {
        self.point.get_name()
    }
    fn get_children(&self, _: &str) -> Result<Vec<StateProviderInfo>> {
        Ok(Vec::new())
    }
    fn initialize(
        &self,
        owner: Weak<dyn ITransactionalReplicator>,
        _: &Path,
        children: Option<&[Arc<dyn IStateProvider2>]>,
    ) -> Result<()> {
        assert!(children.is_none());
        let callback = owner.upgrade().unwrap();
        let service: Arc<dyn ITransactionalReplicator> =
            self.runtime.lock().unwrap().upgrade().unwrap();
        assert!(Arc::ptr_eq(&callback, &service));
        assert_eq!(callback.get_last_committed_sequence_number().unwrap(), 1);
        assert!(!callback.get_is_readable());
        assert!(callback.create_transaction().is_err());
        assert!(!self
            .runtime
            .lock()
            .unwrap()
            .upgrade()
            .unwrap()
            .control_events
            .lock()
            .unwrap()
            .iter()
            .any(|event| matches!(
                event,
                super::transactional_replicator::ControlEvent::Closed
                    | super::transactional_replicator::ControlEvent::Aborted
            )));
        *self.owner.lock().unwrap() = Some(owner);
        self.event("initialize")
    }
    fn open(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move { self.event("open") })
    }
    fn recover_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let owner = self
                .owner
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .upgrade()
                .unwrap();
            owner.try_remove_checkpoint(0, 2).await?; // actual callback-ready forwarding, not stub weak owner
            self.event("recover")
        })
    }
    fn change_role(&self, role: ReplicaRole, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let runtime = self.runtime.lock().unwrap().upgrade().unwrap();
            let actual = runtime
                .control_events
                .lock()
                .unwrap()
                .iter()
                .rev()
                .find_map(|event| match event {
                    super::transactional_replicator::ControlEvent::Role(role) => Some(*role),
                    _ => None,
                })
                .unwrap();
            assert!(
                actual == role
                    || (role == ReplicaRole::IdleSecondary
                        && actual == ReplicaRole::ActiveSecondary)
            );
            assert!(!runtime.ready.load(Ordering::Acquire));
            let gate = self.role_gate.lock().unwrap().clone();
            if let Some((expected, gate)) = gate {
                if expected == role {
                    self.event("role-start")?;
                    gate.wait().await.as_ref().clone()?;
                }
            }
            self.event(format!("role:{role:?}"))
        })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event("close-start")?;
            let gate = self.close_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                gate.wait().await.as_ref().clone()?;
            }
            self.event("close")
        })
    }
    fn abort(&self) {
        let _ = self.event("abort");
    }
    fn apply(
        &self,
        lsn: i64,
        tx: Arc<dyn TransactionBase>,
        context: ApplyContext,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>> {
        Box::pin(async move {
            self.event("apply-start")?;
            let gate = self.apply_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                gate.wait().await.as_ref().clone()?;
            }
            let result = self.point.apply(lsn, tx, context, metadata, data).await?;
            self.event("apply-end")?;
            Ok(result)
        })
    }
    fn unlock(&self, context: &dyn OperationContext) -> Result<()> {
        self.event("unlock")?;
        self.point.unlock(context)
    }
    fn remove_state(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move { self.event("remove") })
    }
    point!(prepare_checkpoint(lsn: i64) -> Result<()>);
    point!(perform_checkpoint(cancellation: Cancellation) -> ApiFuture<'_, ()>);
    point!(complete_checkpoint(cancellation: Cancellation) -> ApiFuture<'_, ()>);
    point!(backup_checkpoint(path: PathBuf, cancellation: Cancellation) -> ApiFuture<'_, ()>);
    point!(restore_checkpoint(path: PathBuf, cancellation: Cancellation) -> ApiFuture<'_, ()>);
    point!(get_current_state() -> Result<Option<Arc<dyn IOperationDataStream>>>);
    point!(begin_setting_current_state() -> ApiFuture<'_, ()>);
    point!(
        set_current_state(
            number: i64,
            data: OperationData,
            cancellation: Cancellation,
        ) -> ApiFuture<'_, ()>
    );
    point!(end_setting_current_state(cancellation: Cancellation) -> ApiFuture<'_, ()>);
    point!(
        prepare_for_remove(
            transaction: Arc<dyn TransactionBase>,
            cancellation: Cancellation,
        ) -> ApiFuture<'_, ()>
    );
}
type Created =
    Arc<Mutex<Option<oneshot::Sender<(Arc<TransactionalReplicator>, NativeRuntimeIntegration)>>>>;
struct Factory {
    native: NativeIntegrationProvider,
    created: Created,
    provider: Arc<Spy>,
    extra: Option<Arc<Spy>>,
    commit_apply_ack: bool,
    root: bool,
    settings: fube_data::Settings,
}
struct Replica {
    native: NativeRuntimeIntegration,
    created: Created,
    provider: Arc<Spy>,
    extra: Option<Arc<Spy>>,
    commit_apply_ack: bool,
    root: bool,
    settings: fube_data::Settings,
    runtime: Mutex<Option<Arc<TransactionalReplicator>>>,
}
impl IStatefulServiceFactory for Factory {
    fn create_replica(
        &self,
        _: String,
        _: String,
        _: &[u8],
        partition: uuid::Uuid,
        id: i64,
    ) -> Result<Box<dyn IStatefulServiceReplica>> {
        Ok(Box::new(Replica {
            native: self.native.capture(partition, id)?,
            created: self.created.clone(),
            provider: self.provider.clone(),
            extra: self.extra.clone(),
            commit_apply_ack: self.commit_apply_ack,
            root: self.root,
            settings: self.settings.clone(),
            runtime: Mutex::new(None),
        }))
    }
}
impl IStatefulServiceReplica for Replica {
    fn open(
        &self,
        _: OpenMode,
        partition: Arc<dyn IStatefulServicePartition>,
        _: Cancellation,
    ) -> ApiFuture<'_, Box<dyn IPrimaryReplicator>> {
        Box::pin(async move {
            let mut providers: Vec<(i64, Arc<dyn IStateProvider2>)> =
                vec![(10, self.provider.clone())];
            if let Some(extra) = &self.extra {
                providers.push((11, extra.clone()));
            }
            let runtime = TransactionalReplicator::create_with_config(
                partition,
                self.native.clone(),
                ReplicationEndpointOptions {
                    listen_address: "127.0.0.1:0".into(),
                    advertised_ip: None,
                    actor_incarnation: uuid::Uuid::new_v4(),
                },
                self.settings.clone(),
                RuntimeConfig {
                    log_settings: LogSettings {
                        enable_secondary_commit_apply_acknowledgement: self.commit_apply_ack,
                        ..Default::default()
                    },
                    registry: None,
                    providers,
                    work_folder: PathBuf::from("/tmp/fube-lifecycle"),
                    storage: RuntimeStorage::Memory(1024 * 1024),
                    data_loss: Arc::new(DataLoss),
                },
            )?;
            *self.provider.runtime.lock().unwrap() = Arc::downgrade(&runtime);
            if let Some(extra) = &self.extra {
                *extra.runtime.lock().unwrap() = Arc::downgrade(&runtime);
            }
            *self.runtime.lock().unwrap() = Some(runtime.clone());
            self.created
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send((runtime.clone(), self.native.clone()))
                .ok();
            if self.root {
                Ok(Box::new((*runtime.composite()).clone()) as Box<dyn IPrimaryReplicator>)
            } else {
                Ok(Box::new(rap::DelegatingPrimary(runtime.composite()))
                    as Box<dyn IPrimaryReplicator>)
            }
        })
    }
    fn change_role(&self, _: ReplicaRole, _: Cancellation) -> ApiFuture<'_, String> {
        Box::pin(async { Ok("model://lifecycle".into()) })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn abort(&self) {
        if let Some(runtime) = self.runtime.lock().unwrap().as_ref() {
            runtime.logging.close_activity_gate();
        }
    }
}
struct Fixture {
    host: Arc<rap::Host>,
    runtime: Arc<TransactionalReplicator>,
    native: NativeRuntimeIntegration,
    spy: Arc<Spy>,
}
impl Fixture {
    async fn start(
        partition: uuid::Uuid,
        id: i64,
        role: ReplicaRole,
        root: bool,
        spy: Arc<Spy>,
    ) -> Self {
        Self::with_commit_ack(partition, id, role, root, spy, false).await
    }

    async fn with_commit_ack(
        partition: uuid::Uuid,
        id: i64,
        role: ReplicaRole,
        root: bool,
        spy: Arc<Spy>,
        commit_apply_ack: bool,
    ) -> Self {
        let (send, recv) = oneshot::channel();
        let input = spy.clone();
        let host = rap::Host::start(partition, id, role, move |native| {
            Box::new(Factory {
                native,
                created: Arc::new(Mutex::new(Some(send))),
                provider: input,
                extra: None,
                commit_apply_ack,
                root,
                settings: fube_data::Settings {
                    provider_operations: 1,
                    ..Default::default()
                },
            })
        })
        .await;
        let (runtime, native) = recv.await.unwrap();
        Self {
            host,
            runtime,
            native,
            spy,
        }
    }
    async fn configure(&self) {
        self.host
            .configure(NativeReplicaSetConfiguration {
                epoch: epoch(),
                replicas: vec![],
                write_quorum: 1,
                local_member: true,
            })
            .await
            .unwrap();
    }
}
async fn until(condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn payload(key: i64) -> OperationData {
    OperationData::new(vec![[key.to_le_bytes(), (key * 10).to_le_bytes()].concat()]).unwrap()
}

struct Frames {
    records: Vec<OperationData>,
    next: Mutex<usize>,
    eof: Option<Completion<()>>,
}
impl fube_data::IOperationDataStream for Frames {
    fn get_next(&self, _: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            let next = {
                let mut next = self.next.lock().unwrap();
                let current = *next;
                *next += 1;
                current
            };
            if let Some(record) = self.records.get(next) {
                return Ok(Some(record.clone()));
            }
            if let Some(eof) = &self.eof {
                eof.wait().await.as_ref().clone()?;
            }
            Ok(None)
        })
    }
}
struct CopySource {
    tail: AtomicI64,
    records: Mutex<Vec<OperationData>>,
    eof: Mutex<Option<Completion<()>>>,
}
impl fube_data::IStateProvider for CopySource {
    fn get_last_committed_sequence_number(&self) -> Result<i64> {
        Ok(self.tail.load(Ordering::Acquire))
    }
    fn update_epoch(&self, _: Epoch, _: i64, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn on_data_loss(&self, _: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
    fn get_copy_context(&self) -> Result<Arc<dyn fube_data::IOperationDataStream>> {
        Err(Error::InvalidInput("volatile fixture has null context"))
    }
    fn get_copy_state(
        &self,
        up_to: i64,
        context: Option<Arc<dyn fube_data::IOperationDataStream>>,
    ) -> Result<Arc<dyn fube_data::IOperationDataStream>> {
        assert!(context.is_none());
        assert!(up_to <= self.tail.load(Ordering::Acquire));
        Ok(Arc::new(Frames {
            records: self.records.lock().unwrap().clone(),
            next: Mutex::new(0),
            eof: self.eof.lock().unwrap().clone(),
        }))
    }
}
type SourceCreated = Arc<Mutex<Option<oneshot::Sender<Arc<dyn fube_data::IStateReplicator>>>>>;
struct SourceFactory {
    native: NativeIntegrationProvider,
    created: SourceCreated,
    provider: Arc<CopySource>,
}
struct SourceReplica {
    native: NativeRuntimeIntegration,
    created: SourceCreated,
    provider: Arc<CopySource>,
}
impl IStatefulServiceFactory for SourceFactory {
    fn create_replica(
        &self,
        _: String,
        _: String,
        _: &[u8],
        partition: uuid::Uuid,
        id: i64,
    ) -> Result<Box<dyn IStatefulServiceReplica>> {
        Ok(Box::new(SourceReplica {
            native: self.native.capture(partition, id)?,
            created: self.created.clone(),
            provider: self.provider.clone(),
        }))
    }
}
impl IStatefulServiceReplica for SourceReplica {
    fn open(
        &self,
        _: OpenMode,
        partition: Arc<dyn IStatefulServicePartition>,
        _: Cancellation,
    ) -> ApiFuture<'_, Box<dyn IPrimaryReplicator>> {
        Box::pin(async move {
            let lower = self.native.create_replicator(
                partition,
                self.provider.clone(),
                None,
                ReplicationEndpointOptions {
                    listen_address: "127.0.0.1:0".into(),
                    advertised_ip: None,
                    actor_incarnation: uuid::Uuid::new_v4(),
                },
                Default::default(),
            )?;
            self.created
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(lower.get_state_replicator())
                .ok();
            Ok(Box::new((*lower).clone()) as Box<dyn IPrimaryReplicator>)
        })
    }
    fn change_role(&self, _: ReplicaRole, _: Cancellation) -> ApiFuture<'_, String> {
        Box::pin(async { Ok("model://controlled-copy-source".into()) })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn abort(&self) {}
}
struct Source {
    host: Arc<rap::Host>,
    state: Arc<dyn fube_data::IStateReplicator>,
    provider: Arc<CopySource>,
}
impl Source {
    async fn start(
        partition: uuid::Uuid,
        records: Vec<OperationData>,
        eof: Option<Completion<()>>,
    ) -> Self {
        Self::start_at(partition, 1, records, eof).await
    }
    async fn start_at(
        partition: uuid::Uuid,
        id: i64,
        records: Vec<OperationData>,
        eof: Option<Completion<()>>,
    ) -> Self {
        let (send, recv) = oneshot::channel();
        let provider = Arc::new(CopySource {
            tail: AtomicI64::new(1),
            records: Mutex::new(records),
            eof: Mutex::new(eof),
        });
        let input = provider.clone();
        let host = rap::Host::start(partition, id, ReplicaRole::Primary, move |native| {
            Box::new(SourceFactory {
                native,
                created: Arc::new(Mutex::new(Some(send))),
                provider: input,
            })
        })
        .await;
        let state = recv.await.unwrap();
        host.configure(NativeReplicaSetConfiguration {
            epoch: epoch(),
            replicas: vec![],
            write_quorum: 1,
            local_member: true,
        })
        .await
        .unwrap();
        Self {
            host,
            state,
            provider,
        }
    }
    async fn replicate(&self, record: Record) -> i64 {
        let mut admitted = self
            .state
            .replicate(record.encode().unwrap(), Cancellation::default())
            .await
            .unwrap();
        self.provider
            .tail
            .store(admitted.sequence_number, Ordering::Release);
        admitted
            .completion
            .wait(Cancellation::default())
            .await
            .unwrap();
        admitted.sequence_number
    }
}
fn header(stage: i32) -> OperationData {
    OperationData::new(vec![[
        1u32.to_le_bytes().as_slice(),
        stage.to_le_bytes().as_slice(),
        1i64.to_le_bytes().as_slice(),
    ]
    .concat()])
    .unwrap()
}
fn single(id: i64, key: i64) -> Record {
    Record {
        lsn: -1,
        kind: RecordKind::Begin {
            transaction_id: id,
            single: true,
            metadata: Some(super::named::encode(10, None).unwrap()),
            redo: Some(payload(key)),
            undo: None,
        },
    }
}
fn descriptor(target: &Fixture) -> fube_runtime::extensions::NativeReplicaDescriptor {
    fube_runtime::extensions::NativeReplicaDescriptor {
        node_id: [2; 16],
        node_instance: 1,
        replica_id: 2,
        incarnation: 12,
        role: ReplicaRole::IdleSecondary,
        previous_role: ReplicaRole::None,
        up: true,
        ready: true,
        must_catch_up: false,
        address: target.host.replication_address().unwrap(),
        progress: fube_runtime::extensions::ReplicationProgress { first: 1, last: 1 },
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_copy_stage_admission_preserves_header_and_exact_log_trailer_rejection_without_ack() {
    let mut cases = Vec::new();
    for stage in [4, 5, -1, i32::MIN] {
        cases.push((vec![header(stage)], false, false));
    }
    let bytes = header(7).to_segments().remove(0);
    cases.push((
        vec![OperationData::new(vec![bytes[..15].to_vec()]).unwrap()],
        false,
        true,
    ));
    let mut extended = bytes.clone();
    extended.push(0);
    cases.push((
        vec![OperationData::new(vec![extended]).unwrap()],
        false,
        true,
    ));
    cases.push((
        vec![OperationData::new(vec![bytes[..8].to_vec(), bytes[8..].to_vec()]).unwrap()],
        false,
        true,
    ));
    for trailer in [
        vec![7, 0, 0],
        vec![7, 0, 0, 0, 0],
        7i32.to_be_bytes().to_vec(),
        3i32.to_le_bytes().to_vec(),
        (-1i32).to_le_bytes().to_vec(),
    ] {
        cases.push((
            vec![header(7), OperationData::new(vec![trailer]).unwrap()],
            true,
            false,
        ));
    }
    for (records, header_acknowledged, invalid_header_length) in cases {
        let partition = uuid::Uuid::new_v4();
        let target =
            Fixture::start(partition, 2, ReplicaRole::IdleSecondary, false, Spy::new()).await;
        let source = Source::start(partition, records, None).await;
        let sender = source.host.clone();
        let member = descriptor(&target);
        let cancel = Cancellation::default();
        let token = cancel.clone();
        let building = tokio::spawn(async move { sender.build(member, token).await });
        until(|| {
            target
                .runtime
                .secondary
                .generation()
                .is_some_and(|generation| generation.copy_done.is_completed())
        })
        .await;
        let generation = target.runtime.secondary.generation().unwrap();
        let error = generation
            .copy_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap_err();
        let acknowledgments = target
            .runtime
            .secondary
            .operation_events
            .lock()
            .unwrap()
            .clone();
        let began = target
            .runtime
            .logging
            .state_manager
            .copy_progress()
            .is_some();
        cancel.cancel();
        let _ = building.await.unwrap();
        source.host.remove(descriptor(&target)).await.unwrap();
        let lower = target.runtime.composite();
        target
            .native
            .execution()
            .try_reserve()
            .unwrap()
            .run_owned(move || {
                lower.abort();
                Ok(())
            })
            .await
            .unwrap();
        let _ = target.runtime.terminal.wait().await;
        target
            .runtime
            .cleanup_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        drop(source.host);
        drop(target.host);

        if invalid_header_length {
            assert!(matches!(
                error,
                Error::InvalidInput("native copy header length")
            ));
        } else {
            assert_eq!(
                error.native_code(),
                Some(super::status::Status::NotImplemented.code())
            );
        }
        assert_eq!(
            acknowledgments,
            if header_acknowledged {
                vec![("copy", 1, true)]
            } else {
                vec![]
            }
        );
        assert!(!began);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_wait_idle_active_keeps_live_replication_and_single_capture_reaches_barrier() {
    for root in [false, true] {
        let partition = uuid::Uuid::new_v4();
        let target =
            Fixture::start(partition, 2, ReplicaRole::IdleSecondary, root, Spy::new()).await;
        let eof = Completion::new();
        let source = Source::start(partition, vec![header(2)], Some(eof.clone())).await;
        let node = descriptor(&target);
        let build_host = source.host.clone();
        let building =
            tokio::spawn(async move { build_host.build(node, Cancellation::default()).await });
        until(|| {
            target
                .runtime
                .secondary
                .operation_events
                .lock()
                .unwrap()
                .contains(&("copy", 1, true))
                && !target
                    .runtime
                    .secondary
                    .generation()
                    .unwrap()
                    .copy_done
                    .is_completed()
        })
        .await;
        let changing = target.host.clone();
        let active =
            tokio::spawn(async move { changing.change_role(ReplicaRole::ActiveSecondary).await });
        let entered = tokio::time::timeout(Duration::from_secs(3), async {
            while !target.runtime.control_events.lock().unwrap().contains(
                &super::transactional_replicator::ControlEvent::RoleResult(
                    ReplicaRole::ActiveSecondary,
                    true,
                ),
            ) {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let before_eos = target.runtime.control_events.lock().unwrap().clone();
        let provider_before_eos = target.spy.events.lock().unwrap().clone();
        eprintln!("PUBLIC before source EOS release: entered={entered:?} controls={before_eos:?} provider={provider_before_eos:?} copy={:?}", target.runtime.secondary.operation_events.lock().unwrap());
        eof.complete(Ok(()));
        let built = building.await.unwrap();
        let changed = active.await.unwrap();
        eprintln!("PUBLIC after source EOS release: Build={built:?} role={changed:?} controls={:?} provider={:?}", target.runtime.control_events.lock().unwrap(), target.spy.events.lock().unwrap());
        if entered.is_err() || built.is_err() || changed.is_err() {
            let control = target.runtime.composite();
            let _ = target
                .native
                .execution()
                .try_reserve()
                .unwrap()
                .run_owned(move || {
                    control.abort();
                    Ok(())
                })
                .await;
            let _ = target.runtime.cleanup_done.wait().await;
            let _ = source.host.remove(descriptor(&target)).await;
            drop(source.host);
            drop(target.host);
            assert!(
                entered.is_ok() && built.is_ok() && changed.is_ok(),
                "public copy/role trace above; terminal cleanup completed before assertion"
            );
            return;
        }
        let live_replication = !target
            .runtime
            .secondary
            .generation()
            .unwrap()
            .done
            .is_completed();
        let readable = target.runtime.get_is_readable();
        let mut node = descriptor(&target);
        node.role = ReplicaRole::ActiveSecondary;
        source
            .host
            .configure(NativeReplicaSetConfiguration {
                epoch: epoch(),
                replicas: vec![node],
                write_quorum: 2,
                local_member: true,
            })
            .await
            .unwrap();
        let n = source.replicate(single(200, 1)).await;
        until(|| {
            target
                .runtime
                .secondary
                .operation_events
                .lock()
                .unwrap()
                .contains(&("replication", n, true))
        })
        .await;
        assert!(
            !target.spy.has("apply-start"),
            "flush ACK is not transaction Apply"
        );
        let barrier = source
            .replicate(Record {
                lsn: -1,
                kind: RecordKind::Barrier { last_stable_lsn: 1 },
            })
            .await;
        until(|| target.spy.has("apply-end") && target.runtime.logging.version() >= barrier).await;
        assert!(
            target
                .runtime
                .secondary
                .operation_events
                .lock()
                .unwrap()
                .contains(&("replication", barrier, true)),
            "provider_operations=1 reached the next Barrier after actual ACK/drop retirement"
        );
        drop(source.host);
        drop(target.host);
        target
            .runtime
            .terminal
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        assert!(!provider_before_eos
            .iter()
            .any(|event| event == "role:ActiveSecondary"));
        assert!(
            live_replication,
            "Idle→Active must not join still-live replication EOS"
        );
        assert!(readable);
    }
}

async fn promotion_pair(root: bool) -> (Source, Fixture) {
    promotion_pair_with_commit_ack(root, false).await
}

async fn promotion_pair_with_commit_ack(root: bool, enabled: bool) -> (Source, Fixture) {
    let partition = uuid::Uuid::new_v4();
    let target = Fixture::with_commit_ack(
        partition,
        2,
        ReplicaRole::IdleSecondary,
        root,
        Spy::new(),
        enabled,
    )
    .await;
    let source = Source::start(partition, vec![header(2)], None).await;
    source
        .host
        .build(descriptor(&target), Cancellation::default())
        .await
        .unwrap();
    target
        .host
        .change_role(ReplicaRole::ActiveSecondary)
        .await
        .unwrap();
    let mut node = descriptor(&target);
    node.role = ReplicaRole::ActiveSecondary;
    source
        .host
        .configure(NativeReplicaSetConfiguration {
            epoch: epoch(),
            replicas: vec![node],
            write_quorum: 2,
            local_member: true,
        })
        .await
        .unwrap();
    (source, target)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_ack_waits_for_apply_without_a_replicated_barrier() {
    let (source, target) = promotion_pair_with_commit_ack(true, true).await;
    let gate = Completion::new();
    *target.spy.apply_gate.lock().unwrap() = Some(gate.clone());
    let manager = &target.runtime.logging;
    let stable = manager.stable();
    let mut admitted = source
        .state
        .replicate(single(301, 1).encode().unwrap(), Cancellation::default())
        .await
        .unwrap();
    let lsn = admitted.sequence_number;
    source.provider.tail.store(lsn, Ordering::Release);
    until(|| target.spy.has("apply-start")).await;
    let commit = manager.activity(lsn);
    assert!(commit.flush.wait().await.is_ok());
    assert!(!commit.apply.is_completed());
    let mut reader = manager.versions.register();
    assert!(futures_util::poll!(&mut reader).is_pending());
    let quorum = admitted.completion.wait(Cancellation::default());
    tokio::pin!(quorum);
    assert!(futures_util::poll!(&mut quorum).is_pending());
    assert!(!target
        .runtime
        .secondary
        .operation_events
        .lock()
        .unwrap()
        .contains(&("replication", lsn, true)));
    gate.complete(Ok(()));
    tokio::time::timeout(Duration::from_secs(3), quorum)
        .await
        .unwrap()
        .unwrap();
    assert!(commit.apply.wait().await.is_ok());
    assert_eq!(reader.await.unwrap(), lsn);
    manager.versions.unregister(lsn).unwrap();
    assert_eq!(manager.stable(), stable);
    assert_eq!(manager.tail(), lsn);
    assert_eq!(target.spy.point.versions(1)[0].commit, lsn);
    drop(source.host);
    drop(target.host);
    target
        .runtime
        .terminal
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_apply_failure_settles_copy_but_never_acknowledges_live_replication() {
    for copy in [false, true] {
        let gate = Completion::new();
        let (source, target) = if copy {
            let partition = uuid::Uuid::new_v4();
            let target = Fixture::with_commit_ack(
                partition,
                2,
                ReplicaRole::IdleSecondary,
                true,
                Spy::new(),
                true,
            )
            .await;
            (Source::start(partition, vec![], None).await, target)
        } else {
            promotion_pair_with_commit_ack(true, true).await
        };
        *target.spy.apply_gate.lock().unwrap() = Some(gate.clone());
        let mut record = single(302, 2);
        let cancel = Cancellation::default();
        let build = if copy {
            record.lsn = source.replicate(record.clone()).await;
            let packet =
                super::copy_codec::CopyMessage::Log(record.encode().unwrap().to_segments());
            *source.provider.records.lock().unwrap() = vec![header(7), packet.encode().unwrap()];
            let host = source.host.clone();
            let member = descriptor(&target);
            let token = cancel.clone();
            Some(tokio::spawn(async move { host.build(member, token).await }))
        } else {
            let admitted = source
                .state
                .replicate(record.encode().unwrap(), Cancellation::default())
                .await
                .unwrap();
            source
                .provider
                .tail
                .store(admitted.sequence_number, Ordering::Release);
            None
        };
        until(|| target.spy.has("apply-start")).await;
        let event = if copy {
            ("copy", 2, true)
        } else {
            ("replication", 2, true)
        };
        let acked = || {
            target
                .runtime
                .secondary
                .operation_events
                .lock()
                .unwrap()
                .contains(&event)
        };
        assert!(!acked());
        gate.complete(Err(Error::InvalidInput("secondary Apply failed")));
        let generation = target.runtime.secondary.generation().unwrap();
        until(|| generation.done.is_completed()).await;
        assert!(generation.done.wait().await.is_err());
        assert_eq!(acked(), copy);
        if let Some(build) = build {
            cancel.cancel();
            let _ = build.await.unwrap();
            source.host.remove(descriptor(&target)).await.unwrap();
        }
        drop(source.host);
        drop(target.host);
        assert!(target.runtime.terminal.wait().await.is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promotion_aborts_interleaved_inherited_chains_without_a_client_write() {
    let (source, target) = promotion_pair(true).await;
    for id in [303, 304] {
        let mut begin = single(id, id);
        let RecordKind::Begin { single, .. } = &mut begin.kind else {
            unreachable!()
        };
        *single = false;
        source.replicate(begin).await;
    }
    let mut parents = std::collections::BTreeMap::new();
    for id in [304, 303] {
        let lsn = source
            .replicate(Record {
                lsn: -1,
                kind: RecordKind::Operation {
                    transaction_id: id,
                    redo_only: false,
                    metadata: Some(super::named::encode(10, None).unwrap()),
                    redo: Some(payload(id + 10)),
                    undo: None,
                },
            })
            .await;
        parents.insert(id, lsn);
    }
    let manager = &target.runtime.logging;
    let last = manager.tail();
    assert_eq!(manager.map.pending().len(), 2);
    let logging = target.runtime.runtime_lower();
    let pause = Completion::new();
    *logging.group_pause.lock().unwrap() = Some(pause.clone());
    let promoted = tokio::time::timeout(
        Duration::from_secs(3),
        target.host.change_role(ReplicaRole::Primary),
    )
    .await;
    pause.complete(Ok(()));
    promoted
        .expect("promotion must not await abort processing")
        .unwrap();
    target.configure().await;
    until(|| manager.map.pending().is_empty() && manager.stable() > last).await;
    assert!(matches!(
        manager.activity(last + 1).node.record().kind,
        RecordKind::End {
            committed: false,
            ..
        }
    ));
    for activity in manager.records() {
        if let RecordKind::End {
            transaction_id,
            committed,
        } = activity.node.record().kind
        {
            assert!(!committed && activity.node.is_enlisted());
            assert_eq!(
                parents.remove(&transaction_id),
                Some(activity.node.parent().unwrap().lsn())
            );
            activity.result.wait().await.as_ref().clone().unwrap();
        }
    }
    assert!(parents.is_empty());
    assert!(!target.spy.has("apply-start"));
    let tx = target.runtime.create_transaction().unwrap();
    target.spy.point.write(tx.as_ref(), 10, 1, 10).unwrap();
    tx.commit().await.unwrap();
    tx.dispose().unwrap();
    assert_eq!(target.spy.point.versions(1).len(), 1);
    assert!(!target.spy.point.is_locked(1));
    drop(source.host);
    drop(target.host);
    target
        .runtime
        .terminal
        .wait()
        .await
        .as_ref()
        .clone()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promotion_waits_real_replication_eof_information_apply_before_provider_role() {
    for root in [false, true] {
        let (source, target) = promotion_pair(root).await;
        let gate = Completion::new();
        *target.spy.apply_gate.lock().unwrap() = Some(gate.clone());
        let sequence = source.replicate(single(300, 1)).await;
        until(|| {
            target
                .runtime
                .secondary
                .operation_events
                .lock()
                .unwrap()
                .contains(&("replication", sequence, true))
        })
        .await;
        assert!(!target.spy.has("apply-start"));
        let changing = target.host.clone();
        let promoted =
            tokio::spawn(async move { changing.change_role(ReplicaRole::Primary).await });
        until(|| target.spy.has("apply-start")).await; // EOF Information, NO final replicated Barrier
        assert!(!target.spy.has("role:Primary"));
        // Native ActiveSecondary readability is the applied-boundary/recovery
        // frontier comparison, not a blanket pending-promotion read prohibition.
        gate.complete(Ok(()));
        promoted.await.unwrap().unwrap();
        let events = target.spy.events.lock().unwrap().clone();
        assert!(
            events.iter().position(|e| e == "unlock").unwrap()
                < events.iter().position(|e| e == "role:Primary").unwrap()
        );
        target.configure().await;
        let manager = &target.runtime.logging;
        until(|| manager.stable() > sequence).await;
        assert_eq!(manager.tail(), sequence + 1);
        assert!(matches!(
            manager.activity(sequence + 1).node.record().kind,
            RecordKind::Barrier { .. }
        ));
        assert!(target.runtime.logging.records().iter().any(|a| matches!(
            a.node.record().kind,
            RecordKind::Information(InformationEvent::ReplicationFinished)
        ) && a.node.lsn() == sequence));
        drop(source.host);
        drop(target.host);
        target
            .runtime
            .terminal
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_batch_copy_preserves_lsns_and_copy_processing_fence_before_active_role() {
    for root in [false, true] {
        let partition = uuid::Uuid::new_v4();
        let target =
            Fixture::start(partition, 2, ReplicaRole::IdleSecondary, root, Spy::new()).await;
        let source = Source::start(partition, Vec::new(), None).await;
        let mut records = vec![
            Record {
                lsn: -1,
                kind: RecordKind::Begin {
                    transaction_id: 400,
                    single: false,
                    metadata: Some(super::named::encode(10, None).unwrap()),
                    redo: Some(payload(1)),
                    undo: None,
                },
            },
            Record {
                lsn: -1,
                kind: RecordKind::Operation {
                    transaction_id: 400,
                    redo_only: false,
                    metadata: Some(super::named::encode(10, None).unwrap()),
                    redo: Some(payload(2)),
                    undo: None,
                },
            },
            Record {
                lsn: -1,
                kind: RecordKind::End {
                    transaction_id: 400,
                    committed: true,
                },
            },
        ];
        for record in &mut records {
            record.lsn = source.replicate(record.clone()).await;
        }
        // The second batch repeats both an older record and the current tail.
        let batch = |records: &[Record]| {
            let mut segments = Vec::new();
            for record in records {
                segments.extend(record.encode().unwrap().to_segments());
            }
            super::copy_codec::CopyMessage::Log(segments)
                .encode()
                .unwrap()
        };
        *source.provider.records.lock().unwrap() =
            vec![header(7), batch(&records[..2]), batch(&records)];
        let gate = Completion::new();
        *target.spy.apply_gate.lock().unwrap() = Some(gate.clone());
        let node = descriptor(&target);
        let build_host = source.host.clone();
        let building =
            tokio::spawn(async move { build_host.build(node, Cancellation::default()).await });
        until(|| target.spy.has("apply-start") || target.runtime.fault_done.is_completed()).await;
        assert!(
            target.spy.has("apply-start"),
            "overlapping log copy faulted"
        );
        assert_eq!(target.runtime.logging.tail(), 4);
        assert!(!target
            .runtime
            .secondary
            .generation()
            .unwrap()
            .copy_done
            .is_completed());
        let changing = target.host.clone();
        let active =
            tokio::spawn(async move { changing.change_role(ReplicaRole::ActiveSecondary).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!target.spy.has("role:ActiveSecondary"));
        gate.complete(Ok(()));
        building.await.unwrap().unwrap();
        active.await.unwrap().unwrap();
        let applied = target
            .spy
            .point
            .events()
            .into_iter()
            .filter_map(|event| match event {
                PointEvent::Apply {
                    operation, commit, ..
                } => Some((operation, commit)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            applied,
            vec![(2, 4), (3, 4)],
            "copy overlap must not reapply records or replace embedded LSNs with copy ordinals"
        );
        drop(source.host);
        drop(target.host);
        target
            .runtime
            .terminal
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demotion_information_drains_apply_then_fresh_generation_old_eos_never_revives() {
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        f.configure().await;
        let warm = f.runtime.create_transaction().unwrap();
        warm.add_operation(None, None, Some(payload(0)), 10, None)
            .unwrap();
        warm.commit().await.unwrap();
        let logging = f.runtime.runtime_lower();
        logging.group_idle().await;
        let timer = Completion::new();
        *logging.group_pause.lock().unwrap() = Some(timer.clone());
        let apply = Completion::new();
        *f.spy.apply_gate.lock().unwrap() = Some(apply.clone());
        let transaction = f.runtime.create_transaction().unwrap();
        transaction
            .add_operation(None, None, Some(payload(1)), 10, None)
            .unwrap();
        let before = f.runtime.logging.tail();
        drop(transaction.commit());
        until(|| f.runtime.logging.tail() > before).await;
        let assigned = f.runtime.admitted_lsn();
        let changing = f.host.clone();
        let demoted =
            tokio::spawn(async move { changing.change_role(ReplicaRole::ActiveSecondary).await });
        until(|| {
            f.spy.has("apply-start")
                && f.runtime.logging.records().iter().any(|a| {
                    matches!(
                        a.node.record().kind,
                        RecordKind::Information(InformationEvent::PrimarySwap)
                    )
                })
        })
        .await;
        assert!(!f.spy.has("role:ActiveSecondary"));
        assert_eq!(
            f.runtime.admitted_lsn(),
            assigned,
            "localInfo has no lower LSN"
        );
        apply.complete(Ok(()));
        timer.complete(Ok(()));
        demoted.await.unwrap().unwrap();
        let old = f.runtime.secondary.generation().unwrap();
        let old_stream = f
            .runtime
            .state_replicator()
            .get_replication_stream()
            .unwrap();
        f.host.change_role(ReplicaRole::Primary).await.unwrap();
        assert!(old.done.is_completed());
        // A genuinely new native-issued reconfiguration generation, not an
        // identical repeated semantic RAP role request that may match an older
        // retry reply. No custom correlation field/protocol is introduced.
        f.host
            .change_epoch(Epoch {
                data_loss_number: 1,
                configuration_number: 2 << 32,
            })
            .await
            .unwrap();
        f.host
            .change_role(ReplicaRole::ActiveSecondary)
            .await
            .unwrap();
        let fresh = f.runtime.secondary.generation();
        assert!(
            fresh.is_some(),
            "role events {:?}; provider {:?}",
            f.runtime.role_events.lock().unwrap(),
            f.spy.events.lock().unwrap()
        );
        let fresh = fresh.unwrap();
        assert!(!Arc::ptr_eq(&old, &fresh));
        assert!(old_stream
            .get_operation(Cancellation::default())
            .await
            .unwrap()
            .is_none());
        assert!(!fresh.done.is_completed());
        drop(f.host);
        f.runtime.terminal.wait().await.as_ref().clone().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_drop_and_sync_abort_retain_owned_apply_before_provider_close() {
    for root in [false, true] {
        for abort in [false, true] {
            let f = Fixture::start(
                uuid::Uuid::new_v4(),
                1,
                ReplicaRole::Primary,
                root,
                Spy::new(),
            )
            .await;
            f.configure().await;
            let warm = f.runtime.create_transaction().unwrap();
            warm.add_operation(None, None, Some(payload(0)), 10, None)
                .unwrap();
            warm.commit().await.unwrap();
            let logging = f.runtime.runtime_lower();
            logging.group_idle().await;
            let timer = Completion::new();
            *logging.group_pause.lock().unwrap() = Some(timer.clone());
            let apply = Completion::new();
            *f.spy.apply_gate.lock().unwrap() = Some(apply.clone());
            let transaction = f.runtime.create_transaction().unwrap();
            transaction
                .add_operation(None, None, Some(payload(1)), 10, None)
                .unwrap();
            let tail = f.runtime.logging.tail();
            drop(transaction.commit());
            until(|| f.runtime.logging.tail() > tail).await;
            let lower = f.runtime.composite();
            let permit = f.native.execution().try_reserve().unwrap();
            if abort {
                permit
                    .run_owned(move || {
                        lower.abort();
                        Ok(())
                    })
                    .await
                    .unwrap();
            } else {
                let observed =
                    permit.run_future(async move { lower.close(Cancellation::default()).await });
                until(|| {
                    f.runtime
                        .composite()
                        .get_current_progress()
                        .is_err_and(|error| error.kind() == fube_runtime::ErrorKind::ObjectClosed)
                })
                .await;
                drop(observed); // observer abandonment is NOT lifecycle cancellation
            }
            until(|| {
                f.runtime.logging.records().iter().any(|a| {
                    matches!(
                        a.node.record().kind,
                        RecordKind::Information(InformationEvent::Closed)
                    )
                })
            })
            .await;
            assert!(
                !f.runtime.terminal.is_completed(),
                "syncAbort is not completed upper drain"
            );
            assert!(!f.spy.has("close-start"));
            assert!(!f.runtime.get_is_readable());
            apply.complete(Ok(()));
            timer.complete(Ok(()));
            f.runtime.terminal.wait().await.as_ref().clone().unwrap();
            assert!(f.spy.has("close"));
            assert!(f.spy.has("unlock"));
            drop(f.host);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_failure_closes_only_opened_providers_and_aborts_on_close_failure() {
    for root in [false, true] {
        for failed in ["initialize", "open", "recover"] {
            let (send, recv) = oneshot::channel();
            let spy = Spy::new();
            *spy.fail.lock().unwrap() = Some(failed.into());
            let input = spy.clone();
            let (host, result) = rap::Host::start_source_outcome(
                uuid::Uuid::new_v4(),
                rap::ReplicaSource {
                    replica_id: 1,
                    native_incarnation: 11,
                    node_id: [1; 16],
                    node_instance: 1,
                },
                ReplicaRole::Primary,
                move |native| {
                    Box::new(Factory {
                        native,
                        created: Arc::new(Mutex::new(Some(send))),
                        provider: input,
                        extra: None,
                        commit_apply_ack: false,
                        root,
                        settings: Default::default(),
                    })
                },
            )
            .await;
            let (runtime, _) = recv.await.unwrap();
            assert!(result.is_err());
            assert!(!runtime.get_is_readable());
            assert!(!spy.has("role:Primary"));
            assert_eq!(
                spy.has("close"),
                failed == "recover",
                "only successful Open transfers cleanup ownership"
            );
            drop(host);
        }
    }
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        *f.spy.fail.lock().unwrap() = Some("close-start".into());
        drop(f.host);
        f.runtime.terminal.wait().await.as_ref().clone().unwrap();
        assert!(
            f.spy.has("abort"),
            "native Close failure action AbortStateProvider succeeds terminally"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn role_failure_fences_same_owner_and_reports_first_processor_fault_once() {
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        *f.spy.fail.lock().unwrap() = Some("role:ActiveSecondary".into());
        let failed_role = f.host.change_role(ReplicaRole::ActiveSecondary).await;
        f.runtime.fault_done.wait().await.as_ref().clone().unwrap();
        let lower_live = f.runtime.composite().get_current_progress().is_ok();
        let fenced = !f.runtime.get_is_readable() && f.runtime.create_transaction().is_err();
        let before_terminal = f.runtime.control_events.lock().unwrap().clone();
        let premature_cleanup = f.runtime.terminal.is_completed() || f.spy.has("close");
        eprintln!("PUBLIC failed upper role: result={failed_role:?} lower_live={lower_live} fenced={fenced} controls={before_terminal:?} provider={:?}", f.spy.events.lock().unwrap());
        // RA/model ReportFault does not manufacture V1 Abort. Actual Host
        // terminal ownership sends ReplicaClose before shutting down the host.
        drop(f.host);
        let terminal = f.runtime.terminal.wait().await.as_ref().clone();
        f.runtime
            .cleanup_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        assert!(failed_role.is_err());
        assert!(lower_live && fenced && !premature_cleanup);
        assert!(!before_terminal.contains(&super::transactional_replicator::ControlEvent::Aborted));
        assert!(
            terminal.is_err(),
            "provider role error remains terminally observable"
        );
        assert_eq!(f.runtime.fault_reports.load(Ordering::Acquire), 1);
        assert_eq!(f.runtime.logging.faults.reported().len(), 1);
        assert!(!f.runtime.get_is_readable());
        assert!(f.spy.has("close"));
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lower_role_precedes_provider_callbacks_and_controls_partition_access() {
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        assert_eq!(
            &f.spy.events.lock().unwrap()[..4],
            ["initialize", "open", "recover", "role:Primary"]
        );
        f.configure().await;
        assert!(f.runtime.get_is_readable());
        let transaction = f.runtime.create_transaction().unwrap();
        transaction
            .add_operation(None, None, Some(payload(1)), 10, None)
            .unwrap();
        transaction.commit().await.unwrap();
        assert!(f.spy.has("apply-end"));
        assert!(f.spy.has("unlock"));
        drop(f.host);
        f.runtime.terminal.wait().await.as_ref().clone().unwrap();
        assert!(f.spy.has("close"));
        assert!(!f.runtime.get_is_readable());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_apply_fault_reports_once_without_inventing_lower_abort_or_quorum_success() {
    for root in [false, true] {
        let f = Fixture::start(
            uuid::Uuid::new_v4(),
            1,
            ReplicaRole::Primary,
            root,
            Spy::new(),
        )
        .await;
        f.configure().await;
        let warm = f.runtime.create_transaction().unwrap();
        warm.add_operation(None, None, Some(payload(0)), 10, None)
            .unwrap();
        warm.commit().await.unwrap();
        let logging = f.runtime.runtime_lower();
        logging.group_idle().await;
        let previous = f
            .spy
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.as_str() == "unlock")
            .count();
        *f.spy.fail.lock().unwrap() = Some("apply-start".into());
        // Actually constructed/Open, but not built from f: no fake serialized
        // endpoint and no receiver session capable of acknowledging f's suffix.
        let peer = Source::start_at(f.native.identity().partition_id, 3, vec![], None).await;
        f.host
            .configure(NativeReplicaSetConfiguration {
                epoch: epoch(),
                write_quorum: 2,
                local_member: true,
                replicas: vec![fube_runtime::extensions::NativeReplicaDescriptor {
                    node_id: [3; 16],
                    node_instance: 1,
                    replica_id: 3,
                    incarnation: 100,
                    role: ReplicaRole::ActiveSecondary,
                    previous_role: ReplicaRole::None,
                    up: true,
                    ready: true,
                    must_catch_up: false,
                    address: peer.host.replication_address().unwrap(),
                    progress: fube_runtime::extensions::ReplicationProgress {
                        first: 1,
                        last: f.runtime.composite().get_current_progress().unwrap(),
                    },
                }],
            })
            .await
            .unwrap();
        let transaction = f.runtime.create_transaction().unwrap();
        f.spy.point.write(transaction.as_ref(), 10, 1, 10).unwrap();
        let cached = f.runtime.create_transaction().unwrap();
        f.spy.point.write(cached.as_ref(), 10, 3, 30).unwrap();
        drop(transaction.commit());
        f.runtime.fault_done.wait().await.as_ref().clone().unwrap();
        assert!(
            f.runtime.composite().get_current_progress().is_ok(),
            "native ReportFault does NOT issue V1 Abort"
        );
        assert_eq!(transaction.get_state(), TransactionState::Committing);
        assert_eq!(f.runtime.fault_reports.load(Ordering::Acquire), 1);
        assert!(!f.runtime.get_is_readable());
        assert!(f.runtime.create_transaction().is_err());
        assert_eq!(
            f.spy
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.as_str() == "unlock")
                .count(),
            previous,
            "accepted failure retains quorum and original Unlock"
        );
        cached.abort().unwrap(); // live service cleanup survives first-fault app fencing
        assert_eq!(cached.get_state(), TransactionState::Aborted);
        // Actual native control, representing RA's later terminal decision.
        let lower = f.runtime.composite();
        f.native
            .execution()
            .try_reserve()
            .unwrap()
            .run_owned(move || {
                lower.abort();
                Ok(())
            })
            .await
            .unwrap();
        assert!(f.runtime.terminal.wait().await.is_err());
        f.runtime
            .cleanup_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        until(|| transaction.get_state() == TransactionState::Faulted).await;
        assert_eq!(
            f.spy
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.as_str() == "unlock")
                .count(),
            previous + 2
        );
        assert!(f.spy.has("close"));
        drop(f.host);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_role_callback_readiness_fence_and_native_transient_write_access() {
    for root in [false, true] {
        let partition = uuid::Uuid::new_v4();
        let target =
            Fixture::start(partition, 2, ReplicaRole::IdleSecondary, root, Spy::new()).await;
        let source = Source::start(partition, vec![header(2)], None).await;
        source
            .host
            .build(descriptor(&target), Cancellation::default())
            .await
            .unwrap();
        let role = Completion::new();
        *target.spy.role_gate.lock().unwrap() = Some((ReplicaRole::ActiveSecondary, role.clone()));
        let changing = target.host.clone();
        let active =
            tokio::spawn(async move { changing.change_role(ReplicaRole::ActiveSecondary).await });
        until(|| target.spy.has("role-start")).await;
        assert_eq!(target.runtime.get_role(), ReplicaRole::ActiveSecondary);
        assert!(!target.runtime.get_is_readable());
        assert!(target.runtime.create_transaction().is_err());
        let mut member = descriptor(&target);
        member.role = ReplicaRole::ActiveSecondary;
        source
            .host
            .configure(NativeReplicaSetConfiguration {
                epoch: epoch(),
                replicas: vec![member],
                write_quorum: 2,
                local_member: true,
            })
            .await
            .unwrap();
        source.replicate(single(800, 1)).await;
        source
            .replicate(Record {
                lsn: -1,
                kind: RecordKind::Barrier { last_stable_lsn: 1 },
            })
            .await;
        assert!(
            !target.spy.has("apply-start"),
            "paused dispatch must not race provider role callback despite flush/ACK progress"
        );
        role.complete(Ok(()));
        active.await.unwrap().unwrap();
        until(|| target.spy.has("apply-end")).await;
        assert!(target.runtime.get_is_readable());
        assert!(target.runtime.get("fabric:/lifecycle").is_ok());
        drop(source.host);
        drop(target.host);
        target
            .runtime
            .terminal
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_replication_flush_never_acks_and_invalid_copy_batch_preflights_all() {
    enum Failure {
        LiveFlush,
        MissingMetadata,
        CopyGap,
    }
    for root in [false, true] {
        for failure in [
            Failure::LiveFlush,
            Failure::MissingMetadata,
            Failure::CopyGap,
        ] {
            let partition = uuid::Uuid::new_v4();
            let target =
                Fixture::start(partition, 2, ReplicaRole::IdleSecondary, root, Spy::new()).await;
            let source = Source::start(partition, vec![header(2)], None).await;
            if !matches!(failure, Failure::LiveFlush) {
                let mut valid = single(600, 1);
                valid.lsn = source.replicate(valid.clone()).await;
                let mut segments = valid.encode().unwrap().to_segments();
                let mut invalid = if matches!(failure, Failure::CopyGap) {
                    single(601, 2)
                } else {
                    Record {
                        lsn: -1,
                        kind: RecordKind::Operation {
                            transaction_id: -601,
                            redo_only: true,
                            metadata: None,
                            redo: Some(payload(2)),
                            undo: None,
                        },
                    }
                };
                invalid.lsn = source.replicate(invalid.clone()).await;
                if matches!(failure, Failure::CopyGap) {
                    invalid.lsn += 1;
                }
                segments.extend(invalid.encode().unwrap().to_segments());
                segments.push(7i32.to_le_bytes().to_vec());
                *source.provider.records.lock().unwrap() =
                    vec![header(7), OperationData::new(segments).unwrap()];
                let node = descriptor(&target);
                let sender = source.host.clone();
                let cancel = Cancellation::default();
                let token = cancel.clone();
                let building = tokio::spawn(async move { sender.build(node, token).await });
                tokio::time::timeout(Duration::from_secs(3), target.runtime.fault_done.wait())
                    .await
                    .expect("an ordered stream cannot fill a missing LSN while waiting for flush")
                    .as_ref()
                    .clone()
                    .unwrap();
                assert_eq!(
                    target.runtime.logging.tail(),
                    1,
                    "invalid later record rejects BEFORE valid earlier batch append"
                );
                assert_eq!(
                    *target.runtime.secondary.operation_events.lock().unwrap(),
                    [("copy", 1, true)]
                );
                assert!(target.runtime.logging.map.latest_records().is_empty());
                assert!(!target.spy.has("apply-start"));
                cancel.cancel();
                let _ = building.await.unwrap();
                source.host.remove(descriptor(&target)).await.unwrap();
            } else {
                source
                    .host
                    .build(descriptor(&target), Cancellation::default())
                    .await
                    .unwrap();
                target
                    .host
                    .change_role(ReplicaRole::ActiveSecondary)
                    .await
                    .unwrap();
                let mut node = descriptor(&target);
                node.role = ReplicaRole::ActiveSecondary;
                source
                    .host
                    .configure(NativeReplicaSetConfiguration {
                        epoch: epoch(),
                        replicas: vec![node],
                        write_quorum: 2,
                        local_member: true,
                    })
                    .await
                    .unwrap();
                target
                    .runtime
                    .logging
                    .memory()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .write_error =
                    Some(Error::InvalidInput("controlled replication flush failure"));
                let admitted = source
                    .state
                    .replicate(single(700, 1).encode().unwrap(), Cancellation::default())
                    .await
                    .unwrap();
                source
                    .provider
                    .tail
                    .store(admitted.sequence_number, Ordering::Release);
                target
                    .runtime
                    .fault_done
                    .wait()
                    .await
                    .as_ref()
                    .clone()
                    .unwrap();
                assert!(
                    !target
                        .runtime
                        .secondary
                        .operation_events
                        .lock()
                        .unwrap()
                        .contains(&("replication", 2, true)),
                    "failed flush has NO public service ACK"
                );
                assert!(!target.spy.has("apply-start"));
                assert!(target
                    .runtime
                    .logging
                    .activity(2)
                    .flush
                    .wait()
                    .await
                    .is_err());
            }

            let lower = target.runtime.composite();
            target
                .native
                .execution()
                .try_reserve()
                .unwrap()
                .run_owned(move || {
                    lower.abort();
                    Ok(())
                })
                .await
                .unwrap();
            assert!(target.runtime.terminal.wait().await.is_err());
            target
                .runtime
                .cleanup_done
                .wait()
                .await
                .as_ref()
                .clone()
                .unwrap();
            assert_eq!(target.runtime.fault_reports.load(Ordering::Acquire), 1);
            drop(source.host);
            drop(target.host);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copied_log_flush_failure_settles_then_acks_batch_but_never_ends_state_or_claims_success() {
    for root in [false, true] {
        let partition = uuid::Uuid::new_v4();
        let target =
            Fixture::start(partition, 2, ReplicaRole::IdleSecondary, root, Spy::new()).await;
        let source = Source::start(partition, Vec::new(), None).await;
        let mut copied = single(900, 1);
        copied.lsn = source.replicate(copied.clone()).await;
        let update = Record {
            lsn: 1,
            kind: RecordKind::UpdateEpoch {
                epoch: epoch(),
                primary_replica_id: 1,
                timestamp_ticks: 0,
            },
        };
        let mut buffers = update.encode().unwrap().to_segments();
        buffers.extend(copied.encode().unwrap().to_segments());
        buffers.push(7i32.to_le_bytes().to_vec());
        *source.provider.records.lock().unwrap() =
            vec![header(7), OperationData::new(buffers).unwrap()];
        // The copied local UE initializes the real source epoch before the
        // existing-owned logical write fails. Fail N, not bootstrap/metadata.
        target
            .runtime
            .logging
            .memory()
            .unwrap()
            .lock()
            .unwrap()
            .write_error = Some(Error::InvalidInput("copied batch flush failure"));
        target
            .runtime
            .logging
            .memory()
            .unwrap()
            .lock()
            .unwrap()
            .write_error_after = 1;
        let member = descriptor(&target);
        let sender = source.host.clone();
        let cancel = Cancellation::default();
        let token = cancel.clone();
        let building = tokio::spawn(async move { sender.build(member, token).await });
        target
            .runtime
            .fault_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        // Header ACK only is1. Native copied-log waiter settlement still ACKs the
        // failed batch2, unlike failed replication flush in the preceding test.
        until(|| {
            target
                .runtime
                .secondary
                .operation_events
                .lock()
                .unwrap()
                .contains(&("copy", 2, true))
        })
        .await;
        let generation = target.runtime.secondary.generation().unwrap();
        assert!(generation.copy_done.wait().await.is_err());
        assert!(!target.spy.has("apply-start"));
        assert!(!target.spy.point.events().iter().any(|e| matches!(
            e,
            PointEvent::Callback {
                kind: CallbackKind::EndCopy,
                ..
            }
        )));
        cancel.cancel();
        let _ = building.await.unwrap();
        source.host.remove(descriptor(&target)).await.unwrap();
        let lower = target.runtime.composite();
        target
            .native
            .execution()
            .try_reserve()
            .unwrap()
            .run_owned(move || {
                lower.abort();
                Ok(())
            })
            .await
            .unwrap();
        assert!(target.runtime.terminal.wait().await.is_err());
        target
            .runtime
            .cleanup_done
            .wait()
            .await
            .as_ref()
            .clone()
            .unwrap();
        drop(source.host);
        drop(target.host);
    }
}
