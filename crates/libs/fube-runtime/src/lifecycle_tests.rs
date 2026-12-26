use super::*;
use fube_core::protocol::NativeActivityType;
use fube_core::protocol::NativeProxyFlags;
use fube_core::protocol::NativeServiceOperation;
use fube_core::protocol::NativeServicePackageActivationMode;
use fube_core::protocol::{NativeReplicaRole, NativeReplicaState};
#[path = "reporting_tests.rs"]
mod reporting_tests;
#[path = "stateful_tests.rs"]
pub(crate) mod stateful_tests;
use fube_rap_test_support::transport::{message, ModelPeer, Received as Message};
use fubst::serde::{from_slice, to_vec};
use furpc::MessageId;
use tokio::{net::TcpListener, sync::Notify};

#[tokio::test]
async fn stateless_partition_kind_admission_keeps_unknowns_and_existing_range_checks() {
    let h = Harness::new().await;
    let mut request = h.request(1, 1, 0);
    for code in [i64::MIN, -1, 0, 1, 2, 3, 4, i64::MAX] {
        request.unit.consistency.kind = NativePartitionKind::from(code);
        let decoded: ProxyRequest = from_slice(&to_vec(&request).unwrap()).unwrap();
        assert_eq!(decoded.unit.consistency.kind.code(), code);
        assert_eq!(
            validate(&h.engine.shared, &decoded).is_ok(),
            (1..=3).contains(&code)
        );
    }
    request.unit.consistency.low = 1;
    request.unit.consistency.high = 0;
    for kind in [
        NativePartitionKind::Singleton,
        NativePartitionKind::Named,
        NativePartitionKind::Int64Range,
    ] {
        request.unit.consistency.kind = kind;
        assert_eq!(
            validate(&h.engine.shared, &request).is_ok(),
            kind != NativePartitionKind::Int64Range
        );
    }
}

#[tokio::test]
async fn stateless_flag_admission_retains_unknown_bits_until_rejection() {
    let h = Harness::new().await;
    let mut request = h.request(1, 1, 0);
    for bits in [16, 18, i64::MIN, i64::MIN | 4, -1] {
        request.flags = NativeProxyFlags::from_bits_retain(bits);
        let decoded: ProxyRequest = from_slice(&to_vec(&request).unwrap()).unwrap();
        assert_eq!(decoded.flags.bits(), bits);
        assert!(matches!(
            validate(&h.engine.shared, &decoded),
            Err(Error::Protocol(_))
        ));
    }
}

#[derive(Default)]
struct Calls {
    factories: AtomicUsize,
    opens: AtomicUsize,
    closes: AtomicUsize,
    aborts: AtomicUsize,
    drop_entered: AtomicUsize,
    drops: AtomicUsize,
    drop_blocked: AtomicBool,
    drop_release: AtomicBool,
    partitions: Mutex<Vec<Partition>>,
    provider: Mutex<Option<crate::extensions::InstanceIntegrationProvider>>,
    release: Cancellation,
    abort_release: AtomicBool,
    abort_running: AtomicUsize,
}
struct Factory(Arc<Calls>);
struct Instance {
    calls: Arc<Calls>,
    mode: u8,
    partition: Partition,
}
impl IStatelessServiceFactory for Factory {
    fn create_instance(
        &self,
        _: String,
        _: String,
        initialization: &[u8],
        partition: uuid::Uuid,
        instance: i64,
    ) -> Result<Box<dyn IStatelessServiceInstance>> {
        assert_eq!(instance, 100);
        self.0.factories.fetch_add(1, Ordering::SeqCst);
        let mode = initialization.first().copied().unwrap_or(0);
        if mode == 9 {
            return Err(Error::Remote {
                code: -123,
                message: "factory failure".into(),
            });
        }
        let binding = self
            .0
            .provider
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .capture(partition, instance)?;
        Ok(Box::new(Instance {
            calls: self.0.clone(),
            mode,
            partition: binding.partition,
        }) as Box<dyn IStatelessServiceInstance>)
    }
}
impl IStatelessServiceInstance for Instance {
    fn open(
        &self,
        partition: Arc<dyn IStatelessServicePartition>,
        _cancel: Cancellation,
    ) -> crate::ApiFuture<'_, String> {
        Box::pin(async move {
            let _ = partition.get_partition_info()?;
            let partition = self.partition.clone();
            self.calls.opens.fetch_add(1, Ordering::SeqCst);
            self.calls
                .partitions
                .lock()
                .unwrap()
                .push(partition.clone());
            if self.mode == 8 {
                self.calls.release.cancelled().await;
            }
            if self.mode == 1 || self.mode == 5 {
                return Err(Error::Remote {
                    code: -456,
                    message: "open failure".into(),
                });
            }
            assert!(self.mode != 3, "callback panic regression");
            partition.ensure_valid()?;
            if self.mode == 13 {
                return Ok(String::new());
            }
            Ok(format!("model://{}", partition.identity.partition_id))
        })
    }
    fn close(&self, _cancel: Cancellation) -> crate::ApiFuture<'_, ()> {
        Box::pin(async move {
            self.calls.closes.fetch_add(1, Ordering::SeqCst);
            if self.mode == 7 {
                self.calls.release.cancelled().await;
            }
            if self.mode == 2 || self.mode == 6 {
                return Err(Error::Remote {
                    code: -789,
                    message: "close failure".into(),
                });
            }
            Ok(())
        })
    }
    fn abort(&self) {
        self.calls.aborts.fetch_add(1, Ordering::SeqCst);
        self.calls.abort_running.fetch_add(1, Ordering::SeqCst);
        struct Running<'a>(&'a AtomicUsize);
        impl Drop for Running<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _running = Running(&self.calls.abort_running);
        assert_ne!(self.mode, 11, "intentional Abort panic");
        if matches!(self.mode, 4..=6 | 12) {
            while !self.calls.abort_release.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
}
impl Drop for Instance {
    fn drop(&mut self) {
        self.calls.drop_entered.fetch_add(1, Ordering::SeqCst);
        while self.calls.drop_blocked.load(Ordering::Acquire)
            && !self.calls.drop_release.load(Ordering::Acquire)
        {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.calls.drops.fetch_add(1, Ordering::SeqCst);
    }
}
pub(crate) struct Harness {
    engine: Engine,
    peer: ModelPeer,
    calls: Arc<Calls>,
}

fn large_load_report() -> LoadBody {
    LoadBody {
        legacy: fubst::serde::EmptyObjectArray,
        reports: ObjectArray(vec![LoadDescription {
            partition: Guid([0; 16]),
            service: "x".repeat((4 * 1024 * 1024 - 8192) / 2),
            stateful: false,
            primary: ObjectArray(vec![]),
            secondary: ObjectArray(vec![]),
            nodes: ObjectArray(vec![]),
        }]),
        time: 0,
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.calls.release.cancel();
        self.calls.abort_release.store(true, Ordering::Release);
        self.calls.drop_release.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn canonical_invalid_fault_is_rejected_before_first_stage_and_after_permanent_without_sending(
) {
    let mut h = Harness::new().await;
    let request = h.request(1, 1, 0);
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    let partition = h.calls.partitions.lock().unwrap()[0].clone();
    let canonical: Arc<dyn IStatelessServicePartition> = Arc::new(partition.clone());
    h.engine
        .shared
        .execution
        .try_reserve()
        .unwrap()
        .run_owned(move || {
            assert!(matches!(
                canonical.report_fault(FaultType::Invalid),
                Err(Error::InvalidInput("invalid fault type"))
            ));
            Ok(())
        })
        .await
        .unwrap();
    assert!(partition.fault_delivery().is_none());
    h.no_reply().await;
    let canonical: Arc<dyn IStatelessServicePartition> = Arc::new(partition.clone());
    let permit = h.engine.shared.execution.try_reserve().unwrap();
    let reported = permit.run_owned(move || {
        let result: Result<()> = canonical.report_fault(FaultType::Permanent);
        result
    });
    let (result, message) = tokio::join!(reported, h.receive("RAReportFault"));
    result.unwrap();
    assert_eq!(
        from_slice::<FaultBody>(&message.body).unwrap().fault,
        NativeFaultType::Permanent
    );
    let before = partition.fault_delivery().unwrap();
    let canonical: Arc<dyn IStatelessServicePartition> = Arc::new(partition.clone());
    h.engine
        .shared
        .execution
        .try_reserve()
        .unwrap()
        .run_owned(move || {
            let invalid: Result<()> = canonical.report_fault(FaultType::Invalid);
            assert_eq!(
                invalid.unwrap_err().kind(),
                crate::ErrorKind::InvalidArgument
            );
            // The immutable successful initial result remains successful, and
            // Permanent still subsumes valid later Transient/Permanent calls.
            canonical.report_fault(FaultType::Transient)?;
            canonical.report_fault(FaultType::Permanent)
        })
        .await
        .unwrap();
    let after = partition.fault_delivery().unwrap();
    assert_eq!(after.fault, FaultType::Permanent);
    assert_eq!(after.attempts, before.attempts);
    assert_eq!(after.last_error, before.last_error);
    assert_eq!(after.cancelled, before.cancelled);
    assert_eq!(after.superseded_transient, before.superseded_transient);
    h.no_reply().await;
}

#[tokio::test]
async fn reporting_native_paths_identity_health_results_and_close_fences() {
    let mut h = Harness::new().await;
    let mut request = h.request(1, 1, 0);
    request.service.metrics.0.push(Metric {
        name: "Work".into(),
        weight: NativeServiceLoadMetricWeight::Low,
        primary: 0,
        secondary: 0,
    });
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    let mut partition = h.calls.partitions.lock().unwrap()[0].clone();
    // Public snapshots must not be usable to retarget a report.
    partition.identity.partition_id = uuid::Uuid::nil();
    partition.identity.instance_id = -1;
    let metrics = vec![crate::LoadMetric {
        name: "Work".into(),
        value: 731,
    }];
    let (result, message) =
        tokio::join!(partition.report_load(&metrics), h.receive("RAPReportLoad"));
    result.unwrap();
    assert_eq!(message.metadata().unwrap().actor, 12);
    let load: LoadBody = from_slice(&message.body).unwrap();
    assert_eq!(load.reports.0[0].partition, request.unit.id.id);
    assert_eq!(load.reports.0[0].secondary.0[0].value, 731);
    assert_eq!(load.reports.0[0].secondary.0[0].weighted_sum, 731.0);
    assert_eq!(load.reports.0[0].nodes.0[0].node.0, request.local.node.id.0);
    assert!(load.reports.0[0].primary.0.is_empty());
    let (result, message) = tokio::join!(
        partition.report_move_cost(crate::MoveCost::High),
        h.receive("RAPReportLoad")
    );
    result.unwrap();
    let cost: LoadBody = from_slice(&message.body).unwrap();
    assert_eq!(cost.reports.0[0].secondary.0[0].name, "_MoveCost_");
    assert_eq!(cost.reports.0[0].secondary.0[0].value, 3);
    h.send("RAPQuery", &request).await;
    let query: QueryReply = from_slice(&h.receive("RAPQueryReply").await.body).unwrap();
    assert_eq!(query.detail.loads.0.len(), 2);

    for (time_to_live, sequence, expected) in [
        (
            Some(Duration::ZERO),
            crate::HealthSequence::Explicit(45),
            "invalid health TTL",
        ),
        (
            None,
            crate::HealthSequence::Explicit(0),
            "health sequence must be positive",
        ),
        (
            None,
            crate::HealthSequence::Explicit(45),
            "invalid health state",
        ),
    ] {
        let report = crate::HealthReport {
            state: crate::HealthState::Invalid,
            time_to_live,
            sequence,
            ..health_report()
        };
        assert!(matches!(
            partition.report_health(&report).await,
            Err(Error::InvalidInput(message)) if message == expected
        ));
    }
    h.no_reply().await;

    for (state, expected, sequence, code) in [
        (crate::HealthState::Ok, NativeHealthState::Ok, 45, 0),
        (
            crate::HealthState::Warning,
            NativeHealthState::Warning,
            46,
            0,
        ),
        (crate::HealthState::Error, NativeHealthState::Error, 47, 0),
        (
            crate::HealthState::Warning,
            NativeHealthState::Warning,
            45,
            0x80071c47u32 as i32 as i64,
        ),
    ] {
        let report = crate::HealthReport {
            source: "User".into(),
            property: "Ready".into(),
            state,
            description: "detail".into(),
            time_to_live: None,
            sequence: crate::HealthSequence::Explicit(sequence),
            remove_when_expired: true,
        };
        let p = partition.clone();
        let operation = tokio::spawn(async move { p.report_health(&report).await });
        let message = h.receive("ReportHealth").await;
        assert_eq!(message.metadata().unwrap().actor, 7);
        let body: HealthBody = from_slice(&message.body).unwrap();
        let report = &body.reports.0[0];
        assert_eq!(report.ttl, i64::MAX);
        assert_eq!(report.state, expected);
        let entity = &report.entity.0.as_ref().unwrap().0;
        assert!(
            matches!(entity, HealthEntity::Instance { instance: 100, partition } if *partition == request.unit.id.id)
        );
        message
            .respond(
                fube_rap_test_support::transport::message(
                    16,
                    "OperationSuccessAction",
                    to_vec(&HealthReply {
                        results: ObjectArray(vec![HealthResult {
                            kind: NativeHealthReportKind::StatelessServiceInstance,
                            source: report.source.clone(),
                            sequence: report.sequence,
                            entity_property: format!(
                                "{}+100+Ready",
                                uuid::Uuid::from_bytes_le(request.unit.id.id.0)
                            ),
                            error: code,
                        }]),
                        streams: ObjectArray(vec![]),
                    })
                    .unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
        let result = operation.await.unwrap();
        if code == 0 {
            assert_eq!(result.unwrap().sequence, sequence);
        } else {
            assert!(matches!(result, Err(Error::Remote { code: actual, .. }) if actual == code));
        }
    }
    let (result, message) = tokio::join!(
        partition.report_fault(FaultType::Transient),
        h.receive("RAReportFault")
    );
    assert_eq!(result.unwrap().attempts, 1);
    let fault: FaultBody = from_slice(&message.body).unwrap();
    assert_eq!(fault.fault, NativeFaultType::Transient);
    assert_eq!(fault.local.instance, 1);
    assert_eq!(
        fault.activity.kind,
        NativeActivityType::ServiceReportFaultEvent
    );
    assert_eq!(
        partition
            .report_fault(FaultType::Transient)
            .await
            .unwrap()
            .attempts,
        1
    );
    let (result, message) = tokio::join!(
        partition.report_fault(FaultType::Permanent),
        h.receive("RAReportFault")
    );
    result.unwrap();
    assert_eq!(
        from_slice::<FaultBody>(&message.body).unwrap().fault,
        NativeFaultType::Permanent
    );
    h.send("ReplicaClose", &request).await;
    h.receive("ReplicaCloseReply").await;
    assert!(partition.fault_delivery().unwrap().cancelled);
    assert!(matches!(
        partition.report_load(&metrics).await,
        Err(Error::Closed)
    ));
    assert!(matches!(
        partition.report_move_cost(crate::MoveCost::Low).await,
        Err(Error::Closed)
    ));
    assert!(matches!(
        partition.report_fault(FaultType::Transient).await,
        Err(Error::Closed)
    ));
    request.local.instance += 1;
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    assert!(partition.report_load(&metrics).await.is_err());
    let current = h.calls.partitions.lock().unwrap().last().unwrap().clone();
    let (result, _) = tokio::join!(current.report_load(&metrics), h.receive("RAPReportLoad"));
    result.unwrap();
    h.engine.shared.authority.retire();
    assert!(current.report_load(&metrics).await.is_err());
    assert!(current
        .report_move_cost(crate::MoveCost::High)
        .await
        .is_err());
    assert!(current.report_health(&health_report()).await.is_err());
    assert!(current.report_fault(FaultType::Transient).await.is_err());
}

fn health_report() -> crate::HealthReport {
    crate::HealthReport {
        source: "User".into(),
        property: "Ready".into(),
        state: crate::HealthState::Ok,
        description: "detail".into(),
        time_to_live: Some(Duration::from_secs(3)),
        sequence: crate::HealthSequence::Auto,
        remove_when_expired: false,
    }
}

#[tokio::test]
async fn abort_cancels_outstanding_health_without_retiring_sibling_authority() {
    let mut h = Harness::new().await;
    let mut target_request = h.request(1, 1, 0);
    let sibling_request = h.request(2, 1, 0);
    for request in [&target_request, &sibling_request] {
        h.send("ReplicaOpen", request).await;
        h.receive("ReplicaOpenReply").await;
    }
    let (target, sibling) = {
        let partitions = h.calls.partitions.lock().unwrap();
        (partitions[0].clone(), partitions[1].clone())
    };
    let task = tokio::spawn(async move { target.report_health(&health_report()).await });
    let original = h.receive("ReportHealth").await;
    target_request.flags = NativeProxyFlags::ABORT;
    h.send("ReplicaClose", &target_request).await;
    let result = tokio::time::timeout(Duration::from_millis(100), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(Error::Closed)));
    h.receive("ReplicaCloseReply").await;
    assert!(h.engine.shared.authority.check().is_ok());
    assert_eq!(h.calls.aborts.load(Ordering::Acquire), 1);
    // A late successful HM result is unmatched, not an acknowledgment for the
    // cancelled generation and not a terminal protocol error for its sibling.
    let sent: HealthBody = from_slice(&original.body).unwrap();
    original
        .respond(
            message(
                16,
                "OperationSuccessAction",
                to_vec(&HealthReply {
                    results: ObjectArray(vec![HealthResult {
                        kind: NativeHealthReportKind::StatelessServiceInstance,
                        source: sent.reports.0[0].source.clone(),
                        sequence: sent.reports.0[0].sequence,
                        entity_property: format!(
                            "{}+100+Ready",
                            uuid::Uuid::from_bytes_le(target_request.unit.id.id.0)
                        ),
                        error: 0,
                    }]),
                    streams: ObjectArray(vec![]),
                })
                .unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
    let (result, _) = tokio::join!(
        sibling.report_move_cost(crate::MoveCost::High),
        h.receive("RAPReportLoad")
    );
    result.unwrap();
    assert!(h.engine.shared.authority.check().is_ok());
}

#[tokio::test]
async fn health_saturation_leaves_poll_admission_and_rejects_overload() {
    let mut h = Harness::new().await;
    let mut reports = Vec::new();
    for id in 1..=16 {
        let request = h.request(id, 1, 0);
        h.send("ReplicaOpen", &request).await;
        h.receive("ReplicaOpenReply").await;
        let p = h.calls.partitions.lock().unwrap().last().unwrap().clone();
        reports.push(tokio::spawn(async move {
            p.report_health(&health_report()).await
        }));
        h.receive("ReportHealth").await; // withhold HM results
    }
    let request = h.request(17, 1, 0);
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    let p = h.calls.partitions.lock().unwrap().last().unwrap().clone();
    assert!(matches!(
        p.report_health(&health_report()).await,
        Err(Error::ResourceLimit("runtime report admission"))
    ));
    let connection = h.engine.shared.connection.clone();
    let poll = tokio::spawn(async move {
        connection
            .hosting()
            .poll_lease(
                furpc::Request::new(()),
                deadline_after(Duration::from_secs(1)).unwrap(),
            )
            .await
    });
    let message = h.peer.receive().await.unwrap();
    assert_eq!(message.metadata().unwrap().actor, 15);
    message
        .respond(
            fube_rap_test_support::transport::message(
                0,
                "",
                to_vec(&LeaseReply { ttl: 300_000_000 }).unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
    poll.await.unwrap().unwrap();
    for task in reports {
        task.abort();
        let _ = task.await;
    }
}

#[tokio::test]
async fn health_validation_and_unmatched_results_never_acknowledge() {
    let mut h = Harness::new().await;
    let request = h.request(1, 1, 0);
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    let p = h.calls.partitions.lock().unwrap()[0].clone();
    for ttl in [Duration::ZERO, Duration::from_nanos(99), Duration::MAX] {
        let mut report = health_report();
        report.time_to_live = Some(ttl);
        assert!(p.report_health(&report).await.is_err());
    }
    for sequence in [-1, 0] {
        let mut report = health_report();
        report.sequence = crate::HealthSequence::Explicit(sequence);
        assert!(p.report_health(&report).await.is_err());
    }
    let mut report = health_report();
    report.source = "System.Forged".into();
    assert!(p.report_health(&report).await.is_err());
    for wrong in 0..11 {
        let p = p.clone();
        let task = tokio::spawn(async move { p.report_health(&health_report()).await });
        let message = h.receive("ReportHealth").await;
        let sent: HealthBody = from_slice(&message.body).unwrap();
        let sent = &sent.reports.0[0];
        assert_eq!(sent.ttl, 30_000_000);
        assert!(sent.sequence > 0);
        let mut result = HealthResult {
            kind: NativeHealthReportKind::StatelessServiceInstance,
            source: sent.source.clone(),
            sequence: sent.sequence,
            entity_property: format!(
                "{}+100+Ready",
                uuid::Uuid::from_bytes_le(request.unit.id.id.0)
            ),
            error: -123,
        };
        match wrong {
            0 => result.kind = NativeHealthReportKind::Partition,
            1 => result.source = "other".into(),
            2 => result.sequence -= 1,
            3 => result.entity_property = "other".into(),
            5 => result.kind = NativeHealthReportKind::Invalid,
            6 | 9 => result.kind = NativeHealthReportKind::Unrecognized(i64::MIN),
            7 => result.kind = NativeHealthReportKind::Unrecognized(i64::MAX),
            8 => result.kind = NativeHealthReportKind::Cluster,
            _ => {}
        }
        let results = match wrong {
            4 => vec![],
            10 => vec![result.clone(), result],
            _ => vec![result],
        };
        let streams = if wrong == 9 {
            vec![StreamResult {
                kind: NativeHealthReportKind::Unrecognized(i64::MAX),
                source: sent.source.clone(),
                instance: 1,
                upto: sent.sequence,
            }]
        } else {
            vec![]
        };
        message
            .respond(
                fube_rap_test_support::transport::message(
                    16,
                    "OperationSuccessAction",
                    to_vec(&HealthReply {
                        results: ObjectArray(results),
                        streams: ObjectArray(streams),
                    })
                    .unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
        let expected = if matches!(wrong, 4 | 9 | 10) {
            "unexpected health result cardinality"
        } else {
            "health result identity mismatch"
        };
        assert!(matches!(
            task.await.unwrap(),
            Err(Error::Protocol(message)) if message == expected
        ));
    }
}

async fn poll_pending_once<F: std::future::Future>(mut future: std::pin::Pin<&mut F>) {
    std::future::poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn fault_pending_duplicates_and_permanent_upgrade_share_one_worker() {
    let mut h = Harness::new().await;
    let request = h.request(1, 1, 0);
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    let p = h.calls.partitions.lock().unwrap()[0].clone();
    let first = p.report_fault(FaultType::Transient);
    let duplicate = p.report_fault(FaultType::Transient);
    let upgrade = p.report_fault(FaultType::Permanent);
    tokio::pin!(first, duplicate, upgrade);
    poll_pending_once(first.as_mut()).await;
    poll_pending_once(duplicate.as_mut()).await;
    poll_pending_once(upgrade.as_mut()).await;
    let message = h.receive("RAReportFault").await;
    assert_eq!(
        from_slice::<FaultBody>(&message.body).unwrap().fault,
        NativeFaultType::Permanent
    );
    assert!(matches!(first.await, Err(Error::InvalidInput(_))));
    assert!(matches!(duplicate.await, Err(Error::InvalidInput(_))));
    assert!(upgrade.await.unwrap().superseded_transient);
    assert_eq!(p.fault_delivery().unwrap().attempts, 1);
}

#[tokio::test]
async fn fault_initial_result_survives_retry_failure_for_unpolled_waiter() {
    let mut h = Harness::new().await;
    let request = h.request(1, 1, 0);
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    let p = h.calls.partitions.lock().unwrap()[0].clone();
    let first = p.report_fault(FaultType::Transient);
    tokio::pin!(first);
    poll_pending_once(first.as_mut()).await;
    h.receive("RAReportFault").await;
    while p.fault_delivery().unwrap().attempts < 1 {
        tokio::task::yield_now().await;
    }
    let permit = h.engine.shared.reports.acquire_many(16).await.unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    while p.fault_delivery().unwrap().attempts < 2 {
        tokio::task::yield_now().await;
    }
    assert!(p.fault_delivery().unwrap().last_error.is_some());
    assert_eq!(first.await.unwrap().attempts, 1);
    drop(permit);
}

#[tokio::test]
async fn failed_open_invalidates_reports_before_blocked_abort_finishes() {
    let mut h = Harness::new().await;
    let request = h.request(1, 1, 5);
    h.send("ReplicaOpen", &request).await;
    while h.calls.abort_running.load(Ordering::Acquire) == 0 {
        tokio::task::yield_now().await;
    }
    let p = h.calls.partitions.lock().unwrap()[0].clone();
    assert!(p.ensure_valid().is_err());
    assert!(p.report_fault(FaultType::Transient).await.is_err());
    h.calls.abort_release.store(true, Ordering::Release);
    h.receive("ReplicaOpenReply").await;
}

#[tokio::test]
async fn fault_initial_failure_retry_and_cancellation_remain_observable() {
    let mut h = Harness::new().await;
    let request = h.request(1, 1, 0);
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    let p = h.calls.partitions.lock().unwrap()[0].clone();
    let permit = h.engine.shared.reports.acquire_many(16).await.unwrap();
    assert!(matches!(
        p.report_fault(FaultType::Transient).await,
        Err(Error::ResourceLimit(_))
    ));
    assert_eq!(p.fault_delivery().unwrap().attempts, 1);
    assert!(p.fault_delivery().unwrap().last_error.is_some());
    assert!(p.report_fault(FaultType::Transient).await.is_err());
    drop(permit);
    // Escalation wakes the one retained worker; it is not blocked by the old
    // stage's report admission and carries the correct internal fault enum.
    let (result, message) = tokio::join!(
        p.report_fault(FaultType::Permanent),
        h.receive("RAReportFault")
    );
    assert!(result.unwrap().superseded_transient);
    assert_eq!(
        from_slice::<FaultBody>(&message.body).unwrap().fault,
        NativeFaultType::Permanent
    );
    h.send("ReplicaClose", &request).await;
    h.receive("ReplicaCloseReply").await;
    assert!(p.fault_delivery().unwrap().cancelled);
}

#[tokio::test]
async fn reporting_bounds_and_current_description_validation() {
    let mut h = Harness::new().await;
    let mut request = h.request(1, 1, 0);
    request.service.correlations.0.push(Correlation {
        service: "fabric:/Model/Other".into(),
        scheme: NativeServiceCorrelationScheme::Unrecognized(i64::MIN),
    });
    request.service.placement.0.push(Placement {
        domain: "fd:/existing-metadata".into(),
        kind: NativePlacementPolicyType::Unrecognized(i64::MAX),
    });
    request.service.metrics.0.push(Metric {
        name: "Work".into(),
        weight: NativeServiceLoadMetricWeight::Unrecognized(i64::MAX),
        primary: 0,
        secondary: 0,
    });
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    let partition = h.calls.partitions.lock().unwrap()[0].clone();
    for metrics in [
        vec![],
        vec![crate::LoadMetric {
            name: "No".into(),
            value: 1,
        }],
        vec![crate::LoadMetric {
            name: "Work".into(),
            value: i32::MAX as u32,
        }],
        vec![
            crate::LoadMetric {
                name: "Work".into(),
                value: 1
            };
            65
        ],
        vec![
            crate::LoadMetric {
                name: "Work".into(),
                value: 1
            };
            2
        ],
    ] {
        assert!(partition.report_load(&metrics).await.is_err());
    }
    let _permit = partition.reporting.admission_for_test();
    assert!(matches!(
        partition.report_move_cost(crate::MoveCost::High).await,
        Err(Error::ResourceLimit(_))
    ));
    drop(_permit);
    request.service.metrics.0.clear();
    request.service.move_cost = NativeMoveCost::Unrecognized(u32::MAX);
    request.service.update_version += 1;
    h.send("ProxyUpdateServiceDescription", &request).await;
    let reply: UpdateServiceReply =
        from_slice(&h.receive("ProxyUpdateServiceDescriptionReply").await.body).unwrap();
    assert_eq!(reply.error, 0);
    assert_eq!(
        to_vec(&reply.service).unwrap(),
        to_vec(&request.service).unwrap()
    );
    assert!(partition
        .report_load(&[crate::LoadMetric {
            name: "Work".into(),
            value: 1
        }])
        .await
        .is_err());
}
impl Harness {
    async fn new() -> Self {
        Self::new_with_application(None).await
    }
    async fn new_with_application(application: Option<tokio::runtime::Handle>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let env = [
            (
                "Fabric_ApplicationHostId",
                "443de6bf-b823-40d2-915d-0826843aeddb",
            ),
            ("Fabric_ApplicationHostType", "Activated_SingleCodePackage"),
            ("Fabric_ApplicationId", "Model_App0"),
            ("Fabric_ServicePackageName", "ModelService"),
            ("Fabric_CodePackageName", "Code"),
            ("Fabric_CodePackageInstanceSeqNum", "1"),
            ("Fabric_ServicePackageInstanceSeqNum", "2"),
            ("Fabric_ServicePackageVersionInstance", "1.0:1.0:3"),
            ("Fabric_ApplicationName", "fabric:/Model"),
            ("Fabric_Folder_App_Work", "/work"),
            ("Fabric_Folder_App_Log", "/log"),
            ("Fabric_Folder_App_Temp", "/temp"),
            ("Fabric_NodeIPOrFQDN", "127.0.0.1"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .chain([(
            "Fabric_RuntimeConnectionAddress".into(),
            address.to_string(),
        )])
        .collect();
        let activation = ActivationContext::parse(&env).unwrap();
        let (tx, rx) = mpsc::channel(32);
        let handler = Arc::new(move |r| {
            tx.try_send(r)
                .map_err(|_| Error::ResourceLimit("model ingress"))
        });
        let (client, peer) = tokio::join!(
            crate::ipc_client::IpcClient::connect(
                address,
                deadline_after(Duration::from_secs(2)).unwrap(),
                &activation.host_id,
                crate::ipc_server::RuntimeServer::new(
                    Arc::new(|_| Err(Error::Protocol("unexpected model host control"))),
                    handler,
                ),
                None
            ),
            async { ModelPeer::accept(listener).await.unwrap() }
        );
        let authority = Authority::new(std::time::Instant::now(), 3_000_000_000).unwrap();
        let current = crate::ActivationContextHandle::new(activation);
        let engine = if let Some(application) = application {
            let execution = crate::execution::new(authority.clone(), application);
            Engine::start_with_execution(current, authority, client.unwrap(), rx, execution)
        } else {
            Engine::start(current, authority, client.unwrap(), rx)
        };
        let calls = Arc::new(Calls::default());
        *calls.provider.lock().unwrap() = Some(engine.instance_integration_provider());
        engine
            .insert_factory("ModelType".into(), Arc::new(Factory(calls.clone())))
            .unwrap();
        Self {
            engine,
            peer,
            calls,
        }
    }
    fn request(&self, partition: u8, incarnation: i64, mode: u8) -> ProxyRequest {
        Self::request_with_context(
            &self.engine.shared.activation.runtime,
            partition,
            incarnation,
            mode,
        )
    }
    pub(crate) fn request_with_context(
        context: &RuntimeContext,
        partition: u8,
        incarnation: i64,
        mode: u8,
    ) -> ProxyRequest {
        let version = context.code.version.clone();
        ProxyRequest {
            runtime: context.id.clone(),
            unit: FailoverUnit {
                id: PartitionId {
                    id: Guid([partition; 16]),
                },
                consistency: ConsistencyUnit {
                    id: PartitionId {
                        id: Guid([partition; 16]),
                    },
                    low: 0,
                    high: 0,
                    name: String::new(),
                    kind: NativePartitionKind::Singleton,
                },
                current: Epoch {
                    configuration: 1,
                    data_loss: 1,
                },
                previous: Epoch {
                    configuration: 0,
                    data_loss: 0,
                },
                target: 1,
                minimum: 1,
            },
            local: Replica {
                node: Node {
                    id: fubst::serde::ByteArray(vec![1; 16]),
                    instance: 3,
                },
                id: 100,
                instance: incarnation,
                current_role: NativeReplicaRole::Primary,
                previous_role: NativeReplicaRole::Unknown,
                up: true,
                last_lsn: -1,
                first_lsn: -1,
                state: NativeReplicaState::Ready,
                version: version.clone(),
                service_endpoint: String::new(),
                replication_endpoint: String::new(),
            },
            remote: ObjectArray(vec![]),
            service: Service {
                name: "fabric:/Model/Service".into(),
                instance: 1,
                service_type: ServiceType {
                    package: context.code.id.package.package.clone(),
                    name: "ModelType".into(),
                },
                application: "fabric:/Model".into(),
                version,
                partitions: 1,
                target: 1,
                minimum: 1,
                stateful: false,
                persisted: false,
                initialization: fubst::serde::ByteArray(vec![mode]),
                group: false,
                correlations: fubst::serde::ObjectArray(vec![]),
                constraints: String::new(),
                scaleout: 0,
                metrics: fubst::serde::ObjectArray(vec![]),
                move_cost: NativeMoveCost::Zero,
                restart_wait: 0,
                quorum_wait: 0,
                update_version: 1,
                placement: fubst::serde::ObjectArray(vec![]),
                standby_keep: 0,
                activation_mode: NativeServicePackageActivationMode::SharedProcess,
                dns: String::new(),
                scaling: fubst::serde::EmptyObjectArray,
            },
            flags: NativeProxyFlags::NONE,
        }
    }
    async fn send(&mut self, action: &str, request: &ProxyRequest) {
        let mut request = request.clone();
        if action == "RAPQuery" {
            request.flags = NativeProxyFlags::NONE;
        }
        let message = message(12, action, to_vec(&request).unwrap()).unwrap();
        if action == "RAPQuery" {
            self.peer.request(message).unwrap();
        } else {
            self.peer.send(message).await.unwrap();
        }
    }
    async fn receive(&mut self, action: &str) -> Message {
        let msg = tokio::time::timeout(Duration::from_secs(2), self.peer.receive())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.metadata().unwrap().action, action);
        assert_eq!(
            msg.metadata().unwrap().actor,
            if action == "ReportHealth" { 7 } else { 12 }
        );
        let identity = match action {
            "ReplicaOpenReply" | "StatefulServiceReopenReply" | "ReplicaCloseReply" => {
                let reply: ProxyReply = from_slice(&msg.body).unwrap();
                Some((reply.unit.id.id.0, reply.local.instance))
            }
            "ProxyUpdateServiceDescriptionReply" => {
                let reply: UpdateServiceReply = from_slice(&msg.body).unwrap();
                Some((reply.unit.id.id.0, reply.local.instance))
            }
            _ => None,
        };
        if let Some((id, instance)) = identity {
            let unit = self.engine.shared.units.lock().unwrap().get(&id).cloned();
            if let Some(unit) = unit {
                let same_instance = unit.state.lock().unwrap().request.local.instance == instance;
                if same_instance {
                    // Replies precede release of the native dispatch gate.
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while unit.operation.available_permits() == 0 {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("stateless dispatch gate released");
                }
            } else if matches!(
                action,
                "ReplicaOpenReply" | "StatefulServiceReopenReply" | "ReplicaCloseReply"
            ) {
                let stateful = self.engine.shared.owners.lock().unwrap().get(&id) == Some(&true);
                if stateful {
                    self.engine.shared.stateful.wait_idle(id).await;
                }
            }
        }
        msg
    }
    async fn no_reply(&mut self) {
        let received = tokio::time::timeout(Duration::from_millis(30), self.peer.activity()).await;
        assert!(received.is_err(), "unexpected model response: {received:?}");
    }
}

#[tokio::test]
#[should_panic(expected = "unexpected model response")]
async fn no_reply_rejects_a_partial_frame() {
    let mut h = Harness::new().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint =
        furpc::Endpoint::from_shared(format!("tcp://{}", listener.local_addr().unwrap()))
            .unwrap()
            .connection_options(furpc::ConnectionOptions::raw_only());
    let (client, accepted) = tokio::join!(endpoint.connect(), ModelPeer::accept(listener));
    h.peer = accepted.unwrap();
    let complete = message(12, "complete", vec![7]).unwrap();
    let header_bytes: usize = complete
        .headers()
        .raw_records()
        .map(|record| 4 + record.value().len())
        .sum();
    h.peer
        .reads
        .hold_after(12 + header_bytes + complete.body().len() + 3);
    let client = client.unwrap();
    let sender = client
        .peer(tokio::time::Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    sender
        .send(
            complete,
            tokio::time::Instant::now() + Duration::from_secs(2),
        )
        .await
        .unwrap();
    sender
        .send(
            message(12, "partial", vec![42; 256]).unwrap(),
            tokio::time::Instant::now() + Duration::from_secs(2),
        )
        .await
        .unwrap();
    h.peer.reads.blocked().await;
    assert_eq!(
        h.peer.receive().await.unwrap().metadata().unwrap().action,
        "complete"
    );
    h.no_reply().await;
}

#[tokio::test]
async fn dispatch_events_and_late_native_commands_preserve_shutdown_ipc() {
    let mut h = Harness::new().await;
    let mut events = h.engine.subscribe_events();
    let request = h.request(1, 1, 0);
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    h.send("RAPQuery", &request).await;
    let id = h
        .receive("RAPQueryReply")
        .await
        .metadata()
        .unwrap()
        .relates_to;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap(),
        crate::RuntimeEvent::QueryReplyReady {
            request_id: furpc::MessageId {
                guid: id.guid,
                index: id.index
            }
        }
    );
    assert!(!h.engine.shared.execution.has_running_callbacks());
    h.engine.begin_quiesce();
    h.engine.shared.authority.retire();
    h.engine.quiesce().await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap(),
        crate::RuntimeEvent::DispatchStopped
    );
    h.send("RAPQuery", &request).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while h.engine.retired_incoming.as_ref().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!h.engine.shared.connection.is_closed());
}

#[tokio::test]
async fn slow_event_subscribers_do_not_backpressure_native_queries() {
    let mut h = Harness::new().await;
    let mut slow = h.engine.subscribe_events();
    let mut current = h.engine.subscribe_events();
    let request = h.request(1, 1, 0);
    for _ in 0..=crate::diagnostics::EVENT_CAPACITY {
        h.send("RAPQuery", &request).await;
        let id = h
            .receive("RAPQueryReply")
            .await
            .metadata()
            .unwrap()
            .relates_to;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), current.recv())
                .await
                .unwrap()
                .unwrap(),
            crate::RuntimeEvent::QueryReplyReady {
                request_id: furpc::MessageId {
                    guid: id.guid,
                    index: id.index
                }
            }
        );
    }
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), slow.recv())
            .await
            .unwrap(),
        Err(tokio::sync::broadcast::error::RecvError::Lagged(1))
    ));
}

#[tokio::test]
async fn empty_endpoint_open_duplicate_and_close_observe_callbacks_and_disposal() {
    let mut h = Harness::new().await;
    let request = h.request(1, 1, 13);
    h.send("ReplicaOpen", &request).await;
    let first: ProxyReply = from_slice(&h.receive("ReplicaOpenReply").await.body).unwrap();
    assert_eq!(first.error.error, 0, "empty endpoint is successful Open");
    assert_eq!(first.unit.id.id, request.unit.id.id);
    assert_eq!(first.local.id, request.local.id);
    assert_eq!(first.local.instance, request.local.instance);
    assert!(first.local.service_endpoint.is_empty());
    assert_eq!(h.calls.factories.load(Ordering::SeqCst), 1);
    assert_eq!(h.calls.opens.load(Ordering::SeqCst), 1);
    assert_eq!(h.calls.aborts.load(Ordering::SeqCst), 0);
    assert_eq!(h.calls.drops.load(Ordering::SeqCst), 0);
    let partition = h.calls.partitions.lock().unwrap()[0].clone();
    partition.ensure_valid().unwrap();

    h.send("ReplicaOpen", &request).await;
    let duplicate: ProxyReply = from_slice(&h.receive("ReplicaOpenReply").await.body).unwrap();
    assert_eq!(duplicate.error.error, 0);
    assert_eq!(duplicate.unit.id.id, first.unit.id.id);
    assert_eq!(duplicate.local.id, first.local.id);
    assert_eq!(duplicate.local.instance, first.local.instance);
    assert_eq!(
        duplicate.local.service_endpoint,
        first.local.service_endpoint
    );
    assert_eq!(h.calls.factories.load(Ordering::SeqCst), 1);
    assert_eq!(h.calls.opens.load(Ordering::SeqCst), 1);
    assert_eq!(h.calls.closes.load(Ordering::SeqCst), 0);
    assert_eq!(h.calls.aborts.load(Ordering::SeqCst), 0);
    assert_eq!(h.calls.drops.load(Ordering::SeqCst), 0);

    h.calls.drop_blocked.store(true, Ordering::Release);
    h.send("ReplicaClose", &request).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while h.calls.drop_entered.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(h.calls.closes.load(Ordering::SeqCst), 1);
    assert_eq!(h.calls.aborts.load(Ordering::SeqCst), 0);
    assert_eq!(h.calls.drops.load(Ordering::SeqCst), 0);
    assert!(partition.ensure_valid().is_err());
    // Probe the wire before any receive helper can wait for dispatch release.
    h.no_reply().await;
    h.calls.drop_release.store(true, Ordering::Release);
    let message = tokio::time::timeout(Duration::from_secs(2), h.peer.receive())
        .await
        .unwrap()
        .unwrap();
    let properties = message.metadata().unwrap();
    assert_eq!(properties.actor, 12);
    assert_eq!(properties.action, "ReplicaCloseReply");
    let close: ProxyReply = from_slice(&message.body).unwrap();
    assert_eq!(close.error.error, 0);
    assert_eq!(close.unit.id.id, request.unit.id.id);
    assert_eq!(close.local.id, request.local.id);
    assert_eq!(close.local.instance, request.local.instance);
    assert_eq!(h.calls.drops.load(Ordering::SeqCst), 1);
    // Synchronize only after independently observing disposal-before-wire-ACK.
    let operation = h.engine.shared.units.lock().unwrap()[&request.unit.id.id.0]
        .operation
        .clone();
    drop(operation.acquire_owned().await.unwrap());
    h.send("ReplicaClose", &request).await;
    let duplicate_close: ProxyReply =
        from_slice(&h.receive("ReplicaCloseReply").await.body).unwrap();
    assert_eq!(duplicate_close.error.error, 0);
    assert_eq!(h.calls.closes.load(Ordering::SeqCst), 1);
    assert_eq!(h.calls.aborts.load(Ordering::SeqCst), 0);
    assert_eq!(h.calls.drop_entered.load(Ordering::SeqCst), 1);
    assert_eq!(h.calls.drops.load(Ordering::SeqCst), 1);
    h.engine.quiesce().await.unwrap();
    assert_eq!(h.calls.aborts.load(Ordering::SeqCst), 0);
    assert_eq!(h.calls.drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn true_open_and_factory_errors_remain_failed_and_dispose_created_instance() {
    for (mode, error, opens, instances) in [(1, -456, 1, 1), (9, -123, 0, 0)] {
        let mut h = Harness::new().await;
        let request = h.request(1, 1, mode);
        h.send("ReplicaOpen", &request).await;
        let reply: ProxyReply = from_slice(&h.receive("ReplicaOpenReply").await.body).unwrap();
        assert_eq!(reply.error.error, error);
        assert!(reply.local.service_endpoint.is_empty());
        assert_eq!(h.calls.factories.load(Ordering::SeqCst), 1);
        assert_eq!(h.calls.opens.load(Ordering::SeqCst), opens);
        assert_eq!(h.calls.closes.load(Ordering::SeqCst), 0);
        assert_eq!(h.calls.aborts.load(Ordering::SeqCst), instances);
        assert_eq!(h.calls.drops.load(Ordering::SeqCst), instances);
        for partition in h.calls.partitions.lock().unwrap().iter() {
            assert!(partition.ensure_valid().is_err());
        }
        h.engine.quiesce().await.unwrap();
        assert_eq!(h.calls.aborts.load(Ordering::SeqCst), instances);
        assert_eq!(h.calls.drops.load(Ordering::SeqCst), instances);
    }
}

#[tokio::test]
async fn open_readiness_query_duplicate_close_and_partition_invalidation() {
    let mut h = Harness::new().await;
    let mut request = h.request(1, 1, 0);
    h.send("RAPQuery", &request).await;
    let missing: QueryReply = from_slice(&h.receive("RAPQueryReply").await.body).unwrap();
    assert_ne!(missing.error, 0);
    assert_eq!(
        (
            missing.detail.kind,
            missing.detail.read_status,
            missing.detail.write_status
        ),
        (
            NativeServiceKind::Invalid,
            NativeServicePartitionAccessStatus::Invalid,
            NativeServicePartitionAccessStatus::Invalid
        )
    );
    h.send("ReplicaOpen", &request).await;
    let reply: ProxyReply = from_slice(&h.receive("ReplicaOpenReply").await.body).unwrap();
    assert_eq!(reply.error.error, 0);
    assert!(!reply.local.service_endpoint.is_empty());
    let partition = h.calls.partitions.lock().unwrap()[0].clone();
    assert!(partition.report_load(&[]).await.is_err());
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    assert_eq!(h.calls.opens.load(Ordering::SeqCst), 1);
    let old_epoch = request.clone();
    request.unit.current.configuration += 1;
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    h.send("ReplicaClose", &old_epoch).await;
    h.no_reply().await;
    let mut native_query = request.clone();
    native_query.service.name.clear();
    native_query.service.application.clear();
    native_query.service.service_type.name.clear();
    native_query.service.service_type.package.name.clear();
    native_query
        .service
        .service_type
        .package
        .application
        .type_name
        .clear();
    native_query.service.service_type.package.application.number = 0;
    native_query.service.restart_wait = i64::MIN;
    native_query.service.quorum_wait = i64::MIN;
    native_query.service.standby_keep = i64::MIN;
    native_query.unit.consistency.kind = NativePartitionKind::Invalid;
    h.send("RAPQuery", &native_query).await;
    let response = h.receive("RAPQueryReply").await;
    assert_ne!(
        response.metadata().unwrap().relates_to,
        MessageId::default()
    );
    let query: QueryReply = from_slice(&response.body).unwrap();
    assert_eq!(query.error, 0);
    assert_eq!(
        (
            query.detail.kind,
            query.detail.read_status,
            query.detail.write_status
        ),
        (
            NativeServiceKind::Stateless,
            NativeServicePartitionAccessStatus::Invalid,
            NativeServicePartitionAccessStatus::Invalid
        )
    );
    assert_eq!(query.detail.instance_id, 100);
    assert_eq!(query.detail.operation, NativeServiceOperation::None);
    native_query.unit.consistency.kind = NativePartitionKind::Unrecognized(i64::MIN);
    native_query.local.instance += 1;
    h.send("RAPQuery", &native_query).await;
    let newer_query: QueryReply = from_slice(&h.receive("RAPQueryReply").await.body).unwrap();
    assert_eq!(
        newer_query.error, 0,
        "native query permits newer request incarnation without mutating authority"
    );
    native_query.local.instance = 0;
    h.send("RAPQuery", &native_query).await;
    let stale_query: QueryReply = from_slice(&h.receive("RAPQueryReply").await.body).unwrap();
    assert_ne!(stale_query.error, 0);
    assert_eq!(
        (
            stale_query.detail.kind,
            stale_query.detail.read_status,
            stale_query.detail.write_status
        ),
        (
            NativeServiceKind::Invalid,
            NativeServicePartitionAccessStatus::Invalid,
            NativeServicePartitionAccessStatus::Invalid
        )
    );
    h.send("ReplicaClose", &request).await;
    h.receive("ReplicaCloseReply").await;
    assert_eq!(h.calls.closes.load(Ordering::SeqCst), 1);
    assert!(partition.ensure_valid().is_err());
    h.send("ReplicaClose", &request).await;
    h.receive("ReplicaCloseReply").await;
    assert_eq!(h.calls.closes.load(Ordering::SeqCst), 1);
    h.send("ReplicaOpen", &request).await;
    let closed: ProxyReply = from_slice(&h.receive("ReplicaOpenReply").await.body).unwrap();
    assert_eq!(closed.error.error, OBJECT_CLOSED);
    h.engine.quiesce().await.unwrap();
}

#[tokio::test]
async fn independent_units_progress_and_abort_fences_late_open() {
    let mut h = Harness::new().await;
    let blocked = h.request(1, 1, 8);
    h.send("ReplicaOpen", &blocked).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while h.calls.opens.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    h.send("RAPQuery", &blocked).await;
    let opening: QueryReply = from_slice(&h.receive("RAPQueryReply").await.body).unwrap();
    assert_eq!(opening.detail.operation, NativeServiceOperation::Open);
    assert!(opening.local.service_endpoint.is_empty());
    let other = h.request(2, 1, 0);
    h.send("ReplicaOpen", &other).await;
    let reply: ProxyReply = from_slice(&h.receive("ReplicaOpenReply").await.body).unwrap();
    assert_eq!(reply.unit.id.id, Guid([2; 16]));
    let mut abort = blocked.clone();
    abort.flags = NativeProxyFlags::ABORT;
    h.send("ReplicaClose", &abort).await;
    let failed: ProxyReply = from_slice(&h.receive("ReplicaOpenReply").await.body).unwrap();
    assert_eq!(failed.error.error, OBJECT_CLOSED);
    assert!(failed.local.service_endpoint.is_empty());
    assert_eq!(h.calls.aborts.load(Ordering::SeqCst), 1);
    // Native retry after incompatible Abort/Open overlap.
    h.send("ReplicaClose", &abort).await;
    h.receive("ReplicaCloseReply").await;
    h.engine.quiesce().await.unwrap();
}

#[tokio::test]
async fn stale_incarnations_updates_and_callback_errors_are_not_success() {
    let mut h = Harness::new().await;
    for (part, mode, expected) in [(1, 1, -456), (2, 9, -123)] {
        let request = h.request(part, 2, mode);
        h.send("ReplicaOpen", &request).await;
        let reply: ProxyReply = from_slice(&h.receive("ReplicaOpenReply").await.body).unwrap();
        assert_eq!(reply.error.error, expected);
        assert!(reply.local.service_endpoint.is_empty());
    }
    assert_eq!(h.calls.aborts.load(Ordering::SeqCst), 1);
    let mut request = h.request(3, 2, 2);
    h.send("ReplicaOpen", &request).await;
    h.receive("ReplicaOpenReply").await;
    let mut stale = request.clone();
    stale.local.instance = 1;
    h.send("ReplicaClose", &stale).await;
    h.no_reply().await;
    request.service.update_version = 2;
    request.service.constraints = "accepted-v2".into();
    h.send("ProxyUpdateServiceDescription", &request).await;
    let update: UpdateServiceReply =
        from_slice(&h.receive("ProxyUpdateServiceDescriptionReply").await.body).unwrap();
    assert_eq!(update.service.update_version, 2);
    let mut duplicate = request.clone();
    duplicate.service.constraints = "must-not-apply".into();
    h.send("ProxyUpdateServiceDescription", &duplicate).await;
    let same: UpdateServiceReply =
        from_slice(&h.receive("ProxyUpdateServiceDescriptionReply").await.body).unwrap();
    assert_eq!(same.service.constraints, "accepted-v2");
    request.service.update_version = 3;
    request.service.constraints = "accepted-v3".into();
    h.send("ProxyUpdateServiceDescription", &request).await;
    let newer: UpdateServiceReply =
        from_slice(&h.receive("ProxyUpdateServiceDescriptionReply").await.body).unwrap();
    assert_eq!(newer.service.constraints, "accepted-v3");
    let mut old = request.clone();
    old.service.update_version = 1;
    h.send("ProxyUpdateServiceDescription", &old).await;
    h.no_reply().await;
    h.send("ReplicaClose", &request).await;
    let close: ProxyReply = from_slice(&h.receive("ReplicaCloseReply").await.body).unwrap();
    assert_eq!(close.error.error, 0);
    assert_eq!(h.calls.closes.load(Ordering::SeqCst), 1);
    assert_eq!(
        h.calls.aborts.load(Ordering::SeqCst),
        2,
        "failed close must abort before success ACK"
    );
    h.engine.quiesce().await.unwrap();
}

#[tokio::test]
async fn callback_panic_and_live_unit_overflow_retire_host() {
    let mut h = Harness::new().await;
    let panic = h.request(1, 1, 3);
    h.send("ReplicaOpen", &panic).await;
    tokio::time::timeout(Duration::from_secs(2), h.engine.shared.connection.closed())
        .await
        .unwrap();
    assert!(h.engine.shared.authority.check().is_err());
    let mut h = Harness::new().await;
    for partition in 1..=32 {
        let r = h.request(partition, 1, 0);
        h.send("ReplicaOpen", &r).await;
        h.receive("ReplicaOpenReply").await;
    }
    let overflow = h.request(33, 1, 0);
    h.send("ReplicaOpen", &overflow).await;
    tokio::time::timeout(Duration::from_secs(2), h.engine.shared.connection.closed())
        .await
        .unwrap();
    assert!(h.engine.shared.authority.check().is_err());
}

#[tokio::test]
async fn tombstones_and_factory_registration_have_exact_limits() {
    let h = Harness::new().await;
    for n in 1..=31 {
        h.engine
            .insert_factory(format!("Type{n}"), Arc::new(Factory(h.calls.clone())))
            .unwrap()
    }

    assert!(h
        .engine
        .insert_factory("overflow".into(), Arc::new(Factory(h.calls.clone())))
        .is_err());
    assert!(h
        .engine
        .insert_factory("ModelType".into(), Arc::new(Factory(h.calls.clone())))
        .is_err());
    for n in 0..4096u32 {
        let mut r = h.request(1, 1, 0);
        r.unit.id.id.0[..4].copy_from_slice(&n.to_le_bytes());
        let u = unit(&h.engine.shared, &r, true).unwrap().unwrap();
        u.state.lock().unwrap().phase = Phase::Closed;
    }
    let r = h.request(2, 1, 0);
    assert!(matches!(
        unit(&h.engine.shared, &r, true),
        Err(Error::ResourceLimit("service tombstones"))
    ));
}

#[tokio::test]
async fn callback_admission_at_32_and_overflow_is_terminal() {
    let mut h = Harness::new().await;
    for n in 1..=32 {
        let blocked = h.request(n, 1, 8);
        h.send("ReplicaOpen", &blocked).await;
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while h.calls.opens.load(Ordering::SeqCst) != 32 {
            tokio::task::yield_now().await
        }
    })
    .await
    .unwrap();
    assert!(!h.engine.shared.connection.is_closed());
    let overflow = h.request(33, 1, 8);
    h.send("ReplicaOpen", &overflow).await;
    tokio::time::timeout(Duration::from_secs(2), h.engine.shared.connection.closed())
        .await
        .unwrap();
    assert!(h.engine.shared.authority.check().is_err());
}

#[tokio::test]
async fn query_tracks_actual_abort_cleanup_and_graceful_close_operations() {
    for mode in [4, 5, 6, 7] {
        let mut h = Harness::new().await;
        let mut request = h.request(1, 1, mode);
        h.send("ReplicaOpen", &request).await;
        if mode != 5 {
            h.receive("ReplicaOpenReply").await;
            if mode == 4 {
                request.flags = NativeProxyFlags::ABORT
            }

            h.send("ReplicaClose", &request).await;
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let u = unit(&h.engine.shared, &request, false).unwrap();
                if let Some(u) = u {
                    let expected = if mode == 7 {
                        NativeServiceOperation::Close
                    } else {
                        NativeServiceOperation::Abort
                    };
                    if u.state.lock().unwrap().operation_kind == expected
                        && if mode == 7 {
                            h.calls.closes.load(Ordering::SeqCst) > 0
                        } else {
                            h.calls.aborts.load(Ordering::SeqCst) > 0
                        }
                    {
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "mode {mode}: query phase not entered; opens={}, closes={}, aborts={}",
                h.calls.opens.load(Ordering::SeqCst),
                h.calls.closes.load(Ordering::SeqCst),
                h.calls.aborts.load(Ordering::SeqCst)
            )
        });
        h.send("RAPQuery", &request).await;
        let query: QueryReply = from_slice(&h.receive("RAPQueryReply").await.body).unwrap();
        assert_eq!(
            query.detail.operation,
            if mode == 7 {
                NativeServiceOperation::Close
            } else {
                NativeServiceOperation::Abort
            }
        );
        assert!(query.detail.operation_start > 0);
        h.calls.abort_release.store(true, Ordering::Release);
        h.calls.release.cancel();
        h.receive(if mode == 5 {
            "ReplicaOpenReply"
        } else {
            "ReplicaCloseReply"
        })
        .await;
        h.engine.quiesce().await.unwrap();
    }
}

#[tokio::test]
async fn abort_panic_or_cleanup_timeout_never_acknowledges_disposal() {
    for mode in [11, 12] {
        let mut h = Harness::new().await;
        let mut request = h.request(1, 1, mode);
        h.send("ReplicaOpen", &request).await;
        h.receive("ReplicaOpenReply").await;
        request.flags = NativeProxyFlags::ABORT;
        h.send("ReplicaClose", &request).await;
        let retired =
            tokio::time::timeout(Duration::from_secs(1), h.engine.shared.connection.closed()).await;
        // Release and observe the controlled blocking worker even if the
        // assertions below fail; it must not outlive the test.
        h.calls.abort_release.store(true, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(1), async {
            while h.calls.abort_running.load(Ordering::SeqCst) != 0 {
                tokio::task::yield_now().await
            }
        })
        .await
        .unwrap();
        let cause = retired.expect("failing Abort must retire the connection");
        assert!(if mode == 12 {
            matches!(cause, Error::Timeout)
        } else {
            matches!(cause, Error::Protocol("service abort panicked"))
        });
        assert!(h.engine.shared.authority.check().is_err());
        let response = tokio::time::timeout(Duration::from_secs(1), h.peer.receive())
            .await
            .unwrap();
        assert!(
            response.is_err(),
            "failed Abort must not send successful ReplicaCloseReply"
        );
    }
}

#[tokio::test]
async fn partition_kind_wire_decode_preserves_owned_model_identity() {
    for (kind, expected) in [
        (
            NativePartitionKind::Named,
            PartitionKind::Named("owned-named-partition".into()),
        ),
        (
            NativePartitionKind::Int64Range,
            PartitionKind::Int64Range {
                low: i64::MIN,
                high: i64::MAX,
            },
        ),
    ] {
        let mut h = Harness::new().await;
        let mut request = h.request(9, 1, 0);
        request.unit.consistency.kind = kind;
        request.unit.consistency.low = i64::MIN;
        request.unit.consistency.high = i64::MAX;
        request.unit.consistency.name = "owned-named-partition".into();
        h.send("ReplicaOpen", &request).await;
        h.receive("ReplicaOpenReply").await;
        assert_eq!(h.calls.partitions.lock().unwrap()[0].kind, expected);
        h.send("ReplicaClose", &request).await;
        h.receive("ReplicaCloseReply").await;
        h.engine.quiesce().await.unwrap();
    }
}

#[tokio::test]
async fn retired_authority_cannot_republish_cached_duplicate_endpoint() {
    for mode in [0, 13] {
        let mut h = Harness::new().await;
        let request = h.request(1, 1, mode);
        h.send("ReplicaOpen", &request).await;
        let first: ProxyReply = from_slice(&h.receive("ReplicaOpenReply").await.body).unwrap();
        assert_eq!(first.error.error, 0);
        assert_eq!(first.local.service_endpoint.is_empty(), mode == 13);
        // Receipt of the frame can precede the original dispatch releasing its
        // operation permit. Exercise the cached endpoint path, not busy rejection.
        let operation = h
            .engine
            .shared
            .units
            .lock()
            .unwrap()
            .get(&request.unit.id.id.0)
            .unwrap()
            .operation
            .clone();
        drop(operation.acquire_owned().await.unwrap());
        // Model an operation already admitted but not yet polled by its task.
        h.engine.shared.authority.check().unwrap();
        h.engine.shared.authority.retire();
        let result = dispatch(h.engine.shared.clone(), RapAction::ReplicaOpen, request).await;
        assert!(matches!(result, Err(Error::Closed)), "{result:?}");
        h.no_reply().await;
        assert_eq!(h.calls.factories.load(Ordering::SeqCst), 1);
        assert_eq!(h.calls.opens.load(Ordering::SeqCst), 1);
        assert_eq!(h.calls.closes.load(Ordering::SeqCst), 0);
        h.engine.quiesce().await.unwrap();
        assert_eq!(h.calls.aborts.load(Ordering::SeqCst), 1);
        assert_eq!(h.calls.drops.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn locally_revoked_admitted_stateless_success_preserves_siblings_and_close_retry() {
    for update in [false, true] {
        let mut h = Harness::new().await;
        let mut request = h.request(1, 1, 0);
        h.send("ReplicaOpen", &request).await;
        h.receive("ReplicaOpenReply").await;
        let sibling = h.request(2, 1, 0);
        h.send("ReplicaOpen", &sibling).await;
        h.receive("ReplicaOpenReply").await;
        let unit = h.engine.shared.units.lock().unwrap()[&request.unit.id.id.0].clone();
        drop(unit.operation.clone().acquire_owned().await.unwrap());
        let valid = unit.state.lock().unwrap().valid.clone();
        let connection = h.engine.shared.connection.clone();
        h.peer.reads.hold_after(12);
        let mut rap = connection.rap();
        let mut blocker = Box::pin(rap.report_load(
            large_load_report(),
            deadline_after(Duration::from_secs(5)).unwrap(),
            Arc::new(|| true),
        ));
        poll_pending_once(blocker.as_mut()).await;
        h.peer.reads.blocked().await;
        if update {
            request.service.update_version += 1;
        }
        h.send(
            if update {
                "ProxyUpdateServiceDescription"
            } else {
                "ReplicaOpen"
            },
            &request,
        )
        .await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while unit.operation.available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut close = request.clone();
        close.flags = NativeProxyFlags::ABORT;
        h.send("ReplicaClose", &close).await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while valid.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        h.peer.reads.resume();
        blocker.await.unwrap();
        h.receive("RAPReportLoad").await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while unit.operation.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // A send admitted before revocation may already be committed. Domain
        // retirement still prevents publication and later serving work.
        h.receive(if update {
            "ProxyUpdateServiceDescriptionReply"
        } else {
            "ReplicaOpenReply"
        })
        .await;
        h.engine.shared.authority.check().unwrap();
        assert!(!connection.is_closed());
        h.send("RAPQuery", &sibling).await;
        h.receive("RAPQueryReply").await;
        h.send("ReplicaClose", &close).await;
        h.receive("ReplicaCloseReply").await;
        h.engine.shared.authority.check().unwrap();
        assert!(!connection.is_closed());
        h.engine.quiesce().await.unwrap();
    }
}

#[tokio::test]
async fn local_rpc_encoding_failure_does_not_retire_the_runtime_session() {
    let mut h = Harness::new().await;
    let error = h
        .engine
        .shared
        .connection
        .hosting()
        .unary::<_, ()>(
            furpc::Request::new(1u8),
            crate::ipc_client::HostingMethod::RegisterRuntime,
            deadline_after(Duration::from_secs(2)).unwrap(),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Protocol(_) | Error::InvalidInput(_)));
    assert!(!h.engine.shared.connection.is_closed());
    h.no_reply().await;
    h.send("RAPQuery", &h.request(1, 1, 0)).await;
    h.receive("RAPQueryReply").await;
    h.engine.quiesce().await.unwrap();
}

#[tokio::test]
async fn typed_load_report_completes_without_a_correlated_response() {
    let mut h = Harness::new().await;
    let connection = h.engine.shared.connection.clone();
    tokio::time::timeout(
        Duration::from_secs(2),
        connection.rap().report_load(
            LoadBody {
                legacy: fubst::serde::EmptyObjectArray,
                reports: ObjectArray(vec![]),
                time: 123,
            },
            deadline_after(Duration::from_secs(2)).unwrap(),
            Arc::new(|| true),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let message = h.receive("RAPReportLoad").await;
    let properties = message.metadata().unwrap();
    assert!(!message.headers.effective().expects_reply);
    assert_eq!(properties.relates_to, MessageId::default());
    let body: LoadBody = from_slice(&message.body).unwrap();
    assert_eq!(body.time, 123);
    assert!(body.reports.0.is_empty());
    h.engine.quiesce().await.unwrap();
}

#[tokio::test]
async fn prepared_fault_report_preserves_original_payload_across_retry_writes() {
    let mut h = Harness::new().await;
    let request = h.request(1, 1, 0);
    let mut body = FaultBody {
        unit: request.unit,
        local: request.local,
        fault: NativeFaultType::Transient,
        activity: Activity {
            id: ActivityId {
                guid: Guid([7; 16]),
                index: 17,
            },
            kind: NativeActivityType::ServiceReportFaultEvent,
        },
    };
    let report = crate::ipc_client::FaultReport::prepare(body.clone()).unwrap();
    body.fault = NativeFaultType::Permanent;
    body.activity.id.guid = Guid([8; 16]);
    let connection = h.engine.shared.connection.clone();
    connection
        .rap()
        .report_fault(
            report.clone(),
            deadline_after(Duration::from_secs(2)).unwrap(),
            Arc::new(|| true),
        )
        .await
        .unwrap();
    let original = h.receive("RAReportFault").await;
    connection
        .rap()
        .report_fault(
            report,
            deadline_after(Duration::from_secs(2)).unwrap(),
            Arc::new(|| true),
        )
        .await
        .unwrap();
    let retried = h.receive("RAReportFault").await;
    assert_eq!(original.body, retried.body);
    assert_ne!(
        original.metadata().unwrap().id,
        retried.metadata().unwrap().id
    );
    let received: FaultBody = from_slice(&retried.body).unwrap();
    assert_eq!(received.fault, NativeFaultType::Transient);
    assert_ne!(received.fault, body.fault);
    assert_eq!(received.activity.id.guid.0, [7; 16]);
    assert_ne!(received.activity.id.guid.0, body.activity.id.guid.0);
    assert_eq!(received.activity.id.index, 17);
    h.engine.quiesce().await.unwrap();
}

pub(super) enum DispatchPoint {
    BeforeReservation,
    BeforeDispatch,
    CompletionSelected,
}

impl DispatchPoint {
    fn index(&self) -> usize {
        match self {
            Self::BeforeReservation => 0,
            Self::BeforeDispatch => 1,
            Self::CompletionSelected => 2,
        }
    }
}

#[derive(Default)]
pub(super) struct DispatchHooks {
    pauses: Mutex<[Option<Arc<DispatchPause>>; 3]>,
}

impl DispatchHooks {
    fn pause_once(&self, point: DispatchPoint) -> Arc<DispatchPause> {
        let mut pauses = self.pauses.lock().unwrap();
        let slot = &mut pauses[point.index()];
        assert!(slot.is_none(), "dispatch point already armed");
        let pause = Arc::new(DispatchPause::default());
        *slot = Some(pause.clone());
        pause
    }

    pub(super) async fn reach(&self, point: DispatchPoint) {
        let pause = self.pauses.lock().unwrap()[point.index()].take();
        if let Some(pause) = pause {
            pause.reached.notify_one();
            pause.resume.notified().await;
        }
    }
}

/// One-shot interleaving control, not a diagnostic subscription or production field.
#[derive(Default)]
struct DispatchPause {
    reached: Notify,
    resume: Notify,
}

async fn dispatch_pause_reached(pause: &DispatchPause) {
    tokio::time::timeout(Duration::from_secs(2), pause.reached.notified())
        .await
        .unwrap();
}

async fn prove_unregister_ipc_after_drain(h: &mut Harness) {
    let connection = h.engine.shared.connection.clone();
    let body = to_vec(&ErrorReply { error: 0 }).unwrap();
    let id = h.engine.shared.activation.runtime.id.clone();
    let receive = async {
        let request = h.peer.receive().await.unwrap();
        let properties = request.metadata().unwrap();
        assert_eq!(properties.actor, 9);
        assert_eq!(properties.action, "UnregisterFabricRuntimeRequest");
        request.respond(message(0, "", body).unwrap()).unwrap();
    };
    let mut hosting = connection.hosting();
    let send = hosting.unregister_fabric_runtime(
        furpc::Request::new(IdRequest { id }),
        deadline_after(Duration::from_secs(2)).unwrap(),
    );
    let (reply, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(send, receive)
    })
    .await
    .unwrap();
    let reply = reply.unwrap().into_body();
    assert_eq!(reply.error, 0);
}

#[tokio::test]
async fn typed_one_way_decoding_follows_owned_dispatch_admission() {
    let mut h = Harness::new().await;
    let pause = h
        .engine
        .shared
        .test_hooks
        .pause_once(DispatchPoint::BeforeDispatch);
    h.peer
        .send(message(12, "ReplicaOpen", vec![3, 1, 4]).unwrap())
        .await
        .unwrap();
    dispatch_pause_reached(&pause).await;
    assert!(!h.engine.shared.connection.is_closed());
    assert_eq!(h.calls.factories.load(Ordering::SeqCst), 0);
    pause.resume.notify_one();
    let error = tokio::time::timeout(Duration::from_secs(2), h.engine.shared.connection.closed())
        .await
        .unwrap();
    assert!(matches!(error, Error::Protocol(_) | Error::InvalidInput(_)));
    assert_eq!(h.calls.factories.load(Ordering::SeqCst), 0);
    h.engine.quiesce().await.unwrap();
}

#[tokio::test]
async fn shutdown_retirement_before_reservation_retains_unregister_ipc() {
    // Local selected-branch race, not native execution. The request passed
    // authority admission but no application callback has been invoked.
    let mut h = Harness::new().await;
    let pause = h
        .engine
        .shared
        .test_hooks
        .pause_once(DispatchPoint::BeforeReservation);
    h.send("ReplicaOpen", &h.request(1, 1, 0)).await;
    dispatch_pause_reached(&pause).await;
    h.engine.begin_quiesce();
    h.engine.shared.authority.retire();
    pause.resume.notify_one();
    h.engine.quiesce().await.unwrap();
    assert!(h.engine.shared.authority.check().is_err());
    assert_eq!(h.calls.opens.load(Ordering::SeqCst), 0);
    assert_eq!(h.engine.shared.active.load(Ordering::SeqCst), 0);
    assert_eq!(h.engine.shared.callbacks.available_permits(), MAX_CALLBACKS);
    assert!(h.engine.retired_incoming.is_some());
    assert!(
        !h.engine.shared.connection.is_closed(),
        "retirement closed unregister IPC"
    );
    prove_unregister_ipc_after_drain(&mut h).await;
}

#[tokio::test]
async fn shutdown_retirement_of_selected_closed_result_retains_unregister_ipc() {
    let mut h = Harness::new().await;
    let dispatch = h
        .engine
        .shared
        .test_hooks
        .pause_once(DispatchPoint::BeforeDispatch);
    let completion = h
        .engine
        .shared
        .test_hooks
        .pause_once(DispatchPoint::CompletionSelected);
    h.send("ReplicaOpen", &h.request(1, 1, 0)).await;
    dispatch_pause_reached(&dispatch).await;
    // The real owned root sees retirement before resuming its library dispatch.
    // Its Closed result is selected before the stop receiver observes a change.
    h.engine.shared.authority.retire();
    dispatch.resume.notify_one();
    dispatch_pause_reached(&completion).await;
    h.engine.begin_quiesce();
    completion.resume.notify_one();
    h.engine.quiesce().await.unwrap();
    assert_eq!(h.calls.opens.load(Ordering::SeqCst), 0);
    assert_eq!(h.engine.shared.active.load(Ordering::SeqCst), 0);
    assert_eq!(h.engine.shared.callbacks.available_permits(), MAX_CALLBACKS);
    assert!(h.engine.retired_incoming.is_some());
    assert!(
        !h.engine.shared.connection.is_closed(),
        "selected Closed poisoned unregister IPC"
    );
    prove_unregister_ipc_after_drain(&mut h).await;
}

#[tokio::test]
async fn retirement_without_requested_shutdown_still_faults_dispatch_ipc() {
    let mut h = Harness::new().await;
    let pause = h
        .engine
        .shared
        .test_hooks
        .pause_once(DispatchPoint::BeforeReservation);
    h.send("ReplicaOpen", &h.request(1, 1, 0)).await;
    dispatch_pause_reached(&pause).await;
    h.engine.shared.authority.retire();
    pause.resume.notify_one();
    let error = tokio::time::timeout(Duration::from_secs(2), h.engine.shared.connection.closed())
        .await
        .unwrap();
    assert!(matches!(error, Error::Closed));
    assert_eq!(h.calls.opens.load(Ordering::SeqCst), 0);
    assert_eq!(h.engine.shared.active.load(Ordering::SeqCst), 0);
    h.engine.quiesce().await.unwrap();
}

#[tokio::test]
async fn requested_shutdown_does_not_mask_selected_non_closed_dispatch_fault() {
    let mut h = Harness::new().await;
    let completion = h
        .engine
        .shared
        .test_hooks
        .pause_once(DispatchPoint::CompletionSelected);
    let mut request = h.request(1, 1, 0);
    request.runtime = "foreign-runtime".into();
    h.send("ReplicaOpen", &request).await;
    dispatch_pause_reached(&completion).await;
    h.engine.begin_quiesce();
    h.engine.shared.authority.retire();
    completion.resume.notify_one();
    let error = tokio::time::timeout(Duration::from_secs(2), h.engine.shared.connection.closed())
        .await
        .unwrap();
    assert!(matches!(error, Error::Protocol(_)), "{error:?}");
    assert_eq!(h.calls.opens.load(Ordering::SeqCst), 0);
    h.engine.quiesce().await.unwrap();
}
