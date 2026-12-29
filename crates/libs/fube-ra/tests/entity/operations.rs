use super::*;
use fubst::serde::Guid;

#[tokio::test]
async fn partition_updates_follow_type_updates_and_retry_the_complete_disabled_set() {
    let (store, executor, _) = setup(WAIT).await;
    run(
        &executor,
        Command::HostingServiceTypeStatus {
            service_type: body(1).service.service_type,
            sequence: 1,
            enabled: false,
        },
    )
    .await;
    effects(&executor);
    executor
        .hosting_partition_status([2; 16], 3, false)
        .unwrap();
    assert!(executor.capture_partition_notification().unwrap().is_none());
    run(&executor, Command::CaptureServiceTypeStatus).await;
    let Effect::ServiceTypeStatus { body, enabled } = effects(&executor).remove(0) else {
        panic!("missing type")
    };
    run(
        &executor,
        Command::ServiceTypeStatusReply {
            body: ServiceTypeUpdateReply {
                sequence: body.sequence,
            },
            enabled,
            source: admission().fm_source,
            generation: generation_header(7),
        },
    )
    .await;
    let first = executor.capture_partition_notification().unwrap().unwrap();
    assert_eq!(first.disabled.0[0].guid.0, [2; 16]);
    let acknowledge = |sequence| {
        executor.partition_notification_reply(
            &admission().fm_source,
            &generation_header(7),
            ServiceTypeUpdateReply { sequence },
        )
    };
    let retry = executor.capture_partition_notification().unwrap().unwrap();
    assert_eq!(first.disabled, retry.disabled);
    assert_eq!(acknowledge(first.sequence), Ok(Disposition::IgnoredStale));
    assert_eq!(acknowledge(retry.sequence), Ok(Disposition::Applied));
    assert!(executor.capture_partition_notification().unwrap().is_none());
    assert_eq!(
        executor.hosting_partition_status([2; 16], 3, true),
        Ok(Disposition::IgnoredStale)
    );
    executor
        .hosting_partition_status([1; 16], 4, false)
        .unwrap();
    assert_eq!(
        executor
            .capture_partition_notification()
            .unwrap()
            .unwrap()
            .disabled
            .0
            .len(),
        2
    );
    executor.hosting_partition_status([1; 16], 5, true).unwrap();
    executor.hosting_partition_status([2; 16], 6, true).unwrap();
    let empty = executor.capture_partition_notification().unwrap().unwrap();
    assert!(empty.disabled.0.is_empty());
    assert_eq!(acknowledge(empty.sequence), Ok(Disposition::Applied));
    finish(&store, &executor).await;
}

fn client_fault() -> ClientReportFaultRequest {
    ClientReportFaultRequest {
        node_name: "node".into(),
        fault: NativeFaultType::Permanent,
        replica: 40,
        partition: Guid([1; 16]),
        force: false,
        activity: ActivityDescription {
            id: ActivityId {
                guid: Guid([4; 16]),
                index: 1,
            },
            kind: fube_core::protocol::NativeActivityType::ClientReportFaultEvent,
        },
    }
}

#[tokio::test]
async fn client_fault_and_detail_join_the_original_runtime_and_commit() {
    let (store, executor, hooks) = setup(WAIT).await;
    let mut request = body(1);
    request.service.application = "fabric:/app".into();
    request.service.service_type.package.name = "manifest".into();
    make_ready(&executor, &request).await;
    let list = executor
        .deployed_replicas("fabric:/app", Some("manifest"), None)
        .unwrap();
    assert_eq!(list[0].status, ReplicaStatus::Ready);
    assert!(executor
        .deployed_replicas("fabric:/other", None, None)
        .unwrap()
        .is_empty());
    assert!(executor.replica_detail([1; 16], 41, None).is_err());
    let detail = executor.replica_detail([1; 16], 40, None).unwrap();
    assert_eq!(
        detail.complete(&executor, 123).unwrap(),
        (list[0].clone(), 123)
    );
    let old = executor.replica_detail([1; 16], 40, None).unwrap();
    assert_eq!(executor.take_health_reports()[0].state, HealthState::Ok);
    for (fault, expected) in [
        (
            ClientReportFaultRequest {
                force: true,
                fault: NativeFaultType::Transient,
                ..client_fault()
            },
            0x80071c41u32,
        ),
        (
            ClientReportFaultRequest {
                fault: NativeFaultType::Transient,
                ..client_fault()
            },
            0x80071c3a,
        ),
        (
            ClientReportFaultRequest {
                replica: 44,
                ..client_fault()
            },
            0x80071be8,
        ),
    ] {
        assert_eq!(
            executor
                .client_report_fault(fault)
                .unwrap()
                .resolve(WAIT)
                .await
                .unwrap()
                .error,
            expected as i32 as i64
        );
    }
    let (entered, release) = hooks.pause(false);
    let ticket = executor.client_report_fault(client_fault()).unwrap();
    entered.await.unwrap();
    assert_eq!(ticket.resolve(Duration::ZERO).await, Err(Failure::Unknown));
    assert!(effects(&executor).is_empty());
    release.send(()).unwrap();
    assert_eq!(ticket.resolve(WAIT).await.unwrap().error, 0);
    assert_eq!(state(&executor).close_mode, Some(CloseMode::Abort));
    assert!(old.complete(&executor, 123).is_err());
    close_done(&executor, 0).await;
    let health = executor.take_health_reports();
    assert_eq!(health[0].state, HealthState::Delete);
    assert_eq!(health[0].instance, None);
    assert_eq!(
        executor
            .deployed_replicas("fabric:/app", None, None)
            .unwrap()[0]
            .status,
        ReplicaStatus::Dropped
    );
    finish(&store, &executor).await;
}

#[tokio::test]
async fn resource_monitor_reports_only_exclusive_processes_with_corrected_cpu_and_node_loads() {
    let (store, executor, _) = setup(WAIT).await;
    make_ready(&executor, &body(1)).await;
    let mut exclusive = body(2);
    exclusive.service.activation_mode = NativeServicePackageActivationMode::ExclusiveProcess;
    make_ready(&executor, &exclusive).await;
    executor
        .config()
        .set_node(NodeProperty::ResourceTracingIntervalTicks, 0);
    let sample = |id| ResourceUsage {
        unit: [id; 16],
        cpu_cores: 0.0100001,
        memory_mb: 20,
        raw_cpu_cores: 0.02,
        raw_memory_mb: 21,
    };
    let report = executor
        .report_resources(&[sample(1), sample(2)])
        .unwrap()
        .unwrap();
    assert_eq!(report.wait(WAIT).await, Ok(Disposition::Applied));
    let Effect::ReportLoad(load) = effects(&executor).remove(0) else {
        panic!("missing report")
    };
    assert_eq!(load.reports.0.len(), 1);
    let value = &load.reports.0[0];
    assert_eq!(value.partition.0, [2; 16]);
    assert_eq!(value.secondary.0[0].value, 20);
    assert_eq!(value.secondary.0[1].value, 10001);
    assert_eq!(value.nodes.0[0].loads, value.secondary);
    assert_eq!(executor.take_resource_traces()[0].usage, sample(2));
    finish(&store, &executor).await;
}

#[tokio::test]
async fn role_health_counts_user_api_failures_only_and_clears_on_recovery() {
    let (store, executor, _) = setup(WAIT).await;
    let config = built_fm_idle(&executor).await;
    run(&executor, reconfigure(config)).await;
    let mut completion = configured(&effects(&executor));
    executor.take_health_reports();
    completion.error = -99;
    run(
        &executor,
        Command::CompleteConfiguration(Box::new(completion.clone())),
    )
    .await;
    assert!(executor.take_health_reports().is_empty());
    let role = |body| Command::CompleteRole {
        body: Box::new(body),
        cancel: false,
        interface: NativeInterfaceName::Replicator,
    };
    run(&executor, role(completion.clone())).await;
    assert!(executor.take_health_reports().is_empty());
    run(&executor, role(completion.clone())).await;
    let error = executor.take_health_reports();
    assert_eq!(error[0].property, HealthProperty::ChangeRole);
    assert_eq!(error[0].state, HealthState::Error);
    assert_eq!(error[0].error, -99);
    completion.error = 0;
    run(&executor, role(completion)).await;
    let clear = executor.take_health_reports();
    assert_eq!(clear[0].property, HealthProperty::ChangeRole);
    assert_eq!(clear[0].state, HealthState::Ok);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn stuck_reconfiguration_warns_once_then_clears_on_phase_change() {
    let (store, executor, _) = setup(WAIT).await;
    let config = built_fm_idle(&executor).await;
    executor.take_health_reports();
    run(&executor, reconfigure(config)).await;
    let catchup = configured(&effects(&executor));
    assert!(executor.take_health_reports().is_empty());
    executor
        .config()
        .set_node(NodeProperty::ReconfigurationHealthThresholdTicks, 0);
    let health = executor.take_health_reports();
    assert_eq!(health[0].property, HealthProperty::Reconfiguration);
    assert_eq!(health[0].state, HealthState::Warning);
    assert!(executor.take_health_reports().is_empty());
    executor
        .config()
        .set_node(NodeProperty::ReconfigurationHealthThresholdTicks, i64::MAX);
    run(&executor, Command::CompleteConfiguration(Box::new(catchup))).await;
    let cleared = executor.take_health_reports();
    assert_eq!(cleared[0].state, HealthState::Ok);
    assert_eq!(cleared[0].ttl, Some(Duration::from_secs(300)));
    finish(&store, &executor).await;
}
