use super::*;
use crate::control::wire::{ManagerReport, OperationResult};
use fube_ra::{
    entity::{Disposition, HostingResult, UpgradeProgress},
    protocol::*,
};

#[tokio::test]
async fn client_queries_use_internal_arguments_typed_results_and_correlated_fault_errors() {
    use crate::control::client::{admit, fault_reply, ClientOperation};
    use fube_ra::protocol::query::*;
    use fubst::serde::{FixedTag, Guid, ObjectArray};
    let (ra, store) = executor().await;
    closed(&ra, 2, false).await;
    let query = |name, kind| {
        request_message(&QueryRequest {
            name,
            kind,
            arguments: Arguments {
                values: ObjectArray(vec![
                    Argument(
                        ArgumentKey {
                            name: "ApplicationName".into(),
                        },
                        "fabric:/".into(),
                    ),
                    Argument(
                        ArgumentKey {
                            name: "PartitionId".into(),
                        },
                        uuid::Uuid::from_bytes_le([2; 16]).to_string(),
                    ),
                ]),
            },
        })
        .unwrap()
    };
    let ClientOperation::Reply(list) = admit(&ra, &query(LIST, 0)).unwrap() else {
        panic!("list")
    };
    assert_eq!(list.headers().effective().actor.get(), RS_ACTOR);
    let bytes = |m: &furpc::Message| m.body().segments().flatten().copied().collect::<Vec<_>>();
    let reply: Reply<FixedTag<Payload<ReplicaResult>, 12>> =
        fubst::serde::from_slice(&bytes(&list)).unwrap();
    assert_eq!(reply.kind, 2);
    let rows = reply.payload.0.unwrap().0.items.0;
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].instance, rows[0].status), (2, 5));
    for (request, code) in [
        (query(DETAIL, 0), 0x80071bfeu32),
        (query(LIST, 1), 0x80071bfd),
    ] {
        let ClientOperation::Reply(error) = admit(&ra, &request).unwrap() else {
            panic!("query error")
        };
        let reply: Reply<Empty> = fubst::serde::from_slice(&bytes(&error)).unwrap();
        assert_eq!(reply.error, code as i32 as i64);
    }
    let request = ClientReportFaultRequest {
        node_name: "node".into(),
        fault: NativeFaultType::Permanent,
        replica: 2,
        partition: Guid([2; 16]),
        force: false,
        activity: ActivityDescription {
            id: ActivityId {
                guid: Guid([8; 16]),
                index: 5,
            },
            kind: NativeActivityType::ClientReportFaultEvent,
        },
    };
    let message = client_report_fault_request_message(&request).unwrap();
    let ClientOperation::Fault(ticket) = admit(&ra, &message).unwrap() else {
        panic!("client fault")
    };
    let error = fault_reply(&ticket, WAIT).await.unwrap();
    assert_eq!(
        decode_client_report_fault_reply(&error).unwrap().error,
        0x80071c3bu32 as i32 as i64
    );
    ra.close(WAIT).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn client_detail_joins_the_typed_rap_item_to_the_deployed_instance() {
    use crate::control::client::{admit, detail_reply, ClientOperation};
    use fube_ra::{entity as ra, protocol::query::*};
    use fubst::serde::{FixedTag, Guid, ObjectArray, Pointer};
    let (ra, store) = executor().await;
    let mut body = AddInstance::default();
    body.unit.id.guid = Guid([5; 16]);
    body.unit.consistency.id = body.unit.id.clone();
    body.unit.current.configuration = 5;
    body.replica.node = node(1, 10);
    body.replica.id = 9;
    body.replica.instance = 77;
    body.replica.version = body.service.version.clone();
    body.replica.state = NativeReplicaState::InBuild;
    body.service.name = "fabric:/demo/test".into();
    body.service.service_type.name = "Test".into();
    let apply = |command| async {
        assert_eq!(
            ra.submit(command).unwrap().wait(WAIT).await.unwrap(),
            Disposition::Applied
        );
        ra.take_effects()
    };
    let open = apply(Command::Add {
        body: Box::new(body.clone()),
        source: node(9, 90),
        generation: generation(),
    })
    .await;
    let ra::Effect::Open { token, lookup, .. } = open[0].effect else {
        panic!("expected open")
    };
    apply(Command::Registered(Box::new(ra::RegistrationCompletion {
        token,
        lookup,
        unit: body.unit.id.clone(),
        registration: ra::RuntimeRegistration {
            service_type: body.service.service_type.clone(),
            host: "host".into(),
            runtime: "runtime".into(),
            acquisition: lookup,
            code_package: "Code".into(),
        },
        version: body.service.version.clone(),
        usage_acquired: true,
        ..Default::default()
    })))
    .await;
    body.replica.service_endpoint = "tcp://ready".into();
    apply(Command::CompleteOpen(Box::new(ra::OpenCompletion {
        unit: body.unit.clone(),
        replica: body.replica.clone(),
        error: 0,
        flags: NativeProxyFlags::NONE,
        detail: Default::default(),
    })))
    .await;
    let request = request_message(&QueryRequest {
        name: DETAIL,
        kind: 0,
        arguments: Arguments {
            values: ObjectArray(vec![
                Argument(
                    ArgumentKey {
                        name: "PartitionId".into(),
                    },
                    uuid::Uuid::from_bytes_le([5; 16]).to_string(),
                ),
                Argument(
                    ArgumentKey {
                        name: "ReplicaId".into(),
                    },
                    "9".into(),
                ),
            ]),
        },
    })
    .unwrap();
    let ClientOperation::Detail(query) = admit(&ra, &request).unwrap() else {
        panic!("RAP query")
    };
    assert_eq!(query.registration().runtime, "runtime");
    type Detail = DetailResult<Empty, Empty>;
    let reply = detail_reply(
        &ra,
        *query,
        Detail {
            kind: 1,
            service: body.service.name,
            partition: body.unit.id.guid,
            replica: 0,
            instance: 9,
            service_operation: 2,
            started: 33,
            replicator_operation: 0,
            load: ObjectArray(vec![]),
            read_status: 0,
            write_status: 0,
            replicator: Pointer(None),
            status: Pointer(None),
            deployed: Pointer(None),
        },
    )
    .unwrap();
    let bytes: Vec<_> = reply.body().segments().flatten().copied().collect();
    let result: Reply<FixedTag<Payload<Detail>, 32>> = fubst::serde::from_slice(&bytes).unwrap();
    assert_eq!(result.kind, 1);
    let detail = result.payload.0.unwrap().0.item.0.unwrap();
    assert_eq!(detail.started, 33);
    let deployed = detail.deployed.0.unwrap();
    assert_eq!(
        (deployed.instance, deployed.code_package.as_str()),
        (9, "Code")
    );
    assert_eq!(deployed.address, "tcp://ready");
    ra.close(WAIT).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn node_upgrade_and_cancel_requests_have_distinct_semantic_replies() {
    let (ra, store) = executor().await;
    let mut local = targets(node(1, 10), node(9, 90), Role::Node);
    let mut remote = targets(node(9, 90), node(1, 10), Role::Fm);
    let (client, server) = establish(&mut local, &mut remote).await;
    let current = FabricVersionInstance::native_default();
    for (fabric, cancel) in [(false, false), (false, true), (true, false), (true, true)] {
        let instance = if cancel { 12 } else { 11 };
        let application = UpgradeDescription {
            specification: ApplicationUpgradeSpecification {
                application: ApplicationId {
                    type_name: "TestType".into(),
                    number: 7,
                },
                instance,
                ..Default::default()
            },
        };
        let spec = FabricUpgradeSpecification {
            version: current.version.clone(),
            instance,
            upgrade_type: NativeUpgradeType::Rolling,
            monitored: true,
            manual: false,
        };
        let request = match (fabric, cancel) {
            (false, false) => node_upgrade_request_message(&application, &generation()),
            (false, true) => {
                cancel_application_upgrade_request_message(&application, &generation())
            }
            (true, false) => node_fabric_upgrade_request_message(&spec, &generation()),
            (true, true) => cancel_fabric_upgrade_request_message(&spec, &generation()),
        }
        .unwrap();
        assert_eq!(request.headers().effective().high_priority, fabric);
        server.send(request).await.unwrap();
        let incoming = client.receive(deadline()).await.unwrap().unwrap();
        let OperationResult::Upgrade(mut result) = incoming
            .process_ra_operation(&client, &ra, &current)
            .unwrap()
        else {
            panic!("upgrade")
        };
        if fabric && !cancel {
            for completion in [
                HostingResult::Downloaded,
                HostingResult::Validated {
                    restart_replicas: false,
                },
                HostingResult::FabricApplied(spec.target()),
            ] {
                assert!(client.upgrade_reply(&result).await.is_err());
                let UpgradeProgress::Hosting(work) = result else {
                    panic!("Hosting step")
                };
                result = ra.complete_hosting_upgrade(&work, completion).unwrap();
            }
        }
        client.upgrade_reply(&result).await.unwrap();
        let response = server.receive(deadline()).await.unwrap().unwrap();
        assert_eq!(response.message.headers().effective().high_priority, fabric);
        let decoded = response.manager_report(&server).unwrap();
        if fabric {
            let body = if cancel {
                decode_cancel_fabric_upgrade_reply(&response.message)
            } else {
                decode_node_fabric_upgrade_reply(&response.message)
            }
            .unwrap();
            assert_eq!(body.version, spec.target());
            assert_eq!(decoded, ManagerReport::Fabric { cancel, body });
        } else {
            let body = if cancel {
                decode_cancel_application_upgrade_reply(&response.message)
            } else {
                decode_node_upgrade_reply(&response.message)
            }
            .unwrap();
            assert_eq!(body.application, application.specification.application);
            assert_eq!(body.instance, instance);
            assert_eq!(body.replicas, ReplicaUp::default());
            assert_eq!(decoded, ManagerReport::Application { cancel, body });
        }
    }
    client.close().await.unwrap();
    server.close().await.unwrap();
    ra.close(WAIT).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn service_busy_is_a_noop_and_only_current_partition_reply_clears_retry() {
    let (ra, store) = executor().await;
    let mut local = targets(node(1, 10), node(9, 90), Role::Node);
    let mut remote = targets(node(9, 90), node(1, 10), Role::Fm);
    let (client, server) = establish(&mut local, &mut remote).await;
    let current = FabricVersionInstance::native_default();
    ra.hosting_partition_status([4; 16], 10, false).unwrap();
    let first = ra.capture_partition_notification().unwrap().unwrap();
    client.partition_notification(&first).await.unwrap();
    let incoming = server.receive(deadline()).await.unwrap().unwrap();
    assert_eq!(
        decode_partition_notification(&incoming.message).unwrap(),
        first
    );
    assert_eq!(
        incoming.manager_report(&server).unwrap(),
        ManagerReport::Partitions(first.clone())
    );
    server
        .send(service_busy_message(&generation()).unwrap())
        .await
        .unwrap();
    let busy = client.receive(deadline()).await.unwrap().unwrap();
    assert_eq!(decode_service_busy(&busy.message).unwrap(), generation());
    assert!(matches!(
        busy.process_ra_operation(&client, &ra, &current).unwrap(),
        OperationResult::ServiceBusy
    ));
    assert!(ra.take_effects().is_empty());
    let retry = ra.capture_partition_notification().unwrap().unwrap();
    client.partition_notification(&retry).await.unwrap();
    let incoming = server.receive(deadline()).await.unwrap().unwrap();
    assert_eq!(
        incoming.manager_report(&server).unwrap(),
        ManagerReport::Partitions(retry.clone())
    );
    for (sequence, expected) in [
        (first.sequence, Disposition::IgnoredStale),
        (retry.sequence, Disposition::Applied),
    ] {
        let body = ServiceTypeUpdateReply { sequence };
        server
            .send(partition_notification_reply_message(&body, &generation()).unwrap())
            .await
            .unwrap();
        let ack = client.receive(deadline()).await.unwrap().unwrap();
        let OperationResult::Partition(result) =
            ack.process_ra_operation(&client, &ra, &current).unwrap()
        else {
            panic!("partition ACK")
        };
        assert_eq!(result, expected);
    }
    assert!(ra.capture_partition_notification().unwrap().is_none());
    client.close().await.unwrap();
    server.close().await.unwrap();
    ra.close(WAIT).await.unwrap();
    store.close().await.unwrap();
}
