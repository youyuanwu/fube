use super::*;

#[tokio::test]
async fn planned_fm_restart_keeps_stateless_nodes_hosts_and_operation_history() {
    let fixture = Fixture::new("planned-fm-stateless");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster
        .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
        .await
        .unwrap();
    let result = peer_idle_catch(async {
        cluster
            .execute(command("create-before-restart", "create", Some(1)))
            .await?;
        cluster
            .wait_operation("create-before-restart", Duration::from_secs(20))
            .await?;
        let before = cluster.status();
        let endpoint = before["nodes"][0]["endpoint"].as_str().unwrap().to_string();
        let identity = data_contact(&endpoint, b"identity\n");
        let restarted = cluster.restart_fm("restart-fm").await?;
        assert_eq!(restarted["state"], "complete");
        assert_eq!(restarted["nodes_restarted"], false);
        let after = cluster.status();
        assert_ne!(before["fm"]["pid"], after["fm"]["pid"]);
        for (old, new) in before["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .zip(after["nodes"].as_array().unwrap())
        {
            for field in [
                "node_pid",
                "app_pid",
                "node_instance",
                "replica",
                "incarnation",
                "endpoint",
            ] {
                assert_eq!(old[field], new[field], "{field}: {after}");
            }
        }
        assert_eq!(data_contact(&endpoint, b"identity\n"), identity);
        assert_eq!(
            cluster
                .execute(command("create-before-restart", "create", Some(1)))
                .await?["state"],
            "complete"
        );
        assert_eq!(cluster.restart_fm("restart-fm").await?, restarted);
        cluster
            .execute(command("delete-after-restart", "delete", Some(1)))
            .await?;
        cluster
            .wait_operation("delete-after-restart", Duration::from_secs(20))
            .await?;
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn planned_fm_restart_preserves_replicated_state_and_survives_observer_cancellation() {
    let fixture = Fixture::new("planned-fm-replicated");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster
        .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
        .await
        .unwrap();
    let result = peer_idle_catch(async {
        cluster
            .execute(command("create", "create", Some(1)))
            .await?;
        cluster
            .wait_operation("create", Duration::from_secs(30))
            .await?;
        let before = cluster.status();
        let endpoint = before["nodes"][0]["endpoint"].as_str().unwrap().to_string();
        until(&mut cluster, |_| {
            data_contact(&endpoint, b"read\n").starts_with("OK ")
        })
        .await;
        assert!(data_contact(&endpoint, b"write\n").contains("committed=1"));
        cluster.begin_generation_round().await?;
        until(&mut cluster, |cluster| {
            cluster.status()["generation_handshake"]["complete"] == true
        })
        .await;
        let generation = cluster.status()["generation_handshake"]["generation"].clone();
        assert!(tokio::time::timeout(
            Duration::from_millis(1),
            cluster.restart_fm("restart-cancelled")
        )
        .await
        .is_err());
        assert!(cluster
            .execute(command("blocked", "deactivate", Some(1)))
            .await
            .is_err());
        until_with_budget(&mut cluster, Duration::from_secs(50), |cluster| {
            cluster.status()["node_controls"]
                .as_array()
                .unwrap()
                .iter()
                .any(|outcome| {
                    outcome["op"] == "restart-cancelled" && outcome["state"] == "complete"
                })
        })
        .await;
        let after = cluster.status();
        assert_ne!(before["fm"]["pid"], after["fm"]["pid"]);
        assert_eq!(after["configuration"]["ready"], true, "{after}");
        assert_eq!(after["generation_handshake"]["generation"], generation);
        for (old, new) in before["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .zip(after["nodes"].as_array().unwrap())
        {
            for field in [
                "node_pid",
                "app_pid",
                "node_instance",
                "replica",
                "incarnation",
                "endpoint",
            ] {
                assert_eq!(old[field], new[field], "{field}: {after}");
            }
        }
        assert!(data_contact(&endpoint, b"read\n").contains("committed=1"));
        assert!(data_contact(&endpoint, b"write 2\n").contains("committed=2"));
        cluster.restart_fm("restart-again").await?;
        assert!(data_contact(&endpoint, b"read\n").contains("committed=2"));
        cluster.transfer_primary_to(2).await?;
        until(&mut cluster, |cluster| {
            cluster.status()["configuration"]["ready"] == true
        })
        .await;
        let endpoint = cluster.status()["nodes"][1]["endpoint"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(data_contact(&endpoint, b"read\n").contains("committed=2"));
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn planned_fm_restart_reconciles_empty_and_singleton_nodes_and_preserves_node_policy() {
    for singleton in [false, true] {
        let fixture = Fixture::new("planned-fm-empty-singleton");
        let mut config = fixture.config();
        if singleton {
            config.profile = ServiceProfile::StatefulSingleton;
            config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
        }
        let mut cluster = Cluster::new(config).unwrap();
        cluster
            .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
            .await
            .unwrap();
        let result = peer_idle_catch(async {
            cluster.restart_fm("empty-restart").await?;
            assert!(cluster.status()["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .all(|node| node["observed"] == "absent"));
            cluster
                .execute(command("deactivate", "deactivate", Some(1)))
                .await?;
            cluster
                .wait_operation("deactivate", Duration::from_secs(20))
                .await?;
            let sequence = cluster.status()["nodes"][0]["activation_sequence"].clone();
            cluster.restart_fm("policy-restart").await?;
            assert_eq!(cluster.status()["nodes"][0]["activated"], false);
            assert_eq!(
                cluster.status()["nodes"][0]["activation_sequence"],
                sequence
            );
            cluster
                .execute(command("activate", "activate", Some(1)))
                .await?;
            cluster
                .wait_operation("activate", Duration::from_secs(20))
                .await?;
            cluster
                .execute(command("create", "create", Some(1)))
                .await?;
            cluster
                .wait_operation("create", Duration::from_secs(20))
                .await?;
            cluster.restart_fm("running-restart").await?;
            assert_eq!(cluster.status()["nodes"][0]["observed"], "running");
            Ok::<(), String>(())
        })
        .await;
        let cleanup = cluster.shutdown().await;
        assert_eq!(cleanup["clean"], true, "{cleanup}");
        result.unwrap().unwrap();
    }
}

#[tokio::test]
async fn planned_fm_restart_rejects_foreign_reconnect_receipts_without_losing_cleanup_owners() {
    let fixture = Fixture::new("planned-fm-foreign-receipt");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster
        .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
        .await
        .unwrap();
    let result = peer_idle_catch(async {
        assert!(
            tokio::time::timeout(Duration::from_millis(1), cluster.restart_fm("bad-receipt"))
                .await
                .is_err()
        );
        until(&mut cluster, |cluster| {
            cluster.status()["fm_restart"]["phase"] == "waiting_for_nodes"
        })
        .await;
        let directory = cluster.manager.children[0].launch.directory.clone();
        let path = directory.join("fm-reconnect.json");
        let end = Instant::now() + Duration::from_secs(5);
        while !path.try_exists().map_err(err)? {
            assert!(Instant::now() < end);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let mut receipt: FmReconnectReceipt = read_json(&path)?;
        receipt.session = uuid::Uuid::new_v4().to_string();
        write_json(&path, &receipt)?;
        cluster.drive().await;
        assert_eq!(cluster.status()["fm_restart"]["phase"], "failed");
        assert!(cluster
            .restart_fm("bad-receipt")
            .await
            .unwrap_err()
            .contains("receipt"));
        assert!(cluster
            .execute(command("blocked", "create", Some(1)))
            .await
            .is_err());
        assert!(cluster.status()["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|node| node["endpoint"].is_null()));
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn planned_fm_restart_accepts_fully_confirmed_service_updates() {
    for singleton in [false, true] {
        let fixture = Fixture::new("planned-fm-service-update");
        let mut config = fixture.config();
        if singleton {
            config.profile = ServiceProfile::StatefulSingleton;
            config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
        }
        let mut cluster = Cluster::new(config).unwrap();
        cluster
            .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
            .await
            .unwrap();
        let result = peer_idle_catch(async {
            for node in 1..=2 {
                let op = format!("create-{node}");
                cluster.execute(command(&op, "create", Some(node))).await?;
                cluster.wait_operation(&op, Duration::from_secs(20)).await?;
            }
            let before = cluster.status();
            for index in 0..2 {
                let child = &cluster.manager.children[index];
                let mut service = add_body(
                    &child.launch,
                    child.metadata.as_ref().unwrap().profile.as_ref().unwrap(),
                )
                .service;
                service.update_version += 1;
                cluster.update_service(index, service.clone()).await?;
                until(&mut cluster, |cluster| {
                    let status = cluster.status();
                    status["nodes"][index]["service_update_pending"] == false
                        && status["nodes"][index]["service_update_version"]
                            == service.update_version
                })
                .await;
            }
            cluster.restart_fm("updated-restart").await?;
            let after = cluster.status();
            for index in 0..2 {
                assert_eq!(after["nodes"][index]["observed"], "running");
                assert_eq!(after["nodes"][index]["service_update_version"], 1);
                assert_eq!(
                    after["nodes"][index]["node_pid"],
                    before["nodes"][index]["node_pid"]
                );
                assert_eq!(
                    after["nodes"][index]["app_pid"],
                    before["nodes"][index]["app_pid"]
                );
            }
            Ok::<(), String>(())
        })
        .await;
        let cleanup = cluster.shutdown().await;
        assert_eq!(cleanup["clean"], true, "{cleanup}");
        result.unwrap().unwrap();
    }
}

#[tokio::test]
async fn planned_fm_restart_confirms_legacy_membership_versions_from_each_live_node() {
    for profile in [
        ServiceProfile::StatefulPeerIdle,
        ServiceProfile::StatefulThree,
    ] {
        let fixture = Fixture::new("planned-fm-legacy-membership");
        let mut config = fixture.config();
        config.profile = profile;
        config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
        let mut cluster = Cluster::new(config).unwrap();
        cluster
            .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
            .await
            .unwrap();
        let result = peer_idle_catch(async {
            cluster
                .execute(command("create", "create", Some(1)))
                .await?;
            cluster
                .wait_operation("create", Duration::from_secs(20))
                .await?;
            for node in 2..=profile.node_count() as u8 {
                if profile == ServiceProfile::StatefulPeerIdle {
                    cluster.add_idle_replica().await?;
                } else {
                    cluster.add_idle_replica_on(node).await?;
                }
                until(&mut cluster, |cluster| {
                    let status = cluster.status();
                    let idle = &status["idle_build"];
                    idle["ready"] == true
                        || idle["builds"].as_array().is_some_and(|builds| {
                            builds.len() == usize::from(node - 1)
                                && builds.last().is_some_and(|build| build["ready"] == true)
                        })
                })
                .await;
            }
            cluster.activate_idle_replica().await?;
            until(&mut cluster, |cluster| {
                cluster.status()["configuration"]["ready"] == true
            })
            .await;
            let before = cluster.status();
            let endpoint = before["nodes"][0]["endpoint"].as_str().unwrap().to_string();
            until(&mut cluster, |_| {
                data_contact(&endpoint, b"read\n").starts_with("OK ")
            })
            .await;
            assert!(data_contact(&endpoint, b"write\n").contains("committed=1"));
            cluster.restart_fm("legacy-restart").await?;
            let after = cluster.status();
            assert_eq!(after["configuration"]["ready"], true);
            for index in 0..profile.node_count() {
                assert_eq!(after["nodes"][index]["service_update_version"], 1);
                assert_eq!(
                    after["nodes"][index]["node_pid"],
                    before["nodes"][index]["node_pid"]
                );
                assert_eq!(
                    after["nodes"][index]["app_pid"],
                    before["nodes"][index]["app_pid"]
                );
            }
            assert!(data_contact(&endpoint, b"read\n").contains("committed=1"));
            cluster.restart_fm("confirmed-restart").await?;
            assert!(data_contact(&endpoint, b"write 2\n").contains("committed=2"));
            Ok::<(), String>(())
        })
        .await;
        let cleanup = cluster.shutdown().await;
        assert_eq!(cleanup["clean"], true, "{cleanup}");
        result.unwrap().unwrap();
    }
}

fn restartable_ledger() -> Ledger {
    let mut ledger = configured_ledger(3, 2);
    for placement in &mut ledger.placements {
        placement.node_description = Some(NodeDescription {
            name: placement.launch.name(),
            ..Default::default()
        });
        ledger.catalog.nodes.insert(
            crate::model::node_key(&placement.launch.node),
            admitted_node_record(placement),
        );
    }
    ledger.catalog.metadata.insert(
        "Generation".into(),
        crate::model::Generation {
            number: ledger.placements[0].launch.generation.number.clone(),
        },
    );
    ledger
}

fn restart_handoff(ledger: &Ledger) -> management::RestartHandoff {
    ledger
        .restart_handoff(
            ledger
                .placements
                .iter()
                .map(|placement| Metadata {
                    deployment: placement.launch.deployment.clone(),
                    session: placement.launch.session.clone(),
                    node: placement.launch.node.clone(),
                    pid: 555,
                    address: "127.0.0.1:12345".parse().unwrap(),
                    peer_address: None,
                    peer_addresses: vec![],
                    profile: placement.profile.clone(),
                })
                .collect(),
        )
        .unwrap()
}

#[test]
fn planned_fm_reopen_requires_exact_inventory_before_releasing_lifecycle_controls() {
    let original = restartable_ledger();
    let handoff = restart_handoff(&original);
    let mut restored = Ledger::new(
        original
            .placements
            .iter()
            .map(|placement| placement.launch.clone()),
    );
    restored.catalog = original.catalog.clone();
    restored.restore_catalog(&handoff).unwrap();
    assert!(restored
        .placements
        .iter()
        .all(|placement| placement.observed == Observed::Unknown && placement.endpoint.is_none()));
    assert!(!restored.configuration_view().ready);
    assert!(restored
        .accept(command("blocked", "deactivate", Some(1)))
        .is_err());
    restored
        .generation
        .as_mut()
        .unwrap()
        .updates_sent
        .fill(true);
    let configuration = restored
        .catalog
        .units
        .values()
        .next()
        .unwrap()
        .configuration(restored.catalog.services.values().next().unwrap());
    for index in 0..3 {
        restored.placements[index].link_alive = true;
        let upload = LfumUpload {
            generation: restored.generation.as_ref().unwrap().number.clone(),
            node: restored.placements[index].node_description.clone().unwrap(),
            any_replica_found: true,
            units: ObjectArray(vec![FailoverUnitInfo {
                service: configuration.service.clone(),
                unit: configuration.unit.clone(),
                report_from_primary: index == 0,
                replicas: ObjectArray(
                    configuration
                        .replicas
                        .0
                        .iter()
                        .cloned()
                        .map(|description| ReplicaInfo {
                            description,
                            intermediate_role: NativeReplicaRole::None,
                        })
                        .collect(),
                ),
                ..Default::default()
            }]),
        };
        let mut stale = upload.clone();
        stale.generation.generation -= 1;
        assert!(restored.lfum_upload(index, stale).is_err());
        let mut missing = upload.clone();
        missing.units.0[0].replicas.0.pop();
        assert!(restored.lfum_upload(index, missing).is_err());
        let mut wrong_lifetime = upload.clone();
        wrong_lifetime.units.0[0].replicas.0[0].description.instance += 1;
        assert!(restored.lfum_upload(index, wrong_lifetime).is_err());
        assert!(restored.generation.as_ref().unwrap().uploads[index].is_none());
        restored.lfum_upload(index, upload).unwrap();
        assert_eq!(restored.reopening, index != 2);
    }
    assert!(restored.configuration_view().ready);
    assert_eq!(restored.catalog, original.catalog);
    assert_eq!(
        restored.configuration.as_ref().unwrap().reply,
        original.configuration.as_ref().unwrap().reply
    );
}

#[test]
fn planned_fm_restart_rejects_uncertain_and_incomplete_catalogs_before_handoff() {
    let original = restartable_ledger();
    original.check_restart().unwrap();
    let mut pending = original.clone();
    pending.operations[0].outcome.state = OperationState::Pending;
    assert!(pending.check_restart().is_err());
    let mut incomplete = original.clone();
    incomplete
        .catalog
        .units
        .values_mut()
        .next()
        .unwrap()
        .replicas
        .pop();
    assert!(incomplete.check_restart().is_err());
    let mut stale_service = original.clone();
    stale_service
        .catalog
        .units
        .values_mut()
        .next()
        .unwrap()
        .replicas[0]
        .service_update_version += 1;
    assert!(stale_service.check_restart().is_err());
    let mut node_control = original;
    node_control
        .catalog
        .nodes
        .values_mut()
        .next()
        .unwrap()
        .activation_intent = Some(crate::model::NodeActivationIntent {
        activate: false,
        sequence: 2,
    });
    assert!(node_control.check_restart().is_err());
}

#[test]
fn original_fm_inventory_credits_only_the_reporting_replica_after_exact_validation() {
    let mut ledger = restartable_ledger();
    for service in ledger.catalog.services.values_mut() {
        service.description.update_version += 1;
    }
    for placement in &mut ledger.placements {
        placement.observed_service.as_mut().unwrap().update_version += 1;
    }
    ledger.check_restart_candidate().unwrap();
    assert!(ledger.check_restart().is_err());
    ledger.begin_restart_inventory();
    ledger.generation.as_mut().unwrap().updates_sent.fill(true);
    let configuration = ledger
        .catalog
        .units
        .values()
        .next()
        .unwrap()
        .configuration(ledger.catalog.services.values().next().unwrap());
    for index in 0..3 {
        let upload = LfumUpload {
            generation: ledger.generation.as_ref().unwrap().number.clone(),
            node: ledger.placements[index].node_description.clone().unwrap(),
            any_replica_found: true,
            units: ObjectArray(vec![FailoverUnitInfo {
                service: configuration.service.clone(),
                unit: configuration.unit.clone(),
                report_from_primary: index == 0,
                replicas: ObjectArray(
                    configuration
                        .replicas
                        .0
                        .iter()
                        .cloned()
                        .map(|description| ReplicaInfo {
                            description,
                            intermediate_role: NativeReplicaRole::None,
                        })
                        .collect(),
                ),
                ..Default::default()
            }]),
        };
        let mut invalid = upload.clone();
        invalid.units.0[0].service.update_version += 1;
        assert!(ledger.lfum_upload(index, invalid).is_err());
        ledger.lfum_upload(index, upload).unwrap();
        for (replica_index, placement) in ledger.placements.iter().enumerate() {
            assert_eq!(
                ledger
                    .catalog
                    .replica(&configuration.unit.id, &placement.launch.node)
                    .unwrap()
                    .service_update_version,
                u64::from(replica_index <= index)
            );
        }
    }
    ledger.check_restart().unwrap();
}
