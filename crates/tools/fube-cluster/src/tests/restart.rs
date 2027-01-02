use super::*;
use fube_ra::protocol::NativeReplicaRole;
use fube_ra::protocol::NativeReplicaState;
use manager::HostingGate;

#[tokio::test]
async fn sqlite_ra_restart_requires_owned_exit_and_confirmed_down_before_loading() {
    let fixture = Fixture::new("sqlite-ra-fencing");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let original = cluster.manager.children[0].launch.clone();
        let survivor = cluster.manager.children[1].node_pid;
        cluster
            .create_partition("create", &original.partition, 1)
            .await?;
        cluster
            .wait_operation("create", Duration::from_secs(15))
            .await?;
        assert!(original.ra_path().is_file());
        assert!(cluster.prepare_ra_restart(1).await.is_err());
        assert!(cluster.restart_node(1).await.is_err());
        cluster.processes[0]
            .as_mut()
            .unwrap()
            .check_alive()
            .map_err(err)?;

        cluster.kill_node("kill", 1).await?;
        assert!(cluster.prepare_ra_restart(1).await.is_err());
        cluster.node_down(1).await?;
        assert!(cluster.restart_node_infrastructure(1).await.is_err());
        cluster.manager.progressing_io = true;
        let during_io = cluster.prepare_ra_restart(1).await.is_err();
        cluster.manager.progressing_io = false;
        assert!(during_io);
        let proof = cluster.fenced_nodes[0].clone();
        cluster.fenced_nodes[0].session = uuid::Uuid::new_v4().to_string();
        assert!(cluster.prepare_ra_restart(1).await.is_err());
        cluster.fenced_nodes[0] = proof.clone();

        // Even matching receipts cannot stand in for a stopped app group.
        let mut live = proof.clone();
        live.profile.as_mut().unwrap().app_pid = cluster.manager.children[1]
            .metadata
            .as_ref()
            .unwrap()
            .profile
            .as_ref()
            .unwrap()
            .app_pid;
        let install = |cluster: &mut Cluster, receipt: NodeDownReceipt| {
            cluster.manager.children[0]
                .metadata
                .as_mut()
                .unwrap()
                .profile = receipt.profile.clone();
            let placement = &mut cluster.manager.ledger.placements[0];
            placement.profile = receipt.profile.clone();
            placement.node_down = Some(receipt.clone());
            cluster.fenced_nodes[0] = receipt;
        };
        install(&mut cluster, live);
        let error = cluster.prepare_ra_restart(1).await.err().unwrap();
        install(&mut cluster, proof);
        assert!(error.contains("process group is not fenced"), "{error}");

        // Cancel the first observer after admission, not the owned load.
        tokio::select! {
            biased;
            _ = cluster.prepare_ra_restart(1) => panic!("load must await the store"),
            _ = std::future::ready(()) => {}
        }
        let model = cluster.prepare_ra_restart(1).await?;
        let fresh = model.local_node().clone();
        assert_eq!(fresh.id, original.node.id);
        assert!(fresh.instance > original.node.instance);
        assert!(model.registration().any_replica_found);
        assert!(model.registration().node.address.is_empty());
        assert_eq!(model.registration().node.cluster_connection_port, 0);
        assert_eq!(
            model.status(),
            fube_ra::entity::ReplicaUploadStatus::AwaitingNodeUpAck
        );
        assert_eq!(cluster.prepare_ra_restart(1).await?.local_node(), &fresh);
        cluster.manager.children[0].launch.fm.instance ^= 1;
        let stale = cluster.prepare_ra_restart(1).await.is_err();
        cluster.manager.children[0].launch.fm = original.fm.clone();
        assert!(stale);
        assert_eq!(cluster.manager.children[0].launch.node, original.node);
        assert_eq!(cluster.manager.children[1].node_pid, survivor);
        assert_eq!(cluster.status_typed().nodes[0].observed, Observed::Down);
        assert!(cluster.status_typed().nodes[0].endpoint.is_none());

        cluster.stop_node("stop-empty", 2).await?;
        cluster.node_down(2).await?;
        let empty = cluster.prepare_ra_restart(2).await?;
        assert!(!empty.registration().any_replica_found);
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn sqlite_ra_volatile_singleton_rejoins_without_resurrecting_primary() {
    use fube_ra::entity::RestartProfile;
    let fixture = Fixture::new("sqlite-ra-singleton");
    let mut config = fixture.config();
    config.profile = ServiceProfile::StatefulSingleton;
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let original = cluster.manager.children[0].launch.clone();
        let other = cluster.manager.children[1].node_pid;
        cluster
            .create_partition("primary", &original.partition, 1)
            .await?;
        cluster
            .wait_operation("primary", Duration::from_secs(15))
            .await?;
        let primary = cluster.manager.ledger.placements[0].observed_body()?;
        let endpoint = cluster.manager.ledger.placements[0]
            .endpoint
            .clone()
            .unwrap();
        until(&mut cluster, |_| {
            data_contact(&endpoint, b"read\n").starts_with("OK ")
        })
        .await;
        assert!(data_contact(&endpoint, b"write\n").contains("committed=1 value=acknowledged"));
        cluster.kill_node("kill", 1).await?;
        cluster.node_down(1).await?;
        let predecessor =
            serde_json::from_value(cluster.status()["node_failures"][0]["predecessor"].clone())
                .map_err(err)?;
        let model = cluster.prepare_ra_restart(1).await?;
        assert!(model.registration().any_replica_found);
        assert!(model.registration().packages.0.is_empty());
        assert!(model.stateless_tombstone().is_err());
        let reserved = model.local_node().clone();
        let (fixed, deleted) = model
            .volatile_tombstone(RestartProfile::VolatileSingleton)
            .map_err(err)?
            .unwrap();
        assert!(!deleted);
        let mut expected = primary.clone();
        expected.replica = dropped_replica(&primary.replica);
        expected.replica.node = reserved.clone();
        assert_eq!(fixed, &expected);
        assert!(cluster.restart_node(1).await.is_err());
        let key = crate::model::partition_key(&primary.unit.id);
        let units = &mut cluster.manager.ledger.catalog.units;
        units
            .get_mut(&key)
            .unwrap()
            .description
            .current
            .configuration += 1;
        let stale = cluster.restart_node_infrastructure(1).await.unwrap_err();
        assert!(stale.contains("singleton configuration"), "{stale}");
        assert_eq!(cluster.manager.children[0].launch.node, original.node);
        cluster
            .manager
            .ledger
            .catalog
            .units
            .get_mut(&key)
            .unwrap()
            .description = primary.unit.clone();
        let outcome = cluster.restart_node_infrastructure(1).await?;
        assert_eq!(outcome["replica_recovery"], "not_requested");
        let placement = &cluster.manager.ledger.placements[0];
        assert_eq!(placement.bootstrap, Bootstrap::Admitted);
        assert_eq!(placement.observed, Observed::Absent);
        assert!(!placement.created && placement.endpoint.is_none());
        assert_eq!(cluster.manager.children[1].node_pid, other);
        let catalog = &cluster.manager.ledger.catalog;
        let node = &catalog.nodes[&crate::model::node_key(&reserved)];
        assert_eq!(node.instance, reserved);
        assert!(node.is_up && node.replica_uploaded);
        assert!(catalog.replica(&primary.unit.id, &original.node).is_none());
        let dropped = catalog.replica(&primary.unit.id, &reserved).unwrap();
        assert_eq!(dropped.description, expected.replica);
        assert!(dropped.flags.deleted && !dropped.flags.endpoint_available);
        assert!(cluster
            .create_partition("empty-primary", &original.partition, 1)
            .await
            .is_err());
        assert!(cluster
            .rebuild_replica("no-survivor", &original.partition, predecessor, 1)
            .await
            .is_err());

        cluster.kill_node("kill-again", 1).await?;
        cluster.node_down(1).await?;
        let model = cluster.prepare_ra_restart(1).await?;
        assert!(
            model
                .volatile_tombstone(RestartProfile::VolatileSingleton)
                .map_err(err)?
                .unwrap()
                .1
        );
        cluster.restart_node_infrastructure(1).await?;
        assert_eq!(cluster.status_typed().nodes[0].observed, Observed::Absent);
        assert!(cluster
            .create_partition("still-lost", &original.partition, 1)
            .await
            .is_err());
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

#[tokio::test]
async fn sqlite_ra_secondary_rejoins_survivors_before_explicit_rebuild() {
    configured_ra_rejoin(2).await;
}

#[tokio::test]
async fn sqlite_ra_failed_primary_rejoins_only_as_a_rebuilt_secondary() {
    configured_ra_rejoin(0).await;
}

#[tokio::test]
async fn sqlite_ra_prepared_restart_rechecks_survivor_apps_before_transfer() {
    survivor_exit_before_handoff(false).await;
}

#[tokio::test]
async fn sqlite_ra_admitted_restart_rechecks_survivor_apps_before_launch() {
    survivor_exit_before_handoff(true).await;
}

#[tokio::test]
async fn sqlite_ra_survivor_exit_blocks_recovered_hosting_preparation() {
    survivor_exit_during_hosting(HostingGate::Prepare).await;
}

#[tokio::test]
async fn sqlite_ra_survivor_exit_blocks_recovered_app_permission() {
    survivor_exit_during_hosting(HostingGate::Launch).await;
}

#[tokio::test]
async fn sqlite_ra_survivor_exit_blocks_recovered_profile_publication() {
    survivor_exit_during_hosting(HostingGate::Publish).await;
}

#[tokio::test]
async fn sqlite_ra_survivor_exit_blocks_recovered_profile_admission() {
    survivor_exit_during_hosting(HostingGate::Admit).await;
}

#[tokio::test]
async fn sqlite_ra_survivor_exit_blocks_first_peer_update_after_admission() {
    survivor_exit_during_hosting(HostingGate::BindPeer(0)).await;
}

#[tokio::test]
async fn sqlite_ra_bound_survivor_exit_blocks_second_peer_update() {
    survivor_exit_during_hosting(HostingGate::BindPeer(1)).await;
}

#[tokio::test]
async fn sqlite_ra_recipient_exit_blocks_first_peer_receipt() {
    survivor_exit_during_hosting(HostingGate::AcceptPeer(0)).await;
}

#[tokio::test]
async fn sqlite_ra_bound_survivor_exit_blocks_second_peer_receipt() {
    survivor_exit_during_hosting(HostingGate::AcceptPeer(1)).await;
}

#[tokio::test]
async fn sqlite_ra_survivor_exit_while_first_connection_receipt_is_withheld() {
    survivor_exit_during_hosting(HostingGate::ConfirmPeer(0)).await;
}

#[tokio::test]
async fn sqlite_ra_survivor_exit_blocks_final_connection_confirmation() {
    survivor_exit_during_hosting(HostingGate::ConfirmPeer(1)).await;
}

async fn prepare_secondary_restart(cluster: &mut Cluster) -> Result<(NodeInstance, ReplicaRef)> {
    let budget = Duration::from_secs(30);
    let partition = cluster.children[0].launch.partition.clone();
    cluster.create_partition("create", &partition, 1).await?;
    cluster.wait_operation("create", budget).await?;
    let predecessor = replica_ref(&cluster.ledger, 2);
    cluster.kill_node("kill", 3).await?;
    cluster.node_down(3).await?;
    cluster
        .reconfigure_partition("remove", &partition, predecessor.clone())
        .await?;
    cluster.wait_operation("remove", budget).await?;
    Ok((
        cluster.prepare_ra_restart(3).await?.local_node().clone(),
        predecessor,
    ))
}

fn check_interrupted_peer_routes(
    cluster: &Cluster,
    gate: HostingGate,
    listener: &Metadata,
    predecessor: &ReplicaRef,
) -> Result<()> {
    let replacement = &cluster.children[2].launch;
    let (installed, pending) = match gate {
        HostingGate::BindPeer(i) => (i, None),
        HostingGate::AcceptPeer(i) => (i, Some(i)),
        HostingGate::ConfirmPeer(i) => (i + 1, None),
        _ => (0, None),
    };
    let inventory = cluster.ledger.placements[2]
        .restart_inventory
        .as_ref()
        .unwrap();
    assert_eq!(inventory.pending_peer, pending);
    for (i, child) in cluster.children[..2].iter().enumerate() {
        let (slot, peer) = child
            .launch
            .peers
            .iter()
            .enumerate()
            .find(|(_, peer)| peer.node.id == listener.node.id)
            .unwrap();
        let name = format!("peer-update-{slot}-{}", listener.node.instance);
        let update = child.launch.directory.join(format!("{name}.json"));
        let outgoing = replacement
            .peers
            .iter()
            .position(|p| p.node == child.launch.node)
            .unwrap();
        let connection = replacement
            .directory
            .join(format!("peer-connected-{outgoing}.json"));
        if i < installed {
            assert_eq!(peer.node, listener.node);
            assert_eq!(peer.session, listener.session);
            assert!(update.exists());
            let connected: PeerDialReceipt = read_json(&connection)?;
            let receipt: PeerUpdateReceipt =
                read_json(&child.launch.directory.join(format!("{name}-ready.json")))?;
            assert_eq!(connected.peer, child.launch.node);
            assert_eq!(connected.session, listener.session);
            assert_eq!(connected.node_pid, listener.pid);
            assert_eq!(connected.address, receipt.address);
        } else {
            assert_eq!(peer.node.instance, predecessor.node_instance);
            assert!(!connection.exists());
            assert_eq!(update.exists(), pending == Some(i));
            if pending == Some(i) {
                let receipt: PeerUpdateReceipt =
                    read_json(&child.launch.directory.join(format!("{name}-ready.json")))?;
                assert_eq!(receipt.session, child.launch.session);
                assert_eq!(receipt.node_pid, child.node_pid);
                assert_eq!(receipt.previous, peer.node);
                assert_eq!(receipt.replacement, listener.node);
            }
        }
    }
    Ok(())
}

async fn survivor_exit_during_hosting(gate: HostingGate) {
    let fixture = Fixture::new("sqlite-ra-survivor-hosting");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let (reserved, predecessor) = prepare_secondary_restart(&mut cluster).await?;
        let prepared = gate != HostingGate::Prepare;
        let launch = cluster
            .ledger
            .prepare_restart_at(2, Some(reserved.instance))?;
        let directory = launch.directory;
        let confirmation = if let HostingGate::ConfirmPeer(i) = gate {
            let outgoing = launch
                .peers
                .iter()
                .position(|peer| peer.node == cluster.children[i].launch.node)
                .unwrap();
            Some(directory.join(format!("peer-connected-{outgoing}.json")))
        } else {
            None
        };
        let admitted = matches!(
            gate,
            HostingGate::BindPeer(_) | HostingGate::AcceptPeer(_) | HostingGate::ConfirmPeer(_)
        );
        let survivor = match gate {
            HostingGate::Prepare | HostingGate::Publish => 0,
            HostingGate::Launch | HostingGate::Admit | HostingGate::ConfirmPeer(_) => 1,
            // Lose the survivor other than the intended update recipient.
            HostingGate::BindPeer(next) => 1 - next,
            // The Primary owns the first receipt and is already connected at the second.
            HostingGate::AcceptPeer(_) => 0,
            HostingGate::FencePeer(_) => unreachable!("not a rejoin gate"),
        };
        let pid = cluster.ledger.placements[survivor]
            .profile
            .as_ref()
            .unwrap()
            .app_pid;
        let (reached, waiting) = tokio::sync::oneshot::channel();
        let (release, resume) = tokio::sync::oneshot::channel();
        cluster.manager.hosting_pause = Some(manager::HostingPause {
            gate,
            reached,
            resume,
        });
        let restart = || command("rejoin", "restart-node", Some(3));
        tokio::select! {
            result = waiting => result.map_err(err)?,
            result = cluster.execute(restart()) => panic!("premature handoff: {result:?}"),
        }
        let listener: Metadata = read_json(&directory.join("listener.json"))?;
        assert_eq!(listener.node, reserved);
        if prepared {
            observe_without_fm_scan(&cluster, |_| directory.join("app-request.json").exists())
                .await?;
        }
        let published = admitted || gate == HostingGate::Admit;
        let report = if published || gate == HostingGate::Publish {
            let path = directory.join("recovered-host.json");
            observe_without_fm_scan(&cluster, |_| path.exists()).await?;
            let host: RecoveredHost = read_json(&path)?;
            assert_eq!(host.metadata.pid, listener.pid);
            assert_eq!(host.metadata.node, reserved);
            if published {
                let metadata: Metadata = read_json(&directory.join("profile.json"))?;
                assert_eq!(metadata, host.metadata);
            } else {
                assert!(!directory.join("profile.json").exists());
            }
            Some(host)
        } else {
            None
        };
        if let Some(path) = &confirmation {
            observe_without_fm_scan(&cluster, |_| path.exists()).await?;
            if gate == HostingGate::ConfirmPeer(0) {
                fs::rename(path, path.with_extension("held")).map_err(err)?;
            }
        }
        quorum::PausedProcess::pause(pid).await?.kill()?;
        observe_without_fm_scan(&cluster, |_| crate::restart::group_stopped(pid).unwrap()).await?;
        release.send(()).unwrap();
        let attempt = cluster.execute(restart()).await?;
        assert_eq!(attempt["state"], "unknown", "{attempt}");
        assert!(
            attempt["error"].as_str().unwrap().contains("survivor app"),
            "{attempt}"
        );
        if gate == HostingGate::ConfirmPeer(0) {
            // Deliver the original receipt late, before replaying the restart.
            let path = confirmation.unwrap();
            assert!(!path.exists());
            fs::rename(path.with_extension("held"), path).map_err(err)?;
        }
        assert_eq!(cluster.execute(restart()).await?, attempt);
        assert_eq!(cluster.children[2].node_pid, listener.pid);
        let slot = &cluster.ledger.placements[2];
        assert!(!slot.created && slot.endpoint.is_none());
        let inventory = slot.restart_inventory.as_ref().unwrap();
        if admitted {
            inventory.check_pending_binding(&cluster.ledger.catalog)?;
            let owner = &report.as_ref().unwrap().metadata;
            assert_eq!(cluster.children[2].metadata.as_ref(), Some(owner));
            assert_eq!(slot.bootstrap, Bootstrap::Admitted);
            assert_eq!(slot.profile, owner.profile);
            assert!(inventory.host.is_none());
        } else {
            assert_eq!(cluster.children[2].metadata.as_ref(), Some(&listener));
            assert_eq!(slot.bootstrap, Bootstrap::Metadata);
            assert!(slot.profile.is_none());
        }
        check_interrupted_peer_routes(&cluster, gate, &listener, &predecessor)?;
        let profile = if let Some(report) = report {
            assert!(matches!(inventory.app_launch, fm::AppLaunch::Issued));
            if !admitted {
                let retained = inventory.host.as_ref().unwrap();
                assert_eq!(retained.metadata, report.metadata);
                assert_eq!(retained.host_id, report.host_id);
                assert_eq!(retained.runtime_id, report.runtime_id);
            }
            Some(report.metadata.profile.unwrap())
        } else {
            assert!(
                matches!(&inventory.app_launch, fm::AppLaunch::Withheld(owner) if **owner == listener)
            );
            assert!(inventory.host.is_none());
            assert!(!directory.join("recovered-host.json").exists());
            None
        };
        assert_eq!(
            directory.join("activation-acquired.json").exists(),
            prepared
        );
        assert_eq!(directory.join("app-request.json").exists(), prepared);
        assert_eq!(directory.join("profile.json").exists(), published);
        let partition = slot.launch.partition.clone();
        assert!(cluster.rebuild_replica("rebuild", &partition, predecessor.clone(), 3).await.is_err());
        assert!(cluster.abandon_ra_restart(3, &reserved).await.is_err());
        assert!(cluster.restart_node_infrastructure(3).await.is_err());
        assert_eq!(
            cluster.ledger.placements[survivor].observed,
            Observed::Running
        );
        observe_without_fm_scan(&cluster, |_| directory.join("cleanup.json").exists()).await?;
        let receipt: CleanupReceipt = read_json(&directory.join("cleanup.json"))?;
        assert_eq!(receipt.activation_acquired, prepared);
        assert_eq!(receipt.node_pid, listener.pid);
        assert_eq!(receipt.session, listener.session);
        assert_eq!(receipt.app_pid, profile.as_ref().map(|p| p.app_pid));
        if let Some(profile) = &profile {
            assert_eq!(receipt.runtime_root.as_ref(), Some(&profile.runtime_root));
            assert!(receipt.original_activation_cleaned);
            assert!(crate::restart::group_stopped(profile.app_pid)?);
        }
        observe_without_fm_scan(&cluster, |_| {
            crate::restart::group_stopped(listener.pid).unwrap()
        })
        .await?;
        if admitted {
            let error = cluster.refence_ra_restart(3, &reserved).await.unwrap_err();
            assert!(error.contains("survivor app"), "{error}");
            assert!(cluster.node_down(3).await.is_err());
            assert!(cluster.ledger.placements[2].node_down.is_none());
            assert!(!cluster.fenced_nodes.iter().any(|proof| proof.node == reserved));
        } else {
            cluster.refence_ra_restart(3, &reserved).await?;
            assert_eq!(cluster.fenced_nodes.last().unwrap().profile, profile);
        }
        assert_eq!(cluster.execute(restart()).await?, attempt);
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        until(&mut cluster, |c| {
            c.ledger.placements[survivor].loss_reported
        })
        .await;
        if admitted {
            assert!(cluster.refence_ra_restart(3, &reserved).await.is_err());
            assert_eq!(cluster.execute(restart()).await?, attempt);
            check_interrupted_peer_routes(&cluster, gate, &listener, &predecessor)?;
        }
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

async fn survivor_exit_before_handoff(admitted: bool) {
    let fixture = Fixture::new("sqlite-ra-survivor-exit");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let old = cluster.children[2].launch.node.clone();
        let (reserved, _) = prepare_secondary_restart(&mut cluster).await?;
        let survivor = if admitted { 0 } else { 1 };
        let pid = cluster.ledger.placements[survivor]
            .profile
            .as_ref()
            .unwrap()
            .app_pid;
        let restart = || command("rejoin", "restart-node", Some(3));
        if admitted {
            tokio::select! {
                biased;
                result = cluster.execute(restart()) => panic!("expected pending grant: {result:?}"),
                _ = std::future::ready(()) => {}
            }
            assert!(cluster.ra_restart.is_some());
        } else {
            let other_pid = cluster.ledger.placements[0]
                .profile
                .as_ref()
                .unwrap()
                .app_pid;
            let set_owner = |c: &mut Cluster, app_pid| {
                c.children[survivor]
                    .metadata
                    .as_mut()
                    .unwrap()
                    .profile
                    .as_mut()
                    .unwrap()
                    .app_pid = app_pid;
                c.ledger.placements[survivor]
                    .profile
                    .as_mut()
                    .unwrap()
                    .app_pid = app_pid;
            };
            set_owner(&mut cluster, other_pid);
            assert!(cluster.restart_node_infrastructure(3).await.is_err());
            set_owner(&mut cluster, pid);
            assert_eq!(cluster.prepare_ra_restart(3).await?.local_node(), &reserved);
        }
        // The Node may retain a zombie until FM processes the drop.
        quorum::PausedProcess::pause(pid).await?.kill()?;
        observe_without_fm_scan(&cluster, |_| crate::restart::group_stopped(pid).unwrap()).await?;
        if admitted {
            let attempt = cluster.execute(restart()).await?;
            assert_eq!(attempt["state"], "unknown", "{attempt}");
            assert!(
                attempt["error"].as_str().unwrap().contains("survivor app"),
                "{attempt}"
            );
            assert_eq!(cluster.execute(restart()).await?, attempt);
            assert!(cluster.abandon_ra_restart(3, &reserved).await.is_err());
        } else {
            cluster.ledger.configured_restart_predecessor(2)?;
            assert!(cluster.prepare_ra_restart(3).await.is_err());
            assert!(cluster
                .execute(restart())
                .await
                .unwrap_err()
                .contains("survivor app"));
            cluster.abandon_ra_restart(3, &reserved).await?;
        }
        assert!(cluster.ra_restart.is_none());
        assert_eq!(cluster.children[2].launch.node, old);
        assert_eq!(cluster.ledger.placements[2].observed, Observed::Down);
        assert!(cluster
            .ledger
            .node_failures
            .last()
            .unwrap()
            .replacement
            .is_none());
        assert_eq!(
            cluster.ledger.placements[survivor].observed,
            Observed::Running
        );
        assert!(cluster.ledger.placements[survivor].link_alive);
        until(&mut cluster, |c| {
            c.ledger.placements[survivor].loss_reported
        })
        .await;
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        assert!(cluster.restart_node_infrastructure(3).await.is_err());
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

#[tokio::test]
async fn sqlite_ra_survivor_exit_after_rejoin_blocks_explicit_rebuild() {
    for survivor in [0, 1] {
        let fixture = Fixture::new("sqlite-ra-survivor-rebuild");
        let mut config = fixture.config();
        config.profile = ServiceProfile::Stateful {
            target: 3,
            minimum: 2,
        };
        config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
        let mut cluster = Cluster::new(config).unwrap();
        cluster.start_with_ra_store().await.unwrap();
        let result = peer_idle_catch(async {
            let (reserved, predecessor) = prepare_secondary_restart(&mut cluster).await?;
            let restart = || command("rejoin", "restart-node", Some(3));
            let completed = cluster.execute(restart()).await?;
            assert_eq!(completed["state"], "complete");
            let partition = cluster.children[2].launch.partition.clone();
            let membership = cluster.ledger.current_membership()?;
            let replacement = cluster.children[2].metadata.clone().unwrap();
            let pid = cluster.ledger.placements[survivor]
                .profile
                .as_ref()
                .unwrap()
                .app_pid;
            quorum::PausedProcess::pause(pid).await?.kill()?;
            observe_without_fm_scan(&cluster, |_| crate::restart::group_stopped(pid).unwrap())
                .await?;
            assert_eq!(
                cluster.ledger.placements[survivor].observed,
                Observed::Running
            );
            assert!(cluster.ledger.placements[survivor].link_alive);

            let error = cluster
                .rebuild_replica("build", &partition, predecessor.clone(), 3)
                .await
                .unwrap_err();
            assert!(error.contains("survivor app"), "{error}");
            let request = CommandRequest {
                op: "build".into(),
                action: CommandAction::RebuildReplica {
                    partition,
                    predecessor,
                    node: 3,
                },
            };
            assert_eq!(
                cluster.execute_request(request.clone()).await.unwrap_err(),
                error
            );
            assert_eq!(cluster.execute(restart()).await?, completed);
            assert_eq!(cluster.ledger.current_membership()?, membership);
            assert!(
                cluster
                    .ledger
                    .catalog
                    .replica(&membership.unit.id, &reserved)
                    .unwrap()
                    .flags
                    .deleted
            );
            assert!(cluster.ledger.repair.is_none());
            assert_eq!(cluster.ledger.result("build")["state"], "rejected");
            let slot = &cluster.ledger.placements[2];
            assert_eq!(slot.observed, Observed::Absent);
            assert!(!slot.created && slot.endpoint.is_none());
            assert!(cluster.refence_ra_restart(3, &reserved).await.is_err());
            until(&mut cluster, |c| {
                c.ledger.placements[survivor].loss_reported
            })
            .await;
            assert!(cluster.execute_request(request).await.is_err());
            assert_eq!(cluster.execute(restart()).await?, completed);
            assert!(cluster.ledger.repair.is_none());
            assert_eq!(cluster.children[2].metadata.as_ref(), Some(&replacement));
            replacement.profile.unwrap().observe_live(replacement.pid)?;
            Ok::<(), String>(())
        })
        .await;
        let cleanup = cluster.shutdown().await;
        result.unwrap().unwrap();
        assert_eq!(cleanup["clean"], true, "{cleanup}");
    }
}

async fn configured_ra_rejoin(lost: usize) {
    let node = (lost + 1) as u8;
    let surviving = || (0..3).filter(|&i| i != lost);
    let fixture = Fixture::new("sqlite-ra-configured");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let partition = cluster.manager.children[0].launch.partition.clone();
        cluster.create_partition("create", &partition, 1).await?;
        cluster
            .wait_operation("create", Duration::from_secs(30))
            .await?;
        let original = cluster.status();
        let endpoint = original["nodes"][0]["endpoint"].as_str().unwrap();
        until(&mut cluster, |_| {
            data_contact(endpoint, b"read\n").starts_with("OK ")
        })
        .await;
        assert!(data_contact(endpoint, b"write\n").contains("committed=1"));
        until(&mut cluster, |c| {
            let status = c.status();
            (1..3).all(|i| status["nodes"][i]["retained_work"]["app_observation"]["idle_data"]
                ["provider"]["last"] == 1)
        })
        .await;
        let old = cluster.manager.ledger.placements[lost].observed_body()?;
        let predecessor = replica_ref(&cluster.manager.ledger, lost);
        cluster.kill_node("kill", node).await?;
        cluster.node_down(node).await?;
        assert!(cluster.prepare_ra_restart(node).await.is_err());
        cluster
            .reconfigure_partition("remove", &partition, predecessor.clone())
            .await?;
        cluster
            .wait_operation("remove", Duration::from_secs(30))
            .await?;
        let primary = cluster.manager.ledger.primary_index();
        assert_ne!(primary, lost);
        let promoted = cluster.status();
        let writer = promoted["nodes"][primary]["endpoint"].as_str().unwrap();
        if lost == 0 {
            assert!(promoted["nodes"][lost]["endpoint"].is_null());
            assert!(data_contact(writer, b"read\n").contains("committed=1"));
        } else {
            assert_eq!(writer, endpoint);
        }
        let model = cluster.prepare_ra_restart(node).await?;
        let reserved = model.local_node().clone();
        assert!(reserved.instance > old.replica.node.instance);
        assert!(
            model.registration().any_replica_found && model.registration().packages.0.is_empty()
        );
        let mut expected = old.clone();
        expected.replica = dropped_replica(&old.replica);
        expected.replica.node = reserved.clone();
        assert_eq!(
            model.inspect_volatile_tombstone().map_err(err)?,
            Some((&expected, false))
        );
        assert!(model
            .volatile_tombstone(fube_ra::entity::RestartProfile::VolatileSingleton)
            .is_err());
        let key = crate::model::partition_key(&old.unit.id);
        let unit = &mut cluster
            .manager
            .ledger
            .catalog
            .units
            .get_mut(&key)
            .unwrap()
            .description;
        assert_eq!(
            unit.current.configuration,
            old.unit.current.configuration + if lost == 0 { 0x1_0000_0001 } else { 1 }
        );
        assert_eq!(unit.current.data_loss, old.unit.current.data_loss);
        unit.current.data_loss += 1;
        assert!(cluster.prepare_ra_restart(node).await.is_err());
        assert!(cluster.restart_node_infrastructure(node).await.is_err());
        cluster
            .manager
            .ledger
            .catalog
            .units
            .get_mut(&key)
            .unwrap()
            .description
            .current
            .data_loss -= 1;
        let survivor = &cluster.manager.children[primary].launch;
        let slot = survivor
            .peers
            .iter()
            .position(|p| p.node == old.replica.node)
            .unwrap();
        let ready = survivor.directory.join(format!(
            "peer-down-{slot}-{}-ready.json",
            old.replica.node.instance
        ));
        let mut receipt: PeerDownReceipt = read_json(&ready)?;
        receipt.node_pid += 1;
        write_json(&ready, &receipt)?;
        assert!(cluster.prepare_ra_restart(node).await.is_err());
        assert!(cluster.restart_node_infrastructure(node).await.is_err());
        receipt.node_pid -= 1;
        write_json(&ready, &receipt)?;
        assert_eq!(cluster.prepare_ra_restart(node).await?.local_node(), &reserved);
        assert!(cluster.restart_node(node).await.is_err());
        assert_eq!(cluster.manager.children[lost].launch.node, old.replica.node);
        assert_eq!(cluster.status_typed().nodes[lost].observed, Observed::Down);
        let after = cluster.status();
        for i in surviving() {
            assert_eq!(
                after["nodes"][i]["node_pid"],
                original["nodes"][i]["node_pid"]
            );
            assert_eq!(
                after["nodes"][i]["app_pid"],
                original["nodes"][i]["app_pid"]
            );
        }
        assert!(data_contact(writer, b"write 2\n").contains("committed=2"));
        cluster.abandon_ra_restart(node, &reserved).await?;
        let successor = cluster.prepare_ra_restart(node).await?.local_node().clone();
        assert!(successor.instance > reserved.instance);
        let survivors = cluster.manager.ledger.current_membership()?;
        let restart = || command("rejoin", "restart-node", Some(node));
        tokio::select! {
            biased;
            result = cluster.execute(restart()) => panic!("expected a retained transfer: {result:?}"),
            _ = std::future::ready(()) => {}
        }
        assert!(cluster.rebuild_replica("early", &partition, predecessor.clone(), node).await.is_err());
        let outcome = cluster.execute(restart()).await?;
        assert_eq!(outcome["state"], "complete", "{outcome}");
        assert_eq!(outcome["replica_recovery"], "not_requested");
        assert_eq!(cluster.execute(restart()).await?, outcome);
        assert_eq!(cluster.manager.ledger.current_membership()?, survivors);
        assert_eq!(cluster.status_typed().nodes[lost].observed, Observed::Absent);
        assert!(cluster.status()["nodes"][lost]["endpoint"].is_null());
        let catalog = &cluster.manager.ledger.catalog;
        let dropped = catalog.replica(&old.unit.id, &successor).unwrap();
        expected.replica.node = successor.clone();
        assert_eq!(dropped.description, expected.replica);
        assert!(dropped.flags.deleted && !dropped.flags.endpoint_available);
        assert!(catalog.replica(&old.unit.id, &old.replica.node).is_none());
        for i in surviving() {
            let survivor = &cluster.manager.children[i];
            assert!(survivor.launch.peers.iter().any(|peer| peer.node == successor));
        }
        assert!(data_contact(writer, b"write 3\n").contains("committed=3"));
        let mut stale = predecessor.clone();
        stale.incarnation += 1;
        assert!(cluster.rebuild_replica("stale", &partition, stale, node).await.is_err());
        let rebuild = || Command::new("restore", CommandAction::RebuildReplica {
            partition: partition.clone(),
            predecessor: predecessor.clone(),
            node,
        });
        // Without the supervisor the manager can replay a build, not authorize one.
        assert!(cluster.manager.execute(rebuild()).await.unwrap_err().contains("supervisor"));
        let pending = cluster.rebuild_replica("restore", &partition, predecessor.clone(), node).await?;
        assert_eq!(cluster.manager.execute(rebuild()).await?, pending);
        cluster.wait_operation("restore", Duration::from_secs(30)).await?;
        let restored = cluster.manager.ledger.current_membership()?;
        assert_eq!(restored.replicas.0.len(), 3);
        assert_eq!(restored.unit.current.data_loss, survivors.unit.current.data_loss);
        let after = cluster.status();
        assert_eq!(cluster.manager.ledger.primary_index(), primary);
        assert!(after["nodes"][lost]["endpoint"].is_null());
        for i in surviving() {
            assert_eq!(after["nodes"][i]["node_pid"], original["nodes"][i]["node_pid"]);
            assert_eq!(after["nodes"][i]["app_pid"], original["nodes"][i]["app_pid"]);
        }
        assert!(restored.replicas.0.iter().any(|r| {
            r.node == successor && r.current_role == NativeReplicaRole::Secondary
                && r.id > old.replica.id && r.instance > old.replica.instance
                && r.up && r.state == NativeReplicaState::Ready
        }));
        until(&mut cluster, |c| {
            let status = c.status();
            let copy = &status["nodes"][lost]["retained_work"]["app_observation"]["idle_data"]["provider"];
            copy["last"] == 3 && copy["copy_in_progress"] == false
        }).await;
        assert!(data_contact(writer, b"write 4\n").contains("committed=4"));
        until(&mut cluster, |c| {
            c.status()["nodes"][lost]["retained_work"]["app_observation"]["idle_data"]["provider"]["last"] == 4
        }).await;
        Box::pin(lose_rebuilt_secondary(&mut cluster, lost, predecessor, writer)).await?;
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

async fn lose_rebuilt_secondary(
    cluster: &mut Cluster,
    lost: usize,
    original: crate::ReplicaRef,
    writer: &str,
) -> Result<()> {
    let node = (lost + 1) as u8;
    let partition = cluster.manager.children[lost].launch.partition.clone();
    let rebuilt = cluster.manager.ledger.placements[lost].observed_body()?;
    let predecessor = replica_ref(&cluster.manager.ledger, lost);
    let prior_reply = cluster
        .manager
        .ledger
        .repair
        .as_ref()
        .unwrap()
        .configuration
        .as_ref()
        .unwrap()
        .reply
        .clone()
        .unwrap();
    let before = cluster.status();
    let primary = cluster.manager.ledger.primary_index();
    cluster.kill_node("kill-rebuilt", node).await?;
    cluster.node_down(node).await?;
    assert!(cluster.prepare_ra_restart(node).await.is_err());
    assert!(cluster
        .reconfigure_partition("old-removal", &partition, original.clone())
        .await
        .is_err());
    cluster
        .reconfigure_partition("remove-rebuilt", &partition, predecessor.clone())
        .await?;
    cluster
        .wait_operation("remove-rebuilt", Duration::from_secs(30))
        .await?;
    let survivors = cluster.manager.ledger.current_membership()?;
    assert_eq!(survivors.replicas.0.len(), 2);
    assert_eq!(
        survivors.unit.current.configuration,
        rebuilt.unit.current.configuration + 1
    );
    assert_eq!(
        survivors.unit.current.data_loss,
        rebuilt.unit.current.data_loss
    );
    let model = cluster.prepare_ra_restart(node).await?;
    let successor = model.local_node().clone();
    let mut expected = rebuilt.clone();
    expected.replica = dropped_replica(&rebuilt.replica);
    expected.replica.node = successor.clone();
    assert_eq!(
        model.inspect_volatile_tombstone().map_err(err)?,
        Some((&expected, false))
    );
    assert!(data_contact(writer, b"write 5\n").contains("committed=5"));
    cluster.restart_node_infrastructure(node).await?;
    assert_eq!(cluster.manager.ledger.current_membership()?, survivors);
    assert_eq!(
        cluster.status_typed().nodes[lost].observed,
        Observed::Absent
    );
    let retired = cluster
        .manager
        .ledger
        .catalog
        .replica(&rebuilt.unit.id, &successor)
        .unwrap();
    assert!(retired.flags.deleted);
    assert_eq!(retired.description, expected.replica);
    assert!(cluster
        .rebuild_replica("old-rebuild", &partition, original, node)
        .await
        .is_err());
    cluster
        .rebuild_replica("restore-again", &partition, predecessor, node)
        .await?;
    let held = hold_peer_loss_frame(
        cluster,
        primary,
        "DoReconfigurationReply",
        Duration::from_secs(30),
    )
    .await?;
    let (completed, _) = decode_do_reconfiguration_reply(&held).map_err(err)?;
    let mut stale = cluster.manager.ledger.clone();
    stale.configuration_reply(primary, prior_reply)?;
    let mut wrong = completed.clone();
    let target = wrong
        .replicas
        .0
        .iter_mut()
        .find(|r| r.node == successor)
        .unwrap();
    target.id = rebuilt.replica.id;
    target.instance = rebuilt.replica.instance;
    stale.configuration_reply(primary, wrong)?;
    assert!(stale.placements[lost].restart_inventory.is_some());
    assert_eq!(stale.repair_status()["ready"], false);
    let retry = cluster
        .manager
        .ledger
        .configuration_retry(Instant::now() + Duration::from_secs(11))
        .ok_or("missing retry for rebuilt Secondary admission")?;
    cluster.send_configuration(&retry).await?;
    cluster
        .wait_operation("restore-again", Duration::from_secs(30))
        .await?;
    let restored = cluster.manager.ledger.current_membership()?;
    assert_eq!(restored.unit, completed.unit);
    assert!(cluster.manager.ledger.placements[lost]
        .restart_inventory
        .is_none());
    assert_eq!(restored.replicas.0.len(), 3);
    assert_eq!(cluster.manager.ledger.primary_index(), primary);
    assert!(restored.replicas.0.iter().any(|r| {
        r.node == successor
            && r.id > rebuilt.replica.id
            && r.instance > rebuilt.replica.instance
            && r.current_role == NativeReplicaRole::Secondary
            && r.up
            && r.state == NativeReplicaState::Ready
    }));
    let after = cluster.status();
    for i in 0..3 {
        if i != lost {
            assert_eq!(
                after["nodes"][i]["node_pid"],
                before["nodes"][i]["node_pid"]
            );
            assert_eq!(after["nodes"][i]["app_pid"], before["nodes"][i]["app_pid"]);
        }
    }
    until(cluster, |c| {
        c.status()["nodes"][lost]["retained_work"]["app_observation"]["idle_data"]["provider"]
            ["last"]
            == 5
    })
    .await;
    assert!(data_contact(writer, b"write 6\n").contains("committed=6"));
    until(cluster, |c| {
        c.status()["nodes"][lost]["retained_work"]["app_observation"]["idle_data"]["provider"]
            ["last"]
            == 6
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn sqlite_ra_primary_exit_during_idle_copy_fences_rebuild() {
    survivor_exit_during_rebuild(0, IdleLoss::Copying).await;
}

#[tokio::test]
async fn sqlite_ra_secondary_exit_during_idle_copy_fences_late_success() {
    survivor_exit_during_rebuild(1, IdleLoss::Copying).await;
}

#[tokio::test]
async fn sqlite_ra_primary_exit_before_build_reply_acceptance_fences_ready_idle() {
    survivor_exit_during_rebuild(0, IdleLoss::ReplyHeld).await;
}

#[tokio::test]
async fn sqlite_ra_secondary_exit_before_build_reply_acceptance_fences_ready_idle() {
    survivor_exit_during_rebuild(1, IdleLoss::ReplyHeld).await;
}

#[tokio::test]
async fn sqlite_ra_primary_exit_after_ready_idle_blocks_admission() {
    survivor_exit_during_rebuild(0, IdleLoss::ReplyAccepted).await;
}

#[tokio::test]
async fn sqlite_ra_secondary_exit_after_ready_idle_blocks_admission() {
    survivor_exit_during_rebuild(1, IdleLoss::ReplyAccepted).await;
}

async fn release_idle_copy(
    cluster: &mut Cluster,
    release: &std::path::Path,
    build: &AddReplica,
) -> Result<wire::Incoming> {
    fs::write(release, b"release copy").map_err(err)?;
    let incoming =
        hold_peer_loss_incoming(cluster, 0, "AddReplicaReply", Duration::from_secs(15)).await?;
    let (reply, _) = decode_add_replica_reply(&incoming.message).map_err(err)?;
    assert_eq!(reply.error, 0);
    assert_eq!(reply.unit, build.unit);
    assert_eq!(reply.replica.node, build.replica.node);
    assert_eq!(reply.replica.id, build.replica.id);
    assert_eq!(reply.replica.instance, build.replica.instance);
    assert_eq!(reply.replica.state, NativeReplicaState::Ready);
    Ok(incoming)
}

async fn survivor_exit_during_rebuild(survivor: usize, phase: IdleLoss) {
    let fixture = Fixture::new("sqlite-ra-survivor-copy");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let work = cluster.ledger.placements[0]
        .profile
        .as_ref()
        .unwrap()
        .runtime_root
        .join("deployment/HostingLocalStatefulApp_App1/work");
    let release = work.join("local-copy-state.release");
    let result = peer_idle_catch(Box::pin(async {
        let (reserved, predecessor) = prepare_secondary_restart(&mut cluster).await?;
        let partition = cluster.children[0].launch.partition.clone();
        let writer = cluster.ledger.placements[0].endpoint.clone().unwrap();
        assert!(data_contact(&writer, b"write\n").contains("committed=1"));
        let restart = || command("rejoin", "restart-node", Some(3));
        let completed = cluster.execute(restart()).await?;
        let survivors = cluster.ledger.current_membership()?;
        let pid = cluster.ledger.placements[survivor]
            .profile
            .as_ref()
            .unwrap()
            .app_pid;
        fs::write(work.join("local-copy-state.block"), b"hold copy").map_err(err)?;
        let pending = cluster
            .rebuild_replica("build", &partition, predecessor.clone(), 3)
            .await?;
        assert_eq!(pending["phase"], "building");
        until(&mut cluster, |_| {
            work.join("local-copy-state.held").exists()
        })
        .await;
        let build = cluster.ledger.repair.as_ref().unwrap().build.body.clone();
        assert_eq!(build.replica.node, reserved);
        assert_eq!(build.replica.current_role, NativeReplicaRole::Idle);
        assert_eq!(build.replica.state, NativeReplicaState::InBuild);
        assert!(!work.join("local-copy-state.retired").exists());
        let (held, accepted) = match phase {
            IdleLoss::Copying => (None, None),
            IdleLoss::ReplyHeld => (
                Some(release_idle_copy(&mut cluster, &release, &build).await?),
                None,
            ),
            IdleLoss::ReplyAccepted => {
                let incoming = release_idle_copy(&mut cluster, &release, &build).await?;
                cluster.receive_message(0, incoming).await?;
                let repair = cluster.ledger.repair.as_ref().unwrap();
                assert!(repair.configuration.is_none());
                let ready = repair.build.reply.clone().unwrap();
                assert!(!ready.replica.replication_endpoint.is_empty());
                assert_eq!(cluster.ledger.current_membership()?, survivors);
                (None, Some(ready))
            }
        };

        // Withhold the drop report until after the rebuild has been fenced.
        let mut node = quorum::PausedProcess::pause(cluster.children[survivor].node_pid).await?;
        quorum::PausedProcess::pause(pid).await?.kill()?;
        observe_without_fm_scan(&cluster, |_| crate::restart::group_stopped(pid).unwrap()).await?;
        if phase == IdleLoss::Copying {
            cluster.drive().await;
        } else {
            // Run FM reply/admission processing without another supervisor ownership scan.
            if let Some(incoming) = held {
                assert_eq!(cluster.ledger.result("build"), pending);
                cluster.receive_message(0, incoming).await?;
            }
            cluster.advance_repair().await?;
        }
        let repair = cluster.ledger.repair.as_ref().unwrap();
        assert!(repair.configuration.is_none());
        assert_eq!(repair.build.reply, accepted);
        let expected = accepted
            .as_ref()
            .map_or(&build.replica, |reply| &reply.replica);
        assert_eq!(
            cluster.ledger.placements[2].observed_replica.as_ref(),
            Some(expected)
        );
        assert_eq!(
            &cluster
                .ledger
                .catalog
                .replica(&build.unit.id, &reserved)
                .unwrap()
                .description,
            expected
        );
        let lost = &cluster.ledger.placements[survivor];
        assert!(lost.link_alive && !lost.loss_reported);
        assert_eq!(lost.observed, Observed::Running);
        let unknown = cluster.ledger.result("build");
        assert_eq!(unknown["state"], "unknown", "{unknown}");
        assert_eq!(unknown["incarnation"], pending["incarnation"]);
        assert_eq!(cluster.ledger.current_membership()?, survivors);
        assert!(cluster
            .ledger
            .idle_retry(0, Instant::now() + Duration::from_secs(11))
            .is_none());
        assert_eq!(
            cluster
                .rebuild_replica("build", &partition, predecessor.clone(), 3)
                .await?,
            unknown
        );
        assert!(cluster.cancel_rebuild("cancel", "build").await.is_err());
        assert!(cluster
            .rebuild_replica("retry", &partition, predecessor, 3)
            .await
            .is_err());

        if phase == IdleLoss::Copying && survivor == 1 {
            let incoming = release_idle_copy(&mut cluster, &release, &build).await?;
            cluster.receive_message(0, incoming).await?;
            assert!(!cluster.ledger.placements[survivor].loss_reported);
            assert!(cluster
                .ledger
                .repair
                .as_ref()
                .unwrap()
                .build
                .reply
                .is_none());
            assert_eq!(cluster.ledger.current_membership()?, survivors);
        }
        node.resume()?;
        until(&mut cluster, |c| {
            c.ledger.placements[survivor].loss_reported
        })
        .await;
        assert_eq!(cluster.ledger.result("build"), unknown);
        assert_eq!(cluster.execute(restart()).await?, completed);
        let repair = cluster.ledger.repair.as_ref().unwrap();
        assert!(repair.unknown && repair.configuration.is_none());
        assert_eq!(repair.build.reply, accepted);
        assert_eq!(
            &cluster
                .ledger
                .catalog
                .replica(&build.unit.id, &reserved)
                .unwrap()
                .description,
            expected
        );
        assert_eq!(cluster.ledger.current_membership()?.unit, survivors.unit);
        assert!(cluster.ledger.placements[2].node_down.is_none());
        Ok::<(), String>(())
    }))
    .await;
    let _ = fs::write(&release, b"release copy");
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

#[tokio::test]
async fn sqlite_ra_primary_exit_after_admission_commit_blocks_first_send() {
    survivor_exit_during_admission(0, SurvivorLossPhase::BeforeSend).await;
}

#[tokio::test]
async fn sqlite_ra_secondary_exit_after_admission_commit_blocks_first_send() {
    survivor_exit_during_admission(1, SurvivorLossPhase::BeforeSend).await;
}

#[tokio::test]
async fn sqlite_ra_primary_exit_during_admission_catchup_fences_rebuild() {
    survivor_exit_during_admission(0, SurvivorLossPhase::Catchup).await;
}

#[tokio::test]
async fn sqlite_ra_secondary_exit_during_admission_catchup_fences_rebuild() {
    survivor_exit_during_admission(1, SurvivorLossPhase::Catchup).await;
}

#[tokio::test]
async fn sqlite_ra_primary_exit_during_admission_deactivation_fences_rebuild() {
    survivor_exit_during_admission(0, SurvivorLossPhase::Deactivate).await;
}

#[tokio::test]
async fn sqlite_ra_secondary_exit_during_admission_deactivation_fences_rebuild() {
    survivor_exit_during_admission(1, SurvivorLossPhase::Deactivate).await;
}

#[tokio::test]
async fn sqlite_ra_primary_exit_before_admission_activation_fences_rebuild() {
    survivor_exit_during_admission(0, SurvivorLossPhase::BeforeActivate).await;
}

#[tokio::test]
async fn sqlite_ra_secondary_exit_before_admission_activation_fences_rebuild() {
    survivor_exit_during_admission(1, SurvivorLossPhase::BeforeActivate).await;
}

#[tokio::test]
async fn sqlite_ra_primary_exit_during_admission_activation_fences_rebuild() {
    survivor_exit_during_admission(0, SurvivorLossPhase::Activate).await;
}

#[tokio::test]
async fn sqlite_ra_secondary_exit_during_admission_activation_fences_rebuild() {
    survivor_exit_during_admission(1, SurvivorLossPhase::Activate).await;
}

#[tokio::test]
async fn sqlite_ra_primary_exit_during_admission_final_update_fences_rebuild() {
    survivor_exit_during_admission(0, SurvivorLossPhase::End).await;
}

#[tokio::test]
async fn sqlite_ra_secondary_exit_during_admission_final_update_fences_rebuild() {
    survivor_exit_during_admission(1, SurvivorLossPhase::End).await;
}

#[tokio::test]
async fn sqlite_ra_primary_exit_before_admission_reply_acceptance_fences_rebuild() {
    survivor_exit_during_admission(0, SurvivorLossPhase::Reply).await;
}

#[tokio::test]
async fn sqlite_ra_secondary_exit_before_admission_reply_acceptance_fences_rebuild() {
    survivor_exit_during_admission(1, SurvivorLossPhase::Reply).await;
}

#[derive(Clone, Copy, PartialEq)]
enum SurvivorLossPhase {
    BeforeSend,
    Catchup,
    Deactivate,
    BeforeActivate,
    Activate,
    End,
    Reply,
}

impl SurvivorLossPhase {
    fn at_barrier(self, status: &Value, expected: &Value) -> bool {
        let local = |i: usize| &status["nodes"][i]["retained_work"]["local_replica"];
        let at = |i, stage: &str| {
            let config = &local(i)["configuration"];
            config["stage"] == stage && config["request"] == *expected
        };
        let idle = || {
            local(2)["open"] == true
                && local(2)["replica"]["current_role"] == json!(NativeReplicaRole::Idle)
        };
        match self {
            Self::BeforeSend => unreachable!(),
            Self::Catchup => at(0, "Catchup"),
            Self::Deactivate => at(0, "Deactivate") && idle(),
            Self::BeforeActivate => at(0, "Activate") && at(1, "Complete") && idle(),
            Self::Activate => at(0, "Activate") && at(1, "Complete") && at(2, "Secondary"),
            Self::End => at(0, "End") && at(1, "Complete") && at(2, "Complete"),
            Self::Reply => (0..3).all(|i| at(i, "Complete")),
        }
    }
}

async fn survivor_exit_during_admission(survivor: usize, phase: SurvivorLossPhase) {
    let fixture = Fixture::new("sqlite-ra-admission-survivor");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let mut release = None;
    let result = peer_idle_catch(Box::pin(async {
        let (reserved, predecessor) = prepare_secondary_restart(&mut cluster).await?;
        let partition = cluster.children[0].launch.partition.clone();
        let restart = || command("rejoin", "restart-node", Some(3));
        let completed_restart = cluster.execute(restart()).await?;
        let previous = cluster.ledger.current_membership()?;
        cluster
            .rebuild_replica("build", &partition, predecessor.clone(), 3)
            .await?;
        let incoming =
            hold_peer_loss_incoming(&mut cluster, 0, "AddReplicaReply", Duration::from_secs(15))
                .await?;
        cluster.receive_message(0, incoming).await?;
        let ready = cluster
            .ledger
            .repair
            .as_ref()
            .unwrap()
            .build
            .reply
            .clone()
            .unwrap();
        assert_eq!(ready.replica.node, reserved);
        let mut secondary = None;
        let mut destination = None;
        let mut held_reply = None;
        match phase {
            SurvivorLossPhase::BeforeSend => {
                cluster.manager.interrupt_before_send();
                assert_eq!(
                    cluster.advance_repair().await.unwrap_err(),
                    "interrupted after commit before send"
                );
                assert!(cluster.manager.check_update_admission().is_err());
            }
            SurvivorLossPhase::Catchup | SurvivorLossPhase::Activate | SurvivorLossPhase::End => {
                let (owner, barrier) = match phase {
                    SurvivorLossPhase::Catchup => (0, "local-catchup"),
                    SurvivorLossPhase::Activate => (2, "local-secondary-role"),
                    SurvivorLossPhase::End => (0, "local-current-configuration"),
                    _ => unreachable!(),
                };
                let work = cluster.ledger.placements[owner]
                    .profile
                    .as_ref()
                    .unwrap()
                    .runtime_root
                    .join("deployment/HostingLocalStatefulApp_App1/work");
                fs::write(work.join(format!("{barrier}.block")), b"hold admission").map_err(err)?;
                release = Some(work.join(format!("{barrier}.release")));
                cluster.advance_repair().await?;
            }
            SurvivorLossPhase::Deactivate => {
                secondary = Some(quorum::PausedProcess::pause(cluster.children[1].node_pid).await?);
                cluster.advance_repair().await?;
            }
            SurvivorLossPhase::BeforeActivate => {
                destination =
                    Some(quorum::PausedProcess::pause(cluster.children[2].node_pid).await?);
                cluster.advance_repair().await?;
            }
            SurvivorLossPhase::Reply => {
                cluster.advance_repair().await?;
                held_reply = Some(
                    hold_peer_loss_incoming(
                        &mut cluster,
                        0,
                        "DoReconfigurationReply",
                        Duration::from_secs(15),
                    )
                    .await?,
                );
            }
        }
        let admission = cluster
            .ledger
            .repair
            .as_ref()
            .unwrap()
            .configuration
            .as_ref()
            .unwrap()
            .body
            .clone();
        let committed = cluster.ledger.current_membership()?;
        assert_eq!(committed, admission.configuration);
        assert_eq!(committed.unit.previous, previous.unit.current);
        assert_eq!(
            committed.unit.current.configuration,
            previous.unit.current.configuration + 1
        );
        let expected = serde_json::to_value(&committed).map_err(err)?;
        let at_barrier = |c: &Cluster| {
            let status = c.status();
            let replica = &status["nodes"][2]["retained_work"]["local_replica"]["replica"];
            replica["id"] == ready.replica.id
                && replica["instance"] == ready.replica.instance
                && release
                    .as_ref()
                    .is_none_or(|path| path.with_extension("held").exists())
                && phase.at_barrier(&status, &expected)
        };
        if phase != SurvivorLossPhase::BeforeSend {
            observe_without_fm_scan(&cluster, at_barrier).await?;
        }

        let pid = cluster.ledger.placements[survivor]
            .profile
            .as_ref()
            .unwrap()
            .app_pid;
        let mut node = match secondary.take_if(|_| survivor == 1) {
            Some(paused) => paused,
            None => quorum::PausedProcess::pause(cluster.children[survivor].node_pid).await?,
        };
        quorum::PausedProcess::pause(pid).await?.kill()?;
        observe_without_fm_scan(&cluster, |_| crate::restart::group_stopped(pid).unwrap()).await?;
        if let Some(incoming) = held_reply {
            // Deliver the exact success before another supervisor scan or Node drop report.
            let (reply, owner) = decode_do_reconfiguration_reply(&incoming.message).map_err(err)?;
            assert_eq!(owner, Owner::Fm);
            assert_eq!(reply, completed(&admission));
            assert!(!cluster.ledger.repair.as_ref().unwrap().unknown);
            cluster.receive_message(0, incoming).await?;
            assert!(!cluster.ledger.configuration_view().ready);
        } else {
            until(&mut cluster, |c| c.manager.check_update_admission().is_ok()).await;
        }
        let lost = &cluster.ledger.placements[survivor];
        assert!(lost.link_alive && !lost.loss_reported);
        assert_eq!(lost.observed, Observed::Running);
        let unknown = cluster.ledger.result("build");
        assert_eq!(unknown["state"], "unknown", "{unknown}");
        assert_eq!(cluster.ledger.configuration_status()["state"], "unknown");
        assert!(cluster
            .ledger
            .configuration_retry(Instant::now() + Duration::from_secs(11))
            .is_none());
        cluster
            .ledger
            .configuration_reply(0, completed(&admission))?;
        assert_eq!(cluster.ledger.current_membership()?, committed);
        let repair = cluster.ledger.repair.as_ref().unwrap();
        assert_eq!(repair.build.reply.as_ref(), Some(&ready));
        assert!(repair.configuration.as_ref().unwrap().reply.is_none());
        assert_eq!(
            cluster.ledger.placements[2].observed_replica.as_ref(),
            Some(&ready.replica)
        );
        assert!(cluster.ledger.placements[2].restart_inventory.is_some());
        assert_eq!(
            cluster
                .rebuild_replica("build", &partition, predecessor, 3)
                .await?,
            unknown
        );
        assert!(cluster.cancel_rebuild("cancel", "build").await.is_err());
        if phase != SurvivorLossPhase::BeforeSend {
            assert!(at_barrier(&cluster));
        }
        if let Some(mut secondary) = secondary {
            // Let the Secondary commit deactivation while the Primary Node is paused.
            secondary.resume()?;
            observe_without_fm_scan(&cluster, |c| {
                let status = c.status();
                let config = &status["nodes"][1]["retained_work"]["local_replica"]["configuration"];
                config["stage"] == "Deactivated" && config["request"] == expected
            })
            .await?;
        }
        if let Some(mut destination) = destination {
            destination.resume()?;
        }
        if let Some(path) = &release {
            if survivor == 1 || phase == SurvivorLossPhase::Activate {
                fs::write(path, b"finish admission").map_err(err)?;
            }
            if survivor == 1 && phase == SurvivorLossPhase::Catchup {
                observe_without_fm_scan(&cluster, |_| !path.with_extension("held").exists())
                    .await?;
            }
        }
        if matches!(
            phase,
            SurvivorLossPhase::BeforeActivate | SurvivorLossPhase::Activate
        ) {
            observe_without_fm_scan(&cluster, |c| {
                let status = c.status();
                let config = &status["nodes"][2]["retained_work"]["local_replica"]["configuration"];
                config["stage"] == "Complete" && config["request"] == expected
            })
            .await?;
        }
        if survivor == 1
            && matches!(
                phase,
                SurvivorLossPhase::BeforeActivate
                    | SurvivorLossPhase::Activate
                    | SurvivorLossPhase::End
            )
        {
            // Both peers can finish activation even though the original Secondary app exited.
            let late = hold_peer_loss_incoming(
                &mut cluster,
                0,
                "DoReconfigurationReply",
                Duration::from_secs(15),
            )
            .await?;
            assert_eq!(
                decode_do_reconfiguration_reply(&late.message)
                    .map_err(err)?
                    .0,
                completed(&admission)
            );
            cluster.receive_message(0, late).await?;
            assert_eq!(cluster.ledger.result("build"), unknown);
            assert_eq!(cluster.ledger.current_membership()?, committed);
            assert_eq!(
                cluster.ledger.placements[2].observed_replica.as_ref(),
                Some(&ready.replica)
            );
        }
        node.resume()?;
        until(&mut cluster, |c| {
            c.ledger.placements[survivor].loss_reported
        })
        .await;
        assert_eq!(cluster.ledger.result("build"), unknown);
        assert_eq!(cluster.execute(restart()).await?, completed_restart);
        assert_eq!(cluster.ledger.current_membership()?.unit, committed.unit);
        assert!(!cluster.ledger.repair_view().ready);
        assert!(cluster.ledger.placements[2].node_down.is_none());
        Ok::<(), String>(())
    }))
    .await;
    if let Some(path) = release {
        let _ = fs::write(path, b"release admission");
    }
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

#[tokio::test]
async fn sqlite_ra_lost_idle_requires_primary_removal_before_another_copy() {
    lost_rebuild_idle(IdleLoss::Copying).await;
}

#[tokio::test]
async fn sqlite_ra_lost_ready_idle_rejects_the_delayed_build_reply() {
    lost_rebuild_idle(IdleLoss::ReplyHeld).await;
}

#[tokio::test]
async fn sqlite_ra_lost_ready_idle_before_admission_removes_the_accepted_build() {
    lost_rebuild_idle(IdleLoss::ReplyAccepted).await;
}

#[derive(PartialEq)]
enum IdleLoss {
    Copying,
    ReplyHeld,
    ReplyAccepted,
}

async fn lost_rebuild_idle(phase: IdleLoss) {
    let copy_complete = phase != IdleLoss::Copying;
    let accepted = phase == IdleLoss::ReplyAccepted;
    let fixture = Fixture::new("sqlite-ra-lost-copy");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let mut release = None;
    let result = peer_idle_catch(Box::pin(async {
        let partition = cluster.children[0].launch.partition.clone();
        let budget = Duration::from_secs(30);
        cluster.create_partition("create", &partition, 1).await?;
        cluster.wait_operation("create", budget).await?;
        let writer = cluster.ledger.placements[0].endpoint.clone().unwrap();
        until(&mut cluster, |_| {
            data_contact(&writer, b"read\n").starts_with("OK ")
        })
        .await;
        assert!(data_contact(&writer, b"write\n").contains("committed=1"));
        let original = replica_ref(&cluster.ledger, 2);
        cluster.kill_node("kill", 3).await?;
        cluster.node_down(3).await?;
        cluster
            .reconfigure_partition("remove", &partition, original.clone())
            .await?;
        cluster.wait_operation("remove", budget).await?;
        let survivors = cluster.ledger.current_membership()?;
        cluster.prepare_ra_restart(3).await?;
        cluster.restart_node_infrastructure(3).await?;
        let work = cluster.ledger.placements[0]
            .profile
            .as_ref()
            .unwrap()
            .runtime_root
            .join("deployment/HostingLocalStatefulApp_App1/work");
        if !copy_complete {
            fs::write(work.join("local-copy-state.block"), b"hold copy").map_err(err)?;
            release = Some(work.join("local-copy-state.release"));
        }
        cluster
            .rebuild_replica("build", &partition, original.clone(), 3)
            .await?;
        let idle = replica_ref(&cluster.ledger, 2);
        let build = cluster.ledger.repair.as_ref().unwrap().build.body.clone();
        let held = if copy_complete {
            let incoming =
                hold_peer_loss_incoming(&mut cluster, 0, "AddReplicaReply", budget).await?;
            let (ready, _) = decode_add_replica_reply(&incoming.message).map_err(err)?;
            assert_eq!(ready.error, 0);
            assert_eq!(ready.unit, survivors.unit);
            assert_eq!(ready.replica.state, NativeReplicaState::Ready);
            assert_eq!(ready.replica.node, build.replica.node);
            assert_eq!(ready.replica.instance, idle.incarnation);
            observe_without_fm_scan(&cluster, |c| {
                let status = c.status();
                let copy = &status["nodes"][2]["retained_work"]["app_observation"]["idle_data"]
                    ["provider"];
                copy["last"] == 1 && copy["copy_in_progress"] == false
            })
            .await?;
            // A live session alone cannot authorize a reply for a retired Idle.
            for case in 0..4 {
                let mut stale = cluster.ledger.clone();
                stale.catalog.edit_replica(
                    &build.unit.id,
                    &build.replica.node,
                    |r| match case {
                        0 => r.description.up = false,
                        1 => r.description.state = NativeReplicaState::Dropped,
                        2 => r.description.instance += 1,
                        _ => r.flags.pending_remove = true,
                    },
                )?;
                assert!(stale
                    .idle_retry(0, Instant::now() + Duration::from_secs(11))
                    .is_none());
                stale.idle_reply(0, ready.clone())?;
                assert_eq!(stale.repair_status()["built"], false, "case {case}");
            }
            let delayed = if accepted {
                cluster.receive_message(0, incoming).await?;
                let repair = cluster.ledger.repair.as_ref().unwrap();
                assert_eq!(repair.build.reply.as_ref(), Some(&ready));
                assert!(repair.configuration.is_none());
                assert_eq!(cluster.ledger.current_membership()?, survivors);
                let mut stale = cluster.ledger.clone();
                stale
                    .catalog
                    .edit_replica(&build.unit.id, &build.replica.node, |r| {
                        r.description.replication_endpoint.clear();
                    })?;
                assert!(stale.start_repair_configuration(Instant::now())?.is_none());
                assert_eq!(stale.current_membership()?, survivors);
                let mut admitting = cluster.ledger.clone();
                assert!(admitting
                    .start_repair_configuration(Instant::now())?
                    .is_some());
                admitting.record_node_down(2, proof(&admitting, 2))?;
                assert!(admitting.cancel_repair_build(Instant::now()).is_err());
                None
            } else {
                Some(incoming)
            };
            Some((delayed, ready))
        } else {
            until(&mut cluster, |_| {
                work.join("local-copy-state.held").exists()
            })
            .await;
            None
        };
        assert!(cluster.cancel_rebuild("live", "build").await.is_err());
        cluster.kill_node("kill-idle", 3).await?;
        cluster.node_down(3).await?;
        let late = if let Some((incoming, ready)) = held {
            if let Some(incoming) = incoming {
                cluster.receive_message(0, incoming).await?;
            }
            assert_eq!(cluster.ledger.repair_status()["built"], accepted);
            if accepted {
                assert_eq!(
                    cluster
                        .ledger
                        .node_failures
                        .last()
                        .unwrap()
                        .body
                        .as_ref()
                        .unwrap()
                        .replica,
                    ready.replica
                );
            }
            let record = cluster
                .ledger
                .catalog
                .replica(&build.unit.id, &build.replica.node)
                .unwrap();
            assert_eq!(record.description, dropped_replica(&build.replica));
            assert!(record.flags.pending_remove);
            ready
        } else {
            let mut replica = build.replica.clone();
            replica.state = NativeReplicaState::Ready;
            replica.replication_endpoint = "127.0.0.1:23460".into();
            AddReplicaReply {
                unit: build.unit.clone(),
                replica,
                error: 0,
            }
        };
        assert_eq!(cluster.ledger.current_membership()?, survivors);
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        assert!(cluster
            .rebuild_replica("early", &partition, idle.clone(), 3)
            .await
            .is_err());
        let mut missing = cluster.ledger.clone();
        missing.placements[1].link_alive = false;
        assert!(missing.cancel_repair_build(Instant::now()).is_err());
        assert!(cluster
            .ledger
            .idle_retry(0, Instant::now() + Duration::from_secs(11))
            .is_none());
        let cancelling = cluster.cancel_rebuild("cancel", "build").await?;
        assert_eq!(cancelling["state"], "pending");
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        let mut retry_at = Instant::now();
        if !copy_complete {
            // The first RAP remove can only cancel the running provider stream.
            observe_without_fm_scan(&cluster, |_| work.join("local-copy-state.retired").exists())
                .await?;
            retry_at += Duration::from_secs(11);
            let retry = cluster
                .ledger
                .idle_removal_retry(0, retry_at)
                .ok_or("missing remove after copy cancellation")?;
            assert_eq!(retry, build);
            cluster.send_idle_removal(&retry).await?;
            assert_eq!(
                fs::read_to_string(work.join("local-copy-state.retired")).map_err(err)?,
                "cancelled"
            );
        }
        let incoming =
            hold_peer_loss_incoming(&mut cluster, 0, "RemoveReplicaReply", budget).await?;
        let (removed, _) = decode_remove_replica_reply(&incoming.message).map_err(err)?;
        if copy_complete {
            assert_eq!(
                removed.replica.replication_endpoint,
                late.replica.replication_endpoint
            );
        }
        let mut foreign = removed.clone();
        foreign.replica.node.instance += 1;
        cluster.ledger.idle_removal_reply(0, foreign)?;
        let mut stale = removed.clone();
        stale.replica.instance -= 1;
        cluster.ledger.idle_removal_reply(0, stale)?;
        cluster.ledger.idle_removal_reply(1, removed.clone())?;
        let mut failed = removed.clone();
        failed.error = -1;
        cluster.ledger.idle_removal_reply(0, failed)?;
        cluster.ledger.idle_reply(0, late.clone())?;
        assert_eq!(cluster.ledger.repair_status()["built"], accepted);
        assert_eq!(cluster.ledger.repair_status()["pending_remove"], true);
        assert_eq!(cluster.cancel_rebuild("cancel", "build").await?, cancelling);
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        let retry = cluster
            .ledger
            .idle_removal_retry(0, retry_at + Duration::from_secs(11))
            .ok_or("missing pending Idle removal retry")?;
        let mut expected = build.clone();
        if accepted {
            expected.replica = late.replica.clone();
        }
        assert_eq!(retry, expected);
        cluster.send_idle_removal(&retry).await?;
        let incoming =
            hold_peer_loss_incoming(&mut cluster, 0, "RemoveReplicaReply", budget).await?;
        let (echoed, _) = decode_remove_replica_reply(&incoming.message).map_err(err)?;
        assert_eq!(echoed.replica, retry.replica);
        assert_ne!(echoed, removed);
        cluster.receive_message(0, incoming).await?;
        let cancelled = cluster.wait_operation("cancel", budget).await?;
        assert_eq!(cancelled["state"], "complete");
        assert_eq!(cluster.ledger.result("build")["state"], "cancelled");
        let mut unproved = cluster.ledger.clone();
        unproved.repair_history.pop();
        assert!(unproved.configured_restart_predecessor(2).is_err());
        if !copy_complete {
            fs::remove_file(work.join("local-copy-state.block")).map_err(err)?;
        }
        assert_eq!(cluster.ledger.current_membership()?, survivors);
        assert!(data_contact(&writer, b"write 2\n").contains("committed=2"));
        let model = cluster.prepare_ra_restart(3).await?;
        let (slot, deleted) = model.inspect_volatile_tombstone().map_err(err)?.unwrap();
        assert!(!deleted);
        assert_eq!(slot.replica.id, idle.replica);
        assert_eq!(slot.unit, survivors.unit);
        cluster.restart_node_infrastructure(3).await?;
        assert_eq!(cluster.ledger.current_membership()?, survivors);
        assert!(cluster
            .rebuild_replica("stale", &partition, original, 3)
            .await
            .is_err());
        cluster
            .rebuild_replica("again", &partition, idle, 3)
            .await?;
        cluster.ledger.idle_reply(0, late)?;
        assert_eq!(cluster.ledger.repair_status()["built"], false);
        cluster.wait_operation("again", budget).await?;
        assert_eq!(cluster.cancel_rebuild("cancel", "build").await?, cancelled);
        assert_eq!(cluster.ledger.current_membership()?.replicas.0.len(), 3);
        until(&mut cluster, |c| {
            c.status()["nodes"][2]["retained_work"]["app_observation"]["idle_data"]["provider"]
                ["last"]
                == 2
        })
        .await;
        assert!(data_contact(&writer, b"write 3\n").contains("committed=3"));
        until(&mut cluster, |c| {
            c.status()["nodes"][2]["retained_work"]["app_observation"]["idle_data"]["provider"]
                ["last"]
                == 3
        })
        .await;
        Ok::<(), String>(())
    }))
    .await;
    if let Some(path) = release {
        let _ = fs::write(path, b"release copy");
    }
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

#[tokio::test]
async fn sqlite_ra_lost_admission_replays_completion_without_reviving_the_destination() {
    lost_admission(AdmissionLoss::Reply).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_waits_for_final_primary_configuration() {
    lost_admission(AdmissionLoss::End).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_while_waiting_for_activation() {
    lost_admission(AdmissionLoss::Activate).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_before_activate_keeps_the_idle_epoch() {
    lost_admission(AdmissionLoss::BeforeActivate).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_during_catchup_refreshes_both_quorums() {
    lost_admission(AdmissionLoss::Catchup).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_before_catchup_install_retires_the_unadopted_idle() {
    lost_admission(AdmissionLoss::FailedCatchupInstall).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_late_catchup_install_preserves_the_adopted_session() {
    lost_admission(AdmissionLoss::LateCatchupInstall).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_during_deactivation_waits_for_the_survivor() {
    lost_admission(AdmissionLoss::Deactivate).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_first_delivery_already_has_the_destination_down() {
    lost_admission(AdmissionLoss::FirstDelivery).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_waits_for_idle_cleanup_after_survivor_activation() {
    lost_admission(AdmissionLoss::HeldRemoval).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_retries_failed_idle_cleanup_after_survivor_activation() {
    lost_admission(AdmissionLoss::FailedRemoval).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_retries_only_the_failed_final_update_after_idle_cleanup() {
    lost_admission(AdmissionLoss::FailedFinalUpdate).await;
}

#[tokio::test]
async fn sqlite_ra_lost_admission_replays_down_reply_without_runtime_or_survivor_work() {
    lost_admission(AdmissionLoss::DownReply).await;
}

#[tokio::test]
async fn sqlite_ra_lost_removal_reply_blocks_rejoin_until_fm_accepts_replay() {
    lost_admission(AdmissionLoss::RemovalReply).await;
}

#[tokio::test]
async fn sqlite_ra_survivor_loss_fences_an_in_flight_removal_replay() {
    lost_admission(AdmissionLoss::SurvivorLoss).await;
}

#[derive(Clone, Copy, PartialEq)]
enum AdmissionLoss {
    FirstDelivery,
    HeldRemoval,
    FailedRemoval,
    FailedFinalUpdate,
    DownReply,
    RemovalReply,
    SurvivorLoss,
    FailedCatchupInstall,
    LateCatchupInstall,
    Catchup,
    Deactivate,
    BeforeActivate,
    Activate,
    End,
    Reply,
}

async fn lost_admission(phase: AdmissionLoss) {
    let activation_pending = !matches!(phase, AdmissionLoss::End | AdmissionLoss::Reply);
    let hold_cleanup = matches!(
        phase,
        AdmissionLoss::HeldRemoval
            | AdmissionLoss::FailedRemoval
            | AdmissionLoss::FailedFinalUpdate
            | AdmissionLoss::DownReply
    );
    let installing = matches!(
        phase,
        AdmissionLoss::FailedCatchupInstall | AdmissionLoss::LateCatchupInstall
    );
    let fixture = Fixture::new("sqlite-ra-lost-admission");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let mut release = None;
    let mut cleanup_work = None;
    let result = peer_idle_catch(Box::pin(async {
        let partition = cluster.children[0].launch.partition.clone();
        let budget = Duration::from_secs(30);
        cluster.create_partition("create", &partition, 1).await?;
        cluster.wait_operation("create", budget).await?;
        let writer = cluster.ledger.placements[0].endpoint.clone().unwrap();
        until(&mut cluster, |_| {
            data_contact(&writer, b"read\n").starts_with("OK ")
        })
        .await;
        assert!(data_contact(&writer, b"write\n").contains("committed=1"));
        let original = replica_ref(&cluster.ledger, 2);
        cluster.kill_node("kill", 3).await?;
        cluster.node_down(3).await?;
        cluster
            .reconfigure_partition("remove", &partition, original.clone())
            .await?;
        cluster.wait_operation("remove", budget).await?;
        let base = cluster.ledger.current_membership()?;
        cluster.prepare_ra_restart(3).await?;
        cluster.restart_node_infrastructure(3).await?;
        cluster
            .rebuild_replica("build", &partition, original.clone(), 3)
            .await?;
        let mut paused = None;
        let held = if matches!(
            phase,
            AdmissionLoss::FirstDelivery
                | AdmissionLoss::RemovalReply
                | AdmissionLoss::SurvivorLoss
        ) || hold_cleanup
        {
            let built = hold_peer_loss_incoming(&mut cluster, 0, "AddReplicaReply", budget).await?;
            cluster.receive_message(0, built).await?;
            // Commit the FM admission but lose its first outbound message.
            cluster
                .manager
                .update(
                    |ledger| ledger.start_repair_configuration(Instant::now()),
                    |_, _, _| Ok(vec![]),
                )
                .await?
                .ok_or("missing first admission")?;
            None
        } else if matches!(
            phase,
            AdmissionLoss::Deactivate | AdmissionLoss::BeforeActivate
        ) {
            let built = hold_peer_loss_incoming(&mut cluster, 0, "AddReplicaReply", budget).await?;
            let (index, stage) = if phase == AdmissionLoss::Deactivate {
                (1, "Deactivate")
            } else {
                (2, "Activate")
            };
            paused = Some(quorum::PausedProcess::pause(cluster.children[index].node_pid).await?);
            cluster.receive_message(0, built).await?;
            until(&mut cluster, |c| {
                c.status()["nodes"][0]["retained_work"]["local_replica"]["configuration"]["stage"]
                    == stage
            })
            .await;
            None
        } else if phase != AdmissionLoss::Reply {
            let built = hold_peer_loss_incoming(&mut cluster, 0, "AddReplicaReply", budget).await?;
            let (owner, barrier, stage) = match phase {
                AdmissionLoss::FailedCatchupInstall | AdmissionLoss::LateCatchupInstall => {
                    (0, "local-catchup-install", "Catchup")
                }
                AdmissionLoss::Catchup => (0, "local-catchup", "Catchup"),
                AdmissionLoss::Activate => (2, "local-secondary-role", "Activate"),
                AdmissionLoss::End => (0, "local-current-configuration", "End"),
                _ => unreachable!(),
            };
            let work = cluster.ledger.placements[owner]
                .profile
                .as_ref()
                .unwrap()
                .runtime_root
                .join("deployment/HostingLocalStatefulApp_App1/work");
            fs::write(work.join(format!("{barrier}.block")), b"hold admission").map_err(err)?;
            if installing || phase == AdmissionLoss::Catchup {
                fs::write(work.join("local-catchup.track-removal"), b"observe cleanup")
                    .map_err(err)?;
            }
            if phase == AdmissionLoss::FailedCatchupInstall {
                fs::write(
                    work.join("local-catchup-install.fail"),
                    b"fail before adoption",
                )
                .map_err(err)?;
            }
            release = Some(work.join(format!("{barrier}.release")));
            cluster.receive_message(0, built).await?;
            until(&mut cluster, |c| {
                work.join(format!("{barrier}.held")).exists()
                    && c.status()["nodes"][0]["retained_work"]["local_replica"]["configuration"]
                        ["stage"]
                        == stage
            })
            .await;
            None
        } else {
            Some(hold_peer_loss_incoming(&mut cluster, 0, "DoReconfigurationReply", budget).await?)
        };
        let admission = cluster
            .ledger
            .repair
            .as_ref()
            .unwrap()
            .configuration
            .as_ref()
            .unwrap()
            .body
            .clone();
        assert_eq!(admission.configuration.unit.previous, base.unit.current);
        let lost = replica_ref(&cluster.ledger, 2);
        let failed = cluster.children[2].launch.node.clone();
        cluster.kill_node("kill-admitting", 3).await?;
        if phase == AdmissionLoss::BeforeActivate {
            paused.take().unwrap().reaped();
        }
        let pending_fence = if phase == AdmissionLoss::Deactivate {
            // FM has recorded NodeDown when the survivor is asked to fence
            // the route. Its process cannot return the receipt until resumed.
            let survivor = &cluster.children[1].launch;
            let slot = survivor
                .peers
                .iter()
                .position(|p| p.node == failed)
                .unwrap();
            let name = format!("peer-down-{slot}-{}", failed.instance);
            let request = survivor.directory.join(format!("{name}.json"));
            let survivor_fence = survivor.directory.join(format!("{name}-ready.json"));
            // Stop after sending the fence, before polling the receipt can
            // drive FM I/O. Cancelling an in-flight scan retires live links.
            let (reached, waiting) = tokio::sync::oneshot::channel();
            let (_release, resume) = tokio::sync::oneshot::channel();
            cluster.manager.hosting_pause = Some(manager::HostingPause {
                gate: HostingGate::FencePeer(1),
                reached,
                resume,
            });
            tokio::select! {
                result = cluster.node_down(3) => panic!("expected pending route fence: {result:?}"),
                result = waiting => result.map_err(err)?,
            }
            assert!(request.exists() && !survivor_fence.exists());
            assert!(!cluster.manager.progressing_io);
            Some(survivor_fence)
        } else {
            cluster.node_down(3).await?;
            None
        };
        assert!(cluster.cancel_rebuild("cancel", "build").await.is_err());
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        assert!(cluster
            .reconfigure_partition("early", &partition, lost.clone())
            .await
            .is_err());
        let record = cluster
            .ledger
            .catalog
            .replica(&base.unit.id, &failed)
            .unwrap();
        assert!(!record.description.up && record.flags.pending_remove);
        assert_eq!(record.description.state, NativeReplicaState::Dropped);
        let mut down_request = admission.clone();
        let target = down_request
            .configuration
            .replicas
            .0
            .iter_mut()
            .find(|r| r.node == failed)
            .unwrap();
        target.up = false;
        target.state = NativeReplicaState::Dropped;
        let mut now = Instant::now() + Duration::from_secs(11);
        let held = match held {
            Some(held) => held,
            None => {
                assert!(cluster
                    .ledger
                    .repair
                    .as_ref()
                    .unwrap()
                    .configuration
                    .as_ref()
                    .unwrap()
                    .reply
                    .is_none());
                if activation_pending {
                    let retry = cluster
                        .ledger
                        .configuration_retry(now)
                        .ok_or("missing admission update")?;
                    assert_eq!(retry, down_request);
                    if hold_cleanup {
                        let work = cluster.ledger.placements[0]
                            .profile
                            .as_ref()
                            .unwrap()
                            .runtime_root
                            .join("deployment/HostingLocalStatefulApp_App1/work");
                        fs::write(work.join("local-idle-removal.block"), b"hold cleanup")
                            .map_err(err)?;
                        fs::write(
                            work.join("local-current-configuration.block"),
                            b"hold final update",
                        )
                        .map_err(err)?;
                        fs::write(work.join("local-catchup.track-removal"), b"observe cleanup")
                            .map_err(err)?;
                        cleanup_work = Some(work);
                    }
                    cluster.send_configuration(&retry).await?;
                    if let Some(work) = &cleanup_work {
                        held_admission_cleanup(&mut cluster, work, &retry, &lost, phase).await?;
                    }
                    if phase == AdmissionLoss::FirstDelivery {
                        cluster.send_configuration(&admission).await?;
                    }
                    if installing || pending_fence.is_some() {
                        let stage = if installing { "Catchup" } else { "Deactivate" };
                        let expected = serde_json::to_value(&retry.configuration).map_err(err)?;
                        observe_without_fm_scan(&cluster, |c| {
                            let status = c.status();
                            let config = &status["nodes"][0]["retained_work"]["local_replica"]
                                ["configuration"];
                            config["stage"] == stage && config["request"] == expected
                        })
                        .await?;
                    }
                    if installing {
                        let release = release.as_ref().unwrap();
                        assert!(!release.with_file_name("local-catchup.removed").exists());
                        fs::remove_file(release.with_extension("block")).map_err(err)?;
                        fs::write(release, b"finish first installation").map_err(err)?;
                    }
                    if let Some(ready) = pending_fence {
                        paused.as_mut().unwrap().resume()?;
                        observe_without_fm_scan(&cluster, |_| ready.exists()).await?;
                        assert_eq!(cluster.node_down(3).await?["duplicate"], true);
                    }
                    if phase == AdmissionLoss::Catchup {
                        let release = release.as_ref().unwrap();
                        let refreshed = release.with_file_name("local-catchup.refreshed");
                        let expected = serde_json::to_value(&retry.configuration).map_err(err)?;
                        let survivor = replica_ref(&cluster.ledger, 1).replica;
                        let voters = serde_json::json!({
                            "current": [2, [survivor]], "previous": [2, [survivor]]
                        });
                        observe_without_fm_scan(&cluster, |c| {
                            let status = c.status();
                            let config = &status["nodes"][0]["retained_work"]["local_replica"]
                                ["configuration"];
                            config["stage"] == "Catchup"
                                && config["request"] == expected
                                && fs::read(&refreshed)
                                    .ok()
                                    .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                                    .as_ref()
                                    == Some(&voters)
                        })
                        .await?;
                        fs::remove_file(release.with_file_name("local-catchup.block"))
                            .map_err(err)?;
                        fs::write(release, b"finish catch-up").map_err(err)?;
                    }
                } else {
                    fs::write(release.as_ref().unwrap(), b"finish admission").map_err(err)?;
                }
                hold_peer_loss_incoming(&mut cluster, 0, "DoReconfigurationReply", budget).await?
            }
        };
        if installing || phase == AdmissionLoss::Catchup {
            let removed = release
                .as_ref()
                .unwrap()
                .with_file_name("local-catchup.removed");
            assert_eq!(
                removed
                    .with_file_name("local-catchup-install.installed")
                    .exists(),
                phase == AdmissionLoss::LateCatchupInstall
            );
            if phase == AdmissionLoss::FailedCatchupInstall {
                assert_eq!(
                    fs::read_to_string(removed).expect("unadopted Idle removal callback"),
                    lost.replica.to_string()
                );
            } else {
                assert!(!removed.exists());
            }
        }
        let (completed, _) = decode_do_reconfiguration_reply(&held.message).map_err(err)?;
        assert_eq!(
            completed.unit.current.configuration,
            base.unit.current.configuration + 1
        );
        let target = completed
            .replicas
            .0
            .iter()
            .find(|r| r.node == failed)
            .unwrap();
        assert_eq!(target.up, !activation_pending);
        if activation_pending {
            assert_eq!(target.state, NativeReplicaState::Dropped);
        }
        for case in 0..4 {
            let mut missing = cluster.ledger.clone();
            match case {
                0 => missing.placements[1].link_alive = false,
                1 => missing.placements[1].incarnation += 1,
                2 => missing.placements[2].node_down = None,
                _ => missing
                    .catalog
                    .edit_replica(&base.unit.id, &failed, |r| r.flags.pending_remove = false)?,
            }
            assert!(missing
                .configuration_retry(now + Duration::from_secs(11))
                .is_none());
            missing.configuration_reply(0, completed.clone())?;
            assert!(missing
                .repair
                .unwrap()
                .configuration
                .unwrap()
                .reply
                .is_none());
        }
        cluster.ledger.configuration_reply(1, completed.clone())?;
        let mut stale = completed.clone();
        stale
            .replicas
            .0
            .iter_mut()
            .find(|r| r.node == failed)
            .unwrap()
            .instance -= 1;
        cluster.ledger.configuration_reply(0, stale)?;
        let held = if matches!(phase, AdmissionLoss::DownReply | AdmissionLoss::Reply) {
            let committed = if phase == AdmissionLoss::DownReply {
                // The down update already consumed the first FM retry.
                now += Duration::from_secs(11);
                &down_request
            } else {
                &admission
            };
            let expected = serde_json::to_value(&committed.configuration).map_err(err)?;
            observe_without_fm_scan(&cluster, |c| {
                let status = c.status();
                let config = &status["nodes"][0]["retained_work"]["local_replica"]["configuration"];
                config["stage"] == "Complete" && config["request"] == expected
            })
            .await?;
            assert!(cluster
                .ledger
                .repair
                .as_ref()
                .unwrap()
                .configuration
                .as_ref()
                .unwrap()
                .reply
                .is_none());
            assert!(cluster.prepare_ra_restart(3).await.is_err());
            assert!(cluster
                .reconfigure_partition("lost-reply", &partition, lost.clone())
                .await
                .is_err());

            let retry = cluster
                .ledger
                .configuration_retry(now)
                .ok_or("missing admission replay")?;
            assert_eq!(retry, down_request);
            replay_completed_configuration(&mut cluster, held, &retry).await?
        } else {
            held
        };
        cluster.receive_message(0, held).await?;
        until(&mut cluster, |c| {
            c.ledger
                .repair
                .as_ref()
                .unwrap()
                .configuration
                .as_ref()
                .unwrap()
                .reply
                .is_some()
        })
        .await;
        assert_eq!(cluster.ledger.result("build")["state"], "unknown");
        assert_eq!(cluster.ledger.placements[2].observed, Observed::Down);
        let current = cluster.ledger.current_membership()?;
        assert_eq!(current.unit, completed.unit);
        assert_eq!(current.replicas.0.len(), 3);
        let down = current
            .replicas
            .0
            .iter()
            .find(|r| r.node == failed)
            .unwrap();
        assert!(!down.up && down.current_role == NativeReplicaRole::Secondary);
        assert_eq!(down.state, NativeReplicaState::Dropped);
        assert!(cluster
            .ledger
            .configuration_retry(now + Duration::from_secs(11))
            .is_none());
        cluster.ledger.configuration_reply(0, completed.clone())?;
        assert_eq!(cluster.ledger.current_membership()?, current);
        assert!(
            cluster
                .ledger
                .catalog
                .replica(&base.unit.id, &failed)
                .unwrap()
                .flags
                .pending_remove
        );
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        assert!(cluster
            .reconfigure_partition("stale", &partition, original)
            .await
            .is_err());
        cluster
            .reconfigure_partition("remove-again", &partition, lost.clone())
            .await?;
        if matches!(
            phase,
            AdmissionLoss::RemovalReply | AdmissionLoss::SurvivorLoss
        ) {
            let lose_survivor = phase == AdmissionLoss::SurvivorLoss;
            replay_lost_removal(&mut cluster, &completed, &lost, budget, lose_survivor).await?;
            if lose_survivor {
                return Ok(());
            }
        }
        cluster.wait_operation("remove-again", budget).await?;
        let survivors = cluster.ledger.current_membership()?;
        assert!(
            !cluster
                .ledger
                .catalog
                .replica(&base.unit.id, &failed)
                .unwrap()
                .flags
                .pending_remove
        );
        assert_eq!(
            survivors.unit.current.configuration,
            completed.unit.current.configuration + 1
        );
        assert_eq!(
            survivors.unit.current.data_loss,
            base.unit.current.data_loss
        );
        assert_eq!(survivors.replicas.0.len(), 2);
        if activation_pending {
            let mut unproved = cluster.ledger.clone();
            unproved.repair_history.pop();
            assert!(unproved.configured_restart_predecessor(2).is_err());
            let mut stale = cluster.ledger.clone();
            stale
                .repair_history
                .last_mut()
                .unwrap()
                .build
                .reply
                .as_mut()
                .unwrap()
                .replica
                .replication_endpoint
                .clear();
            assert!(stale.configured_restart_predecessor(2).is_err());
        }
        assert!(data_contact(&writer, b"write 2\n").contains("committed=2"));
        let model = cluster.prepare_ra_restart(3).await?;
        let (slot, deleted) = model.inspect_volatile_tombstone().map_err(err)?.unwrap();
        assert_eq!(
            slot.unit,
            match phase {
                AdmissionLoss::FirstDelivery
                | AdmissionLoss::HeldRemoval
                | AdmissionLoss::FailedRemoval
                | AdmissionLoss::FailedFinalUpdate
                | AdmissionLoss::DownReply
                | AdmissionLoss::RemovalReply
                | AdmissionLoss::SurvivorLoss
                | AdmissionLoss::FailedCatchupInstall
                | AdmissionLoss::LateCatchupInstall
                | AdmissionLoss::Catchup
                | AdmissionLoss::Deactivate
                | AdmissionLoss::BeforeActivate => base.unit.clone(),
                AdmissionLoss::Activate => admission.configuration.unit.clone(),
                AdmissionLoss::End | AdmissionLoss::Reply => completed.unit.clone(),
            }
        );
        assert!(!deleted && slot.replica.id == lost.replica);
        let reported = slot.clone();
        cluster.restart_node_infrastructure(3).await?;
        assert_eq!(cluster.ledger.current_membership()?, survivors);
        let retired = cluster
            .ledger
            .catalog
            .replica(&reported.unit.id, &reported.replica.node)
            .unwrap();
        assert_eq!(retired.description, reported.replica);
        assert!(retired.flags.deleted);
        cluster
            .rebuild_replica("again", &partition, lost, 3)
            .await?;
        assert_eq!(
            cluster.ledger.repair.as_ref().unwrap().build.body.unit,
            survivors.unit
        );
        cluster.wait_operation("again", budget).await?;
        assert_eq!(cluster.ledger.result("build")["state"], "unknown");
        assert!(data_contact(&writer, b"write 3\n").contains("committed=3"));
        until(&mut cluster, |c| {
            c.status()["nodes"][2]["retained_work"]["app_observation"]["idle_data"]["provider"]
                ["last"]
                == 3
        })
        .await;
        Ok::<(), String>(())
    }))
    .await;
    if let Some(path) = release {
        let _ = fs::write(path, b"release");
    }
    if let Some(work) = cleanup_work {
        for name in ["local-idle-removal", "local-current-configuration"] {
            let _ = fs::write(work.join(format!("{name}.release")), b"release");
            let _ = fs::write(work.join(format!("{name}-retry.release")), b"release");
        }
    }
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

async fn replay_lost_removal(
    cluster: &mut Cluster,
    admission: &ConfigurationReply,
    lost: &ReplicaRef,
    budget: Duration,
    lose_survivor: bool,
) -> Result<()> {
    let request = cluster.ledger.swap.as_ref().unwrap().body.clone();
    assert_eq!(request.configuration.unit.previous, admission.unit.current);
    let held = hold_peer_loss_incoming(cluster, 0, "DoReconfigurationReply", budget).await?;
    let (removed, owner) = decode_do_reconfiguration_reply(&held.message).map_err(err)?;
    assert_eq!(owner, Owner::Fm);
    assert_eq!(removed.unit.current, request.configuration.unit.current);
    assert_eq!(removed.replicas.0.len(), 2);
    assert!(removed.replicas.0.iter().all(|r| r.id != lost.replica));
    let expected = serde_json::to_value(&request.configuration).map_err(err)?;
    observe_without_fm_scan(cluster, |c| {
        let status = c.status();
        let config = &status["nodes"][0]["retained_work"]["local_replica"]["configuration"];
        config["stage"] == "Complete" && config["request"] == expected
    })
    .await?;

    let pending = |c: &Cluster| {
        assert!(c.ledger.swap.as_ref().unwrap().reply.is_none());
        assert_eq!(c.ledger.result("remove-again")["state"], "pending");
        assert!(
            c.ledger
                .catalog
                .replica(&removed.unit.id, &c.children[2].launch.node)
                .unwrap()
                .flags
                .pending_remove
        );
        assert!(c.ledger.configured_restart_predecessor(2).is_err());
    };
    pending(cluster);
    cluster.ledger.configuration_reply(0, admission.clone())?;
    cluster.ledger.configuration_reply(1, removed.clone())?;
    let mut stale = removed.clone();
    stale
        .replicas
        .0
        .iter_mut()
        .find(|r| r.current_role == NativeReplicaRole::Secondary)
        .unwrap()
        .instance += 1;
    cluster.ledger.configuration_reply(0, stale)?;
    pending(cluster);
    assert!(cluster.prepare_ra_restart(3).await.is_err());
    let now = Instant::now() + Duration::from_secs(11);
    let retry = cluster
        .ledger
        .configuration_retry(now)
        .ok_or("missing removal replay")?;
    assert_eq!(retry, request);
    let replay = replay_completed_configuration(cluster, held, &retry).await?;
    pending(cluster);
    assert!(cluster.prepare_ra_restart(3).await.is_err());
    if lose_survivor {
        // Lose the Secondary's app, not the Node session that reports its drop.
        let pid = cluster.ledger.placements[1]
            .profile
            .as_ref()
            .unwrap()
            .app_pid;
        quorum::PausedProcess::pause(pid).await?.kill()?;
        until(cluster, |c| c.ledger.placements[1].loss_reported).await;
        assert!(cluster.ledger.placements[1].link_alive);
        let dropped = cluster.ledger.current_membership()?;
        assert!(dropped
            .replicas
            .0
            .iter()
            .any(|r| r.node == cluster.children[1].launch.node
                && !r.up
                && r.state == NativeReplicaState::Dropped));
        cluster.receive_message(0, replay).await?;
        cluster.drive().await;
        assert!(cluster.ledger.swap.as_ref().unwrap().reply.is_none());
        assert_eq!(cluster.ledger.current_membership()?, dropped);
        assert_eq!(cluster.ledger.result("remove-again")["state"], "unknown");
        assert!(cluster
            .ledger
            .configuration_retry(now + Duration::from_secs(11))
            .is_none());
        assert!(
            cluster
                .ledger
                .catalog
                .replica(&removed.unit.id, &cluster.children[2].launch.node)
                .unwrap()
                .flags
                .pending_remove
        );
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        return Ok(());
    }
    cluster.receive_message(0, replay).await?;
    assert_eq!(
        cluster.ledger.swap.as_ref().unwrap().reply.as_ref(),
        Some(&removed)
    );
    assert!(cluster
        .ledger
        .configuration_retry(now + Duration::from_secs(11))
        .is_none());
    Ok(())
}

async fn replay_completed_configuration(
    cluster: &mut Cluster,
    lost: wire::Incoming,
    retry: &DoReconfiguration,
) -> Result<wire::Incoming> {
    let original = lost.message.body().clone();
    drop(lost);
    let app_pid = cluster.ledger.placements[0]
        .profile
        .as_ref()
        .unwrap()
        .app_pid;
    let mut app = quorum::PausedProcess::pause(app_pid).await?;
    let mut survivor = quorum::PausedProcess::pause(cluster.children[1].node_pid).await?;
    cluster.send_configuration(retry).await?;
    let replay =
        hold_peer_loss_incoming(cluster, 0, "DoReconfigurationReply", Duration::from_secs(5))
            .await?;
    survivor.resume()?;
    app.resume()?;
    let body = replay.message.body();
    assert!(original.segments().flatten().eq(body.segments().flatten()));
    assert_eq!(
        decode_do_reconfiguration_reply(&replay.message)
            .map_err(err)?
            .1,
        Owner::Fm
    );
    Ok(replay)
}

async fn held_admission_cleanup(
    cluster: &mut Cluster,
    work: &Path,
    retry: &DoReconfiguration,
    lost: &ReplicaRef,
    phase: AdmissionLoss,
) -> Result<()> {
    let removal = work.join("local-idle-removal.held");
    let removed = work.join("local-catchup.removed");
    let final_update = work.join("local-current-configuration.held");
    let expected = serde_json::to_value(&retry.configuration).map_err(err)?;
    let survivors_done = |c: &Cluster| {
        let status = c.status();
        let configuration = |index: usize| {
            &status["nodes"][index]["retained_work"]["local_replica"]["configuration"]
        };
        configuration(0)["stage"] == "End"
            && configuration(0)["request"] == expected
            && configuration(1)["stage"] == "Complete"
            && configuration(1)["request"] == expected
    };
    until(cluster, |c| removal.exists() && survivors_done(c)).await;
    assert_eq!(
        fs::read_to_string(&removal).map_err(err)?,
        lost.replica.to_string()
    );
    assert!(!removed.exists() && !final_update.exists());
    let pending = |cluster: &Cluster| {
        let repair = cluster.ledger.repair.as_ref().unwrap();
        assert!(repair.configuration.as_ref().unwrap().reply.is_none());
        assert_eq!(cluster.ledger.result("build")["state"], "unknown");
        assert!(
            cluster
                .ledger
                .catalog
                .replica(
                    &retry.configuration.unit.id,
                    &cluster.children[2].launch.node
                )
                .unwrap()
                .flags
                .pending_remove
        );
    };
    pending(cluster);
    assert!(cluster.prepare_ra_restart(3).await.is_err());
    let partition = cluster.children[0].launch.partition.clone();
    assert!(cluster
        .reconfigure_partition("while-cleaning", &partition, lost.clone())
        .await
        .is_err());
    let target = retry
        .configuration
        .replicas
        .0
        .iter()
        .find(|r| r.id == lost.replica)
        .unwrap();
    let target = serde_json::to_value(target).map_err(err)?;
    let cleanup_result = |c: &Cluster, result: i64| {
        c.status()["nodes"][0]["retained_work"]["remote_idles"]
            .as_array()
            .is_some_and(|idles| {
                idles.iter().any(|idle| {
                    let cleanup = &idle["removal"];
                    cleanup["replica"] == target
                        && cleanup["fm_owned"] == false
                        && cleanup["result"] == result
                })
            })
    };
    let second = work.join("local-idle-removal-retry.held");
    if phase == AdmissionLoss::FailedRemoval {
        fs::write(removal.with_extension("fail"), b"fail before removal").map_err(err)?;
        fs::write(second.with_extension("block"), b"hold retry").map_err(err)?;
    }
    fs::remove_file(removal.with_extension("block")).map_err(err)?;
    fs::write(removal.with_extension("release"), b"finish cleanup").map_err(err)?;
    if phase == AdmissionLoss::FailedRemoval {
        until(cluster, |c| cleanup_result(c, 0x80004005u32 as i32 as i64)).await;
        assert!(survivors_done(cluster));
        assert!(!removed.exists() && !final_update.exists());
        pending(cluster);
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        assert!(cluster
            .reconfigure_partition("failed-cleanup", &partition, lost.clone())
            .await
            .is_err());
        cluster.send_configuration(retry).await?;
        let expected_id = lost.replica.to_string();
        until(cluster, |_| {
            fs::read_to_string(&second).is_ok_and(|id| id == expected_id)
        })
        .await;
        assert!(survivors_done(cluster));
        assert!(!removed.exists() && !final_update.exists());
        pending(cluster);
        fs::remove_file(second.with_extension("block")).map_err(err)?;
        fs::write(second.with_extension("release"), b"retry cleanup").map_err(err)?;
    }
    until(cluster, |c| final_update.exists() && cleanup_result(c, 0)).await;
    assert_eq!(
        fs::read_to_string(&removed).map_err(err)?,
        lost.replica.to_string()
    );
    pending(cluster);
    assert!(cluster.prepare_ra_restart(3).await.is_err());
    let retried = work.join("local-current-configuration-retry.held");
    if phase == AdmissionLoss::FailedFinalUpdate {
        fs::remove_file(&removed).map_err(err)?;
        fs::write(final_update.with_extension("fail"), b"fail after cleanup").map_err(err)?;
        fs::write(retried.with_extension("block"), b"hold final retry").map_err(err)?;
    }
    fs::remove_file(final_update.with_extension("block")).map_err(err)?;
    fs::write(final_update.with_extension("release"), b"finish admission").map_err(err)?;
    if phase == AdmissionLoss::FailedFinalUpdate {
        until(cluster, |c| {
            c.status()["nodes"][0]["retained_work"]["local_replica"]["configuration"]["error"]
                == 0x80004005u32 as i32 as i64
        })
        .await;
        assert!(survivors_done(cluster) && cleanup_result(cluster, 0));
        pending(cluster);
        assert!(cluster.prepare_ra_restart(3).await.is_err());
        assert!(cluster
            .reconfigure_partition("failed-final", &partition, lost.clone())
            .await
            .is_err());

        let voters = json!([2, [replica_ref(&cluster.ledger, 1).replica]]).to_string();
        assert_eq!(fs::read_to_string(final_update).map_err(err)?, voters);
        cluster.send_configuration(retry).await?;
        until(cluster, |_| {
            fs::read_to_string(&retried).is_ok_and(|body| body == voters)
        })
        .await;
        assert!(!removed.exists());
        assert!(survivors_done(cluster) && cleanup_result(cluster, 0));
        pending(cluster);
        fs::remove_file(retried.with_extension("block")).map_err(err)?;
        fs::write(retried.with_extension("release"), b"finish final retry").map_err(err)?;
    }
    Ok(())
}

#[tokio::test]
async fn sqlite_ra_rejoined_node_can_fail_again_before_explicit_rebuild() {
    for lost in [0, 2] {
        let node = (lost + 1) as u8;
        let fixture = Fixture::new("sqlite-ra-absent");
        let mut config = fixture.config();
        config.profile = ServiceProfile::Stateful {
            target: 3,
            minimum: 2,
        };
        config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
        let mut cluster = Cluster::new(config).unwrap();
        cluster.start_with_ra_store().await.unwrap();
        let result = peer_idle_catch(async {
            let partition = cluster.manager.children[lost].launch.partition.clone();
            cluster.create_partition("create", &partition, 1).await?;
            cluster
                .wait_operation("create", Duration::from_secs(30))
                .await?;
            let predecessor = replica_ref(&cluster.manager.ledger, lost);
            let id = cluster.manager.ledger.current_membership()?.unit.id;
            let original = cluster.status();
            cluster.kill_node("kill", node).await?;
            cluster.node_down(node).await?;
            cluster
                .reconfigure_partition("remove", &partition, predecessor.clone())
                .await?;
            cluster
                .wait_operation("remove", Duration::from_secs(30))
                .await?;
            let survivors = cluster.manager.ledger.current_membership()?;
            let primary = cluster.manager.ledger.primary_index();
            let writer = cluster.manager.ledger.placements[primary]
                .endpoint
                .clone()
                .unwrap();
            let (slot, old_route) = cluster.manager.children[primary]
                .launch
                .peers
                .iter()
                .enumerate()
                .find(|(_, peer)| peer.node == cluster.manager.children[lost].launch.node)
                .unwrap();
            let old_route = old_route.clone();
            until(&mut cluster, |_| {
                data_contact(&writer, b"read\n").starts_with("OK ")
            })
            .await;
            let reported = cluster.prepare_ra_restart(node).await?.local_node().clone();
            let first = cluster
                .execute(command("first", "restart-node", Some(node)))
                .await?;
            assert_eq!(first["node_instance"], reported.instance);
            let mut unused = vec![];
            for (op, write) in [("second", 1), ("third", 2)] {
                let prior = cluster.manager.children[lost].launch.clone();
                unused.push(replica_ref(&cluster.manager.ledger, lost));
                if op == "second" {
                    cluster.kill_node("kill-absent", node).await?;
                } else {
                    cluster.stop_node("stop-absent", node).await?;
                }
                assert!(cluster.refence_ra_restart(node, &prior.node).await.is_err());
                assert!(cluster.prepare_ra_restart(node).await.is_err());
                let down = cluster.node_down_typed(node).await?;
                assert_eq!(
                    down.replica_reconfiguration,
                    crate::status::ReplicaReconfiguration::NotRequired
                );
                assert_eq!(cluster.node_down_typed(node).await?.duplicate, Some(true));
                assert!(cluster
                    .manager
                    .ledger
                    .predecessor_index(&partition, unused.last().unwrap())
                    .is_err());
                assert_eq!(cluster.manager.ledger.current_membership()?, survivors);
                assert_eq!(
                    cluster
                        .execute(command("first", "restart-node", Some(node)))
                        .await?,
                    first
                );
                assert_eq!(cluster.manager.children[lost].launch.node, prior.node);
                if op == "second" {
                    // A valid receipt for the original failure cannot retire the rebound route.
                    let current = std::mem::replace(
                        &mut cluster.manager.children[primary].launch.peers[slot],
                        old_route.clone(),
                    );
                    assert!(cluster.prepare_ra_restart(node).await.is_err());
                    cluster.manager.children[primary].launch.peers[slot] = current;
                }
                let key = crate::model::node_key(&prior.node);
                cluster
                    .manager
                    .ledger
                    .catalog
                    .nodes
                    .get_mut(&key)
                    .unwrap()
                    .replica_uploaded = false;
                assert!(cluster.prepare_ra_restart(node).await.is_err());
                cluster
                    .manager
                    .ledger
                    .catalog
                    .nodes
                    .get_mut(&key)
                    .unwrap()
                    .replica_uploaded = true;
                let model = cluster.prepare_ra_restart(node).await?;
                let successor = model.local_node().clone();
                assert!(successor.instance > prior.node.instance);
                let (slot, deleted) = model.inspect_volatile_tombstone().map_err(err)?.unwrap();
                assert!(deleted && model.registration().any_replica_found);
                assert_eq!(slot.replica.id, predecessor.replica);
                assert_eq!(slot.replica.instance, predecessor.incarnation);
                let outcome = cluster
                    .execute(command(op, "restart-node", Some(node)))
                    .await?;
                assert_eq!(outcome["node_instance"], successor.instance, "{outcome}");
                assert_eq!(outcome["replica_recovery"], "not_requested");
                let current = &cluster.manager.children[lost].launch;
                assert!(current.replica > prior.replica && current.incarnation > prior.incarnation);
                assert_eq!(
                    cluster.status_typed().nodes[lost].observed,
                    Observed::Absent
                );
                assert_eq!(cluster.manager.ledger.current_membership()?, survivors);
                let catalog = &cluster.manager.ledger.catalog;
                assert!(catalog.replica(&id, &reported).unwrap().flags.deleted);
                assert!(catalog.replica(&id, &successor).is_none());
                for (i, child) in cluster.manager.children.iter().enumerate() {
                    if i != lost {
                        assert!(child.launch.peers.iter().any(|peer| peer.node == successor));
                    }
                }
                assert!(data_contact(&writer, format!("write {write}\n").as_bytes())
                    .contains(&format!("committed={write}")));
            }
            for (i, reservation) in unused.into_iter().enumerate() {
                assert!(cluster
                    .rebuild_replica(&format!("unused-{i}"), &partition, reservation, node)
                    .await
                    .is_err());
            }
            cluster
                .rebuild_replica("restore", &partition, predecessor, node)
                .await?;
            cluster
                .wait_operation("restore", Duration::from_secs(30))
                .await?;
            assert_eq!(cluster.manager.ledger.primary_index(), primary);
            let latest = &cluster.manager.children[lost].launch;
            assert!(cluster
                .manager
                .ledger
                .current_membership()?
                .replicas
                .0
                .iter()
                .any(|r| {
                    r.node == latest.node
                        && r.id == latest.replica
                        && r.instance == latest.incarnation
                        && r.current_role == NativeReplicaRole::Secondary
                        && r.up
                }));
            until(&mut cluster, |c| {
                c.status()["nodes"][lost]["retained_work"]["app_observation"]["idle_data"]
                    ["provider"]["last"]
                    == 2
            })
            .await;
            let after = cluster.status();
            for i in 0..3 {
                if i != lost {
                    assert_eq!(
                        after["nodes"][i]["node_pid"],
                        original["nodes"][i]["node_pid"]
                    );
                    assert_eq!(
                        after["nodes"][i]["app_pid"],
                        original["nodes"][i]["app_pid"]
                    );
                }
            }
            assert!(data_contact(&writer, b"write 3\n").contains("committed=3"));
            until(&mut cluster, |c| {
                c.status()["nodes"][lost]["retained_work"]["app_observation"]["idle_data"]
                    ["provider"]["last"]
                    == 3
            })
            .await;
            Ok::<(), String>(())
        })
        .await;
        let cleanup = cluster.shutdown().await;
        result.unwrap().unwrap();
        assert_eq!(cleanup["clean"], true, "{cleanup}");
    }
}

#[tokio::test]
async fn sqlite_ra_former_primary_keeps_promotion_across_interrupted_uploads_and_routes() {
    use manager::RaCrash;

    let fixture = Fixture::new("sqlite-ra-interrupted-primary");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result =
        peer_idle_catch(async {
            let original = cluster.manager.children[0].launch.clone();
            let partition = &original.partition;
            cluster.create_partition("create", partition, 1).await?;
            cluster
                .wait_operation("create", Duration::from_secs(30))
                .await?;
            let before = cluster.status();
            let endpoint = before["nodes"][0]["endpoint"].as_str().unwrap();
            until(&mut cluster, |_| {
                data_contact(endpoint, b"read\n").starts_with("OK ")
            })
            .await;
            assert!(data_contact(endpoint, b"write\n").contains("committed=1"));
            until(&mut cluster, |c| {
                let status = c.status();
                (1..3).all(|i| {
                    status["nodes"][i]["retained_work"]["app_observation"]["idle_data"]["provider"]
                        ["last"]
                        == 1
                })
            })
            .await;
            let predecessor = replica_ref(&cluster.manager.ledger, 0);
            cluster.kill_node("kill", 1).await?;
            cluster.node_down(1).await?;
            cluster
                .reconfigure_partition("promote", partition, predecessor.clone())
                .await?;
            cluster
                .wait_operation("promote", Duration::from_secs(30))
                .await?;
            let survivors = cluster.manager.ledger.current_membership()?;
            let primary = cluster.manager.ledger.primary_index();
            assert_ne!(primary, 0);
            let writer = cluster.manager.ledger.placements[primary]
                .endpoint
                .clone()
                .unwrap();
            assert!(data_contact(&writer, b"read\n").contains("committed=1"));
            let mut prior = original.node.clone();
            let mut registered = prior.clone();
            let mut reported = prior.clone();
            let mut committed = 1;
            for (op, fault) in [
                ("before-up", RaCrash::Phase(Bootstrap::NodeUp)),
                ("before-upload", RaCrash::Phase(Bootstrap::FinalUpload)),
                ("before-next-up", RaCrash::Phase(Bootstrap::NodeUp)),
                ("lost-ack", RaCrash::Phase(Bootstrap::RestartRemoval)),
                ("lost-delete", RaCrash::LostRemovalReply),
                ("before-empty", RaCrash::Phase(Bootstrap::FinalUpload)),
                ("first-route", RaCrash::PeerConnected(1)),
                ("second-route", RaCrash::PeerReady(2)),
            ] {
                let failed = cluster.prepare_ra_restart(1).await?.local_node().clone();
                assert!(failed.instance > prior.instance);
                let mut lost = (op == "lost-ack").then(|| cluster.manager.lose_restart_acks(0));
                let phase = match &fault {
                    RaCrash::Phase(phase) => phase.clone(),
                    RaCrash::LostRemovalReply => Bootstrap::RestartRemoval,
                    _ => Bootstrap::Admitted,
                };
                cluster.manager.crash_ra_at = Some(fault);
                let restart = || command(op, "restart-node", Some(1));
                let attempt = cluster.execute(restart()).await?;
                assert_eq!(attempt["state"], "unknown", "{op}: {attempt}");
                assert!(
                    attempt["error"].as_str().unwrap().contains("killed")
                        || attempt["error"]
                            .as_str()
                            .unwrap()
                            .contains("owned Secondary exited"),
                    "{op}: {attempt}"
                );
                assert_eq!(
                    cluster.manager.ledger.placements[0].bootstrap, phase,
                    "{op}: {attempt}"
                );
                if let Some(lost) = &mut lost {
                    assert_eq!(lost.try_recv(), Ok(Bootstrap::FinalUpload));
                    assert_eq!(lost.try_recv(), Ok(Bootstrap::RestartRemoval));
                }
                if phase != Bootstrap::NodeUp {
                    registered = failed.clone();
                }
                if phase == Bootstrap::RestartRemoval {
                    reported = failed.clone();
                }
                let catalog = &cluster.manager.ledger.catalog;
                let node = &catalog.nodes[&crate::model::node_key(&failed)];
                assert_eq!(node.instance, registered);
                let record = catalog.replica(&survivors.unit.id, &reported).unwrap();
                assert_eq!(record.flags.deleted, phase == Bootstrap::Admitted);
                assert_eq!(cluster.manager.ledger.current_membership()?, survivors);
                if op == "before-next-up" {
                    let key = crate::model::node_key(&failed);
                    cluster
                        .manager
                        .ledger
                        .catalog
                        .nodes
                        .get_mut(&key)
                        .unwrap()
                        .instance = original.node.clone();
                    assert!(cluster.refence_ra_restart(1, &failed).await.is_err());
                    cluster
                        .manager
                        .ledger
                        .catalog
                        .nodes
                        .get_mut(&key)
                        .unwrap()
                        .instance = registered.clone();
                }
                if op == "before-empty" {
                    let mut stale = cluster.manager.ledger.clone();
                    stale
                        .catalog
                        .nodes
                        .get_mut(&crate::model::node_key(&failed))
                        .unwrap()
                        .instance = reported.clone();
                    let empty = ReplicaUp {
                        last: true,
                        ..Default::default()
                    };
                    assert!(stale.report(0, &empty).is_err());
                    assert!(
                        !stale
                            .catalog
                            .replica(&survivors.unit.id, &reported)
                            .unwrap()
                            .flags
                            .deleted
                    );
                }
                assert!(cluster.refence_ra_restart(1, &prior).await.is_err());
                assert!(cluster.prepare_ra_restart(1).await.is_err());
                cluster
                    .refence_ra_restart(1, &failed)
                    .await
                    .map_err(|e| format!("{op} fence: {e}"))?;
                assert_eq!(cluster.execute(restart()).await?, attempt);
                assert_eq!(cluster.manager.ledger.current_membership()?, survivors);
                assert_eq!(cluster.manager.ledger.primary_index(), primary);
                if op == "lost-delete" {
                    let mut stale = cluster.manager.ledger.clone();
                    stale
                        .catalog
                        .edit_replica(&survivors.unit.id, &reported, |r| r.flags.deleted = true)?;
                    assert!(stale.configured_restart_predecessor(0).is_err());
                }
                let local_deleted = cluster
                    .prepare_ra_restart(1)
                    .await
                    .map_err(|e| format!("{op} prepare: {e}"))?
                    .inspect_volatile_tombstone()
                    .map_err(err)?
                    .unwrap()
                    .1;
                assert_eq!(
                    local_deleted,
                    matches!(
                        op,
                        "lost-delete" | "before-empty" | "first-route" | "second-route"
                    )
                );
                committed += 1;
                let write = format!("write {committed}\n");
                assert!(data_contact(&writer, write.as_bytes())
                    .contains(&format!("committed={committed}")));
                prior = failed;
            }
            let successor = cluster.prepare_ra_restart(1).await?.local_node().clone();
            cluster.restart_node_infrastructure(1).await?;
            assert_eq!(cluster.status_typed().nodes[0].observed, Observed::Absent);
            assert_eq!(cluster.manager.ledger.current_membership()?, survivors);
            let catalog = &cluster.manager.ledger.catalog;
            assert!(
                catalog
                    .replica(&survivors.unit.id, &reported)
                    .unwrap()
                    .flags
                    .deleted
            );
            assert!(catalog.replica(&survivors.unit.id, &successor).is_none());
            cluster
                .rebuild_replica("restore", partition, predecessor, 1)
                .await?;
            cluster
                .wait_operation("restore", Duration::from_secs(30))
                .await?;
            let after = cluster.status();
            assert!(after["nodes"][0]["endpoint"].is_null());
            for i in 1..3 {
                assert_eq!(
                    after["nodes"][i]["node_pid"],
                    before["nodes"][i]["node_pid"]
                );
                assert_eq!(after["nodes"][i]["app_pid"], before["nodes"][i]["app_pid"]);
            }
            assert!(cluster
                .manager
                .ledger
                .current_membership()?
                .replicas
                .0
                .iter()
                .any(|r| {
                    r.node == successor && r.current_role == NativeReplicaRole::Secondary && r.up
                }));
            committed += 1;
            let write = format!("write {committed}\n");
            assert!(
                data_contact(&writer, write.as_bytes()).contains(&format!("committed={committed}"))
            );
            until(&mut cluster, |c| {
                c.status()["nodes"][0]["retained_work"]["app_observation"]["idle_data"]["provider"]
                    ["last"]
                    == committed
            })
            .await;
            Ok::<(), String>(())
        })
        .await;
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

#[tokio::test]
async fn sqlite_ra_secondary_refences_split_routes_without_replaying_a_launch() {
    let fixture = Fixture::new("sqlite-ra-split-routes");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let original = cluster.manager.children[2].launch.clone();
        let partition = &original.partition;
        cluster.create_partition("create", partition, 1).await?;
        cluster.wait_operation("create", Duration::from_secs(30)).await?;
        let predecessor = replica_ref(&cluster.manager.ledger, 2);
        let endpoint = cluster.manager.ledger.placements[0].endpoint.clone().unwrap();
        until(&mut cluster, |_| data_contact(&endpoint, b"read\n").starts_with("OK ")).await;
        assert!(data_contact(&endpoint, b"write\n").contains("committed=1"));
        cluster.kill_node("kill", 3).await?;
        cluster.node_down(3).await?;
        cluster.reconfigure_partition("remove", partition, predecessor.clone()).await?;
        cluster.wait_operation("remove", Duration::from_secs(30)).await?;
        let survivors = cluster.manager.ledger.current_membership()?;
        let mut previous = original.node.clone();
        for (op, fault) in [
            ("first", manager::RaCrash::PeerConnected(0)),
            ("second", manager::RaCrash::PeerReady(1)),
        ] {
            let failed = cluster.prepare_ra_restart(3).await?.local_node().clone();
            assert!(failed.instance > previous.instance);
            cluster.manager.crash_ra_at = Some(fault);
            let restart = || command(op, "restart-node", Some(3));
            let attempt = cluster.execute(restart()).await?;
            assert_eq!(attempt["state"], "unknown", "{attempt}");
            assert!(attempt["error"].as_str().unwrap().contains("owned Secondary exited"), "{attempt}");
            assert_eq!(cluster.manager.ledger.current_membership()?, survivors);
            let route = |i: usize| cluster.manager.children[i].launch.peers.iter()
                .find(|p| p.node.id == original.node.id).unwrap().node.clone();
            assert_eq!(route(0), failed);
            assert_eq!(route(1), original.node);
            assert!(cluster.refence_ra_restart(3, &previous).await.is_err());
            assert!(cluster.node_down(3).await.is_err());
            assert!(cluster.prepare_ra_restart(3).await.is_err());
            assert!(cluster.rebuild_replica(&format!("{op}-early"), partition, predecessor.clone(), 3).await.is_err());
            if op == "second" {
                let survivor = &cluster.manager.children[1].launch;
                let slot = survivor.peers.iter().position(|p| p.node == original.node).unwrap();
                let path = survivor.directory.join(format!("peer-update-{slot}-{}-ready.json", failed.instance));
                let mut receipt: PeerUpdateReceipt = read_json(&path)?;
                fs::remove_file(&path).map_err(err)?;
                assert!(cluster.refence_ra_restart(3, &failed).await.is_err());
                receipt.previous = previous.clone();
                write_json(&path, &receipt)?;
                assert!(cluster.refence_ra_restart(3, &failed).await.is_err());
                assert!(cluster.manager.ledger.placements[2].node_down.is_none());
                receipt.previous = original.node.clone();
                write_json(&path, &receipt)?;
            }
            tokio::select! {
                biased;
                result = cluster.refence_ra_restart(3, &failed) => panic!("expected retained peer fence: {result:?}"),
                _ = std::future::ready(()) => {}
            }
            cluster.refence_ra_restart(3, &failed).await?;
            cluster.refence_ra_restart(3, &failed).await?;
            assert_eq!(cluster.execute(restart()).await?, attempt);
            assert_eq!(cluster.manager.ledger.current_membership()?, survivors);
            assert!(cluster.prepare_ra_restart(3).await?.inspect_volatile_tombstone().map_err(err)?.unwrap().1);
            previous = failed;
        }
        let successor = cluster.prepare_ra_restart(3).await?.local_node().clone();
        cluster.restart_node_infrastructure(3).await?;
        assert_eq!(cluster.manager.children[2].launch.node, successor);
        assert_eq!(cluster.manager.ledger.current_membership()?, survivors);
        assert_eq!(cluster.status_typed().nodes[2].observed, Observed::Absent);
        assert!(data_contact(&endpoint, b"write 2\n").contains("committed=2"));
        cluster.rebuild_replica("rebuild", partition, predecessor, 3).await?;
        cluster.wait_operation("rebuild", Duration::from_secs(30)).await?;
        assert!(data_contact(&endpoint, b"write 3\n").contains("committed=3"));
        until(&mut cluster, |c| {
            c.status()["nodes"][2]["retained_work"]["app_observation"]["idle_data"]["provider"]["last"] == 3
        }).await;
        Ok::<(), String>(())
    }).await;
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

#[tokio::test]
async fn sqlite_ra_abandonment_burns_only_the_exact_unpublished_reservation() {
    let fixture = Fixture::new("sqlite-ra-abandon");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        cluster.stop_node("stop", 1).await?;
        cluster.node_down(1).await?;
        let retired = cluster.prepare_ra_restart(1).await?.local_node().clone();
        cluster.abandon_ra_restart(1, &retired).await?;
        assert!(cluster.restart_node_infrastructure(1).await.is_err());
        let fresh = cluster.prepare_ra_restart(1).await?.local_node().clone();
        assert_eq!(fresh.id, retired.id);
        assert!(fresh.instance > retired.instance);
        assert!(cluster.abandon_ra_restart(1, &retired).await.is_err());
        let partition = cluster.manager.children[1].launch.partition.clone();
        let restart = || command("restart", "restart-node", Some(1));
        tokio::select! {
            biased;
            result = cluster.execute(restart()) => panic!("expected asynchronous handoff: {result:?}"),
            _ = std::future::ready(()) => {}
        }
        assert!(cluster.abandon_ra_restart(1, &fresh).await.is_err());
        assert!(cluster.prepare_ra_restart(1).await.is_err());
        assert!(cluster.create_partition("blocked", &partition, 2).await.is_err());
        let complete = cluster.execute(restart()).await?;
        assert_eq!(complete["state"], "complete");
        assert_eq!(complete["node_instance"], fresh.instance);
        assert_eq!(cluster.execute(restart()).await?, complete);

        cluster.stop_node("stop-second", 2).await?;
        cluster.node_down(2).await?;
        cluster.prepare_ra_restart(2).await?;
        tokio::select! {
            biased;
            result = cluster.restart_node_infrastructure(2) => panic!("expected asynchronous handoff: {result:?}"),
            _ = std::future::ready(()) => {}
        }
        Ok::<(), String>(())
    }).await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    assert!(cluster.ra_restart.is_none());
    result.unwrap().unwrap();
}

#[tokio::test]
async fn sqlite_ra_child_exit_needs_exact_refencing_and_never_reuses_a_reservation() {
    let fixture = Fixture::new("sqlite-ra-refence");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let original = cluster.manager.children[0].launch.clone();
        let survivor = cluster.manager.children[1].node_pid;
        cluster.create_partition("create", &original.partition, 1).await?;
        cluster.wait_operation("create", Duration::from_secs(15)).await?;
        cluster.kill_node("kill", 1).await?;
        cluster.node_down(1).await?;
        let predecessor = serde_json::from_value(cluster.status()["node_failures"][0]["predecessor"].clone()).map_err(err)?;
        let mut prior = original.node;
        for phase in [Bootstrap::NodeUp, Bootstrap::FinalUpload, Bootstrap::RestartRemoval, Bootstrap::Metadata] {
            let reserved = cluster.prepare_ra_restart(1).await?.local_node().clone();
            assert!(reserved.instance > prior.instance);
            let op = format!("exit-{phase:?}");
            cluster.manager.crash_ra_at = Some(if phase == Bootstrap::Metadata {
                manager::RaCrash::BeforeLaunch
            } else {
                manager::RaCrash::Phase(phase.clone())
            });
            let attempt = cluster.execute(command(&op, "restart-node", Some(1))).await?;
            assert_eq!(attempt["state"], "unknown", "{attempt}");
            assert!(attempt["error"].as_str().unwrap().contains("owned RA child killed"), "{attempt}");
            let child = &cluster.manager.children[0];
            assert_eq!(child.launch.node, reserved);
            if phase == Bootstrap::Metadata {
                assert!(child.launch.directory.join("activation-acquired.json").exists());
                assert!(child.launch.directory.join("app-request.json").exists());
                assert!(!child.launch.directory.join("recovered-host.json").exists());
                let permit = &mut cluster.manager.ledger.placements[0].restart_inventory.as_mut().unwrap().app_launch;
                let withheld = std::mem::replace(permit, fm::AppLaunch::Issued);
                assert!(cluster.refence_ra_restart(1, &reserved).await.is_err());
                let mut stale = cluster.manager.children[0].metadata.clone().unwrap();
                stale.session = original.session.clone();
                cluster.manager.ledger.placements[0].restart_inventory.as_mut().unwrap().app_launch =
                    fm::AppLaunch::Withheld(Box::new(stale));
                assert!(cluster.refence_ra_restart(1, &reserved).await.is_err());
                cluster.manager.ledger.placements[0].restart_inventory.as_mut().unwrap().app_launch = withheld;
            } else {
                assert!(!child.launch.directory.join("activation-acquired.json").exists());
            }
            assert_eq!(cluster.manager.ledger.placements[0].bootstrap, phase);
            assert!(cluster.prepare_ra_restart(1).await.is_err());
            assert!(cluster.node_down(1).await.is_err());
            assert!(cluster.restart_node_infrastructure(1).await.is_err());
            assert!(cluster.refence_ra_restart(1, &prior).await.is_err());
            assert!(cluster.refence_ra_restart(2, &reserved).await.is_err());
            let key = crate::model::node_key(&reserved);
            let canonical = cluster.manager.ledger.catalog.nodes[&key].instance.clone();
            cluster.manager.ledger.catalog.nodes.get_mut(&key).unwrap().instance.instance = reserved.instance + 1;
            let refused = cluster.refence_ra_restart(1, &reserved).await.is_err();
            cluster.manager.ledger.catalog.nodes.get_mut(&key).unwrap().instance = canonical;
            assert!(refused);
            tokio::select! {
                biased;
                outcome = cluster.refence_ra_restart(1, &reserved) => panic!("unexpected inline fence: {outcome:?}"),
                _ = std::future::ready(()) => {}
            }
            assert!(cluster.restart_node_infrastructure(1).await.is_err());
            cluster.refence_ra_restart(1, &reserved).await?;
            assert!(cluster.fenced_nodes.last().unwrap().profile.is_none());
            let count = cluster.fenced_nodes.len();
            cluster.refence_ra_restart(1, &reserved).await?;
            assert_eq!(cluster.fenced_nodes.len(), count);
            assert_eq!(cluster.status_typed().nodes[0].observed, Observed::Down);
            assert_eq!(cluster.execute(command(&op, "restart-node", Some(1))).await?, attempt);
            assert_eq!(cluster.manager.children[1].node_pid, survivor);
            prior = reserved;
        }
        let reserved = cluster.prepare_ra_restart(1).await?.local_node().clone();
        assert!(reserved.instance > prior.instance);
        cluster.restart_node_infrastructure(1).await?;
        assert_eq!(cluster.manager.children[0].launch.node, reserved);
        assert_eq!(cluster.status_typed().nodes[0].observed, Observed::Absent);
        assert!(cluster.refence_ra_restart(1, &reserved).await.is_err());
        cluster.rebuild_replica("rebuild", &original.partition, predecessor, 1).await?;
        cluster.wait_operation("rebuild", Duration::from_secs(15)).await?;
        assert_eq!(cluster.status_typed().nodes[0].observed, Observed::Running);
        Ok::<(), String>(())
    }).await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn sqlite_ra_unobserved_app_after_launch_permission_stays_blocked() {
    let fixture = Fixture::new("sqlite-ra-unobserved-app");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        cluster.stop_node("stop", 1).await?;
        cluster.node_down(1).await?;
        let failed = cluster.prepare_ra_restart(1).await?.local_node().clone();
        cluster.manager.crash_ra_at = Some(manager::RaCrash::BeforeObservation);
        let restart = || command("unobserved", "restart-node", Some(1));
        let attempt = cluster.execute(restart()).await?;
        assert_eq!(attempt["state"], "unknown", "{attempt}");
        assert!(
            attempt["error"]
                .as_str()
                .unwrap()
                .contains("BeforeObservation"),
            "{attempt}"
        );
        let child = &cluster.manager.children[0];
        let report: RecoveredHost = read_json(&child.launch.directory.join("recovered-host.json"))?;
        assert_eq!(report.metadata.node, failed);
        assert_eq!(report.metadata.pid, child.node_pid);
        assert!(!child.launch.directory.join("profile.json").exists());
        let inventory = cluster.manager.ledger.placements[0]
            .restart_inventory
            .as_ref()
            .unwrap();
        assert!(matches!(inventory.app_launch, fm::AppLaunch::Issued));
        assert!(inventory.host.is_none());
        let mut incomplete = proof(&cluster.manager.ledger, 0);
        incomplete.node_pid = child.node_pid;
        assert!(cluster
            .manager
            .ledger
            .record_node_down(0, incomplete)
            .is_err());
        assert!(cluster
            .refence_ra_restart(1, &failed)
            .await
            .unwrap_err()
            .contains("live-observed"));
        assert!(cluster.node_down(1).await.is_err());
        assert!(cluster.prepare_ra_restart(1).await.is_err());
        assert!(cluster.restart_node_infrastructure(1).await.is_err());
        assert_eq!(cluster.execute(restart()).await?, attempt);
        assert!(cluster.manager.ledger.placements[0].node_down.is_none());
        Ok::<_, String>(report.metadata.profile.unwrap().app_pid)
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], false, "{cleanup}");
    let app = result.unwrap().unwrap();
    assert!(cluster
        .processes
        .iter()
        .flatten()
        .all(|p| p.status().reaped));
    assert!(crate::restart::group_stopped(app).unwrap());
    // Only the failed test deployment remains. The supervisor never published a clean handoff.
    fs::remove_dir_all(&fixture.root).unwrap();
}

#[tokio::test]
async fn sqlite_ra_registered_app_exit_requires_live_ownership_before_profile_admission() {
    let fixture = Fixture::new("sqlite-ra-host-fence");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let original = cluster.manager.children[0].launch.clone();
        cluster
            .create_partition("create", &original.partition, 1)
            .await?;
        cluster
            .wait_operation("create", Duration::from_secs(15))
            .await?;
        cluster.kill_node("kill", 1).await?;
        cluster.node_down(1).await?;
        let predecessor =
            serde_json::from_value(cluster.status()["node_failures"][0]["predecessor"].clone())
                .map_err(err)?;
        let model = cluster.prepare_ra_restart(1).await?;
        let failed = model.local_node().clone();
        let (ft, deleted) = model.stateless_tombstone().map_err(err)?.unwrap();
        assert!(!deleted);
        let unit = ft.unit.id.clone();
        cluster.manager.crash_ra_at = Some(manager::RaCrash::Registered);
        let restart = || command("registered", "restart-node", Some(1));
        let attempt = cluster.execute(restart()).await?;
        assert_eq!(attempt["state"], "unknown", "{attempt}");
        assert!(
            attempt["error"]
                .as_str()
                .unwrap()
                .contains("owned RA child killed"),
            "{attempt}"
        );
        let child = &cluster.manager.children[0];
        assert!(child.launch.directory.join("recovered-host.json").exists());
        assert!(!child.launch.directory.join("profile.json").exists());
        assert!(child.metadata.as_ref().unwrap().profile.is_none());
        let placement = &cluster.manager.ledger.placements[0];
        assert_eq!(placement.bootstrap, Bootstrap::Metadata);
        assert!(placement.profile.is_none() && placement.endpoint.is_none());
        assert!(
            cluster
                .manager
                .ledger
                .catalog
                .replica(&unit, &failed)
                .unwrap()
                .flags
                .deleted
        );

        // Even the original on-disk observation is insufficient after exit.
        let inventory = &mut cluster.manager.ledger.placements[0].restart_inventory;
        let host = inventory.as_mut().unwrap().host.take().unwrap();
        assert!(cluster
            .refence_ra_restart(1, &failed)
            .await
            .unwrap_err()
            .contains("live-observed"));
        assert!(cluster.node_down(1).await.is_err());
        assert!(cluster.prepare_ra_restart(1).await.is_err());
        assert!(cluster.restart_node_infrastructure(1).await.is_err());
        let mut stale = host.clone();
        stale.metadata.session = original.session;
        cluster.manager.ledger.placements[0]
            .restart_inventory
            .as_mut()
            .unwrap()
            .host = Some(stale);
        assert!(cluster.refence_ra_restart(1, &failed).await.is_err());
        let mut live = host.clone();
        live.metadata.profile.as_mut().unwrap().app_pid = cluster.manager.children[1]
            .metadata
            .as_ref()
            .unwrap()
            .profile
            .as_ref()
            .unwrap()
            .app_pid;
        cluster.manager.ledger.placements[0]
            .restart_inventory
            .as_mut()
            .unwrap()
            .host = Some(live);
        assert!(cluster.refence_ra_restart(1, &failed).await.is_err());
        assert!(cluster.manager.ledger.placements[0].node_down.is_none());

        let profile = host.metadata.profile.clone();
        cluster.manager.ledger.placements[0]
            .restart_inventory
            .as_mut()
            .unwrap()
            .host = Some(host);
        cluster.refence_ra_restart(1, &failed).await?;
        cluster.refence_ra_restart(1, &failed).await?;
        let placement = &cluster.manager.ledger.placements[0];
        assert_eq!(placement.node_down.as_ref().unwrap().profile, profile);
        assert!(placement.profile.is_none());
        assert_eq!(cluster.execute(restart()).await?, attempt);
        let next = cluster.prepare_ra_restart(1).await?;
        assert!(next.local_node().instance > failed.instance);
        assert!(next.stateless_tombstone().map_err(err)?.unwrap().1);
        cluster.restart_node_infrastructure(1).await?;
        assert_eq!(cluster.status_typed().nodes[0].observed, Observed::Absent);
        cluster
            .rebuild_replica("rebuild", &original.partition, predecessor, 1)
            .await?;
        cluster
            .wait_operation("rebuild", Duration::from_secs(15))
            .await?;
        assert_eq!(cluster.status_typed().nodes[0].observed, Observed::Running);
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn sqlite_ra_failure_after_grant_cannot_launch_a_second_child() {
    let fixture = Fixture::new("sqlite-ra-grant-failure");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let original = cluster.manager.children[0].launch.clone();
        cluster.stop_node("stop", 1).await?;
        cluster.node_down(1).await?;
        let reserved = cluster.prepare_ra_restart(1).await?.local_node().clone();
        let directory = original
            .directory
            .with_file_name(format!("node1-instance-{}", reserved.instance));
        // Refuse creation only after the supervisor commits and closes its grant.
        private_dir(&directory)?;
        let restart = || command("one-grant", "restart-node", Some(1));
        let outcome = cluster.execute(restart()).await?;
        assert_eq!(outcome["state"], "unknown");
        assert!(cluster.processes[0].is_none());
        fs::remove_dir(&directory).map_err(err)?;
        assert_eq!(cluster.execute(restart()).await?, outcome);
        assert!(cluster.abandon_ra_restart(1, &reserved).await.is_err());
        assert!(cluster.restart_node_infrastructure(1).await.is_err());
        assert!(cluster.prepare_ra_restart(1).await.is_err());
        assert!(!directory.exists());
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn sqlite_ra_restart_keeps_one_child_across_cancelled_waits_and_lost_acks() {
    let fixture = Fixture::new("sqlite-ra-interrupted");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let original = cluster.manager.children[0].launch.clone();
        cluster
            .create_partition("create", &original.partition, 1)
            .await?;
        cluster
            .wait_operation("create", Duration::from_secs(15))
            .await?;
        cluster.kill_node("kill", 1).await?;
        cluster.node_down(1).await?;
        let reserved = cluster.prepare_ra_restart(1).await?.local_node().clone();
        let directory = original
            .directory
            .with_file_name(format!("node1-instance-{}", reserved.instance));
        let mut lost = cluster.manager.lose_restart_acks(0);
        let restart = || command("rejoin", "restart-node", Some(1));
        for phase in [Bootstrap::FinalUpload, Bootstrap::RestartRemoval] {
            tokio::select! {
                biased;
                observed = lost.recv() => assert_eq!(observed, Some(phase)),
                result = cluster.execute(restart()) => panic!("premature restart: {result:?}"),
            }
            assert!(!directory.join("activation-acquired.json").exists());
            let status = cluster.status_typed();
            assert_eq!(status.nodes[0].observed, Observed::Down);
            assert_eq!(
                status.node_controls.unwrap().last().unwrap().state,
                OperationState::Pending
            );
            assert!(cluster
                .execute(command("rejoin", "restart-node", Some(2)))
                .await
                .is_err());
            assert!(cluster
                .execute(command("another", "restart-node", Some(1)))
                .await
                .is_err());
            assert!(cluster.restart_node_infrastructure(1).await.is_err());
            assert!(cluster
                .wait_operation("rejoin", Duration::from_millis(10))
                .await
                .is_err());
        }
        let listener: Metadata = read_json(&directory.join("listener.json"))?;
        let completed = cluster
            .wait_operation("rejoin", Duration::from_secs(40))
            .await?;
        assert_eq!(completed["node_instance"], reserved.instance);
        assert_eq!(cluster.execute(restart()).await?, completed);
        let child = &cluster.manager.children[0];
        assert_eq!(child.node_pid, listener.pid);
        assert_eq!(child.launch.session, listener.session);
        assert_eq!(child.launch.node, reserved);
        assert_eq!(cluster.status_typed().nodes[0].observed, Observed::Absent);
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn sqlite_ra_rejoins_reserved_session_before_explicit_rebuild() {
    let fixture = Fixture::new("sqlite-ra-rejoin");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster.start_with_ra_store().await.unwrap();
    let result = peer_idle_catch(async {
        let original = cluster.manager.children[0].launch.clone();
        cluster
            .create_partition("create", &original.partition, 1)
            .await?;
        cluster
            .wait_operation("create", Duration::from_secs(15))
            .await?;
        let before = cluster.status();
        cluster.kill_node("kill", 1).await?;
        cluster.node_down(1).await?;
        let predecessor =
            serde_json::from_value(cluster.status()["node_failures"][0]["predecessor"].clone())
                .map_err(err)?;
        let model = cluster.prepare_ra_restart(1).await?;
        let reserved = model.local_node().clone();
        let (ft, deleted) = model.stateless_tombstone().map_err(err)?.unwrap();
        assert!(!deleted);
        assert_eq!(ft.replica.state, NativeReplicaState::Dropped);
        let ft = ft.clone();
        let key = crate::model::node_key(&original.node);
        cluster
            .manager
            .ledger
            .catalog
            .nodes
            .get_mut(&key)
            .unwrap()
            .activated = false;
        let refused = cluster.restart_node_infrastructure(1).await.is_err();
        cluster
            .manager
            .ledger
            .catalog
            .nodes
            .get_mut(&key)
            .unwrap()
            .activated = true;
        assert!(refused);
        assert_eq!(cluster.prepare_ra_restart(1).await?.local_node(), &reserved);
        let restart = cluster
            .execute(command("restart", "restart-node", Some(1)))
            .await?;
        assert_eq!(restart["replica_recovery"], "not_requested");
        let current = cluster.status();
        let successor = &cluster.manager.children[0].launch;
        assert_eq!(successor.node, reserved);
        assert_ne!(successor.session, original.session);
        assert_ne!(successor.directory, original.directory);
        assert_eq!(successor.ra_path(), original.ra_path());
        assert_ne!(
            before["nodes"][0]["node_pid"],
            current["nodes"][0]["node_pid"]
        );
        assert_ne!(
            before["nodes"][0]["app_pid"],
            current["nodes"][0]["app_pid"]
        );
        assert_eq!(current["nodes"][0]["observed"], "absent");
        let node = &cluster.manager.ledger.catalog.nodes[&crate::model::node_key(&reserved)];
        assert_eq!(node.instance, reserved);
        assert!(node.is_up && node.replica_uploaded);
        let catalog = &cluster.manager.ledger.catalog;
        assert!(catalog.replica(&ft.unit.id, &original.node).is_none());
        assert!(
            catalog
                .replica(&ft.unit.id, &reserved)
                .unwrap()
                .flags
                .deleted
        );
        assert_eq!(
            catalog.replica(&ft.unit.id, &reserved).unwrap().description,
            ft.replica
        );
        assert_eq!(
            cluster
                .execute(command("restart", "restart-node", Some(1)))
                .await?,
            restart
        );
        cluster
            .rebuild_replica("rebuild", &original.partition, predecessor, 1)
            .await?;
        cluster
            .wait_operation("rebuild", Duration::from_secs(15))
            .await?;
        assert_eq!(cluster.status()["nodes"][0]["observed"], "running");
        cluster
            .execute(command("delete", "delete", Some(1)))
            .await?;
        cluster
            .wait_operation("delete", Duration::from_secs(15))
            .await?;
        cluster.stop_node("stop-deleted", 1).await?;
        cluster.node_down(1).await?;
        let deleted = cluster.prepare_ra_restart(1).await?;
        assert!(deleted.registration().any_replica_found);
        assert!(deleted.stateless_tombstone().map_err(err)?.unwrap().1);
        assert!(deleted.local_node().instance > reserved.instance);
        cluster.restart_node_infrastructure(1).await?;
        assert_eq!(cluster.status()["nodes"][0]["observed"], "absent");
        cluster.kill_node("kill-before-next-add", 1).await?;
        cluster.node_down(1).await?;
        let retained = cluster.prepare_ra_restart(1).await?;
        assert!(retained.stateless_tombstone().map_err(err)?.unwrap().1);
        cluster.restart_node_infrastructure(1).await?;
        cluster.stop_node("stop-empty", 2).await?;
        cluster.node_down(2).await?;
        let next = cluster.prepare_ra_restart(2).await?.local_node().clone();
        cluster.restart_node_infrastructure(2).await?;
        assert_eq!(cluster.manager.children[1].launch.node, next);
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn manual_spare_replacement_uses_public_controls_and_semantic_waits() {
    let fixture = Fixture::new("manual-spare-replacement");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 3,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::with_node_pool(config, 4).unwrap();
    cluster
        .set_recovery_mode(crate::RecoveryMode::Manual)
        .unwrap();
    cluster
        .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
        .await
        .unwrap();
    let result = peer_idle_catch(async {
        let partition = cluster.status()["nodes"][0]["partition"]
            .as_str()
            .unwrap()
            .to_string();
        cluster.create_partition("create", &partition, 1).await?;
        cluster
            .wait_operation("create", Duration::from_secs(30))
            .await?;
        let original = cluster.status();
        let endpoint = original["nodes"][0]["endpoint"]
            .as_str()
            .unwrap()
            .to_string();
        until(&mut cluster, |_| {
            data_contact(&endpoint, b"read\n").starts_with("OK ")
        })
        .await;
        assert!(data_contact(&endpoint, b"write\n").contains("committed=1"));
        cluster.kill_node("kill-member", 3).await?;
        cluster
            .execute(command("down-member", "node-down", Some(3)))
            .await?;
        let predecessor: crate::ReplicaRef =
            serde_json::from_value(cluster.status()["node_failures"][0]["predecessor"].clone())
                .map_err(err)?;
        cluster
            .reconfigure_partition("reconfigure", &partition, predecessor.clone())
            .await?;
        cluster
            .wait_operation("reconfigure", Duration::from_secs(30))
            .await?;
        assert_eq!(cluster.status()["nodes"][3]["observed"], "absent");
        cluster
            .rebuild_replica("replace", &partition, predecessor, 4)
            .await?;
        cluster
            .wait_operation("replace", Duration::from_secs(30))
            .await?;
        let restored = cluster.status();
        assert_eq!(restored["replica_set"]["minimum"], 3);
        for node in [0, 1, 3] {
            assert_eq!(
                restored["nodes"][node]["node_pid"],
                original["nodes"][node]["node_pid"]
            );
            assert_eq!(
                restored["nodes"][node]["app_pid"],
                original["nodes"][node]["app_pid"]
            );
        }
        cluster.kill_node("kill-secondary", 2).await?;
        assert!(data_contact(&endpoint, b"write 2\n").contains("committed=2"));
        cluster
            .execute(command("down-secondary", "node-down", Some(2)))
            .await?;
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    for proof in &cluster.fenced_nodes {
        let child = cluster
            .manager
            .children
            .iter()
            .find(|child| child.launch.node == proof.node)
            .unwrap();
        assert_eq!(
            child
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.profile.as_ref()),
            proof.profile.as_ref(),
        );
    }
    result.unwrap().unwrap();
}

#[tokio::test]
async fn owned_stop_and_kill_controls_never_retarget_a_restarted_node() {
    let fixture = Fixture::new("owned-node-controls");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster
        .set_recovery_mode(crate::RecoveryMode::Manual)
        .unwrap();
    cluster.start().await.unwrap();
    let result = peer_idle_catch(async {
        assert!(cluster.start_with_ra_store().await.is_err());
        let original = cluster.status()["nodes"][0].clone();
        let partition = original["partition"].as_str().unwrap();
        let pid = cluster.manager.children[0].node_pid;
        cluster.manager.children[0].node_pid += 1;
        assert!(cluster.kill_node("foreign-owner", 1).await.is_err());
        cluster.manager.children[0].node_pid = pid;
        assert!(cluster.kill_node("zero-node", 0).await.is_err());
        cluster.create_partition("create", partition, 1).await?;
        cluster
            .wait_operation("create", Duration::from_secs(12))
            .await?;
        let stop = cluster.stop_node("stop", 1).await?;
        assert_eq!(stop["forced"], false);
        assert_eq!(stop["node_down"], "not_reported");
        assert!(cluster.status()["node_failures"]
            .as_array()
            .unwrap()
            .is_empty());
        assert_eq!(cluster.wait_operation("stop", Duration::ZERO).await?, stop);
        cluster
            .execute(command("down", "node-down", Some(1)))
            .await?;
        assert!(cluster.prepare_ra_restart(1).await.is_err());
        assert!(!cluster.manager.children[0].launch.ra_path().exists());
        assert_eq!(
            cluster.wait_operation("down", Duration::ZERO).await?["state"],
            "down"
        );
        cluster
            .execute(command("restart", "restart-node", Some(1)))
            .await?;
        let restarted = cluster.status()["nodes"][0].clone();
        assert_ne!(restarted["node_instance"], original["node_instance"]);
        assert_eq!(cluster.stop_node("stop", 1).await?, stop);
        assert!(cluster.kill_node("stop", 1).await.is_err());
        cluster
            .create_partition("after-replay", partition, 1)
            .await?;
        cluster
            .wait_operation("after-replay", Duration::from_secs(12))
            .await?;
        assert_eq!(
            cluster.status()["nodes"][0]["node_pid"],
            restarted["node_pid"]
        );
        let kill = cluster.kill_node("kill", 1).await?;
        assert_eq!(kill["forced"], true);
        assert_eq!(kill["node_down"], "not_reported");
        cluster
            .execute(command("down-again", "node-down", Some(1)))
            .await?;
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn operation_wait_deadline_does_not_cancel_or_complete_pending_work() {
    let fixture = Fixture::new("operation-wait-deadline");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster.manager.ledger.operations.push(fm::Operation {
        command: command("pending", "create", Some(1)).request().unwrap(),
        outcome: crate::OperationOutcome::new("pending", crate::OperationState::Pending),
    });
    assert!(cluster
        .wait_operation("pending", Duration::from_millis(10))
        .await
        .unwrap_err()
        .contains("does not cancel"));
    assert_eq!(cluster.manager.ledger.result("pending")["state"], "pending");
    assert!(cluster
        .wait_operation("missing", Duration::ZERO)
        .await
        .unwrap_err()
        .contains("not retained"));
    assert!(cluster
        .wait_operation("pending", Duration::MAX)
        .await
        .is_err());
    cluster.manager.ledger.complete(
        "pending",
        crate::OperationOutcome::new("pending", crate::OperationState::Complete),
    );
    assert_eq!(
        cluster
            .wait_operation("pending", Duration::ZERO)
            .await
            .unwrap()["state"],
        "complete"
    );
    assert_eq!(cluster.manager.ledger.operations.len(), 1);
    assert_eq!(cluster.shutdown().await["clean"], true);
}

#[tokio::test]
async fn operation_wait_reports_original_failure_uncertainty_and_cancellation() {
    let fixture = Fixture::new("operation-wait-failure");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    for state in [
        crate::OperationState::Failed,
        crate::OperationState::Unknown,
        crate::OperationState::Cancelled,
        crate::OperationState::Rejected,
    ] {
        let name = serde_json::to_value(state).unwrap();
        let name = name.as_str().unwrap();
        cluster.manager.ledger.operations.push(fm::Operation {
            command: command(name, "create", Some(1)).request().unwrap(),
            outcome: crate::OperationOutcome::new(name, state).with_error("original owner ended"),
        });
        let error = cluster
            .wait_operation(name, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(
            error.contains(name) && error.contains("original owner ended"),
            "{error}"
        );
    }
    assert_eq!(cluster.shutdown().await["clean"], true);
}

fn proof(ledger: &Ledger, index: usize) -> NodeDownReceipt {
    let p = &ledger.placements[index];
    NodeDownReceipt {
        deployment: p.launch.deployment.clone(),
        session: p.launch.session.clone(),
        node: p.launch.node.clone(),
        node_pid: 555,
        profile: p.profile.clone(),
        node_group_drained: true,
        app_group_drained: true,
    }
}

#[test]
fn reserved_stateless_inventory_rejects_foreign_reports_and_replays_only_exact_drops() {
    let mut ledger = ledger();
    ledger.begin_creation(0, "create").unwrap();
    ledger.record_node_down(0, proof(&ledger, 0)).unwrap();
    let launch = ledger.prepare_restart_at(0, Some(500)).unwrap();
    let failure = &ledger.node_failures[0];
    let mut fixed = failure.body.clone().unwrap();
    assert!(fm::RestartInventory::new(failure, None, &launch, None).is_err());
    assert!(fm::RestartInventory::new(failure, None, &launch, Some((&fixed, false))).is_err());
    fixed.replica = dropped_replica(&fixed.replica);
    fixed.replica.node = launch.node.clone();
    assert!(fm::RestartInventory::new(failure, None, &launch, Some((&fixed, true))).is_err());
    let inventory =
        fm::RestartInventory::new(failure, None, &launch, Some((&fixed, false))).unwrap();
    let mut report = ReplicaUp {
        last: true,
        ..Default::default()
    };
    assert!(inventory.reply(&report).is_err());
    report.dropped.0.push(FailoverUnitInfo {
        service: fixed.service.clone(),
        unit: fixed.unit.clone(),
        replicas: ObjectArray(vec![ReplicaInfo {
            description: fixed.replica.clone(),
            intermediate_role: NativeReplicaRole::None,
        }]),
        ..Default::default()
    });
    for case in 0..5 {
        let mut foreign = report.clone();
        let info = &mut foreign.dropped.0[0];
        match case {
            0 => info.replicas.0[0].description.node = failure.receipt.node.clone(),
            1 => info.replicas.0[0].description.instance += 1,
            2 => info.unit.current.configuration += 1,
            3 => info.service.instance += 1,
            _ => foreign.last = false,
        }
        assert!(inventory.reply(&foreign).is_err(), "case {case}");
    }
    let mut removal = RemoveInstanceReply {
        unit: fixed.unit,
        replica: fixed.replica,
        error: 0,
    };
    assert!(inventory.removed(&removal));
    removal.replica.node = failure.receipt.node.clone();
    assert!(!inventory.removed(&removal));
    ledger.install_node_restart(0, launch).unwrap();
    let placement = &mut ledger.placements[0];
    placement.restart_inventory = Some(inventory);
    placement.link_alive = true;
    placement.bootstrap = Bootstrap::FinalUpload;
    let reply = ledger.report(0, &report).unwrap().unwrap();
    assert!(reply.last && reply.dropped.0.is_empty());
    assert_eq!(reply.replicas, report.dropped);
    ledger.placements[0].bootstrap = Bootstrap::RestartRemoval;
    assert_eq!(ledger.report(0, &report).unwrap(), Some(reply));
}

#[test]
fn node_down_retires_the_control_owner_without_erasing_its_logical_node_policy() {
    let mut ledger = ledger();
    let node = admitted_node_record(&ledger.placements[0]);
    let key = crate::model::node_key(&node.instance);
    ledger.catalog.nodes.insert(key.clone(), node);
    ledger
        .accept(command("deactivate", "deactivate", Some(1)))
        .unwrap();
    let intent = ledger.catalog.nodes[&key].activation_intent.clone();
    let receipt = proof(&ledger, 0);
    ledger.record_node_down(0, receipt).unwrap();
    assert_eq!(ledger.result("deactivate")["state"], "unknown");
    assert!(ledger.placements[0].status()["node_control_pending"].is_null());
    assert_eq!(ledger.catalog.nodes[&key].activation_intent, intent);
    assert!(!ledger.catalog.nodes[&key].is_up);
}

fn completed(body: &DoReconfiguration) -> ConfigurationReply {
    let mut reply = ConfigurationReply {
        unit: body.configuration.unit.clone(),
        replicas: body.configuration.replicas.clone(),
        error: 0,
    };
    reply.unit.previous = Epoch::default();
    reply.replicas.0.retain(|r| r.current_role.is_active());
    for replica in &mut reply.replicas.0 {
        if replica.current_role != NativeReplicaRole::Primary {
            replica.service_endpoint.clear();
        } else if replica.previous_role != NativeReplicaRole::Primary {
            replica.service_endpoint = "127.0.0.1:23459".into();
        }
        replica.previous_role = NativeReplicaRole::None;
    }
    reply
}

#[test]
fn node_down_removal_stays_unknown_after_a_survivor_drops() {
    for index in [0, 1] {
        for node_down in [false, true] {
            let mut ledger = configured_ledger(3, 2);
            ledger.record_node_down(2, proof(&ledger, 2)).unwrap();
            let request = ledger.reconfigure_node_down(2).unwrap().unwrap();
            if node_down {
                ledger
                    .record_node_down(index, proof(&ledger, index))
                    .unwrap();
            } else {
                let report = stateful_loss_report(&ledger.placements[index]);
                assert!(ledger.report(index, &report).unwrap().is_some());
                assert!(ledger.placements[index].link_alive);
            }
            let before = ledger.current_membership().unwrap();
            assert!(ledger
                .configuration_retry(Instant::now() + Duration::from_secs(11))
                .is_none());
            ledger.configuration_reply(0, completed(&request)).unwrap();
            assert_eq!(ledger.configuration_status()["state"], "unknown");
            assert!(ledger.swap.as_ref().unwrap().reply.is_none());
            assert_eq!(ledger.current_membership().unwrap(), before);
            assert!(ledger.configured_restart_predecessor(2).is_err());
        }
    }
}

#[test]
fn node_down_removal_rejects_replaced_survivors_on_retry_and_completion() {
    let mut ledger = configured_ledger(3, 2);
    ledger.record_node_down(2, proof(&ledger, 2)).unwrap();
    let request = ledger.reconfigure_node_down(2).unwrap().unwrap();
    let reply = completed(&request);
    for index in [0, 1] {
        for case in 0..6 {
            let mut stale = ledger.clone();
            let placement = &mut stale.placements[index];
            match case {
                0 => placement.incarnation += 1,
                1 => placement.replica += 100,
                2 => placement.launch.node.instance += 1,
                3 => {
                    placement
                        .observed_unit
                        .as_mut()
                        .unwrap()
                        .current
                        .configuration += 1
                }
                4 => placement
                    .observed_replica
                    .as_mut()
                    .unwrap()
                    .replication_endpoint
                    .clear(),
                _ => stale
                    .catalog
                    .edit_replica(&reply.unit.id, &placement.launch.node, |r| {
                        r.description.instance += 1;
                    })
                    .unwrap(),
            }
            let before = stale.current_membership().unwrap();
            assert!(
                stale
                    .configuration_retry(Instant::now() + Duration::from_secs(11))
                    .is_none(),
                "survivor {index}, case {case}"
            );
            stale.configuration_reply(0, reply.clone()).unwrap();
            assert!(stale.swap.as_ref().unwrap().reply.is_none());
            assert_eq!(stale.current_membership().unwrap(), before);
            assert!(stale.configured_restart_predecessor(2).is_err());
        }
    }
}

#[test]
fn node_down_removal_replay_cannot_change_the_surviving_primary_endpoint() {
    let mut ledger = configured_ledger(3, 2);
    ledger.record_node_down(2, proof(&ledger, 2)).unwrap();
    let request = ledger.reconfigure_node_down(2).unwrap().unwrap();
    let reply = completed(&request);
    let mut foreign = reply.clone();
    let primary = foreign
        .replicas
        .0
        .iter_mut()
        .find(|r| r.current_role == NativeReplicaRole::Primary)
        .unwrap();
    primary.service_endpoint = "127.0.0.1:1".into();
    ledger.configuration_reply(0, foreign).unwrap();
    assert!(ledger.swap.as_ref().unwrap().reply.is_none());
    assert!(ledger.configured_restart_predecessor(2).is_err());
    assert_eq!(
        ledger.configuration_retry(Instant::now() + Duration::from_secs(11)),
        Some(request)
    );
    ledger.configuration_reply(0, reply).unwrap();
    ledger.configured_restart_predecessor(2).unwrap();
}

#[test]
fn configured_inventory_requires_exact_completed_removal_or_promotion() {
    for lost in [0, 1] {
        let mut ledger = configured_ledger(3, 2);
        ledger.record_node_down(lost, proof(&ledger, lost)).unwrap();
        let request = ledger.reconfigure_node_down(lost).unwrap().unwrap();
        assert!(ledger.configured_restart_predecessor(lost).is_err());
        ledger
            .configuration_reply(ledger.configuration_target_index(), completed(&request))
            .unwrap();
        ledger.configured_restart_predecessor(lost).unwrap();
        let primary = ledger.primary_index();
        ledger.placements[lost].launch.peers.reverse();
        // The original launch can predate a surviving peer's own rejoin.
        let promoted = ledger.placements[primary].launch.node.clone();
        ledger.placements[lost]
            .launch
            .peers
            .iter_mut()
            .find(|p| p.node == promoted)
            .unwrap()
            .node
            .instance -= 1;
        let reserved = ledger.placements[lost].launch.node.instance + 1;
        let launch = ledger.prepare_restart_at(lost, Some(reserved)).unwrap();
        assert_eq!(launch.peers[0].node, ledger.placements[primary].launch.node);
        assert_eq!(
            launch.survivor_epoch,
            Some(request.configuration.unit.current)
        );
        let mut stale = ledger.clone();
        stale.placements[primary].endpoint = None;
        assert!(stale.configured_restart_predecessor(lost).is_err());
        let mut stale = ledger.clone();
        let promoted = stale
            .swap
            .as_mut()
            .unwrap()
            .body
            .configuration
            .replicas
            .0
            .iter_mut()
            .find(|r| r.current_role == NativeReplicaRole::Primary)
            .unwrap();
        promoted.previous_role = if lost == 0 {
            NativeReplicaRole::Primary
        } else {
            NativeReplicaRole::Secondary
        };
        assert!(stale.configured_restart_predecessor(lost).is_err());
        let mut stale = ledger.clone();
        stale.placements[2]
            .observed_unit
            .as_mut()
            .unwrap()
            .current
            .configuration -= 1;
        assert!(stale.configured_restart_predecessor(lost).is_err());
        let mut stale = ledger.clone();
        stale.node_failures[0]
            .body
            .as_mut()
            .unwrap()
            .replica
            .instance += 1;
        assert!(stale.configured_restart_predecessor(lost).is_err());
        let mut stale = ledger.clone();
        stale
            .swap
            .as_mut()
            .unwrap()
            .body
            .configuration
            .unit
            .previous
            .configuration -= 1;
        assert!(stale.configured_restart_predecessor(lost).is_err());
        ledger.placements[2].link_alive = false;
        assert!(ledger.configured_restart_predecessor(lost).is_err());
    }
}

#[test]
fn cold_data_loss_recovery_rejects_unproved_or_unsupported_losses_without_starting_work() {
    for (target, minimum, failed, missing_proof, unknown_survivor, persisted) in [
        (3, 2, [0, 2], true, false, false),
        (3, 2, [0, 2], false, true, false),
        (3, 2, [1, 2], false, false, false),
        (3, 2, [0, 0], false, false, false),
        (4, 2, [0, 2], false, false, false),
        (3, 2, [0, 2], false, false, true),
    ] {
        let mut ledger = configured_ledger(target, minimum);
        let partition = ledger.placements[0].launch.partition.clone();
        let losses = failed.map(|index| replica_ref(&ledger, index)).to_vec();
        if persisted {
            ledger
                .catalog
                .services
                .values_mut()
                .next()
                .unwrap()
                .description
                .persisted = true;
        }
        for (number, index) in failed.into_iter().enumerate() {
            if missing_proof && number == 1 {
                ledger.lost(index, "transport closure is not physical fencing".into());
            } else {
                let evidence = proof(&ledger, index);
                ledger.record_node_down(index, evidence).unwrap();
            }
        }
        if unknown_survivor {
            ledger.lost(1, "survivor transport authority was lost".into());
        }
        let retained = ledger.operations.len();
        assert!(ledger
            .accept(Command::new(
                "recover",
                CommandAction::RecoverPartitionDataLoss { partition, losses }
            ))
            .is_err());
        assert!(ledger.swap.is_none());
        assert!(ledger.repair.is_none());
        assert_eq!(ledger.operations.len(), retained);
    }
}

#[test]
fn cold_recovery_derives_loss_count_and_sizes_from_current_membership() {
    for (target, minimum, members) in [(2, 1, 2), (3, 3, 3), (4, 2, 4), (5, 3, 3), (64, 32, 64)] {
        let mut ledger = configured_ledger(target, minimum);
        ledger
            .catalog
            .units
            .values_mut()
            .next()
            .unwrap()
            .replicas
            .truncate(members);
        let partition = ledger.placements[0].launch.partition.clone();
        let failed: Vec<_> = (0..members).filter(|index| *index != 1).collect();
        let losses: Vec<_> = failed
            .iter()
            .map(|index| replica_ref(&ledger, *index))
            .collect();
        for index in failed {
            let evidence = proof(&ledger, index);
            ledger.record_node_down(index, evidence).unwrap();
        }
        let Accepted::Reconfigure(request) = ledger
            .accept(Command::new(
                "recover",
                CommandAction::RecoverPartitionDataLoss {
                    partition: partition.clone(),
                    losses: losses.clone(),
                },
            ))
            .unwrap()
        else {
            panic!("explicit cold reconfiguration required");
        };
        assert_eq!(request.configuration.replicas.0.len(), members);
        assert_eq!(request.configuration.unit.target, target);
        assert_eq!(request.configuration.unit.minimum, minimum);
        assert_eq!(
            request
                .configuration
                .replicas
                .0
                .iter()
                .filter(|replica| replica.current_role == NativeReplicaRole::Primary)
                .count(),
            1
        );
        assert!(ledger
            .accept(Command::new(
                "duplicate-epoch",
                CommandAction::RecoverPartitionDataLoss { partition, losses }
            ))
            .is_err());
        let mut reply = completed(&request);
        ledger.configuration_reply(1, reply.clone()).unwrap();
        assert!(ledger.swap.as_ref().unwrap().reply.is_none());
        let [survivor] = reply.replicas.0.as_mut_slice() else {
            panic!("cold recovery must leave exactly one survivor");
        };
        survivor.first_lsn = 0;
        survivor.last_lsn = 0;
        ledger.configuration_reply(1, reply).unwrap();
        ledger.refresh_scenario_operations();
        assert_eq!(ledger.result("recover")["phase"], "data_loss_resolved");
        assert!(ledger.repair.is_none());
    }
}

#[test]
fn node_down_rejects_stale_failed_primary_before_starting_promotion() {
    let mut ledger = configured_ledger(3, 2);
    let admitted = ledger.current_membership().unwrap();
    ledger.record_node_down(0, proof(&ledger, 0)).unwrap();
    for case in 0..4 {
        let mut stale = ledger.clone();
        let failed = stale.node_failures[0].body.as_mut().unwrap();
        match case {
            0 => failed.replica.id += 1,
            1 => failed.replica.instance += 1,
            2 => failed.replica.current_role = NativeReplicaRole::Secondary,
            _ => failed.unit.current.configuration -= 1,
        }
        assert!(stale.reconfigure_node_down(0).is_err());
        assert_eq!(stale.current_membership().unwrap(), admitted);
        assert!(stale.swap.is_none());
    }
}

#[test]
fn node_down_intent_uses_canonical_membership_not_archived_reply() {
    let mut ledger = configured_ledger(3, 2);
    ledger
        .configuration
        .as_mut()
        .unwrap()
        .reply
        .as_mut()
        .unwrap()
        .replicas
        .0
        .clear();
    let evidence = proof(&ledger, 0);
    let key = crate::model::node_key(&evidence.node);
    ledger.catalog.nodes.insert(
        key.clone(),
        crate::model::NodeInfo {
            instance: evidence.node.clone(),
            description: NodeDescription::default(),
            is_up: true,
            replica_uploaded: true,
            activated: true,
            activation_sequence: 1,
            activation_intent: None,
            state_removed: false,
            last_updated: std::time::SystemTime::now(),
        },
    );
    ledger.record_node_down(0, evidence).unwrap();
    assert!(!ledger.catalog.nodes[&key].is_up);
    let request = ledger.reconfigure_node_down(0).unwrap().unwrap();
    assert_eq!(request.configuration.replicas.0.len(), 3);
    assert_eq!(ledger.configuration_target_index(), 1);
}

#[test]
fn confirmed_node_down_reconfigures_without_the_dead_link_and_rejoin_is_incarnation_bound() {
    for (minimum, lost) in [(2, 0), (2, 2), (3, 0), (3, 2)] {
        let mut ledger = configured_ledger(3, minimum);
        assert!(ledger
            .accept(command("unproved-down", "node-down", Some(1)))
            .is_err());
        let proof = proof(&ledger, lost);
        let reference = replica_ref(&ledger, lost);
        let partition = ledger.placements[lost].launch.partition.clone();
        ledger.lost(lost, "transport closure is only uncertainty".into());
        assert_eq!(ledger.placements[lost].observed, Observed::Unknown);
        assert!(ledger
            .start_primary_failover(Instant::now())
            .unwrap()
            .is_none());
        assert!(ledger
            .record_node_down(lost, proof.clone())
            .unwrap()
            .is_none());
        let Accepted::Reconfigure(request) = ledger
            .accept(Command {
                op: "reconfigure".into(),
                action: "reconfigure-partition".into(),
                partition: Some(partition),
                predecessor: Some(reference),
                ..Command::default()
            })
            .unwrap()
        else {
            panic!("explicit Node reconfiguration required");
        };
        assert_eq!(ledger.placements[lost].observed, Observed::Down);
        assert!(!ledger.placements[lost].link_alive);
        assert!(ledger.prepare_node_restart(lost).is_err());
        assert!(
            !request
                .configuration
                .replicas
                .0
                .iter()
                .find(|r| r.node == proof.node)
                .unwrap()
                .up
        );
        let primary = ledger.configuration_target_index();
        assert_ne!(primary, lost);
        ledger
            .configuration_reply(primary, completed(&request))
            .unwrap();
        assert_eq!(ledger.configuration_status()["ready"], true);
        let launch = ledger.prepare_node_restart(lost).unwrap();
        assert_eq!(launch.node.id, proof.node.id);
        assert!(launch.node.instance > proof.node.instance);
        let previous = ledger.placements[lost].launch.clone();
        assert_ne!(launch.directory, previous.directory);
        assert_ne!(launch.session, previous.session);
        ledger.install_node_restart(lost, launch.clone()).unwrap();
        let mut actual = profile(&launch);
        actual.service = launch.profile.service().into();
        actual.service_type = fixed_type_for(launch.profile);
        ledger.placements[lost].bootstrap = Bootstrap::Metadata;
        ledger.placements[lost].link_alive = true;
        ledger.placements[lost].admit_profile(actual).unwrap();
        assert!(ledger
            .record_node_down(lost, proof.clone())
            .unwrap()
            .is_none());
        assert_eq!(ledger.placements[lost].launch.node, launch.node);
        assert!(ledger.placements[lost].link_alive);
        assert!(ledger.record_node_down((lost + 1) % 3, proof).is_err());
        assert!(ledger.begin_node_replica_rebuild(lost, lost).unwrap());
        let build = ledger.repair.as_ref().unwrap().build.body.clone();
        let mut replica = build.replica.clone();
        replica.state = NativeReplicaState::Ready;
        replica.first_lsn = 0;
        replica.last_lsn = 0;
        replica.replication_endpoint = "127.0.0.1:23460".into();
        ledger
            .idle_reply(
                primary,
                AddReplicaReply {
                    unit: build.unit,
                    replica,
                    error: 0,
                },
            )
            .unwrap();
        let restore = ledger
            .start_repair_configuration(Instant::now())
            .unwrap()
            .unwrap();
        if minimum == 3 {
            assert!(restore.configuration.replicas.0.iter().any(|replica| {
                replica.node == previous.node
                    && replica.previous_role == NativeReplicaRole::Secondary
                    && replica.current_role == NativeReplicaRole::None
                    && !replica.up
            }));
        }
        ledger
            .configuration_reply(primary, completed(&restore))
            .unwrap();
        assert_eq!(ledger.configuration_status()["ready"], true);
        assert_eq!(ledger.placements[lost].observed, Observed::Running);
        assert!(
            ledger.placements[lost]
                .observed_replica
                .as_ref()
                .unwrap()
                .node
                == launch.node
        );
    }
}

#[test]
fn node_down_requires_explicit_metadata_and_never_fabricates_surviving_quorum() {
    let mut ledger = configured_ledger(3, 3);
    let first_proof = proof(&ledger, 0);
    assert!(ledger.record_node_down(0, first_proof).unwrap().is_none());
    assert_eq!(ledger.placements[0].observed, Observed::Down);
    assert_eq!(ledger.configuration_status()["ready"], false);
    assert!(ledger.prepare_node_restart(0).is_err());
    let request = ledger.reconfigure_node_down(0).unwrap().unwrap();
    assert_eq!(request.configuration.replicas.0.len(), 3);
    assert!(request
        .configuration
        .replicas
        .0
        .iter()
        .any(|replica| !replica.up));
    assert_eq!(
        ledger
            .configuration
            .as_ref()
            .unwrap()
            .body
            .configuration
            .unit
            .minimum,
        3
    );
    let mut ledger = configured_ledger(5, 3);
    let proof = proof(&ledger, 0);
    ledger.lost(1, "transport loss is not confirmed node death".into());
    assert!(ledger.record_node_down(0, proof).unwrap().is_none());
    assert!(ledger.reconfigure_node_down(0).is_err());
    assert_eq!(ledger.placements[1].observed, Observed::Unknown);
    assert!(ledger.placements[1].node_down.is_none());
    assert!(ledger.node_failures[0]
        .recovery_error
        .as_ref()
        .unwrap()
        .contains("every other member live"));
}

#[test]
fn unused_spare_node_failure_does_not_invalidate_ready_membership() {
    let mut ledger = configured_ledger_in_pool(3, 2, 4);
    let proof = proof(&ledger, 3);
    assert!(ledger.record_node_down(3, proof).unwrap().is_none());
    assert_eq!(ledger.configuration_status()["ready"], true);
    let successor = ledger.prepare_node_restart(3).unwrap();
    ledger.install_node_restart(3, successor).unwrap();
    assert_eq!(ledger.restart_desired(3).unwrap(), fm::Desired::Absent);
}

#[test]
fn scoped_control_schema_rejects_mixed_fields_and_unproved_failure() {
    let mut ledger = configured_ledger(3, 3);
    ledger.recovery_mode = crate::RecoveryMode::Manual;
    let predecessor = replica_ref(&ledger, 0);
    let partition = ledger.placements[0].launch.partition.clone();
    let request = Command {
        op: "rebuild".into(),
        action: "rebuild-replica".into(),
        node: Some(1),
        partition: Some(partition),
        predecessor: Some(predecessor),
        ..Command::default()
    };
    let bytes = serde_json::to_vec(&request).unwrap();
    assert_eq!(serde_json::from_slice::<Command>(&bytes).unwrap(), request);
    let mut mixed = request.clone();
    mixed.action = "node-down".into();
    assert!(mixed.validate().is_err());
    let mut missing = request.clone();
    missing.predecessor = None;
    assert!(missing.validate().is_err());
    ledger.lost(0, "socket closure is not a NodeDown receipt".into());
    assert!(ledger.accept(request).is_err());
    assert!(ledger.repair.is_none());
}

#[test]
fn manual_node_recovery_is_scoped_retained_and_preserves_minimum() {
    for lost in [0, 2] {
        let mut ledger = configured_ledger(3, 3);
        ledger.recovery_mode = crate::RecoveryMode::Manual;
        let partition = ledger.placements[lost].launch.partition.clone();
        let predecessor = replica_ref(&ledger, lost);
        let fence = proof(&ledger, lost);
        assert!(ledger
            .record_node_down(lost, fence.clone())
            .unwrap()
            .is_none());
        assert!(ledger.swap.is_none());
        assert!(ledger.repair.is_none());
        assert!(ledger.prepare_node_restart(lost).is_err());
        let reconfigure = Command {
            op: "reconfigure".into(),
            action: "reconfigure-partition".into(),
            partition: Some(partition.clone()),
            predecessor: Some(predecessor.clone()),
            ..Command::default()
        };
        let mut foreign = reconfigure.clone();
        foreign.partition = Some(uuid::Uuid::new_v4().to_string());
        assert!(ledger.accept(foreign).is_err());
        let mut stale = reconfigure.clone();
        stale.predecessor.as_mut().unwrap().node_instance += 1;
        assert!(ledger.accept(stale).is_err());
        let Accepted::Reconfigure(request) = ledger.accept(reconfigure.clone()).unwrap() else {
            panic!("explicit survivor reconfiguration required");
        };
        assert_eq!(request.configuration.unit.minimum, 3);
        assert_eq!(
            request
                .configuration
                .replicas
                .0
                .iter()
                .filter(|r| r.current_role.is_active())
                .count(),
            3
        );
        assert_eq!(
            request
                .configuration
                .replicas
                .0
                .iter()
                .filter(|r| r.up)
                .count(),
            2
        );
        assert!(matches!(
            ledger.accept(reconfigure.clone()).unwrap(),
            Accepted::Duplicate(_)
        ));
        let primary = ledger.configuration_target_index();
        ledger
            .configuration_reply(primary, completed(&request))
            .unwrap();
        ledger.refresh_scenario_operations();
        assert_eq!(ledger.result("reconfigure")["state"], "complete");
        let launch = ledger.prepare_node_restart(lost).unwrap();
        ledger.install_node_restart(lost, launch.clone()).unwrap();
        ledger.placements[lost].bootstrap = Bootstrap::Metadata;
        ledger.placements[lost].link_alive = true;
        let mut actual = profile(&launch);
        actual.service = launch.profile.service().into();
        actual.service_type = fixed_type_for(launch.profile);
        ledger.placements[lost].admit_profile(actual).unwrap();
        assert!(ledger.repair.is_none());
        let rebuild = Command {
            op: "rebuild".into(),
            action: "rebuild-replica".into(),
            node: Some((lost + 1) as u8),
            partition: Some(partition),
            predecessor: Some(predecessor),
            ..Command::default()
        };
        assert!(matches!(
            ledger.accept(rebuild.clone()).unwrap(),
            Accepted::Build
        ));
        let owner = ledger.repair.as_ref().unwrap().build.body.clone();
        assert!(matches!(
            ledger.accept(rebuild.clone()).unwrap(),
            Accepted::Duplicate(_)
        ));
        assert_eq!(ledger.repair.as_ref().unwrap().build.body, owner);
        let mut changed = rebuild.clone();
        changed.node = Some(((lost + 1) % 3 + 1) as u8);
        assert!(ledger.accept(changed).is_err());
        let mut replica = owner.replica.clone();
        replica.state = NativeReplicaState::Ready;
        replica.replication_endpoint = "127.0.0.1:23460".into();
        ledger
            .idle_reply(
                primary,
                AddReplicaReply {
                    unit: owner.unit,
                    replica,
                    error: 0,
                },
            )
            .unwrap();
        let admission = ledger
            .start_repair_configuration(Instant::now())
            .unwrap()
            .unwrap();
        assert_eq!(admission.configuration.unit.minimum, 3);
        assert_eq!(
            admission
                .configuration
                .replicas
                .0
                .iter()
                .filter(|r| r.current_role.is_active())
                .count(),
            3
        );
        ledger
            .configuration_reply(primary, completed(&admission))
            .unwrap();
        ledger.refresh_scenario_operations();
        assert_eq!(ledger.result("rebuild")["state"], "complete");
        assert_eq!(ledger.configuration_status()["ready"], true);
        let mut another = rebuild;
        another.op = "stale-rebuild".into();
        assert!(ledger.accept(another).is_err());
    }
}

#[test]
fn scoped_supersession_binds_pending_removal_and_failed_primary_without_reviving_lost_authority() {
    for lose_authority in [false, true] {
        let mut ledger = configured_ledger(5, 3);
        ledger.recovery_mode = crate::RecoveryMode::Manual;
        let partition = ledger.placements[0].launch.partition.clone();
        let secondary = replica_ref(&ledger, 1);
        let primary = replica_ref(&ledger, 0);
        for index in [1, 0] {
            let old = ledger.placements[index].observed_body().unwrap();
            ledger
                .report(index, &stateful_loss_report(&ledger.placements[index]))
                .unwrap();
            ledger
                .reply(
                    index,
                    AddInstanceReply {
                        unit: old.unit,
                        replica: dropped_replica(&old.replica),
                        error: 0,
                    },
                    true,
                )
                .unwrap();
            if index == 1 {
                assert!(matches!(
                    ledger
                        .accept(Command {
                            op: "remove-secondary".into(),
                            action: "rebuild-replica".into(),
                            partition: Some(partition.clone()),
                            predecessor: Some(secondary.clone()),
                            node: Some(2),
                            ..Command::default()
                        })
                        .unwrap(),
                    Accepted::Reconfigure(_)
                ));
            }
        }
        ledger.refresh_scenario_operations();
        assert_eq!(ledger.result("remove-secondary")["state"], "unknown");
        let reconfigure = Command {
            op: "supersede-primary".into(),
            action: "reconfigure-partition".into(),
            partition: Some(partition),
            predecessor: Some(primary),
            operation: Some("remove-secondary".into()),
            ..Command::default()
        };
        let mut unbound = reconfigure.clone();
        unbound.operation = None;
        assert!(ledger.accept(unbound).is_err());
        let mut wrong = reconfigure.clone();
        wrong.predecessor = Some(secondary);
        assert!(ledger.accept(wrong).is_err());
        let mut missing = reconfigure.clone();
        missing.operation = Some("missing".into());
        assert!(ledger.accept(missing).is_err());
        assert!(ledger.swap.is_none());
        assert!(!ledger.repair.as_ref().unwrap().host_requested);
        if lose_authority {
            ledger.lost(4, "original control authority lost".into());
            assert!(ledger.accept(reconfigure).is_err());
            assert!(ledger.swap.is_none());
        } else {
            assert!(matches!(
                ledger.accept(reconfigure.clone()).unwrap(),
                Accepted::Reconfigure(_)
            ));
            assert_eq!(ledger.result("remove-secondary")["state"], "superseded");
            assert_eq!(
                ledger.result("remove-secondary")["superseded_by"],
                "supersede-primary"
            );
            assert!(matches!(
                ledger.accept(reconfigure).unwrap(),
                Accepted::Duplicate(_)
            ));
            assert_eq!(ledger.result("supersede-primary")["state"], "pending");
            assert!(!ledger.repair_history.last().unwrap().host_requested);
        }
    }
}

#[test]
fn scoped_cancellation_owns_the_exact_pending_rebuild() {
    let mut ledger = configured_ledger(3, 2);
    ledger.recovery_mode = crate::RecoveryMode::Manual;
    let predecessor = replica_ref(&ledger, 0);
    let partition = ledger.placements[0].launch.partition.clone();
    let old = ledger.placements[0].observed_body().unwrap();
    ledger
        .report(0, &stateful_loss_report(&ledger.placements[0]))
        .unwrap();
    ledger
        .reply(
            0,
            AddInstanceReply {
                unit: old.unit,
                replica: dropped_replica(&old.replica),
                error: 0,
            },
            true,
        )
        .unwrap();
    let Accepted::Reconfigure(failover) = ledger
        .accept(Command {
            op: "failover".into(),
            action: "reconfigure-partition".into(),
            partition: Some(partition.clone()),
            predecessor: Some(predecessor.clone()),
            ..Command::default()
        })
        .unwrap()
    else {
        panic!("explicit failover must own native survivor reconfiguration");
    };
    let primary = ledger.configuration_target_index();
    ledger
        .configuration_reply(primary, completed(&failover))
        .unwrap();
    let rebuild = Command {
        op: "rebuild".into(),
        action: "rebuild-replica".into(),
        node: Some(1),
        partition: Some(partition),
        predecessor: Some(predecessor),
        ..Command::default()
    };
    assert!(matches!(ledger.accept(rebuild).unwrap(), Accepted::Build));
    let repair = ledger.repair.as_mut().unwrap();
    repair.profile = Some(repair.old_profile.clone());
    repair.host_requested = true;
    ledger.catalog.propose_replica(&repair.build.body).unwrap();
    ledger.placements[0].loss_reported = false;
    let cancel = Command {
        op: "cancel".into(),
        action: "cancel-rebuild".into(),
        operation: Some("rebuild".into()),
        ..Command::default()
    };
    let mut wrong = cancel.clone();
    wrong.operation = Some("primary".into());
    assert!(ledger.accept(wrong).is_err());
    ledger
        .repair
        .as_mut()
        .unwrap()
        .build
        .body
        .replica
        .node
        .instance += 1;
    assert!(ledger.accept(cancel.clone()).is_err());
    ledger
        .repair
        .as_mut()
        .unwrap()
        .build
        .body
        .replica
        .node
        .instance -= 1;
    let Accepted::Cancel(removal) = ledger.accept(cancel.clone()).unwrap() else {
        panic!("native removal must own cancellation");
    };
    assert!(matches!(
        ledger.accept(cancel).unwrap(),
        Accepted::Duplicate(_)
    ));
    let mut removed = removal.replica;
    removed.state = NativeReplicaState::Dropped;
    removed.replication_endpoint = "127.0.0.1:23460".into();
    ledger
        .idle_removal_reply(
            primary,
            RemoveReplicaReply {
                unit: removal.unit,
                replica: removed,
                error: 0,
            },
        )
        .unwrap();
    ledger.refresh_scenario_operations();
    assert_eq!(ledger.result("cancel")["state"], "complete");
    assert_eq!(ledger.result("rebuild")["state"], "cancelled");
    assert_eq!(ledger.repair_status()["destination_deleted"], false);
    assert_eq!(ledger.repair_status()["disposed"], false);
}

#[tokio::test]
async fn manual_stateless_rejoin_waits_for_partition_scoped_recreation() {
    let fixture = Fixture::new("manual-stateless-rejoin");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    cluster
        .set_recovery_mode(crate::RecoveryMode::Manual)
        .unwrap();
    cluster
        .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
        .await
        .unwrap();
    let result = peer_idle_catch(async {
        let partition = cluster.status()["nodes"][0]["partition"]
            .as_str()
            .unwrap()
            .to_string();
        cluster.create_partition("create", &partition, 1).await?;
        cluster
            .wait_operation("create", Duration::from_secs(12))
            .await?;
        let stopped = cluster.stop_node("stop", 1).await?;
        assert_eq!(stopped["forced"], false);
        assert_eq!(stopped["node_down"], "not_reported");
        assert!(cluster.status()["node_failures"]
            .as_array()
            .unwrap()
            .is_empty());
        cluster
            .execute(command("down", "node-down", Some(1)))
            .await?;
        let predecessor: crate::ReplicaRef =
            serde_json::from_value(cluster.status()["node_failures"][0]["predecessor"].clone())
                .map_err(err)?;
        let restart = cluster
            .execute(command("restart", "restart-node", Some(1)))
            .await?;
        assert_eq!(restart["state"], "complete");
        for _ in 0..10 {
            cluster.drive().await;
        }
        assert_eq!(cluster.status()["nodes"][0]["observed"], "absent");
        let other_partition = cluster.status()["nodes"][1]["partition"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(cluster
            .rebuild_replica("wrong-partition", &other_partition, predecessor.clone(), 1)
            .await
            .is_err());
        cluster
            .rebuild_replica("rebuild", &partition, predecessor.clone(), 1)
            .await?;
        cluster
            .wait_operation("rebuild", Duration::from_secs(12))
            .await?;
        assert_eq!(
            cluster
                .rebuild_replica("rebuild", &partition, predecessor, 1)
                .await?["state"],
            "complete"
        );
        assert!(cluster
            .execute(command("rebuild", "node-down", Some(1)))
            .await
            .is_err());
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn manual_minimum_sized_node_recovery_requires_each_control_and_preserves_data() {
    for (target, lost, separate_fm) in [(3, 2, false), (3, 0, true), (4, 1, false), (4, 0, true)] {
        let fixture = Fixture::new("manual-three-of-three-rejoin");
        let mut config = fixture.config();
        config.profile = ServiceProfile::Stateful {
            target,
            minimum: target,
        };
        config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
        let mut cluster = Cluster::new(config).unwrap();
        cluster
            .set_recovery_mode(crate::RecoveryMode::Manual)
            .unwrap();
        if separate_fm {
            cluster
                .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
                .await
                .unwrap();
        } else {
            cluster.start().await.unwrap();
        }
        let result = peer_idle_catch(async {
            assert!(cluster
                .set_recovery_mode(crate::RecoveryMode::Manual)
                .is_err());
            assert_eq!(cluster.status()["recovery_mode"], "manual");
            let partition = cluster.status()["nodes"][0]["partition"]
                .as_str()
                .unwrap()
                .to_string();
            cluster.create_partition("create", &partition, 1).await?;
            cluster
                .wait_operation("create", Duration::from_secs(30))
                .await?;
            let original = cluster.status();
            let endpoint = original["nodes"][0]["endpoint"]
                .as_str()
                .unwrap()
                .to_string();
            until(&mut cluster, |_| {
                data_contact(&endpoint, b"read\n").starts_with("OK ")
            })
            .await;
            assert!(data_contact(&endpoint, b"write\n").contains("committed=1"));
            until(&mut cluster, |c| {
                (1..target as usize).all(|i| {
                    c.status()["nodes"][i]["retained_work"]["app_observation"]["idle_data"]
                        ["provider"]["last"]
                        == 1
                })
            })
            .await;
            let node = (lost + 1) as u8;
            let killed = cluster.kill_node("kill", node).await?;
            assert_eq!(killed["node_down"], "not_reported");
            assert!(cluster.status()["node_failures"]
                .as_array()
                .unwrap()
                .is_empty());
            cluster
                .execute(command("down", "node-down", Some((lost + 1) as u8)))
                .await?;
            let predecessor: crate::ReplicaRef = serde_json::from_value(
                cluster.status()["node_failures"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|failure| {
                        failure["node"] == node && failure["instance"] == killed["node_instance"]
                    })
                    .unwrap()["predecessor"]
                    .clone(),
            )
            .map_err(err)?;
            for _ in 0..10 {
                cluster.drive().await;
            }
            assert_eq!(cluster.status()["repair"]["state"], "absent");
            assert_eq!(cluster.status()["configuration"]["ready"], false);
            cluster
                .reconfigure_partition("reconfigure", &partition, predecessor.clone())
                .await?;
            cluster
                .wait_operation("reconfigure", Duration::from_secs(30))
                .await?;
            let status = cluster.status();
            let primary = status["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .position(|node| node["endpoint"].as_str().is_some())
                .unwrap();
            let endpoint = status["nodes"][primary]["endpoint"]
                .as_str()
                .unwrap()
                .to_string();
            assert!(data_contact(&endpoint, b"read\n").contains("committed=1"));
            assert!(data_contact(&endpoint, b"write 2\n").contains("committed=2"));
            let restart = cluster
                .execute(command("restart", "restart-node", Some((lost + 1) as u8)))
                .await?;
            assert_eq!(restart["state"], "complete");
            assert_eq!(restart["replica_recovery"], "not_requested");
            for _ in 0..10 {
                cluster.drive().await;
            }
            assert_eq!(cluster.status()["repair"]["state"], "absent");
            assert_eq!(cluster.status()["nodes"][lost]["observed"], "absent");
            let rebuild = cluster
                .rebuild_replica("rebuild", &partition, predecessor.clone(), (lost + 1) as u8)
                .await?;
            assert_eq!(rebuild["state"], "pending");
            assert_eq!(
                cluster
                    .rebuild_replica("rebuild", &partition, predecessor, (lost + 1) as u8)
                    .await?["replica"],
                rebuild["replica"]
            );
            cluster
                .wait_operation("rebuild", Duration::from_secs(30))
                .await?;
            let status = cluster.status();
            assert_eq!(status["replica_set"]["minimum"], target);
            assert_eq!(
                status["operations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|op| op["op"] == "rebuild")
                    .unwrap()["state"],
                "complete"
            );
            assert!(data_contact(&endpoint, b"write 3\n").contains("committed=3"));
            if target == 3 && separate_fm {
                let bundled = cluster.restart_node(node).await?;
                cluster
                    .wait_operation(
                        bundled["rebuild_operation"]
                            .as_str()
                            .ok_or("bundled restart did not retain a rebuild operation")?,
                        Duration::from_secs(30),
                    )
                    .await?;
                let restarted = cluster.status()["nodes"][lost]["node_instance"].clone();
                assert_eq!(
                    cluster.kill_node("kill", node).await?["node_instance"],
                    killed["node_instance"]
                );
                assert_eq!(cluster.status()["nodes"][lost]["node_instance"], restarted);
                assert!(data_contact(&endpoint, b"read\n").contains("committed=3"));
            }
            for node in 0..target as usize {
                if node != lost {
                    assert_eq!(
                        status["nodes"][node]["node_pid"],
                        original["nodes"][node]["node_pid"]
                    );
                    assert_eq!(
                        status["nodes"][node]["app_pid"],
                        original["nodes"][node]["app_pid"]
                    );
                }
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
async fn explicit_stateless_node_controls_preserve_fm_and_use_fresh_owners() {
    let fixture = Fixture::new("explicit-stateless-node-restart");
    let mut cluster = Cluster::new(fixture.config()).unwrap();
    let fm_executable = support::binary("fube-fm", "FUBE_FM_EXE");
    cluster.start_with_fm(&fm_executable).await.unwrap();
    let result = peer_idle_catch(async {
        cluster
            .execute(command("create-one", "create", Some(1)))
            .await?;
        until(&mut cluster, |c| {
            c.status()["nodes"][0]["observed"] == "running"
        })
        .await;
        let original = cluster.status();
        assert!(cluster
            .execute(command("create-one", "restart-node", Some(1)))
            .await
            .is_err());
        assert!(cluster
            .remote
            .as_mut()
            .unwrap()
            .request(management::Operation::FinishNodeRestart { index: usize::MAX })
            .await
            .is_err());
        assert_eq!(
            cluster.status()["nodes"][0]["node_pid"],
            original["nodes"][0]["node_pid"]
        );
        let child = &cluster.manager.children[0];
        let forged_live_fence = NodeDownReceipt {
            deployment: child.launch.deployment.clone(),
            session: child.launch.session.clone(),
            node: child.launch.node.clone(),
            node_pid: child.node_pid,
            profile: child.metadata.as_ref().unwrap().profile.clone(),
            node_group_drained: true,
            app_group_drained: true,
        };
        assert!(cluster
            .remote
            .as_mut()
            .unwrap()
            .request(management::Operation::NodeDown {
                index: 0,
                receipt: forged_live_fence
            })
            .await
            .is_err());
        assert_eq!(cluster.status()["nodes"][0]["observed"], "running");
        assert!(cluster
            .execute(command("live-down", "node-down", Some(1)))
            .await
            .is_err());
        cluster.processes[0]
            .as_mut()
            .unwrap()
            .cleanup()
            .map_err(err)?;
        until(&mut cluster, |c| {
            c.status()["nodes"][0]["observed"] == "unknown"
        })
        .await;
        let down = cluster
            .execute(command("down-one", "node-down", Some(1)))
            .await?;
        assert_eq!(down["state"], "down");
        assert_eq!(cluster.status()["nodes"][0]["observed"], "down");
        let stale_proof = cluster.fenced_nodes[0].clone();
        let partition = original["nodes"][0]["partition"]
            .as_str()
            .unwrap()
            .to_string();
        let predecessor =
            serde_json::from_value(cluster.status()["node_failures"][0]["predecessor"].clone())
                .map_err(err)?;
        assert_eq!(
            cluster
                .execute(command("down-one", "node-down", Some(1)))
                .await?,
            down
        );
        let restart = cluster
            .execute(command("restart-one", "restart-node", Some(1)))
            .await?;
        assert_eq!(cluster.status()["nodes"][0]["observed"], "absent");
        cluster
            .rebuild_replica("rebuild-one", &partition, predecessor, 1)
            .await?;
        cluster
            .wait_operation("rebuild-one", Duration::from_secs(30))
            .await?;
        let current = cluster.status();
        assert_eq!(current["fm"]["pid"], original["fm"]["pid"]);
        assert_ne!(
            current["nodes"][0]["node_pid"],
            original["nodes"][0]["node_pid"]
        );
        assert_ne!(
            current["nodes"][0]["app_pid"],
            original["nodes"][0]["app_pid"]
        );
        assert_eq!(
            current["nodes"][1]["node_pid"],
            original["nodes"][1]["node_pid"]
        );
        assert_eq!(restart["state"], "complete");
        assert_eq!(restart["replica_recovery"], "not_requested");
        assert_eq!(
            cluster
                .execute(command("restart-one", "restart-node", Some(1)))
                .await?["state"],
            "complete"
        );
        let replay = cluster
            .remote
            .as_mut()
            .unwrap()
            .request(management::Operation::NodeDown {
                index: 0,
                receipt: stale_proof.clone(),
            })
            .await?;
        assert_eq!(replay["duplicate"], true);
        assert_eq!(cluster.status()["nodes"][0]["observed"], "running");
        let mut foreign = stale_proof;
        foreign.session = uuid::Uuid::new_v4().to_string();
        assert!(cluster
            .remote
            .as_mut()
            .unwrap()
            .request(management::Operation::NodeDown {
                index: 0,
                receipt: foreign
            })
            .await
            .is_err());
        assert_eq!(
            cluster.status()["nodes"][0]["node_pid"],
            current["nodes"][0]["node_pid"]
        );
        assert!(cluster
            .execute(command("restart-one", "node-down", Some(1)))
            .await
            .is_err());
        assert!(cluster
            .execute(command("unfenced-restart", "restart-node", Some(1)))
            .await
            .is_err());
        cluster.stop_node("stop-live", 1).await?;
        cluster
            .execute(command("down-live", "node-down", Some(1)))
            .await?;
        cluster
            .execute(command("restart-live", "restart-node", Some(1)))
            .await?;
        let predecessor = serde_json::from_value(
            cluster.status()["node_failures"]
                .as_array()
                .unwrap()
                .last()
                .unwrap()["predecessor"]
                .clone(),
        )
        .map_err(err)?;
        cluster
            .rebuild_replica("rebuild-live", &partition, predecessor, 1)
            .await?;
        cluster
            .wait_operation("rebuild-live", Duration::from_secs(30))
            .await?;
        assert_ne!(
            cluster.status()["nodes"][0]["node_pid"],
            current["nodes"][0]["node_pid"]
        );
        assert_eq!(cluster.status()["fm"]["pid"], original["fm"]["pid"]);
        Ok::<(), String>(())
    })
    .await;
    let cleanup = cluster.shutdown().await;
    assert_eq!(cleanup["clean"], true, "{cleanup}");
    result.unwrap().unwrap();
}

#[tokio::test]
async fn explicit_primary_and_secondary_node_restarts_rebuild_data_without_restarting_survivors() {
    for (lost, separate_fm) in [(2, false), (0, true)] {
        let fixture = Fixture::new("explicit-replicated-node-restart");
        let mut config = fixture.config();
        config.profile = ServiceProfile::Stateful {
            target: 3,
            minimum: 2,
        };
        config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
        let mut cluster = Cluster::with_node_pool(config, if separate_fm { 3 } else { 4 }).unwrap();
        if separate_fm {
            cluster
                .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
                .await
                .unwrap();
        } else {
            cluster.start().await.unwrap();
        }
        let result = peer_idle_catch(async {
            cluster
                .execute(command("primary", "create", Some(1)))
                .await?;
            until(&mut cluster, |c| {
                c.status()["configuration"]["ready"] == true
            })
            .await;
            let original = cluster.status();
            let endpoint = original["nodes"][0]["endpoint"]
                .as_str()
                .unwrap()
                .to_string();
            until(&mut cluster, |_| {
                data_contact(&endpoint, b"read\n").starts_with("OK ")
            })
            .await;
            assert!(data_contact(&endpoint, b"write\n").contains("committed=1"));
            until(&mut cluster, |c| {
                (1..3).all(|i| {
                    c.status()["nodes"][i]["retained_work"]["app_observation"]["idle_data"]
                        ["provider"]["last"]
                        == 1
                })
            })
            .await;
            let old = cluster.manager.children[lost].launch.clone();
            cluster.processes[lost]
                .as_mut()
                .unwrap()
                .cleanup()
                .map_err(err)?;
            let down = cluster.node_down((lost + 1) as u8).await?;
            assert_eq!(down["state"], "down");
            let partition = original["nodes"][lost]["partition"]
                .as_str()
                .unwrap()
                .to_string();
            let predecessor =
                serde_json::from_value(cluster.status()["node_failures"][0]["predecessor"].clone())
                    .map_err(err)?;
            cluster
                .reconfigure_partition("reconfigure", &partition, predecessor)
                .await?;
            cluster
                .wait_operation("reconfigure", Duration::from_secs(30))
                .await?;
            let status = cluster.status();
            let primary = status["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .position(|n| n["endpoint"].as_str().is_some())
                .unwrap();
            assert_ne!(primary, lost);
            let endpoint = status["nodes"][primary]["endpoint"]
                .as_str()
                .unwrap()
                .to_string();
            assert!(data_contact(&endpoint, b"read\n").contains("committed=1"));
            assert!(data_contact(&endpoint, b"write 2\n").contains("committed=2"));
            let restarted = cluster.restart_node((lost + 1) as u8).await?;
            cluster
                .wait_operation(
                    restarted["rebuild_operation"].as_str().unwrap(),
                    Duration::from_secs(30),
                )
                .await?;
            let current = cluster.status();
            assert_eq!(current["configuration"]["ready"], true);
            assert_eq!(current["fm"], original["fm"]);
            for i in 0..3 {
                if i == lost {
                    assert_ne!(
                        current["nodes"][i]["node_pid"],
                        original["nodes"][i]["node_pid"]
                    );
                    assert_ne!(
                        current["nodes"][i]["app_pid"],
                        original["nodes"][i]["app_pid"]
                    );
                } else {
                    assert_eq!(
                        current["nodes"][i]["node_pid"],
                        original["nodes"][i]["node_pid"]
                    );
                    assert_eq!(
                        current["nodes"][i]["app_pid"],
                        original["nodes"][i]["app_pid"]
                    );
                }
            }
            assert!(cluster.manager.children[lost].launch.node.instance > old.node.instance);
            assert!(data_contact(&endpoint, b"write 3\n").contains("committed=3"));
            if !separate_fm {
                let first_successor = cluster.manager.children[lost].node_pid;
                cluster.restart_node((lost + 1) as u8).await?;
                until_with_budget(&mut cluster, Duration::from_secs(30), |c| {
                    c.status()["repair"]["ready"] == true
                })
                .await;
                assert_ne!(cluster.manager.children[lost].node_pid, first_successor);
                assert!(data_contact(&endpoint, b"write 4\n").contains("committed=4"));
                let spare = cluster.manager.children[3].node_pid;
                cluster.restart_node(4).await?;
                assert_ne!(cluster.manager.children[3].node_pid, spare);
                assert_eq!(cluster.status()["configuration"]["ready"], true);
                assert_eq!(cluster.status()["nodes"][3]["observed"], "absent");
                assert!(data_contact(&endpoint, b"write 5\n").contains("committed=5"));
            }
            Ok::<(), String>(())
        })
        .await;
        if !matches!(&result, Ok(Ok(()))) {
            eprintln!("NODE_RESTART_STATUS {}", cluster.status());
            for owner in cluster.processes.iter().flatten() {
                eprintln!("NODE_RESTART_LOG {:?}", bounded_logs(owner));
            }
        }
        let cleanup = cluster.shutdown().await;
        assert_eq!(cleanup["clean"], true, "{cleanup}");
        result.unwrap().unwrap();
    }
}
