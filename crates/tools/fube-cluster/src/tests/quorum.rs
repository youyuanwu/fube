use super::*;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

pub(super) struct PausedProcess {
    pid: u32,
    fd: OwnedFd,
    paused: bool,
}

impl PausedProcess {
    pub(super) async fn pause(pid: u32) -> Result<Self> {
        let pid_arg = libc::pid_t::try_from(pid).map_err(err)?;
        // A pidfd keeps later resume bound to this process, even if its PID is reused.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid_arg, 0) };
        if fd < 0 {
            return Err(err(std::io::Error::last_os_error()));
        }
        let fd = libc::c_int::try_from(fd).map_err(err)?;
        // The successful syscall returned a new descriptor owned by this guard.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        let mut application = Self {
            pid,
            fd,
            paused: false,
        };
        application.signal(libc::SIGSTOP)?;
        application.paused = true;
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            let stat = fs::read_to_string(format!("/proc/{pid}/stat")).map_err(err)?;
            if stat
                .rsplit_once(") ")
                .is_some_and(|(_, fields)| fields.split_whitespace().next() == Some("T"))
            {
                return Ok(application);
            }
            if Instant::now() >= deadline {
                return Err(format!("process {pid} did not stop"));
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn signal(&self, signal: libc::c_int) -> Result<()> {
        // Null siginfo requests ordinary delivery through the original process descriptor.
        let result = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                self.fd.as_raw_fd(),
                signal,
                std::ptr::null::<libc::siginfo_t>(),
                0,
            )
        };
        if result < 0 {
            return Err(err(std::io::Error::last_os_error()));
        }
        Ok(())
    }

    pub(super) fn resume(&mut self) -> Result<()> {
        if self.paused {
            self.signal(libc::SIGCONT)?;
            self.paused = false;
        }
        Ok(())
    }

    pub(super) fn reaped(mut self) {
        self.paused = false;
    }

    pub(super) fn kill(mut self) -> Result<()> {
        self.signal(libc::SIGKILL)?;
        self.paused = false;
        Ok(())
    }
}

impl Drop for PausedProcess {
    fn drop(&mut self) {
        if let Err(error) = self.resume() {
            eprintln!("failed to resume owned process {}: {error}", self.pid);
        }
    }
}

#[tokio::test]
async fn sqlite_ra_rebuilt_secondary_can_be_promoted_after_primary_loss() {
    primary_loss_after_rebuild(1).await;
}

#[tokio::test]
async fn sqlite_ra_rebuilt_secondary_supplies_the_surviving_quorum_vote() {
    primary_loss_after_rebuild(2).await;
}

async fn primary_loss_after_rebuild(rebuilt: usize) {
    let fixture = Fixture::new("sqlite-ra-rebuilt-quorum");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful {
        target: 3,
        minimum: 2,
    };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    cluster.start_with_ra_store().await.unwrap();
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
        let node = (rebuilt + 1) as u8;
        let original = replica_ref(&cluster.ledger, rebuilt);
        cluster.kill_node("lose-secondary", node).await?;
        cluster.node_down(node).await?;
        cluster
            .reconfigure_partition("remove", &partition, original.clone())
            .await?;
        cluster.wait_operation("remove", budget).await?;
        cluster.prepare_ra_restart(node).await?;
        cluster.restart_node_infrastructure(node).await?;
        cluster
            .rebuild_replica("rebuild", &partition, original.clone(), node)
            .await?;
        cluster.wait_operation("rebuild", budget).await?;
        let mut retired = original;
        for (candidate, sequence) in [(1, 2), (0, 5)] {
            retired = Box::pin(lose_current_primary(
                &mut cluster,
                &partition,
                &retired,
                candidate,
                sequence,
            ))
            .await?;
        }
        Ok::<(), String>(())
    }))
    .await;
    let cleanup = cluster.shutdown().await;
    result.unwrap().unwrap();
    assert_eq!(cleanup["clean"], true, "{cleanup}");
}

async fn lose_current_primary(
    cluster: &mut Cluster,
    partition: &str,
    original: &crate::ReplicaRef,
    primary: usize,
    committed: i64,
) -> Result<crate::ReplicaRef> {
    let budget = Duration::from_secs(30);
    let lost = cluster.ledger.primary_index();
    assert_ne!(lost, primary);
    let rebuilt = usize::from(original.node - 1);
    let node = (lost + 1) as u8;
    let survivors = || (0..3).filter(|&i| i != lost);
    let writer = cluster.ledger.placements[lost].endpoint.clone().unwrap();
    let write = format!("write {committed}\n");
    assert!(data_contact(&writer, write.as_bytes()).contains(&format!("committed={committed}")));
    until(cluster, |c| {
        let status = c.status();
        survivors().all(|i| {
            status["nodes"][i]["retained_work"]["app_observation"]["idle_data"]["provider"]["last"]
                == committed
        })
    })
    .await;
    let before = cluster.status();
    let admitted = cluster.ledger.current_membership()?;
    let replacement = cluster.ledger.placements[rebuilt].observed_body()?.replica;
    assert!(replacement.id > original.replica && replacement.instance > original.incarnation);
    let failed = replica_ref(&cluster.ledger, lost);
    let old = cluster.ledger.placements[lost].observed_body()?;
    assert_eq!(old.replica.current_role, NativeReplicaRole::Primary);
    let previous_reply = cluster.ledger.swap.as_ref().unwrap().reply.clone().unwrap();
    cluster
        .kill_node(&format!("lose-primary-{node}"), node)
        .await?;
    cluster.node_down(node).await?;
    assert!(cluster.prepare_ra_restart(node).await.is_err());
    for case in 0..4 {
        let mut stale = cluster.ledger.clone();
        let member = &mut stale.placements[rebuilt];
        match case {
            0 => member.link_alive = false,
            1 => member.replica = original.replica,
            2 => member.incarnation = original.incarnation,
            _ => member.observed_unit.as_mut().unwrap().current.configuration -= 1,
        }
        assert!(
            stale.reconfigure_node_down(lost).is_err(),
            "stale survivor {case}"
        );
        assert_eq!(stale.current_membership()?, admitted);
    }
    let promote = format!("promote-{node}");
    cluster
        .reconfigure_partition(&promote, partition, failed.clone())
        .await?;
    let request = &cluster.ledger.swap.as_ref().unwrap().body.configuration;
    assert_eq!(request.unit.previous, admitted.unit.current);
    assert_eq!(
        request.unit.current.data_loss,
        admitted.unit.current.data_loss
    );
    assert_eq!(
        request.unit.current.configuration,
        admitted.unit.current.configuration + 0x1_0000_0001
    );
    assert!(request.replicas.0.iter().any(|r| r.node == replacement.node
        && r.id == replacement.id
        && r.instance == replacement.instance
        && r.previous_role == NativeReplicaRole::Secondary
        && r.up));
    let mut stale = cluster.ledger.clone();
    stale.configuration_reply(primary, previous_reply)?;
    assert!(stale.swap.as_ref().unwrap().reply.is_none());
    cluster.wait_operation(&promote, budget).await?;
    assert_eq!(cluster.ledger.primary_index(), primary);
    let promoted = cluster.ledger.current_membership()?;
    assert_eq!(promoted.replicas.0.len(), 2);
    let endpoint = cluster.ledger.placements[primary].endpoint.clone().unwrap();
    assert!(data_contact(&endpoint, b"read\n").contains(&format!("committed={committed}")));
    let secondary = survivors().find(|&i| i != primary).unwrap();
    let voter = cluster.children[secondary]
        .metadata
        .as_ref()
        .unwrap()
        .profile
        .as_ref()
        .unwrap()
        .app_pid;
    let mut paused = PausedProcess::pause(voter).await?;
    let mut pending =
        TcpStream::connect_timeout(&endpoint.parse().map_err(err)?, Duration::from_secs(2))
            .map_err(err)?;
    pending
        .set_read_timeout(Some(Duration::from_millis(250)))
        .map_err(err)?;
    let next = committed + 1;
    pending
        .write_all(format!("write {next}\n").as_bytes())
        .map_err(err)?;
    until(cluster, |c| {
        c.status()["nodes"][primary]["retained_work"]["app_observation"]["primary_pending_progress"]
            ["sequence"]
            == next
    })
    .await;
    let mut bytes = [0; 1024];
    assert!(
        matches!(pending.read(&mut bytes), Err(ref e) if matches!(e.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut))
    );
    assert_eq!(
        cluster.status()["nodes"][primary]["retained_work"]["app_observation"]
            ["primary_pending_progress"]["committed"],
        committed
    );
    paused.resume()?;
    pending
        .set_read_timeout(Some(Duration::from_secs(3)))
        .map_err(err)?;
    let mut response = String::new();
    pending
        .take(1024)
        .read_to_string(&mut response)
        .map_err(err)?;
    assert!(
        response.contains(&format!("committed={next}")),
        "{response}"
    );
    let model = cluster.prepare_ra_restart(node).await?;
    let successor = model.local_node().clone();
    let mut expected = old.clone();
    expected.replica = dropped_replica(&old.replica);
    expected.replica.node = successor.clone();
    assert_eq!(
        model.inspect_volatile_tombstone().map_err(err)?,
        Some((&expected, false))
    );
    cluster.restart_node_infrastructure(node).await?;
    assert_eq!(cluster.ledger.current_membership()?, promoted);
    assert_eq!(cluster.ledger.placements[lost].observed, Observed::Absent);
    let restore = format!("restore-{node}");
    cluster
        .rebuild_replica(&restore, partition, failed.clone(), node)
        .await?;
    cluster.wait_operation(&restore, budget).await?;
    assert_eq!(cluster.ledger.primary_index(), primary);
    assert!(cluster
        .ledger
        .current_membership()?
        .replicas
        .0
        .iter()
        .any(|r| {
            r.node == successor
                && r.id > old.replica.id
                && r.instance > old.replica.instance
                && r.current_role == NativeReplicaRole::Secondary
                && r.up
        }));
    let after = cluster.status();
    for i in survivors() {
        for field in ["node_instance", "node_pid", "app_pid"] {
            assert_eq!(after["nodes"][i][field], before["nodes"][i][field]);
        }
    }
    let last = next + 1;
    assert!(
        data_contact(&endpoint, format!("write {last}\n").as_bytes())
            .contains(&format!("committed={last}"))
    );
    until(cluster, |c| {
        c.status()["nodes"][lost]["retained_work"]["app_observation"]["idle_data"]["provider"]
            ["last"]
            == last
    })
    .await;
    Ok(failed)
}

#[tokio::test]
async fn paused_secondaries_block_write_quorum_then_resume_original_requests_and_data() {
    for separate_fm in [false, true] {
        let fixture = Fixture::new("transient-quorum-recovery");
        let mut config = fixture.config();
        config.profile = ServiceProfile::Stateful {
            target: 3,
            minimum: 2,
        };
        config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
        let mut cluster = Cluster::new(config).unwrap();
        if separate_fm {
            cluster
                .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
                .await
                .unwrap();
        } else {
            cluster.start().await.unwrap();
        }

        let result = peer_idle_catch(async {
            let partition = cluster.status()["nodes"][0]["partition"]
                .as_str()
                .unwrap()
                .to_string();
            cluster.create_partition("create", &partition, 1).await?;
            cluster
                .wait_operation("create", Duration::from_secs(30))
                .await?;
            let endpoint = cluster.status()["nodes"][0]["endpoint"]
                .as_str()
                .unwrap()
                .to_string();
            until(&mut cluster, |_| {
                data_contact(&endpoint, b"read\n").starts_with("OK ")
            })
            .await;
            assert!(data_contact(&endpoint, b"write\n").contains("committed=1"));
            until(&mut cluster, |c| {
                (1..3).all(|node| {
                    c.status()["nodes"][node]["retained_work"]["app_observation"]["idle_data"]
                        ["provider"]["last"]
                        == 1
                })
            })
            .await;
            let original = cluster.status();
            let pids: Vec<_> = cluster
                .manager
                .children
                .iter()
                .map(|child| {
                    child
                        .metadata
                        .as_ref()
                        .unwrap()
                        .profile
                        .as_ref()
                        .unwrap()
                        .app_pid
                })
                .collect();
            assert_eq!(pids.len(), 3);
            assert!(pids[0] != pids[1] && pids[0] != pids[2] && pids[1] != pids[2]);
            let mut paused = vec![];
            for &pid in &pids[1..] {
                paused.push(PausedProcess::pause(pid).await?);
            }

            let mut pending =
                TcpStream::connect_timeout(&endpoint.parse().map_err(err)?, Duration::from_secs(2))
                    .map_err(err)?;
            pending
                .set_write_timeout(Some(Duration::from_secs(2)))
                .map_err(err)?;
            pending
                .set_read_timeout(Some(Duration::from_millis(250)))
                .map_err(err)?;
            pending.write_all(b"write-more\n").map_err(err)?;
            until(&mut cluster, |c| {
                c.status()["nodes"][0]["retained_work"]["app_observation"]["primary_last_admitted"]
                    == 2
            })
            .await;
            let mut bytes = [0; 1024];
            assert!(matches!(
                pending.read(&mut bytes),
                Err(ref error) if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                )
            ));
            assert_eq!(
                cluster.status()["nodes"][0]["retained_work"]["app_observation"]
                    ["primary_last_acknowledged"],
                1
            );
            until(&mut cluster, |c| {
                c.status()["nodes"][0]["retained_work"]["app_observation"]
                    ["primary_pending_progress"]["sequence"]
                    == 2
            })
            .await;
            let blocked = cluster.status()["nodes"][0]["retained_work"]["app_observation"]
                ["primary_pending_progress"]
                .clone();
            assert_eq!(blocked["assigned"], 2, "{blocked}");
            assert_eq!(blocked["committed"], 1, "{blocked}");
            assert!(cluster.status()["node_failures"]
                .as_array()
                .unwrap()
                .is_empty());
            assert_eq!(cluster.status()["repair"]["state"], "absent");

            for application in &mut paused {
                application.resume()?;
            }
            until(&mut cluster, |c| {
                c.status()["nodes"][0]["retained_work"]["app_observation"]
                    ["primary_last_acknowledged"]
                    == 2
            })
            .await;
            pending
                .set_read_timeout(Some(Duration::from_secs(2)))
                .map_err(err)?;
            let mut response = String::new();
            pending
                .take(1024)
                .read_to_string(&mut response)
                .map_err(err)?;
            assert!(
                response.starts_with("OK ") && response.contains("value=continued"),
                "{response}"
            );
            assert!(data_contact(&endpoint, b"read\n").contains("committed=2"));
            assert!(data_contact(&endpoint, b"write-final\n").contains("committed=3"));
            until(&mut cluster, |c| {
                (1..3).all(|node| {
                    c.status()["nodes"][node]["retained_work"]["app_observation"]["idle_data"]
                        ["provider"]["last"]
                        == 3
                })
            })
            .await;
            let current = cluster.status();
            assert_eq!(
                current["configuration"]["request"],
                original["configuration"]["request"]
            );
            assert_eq!(
                current["configuration"]["reply"],
                original["configuration"]["reply"]
            );
            assert_eq!(current["fm"], original["fm"]);
            assert!(current["node_failures"].as_array().unwrap().is_empty());
            assert_eq!(current["repair"]["state"], "absent");
            for node in 0..3 {
                for field in ["node_pid", "app_pid", "node_instance"] {
                    assert_eq!(
                        current["nodes"][node][field],
                        original["nodes"][node][field]
                    );
                }
                assert_eq!(
                    current["nodes"][node]["retained_work"]["app_observation"]["opens"],
                    1
                );
            }
            Ok::<(), String>(())
        })
        .await;
        if !matches!(&result, Ok(Ok(()))) {
            eprintln!("TRANSIENT_QUORUM_STATUS {}", cluster.status());
            for owner in cluster.processes.iter().flatten() {
                eprintln!("TRANSIENT_QUORUM_LOG {:?}", bounded_logs(owner));
            }
        }
        let cleanup = cluster.shutdown().await;
        assert_eq!(cleanup["clean"], true, "{cleanup}");
        result.unwrap().unwrap();
    }
}

#[tokio::test]
async fn explicit_cold_quorum_loss_runs_real_data_loss_then_separate_restart_and_copy() {
    for (changed, separate_fm, survivor) in [
        (true, false, 1),
        (false, false, 1),
        (false, true, 1),
        (true, true, 1),
        (false, false, 2),
        (true, false, 2),
        (false, true, 2),
        (true, true, 2),
    ] {
        cold_recovery_case(3, 2, separate_fm, &[(survivor, changed)]).await;
    }
}

#[tokio::test]
async fn generalized_cold_quorum_loss_preserves_minimum_and_repeats_on_current_membership() {
    for (target, minimum, separate_fm, cycles) in [
        (2, 1, false, vec![(1, false)]),
        (2, 2, true, vec![(1, true)]),
        (4, 1, true, vec![(2, true)]),
        (4, 2, false, vec![(3, false)]),
        (4, 4, false, vec![(1, true)]),
        (5, 3, true, vec![(2, true), (0, false)]),
    ] {
        cold_recovery_case(target, minimum, separate_fm, &cycles).await;
    }
}

async fn cold_recovery_case(
    target: i32,
    minimum: i32,
    separate_fm: bool,
    cycles: &[(usize, bool)],
) {
    use crate::{OperationOutcome, OperationPhase, OperationState, ReplicaRecovery};
    use fube_data::provider::fixture::{DataLossPolicy, DATA_LOSS_POLICY_FILE};
    use fube_ra::protocol::NativeReplicaRole;

    let assert_prefix = |provider: &fube_data::ProviderSnapshot, last: i64| {
        assert_eq!(provider.last, last);
        assert_eq!(provider.history_count, usize::try_from(last).unwrap());
        assert_eq!(provider.values.get("value"), Some(&format!("write-{last}")));
        let results = &provider.results;
        assert_eq!(results.len(), usize::try_from(last).unwrap());
        for sequence in 1..=last {
            let identity = if sequence == 1 {
                "primary-write".into()
            } else {
                format!("primary-write-{sequence}")
            };
            assert_eq!(results[&identity], sequence);
        }
    };
    let fixture = Fixture::new("explicit-cold-quorum-recovery");
    let mut config = fixture.config();
    config.profile = ServiceProfile::Stateful { target, minimum };
    config.app = support::binary("hosting-local-app", "FUBE_CLUSTER_STATEFUL_APP");
    let mut cluster = Cluster::new(config).unwrap();
    if separate_fm {
        cluster
            .start_with_fm(&support::binary("fube-fm", "FUBE_FM_EXE"))
            .await
            .unwrap();
    } else {
        cluster.start().await.unwrap();
    }
    let result = peer_idle_catch(async {
        let partition = cluster.manager.children[0].launch.partition.clone();
        cluster
            .execute_request(crate::CommandRequest {
                op: "create".into(),
                action: CommandAction::CreatePartition {
                    partition: partition.clone(),
                    node: 1,
                },
            })
            .await?;
        cluster
            .wait_operation_typed("create", Duration::from_secs(30))
            .await?;
        let endpoint = cluster.status_typed().nodes[0].endpoint.clone().unwrap();
        until(&mut cluster, |_| {
            data_contact(&endpoint, b"read\n").starts_with("OK ")
        })
        .await;
        for sequence in 1..=20 {
            assert!(
                data_contact(&endpoint, format!("write {sequence}\n").as_bytes())
                    .contains(&format!("committed={sequence} "))
            );
        }
        until(&mut cluster, |c| {
            let status = c.status_typed();
            (1..target as usize).all(|node| {
                observed_provider(&status, node).is_some_and(|provider| provider.last == 20)
            })
        })
        .await;
        let mut last = 20;
        let mut recovered_operations: Vec<(String, Vec<crate::ReplicaRef>, OperationOutcome)> =
            Vec::new();
        for (cycle, (survivor, changed)) in cycles.iter().copied().enumerate() {
            let failed_nodes: Vec<u8> = (1..=target as u8)
                .filter(|node| usize::from(node - 1) != survivor)
                .collect();
            let original = cluster.status_typed();
            let epoch = original
                .configuration
                .request
                .as_ref()
                .unwrap()
                .configuration
                .unit
                .current;
            let original_replica = original.nodes[survivor]
                .retained_work
                .as_ref()
                .unwrap()
                .local_replica
                .as_ref()
                .unwrap();
            assert_eq!(
                original_replica.replica.current_role,
                NativeReplicaRole::Secondary
            );
            let original_app_pid = cluster.manager.children[survivor]
                .metadata
                .as_ref()
                .unwrap()
                .profile
                .as_ref()
                .unwrap()
                .app_pid;
            if changed {
                let work = cluster.manager.children[survivor]
                    .metadata
                    .as_ref()
                    .unwrap()
                    .profile
                    .as_ref()
                    .unwrap()
                    .runtime_root
                    .join("deployment/HostingLocalStatefulApp_App1/work");
                let policy = DataLossPolicy::new(5).map_err(err)?;
                fs::write(
                    work.join(DATA_LOSS_POLICY_FILE),
                    serde_json::to_vec(&policy).map_err(err)?,
                )
                .map_err(err)?;
            }
            assert_eq!(observed_provider(&original, survivor).unwrap().last, last);
            let previous_callback = observed_app(&original, survivor).unwrap().data_loss.clone();
            let previous_calls = observed_provider(&original, survivor)
                .unwrap()
                .data_loss_calls;
            let mut losses = Vec::new();
            for &node in &failed_nodes {
                let predecessor = &original.nodes[usize::from(node - 1)];
                let replica = &predecessor
                    .retained_work
                    .as_ref()
                    .unwrap()
                    .local_replica
                    .as_ref()
                    .unwrap()
                    .replica;
                losses.push(crate::ReplicaRef {
                    node,
                    node_instance: predecessor.node_instance,
                    replica: replica.id,
                    incarnation: replica.instance,
                });
                cluster
                    .execute_request(crate::CommandRequest {
                        op: format!("{cycle}-kill-{node}"),
                        action: CommandAction::KillNode { node },
                    })
                    .await?;
                cluster
                    .execute_request(crate::CommandRequest {
                        op: format!("{cycle}-down-{node}"),
                        action: CommandAction::NodeDown { node },
                    })
                    .await?;
            }
            assert!(cluster
                .execute_request(crate::CommandRequest {
                    op: format!("{cycle}-unsafe-reconfigure"),
                    action: CommandAction::ReconfigurePartition {
                        partition: partition.clone(),
                        predecessor: losses[0].clone(),
                        operation: None,
                    },
                })
                .await
                .is_err());
            assert!(cluster
                .execute_request(crate::CommandRequest {
                    op: format!("{cycle}-premature-restart"),
                    action: CommandAction::RestartNode {
                        node: failed_nodes[0]
                    },
                })
                .await
                .is_err());
            assert!(cluster
                .status_typed()
                .nodes
                .iter()
                .all(|node| node.endpoint.is_none()));
            assert_eq!(
                observed_app(&cluster.status_typed(), survivor)
                    .unwrap()
                    .data_loss,
                previous_callback
            );
            let mut stale = losses.clone();
            stale[0].incarnation += 1;
            assert!(cluster
                .recover_partition_data_loss(&format!("{cycle}-stale-loss"), &partition, stale)
                .await
                .is_err());
            assert!(cluster
                .recover_partition_data_loss(
                    &format!("{cycle}-duplicate-loss"),
                    &partition,
                    vec![losses[0].clone(); 2]
                )
                .await
                .is_err());
            for (op, old_losses, outcome) in &recovered_operations {
                assert_eq!(
                    cluster
                        .recover_partition_data_loss(op, &partition, old_losses.clone())
                        .await?,
                    *outcome
                );
                assert!(cluster
                    .recover_partition_data_loss(
                        &format!("{cycle}-stale-epoch"),
                        &partition,
                        old_losses.clone(),
                    )
                    .await
                    .is_err());
            }
            let recovery = format!("{cycle}-recover");
            cluster
                .recover_partition_data_loss(&recovery, &partition, losses.clone())
                .await?;
            let recovered = cluster
                .wait_operation_typed(&recovery, Duration::from_secs(30))
                .await?;
            assert_eq!(recovered.state, OperationState::Complete);
            assert_eq!(recovered.phase, Some(OperationPhase::DataLossResolved));
            assert_eq!(
                recovered.replica_recovery,
                Some(ReplicaRecovery::NotRequested)
            );
            assert_eq!(recovered.potential_data_loss_accepted, Some(true));
            assert_eq!(
                recovered.epoch.flatten().unwrap().data_loss,
                epoch.data_loss + 1
            );
            until(&mut cluster, |c| {
                observed_app(&c.status_typed(), survivor)
                    .and_then(|app| app.data_loss.as_ref())
                    .is_some_and(|observation| {
                        observation.provider.data_loss_calls == previous_calls + 1
                    })
            })
            .await;
            let state = cluster.status_typed();
            let source = state.nodes[survivor].endpoint.clone().unwrap();
            let callback = observed_app(&state, survivor)
                .unwrap()
                .data_loss
                .as_ref()
                .unwrap();
            let retained = if changed { 5 } else { last };
            assert_eq!(callback.changed, changed);
            assert_prefix(&callback.provider, retained);
            assert_eq!(callback.provider.data_loss_calls, previous_calls + 1);
            assert_eq!(
                callback.provider.data_loss_changed_calls,
                usize::from(changed)
            );
            assert!(data_contact(&source, b"read\n").contains(&format!("committed={retained} ")));
            last = retained;
            if minimum == 1 {
                last += 1;
                assert!(data_contact(&source, format!("write {last}\n").as_bytes())
                    .contains(&format!("committed={last} ")));
            } else {
                assert!(
                    data_contact(&source, format!("write {}\n", last + 1).as_bytes())
                        .contains("ERR NotPrimary")
                );
            }
            assert_eq!(
                cluster.status_typed().repair.state,
                crate::status::RepairState::Absent
            );
            for &node in &failed_nodes {
                cluster
                    .execute_request(crate::CommandRequest {
                        op: format!("{cycle}-restart-{node}"),
                        action: CommandAction::RestartNode { node },
                    })
                    .await?;
                assert_ne!(
                    cluster.status_typed().nodes[usize::from(node - 1)].node_instance,
                    original.nodes[usize::from(node - 1)].node_instance
                );
                assert_eq!(
                    cluster.status_typed().nodes[usize::from(node - 1)].observed,
                    Observed::Absent
                );
            }
            for _ in 0..10 {
                cluster.drive().await;
            }
            assert_eq!(
                cluster.status_typed().repair.state,
                crate::status::RepairState::Absent
            );
            for (index, predecessor) in losses.iter().enumerate() {
                let node = failed_nodes[index];
                let op = format!("{cycle}-rebuild-{node}");
                cluster
                    .execute_request(crate::CommandRequest {
                        op: op.clone(),
                        action: CommandAction::RebuildReplica {
                            partition: partition.clone(),
                            predecessor: predecessor.clone(),
                            node,
                        },
                    })
                    .await?;
                let rebuilt = cluster
                    .wait_operation_typed(&op, Duration::from_secs(30))
                    .await?;
                assert_eq!(rebuilt.phase, Some(OperationPhase::Ready));
                assert_eq!(
                    cluster.status_typed().configuration.details["reply"]["replicas"]
                        .as_array()
                        .unwrap()
                        .len(),
                    index + 2
                );
                let granted = data_contact(&source, b"read\n").contains("write=Granted");
                assert_eq!(granted, index + 2 >= minimum as usize);
                if granted {
                    last += 1;
                    assert!(data_contact(&source, format!("write {last}\n").as_bytes())
                        .contains(&format!("committed={last} ")));
                } else {
                    assert!(
                        data_contact(&source, format!("write {}\n", last + 1).as_bytes())
                            .contains("ERR NotPrimary")
                    );
                }
            }
            last += 1;
            assert!(data_contact(&source, format!("write {last}\n").as_bytes())
                .contains(&format!("committed={last} ")));
            until(&mut cluster, |c| {
                let status = c.status_typed();
                (0..target as usize)
                    .filter(|node| *node != survivor)
                    .all(|node| {
                        observed_provider(&status, node)
                            .is_some_and(|provider| provider.last == last)
                    })
            })
            .await;
            let current = cluster.status_typed();
            for node in (0..target as usize).filter(|node| *node != survivor) {
                assert_prefix(observed_provider(&current, node).unwrap(), last);
            }
            assert_eq!(current.details.get("fm"), original.details.get("fm"));
            assert_eq!(
                current.nodes[survivor]
                    .retained_work
                    .as_ref()
                    .unwrap()
                    .node_pid,
                original.nodes[survivor]
                    .retained_work
                    .as_ref()
                    .unwrap()
                    .node_pid,
            );
            assert_eq!(
                cluster.manager.children[survivor]
                    .metadata
                    .as_ref()
                    .unwrap()
                    .profile
                    .as_ref()
                    .unwrap()
                    .app_pid,
                original_app_pid,
            );
            assert_eq!(
                current.nodes[survivor].node_instance,
                original.nodes[survivor].node_instance
            );
            let current_unit = &current
                .configuration
                .request
                .as_ref()
                .unwrap()
                .configuration
                .unit;
            assert_eq!(
                (current_unit.target, current_unit.minimum),
                (target, minimum)
            );
            assert_eq!(observed_app(&current, survivor).unwrap().opens, 1);
            assert_eq!(
                cluster
                    .recover_partition_data_loss(&recovery, &partition, losses.clone())
                    .await?,
                recovered
            );
            assert!(cluster
                .recover_partition_data_loss(
                    &format!("{cycle}-another-recovery"),
                    &partition,
                    losses.clone()
                )
                .await
                .is_err());
            assert_eq!(
                observed_app(&cluster.status_typed(), survivor)
                    .unwrap()
                    .data_loss
                    .as_ref()
                    .unwrap()
                    .provider
                    .data_loss_calls,
                previous_calls + 1
            );
            recovered_operations.push((recovery, losses, recovered));
        }

        fn observed_app(
            status: &crate::status::ClusterStatus,
            node: usize,
        ) -> Option<&crate::status::ApplicationObservation> {
            status
                .nodes
                .get(node)?
                .retained_work
                .as_ref()
                .map(|work| &work.app_observation)
        }

        fn observed_provider(
            status: &crate::status::ClusterStatus,
            node: usize,
        ) -> Option<&fube_data::ProviderSnapshot> {
            observed_app(status, node)?
                .idle_data
                .as_ref()
                .map(|data| &data.provider)
        }
        Ok::<(), String>(())
    })
    .await;
    if !matches!(&result, Ok(Ok(()))) {
        eprintln!("COLD_QUORUM_STATUS {}", cluster.status());
        for owner in cluster.processes.iter().flatten() {
            eprintln!("COLD_QUORUM_LOG {:?}", bounded_logs(owner));
        }
        let cleanup = cluster.shutdown().await;
        assert_eq!(cleanup["clean"], true, "{cleanup}");
        result.unwrap().unwrap();
    }
}
