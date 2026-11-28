use super::*;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

struct PausedApplication {
    pid: u32,
    fd: OwnedFd,
    paused: bool,
}

impl PausedApplication {
    async fn pause(pid: u32) -> Result<Self> {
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
                return Err(format!("application {pid} did not stop"));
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

    fn resume(&mut self) -> Result<()> {
        if self.paused {
            self.signal(libc::SIGCONT)?;
            self.paused = false;
        }
        Ok(())
    }
}

impl Drop for PausedApplication {
    fn drop(&mut self) {
        if let Err(error) = self.resume() {
            eprintln!("failed to resume owned application {}: {error}", self.pid);
        }
    }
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
                paused.push(PausedApplication::pause(pid).await?);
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
    let assert_prefix = |provider: &serde_json::Value, last: i64| {
        assert_eq!(provider["last"], last);
        assert_eq!(provider["history_count"], last);
        assert_eq!(provider["values"]["value"], format!("write-{last}"));
        let results = provider["results"].as_object().unwrap();
        assert_eq!(results.len(), last as usize);
        for sequence in 1..=last {
            let identity = if sequence == 1 {
                "primary-write".into()
            } else {
                format!("primary-write-{sequence}")
            };
            assert_eq!(results[&identity], sequence);
        }
    };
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
        let failed_nodes: Vec<u8> = (1..=3)
            .filter(|node| usize::from(node - 1) != survivor)
            .collect();
        let fixture = Fixture::new("explicit-cold-quorum-recovery");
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
            for sequence in 1..=20 {
                assert!(
                    data_contact(&endpoint, format!("write {sequence}\n").as_bytes())
                        .contains(&format!("committed={sequence} "))
                );
            }
            until(&mut cluster, |c| {
                (1..3).all(|node| {
                    c.status()["nodes"][node]["retained_work"]["app_observation"]["idle_data"]
                        ["provider"]["last"]
                        == 20
                })
            })
            .await;
            let original = cluster.status();
            let epoch = original["configuration"]["reply"]["unit"]["current"]["data_loss"].clone();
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
                fs::write(work.join("local-data-loss.boundary"), b"5").map_err(err)?;
            }
            assert_eq!(
                cluster.status()["nodes"][survivor]["retained_work"]["app_observation"]
                    ["idle_data"]["provider"]["last"],
                20
            );
            let mut losses = Vec::new();
            for &node in &failed_nodes {
                cluster.kill_node(&format!("kill-{node}"), node).await?;
                cluster
                    .execute(Command::new(
                        format!("down-{node}"),
                        CommandAction::NodeDown { node },
                    ))
                    .await?;
                let reference = cluster.status()["node_failures"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|failure| failure["node"] == node)
                    .unwrap()["predecessor"]
                    .clone();
                losses.push(serde_json::from_value::<crate::ReplicaRef>(reference).map_err(err)?);
            }
            assert!(cluster
                .reconfigure_partition("unsafe-reconfigure", &partition, losses[0].clone())
                .await
                .is_err());
            assert!(cluster
                .execute(Command::new(
                    "premature-restart",
                    CommandAction::RestartNode { node: 1 }
                ))
                .await
                .is_err());
            assert!(cluster.status()["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .all(|node| node["endpoint"].is_null()));
            assert!(
                cluster.status()["nodes"][survivor]["retained_work"]["app_observation"]
                    ["data_loss"]
                    .is_null()
            );
            let mut stale = losses.clone();
            stale[1].incarnation += 1;
            assert!(cluster
                .recover_partition_data_loss("stale-loss", &partition, stale)
                .await
                .is_err());
            assert!(cluster
                .recover_partition_data_loss(
                    "duplicate-loss",
                    &partition,
                    vec![losses[0].clone(); 2]
                )
                .await
                .is_err());
            cluster
                .recover_partition_data_loss("recover", &partition, losses.clone())
                .await?;
            let recovered = cluster
                .wait_operation("recover", Duration::from_secs(30))
                .await?;
            assert_eq!(recovered["phase"], "data_loss_resolved");
            assert_eq!(recovered["replica_recovery"], "not_requested");
            let recovery_epoch = recovered["epoch"].clone();
            assert_eq!(
                recovery_epoch["data_loss"].as_i64(),
                epoch.as_i64().map(|n| n + 1)
            );
            until(&mut cluster, |c| {
                c.status()["nodes"][survivor]["retained_work"]["app_observation"]["data_loss"]
                    ["provider"]["data_loss_calls"]
                    == 1
            })
            .await;
            let state = cluster.status();
            let source = state["nodes"][survivor]["endpoint"]
                .as_str()
                .unwrap()
                .to_string();
            let callback =
                &state["nodes"][survivor]["retained_work"]["app_observation"]["data_loss"];
            let retained = if changed { 5 } else { 20 };
            assert_eq!(callback["changed"], changed);
            assert_prefix(&callback["provider"], retained);
            assert_eq!(callback["provider"]["data_loss_calls"], 1);
            assert_eq!(
                callback["provider"]["data_loss_changed_calls"],
                i64::from(changed)
            );
            assert!(data_contact(&source, b"read\n").contains(&format!("committed={retained} ")));
            assert!(
                data_contact(&source, format!("write {}\n", retained + 1).as_bytes())
                    .contains("ERR NotPrimary")
            );
            assert_eq!(cluster.status()["repair"]["state"], "absent");
            for &node in &failed_nodes {
                cluster
                    .execute(Command::new(
                        format!("restart-{node}"),
                        CommandAction::RestartNode { node },
                    ))
                    .await?;
                assert_ne!(
                    cluster.status()["nodes"][usize::from(node - 1)]["node_instance"],
                    original["nodes"][usize::from(node - 1)]["node_instance"]
                );
                assert_eq!(
                    cluster.status()["nodes"][usize::from(node - 1)]["observed"],
                    "absent"
                );
            }
            for _ in 0..10 {
                cluster.drive().await;
            }
            assert_eq!(cluster.status()["repair"]["state"], "absent");
            for (index, predecessor) in losses.iter().enumerate() {
                let node = failed_nodes[index];
                let op = format!("rebuild-{node}");
                cluster
                    .rebuild_replica(&op, &partition, predecessor.clone(), node)
                    .await?;
                cluster.wait_operation(&op, Duration::from_secs(30)).await?;
                assert!(data_contact(&source, b"read\n").contains("write=Granted"));
                if index == 0 {
                    assert!(
                        data_contact(&source, format!("write {}\n", retained + 1).as_bytes())
                            .contains(&format!("committed={} ", retained + 1))
                    );
                }
            }
            assert!(
                data_contact(&source, format!("write {}\n", retained + 2).as_bytes())
                    .contains(&format!("committed={} ", retained + 2))
            );
            until(&mut cluster, |c| {
                (0..3).filter(|node| *node != survivor).all(|node| {
                    c.status()["nodes"][node]["retained_work"]["app_observation"]["idle_data"]
                        ["provider"]["last"]
                        == retained + 2
                })
            })
            .await;
            let current = cluster.status();
            for node in (0..3).filter(|node| *node != survivor) {
                assert_prefix(
                    &current["nodes"][node]["retained_work"]["app_observation"]["idle_data"]
                        ["provider"],
                    retained + 2,
                );
            }
            assert_eq!(current["fm"], original["fm"]);
            for field in ["node_pid", "app_pid", "node_instance"] {
                assert_eq!(
                    current["nodes"][survivor][field],
                    original["nodes"][survivor][field]
                );
            }
            assert_eq!(current["replica_set"], original["replica_set"]);
            assert_eq!(
                current["nodes"][survivor]["retained_work"]["app_observation"]["opens"],
                1
            );
            assert_eq!(
                cluster
                    .recover_partition_data_loss("recover", &partition, losses.clone())
                    .await?,
                recovered
            );
            assert!(cluster
                .recover_partition_data_loss("another-recovery", &partition, losses)
                .await
                .is_err());
            assert_eq!(
                cluster.status()["nodes"][survivor]["retained_work"]["app_observation"]
                    ["data_loss"]["provider"]["data_loss_calls"],
                1
            );
            Ok::<(), String>(())
        })
        .await;
        if !matches!(&result, Ok(Ok(()))) {
            eprintln!("COLD_QUORUM_STATUS {}", cluster.status());
            for owner in cluster.processes.iter().flatten() {
                eprintln!("COLD_QUORUM_LOG {:?}", bounded_logs(owner));
            }
        }
        let cleanup = cluster.shutdown().await;
        assert_eq!(cleanup["clean"], true, "{cleanup}");
        result.unwrap().unwrap();
    }
}
