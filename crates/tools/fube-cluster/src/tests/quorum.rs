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
