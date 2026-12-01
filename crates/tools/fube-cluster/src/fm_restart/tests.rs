use super::*;
use crate::{Config, OperationState, ServiceProfile};

#[tokio::test]
async fn failed_suspension_retains_the_fence_after_effect_admission() {
    let root = std::env::temp_dir().join(format!("fm-suspend-fence-{}", uuid::Uuid::new_v4()));
    let executable = std::env::current_exe().unwrap();
    let mut cluster = Cluster::new(Config {
        profile: ServiceProfile::Stateless,
        root: root.clone(),
        app: executable.clone(),
        executable,
        remote_replica_progress_query_wait_ms: 30_000,
    })
    .unwrap();
    for admitted in [false, true] {
        let op = if admitted {
            "failed-suspend"
        } else {
            "rejected-check"
        };
        let status = cluster.manager.status_typed();
        let client = Client::new(status.clone());
        cluster.driver_commands.push((
            Command::new(op, CommandAction::RestartFm)
                .request()
                .unwrap(),
            None,
        ));
        cluster.fm_restart = Some(Restart {
            op: op.into(),
            phase: Phase::Working(
                "checking",
                Box::pin(async move {
                    Completion::Checked(client, if admitted { Ok(()) } else { Err("busy".into()) })
                }),
            ),
            status,
            previous_pid: 0,
            sequence: 1,
            deadline: Instant::now() + Duration::from_secs(5),
            effects_started: false,
        });
        cluster.advance_fm_restart().await;
        if admitted {
            let client = Client::new(cluster.manager.status_typed());
            cluster.fm_restart.as_mut().unwrap().phase = Phase::Working(
                "suspending",
                Box::pin(async move {
                    Completion::Suspended(client, Err("store close outcome unknown".into()))
                }),
            );
            cluster.advance_fm_restart().await;
            assert!(cluster.check_fm_restart().is_err());
            let status = cluster.status();
            assert_eq!(status["fm_restart"]["phase"], "failed");
            assert!(status["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .all(|node| { node["observed"] == "unknown" && node["endpoint"].is_null() }));
            assert!(cluster
                .execute(Command::new("blocked", CommandAction::Create { node: 1 }))
                .await
                .is_err());
        } else {
            assert!(cluster.check_fm_restart().is_ok());
        }
        assert_ne!(
            cluster
                .status_typed()
                .node_controls
                .unwrap()
                .last()
                .unwrap()
                .state,
            OperationState::Complete
        );
        // These clients never started a process; discard only synthetic test state.
        cluster.fm_restart = None;
        cluster.remote = None;
    }
    assert_eq!(cluster.shutdown().await["clean"], true);
    std::fs::remove_dir_all(root).unwrap();
}
