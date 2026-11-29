use clap::Parser;
use fube_cluster::{
    Cluster, Command, Config, Result, ServiceProfile, MAX_COMMAND_BYTES,
    MAX_MANAGEMENT_RESPONSE_BYTES,
};
use serde_json::json;
use std::{io::Write, path::PathBuf, time::Duration};
use tokio::io::{AsyncBufReadExt, BufReader};

#[derive(Parser)]
#[command(version, about = "Run a bounded local FM/RA cluster")]
struct Arguments {
    /// Private cluster profile directory.
    #[arg(long, required_unless_present = "internal_node")]
    root: Option<PathBuf>,

    /// Cluster application executable.
    #[arg(long, required_unless_present = "internal_node")]
    app: Option<PathBuf>,

    /// Run one volatile stateful Primary.
    #[arg(long, conflicts_with_all = ["stateful_peer_idle", "stateful_three"])]
    stateful_singleton: bool,

    /// Run a Primary and a peer-created Idle replica.
    #[arg(long, conflicts_with = "stateful_three")]
    stateful_peer_idle: bool,

    /// Run the opt-in three-node volatile replica profile.
    #[arg(long)]
    stateful_three: bool,

    /// Create a volatile service with immutable configured replica-set sizes.
    #[arg(long, requires_all = ["target_replica_set_size", "min_replica_set_size"],
        conflicts_with_all = ["stateful_singleton", "stateful_peer_idle", "stateful_three"])]
    stateful: bool,

    #[arg(long, requires = "stateful")]
    target_replica_set_size: Option<i32>,

    #[arg(long, requires = "stateful")]
    min_replica_set_size: Option<i32>,

    /// Number of statically known Nodes, including unused spare placements (defaults to target).
    #[arg(long, requires = "stateful")]
    nodes: Option<usize>,

    /// SF RemoteReplicaProgressQueryWaitDuration, in milliseconds.
    #[arg(long, default_value_t = fube_ra::entity::Settings::default().remote_replica_progress_query_wait_ms)]
    remote_replica_progress_query_wait_ms: u32,

    /// FM executable (defaults to fube-fm beside this controller).
    #[arg(long, conflicts_with = "internal_node")]
    fm_executable: Option<PathBuf>,

    #[arg(long, hide = true, conflicts_with_all = ["root", "app", "stateful_singleton", "stateful_peer_idle", "stateful_three", "stateful"])]
    internal_node: Option<PathBuf>,
}

struct Lines<R> {
    input: BufReader<R>,
    bytes: Vec<u8>,
    discarding: bool,
    ended: bool,
}
impl<R: tokio::io::AsyncRead + Unpin> Lines<R> {
    async fn next(&mut self) -> Result<Option<Vec<u8>>> {
        if self.ended {
            return Ok(None);
        }
        loop {
            let chunk = self
                .input
                .fill_buf()
                .await
                .map_err(|error| error.to_string())?;
            if chunk.is_empty() {
                self.ended = true;
                return if self.bytes.is_empty() && !self.discarding {
                    Ok(None)
                } else {
                    Err("truncated command line".into())
                };
            }
            let newline = chunk.iter().position(|byte| *byte == b'\n');
            let count = newline.map_or(chunk.len(), |index| index + 1);
            if self.bytes.len() + count > MAX_COMMAND_BYTES {
                self.discarding = true;
                self.bytes.clear();
            }
            if !self.discarding {
                self.bytes.extend_from_slice(&chunk[..count]);
            }
            self.input.consume(count);
            if newline.is_some() {
                if self.discarding {
                    self.discarding = false;
                    return Err(format!("command line exceeds {MAX_COMMAND_BYTES} bytes"));
                }
                return Ok(Some(std::mem::take(&mut self.bytes)));
            }
        }
    }
}
fn output(value: &serde_json::Value) -> Result<()> {
    let bytes = serde_json::to_vec(value).map_err(|error| error.to_string())?;
    if bytes.len() >= MAX_MANAGEMENT_RESPONSE_BYTES {
        return Err("foreground result exceeds the management response budget".into());
    }
    let stdout = std::io::stdout();
    let mut lock = stdout.lock();
    lock.write_all(&bytes)
        .and_then(|()| lock.write_all(b"\n"))
        .and_then(|()| lock.flush())
        .map_err(|error| error.to_string())
}
async fn foreground(
    root: PathBuf,
    app: PathBuf,
    profile: ServiceProfile,
    nodes: Option<usize>,
    remote_replica_progress_query_wait_ms: u32,
    fm_executable: Option<PathBuf>,
) -> Result<bool> {
    let mut cluster = Cluster::with_node_pool(
        Config {
            profile,
            root,
            app,
            executable: std::env::current_exe().map_err(|error| error.to_string())?,
            remote_replica_progress_query_wait_ms,
        },
        nodes.unwrap_or_else(|| profile.node_count()),
    )?;
    let fm_executable = fm_executable.unwrap_or(
        std::env::current_exe()
            .map_err(|error| error.to_string())?
            .with_file_name("fube-fm"),
    );
    if let Err(error) = cluster.start_with_fm(&fm_executable).await {
        let cleanup = cluster.shutdown().await;
        output(&json!({"event":"startup_error","error":error,"cleanup":cleanup}))?;
        return Ok(false);
    }
    let serving = serve(&mut cluster).await;
    let mut cleanup = cluster.shutdown().await;
    cleanup["op"] = json!(serving.as_ref().ok().and_then(|op| op.as_ref()));
    output(&cleanup)?;
    serving?;
    Ok(cleanup["clean"] == true)
}
async fn serve(cluster: &mut Cluster) -> Result<Option<String>> {
    output(&json!({"event":"ready","status":cluster.status()}))?;
    let mut lines = Lines {
        input: BufReader::with_capacity(4096, tokio::io::stdin()),
        bytes: vec![],
        discarding: false,
        ended: false,
    };
    let mut quit = None;
    loop {
        cluster.drive().await;
        let line = tokio::time::timeout(Duration::from_millis(5), lines.next()).await;
        match line {
            Err(_) => continue,
            Ok(Ok(None)) => break,
            Ok(Err(error)) => {
                output(&json!({"state":"rejected","error":error}))?;
            }
            Ok(Ok(Some(line))) => {
                let command = serde_json::from_slice::<Command>(&line);
                match command {
                    Err(error) => output(&json!({"state":"rejected","error":error.to_string()}))?,
                    Ok(command) => {
                        let op = command.op.clone();
                        let stopping = matches!(command.request(), Ok(request) if matches!(request.action, fube_cluster::CommandAction::Quit));
                        match cluster.execute(command).await {
                            Ok(result) => {
                                output(&result)?;
                                if stopping {
                                    quit = Some(op);
                                    break;
                                }
                            }
                            Err(error) => {
                                output(&json!({"op":op,"state":"rejected","error":error}))?
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(quit)
}
async fn run(arguments: Arguments) -> Result<bool> {
    if let Some(path) = arguments.internal_node {
        fube_cluster::internal_node(&path).await?;
        return Ok(true);
    }
    let profile = if arguments.stateful {
        ServiceProfile::Stateful {
            target: arguments
                .target_replica_set_size
                .expect("clap requires target"),
            minimum: arguments
                .min_replica_set_size
                .expect("clap requires minimum"),
        }
    } else if arguments.stateful_three {
        ServiceProfile::StatefulThree
    } else if arguments.stateful_singleton {
        ServiceProfile::StatefulSingleton
    } else if arguments.stateful_peer_idle {
        ServiceProfile::StatefulPeerIdle
    } else {
        ServiceProfile::Stateless
    };
    foreground(
        arguments.root.expect("clap requires --root"),
        arguments.app.expect("clap requires --app"),
        profile,
        arguments.nodes,
        arguments.remote_replica_progress_query_wait_ms,
        arguments.fm_executable,
    )
    .await
}
fn main() {
    let arguments = Arguments::parse();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("foreground runtime");
    let result = runtime.block_on(run(arguments));
    let code = match result {
        Ok(true) => 0,
        Ok(false) => 1,
        Err(error) => {
            let _ = output(&json!({"event":"error","error":error}));
            1
        }
    };
    // Tokio stdin is a bounded blocking OS read. Explicit process exit avoids
    // waiting on another operator input after all owned lifecycle work closed.
    std::process::exit(code);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn foreground_accepts_full_loss_lists_and_resynchronizes_after_oversized_lines() {
        let command = Command::new(
            "recover",
            fube_cluster::CommandAction::RecoverPartitionDataLoss {
                partition: "01234567-89ab-cdef-0123-456789abcdef".into(),
                losses: (1..64)
                    .map(|node| fube_cluster::ReplicaRef {
                        node,
                        node_instance: u64::MAX,
                        replica: i64::MAX,
                        incarnation: i64::MAX,
                    })
                    .collect(),
            },
        );
        let mut bytes = serde_json::to_vec(&command).unwrap();
        bytes.push(b'\n');
        assert!(bytes.len() > 4096);
        let mut input = vec![b'x'; MAX_COMMAND_BYTES + 1];
        input.push(b'\n');
        input.extend_from_slice(&bytes);
        let mut lines = Lines {
            input: BufReader::new(input.as_slice()),
            bytes: vec![],
            discarding: false,
            ended: false,
        };
        assert!(lines.next().await.is_err());
        let received = lines.next().await.unwrap().unwrap();
        assert_eq!(received, bytes);
        assert_eq!(
            serde_json::from_slice::<fube_cluster::CommandRequest>(&received)
                .unwrap()
                .action,
            command.request().unwrap().action
        );
    }

    #[test]
    fn obsolete_recovery_mode_flags_are_rejected() {
        let base = ["fube-cluster", "--root", "/root", "--app", "/app"];
        assert!(Arguments::try_parse_from(base).is_ok());
        for flag in ["--manual-recovery", "--legacy-recovery"] {
            assert!(Arguments::try_parse_from(base.into_iter().chain([flag])).is_err());
        }
    }

    #[test]
    fn parses_foreground_profiles_and_original_internal_node() {
        for profile in ["--stateful-singleton", "--stateful-peer-idle"] {
            let args = Arguments::try_parse_from([
                "fube-cluster",
                profile,
                "--app",
                "/app",
                "--root",
                "/root",
            ])
            .unwrap();
            assert_eq!(args.root, Some(PathBuf::from("/root")));
            assert_eq!(args.app, Some(PathBuf::from("/app")));
            assert_eq!(args.stateful_singleton, profile == "--stateful-singleton");
            assert_eq!(args.stateful_peer_idle, profile == "--stateful-peer-idle");
        }
        let args =
            Arguments::try_parse_from(["fube-cluster", "--internal-node", "/node.json"]).unwrap();
        assert_eq!(args.internal_node, Some(PathBuf::from("/node.json")));
        assert!(args.root.is_none() && args.app.is_none());
    }

    #[test]
    fn configured_stateful_mode_requires_both_sizes_and_excludes_legacy_profiles() {
        let base = [
            "fube-cluster",
            "--root",
            "/root",
            "--app",
            "/app",
            "--stateful",
        ];
        assert!(Arguments::try_parse_from(base).is_err());
        assert!(Arguments::try_parse_from(
            base.into_iter().chain(["--target-replica-set-size", "4"])
        )
        .is_err());
        let sizes = [
            "--target-replica-set-size",
            "4",
            "--min-replica-set-size",
            "3",
        ];
        let args = Arguments::try_parse_from(base.into_iter().chain(sizes)).unwrap();
        assert_eq!(
            (args.target_replica_set_size, args.min_replica_set_size),
            (Some(4), Some(3))
        );
        assert!(Arguments::try_parse_from(
            base.into_iter().chain(sizes).chain(["--stateful-three"])
        )
        .is_err());
        assert!(Arguments::try_parse_from(
            base.into_iter()
                .chain(sizes)
                .chain(["--internal-node", "/node"])
        )
        .is_err());
    }

    #[test]
    fn rejects_incomplete_mixed_and_duplicate_modes() {
        for args in [
            vec![],
            vec!["--root", "/root"],
            vec!["--internal-node"],
            vec!["--internal-node", "/node", "--app", "/app"],
            vec!["--internal-node", "/node", "--stateful-peer-idle"],
            vec![
                "--root",
                "/root",
                "--app",
                "/app",
                "--stateful-singleton",
                "--stateful-peer-idle",
            ],
            vec!["--root", "/root", "--root", "/other", "--app", "/app"],
        ] {
            assert!(
                Arguments::try_parse_from(std::iter::once("fube-cluster").chain(args)).is_err()
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn preserves_non_unicode_paths() {
        use std::{ffi::OsString, os::unix::ffi::OsStringExt};
        let root = OsString::from_vec(b"/root-\xff".to_vec());
        let args = Arguments::try_parse_from([
            OsString::from("fube-cluster"),
            OsString::from("--root"),
            root.clone(),
            OsString::from("--app"),
            OsString::from("/app"),
        ])
        .unwrap();
        assert_eq!(args.root, Some(PathBuf::from(root)));
    }
}
