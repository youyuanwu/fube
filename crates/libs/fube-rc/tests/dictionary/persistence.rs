use super::*;
use fube_rap_test_support::{ReplicaSource, ReplicaStart};
use std::{env, fs, path::Path, process::Command};

#[path = "backup.rs"]
mod backup;
#[path = "concurrent_persistence.rs"]
mod concurrent_queue;
#[path = "enumeration.rs"]
pub(super) mod enumeration;
#[path = "queue_persistence.rs"]
mod queue;

const BUFFERS: &str = "fabric:/buffers";
const CLEARED: &str = "fabric:/cleared";
const PAYLOAD: usize = 200 * 1024;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Result<Self> {
        let path = env::temp_dir().join(format!("rc-ktl-{}", Uuid::new_v4()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }

    fn folder(&self, name: &str) -> Result<PathBuf> {
        let path = self.0.join(name);
        fs::create_dir(&path)?;
        Ok(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn persisted_replica(
    partition: Uuid,
    folder: &Path,
    generation: i64,
    role: ReplicaRole,
) -> Result<(Arc<Host>, Arc<Opened>)> {
    let opened = Arc::new(Opened::default());
    let send = opened.clone();
    let folder = folder.to_owned();
    let id = if role == ReplicaRole::Primary { 1 } else { 2 };
    let previous = membership((generation - 1).max(1));
    let start = if generation == 1 {
        ReplicaStart::Persisted
    } else {
        ReplicaStart::Reopen
    };
    let (host, result) = Host::start_replica(
        partition,
        ReplicaSource {
            replica_id: id,
            native_incarnation: 10 + id + (generation - 1),
            node_id: [id as u8; 16],
            node_instance: 1,
        },
        role,
        previous.epoch,
        start,
        move |native| Box::new(Factory(native, send, Some(folder))),
    )
    .await;
    result?;
    let manager = opened.manager.get().unwrap();
    if start == ReplicaStart::Reopen {
        assert!(manager.create_transaction().is_err(), "reopened on standby");
        host.catch_up(membership(generation), previous).await?;
    }
    if role == ReplicaRole::Primary {
        host.configure(membership(generation)).await?;
    }
    Ok((host, opened))
}

async fn persisted_primary(
    partition: Uuid,
    folder: &Path,
    generation: i64,
) -> Result<(Arc<Host>, ReliableStateManager)> {
    let (host, opened) =
        persisted_replica(partition, folder, generation, ReplicaRole::Primary).await?;
    Ok((host, opened.manager.get().unwrap().clone()))
}

async fn join_secondary(
    partition: Uuid,
    primary: &Host,
    folder: &Path,
) -> Result<(Arc<Host>, Arc<Opened>, NativeReplicaSetConfiguration)> {
    let (secondary, peer) =
        persisted_replica(partition, folder, 1, ReplicaRole::IdleSecondary).await?;
    let mut descriptor = build_secondary(primary, &secondary).await?;
    descriptor.progress = progress(&peer)?;
    let mut next = membership(1);
    next.epoch.configuration_number += 1;
    next.replicas.push(descriptor);
    next.write_quorum = 2;
    primary.catch_up(next.clone(), membership(1)).await?;
    primary.configure(next.clone()).await?;
    Ok((secondary, peer, next))
}

fn progress(opened: &Opened) -> Result<ReplicationProgress> {
    let control = opened.control.get().unwrap();
    Ok(ReplicationProgress {
        first: control.get_catch_up_capability()?,
        last: control.get_current_progress()?,
    })
}

async fn swap_primary(
    original: &Host,
    opened: &Opened,
    target: &Host,
    peer: &Opened,
    mut initial: NativeReplicaSetConfiguration,
) -> Result<()> {
    use ReplicaRole::{ActiveSecondary, Primary};
    let mut old = descriptor(original, 1, Primary)?;
    old.progress = progress(opened)?;
    initial.replicas[0].progress = progress(peer)?;
    let mut next = initial.clone();
    next.epoch = membership(2).epoch;
    next.replicas[0].role = Primary;
    next.replicas[0].must_catch_up = true;
    original
        .swap_primary(ActiveSecondary, next.clone(), initial.clone())
        .await?;
    initial.replicas = vec![old];
    let mut demoted = descriptor(original, 1, ActiveSecondary)?;
    demoted.progress = progress(opened)?;
    next.replicas = vec![demoted];
    target.swap_primary(Primary, next.clone(), initial).await?;
    target.configure(next).await
}

async fn wait_for_checkpoint(registry: &Path, empty: u64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !fs::metadata(registry).is_ok_and(|m| m.len() > empty) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("collection checkpoint did not publish");
}

async fn seed(manager: &ReliableStateManager, registry: &Path) -> Result<()> {
    let empty = fs::metadata(registry)?.len();
    let numbers = manager
        .get_or_add_dictionary::<i32, i32>(NAME, Default::default())
        .await?;
    let buffers = manager
        .get_or_add_dictionary::<i32, Vec<u8>>(BUFFERS, Default::default())
        .await?;
    let cleared = manager
        .get_or_add_dictionary::<i32, i32>(CLEARED, Default::default())
        .await?;
    for key in 1..=6 {
        let tx = manager.create_transaction()?;
        cleared
            .add(tx.clone(), key, key, Default::default())
            .await?;
        numbers
            .add(tx.clone(), key, key * 10, Default::default())
            .await?;
        buffers
            .add(
                tx.clone(),
                key,
                vec![key as u8; PAYLOAD],
                Default::default(),
            )
            .await?;
        tx.commit().await?;
        tx.dispose()?;
    }

    // Publication of the nonempty registry follows both TStore Completes.
    wait_for_checkpoint(registry, empty).await;
    let checkpoint = fs::read(registry)?;
    cleared.clear(Default::default()).await?;
    let tx = manager.create_transaction()?;
    cleared.add(tx.clone(), 1, 99, Default::default()).await?;
    numbers.set(tx.clone(), 1, 77, Default::default()).await?;
    buffers
        .set(tx.clone(), 1, vec![77], Default::default())
        .await?;
    tx.commit().await?;
    tx.dispose()?;
    assert_eq!(
        fs::read(registry)?,
        checkpoint,
        "update must recover from redo"
    );
    Ok(())
}

async fn verify_seed(manager: &ReliableStateManager, first: u8) -> Result<()> {
    let cleared = manager.try_get_dictionary::<i32, i32>(CLEARED)?.unwrap();
    assert_eq!(cleared.count(), 1);
    let numbers = manager.try_get_dictionary::<i32, i32>(NAME)?.unwrap();
    let buffers = manager
        .try_get_dictionary::<i32, Vec<u8>>(BUFFERS)?
        .unwrap();
    assert_eq!((numbers.count(), buffers.count()), (6, 6));
    let tx = manager.create_transaction()?;
    assert_eq!(
        cleared
            .try_get_value(tx.clone(), &1, LockMode::Default, immediate())
            .await?,
        Some(99)
    );
    for key in 1..=6 {
        let n = numbers
            .try_get_value(tx.clone(), &key, LockMode::Default, immediate())
            .await?;
        let b = buffers
            .try_get_value(tx.clone(), &key, LockMode::Default, immediate())
            .await?;
        if key == 1 {
            assert_eq!((n, b), (Some(i32::from(first)), Some(vec![first])));
        } else {
            assert_eq!(n, Some(key * 10));
            assert!(b.is_some_and(|bytes| bytes == vec![key as u8; PAYLOAD]));
        }
    }
    tx.dispose()
}

async fn replace(manager: &ReliableStateManager) -> Result<()> {
    verify_seed(manager, 77).await?;
    let tx = manager.create_transaction()?;
    manager
        .remove_in(tx.clone(), NAME, Default::default())
        .await?;
    manager
        .remove_in(tx.clone(), BUFFERS, Default::default())
        .await?;
    tx.commit().await?;
    tx.dispose()?;
    let replacement = manager
        .get_or_add_dictionary::<i32, Vec<u8>>(NAME, Default::default())
        .await?;
    assert_eq!(replacement.count(), 0);
    let tx = manager.create_transaction()?;
    replacement
        .add(tx.clone(), 1, vec![8, 9], Default::default())
        .await?;
    tx.commit().await?;
    tx.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dictionary_schemas_survive_checkpoint_redo_and_replacement() -> Result<()> {
    const CHILD: &str = "FUBE_RC_KTL_PARTITION";
    const GENERATION: &str = "FUBE_RC_KTL_GENERATION";
    if let Ok(id) = env::var(CHILD) {
        let partition = Uuid::parse_str(&id).unwrap();
        let generation = env::var(GENERATION).unwrap().parse().unwrap();
        let folder = env::temp_dir().join("work");
        let (_host, manager) = persisted_primary(partition, &folder, generation).await?;
        match generation {
            1 => {
                seed(
                    &manager,
                    &folder.join(format!("{}_1/StateManager.cpt", partition.simple())),
                )
                .await?
            }
            2 => replace(&manager).await?,
            _ => unreachable!(),
        }
        // No graceful Close or in-memory provider handles across restarts.
        std::process::exit(73);
    }

    let partition = Uuid::new_v4();
    let scratch = env::temp_dir().join(format!("rc-ktl-{partition}"));
    let folder = scratch.join("work");
    fs::create_dir(&scratch)?;
    fs::create_dir(&folder)?;
    for generation in ["1", "2"] {
        let output = Command::new(env::current_exe()?)
            .args([
                "--exact",
                "persistence::dictionary_schemas_survive_checkpoint_redo_and_replacement",
            ])
            .env(CHILD, partition.to_string())
            .env(GENERATION, generation)
            .env("TMPDIR", &scratch)
            .output()?;
        assert_eq!(
            output.status.code(),
            Some(73),
            "generation {generation}: {output:?}"
        );
    }
    let (host, manager) = persisted_primary(partition, &folder, 3).await?;
    assert!(manager
        .try_get_dictionary::<i32, Vec<u8>>(BUFFERS)?
        .is_none());
    assert!(matches!(
        manager.try_get_dictionary::<i32, i32>(NAME),
        Err(Error::InvalidInput("TStore type mismatch"))
    ));
    let replacement = manager.try_get_dictionary::<i32, Vec<u8>>(NAME)?.unwrap();
    assert_eq!(replacement.count(), 1);
    let tx = manager.create_transaction()?;
    assert!(
        replacement
            .try_update(tx.clone(), 1, vec![10], &vec![8, 9], Default::default())
            .await?
    );
    tx.commit().await?;
    tx.dispose()?;
    let reader = manager.create_transaction()?;
    assert_eq!(
        replacement
            .try_get_value(reader.clone(), &1, LockMode::Default, immediate())
            .await?,
        Some(vec![10])
    );
    reader.dispose()?;
    host.drop_replica().await?;
    fs::remove_dir(&folder)?;
    fs::remove_dir_all(scratch)?;
    Ok(())
}
