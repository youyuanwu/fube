use super::*;
use fube_store::checkpoint::MetadataManager;
use fube_txn::storage::Operation;
use std::{fs, path::PathBuf, sync::Weak};

#[path = "cold_recovery.rs"]
mod cold_recovery;

fn overlay(folder: &std::path::Path, partition: Uuid, replica: i64) -> fube_log::OverlayLog {
    fube_log::OverlayLog::resume(
        &folder.join(format!("{partition}_{replica}.stlog")),
        partition,
    )
    .unwrap()
}

fn current_log(
    folder: &std::path::Path,
    partition: Uuid,
    replica: i64,
) -> (fube_log::RvdWriter, Uuid) {
    let log = overlay(folder, partition, replica);
    let id = log
        .resolve_alias(&format!("Log_{partition}_{replica}"))
        .unwrap()
        .unwrap();
    let writer = log.open_container(id).unwrap();
    writer
        .check_dedicated(&folder.join(format!("{id}.SFLog")), id)
        .unwrap();
    (writer, id)
}

async fn persisted_primary(
    partition: Uuid,
    folder: &std::path::Path,
    previous: Option<Epoch>,
    epoch: Epoch,
) -> Fixture {
    let fixture = Fixture::start_with_settings(
        partition,
        1,
        ReplicaRole::Primary,
        previous.unwrap_or(epoch),
        None,
        if previous.is_some() {
            ReplicaStart::Reopen
        } else {
            ReplicaStart::Persisted
        },
        Some(folder.to_owned()),
    )
    .await;
    if let Some(previous) = previous {
        assert_eq!(fixture.owner.get_role(), ReplicaRole::Unknown);
        assert!(!fixture.owner.get_is_readable());
        assert!(fixture.owner.create_transaction().is_err());
        assert_eq!(fixture.owner.get_current_epoch().unwrap(), previous);
        let tail = fixture.owner.get_last_committed_sequence_number().unwrap();
        fixture.host.get_status().await.unwrap();
        let standby = fixture.native.status().unwrap();
        assert_eq!(standby.progress.last, tail);
        assert_eq!(standby.service_role, ReplicaRole::Unknown);
        assert_eq!(standby.replicator_role, ReplicaRole::Unknown);
        assert_eq!(
            standby.access(),
            (
                ServicePartitionAccessStatus::NotPrimary,
                ServicePartitionAccessStatus::NotPrimary
            )
        );
        fixture
            .host
            .catch_up(membership(epoch, &[]), membership(previous, &[]))
            .await
            .unwrap();
        assert_eq!(fixture.owner.get_role(), ReplicaRole::Primary);
        assert_eq!(
            fixture.native.access_status().unwrap().1,
            ServicePartitionAccessStatus::ReconfigurationPending
        );
    }
    fixture.configure(epoch, &[]).await;
    assert_eq!(
        fixture.native.access_status().unwrap().1,
        ServicePartitionAccessStatus::Granted
    );
    assert!(fixture.owner.get_has_persisted_state());
    assert_eq!(fixture.owner.get_current_epoch().unwrap(), epoch);
    fixture
}

async fn checkpointed_primary(partition: Uuid, folder: &std::path::Path) -> (Fixture, Receipts) {
    let primary = persisted_primary(partition, folder, None, INITIAL).await;
    primary.add_store().await;
    let registry = folder.join(format!("{}_1/StateManager.cpt", partition.simple()));
    let empty = fs::metadata(&registry).unwrap().len();
    let mut receipts = Receipts::default();
    write_batch(&primary, &mut receipts, 1..=6).await;
    // Provider Complete precedes publication of the nonempty registry.
    tokio::time::timeout(Duration::from_secs(10), async {
        while !fs::metadata(&registry).is_ok_and(|m| m.len() > empty) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("automatic TStore checkpoint did not publish");
    (primary, receipts)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_retirement_preserves_the_replacement_store_across_restart() {
    use fube_txn::storage::{PhysicalLogReader, ProviderMode, Recovery, StateManagerCheckpoint};

    let partition = Uuid::new_v4();
    let folder = std::env::temp_dir().join(format!("store-retire-{partition}"));
    fs::create_dir(&folder).unwrap();
    let (primary, _) = checkpointed_primary(partition, &folder).await;
    let state = folder.join(format!("{}_1", partition.simple()));
    let old = fs::read_dir(&state)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap();
    let metadata = old.join("current_metadata.sfm");
    let old_id: i64 = old.file_name().unwrap().to_str().unwrap().parse().unwrap();
    let removed = primary.store();
    let tx = primary.owner.create_transaction().unwrap();
    primary
        .owner
        .remove(tx.clone(), NAME.into(), None, Cancellation::default())
        .await
        .unwrap();
    let deleted = commit(&tx).await;
    assert!(primary.owner.get(NAME).is_err());
    assert!(metadata.is_file(), "soft delete must retain the checkpoint");
    primary.add_store().await;
    assert!(!Arc::ptr_eq(&removed, &primary.store()));
    let mut receipts = Receipts::default();
    let wait_for_removal = async || {
        tokio::time::timeout(Duration::from_secs(10), async {
            while old.try_exists().unwrap() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("deleted TStore was not retired");
    };
    write_batch(&primary, &mut receipts, 11..=16).await;
    wait_for_removal().await;
    assert!(removed.get_current_state().is_err());
    verify_replicas([&primary], INITIAL, &receipts).await;
    drop(primary);

    let rows = || {
        let (log, stream) = current_log(&folder, partition, 1);
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        assert!(plan.info().complete_checkpoint.is_some());
        StateManagerCheckpoint::recover(&state, partition, 1, &plan)
            .unwrap()
            .metadata()
            .to_vec()
    };
    // The just-published file still contains the tombstone. Reopen tracks
    // the deleted object without recovering or recreating its TStore files.
    let published = rows();
    assert_eq!(published.len(), 2);
    let retired = published.iter().find(|row| row.id == old_id).unwrap();
    assert_eq!(
        (retired.mode, retired.delete_lsn),
        (ProviderMode::DelayDelete, deleted)
    );
    let live = published
        .iter()
        .find(|row| row.mode == ProviderMode::Active)
        .unwrap();
    let primary = persisted_primary(partition, &folder, Some(INITIAL), SWAP).await;
    assert!(old.is_dir() && !metadata.exists());
    verify_replicas([&primary], SWAP, &receipts).await;
    write_batch(&primary, &mut receipts, 17..=22).await;
    wait_for_removal().await;
    let registry = state.join("StateManager.cpt");
    let with_tombstone = fs::read(&registry).unwrap();
    write_batch(&primary, &mut receipts, 23..=28).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !fs::read(&registry).is_ok_and(|bytes| bytes != with_tombstone) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("next checkpoint did not replace the tombstone");
    verify_replicas([&primary], SWAP, &receipts).await;
    drop(primary);
    assert_eq!(rows(), std::slice::from_ref(live));
    fs::remove_dir_all(folder).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_primary_recovers_checkpoint_and_redo_after_process_exit() {
    const CHILD: &str = "FUBE_STORE_KTL_PRIMARY";
    if let Ok(id) = std::env::var(CHILD) {
        let partition = Uuid::parse_str(&id).unwrap();
        let folder = PathBuf::from(std::env::var_os("FUBE_STORE_KTL_WORK").unwrap());
        let (primary, mut receipts) = checkpointed_primary(partition, &folder).await;
        write_batch(&primary, &mut receipts, 7..=7).await;
        fs::write(folder.join("receipt"), receipts.commits[&7].to_le_bytes()).unwrap();
        std::process::exit(73);
    }

    let partition = Uuid::new_v4();
    let folder = std::env::temp_dir().join(format!("store-ktl-{partition}"));
    fs::create_dir(&folder).unwrap();
    // The child exits before its model deployment's Drop can run.
    let deployment = folder.join("child");
    fs::create_dir(&deployment).unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "persistence::public_ktl_primary_recovers_checkpoint_and_redo_after_process_exit",
        ])
        .env(CHILD, partition.to_string())
        .env("FUBE_STORE_KTL_WORK", &folder)
        .env("TMPDIR", &deployment)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(73), "{output:?}");
    fs::remove_dir_all(deployment).unwrap();
    let receipt = folder.join("receipt");
    let commit_lsn = i64::from_le_bytes(fs::read(&receipt).unwrap().try_into().unwrap());
    let primary = persisted_primary(partition, &folder, Some(INITIAL), SWAP).await;
    assert_eq!(primary.store().count(), 6);
    assert_eq!(
        primary.buffers.0.load(Ordering::Relaxed),
        1,
        "only redo decodes a value"
    );
    let (tx, view) = primary.begin();
    assert_eq!(
        view.conditional_get(&1, None, Cancellation::default())
            .await
            .unwrap(),
        Some((commit_lsn, vec![7; PAYLOAD]))
    );
    let (version, value) = view
        .conditional_get(&2, None, Cancellation::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(value, vec![2; PAYLOAD]);
    assert!(version < commit_lsn);
    assert!(view
        .conditional_update(2, vec![8], Some(version), None, Cancellation::default())
        .await
        .unwrap());
    let next = commit(&tx).await;
    assert!(next > commit_lsn);
    drop(primary);

    let epoch = Epoch {
        configuration_number: 3 << 32,
        ..SWAP
    };
    let primary = persisted_primary(partition, &folder, Some(SWAP), epoch).await;
    let (tx, view) = primary.begin();
    assert_eq!(
        view.conditional_get(&2, None, Cancellation::default())
            .await
            .unwrap(),
        Some((next, vec![8]))
    );
    tx.dispose().unwrap();
    primary.host.drop_replica().await.unwrap();
    drop(primary);
    fs::remove_file(receipt).unwrap();
    fs::remove_dir(folder).unwrap();
}

fn save_receipts(folder: &std::path::Path, receipts: &Receipts) {
    let versions: Vec<_> = receipts
        .commits
        .values()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    fs::write(folder.join("receipts"), versions).unwrap();
}

fn load_receipts(folder: &std::path::Path, count: u8) -> Receipts {
    let versions = fs::read(folder.join("receipts")).unwrap();
    assert_eq!(versions.len(), usize::from(count) * 8);
    let mut receipts = Receipts::default();
    for (marker, version) in (1..=count).zip(versions.as_chunks::<8>().0) {
        receipts.current.insert(i32::from(marker % KEYS), marker);
        receipts
            .commits
            .insert(marker, i64::from_le_bytes(*version));
    }
    receipts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_new_secondary_build_replicate_and_recover() {
    const CHILD: &str = "FUBE_STORE_KTL_SECONDARY";
    if let Ok(count) = std::env::var(CHILD) {
        let count = count.parse::<u8>().unwrap();
        let partition = Uuid::parse_str(&std::env::var("FUBE_STORE_PARTITION").unwrap()).unwrap();
        let folder = PathBuf::from(std::env::var_os("FUBE_STORE_KTL_WORK").unwrap());
        let (primary, mut receipts) = checkpointed_primary(partition, &folder).await;
        write_batch(&primary, &mut receipts, 7..=count).await;
        let changes = Arc::new(Recorder::default());
        let target = Fixture::start_with_settings(
            partition,
            2,
            ReplicaRole::IdleSecondary,
            INITIAL,
            Some(changes.clone()),
            ReplicaStart::Persisted,
            Some(folder.clone()),
        )
        .await;
        assert!(target.owner.get_has_persisted_state());
        assert!(!target.owner.get_is_readable());
        assert!(target.owner.create_transaction().is_err());
        tokio::time::timeout(Duration::from_secs(15), primary.build(&target))
            .await
            .expect("persisted Build stalled");
        let full = count > 7;
        assert_eq!(
            changes
                .rebuilds
                .lock()
                .unwrap()
                .iter()
                .any(|rows| !rows.is_empty()),
            full
        );
        primary.change_membership(INITIAL, &[], &[&target]).await;
        verify_replicas([&primary, &target], INITIAL, &receipts).await;
        write_batch(&primary, &mut receipts, count + 1..=count + 2).await;
        verify_replicas([&primary, &target], INITIAL, &receipts).await;
        let last = receipts.commits[&(count + 2)];
        assert!(changes
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|(_, lsn, primary, _)| *lsn == last && !primary));
        save_receipts(&folder, &receipts);
        std::process::exit(73);
    }

    // Before head truncation a fresh target needs only the log. Once the
    // bootstrap suffix has been reclaimed it needs protocol-1 state as well.
    for count in [7_u8, 21] {
        let partition = Uuid::new_v4();
        let folder = std::env::temp_dir().join(format!("store-secondary-{partition}"));
        let deployment = folder.join("child");
        fs::create_dir_all(&deployment).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "persistence::public_ktl_new_secondary_build_replicate_and_recover",
                "--nocapture",
            ])
            .env(CHILD, count.to_string())
            .env("FUBE_STORE_PARTITION", partition.to_string())
            .env("FUBE_STORE_KTL_WORK", &folder)
            .env("TMPDIR", &deployment)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(73), "count {count}: {output:?}");
        {
            let log = overlay(&folder, partition, 2);
            assert_eq!(
                log.resolve_alias(&format!("Log_{partition}_2_Backup"))
                    .unwrap()
                    .is_some(),
                count > 7
            );
            assert!(log
                .resolve_alias(&format!("Log_{partition}_2_Copy"))
                .unwrap()
                .is_none());
        }
        let mut receipts = load_receipts(&folder, count + 2);
        let reopened = Fixture::start_with_settings(
            partition,
            2,
            ReplicaRole::Primary,
            INITIAL,
            None,
            ReplicaStart::Reopen,
            Some(folder.clone()),
        )
        .await;
        assert_eq!(reopened.owner.get_role(), ReplicaRole::Unknown);
        assert!(!reopened.owner.get_is_readable());
        let unsupported = reopened
            .owner
            .replicator()
            .change_role(
                INITIAL,
                ReplicaRole::ActiveSecondary,
                Cancellation::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(unsupported.native_result_code() as u32, 0x80004001);
        assert_eq!(reopened.owner.get_role(), ReplicaRole::Unknown);
        assert!(
            reopened.owner.get_last_committed_sequence_number().unwrap()
                >= receipts.commits[&(count + 2)]
        );
        reopened
            .host
            .catch_up(membership(SWAP, &[]), membership(INITIAL, &[]))
            .await
            .unwrap();
        reopened.configure(SWAP, &[]).await;
        verify_replicas([&reopened], SWAP, &receipts).await;
        write_batch(&reopened, &mut receipts, count + 3..=count + 3).await;
        reopened.host.drop_replica().await.unwrap();
        assert!(!folder.join(format!("{partition}_2.stlog")).exists());
        assert!(folder.join(format!("{partition}_1.stlog")).is_file());
        fs::remove_dir_all(folder).unwrap();
    }
}

async fn persisted_idle(partition: Uuid, folder: &std::path::Path, id: i64) -> Fixture {
    Fixture::start_with_settings(
        partition,
        id,
        ReplicaRole::IdleSecondary,
        INITIAL,
        None,
        ReplicaStart::Persisted,
        Some(folder.to_owned()),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_primary_swap_continues_all_logs_and_restarts_the_demoted_replica() {
    use fube_txn::storage::{InformationEvent, PhysicalLogReader, RecordData, Recovery};
    let partition = Uuid::new_v4();
    let folder = std::env::temp_dir().join(format!("store-swap-{partition}"));
    fs::create_dir(&folder).unwrap();
    let (original, mut receipts) = checkpointed_primary(partition, &folder).await;
    let target = persisted_idle(partition, &folder, 2).await;
    let third = persisted_idle(partition, &folder, 3).await;
    original.build(&target).await;
    original.build(&third).await;
    let initial = original
        .change_membership(INITIAL, &[], &[&target, &third])
        .await;
    let before = verify_replicas([&original, &target, &third], INITIAL, &receipts).await;
    let stores = [original.store(), target.store(), third.store()];
    swap_primary(&original, &target, &third, initial, before, &receipts).await;
    write_batch(&target, &mut receipts, 7..=13).await;
    verify_replicas([&target, &original, &third], SWAP, &receipts).await;
    for (prior, replica) in stores.iter().zip([&original, &target, &third]) {
        assert!(Arc::ptr_eq(prior, &replica.store()));
    }
    drop(stores);
    drop(target);
    drop(original);
    drop(third);
    for id in 1..=3 {
        let (log, stream) = current_log(&folder, partition, id);
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        assert_eq!(plan.info().vector.last().unwrap().epoch, SWAP);
        assert!(plan.info().tail_lsn >= receipts.commits[&13]);
        assert!(plan.info().checkpoint_lsn > before);
        let swaps: Vec<_> = reader
            .records()
            .map(Result::unwrap)
            .filter(|record| record.data == RecordData::Information(InformationEvent::PrimarySwap))
            .map(|record| record.lsn)
            .collect();
        if id == 1 {
            assert_eq!(swaps.len(), 1);
            assert!(swaps[0] >= before && swaps[0] < receipts.commits[&7]);
        } else {
            assert!(swaps.is_empty());
        }
    }
    let next = Epoch {
        configuration_number: 3 << 32,
        ..SWAP
    };
    let reopened = persisted_primary(partition, &folder, Some(SWAP), next).await;
    verify_replicas([&reopened], next, &receipts).await;
    write_batch(&reopened, &mut receipts, 14..=14).await;
    drop(reopened);
    fs::remove_dir_all(folder).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_surviving_quorum_promotes_after_primary_process_exit() {
    use fube_txn::storage::{PhysicalLogReader, RecordData, Recovery};
    use std::io::{Read, Write};
    use ReplicaRole::{ActiveSecondary, IdleSecondary, Primary};
    const CHILD: &str = "FUBE_KTL_FAILOVER_PRIMARY";
    let initial = Epoch {
        configuration_number: INITIAL.configuration_number + 1,
        ..INITIAL
    };
    let member = |id: i64, role, address| NativeReplicaDescriptor {
        node_id: [id as u8; 16],
        node_instance: 1,
        replica_id: id,
        incarnation: id + 10,
        role,
        previous_role: ReplicaRole::None,
        up: true,
        ready: true,
        must_catch_up: false,
        address,
        progress: ReplicationProgress::EMPTY,
    };
    if let Ok(id) = std::env::var(CHILD) {
        let partition = Uuid::parse_str(&id).unwrap();
        let folder = PathBuf::from(std::env::var_os("FUBE_STORE_KTL_WORK").unwrap());
        let (primary, mut receipts) = checkpointed_primary(partition, &folder).await;
        let mut peers = Vec::new();
        for id in [2, 3] {
            let address = std::env::var(format!("FUBE_KTL_PEER_{id}")).unwrap();
            let peer = member(id, IdleSecondary, address);
            primary
                .host
                .build(peer.clone(), Cancellation::default())
                .await
                .unwrap();
            peers.push(peer);
        }
        // The parent owns both live secondary hosts. Wait for their actual
        // ActiveSecondary progress before installing the three-member set.
        fs::write(folder.join("built"), []).unwrap();
        for peer in &mut peers {
            let mut progress = [0; 16];
            std::io::stdin().read_exact(&mut progress).unwrap();
            peer.progress.first = i64::from_le_bytes(progress[..8].try_into().unwrap());
            peer.progress.last = i64::from_le_bytes(progress[8..].try_into().unwrap());
            peer.role = ActiveSecondary;
        }
        let current = configuration(initial, peers);
        primary
            .host
            .catch_up(current.clone(), membership(INITIAL, &[]))
            .await
            .unwrap();
        primary.host.configure(current).await.unwrap();
        write_batch(&primary, &mut receipts, 7..=7).await;
        // The second Add publishes the pending Begin and Operation. A
        // different transaction's commit puts both in the quorum prefix.
        let (_pending, view) = primary.begin();
        for key in [41, 42] {
            view.add(key, vec![1], None, Cancellation::default())
                .await
                .unwrap();
        }
        write_batch(&primary, &mut receipts, 8..=8).await;
        save_receipts(&folder, &receipts);
        std::process::exit(73);
    }

    let partition = Uuid::new_v4();
    let folder = std::env::temp_dir().join(format!("store-failover-{partition}"));
    let deployment = folder.join("child");
    fs::create_dir_all(&deployment).unwrap();
    let a = persisted_idle(partition, &folder, 2).await;
    let b = persisted_idle(partition, &folder, 3).await;
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "persistence::public_ktl_surviving_quorum_promotes_after_primary_process_exit",
            "--nocapture",
        ])
        .env(CHILD, partition.to_string())
        .env("FUBE_STORE_KTL_WORK", &folder)
        .env("FUBE_KTL_PEER_2", a.host.replication_address().unwrap())
        .env("FUBE_KTL_PEER_3", b.host.replication_address().unwrap())
        .env("TMPDIR", &deployment)
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !folder.join("built").try_exists().unwrap() {
            assert_eq!(
                child.try_wait().unwrap(),
                None,
                "primary exited before Build"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("primary did not build both replicas");
    let mut input = child.stdin.take().unwrap();
    for replica in [&a, &b] {
        replica.host.change_role(ActiveSecondary).await.unwrap();
        let progress = replica.descriptor(ActiveSecondary).progress;
        input.write_all(&progress.first.to_le_bytes()).unwrap();
        input.write_all(&progress.last.to_le_bytes()).unwrap();
    }
    drop(input);
    assert_eq!(child.wait().unwrap().code(), Some(73));
    fs::remove_dir_all(deployment).unwrap();
    let mut receipts = load_receipts(&folder, 8);
    let open_log = |id: i64| current_log(&folder, partition, id);
    let inherited = {
        let (log, stream) = open_log(1);
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        assert_eq!(plan.info().pending.len(), 1);
        *plan.info().pending.keys().next().unwrap()
    };
    a.host.get_status().await.unwrap();
    b.host.get_status().await.unwrap();
    let (winner, peer) =
        if a.native.status().unwrap().progress.last >= b.native.status().unwrap().progress.last {
            (&a, &b)
        } else {
            (&b, &a)
        };
    assert!(winner.native.status().unwrap().progress.last >= receipts.commits[&8]);
    let mut lost = member(1, Primary, String::new());
    lost.up = false;
    peer.host.change_epoch(SWAP).await.unwrap();
    winner
        .host
        .swap_primary(
            Primary,
            membership(SWAP, &[peer]),
            configuration(initial, vec![lost, peer.descriptor(ActiveSecondary)]),
        )
        .await
        .unwrap();
    winner.configure(SWAP, &[peer]).await;
    verify_replicas([winner, peer], SWAP, &receipts).await;
    write_batch(winner, &mut receipts, 9..=10).await;

    let standby = Fixture::start_with_settings(
        partition,
        1,
        ActiveSecondary,
        SWAP,
        None,
        ReplicaStart::Reopen,
        Some(folder.clone()),
    )
    .await;
    assert_eq!(standby.owner.get_role(), ReplicaRole::Unknown);
    assert!(!standby.owner.get_is_readable());
    standby.host.open_idle().await.unwrap();
    winner.build(&standby).await;
    winner
        .change_membership(SWAP, &[peer], &[peer, &standby])
        .await;
    write_batch(winner, &mut receipts, 11..=11).await;
    verify_replicas([winner, peer, &standby], SWAP, &receipts).await;
    drop(standby);
    drop(a);
    drop(b);
    let mut abort_lsn = None;
    for id in 1..=3 {
        let (log, stream) = open_log(id);
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        assert!(plan.info().pending.is_empty());
        let ends: Vec<_> = reader
            .records()
            .map(Result::unwrap)
            .filter_map(|r| match r.data {
                RecordData::End {
                    transaction_id,
                    committed,
                } if transaction_id == inherited => Some((r.lsn, committed)),
                _ => None,
            })
            .collect();
        assert_eq!(ends.len(), 1);
        let lsn = *abort_lsn.get_or_insert(ends[0].0);
        assert_eq!(ends, [(lsn, false)]);
        assert!(lsn > receipts.commits[&8]);
    }
    fs::remove_dir_all(folder).unwrap();
}

async fn detached_secondary(
    partition: Uuid,
    folder: &std::path::Path,
) -> (Fixture, Receipts, Epoch, i64) {
    let (primary, mut receipts) = checkpointed_primary(partition, folder).await;
    let target = persisted_idle(partition, folder, 2).await;
    primary.build(&target).await;
    let joined = primary.change_membership(INITIAL, &[], &[&target]).await;
    write_batch(&primary, &mut receipts, 7..=8).await;
    verify_replicas([&primary, &target], INITIAL, &receipts).await;
    // Matching tails can precede the idle barrier. Detach only after the
    // Secondary has applied the barrier advertising the preceding LSN.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let tail = primary.owner.get_last_committed_sequence_number().unwrap();
            if primary.owner.get_last_stable_sequence_number().unwrap() == tail
                && target.owner.get_last_committed_sequence_number().unwrap() == tail
                && target.owner.get_last_stable_sequence_number().unwrap() == tail - 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("replicas did not reach the idle barrier before detaching");
    let reduced = primary.change_membership(joined, &[&target], &[]).await;
    let tail = target.owner.get_last_committed_sequence_number().unwrap();
    drop(target);
    (primary, receipts, reduced, tail)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_standby_rejoins_matching_and_lagging_histories() {
    use fube_txn::storage::{InformationEvent, PhysicalLogReader, RecordData, Recovery};
    use ReplicaRole::{ActiveSecondary, IdleSecondary};

    for missing in [0, 3] {
        let partition = Uuid::new_v4();
        let folder = std::env::temp_dir().join(format!("store-rejoin-{partition}"));
        fs::create_dir(&folder).unwrap();
        let (primary, mut receipts, reduced, tail) = detached_secondary(partition, &folder).await;
        let original = current_log(&folder, partition, 2).1;
        write_batch(&primary, &mut receipts, 9..=8 + missing).await;
        let changes = Arc::new(Recorder::default());
        let standby = Fixture::start_with_settings(
            partition,
            2,
            ActiveSecondary,
            reduced,
            Some(changes.clone()),
            ReplicaStart::Reopen,
            Some(folder.clone()),
        )
        .await;
        standby.host.get_status().await.unwrap();
        assert_eq!(standby.native.status().unwrap().progress.last, tail);
        assert_eq!(
            primary.owner.get_last_committed_sequence_number().unwrap() == tail,
            missing == 0
        );
        assert_eq!(standby.owner.get_role(), ReplicaRole::Unknown);
        assert!(!standby.owner.get_is_readable());
        let rebuilds = changes.rebuilds.lock().unwrap().len();
        changes.events.lock().unwrap().clear();
        standby.host.open_idle().await.unwrap();
        assert_eq!(standby.owner.get_role(), IdleSecondary);
        assert!(standby.owner.create_transaction().is_err());
        primary.build(&standby).await;
        primary.change_membership(reduced, &[], &[&standby]).await;
        verify_replicas([&primary, &standby], INITIAL, &receipts).await;
        assert_eq!(changes.rebuilds.lock().unwrap().len(), rebuilds);
        assert_eq!(
            changes
                .events
                .lock()
                .unwrap()
                .iter()
                .map(|(_, lsn, _, _)| *lsn)
                .collect::<Vec<_>>(),
            (9..=8 + missing)
                .map(|marker| receipts.commits[&marker])
                .collect::<Vec<_>>()
        );
        let live = 9 + missing;
        write_batch(&primary, &mut receipts, live..=live).await;
        verify_replicas([&primary, &standby], INITIAL, &receipts).await;
        drop(standby);
        drop(primary);
        {
            assert!(overlay(&folder, partition, 2)
                .resolve_alias(&format!("Log_{partition}_2_Backup"))
                .unwrap()
                .is_none());
            let (log, id) = current_log(&folder, partition, 2);
            assert_eq!(id, original);
            let reader = PhysicalLogReader::new(log.recovered_logical_stream(original).unwrap());
            let Recovery::Replay(plan) = reader.recover().unwrap() else {
                panic!()
            };
            assert!(plan.info().tail_lsn >= receipts.commits[&live]);
            // CopyNone has no log stage. Partial marks exactly one boundary
            // after the recovered prefix, before accepting live replication.
            let copied: Vec<_> = reader
                .records()
                .map(Result::unwrap)
                .filter(|r| {
                    r.lsn > tail
                        && matches!(
                            r.data,
                            RecordData::Information(InformationEvent::CopyFinished)
                        )
                })
                .collect();
            assert_eq!(copied.len(), usize::from(missing != 0));
            if let Some(record) = copied.first() {
                assert!(
                    (receipts.commits[&(live - 1)]..receipts.commits[&live]).contains(&record.lsn)
                );
            }
        }
        fs::remove_dir_all(folder).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_standby_rejoins_by_replacing_a_populated_checkpoint() {
    use fube_txn::storage::{PhysicalLogReader, Recovery};

    let partition = Uuid::new_v4();
    let folder = std::env::temp_dir().join(format!("store-full-{partition}"));
    fs::create_dir(&folder).unwrap();
    let (primary, mut receipts, reduced, tail) = detached_secondary(partition, &folder).await;
    let original = current_log(&folder, partition, 2).1;
    write_batch(&primary, &mut receipts, 9..=30).await;
    let changes = Arc::new(Recorder::default());
    let standby = Fixture::start_with_settings(
        partition,
        2,
        ReplicaRole::ActiveSecondary,
        reduced,
        Some(changes.clone()),
        ReplicaStart::Reopen,
        Some(folder.clone()),
    )
    .await;
    assert_eq!(
        standby.owner.get_last_committed_sequence_number().unwrap(),
        tail
    );
    {
        let recovered = changes.rebuilds.lock().unwrap();
        assert_eq!(recovered.len(), 1);
        assert!(!recovered[0].is_empty());
    }
    standby.host.open_idle().await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(15),
        primary.host.build(
            standby.descriptor(ReplicaRole::IdleSecondary),
            Cancellation::default(),
        ),
    )
    .await
    .expect("Full replacement stalled")
    .unwrap();
    assert!(!standby.owner.get_is_readable());
    assert!(standby.owner.create_transaction().is_err());
    standby
        .host
        .change_role(ReplicaRole::ActiveSecondary)
        .await
        .unwrap();
    let joined = primary.change_membership(reduced, &[], &[&standby]).await;
    verify_replicas([&primary, &standby], INITIAL, &receipts).await;
    {
        let rebuilds = changes.rebuilds.lock().unwrap();
        assert_eq!(rebuilds.len(), 2, "reuse the recovered provider");
        assert_eq!(rebuilds[1].len(), usize::from(KEYS));
        for (key, (lsn, value)) in &rebuilds[1] {
            assert!(*lsn > tail);
            assert_eq!(*lsn, receipts.commits[&value[0]]);
            assert_eq!(*key, i32::from(value[0] % KEYS));
        }
    }
    write_batch(&primary, &mut receipts, 31..=31).await;
    verify_replicas([&primary, &standby], INITIAL, &receipts).await;
    drop(standby);
    drop(primary);
    {
        let catalog = overlay(&folder, partition, 2);
        assert!(catalog
            .resolve_alias(&format!("Log_{partition}_2_Copy"))
            .unwrap()
            .is_none());
        assert_eq!(
            catalog
                .resolve_alias(&format!("Log_{partition}_2_Backup"))
                .unwrap(),
            Some(original)
        );
        catalog
            .open_container(original)
            .unwrap()
            .check_dedicated(&folder.join(format!("{original}.SFLog")), original)
            .unwrap();
    }
    let promoted = {
        let (log, stream) = current_log(&folder, partition, 2);
        assert_ne!(stream, original);
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        assert!(plan.info().head.lsn > tail);
        assert!(plan.info().complete_checkpoint.is_some());
        stream
    };
    let recovered = promote_standby(partition, &folder, joined, SWAP).await;
    verify_replicas([&recovered], SWAP, &receipts).await;
    write_batch(&recovered, &mut receipts, 32..=32).await;
    recovered.host.drop_replica().await.unwrap();
    for id in [original, promoted] {
        assert!(!folder.join(format!("{id}.SFLog")).exists());
        assert!(!folder.join(format!("{id}.SFLog:MBInfo")).exists());
    }
    drop(recovered);
    fs::remove_dir_all(folder).unwrap();
}

async fn promote_standby(
    partition: Uuid,
    folder: &std::path::Path,
    previous: Epoch,
    next: Epoch,
) -> Fixture {
    let recovered = Fixture::start_with_settings(
        partition,
        2,
        ReplicaRole::Primary,
        previous,
        None,
        ReplicaStart::Reopen,
        Some(folder.to_owned()),
    )
    .await;
    recovered
        .host
        .catch_up(membership(next, &[]), membership(previous, &[]))
        .await
        .unwrap();
    recovered.configure(next, &[]).await;
    recovered
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_full_replacement_can_move_the_checkpoint_backwards() {
    use fube_txn::storage::{PhysicalLogReader, Recovery, StateManagerCheckpoint};

    let partition = Uuid::new_v4();
    let folder = std::env::temp_dir().join(format!("store-full-reset-{partition}"));
    fs::create_dir(&folder).unwrap();
    let (primary, mut receipts, reduced, _) = detached_secondary(partition, &folder).await;
    drop(primary);
    // Advance only the detached history, including several checkpoint cycles.
    let ahead = promote_standby(partition, &folder, reduced, SWAP).await;
    let mut discarded = Receipts {
        commits: receipts.commits.clone(),
        current: receipts.current.clone(),
    };
    write_batch(&ahead, &mut discarded, 9..=22).await;
    drop(ahead);

    let state = folder.join(format!("{}_2", partition.simple()));
    let (provider, old_lsn) = {
        let (log, stream) = current_log(&folder, partition, 2);
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        let old = StateManagerCheckpoint::recover(&state, partition, 2, &plan).unwrap();
        let id = old
            .metadata()
            .iter()
            .find(|row| row.name == NAME)
            .unwrap()
            .id;
        (state.join(id.to_string()), old.checkpoint_lsn())
    };
    let current = provider.join("current_metadata.sfm");
    let previous = fs::read(&current).unwrap();
    let epoch = Epoch {
        data_loss_number: 2,
        configuration_number: 3 << 32,
    };
    let primary = persisted_primary(partition, &folder, Some(INITIAL), epoch).await;
    assert!(primary.owner.get_last_committed_sequence_number().unwrap() < old_lsn);
    let target = Fixture::start_with_settings(
        partition,
        2,
        ReplicaRole::ActiveSecondary,
        epoch,
        None,
        ReplicaStart::Reopen,
        Some(folder.clone()),
    )
    .await;
    target.host.open_idle().await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), primary.build(&target))
        .await
        .expect("lower-LSN Full replacement stalled");
    primary.change_membership(epoch, &[], &[&target]).await;
    verify_replicas([&primary, &target], epoch, &receipts).await;
    drop(target);
    drop(primary);

    // Reconstruct the promoted-but-not-completed window using the real
    // replacement log and both generations' native metadata.
    {
        let (mut log, stream) = current_log(&folder, partition, 2);
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        let Recovery::Replay(plan) = reader.recover().unwrap() else {
            panic!()
        };
        assert!(plan.info().checkpoint_lsn < old_lsn);
        let end = reader
            .records()
            .map(Result::unwrap)
            .find(|record| record.position == plan.info().end_checkpoint)
            .unwrap();
        assert!(end.linked_physical.is_none());
        log.resume_logical_stream(stream)
            .unwrap()
            .truncate_tail(end.next_position)
            .unwrap();
    }
    fs::rename(&current, provider.join("temp_metadata.sfm")).unwrap();
    fs::write(provider.join("backup_metadata.sfm"), previous).unwrap();
    // Without the first End in the promoted log, regression is still invalid.
    assert!(matches!(
        MetadataManager::open(&provider, Arc::new(Int32Serializer))
            .unwrap()
            .complete_checkpoint(),
        Err(Error::InvalidInput("regressing TStore checkpoint LSN"))
    ));
    let next = Epoch {
        configuration_number: 4 << 32,
        ..epoch
    };
    let recovered = promote_standby(partition, &folder, epoch, next).await;
    verify_replicas([&recovered], next, &receipts).await;
    write_batch(&recovered, &mut receipts, 9..=9).await;
    drop(recovered);
    fs::remove_dir_all(folder).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_standby_rejoins_after_false_progress() {
    use fube_txn::storage::{
        InformationEvent, PhysicalLogReader, PhysicalLogWriter, RecordData, Recovery,
        StateManagerCheckpoint,
    };

    for replace in [false, true] {
        let partition = Uuid::new_v4();
        let folder = std::env::temp_dir().join(format!("store-divergent-{partition}"));
        fs::create_dir(&folder).unwrap();
        let (mut primary, mut receipts, reduced, shared) =
            detached_secondary(partition, &folder).await;
        let state = folder.join(format!("{}_2", partition.simple()));
        let transaction_id = 101;
        // A locally marked decision which was never stable at the source.
        let (stream, discarded) = {
            let (mut log, stream) = current_log(&folder, partition, 2);
            let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
            let Recovery::Replay(plan) = reader.recover().unwrap() else {
                panic!()
            };
            assert_eq!(plan.info().tail_lsn, shared);
            let registry = StateManagerCheckpoint::recover(&state, partition, 2, &plan).unwrap();
            let provider = registry
                .metadata()
                .iter()
                .find(|row| row.name == NAME)
                .unwrap()
                .id;
            let op = |change| {
                operation(transaction_id, change)
                    .unwrap()
                    .named(provider)
                    .unwrap()
            };
            let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
            writer
                .append(RecordData::Begin {
                    transaction_id,
                    single: false,
                    operation: op(Change::Update(3, vec![93])),
                })
                .unwrap();
            for change in [Change::Remove(4), Change::Add(99, vec![99])] {
                writer
                    .append(RecordData::Operation {
                        transaction_id,
                        operation: op(change),
                    })
                    .unwrap();
            }
            let end = writer
                .append(RecordData::End {
                    transaction_id,
                    committed: true,
                })
                .unwrap();
            writer.flush().unwrap();
            (stream, end.lsn)
        };
        let (epoch, membership_epoch, live) = if replace {
            drop(primary);
            // Membership-only changes did not write an UpdateEpoch to V2.
            primary = persisted_primary(partition, &folder, Some(INITIAL), SWAP).await;
            write_batch(&primary, &mut receipts, 9..=10).await;
            (SWAP, SWAP, 11)
        } else {
            (INITIAL, reduced, 9)
        };
        let changes = Arc::new(Recorder::default());
        let standby = Fixture::start_with_settings(
            partition,
            2,
            ReplicaRole::ActiveSecondary,
            membership_epoch,
            Some(changes.clone()),
            ReplicaStart::Reopen,
            Some(folder.clone()),
        )
        .await;
        assert_eq!(
            standby.owner.get_last_committed_sequence_number().unwrap(),
            discarded
        );
        assert_eq!(
            changes
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|event| event.0 == transaction_id)
                .count(),
            3
        );
        let rebuilds = changes.rebuilds.lock().unwrap().len();
        changes.events.lock().unwrap().clear();
        standby.host.open_idle().await.unwrap();
        assert!(!standby.owner.get_is_readable());
        tokio::time::timeout(Duration::from_secs(15), primary.build(&standby))
            .await
            .expect("false-progress Build stalled");
        let joined = primary
            .change_membership(membership_epoch, &[], &[&standby])
            .await;
        verify_replicas([&primary, &standby], epoch, &receipts).await;
        assert_eq!(changes.rebuilds.lock().unwrap().len(), rebuilds);
        {
            let events = changes.events.lock().unwrap();
            assert_eq!(events.len(), if replace { 5 } else { 3 });
            assert!(events[..3]
                .iter()
                .all(|(id, lsn, primary, _)| (*id, *lsn, *primary)
                    == (transaction_id, discarded, false)));
            assert_eq!(events[0].3, Change::Remove(99));
            assert_eq!(events[1].3, Change::Add(4, vec![4; PAYLOAD]));
            assert_eq!(events[2].3, Change::Update(3, vec![3; PAYLOAD]));
            for (event, marker) in events[3..].iter().zip(9..=10) {
                assert_eq!(event.1, receipts.commits[&marker]);
            }
        }
        write_batch(&primary, &mut receipts, live..=live).await;
        verify_replicas([&primary, &standby], epoch, &receipts).await;
        drop(standby);
        drop(primary);
        {
            let (log, retained) = current_log(&folder, partition, 2);
            assert_eq!(retained, stream);
            let reader = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
            let Recovery::Replay(plan) = reader.recover().unwrap() else {
                panic!()
            };
            let mut cut = None;
            let mut copied = None;
            for record in reader.records().map(Result::unwrap) {
                match record.data {
                    RecordData::TruncateTail => assert_eq!(cut.replace(record.lsn), None),
                    RecordData::Information(InformationEvent::CopyFinished) if cut.is_some() => {
                        copied = Some(record.lsn)
                    }
                    _ => {}
                }
            }
            assert_eq!(cut, Some(shared));
            assert!((shared..receipts.commits[&live]).contains(&copied.unwrap()));
            plan.replay(|op| {
                assert_ne!(op.transaction_id, transaction_id);
                Ok(())
            })
            .unwrap();
        }
        let next = Epoch {
            configuration_number: 3 << 32,
            ..epoch
        };
        let recovered = promote_standby(partition, &folder, joined, next).await;
        verify_replicas([&recovered], next, &receipts).await;
        drop(recovered);
        fs::remove_dir_all(folder).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_cold_removal_after_process_exit() {
    use fube_txn::storage::{InformationEvent, PhysicalLogWriter, RecordData};

    const CHILD: &str = "FUBE_STORE_REMOVE_CHILD";
    if let Ok(window) = std::env::var(CHILD) {
        let partition = Uuid::parse_str(&std::env::var("FUBE_STORE_PARTITION").unwrap()).unwrap();
        let folder = PathBuf::from(std::env::var_os("FUBE_STORE_KTL_WORK").unwrap());
        let (primary, _) = checkpointed_primary(partition, &folder).await;
        if window == "live" {
            std::process::exit(73);
        }
        drop(primary);
        let (mut log, stream) = current_log(&folder, partition, 1);
        let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
        writer
            .append(RecordData::Information(InformationEvent::RemovingState))
            .unwrap();
        writer.flush().unwrap();
        let state = folder.join(format!("{}_1", partition.simple()));
        let provider = fs::read_dir(state)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.is_dir())
            .unwrap();
        let metadata = provider.join("current_metadata.sfm");
        let pair = fs::read_dir(&provider)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|ext| ext == "sfk"))
            .unwrap();
        if matches!(window.as_str(), "metadata" | "pair") {
            fs::remove_file(metadata).unwrap();
        }
        if matches!(window.as_str(), "legacy" | "pair") {
            fs::remove_file(pair).unwrap();
        }
        fs::File::open(provider).unwrap().sync_all().unwrap();
        std::process::exit(73);
    }

    for (window, start) in [
        ("live", ReplicaStart::ColdDrop),
        ("marker", ReplicaStart::ColdAbort),
        ("metadata", ReplicaStart::ColdDrop),
        ("pair", ReplicaStart::ColdAbort),
        ("legacy", ReplicaStart::ColdDrop),
    ] {
        let partition = Uuid::new_v4();
        let folder = std::env::temp_dir().join(format!("store-remove-{partition}"));
        let deployment = folder.join("child");
        fs::create_dir_all(&deployment).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "persistence::public_ktl_cold_removal_after_process_exit",
            ])
            .env(CHILD, window)
            .env("FUBE_STORE_PARTITION", partition.to_string())
            .env("FUBE_STORE_KTL_WORK", &folder)
            .env("TMPDIR", &deployment)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(73), "{window}: {output:?}");
        fs::remove_dir_all(deployment).unwrap();
        let state = folder.join(format!("{}_1", partition.simple()));
        let stream = current_log(&folder, partition, 1).1;
        let log = folder.join(format!("{stream}.SFLog"));
        assert!(state.is_dir() && log.is_file());
        if !matches!(window, "live" | "marker") {
            let provider = fs::read_dir(&state)
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| p.is_dir())
                .unwrap();
            let mut ordinary = MetadataManager::open(&provider, Arc::new(Int32Serializer)).unwrap();
            assert!(ordinary.recover_checkpoint().is_err());
        }
        let sibling = folder.join(format!("Log_{partition}_2.SFLog"));
        fs::write(&sibling, b"sibling").unwrap();
        let changes = Arc::new(Recorder::default());
        let removed = Fixture::start_with_settings(
            partition,
            1,
            ReplicaRole::None,
            INITIAL,
            Some(changes.clone()),
            start,
            Some(folder.clone()),
        )
        .await;
        assert!(removed.native.validate().is_err());
        assert!(removed.owner.create_transaction().is_err());
        assert!(!state.exists() && !log.exists(), "{window}");
        if window != "live" {
            let rebuilds = changes.rebuilds.lock().unwrap();
            assert_eq!(rebuilds.len(), 1);
            assert_eq!(rebuilds[0].is_empty(), window != "marker");
            assert!(changes.events.lock().unwrap().is_empty());
        }
        removed.host.drop_replica().await.unwrap();
        drop(removed);
        assert_eq!(fs::read(&sibling).unwrap(), b"sibling");
        fs::remove_file(sibling).unwrap();
        fs::remove_dir(folder).unwrap();
    }
}

// Only the provider under test has a persistent work folder.
struct Owner {
    inner: Arc<dyn ITransactionalReplicator>,
    partition: Arc<dyn IStatefulPartition>,
    provider: Mutex<Option<Weak<dyn IStateProvider2>>>,
    directory: PathBuf,
    fold_gate: Mutex<Option<(oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

type Data = Option<OperationData>;
type Context = Option<Arc<dyn OperationContext>>;
type Tx = Arc<Transaction>;
type Time = Option<Duration>;

macro_rules! forward {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $result:ty;)*) => {
        $(fn $name(&self, $($arg: $ty),*) -> $result {
            self.inner.$name($($arg),*)
        })*
    };
}

impl ITransactionVersionManager for Owner {
    forward! {
        register() -> ApiFuture<'_, i64>;
        unregister(version: i64) -> Result<()>;
    }
}
impl IVersionManager for Owner {
    forward! {
        try_remove_checkpoint(old: i64, next: i64) -> ApiFuture<'_, ()>;
    }
    fn try_remove_version(&self, id: i64, old: i64, next: i64) -> Result<TryRemoveVersionResult> {
        let gate = self.fold_gate.lock().unwrap().take();
        if let Some((started, release)) = gate {
            started.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        self.inner.try_remove_version(id, old, next)
    }
}
impl ITransactionManager for Owner {
    fn error_if_state_provider_is_not_registered(&self, id: i64, _: i64) -> Result<()> {
        if id == 42
            && self
                .provider
                .lock()
                .unwrap()
                .as_ref()
                .and_then(Weak::upgrade)
                .is_some()
        {
            return Ok(());
        }
        Err(Error::Closed)
    }
    forward! {
        get_role() -> ReplicaRole;
        create_transaction() -> Result<Tx>;
        create_atomic_operation() -> Result<Arc<AtomicOperation>>;
        create_atomic_redo_operation() -> Result<Arc<AtomicRedoOperation>>;
        single_operation_transaction_abort_unlock(id: i64, context: &dyn OperationContext) -> Result<()>;
        begin_transaction(tx: &Transaction, m: Data, u: Data, r: Data, id: i64, c: Context) -> Result<()>;
        begin_transaction_async(tx: Tx, m: Data, u: Data, r: Data, id: i64, c: Context) -> ApiFuture<'_, i64>;
        add_operation(tx: &Transaction, m: Data, u: Data, r: Data, id: i64, c: Context) -> Result<()>;
        add_atomic_operation(tx: Arc<AtomicOperation>, m: Data, u: Data, r: Data, id: i64, c: Context) -> ApiFuture<'_, i64>;
        add_atomic_redo_operation(tx: Arc<AtomicRedoOperation>, m: Data, r: Data, id: i64, c: Context) -> ApiFuture<'_, i64>;
        commit_transaction(tx: Tx) -> ApiFuture<'_, i64>;
        abort_transaction(tx: Tx) -> ApiFuture<'_, i64>;
    }
}
impl IStateProviderMap for Owner {
    fn get(&self, name: &str) -> Result<Arc<dyn IStateProvider2>> {
        if self.partition.get_read_status()? != ServicePartitionAccessStatus::Granted {
            return Err(Error::Closed);
        }
        let store = self
            .provider
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or(Error::Closed)?;
        assert_eq!(name, store.get_name());
        Ok(store)
    }
    forward! {
        add(tx: Tx, name: String, ty: String, init: Data, time: Time, cancel: Cancellation) -> ApiFuture<'_, ()>;
        remove(tx: Tx, name: String, time: Time, cancel: Cancellation) -> ApiFuture<'_, ()>;
        create_enumerator(parents: bool) -> Result<Arc<dyn IStateProviderEnumerator>>;
        get_or_add(tx: Tx, name: String, ty: String, init: Data, time: Time, cancel: Cancellation) -> ApiFuture<'_, GetOrAddResult>;
    }
}
impl ITransactionalReplicator for Owner {
    fn get_stateful_partition(&self) -> Arc<dyn IStatefulPartition> {
        self.partition.clone()
    }
    fn get_has_persisted_state(&self) -> bool {
        true
    }
    forward! {
        get_is_readable() -> bool;
        get_last_stable_sequence_number() -> Result<i64>;
        get_last_committed_sequence_number() -> Result<i64>;
        get_current_epoch() -> Result<Epoch>;
        register_transaction_change_handler(handler: Arc<dyn ITransactionChangeHandler>) -> Result<()>;
        unregister_transaction_change_handler() -> Result<()>;
        register_state_manager_change_handler(handler: Arc<dyn IStateManagerChangeHandler>) -> Result<()>;
        unregister_state_manager_change_handler() -> Result<()>;
        backup(handler: Arc<dyn IBackupCallbackHandler>) -> ApiFuture<'_, BackupInfo>;
        backup_with_options(handler: Arc<dyn IBackupCallbackHandler>, option: BackupOption, time: Time, cancel: Cancellation) -> ApiFuture<'_, BackupInfo>;
        restore(path: PathBuf) -> ApiFuture<'_, ()>;
        restore_with_options(path: PathBuf, policy: RestorePolicy, time: Time, cancel: Cancellation) -> ApiFuture<'_, ()>;
    }
}

impl Owner {
    fn new(f: &Fixture) -> Arc<Self> {
        let directory = std::env::temp_dir().join(format!("store-provider-{}", Uuid::new_v4()));
        Self::new_in(f, directory)
    }

    fn new_in(f: &Fixture, directory: PathBuf) -> Arc<Self> {
        fs::create_dir(&directory).unwrap();
        Arc::new(Self {
            inner: f.root(),
            partition: f.owner.get_stateful_partition(),
            provider: Mutex::default(),
            directory,
            fold_gate: Mutex::default(),
        })
    }

    fn factory(f: &Fixture) -> StoreFactory<i32, Vec<u8>> {
        StoreFactory::new(TYPE.into(), Arc::new(Int32Serializer), f.buffers.clone())
    }

    async fn open(self: &Arc<Self>, f: &Fixture) -> Arc<Map> {
        let store = Self::factory(f)
            .create_store(&FactoryArguments {
                name: NAME.into(),
                type_name: TYPE.into(),
                partition_id: f.native.identity().partition_id,
                replica_id: 1,
                state_provider_id: 42,
                initialization_parameters: None,
                worker: Default::default(),
            })
            .unwrap();
        let owner: Arc<dyn ITransactionalReplicator> = self.clone();
        store
            .initialize(Arc::downgrade(&owner), &self.directory, None)
            .unwrap();
        store.open(Cancellation::default()).await.unwrap();
        self.bind(store.clone());
        store
    }

    fn bind(&self, provider: Arc<dyn IStateProvider2>) {
        *self.provider.lock().unwrap() = Some(Arc::downgrade(&provider));
    }

    async fn replay(&self, store: &Map, commit: i64, key: i32, value: Option<u8>) -> Result<()> {
        let tx = self.create_transaction()?;
        let change = match value {
            Some(byte) => Change::Add(key, vec![byte]),
            None => Change::Remove(key),
        };
        let op = operation(tx.get_transaction_id(), change)?;
        Self::apply(store, tx, commit, op).await
    }

    async fn apply(store: &Map, tx: Tx, commit: i64, op: Operation) -> Result<()> {
        tx.set_commit_sequence_number(commit)?;
        let result = store
            .apply(
                commit,
                tx.clone(),
                ApplyContext::RecoveryRedo,
                op.metadata,
                op.redo,
            )
            .await;
        tx.dispose()?;
        if let Some(context) = result? {
            store.unlock(context.as_ref())?;
        }
        Ok(())
    }
}

pub(super) fn operation(id: i64, change: Change) -> Result<Operation> {
    let (key, kind, value) = match change {
        Change::Add(key, value) => (key, 0, Some(value)),
        Change::Remove(key) => (key, 1, None),
        Change::Update(key, value) => (key, 2, Some(value)),
    };
    let mut header = 1_u32.to_le_bytes().to_vec();
    header.extend(id.to_le_bytes());
    header.extend([kind, 1]);
    let mut redo = vec![u64::from(value.is_some()).to_le_bytes().to_vec()];
    if let Some(value) = value {
        redo.push(BufferSerializer.write(&value)?);
    }
    Ok(Operation {
        metadata: Some(OperationData::new(vec![
            header,
            key.to_le_bytes().to_vec(),
        ])?),
        redo: Some(OperationData::new(redo)?),
        undo: None,
    })
}

impl Drop for Owner {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.directory).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binding_and_conditional_write_do_not_require_read_access() {
    struct ReadRevoked(Arc<dyn IStatefulPartition>);
    impl IStatefulPartition for ReadRevoked {
        fn get_partition_info(&self) -> Result<ServicePartitionInformation> {
            self.0.get_partition_info()
        }
        fn get_write_status(&self) -> Result<ServicePartitionAccessStatus> {
            self.0.get_write_status()
        }
        fn get_read_status(&self) -> Result<ServicePartitionAccessStatus> {
            Ok(ServicePartitionAccessStatus::ReconfigurationPending)
        }
        fn report_fault(&self, fault: FaultType) -> Result<()> {
            self.0.report_fault(fault)
        }
    }
    let f = Fixture::primary(Uuid::new_v4()).await;
    let mut owner = Owner::new(&f);
    Arc::get_mut(&mut owner).unwrap().partition =
        Arc::new(ReadRevoked(f.owner.get_stateful_partition()));
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert!(owner.get(NAME).is_err());
    let tx = owner.create_transaction().unwrap();
    let view = store.create_or_find_transaction(tx.clone()).unwrap();
    let denied = view
        .contains_key(&7, None, Cancellation::default())
        .await
        .unwrap_err();
    assert_eq!(denied.native_result_code() as u32, 0x80071c7c);
    assert!(!view
        .conditional_update(7, vec![1], None, None, Cancellation::default())
        .await
        .unwrap());
    tx.dispose().unwrap();
    store.close(Cancellation::default()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lazy_restart_reads_only_requested_values() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 1, 7, Some(70)).await.unwrap();
    owner.replay(&store, 2, 8, Some(80)).await.unwrap();
    store.prepare_checkpoint(3).unwrap();
    owner.replay(&store, 4, 7, None).await.unwrap();
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert_eq!(store.count(), 1);
    store.close(Cancellation::default()).await.unwrap();

    let store = owner.open(&f).await;
    let reads = || f.buffers.0.load(Ordering::Relaxed);
    let before = reads();
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert_eq!(store.count(), 2);
    owner.replay(&store, 2, 7, Some(99)).await.unwrap();
    assert!(owner.replay(&store, 3, 7, Some(99)).await.is_err());
    store
        .change_role(ReplicaRole::Primary, Cancellation::default())
        .await
        .unwrap();
    assert!(store.begin_setting_current_state().await.is_err());
    let tx = owner.create_transaction().unwrap();
    let view = store.create_or_find_transaction(tx.clone()).unwrap();
    assert!(view
        .contains_key(&7, None, Cancellation::default())
        .await
        .unwrap());
    view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
    let mut keys = view.create_key_enumerator(None, None).await.unwrap();
    assert!(keys.move_next().unwrap());
    assert_eq!(*keys.current().unwrap(), 7);
    let mut cursor = view.create_enumerator(None, None).await.unwrap();
    assert_eq!(reads(), before);
    assert!(cursor.move_next(Cancellation::default()).await.unwrap());
    assert_eq!(cursor.current().unwrap(), (&7, (1, &vec![70])));
    assert_eq!(reads(), before + 1);
    assert_eq!(
        view.conditional_get(&8, None, Cancellation::default())
            .await
            .unwrap(),
        Some((2, vec![80]))
    );
    let path = fs::read_dir(&owner.directory)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().unwrap() == "sfv")
        .unwrap();
    let mut bytes = fs::read(&path).unwrap();
    bytes[4] ^= 1;
    bytes[9] ^= 1;
    fs::write(&path, bytes).unwrap();
    // Point reads cache verified bytes. Cursor reads don't retain them.
    assert_eq!(
        view.conditional_get(&8, None, Cancellation::default())
            .await
            .unwrap(),
        Some((2, vec![80]))
    );
    assert!(view
        .conditional_get(&7, None, Cancellation::default())
        .await
        .is_err());
    // A conditional write must verify the old value before applying a
    // predicate, invoking an update factory or returning a removed row.
    for error in [
        view.try_update(7, vec![71], &vec![70], None, Cancellation::default())
            .await
            .unwrap_err(),
        view.add_or_update(
            7,
            |_, _| panic!("unverified value"),
            None,
            Cancellation::default(),
        )
        .await
        .unwrap_err(),
        view.try_remove(7, None, Cancellation::default())
            .await
            .unwrap_err(),
    ] {
        assert!(matches!(
            error,
            Error::InvalidInput("TStore value checksum mismatch")
        ));
    }
    tx.dispose().unwrap();
    store.abort();
}

async fn checkpoint(store: &Map, lsn: i64) {
    store.prepare_checkpoint(lsn).unwrap();
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_ktl_backup_before_first_checkpoint_excludes_committed_log_tail() -> Result<()> {
    let partition = Uuid::new_v4();
    let work = std::env::temp_dir().join(format!("store-backup-{partition}"));
    fs::create_dir(&work)?;
    let primary = persisted_primary(partition, &work, None, INITIAL).await;
    primary.add_store().await;
    let source = primary.store();
    let backup = work.join("backup");
    fs::create_dir(&backup)?;
    let (tx, writes) = primary.begin();
    writes
        .add(7, vec![70], None, Cancellation::default())
        .await?;
    commit(&tx).await;
    assert_eq!(source.count(), 1);
    source
        .backup_checkpoint(backup.clone(), Cancellation::default())
        .await?;
    assert_eq!(fs::read_dir(&backup)?.count(), 1);
    assert!(backup.join("current_metadata.sfm").is_file());

    let owner = Owner::new(&primary);
    let target = owner.open(&primary).await;
    target
        .restore_checkpoint(backup.clone(), Cancellation::default())
        .await?;
    target.recover_checkpoint(Cancellation::default()).await?;
    assert_eq!(target.count(), 0);
    target.close(Cancellation::default()).await?;
    primary.host.drop_replica().await?;
    fs::remove_file(backup.join("current_metadata.sfm"))?;
    fs::remove_dir(backup)?;
    fs::remove_dir(work)?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backup_copies_only_the_published_pairs_and_restore_defers_rebuild() -> Result<()> {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let source = owner.open(&f).await;
    source.recover_checkpoint(Cancellation::default()).await?;
    owner.replay(&source, 1, 1, Some(10)).await?;
    owner.replay(&source, 2, 2, Some(20)).await?;
    checkpoint(&source, 3).await;
    owner.replay(&source, 4, 1, None).await?;
    owner.replay(&source, 5, 3, Some(30)).await?;
    checkpoint(&source, 6).await;

    let files = |path: &std::path::Path| -> Result<BTreeMap<_, _>> {
        fs::read_dir(path)?
            .map(|entry| {
                let entry = entry?;
                Ok((entry.file_name(), fs::read(entry.path())?))
            })
            .collect()
    };
    let published = files(&owner.directory)?;
    assert_eq!(published.len(), 5);
    owner.replay(&source, 7, 4, Some(40)).await?;
    source.prepare_checkpoint(8)?;
    source.perform_checkpoint(Cancellation::default()).await?;
    let backup = owner.directory.join("backup");
    fs::create_dir(&backup)?;
    let reads = || f.buffers.0.load(Ordering::Relaxed);
    let before = reads();
    source
        .backup_checkpoint(backup.clone(), Cancellation::default())
        .await?;
    assert_eq!(files(&backup)?, published);
    assert!(source
        .backup_checkpoint(backup.clone(), Cancellation::default())
        .await
        .is_err());
    source.complete_checkpoint(Cancellation::default()).await?;
    source.close(Cancellation::default()).await?;

    let target_owner = Owner::new(&f);
    let target = target_owner.open(&f).await;
    let changes = Arc::new(Recorder::default());
    target.set_dictionary_change_handler(Some(changes.clone()));
    target
        .restore_checkpoint(backup.clone(), Cancellation::default())
        .await?;
    assert_eq!(files(&target_owner.directory)?, published);
    assert_eq!(files(&backup)?, published);
    assert_eq!(reads(), before);
    assert!(changes.rebuilds.lock().unwrap().is_empty());
    assert!(target.get_current_state().is_err());
    target.recover_checkpoint(Cancellation::default()).await?;
    assert_eq!(
        *changes.rebuilds.lock().unwrap(),
        [vec![(2, (2, vec![20])), (3, (5, vec![30]))]]
    );
    assert!(target
        .restore_checkpoint(backup.clone(), Cancellation::default())
        .await
        .is_err());
    target_owner.replay(&target, 7, 4, Some(40)).await?;
    checkpoint(&target, 8).await;
    assert_eq!(target.count(), 3);
    assert_eq!(files(&backup)?, published);
    target.close(Cancellation::default()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_rejects_incomplete_or_linked_backups_without_publishing_partial_state(
) -> Result<()> {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let source = owner.open(&f).await;
    source.recover_checkpoint(Cancellation::default()).await?;
    owner.replay(&source, 1, 1, Some(10)).await?;
    checkpoint(&source, 2).await;
    let backup = owner.directory.join("backup");
    fs::create_dir(&backup)?;
    let canceled = Cancellation::default();
    canceled.cancel();
    assert_eq!(
        source
            .backup_checkpoint(backup.clone(), canceled.clone())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Canceled
    );
    source
        .backup_checkpoint(backup.clone(), Cancellation::default())
        .await?;
    let target_owner = Owner::new(&f);
    let target = target_owner.open(&f).await;
    let restore = || target.restore_checkpoint(backup.clone(), Cancellation::default());
    let empty = || {
        fs::read_dir(&target_owner.directory)
            .unwrap()
            .next()
            .is_none()
    };
    assert_eq!(
        target
            .restore_checkpoint(backup.clone(), canceled)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Canceled
    );
    let manifest = backup.join("current_metadata.sfm");
    let original = fs::read(&manifest)?;
    fs::write(&manifest, b"bad metadata")?;
    assert!(restore().await.is_err() && empty());
    fs::write(&manifest, original)?;
    let value = fs::read_dir(&backup)?
        .map(|entry| entry.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "sfv"))
        .unwrap();
    let saved = backup.join("unreferenced");
    fs::rename(&value, &saved)?;
    assert!(restore().await.is_err() && empty());
    std::os::unix::fs::symlink(&saved, &value)?;
    assert!(restore().await.is_err() && empty());
    fs::remove_file(&value)?;
    fs::rename(saved, value)?;
    let marker = target_owner.directory.join("unrelated");
    fs::write(&marker, b"keep")?;
    assert!(restore().await.is_err());
    assert_eq!(fs::read(&marker)?, b"keep");
    fs::remove_file(marker)?;
    restore().await?;
    target.recover_checkpoint(Cancellation::default()).await?;
    assert_eq!(target.count(), 1);
    target.close(Cancellation::default()).await?;
    source.close(Cancellation::default()).await
}

#[tokio::test]
async fn sweep_reloads_live_checkpoint_values_only_after_their_second_chance() {
    async fn tick() {
        tokio::time::advance(Duration::from_secs(301)).await;
        tokio::task::yield_now().await;
    }

    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    for key in [7, 8] {
        owner.replay(&store, 1, key, Some(key as u8)).await.unwrap();
    }
    checkpoint(&store, 2).await;
    let path = fs::read_dir(&owner.directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|p| p.extension().unwrap() == "sfv")
        .unwrap();
    let original = fs::read(&path).unwrap();
    let mut damaged = original.clone();
    damaged[4] ^= 1;
    damaged[9] ^= 1;
    fs::write(&path, &damaged).unwrap();

    tokio::time::pause();
    tick().await; // The newest delta is not eligible.
    owner.replay(&store, 3, 9, Some(9)).await.unwrap();
    checkpoint(&store, 4).await;
    tick().await; // Both values in the older delta get a second chance.
    let tx = owner.create_transaction().unwrap();
    let view = store.create_or_find_transaction(tx.clone()).unwrap();
    let get = |key| view.conditional_get(key, None, Cancellation::default());
    assert_eq!(get(&7).await.unwrap(), Some((1, vec![7])));
    tick().await; // Below half the budget, no growth means no sweep.
    owner.replay(&store, 5, 10, Some(10)).await.unwrap();
    checkpoint(&store, 6).await;
    tick().await;
    assert_eq!(get(&7).await.unwrap(), Some((1, vec![7])));
    assert!(get(&8).await.is_err());
    fs::write(&path, original).unwrap();
    assert_eq!(get(&8).await.unwrap(), Some((1, vec![8])));
    fs::write(&path, damaged).unwrap();
    assert_eq!(get(&8).await.unwrap(), Some((1, vec![8])));
    tx.dispose().unwrap();
    store.close(Cancellation::default()).await.unwrap();
    tokio::time::resume();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_redo_skips_checkpointed_keys_but_not_same_commit_operations() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 4, 7, Some(70)).await.unwrap();
    store.prepare_checkpoint(5).unwrap();
    let changes = Arc::new(Recorder::default());
    store.set_dictionary_change_handler(Some(changes.clone()));

    // Prepare has rotated key 7, but the published table still has LSN 0.
    let tx = owner.create_transaction().unwrap();
    tx.set_commit_sequence_number(4).unwrap();
    let duplicate = operation(tx.get_transaction_id(), Change::Add(7, vec![99])).unwrap();
    let context = store
        .apply(
            4,
            tx.clone(),
            ApplyContext::RecoveryRedo,
            duplicate.metadata,
            duplicate.redo,
        )
        .await
        .unwrap()
        .expect("per-key skip still owns Unlock");
    store.unlock(context.as_ref()).unwrap();
    tx.dispose().unwrap();
    assert!(changes.events.lock().unwrap().is_empty());
    assert_eq!(store.count(), 1);

    let tx = owner.create_transaction().unwrap();
    let id = tx.get_transaction_id();
    tx.set_commit_sequence_number(8).unwrap();
    let mut context = None;
    for (lsn, change) in [
        (6, Change::Add(8, vec![80])),
        (7, Change::Update(8, vec![81])),
    ] {
        let op = operation(id, change).unwrap();
        let returned = store
            .apply(
                lsn,
                tx.clone(),
                ApplyContext::RecoveryRedo,
                op.metadata,
                op.redo,
            )
            .await
            .unwrap();
        assert_eq!(returned.is_some(), lsn == 6);
        context = context.or(returned);
    }
    let context = context.unwrap();
    store.unlock(context.as_ref()).unwrap();
    store.unlock(context.as_ref()).unwrap();
    tx.dispose().unwrap();
    assert_eq!(store.count(), 2);
    assert_eq!(
        *changes.events.lock().unwrap(),
        [
            (id, 8, false, Change::Add(8, vec![80])),
            (id, 8, false, Change::Update(8, vec![81])),
        ]
    );
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 3, 7, Some(77)).await.unwrap();
    assert_eq!(changes.events.lock().unwrap().len(), 2);
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    let tx = owner.create_transaction().unwrap();
    let view = store.create_or_find_transaction(tx.clone()).unwrap();
    for (key, version, value) in [(7, 4, 70), (8, 8, 81)] {
        assert_eq!(
            view.conditional_get(&key, None, Cancellation::default())
                .await
                .unwrap(),
            Some((version, vec![value]))
        );
    }
    tx.dispose().unwrap();
    store.close(Cancellation::default()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readable_secondary_rejects_inconsistent_redo_and_skips_published_commits() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 2, 7, Some(70)).await.unwrap();
    store.prepare_checkpoint(3).unwrap();
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    let changes = Arc::new(Recorder::default());
    store.set_dictionary_change_handler(Some(changes.clone()));
    assert!(owner.get_is_readable());
    let redo = async |commit, change| {
        let tx = owner.create_transaction().unwrap();
        tx.set_commit_sequence_number(commit).unwrap();
        let op = operation(tx.get_transaction_id(), change).unwrap();
        let result = store
            .apply(
                commit,
                tx.clone(),
                ApplyContext::SecondaryRedo,
                op.metadata,
                op.redo,
            )
            .await;
        if let Ok(Some(context)) = &result {
            store.unlock(context.as_ref()).unwrap();
        }
        tx.dispose().unwrap();
        result
    };
    assert!(redo(3, Change::Add(8, vec![80])).await.is_err());
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert!(redo(2, Change::Remove(7)).await.unwrap().is_none());
    for change in [
        Change::Add(7, vec![71]),
        Change::Update(8, vec![80]),
        Change::Remove(8),
    ] {
        assert!(redo(4, change).await.is_err());
    }
    assert!(changes.events.lock().unwrap().is_empty());
    assert_eq!(store.count(), 1);
    assert!(redo(4, Change::Remove(7)).await.unwrap().is_some());
    assert_eq!(store.count(), 0);
    store.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn false_progress_undo_restores_checkpoint_and_differential_once_per_key() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    for (lsn, key) in [(1, 7), (2, 8), (3, 9)] {
        owner
            .replay(&store, lsn, key, Some((key * 10) as u8))
            .await
            .unwrap();
    }
    checkpoint(&store, 4).await;
    store.close(Cancellation::default()).await.unwrap();

    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store
        .change_role(ReplicaRole::IdleSecondary, Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 5, 9, None).await.unwrap();
    owner.replay(&store, 6, 10, Some(100)).await.unwrap();
    let tx = owner.create_transaction().unwrap();
    let id = tx.get_transaction_id();
    tx.set_commit_sequence_number(20).unwrap();
    let mut undo = Vec::new();
    let mut redo_context = None;
    for change in [
        Change::Update(7, vec![71]),
        Change::Update(7, vec![72]),
        Change::Remove(8),
        Change::Add(9, vec![91]),
        Change::Add(11, vec![110]),
        Change::Remove(11),
        Change::Add(12, vec![120]),
        Change::Update(12, vec![121]),
        Change::Remove(10),
        Change::Add(10, vec![101]),
    ] {
        let op = operation(id, change).unwrap();
        let lsn = undo.len() as i64 + 1;
        let returned = store
            .apply(
                lsn,
                tx.clone(),
                ApplyContext::SecondaryRedo,
                op.metadata.clone(),
                op.redo,
            )
            .await
            .unwrap();
        assert_eq!(returned.is_some(), undo.is_empty());
        redo_context = redo_context.or(returned);
        undo.push((lsn, op.metadata));
    }
    store.unlock(redo_context.unwrap().as_ref()).unwrap();
    assert_eq!(store.count(), 4);
    let changes = Arc::new(Recorder::default());
    store.set_dictionary_change_handler(Some(changes.clone()));
    let mut lease = None;
    for (lsn, metadata) in undo.into_iter().rev() {
        let returned = store
            .apply(
                lsn,
                tx.clone(),
                ApplyContext::SecondaryFalseProgress,
                metadata,
                None,
            )
            .await
            .unwrap();
        assert_eq!(returned.is_some(), lease.is_none());
        lease = lease.or(returned);
    }
    store.unlock(lease.unwrap().as_ref()).unwrap();
    tx.dispose().unwrap();
    assert_eq!(
        *changes.events.lock().unwrap(),
        [
            (id, 20, false, Change::Update(10, vec![100])),
            (id, 20, false, Change::Remove(12)),
            (id, 20, false, Change::Remove(9)),
            (id, 20, false, Change::Add(8, vec![80])),
            (id, 20, false, Change::Update(7, vec![70])),
        ]
    );
    assert_eq!(store.count(), 3);
    checkpoint(&store, 7).await;
    store.close(Cancellation::default()).await.unwrap();
    let store = owner.open(&f).await;
    store.set_dictionary_change_handler(Some(changes.clone()));
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert_eq!(
        *changes.rebuilds.lock().unwrap(),
        [vec![
            (7, (1, vec![70])),
            (8, (2, vec![80])),
            (10, (6, vec![100])),
        ]]
    );
    assert_eq!(store.count(), 3);
    store.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn false_progress_undo_validates_metadata_and_honors_inverse_masks() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 1, 7, Some(70)).await.unwrap();
    checkpoint(&store, 2).await;
    let changes = Arc::new(Recorder::default());
    store.set_dictionary_change_handler(Some(changes.clone()));
    store.set_dictionary_change_handler_mask(Mask::ADD);
    for commit in [1, 2] {
        let tx = owner.create_transaction().unwrap();
        tx.set_commit_sequence_number(commit).unwrap();
        let op = operation(tx.get_transaction_id(), Change::Add(7, vec![70])).unwrap();
        assert!(store
            .apply(
                1,
                tx.clone(),
                ApplyContext::SecondaryFalseProgress,
                op.metadata,
                None
            )
            .await
            .is_err());
        tx.dispose().unwrap();
    }
    let tx = owner.create_transaction().unwrap();
    tx.set_commit_sequence_number(5).unwrap();
    let id = tx.get_transaction_id();
    let delete = operation(id, Change::Remove(7)).unwrap();
    let add = operation(id, Change::Add(8, vec![80])).unwrap();
    let mut redo_context = None;
    for (lsn, op) in [(3, &delete), (4, &add)] {
        let returned = store
            .apply(
                lsn,
                tx.clone(),
                ApplyContext::SecondaryRedo,
                op.metadata.clone(),
                op.redo.clone(),
            )
            .await
            .unwrap();
        redo_context = redo_context.or(returned);
    }
    store.unlock(redo_context.unwrap().as_ref()).unwrap();
    changes.events.lock().unwrap().clear();
    for (metadata, data) in [
        (add.metadata.clone(), add.redo),
        (
            operation(id + 1, Change::Add(8, vec![80]))
                .unwrap()
                .metadata,
            None,
        ),
        (None, None),
    ] {
        assert!(store
            .apply(
                3,
                tx.clone(),
                ApplyContext::SecondaryFalseProgress,
                metadata,
                data
            )
            .await
            .is_err());
    }
    let context = store
        .apply(
            4,
            tx.clone(),
            ApplyContext::SecondaryFalseProgress,
            add.metadata,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(store.count(), 0);
    assert!(store
        .apply(
            3,
            tx.clone(),
            ApplyContext::SecondaryFalseProgress,
            delete.metadata,
            None
        )
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        *changes.events.lock().unwrap(),
        [(id, 5, false, Change::Add(7, vec![70]))]
    );
    assert_eq!(store.count(), 1);
    store.unlock(context.as_ref()).unwrap();
    tx.dispose().unwrap();
    store.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn false_progress_undo_propagates_lazy_checksum_and_callback_failures() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 1, 7, Some(70)).await.unwrap();
    checkpoint(&store, 2).await;
    store.close(Cancellation::default()).await.unwrap();
    for corrupt in [false, true] {
        let store = owner.open(&f).await;
        store
            .recover_checkpoint(Cancellation::default())
            .await
            .unwrap();
        let tx = owner.create_transaction().unwrap();
        tx.set_commit_sequence_number(3).unwrap();
        let op = operation(tx.get_transaction_id(), Change::Remove(7)).unwrap();
        let redo_context = store
            .apply(
                3,
                tx.clone(),
                ApplyContext::RecoveryRedo,
                op.metadata.clone(),
                op.redo,
            )
            .await
            .unwrap()
            .unwrap();
        store.unlock(redo_context.as_ref()).unwrap();
        let changes = Arc::new(Recorder {
            fail: true,
            ..Default::default()
        });
        store.set_dictionary_change_handler(Some(changes.clone()));
        if corrupt {
            let path = fs::read_dir(&owner.directory)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| path.extension().is_some_and(|ext| ext == "sfv"))
                .unwrap();
            let mut bytes = fs::read(&path).unwrap();
            bytes[4] ^= 1;
            fs::write(path, bytes).unwrap();
        }
        let result = store
            .apply(
                3,
                tx.clone(),
                ApplyContext::SecondaryFalseProgress,
                op.metadata,
                None,
            )
            .await;
        if corrupt {
            assert!(matches!(
                result,
                Err(Error::InvalidInput("TStore value checksum mismatch"))
            ));
            assert!(changes.events.lock().unwrap().is_empty());
        } else {
            assert!(matches!(
                result,
                Err(Error::InvalidInput("rejected notification"))
            ));
            assert_eq!(changes.events.lock().unwrap().len(), 1);
        }
        // Native Undo updates the count only after notification success.
        assert_eq!(store.count(), 0);
        tx.dispose().unwrap();
        store.abort();
    }
}

async fn copy_frames(store: &Map) -> Vec<OperationData> {
    let stream = store.get_current_state().unwrap().unwrap();
    let mut frames = Vec::new();
    while let Some(frame) = stream.get_next(Cancellation::default()).await.unwrap() {
        frames.push(frame);
    }
    stream.dispose().unwrap();
    frames
}

async fn receive(store: &Map, frames: &[OperationData]) -> Result<()> {
    store.begin_setting_current_state().await?;
    for (n, frame) in frames.iter().enumerate() {
        store
            .set_current_state(2 * n as i64 + 1, frame.clone(), Cancellation::default())
            .await?;
    }
    store
        .end_setting_current_state(Cancellation::default())
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persisted_copy_pins_first_read_across_merge_and_streams_native_file_chunks() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let source = owner.open(&f).await;
    source
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    let stream = source.get_current_state().unwrap().unwrap();
    let tx = owner.create_transaction().unwrap();
    let value = vec![42; 540 * 1024];
    let op = operation(tx.get_transaction_id(), Change::Add(7, value.clone())).unwrap();
    Owner::apply(&source, tx, 1, op).await.unwrap();
    checkpoint(&source, 2).await;
    let file = |extension: &str| {
        fs::read_dir(&owner.directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == extension))
            .unwrap()
    };
    let keys = file("sfk");
    let values = file("sfv");
    let mut metadata = fs::read(file("sfm")).unwrap();
    metadata.push(1);
    let first = stream
        .get_next(Cancellation::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.to_segments(), [vec![1, 0, 0, 0, 0]]);
    for lsn in [3, 5, 7, 9, 11] {
        owner
            .replay(&source, lsn, 7, Some(lsn as u8))
            .await
            .unwrap();
        checkpoint(&source, lsn + 1).await;
    }
    assert!(keys.is_file() && values.is_file());
    let mut frames = vec![first];
    let reads = f.buffers.0.load(Ordering::Relaxed);
    while let Some(frame) = stream.get_next(Cancellation::default()).await.unwrap() {
        frames.push(frame);
    }
    stream.dispose().unwrap();
    let mut key_start = fs::read(&keys).unwrap();
    key_start.extend([1, 0, 0, 0, 2]);
    let mut value_start = fs::read(&values).unwrap();
    let mut value_tail = value_start.split_off(500 * 1024);
    value_start.extend([1, 0, 0, 0, 5]);
    value_tail.push(6);
    assert_eq!(frames.len(), 8);
    for (frame, expected) in frames[1..].iter().zip([
        metadata,
        key_start,
        vec![4],
        value_start,
        value_tail,
        vec![7],
        vec![8],
    ]) {
        assert_eq!(frame.to_segments(), [expected]);
    }
    let mut horizon = 12;
    tokio::time::timeout(Duration::from_secs(5), async {
        while keys.exists() || values.exists() {
            horizon += 1;
            checkpoint(&source, horizon).await;
        }
    })
    .await
    .unwrap();

    let target = Owner::new(&f);
    let store = target.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store
        .change_role(ReplicaRole::IdleSecondary, Cancellation::default())
        .await
        .unwrap();
    receive(&store, &frames).await.unwrap();
    assert_eq!(store.count(), 1);
    assert_eq!(f.buffers.0.load(Ordering::Relaxed), reads);
    assert!(!target.directory.join(keys.file_name().unwrap()).exists());
    checkpoint(&store, 0).await;
    store.close(Cancellation::default()).await.unwrap();
    let mut manager = MetadataManager::open(&target.directory, Arc::new(Int32Serializer)).unwrap();
    manager.recover_checkpoint().unwrap();
    let table = manager.current().unwrap();
    assert_eq!(table.checkpoint_lsn(), 2);
    assert_eq!(
        table.read_value(&7, &BufferSerializer).unwrap(),
        Some(value)
    );
    source.close(Cancellation::default()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persisted_copy_retries_bad_frames_and_publishes_only_at_checkpoint() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let source = owner.open(&f).await;
    source
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    let empty = copy_frames(&source).await;
    owner.replay(&source, 1, 1, Some(10)).await.unwrap();
    owner.replay(&source, 2, 2, Some(20)).await.unwrap();
    checkpoint(&source, 3).await;
    owner.replay(&source, 4, 1, None).await.unwrap();
    checkpoint(&source, 5).await;
    let frames = copy_frames(&source).await;
    source.close(Cancellation::default()).await.unwrap();
    let target = Owner::new(&f);
    let store = target.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    target.replay(&store, 1, 9, Some(90)).await.unwrap();
    checkpoint(&store, 2).await;
    let path = target.directory.join("current_metadata.sfm");
    let old = fs::read(&path).unwrap();
    let changes = Arc::new(Recorder::default());
    store.set_dictionary_change_handler(Some(changes.clone()));
    store.begin_setting_current_state().await.unwrap();
    let first = OperationData::new(
        frames[..3]
            .iter()
            .flat_map(OperationData::to_segments)
            .collect(),
    )
    .unwrap();
    store
        .set_current_state(1, first, Cancellation::default())
        .await
        .unwrap();
    let cancelled = Cancellation::default();
    cancelled.cancel();
    assert!(store
        .set_current_state(3, frames[3].clone(), cancelled)
        .await
        .is_err());
    assert!(store
        .end_setting_current_state(Cancellation::default())
        .await
        .is_err());
    assert_eq!(fs::read_dir(&target.directory).unwrap().count(), 3);
    for index in [0, 1, 2, 4] {
        let mut bad = frames.clone();
        let mut segment = bad[index].to_segments().remove(0);
        let offset = if index == 4 { segment.len() - 5 } else { 0 };
        segment[offset] ^= 1;
        bad[index] = OperationData::new(vec![segment]).unwrap();
        assert!(receive(&store, &bad).await.is_err());
        assert!(store.get_current_state().is_err());
        assert!(store.prepare_checkpoint(6).is_err());
        assert_eq!(fs::read(&path).unwrap(), old);
        assert_eq!(fs::read_dir(&target.directory).unwrap().count(), 3);
    }
    assert!(receive(&store, &frames[..frames.len() - 1]).await.is_err());
    assert!(changes.rebuilds.lock().unwrap().is_empty());
    receive(&store, &frames).await.unwrap();
    assert_eq!(
        *changes.rebuilds.lock().unwrap(),
        [vec![(2, (2, vec![20]))]]
    );
    assert_eq!(fs::read(&path).unwrap(), old);
    store.abort();

    // No completed checkpoint: an ordinary restart selects the original table.
    let store = target.open(&f).await;
    let changes = Arc::new(Recorder::default());
    store.set_dictionary_change_handler(Some(changes.clone()));
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert_eq!(
        *changes.rebuilds.lock().unwrap(),
        [vec![(9, (1, vec![90]))]]
    );
    assert_eq!(fs::read_dir(&target.directory).unwrap().count(), 3);
    receive(&store, &empty).await.unwrap();
    assert_eq!(store.count(), 0);
    receive(&store, &frames).await.unwrap();
    target.replay(&store, 4, 2, Some(99)).await.unwrap();
    assert!(changes.events.lock().unwrap().is_empty());
    target.replay(&store, 6, 3, Some(30)).await.unwrap();
    checkpoint(&store, 7).await;
    store.close(Cancellation::default()).await.unwrap();

    let store = target.open(&f).await;
    let changes = Arc::new(Recorder::default());
    store.set_dictionary_change_handler(Some(changes.clone()));
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert_eq!(
        *changes.rebuilds.lock().unwrap(),
        [vec![(2, (2, vec![20])), (3, (6, vec![30]))]]
    );
    receive(&store, &[]).await.unwrap();
    assert_eq!(
        store.count(),
        0,
        "Begin/End alone resets a retained provider"
    );
    store.close(Cancellation::default()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persisted_copy_process_exit_before_and_after_first_perform() {
    const CHILD: &str = "FUBE_STORE_FILE_COPY";
    if let Ok(window) = std::env::var(CHILD) {
        let f = Fixture::primary(Uuid::new_v4()).await;
        let owner = Owner::new(&f);
        let source = owner.open(&f).await;
        source
            .recover_checkpoint(Cancellation::default())
            .await
            .unwrap();
        owner.replay(&source, 4, 7, Some(70)).await.unwrap();
        checkpoint(&source, 5).await;
        let frames = copy_frames(&source).await;
        let target = Owner::new_in(&f, std::env::temp_dir().join("target"));
        let store = target.open(&f).await;
        store
            .recover_checkpoint(Cancellation::default())
            .await
            .unwrap();
        target.replay(&store, 1, 9, Some(90)).await.unwrap();
        checkpoint(&store, 2).await;
        if window == "key" {
            store.begin_setting_current_state().await.unwrap();
            for (n, data) in frames.into_iter().take(3).enumerate() {
                store
                    .set_current_state(n as i64, data, Cancellation::default())
                    .await
                    .unwrap();
            }
            std::process::exit(73);
        }
        receive(&store, &frames).await.unwrap();
        store.prepare_checkpoint(6).unwrap();
        store
            .perform_checkpoint(Cancellation::default())
            .await
            .unwrap();
        std::process::exit(73);
    }
    for window in ["key", "discard", "complete"] {
        let root = std::env::temp_dir().join(format!("store-copy-{}", Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "persistence::persisted_copy_process_exit_before_and_after_first_perform",
            ])
            .env(CHILD, window)
            .env("TMPDIR", &root)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(73), "{window}: {output:?}");
        let target = root.join("target");
        let mut manager = MetadataManager::open(&target, Arc::new(Int32Serializer)).unwrap();
        if window == "complete" {
            manager.complete_checkpoint().unwrap();
        }
        manager.recover_checkpoint().unwrap();
        let table = manager.current().unwrap();
        let copied = window == "complete";
        assert_eq!(table.checkpoint_lsn(), if copied { 6 } else { 2 });
        assert_eq!(
            table.read_value(&7, &BufferSerializer).unwrap(),
            copied.then_some(vec![70])
        );
        assert_eq!(
            table.read_value(&9, &BufferSerializer).unwrap(),
            (!copied).then_some(vec![90])
        );
        assert_eq!(fs::read_dir(&target).unwrap().count(), 3);
        drop(manager);
        fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_prime_wait_can_cancel_or_time_out_without_consuming_prepare() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 1, 7, Some(70)).await.unwrap();
    store.prepare_checkpoint(2).unwrap();
    let tx = owner.create_transaction().unwrap();
    store
        .prepare_for_remove(tx.clone(), Cancellation::default())
        .await
        .unwrap();
    let cancel = Cancellation::default();
    let mut waiting = store.perform_checkpoint(cancel.clone());
    tokio::select! {
        biased;
        result = &mut waiting => panic!("Perform bypassed removal: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    cancel.cancel();
    assert_eq!(waiting.await.unwrap_err().kind(), ErrorKind::Canceled);
    let start = tokio::time::Instant::now();
    let failure = tokio::time::timeout(
        Duration::from_secs(3),
        store.perform_checkpoint(Cancellation::default()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(failure.kind(), ErrorKind::Timeout);
    assert!(start.elapsed() >= Duration::from_secs(1));
    assert!(!owner.directory.join("temp_metadata.sfm").exists());
    tx.dispose().unwrap();
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store.close(Cancellation::default()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_relocates_lazy_winners_but_retires_both_files_only_after_snapshot_release() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 1, 7, Some(70)).await.unwrap();
    owner.replay(&store, 1, 8, Some(80)).await.unwrap();
    owner.replay(&store, 1, 10, Some(100)).await.unwrap();
    owner.replay(&store, 1, 11, Some(110)).await.unwrap();
    checkpoint(&store, 2).await;
    store.close(Cancellation::default()).await.unwrap();
    let original = fs::read_dir(&owner.directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|ext| ext == "sfk" || ext == "sfv")
        })
        .collect::<Vec<_>>();
    assert_eq!(original.len(), 2);

    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store
        .change_role(ReplicaRole::Primary, Cancellation::default())
        .await
        .unwrap();
    let snapshot = owner.create_transaction().unwrap();
    let view = store.create_or_find_transaction(snapshot.clone()).unwrap();
    view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
    let visibility = snapshot.get_visibility_sequence_number().await.unwrap();
    let base = visibility.max(2);
    let (started, folding) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    *owner.fold_gate.lock().unwrap() = Some((started, blocked));
    for step in 1..=3 {
        let lsn = base + 2 * step;
        owner
            .replay(&store, lsn, 10, Some(100 + step as u8))
            .await
            .unwrap();
        owner
            .replay(&store, lsn, 7, Some(70 + step as u8))
            .await
            .unwrap();
        let reads = f.buffers.0.load(Ordering::Relaxed);
        checkpoint(&store, lsn + 1).await;
        assert_eq!(f.buffers.0.load(Ordering::Relaxed), reads);
    }
    tokio::time::timeout(Duration::from_secs(5), folding)
        .await
        .unwrap()
        .unwrap();
    // The third Complete and a fourth delta both finish with the worker
    // suspended in its first retention query. No input can be retired yet.
    owner.replay(&store, base + 8, 9, Some(90)).await.unwrap();
    owner.replay(&store, base + 8, 11, Some(111)).await.unwrap();
    checkpoint(&store, base + 9).await;
    assert_eq!(fs::read_dir(&owner.directory).unwrap().count(), 11);
    let removing = owner.create_transaction().unwrap();
    let mut remove = store.prepare_for_remove(removing.clone(), Cancellation::default());
    tokio::select! {
        biased;
        result = &mut remove => panic!("removal passed the suspended fold: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    store.prepare_checkpoint(base + 10).unwrap();
    let mut perform = store.perform_checkpoint(Cancellation::default());
    tokio::select! {
        biased;
        result = &mut perform => panic!("checkpoint overtook queued removal: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    release.send(()).unwrap();
    remove.await.unwrap();
    tokio::select! {
        biased;
        result = &mut perform => panic!("checkpoint passed exclusive removal: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    removing.dispose().unwrap();
    perform.await.unwrap();
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    let mut horizon = base + 10;
    tokio::time::timeout(Duration::from_secs(5), async {
        // Three published pairs plus the pinned original. Publication is
        // through a later Perform/Complete, never the worker itself.
        while fs::read_dir(&owner.directory).unwrap().count() != 9 {
            horizon += 1;
            checkpoint(&store, horizon).await;
        }
    })
    .await
    .unwrap();
    assert!(original.iter().all(|path| path.exists()));
    assert_eq!(
        view.conditional_get(&7, None, Cancellation::default())
            .await
            .unwrap(),
        Some((1, vec![70]))
    );
    snapshot.dispose().unwrap();
    checkpoint(&store, horizon + 1).await;
    assert!(original.iter().all(|path| !path.exists()));
    assert_eq!(fs::read_dir(&owner.directory).unwrap().count(), 7);

    let tx = owner.create_transaction().unwrap();
    let view = store.create_or_find_transaction(tx.clone()).unwrap();
    assert_eq!(
        view.conditional_get(&9, None, Cancellation::default())
            .await
            .unwrap(),
        Some((base + 8, vec![90]))
    );
    assert_eq!(
        view.conditional_get(&11, None, Cancellation::default())
            .await
            .unwrap(),
        Some((base + 8, vec![111]))
    );
    assert_eq!(
        view.conditional_get(&8, None, Cancellation::default())
            .await
            .unwrap(),
        Some((1, vec![80]))
    );
    tx.dispose().unwrap();
    store.close(Cancellation::default()).await.unwrap();
    let mut manager = MetadataManager::open(&owner.directory, Arc::new(Int32Serializer)).unwrap();
    manager.recover_checkpoint().unwrap();
    let table = manager.current().unwrap();
    // The captured prefix excludes file 5, which invalidated key 11.
    let merged = &table.files()[&6];
    assert_eq!((merged.total_entries, merged.valid_entries), (2, 1));
    assert_eq!(
        table.read_value(&11, &BufferSerializer).unwrap(),
        Some(vec![111])
    );
    assert_eq!(
        table.read_value(&8, &BufferSerializer).unwrap(),
        Some(vec![80])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unpublished_background_merge_cannot_replace_recovery_or_cross_copy_reset() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    for reset in [false, true] {
        let owner = Owner::new(&f);
        let store = owner.open(&f).await;
        store
            .recover_checkpoint(Cancellation::default())
            .await
            .unwrap();
        owner.replay(&store, 1, 7, Some(70)).await.unwrap();
        owner.replay(&store, 1, 8, Some(80)).await.unwrap();
        checkpoint(&store, 2).await;
        store.close(Cancellation::default()).await.unwrap();
        let store = owner.open(&f).await;
        store
            .recover_checkpoint(Cancellation::default())
            .await
            .unwrap();
        for lsn in [3, 5, 7] {
            owner.replay(&store, lsn, 7, Some(lsn as u8)).await.unwrap();
            checkpoint(&store, lsn + 1).await;
        }
        // Four authoritative pairs plus the background output, without
        // another Perform to consume it.
        tokio::time::timeout(Duration::from_secs(5), async {
            while fs::read_dir(&owner.directory).unwrap().count() != 11 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        if reset {
            receive(&store, &[]).await.unwrap();
            checkpoint(&store, 0).await;
            assert_eq!(store.count(), 0);
            assert_eq!(fs::read_dir(&owner.directory).unwrap().count(), 1);
        }
        store.close(Cancellation::default()).await.unwrap();
        let mut manager =
            MetadataManager::open(&owner.directory, Arc::new(Int32Serializer)).unwrap();
        manager.recover_checkpoint().unwrap();
        let table = manager.current().unwrap();
        assert_eq!(table.files().len(), if reset { 0 } else { 4 });
        assert_eq!(
            table.read_value(&7, &BufferSerializer).unwrap(),
            (!reset).then_some(vec![7])
        );
        assert_eq!(
            fs::read_dir(&owner.directory).unwrap().count(),
            1 + 2 * table.files().len()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_merge_failure_surfaces_before_staging_another_checkpoint() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 1, 7, Some(70)).await.unwrap();
    owner.replay(&store, 1, 8, Some(80)).await.unwrap();
    checkpoint(&store, 2).await;
    store.close(Cancellation::default()).await.unwrap();
    let path = fs::read_dir(&owner.directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "sfv"))
        .unwrap();
    let original = fs::read(&path).unwrap();
    let mut damaged = original.clone();
    damaged[9] ^= 1;
    fs::write(&path, damaged).unwrap();
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    for lsn in [3, 5, 7] {
        owner.replay(&store, lsn, 7, Some(lsn as u8)).await.unwrap();
        checkpoint(&store, lsn + 1).await;
    }
    let prior = tokio::time::timeout(Duration::from_secs(5), async {
        let mut prior = 8;
        loop {
            store.prepare_checkpoint(prior + 1).unwrap();
            match store.perform_checkpoint(Cancellation::default()).await {
                Ok(()) => {
                    store
                        .complete_checkpoint(Cancellation::default())
                        .await
                        .unwrap();
                    prior += 1;
                }
                Err(error) => {
                    assert!(
                        error.to_string().contains("TStore value checksum mismatch"),
                        "{error}"
                    );
                    break prior;
                }
            }
        }
    })
    .await
    .unwrap();
    assert!(path.exists());
    assert!(!owner.directory.join("temp_metadata.sfm").exists());
    store.abort();
    fs::write(&path, original).unwrap();
    let mut manager = MetadataManager::open(&owner.directory, Arc::new(Int32Serializer)).unwrap();
    manager.recover_checkpoint().unwrap();
    let table = manager.current().unwrap();
    assert_eq!(table.checkpoint_lsn(), prior);
    assert_eq!(table.files().len(), 4);
    assert_eq!(
        table.read_value(&7, &BufferSerializer).unwrap(),
        Some(vec![7])
    );
    assert_eq!(
        table.read_value(&8, &BufferSerializer).unwrap(),
        Some(vec![80])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clear_between_prepare_and_perform_preserves_the_old_cut_then_retires_its_files(
) -> Result<()> {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store.recover_checkpoint(Cancellation::default()).await?;
    owner.replay(&store, 1, 1, Some(10)).await?;
    checkpoint(&store, 2).await;
    owner.replay(&store, 3, 2, Some(20)).await?;
    store.prepare_checkpoint(4)?;

    let clear = |store: Arc<Map>, lsn| {
        let tx = f.owner.create_atomic_redo_operation().unwrap();
        async move {
            let mut header = 1u32.to_le_bytes().to_vec();
            header.extend(tx.get_transaction_id().to_le_bytes());
            header.extend([5, 0]);
            tx.set_commit_sequence_number(lsn)?;
            let context = store
                .apply(
                    lsn,
                    tx.clone(),
                    ApplyContext::RecoveryRedo,
                    Some(OperationData::new(vec![header])?),
                    Some(OperationData::new(vec![vec![0; 8]])?),
                )
                .await?;
            if let Some(context) = context {
                store.unlock(context.as_ref())?;
            }
            tx.dispose()
        }
    };
    clear(store.clone(), 5).await?;
    owner.replay(&store, 6, 1, Some(11)).await?;
    store.perform_checkpoint(Cancellation::default()).await?;
    store.complete_checkpoint(Cancellation::default()).await?;
    assert_eq!(store.count(), 1);
    let prior = store.get_current_state()?.unwrap();
    let first = prior.get_next(Cancellation::default()).await?.unwrap();
    let files = || {
        fs::read_dir(&owner.directory)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|ext| ext == "sfv"))
            .count()
    };
    assert_eq!(files(), 2);
    checkpoint(&store, 7).await;
    assert_eq!(files(), 3, "the earlier copy pins both old pairs");
    let mut frames = vec![first];
    while let Some(frame) = prior.get_next(Cancellation::default()).await? {
        frames.push(frame);
    }
    prior.dispose()?;
    let target_owner = Owner::new(&f);
    let target = target_owner.open(&f).await;
    target.recover_checkpoint(Cancellation::default()).await?;
    receive(&target, &frames).await?;
    assert_eq!(target.count(), 2);
    let tx = f.owner.create_transaction()?;
    let view = target.create_or_find_transaction(tx.clone())?;
    assert_eq!(
        view.conditional_get(&1, None, Cancellation::default())
            .await?,
        Some((1, vec![10]))
    );
    assert_eq!(
        view.conditional_get(&2, None, Cancellation::default())
            .await?,
        Some((3, vec![20]))
    );
    tx.dispose()?;
    target.close(Cancellation::default()).await?;
    checkpoint(&store, 8).await;
    assert_eq!(files(), 1);
    clear(store.clone(), 5).await?;
    assert_eq!(
        store.count(),
        1,
        "covered Clear must not erase a later write"
    );
    store.close(Cancellation::default()).await?;
    let reopened = owner.open(&f).await;
    let changes = Arc::new(Recorder::default());
    reopened.set_dictionary_change_handler(Some(changes.clone()));
    reopened.recover_checkpoint(Cancellation::default()).await?;
    assert_eq!(
        *changes.rebuilds.lock().unwrap(),
        [vec![(1, (6, vec![11]))]]
    );
    clear(reopened.clone(), 9).await?;
    assert_eq!(*changes.clears.lock().unwrap(), [9]);
    assert!(reopened.prepare_checkpoint(8).is_err());
    checkpoint(&reopened, 10).await;
    assert_eq!(files(), 0);
    reopened.close(Cancellation::default()).await?;
    let empty = owner.open(&f).await;
    empty.recover_checkpoint(Cancellation::default()).await?;
    assert_eq!(empty.count(), 0);
    empty.close(Cancellation::default()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn double_prepare_retries_only_the_frozen_delta_and_restarts_at_its_horizon() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 1, 7, Some(70)).await.unwrap();
    owner.replay(&store, 2, 8, Some(80)).await.unwrap();
    store.prepare_checkpoint(3).unwrap();
    owner.replay(&store, 4, 7, None).await.unwrap();
    owner.replay(&store, 5, 9, Some(90)).await.unwrap();
    store.prepare_checkpoint(6).unwrap();
    owner.replay(&store, 7, 7, Some(71)).await.unwrap();
    assert_eq!(store.count(), 3);

    let temporary = owner.directory.join("temp_metadata.sfm");
    fs::write(&temporary, b"occupied").unwrap();
    assert!(store
        .perform_checkpoint(Cancellation::default())
        .await
        .is_err());
    fs::remove_file(&temporary).unwrap();
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 8, 8, None).await.unwrap();
    let staged = fs::read(&temporary).unwrap();
    fs::remove_file(&temporary).unwrap();
    assert!(store
        .complete_checkpoint(Cancellation::default())
        .await
        .is_err());
    assert!(store.prepare_checkpoint(9).is_err());
    fs::write(temporary, staged).unwrap();
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert_eq!(store.count(), 2);
    store.close(Cancellation::default()).await.unwrap();

    let store = owner.open(&f).await;
    let changes = Arc::new(Recorder::default());
    store.set_dictionary_change_handler(Some(changes.clone()));
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert_eq!(
        *changes.rebuilds.lock().unwrap(),
        [vec![(8, (2, vec![80])), (9, (5, vec![90]))]]
    );
    owner.replay(&store, 7, 7, Some(71)).await.unwrap();
    owner.replay(&store, 8, 8, None).await.unwrap();
    assert_eq!(store.count(), 2);
    store.close(Cancellation::default()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_complete_installs_incremental_tombstones_before_rebuild() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let owner = Owner::new(&f);
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 1, 7, Some(1)).await.unwrap();
    owner.replay(&store, 2, 8, Some(2)).await.unwrap();
    store.prepare_checkpoint(3).unwrap();
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    owner.replay(&store, 4, 7, None).await.unwrap();
    store.prepare_checkpoint(5).unwrap();
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store.abort();

    let store = owner.open(&f).await;
    let changes = Arc::new(Recorder::default());
    store.set_dictionary_change_handler(Some(changes.clone()));
    let before = f.buffers.0.load(Ordering::Relaxed);
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert_eq!(f.buffers.0.load(Ordering::Relaxed), before);
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert_eq!(*changes.rebuilds.lock().unwrap(), [vec![(8, (2, vec![2]))]]);
    assert_eq!(f.buffers.0.load(Ordering::Relaxed), before + 1);
    assert!(changes.events.lock().unwrap().is_empty());
    store.close(Cancellation::default()).await.unwrap();
    {
        let mut manager =
            MetadataManager::open(&owner.directory, Arc::new(Int32Serializer)).unwrap();
        manager.recover_checkpoint().unwrap();
        let table = manager.current().unwrap();
        assert_eq!(table.checkpoint_lsn(), 5);
        assert_eq!(table.files()[&2].total_entries, 1);
        assert_eq!(table.files()[&2].deleted_entries, 1);
    }
    let store = owner.open(&f).await;
    store
        .recover_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store.remove_state(Cancellation::default()).await.unwrap();
    assert_eq!(fs::read_dir(&owner.directory).unwrap().count(), 0);
}
