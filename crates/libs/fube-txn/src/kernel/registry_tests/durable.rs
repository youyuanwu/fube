use super::*;
use crate::{
    kernel::{
        checkpoint_manager::CheckpointManager,
        log_truncation_manager::LogTruncationManager,
        processor::KernelManager,
        record::{Record, RecordKind},
        runtime_owner::ProviderOwner,
        state_manager::StateManager,
        RecoveredProviders,
    },
    storage::{
        InformationEvent, Operation, PhysicalLogReader, PhysicalLogWriter, ProgressEntry,
        RecordData, Recovery, StateManagerCheckpoint,
    },
};
use fube_log::{Geometry, RvdWriter};
use std::{fs, sync::atomic::Ordering};
use uuid::Uuid;

const NAME: &str = "fabric:/recovered";
const EPOCH: Epoch = Epoch {
    data_loss_number: 1,
    configuration_number: 2,
};

struct Disk {
    folder: PathBuf,
    partition: Uuid,
    stream: Uuid,
}

impl Drop for Disk {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.folder).unwrap();
    }
}

fn point(key: i64) -> Operation {
    Operation {
        redo: Some(PointProvider::payload(key, key * 10)),
        ..Default::default()
    }
    .named(7)
    .unwrap()
}

impl Disk {
    fn empty(partition: Uuid) -> Self {
        let folder = std::env::temp_dir().join(format!("txn-restart-{partition}"));
        fs::create_dir(&folder).unwrap();
        Self {
            folder,
            partition,
            stream: Uuid::new_v4(),
        }
    }

    fn interrupted(partition: Uuid) -> Self {
        let disk = Self::empty(partition);
        let folder = &disk.folder;
        let stream = disk.stream;
        let mut log = RvdWriter::create_sparse(
            &folder.join("log"),
            partition,
            "V2",
            256 << 20,
            Geometry::default(),
        )
        .unwrap();
        PhysicalLogWriter::create(&mut log, stream).unwrap();
        let scan = PhysicalLogReader::new(log.recovered_logical_stream(stream).unwrap());
        let Recovery::Replay(plan) = scan.recover().unwrap() else {
            panic!()
        };
        let mut files = StateManagerCheckpoint::recover(folder, partition, 1, &plan).unwrap();
        let mut writer = PhysicalLogWriter::resume(&mut log, stream).unwrap();
        let row = Metadata {
            name: NAME.into(),
            id: 7,
            parent: 0,
            type_name: "fixture".into(),
            mode: ProviderMode::Active,
            create_lsn: 2,
            delete_lsn: -1,
            initialization: None,
        };
        writer
            .append(RecordData::Begin {
                transaction_id: 11,
                single: true,
                operation: Operation::insert_provider(&row).unwrap(),
            })
            .unwrap();
        let pending = writer
            .append(RecordData::Begin {
                transaction_id: 12,
                single: false,
                operation: point(3),
            })
            .unwrap();
        writer
            .append(RecordData::UpdateEpoch {
                epoch: EPOCH,
                primary_replica_id: 1,
                timestamp_ticks: 50,
            })
            .unwrap();
        writer.append(RecordData::Barrier(3)).unwrap();
        let mut vector = crate::kernel::memory_log::zero_vector();
        vector.push(ProgressEntry {
            epoch: EPOCH,
            lsn: 3,
            primary: 1,
            ticks: 50,
        });
        let begin = writer
            .append(RecordData::BeginCheckpoint {
                vector,
                earliest_pending: Some(pending.position),
                epoch: writer.head().epoch,
                periodic_times: (0, 0),
            })
            .unwrap();
        files.perform_checkpoint(&begin, &[row]).unwrap();
        fs::create_dir(folder.join("7")).unwrap();
        fs::write(folder.join("7/next"), b"checkpoint").unwrap();
        writer
            .append(RecordData::EndCheckpoint {
                begin: begin.position,
                head: writer.head(),
                stable: 4,
            })
            .unwrap();
        writer
            .append(RecordData::Operation {
                transaction_id: 12,
                operation: point(5),
            })
            .unwrap();
        writer
            .append(RecordData::Begin {
                transaction_id: 13,
                single: true,
                operation: point(6),
            })
            .unwrap();
        writer.flush().unwrap();
        disk
    }

    fn log(&self) -> RvdWriter {
        RvdWriter::resume(&self.folder.join("log"), self.partition).unwrap()
    }

    async fn recover(&self, f: &Fixture) -> Result<(Arc<ProviderOwner>, RecoveredProviders)> {
        let owner = ProviderOwner::new(
            f.runtime.owner.get_stateful_partition(),
            Some(vec![]),
            &[],
            true,
        )?;
        let manager = &owner.manager;
        let state = StateManager::new(
            owner.clone(),
            Some(f.providers.clone()),
            (self.partition, 1),
            self.folder.clone(),
        );
        let checkpoints = CheckpointManager::new(
            manager,
            LogTruncationManager::new(&VolatileLogSettings::default())?,
        );
        let providers = KernelManager::recover_durable(
            self.log(),
            self.stream,
            owner.clone(),
            state,
            checkpoints,
        )
        .await?;
        manager.lower.script([manager
            .tail()
            .checked_add(1)
            .ok_or(Error::ResourceLimit("lower LSN exhausted"))]);
        Ok((owner, providers))
    }

    async fn primary(&self, mode: OpenMode) -> Fixture {
        Fixture::with_storage(
            self.partition,
            1,
            ReplicaRole::Primary,
            RuntimeStorage::Ktl {
                mode,
                container: self.partition,
                stream: self.stream,
            },
            self.folder.clone(),
        )
        .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_opens_new_log_and_restarts_with_retained_closed_handles() {
    let disk = Disk::empty(Uuid::new_v4());
    let f = disk.primary(OpenMode::New).await;
    let owner = f.runtime.owner.clone();
    assert!(owner.get_has_persisted_state());
    assert!(owner.manager.memory().is_none());
    let tx = owner.create_transaction().unwrap();
    owner
        .add(
            tx.clone(),
            NAME.into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let lsn = tx.get_commit_sequence_number();
    tx.dispose().unwrap();
    assert!(owner.get(NAME).is_ok());
    let factory = f.providers.clone();
    f.close().await;
    assert!(owner.create_transaction().is_err());
    assert!(owner.get(NAME).is_err());
    assert_eq!(
        factory.state.lock().unwrap().events.last().unwrap().1,
        "close"
    );
    let tail = {
        let log = disk.log();
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(disk.stream).unwrap());
        let last = reader.read_previous(reader.end()).unwrap().unwrap();
        assert_eq!(last.data, RecordData::Information(InformationEvent::Closed));
        assert!(last.lsn >= lsn);
        assert_eq!(
            reader
                .records()
                .filter(|r| matches!(
                    r.as_ref().unwrap().data,
                    RecordData::Information(InformationEvent::Recovered)
                ))
                .count(),
            1
        );
        last.lsn
    };
    let f = disk.primary(OpenMode::Existing).await;
    let owner = &f.runtime.owner;
    assert_eq!(owner.get(NAME).unwrap().get_name(), NAME);
    assert_eq!(f.providers.state.lock().unwrap().arguments.len(), 1);
    let tx = owner.create_transaction().unwrap();
    owner
        .remove(tx.clone(), NAME.into(), None, Cancellation::default())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(tx.get_commit_sequence_number() > tail);
    tx.dispose().unwrap();
    f.close().await;
    let f = disk.primary(OpenMode::Existing).await;
    assert!(Status::NameDoesNotExist.matches(&f.runtime.owner.get(NAME).err().unwrap()));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_recovers_interrupted_checkpoint_and_reconciles_at_v1_tail() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let f = disk.primary(OpenMode::Existing).await;
    let owner = &f.runtime.owner;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    assert_eq!(point.versions(6).len(), 1);
    assert_eq!(
        fs::read(disk.folder.join("7/current")).unwrap(),
        b"checkpoint"
    );
    until(|| owner.manager.map.pending().is_empty() && owner.manager.stable() >= 7).await;
    assert!(point.versions(3).is_empty());
    let tx = owner.create_transaction().unwrap();
    point.write(tx.as_ref(), 7, 9, 90).unwrap();
    tx.commit().await.unwrap();
    let commit = tx.get_commit_sequence_number();
    tx.dispose().unwrap();
    assert_eq!(point.versions(9)[0].commit, commit);
    f.close().await;
    {
        let log = disk.log();
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(disk.stream).unwrap());
        let first = reader
            .records()
            .map(Result::unwrap)
            .find(|r| r.lsn > 6)
            .unwrap();
        assert_eq!(first.lsn, 7);
        assert!(matches!(
            first.data,
            RecordData::End {
                transaction_id: 12,
                committed: false
            }
        ));
    }
    let f = disk.primary(OpenMode::Existing).await;
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    assert_eq!(point.versions(9)[0].commit, commit);
    assert_eq!(point.versions(6).len(), 1);
    assert!(point.versions(3).is_empty());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restored_owner_continues_pending_chain_and_reopens_without_duplicate_apply() {
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    let (owner, providers) = disk.recover(&f).await.unwrap();
    assert_eq!(
        fs::read(disk.folder.join("7/current")).unwrap(),
        b"checkpoint"
    );
    assert!(owner.get_has_persisted_state());
    assert_eq!(owner.get_role(), ReplicaRole::Unknown);
    assert!(owner.create_transaction().is_err());
    assert!(owner.get(NAME).is_err());
    assert_eq!(owner.get_current_epoch().unwrap(), EPOCH);
    assert_eq!(owner.get_last_committed_sequence_number().unwrap(), 6);
    assert_eq!(owner.get_last_stable_sequence_number().unwrap(), 4);
    assert_eq!(owner.manager.map.covered_prefix(), 4);
    assert_eq!(owner.manager.map.latest(12).unwrap().lsn(), 5);
    assert_eq!(owner.manager.map.pending()[0].lsn(), 3);
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    assert!(point.versions(3).is_empty());
    assert_eq!(point.versions(6).len(), 1);
    assert_eq!(point.versions(6)[0].commit, 6);
    let manager = &owner.manager;
    manager.set_role(ReplicaRole::ActiveSecondary);
    providers
        .manager
        .change_role(ReplicaRole::ActiveSecondary, Cancellation::default())
        .await
        .unwrap();
    manager.open_activity_gate().unwrap();
    owner.ready.store(true, Ordering::Release);
    assert!(Arc::ptr_eq(
        &providers.get(NAME).unwrap(),
        &owner.get(NAME).unwrap()
    ));
    assert!(f.runtime.owner.get(NAME).is_err());
    let end = manager
        .replay_decoded(Record {
            lsn: 7,
            kind: RecordKind::End {
                transaction_id: 12,
                committed: true,
            },
        })
        .unwrap();
    let barrier = manager
        .replay_decoded(Record {
            lsn: 8,
            kind: RecordKind::Barrier { last_stable_lsn: 7 },
        })
        .unwrap();
    manager.flush(Ok(()));
    assert!(barrier.result.wait().await.is_ok());
    assert!(end.result.wait().await.is_ok());
    assert_eq!(point.versions(3)[0].commit, 7);
    assert_eq!(point.versions(5)[0].commit, 7);
    assert!(manager.map.pending().is_empty());
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    providers.close().await;
    assert!(owner.get(NAME).is_err());
    assert!(owner.create_transaction().is_err());
    assert!(owner.get_last_committed_sequence_number().is_err());
    drop(owner);

    let (owner, providers) = disk.recover(&f).await.unwrap();
    let point = f.providers.state.lock().unwrap().objects[NAME]
        .point
        .clone();
    for (key, commit) in [(3, 7), (5, 7), (6, 6)] {
        assert_eq!(point.versions(key).len(), 1);
        assert_eq!(point.versions(key)[0].commit, commit);
    }
    assert_eq!(owner.manager.stable(), 7);
    assert_eq!(owner.manager.tail(), 8);
    assert!(owner.manager.map.pending().is_empty());
    owner.manager.set_role(ReplicaRole::Primary);
    providers
        .manager
        .change_role(ReplicaRole::Primary, Cancellation::default())
        .await
        .unwrap();
    owner.manager.open_activity_gate().unwrap();
    owner.ready.store(true, Ordering::Release);
    let tx = owner.create_transaction().unwrap();
    point.write(tx.as_ref(), 7, 9, 90).unwrap();
    let commit = tx.commit();
    let barrier = owner.manager.barrier(7).unwrap();
    owner.manager.flush(Ok(()));
    owner.manager.replication(9, Ok(()));
    owner.manager.replication(10, Ok(()));
    commit.await.unwrap();
    assert!(barrier.result.wait().await.is_ok());
    assert_eq!(tx.get_commit_sequence_number(), 9);
    assert_eq!(point.versions(9)[0].commit, 9);
    tx.dispose().unwrap();
    assert!(owner
        .manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    providers.close().await;
    drop(owner);
    let log = disk.log();
    let scan = PhysicalLogReader::new(log.recovered_logical_stream(disk.stream).unwrap());
    let Recovery::Replay(plan) = scan.recover().unwrap() else {
        panic!()
    };
    assert!(plan.info().complete_checkpoint.is_some());
    assert_eq!(plan.info().tail_lsn, 10);
    let mut redo = Vec::new();
    plan.replay(|op| {
        redo.push((op.lsn, op.commit_lsn));
        Ok(())
    })
    .unwrap();
    assert_eq!(redo, [(6, 6), (3, 7), (5, 7), (9, 9)]);
    assert_eq!(
        scan.records()
            .filter(|r| matches!(r.as_ref().unwrap().data, RecordData::CompleteCheckpoint(_)))
            .count(),
        2
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_registry_mutations_survive_reopen() {
    let f = Fixture::start().await;
    let disk = Disk::interrupted(f.runtime.identity().0);
    let (owner, providers) = disk.recover(&f).await.unwrap();
    let manager = &owner.manager;
    manager.set_role(ReplicaRole::Primary);
    providers
        .manager
        .change_role(ReplicaRole::Primary, Cancellation::default())
        .await
        .unwrap();
    manager.open_activity_gate().unwrap();
    owner.ready.store(true, Ordering::Release);

    let commit = |tx: Arc<dyn Transaction>| async move {
        let result = tx.commit();
        let barrier = manager.barrier(manager.stable()).unwrap();
        for activity in manager.records() {
            if !activity.replication.is_completed() {
                manager.complete_replication(&activity, Ok(()));
            }
        }
        manager.flush(Ok(()));
        result.await.unwrap();
        assert!(barrier.result.wait().await.is_ok());
        tx.dispose().unwrap();
    };
    const KEEP: &str = "fabric:/keep";
    const REMOVE: &str = "fabric:/remove";
    let tx = owner.create_transaction().unwrap();
    owner
        .add(
            tx.clone(),
            REMOVE.into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    let added = owner
        .get_or_add(
            tx.clone(),
            KEEP.into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    assert!(!added.already_exists);
    assert!(owner.get(KEEP).is_err());
    commit(tx).await;
    assert!(Arc::ptr_eq(
        &owner.get(KEEP).unwrap(),
        &added.state_provider
    ));
    let tx = owner.create_transaction().unwrap();
    let existing = owner
        .get_or_add(
            tx.clone(),
            KEEP.into(),
            "ignored".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    assert!(existing.already_exists);
    assert!(Arc::ptr_eq(&existing.state_provider, &added.state_provider));
    owner
        .remove(tx.clone(), REMOVE.into(), None, Cancellation::default())
        .await
        .unwrap();
    assert!(owner.get(REMOVE).is_ok());
    commit(tx).await;
    assert!(Status::NameDoesNotExist.matches(&owner.get(REMOVE).err().unwrap()));
    let rows = providers.metadata();
    let retained = rows.iter().find(|row| row.name == KEEP).unwrap();
    assert!(disk.folder.join(retained.id.to_string()).is_dir());
    assert_eq!(
        rows.iter().find(|row| row.name == REMOVE).unwrap().mode,
        ProviderMode::DelayDelete
    );
    assert!(manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    providers.close().await;
    drop(owner);

    let (owner, providers) = disk.recover(&f).await.unwrap();
    assert_eq!(providers.metadata(), rows);
    assert!(providers.get(KEEP).is_ok());
    assert!(providers.get(REMOVE).is_err());
    let manager = &owner.manager;
    manager.set_role(ReplicaRole::ActiveSecondary);
    providers
        .manager
        .change_role(ReplicaRole::ActiveSecondary, Cancellation::default())
        .await
        .unwrap();
    let secondary = Metadata {
        name: "fabric:/secondary".into(),
        id: retained.id + 1,
        create_lsn: manager.tail() + 1,
        ..retained.clone()
    };
    let op = Operation::insert_provider(&secondary).unwrap();
    let insert = manager
        .replay_decoded(Record {
            lsn: secondary.create_lsn,
            kind: RecordKind::Begin {
                transaction_id: 101,
                single: true,
                metadata: op.metadata,
                redo: op.redo,
                undo: op.undo,
            },
        })
        .unwrap();
    assert!(owner
        .manager
        .information(InformationEvent::Closed)
        .unwrap()
        .result
        .wait()
        .await
        .is_ok());
    assert!(insert.result.wait().await.is_ok());
    let events: Vec<_> = f
        .providers
        .state
        .lock()
        .unwrap()
        .events
        .iter()
        .filter(|(name, _)| name == &secondary.name)
        .map(|(_, event)| event.clone())
        .collect();
    assert_eq!(
        events,
        [
            "initialize",
            "open",
            "recover",
            "role:IdleSecondary",
            "role:ActiveSecondary"
        ]
    );
    providers.close().await;
    drop(owner);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_failure_aborts_opened_objects_without_marking_completion() {
    let disk = Disk::interrupted(Uuid::new_v4());
    let providers = Factory::new();
    providers.state.lock().unwrap().fail_recover = true;
    let input = providers.clone();
    let work_folder = disk.folder.clone();
    let storage = RuntimeStorage::Ktl {
        mode: OpenMode::Existing,
        container: disk.partition,
        stream: disk.stream,
    };
    let (send, receive) = oneshot::channel();
    let (host, result) = rap::Host::start_source_outcome(
        disk.partition,
        rap::ReplicaSource {
            replica_id: 1,
            native_incarnation: 11,
            node_id: [1; 16],
            node_instance: 1,
        },
        ReplicaRole::Primary,
        move |native| {
            Box::new(ServiceFactory {
                native,
                providers: input,
                created: Arc::new(Mutex::new(Some(send))),
                storage,
                work_folder,
            })
        },
    )
    .await;
    let runtime = receive.await.unwrap();
    assert!(result.is_err());
    assert!(runtime.owner.create_transaction().is_err());
    assert!(runtime.owner.get_last_committed_sequence_number().is_err());
    drop(host);
    assert!(providers
        .state
        .lock()
        .unwrap()
        .events
        .contains(&(NAME.into(), "abort".into())));
    let log = disk.log();
    let scan = PhysicalLogReader::new(log.recovered_logical_stream(disk.stream).unwrap());
    let Recovery::Replay(plan) = scan.recover().unwrap() else {
        panic!()
    };
    assert!(plan.info().complete_checkpoint.is_none());
    assert!(matches!(
        scan.read_previous(scan.end()).unwrap().unwrap().data,
        RecordData::Begin {
            transaction_id: 13,
            ..
        }
    ));
    drop(log);
    let retry = disk.primary(OpenMode::Existing).await;
    assert!(retry.runtime.owner.get(NAME).is_ok());
    retry.close().await;
}
