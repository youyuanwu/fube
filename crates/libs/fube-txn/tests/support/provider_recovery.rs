use super::{Fixture, Providers};
use fube_log::{Geometry, RvdWriter};
use fube_txn::{
    storage::{
        Operation, PhysicalLogReader, PhysicalLogWriter, ProgressEntry, ProviderMode, RecordData,
        RecoveredProviders, Recovery, RegistryMetadata, StateManagerCheckpoint,
    },
    Epoch, FactoryArguments, ITransactionalReplicator, OperationData, ReplicaRole, Result,
};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Weak,
    },
};
use uuid::Uuid;

const STREAM: Uuid = Uuid::from_u128(42);
const ROOT: &str = "fabric:/public";
const CHILD: &str = "fabric:/public/child";

pub(super) struct Host {
    path: PathBuf,
    partition: Uuid,
    owner: Weak<dyn ITransactionalReplicator>,
    fail_open: AtomicBool,
    fail_root_unlock: AtomicBool,
}

impl Host {
    fn start(partition: Uuid, owner: &Arc<dyn ITransactionalReplicator>) -> (Arc<Self>, RvdWriter) {
        let path = std::env::temp_dir().join(format!("txn-providers-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        let mut log = RvdWriter::create_sparse(
            &path.join("log"),
            partition,
            "V2",
            256 << 20,
            Geometry::default(),
        )
        .unwrap();
        PhysicalLogWriter::create(&mut log, STREAM).unwrap();
        let host = Arc::new(Self {
            path,
            partition,
            owner: Arc::downgrade(owner),
            fail_open: AtomicBool::new(false),
            fail_root_unlock: AtomicBool::new(false),
        });
        (host, log)
    }

    fn factory(self: &Arc<Self>) -> Arc<Providers> {
        Arc::new(Providers {
            recovery: Some(self.clone()),
            ..Providers::default()
        })
    }

    pub(super) fn check_factory(&self, args: &FactoryArguments) {
        assert_eq!((args.partition_id, args.replica_id), (self.partition, 1));
        assert_eq!(
            args.initialization_parameters
                .as_ref()
                .unwrap()
                .to_segments(),
            [vec![args.state_provider_id as u8]]
        );
    }

    pub(super) fn check_initialize(
        &self,
        id: i64,
        owner: &Weak<dyn ITransactionalReplicator>,
        folder: &Path,
    ) {
        assert!(owner.ptr_eq(&self.owner));
        assert_eq!(folder, self.path.join(id.to_string()));
        assert!(folder.is_dir());
    }

    pub(super) async fn open(&self, id: i64) -> Result<()> {
        if id == 1 {
            tokio::task::yield_now().await;
        }
        if self.fail_open.load(Ordering::Acquire) {
            match id {
                1 => return Err(fube_txn::Error::InvalidInput("delayed active Open")),
                3 => return Err(fube_txn::Error::InvalidInput("immediate deleted Open")),
                _ => {}
            }
        }
        Ok(())
    }

    pub(super) fn complete(&self, id: i64) -> Result<()> {
        let path = self.path.join(id.to_string());
        if path.join("next").try_exists()? {
            fs::rename(path.join("next"), path.join("current"))?;
        }
        Ok(())
    }

    pub(super) fn recover(&self, id: i64) -> Result<Vec<u8>> {
        let path = self.path.join(id.to_string()).join("current");
        if path.try_exists()? {
            return Ok(fs::read(path)?);
        }
        Ok(Vec::new())
    }

    pub(super) fn unlock(&self, id: i64) -> Result<()> {
        if id == 1 && self.fail_root_unlock.load(Ordering::Acquire) {
            return Err(fube_txn::Error::InvalidInput("fixture Unlock failed"));
        }
        Ok(())
    }

    async fn restore(
        &self,
        log: &RvdWriter,
        factory: Arc<Providers>,
    ) -> Result<RecoveredProviders> {
        let reader = PhysicalLogReader::new(log.recovered_logical_stream(STREAM)?);
        let Recovery::Replay(plan) = reader.recover()? else {
            panic!("unexpected removal")
        };
        RecoveredProviders::recover(
            &self.path,
            self.partition,
            1,
            &plan,
            self.owner.upgrade().unwrap(),
            factory,
        )
        .await
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.path).unwrap();
    }
}

fn row(id: i64, parent: i64, name: &str) -> RegistryMetadata {
    RegistryMetadata {
        id,
        parent,
        name: name.into(),
        type_name: "byte-fixture".into(),
        create_lsn: 1,
        delete_lsn: -1,
        mode: ProviderMode::Active,
        initialization: Some(OperationData::new(vec![vec![id as u8]]).unwrap()),
    }
}

fn write(id: i64, value: u8) -> Operation {
    Operation {
        metadata: Some(OperationData::new(vec![vec![], vec![7]]).unwrap()),
        redo: Some(OperationData::new(vec![vec![value]]).unwrap()),
        undo: None,
    }
    .named(id)
    .unwrap()
}

fn begin(transaction_id: i64, single: bool, operation: Operation) -> RecordData {
    RecordData::Begin {
        transaction_id,
        single,
        operation,
    }
}

fn interrupted(host: &Host, log: &mut RvdWriter) {
    let reader = PhysicalLogReader::new(log.recovered_logical_stream(STREAM).unwrap());
    let Recovery::Replay(plan) = reader.recover().unwrap() else {
        panic!()
    };
    let mut registry =
        StateManagerCheckpoint::recover(&host.path, host.partition, 1, &plan).unwrap();
    let mut writer = PhysicalLogWriter::resume(log, STREAM).unwrap();
    let first = writer.append(begin(77, false, write(1, 21))).unwrap();
    let zero = Epoch {
        data_loss_number: 0,
        configuration_number: 0,
    };
    let cp = writer
        .append(RecordData::BeginCheckpoint {
            vector: vec![ProgressEntry {
                epoch: zero,
                lsn: 0,
                primary: -1,
                ticks: 0,
            }],
            earliest_pending: Some(first.position),
            epoch: zero,
            history: fube_txn::storage::backup::History::EMPTY,
            periodic_times: (0, 0),
        })
        .unwrap();
    let deleted = RegistryMetadata {
        mode: ProviderMode::DelayDelete,
        delete_lsn: 2,
        ..row(3, 0, "fabric:/deleted")
    };
    registry
        .perform_checkpoint(&cp, &[row(1, 0, ROOT), row(2, 1, CHILD), deleted])
        .unwrap();
    fs::create_dir(host.path.join("1")).unwrap();
    fs::write(host.path.join("1/next"), [20]).unwrap();
    writer
        .append(RecordData::EndCheckpoint {
            head: writer.head(),
            begin: cp.position,
            stable: cp.lsn,
        })
        .unwrap();
    writer
        .append(RecordData::Operation {
            transaction_id: 77,
            operation: write(2, 22),
        })
        .unwrap();
    writer
        .append(RecordData::End {
            transaction_id: 77,
            committed: true,
        })
        .unwrap();
    writer.append(begin(78, true, write(3, 99))).unwrap();
    writer.flush().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abandoned_or_failed_open_aborts_only_successes_before_releasing_the_registry() {
    let partition = Uuid::new_v4();
    let caller = Fixture::start(partition, 1, ReplicaRole::Primary, false).await;
    let owner: Arc<dyn ITransactionalReplicator> = caller.owner.clone();
    let (host, mut log) = Host::start(partition, &owner);
    interrupted(&host, &mut log);
    for fail in [false, true] {
        host.fail_open.store(fail, Ordering::Release);
        let factory = host.factory();
        let mut restore = Box::pin(host.restore(&log, factory.clone()));
        assert!(futures_util::poll!(&mut restore).is_pending());
        {
            let events = factory.events.lock().unwrap();
            assert_eq!(events.iter().filter(|e| e.ends_with(":open")).count(), 3);
            assert!(!events.iter().any(|e| e.ends_with(":abort")));
        }
        if fail {
            assert!(matches!(
                restore.await,
                Err(fube_txn::Error::InvalidInput("delayed active Open"))
            ));
        } else {
            drop(restore);
        }
        let events = factory.events.lock().unwrap();
        assert!(!events
            .iter()
            .any(|e| e.ends_with(":complete") || e.ends_with(":recover") || e.ends_with(":close")));
        let aborted: Vec<_> = events.iter().filter(|e| e.ends_with(":abort")).collect();
        assert_eq!(aborted.len(), if fail { 1 } else { 2 });
        assert!(aborted
            .iter()
            .any(|e| e.as_str() == "fabric:/public/child:abort"));
        assert_eq!(
            aborted
                .iter()
                .any(|e| e.as_str() == "fabric:/deleted:abort"),
            !fail
        );
    }
    host.fail_open.store(false, Ordering::Release);
    host.restore(&log, host.factory())
        .await
        .unwrap()
        .close()
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_publication_opens_all_before_active_recovery_and_chain_apply() {
    let partition = Uuid::new_v4();
    let caller = Fixture::start(partition, 1, ReplicaRole::Primary, false).await;
    let owner: Arc<dyn ITransactionalReplicator> = caller.owner.clone();
    let (host, mut log) = Host::start(partition, &owner);
    interrupted(&host, &mut log);
    drop(log);
    let mut log = RvdWriter::resume(&host.path.join("log"), partition).unwrap();
    let factory = host.factory();
    let mut restore = Box::pin(host.restore(&log, factory.clone()));
    for (stage, count, next) in [
        (":open", 3, ":complete"),
        (":complete", 2, ":recover"),
        (":recover", 2, ":redo-"),
    ] {
        assert!(futures_util::poll!(&mut restore).is_pending());
        let events = factory.events.lock().unwrap();
        assert_eq!(events.iter().filter(|e| e.ends_with(stage)).count(), count);
        assert!(!events.iter().any(|e| e.contains(next)));
    }
    let recovered = restore.await.unwrap();
    assert!(recovered.get(ROOT).is_ok());
    assert!(recovered.get("fabric:/deleted").is_err());
    assert!(owner.get(ROOT).is_err());
    {
        let objects = factory.objects.lock().unwrap();
        assert_eq!(*objects[ROOT].state.lock().unwrap(), [20, 21]);
        assert_eq!(*objects[CHILD].state.lock().unwrap(), [22]);
        assert!(objects["fabric:/deleted"].state.lock().unwrap().is_empty());
    }
    let events = factory.events.lock().unwrap().clone();
    let at = |event: &str| events.iter().position(|e| e == event).unwrap();
    assert!(at("fabric:/public/child:initialize") < at("fabric:/public:initialize"));
    let first_complete = events
        .iter()
        .position(|e| e.ends_with(":complete"))
        .unwrap();
    let first_recover = events.iter().position(|e| e.ends_with(":recover")).unwrap();
    assert_eq!(
        events[..first_complete]
            .iter()
            .filter(|e| e.ends_with(":open"))
            .count(),
        3
    );
    assert_eq!(
        events[..first_recover]
            .iter()
            .filter(|e| e.ends_with(":complete"))
            .count(),
        2
    );
    assert!(!events.iter().any(|e| e == "fabric:/deleted:recover"
        || e == "fabric:/deleted:complete"
        || e.contains(":role-")));
    assert_eq!(
        &events[events.len() - 6..],
        [
            "fabric:/public:redo-77-2-4",
            "fabric:/public:apply-2",
            "fabric:/public/child:redo-77-3-4",
            "fabric:/public/child:apply-3",
            "fabric:/public:unlock-2",
            "fabric:/public/child:unlock-3",
        ]
    );
    recovered.close().await;
    assert_eq!(
        factory
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.ends_with(":close"))
            .count(),
        3
    );

    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    writer
        .append(RecordData::CompleteCheckpoint(writer.head()))
        .unwrap();
    writer.flush().unwrap();
    host.fail_root_unlock.store(true, Ordering::Release);
    let failed = host.factory();
    assert!(matches!(
        host.restore(&log, failed.clone()).await,
        Err(fube_txn::Error::InvalidInput("fixture Unlock failed"))
    ));
    let events = failed.events.lock().unwrap();
    assert!(!events.iter().any(|e| e.ends_with(":complete")));
    assert!(events.iter().any(|e| e == "fabric:/public/child:unlock-3"));
    assert_eq!(events.iter().filter(|e| e.ends_with(":abort")).count(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_standalone_close_aborts_only_unfinished_providers_and_releases_checkpoint() {
    let partition = Uuid::new_v4();
    let caller = Fixture::start(partition, 1, ReplicaRole::Primary, false).await;
    let replicator: Arc<dyn ITransactionalReplicator> = caller.owner.clone();
    let (host, mut log) = Host::start(partition, &replicator);
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    for (id, name) in [(1, "fabric:/first"), (2, "fabric:/second")] {
        let insert = Operation::insert_provider(&row(id, 0, name)).unwrap();
        writer.append(begin(id, true, insert)).unwrap();
    }
    writer.flush().unwrap();
    let factory = host.factory();
    let providers = host.restore(&log, factory.clone()).await.unwrap();
    factory.events.lock().unwrap().clear();
    tokio::select! {
        biased;
        () = providers.close() => panic!("first provider should still be closing"),
        () = std::future::ready(()) => {}
    }
    assert_eq!(
        *factory.events.lock().unwrap(),
        [
            "fabric:/second:close",
            "fabric:/first:close",
            "fabric:/first:abort"
        ]
    );
    host.restore(&log, host.factory())
        .await
        .unwrap()
        .close()
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_creates_a_provider_tree_and_unlocks_before_aborting_a_failed_reopen() {
    let partition = Uuid::new_v4();
    let caller = Fixture::start(partition, 1, ReplicaRole::Primary, false).await;
    let owner: Arc<dyn ITransactionalReplicator> = caller.owner.clone();
    let (host, mut log) = Host::start(partition, &owner);
    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    let child = row(2, 1, CHILD);
    writer
        .append(begin(1, false, Operation::insert_provider(&child).unwrap()))
        .unwrap();
    writer
        .append(RecordData::Operation {
            transaction_id: 1,
            operation: Operation::insert_provider(&row(1, 0, ROOT)).unwrap(),
        })
        .unwrap();
    writer
        .append(RecordData::End {
            transaction_id: 1,
            committed: true,
        })
        .unwrap();
    writer.append(begin(2, true, write(2, 30))).unwrap();
    writer
        .append(begin(3, true, Operation::remove_provider(&child).unwrap()))
        .unwrap();
    writer.append(begin(4, true, write(2, 31))).unwrap();
    writer.flush().unwrap();
    let factory = host.factory();
    let providers = host.restore(&log, factory.clone()).await.unwrap();
    assert!(providers.get(CHILD).is_err());
    let rows = providers.metadata();
    assert_eq!(
        (rows[0].create_lsn, rows[1].create_lsn, rows[1].delete_lsn),
        (3, 2, 6)
    );
    assert_eq!(rows[1].mode, ProviderMode::DelayDelete);
    assert_eq!(
        *factory.objects.lock().unwrap()[CHILD].state.lock().unwrap(),
        [30]
    );
    assert!(!factory
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e.ends_with(":complete") || e.contains(":role-")));
    providers.close().await;

    let mut writer = PhysicalLogWriter::resume(&mut log, STREAM).unwrap();
    writer.append(begin(5, false, write(1, 32))).unwrap();
    let mut bad = write(1, 33);
    bad.redo = None;
    writer
        .append(RecordData::Operation {
            transaction_id: 5,
            operation: bad,
        })
        .unwrap();
    writer
        .append(RecordData::End {
            transaction_id: 5,
            committed: true,
        })
        .unwrap();
    writer.flush().unwrap();
    let factory = host.factory();
    assert!(matches!(
        host.restore(&log, factory.clone()).await,
        Err(fube_txn::Error::InvalidInput("fixture redo required"))
    ));
    let events = factory.events.lock().unwrap();
    assert_eq!(
        &events[events.len() - 3..],
        [
            "fabric:/public:unlock-8",
            "fabric:/public/child:abort",
            "fabric:/public:abort",
        ]
    );
}
