use fube_data::{extensions::ReplicationEndpointOptions, Settings};
use fube_rap_test_support::Host;
use fube_runtime::{
    extensions::{
        NativeIntegrationProvider, NativeReplicaDescriptor, NativeReplicaSetConfiguration,
        NativeRuntimeIntegration, ReplicationProgress,
    },
    ErrorKind, IPrimaryReplicator, IStatefulServiceFactory, IStatefulServiceReplica, OpenMode,
};
use fube_store::{
    BufferSerializer, DictionaryChangeEventMask as Mask, IDictionaryChangeHandler, Int32Serializer,
    LockingHints, ReadIsolationLevel, RebuiltState, Store, StoreFactory, StoreTransaction,
};
use fube_txn::*;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;
use uuid::Uuid;

const NAME: &str = "fabric:/store";
const TYPE: &str = "IntBufferStore";
type Map = Store<i32, Vec<u8>>;
type Created =
    Mutex<Option<oneshot::Sender<(VolatileTransactionalReplicator, NativeRuntimeIntegration)>>>;

type Handler = Arc<dyn IDictionaryChangeHandler<i32, Vec<u8>>>;
struct Factory(NativeIntegrationProvider, Arc<Created>, Option<Handler>);
struct Replica(NativeRuntimeIntegration, Arc<Created>, Option<Handler>);
struct ObservedFactory(StoreFactory<i32, Vec<u8>>, Handler);
impl IStateProvider2Factory for ObservedFactory {
    fn create(&self, args: &FactoryArguments) -> Result<Arc<dyn IStateProvider2>> {
        let store = self.0.create_store(args)?;
        store.set_dictionary_change_handler(Some(self.1.clone()));
        Ok(store)
    }
}
struct DataLoss;
impl IDataLossHandler for DataLoss {
    fn data_loss(&self, _: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
}
impl IStatefulServiceFactory for Factory {
    fn create_replica(
        &self,
        _: String,
        _: String,
        _: &[u8],
        partition: Uuid,
        id: i64,
    ) -> Result<Box<dyn IStatefulServiceReplica>> {
        Ok(Box::new(Replica(
            self.0.capture(partition, id)?,
            self.1.clone(),
            self.2.clone(),
        )))
    }
}
impl IStatefulServiceReplica for Replica {
    fn open(
        &self,
        mode: OpenMode,
        partition: Arc<dyn IStatefulServicePartition>,
        _: Cancellation,
    ) -> ApiFuture<'_, Box<dyn IPrimaryReplicator>> {
        Box::pin(async move {
            mode.validate()?;
            let factory = StoreFactory::new(
                TYPE.into(),
                self.0.execution(),
                Arc::new(Int32Serializer),
                Arc::new(BufferSerializer),
            );
            let factory: Arc<dyn IStateProvider2Factory> = match &self.2 {
                Some(handler) => Arc::new(ObservedFactory(factory, handler.clone())),
                None => Arc::new(factory),
            };
            let owner = VolatileTransactionalReplicator::create(
                partition,
                self.0.clone(),
                ReplicationEndpointOptions {
                    listen_address: "127.0.0.1:0".into(),
                    advertised_ip: None,
                    actor_incarnation: Uuid::new_v4(),
                },
                Settings {
                    provider_operations: 1,
                    ..Settings::default()
                },
                factory,
                Arc::new(DataLoss),
                VolatileRuntimeSettings {
                    work_folder: "store-fixture".into(),
                    ..Default::default()
                },
            )?;
            let control = owner.into_service_replicator();
            self.1
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send((owner, self.0.clone()))
                .map_err(|_| Error::Closed)?;
            Ok(control)
        })
    }
    fn change_role(&self, _: ReplicaRole, _: Cancellation) -> ApiFuture<'_, String> {
        Box::pin(async { Ok("model://store".into()) })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn abort(&self) {}
}

struct Fixture {
    host: Arc<Host>,
    owner: VolatileTransactionalReplicator,
    native: NativeRuntimeIntegration,
}

impl Fixture {
    async fn start(partition: Uuid, id: i64, role: ReplicaRole) -> Self {
        Self::start_with_handler(partition, id, role, None).await
    }
    async fn start_with_handler(
        partition: Uuid,
        id: i64,
        role: ReplicaRole,
        handler: Option<Handler>,
    ) -> Self {
        let (send, recv) = oneshot::channel();
        let host = Host::start(partition, id, role, move |native| {
            Box::new(Factory(native, Arc::new(Mutex::new(Some(send))), handler))
        })
        .await;
        let (owner, native) = recv.await.unwrap();
        Self {
            host,
            owner,
            native,
        }
    }
    fn root(&self) -> Arc<dyn ITransactionalReplicator> {
        self.owner.transactional_replicator()
    }
    async fn configure(&self, replicas: Vec<NativeReplicaDescriptor>) {
        self.host
            .configure(NativeReplicaSetConfiguration {
                epoch: Epoch {
                    data_loss_number: 1,
                    configuration_number: 1 << 32,
                },
                write_quorum: 1 + replicas.len().div_ceil(2),
                replicas,
                local_member: true,
            })
            .await
            .unwrap();
    }
    async fn primary(partition: Uuid) -> Self {
        let fixture = Self::start(partition, 1, ReplicaRole::Primary).await;
        fixture.configure(vec![]).await;
        let root = fixture.root();
        let tx = root.create_transaction().unwrap();
        root.add(
            tx.clone(),
            NAME.into(),
            TYPE.into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
        assert!(root.get(NAME).is_err());
        commit(&tx).await;
        fixture
    }
    fn store(&self) -> Arc<Map> {
        Map::get(self.root().as_ref(), NAME).unwrap()
    }
    fn begin(&self) -> (Arc<dyn Transaction>, StoreTransaction<i32, Vec<u8>>) {
        let tx = self.root().create_transaction().unwrap();
        let bound = self.store().create_or_find_transaction(tx.clone()).unwrap();
        (tx, bound)
    }
}

async fn commit(tx: &Arc<dyn Transaction>) -> i64 {
    tx.commit().await.unwrap();
    tx.dispose().unwrap();
    tx.get_commit_sequence_number()
}

#[derive(Debug, PartialEq)]
enum Change {
    Add(i32, Vec<u8>),
    Update(i32, Vec<u8>),
    Remove(i32),
}

type Rebuild = Vec<(i32, (i64, Vec<u8>))>;

#[derive(Default)]
struct Recorder {
    events: Mutex<Vec<(i64, i64, bool, Change)>>,
    rebuilds: Mutex<Vec<Rebuild>>,
    fail: bool,
}

impl Recorder {
    fn record<'a>(
        &'a self,
        tx: &'a dyn TransactionBase,
        lsn: i64,
        primary: bool,
        change: Change,
    ) -> ApiFuture<'a, ()> {
        Box::pin(async move {
            tokio::task::yield_now().await;
            if lsn != tx.get_commit_sequence_number() {
                return Err(Error::InvalidInput("wrong notification LSN"));
            }
            self.events
                .lock()
                .unwrap()
                .push((tx.get_transaction_id(), lsn, primary, change));
            if self.fail {
                return Err(Error::InvalidInput("rejected notification"));
            }
            Ok(())
        })
    }
}

impl IDictionaryChangeHandler<i32, Vec<u8>> for Recorder {
    fn on_added<'a>(
        &'a self,
        tx: &'a dyn TransactionBase,
        key: i32,
        value: Vec<u8>,
        lsn: i64,
        primary: bool,
    ) -> ApiFuture<'a, ()> {
        self.record(tx, lsn, primary, Change::Add(key, value))
    }
    fn on_updated<'a>(
        &'a self,
        tx: &'a dyn TransactionBase,
        key: i32,
        value: Vec<u8>,
        lsn: i64,
        primary: bool,
    ) -> ApiFuture<'a, ()> {
        self.record(tx, lsn, primary, Change::Update(key, value))
    }
    fn on_removed<'a>(
        &'a self,
        tx: &'a dyn TransactionBase,
        key: i32,
        lsn: i64,
        primary: bool,
    ) -> ApiFuture<'a, ()> {
        self.record(tx, lsn, primary, Change::Remove(key))
    }
    fn on_rebuilt<'a>(&'a self, rows: RebuiltState<'a, i32, Vec<u8>>) -> ApiFuture<'a, ()> {
        Box::pin(async move {
            self.rebuilds
                .lock()
                .unwrap()
                .push(rows.collect::<Result<_>>()?);
            Ok(())
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_notifications_follow_constituents_not_final_write_set_values() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let store = f.store();
    let changes = Arc::new(Recorder::default());
    store.set_dictionary_change_handler(Some(changes.clone()));
    let (tx, writes) = f.begin();
    writes
        .add(1, vec![1], None, Cancellation::default())
        .await
        .unwrap();
    assert!(writes
        .conditional_update(1, vec![2], None, None, Cancellation::default())
        .await
        .unwrap());
    assert!(writes
        .conditional_remove(1, None, None, Cancellation::default())
        .await
        .unwrap());
    assert!(changes.events.lock().unwrap().is_empty());
    let id = tx.get_transaction_id();
    let end = commit(&tx).await;
    assert_eq!(
        *changes.events.lock().unwrap(),
        [
            (id, end, true, Change::Add(1, vec![1])),
            (id, end, true, Change::Update(1, vec![2])),
            (id, end, true, Change::Remove(1)),
        ]
    );
    assert_eq!(store.count(), 0);
    changes.events.lock().unwrap().clear();
    store.set_dictionary_change_handler_mask(Mask::ALL & !Mask::UPDATE);
    let (tx, writes) = f.begin();
    writes
        .add(1, vec![3], None, Cancellation::default())
        .await
        .unwrap();
    assert!(writes
        .conditional_update(1, vec![4], None, None, Cancellation::default())
        .await
        .unwrap());
    let end = commit(&tx).await;
    assert_eq!(
        *changes.events.lock().unwrap(),
        [(tx.get_transaction_id(), end, true, Change::Add(1, vec![3]))]
    );
    let (tx, writes) = f.begin();
    writes
        .add(2, vec![5], None, Cancellation::default())
        .await
        .unwrap();
    tx.abort().unwrap();
    tx.dispose().unwrap();
    store.set_dictionary_change_handler(None);
    let (tx, writes) = f.begin();
    writes
        .add(3, vec![6], None, Cancellation::default())
        .await
        .unwrap();
    commit(&tx).await;
    assert_eq!(changes.events.lock().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callback_error_fails_apply_instead_of_reporting_commit_success() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let changes = Arc::new(Recorder {
        fail: true,
        ..Default::default()
    });
    f.store()
        .set_dictionary_change_handler(Some(changes.clone()));
    let (tx, writes) = f.begin();
    writes
        .add(1, vec![1], None, Cancellation::default())
        .await
        .unwrap();
    assert!(tx.commit().await.is_err());
    assert_eq!(changes.events.lock().unwrap().len(), 1);
    tx.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_set_versions_abort_and_repeated_unlock() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (tx, writes) = f.begin();
    writes
        .add(1, vec![10], None, Cancellation::default())
        .await
        .unwrap();
    let same = f.store().create_or_find_transaction(tx.clone()).unwrap();
    assert_eq!(
        same.conditional_get(&1, None, Cancellation::default())
            .await
            .unwrap(),
        Some((0, vec![10]))
    );
    assert_eq!(
        same.add(1, vec![], None, Cancellation::default())
            .await
            .unwrap_err()
            .native_code(),
        Some(0x80071bd6u32 as i32 as i64)
    );
    assert!(!same
        .conditional_update(1, vec![20], Some(1), None, Cancellation::default())
        .await
        .unwrap());
    assert!(same
        .conditional_update(1, vec![20], Some(0), None, Cancellation::default())
        .await
        .unwrap());
    writes
        .add(2, vec![], None, Cancellation::default())
        .await
        .unwrap();
    assert_eq!(f.store().count(), 0);
    let version = commit(&tx).await;
    assert_eq!(f.store().count(), 2);
    let (tx, writes) = f.begin();
    assert_eq!(
        writes
            .conditional_get(&1, None, Cancellation::default())
            .await
            .unwrap(),
        Some((version, vec![20]))
    );
    assert!(!writes
        .conditional_remove(1, Some(version - 1), None, Cancellation::default())
        .await
        .unwrap());
    assert!(writes
        .conditional_remove(1, Some(version), None, Cancellation::default())
        .await
        .unwrap());
    assert!(!writes
        .contains_key(&1, None, Cancellation::default())
        .await
        .unwrap());
    writes
        .add(1, vec![30], None, Cancellation::default())
        .await
        .unwrap();
    tx.abort().unwrap();
    tx.dispose().unwrap();
    let (tx, reads) = f.begin();
    assert_eq!(
        reads
            .conditional_get(&1, None, Cancellation::default())
            .await
            .unwrap(),
        Some((version, vec![20]))
    );
    assert_eq!(
        reads
            .conditional_get(&2, None, Cancellation::default())
            .await
            .unwrap(),
        Some((version, vec![]))
    );
    tx.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_lock_joins_readers_but_blocks_later_readers_and_writers() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (seed, writes) = f.begin();
    writes
        .add(7, vec![1], None, Cancellation::default())
        .await
        .unwrap();
    let version = commit(&seed).await;
    let instant = Some(Duration::ZERO);
    let (reader, reads) = f.begin();
    assert!(reads
        .contains_key(&7, instant, Cancellation::default())
        .await
        .unwrap());
    let (updater, mut view) = f.begin();
    view.locking_hints = LockingHints::UpdateLock;
    for _ in 0..2 {
        assert_eq!(
            view.conditional_get(&7, instant, Cancellation::default())
                .await
                .unwrap(),
            Some((version, vec![1]))
        );
    }
    assert_eq!(
        view.conditional_update(7, vec![2], Some(version), instant, Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    let (late, mut other) = f.begin();
    for hint in [LockingHints::None, LockingHints::UpdateLock] {
        other.locking_hints = hint;
        assert_eq!(
            other
                .contains_key(&7, instant, Cancellation::default())
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Timeout
        );
    }
    assert_eq!(
        other
            .conditional_remove(7, None, instant, Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    other.read_isolation_level = ReadIsolationLevel::Snapshot;
    assert!(other
        .contains_key(&7, instant, Cancellation::default())
        .await
        .unwrap());
    late.dispose().unwrap();
    assert!(reads
        .contains_key(&7, instant, Cancellation::default())
        .await
        .unwrap());
    reader.dispose().unwrap();
    assert!(view
        .conditional_update(7, vec![2], Some(version), instant, Cancellation::default())
        .await
        .unwrap());
    let updated = commit(&updater).await;
    let (tx, check) = f.begin();
    assert_eq!(
        check
            .conditional_get(&7, instant, Cancellation::default())
            .await
            .unwrap(),
        Some((updated, vec![2]))
    );
    tx.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_upgrade_precedes_new_writer_without_allowing_new_readers_to_barge() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (reader, reads) = f.begin();
    let (updater, mut view) = f.begin();
    for owner in [&reads, &view] {
        assert!(!owner
            .contains_key(&7, None, Cancellation::default())
            .await
            .unwrap());
    }
    let (writer, writes) = f.begin();
    let mut queued = std::pin::pin!(writes.add(7, vec![2], None, Cancellation::default()));
    tokio::select! {
        biased;
        result = &mut queued => panic!("writer granted before readers drained: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    let (late, other) = f.begin();
    assert_eq!(
        other
            .contains_key(&7, Some(Duration::ZERO), Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    assert!(!other
        .contains_key(&8, Some(Duration::ZERO), Cancellation::default())
        .await
        .unwrap());
    late.dispose().unwrap();
    view.locking_hints = LockingHints::UpdateLock;
    assert!(!view
        .contains_key(&7, Some(Duration::ZERO), Cancellation::default())
        .await
        .unwrap());
    let mut upgrade = std::pin::pin!(view.add(7, vec![1], None, Cancellation::default()));
    tokio::select! {
        biased;
        result = &mut upgrade => panic!("upgrade granted before reader drained: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    reader.dispose().unwrap();
    tokio::time::timeout(Duration::from_secs(2), upgrade)
        .await
        .unwrap()
        .unwrap();
    commit(&updater).await;
    let conflict = tokio::time::timeout(Duration::from_secs(2), queued)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(conflict.native_code(), Some(0x80071bd6u32 as i32 as i64));
    writer.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_upgrade_releases_queue_position_but_not_original_grant() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (first, reads) = f.begin();
    let (second, view) = f.begin();
    for owner in [&reads, &view] {
        assert!(!owner
            .contains_key(&7, None, Cancellation::default())
            .await
            .unwrap());
    }
    let error = view
        .add(
            7,
            vec![1],
            Some(Duration::from_millis(10)),
            Cancellation::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Timeout);
    first.dispose().unwrap();

    let (late, other) = f.begin();
    let instant = Some(Duration::ZERO);
    assert!(!other
        .contains_key(&7, instant, Cancellation::default())
        .await
        .unwrap());
    assert_eq!(
        other
            .add(7, vec![2], instant, Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    second.dispose().unwrap();
    other
        .add(7, vec![2], instant, Cancellation::default())
        .await
        .unwrap();
    commit(&late).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abandoning_a_queued_writer_unblocks_compatible_readers() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (reader, reads) = f.begin();
    assert!(!reads
        .contains_key(&7, None, Cancellation::default())
        .await
        .unwrap());
    let (writer, writes) = f.begin();
    let (late, other) = f.begin();
    let mut queued = Box::pin(writes.add(7, vec![1], None, Cancellation::default()));
    let mut blocked = std::pin::pin!(other.contains_key(&7, None, Cancellation::default()));
    tokio::select! {
        biased;
        result = &mut queued => panic!("unexpected writer: {result:?}"),
        result = &mut blocked => panic!("reader bypassed queued writer: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    drop(queued);
    assert!(!tokio::time::timeout(Duration::from_secs(2), blocked)
        .await
        .unwrap()
        .unwrap());
    writer.dispose().unwrap();
    late.dispose().unwrap();
    reader.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeatable_reads_lock_absent_keys_until_disposal() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (reader, view) = f.begin();
    assert!(!view
        .contains_key(&7, None, Cancellation::default())
        .await
        .unwrap());
    let (writer, writes) = f.begin();
    assert_eq!(
        writes
            .add(7, vec![1], Some(Duration::ZERO), Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    let cancel = Cancellation::default();
    let call = writes.add(7, vec![1], None, cancel.clone());
    tokio::pin!(call);
    tokio::select! {
        biased;
        result = &mut call => panic!("unexpected lock admission: {result:?}"),
        _ = tokio::task::yield_now() => cancel.cancel(),
    }
    assert_eq!(call.await.unwrap_err().kind(), ErrorKind::Canceled);
    writes
        .add(8, vec![2], Some(Duration::ZERO), Cancellation::default())
        .await
        .unwrap();
    reader.dispose().unwrap();
    writes
        .add(7, vec![1], Some(Duration::ZERO), Cancellation::default())
        .await
        .unwrap();
    commit(&writer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_waits_for_store_reader_then_rejects_stale_handles() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let old = f.store();
    let (reader, mut view) = f.begin();
    view.read_isolation_level = ReadIsolationLevel::Snapshot;
    assert!(!view
        .contains_key(&9, None, Cancellation::default())
        .await
        .unwrap());
    let root = f.root();
    let tx = root.create_transaction().unwrap();
    let mut remove = root.remove(tx.clone(), NAME.into(), None, Cancellation::default());
    assert!(tokio::time::timeout(Duration::from_millis(20), &mut remove)
        .await
        .is_err());
    reader.dispose().unwrap();
    tokio::time::timeout(Duration::from_secs(2), remove)
        .await
        .unwrap()
        .unwrap();
    commit(&tx).await;
    let tx = root.create_transaction().unwrap();
    assert!(old.create_or_find_transaction(tx.clone()).is_err());
    tx.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_enumeration_merges_write_set_with_inclusive_ordered_ranges() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (seed, writes) = f.begin();
    for k in [8, 2, 6, 4] {
        writes
            .add(k, vec![k as u8], None, Cancellation::default())
            .await
            .unwrap();
    }
    let version = commit(&seed).await;
    let (tx, mut view) = f.begin();
    assert!(view.create_key_enumerator(None, None).await.is_err());
    assert!(view.create_enumerator(None, None).await.is_err());
    view.read_isolation_level = ReadIsolationLevel::Snapshot;
    assert!(view.create_key_enumerator(Some(8), Some(2)).await.is_err());
    view.add(5, vec![5], None, Cancellation::default())
        .await
        .unwrap();
    view.add(0, vec![0], None, Cancellation::default())
        .await
        .unwrap();
    assert!(view
        .conditional_update(4, vec![44], None, None, Cancellation::default())
        .await
        .unwrap());
    assert!(view
        .conditional_remove(6, None, None, Cancellation::default())
        .await
        .unwrap());

    for (first, last, expected) in [
        (None, None, vec![0, 2, 4, 5, 8]),
        (Some(1), Some(7), vec![2, 4, 5]),
        (Some(5), None, vec![5, 8]),
        (None, Some(2), vec![0, 2]),
        (Some(4), Some(4), vec![4]),
        (Some(6), Some(6), vec![]),
    ] {
        let mut cursor = view.create_key_enumerator(first, last).await.unwrap();
        assert!(cursor.current().is_err());
        let mut actual = Vec::new();
        while cursor.move_next().unwrap() {
            actual.push(*cursor.current().unwrap());
        }
        assert_eq!(actual, expected);
        assert!(!cursor.move_next().unwrap());
        assert!(cursor.current().is_err());
    }
    let mut cursor = view.create_enumerator(Some(2), Some(6)).await.unwrap();
    let cancel = Cancellation::default();
    cancel.cancel();
    assert_eq!(
        cursor.move_next(cancel).await.unwrap_err().kind(),
        ErrorKind::Canceled
    );
    for (k, lsn, byte) in [(2, version, 2), (4, 0, 44), (5, 0, 5)] {
        assert!(cursor.move_next(Cancellation::default()).await.unwrap());
        assert_eq!(cursor.current().unwrap(), (&k, (lsn, &vec![byte])));
    }
    assert!(!cursor.move_next(Cancellation::default()).await.unwrap());
    assert!(cursor.current().is_err());
    tx.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn key_cursor_does_not_hold_the_point_read_lock_against_removal() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (reader, mut view) = f.begin();
    view.read_isolation_level = ReadIsolationLevel::Snapshot;
    let mut keys = view.create_key_enumerator(None, None).await.unwrap();
    let root = f.root();
    let remove = root.create_transaction().unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        root.remove(remove.clone(), NAME.into(), None, Cancellation::default()),
    )
    .await
    .unwrap()
    .unwrap();
    commit(&remove).await;
    assert!(keys.move_next().is_err());
    reader.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn enumeration_pins_visibility_at_creation_and_rejects_disposed_transactions() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (seed, writes) = f.begin();
    writes
        .add(1, vec![1], None, Cancellation::default())
        .await
        .unwrap();
    let version = commit(&seed).await;
    let (reader, mut view) = f.begin();
    view.read_isolation_level = ReadIsolationLevel::Snapshot;
    let mut cursor = view.create_enumerator(None, None).await.unwrap();
    let (tx, writes) = f.begin();
    assert!(writes
        .conditional_remove(1, None, None, Cancellation::default())
        .await
        .unwrap());
    writes
        .add(2, vec![2], None, Cancellation::default())
        .await
        .unwrap();
    commit(&tx).await;
    assert!(cursor.move_next(Cancellation::default()).await.unwrap());
    assert_eq!(cursor.current().unwrap(), (&1, (version, &vec![1])));
    assert!(!cursor.move_next(Cancellation::default()).await.unwrap());
    let mut keys = view.create_key_enumerator(None, None).await.unwrap();
    reader.dispose().unwrap();
    assert!(keys.move_next().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_survives_checkpoint_and_secondary_receives_copy_and_redo() {
    let partition = Uuid::new_v4();
    let source = Fixture::primary(partition).await;
    let (tx, writes) = source.begin();
    writes
        .add(0, vec![0], None, Cancellation::default())
        .await
        .unwrap();
    writes
        .add(1, vec![1], None, Cancellation::default())
        .await
        .unwrap();
    let first = commit(&tx).await;
    let (snapshot, mut reads) = source.begin();
    reads.read_isolation_level = ReadIsolationLevel::Snapshot;
    let (duplicate, mut second) = source.begin();
    second.read_isolation_level = ReadIsolationLevel::Snapshot;
    let mut keys = second.create_key_enumerator(None, None).await.unwrap();
    assert_eq!(
        snapshot.get_visibility_sequence_number().await.unwrap(),
        duplicate.get_visibility_sequence_number().await.unwrap()
    );
    assert_eq!(
        reads
            .conditional_get(&1, None, Cancellation::default())
            .await
            .unwrap(),
        Some((first, vec![1]))
    );
    let (delete, writes) = source.begin();
    assert!(writes
        .conditional_remove(0, Some(first), None, Cancellation::default())
        .await
        .unwrap());
    commit(&delete).await;
    let mut last = first;
    for i in 2..=16 {
        let (tx, writes) = source.begin();
        assert!(writes
            .conditional_update(
                1,
                vec![i; 200 * 1024],
                Some(last),
                None,
                Cancellation::default()
            )
            .await
            .unwrap());
        last = commit(&tx).await;
    }
    assert_eq!(
        reads
            .conditional_get(&1, None, Cancellation::default())
            .await
            .unwrap(),
        Some((first, vec![1]))
    );
    duplicate.dispose().unwrap();
    assert!(keys.move_next().is_err());
    let mut cursor = reads.create_enumerator(None, None).await.unwrap();
    assert!(cursor.move_next(Cancellation::default()).await.unwrap());
    assert_eq!(cursor.current().unwrap(), (&0, (first, &vec![0])));
    assert!(cursor.move_next(Cancellation::default()).await.unwrap());
    assert_eq!(cursor.current().unwrap(), (&1, (first, &vec![1])));
    assert!(!cursor.move_next(Cancellation::default()).await.unwrap());
    snapshot.dispose().unwrap();

    // A successful build alone could have replayed the entire log. Check
    // that an actual prior, nonempty provider checkpoint is available.
    let stream = source.store().get_current_state().unwrap().unwrap();
    let mut checkpoint = None;
    while let Some(data) = stream.get_next(Cancellation::default()).await.unwrap() {
        if let [keys, values] = data.segments() {
            assert_eq!(keys.last(), Some(&2));
            assert_eq!(&keys[18..22], &1i32.to_le_bytes());
            assert_eq!(values.len(), 4 + 200 * 1024);
            checkpoint = Some(i64::from_le_bytes(keys[5..13].try_into().unwrap()));
        }
    }
    stream.dispose().unwrap();
    assert!(checkpoint.is_some_and(|lsn| first < lsn && lsn < last));

    let changes = Arc::new(Recorder::default());
    let peer = Fixture::start_with_handler(
        partition,
        2,
        ReplicaRole::IdleSecondary,
        Some(changes.clone()),
    )
    .await;
    let identity = peer.native.identity();
    let mut member = NativeReplicaDescriptor {
        node_id: identity.node_id,
        node_instance: identity.node_instance,
        replica_id: identity.replica_id,
        incarnation: identity.incarnation,
        role: ReplicaRole::IdleSecondary,
        previous_role: ReplicaRole::None,
        up: true,
        ready: true,
        must_catch_up: false,
        address: peer.host.replication_address().unwrap(),
        progress: ReplicationProgress { first: 1, last: 1 },
    };
    source
        .host
        .build(member.clone(), Cancellation::default())
        .await
        .unwrap();
    peer.host
        .change_role(ReplicaRole::ActiveSecondary)
        .await
        .unwrap();
    member.role = ReplicaRole::ActiveSecondary;
    source.configure(vec![member]).await;
    // Volatile recovery reports empty state. Copy itself is not a second
    // rebuild, and only log records after the copied checkpoint notify.
    assert_eq!(*changes.rebuilds.lock().unwrap(), [Vec::new()]);
    {
        let mut events = changes.events.lock().unwrap();
        assert!(events.iter().all(|(_, lsn, primary, change)| !primary
            && *lsn > checkpoint.unwrap()
            && matches!(change, Change::Update(1, _))));
        assert_eq!(events.last().unwrap().1, last);
        events.clear();
    }
    let (read, view) = peer.begin();
    assert_eq!(peer.store().count(), 1);
    assert!(!view
        .contains_key(&0, None, Cancellation::default())
        .await
        .unwrap());
    assert_eq!(
        view.conditional_get(&1, None, Cancellation::default())
            .await
            .unwrap(),
        Some((last, vec![16; 200 * 1024]))
    );
    assert_eq!(
        view.add(2, vec![], None, Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotPrimary
    );
    let (tx, writes) = source.begin();
    assert!(writes
        .conditional_remove(1, Some(last), None, Cancellation::default())
        .await
        .unwrap());
    writes
        .add(2, vec![22], None, Cancellation::default())
        .await
        .unwrap();
    assert!(writes
        .conditional_update(2, vec![23], Some(0), None, Cancellation::default())
        .await
        .unwrap());
    let end = commit(&tx).await;
    let mut keys = view.create_key_enumerator(None, None).await.unwrap();
    assert!(keys.move_next().unwrap());
    assert_eq!(*keys.current().unwrap(), 1);
    assert!(!keys.move_next().unwrap());
    assert!(view
        .contains_key(&1, None, Cancellation::default())
        .await
        .unwrap());
    read.dispose().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (read, view) = peer.begin();
            let current = view
                .conditional_get(&2, None, Cancellation::default())
                .await
                .unwrap();
            if current.is_some() {
                assert_eq!(current, Some((end, vec![23])));
                assert!(!view
                    .contains_key(&1, None, Cancellation::default())
                    .await
                    .unwrap());
                read.dispose().unwrap();
                break;
            }
            read.dispose().unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let id = tx.get_transaction_id();
    assert_eq!(
        *changes.events.lock().unwrap(),
        [
            (id, end, false, Change::Remove(1)),
            (id, end, false, Change::Add(2, vec![22])),
            (id, end, false, Change::Update(2, vec![23])),
        ]
    );
}
