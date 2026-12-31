use fube_data::{extensions::ReplicationEndpointOptions, Settings};
use fube_rap_test_support::{Host, ReplicaSource, ReplicaStart};
use fube_runtime::{
    extensions::{
        NativeIntegrationProvider, NativeReplicaDescriptor, NativeReplicaSetConfiguration,
        NativeRuntimeIntegration, ReplicationProgress,
    },
    ErrorKind, IPrimaryReplicator, IStatefulServiceFactory, IStatefulServiceReplica, OpenMode,
};
use fube_store::{
    BufferSerializer, DictionaryChangeEventMask as Mask, IDictionaryChangeHandler, Int32Serializer,
    LockingHints, ReadIsolationLevel, RebuiltState, StateSerializer, Store, StoreFactory,
    StoreTransaction,
};
use fube_txn::*;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::oneshot;
use uuid::Uuid;

#[path = "support/persistence.rs"]
mod persistence;

const NAME: &str = "fabric:/store";
const TYPE: &str = "IntBufferStore";
const INITIAL: Epoch = Epoch {
    data_loss_number: 1,
    configuration_number: 1 << 32,
};
const SWAP: Epoch = Epoch {
    data_loss_number: 1,
    configuration_number: 2 << 32,
};
type Map = Store<i32, Vec<u8>>;
type Created = Mutex<Option<oneshot::Sender<Opened>>>;

struct Opened {
    owner: Arc<TransactionalReplicator>,
    native: NativeRuntimeIntegration,
    buffers: Arc<CountingBuffers>,
}

#[derive(Default)]
struct CountingBuffers(AtomicUsize);

impl StateSerializer<Vec<u8>> for CountingBuffers {
    fn write(&self, value: &Vec<u8>) -> Result<Vec<u8>> {
        BufferSerializer.write(value)
    }
    fn read(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        BufferSerializer.read(bytes)
    }
}

type Handler = Arc<dyn IDictionaryChangeHandler<i32, Vec<u8>>>;
struct Factory(
    NativeIntegrationProvider,
    Arc<Created>,
    Option<Handler>,
    Option<std::path::PathBuf>,
);
struct Replica(
    NativeRuntimeIntegration,
    Arc<Created>,
    Option<Handler>,
    Option<std::path::PathBuf>,
);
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
            self.3.clone(),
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
            let settings = match &self.3 {
                Some(folder) => TransactionalReplicatorSettings {
                    work_folder: folder.clone(),
                    storage: RuntimeStorage::Ktl(mode),
                    ..Default::default()
                },
                None => {
                    mode.validate_volatile()?;
                    TransactionalReplicatorSettings {
                        work_folder: "store-fixture".into(),
                        ..Default::default()
                    }
                }
            };
            let buffers = Arc::new(CountingBuffers::default());
            let factory =
                StoreFactory::new(TYPE.into(), Arc::new(Int32Serializer), buffers.clone());
            let factory: Arc<dyn IStateProvider2Factory> = match &self.2 {
                Some(handler) => Arc::new(ObservedFactory(factory, handler.clone())),
                None => Arc::new(factory),
            };
            let owner = TransactionalReplicator::create(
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
                settings,
            )?;
            let control = owner.into_service_replicator();
            self.1
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(Opened {
                    owner,
                    native: self.0.clone(),
                    buffers,
                })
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
    owner: Arc<TransactionalReplicator>,
    native: NativeRuntimeIntegration,
    buffers: Arc<CountingBuffers>,
}

impl Fixture {
    async fn start(partition: Uuid, id: i64, role: ReplicaRole) -> Self {
        Self::start_at_epoch(partition, id, role, INITIAL, None).await
    }
    async fn start_at_epoch(
        partition: Uuid,
        id: i64,
        role: ReplicaRole,
        epoch: Epoch,
        handler: Option<Handler>,
    ) -> Self {
        Self::start_with_settings(
            partition,
            id,
            role,
            epoch,
            handler,
            ReplicaStart::Volatile,
            None,
        )
        .await
    }
    async fn start_with_settings(
        partition: Uuid,
        id: i64,
        role: ReplicaRole,
        epoch: Epoch,
        handler: Option<Handler>,
        start: ReplicaStart,
        folder: Option<std::path::PathBuf>,
    ) -> Self {
        let (send, recv) = oneshot::channel();
        let source = ReplicaSource {
            replica_id: id,
            native_incarnation: id + 10 + i64::from(start == ReplicaStart::Reopen),
            node_id: [id as u8; 16],
            node_instance: 1,
        };
        let (host, opened) =
            Host::start_replica(partition, source, role, epoch, start, move |native| {
                Box::new(Factory(
                    native,
                    Arc::new(Mutex::new(Some(send))),
                    handler,
                    folder,
                ))
            })
            .await;
        opened.unwrap();
        let Opened {
            owner,
            native,
            buffers,
        } = recv.await.unwrap();
        Self {
            host,
            owner,
            native,
            buffers,
        }
    }
    fn root(&self) -> Arc<dyn ITransactionalReplicator> {
        self.owner.clone()
    }
    fn descriptor(&self, role: ReplicaRole) -> NativeReplicaDescriptor {
        let identity = self.native.identity();
        let progress = if role == ReplicaRole::IdleSecondary {
            ReplicationProgress::EMPTY
        } else {
            let control = self.owner.replicator();
            ReplicationProgress {
                first: control.get_catch_up_capability().unwrap(),
                last: control.get_current_progress().unwrap(),
            }
        };
        NativeReplicaDescriptor {
            node_id: identity.node_id,
            node_instance: identity.node_instance,
            replica_id: identity.replica_id,
            incarnation: identity.incarnation,
            role,
            previous_role: ReplicaRole::None,
            up: true,
            ready: true,
            must_catch_up: role == ReplicaRole::Primary,
            address: self.host.replication_address().unwrap(),
            progress,
        }
    }
    async fn build(&self, peer: &Self) {
        self.host
            .build(
                peer.descriptor(ReplicaRole::IdleSecondary),
                Cancellation::default(),
            )
            .await
            .unwrap();
        peer.host
            .change_role(ReplicaRole::ActiveSecondary)
            .await
            .unwrap();
    }
    async fn configure(&self, epoch: Epoch, peers: &[&Self]) {
        self.host.configure(membership(epoch, peers)).await.unwrap();
    }
    async fn change_membership(&self, epoch: Epoch, before: &[&Self], after: &[&Self]) -> Epoch {
        let next = Epoch {
            configuration_number: epoch.configuration_number + 1,
            ..epoch
        };
        let current = membership(next, after);
        self.host
            .catch_up(current.clone(), membership(epoch, before))
            .await
            .unwrap();
        self.host.configure(current).await.unwrap();
        next
    }
    async fn primary(partition: Uuid) -> Self {
        let fixture = Self::start(partition, 1, ReplicaRole::Primary).await;
        fixture.configure(INITIAL, &[]).await;
        fixture.add_store().await;
        fixture
    }
    async fn add_store(&self) {
        let root = self.root();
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
    }
    fn store(&self) -> Arc<Map> {
        Map::get(self.root().as_ref(), NAME).unwrap()
    }
    fn begin(&self) -> (Arc<Transaction>, StoreTransaction<i32, Vec<u8>>) {
        let tx = self.root().create_transaction().unwrap();
        let bound = self.store().create_or_find_transaction(tx.clone()).unwrap();
        (tx, bound)
    }
}

fn membership(epoch: Epoch, peers: &[&Fixture]) -> NativeReplicaSetConfiguration {
    configuration(
        epoch,
        peers
            .iter()
            .map(|p| p.descriptor(ReplicaRole::ActiveSecondary))
            .collect(),
    )
}

fn configuration(
    epoch: Epoch,
    replicas: Vec<NativeReplicaDescriptor>,
) -> NativeReplicaSetConfiguration {
    NativeReplicaSetConfiguration {
        epoch,
        write_quorum: 1 + replicas.len().div_ceil(2),
        replicas,
        local_member: true,
    }
}

async fn commit(tx: &Arc<Transaction>) -> i64 {
    tx.commit().await.unwrap();
    tx.dispose().unwrap();
    tx.get_commit_sequence_number()
}

#[derive(Default)]
struct Receipts {
    current: BTreeMap<i32, u8>,
    commits: BTreeMap<u8, i64>,
}
const PAYLOAD: usize = 200 * 1024;
const KEYS: u8 = 6;

async fn write_batch(
    primary: &Fixture,
    receipts: &mut Receipts,
    markers: std::ops::RangeInclusive<u8>,
) {
    for marker in markers {
        let key = i32::from(marker % KEYS);
        let (tx, view) = primary.begin();
        let value = vec![marker; PAYLOAD];
        if let Some(previous) = receipts.current.get(&key) {
            let version = receipts.commits[previous];
            assert!(view
                .conditional_update(key, value, Some(version), None, Cancellation::default())
                .await
                .unwrap());
        } else {
            view.add(key, value, None, Cancellation::default())
                .await
                .unwrap();
        }
        let end = tokio::time::timeout(Duration::from_secs(10), commit(&tx))
            .await
            .expect("TStore pressure commit stalled");
        assert!(receipts
            .commits
            .last_key_value()
            .is_none_or(|(&m, &lsn)| marker > m && end > lsn));
        receipts.commits.insert(marker, end);
        receipts.current.insert(key, marker);
    }
}

async fn verify_checkpoint(replica: &Fixture, receipts: &Receipts, after: u8) {
    let stream = replica.store().get_current_state().unwrap().unwrap();
    let mut expected = receipts.current.keys();
    while let Some(data) = stream.get_next(Cancellation::default()).await.unwrap() {
        let [keys, values] = data.segments() else {
            continue;
        };
        // Protocol 2: 18 bytes of metadata per Int32 key, plus one
        // trailing Data tag. BufferSerializer includes a four-byte length.
        let keys = keys.strip_suffix(&[2]).expect("checkpoint data tag");
        let (values, extra_values) = values.as_chunks::<{ PAYLOAD + 4 }>();
        let (keys, extra_keys) = keys.as_chunks::<{ 18 + 4 }>();
        assert!(extra_keys.is_empty() && extra_values.is_empty());
        assert_eq!(keys.len(), values.len());
        for (record, bytes) in keys.iter().zip(values) {
            let &key = expected.next().expect("extra checkpoint key");
            assert_eq!(Int32Serializer.read(&record[18..]).unwrap(), key);
            let version = i64::from_le_bytes(record[5..13].try_into().unwrap());
            let value = BufferSerializer.read(bytes).unwrap();
            assert!(value[0] > after);
            assert_eq!(version, receipts.commits[&value[0]]);
            assert_eq!(i32::from(value[0] % KEYS), key);
            assert!(value.iter().all(|&b| b == value[0]));
        }
    }
    stream.dispose().unwrap();
    assert!(expected.next().is_none(), "checkpoint missing live keys");
}

async fn verify_replicas<const N: usize>(
    replicas: [&Fixture; N],
    epoch: Epoch,
    receipts: &Receipts,
) -> i64 {
    let last = *receipts.commits.values().next_back().unwrap();
    let primary = replicas[0].root();
    let tail = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let tail = primary.get_last_committed_sequence_number().unwrap();
            let mut visible = primary.get_last_stable_sequence_number().unwrap() >= last;
            for replica in replicas {
                let root = replica.root();
                // UpdateEpoch can share the old tail LSN. A surviving secondary
                // may still be waiting for the first new-epoch operation.
                if !visible
                    || !root.get_is_readable()
                    || root.get_last_committed_sequence_number().unwrap() != tail
                    || root.get_current_epoch().unwrap() != epoch
                {
                    visible = false;
                    break;
                }
                // A replicated tail alone does not establish provider visibility.
                let version = root.register().await.unwrap();
                root.unregister(version).unwrap();
                visible = version >= last;
            }
            if visible {
                break tail;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("replicas did not converge");
    for (index, replica) in replicas.iter().enumerate() {
        let root = replica.root();
        assert_eq!(
            root.get_role(),
            if index == 0 {
                ReplicaRole::Primary
            } else {
                ReplicaRole::ActiveSecondary
            }
        );
        assert_eq!(root.get_current_epoch().unwrap(), epoch);
        assert_eq!(replica.store().count(), receipts.current.len());
        let (tx, view) = replica.begin();
        view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
        let mut cursor = view.create_enumerator(None, None).await.unwrap();
        for (key, &marker) in &receipts.current {
            assert!(cursor.move_next(Cancellation::default()).await.unwrap());
            let (observed_key, (lsn, bytes)) = cursor.current().unwrap();
            assert_eq!((observed_key, lsn), (key, receipts.commits[&marker]));
            assert_eq!(bytes.len(), PAYLOAD);
            assert!(bytes.iter().all(|&b| b == marker));
        }
        assert!(!cursor.move_next(Cancellation::default()).await.unwrap());
        tx.dispose().unwrap();
    }
    tail
}

async fn swap_primary(
    original: &Fixture,
    target: &Fixture,
    third: &Fixture,
    initial: Epoch,
    before: i64,
    receipts: &Receipts,
) {
    use ReplicaRole::{ActiveSecondary, Primary};
    let (reader, secondary_view) = target.begin();
    secondary_view.set_read_isolation_level(ReadIsolationLevel::ReadRepeatable);
    let denied = secondary_view
        .contains_key(&1, None, Cancellation::default())
        .await
        .unwrap_err();
    assert_eq!(denied.native_result_code() as u32, 0x80071c7c);
    secondary_view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
    assert!(secondary_view
        .contains_key(&1, None, Cancellation::default())
        .await
        .unwrap());
    let peer = third.descriptor(ActiveSecondary);
    let old = original.descriptor(Primary);
    original
        .host
        .swap_primary(
            ActiveSecondary,
            configuration(SWAP, vec![target.descriptor(Primary), peer.clone()]),
            membership(initial, &[target, third]),
        )
        .await
        .expect("demote original primary");
    third
        .host
        .change_epoch(SWAP)
        .await
        .expect("advance remaining secondary");
    target
        .host
        .swap_primary(
            Primary,
            membership(SWAP, &[original, third]),
            configuration(initial, vec![old, peer]),
        )
        .await
        .expect("promote caught-up secondary");
    target.configure(SWAP, &[original, third]).await;
    // ChangeRole does not release the old snapshot or turn it into a primary transaction.
    assert!(secondary_view
        .contains_key(&1, None, Cancellation::default())
        .await
        .unwrap());
    let rebound = target
        .store()
        .create_or_find_transaction(reader.clone())
        .unwrap();
    assert_eq!(rebound.read_isolation_level(), ReadIsolationLevel::Snapshot);
    assert!(rebound
        .add(99, vec![1], None, Cancellation::default())
        .await
        .is_err());
    reader.dispose().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while target.root().get_last_stable_sequence_number().unwrap() <= before {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("promotion did not establish without application writes");
    verify_replicas([target, original, third], SWAP, receipts).await;
    let (tx, view) = original.begin();
    assert_eq!(
        view.add(99, vec![99], None, Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotPrimary
    );
    tx.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_replicas_reclaim_across_primary_swap_and_replacement_copy() {
    use ReplicaRole::IdleSecondary;
    let partition = Uuid::new_v4();
    let original = Fixture::primary(partition).await;
    let target = Fixture::start(partition, 2, IdleSecondary).await;
    let third = Fixture::start(partition, 3, IdleSecondary).await;
    original.build(&target).await;
    original.build(&third).await;
    let initial = original
        .change_membership(INITIAL, &[], &[&target, &third])
        .await;

    // Each batch alone exceeds the default 8 MiB log on all three replicas.
    let mut receipts = Receipts::default();
    write_batch(&original, &mut receipts, 1..=42).await;
    let before = verify_replicas([&original, &target, &third], INITIAL, &receipts).await;
    for replica in [&original, &target, &third] {
        verify_checkpoint(replica, &receipts, 0).await;
    }
    swap_primary(&original, &target, &third, initial, before, &receipts).await;

    write_batch(&target, &mut receipts, 43..=84).await;
    verify_replicas([&target, &original, &third], SWAP, &receipts).await;
    for replica in [&target, &original, &third] {
        verify_checkpoint(replica, &receipts, 42).await;
    }
    let reduced = target
        .change_membership(SWAP, &[&original, &third], &[&original])
        .await;
    drop(third);
    let changes = Arc::new(Recorder::default());
    let replacement =
        Fixture::start_at_epoch(partition, 4, IdleSecondary, reduced, Some(changes.clone())).await;
    target.build(&replacement).await;
    target
        .change_membership(reduced, &[&original], &[&original, &replacement])
        .await;
    verify_replicas([&target, &original, &replacement], SWAP, &receipts).await;
    assert_eq!(*changes.rebuilds.lock().unwrap(), [Vec::new()]);
    assert!(changes
        .events
        .lock()
        .unwrap()
        .iter()
        .all(|(_, _, primary, change)| !primary && matches!(change, Change::Update(..))));
    write_batch(&target, &mut receipts, 85..=85).await;
    verify_replicas([&target, &original, &replacement], SWAP, &receipts).await;
    let events = changes.events.lock().unwrap();
    let (_, lsn, primary, change) = events.last().expect("replacement missed live replication");
    assert!(!primary);
    assert_eq!(*lsn, receipts.commits[&85]);
    assert!(
        matches!(change, Change::Update(1, value) if value.len() == PAYLOAD && value.iter().all(|&b| b == 85))
    );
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
    clears: Mutex<Vec<i64>>,
    rebuilds: Mutex<Vec<Rebuild>>,
    store: std::sync::Weak<Map>,
    counts: Mutex<Vec<usize>>,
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
            if let Some(store) = self.store.upgrade() {
                self.counts.lock().unwrap().push(store.count());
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
    fn on_cleared(&self, lsn: i64) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            if let Some(store) = self.store.upgrade() {
                self.counts.lock().unwrap().push(store.count());
            }
            self.clears.lock().unwrap().push(lsn);
            Ok(())
        })
    }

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
async fn clear_drains_readers_and_replicates_one_masked_notification_even_when_empty() {
    let partition = Uuid::new_v4();
    let source = Fixture::primary(partition).await;
    let (tx, writes) = source.begin();
    for key in 1..=3 {
        writes
            .add(key, vec![1], None, Cancellation::default())
            .await
            .unwrap();
    }
    let seed = commit(&tx).await;
    let peer = Fixture::start(partition, 2, ReplicaRole::IdleSecondary).await;
    source.build(&peer).await;
    source.configure(INITIAL, &[&peer]).await;
    let store = source.store();
    let replica = peer.store();
    let primary = Arc::new(Recorder {
        store: Arc::downgrade(&store),
        ..Default::default()
    });
    let secondary = Arc::new(Recorder {
        store: Arc::downgrade(&replica),
        ..Default::default()
    });
    store.set_dictionary_change_handler(Some(primary.clone()));
    replica.set_dictionary_change_handler(Some(secondary.clone()));
    assert_eq!(replica.count(), 3);
    assert_eq!(
        replica
            .clear(None, Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotPrimary
    );

    let (read, view) = source.begin();
    assert!(view
        .contains_key(&1, None, Cancellation::default())
        .await
        .unwrap());
    assert_eq!(
        store
            .clear(Some(Duration::ZERO), Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    let cancel = Cancellation::default();
    let token = cancel.clone();
    let pending = store.clear(None, token);
    tokio::pin!(pending);
    let queued = async {
        loop {
            let (later, read) = source.begin();
            let result = read
                .contains_key(&2, Some(Duration::ZERO), Cancellation::default())
                .await;
            later.dispose().unwrap();
            match result {
                Err(error) if error.kind() == ErrorKind::Timeout => break,
                Ok(true) => tokio::task::yield_now().await,
                other => panic!("unexpected later read: {other:?}"),
            }
        }
    };
    tokio::select! {
        result = &mut pending => panic!("reader must exclude Clear: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(5), queued) => {
            result.expect("Clear did not block later readers");
            cancel.cancel();
        }
    }
    assert_eq!(pending.await.unwrap_err().kind(), ErrorKind::Canceled);
    assert_eq!(store.count(), 3);
    assert!(primary.clears.lock().unwrap().is_empty());
    read.dispose().unwrap();
    store.clear(None, Cancellation::default()).await.unwrap();
    let lsn = primary.clears.lock().unwrap()[0];
    assert!(lsn > seed);
    store.set_dictionary_change_handler_mask(Mask::REMOVE);
    store.clear(None, Cancellation::default()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while secondary.clears.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(*primary.clears.lock().unwrap(), [lsn]);
    assert_eq!(secondary.clears.lock().unwrap()[0], lsn);
    assert!(secondary.clears.lock().unwrap()[1] > lsn);
    assert_eq!(*primary.counts.lock().unwrap(), [0]);
    assert_eq!(*secondary.counts.lock().unwrap(), [0, 0]);
    assert!(
        primary.events.lock().unwrap().is_empty() && secondary.events.lock().unwrap().is_empty()
    );
    let (tx, writes) = source.begin();
    writes
        .add(1, vec![2], None, Cancellation::default())
        .await
        .unwrap();
    commit(&tx).await;
    assert_eq!(store.count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_notifications_follow_constituents_not_final_write_set_values() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let store = f.store();
    let changes = Arc::new(Recorder {
        store: Arc::downgrade(&store),
        ..Default::default()
    });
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
    assert_eq!(*changes.counts.lock().unwrap(), [1, 1, 0]);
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
async fn supplied_transaction_releases_store_locks_without_a_replica_owner_lookup() {
    let issuer = Fixture::primary(Uuid::new_v4()).await;
    let target = Fixture::primary(Uuid::new_v4()).await;
    let tx = issuer.root().create_transaction().unwrap();
    let reader = target
        .store()
        .create_or_find_transaction(tx.clone())
        .unwrap();
    assert!(!reader
        .contains_key(&1, None, Cancellation::default())
        .await
        .unwrap());

    let (writer, view) = target.begin();
    let immediate = Some(Duration::ZERO);
    assert_eq!(
        view.add(1, vec![1], immediate, Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    tx.dispose().unwrap();
    view.add(1, vec![1], immediate, Cancellation::default())
        .await
        .unwrap();
    commit(&writer).await;
    assert_eq!(target.store().count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_close_wakes_blocked_writes_and_drains_existing_readers() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (reader, view) = f.begin();
    assert!(!view
        .contains_key(&1, None, Cancellation::default())
        .await
        .unwrap());
    let (writer, writes) = f.begin();
    let mut pending = std::pin::pin!(writes.add(1, vec![1], None, Cancellation::default()));
    tokio::select! {
        biased;
        result = &mut pending => panic!("write did not wait for reader: {result:?}"),
        _ = std::future::ready(()) => {}
    }

    let mut closing = tokio::task::spawn_blocking(move || drop(f.host));
    let result = tokio::time::timeout(Duration::from_secs(3), pending).await;
    writer.dispose().unwrap();
    let drained = tokio::time::timeout(Duration::from_millis(30), &mut closing).await;
    reader.dispose().unwrap();
    assert!(drained.is_err(), "Close did not wait for the reader");
    tokio::time::timeout(Duration::from_secs(3), closing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.unwrap().unwrap_err().kind(), ErrorKind::ObjectClosed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_bindings_share_properties_and_close_only_the_original_session() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let store = f.store();
    let (tx, first) = f.begin();
    first.set_read_isolation_level(ReadIsolationLevel::Snapshot);
    first.set_locking_hints(LockingHints::UpdateLock);
    let same = store.create_or_find_transaction(tx.clone()).unwrap();
    assert_eq!(same.read_isolation_level(), ReadIsolationLevel::Snapshot);
    assert_eq!(same.locking_hints(), LockingHints::UpdateLock);
    same.set_read_isolation_level(ReadIsolationLevel::ReadRepeatable);
    assert!(!first
        .contains_key(&7, None, Cancellation::default())
        .await
        .unwrap());
    let (reader, other) = f.begin();
    let immediate = Some(Duration::ZERO);
    assert_eq!(
        other
            .contains_key(&7, immediate, Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    same.close().unwrap();
    assert!(first
        .contains_key(&7, immediate, Cancellation::default())
        .await
        .is_err());
    assert!(!other
        .contains_key(&7, immediate, Cancellation::default())
        .await
        .unwrap());
    reader.dispose().unwrap();

    let fresh = store.create_or_find_transaction(tx.clone()).unwrap();
    assert_eq!(fresh.locking_hints(), LockingHints::None);
    first.close().unwrap();
    fresh
        .add(7, vec![7], immediate, Cancellation::default())
        .await
        .unwrap();
    assert!(fresh.close().is_err());
    commit(&tx).await;
    fresh.close().unwrap();
    assert_eq!(store.count(), 1);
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
    let (updater, view) = f.begin();
    view.set_locking_hints(LockingHints::UpdateLock);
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
    let (late, other) = f.begin();
    for hint in [LockingHints::None, LockingHints::UpdateLock] {
        other.set_locking_hints(hint);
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
    other.set_read_isolation_level(ReadIsolationLevel::Snapshot);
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
async fn read_past_skips_only_a_contended_key_and_retains_successful_grants() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (seed, writes) = f.begin();
    for key in [1, 2] {
        writes
            .add(key, vec![key as u8], None, Cancellation::default())
            .await
            .unwrap();
    }
    commit(&seed).await;
    let instant = Some(Duration::ZERO);
    let (writer, writes) = f.begin();
    writes
        .conditional_update(1, vec![9], None, instant, Cancellation::default())
        .await
        .unwrap();
    let (reader, reads) = f.begin();
    for hint in [LockingHints::ReadPast, LockingHints::ReadPastUpdateLock] {
        reads.set_locking_hints(hint);
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(1),
                reads.conditional_get(&1, None, Cancellation::default())
            )
            .await
            .expect("ReadPast waited for the writer")
            .unwrap(),
            None
        );
        assert!(!reads
            .contains_key(&1, instant, Cancellation::default())
            .await
            .unwrap());
        assert_eq!(
            reads
                .conditional_remove(1, None, instant, Cancellation::default())
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Timeout
        );
    }
    assert!(reads
        .contains_key(&2, instant, Cancellation::default())
        .await
        .unwrap());
    let (late, other) = f.begin();
    other.set_locking_hints(LockingHints::ReadPast);
    assert!(!other
        .contains_key(&2, instant, Cancellation::default())
        .await
        .unwrap());
    late.dispose().unwrap();
    reads.set_read_isolation_level(ReadIsolationLevel::Snapshot);
    assert_eq!(
        reads
            .conditional_get(&1, instant, Cancellation::default())
            .await
            .unwrap()
            .unwrap()
            .1,
        [1]
    );
    commit(&writer).await;
    reads.set_read_isolation_level(ReadIsolationLevel::ReadRepeatable);
    assert_eq!(
        reads
            .conditional_get(&1, instant, Cancellation::default())
            .await
            .unwrap()
            .unwrap()
            .1,
        [9]
    );
    reader.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_lock_bypasses_key_grants_but_not_store_removal_or_get_or_add_update() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let instant = Some(Duration::ZERO);
    let (seed, writes) = f.begin();
    writes
        .add(7, vec![7], None, Cancellation::default())
        .await
        .unwrap();
    commit(&seed).await;
    let (holder, locks) = f.begin();
    locks.set_locking_hints(LockingHints::UpdateLock);
    assert!(locks
        .contains_key(&7, instant, Cancellation::default())
        .await
        .unwrap());
    let (writer, view) = f.begin();
    view.set_locking_hints(LockingHints::NoLock);
    assert!(view
        .contains_key(&7, instant, Cancellation::default())
        .await
        .unwrap());
    let error = view
        .get_or_add(7, |_| panic!("hit"), instant, Cancellation::default())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Timeout);
    assert!(view
        .conditional_update(7, vec![8], None, instant, Cancellation::default())
        .await
        .unwrap());
    holder.dispose().unwrap();
    let (reader, read) = f.begin();
    assert_eq!(
        read.conditional_get(&7, instant, Cancellation::default())
            .await
            .unwrap()
            .unwrap()
            .1,
        [7]
    );
    reader.dispose().unwrap();
    commit(&writer).await;

    let remove = f.root().create_transaction().unwrap();
    f.store()
        .prepare_for_remove(remove.clone(), Cancellation::default())
        .await
        .unwrap();
    let (reader, read) = f.begin();
    for hint in [LockingHints::NoLock, LockingHints::ReadPast] {
        read.set_locking_hints(hint);
        assert_eq!(
            read.contains_key(&7, instant, Cancellation::default())
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Timeout
        );
    }
    remove.dispose().unwrap();
    reader.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_upgrade_precedes_new_writer_without_allowing_new_readers_to_barge() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (reader, reads) = f.begin();
    let (updater, view) = f.begin();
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
    view.set_locking_hints(LockingHints::UpdateLock);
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
async fn contains_key_does_not_load_pending_or_committed_values() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let reads = || f.buffers.0.load(Ordering::Relaxed);
    let (tx, view) = f.begin();
    view.add(7, vec![7], None, Cancellation::default())
        .await
        .unwrap();
    let before = reads();
    assert!(view
        .contains_key(&7, None, Cancellation::default())
        .await
        .unwrap());
    assert_eq!(reads(), before);
    commit(&tx).await;

    let (tx, view) = f.begin();
    let before = reads();
    for level in [
        ReadIsolationLevel::ReadRepeatable,
        ReadIsolationLevel::Snapshot,
    ] {
        view.set_read_isolation_level(level);
        assert!(view
            .contains_key(&7, None, Cancellation::default())
            .await
            .unwrap());
    }
    assert_eq!(reads(), before);
    assert!(view
        .conditional_get(&7, None, Cancellation::default())
        .await
        .unwrap()
        .is_some());
    assert_eq!(reads(), before + 1);
    tx.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_reacquires_the_store_lock_even_for_its_own_reader() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let root = f.root();
    let (reader, view) = f.begin();
    assert!(!view
        .contains_key(&7, None, Cancellation::default())
        .await
        .unwrap());
    let started = tokio::time::Instant::now();
    let error = tokio::time::timeout(
        Duration::from_secs(3),
        root.remove(reader.clone(), NAME.into(), None, Cancellation::default()),
    )
    .await
    .expect("PrepareForRemove did not honor its one-second lock timeout")
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Timeout);
    assert!(started.elapsed() >= Duration::from_secs(1));
    reader.dispose().unwrap();
    let retry = root.create_transaction().unwrap();
    root.remove(retry.clone(), NAME.into(), None, Cancellation::default())
        .await
        .unwrap();
    commit(&retry).await;
    assert!(root.get(NAME).is_err());
}

#[tokio::test]
async fn key_wait_gets_a_fresh_timeout_after_waiting_for_the_prime_lock() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let store = f.store();
    let (reader, read) = f.begin();
    assert!(!read
        .contains_key(&7, None, Cancellation::default())
        .await
        .unwrap());
    let removal = f.root().create_transaction().unwrap();
    let (writer, write) = f.begin();
    tokio::time::pause();
    let mut remove = store.prepare_for_remove(removal.clone(), Cancellation::default());
    let mut update = std::pin::pin!(write.conditional_remove(
        7,
        None,
        Some(Duration::from_millis(100)),
        Cancellation::default()
    ));
    tokio::select! {
        biased;
        result = &mut remove => panic!("removal bypassed reader: {result:?}"),
        result = &mut update => panic!("writer bypassed removal: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    tokio::time::advance(Duration::from_millis(60)).await;
    drop(remove);
    removal.dispose().unwrap();
    tokio::select! {
        biased;
        result = &mut update => panic!("writer bypassed key lock: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    tokio::time::advance(Duration::from_millis(60)).await;
    reader.dispose().unwrap();
    assert!(!update.await.unwrap());
    writer.dispose().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_waits_for_store_reader_then_rejects_stale_handles() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let old = f.store();
    let (reader, view) = f.begin();
    view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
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
    // An existing prime reader can continue, but a new one must not
    // overtake the queued exclusive removal, even on a different key.
    assert!(!view
        .contains_key(&10, Some(Duration::ZERO), Cancellation::default())
        .await
        .unwrap());
    let (late, another) = f.begin();
    assert_eq!(
        another
            .contains_key(&11, Some(Duration::ZERO), Cancellation::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    late.dispose().unwrap();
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
async fn filtered_enumeration_fetches_only_selected_values() {
    let f = Fixture::primary(Uuid::new_v4()).await;
    let (tx, view) = f.begin();
    for k in 0..4 {
        view.add(k, vec![k as u8], None, Cancellation::default())
            .await
            .unwrap();
    }
    commit(&tx).await;
    let (tx, view) = f.begin();
    view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
    let reads = || f.buffers.0.load(Ordering::Relaxed);
    let before = reads();
    let mut rows = view.create_enumerator(None, None).await.unwrap();
    let mut selected = Vec::new();
    while rows
        .move_next_filtered(Cancellation::default(), |k| k % 2 == 1)
        .await
        .unwrap()
    {
        selected.push(*rows.current().unwrap().0);
    }
    assert_eq!(selected, [1, 3]);
    assert_eq!(reads(), before + 2);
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
    let (tx, view) = f.begin();
    assert!(view.create_key_enumerator(None, None).await.is_err());
    assert!(view.create_enumerator(None, None).await.is_err());
    view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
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
    let (reader, view) = f.begin();
    view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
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
    writes
        .add(3, vec![3], None, Cancellation::default())
        .await
        .unwrap();
    let version = commit(&seed).await;
    let (reader, view) = f.begin();
    view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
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
    assert!(writes
        .conditional_update(3, vec![33], Some(version), None, Cancellation::default())
        .await
        .unwrap());
    commit(&tx).await;
    // A dictionary point lookup may change the shared read settings
    // between creating the snapshot cursor and advancing it.
    let alias = f
        .store()
        .create_or_find_transaction(reader.clone())
        .unwrap();
    alias.set_read_isolation_level(ReadIsolationLevel::ReadRepeatable);
    assert_eq!(
        alias
            .conditional_get(&3, None, Cancellation::default())
            .await
            .unwrap(),
        Some((tx.get_commit_sequence_number(), vec![33]))
    );
    assert!(cursor.move_next(Cancellation::default()).await.unwrap());
    assert_eq!(cursor.current().unwrap(), (&1, (version, &vec![1])));
    assert!(cursor.move_next(Cancellation::default()).await.unwrap());
    assert_eq!(cursor.current().unwrap(), (&3, (version, &vec![3])));
    assert!(!cursor.move_next(Cancellation::default()).await.unwrap());
    assert_eq!(
        view.read_isolation_level(),
        ReadIsolationLevel::ReadRepeatable
    );
    view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
    let mut keys = view.create_key_enumerator(None, None).await.unwrap();
    reader.dispose().unwrap();
    assert!(keys.move_next().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn volatile_copy_pins_the_prepare_generation_before_perform_or_complete() {
    async fn rows(stream: Arc<dyn IOperationDataStream>) -> Vec<(i32, i64, u8)> {
        let mut result = Vec::new();
        while let Some(frame) = stream.get_next(Cancellation::default()).await.unwrap() {
            if let [keys, values] = frame.segments() {
                let (keys, extra) = keys.strip_suffix(&[2]).unwrap().as_chunks::<22>();
                assert!(extra.is_empty());
                let (values, extra) = values.as_chunks::<5>();
                assert!(extra.is_empty());
                assert_eq!(keys.len(), values.len());
                for (key, value) in keys.iter().zip(values) {
                    result.push((
                        Int32Serializer.read(&key[18..]).unwrap(),
                        i64::from_le_bytes(key[5..13].try_into().unwrap()),
                        BufferSerializer.read(value).unwrap()[0],
                    ));
                }
            }
        }
        stream.dispose().unwrap();
        result
    }

    let f = Fixture::primary(Uuid::new_v4()).await;
    let store = f.store();
    let capture = || store.get_current_state().unwrap().unwrap();
    let (tx, writes) = f.begin();
    for key in [2, 1] {
        writes
            .add(key, vec![key as u8], None, Cancellation::default())
            .await
            .unwrap();
    }
    let first = commit(&tx).await;
    let empty = capture();
    store.prepare_checkpoint(first).unwrap();
    let prepared = capture();
    let (tx, writes) = f.begin();
    assert!(writes
        .conditional_update(1, vec![9], None, None, Cancellation::default())
        .await
        .unwrap());
    assert!(writes
        .conditional_remove(2, None, None, Cancellation::default())
        .await
        .unwrap());
    let second = commit(&tx).await;
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    let performed = capture();
    assert!(store.prepare_checkpoint(second).is_err());
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store.prepare_checkpoint(second).unwrap();
    let updated = capture();
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert!(store
        .complete_checkpoint(Cancellation::default())
        .await
        .is_err());

    assert!(rows(empty).await.is_empty());
    for stream in [prepared, performed] {
        assert_eq!(rows(stream).await, [(1, first, 1), (2, first, 2)]);
    }
    for stream in [updated, capture()] {
        assert_eq!(rows(stream).await, [(1, second, 9)]);
    }
    let (tx, writes) = f.begin();
    writes
        .add(3, vec![3], None, Cancellation::default())
        .await
        .unwrap();
    let third = commit(&tx).await;
    store.prepare_checkpoint(third).unwrap();
    store.clear(None, Cancellation::default()).await.unwrap();
    store
        .perform_checkpoint(Cancellation::default())
        .await
        .unwrap();
    store
        .complete_checkpoint(Cancellation::default())
        .await
        .unwrap();
    assert_eq!(store.count(), 0);
    let prior = capture();
    store
        .prepare_checkpoint(f.owner.get_last_committed_sequence_number().unwrap())
        .unwrap();
    assert!(rows(capture()).await.is_empty());
    assert_eq!(rows(prior).await, [(1, second, 9), (3, third, 3)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_provider_replaces_its_copy_image_and_fences_an_aborted_transfer() {
    let partition = Uuid::new_v4();
    let source = Fixture::primary(partition).await;
    let mut receipts = Receipts::default();
    write_batch(&source, &mut receipts, 1..=16).await;
    let stream = source.store().get_current_state().unwrap().unwrap();
    let mut frames = Vec::new();
    while let Some(frame) = stream.get_next(Cancellation::default()).await.unwrap() {
        frames.push(frame);
    }
    stream.dispose().unwrap();
    assert!(frames.len() > 3, "expected a nonempty source checkpoint");

    // Exercise the provider callbacks in isolation, without resetting the
    // live replica or asking V2 to publish an incomplete transfer.
    let factory = StoreFactory::new(
        TYPE.into(),
        Arc::new(Int32Serializer),
        Arc::new(BufferSerializer),
    );
    let retained = factory
        .create_store(&FactoryArguments {
            name: NAME.into(),
            type_name: TYPE.into(),
            partition_id: partition,
            replica_id: 2,
            state_provider_id: 42,
            initialization_parameters: None,
            worker: Default::default(),
        })
        .unwrap();
    retained
        .initialize(
            Arc::downgrade(&source.root()),
            std::path::Path::new("retained"),
            None,
        )
        .unwrap();
    retained.open(Cancellation::default()).await.unwrap();
    retained
        .change_role(ReplicaRole::IdleSecondary, Cancellation::default())
        .await
        .unwrap();
    retained.begin_setting_current_state().await.unwrap();
    assert!(retained
        .set_current_state(0, frames[1].clone(), Cancellation::default())
        .await
        .is_err());
    assert!(retained.get_current_state().is_err());
    assert!(retained
        .end_setting_current_state(Cancellation::default())
        .await
        .is_err());
    for complete in [true, false, true] {
        let pinned = if complete {
            None
        } else {
            retained.get_current_state().unwrap()
        };
        retained.begin_setting_current_state().await.unwrap();
        assert_eq!(retained.count(), 0);
        assert!(retained.get_current_state().is_err());
        let length = frames.len() - usize::from(!complete);
        for (index, frame) in frames.iter().take(length).enumerate() {
            retained
                .set_current_state(index as i64, frame.clone(), Cancellation::default())
                .await
                .unwrap();
        }
        let end = retained
            .end_setting_current_state(Cancellation::default())
            .await;
        if !complete {
            assert!(end.is_err());
            assert_eq!(retained.count(), 0);
            assert!(retained.get_current_state().is_err());
            assert!(retained.prepare_checkpoint(99).is_err());
            let old = pinned.unwrap();
            for frame in &frames {
                assert_eq!(
                    old.get_next(Cancellation::default())
                        .await
                        .unwrap()
                        .as_ref(),
                    Some(frame)
                );
            }
            old.dispose().unwrap();
            continue;
        }
        end.unwrap();
        assert!(retained
            .complete_checkpoint(Cancellation::default())
            .await
            .is_err());
        assert_eq!(retained.count(), receipts.current.len());
        // A volatile copy has no table LSN. Even with a readable owner,
        // an operation covered by the copied key must not be applied again.
        assert!(source.root().get_is_readable());
        let changes = Arc::new(Recorder::default());
        retained.set_dictionary_change_handler(Some(changes.clone()));
        let tx = source.root().create_transaction().unwrap();
        let commit = receipts.commits[&1];
        tx.set_commit_sequence_number(commit).unwrap();
        let op = persistence::operation(tx.get_transaction_id(), Change::Remove(1)).unwrap();
        let context = retained
            .apply(
                commit,
                tx.clone(),
                ApplyContext::SecondaryRedo,
                op.metadata,
                op.redo,
            )
            .await
            .unwrap()
            .unwrap();
        retained.unlock(context.as_ref()).unwrap();
        tx.dispose().unwrap();
        assert!(changes.events.lock().unwrap().is_empty());
        assert_eq!(retained.count(), receipts.current.len());
        let installed = retained.get_current_state().unwrap().unwrap();
        for frame in &frames {
            assert_eq!(
                installed
                    .get_next(Cancellation::default())
                    .await
                    .unwrap()
                    .as_ref(),
                Some(frame)
            );
        }
        assert!(installed
            .get_next(Cancellation::default())
            .await
            .unwrap()
            .is_none());
        installed.dispose().unwrap();
        retained.prepare_checkpoint(99).unwrap();
    }
    retained.close(Cancellation::default()).await.unwrap();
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
    let (snapshot, reads) = source.begin();
    reads.set_read_isolation_level(ReadIsolationLevel::Snapshot);
    let (duplicate, second) = source.begin();
    second.set_read_isolation_level(ReadIsolationLevel::Snapshot);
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
    let peer = Fixture::start_at_epoch(
        partition,
        2,
        ReplicaRole::IdleSecondary,
        INITIAL,
        Some(changes.clone()),
    )
    .await;
    source.build(&peer).await;
    source.configure(INITIAL, &[&peer]).await;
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
    let same = peer
        .store()
        .create_or_find_transaction(read.clone())
        .unwrap();
    assert_eq!(same.read_isolation_level(), ReadIsolationLevel::Snapshot);
    same.set_read_isolation_level(ReadIsolationLevel::ReadRepeatable);
    assert!(view
        .contains_key(&1, None, Cancellation::default())
        .await
        .is_err());
    same.set_read_isolation_level(ReadIsolationLevel::Snapshot);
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
