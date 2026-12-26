use fube_data::extensions::ReplicationEndpointOptions;
use fube_rap_test_support::Host;
use fube_rc::{
    BufferSerializer, Int32Serializer, LockMode, OperationOptions, ReliableDictionary,
    ReliableStateFactory, ReliableStateManager,
};
use fube_runtime::{
    extensions::{
        NativeIntegrationProvider, NativeReplicaDescriptor, NativeReplicaSetConfiguration,
        NativeRuntimeIntegration, ReplicationProgress,
    },
    IPrimaryReplicator, IStatefulServiceFactory, IStatefulServiceReplica,
};
use fube_txn::*;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use uuid::Uuid;

#[path = "dictionary/concurrent_queue.rs"]
mod concurrent_queue;
#[path = "dictionary/persistence.rs"]
mod persistence;
#[path = "dictionary/queue.rs"]
mod queue;

const NAME: &str = "fabric:/numbers";
const TYPE: &str = "IntDictionary";
type Numbers = ReliableDictionary<i32, i32>;

#[derive(Default)]
struct Opened {
    manager: OnceLock<ReliableStateManager>,
    control: OnceLock<Arc<dyn IPrimaryReplicator>>,
    restore: Mutex<Option<(PathBuf, RestorePolicy)>>,
}

struct Factory(NativeIntegrationProvider, Arc<Opened>, Option<PathBuf>);
struct Replica(NativeRuntimeIntegration, Arc<Opened>, Option<PathBuf>);
struct DataLoss(Weak<Opened>);

impl IDataLossHandler for DataLoss {
    fn data_loss(&self, cancellation: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async move {
            let opened = self.0.upgrade().ok_or(Error::Closed)?;
            let Some((folder, policy)) = opened.restore.lock().unwrap().take() else {
                return Ok(false);
            };
            let manager = opened.manager.get().unwrap();
            match policy {
                RestorePolicy::Safe => manager.restore(folder).await?,
                _ => {
                    manager
                        .restore_with_options(
                            folder,
                            policy,
                            OperationOptions {
                                cancellation,
                                ..Default::default()
                            },
                        )
                        .await?
                }
            }
            Ok(true)
        })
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
            let settings = match &self.2 {
                Some(folder) => TransactionalReplicatorSettings {
                    work_folder: folder.clone(),
                    storage: RuntimeStorage::Ktl(mode),
                    ..Default::default()
                },
                None => {
                    mode.validate_volatile()?;
                    TransactionalReplicatorSettings {
                        work_folder: "dictionary-fixture".into(),
                        ..Default::default()
                    }
                }
            };
            let mut factory = ReliableStateFactory::default();
            factory.register_dictionary(
                TYPE,
                Arc::new(Int32Serializer),
                Arc::new(Int32Serializer),
            )?;
            factory.register_dictionary(
                "IntBuffer.v1",
                Arc::new(Int32Serializer),
                Arc::new(BufferSerializer),
            )?;
            factory.register_queue("Queue.Int32.v1", Arc::new(Int32Serializer))?;
            factory.register_queue("Queue.Buffer.v1", Arc::new(BufferSerializer))?;
            factory.register_concurrent_queue("Concurrent.Int32.v1", Arc::new(Int32Serializer))?;
            factory
                .register_concurrent_queue("Concurrent.Buffer.v1", Arc::new(BufferSerializer))?;
            persistence::enumeration::register(&mut factory)?;
            let factory = Arc::new(factory);
            let root = TransactionalReplicator::create(
                partition,
                self.0.clone(),
                ReplicationEndpointOptions {
                    listen_address: "127.0.0.1:0".into(),
                    advertised_ip: None,
                    actor_incarnation: Uuid::new_v4(),
                },
                Default::default(),
                factory.clone(),
                Arc::new(DataLoss(Arc::downgrade(&self.1))),
                settings,
            )?;
            let control = root.into_service_replicator();
            self.1
                .control
                .set(root.replicator())
                .map_err(|_| Error::InvalidInput("duplicate Open"))?;
            self.1
                .manager
                .set(ReliableStateManager::new(root, factory))
                .map_err(|_| Error::InvalidInput("duplicate Open"))?;
            Ok(control)
        })
    }
    fn change_role(&self, _: ReplicaRole, _: Cancellation) -> ApiFuture<'_, String> {
        Box::pin(async { Ok("model://dictionary".into()) })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn abort(&self) {}
}

async fn replica(partition: Uuid, id: i64, role: ReplicaRole) -> (Arc<Host>, ReliableStateManager) {
    let opened = Arc::new(Opened::default());
    let send = opened.clone();
    let host = Host::start(partition, id, role, move |native| {
        Box::new(Factory(native, send, None))
    })
    .await;
    (host, opened.manager.get().unwrap().clone())
}

fn membership(generation: i64) -> NativeReplicaSetConfiguration {
    NativeReplicaSetConfiguration {
        epoch: Epoch {
            data_loss_number: 1,
            configuration_number: generation << 32,
        },
        replicas: vec![],
        write_quorum: 1,
        local_member: true,
    }
}

fn descriptor(host: &Host, id: i64, role: ReplicaRole) -> Result<NativeReplicaDescriptor> {
    Ok(NativeReplicaDescriptor {
        node_id: [id as u8; 16],
        node_instance: 1,
        replica_id: id,
        incarnation: 10 + id,
        role,
        previous_role: ReplicaRole::None,
        up: true,
        ready: true,
        address: host.replication_address()?,
        progress: ReplicationProgress::EMPTY,
        must_catch_up: role == ReplicaRole::Primary,
    })
}

async fn build_secondary(source: &Host, target: &Host) -> Result<NativeReplicaDescriptor> {
    let mut peer = descriptor(target, 2, ReplicaRole::IdleSecondary)?;
    source.build(peer.clone(), Cancellation::default()).await?;
    peer.role = ReplicaRole::ActiveSecondary;
    target.change_role(peer.role).await?;
    Ok(peer)
}

async fn primary(partition: Uuid) -> Result<(Arc<Host>, ReliableStateManager, Numbers)> {
    let (host, root) = replica(partition, 1, ReplicaRole::Primary).await;
    host.configure(membership(1)).await?;
    let tx = root.create_transaction()?;
    let numbers = root
        .get_or_add_dictionary_in(tx.clone(), NAME, Default::default())
        .await?;
    assert!(root.try_get_dictionary::<i32, i32>(NAME)?.is_none());
    tx.commit().await?;
    tx.dispose()?;
    Ok((host, root, numbers))
}

fn immediate() -> OperationOptions {
    OperationOptions {
        timeout: Some(Duration::ZERO),
        ..Default::default()
    }
}

#[test]
fn schemas_reject_ambiguous_recovery_and_creation_mappings() -> Result<()> {
    let mut factory = ReliableStateFactory::default();
    let ints = Arc::new(Int32Serializer);
    factory.register_dictionary(TYPE, ints.clone(), ints.clone())?;
    assert!(factory
        .register_dictionary(TYPE, ints.clone(), Arc::new(BufferSerializer))
        .is_err());
    assert!(factory
        .register_dictionary("other", ints.clone(), ints)
        .is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_preserves_type_identity_and_only_maps_missing_names_to_none() -> Result<()> {
    let (_host, manager, numbers) = primary(Uuid::new_v4()).await?;
    let name = ReliableStateManager::uri_for_name("fabric:/a b%/\u{e9}")?;
    assert_eq!(name, "urn:fabric%3A%2Fa%20b%25%2F%C3%A9");
    assert!(ReliableStateManager::uri_for_name(&name).is_err());
    assert!(manager.try_get_dictionary::<i32, i32>("no scheme").is_err());
    assert!(matches!(
        manager.try_get_dictionary::<i32, Vec<u8>>(NAME),
        Err(Error::InvalidInput("TStore type mismatch"))
    ));
    assert!(matches!(
        manager
            .get_or_add_dictionary::<i32, Vec<u8>>(NAME, immediate())
            .await,
        Err(Error::InvalidInput("TStore type mismatch"))
    ));
    let buffers = manager
        .get_or_add_dictionary::<i32, Vec<u8>>(&name, Default::default())
        .await?;
    let tx = manager.create_transaction()?;
    numbers.add(tx.clone(), 1, 2, immediate()).await?;
    buffers.add(tx.clone(), 1, vec![3], immediate()).await?;
    tx.commit().await?;
    tx.dispose()?;
    let again = manager
        .get_or_add_dictionary::<i32, Vec<u8>>(&name, immediate())
        .await?;
    let read = manager.create_transaction()?;
    assert_eq!(
        again
            .try_get_value(read.clone(), &1, LockMode::Default, immediate())
            .await?,
        Some(vec![3])
    );
    read.dispose()?;
    let roots = manager.create_enumerator()?;
    manager.remove(NAME, immediate()).await?;
    assert!(manager.try_get_dictionary::<i32, i32>(NAME)?.is_none());
    assert!(is_name_not_found_error(
        &manager.remove(NAME, immediate()).await.unwrap_err()
    ));
    let mut names = Vec::new();
    while roots.move_next()? {
        names.push(roots.current()?.0);
    }
    assert_eq!(names, [NAME, &name]);
    let replacement = manager
        .get_or_add_dictionary::<i32, Vec<u8>>(NAME, Default::default())
        .await?;
    assert_eq!(replacement.count(), 0);
    let tx = manager.create_transaction()?;
    assert!(numbers.add(tx.clone(), 2, 3, immediate()).await.is_err());
    tx.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_registration_and_removal_keep_v2_visibility_and_name_locks() -> Result<()> {
    let (_host, manager, _) = primary(Uuid::new_v4()).await?;
    let name = "fabric:/pending";
    let tx = manager.create_transaction()?;
    let pending = manager
        .get_or_add_dictionary_in::<i32, i32>(tx.clone(), name, immediate())
        .await?;
    assert!(manager.try_get_dictionary::<i32, i32>(name)?.is_none());
    let competing = manager
        .get_or_add_dictionary::<i32, i32>(name, immediate())
        .await;
    assert_eq!(
        competing.err().unwrap().native_result_code() as u32,
        0x80071bff
    );
    tx.abort()?;
    tx.dispose()?;
    assert!(manager.try_get_dictionary::<i32, i32>(name)?.is_none());
    let tx = manager.create_transaction()?;
    assert!(pending.add(tx.clone(), 1, 2, immediate()).await.is_err());
    manager.remove_in(tx.clone(), NAME, immediate()).await?;
    assert!(manager.try_get_dictionary::<i32, i32>(NAME)?.is_some());
    tx.dispose()?;
    assert!(manager.try_get_dictionary::<i32, i32>(NAME)?.is_some());
    assert_eq!(
        manager
            .get_or_add_dictionary_in::<i32, i32>(tx, NAME, immediate())
            .await
            .err()
            .unwrap()
            .kind(),
        ErrorKind::InvalidState
    );
    let options = immediate();
    options.cancellation.cancel();
    assert_eq!(
        manager.remove(NAME, options).await.unwrap_err().kind(),
        ErrorKind::Canceled
    );
    let reader = manager.create_transaction()?;
    manager
        .get_or_add_dictionary_in::<i32, i32>(reader.clone(), NAME, immediate())
        .await?;
    reader.commit().await?;
    assert_eq!(
        manager
            .remove(NAME, immediate())
            .await
            .unwrap_err()
            .native_result_code() as u32,
        0x80071bff
    );
    reader.dispose()?;
    manager.remove(NAME, immediate()).await
}

#[derive(Default)]
struct Events(Mutex<Vec<&'static str>>);

impl IStateManagerChangeHandler for Events {
    fn on_rebuilt(
        &self,
        _: &dyn ITransactionalReplicator,
        _: &dyn IStateProviderEnumerator,
    ) -> Result<()> {
        panic!("unexpected Rebuild")
    }

    fn on_added(
        &self,
        _: &dyn ITransactionalReplicator,
        _: &dyn ITransaction,
        name: &str,
        _: &dyn IStateProvider2,
    ) -> Result<()> {
        assert_eq!(name, NAME);
        self.0.lock().unwrap().push("add");
        Ok(())
    }

    fn on_removed(
        &self,
        _: &dyn ITransactionalReplicator,
        _: &dyn ITransaction,
        name: &str,
        _: &dyn IStateProvider2,
    ) -> Result<()> {
        assert_eq!(name, NAME);
        self.0.lock().unwrap().push("remove");
        Ok(())
    }
}

impl ITransactionChangeHandler for Events {
    fn on_transaction_committed(
        &self,
        _: &dyn ITransactionalReplicator,
        _: &dyn ITransaction,
    ) -> Result<()> {
        self.0.lock().unwrap().push("commit");
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_implicit_remove_still_commits_notifies_and_releases_the_name() -> Result<()> {
    let (_host, manager, _) = primary(Uuid::new_v4()).await?;
    let events = Arc::new(Events::default());
    manager.set_transaction_change_handler(Some(events.clone()))?;
    manager.set_state_manager_change_handler(Some(events.clone()))?;
    let reader = manager.create_transaction()?;
    manager
        .get_or_add_dictionary_in::<i32, i32>(reader.clone(), NAME, immediate())
        .await?;
    tokio::select! {
        biased;
        result = manager.remove(NAME, Default::default()) => panic!("locked name: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    reader.dispose()?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while manager.try_get_dictionary::<i32, i32>(NAME)?.is_some() {
            tokio::task::yield_now().await;
        }
        Ok::<_, Error>(())
    })
    .await
    .unwrap()?;
    manager
        .get_or_add_dictionary::<i32, i32>(NAME, Default::default())
        .await?;
    manager.set_state_manager_change_handler(None)?;
    manager.set_transaction_change_handler(None)?;
    manager.remove(NAME, immediate()).await?;
    let events = events.0.lock().unwrap();
    assert_eq!(*events, ["remove", "commit", "add", "commit"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conditional_writes_use_pending_values_and_commit_only_the_selected_changes() -> Result<()>
{
    let (_host, root, numbers) = primary(Uuid::new_v4()).await?;
    let tx = root.create_transaction()?;
    assert!(numbers.try_add(tx.clone(), 1, 10, immediate()).await?);
    assert!(!numbers.try_add(tx.clone(), 1, 11, immediate()).await?);
    assert_eq!(
        numbers
            .add(tx.clone(), 1, 12, immediate())
            .await
            .unwrap_err()
            .native_result_code() as u32,
        0x80071bd6
    );
    assert!(
        !numbers
            .try_update(tx.clone(), 1, 13, &11, immediate())
            .await?
    );
    assert!(
        numbers
            .try_update(tx.clone(), 1, 14, &10, immediate())
            .await?
    );
    assert_eq!(
        numbers.try_remove(tx.clone(), 1, immediate()).await?,
        Some(14)
    );
    assert_eq!(numbers.try_remove(tx.clone(), 1, immediate()).await?, None);
    assert_eq!(
        numbers
            .get_or_add(tx.clone(), 1, |key| Ok(key + 20), immediate())
            .await?,
        21
    );
    assert_eq!(
        numbers
            .add_or_update(
                tx.clone(),
                1,
                |_| panic!("existing"),
                |key, value| Ok(key + value),
                immediate()
            )
            .await?,
        22
    );
    assert_eq!(
        numbers
            .add_or_update(
                tx.clone(),
                2,
                |_| Ok(30),
                |_, _| panic!("absent"),
                immediate()
            )
            .await?,
        30
    );
    assert_eq!(
        numbers
            .get_count(tx.clone(), Cancellation::default())
            .await?,
        2
    );
    assert_eq!(numbers.count(), 0);
    tx.commit().await?;
    tx.dispose()?;
    assert_eq!(numbers.count(), 2);

    let tx = root.create_transaction()?;
    assert_eq!(
        numbers
            .try_get_value(tx.clone(), &1, LockMode::Default, immediate())
            .await?,
        Some(22)
    );
    assert_eq!(
        numbers.try_remove(tx.clone(), 2, immediate()).await?,
        Some(30)
    );
    tx.abort()?;
    tx.dispose()?;
    let tx = root.create_transaction()?;
    assert_eq!(
        numbers
            .try_get_value(tx.clone(), &2, LockMode::Default, Default::default())
            .await?,
        Some(30)
    );
    tx.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_or_add_joins_shared_readers_and_converts_before_running_the_factory() -> Result<()> {
    let (_host, root, numbers) = primary(Uuid::new_v4()).await?;
    let seed = root.create_transaction()?;
    numbers.set(seed.clone(), 1, 10, immediate()).await?;
    seed.commit().await?;
    seed.dispose()?;

    let reader = root.create_transaction()?;
    for key in [1, 2] {
        assert_eq!(
            numbers
                .contains_key(reader.clone(), &key, LockMode::Default, immediate())
                .await?,
            key == 1
        );
    }
    let tx = root.create_transaction()?;
    assert_eq!(
        numbers
            .get_or_add(tx.clone(), 1, |_| panic!("hit"), immediate())
            .await?,
        10
    );
    let error = numbers
        .get_or_add(tx.clone(), 2, |_| panic!("not exclusive"), immediate())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Timeout);
    let later = root.create_transaction()?;
    for key in [1, 2] {
        let error = numbers
            .contains_key(later.clone(), &key, LockMode::Default, immediate())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Timeout);
    }
    later.dispose()?;
    reader.dispose()?;
    let canceled = Cancellation::default();
    canceled.cancel();
    let options = OperationOptions {
        cancellation: canceled,
        ..Default::default()
    };
    assert_eq!(
        numbers
            .get_or_add(tx.clone(), 2, |_| panic!("canceled"), options)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Canceled
    );
    assert_eq!(
        numbers
            .get_or_add(tx.clone(), 2, |_| Ok(20), immediate())
            .await?,
        20
    );
    tx.commit().await?;
    tx.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn factory_errors_release_only_sessions_without_writes() -> Result<()> {
    let (_host, root, numbers) = primary(Uuid::new_v4()).await?;
    let tx = root.create_transaction()?;
    let failed = || Error::InvalidInput("factory failed");
    let error = numbers
        .get_or_add(tx.clone(), 1, |_| Err(failed()), immediate())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput("factory failed")));
    let other = root.create_transaction()?;
    numbers.add(other.clone(), 1, 10, immediate()).await?;
    other.commit().await?;
    other.dispose()?;

    numbers.add(tx.clone(), 2, 20, immediate()).await?;
    let error = numbers
        .add_or_update(
            tx.clone(),
            1,
            |_| panic!("existing"),
            |_, _| Err(failed()),
            immediate(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput("factory failed")));
    let competing = root.create_transaction()?;
    assert_eq!(
        numbers
            .try_add(competing.clone(), 2, 21, immediate())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    competing.dispose()?;
    tx.commit().await?;
    tx.dispose()?;
    assert_eq!(numbers.count(), 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn point_reads_restore_repeatable_isolation_without_moving_an_open_snapshot() -> Result<()> {
    let (_host, root, numbers) = primary(Uuid::new_v4()).await?;
    let seed = root.create_transaction()?;
    for key in [2, 1] {
        numbers
            .set(seed.clone(), key, key * 10, immediate())
            .await?;
    }
    seed.commit().await?;
    seed.dispose()?;
    let reader = root.create_transaction()?;
    let mut rows = numbers.create_enumerator(reader.clone()).await?;
    let writer = root.create_transaction()?;
    numbers.set(writer.clone(), 1, 11, immediate()).await?;
    numbers.set(writer.clone(), 3, 30, immediate()).await?;
    writer.commit().await?;
    writer.dispose()?;

    assert_eq!(
        numbers
            .try_get_value(reader.clone(), &1, LockMode::Update, immediate())
            .await?,
        Some(11)
    );
    assert!(
        numbers
            .contains_key(reader.clone(), &2, LockMode::Default, immediate())
            .await?
    );
    let other = root.create_transaction()?;
    assert_eq!(
        numbers
            .contains_key(other.clone(), &1, LockMode::Default, immediate())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Timeout
    );
    assert!(
        numbers
            .contains_key(other.clone(), &2, LockMode::Default, immediate())
            .await?
    );
    other.dispose()?;
    let mut observed = Vec::new();
    while rows.move_next(Cancellation::default()).await? {
        let (key, value) = rows.current()?;
        observed.push((*key, *value));
    }
    assert_eq!(observed, [(1, 10), (2, 20)]);
    assert_eq!(
        numbers
            .get_count(reader.clone(), Cancellation::default())
            .await?,
        2
    );
    assert_eq!(numbers.count(), 3);
    reader.dispose()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copied_dictionary_reads_secondary_snapshots_but_rejects_get_or_add_even_on_a_hit(
) -> Result<()> {
    let partition = Uuid::new_v4();
    let (source, root, numbers) = primary(partition).await?;
    let buffers = root
        .get_or_add_dictionary::<i32, Vec<u8>>("fabric:/buffers", Default::default())
        .await?;
    let tx = root.create_transaction()?;
    buffers
        .add(tx.clone(), 1, vec![42], Default::default())
        .await?;
    numbers.add(tx.clone(), 1, 10, Default::default()).await?;
    numbers
        .add_or_update(
            tx.clone(),
            1,
            |_| panic!("existing"),
            |_, old| Ok(old + 1),
            Default::default(),
        )
        .await?;
    tx.commit().await?;
    tx.dispose()?;
    let (target, secondary) = replica(partition, 2, ReplicaRole::IdleSecondary).await;
    build_secondary(&source, &target).await?;
    let copied = secondary.try_get_dictionary::<i32, i32>(NAME)?.unwrap();
    assert_eq!(
        secondary
            .get_or_add_dictionary::<i32, i32>(NAME, immediate())
            .await
            .err()
            .unwrap()
            .native_result_code() as u32,
        0x80071bc6
    );
    let reader = secondary.create_transaction()?;
    let buffers = secondary
        .try_get_dictionary::<i32, Vec<u8>>("fabric:/buffers")?
        .unwrap();
    assert_eq!(
        buffers
            .try_get_value(reader.clone(), &1, LockMode::Default, immediate())
            .await?,
        Some(vec![42])
    );
    assert_eq!(
        copied
            .try_get_value(reader.clone(), &1, LockMode::Update, immediate())
            .await?,
        Some(11)
    );
    let error = copied
        .get_or_add(reader.clone(), 1, |_| panic!("not primary"), immediate())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotPrimary);
    reader.dispose()
}
