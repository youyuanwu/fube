use fube_data::extensions::ReplicationEndpointOptions;
use fube_rap_test_support::Host;
use fube_rc::{LockMode, OperationOptions, ReliableDictionary, StoreFactory};
use fube_runtime::{
    extensions::{
        NativeIntegrationProvider, NativeReplicaDescriptor, NativeReplicaSetConfiguration,
        NativeRuntimeIntegration, ReplicationProgress,
    },
    IPrimaryReplicator, IStatefulServiceFactory, IStatefulServiceReplica,
};
use fube_store::Int32Serializer;
use fube_txn::*;
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use uuid::Uuid;

const NAME: &str = "fabric:/numbers";
const TYPE: &str = "IntDictionary";
type Numbers = ReliableDictionary<i32, i32>;
type Opened = Arc<OnceLock<Arc<TransactionalReplicator>>>;

struct Factory(NativeIntegrationProvider, Opened);
struct Replica(NativeRuntimeIntegration, Opened);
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
            mode.validate_volatile()?;
            let root = TransactionalReplicator::create(
                partition,
                self.0.clone(),
                ReplicationEndpointOptions {
                    listen_address: "127.0.0.1:0".into(),
                    advertised_ip: None,
                    actor_incarnation: Uuid::new_v4(),
                },
                Default::default(),
                Arc::new(StoreFactory::new(
                    TYPE.into(),
                    Arc::new(Int32Serializer),
                    Arc::new(Int32Serializer),
                )),
                Arc::new(DataLoss),
                TransactionalReplicatorSettings {
                    work_folder: "dictionary-fixture".into(),
                    ..Default::default()
                },
            )?;
            let control = root.into_service_replicator();
            self.1
                .set(root)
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

async fn replica(
    partition: Uuid,
    id: i64,
    role: ReplicaRole,
) -> (Arc<Host>, Arc<TransactionalReplicator>) {
    let opened = Opened::default();
    let send = opened.clone();
    let host = Host::start(partition, id, role, move |native| {
        Box::new(Factory(native, send))
    })
    .await;
    (host, opened.get().unwrap().clone())
}

async fn primary(partition: Uuid) -> Result<(Arc<Host>, Arc<TransactionalReplicator>, Numbers)> {
    let (host, root) = replica(partition, 1, ReplicaRole::Primary).await;
    host.configure(NativeReplicaSetConfiguration {
        epoch: Epoch {
            data_loss_number: 1,
            configuration_number: 1 << 32,
        },
        replicas: vec![],
        write_quorum: 1,
        local_member: true,
    })
    .await?;
    let tx = root.create_transaction()?;
    root.add(
        tx.clone(),
        NAME.into(),
        TYPE.into(),
        None,
        None,
        Cancellation::default(),
    )
    .await?;
    assert!(Numbers::get(root.as_ref(), NAME).is_err());
    tx.commit().await?;
    tx.dispose()?;
    let numbers = Numbers::get(root.as_ref(), NAME)?;
    Ok((host, root, numbers))
}

fn immediate() -> OperationOptions {
    OperationOptions {
        timeout: Some(Duration::ZERO),
        ..Default::default()
    }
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
    let tx = root.create_transaction()?;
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
    source
        .build(
            NativeReplicaDescriptor {
                node_id: [2; 16],
                node_instance: 1,
                replica_id: 2,
                incarnation: 12,
                role: ReplicaRole::IdleSecondary,
                previous_role: ReplicaRole::None,
                up: true,
                ready: true,
                address: target.replication_address()?,
                progress: ReplicationProgress::EMPTY,
                must_catch_up: false,
            },
            Cancellation::default(),
        )
        .await?;
    target.change_role(ReplicaRole::ActiveSecondary).await?;
    let copied = Numbers::get(secondary.as_ref(), NAME)?;
    let reader = secondary.create_transaction()?;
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
