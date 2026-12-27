//! State Manager registration, name locks and provider lifecycle during replay.
#[path = "registry_tests/durable.rs"]
mod durable;

use super::*;
use crate::kernel::{
    test_support::PointProvider,
    transactional_replicator::{RuntimeConfig, TransactionalReplicator},
    version::Completion,
};
use fube_data::extensions::ReplicationEndpointOptions;
use fube_rap_test_support as rap;
use fube_runtime::{
    extensions::{
        NativeIntegrationProvider, NativeReplicaDescriptor, NativeReplicaSetConfiguration,
        NativeRuntimeIntegration, ReplicationProgress,
    },
    IPrimaryReplicator, IStatefulServiceFactory, IStatefulServiceReplica, OpenMode,
};
use std::{
    path::{Path, PathBuf},
    sync::{OnceLock, Weak},
};
use tokio::sync::oneshot;

#[derive(Default)]
struct FactoryState {
    data_loss: Option<Arc<dyn IDataLossHandler>>,
    arguments: Vec<FactoryArguments>,
    events: Vec<(String, String)>,
    objects: BTreeMap<String, Arc<Provider>>,
    fail_recover: bool,
    fail_added: bool,
    fail_remove_state: bool,
    fail_close: bool,
    prepare_gate: Option<Completion<()>>,
    fail_prepare: Option<String>,
    prepared_objects: Vec<usize>,
    fanout: usize,
}
struct Factory {
    weak: Weak<Self>,
    state: Mutex<FactoryState>,
}
impl Factory {
    fn new() -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            state: Mutex::new(FactoryState::default()),
        })
    }
    fn subscribe(self: &Arc<Self>, source: &dyn ITransactionalReplicator) {
        source
            .register_state_manager_change_handler(self.clone())
            .unwrap();
        source
            .register_transaction_change_handler(self.clone())
            .unwrap();
    }
    fn changes(&self) -> Vec<(String, String)> {
        self.state
            .lock()
            .unwrap()
            .events
            .iter()
            .filter(|(_, event)| {
                matches!(event.as_str(), "rebuilt" | "added" | "removed" | "commit")
            })
            .cloned()
            .collect()
    }
}
impl ITransactionChangeHandler for Factory {
    fn on_transaction_committed(
        &self,
        _: &dyn ITransactionalReplicator,
        _: &dyn ITransaction,
    ) -> Result<()> {
        self.state
            .lock()
            .unwrap()
            .events
            .push((String::new(), "commit".into()));
        Ok(())
    }
}
impl IStateManagerChangeHandler for Factory {
    fn on_rebuilt(
        &self,
        _: &dyn ITransactionalReplicator,
        entries: &dyn IStateProviderEnumerator,
    ) -> Result<()> {
        let mut roots = Vec::new();
        while entries.move_next()? {
            let (name, provider) = entries.current()?;
            assert_eq!(name, provider.get_name());
            roots.push(name);
        }
        self.state
            .lock()
            .unwrap()
            .events
            .push((roots.join(","), "rebuilt".into()));
        Ok(())
    }
    fn on_added(
        &self,
        _: &dyn ITransactionalReplicator,
        _: &dyn ITransaction,
        name: &str,
        provider: &dyn IStateProvider2,
    ) -> Result<()> {
        assert_eq!(name, provider.get_name());
        let mut state = self.state.lock().unwrap();
        state.events.push((name.into(), "added".into()));
        if state.fail_added {
            return Err(Error::InvalidInput("controlled Add notification failure"));
        }
        Ok(())
    }
    fn on_removed(
        &self,
        _: &dyn ITransactionalReplicator,
        _: &dyn ITransaction,
        name: &str,
        provider: &dyn IStateProvider2,
    ) -> Result<()> {
        assert_eq!(name, provider.get_name());
        self.state
            .lock()
            .unwrap()
            .events
            .push((name.into(), "removed".into()));
        Ok(())
    }
}
impl IStateProvider2Factory for Factory {
    fn create(&self, arguments: &FactoryArguments) -> Result<Arc<dyn IStateProvider2>> {
        let provider = Arc::new(Provider {
            name: arguments.name.clone(),
            factory: self.weak.clone(),
            point: PointProvider::preinitialized(&arguments.name),
            work: OnceLock::new(),
        });
        let mut state = self.state.lock().unwrap();
        state.arguments.push(arguments.clone());
        state
            .objects
            .insert(arguments.name.clone(), provider.clone());
        Ok(provider)
    }
}
struct Provider {
    name: String,
    factory: Weak<Factory>,
    point: Arc<PointProvider>,
    work: OnceLock<PathBuf>,
}
impl Provider {
    fn event(&self, event: &str) {
        self.factory
            .upgrade()
            .unwrap()
            .state
            .lock()
            .unwrap()
            .events
            .push((self.name.clone(), event.into()));
    }
}
macro_rules! delegate {
    ($name:ident ($($arg:ident:$ty:ty),* $(,)?) -> $ret:ty) => {
        fn $name(&self,$($arg:$ty),*) -> $ret { self.point.$name($($arg),*) }
    };
}
impl IStateProvider2 for Provider {
    fn get_name(&self) -> &str {
        &self.name
    }
    fn get_children(&self, _: &str) -> Result<Vec<StateProviderInfo>> {
        if self.name.ends_with("/wide") {
            let fanout = self.factory.upgrade().unwrap().state.lock().unwrap().fanout;
            return (0..fanout)
                .map(|i| {
                    Ok(StateProviderInfo {
                        name: format!("{}/child{i}", self.name),
                        type_name: "fixture".into(),
                        initialization_parameters: None,
                    })
                })
                .collect();
        }
        let suffix = if self.name.ends_with("/tree") {
            Some("/child")
        } else if self.name.ends_with("/tree/child") {
            Some("/grandchild")
        } else {
            None
        };
        Ok(suffix
            .map(|suffix| StateProviderInfo {
                name: format!("{}{suffix}", self.name),
                type_name: "fixture".into(),
                initialization_parameters: Some(OperationData::new(vec![vec![7]]).unwrap()),
            })
            .into_iter()
            .collect())
    }
    fn initialize(
        &self,
        owner: Weak<dyn ITransactionalReplicator>,
        path: &Path,
        children: Option<&[Arc<dyn IStateProvider2>]>,
    ) -> Result<()> {
        if owner.upgrade().unwrap().get_has_persisted_state() {
            assert!(
                path.is_dir(),
                "persisted provider needs a work directory at Initialize"
            );
            self.work.set(path.to_owned()).unwrap();
        }
        if let Some(children) = children {
            let factory = self.factory.upgrade().unwrap();
            let state = factory.state.lock().unwrap();
            for child in children {
                assert!(state
                    .events
                    .contains(&(child.get_name().to_owned(), "initialize".into())));
            }
        }
        self.event("initialize");
        Ok(())
    }
    fn open(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event("open");
            Ok(())
        })
    }
    fn recover_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event("recover");
            if let Some(work) = self.work.get() {
                let current = work.join("current");
                if work.join("next").try_exists()?
                    || (current.try_exists()? && std::fs::read(current)? != b"checkpoint")
                {
                    return Err(Error::InvalidInput("unexpected provider checkpoint"));
                }
            }
            if self
                .factory
                .upgrade()
                .unwrap()
                .state
                .lock()
                .unwrap()
                .fail_recover
            {
                Err(Error::InvalidInput("controlled registry Recover failure"))
            } else {
                Ok(())
            }
        })
    }
    fn change_role(&self, role: ReplicaRole, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event(&format!("role:{role:?}"));
            Ok(())
        })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event("close");
            if self
                .factory
                .upgrade()
                .unwrap()
                .state
                .lock()
                .unwrap()
                .fail_close
            {
                Err(Error::InvalidInput("controlled registry Close failure"))
            } else {
                Ok(())
            }
        })
    }
    fn abort(&self) {
        self.event("abort");
    }
    delegate!(prepare_checkpoint(lsn: i64) -> Result<()>);
    delegate!(perform_checkpoint(cancel: Cancellation) -> ApiFuture<'_, ()>);
    fn complete_checkpoint(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        let Some(work) = self.work.get() else {
            return self.point.complete_checkpoint(cancel);
        };
        Box::pin(async move {
            self.event("complete");
            if work.join("next").try_exists()? {
                std::fs::rename(work.join("next"), work.join("current"))?;
            }
            Ok(())
        })
    }
    fn backup_checkpoint(&self, path: PathBuf, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            assert!(path.parent().unwrap().join("backup.chkpt").is_file());
            assert!(!cancel.is_cancelled());
            self.event("backup");
            let work = self.work.get().unwrap();
            std::fs::copy(work.join("current"), path.join("current"))?;
            Ok(())
        })
    }
    fn restore_checkpoint(&self, path: PathBuf, cancel: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            assert!(!path.parent().unwrap().join("backup.chkpt").exists());
            assert!(!cancel.is_cancelled());
            self.event("restore");
            let work = self.work.get().unwrap();
            assert!(!work.join("current").exists());
            std::fs::copy(path.join("current"), work.join("current"))?;
            Ok(())
        })
    }
    fn remove_state(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        let Some(folder) = self.work.get() else {
            return self.point.remove_state(cancel);
        };
        Box::pin(async move {
            self.event("remove-state");
            if self
                .factory
                .upgrade()
                .unwrap()
                .state
                .lock()
                .unwrap()
                .fail_remove_state
            {
                return Err(Error::InvalidInput("controlled RemoveState failure"));
            }
            let current = folder.join("current");
            if current.try_exists()? {
                std::fs::remove_file(current)?;
            }
            Ok(())
        })
    }
    delegate!(get_current_state() -> Result<Option<Arc<dyn IOperationDataStream>>>);
    delegate!(begin_setting_current_state() -> ApiFuture<'_, ()>);
    delegate!(
        set_current_state(
            number: i64,
            data: OperationData,
            cancel: Cancellation,
        ) -> ApiFuture<'_, ()>
    );
    delegate!(end_setting_current_state(cancel: Cancellation) -> ApiFuture<'_, ()>);
    delegate!(
        apply(
            lsn: i64,
            transaction: Arc<dyn TransactionBase>,
            context: ApplyContext,
            metadata: Option<OperationData>,
            data: Option<OperationData>,
        ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>>
    );
    delegate!(unlock(context: &dyn OperationContext) -> Result<()>);
    fn prepare_for_remove(
        &self,
        _: Arc<dyn TransactionBase>,
        _: Cancellation,
    ) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event("prepare-remove");
            let factory = self.factory.upgrade().unwrap();
            let (gate, fail) = {
                let mut state = factory.state.lock().unwrap();
                state.prepared_objects.push(self as *const Self as usize);
                (
                    state.prepare_gate.clone(),
                    state.fail_prepare.as_deref() == Some(&self.name),
                )
            };
            if fail {
                return Err(Error::InvalidInput(
                    "controlled registry PrepareForRemove failure",
                ));
            }
            if let Some(gate) = gate {
                gate.wait().await.as_ref().clone()?;
            }
            Ok(())
        })
    }
}
struct DataLoss;
impl IDataLossHandler for DataLoss {
    fn data_loss(&self, _: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async { Ok(false) })
    }
}
impl IDataLossHandler for Factory {
    fn data_loss(&self, cancel: Cancellation) -> ApiFuture<'_, bool> {
        let handler = self.state.lock().unwrap().data_loss.clone();
        Box::pin(async move {
            match handler {
                Some(handler) => handler.data_loss(cancel).await,
                None => Ok(false),
            }
        })
    }
}
type Created = Arc<Mutex<Option<oneshot::Sender<Arc<TransactionalReplicator>>>>>;
struct ServiceFactory {
    native: NativeIntegrationProvider,
    providers: Arc<Factory>,
    created: Created,
    settings: TransactionalReplicatorSettings,
}
struct Service {
    native: NativeRuntimeIntegration,
    providers: Arc<Factory>,
    created: Created,
    settings: TransactionalReplicatorSettings,
}
impl IStatefulServiceFactory for ServiceFactory {
    fn create_replica(
        &self,
        _: String,
        _: String,
        _: &[u8],
        partition: uuid::Uuid,
        id: i64,
    ) -> Result<Box<dyn IStatefulServiceReplica>> {
        Ok(Box::new(Service {
            native: self.native.capture(partition, id)?,
            providers: self.providers.clone(),
            created: self.created.clone(),
            settings: self.settings.clone(),
        }))
    }
}
impl IStatefulServiceReplica for Service {
    fn open(
        &self,
        _: OpenMode,
        partition: Arc<dyn IStatefulServicePartition>,
        _: Cancellation,
    ) -> ApiFuture<'_, Box<dyn IPrimaryReplicator>> {
        Box::pin(async move {
            let runtime = TransactionalReplicator::create(
                partition,
                self.native.clone(),
                ReplicationEndpointOptions {
                    listen_address: "127.0.0.1:0".into(),
                    advertised_ip: None,
                    actor_incarnation: uuid::Uuid::new_v4(),
                },
                fube_data::Settings::default(),
                self.providers.clone(),
                self.providers.clone(),
                self.settings.clone(),
            )?;
            let lower = runtime.composite();
            self.created
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(runtime)
                .ok()
                .unwrap();
            Ok(Box::new((*lower).clone()) as Box<dyn IPrimaryReplicator>)
        })
    }
    fn change_role(&self, _: ReplicaRole, _: Cancellation) -> ApiFuture<'_, String> {
        Box::pin(async { Ok("model://registry".into()) })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn abort(&self) {}
}
struct Fixture {
    host: Arc<rap::Host>,
    runtime: Arc<TransactionalReplicator>,
    providers: Arc<Factory>,
}
const fn epoch(generation: i64) -> Epoch {
    Epoch {
        data_loss_number: 1,
        configuration_number: generation << 32,
    }
}
fn source(id: i64) -> rap::ReplicaSource {
    rap::ReplicaSource {
        replica_id: id,
        native_incarnation: id + 10,
        node_id: [id as u8; 16],
        node_instance: 1,
    }
}
impl Fixture {
    async fn start() -> Self {
        Self::replica(uuid::Uuid::new_v4(), 1, ReplicaRole::Primary).await
    }
    async fn replica(partition: uuid::Uuid, id: i64, role: ReplicaRole) -> Self {
        Self::with_storage(
            partition,
            id,
            role,
            epoch(1),
            RuntimeStorage::Memory(8 * 1024 * 1024),
            PathBuf::from("target/txn-registry"),
        )
        .await
    }
    async fn with_storage(
        partition: uuid::Uuid,
        id: i64,
        role: ReplicaRole,
        epoch: Epoch,
        storage: RuntimeStorage,
        work_folder: PathBuf,
    ) -> Self {
        Self::with_settings(
            partition,
            id,
            role,
            epoch,
            TransactionalReplicatorSettings {
                storage,
                work_folder,
                ..Default::default()
            },
        )
        .await
    }
    async fn with_settings(
        partition: uuid::Uuid,
        id: i64,
        role: ReplicaRole,
        epoch: Epoch,
        settings: TransactionalReplicatorSettings,
    ) -> Self {
        let providers = Factory::new();
        let input = providers.clone();
        let (send, receive) = oneshot::channel();
        let start = match settings.storage {
            RuntimeStorage::Memory(_) => rap::ReplicaStart::Volatile,
            RuntimeStorage::Ktl(_) => rap::ReplicaStart::Persisted,
        };
        let (host, opened) =
            rap::Host::start_replica(partition, source(id), role, epoch, start, move |native| {
                Box::new(ServiceFactory {
                    native,
                    providers: input,
                    created: Arc::new(Mutex::new(Some(send))),
                    settings,
                })
            })
            .await;
        opened.unwrap();
        let runtime = receive.await.unwrap();
        if role == ReplicaRole::Primary {
            host.configure(NativeReplicaSetConfiguration {
                epoch,
                write_quorum: 1,
                replicas: vec![],
                local_member: true,
            })
            .await
            .unwrap();
        }
        Self {
            host,
            runtime,
            providers,
        }
    }
    async fn build(&self, target: &Self) {
        let identity = target.runtime.native.identity();
        let build = self.host.build(
            NativeReplicaDescriptor {
                node_id: identity.node_id,
                node_instance: identity.node_instance,
                replica_id: identity.replica_id,
                incarnation: identity.incarnation,
                role: ReplicaRole::IdleSecondary,
                previous_role: ReplicaRole::None,
                up: true,
                ready: true,
                must_catch_up: false,
                address: target.host.replication_address().unwrap(),
                progress: ReplicationProgress { first: 1, last: 1 },
            },
            Cancellation::default(),
        );
        tokio::try_join!(build, target.runtime.secondary.wait_for_copy()).unwrap();
    }
    async fn close(self) {
        let runtime = self.runtime.clone();
        drop(self.host);
        runtime.cleanup_done.wait().await.as_ref().clone().unwrap();
    }
}
async fn until(condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_memory_checkpoints_repeat_without_writes_and_stop_on_demotion() {
    let mut settings = TransactionalReplicatorSettings {
        work_folder: PathBuf::from("target/txn-registry"),
        ..Default::default()
    };
    let interval = Duration::from_millis(100);
    settings.log.truncation_interval = interval;
    let f = Fixture::with_settings(
        uuid::Uuid::new_v4(),
        1,
        ReplicaRole::Primary,
        epoch(1),
        settings,
    )
    .await;
    let memory = f.runtime.logging.memory().unwrap();
    let completed = || memory.lock().unwrap().completed.clone().unwrap();
    until(|| completed().lsn > 1).await;
    let first = completed();
    until(|| completed().lsn > first.lsn).await;
    assert!(completed().periodic_times.0 > first.periodic_times.0);
    f.host
        .change_role(ReplicaRole::ActiveSecondary)
        .await
        .unwrap();
    let tail = f.runtime.logging.tail();
    let lower = f.runtime.runtime_lower();
    let attempts = lower.group_attempts.lock().unwrap().len();
    tokio::time::sleep(interval * 2).await;
    assert_eq!(f.runtime.logging.tail(), tail);
    assert_eq!(lower.group_attempts.lock().unwrap().len(), attempts);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn change_handlers_use_the_decoded_single_operation_transaction() {
    use crate::kernel::{
        logging_replicator::Activity,
        map::RecordNode,
        record::{Record, RecordKind},
    };

    let f = Fixture::replica(uuid::Uuid::new_v4(), 2, ReplicaRole::IdleSecondary).await;
    f.providers.subscribe(f.runtime.as_ref());
    let tx = Transaction::replay_object(42);
    let expected = Arc::downgrade(&tx);
    f.runtime
        .logging
        .set_commit_callback(Some(Arc::new(move |actual| {
            assert!(std::ptr::addr_eq(expected.as_ptr(), Arc::as_ptr(&actual)));
        })));
    let row = StateManager::new_row(7, "fabric:/projection".into(), "fixture".into(), None, 0);
    let op = storage::Operation::insert_provider(&row).unwrap();
    let record = Record {
        lsn: 2,
        kind: RecordKind::Begin {
            transaction_id: tx.get_transaction_id(),
            single: true,
            metadata: op.metadata,
            undo: op.undo,
            redo: op.redo,
        },
    };
    let node = RecordNode::new(record, Some(tx.clone()), None).unwrap();
    let activity = Activity::new(node, false);
    f.runtime
        .logging
        .operations
        .process_logged_record(&activity)
        .await;
    assert_eq!(activity.result.wait().await.as_ref().clone().unwrap(), 2);
    assert_eq!(tx.get_commit_sequence_number(), 2);
    assert_eq!(
        f.providers.changes(),
        [(row.name, "added".into()), (String::new(), "commit".into()),]
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn change_handler_observes_original_commit_and_can_unregister_before_returning_an_error() {
    struct Once(Weak<TransactionalReplicator>, Weak<Transaction>);
    impl ITransactionChangeHandler for Once {
        fn on_transaction_committed(
            &self,
            source: &dyn ITransactionalReplicator,
            transaction: &dyn ITransaction,
        ) -> Result<()> {
            assert!(std::ptr::addr_eq(self.0.as_ptr(), source));
            assert!(std::ptr::addr_eq(self.1.as_ptr(), transaction));
            source.unregister_transaction_change_handler()?;
            Err(Error::InvalidInput(
                "controlled Commit notification failure",
            ))
        }
    }
    let f = Fixture::start().await;
    let tx = f.runtime.create_transaction().unwrap();
    let handler = Arc::new(Once(Arc::downgrade(&f.runtime), Arc::downgrade(&tx)));
    f.runtime
        .register_transaction_change_handler(handler.clone())
        .unwrap();
    let read = f.runtime.create_transaction().unwrap();
    read.commit().await.unwrap();
    read.dispose().unwrap();
    f.runtime
        .add(
            tx.clone(),
            "fabric:/one".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    tx.dispose().unwrap();
    assert_eq!(Arc::strong_count(&handler), 1);
    assert!(matches!(
        f.runtime.logging.faults.service_error(),
        Some(Error::InvalidInput(
            "controlled Commit notification failure"
        ))
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cached_insert_visibility_and_dispose_lock_lifetime() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let transaction = owner.create_transaction().unwrap();
    owner
        .add(
            transaction.clone(),
            "fabric:/new".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    // The election barrier can advance the tail independently of this Add.
    assert!(transaction.has_cached_first());
    assert!(owner.logging.records().iter().all(|activity| {
        activity.node.transaction_id() != Some(transaction.get_transaction_id())
    }));
    assert!(Status::NameDoesNotExist.matches(&owner.get("fabric:/new").err().unwrap()));
    assert!(fixture.providers.state.lock().unwrap().events.is_empty());
    transaction.commit().await.unwrap();
    assert_eq!(owner.get("fabric:/new").unwrap().get_name(), "fabric:/new");
    let blocked = owner.create_transaction().unwrap();
    let error = owner
        .remove(
            blocked.clone(),
            "fabric:/new".into(),
            Some(Duration::ZERO),
            Cancellation::default(),
        )
        .await
        .unwrap_err();
    assert!(
        Status::Timeout.matches(&error),
        "commit does not Dispose retained registry locks"
    );
    blocked.dispose().unwrap();
    transaction.dispose().unwrap();
    let read = owner.create_transaction().unwrap();
    let result = owner
        .get_or_add(
            read.clone(),
            "fabric:/new".into(),
            "ignored".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    assert!(result.already_exists);
    assert_eq!(
        fixture.providers.state.lock().unwrap().arguments.len(),
        1,
        "existing GetOrAdd does not construct a provider"
    );
    read.commit().await.unwrap();
    let blocked = owner.create_transaction().unwrap();
    assert!(Status::Timeout.matches(
        &owner
            .remove(
                blocked.clone(),
                "fabric:/new".into(),
                Some(Duration::ZERO),
                Cancellation::default()
            )
            .await
            .unwrap_err()
    ));
    blocked.dispose().unwrap();
    read.dispose().unwrap();
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_add_observer_continues_after_transient_abort() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let first = owner.create_transaction().unwrap();
    owner
        .add(
            first.clone(),
            "fabric:/drop".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    let second = owner.logging.new_transaction().unwrap();
    let observer = owner.get_or_add(
        second.clone(),
        "fabric:/drop".into(),
        "fixture".into(),
        None,
        None,
        Cancellation::default(),
    );
    drop(observer);
    first.abort().unwrap();
    first.dispose().unwrap();
    until(|| second.has_cached_first()).await;
    second.commit().await.unwrap();
    second.dispose().unwrap();
    assert!(owner.get("fabric:/drop").is_ok());
    assert_eq!(
        fixture
            .providers
            .state
            .lock()
            .unwrap()
            .events
            .iter()
            .filter(|(_, e)| e == "initialize")
            .count(),
        1
    );
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remove_transient_abort_and_committed_delete() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let create = owner.create_transaction().unwrap();
    owner
        .add(
            create.clone(),
            "fabric:/remove".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    create.commit().await.unwrap();
    create.dispose().unwrap();
    let row = fixture.runtime.state_manager.rows().pop().unwrap();
    let remove = owner.create_transaction().unwrap();
    owner
        .remove(
            remove.clone(),
            row.name.clone(),
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    assert!(
        owner.get(&row.name).is_ok(),
        "TransientDelete remains readable"
    );
    assert!(Status::ObjectClosed.matches(
        &owner
            .error_if_state_provider_is_not_registered(row.id, remove.get_transaction_id())
            .unwrap_err()
    ));
    remove.abort().unwrap();
    remove.dispose().unwrap();
    owner
        .error_if_state_provider_is_not_registered(row.id, create.get_transaction_id())
        .unwrap();
    assert!(owner.get(&row.name).is_ok());
    let remove = owner.create_transaction().unwrap();
    owner
        .remove(
            remove.clone(),
            row.name.clone(),
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    remove.commit().await.unwrap();
    assert!(Status::NameDoesNotExist.matches(&owner.get(&row.name).err().unwrap()));
    assert!(Status::InvalidParameter.matches(
        &owner
            .error_if_state_provider_is_not_registered(row.id, create.get_transaction_id())
            .unwrap_err()
    ));
    remove.dispose().unwrap();
    let recreate = owner.create_transaction().unwrap();
    let result = owner
        .get_or_add(
            recreate.clone(),
            row.name.clone(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    assert!(!result.already_exists);
    recreate.commit().await.unwrap();
    recreate.dispose().unwrap();
    assert_eq!(
        fixture.runtime.state_manager.rows().len(),
        2,
        "deleted object retained independently of new active name"
    );
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hierarchy_native_flat_parent_and_enumerator() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let replaced = Factory::new();
    replaced.subscribe(owner.as_ref());
    fixture.providers.subscribe(owner.as_ref());
    assert!(fixture.providers.changes().is_empty());
    let transaction = owner.create_transaction().unwrap();
    owner
        .add(
            transaction.clone(),
            "fabric:/tree".into(),
            "fixture".into(),
            Some(OperationData::new(vec![vec![9]]).unwrap()),
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    transaction.dispose().unwrap();
    let rows = fixture.runtime.state_manager.rows();
    let root = rows.iter().find(|r| r.parent == 0).unwrap();
    assert!(rows
        .iter()
        .filter(|r| r.id != root.id)
        .all(|r| r.parent == root.id && r.initialization.is_none()));
    {
        let state = fixture.providers.state.lock().unwrap();
        assert!(state
            .arguments
            .iter()
            .filter(|a| a.name != root.name)
            .all(|a| a.initialization_parameters.as_ref().unwrap().to_segments() == vec![vec![7]]));
        let initialized = state
            .events
            .iter()
            .position(|(_, e)| e == "initialize")
            .unwrap();
        let opened = state.events.iter().position(|(_, e)| e == "open").unwrap();
        assert_eq!(opened - initialized, 3);
        assert_eq!(
            state.events[opened].0, root.name,
            "all Initialize before parent-first Open"
        );
    }
    let parents = owner.create_enumerator(true).unwrap();
    assert!(parents.current().is_err());
    assert!(parents.move_next().unwrap());
    assert_eq!(parents.current().unwrap().0, root.name);
    assert!(!parents.move_next().unwrap());
    assert!(parents.current().is_err());
    let all = owner.create_enumerator(false).unwrap();
    let mut count = 0;
    while all.move_next().unwrap() {
        count += 1;
    }
    assert_eq!(count, 3);
    let remove = owner.create_transaction().unwrap();
    owner
        .remove(
            remove.clone(),
            root.name.clone(),
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    remove.commit().await.unwrap();
    remove.dispose().unwrap();
    assert!(!owner.create_enumerator(false).unwrap().move_next().unwrap());
    assert!(replaced.changes().is_empty());
    assert_eq!(
        fixture.providers.changes(),
        [
            (root.name.clone(), "added".into()),
            (String::new(), "commit".into()),
            (root.name.clone(), "removed".into()),
            (String::new(), "commit".into()),
        ]
    );
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remove_parent_first_and_root_failure_has_no_child_effects() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let create = owner.create_transaction().unwrap();
    owner
        .add(
            create.clone(),
            "fabric:/tree".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    create.commit().await.unwrap();
    create.dispose().unwrap();
    // The create commit can still publish a follow-up stability barrier.
    owner.runtime_lower().group_idle().await;
    fixture.providers.state.lock().unwrap().fail_prepare = Some("fabric:/tree".into());
    let remove = owner.logging.new_transaction().unwrap();
    let before = owner.logging.tail();
    assert!(owner
        .remove(
            remove.clone(),
            "fabric:/tree".into(),
            None,
            Cancellation::default()
        )
        .await
        .is_err());
    assert!(
        !remove.has_cached_first(),
        "failed root Prepare precedes first cache"
    );
    assert_eq!(owner.logging.tail(), before);
    assert_eq!(
        fixture
            .providers
            .state
            .lock()
            .unwrap()
            .events
            .iter()
            .filter(|(_, event)| event == "prepare-remove")
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>(),
        ["fabric:/tree"]
    );
    let rows = fixture.runtime.state_manager.rows();
    {
        let entries = owner.logging.state_manager.metadata.entries.lock().unwrap();
        for row in rows {
            assert_eq!(
                entries[&row.id].deleting_by.is_some(),
                row.name == "fabric:/tree"
            );
        }
    }
    remove.abort().unwrap();
    remove.dispose().unwrap();
    fixture.providers.state.lock().unwrap().fail_prepare = None;
    let remove = owner.create_transaction().unwrap();
    owner
        .remove(
            remove.clone(),
            "fabric:/tree".into(),
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    let prepared = fixture
        .providers
        .state
        .lock()
        .unwrap()
        .events
        .iter()
        .filter(|(_, event)| event == "prepare-remove")
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        &prepared[1..],
        [
            "fabric:/tree",
            "fabric:/tree/child",
            "fabric:/tree/child/grandchild"
        ]
    );
    remove.commit().await.unwrap();
    remove.dispose().unwrap();
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn add_adopts_absent_name_lock_id_and_disposes_transient_tree() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let registry = &fixture.runtime.state_manager;
    let transaction = owner.create_transaction().unwrap();
    let id = registry.metadata.next_id().unwrap();
    let held = registry
        .metadata
        .acquire("fabric:/cancel-id", id, 1001, LockKind::Read, None)
        .await
        .unwrap();
    let cancel = Cancellation::default();
    cancel.cancel();
    let before = owner.logging.tail();
    let adding = owner.add(
        transaction.clone(),
        "fabric:/cancel-id".into(),
        "fixture".into(),
        None,
        None,
        cancel,
    );
    until(|| held.has_waiting_writer()).await;
    registry.metadata.release(&held, false).unwrap(); // native read→write window retains lock ID
    assert!(Status::Cancelled.matches(&adding.await.unwrap_err()));
    assert!(registry.metadata.pending_ids().contains(&id));
    transaction.dispose().unwrap();
    assert!(registry.metadata.pending_ids().is_empty());
    assert!(!registry.metadata.locks().contains_key("fabric:/cancel-id"));
    assert_eq!(owner.logging.tail(), before);
    let transaction = owner.create_transaction().unwrap();
    owner
        .add(
            transaction.clone(),
            "fabric:/cancel-id".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    transaction.dispose().unwrap();

    let id = registry.metadata.next_id().unwrap();
    let held = registry
        .metadata
        .acquire("fabric:/tree", id, 1002, LockKind::Read, None)
        .await
        .unwrap();
    let transaction = owner.create_transaction().unwrap();
    let adding = owner.add(
        transaction.clone(),
        "fabric:/tree".into(),
        "fixture".into(),
        None,
        None,
        Cancellation::default(),
    );
    until(|| held.has_waiting_writer()).await;
    registry.metadata.release(&held, false).unwrap();
    adding.await.unwrap();
    transaction.commit().await.unwrap();
    transaction.dispose().unwrap();
    let rows = registry.rows();
    assert_eq!(
        rows.iter().find(|r| r.name == "fabric:/tree").unwrap().id,
        id
    );
    assert!(rows
        .iter()
        .filter(|r| r.name.starts_with("fabric:/tree/"))
        .all(|r| r.parent == id));
    // Factory objects are preserved, not recreated to rewrite their constructor IDs.
    {
        let state = fixture.providers.state.lock().unwrap();
        let root_args = state
            .arguments
            .iter()
            .find(|a| a.name == "fabric:/tree")
            .unwrap();
        assert_ne!(root_args.state_provider_id, id);
        assert_eq!(
            state
                .arguments
                .iter()
                .filter(|a| a.name == "fabric:/tree")
                .count(),
            1
        );
    }
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_remove_refreshes_replacement_metadata_and_provider() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let registry = &fixture.runtime.state_manager;
    let create = owner.create_transaction().unwrap();
    owner
        .add(
            create.clone(),
            "fabric:/replace".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    create.commit().await.unwrap();
    create.dispose().unwrap();
    let old_id = registry.rows()[0].id;
    let deleting = owner.create_transaction().unwrap();
    owner
        .remove(
            deleting.clone(),
            "fabric:/replace".into(),
            None,
            Cancellation::default(),
        )
        .await
        .unwrap(); // retains old write lock
    let entered = Completion::new();
    let release = Completion::new();
    *registry.metadata.disposed_lock_pause.lock().unwrap() =
        Some((entered.clone(), release.clone()));
    let waiting = owner.create_transaction().unwrap();
    let removing = owner.remove(
        waiting.clone(),
        "fabric:/replace".into(),
        None,
        Cancellation::default(),
    );
    until(|| {
        !registry.metadata.locks()["fabric:/replace"]
            .grants
            .lock()
            .unwrap()
            .writers
            .is_empty()
    })
    .await;
    deleting.commit().await.unwrap();
    deleting.dispose().unwrap(); // disposed-lock retry pauses while real replacement wins
    entered.wait().await.as_ref().clone().unwrap();
    let replacing = owner.create_transaction().unwrap();
    owner
        .add(
            replacing.clone(),
            "fabric:/replace".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    replacing.commit().await.unwrap();
    replacing.dispose().unwrap();
    let (new_row, current) = registry
        .metadata
        .lookup_metadata("fabric:/replace")
        .unwrap();
    assert_ne!(new_row.id, old_id);
    let current_pointer = Arc::as_ptr(&current) as *const () as usize;
    release.complete(Ok(()));
    removing.await.unwrap();
    assert_eq!(
        fixture
            .providers
            .state
            .lock()
            .unwrap()
            .prepared_objects
            .last()
            .copied(),
        Some(current_pointer)
    );
    {
        let entries = owner.logging.state_manager.metadata.entries.lock().unwrap();
        assert_eq!(
            entries[&new_row.id].deleting_by,
            Some(waiting.get_transaction_id())
        );
        assert_eq!(entries[&old_id].deleting_by, None);
    }
    waiting.commit().await.unwrap();
    waiting.dispose().unwrap();
    assert!(Status::NameDoesNotExist.matches(&owner.get("fabric:/replace").err().unwrap()));
    assert_eq!(
        registry
            .rows()
            .iter()
            .filter(|r| r.mode == ProviderMode::DelayDelete)
            .count(),
        2
    );
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_remove_metadata_disappearance_returns_not_found_without_panic() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let create = owner.create_transaction().unwrap();
    owner
        .add(
            create.clone(),
            "fabric:/vanish".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    create.commit().await.unwrap();
    create.dispose().unwrap();
    let entered = Completion::new();
    let release = Completion::new();
    *fixture
        .runtime
        .state_manager
        .remove_discovery_pause
        .lock()
        .unwrap() = Some((entered.clone(), release.clone()));
    let waiting = owner.create_transaction().unwrap();
    let removing = owner.remove(
        waiting.clone(),
        "fabric:/vanish".into(),
        None,
        Cancellation::default(),
    );
    entered.wait().await.as_ref().clone().unwrap();
    let deleting = owner.create_transaction().unwrap();
    owner
        .remove(
            deleting.clone(),
            "fabric:/vanish".into(),
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    deleting.commit().await.unwrap();
    deleting.dispose().unwrap();
    release.complete(Ok(()));
    assert!(Status::NameDoesNotExist.matches(&removing.await.unwrap_err()));
    waiting.dispose().unwrap();
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wide_discovery_bounds_factory_captures_before_transient_or_lsn() {
    let fixture = Fixture::start().await;
    fixture.providers.state.lock().unwrap().fanout = 10_000;
    let owner = &fixture.runtime;
    let transaction = owner.create_transaction().unwrap();
    let before = owner.logging.tail();
    assert!(Status::InsufficientResources.matches(
        &owner
            .add(
                transaction.clone(),
                "fabric:/wide".into(),
                "fixture".into(),
                None,
                None,
                Cancellation::default()
            )
            .await
            .unwrap_err()
    ));
    assert_eq!(
        fixture.providers.state.lock().unwrap().arguments.len(),
        64,
        "root plus children are bounded before next factory capture"
    );
    assert!(fixture
        .runtime
        .state_manager
        .metadata
        .pending_ids()
        .is_empty());
    assert!(fixture.runtime.state_manager.metadata.locks().is_empty());
    assert_eq!(owner.logging.tail(), before);
    transaction.dispose().unwrap();
    fixture.close().await;
}

async fn replay_registry(
    fixture: &Fixture,
    kind: ApplyType,
    lsn: i64,
) -> Result<Option<Arc<dyn OperationContext>>> {
    use crate::{
        internal::IStateProviderManager,
        kernel::{named, state_manager::REGISTRY_ID},
    };
    let transaction = Transaction::replay(1000 + lsn)?;
    transaction.set_commit_sequence_number(lsn)?;
    let metadata = RegistryOperation {
        id: 12,
        name: "fabric:/replay".into(),
        kind,
    }
    .encode()?;
    let redo = if kind == ApplyType::Insert {
        Some(
            InsertRedo {
                parent: 0,
                type_name: "fixture".into(),
                initialization: None,
            }
            .encode()?,
        )
    } else {
        None
    };
    fixture
        .runtime
        .logging
        .state_manager
        .apply(
            lsn,
            transaction,
            ApplyContext::SecondaryRedo,
            Some(named::encode(REGISTRY_ID, Some(&metadata))?),
            redo,
        )
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn change_handler_error_releases_the_secondary_name_lock_after_apply() {
    let f = Fixture::replica(uuid::Uuid::new_v4(), 2, ReplicaRole::IdleSecondary).await;
    f.providers.subscribe(f.runtime.as_ref());
    f.providers.state.lock().unwrap().fail_added = true;
    assert!(matches!(
        replay_registry(&f, ApplyType::Insert, 2).await,
        Err(Error::InvalidInput("controlled Add notification failure"))
    ));
    let registry = &f.runtime.state_manager;
    assert!(registry.lookup("fabric:/replay").is_ok());
    let read = registry
        .metadata
        .acquire(
            "fabric:/replay",
            12,
            2000,
            LockKind::Read,
            Some(Duration::ZERO),
        )
        .await
        .unwrap();
    read.unlock().unwrap();
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secondary_registry_apply_holds_name_until_unlock_but_duplicates_are_noops() {
    use crate::internal::IStateProviderManager;
    let fixture = Fixture::replica(uuid::Uuid::new_v4(), 2, ReplicaRole::IdleSecondary).await;
    let registry = &fixture.runtime.state_manager;
    fixture.providers.subscribe(fixture.runtime.as_ref());
    for (kind, lsn) in [(ApplyType::Insert, 2), (ApplyType::Delete, 3)] {
        let context = replay_registry(&fixture, kind, lsn)
            .await
            .unwrap()
            .expect("secondary name lock");
        let blocked = registry
            .metadata
            .acquire(
                "fabric:/replay",
                12,
                2000,
                LockKind::Read,
                Some(Duration::ZERO),
            )
            .await;
        assert!(matches!(blocked, Err(error) if Status::Timeout.matches(&error)));
        fixture
            .runtime
            .logging
            .state_manager
            .unlock(context.as_ref())
            .unwrap();
        let read = registry
            .metadata
            .acquire(
                "fabric:/replay",
                12,
                2000,
                LockKind::Read,
                Some(Duration::ZERO),
            )
            .await
            .unwrap();
        read.unlock().unwrap();
        assert!(replay_registry(&fixture, kind, lsn)
            .await
            .unwrap()
            .is_none());
    }
    assert_eq!(
        fixture.providers.changes(),
        [
            ("fabric:/replay".into(), "added".into()),
            ("fabric:/replay".into(), "removed".into()),
        ]
    );
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secondary_insert_recovery_failure_closes_before_return_without_publishing_metadata() {
    let fixture = Fixture::replica(uuid::Uuid::new_v4(), 2, ReplicaRole::IdleSecondary).await;
    let providers = fixture.providers.clone();
    providers.state.lock().unwrap().fail_recover = true;
    let registry = &fixture.runtime.state_manager;
    let error = replay_registry(&fixture, ApplyType::Insert, 2)
        .await
        .err()
        .unwrap();
    assert!(matches!(
        error,
        Error::InvalidInput("controlled registry Recover failure")
    ));
    let before_close = providers.state.lock().unwrap().events.clone();
    let rows = registry.rows();
    assert!(registry.metadata.locks().is_empty());
    fixture.close().await;
    assert_eq!(
        before_close
            .iter()
            .map(|(_, event)| event.as_str())
            .collect::<Vec<_>>(),
        ["initialize", "open", "recover", "close"]
    );
    assert_eq!(providers.state.lock().unwrap().events, before_close);
    assert!(rows.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_open_failure_closes_once_and_abort_fallback() {
    let fixture = Fixture::start().await;
    fixture.providers.state.lock().unwrap().fail_recover = true;
    fixture.providers.state.lock().unwrap().fail_close = true;
    let transaction = fixture.runtime.create_transaction().unwrap();
    fixture
        .runtime
        .add(
            transaction.clone(),
            "fabric:/fail".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    assert!(Status::TransactionAborted.matches(&transaction.commit().await.unwrap_err()));
    transaction.dispose().unwrap();
    assert!(fixture.runtime.state_manager.rows().is_empty());
    assert!(fixture
        .runtime
        .state_manager
        .metadata
        .pending_ids()
        .is_empty());
    let events = fixture.providers.state.lock().unwrap().events.clone();
    assert_eq!(
        events.iter().map(|(_, e)| e.as_str()).collect::<Vec<_>>(),
        ["initialize", "open", "recover", "close", "abort"]
    );
    let providers = fixture.providers.clone();
    fixture.close().await;
    assert_eq!(
        providers
            .state
            .lock()
            .unwrap()
            .events
            .iter()
            .filter(|(_, e)| e == "close")
            .count(),
        1
    );
}

#[test]
fn provider_names_follow_kuri_fields_not_generic_url_rules() {
    for name in [
        "foo:",
        "foo-2://",
        "a+1.b:relative/path",
        "fabric:/a//b/",
        "fabric:/-._~!$&'()*+,;=:@%{}<>^",
        "fabric:/StateManager#fragment",
        "fabric:/statemanager",
        "foo://[fe80::1]:4294967295/path",
        "foo://[abc",
        "foo://host name/path?not a parameter#more text",
        "foo:?key=\u{2603}",
    ] {
        StateManager::validate_name(name).unwrap_or_else(|e| panic!("{name}: {e:?}"));
    }
    for name in [
        "",
        "schemaless",
        "1bad:/path",
        "bad_scheme:/path",
        "fabric:/StateManager",
        "fabric:/a b",
        "fabric:/a\\b",
        "fabric:/a|b",
        "fabric:/\u{2603}",
        "fabric:/a[1]",
        "foo://host:",
        "foo://host:+1",
        "foo://host:4294967296",
        "foo://[xyz]:80",
        "foo://[::1]extra",
        "foo://host/path?x=\0",
    ] {
        assert_eq!(
            StateManager::validate_name(name).unwrap_err().native_code(),
            Some(0x80071bbeu32 as i32 as i64),
            "{name:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_rejects_bad_paths_before_mutation_and_preserves_raw_uri_identity() {
    let f = Fixture::start().await;
    let owner = &f.runtime;
    let tx = owner.create_transaction().unwrap();
    let before = owner.logging.tail();
    let bad = "fabric:/bad[path]";
    let invalid = Some(0x80071bbeu32 as i32 as i64);
    assert_eq!(owner.get(bad).err().unwrap().native_code(), invalid);
    assert_eq!(
        owner
            .get_or_add(
                tx.clone(),
                bad.into(),
                "fixture".into(),
                None,
                None,
                Cancellation::default()
            )
            .await
            .err()
            .unwrap()
            .native_code(),
        invalid
    );
    assert_eq!(
        owner
            .remove(tx.clone(), bad.into(), None, Cancellation::default())
            .await
            .unwrap_err()
            .native_code(),
        invalid
    );
    assert!(owner.state_manager.metadata.locks().is_empty());
    assert!(f.providers.state.lock().unwrap().arguments.is_empty());
    assert_eq!(owner.logging.tail(), before);

    let name = "custom:/%41?q=two words";
    owner
        .add(
            tx.clone(),
            name.into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    tx.dispose().unwrap();
    assert_eq!(owner.get(name).unwrap().get_name(), name);
    assert!(Status::NameDoesNotExist.matches(&owner.get("custom:/A?q=two words").err().unwrap()));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_provider_uri_cannot_enter_through_replay_or_copy() {
    use crate::{
        internal::IStateProviderManager,
        kernel::{named, state_manager::REGISTRY_ID},
    };

    let f = Fixture::replica(uuid::Uuid::new_v4(), 2, ReplicaRole::IdleSecondary).await;
    let state = &f.runtime.state_manager;
    let bad = StateManager::new_row(7, "foo://host:bad".into(), "fixture".into(), None, 0);
    let (metadata, redo) = bad.insert_data().unwrap();
    let invalid = Some(0x80071bbeu32 as i32 as i64);
    assert_eq!(
        state
            .preflight(Some(&metadata), Some(&redo))
            .unwrap_err()
            .native_code(),
        invalid
    );
    let transaction = Transaction::replay_object(1002);
    transaction.set_commit_sequence_number(2).unwrap();
    let replay = state
        .apply(
            2,
            transaction,
            ApplyContext::SecondaryRedo,
            Some(named::encode(REGISTRY_ID, Some(&metadata)).unwrap()),
            Some(redo),
        )
        .await;
    assert_eq!(replay.err().unwrap().native_code(), invalid);
    assert!(state.metadata.locks().is_empty());
    let good = StateManager::new_row(8, "foo:/valid".into(), "fixture".into(), None, 0);
    let packets = registry_codec::encode_copy(vec![good, bad]).unwrap();
    state.begin_setting_current_state().await.unwrap();
    state
        .set_current_state(0, named::encode_copy(REGISTRY_ID, &packets[0]).unwrap())
        .await
        .unwrap();
    let error = state
        .set_current_state(1, named::encode_copy(REGISTRY_ID, &packets[1]).unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.native_code(), invalid);
    assert!(f.providers.state.lock().unwrap().arguments.is_empty());
    assert!(state.rows().is_empty());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_add_retains_transient_until_dispose_and_invalid_no_mutation() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let transaction = owner.create_transaction().unwrap();
    let before = owner.logging.tail();
    let cancel = Cancellation::default();
    cancel.cancel();
    assert!(Status::Cancelled.matches(
        &owner
            .add(
                transaction.clone(),
                "fabric:/cancel".into(),
                "fixture".into(),
                None,
                None,
                cancel
            )
            .await
            .unwrap_err()
    ));
    assert_eq!(owner.logging.tail(), before);
    assert_eq!(
        fixture.runtime.state_manager.metadata.pending_ids().len(),
        1,
        "native cancellation happens at ReplicateAsync after transient mutation"
    );
    transaction.dispose().unwrap();
    assert!(fixture
        .runtime
        .state_manager
        .metadata
        .pending_ids()
        .is_empty());
    let invalid = owner.create_transaction().unwrap();
    assert!(owner
        .add(
            invalid.clone(),
            "fabric:/StateManager".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default()
        )
        .await
        .is_err());
    assert_eq!(owner.logging.tail(), before);
    assert!(fixture
        .runtime
        .state_manager
        .metadata
        .pending_ids()
        .is_empty());
    let metadata = RegistryOperation {
        id: 999,
        name: "fabric:/raw".into(),
        kind: ApplyType::Insert,
    }
    .encode()
    .unwrap();
    let redo = InsertRedo {
        type_name: "fixture".into(),
        parent: 0,
        initialization: None,
    }
    .encode()
    .unwrap();
    assert!(Status::InvalidParameter.matches(
        &fixture
            .runtime
            .state_manager
            .preflight(Some(&metadata), Some(&redo))
            .unwrap_err()
    ));
    invalid.dispose().unwrap();
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_retry_timeout_and_existing_get_ignores_cancelled_lock_token() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let transaction = owner.create_transaction().unwrap();
    let before = owner.logging.tail();
    owner
        .logging
        .script_throttle([Err(Status::ServiceTooBusy.error())]);
    let error = owner
        .add(
            transaction.clone(),
            "fabric:/retry/tree".into(),
            "fixture".into(),
            None,
            Some(Duration::ZERO),
            Cancellation::default(),
        )
        .await
        .unwrap_err();
    assert!(Status::Timeout.matches(&error), "timeout is checked after classified AddOperation failure, not before successful first cache");
    assert_eq!(owner.logging.tail(), before);
    assert_eq!(
        fixture.runtime.state_manager.metadata.pending_ids().len(),
        2
    );
    transaction.dispose().unwrap();
    assert!(fixture
        .runtime
        .state_manager
        .metadata
        .pending_ids()
        .is_empty());
    let create = owner.create_transaction().unwrap();
    owner
        .add(
            create.clone(),
            "fabric:/existing".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    create.commit().await.unwrap();
    let reader = owner.create_transaction().unwrap();
    let cancelled = Cancellation::default();
    cancelled.cancel();
    let lookup = owner.get_or_add(
        reader.clone(),
        "fabric:/existing".into(),
        "ignored".into(),
        None,
        None,
        cancelled,
    );
    create.dispose().unwrap();
    assert!(lookup.await.unwrap().already_exists, "native metadata lock ignores token and existing GetOrAdd has no replicate cancellation check");
    reader.dispose().unwrap();
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_waits_owned_prepare_for_remove_callback() {
    let fixture = Fixture::start().await;
    let runtime = fixture.runtime.clone();
    let create = runtime.create_transaction().unwrap();
    runtime
        .add(
            create.clone(),
            "fabric:/closing".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    create.commit().await.unwrap();
    create.dispose().unwrap();
    let gate = Completion::new();
    fixture.providers.state.lock().unwrap().prepare_gate = Some(gate.clone());
    let remove = runtime.create_transaction().unwrap();
    let observer = runtime.remove(
        remove.clone(),
        "fabric:/closing".into(),
        None,
        Cancellation::default(),
    );
    assert!(fixture
        .providers
        .state
        .lock()
        .unwrap()
        .events
        .iter()
        .any(|(_, e)| e == "prepare-remove"));
    let shutdown = tokio::task::spawn_blocking(move || drop(fixture.host));
    until(|| runtime.logging.gate().is_err()).await;
    assert!(!runtime.cleanup_done.is_completed());
    assert!(!fixture
        .providers
        .state
        .lock()
        .unwrap()
        .events
        .iter()
        .any(|(_, e)| e == "close"));
    gate.complete(Ok(()));
    assert!(
        observer.await.is_err(),
        "terminal authority rejects later admission, not an invented successful Remove"
    );
    remove.dispose().unwrap();
    runtime.cleanup_done.wait().await.as_ref().clone().unwrap();
    shutdown.await.unwrap();
    assert_eq!(
        fixture
            .providers
            .state
            .lock()
            .unwrap()
            .events
            .iter()
            .filter(|(_, e)| e == "close")
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_writer_precedes_later_readers() {
    let fixture = Fixture::start().await;
    let owner = &fixture.runtime;
    let create = owner.create_transaction().unwrap();
    owner
        .add(
            create.clone(),
            "fabric:/queue".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    create.commit().await.unwrap();
    create.dispose().unwrap();
    let read = owner.create_transaction().unwrap();
    owner
        .get_or_add(
            read.clone(),
            "fabric:/queue".into(),
            "ignored".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    let writer = owner.create_transaction().unwrap();
    let removing = owner.remove(
        writer.clone(),
        "fabric:/queue".into(),
        None,
        Cancellation::default(),
    );
    let later = owner.create_transaction().unwrap();
    let reading = owner.get_or_add(
        later.clone(),
        "fabric:/queue".into(),
        "ignored".into(),
        None,
        None,
        Cancellation::default(),
    );
    let lock = fixture.runtime.state_manager.metadata.locks()["fabric:/queue"].clone();
    assert_eq!(lock.grants.lock().unwrap().writers.len(), 1);
    assert_eq!(lock.grants.lock().unwrap().waiting_readers.len(), 1);
    read.dispose().unwrap();
    removing.await.unwrap();
    assert!(lock
        .grants
        .lock()
        .unwrap()
        .writer
        .is_some_and(|(tx, _)| tx == writer.get_transaction_id()));
    assert!(!lock
        .grants
        .lock()
        .unwrap()
        .readers
        .contains_key(&later.get_transaction_id()));
    writer.abort().unwrap();
    writer.dispose().unwrap();
    assert!(reading.await.unwrap().already_exists);
    later.dispose().unwrap();
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_created_hierarchy_full_copies_then_promoted_id_advances() {
    let partition = uuid::Uuid::new_v4();
    let source = Fixture::replica(partition, 1, ReplicaRole::Primary).await;
    let create = source.runtime.create_transaction().unwrap();
    source
        .runtime
        .add(
            create.clone(),
            "fabric:/copied/tree".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    create.commit().await.unwrap();
    create.dispose().unwrap();
    let checkpoint = source
        .runtime
        .checkpoints()
        .start_checkpoint(false)
        .unwrap()
        .unwrap();
    checkpoint.finished.wait().await.as_ref().clone().unwrap();
    let target = Fixture::replica(partition, 2, ReplicaRole::IdleSecondary).await;
    target.providers.subscribe(target.runtime.as_ref());
    source.build(&target).await;
    assert_eq!(
        target.providers.changes(),
        [("fabric:/copied/tree".into(), "rebuilt".into()),]
    );
    target
        .runtime
        .unregister_state_manager_change_handler()
        .unwrap();
    target
        .runtime
        .unregister_transaction_change_handler()
        .unwrap();
    let original = source.runtime.state_manager.rows();
    let copied = target.runtime.state_manager.rows();
    assert_eq!(original.len(), 3);
    assert_eq!(
        copied
            .iter()
            .map(|r| (r.id, r.parent, &r.name))
            .collect::<Vec<_>>(),
        original
            .iter()
            .map(|r| (r.id, r.parent, &r.name))
            .collect::<Vec<_>>()
    );
    let copied_high = copied.iter().map(|r| r.id).max().unwrap();
    target.host.change_role(ReplicaRole::Primary).await.unwrap();
    target
        .host
        .configure(NativeReplicaSetConfiguration {
            epoch: Epoch {
                data_loss_number: 1,
                configuration_number: 1 << 32,
            },
            write_quorum: 1,
            replicas: vec![],
            local_member: true,
        })
        .await
        .unwrap();
    let create = target.runtime.create_transaction().unwrap();
    target
        .runtime
        .add(
            create.clone(),
            "fabric:/promoted".into(),
            "fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    create.commit().await.unwrap();
    create.dispose().unwrap();
    let next = target
        .runtime
        .state_manager
        .rows()
        .into_iter()
        .find(|r| r.name == "fabric:/promoted")
        .unwrap();
    assert!(
        next.id > copied_high,
        "native signed 100ns/high-water identity survives Full and promotion"
    );
    assert_eq!(target.providers.changes().len(), 1);
    source.close().await;
    target.close().await;
}
