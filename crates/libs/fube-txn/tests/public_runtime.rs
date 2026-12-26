//! External SDK behavioral witness over registered, native-issued in-process
//! lower integration. No private kernels/PointProvider; no native binary claim.
use fube_data::{extensions::ReplicationEndpointOptions, Settings};
use fube_rap_test_support as rap;
use fube_runtime::{
    extensions::{
        EpochDomains, NativeIntegrationProvider, NativeReplicaDescriptor,
        NativeReplicaSetConfiguration, NativeRuntimeIntegration, ReplicationProgress,
    },
    IPrimaryReplicator, IReplicator, IStatefulServiceFactory, IStatefulServiceReplica, OpenMode,
    ReplicaInformation, ReplicaSetConfig, ReplicaSetQuorumMode,
};
use fube_txn::*;
use std::{
    collections::{BTreeMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use tokio::sync::oneshot;
#[path = "support/partition_access.rs"]
mod partition_access;
#[path = "support/provider_recovery.rs"]
mod provider_recovery;
use partition_access::{AccessPartition, WriteAccess};

type Events = Arc<Mutex<Vec<String>>>;
#[derive(Default)]
struct Providers {
    events: Events,
    objects: Mutex<BTreeMap<String, Arc<Provider>>>,
    recovery: Option<Arc<provider_recovery::Host>>,
}
struct Provider {
    id: i64,
    name: String,
    events: Events,
    state: Mutex<Vec<u8>>,
    prepared: Mutex<Vec<u8>>,
    completed: Mutex<Vec<u8>>,
    apply_gate: Mutex<Option<Arc<ApplyGate>>>,
    recovery: Option<Arc<provider_recovery::Host>>,
}
#[derive(Default)]
struct ApplyGate {
    entered: tokio::sync::Notify,
    entered_flag: AtomicBool,
    release: tokio::sync::Notify,
    released: AtomicBool,
}
impl ApplyGate {
    fn release(&self) {
        self.released.store(true, Ordering::Release);
        self.release.notify_waiters();
    }
}
struct ReleaseApply(Arc<ApplyGate>);
impl Drop for ReleaseApply {
    fn drop(&mut self) {
        self.0.release();
    }
}
impl Provider {
    fn event(&self, event: impl AsRef<str>) {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:{}", self.name, event.as_ref()));
    }
}
impl IStateProvider2Factory for Providers {
    fn create(&self, args: &FactoryArguments) -> Result<Arc<dyn IStateProvider2>> {
        assert!(args.state_provider_id > 0);
        assert_eq!(args.type_name, "byte-fixture");
        if let Some(host) = &self.recovery {
            host.check_factory(args);
        }
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:factory", args.name));
        let provider = Arc::new(Provider {
            id: args.state_provider_id,
            name: args.name.clone(),
            events: self.events.clone(),
            state: Mutex::new(vec![]),
            prepared: Mutex::new(vec![]),
            completed: Mutex::new(vec![]),
            apply_gate: Mutex::new(None),
            recovery: self.recovery.clone(),
        });
        self.objects
            .lock()
            .unwrap()
            .insert(args.name.clone(), provider.clone());
        Ok(provider)
    }
}
struct Stream {
    queue: Mutex<VecDeque<OperationData>>,
    events: Events,
    name: String,
}
impl IOperationDataStream for Stream {
    fn get_next(&self, _: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            let result = self.queue.lock().unwrap().pop_front();
            self.events.lock().unwrap().push(format!(
                "{}:stream-{}",
                self.name,
                if result.is_some() { "data" } else { "eos" }
            ));
            Ok(result)
        })
    }
    fn dispose(&self) -> Result<()> {
        self.queue.lock().unwrap().clear();
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:stream-dispose", self.name));
        Ok(())
    }
}
struct Capture(i64);
impl OperationContext for Capture {}
macro_rules! callback {
    ($method:ident, $event:expr) => {
        fn $method(&self, _: Cancellation) -> ApiFuture<'_, ()> {
            Box::pin(async move {
                self.event($event);
                Ok(())
            })
        }
    };
}
impl IStateProvider2 for Provider {
    fn get_name(&self) -> &str {
        &self.name
    }
    fn get_children(&self, _: &str) -> Result<Vec<StateProviderInfo>> {
        self.event("discover");
        Ok(if self.name == "fabric:/public" {
            vec![StateProviderInfo {
                name: "fabric:/public/child".into(),
                type_name: "byte-fixture".into(),
                initialization_parameters: None,
            }]
        } else {
            vec![]
        })
    }
    fn initialize(
        &self,
        owner: Weak<dyn ITransactionalReplicator>,
        folder: &Path,
        children: Option<&[Arc<dyn IStateProvider2>]>,
    ) -> Result<()> {
        assert!(owner.upgrade().is_some());
        if let Some(host) = &self.recovery {
            host.check_initialize(self.id, &owner, folder);
        }
        if self.name == "fabric:/public" {
            let children = children.unwrap();
            assert_eq!(children.len(), 1);
            assert_eq!(children[0].get_name(), "fabric:/public/child");
        } else {
            assert!(children.is_none());
        }
        self.event("initialize");
        Ok(())
    }
    fn open(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event("open");
            if let Some(host) = &self.recovery {
                host.open(self.id).await?;
            }
            Ok(())
        })
    }
    fn change_role(&self, role: ReplicaRole, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event(format!("role-{role:?}"));
            Ok(())
        })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event("close");
            if self.recovery.is_some() && self.id == 1 {
                tokio::task::yield_now().await;
            }
            Ok(())
        })
    }
    fn abort(&self) {
        self.event("abort");
    }
    fn prepare_checkpoint(&self, _: i64) -> Result<()> {
        *self.prepared.lock().unwrap() = self.state.lock().unwrap().clone();
        self.event("prepare");
        Ok(())
    }
    callback!(perform_checkpoint, "perform");
    fn complete_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            if let Some(host) = &self.recovery {
                host.complete(self.id)?;
            }
            *self.completed.lock().unwrap() = self.prepared.lock().unwrap().clone();
            self.event("complete");
            if self.recovery.is_some() && self.id == 1 {
                tokio::task::yield_now().await;
            }
            Ok(())
        })
    }
    fn recover_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event("recover");
            if let Some(host) = &self.recovery {
                if self.id == 1 {
                    tokio::task::yield_now().await;
                }
                *self.state.lock().unwrap() = host.recover(self.id)?;
            }
            Ok(())
        })
    }
    fn backup_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Error::InvalidInput("fixture backup unsupported")) })
    }
    fn restore_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Error::InvalidInput("fixture restore unsupported")) })
    }
    callback!(remove_state, "remove");
    fn get_current_state(&self) -> Result<Option<Arc<dyn IOperationDataStream>>> {
        self.event("get-copy");
        if self.name.ends_with("/absent") {
            return Ok(None);
        }
        Ok(Some(Arc::new(Stream {
            // Some(empty) is DATA, not None stream or EOS.
            queue: Mutex::new(VecDeque::from([
                OperationData::new(vec![])?,
                OperationData::new(vec![self.completed.lock().unwrap().clone()])?,
            ])),
            events: self.events.clone(),
            name: self.name.clone(),
        })))
    }
    fn begin_setting_current_state(&self) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.state.lock().unwrap().clear();
            self.event("begin");
            Ok(())
        })
    }
    fn set_current_state(
        &self,
        ordinal: i64,
        data: OperationData,
        _: Cancellation,
    ) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event(format!("set-{ordinal}-{}", data.bytes()));
            if data.bytes() > 0 {
                *self.state.lock().unwrap() = data.segments()[0].to_vec();
            }
            Ok(())
        })
    }
    callback!(end_setting_current_state, "end");
    fn prepare_for_remove(
        &self,
        _: Arc<dyn TransactionBase>,
        _: Cancellation,
    ) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.event("prepare-remove");
            Ok(())
        })
    }
    fn apply(
        &self,
        lsn: i64,
        tx: Arc<dyn TransactionBase>,
        context: ApplyContext,
        metadata: Option<OperationData>,
        data: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>> {
        Box::pin(async move {
            assert!(lsn > 0);
            assert!(tx.get_commit_sequence_number() >= lsn);
            if self.recovery.is_some() {
                assert_eq!(context, ApplyContext::RecoveryRedo);
                assert!(!tx.get_is_primary_transaction());
                assert_eq!(tx.get_state(), TransactionState::Active);
                assert_eq!(metadata.unwrap().to_segments(), [vec![], vec![7]]);
                self.event(format!(
                    "redo-{}-{lsn}-{}",
                    tx.get_transaction_id(),
                    tx.get_commit_sequence_number()
                ));
            }
            let data = data.ok_or(Error::InvalidInput("fixture redo required"))?;
            let gate = self.apply_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                self.event(format!("apply-enter-{lsn}"));
                gate.entered_flag.store(true, Ordering::Release);
                gate.entered.notify_waiters();
                loop {
                    let released = gate.release.notified();
                    if gate.released.load(Ordering::Acquire) {
                        break;
                    }
                    released.await;
                }
            }
            self.state.lock().unwrap().push(data.segments()[0][0]);
            self.event(format!("apply-{lsn}"));
            Ok(Some(Arc::new(Capture(lsn)) as Arc<dyn OperationContext>))
        })
    }
    fn unlock(&self, context: &dyn OperationContext) -> Result<()> {
        let context = (context as &dyn std::any::Any)
            .downcast_ref::<Capture>()
            .unwrap();
        self.event(format!("unlock-{}", context.0));
        if let Some(host) = &self.recovery {
            host.unlock(self.id)?;
        }
        Ok(())
    }
}
struct DataLoss(Events);
impl IDataLossHandler for DataLoss {
    fn data_loss(&self, _: Cancellation) -> ApiFuture<'_, bool> {
        Box::pin(async move {
            self.0.lock().unwrap().push("data-loss-callback".into());
            Ok(false)
        })
    }
}
#[derive(Default)]
struct ControlCalls {
    events: Mutex<Vec<String>>,
    fail_after_build: AtomicBool,
}
#[derive(Clone)]
struct PublicControl {
    inner: Arc<dyn IPrimaryReplicator>,
    calls: Arc<ControlCalls>,
}
impl PublicControl {
    fn event(&self, value: impl Into<String>) {
        self.calls.events.lock().unwrap().push(value.into());
    }
}
impl IReplicator for PublicControl {
    fn open(&self, cancel: Cancellation) -> ApiFuture<'_, String> {
        self.event("open");
        self.inner.open(cancel)
    }
    fn change_role(
        &self,
        epoch: Epoch,
        role: ReplicaRole,
        cancel: Cancellation,
    ) -> ApiFuture<'_, ()> {
        self.event(format!("role-{role:?}"));
        self.inner.change_role(epoch, role, cancel)
    }
    fn update_epoch(&self, epoch: Epoch, cancel: Cancellation) -> ApiFuture<'_, ()> {
        self.event(format!("epoch-{}", epoch.configuration_number));
        self.inner.update_epoch(epoch, cancel)
    }
    fn get_current_progress(&self) -> Result<i64> {
        self.event("progress");
        self.inner.get_current_progress()
    }
    fn get_catch_up_capability(&self) -> Result<i64> {
        self.event("capability");
        self.inner.get_catch_up_capability()
    }
    fn close(&self, cancel: Cancellation) -> ApiFuture<'_, ()> {
        self.event("close");
        self.inner.close(cancel)
    }
    fn abort(&self) {
        self.event("abort");
        self.inner.abort();
    }
}
impl IPrimaryReplicator for PublicControl {
    fn on_data_loss(&self, cancel: Cancellation) -> ApiFuture<'_, bool> {
        self.event("data-loss");
        self.inner.on_data_loss(cancel)
    }
    fn update_catch_up_replica_set_configuration(
        &self,
        current: ReplicaSetConfig,
        previous: ReplicaSetConfig,
    ) -> Result<()> {
        self.event("catch-up-configuration");
        self.inner
            .update_catch_up_replica_set_configuration(current, previous)
    }
    fn update_current_replica_set_configuration(&self, current: ReplicaSetConfig) -> Result<()> {
        self.event("current-configuration");
        self.inner.update_current_replica_set_configuration(current)
    }
    fn wait_for_catch_up_quorum(
        &self,
        mode: ReplicaSetQuorumMode,
        cancel: Cancellation,
    ) -> ApiFuture<'_, ()> {
        self.event("quorum");
        self.inner.wait_for_catch_up_quorum(mode, cancel)
    }
    fn build_replica(
        &self,
        replica: ReplicaInformation,
        cancel: Cancellation,
    ) -> ApiFuture<'_, ()> {
        self.event("build");
        // Eager ordinary delegation; no capture/issuance/proof inspection.
        let lower = self.inner.build_replica(replica, cancel);
        Box::pin(async move {
            lower.await?;
            self.event("build-completed");
            if self.calls.fail_after_build.swap(false, Ordering::AcqRel) {
                return Err(Error::Remote {
                    code: 0x80004005u32 as i32 as i64,
                    message: "public observer rejects actual completed Build".into(),
                });
            }
            Ok(())
        })
    }
    fn remove_replica(&self, id: i64) -> Result<()> {
        self.event(format!("remove-{id}"));
        self.inner.remove_replica(id)
    }
}
type Created = Arc<
    Mutex<
        Option<
            oneshot::Sender<(
                Arc<TransactionalReplicator>,
                NativeRuntimeIntegration,
                PublicControl,
            )>,
        >,
    >,
>;
struct Factory {
    access: Option<Arc<WriteAccess>>,
    native: NativeIntegrationProvider,
    providers: Arc<Providers>,
    created: Created,
    delegating: bool,
    settings: Settings,
}
struct Replica {
    access: Option<Arc<WriteAccess>>,
    native: NativeRuntimeIntegration,
    providers: Arc<Providers>,
    created: Created,
    owner: Mutex<Option<Arc<TransactionalReplicator>>>,
    delegating: bool,
    settings: Settings,
}
impl IStatefulServiceFactory for Factory {
    fn create_replica(
        &self,
        _: String,
        _: String,
        _: &[u8],
        partition: uuid::Uuid,
        id: i64,
    ) -> Result<Box<dyn IStatefulServiceReplica>> {
        Ok(Box::new(Replica {
            access: self.access.clone(),
            native: self.native.capture(partition, id)?,
            providers: self.providers.clone(),
            created: self.created.clone(),
            owner: Mutex::new(None),
            delegating: self.delegating,
            settings: self.settings.clone(),
        }))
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
            let partition: Arc<dyn IStatefulServicePartition> = match &self.access {
                Some(access) => Arc::new(AccessPartition {
                    inner: partition,
                    access: access.clone(),
                }),
                None => partition,
            };
            let owner = TransactionalReplicator::create(
                partition,
                self.native.clone(),
                ReplicationEndpointOptions {
                    listen_address: "127.0.0.1:0".into(),
                    advertised_ip: None,
                    actor_incarnation: uuid::Uuid::new_v4(),
                },
                self.settings.clone(),
                self.providers.clone(),
                Arc::new(DataLoss(self.providers.events.clone())),
                TransactionalReplicatorSettings {
                    work_folder: PathBuf::from("public-fixture"),
                    ..Default::default()
                },
            )?;
            let inner = owner.replicator();
            let inner: Arc<dyn IPrimaryReplicator> = if self.delegating {
                Arc::new(rap::DelegatingPrimary(inner))
            } else {
                inner
            };
            let control = PublicControl {
                inner,
                calls: Arc::new(ControlCalls::default()),
            };
            *self.owner.lock().unwrap() = Some(owner.clone());
            if let Some(send) = self.created.lock().unwrap().take() {
                let _ = send.send((owner, self.native.clone(), control.clone()));
            }
            Ok(Box::new(control) as Box<dyn IPrimaryReplicator>)
        })
    }
    fn change_role(&self, _: ReplicaRole, _: Cancellation) -> ApiFuture<'_, String> {
        // Logging/provider controls enter through the returned public composite.
        Box::pin(async { Ok("model://public-txn".into()) })
    }
    fn close(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn abort(&self) {}
}
struct Fixture {
    host: Arc<rap::Host>,
    owner: Arc<TransactionalReplicator>,
    native: NativeRuntimeIntegration,
    providers: Arc<Providers>,
    control: PublicControl,
}
impl Fixture {
    async fn start(partition: uuid::Uuid, id: i64, role: ReplicaRole, delegating: bool) -> Self {
        Self::start_using(
            partition,
            id,
            role,
            delegating,
            Settings {
                provider_operations: 1,
                ..Settings::default()
            },
        )
        .await
    }
    async fn start_using(
        partition: uuid::Uuid,
        id: i64,
        role: ReplicaRole,
        delegating: bool,
        settings: Settings,
    ) -> Self {
        Self::start_using_access(partition, id, role, delegating, settings, None).await
    }
    async fn start_using_access(
        partition: uuid::Uuid,
        id: i64,
        role: ReplicaRole,
        delegating: bool,
        settings: Settings,
        access: Option<Arc<WriteAccess>>,
    ) -> Self {
        let providers = Arc::new(Providers::default());
        let input = providers.clone();
        let (send, receive) = oneshot::channel();
        let host = rap::Host::start(partition, id, role, move |native| {
            Box::new(Factory {
                access,
                native,
                providers: input,
                created: Arc::new(Mutex::new(Some(send))),
                delegating,
                settings,
            })
        })
        .await;
        let (owner, native, control) = receive.await.unwrap();
        Self {
            host,
            owner,
            native,
            providers,
            control,
        }
    }
    fn provider(&self, name: &str) -> Arc<Provider> {
        self.providers.objects.lock().unwrap()[name].clone()
    }
    async fn configure(&self, replicas: Vec<NativeReplicaDescriptor>) {
        self.host
            .configure(NativeReplicaSetConfiguration {
                epoch: Epoch {
                    data_loss_number: 1,
                    configuration_number: 1 << 32,
                },
                write_quorum: 1 + replicas.len(),
                replicas,
                local_member: true,
            })
            .await
            .unwrap();
    }
    fn descriptor(&self) -> NativeReplicaDescriptor {
        let identity = self.native.identity();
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
            address: self.host.replication_address().unwrap(),
            progress: ReplicationProgress { first: 1, last: 1 },
        }
    }
    async fn add(&self, name: &str) {
        let root = &self.owner;
        // The election barrier can still advance the bootstrap tail after configure.
        until(|| {
            root.get_last_stable_sequence_number()
                .is_ok_and(|lsn| lsn >= 2)
        })
        .await;
        let tx = root.create_transaction().unwrap();
        let before = root.get_last_committed_sequence_number().unwrap();
        root.add(
            tx.clone(),
            name.into(),
            "byte-fixture".into(),
            None,
            Some(Duration::ZERO),
            Cancellation::default(),
        )
        .await
        .unwrap();
        if name == "fabric:/public" {
            // Discovered child+parent additions are incremental operations, not
            // one cached registry blob. The leaf case below retains no-LSN cache.
            assert!(root.get_last_committed_sequence_number().unwrap() >= before);
        } else {
            assert_eq!(root.get_last_committed_sequence_number().unwrap(), before);
        }
        assert!(
            root.get(name).is_err(),
            "first-cache is not active metadata"
        );
        self.commit_and_wait_for_idle_barrier(&tx).await;
        assert_eq!(root.get(name).unwrap().get_name(), name);
    }
    async fn commit_and_wait_for_idle_barrier(&self, tx: &Transaction) {
        tx.commit().await.unwrap();
        tx.dispose().unwrap();
        let committed = tx.get_commit_sequence_number();
        // Settle both the commit barrier and its idle stability advertisement
        // before the next operation checks that no LSN was assigned.
        until(|| {
            self.owner
                .get_last_stable_sequence_number()
                .is_ok_and(|stable| stable >= committed + 2)
        })
        .await;
    }
    async fn write(&self, name: &str, markers: &[u8], bytes: usize) {
        let root = &self.owner;
        let id = self.provider(name).id;
        let tx = root.create_transaction().unwrap();
        let input = tx.clone();
        let markers = markers.to_vec();
        self.native
            .execution()
            .try_reserve()
            .unwrap()
            .run_owned(move || {
                for marker in markers {
                    input.add_operation(
                        None,
                        None,
                        Some(OperationData::new(vec![vec![marker; bytes]])?),
                        id,
                        None,
                    )?;
                }
                Ok(())
            })
            .await
            .unwrap();
        tx.commit().await.unwrap();
        tx.dispose().unwrap();
        let committed = tx.get_commit_sequence_number();
        until(|| {
            root.get_last_stable_sequence_number()
                .is_ok_and(|stable| stable >= committed)
        })
        .await;
    }
    async fn dropped_commit(&self) {
        let root = &self.owner;
        let provider = self.provider("fabric:/public");
        let gate = Arc::new(ApplyGate::default());
        let release = ReleaseApply(gate.clone());
        *provider.apply_gate.lock().unwrap() = Some(gate.clone());
        let tx = root.create_transaction().unwrap();
        tx.add_operation(
            None,
            None,
            Some(OperationData::new(vec![vec![94]]).unwrap()),
            provider.id,
            None,
        )
        .unwrap();
        let observer = tx.commit();
        let admitted = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let entered = gate.entered.notified();
                if gate.entered_flag.load(Ordering::Acquire) {
                    break;
                }
                entered.await;
            }
        })
        .await;
        let before_release = provider.state.lock().unwrap().clone();
        // Drop only the accepted observation; always release before assertions.
        drop(observer);
        drop(release);
        until(|| tx.get_state() == TransactionState::Committed).await;
        tx.dispose().unwrap();
        let commit = tx.get_commit_sequence_number();
        until(|| {
            provider
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|event| event == &format!("fabric:/public:unlock-{commit}"))
        })
        .await;
        assert!(admitted.is_ok());
        assert!(!before_release.ends_with(&[94]));
        assert!(provider.state.lock().unwrap().ends_with(&[94]));
        // Subsequent real public progress at provider_operations=1 proves capture
        // retirement after observer Drop, not just a final provider map.
        self.write("fabric:/public", &[95], 1).await;
        assert!(self.owner.replicator().get_current_progress().unwrap() >= commit);
    }
}
async fn until(condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_log_records_do_not_consume_live_transaction_slots_after_unlock() {
    let source = Fixture::start(uuid::Uuid::new_v4(), 1, ReplicaRole::Primary, false).await;
    source.configure(vec![]).await;
    source.add("fabric:/public").await;
    let mut expected = Vec::new();
    // Stay far below the first checkpoint. Both single Begin and multi-record
    // chains remain in history while the transaction handles go out of scope.
    for marker in 1..=32 {
        let start = expected.len();
        expected.push(marker);
        if marker % 2 == 0 {
            expected.push(marker + 64);
        }
        source.write("fabric:/public", &expected[start..], 1).await;
    }
    assert_eq!(
        *source.provider("fabric:/public").state.lock().unwrap(),
        expected
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_volatile_runtime_reclaims_log_across_multiple_budgets() {
    let source = Fixture::start(uuid::Uuid::new_v4(), 1, ReplicaRole::Primary, false).await;
    source.configure(vec![]).await;
    source.add("fabric:/public").await;
    let provider = source.provider("fabric:/public");
    // More than twice the default 8 MiB log, without a manual maintenance call.
    let markers: Vec<u8> = (1..=84).collect();
    for &marker in &markers {
        source.write("fabric:/public", &[marker], 200 * 1024).await;
    }
    assert_eq!(*provider.state.lock().unwrap(), markers);
    let checkpoint = provider.completed.lock().unwrap().clone();
    assert!(checkpoint.len() > 42 && markers.starts_with(&checkpoint));
    drop(source.host);
    until(|| source.owner.get_last_committed_sequence_number().is_err()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_factory_primary_registry_incremental_null_full_and_stream_lifecycle() {
    for delegating in [false, true] {
        public_controls_and_progress_error(delegating).await;
        public_full_hierarchy_and_observer(delegating).await;
    }
}
async fn public_full_hierarchy_and_observer(delegating: bool) {
    let partition = uuid::Uuid::new_v4();
    let source = Fixture::start(partition, 1, ReplicaRole::Primary, delegating).await;
    source.configure(vec![]).await;
    let root = source.owner.clone();
    assert!(root.get_last_committed_sequence_number().unwrap() >= 1);
    source.add("fabric:/public").await;
    source.add("fabric:/public/absent").await;
    let provider = source.provider("fabric:/public");
    let reader = root.create_transaction().unwrap();
    let existing = root
        .get_or_add(
            reader.clone(),
            "fabric:/public".into(),
            "byte-fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .unwrap();
    assert!(existing.already_exists);
    reader.commit().await.unwrap();
    reader.dispose().unwrap();
    let enumerator = root.create_enumerator(true).unwrap();
    assert!(enumerator.current().is_err());
    let mut names = vec![];
    while enumerator.move_next().unwrap() {
        names.push(enumerator.current().unwrap().0);
    }
    assert_eq!(names.len(), 2);
    assert!(enumerator.current().is_err());
    let all = root.create_enumerator(false).unwrap();
    let mut all_names = vec![];
    while all.move_next().unwrap() {
        all_names.push(all.current().unwrap().0);
    }
    assert_eq!(all_names.len(), 3);
    assert!(all_names.iter().any(|name| name == "fabric:/public/child"));
    let source_events = source.providers.events.lock().unwrap().clone();
    let position = |event: &str| source_events.iter().position(|e| e == event).unwrap();
    assert!(position("fabric:/public/child:initialize") < position("fabric:/public:initialize"));
    assert!(position("fabric:/public:initialize") < position("fabric:/public:open"));
    assert!(position("fabric:/public:open") < position("fabric:/public/child:open"));
    source.write("fabric:/public/child", &[70, 71], 1).await;

    // Exercise the default runtime threshold without a manual checkpoint. Additional
    // ordinary transactions/idle Barriers advertise stability for completion.
    for marker in 1..=6 {
        source
            .write("fabric:/public", &[marker, marker + 10], 100_000)
            .await;
    }
    until(|| !provider.completed.lock().unwrap().is_empty()).await;
    let target = Fixture::start(partition, 2, ReplicaRole::IdleSecondary, delegating).await;
    source
        .host
        .build(target.descriptor(), Cancellation::default())
        .await
        .unwrap();
    target
        .host
        .change_role(ReplicaRole::ActiveSecondary)
        .await
        .unwrap();
    let copied = target.provider("fabric:/public");
    assert_eq!(
        copied.state.lock().unwrap().as_slice(),
        provider.state.lock().unwrap().as_slice()
    );
    assert_eq!(copied.id, provider.id, "copy preserves signed registry IDs");
    let child = source.provider("fabric:/public/child");
    let copied_child = target.provider("fabric:/public/child");
    assert_eq!(copied_child.id, child.id);
    assert_eq!(
        *copied_child.state.lock().unwrap(),
        *child.state.lock().unwrap()
    );
    let copied_all = target.owner.create_enumerator(false).unwrap();
    let mut copied_names = vec![];
    while copied_all.move_next().unwrap() {
        copied_names.push(copied_all.current().unwrap().0);
    }
    assert_eq!(copied_names, all_names);
    assert!(target.owner.get_is_readable());
    let events = target.providers.events.lock().unwrap().clone();
    let index = |event: &str| events.iter().position(|e| e == event).unwrap();
    assert!(index("fabric:/public:initialize") < index("fabric:/public:open"));
    assert!(index("fabric:/public/child:initialize") < index("fabric:/public:initialize"));
    assert!(index("fabric:/public:open") < index("fabric:/public/child:open"));
    assert!(index("fabric:/public:recover") < index("fabric:/public:begin"));
    assert!(index("fabric:/public:begin") < index("fabric:/public:end"));
    assert!(events
        .iter()
        .any(|e| e.starts_with("fabric:/public:set-") && e.ends_with("-0")));
    // Active metadata still owns Begin/End even when its source stream is None.
    assert!(events.iter().any(|e| e == "fabric:/public/absent:begin"));
    assert!(!events
        .iter()
        .any(|e| e.starts_with("fabric:/public/absent:set-")));
    let sent = source.providers.events.lock().unwrap().clone();
    assert!(sent.iter().any(|e| e == "fabric:/public:stream-eos"));
    assert!(!sent
        .iter()
        .any(|e| e.starts_with("fabric:/public/absent:stream-")));
    assert_eq!(
        sent.iter()
            .filter(|e| *e == "fabric:/public:stream-dispose")
            .count(),
        1
    );

    let mut member = target.descriptor();
    member.role = ReplicaRole::ActiveSecondary;
    source.configure(vec![member]).await;
    source.write("fabric:/public", &[91, 92, 93], 1).await;
    until(|| copied.state.lock().unwrap().ends_with(&[91, 92, 93])).await;
    let progress = source.owner.replicator().get_current_progress().unwrap();
    // provider_operations=1: advancement across fresh transactions/Barriers
    // requires actual operation capture retirement, not a diagnostic zero.
    let continued: Vec<u8> = (100..108).collect();
    source.write("fabric:/public", &continued, 1).await;
    until(|| copied.state.lock().unwrap().ends_with(&continued)).await;
    assert!(source.owner.replicator().get_current_progress().unwrap() > progress);
    source.dropped_commit().await;
    until(|| copied.state.lock().unwrap().ends_with(&[94, 95])).await;
    let id = source.provider("fabric:/public").id;
    let atomic = root.create_atomic_operation().unwrap();
    atomic
        .add_operation(
            None,
            Some(OperationData::new(vec![vec![0]]).unwrap()),
            Some(OperationData::new(vec![vec![96]]).unwrap()),
            id,
            None,
        )
        .await
        .unwrap();
    let first = atomic.get_commit_sequence_number();
    assert!(first > progress);
    atomic.dispose().unwrap();
    let redo = root.create_atomic_redo_operation().unwrap();
    redo.add_operation(
        None,
        Some(OperationData::new(vec![vec![97]]).unwrap()),
        id,
        None,
    )
    .await
    .unwrap();
    assert!(redo.get_commit_sequence_number() > first);
    redo.dispose().unwrap();
    until(|| copied.state.lock().unwrap().ends_with(&[96, 97])).await;
    assert!(root.restore(PathBuf::from("unsupported")).await.is_err());
    assert!(OpenMode::Existing.validate_volatile().is_err());
    let remove = root.create_transaction().unwrap();
    root.remove(
        remove.clone(),
        "fabric:/public".into(),
        None,
        Cancellation::default(),
    )
    .await
    .unwrap();
    assert!(
        root.get("fabric:/public").is_ok(),
        "TransientDelete remains readable"
    );
    remove.commit().await.unwrap();
    remove.dispose().unwrap();
    assert!(root.get("fabric:/public").is_err());
    let events = source.providers.events.clone();
    let source_controls = source.control.calls.clone();
    let target_controls = target.control.calls.clone();
    drop(source.host);
    drop(target.host);
    until(|| {
        events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e == "fabric:/public:close")
    })
    .await;
    assert_eq!(
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "fabric:/public:close")
            .count(),
        1
    );
    assert!(root.get_last_committed_sequence_number().is_err());
    for (calls, role) in [
        (source_controls, "role-Primary"),
        (target_controls, "role-IdleSecondary"),
    ] {
        let events = calls.events.lock().unwrap();
        for event in ["open", role, "close"] {
            assert_eq!(events.iter().filter(|e| e.as_str() == event).count(), 1);
        }
        assert!(!events.iter().any(|e| e == "abort"));
    }
}

async fn public_controls_and_progress_error(delegating: bool) {
    let partition = uuid::Uuid::new_v4();
    let primary = Fixture::start_using(
        partition,
        1,
        ReplicaRole::Primary,
        delegating,
        Settings::default(),
    )
    .await;
    primary.configure(vec![]).await;
    let idle = Fixture::start_using(
        partition,
        2,
        ReplicaRole::IdleSecondary,
        delegating,
        Settings::default(),
    )
    .await;
    let descriptor = idle.descriptor();
    primary
        .control
        .calls
        .fail_after_build
        .store(true, Ordering::Release);
    let first = primary.host.build_once(descriptor.clone()).await;
    assert_eq!(
        first.unwrap_err().native_code(),
        Some(0x80004005u32 as i32 as i64),
        "only the public observer rejected actual completed Build"
    );
    let second = primary
        .host
        .build(descriptor.clone(), Cancellation::default())
        .await;
    let retry_trace = primary.control.calls.events.lock().unwrap().clone();
    primary.host.remove(descriptor).await.unwrap();
    let full_epoch = Epoch {
        data_loss_number: 1,
        configuration_number: (2 << 32) + 7,
    };
    primary.host.change_epoch(full_epoch).await.unwrap();
    let control = primary.control.clone();
    let changed = primary
        .native
        .execution()
        .try_reserve()
        .unwrap()
        .run_future(async move { control.on_data_loss(Cancellation::default()).await })
        .await
        .unwrap();
    primary.host.get_status().await.unwrap();
    let progress = primary.control.get_current_progress().unwrap();
    let capability = primary.control.get_catch_up_capability().unwrap();
    let calls = primary.control.calls.clone();
    let callbacks = primary.providers.events.clone();
    drop(primary.host);
    drop(idle.host);
    assert!(second.is_ok());
    let build_rows: Vec<_> = retry_trace
        .iter()
        .filter(|event| {
            *event == "build" || *event == "build-completed" || event.starts_with("remove-")
        })
        .cloned()
        .collect();
    assert_eq!(
        build_rows,
        [
            "build",
            "build-completed",
            "remove-2",
            "build",
            "build-completed"
        ]
    );
    {
        let events = calls.events.lock().unwrap();
        assert_eq!(events.iter().filter(|e| *e == "remove-2").count(), 2);
        for event in ["open", "role-Primary", "data-loss", "close"] {
            assert_eq!(events.iter().filter(|e| e.as_str() == event).count(), 1);
        }
        assert_eq!(
            events
                .iter()
                .filter(|e| *e == &format!("epoch-{}", full_epoch.primary().configuration_number))
                .count(),
            1
        );
        assert!(!events.iter().any(|e| e == "abort"));
        assert!(!changed);
        assert!(progress >= capability);
        assert_eq!(
            callbacks
                .lock()
                .unwrap()
                .iter()
                .filter(|e| *e == "data-loss-callback")
                .count(),
            1
        );
    }

    // REAL public lower progress error, not an injected wrapper getter failure.
    // No incomplete-secondary query is smuggled into the successful Full path.
    let incomplete = Fixture::start(
        uuid::Uuid::new_v4(),
        3,
        ReplicaRole::IdleSecondary,
        delegating,
    )
    .await;
    let progress_error = incomplete.control.get_current_progress();
    let root = incomplete.owner.clone();
    let transaction = root.create_transaction().unwrap();
    let fenced = root
        .add(
            transaction.clone(),
            "fabric:/unready".into(),
            "byte-fixture".into(),
            None,
            None,
            Cancellation::default(),
        )
        .await
        .is_err();
    transaction.dispose().unwrap();
    let error_calls = incomplete.control.calls.clone();
    drop(incomplete.host); // actual native/model Close, not a fake closed bit
    assert!(
        matches!(progress_error, Err(Error::Remote { code, .. }) if code == 0x80071bc7u32 as i32 as i64)
    );
    assert!(fenced);
    assert!(root.get_last_committed_sequence_number().is_err());
    let events = error_calls.events.lock().unwrap();
    assert_eq!(events.iter().filter(|e| *e == "close").count(), 1);
    assert_eq!(events.iter().filter(|e| *e == "abort").count(), 1);
    assert!(
        events.iter().position(|e| e == "close").unwrap()
            < events.iter().position(|e| e == "abort").unwrap(),
        "actual native terminal Close failure invokes the public Abort fallback"
    );
}
