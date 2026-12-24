//! Bind a hosted engine without querying provider progress. Only test
//! fixtures may start with an owned executor and an initialized queue.
use super::engine_loop::Inbox;
use super::*;
use crate::{
    extensions::StateProviderCapabilities,
    supervised::{OwnedPartition, OwnedProvider},
};

enum Binding {
    Hosted {
        host: HostServices,
        partition: Arc<dyn fube_core::IStatefulServicePartition>,
        advertised_ip: Option<std::net::IpAddr>,
    },
    #[cfg(test)]
    Fixture(Option<Arc<dyn FixtureControl>>),
}

struct ConstructionGuard {
    receipt: Option<DisposalReceipt>,
    execution: ExecutionRuntime,
    committed: bool,
}
impl Drop for ConstructionGuard {
    fn drop(&mut self) {
        if !self.committed {
            if let Some(receipt) = &self.receipt {
                if !ExecutionRuntime::in_owned_entry() || receipt.wait_blocking().is_err() {
                    self.execution.retire();
                }
            }
        }
    }
}

pub(super) struct OwnerThread {
    thread: JoinHandle<()>,
    done: std_mpsc::Receiver<Result<()>>,
}

impl OwnerThread {
    pub(super) fn join(self, transport: PeerTransport) -> Result<()> {
        // The owner signals only after its resources and reactor are disposed.
        let outcome = self.done.recv().unwrap_or(Err(Error::Closed));
        let joined = self
            .thread
            .join()
            .map_err(|_| Error::Protocol("engine owner panicked"));
        let peers = transport.shutdown_checked();
        outcome.and(joined).and(peers)
    }
}

struct Startup {
    endpoint: Endpoint,
    transport: PeerTransport,
    provider: Arc<OwnedProvider>,
    settings: Settings,
    shared: Arc<Shared>,
    delivery: OperationDelivery,
    host: Option<HostServices>,
    capabilities: StateProviderCapabilities,
    #[cfg(test)]
    fixture_control: Option<Arc<dyn FixtureControl>>,
    #[cfg(test)]
    initial_permit: Option<OwnedCallPermit>,
}

impl Startup {
    fn spawn(self, inbox: Inbox, ready: std_mpsc::SyncSender<Result<()>>) -> Result<OwnerThread> {
        let (done, done_rx) = std_mpsc::sync_channel(1);
        let thread = thread::Builder::new()
            .name("fube-engine".into())
            .spawn(move || {
                struct Done(Option<std_mpsc::SyncSender<Result<()>>>, Result<()>);
                impl Drop for Done {
                    fn drop(&mut self) {
                        if let Some(done) = self.0.take() {
                            let _ = done.send(self.1.clone());
                        }
                    }
                }
                let mut done = Done(
                    Some(done),
                    Err(Error::Protocol("owner terminated before disposal")),
                );
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = ready.send(Err(Error::Io(error.into())));
                        return;
                    }
                };

                let outcome = runtime.block_on(self.run(inbox, ready));
                drop(runtime);
                done.1 = outcome;
            })?;

        Ok(OwnerThread {
            thread,
            done: done_rx,
        })
    }

    async fn run(self, inbox: Inbox, ready: std_mpsc::SyncSender<Result<()>>) -> Result<()> {
        let Self {
            endpoint,
            transport,
            provider,
            settings,
            shared,
            delivery,
            host,
            capabilities,
            #[cfg(test)]
            fixture_control,
            #[cfg(test)]
            initial_permit,
        } = self;
        #[cfg(test)]
        let initial = match initial_permit {
            None => OperationQueue::deferred(settings.clone()),
            Some(permit) => {
                let initial_provider = provider.clone();
                let call =
                    permit.run_owned(move || initial_provider.get_last_committed_sequence_number());
                provider_jobs::timed(call, settings.callback_timeout)
                    .await
                    .and_then(|n| OperationQueue::new(settings.clone(), n))
            }
        };
        #[cfg(not(test))]
        let initial = OperationQueue::deferred(settings.clone());
        let queue = match initial {
            Ok(initial) => initial,
            Err(error) => {
                let capture = shared.disposal.capture();
                drop(provider);
                let error = capture.finish().wait().await.err().unwrap_or(error);
                let _ = ready.send(Err(error.clone()));
                return Err(error);
            }
        };

        let mut owner = Owner {
            initial_progress: None,
            initial_replies: Vec::new(),
            initial_query: None,
            primary: PrimaryReplicator::new(endpoint.actor, settings.clone()),
            endpoint,
            transport,
            provider: Some(provider),
            settings,
            capabilities,
            shared,
            queue: ReplicationQueueManager::new(queue),
            charges: BTreeMap::new(),
            state: ReplicatorState::new(),
            epoch: None,
            secondary: None,
            copy_charges: BTreeMap::new(),
            delivery,
            control: None,
            removals: Vec::new(),
            configurations: Vec::new(),

            jobs: ProviderJobs::default(),
            access_jobs: JoinSet::new(),
            fault: None,
            host,
            #[cfg(test)]
            fixture_control,

            replies: PendingReplies::default(),
        };
        #[cfg(test)]
        if owner.host.is_none() {
            owner.state.open()?;
        }
        owner.publish();
        let outcome = if ready.send(Ok(())).is_ok() {
            owner.run(inbox).await
        } else {
            owner.dispose_provider_resources().await
        };
        owner.shared.streams.lock().unwrap().shutdown();
        outcome
    }
}

impl Shared {
    fn new(
        settings: &Settings,
        partition: Option<Arc<OwnedPartition>>,
        streams: StreamViews,
        execution: ExecutionRuntime,
        disposal: DisposalTracker,
        origin: CallOrigin,
    ) -> Self {
        Self {
            partition: Mutex::new(partition),
            prequeue_calls: Mutex::new(Vec::new()),
            prequeue_changed: tokio::sync::Notify::new(),
            #[cfg(any(test, feature = "test-hooks"))]
            initial_coalesced_primary: Mutex::new(None),
            #[cfg(test)]
            ingress_pause: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            initial_publication_pause: Mutex::new(None),
            secondary_progress_fault: AtomicBool::new(false),
            initial_progress: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_deadline: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_now: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_prelock: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_prelock_pause: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_reply_pause: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            write_assignment_pause: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            command_enqueued: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            epoch_entries: std::sync::atomic::AtomicUsize::new(0),
            streams: Mutex::new(streams),
            #[cfg(test)]
            copy_job_pause: Mutex::new(None),
            events: broadcast::channel(64).0,
            admission: Mutex::new(()),
            stopped: AtomicBool::new(false),
            revision: AtomicU64::new(1),
            snapshot: Mutex::new(EngineSnapshot {
                state: ReplicatorState::new(),
                queue_initialized: false,
                role: ReplicaRole::Unknown,
                epoch: None,
                progress: Progress::default(),
                copy_done: false,
                ready: false,
                closed: false,
                fault: None,
                provider_callbacks: 0,
                dispatched_unacknowledged: 0,
                operation_captures: 0,
                owned_operations: 0,
                owned_bytes: 0,
                peers: Vec::new(),
                observed_primary: None,
            }),
            budget: Budget {
                operations: Arc::new(Semaphore::new(settings.queue_operations)),
                bytes: Arc::new(Semaphore::new(settings.queue_bytes)),
            },
            callbacks: Arc::new(Semaphore::new(settings.provider_operations)),
            execution,
            disposal,
            engine_id: origin.engine,
            generation: origin.generation,
            shutdown_cleanup: Mutex::new((false, None)),
        }
    }
}

impl Engine {
    /// Bind an SF-activated replica and enroll every provider callback,
    /// enumeration and owned capture disposal in the runtime's existing fence.
    /// Called by the replication factory after the runtime validates construction.
    ///
    /// Call from the runtime-owned service Open callback: the enclosing runtime
    /// guard also supervises rejected argument destruction/initialization errors.
    /// Accounting does not grant application access or authorize late results.
    /// The host projects pre-write-revoke metadata separately from an actual
    /// epoch change; the lower has no access to the host's status or proof.
    /// Terminal engine faults report a native transient fault through this same
    /// generation; normal Close/Abort do not. Delivery is not a replacement ack.
    #[allow(clippy::too_many_arguments)]
    pub fn bind_hosted(
        partition: std::sync::Arc<dyn fube_core::IStatefulServicePartition>,
        actor: Actor,
        address: &str,
        advertised_ip: Option<std::net::IpAddr>,
        provider: Arc<dyn IStateProvider>,
        replay: Option<Arc<dyn ReplayCheckpointProvider>>,
        settings: Settings,
        capabilities: crate::extensions::StateProviderCapabilities,
        host: HostServices,
    ) -> Result<Arc<Self>> {
        settings.validate()?;
        host.validity.validate()?;

        Self::bind_integrated(
            actor,
            address,
            provider,
            replay,
            settings,
            capabilities,
            Binding::Hosted {
                host,
                partition,
                advertised_ip,
            },
        )
    }

    fn bind_integrated(
        actor: Actor,
        address: &str,
        provider: Arc<dyn IStateProvider>,
        replay: Option<Arc<dyn ReplayCheckpointProvider>>,
        settings: Settings,
        capabilities: StateProviderCapabilities,
        binding: Binding,
    ) -> Result<Arc<Self>> {
        #[cfg(test)]
        let fixture_control = match &binding {
            Binding::Hosted { .. } => None,
            Binding::Fixture(control) => control.clone(),
        };
        #[cfg(test)]
        let mut owns_execution = false;
        let (execution, host, partition, advertised_ip) = match binding {
            Binding::Hosted {
                host,
                partition,
                advertised_ip,
            } => (
                host.execution.clone(),
                Some(host),
                Some(partition),
                advertised_ip,
            ),
            #[cfg(test)]
            Binding::Fixture(control) => {
                let execution = match control
                    .as_ref()
                    .map(|view| view.execution())
                    .transpose()?
                    .flatten()
                {
                    Some(runtime) => runtime,
                    None => {
                        owns_execution = true;
                        ExecutionRuntime::standalone(tokio::runtime::Handle::current())?
                    }
                };
                (execution, None, None, None)
            }
        };
        let disposal = DisposalTracker::default();
        static NEXT_ENGINE: AtomicU64 = AtomicU64::new(1);
        let engine_id = NEXT_ENGINE
            .try_update(Ordering::AcqRel, Ordering::Acquire, |id| id.checked_add(1))
            .map_err(|_| Error::ResourceLimit("engine execution identities"))?;
        let origin = CallOrigin {
            engine: engine_id,
            session: 0,
            generation: host.as_ref().map_or(1, |host| host.generation),
        };
        let terminal = execution.reserve_terminal(origin)?;
        #[cfg(test)]
        let initial_permit = if host.is_some() {
            None
        } else {
            Some(execution.reserve(CallLane::Provider, origin, settings.callback_timeout, false)?)
        };
        let construction = if execution.is_current_entry() {
            None
        } else {
            Some(execution.reserve(
                CallLane::Native,
                origin,
                std::time::Duration::from_secs(30),
                true,
            )?)
        };
        let mut construction_guard = ConstructionGuard {
            receipt: None,
            execution: execution.clone(),
            committed: false,
        };
        let provider = Arc::new(OwnedProvider::new(
            execution.clone(),
            provider,
            replay,
            settings.connections,
            disposal.clone(),
            origin,
            construction.as_ref(),
        )?);
        construction_guard.receipt = Some(provider.disposal_receipt());
        let provider_publication = provider.publication();
        let partition = partition
            .map(|partition| {
                OwnedPartition::new(
                    &execution,
                    partition,
                    &disposal,
                    origin,
                    construction.as_ref(),
                )
                .map(Arc::new)
            })
            .transpose()?;
        let partition_publication = partition.as_ref().map(|partition| partition.publication());
        let (transport, incoming) =
            PeerTransport::bind_with_advertised_ip(address, advertised_ip, settings.clone())?;
        let endpoint = Endpoint {
            actor,
            address: transport.address().to_owned(),
            // EndOpen's public address always includes the transport suffix,
            // even when empty. Native ReplicaInformation.cpp requires the
            // second ';' before splitting transport ID from the actor endpoint.
            transport_id: Some(String::new()),
        };
        endpoint.to_string().parse::<Endpoint>()?;
        let (commands, command_rx) = mpsc::channel(settings.control_messages);
        let (writes, write_rx) = mpsc::channel(settings.queue_operations);
        let (ack_tx, ack_rx) = mpsc::channel(settings.provider_operations);
        let (delivery, streams) = OperationDelivery::new(settings.provider_operations, ack_tx);
        let (stop, stop_rx) = watch::channel(None);

        let shared = Arc::new(Shared::new(
            &settings,
            partition,
            streams,
            execution.clone(),
            disposal,
            origin,
        ));
        let startup = Startup {
            endpoint: endpoint.clone(),
            transport: transport.clone(),
            provider,
            settings: settings.clone(),
            shared: shared.clone(),
            delivery,
            host: host.clone(),
            capabilities,
            #[cfg(test)]
            fixture_control: fixture_control.clone(),
            #[cfg(test)]
            initial_permit,
        };
        let inbox = Inbox {
            incoming,
            commands: command_rx,
            writes: write_rx,
            acks: ack_rx,
            stop: stop_rx,
        };
        let (ready, readiness) = std_mpsc::sync_channel(1);
        let thread = startup.spawn(inbox, ready)?;
        if let Err(error) = readiness.recv().unwrap_or(Err(Error::Closed)) {
            #[cfg(test)]
            if host.is_none() {
                // Standalone construction runs on a caller-owned blocking entry.
                let joined = thread.thread.join();
                let peers = transport.shutdown_checked();
                if joined.is_err() || peers.is_err() {
                    execution.retire();
                }
                return Err(error);
            }
            let mut terminal = terminal;
            let receipt = terminal.begin()?.run(move || thread.join(transport));
            if receipt.wait_blocking().is_err() {
                execution.retire();
            }
            return Err(error);
        }
        let engine = Arc::new_cyclic(|self_weak| Self {
            self_weak: self_weak.clone(),
            endpoint,
            settings,
            commands,
            writes,
            stop,
            shared,
            thread: Mutex::new(Some(thread)),
            transport,
            terminal: Mutex::new(Some(terminal)),
            disposal_done: Mutex::new(None),
            host,
            #[cfg(any(test, feature = "test-hooks"))]
            scalar_progress_reads: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            fixture_control,
            #[cfg(test)]
            owns_execution,
        });
        provider_publication.accept()?;
        if let Some(publication) = partition_publication {
            publication.accept()?;
        }
        construction_guard.committed = true;
        Ok(engine)
    }
}

#[cfg(test)]
impl Engine {
    /// Standalone binding for internal source/algorithm fixtures. This is not a
    /// standalone SF primary-control authority: canonical configuration, Build
    /// and removal require runtime/partition-issued native context and fail
    /// explicitly without it. Use the runtime factory helper for supported controls.
    /// The caller is responsible for a blocking callback/destructor fence:
    /// Tokio deadlines alone cannot supervise synchronous provider code.
    /// Activated construction instead uses [`Self::bind_hosted`].
    pub fn bind(
        actor: Actor,
        address: &str,
        provider: Arc<dyn IStateProvider>,
        settings: Settings,
    ) -> Result<Arc<Self>> {
        Self::bind_with_native_control(actor, address, provider, settings, None)
    }

    pub(super) fn bind_with_native_control(
        actor: Actor,
        address: &str,
        provider: Arc<dyn IStateProvider>,
        settings: Settings,
        native_control: Option<Arc<dyn FixtureControl>>,
    ) -> Result<Arc<Self>> {
        Self::bind_with_capabilities(
            actor,
            address,
            provider,
            None,
            settings,
            native_control,
            crate::extensions::StateProviderCapabilities::default(),
        )
    }

    pub(super) fn bind_with_capabilities(
        actor: Actor,
        address: &str,
        provider: Arc<dyn IStateProvider>,
        replay: Option<Arc<dyn ReplayCheckpointProvider>>,
        settings: Settings,
        native_control: Option<Arc<dyn FixtureControl>>,
        capabilities: crate::extensions::StateProviderCapabilities,
    ) -> Result<Arc<Self>> {
        settings.validate()?;
        Self::bind_integrated(
            actor,
            address,
            provider,
            replay,
            settings,
            capabilities,
            Binding::Fixture(native_control),
        )
    }
    pub(super) fn native_prewrite(&self) -> Result<Option<NativePreWrite>> {
        // Capture the runtime-owned view before entering the owner queue and
        // without holding engine locks (the runtime has its own status lock).
        self.fixture_control
            .as_ref()
            .map_or(Ok(None), |view| view.prewrite())
    }
}
