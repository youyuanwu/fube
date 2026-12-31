use super::*;
use crate::control::wire::Targets;
use fube_ra_store::Store;
use fubst::serde::Trailing;
use h::local::{Options, PersistedHostReport, PersistedHostWatch, ProcessStatus};

/// Private supervisor-channel evidence from a live persisted Node.
#[derive(Serialize, Deserialize)]
pub struct PersistedNodeReport {
    inventory: Vec<u8>,
    host: PersistedHostReport,
}

#[derive(Serialize, Deserialize)]
struct NodeInventory {
    ready: AddInstance,
    fm: NodeInstance,
    generation: GenerationNumber,
    peer: Trailing<ra::PersistedPeer>,
}

pub struct PersistedNodeWatch {
    ready: AddInstance,
    peer: Option<ra::PersistedPeer>,
    binding: ra::RestartBinding,
    host: PersistedHostWatch,
}

impl PersistedNodeWatch {
    /// Capture before loss on the original launch session. The supervisor
    /// supplies its own placement and checks the child's published membership.
    pub fn observe(
        options: Options,
        process: ProcessStatus,
        binding: ra::RestartBinding,
        report: PersistedNodeReport,
    ) -> Result<Self> {
        let inventory: NodeInventory = decode(&report.inventory)?;
        let supported = match options.profile {
            h::local::Profile::PersistedStatefulPrimaryLifecycle => {
                inventory.peer.0.is_none() && ra::ready_persisted_singleton(&inventory.ready)
            }
            h::local::Profile::PersistedStatefulPair => {
                inventory.peer.0.is_some() && ra::ready_persisted_pair(&inventory.ready)
            }
            _ => false,
        };
        let local = &binding.local;
        let high = u64::from_le_bytes(local.id[..8].try_into().unwrap());
        let low = u64::from_le_bytes(local.id[8..].try_into().unwrap());
        if options.node.as_ref().is_none_or(|context| {
            context.instance != local.instance || context.id != format!("{high:016x}{low:016x}")
        }) || !supported
            || inventory.ready.replica.node != *local
            || inventory.fm != binding.fm.source
            || inventory.generation != binding.fm.generation
        {
            return Err(Error::Unsupported);
        }
        Ok(Self {
            ready: inventory.ready,
            peer: inventory.peer.0,
            binding,
            host: PersistedHostWatch::observe(options, process, report.host)?,
        })
    }

    pub fn ready(&self) -> &AddInstance {
        &self.ready
    }

    fn check_down(&self, down: &ra::RestartBinding) -> Result<()> {
        if down.local != self.binding.local
            || down.deployment != self.binding.deployment
            || down.fm.source != self.binding.fm.source
            || down.fm.generation.older_than(&self.binding.fm.generation)
        {
            return Err(Error::Unsupported);
        }
        Ok(())
    }

    /// The surviving FM must have retired this exact Node and its route.
    /// A reaped Node alone is insufficient: fence the app and storage too.
    pub async fn prepare_after_node_down(
        &mut self,
        process: ProcessStatus,
        down: &ra::RestartBinding,
        path: &Path,
        now_ticks: u64,
        description: NodeDescription,
        mut settings: ra::Settings,
    ) -> Result<(PersistedStartup, Store)> {
        self.check_down(down)?;
        self.host.fence(process)?;
        let (store, reopen) = if let Some(peer) = &self.peer {
            Node::limit_settings(&mut settings, h::local::Profile::PersistedStatefulPair);
            down.open_crashed_member(path, &self.ready, peer, now_ticks, description, settings)
                .await?
        } else {
            Node::limit_settings(
                &mut settings,
                h::local::Profile::PersistedStatefulPrimaryLifecycle,
            );
            down.open_crashed_singleton(path, &self.ready, now_ticks, description, settings)
                .await?
        };
        PersistedStartup::attach(store, reopen, |instance| self.host.take_successor(instance)).await
    }
}

/// A fenced app-host handoff. Neither the original launch nor a directory
/// supplied through fresh Options can be used to start the replacement.
pub struct PersistedStartup {
    reopen: ra::PersistedReopen,
    activation: Activation,
}

impl Node {
    /// Retire the exact dead peer. The surviving FM still has to supply
    /// DoReconfiguration; this call grants neither a role nor a vote.
    pub fn bind_persisted_primary_loss(
        &mut self,
        watch: &PersistedNodeWatch,
        process: ProcessStatus,
        down: &ra::RestartBinding,
    ) -> Result<()> {
        self.check_pair_owner()?;
        watch.check_down(down)?;
        watch.host.verify_exit(process)?;
        let peer = watch.peer.as_ref().ok_or(Error::Unsupported)?;
        self.ra
            .bind_persisted_primary_loss(&watch.ready, peer, &down.fm)?;
        Ok(())
    }

    pub fn bind_persisted_return(
        &mut self,
        source: &NodeInstance,
        inventory: &ra::LfumInventory,
    ) -> Result<()> {
        self.check_pair_owner()?;
        self.ra.bind_persisted_return(source, inventory)?;
        Ok(())
    }

    /// Bind only after fencing the old Secondary. Neither inventory nor
    /// binding starts a Build; the surviving FM must send AddReplica.
    pub fn bind_persisted_rejoin(
        &mut self,
        previous: &NodeInstance,
        source: &NodeInstance,
        inventory: &ra::LfumInventory,
    ) -> Result<()> {
        self.check_pair_owner()?;
        self.ra.bind_persisted_rejoin(previous, source, inventory)?;
        Ok(())
    }

    fn check_pair_owner(&mut self) -> Result<()> {
        if !self.persisted_pair()
            || self.failure_fenced
            || !self.live.load(Ordering::SeqCst)
            || !self.execution_quiescent()
            || self.last_error.is_some()
            || !self.activation.poll_registration()?
        {
            return Err(Error::Busy);
        }
        Ok(())
    }

    pub fn persisted_singleton_report(&self) -> Result<PersistedNodeReport> {
        if self.persisted_pair() {
            return Err(Error::Unsupported);
        }
        self.persisted_node_report()
    }

    pub fn persisted_node_report(&self) -> Result<PersistedNodeReport> {
        let selected = self.selected.as_ref().ok_or(Error::Unsupported)?;
        let snapshot = self.snapshot(selected.unit.id.guid.0);
        let state = snapshot.committed.ok_or(Error::Busy)?;
        if self.failure_fenced
            || snapshot.fenced
            || state.phase != ra::Phase::Ready
            || !(ra::ready_persisted_singleton(&state.body)
                || (ra::ready_persisted_pair(&state.body)
                    && state.persisted_membership().is_some()))
            || state.runtime.is_none()
            || state.usage.is_none()
        {
            return Err(Error::Busy);
        }
        let inventory = NodeInventory {
            ready: (*state.body).clone(),
            fm: self.fm_session().source,
            generation: self.generation_state().receive,
            peer: Trailing(
                self.persisted_pair()
                    .then(|| state.persisted_pair_peer())
                    .transpose()?,
            ),
        };
        Ok(PersistedNodeReport {
            inventory: to_vec(&inventory).map_err(|_| Error::Protocol)?,
            host: self.activation.persisted_host_report()?,
        })
    }

    /// The caller authenticates the peer and its fresh inventory independently.
    /// Binding does not promote, rebuild, or change the persisted CC.
    pub fn bind_persisted_recovery_peer(
        &mut self,
        source: &NodeInstance,
        inventory: &ra::LfumInventory,
    ) -> Result<()> {
        if !self.persisted_pair() || !self.activation.is_persisted_successor() {
            return Err(Error::Unsupported);
        }
        if !self.live.load(Ordering::SeqCst)
            || !self.execution_quiescent()
            || self.last_error.is_some()
            || !self.activation.poll_registration()?
        {
            return Err(Error::Busy);
        }
        self.ra.bind_persisted_recovery_peer(source, inventory)?;
        Ok(())
    }

    /// After explicit Hosting teardown, executor shutdown and store close,
    /// reserve the next incarnation for the same service and surviving FM.
    pub async fn prepare_persisted_restart(
        &mut self,
        binding: &ra::RestartBinding,
        path: &Path,
        now_ticks: u64,
        description: NodeDescription,
        mut settings: ra::Settings,
    ) -> Result<(PersistedStartup, Store)> {
        if !self.activation.profile().persisted()
            || binding.local != self.admission.local_node
            || binding.fm.source != self.fm_session().source
            || binding
                .fm
                .generation
                .older_than(&self.generation_state().receive)
            || self.failure_fenced
            || self.last_error.is_some()
            || self.rejected_reply.is_some()
        {
            return Err(Error::Unsupported);
        }
        self.activation.check_persisted_retirement()?;
        if !self.quiescent()
            || !self.commands.is_empty()
            || !self.receipts.is_empty()
            || !self.ra.closed_cleanly()
        {
            return Err(Error::Busy);
        }
        let selected = self.selected.as_ref().ok_or(Error::Unsupported)?;
        let snapshot = self.snapshot(selected.unit.id.guid.0);
        let down = snapshot
            .committed
            .filter(|s| !snapshot.fenced && s.down_standby() && s.usage.is_none())
            .ok_or(Error::Busy)?;
        Self::limit_settings(&mut settings, self.activation.profile());
        let (store, reopen) = binding
            .open_persisted_replica(path, &down, now_ticks, description, settings)
            .await?;
        PersistedStartup::attach(store, reopen, |instance| {
            self.activation.take_persisted_successor(instance)
        })
        .await
    }
}

impl PersistedStartup {
    async fn attach(
        store: Store,
        reopen: ra::PersistedReopen,
        successor: impl FnOnce(u64) -> std::result::Result<Activation, h::local::LocalError>,
    ) -> Result<(Self, Store)> {
        let activation = match successor(reopen.local_node().instance) {
            Ok(activation) => activation,
            Err(error) => {
                store.close().await.map_err(ra::Failure::Store)?;
                return Err(error.into());
            }
        };
        Ok((Self { reopen, activation }, store))
    }

    pub fn local_node(&self) -> &NodeInstance {
        self.reopen.local_node()
    }

    pub fn registration(&self) -> &NodeUp {
        self.reopen.registration()
    }

    pub fn accept_node_up_ack(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        ack: &NodeUpAck,
    ) -> Result<()> {
        self.reopen.accept_node_up_ack(source, header, ack)?;
        Ok(())
    }

    /// Retain this owner across cancellation or a retryable store veto.
    pub async fn commit_reopen(&mut self) -> Result<()> {
        self.reopen.commit_reopen().await?;
        Ok(())
    }

    /// Requires a committed replica instance before exposing a startable owner.
    /// The new host's registration drives the ordinary RA reopen retry.
    pub fn into_node(self) -> Result<Node> {
        let (executor, admission, body) = self.reopen.into_executor()?;
        let authority = Arc::new(admission.fm_source.clone());
        let mut node = Node::from_executor(self.activation, executor, admission, authority)?;
        node.selected = Some(body);
        Ok(node)
    }
}

/// The exact RA that completed the reserved volatile inventory exchange.
/// An activation cannot be attached to an incomplete or cancelled bootstrap.
pub struct VolatileStartup {
    executor: ra::Executor,
    admission: ra::Admission,
    profile: h::local::Profile,
}

impl VolatileStartup {
    pub async fn bootstrap(
        targets: &mut Targets,
        binding: ra::RestartBinding,
        path: &Path,
        session: u128,
        description: NodeDescription,
        settings: ra::Settings,
        until: tokio::time::Instant,
    ) -> std::result::Result<(Self, Store), String> {
        Self::bootstrap_volatile(
            targets,
            binding,
            path,
            ra::RestartSession::stateless(session),
            description,
            settings,
            until,
        )
        .await
    }

    pub async fn bootstrap_volatile(
        targets: &mut Targets,
        binding: ra::RestartBinding,
        path: &Path,
        session: ra::RestartSession,
        description: NodeDescription,
        mut settings: ra::Settings,
        until: tokio::time::Instant,
    ) -> std::result::Result<(Self, Store), String> {
        let profile = match session.profile {
            ra::RestartProfile::Stateless => h::local::Profile::Stateless,
            ra::RestartProfile::VolatileSingleton => h::local::Profile::VolatileStatefulFmPrimary,
            ra::RestartProfile::VolatileSecondary(_) => {
                h::local::Profile::VolatileStatefulExternalFm {
                    target: 3,
                    minimum: 2,
                }
            }
        };
        Node::limit_settings(&mut settings, profile);
        let (store, mut executor) = binding
            .claim_volatile(path, session, settings)
            .await
            .map_err(|error| format!("{error:?}"))?;
        let (ack, _) = targets
            .bootstrap_ra(
                &binding.fm.source,
                &mut executor,
                description.clone(),
                until,
            )
            .await?;
        ack.validate_fresh_activated(&description.version)
            .map_err(|error| format!("{error:?}"))?;
        if executor.replica_upload_status() != ra::ReplicaUploadStatus::Complete {
            return Err("volatile inventory not reconciled".into());
        }
        Ok((
            Self {
                executor,
                admission: binding.initial_admission(),
                profile,
            },
            store,
        ))
    }

    pub fn into_node(self, activation: Activation) -> Result<Node> {
        if activation.profile() != self.profile || activation.identity().is_some() {
            return Err(Error::Unsupported);
        }
        let authority = Arc::new(self.admission.fm_source.clone());
        Node::from_executor(activation, self.executor, self.admission, authority)
    }
}
