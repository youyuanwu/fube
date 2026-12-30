use super::*;
use crate::control::wire::Targets;
use fube_ra_store::Store;

/// A fenced app-host handoff. Neither the original launch nor a directory
/// supplied through fresh Options can be used to start the replacement.
pub struct PersistedStartup {
    reopen: ra::PersistedReopen,
    activation: Activation,
}

impl Node {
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
        let activation = match self
            .activation
            .take_persisted_successor(reopen.local_node().instance)
        {
            Ok(activation) => activation,
            Err(error) => {
                store.close().await.map_err(ra::Failure::Store)?;
                return Err(error.into());
            }
        };
        Ok((PersistedStartup { reopen, activation }, store))
    }
}

impl PersistedStartup {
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
