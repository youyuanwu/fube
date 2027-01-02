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
    promotion: Option<Box<DoReconfiguration>>,
    unissued_copy_retry: Option<ra::FmSession>,
    rejoin_activation: Option<Box<Activate>>,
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
                inventory.peer.0.is_none()
                    && (ra::ready_persisted_singleton(&inventory.ready)
                        || ra::reopening_singleton(&inventory.ready))
            }
            h::local::Profile::PersistedStatefulPair => {
                inventory.peer.0.as_ref().is_some_and(|peer| {
                    peer.matches_observation_generation(&inventory.generation)
                        && (ra::ready_persisted_pair(&inventory.ready)
                            || ra::interrupted_secondary(&inventory.ready)
                            || peer.copy_election_member(&inventory.ready))
                })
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
            promotion: None,
            unissued_copy_retry: None,
            rejoin_activation: None,
            peer: inventory.peer.0,
            binding,
            host: PersistedHostWatch::observe(options, process, report.host)?,
        })
    }

    /// The original Ready, reopening or redirected StandBy, or rejoining Idle.
    /// This description is never access proof.
    pub fn ready(&self) -> &AddInstance {
        &self.ready
    }

    /// Retain the exact FM intent before dispatch. This never sends the
    /// command or authorizes a retry on the successor.
    pub fn track_promotion(
        &mut self,
        fm: &ra::FmSession,
        request: &DoReconfiguration,
    ) -> Result<()> {
        if *fm != self.binding.fm
            || self.unissued_copy_retry.is_some()
            || self.rejoin_activation.is_some()
            || self.promotion.as_deref().is_some_and(|old| old != request)
        {
            return Err(Error::Unsupported);
        }
        if let Some(peer) = &self.peer {
            if peer.copy_election_member(&self.ready) {
                peer.validate_copy_retry(&self.ready, request)?;
            } else {
                peer.validate_rejoin_promotion(&self.ready, request)?;
            }
        } else {
            ra::validate_reopen_promotion(&self.ready, request)?;
        }
        self.promotion = Some(Box::new(request.clone()));
        Ok(())
    }

    /// After retiring the candidate, the surviving FM explicitly confirms
    /// its current unit. An absent promotion receipt is not this evidence.
    pub fn confirm_unissued_copy_retry(
        &mut self,
        down: &ra::RestartBinding,
        unit: &FailoverUnit,
    ) -> Result<()> {
        self.check_down(down)?;
        if unit != &self.ready.unit
            || down.fm.generation.owner != down.fm.source.id
            || self.promotion.is_some()
            || self.rejoin_activation.is_some()
            || !self
                .peer
                .as_ref()
                .is_some_and(|peer| peer.observed_copy_candidate(&self.ready))
        {
            return Err(Error::Unsupported);
        }
        self.unissued_copy_retry = Some(down.fm.clone());
        Ok(())
    }

    /// Pin the authenticated Primary's Activate before delivery, not its result.
    pub fn track_rejoin_activation(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        request: &Activate,
    ) -> Result<()> {
        let [primary, _] = request.configuration.replicas.0.as_slice() else {
            return Err(Error::Unsupported);
        };
        if self.promotion.is_some()
            || self.unissued_copy_retry.is_some()
            || primary.node != *source
            || header.for_fm_replica
            || header.number != self.binding.fm.generation
        {
            return Err(Error::Unsupported);
        }
        self.peer
            .as_ref()
            .ok_or(Error::Unsupported)?
            .validate_rejoin_activation(&self.ready, request)?;
        self.rejoin_activation = Some(Box::new(request.clone()));
        Ok(())
    }

    fn observed_member(&self) -> Result<ra::ObservedMember<'_>> {
        Ok(ra::ObservedMember {
            local: &self.ready,
            peer: self.peer.as_ref().ok_or(Error::Unsupported)?,
            rejoin_activation: self.rejoin_activation.as_deref(),
            rejoin_promotion: self.promotion.as_deref(),
            unissued_copy_retry: self
                .unissued_copy_retry
                .as_ref()
                .map(|fm| (fm, &self.ready.unit)),
        })
    }

    fn check_down(&self, down: &ra::RestartBinding) -> Result<()> {
        if down.local != self.binding.local
            || down.deployment != self.binding.deployment
            || down.fm.source != self.binding.fm.source
            || self
                .unissued_copy_retry
                .as_ref()
                .is_some_and(|fm| fm != &down.fm)
            || down.fm.generation.older_than(&self.binding.fm.generation)
            || ((ra::reopening_singleton(&self.ready)
                || ra::interrupted_secondary(&self.ready)
                || self
                    .peer
                    .as_ref()
                    .is_some_and(|p| p.copy_election_member(&self.ready)))
                && down.fm.generation == self.binding.fm.generation)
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
        let (store, reopen) = if self.peer.is_some() {
            Node::limit_settings(&mut settings, h::local::Profile::PersistedStatefulPair);
            down.open_observed_member(
                path,
                self.observed_member()?,
                now_ticks,
                description,
                settings,
            )
            .await?
        } else {
            Node::limit_settings(
                &mut settings,
                h::local::Profile::PersistedStatefulPrimaryLifecycle,
            );
            if ra::reopening_singleton(&self.ready) {
                down.open_interrupted_singleton(
                    path,
                    &self.ready,
                    self.promotion.as_deref(),
                    now_ticks,
                    description,
                    settings,
                )
                .await?
            } else {
                down.open_crashed_singleton(path, &self.ready, now_ticks, description, settings)
                    .await?
            }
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

#[derive(Clone, Copy)]
enum Observation<'a> {
    Ready,
    Reopening,
    Building,
    PendingCopyUpload(u64, &'a NodeInstance, &'a ra::LfumInventory),
    UnboundCopyElection(&'a NodeInstance, &'a ra::LfumInventory),
    BoundCopyElection,
    PendingCopyElection,
    Redirect,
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

    /// Rebind the fenced redirect sender, not the old progress exchange.
    pub fn bind_persisted_redirect(
        &mut self,
        previous: &NodeInstance,
        source: &NodeInstance,
        inventory: &ra::LfumInventory,
    ) -> Result<()> {
        self.check_pair_owner()?;
        self.ra
            .bind_persisted_redirect(previous, source, inventory)?;
        Ok(())
    }

    /// The candidate died before accepting GetLSNReply. The former Primary
    /// may still be at the original epoch if GetLSN never arrived.
    pub fn bind_persisted_copy_retry(
        &mut self,
        previous: &NodeInstance,
        source: &NodeInstance,
        inventory: &ra::LfumInventory,
    ) -> Result<()> {
        self.check_pair_owner()?;
        self.ra
            .bind_persisted_copy_retry(previous, source, inventory)?;
        Ok(())
    }

    /// The surviving FM issued the tracked retry but the fenced candidate
    /// still reports the preceding epoch. Do not reuse the issued epoch.
    pub fn bind_persisted_issued_retry(
        &mut self,
        watch: &PersistedNodeWatch,
        source: &NodeInstance,
        inventory: &ra::LfumInventory,
    ) -> Result<()> {
        self.check_pair_owner()?;
        if watch.binding.fm.source != inventory.source
            || !watch
                .binding
                .fm
                .generation
                .older_than(&inventory.generation)
        {
            return Err(Error::Unsupported);
        }
        self.ra
            .bind_persisted_issued_retry(watch.observed_member()?, source, inventory)?;
        Ok(())
    }

    /// Rebind at the FM-confirmed E1 epoch. Only a fresh FM request can
    /// issue E2, and it must name the replacement candidate.
    pub fn bind_persisted_unissued_retry(
        &mut self,
        watch: &PersistedNodeWatch,
        source: &NodeInstance,
        inventory: &ra::LfumInventory,
    ) -> Result<()> {
        self.check_pair_owner()?;
        self.ra
            .bind_persisted_unissued_retry(watch.observed_member()?, source, inventory)?;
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
        self.report_persisted(Observation::Ready)
    }

    /// Observe an already launched replacement before Existing Open or
    /// on StandBy. Promotion must not yet have been dispatched.
    pub fn interrupted_singleton_report(&self) -> Result<PersistedNodeReport> {
        if self.persisted_pair() {
            return Err(Error::Unsupported);
        }
        self.report_persisted(Observation::Reopening)
    }

    /// Pin an opened S/I owner before dispatching Activate. Only a tracked
    /// same-CC Activate can account for a change on disk.
    pub fn interrupted_secondary_report(&self) -> Result<PersistedNodeReport> {
        if !self.persisted_pair() {
            return Err(Error::Unsupported);
        }
        self.report_persisted(Observation::Reopening)
    }

    /// Observe the exact configured peer during Build, without inferring copy success.
    pub fn building_primary_report(&self) -> Result<PersistedNodeReport> {
        if !self.persisted_pair() {
            return Err(Error::Unsupported);
        }
        self.report_persisted(Observation::Building)
    }

    /// Observe the reverted membership after the PC-only redirect commits.
    pub fn redirected_secondary_report(&self) -> Result<PersistedNodeReport> {
        if !self.persisted_pair() {
            return Err(Error::Unsupported);
        }
        self.report_persisted(Observation::Redirect)
    }

    /// Capture the reopened candidate and bound former Primary before
    /// tracking the FM retry. The binding alone cannot authorize a retry.
    pub fn bound_copy_election_report(&self) -> Result<PersistedNodeReport> {
        if !self.persisted_pair() {
            return Err(Error::Unsupported);
        }
        self.report_persisted(Observation::BoundCopyElection)
    }

    /// Validate the former Primary's authenticated inventory without
    /// installing a peer route or enabling an election request.
    pub fn unbound_copy_election_report(
        &mut self,
        source: &NodeInstance,
        inventory: &ra::LfumInventory,
    ) -> Result<PersistedNodeReport> {
        self.check_pair_owner()?;
        self.report_persisted(Observation::UnboundCopyElection(source, inventory))
    }

    /// The former Primary's inventory is acknowledged, but this candidate's
    /// claimed upload is not. Capturing the watch does not complete it.
    pub fn pending_copy_upload_report(
        &mut self,
        upload: u64,
        source: &NodeInstance,
        inventory: &ra::LfumInventory,
    ) -> Result<PersistedNodeReport> {
        self.check_pair_owner()?;
        self.report_persisted(Observation::PendingCopyUpload(upload, source, inventory))
    }

    /// Pin the committed PC-only candidate while waiting for local status
    /// or the peer's GetLSNReply. Neither result is part of the observation.
    pub fn pending_copy_election_report(&self) -> Result<PersistedNodeReport> {
        if !self.persisted_pair() {
            return Err(Error::Unsupported);
        }
        self.report_persisted(Observation::PendingCopyElection)
    }

    fn report_persisted(&self, observation: Observation<'_>) -> Result<PersistedNodeReport> {
        let reopening = matches!(
            observation,
            Observation::Reopening
                | Observation::Redirect
                | Observation::PendingCopyUpload(..)
                | Observation::UnboundCopyElection(..)
                | Observation::BoundCopyElection
                | Observation::PendingCopyElection
        );
        let selected = self.selected.as_ref().ok_or(Error::Unsupported)?;
        let snapshot = self.snapshot(selected.unit.id.guid.0);
        let state = snapshot.committed.ok_or(Error::Busy)?;
        if self.failure_fenced || snapshot.fenced {
            return Err(Error::Busy);
        }
        let live =
            state.phase == ra::Phase::Ready && state.runtime.is_some() && state.usage.is_some();
        let host = if reopening && self.persisted_pair() {
            if !live || !self.activation.is_persisted_successor() {
                return Err(Error::Busy);
            }
            self.activation.persisted_host_report()?
        } else if reopening {
            if !ra::reopening_singleton(&state.body)
                || state.reconfiguration.is_some()
                || !(live || state.phase == ra::Phase::Opening)
            {
                return Err(Error::Busy);
            }
            self.activation.reopening_host_report()?
        } else {
            if !live
                || !(ra::ready_persisted_singleton(&state.body)
                    || (ra::ready_persisted_pair(&state.body)
                        && state.persisted_membership().is_some()))
            {
                return Err(Error::Busy);
            }
            self.activation.persisted_host_report()?
        };
        let inventory = NodeInventory {
            ready: (*state.body).clone(),
            fm: self.fm_session().source,
            generation: self.generation_state().receive,
            peer: Trailing(
                self.persisted_pair()
                    .then(|| match observation {
                        Observation::Reopening => state.interrupted_secondary_peer(),
                        Observation::Building => state.building_primary_peer(),
                        Observation::PendingCopyUpload(upload, source, inventory) => self
                            .ra
                            .pending_copy_upload_peer(&state.body, upload, source, inventory),
                        Observation::UnboundCopyElection(source, inventory) => self
                            .ra
                            .unbound_copy_election_peer(&state.body, source, inventory),
                        Observation::BoundCopyElection => {
                            self.ra.bound_copy_election_peer(&state.body)
                        }
                        Observation::PendingCopyElection => state.pending_copy_election_peer(),
                        Observation::Redirect => state.redirected_secondary_peer(),
                        Observation::Ready => state.persisted_pair_peer(),
                    })
                    .transpose()?,
            ),
        };
        Ok(PersistedNodeReport {
            inventory: to_vec(&inventory).map_err(|_| Error::Protocol)?,
            host,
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
    /// Consume an unlaunched attempt. Drop the returned Store handle (do
    /// not close it) first. A pair cannot skip a committed replica instance.
    pub async fn restart_before_launch(
        self,
        fm: ra::FmSession,
        now_ticks: u64,
        description: NodeDescription,
    ) -> Result<(Self, Store)> {
        self.activation.check_before_launch()?;
        let (store, reopen) = self
            .reopen
            .restart_before_launch(fm, now_ticks, description)
            .await?;
        Self::attach(store, reopen, |instance| {
            self.activation.advance_before_launch(instance)
        })
        .await
    }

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
