//! Stateful RAP idle ownership, following Service Fabric's FailoverUnitProxy
//! and ReplicatorBuildIdleReplicaAsyncOperation (Microsoft, MIT).
use super::binding::{self, NativeInvocationKind};
use super::reconfiguration::information;
use super::*;

const MAX_REMOTE_TOMBSTONES: usize = 256;
const REPLICA_DOES_NOT_EXIST: i64 = 0x80071be8u32 as i32 as i64;
type Node = [u8; 16];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Building,
    Ready,
    Removing,
    CleanupRequired,
    Retryable,
    Retired,
    Dropped,
}

struct Remote {
    descriptor: w::Replica,
    phase: Phase,
    cancel: Cancellation,
    sequence: u64,
}

impl Remote {
    fn busy(&self) -> bool {
        matches!(self.phase, Phase::Building | Phase::Removing)
    }
}

#[derive(Default)]
pub(super) struct RemoteReplicas {
    entries: HashMap<Node, Remote>,
}

impl RemoteReplicas {
    pub(super) fn clear(&mut self) {
        self.entries.clear();
    }

    pub(super) fn cancel_all(&self) {
        for remote in self.entries.values() {
            remote.cancel.cancel();
        }
    }

    pub(super) fn busy(&self) -> bool {
        self.entries.values().any(Remote::busy)
    }

    pub(super) fn building(&self) -> bool {
        self.entries.values().any(|r| r.phase == Phase::Building)
    }

    pub(super) fn owns(&self, node: Node, sequence: u64) -> bool {
        self.entries
            .get(&node)
            .is_some_and(|r| r.sequence == sequence)
    }

    #[cfg(test)]
    pub(super) fn busy_on(&self, node: Node) -> bool {
        self.entries.get(&node).is_some_and(Remote::busy)
    }

    #[cfg(test)]
    pub(super) fn invalidate(&mut self, node: Node) {
        self.entries.get_mut(&node).unwrap().sequence += 1;
    }

    pub(super) fn adopt(
        &mut self,
        current: &NativeReplicaSetConfiguration,
        previous: Option<&NativeReplicaSetConfiguration>,
        observations: &[NativeReplicaDescriptor],
    ) {
        // PC-only ownership transfers only for a replica with no CC role.
        let previous_only = previous
            .into_iter()
            .flat_map(|pc| &pc.replicas)
            .filter(|r| {
                observations
                    .iter()
                    .any(|o| o.node_id == r.node_id && o.role == ReplicaRole::None)
            });
        for member in current.replicas.iter().chain(previous_only) {
            let Some(remote) = self.entries.get_mut(&member.node_id) else {
                continue;
            };
            if remote.phase == Phase::Ready
                && member.incarnation == remote.descriptor.instance
                && member.replica_id == remote.descriptor.id
                && member.node_instance == remote.descriptor.node.instance
            {
                remote.phase = Phase::Retired;
                remote.cancel.cancel();
            }
        }
    }
}

pub(super) enum RemoteCommand {
    Build,
    Remove,
}

#[derive(Clone, Copy)]
enum Action {
    Build,
    Remove(ReplicaRemoval),
}

struct Call {
    action: Action,
    sequence: u64,
    cancel: Cancellation,
    revision: RevisionFence,
    replicator: Arc<dyn IPrimaryReplicator>,
    lifetime: Cancellation,
}

enum Plan {
    Ignore,
    Reply(ProxyReplyKind, RevisionFence),
    Cleanup(u64),
    Invoke(Call),
}

impl State {
    fn accepts_build(&self, request: &w::ProxyRequest) -> bool {
        let status = self.status.lock().unwrap();
        !stale(&self.request, request)
            && self.valid.load(Ordering::Acquire)
            && status.lifecycle == ReplicaLifecycle::Open
            && status.replicator_open
            && self.operations.can_build()
            && self.ready
            && self.last_primary_epoch == api_epoch(&request.unit.current).primary()
            && status.service_role == ReplicaRole::Primary
            && status.replicator_role == ReplicaRole::Primary
    }

    fn plan_build(&mut self, request: &w::ProxyRequest, node: Node) -> Result<Plan> {
        if !self.accepts_build(request) {
            return Ok(Plan::Ignore);
        }
        let descriptor = &request.remote.0[0];
        if let Some(old) = self.remotes.entries.get(&node) {
            if descriptor.instance < old.descriptor.instance {
                return Ok(Plan::Ignore);
            }
            let newer = descriptor.instance > old.descriptor.instance;
            match old.phase {
                Phase::Building => {
                    if newer {
                        old.cancel.cancel();
                    }
                    return Ok(Plan::Ignore);
                }
                Phase::Removing => return Ok(Plan::Ignore),
                Phase::Dropped | Phase::Retired if !newer => return Ok(Plan::Ignore),
                Phase::Ready if !newer => {
                    return Ok(Plan::Reply(
                        ProxyReplyKind::BuildIdleReplica,
                        self.operations
                            .primary_fence()
                            .with_cancellation(&old.cancel),
                    ));
                }
                Phase::Ready | Phase::Retired | Phase::CleanupRequired => {
                    return Ok(Plan::Cleanup(old.sequence));
                }
                Phase::Dropped | Phase::Retryable => {}
            }
        }
        self.start_remote(node, descriptor, Action::Build)
            .map(Plan::Invoke)
    }

    fn prepare_cleanup(
        &mut self,
        request: &mut w::ProxyRequest,
        node: Node,
        sequence: u64,
    ) -> Result<Option<(NativeReplicaDescriptor, Call)>> {
        // An intervening retry can finish cleanup and rebuild the same incarnation.
        let Some(old) = self
            .remotes
            .entries
            .get(&node)
            .filter(|r| r.sequence == sequence)
        else {
            return Ok(None);
        };
        if !self.accepts_build(request) || !self.operations.can_remove() {
            return Ok(None);
        }
        let info = information(&old.descriptor, false)?;
        request.remote.0[0] = old.descriptor.clone();
        self.operations.revoke_configuration()?;
        self.applied_configuration = None;
        let call = self.start_remote(
            node,
            &request.remote.0[0],
            Action::Remove(ReplicaRemoval::BuildRetryCleanup),
        )?;
        Ok(Some((info, call)))
    }

    fn plan_remove(&mut self, request: &w::ProxyRequest, node: Node) -> Result<Plan> {
        if stale(&self.request, request)
            || !self.valid.load(Ordering::Acquire)
            || self.status.lock().unwrap().lifecycle != ReplicaLifecycle::Open
            || !self.operations.can_remove()
        {
            return Ok(Plan::Ignore);
        }
        let descriptor = &request.remote.0[0];
        let reply = ProxyReplyKind::RemoveIdleReplica;
        if let Some(old) = self.remotes.entries.get_mut(&node) {
            if descriptor.instance < old.descriptor.instance {
                return Ok(Plan::Ignore);
            }
            if descriptor.instance == old.descriptor.instance {
                if old.phase == Phase::Retryable {
                    old.phase = Phase::Dropped;
                    old.cancel.cancel();
                }
                if matches!(old.phase, Phase::Retired | Phase::Dropped) {
                    return Ok(Plan::Reply(reply, self.operations.primary_fence()));
                }
            }
        } else if self.remotes.entries.len() >= MAX_REMOTE_TOMBSTONES {
            return Err(Error::ResourceLimit("remote tombstones"));
        }
        self.operations.revoke_configuration()?;
        self.applied_configuration = None;
        if let Some(old) = self.remotes.entries.get(&node) {
            if old.phase == Phase::Building {
                old.cancel.cancel();
                return Ok(Plan::Ignore);
            }
            if !matches!(old.phase, Phase::Dropped | Phase::Retryable) {
                return self
                    .start_remote(node, descriptor, Action::Remove(ReplicaRemoval::Idle))
                    .map(Plan::Invoke);
            }
        }
        // There is no replicator resource to remove. Only an explicit idle
        // removal makes the tombstone terminal for this incarnation.
        self.install_remote(node, descriptor, Phase::Dropped)?;
        Ok(Plan::Reply(reply, self.operations.primary_fence()))
    }

    fn install_remote(
        &mut self,
        node: Node,
        descriptor: &w::Replica,
        phase: Phase,
    ) -> Result<(u64, Cancellation)> {
        if !self.remotes.entries.contains_key(&node)
            && self.remotes.entries.len() >= MAX_REMOTE_TOMBSTONES
        {
            return Err(Error::ResourceLimit("remote tombstones"));
        }
        let sequence = self.operations.next_sequence()?;
        let cancel = Cancellation::default();
        let entry = Remote {
            descriptor: descriptor.clone(),
            phase,
            cancel: cancel.clone(),
            sequence,
        };
        if let Some(old) = self.remotes.entries.insert(node, entry) {
            old.cancel.cancel();
        }
        Ok((sequence, cancel))
    }

    // Only actual callbacks acquire a participant. Cached replies and queued
    // cleanup must not hold a final replicator reference behind IPC backpressure.
    fn start_remote(
        &mut self,
        node: Node,
        descriptor: &w::Replica,
        action: Action,
    ) -> Result<Call> {
        let replicator = self.replicator.clone().ok_or(Error::Closed)?;
        let phase = match action {
            Action::Build => Phase::Building,
            Action::Remove(_) => Phase::Removing,
        };
        let (sequence, cancel) = self.install_remote(node, descriptor, phase)?;
        if phase == Phase::Removing {
            self.operations.start_remove();
            self.error_api = NativeApi::new(
                NativeInterfaceName::Replicator,
                NativeApiName::RemoveReplica,
            );
        }
        Ok(Call {
            action,
            sequence,
            cancel,
            revision: self.operations.primary_fence(),
            replicator,
            lifetime: self.cancel.clone(),
        })
    }

    fn finish_remote(
        &mut self,
        node: Node,
        sequence: u64,
        action: Action,
        success: bool,
    ) -> Result<()> {
        if matches!(action, Action::Remove(_)) {
            self.operations.finish_remove();
            self.operations.revoke_configuration()?;
            self.applied_configuration = None;
        }
        if let Some(remote) = self
            .remotes
            .entries
            .get_mut(&node)
            .filter(|r| r.sequence == sequence)
        {
            remote.phase = match (success, action) {
                (false, _) => Phase::CleanupRequired,
                (true, Action::Build) => Phase::Ready,
                (true, Action::Remove(ReplicaRemoval::Idle)) => Phase::Dropped,
                (true, Action::Remove(ReplicaRemoval::BuildRetryCleanup)) => Phase::Retryable,
            };
        }
        Ok(())
    }
}

impl Registry {
    pub(super) async fn remote_control(
        &self,
        unit: &Unit,
        action: RemoteCommand,
        mut request: w::ProxyRequest,
    ) -> Result<()> {
        let info = information(&request.remote.0[0], false)?;
        let plan = {
            let mut state = unit.state.lock().unwrap();
            match action {
                RemoteCommand::Build => state.plan_build(&request, info.node_id)?,
                RemoteCommand::Remove => state.plan_remove(&request, info.node_id)?,
            }
        };
        match plan {
            Plan::Cleanup(sequence) => {
                #[cfg(test)]
                self.hold_build_cleanup().await;
                let cleanup = unit.state.lock().unwrap().prepare_cleanup(
                    &mut request,
                    info.node_id,
                    sequence,
                )?;
                if let Some((old, call)) = cleanup {
                    self.invoke_remote(unit, request, old, call).await?;
                }
                #[cfg(test)]
                self.hold_remote_reply().await;
                Ok(())
            }
            Plan::Reply(reply, revision) => {
                self.reply_guarded(
                    unit,
                    reply,
                    request,
                    None,
                    ReplyControl {
                        api: None,
                        revision: Some(revision),
                    },
                )
                .await
            }
            Plan::Invoke(call) => self.invoke_remote(unit, request, info, call).await,
            Plan::Ignore => Ok(()),
        }
    }

    async fn invoke_remote(
        &self,
        unit: &Unit,
        request: w::ProxyRequest,
        info: NativeReplicaDescriptor,
        call: Call,
    ) -> Result<()> {
        let Call {
            action,
            sequence,
            cancel,
            revision,
            replicator,
            lifetime,
        } = call;
        let node = info.node_id;
        let kind = match action {
            Action::Build => NativeInvocationKind::Build,
            Action::Remove(purpose) => NativeInvocationKind::Remove(purpose),
        };
        let bound = binding::issue(
            unit,
            &request,
            binding::IssueInput {
                kind,
                current: None,
                previous: None,
                replica: Some(info.clone()),
                revision: revision.clone(),
                remote: Some((node, sequence)),
                cancellation: cancel.clone(),
            },
        )
        .and_then(|invocation| {
            binding::bind(invocation.clone(), replicator).map(|control| (invocation, control))
        });
        let operation_cancel = cancel.clone();
        let result = match bound {
            Err(error) => Err(error),
            Ok((invocation, replicator)) => self
                .complete(async move {
                    match action {
                        Action::Build => {
                            replicator.build_replica(info.sdk(), operation_cancel).await
                        }
                        Action::Remove(_) => {
                            replicator.remove_replica(info.replica_id).or_else(|error| {
                                if !error.is_uncertain()
                                    && error.native_code() == Some(REPLICA_DOES_NOT_EXIST)
                                {
                                    Ok(())
                                } else {
                                    Err(error)
                                }
                            })
                        }
                    }
                })
                .await
                .and_then(|()| invocation.validate()),
        };
        let revision = revision.with_cancellation(&cancel);
        {
            let mut state = unit.state.lock().unwrap();
            let success = result.is_ok() && !lifetime.is_cancelled() && revision.is_current();
            state.finish_remote(node, sequence, action, success)?;
        }
        if cancel.is_cancelled() || lifetime.is_cancelled() {
            return Ok(());
        }
        let (reply, api) = match action {
            Action::Build => (ProxyReplyKind::BuildIdleReplica, NativeApi::default()),
            Action::Remove(ReplicaRemoval::Idle) => (
                ProxyReplyKind::RemoveIdleReplica,
                NativeApi::new(
                    NativeInterfaceName::Replicator,
                    NativeApiName::RemoveReplica,
                ),
            ),
            Action::Remove(ReplicaRemoval::BuildRetryCleanup) => return Ok(()),
        };
        self.reply_guarded(
            unit,
            reply,
            request,
            result.err(),
            ReplyControl {
                api: Some(api),
                revision: Some(revision),
            },
        )
        .await
    }
}
