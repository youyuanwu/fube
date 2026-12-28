//! Stateful RAP callback admission, following Service Fabric's
//! ReplicatorOperationManager and OperationManager (Microsoft, MIT).
use super::*;

#[derive(Clone)]
pub(super) struct RevisionFence {
    source: Arc<AtomicU64>,
    pub(super) expected: u64,
    cancellation: Option<Cancellation>,
}

impl RevisionFence {
    fn capture(source: &Arc<AtomicU64>) -> Self {
        Self {
            source: source.clone(),
            expected: source.load(Ordering::Acquire),
            cancellation: None,
        }
    }

    pub(super) fn with_cancellation(mut self, cancel: &Cancellation) -> Self {
        self.cancellation = Some(cancel.clone());
        self
    }

    #[cfg(test)]
    pub(super) fn invalidate(&self) {
        advance(&self.source).unwrap();
    }

    #[cfg(test)]
    pub(super) fn same_revision(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.source, &other.source) && self.expected == other.expected
    }

    pub(super) fn is_current(&self) -> bool {
        self.source.load(Ordering::Acquire) == self.expected
            && self.cancellation.as_ref().is_none_or(|c| !c.is_cancelled())
    }
}

fn advance(revision: &AtomicU64) -> Result<()> {
    revision
        .try_update(Ordering::AcqRel, Ordering::Acquire, |value| {
            value.checked_add(1)
        })
        .map(|_| ())
        .map_err(|_| Error::ResourceLimit("stateful revision"))
}

#[derive(Default)]
pub(super) struct ReplicatorOperations {
    exclusive: Option<NativeApiName>,
    configuring: bool,
    removing: bool,
    catch_up: Option<(u64, Cancellation)>,
    cancelled_epoch: Option<Epoch>,
    sequence: u64,
    full_revision: Arc<AtomicU64>,
    primary_revision: Arc<AtomicU64>,
}

impl ReplicatorOperations {
    pub(super) fn next_generation(&self) -> Self {
        // Even delayed cleanup from a previous generation must not match a new remote.
        Self {
            sequence: self.sequence,
            ..Self::default()
        }
    }

    pub(super) fn next_sequence(&mut self) -> Result<u64> {
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or(Error::ResourceLimit("stateful operations"))?;
        Ok(self.sequence)
    }

    pub(super) fn full_fence(&self) -> RevisionFence {
        RevisionFence::capture(&self.full_revision)
    }

    pub(super) fn primary_fence(&self) -> RevisionFence {
        RevisionFence::capture(&self.primary_revision)
    }

    pub(super) fn owns_full_fence(&self, fence: &RevisionFence) -> bool {
        Arc::ptr_eq(&self.full_revision, &fence.source) && fence.is_current()
    }

    pub(super) fn revoke_configuration(&self) -> Result<()> {
        advance(&self.full_revision)
    }

    pub(super) fn revoke_primary(&self) -> Result<()> {
        advance(&self.primary_revision)
    }

    pub(super) fn admit_epoch(&mut self, current: Epoch, incoming: Epoch) -> Result<bool> {
        if self.cancelled_epoch.is_some_and(|epoch| incoming <= epoch) {
            return Ok(false);
        }
        if incoming > current {
            self.revoke_configuration()?;
            if incoming.primary() != current.primary() {
                self.revoke_primary()?;
            }
            self.cancelled_epoch = None;
        }
        Ok(true)
    }

    pub(super) fn catch_up_cancelled(&self) -> bool {
        self.cancelled_epoch.is_some()
    }

    pub(super) fn catching_up(&self) -> bool {
        self.catch_up.is_some()
    }

    pub(super) fn configuring(&self) -> bool {
        self.configuring
    }

    // Compatibility is directional: configuration may start during remote
    // work, but new remote callbacks cannot start during configuration.
    pub(super) fn can_build(&self) -> bool {
        self.exclusive.is_none() && !self.configuring
    }

    pub(super) fn can_remove(&self) -> bool {
        self.can_build() && !self.removing
    }

    pub(super) fn start_remove(&mut self) {
        debug_assert!(self.can_remove());
        self.removing = true;
    }

    pub(super) fn finish_remove(&mut self) {
        self.removing = false;
    }

    pub(super) fn start_configuration(&mut self) -> Result<RevisionFence> {
        if self.exclusive.is_some() || self.configuring || self.catch_up_cancelled() {
            return Err(Error::Closed);
        }
        self.configuring = true;
        Ok(self.full_fence())
    }

    pub(super) fn finish_configuration(&mut self, fence: &RevisionFence) -> bool {
        self.configuring = false;
        self.owns_full_fence(fence) && !self.catch_up_cancelled()
    }

    pub(super) fn start_catch_up(&mut self) -> Result<(u64, Cancellation, RevisionFence)> {
        if self.exclusive.is_some() || self.catching_up() || self.catch_up_cancelled() {
            return Err(Error::Closed);
        }
        let sequence = self.next_sequence()?;
        let cancel = Cancellation::default();
        self.catch_up = Some((sequence, cancel.clone()));
        Ok((sequence, cancel, self.full_fence()))
    }

    pub(super) fn finish_catch_up(&mut self, sequence: u64, fence: &RevisionFence) -> bool {
        let Some((_, cancel)) = self.catch_up.take_if(|(owner, _)| *owner == sequence) else {
            return false;
        };
        !cancel.is_cancelled() && self.owns_full_fence(fence)
    }

    pub(super) fn signal_catch_up(&self) {
        if let Some((_, cancel)) = &self.catch_up {
            cancel.cancel();
        }
    }

    /// A cancellation before the wait starts also disallows its later installation.
    pub(super) fn cancel_catch_up(&mut self, epoch: Epoch) -> Result<Option<RevisionFence>> {
        if self
            .cancelled_epoch
            .is_some_and(|cancelled| epoch < cancelled)
        {
            return Ok(None);
        }
        if self.cancelled_epoch != Some(epoch) {
            self.revoke_configuration()?;
            self.cancelled_epoch = Some(epoch);
        }
        self.signal_catch_up();
        Ok((!self.catching_up() && !self.configuring).then(|| self.full_fence()))
    }

    pub(super) fn finish_exclusive(&mut self) {
        self.exclusive = None;
    }

    // Open/Close/Abort already own the lifecycle gate. In particular Abort
    // must not replace the failed API retained for an Open error reply.
    pub(super) fn track_lifecycle(&mut self, api: NativeApiName) {
        self.exclusive = Some(api);
    }

    pub(super) fn query(&self, building: bool) -> NativeReplicatorOperation {
        use NativeReplicatorOperation as Op;
        let mut flags = match self.exclusive {
            Some(NativeApiName::Open) => Op::OPEN,
            Some(NativeApiName::Close) => Op::CLOSE,
            Some(NativeApiName::Abort) => Op::ABORT,
            Some(NativeApiName::ChangeRole) => Op::CHANGE_ROLE,
            Some(NativeApiName::OnDataLoss) => Op::ON_DATA_LOSS,
            Some(NativeApiName::UpdateEpoch) => Op::UPDATE_EPOCH,
            _ => Op::empty(),
        };
        if self.catching_up() {
            flags.insert(Op::WAIT_FOR_CATCH_UP);
        }
        if building {
            flags.insert(Op::BUILD);
        }
        if flags.is_empty() {
            Op::NONE
        } else {
            flags
        }
    }
}

impl State {
    pub(super) fn can_start_exclusive(&self) -> bool {
        self.operations.exclusive.is_none()
            && !self.operations.configuring
            && !self.operations.removing
            && !self.operations.catching_up()
            && !self.remotes.busy()
    }

    pub(super) fn start_exclusive(&mut self, api: NativeApiName) -> Result<()> {
        if !self.can_start_exclusive() {
            return Err(Error::Closed);
        }
        self.operations.exclusive = Some(api);
        self.error_api = NativeApi::new(NativeInterfaceName::Replicator, api);
        Ok(())
    }
}
