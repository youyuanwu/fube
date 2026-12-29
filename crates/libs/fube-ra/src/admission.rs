use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FmMessage {
    Control,
    GenerationProposal,
    GenerationUpdate,
    LfumUploadReply,
}

/// Ordinary-control admission only, not readiness or native completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FmAdmission {
    Admitted,
    Stale,
}

/// Trusted host authority, independent of the native generation algorithm.
///
/// Callbacks run under the generation/admission lock, including deferred work.
/// They must be bounded, nonblocking and must not call back into the executor.
/// Admission checks are observational and may repeat at multiple boundaries;
/// a successful check is not a retained grant.
/// Update authority through `Executor::with_generation_state` using the same
/// lock order. Already-running native commits retain their original ownership.
pub trait FmAuthority: Send + Sync {
    fn source(&self) -> NodeInstance;

    fn admit(
        &self,
        source: &NodeInstance,
        _header: &GenerationHeader,
        _message: FmMessage,
        _state: &GenerationState,
    ) -> Result<()> {
        if source != &self.source() {
            return Err(Failure::Admission("configured FM session mismatch"));
        }
        Ok(())
    }

    /// Infallible publication after native update validation and reservation.
    fn generation_updated(&self, _source: &NodeInstance, _header: &GenerationHeader) {}
}

/// Fixed-source host profile; no successor grants or generation restrictions.
impl FmAuthority for NodeInstance {
    fn source(&self) -> NodeInstance {
        self.clone()
    }
}

impl Executor {
    /// Run bounded host-authority updates under native admission serialization.
    /// The callback must not block or call back into this executor.
    pub fn with_generation_state<T>(
        &self,
        apply: impl FnOnce(&GenerationState) -> Result<T>,
    ) -> Result<T> {
        let view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        apply(&view.generations)
    }

    /// Evaluate common ordinary-FM checks and host policy in one locked view.
    pub fn admit_fm(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<FmAdmission> {
        let view = lock(&self.shared.view);
        if !view.accepting {
            return Err(Failure::Closed);
        }
        self.shared.admit_fm(source, header, &view.generations)
    }
}

impl Shared {
    pub(super) fn fm_ready(&self, view: &View) -> bool {
        self.node_open && (self.initially_ready || view.uploads.get(Owner::Fm).is_some())
    }

    pub(super) fn ready(&self, view: &View) -> bool {
        self.fm_ready(view) && (self.fmm_source.is_none() || view.uploads.get(Owner::Fmm).is_some())
    }

    pub(super) fn admit_reporting(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
        view: &View,
    ) -> Result<FmAdmission> {
        if !header.for_fm_replica {
            return self.admit_fm(source, header, &view.generations);
        }
        self.fmm_source
            .as_ref()
            .ok_or(Failure::Unsupported("FMM reporting is gated"))?
            .admit(source, header, FmMessage::Control, &view.fmm_generations)?;
        Ok(if header.number.older_than(&view.fmm_generations.receive) {
            FmAdmission::Stale
        } else {
            FmAdmission::Admitted
        })
    }

    pub(super) fn admit_fm(
        &self,
        source: &NodeInstance,
        header: &GenerationHeader,
        generations: &GenerationState,
    ) -> Result<FmAdmission> {
        if source != &self.fm_authority.source() {
            return Err(Failure::Admission("configured FM session mismatch"));
        }
        if header.for_fm_replica {
            return Err(Failure::Unsupported("FMM control generation is gated"));
        }
        self.fm_authority
            .admit(source, header, FmMessage::Control, generations)?;
        Ok(if header.number.older_than(&generations.receive) {
            FmAdmission::Stale
        } else {
            FmAdmission::Admitted
        })
    }

    pub(super) fn admit_fm_work(&self, kind: &Kind, view: &View) -> Result<Option<FmAdmission>> {
        let (source, generation) = match kind {
            Kind::ReplicaUpReply {
                source, generation, ..
            } => {
                return self.admit_reporting(source, generation, view).map(Some);
            }
            Kind::DoReconfiguration {
                origin: ReconfigurationOrigin::Fm,
                source,
                generation,
            } => (source, generation),
            Kind::Add { source, generation }
            | Kind::AddPrimary { source, generation }
            | Kind::AddReplica { source, generation }
            | Kind::RemoveReplica { source, generation }
            | Kind::Remove { source, generation }
            | Kind::DeleteReplica { source, generation }
            | Kind::EndpointReply { source, generation }
            | Kind::ServiceTypeStatusReply {
                source, generation, ..
            }
            | Kind::NotificationReply { source, generation }
            | Kind::NodeActivate { source, generation }
            | Kind::NodeDeactivate { source, generation }
            | Kind::NodeUpdateService { source, generation } => (source, generation),
            _ => return Ok(None),
        };
        self.admit_fm(source, generation, &view.generations)
            .map(Some)
    }
}
