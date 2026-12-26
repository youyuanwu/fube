//! Stateful RAP UpdateConfiguration action selection, following Service Fabric's
//! ReconfigurationAgentProxy and ProxyActionsList (Microsoft, MIT).
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Plan {
    ObserveOnly,
    Promote,
    Demote,
    FinishDemotion,
    Activate,
    GetStatus,
    Acknowledge,
    DataLossReported,
    UpdateAndCatchUp,
    UpdateCurrent,
    UpdateCatchUp,
    RefreshDuringCatchUp,
    RefreshAfterCatchUp,
}

impl Plan {
    /// Decide against the old roles and epoch, before publishing the request.
    /// None drops incompatible or late work without a semantic reply.
    pub(super) fn select(
        state: &State,
        requested: ReplicaRole,
        epoch: Epoch,
        flags: NativeProxyFlags,
    ) -> Option<Self> {
        use ReplicaRole::{ActiveSecondary as Secondary, IdleSecondary as Idle, Primary};

        let status = state.status.lock().unwrap();
        let same_epoch = epoch == status.current_epoch;
        let stage = state
            .pending_configuration
            .unwrap_or(status.configuration_stage);
        let catch_up = flags.contains(NativeProxyFlags::CATCH_UP);
        let service = status.service_role;
        let replicator = status.replicator_role;
        let aligned = service == requested && replicator == requested;

        if same_epoch
            && catch_up
            && stage == ConfigurationStage::Current
            && requested == Primary
            && replicator != ReplicaRole::Unknown
        {
            return None;
        }
        if state.operations.catching_up() {
            // A membership change may overlap a wait, never a second wait or role change.
            return (aligned && requested == Primary).then_some(Self::RefreshDuringCatchUp);
        }
        // Reporting follows the configuration role even when no lifecycle
        // action is supported or an outstanding build blocks ChangeRole.
        if !matches!(requested, Primary | Secondary)
            || (replicator != requested && !state.can_start_exclusive())
        {
            return Some(Self::ObserveOnly);
        }
        match requested {
            Primary if !aligned || status.current_role != Primary || state.endpoint.required() => {
                Some(Self::Promote)
            }
            Primary if flags.contains(NativeProxyFlags::END_RECONFIGURATION) => {
                Some(Self::UpdateCurrent)
            }
            Primary if catch_up && same_epoch => Some(match status.catch_up {
                CatchUpResult::NotStarted => Self::UpdateAndCatchUp,
                CatchUpResult::Completed => Self::RefreshAfterCatchUp,
                CatchUpResult::DataLossReported => Self::DataLossReported,
            }),
            Primary if catch_up => Some(Self::UpdateAndCatchUp),
            Primary if same_epoch && stage == ConfigurationStage::Current => {
                Some(Self::UpdateCurrent)
            }
            Primary => Some(Self::UpdateCatchUp),
            Secondary if replicator == Primary => Some(Self::Demote),
            Secondary if replicator == Secondary && service == Primary => {
                Some(Self::FinishDemotion)
            }
            Secondary if replicator == Idle || service == Idle => Some(Self::Activate),
            Secondary if aligned && catch_up => Some(Self::GetStatus),
            Secondary if aligned => Some(Self::Acknowledge),
            _ => None,
        }
    }
}
