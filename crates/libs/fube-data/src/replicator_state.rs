// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/ReplicatorState.{h,cpp} and Replicator.cpp
// at 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

use fube_core::{hosting::EpochDomains, Epoch, Error, ErrorKind, ReplicaRole, Result};

pub(crate) enum EpochPlan {
    Complete(ReplicatorState),
    Drain {
        next: ReplicatorState,
        action: Option<RoleTransition>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RoleTransition {
    CreateInitialPrimary,
    CreateInitialSecondary,
    PromoteSecondaryToPrimary,
    DemotePrimaryToSecondary,
    PromoteIdleToActive,
    ClosePrimary,
    CloseSecondary,
    NoRole,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Shutdown {
    Close,
    Abort,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Created,
    Opened,
    ChangingRole(ReplicaRole),
    RoleAssigned,
    CheckingDataLoss,
    Faulted,
    Closing,
    Closed,
    Aborting,
    Aborted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReplicatorState {
    phase: Phase,
    // The outgoing role owns its queues through the drain. Never expose the
    // target as the serving role before the transition succeeds.
    role: ReplicaRole,
}

impl ReplicatorState {
    pub(crate) fn new() -> Self {
        Self {
            phase: Phase::Created,
            role: ReplicaRole::Unknown,
        }
    }

    pub(crate) fn role(self) -> ReplicaRole {
        self.role
    }

    pub(crate) fn open(&mut self) -> Result<()> {
        if self.phase != Phase::Created {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "replicator already opened",
            ));
        }
        self.phase = Phase::Opened;
        Ok(())
    }

    pub(crate) fn is_opened(self) -> bool {
        self.phase == Phase::Opened
    }

    pub(crate) fn is_transitioning(self) -> bool {
        matches!(self.phase, Phase::ChangingRole(_) | Phase::CheckingDataLoss)
    }

    /// Stage the transition on a copy. Queue and callback admission can still
    /// reject it without fencing the serving role.
    pub(crate) fn plan_epoch(
        mut self,
        epoch: Epoch,
        minimum: Option<Epoch>,
        target: Option<ReplicaRole>,
    ) -> Result<EpochPlan> {
        if epoch.data_loss_number < 0
            || epoch.configuration_number < 0
            || minimum.is_some_and(|minimum| epoch.primary() < minimum)
        {
            return Err(Error::InvalidInput("stale epoch"));
        }
        let action = match target {
            Some(role) => Some(self.begin_change(role)?),
            None if !self.has_role() => {
                return Err(Error::new(
                    ErrorKind::InvalidState,
                    "epoch update requires an assigned role",
                ))
            }
            // SecondaryReplicator.UpdateEpochAsyncOperation: equal epochs
            // neither drain nor reconcile the provider's independent log.
            None if self.has_secondary() && minimum == Some(epoch.primary()) => {
                return Ok(EpochPlan::Complete(self));
            }
            None => None,
        };
        // SecondaryReplicator::PromoteToActiveSecondary with RequireServiceAck
        // reuses both streams immediately, even during an epoch drain.
        if action == Some(RoleTransition::PromoteIdleToActive) {
            self.finish_change()?;
            return Ok(EpochPlan::Complete(self));
        }
        Ok(EpochPlan::Drain { next: self, action })
    }

    pub(crate) fn begin_change(&mut self, target: ReplicaRole) -> Result<RoleTransition> {
        use ReplicaRole::{ActiveSecondary, IdleSecondary, None, Primary};
        use RoleTransition::*;
        let action = match (self.phase, self.role, target) {
            (Phase::Opened, _, Primary) => CreateInitialPrimary,
            (Phase::Opened, _, IdleSecondary | ActiveSecondary) => CreateInitialSecondary,
            (Phase::Opened | Phase::Faulted, _, None) => NoRole,
            (Phase::RoleAssigned, Primary, ActiveSecondary) => DemotePrimaryToSecondary,
            (Phase::RoleAssigned, Primary, None) => ClosePrimary,
            (Phase::RoleAssigned, IdleSecondary, ActiveSecondary) => PromoteIdleToActive,
            (Phase::RoleAssigned, IdleSecondary | ActiveSecondary, Primary) => {
                PromoteSecondaryToPrimary
            }
            (Phase::RoleAssigned, IdleSecondary | ActiveSecondary, None) => CloseSecondary,
            _ => {
                return Err(Error::new(
                    ErrorKind::InvalidState,
                    "invalid replicator role transition",
                ))
            }
        };
        self.phase = Phase::ChangingRole(target);
        Ok(action)
    }

    pub(crate) fn finish_change(&mut self) -> Result<()> {
        let Phase::ChangingRole(target) = self.phase else {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "no pending role change",
            ));
        };
        self.role = target;
        self.phase = Phase::RoleAssigned;
        Ok(())
    }

    pub(crate) fn has_role(self) -> bool {
        self.phase == Phase::RoleAssigned && self.role != ReplicaRole::None
    }

    pub(crate) fn require_primary(self) -> Result<()> {
        let kind = match self.phase {
            Phase::RoleAssigned if self.role == ReplicaRole::Primary => return Ok(()),
            Phase::RoleAssigned => ErrorKind::NotPrimary,
            Phase::Opened | Phase::ChangingRole(_) | Phase::CheckingDataLoss => {
                ErrorKind::ReconfigurationPending
            }
            _ => ErrorKind::ObjectClosed,
        };
        Err(Error::new(kind, "replicator is not an active primary"))
    }

    pub(crate) fn has_secondary(self) -> bool {
        matches!(
            self.role,
            ReplicaRole::IdleSecondary | ReplicaRole::ActiveSecondary
        ) && matches!(
            self.phase,
            Phase::RoleAssigned | Phase::ChangingRole(_) | Phase::Closing | Phase::Aborting
        )
    }

    pub(crate) fn begin_data_loss(&mut self) -> Result<()> {
        self.require_primary()?;
        self.phase = Phase::CheckingDataLoss;
        Ok(())
    }

    pub(crate) fn finish_data_loss(&mut self) -> Result<()> {
        if self.phase != Phase::CheckingDataLoss {
            return Err(Error::new(
                ErrorKind::InvalidState,
                "no pending data loss check",
            ));
        }
        self.phase = Phase::RoleAssigned;
        Ok(())
    }

    pub(crate) fn fault(&mut self) {
        self.phase = Phase::Faulted;
    }

    pub(crate) fn begin_shutdown(&mut self, shutdown: Shutdown) -> Result<()> {
        self.phase = match (shutdown, self.phase) {
            (Shutdown::Close, Phase::Opened | Phase::RoleAssigned | Phase::Faulted) => {
                Phase::Closing
            }
            (
                Shutdown::Abort,
                Phase::Created
                | Phase::Opened
                | Phase::RoleAssigned
                | Phase::Faulted
                | Phase::Closing
                | Phase::Closed,
            ) => Phase::Aborting,
            _ => {
                return Err(Error::new(
                    ErrorKind::InvalidState,
                    "invalid replicator shutdown",
                ))
            }
        };
        Ok(())
    }

    pub(crate) fn finish_shutdown(&mut self) -> Result<()> {
        self.phase = match self.phase {
            Phase::Closing => Phase::Closed,
            Phase::Aborting => Phase::Aborted,
            _ => return Err(Error::new(ErrorKind::InvalidState, "no pending shutdown")),
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ReplicaRole::{ActiveSecondary, IdleSecondary, Primary, Unknown};
    use RoleTransition::*;

    fn opened() -> ReplicatorState {
        let mut state = ReplicatorState::new();
        state.open().unwrap();
        state
    }

    #[test]
    fn change_role_matrix_selects_actions_and_rejects_without_mutation() {
        let roles = [
            Unknown,
            ReplicaRole::None,
            Primary,
            IdleSecondary,
            ActiveSecondary,
        ];
        let cases = [
            (
                Unknown,
                vec![
                    (ReplicaRole::None, NoRole),
                    (Primary, CreateInitialPrimary),
                    (IdleSecondary, CreateInitialSecondary),
                    (ActiveSecondary, CreateInitialSecondary),
                ],
            ),
            (ReplicaRole::None, vec![]),
            (
                Primary,
                vec![
                    (ReplicaRole::None, ClosePrimary),
                    (ActiveSecondary, DemotePrimaryToSecondary),
                ],
            ),
            (
                IdleSecondary,
                vec![
                    (ReplicaRole::None, CloseSecondary),
                    (Primary, PromoteSecondaryToPrimary),
                    (ActiveSecondary, PromoteIdleToActive),
                ],
            ),
            (
                ActiveSecondary,
                vec![
                    (ReplicaRole::None, CloseSecondary),
                    (Primary, PromoteSecondaryToPrimary),
                ],
            ),
        ];
        for (from, allowed) in cases {
            let mut initial = opened();
            if from != Unknown {
                initial.begin_change(from).unwrap();
                initial.finish_change().unwrap();
            }
            for target in roles {
                let mut state = initial;
                let result = state.begin_change(target);
                if let Some((_, expected)) = allowed.iter().find(|(role, _)| *role == target) {
                    assert_eq!(result.unwrap(), *expected);
                    assert_eq!(state.role(), from);
                    assert!(state.begin_change(Primary).is_err());
                    assert_eq!(
                        state.require_primary().unwrap_err().kind(),
                        ErrorKind::ReconfigurationPending
                    );
                    assert_eq!(
                        state.has_secondary(),
                        matches!(from, IdleSecondary | ActiveSecondary)
                    );
                    state.finish_change().unwrap();
                    assert_eq!(state.role(), target);
                    assert!(state.finish_change().is_err());
                } else {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidState);
                    assert_eq!(state, initial);
                }
            }
        }
    }

    #[test]
    fn data_loss_fences_primary_operations_until_completion() {
        let mut state = opened();
        assert!(state.begin_data_loss().is_err());
        state.begin_change(Primary).unwrap();
        state.finish_change().unwrap();
        state.begin_data_loss().unwrap();
        assert_eq!(
            state.require_primary().unwrap_err().kind(),
            ErrorKind::ReconfigurationPending
        );
        assert!(state.begin_change(ActiveSecondary).is_err());
        assert!(state.begin_shutdown(Shutdown::Close).is_err());
        state.finish_data_loss().unwrap();
        state.require_primary().unwrap();
        assert!(state.finish_data_loss().is_err());
    }

    #[test]
    fn creation_fault_and_terminal_transitions_gate_access() {
        let mut state = ReplicatorState::new();
        assert!(state.begin_change(Primary).is_err());
        assert!(state.begin_shutdown(Shutdown::Close).is_err());
        state.open().unwrap();
        assert!(state.open().is_err());
        state.begin_change(IdleSecondary).unwrap();
        assert!(!state.has_secondary());
        state.finish_change().unwrap();
        assert_eq!(
            state.require_primary().unwrap_err().kind(),
            ErrorKind::NotPrimary
        );
        let mut closing = state;
        closing.begin_shutdown(Shutdown::Close).unwrap();
        assert!(closing.has_secondary());
        closing.finish_shutdown().unwrap();
        assert!(!closing.has_secondary());
        assert!(closing.begin_change(Primary).is_err());

        state.fault();
        assert!(!state.has_secondary());
        assert!(state.begin_change(Primary).is_err());
        assert_eq!(state.begin_change(ReplicaRole::None).unwrap(), NoRole);
        state.finish_change().unwrap();
        state.begin_shutdown(Shutdown::Close).unwrap();
        state.begin_shutdown(Shutdown::Abort).unwrap();
        state.finish_shutdown().unwrap();
        assert!(state.open().is_err());
        assert!(state.begin_shutdown(Shutdown::Close).is_err());
    }
}
