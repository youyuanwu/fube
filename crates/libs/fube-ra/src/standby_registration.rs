//! Trusted, serialized Hosting outcomes for an existing persisted replica.
use super::*;

/// After Hosting version selection. No registration or usage handle crosses
/// this model boundary. A failed usage increment is not a failed lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StandbyRegistration {
    Registered,
    LookupFailed(i64),
    UsageIncrementFailed,
}

#[derive(Default)]
enum Status {
    #[default]
    Unconfirmed,
    Waiting,
    Held,
}

#[derive(Default)]
pub(super) struct Registration {
    status: Status,
    failures: u64,
    health: Option<(HealthEvent, i64)>,
}

impl Registration {
    pub(super) fn held(&self) -> bool {
        matches!(self.status, Status::Held)
    }

    pub(super) fn waiting(&self) -> bool {
        matches!(self.status, Status::Waiting)
    }

    pub(super) fn confirm(&mut self) {
        self.status = Status::Held;
        self.failures = 0;
    }

    pub(super) fn lost(&mut self) {
        self.status = Status::Waiting;
        self.failures = 0;
    }
}

impl StandbyDiscovery {
    pub fn registered(&mut self, unit: &FailoverUnit, replica: &Replica) -> Result<Disposition> {
        self.registration_result(unit, replica, StandbyRegistration::Registered)
    }

    pub fn registration_health(&self, id: EntityId) -> Option<(HealthEvent, i64)> {
        self.units.get(&id)?.registration.health
    }

    /// Supply one normalized result per lookup, or a trusted registration
    /// notification. The caller owns Hosting handles and serializes attempts.
    pub fn registration_result(
        &mut self,
        unit: &FailoverUnit,
        replica: &Replica,
        result: StandbyRegistration,
    ) -> Result<Disposition> {
        let Some(ft) = self.units.get_mut(&unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        let local = &ft.body.replica;
        let closing = ft.delete.closing();
        if unit != &ft.body.unit
            || replica.node != local.node
            || replica.id != local.id
            || replica.instance != local.instance
            || ft.registration.held()
            || !(closing || (ft.delete.committed.is_none() && matches!(ft.reopen, Reopen::Opening)))
        {
            return Ok(Disposition::IgnoredStale);
        }
        if ft.delete.proposed.is_some() {
            return Err(Failure::Capacity);
        }
        let policy = self.config.policy(if closing {
            RetryState::RegistrationAtDrop
        } else {
            RetryState::Registration
        });
        let registration = &mut ft.registration;
        match result {
            StandbyRegistration::Registered => {
                if policy.clear(registration.failures) {
                    registration.health =
                        Some((HealthEvent::ClearServiceTypeRegistrationWarning, 0));
                }
                registration.confirm();
            }
            StandbyRegistration::UsageIncrementFailed => registration.status = Status::Waiting,
            StandbyRegistration::LookupFailed(0) => {
                return Err(Failure::Admission("expected failed registration lookup"));
            }
            StandbyRegistration::LookupFailed(error) => {
                // The existing-replica list, unlike new Open, retries even
                // disabled service types and unknown Hosting errors.
                let action = if error == APPLICATION_INSTANCE_DELETED {
                    Action::Drop
                } else {
                    let mut count = registration.failures;
                    let action = policy.failure(&mut count)?;
                    registration.failures = count;
                    action
                };
                registration.status = Status::Waiting;
                match action {
                    Action::Warning => {
                        registration.health =
                            Some((HealthEvent::ServiceTypeRegistrationWarning, error))
                    }
                    Action::Drop => ft.delete.finish(),
                    Action::None => {}
                }
            }
        }
        Ok(Disposition::Applied)
    }
}
