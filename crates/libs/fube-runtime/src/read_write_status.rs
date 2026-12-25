//! Stateful RAP access policy, following Service Fabric's FailoverUnitProxy
//! ReadWriteStatusCalculator and HasMinReplicaSetAndWriteQuorum (Microsoft, MIT).
use super::*;
use crate::extensions::EpochDomains;
use ReplicaRole::{ActiveSecondary as Secondary, IdleSecondary as Idle, Primary};
use ServicePartitionAccessStatus::{Granted, NoWriteQuorum, NotPrimary, ReconfigurationPending};

enum Quorum {
    Current,
    Joint,
}

pub(super) fn calculate(
    status: &ReplicaDiagnostics,
) -> (ServicePartitionAccessStatus, ServicePartitionAccessStatus) {
    let denied = (NotPrimary, NotPrimary);
    let pending = (ReconfigurationPending, ReconfigurationPending);
    let aligned =
        status.service_role == status.current_role && status.replicator_role == status.current_role;
    let primary = |quorum| (Granted, write_status(status, quorum));
    match status.lifecycle {
        ReplicaLifecycle::Closing | ReplicaLifecycle::Closed => return denied,
        ReplicaLifecycle::Opening => {
            return match status.current_role {
                Primary if aligned => primary(Quorum::Current),
                Primary => pending,
                _ => denied,
            }
        }
        ReplicaLifecycle::Open => {}
    }
    // A reopened standby still carries its old configuration role.
    if status.current_role == Idle || status.service_role == ReplicaRole::Unknown {
        return denied;
    }
    if status.previous_epoch == Epoch::INVALID {
        return if status.service_role == Primary {
            primary(Quorum::Current)
        } else {
            denied
        };
    }
    if status.configuration.is_empty() && status.current_role == Secondary {
        return denied;
    }

    let changing_primary = status.previous_epoch.primary() != status.current_epoch.primary();
    let before_catch_up = status.catch_up == CatchUpResult::NotStarted;
    let catching_up = status.configuration_stage == ConfigurationStage::CatchUp;
    match (changing_primary, status.current_role) {
        (true, Primary) if !aligned || before_catch_up => pending,
        (true, Primary) if catching_up => (Granted, ReconfigurationPending),
        (true, Primary) => primary(Quorum::Current),
        (true, Secondary) if !before_catch_up => denied,
        (true, Secondary) if status.configuration_stage == ConfigurationStage::PreWriteRevoke => {
            primary(Quorum::Joint)
        }
        (true, Secondary) => (Granted, ReconfigurationPending),
        (true, _) => denied,
        (false, _) if before_catch_up || catching_up => primary(Quorum::Joint),
        (false, _) => primary(Quorum::Current),
    }
}

fn write_status(status: &ReplicaDiagnostics, quorum: Quorum) -> ServicePartitionAccessStatus {
    // The local primary counts in both sets. The new primary may be a remote
    // CC member during demotion; only remote secondaries count in PC.
    let (mut cc, mut cc_ready, mut pc, mut pc_ready) = (1, 1, 1, 1);
    for replica in &status.configuration {
        let ready = usize::from(replica.up && replica.ready);
        if matches!(replica.role, Primary | Secondary) {
            cc += 1;
            cc_ready += ready;
        }
        if replica.previous_role == Secondary {
            pc += 1;
            pc_ready += ready;
        }
    }
    if status.replicator_open
        && cc >= status.minimum_replica_set_size
        && cc_ready > cc / 2
        && (matches!(quorum, Quorum::Current) || pc_ready > pc / 2)
    {
        Granted
    } else {
        NoWriteQuorum
    }
}
