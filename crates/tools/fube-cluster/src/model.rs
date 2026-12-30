//! FM-owned records, separate from RA state and native wire descriptions.
//!
//! The supported fields follow native FM FailoverUnit/Replica, NodeInfo and
//! ServiceInfo. Cache references, transport state and process cleanup capabilities
//! are not records. Store revisions belong to the store envelope, not these values.
//! Field baseline: native SF revision `3988b451`, FM `FailoverUnit.h`
//! (`FABRIC_FIELDS_13`) and `Replica.h` (`FABRIC_FIELDS_06`).

use fube_ra::protocol as wire;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::SystemTime};

// Static profiles allow 64 placements and retain at most 64 fenced Node incarnations.
const MAX_REPLICA_RECORDS: usize = 128;

// Native description visitors are not general JSON visitors. Preserve their
// qualified wire encoding inside our independently versioned record envelope.
pub(crate) mod wire_blob {
    use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<T: Serialize, S: Serializer>(
        value: &T,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let bytes = fubst::serde::to_vec(value).map_err(serde::ser::Error::custom)?;
        bytes.serialize(serializer)
    }

    pub fn deserialize<'de, T: DeserializeOwned, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<T, D::Error> {
        let bytes = Vec::<u8>::deserialize(deserializer)?;
        fubst::serde::from_slice(&bytes).map_err(serde::de::Error::custom)
    }
}

mod partition_ids {
    use super::*;
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        ids: &[wire::PartitionId],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        ids.iter()
            .map(partition_key)
            .collect::<Vec<_>>()
            .serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<wire::PartitionId>, D::Error> {
        Vec::<String>::deserialize(deserializer)?
            .into_iter()
            .map(|id| {
                let id = uuid::Uuid::parse_str(&id).map_err(serde::de::Error::custom)?;
                Ok(wire::PartitionId {
                    guid: fubst::serde::Guid(id.to_bytes_le()),
                })
            })
            .collect()
    }
}

pub fn partition_key(id: &wire::PartitionId) -> String {
    uuid::Uuid::from_bytes_le(id.guid.0).to_string()
}

pub fn node_key(node: &wire::NodeInstance) -> String {
    crate::profile::node_hex(node)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailoverUnitFlags {
    pub stateful: bool,
    pub persisted: bool,
    pub to_be_deleted: bool,
    pub swapping_primary: bool,
    pub orphaned: bool,
    pub no_data: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaFlags {
    pub to_be_dropped_by_fm: bool,
    pub to_be_promoted: bool,
    pub pending_remove: bool,
    pub deleted: bool,
    pub endpoint_available: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Replica {
    #[serde(with = "wire_blob")]
    pub description: wire::Replica,
    pub flags: ReplicaFlags,
    pub last_updated: SystemTime,
    /// Last confirmed version for this replica lifetime, not desired service intent.
    pub service_update_version: u64,
    pub last_build_time: Option<SystemTime>,
    pub last_up_down_time: Option<SystemTime>,
}

impl Replica {
    fn new(description: wire::Replica, version: Option<u64>) -> Self {
        Self {
            description,
            flags: ReplicaFlags::default(),
            last_updated: SystemTime::now(),
            service_update_version: version.unwrap_or(0),
            last_build_time: None,
            last_up_down_time: None,
        }
    }

    fn update(&mut self, description: wire::Replica, observed_version: Option<u64>) {
        let replaced = self.description.id != description.id
            || self.description.instance != description.instance;
        let version = if replaced {
            observed_version.unwrap_or(0)
        } else {
            self.service_update_version
                .max(observed_version.unwrap_or(0))
        };
        if self.description != description || self.service_update_version != version {
            let now = SystemTime::now();
            if self.description.up != description.up {
                self.last_up_down_time = Some(now);
            }
            if self.description.state == wire::NativeReplicaState::InBuild
                && description.state == wire::NativeReplicaState::Ready
            {
                self.last_build_time = Some(now);
            }
            if replaced {
                self.flags = ReplicaFlags::default();
            }
            self.description = description;
            self.flags.endpoint_available = self.description.current_role
                == wire::NativeReplicaRole::Primary
                && self.description.up
                && self.description.state == wire::NativeReplicaState::Ready
                && !self.description.service_endpoint.is_empty();
            self.service_update_version = version;
            self.last_updated = now;
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailoverUnit {
    #[serde(with = "wire_blob")]
    pub description: wire::FailoverUnit,
    pub service_name: String,
    pub flags: FailoverUnitFlags,
    pub lookup_version: i64,
    pub last_updated: SystemTime,
    pub replicas: Vec<Replica>,
    pub update_version: u64,
    pub health_sequence: i64,
    pub current_health_state: i32,
    pub extra_description: String,
    pub reconfiguration_start_time: Option<SystemTime>,
    pub placement_start_time: Option<SystemTime>,
    pub last_quorum_loss_time: Option<SystemTime>,
}

impl FailoverUnit {
    fn new(description: wire::FailoverUnit, service: &wire::Service) -> Self {
        Self {
            description,
            service_name: service.name.clone(),
            flags: FailoverUnitFlags {
                stateful: service.stateful,
                persisted: service.persisted,
                ..FailoverUnitFlags::default()
            },
            lookup_version: 0,
            last_updated: SystemTime::now(),
            replicas: Vec::new(),
            update_version: 0,
            health_sequence: 0,
            current_health_state: 0,
            extra_description: String::new(),
            reconfiguration_start_time: None,
            placement_start_time: None,
            last_quorum_loss_time: None,
        }
    }

    pub fn configuration(&self, service: &ServiceInfo) -> wire::Configuration {
        wire::Configuration {
            unit: self.description.clone(),
            service: service.description.clone(),
            replicas: fubst::serde::ObjectArray(
                self.replicas
                    .iter()
                    .filter(|r| r.description.current_role.is_active())
                    .map(|r| r.description.clone())
                    .collect(),
            ),
        }
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        if self.description.id.guid.0 == [0; 16]
            || self.description.consistency.id != self.description.id
            || self.service_name.is_empty()
            || !(1..=64).contains(&self.description.target)
            || !(1..=self.description.target).contains(&self.description.minimum)
            || (self.flags.persisted && !self.flags.stateful)
            || self.replicas.len() > MAX_REPLICA_RECORDS
        {
            return Err("invalid FM failover-unit record");
        }
        for (index, replica) in self.replicas.iter().enumerate() {
            let description = &replica.description;
            if description.node.id == [0; 16]
                || description.node.instance == 0
                || description.id < 0
                || description.instance <= 0
                || !matches!(
                    description.current_role,
                    wire::NativeReplicaRole::None
                        | wire::NativeReplicaRole::Idle
                        | wire::NativeReplicaRole::Secondary
                        | wire::NativeReplicaRole::Primary
                )
                || !matches!(
                    description.previous_role,
                    wire::NativeReplicaRole::None
                        | wire::NativeReplicaRole::Idle
                        | wire::NativeReplicaRole::Secondary
                        | wire::NativeReplicaRole::Primary
                )
                || !description.state.is_known()
                || self.replicas[..index]
                    .iter()
                    .any(|old| old.description.node == description.node)
            {
                return Err("invalid or duplicate FM replica record");
            }
        }
        Ok(())
    }
}

/// Supported target/sequence subset of native NodeDeactivationInfo, not its safety-check batches.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeActivationIntent {
    pub activate: bool,
    pub sequence: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeInfo {
    #[serde(with = "wire_blob")]
    pub instance: wire::NodeInstance,
    #[serde(with = "wire_blob")]
    pub description: wire::NodeDescription,
    pub is_up: bool,
    pub replica_uploaded: bool,
    pub activated: bool,
    pub activation_sequence: i64,
    pub activation_intent: Option<NodeActivationIntent>,
    pub state_removed: bool,
    pub last_updated: SystemTime,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceInfo {
    #[serde(with = "wire_blob")]
    pub description: wire::Service,
    pub last_updated: SystemTime,
    pub to_be_deleted: bool,
    pub deleted: bool,
    pub update_needed: bool,
    pub health_sequence: i64,
    #[serde(with = "partition_ids")]
    pub failover_unit_ids: Vec<wire::PartitionId>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Generation {
    #[serde(with = "wire_blob")]
    pub number: wire::GenerationNumber,
}

/// Canonical admitted FM state. Retained wire requests/replies are operation
/// snapshots, not a second catalog or a source for selecting latest membership.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Catalog {
    pub units: BTreeMap<String, FailoverUnit>,
    pub nodes: BTreeMap<String, NodeInfo>,
    pub services: BTreeMap<String, ServiceInfo>,
    pub metadata: BTreeMap<String, Generation>,
}

impl Catalog {
    pub fn configuration(&self, id: &wire::PartitionId) -> Option<wire::Configuration> {
        self.configuration_by_key(&partition_key(id))
    }

    pub(crate) fn configuration_by_key(&self, key: &str) -> Option<wire::Configuration> {
        let unit = self.units.get(key)?;
        Some(unit.configuration(self.services.get(&unit.service_name)?))
    }

    pub fn apply_configuration(
        &mut self,
        configuration: &wire::Configuration,
    ) -> Result<(), &'static str> {
        self.apply_configuration_observed(configuration, None)
    }

    fn apply_configuration_observed(
        &mut self,
        configuration: &wire::Configuration,
        observation: Option<(&wire::Replica, u64)>,
    ) -> Result<(), &'static str> {
        if configuration
            .replicas
            .0
            .iter()
            .enumerate()
            .any(|(index, replica)| {
                configuration.replicas.0[..index]
                    .iter()
                    .any(|old| old.node == replica.node)
            })
            || configuration.service.name.is_empty()
            || configuration.unit.target != configuration.service.target
            || configuration.unit.minimum != configuration.service.minimum
        {
            return Err("invalid FM configuration/service binding");
        }
        let key = partition_key(&configuration.unit.id);
        let mut next = self.units.get(&key).cloned().unwrap_or_else(|| {
            FailoverUnit::new(configuration.unit.clone(), &configuration.service)
        });
        if next.service_name != configuration.service.name
            || next.flags.stateful != configuration.service.stateful
            || next.flags.persisted != configuration.service.persisted
        {
            return Err("FM configuration cannot rebind the partition's service");
        }
        if configuration
            .unit
            .current
            .older_than(next.description.current)
        {
            return Err("FM catalog cannot regress a configuration epoch");
        }
        next.description = configuration.unit.clone();
        next.flags.swapping_primary = configuration.replicas.0.iter().any(|r| {
            r.previous_role == wire::NativeReplicaRole::Primary
                && r.current_role == wire::NativeReplicaRole::Secondary
                && r.up
        }) && configuration.unit.previous != wire::Epoch::default();
        next.reconfiguration_start_time = if configuration.unit.previous == wire::Epoch::default() {
            None
        } else {
            next.reconfiguration_start_time.or(Some(SystemTime::now()))
        };
        for old in &mut next.replicas {
            if !configuration
                .replicas
                .0
                .iter()
                .any(|r| r.node == old.description.node)
            {
                old.description.previous_role = wire::NativeReplicaRole::None;
                old.description.current_role = wire::NativeReplicaRole::None;
                old.flags.to_be_dropped_by_fm = true;
            }
        }
        for description in &configuration.replicas.0 {
            let observed_version = observation
                .filter(|(replica, _)| {
                    replica.node == description.node
                        && replica.id == description.id
                        && replica.instance == description.instance
                })
                .map(|(_, version)| version);
            match next
                .replicas
                .iter_mut()
                .find(|r| r.description.node == description.node)
            {
                Some(replica) => {
                    if description.node.instance < replica.description.node.instance
                        || (description.node.instance == replica.description.node.instance
                            && (description.id < replica.description.id
                                || description.instance < replica.description.instance))
                    {
                        return Err("FM catalog cannot regress a replica incarnation");
                    }
                    replica.update(description.clone(), observed_version);
                }
                None => {
                    if next.replicas.iter().any(|replica| {
                        replica.description.node.id == description.node.id
                            && replica.description.node.instance > description.node.instance
                    }) {
                        return Err("FM catalog cannot regress a Node incarnation");
                    }
                    // A rejoined Node's Idle cannot erase its fenced predecessor's
                    // previous-configuration vote before native reconfiguration.
                    next.replicas
                        .push(Replica::new(description.clone(), observed_version));
                }
            }
        }
        next.validate()?;
        if self.units.get(&key) != Some(&next) {
            next.update_version = next
                .update_version
                .checked_add(1)
                .ok_or("FM update version exhausted")?;
            next.last_updated = SystemTime::now();
        }
        self.update_service(&configuration.service);
        let service = self
            .services
            .get_mut(&configuration.service.name)
            .expect("admitted service");
        if !service.failover_unit_ids.contains(&configuration.unit.id) {
            service
                .failover_unit_ids
                .push(configuration.unit.id.clone());
        }
        self.units.insert(key, next);
        Ok(())
    }

    pub fn propose_replica(&mut self, body: &wire::AddInstance) -> Result<(), &'static str> {
        self.apply_replica(body, None)
    }

    pub fn observe_replica(&mut self, body: &wire::AddInstance) -> Result<(), &'static str> {
        self.apply_replica(body, Some(body.service.update_version))
    }

    fn apply_replica(
        &mut self,
        body: &wire::AddInstance,
        observed_version: Option<u64>,
    ) -> Result<(), &'static str> {
        let mut configuration = self
            .configuration(&body.unit.id)
            .unwrap_or(wire::Configuration {
                unit: body.unit.clone(),
                service: body.service.clone(),
                replicas: fubst::serde::ObjectArray(Vec::new()),
            });
        // A per-Node observation cannot replace the FU's admitted epoch/membership.
        // Initial creation/build adds its explicit lifetime; later observations
        // update just that replica, retaining all other active and Idle members.
        if let Some(unit) = self.units.get(&partition_key(&body.unit.id)) {
            configuration.replicas.0 = unit
                .replicas
                .iter()
                .map(|r| r.description.clone())
                .collect();
        }
        if let Some(replica) = configuration
            .replicas
            .0
            .iter_mut()
            .find(|r| r.node == body.replica.node)
        {
            *replica = body.replica.clone();
        } else {
            configuration.replicas.0.push(body.replica.clone());
        }
        self.apply_configuration_observed(
            &configuration,
            observed_version.map(|version| (&body.replica, version)),
        )
    }

    pub fn ensure_replica(&mut self, body: &wire::AddInstance) -> Result<(), &'static str> {
        if self
            .units
            .get(&partition_key(&body.unit.id))
            .is_some_and(|unit| {
                unit.replicas.iter().any(|r| {
                    r.description.node == body.replica.node
                        && r.description.id == body.replica.id
                        && r.description.instance == body.replica.instance
                })
            })
        {
            return Ok(());
        }
        self.propose_replica(body)
    }

    pub fn update_service(&mut self, description: &wire::Service) {
        let service = self
            .services
            .entry(description.name.clone())
            .or_insert_with(|| ServiceInfo {
                description: description.clone(),
                last_updated: SystemTime::now(),
                to_be_deleted: false,
                deleted: false,
                update_needed: false,
                health_sequence: 0,
                failover_unit_ids: Vec::new(),
            });
        if description.update_version >= service.description.update_version
            && service.description != *description
        {
            service.description = description.clone();
            service.last_updated = SystemTime::now();
        }
    }

    pub(crate) fn replica(
        &self,
        id: &wire::PartitionId,
        node: &wire::NodeInstance,
    ) -> Option<&Replica> {
        self.units
            .get(&partition_key(id))?
            .replicas
            .iter()
            .find(|r| &r.description.node == node)
    }

    pub fn dropped(
        &mut self,
        id: &wire::PartitionId,
        node: &wire::NodeInstance,
    ) -> Result<(), &'static str> {
        self.edit_replica(id, node, |replica| {
            replica.description.up = false;
            replica.description.state = wire::NativeReplicaState::Dropped;
            replica.description.service_endpoint.clear();
        })
    }

    pub fn edit_replica(
        &mut self,
        id: &wire::PartitionId,
        node: &wire::NodeInstance,
        edit: impl FnOnce(&mut Replica),
    ) -> Result<(), &'static str> {
        let unit = self
            .units
            .get_mut(&partition_key(id))
            .ok_or("missing canonical FU")?;
        let mut next = unit.clone();
        let replica = next
            .replicas
            .iter_mut()
            .find(|r| &r.description.node == node)
            .ok_or("missing canonical replica")?;
        let old = replica.clone();
        edit(replica);
        if *replica != old {
            let now = SystemTime::now();
            replica.last_updated = now;
            if old.description.up != replica.description.up {
                replica.last_up_down_time = Some(now);
            }
            next.validate()?;
            next.update_version = next
                .update_version
                .checked_add(1)
                .ok_or("FM update version exhausted")?;
            next.last_updated = now;
            *unit = next;
        }
        Ok(())
    }
}
