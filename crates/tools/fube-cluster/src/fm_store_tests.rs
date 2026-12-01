use super::*;
use crate::store::Result;
use crate::{model, store::*};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::SystemTime,
};

fn unit() -> model::FailoverUnit {
    configured_ledger(3, 2)
        .catalog
        .units
        .into_values()
        .next()
        .unwrap()
}

fn versioned<T: StoreData>(data: &T, sequence: u64) -> VersionedRecord {
    VersionedRecord {
        record: encode(data).unwrap(),
        sequence: SequenceNumber::new(sequence),
    }
}

#[test]
fn native_shaped_records_roundtrip_with_embedded_replicas_and_external_revisions() {
    let ledger = configured_ledger(3, 2);
    let mut unit = ledger.catalog.units.values().next().unwrap().clone();
    unit.replicas[1].flags.pending_remove = true;
    unit.replicas[2].flags.to_be_dropped_by_fm = true;
    let record = versioned(&unit, 7);
    let loaded: Stored<model::FailoverUnit> = decode(record.clone()).unwrap();
    assert_eq!(loaded.data, unit);
    assert_eq!(loaded.sequence().get(), 7);
    assert_eq!(loaded.data.replicas.len(), 3);
    let mut recommitted = record;
    recommitted.sequence = SequenceNumber::new(8);
    assert_eq!(
        decode::<model::FailoverUnit>(recommitted).unwrap().data,
        unit
    );

    let service = ledger.catalog.services.values().next().unwrap();
    assert_eq!(
        decode::<model::ServiceInfo>(versioned(service, 7))
            .unwrap()
            .data,
        *service
    );
    let node = model::NodeInfo {
        instance: ledger.placements[0].launch.node.clone(),
        description: NodeDescription::default(),
        is_up: true,
        replica_uploaded: true,
        activated: true,
        activation_sequence: 4,
        state_removed: false,
        last_updated: SystemTime::now(),
    };
    assert_eq!(
        decode::<model::NodeInfo>(versioned(&node, 7)).unwrap().data,
        node
    );
}

#[test]
fn canonical_membership_not_archived_reply_drives_next_handoff() {
    let mut empty = Ledger::new(launches());
    assert!(empty
        .start_repair_configuration(Instant::now())
        .unwrap()
        .is_none());
    let mut ledger = configured_ledger(3, 2);
    let canonical = ledger.catalog.units.values().next().unwrap().clone();
    ledger
        .configuration
        .as_mut()
        .unwrap()
        .reply
        .as_mut()
        .unwrap()
        .replicas
        .0
        .clear();
    let request = ledger
        .request_primary_transfer_to(1, Instant::now())
        .unwrap();
    assert_eq!(
        request.configuration.replicas.0.len(),
        canonical.replicas.len()
    );
    assert_eq!(
        request.configuration.unit.previous,
        canonical.description.current
    );
    let record = ledger.catalog.units.values().next().unwrap();
    assert_eq!(record.description, request.configuration.unit);
    assert!(record.flags.swapping_primary);
}

#[test]
fn invalid_catalog_proposal_preserves_committed_membership_and_service() {
    let mut ledger = configured_ledger(3, 2);
    let before = ledger.catalog.clone();
    let id = ledger.placements[0].observed_body().unwrap().unit.id;
    let configuration = ledger.catalog.configuration(&id).unwrap();
    for kind in [
        "duplicate",
        "epoch",
        "incarnation",
        "node-incarnation",
        "service",
        "binding",
    ] {
        let mut invalid = configuration.clone();
        match kind {
            "duplicate" => invalid.replicas.0.push(invalid.replicas.0[0].clone()),
            "epoch" => invalid.unit.current.configuration -= 1,
            "incarnation" => invalid.replicas.0[0].instance -= 1,
            "node-incarnation" => invalid.replicas.0[0].node.instance -= 1,
            "service" => invalid.service.minimum += 1,
            "binding" => invalid.service.name = "fabric:/Foreign".into(),
            _ => unreachable!(),
        }
        assert!(
            ledger.catalog.apply_configuration(&invalid).is_err(),
            "{kind}"
        );
        assert_eq!(ledger.catalog, before, "{kind}");
    }
}

#[test]
fn canonical_replica_flags_keep_remove_delete_and_physical_disposal_independent() {
    let mut ledger = peer_idle_ledger();
    let now = Instant::now();
    let build = ledger.request_idle(now).unwrap();
    let mut ready = build.replica.clone();
    ready.state = NativeReplicaState::Ready;
    ready.replication_endpoint = "127.0.0.1:23457".into();
    ledger
        .idle_reply(
            0,
            AddReplicaReply {
                unit: build.unit.clone(),
                replica: ready.clone(),
                error: 0,
            },
        )
        .unwrap();
    let remove = ledger.request_idle_removal(now).unwrap();
    assert!(
        ledger
            .catalog
            .replica(&build.unit.id, &ready.node)
            .unwrap()
            .flags
            .pending_remove
    );
    let delete = ledger
        .request_idle_deletion(now, IdleDeleteTarget::Runtime)
        .unwrap();
    ledger
        .idle_deletion_reply(
            1,
            DeleteReplicaReply {
                unit: delete.replica.0.unit.clone(),
                replica: dropped_replica(&delete.replica.0.replica),
                error: 0,
            },
        )
        .unwrap();
    let flags = &ledger
        .catalog
        .replica(&build.unit.id, &ready.node)
        .unwrap()
        .flags;
    assert!(flags.deleted && flags.pending_remove && flags.to_be_dropped_by_fm);
    assert!(!ledger.placements[1].reusable);
    assert_eq!(ledger.idle_deletion_status()["disposed"], false);
    ready.state = NativeReplicaState::Dropped;
    ledger
        .idle_removal_reply(
            0,
            RemoveReplicaReply {
                unit: remove.unit,
                replica: ready.clone(),
                error: 0,
            },
        )
        .unwrap();
    let flags = &ledger
        .catalog
        .replica(&build.unit.id, &ready.node)
        .unwrap()
        .flags;
    assert!(flags.deleted && !flags.pending_remove);
    assert_eq!(ledger.idle_deletion_status()["complete"], false);
}

#[test]
fn record_decoder_rejects_foreign_keys_corruption_and_unknown_schemas() {
    let unit = unit();
    let mut foreign = versioned(&unit, 7);
    foreign.record.key.id = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        decode::<model::FailoverUnit>(foreign).unwrap_err().kind,
        ErrorKind::Corrupt
    );
    let mut wrong_type = versioned(&unit, 7);
    wrong_type.record.key.record_type = model::NodeInfo::RECORD_TYPE.into();
    assert_eq!(
        decode::<model::FailoverUnit>(wrong_type).unwrap_err().kind,
        ErrorKind::Corrupt
    );
    let mut corrupt = versioned(&unit, 7);
    corrupt.record.value.truncate(3);
    assert_eq!(
        decode::<model::FailoverUnit>(corrupt).unwrap_err().kind,
        ErrorKind::Corrupt
    );
    #[derive(serde::Serialize)]
    struct FutureEnvelope<'a> {
        schema_version: u32,
        data: &'a model::FailoverUnit,
    }
    let mut future = versioned(&unit, 7);
    future.record.value = serde_json::to_vec(&FutureEnvelope {
        schema_version: 99,
        data: &unit,
    })
    .unwrap();
    assert_eq!(
        decode::<model::FailoverUnit>(future).unwrap_err().kind,
        ErrorKind::Incompatible
    );
}

#[derive(Debug)]
enum Event {
    Insert(Record),
    Update(RecordId, VersionCheck),
    Commit,
    Rollback,
}

struct Script {
    records: BTreeMap<RecordId, VersionedRecord>,
    events: Vec<Event>,
    mutation_error: Option<Error>,
    commit_status: CommitStatus,
}

#[derive(Clone)]
struct ScriptedStore(Arc<Mutex<Script>>);

impl ScriptedStore {
    fn new(records: Vec<VersionedRecord>) -> Self {
        Self(Arc::new(Mutex::new(Script {
            records: records
                .into_iter()
                .map(|r| (r.record.key.clone(), r))
                .collect(),
            events: Vec::new(),
            mutation_error: None,
            commit_status: CommitStatus::Complete(Ok(CommitInfo {
                sequence: SequenceNumber::new(8),
            })),
        })))
    }

    fn result(&self) -> Result<CommitInfo> {
        match self.0.lock().unwrap().commit_status.clone() {
            CommitStatus::Complete(result) => result,
            CommitStatus::Unknown(error) => Err(error),
            CommitStatus::Pending => {
                Err(Error::new(ErrorKind::Unknown, "scripted commit is pending"))
            }
        }
    }
}

impl FmStore for ScriptedStore {
    fn create_transaction(&self) -> StoreFuture<'_, Box<dyn Transaction>> {
        Box::pin(async { Ok(Box::new(self.clone()) as Box<dyn Transaction>) })
    }

    fn stats(&self) -> Stats {
        Stats {
            lifecycle: fube_ra_store::Lifecycle::Open,
            outstanding: 0,
            queued_bytes: 0,
        }
    }

    fn close(&self) -> StoreFuture<'_, CloseReport> {
        Box::pin(async { Ok(CloseReport::default()) })
    }
}

impl Transaction for ScriptedStore {
    fn read_exact(&mut self, key: RecordId) -> StoreFuture<'_, VersionedRecord> {
        Box::pin(async move {
            self.0
                .lock()
                .unwrap()
                .records
                .get(&key)
                .cloned()
                .ok_or_else(|| Error::new(ErrorKind::NotFound, "scripted record missing"))
        })
    }

    fn enumerate(
        &mut self,
        record_type: String,
        key_start: String,
    ) -> StoreFuture<'_, Vec<VersionedRecord>> {
        Box::pin(async move {
            Ok(self
                .0
                .lock()
                .unwrap()
                .records
                .values()
                .filter(|r| r.record.key.record_type == record_type && r.record.key.id >= key_start)
                .cloned()
                .collect())
        })
    }

    fn insert(&mut self, record: Record) -> StoreFuture<'_, ()> {
        Box::pin(async move {
            let mut script = self.0.lock().unwrap();
            script.events.push(Event::Insert(record));
            script.mutation_error.clone().map_or(Ok(()), Err)
        })
    }

    fn update(&mut self, record: Record, check: VersionCheck) -> StoreFuture<'_, ()> {
        Box::pin(async move {
            let mut script = self.0.lock().unwrap();
            script.events.push(Event::Update(record.key, check));
            script.mutation_error.clone().map_or(Ok(()), Err)
        })
    }

    fn delete(&mut self, _key: RecordId, _check: VersionCheck) -> StoreFuture<'_, ()> {
        Box::pin(async {
            Err(Error::new(
                ErrorKind::InvalidInput,
                "script does not admit deletes",
            ))
        })
    }

    fn commit(self: Box<Self>) -> Result<Box<dyn CommitOperation>> {
        self.0.lock().unwrap().events.push(Event::Commit);
        Ok(self)
    }

    fn rollback(self: Box<Self>) -> StoreFuture<'static, ()> {
        self.0.lock().unwrap().events.push(Event::Rollback);
        Box::pin(async { Ok(()) })
    }
}

impl CommitOperation for ScriptedStore {
    fn status(&self) -> CommitStatus {
        self.0.lock().unwrap().commit_status.clone()
    }
    fn wait(&self) -> StoreFuture<'_, CommitInfo> {
        Box::pin(async { self.result() })
    }
    fn resolve(&self, _budget: Duration) -> StoreFuture<'_, CommitInfo> {
        Box::pin(async { self.result() })
    }
}

#[tokio::test]
async fn typed_adapter_groups_domain_records_and_uses_original_store_revision() {
    let ledger = configured_ledger(3, 2);
    let unit = ledger.catalog.units.values().next().unwrap();
    let service = ledger.catalog.services.values().next().unwrap();
    let script = ScriptedStore::new(vec![versioned(unit, 7)]);
    let store = FailoverManagerStore::new(Arc::new(script.clone()));
    let mut transaction = store.transaction().await.unwrap();
    transaction
        .insert_service_with_units(service, std::slice::from_ref(unit))
        .await
        .unwrap();
    assert!(script
        .0
        .lock()
        .unwrap()
        .events
        .iter()
        .all(|e| !matches!(e, Event::Commit)));
    transaction.commit().unwrap().wait().await.unwrap();
    {
        let script_state = script.0.lock().unwrap();
        let keys: Vec<_> = script_state
            .events
            .iter()
            .filter_map(|e| match e {
                Event::Insert(record) => Some(record.key.record_type.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(keys, ["ServiceInfoType", "FailoverUnitType"]);
        assert_eq!(
            script_state
                .events
                .iter()
                .filter(|e| matches!(e, Event::Commit))
                .count(),
            1
        );
    }
    let mut transaction = store.transaction().await.unwrap();
    let mut records = transaction.load_all::<model::FailoverUnit>().await.unwrap();
    assert_eq!(records.len(), 1);
    records[0].data.lookup_version += 1;
    transaction.update(&records[0]).await.unwrap();
    assert!(
        matches!(script.0.lock().unwrap().events.last(), Some(Event::Update(key, VersionCheck::Exact(sequence))) if key.id == unit.store_key() && sequence.get() == 7)
    );
    transaction.rollback().await.unwrap();
}

#[tokio::test]
async fn failed_typed_update_cannot_commit_or_change_record_identity() {
    for foreign_key in [false, true] {
        let unit = unit();
        let script = ScriptedStore::new(vec![versioned(&unit, 7)]);
        let store = FailoverManagerStore::new(Arc::new(script.clone()));
        let mut transaction = store.transaction().await.unwrap();
        let mut stored = transaction
            .read::<model::FailoverUnit>(unit.store_key())
            .await
            .unwrap();
        let expected = if foreign_key {
            stored.data.description.id.guid.0 = uuid::Uuid::new_v4().to_bytes_le();
            stored.data.description.consistency.id = stored.data.description.id.clone();
            ErrorKind::InvalidInput
        } else {
            script.0.lock().unwrap().mutation_error =
                Some(Error::new(ErrorKind::Conflict, "injected stale revision"));
            ErrorKind::Conflict
        };
        assert_eq!(
            transaction.update(&stored).await.unwrap_err().kind,
            expected
        );
        assert_eq!(transaction.commit().err().unwrap().kind, expected);
        let script = script.0.lock().unwrap();
        assert!(script.events.iter().all(|e| !matches!(e, Event::Commit)));
        assert!(matches!(script.events.last(), Some(Event::Rollback)));
    }
}

#[tokio::test]
async fn unknown_commit_keeps_original_observer_and_never_replays_mutations() {
    let script = ScriptedStore::new(Vec::new());
    script.0.lock().unwrap().commit_status =
        CommitStatus::Unknown(Error::new(ErrorKind::Unknown, "injected unknown outcome"));
    let store = FailoverManagerStore::new(Arc::new(script.clone()));
    let mut transaction = store.transaction().await.unwrap();
    transaction.insert(&unit()).await.unwrap();
    let commit = transaction.commit().unwrap();
    assert_eq!(commit.wait().await.unwrap_err().kind, ErrorKind::Unknown);
    script.0.lock().unwrap().commit_status = CommitStatus::Complete(Ok(CommitInfo {
        sequence: SequenceNumber::new(8),
    }));
    assert_eq!(
        commit
            .resolve(Duration::from_secs(1))
            .await
            .unwrap()
            .sequence
            .unwrap()
            .get(),
        8
    );
    let script = script.0.lock().unwrap();
    assert_eq!(
        script
            .events
            .iter()
            .filter(|e| matches!(e, Event::Insert(_)))
            .count(),
        1
    );
    assert_eq!(
        script
            .events
            .iter()
            .filter(|e| matches!(e, Event::Commit))
            .count(),
        1
    );
}

#[tokio::test]
async fn invalid_group_or_corrupt_load_cannot_publish_a_partial_catalog() {
    let ledger = configured_ledger(3, 2);
    let unit = ledger.catalog.units.values().next().unwrap();
    let service = ledger.catalog.services.values().next().unwrap();
    for corrupt_load in [false, true] {
        let mut record = versioned(unit, 7);
        record.record.value.truncate(3);
        let script = ScriptedStore::new(vec![record]);
        let store = FailoverManagerStore::new(Arc::new(script.clone()));
        let mut transaction = store.transaction().await.unwrap();
        let expected = if corrupt_load {
            assert_eq!(
                transaction
                    .load_all::<model::FailoverUnit>()
                    .await
                    .unwrap_err()
                    .kind,
                ErrorKind::Corrupt
            );
            ErrorKind::Corrupt
        } else {
            let mut foreign = unit.clone();
            foreign.service_name = "fabric:/Foreign".into();
            assert_eq!(
                transaction
                    .insert_service_with_units(service, &[foreign])
                    .await
                    .unwrap_err()
                    .kind,
                ErrorKind::InvalidInput
            );
            ErrorKind::InvalidInput
        };
        assert_eq!(transaction.commit().err().unwrap().kind, expected);
        let script = script.0.lock().unwrap();
        assert!(script
            .events
            .iter()
            .all(|e| !matches!(e, Event::Insert(_) | Event::Commit)));
        assert!(matches!(script.events.last(), Some(Event::Rollback)));
    }
}

#[tokio::test]
async fn typed_exact_read_rejects_a_different_valid_record_and_fences_commit() {
    let unit = unit();
    let record = versioned(&unit, 7);
    let script = ScriptedStore::new(Vec::new());
    let requested = uuid::Uuid::new_v4().to_string();
    script.0.lock().unwrap().records.insert(
        RecordId::new(model::FailoverUnit::RECORD_TYPE, requested.clone()),
        record,
    );
    let store = FailoverManagerStore::new(Arc::new(script.clone()));
    let mut transaction = store.transaction().await.unwrap();
    assert_eq!(
        transaction
            .read::<model::FailoverUnit>(requested)
            .await
            .unwrap_err()
            .kind,
        ErrorKind::Corrupt
    );
    assert_eq!(transaction.commit().err().unwrap().kind, ErrorKind::Corrupt);
    assert!(matches!(
        script.0.lock().unwrap().events.last(),
        Some(Event::Rollback)
    ));
}
