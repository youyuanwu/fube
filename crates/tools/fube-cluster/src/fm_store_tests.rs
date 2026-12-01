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
    assert_eq!(loaded.sequence().unwrap().get(), 7);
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
fn stateless_add_completion_does_not_acknowledge_another_nodes_service_update() {
    let mut ledger = ledger();
    for node in 1..=2 {
        ledger
            .accept(command(&format!("create-{node}"), "create", Some(node)))
            .unwrap();
    }
    ledger
        .reply(0, ready_reply(&ledger.placements[0]), false)
        .unwrap();
    let first = ledger.placements[0].observed_body().unwrap();
    let second = ledger.placements[1].observed_body().unwrap();
    let mut desired = first.service.clone();
    desired.update_version = 2;
    ledger.catalog.update_service(&desired);
    ledger.placements[0].service_update = Some(desired.clone());
    ledger
        .service_reply(
            0,
            NodeUpdateServiceReply {
                service: desired.name.clone(),
                instance: desired.instance,
                version: desired.update_version,
            },
        )
        .unwrap();
    ledger
        .reply(1, ready_reply(&ledger.placements[1]), false)
        .unwrap();
    assert_eq!(
        ledger
            .catalog
            .replica(&first.unit.id, &first.replica.node)
            .unwrap()
            .service_update_version,
        2
    );
    assert_eq!(
        ledger
            .catalog
            .replica(&second.unit.id, &second.replica.node)
            .unwrap()
            .service_update_version,
        second.service.update_version
    );
    assert_eq!(
        ledger.catalog.services[&desired.name]
            .description
            .update_version,
        2
    );
}

#[tokio::test]
async fn service_updates_serialize_with_replica_lifetimes_and_do_not_credit_empty_acks() {
    let (mut manager, nodes) = typed_fm_manager().await;
    let mut service = manager.ledger.placements[0]
        .observed_body()
        .unwrap()
        .service;
    service.update_version = 2;
    manager.update_service(0, service.clone()).await.unwrap();
    let before = manager.ledger.status();
    assert!(manager
        .ledger
        .accept(command("create-too-early", "create", Some(1)))
        .is_err());
    assert_eq!(manager.ledger.status(), before);
    manager
        .ledger
        .service_reply(
            0,
            NodeUpdateServiceReply {
                service: service.name.clone(),
                instance: service.instance,
                version: 2,
            },
        )
        .unwrap();
    let Accepted::Create(_, request) = manager
        .ledger
        .accept(command("create", "create", Some(1)))
        .unwrap()
    else {
        panic!("expected creation");
    };
    assert_eq!(request.service.update_version, 2);
    service.update_version = 3;
    assert!(manager.update_service(0, service.clone()).await.is_err());
    manager
        .ledger
        .reply(0, ready_reply(&manager.ledger.placements[0]), false)
        .unwrap();
    manager.update_service(0, service.clone()).await.unwrap();
    assert!(manager
        .ledger
        .accept(command("delete-too-early", "delete", Some(1)))
        .is_err());
    manager
        .ledger
        .service_reply(
            0,
            NodeUpdateServiceReply {
                service: service.name.clone(),
                instance: service.instance,
                version: 3,
            },
        )
        .unwrap();
    manager
        .ledger
        .accept(command("delete", "delete", Some(1)))
        .unwrap();
    service.update_version = 4;
    assert!(manager.update_service(0, service.clone()).await.is_err());
    manager
        .ledger
        .reply(0, remove_reply(&manager.ledger.placements[0]), true)
        .unwrap();
    let placement = &manager.ledger.placements[0];
    let mut proof = retirement(placement);
    proof.disposal.body.service =
        crate::profile::add_body(&placement.launch, placement.profile.as_ref().unwrap()).service;
    manager.ledger.retirement(0, proof, 555).unwrap();
    manager.update_service(0, service.clone()).await.unwrap();
    manager
        .ledger
        .service_reply(
            0,
            NodeUpdateServiceReply {
                service: service.name,
                instance: service.instance,
                version: 4,
            },
        )
        .unwrap();
    assert_eq!(
        manager
            .ledger
            .catalog
            .replica(&request.unit.id, &request.replica.node)
            .unwrap()
            .service_update_version,
        3
    );
    let Accepted::Create(_, successor) = manager
        .ledger
        .accept(command("recreate", "create", Some(1)))
        .unwrap()
    else {
        panic!("expected recreation");
    };
    assert_eq!(successor.service.update_version, 4);
    assert_ne!(successor.replica.instance, request.replica.instance);
    assert_eq!(
        manager
            .ledger
            .catalog
            .replica(&successor.unit.id, &successor.replica.node)
            .unwrap()
            .service_update_version,
        0
    );
    manager
        .ledger
        .reply(0, ready_reply(&manager.ledger.placements[0]), false)
        .unwrap();
    assert_eq!(
        manager
            .ledger
            .catalog
            .replica(&successor.unit.id, &successor.replica.node)
            .unwrap()
            .service_update_version,
        4
    );
    for node in nodes {
        node.close().await.unwrap();
    }
    manager.close().await.unwrap();
}

#[test]
fn membership_intent_preserves_confirmed_versions_and_new_lifetimes_reset_them() {
    let mut ledger = configured_ledger(3, 2);
    let id = ledger.placements[0].observed_body().unwrap().unit.id;
    let mut configuration = ledger.catalog.configuration(&id).unwrap();
    let primary = configuration.replicas.0[0].clone();
    ledger
        .catalog
        .edit_replica(&configuration.unit.id, &primary.node, |replica| {
            replica.service_update_version = 2
        })
        .unwrap();
    configuration.service.update_version = 3;
    configuration.unit.current.configuration += 1;
    ledger.catalog.apply_configuration(&configuration).unwrap();
    for replica in &configuration.replicas.0 {
        assert_eq!(
            ledger
                .catalog
                .replica(&configuration.unit.id, &replica.node)
                .unwrap()
                .service_update_version,
            if replica.node == primary.node { 2 } else { 0 }
        );
    }
    let mut successor = AddInstance {
        unit: configuration.unit,
        service: configuration.service,
        replica: primary,
    };
    successor.replica.instance += 1;
    ledger.catalog.propose_replica(&successor).unwrap();
    assert_eq!(
        ledger
            .catalog
            .replica(&successor.unit.id, &successor.replica.node)
            .unwrap()
            .service_update_version,
        0
    );
    ledger.catalog.observe_replica(&successor).unwrap();
    successor.service.update_version = 1;
    ledger.catalog.observe_replica(&successor).unwrap();
    assert_eq!(
        ledger
            .catalog
            .replica(&successor.unit.id, &successor.replica.node)
            .unwrap()
            .service_update_version,
        3
    );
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
    Delete(RecordId, VersionCheck),
    Commit,
    Rollback,
}

struct Script {
    records: BTreeMap<RecordId, VersionedRecord>,
    events: Vec<Event>,
    mutation_error: Option<Error>,
    pause_insert: Option<usize>,
    commit_status: CommitStatus,
}

#[derive(Clone)]
struct ScriptedStore(Arc<Mutex<Script>>);

struct ScriptedTransaction {
    store: ScriptedStore,
    staged: BTreeMap<RecordId, Option<Record>>,
}

impl ScriptedStore {
    fn new(records: Vec<VersionedRecord>) -> Self {
        Self(Arc::new(Mutex::new(Script {
            records: records
                .into_iter()
                .map(|r| (r.record.key.clone(), r))
                .collect(),
            events: Vec::new(),
            mutation_error: None,
            pause_insert: None,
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
        Box::pin(async {
            Ok(Box::new(ScriptedTransaction {
                store: self.clone(),
                staged: BTreeMap::new(),
            }) as Box<dyn Transaction>)
        })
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

impl Transaction for ScriptedTransaction {
    fn read_exact(&mut self, key: RecordId) -> StoreFuture<'_, VersionedRecord> {
        Box::pin(async move {
            if let Some(record) = self.staged.get(&key) {
                return record
                    .as_ref()
                    .map(|record| VersionedRecord {
                        record: record.clone(),
                        sequence: None,
                    })
                    .ok_or_else(|| Error::new(ErrorKind::NotFound, "scripted record deleted"));
            }
            self.store
                .0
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
            let mut records = self.store.0.lock().unwrap().records.clone();
            for (key, record) in &self.staged {
                if let Some(record) = record {
                    records.insert(
                        key.clone(),
                        VersionedRecord {
                            record: record.clone(),
                            sequence: None,
                        },
                    );
                } else {
                    records.remove(key);
                }
            }
            Ok(records
                .into_values()
                .filter(|r| r.record.key.record_type == record_type && r.record.key.id >= key_start)
                .collect())
        })
    }

    fn insert(&mut self, record: Record) -> StoreFuture<'_, ()> {
        Box::pin(async move {
            let pause = {
                let mut script = self.store.0.lock().unwrap();
                script.events.push(Event::Insert(record.clone()));
                script.mutation_error.clone().map_or(Ok(()), Err)?;
                script.pause_insert
                    == Some(
                        script
                            .events
                            .iter()
                            .filter(|event| matches!(event, Event::Insert(_)))
                            .count(),
                    )
            };
            self.staged.insert(record.key.clone(), Some(record));
            if pause {
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    }

    fn update(&mut self, record: Record, check: VersionCheck) -> StoreFuture<'_, ()> {
        Box::pin(async move {
            let mut script = self.store.0.lock().unwrap();
            script.events.push(Event::Update(record.key.clone(), check));
            script.mutation_error.clone().map_or(Ok(()), Err)?;
            self.staged.insert(record.key.clone(), Some(record));
            Ok(())
        })
    }

    fn delete(&mut self, key: RecordId, check: VersionCheck) -> StoreFuture<'_, ()> {
        Box::pin(async move {
            let mut script = self.store.0.lock().unwrap();
            script.events.push(Event::Delete(key.clone(), check));
            script.mutation_error.clone().map_or(Ok(()), Err)?;
            self.staged.insert(key, None);
            Ok(())
        })
    }

    fn commit(self: Box<Self>) -> Result<Box<dyn CommitOperation>> {
        self.store.0.lock().unwrap().events.push(Event::Commit);
        Ok(Box::new(self.store))
    }

    fn rollback(self: Box<Self>) -> StoreFuture<'static, ()> {
        self.store.0.lock().unwrap().events.push(Event::Rollback);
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
    let script = ScriptedStore::new(Vec::new());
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
    let script = ScriptedStore::new(vec![versioned(unit, 7)]);
    let store = FailoverManagerStore::new(Arc::new(script.clone()));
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
async fn typed_adapter_commits_real_sqlite_groups_and_reloads_after_reopen() {
    use std::os::unix::fs::PermissionsExt;

    let ledger = configured_ledger(3, 2);
    let unit = ledger.catalog.units.values().next().unwrap();
    let service = ledger.catalog.services.values().next().unwrap();
    let root = support::parent().join(format!("fm-store-provider-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let path = root.join("fm.sqlite");
    let identity = fube_ra_store::Identity {
        deployment: "typed-fm-provider".into(),
        node: "fm".into(),
    };
    let provider = fube_ra_store::transaction::Store::create_new(
        &path,
        identity.clone(),
        fube_ra_store::Settings::default(),
    )
    .await
    .unwrap();
    let store = FailoverManagerStore::new(Arc::new(provider));
    let mut transaction = store.transaction().await.unwrap();
    transaction
        .insert_service_with_units(service, std::slice::from_ref(unit))
        .await
        .unwrap();
    let initial = transaction
        .commit()
        .unwrap()
        .wait()
        .await
        .unwrap()
        .sequence
        .unwrap();
    let mut transaction = store.transaction().await.unwrap();
    let mut stored = transaction
        .read::<model::FailoverUnit>(unit.store_key())
        .await
        .unwrap();
    assert_eq!(stored.sequence(), Some(initial));
    stored.data.lookup_version += 1;
    transaction.update(&stored).await.unwrap();
    let updated = transaction
        .commit()
        .unwrap()
        .wait()
        .await
        .unwrap()
        .sequence
        .unwrap();
    assert!(updated > initial);
    assert!(store.close().await.unwrap().is_clean());
    let provider = fube_ra_store::transaction::Store::open_existing(
        &path,
        identity,
        fube_ra_store::Settings::default(),
    )
    .await
    .unwrap();
    let store = FailoverManagerStore::new(Arc::new(provider));
    let mut transaction = store.transaction().await.unwrap();
    let units = transaction.load_all::<model::FailoverUnit>().await.unwrap();
    let services = transaction.load_all::<model::ServiceInfo>().await.unwrap();
    assert_eq!(units.len(), 1);
    assert_eq!(units[0].data.lookup_version, unit.lookup_version + 1);
    assert_eq!(units[0].sequence(), Some(updated));
    assert_eq!(services.len(), 1);
    assert_eq!(services[0].data, *service);
    transaction.rollback().await.unwrap();
    assert!(store.close().await.unwrap().is_clean());
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn typed_transactions_read_update_enumerate_and_delete_their_staged_values() {
    for update in [false, true] {
        let unit = unit();
        let script = ScriptedStore::new(if update {
            vec![versioned(&unit, 7)]
        } else {
            Vec::new()
        });
        let store = FailoverManagerStore::new(Arc::new(script.clone()));
        let mut transaction = store.transaction().await.unwrap();
        if update {
            let mut stored = transaction
                .read::<model::FailoverUnit>(unit.store_key())
                .await
                .unwrap();
            stored.data.lookup_version += 1;
            transaction.update(&stored).await.unwrap();
            assert!(
                matches!(script.0.lock().unwrap().events.last(), Some(Event::Update(_, VersionCheck::Exact(sequence))) if sequence.get() == 7)
            );
        } else {
            transaction.insert(&unit).await.unwrap();
        }
        let mut staged = transaction
            .read::<model::FailoverUnit>(unit.store_key())
            .await
            .unwrap();
        assert_eq!(staged.sequence(), None);
        assert_eq!(
            staged.data.lookup_version,
            unit.lookup_version + i64::from(update)
        );
        staged.data.lookup_version += 1;
        transaction.update(&staged).await.unwrap();
        assert!(matches!(
            script.0.lock().unwrap().events.last(),
            Some(Event::Update(_, VersionCheck::Any))
        ));
        let enumerated = transaction.load_all::<model::FailoverUnit>().await.unwrap();
        assert_eq!(enumerated.len(), 1);
        assert_eq!(enumerated[0].data, staged.data);
        assert_eq!(enumerated[0].sequence(), None);
        transaction.delete(&enumerated[0]).await.unwrap();
        assert!(
            matches!(script.0.lock().unwrap().events.last(), Some(Event::Delete(key, VersionCheck::Any)) if key.id == unit.store_key())
        );
        assert_eq!(
            transaction
                .read::<model::FailoverUnit>(unit.store_key())
                .await
                .unwrap_err()
                .kind,
            ErrorKind::NotFound
        );
        transaction.commit().unwrap().wait().await.unwrap();
    }
}

#[tokio::test]
async fn staged_values_cannot_mutate_another_transaction() {
    for delete in [false, true] {
        let unit = unit();
        let script = ScriptedStore::new(Vec::new());
        let store = FailoverManagerStore::new(Arc::new(script.clone()));
        let mut origin = store.transaction().await.unwrap();
        origin.insert(&unit).await.unwrap();
        let staged = origin
            .read::<model::FailoverUnit>(unit.store_key())
            .await
            .unwrap();
        let mut other = store.transaction().await.unwrap();
        let result = if delete {
            other.delete(&staged).await
        } else {
            other.update(&staged).await
        };
        assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidInput);
        assert_eq!(other.commit().err().unwrap().kind, ErrorKind::InvalidInput);
        assert!(script
            .0
            .lock()
            .unwrap()
            .events
            .iter()
            .all(|event| !matches!(event, Event::Update(..) | Event::Delete(..) | Event::Commit)));
        origin.rollback().await.unwrap();
    }
}

#[tokio::test]
async fn committed_handles_reject_foreign_stores_and_detached_mutations() {
    for detached in [false, true] {
        for delete in [false, true] {
            let unit = unit();
            let source =
                FailoverManagerStore::new(Arc::new(ScriptedStore::new(vec![versioned(&unit, 7)])));
            let stored = if detached {
                decode::<model::FailoverUnit>(versioned(&unit, 7)).unwrap()
            } else {
                let mut transaction = source.transaction().await.unwrap();
                let stored = transaction
                    .load_all::<model::FailoverUnit>()
                    .await
                    .unwrap()
                    .pop()
                    .unwrap();
                transaction.rollback().await.unwrap();
                stored
            };
            let target = ScriptedStore::new(vec![versioned(&unit, 7)]);
            let target_store = FailoverManagerStore::new(Arc::new(target.clone()));
            let mut transaction = target_store.transaction().await.unwrap();
            let result = if delete {
                transaction.delete(&stored).await
            } else {
                transaction.update(&stored).await
            };
            assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidInput);
            assert_eq!(
                transaction.commit().err().unwrap().kind,
                ErrorKind::InvalidInput
            );
            assert!(matches!(
                target.0.lock().unwrap().events.as_slice(),
                [Event::Rollback]
            ));
        }
    }
}

#[tokio::test]
async fn committed_handles_retain_revision_checks_across_adapter_clones() {
    let unit = unit();
    let script = ScriptedStore::new(vec![versioned(&unit, 7)]);
    let store = FailoverManagerStore::new(Arc::new(script.clone()));
    let mut transaction = store.transaction().await.unwrap();
    let stored = transaction
        .read::<model::FailoverUnit>(unit.store_key())
        .await
        .unwrap();
    transaction.rollback().await.unwrap();
    let clone = store.clone();
    drop(store);
    for delete in [false, true] {
        let mut transaction = clone.transaction().await.unwrap();
        if delete {
            transaction.delete(&stored).await.unwrap();
        } else {
            transaction.update(&stored).await.unwrap();
        }
        assert!(matches!(script.0.lock().unwrap().events.last(),
                Some(Event::Update(key, VersionCheck::Exact(sequence))
                    | Event::Delete(key, VersionCheck::Exact(sequence)))
                    if key.id == unit.store_key() && sequence.get() == 7));
        transaction.rollback().await.unwrap();
    }
}

#[tokio::test]
async fn cancelled_grouped_insert_leaves_the_transaction_rollback_only() {
    let ledger = configured_ledger(3, 2);
    let first = ledger.catalog.units.values().next().unwrap().clone();
    let mut second = first.clone();
    second.description.id.guid.0 = uuid::Uuid::new_v4().to_bytes_le();
    second.description.consistency.id = second.description.id.clone();
    let mut service = ledger.catalog.services.values().next().unwrap().clone();
    service
        .failover_unit_ids
        .push(second.description.id.clone());
    let units = [first, second];
    for pause in 1..=3 {
        let script = ScriptedStore::new(Vec::new());
        script.0.lock().unwrap().pause_insert = Some(pause);
        let store = FailoverManagerStore::new(Arc::new(script.clone()));
        let mut transaction = store.transaction().await.unwrap();
        let mut insertion = Box::pin(transaction.insert_service_with_units(&service, &units));
        std::future::poll_fn(|context| {
            assert!(std::future::Future::poll(insertion.as_mut(), context).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(insertion);
        assert_eq!(
            transaction
                .load_all::<model::FailoverUnit>()
                .await
                .unwrap_err()
                .kind,
            ErrorKind::NotExecuted
        );
        assert_eq!(
            transaction.commit().err().unwrap().kind,
            ErrorKind::NotExecuted
        );
        let script = script.0.lock().unwrap();
        assert_eq!(
            script
                .events
                .iter()
                .filter(|event| matches!(event, Event::Insert(_)))
                .count(),
            pause
        );
        assert!(script
            .events
            .iter()
            .all(|event| !matches!(event, Event::Commit)));
        assert!(matches!(script.events.last(), Some(Event::Rollback)));
    }
}

#[tokio::test]
async fn grouped_service_insert_requires_an_exact_unique_failover_unit_set() {
    let ledger = configured_ledger(3, 2);
    let first = ledger.catalog.units.values().next().unwrap().clone();
    let mut second = first.clone();
    second.description.id.guid.0 = uuid::Uuid::new_v4().to_bytes_le();
    second.description.consistency.id = second.description.id.clone();
    let mut extra = first.clone();
    extra.description.id.guid.0 = uuid::Uuid::new_v4().to_bytes_le();
    extra.description.consistency.id = extra.description.id.clone();
    let mut service = ledger.catalog.services.values().next().unwrap().clone();
    service
        .failover_unit_ids
        .push(second.description.id.clone());
    for units in [
        Vec::new(),
        vec![first.clone()],
        vec![first.clone(), first.clone()],
        vec![first.clone(), extra.clone()],
        vec![first.clone(), second.clone(), extra],
    ] {
        let script = ScriptedStore::new(Vec::new());
        let store = FailoverManagerStore::new(Arc::new(script.clone()));
        let mut transaction = store.transaction().await.unwrap();
        assert_eq!(
            transaction
                .insert_service_with_units(&service, &units)
                .await
                .unwrap_err()
                .kind,
            ErrorKind::InvalidInput
        );
        assert_eq!(
            transaction.commit().err().unwrap().kind,
            ErrorKind::InvalidInput
        );
        let script = script.0.lock().unwrap();
        assert!(matches!(script.events.as_slice(), [Event::Rollback]));
    }
    let script = ScriptedStore::new(Vec::new());
    let store = FailoverManagerStore::new(Arc::new(script.clone()));
    let mut transaction = store.transaction().await.unwrap();
    transaction
        .insert_service_with_units(&service, &[second, first])
        .await
        .unwrap();
    transaction.commit().unwrap().wait().await.unwrap();
    assert!(matches!(
        script.0.lock().unwrap().events.as_slice(),
        [
            Event::Insert(_),
            Event::Insert(_),
            Event::Insert(_),
            Event::Commit
        ]
    ));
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
