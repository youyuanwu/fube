//! FM persistence interface over transactional typed key/value records.
//!
//! [`FailoverManagerStore`] supplies typed, versioned record codecs and grouped
//! transactions over the provider interface. The running FM persists supported
//! catalog changes before submitting its cache and releasing retained actions.
//! Planned separate-FM restart explicitly reopens and reconciles this catalog;
//! providers alone do not enable crash recovery or replicated role authority.
//!
//! This uncalled consumer checks the public object-safe boundary, conditional
//! writes, owned commit observation and Send futures without a mock backend.
//!
//! ```
//! use fube_cluster::store::{
//!     CommitInfo, Error, ErrorKind, FmStore, Record, Result, VersionCheck,
//! };
//! use std::{future::Future, sync::Arc, time::Duration};
//!
//! async fn replace(store: Arc<dyn FmStore>, record: Record) -> Result<CommitInfo> {
//!     let mut transaction = store.create_transaction().await?;
//!     let old = transaction.read_exact(record.key.clone()).await?;
//!     let sequence = old.sequence.ok_or_else(|| {
//!         Error::new(ErrorKind::InvalidInput, "expected a committed record")
//!     })?;
//!     transaction.update(record, VersionCheck::Exact(sequence)).await?;
//!     let commit = transaction.commit()?;
//!     match commit.wait().await {
//!         Err(error) if error.kind == ErrorKind::Unknown => {
//!             commit.resolve(Duration::from_secs(1)).await
//!         }
//!         result => result,
//!     }
//! }
//!
//! fn check_send(store: Arc<dyn FmStore>, record: Record) {
//!     fn requires_send(_: impl Future<Output = Result<CommitInfo>> + Send) {}
//!     requires_send(replace(store, record));
//! }
//! ```

pub use fube_ra_store::transaction::{
    CommitInfo, CommitOperation, CommitStatus, SequenceNumber, Transaction,
    TransactionalStore as FmStore, VersionCheck, VersionedRecord,
};
pub use fube_ra_store::{
    CloseReport, Error, ErrorKind, Record, RecordId, Result, Stats, StoreFuture,
};

use crate::model::{self, FailoverUnit, NodeInfo, ServiceInfo};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::sync::Arc;

const SCHEMA_VERSION: u32 = 1;

pub trait StoreData: Serialize + DeserializeOwned + Send + Sync {
    const RECORD_TYPE: &'static str;
    fn store_key(&self) -> String;
    fn validate(&self) -> Result<()>;
}

impl StoreData for FailoverUnit {
    const RECORD_TYPE: &'static str = "FailoverUnitType";

    fn store_key(&self) -> String {
        model::partition_key(&self.description.id)
    }

    fn validate(&self) -> Result<()> {
        self.validate()
            .map_err(|error| Error::new(ErrorKind::InvalidInput, error))
    }
}

impl StoreData for NodeInfo {
    const RECORD_TYPE: &'static str = "NodeInfoType";

    fn store_key(&self) -> String {
        model::node_key(&self.instance)
    }

    fn validate(&self) -> Result<()> {
        if self.instance.id == [0; 16]
            || self.instance.instance == 0
            || self
                .activation_intent
                .as_ref()
                .is_some_and(|intent| intent.sequence <= self.activation_sequence)
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid FM Node record",
            ));
        }
        Ok(())
    }
}

impl StoreData for ServiceInfo {
    const RECORD_TYPE: &'static str = "ServiceInfoType";

    fn store_key(&self) -> String {
        self.description.name.clone()
    }

    fn validate(&self) -> Result<()> {
        let service = &self.description;
        if service.name.is_empty()
            || !(1..=64).contains(&service.target)
            || !(1..=service.target).contains(&service.minimum)
            || self
                .failover_unit_ids
                .iter()
                .enumerate()
                .any(|(index, id)| {
                    id.guid.0 == [0; 16] || self.failover_unit_ids[..index].contains(id)
                })
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid FM service record",
            ));
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<T> {
    schema_version: u32,
    data: T,
}

impl StoreData for model::Generation {
    const RECORD_TYPE: &'static str = "KeyValue";

    fn store_key(&self) -> String {
        "Generation".into()
    }

    fn validate(&self) -> Result<()> {
        if self.number.owner == [0; 16] || self.number.generation <= 0 {
            return Err(Error::new(ErrorKind::InvalidInput, "invalid FM generation"));
        }
        Ok(())
    }
}

pub fn encode<T: StoreData>(data: &T) -> Result<Record> {
    data.validate()?;
    let value = serde_json::to_vec(&Envelope {
        schema_version: SCHEMA_VERSION,
        data,
    })
    .map_err(|error| {
        Error::new(
            ErrorKind::InvalidInput,
            format!("FM record encoding: {error:?}"),
        )
    })?;
    Ok(Record {
        key: RecordId::new(T::RECORD_TYPE, data.store_key()),
        value,
    })
}

/// A loaded value and its original key/revision. Mutating data cannot change the
/// identity of an update, and the revision is never deserialized from its payload.
/// Committed mutation handles are bound to their store; detached decoding is read-only.
/// Staged values may be mutated only by their originating transaction.
#[derive(Clone, Debug)]
pub struct Stored<T> {
    pub data: T,
    key: RecordId,
    revision: Revision,
}

#[derive(Clone, Debug)]
enum Revision {
    Committed {
        sequence: SequenceNumber,
        store: Option<Arc<()>>,
    },
    Staged(Arc<()>),
}

struct TransactionIdentity {
    store: Arc<()>,
    transaction: Arc<()>,
}

impl<T> Stored<T> {
    pub fn sequence(&self) -> Option<SequenceNumber> {
        match self.revision {
            Revision::Committed { sequence, .. } => Some(sequence),
            Revision::Staged(_) => None,
        }
    }

    fn version_check(&self, identity: &TransactionIdentity) -> Result<VersionCheck> {
        match &self.revision {
            Revision::Committed {
                sequence,
                store: Some(origin),
            } if Arc::ptr_eq(origin, &identity.store) => Ok(VersionCheck::Exact(*sequence)),
            Revision::Committed { .. } => Err(Error::new(
                ErrorKind::InvalidInput,
                "FM committed mutation requires a handle loaded from this store",
            )),
            Revision::Staged(origin) if Arc::ptr_eq(origin, &identity.transaction) => {
                Ok(VersionCheck::Any)
            }
            Revision::Staged(_) => Err(Error::new(
                ErrorKind::InvalidInput,
                "FM staged record belongs to a different transaction",
            )),
        }
    }
}

/// Decode a committed record for detached inspection, without mutation authority.
pub fn decode<T: StoreData>(record: VersionedRecord) -> Result<Stored<T>> {
    decode_in_transaction(record, None)
}

fn decode_in_transaction<T: StoreData>(
    record: VersionedRecord,
    transaction: Option<&TransactionIdentity>,
) -> Result<Stored<T>> {
    if record.record.key.record_type != T::RECORD_TYPE {
        return Err(Error::new(ErrorKind::Corrupt, "FM record type mismatch"));
    }
    let envelope: Envelope<serde_json::Value> = serde_json::from_slice(&record.record.value)
        .map_err(|error| {
            Error::new(ErrorKind::Corrupt, format!("FM record decoding: {error:?}"))
        })?;
    if envelope.schema_version != SCHEMA_VERSION {
        return Err(Error::new(
            ErrorKind::Incompatible,
            "unsupported FM record schema",
        ));
    }
    let data: T = serde_json::from_value(envelope.data)
        .map_err(|error| Error::new(ErrorKind::Corrupt, format!("FM record decoding: {error}")))?;
    data.validate()
        .map_err(|error| Error::new(ErrorKind::Corrupt, error.message))?;
    if data.store_key() != record.record.key.id {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "FM record key/payload mismatch",
        ));
    }
    let revision = match (record.sequence, transaction) {
        (Some(sequence), _) => Revision::Committed {
            sequence,
            store: transaction.map(|identity| identity.store.clone()),
        },
        (None, Some(transaction)) => Revision::Staged(transaction.transaction.clone()),
        (None, None) => {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "FM staged record requires its owning transaction",
            ));
        }
    };
    Ok(Stored {
        data,
        key: record.record.key,
        revision,
    })
}

#[derive(Clone)]
pub struct FailoverManagerStore {
    provider: Arc<dyn FmStore>,
    identity: Arc<()>,
}

impl FailoverManagerStore {
    pub fn new(provider: Arc<dyn FmStore>) -> Self {
        Self {
            provider,
            identity: Arc::new(()),
        }
    }

    pub async fn transaction(&self) -> Result<StoreTransaction> {
        Ok(StoreTransaction {
            inner: self.provider.create_transaction().await?,
            failure: None,
            identity: TransactionIdentity {
                store: self.identity.clone(),
                transaction: Arc::new(()),
            },
        })
    }

    pub fn stats(&self) -> Stats {
        self.provider.stats()
    }

    pub async fn close(&self) -> Result<CloseReport> {
        self.provider.close().await
    }
}

/// Typed changes remain private until the returned commit operation succeeds.
/// The caller must retain Unknown commits; neither staging nor admission permits
/// publishing a changed cache entry or releasing native reliability actions.
pub struct StoreTransaction {
    inner: Box<dyn Transaction>,
    failure: Option<Error>,
    identity: TransactionIdentity,
}

impl StoreTransaction {
    pub(crate) async fn replace<T: StoreData + Clone + PartialEq>(
        &mut self,
        key: &str,
        original: Option<(&T, SequenceNumber)>,
        next: Option<&T>,
    ) -> Result<()> {
        match original {
            Some((original, sequence)) => {
                let mut stored = self.read::<T>(key.into()).await?;
                if stored.sequence() != Some(sequence) || stored.data != *original {
                    return self.retain_failure(Err(Error::new(
                        ErrorKind::Conflict,
                        "FM cache does not match the committed store revision",
                    )));
                }
                match next {
                    Some(next) => {
                        stored.data = next.clone();
                        self.update(&stored).await
                    }
                    None => self.delete(&stored).await,
                }
            }
            None => match next {
                Some(next) => self.insert(next).await,
                None => Ok(()),
            },
        }
    }

    fn usable(&self) -> Result<()> {
        self.failure.clone().map_or(Ok(()), Err)
    }

    fn retain_failure<T>(&mut self, result: Result<T>) -> Result<T> {
        if let Err(error) = &result {
            self.failure.get_or_insert_with(|| error.clone());
        }
        result
    }

    pub async fn read<T: StoreData>(&mut self, key: String) -> Result<Stored<T>> {
        self.usable()?;
        let key = RecordId::new(T::RECORD_TYPE, key);
        let read = self.inner.read_exact(key.clone()).await;
        if let Err(error) = &read {
            if error.kind == ErrorKind::NotFound {
                return Err(error.clone());
            }
        }
        let record = self.retain_failure(read)?;
        if record.record.key != key {
            return self.retain_failure(Err(Error::new(
                ErrorKind::Corrupt,
                "FM exact read returned a different key",
            )));
        }
        let result = decode_in_transaction(record, Some(&self.identity));
        self.retain_failure(result)
    }

    pub async fn load_all<T: StoreData>(&mut self) -> Result<Vec<Stored<T>>> {
        self.usable()?;
        let enumerated = self
            .inner
            .enumerate(T::RECORD_TYPE.into(), String::new())
            .await;
        let records = self.retain_failure(enumerated)?;
        let result = records
            .into_iter()
            .map(|record| decode_in_transaction(record, Some(&self.identity)))
            .collect();
        self.retain_failure(result)
    }

    pub async fn insert<T: StoreData>(&mut self, data: &T) -> Result<()> {
        self.usable()?;
        let encoded = encode(data);
        let record = self.retain_failure(encoded)?;
        let result = self.inner.insert(record).await;
        self.retain_failure(result)
    }

    pub async fn update<T: StoreData>(&mut self, stored: &Stored<T>) -> Result<()> {
        self.usable()?;
        let check = stored.version_check(&self.identity);
        let check = self.retain_failure(check)?;
        let encoded = encode(&stored.data).and_then(|record| {
            if record.key != stored.key {
                Err(Error::new(
                    ErrorKind::InvalidInput,
                    "FM update cannot change record identity",
                ))
            } else {
                Ok(record)
            }
        });
        let record = self.retain_failure(encoded)?;
        let result = self.inner.update(record, check).await;
        self.retain_failure(result)
    }

    pub async fn delete<T: StoreData>(&mut self, stored: &Stored<T>) -> Result<()> {
        self.usable()?;
        let check = stored.version_check(&self.identity);
        let check = self.retain_failure(check)?;
        let result = self.inner.delete(stored.key.clone(), check).await;
        self.retain_failure(result)
    }

    pub async fn insert_service_with_units(
        &mut self,
        service: &ServiceInfo,
        units: &[FailoverUnit],
    ) -> Result<()> {
        self.usable()?;
        let valid = units.len() == service.failover_unit_ids.len()
            && units.iter().enumerate().all(|(index, unit)| {
                unit.service_name == service.description.name
                    && service.failover_unit_ids.contains(&unit.description.id)
                    && !units[..index]
                        .iter()
                        .any(|old| old.description.id == unit.description.id)
                    && unit.flags.stateful == service.description.stateful
                    && unit.flags.persisted == service.description.persisted
                    && unit.description.target == service.description.target
                    && unit.description.minimum == service.description.minimum
            });
        if !valid {
            return self.retain_failure(Err(Error::new(
                ErrorKind::InvalidInput,
                "FM service/FU binding mismatch",
            )));
        }
        let encoded = std::iter::once(encode(service))
            .chain(units.iter().map(encode))
            .collect::<Result<Vec<_>>>();
        let records = self.retain_failure(encoded)?;
        // Cancellation must not leave a partially staged group committable.
        self.failure = Some(Error::new(
            ErrorKind::NotExecuted,
            "FM grouped insertion interrupted; rollback required",
        ));
        for record in records {
            if let Err(error) = self.inner.insert(record).await {
                self.failure = Some(error.clone());
                return Err(error);
            }
        }
        self.failure = None;
        Ok(())
    }

    pub fn commit(self) -> Result<Box<dyn CommitOperation>> {
        if let Some(error) = self.failure {
            drop(self.inner.rollback());
            return Err(error);
        }
        self.inner.commit()
    }

    pub async fn rollback(self) -> Result<()> {
        self.inner.rollback().await
    }
}
