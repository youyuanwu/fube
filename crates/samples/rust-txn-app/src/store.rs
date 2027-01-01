//! Persisted qualification uses the public store and its notification contract.
use super::{provider::LARGE, OpenMode, TIMEOUT};
use fube_rc::{OperationOptions, ReliableDictionary};
use fube_store::{
    BufferSerializer, IDictionaryChangeHandler, Int32Serializer, ReadIsolationLevel, RebuiltState,
    Store, StoreFactory,
};
use fube_txn::*;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock},
};

pub const NAME: &str = "fabric:/store";
pub const TYPE: &str = "IntBufferStore";
type Map = Store<i32, Vec<u8>>;
type Rows = BTreeMap<i32, i64>;

pub struct Factory {
    mode: OpenMode,
    id: OnceLock<i64>,
    changes: Arc<Changes>,
}

#[derive(Default)]
struct Recovery {
    finished: bool,
    hold_lsn: Option<i64>,
    rebuilds: usize,
    rebuilt: Rows,
    added: Rows,
}

#[derive(Default)]
struct Changes(Mutex<Recovery>);

fn record(rows: &mut Rows, key: i32, version: i64, bytes: &[u8]) -> Result<()> {
    if !(1..=255).contains(&key)
        || version <= 0
        || bytes.len() != LARGE
        || bytes.iter().any(|&byte| i32::from(byte) != key)
        || rows.insert(key, version).is_some()
    {
        return Err(Error::InvalidInput("invalid or repeated TStore marker"));
    }
    Ok(())
}

impl IDictionaryChangeHandler<i32, Vec<u8>> for Changes {
    fn on_cleared(&self, _: i64) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Error::InvalidInput("unexpected TStore clear")) })
    }

    fn on_rebuilt<'a>(&'a self, rows: RebuiltState<'a, i32, Vec<u8>>) -> ApiFuture<'a, ()> {
        Box::pin(async move {
            let mut rebuilt = Rows::new();
            for row in rows {
                let (key, (version, bytes)) = row?;
                record(&mut rebuilt, key, version, &bytes)?;
            }
            let mut recovery = self.0.lock().unwrap();
            recovery.rebuilds += 1;
            recovery.rebuilt = rebuilt;
            Ok(())
        })
    }

    fn on_added<'a>(
        &'a self,
        _: &'a dyn TransactionBase,
        key: i32,
        bytes: Vec<u8>,
        version: i64,
        primary: bool,
    ) -> ApiFuture<'a, ()> {
        Box::pin(async move {
            let hold = {
                let mut recovery = self.0.lock().unwrap();
                if !recovery.finished {
                    record(&mut recovery.added, key, version, &bytes)?;
                }
                !primary && recovery.hold_lsn == Some(version)
            };
            if hold {
                // The fixture kills this owner before the copied commit can ACK.
                println!("LOCAL_TXN_APPLY_HELD {key} {version}");
                tokio::time::sleep(TIMEOUT * 2).await;
                return Err(Error::Timeout);
            }
            Ok(())
        })
    }

    fn on_updated<'a>(
        &'a self,
        _: &'a dyn TransactionBase,
        _: i32,
        _: Vec<u8>,
        _: i64,
        _: bool,
    ) -> ApiFuture<'a, ()> {
        Box::pin(async { Err(Error::InvalidInput("unexpected TStore update")) })
    }

    fn on_removed<'a>(
        &'a self,
        _: &'a dyn TransactionBase,
        _: i32,
        _: i64,
        _: bool,
    ) -> ApiFuture<'a, ()> {
        Box::pin(async { Err(Error::InvalidInput("unexpected TStore removal")) })
    }
}

impl IStateProvider2Factory for Factory {
    fn create(&self, args: &FactoryArguments) -> Result<Arc<dyn IStateProvider2>> {
        if args.name != NAME {
            return Err(Error::InvalidInput("unexpected TStore name"));
        }
        let store = StoreFactory::new(
            TYPE.into(),
            Arc::new(Int32Serializer),
            Arc::new(BufferSerializer),
        )
        .create_store(args)?;
        self.id
            .set(args.state_provider_id)
            .map_err(|_| Error::InvalidInput("duplicate TStore creation"))?;
        store.set_dictionary_change_handler(Some(self.changes.clone()));
        Ok(store)
    }
}

impl Factory {
    pub fn new(mode: OpenMode, hold_lsn: Option<i64>) -> Self {
        Self {
            mode,
            id: OnceLock::new(),
            changes: Arc::new(Changes(Mutex::new(Recovery {
                hold_lsn,
                ..Default::default()
            }))),
        }
    }

    pub fn finish_recovery(&self) {
        self.changes.0.lock().unwrap().finished = true;
    }

    pub async fn diagnostics(&self, root: &dyn ITransactionalReplicator) -> Result<Value> {
        let mut rows = Rows::new();
        let id = self.id.get().copied();
        if id.is_some() && root.get_is_readable() {
            let store = Map::get(root, NAME)?;
            let tx = root.create_transaction()?;
            let read = async {
                let view = store.create_or_find_transaction(tx.clone())?;
                view.set_read_isolation_level(ReadIsolationLevel::Snapshot);
                let mut cursor = view.create_enumerator(None, None).await?;
                while cursor.move_next(Cancellation::default()).await? {
                    let (key, (version, bytes)) = cursor.current()?;
                    record(&mut rows, *key, version, bytes)?;
                }
                Ok::<_, Error>(())
            }
            .await;
            let disposed = tx.dispose();
            read?;
            disposed?;
        }
        let recovery = self.changes.0.lock().unwrap();
        Ok(json!({
            "id":id, "open":format!("{:?}",self.mode), "rows":rows,
            "rebuilds":recovery.rebuilds, "rebuilt":recovery.rebuilt, "replayed":recovery.added,
        }))
    }
}

pub async fn add(
    root: &dyn ITransactionalReplicator,
    tx: Arc<Transaction>,
    marker: u8,
    cancel: Cancellation,
) -> Result<()> {
    ReliableDictionary::get(root, NAME)?
        .add(
            tx,
            i32::from(marker),
            vec![marker; LARGE],
            OperationOptions {
                timeout: Some(TIMEOUT),
                cancellation: cancel,
            },
        )
        .await
}
