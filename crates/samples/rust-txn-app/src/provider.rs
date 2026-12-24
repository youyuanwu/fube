//! A bounded Apply probe, not a collection or a client-visible commit ledger.
//! Each test marker is unique, so duplicate replay is an error, not a retry.
use fube_txn::*;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

pub const NAME: &str = "fabric:/markers";
pub const TYPE: &str = "TxnMarkers";
pub const LARGE: usize = 200 * 1024;
type Markers = BTreeMap<u8, (i64, i64)>;

#[derive(Default)]
pub struct Factory(Mutex<Weak<Probe>>);

impl Factory {
    pub fn current(&self) -> Option<Arc<Probe>> {
        self.0.lock().unwrap().upgrade()
    }
}

impl IStateProvider2Factory for Factory {
    fn create(&self, args: &FactoryArguments) -> Result<Arc<dyn IStateProvider2>> {
        if args.name != NAME || args.type_name != TYPE || args.initialization_parameters.is_some() {
            return Err(Error::InvalidInput("unexpected marker provider"));
        }
        let mut current = self.0.lock().unwrap();
        if current.upgrade().is_some() {
            return Err(Error::InvalidInput("duplicate marker factory creation"));
        }
        let probe = Arc::new(Probe {
            id: args.state_provider_id,
            state: Mutex::default(),
        });
        *current = Arc::downgrade(&probe);
        Ok(probe)
    }
}

pub struct Probe {
    pub id: i64,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    applied: Markers,
    prepared: Option<Markers>,
    completed: Markers,
    installing: Option<Markers>,
    unlocks: usize,
    checkpoints: usize,
    copies: usize,
    streams: usize,
    hold: Option<Cancellation>,
}

impl Probe {
    pub fn diagnostics(&self) -> Value {
        let s = self.state.lock().unwrap();
        json!({"id":self.id, "markers":s.applied, "unlocks":s.unlocks,
            "checkpoints":s.checkpoints, "copies":s.copies, "streams":s.streams})
    }

    pub fn hold_copy(&self, hold: bool) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        match (hold, &state.hold) {
            (true, None) => state.hold = Some(Cancellation::default()),
            (false, Some(gate)) => {
                gate.cancel();
                state.hold = None;
            }
            _ => return Err(Error::InvalidInput("unexpected marker copy gate state")),
        }
        Ok(())
    }
}

struct Stream {
    data: Mutex<Option<OperationData>>,
    hold: Option<Cancellation>,
}

impl IOperationDataStream for Stream {
    fn get_next(&self, cancel: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            let data = self.data.lock().unwrap().take();
            if let (Some(_), Some(gate)) = (&data, &self.hold) {
                tokio::select! {
                    _ = cancel.cancelled() => return Err(Error::Closed),
                    _ = gate.cancelled() => {}
                    _ = tokio::time::sleep(Duration::from_secs(20)) => return Err(Error::Timeout),
                }
            }
            Ok(data)
        })
    }

    fn dispose(&self) -> Result<()> {
        self.data.lock().unwrap().take();
        Ok(())
    }
}

struct Applied(u8);
impl OperationContext for Applied {}

macro_rules! volatile_callback {
    ($name:ident) => {
        fn $name(&self, _: Cancellation) -> ApiFuture<'_, ()> {
            Box::pin(async { Ok(()) })
        }
    };
}

impl IStateProvider2 for Probe {
    fn get_name(&self) -> &str {
        NAME
    }
    fn get_children(&self, _: &str) -> Result<Vec<StateProviderInfo>> {
        Ok(Vec::new())
    }
    fn initialize(
        &self,
        owner: Weak<dyn ITransactionalReplicator>,
        _: &Path,
        children: Option<&[Arc<dyn IStateProvider2>]>,
    ) -> Result<()> {
        if owner.upgrade().is_none() || children.is_some() {
            return Err(Error::InvalidInput("invalid marker initialization"));
        }
        Ok(())
    }
    volatile_callback!(open);
    volatile_callback!(recover_checkpoint);
    volatile_callback!(perform_checkpoint);
    volatile_callback!(close);
    fn abort(&self) {}
    fn change_role(&self, role: ReplicaRole, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            println!("PROVIDER_ROLE id={} role={role:?}", self.id);
            Ok(())
        })
    }
    fn prepare_checkpoint(&self, _: i64) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        state.prepared = Some(state.applied.clone());
        Ok(())
    }
    fn complete_checkpoint(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let mut state = self.state.lock().unwrap();
            state.completed = state
                .prepared
                .take()
                .ok_or(Error::InvalidInput("missing Prepare"))?;
            state.checkpoints += 1;
            Ok(())
        })
    }
    fn backup_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Error::InvalidInput("no marker backup")) })
    }
    fn restore_checkpoint(&self, _: PathBuf, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async { Err(Error::InvalidInput("no marker restore")) })
    }
    fn remove_state(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            *self.state.lock().unwrap() = State::default();
            Ok(())
        })
    }
    fn prepare_for_remove(
        &self,
        _: Arc<dyn TransactionBase>,
        _: Cancellation,
    ) -> ApiFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn get_current_state(&self) -> Result<Option<Arc<dyn IOperationDataStream>>> {
        let mut state = self.state.lock().unwrap();
        let bytes = serde_json::to_vec(&state.completed)
            .map_err(|_| Error::InvalidInput("marker snapshot encoding"))?;
        state.streams += 1;
        Ok(Some(Arc::new(Stream {
            data: Mutex::new(Some(OperationData::new(vec![bytes])?)),
            hold: state.hold.clone(),
        })))
    }
    fn begin_setting_current_state(&self) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            self.state.lock().unwrap().installing = Some(Markers::new());
            Ok(())
        })
    }
    fn set_current_state(&self, _: i64, data: OperationData, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let [blob] = data.segments() else {
                return Err(Error::InvalidInput("marker snapshot framing"));
            };
            let markers: Markers = serde_json::from_slice(blob)
                .map_err(|_| Error::InvalidInput("marker snapshot decoding"))?;
            if markers
                .iter()
                .any(|(&marker, &(lsn, commit))| marker == 0 || lsn <= 0 || commit < lsn)
            {
                return Err(Error::InvalidInput("invalid marker snapshot"));
            }
            let mut state = self.state.lock().unwrap();
            *state
                .installing
                .as_mut()
                .ok_or(Error::InvalidInput("no BeginCopy"))? = markers;
            Ok(())
        })
    }
    fn end_setting_current_state(&self, _: Cancellation) -> ApiFuture<'_, ()> {
        Box::pin(async move {
            let mut state = self.state.lock().unwrap();
            state.applied = state
                .installing
                .take()
                .ok_or(Error::InvalidInput("no BeginCopy"))?;
            state.copies += 1;
            Ok(())
        })
    }
    fn apply(
        &self,
        lsn: i64,
        tx: Arc<dyn TransactionBase>,
        _: ApplyContext,
        _: Option<OperationData>,
        redo: Option<OperationData>,
    ) -> ApiFuture<'_, Option<Arc<dyn OperationContext>>> {
        Box::pin(async move {
            let redo = redo.ok_or(Error::InvalidInput("missing marker redo"))?;
            let [data] = redo.segments() else {
                return Err(Error::InvalidInput("marker redo framing"));
            };
            let commit = tx.get_commit_sequence_number();
            if !matches!(data.len(), 1 | LARGE)
                || data[0] == 0
                || data.iter().any(|&b| b != data[0])
                || lsn <= 0
                || commit < lsn
            {
                return Err(Error::InvalidInput("invalid marker redo"));
            }
            let mut state = self.state.lock().unwrap();
            if state.applied.contains_key(&data[0]) {
                return Err(Error::InvalidInput("duplicate marker"));
            }
            state.applied.insert(data[0], (lsn, commit));
            Ok(Some(Arc::new(Applied(data[0])) as Arc<dyn OperationContext>))
        })
    }
    fn unlock(&self, context: &dyn OperationContext) -> Result<()> {
        let applied = (context as &dyn std::any::Any)
            .downcast_ref::<Applied>()
            .ok_or(Error::InvalidInput("invalid marker context"))?;
        let mut state = self.state.lock().unwrap();
        if !state.applied.contains_key(&applied.0) {
            return Err(Error::InvalidInput("unlock without marker Apply"));
        }
        state.unlocks += 1;
        Ok(())
    }
}
