//! Same-deployment restart for the reporting model, not Federation membership.
use super::*;
use std::path::Path;

const RECORD_TYPE: &str = "ra/node/v1";

#[derive(Serialize, Deserialize)]
struct SavedNode {
    format: u32,
    local: NodeInstance,
    fm: NodeInstance,
    generation: i64,
}

impl SavedNode {
    fn record(&self) -> Result<Record> {
        Ok(Record {
            key: RecordId::new(RECORD_TYPE, "incarnation"),
            value: to_vec(self).map_err(|_| Failure::Capacity)?,
        })
    }
}

impl RestartBinding {
    fn identity(&self) -> Result<store::Identity> {
        if self.local.instance == 0
            || self.fm.source.instance == 0
            || self.local.id == self.fm.source.id
            || self.fm.generation.owner != self.fm.source.id
            || self.fm.generation.generation <= 0
        {
            return Err(Failure::Admission("invalid restart binding"));
        }
        Ok(store::Identity {
            deployment: self.deployment.clone(),
            node: format!("{:032x}", u128::from_be_bytes(self.local.id)),
        })
    }

    /// Provision once, before admitting the initial incarnation. Never adopt
    /// an existing database, even if it contains no FTs.
    pub async fn create_new(
        &self,
        path: impl AsRef<Path>,
        settings: store::Settings,
    ) -> Result<store::Store> {
        let record = SavedNode {
            format: 1,
            local: self.local.clone(),
            fm: self.fm.source.clone(),
            generation: self.fm.generation.generation,
        }
        .record()?;
        let store = store::Store::create_new(path, self.identity()?, settings)
            .await
            .map_err(store_error)?;
        if let Err(error) = write(&store, Request::Insert(record)).await {
            store.close().await.map_err(store_error)?;
            return Err(error);
        }
        Ok(store)
    }

    /// Caller must first fence the old RA and hosts and obtain the surviving
    /// FM's current session. `now_ticks` is UTC in SF DateTime ticks. A failed
    /// or cancelled attempt can burn an incarnation; never reuse it manually.
    pub async fn open_existing(
        &self,
        path: impl AsRef<Path>,
        limits: store::Settings,
        now_ticks: u64,
        node: NodeDescription,
        settings: Settings,
    ) -> Result<(store::Store, StandbyDiscovery)> {
        let mut store = store::Store::open_existing(path, self.identity()?, limits)
            .await
            .map_err(store_error)?;
        match StandbyDiscovery::load_inventory(
            &self.local,
            self.fm.clone(),
            node,
            &mut store,
            settings,
            Some(now_ticks),
        )
        .await
        {
            Ok(model) => Ok((store, model)),
            Err(error) => {
                store.close().await.map_err(store_error)?;
                Err(error)
            }
        }
    }
}

pub(super) async fn prepare(
    store: &store::Store,
    local: &NodeInstance,
    owner: &FmSession,
    now_ticks: Option<u64>,
) -> Result<(NodeInstance, u64, Option<Record>)> {
    let snapshot = execute(store, Request::Enumerate(RECORD_TYPE.into())).await?;
    let Output::Snapshot(records) = &*snapshot else {
        return Err(Failure::Admission("expected node snapshot"));
    };
    let Some(ticks) = now_ticks else {
        if !records.is_empty() {
            return Err(Failure::Admission("bound store requires RestartBinding"));
        }
        let previous = local
            .instance
            .checked_sub(1)
            .ok_or(Failure::Admission("expected a fresh node incarnation"))?;
        return Ok((local.clone(), previous, None));
    };
    let [record] = records.as_slice() else {
        return Err(Failure::Admission("expected one saved node"));
    };
    let mut budget = 1024usize;
    let mut saved: SavedNode = from_slice_with_budget(&record.value, &mut |bytes| {
        budget = budget
            .checked_sub(bytes)
            .ok_or(fubst::Error::ResourceLimit("saved node"))?;
        Ok(())
    })
    .map_err(|_| Failure::Admission("invalid saved node"))?;
    if saved.format != 1
        || saved.record()? != *record
        || saved.local.id != local.id
        || saved.local.instance < local.instance
        || saved.fm != owner.source
        || saved.generation <= 0
        || saved.generation > owner.generation.generation
    {
        return Err(Failure::Admission("foreign or stale saved node"));
    }
    // Federation/SiteNode.cpp:1347-1348. An unpublished attempt may have
    // advanced the store beyond both FM's observation and the local clock.
    let previous = saved.local.instance;
    saved.local.instance = previous.checked_add(1).ok_or(Failure::Capacity)?.max(ticks);
    saved.generation = owner.generation.generation;
    let reservation = saved.record()?;
    Ok((saved.local, previous, Some(reservation)))
}
