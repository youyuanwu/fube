use super::local::{row_bytes, DiskConfig, Row, Shared, Snapshot, Write};
use crate::{sqlite, supervisor::lock, Error, ErrorKind, RecordId, Result, Settings};
use std::{collections::BTreeMap, fs::File, path::PathBuf, sync::Arc};
use tokio_rusqlite::rusqlite::{self, params, types::ValueRef, Connection, OpenFlags};

const FORMAT: &str = "fube.transaction-store";
const VERSION: i64 = 1;
const APPLICATION_ID: i64 = 0x46545831;
const RECORD_SCHEMA: &str = "CREATE TABLE records (record_type TEXT NOT NULL, record_id TEXT NOT NULL, value BLOB, sequence INTEGER NOT NULL CHECK(sequence > 0), PRIMARY KEY(record_type, record_id)) STRICT, WITHOUT ROWID";
const META_SCHEMA: &str = "CREATE TABLE metadata (id INTEGER PRIMARY KEY CHECK(id = 1), format TEXT NOT NULL, version INTEGER NOT NULL, deployment TEXT NOT NULL, node TEXT NOT NULL, sequence INTEGER NOT NULL CHECK(sequence >= 0)) STRICT";

fn raw<T>(result: rusqlite::Result<T>) -> Result<T> {
    result.map_err(|error| sqlite::sql(error, false))
}

fn incompatible(message: &str) -> Error {
    Error::new(ErrorKind::Incompatible, message)
}

pub(super) struct Disk {
    connection: Option<Connection>,
    path: PathBuf,
    settings: Settings,
}

impl Disk {
    pub fn open(
        config: DiskConfig,
        settings: Settings,
        shared: &Arc<Shared>,
    ) -> Result<(Self, Snapshot)> {
        let (path, lease) = sqlite::reserve(config.path, config.create, &settings)?;
        *lock(&shared.resource) = Some(lease);
        #[cfg(test)]
        if let Some(gate) = lock(&shared.hooks.bootstrap).take() {
            let _ = gate.entered.send(());
            let _ = gate.release.blocking_recv();
        }
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let connection = match Connection::open_with_flags(&path, flags) {
            Ok(connection) => connection,
            Err(error) => {
                lock(&shared.resource).take();
                return Err(sqlite::sql(error, false));
            }
        };
        let mut disk = Self {
            connection: Some(connection),
            path,
            settings,
        };
        let result = disk.initialize(config.create, &config.identity);
        match result {
            Ok(snapshot) => Ok((disk, snapshot)),
            Err(error) => {
                if let Err(cleanup) = disk.close(shared) {
                    return Err(Error::new(cleanup.kind, format!("transactional SQLite initialization failed: {error}; cleanup failed: {cleanup}")));
                }
                Err(error)
            }
        }
    }

    fn initialize(&mut self, create: bool, identity: &crate::Identity) -> Result<Snapshot> {
        let connection = self.connection.as_mut().unwrap();
        raw(connection.busy_timeout(self.settings.busy_timeout))?;
        sqlite::configure_limits(connection, &self.settings)?;
        if create {
            sqlite::profile(connection, &self.settings)?;
            raw(connection.execute_batch("BEGIN IMMEDIATE"))?;
            let initialized = (|| {
                raw(connection.execute_batch(RECORD_SCHEMA))?;
                raw(connection.execute_batch(META_SCHEMA))?;
                raw(connection.execute(
                    "INSERT INTO metadata VALUES (1,?1,?2,?3,?4,0)",
                    params![FORMAT, VERSION, identity.deployment, identity.node],
                ))?;
                raw(connection.pragma_update(None, "application_id", APPLICATION_ID))?;
                raw(connection.pragma_update(None, "user_version", VERSION))?;
                Ok(())
            })();
            sqlite::complete_transaction(connection, initialized)?;
            File::open(&self.path)
                .and_then(|file| file.sync_all())
                .map_err(|error| Error::new(ErrorKind::Io, error.to_string()))?;
            File::open(self.path.parent().unwrap())
                .and_then(|file| file.sync_all())
                .map_err(|error| Error::new(ErrorKind::Io, error.to_string()))?;
        } else {
            let integrity: String =
                raw(connection.query_row("PRAGMA integrity_check(1)", [], |row| row.get(0)))?;
            if integrity != "ok" {
                return Err(Error::new(ErrorKind::Corrupt, integrity));
            }
            let schema = {
                let mut statement = raw(connection.prepare("SELECT name,sql FROM sqlite_schema WHERE substr(name,1,7) <> 'sqlite_' ORDER BY name"))?;
                let rows = raw(statement.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                }))?;
                raw(rows.take(3).collect::<rusqlite::Result<Vec<_>>>())?
            };
            if schema
                != vec![
                    ("metadata".into(), META_SCHEMA.into()),
                    ("records".into(), RECORD_SCHEMA.into()),
                ]
                || sqlite::pragma_i64(connection, "application_id")? != APPLICATION_ID
                || sqlite::pragma_i64(connection, "user_version")? != VERSION
            {
                return Err(incompatible(
                    "unrecognized transactional store schema/version",
                ));
            }
            let count: i64 =
                raw(connection.query_row("SELECT count(*) FROM metadata", [], |row| row.get(0)))?;
            let metadata: (i64, String, i64, String, String) = raw(connection.query_row(
                "SELECT id,format,version,deployment,node FROM metadata",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            ))?;
            if count != 1
                || metadata
                    != (
                        1,
                        FORMAT.into(),
                        VERSION,
                        identity.deployment.clone(),
                        identity.node.clone(),
                    )
            {
                return Err(incompatible("transactional store identity mismatch"));
            }
        }
        let revision: i64 = raw(connection.query_row(
            "SELECT sequence FROM metadata WHERE id=1",
            [],
            |row| row.get(0),
        ))?;
        if revision < 0 {
            return Err(Error::new(ErrorKind::Corrupt, "negative store revision"));
        }
        let mut snapshot = Snapshot {
            revision: revision as u64,
            ..Snapshot::default()
        };
        let mut statement = raw(connection.prepare("SELECT record_type,record_id,value,sequence FROM records ORDER BY record_type,record_id"))?;
        let mut rows = raw(statement.query([]))?;
        while let Some(row) = raw(rows.next())? {
            let (ValueRef::Text(kind), ValueRef::Text(id)) =
                (raw(row.get_ref(0))?, raw(row.get_ref(1))?)
            else {
                return Err(Error::new(
                    ErrorKind::Corrupt,
                    "non-text transactional record key",
                ));
            };
            let value = match raw(row.get_ref(2))? {
                ValueRef::Null => None,
                ValueRef::Blob(value) => Some(value),
                _ => {
                    return Err(Error::new(
                        ErrorKind::Corrupt,
                        "invalid transactional record value",
                    ))
                }
            };
            let sequence: i64 = raw(row.get(3))?;
            if sequence <= 0 || sequence > revision {
                return Err(Error::new(
                    ErrorKind::Corrupt,
                    "record revision exceeds store revision",
                ));
            }
            if kind.is_empty()
                || kind.len() > self.settings.max_type_bytes
                || kind.contains(&0)
                || id.is_empty()
                || id.len() > self.settings.max_id_bytes
                || id.contains(&0)
                || value.is_some_and(|value| value.len() > self.settings.max_value_bytes)
            {
                return Err(Error::new(
                    ErrorKind::Capacity,
                    "stored transactional field budget",
                ));
            }
            let kind = std::str::from_utf8(kind)
                .map_err(|_| Error::new(ErrorKind::Corrupt, "invalid record type UTF-8"))?;
            let id = std::str::from_utf8(id)
                .map_err(|_| Error::new(ErrorKind::Corrupt, "invalid record ID UTF-8"))?;
            let key = RecordId::new(kind, id);
            snapshot.bytes += row_bytes(&key, value);
            if value.is_some() {
                snapshot.live_count += 1;
                snapshot.live_bytes += row_bytes(&key, value);
            }
            if snapshot.rows.len() >= self.settings.max_records
                || snapshot.bytes > self.settings.max_stored_bytes
            {
                return Err(Error::new(
                    ErrorKind::Capacity,
                    "stored transactional record budget",
                ));
            }
            snapshot.rows.insert(
                key,
                Row {
                    sequence: sequence as u64,
                    value: value.map(<[u8]>::to_vec),
                },
            );
        }
        drop(rows);
        drop(statement);
        sqlite::profile(connection, &self.settings)?;
        Ok(snapshot)
    }

    pub fn persist(
        &mut self,
        previous: &Snapshot,
        next: &Snapshot,
        oldest: u64,
        writes: &BTreeMap<RecordId, Write>,
        shared: &Arc<Shared>,
    ) -> Result<()> {
        let connection = self.connection.as_mut().unwrap();
        sqlite::pressure(connection, &self.path, &self.settings, false)?;
        raw(connection.execute_batch("BEGIN IMMEDIATE"))?;
        let changed = (|| {
            if raw(connection.execute(
                "UPDATE metadata SET sequence=?1 WHERE id=1 AND sequence=?2",
                params![next.revision as i64, previous.revision as i64],
            ))? != 1
            {
                return Err(Error::new(
                    ErrorKind::Corrupt,
                    "transactional store revision changed outside its owner",
                ));
            }
            raw(connection.execute(
                "DELETE FROM records WHERE value IS NULL AND sequence<=?1",
                [oldest as i64],
            ))?;
            for (key, write) in writes {
                raw(connection.execute(
                    "INSERT INTO records VALUES (?1,?2,?3,?4) ON CONFLICT(record_type,record_id) DO UPDATE SET value=excluded.value,sequence=excluded.sequence",
                    params![key.record_type, key.id, write.value, next.revision as i64],
                ))?;
            }
            #[cfg(test)]
            if shared
                .hooks
                .commit_veto
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                raw(connection.commit_hook(Some(|| true)))?;
            }
            Ok(())
        })();
        let result = sqlite::complete_transaction(connection, changed);
        #[cfg(test)]
        raw(connection.commit_hook(None::<fn() -> bool>))?;
        #[cfg(not(test))]
        let _ = shared;
        result
    }

    pub fn close(&mut self, shared: &Shared) -> Result<()> {
        #[cfg(test)]
        if shared
            .hooks
            .fail_close
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            std::mem::forget(raw(self.connection.as_ref().unwrap().prepare("SELECT 1"))?);
        }
        if let Some(connection) = self.connection.take() {
            if let Err((connection, error)) = connection.close() {
                self.connection = Some(connection);
                return Err(Error::new(
                    ErrorKind::Unknown,
                    format!("transactional disk close not witnessed: {error}"),
                ));
            }
            lock(&shared.resource).take();
        }
        Ok(())
    }
}
