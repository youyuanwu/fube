// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! StoreCopyStream.cpp, CopyManager.cpp and StoreApi.h:38-69. Protocol 1
//! ends each buffer with its operation byte, including file start chunks.

use crate::{
    checkpoint::{CopySnapshot, Manifest},
    transaction::check_cancel,
    Store,
};
use fube_txn::{
    ApiFuture, Cancellation, Error, IOperationDataStream, OperationData, ProviderWorker, Result,
};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::Write,
    ops::Bound::{Excluded, Unbounded},
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use uuid::Uuid;

const VERSION: &[u8] = &[1, 0, 0, 0, 0];
const METADATA: u8 = 1;
const START_KEY: u8 = 2;
const WRITE_KEY: u8 = 3;
const END_KEY: u8 = 4;
const START_VALUE: u8 = 5;
const WRITE_VALUE: u8 = 6;
const END_VALUE: u8 = 7;
const COMPLETE: u8 = 8;
const CHUNK: usize = 500 * 1024;

pub(crate) struct StoreCopyStream<K, V> {
    worker: ProviderWorker,
    cursor: Mutex<Cursor<K, V>>,
}

enum Cursor<K, V> {
    First(Arc<Store<K, V>>),
    Sending(Sender),
    Reading,
    Done,
    Disposed,
}

#[derive(Clone, Copy)]
enum SendStage {
    Metadata,
    Key(u32),
    Value(u32),
    Complete,
    End,
}

struct Sender {
    snapshot: Arc<CopySnapshot>,
    stage: SendStage,
    file: Option<Arc<File>>,
    offset: u64,
}

impl<K, V> StoreCopyStream<K, V> {
    pub fn new(store: Arc<Store<K, V>>) -> Self {
        Self {
            worker: store.worker.clone(),
            cursor: Mutex::new(Cursor::First(store)),
        }
    }
}

impl<K: Send + Sync + 'static, V: 'static> IOperationDataStream for StoreCopyStream<K, V> {
    fn get_next(&self, cancel: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        Box::pin(async move {
            check_cancel(&cancel)?;
            let mut sender = {
                let mut slot = self.cursor.lock().unwrap();
                match &*slot {
                    Cursor::First(store) => {
                        let snapshot = store
                            .state
                            .lock()
                            .unwrap()
                            .copy_snapshot
                            .clone()
                            .ok_or(Error::Closed)?;
                        *slot = Cursor::Sending(Sender {
                            snapshot,
                            stage: SendStage::Metadata,
                            file: None,
                            offset: 0,
                        });
                        return OperationData::new(vec![VERSION.to_vec()]).map(Some);
                    }
                    Cursor::Done => return Ok(None),
                    Cursor::Sending(sender) if matches!(sender.stage, SendStage::End) => {
                        *slot = Cursor::Done;
                        return Ok(None);
                    }
                    Cursor::Disposed => return Err(Error::Closed),
                    Cursor::Reading => {
                        return Err(Error::InvalidInput("concurrent TStore copy read"))
                    }
                    Cursor::Sending(_) => {}
                }
                let Cursor::Sending(sender) = std::mem::replace(&mut *slot, Cursor::Reading) else {
                    unreachable!()
                };
                sender
            };
            let result = self
                .worker
                .run(async move {
                    check_cancel(&cancel)?;
                    let data = OperationData::new(vec![sender.next()?])?;
                    Ok((sender, data))
                })
                .await;
            let mut slot = self.cursor.lock().unwrap();
            if matches!(*slot, Cursor::Disposed) {
                return Err(Error::Closed);
            }
            *slot = Cursor::Disposed;
            let (sender, data) = result?;
            *slot = Cursor::Sending(sender);
            Ok(Some(data))
        })
    }

    fn dispose(&self) -> Result<()> {
        *self.cursor.lock().unwrap() = Cursor::Disposed;
        Ok(())
    }
}

impl Sender {
    fn next_pair(&mut self, previous: u32) {
        if let Some((&id, _)) = self
            .snapshot
            .manifest
            .files
            .range((Excluded(previous), Unbounded))
            .next()
        {
            self.stage = SendStage::Key(id);
        } else {
            self.stage = SendStage::Complete;
        }
    }

    fn next(&mut self) -> Result<Vec<u8>> {
        let (id, key) = match self.stage {
            SendStage::Metadata => {
                let mut bytes = self.snapshot.manifest.encode()?;
                bytes.push(METADATA);
                self.next_pair(0);
                return Ok(bytes);
            }
            SendStage::Complete => {
                self.stage = SendStage::End;
                return Ok(vec![COMPLETE]);
            }
            SendStage::End => return Err(Error::Closed),
            SendStage::Key(id) => (id, true),
            SendStage::Value(id) => (id, false),
        };
        if self.file.is_none() {
            self.file = Some(if key {
                let name = &self.snapshot.manifest.files[&id].file_name;
                let path = self
                    .snapshot
                    .directory
                    .join(name)
                    .with_added_extension("sfk");
                let stat = path.symlink_metadata()?;
                if !stat.is_file() || stat.nlink() != 1 {
                    return Err(Error::InvalidInput("unexpected TStore copy file"));
                }
                Arc::new(File::open(path)?)
            } else {
                self.snapshot.values[&id].clone()
            });
            self.offset = 0;
        }
        let file = self.file.as_ref().unwrap();
        let remaining = file
            .metadata()?
            .len()
            .checked_sub(self.offset)
            .ok_or(Error::InvalidInput("truncated TStore copy file"))?;
        if remaining == 0 {
            if self.offset == 0 {
                return Err(Error::InvalidInput("empty TStore copy file"));
            }
            self.file = None;
            if key {
                self.stage = SendStage::Value(id);
            } else {
                self.next_pair(id);
            }
            return Ok(vec![if key { END_KEY } else { END_VALUE }]);
        }
        let mut bytes = vec![0; remaining.min(CHUNK as u64) as usize];
        file.read_exact_at(&mut bytes, self.offset)?;
        let start = self.offset == 0;
        self.offset += bytes.len() as u64;
        if start {
            bytes.extend(id.to_le_bytes());
            bytes.push(if key { START_KEY } else { START_VALUE });
        } else {
            bytes.push(if key { WRITE_KEY } else { WRITE_VALUE });
        }
        Ok(bytes)
    }
}

enum Stage {
    Version,
    Metadata,
    Key,
    KeyData(u32, File),
    Value(u32),
    ValueData(File),
    Complete,
}

pub(crate) struct CopyManager {
    stage: Stage,
    manifest: Manifest,
    pending: BTreeSet<u32>,
    created: Vec<PathBuf>,
}

impl CopyManager {
    pub fn new() -> Self {
        Self {
            stage: Stage::Version,
            manifest: Manifest::default(),
            pending: BTreeSet::new(),
            created: Vec::new(),
        }
    }

    pub fn push(&mut self, directory: &Path, data: OperationData) -> Result<()> {
        if data.segments().is_empty() {
            return Err(Error::InvalidInput("missing TStore copy operation"));
        }
        for buffer in data.segments() {
            let (&tag, bytes) = buffer
                .split_last()
                .ok_or(Error::InvalidInput("empty TStore copy buffer"))?;
            match (&mut self.stage, tag) {
                (Stage::Version, 0) if buffer.as_ref() == VERSION => self.stage = Stage::Metadata,
                (Stage::Metadata, METADATA) => {
                    self.manifest = Manifest::from_bytes(bytes)?;
                    self.pending.extend(self.manifest.files.keys().copied());
                    self.stage = Stage::Key;
                }
                (Stage::Key, START_KEY) | (Stage::Value(_), START_VALUE) => {
                    let (payload, id) = bytes
                        .split_last_chunk::<4>()
                        .ok_or(Error::InvalidInput("missing TStore copy file ID"))?;
                    let id = u32::from_le_bytes(*id);
                    let row = self
                        .manifest
                        .files
                        .get_mut(&id)
                        .ok_or(Error::InvalidInput("unknown TStore copy file ID"))?;
                    let extension = if tag == START_KEY {
                        if !self.pending.remove(&id) {
                            return Err(Error::InvalidInput("duplicate TStore copy file"));
                        }
                        // The source filename is never a local filesystem authority.
                        row.file_name = Uuid::new_v4().braced().to_string();
                        "sfk"
                    } else {
                        if !matches!(self.stage, Stage::Value(expected) if expected == id) {
                            return Err(Error::InvalidInput("mismatched TStore copy pair"));
                        }
                        "sfv"
                    };
                    let path = directory
                        .join(&row.file_name)
                        .with_added_extension(extension);
                    let mut file = File::options()
                        .create_new(true)
                        .write(true)
                        .mode(0o600)
                        .open(&path)?;
                    self.created.push(path);
                    file.write_all(payload)?;
                    self.stage = if tag == START_KEY {
                        Stage::KeyData(id, file)
                    } else {
                        Stage::ValueData(file)
                    };
                }
                (Stage::KeyData(_, file), WRITE_KEY) | (Stage::ValueData(file), WRITE_VALUE)
                    if !bytes.is_empty() =>
                {
                    file.write_all(bytes)?
                }
                (Stage::KeyData(id, file), END_KEY) if bytes.is_empty() => {
                    file.sync_all()?;
                    self.stage = Stage::Value(*id);
                }
                (Stage::ValueData(file), END_VALUE) if bytes.is_empty() => {
                    file.sync_all()?;
                    self.stage = Stage::Key;
                }
                (Stage::Key, COMPLETE) if bytes.is_empty() && self.pending.is_empty() => {
                    self.stage = Stage::Complete
                }
                _ => {
                    return Err(Error::InvalidInput(
                        "unexpected persisted TStore copy stage",
                    ))
                }
            }
        }
        Ok(())
    }

    pub fn finish(&mut self, directory: &Path) -> Result<Manifest> {
        // State Manager can reset a retained provider with Begin/End only.
        if !matches!(self.stage, Stage::Version | Stage::Complete) {
            return Err(Error::InvalidInput("incomplete persisted TStore copy"));
        }
        File::open(directory)?.sync_all()?;
        Ok(std::mem::take(&mut self.manifest))
    }

    pub fn abort(self) -> Result<()> {
        drop(self.stage);
        for path in self.created {
            fs::remove_file(path)?;
        }
        Ok(())
    }
}
