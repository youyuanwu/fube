// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Blocking SF V2 backup files. Callers own a private backup directory and
//! must discard a failed write. [`RestoreChain`] checks a private restore
//! folder without modifying the files or replacing a replica.

mod chain;
mod record;

pub use chain::{RestoreChain, RestoreLink};
pub use record::{Head, History, LogRecord, RecordBody};

use super::file_block::{crc64, properties, put_properties, verified, BlockHandle, FOOTER_SIZE};
use crate::{
    kernel::native_bytes::{invalid, put_epoch, Reader},
    BackupOption, BackupVersion, Epoch, Error, Result,
};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};
use uuid::Uuid;

const MAX_PROPERTIES: u64 = 4096;
const BLOCK_TARGET: usize = 32 * 1024;
const LOG: &str = "lr/backup.log";
const FULL_METADATA: &str = "backup.metadata";
const INCREMENTAL_METADATA: &str = "incremental.metadata";

fn create(path: &Path) -> Result<File> {
    Ok(File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?)
}

fn open(path: &Path) -> Result<File> {
    let meta = path.symlink_metadata()?;
    if !meta.is_file() || meta.nlink() != 1 {
        return Err(Error::InvalidInput("expected private backup file"));
    }
    Ok(File::open(path)?)
}

fn finish(file: &mut File, directory: &Path, fields: &[(&str, &[u8])]) -> Result<()> {
    let mut bytes = Vec::new();
    put_properties(&mut bytes, fields)?;
    let handle = BlockHandle {
        offset: file.stream_position()?,
        size: bytes.len() as u64,
    };
    bytes.extend(crc64(&bytes).to_le_bytes());
    file.write_all(&bytes)?;
    // BackupLogFile flushes the entire records region and properties before
    // publishing a footer: there is no recovery log protecting this file.
    file.sync_data()?;
    file.write_all(&handle.footer())?;
    file.sync_all()?;
    File::open(directory)?.sync_all()?;
    Ok(())
}

fn read_properties(file: &mut File) -> Result<(u64, Vec<u8>)> {
    let end = file.seek(SeekFrom::End(-(FOOTER_SIZE as i64)))?;
    let mut footer = [0; FOOTER_SIZE];
    file.read_exact(&mut footer)?;
    let handle = BlockHandle::from_footer(&footer)?;
    if handle.size > MAX_PROPERTIES || end.checked_sub(handle.offset) != Some(handle.size + 8) {
        return Err(invalid());
    }
    file.seek(SeekFrom::Start(handle.offset))?;
    let mut bytes = vec![0; handle.size as usize + 8];
    file.read_exact(&mut bytes)?;
    verified(&bytes)?;
    bytes.truncate(handle.size as usize);
    Ok((handle.offset, bytes))
}

type Fields<'a> = BTreeMap<String, &'a [u8]>;

fn field<const N: usize>(fields: &Fields<'_>, name: &str) -> Result<[u8; N]> {
    fields
        .get(name)
        .copied()
        .ok_or_else(invalid)?
        .try_into()
        .map_err(|_| invalid())
}

fn epoch_bytes(epoch: Epoch) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16);
    put_epoch(&mut bytes, epoch);
    bytes
}

fn version(fields: &Fields<'_>, epoch: &str, lsn: &str) -> Result<BackupVersion> {
    Ok(BackupVersion {
        epoch: Reader::new(&field::<16>(fields, epoch)?).epoch()?,
        lsn: i64::from_le_bytes(field(fields, lsn)?),
    })
}

fn metadata_name(option: BackupOption) -> Result<&'static str> {
    match option {
        BackupOption::Full => Ok(FULL_METADATA),
        BackupOption::Incremental => Ok(INCREMENTAL_METADATA),
        BackupOption::Invalid => Err(invalid()),
    }
}

/// `BackupMetadataFileProperties`, without a caller-specific folder path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metadata {
    /// Selects the full or incremental metadata file.
    pub option: BackupOption,
    /// Previous backup ID, or the backup's own ID for a full backup.
    pub parent_backup_id: Uuid,
    /// Identity of this backup.
    pub backup_id: Uuid,
    /// Source partition.
    pub partition_id: Uuid,
    /// Source replica.
    pub replica_id: i64,
    /// First backed-up epoch and LSN.
    pub start_version: BackupVersion,
    /// Last backed-up epoch and LSN.
    pub version: BackupVersion,
}

impl Metadata {
    /// Create the metadata file in an existing backup directory.
    pub fn write(&self, directory: &Path) -> Result<()> {
        let mut file = create(&directory.join(metadata_name(self.option)?))?;
        finish(
            &mut file,
            directory,
            &[
                ("option", &(self.option as i32 - 1).to_le_bytes()),
                ("parentBackupId", &self.parent_backup_id.to_bytes_le()),
                ("backupid", &self.backup_id.to_bytes_le()),
                ("partitionid", &self.partition_id.to_bytes_le()),
                ("replicaid", &self.replica_id.to_le_bytes()),
                ("startingEpoch", &epoch_bytes(self.start_version.epoch)),
                ("startingLSN", &self.start_version.lsn.to_le_bytes()),
                ("epoch", &epoch_bytes(self.version.epoch)),
                ("lsn", &self.version.lsn.to_le_bytes()),
            ],
        )
    }

    /// Verify the metadata file, including the option implied by its name.
    pub fn read(directory: &Path, option: BackupOption) -> Result<Self> {
        let mut file = open(&directory.join(metadata_name(option)?))?;
        let (offset, bytes) = read_properties(&mut file)?;
        let fields = properties(&bytes)?;
        if offset != 0 || i32::from_le_bytes(field(&fields, "option")?) != option as i32 - 1 {
            return Err(invalid());
        }
        Ok(Self {
            option,
            parent_backup_id: Uuid::from_bytes_le(field(&fields, "parentBackupId")?),
            backup_id: Uuid::from_bytes_le(field(&fields, "backupid")?),
            partition_id: Uuid::from_bytes_le(field(&fields, "partitionid")?),
            replica_id: i64::from_le_bytes(field(&fields, "replicaid")?),
            start_version: version(&fields, "startingEpoch", "startingLSN")?,
            version: version(&fields, "epoch", "lsn")?,
        })
    }
}

/// Provenance of the selected log range. Incrementals contain only logical
/// records, so neither epoch is necessarily present in the input.
#[derive(Clone, Copy, Debug)]
pub enum LogRange {
    /// Start at a physical indexing record.
    Full,
    /// A preselected incremental range.
    Incremental {
        /// Epoch of the first logical LSN from the progress vector.
        starting_epoch: Epoch,
        /// Highest backed-up epoch of the prior completion record.
        previous_epoch: Epoch,
    },
}

/// Native log properties, independent of the enclosing metadata file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogProperties {
    /// Number of records, not blocks.
    pub count: u32,
    /// First index or first incremental logical record.
    pub start_version: BackupVersion,
    /// Last epoch and LSN in the selected range.
    pub version: BackupVersion,
}

impl LogProperties {
    fn first(range: LogRange, record: &LogRecord) -> Result<Self> {
        let (start, end) = match (range, &record.data) {
            (LogRange::Full, RecordBody::Indexing(epoch)) => (*epoch, *epoch),
            (
                LogRange::Incremental {
                    starting_epoch,
                    previous_epoch,
                },
                _,
            ) => (starting_epoch, previous_epoch),
            _ => return Err(Error::InvalidInput("full backup must begin at an index")),
        };
        Ok(Self {
            count: 0,
            start_version: BackupVersion {
                epoch: start,
                lsn: record.lsn,
            },
            version: BackupVersion {
                epoch: end,
                lsn: record.lsn,
            },
        })
    }

    fn observe(previous: Option<Self>, range: LogRange, record: &LogRecord) -> Result<Self> {
        let mut summary = match previous {
            Some(summary) => summary,
            None => Self::first(range, record)?,
        };
        if record.lsn < 0 || record.lsn < summary.version.lsn {
            return Err(invalid());
        }
        if matches!(range, LogRange::Incremental { .. }) && !record.data.is_logical() {
            return Err(Error::InvalidInput("physical record in incremental backup"));
        }
        summary.count = summary.count.checked_add(1).ok_or_else(invalid)?;
        summary.version.lsn = record.lsn;
        if let RecordBody::Indexing(epoch)
        | RecordBody::Logical(super::RecordData::UpdateEpoch { epoch, .. }) = &record.data
        {
            summary.version.epoch = *epoch;
        }
        if summary.start_version.epoch == Epoch::INVALID || summary.version.epoch == Epoch::INVALID
        {
            return Err(invalid());
        }
        Ok(summary)
    }
}

fn flush_block(file: &mut File, block: &mut Vec<u8>) -> Result<()> {
    let size = u32::try_from(block.len()).map_err(|_| invalid())?;
    block[..4].copy_from_slice(&size.to_le_bytes());
    block.extend(crc64(block).to_le_bytes());
    file.write_all(block)?;
    block.truncate(4);
    Ok(())
}

/// Create `lr/backup.log` in an existing backup directory. The input must
/// already be selected and pinned; no records are filtered here.
pub fn write_log(
    directory: &Path,
    range: LogRange,
    records: impl IntoIterator<Item = Result<LogRecord>>,
) -> Result<LogProperties> {
    let lr = directory.join("lr");
    fs::create_dir(&lr)?;
    File::open(directory)?.sync_all()?;
    let mut file = create(&directory.join(LOG))?;
    let mut block = vec![0; 4];
    let mut summary = None;
    for record in records {
        let record = record?;
        summary = Some(LogProperties::observe(summary, range, &record)?);
        block.extend(record.encode()?);
        if block.len() >= BLOCK_TARGET {
            flush_block(&mut file, &mut block)?;
        }
    }
    let summary = summary.ok_or(Error::InvalidInput("empty backup log"))?;
    if block.len() > 4 {
        flush_block(&mut file, &mut block)?;
    }
    let records = BlockHandle {
        offset: 0,
        size: file.stream_position()?,
    };
    finish(
        &mut file,
        &lr,
        &[
            ("records", &records.encode()),
            ("count", &summary.count.to_le_bytes()),
            ("indexepoch", &epoch_bytes(summary.start_version.epoch)),
            ("indexlsn", &summary.start_version.lsn.to_le_bytes()),
            ("backupepoch", &epoch_bytes(summary.version.epoch)),
            ("backuplsn", &summary.version.lsn.to_le_bytes()),
        ],
    )?;
    Ok(summary)
}

/// Forward-only backup enumerator. Opening checks the footer and properties.
/// Drain to EOF to verify every block and the declared record range.
pub struct LogReader {
    file: File,
    properties: LogProperties,
    range: LogRange,
    observed: Option<LogProperties>,
    remaining: u64,
    block: Vec<u8>,
    position: usize,
    done: bool,
}

impl LogReader {
    /// Open `lr/backup.log` without reading its record payload.
    pub fn open(directory: &Path, option: BackupOption) -> Result<Self> {
        let lr = directory.join("lr");
        if !lr.symlink_metadata()?.is_dir() {
            return Err(invalid());
        }
        let mut file = open(&directory.join(LOG))?;
        let (offset, bytes) = read_properties(&mut file)?;
        let fields = properties(&bytes)?;
        let handle = BlockHandle::decode(&field::<16>(&fields, "records")?)?;
        let properties = LogProperties {
            count: u32::from_le_bytes(field(&fields, "count")?),
            start_version: version(&fields, "indexepoch", "indexlsn")?,
            version: version(&fields, "backupepoch", "backuplsn")?,
        };
        if handle.offset != 0
            || handle.size != offset
            || offset == 0
            || properties.count == 0
            || properties.start_version.lsn < 0
            || properties.version.lsn < properties.start_version.lsn
            || properties.start_version.epoch == Epoch::INVALID
            || properties.version.epoch == Epoch::INVALID
        {
            return Err(invalid());
        }
        let range = match option {
            BackupOption::Full => LogRange::Full,
            BackupOption::Incremental => LogRange::Incremental {
                starting_epoch: properties.start_version.epoch,
                // With no UpdateEpoch, only the parent backup can corroborate this.
                previous_epoch: properties.version.epoch,
            },
            BackupOption::Invalid => return Err(invalid()),
        };
        file.rewind()?;
        Ok(Self {
            file,
            properties,
            range,
            observed: None,
            remaining: offset,
            block: Vec::new(),
            position: 0,
            done: false,
        })
    }

    /// Declared properties, not proof of a valid record stream.
    pub fn properties(&self) -> LogProperties {
        self.properties
    }

    fn read_block(&mut self) -> Result<()> {
        if self.remaining < 12 {
            return Err(invalid());
        }
        let mut length = [0; 4];
        self.file.read_exact(&mut length)?;
        let size = u32::from_le_bytes(length) as usize;
        // SF flushes after the record crossing the target, never mid-frame.
        let limit = BLOCK_TARGET + fube_data::Settings::default().operation_bytes + 8;
        if !(5..=limit).contains(&size) || size as u64 + 8 > self.remaining {
            return Err(invalid());
        }
        self.block.resize(size + 8, 0);
        self.block[..4].copy_from_slice(&length);
        self.file.read_exact(&mut self.block[4..])?;
        verified(&self.block)?;
        self.block.truncate(size);
        self.remaining -= size as u64 + 8;
        self.position = 4;
        Ok(())
    }

    fn read_next(&mut self) -> Result<LogRecord> {
        if self.position == self.block.len() {
            self.read_block()?;
        }
        let mut reader = Reader::new(&self.block[self.position..]);
        let size = reader.u32()?;
        let body = reader.take(size as usize)?;
        if reader.u32()? != size {
            return Err(invalid());
        }
        let record = LogRecord::decode(body)?;
        self.position += reader.position;
        let observed = LogProperties::observe(self.observed, self.range, &record)?;
        self.observed = Some(observed);
        self.done = self.remaining == 0 && self.position == self.block.len();
        if observed.start_version != self.properties.start_version
            || observed.version.lsn > self.properties.version.lsn
            || (self.done && observed != self.properties)
            || (!self.done && observed.count >= self.properties.count)
        {
            return Err(Error::InvalidInput("backup log properties mismatch"));
        }
        Ok(record)
    }
}

impl Iterator for LogReader {
    type Item = Result<LogRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let result = self.read_next();
        if result.is_err() {
            self.done = true;
        }
        Some(result)
    }
}
