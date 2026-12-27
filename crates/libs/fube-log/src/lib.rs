// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Native KTL RVD 1.1 physical log containers on Linux.
//!
//! This is blocking, low-level file I/O. [`RvdContainer::open`] is read-only.
//! [`RvdWriter::resume`] requires exclusive ownership and an intact physical log.

mod directory;
mod logical;
mod master;
mod read;
mod record;
mod recovery;
mod stream;
mod writer;

pub use directory::{StreamDirectory, StreamInformation, CHECKPOINT_STREAM_ID};
pub use logical::{LogicalLogReader, LogicalLogWriter};
pub use master::{Geometry, MasterBlock, MasterBlocks};
pub use read::{ReadType, RvdStream, UserRecord};
pub use record::RecordHeader;
pub use recovery::RecoveredLog;
pub use stream::{AsnEntry, LsnEntry, StreamIndex};
pub use writer::{
    MemoryThrottleLimits, MemoryThrottleUsage, OverlayLog, RvdWriter, SharedLog, WriteBufferPool,
};

use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind, Result},
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, OpenOptionsExt},
    },
    path::Path,
};
use uuid::Uuid;

const BLOCK: usize = 4096;
const VERSION: [u8; 4] = [1, 0, 1, 0];

/// Allocation policy for a new KTL container. Existing files retain their policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogCreationFlags {
    UseSparseFile,
    UseNonSparseFile,
}

/// Creation settings for a dedicated logical stream. All sizes are in bytes.
#[derive(Clone, Copy, Debug)]
pub struct LogicalLogOptions {
    pub size: u64,
    pub max_record_size: u32,
    pub max_metadata_size: u32,
    pub flags: LogCreationFlags,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

// KChecksum::Crc64 (ktl/src/src/kchecksum.cpp). The previous result is
// the seed for the next span, including the out-of-order record LSN block.
fn crc64(seed: u64, bytes: &[u8]) -> u64 {
    const TABLE: [u64; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < table.len() {
            let mut value = i as u64;
            let mut n = 0;
            while n < 8 {
                value = (value >> 1)
                    ^ if value & 1 != 0 {
                        0x9a6c_9329_ac4b_c9b5
                    } else {
                        0
                    };
                n += 1;
            }
            table[i] = value;
            i += 1;
        }
        table
    };
    !bytes.iter().fold(!seed, |crc, byte| {
        TABLE[usize::from(crc as u8 ^ byte)] ^ (crc >> 8)
    })
}

/// A raw RVD file, not a KTL overlay container or a mounted logical stream.
#[derive(Debug)]
pub struct RvdContainer {
    file: File,
    master: MasterBlock,
    valid: MasterBlocks,
}

impl RvdContainer {
    /// Create a new sparse container in an existing, trusted directory.
    /// `size` excludes both master blocks and rounds up to the write depth.
    /// Never replaces an existing path. A failure after publication (e.g.
    /// directory sync failure) may leave the new file visible.
    pub fn create_sparse(
        path: &Path,
        id: Uuid,
        log_type: &str,
        size: u64,
        geometry: Geometry,
    ) -> Result<Self> {
        Self::create(
            path,
            id,
            log_type,
            size,
            geometry,
            LogCreationFlags::UseSparseFile,
            false,
        )
    }

    fn create(
        path: &Path,
        id: Uuid,
        log_type: &str,
        size: u64,
        geometry: Geometry,
        flags: LogCreationFlags,
        exclusive: bool,
    ) -> Result<Self> {
        let path = std::path::absolute(path)?;
        let parent = path.parent().ok_or(ErrorKind::InvalidInput)?;
        let mut master = MasterBlock::new(&path, id, log_type, size, geometry)?;
        if flags == LogCreationFlags::UseNonSparseFile {
            master.creation_flags = 0;
        }
        let directory = File::open(parent)?;
        let staging = parent.join(format!(".{}.tmp", Uuid::new_v4()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&staging)?;
        let publish = || -> Result<()> {
            if exclusive {
                file.try_lock()?;
            } else {
                file.try_lock_shared()?;
            }
            file.set_len(master.file_size)?;
            if flags == LogCreationFlags::UseNonSparseFile {
                // SAFETY: the unpublished, locked file owns this entire range.
                if unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, master.file_size as i64) } != 0
                {
                    return Err(io::Error::last_os_error());
                }
            }
            for offset in [0, master.file_size - BLOCK as u64] {
                file.write_all_at(&master.encode(offset), offset)?;
            }
            file.sync_all()?;
            fs::hard_link(&staging, &path)
        };
        let result = publish();
        fs::remove_file(staging)?;
        result?;
        directory.sync_all()?;
        Ok(Self {
            file,
            master,
            valid: MasterBlocks::Both,
        })
    }

    /// Inspect an offline container with a known log ID. Neither master is repaired.
    pub fn open(path: &Path, id: Uuid) -> Result<Self> {
        let file = File::open(path)?;
        file.try_lock_shared()?;
        let (master, valid) = MasterBlock::read(&file, id)?;
        Ok(Self {
            file,
            master,
            valid,
        })
    }

    pub fn master(&self) -> &MasterBlock {
        &self.master
    }

    pub fn valid_masters(&self) -> MasterBlocks {
        self.valid
    }
}

#[cfg(test)]
mod tests;
