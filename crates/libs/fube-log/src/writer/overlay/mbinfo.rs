// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! MBInfoAccess.cpp: mirrored sections with independently selected generations.

use crate::{crc64, invalid, ErrorKind, Result, Uuid, BLOCK};
use std::{
    fs::{self, File, OpenOptions},
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::SystemTime,
};

const SIGNATURE: u64 = 0xabac_adae_eada_caba;

pub(super) fn path(log: &Path) -> PathBuf {
    let mut name = log.as_os_str().to_owned();
    name.push(":MBInfo");
    name.into()
}

pub(super) fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

pub(super) fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

pub(super) struct Section {
    pub bytes: Vec<u8>,
    offset: u64,
    generation: u64,
    second: bool,
}

pub(super) struct Metadata {
    file: File,
    size: u32,
    span: u64,
    faulted: bool,
}

impl Metadata {
    pub fn create(log: &Path, size: u32, count: u32, initial: &[u8]) -> Result<Self> {
        let name = path(log);
        let parent = name.parent().ok_or(ErrorKind::InvalidInput)?;
        let directory = File::open(parent)?;
        let temp = parent.join(format!(".{}.tmp", Uuid::new_v4()));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&temp)?;
        let span = u64::from(size) * u64::from(count);
        let metadata = Self {
            file,
            size,
            span,
            faulted: false,
        };
        let publish = || -> Result<()> {
            metadata.file.try_lock()?;
            metadata.file.set_len(span * 2)?;
            for i in 0..count {
                let mut section = Section {
                    bytes: initial.to_vec(),
                    offset: u64::from(i) * u64::from(size),
                    generation: 1,
                    second: true,
                };
                metadata.write_copy(&mut section)?;
                metadata.write_copy(&mut section)?;
            }
            metadata.file.sync_all()?;
            fs::hard_link(&temp, &name)
        };
        let result = publish();
        fs::remove_file(temp)?;
        result?;
        directory.sync_all()?;
        Ok(metadata)
    }

    pub fn open(log: &Path, size: u32, count: u32) -> Result<Self> {
        let name = path(log);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&name)?;
        file.try_lock()?;
        let info = file.metadata()?;
        let span = u64::from(size) * u64::from(count);
        if !info.is_file() || info.nlink() != 1 || info.len() != span * 2 {
            return Err(invalid("invalid KTL metadata file"));
        }
        Ok(Self {
            file,
            size,
            span,
            faulted: false,
        })
    }

    pub fn remove(&self, log: &Path) -> Result<()> {
        let name = path(log);
        let locked = self.file.metadata()?;
        let current = name.symlink_metadata()?;
        if !current.is_file()
            || current.nlink() != 1
            || (locked.dev(), locked.ino()) != (current.dev(), current.ino())
        {
            return Err(invalid("KTL metadata file changed"));
        }
        fs::remove_file(&name)?;
        File::open(name.parent().unwrap())?.sync_all()
    }

    pub fn read(&self, index: u32) -> Result<Section> {
        if self.faulted {
            return Err(ErrorKind::BrokenPipe.into());
        }
        let offset = u64::from(index) * u64::from(self.size);
        if offset >= self.span {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut best = None;
        for second in [false, true] {
            let start = offset + if second { self.span } else { 0 };
            let mut bytes = vec![0; BLOCK];
            self.file.read_exact_at(&mut bytes, start)?;
            let len = u32_at(&bytes, 40);
            let generation = u64_at(&bytes, 16);
            if u64_at(&bytes, 0) != SIGNATURE
                || u64_at(&bytes, 8) != offset
                || u32_at(&bytes, 32) != self.size
                || u32_at(&bytes, 36) != 1
                || !(BLOCK as u32..=self.size).contains(&len)
                || generation == 0
            {
                continue;
            }
            bytes
                .try_reserve_exact(len as usize - BLOCK)
                .map_err(|_| ErrorKind::OutOfMemory)?;
            bytes.resize(len as usize, 0);
            self.file
                .read_exact_at(&mut bytes[BLOCK..], start + BLOCK as u64)?;
            let expected = u64_at(&bytes, 24);
            bytes[24..32].fill(0);
            if crc64(0, &bytes) == expected
                && best
                    .as_ref()
                    .is_none_or(|old: &Section| generation > old.generation)
            {
                best = Some(Section {
                    bytes,
                    offset,
                    generation,
                    second,
                });
            }
        }
        best.ok_or_else(|| invalid("no valid KTL metadata generation"))
    }

    pub fn write(&mut self, section: &mut Section) -> Result<()> {
        if self.faulted {
            return Err(ErrorKind::BrokenPipe.into());
        }
        self.faulted = true;
        self.write_copy(section)?;
        self.file.sync_all()?;
        self.faulted = false;
        Ok(())
    }

    fn write_copy(&self, section: &mut Section) -> Result<()> {
        let bytes = &mut section.bytes;
        let len = u32::try_from(bytes.len()).map_err(|_| ErrorKind::InvalidInput)?;
        if !(BLOCK as u32..=self.size).contains(&len) {
            return Err(ErrorKind::InvalidInput.into());
        }
        section.generation = section
            .generation
            .checked_add(1)
            .ok_or(ErrorKind::FileTooLarge)?;
        section.second = !section.second;
        let offset = section.offset + if section.second { self.span } else { 0 };
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default();
        let ticks = 116_444_736_000_000_000_u64 + (now.as_nanos() / 100) as u64;
        bytes[..8].copy_from_slice(&SIGNATURE.to_le_bytes());
        bytes[8..16].copy_from_slice(&section.offset.to_le_bytes());
        bytes[16..24].copy_from_slice(&section.generation.to_le_bytes());
        bytes[24..32].fill(0);
        bytes[32..36].copy_from_slice(&self.size.to_le_bytes());
        bytes[36..40].copy_from_slice(&1_u32.to_le_bytes());
        bytes[40..44].copy_from_slice(&len.to_le_bytes());
        bytes[48..56].copy_from_slice(&ticks.to_le_bytes());
        let checksum = crc64(0, bytes);
        bytes[24..32].copy_from_slice(&checksum.to_le_bytes());
        self.file.write_all_at(bytes, offset)
    }
}
