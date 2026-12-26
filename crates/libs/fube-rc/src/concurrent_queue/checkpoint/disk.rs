// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! CheckpointManager.cs:88-176. Publish the immutable data file before
//! replacing its manager record. Only Complete can promote a staged record.

use super::{
    crc64, frame, invalid, verified, Receiver, Snapshot, StateSerializer, END, FRAME, HEADER,
    MAX_VALUE,
};
use fube_txn::Result;
use std::{
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    path::Path,
};
use uuid::Uuid;

const CURRENT: &str = "current_checkpoint_meta.sfc";
const NEW: &str = "new_checkpoint_meta.sfc";

fn open(path: &Path) -> Result<File> {
    if !path.symlink_metadata()?.is_file() {
        return Err(invalid());
    }
    Ok(File::open(path)?)
}

fn name(folder: &Path, manager: &str) -> Result<String> {
    // BinaryWriter.Write(string) adds a one-byte length for the 40-byte
    // hyphenated GUID plus extension. Never follow paths from metadata.
    let mut bytes = [0; 57];
    let mut file = open(&folder.join(manager))?;
    file.read_exact(&mut bytes)?;
    let body = verified(&bytes)?;
    if file.metadata()?.len() != bytes.len() as u64
        || body[..4] != 1i32.to_le_bytes()
        || body[4..8] != 41i32.to_le_bytes()
        || body[8] != 40
    {
        return Err(invalid());
    }
    let value = std::str::from_utf8(&body[9..]).map_err(|_| invalid())?;
    let id =
        Uuid::parse_str(value.strip_suffix(".sfc").ok_or_else(invalid)?).map_err(|_| invalid())?;
    if format!("{id}.sfc") != value {
        return Err(invalid());
    }
    Ok(value.to_owned())
}

fn read<T: 'static>(path: &Path, values: &dyn StateSerializer<T>) -> Result<Snapshot> {
    let mut input = BufReader::new(open(path)?);
    let mut receiver = Receiver::default();
    let mut header = [0; 8];
    input.read_exact(&mut header)?;
    receiver.push(&header, values)?;
    loop {
        let mut marker = [0; 4];
        input.read_exact(&mut marker)?;
        if marker == END {
            if input.read(&mut [0])? != 0 {
                return Err(invalid());
            }
            receiver.push(&marker, values)?;
            return receiver.finish();
        }
        if marker != FRAME {
            return Err(invalid());
        }
        input.read_exact(&mut header)?;
        let size = u32::from_le_bytes(header[4..].try_into().unwrap()) as usize;
        if size > MAX_VALUE + 8 {
            return Err(invalid());
        }
        let mut bytes = vec![0; size + 20];
        bytes[..4].copy_from_slice(&marker);
        bytes[4..12].copy_from_slice(&header);
        input.read_exact(&mut bytes[12..])?;
        receiver.push(&bytes, values)?;
    }
}

pub(crate) fn stage(folder: &Path, rows: &Snapshot) -> Result<()> {
    let file_name = format!("{}.sfc", Uuid::new_v4());
    let mut file = BufWriter::new(File::create_new(folder.join(&file_name))?);
    file.write_all(&HEADER)?;
    for (&id, value) in rows.iter() {
        file.write_all(&frame(id, value))?;
    }
    file.write_all(&END)?;
    file.flush()?;
    file.get_ref().sync_all()?;
    let mut meta = 1i32.to_le_bytes().to_vec();
    meta.extend(41i32.to_le_bytes());
    meta.push(40);
    meta.extend(file_name.as_bytes());
    meta.extend(crc64(&meta).to_le_bytes());
    let mut manager = File::create_new(folder.join(NEW))?;
    manager.write_all(&meta)?;
    manager.sync_all()?;
    File::open(folder)?.sync_all()?;
    Ok(())
}

pub(crate) fn complete<T: 'static>(
    folder: &Path,
    cold: Option<&dyn StateSerializer<T>>,
) -> Result<()> {
    if !folder.join(NEW).try_exists()? {
        // Cold Complete may be reissued after the previous rename.
        if cold.is_none() {
            return Err(invalid());
        }
        open(&folder.join(name(folder, CURRENT)?))?;
        return Ok(());
    }
    let previous = folder
        .join(CURRENT)
        .try_exists()?
        .then(|| name(folder, CURRENT))
        .transpose()?;
    let next = name(folder, NEW)?;
    if let Some(values) = cold {
        read(&folder.join(&next), values)?;
    } else {
        open(&folder.join(&next))?;
    }
    fs::rename(folder.join(NEW), folder.join(CURRENT))?;
    File::open(folder)?.sync_all()?;
    if let Some(old) = previous.filter(|old| old != &next) {
        fs::remove_file(folder.join(old))?;
    }
    Ok(())
}

pub(crate) fn recover<T: 'static>(
    folder: &Path,
    values: &dyn StateSerializer<T>,
) -> Result<Snapshot> {
    if !folder.join(CURRENT).try_exists()? {
        if fs::read_dir(folder)?.next().is_some() {
            return Err(invalid());
        }
        stage(folder, &Snapshot::default())?;
        complete::<T>(folder, None)?;
    }
    let current = name(folder, CURRENT)?;
    let rows = read(&folder.join(&current), values)?;
    // Without a preceding cold Complete, a leftover Perform is uncommitted.
    if folder.join(NEW).try_exists()? {
        fs::remove_file(folder.join(NEW))?;
    }
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let file = entry.file_name();
        let Some(file) = file.to_str() else { continue };
        if file != current
            && file
                .strip_suffix(".sfc")
                .is_some_and(|s| Uuid::parse_str(s).is_ok())
        {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(rows)
}

pub(crate) fn transfer<T: 'static>(
    from: &Path,
    to: &Path,
    values: &dyn StateSerializer<T>,
) -> Result<()> {
    if !from.symlink_metadata()?.is_dir()
        || !to.symlink_metadata()?.is_dir()
        || fs::read_dir(to)?.next().is_some()
    {
        return Err(invalid());
    }
    let data = name(from, CURRENT)?;
    for (source, target) in [(data.as_str(), data.as_str()), (CURRENT, NEW)] {
        let mut input = open(&from.join(source))?;
        let mut output = File::create_new(to.join(target))?;
        std::io::copy(&mut input, &mut output)?;
        output.sync_all()?;
    }
    complete(to, Some(values))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Int32Serializer;
    use std::sync::Arc;

    #[test]
    fn cold_complete_checks_staged_data_before_replacing_current() -> Result<()> {
        let folder = std::env::temp_dir().join(format!("rcq-{}", Uuid::new_v4()));
        fs::create_dir(&folder)?;
        let values = &Int32Serializer;
        let rows = Arc::new([(42, Arc::from(7i32.to_le_bytes()))].into());
        stage(&folder, &rows)?;
        complete(&folder, Some(values))?;
        let original = name(&folder, CURRENT)?;
        stage(&folder, &Snapshot::default())?;
        fs::write(folder.join(name(&folder, NEW)?), HEADER)?;
        assert!(complete(&folder, Some(values)).is_err());
        assert_eq!(name(&folder, CURRENT)?, original);
        assert_eq!(recover(&folder, values)?, rows);
        stage(&folder, &Snapshot::default())?;
        complete(&folder, Some(values))?;
        complete(&folder, Some(values))?;
        assert!(recover(&folder, values)?.is_empty());
        assert!(!folder.join(original).exists());
        fs::remove_dir_all(folder)?;
        Ok(())
    }
}
