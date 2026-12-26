// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! ktlshim/alias.cpp and PhysicalLog::OnReplaceAliasLogsAsync.

use super::{invalid, stage, ErrorKind, OverlayLog, Path, Result, State, Uuid};

fn validate(alias: &str) -> Result<()> {
    if alias.is_empty() || alias.contains('\0') || alias.encode_utf16().count() > 128 {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

pub(super) fn decode(bytes: &[u8]) -> Result<Option<String>> {
    let units: Vec<_> = bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|&v| u16::from_le_bytes(v))
        .take_while(|&ch| ch != 0)
        .collect();
    if units.is_empty() {
        return Ok(None);
    }
    if units.len() > 128 {
        return Err(invalid("unterminated KTL alias"));
    }
    String::from_utf16(&units)
        .map(Some)
        .map_err(|_| invalid("invalid KTL alias"))
}

impl OverlayLog {
    /// Resolve an exact, case-sensitive stream name in this container.
    pub fn resolve_alias(&self, alias: &str) -> Result<Option<Uuid>> {
        validate(alias)?;
        self.check()?;
        Ok(self
            .entries
            .values()
            .find(|entry| entry.alias.as_deref() == Some(alias))
            .map(|e| e.id))
    }

    /// The dedicated path remains fixed across all alias changes.
    pub fn dedicated_path(&self, id: Uuid) -> Result<&Path> {
        Ok(&self.entry(id)?.path)
    }

    fn update_alias(&mut self, id: Uuid, name: Option<&str>) -> Result<()> {
        let mut entry = self.entry(id)?.clone();
        entry.alias = name.map(str::to_owned);
        self.faulted = true;
        entry.write(&mut self.catalog, self.count, State::Created)?;
        self.entries.insert(id, entry);
        self.faulted = false;
        Ok(())
    }

    /// Replace the stream's previous name and detach any previous owner
    /// of `alias` without removing that owner's stream.
    pub fn assign_alias(&mut self, alias: &str, id: Uuid) -> Result<()> {
        self.entry(id)?;
        if let Some(old) = self.resolve_alias(alias)? {
            if old == id {
                return Ok(());
            }
            self.update_alias(old, None)?;
        }
        self.update_alias(id, Some(alias))
    }

    /// Clear a registration's name without deleting the stream.
    pub fn remove_alias(&mut self, alias: &str) -> Result<()> {
        let id = self.resolve_alias(alias)?.ok_or(ErrorKind::NotFound)?;
        self.update_alias(id, None)
    }

    /// Delete the old backup, move current to backup, then publish source.
    /// Each step is durable; an interruption can leave current unassigned.
    pub fn replace_alias_logs(
        &mut self,
        source: &str,
        current: &str,
        backup: &str,
    ) -> Result<Uuid> {
        if source == current || current == backup || source == backup {
            return Err(ErrorKind::InvalidInput.into());
        }
        let old = self.resolve_alias(current)?.ok_or(ErrorKind::NotFound)?;
        let new = self.resolve_alias(source)?.ok_or(ErrorKind::NotFound)?;
        if let Some(id) = self.resolve_alias(backup)? {
            self.delete_logical_stream(id)?;
        }
        stage("alias-delete-backup");
        self.assign_alias(backup, old)?;
        stage("alias-backup");
        self.assign_alias(current, new)?;
        stage("alias-current");
        Ok(new)
    }

    /// Keep current when present. Otherwise restore the backup, never the
    /// staged source, even when the latter has a complete checkpoint.
    pub fn recover_alias_logs(&mut self, current: &str, backup: &str) -> Result<Uuid> {
        if let Some(id) = self.resolve_alias(current)? {
            return Ok(id);
        }
        let id = self.resolve_alias(backup)?.ok_or(ErrorKind::NotFound)?;
        self.assign_alias(current, id)?;
        Ok(id)
    }
}
