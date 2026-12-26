// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF statemanager/ApiDispatcher.cpp:324-630. StateManager selects the
//! providers and stage. Drain every callback before returning the first
//! failure in input order, including failures before the first suspension.

use super::{
    backup::Transfer, checkpoint_manager::CheckpointEntry, Metadata, Provider, ProviderMode,
    StateManager,
};
use crate::{ApiFuture, Cancellation, ReplicaRole, Result};
use futures_util::future::join_all;

async fn dispatch<'a>(work: impl Iterator<Item = ApiFuture<'a, ()>>) -> Result<()> {
    join_all(work).await.into_iter().collect()
}

// A dropped standalone recovery can abandon the batch while some Opens
// have succeeded. Do not detach callbacks beyond the checkpoint lock.
struct Opened<'a> {
    provider: &'a Provider,
    adopted: bool,
}

impl Drop for Opened<'_> {
    fn drop(&mut self) {
        if !self.adopted {
            self.provider.abort();
        }
    }
}

pub(super) async fn open<'a>(
    manager: &StateManager,
    providers: impl Iterator<Item = (&'a Metadata, &'a Provider)>,
    cancellation: &Cancellation,
) -> Result<()> {
    let opened = join_all(providers.map(|(row, provider)| async move {
        provider.open(cancellation.clone()).await?;
        Ok((
            row,
            Opened {
                provider,
                adopted: false,
            },
        ))
    }))
    .await
    .into_iter()
    .collect::<Result<Vec<_>>>()?;
    for (row, mut opened) in opened {
        manager.adopt(row, opened.provider)?;
        opened.adopted = true;
    }
    Ok(())
}

pub(super) async fn change_role(
    providers: &[Provider],
    role: ReplicaRole,
    cancellation: &Cancellation,
) -> Result<()> {
    dispatch(
        providers
            .iter()
            .map(|p| p.change_role(role, cancellation.clone())),
    )
    .await
}

pub(super) async fn remove_state<'a>(
    providers: impl Iterator<Item = &'a Provider>,
    cancellation: &Cancellation,
) -> Result<()> {
    dispatch(providers.map(|p| p.remove_state(cancellation.clone()))).await
}

pub(super) async fn close_one(provider: &Provider, cancellation: Cancellation) {
    if provider.close(cancellation).await.is_err() {
        provider.abort();
    }
}

pub(super) async fn close<'a>(
    providers: impl Iterator<Item = &'a Provider>,
    cancellation: &Cancellation,
) {
    join_all(providers.map(|p| close_one(p, cancellation.clone()))).await;
}

pub(super) fn prepare_checkpoint<'a>(
    mut providers: impl Iterator<Item = &'a Provider>,
    lsn: i64,
) -> Result<()> {
    providers.try_for_each(|p| p.prepare_checkpoint(lsn))
}

pub(super) async fn perform_checkpoint<'a>(
    providers: impl Iterator<Item = &'a Provider>,
    cancellation: &Cancellation,
) -> Result<()> {
    dispatch(providers.map(|p| p.perform_checkpoint(cancellation.clone()))).await
}

pub(super) async fn complete_checkpoint<'a>(
    providers: impl Iterator<Item = &'a Provider>,
    cancellation: &Cancellation,
) -> Result<()> {
    dispatch(providers.map(|p| p.complete_checkpoint(cancellation.clone()))).await
}

pub(super) async fn recover_checkpoint<'a>(
    providers: impl Iterator<Item = &'a Provider>,
    cancellation: &Cancellation,
) -> Result<()> {
    dispatch(providers.map(|p| p.recover_checkpoint(cancellation.clone()))).await
}

pub(super) async fn transfer_checkpoint(
    entries: &[CheckpointEntry],
    directory: &std::path::Path,
    transfer: Transfer,
    cancellation: &Cancellation,
) -> Result<()> {
    dispatch(entries.iter().filter_map(|(row, provider)| {
        if row.mode != ProviderMode::Active {
            return None;
        }
        let folder = directory.join(row.id.to_string());
        Some(match transfer {
            Transfer::Backup => provider.backup_checkpoint(folder, cancellation.clone()),
            Transfer::Restore => provider.restore_checkpoint(folder, cancellation.clone()),
        })
    }))
    .await
}

pub(super) async fn end_setting_current_state(providers: &[Provider]) -> Result<()> {
    dispatch(
        providers
            .iter()
            .map(|p| p.end_setting_current_state(Cancellation::default())),
    )
    .await
}
