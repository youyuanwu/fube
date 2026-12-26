// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! SF 51a7703 NamedOperationDataStream.cpp:47–142 and
//! SecondaryDrainManager.cpp:974–1100. Native header-first routing and trailing
//! state/progress stages are reused; negotiation and full log/ACK pumps are not.

use super::{copy_codec::CopyMessage, named, status::Status, transaction::own};
use crate::{
    internal::IStateProviderManager, ApiFuture, Cancellation, Error, IOperationDataStream,
    OperationData, Result, StateProviderId,
};
use fube_data::{IOperation, IOperationStream};
use std::sync::{Arc, Mutex, Weak};

struct StreamCursor {
    index: usize,
    disposed: bool,
    streams: Vec<(StateProviderId, Arc<dyn IOperationDataStream>)>,
}

pub(crate) struct NamedStateStream {
    self_weak: Weak<Self>,
    cursor: Mutex<StreamCursor>,
}

impl NamedStateStream {
    pub(crate) fn new(
        registry: Arc<dyn IOperationDataStream>,
        providers: Vec<(StateProviderId, Arc<dyn IOperationDataStream>)>,
    ) -> Arc<Self> {
        let mut streams = vec![(super::state_manager::REGISTRY_ID, registry)];
        streams.extend(providers);
        Arc::new_cyclic(|self_weak| Self {
            self_weak: self_weak.clone(),
            cursor: Mutex::new(StreamCursor {
                index: 0,
                disposed: false,
                streams,
            }),
        })
    }
}

impl IOperationDataStream for NamedStateStream {
    fn get_next(&self, cancellation: Cancellation) -> ApiFuture<'_, Option<OperationData>> {
        // An admitted child read must retain this exact stream through EOS.
        let named_stream = self.self_weak.upgrade().expect("shared named stream");
        own(Box::pin(async move {
            loop {
                let (id, stream) = {
                    let cursor = named_stream.cursor.lock().expect("named stream poisoned");
                    if cursor.disposed {
                        return Err(Status::ObjectClosed.error());
                    }
                    let Some((id, stream)) = cursor.streams.get(cursor.index) else {
                        // Source initializes STATUS_UNSUCCESSFUL if no child is polled.
                        return Err(Error::Remote {
                            code: 0xc0000001u32 as i32 as i64,
                            message: "native named stream has no remaining child".into(),
                        });
                    };
                    (*id, stream.clone())
                };
                match stream.get_next(cancellation.clone()).await? {
                    Some(data) => return named::encode_copy(id, &data).map(Some),
                    None => {
                        let mut cursor = named_stream.cursor.lock().expect("named stream poisoned");
                        if cursor.disposed {
                            return Err(Status::ObjectClosed.error());
                        }
                        cursor.index += 1;
                        if cursor.index == cursor.streams.len() {
                            return Ok(None);
                        }
                    }
                }
            }
        }))
    }
    fn dispose(&self) -> Result<()> {
        let streams = {
            let mut cursor = self.cursor.lock().expect("named stream poisoned");
            cursor.disposed = true;
            std::mem::take(&mut cursor.streams)
        };
        let mut first_error = None;
        for (_, stream) in streams {
            if let Err(error) = stream.dispose() {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

/// The generation owns this entire stage. Return the exact unacknowledged
/// transition to the log installer, but release each state capture before polling.
pub(super) async fn drain_state(
    manager: &dyn IStateProviderManager,
    stream: &dyn IOperationStream,
    acknowledge: impl Fn(Arc<dyn IOperation>) -> Result<()>,
) -> Result<Option<(Arc<dyn IOperation>, OperationData)>> {
    let Some(mut operation) = stream.get_operation(Cancellation::default()).await? else {
        return Ok(None);
    };
    manager.begin_setting_current_state().await?;
    let mut number = 0i64;
    loop {
        let data = operation.get_data()?;
        match CopyMessage::decode_state(&data)? {
            CopyMessage::State(payload) => {
                manager
                    .set_current_state(number, payload.into_owned()?)
                    .await?;
                acknowledge(operation)?;
                number = number
                    .checked_add(1)
                    .ok_or(Error::InvalidInput("copy ordinal exhausted"))?;
            }
            // Even an empty registry sends its version before progress.
            CopyMessage::Progress(_) if number == 0 => return Err(Status::InvalidOperation.error()),
            CopyMessage::Progress(payload) => {
                manager.end_setting_current_state().await?;
                return Ok(Some((operation, payload.into_owned()?)));
            }
            _ => return Err(Status::NotImplemented.error()),
        }
        drop(data);
        operation = stream
            .get_operation(Cancellation::default())
            .await?
            .ok_or_else(|| Status::Cancelled.error())?;
    }
}
