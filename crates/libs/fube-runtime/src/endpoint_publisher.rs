//! Stateful RAP endpoint publication, following Service Fabric's
//! FailoverUnitProxy endpoint notification and reply handling (Microsoft, MIT).
use super::*;
use crate::ipc_client::{IpcClient, ReplicaEndpointUpdate};

const MAX_RETRIES: usize = crate::MAX_SERVICE_UNITS * 2;

#[derive(Default)]
pub(super) enum Endpoint {
    #[default]
    Idle,
    Required,
    AwaitingAck(Cancellation),
}

impl Endpoint {
    pub(super) fn required(&self) -> bool {
        matches!(self, Self::Required)
    }

    pub(super) fn clear(&mut self) {
        if let Self::AwaitingAck(cancel) = std::mem::take(self) {
            cancel.cancel();
        }
    }
}

impl State {
    pub(super) fn acknowledge_endpoint(&mut self, request: &w::ProxyRequest) -> Result<()> {
        if !matches!(self.endpoint, Endpoint::AwaitingAck(_)) || stale(&self.request, request) {
            return Ok(());
        }
        let status = self.status.lock().unwrap();
        let local = &request.local;
        if local.id == self.request.local.id
            && local.instance == self.request.local.instance
            && role(local.current_role)? == status.current_role
            && local.service_endpoint == status.service_address
        {
            self.endpoint.clear();
        }
        Ok(())
    }
}

impl Registry {
    pub(super) fn publish_endpoint(&self, unit: &Unit, request: &w::ProxyRequest) -> Result<()> {
        let mut state = unit.state.lock().unwrap();
        if state.endpoint.required() {
            self.start_endpoint_retry(&mut state, request)?;
        }
        Ok(())
    }

    fn start_endpoint_retry(&self, state: &mut State, request: &w::ProxyRequest) -> Result<()> {
        if !state.valid.load(Ordering::Acquire) || stale(&state.request, request) {
            return Err(Error::Closed);
        }
        let body = {
            let status = state.status.lock().unwrap();
            if status.lifecycle != ReplicaLifecycle::Open
                || status.service_role != ReplicaRole::Primary
            {
                return Err(Error::Closed);
            }
            let mut local = request.local.clone();
            local.service_endpoint = status.service_address.clone();
            local.replication_endpoint = status.replication_address.clone();
            #[cfg(test)]
            if let Some(error) = self.endpoint_prepare_error.lock().unwrap().take() {
                return Err(error);
            }
            ReplicaEndpointUpdate::prepare(w::ReplicaMessage {
                unit: request.unit.clone(),
                local,
                service: state.request.service.clone(),
            })?
        };
        let mut retries = self.endpoint_retries.lock().unwrap();
        while let Some(joined) = retries.try_join_next() {
            if joined.is_err() {
                self.authority.retire();
                self.connection.abort();
                return Err(Error::Protocol("endpoint retry worker panicked"));
            }
        }
        if retries.len() >= MAX_RETRIES {
            return Err(Error::ResourceLimit("endpoint retry owners"));
        }
        // Supersede only after encoding and worker admission both succeeded.
        let cancel = Cancellation::default();
        state.endpoint.clear();
        state.endpoint = Endpoint::AwaitingAck(cancel.clone());
        retries.spawn_on(
            retry_endpoint(
                self.connection.clone(),
                self.authority.clone(),
                state.valid.clone(),
                cancel,
                body,
            ),
            &self.core,
        );
        Ok(())
    }

    pub(super) async fn stop_endpoint_retries(&self) -> Result<()> {
        let mut retries = std::mem::take(&mut *self.endpoint_retries.lock().unwrap());
        retries.abort_all();
        while let Some(joined) = retries.join_next().await {
            if joined.is_err_and(|error| !error.is_cancelled()) {
                return Err(Error::Protocol("endpoint retry task panicked"));
            }
        }
        Ok(())
    }
}

async fn retry_endpoint(
    connection: IpcClient,
    authority: Arc<Authority>,
    valid: Arc<AtomicBool>,
    cancel: Cancellation,
    body: ReplicaEndpointUpdate,
) {
    let mut rap = connection.rap();
    while !cancel.is_cancelled() && valid.load(Ordering::Acquire) {
        let fence_authority = Arc::downgrade(&authority);
        let fence_valid = valid.clone();
        let fence_cancel = cancel.clone();
        let sent = match deadline_after(Duration::from_secs(5)) {
            Ok(deadline) => {
                rap.notify_replica_endpoint_updated(
                    body.clone(),
                    deadline,
                    Arc::new(move || {
                        fence_authority.upgrade().is_some_and(|a| a.check().is_ok())
                            && fence_valid.load(Ordering::Acquire)
                            && !fence_cancel.is_cancelled()
                    }),
                )
                .await
            }
            Err(error) => Err(error),
        };
        if cancel.is_cancelled() || !valid.load(Ordering::Acquire) {
            return;
        }
        if let Err(error) = sent {
            authority.retire();
            connection.abort_with_error(error);
            return;
        }
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(30)) => {}
        }
    }
}

#[cfg(test)]
impl Registry {
    pub(crate) fn endpoint_is_pending(&self, id: [u8; 16]) -> bool {
        self.endpoint_cancellation(id).is_some()
    }

    pub(crate) fn endpoint_cancellation(&self, id: [u8; 16]) -> Option<Cancellation> {
        match &self.get(id).unwrap().state.lock().unwrap().endpoint {
            Endpoint::AwaitingAck(cancel) => Some(cancel.clone()),
            _ => None,
        }
    }

    pub(crate) fn fail_next_endpoint_preparation(&self, error: Error) {
        *self.endpoint_prepare_error.lock().unwrap() = Some(error);
    }

    pub(crate) fn hold_endpoint_retry_capacity(&self) {
        let mut retries = self.endpoint_retries.lock().unwrap();
        while retries.len() < MAX_RETRIES {
            retries.spawn_on(std::future::pending(), &self.core);
        }
    }

    pub(crate) fn republish_endpoint(&self, id: [u8; 16]) -> Result<()> {
        let unit = self.get(id).ok_or(Error::Closed)?;
        let mut state = unit.state.lock().unwrap();
        let request = state.request.clone();
        self.start_endpoint_retry(&mut state, &request)
    }
}
