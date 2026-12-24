// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.
// Source: Reliability/Replication/AckSender.cpp at
// 3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d.

//! Native zero-batch-interval policy: flush once in the admitting owner turn.
//! Only local backpressure needs a retry; the primary can request a fresh ACK.

use crate::{transport::SourceTarget, wire::Endpoint, Error, Result};

#[derive(PartialEq, Eq)]
enum Pending {
    None,
    Immediate,
    Retry,
}

pub(crate) struct AckSender {
    primary: Endpoint,
    // Only a runtime projection can originate a send without an ingress grant.
    source: Option<SourceTarget>,
    pending: Pending,
}

impl AckSender {
    pub fn new(primary: Endpoint, source: Option<SourceTarget>) -> Self {
        Self {
            primary,
            source,
            pending: Pending::Immediate,
        }
    }

    pub fn primary(&self) -> &Endpoint {
        &self.primary
    }

    pub fn schedule(&mut self) {
        self.pending = Pending::Immediate;
    }

    pub fn reply(&mut self, source: SourceTarget) {
        self.source = Some(source);
        self.schedule();
    }

    pub fn retry(&mut self) {
        if self.pending == Pending::Retry {
            self.schedule();
        }
    }

    pub fn flush(
        &mut self,
        send: impl FnOnce(&Endpoint, Option<&SourceTarget>) -> Result<()>,
    ) -> Result<()> {
        if self.pending != Pending::Immediate {
            return Ok(());
        }
        self.pending = match send(&self.primary, self.source.as_ref()) {
            // A retired grant is never retried on a replacement connection.
            Ok(()) | Err(Error::Closed) => Pending::None,
            Err(Error::ResourceLimit(_)) => Pending::Retry,
            Err(error) => return Err(error),
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Actor;
    use uuid::Uuid;

    #[test]
    fn coalesces_progress_and_retries_only_backpressure() {
        let primary = Endpoint {
            address: "127.0.0.1:1".into(),
            actor: Actor {
                partition: Uuid::new_v4(),
                replica: 1,
                incarnation: Uuid::new_v4(),
            },
            transport_id: None,
        };
        let mut sender = AckSender::new(primary.clone(), None);
        let mut sends = 0;
        sender.schedule();
        sender
            .flush(|_, _| {
                sends += 1;
                Err(Error::ResourceLimit("outgoing peer queue"))
            })
            .unwrap();
        sender.flush(|_, _| panic!("retry before tick")).unwrap();
        sender.retry();
        sender
            .flush(|to, source| {
                assert_eq!(to, &primary);
                assert!(source.is_none());
                sends += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(sends, 2);
        sender.retry();
        sender
            .flush(|_, _| panic!("repeated successful send"))
            .unwrap();
        sender.schedule();
        sender.flush(|_, _| Err(Error::Closed)).unwrap();
        sender.retry();
        sender
            .flush(|_, _| panic!("retried retired route"))
            .unwrap();
    }
}
