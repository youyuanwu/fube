//! Exclusive NodeUp and initial reporting before live dispatch takes the link.
use super::{
    err, timeout_at, GenerationHeader, Instant, Link, NodeInstance, Result, Role, Targets,
};
use crate::control::{wire::FmClient, MAX_BODY_BYTES};
use fube_ra::{
    entity::{Disposition, Effect, Executor, InitialDiscovery},
    protocol::{NodeDescription, NodeUpAck, BOOTSTRAP_MAX_HEADER_BYTES},
};

struct RetireOnDrop<'a>(Option<&'a Link>);

impl Drop for RetireOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(link) = self.0 {
            link.retire();
        }
    }
}

impl Targets {
    /// Drive one exclusive manager registration and initial upload on the
    /// original link. Only committed closed volatile records are supported.
    /// A failed or cancelled exchange after connection acquisition retires the
    /// link. Do not reuse the executor for a new startup after applying NodeUpAck.
    pub async fn bootstrap_ra(
        &mut self,
        fm: &NodeInstance,
        executor: &mut Executor,
        description: NodeDescription,
        until: Instant,
    ) -> Result<(NodeUpAck, GenerationHeader)> {
        let target = self.target(fm)?;
        if !matches!(target.role, Role::Node | Role::NodeToFmm) {
            return Err("initial discovery requires a Node-to-FM target".into());
        }
        let expected = target.generation();
        let discovery = executor
            .initial_discovery(&self.local, fm, &expected, description)
            .map_err(err)?;
        let link = self.connect(fm, until).await?;
        let mut guard = RetireOnDrop(Some(&link));
        let result = timeout_at(until, exchange(&link, &discovery, &expected, until))
            .await
            .map_err(err)??;
        guard.0 = None;
        Ok((result, expected))
    }
}

async fn exchange(
    link: &Link,
    discovery: &InitialDiscovery<'_>,
    expected: &GenerationHeader,
    until: Instant,
) -> Result<NodeUpAck> {
    let (ack, header) = loop {
        if Instant::now() >= until || link.generation() != *expected {
            return Err("initial registration expired or changed generation".into());
        }
        let body = discovery.registration().map_err(err)?;
        if let Some(reply) = link.node_up_optional(body, until).await? {
            break reply;
        }
    };
    if Instant::now() >= until || !link.is_live() || link.generation() != header {
        return Err("expired or foreign NodeUpAck".into());
    }
    if discovery.accept_node_up_ack(&ack, &header).map_err(err)? != Disposition::Applied {
        return Err("initial NodeUpAck was not applied".into());
    }
    let mut client = FmClient::new(link)?;
    client.sender.until = Some(until);
    loop {
        if Instant::now() >= until || !link.is_live() || link.generation() != header {
            return Err("initial upload expired or lost its original FM binding".into());
        }
        let next = discovery.next_report_in().map_err(err)?;
        if let Some(item) = discovery.pending_effect() {
            if !matches!(
                item.effect,
                Effect::RemoveReply(_) | Effect::DeleteReplicaReply(_)
            ) {
                return Err("unexpected initial upload effect".into());
            }
            client.send(&item.effect).await?;
            discovery.effect_written(item.operation).map_err(err)?;
            continue;
        }
        let Some(mut delay) = next else {
            return Ok(ack);
        };
        if delay.is_zero() {
            if let Some(body) = discovery
                .take_report(MAX_BODY_BYTES - BOOTSTRAP_MAX_HEADER_BYTES)
                .map_err(err)?
            {
                client.send(&Effect::ReplicaUp(Box::new(body))).await?;
            }
            delay = discovery.next_report_in().map_err(err)?.unwrap_or_default();
        }
        let wake = Instant::now()
            .checked_add(delay)
            .unwrap_or(until)
            .min(until);
        let Some(incoming) = link.receive(wake).await? else {
            continue;
        };
        let (reply, generation) = incoming.replica_up_reply(link)?;
        if Instant::now() >= until || !link.is_live() || link.generation() != header {
            return Err("expired or foreign initial ReplicaUpReply".into());
        }
        let ticket = discovery.submit_reply(reply, generation).map_err(err)?;
        ticket
            .resolve(until.saturating_duration_since(Instant::now()))
            .await
            .map_err(err)?;
    }
}
