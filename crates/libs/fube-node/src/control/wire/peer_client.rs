//! Native peer effect profiles; target and phase checks stay in dispatch.
#[cfg(test)]
use super::LIMIT;
use super::{one_way, Link, Result};
use fube_ra::{entity::Effect, protocol::GenerationHeader};

pub(in crate::control) struct PeerClient {
    pub(in crate::control) sender: one_way::Sender,
}

impl PeerClient {
    pub(in crate::control) fn new(link: &Link) -> Result<Self> {
        Ok(Self {
            sender: one_way::Sender::new(link)?,
        })
    }

    pub(in crate::control) async fn send(
        &mut self,
        effect: &Effect,
        generation: &GenerationHeader,
    ) -> Result<()> {
        match effect {
            Effect::PeerCreateReplica { target, body } => {
                self.create_replica(target, body, generation).await
            }
            Effect::PeerCreateReplicaReply { target, body } => {
                self.create_replica_reply(target, body, generation).await
            }
            Effect::PeerActivate { target, body } => self.activate(target, body, generation).await,
            Effect::PeerActivateReply { target, body } => {
                self.activate_reply(target, body, generation).await
            }
            Effect::PeerDeactivate { target, body } => {
                self.deactivate(target, body, generation).await
            }
            Effect::PeerDeactivateReply { target, body } => {
                self.deactivate_reply(target, body, generation).await
            }
            Effect::PeerGetLsn { target, body } => self.get_lsn(target, body, generation).await,
            Effect::PeerGetLsnReply { target, body } => {
                self.get_lsn_reply(target, body, generation).await
            }
            Effect::PeerContinueSwap { target, body } => {
                self.continue_swap(target, body, generation).await
            }
            _ => Err("unsupported peer control effect".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        deadline, decode, tests::links, FmIncoming, NodeClient, NodeRequest, OneWayCall,
        PeerIncoming, GENERATION_HEADER,
    };
    use super::*;
    use fube_ra::protocol::*;
    use fubst::serde::{to_vec, ObjectArray};
    use std::time::Duration;
    use tokio::time::Instant;

    fn profiles(target: &NodeInstance) -> Vec<(Effect, &'static str, Vec<u8>)> {
        let mut base = AddInstance::default();
        base.unit.id.guid.0 = [3; 16];
        base.replica.id = 41;
        base.replica.instance = 52;
        base.service.name = "fabric:/peer-service".into();
        let deactivation = ReplicaDeactivationInfo {
            catchup_lsn: 123,
            ..Default::default()
        };
        let created = CreateReplica::new(base.clone(), deactivation.clone());
        let replied = AddInstanceReply {
            unit: base.unit.clone(),
            replica: base.replica.clone(),
            error: -7,
        };
        let configuration = Configuration {
            unit: base.unit.clone(),
            replicas: ObjectArray(vec![base.replica.clone()]),
            service: base.service.clone(),
        };
        let activated = Activate {
            configuration: configuration.clone(),
            deactivation: deactivation.clone(),
        };
        let deactivated = Deactivate {
            configuration: configuration.clone(),
            force: true,
            deactivation: deactivation.clone(),
        };
        let continued = DoReconfiguration {
            configuration,
            phase0_duration: 987,
        };
        let progress = GetLsnReply {
            replica: replied.clone(),
            deactivation,
        };
        vec![
            (
                Effect::PeerCreateReplica {
                    target: target.clone(),
                    body: Box::new(created.clone()),
                },
                "CreateReplica",
                to_vec(&created).unwrap(),
            ),
            (
                Effect::PeerCreateReplicaReply {
                    target: target.clone(),
                    body: Box::new(replied.clone()),
                },
                "CreateReplicaReply",
                to_vec(&replied).unwrap(),
            ),
            (
                Effect::PeerActivate {
                    target: target.clone(),
                    body: Box::new(activated.clone()),
                },
                "Activate",
                to_vec(&activated).unwrap(),
            ),
            (
                Effect::PeerActivateReply {
                    target: target.clone(),
                    body: Box::new(replied.clone()),
                },
                "ActivateReply",
                to_vec(&replied).unwrap(),
            ),
            (
                Effect::PeerDeactivate {
                    target: target.clone(),
                    body: Box::new(deactivated.clone()),
                },
                "Deactivate",
                to_vec(&deactivated).unwrap(),
            ),
            (
                Effect::PeerDeactivateReply {
                    target: target.clone(),
                    body: Box::new(replied.clone()),
                },
                "DeactivateReply",
                to_vec(&replied).unwrap(),
            ),
            (
                Effect::PeerContinueSwap {
                    target: target.clone(),
                    body: Box::new(continued.clone()),
                },
                "DoReconfiguration",
                to_vec(&continued).unwrap(),
            ),
            (
                Effect::PeerGetLsn {
                    target: target.clone(),
                    body: Box::new(base.clone()),
                },
                "GetLSN",
                to_vec(&base).unwrap(),
            ),
            (
                Effect::PeerGetLsnReply {
                    target: target.clone(),
                    body: Box::new(progress.clone()),
                },
                "GetLSNReply",
                to_vec(&progress).unwrap(),
            ),
        ]
    }

    #[tokio::test]
    async fn all_peer_profiles_keep_native_bytes_selected_generation_and_one_way_delivery() {
        let (sender, receiver) = links(true).await;
        let mut client = PeerClient::new(&sender).unwrap();
        let mut generation = sender.generation();
        generation.number.generation += 3;
        for (effect, action, bytes) in profiles(&receiver.local) {
            client.send(&effect, &generation).await.unwrap();
            let incoming = receiver.receive_checked(deadline()).await.unwrap().unwrap();
            let headers = incoming.message.headers();
            let common = headers.effective();
            assert_eq!(common.actor.get(), 12);
            assert!(common.action().iter().copied().eq(action.encode_utf16()));
            assert!(common.high_priority);
            assert!(!common.expects_reply);
            assert_eq!(common.relates_to, furpc::MessageId::default());
            assert!(incoming.reply.is_none());
            let mut generations = headers
                .records()
                .filter(|header| header.id().get() == GENERATION_HEADER);
            assert_eq!(
                decode::<GenerationHeader>(generations.next().unwrap().value()).unwrap(),
                generation
            );
            assert!(generations.next().is_none());
            assert_eq!(
                incoming
                    .message
                    .body()
                    .segments()
                    .flatten()
                    .copied()
                    .collect::<Vec<_>>(),
                bytes,
                "{action}"
            );
        }
        sender.close().await.unwrap();
        receiver.close().await.unwrap();
    }

    #[tokio::test]
    async fn preparation_failure_is_isolated_and_retained_client_cannot_reacquire_authority() {
        let (sender, receiver) = links(true).await;
        let mut client = PeerClient::new(&sender).unwrap();
        let generation = sender.generation();
        assert!(client
            .send(&Effect::ReleaseUsage { acquisition: 1 }, &generation)
            .await
            .unwrap_err()
            .contains("unsupported peer control effect"));
        let mut oversized = CreateReplica::default();
        oversized.replica.0.service.name = "x".repeat(LIMIT);
        assert!(client
            .send(
                &Effect::PeerCreateReplica {
                    target: receiver.local.clone(),
                    body: Box::new(oversized),
                },
                &generation,
            )
            .await
            .unwrap_err()
            .contains("ResourceLimit"));
        assert!(sender.is_live());
        let effect = Effect::PeerGetLsnReply {
            target: receiver.local.clone(),
            body: Box::default(),
        };
        client.send(&effect, &generation).await.unwrap();
        let incoming = receiver.receive_checked(deadline()).await.unwrap().unwrap();
        assert_eq!(
            decode_get_lsn_reply(&incoming.message).unwrap(),
            (GetLsnReply::default(), generation.clone())
        );
        sender.close().await.unwrap();
        assert!(client
            .send(&effect, &generation)
            .await
            .unwrap_err()
            .contains("Closed"));
        receiver.close().await.unwrap();
    }

    #[tokio::test]
    async fn swap_continuation_and_fm_reconfiguration_share_bytes_but_not_authority() {
        let (node, fm) = links(false).await;
        let (peer, target) = links(true).await;
        let generation = fm.generation();
        let body = DoReconfiguration {
            phase0_duration: 17,
            ..Default::default()
        };
        let continuation = |target: &Link| Effect::PeerContinueSwap {
            target: target.local.clone(),
            body: Box::new(body.clone()),
        };
        let mut wrong = PeerClient::new(&fm).unwrap();
        assert!(wrong.send(&continuation(&node), &generation).await.is_err());
        assert!(!wrong.sender.submitted());

        NodeClient::new(&fm)
            .unwrap()
            .send(NodeRequest::do_reconfiguration(&body, &generation).unwrap())
            .await
            .unwrap();
        let command = node.receive(deadline()).await.unwrap().unwrap();
        let OneWayCall::Fm(FmIncoming::DoReconfiguration(command)) =
            &command.prepared_on(&node).unwrap().call
        else {
            panic!("expected FM reconfiguration");
        };

        let mut client = PeerClient::new(&peer).unwrap();
        client
            .send(&continuation(&target), &generation)
            .await
            .unwrap();
        let swap = target.receive(deadline()).await.unwrap().unwrap();
        let OneWayCall::Peer(PeerIncoming::DoReconfiguration(swap)) =
            &swap.prepared_on(&target).unwrap().call
        else {
            panic!("expected peer swap continuation");
        };
        assert_eq!(
            command.clone().into_parts().unwrap(),
            (body.clone(), generation.clone())
        );
        assert_eq!(swap.clone().into_parts().unwrap(), (body, generation));
        for link in [node, fm, peer, target] {
            link.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn peer_send_rejects_a_different_incarnation_or_manager_domain_before_submission() {
        let (sender, receiver) = links(true).await;
        let mut client = PeerClient::new(&sender).unwrap();
        let generation = sender.generation();
        let mut stale = receiver.local.clone();
        stale.instance -= 1;
        let request = |target| Effect::PeerGetLsn {
            target,
            body: Box::default(),
        };
        assert!(client.send(&request(stale), &generation).await.is_err());
        assert!(!client.sender.submitted());
        let mut master = generation.clone();
        master.for_fm_replica = true;
        let current = request(receiver.local.clone());
        assert!(client.send(&current, &master).await.is_err());
        assert!(!client.sender.submitted());
        client.send(&current, &generation).await.unwrap();
        let incoming = receiver.receive(deadline()).await.unwrap().unwrap();
        assert_eq!(decode_get_lsn(&incoming.message).unwrap().1, generation);
        sender.close().await.unwrap();
        receiver.close().await.unwrap();
    }

    #[tokio::test]
    async fn peer_client_does_not_bypass_original_relationship_role_policy() {
        let (sender, receiver) = links(false).await;
        let mut client = PeerClient::new(&sender).unwrap();
        let effect = Effect::PeerGetLsn {
            target: receiver.local.clone(),
            body: Box::default(),
        };
        assert!(client.send(&effect, &sender.generation()).await.is_err());
        assert!(sender.is_live());
        assert!(receiver
            .receive_checked(Instant::now() + Duration::from_millis(5))
            .await
            .unwrap()
            .is_none());
        sender.close().await.unwrap();
        receiver.close().await.unwrap();
    }
}
