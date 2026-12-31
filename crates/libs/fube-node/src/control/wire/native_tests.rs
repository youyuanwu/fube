//! Explicit R9b gate. Use the two directories from one accepted ra_protocol bundle.
use super::*;
use fube_ra::protocol::{GenerationProposalReply, NodeUpAck, RS_ACTOR};
use furpc::{header, Request};
use std::{
    collections::HashSet,
    env, fs,
    path::{Path, PathBuf},
};

struct Fixtures {
    native: PathBuf,
    verified: PathBuf,
}

fn bytes(dir: &Path, name: &str) -> Vec<u8> {
    let path = dir.join(format!("{name}.bin"));
    fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

impl Fixtures {
    fn value<T: DeserializeOwned>(&self, name: &str) -> T {
        decode(&bytes(&self.native, name)).unwrap_or_else(|e| panic!("{name}: {e}"))
    }

    fn frame(
        dir: &Path,
        action: &str,
        body: &str,
        actor: i64,
        high: bool,
        generation: Option<&str>,
    ) -> Message {
        let action = match action {
            "AddInstance" => "action-request".into(),
            "AddInstanceReply" => "action-reply".into(),
            _ => format!("action-{action}"),
        };
        let mut builder = Message::builder().body(Body::from_bytes(bytes(dir, body)).unwrap());
        for (id, name) in [
            (header::ACTOR, format!("actor-{actor}")),
            (header::ACTION, action),
            (
                header::HIGH_PRIORITY,
                if high { "priority" } else { "priority-false" }.into(),
            ),
        ] {
            builder =
                builder.append_header(HeaderRecord::from_encoded(id, bytes(dir, &name)).unwrap());
        }
        if let Some(name) = generation {
            builder = builder.append_header(
                HeaderRecord::from_encoded(
                    HeaderId::new(GENERATION_HEADER).unwrap(),
                    bytes(dir, name),
                )
                .unwrap(),
            );
        }
        builder.build().unwrap()
    }

    async fn links(&self, role: Role) -> (Link, Link) {
        let generation = if role == Role::NodeToFmm {
            "fmm-generation"
        } else {
            "fm-generation"
        };
        tests::bound_links(
            role,
            NodeInstance {
                id: [2; 16],
                instance: 20,
            },
            self.value(generation),
        )
        .await
    }
}

// Native object padding is not canonical. The independent C++ reader has
// already checked the fields in the Rust output, which is byte-comparable.
fn check_encoded(headers: &Headers, body: &Body, expected: &Message) {
    for id in [
        header::ACTOR,
        header::ACTION,
        header::HIGH_PRIORITY,
        HeaderId::new(GENERATION_HEADER).unwrap(),
    ] {
        assert_eq!(
            headers
                .records()
                .filter(|h| h.id() == id)
                .map(|h| h.value())
                .collect::<Vec<_>>(),
            expected
                .headers()
                .first_raw(id)
                .map(|h| h.value())
                .into_iter()
                .collect::<Vec<_>>(),
            "header {id:?} for {}",
            action(expected).unwrap()
        );
    }
    assert!(
        body.segments()
            .flatten()
            .eq(expected.body().segments().flatten()),
        "body for {}",
        action(expected).unwrap()
    );
}

struct Direction<'a> {
    fixtures: &'a Fixtures,
    sender: &'a Link,
    receiver: &'a Link,
    actor: i64,
    generation: Option<&'static str>,
    remaining: HashSet<&'static str>,
}

impl<'a> Direction<'a> {
    fn new(
        fixtures: &'a Fixtures,
        sender: &'a Link,
        receiver: &'a Link,
        actor: i64,
        generation: Option<&'static str>,
    ) -> Self {
        let remaining = receiver
            .session
            .role()
            .routes()
            .filter(|r| r.request.is_none())
            .map(|r| r.action)
            .collect();
        Self {
            fixtures,
            sender,
            receiver,
            actor,
            generation,
            remaining,
        }
    }

    fn finish(self) {
        assert!(
            self.remaining.is_empty(),
            "missing native cases: {:?}",
            self.remaining
        );
    }

    async fn check(
        &mut self,
        name: &str,
        body: &str,
        high: bool,
        send: impl std::future::Future<Output = Result<()>>,
    ) {
        let frame =
            |dir: &Path| Fixtures::frame(dir, name, body, self.actor, high, self.generation);
        let native = frame(&self.fixtures.native);
        predecode(&native).unwrap_or_else(|e| panic!("{name} ({body}): {e}"));
        self.sender
            .send(native)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let incoming = self.receiver.receive(deadline()).await.unwrap().unwrap();
        let prepared = incoming.prepared_on(self.receiver).unwrap();
        assert_eq!(prepared.action, name);
        assert!(!matches!(
            prepared.call,
            OneWayCall::Fm(FmIncoming::Unsupported) | OneWayCall::Peer(PeerIncoming::Unsupported)
        ));

        send.await.unwrap_or_else(|e| panic!("{name}: {e}"));
        let sent = self.receiver.receive(deadline()).await.unwrap().unwrap();
        assert!(sent.reply.is_none());
        check_encoded(
            sent.message.headers(),
            sent.message.body(),
            &frame(&self.fixtures.verified),
        );
        self.remaining.remove(name);
    }
}

async fn commands(f: &Fixtures, fm: &Link, node: &Link) {
    let generation = fm.generation();
    let master = generation.for_fm_replica;
    let header = if master {
        "fmm-generation"
    } else {
        "fm-generation"
    };
    let mut d = Direction::new(f, fm, node, RA_ACTOR, Some(header));
    let mut client = NodeClient::new(fm).unwrap();
    macro_rules! command {
        ($($action:ident => $method:ident, $body:literal, $high:literal;)*) => {$(
            let request = NodeRequest::$method(&f.value($body), &generation).unwrap();
            d.check(stringify!($action), $body, $high, client.send(request)).await;
        )*};
    }
    d.check(
        "ServiceBusy",
        "empty-service-busy",
        true,
        client.service_busy(&generation),
    )
    .await;
    if master {
        d.check(
            "GenerationUpdate",
            "empty-fmm-update",
            true,
            client.fmm_generation_update(&generation),
        )
        .await;
        command! { ReplicaUpReply => replica_up_reply, "rich-replica-up-1-1", true; }
        return d.finish();
    }
    command! {
        ReplicaUpReply => replica_up_reply, "rich-replica-up-1-0", true;
        GenerationUpdate => generation_update, "rich-generation-update", true;
        AddInstance => add_instance, "rich-request", true;
        AddPrimary => add_primary, "rich-primary", true;
        AddReplica => add_replica, "rich-add-replica", true;
        RemoveReplica => remove_replica, "rich-remove-replica", true;
        RemoveInstance => remove_instance, "rich-remove-1", true;
        DeleteReplica => delete_replica, "rich-delete-replica", true;
        DoReconfiguration => do_reconfiguration, "three-do-reconfiguration", true;
        ChangeConfigurationReply => change_configuration_reply, "rich-change-configuration-reply", true;
        ReplicaEndpointUpdatedReply => replica_endpoint_updated_reply, "rich-replica-endpoint-updated-reply", false;
        ServiceTypeNotificationReply => service_type_notification_reply, "partial-service-type-notification-reply", false;
        ServiceTypeEnabledReply => service_type_enabled_reply, "rich-service-type-enabled-reply", false;
        ServiceTypeDisabledReply => service_type_disabled_reply, "rich-service-type-disabled-reply", false;
        NodeActivateRequest => node_activate, "rich-node-activate-request", false;
        NodeDeactivateRequest => node_deactivate, "rich-node-deactivate-request", false;
        NodeUpdateServiceRequest => node_update_service, "rich-node-update-service-request", false;
        NodeUpgradeRequest => node_upgrade_request, "rich-application-upgrade", false;
        CancelApplicationUpgradeRequest => cancel_application_upgrade_request, "rich-application-upgrade", false;
        NodeFabricUpgradeRequest => node_fabric_upgrade_request, "rich-fabric-upgrade", true;
        CancelFabricUpgradeRequest => cancel_fabric_upgrade_request, "rich-fabric-upgrade", true;
        PartitionNotificationReply => partition_notification_reply, "rich-partitions-reply", false;
    }
    d.finish();
}

async fn reports(f: &Fixtures, node: &Link, fm: &Link) {
    let master = node.generation().for_fm_replica;
    let mut d = Direction::new(f, node, fm, if master { FMM_ACTOR } else { FM_ACTOR }, None);
    let mut client = FmClient::new(node).unwrap();
    macro_rules! report {
        ($($action:ident => $method:ident, $body:literal, $high:literal;)*) => {$(
            d.check(stringify!($action), $body, $high, client.$method(&f.value($body))).await;
        )*};
    }
    report! {
        RemoveInstanceReply => remove_instance_reply, "rich-remove-reply", true;
        DeleteReplicaReply => delete_replica_reply, "rich-delete-replica-reply-0", true;
        GenerationUpdateReject => generation_update_reject, "high-generation-update-reject", true;
    }
    if master {
        report! { ReplicaUp => send_replica_up, "rich-replica-up-1-1", true; }
        return d.finish();
    }
    report! {
        ReplicaUp => send_replica_up, "rich-replica-up-1-0", true;
        AddInstanceReply => add_instance_reply, "rich-reply-0", true;
        AddPrimaryReply => add_primary_reply, "rich-primary-reply", true;
        AddReplicaReply => add_replica_reply, "rich-add-replica-reply-0", true;
        RemoveReplicaReply => remove_replica_reply, "rich-remove-replica-reply--2147017398", true;
        ReplicaEndpointUpdated => replica_endpoint_updated, "rich-replica-endpoint-updated", false;
        DoReconfigurationReply => do_reconfiguration_reply, "three-do-reconfiguration-reply", true;
        ChangeConfiguration => change_configuration, "rich-change-configuration", true;
        DatalossReport => data_loss_report, "rich-change-configuration", true;
        NodeActivateReply => node_activate_reply, "rich-node-activate-reply", false;
        NodeDeactivateReply => node_deactivate_reply, "rich-node-deactivate-reply", false;
        NodeUpdateServiceReply => node_update_service_reply, "rich-node-update-service-reply", false;
        ReportLoad => report_load, "rich-report-load", false;
        ServiceTypeNotification => service_type_notification, "rich-service-type-notification", false;
        ServiceTypeEnabled => service_type_enabled, "rich-service-type-enabled", false;
        ServiceTypeDisabled => service_type_disabled, "rich-service-type-disabled", false;
        NodeUpgradeReply => node_upgrade_reply, "rich-application-upgrade-reply", false;
        CancelApplicationUpgradeReply => cancel_application_upgrade_reply, "rich-application-upgrade-reply", false;
        NodeFabricUpgradeReply => node_fabric_upgrade_reply, "rich-fabric-upgrade-reply", true;
        CancelFabricUpgradeReply => cancel_fabric_upgrade_reply, "rich-fabric-upgrade-reply", true;
        PartitionNotification => partition_notification, "rich-partitions", false;
    }
    d.finish();
}

async fn peers(f: &Fixtures, sender: &Link, receiver: &Link) {
    let mut d = Direction::new(f, sender, receiver, RA_ACTOR, Some("fm-generation"));
    let mut client = PeerClient::new(sender).unwrap();
    let generation = sender.generation();
    macro_rules! peer {
        ($action:ident, $method:ident, $body:literal) => {
            d.check(
                stringify!($action),
                $body,
                true,
                client.$method(sender.remote(), &f.value($body), &generation),
            )
            .await
        };
    }
    peer!(CreateReplica, create_replica, "rich-create-replica");
    peer!(
        CreateReplicaReply,
        create_replica_reply,
        "rich-create-replica-reply-0"
    );
    peer!(Activate, activate, "three-activate");
    peer!(ActivateReply, activate_reply, "rich-activate-reply");
    peer!(Deactivate, deactivate, "three-deactivate");
    peer!(DeactivateReply, deactivate_reply, "rich-deactivate-reply");
    peer!(GetLSN, get_lsn, "rich-get-lsn");
    peer!(GetLSNReply, get_lsn_reply, "rich-get-lsn-reply");
    peer!(GetLSNReply, get_lsn_reply, "closed-get-lsn-reply");
    peer!(GetLSNReply, get_lsn_reply, "missing-get-lsn-reply");
    peer!(DoReconfiguration, continue_swap, "three-do-reconfiguration");
    d.finish();
}

async fn bootstrap(f: &Fixtures, node: &Link, fm: &Link) {
    use BootstrapMethod::*;
    let generation = node.generation();
    let (actor, header) = if generation.for_fm_replica {
        (FMM_ACTOR, Some("fmm-generation"))
    } else {
        (FM_ACTOR, Some("fm-generation"))
    };
    let up: fube_ra::protocol::NodeUp = f.value("rich-node-up");
    let ack: NodeUpAck = f.value("rich-node-up-ack");
    let inventory: fube_ra::protocol::LfumUpload = f.value("rich-lfum-upload");
    let proposal: GenerationProposalReply = f.value("rich-generation-proposal-reply-0");
    for method in [NodeUp, LfumUpload, GenerationProposal] {
        let (caller, receiver) = if method == GenerationProposal {
            (fm, node)
        } else {
            (node, fm)
        };
        let request = |dir: &Path| match method {
            NodeUp => Fixtures::frame(dir, "NodeUp", "rich-node-up", actor, true, None),
            LfumUpload => Fixtures::frame(dir, "LFUMUpload", "rich-lfum-upload", actor, true, None),
            GenerationProposal => Fixtures::frame(
                dir,
                "GenerationProposal",
                "empty-generation-proposal",
                RA_ACTOR,
                true,
                header,
            ),
        };
        let reply = |dir: &Path| match method {
            NodeUp => Fixtures::frame(dir, "NodeUpAck", "rich-node-up-ack", RS_ACTOR, true, header),
            LfumUpload => Fixtures::frame(
                dir,
                "LFUMUploadReply",
                "empty-lfum-upload-reply",
                RA_ACTOR,
                true,
                header,
            ),
            GenerationProposal => Fixtures::frame(
                dir,
                "GenerationProposalReply",
                "rich-generation-proposal-reply-0",
                FM_ACTOR,
                true,
                None,
            ),
        };

        // Native request -> typed handler -> independently verified reply.
        let message = caller.seal(request(&f.native)).unwrap();
        let mut input = Request::new(message.body().clone());
        *input.headers_mut() = message.headers().clone();
        let (response, ()) = tokio::join!(caller.session.peer.request(input, deadline()), async {
            let incoming = receiver.receive(deadline()).await.unwrap().unwrap();
            assert_eq!(incoming.bootstrap_method(), Some(method));
            let slot = incoming.reply.unwrap();
            match method {
                NodeUp => {
                    let (body, response) = slot.prepare_node_up(receiver).await.unwrap();
                    assert_eq!(body, up);
                    assert_eq!(
                        response
                            .send(ack.clone(), generation.clone())
                            .await
                            .unwrap(),
                        ReplyOutcome::HandedOff
                    );
                }
                LfumUpload => {
                    let (body, response) = slot.prepare_lfum_upload(receiver).await.unwrap();
                    assert_eq!(body, inventory);
                    assert_eq!(
                        response.send((), generation.clone()).await.unwrap(),
                        ReplyOutcome::HandedOff
                    );
                }
                GenerationProposal => {
                    let (body, response) = slot.prepare_proposal(receiver).await.unwrap();
                    assert_eq!(body, generation);
                    response.proposal(proposal.clone()).await.unwrap();
                }
            }
        });
        let response = response.unwrap();
        check_encoded(response.headers(), response.body(), &reply(&f.verified));

        // Typed client -> independently verified request -> native reply.
        tokio::join!(
            async {
                match method {
                    NodeUp => assert_eq!(
                        caller.node_up(&up).await.unwrap(),
                        (ack.clone(), generation.clone())
                    ),
                    LfumUpload => {
                        let request =
                            LfumUploadRequest::new_for(&inventory, generation.owner()).unwrap();
                        assert_eq!(
                            caller.lfum_upload(request).await.unwrap(),
                            Some(generation.clone())
                        );
                    }
                    GenerationProposal => assert_eq!(
                        caller.generation_proposal(&generation).await.unwrap(),
                        proposal
                    ),
                }
            },
            async {
                let incoming = receiver.receive(deadline()).await.unwrap().unwrap();
                check_encoded(
                    incoming.message.headers(),
                    incoming.message.body(),
                    &request(&f.verified),
                );
                incoming
                    .reply
                    .unwrap()
                    .reply(receiver.seal(reply(&f.native)).unwrap(), deadline())
                    .await
                    .unwrap();
            }
        );
    }
}

#[tokio::test]
#[ignore = "requires a verified native RA bundle; see tests/ra_protocol/README.md"]
async fn configured_links_match_native_fixtures() {
    let f = Fixtures {
        native: PathBuf::from(env::var_os("FUBE_RA_BUNDLE").unwrap()).join("native"),
        verified: PathBuf::from(env::var_os("FUBE_RA_VERIFIED").unwrap()),
    };
    for role in [Role::Node, Role::NodeToFmm] {
        let (node, fm) = f.links(role).await;
        bootstrap(&f, &node, &fm).await;
        commands(&f, &fm, &node).await;
        reports(&f, &node, &fm).await;
        node.close().await.unwrap();
        fm.close().await.unwrap();
    }
    let (sender, receiver) = f.links(Role::Peer).await;
    peers(&f, &sender, &receiver).await;
    sender.close().await.unwrap();
    receiver.close().await.unwrap();
}
