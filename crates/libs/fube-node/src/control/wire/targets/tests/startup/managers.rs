use super::*;
use crate::control::{
    ingress::{Admission as Intake, Ingress},
    LfumUploadState,
};
use fube_ra::{
    entity::FmSession,
    protocol::{
        lfum_upload_reply_message, GenerationUpdate, Owner, ServiceTypeUpdateReply,
        UpgradeDescription, FMM_ACTOR, FM_ACTOR,
    },
};

const SERVICE: [u8; 16] = 1u128.to_be_bytes();

fn header(owner: Owner, number: i64) -> GenerationHeader {
    let mut header = generation();
    header.for_fm_replica = owner == Owner::Fmm;
    header.number.generation = number;
    header
}

async fn dual() -> (Executor, Arc<Store>) {
    let store = Arc::new(Store::memory(Default::default()).await.unwrap());
    let ra = Executor::new_with_fmm_session(
        store.clone(),
        Admission {
            local_node: node(1, 10),
            fm_source: node(9, 90),
            generation: generation().number,
            owner_ready: true,
            node_open: true,
            node_activated: true,
            fabric_upgrading: false,
        },
        Settings::default(),
        FmSession {
            source: node(9, 90),
            generation: generation().number,
        },
    )
    .unwrap();
    (ra, store)
}

async fn connect_owner(owner: Owner) -> (Targets, Link, Link) {
    let (client, server) = match owner {
        Owner::Fm => (Role::Node, Role::Fm),
        Owner::Fmm => (Role::NodeToFmm, Role::Fmm),
    };
    let routes = |local, remote, role| {
        Targets::new(
            local,
            vec![Target::new(remote, role, None, header(owner, 7)).unwrap()],
        )
        .unwrap()
    };
    let mut local = routes(node(1, 10), node(9, 90), client);
    let mut remote = routes(node(9, 90), node(1, 10), server);
    let (left, right) = establish(&mut local, &mut remote).await;
    (local, left, right)
}

async fn bootstrap(ra: &mut Executor, routes: &mut Targets, server: &Link, owner: Owner) {
    let actor = if owner == Owner::Fm {
        FM_ACTOR
    } else {
        FMM_ACTOR
    };
    let manager = node(9, 90);
    let (result, ()) = tokio::join!(
        routes.bootstrap_ra(&manager, ra, NodeDescription::default(), deadline()),
        async {
            let mut up = server.receive(deadline()).await.unwrap().unwrap();
            assert_eq!(up.message.headers().effective().actor.get(), actor);
            up.reply
                .take()
                .unwrap()
                .node_up(server, |body| {
                    assert!(body.any_replica_found);
                    Ok((NodeUpAck::default(), header(owner, 7)))
                })
                .await
                .unwrap();
            let incoming = server.receive(deadline()).await.unwrap().unwrap();
            let FmReport::ReplicaUp(payload) = incoming.fm_report(server).unwrap() else {
                panic!("expected ReplicaUp")
            };
            let (mut report, target) = payload.into_parts().unwrap();
            assert_eq!(target, owner);
            assert!(report.last && report.from_fmm == (owner == Owner::Fmm));
            assert_eq!(report.dropped.0.len(), 1);
            assert_eq!(
                report.dropped.0[0].unit.id.guid.0,
                if owner == Owner::Fm { [2; 16] } else { SERVICE }
            );
            report.replicas = std::mem::take(&mut report.dropped);
            reply(server, &report, &header(owner, 7)).await;
            let removed = server.receive(deadline()).await.unwrap().unwrap();
            assert_eq!(removed.action().unwrap(), "RemoveInstanceReply");
            assert_eq!(removed.message.headers().effective().actor.get(), actor);
        }
    );
    assert_eq!(result.unwrap().1, header(owner, 7));
    assert_eq!(
        ra.replica_upload_status_for(owner),
        ReplicaUploadStatus::Complete
    );
}

async fn negotiate(ra: &Executor, client: &Link, server: &Link, owner: Owner) {
    let next = header(owner, 8);
    let (response, ()) = tokio::join!(server.generation_proposal(&next), async {
        let mut incoming = client.receive(deadline()).await.unwrap().unwrap();
        assert!(matches!(
            Ingress::generation_ra(ra, client, &mut incoming)
                .await
                .unwrap(),
            Some(Intake::Submitted(None))
        ));
    });
    assert_eq!(response.unwrap().current, next.number);
    let mut sender = NodeClient::new(server).unwrap();
    if owner == Owner::Fmm {
        sender.fmm_generation_update(&next).await.unwrap();
    } else {
        sender
            .send(NodeRequest::generation_update(&GenerationUpdate::default(), &next).unwrap())
            .await
            .unwrap();
    }
    let mut incoming = client.receive(deadline()).await.unwrap().unwrap();
    assert_eq!(incoming.message.body().is_empty(), owner == Owner::Fmm);
    timeout_at(deadline(), async {
        while matches!(
            Ingress::generation_ra(ra, client, &mut incoming)
                .await
                .unwrap(),
            Some(Intake::Retained)
        ) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(client.generation(), next);
}

#[tokio::test]
async fn colocated_managers_keep_registration_generation_and_lfum_replies_separate() {
    let (mut ra, store) = dual().await;
    closed(&ra, 2, false).await;
    closed_unit(&ra, 1, SERVICE, false).await;
    let (mut ordinary, client, fm) = connect_owner(Owner::Fm).await;
    let (mut master, master_client, fmm) = connect_owner(Owner::Fmm).await;
    bootstrap(&mut ra, &mut master, &fmm, Owner::Fmm).await;
    assert_eq!(
        ra.replica_upload_status(),
        ReplicaUploadStatus::AwaitingNodeUpAck
    );
    assert!(!ra.snapshot([2; 16]).committed.unwrap().local_deleted);
    bootstrap(&mut ra, &mut ordinary, &fm, Owner::Fm).await;
    negotiate(&ra, &client, &fm, Owner::Fm).await;
    assert_eq!(
        ra.fmm_generation_state().unwrap().receive,
        generation().number
    );
    negotiate(&ra, &master_client, &fmm, Owner::Fmm).await;
    assert_eq!(ra.pending_lfum_uploads(), 2);

    let mut uploads = LfumUploadState::default();
    let description = NodeDescription::default();
    for link in [&client, &master_client] {
        let owner = link.manager_owner().unwrap();
        timeout_at(deadline(), async {
            while ra.lfum_inventory_for(owner).unwrap().is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        uploads
            .advance_ra(&ra, &description, link, Instant::now())
            .unwrap();
    }
    let mut held = tokio::select! {
        done = uploads.receive() => panic!("premature completion: {done:?}"),
        request = fm.receive(deadline()) => request.unwrap().unwrap(),
    };
    assert_eq!(held.message.headers().effective().actor.get(), FM_ACTOR);
    let (done, ()) = tokio::join!(uploads.receive(), async {
        let mut incoming = fmm.receive(deadline()).await.unwrap().unwrap();
        assert_eq!(
            incoming.message.headers().effective().actor.get(),
            FMM_ACTOR
        );
        incoming
            .reply
            .take()
            .unwrap()
            .lfum_upload(&fmm, |body| {
                assert!(body.any_replica_found && body.units.0.is_empty());
                Ok(header(Owner::Fmm, 8))
            })
            .await
            .unwrap();
    });
    uploads.complete_ra(&ra, done, Instant::now()).unwrap();
    assert_eq!(
        ra.fmm_generation_state().unwrap().send,
        header(Owner::Fmm, 8).number
    );
    assert_eq!(ra.generation_state().send, generation().number);
    assert_eq!(ra.pending_lfum_uploads(), 1);
    held.reply
        .take()
        .unwrap()
        .lfum_upload(&fm, |_| Ok(header(Owner::Fm, 8)))
        .await
        .unwrap();
    let done = uploads.receive().await;
    uploads.complete_ra(&ra, done, Instant::now()).unwrap();
    assert_eq!(ra.generation_state().send, header(Owner::Fm, 8).number);
    assert_eq!(ra.pending_lfum_uploads(), 0);
    for link in [client, master_client, fm, fmm] {
        link.close().await.unwrap();
    }
    ra.close(WAIT).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn foreign_lfum_reply_keeps_the_frozen_retry_on_the_master_link() {
    let (ra, store) = dual().await;
    let (_, client, fm) = connect_owner(Owner::Fm).await;
    let (_, master, fmm) = connect_owner(Owner::Fmm).await;
    negotiate(&ra, &master, &fmm, Owner::Fmm).await;
    let mut uploads = LfumUploadState::default();
    let mut description = NodeDescription {
        name: "original".into(),
        ..NodeDescription::default()
    };
    uploads
        .advance_ra(&ra, &description, &master, Instant::now())
        .unwrap();
    let (done, ()) = tokio::join!(uploads.receive(), async {
        let mut request = fmm.receive(deadline()).await.unwrap().unwrap();
        let wrong = lfum_upload_reply_message(&header(Owner::Fm, 8)).unwrap();
        request
            .reply
            .take()
            .unwrap()
            .reply(fmm.seal(wrong).unwrap(), deadline())
            .await
            .unwrap();
    });
    let id = done.0;
    assert!(uploads.complete_ra(&ra, done, Instant::now()).is_err());
    assert!(ra.fmm_generation_state().unwrap().upload_pending);
    let retry_at = uploads.retry_at(id).unwrap();
    description.name = "changed".into();
    let (other, other_store) = dual().await;
    assert!(uploads
        .advance_ra(&other, &description, &master, retry_at)
        .is_err());
    other.close(WAIT).await.unwrap();
    other_store.close().await.unwrap();
    uploads
        .advance_ra(&ra, &description, &client, retry_at)
        .unwrap();
    assert!(!uploads.is_in_flight());
    uploads
        .advance_ra(&ra, &description, &master, retry_at)
        .unwrap();
    let (done, ()) = tokio::join!(uploads.receive(), async {
        let mut request = fmm.receive(deadline()).await.unwrap().unwrap();
        request
            .reply
            .take()
            .unwrap()
            .lfum_upload(&fmm, |body| {
                assert_eq!(body.node.name, "original");
                Ok(header(Owner::Fmm, 8))
            })
            .await
            .unwrap();
    });
    assert_eq!(done.0, id);
    uploads.complete_ra(&ra, done, Instant::now()).unwrap();
    assert!(!uploads.is_pending());
    assert_eq!(ra.generation_state().send, generation().number);
    assert_eq!(
        ra.fmm_generation_state().unwrap().send,
        header(Owner::Fmm, 8).number
    );
    for link in [client, master, fm, fmm] {
        link.close().await.unwrap();
    }
    ra.close(WAIT).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn master_rejects_wrong_proposals_without_permitting_ordinary_control() {
    let (ra, store) = dual().await;
    let (_, client, server) = connect_owner(Owner::Fmm).await;
    let mut sender = NodeClient::new(&server).unwrap();
    let next = header(Owner::Fmm, 8);
    assert!(sender
        .send(NodeRequest::generation_update(&GenerationUpdate::default(), &generation()).unwrap())
        .await
        .is_err());
    assert!(sender
        .send(NodeRequest::add_instance(&AddInstance::default(), &next).unwrap())
        .await
        .is_err());
    assert!(sender
        .send(
            NodeRequest::cancel_application_upgrade_request(&UpgradeDescription::default(), &next)
                .unwrap()
        )
        .await
        .is_err());
    assert!(sender
        .send(
            NodeRequest::partition_notification_reply(
                &ServiceTypeUpdateReply { sequence: 1 },
                &next
            )
            .unwrap()
        )
        .await
        .is_err());
    sender.service_busy(&client.generation()).await.unwrap();
    let busy = client.receive(deadline()).await.unwrap().unwrap();
    assert!(busy.reply.is_none());
    assert_eq!(
        fube_ra::protocol::decode_service_busy(&busy.message).unwrap(),
        client.generation()
    );
    assert!(client.replica_up(&ReplicaUp::default()).await.is_err());
    client.advance_generation(&header(Owner::Fm, 12));
    assert_eq!(client.generation(), header(Owner::Fmm, 7));
    sender.fmm_generation_update(&next).await.unwrap();
    let mut update = client.receive(deadline()).await.unwrap().unwrap();
    Ingress::generation_ra(&ra, &client, &mut update)
        .await
        .unwrap();
    let reject = server.receive(deadline()).await.unwrap().unwrap();
    let FmReport::GenerationUpdateReject(payload) = reject.fm_report(&server).unwrap() else {
        panic!("expected generation rejection")
    };
    assert_eq!(
        payload.into_parts().unwrap(),
        (generation().number, Owner::Fmm)
    );
    assert_eq!(ra.pending_lfum_uploads(), 0);
    client.close().await.unwrap();
    server.close().await.unwrap();
    ra.close(WAIT).await.unwrap();
    store.close().await.unwrap();
}
