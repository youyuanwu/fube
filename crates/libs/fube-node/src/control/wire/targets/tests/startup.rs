use super::*;
use fube_ra::{
    entity::{
        Admission, CloseMode, Command, Executor, NodeProperty, ReplicaUploadStatus, Settings,
    },
    protocol::{AddInstance, NativeReplicaState, NodeDescription, RemoveInstance},
};
use fube_ra_store::Store;

mod managers;
mod operations;

const WAIT: Duration = Duration::from_secs(3);

async fn executor() -> (Executor, Arc<Store>) {
    let store = Arc::new(Store::memory(Default::default()).await.unwrap());
    let executor = Executor::new(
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
    )
    .unwrap();
    (executor, store)
}

async fn closed(executor: &Executor, id: u8, deleted: bool) {
    closed_unit(executor, id, [id; 16], deleted).await;
}

async fn closed_unit(executor: &Executor, id: u8, unit: [u8; 16], deleted: bool) {
    let mut body = AddInstance::default();
    body.unit.id.guid.0 = unit;
    body.unit.consistency.id = body.unit.id.clone();
    body.unit.current.configuration = 5;
    body.unit.current.data_loss = 1;
    body.replica.node = node(1, 10);
    body.replica.id = i64::from(id);
    body.replica.instance = 50;
    body.replica.state = NativeReplicaState::InBuild;
    body.replica.version = Default::default();
    body.service.name = "fabric:/app/stateless".into();
    body.service.service_type.name = "Type".into();
    let unit = body.unit.id.clone();
    let cmd = if deleted {
        Command::Remove {
            body: Box::new(RemoveInstance::new(body, false)),
            source: node(9, 90),
            generation: generation(),
        }
    } else {
        Command::Add {
            body: Box::new(body),
            source: node(9, 90),
            generation: generation(),
        }
    };
    executor.submit(cmd).unwrap().wait(WAIT).await.unwrap();
    if !deleted {
        executor
            .submit(Command::CloseLocal {
                unit,
                mode: CloseMode::ForceAbort,
            })
            .unwrap()
            .wait(WAIT)
            .await
            .unwrap();
    }
    executor.take_effects();
}

async fn register(fm: &Link, any: bool) {
    let mut incoming = fm.receive_checked(deadline()).await.unwrap().unwrap();
    incoming
        .reply
        .take()
        .unwrap()
        .node_up(fm, |body| {
            assert_eq!(body.any_replica_found, any);
            assert!(body.packages.0.is_empty());
            Ok((
                NodeUpAck::fresh_activated(body.node.version, 12).unwrap(),
                generation(),
            ))
        })
        .await
        .unwrap();
}

async fn report(fm: &Link) -> ReplicaUp {
    let incoming = fm.receive_checked(deadline()).await.unwrap().unwrap();
    let FmReport::ReplicaUp(payload) = incoming.fm_report(fm).unwrap() else {
        panic!("expected initial ReplicaUp");
    };
    payload.into_parts().unwrap().0
}

async fn reply(fm: &Link, report: &ReplicaUp, header: &GenerationHeader) {
    NodeClient::new(fm)
        .unwrap()
        .send(NodeRequest::replica_up_reply(report, header).unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn exclusive_bootstrap_rejects_other_owners_before_sending_and_retires_on_timeout() {
    let (mut ra, store) = executor().await;
    let fm = node(9, 90);
    let mut local = targets(node(1, 10), fm.clone(), Role::Node);
    let mut remote = targets(fm.clone(), node(1, 10), Role::Fm);
    let (client, server) = establish(&mut local, &mut remote).await;
    let other = ra.clone();
    assert!(local
        .bootstrap_ra(&fm, &mut ra, NodeDescription::default(), deadline())
        .await
        .unwrap_err()
        .contains("exclusive"));
    drop(other);
    assert!(ra
        .initial_discovery(&node(1, 11), &fm, &generation(), NodeDescription::default())
        .is_err());
    assert!(ra
        .initial_discovery(
            &node(1, 10),
            &node(9, 91),
            &generation(),
            NodeDescription::default()
        )
        .is_err());
    assert!(client.is_live());
    assert!(server
        .receive(Instant::now() + Duration::from_millis(5))
        .await
        .unwrap()
        .is_none());
    let until = Instant::now() + Duration::from_millis(100);
    let (result, request) = tokio::join!(
        local.bootstrap_ra(&fm, &mut ra, NodeDescription::default(), until),
        server.receive(deadline()),
    );
    assert_eq!(request.unwrap().unwrap().action().unwrap(), "NodeUp");
    assert!(result.is_err());
    assert!(!client.is_live());
    assert_eq!(
        ra.replica_upload_status(),
        ReplicaUploadStatus::AwaitingNodeUpAck
    );
    client.close().await.unwrap();
    server.close().await.unwrap();
    ra.close(WAIT).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn closed_inventory_retries_only_the_unacknowledged_replica_and_sends_delete_result() {
    let (mut ra, store) = executor().await;
    closed(&ra, 1, false).await;
    closed(&ra, 2, false).await;
    closed(&ra, 3, true).await;
    ra.config()
        .set_node(NodeProperty::FmMessageRetryIntervalTicks, 1_000_000);
    let fm = node(9, 90);
    let mut local = targets(node(1, 10), fm.clone(), Role::Node);
    let mut remote = targets(fm.clone(), node(1, 10), Role::Fm);
    let (client, server) = establish(&mut local, &mut remote).await;
    let (result, ()) = tokio::join!(
        local.bootstrap_ra(&fm, &mut ra, NodeDescription::default(), deadline()),
        async {
            register(&server, true).await;
            let mut first = report(&server).await;
            assert!(first.last && first.replicas.0.is_empty());
            assert_eq!(first.dropped.0.len(), 2);
            let missing = first.dropped.0.pop().unwrap();
            first.replicas = std::mem::take(&mut first.dropped);
            reply(&server, &first, &generation()).await;
            let incoming = server.receive_checked(deadline()).await.unwrap().unwrap();
            assert_eq!(incoming.action().unwrap(), "RemoveInstanceReply");
            let retry = report(&server).await;
            assert!(retry.last);
            assert_eq!(retry.dropped.0, [missing]);
            reply(&server, &retry, &generation()).await;
        }
    );
    assert_eq!(result.unwrap().0.activation_sequence, 12);
    assert_eq!(ra.replica_upload_status(), ReplicaUploadStatus::Complete);
    assert!(ra.take_effects().is_empty());
    assert!(client.is_live());
    for id in 1..=3 {
        assert!(ra.snapshot([id; 16]).committed.unwrap().local_deleted);
    }
    client.close().await.unwrap();
    server.close().await.unwrap();
    ra.close(WAIT).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn deleted_only_inventory_is_present_but_retries_an_empty_final() {
    let (mut ra, store) = executor().await;
    closed(&ra, 1, true).await;
    ra.config()
        .set_node(NodeProperty::LastReplicaUpTimerIntervalTicks, 250_000);
    let fm = node(9, 90);
    let mut local = targets(node(1, 10), fm.clone(), Role::Node);
    let mut remote = targets(fm.clone(), node(1, 10), Role::Fm);
    let (server, client) = establish(&mut remote, &mut local).await;
    let (result, ()) = tokio::join!(
        local.bootstrap_ra(&fm, &mut ra, NodeDescription::default(), deadline()),
        async {
            register(&server, true).await;
            let first = report(&server).await;
            assert_eq!(
                first,
                ReplicaUp {
                    last: true,
                    ..ReplicaUp::default()
                }
            );
            assert_eq!(report(&server).await, first);
            reply(&server, &first, &generation()).await;
        }
    );
    result.unwrap();
    assert_eq!(ra.replica_upload_status(), ReplicaUploadStatus::Complete);
    client.close().await.unwrap();
    server.close().await.unwrap();
    ra.close(WAIT).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn cancelled_or_foreign_final_reply_retires_the_session_without_completion() {
    for cancel in [false, true] {
        let (mut ra, store) = executor().await;
        let fm = node(9, 90);
        let mut local = targets(node(1, 10), fm.clone(), Role::Node);
        let mut remote = targets(fm.clone(), node(1, 10), Role::Fm);
        let (client, server) = establish(&mut local, &mut remote).await;
        {
            let bootstrap =
                local.bootstrap_ra(&fm, &mut ra, NodeDescription::default(), deadline());
            tokio::pin!(bootstrap);
            tokio::select! {
                result = &mut bootstrap => panic!("unexpected completion: {result:?}"),
                first = async { register(&server, false).await; report(&server).await } => {
                    if !cancel {
                        let mut wrong = generation();
                        wrong.number.generation += 1;
                        reply(&server, &first, &wrong).await;
                        assert!(bootstrap.await.unwrap_err().contains("foreign"));
                    }
                }
            }
        }
        assert!(!client.is_live());
        assert_eq!(
            ra.replica_upload_status(),
            ReplicaUploadStatus::Pending { replicas: 0 }
        );
        client.close().await.unwrap();
        server.close().await.unwrap();
        ra.close(WAIT).await.unwrap();
        store.close().await.unwrap();
    }
}
