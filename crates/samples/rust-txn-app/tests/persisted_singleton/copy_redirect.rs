use super::*;
use interrupted::{receive_inventory, send_inventory};

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Cut {
    BeforeReply,
    AfterRedirect,
}

#[tokio::test]
async fn sender_node_lost_after_partial_copy_redirect() {
    lose_primary(
        Stop::MidPartialCopy,
        RecoveryOrder::LoseRedirect(Cut::AfterRedirect),
    )
    .await;
}

#[tokio::test]
async fn sender_node_lost_after_full_copy_redirect() {
    lose_primary(
        Stop::MidFullCopy,
        RecoveryOrder::LoseRedirect(Cut::AfterRedirect),
    )
    .await;
}

#[tokio::test]
async fn candidate_node_lost_before_partial_copy_redirect() {
    lose_primary(
        Stop::MidPartialCopy,
        RecoveryOrder::LoseRedirect(Cut::BeforeReply),
    )
    .await;
}

#[tokio::test]
async fn candidate_node_lost_before_full_copy_redirect() {
    lose_primary(
        Stop::MidFullCopy,
        RecoveryOrder::LoseRedirect(Cut::BeforeReply),
    )
    .await;
}

async fn next(node: &mut Node) -> ra::Effect {
    let until = Instant::now() + WAIT;
    loop {
        let mut effects = drive(node);
        if let Some(effect) = effects.pop() {
            assert!(effects.is_empty());
            return effect;
        }
        assert!(Instant::now() < until, "{:?}", node.activation().logs());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

pub(super) async fn sender(
    root: &Path,
    start: PersistedStartup,
    id: ra::EntityId,
    fm: ra::FmSession,
) {
    publish(root, "candidate-retired", vec![]);
    let mut header = GenerationHeader {
        number: fm.generation,
        for_fm_replica: false,
    };
    let commit = serde_json::from_slice(&read(root, "commit").await).unwrap();
    read(root, "resume").await;
    let (mut node, _) = reopen(start, root, id, &header, commit).await;
    assert!(node.pending_copy_election_report().is_err());
    header.number.generation += 1;
    let local = upload_pair_inventory(&mut node, id, &header).await;
    send_inventory(root, "candidate-report", &local, &header);
    let remote = receive_inventory(root, "former-report", &header).await;
    let peer = &remote.units.0[0].replicas.0[0].description.node;
    node.bind_persisted_recovery_peer(peer, &remote).unwrap();
    let retry = from_slice(&read(root, "retry").await).unwrap();
    node.reconfigure_from_fm(retry, &fm.source, &header)
        .unwrap();
    assert!(matches!(
        next(&mut node).await,
        ra::Effect::QueryReplicaStatus { .. }
    ));
    let ra::Effect::PeerGetLsn { target, body } = next(&mut node).await else {
        panic!("missing progress query");
    };
    assert_eq!(&target, peer);
    assert!(node.redirected_secondary_report().is_err());
    let report = node.pending_copy_election_report().unwrap();
    publish(root, "query-watch", serde_json::to_vec(&report).unwrap());
    publish(root, "query", to_vec(&body).unwrap());
    let answer = from_slice(&read(root, "answer").await).unwrap();
    node.get_lsn_reply_from_peer(answer, peer, &header).unwrap();
    let ra::Effect::ChangeConfiguration(change) = next(&mut node).await else {
        panic!("expected redirect");
    };
    assert!(node.persisted_node_report().is_err());
    assert!(node.pending_copy_election_report().is_err());
    let report = node.redirected_secondary_report().unwrap();
    publish(root, "redirect-watch", serde_json::to_vec(&report).unwrap());
    publish(root, "change", to_vec(&change).unwrap());
    tokio::time::sleep(WAIT).await;
    panic!("redirect sender was not terminated");
}

pub(super) struct Redirect {
    cut: Cut,
    previous: NodeInstance,
    query: GetLsn,
    answer: Box<GetLsnReply>,
}

pub(super) async fn interrupt(
    p: &mut Node,
    child: &mut OwnedApp,
    root: &Path,
    id: ra::EntityId,
    header: &mut GenerationHeader,
    cut: Cut,
) -> ((PersistedStartup, Store), Redirect) {
    publish(root, "resume", vec![]);
    header.number.generation += 1;
    let local = upload_pair_inventory(p, id, header).await;
    send_inventory(root, "former-report", &local, header);
    let remote = receive_inventory(root, "candidate-report", header).await;
    let b = &remote.units.0[0];
    let previous = b.replicas.0[0].description.node.clone();
    p.bind_persisted_recovery_peer(&previous, &remote).unwrap();
    let retry = retry_intent(&local.units.0[0], b);
    publish(root, "retry", to_vec(&retry).unwrap());
    let query: GetLsn = from_slice(&read(root, "query").await).unwrap();
    p.get_lsn_from_peer(query.clone(), &previous, header)
        .unwrap();
    assert!(matches!(
        next(p).await,
        ra::Effect::QueryReplicaStatus { .. }
    ));
    let ra::Effect::PeerGetLsnReply {
        target,
        body: answer,
    } = next(p).await
    else {
        panic!("missing former Primary progress");
    };
    assert_eq!(target, previous);
    let mut down = binding();
    down.local.instance += 2;
    down.fm.generation = header.number.clone();
    assert_eq!(down.local, previous);
    let observe = |bytes: &[u8]| {
        let mut opts = options(root);
        opts.node.as_mut().unwrap().instance = previous.instance;
        let report = serde_json::from_slice(bytes).unwrap();
        PersistedNodeWatch::observe(opts, child.status(), down.clone(), report).unwrap()
    };
    let mut watch = observe(&read(root, "query-watch").await);
    assert_eq!(watch.ready().unit, query.unit);
    assert_eq!(
        watch.ready().replica.current_role,
        NativeReplicaRole::Primary
    );
    let mut stale = None;
    if cut == Cut::AfterRedirect {
        publish(root, "answer", to_vec(&answer).unwrap());
        let change: Configuration = from_slice(&read(root, "change").await).unwrap();
        assert_eq!(change.unit, query.unit);
        assert_eq!(change.replicas.0[0].last_lsn, -1);
        assert_eq!(change.replicas.0[1].current_role, NativeReplicaRole::None);
        assert_eq!(
            change.replicas.0[1].last_lsn,
            answer.replica.replica.last_lsn
        );
        stale = Some(watch);
        watch = observe(&read(root, "redirect-watch").await);
        assert_eq!(watch.ready().unit, change.unit);
        assert_eq!(
            watch.ready().replica.current_role,
            NativeReplicaRole::Secondary
        );
    }
    child.cleanup().unwrap();
    assert!(matches!(
        try_fenced(root, child, &mut watch, &down).await,
        Err(Error::Unsupported)
    ));
    header.number.generation += 1;
    down.fm.generation = header.number.clone();
    if let Some(mut stale) = stale {
        assert!(matches!(
            try_fenced(root, child, &mut stale, &down).await,
            Err(Error::Ra(ra::Failure::Admission(
                "persisted predecessor mismatch"
            )))
        ));
    }
    let start = fenced(root, child, &mut watch, &down).await;
    (
        start,
        Redirect {
            cut,
            previous,
            query,
            answer,
        },
    )
}

impl Redirect {
    pub(super) async fn rebind(
        self,
        p: &mut Node,
        s: &mut Node,
        header: &GenerationHeader,
        commit: i64,
    ) -> DoReconfiguration {
        let id = self.query.unit.id.guid.0;
        let a = upload_pair_inventory(p, id, header).await;
        let b = upload_pair_inventory(s, id, header).await;
        let primary = &a.units.0[0].replicas.0[0].description;
        let pending = self.cut == Cut::BeforeReply;
        let secondary = &b.units.0[0].replicas.0[usize::from(!pending)].description;
        assert_eq!(a.units.0[0].unit, self.query.unit);
        assert_eq!(b.units.0[0].unit, self.query.unit);
        assert_eq!(primary, &p.snapshot(id).committed.unwrap().body.replica);
        assert_eq!(primary.node, self.answer.replica.replica.node);
        assert_eq!(primary.instance, self.answer.replica.replica.instance);
        let old = &self.previous;
        type Bind =
            fn(&mut Node, &NodeInstance, &NodeInstance, &ra::LfumInventory) -> Result<(), Error>;
        let (bind, wrong_cut): (Bind, Bind) = if pending {
            (
                Node::bind_persisted_copy_retry,
                Node::bind_persisted_redirect,
            )
        } else {
            (
                Node::bind_persisted_redirect,
                Node::bind_persisted_copy_retry,
            )
        };
        assert!(wrong_cut(p, old, &secondary.node, &b).is_err());
        assert!(wrong_cut(s, old, &primary.node, &a).is_err());
        assert!(bind(p, &secondary.node, &secondary.node, &b).is_err());
        let mut wrong = b.clone();
        wrong.upload = 0;
        assert!(bind(p, old, &secondary.node, &wrong).is_err());
        let mut wrong = a.clone();
        wrong.units.0[0].replicas.0[1].description.instance -= 1;
        assert!(bind(s, old, &primary.node, &wrong).is_err());
        for change in [
            |u: &mut FailoverUnitInfo| u.unit.previous = Epoch::default(),
            |u: &mut FailoverUnitInfo| u.replicas.0[0].description.instance += 1,
            |u: &mut FailoverUnitInfo| u.replicas.0[1].description.instance += 1,
            |u: &mut FailoverUnitInfo| {
                u.replicas.0[1].description.current_role = NativeReplicaRole::Primary
            },
        ] {
            let mut wrong = b.clone();
            change(&mut wrong.units.0[0]);
            assert!(bind(p, old, &secondary.node, &wrong).is_err());
        }
        bind(p, old, &secondary.node, &b).unwrap();
        bind(s, old, &primary.node, &a).unwrap();
        assert!(drive(p).is_empty() && drive(s).is_empty());
        assert!(p
            .get_lsn_from_peer(self.query.clone(), old, header)
            .is_err());
        assert!(p
            .get_lsn_from_peer(self.query.clone(), &secondary.node, header)
            .is_err());
        assert!(s
            .get_lsn_reply_from_peer(*self.answer.clone(), &primary.node, header)
            .is_err());
        let mut intent = DoReconfiguration::default();
        let config = &mut intent.configuration;
        config.unit = self.query.unit;
        config.unit.current.configuration += 0x1_0000_0001;
        config.service = self.query.service;
        config.replicas.0 = vec![self.answer.replica.replica, secondary.clone()];
        for r in &mut config.replicas.0 {
            r.state = NativeReplicaState::InBuild;
            r.replication_endpoint.clear();
        }
        if pending {
            // A's withheld E2 answer is not a redirect. FM must retry B.
            config.replicas.0[1].current_role = NativeReplicaRole::Secondary;
            assert!(p
                .reconfigure_from_fm(intent.clone(), &a.source, header)
                .is_err());
            let retry = retry_intent(&a.units.0[0], &b.units.0[0]);
            let mut stale = retry.clone();
            stale.configuration.unit = b.units.0[0].unit.clone();
            assert!(s.reconfigure_from_fm(stale, &a.source, header).is_err());
            let (_, _, Decision::Redirect(fresh)) =
                progress(s, p, &retry, header, commit, Progress::PreviousPrimary).await
            else {
                panic!("expected a new redirect");
            };
            assert_eq!(fresh.replica.unit, retry.configuration.unit);
            intent.configuration.unit.current.configuration += 0x1_0000_0001;
            let chosen = &mut intent.configuration.replicas.0[0];
            chosen.first_lsn = fresh.replica.replica.first_lsn;
            chosen.last_lsn = fresh.replica.replica.last_lsn;
        }
        let mut stale = intent.clone();
        stale.configuration.unit = a.units.0[0].unit.clone();
        assert!(p.reconfigure_from_fm(stale, &a.source, header).is_err());
        let mut wrong = intent.clone();
        wrong.configuration.replicas.0[0].last_lsn += 1;
        assert!(p.reconfigure_from_fm(wrong, &a.source, header).is_err());
        intent
    }
}
