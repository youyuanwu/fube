use super::*;
use interrupted::{receive_inventory, send_inventory};

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Bindings {
    Neither,
    CandidateOnly,
    FormerOnly,
    Both,
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Cut {
    BeforeUploadAck,
    BeforeRetryIssue(Bindings),
    BeforeRetryCommit,
    AfterRetryCommit,
    CandidateStatus,
    BeforeQuery,
    BeforeStatus,
    BeforeReply,
    AfterRedirect,
}

impl Cut {
    fn unissued(self) -> bool {
        matches!(self, Self::BeforeUploadAck | Self::BeforeRetryIssue(_))
    }

    fn candidate_unbound(self) -> bool {
        matches!(
            self,
            Self::BeforeUploadAck
                | Self::BeforeRetryIssue(Bindings::Neither | Bindings::FormerOnly)
        )
    }

    fn early_watch(self) -> bool {
        self.unissued() || self.tracked_retry()
    }

    fn tracked_retry(self) -> bool {
        matches!(self, Self::BeforeRetryCommit | Self::AfterRetryCommit)
    }

    fn missed_query(self) -> bool {
        self.early_watch() || matches!(self, Self::CandidateStatus | Self::BeforeQuery)
    }
}

#[tokio::test]
async fn candidate_lost_before_partial_copy_upload_ack() {
    lose_primary(
        Stop::MidPartialCopy,
        RecoveryOrder::LoseRedirect(Cut::BeforeUploadAck),
    )
    .await;
}

#[tokio::test]
async fn candidate_lost_before_full_copy_upload_ack() {
    lose_primary(
        Stop::MidFullCopy,
        RecoveryOrder::LoseRedirect(Cut::BeforeUploadAck),
    )
    .await;
}

async fn before_issue(copy: Stop, bindings: Bindings) {
    lose_primary(
        copy,
        RecoveryOrder::LoseRedirect(Cut::BeforeRetryIssue(bindings)),
    )
    .await;
}

#[tokio::test]
async fn candidate_lost_before_partial_copy_peer_binding() {
    before_issue(Stop::MidPartialCopy, Bindings::Neither).await;
}

#[tokio::test]
async fn candidate_lost_before_full_copy_peer_binding() {
    before_issue(Stop::MidFullCopy, Bindings::Neither).await;
}

#[tokio::test]
async fn candidate_lost_after_candidate_only_peer_binding() {
    before_issue(Stop::MidPartialCopy, Bindings::CandidateOnly).await;
}

#[tokio::test]
async fn candidate_lost_after_former_primary_only_peer_binding() {
    before_issue(Stop::MidFullCopy, Bindings::FormerOnly).await;
}

#[tokio::test]
async fn candidate_node_lost_before_partial_copy_retry_issue() {
    before_issue(Stop::MidPartialCopy, Bindings::Both).await;
}

#[tokio::test]
async fn candidate_node_lost_before_full_copy_retry_issue() {
    before_issue(Stop::MidFullCopy, Bindings::Both).await;
}

#[tokio::test]
async fn candidate_node_lost_before_partial_copy_retry_commit() {
    lose_primary(
        Stop::MidPartialCopy,
        RecoveryOrder::LoseRedirect(Cut::BeforeRetryCommit),
    )
    .await;
}

#[tokio::test]
async fn candidate_node_lost_before_full_copy_retry_commit() {
    lose_primary(
        Stop::MidFullCopy,
        RecoveryOrder::LoseRedirect(Cut::BeforeRetryCommit),
    )
    .await;
}

#[tokio::test]
async fn tracked_full_copy_retry_commit_survives_lost_observation() {
    lose_primary(
        Stop::MidFullCopy,
        RecoveryOrder::LoseRedirect(Cut::AfterRetryCommit),
    )
    .await;
}

#[tokio::test]
async fn candidate_node_lost_during_partial_copy_local_status() {
    lose_primary(
        Stop::MidPartialCopy,
        RecoveryOrder::LoseRedirect(Cut::CandidateStatus),
    )
    .await;
}

#[tokio::test]
async fn candidate_node_lost_during_full_copy_local_status() {
    lose_primary(
        Stop::MidFullCopy,
        RecoveryOrder::LoseRedirect(Cut::CandidateStatus),
    )
    .await;
}

#[tokio::test]
async fn candidate_node_lost_before_partial_copy_query_delivery() {
    lose_primary(
        Stop::MidPartialCopy,
        RecoveryOrder::LoseRedirect(Cut::BeforeQuery),
    )
    .await;
}

#[tokio::test]
async fn candidate_node_lost_before_full_copy_query_delivery() {
    lose_primary(
        Stop::MidFullCopy,
        RecoveryOrder::LoseRedirect(Cut::BeforeQuery),
    )
    .await;
}

#[tokio::test]
async fn candidate_node_lost_during_partial_copy_peer_status() {
    lose_primary(
        Stop::MidPartialCopy,
        RecoveryOrder::LoseRedirect(Cut::BeforeStatus),
    )
    .await;
}

#[tokio::test]
async fn candidate_node_lost_during_full_copy_peer_status() {
    lose_primary(
        Stop::MidFullCopy,
        RecoveryOrder::LoseRedirect(Cut::BeforeStatus),
    )
    .await;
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
    let resume = read(root, "resume").await;
    let pending_upload = resume == b"pending-upload";
    let unbound = pending_upload || resume == b"inventory-only";
    let (mut node, _) = reopen(start, root, id, &header, commit).await;
    assert!(node.pending_copy_election_report().is_err());
    header.number.generation += 1;
    let remote = receive_inventory(root, "former-report", &header).await;
    let peer = &remote.units.0[0].replicas.0[0].description.node;
    let local = if pending_upload {
        begin_pair_inventory(&mut node, &header).await;
        let upload = node.lfum_inventory().unwrap().unwrap().upload;
        assert!(node
            .pending_copy_upload_report(upload, peer, &remote)
            .is_err());
        node.take_lfum_inventory().unwrap().unwrap()
    } else {
        upload_pair_inventory(&mut node, id, &header).await
    };
    send_inventory(root, "candidate-report", &local, &header);
    assert!(node.bound_copy_election_report().is_err());
    let report = if unbound {
        let mut wrong = remote.clone();
        wrong.upload = 0;
        assert!(node.unbound_copy_election_report(peer, &wrong).is_err());
        let mut wrong = remote.clone();
        wrong.units.0[0].replicas.0[1].description.instance += 1;
        assert!(node.unbound_copy_election_report(peer, &wrong).is_err());
        let report = if pending_upload {
            let before = node.generation_state();
            assert!(before.upload_pending && before.send.older_than(&before.receive));
            assert!(node.bind_persisted_recovery_peer(peer, &remote).is_err());
            assert!(node.unbound_copy_election_report(peer, &remote).is_err());
            assert!(node
                .pending_copy_upload_report(local.upload + 1, peer, &remote)
                .is_err());
            assert!(node
                .pending_copy_upload_report(local.upload, peer, &wrong)
                .is_err());
            let report = node
                .pending_copy_upload_report(local.upload, peer, &remote)
                .unwrap();
            assert_eq!(node.generation_state(), before);
            assert_eq!(node.pending_lfum_uploads(), 1);
            assert_eq!(node.lfum_inventory().unwrap().as_ref(), Some(&local));
            report
        } else {
            assert!(node
                .pending_copy_upload_report(local.upload, peer, &remote)
                .is_err());
            node.unbound_copy_election_report(peer, &remote).unwrap()
        };
        assert!(node.bound_copy_election_report().is_err());
        let premature = retry_intent(&remote.units.0[0], &local.units.0[0]);
        assert!(node
            .reconfigure_from_fm(premature, &fm.source, &header)
            .is_err());
        assert!(drive(&mut node).is_empty());
        report
    } else {
        node.bind_persisted_recovery_peer(peer, &remote).unwrap();
        assert!(node.unbound_copy_election_report(peer, &remote).is_err());
        node.bound_copy_election_report().unwrap()
    };
    publish(root, "election-watch", serde_json::to_vec(&report).unwrap());
    let retry: DoReconfiguration = from_slice(&read(root, "retry").await).unwrap();
    assert!(node.pending_copy_election_report().is_err());
    let paused = root
        .join("hold-candidate-status")
        .exists()
        .then(|| PausedHost::pause(&node));
    node.reconfigure_from_fm(retry.clone(), &fm.source, &header)
        .unwrap();
    if root.join("before-retry-commit").exists() {
        // Accepted by the Node queue, not yet submitted to the RA worker.
        assert_eq!(node.pending_commands(), 1);
        assert_eq!(
            node.snapshot(id).committed.unwrap().body.unit,
            local.units.0[0].unit
        );
        assert!(node.pending_copy_election_report().is_err());
        publish(root, "retry-queued", vec![]);
        tokio::time::sleep(WAIT).await;
        panic!("candidate was not terminated before retry commit");
    }
    let ra::Effect::QueryReplicaStatus { body, .. } = next(&mut node).await else {
        panic!("missing candidate status");
    };
    if let Some(_host) = paused {
        let state = node.snapshot(id).committed.unwrap();
        assert_eq!(state.body.unit, retry.configuration.unit);
        assert_eq!(state.body, body);
        assert_eq!(
            state.pair_recovery_stage(),
            Some(ra::PairRecoveryStage::Status)
        );
        assert_eq!((body.replica.first_lsn, body.replica.last_lsn), (-1, -1));
        assert!(body.replica.service_endpoint.is_empty());
        assert!(node.bound_copy_election_report().is_err());
        assert!(node.redirected_secondary_report().is_err());
        if root.join("withhold-retry-observation").exists() {
            publish(root, "retry-committed", vec![]);
        } else {
            let report = node.pending_copy_election_report().unwrap();
            publish(root, "query-watch", serde_json::to_vec(&report).unwrap());
        }
        tokio::time::sleep(WAIT).await;
        panic!("candidate was not terminated during local status");
    }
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

struct PausedHost(u32);

impl PausedHost {
    fn pause(node: &Node) -> Self {
        let pid = node.activation().process_status().unwrap().pid;
        assert!(std::process::Command::new("kill")
            .args(["-STOP", &pid.to_string()])
            .status()
            .unwrap()
            .success());
        Self(pid)
    }
}

impl Drop for PausedHost {
    fn drop(&mut self) {
        let _ = std::process::Command::new("kill")
            .args(["-CONT", &self.0.to_string()])
            .status();
    }
}

enum PeerStatus {
    Undelivered,
    Pending(PausedHost),
    Answered(Box<GetLsnReply>),
}

pub(super) struct Redirect {
    cut: Cut,
    abandoned_upload: Option<(u64, GenerationHeader)>,
    watch: Option<Box<PersistedNodeWatch>>,
    retry: DoReconfiguration,
    query: Option<GetLsn>,
    status: PeerStatus,
}

async fn peer_status(
    p: &mut Node,
    previous: &NodeInstance,
    query: &GetLsn,
    header: &GenerationHeader,
    cut: Cut,
) -> PeerStatus {
    let id = query.unit.id.guid.0;
    if cut == Cut::BeforeQuery {
        let state = p.snapshot(id).committed.unwrap();
        assert_eq!(state.body.unit.current, query.unit.previous);
        assert_eq!(state.body.unit.previous, Epoch::default());
        assert_eq!(state.pair_recovery_stage(), None);
        return PeerStatus::Undelivered;
    }
    // Keep the Node and its store running, but delay the real RAP reply
    // until both inventories have been bound to the replacement sender.
    let paused = (cut == Cut::BeforeStatus).then(|| PausedHost::pause(p));
    p.get_lsn_from_peer(query.clone(), previous, header)
        .unwrap();
    assert!(matches!(
        next(p).await,
        ra::Effect::QueryReplicaStatus { .. }
    ));
    if let Some(host) = paused {
        let state = p.snapshot(id).committed.unwrap();
        assert_eq!(state.body.unit, query.unit);
        assert_eq!(
            state.pair_recovery_stage(),
            Some(ra::PairRecoveryStage::Status)
        );
        PeerStatus::Pending(host)
    } else {
        let ra::Effect::PeerGetLsnReply { target, body } = next(p).await else {
            panic!("missing former Primary progress");
        };
        assert_eq!(&target, previous);
        PeerStatus::Answered(body)
    }
}

pub(super) async fn interrupt(
    p: &mut Node,
    child: &mut OwnedApp,
    root: &Path,
    fm_election: &FailoverUnit,
    header: &mut GenerationHeader,
    cut: Cut,
) -> ((PersistedStartup, Store), Redirect) {
    let resume = if cut == Cut::BeforeUploadAck {
        b"pending-upload".to_vec()
    } else if cut.candidate_unbound() {
        b"inventory-only".to_vec()
    } else {
        vec![]
    };
    publish(root, "resume", resume);
    header.number.generation += 1;
    let local = upload_pair_inventory(p, fm_election.id.guid.0, header).await;
    send_inventory(root, "former-report", &local, header);
    let remote = receive_inventory(root, "candidate-report", header).await;
    let abandoned_upload = (cut == Cut::BeforeUploadAck).then(|| (remote.upload, header.clone()));
    let b = &remote.units.0[0];
    assert_eq!(b.unit, *fm_election);
    let previous = b.replicas.0[0].description.node.clone();
    if !matches!(
        cut,
        Cut::BeforeUploadAck | Cut::BeforeRetryIssue(Bindings::Neither | Bindings::CandidateOnly)
    ) {
        p.bind_persisted_recovery_peer(&previous, &remote).unwrap();
    }
    let retry = retry_intent(&local.units.0[0], b);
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
    let mut untracked = None;
    let early = if cut.early_watch() {
        let bytes = read(root, "election-watch").await;
        let mut watch = observe(&bytes);
        assert_eq!(watch.ready().unit, b.unit);
        untracked = Some(observe(&bytes));
        let mut wrong = retry.clone();
        wrong.configuration.replicas.0[1].instance -= 1;
        assert!(watch.track_promotion(&down.fm, &wrong).is_err());
        let mut wrong = retry.clone();
        wrong.configuration.unit.current.configuration += 0x1_0000_0001;
        assert!(watch.track_promotion(&down.fm, &wrong).is_err());
        if cut.tracked_retry() {
            watch.track_promotion(&down.fm, &retry).unwrap();
        } else if cut.candidate_unbound() {
            assert!(watch.track_promotion(&down.fm, &retry).is_err());
        }
        Some(watch)
    } else {
        None
    };
    if cut == Cut::BeforeRetryCommit {
        publish(root, "before-retry-commit", vec![]);
    } else if matches!(cut, Cut::CandidateStatus | Cut::AfterRetryCommit) {
        publish(root, "hold-candidate-status", vec![]);
        if cut == Cut::AfterRetryCommit {
            publish(root, "withhold-retry-observation", vec![]);
        }
    }
    if !cut.unissued() {
        publish(root, "retry", to_vec(&retry).unwrap());
    }
    let (query, status) = if cut.early_watch() || cut == Cut::CandidateStatus {
        (None, PeerStatus::Undelivered)
    } else {
        let query: GetLsn = from_slice(&read(root, "query").await).unwrap();
        assert_eq!(query.unit, retry.configuration.unit);
        let status = peer_status(p, &previous, &query, header, cut).await;
        (Some(query), status)
    };
    let mut watch = if let Some(early) = early {
        match cut {
            Cut::BeforeUploadAck | Cut::BeforeRetryIssue(_) => {
                assert!(!root.join("retry").exists())
            }
            Cut::BeforeRetryCommit => {
                read(root, "retry-queued").await;
            }
            Cut::AfterRetryCommit => {
                read(root, "retry-committed").await;
            }
            _ => unreachable!(),
        }
        early
    } else {
        let watch = observe(&read(root, "query-watch").await);
        assert_eq!(watch.ready().unit, retry.configuration.unit);
        watch
    };
    assert_eq!(
        watch.ready().replica.current_role,
        NativeReplicaRole::Primary
    );
    let mut stale = None;
    if cut == Cut::AfterRedirect {
        let PeerStatus::Answered(answer) = &status else {
            unreachable!()
        };
        publish(root, "answer", to_vec(answer).unwrap());
        let change: Configuration = from_slice(&read(root, "change").await).unwrap();
        assert_eq!(change.unit, retry.configuration.unit);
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
    let previous_fm = down.fm.clone();
    header.number.generation += 1;
    down.fm.generation = header.number.clone();
    if cut.unissued() {
        assert!(watch
            .confirm_unissued_copy_retry(&down, &retry.configuration.unit)
            .is_err());
        let mut stale = down.clone();
        stale.fm = previous_fm.clone();
        assert!(watch
            .confirm_unissued_copy_retry(&stale, fm_election)
            .is_err());
        watch
            .confirm_unissued_copy_retry(&down, fm_election)
            .unwrap();
        assert!(watch.track_promotion(&previous_fm, &retry).is_err());
        let mut other = down.clone();
        other.fm.generation.generation += 1;
        assert!(matches!(
            try_fenced(root, child, &mut watch, &other).await,
            Err(Error::Unsupported)
        ));
    } else if cut.tracked_retry() {
        assert!(watch
            .confirm_unissued_copy_retry(&down, fm_election)
            .is_err());
    }
    if let Some(mut untracked) = untracked {
        assert!(matches!(
            try_fenced(root, child, &mut untracked, &down).await,
            Err(Error::Ra(ra::Failure::Unsupported(_)))
        ));
        if cut == Cut::AfterRetryCommit {
            untracked
                .confirm_unissued_copy_retry(&down, fm_election)
                .unwrap();
            assert!(matches!(
                try_fenced(root, child, &mut untracked, &down).await,
                Err(Error::Ra(ra::Failure::Admission(
                    "persisted predecessor mismatch"
                )))
            ));
        }
    }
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
            abandoned_upload,
            watch: cut.early_watch().then(|| Box::new(watch)),
            retry,
            query,
            status,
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
        let attempted = &self.retry.configuration;
        let id = attempted.unit.id.guid.0;
        let a = upload_pair_inventory(p, id, header).await;
        let primary = &a.units.0[0].replicas.0[0].description;
        let b = if let Some((old_upload, old_header)) = self.abandoned_upload {
            begin_pair_inventory(s, header).await;
            let current = s.take_lfum_inventory().unwrap().unwrap();
            // Upload numbers are local to an executor. Even a reused number
            // cannot let a late acknowledgment release the replacement.
            assert_eq!(current.upload, old_upload);
            let before = s.generation_state();
            assert!(s
                .complete_lfum_upload(old_upload, &a.source, &old_header)
                .is_err());
            assert_eq!(s.generation_state(), before);
            assert_eq!(s.pending_lfum_uploads(), 1);
            assert!(s
                .bind_persisted_unissued_retry(self.watch.as_ref().unwrap(), &primary.node, &a)
                .is_err());
            assert!(s
                .complete_lfum_upload(current.upload, &a.source, header)
                .unwrap());
            current
        } else {
            upload_pair_inventory(s, id, header).await
        };
        let pending = self.cut != Cut::AfterRedirect;
        let secondary = &b.units.0[0].replicas.0[usize::from(!pending)].description;
        if self.cut.missed_query() {
            let survivor = &a.units.0[0];
            assert_eq!(survivor.unit.previous, Epoch::default());
            assert_eq!(survivor.unit.current, attempted.unit.previous);
            assert_eq!(primary.previous_role, NativeReplicaRole::None);
            assert_eq!(
                survivor.replicas.0[1].description.instance + 2,
                secondary.instance
            );
        } else {
            assert_eq!(a.units.0[0].unit, attempted.unit);
        }
        let unissued = self.cut.unissued();
        let issued = self.cut == Cut::BeforeRetryCommit;
        if unissued || issued {
            assert_eq!(b.units.0[0].unit, self.watch.as_ref().unwrap().ready().unit);
            assert!(!b.units.0[0].replicas.0[1].description.up);
        } else {
            assert_eq!(b.units.0[0].unit, attempted.unit);
        }
        assert_eq!(primary, &p.snapshot(id).committed.unwrap().body.replica);
        assert_eq!(primary.node, attempted.replicas.0[1].node);
        assert_eq!(primary.instance, attempted.replicas.0[1].instance);
        assert_eq!(primary.state, NativeReplicaState::StandBy);
        assert_eq!((primary.first_lsn, primary.last_lsn), (-1, -1));
        let old = &attempted.replicas.0[0].node;
        type Bind =
            fn(&mut Node, &NodeInstance, &NodeInstance, &ra::LfumInventory) -> Result<(), Error>;
        let (normal, wrong_cut): (Bind, Bind) = if pending {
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
        if let Some(watch) = &self.watch {
            if issued || unissued {
                assert!(normal(p, old, &secondary.node, &b).is_err());
                assert!(normal(s, old, &primary.node, &a).is_err());
            }
            if !issued {
                assert!(p
                    .bind_persisted_issued_retry(watch, &secondary.node, &b)
                    .is_err());
                assert!(s
                    .bind_persisted_issued_retry(watch, &primary.node, &a)
                    .is_err());
            }
            if !unissued {
                assert!(p
                    .bind_persisted_unissued_retry(watch, &secondary.node, &b)
                    .is_err());
                assert!(s
                    .bind_persisted_unissued_retry(watch, &primary.node, &a)
                    .is_err());
            }
        }
        let bind = |node: &mut Node, source: &NodeInstance, inventory: &ra::LfumInventory| {
            if unissued {
                node.bind_persisted_unissued_retry(self.watch.as_ref().unwrap(), source, inventory)
            } else if issued {
                node.bind_persisted_issued_retry(self.watch.as_ref().unwrap(), source, inventory)
            } else {
                normal(node, old, source, inventory)
            }
        };
        if self.cut.missed_query() {
            let mut wrong = b.clone();
            wrong.units.0[0].unit.current.configuration += 0x1_0000_0001;
            assert!(bind(p, &secondary.node, &wrong).is_err());
            for change in [
                |u: &mut FailoverUnitInfo| u.unit.current.configuration += 0x1_0000_0001,
                |u: &mut FailoverUnitInfo| {
                    u.replicas.0[0].description.previous_role = NativeReplicaRole::Primary
                },
                |u: &mut FailoverUnitInfo| {
                    u.replicas.0[1].description.previous_role = NativeReplicaRole::Secondary
                },
                |u: &mut FailoverUnitInfo| u.replicas.0[1].description.instance += 1,
                |u: &mut FailoverUnitInfo| {
                    u.replicas.0[1].description.state = NativeReplicaState::Ready
                },
            ] {
                let mut wrong = a.clone();
                change(&mut wrong.units.0[0]);
                assert!(bind(s, &primary.node, &wrong).is_err());
            }
        }
        if self.cut == Cut::BeforeStatus {
            // Even a structurally valid reverted S/S report cannot prove
            // selection while the survivor has not yet answered GetLSN.
            let mut reverted = b.clone();
            let rows = &mut reverted.units.0[0].replicas.0;
            rows.swap(0, 1);
            for row in rows {
                row.description.current_role = row.description.previous_role;
            }
            assert!(p
                .bind_persisted_redirect(old, &secondary.node, &reverted)
                .is_err());
        }
        assert!(normal(p, &secondary.node, &secondary.node, &b).is_err());
        let mut wrong = b.clone();
        wrong.upload = 0;
        assert!(bind(p, &secondary.node, &wrong).is_err());
        let mut wrong = a.clone();
        wrong.units.0[0].replicas.0[1].description.instance -= 1;
        assert!(bind(s, &primary.node, &wrong).is_err());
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
            assert!(bind(p, &secondary.node, &wrong).is_err());
        }
        bind(p, &secondary.node, &b).unwrap();
        bind(s, &primary.node, &a).unwrap();
        assert!(drive(p).is_empty() && drive(s).is_empty());
        assert!(s
            .reconfigure_from_fm(self.retry.clone(), &a.source, header)
            .is_err());
        if let Some(query) = self.query {
            assert_eq!(primary.node, query.replica.node);
            assert_eq!(primary.instance, query.replica.instance);
            assert!(p.get_lsn_from_peer(query.clone(), old, header).is_err());
            assert!(p.get_lsn_from_peer(query, &secondary.node, header).is_err());
        }
        let chosen = match self.status {
            PeerStatus::Undelivered => {
                assert_eq!(
                    p.snapshot(id).committed.unwrap().body.unit,
                    a.units.0[0].unit
                );
                let mut chosen = primary.clone();
                chosen.previous_role = NativeReplicaRole::Primary;
                chosen
            }
            PeerStatus::Pending(host) => {
                drop(host);
                let until = Instant::now() + WAIT;
                loop {
                    p.drive().unwrap();
                    assert!(p.take_effect_receipts().is_empty());
                    let receipts = p.take_command_receipts();
                    if !receipts.is_empty() {
                        assert_eq!(receipts.len(), 1);
                        assert_eq!(receipts[0].result, Ok(ra::Disposition::IgnoredStale));
                        break;
                    }
                    assert!(Instant::now() < until, "waiting for the old RAP status");
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                primary.clone()
            }
            PeerStatus::Answered(answer) => {
                assert!(s
                    .get_lsn_reply_from_peer(*answer.clone(), &primary.node, header)
                    .is_err());
                answer.replica.replica
            }
        };
        let mut intent = DoReconfiguration::default();
        let config = &mut intent.configuration;
        config.unit = if unissued {
            b.units.0[0].unit.clone()
        } else {
            self.retry.configuration.unit
        };
        config.unit.current.configuration += 0x1_0000_0001;
        config.service = self.retry.configuration.service;
        config.replicas.0 = vec![chosen, secondary.clone()];
        for r in &mut config.replicas.0 {
            r.state = NativeReplicaState::InBuild;
            r.replication_endpoint.clear();
        }
        if pending {
            // No redirect: FM must retry B at the first unissued epoch.
            config.replicas.0[1].current_role = NativeReplicaRole::Secondary;
            assert!(p
                .reconfigure_from_fm(intent.clone(), &a.source, header)
                .is_err());
            let mut retry = retry_intent(&a.units.0[0], &b.units.0[0]);
            if issued {
                assert!(s
                    .reconfigure_from_fm(retry.clone(), &a.source, header)
                    .is_err());
                retry.configuration.unit.current.configuration += 0x1_0000_0001;
            }
            if unissued {
                let mut skipped = retry.clone();
                skipped.configuration.unit.current.configuration += 0x1_0000_0001;
                assert!(s.reconfigure_from_fm(skipped, &a.source, header).is_err());
            }
            assert_eq!(retry.configuration.unit, intent.configuration.unit);
            let mut stale = retry.clone();
            stale.configuration.unit = b.units.0[0].unit.clone();
            assert!(s.reconfigure_from_fm(stale, &a.source, header).is_err());
            let (_, _, Decision::Redirect(fresh)) =
                progress(s, p, &retry, header, commit, Progress::PreviousPrimary).await
            else {
                panic!("expected a new redirect");
            };
            assert_eq!(fresh.replica.unit, retry.configuration.unit);
            assert_eq!(
                p.snapshot(id).committed.unwrap().body.unit,
                fresh.replica.unit
            );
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
