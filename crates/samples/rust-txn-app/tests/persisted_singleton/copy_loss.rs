use super::*;
use crate::crash::rebuild;
use interrupted::read;

#[tokio::test]
async fn failed_partial_copy_election_redirects_to_the_returning_primary() {
    lose_primary(Stop::MidPartialCopy, RecoveryOrder::ElectionFirst).await;
}

#[tokio::test]
async fn failed_full_copy_election_redirects_to_the_returning_primary() {
    lose_primary(Stop::MidFullCopy, RecoveryOrder::ElectionFirst).await;
}

#[tokio::test]
async fn both_owners_reopen_after_primary_loss_during_partial_copy() {
    lose_primary(Stop::MidPartialCopy, RecoveryOrder::FenceBoth).await;
}

#[tokio::test]
async fn both_owners_reopen_after_primary_loss_during_full_copy() {
    lose_primary(Stop::MidFullCopy, RecoveryOrder::FenceBoth).await;
}

enum RecoveryOrder {
    ElectionFirst,
    FenceBoth,
}

async fn lose_primary(cut: Stop, order: RecoveryOrder) {
    let full = cut == Stop::MidFullCopy;
    let elect = matches!(order, RecoveryOrder::ElectionFirst);
    let first = Fixture::new(2);
    let second = Fixture::with_arguments(2, "--local-restart --retain-prefix");
    let root = &second.0;
    let mut p = launch_primary(&first.0, Some(root));
    let mut s = launch(root, !elect);
    let report = serde_json::from_slice(&read(&first.0, "primary").await).unwrap();
    let mut down = singleton_binding();
    let original =
        PersistedNodeWatch::observe(primary_options(&first.0), p.status(), down.clone(), report)
            .unwrap();
    let id = original.ready().unit.id.guid.0;
    let address = &original.ready().replica.service_endpoint;
    let (_, diagnostics): (fube_node::local::PersistedNodeReport, String) =
        serde_json::from_slice(&read(root, "host").await).unwrap();
    let commit = request(address, "POST", "large/9").await["commit"]
        .as_i64()
        .unwrap();
    let registry = first.0.join("data").join(format!(
        "{}_{}/StateManager.cpt",
        Uuid::from_bytes_le(id).simple(),
        original.ready().replica.id
    ));
    if full {
        publish(root, "full-copy", vec![]);
    }
    let versions = interrupted::write_suffix(
        root,
        address,
        &diagnostics,
        full.then_some(registry.as_path()),
    )
    .await;
    publish(root, "commit", serde_json::to_vec(&commit).unwrap());
    let live = if elect {
        Some(interrupted::reopen_destination(root, &mut s).await)
    } else {
        None
    };
    let report = serde_json::from_slice(&read(&first.0, "building-primary").await).unwrap();
    down.fm.generation.generation += 1;
    let mut primary =
        PersistedNodeWatch::observe(primary_options(&first.0), p.status(), down.clone(), report)
            .unwrap();
    assert_eq!(
        read(root, "held").await,
        format!("12 {}", versions[&12]).as_bytes()
    );
    let mut previous = binding();
    previous.local.instance += 1;
    previous.fm = down.fm.clone();
    let mut next = previous.clone();
    next.fm.generation.generation += 1;
    let (s_start, s_store) = if let Some((mut node, store)) = live {
        p.cleanup().unwrap();
        failed_status(&mut node, &primary, &p, &down).await;
        kill_host(&node);
        drive_until(&mut node, |n| {
            n.activation().process_status().unwrap().exit_observed && n.execution_quiescent()
        })
        .await;
        retire(&mut node, &store).await;
        let saved = node.snapshot(id).committed.unwrap();
        assert!(saved.down_standby(), "{saved:?}");
        assert_eq!(saved.body.unit.previous, original.ready().unit.current);
        assert_eq!(
            saved.body.unit.current.configuration,
            saved.body.unit.previous.configuration + 0x1_0000_0001
        );
        assert!(saved.persisted_membership().is_some(), "{saved:?}");
        node.prepare_persisted_restart(
            &next,
            &root.join("ra.sqlite"),
            22,
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap()
    } else {
        let report = serde_json::from_slice(&read(root, "replacement").await).unwrap();
        let mut opts = options(root);
        opts.node.as_mut().unwrap().instance = previous.local.instance;
        let mut secondary =
            PersistedNodeWatch::observe(opts, s.status(), previous, report).unwrap();
        p.cleanup().unwrap();
        fenced(root, &mut s, &mut secondary, &next).await
    };
    down.fm = next.fm;
    let (p_start, p_store) = fenced(&first.0, &mut p, &mut primary, &down).await;
    fs::remove_file(root.join("data/hold-copy-apply")).unwrap();
    let stream = Uuid::from_slice(&read(root, "original-stream").await).unwrap();
    let staged = interrupted::check_interrupted_copy(
        root,
        id,
        stream,
        commit,
        [versions[&12], versions[&13]],
        full,
    );
    let mut header = GenerationHeader {
        number: down.fm.generation,
        for_fm_replica: false,
    };
    let (mut primary, p_address) = reopen(p_start, &first.0, id, &header, commit).await;
    let (mut secondary, s_address) = reopen(s_start, root, id, &header, commit).await;
    let reopened = request(&s_address, "GET", "diagnostics").await;
    let provider = &reopened["provider"];
    assert!(provider["replayed"]["13"].is_null() && provider["rebuilt"]["13"].is_null());
    if full {
        assert!(provider["replayed"]["12"].is_null() && provider["rebuilt"]["12"].is_null());
    } else {
        assert_eq!(provider["replayed"]["12"], versions[&12]);
    }
    header.number.generation += 1;
    restore_pair(&mut primary, &mut secondary, id, &header, commit, elect).await;
    activation::replicate(&p_address, &s_address, commit).await;
    let rows = &request(&s_address, "GET", "diagnostics").await["provider"]["rows"];
    for (key, &version) in &versions {
        assert_eq!(rows[key.to_string()], version);
    }
    for (node, store) in [(&mut primary, &p_store), (&mut secondary, &s_store)] {
        let unit = node.snapshot(id).committed.unwrap().body.unit.id.clone();
        node.close(unit, ra::CloseMode::Close).unwrap();
        drive_until(node, |n| n.snapshot(id).committed.unwrap().down_standby()).await;
        retire(node, store).await;
    }
    let (catalog, alias) = log_catalog(root, id, pair::idle().replica);
    let current = catalog.resolve_alias(&alias).unwrap().unwrap();
    if let Some(abandoned) = staged {
        assert_ne!(current, abandoned);
        assert_ne!(current, stream);
        assert!(!catalog.stream_ids().unwrap().contains(&abandoned));
        assert_eq!(
            catalog.resolve_alias(&format!("{alias}_Backup")).unwrap(),
            Some(stream)
        );
    } else {
        assert_eq!(current, stream);
    }
    drop(catalog);
    verify_copy(
        dedicated(root, id, pair::idle().replica, current),
        current,
        commit,
        versions[&13],
        rows["10"].as_i64().unwrap(),
        false,
    );
}

async fn failed_status(
    node: &mut Node,
    watch: &PersistedNodeWatch,
    child: &OwnedApp,
    down: &ra::RestartBinding,
) {
    let id = watch.ready().unit.id.guid.0;
    let intent = loss_intent(&node.snapshot(id).committed.unwrap());
    let header = GenerationHeader {
        number: down.fm.generation.clone(),
        for_fm_replica: false,
    };
    let until = Instant::now() + WAIT;
    loop {
        match node.bind_persisted_primary_loss(watch, child.status(), down) {
            Ok(()) => break,
            Err(Error::Activation(fube_hosting::local::LocalError::Busy))
                if Instant::now() < until =>
            {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    node.reconfigure_from_fm(intent, &down.fm.source, &header)
        .unwrap();
    let mut queried = false;
    loop {
        for effect in drive(node) {
            match effect {
                ra::Effect::QueryReplicaStatus { body, .. } => {
                    assert_eq!(body.replica.state, NativeReplicaState::InBuild);
                    queried = true;
                }
                ra::Effect::Close { flags, .. } => {
                    assert!(queried && flags.is_empty());
                }
                other => panic!("unexpected progress during unfinished copy: {other:?}"),
            }
        }
        let state = node.snapshot(id).committed.unwrap();
        // The transient fault can retire the round before the failed status arrives.
        let failed = if let Some(round) = &state.reconfiguration {
            assert_eq!(round.stage, ra::ConfigurationStage::Status);
            round.error != 0
        } else {
            state.phase == ra::Phase::Closing && state.close_mode == Some(ra::CloseMode::Restart)
        };
        if failed && queried {
            assert!(state.body.replica.service_endpoint.is_empty());
            assert_eq!(state.body.replica.last_lsn, -1);
            return;
        }
        assert!(Instant::now() < until, "{:?}", node.activation().logs());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn reopen(
    mut startup: PersistedStartup,
    root: &Path,
    id: ra::EntityId,
    header: &GenerationHeader,
    commit: i64,
) -> (Node, String) {
    startup
        .accept_node_up_ack(
            &binding().fm.source,
            header,
            &NodeUpAck {
                activated: true,
                activation_sequence: 1,
                ..Default::default()
            },
        )
        .unwrap();
    startup.commit_reopen().await.unwrap();
    let mut node = startup.into_node().unwrap();
    node.start(&root.join("pkg"), "fabric:/Local", &[]).unwrap();
    let address = standby(&mut node, id, commit).await;
    (node, address)
}

async fn restore_pair(
    p: &mut Node,
    s: &mut Node,
    id: ra::EntityId,
    header: &GenerationHeader,
    commit: i64,
    elect: bool,
) {
    let p_report = upload_pair_inventory(p, id, header).await;
    let s_report = upload_pair_inventory(s, id, header).await;
    assert_eq!(s_report.units.0[0].unit.previous != Epoch::default(), elect);
    let primary = p.snapshot(id).committed.unwrap();
    let secondary = s.snapshot(id).committed.unwrap();
    let mut wrong = p_report.clone();
    wrong.upload = 0;
    assert!(s
        .bind_persisted_recovery_peer(&primary.body.replica.node, &wrong)
        .is_err());
    let mut wrong = p_report.clone();
    wrong.units.0[0].replicas.0[1].description.state = NativeReplicaState::Ready;
    assert!(s
        .bind_persisted_recovery_peer(&primary.body.replica.node, &wrong)
        .is_err());
    let (saved, live) = if elect { (1, 0) } else { (0, 1) };
    let mut wrong = s_report.clone();
    wrong.units.0[0].replicas.0[saved].description.node.instance -= 1;
    assert!(p
        .bind_persisted_recovery_peer(&secondary.body.replica.node, &wrong)
        .is_err());
    let mut wrong = s_report.clone();
    wrong.units.0[0].replicas.0[live].description.instance += 1;
    assert!(p
        .bind_persisted_recovery_peer(&secondary.body.replica.node, &wrong)
        .is_err());
    if elect {
        for change in [
            |u: &mut FailoverUnitInfo| u.unit.current.configuration += 0x1_0000_0001,
            |u: &mut FailoverUnitInfo| u.unit.previous = Epoch::default(),
            |u: &mut FailoverUnitInfo| u.replicas.0[1].description.up = true,
        ] {
            let mut wrong = s_report.clone();
            change(&mut wrong.units.0[0]);
            assert!(p
                .bind_persisted_recovery_peer(&secondary.body.replica.node, &wrong)
                .is_err());
        }
    }
    p.bind_persisted_recovery_peer(&secondary.body.replica.node, &s_report)
        .unwrap();
    s.bind_persisted_recovery_peer(&primary.body.replica.node, &p_report)
        .unwrap();
    let mut intent = DoReconfiguration::default();
    let config = &mut intent.configuration;
    config.unit = primary.body.unit.clone();
    config.unit.previous = config.unit.current;
    config.unit.current.configuration += 0x1_0000_0001;
    config.service = primary.body.service.clone();
    for (owner, role) in [
        (&primary, NativeReplicaRole::Primary),
        (&secondary, NativeReplicaRole::Secondary),
    ] {
        let mut r = owner.body.replica.clone();
        r.current_role = role;
        r.previous_role = role;
        r.replication_endpoint.clear();
        r.state = NativeReplicaState::InBuild;
        config.replicas.0.push(r);
    }
    if elect {
        let source = &p.fm_session().source;
        assert!(p
            .reconfigure_from_fm(intent.clone(), source, header)
            .is_err());
        let mut retry = intent.clone();
        assert_eq!(retry.configuration.unit, secondary.body.unit);
        retry.configuration.unit.current.configuration += 0x1_0000_0001;
        retry.configuration.replicas.0.swap(0, 1);
        retry.configuration.replicas.0[0].current_role = NativeReplicaRole::Primary;
        retry.configuration.replicas.0[1].current_role = NativeReplicaRole::None;
        retry.configuration.replicas.0[1].state = NativeReplicaState::StandBy;
        let mut stale = retry.clone();
        stale.configuration.unit = secondary.body.unit.clone();
        assert!(s.reconfigure_from_fm(stale, source, header).is_err());
        let mut wrong = retry.clone();
        wrong.configuration.replicas.0[1].current_role = NativeReplicaRole::Secondary;
        assert!(s.reconfigure_from_fm(wrong, source, header).is_err());
        let (_, _, Decision::Redirect(answer)) =
            progress(s, p, &retry, header, commit, Progress::PreviousPrimary).await
        else {
            panic!("expected redirect to the complete former Primary")
        };
        assert_eq!(
            s.snapshot(id).committed.unwrap().body.replica.current_role,
            NativeReplicaRole::Secondary
        );
        intent.configuration.unit.current = retry.configuration.unit.current;
        intent.configuration.unit.current.configuration += 0x1_0000_0001;
        let chosen = &mut intent.configuration.replicas.0[0];
        chosen.first_lsn = answer.replica.replica.first_lsn;
        chosen.last_lsn = answer.replica.replica.last_lsn;
        let mut wrong = intent.clone();
        wrong.configuration.replicas.0[0].last_lsn += 1;
        assert!(p.reconfigure_from_fm(wrong, source, header).is_err());
    }
    let (from_s, from_p, decision) =
        progress(p, s, &intent, header, commit, Progress::Select).await;
    let Decision::Build(create) = decision else {
        panic!("expected rebuild")
    };
    let Rebuild::Phase3(phase3, _) = rebuild(p, s, &from_s, &from_p, header, create, None).await
    else {
        panic!("expected Phase 3")
    };
    activation::finish(
        p,
        s,
        [&from_s, &from_p],
        header,
        &intent,
        &phase3,
        activation::Mode::Complete,
    )
    .await
    .unwrap();
}
