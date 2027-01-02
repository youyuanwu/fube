use super::*;

#[path = "persisted_build/quorum.rs"]
mod quorum;

async fn promoted(timeout: Duration) -> (Store, Executor, Arc<Hooks>, AddReplica) {
    let (store, executor, hooks, intent) = fault::promotion_with_target(timeout, 2).await;
    run(&executor, reconfigure(intent)).await;
    effects(&executor);
    let local = state(&executor);
    let mut progress = ConfigurationCompletion {
        unit: local.body.unit.clone(),
        local: local.body.replica.clone(),
        replicas: Default::default(),
        flags: NativeProxyFlags::NONE,
        error: 0,
    };
    progress.local.first_lsn = 1;
    progress.local.last_lsn = 42;
    run(
        &executor,
        Command::CompleteStandbyStatus(Box::new(progress)),
    )
    .await;
    for _ in 0..2 {
        let mut reply = configured(&effects(&executor));
        let mut premature = fm_idle_request(&state(&executor));
        premature.replica.first_lsn = -1;
        premature.replica.last_lsn = -1;
        assert_eq!(
            run(&executor, fm_add_idle(premature)).await,
            Disposition::IgnoredStale
        );
        reply.local.service_endpoint = "promoted".into();
        run(&executor, Command::CompleteConfiguration(Box::new(reply))).await;
    }
    assert!(matches!(
        &effects(&executor)[..],
        [Effect::DoReconfigurationReply(_)]
    ));
    let mut add = fm_idle_request(&state(&executor));
    add.replica.first_lsn = -1;
    add.replica.last_lsn = -1;
    (store, executor, hooks, add)
}

fn opened(add: &AddReplica) -> CreateReplicaReply {
    let mut replica = add.replica.clone();
    replica.replication_endpoint = "idle".into();
    CreateReplicaReply {
        unit: add.unit.clone(),
        replica,
        error: 0,
    }
}

fn completion(executor: &Executor, add: &AddReplica, error: i64) -> Command {
    Command::CompleteBuild(Box::new(BuildCompletion {
        unit: add.unit.clone(),
        local: state(executor).body.replica.clone(),
        remote: opened(add).replica,
        error,
        detail: ProxyErrorDetail::default(),
    }))
}

async fn committed(
    executor: &Executor,
    hooks: &Hooks,
    command: Command,
    uncertain: bool,
) -> Vec<Effect> {
    let before = state(executor);
    let (entered, release) = hooks.pause(false);
    let ticket = executor.submit(command).unwrap();
    tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
    if uncertain {
        assert_eq!(ticket.wait(WAIT).await, Err(Failure::Unknown));
        assert!(executor.snapshot([1; 16]).fenced);
    }
    assert_eq!(state(executor), before);
    assert!(effects(executor).is_empty());
    release.send(()).unwrap();
    ticket.resolve(WAIT).await.unwrap();
    effects(executor)
}

#[tokio::test]
async fn persisted_idle_creation_copy_and_ready_are_separate_commits() {
    let (store, executor, hooks, add) = promoted(Duration::from_millis(75)).await;
    let mut changed = add.clone();
    changed.replica.node.instance += 1;
    assert!(executor
        .submit(fm_add_idle(changed))
        .unwrap()
        .wait(WAIT)
        .await
        .is_err());
    assert!(effects(&executor).is_empty());
    let mut result = None;
    for (i, command) in [
        fm_add_idle(add.clone()),
        peer_opened(opened(&add)),
        completion(&executor, &add, 0),
    ]
    .into_iter()
    .enumerate()
    {
        let actions = committed(&executor, &hooks, command, i == 2).await;
        match (i, &actions[..]) {
            (0, [Effect::PeerCreateReplica { body, .. }]) => {
                assert_eq!(body.deactivation.catchup_lsn, 42);
                assert_eq!(body.deactivation.epoch, add.unit.current);
            }
            (1, [Effect::BuildIdle { replica, .. }]) => assert_eq!(**replica, opened(&add).replica),
            (2, [Effect::AddReplicaReply(reply)]) => {
                assert_eq!(reply.replica.state, NativeReplicaState::Ready);
                assert_eq!(reply.replica.current_role, NativeReplicaRole::Idle);
                result = Some(actions);
            }
            _ => panic!("unexpected build stage {i}: {actions:?}"),
        }
    }
    let writes = operations(&hooks);
    run(&executor, fm_add_idle(add)).await;
    assert_eq!(effects(&executor), result.unwrap());
    assert_eq!(operations(&hooks), writes);
    finish(&store, &executor).await;
}

#[tokio::test]
async fn persisted_admission_waits_for_both_owners_and_replays_only_committed_results() {
    let (store, primary, _) = admitted(true).await;
    finish(&store, &primary).await;
}

type Member = (Store, Executor, Arc<Hooks>);

async fn admitted(uncertain_end: bool) -> Member {
    let (primary, (store, secondary, _)) = admitted_pair(uncertain_end).await;
    finish(&store, &secondary).await;
    primary
}

async fn admitted_pair(uncertain_end: bool) -> (Member, Member) {
    let timeout = Duration::from_millis(75);
    let (store, primary, hooks, add) = promoted(timeout).await;
    let (other_store, other_hooks) = controlled_store(timeout).await;
    let secondary = Executor::new(
        Arc::new(other_store.clone()),
        Admission {
            local_node: peer_source(),
            ..admission()
        },
        Settings {
            persisted_pair: true,
            ..Default::default()
        },
    )
    .unwrap();
    let source = admission().local_node;
    secondary.bind_peer(source.clone()).unwrap();
    let header = generation_header(7);
    run(&primary, fm_add_idle(add.clone())).await;
    let [Effect::PeerCreateReplica { body, .. }] = &effects(&primary)[..] else {
        panic!("missing CreateReplica")
    };
    run(
        &secondary,
        Command::CreateReplica {
            body: body.clone(),
            source: source.clone(),
            generation: header.clone(),
        },
    )
    .await;
    effects(&secondary);
    let token = state(&secondary).open_token;
    registered(&secondary, &add, token).await;
    let mut open = complete(&add, token);
    open.replica.service_endpoint.clear();
    open.replica.replication_endpoint = "idle".into();
    run(&secondary, Command::CompleteOpen(Box::new(open))).await;
    let [Effect::PeerCreateReplicaReply { body, .. }] = &effects(&secondary)[..] else {
        panic!("missing Idle Open reply")
    };
    run(&primary, peer_opened((**body).clone())).await;
    effects(&primary);
    let original = state(&primary);
    let mut intent = secondary_configuration(&original.body, &body.replica);
    intent.service = original.body.service.clone();
    assert_eq!(
        run(&primary, reconfigure(intent.clone())).await,
        Disposition::IgnoredStale
    );
    run(&primary, completion(&primary, &add, 0)).await;
    effects(&primary);
    let mut foreign = intent.clone();
    foreign.replicas.0[1].replication_endpoint = "foreign".into();
    assert_eq!(
        run(&primary, reconfigure(foreign)).await,
        Disposition::IgnoredStale
    );
    let start = committed(&primary, &hooks, reconfigure(intent.clone()), false).await;
    let catchup = configured(&start);
    assert_eq!(catchup.flags, NativeProxyFlags::CATCH_UP);
    assert!(state(&primary).remote_idles.is_empty());
    assert!(state(&primary).intermediate_configuration.is_none());
    let after = committed(
        &primary,
        &hooks,
        Command::CompleteConfiguration(Box::new(catchup)),
        false,
    )
    .await;
    let [Effect::PeerActivate { body: activate, .. }] = &after[..] else {
        panic!("missing Activate")
    };
    assert_eq!(
        state(&primary).intermediate_configuration.as_ref(),
        Some(&activate.configuration)
    );
    assert_eq!(
        original.primary_deactivation,
        Some((
            activate.deactivation.epoch,
            activate.deactivation.catchup_lsn
        ))
    );
    let send = |body| Command::Activate {
        body,
        source: source.clone(),
        generation: header.clone(),
    };
    let mut stale = activate.clone();
    stale.deactivation.catchup_lsn += 1;
    assert_eq!(
        run(&secondary, send(stale)).await,
        Disposition::IgnoredStale
    );
    let update = committed(&secondary, &other_hooks, send(activate.clone()), false).await;
    let role = configured(&update);
    assert!(role.flags.is_empty());
    let mut failed = role.clone();
    failed.error = -1;
    run(&secondary, Command::CompleteConfiguration(Box::new(failed))).await;
    assert!(effects(&secondary).is_empty());
    run(&secondary, send(activate.clone())).await;
    assert_eq!(effects(&secondary), update);
    let reply = committed(
        &secondary,
        &other_hooks,
        Command::CompleteConfiguration(Box::new(role)),
        uncertain_end,
    )
    .await;
    let [Effect::PeerActivateReply { body: ack, .. }] = &reply[..] else {
        panic!("missing ActivateReply")
    };
    let writes = operations(&other_hooks);
    run(&secondary, send(activate.clone())).await;
    assert_eq!(effects(&secondary), reply);
    assert_eq!(operations(&other_hooks), writes);
    let acknowledge = |body| Command::ActivateReply {
        body,
        source: peer_source(),
        generation: header.clone(),
    };
    let mut changed = ack.clone();
    changed.replica.replication_endpoint.clear();
    assert_eq!(
        run(&primary, acknowledge(changed)).await,
        Disposition::IgnoredStale
    );
    let end = committed(&primary, &hooks, acknowledge(ack.clone()), false).await;
    let final_update = configured(&end);
    assert_eq!(final_update.flags, NativeProxyFlags::END_RECONFIGURATION);
    assert_eq!(
        run(&primary, acknowledge(ack.clone())).await,
        Disposition::IgnoredStale
    );
    let done = committed(
        &primary,
        &hooks,
        Command::CompleteConfiguration(Box::new(final_update)),
        uncertain_end,
    )
    .await;
    assert!(
        matches!(&done[..], [Effect::DoReconfigurationReply(r)] if r.error == 0 && r.replicas.0.len() == 2)
    );
    let stable = state(&primary);
    assert!(stable.intermediate_configuration.is_none());
    assert_eq!(stable.body.unit.previous, Epoch::default());
    assert_eq!(
        stable.persisted_membership(),
        state(&secondary).persisted_membership()
    );
    assert!(stable.persisted_membership().is_some());
    let writes = operations(&hooks);
    run(&primary, reconfigure(intent)).await;
    assert_eq!(effects(&primary), done);
    assert_eq!(operations(&hooks), writes);
    (
        (store, primary, hooks),
        (other_store, secondary, other_hooks),
    )
}

#[tokio::test]
async fn persisted_failover_requires_the_survivors_progress_and_both_configuration_commits() {
    let ((store, primary, _), (other, survivor, hooks)) = admitted_pair(false).await;
    let old = state(&primary);
    let peer = old.persisted_pair_peer().unwrap();
    let fm = primary.fm_session();
    finish(&store, &primary).await;
    let before = state(&survivor);
    let mut intent = before.persisted_membership().unwrap().clone();
    intent.unit.previous = intent.unit.current;
    intent.unit.current.configuration += 0x1_0000_0001;
    intent.replicas.0.swap(0, 1);
    for r in &mut intent.replicas.0 {
        r.first_lsn = -1;
        r.last_lsn = -1;
        r.service_endpoint.clear();
        r.replication_endpoint.clear();
        r.previous_role = r.current_role;
        r.up = r.current_role == NativeReplicaRole::Secondary;
        r.current_role = if r.up {
            NativeReplicaRole::Primary
        } else {
            NativeReplicaRole::None
        };
    }
    assert_eq!(
        run(&survivor, reconfigure(intent.clone())).await,
        Disposition::IgnoredStale
    );
    let mut wrong = (*old.body).clone();
    wrong.replica.instance += 1;
    assert!(survivor
        .bind_persisted_primary_loss(&wrong, &peer, &fm)
        .is_err());
    survivor
        .bind_persisted_primary_loss(&old.body, &peer, &fm)
        .unwrap();
    assert!(effects(&survivor).is_empty());
    let actions = committed(&survivor, &hooks, reconfigure(intent.clone()), false).await;
    let [Effect::QueryReplicaStatus { body, .. }] = &actions[..] else {
        panic!("expected live status")
    };
    let mut progress = ConfigurationCompletion {
        unit: body.unit.clone(),
        local: body.replica.clone(),
        replicas: Default::default(),
        flags: NativeProxyFlags::NONE,
        error: 0,
    };
    progress.local.first_lsn = 1;
    progress.local.last_lsn = 41;
    assert!(matches!(
        survivor
            .submit(Command::CompleteStatus(Box::new(progress.clone())))
            .unwrap()
            .wait(WAIT)
            .await,
        Err(Failure::Admission(_))
    ));
    assert!(effects(&survivor).is_empty());
    progress.local.last_lsn = 60;
    let actions = committed(
        &survivor,
        &hooks,
        Command::CompleteStatus(Box::new(progress)),
        false,
    )
    .await;
    let mut catchup = configured(&actions);
    assert_eq!(catchup.flags, NativeProxyFlags::CATCH_UP);
    assert_eq!(catchup.replicas.0[1], intent.replicas.0[1]);
    catchup.local.service_endpoint = "new-primary".into();
    let mut stale = catchup.clone();
    stale.replicas.0.pop();
    assert_eq!(
        run(&survivor, Command::CompleteConfiguration(Box::new(stale))).await,
        Disposition::IgnoredStale
    );
    let actions = committed(
        &survivor,
        &hooks,
        Command::CompleteConfiguration(Box::new(catchup)),
        false,
    )
    .await;
    let end = configured(&actions);
    assert_eq!(end.flags, NativeProxyFlags::END_RECONFIGURATION);
    let (entered, release) = hooks.pause(true);
    let ticket = survivor
        .submit(Command::CompleteConfiguration(Box::new(end.clone())))
        .unwrap();
    tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
    release.send(()).unwrap();
    assert!(ticket.wait(WAIT).await.is_err());
    assert!(effects(&survivor).is_empty());
    run(&survivor, reconfigure(intent)).await;
    assert_eq!(effects(&survivor), actions);
    let actions = committed(
        &survivor,
        &hooks,
        Command::CompleteConfiguration(Box::new(end)),
        true,
    )
    .await;
    assert!(
        matches!(&actions[..], [Effect::DoReconfigurationReply(reply)] if reply.replicas.0.len() == 1)
    );
    assert_eq!(
        state(&survivor).primary_deactivation,
        Some((body.unit.current, 60))
    );
    finish(&other, &survivor).await;
}

#[tokio::test]
async fn secondary_rejoin_joins_creation_and_configuration_before_durable_build() {
    let ((store, primary, _), _) = rejoining_at_build(true).await;
    finish(&store, &primary).await;
}

fn rejoin_opened(create: &CreateReplica, generation: GenerationHeader) -> Command {
    let mut reply = CreateReplicaReply {
        unit: create.replica.0.unit.clone(),
        replica: create.replica.0.replica.clone(),
        error: 0,
    };
    reply.unit.previous = reply.unit.current;
    reply.replica.previous_role = NativeReplicaRole::Secondary;
    reply.replica.current_role = NativeReplicaRole::Idle;
    Command::CreateReplicaReply {
        source: reply.replica.node.clone(),
        body: Box::new(reply),
        generation,
    }
}

async fn rejoining_at_build(uncertain_build: bool) -> (Member, LfumInventory) {
    let (store, primary, hooks) = admitted(false).await;
    let stable = state(&primary);
    let mut report = capture_lfum_at_generation(
        &primary,
        8,
        stable.persisted_membership().unwrap(),
        Epoch::default(),
        true,
    )
    .await;
    let unit = &mut report.units.0[0];
    unit.report_from_primary = false;
    let p = &mut unit.replicas.0[0].description;
    p.service_endpoint.clear();
    p.replication_endpoint.clear();
    let s = &mut unit.replicas.0[1].description;
    let previous = s.node.clone();
    s.node.instance += 1;
    s.instance += 1;
    s.state = NativeReplicaState::StandBy;
    s.replication_endpoint = "returning".into();
    let source = s.node.clone();
    let mut request = (*stable.body).clone();
    request.replica = s.clone();
    request.replica.state = NativeReplicaState::InBuild;
    request.replica.replication_endpoint.clear();
    let header = generation_header(8);
    assert!(primary
        .bind_persisted_rejoin(&previous, &source, &report)
        .is_err());
    assert!(primary
        .complete_lfum_upload(report.upload, &admission().fm_source, &header)
        .unwrap());
    primary
        .bind_persisted_rejoin(&previous, &source, &report)
        .unwrap();
    let add = || Command::AddReplica {
        body: Box::new(request.clone()),
        source: admission().fm_source,
        generation: header.clone(),
    };
    let (entered, release) = hooks.pause(true);
    let ticket = primary.submit(add()).unwrap();
    tokio::select! {
        result = entered => result.unwrap(),
        result = ticket.wait(WAIT) => panic!("AddReplica did not reach storage: {result:?}"),
    }
    release.send(()).unwrap();
    assert!(ticket.wait(WAIT).await.is_err());
    assert_eq!(state(&primary), stable);
    assert!(effects(&primary).is_empty());
    let actions = committed(&primary, &hooks, add(), false).await;
    let update = configured(&actions);
    let [_, Effect::PeerCreateReplica { body, .. }] = &actions[..] else {
        panic!("expected CreateReplica")
    };
    assert_eq!(body.replica.0.replica.node, source);
    run(&primary, rejoin_opened(body, header.clone())).await;
    assert!(effects(&primary).is_empty());
    run(&primary, add()).await;
    assert_eq!(effects(&primary), actions[..1]);
    let mut stale = update.clone();
    stale.replicas.0[1].instance -= 1;
    assert_eq!(
        run(&primary, Command::CompleteConfiguration(Box::new(stale))).await,
        Disposition::IgnoredStale
    );
    assert!(effects(&primary).is_empty());
    let actions = committed(
        &primary,
        &hooks,
        Command::CompleteConfiguration(Box::new(update)),
        uncertain_build,
    )
    .await;
    assert!(
        matches!(&actions[..], [Effect::BuildIdle { replica, .. }] if replica.node == report.units.0[0].replicas.0[1].description.node)
    );
    ((store, primary, hooks), report)
}

async fn rebind_next_secondary(primary: &Executor, mut report: LfumInventory) -> AddReplica {
    let before = state(primary);
    let pair = before.persisted_membership().unwrap();
    let old = &pair.replicas.0[1];
    let returning = &mut report.units.0[0].replicas.0[1].description;
    returning.node.instance += 1;
    returning.instance += 1;
    returning.replication_endpoint = "next".into();
    let mut request = (*before.body).clone();
    request.replica = returning.clone();
    request.replica.state = NativeReplicaState::InBuild;
    request.replica.replication_endpoint.clear();
    let source = &request.replica.node;
    assert!(primary
        .bind_persisted_rejoin(&old.node, source, &report)
        .is_err());
    let inventory = capture_lfum_at_generation(primary, 9, pair, Epoch::default(), true).await;
    let header = generation_header(9);
    report.generation = header.number.clone();
    primary
        .complete_lfum_upload(inventory.upload, &admission().fm_source, &header)
        .unwrap();
    primary
        .bind_persisted_rejoin(&old.node, source, &report)
        .unwrap();
    request
}

#[tokio::test]
async fn lost_secondary_during_refresh_requires_the_new_configuration_before_build() {
    let ((store, primary, hooks), report) = rejoining_at_build(false).await;
    let before = state(&primary);
    assert!(before.persisted_pair_peer().is_err());
    let mut idle = before.persisted_membership().unwrap().replicas.0[1].clone();
    idle.current_role = NativeReplicaRole::Idle;
    let build = BuildCompletion {
        unit: before.body.unit.clone(),
        local: before.body.replica.clone(),
        remote: idle,
        error: 0,
        detail: ProxyErrorDetail::default(),
    };
    run(&primary, Command::CompleteBuild(Box::new(build))).await;
    let [Effect::PeerActivate { target, body }] = &effects(&primary)[..] else {
        panic!("missing Activate")
    };
    let awaiting_reply = state(&primary).persisted_pair_peer().unwrap();
    let reply = ActivateReply {
        unit: body.configuration.unit.clone(),
        replica: body.configuration.replicas.0[1].clone(),
        error: 0,
    };
    let activate = Command::ActivateReply {
        body: Box::new(reply.clone()),
        source: target.clone(),
        generation: generation_header(8),
    };
    let actions = committed(&primary, &hooks, activate, false).await;
    assert!(
        matches!(&actions[..], [Effect::UpdateConfiguration { .. }, Effect::AddReplicaReply(r)] if r.replica == reply.replica)
    );
    let late = configured(&actions);
    assert!(state(&primary).persisted_pair_peer().unwrap() != awaiting_reply);
    assert_eq!(
        state(&primary).pair_recovery_stage(),
        Some(PairRecoveryStage::Refresh)
    );

    let request = rebind_next_secondary(&primary, report).await;
    let add = Command::AddReplica {
        body: Box::new(request.clone()),
        source: admission().fm_source,
        generation: generation_header(9),
    };
    let actions = committed(&primary, &hooks, add, false).await;
    let [Effect::UpdateConfiguration { .. }, Effect::PeerCreateReplica { target, body }] =
        &actions[..]
    else {
        panic!("expected configuration and creation, not Idle removal")
    };
    assert_eq!(*target, request.replica.node);
    let update = configured(&actions);
    run(&primary, rejoin_opened(body, generation_header(9))).await;
    assert_eq!(
        run(&primary, Command::CompleteConfiguration(Box::new(late))).await,
        Disposition::IgnoredStale
    );
    assert!(effects(&primary).is_empty());
    run(&primary, Command::CompleteConfiguration(Box::new(update))).await;
    assert!(
        matches!(&effects(&primary)[..], [Effect::BuildIdle { replica, .. }] if replica.node == *target)
    );
    finish(&store, &primary).await;
}

#[tokio::test]
async fn interrupted_rejoin_requires_exact_removal_and_another_fm_add() {
    let ((store, primary, hooks), report) = rejoining_at_build(false).await;
    let before = state(&primary);
    let pair = before.persisted_membership().unwrap();
    let old = &pair.replicas.0[1];
    let request = rebind_next_secondary(&primary, report).await;
    let source = &request.replica.node;
    let add = || Command::AddReplica {
        body: Box::new(request.clone()),
        source: admission().fm_source,
        generation: generation_header(9),
    };
    let mut idle = old.clone();
    idle.current_role = NativeReplicaRole::Idle;
    let removed = RemovalCompletion {
        unit: before.body.unit.clone(),
        local: before.body.replica.clone(),
        remote: idle.clone(),
        error: 0,
        detail: ProxyErrorDetail::default(),
    };
    let late = || Command::CompleteBuild(Box::new(removed.clone()));
    assert_eq!(run(&primary, late()).await, Disposition::IgnoredStale);
    assert_eq!(state(&primary), before);
    assert!(effects(&primary).is_empty());
    run(&primary, add()).await;
    let removal = effects(&primary);
    assert!(matches!(&removal[..], [Effect::RemoveIdle { replica, .. }] if **replica == idle));
    let mut wrong = removed.clone();
    wrong.remote.instance += 1;
    let mut failed = removed.clone();
    failed.error = -1;
    for command in [
        late(),
        Command::CompleteRemoval(Box::new(wrong)),
        Command::CompleteRemoval(Box::new(failed)),
    ] {
        assert_eq!(run(&primary, command).await, Disposition::IgnoredStale);
        assert!(effects(&primary).is_empty());
        run(&primary, add()).await;
        assert_eq!(effects(&primary), removal);
    }
    assert_eq!(
        run(
            &primary,
            Command::CompleteRemoval(Box::new(removed.clone()))
        )
        .await,
        Disposition::Applied
    );
    assert!(effects(&primary).is_empty());
    assert_eq!(state(&primary).pair_recovery_stage(), None);
    assert_eq!(state(&primary).persisted_membership(), Some(pair));
    let actions = committed(&primary, &hooks, add(), true).await;
    assert!(
        matches!(&actions[..], [Effect::UpdateConfiguration { .. }, Effect::PeerCreateReplica { target, .. }] if target == source)
    );
    assert_eq!(
        state(&primary).persisted_membership().unwrap().replicas.0[1].node,
        *source
    );
    assert_eq!(run(&primary, late()).await, Disposition::IgnoredStale);
    assert_eq!(
        run(&primary, Command::CompleteRemoval(Box::new(removed))).await,
        Disposition::IgnoredStale
    );
    assert!(effects(&primary).is_empty());
    finish(&store, &primary).await;
}

#[tokio::test]
async fn persisted_build_failure_waits_for_fm_and_already_exists_requires_refresh() {
    let (store, executor, _, add) = promoted(WAIT).await;
    run(&executor, fm_add_idle(add.clone())).await;
    effects(&executor);
    run(&executor, peer_opened(opened(&add))).await;
    assert!(matches!(
        &effects(&executor)[..],
        [Effect::BuildIdle { .. }]
    ));
    for error in [-1, 0x8007_1bfd_u32 as i32 as i64] {
        run(&executor, completion(&executor, &add, error)).await;
        run(&executor, peer_opened(opened(&add))).await;
        run(&executor, completion(&executor, &add, 0)).await;
        assert!(effects(&executor).is_empty());
        assert!(!state(&executor).remote_idle(&peer_source()).unwrap().ready);
        run(&executor, fm_add_idle(add.clone())).await;
        if error != -1 {
            let refresh = configured(&effects(&executor));
            assert!(refresh.flags.is_empty());
            assert_eq!(refresh.replicas.0.len(), 1);
            assert_eq!(refresh.replicas.0[0], state(&executor).body.replica);
            run(&executor, Command::CompleteConfiguration(Box::new(refresh))).await;
            assert!(effects(&executor).is_empty());
            run(&executor, fm_add_idle(add.clone())).await;
        }
        assert!(matches!(
            &effects(&executor)[..],
            [Effect::BuildIdle { .. }]
        ));
    }
    run(&executor, completion(&executor, &add, 0)).await;
    assert!(matches!(
        &effects(&executor)[..],
        [Effect::AddReplicaReply(_)]
    ));
    finish(&store, &executor).await;
}
