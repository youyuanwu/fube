use super::*;

async fn repair(executor: &Executor, hooks: &Hooks, promoted: bool) -> AddReplica {
    if promoted {
        failover_update::promote_three(executor).await;
    } else {
        remove_third_secondary(executor, hooks).await;
    }
    let primary = state(executor);
    let mut add = fm_idle_request(&primary);
    add.replica.id += 100;
    add.replica.instance += 100;
    add.replica.node.instance += 1;
    executor
        .replace_peer_after_fencing(&peer_source(), add.replica.node.clone())
        .unwrap();
    run(executor, fm_add_idle(add.clone())).await;
    assert!(matches!(
        effects(executor).as_slice(),
        [Effect::PeerCreateReplica { .. }]
    ));
    add
}

fn successor(old: &AddReplica) -> AddReplica {
    let mut add = old.clone();
    add.replica.node.instance += 1;
    add.replica.id += 1;
    add.replica.instance += 1;
    add
}

fn opened(add: &AddReplica) -> Command {
    let mut replica = add.replica.clone();
    replica.replication_endpoint = format!("127.0.0.1:{}", 12300 + replica.node.instance);
    Command::CreateReplicaReply {
        source: replica.node.clone(),
        generation: generation_header(admission().generation.generation),
        body: Box::new(CreateReplicaReply {
            unit: add.unit.clone(),
            replica,
            error: 0,
        }),
    }
}

async fn open(executor: &Executor, add: &AddReplica) -> BuildCompletion {
    run(executor, opened(add)).await;
    let actions = effects(executor);
    let [Effect::BuildIdle { body, replica, .. }] = actions.as_slice() else {
        panic!("missing repair Build: {actions:?}")
    };
    BuildCompletion {
        unit: body.unit.clone(),
        local: body.replica.clone(),
        remote: (**replica).clone(),
        error: 0,
        detail: Default::default(),
    }
}

async fn reject(executor: &Executor, command: Command) {
    let before = state(executor);
    let result = executor.submit(command).unwrap().wait(WAIT).await;
    assert!(
        matches!(
            result,
            Err(Failure::Unsupported(_) | Failure::Admission(_)) | Ok(Disposition::IgnoredStale)
        ),
        "{result:?}"
    );
    assert!(effects(executor).is_empty());
    assert_eq!(state(executor), before);
}

fn pending_drop(add: &AddReplica) -> RemoveReplica {
    let mut down = add.clone();
    down.replica.up = false;
    down.replica.current_role = NativeReplicaRole::None;
    down.replica.state = NativeReplicaState::Dropped;
    down
}

#[tokio::test]
async fn fm_down_descriptor_removes_only_the_exact_opened_repair_idle() {
    let (store, executor, hooks) = setup(WAIT).await;
    let add = repair(&executor, &hooks, false).await;
    let down = pending_drop(&add);
    reject(&executor, fm_remove_idle(down.clone())).await;
    let mut completion = open(&executor, &add).await;
    for change in [
        |r: &mut Replica| r.id += 1,
        |r: &mut Replica| r.instance += 1,
        |r: &mut Replica| r.current_role = NativeReplicaRole::Secondary,
        |r: &mut Replica| r.up = true,
    ] {
        let mut changed = down.clone();
        change(&mut changed.replica);
        reject(&executor, fm_remove_idle(changed)).await;
    }
    run(&executor, fm_remove_idle(down.clone())).await;
    let cleanup = effects(&executor);
    completion.remote.state = NativeReplicaState::Dropped;
    assert!(matches!(cleanup.as_slice(),
        [Effect::RemoveIdle { replica, .. }] if **replica == completion.remote));
    reject(&executor, fm_remove_idle(add)).await;
    run(&executor, fm_remove_idle(down)).await;
    assert_eq!(effects(&executor), cleanup);
    run(
        &executor,
        Command::CompleteRemoval(Box::new(completion.clone())),
    )
    .await;
    assert!(matches!(effects(&executor).as_slice(),
        [Effect::RemoveReplicaReply(r)] if r.replica == completion.remote));
    finish(&store, &executor).await;
}

#[tokio::test]
async fn fm_removal_retry_requires_the_exact_pending_lifetime() {
    let (store, executor, hooks) = setup(WAIT).await;
    let old = repair(&executor, &hooks, true).await;
    let mut completion = open(&executor, &old).await;
    let retry = || fm_remove_idle(pending_drop(&old));
    run(&executor, retry()).await;
    let original = effects(&executor);
    assert!(matches!(original.as_slice(), [Effect::RemoveIdle { .. }]));
    let pending = state(&executor);
    reject(&executor, fm_remove_idle(old.clone())).await;
    run(&executor, retry()).await;
    assert_eq!(effects(&executor), original);
    assert!(
        state(&executor)
            .pending_repair_removal()
            .unwrap()
            .fm_operation
            .unwrap()
            > pending
                .pending_repair_removal()
                .unwrap()
                .fm_operation
                .unwrap()
    );
    completion.remote.state = NativeReplicaState::Dropped;
    run(
        &executor,
        Command::CompleteRemoval(Box::new(completion.clone())),
    )
    .await;
    let reply = effects(&executor);
    assert!(
        matches!(reply.as_slice(), [Effect::RemoveReplicaReply(r)] if r.replica == completion.remote)
    );
    run(&executor, retry()).await;
    assert_eq!(effects(&executor), removal_echo(&pending_drop(&old)));

    // The next failed repair shares the epoch, but neither the old FM
    // retry nor a late success can complete its pending removal.
    let next = successor(&old);
    executor
        .replace_peer_after_fencing(&old.replica.node, next.replica.node.clone())
        .unwrap();
    run(&executor, fm_add_idle(next.clone())).await;
    effects(&executor);
    let mut current = open(&executor, &next).await;
    run(&executor, fm_remove_idle(pending_drop(&next))).await;
    let pending = effects(&executor);
    assert!(matches!(pending.as_slice(), [Effect::RemoveIdle { .. }]));
    reject(&executor, retry()).await;
    reject(&executor, Command::CompleteRemoval(Box::new(completion))).await;
    run(&executor, fm_remove_idle(pending_drop(&next))).await;
    assert_eq!(effects(&executor), pending);
    current.remote.state = NativeReplicaState::Dropped;
    run(
        &executor,
        Command::CompleteRemoval(Box::new(current.clone())),
    )
    .await;
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::RemoveReplicaReply(r)] if r.replica == current.remote
    ));
    finish(&store, &executor).await;
}

#[tokio::test]
async fn repeated_rap_errors_require_fresh_fm_retries_for_the_same_repair() {
    let (store, executor, hooks) = setup(WAIT).await;
    let old = repair(&executor, &hooks, false).await;
    let mut completion = open(&executor, &old).await;
    completion.remote.state = NativeReplicaState::Dropped;
    let down = pending_drop(&old);
    run(&executor, fm_remove_idle(down.clone())).await;
    let original = effects(&executor);
    assert!(matches!(original.as_slice(), [Effect::RemoveIdle { .. }]));
    let mut intent = state(&executor)
        .pending_repair_removal()
        .unwrap()
        .fm_operation
        .unwrap();
    for error in [-991, -992] {
        completion.error = error;
        run(
            &executor,
            Command::CompleteRemoval(Box::new(completion.clone())),
        )
        .await;
        assert!(effects(&executor).is_empty());
        let failed = state(&executor);
        let removal = failed.pending_repair_removal().unwrap();
        assert_eq!(removal.result, Some(error));
        assert_eq!(removal.fm_operation, Some(intent));
        assert_eq!(removal.rap_operation, None);
        let mut changed = down.clone();
        changed.replica.instance += 1;
        reject(&executor, fm_remove_idle(changed)).await;
        run(&executor, fm_remove_idle(down.clone())).await;
        assert_eq!(effects(&executor), original);
        let current = state(&executor);
        let retry = current.pending_repair_removal().unwrap();
        assert_eq!(retry.result, None);
        assert_eq!(retry.fm_request.as_deref(), Some(&down));
        assert!(retry.fm_operation.unwrap() > intent);
        intent = retry.fm_operation.unwrap();
    }
    completion.error = 0;
    run(&executor, Command::CompleteRemoval(Box::new(completion))).await;
    assert!(matches!(
        effects(&executor).as_slice(),
        [Effect::RemoveReplicaReply(_)]
    ));
    assert!(state(&executor).pending_repair_removal().is_none());
    reject(&executor, fm_remove_idle(old)).await;
    finish(&store, &executor).await;
}

#[tokio::test]
async fn retired_repair_idle_is_replaced_only_by_a_fresh_fm_add() {
    for promoted in [true, false] {
        let (store, executor, hooks) = setup(WAIT).await;
        let old = repair(&executor, &hooks, promoted).await;
        let build = open(&executor, &old).await;
        let next = successor(&old);
        run(&executor, fm_remove_idle(old.clone())).await;
        assert!(matches!(
            effects(&executor).as_slice(),
            [Effect::RemoveIdle { .. }]
        ));
        let mut removal = build.clone();
        removal.remote.state = NativeReplicaState::Dropped;
        run(
            &executor,
            Command::CompleteRemoval(Box::new(removal.clone())),
        )
        .await;
        let reply = effects(&executor);
        assert!(
            matches!(reply.as_slice(), [Effect::RemoveReplicaReply(r)] if r.replica == removal.remote)
        );
        reject(&executor, fm_add_idle(next.clone())).await;
        run(&executor, fm_remove_idle(old.clone())).await;
        assert_eq!(effects(&executor), removal_echo(&old));
        let before = state(&executor);
        executor
            .replace_peer_after_fencing(&old.replica.node, next.replica.node.clone())
            .unwrap();
        reject(
            &executor,
            Command::CreateRemoteIdle {
                unit: next.unit.id.clone(),
                replica: next.replica.clone(),
            },
        )
        .await;
        for case in 0..4 {
            let mut bad = next.clone();
            match case {
                0 => bad.replica.id = old.replica.id,
                1 => bad.replica.instance = old.replica.instance,
                2 => bad.replica.state = NativeReplicaState::Ready,
                _ => bad.service.instance += 1,
            }
            reject(&executor, fm_add_idle(bad)).await;
        }
        run(&executor, fm_add_idle(next.clone())).await;
        let create = effects(&executor);
        assert!(
            matches!(create.as_slice(), [Effect::PeerCreateReplica { target, .. }] if target == &next.replica.node)
        );
        let pending = state(&executor);
        assert!(pending.remote_idle(&old.replica.node).is_none());
        let fresh = pending.remote_idle(&next.replica.node).unwrap();
        assert_eq!(fresh.fm_request.as_deref(), Some(&next));
        assert!(fresh.fm_operation.is_some());
        assert_ne!(
            fresh.fm_operation,
            before.remote_idle(&old.replica.node).unwrap().fm_operation
        );
        assert_eq!(pending.remote_idles.len(), before.remote_idles.len());
        run(&executor, fm_add_idle(next.clone())).await;
        assert_eq!(effects(&executor), create);
        let current = open(&executor, &next).await;
        for late in [
            opened(&old),
            Command::CompleteBuild(Box::new(build.clone())),
            Command::CompleteRemoval(Box::new(removal)),
            fm_remove_idle(old.clone()),
            fm_add_idle(old),
        ] {
            reject(&executor, late).await;
        }
        run(&executor, Command::CompleteBuild(Box::new(current))).await;
        let replies = effects(&executor);
        let [Effect::AddReplicaReply(reply)] = replies.as_slice() else {
            panic!("missing Add reply")
        };
        let mut config = before.configuration.clone().unwrap();
        config.unit.previous = config.unit.current;
        config.unit.current.configuration += 1;
        for r in &mut config.replicas.0 {
            r.previous_role = r.current_role;
        }
        let mut ready = reply.replica.clone();
        ready.previous_role = NativeReplicaRole::Idle;
        ready.current_role = NativeReplicaRole::Secondary;
        config.replicas.0.push(ready);
        let mut stale = config.clone();
        let old_member = stale.replicas.0.last_mut().unwrap();
        old_member.node = build.remote.node;
        old_member.id = build.remote.id;
        old_member.instance = build.remote.instance;
        old_member.replication_endpoint = build.remote.replication_endpoint;
        reject(&executor, reconfigure(stale)).await;
        complete_restoration(&executor, &hooks, config).await;
        assert_eq!(
            state(&executor)
                .configuration
                .as_ref()
                .unwrap()
                .replicas
                .0
                .len(),
            3
        );
        finish(&store, &executor).await;
    }
}

#[tokio::test]
async fn rebinding_alone_cannot_supersede_a_repair_idle() {
    for promoted in [true, false] {
        for stage in ["building", "ready", "removing", "failed", "unopened"] {
            let (store, executor, hooks) = setup(WAIT).await;
            let old = repair(&executor, &hooks, promoted).await;
            if stage == "unopened" {
                run(&executor, fm_remove_idle(old.clone())).await;
                assert!(
                    matches!(effects(&executor).as_slice(), [Effect::RemoveReplicaReply(r)] if r.replica == old.replica)
                );
            } else {
                let mut event = open(&executor, &old).await;
                if stage == "ready" {
                    run(&executor, Command::CompleteBuild(Box::new(event))).await;
                    effects(&executor);
                } else if stage != "building" {
                    run(&executor, fm_remove_idle(old.clone())).await;
                    effects(&executor);
                    if stage == "failed" {
                        event.remote.state = NativeReplicaState::Dropped;
                        event.error = -991;
                        run(&executor, Command::CompleteRemoval(Box::new(event))).await;
                        assert!(effects(&executor).is_empty());
                    }
                }
            }
            let next = successor(&old);
            executor
                .replace_peer_after_fencing(&old.replica.node, next.replica.node.clone())
                .unwrap();
            reject(&executor, fm_add_idle(next)).await;
            finish(&store, &executor).await;
        }
    }
}
