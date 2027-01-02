use super::*;
use fube_node::control::ingress::{self, Admission, Ingress, Placement};

pub(super) const PROFILE: ingress::Profile = ingress::Profile::Stateful {
    target: 2,
    minimum: 1,
};

pub(super) fn idle() -> Placement {
    Placement {
        node: NodeInstance {
            id: [5; 16],
            instance: 21,
        },
        replica: 60,
        incarnation: 70,
    }
}

#[tokio::test]
async fn promoted_primary_copies_persisted_data_to_a_non_voting_idle() {
    singleton(Scenario::Build).await;
}

#[tokio::test]
async fn admitted_secondary_receives_new_commits_without_serving_writes() {
    singleton(Scenario::Activate).await;
}

#[tokio::test]
async fn killed_pair_recovers_both_stores_without_restoring_peer_authority() {
    singleton(Scenario::RecoverPair(Recovery::AfterCatchup)).await;
}

#[tokio::test]
async fn interrupted_admission_uses_the_activated_cc_before_end() {
    singleton(Scenario::RecoverPair(Recovery::AdmissionEnd)).await;
}

#[tokio::test]
async fn interrupted_progress_reopens_both_hosts_and_fences_the_unfinished_epoch() {
    rounds(&[Stop::Progress]).await;
}

async fn rounds(stops: &'static [Stop]) {
    singleton(Scenario::RecoverPair(Recovery::Rounds(stops))).await;
}

#[tokio::test]
async fn reopened_idle_requires_a_new_build_after_losing_the_create_reply() {
    rounds(&[Stop::Idle]).await;
}

#[tokio::test]
async fn pending_open_and_build_do_not_survive_host_replacement() {
    rounds(&[Stop::Opening, Stop::Build]).await;
}

#[tokio::test]
async fn copied_idle_requires_a_new_build_before_phase2_deactivation() {
    rounds(&[Stop::Copy]).await;
}

#[tokio::test]
async fn interrupted_copy_redirect_back_queries_the_reverted_secondary() {
    rounds(&[Stop::Copy, Stop::Redirect, Stop::Redirect]).await;
}

#[tokio::test]
async fn lost_phase2_deactivate_reply_preserves_the_vote_but_requires_a_fresh_build() {
    rounds(&[Stop::Confirm]).await;
}

#[tokio::test]
async fn phase2_vote_survives_another_crash_during_the_next_progress_round() {
    rounds(&[Stop::Confirm, Stop::Progress]).await;
}

#[tokio::test]
async fn ready_peer_before_refresh_does_not_prove_catchup() {
    rounds(&[Stop::Refresh]).await;
}

#[tokio::test]
async fn lost_phase3_requires_progress_against_the_older_peer_history() {
    rounds(&[Stop::Phase3]).await;
}

#[tokio::test]
async fn lost_phase3_reply_uses_the_new_shared_history() {
    rounds(&[Stop::Deactivated]).await;
}

#[tokio::test]
async fn lost_activate_requires_another_build() {
    rounds(&[Stop::Activate]).await;
}

#[tokio::test]
async fn pending_secondary_role_change_does_not_replace_pc() {
    rounds(&[Stop::Secondary]).await;
}

#[tokio::test]
async fn lost_activate_reply_uses_the_activated_cc_as_pc() {
    rounds(&[Stop::Activated]).await;
}

#[tokio::test]
async fn pending_end_restarts_from_the_activated_cc() {
    rounds(&[Stop::End]).await;
}

#[tokio::test]
async fn lost_final_fm_reply_reopens_a_stable_pair_without_replaying_the_result() {
    rounds(&[Stop::Completed]).await;
}

#[tokio::test]
async fn redirected_progress_keeps_the_candidate_when_both_report_primary() {
    rounds(&[Stop::Redirect, Stop::Progress]).await;
}

#[tokio::test]
async fn redirected_idle_and_copy_reopen_the_former_primary() {
    rounds(&[Stop::Redirect, Stop::Idle, Stop::Copy]).await;
}

#[tokio::test]
async fn redirected_phase2_vote_survives_a_lost_reply_and_another_refresh() {
    rounds(&[Stop::Redirect, Stop::Confirm, Stop::Refresh]).await;
}

#[tokio::test]
async fn repeated_catchup_advances_peer_history_only_after_deactivation() {
    rounds(&[Stop::Phase3, Stop::Progress, Stop::Refresh, Stop::Phase3]).await;
}

#[tokio::test]
async fn lost_phase2_reply_confirms_prior_catchup_after_unequal_histories() {
    rounds(&[Stop::Phase3, Stop::Copy, Stop::Confirm]).await;
}

#[tokio::test]
async fn redirected_catchup_can_restart_before_and_after_phase3_confirmation() {
    rounds(&[Stop::Redirect, Stop::Phase3, Stop::Deactivated]).await;
}

#[tokio::test]
async fn redirected_secondary_can_restart_during_activation_and_before_end() {
    rounds(&[Stop::Redirect, Stop::Secondary, Stop::End]).await;
}

#[tokio::test]
async fn shared_phase3_history_can_redirect_back_after_host_loss() {
    rounds(&[Stop::Redirect, Stop::Deactivated, Stop::Redirect]).await;
}

#[tokio::test]
async fn recovered_pair_redirects_and_rebuilds_the_former_primary() {
    rounds(&[Stop::Redirect]).await;
}

#[tokio::test]
async fn recovered_pair_redirects_back_only_after_another_progress_round() {
    rounds(&[Stop::Redirect, Stop::Redirect]).await;
}

#[tokio::test]
async fn recovered_pair_requires_activation_and_end_before_replicating_new_writes() {
    singleton(Scenario::RecoverPair(Recovery::Complete)).await;
}

#[tokio::test]
async fn delayed_phase2_identity_reply_cannot_bypass_recovered_secondary_activation() {
    singleton(Scenario::RecoverPair(Recovery::DelayedPhase2Reply)).await;
}

pub(super) fn admission_intent(
    source: &AddInstance,
    ready: impl IntoIterator<Item = AddReplicaReply>,
) -> DoReconfiguration {
    let mut request = DoReconfiguration::default();
    let config = &mut request.configuration;
    config.service = source.service.clone();
    config.unit = source.unit.clone();
    config.unit.previous = config.unit.current;
    config.unit.current.configuration += 1;
    let mut p = source.replica.clone();
    p.previous_role = NativeReplicaRole::Primary;
    config.replicas.0.push(p);
    for reply in ready {
        assert_eq!(reply.unit, source.unit);
        let mut s = reply.replica;
        s.previous_role = NativeReplicaRole::Idle;
        s.current_role = NativeReplicaRole::Secondary;
        config.replicas.0.push(s);
    }
    for member in &mut config.replicas.0 {
        member.first_lsn = -1;
        member.last_lsn = -1;
        member.service_endpoint.clear();
        member.replication_endpoint.clear();
    }
    request
}

async fn activate(
    primary: &mut Node,
    destination: &mut Node,
    ingress: [&Ingress; 2],
    header: &GenerationHeader,
    ready: AddReplicaReply,
    diagnostics: &str,
    admission_commit: Option<i64>,
) -> i64 {
    let [from_fm, from_primary] = ingress;
    let id = ready.unit.id.guid.0;
    let source = primary.snapshot(id).committed.unwrap();
    let request_body = admission_intent(&source.body, [ready]);
    let fm = do_reconfiguration_message(&request_body, header).unwrap();
    let mut result = None;
    for replay in [false, true] {
        assert!(matches!(
            from_fm.fm(primary, &fm, false).unwrap(),
            Admission::Submitted(None)
        ));
        let until = Instant::now() + WAIT;
        let mut steps = vec![];
        let reply = loop {
            for node in [&mut *primary, &mut *destination] {
                node.drive()
                    .unwrap_or_else(|e| panic!("{e:?}: {:?}", node.activation().logs()));
                for command in node.take_command_receipts() {
                    command.result.unwrap();
                }
            }
            let mut completed = None;
            for receipt in primary.take_effect_receipts() {
                match receipt.dispatch.effect {
                    ra::Effect::UpdateConfiguration { flags, .. } => steps.push(flags),
                    ra::Effect::PeerActivate { target, body } => {
                        assert!(!replay);
                        assert_eq!(target, idle().node);
                        assert_eq!(
                            Some((body.deactivation.epoch, body.deactivation.catchup_lsn)),
                            source.primary_deactivation
                        );
                        let frame = activate_message(&body, header).unwrap();
                        from_primary
                            .peer(destination, &source.body.replica.node, &frame, false)
                            .unwrap()
                            .unwrap();
                    }
                    ra::Effect::DoReconfigurationReply(reply) => completed = Some(reply),
                    ra::Effect::QueryReplicaStatus { .. } | ra::Effect::BuildIdle { .. } => {
                        panic!("unexpected new status or build")
                    }
                    _ => {}
                }
            }
            for receipt in destination.take_effect_receipts() {
                match receipt.dispatch.effect {
                    ra::Effect::UpdateConfiguration { flags, .. } => steps.push(flags),
                    ra::Effect::PeerActivateReply { target, body } => {
                        assert_eq!(target, source.body.replica.node);
                        assert_eq!(body.unit.previous, Epoch::default());
                        assert_eq!(body.replica.current_role, NativeReplicaRole::Secondary);
                        let frame = activate_reply_message(&body, header).unwrap();
                        from_fm
                            .peer(primary, &idle().node, &frame, false)
                            .unwrap()
                            .unwrap();
                        if let Some(commit) = admission_commit {
                            crash::wait_committed(primary, id, |state| {
                                state
                                    .reconfiguration
                                    .as_ref()
                                    .is_some_and(|r| r.stage == ra::ConfigurationStage::End)
                            })
                            .await;
                            return commit;
                        }
                    }
                    _ => {}
                }
            }
            if let Some(reply) = completed {
                break reply;
            }
            assert!(
                Instant::now() < until,
                "activation stalled: {:?} {:?} {:?} {:?}",
                primary.snapshot(id).committed,
                destination.snapshot(id).committed,
                primary.activation().logs(),
                destination.activation().logs()
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        };
        if replay {
            assert_eq!(result.as_ref(), Some(&reply));
            assert!(steps.is_empty());
        } else {
            assert_eq!(
                steps,
                [
                    NativeProxyFlags::CATCH_UP,
                    NativeProxyFlags::NONE,
                    NativeProxyFlags::END_RECONFIGURATION
                ]
            );
            assert_eq!(reply.error, 0);
            assert_eq!(reply.unit.previous, Epoch::default());
            assert_eq!(reply.replicas.0.len(), 2);
            assert_eq!(
                reply.replicas.0[1].current_role,
                NativeReplicaRole::Secondary
            );
            assert_eq!(
                reply.replicas.0[0].service_endpoint,
                source.body.replica.service_endpoint
            );
            result = Some(reply);
        }
    }
    let written = request(&source.body.replica.service_endpoint, "POST", "large/9").await;
    let commit = written["commit"].as_i64().unwrap();
    let until = Instant::now() + WAIT;
    loop {
        let info = request(diagnostics, "GET", "diagnostics").await;
        assert_eq!(info["role"], "ActiveSecondary");
        assert_eq!(info["writable"], false);
        if info["provider"]["rows"]["9"] == commit {
            break;
        }
        assert!(
            Instant::now() < until,
            "new write not visible on Secondary: {info}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    response(diagnostics, "POST", "large/10", 503).await;
    commit
}

pub(super) async fn build(
    primary: &mut Node,
    admission: &ra::Admission,
    header: &GenerationHeader,
    id: ra::EntityId,
    gate: &RefuseOnce,
    scenario: &Scenario,
    primary_fixture: &Fixture,
) {
    let admit = *scenario != Scenario::Build;
    let fixture = Fixture::new(2);
    let work = fixture.0.join("data");
    let db = fixture.0.join("ra.sqlite");
    let identity = Identity {
        deployment: "local".into(),
        node: "node2".into(),
    };
    let store = Arc::new(if matches!(scenario, Scenario::RecoverPair(_)) {
        ra::RestartBinding {
            deployment: identity.deployment.clone(),
            local: idle().node,
            fm: primary.fm_session(),
        }
        .create_new(&db, Default::default())
        .await
        .unwrap()
    } else {
        Store::create_new(&db, identity.clone(), Default::default())
            .await
            .unwrap()
    });
    let mut options = Options::new(fixture.0.clone());
    options.profile = Profile::PersistedStatefulPair;
    options.service_package_version_instance = Some(1);
    options.persisted_work_directory = Some(work.clone());
    let mut destination = Node::new(
        Activation::new(options).unwrap(),
        store.clone(),
        ra::Admission {
            local_node: idle().node,
            ..admission.clone()
        },
        Default::default(),
    )
    .unwrap();
    destination.bind_peer(admission.local_node.clone()).unwrap();
    destination
        .start(&fixture.0.join("pkg"), "fabric:/Local", &[])
        .unwrap();
    drive_until(&mut destination, |n| n.package_registration().registered).await;
    let source = primary.snapshot(id).committed.unwrap();
    let admission_commit = if *scenario == Scenario::RecoverPair(Recovery::AdmissionEnd) {
        // No writes during admission. Copy the marker with the initial Idle.
        Some(
            request(&source.body.replica.service_endpoint, "POST", "large/9").await["commit"]
                .as_i64()
                .unwrap(),
        )
    } else {
        None
    };
    let owner = Placement {
        node: admission.local_node.clone(),
        replica: source.body.replica.id,
        incarnation: source.body.replica.instance,
    };
    let partition = source.body.unit.id.clone();
    let from_fm = Ingress::new(
        PROFILE,
        true,
        partition.clone(),
        admission.fm_source.clone(),
        owner.clone(),
        vec![idle()],
    )
    .unwrap();
    let from_primary = Ingress::new(
        PROFILE,
        false,
        partition.clone(),
        admission.fm_source.clone(),
        idle(),
        vec![owner],
    )
    .unwrap();
    let mut add = (*source.body).clone();
    add.replica = Replica {
        node: idle().node,
        id: idle().replica,
        instance: idle().incarnation,
        current_role: NativeReplicaRole::Idle,
        state: NativeReplicaState::InBuild,
        version: add.service.version.clone(),
        ..Default::default()
    };
    let message = add_replica_message(&add, header).unwrap();
    let mut ready = None;
    let mut creates = 0;
    let mut builds = 0;
    for replay in [false, true] {
        assert!(matches!(
            from_fm.fm(primary, &message, false).unwrap(),
            Admission::Submitted(None)
        ));
        let until = Instant::now() + WAIT;
        let result = loop {
            for node in [&mut *primary, &mut destination] {
                node.drive()
                    .unwrap_or_else(|e| panic!("{e:?}: {:?}", node.activation().logs()));
                for command in node.take_command_receipts() {
                    command.result.unwrap();
                }
            }
            let mut result = None;
            for receipt in primary.take_effect_receipts() {
                match receipt.dispatch.effect {
                    ra::Effect::PeerCreateReplica { target, body } => {
                        assert_eq!(target, idle().node);
                        assert_eq!(body.replica.0, add);
                        assert_eq!(
                            Some((body.deactivation.epoch, body.deactivation.catchup_lsn)),
                            source.primary_deactivation
                        );
                        creates += 1;
                        let frame = create_replica_message(&body, header).unwrap();
                        from_primary
                            .peer(&mut destination, &admission.local_node, &frame, false)
                            .unwrap()
                            .unwrap();
                    }
                    ra::Effect::BuildIdle { replica, .. } => {
                        assert!(!replica.replication_endpoint.is_empty());
                        assert_eq!(replica.state, NativeReplicaState::InBuild);
                        builds += 1;
                    }
                    ra::Effect::AddReplicaReply(reply) => result = Some(reply),
                    _ => {}
                }
            }
            for receipt in destination.take_effect_receipts() {
                if let ra::Effect::PeerCreateReplicaReply { target, body } = receipt.dispatch.effect
                {
                    assert_eq!(target, admission.local_node);
                    assert_eq!(body.error, 0);
                    assert_eq!(body.replica.state, NativeReplicaState::InBuild);
                    assert_eq!(builds, 0);
                    assert!(result.is_none());
                    gate.armed.store(true, Ordering::SeqCst);
                    let frame = create_replica_reply_message(&body, header).unwrap();
                    from_fm
                        .peer(primary, &idle().node, &frame, false)
                        .unwrap()
                        .unwrap();
                }
            }
            if let Some(reply) = result {
                break reply;
            }
            assert!(
                Instant::now() < until,
                "pair stalled {:?} {:?} {:?} {:?}",
                primary.snapshot(id).committed,
                destination.snapshot(id).committed,
                primary.activation().logs(),
                destination.activation().logs()
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        };
        assert_eq!(result.error, 0);
        assert_eq!(result.replica.current_role, NativeReplicaRole::Idle);
        assert_eq!(result.replica.state, NativeReplicaState::Ready);
        assert_eq!((creates, builds), (1, 1));
        if replay {
            assert_eq!(ready.as_ref(), Some(&result));
        }
        ready = Some(result);
    }
    assert!(!gate.armed.load(Ordering::SeqCst));
    let logs = destination.activation().logs();
    let diagnostics = logs
        .iter()
        .find_map(|line| line.strip_prefix("LOCAL_TXN_IDLE "))
        .unwrap();
    let expected = request(&source.body.replica.service_endpoint, "GET", "service").await;
    let info = request(diagnostics, "GET", "diagnostics").await;
    assert_eq!(info["role"], "IdleSecondary");
    assert_eq!(info["writable"], false);
    assert_eq!(
        info["access"],
        serde_json::json!(["NotPrimary", "NotPrimary"])
    );
    assert_eq!(info["partition"], expected["partition"]);
    assert_eq!(info["provider"]["id"], expected["provider"]["id"]);
    assert_ne!(info["pid"], expected["pid"]);
    assert_eq!(info["settings"]["storage"], "ktl");
    let provider = &info["provider"];
    for key in ["7", "8"] {
        let version = expected["provider"]["rows"][key].as_i64().unwrap();
        assert!(
            provider["rebuilt"][key] == version || provider["replayed"][key] == version,
            "{info}"
        );
    }
    response(diagnostics, "POST", "large/9", 503).await;
    response(diagnostics, "GET", "service", 503).await;
    if admit {
        let commit = activate(
            primary,
            &mut destination,
            [&from_fm, &from_primary],
            header,
            ready.unwrap(),
            diagnostics,
            admission_commit,
        )
        .await;
        if let Scenario::RecoverPair(recovery) = scenario {
            crash::recover_pair(
                (primary, &gate.inner, primary_fixture),
                (&mut destination, &store, &fixture),
                id,
                commit,
                *recovery,
            )
            .await;
            return;
        }
    }
    destination.close(partition, ra::CloseMode::Close).unwrap();
    drive_until(&mut destination, |n| {
        n.execution_quiescent() && n.snapshot(id).committed.is_some_and(|s| s.down_standby())
    })
    .await;
    if admit {
        let down = destination.snapshot(id).committed.unwrap();
        let members = &down.persisted_membership().unwrap().replicas.0;
        assert!(members[0].service_endpoint.is_empty());
        assert!(members[0].replication_endpoint.is_empty());
        assert_eq!((members[0].first_lsn, members[0].last_lsn), (-1, -1));
        assert_eq!(members[1], down.body.replica);
    }
    assert!(!destination.terminate().unwrap());
    drive_until(&mut destination, Node::quiescent).await;
    assert!(destination.terminate().unwrap());
    drive_until(&mut destination, Node::quiescent).await;
    destination.close_executor(WAIT).await.unwrap();
    assert!(store.close().await.unwrap().is_clean());
    drop(destination);
    drop(store);
    let mut store = Store::open_existing(&db, identity, Default::default())
        .await
        .unwrap();
    let mut loaded = ra::StandbyDiscovery::load(
        &NodeInstance {
            instance: 22,
            ..idle().node
        },
        primary.fm_session(),
        NodeDescription::default(),
        &mut store,
        Default::default(),
    )
    .await
    .unwrap();
    assert!(loaded.registration().any_replica_found);
    let history = loaded.rebuild_history(id).unwrap();
    assert_eq!(
        Some((history.epoch, history.catchup_lsn)),
        source.primary_deactivation
    );
    if admit {
        loaded
            .node_up_ack(
                &admission.fm_source,
                header,
                &NodeUpAck {
                    activated: false,
                    activation_sequence: 1,
                    ..Default::default()
                },
                0,
            )
            .unwrap();
        let report = loaded.take_report(0).unwrap().unwrap();
        let members = &report.replicas.0[0].replicas.0;
        assert_eq!(members.len(), 2);
        assert_eq!(
            members[0].description.current_role,
            NativeReplicaRole::Secondary
        );
        assert_eq!(members[1].description.node, admission.local_node);
        assert_eq!(
            members[1].description.current_role,
            NativeReplicaRole::Primary
        );
    }
    drop(loaded);
    assert!(store.close().await.unwrap().is_clean());
}
