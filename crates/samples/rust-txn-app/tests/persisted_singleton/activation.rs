use super::*;

pub(super) async fn ignored(node: &mut Node, token: u64) {
    let until = Instant::now() + WAIT;
    loop {
        node.drive().unwrap();
        assert!(node.take_effect_receipts().is_empty());
        for receipt in node.take_command_receipts() {
            if receipt.id == token {
                assert_eq!(receipt.result.unwrap(), ra::Disposition::IgnoredStale);
                return;
            }
            receipt.result.unwrap();
        }
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

pub(super) enum Mode {
    Complete,
    Delayed(Box<DeactivateReply>),
    Interrupt(Stop),
}

pub(super) async fn finish(
    p: &mut Node,
    s: &mut Node,
    [from_s, from_p]: [&Ingress; 2],
    header: &GenerationHeader,
    intent: &DoReconfiguration,
    phase3: &Deactivate,
    mode: Mode,
) -> Result<ConfigurationReply, Withheld> {
    let config = &phase3.configuration;
    let id = config.unit.id.guid.0;
    let [primary, secondary] = config.replicas.0.as_slice() else {
        unreachable!()
    };
    let p_node = &primary.node;
    let s_node = &secondary.node;
    let fm = do_reconfiguration_message(intent, header).unwrap();
    let deactivate = deactivate_message(phase3, header).unwrap();
    let mut steps = vec![];
    let overtaken = matches!(mode, Mode::Delayed(_));
    if let Mode::Delayed(ref earlier) = mode {
        // The old identity-only reply is wire-identical. Withhold Phase 3
        // so the destination must check and install history from Activate.
        let frame = deactivate_reply_message(earlier, header).unwrap();
        from_s.peer(p, s_node, &frame, false).unwrap().unwrap();
    } else {
        from_p.peer(s, p_node, &deactivate, false).unwrap().unwrap();
    }
    let mut activation = None;
    let mut answer = None;
    let mut result = None;
    let until = Instant::now() + WAIT;
    loop {
        for node in [&mut *p, &mut *s] {
            node.drive()
                .unwrap_or_else(|e| panic!("{steps:?}: {e:?}: {:?}", node.activation().logs()));
            for receipt in node.take_command_receipts() {
                receipt.result.unwrap();
            }
        }
        for receipt in s.take_effect_receipts() {
            match receipt.dispatch.effect {
                ra::Effect::PeerDeactivateReply { target, body } => {
                    assert_eq!(&target, p_node);
                    let state = s.snapshot(id).committed.unwrap();
                    assert_eq!(state.body.replica.current_role, NativeReplicaRole::Idle);
                    assert_eq!(
                        state.primary_deactivation,
                        Some((config.unit.current, primary.last_lsn))
                    );
                    if matches!(mode, Mode::Interrupt(Stop::Deactivated)) {
                        return Err(Withheld::Confirmed(body));
                    }
                    let frame = deactivate_reply_message(&body, header).unwrap();
                    from_s.peer(p, s_node, &frame, false).unwrap().unwrap();
                }
                ra::Effect::UpdateConfiguration { flags, body, .. } => {
                    assert_eq!(flags, NativeProxyFlags::NONE);
                    assert_eq!(body.as_ref(), config);
                    assert_eq!(
                        s.snapshot(id).committed.unwrap().primary_deactivation,
                        Some((config.unit.current, primary.last_lsn))
                    );
                    steps.push("secondary");
                }
                ra::Effect::PeerActivateReply { target, body } => {
                    assert_eq!(&target, p_node);
                    let state = s.snapshot(id).committed.unwrap();
                    assert_eq!(body.unit.previous, Epoch::default());
                    assert_eq!(body.replica, state.body.replica);
                    assert_eq!(body.replica.current_role, NativeReplicaRole::Secondary);
                    assert!(state.intermediate_configuration.is_none());
                    if matches!(mode, Mode::Interrupt(Stop::Activated)) {
                        return Err(Withheld::Activated(body));
                    }
                    if answer.is_none() {
                        // Lose the reply, then replay the exact request. Do not
                        // repeat the role callback or complete the Primary early.
                        response(&primary.service_endpoint, "POST", "large/10", 503).await;
                        let mut wrong = (*body).clone();
                        wrong.replica.replication_endpoint.clear();
                        let token = p.activate_reply_from_peer(wrong, s_node, header).unwrap();
                        ignored(p, token).await;
                        assert_eq!(
                            p.snapshot(id).committed.unwrap().pair_recovery_stage(),
                            Some(ra::PairRecoveryStage::Activate)
                        );
                        let token = from_p.peer(s, p_node, &deactivate, false).unwrap().unwrap();
                        ignored(s, token).await;
                        answer = Some(body);
                        from_p
                            .peer(s, p_node, activation.as_ref().unwrap(), false)
                            .unwrap()
                            .unwrap();
                        continue;
                    }
                    assert_eq!(answer.as_ref(), Some(&body));
                    let reply = activate_reply_message(&body, header).unwrap();
                    from_s.peer(p, s_node, &reply, false).unwrap().unwrap();
                    if matches!(mode, Mode::Interrupt(Stop::End)) {
                        return Err(before_dispatch(p, id, ra::PairRecoveryStage::End).await);
                    }
                    steps.push("activated");
                }
                _ => {}
            }
        }
        for receipt in p.take_effect_receipts() {
            match receipt.dispatch.effect {
                ra::Effect::PeerActivate { target, body } => {
                    assert_eq!(&target, s_node);
                    assert_eq!(body.configuration, *config);
                    assert_eq!(body.deactivation, phase3.deactivation);
                    assert_eq!(
                        s.snapshot(id).committed.unwrap().primary_deactivation
                            == Some((config.unit.current, primary.last_lsn)),
                        !overtaken
                    );
                    assert!(p
                        .snapshot(id)
                        .committed
                        .unwrap()
                        .unconfirmed_peer_history
                        .is_some());
                    let mut wrong = (*body).clone();
                    wrong.deactivation.catchup_lsn += 1;
                    assert!(s.activate_replica_from_peer(wrong, p_node, header).is_err());
                    if matches!(mode, Mode::Interrupt(Stop::Activate)) {
                        return Err(Withheld::Activate(body));
                    }
                    let frame = activate_message(&body, header).unwrap();
                    from_p.peer(s, p_node, &frame, false).unwrap().unwrap();
                    if matches!(mode, Mode::Interrupt(Stop::Secondary)) {
                        return Err(before_dispatch(s, id, ra::PairRecoveryStage::Secondary).await);
                    }
                    activation = Some(frame);
                    steps.push("activate");
                }
                ra::Effect::UpdateConfiguration { flags, body, .. } => {
                    assert_eq!(flags, NativeProxyFlags::END_RECONFIGURATION);
                    assert_eq!(body.as_ref(), config);
                    assert!(p
                        .snapshot(id)
                        .committed
                        .unwrap()
                        .unconfirmed_peer_history
                        .is_none());
                    steps.push("end");
                }
                ra::Effect::DoReconfigurationReply(reply) => {
                    assert_eq!(steps, ["activate", "secondary", "activated", "end"]);
                    let state = p.snapshot(id).committed.unwrap();
                    assert_eq!(reply.error, 0);
                    assert_eq!(reply.unit, state.body.unit);
                    assert_eq!(reply.unit.previous, Epoch::default());
                    assert_eq!(
                        reply.replicas,
                        state.persisted_membership().unwrap().replicas
                    );
                    assert_eq!(reply.replicas.0[1], answer.as_ref().unwrap().replica);
                    assert!(state.intermediate_configuration.is_none());
                    if matches!(mode, Mode::Interrupt(Stop::Completed)) {
                        return Err(Withheld::FmReply);
                    }
                    if let Some(original) = result {
                        assert_eq!(original, reply);
                        return Ok(reply);
                    }
                    result = Some(reply);
                    from_s.fm(p, &fm, false).unwrap();
                }
                ra::Effect::BuildIdle { .. } | ra::Effect::QueryReplicaStatus { .. } => {
                    panic!("completed recovery work was repeated")
                }
                _ => {}
            }
        }
        assert!(
            Instant::now() < until,
            "activation stalled {steps:?}: {:?} {:?} {:?} {:?}",
            p.snapshot(id).committed.unwrap().pair_recovery_stage(),
            s.snapshot(id).committed.unwrap().pair_recovery_stage(),
            p.activation().logs(),
            s.activation().logs()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

pub(super) async fn replicate(primary: &str, secondary: &str, recovered: i64) {
    let read = request(primary, "GET", "service").await;
    assert_eq!(read["provider"]["rows"]["9"], recovered);
    assert_eq!(read["access"], serde_json::json!(["Granted", "Granted"]));
    let version = request(primary, "POST", "large/10").await["commit"]
        .as_i64()
        .unwrap();
    assert!(version > recovered);
    let until = Instant::now() + WAIT;
    loop {
        let info = request(secondary, "GET", "diagnostics").await;
        assert_eq!(info["role"], "ActiveSecondary");
        assert_eq!(info["writable"], false);
        if info["provider"]["rows"]["10"] == version {
            break;
        }
        assert!(
            Instant::now() < until,
            "missing post-recovery replication: {info}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
