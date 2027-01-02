use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Redirect {
    RecommenderFirst,
    SelectedFirst,
    Held,
    Reserved,
    Rebound,
    Superseded,
}

async fn wait_for(
    b: &mut Participant,
    c: &mut Participant,
    kind: ActionKind,
) -> Result<PendingAction> {
    pump(b, c, |host, _| {
        host.owner
            .control()
            .offers()
            .first()
            .is_some_and(|a| a.kind == kind)
    })
    .await?;
    Ok(b.owner.control().offers().remove(0))
}

async fn recommendation(b: &mut Participant, c: &mut Participant) -> Result<Configuration> {
    let action = wait_for(b, c, ActionKind::ChangeConfiguration).await?;
    b.write_action(&action).await?;
    let frame =
        b.fm.receive(wire::deadline())
            .await?
            .ok_or("missing recommendation")?;
    let (change, owner) = decode_change_configuration(&frame.message).map_err(err)?;
    assert_eq!(owner, Owner::Fm);
    Ok(change)
}

async fn cross_retry(b: &mut Participant, c: &mut Participant) -> Result<()> {
    tokio::time::sleep(fube_node::local::QUALIFICATION_RETRY_INTERVAL).await;
    pump(b, c, |p, v| {
        !p.owner.pending().executing && !v.owner.pending().executing
    })
    .await?;
    assert!(b.owner.pending().actions.is_empty());
    assert!(c.owner.pending().actions.is_empty());
    Ok(())
}

async fn inventory(host: &mut Participant, expected: &ra::EntityState) -> Result<()> {
    let unit = host.inventory().await?.ok_or("missing E1 inventory")?;
    assert_eq!(host.owner.pending().uploads, 0);
    assert_eq!(
        host.owner.control().generation_state().send,
        host.launch.generation.number
    );
    assert_eq!(unit.unit, expected.body.unit);
    assert_eq!(unit.service, expected.body.service);
    assert!(!unit.report_from_primary && !unit.local_deleted);
    assert_eq!(unit.intermediate, Epoch::default());
    assert_eq!(unit.replicas.0.len(), 3);
    for replica in &expected.configuration.as_ref().unwrap().replicas.0 {
        let mut projected = replica.clone();
        projected.first_lsn = -1;
        projected.last_lsn = -1;
        assert!(unit
            .replicas
            .0
            .iter()
            .any(|info| info.description == projected
                && info.intermediate_role == NativeReplicaRole::None));
    }
    Ok(())
}

async fn applied(b: &mut Participant, c: &mut Participant, last: i64) -> Result<()> {
    pump(b, c, |host, _| {
        idle_observation(host.owner.control()).is_some_and(|observation| {
            let provider = observation.provider;
            provider.last == last
                && !provider.copy_in_progress
                && provider.results.get("primary-write") == Some(&1)
                && (last == 1 || provider.results.get("primary-write-2") == Some(&2))
        })
    })
    .await
}

pub(super) async fn exercise(
    b: &mut Participant,
    c: &mut Participant,
    ledger: &mut Ledger,
    first: DoReconfiguration,
    cut: Redirect,
) -> Result<()> {
    let queried = first_election(b, c, &first).await?;
    if matches!(cut, Redirect::Held | Redirect::Reserved) {
        return refuse_undelivered(b, c, cut).await;
    }
    let report = recommendation(b, c).await?;
    ledger
        .change_configuration(1, report.clone(), Instant::now())?
        .ok_or("redirect rejected")?;
    let next = ledger.swap.as_ref().unwrap().body.clone();
    let before = b.owner.control().snapshot().committed.unwrap();
    check_redirect(&before, &queried, &first, &report, &next)?;
    negotiate(b, c, &before, &queried, cut).await?;
    match cut {
        Redirect::Rebound => {
            close_pair(b, c).await?;
            reconnect_pair(b, c).await?;
            assert!(!b.owner.inventory_ready());
            assert!(b.owner.activate_fm(b.fm_id).is_err());
            return Ok(());
        }
        Redirect::Superseded => return refuse_superseded(b, c, &next).await,
        Redirect::SelectedFirst => {
            c.owner.activate_fm(c.fm_id)?;
            b.owner.activate_fm(b.fm_id)?;
            cross_retry(b, c).await?;
        }
        Redirect::RecommenderFirst => {
            b.owner.activate_fm(b.fm_id)?;
            c.owner.activate_fm(c.fm_id)?;
        }
        Redirect::Held | Redirect::Reserved => unreachable!(),
    }
    assert_eq!(
        c.owner
            .control()
            .snapshot()
            .committed
            .unwrap()
            .progress_query,
        queried.progress_query
    );
    assert_eq!(
        b.owner.control().snapshot().committed.unwrap().swap,
        before.swap
    );
    assert_eq!(b.calls("role Primary"), 0);
    assert_eq!(c.calls("role Primary"), 0);
    assert!(ledger.placements[2].endpoint.is_none());
    b.input(do_reconfiguration_message(&first, &b.launch.generation).map_err(err)?)
        .await?;
    let replay = recommendation(b, c).await?;
    assert_eq!(replay, report);
    assert!(ledger
        .change_configuration(1, replay, Instant::now())?
        .is_none());
    assert_eq!(ledger.swap.as_ref().unwrap().body, next);
    assert_eq!(
        b.owner.control().snapshot().committed.unwrap().swap,
        before.swap
    );
    complete_redirect(b, c, ledger, &next).await
}

async fn first_election(
    b: &mut Participant,
    c: &mut Participant,
    first: &DoReconfiguration,
) -> Result<Arc<ra::EntityState>> {
    let action = wait_for(c, b, ActionKind::GetLsnReply).await?;
    assert!(!b.owner.inventory_ready());
    c.dispatch(Some(b), action).await?;
    let queried = c.owner.control().snapshot().committed.unwrap();
    let query = queried.progress_query.as_ref().ok_or("missing E1 query")?;
    assert_eq!(query.source, b.launch.node);
    assert_eq!(query.request.unit, first.configuration.unit);
    let reply = query.reply.as_ref().ok_or("missing E1 reply")?;
    let selected = &reply.replica.replica;
    assert_eq!((selected.first_lsn, selected.last_lsn), (1, 1));
    Ok(queried)
}

async fn refuse_undelivered(b: &mut Participant, c: &mut Participant, cut: Redirect) -> Result<()> {
    let action = wait_for(b, c, ActionKind::ChangeConfiguration).await?;
    let held = b.owner.pending().actions;
    if cut == Redirect::Reserved {
        b.owner.start_send(action.id, b.fm_id, wire::deadline())?;
        b.owner.revoke_fm(b.fm_id, wire::deadline())?;
        b.expect(RouteEvent::Control(ControlEvent::NotSubmitted(action.id)))
            .await?;
        b.expect(RouteEvent::Control(ControlEvent::Closed(b.fm_id)))
            .await?;
        b.connect_successor().await?;
    } else {
        b.reconnect().await?;
    }
    assert!(!b.owner.inventory_ready());
    assert!(b.owner.activate_fm(b.fm_id).is_err());
    assert_eq!(b.owner.pending().actions, held);
    assert!(b.owner.control().offers().is_empty());
    Ok(())
}

fn check_redirect(
    before: &ra::EntityState,
    queried: &ra::EntityState,
    first: &DoReconfiguration,
    report: &Configuration,
    next: &DoReconfiguration,
) -> Result<()> {
    let election = before.swap.as_ref().ok_or("missing E1 election")?;
    assert_eq!(election.intent, first.configuration);
    assert_eq!(election.local_progress.as_ref().unwrap().last_lsn, 0);
    assert_eq!(
        election.remote_progress.as_slice(),
        queried.progress_query.as_ref().unwrap().reply.as_slice()
    );
    assert_eq!(election.change.as_ref(), Some(report));
    assert_eq!(
        next.configuration.unit.previous,
        first.configuration.unit.previous
    );
    assert!(next.configuration.replicas.0.iter().any(|r| {
        r.node == queried.body.replica.node
            && r.current_role == NativeReplicaRole::Primary
            && (r.first_lsn, r.last_lsn) == (1, 1)
    }));
    assert_eq!(
        before
            .redirect_survivor()
            .ok_or("missing completed redirect")?
            .node,
        queried.body.replica.node
    );
    Ok(())
}

async fn negotiate(
    b: &mut Participant,
    c: &mut Participant,
    before: &ra::EntityState,
    queried: &ra::EntityState,
    cut: Redirect,
) -> Result<()> {
    assert!(b.owner.pending().drained);
    b.disconnect().await?;
    c.disconnect().await?;
    let ((first, first_state), (second, second_state)) = if cut == Redirect::SelectedFirst {
        cross_retry(b, c).await?;
        ((c, queried), (b, before))
    } else {
        ((b, before), (c, queried))
    };
    first.connect_successor().await?;
    second.connect_successor().await?;
    if cut == Redirect::RecommenderFirst {
        cross_retry(first, second).await?;
    }
    assert!(first.owner.inventory_ready() && second.owner.inventory_ready());
    inventory(first, first_state).await?;
    inventory(second, second_state).await
}

async fn refuse_superseded(
    b: &mut Participant,
    c: &mut Participant,
    next: &DoReconfiguration,
) -> Result<()> {
    c.owner.activate_fm(c.fm_id)?;
    c.input(do_reconfiguration_message(next, &c.launch.generation).map_err(err)?)
        .await?;
    let answer = wait_for(b, c, ActionKind::GetLsnReply).await?;
    b.write_action(&answer).await?;
    assert!(c.peer.receive(wire::deadline()).await?.is_some());
    assert!(b
        .owner
        .control()
        .snapshot()
        .committed
        .unwrap()
        .swap
        .is_none());
    assert!(!b.owner.inventory_ready());
    assert!(b.owner.activate_fm(b.fm_id).is_err());
    Ok(())
}

async fn complete_redirect(
    b: &mut Participant,
    c: &mut Participant,
    ledger: &mut Ledger,
    next: &DoReconfiguration,
) -> Result<()> {
    c.input(do_reconfiguration_message(next, &c.launch.generation).map_err(err)?)
        .await?;
    let answer = wait_for(b, c, ActionKind::GetLsnReply).await?;
    let responding = b.owner.control().snapshot().committed.unwrap();
    let fresh = responding
        .progress_query
        .as_ref()
        .ok_or("missing E2 query")?;
    assert_eq!(fresh.source, c.launch.node);
    assert_eq!(fresh.request.unit, next.configuration.unit);
    assert_eq!(fresh.reply.as_ref().unwrap().replica.replica.last_lsn, 0);
    b.dispatch(Some(c), answer).await?;
    pump(b, c, |_, host| host.traffic.configuration.is_some()).await?;
    let promoted = c.owner.control().snapshot().committed.unwrap();
    let completed = promoted.swap.as_ref().ok_or("missing E2 election")?;
    assert_eq!(completed.intent, next.configuration);
    assert_eq!(completed.stage, ra::SwapStage::Complete);
    assert_eq!(completed.local_progress.as_ref().unwrap().last_lsn, 1);
    assert_eq!(completed.remote_progress.as_slice(), fresh.reply.as_slice());
    let result = c.traffic.configuration.take().unwrap();
    assert_eq!(result.error, 0);
    assert_eq!(result.replicas.0.len(), 2);
    assert!(result
        .replicas
        .0
        .iter()
        .all(|r| (r.first_lsn, r.last_lsn) == (-1, -1)));
    ledger.configuration_reply(2, result)?;
    let endpoint = ledger.placements[2]
        .endpoint
        .as_ref()
        .ok_or("C did not complete E2")?;
    assert!(data_request(endpoint, b"read\n")
        .await?
        .contains("committed=1 value=acknowledged"));
    applied(b, c, 1).await?;
    assert!(data_request(endpoint, b"write-more\n")
        .await?
        .contains("committed=2 value=continued"));
    applied(b, c, 2).await?;
    assert_eq!(b.calls("open"), 1);
    assert_eq!(c.calls("open"), 1);
    assert_eq!(b.calls("role Primary"), 0);
    assert_eq!(c.calls("role Primary"), 1);
    Ok(())
}
