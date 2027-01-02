use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Redirect {
    Drained,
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

pub(super) async fn exercise(
    b: &mut Participant,
    c: &mut Participant,
    ledger: &mut Ledger,
    first: DoReconfiguration,
    cut: Redirect,
) -> Result<()> {
    let action = wait_for(c, b, ActionKind::GetLsnReply).await?;
    assert!(!b.owner.inventory_ready());
    // Exercise the route independently of data-plane skew. Only the first
    // peer sample is injected; the redirected election uses real RAP status.
    c.write_action(&action).await?;
    let frame = b
        .peer
        .receive(wire::deadline())
        .await?
        .ok_or("missing progress")?;
    let (mut sample, header) = decode_get_lsn_reply(&frame.message).map_err(err)?;
    sample.replica.replica.last_lsn += 1;
    c.peer
        .send(get_lsn_reply_message(&sample, &header).map_err(err)?)
        .await?;
    let frame = b
        .peer
        .receive(wire::deadline())
        .await?
        .ok_or("missing injected progress")?;
    assert!(matches!(
        b.owner.admit_peer(b.peer_id, frame)?,
        Admission::Accepted
    ));
    if matches!(cut, Redirect::Held | Redirect::Reserved) {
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
        return Ok(());
    }
    let report = recommendation(b, c).await?;
    ledger
        .change_configuration(1, report.clone(), Instant::now())?
        .ok_or("redirect rejected")?;
    let next = ledger.swap.as_ref().unwrap().body.clone();
    let before = b.owner.control().snapshot().committed.unwrap();
    assert_eq!(
        before
            .redirect_survivor()
            .ok_or("missing completed redirect")?
            .node,
        c.launch.node
    );
    assert!(b.owner.pending().drained);
    b.reconnect().await?;
    c.reconnect().await?;
    if cut == Redirect::Drained {
        // Cross the Node's 15-second retry without delivering any FM intent.
        tokio::time::sleep(Duration::from_secs(15)).await;
        pump(b, c, |p, v| {
            !p.owner.pending().executing && !v.owner.pending().executing
        })
        .await?;
        assert!(b.owner.pending().actions.is_empty());
    }
    assert!(b.owner.inventory_ready() && c.owner.inventory_ready());
    let inventory = b.inventory().await?.ok_or("missing B inventory")?;
    assert_eq!(inventory.unit, first.configuration.unit);
    assert!(!inventory.report_from_primary);
    assert_eq!(inventory.replicas.0.len(), 3);
    for r in &before.configuration.as_ref().unwrap().replicas.0 {
        assert!(inventory
            .replicas
            .0
            .iter()
            .any(|info| info.description == *r));
    }
    c.inventory().await?.ok_or("missing C inventory")?;
    if cut == Redirect::Rebound {
        close_pair(b, c).await?;
        reconnect_pair(b, c).await?;
        assert!(!b.owner.inventory_ready());
        assert!(b.owner.activate_fm(b.fm_id).is_err());
        return Ok(());
    }
    c.owner.activate_fm(c.fm_id)?;
    if cut == Redirect::Superseded {
        c.input(do_reconfiguration_message(&next, &c.launch.generation).map_err(err)?)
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
        return Ok(());
    }
    b.owner.activate_fm(b.fm_id)?;
    assert_eq!(
        b.owner.control().snapshot().committed.unwrap().swap,
        before.swap
    );
    assert_eq!(b.calls("role Primary"), 0);
    assert_eq!(c.calls("role Primary"), 0);
    b.input(do_reconfiguration_message(&first, &b.launch.generation).map_err(err)?)
        .await?;
    assert_eq!(recommendation(b, c).await?, report);
    assert_eq!(
        b.owner.control().snapshot().committed.unwrap().swap,
        before.swap
    );
    c.input(do_reconfiguration_message(&next, &c.launch.generation).map_err(err)?)
        .await?;
    pump(b, c, |_, host| host.traffic.configuration.is_some()).await?;
    ledger.configuration_reply(2, c.traffic.configuration.take().unwrap())?;
    let endpoint = ledger.placements[2]
        .endpoint
        .as_ref()
        .ok_or("C did not complete E2")?;
    assert!(data_request(endpoint, b"read\n")
        .await?
        .contains("committed=2"));
    assert!(data_request(endpoint, b"write-final\n")
        .await?
        .contains("committed=3"));
    assert_eq!(b.calls("open"), 1);
    assert_eq!(b.calls("role Primary"), 0);
    assert_eq!(c.calls("role Primary"), 1);
    Ok(())
}
