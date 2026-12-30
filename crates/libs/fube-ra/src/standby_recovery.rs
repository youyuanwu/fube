//! Both configured replicas have reopened. FM chooses the P/P candidate
//! and can redirect once to S/P, with fresh status on both replicas.
use super::*;
use NativeReplicaRole::{Idle, Primary, Secondary};
use NativeReplicaState::{InBuild, Ready, StandBy as StandByState};
use StandbyPrimaryAction as Work;

impl StandbyDiscovery {
    /// Bind an independently authenticated peer's fresh StandBy description.
    /// Never use the remote description in a saved ReplicaUp as a route.
    pub fn bind_recovery_peer(&mut self, id: EntityId, peer: Replica) -> Result<()> {
        self.bind_pair(id, peer, None)
    }

    /// Bind a fresh, independently authenticated StandBy report after an
    /// interrupted round. The peer's self-report, not our saved remote
    /// description, distinguishes activation from a pending role change.
    pub fn bind_interrupted_peer(&mut self, id: EntityId, report: &FailoverUnitInfo) -> Result<()> {
        let [peer, _] = report.replicas.0.as_slice() else {
            return Err(Failure::Admission("expected a paired StandBy report"));
        };
        if to_vec(report).map_err(|_| Failure::Capacity)?.len() > self.settings.max_command_bytes {
            return Err(Failure::Capacity);
        }
        self.bind_pair(id, peer.description.clone(), Some(report))
    }

    fn bind_pair(
        &mut self,
        id: EntityId,
        peer: Replica,
        report: Option<&FailoverUnitInfo>,
    ) -> Result<()> {
        let ft = self
            .units
            .get_mut(&id)
            .ok_or(Failure::Admission("unknown recovery FT"))?;
        let member = ft
            .membership
            .as_ref()
            .ok_or(Failure::Admission("no saved membership"))?;
        let saved = &member.remote;
        if !matches!(ft.reopen, Reopen::Open)
            || !ft.registration.held()
            || ft.delete.started()
            || ft.restarting
            || ft.primary.writing()
            || ft.primary.peer.is_some()
            || ft.rebuild.is_some()
            || ft.body.replica.state != StandByState
            || peer.node.id != saved.node.id
            || peer.node.instance < saved.node.instance
            || peer.id != saved.id
            || peer.instance <= saved.instance
            || peer.version != saved.version
            || !peer.up
            || peer.state != StandByState
            || !peer.service_endpoint.is_empty()
            || peer.replication_endpoint.is_empty()
            || (peer.first_lsn, peer.last_lsn) != (-1, -1)
            || to_vec(&peer).map_err(|_| Failure::Capacity)?.len() > self.settings.max_command_bytes
        {
            return Err(Failure::Admission("invalid recovered peer lifetime"));
        }
        let history = if let Some(report) = report {
            let local = ft.report();
            let own = &local.replicas.0[0];
            let (primary, secondary) = if peer.current_role == Primary {
                (report, own)
            } else {
                (own, report)
            };
            membership::interrupted_pair(primary, secondary).ok_or(Failure::Admission(
                "inconsistent interrupted recovery reports",
            ))?
        } else if ft.body.unit.previous != Epoch::default()
            || peer.previous_role != NativeReplicaRole::None
            || peer.current_role != saved.current_role
        {
            return Err(Failure::Admission(
                "interrupted recovery requires both reports",
            ));
        } else {
            membership::PairHistory::Shared
        };
        if peer.current_role == Primary {
            ft.rebuild = Some(rebuild::State::recovered(
                peer,
                member.history.clone(),
                history,
            ));
        } else {
            if history == membership::PairHistory::PrimaryAdvanced {
                ft.primary.older_peer_history = Some(
                    member
                        .unconfirmed_peer
                        .clone()
                        .ok_or(Failure::Admission("missing pre-catch-up history"))?,
                );
            }
            ft.primary.peer = Some(Box::new(peer));
        }
        Ok(())
    }
}

fn previous_vote(replica: &Replica) -> NativeReplicaRole {
    if replica.current_role == Idle {
        Secondary
    } else {
        replica.current_role
    }
}

fn in_build(replica: &Replica, role: NativeReplicaRole) -> Replica {
    let mut result = replica.clone();
    result.previous_role = previous_vote(replica);
    result.current_role = role;
    result.state = InBuild;
    result
}

fn matches_intent(config: &Configuration, mut expected: Replica, echo: Option<&Replica>) -> bool {
    let Some(actual) = config.replicas.0.iter().find(|r| r.node == expected.node) else {
        return false;
    };
    if actual.replication_endpoint.is_empty() {
        expected.replication_endpoint.clear();
    }
    // ChangeConfigurationProcessor can retain the selected LSNs. They
    // identify the old answer, never the progress for this new epoch.
    if let Some(previous) = echo {
        if (actual.first_lsn, actual.last_lsn) != (-1, -1) {
            expected.first_lsn = previous.first_lsn;
            expected.last_lsn = previous.last_lsn;
        }
    }
    *actual == expected
}

pub(super) fn start(
    ft: &mut Standby,
    request: &DoReconfiguration,
    limit: usize,
) -> Result<Disposition> {
    let config = &request.configuration;
    let (peer, echo) = match ft.body.replica.current_role {
        Primary => (ft.primary.peer.as_deref(), None),
        Secondary => {
            let (peer, progress) = ft
                .rebuild
                .as_ref()
                .and_then(|state| state.redirect_candidate())
                .ok_or(Failure::Admission("no completed recovery progress query"))?;
            (Some(peer), Some(progress))
        }
        _ => return Err(Failure::Admission("not a recovered candidate")),
    };
    let peer = peer.ok_or(Failure::Admission("unbound recovery peer"))?;
    let remote = in_build(peer, Secondary);
    let mut member = ft.membership.clone().expect("recovered pair");
    // A destination that has not cleared PC still votes in the original
    // configuration, even if its runtime role is Idle.
    let retain_pc = peer.previous_role == Secondary || echo.is_some();
    if ft.primary.stage != Stage::StandBy
        || request.phase0_duration != i64::MAX
        || config.unit != membership::recovery_unit(&ft.body, retain_pc)?
        || config.service != ft.body.service
        || !matches_intent(config, in_build(&ft.body.replica, Primary), echo)
        || !matches_intent(config, remote.clone(), None)
    {
        return Err(Failure::Admission("unexpected StandBy recovery membership"));
    }
    let mut body = ft.body.clone();
    body.unit = config.unit.clone();
    body.replica.previous_role = body.replica.current_role;
    body.replica.current_role = Primary;
    member.intermediate = Epoch::default();
    member.unconfirmed_peer = None;
    member.remote = remote;
    member.check_size(&body, limit)?;
    if echo.is_some() {
        ft.primary.peer = Some(Box::new(peer.clone()));
        ft.rebuild = None;
    }
    ft.primary.intent = Some(Box::new(request.clone()));
    ft.primary.propose(Stage::Status, body, Some(member));
    Ok(Disposition::Applied)
}

pub(super) fn action(
    stage: Stage,
    body: &AddInstance,
    member: &Membership,
    configuration: impl FnOnce() -> Configuration,
) -> Work {
    let remote = &member.remote;
    match stage {
        Stage::GetLsn { .. } => Work::GetLsn(
            remote.node.clone(),
            Box::new(membership::query(body, remote)),
        ),
        Stage::Redirect { first, last } => {
            // The local row reverted to PC; FM needs the attempted CC.
            let mut config = configuration();
            let members = &mut config.replicas.0;
            members[0].current_role = Primary;
            members[1].current_role = Secondary;
            members[1].first_lsn = first;
            members[1].last_lsn = last;
            for replica in members {
                replica.previous_role = NativeReplicaRole::None;
            }
            Work::ChangeConfiguration(Box::new(config))
        }
        Stage::Create => Work::CreateReplica(Box::new(CreateReplica::new(
            AddInstance {
                unit: body.unit.clone(),
                service: body.service.clone(),
                replica: remote.clone(),
            },
            member.history.clone(),
        ))),
        Stage::Build => Work::BuildIdle(Box::new(body.clone()), Box::new(remote.clone())),
        Stage::Deactivate => {
            // A built S/S is advertised as Ready to the peer, not yet to RAP.
            let mut config = configuration();
            config.replicas.0[1].state = Ready;
            Work::Deactivate(
                remote.node.clone(),
                Box::new(Deactivate {
                    configuration: config,
                    deactivation: member.history.clone(),
                    force: false,
                }),
            )
        }
        _ => unreachable!("not a recovery action"),
    }
}

pub(super) fn completion(
    ft: &mut Standby,
    reply: &ConfigurationCompletion,
    limit: usize,
) -> Result<Disposition> {
    let local = &ft.body.replica;
    let mut member = ft.membership.clone().expect("recovered pair");
    let r = &reply.local;
    match ft.primary.stage {
        Stage::Status if reply.flags.is_empty() && reply.replicas.0.is_empty() => {
            if reply.error == 0 {
                if r.first_lsn < 0
                    || r.last_lsn < member.history.catchup_lsn
                    || !matches!(r.state, StandByState | Ready)
                {
                    return Err(Failure::Admission("invalid recovered Primary status"));
                }
                ft.primary.stage = Stage::GetLsn {
                    first: r.first_lsn,
                    last: r.last_lsn,
                };
            }
        }
        Stage::Catchup
            if reply.flags == NativeProxyFlags::CATCH_UP
                && matches!(reply.replicas.0.as_slice(), [p, s] if p == local && *s == member.remote) =>
        {
            if reply.error == 0 {
                if r.last_lsn != local.last_lsn
                    || r.first_lsn < 0
                    || !matches!(r.state, InBuild | Ready)
                    || r.replication_endpoint.is_empty()
                    || r.service_endpoint.is_empty()
                {
                    return Err(Failure::Admission("invalid recovery catch-up"));
                }
                let mut body = ft.body.clone();
                body.replica = r.clone();
                body.replica.state = Ready;
                if membership::is_first_round(&body.unit) {
                    member.unconfirmed_peer = Some(member.history.clone());
                }
                member.history = ReplicaDeactivationInfo {
                    epoch: body.unit.current,
                    catchup_lsn: r.last_lsn,
                };
                member.intermediate = body.unit.current;
                member.check_size(&body, limit)?;
                ft.primary.propose(Stage::Create, body, Some(member));
            }
        }
        _ => return Ok(Disposition::IgnoredStale),
    }
    Ok(Disposition::Applied)
}

impl Standby {
    fn awaiting_recovery(&self, stage: Stage) -> bool {
        self.primary.stage == stage
            && !self.primary.writing()
            && self.registration.held()
            && !self.delete.started()
            && !self.restarting
    }
}

impl StandbyDiscovery {
    fn recovery_target(
        &mut self,
        id: EntityId,
        source: &NodeInstance,
        header: &GenerationHeader,
    ) -> Result<Option<&mut Standby>> {
        if header.for_fm_replica || header.number != self.owner.generation {
            return Err(Failure::Admission("foreign recovery generation"));
        }
        Ok(self
            .units
            .get_mut(&id)
            .filter(|ft| ft.primary.peer.as_ref().is_some_and(|p| p.node == *source)))
    }

    pub fn primary_get_lsn_reply(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        reply: &GetLsnReply,
    ) -> Result<Disposition> {
        let limit = self.settings.max_command_bytes;
        let result = &reply.replica;
        let Some(ft) = self.recovery_target(result.unit.id.guid.0, source, header)? else {
            return Ok(Disposition::IgnoredStale);
        };
        let Stage::GetLsn { first, last } = ft.primary.stage else {
            return Ok(Disposition::IgnoredStale);
        };
        if !ft.awaiting_recovery(ft.primary.stage)
            || result.unit != ft.body.unit
            || result.error != 0
        {
            return Ok(Disposition::IgnoredStale);
        }
        let mut expected = ft.primary.peer.as_deref().expect("bound peer").clone();
        expected.previous_role = previous_vote(&expected);
        expected.first_lsn = result.replica.first_lsn;
        expected.last_lsn = result.replica.last_lsn;
        let mut member = ft.membership.clone().expect("recovered pair");
        let peer_history = ft
            .primary
            .older_peer_history
            .as_ref()
            .unwrap_or(&member.history);
        if result.replica != expected
            || reply.deactivation != *peer_history
            || expected.first_lsn < 0
            || expected.last_lsn < peer_history.catchup_lsn
        {
            return Err(Failure::Admission(
                "foreign or incomplete Secondary progress",
            ));
        }
        let mut body = ft.body.clone();
        // Both status replies met their own catch-up floor. OpenSF filters
        // older Primary epochs before comparing last LSNs.
        let same_epoch = peer_history.epoch.primary() == member.history.epoch.primary();
        let stage = if same_epoch && expected.last_lsn > last {
            body.replica.current_role = body.replica.previous_role;
            member.remote.current_role = member.remote.previous_role;
            Stage::Redirect {
                first: expected.first_lsn,
                last: expected.last_lsn,
            }
        } else {
            body.replica.state = InBuild;
            body.replica.first_lsn = first;
            body.replica.last_lsn = last;
            Stage::Catchup
        };
        member.check_size(&body, limit)?;
        ft.primary.propose(stage, body, Some(member));
        Ok(Disposition::Applied)
    }

    pub fn primary_create_reply(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        reply: &CreateReplicaReply,
    ) -> Result<Disposition> {
        let limit = self.settings.max_command_bytes;
        let Some(ft) = self.recovery_target(reply.unit.id.guid.0, source, header)? else {
            return Ok(Disposition::IgnoredStale);
        };
        if !ft.awaiting_recovery(Stage::Create) || reply.unit != ft.body.unit || reply.error != 0 {
            return Ok(Disposition::IgnoredStale);
        }
        let mut member = ft.membership.clone().expect("recovered pair");
        let mut expected = member.remote.clone();
        expected.current_role = Idle;
        expected
            .replication_endpoint
            .clone_from(&reply.replica.replication_endpoint);
        if reply.replica != expected || expected.replication_endpoint.is_empty() {
            return Ok(Disposition::IgnoredStale);
        }
        member.remote.replication_endpoint = expected.replication_endpoint;
        member.check_size(&ft.body, limit)?;
        ft.primary
            .propose(Stage::Build, ft.body.clone(), Some(member));
        Ok(Disposition::Applied)
    }

    pub fn primary_build_reply(&mut self, reply: &BuildCompletion) -> Result<Disposition> {
        let Some(ft) = self.units.get_mut(&reply.unit.id.guid.0) else {
            return Ok(Disposition::IgnoredStale);
        };
        if !ft.awaiting_recovery(Stage::Build)
            || !peer::matches_local(&ft.body, reply)
            || ft
                .membership
                .as_ref()
                .is_none_or(|m| m.remote != reply.remote)
        {
            return Ok(Disposition::IgnoredStale);
        }
        if reply.error == 0 {
            ft.primary
                .propose(Stage::Deactivate, ft.body.clone(), ft.membership.clone());
        }
        Ok(Disposition::Applied)
    }

    pub fn primary_deactivate_reply(
        &mut self,
        source: &NodeInstance,
        header: &GenerationHeader,
        reply: &DeactivateReply,
    ) -> Result<Disposition> {
        let Some(ft) = self.recovery_target(reply.unit.id.guid.0, source, header)? else {
            return Ok(Disposition::IgnoredStale);
        };
        if !ft.awaiting_recovery(Stage::Deactivate)
            || reply.unit != ft.body.unit
            || reply.error != 0
        {
            return Ok(Disposition::IgnoredStale);
        }
        let mut member = ft.membership.clone().expect("recovered pair");
        if reply.replica != membership::identity(&member.remote) {
            return Ok(Disposition::IgnoredStale);
        }
        member.remote.state = Ready;
        member.unconfirmed_peer = None;
        ft.primary
            .propose(Stage::Activate, ft.body.clone(), Some(member));
        Ok(Disposition::Applied)
    }
}
