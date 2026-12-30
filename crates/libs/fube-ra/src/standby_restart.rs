//! Persisted Restart closes without dropping, then increments the instance
//! in the same durable update that authorizes StatefulServiceReopen.
use super::*;

impl Standby {
    pub(super) fn propose_restart(&mut self) {
        self.registration.lost();
        self.down_instance = self.body.replica.instance;
        self.down_sent = false;
        self.failures = 0;
        let local = &mut self.body.replica;
        local.up = false;
        local.state = NativeReplicaState::StandBy;
        if self.rebuild.is_none() && self.membership.is_none() {
            local.previous_role = NativeReplicaRole::None;
        }
        if let Some(membership) = &mut self.membership {
            membership.clear_remote_runtime();
            self.rebuild = None;
        }
        local.service_endpoint.clear();
        local.replication_endpoint.clear();
        local.first_lsn = -1;
        local.last_lsn = -1;
        self.reopen = Reopen::Proposed;
    }
}

impl StandbyDiscovery {
    /// A trusted adapter has authenticated the transient RAP fault against
    /// the current registration. The fault carries no serving authority.
    pub fn transient_fault(&mut self, id: EntityId, replica: &Replica) -> Result<Disposition> {
        if !self.activation().is_some_and(|a| a.activated) {
            return Ok(Disposition::IgnoredNotReady);
        }
        let Some(unit) = self.units.get_mut(&id) else {
            return Ok(Disposition::IgnoredStale);
        };
        let local = &unit.body.replica;
        if !matches!(unit.reopen, Reopen::Open)
            || !unit.registration.held()
            || unit.delete.started()
            || !local.up
            || local.node != replica.node
            || local.id != replica.id
            || local.instance != replica.instance
        {
            return Ok(Disposition::IgnoredStale);
        }
        if unit.restarting {
            return Ok(Disposition::IgnoredPending);
        }
        if unit.primary.writing()
            || unit.build.as_ref().is_some_and(|b| b.writing())
            || unit.rebuild.as_ref().is_some_and(|r| r.writing())
            || local.instance == i64::MAX
        {
            return Err(Failure::Capacity);
        }
        // StartClose(Restart) is memory-only: no InDrop or deleted marker.
        unit.restarting = true;
        unit.primary = primary::State::default();
        if let Some(build) = &mut unit.build {
            build.restart();
        }
        if let Some(rebuild) = &mut unit.rebuild {
            rebuild.restart();
        }
        self.upload
            .as_mut()
            .expect("registered node")
            .sent
            .remove(&id);
        Ok(Disposition::Applied)
    }

    pub fn restart_closes(&self) -> impl Iterator<Item = (AddInstance, NativeProxyFlags)> + '_ {
        self.units
            .values()
            .filter(|u| u.restarting && matches!(u.reopen, Reopen::Open) && u.registration.held())
            .map(|u| (u.close_body(), NativeProxyFlags::NONE))
    }

    /// On success submit the successor via `submit_stored_reopen` and poll
    /// its original ticket. Exhausted retries use the existing ForceAbort path.
    pub fn restart_close_reply(&mut self, reply: &CloseCompletion) -> Result<Disposition> {
        self.close_reply(reply, true)
    }

    /// A RAP host-crash error is not itself a Hosting exit notification.
    pub fn restart_host_down(&mut self, id: EntityId, replica: &Replica) -> Disposition {
        let Some(unit) = self.units.get_mut(&id) else {
            return Disposition::IgnoredStale;
        };
        let local = &unit.body.replica;
        if !unit.restarting
            || !matches!(unit.reopen, Reopen::Open)
            || local.node != replica.node
            || local.id != replica.id
            || local.instance != replica.instance
        {
            return Disposition::IgnoredStale;
        }
        unit.propose_restart();
        Disposition::Applied
    }
}
