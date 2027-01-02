use super::{decode, ipc, ra, rap, rap_client::RapClient, Error, Result, Work};
use fube_hosting::local::Profile;
use fube_ra::protocol::{AddInstance, FailoverUnit, Replica, ReportLoad, Service};
use fube_ra::protocol::{NativeFaultType, NativeProxyFlags};
use serde::Deserialize;
use std::sync::Arc;

pub(super) enum Incoming {
    Command(Work),
    Proxy(ProxyInput),
}

pub(super) enum ProxyInput {
    Completion { kind: Kind, body: rap::Reply },
    Fault(Fault),
}

#[derive(Deserialize)]
pub(super) struct Fault {
    unit: FailoverUnit,
    local: Replica,
    fault: NativeFaultType,
    _activity: fube_hosting::wire::Activity,
}

pub(super) enum Kind {
    StandbyStatus,
    Status,
    CancelCatchup,
    Configuration,
    Built,
    Removed,
    Open,
    Reopen,
    Closed,
    Unsupported,
}

impl Incoming {
    pub(super) fn decode(
        client: &RapClient,
        reply: &ipc::LifecycleReply,
        profile: Profile,
    ) -> Result<Self> {
        if !client.owns(reply) {
            return Err(Error::Protocol);
        }
        let action = reply.action().map_err(|_| Error::Protocol)?;
        Self::decode_profile(&action, reply.body(), profile)
    }

    #[cfg(test)]
    fn decode_action(action: &str, bytes: &[u8]) -> Result<Self> {
        Self::decode_profile(action, bytes, Profile::Stateless)
    }

    fn decode_profile(action: &str, bytes: &[u8], profile: Profile) -> Result<Self> {
        match action {
            "RAReportFault" => Ok(Self::Proxy(ProxyInput::Fault(decode(bytes)?))),
            "RAPReportLoad" => {
                let report: ReportLoad = decode(bytes)?;
                Ok(Self::Command(Work::Load(Box::new(report))))
            }
            "ProxyUpdateServiceDescriptionReply" => {
                #[derive(Deserialize)]
                struct Reply {
                    error: i64,
                    unit: FailoverUnit,
                    replica: Replica,
                    service: Service,
                }
                let body: Reply = decode(bytes)?;
                Ok(Self::Command(Work::Description(Box::new(
                    ra::ServiceDescriptionCompletion {
                        error: body.error,
                        unit: body.unit,
                        replica: body.replica,
                        service: body.service,
                    },
                ))))
            }
            "ProxyReplicaEndpointUpdated" => {
                let body: AddInstance = decode(bytes)?;
                Ok(Self::Command(Work::Endpoint(Arc::new(body))))
            }
            _ => {
                let kind = match action {
                    "ReplicatorGetStatusReply" => Kind::StandbyStatus,
                    "ReplicatorUpdateEpochAndGetStatusReply" => Kind::Status,
                    "CancelCatchupReplicaSetReply" => Kind::CancelCatchup,
                    "UpdateConfigurationReply" => Kind::Configuration,
                    "ReplicatorBuildIdleReplicaReply" => Kind::Built,
                    "ReplicatorRemoveIdleReplicaReply" => Kind::Removed,
                    "ReplicaOpenReply" => Kind::Open,
                    "StatefulServiceReopenReply" => Kind::Reopen,
                    "ReplicaCloseReply" => Kind::Closed,
                    _ => Kind::Unsupported,
                };
                let body: rap::Reply = decode(bytes)?;
                let valid = match kind {
                    Kind::StandbyStatus => {
                        profile.persisted() && body.remote.0.is_empty() && body.flags.is_empty()
                    }
                    Kind::CancelCatchup => body.remote.0.is_empty() && body.flags.is_empty(),
                    Kind::Built | Kind::Removed => {
                        body.remote.0.len() == 1 && body.flags.is_empty()
                    }
                    Kind::Configuration if profile.persisted() => {
                        let valid_size = match (profile, body.remote.0.len()) {
                            (Profile::PersistedStatefulQuorum, 1 | 2) => body.flags.is_empty(),
                            (Profile::PersistedStatefulQuorum, 3)
                            | (Profile::PersistedStatefulPair, 2)
                            | (_, 1) => true,
                            _ => false,
                        };
                        valid_size
                            && matches!(
                                body.flags,
                                NativeProxyFlags::NONE
                                    | NativeProxyFlags::CATCH_UP
                                    | NativeProxyFlags::END_RECONFIGURATION
                            )
                    }
                    Kind::Configuration => {
                        (2..=ra::MAX_CONFIGURATION_REPLICAS).contains(&body.remote.0.len())
                            && body
                                .flags
                                .difference(
                                    NativeProxyFlags::END_RECONFIGURATION
                                        | NativeProxyFlags::CATCH_UP,
                                )
                                .is_empty()
                    }
                    _ => {
                        body.remote.0.is_empty()
                            && body
                                .flags
                                .difference(NativeProxyFlags::ABORT | NativeProxyFlags::DROP)
                                .is_empty()
                    }
                };
                if !valid {
                    return Err(Error::Protocol);
                }
                Ok(Self::Proxy(ProxyInput::Completion { kind, body }))
            }
        }
    }
}

impl ProxyInput {
    pub(super) fn unit(&self) -> &FailoverUnit {
        match self {
            Self::Completion { body, .. } => &body.unit,
            Self::Fault(body) => &body.unit,
        }
    }

    // Unsupported actions fail only after Node's original state/runtime admission.
    pub(super) fn into_work(self, acquisition: u64) -> Result<Work> {
        let (kind, body) = match self {
            Self::Completion { kind, body } => (kind, body),
            Self::Fault(body) => {
                return Ok(Work::Fault(Box::new(ra::ProxyFault {
                    unit: body.unit.id,
                    node: body.local.node,
                    replica: body.local.id,
                    instance: body.local.instance,
                    fault: body.fault,
                    acquisition,
                })));
            }
        };
        Ok(match kind {
            Kind::StandbyStatus | Kind::Status | Kind::CancelCatchup | Kind::Configuration => {
                let event = ra::ConfigurationCompletion {
                    unit: body.unit,
                    local: body.local,
                    replicas: body.remote,
                    flags: body.flags,
                    error: body.error.error,
                };
                match kind {
                    Kind::StandbyStatus => Work::StandbyStatus(event),
                    Kind::Status => Work::ReplicaStatus(event),
                    Kind::CancelCatchup => Work::CancelledCatchup(event, body.error.api.interface),
                    _ => Work::Configured(event, body.error.api.interface),
                }
            }
            Kind::Built | Kind::Removed => {
                let event = ra::BuildCompletion {
                    unit: body.unit,
                    local: body.local,
                    remote: body
                        .remote
                        .0
                        .into_iter()
                        .next()
                        .expect("checked one remote"),
                    error: body.error.error,
                    detail: ra::ProxyErrorDetail {
                        message: body.error.message,
                        api: body.error.api,
                    },
                };
                if matches!(kind, Kind::Built) {
                    Work::Built(event)
                } else {
                    Work::Removed(event)
                }
            }
            Kind::Open | Kind::Reopen => {
                let event = ra::OpenCompletion {
                    unit: body.unit,
                    replica: body.local,
                    error: body.error.error,
                    flags: body.flags,
                    detail: ra::ProxyErrorDetail {
                        message: body.error.message,
                        api: body.error.api,
                    },
                };
                if matches!(kind, Kind::Reopen) {
                    Work::Reopen(event)
                } else {
                    Work::Open(event)
                }
            }
            Kind::Closed => Work::Closed(ra::CloseCompletion {
                unit: body.unit,
                replica: body.local,
                error: body.error.error,
            }),
            Kind::Unsupported => return Err(Error::Unsupported),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fubst::serde::{to_vec, ObjectArray};

    fn body(remotes: usize, flags: i64) -> rap::Reply {
        rap::Reply {
            unit: FailoverUnit::default(),
            local: Replica::default(),
            remote: ObjectArray(vec![Replica::default(); remotes]),
            error: rap::ProxyError {
                error: -1,
                message: "native error".into(),
                api: Default::default(),
            },
            flags: NativeProxyFlags::from_bits_retain(flags),
        }
    }

    #[test]
    fn persisted_quorum_accepts_only_a_primary_refresh_or_full_configuration() {
        let decode = |count, flags: NativeProxyFlags| {
            Incoming::decode_profile(
                "UpdateConfigurationReply",
                &to_vec(&body(count, flags.bits())).unwrap(),
                Profile::PersistedStatefulQuorum,
            )
        };
        assert!(decode(1, NativeProxyFlags::NONE).is_ok());
        assert!(decode(1, NativeProxyFlags::CATCH_UP).is_err());
        assert!(decode(2, NativeProxyFlags::NONE).is_ok());
        assert!(decode(2, NativeProxyFlags::END_RECONFIGURATION).is_err());
        assert!(decode(3, NativeProxyFlags::CATCH_UP).is_ok());
    }

    #[test]
    fn native_proxy_profiles_validate_before_delivering_typed_completions() {
        for (action, remotes, flags) in [
            ("ReplicaOpenReply", 0, 12),
            ("ReplicaCloseReply", 0, 0),
            ("ReplicatorUpdateEpochAndGetStatusReply", 0, 4),
            ("CancelCatchupReplicaSetReply", 0, 0),
            ("UpdateConfigurationReply", 2, 3),
            ("ReplicatorBuildIdleReplicaReply", 1, 0),
            ("ReplicatorRemoveIdleReplicaReply", 1, 0),
        ] {
            let Incoming::Proxy(proxy) =
                Incoming::decode_action(action, &to_vec(&body(remotes, flags)).unwrap()).unwrap()
            else {
                panic!("expected a runtime-admitted proxy completion");
            };
            match (action, proxy.into_work(1).unwrap()) {
                ("ReplicaOpenReply", Work::Open(event)) => {
                    assert_eq!(event.error, -1);
                    assert_eq!(event.flags.bits(), flags);
                    assert_eq!(event.detail.message, "native error");
                }
                ("ReplicaCloseReply", Work::Closed(event)) => assert_eq!(event.error, -1),
                ("ReplicatorUpdateEpochAndGetStatusReply", Work::ReplicaStatus(event))
                | ("CancelCatchupReplicaSetReply", Work::CancelledCatchup(event, _))
                | ("UpdateConfigurationReply", Work::Configured(event, _)) => {
                    assert_eq!(event.error, -1);
                    assert_eq!(event.flags.bits(), flags);
                    assert_eq!(event.replicas.0.len(), remotes);
                }
                ("ReplicatorBuildIdleReplicaReply", Work::Built(event))
                | ("ReplicatorRemoveIdleReplicaReply", Work::Removed(event)) => {
                    assert_eq!(event.error, -1);
                    assert_eq!(event.detail.message, "native error");
                }
                _ => panic!("wrong proxy completion method"),
            }
        }
        for (action, remotes, flags) in [
            ("ReplicaOpenReply", 1, 0),
            ("ReplicaCloseReply", 0, 1),
            ("ReplicatorUpdateEpochAndGetStatusReply", 0, 16),
            ("CancelCatchupReplicaSetReply", 0, 2),
            ("CancelCatchupReplicaSetReply", 1, 0),
            ("ReplicatorGetStatusReply", 0, 0),
            ("UpdateConfigurationReply", 1, 0),
            ("UpdateConfigurationReply", 1, 1),
            (
                "UpdateConfigurationReply",
                ra::MAX_CONFIGURATION_REPLICAS + 1,
                0,
            ),
            ("UpdateConfigurationReply", 2, 4),
            ("ReplicatorBuildIdleReplicaReply", 0, 0),
            ("ReplicatorBuildIdleReplicaReply", 1, 4),
            ("ReplicatorRemoveIdleReplicaReply", 2, 0),
            ("ReplicaOpenReply", 0, 16),
            ("ReplicaCloseReply", 0, i64::MIN | 4),
            ("UpdateConfigurationReply", 2, 18),
            ("UpdateConfigurationReply", 2, -1),
            ("ReplicatorBuildIdleReplicaReply", 1, i64::MIN),
        ] {
            assert!(
                matches!(
                    Incoming::decode_action(action, &to_vec(&body(remotes, flags)).unwrap()),
                    Err(Error::Protocol)
                ),
                "{action}: {remotes} remotes, flags {flags}"
            );
        }
    }

    #[test]
    fn fault_requires_its_activity_but_uses_local_registration_not_the_reported_epoch() {
        use fube_hosting::wire::{Activity, ActivityId, NativeActivityType};
        #[derive(serde::Serialize)]
        struct Report {
            unit: FailoverUnit,
            local: Replica,
            fault: NativeFaultType,
            activity: Activity,
        }
        let mut report = Report {
            unit: FailoverUnit::default(),
            local: Replica {
                id: 23,
                instance: 42,
                ..Default::default()
            },
            fault: NativeFaultType::Transient,
            activity: Activity {
                id: ActivityId {
                    guid: Default::default(),
                    index: 1,
                },
                kind: NativeActivityType::ServiceReportFaultEvent,
            },
        };
        report.unit.id.guid.0 = [3; 16];
        for epoch in [0, 11] {
            report.unit.current.configuration = epoch;
            let bytes = to_vec(&report).unwrap();
            assert!(Incoming::decode_action("RAReportFault", &bytes[..bytes.len() - 1]).is_err());
            let Incoming::Proxy(input) = Incoming::decode_action("RAReportFault", &bytes).unwrap()
            else {
                panic!("fault must pass runtime admission");
            };
            assert_eq!(input.unit().id, report.unit.id);
            assert!(matches!(input.into_work(19).unwrap(), Work::Fault(event)
                if event.unit == report.unit.id && event.acquisition == 19
                    && event.replica == 23 && event.instance == 42
                    && event.fault == NativeFaultType::Transient));
        }
    }

    #[test]
    fn asynchronous_notifications_preserve_their_distinct_native_schemas() {
        let load = ReportLoad {
            time: 25,
            ..Default::default()
        };
        let decoded = Incoming::decode_action("RAPReportLoad", &to_vec(&load).unwrap()).unwrap();
        assert!(matches!(decoded, Incoming::Command(Work::Load(report)) if *report == load));

        #[derive(serde::Serialize)]
        struct Description {
            error: i64,
            unit: FailoverUnit,
            replica: Replica,
            service: Service,
        }
        let mut body = AddInstance::default();
        body.replica.service_endpoint = "tcp://original".into();
        body.service.name = "fabric:/service".into();
        let bytes = to_vec(&Description {
            error: -1,
            unit: body.unit.clone(),
            replica: body.replica.clone(),
            service: body.service.clone(),
        })
        .unwrap();
        let decoded =
            Incoming::decode_action("ProxyUpdateServiceDescriptionReply", &bytes).unwrap();
        assert!(
            matches!(decoded, Incoming::Command(Work::Description(event))
            if event.error == -1 && event.service == body.service && event.replica == body.replica)
        );

        let decoded =
            Incoming::decode_action("ProxyReplicaEndpointUpdated", &to_vec(&body).unwrap())
                .unwrap();
        assert!(matches!(decoded, Incoming::Command(Work::Endpoint(event)) if *event == body));
    }

    #[test]
    fn unsupported_proxy_keeps_its_partition_until_domain_admission() {
        let mut body = body(0, 0);
        body.unit.id.guid.0 = [9; 16];
        let Incoming::Proxy(proxy) =
            Incoming::decode_action("UnsupportedReply", &to_vec(&body).unwrap()).unwrap()
        else {
            panic!("unsupported proxy must still reach domain admission");
        };
        assert_eq!(proxy.unit().id, body.unit.id);
        assert!(matches!(proxy.into_work(1), Err(Error::Unsupported)));
        assert!(matches!(
            Incoming::decode_action("UnsupportedReply", &[1, 2, 3]),
            Err(Error::Protocol)
        ));
    }
}
