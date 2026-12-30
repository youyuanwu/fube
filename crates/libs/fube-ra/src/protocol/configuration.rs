use super::*;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Configuration {
    pub unit: FailoverUnit,
    pub replicas: ObjectArray<Vec<Replica>>,
    pub service: Service,
}

#[derive(Serialize, Deserialize)]
struct Options<T> {
    value: T,
}
#[derive(Serialize, Deserialize)]
struct Inherited<B, T> {
    base: Inline<B>,
    options: Derived<Options<T>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DoReconfiguration {
    pub configuration: Configuration,
    pub phase0_duration: i64,
}
impl Default for DoReconfiguration {
    fn default() -> Self {
        Self {
            configuration: Configuration::default(),
            phase0_duration: i64::MAX,
        }
    }
}
impl Serialize for DoReconfiguration {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        Inherited {
            base: Inline(&self.configuration),
            options: Derived(Options {
                value: self.phase0_duration,
            }),
        }
        .serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for DoReconfiguration {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let body = Inherited::<Configuration, i64>::deserialize(deserializer)?;
        Ok(Self {
            configuration: body.base.0,
            phase0_duration: body.options.0.value,
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ConfigurationReply {
    pub unit: FailoverUnit,
    pub replicas: ObjectArray<Vec<Replica>>,
    pub error: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FailoverUnitReply {
    pub unit: FailoverUnit,
    pub error: i64,
}

pub fn change_configuration_message(body: &Configuration, owner: Owner) -> Result<Message> {
    reliability_message(body, "ChangeConfiguration", owner_actor(owner), true, None)
}
pub fn decode_change_configuration(message: &Message) -> Result<(Configuration, Owner)> {
    decode_configuration_report(message, "ChangeConfiguration")
}
pub fn data_loss_report_message(body: &Configuration, owner: Owner) -> Result<Message> {
    reliability_message(body, "DatalossReport", owner_actor(owner), true, None)
}
pub fn decode_data_loss_report(message: &Message) -> Result<(Configuration, Owner)> {
    decode_configuration_report(message, "DatalossReport")
}
fn decode_configuration_report(message: &Message, action: &str) -> Result<(Configuration, Owner)> {
    let actor = check_factory(message, action, &[FM_ACTOR, FMM_ACTOR])?;
    Ok((
        decode_body(message)?,
        if actor == FM_ACTOR {
            Owner::Fm
        } else {
            Owner::Fmm
        },
    ))
}
pub fn change_configuration_reply_message(
    body: &FailoverUnitReply,
    generation: &GenerationHeader,
) -> Result<Message> {
    reliability_message(
        body,
        "ChangeConfigurationReply",
        RA_ACTOR,
        true,
        Some(generation),
    )
}
pub fn decode_change_configuration_reply(
    message: &Message,
) -> Result<(FailoverUnitReply, GenerationHeader)> {
    check_factory(message, "ChangeConfigurationReply", &[RA_ACTOR])?;
    Ok((
        decode_body(message)?,
        from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())?,
    ))
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Activate {
    pub configuration: Configuration,
    pub deactivation: ReplicaDeactivationInfo,
}
impl Serialize for Activate {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        Inherited {
            base: Inline(&self.configuration),
            options: Derived(Options {
                value: &self.deactivation,
            }),
        }
        .serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for Activate {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let body = Inherited::<Configuration, ReplicaDeactivationInfo>::deserialize(deserializer)?;
        Ok(Self {
            configuration: body.base.0,
            deactivation: body.options.0.value,
        })
    }
}
pub type ActivateReply = AddInstanceReply;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Deactivate {
    pub configuration: Configuration,
    pub force: bool,
    pub deactivation: ReplicaDeactivationInfo,
}
#[derive(Serialize, Deserialize)]
struct DeactivateOptions {
    force: bool,
    deactivation: ReplicaDeactivationInfo,
}
impl Serialize for Deactivate {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            base: Inline<&'a Configuration>,
            options: Derived<DeactivateOptions>,
        }
        Body {
            base: Inline(&self.configuration),
            options: Derived(DeactivateOptions {
                force: self.force,
                deactivation: self.deactivation.clone(),
            }),
        }
        .serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for Deactivate {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Body {
            base: Inline<Configuration>,
            options: Derived<DeactivateOptions>,
        }
        let body = Body::deserialize(deserializer)?;
        Ok(Self {
            configuration: body.base.0,
            force: body.options.0.force,
            deactivation: body.options.0.deactivation,
        })
    }
}
pub type DeactivateReply = AddInstanceReply;

pub type GetLsn = AddInstance;
pub const GET_LSN_NOT_FOUND: i64 = 0x8007_1cf0_u32 as i32 as i64;
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GetLsnReply {
    pub replica: AddInstanceReply,
    pub deactivation: ReplicaDeactivationInfo,
}
#[derive(Serialize, Deserialize)]
struct ProgressReply<B, T> {
    base: Inline<B>,
    options: fubst::serde::OptionalDerived<Options<T>>,
}

impl GetLsnReply {
    pub fn is_closed(&self) -> bool {
        self.replica.error == 0 && self.replica.replica.state == NativeReplicaState::Dropped
    }
}

impl Serialize for GetLsnReply {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        // Native closed success sends ReplicaReplyMessageBody itself.
        let base_only = self.is_closed() && self.deactivation == ReplicaDeactivationInfo::default();
        ProgressReply {
            base: Inline(&self.replica),
            options: fubst::serde::OptionalDerived((!base_only).then_some(Options {
                value: &self.deactivation,
            })),
        }
        .serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for GetLsnReply {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let body =
            ProgressReply::<AddInstanceReply, ReplicaDeactivationInfo>::deserialize(deserializer)?;
        let missing = body.options.0.is_none();
        let reply = Self {
            replica: body.base.0,
            deactivation: body.options.0.map(|v| v.value).unwrap_or_default(),
        };
        if missing && !reply.is_closed() {
            return Err(serde::de::Error::custom(
                "missing GetLSNReply deactivation scope",
            ));
        }
        Ok(reply)
    }
}
pub fn get_lsn_message(body: &GetLsn, generation: &GenerationHeader) -> Result<Message> {
    reliability_message(body, "GetLSN", RA_ACTOR, true, Some(generation))
}
pub fn decode_get_lsn(message: &Message) -> Result<(GetLsn, GenerationHeader)> {
    check_factory(message, "GetLSN", &[RA_ACTOR])?;
    Ok((
        decode_body(message)?,
        from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())?,
    ))
}
pub fn get_lsn_reply_message(body: &GetLsnReply, generation: &GenerationHeader) -> Result<Message> {
    reliability_message(body, "GetLSNReply", RA_ACTOR, true, Some(generation))
}
pub fn decode_get_lsn_reply(message: &Message) -> Result<(GetLsnReply, GenerationHeader)> {
    check_factory(message, "GetLSNReply", &[RA_ACTOR])?;
    Ok((
        decode_body(message)?,
        from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())?,
    ))
}

pub fn deactivate_message(body: &Deactivate, generation: &GenerationHeader) -> Result<Message> {
    reliability_message(body, "Deactivate", RA_ACTOR, true, Some(generation))
}
pub fn decode_deactivate(message: &Message) -> Result<(Deactivate, GenerationHeader)> {
    check_factory(message, "Deactivate", &[RA_ACTOR])?;
    Ok((
        decode_body(message)?,
        from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())?,
    ))
}
pub fn deactivate_reply_message(
    body: &DeactivateReply,
    generation: &GenerationHeader,
) -> Result<Message> {
    reliability_message(body, "DeactivateReply", RA_ACTOR, true, Some(generation))
}
pub fn decode_deactivate_reply(message: &Message) -> Result<(DeactivateReply, GenerationHeader)> {
    check_factory(message, "DeactivateReply", &[RA_ACTOR])?;
    Ok((
        decode_body(message)?,
        from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())?,
    ))
}

pub fn do_reconfiguration_message(
    body: &DoReconfiguration,
    generation: &GenerationHeader,
) -> Result<Message> {
    reliability_message(body, "DoReconfiguration", RA_ACTOR, true, Some(generation))
}
pub fn decode_do_reconfiguration(
    message: &Message,
) -> Result<(DoReconfiguration, GenerationHeader)> {
    check_factory(message, "DoReconfiguration", &[RA_ACTOR])?;
    Ok((
        decode_body(message)?,
        from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())?,
    ))
}
pub fn do_reconfiguration_reply_message(
    body: &ConfigurationReply,
    owner: Owner,
) -> Result<Message> {
    reliability_message(
        body,
        "DoReconfigurationReply",
        match owner {
            Owner::Fm => FM_ACTOR,
            Owner::Fmm => FMM_ACTOR,
        },
        true,
        None,
    )
}
pub fn decode_do_reconfiguration_reply(message: &Message) -> Result<(ConfigurationReply, Owner)> {
    let actor = check_factory(message, "DoReconfigurationReply", &[FM_ACTOR, FMM_ACTOR])?;
    Ok((
        decode_body(message)?,
        if actor == FM_ACTOR {
            Owner::Fm
        } else {
            Owner::Fmm
        },
    ))
}
pub fn activate_message(body: &Activate, generation: &GenerationHeader) -> Result<Message> {
    reliability_message(body, "Activate", RA_ACTOR, true, Some(generation))
}
pub fn decode_activate(message: &Message) -> Result<(Activate, GenerationHeader)> {
    check_factory(message, "Activate", &[RA_ACTOR])?;
    Ok((
        decode_body(message)?,
        from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())?,
    ))
}
pub fn activate_reply_message(
    body: &ActivateReply,
    generation: &GenerationHeader,
) -> Result<Message> {
    reliability_message(body, "ActivateReply", RA_ACTOR, true, Some(generation))
}
pub fn decode_activate_reply(message: &Message) -> Result<(ActivateReply, GenerationHeader)> {
    check_factory(message, "ActivateReply", &[RA_ACTOR])?;
    Ok((
        decode_body(message)?,
        from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())?,
    ))
}
