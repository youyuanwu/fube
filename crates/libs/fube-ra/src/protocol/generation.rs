//! Generation negotiation and local inventory upload. Unqualified helpers
//! retain the ordinary FM profile; FMM routing must be explicit.
use super::*;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LfumUpload {
    pub generation: GenerationNumber,
    pub node: NodeDescription,
    pub units: ObjectArray<Vec<FailoverUnitInfo>>,
    pub any_replica_found: bool,
}

/// The request carries generation in its body, not a GenerationHeader.
pub fn lfum_upload_message(body: &LfumUpload) -> Result<Message> {
    lfum_upload_message_for(body, Owner::Fm)
}

pub fn lfum_upload_message_for(body: &LfumUpload, owner: Owner) -> Result<Message> {
    reliability_message(body, "LFUMUpload", owner_actor(owner), true, None)
}

pub fn decode_lfum_upload(message: &Message) -> Result<LfumUpload> {
    decode_lfum_upload_for(message, Owner::Fm)
}

pub fn decode_lfum_upload_for(message: &Message, owner: Owner) -> Result<LfumUpload> {
    without_generation(message, "LFUMUpload", owner)?;
    decode_body(message)
}

pub fn lfum_upload_reply_message(generation: &GenerationHeader) -> Result<Message> {
    lfum_upload_reply_message_for(generation, Owner::Fm)
}

pub fn lfum_upload_reply_message_for(
    generation: &GenerationHeader,
    owner: Owner,
) -> Result<Message> {
    check_owner(generation, owner)?;
    bodyless_ra_message("LFUMUploadReply", generation)
}

fn bodyless_ra_message(action: &str, generation: &GenerationHeader) -> Result<Message> {
    envelope(
        vec![
            header::actor(ActorId::new(RA_ACTOR)?)?,
            header::action(action)?,
            priority(true)?,
            generation.header()?,
        ],
        Vec::new(),
    )
}

pub fn decode_lfum_upload_reply(message: &Message) -> Result<GenerationHeader> {
    decode_lfum_upload_reply_for(message, Owner::Fm)
}

pub fn decode_lfum_upload_reply_for(message: &Message, owner: Owner) -> Result<GenerationHeader> {
    check_factory(message, "LFUMUploadReply", &[RA_ACTOR])?;
    if !message.body().is_empty() {
        return Err(Error::Protocol("LFUMUploadReply must be bodyless"));
    }
    let generation = from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())?;
    check_owner(&generation, owner)?;
    Ok(generation)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationProposalReply {
    pub proposed: GenerationNumber,
    pub current: GenerationNumber,
    pub error: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationUpdate {
    pub fm_service_epoch: Epoch,
}

/// Submit through a correlated request context, not a one-way sender.
/// The request transport owns MessageId/correlation metadata.
pub fn generation_proposal_message(generation: &GenerationHeader) -> Result<Message> {
    bodyless_ra_message("GenerationProposal", generation)
}

pub fn decode_generation_proposal(message: &Message) -> Result<GenerationHeader> {
    check_factory(message, "GenerationProposal", &[RA_ACTOR])?;
    if !message.body().is_empty() {
        return Err(Error::Protocol("GenerationProposal must be bodyless"));
    }
    from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())
}

/// Reply on the original request context. Unlike SendToFMM, that path does not
/// rewrite the native FM factory actor, even for an FMM proposal.
pub fn generation_proposal_reply_message(body: &GenerationProposalReply) -> Result<Message> {
    reliability_message(body, "GenerationProposalReply", FM_ACTOR, true, None)
}

fn without_generation(message: &Message, action: &str, owner: Owner) -> Result<()> {
    check_factory(message, action, &[owner_actor(owner)])?;
    if message
        .headers()
        .records()
        .any(|h| h.id().get() == GENERATION_HEADER)
    {
        return Err(Error::Protocol("unexpected generation negotiation header"));
    }
    Ok(())
}

pub fn decode_generation_proposal_reply(message: &Message) -> Result<GenerationProposalReply> {
    without_generation(message, "GenerationProposalReply", Owner::Fm)?;
    decode_body(message)
}

fn check_owner(generation: &GenerationHeader, owner: Owner) -> Result<()> {
    if generation.owner() != owner {
        return Err(Error::Protocol(match owner {
            Owner::Fm => "FMM generation control is not supported",
            Owner::Fmm => "expected FMM generation control",
        }));
    }
    Ok(())
}

pub fn generation_update_message(
    body: &GenerationUpdate,
    generation: &GenerationHeader,
) -> Result<Message> {
    check_owner(generation, Owner::Fm)?;
    reliability_message(body, "GenerationUpdate", RA_ACTOR, true, Some(generation))
}

pub fn decode_generation_update(message: &Message) -> Result<(GenerationUpdate, GenerationHeader)> {
    let generation = update_header(message, Owner::Fm)?;
    Ok((decode_body(message)?, generation))
}

/// RebuildContext::CreateGenerationUpdateMessage sends no epoch body from FMM.
pub fn fmm_generation_update_message(generation: &GenerationHeader) -> Result<Message> {
    check_owner(generation, Owner::Fmm)?;
    bodyless_ra_message("GenerationUpdate", generation)
}

pub fn decode_fmm_generation_update(message: &Message) -> Result<GenerationHeader> {
    let generation = update_header(message, Owner::Fmm)?;
    if !message.body().is_empty() {
        return Err(Error::Protocol("FMM GenerationUpdate must be bodyless"));
    }
    Ok(generation)
}

fn update_header(message: &Message, owner: Owner) -> Result<GenerationHeader> {
    check_factory(message, "GenerationUpdate", &[RA_ACTOR])?;
    let generation = from_slice(unique(message, HeaderId::new(GENERATION_HEADER)?)?.value())?;
    check_owner(&generation, owner)?;
    Ok(generation)
}

/// One-way rejection: the body itself is the current proposal.
pub fn generation_update_reject_message(body: &GenerationNumber) -> Result<Message> {
    generation_update_reject_message_for(body, Owner::Fm)
}

pub fn generation_update_reject_message_for(
    body: &GenerationNumber,
    owner: Owner,
) -> Result<Message> {
    reliability_message(
        body,
        "GenerationUpdateReject",
        owner_actor(owner),
        true,
        None,
    )
}

pub fn decode_generation_update_reject(message: &Message) -> Result<GenerationNumber> {
    decode_generation_update_reject_for(message, Owner::Fm)
}

pub fn decode_generation_update_reject_for(
    message: &Message,
    owner: Owner,
) -> Result<GenerationNumber> {
    without_generation(message, "GenerationUpdateReject", owner)?;
    decode_body(message)
}
