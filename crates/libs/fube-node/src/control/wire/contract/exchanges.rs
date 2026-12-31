//! A request's original context selects the reply. In particular an FMM
//! proposal still receives an FM-actor reply; it is not a new send to FMM.
use super::super::{
    bootstrap::{decode_body, EmptyEncoder},
    one_way, Properties, Result,
};
use fube_ra::protocol::*;
use furpc::{CodecError, DecodeBuf, Encoder, FubstEncoder, Request};
use serde::de::DeserializeOwned;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::control::wire) enum RequestGeneration {
    Unspecified,
    InBody,
    Header,
}

pub(in crate::control::wire) trait Exchange: Send + 'static {
    const METHOD: Method;
    const GENERATION: RequestGeneration;
    type Wire: Send;
    type Input: Send + 'static;
    type Output: DeserializeOwned + Send + 'static;
    type ReplyEncoder: Encoder<Item = Self::Output> + Default + Send + 'static;

    fn request<T: std::borrow::Borrow<Self::Wire>>(
        body: T,
        actor: i64,
        generation: Option<&GenerationHeader>,
    ) -> Result<Request<T>> {
        if generation.is_some() != (Self::GENERATION == RequestGeneration::Header) {
            return Err("wrong bootstrap request generation policy".into());
        }
        one_way::request(body, Self::METHOD.action(), actor, true, generation)
    }

    fn decode(
        src: &mut DecodeBuf<'_>,
        budget: usize,
        generation: Option<GenerationHeader>,
    ) -> std::result::Result<Self::Input, CodecError>;
}

fn body<T: DeserializeOwned>(
    src: &mut DecodeBuf<'_>,
    budget: usize,
    _: Option<GenerationHeader>,
) -> std::result::Result<T, CodecError> {
    decode_body(src, budget)
}

fn proposal(
    src: &mut DecodeBuf<'_>,
    _: usize,
    generation: Option<GenerationHeader>,
) -> std::result::Result<GenerationHeader, CodecError> {
    if !src.is_empty() {
        return Err(CodecError::invalid_payload(
            "GenerationProposal must be bodyless",
        ));
    }
    generation.ok_or_else(|| CodecError::invalid_payload("GenerationProposal missing generation"))
}

macro_rules! check_body {
    ($src:ident, $name:expr, ()) => {
        if $src.is_empty() {
            Ok(())
        } else {
            Err(CodecError::invalid_payload(concat!(
                $name,
                " must be bodyless"
            )))
        }
    };
    ($src:ident, $name:expr, $ty:ty) => {
        decode_body::<$ty>($src, 4 * super::super::LIMIT).map(drop)
    };
}

macro_rules! exchanges {
    ($($marker:ident: $method:ident($action:literal, $wire:tt, $request_generation:ident, $input:ty, $decode:ident)
        => $reply:ident($actor:ident, $output:tt, $encoder:ty, $generation:literal);)*) => {
        /// The correlated request admitted on the original configured link.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Method { $($method,)* }

        pub(in crate::control::wire) fn check_exchange(
            action: &str,
            src: &mut DecodeBuf<'_>,
        ) -> Option<std::result::Result<(), CodecError>> {
            match action {
                $($action => Some(check_body!(src, $action, $wire)),
                  stringify!($reply) => Some(check_body!(src, stringify!($reply), $output)),)*
                _ => None,
            }
        }

        impl Method {
            pub(in crate::control::wire) const fn action(self) -> &'static str {
                match self { $(Self::$method => $action,)* }
            }

            pub(in crate::control::wire) fn reply(self) -> (i64, &'static str) {
                match self { $(Self::$method => ($actor, stringify!($reply)),)* }
            }

            pub(in crate::control::wire) fn reply_generation(self) -> bool {
                match self { $(Self::$method => $generation,)* }
            }
        }

        $(
            pub(in crate::control::wire) struct $marker;
            impl Exchange for $marker {
                const METHOD: Method = Method::$method;
                const GENERATION: RequestGeneration = RequestGeneration::$request_generation;
                type Wire = $wire;
                type Input = $input;
                type Output = $output;
                type ReplyEncoder = $encoder;

                fn decode(
                    src: &mut DecodeBuf<'_>,
                    budget: usize,
                    generation: Option<GenerationHeader>,
                ) -> std::result::Result<Self::Input, CodecError> {
                    $decode(src, budget, generation)
                }
            }
        )*
    };
}

exchanges! {
    Register: NodeUp("NodeUp", NodeUp, Unspecified, NodeUp, body)
        => NodeUpAck(RS_ACTOR, NodeUpAck, FubstEncoder<NodeUpAck>, true);
    Upload: LfumUpload("LFUMUpload", LfumUpload, InBody, LfumUpload, body)
        => LFUMUploadReply(RA_ACTOR, (), EmptyEncoder, true);
    Propose: GenerationProposal("GenerationProposal", (), Header, GenerationHeader, proposal)
        => GenerationProposalReply(FM_ACTOR, GenerationProposalReply, FubstEncoder<GenerationProposalReply>, false);
}

impl Method {
    pub(in crate::control::wire) fn accepts_reply(self, props: &Properties) -> bool {
        (props.actor, props.action.as_str()) == self.reply()
            && !props.expects_reply
            && !props.uncorrelated_reply
            && props.high_priority
    }
}
