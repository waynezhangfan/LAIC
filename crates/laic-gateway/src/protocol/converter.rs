//! Protocol converter between protobuf and LAIC internal types
//!
//! Bridges remote (protobuf) and local (repr(C)) message formats.

use super::messages::{CallRequest, CallResponse};
use thiserror::Error;

/// Conversion errors
#[derive(Debug, Error)]
pub enum ConvertError {
    #[error("Missing required field: {0}")]
    MissingField(&'static str),

    #[error("Invalid payload: {0}")]
    InvalidPayload(String),
}

/// Result type for conversions
pub type ConvertResult<T> = Result<T, ConvertError>;

/// Internal call request representation
#[derive(Debug, Clone)]
pub struct InternalCallRequest {
    pub skill_id: String,
    pub payload: Vec<u8>,
}

/// Internal call response representation
#[derive(Debug, Clone)]
pub struct InternalCallResponse {
    pub payload: Vec<u8>,
}

/// Convert protobuf CallRequest to internal format
pub fn from_proto_call(req: &CallRequest) -> ConvertResult<InternalCallRequest> {
    Ok(InternalCallRequest {
        skill_id: req.skill_id.clone(),
        payload: req.payload.clone(),
    })
}

/// Convert internal response to protobuf CallResponse
pub fn to_proto_response(resp: &InternalCallResponse) -> CallResponse {
    CallResponse {
        payload: resp.payload.clone(),
        metadata: Default::default(),
    }
}
