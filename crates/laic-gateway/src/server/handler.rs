//! Request handler for processing incoming messages
//!
//! Handles different request types and dispatches to appropriate handlers.

use crate::protocol::messages::request::Payload as ReqPayload;
use crate::protocol::messages::response::Payload as RespPayload;
use crate::protocol::messages::{Request, RequestId, Response, Timestamp};
use crate::protocol::{process_handshake, HandshakeContext, HandshakeError};
use crate::server::stream::StreamError;
use thiserror::Error;

/// Handler errors
#[derive(Debug, Error)]
pub enum HandlerError {
    #[error("Handshake failed: {0}")]
    Handshake(#[from] HandshakeError),

    #[error("Stream error: {0}")]
    Stream(#[from] StreamError),

    #[error("Unknown request type")]
    UnknownRequest,

    #[error("Missing payload")]
    MissingPayload,
}

/// Handle an incoming request
///
/// # Arguments
/// * `req` - The incoming request
/// * `ctx` - Handshake context containing server fingerprint
pub fn handle_request(req: Request, ctx: &HandshakeContext) -> Result<Response, HandlerError> {
    let request_id = req.id;

    let payload = match req.payload {
        Some(p) => p,
        None => return Err(HandlerError::MissingPayload),
    };

    let response_payload = match payload {
        ReqPayload::Handshake(hs) => {
            let resp = process_handshake(&hs, ctx)?;
            RespPayload::Handshake(resp)
        }
        _ => return Err(HandlerError::UnknownRequest),
    };

    Ok(build_response(request_id, response_payload))
}

/// Build a response with timestamp
fn build_response(id: Option<RequestId>, payload: RespPayload) -> Response {
    use std::time::{SystemTime, UNIX_EPOCH};

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();

    Response {
        id,
        timestamp: Some(Timestamp {
            seconds: now.as_secs() as i64,
            nanos: now.subsec_nanos() as i32,
        }),
        payload: Some(payload),
    }
}
