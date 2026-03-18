//! Handshake protocol for connection establishment
//!
//! Handles version negotiation and capability exchange.

use super::messages::{Capabilities, HandshakeRequest, HandshakeResponse, ProtocolVersion};
use thiserror::Error;

/// Server context for handshake processing
#[derive(Debug, Clone, Default)]
pub struct HandshakeContext {
    /// Server certificate fingerprint (SHA-256)
    pub server_fingerprint: Vec<u8>,
}

impl HandshakeContext {
    /// Create context with server fingerprint
    pub fn with_fingerprint(fingerprint: &[u8; 32]) -> Self {
        Self {
            server_fingerprint: fingerprint.to_vec(),
        }
    }
}

/// Current protocol version
pub const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion {
    major: 1,
    minor: 2,
    patch: 0,
};

/// Minimum supported protocol version (backward compatible range)
pub const MIN_SUPPORTED_VERSION: ProtocolVersion = ProtocolVersion {
    major: 1,
    minor: 1,
    patch: 0,
};

/// Handshake errors
#[derive(Debug, Error)]
pub enum HandshakeError {
    #[error("Version mismatch: server {server:?}, client {client:?}")]
    VersionMismatch {
        server: ProtocolVersion,
        client: ProtocolVersion,
    },

    #[error("Handshake rejected: {0}")]
    Rejected(String),

    #[error("Invalid handshake state")]
    InvalidState,
}

/// Default server capabilities
pub fn default_capabilities() -> Capabilities {
    Capabilities {
        supports_streaming: true,
        supports_blob: true,
        supports_backpressure: true,
        supports_compression: false,
        max_blob_size: 64 * 1024 * 1024, // 64 MB
        max_blob_chunk_size: 1_048_576,  // 1 MiB
        max_concurrent_streams: 100,
        stream_buffer_capacity: 16,
        max_concurrent_calls: 100,
        compression_algorithms: vec![],
    }
}

/// Generate a cryptographically secure random connection ID
fn rand_connection_id() -> u64 {
    use ring::rand::{SecureRandom, SystemRandom};

    let rng = SystemRandom::new();
    let mut bytes = [0u8; 8];
    rng.fill(&mut bytes).expect("SystemRandom failed");
    u64::from_le_bytes(bytes)
}

/// Process a handshake request and generate response
///
/// # Arguments
/// * `req` - The handshake request from client
/// * `ctx` - Server context containing fingerprint and other server info
pub fn process_handshake(
    req: &HandshakeRequest,
    ctx: &HandshakeContext,
) -> Result<HandshakeResponse, HandshakeError> {
    // Check version compatibility (major version must match)
    let client_version = req.client_version.as_ref().unwrap_or(&ProtocolVersion {
        major: 0,
        minor: 0,
        patch: 0,
    });

    if client_version.major != PROTOCOL_VERSION.major {
        return Err(HandshakeError::VersionMismatch {
            server: PROTOCOL_VERSION,
            client: *client_version,
        });
    }

    // Build response with negotiated capabilities
    let server_caps = default_capabilities();
    let negotiated = negotiate_capabilities(&server_caps, req.client_capabilities.as_ref());

    Ok(HandshakeResponse {
        server_version: Some(PROTOCOL_VERSION),
        negotiated_capabilities: Some(negotiated),
        connection_id: rand_connection_id(),
        heartbeat_interval_ms: 30000,
        server_fingerprint: ctx.server_fingerprint.clone(),
        min_supported_version: Some(MIN_SUPPORTED_VERSION),
        max_supported_version: Some(PROTOCOL_VERSION),
    })
}

/// Negotiate capabilities between server and client
fn negotiate_capabilities(server: &Capabilities, client: Option<&Capabilities>) -> Capabilities {
    let client = match client {
        Some(c) => c,
        None => return server.clone(),
    };

    Capabilities {
        supports_streaming: server.supports_streaming && client.supports_streaming,
        supports_blob: server.supports_blob && client.supports_blob,
        supports_backpressure: server.supports_backpressure && client.supports_backpressure,
        supports_compression: server.supports_compression && client.supports_compression,
        max_blob_size: server.max_blob_size.min(client.max_blob_size),
        max_blob_chunk_size: server.max_blob_chunk_size.min(client.max_blob_chunk_size),
        max_concurrent_streams: server
            .max_concurrent_streams
            .min(client.max_concurrent_streams),
        stream_buffer_capacity: server
            .stream_buffer_capacity
            .min(client.stream_buffer_capacity),
        max_concurrent_calls: server.max_concurrent_calls.min(client.max_concurrent_calls),
        compression_algorithms: vec![],
    }
}
