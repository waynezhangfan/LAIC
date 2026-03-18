//! Handshake protocol integration tests

use laic_gateway::protocol::handshake::MIN_SUPPORTED_VERSION;
use laic_gateway::protocol::messages::{HandshakeRequest, ProtocolVersion};
use laic_gateway::protocol::{process_handshake, HandshakeContext, PROTOCOL_VERSION};

#[test]
fn test_handshake_success() {
    let request = HandshakeRequest {
        client_version: Some(PROTOCOL_VERSION),
        client_id: "test-client".to_string(),
        client_name: "Test Client".to_string(),
        client_capabilities: None,
        auth: None,
        expected_server_fingerprint: vec![],
    };

    // Create context with a test fingerprint
    let test_fingerprint: [u8; 32] = [0xAB; 32];
    let ctx = HandshakeContext::with_fingerprint(&test_fingerprint);

    let response = process_handshake(&request, &ctx).expect("Handshake should succeed");

    assert!(response.connection_id != 0);
    assert_eq!(response.server_version, Some(PROTOCOL_VERSION));
    assert_eq!(response.server_fingerprint.len(), 32);
    assert_eq!(response.server_fingerprint, test_fingerprint.to_vec());
    assert_eq!(response.min_supported_version, Some(MIN_SUPPORTED_VERSION));
    assert_eq!(response.max_supported_version, Some(PROTOCOL_VERSION));
    println!(
        "Handshake successful, connection_id: {}",
        response.connection_id
    );
}

#[test]
fn test_handshake_version_mismatch() {
    let request = HandshakeRequest {
        client_version: Some(ProtocolVersion {
            major: 0,
            minor: 0,
            patch: 1,
        }),
        client_id: "test-client".to_string(),
        client_name: "Test Client".to_string(),
        client_capabilities: None,
        auth: None,
        expected_server_fingerprint: vec![],
    };

    let ctx = HandshakeContext::default();
    let result = process_handshake(&request, &ctx);
    assert!(result.is_err());
    println!("Version mismatch correctly rejected");
}
