//! Integration Tests
//!
//! End-to-end tests for the LAIC skill system.

use hello_skill::EchoSkill;
use laic_sdk::prelude::*;

/// Test EchoSkill basic functionality
#[tokio::test]
async fn test_echo_skill_basic() {
    let skill = EchoSkill::new();

    let request = SkillRequest {
        request_id: 1,
        skill_id: "echo".to_string(),
        payload: b"Hello, World!".to_vec(),
        timestamp_ns: 0,
        metadata: Metadata::new(),
    };

    let response = skill.handle(request).await.unwrap();

    assert_eq!(response.request_id, 1);
    assert_eq!(response.status, ResponseStatus::Success);
    assert_eq!(response.payload, b"Hello, World!".to_vec());
}

/// Test EchoSkill with empty payload
#[tokio::test]
async fn test_echo_skill_empty_payload() {
    let skill = EchoSkill::new();

    let request = SkillRequest {
        request_id: 2,
        skill_id: "echo".to_string(),
        payload: vec![],
        timestamp_ns: 0,
        metadata: Metadata::new(),
    };

    let response = skill.handle(request).await.unwrap();

    assert_eq!(response.request_id, 2);
    assert_eq!(response.status, ResponseStatus::Success);
    assert!(response.payload.is_empty());
}

/// Test EchoSkill with large payload
#[tokio::test]
async fn test_echo_skill_large_payload() {
    let skill = EchoSkill::new();

    // 1MB payload
    let large_payload: Vec<u8> = (0..1_000_000).map(|i| (i % 256) as u8).collect();

    let request = SkillRequest {
        request_id: 3,
        skill_id: "echo".to_string(),
        payload: large_payload.clone(),
        timestamp_ns: 0,
        metadata: Metadata::new(),
    };

    let response = skill.handle(request).await.unwrap();

    assert_eq!(response.request_id, 3);
    assert_eq!(response.status, ResponseStatus::Success);
    assert_eq!(response.payload.len(), 1_000_000);
    assert_eq!(response.payload, large_payload);
}

/// Test EchoSkill descriptor
#[test]
fn test_echo_skill_descriptor() {
    let skill = EchoSkill::new();
    let descriptor = skill.descriptor();

    assert_eq!(descriptor.id, "echo");
    assert_eq!(descriptor.name, "Echo Skill");
    assert_eq!(descriptor.version, "1.0.0");
}

/// Test SkillResponse creation methods
#[test]
fn test_skill_response_methods() {
    // Success response
    let success = SkillResponse::success(100, vec![1, 2, 3]);
    assert_eq!(success.request_id, 100);
    assert_eq!(success.status, ResponseStatus::Success);
    assert_eq!(success.payload, vec![1, 2, 3]);
    assert!(success.error_message.is_none());

    // Error response
    let error = SkillResponse::error(101, "Test error");
    assert_eq!(error.request_id, 101);
    assert_eq!(error.status, ResponseStatus::Error);
    assert!(error.payload.is_empty());
    assert_eq!(error.error_message, Some("Test error".to_string()));

    // Timeout response
    let timeout = SkillResponse::timeout(102);
    assert_eq!(timeout.request_id, 102);
    assert_eq!(timeout.status, ResponseStatus::Timeout);
}

/// Test LaicConfig default values
#[test]
fn test_config_defaults() {
    let config = LaicConfig::default();

    assert_eq!(config.node_name, "laic-node");
    assert_eq!(config.shared_memory_size, 64 * 1024 * 1024);
    assert_eq!(config.max_publishers, 256);
    assert_eq!(config.max_subscribers, 256);
    assert_eq!(config.default_timeout_ms, 5000);
}

/// Test LaicConfig builder pattern
#[test]
fn test_config_builder() {
    let config = LaicConfig::new("test-node")
        .with_shared_memory_size(128 * 1024 * 1024)
        .with_timeout_ms(10000);

    assert_eq!(config.node_name, "test-node");
    assert_eq!(config.shared_memory_size, 128 * 1024 * 1024);
    assert_eq!(config.default_timeout_ms, 10000);
}

/// Test multiple sequential requests
#[tokio::test]
async fn test_multiple_sequential_requests() {
    let skill = EchoSkill::new();

    for i in 0..100 {
        let request = SkillRequest {
            request_id: i,
            skill_id: "echo".to_string(),
            payload: format!("Message {}", i).into_bytes(),
            timestamp_ns: 0,
            metadata: Metadata::new(),
        };

        let response = skill.handle(request).await.unwrap();
        assert_eq!(response.request_id, i);
        assert_eq!(response.status, ResponseStatus::Success);
    }
}

/// Test concurrent requests
#[tokio::test]
async fn test_concurrent_requests() {
    let skill = std::sync::Arc::new(EchoSkill::new());
    let mut handles = vec![];

    for i in 0..10 {
        let skill_clone = skill.clone();
        let handle = tokio::spawn(async move {
            let request = SkillRequest {
                request_id: i,
                skill_id: "echo".to_string(),
                payload: format!("Concurrent {}", i).into_bytes(),
                timestamp_ns: 0,
                metadata: Metadata::new(),
            };

            skill_clone.handle(request).await
        });
        handles.push(handle);
    }

    for (i, handle) in handles.into_iter().enumerate() {
        let response = handle.await.unwrap().unwrap();
        assert_eq!(response.request_id, i as u64);
        assert_eq!(response.status, ResponseStatus::Success);
    }
}

// ============================================================================
// Capability Negotiation Tests
// ============================================================================

/// Test Capabilities default values
#[test]
fn test_capabilities_default() {
    use laic_core::Capabilities;

    let caps = Capabilities::default();
    assert!(!caps.supports_blob());
    assert_eq!(caps.max_blob, 0);
    assert_eq!(caps.max_inline, 64 * 1024); // 64KB
}

/// Test Capabilities with blob support
#[test]
fn test_capabilities_with_blob() {
    use laic_core::Capabilities;

    let caps = Capabilities::with_blob_support(64 * 1024 * 1024);
    assert!(caps.supports_blob());
    assert_eq!(caps.max_blob, 64 * 1024 * 1024);
}

/// Test Capabilities negotiation - both support blob
#[test]
fn test_capabilities_negotiate_both_blob() {
    use laic_core::Capabilities;

    let client = Capabilities::with_blob_support(32 * 1024 * 1024);
    let server = Capabilities::with_blob_support(64 * 1024 * 1024);

    let negotiated = client.negotiate(&server);
    assert!(negotiated.supports_blob());
    // Should use minimum of both
    assert_eq!(negotiated.max_blob, 32 * 1024 * 1024);
}

/// Test Capabilities negotiation - one side no blob
#[test]
fn test_capabilities_negotiate_one_no_blob() {
    use laic_core::Capabilities;

    let client = Capabilities::with_blob_support(64 * 1024 * 1024);
    let server = Capabilities::default(); // No blob support

    let negotiated = client.negotiate(&server);
    // Should disable blob if either side doesn't support
    assert!(!negotiated.supports_blob());
    assert_eq!(negotiated.max_blob, 0);
}

/// Test LaicConfig capabilities generation
#[test]
fn test_config_capabilities() {
    use laic_sdk::LaicConfig;

    // Default config - no blob support
    let config = LaicConfig::new("test");
    let caps = config.capabilities();
    assert!(!caps.supports_blob());

    // Config with blob support (P1: now supports up to 64MB)
    let config = LaicConfig::new("test").with_blob_support(64 * 1024 * 1024);
    let caps = config.capabilities();
    assert!(caps.supports_blob());
    // P1 implementation supports up to 64MB
    assert_eq!(caps.max_blob, 64 * 1024 * 1024);
}
