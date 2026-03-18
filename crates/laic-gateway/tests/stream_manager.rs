//! Stream manager integration tests

use laic_gateway::server::{StreamDirection, StreamManager, DEFAULT_INITIAL_CREDIT};
use std::time::Duration;

#[tokio::test]
async fn test_stream_create_and_get() {
    let manager = StreamManager::new();

    let request_id = 12345u64;
    manager
        .start_stream(
            request_id,
            "test-skill".to_string(),
            StreamDirection::ServerToClient,
            DEFAULT_INITIAL_CREDIT,
        )
        .await
        .expect("Failed to start stream");

    let state = manager.get_stream(request_id).await;
    assert!(state.is_ok());

    let state = state.unwrap();
    assert_eq!(state.request_id, request_id);
    assert_eq!(state.credit, DEFAULT_INITIAL_CREDIT);
    println!("Stream created with credit: {}", state.credit);
}

#[tokio::test]
async fn test_stream_end() {
    let manager = StreamManager::new();

    let request_id = 99999u64;
    manager
        .start_stream(
            request_id,
            "test-skill".to_string(),
            StreamDirection::ClientToServer,
            8,
        )
        .await
        .expect("Failed to start stream");

    let final_state = manager.end_stream(request_id).await;
    assert!(final_state.is_ok());

    // Stream should no longer exist
    let result = manager.get_stream(request_id).await;
    assert!(result.is_err());
    println!("Stream ended successfully");
}

#[tokio::test]
async fn test_stream_expiration() {
    let manager = StreamManager::new();

    // Start a stream
    manager
        .start_stream(
            11111u64,
            "expire-test".to_string(),
            StreamDirection::ServerToClient,
            8,
        )
        .await
        .expect("Failed to start stream");

    assert_eq!(manager.active_count().await, 1);

    // Cleanup with very short timeout - should expire immediately
    let removed = manager.cleanup_expired(Duration::from_nanos(1)).await;
    assert_eq!(removed, 1);
    assert_eq!(manager.active_count().await, 0);

    println!("Stream expiration cleanup works correctly");
}

#[tokio::test]
async fn test_stream_capacity_limit() {
    // Create manager with limit of 2
    let manager = StreamManager::with_max_streams(2);

    // First two should succeed
    manager
        .start_stream(1, "skill-1".to_string(), StreamDirection::ServerToClient, 8)
        .await
        .expect("First stream should succeed");
    manager
        .start_stream(2, "skill-2".to_string(), StreamDirection::ClientToServer, 8)
        .await
        .expect("Second stream should succeed");

    // Third should fail with CapacityExceeded
    let result = manager
        .start_stream(3, "skill-3".to_string(), StreamDirection::ServerToClient, 8)
        .await;
    assert!(result.is_err());

    // End one and try again
    manager
        .end_stream(1)
        .await
        .expect("End stream should succeed");
    manager
        .start_stream(3, "skill-3".to_string(), StreamDirection::ServerToClient, 8)
        .await
        .expect("Third stream should succeed after end");

    println!("Stream capacity limit works correctly");
}
