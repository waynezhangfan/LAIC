//! Blob manager integration tests

use laic_gateway::server::BlobManager;
use std::time::Duration;

#[tokio::test]
async fn test_blob_upload_flow() {
    let manager = BlobManager::new();

    let blob_id = "test-blob-001".to_string();
    let checksum = vec![1, 2, 3, 4];

    // Start upload
    manager
        .start_upload(
            blob_id.clone(),
            1000,
            "application/octet-stream".to_string(),
            checksum.clone(),
        )
        .await
        .expect("Failed to start upload");

    // Upload chunks
    manager
        .upload_chunk(&blob_id, 0, 500)
        .await
        .expect("Chunk 1 failed");
    manager
        .upload_chunk(&blob_id, 500, 500)
        .await
        .expect("Chunk 2 failed");

    // Complete upload
    manager
        .end_upload(&blob_id, &checksum)
        .await
        .expect("End upload failed");

    println!("Blob upload flow completed successfully");
}

#[tokio::test]
async fn test_blob_expiration() {
    let manager = BlobManager::new();

    // Start a transfer
    manager
        .start_upload(
            "expire-test".to_string(),
            100,
            "text/plain".to_string(),
            vec![],
        )
        .await
        .expect("Failed to start upload");

    assert_eq!(manager.active_count().await, 1);

    // Cleanup with very short timeout - should expire immediately
    let removed = manager.cleanup_expired(Duration::from_nanos(1)).await;
    assert_eq!(removed, 1);
    assert_eq!(manager.active_count().await, 0);

    println!("Blob expiration cleanup works correctly");
}

#[tokio::test]
async fn test_blob_capacity_limit() {
    // Create manager with limit of 2
    let manager = BlobManager::with_max_transfers(2);

    // First two should succeed
    manager
        .start_upload("blob-1".to_string(), 100, "text/plain".to_string(), vec![])
        .await
        .expect("First upload should succeed");
    manager
        .start_upload("blob-2".to_string(), 100, "text/plain".to_string(), vec![])
        .await
        .expect("Second upload should succeed");

    // Third should fail with CapacityExceeded
    let result = manager
        .start_upload("blob-3".to_string(), 100, "text/plain".to_string(), vec![])
        .await;
    assert!(result.is_err());

    // Delete one and try again
    manager
        .delete("blob-1")
        .await
        .expect("Delete should succeed");
    manager
        .start_upload("blob-3".to_string(), 100, "text/plain".to_string(), vec![])
        .await
        .expect("Third upload should succeed after delete");

    println!("Blob capacity limit works correctly");
}
