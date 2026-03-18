//! In-memory blob data storage for the Gateway.
//!
//! [`GatewayBlobStore`] holds uploaded blob data so that subsequent
//! [`CallRequest`](crate::protocol::messages::CallRequest) with a
//! `blob_id` metadata key can reference previously uploaded payloads.
//!
//! This complements the existing [`BlobManager`](super::BlobManager)
//! which tracks transfer *state* (offsets, checksums, completeness)
//! but does not store the actual bytes.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::RwLock;

/// Maximum size of a single blob (64 MiB).
pub const DEFAULT_MAX_BLOB_SIZE: usize = 64 * 1024 * 1024;

/// Maximum total size of all blobs in the store (512 MiB).
pub const DEFAULT_MAX_TOTAL_SIZE: usize = 512 * 1024 * 1024;

/// Blob store errors.
#[derive(Debug, Error)]
pub enum BlobStoreError {
    #[error("Blob not found: {0}")]
    NotFound(String),

    #[error("Blob already exists: {0}")]
    AlreadyExists(String),

    #[error("Blob too large: {size} exceeds limit {limit}")]
    TooLarge { size: u64, limit: usize },

    #[error("Store capacity exceeded: total {total} would exceed limit {limit}")]
    CapacityExceeded { total: usize, limit: usize },

    #[error("Invalid chunk offset: expected {expected}, got {got}")]
    InvalidOffset { expected: u64, got: u64 },

    #[error("Checksum mismatch for blob {0}")]
    ChecksumMismatch(String),

    #[error("Upload not in progress for blob {0}")]
    NotUploading(String),
}

/// Result type for blob store operations.
pub type BlobStoreResult<T> = Result<T, BlobStoreError>;

/// Internal stored blob.
struct StoredBlob {
    /// Accumulated data bytes.
    data: Vec<u8>,
    /// Declared total size from the upload start message.
    total_size: u64,
    /// MIME content type.
    content_type: String,
    /// Whether the upload has been finalized.
    finalized: bool,
    /// Creation time for expiration.
    created_at: Instant,
}

/// In-memory blob data store.
///
/// Thread-safe via `tokio::sync::RwLock`.  All public methods are
/// `async` to match the Gateway's async context.
pub struct GatewayBlobStore {
    blobs: Arc<RwLock<HashMap<String, StoredBlob>>>,
    max_blob_size: usize,
    max_total_size: usize,
}

impl GatewayBlobStore {
    /// Create a new store with default size limits.
    pub fn new() -> Self {
        Self::with_limits(DEFAULT_MAX_BLOB_SIZE, DEFAULT_MAX_TOTAL_SIZE)
    }

    /// Create a new store with custom size limits.
    pub fn with_limits(max_blob_size: usize, max_total_size: usize) -> Self {
        Self {
            blobs: Arc::new(RwLock::new(HashMap::new())),
            max_blob_size,
            max_total_size,
        }
    }

    /// Begin an upload.  Pre-checks size limits and registers the blob.
    pub async fn start_upload(
        &self,
        blob_id: &str,
        total_size: u64,
        content_type: String,
    ) -> BlobStoreResult<()> {
        if total_size as usize > self.max_blob_size {
            return Err(BlobStoreError::TooLarge {
                size: total_size,
                limit: self.max_blob_size,
            });
        }

        let mut blobs = self.blobs.write().await;

        if blobs.contains_key(blob_id) {
            return Err(BlobStoreError::AlreadyExists(blob_id.to_string()));
        }

        // Check aggregate capacity.
        let current_total: usize = blobs.values().map(|b| b.data.len()).sum();
        if current_total + total_size as usize > self.max_total_size {
            return Err(BlobStoreError::CapacityExceeded {
                total: current_total + total_size as usize,
                limit: self.max_total_size,
            });
        }

        blobs.insert(
            blob_id.to_string(),
            StoredBlob {
                data: Vec::with_capacity(total_size as usize),
                total_size,
                content_type,
                finalized: false,
                created_at: Instant::now(),
            },
        );

        Ok(())
    }

    /// Append a chunk of data to an in-progress upload.
    pub async fn append_chunk(
        &self,
        blob_id: &str,
        offset: u64,
        data: &[u8],
    ) -> BlobStoreResult<()> {
        let mut blobs = self.blobs.write().await;

        // First pass: validate and extract metadata needed for error reporting.
        let (current_len, total_size, finalized) = {
            let blob = blobs
                .get(blob_id)
                .ok_or_else(|| BlobStoreError::NotFound(blob_id.to_string()))?;
            (blob.data.len(), blob.total_size, blob.finalized)
        };

        if finalized {
            return Err(BlobStoreError::NotUploading(blob_id.to_string()));
        }

        let expected_offset = current_len as u64;
        if offset != expected_offset {
            return Err(BlobStoreError::InvalidOffset {
                expected: expected_offset,
                got: offset,
            });
        }

        // Reject chunk if it would exceed the declared total size.
        if total_size > 0 {
            let new_size = match current_len.checked_add(data.len()) {
                Some(s) => s,
                None => {
                    blobs.remove(blob_id);
                    return Err(BlobStoreError::TooLarge {
                        size: u64::MAX,
                        limit: total_size as usize,
                    });
                }
            };
            if new_size as u64 > total_size {
                blobs.remove(blob_id);
                return Err(BlobStoreError::TooLarge {
                    size: new_size as u64,
                    limit: total_size as usize,
                });
            }
        }

        // Second pass: actually append the data.
        let blob = blobs.get_mut(blob_id).expect("blob verified above");
        blob.data.extend_from_slice(data);
        Ok(())
    }

    /// Finalize an upload, optionally verifying a SHA-256 checksum.
    ///
    /// If `checksum` is empty, the checksum check is skipped.
    pub async fn finish_upload(&self, blob_id: &str, checksum: &[u8]) -> BlobStoreResult<()> {
        let mut blobs = self.blobs.write().await;
        let blob = blobs
            .get_mut(blob_id)
            .ok_or_else(|| BlobStoreError::NotFound(blob_id.to_string()))?;

        if blob.finalized {
            return Err(BlobStoreError::NotUploading(blob_id.to_string()));
        }

        // Verify checksum if provided.
        if !checksum.is_empty() {
            let computed = ring::digest::digest(&ring::digest::SHA256, &blob.data);
            if computed.as_ref() != checksum {
                // Remove the incomplete blob.
                blobs.remove(blob_id);
                return Err(BlobStoreError::ChecksumMismatch(blob_id.to_string()));
            }
        }

        // Verify total size matches declared size (if non-zero).
        if blob.total_size > 0 && blob.data.len() as u64 != blob.total_size {
            return Err(BlobStoreError::InvalidOffset {
                expected: blob.total_size,
                got: blob.data.len() as u64,
            });
        }

        blob.finalized = true;
        Ok(())
    }

    /// Retrieve a finalized blob's data and content type.
    ///
    /// Returns `None` if the blob does not exist or has not been
    /// finalized.
    pub async fn get(&self, blob_id: &str) -> Option<(Vec<u8>, String)> {
        let blobs = self.blobs.read().await;
        blobs.get(blob_id).and_then(|b| {
            if b.finalized {
                Some((b.data.clone(), b.content_type.clone()))
            } else {
                None
            }
        })
    }

    /// Delete a blob (finalized or in-progress).
    pub async fn delete(&self, blob_id: &str) -> bool {
        self.blobs.write().await.remove(blob_id).is_some()
    }

    /// Remove blobs older than `ttl`.  Returns the number removed.
    pub async fn cleanup_expired(&self, ttl: Duration) -> usize {
        if ttl.is_zero() {
            return 0;
        }
        let mut blobs = self.blobs.write().await;
        let before = blobs.len();
        blobs.retain(|_, b| b.created_at.elapsed() <= ttl);
        before - blobs.len()
    }

    /// Number of blobs currently stored.
    pub async fn count(&self) -> usize {
        self.blobs.read().await.len()
    }

    /// Total bytes of all stored blob data.
    pub async fn total_bytes(&self) -> u64 {
        let blobs = self.blobs.read().await;
        blobs.values().map(|b| b.data.len() as u64).sum()
    }
}

impl Default for GatewayBlobStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn start_upload_and_finalize() {
        let store = GatewayBlobStore::new();
        store
            .start_upload("blob-1", 5, "application/octet-stream".to_string())
            .await
            .unwrap();

        store.append_chunk("blob-1", 0, b"hello").await.unwrap();
        store.finish_upload("blob-1", &[]).await.unwrap();

        let (data, ct) = store.get("blob-1").await.unwrap();
        assert_eq!(data, b"hello");
        assert_eq!(ct, "application/octet-stream");
    }

    #[tokio::test]
    async fn get_returns_none_before_finalize() {
        let store = GatewayBlobStore::new();
        store
            .start_upload("blob-1", 3, String::new())
            .await
            .unwrap();
        store.append_chunk("blob-1", 0, b"abc").await.unwrap();

        assert!(store.get("blob-1").await.is_none());
    }

    #[tokio::test]
    async fn duplicate_upload_rejected() {
        let store = GatewayBlobStore::new();
        store
            .start_upload("blob-1", 1, String::new())
            .await
            .unwrap();

        let err = store
            .start_upload("blob-1", 1, String::new())
            .await
            .unwrap_err();
        assert!(matches!(err, BlobStoreError::AlreadyExists(_)));
    }

    #[tokio::test]
    async fn blob_too_large_rejected() {
        let store = GatewayBlobStore::with_limits(100, 1000);
        let err = store
            .start_upload("big", 200, String::new())
            .await
            .unwrap_err();
        assert!(matches!(err, BlobStoreError::TooLarge { .. }));
    }

    #[tokio::test]
    async fn capacity_exceeded_rejected() {
        let store = GatewayBlobStore::with_limits(100, 150);
        store.start_upload("a", 100, String::new()).await.unwrap();
        store.append_chunk("a", 0, &[0u8; 100]).await.unwrap();
        store.finish_upload("a", &[]).await.unwrap();

        let err = store
            .start_upload("b", 100, String::new())
            .await
            .unwrap_err();
        assert!(matches!(err, BlobStoreError::CapacityExceeded { .. }));
    }

    #[tokio::test]
    async fn invalid_offset_rejected() {
        let store = GatewayBlobStore::new();
        store
            .start_upload("blob-1", 10, String::new())
            .await
            .unwrap();
        store.append_chunk("blob-1", 0, b"abc").await.unwrap();

        let err = store.append_chunk("blob-1", 5, b"xyz").await.unwrap_err();
        assert!(matches!(err, BlobStoreError::InvalidOffset { .. }));
    }

    #[tokio::test]
    async fn delete_removes_blob() {
        let store = GatewayBlobStore::new();
        store
            .start_upload("blob-1", 3, String::new())
            .await
            .unwrap();
        store.append_chunk("blob-1", 0, b"abc").await.unwrap();
        store.finish_upload("blob-1", &[]).await.unwrap();

        assert!(store.delete("blob-1").await);
        assert!(store.get("blob-1").await.is_none());
        assert!(!store.delete("blob-1").await);
    }

    #[tokio::test]
    async fn cleanup_expired_removes_old_blobs() {
        let store = GatewayBlobStore::new();
        store.start_upload("old", 1, String::new()).await.unwrap();
        store.append_chunk("old", 0, b"x").await.unwrap();
        store.finish_upload("old", &[]).await.unwrap();

        // With a zero TTL, nothing is removed.
        assert_eq!(store.cleanup_expired(Duration::ZERO).await, 0);

        // With a very short TTL after a sleep, the blob is removed.
        tokio::time::sleep(Duration::from_millis(10)).await;
        let removed = store.cleanup_expired(Duration::from_millis(1)).await;
        assert_eq!(removed, 1);
        assert_eq!(store.count().await, 0);
    }

    #[tokio::test]
    async fn checksum_verification() {
        let store = GatewayBlobStore::new();
        let data = b"test data";
        let hash = ring::digest::digest(&ring::digest::SHA256, data);

        store
            .start_upload("blob-1", data.len() as u64, String::new())
            .await
            .unwrap();
        store.append_chunk("blob-1", 0, data).await.unwrap();
        store.finish_upload("blob-1", hash.as_ref()).await.unwrap();

        assert!(store.get("blob-1").await.is_some());
    }

    #[tokio::test]
    async fn wrong_checksum_deletes_blob() {
        let store = GatewayBlobStore::new();
        store
            .start_upload("blob-1", 3, String::new())
            .await
            .unwrap();
        store.append_chunk("blob-1", 0, b"abc").await.unwrap();

        let err = store
            .finish_upload("blob-1", &[0xFF; 32])
            .await
            .unwrap_err();
        assert!(matches!(err, BlobStoreError::ChecksumMismatch(_)));

        // Blob should be removed after checksum failure.
        assert!(store.get("blob-1").await.is_none());
        assert_eq!(store.count().await, 0);
    }

    #[tokio::test]
    async fn multi_chunk_upload() {
        let store = GatewayBlobStore::new();
        store
            .start_upload("blob-1", 9, "text/plain".to_string())
            .await
            .unwrap();

        store.append_chunk("blob-1", 0, b"aaa").await.unwrap();
        store.append_chunk("blob-1", 3, b"bbb").await.unwrap();
        store.append_chunk("blob-1", 6, b"ccc").await.unwrap();
        store.finish_upload("blob-1", &[]).await.unwrap();

        let (data, _) = store.get("blob-1").await.unwrap();
        assert_eq!(data, b"aaabbbccc");
    }

    #[tokio::test]
    async fn total_bytes_tracks_stored_data() {
        let store = GatewayBlobStore::new();
        assert_eq!(store.total_bytes().await, 0);

        // Add first blob (5 bytes).
        store.start_upload("a", 5, String::new()).await.unwrap();
        store.append_chunk("a", 0, b"hello").await.unwrap();
        store.finish_upload("a", &[]).await.unwrap();
        assert_eq!(store.total_bytes().await, 5);

        // Add second blob (3 bytes).
        store.start_upload("b", 3, String::new()).await.unwrap();
        store.append_chunk("b", 0, b"abc").await.unwrap();
        store.finish_upload("b", &[]).await.unwrap();
        assert_eq!(store.total_bytes().await, 8);

        // Delete first blob.
        store.delete("a").await;
        assert_eq!(store.total_bytes().await, 3);
    }

    #[tokio::test]
    async fn append_chunk_overflow_rejected_and_cleaned() {
        let store = GatewayBlobStore::new();
        store
            .start_upload("blob-1", 5, String::new())
            .await
            .unwrap();
        store.append_chunk("blob-1", 0, b"abc").await.unwrap();

        // This chunk would make total 6 bytes, exceeding declared 5.
        let err = store.append_chunk("blob-1", 3, b"xyz").await.unwrap_err();
        assert!(matches!(err, BlobStoreError::TooLarge { .. }));

        // Blob should be removed after overflow.
        assert_eq!(store.count().await, 0);
    }
}
