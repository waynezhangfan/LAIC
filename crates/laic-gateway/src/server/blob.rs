//! Blob transfer management for large data
//!
//! Manages blob uploads and downloads with chunking support.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::RwLock;

/// Blob transfer errors
#[derive(Debug, Error)]
pub enum BlobError {
    #[error("Blob not found: {0}")]
    NotFound(String),

    #[error("Blob already exists: {0}")]
    AlreadyExists(String),

    #[error("Invalid chunk: expected offset {expected}, got {got}")]
    InvalidChunk { expected: u64, got: u64 },

    #[error("Checksum mismatch")]
    ChecksumMismatch,

    #[error("Transfer expired")]
    Expired,

    #[error("Transfer cancelled")]
    Cancelled,

    #[error("Too many concurrent transfers: limit is {0}")]
    CapacityExceeded(usize),
}

/// Result type for blob operations
pub type BlobResult<T> = Result<T, BlobError>;

/// Blob transfer direction
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobDirection {
    Upload,
    Download,
}

/// Blob transfer state
#[derive(Debug, Clone)]
pub struct BlobTransferState {
    /// Blob ID
    pub blob_id: String,
    /// Transfer direction
    pub direction: BlobDirection,
    /// Total size in bytes
    pub total_size: u64,
    /// Bytes transferred so far
    pub transferred: u64,
    /// Content type
    pub content_type: String,
    /// Expected checksum (SHA-256)
    pub checksum: Vec<u8>,
    /// Current chunk index
    pub chunk_index: u32,
    /// Whether transfer is complete
    pub completed: bool,
    /// Creation time
    created_at: Instant,
    /// Last activity time
    last_activity: Instant,
}

impl BlobTransferState {
    /// Create a new upload state
    pub fn new_upload(
        blob_id: String,
        total_size: u64,
        content_type: String,
        checksum: Vec<u8>,
    ) -> Self {
        let now = Instant::now();
        Self {
            blob_id,
            direction: BlobDirection::Upload,
            total_size,
            transferred: 0,
            content_type,
            checksum,
            chunk_index: 0,
            completed: false,
            created_at: now,
            last_activity: now,
        }
    }

    /// Create a new download state
    pub fn new_download(blob_id: String, total_size: u64) -> Self {
        let now = Instant::now();
        Self {
            blob_id,
            direction: BlobDirection::Download,
            total_size,
            transferred: 0,
            content_type: String::new(),
            checksum: Vec::new(),
            chunk_index: 0,
            completed: false,
            created_at: now,
            last_activity: now,
        }
    }

    /// Record chunk transfer
    pub fn record_chunk(&mut self, offset: u64, size: usize) -> BlobResult<()> {
        if offset != self.transferred {
            return Err(BlobError::InvalidChunk {
                expected: self.transferred,
                got: offset,
            });
        }
        self.transferred += size as u64;
        self.chunk_index += 1;
        self.last_activity = Instant::now();
        Ok(())
    }

    /// Check if transfer is complete
    pub fn is_complete(&self) -> bool {
        self.transferred >= self.total_size
    }

    /// Mark as completed
    pub fn mark_completed(&mut self) {
        self.completed = true;
        self.last_activity = Instant::now();
    }

    /// Check if transfer has expired based on idle timeout
    ///
    /// Returns `false` if `idle_timeout` is zero (disables expiration).
    pub fn is_expired(&self, idle_timeout: Duration) -> bool {
        !idle_timeout.is_zero() && self.last_activity.elapsed() > idle_timeout
    }

    /// Get time since last activity
    pub fn idle_duration(&self) -> Duration {
        self.last_activity.elapsed()
    }

    /// Get total transfer duration
    pub fn age(&self) -> Duration {
        self.created_at.elapsed()
    }
}

/// Default maximum concurrent transfers
pub const DEFAULT_MAX_BLOB_TRANSFERS: usize = 100;

/// Blob transfer manager
pub struct BlobManager {
    transfers: Arc<RwLock<HashMap<String, BlobTransferState>>>,
    max_transfers: usize,
}

impl Default for BlobManager {
    fn default() -> Self {
        Self::new()
    }
}

impl BlobManager {
    /// Create a new blob manager with default limits
    pub fn new() -> Self {
        Self::with_max_transfers(DEFAULT_MAX_BLOB_TRANSFERS)
    }

    /// Create a new blob manager with custom max transfers limit
    pub fn with_max_transfers(max_transfers: usize) -> Self {
        Self {
            transfers: Arc::new(RwLock::new(HashMap::new())),
            max_transfers,
        }
    }

    /// Get the maximum allowed concurrent transfers
    pub fn max_transfers(&self) -> usize {
        self.max_transfers
    }

    /// Start an upload
    pub async fn start_upload(
        &self,
        blob_id: String,
        total_size: u64,
        content_type: String,
        checksum: Vec<u8>,
    ) -> BlobResult<()> {
        let mut transfers = self.transfers.write().await;
        if transfers.len() >= self.max_transfers {
            return Err(BlobError::CapacityExceeded(self.max_transfers));
        }
        if transfers.contains_key(&blob_id) {
            return Err(BlobError::AlreadyExists(blob_id));
        }
        let state =
            BlobTransferState::new_upload(blob_id.clone(), total_size, content_type, checksum);
        transfers.insert(blob_id, state);
        Ok(())
    }

    /// Record upload chunk
    pub async fn upload_chunk(&self, blob_id: &str, offset: u64, size: usize) -> BlobResult<u32> {
        let mut transfers = self.transfers.write().await;
        let state = transfers
            .get_mut(blob_id)
            .ok_or_else(|| BlobError::NotFound(blob_id.to_string()))?;
        state.record_chunk(offset, size)?;
        Ok(state.chunk_index)
    }

    /// Complete an upload
    pub async fn end_upload(&self, blob_id: &str, final_checksum: &[u8]) -> BlobResult<()> {
        let mut transfers = self.transfers.write().await;
        let state = transfers
            .get_mut(blob_id)
            .ok_or_else(|| BlobError::NotFound(blob_id.to_string()))?;

        // Verify checksum matches
        if state.checksum != final_checksum {
            return Err(BlobError::ChecksumMismatch);
        }

        // Verify all data transferred
        if !state.is_complete() {
            return Err(BlobError::InvalidChunk {
                expected: state.total_size,
                got: state.transferred,
            });
        }

        state.mark_completed();
        Ok(())
    }

    /// Start a download
    pub async fn start_download(&self, blob_id: String, total_size: u64) -> BlobResult<()> {
        let mut transfers = self.transfers.write().await;
        if transfers.len() >= self.max_transfers {
            return Err(BlobError::CapacityExceeded(self.max_transfers));
        }
        if transfers.contains_key(&blob_id) {
            return Err(BlobError::AlreadyExists(blob_id));
        }
        let state = BlobTransferState::new_download(blob_id.clone(), total_size);
        transfers.insert(blob_id, state);
        Ok(())
    }

    /// Record download chunk
    pub async fn download_chunk(
        &self,
        blob_id: &str,
        offset: u64,
        size: usize,
    ) -> BlobResult<bool> {
        let mut transfers = self.transfers.write().await;
        let state = transfers
            .get_mut(blob_id)
            .ok_or_else(|| BlobError::NotFound(blob_id.to_string()))?;
        state.record_chunk(offset, size)?;
        Ok(state.is_complete())
    }

    /// Get transfer state
    pub async fn get_transfer(&self, blob_id: &str) -> BlobResult<BlobTransferState> {
        let transfers = self.transfers.read().await;
        transfers
            .get(blob_id)
            .cloned()
            .ok_or_else(|| BlobError::NotFound(blob_id.to_string()))
    }

    /// Delete a transfer
    pub async fn delete(&self, blob_id: &str) -> BlobResult<()> {
        let mut transfers = self.transfers.write().await;
        transfers
            .remove(blob_id)
            .map(|_| ())
            .ok_or_else(|| BlobError::NotFound(blob_id.to_string()))
    }

    /// Cancel a transfer
    pub async fn cancel(&self, blob_id: &str) -> BlobResult<()> {
        self.delete(blob_id).await
    }

    /// Clean up expired transfers
    ///
    /// Returns the number of transfers removed
    pub async fn cleanup_expired(&self, idle_timeout: Duration) -> usize {
        let mut transfers = self.transfers.write().await;
        let before_count = transfers.len();

        transfers.retain(|_, state| !state.is_expired(idle_timeout));

        before_count - transfers.len()
    }

    /// Get the number of active transfers
    pub async fn active_count(&self) -> usize {
        self.transfers.read().await.len()
    }

    /// List all transfer IDs
    pub async fn list_transfers(&self) -> Vec<String> {
        self.transfers.read().await.keys().cloned().collect()
    }
}
