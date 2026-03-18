//! Stream state management for remote streaming
//!
//! Manages active streams with credit-based flow control.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::RwLock;

/// Stream errors
#[derive(Debug, Error)]
pub enum StreamError {
    #[error("Stream not found: {0}")]
    NotFound(u64),

    #[error("Stream already exists: {0}")]
    AlreadyExists(u64),

    #[error("No credit available")]
    NoCredit,

    #[error("Invalid sequence: expected {expected}, got {got}")]
    InvalidSequence { expected: u64, got: u64 },

    #[error("Stream cancelled: {0}")]
    Cancelled(String),

    #[error("Too many concurrent streams: limit is {0}")]
    CapacityExceeded(usize),
}

/// Result type for stream operations
pub type StreamResult<T> = Result<T, StreamError>;

/// Stream direction
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamDirection {
    /// Client sending to server (upload)
    ClientToServer,
    /// Server sending to client (download)
    ServerToClient,
}

/// Stream state
#[derive(Debug, Clone)]
pub struct StreamState {
    /// Request ID this stream belongs to
    pub request_id: u64,
    /// Skill ID
    pub skill_id: String,
    /// Stream direction
    pub direction: StreamDirection,
    /// Available credit (chunks allowed to send)
    pub credit: u32,
    /// Next expected sequence number
    pub next_sequence: u64,
    /// Highest acknowledged sequence
    pub acked_sequence: u64,
    /// Total bytes transferred
    pub total_bytes: u64,
    /// Whether stream has ended
    pub ended: bool,
    /// Creation time
    created_at: Instant,
    /// Last activity time
    last_activity: Instant,
}

impl StreamState {
    /// Create a new stream state
    pub fn new(
        request_id: u64,
        skill_id: String,
        direction: StreamDirection,
        initial_credit: u32,
    ) -> Self {
        let now = Instant::now();
        Self {
            request_id,
            skill_id,
            direction,
            credit: initial_credit,
            next_sequence: 0,
            acked_sequence: 0,
            total_bytes: 0,
            ended: false,
            created_at: now,
            last_activity: now,
        }
    }

    /// Check if we can send more data
    pub fn can_send(&self) -> bool {
        self.credit > 0 && !self.ended
    }

    /// Consume one credit for sending
    pub fn consume_credit(&mut self) -> StreamResult<()> {
        if self.credit == 0 {
            return Err(StreamError::NoCredit);
        }
        self.credit -= 1;
        Ok(())
    }

    /// Add credit from ACK
    pub fn add_credit(&mut self, window_update: u32) {
        self.credit = self.credit.saturating_add(window_update);
    }

    /// Record sent/received data
    pub fn record_data(&mut self, sequence: u64, size: usize) -> StreamResult<()> {
        if sequence != self.next_sequence {
            return Err(StreamError::InvalidSequence {
                expected: self.next_sequence,
                got: sequence,
            });
        }
        self.next_sequence += 1;
        self.total_bytes += size as u64;
        self.last_activity = Instant::now();
        Ok(())
    }

    /// Update acknowledged sequence
    pub fn update_ack(&mut self, acked_sequence: u64, window_update: u32) {
        if acked_sequence > self.acked_sequence {
            self.acked_sequence = acked_sequence;
        }
        self.add_credit(window_update);
        self.last_activity = Instant::now();
    }

    /// Mark stream as ended
    pub fn mark_ended(&mut self) {
        self.ended = true;
        self.last_activity = Instant::now();
    }

    /// Check if stream has expired based on idle timeout
    ///
    /// Returns `false` if `idle_timeout` is zero (disables expiration).
    pub fn is_expired(&self, idle_timeout: Duration) -> bool {
        !idle_timeout.is_zero() && self.last_activity.elapsed() > idle_timeout
    }

    /// Get time since last activity
    pub fn idle_duration(&self) -> Duration {
        self.last_activity.elapsed()
    }

    /// Get total stream duration
    pub fn age(&self) -> Duration {
        self.created_at.elapsed()
    }
}

/// Default initial credit window
pub const DEFAULT_INITIAL_CREDIT: u32 = 16;

/// Default maximum concurrent streams
pub const DEFAULT_MAX_STREAMS: usize = 100;

/// Stream manager for tracking active streams
pub struct StreamManager {
    streams: Arc<RwLock<HashMap<u64, StreamState>>>,
    max_streams: usize,
}

impl Default for StreamManager {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamManager {
    /// Create a new stream manager with default limits
    pub fn new() -> Self {
        Self::with_max_streams(DEFAULT_MAX_STREAMS)
    }

    /// Create a new stream manager with custom max streams limit
    pub fn with_max_streams(max_streams: usize) -> Self {
        Self {
            streams: Arc::new(RwLock::new(HashMap::new())),
            max_streams,
        }
    }

    /// Get the maximum allowed concurrent streams
    pub fn max_streams(&self) -> usize {
        self.max_streams
    }

    /// Start a new stream
    pub async fn start_stream(
        &self,
        request_id: u64,
        skill_id: String,
        direction: StreamDirection,
        initial_credit: u32,
    ) -> StreamResult<()> {
        let mut streams = self.streams.write().await;
        if streams.len() >= self.max_streams {
            return Err(StreamError::CapacityExceeded(self.max_streams));
        }
        if streams.contains_key(&request_id) {
            return Err(StreamError::AlreadyExists(request_id));
        }
        let state = StreamState::new(request_id, skill_id, direction, initial_credit);
        streams.insert(request_id, state);
        Ok(())
    }

    /// Get stream state (read-only)
    pub async fn get_stream(&self, request_id: u64) -> StreamResult<StreamState> {
        self.streams
            .read()
            .await
            .get(&request_id)
            .cloned()
            .ok_or(StreamError::NotFound(request_id))
    }

    /// End a stream and return final state
    pub async fn end_stream(&self, request_id: u64) -> StreamResult<StreamState> {
        self.streams
            .write()
            .await
            .remove(&request_id)
            .ok_or(StreamError::NotFound(request_id))
    }

    /// Update stream with received data
    pub async fn receive_data(
        &self,
        request_id: u64,
        sequence: u64,
        size: usize,
    ) -> StreamResult<()> {
        let mut streams = self.streams.write().await;
        let state = streams
            .get_mut(&request_id)
            .ok_or(StreamError::NotFound(request_id))?;
        state.record_data(sequence, size)
    }

    /// Update stream with ACK
    pub async fn receive_ack(
        &self,
        request_id: u64,
        acked_sequence: u64,
        window_update: u32,
    ) -> StreamResult<()> {
        let mut streams = self.streams.write().await;
        let state = streams
            .get_mut(&request_id)
            .ok_or(StreamError::NotFound(request_id))?;
        state.update_ack(acked_sequence, window_update);
        Ok(())
    }

    /// Check if stream can send
    pub async fn can_send(&self, request_id: u64) -> StreamResult<bool> {
        let streams = self.streams.read().await;
        let state = streams
            .get(&request_id)
            .ok_or(StreamError::NotFound(request_id))?;
        Ok(state.can_send())
    }

    /// Consume credit for sending
    pub async fn consume_credit(&self, request_id: u64) -> StreamResult<()> {
        let mut streams = self.streams.write().await;
        let state = streams
            .get_mut(&request_id)
            .ok_or(StreamError::NotFound(request_id))?;
        state.consume_credit()
    }

    /// Clean up expired streams
    ///
    /// Returns the number of streams removed
    pub async fn cleanup_expired(&self, idle_timeout: Duration) -> usize {
        let mut streams = self.streams.write().await;
        let before_count = streams.len();

        streams.retain(|_, state| !state.is_expired(idle_timeout));

        before_count - streams.len()
    }

    /// Get the number of active streams
    pub async fn active_count(&self) -> usize {
        self.streams.read().await.len()
    }

    /// List all stream request IDs
    pub async fn list_streams(&self) -> Vec<u64> {
        self.streams.read().await.keys().copied().collect()
    }
}
