//! Blob Pool - Large payload shared memory management
//!
//! Provides a pool of fixed-size slots for large payloads that exceed
//! the 64KB inline limit. Uses iceoryx2 for zero-copy transfer.
//!
//! # P0 Design
//!
//! For P0, we use a simplified approach:
//! - Each blob transfer uses iceoryx2's publish/subscribe
//! - The BlobRef in control plane messages identifies the blob
//! - Lifecycle is managed by iceoryx2's sample lifecycle
//!
//! More complex pool management (ref counting, lease, dead process cleanup)
//! will be added in P1.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use iceoryx2::port::publisher::Publisher;
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::prelude::*;
use iceoryx2::sample_mut::SampleMut;
use laic_core::{BlobRef, LaicError, Result, TransportError};
use tracing::{debug, info, warn};

use crate::node::LaicNode;
use crate::service::{ServiceName, ShmSafe};

/// Default maximum blob size (64 MB)
pub const DEFAULT_MAX_BLOB: usize = 64 * 1024 * 1024;

/// Default pool size (512 MB)
pub const DEFAULT_POOL_SIZE: usize = 512 * 1024 * 1024;

/// Default lease timeout (30 seconds)
pub const DEFAULT_LEASE_TIMEOUT: Duration = Duration::from_secs(30);

/// Derive blob service name from BlobRef parts
///
/// This is the canonical way to derive service names for cross-process blob transfer.
/// Both publisher and subscriber MUST use this function to ensure they connect to
/// the same service, regardless of their local pool configuration.
pub fn blob_service_name_from_ref(blob_ref: &BlobRef) -> Result<ServiceName> {
    blob_service_name_from_ref_parts(blob_ref.pool_id, blob_ref.slot_index, blob_ref.generation)
}

/// Derive blob service name from individual parts
fn blob_service_name_from_ref_parts(
    pool_id: u32,
    slot_index: u32,
    generation: u32,
) -> Result<ServiceName> {
    // Use a format that's compatible with iceoryx2 naming
    ServiceName::new(&format!(
        "laic/blob/{}/{}/{}",
        pool_id, slot_index, generation
    ))
}

/// Configuration for the blob pool
#[derive(Debug, Clone)]
pub struct BlobPoolConfig {
    /// Maximum size of a single blob in bytes
    pub max_blob: usize,
    /// Total pool size in bytes
    pub pool_size: usize,
    /// Lease timeout for diagnostic purposes
    pub lease_timeout: Duration,
    /// Pool identifier (for multi-pool support)
    pub pool_id: u32,
}

impl Default for BlobPoolConfig {
    fn default() -> Self {
        Self {
            max_blob: DEFAULT_MAX_BLOB,
            pool_size: DEFAULT_POOL_SIZE,
            lease_timeout: DEFAULT_LEASE_TIMEOUT,
            pool_id: 0,
        }
    }
}

impl BlobPoolConfig {
    /// Calculate the number of slots based on pool_size and max_blob
    pub fn slot_count(&self) -> usize {
        self.pool_size / self.max_blob
    }
}

/// Fixed-size blob data container for shared memory transfer
///
/// This is the actual data structure transferred via iceoryx2.
/// It must implement Copy for SHM compatibility.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct BlobData<const N: usize> {
    /// Actual data size (may be less than N)
    pub size: u32,
    /// Generation counter for ABA protection
    pub generation: u32,
    /// Data payload
    pub data: [u8; N],
}

impl<const N: usize> Default for BlobData<N> {
    fn default() -> Self {
        Self {
            size: 0,
            generation: 0,
            data: [0u8; N],
        }
    }
}

impl<const N: usize> std::fmt::Debug for BlobData<N> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlobData")
            .field("size", &self.size)
            .field("generation", &self.generation)
            .field("capacity", &N)
            .finish()
    }
}

// Safety: BlobData is repr(C), Copy, and designed for shared memory
unsafe impl<const N: usize> ShmSafe for BlobData<N> {}

/// Standard blob data size (1 MB) for common use cases
pub type StandardBlobData = BlobData<{ 1024 * 1024 }>;

/// Large blob data size (16 MB) for larger payloads
pub type LargeBlobData = BlobData<{ 16 * 1024 * 1024 }>;

/// Get current timestamp in nanoseconds (reserved for P1 lease tracking)
#[allow(dead_code)]
fn current_timestamp_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// Blob pool for managing large payloads
///
/// Uses iceoryx2 publish/subscribe for zero-copy blob transfer.
/// Each blob is identified by a unique service name derived from pool_id and slot_index.
pub struct BlobPool {
    config: BlobPoolConfig,
    /// Node ID for dead process detection (P1 feature)
    #[allow(dead_code)]
    node_id: u64,
    /// Next slot index to allocate
    next_slot: AtomicU32,
    /// Generation counter for ABA protection
    generation: AtomicU32,
}

impl BlobPool {
    /// Create a new blob pool
    pub fn new(node: &LaicNode, mut config: BlobPoolConfig) -> Result<Self> {
        // Generate a unique node ID from the node name
        let mut hasher = DefaultHasher::new();
        node.name().hash(&mut hasher);
        let node_id = hasher.finish();

        // Avoid blob service-name collisions between different nodes:
        // - `BlobRef` carries `pool_id`, and service names are derived from it.
        // - If multiple nodes all use `pool_id = 0`, request/response blobs can
        //   collide and create corrupted service state (especially in tests).
        // Treat `pool_id == 0` as "auto" and derive a stable non-zero id from
        // the node name hash.
        if config.pool_id == 0 {
            let derived = (node_id as u32) ^ ((node_id >> 32) as u32);
            config.pool_id = if derived == 0 { 1 } else { derived };
        }

        info!(
            pool_id = config.pool_id,
            max_blob = config.max_blob,
            pool_size = config.pool_size,
            slot_count = config.slot_count(),
            "Creating blob pool"
        );

        Ok(Self {
            config,
            node_id,
            next_slot: AtomicU32::new(0),
            generation: AtomicU32::new(1), // Start at 1 so 0 is invalid
        })
    }

    /// Get pool configuration
    pub fn config(&self) -> &BlobPoolConfig {
        &self.config
    }

    /// Get the service name for a specific blob (uses local pool_id)
    ///
    /// NOTE: For cross-process blob transfer, use `blob_service_name_from_ref()`
    /// which derives the service name from the BlobRef's pool_id.
    pub fn blob_service_name(&self, slot_index: u32, generation: u32) -> Result<ServiceName> {
        blob_service_name_from_ref_parts(self.config.pool_id, slot_index, generation)
    }

    /// Allocate a new slot and return its index and generation
    fn allocate_slot(&self) -> (u32, u32) {
        let slot_count = self.config.slot_count() as u32;
        let slot_index = self.next_slot.fetch_add(1, Ordering::Relaxed) % slot_count;
        let generation = self.generation.fetch_add(1, Ordering::Relaxed);
        (slot_index, generation)
    }

    /// Create a BlobRef for a new allocation
    pub fn create_blob_ref(&self, size: u32) -> BlobRef {
        let (slot_index, generation) = self.allocate_slot();
        BlobRef::new(self.config.pool_id, slot_index, generation, size)
    }
}

/// Blob publisher for sending large payloads
pub struct BlobPublisher<const N: usize> {
    publisher: Publisher<ipc::Service, BlobData<N>, ()>,
    blob_ref: BlobRef,
}

impl<const N: usize> BlobPublisher<N> {
    /// Create a new blob publisher for the given blob reference
    ///
    /// # Errors
    /// Returns an error if the blob_ref.size exceeds the compile-time capacity N.
    pub fn new(node: &LaicNode, _pool: &BlobPool, blob_ref: BlobRef) -> Result<Self> {
        // Validate that runtime size doesn't exceed compile-time capacity
        if blob_ref.size as usize > N {
            return Err(LaicError::Transport(TransportError::Send(format!(
                "BlobRef size {} exceeds BlobPublisher capacity {}. \
                 Ensure negotiated max_blob <= compile-time BlobData<N> capacity.",
                blob_ref.size, N
            ))));
        }

        // IMPORTANT: Use blob_ref.pool_id to derive service name, NOT pool.config.pool_id
        // This ensures cross-process blob transfer works correctly when sender and receiver
        // have different local pool configurations.
        let service_name = blob_service_name_from_ref(&blob_ref)?;

        debug!(
            service_name = %service_name,
            pool_id = blob_ref.pool_id,
            slot_index = blob_ref.slot_index,
            generation = blob_ref.generation,
            "Creating blob publisher"
        );

        let service = node
            .inner()
            .service_builder(&service_name.inner().clone())
            .publish_subscribe::<BlobData<N>>()
            // Keep history of 1 sample so late-joining subscribers can receive the blob
            .history_size(1)
            .open_or_create()
            .map_err(|e| {
                LaicError::Transport(TransportError::ServiceCreation(format!(
                    "Failed to create blob service '{}': {:?}",
                    service_name, e
                )))
            })?;

        let publisher = service.publisher_builder().create().map_err(|e| {
            LaicError::Transport(TransportError::PublisherCreation(format!(
                "Failed to create blob publisher for '{}': {:?}",
                service_name, e
            )))
        })?;

        Ok(Self {
            publisher,
            blob_ref,
        })
    }

    /// Get the blob reference
    pub fn blob_ref(&self) -> &BlobRef {
        &self.blob_ref
    }

    /// Loan a sample for zero-copy writing
    pub fn loan(&self) -> Result<SampleMut<ipc::Service, BlobData<N>, ()>> {
        self.publisher
            .loan()
            .map_err(|_| LaicError::Transport(TransportError::LoanFailed))
    }

    /// Publish data to the blob
    ///
    /// Returns the updated BlobRef with the actual size.
    ///
    /// IMPORTANT: The publisher must be kept alive until the subscriber has received
    /// the data. Dropping the publisher may clear the history buffer before the
    /// subscriber can receive the message.
    pub fn publish(&self, data: &[u8]) -> Result<BlobRef> {
        if data.len() > N {
            return Err(LaicError::Transport(TransportError::Send(format!(
                "Data size {} exceeds blob capacity {}",
                data.len(),
                N
            ))));
        }

        let mut sample = self.loan()?;
        let payload = sample.payload_mut();
        payload.size = data.len() as u32;
        payload.generation = self.blob_ref.generation;
        payload.data[..data.len()].copy_from_slice(data);

        sample.send().map_err(|e| {
            LaicError::Transport(TransportError::Send(format!(
                "Failed to send blob: {:?}",
                e
            )))
        })?;

        let mut blob_ref = self.blob_ref;
        blob_ref.size = data.len() as u32;
        Ok(blob_ref)
    }

    /// Continuously publish data until timeout
    ///
    /// This method repeatedly sends the same data to ensure late-joining
    /// subscribers can receive it. Returns when timeout is reached.
    pub fn publish_continuous(&self, data: &[u8], timeout: std::time::Duration) -> Result<BlobRef> {
        if data.len() > N {
            return Err(LaicError::Transport(TransportError::Send(format!(
                "Data size {} exceeds blob capacity {}",
                data.len(),
                N
            ))));
        }

        let start = std::time::Instant::now();
        let mut blob_ref = self.blob_ref;
        blob_ref.size = data.len() as u32;

        while start.elapsed() < timeout {
            let mut sample = self.loan()?;
            let payload = sample.payload_mut();
            payload.size = data.len() as u32;
            payload.generation = self.blob_ref.generation;
            payload.data[..data.len()].copy_from_slice(data);

            sample.send().map_err(|e| {
                LaicError::Transport(TransportError::Send(format!(
                    "Failed to send blob: {:?}",
                    e
                )))
            })?;

            // Send every 10ms
            std::thread::sleep(std::time::Duration::from_millis(10));
        }

        Ok(blob_ref)
    }
}

/// Blob subscriber for receiving large payloads
pub struct BlobSubscriber<const N: usize> {
    subscriber: Subscriber<ipc::Service, BlobData<N>, ()>,
    blob_ref: BlobRef,
}

impl<const N: usize> BlobSubscriber<N> {
    /// Create a new blob subscriber for the given blob reference
    ///
    /// # Errors
    /// Returns an error if the blob_ref.size exceeds the compile-time capacity N.
    pub fn new(node: &LaicNode, _pool: &BlobPool, blob_ref: BlobRef) -> Result<Self> {
        // Validate that runtime size doesn't exceed compile-time capacity
        if blob_ref.size as usize > N {
            return Err(LaicError::Transport(TransportError::Receive(format!(
                "BlobRef size {} exceeds BlobSubscriber capacity {}. \
                 Ensure negotiated max_blob <= compile-time BlobData<N> capacity.",
                blob_ref.size, N
            ))));
        }

        // IMPORTANT: Use blob_ref.pool_id to derive service name, NOT pool.config.pool_id
        // This ensures cross-process blob transfer works correctly when sender and receiver
        // have different local pool configurations.
        let service_name = blob_service_name_from_ref(&blob_ref)?;

        debug!(
            service_name = %service_name,
            pool_id = blob_ref.pool_id,
            slot_index = blob_ref.slot_index,
            generation = blob_ref.generation,
            "Creating blob subscriber"
        );

        let service = node
            .inner()
            .service_builder(&service_name.inner().clone())
            .publish_subscribe::<BlobData<N>>()
            // Must match publisher's history_size for open_or_create compatibility
            .history_size(1)
            .open_or_create()
            .map_err(|e| {
                LaicError::Transport(TransportError::ServiceCreation(format!(
                    "Failed to open blob service '{}': {:?}",
                    service_name, e
                )))
            })?;

        let subscriber = service.subscriber_builder().create().map_err(|e| {
            LaicError::Transport(TransportError::SubscriberCreation(format!(
                "Failed to create blob subscriber for '{}': {:?}",
                service_name, e
            )))
        })?;

        Ok(Self {
            subscriber,
            blob_ref,
        })
    }

    /// Get the blob reference
    pub fn blob_ref(&self) -> &BlobRef {
        &self.blob_ref
    }

    /// Receive the blob data
    ///
    /// Returns None if no data is available yet.
    pub fn try_receive(&self) -> Result<Option<Vec<u8>>> {
        match self.subscriber.receive() {
            Ok(Some(sample)) => {
                let payload = sample.payload();
                // Validate generation
                if payload.generation != self.blob_ref.generation {
                    warn!(
                        expected = self.blob_ref.generation,
                        actual = payload.generation,
                        "Blob generation mismatch"
                    );
                    return Err(LaicError::Transport(TransportError::Receive(
                        "Blob generation mismatch".to_string(),
                    )));
                }
                let size = payload.size as usize;
                let data = payload.data[..size].to_vec();
                Ok(Some(data))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(LaicError::Transport(TransportError::Receive(format!(
                "Failed to receive blob: {:?}",
                e
            )))),
        }
    }

    /// Receive the blob data with timeout
    pub fn receive_blocking(&self, timeout: Duration) -> Result<Option<Vec<u8>>> {
        let start = std::time::Instant::now();
        let poll_interval = Duration::from_micros(100);

        while start.elapsed() < timeout {
            if let Some(data) = self.try_receive()? {
                return Ok(Some(data));
            }
            std::thread::sleep(poll_interval);
        }

        Ok(None)
    }
}

// ============================================================================
// P1: Slice-based Blob Transfer (Dynamic Size Support)
// ============================================================================

/// Slice-based blob publisher for sending large payloads (P1)
///
/// Unlike `BlobPublisher<N>`, this type uses iceoryx2's slice API for
/// dynamic-sized payloads, eliminating the compile-time size constraint.
/// Supports payloads up to the configured `max_slice_len`.
pub struct SliceBlobPublisher {
    publisher: Publisher<ipc::Service, [u8], ()>,
    blob_ref: BlobRef,
    max_len: usize,
}

impl SliceBlobPublisher {
    /// Create a new slice-based blob publisher
    ///
    /// # Arguments
    /// * `node` - The LAIC node
    /// * `pool` - The blob pool (used for service naming)
    /// * `blob_ref` - Reference identifying this blob
    /// * `max_len` - Maximum slice length this publisher can send
    pub fn new(
        node: &LaicNode,
        _pool: &BlobPool,
        blob_ref: BlobRef,
        max_len: usize,
    ) -> Result<Self> {
        let service_name = blob_service_name_from_ref(&blob_ref)?;

        debug!(
            service_name = %service_name,
            pool_id = blob_ref.pool_id,
            slot_index = blob_ref.slot_index,
            generation = blob_ref.generation,
            max_len = max_len,
            "Creating slice blob publisher"
        );

        let service = node
            .inner()
            .service_builder(&service_name.inner().clone())
            .publish_subscribe::<[u8]>()
            .history_size(1)
            .open_or_create()
            .map_err(|e| {
                LaicError::Transport(TransportError::ServiceCreation(format!(
                    "Failed to create slice blob service '{}': {:?}",
                    service_name, e
                )))
            })?;

        let publisher = service
            .publisher_builder()
            .max_slice_len(max_len)
            .create()
            .map_err(|e| {
                LaicError::Transport(TransportError::PublisherCreation(format!(
                    "Failed to create slice blob publisher for '{}': {:?}",
                    service_name, e
                )))
            })?;

        Ok(Self {
            publisher,
            blob_ref,
            max_len,
        })
    }

    /// Get the blob reference
    pub fn blob_ref(&self) -> &BlobRef {
        &self.blob_ref
    }

    /// Get the maximum slice length
    pub fn max_len(&self) -> usize {
        self.max_len
    }

    /// Publish data to the blob
    pub fn publish(&self, data: &[u8]) -> Result<BlobRef> {
        if data.len() > self.max_len {
            return Err(LaicError::Transport(TransportError::Send(format!(
                "Data size {} exceeds max slice length {}",
                data.len(),
                self.max_len
            ))));
        }

        let sample = self
            .publisher
            .loan_slice_uninit(data.len())
            .map_err(|_e| LaicError::Transport(TransportError::LoanFailed))?;

        // Copy data into the loaned slice
        let sample = sample.write_from_slice(data);

        sample.send().map_err(|e| {
            LaicError::Transport(TransportError::Send(format!(
                "Failed to send slice blob: {:?}",
                e
            )))
        })?;

        let mut blob_ref = self.blob_ref;
        blob_ref.size = data.len() as u32;
        Ok(blob_ref)
    }
}

/// Slice-based blob subscriber for receiving large payloads (P1)
pub struct SliceBlobSubscriber {
    subscriber: Subscriber<ipc::Service, [u8], ()>,
    blob_ref: BlobRef,
}

impl SliceBlobSubscriber {
    /// Create a new slice-based blob subscriber
    pub fn new(node: &LaicNode, _pool: &BlobPool, blob_ref: BlobRef) -> Result<Self> {
        let service_name = blob_service_name_from_ref(&blob_ref)?;

        debug!(
            service_name = %service_name,
            pool_id = blob_ref.pool_id,
            slot_index = blob_ref.slot_index,
            generation = blob_ref.generation,
            "Creating slice blob subscriber"
        );

        let service = node
            .inner()
            .service_builder(&service_name.inner().clone())
            .publish_subscribe::<[u8]>()
            .history_size(1)
            .open_or_create()
            .map_err(|e| {
                LaicError::Transport(TransportError::ServiceCreation(format!(
                    "Failed to open slice blob service '{}': {:?}",
                    service_name, e
                )))
            })?;

        let subscriber = service.subscriber_builder().create().map_err(|e| {
            LaicError::Transport(TransportError::SubscriberCreation(format!(
                "Failed to create slice blob subscriber for '{}': {:?}",
                service_name, e
            )))
        })?;

        Ok(Self {
            subscriber,
            blob_ref,
        })
    }

    /// Get the blob reference
    pub fn blob_ref(&self) -> &BlobRef {
        &self.blob_ref
    }

    /// Receive the blob data (non-blocking)
    pub fn try_receive(&self) -> Result<Option<Vec<u8>>> {
        match self.subscriber.receive() {
            Ok(Some(sample)) => {
                let data = sample.payload().to_vec();
                Ok(Some(data))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(LaicError::Transport(TransportError::Receive(format!(
                "Failed to receive slice blob: {:?}",
                e
            )))),
        }
    }

    /// Receive the blob data with timeout
    pub fn receive_blocking(&self, timeout: Duration) -> Result<Option<Vec<u8>>> {
        let start = std::time::Instant::now();
        let poll_interval = Duration::from_micros(100);

        while start.elapsed() < timeout {
            if let Some(data) = self.try_receive()? {
                return Ok(Some(data));
            }
            std::thread::sleep(poll_interval);
        }

        Ok(None)
    }
}

/// Pool statistics for diagnostics
#[derive(Debug, Clone, Default)]
pub struct BlobPoolStats {
    /// Total number of slots
    pub total_slots: usize,
    /// Number of allocations made
    pub allocations: u32,
    /// Current generation counter
    pub generation: u32,
}

impl BlobPool {
    /// Get pool statistics
    pub fn stats(&self) -> BlobPoolStats {
        BlobPoolStats {
            total_slots: self.config.slot_count(),
            allocations: self.next_slot.load(Ordering::Relaxed),
            generation: self.generation.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_blob_pool_config_default() {
        let config = BlobPoolConfig::default();
        assert_eq!(config.max_blob, DEFAULT_MAX_BLOB);
        assert_eq!(config.pool_size, DEFAULT_POOL_SIZE);
        assert_eq!(config.slot_count(), 8); // 512MB / 64MB = 8
    }

    #[test]
    fn test_blob_pool_config_slot_count() {
        let config = BlobPoolConfig {
            max_blob: 16 * 1024 * 1024,   // 16MB
            pool_size: 128 * 1024 * 1024, // 128MB
            ..Default::default()
        };
        assert_eq!(config.slot_count(), 8); // 128MB / 16MB = 8
    }

    #[test]
    fn test_blob_data_default() {
        let data: BlobData<1024> = BlobData::default();
        assert_eq!(data.size, 0);
        assert_eq!(data.generation, 0);
    }

    #[test]
    fn test_blob_data_size() {
        // BlobData<1024> = 4 (size) + 4 (generation) + 1024 (data) = 1032 bytes
        assert_eq!(std::mem::size_of::<BlobData<1024>>(), 1032);
    }

    #[test]
    fn test_current_timestamp_ns() {
        let ts = current_timestamp_ns();
        assert!(ts > 0);
        // Should be after 2020-01-01 (in nanoseconds)
        assert!(ts > 1_577_836_800_000_000_000);
    }

    #[test]
    fn test_blob_ref_creation() {
        let blob_ref = BlobRef::new(0, 5, 42, 1024);
        assert_eq!(blob_ref.pool_id, 0);
        assert_eq!(blob_ref.slot_index, 5);
        assert_eq!(blob_ref.generation, 42);
        assert_eq!(blob_ref.size, 1024);
    }
}
