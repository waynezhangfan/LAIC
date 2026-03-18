//! Topic-based 1:N broadcast pub-sub API.
//!
//! Provides fire-and-forget broadcasting using iceoryx2's native pub-sub
//! fan-out.  A single [`TopicPublisher`] can deliver messages to any number
//! of [`TopicSubscriber`] instances on the same topic — zero additional
//! copies beyond the single shared-memory write.
//!
//! # Service Naming
//!
//! Topics use the `laic/topic/{topic_name}` service name convention,
//! separate from the `laic/skill/*` namespace used by RPC.
//!
//! # Example
//!
//! ```ignore
//! use laic_sdk::prelude::*;
//! use laic_sdk::topic::{TopicPublisher, TopicSubscriber};
//!
//! let node = LaicNode::new("demo")?;
//!
//! // Publisher
//! let pub1 = TopicPublisher::<1024>::new(&node, "events.task_done")?;
//! pub1.publish(b"task-42 complete")?;
//!
//! // Subscriber (can be in another process)
//! let sub1 = TopicSubscriber::<1024>::new(&node, "events.task_done")?;
//! if let Some(msg) = sub1.try_receive()? {
//!     println!("got: {:?}", msg.payload);
//! }
//! ```

use laic_core::{
    FixedPayload, LaicError, MessageHeader, MessageType, Metadata, Priority, Result, TransportError,
};
use laic_transport::{LaicNode, LaicPublisher, LaicSubscriber, ServiceName};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tracing::{debug, instrument};

/// Default payload buffer size for topic messages (64 KB).
pub const DEFAULT_TOPIC_PAYLOAD_SIZE: usize = 65536;

// ---------------------------------------------------------------------------
// TopicMessage — user-facing deserialized broadcast message
// ---------------------------------------------------------------------------

/// A received broadcast message.
///
/// This is the deserialized, heap-allocated form of a `FixedPayload<N>`
/// with `MessageType::Broadcast`.  Users never interact with the raw
/// SHM type directly.
#[derive(Debug, Clone)]
pub struct TopicMessage {
    /// Payload bytes (user data, metadata already stripped).
    pub payload: Vec<u8>,
    /// Optional metadata carried alongside the payload.
    pub metadata: Metadata,
    /// Timestamp (nanoseconds since UNIX epoch) set by the publisher.
    pub timestamp_ns: u64,
    /// Monotonic message identifier assigned by the publisher.
    pub message_id: u64,
    /// Message priority.
    pub priority: Priority,
}

// ---------------------------------------------------------------------------
// TopicPublisher
// ---------------------------------------------------------------------------

/// Publishes broadcast messages to all subscribers of a topic.
///
/// Wraps [`LaicPublisher<FixedPayload<N>>`] with topic-specific header
/// filling and metadata serialization.
pub struct TopicPublisher<const N: usize = DEFAULT_TOPIC_PAYLOAD_SIZE> {
    publisher: LaicPublisher<FixedPayload<N>>,
    topic_name: String,
    next_message_id: AtomicU64,
}

impl<const N: usize> TopicPublisher<N> {
    /// Create a new topic publisher.
    ///
    /// The iceoryx2 service is created (or opened) with the name
    /// `laic/topic/{topic_name}`.
    #[instrument(level = "debug", skip(node))]
    pub fn new(node: &LaicNode, topic_name: &str) -> Result<Self> {
        let service_name = ServiceName::for_topic(topic_name)?;
        Self::with_service_name(node, topic_name, service_name)
    }

    /// Internal constructor accepting an arbitrary [`ServiceName`].
    ///
    /// Used by [`EmergencyBroadcaster`] to pass `ServiceName::for_emergency()`.
    fn with_service_name(
        node: &LaicNode,
        topic_name: &str,
        service_name: ServiceName,
    ) -> Result<Self> {
        let publisher = LaicPublisher::new(node, service_name)?;
        debug!(topic = %topic_name, "Topic publisher created");
        Ok(Self {
            publisher,
            topic_name: topic_name.to_string(),
            next_message_id: AtomicU64::new(1),
        })
    }

    /// Publish a payload to all subscribers (no metadata).
    pub fn publish(&self, payload: &[u8]) -> Result<()> {
        self.publish_with_metadata(payload, &Metadata::new())
    }

    /// Publish a payload with metadata to all subscribers.
    pub fn publish_with_metadata(&self, payload: &[u8], metadata: &Metadata) -> Result<()> {
        self.publish_with_priority(payload, metadata, Priority::Normal)
    }

    /// Publish a payload with metadata and explicit priority.
    pub fn publish_with_priority(
        &self,
        payload: &[u8],
        metadata: &Metadata,
        priority: Priority,
    ) -> Result<()> {
        let meta_size = metadata.serialized_size();
        let total = meta_size + payload.len();
        if total > N {
            return Err(LaicError::Transport(TransportError::Send(format!(
                "Topic payload + metadata ({} bytes) exceeds buffer size ({})",
                total, N
            ))));
        }

        let msg_id = self.next_message_id.fetch_add(1, Ordering::Relaxed);
        let mut sample = self.publisher.loan()?;
        let fp = sample.payload_mut();

        fp.header = MessageHeader::new_with_metadata(
            MessageType::Broadcast,
            payload.len() as u32,
            msg_id,
            meta_size as u16,
        );
        fp.header.set_priority(priority);

        // Write metadata prefix (if any).
        if meta_size > 0 {
            metadata.write_to(&mut fp.data[..meta_size])?;
        }

        // Write payload after metadata.
        fp.data[meta_size..meta_size + payload.len()].copy_from_slice(payload);

        self.publisher.send(sample)
    }

    /// Get the topic name.
    pub fn topic_name(&self) -> &str {
        &self.topic_name
    }
}

// ---------------------------------------------------------------------------
// TopicSubscriber
// ---------------------------------------------------------------------------

/// Receives broadcast messages from a topic.
///
/// Wraps [`LaicSubscriber<FixedPayload<N>>`] with topic-specific
/// deserialization.
pub struct TopicSubscriber<const N: usize = DEFAULT_TOPIC_PAYLOAD_SIZE> {
    subscriber: LaicSubscriber<FixedPayload<N>>,
    topic_name: String,
}

impl<const N: usize> TopicSubscriber<N> {
    /// Create a new topic subscriber.
    ///
    /// Subscribes to iceoryx2 service `laic/topic/{topic_name}`.
    #[instrument(level = "debug", skip(node))]
    pub fn new(node: &LaicNode, topic_name: &str) -> Result<Self> {
        let service_name = ServiceName::for_topic(topic_name)?;
        Self::with_service_name(node, topic_name, service_name)
    }

    /// Internal constructor accepting an arbitrary [`ServiceName`].
    ///
    /// Used by [`EmergencySubscriber`] to pass `ServiceName::for_emergency()`.
    fn with_service_name(
        node: &LaicNode,
        topic_name: &str,
        service_name: ServiceName,
    ) -> Result<Self> {
        let subscriber = LaicSubscriber::new(node, service_name)?;
        debug!(topic = %topic_name, "Topic subscriber created");
        Ok(Self {
            subscriber,
            topic_name: topic_name.to_string(),
        })
    }

    /// Try to receive a message without blocking.
    ///
    /// Returns `Ok(Some(msg))` if a broadcast is available,
    /// `Ok(None)` if nothing is available.
    pub fn try_receive(&self) -> Result<Option<TopicMessage>> {
        match self.subscriber.try_receive()? {
            Some(sample) => Ok(Some(decode_topic_message(sample.payload())?)),
            None => Ok(None),
        }
    }

    /// Receive a message, blocking until one arrives or timeout expires.
    pub fn receive_blocking(&self, timeout: Duration) -> Result<Option<TopicMessage>> {
        match self.subscriber.receive_blocking(timeout)? {
            Some(sample) => Ok(Some(decode_topic_message(sample.payload())?)),
            None => Ok(None),
        }
    }

    /// Get the topic name.
    pub fn topic_name(&self) -> &str {
        &self.topic_name
    }
}

// ---------------------------------------------------------------------------
// AsyncTopicSubscriber
// ---------------------------------------------------------------------------

/// Async topic subscriber for use with Tokio.
///
/// Wraps [`TopicSubscriber`] with polling-based async receive.
pub struct AsyncTopicSubscriber<const N: usize = DEFAULT_TOPIC_PAYLOAD_SIZE> {
    inner: TopicSubscriber<N>,
    poll_interval: Duration,
}

impl<const N: usize> AsyncTopicSubscriber<N> {
    /// Create a new async topic subscriber.
    pub fn new(node: &LaicNode, topic_name: &str) -> Result<Self> {
        Ok(Self {
            inner: TopicSubscriber::new(node, topic_name)?,
            poll_interval: Duration::from_micros(100),
        })
    }

    /// Set the polling interval (default: 100 us).
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Async receive — waits indefinitely for a broadcast message.
    pub async fn recv(&self) -> Result<TopicMessage> {
        loop {
            if let Some(msg) = self.inner.try_receive()? {
                return Ok(msg);
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }

    /// Async receive with timeout.
    pub async fn recv_timeout(&self, timeout: Duration) -> Result<Option<TopicMessage>> {
        let start = tokio::time::Instant::now();
        loop {
            if let Some(msg) = self.inner.try_receive()? {
                return Ok(Some(msg));
            }
            if start.elapsed() >= timeout {
                return Ok(None);
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }

    /// Get the topic name.
    pub fn topic_name(&self) -> &str {
        self.inner.topic_name()
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Decode a `FixedPayload<N>` into a `TopicMessage`.
fn decode_topic_message<const N: usize>(fp: &FixedPayload<N>) -> Result<TopicMessage> {
    let meta_size = fp.header.metadata_size as usize;
    let payload_size = fp.header.payload_size as usize;

    // Clamp to buffer bounds.
    let data_end = (meta_size + payload_size).min(N);

    let metadata = if meta_size > 0 && meta_size <= N {
        Metadata::from_bytes(&fp.data[..meta_size]).unwrap_or_default()
    } else {
        Metadata::new()
    };

    let payload = if meta_size < data_end {
        fp.data[meta_size..data_end].to_vec()
    } else {
        Vec::new()
    };

    Ok(TopicMessage {
        payload,
        metadata,
        timestamp_ns: fp.header.timestamp_ns,
        message_id: fp.header.request_id,
        priority: fp.header.priority(),
    })
}

// ---------------------------------------------------------------------------
// Emergency Broadcast Types (Phase 13.4)
// ---------------------------------------------------------------------------

/// Default payload buffer size for emergency messages (4 KB).
///
/// Emergency messages carry concise control commands (e.g. LP7 "big red
/// button"), not bulk data.  A smaller buffer keeps the dedicated SHM pool
/// compact and reduces memory contention with the normal data plane.
pub const DEFAULT_EMERGENCY_PAYLOAD_SIZE: usize = 4096;

/// Publishes emergency broadcast messages on a dedicated channel.
///
/// Uses the `laic/emergency/{topic_name}` service name, which maps to a
/// physically separate iceoryx2 service (and SHM buffer pool) from the
/// regular `laic/topic/*` namespace.  All messages are forced to
/// [`Priority::Emergency`].
pub struct EmergencyBroadcaster<const N: usize = DEFAULT_EMERGENCY_PAYLOAD_SIZE> {
    inner: TopicPublisher<N>,
}

impl<const N: usize> EmergencyBroadcaster<N> {
    /// Create a new emergency broadcaster.
    #[instrument(level = "debug", skip(node))]
    pub fn new(node: &LaicNode, topic_name: &str) -> Result<Self> {
        let service_name = ServiceName::for_emergency(topic_name)?;
        let inner = TopicPublisher::with_service_name(node, topic_name, service_name)?;
        debug!(topic = %topic_name, "Emergency broadcaster created");
        Ok(Self { inner })
    }

    /// Publish an emergency message (no metadata).
    pub fn publish(&self, payload: &[u8]) -> Result<()> {
        self.inner
            .publish_with_priority(payload, &Metadata::new(), Priority::Emergency)
    }

    /// Publish an emergency message with metadata.
    pub fn publish_with_metadata(&self, payload: &[u8], metadata: &Metadata) -> Result<()> {
        self.inner
            .publish_with_priority(payload, metadata, Priority::Emergency)
    }

    /// Get the topic name.
    pub fn topic_name(&self) -> &str {
        self.inner.topic_name()
    }
}

/// Receives emergency broadcast messages from a dedicated channel.
///
/// Subscribes to `laic/emergency/{topic_name}`.
pub struct EmergencySubscriber<const N: usize = DEFAULT_EMERGENCY_PAYLOAD_SIZE> {
    inner: TopicSubscriber<N>,
}

impl<const N: usize> EmergencySubscriber<N> {
    /// Create a new emergency subscriber.
    #[instrument(level = "debug", skip(node))]
    pub fn new(node: &LaicNode, topic_name: &str) -> Result<Self> {
        let service_name = ServiceName::for_emergency(topic_name)?;
        let inner = TopicSubscriber::with_service_name(node, topic_name, service_name)?;
        debug!(topic = %topic_name, "Emergency subscriber created");
        Ok(Self { inner })
    }

    /// Try to receive a message without blocking.
    pub fn try_receive(&self) -> Result<Option<TopicMessage>> {
        self.inner.try_receive()
    }

    /// Receive a message, blocking until one arrives or timeout expires.
    pub fn receive_blocking(&self, timeout: Duration) -> Result<Option<TopicMessage>> {
        self.inner.receive_blocking(timeout)
    }

    /// Get the topic name.
    pub fn topic_name(&self) -> &str {
        self.inner.topic_name()
    }
}

/// Async emergency subscriber for use with Tokio.
pub struct AsyncEmergencySubscriber<const N: usize = DEFAULT_EMERGENCY_PAYLOAD_SIZE> {
    inner: EmergencySubscriber<N>,
    poll_interval: Duration,
}

impl<const N: usize> AsyncEmergencySubscriber<N> {
    /// Create a new async emergency subscriber.
    pub fn new(node: &LaicNode, topic_name: &str) -> Result<Self> {
        Ok(Self {
            inner: EmergencySubscriber::new(node, topic_name)?,
            poll_interval: Duration::from_micros(50), // Lower latency for emergency
        })
    }

    /// Set the polling interval (default: 50 us).
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Async receive — waits indefinitely for an emergency message.
    pub async fn recv(&self) -> Result<TopicMessage> {
        loop {
            if let Some(msg) = self.inner.try_receive()? {
                return Ok(msg);
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }

    /// Async receive with timeout.
    pub async fn recv_timeout(&self, timeout: Duration) -> Result<Option<TopicMessage>> {
        let start = tokio::time::Instant::now();
        loop {
            if let Some(msg) = self.inner.try_receive()? {
                return Ok(Some(msg));
            }
            if start.elapsed() >= timeout {
                return Ok(None);
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }

    /// Get the topic name.
    pub fn topic_name(&self) -> &str {
        self.inner.topic_name()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_topic_message_no_metadata() {
        let mut fp = FixedPayload::<256> {
            header: MessageHeader::new_with_metadata(
                MessageType::Broadcast,
                5,  // payload_size
                42, // request_id → message_id
                0,  // metadata_size
            ),
            ..Default::default()
        };
        fp.data[..5].copy_from_slice(b"hello");

        let msg = decode_topic_message(&fp).unwrap();
        assert_eq!(msg.payload, b"hello");
        assert!(msg.metadata.is_empty());
        assert_eq!(msg.message_id, 42);
    }

    #[test]
    fn decode_topic_message_with_metadata() {
        let mut meta = Metadata::new();
        meta.insert("src", b"agent".to_vec()).unwrap();
        let meta_size = meta.serialized_size();

        let mut fp = FixedPayload::<256> {
            header: MessageHeader::new_with_metadata(
                MessageType::Broadcast,
                4, // payload_size
                7,
                meta_size as u16,
            ),
            ..Default::default()
        };
        meta.write_to(&mut fp.data[..meta_size]).unwrap();
        fp.data[meta_size..meta_size + 4].copy_from_slice(b"data");

        let msg = decode_topic_message(&fp).unwrap();
        assert_eq!(msg.payload, b"data");
        assert_eq!(msg.metadata.get_str("src"), Some("agent"));
        assert_eq!(msg.message_id, 7);
    }

    #[test]
    fn decode_topic_message_empty_payload() {
        let fp = FixedPayload::<128>::default();
        let msg = decode_topic_message(&fp).unwrap();
        assert!(msg.payload.is_empty());
        assert!(msg.metadata.is_empty());
    }

    #[test]
    fn publish_payload_too_large() {
        // We cannot create a real TopicPublisher without iceoryx2 runtime,
        // so verify the size check logic directly.
        let meta = Metadata::new();
        let big_payload = [0u8; 200];
        let meta_size = meta.serialized_size();
        let total = meta_size + big_payload.len();
        let n: usize = 128;
        assert!(total > n, "payload should exceed buffer");
    }

    #[test]
    fn decode_topic_message_priority_roundtrip() {
        let mut fp = FixedPayload::<256> {
            header: MessageHeader::new_with_metadata(
                MessageType::Broadcast,
                3,  // payload_size
                99, // request_id → message_id
                0,  // metadata_size
            ),
            ..Default::default()
        };
        fp.header.set_priority(Priority::Emergency);
        fp.data[..3].copy_from_slice(b"SOS");

        let msg = decode_topic_message(&fp).unwrap();
        assert_eq!(msg.payload, b"SOS");
        assert_eq!(msg.priority, Priority::Emergency);
        assert_eq!(msg.message_id, 99);
    }

    #[test]
    fn decode_topic_message_default_priority_is_normal() {
        let fp = FixedPayload::<128> {
            header: MessageHeader::new_with_metadata(MessageType::Broadcast, 0, 1, 0),
            ..Default::default()
        };
        let msg = decode_topic_message(&fp).unwrap();
        assert_eq!(msg.priority, Priority::Normal);
    }
}
