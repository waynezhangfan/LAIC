//! Shared Memory Compatible Types
//!
//! All types transmitted via Iceoryx2 must satisfy:
//! - `#[repr(C)]` for guaranteed memory layout
//! - `Copy` trait (no heap allocation)
//! - Fixed size

/// LAIC magic number: "LAIC" in ASCII
pub const LAIC_MAGIC: u32 = 0x4C414943;

/// Current protocol version
pub const PROTOCOL_VERSION: u16 = 2;

/// Message header (40 bytes, fixed layout)
///
/// Protocol v2 extends the header from 32 to 40 bytes with metadata support,
/// message flags, and reserved space for future extensions. The 8-byte
/// extension maintains natural alignment.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessageHeader {
    /// Magic number for message validation
    pub magic: u32,
    /// Protocol version
    pub version: u16,
    /// Message type
    pub message_type: u16,
    /// Payload size (bytes, excluding metadata prefix)
    pub payload_size: u32,
    /// Request ID
    pub request_id: u64,
    /// Timestamp (nanoseconds)
    pub timestamp_ns: u64,
    /// Size of metadata prefix in the payload buffer (bytes).
    /// 0 means no metadata (zero overhead for metadata-free messages).
    pub metadata_size: u16,
    /// Message flags (reserved for future use: compression, priority, etc.)
    pub flags: u8,
    /// Reserved for future extension (must be zeroed)
    pub _reserved: [u8; 5],
}

impl MessageHeader {
    /// Create a new message header with no metadata.
    pub fn new(message_type: MessageType, payload_size: u32, request_id: u64) -> Self {
        Self {
            magic: LAIC_MAGIC,
            version: PROTOCOL_VERSION,
            message_type: message_type as u16,
            payload_size,
            request_id,
            timestamp_ns: Self::current_timestamp_ns(),
            metadata_size: 0,
            flags: 0,
            _reserved: [0; 5],
        }
    }

    /// Create a new message header with metadata size.
    pub fn new_with_metadata(
        message_type: MessageType,
        payload_size: u32,
        request_id: u64,
        metadata_size: u16,
    ) -> Self {
        Self {
            magic: LAIC_MAGIC,
            version: PROTOCOL_VERSION,
            message_type: message_type as u16,
            payload_size,
            request_id,
            timestamp_ns: Self::current_timestamp_ns(),
            metadata_size,
            flags: 0,
            _reserved: [0; 5],
        }
    }

    /// Validate message header
    pub fn is_valid(&self) -> bool {
        self.magic == LAIC_MAGIC && self.version == PROTOCOL_VERSION
    }

    /// Get the message priority.
    pub fn priority(&self) -> Priority {
        Priority::from_flags(self.flags)
    }

    /// Set the message priority, preserving other flag bits.
    pub fn set_priority(&mut self, priority: Priority) {
        self.flags = priority.apply_to_flags(self.flags);
    }

    /// Check if this message has emergency priority.
    pub fn is_emergency(&self) -> bool {
        self.priority() == Priority::Emergency
    }

    /// Get current timestamp (nanoseconds)
    fn current_timestamp_ns() -> u64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
    }
}

impl Default for MessageHeader {
    fn default() -> Self {
        Self {
            magic: LAIC_MAGIC,
            version: PROTOCOL_VERSION,
            message_type: 0,
            payload_size: 0,
            request_id: 0,
            timestamp_ns: 0,
            metadata_size: 0,
            flags: 0,
            _reserved: [0; 5],
        }
    }
}

/// Message type
#[repr(u16)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageType {
    /// Skill invocation request (inline payload)
    SkillInvocation = 1,
    /// Skill response (inline payload)
    SkillResponse = 2,
    /// Heartbeat
    Heartbeat = 3,
    /// Service discovery
    Discovery = 4,
    /// Skill invocation request with blob payload (payload contains BlobRef)
    SkillInvocationBlob = 5,
    /// Skill response with blob payload (payload contains BlobRef)
    SkillResponseBlob = 6,
    /// Stream chunk (for streaming responses like LLM tokens)
    StreamChunk = 7,
    /// Stream end marker (signals end of streaming response)
    StreamEnd = 8,
    /// Stream acknowledgment (for backpressure control)
    StreamAck = 9,
    /// Reverse stream chunk (consumer → provider in bidirectional streaming)
    StreamChunkReverse = 10,
    /// Reverse stream end marker (consumer → provider)
    StreamEndReverse = 11,
    /// Stream cancellation (either direction)
    StreamCancel = 12,
    /// Topic broadcast message (1:N pub-sub, fire-and-forget)
    Broadcast = 13,
    /// Credit update (reserved for future dynamic credit adjustment)
    CreditUpdate = 14,
}

/// Fixed-size payload container
#[repr(C)]
#[derive(Clone, Copy)]
pub struct FixedPayload<const N: usize> {
    /// Message header
    pub header: MessageHeader,
    /// Data payload
    pub data: [u8; N],
}

impl<const N: usize> std::fmt::Debug for FixedPayload<N> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FixedPayload")
            .field("header", &self.header)
            .field("data_len", &N)
            .field("payload_size", &self.header.payload_size)
            .finish()
    }
}

impl<const N: usize> Default for FixedPayload<N> {
    fn default() -> Self {
        Self {
            header: MessageHeader::default(),
            data: [0u8; N],
        }
    }
}

// Common payload size type aliases
/// Small message (1KB)
pub type SmallPayload = FixedPayload<1024>;
/// Medium message (64KB)
pub type MediumPayload = FixedPayload<65536>;
/// Large message (1MB)
pub type LargePayload = FixedPayload<1048576>;

// ============================================================================
// Large Payload Support (P0)
// ============================================================================

/// Blob reference passed in control plane messages (immutable, 28 bytes)
///
/// This is the handle passed between processes to reference large payloads
/// stored in the shared memory pool. The generation field prevents ABA problems.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct BlobRef {
    /// Pool identifier (for future multi-pool support)
    pub pool_id: u32,
    /// Slot index within the pool
    pub slot_index: u32,
    /// Generation counter for ABA protection
    pub generation: u32,
    /// Actual data size in bytes
    pub size: u32,
    /// CRC32 checksum for integrity verification (0 = no checksum)
    pub checksum: u32,
    /// Flags (compression, encryption, etc.)
    pub flags: u8,
    /// Reserved for future use
    pub _reserved: [u8; 7],
}

impl BlobRef {
    /// Create a new blob reference
    pub fn new(pool_id: u32, slot_index: u32, generation: u32, size: u32) -> Self {
        Self {
            pool_id,
            slot_index,
            generation,
            size,
            checksum: 0,
            flags: 0,
            _reserved: [0; 7],
        }
    }

    /// Check if this is a null/invalid reference
    pub fn is_null(&self) -> bool {
        self.generation == 0
    }

    /// Create a null reference
    pub const fn null() -> Self {
        Self {
            pool_id: 0,
            slot_index: 0,
            generation: 0,
            size: 0,
            checksum: 0,
            flags: 0,
            _reserved: [0; 7],
        }
    }
}

/// Blob flags
pub mod blob_flags {
    /// No special flags
    pub const NONE: u8 = 0;
    /// Data is compressed (LZ4)
    pub const COMPRESSED: u8 = 1 << 0;
    /// Data is encrypted
    pub const ENCRYPTED: u8 = 1 << 1;
    /// Checksum is valid
    pub const HAS_CHECKSUM: u8 = 1 << 2;
}

/// Blob state in the metadata table
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum BlobState {
    /// Slot is available for allocation
    #[default]
    Free = 0,
    /// Slot is currently in use
    InUse = 1,
    /// Lease expired, pending investigation (diagnostic only)
    Suspect = 2,
}

impl From<u8> for BlobState {
    fn from(value: u8) -> Self {
        match value {
            0 => BlobState::Free,
            1 => BlobState::InUse,
            2 => BlobState::Suspect,
            _ => BlobState::Free,
        }
    }
}

/// Capability flags for negotiation
pub mod capability_flags {
    /// Supports large blob payloads
    pub const SUPPORTS_BLOB: u8 = 1 << 0;
    /// Supports checksum verification
    pub const SUPPORTS_CHECKSUM: u8 = 1 << 1;
    /// Supports compression
    pub const SUPPORTS_COMPRESSION: u8 = 1 << 2;
    /// Supports credit-based flow control
    pub const SUPPORTS_CREDIT_FLOW: u8 = 1 << 3;
}

/// Payload format flags for `MessageHeader.flags`.
///
/// These flags indicate the serialization format of the payload data
/// in a message. They are designed to be backward-compatible: the
/// default value `0` (RAW) preserves existing behavior.
pub mod payload_flags {
    /// Raw bytes, no specific format (backward-compatible default).
    pub const RAW: u8 = 0;
    /// Payload is in Arrow IPC Stream format.
    pub const ARROW_IPC: u8 = 1 << 0;
}

/// Priority flags encoded in `MessageHeader.flags` bits 1-2.
///
/// These bits are orthogonal to the payload format flag (bit 0) and
/// indicate the delivery priority of a message.  The encoding is
/// backward-compatible: existing messages with `flags == 0` decode as
/// `Priority::Normal`.
pub mod priority_flags {
    /// Bitmask isolating priority bits (bits 1-2).
    pub const PRIORITY_MASK: u8 = 0b0000_0110;
    /// Number of bits to shift right to obtain the priority value.
    pub const PRIORITY_SHIFT: u8 = 1;
}

/// Message delivery priority.
///
/// Encoded in [`MessageHeader::flags`] bits 1-2 via [`priority_flags`].
/// `Normal` (0) is the default and preserves backward compatibility.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Priority {
    /// Default priority — regular data plane traffic.
    #[default]
    Normal = 0,
    /// Elevated priority — latency-sensitive control messages.
    High = 1,
    /// Emergency priority — LP7 "big red button" class messages.
    /// Should be sent over the dedicated emergency channel
    /// (`laic/emergency/*`) for physical isolation.
    Emergency = 2,
}

impl Priority {
    /// Extract priority from a raw `flags` byte.
    pub fn from_flags(flags: u8) -> Self {
        let bits = (flags & priority_flags::PRIORITY_MASK) >> priority_flags::PRIORITY_SHIFT;
        match bits {
            0 => Priority::Normal,
            1 => Priority::High,
            2 => Priority::Emergency,
            _ => Priority::Normal, // reserved → fallback to Normal
        }
    }

    /// Encode this priority into a raw `flags` byte, preserving other bits.
    pub fn apply_to_flags(self, flags: u8) -> u8 {
        (flags & !priority_flags::PRIORITY_MASK) | ((self as u8) << priority_flags::PRIORITY_SHIFT)
    }
}

/// Checksum algorithm identifiers
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ChecksumAlgo {
    /// No checksum
    #[default]
    None = 0,
    /// CRC32
    Crc32 = 1,
}

/// Size class for blob payloads (P1)
///
/// Different size classes allow efficient memory usage by selecting
/// the smallest buffer that can hold the payload.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SizeClass {
    /// Small blobs up to 64KB (inline threshold)
    #[default]
    Inline = 0,
    /// Medium blobs up to 256KB
    Small = 1,
    /// Large blobs up to 1MB
    Medium = 2,
    /// Extra large blobs up to 4MB (future)
    Large = 3,
}

impl SizeClass {
    /// Size class capacities in bytes
    pub const INLINE_MAX: usize = 64 * 1024; // 64KB
    pub const SMALL_MAX: usize = 256 * 1024; // 256KB
    pub const MEDIUM_MAX: usize = 1024 * 1024; // 1MB
    pub const LARGE_MAX: usize = 4 * 1024 * 1024; // 4MB (future)

    /// Select the appropriate size class for a given payload size
    pub fn for_size(size: usize) -> Self {
        if size <= Self::INLINE_MAX {
            SizeClass::Inline
        } else if size <= Self::SMALL_MAX {
            SizeClass::Small
        } else if size <= Self::MEDIUM_MAX {
            SizeClass::Medium
        } else {
            SizeClass::Large
        }
    }

    /// Get the maximum capacity for this size class
    pub fn capacity(&self) -> usize {
        match self {
            SizeClass::Inline => Self::INLINE_MAX,
            SizeClass::Small => Self::SMALL_MAX,
            SizeClass::Medium => Self::MEDIUM_MAX,
            SizeClass::Large => Self::LARGE_MAX,
        }
    }

    /// Check if a payload size fits in this size class
    pub fn fits(&self, size: usize) -> bool {
        size <= self.capacity()
    }
}

/// Capabilities exchanged during connection handshake (P0.5 + P1 bidirectional)
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capabilities {
    /// Protocol version
    pub protocol_version: u16,
    /// Capability flags (see capability_flags module)
    pub flags: u8,
    /// Checksum algorithm
    pub checksum_algo: u8,
    /// Maximum blob size in bytes (0 if blobs not supported)
    pub max_blob: u32,
    /// Maximum inline payload size (current 64KB limit)
    pub max_inline: u32,
    /// Max concurrent unary calls (0 = unlimited/not supported)
    pub max_concurrent_calls: u16,
    /// Stream credit window size (0 = use default)
    pub stream_credit_window: u16,
}

impl Default for Capabilities {
    fn default() -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            flags: 0,
            checksum_algo: ChecksumAlgo::None as u8,
            max_blob: 0,
            max_inline: 65536,
            max_concurrent_calls: 0,
            stream_credit_window: 0,
        }
    }
}

impl Capabilities {
    /// Create capabilities with blob support
    pub fn with_blob_support(max_blob: u32) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            flags: capability_flags::SUPPORTS_BLOB,
            checksum_algo: ChecksumAlgo::None as u8,
            max_blob,
            max_inline: 65536,
            max_concurrent_calls: 0,
            stream_credit_window: 0,
        }
    }

    /// Check if blob support is enabled
    pub fn supports_blob(&self) -> bool {
        self.flags & capability_flags::SUPPORTS_BLOB != 0
    }

    /// Negotiate capabilities between two endpoints
    pub fn negotiate(&self, other: &Self) -> Self {
        let both_support_blob = self.supports_blob() && other.supports_blob();
        let both_support_credit = self.supports_credit_flow() && other.supports_credit_flow();
        let mut flags = 0u8;
        if both_support_blob {
            flags |= capability_flags::SUPPORTS_BLOB;
        }
        if both_support_credit {
            flags |= capability_flags::SUPPORTS_CREDIT_FLOW;
        }
        Self {
            protocol_version: self.protocol_version.min(other.protocol_version),
            flags,
            checksum_algo: if self.checksum_algo == other.checksum_algo {
                self.checksum_algo
            } else {
                ChecksumAlgo::None as u8
            },
            max_blob: if both_support_blob {
                self.max_blob.min(other.max_blob)
            } else {
                0
            },
            max_inline: self.max_inline.min(other.max_inline),
            max_concurrent_calls: Self::negotiate_credit(
                self.max_concurrent_calls,
                other.max_concurrent_calls,
            ),
            stream_credit_window: Self::negotiate_credit(
                self.stream_credit_window,
                other.stream_credit_window,
            ),
        }
    }

    /// Negotiate a credit value: 0 means unlimited/default.
    /// If both are 0, result is 0. If one is 0, use the other. Otherwise take min.
    fn negotiate_credit(a: u16, b: u16) -> u16 {
        match (a, b) {
            (0, 0) => 0,
            (0, v) | (v, 0) => v,
            (a, b) => a.min(b),
        }
    }

    /// Create capabilities with credit-based flow control
    pub fn with_credit_flow(
        mut self,
        max_concurrent_calls: u16,
        stream_credit_window: u16,
    ) -> Self {
        self.flags |= capability_flags::SUPPORTS_CREDIT_FLOW;
        self.max_concurrent_calls = max_concurrent_calls;
        self.stream_credit_window = stream_credit_window;
        self
    }

    /// Check if credit-based flow control is supported
    pub fn supports_credit_flow(&self) -> bool {
        self.flags & capability_flags::SUPPORTS_CREDIT_FLOW != 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::size_of;

    #[test]
    fn test_message_header_size() {
        // Ensure message header size is 40 bytes (v2: extended from 32)
        assert_eq!(size_of::<MessageHeader>(), 40);
    }

    #[test]
    fn test_message_header_valid() {
        let header = MessageHeader::new(MessageType::SkillInvocation, 100, 1);
        assert!(header.is_valid());
    }

    #[test]
    fn test_message_header_invalid_magic() {
        let header = MessageHeader {
            magic: 0x12345678,
            ..Default::default()
        };
        assert!(!header.is_valid());
    }

    #[test]
    fn test_message_header_invalid_version() {
        let header = MessageHeader {
            version: 99,
            ..Default::default()
        };
        assert!(!header.is_valid());
    }

    #[test]
    fn test_message_header_default() {
        let header = MessageHeader::default();
        assert_eq!(header.magic, LAIC_MAGIC);
        assert_eq!(header.version, PROTOCOL_VERSION);
        assert_eq!(header.message_type, 0);
        assert_eq!(header.payload_size, 0);
        assert_eq!(header.request_id, 0);
        assert_eq!(header.timestamp_ns, 0);
        assert_eq!(header.metadata_size, 0);
        assert_eq!(header.flags, 0);
        assert_eq!(header._reserved, [0; 5]);
    }

    #[test]
    fn test_message_header_new_sets_timestamp() {
        let header = MessageHeader::new(MessageType::SkillInvocation, 100, 1);
        // Timestamp should be non-zero (current time)
        assert!(header.timestamp_ns > 0);
    }

    #[test]
    fn test_message_header_copy() {
        let header1 = MessageHeader::new(MessageType::SkillResponse, 200, 42);
        let header2 = header1;
        assert_eq!(header1.request_id, header2.request_id);
        assert_eq!(header1.payload_size, header2.payload_size);
    }

    #[test]
    fn test_message_header_equality() {
        let header1 = MessageHeader::default();
        let header2 = MessageHeader::default();
        assert_eq!(header1, header2);
    }

    #[test]
    fn test_message_type_values() {
        assert_eq!(MessageType::SkillInvocation as u16, 1);
        assert_eq!(MessageType::SkillResponse as u16, 2);
        assert_eq!(MessageType::Heartbeat as u16, 3);
        assert_eq!(MessageType::Discovery as u16, 4);
        assert_eq!(MessageType::SkillInvocationBlob as u16, 5);
        assert_eq!(MessageType::SkillResponseBlob as u16, 6);
        assert_eq!(MessageType::StreamChunk as u16, 7);
        assert_eq!(MessageType::StreamEnd as u16, 8);
        assert_eq!(MessageType::StreamAck as u16, 9);
        assert_eq!(MessageType::StreamChunkReverse as u16, 10);
        assert_eq!(MessageType::StreamEndReverse as u16, 11);
        assert_eq!(MessageType::StreamCancel as u16, 12);
        assert_eq!(MessageType::Broadcast as u16, 13);
        assert_eq!(MessageType::CreditUpdate as u16, 14);
    }

    #[test]
    fn test_message_type_copy() {
        let t1 = MessageType::SkillInvocation;
        let t2 = t1;
        assert_eq!(t1, t2);
    }

    #[test]
    fn test_fixed_payload_size() {
        // FixedPayload size = header (40) + data (N)
        assert_eq!(size_of::<FixedPayload<64>>(), 40 + 64);
        assert_eq!(size_of::<FixedPayload<1024>>(), 40 + 1024);
    }

    #[test]
    fn test_fixed_payload_default() {
        let payload: FixedPayload<64> = FixedPayload::default();
        assert!(payload.header.is_valid());
        assert_eq!(payload.data, [0u8; 64]);
    }

    #[test]
    fn test_fixed_payload_debug() {
        let payload: FixedPayload<64> = FixedPayload::default();
        let debug_str = format!("{:?}", payload);
        assert!(debug_str.contains("FixedPayload"));
        assert!(debug_str.contains("data_len"));
    }

    #[test]
    fn test_small_payload_size() {
        assert_eq!(size_of::<SmallPayload>(), 40 + 1024);
    }

    #[test]
    fn test_medium_payload_size() {
        assert_eq!(size_of::<MediumPayload>(), 40 + 65536);
    }

    #[test]
    fn test_large_payload_size() {
        assert_eq!(size_of::<LargePayload>(), 40 + 1048576);
    }

    #[test]
    fn test_laic_magic_value() {
        // "LAIC" in ASCII: L=0x4C, A=0x41, I=0x49, C=0x43
        assert_eq!(LAIC_MAGIC, 0x4C414943);
    }

    #[test]
    fn test_protocol_version() {
        assert_eq!(PROTOCOL_VERSION, 2);
    }

    // ========================================================================
    // Large Payload (P0) Tests
    // ========================================================================

    #[test]
    fn test_blob_ref_size() {
        // BlobRef: 5 * u32 (20) + u8 (1) + [u8; 7] (7) = 28 bytes
        assert_eq!(size_of::<BlobRef>(), 28);
    }

    #[test]
    fn test_blob_ref_new() {
        let blob_ref = BlobRef::new(1, 5, 42, 1024);
        assert_eq!(blob_ref.pool_id, 1);
        assert_eq!(blob_ref.slot_index, 5);
        assert_eq!(blob_ref.generation, 42);
        assert_eq!(blob_ref.size, 1024);
        assert_eq!(blob_ref.checksum, 0);
        assert_eq!(blob_ref.flags, 0);
    }

    #[test]
    fn test_blob_ref_null() {
        let null_ref = BlobRef::null();
        assert!(null_ref.is_null());
        assert_eq!(null_ref.generation, 0);

        let valid_ref = BlobRef::new(0, 0, 1, 0);
        assert!(!valid_ref.is_null());
    }

    #[test]
    fn test_blob_ref_default() {
        let blob_ref = BlobRef::default();
        assert!(blob_ref.is_null());
    }

    #[test]
    fn test_blob_state_from_u8() {
        assert_eq!(BlobState::from(0), BlobState::Free);
        assert_eq!(BlobState::from(1), BlobState::InUse);
        assert_eq!(BlobState::from(2), BlobState::Suspect);
        assert_eq!(BlobState::from(255), BlobState::Free); // Invalid defaults to Free
    }

    #[test]
    fn test_capabilities_size() {
        // Capabilities should be 16 bytes
        assert_eq!(size_of::<Capabilities>(), 16);
    }

    #[test]
    fn test_capabilities_default() {
        let caps = Capabilities::default();
        assert_eq!(caps.protocol_version, PROTOCOL_VERSION);
        assert!(!caps.supports_blob());
        assert!(!caps.supports_credit_flow());
        assert_eq!(caps.max_blob, 0);
        assert_eq!(caps.max_inline, 65536);
        assert_eq!(caps.max_concurrent_calls, 0);
        assert_eq!(caps.stream_credit_window, 0);
    }

    #[test]
    fn test_capabilities_with_blob_support() {
        let caps = Capabilities::with_blob_support(64 * 1024 * 1024); // 64MB
        assert!(caps.supports_blob());
        assert_eq!(caps.max_blob, 64 * 1024 * 1024);
    }

    #[test]
    fn test_capabilities_negotiate_both_support_blob() {
        let client = Capabilities::with_blob_support(64 * 1024 * 1024);
        let server = Capabilities::with_blob_support(128 * 1024 * 1024);
        let negotiated = client.negotiate(&server);

        assert!(negotiated.supports_blob());
        assert_eq!(negotiated.max_blob, 64 * 1024 * 1024); // min of both
    }

    #[test]
    fn test_capabilities_negotiate_one_no_blob() {
        let client = Capabilities::with_blob_support(64 * 1024 * 1024);
        let server = Capabilities::default(); // no blob support
        let negotiated = client.negotiate(&server);

        assert!(!negotiated.supports_blob());
        assert_eq!(negotiated.max_blob, 0);
    }

    #[test]
    fn test_capabilities_negotiate_max_inline() {
        let client = Capabilities {
            max_inline: 32768,
            ..Default::default()
        };
        let server = Capabilities {
            max_inline: 65536,
            ..Default::default()
        };
        let negotiated = client.negotiate(&server);

        assert_eq!(negotiated.max_inline, 32768); // min of both
    }

    // ========================================================================
    // Size Class (P1) Tests
    // ========================================================================

    #[test]
    fn test_size_class_for_size() {
        // Inline (<=64KB)
        assert_eq!(SizeClass::for_size(0), SizeClass::Inline);
        assert_eq!(SizeClass::for_size(1024), SizeClass::Inline);
        assert_eq!(SizeClass::for_size(64 * 1024), SizeClass::Inline);

        // Small (64KB < size <= 256KB)
        assert_eq!(SizeClass::for_size(64 * 1024 + 1), SizeClass::Small);
        assert_eq!(SizeClass::for_size(256 * 1024), SizeClass::Small);

        // Medium (256KB < size <= 1MB)
        assert_eq!(SizeClass::for_size(256 * 1024 + 1), SizeClass::Medium);
        assert_eq!(SizeClass::for_size(1024 * 1024), SizeClass::Medium);

        // Large (>1MB)
        assert_eq!(SizeClass::for_size(1024 * 1024 + 1), SizeClass::Large);
        assert_eq!(SizeClass::for_size(4 * 1024 * 1024), SizeClass::Large);
    }

    #[test]
    fn test_size_class_capacity() {
        assert_eq!(SizeClass::Inline.capacity(), 64 * 1024);
        assert_eq!(SizeClass::Small.capacity(), 256 * 1024);
        assert_eq!(SizeClass::Medium.capacity(), 1024 * 1024);
        assert_eq!(SizeClass::Large.capacity(), 4 * 1024 * 1024);
    }

    #[test]
    fn test_size_class_fits() {
        assert!(SizeClass::Inline.fits(64 * 1024));
        assert!(!SizeClass::Inline.fits(64 * 1024 + 1));

        assert!(SizeClass::Small.fits(256 * 1024));
        assert!(!SizeClass::Small.fits(256 * 1024 + 1));

        assert!(SizeClass::Medium.fits(1024 * 1024));
        assert!(!SizeClass::Medium.fits(1024 * 1024 + 1));

        assert!(SizeClass::Large.fits(4 * 1024 * 1024));
        assert!(!SizeClass::Large.fits(4 * 1024 * 1024 + 1));
    }

    #[test]
    fn test_size_class_default() {
        assert_eq!(SizeClass::default(), SizeClass::Inline);
    }

    // ========================================================================
    // Protocol v2 Extension Tests
    // ========================================================================

    #[test]
    fn test_message_header_new_defaults_v2_fields() {
        let header = MessageHeader::new(MessageType::SkillInvocation, 100, 1);
        assert_eq!(header.metadata_size, 0);
        assert_eq!(header.flags, 0);
        assert_eq!(header._reserved, [0; 5]);
    }

    #[test]
    fn test_message_header_new_with_metadata() {
        let header = MessageHeader::new_with_metadata(MessageType::SkillInvocation, 100, 1, 42);
        assert_eq!(header.metadata_size, 42);
        assert_eq!(header.payload_size, 100);
        assert_eq!(header.flags, 0);
        assert!(header.is_valid());
    }

    #[test]
    fn test_message_header_new_with_metadata_zero() {
        let header = MessageHeader::new_with_metadata(MessageType::SkillResponse, 200, 5, 0);
        assert_eq!(header.metadata_size, 0);
        // Equivalent to new() except for timestamp
        assert_eq!(header.payload_size, 200);
        assert_eq!(header.request_id, 5);
    }

    // ========================================================================
    // Credit-Based Flow Control (Phase 13.3) Tests
    // ========================================================================

    #[test]
    fn test_capabilities_credit_flow() {
        let caps = Capabilities::default().with_credit_flow(32, 16);
        assert!(caps.supports_credit_flow());
        assert_eq!(caps.max_concurrent_calls, 32);
        assert_eq!(caps.stream_credit_window, 16);
    }

    #[test]
    fn test_capabilities_credit_flow_with_blob() {
        let caps = Capabilities::with_blob_support(64 * 1024 * 1024).with_credit_flow(64, 32);
        assert!(caps.supports_blob());
        assert!(caps.supports_credit_flow());
        assert_eq!(caps.max_concurrent_calls, 64);
        assert_eq!(caps.stream_credit_window, 32);
    }

    #[test]
    fn test_capabilities_negotiate_credit_both_zero() {
        // 0 + 0 = 0 (both unlimited)
        assert_eq!(Capabilities::negotiate_credit(0, 0), 0);
    }

    #[test]
    fn test_capabilities_negotiate_credit_one_zero() {
        // 0 + N = N (use the non-zero value)
        assert_eq!(Capabilities::negotiate_credit(0, 32), 32);
        assert_eq!(Capabilities::negotiate_credit(16, 0), 16);
    }

    #[test]
    fn test_capabilities_negotiate_credit_both_nonzero() {
        // min(A, B)
        assert_eq!(Capabilities::negotiate_credit(32, 64), 32);
        assert_eq!(Capabilities::negotiate_credit(64, 32), 32);
        assert_eq!(Capabilities::negotiate_credit(16, 16), 16);
    }

    #[test]
    fn test_capabilities_negotiate_credit_full() {
        let provider = Capabilities::default().with_credit_flow(32, 16);
        let consumer = Capabilities::default().with_credit_flow(64, 8);
        let negotiated = provider.negotiate(&consumer);

        assert!(negotiated.supports_credit_flow());
        assert_eq!(negotiated.max_concurrent_calls, 32); // min(32, 64)
        assert_eq!(negotiated.stream_credit_window, 8); // min(16, 8)
    }

    #[test]
    fn test_capabilities_negotiate_credit_one_side_no_credit() {
        let provider = Capabilities::default().with_credit_flow(32, 16);
        let consumer = Capabilities::default(); // no credit flow
        let negotiated = provider.negotiate(&consumer);

        // Credit flow flag requires both sides
        assert!(!negotiated.supports_credit_flow());
        // But credit values are still negotiated (0 = unlimited)
        assert_eq!(negotiated.max_concurrent_calls, 32); // 0+32 = 32
        assert_eq!(negotiated.stream_credit_window, 16); // 0+16 = 16
    }

    #[test]
    fn test_capabilities_backward_compat_zero_credit() {
        // Old endpoints have max_concurrent_calls=0, stream_credit_window=0
        // This means "unlimited" — no flow control applied
        let old = Capabilities::default();
        assert_eq!(old.max_concurrent_calls, 0);
        assert_eq!(old.stream_credit_window, 0);
        assert!(!old.supports_credit_flow());
    }

    // ========================================================================
    // Priority (Phase 13.4) Tests
    // ========================================================================

    #[test]
    fn test_priority_default_is_normal() {
        assert_eq!(Priority::default(), Priority::Normal);
    }

    #[test]
    fn test_priority_from_flags_roundtrip() {
        for p in [Priority::Normal, Priority::High, Priority::Emergency] {
            let flags = p.apply_to_flags(0);
            assert_eq!(Priority::from_flags(flags), p);
        }
    }

    #[test]
    fn test_priority_preserves_other_bits() {
        // bit 0 = ARROW_IPC (0x01), bits 3-7 = hypothetical future flags
        let base_flags: u8 = 0b1010_0001; // bit 0, 5, 7 set
        let flags = Priority::Emergency.apply_to_flags(base_flags);
        // Emergency = 2, shifted left 1 → bits 1-2 = 0b100
        assert_eq!(flags & priority_flags::PRIORITY_MASK, 0b0000_0100);
        // Other bits preserved
        assert_eq!(
            flags & !priority_flags::PRIORITY_MASK,
            base_flags & !priority_flags::PRIORITY_MASK
        );
        assert_eq!(Priority::from_flags(flags), Priority::Emergency);
    }

    #[test]
    fn test_priority_reserved_value_fallback() {
        // Construct a flags byte with bits 1-2 = 0b11 (reserved value 3)
        let flags: u8 = 0b0000_0110; // bits 1-2 both set → (0b110 >> 1) = 3
        let p = Priority::from_flags(flags);
        assert_eq!(
            p,
            Priority::Normal,
            "reserved priority value 3 should fallback to Normal"
        );
    }

    #[test]
    fn test_message_header_priority_methods() {
        let mut header = MessageHeader::new(MessageType::Broadcast, 100, 1);
        assert_eq!(header.priority(), Priority::Normal);
        assert!(!header.is_emergency());

        header.set_priority(Priority::High);
        assert_eq!(header.priority(), Priority::High);
        assert!(!header.is_emergency());

        header.set_priority(Priority::Emergency);
        assert_eq!(header.priority(), Priority::Emergency);
        assert!(header.is_emergency());
    }

    #[test]
    fn test_message_header_priority_with_arrow_flag() {
        let mut header = MessageHeader::new(MessageType::Broadcast, 100, 1);
        // Set ARROW_IPC flag (bit 0)
        header.flags = payload_flags::ARROW_IPC;
        assert_eq!(
            header.flags & payload_flags::ARROW_IPC,
            payload_flags::ARROW_IPC
        );

        // Setting priority should NOT clear the ARROW_IPC bit
        header.set_priority(Priority::Emergency);
        assert_eq!(header.priority(), Priority::Emergency);
        assert_eq!(
            header.flags & payload_flags::ARROW_IPC,
            payload_flags::ARROW_IPC
        );
    }
}
