//! IPC Message Types for Shared Memory Transport
//!
//! Defines fixed-size message structures compatible with Iceoryx2 zero-copy transport.

use laic_core::{
    BlobRef, Capabilities, MessageHeader, MessageType, Metadata, LAIC_MAGIC, PROTOCOL_VERSION,
};
use laic_transport::ShmSafe;

use crate::provider::{ResponseStatus, SkillRequest, SkillResponse};

// Re-export streaming types
pub use self::IpcStreamChunk as StreamChunk;

/// Maximum skill ID length
pub const MAX_SKILL_ID_LEN: usize = 64;

/// Maximum error message length
pub const MAX_ERROR_MSG_LEN: usize = 256;

/// Default payload size (64KB)
pub const DEFAULT_PAYLOAD_SIZE: usize = 65536;

/// IPC Request message for skill invocation
///
/// Fixed-size structure for zero-copy transport via shared memory.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct IpcRequest<const N: usize = DEFAULT_PAYLOAD_SIZE> {
    /// Message header
    pub header: MessageHeader,
    /// Skill ID (fixed-size buffer)
    pub skill_id: [u8; MAX_SKILL_ID_LEN],
    /// Actual length of skill_id
    pub skill_id_len: u8,
    /// Padding for alignment
    pub _padding: [u8; 7],
    /// Payload data
    pub payload: [u8; N],
}

impl<const N: usize> Default for IpcRequest<N> {
    fn default() -> Self {
        Self {
            header: MessageHeader::default(),
            skill_id: [0u8; MAX_SKILL_ID_LEN],
            skill_id_len: 0,
            _padding: [0u8; 7],
            payload: [0u8; N],
        }
    }
}

impl<const N: usize> std::fmt::Debug for IpcRequest<N> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IpcRequest")
            .field("header", &self.header)
            .field("skill_id", &self.skill_id_str())
            .field("payload_size", &self.header.payload_size)
            .finish()
    }
}

impl<const N: usize> IpcRequest<N> {
    /// Create a new IPC request from a SkillRequest
    ///
    /// If the request carries metadata, it is serialized as a prefix in the
    /// payload buffer. The header's `metadata_size` field records the prefix
    /// length so the receiver can split metadata from actual payload.
    pub fn from_skill_request(request: &SkillRequest) -> Option<Self> {
        if request.skill_id.len() > MAX_SKILL_ID_LEN {
            return None;
        }

        let meta_size = request.metadata.serialized_size();
        let total = meta_size + request.payload.len();
        if total > N {
            return None;
        }

        let mut ipc = Self {
            header: MessageHeader::new_with_metadata(
                MessageType::SkillInvocation,
                request.payload.len() as u32,
                request.request_id,
                meta_size as u16,
            ),
            ..Default::default()
        };

        // Copy skill_id
        let skill_id_bytes = request.skill_id.as_bytes();
        ipc.skill_id[..skill_id_bytes.len()].copy_from_slice(skill_id_bytes);
        ipc.skill_id_len = skill_id_bytes.len() as u8;

        // Write metadata prefix (if any)
        if meta_size > 0 {
            // unwrap safe: we checked total <= N above
            request
                .metadata
                .write_to(&mut ipc.payload[..meta_size])
                .ok()?;
        }

        // Copy payload after metadata prefix
        ipc.payload[meta_size..meta_size + request.payload.len()].copy_from_slice(&request.payload);

        Some(ipc)
    }

    /// Convert to SkillRequest
    ///
    /// Splits the payload buffer at `header.metadata_size` to recover
    /// both metadata and actual payload.
    pub fn to_skill_request(&self) -> SkillRequest {
        let skill_id = self.skill_id_str().to_string();
        let meta_size = self.header.metadata_size as usize;
        let payload_size = self.header.payload_size as usize;
        let data_end = (meta_size + payload_size).min(N);

        let metadata = if meta_size > 0 && meta_size <= N {
            Metadata::from_bytes(&self.payload[..meta_size]).unwrap_or_default()
        } else {
            Metadata::new()
        };

        let payload = if meta_size < data_end {
            self.payload[meta_size..data_end].to_vec()
        } else {
            Vec::new()
        };

        SkillRequest {
            request_id: self.header.request_id,
            skill_id,
            payload,
            timestamp_ns: self.header.timestamp_ns,
            metadata,
        }
    }

    /// Get skill_id as string
    pub fn skill_id_str(&self) -> &str {
        let len = self.skill_id_len as usize;
        std::str::from_utf8(&self.skill_id[..len]).unwrap_or("")
    }

    /// Validate the request
    pub fn is_valid(&self) -> bool {
        let meta_size = self.header.metadata_size as usize;
        let payload_size = self.header.payload_size as usize;
        self.header.magic == LAIC_MAGIC
            && self.header.version == PROTOCOL_VERSION
            && self.header.message_type == MessageType::SkillInvocation as u16
            && meta_size + payload_size <= N
    }
}

// Safety: IpcRequest is repr(C), Copy, and contains only fixed-size arrays
unsafe impl<const N: usize> ShmSafe for IpcRequest<N> {}

// ============================================================================
// Blob-based Request/Response (P0 Large Payload)
// ============================================================================

/// IPC Request with blob reference for large payloads
///
/// Used when payload exceeds 64KB and both sides support blob transfer.
/// The actual payload data is stored in shared memory blob pool.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct IpcBlobRequest {
    /// Message header (message_type = SkillInvocationBlob)
    pub header: MessageHeader,
    /// Skill ID (fixed-size buffer)
    pub skill_id: [u8; MAX_SKILL_ID_LEN],
    /// Actual length of skill_id
    pub skill_id_len: u8,
    /// Padding for alignment
    pub _padding: [u8; 7],
    /// Reference to blob containing the actual payload
    pub blob_ref: BlobRef,
}

impl Default for IpcBlobRequest {
    fn default() -> Self {
        Self {
            header: MessageHeader::default(),
            skill_id: [0u8; MAX_SKILL_ID_LEN],
            skill_id_len: 0,
            _padding: [0u8; 7],
            blob_ref: BlobRef::null(),
        }
    }
}

impl std::fmt::Debug for IpcBlobRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IpcBlobRequest")
            .field("header", &self.header)
            .field("skill_id", &self.skill_id_str())
            .field("blob_ref", &self.blob_ref)
            .finish()
    }
}

impl IpcBlobRequest {
    /// Create a new blob request
    pub fn new(request_id: u64, skill_id: &str, blob_ref: BlobRef) -> Option<Self> {
        if skill_id.len() > MAX_SKILL_ID_LEN {
            return None;
        }

        let mut req = Self {
            header: MessageHeader::new(MessageType::SkillInvocationBlob, blob_ref.size, request_id),
            blob_ref,
            ..Default::default()
        };

        // Copy skill_id
        let skill_id_bytes = skill_id.as_bytes();
        req.skill_id[..skill_id_bytes.len()].copy_from_slice(skill_id_bytes);
        req.skill_id_len = skill_id_bytes.len() as u8;

        Some(req)
    }

    /// Get skill_id as string
    pub fn skill_id_str(&self) -> &str {
        let len = self.skill_id_len as usize;
        std::str::from_utf8(&self.skill_id[..len]).unwrap_or("")
    }

    /// Validate the request
    pub fn is_valid(&self) -> bool {
        self.header.magic == LAIC_MAGIC
            && self.header.version == PROTOCOL_VERSION
            && self.header.message_type == MessageType::SkillInvocationBlob as u16
            && !self.blob_ref.is_null()
    }
}

// Safety: IpcBlobRequest is repr(C), Copy, and contains only fixed-size data
unsafe impl ShmSafe for IpcBlobRequest {}

/// IPC Response with blob reference for large payloads
///
/// Used when response payload exceeds 64KB and both sides support blob transfer.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct IpcBlobResponse {
    /// Message header (message_type = SkillResponseBlob)
    pub header: MessageHeader,
    /// Response status (0=Success, 1=Error, 2=Timeout)
    pub status: u8,
    /// Padding for alignment
    pub _padding: [u8; 3],
    /// Error message length
    pub error_len: u32,
    /// Error message (fixed-size buffer)
    pub error_msg: [u8; MAX_ERROR_MSG_LEN],
    /// Reference to blob containing the actual payload (null if error/timeout)
    pub blob_ref: BlobRef,
}

impl Default for IpcBlobResponse {
    fn default() -> Self {
        Self {
            header: MessageHeader::default(),
            status: 0,
            _padding: [0u8; 3],
            error_len: 0,
            error_msg: [0u8; MAX_ERROR_MSG_LEN],
            blob_ref: BlobRef::null(),
        }
    }
}

impl std::fmt::Debug for IpcBlobResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IpcBlobResponse")
            .field("header", &self.header)
            .field("status", &self.response_status())
            .field("blob_ref", &self.blob_ref)
            .finish()
    }
}

impl IpcBlobResponse {
    /// Create a success response with blob reference
    pub fn success(request_id: u64, blob_ref: BlobRef) -> Self {
        Self {
            header: MessageHeader::new(MessageType::SkillResponseBlob, blob_ref.size, request_id),
            status: 0,
            blob_ref,
            ..Default::default()
        }
    }

    /// Create an error response (no blob needed for errors)
    pub fn error(request_id: u64, message: &str) -> Self {
        let mut resp = Self {
            header: MessageHeader::new(MessageType::SkillResponseBlob, 0, request_id),
            status: 1,
            ..Default::default()
        };

        let msg_bytes = message.as_bytes();
        let len = msg_bytes.len().min(MAX_ERROR_MSG_LEN);
        resp.error_msg[..len].copy_from_slice(&msg_bytes[..len]);
        resp.error_len = len as u32;

        resp
    }

    /// Get response status
    pub fn response_status(&self) -> ResponseStatus {
        match self.status {
            0 => ResponseStatus::Success,
            1 => ResponseStatus::Error,
            _ => ResponseStatus::Timeout,
        }
    }

    /// Get error message if present
    pub fn error_message(&self) -> Option<String> {
        if self.error_len > 0 {
            let len = (self.error_len as usize).min(MAX_ERROR_MSG_LEN);
            Some(String::from_utf8_lossy(&self.error_msg[..len]).to_string())
        } else {
            None
        }
    }

    /// Validate the response
    pub fn is_valid(&self) -> bool {
        self.header.magic == LAIC_MAGIC
            && self.header.version == PROTOCOL_VERSION
            && self.header.message_type == MessageType::SkillResponseBlob as u16
    }
}

// Safety: IpcBlobResponse is repr(C), Copy, and contains only fixed-size data
unsafe impl ShmSafe for IpcBlobResponse {}

/// IPC Response message
///
/// Fixed-size structure for zero-copy transport via shared memory.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct IpcResponse<const N: usize = DEFAULT_PAYLOAD_SIZE> {
    /// Message header
    pub header: MessageHeader,
    /// Response status (0=Success, 1=Error, 2=Timeout)
    pub status: u8,
    /// Padding for alignment
    pub _padding: [u8; 3],
    /// Error message length
    pub error_len: u32,
    /// Error message (fixed-size buffer)
    pub error_msg: [u8; MAX_ERROR_MSG_LEN],
    /// Payload data
    pub payload: [u8; N],
}

impl<const N: usize> Default for IpcResponse<N> {
    fn default() -> Self {
        Self {
            header: MessageHeader::default(),
            status: 0,
            _padding: [0u8; 3],
            error_len: 0,
            error_msg: [0u8; MAX_ERROR_MSG_LEN],
            payload: [0u8; N],
        }
    }
}

impl<const N: usize> std::fmt::Debug for IpcResponse<N> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IpcResponse")
            .field("header", &self.header)
            .field("status", &self.response_status())
            .field("payload_size", &self.header.payload_size)
            .finish()
    }
}

impl<const N: usize> IpcResponse<N> {
    /// Create a new IPC response from a SkillResponse
    ///
    /// If the response carries metadata, it is serialized as a prefix in the
    /// payload buffer, mirroring the request-side scheme.
    pub fn from_skill_response(response: &SkillResponse) -> Option<Self> {
        let meta_size = response.metadata.serialized_size();
        let total = meta_size + response.payload.len();
        if total > N {
            return None;
        }

        let status = match response.status {
            ResponseStatus::Success => 0,
            ResponseStatus::Error => 1,
            ResponseStatus::Timeout => 2,
        };

        let mut ipc = Self {
            header: MessageHeader::new_with_metadata(
                MessageType::SkillResponse,
                response.payload.len() as u32,
                response.request_id,
                meta_size as u16,
            ),
            status,
            ..Default::default()
        };

        // Copy error message if present
        if let Some(ref msg) = response.error_message {
            let msg_bytes = msg.as_bytes();
            let len = msg_bytes.len().min(MAX_ERROR_MSG_LEN);
            ipc.error_msg[..len].copy_from_slice(&msg_bytes[..len]);
            ipc.error_len = len as u32;
        }

        // Write metadata prefix (if any)
        if meta_size > 0 {
            response
                .metadata
                .write_to(&mut ipc.payload[..meta_size])
                .ok()?;
        }

        // Copy payload after metadata prefix
        ipc.payload[meta_size..meta_size + response.payload.len()]
            .copy_from_slice(&response.payload);

        Some(ipc)
    }

    /// Convert to SkillResponse
    ///
    /// Splits the payload buffer at `header.metadata_size` to recover
    /// both metadata and actual payload.
    pub fn to_skill_response(&self) -> SkillResponse {
        let meta_size = self.header.metadata_size as usize;
        let payload_size = self.header.payload_size as usize;
        let data_end = (meta_size + payload_size).min(N);

        let metadata = if meta_size > 0 && meta_size <= N {
            Metadata::from_bytes(&self.payload[..meta_size]).unwrap_or_default()
        } else {
            Metadata::new()
        };

        let payload = if meta_size < data_end {
            self.payload[meta_size..data_end].to_vec()
        } else {
            Vec::new()
        };

        let error_message = if self.error_len > 0 {
            let len = (self.error_len as usize).min(MAX_ERROR_MSG_LEN);
            Some(String::from_utf8_lossy(&self.error_msg[..len]).to_string())
        } else {
            None
        };

        SkillResponse {
            request_id: self.header.request_id,
            status: self.response_status(),
            payload,
            error_message,
            metadata,
        }
    }

    /// Get response status
    pub fn response_status(&self) -> ResponseStatus {
        match self.status {
            0 => ResponseStatus::Success,
            1 => ResponseStatus::Error,
            _ => ResponseStatus::Timeout,
        }
    }

    /// Validate the response
    pub fn is_valid(&self) -> bool {
        let meta_size = self.header.metadata_size as usize;
        let payload_size = self.header.payload_size as usize;
        self.header.magic == LAIC_MAGIC
            && self.header.version == PROTOCOL_VERSION
            && self.header.message_type == MessageType::SkillResponse as u16
            && meta_size + payload_size <= N
    }
}

// Safety: IpcResponse is repr(C), Copy, and contains only fixed-size arrays
unsafe impl<const N: usize> ShmSafe for IpcResponse<N> {}

/// Standard request type (64KB payload)
pub type StandardRequest = IpcRequest<DEFAULT_PAYLOAD_SIZE>;

/// Standard response type (64KB payload)
pub type StandardResponse = IpcResponse<DEFAULT_PAYLOAD_SIZE>;

/// Small request type (1KB payload)
pub type SmallRequest = IpcRequest<1024>;

/// Small response type (1KB payload)
pub type SmallResponse = IpcResponse<1024>;

// ============================================================================
// Capability Negotiation (P0.5)
// ============================================================================

/// IPC Capabilities message for handshake
///
/// Exchanged during connection establishment to negotiate protocol features.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct IpcCapabilities {
    /// Message header
    pub header: MessageHeader,
    /// Capabilities data
    pub capabilities: Capabilities,
    /// Padding for alignment
    pub _padding: [u8; 16],
}

impl IpcCapabilities {
    /// Create a new capabilities message
    pub fn new(capabilities: Capabilities) -> Self {
        Self {
            header: MessageHeader::new(MessageType::Discovery, 0, 0),
            capabilities,
            _padding: [0u8; 16],
        }
    }

    /// Validate the capabilities message
    pub fn is_valid(&self) -> bool {
        self.header.magic == LAIC_MAGIC
            && self.header.version == PROTOCOL_VERSION
            && self.header.message_type == MessageType::Discovery as u16
    }
}

// Safety: IpcCapabilities is repr(C), Copy, and contains only fixed-size data
unsafe impl ShmSafe for IpcCapabilities {}

// ============================================================================
// Streaming Support (P3)
// ============================================================================

/// Maximum chunk payload size (4KB for efficient token streaming)
pub const MAX_CHUNK_PAYLOAD_SIZE: usize = 4096;

/// IPC Stream Chunk message for streaming responses
///
/// Used for streaming data like LLM tokens or video frames.
/// Each chunk contains a portion of the response with sequence information.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct IpcStreamChunk {
    /// Message header (message_type = StreamChunk or StreamEnd)
    pub header: MessageHeader,
    /// Chunk sequence number (0-indexed)
    pub chunk_index: u32,
    /// Flags: bit 0 = is_final (last chunk in stream)
    pub flags: u8,
    /// Padding for alignment
    pub _padding: [u8; 3],
    /// Chunk payload data
    pub payload: [u8; MAX_CHUNK_PAYLOAD_SIZE],
}

impl Default for IpcStreamChunk {
    fn default() -> Self {
        Self {
            header: MessageHeader::default(),
            chunk_index: 0,
            flags: 0,
            _padding: [0u8; 3],
            payload: [0u8; MAX_CHUNK_PAYLOAD_SIZE],
        }
    }
}

impl std::fmt::Debug for IpcStreamChunk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IpcStreamChunk")
            .field("header", &self.header)
            .field("chunk_index", &self.chunk_index)
            .field("is_final", &self.is_final())
            .field("payload_size", &self.header.payload_size)
            .finish()
    }
}

impl IpcStreamChunk {
    /// Flag bit for final chunk
    const FLAG_FINAL: u8 = 1 << 0;
    /// Flag bit for cancel
    const FLAG_CANCEL: u8 = 1 << 1;

    /// Create a new stream chunk (provider → consumer)
    pub fn new(request_id: u64, chunk_index: u32, data: &[u8], is_final: bool) -> Option<Self> {
        if data.len() > MAX_CHUNK_PAYLOAD_SIZE {
            return None;
        }

        let message_type = if is_final {
            MessageType::StreamEnd
        } else {
            MessageType::StreamChunk
        };

        let mut chunk = Self {
            header: MessageHeader::new(message_type, data.len() as u32, request_id),
            chunk_index,
            flags: if is_final { Self::FLAG_FINAL } else { 0 },
            ..Default::default()
        };

        chunk.payload[..data.len()].copy_from_slice(data);
        Some(chunk)
    }

    /// Create a reverse-direction stream chunk (consumer → provider)
    pub fn new_reverse(
        request_id: u64,
        chunk_index: u32,
        data: &[u8],
        is_final: bool,
    ) -> Option<Self> {
        if data.len() > MAX_CHUNK_PAYLOAD_SIZE {
            return None;
        }

        let message_type = if is_final {
            MessageType::StreamEndReverse
        } else {
            MessageType::StreamChunkReverse
        };

        let mut chunk = Self {
            header: MessageHeader::new(message_type, data.len() as u32, request_id),
            chunk_index,
            flags: if is_final { Self::FLAG_FINAL } else { 0 },
            ..Default::default()
        };

        chunk.payload[..data.len()].copy_from_slice(data);
        Some(chunk)
    }

    /// Create a cancel chunk (either direction)
    pub fn new_cancel(request_id: u64) -> Self {
        Self {
            header: MessageHeader::new(MessageType::StreamCancel, 0, request_id),
            chunk_index: 0,
            flags: Self::FLAG_CANCEL,
            ..Default::default()
        }
    }

    /// Check if this is the final chunk
    pub fn is_final(&self) -> bool {
        self.flags & Self::FLAG_FINAL != 0
    }

    /// Check if this is a cancel message
    pub fn is_cancel(&self) -> bool {
        self.header.message_type == MessageType::StreamCancel as u16
    }

    /// Check if this is a reverse-direction chunk
    pub fn is_reverse(&self) -> bool {
        self.header.message_type == MessageType::StreamChunkReverse as u16
            || self.header.message_type == MessageType::StreamEndReverse as u16
    }

    /// Get the chunk payload as a slice
    pub fn payload_slice(&self) -> &[u8] {
        let size = (self.header.payload_size as usize).min(MAX_CHUNK_PAYLOAD_SIZE);
        &self.payload[..size]
    }

    /// Validate a forward-direction chunk (provider → consumer)
    pub fn is_valid(&self) -> bool {
        self.header.magic == LAIC_MAGIC
            && self.header.version == PROTOCOL_VERSION
            && (self.header.message_type == MessageType::StreamChunk as u16
                || self.header.message_type == MessageType::StreamEnd as u16
                || self.header.message_type == MessageType::StreamCancel as u16)
            && (self.header.payload_size as usize) <= MAX_CHUNK_PAYLOAD_SIZE
    }

    /// Validate a reverse-direction chunk (consumer → provider)
    pub fn is_valid_reverse(&self) -> bool {
        self.header.magic == LAIC_MAGIC
            && self.header.version == PROTOCOL_VERSION
            && (self.header.message_type == MessageType::StreamChunkReverse as u16
                || self.header.message_type == MessageType::StreamEndReverse as u16
                || self.header.message_type == MessageType::StreamCancel as u16)
            && (self.header.payload_size as usize) <= MAX_CHUNK_PAYLOAD_SIZE
    }
}

// Safety: IpcStreamChunk is repr(C), Copy, and contains only fixed-size data
unsafe impl ShmSafe for IpcStreamChunk {}

// ============================================================================
// Backpressure Control (P4+)
// ============================================================================

/// IPC Stream Acknowledgment for backpressure control
///
/// Sent by Consumer to Provider to acknowledge received chunks.
/// Provider uses this to implement sliding window flow control.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct IpcStreamAck {
    /// Message header (message_type = StreamAck)
    pub header: MessageHeader,
    /// Index of the last acknowledged chunk
    pub acked_chunk_index: u32,
    /// Consumer's receive buffer capacity (chunks)
    pub buffer_capacity: u32,
}

impl IpcStreamAck {
    /// Create a new stream acknowledgment
    pub fn new(request_id: u64, acked_chunk_index: u32, buffer_capacity: u32) -> Self {
        Self {
            header: MessageHeader::new(MessageType::StreamAck, 0, request_id),
            acked_chunk_index,
            buffer_capacity,
        }
    }

    /// Validate the acknowledgment
    pub fn is_valid(&self) -> bool {
        self.header.magic == LAIC_MAGIC
            && self.header.version == PROTOCOL_VERSION
            && self.header.message_type == MessageType::StreamAck as u16
    }
}

// Safety: IpcStreamAck is repr(C), Copy, and contains only fixed-size data
unsafe impl ShmSafe for IpcStreamAck {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ipc_request_roundtrip() {
        let request = SkillRequest {
            request_id: 42,
            skill_id: "echo".to_string(),
            payload: vec![1, 2, 3, 4, 5],
            timestamp_ns: 1234567890,
            metadata: Metadata::new(),
        };

        let ipc: IpcRequest<1024> = IpcRequest::from_skill_request(&request).unwrap();
        assert!(ipc.is_valid());
        assert_eq!(ipc.skill_id_str(), "echo");

        let recovered = ipc.to_skill_request();
        assert_eq!(recovered.request_id, request.request_id);
        assert_eq!(recovered.skill_id, request.skill_id);
        assert_eq!(recovered.payload, request.payload);
    }

    #[test]
    fn test_ipc_response_roundtrip() {
        let response = SkillResponse::success(123, vec![10, 20, 30]);

        let ipc: IpcResponse<1024> = IpcResponse::from_skill_response(&response).unwrap();
        assert!(ipc.is_valid());
        assert_eq!(ipc.response_status(), ResponseStatus::Success);

        let recovered = ipc.to_skill_response();
        assert_eq!(recovered.request_id, response.request_id);
        assert_eq!(recovered.status, response.status);
        assert_eq!(recovered.payload, response.payload);
    }

    #[test]
    fn test_ipc_response_error() {
        let response = SkillResponse::error(456, "Something went wrong");

        let ipc: IpcResponse<1024> = IpcResponse::from_skill_response(&response).unwrap();
        assert_eq!(ipc.response_status(), ResponseStatus::Error);

        let recovered = ipc.to_skill_response();
        assert_eq!(
            recovered.error_message,
            Some("Something went wrong".to_string())
        );
    }

    #[test]
    fn test_payload_too_large() {
        let request = SkillRequest {
            request_id: 1,
            skill_id: "test".to_string(),
            payload: vec![0u8; 2000], // Larger than 1024
            timestamp_ns: 0,
            metadata: Metadata::new(),
        };

        let ipc: Option<IpcRequest<1024>> = IpcRequest::from_skill_request(&request);
        assert!(ipc.is_none());
    }

    #[test]
    fn test_ipc_capabilities_new() {
        let caps = Capabilities::default();
        let ipc = IpcCapabilities::new(caps);
        assert!(ipc.is_valid());
        assert_eq!(ipc.capabilities.protocol_version, PROTOCOL_VERSION);
    }

    #[test]
    fn test_ipc_capabilities_with_blob_support() {
        use laic_core::capability_flags;
        let caps = Capabilities::with_blob_support(64 * 1024 * 1024);
        let ipc = IpcCapabilities::new(caps);
        assert!(ipc.is_valid());
        assert!(ipc.capabilities.supports_blob());
        assert_eq!(ipc.capabilities.max_blob, 64 * 1024 * 1024);
        assert_eq!(
            ipc.capabilities.flags & capability_flags::SUPPORTS_BLOB,
            capability_flags::SUPPORTS_BLOB
        );
    }

    // ========================================================================
    // Streaming (P3) Tests
    // ========================================================================

    #[test]
    fn test_stream_chunk_new() {
        let data = b"Hello, stream!";
        let chunk = IpcStreamChunk::new(42, 0, data, false).unwrap();
        assert!(chunk.is_valid());
        assert_eq!(chunk.header.request_id, 42);
        assert_eq!(chunk.chunk_index, 0);
        assert!(!chunk.is_final());
        assert_eq!(chunk.payload_slice(), data);
    }

    #[test]
    fn test_stream_chunk_final() {
        let data = b"Final chunk";
        let chunk = IpcStreamChunk::new(123, 5, data, true).unwrap();
        assert!(chunk.is_valid());
        assert!(chunk.is_final());
        assert_eq!(chunk.chunk_index, 5);
        assert_eq!(chunk.header.message_type, MessageType::StreamEnd as u16);
    }

    #[test]
    fn test_stream_chunk_too_large() {
        let data = vec![0u8; MAX_CHUNK_PAYLOAD_SIZE + 1];
        let chunk = IpcStreamChunk::new(1, 0, &data, false);
        assert!(chunk.is_none());
    }

    #[test]
    fn test_stream_chunk_empty() {
        let chunk = IpcStreamChunk::new(1, 0, &[], false).unwrap();
        assert!(chunk.is_valid());
        assert_eq!(chunk.payload_slice().len(), 0);
    }

    // ========================================================================
    // Reverse / Cancel Stream Chunk Tests
    // ========================================================================

    #[test]
    fn test_stream_chunk_reverse() {
        let data = b"reverse data";
        let chunk = IpcStreamChunk::new_reverse(42, 0, data, false).unwrap();
        assert!(chunk.is_valid_reverse());
        assert!(!chunk.is_valid()); // not a forward chunk
        assert!(chunk.is_reverse());
        assert!(!chunk.is_final());
        assert!(!chunk.is_cancel());
        assert_eq!(chunk.payload_slice(), data);
        assert_eq!(
            chunk.header.message_type,
            MessageType::StreamChunkReverse as u16
        );
    }

    #[test]
    fn test_stream_chunk_reverse_final() {
        let data = b"final reverse";
        let chunk = IpcStreamChunk::new_reverse(10, 3, data, true).unwrap();
        assert!(chunk.is_valid_reverse());
        assert!(chunk.is_reverse());
        assert!(chunk.is_final());
        assert_eq!(
            chunk.header.message_type,
            MessageType::StreamEndReverse as u16
        );
    }

    #[test]
    fn test_stream_chunk_reverse_too_large() {
        let data = vec![0u8; MAX_CHUNK_PAYLOAD_SIZE + 1];
        assert!(IpcStreamChunk::new_reverse(1, 0, &data, false).is_none());
    }

    #[test]
    fn test_stream_chunk_cancel() {
        let chunk = IpcStreamChunk::new_cancel(99);
        assert!(chunk.is_cancel());
        assert!(!chunk.is_final());
        assert!(!chunk.is_reverse());
        assert!(chunk.is_valid()); // cancel accepted by forward validator
        assert!(chunk.is_valid_reverse()); // cancel accepted by reverse validator
        assert_eq!(chunk.header.request_id, 99);
        assert_eq!(chunk.payload_slice().len(), 0);
    }

    // ========================================================================
    // Backpressure Control (P4+) Tests
    // ========================================================================

    #[test]
    fn test_stream_ack_new() {
        let ack = IpcStreamAck::new(42, 5, 8);
        assert!(ack.is_valid());
        assert_eq!(ack.header.request_id, 42);
        assert_eq!(ack.acked_chunk_index, 5);
        assert_eq!(ack.buffer_capacity, 8);
    }

    #[test]
    fn test_stream_ack_default() {
        let ack = IpcStreamAck::default();
        assert_eq!(ack.acked_chunk_index, 0);
        assert_eq!(ack.buffer_capacity, 0);
    }

    // ========================================================================
    // Metadata Prefix (P9.2) Tests
    // ========================================================================

    #[test]
    fn test_ipc_request_metadata_roundtrip() {
        let mut metadata = Metadata::new();
        metadata.insert("session_id", b"abc-123".to_vec()).unwrap();
        metadata.insert("trace_id", b"xyz-789".to_vec()).unwrap();

        let request = SkillRequest {
            request_id: 99,
            skill_id: "echo".to_string(),
            payload: vec![10, 20, 30],
            timestamp_ns: 0,
            metadata,
        };

        let ipc: IpcRequest<1024> = IpcRequest::from_skill_request(&request).unwrap();
        assert!(ipc.is_valid());
        assert!(ipc.header.metadata_size > 0);

        let recovered = ipc.to_skill_request();
        assert_eq!(recovered.request_id, 99);
        assert_eq!(recovered.payload, vec![10, 20, 30]);
        assert_eq!(recovered.metadata.get_str("session_id"), Some("abc-123"));
        assert_eq!(recovered.metadata.get_str("trace_id"), Some("xyz-789"));
    }

    #[test]
    fn test_ipc_request_no_metadata_has_zero_overhead() {
        let request = SkillRequest {
            request_id: 1,
            skill_id: "test".to_string(),
            payload: vec![1, 2, 3],
            timestamp_ns: 0,
            metadata: Metadata::new(),
        };

        let ipc: IpcRequest<1024> = IpcRequest::from_skill_request(&request).unwrap();
        assert_eq!(ipc.header.metadata_size, 0);
        // Payload starts at offset 0 in buffer
        assert_eq!(&ipc.payload[..3], &[1, 2, 3]);
    }

    #[test]
    fn test_ipc_request_metadata_plus_payload_overflow() {
        let mut metadata = Metadata::new();
        metadata.insert("k", vec![0u8; 500]).unwrap();

        let request = SkillRequest {
            request_id: 1,
            skill_id: "test".to_string(),
            payload: vec![0u8; 600], // 500 + 600 > 1024
            timestamp_ns: 0,
            metadata,
        };

        let ipc: Option<IpcRequest<1024>> = IpcRequest::from_skill_request(&request);
        assert!(ipc.is_none(), "Should reject when metadata + payload > N");
    }

    #[test]
    fn test_ipc_response_metadata_roundtrip() {
        let mut metadata = Metadata::new();
        metadata
            .insert("content_type", b"application/json".to_vec())
            .unwrap();

        let mut response = SkillResponse::success(42, vec![100, 200]);
        response.metadata = metadata;

        let ipc: IpcResponse<1024> = IpcResponse::from_skill_response(&response).unwrap();
        assert!(ipc.is_valid());
        assert!(ipc.header.metadata_size > 0);

        let recovered = ipc.to_skill_response();
        assert_eq!(recovered.payload, vec![100, 200]);
        assert_eq!(
            recovered.metadata.get_str("content_type"),
            Some("application/json")
        );
    }
}
