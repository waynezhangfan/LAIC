//! LAIC Skill Provider
//!
//! Provides the server-side implementation for hosting skills.

use async_trait::async_trait;
use laic_core::{
    BlobRef, Capabilities, LaicError, Metadata, Result, SkillContract, SkillDescriptor,
};
use laic_transport::{
    BlobPool, BlobPoolConfig, LaicNode, LaicPublisher, LaicSubscriber, ServiceName,
    SliceBlobPublisher, SliceBlobSubscriber,
};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{debug, error, info, instrument, trace, warn};

use crate::config::LaicConfig;
use crate::ipc::{
    IpcBlobRequest, IpcBlobResponse, IpcCapabilities, IpcRequest, IpcResponse, IpcStreamAck,
    IpcStreamChunk, DEFAULT_PAYLOAD_SIZE, MAX_CHUNK_PAYLOAD_SIZE,
};
use crate::typed::{FnTypedHandler, RequestContext, TypedHandlerAdapter, TypedSkillHandler};

/// Skill request containing the invocation data
#[derive(Debug, Clone)]
pub struct SkillRequest {
    /// Request ID for correlation
    pub request_id: u64,
    /// Skill ID being invoked
    pub skill_id: String,
    /// Raw payload data (Arrow IPC bytes or raw bytes)
    pub payload: Vec<u8>,
    /// Timestamp of the request (nanoseconds since epoch)
    pub timestamp_ns: u64,
    /// Transport-level metadata (session_id, trace_id, etc.)
    pub metadata: Metadata,
}

/// Skill response containing the result data
#[derive(Debug, Clone)]
pub struct SkillResponse {
    /// Request ID for correlation
    pub request_id: u64,
    /// Response status
    pub status: ResponseStatus,
    /// Raw payload data (Arrow IPC bytes or raw bytes)
    pub payload: Vec<u8>,
    /// Error message if status is Error
    pub error_message: Option<String>,
    /// Transport-level metadata (returned to caller)
    pub metadata: Metadata,
}

/// Response status
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseStatus {
    /// Successful response
    Success,
    /// Error occurred
    Error,
    /// Request timed out
    Timeout,
}

impl SkillResponse {
    /// Create a successful response
    pub fn success(request_id: u64, payload: Vec<u8>) -> Self {
        Self {
            request_id,
            status: ResponseStatus::Success,
            payload,
            error_message: None,
            metadata: Metadata::new(),
        }
    }

    /// Create an error response
    pub fn error(request_id: u64, message: impl Into<String>) -> Self {
        Self {
            request_id,
            status: ResponseStatus::Error,
            payload: Vec::new(),
            error_message: Some(message.into()),
            metadata: Metadata::new(),
        }
    }

    /// Create a timeout response
    pub fn timeout(request_id: u64) -> Self {
        Self {
            request_id,
            status: ResponseStatus::Timeout,
            payload: Vec::new(),
            error_message: Some("Request timed out".to_string()),
            metadata: Metadata::new(),
        }
    }
}

/// Skill handler trait
///
/// Implement this trait to create a skill that can be registered
/// with a SkillProvider.
#[async_trait]
pub trait SkillHandler: Send + Sync {
    /// Handle an incoming skill request
    async fn handle(&self, request: SkillRequest) -> Result<SkillResponse>;

    /// Get the skill descriptor
    fn descriptor(&self) -> SkillDescriptor;
}

/// Streaming skill handler trait
///
/// Implement this trait for skills that produce streaming responses,
/// such as LLM token generation.
///
/// Note: Uses `?Send` because iceoryx2 types are not thread-safe.
#[async_trait(?Send)]
pub trait StreamingSkillHandler: Send + Sync {
    /// Handle an incoming skill request with streaming response
    ///
    /// Use the `sender` to send chunks of data as they become available.
    async fn handle_stream(&self, request: SkillRequest, sender: StreamSender) -> Result<()>;

    /// Get the skill descriptor
    fn descriptor(&self) -> SkillDescriptor;
}

/// Stream sender for sending streaming response chunks
///
/// Provided to `StreamingSkillHandler::handle_stream` to allow
/// sending response chunks incrementally.
///
/// Supports optional backpressure control via sliding window flow control.
/// When backpressure is enabled, the sender will wait for ACKs from the
/// consumer before sending more chunks if the window is full.
pub struct StreamSender {
    request_id: u64,
    publisher: LaicPublisher<IpcStreamChunk>,
    chunk_index: std::sync::atomic::AtomicU32,
    /// ACK subscriber for backpressure control (None if disabled)
    ack_subscriber: Option<LaicSubscriber<IpcStreamAck>>,
    /// Sliding window size (number of unacknowledged chunks allowed, dynamically adjusted)
    window_size: std::sync::atomic::AtomicU32,
    /// Last acknowledged chunk index
    last_acked_index: std::sync::atomic::AtomicI64,
    /// Timeout for waiting for ACK
    ack_timeout: Duration,
}

impl StreamSender {
    /// Default window size for backpressure control
    pub const DEFAULT_WINDOW_SIZE: u32 = 8;
    /// Default ACK timeout
    pub const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(5);

    /// Create a new stream sender without backpressure control
    fn new(request_id: u64, publisher: LaicPublisher<IpcStreamChunk>) -> Self {
        Self {
            request_id,
            publisher,
            chunk_index: std::sync::atomic::AtomicU32::new(0),
            ack_subscriber: None,
            window_size: std::sync::atomic::AtomicU32::new(0),
            last_acked_index: std::sync::atomic::AtomicI64::new(-1),
            ack_timeout: Self::DEFAULT_ACK_TIMEOUT,
        }
    }

    /// Create a new stream sender with backpressure control
    fn with_backpressure(
        request_id: u64,
        publisher: LaicPublisher<IpcStreamChunk>,
        ack_subscriber: LaicSubscriber<IpcStreamAck>,
        window_size: u32,
    ) -> Self {
        Self {
            request_id,
            publisher,
            chunk_index: std::sync::atomic::AtomicU32::new(0),
            ack_subscriber: Some(ack_subscriber),
            window_size: std::sync::atomic::AtomicU32::new(window_size),
            last_acked_index: std::sync::atomic::AtomicI64::new(-1),
            ack_timeout: Self::DEFAULT_ACK_TIMEOUT,
        }
    }

    /// Check if backpressure control is enabled
    pub fn has_backpressure(&self) -> bool {
        self.ack_subscriber.is_some()
            && self.window_size.load(std::sync::atomic::Ordering::Relaxed) > 0
    }

    /// Send a chunk of data
    ///
    /// If backpressure control is enabled, this method will wait for ACKs
    /// from the consumer when the sliding window is full.
    pub fn send(&self, data: &[u8]) -> Result<()> {
        if data.len() > MAX_CHUNK_PAYLOAD_SIZE {
            return Err(LaicError::Contract(
                laic_core::ContractError::InputValidation(format!(
                    "Chunk size {} exceeds maximum {}",
                    data.len(),
                    MAX_CHUNK_PAYLOAD_SIZE
                )),
            ));
        }

        // Wait for window space if backpressure is enabled
        if self.has_backpressure() {
            self.wait_for_window_space()?;
        }

        let index = self
            .chunk_index
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let chunk = IpcStreamChunk::new(self.request_id, index, data, false).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::InputValidation(
                "Failed to create stream chunk".to_string(),
            ))
        })?;

        self.publisher.publish(chunk)?;

        // Process any pending ACKs
        if self.has_backpressure() {
            self.process_pending_acks();
        }

        Ok(())
    }

    /// Wait for window space to become available
    fn wait_for_window_space(&self) -> Result<()> {
        let start = std::time::Instant::now();
        let poll_interval = Duration::from_micros(100);

        loop {
            let current_index = self.chunk_index.load(std::sync::atomic::Ordering::SeqCst);
            let last_acked = self
                .last_acked_index
                .load(std::sync::atomic::Ordering::SeqCst);
            let ws = self.window_size.load(std::sync::atomic::Ordering::Relaxed);

            // Calculate unacknowledged chunks
            // last_acked starts at -1, so first chunk (index 0) has 1 unacked
            let unacked = current_index as i64 - last_acked;

            if unacked < ws as i64 {
                return Ok(());
            }

            // Window is full, wait for ACK
            if start.elapsed() >= self.ack_timeout {
                return Err(LaicError::Timeout(self.ack_timeout));
            }

            // Try to receive ACK
            self.process_pending_acks();

            std::thread::sleep(poll_interval);
        }
    }

    /// Process any pending ACKs from the consumer
    fn process_pending_acks(&self) {
        if let Some(ref ack_sub) = self.ack_subscriber {
            while let Ok(Some(sample)) = ack_sub.try_receive() {
                let ack = sample.payload();
                if ack.header.request_id == self.request_id && ack.is_valid() {
                    let acked_index = ack.acked_chunk_index as i64;
                    // Update last_acked_index if this ACK is newer
                    self.last_acked_index
                        .fetch_max(acked_index, std::sync::atomic::Ordering::SeqCst);

                    // Dynamically adjust window size from consumer's buffer_capacity
                    if ack.buffer_capacity > 0 {
                        self.window_size
                            .store(ack.buffer_capacity, std::sync::atomic::Ordering::Relaxed);
                    }

                    trace!(
                        request_id = %self.request_id,
                        acked_index = %acked_index,
                        buffer_capacity = %ack.buffer_capacity,
                        "Received ACK"
                    );
                }
            }
        }
    }

    /// Send the final chunk and close the stream
    pub fn finish(&self, data: &[u8]) -> Result<()> {
        if data.len() > MAX_CHUNK_PAYLOAD_SIZE {
            return Err(LaicError::Contract(
                laic_core::ContractError::InputValidation(format!(
                    "Final chunk size {} exceeds maximum {}",
                    data.len(),
                    MAX_CHUNK_PAYLOAD_SIZE
                )),
            ));
        }

        let index = self
            .chunk_index
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let chunk = IpcStreamChunk::new(self.request_id, index, data, true).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::InputValidation(
                "Failed to create final stream chunk".to_string(),
            ))
        })?;

        self.publisher.publish(chunk)?;
        Ok(())
    }

    /// Close the stream without sending additional data
    pub fn close(&self) -> Result<()> {
        self.finish(&[])
    }

    /// Cancel the stream
    ///
    /// Sends a cancel signal to the consumer, indicating that the provider
    /// wishes to abort the stream.
    pub fn cancel(&self) -> Result<()> {
        let chunk = IpcStreamChunk::new_cancel(self.request_id);
        self.publisher.publish(chunk)?;
        Ok(())
    }

    /// Get the current chunk index
    pub fn chunk_count(&self) -> u32 {
        self.chunk_index.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Reverse stream receiver for provider-side reception of consumer-to-provider data
///
/// Used in bidirectional streaming to receive chunks sent by the consumer
/// via the `{provider}-stream-reverse` channel. Detects cancel signals
/// from the consumer.
pub struct ReverseStreamReceiver {
    /// Request ID for correlation
    request_id: u64,
    /// Subscriber for receiving reverse stream chunks
    subscriber: LaicSubscriber<IpcStreamChunk>,
    /// Timeout for receiving chunks
    timeout: Duration,
    /// Whether the reverse stream has ended
    finished: bool,
    /// Whether the stream was cancelled by the consumer
    cancelled: bool,
}

impl ReverseStreamReceiver {
    /// Receive the next reverse chunk from the consumer
    ///
    /// Returns `Ok(Some(data))` for each chunk, `Ok(None)` when stream ends,
    /// or an error if cancelled or timed out.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>> {
        if self.finished || self.cancelled {
            return Ok(None);
        }

        let poll_interval = Duration::from_micros(100);
        let start = std::time::Instant::now();

        loop {
            match self.subscriber.try_receive() {
                Ok(Some(sample)) => {
                    let chunk = sample.payload();

                    // Check if this chunk matches our request
                    if chunk.header.request_id == self.request_id {
                        // Check for cancel signal
                        if chunk.is_cancel() {
                            self.cancelled = true;
                            return Err(LaicError::Contract(
                                laic_core::ContractError::InputValidation(
                                    "Stream cancelled by consumer".to_string(),
                                ),
                            ));
                        }

                        if !chunk.is_valid_reverse() {
                            return Err(LaicError::Contract(
                                laic_core::ContractError::InputValidation(
                                    "Invalid reverse stream chunk".to_string(),
                                ),
                            ));
                        }

                        let data = chunk.payload_slice().to_vec();

                        if chunk.is_final() {
                            self.finished = true;
                        }

                        return Ok(Some(data));
                    }
                }
                Ok(None) => {
                    if start.elapsed() >= self.timeout {
                        return Err(LaicError::Timeout(self.timeout));
                    }
                    tokio::time::sleep(poll_interval).await;
                }
                Err(e) => {
                    return Err(e);
                }
            }
        }
    }

    /// Check if the reverse stream has finished
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Check if the stream was cancelled by the consumer
    pub fn is_cancelled(&self) -> bool {
        self.cancelled
    }

    /// Get the request ID
    pub fn request_id(&self) -> u64 {
        self.request_id
    }
}

/// Bidirectional streaming skill handler trait
///
/// Implement this trait for skills that support full-duplex streaming,
/// where both provider and consumer can send data simultaneously.
///
/// Note: Uses `?Send` because iceoryx2 types are not thread-safe.
#[async_trait(?Send)]
pub trait BidiStreamingSkillHandler: Send + Sync {
    /// Handle a bidirectional streaming request
    ///
    /// Use the `sender` to send forward chunks to the consumer and
    /// `receiver` to receive reverse chunks from the consumer.
    async fn handle_bidi_stream(
        &self,
        request: SkillRequest,
        sender: StreamSender,
        receiver: ReverseStreamReceiver,
    ) -> Result<()>;

    /// Get the skill descriptor
    fn descriptor(&self) -> SkillDescriptor;
}

/// Skill provider for hosting skills
///
/// The provider manages skill registration and handles incoming
/// requests by routing them to the appropriate skill handler.
pub struct SkillProvider {
    /// Configuration
    config: LaicConfig,
    /// Transport node
    node: LaicNode,
    /// Registered skill handlers
    skills: Arc<RwLock<HashMap<String, Arc<dyn SkillHandler>>>>,
    /// Registered streaming skill handlers
    streaming_skills: Arc<RwLock<HashMap<String, Arc<dyn StreamingSkillHandler>>>>,
    /// Registered bidirectional streaming skill handlers
    bidi_streaming_skills: Arc<RwLock<HashMap<String, Arc<dyn BidiStreamingSkillHandler>>>>,
    /// Shutdown flag
    shutdown: Arc<RwLock<bool>>,
    /// Request subscriber (receives incoming requests)
    request_subscriber: Option<LaicSubscriber<IpcRequest<DEFAULT_PAYLOAD_SIZE>>>,
    /// Response publisher (sends responses back)
    response_publisher: Option<LaicPublisher<IpcResponse<DEFAULT_PAYLOAD_SIZE>>>,
    /// Capabilities publisher (for handshake)
    capabilities_publisher: Option<LaicPublisher<IpcCapabilities>>,
    /// Local capabilities for this provider
    capabilities: Capabilities,
    /// Blob pool for large payload transfer
    blob_pool: Option<BlobPool>,
    /// Blob request subscriber (receives blob-based requests)
    blob_request_subscriber: Option<LaicSubscriber<IpcBlobRequest>>,
    /// Blob response publisher (sends blob-based responses)
    blob_response_publisher: Option<LaicPublisher<IpcBlobResponse>>,
    /// Enable backpressure control for streaming
    enable_backpressure: bool,
}

impl SkillProvider {
    /// Create a new skill provider with the given name
    #[instrument(level = "debug", skip_all)]
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        let config = LaicConfig::new(&name);
        let node = LaicNode::builder().name(&name).build()?;

        // Create request service name (consumers publish to this)
        let request_service = ServiceName::for_skill(&format!("{}-requests", name))?;
        let response_service = ServiceName::for_skill(&format!("{}-responses", name))?;
        let caps_service = ServiceName::for_skill(&format!("{}-caps", name))?;
        // P1: Subscribe to consumer capabilities for bidirectional negotiation
        let consumer_caps_service = ServiceName::for_skill(&format!("{}-consumer-caps", name))?;

        // Create subscriber for incoming requests
        let request_subscriber = LaicSubscriber::new(&node, request_service)?;
        // Create publisher for outgoing responses
        let response_publisher = LaicPublisher::new(&node, response_service)?;
        // Create publisher for capabilities (handshake)
        let capabilities_publisher = LaicPublisher::new(&node, caps_service)?;
        // P1: Create subscriber for consumer capabilities (bidirectional negotiation)
        let _consumer_caps_subscriber: LaicSubscriber<IpcCapabilities> =
            LaicSubscriber::new(&node, consumer_caps_service)?;

        let capabilities = config.capabilities();

        // Initialize blob pool and blob request/response handlers if blob support is enabled
        let (blob_pool, blob_request_subscriber, blob_response_publisher) = if capabilities
            .supports_blob()
        {
            let pool_config = BlobPoolConfig {
                max_blob: capabilities.max_blob as usize,
                ..Default::default()
            };
            let pool = BlobPool::new(&node, pool_config)?;

            // Create blob request/response services
            let blob_req_service = ServiceName::for_skill(&format!("{}-blob-requests", name))?;
            let blob_resp_service = ServiceName::for_skill(&format!("{}-blob-responses", name))?;

            let blob_req_sub = LaicSubscriber::new(&node, blob_req_service)?;
            let blob_resp_pub = LaicPublisher::new(&node, blob_resp_service)?;

            (Some(pool), Some(blob_req_sub), Some(blob_resp_pub))
        } else {
            (None, None, None)
        };

        info!(name = %config.node_name, blob_support = blob_pool.is_some(), "Created skill provider with transport");

        Ok(Self {
            config,
            node,
            skills: Arc::new(RwLock::new(HashMap::new())),
            streaming_skills: Arc::new(RwLock::new(HashMap::new())),
            bidi_streaming_skills: Arc::new(RwLock::new(HashMap::new())),
            shutdown: Arc::new(RwLock::new(false)),
            request_subscriber: Some(request_subscriber),
            response_publisher: Some(response_publisher),
            capabilities_publisher: Some(capabilities_publisher),
            capabilities,
            blob_pool,
            blob_request_subscriber,
            blob_response_publisher,
            enable_backpressure: false,
        })
    }

    /// Create a new skill provider with custom configuration
    #[instrument(level = "debug", skip_all, fields(name = %config.node_name))]
    pub fn with_config(config: LaicConfig) -> Result<Self> {
        let node = LaicNode::builder().name(&config.node_name).build()?;

        // Create request service name (consumers publish to this)
        let request_service = ServiceName::for_skill(&format!("{}-requests", config.node_name))?;
        let response_service = ServiceName::for_skill(&format!("{}-responses", config.node_name))?;
        let caps_service = ServiceName::for_skill(&format!("{}-caps", config.node_name))?;
        // P1: Subscribe to consumer capabilities for bidirectional negotiation
        let consumer_caps_service =
            ServiceName::for_skill(&format!("{}-consumer-caps", config.node_name))?;

        // Create subscriber for incoming requests
        let request_subscriber = LaicSubscriber::new(&node, request_service)?;
        // Create publisher for outgoing responses
        let response_publisher = LaicPublisher::new(&node, response_service)?;
        // Create publisher for capabilities (handshake)
        let capabilities_publisher = LaicPublisher::new(&node, caps_service)?;
        // P1: Create subscriber for consumer capabilities (bidirectional negotiation)
        let _consumer_caps_subscriber: LaicSubscriber<IpcCapabilities> =
            LaicSubscriber::new(&node, consumer_caps_service)?;

        // Get capabilities from config
        let capabilities = config.capabilities();

        // Initialize blob pool and blob request/response handlers if blob support is enabled
        let (blob_pool, blob_request_subscriber, blob_response_publisher) =
            if capabilities.supports_blob() {
                let pool_config = BlobPoolConfig {
                    max_blob: capabilities.max_blob as usize,
                    ..Default::default()
                };
                let pool = BlobPool::new(&node, pool_config)?;

                // Create blob request/response services
                let blob_req_service =
                    ServiceName::for_skill(&format!("{}-blob-requests", config.node_name))?;
                let blob_resp_service =
                    ServiceName::for_skill(&format!("{}-blob-responses", config.node_name))?;

                let blob_req_sub = LaicSubscriber::new(&node, blob_req_service)?;
                let blob_resp_pub = LaicPublisher::new(&node, blob_resp_service)?;

                (Some(pool), Some(blob_req_sub), Some(blob_resp_pub))
            } else {
                (None, None, None)
            };

        info!(name = %config.node_name, blob_support = blob_pool.is_some(), "Created skill provider with config and transport");

        Ok(Self {
            config,
            node,
            skills: Arc::new(RwLock::new(HashMap::new())),
            streaming_skills: Arc::new(RwLock::new(HashMap::new())),
            bidi_streaming_skills: Arc::new(RwLock::new(HashMap::new())),
            shutdown: Arc::new(RwLock::new(false)),
            request_subscriber: Some(request_subscriber),
            response_publisher: Some(response_publisher),
            capabilities_publisher: Some(capabilities_publisher),
            capabilities,
            blob_pool,
            blob_request_subscriber,
            blob_response_publisher,
            enable_backpressure: false,
        })
    }

    /// Register a skill handler
    #[instrument(level = "debug", skip(self, handler), fields(skill_id))]
    pub async fn register<H: SkillHandler + 'static>(&self, handler: H) -> Result<()> {
        let descriptor = handler.descriptor();
        let skill_id = descriptor.id.clone();
        tracing::Span::current().record("skill_id", &skill_id);

        let mut skills = self.skills.write().await;

        if skills.contains_key(&skill_id) {
            return Err(LaicError::Contract(
                laic_core::ContractError::SkillAlreadyRegistered(skill_id),
            ));
        }

        skills.insert(skill_id.clone(), Arc::new(handler));
        info!(skill_id = %skill_id, name = %descriptor.name, version = %descriptor.version, "Registered skill");

        Ok(())
    }

    /// Register a typed skill handler with compile-time contract verification.
    ///
    /// This is a convenience wrapper around [`register`](Self::register) that
    /// accepts a [`TypedSkillHandler`] and automatically bridges it to the
    /// raw [`SkillHandler`] interface via Arrow IPC serialization.
    ///
    /// # Example
    ///
    /// ```ignore
    /// provider.register_typed(EchoContract, MyEchoHandler).await?;
    /// ```
    pub async fn register_typed<C, H>(&self, contract: C, handler: H) -> Result<()>
    where
        C: SkillContract + 'static,
        H: TypedSkillHandler<C> + 'static,
    {
        let adapter = TypedHandlerAdapter::new(contract, handler);
        self.register(adapter).await
    }

    /// Register a closure as a typed skill handler.
    ///
    /// This is the most concise way to register a skill handler. The
    /// closure receives typed input and context, and returns typed output.
    ///
    /// # Example
    ///
    /// ```ignore
    /// provider.register_fn(EchoContract, |input: EchoInput, _ctx| async move {
    ///     Ok(EchoOutput { text: input.text })
    /// }).await?;
    /// ```
    pub async fn register_fn<C, F, Fut>(&self, contract: C, f: F) -> Result<()>
    where
        C: SkillContract + 'static,
        F: Fn(<C as SkillContract>::Input, RequestContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<<C as SkillContract>::Output>> + Send + 'static,
    {
        let handler = FnTypedHandler::new(f);
        self.register_typed(contract, handler).await
    }

    /// Register a streaming skill handler
    #[instrument(level = "debug", skip(self, handler), fields(skill_id))]
    pub async fn register_streaming<H: StreamingSkillHandler + 'static>(
        &self,
        handler: H,
    ) -> Result<()> {
        let descriptor = handler.descriptor();
        let skill_id = descriptor.id.clone();
        tracing::Span::current().record("skill_id", &skill_id);

        let mut streaming_skills = self.streaming_skills.write().await;

        if streaming_skills.contains_key(&skill_id) {
            return Err(LaicError::Contract(
                laic_core::ContractError::SkillAlreadyRegistered(skill_id),
            ));
        }

        streaming_skills.insert(skill_id.clone(), Arc::new(handler));
        info!(
            skill_id = %skill_id,
            name = %descriptor.name,
            version = %descriptor.version,
            "Registered streaming skill"
        );

        Ok(())
    }

    /// Register a bidirectional streaming skill handler
    #[instrument(level = "debug", skip(self, handler), fields(skill_id))]
    pub async fn register_bidi_streaming<H: BidiStreamingSkillHandler + 'static>(
        &self,
        handler: H,
    ) -> Result<()> {
        let descriptor = handler.descriptor();
        let skill_id = descriptor.id.clone();
        tracing::Span::current().record("skill_id", &skill_id);

        let mut bidi_streaming_skills = self.bidi_streaming_skills.write().await;

        if bidi_streaming_skills.contains_key(&skill_id) {
            return Err(LaicError::Contract(
                laic_core::ContractError::SkillAlreadyRegistered(skill_id),
            ));
        }

        bidi_streaming_skills.insert(skill_id.clone(), Arc::new(handler));
        info!(
            skill_id = %skill_id,
            name = %descriptor.name,
            version = %descriptor.version,
            "Registered bidirectional streaming skill"
        );

        Ok(())
    }

    /// Unregister a skill handler
    #[instrument(level = "debug", skip(self))]
    pub async fn unregister(&self, skill_id: &str) -> Result<()> {
        let mut skills = self.skills.write().await;

        if skills.remove(skill_id).is_some() {
            info!(skill_id = %skill_id, "Unregistered skill");
            Ok(())
        } else {
            Err(LaicError::Contract(
                laic_core::ContractError::SkillNotFound(skill_id.to_string()),
            ))
        }
    }

    /// List all registered skills
    pub async fn list_skills(&self) -> Vec<SkillDescriptor> {
        let skills = self.skills.read().await;
        skills.values().map(|h| h.descriptor()).collect()
    }

    /// Get the configuration
    pub fn config(&self) -> &LaicConfig {
        &self.config
    }

    /// Get the underlying node
    pub fn node(&self) -> &LaicNode {
        &self.node
    }

    /// Enable or disable backpressure control for streaming
    ///
    /// When enabled, streaming handlers will use sliding window flow control
    /// to prevent overwhelming slow consumers.
    pub fn set_backpressure(&mut self, enable: bool) {
        self.enable_backpressure = enable;
    }

    /// Check if backpressure control is enabled
    pub fn has_backpressure(&self) -> bool {
        self.enable_backpressure
    }

    /// Run the provider event loop
    ///
    /// This method blocks until shutdown is requested.
    #[instrument(level = "info", skip(self), fields(name = %self.config.node_name))]
    pub async fn run(&self) -> Result<()> {
        info!("Starting skill provider");

        // Publish capabilities for handshake (initial)
        if let Some(caps_pub) = &self.capabilities_publisher {
            let ipc_caps = IpcCapabilities::new(self.capabilities);
            caps_pub.publish(ipc_caps)?;
            debug!(
                supports_blob = self.capabilities.supports_blob(),
                max_blob = self.capabilities.max_blob,
                "Published capabilities"
            );
        }

        let subscriber = self.request_subscriber.as_ref();
        let publisher = self.response_publisher.as_ref();

        // Eagerly create -stream marker service for discoverability.
        // Discovery checks for this service to set has_streaming capability.
        // Must check both unidirectional and bidirectional streaming skills.
        let has_streaming = !self.streaming_skills.read().await.is_empty();
        let has_bidi = !self.bidi_streaming_skills.read().await.is_empty();
        let _stream_marker = if has_streaming || has_bidi {
            let stream_service =
                ServiceName::for_skill(&format!("{}-stream", self.config.node_name))?;
            let marker = LaicPublisher::<IpcStreamChunk>::new(&self.node, stream_service)?;
            info!("Created -stream marker service for discovery");
            Some(marker)
        } else {
            None
        };

        // Create per-skill registry markers for transparent routing (P11).
        // Gateway scans laic/registry/{provider}/{skill} to build skill→provider map.
        let mut registered_skills: HashSet<String> = HashSet::new();
        {
            let skills = self.skills.read().await;
            for skill_id in skills.keys() {
                registered_skills.insert(skill_id.clone());
            }
        }
        {
            let streaming = self.streaming_skills.read().await;
            for skill_id in streaming.keys() {
                registered_skills.insert(skill_id.clone());
            }
        }
        {
            let bidi = self.bidi_streaming_skills.read().await;
            for skill_id in bidi.keys() {
                registered_skills.insert(skill_id.clone());
            }
        }
        let mut _registry_markers: Vec<LaicPublisher<u8>> = Vec::new();
        for skill_id in &registered_skills {
            let svc = ServiceName::for_registry(&self.config.node_name, skill_id)?;
            _registry_markers.push(LaicPublisher::<u8>::new(&self.node, svc)?);
        }
        info!(
            count = _registry_markers.len(),
            "Created per-skill registry markers"
        );

        // Track last capabilities publish time for periodic re-publish
        // Use 200ms interval so Consumer (500ms timeout) can receive 2-3 times
        let mut last_caps_publish = std::time::Instant::now();
        let caps_publish_interval = std::time::Duration::from_millis(200);

        loop {
            if *self.shutdown.read().await {
                info!("Shutdown requested, stopping provider");
                break;
            }

            // Periodically re-publish capabilities for late-joining consumers
            // NOTE: This runs in main loop - if handler blocks, caps won't re-publish.
            // TODO(P1): Move to independent tokio::spawn task for true decoupling.
            if last_caps_publish.elapsed() >= caps_publish_interval {
                if let Some(caps_pub) = &self.capabilities_publisher {
                    // Create fresh IpcCapabilities each time for updated timestamp
                    let fresh_caps = IpcCapabilities::new(self.capabilities);
                    if let Err(e) = caps_pub.publish(fresh_caps) {
                        warn!(error = %e, "Failed to re-publish capabilities");
                    } else {
                        trace!("Re-published capabilities");
                    }
                }
                last_caps_publish = std::time::Instant::now();
            }

            // Track whether we processed any message this iteration
            let mut processed_message = false;

            // Try to receive inline requests from the transport layer
            if let Some(sub) = subscriber {
                match sub.try_receive() {
                    Ok(Some(sample)) => {
                        processed_message = true;
                        let ipc_request = sample.payload();

                        // Validate the request
                        if !ipc_request.is_valid() {
                            warn!("Received invalid IPC request, skipping");
                            continue;
                        }

                        // Convert to SkillRequest
                        let request = ipc_request.to_skill_request();
                        let request_id = request.request_id;
                        let skill_id = request.skill_id.clone();

                        trace!(request_id = %request_id, skill_id = %skill_id, "Received request");

                        // Check if this is a bidirectional streaming request
                        let is_bidi = request.metadata.get("laic.bidi").is_some() && {
                            let bidi_skills = self.bidi_streaming_skills.read().await;
                            bidi_skills.contains_key(&skill_id)
                        };

                        // Check if this is a (unidirectional) streaming skill request
                        let is_streaming = !is_bidi && {
                            let streaming_skills = self.streaming_skills.read().await;
                            streaming_skills.contains_key(&skill_id)
                        };

                        if is_bidi {
                            // Dispatch to bidirectional streaming handler
                            let result = self.dispatch_bidi_streaming(request).await;
                            if let Err(e) = result {
                                error!(request_id = %request_id, error = %e, "Bidi streaming handler error");
                            }
                        } else if is_streaming {
                            // Dispatch to streaming handler (with or without backpressure)
                            let result = if self.enable_backpressure {
                                self.dispatch_streaming_with_backpressure(request).await
                            } else {
                                self.dispatch_streaming(request).await
                            };
                            if let Err(e) = result {
                                error!(request_id = %request_id, error = %e, "Streaming handler error");
                            }
                            // Streaming handlers send their own responses via StreamSender
                        } else {
                            // Dispatch to regular handler
                            let response = match self.dispatch(request).await {
                                Ok(resp) => resp,
                                Err(e) => {
                                    error!(request_id = %request_id, error = %e, "Handler error");
                                    SkillResponse::error(request_id, e.to_string())
                                }
                            };

                            // Send response back
                            if let Some(pub_) = publisher {
                                if let Some(ipc_response) =
                                    IpcResponse::from_skill_response(&response)
                                {
                                    if let Err(e) = pub_.publish(ipc_response) {
                                        error!(request_id = %request_id, error = %e, "Failed to send response");
                                    } else {
                                        trace!(request_id = %request_id, "Response sent");
                                    }
                                } else {
                                    error!(request_id = %request_id, "Failed to create IPC response (payload too large)");
                                }
                            }
                        }
                    }
                    Ok(None) => {
                        // No inline message available
                    }
                    Err(e) => {
                        error!(error = %e, "Error receiving request");
                    }
                }
            }

            // Try to receive blob requests (if blob support is enabled)
            if let Some(blob_sub) = &self.blob_request_subscriber {
                match blob_sub.try_receive() {
                    Ok(Some(sample)) => {
                        processed_message = true;
                        let ipc_blob_request = sample.payload();

                        // Validate the request
                        if !ipc_blob_request.is_valid() {
                            warn!("Received invalid blob request, skipping");
                            continue;
                        }

                        let request_id = ipc_blob_request.header.request_id;
                        let skill_id = ipc_blob_request.skill_id_str().to_string();
                        let blob_ref = ipc_blob_request.blob_ref;

                        trace!(
                            request_id = %request_id,
                            skill_id = %skill_id,
                            blob_size = blob_ref.size,
                            "Received blob request"
                        );

                        // Read payload from blob
                        let payload = match self.read_blob_payload(blob_ref).await {
                            Ok(data) => data,
                            Err(e) => {
                                error!(request_id = %request_id, error = %e, "Failed to read blob payload");
                                // Send error response
                                if let Some(blob_pub) = &self.blob_response_publisher {
                                    let error_resp =
                                        IpcBlobResponse::error(request_id, &e.to_string());
                                    let _ = blob_pub.publish(error_resp);
                                }
                                continue;
                            }
                        };

                        // Create SkillRequest from blob data
                        let request = SkillRequest {
                            request_id,
                            skill_id: skill_id.clone(),
                            payload,
                            timestamp_ns: ipc_blob_request.header.timestamp_ns,
                            metadata: Metadata::new(),
                        };

                        // Dispatch to handler
                        let response = match self.dispatch(request).await {
                            Ok(resp) => resp,
                            Err(e) => {
                                error!(request_id = %request_id, error = %e, "Handler error");
                                SkillResponse::error(request_id, e.to_string())
                            }
                        };

                        // Send blob response back
                        self.send_blob_response(request_id, response).await;
                    }
                    Ok(None) => {
                        // No blob message available
                    }
                    Err(e) => {
                        error!(error = %e, "Error receiving blob request");
                    }
                }
            }

            // Only yield if no messages were processed this iteration
            if !processed_message {
                tokio::time::sleep(tokio::time::Duration::from_micros(100)).await;
            }
        }

        Ok(())
    }

    /// Run the provider until the shutdown signal is received
    #[instrument(level = "info", skip(self, shutdown), fields(name = %self.config.node_name))]
    pub async fn run_until_shutdown<F>(&self, shutdown: F) -> Result<()>
    where
        F: Future<Output = ()> + Send,
    {
        info!("Starting skill provider with shutdown signal");

        tokio::select! {
            result = self.run() => result,
            _ = shutdown => {
                info!("Shutdown signal received");
                *self.shutdown.write().await = true;
                Ok(())
            }
        }
    }

    /// Request shutdown of the provider
    pub async fn shutdown(&self) {
        *self.shutdown.write().await = true;
        info!("Shutdown requested");
    }

    /// Dispatch a request to the appropriate skill handler
    #[instrument(level = "debug", skip(self, request), fields(skill_id = %request.skill_id, request_id = %request.request_id))]
    pub async fn dispatch(&self, request: SkillRequest) -> Result<SkillResponse> {
        let skills = self.skills.read().await;

        let handler = skills.get(&request.skill_id).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::SkillNotFound(
                request.skill_id.clone(),
            ))
        })?;

        debug!(skill_id = %request.skill_id, "Dispatching request to handler");
        let response = handler.handle(request).await?;
        debug!(skill_id = %response.request_id, status = ?response.status, "Handler returned response");

        Ok(response)
    }

    /// Dispatch a streaming request to the appropriate streaming skill handler
    #[instrument(level = "debug", skip(self, request), fields(skill_id = %request.skill_id, request_id = %request.request_id))]
    pub async fn dispatch_streaming(&self, request: SkillRequest) -> Result<()> {
        let streaming_skills = self.streaming_skills.read().await;

        let handler = streaming_skills.get(&request.skill_id).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::SkillNotFound(
                request.skill_id.clone(),
            ))
        })?;

        // Create stream publisher for this request
        let stream_service = ServiceName::for_skill(&format!("{}-stream", self.config.node_name))?;
        let stream_publisher: LaicPublisher<IpcStreamChunk> =
            LaicPublisher::new(&self.node, stream_service)?;

        // Small delay to allow subscriber to connect (late-joiner issue)
        tokio::time::sleep(Duration::from_millis(50)).await;

        let sender = StreamSender::new(request.request_id, stream_publisher);

        let skill_id = request.skill_id.clone();
        debug!(skill_id = %skill_id, "Dispatching streaming request to handler");
        handler.handle_stream(request, sender).await?;
        debug!(skill_id = %skill_id, "Streaming handler completed");

        Ok(())
    }

    /// Dispatch a streaming request with backpressure control
    ///
    /// This method creates a StreamSender with backpressure enabled,
    /// allowing the provider to wait for ACKs from the consumer when
    /// the sliding window is full.
    #[instrument(level = "debug", skip(self, request), fields(skill_id = %request.skill_id, request_id = %request.request_id))]
    pub async fn dispatch_streaming_with_backpressure(&self, request: SkillRequest) -> Result<()> {
        let streaming_skills = self.streaming_skills.read().await;

        let handler = streaming_skills.get(&request.skill_id).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::SkillNotFound(
                request.skill_id.clone(),
            ))
        })?;

        // Create stream publisher for this request
        let stream_service = ServiceName::for_skill(&format!("{}-stream", self.config.node_name))?;
        let stream_publisher: LaicPublisher<IpcStreamChunk> =
            LaicPublisher::new(&self.node, stream_service)?;

        // Create ACK subscriber for backpressure control
        let ack_service = ServiceName::for_skill(&format!("{}-stream-ack", self.config.node_name))?;
        let ack_subscriber: LaicSubscriber<IpcStreamAck> =
            LaicSubscriber::new(&self.node, ack_service)?;

        // Small delay to allow subscriber to connect (late-joiner issue)
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Use negotiated stream_credit_window if available, otherwise default
        let window_size = if self.capabilities.stream_credit_window > 0 {
            self.capabilities.stream_credit_window as u32
        } else {
            StreamSender::DEFAULT_WINDOW_SIZE
        };

        let sender = StreamSender::with_backpressure(
            request.request_id,
            stream_publisher,
            ack_subscriber,
            window_size,
        );

        let skill_id = request.skill_id.clone();
        debug!(skill_id = %skill_id, "Dispatching streaming request with backpressure");
        handler.handle_stream(request, sender).await?;
        debug!(skill_id = %skill_id, "Streaming handler with backpressure completed");

        Ok(())
    }

    /// Dispatch a bidirectional streaming request
    ///
    /// Creates both a forward stream publisher (provider->consumer) and a
    /// reverse stream subscriber (consumer->provider), then passes both
    /// to the `BidiStreamingSkillHandler`.
    #[instrument(level = "debug", skip(self, request), fields(skill_id = %request.skill_id, request_id = %request.request_id))]
    pub async fn dispatch_bidi_streaming(&self, request: SkillRequest) -> Result<()> {
        let bidi_skills = self.bidi_streaming_skills.read().await;

        let handler = bidi_skills.get(&request.skill_id).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::SkillNotFound(
                request.skill_id.clone(),
            ))
        })?;

        // Create forward stream publisher (provider -> consumer)
        let stream_service = ServiceName::for_skill(&format!("{}-stream", self.config.node_name))?;
        let stream_publisher: LaicPublisher<IpcStreamChunk> =
            LaicPublisher::new(&self.node, stream_service)?;

        // Create reverse stream subscriber (consumer -> provider)
        let reverse_service =
            ServiceName::for_skill(&format!("{}-stream-reverse", self.config.node_name))?;
        let reverse_subscriber: LaicSubscriber<IpcStreamChunk> =
            LaicSubscriber::new(&self.node, reverse_service)?;

        // Small delay to allow subscriber/publisher to connect (late-joiner issue)
        tokio::time::sleep(Duration::from_millis(50)).await;

        let sender = StreamSender::new(request.request_id, stream_publisher);
        let receiver = ReverseStreamReceiver {
            request_id: request.request_id,
            subscriber: reverse_subscriber,
            timeout: Duration::from_millis(self.config.default_timeout_ms),
            finished: false,
            cancelled: false,
        };

        let skill_id = request.skill_id.clone();
        debug!(skill_id = %skill_id, "Dispatching bidirectional streaming request");
        handler
            .handle_bidi_stream(request, sender, receiver)
            .await?;
        debug!(skill_id = %skill_id, "Bidirectional streaming handler completed");

        Ok(())
    }

    /// Read payload from a blob reference
    async fn read_blob_payload(&self, blob_ref: BlobRef) -> Result<Vec<u8>> {
        let blob_pool = self.blob_pool.as_ref().ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::InputValidation(
                "Blob pool not available".to_string(),
            ))
        })?;

        // Create blob subscriber to read the payload
        let blob_subscriber = SliceBlobSubscriber::new(&self.node, blob_pool, blob_ref)?;

        // Receive the blob data with timeout
        let payload = blob_subscriber
            .receive_blocking(Duration::from_secs(5))?
            .ok_or_else(|| {
                LaicError::Contract(laic_core::ContractError::InputValidation(
                    "Failed to receive blob payload".to_string(),
                ))
            })?;

        debug!(
            blob_size = blob_ref.size,
            received_size = payload.len(),
            "Read blob payload"
        );

        Ok(payload)
    }

    /// Send a blob response back to the consumer
    async fn send_blob_response(&self, request_id: u64, response: SkillResponse) {
        let blob_pub = match &self.blob_response_publisher {
            Some(pub_) => pub_,
            None => {
                error!(request_id = %request_id, "No blob response publisher available");
                return;
            }
        };

        // For error responses, we don't need to create a blob
        if response.status != ResponseStatus::Success {
            let error_msg = response.error_message.as_deref().unwrap_or("Unknown error");
            let ipc_response = IpcBlobResponse::error(request_id, error_msg);
            if let Err(e) = blob_pub.publish(ipc_response) {
                error!(request_id = %request_id, error = %e, "Failed to send blob error response");
            }
            return;
        }

        // For success responses, check if we need to use blob for the response payload
        let payload_size = response.payload.len();

        if payload_size <= DEFAULT_PAYLOAD_SIZE {
            // Response fits in inline message, but we're on blob channel
            // Send a blob response with null blob_ref (consumer will handle inline)
            // Actually, for simplicity, we'll still use blob for consistency
            // This ensures the consumer always reads from blob channel
        }

        // Create blob for response payload
        let blob_pool = match &self.blob_pool {
            Some(pool) => pool,
            None => {
                error!(request_id = %request_id, "No blob pool available for response");
                let ipc_response = IpcBlobResponse::error(request_id, "No blob pool available");
                let _ = blob_pub.publish(ipc_response);
                return;
            }
        };

        // Create blob reference for response
        let blob_ref = blob_pool.create_blob_ref(payload_size as u32);

        // Publish response payload to blob
        // P1: Use slice-based blob publisher for dynamic size support
        let blob_publisher = match SliceBlobPublisher::new(
            &self.node,
            blob_pool,
            blob_ref,
            self.capabilities.max_blob as usize,
        ) {
            Ok(pub_) => pub_,
            Err(e) => {
                error!(request_id = %request_id, error = %e, "Failed to create blob publisher for response");
                let ipc_response =
                    IpcBlobResponse::error(request_id, "Failed to create blob publisher");
                let _ = blob_pub.publish(ipc_response);
                return;
            }
        };

        let blob_ref = match blob_publisher.publish(&response.payload) {
            Ok(ref_) => ref_,
            Err(e) => {
                error!(request_id = %request_id, error = %e, "Failed to publish response blob");
                let ipc_response =
                    IpcBlobResponse::error(request_id, "Failed to publish response blob");
                let _ = blob_pub.publish(ipc_response);
                return;
            }
        };

        // Send blob response IPC message
        let ipc_response = IpcBlobResponse::success(request_id, blob_ref);
        if let Err(e) = blob_pub.publish(ipc_response) {
            error!(request_id = %request_id, error = %e, "Failed to send blob response");
            return;
        }

        // Continue publishing blob data for late-joining subscribers
        // Consumer will create BlobSubscriber after receiving IPC response
        let payload = &response.payload;
        for _ in 0..50 {
            // Publish for ~500ms (50 * 10ms)
            let _ = blob_publisher.publish(payload);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        trace!(request_id = %request_id, blob_size = payload_size, "Blob response sent");
    }
}

impl std::fmt::Debug for SkillProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SkillProvider")
            .field("config", &self.config)
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_skill_response_success() {
        let response = SkillResponse::success(123, vec![1, 2, 3]);
        assert_eq!(response.request_id, 123);
        assert_eq!(response.status, ResponseStatus::Success);
        assert_eq!(response.payload, vec![1, 2, 3]);
        assert!(response.error_message.is_none());
    }

    #[test]
    fn test_skill_response_error() {
        let response = SkillResponse::error(456, "Something went wrong");
        assert_eq!(response.request_id, 456);
        assert_eq!(response.status, ResponseStatus::Error);
        assert!(response.payload.is_empty());
        assert_eq!(
            response.error_message,
            Some("Something went wrong".to_string())
        );
    }

    #[test]
    fn test_skill_response_timeout() {
        let response = SkillResponse::timeout(789);
        assert_eq!(response.request_id, 789);
        assert_eq!(response.status, ResponseStatus::Timeout);
    }

    #[test]
    fn test_skill_request_clone() {
        let request = SkillRequest {
            request_id: 100,
            skill_id: "test-skill".to_string(),
            payload: vec![1, 2, 3, 4],
            timestamp_ns: 1234567890,
            metadata: Metadata::new(),
        };
        let cloned = request.clone();
        assert_eq!(request.request_id, cloned.request_id);
        assert_eq!(request.skill_id, cloned.skill_id);
        assert_eq!(request.payload, cloned.payload);
        assert_eq!(request.timestamp_ns, cloned.timestamp_ns);
    }

    #[test]
    fn test_skill_request_debug() {
        let request = SkillRequest {
            request_id: 42,
            skill_id: "echo".to_string(),
            payload: vec![],
            timestamp_ns: 0,
            metadata: Metadata::new(),
        };
        let debug_str = format!("{:?}", request);
        assert!(debug_str.contains("SkillRequest"));
        assert!(debug_str.contains("42"));
        assert!(debug_str.contains("echo"));
    }

    #[test]
    fn test_skill_response_clone() {
        let response = SkillResponse::success(1, vec![5, 6, 7]);
        let cloned = response.clone();
        assert_eq!(response.request_id, cloned.request_id);
        assert_eq!(response.status, cloned.status);
        assert_eq!(response.payload, cloned.payload);
    }

    #[test]
    fn test_response_status_equality() {
        assert_eq!(ResponseStatus::Success, ResponseStatus::Success);
        assert_eq!(ResponseStatus::Error, ResponseStatus::Error);
        assert_eq!(ResponseStatus::Timeout, ResponseStatus::Timeout);
        assert_ne!(ResponseStatus::Success, ResponseStatus::Error);
    }

    #[test]
    fn test_response_status_copy() {
        let status = ResponseStatus::Success;
        let copied = status;
        assert_eq!(status, copied);
    }

    #[test]
    fn test_skill_response_error_with_string() {
        let response = SkillResponse::error(1, String::from("Error message"));
        assert_eq!(response.error_message, Some("Error message".to_string()));
    }

    #[test]
    fn test_skill_response_success_empty_payload() {
        let response = SkillResponse::success(1, vec![]);
        assert!(response.payload.is_empty());
        assert_eq!(response.status, ResponseStatus::Success);
    }

    // ========================================================================
    // Backpressure Control (P4+) Tests
    // ========================================================================

    #[test]
    fn test_stream_sender_default_constants() {
        // Verify default constants are reasonable
        assert_eq!(StreamSender::DEFAULT_WINDOW_SIZE, 8);
        assert_eq!(StreamSender::DEFAULT_ACK_TIMEOUT, Duration::from_secs(5));
    }
}
