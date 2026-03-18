//! LAIC Skill Consumer
//!
//! Provides the client-side implementation for invoking skills.

use laic_core::{
    ArrowSerializable, BlobRef, Capabilities, LaicError, Metadata, Result, SkillContract,
};
use laic_transport::{
    BlobPool, BlobPoolConfig, LaicNode, LaicPublisher, LaicSubscriber, ServiceName,
    SliceBlobPublisher, SliceBlobSubscriber,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{debug, error, info, instrument, trace, warn};

use crate::config::LaicConfig;
use crate::ipc::{
    IpcBlobRequest, IpcBlobResponse, IpcCapabilities, IpcRequest, IpcResponse, IpcStreamAck,
    IpcStreamChunk, DEFAULT_PAYLOAD_SIZE, MAX_CHUNK_PAYLOAD_SIZE,
};
use crate::provider::{ResponseStatus, SkillRequest, SkillResponse};

/// Parameters for blob request operations
///
/// Groups blob-related parameters to reduce function argument count.
struct BlobRequestParams<'a> {
    blob_ref: BlobRef,
    publisher: &'a SliceBlobPublisher,
    data: &'a [u8],
}

/// Skill consumer for invoking remote skills
///
/// The consumer manages connections to skill providers and handles
/// request/response correlation.
pub struct SkillConsumer {
    /// Configuration
    config: LaicConfig,
    /// Transport node
    node: LaicNode,
    /// Request ID counter
    request_counter: AtomicU64,
    /// Provider connections (provider_name -> (publisher, subscriber))
    connections: Arc<RwLock<HashMap<String, ProviderConnection>>>,
    /// Blob pool for large payload transfer (lazily initialized)
    blob_pool: Option<BlobPool>,
}

/// Connection to a skill provider
struct ProviderConnection {
    /// Publisher for sending requests
    request_publisher: LaicPublisher<IpcRequest<DEFAULT_PAYLOAD_SIZE>>,
    /// Subscriber for receiving responses
    response_subscriber: LaicSubscriber<IpcResponse<DEFAULT_PAYLOAD_SIZE>>,
    /// Negotiated capabilities with this provider
    capabilities: Capabilities,
    /// Credit semaphore for unary call concurrency limiting (None = unlimited)
    credit_semaphore: Option<Arc<tokio::sync::Semaphore>>,
}

/// Stream receiver for receiving streaming responses
///
/// Returned by `invoke_stream` to allow iterating over stream chunks.
/// Supports optional backpressure control by sending ACKs to the provider.
pub struct StreamReceiver {
    /// Request ID for correlation
    request_id: u64,
    /// Subscriber for receiving stream chunks
    subscriber: LaicSubscriber<IpcStreamChunk>,
    /// Timeout for receiving chunks
    timeout: Duration,
    /// Whether the stream has ended
    finished: bool,
    /// ACK publisher for backpressure control (None if disabled)
    ack_publisher: Option<LaicPublisher<IpcStreamAck>>,
    /// Number of chunks received since last ACK
    chunks_since_ack: u32,
    /// ACK interval (send ACK every N chunks)
    ack_interval: u32,
    /// Buffer capacity to report to provider
    buffer_capacity: u32,
}

impl StreamReceiver {
    /// Default ACK interval (send ACK every N chunks)
    pub const DEFAULT_ACK_INTERVAL: u32 = 4;
    /// Default buffer capacity to report
    pub const DEFAULT_BUFFER_CAPACITY: u32 = 16;

    /// Receive the next chunk from the stream
    ///
    /// Returns `Ok(Some(data))` for each chunk, `Ok(None)` when stream ends,
    /// or an error if something goes wrong.
    ///
    /// If backpressure control is enabled, sends ACKs to the provider
    /// after receiving `ack_interval` chunks.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>> {
        if self.finished {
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
                        // Check for cancel signal from provider
                        if chunk.is_cancel() {
                            self.finished = true;
                            return Err(LaicError::Contract(
                                laic_core::ContractError::InputValidation(
                                    "Stream cancelled by provider".to_string(),
                                ),
                            ));
                        }

                        if !chunk.is_valid() {
                            return Err(LaicError::Contract(
                                laic_core::ContractError::InputValidation(
                                    "Invalid stream chunk".to_string(),
                                ),
                            ));
                        }

                        let chunk_index = chunk.chunk_index;
                        let data = chunk.payload_slice().to_vec();

                        if chunk.is_final() {
                            self.finished = true;
                            // Send final ACK
                            self.send_ack(chunk_index);
                        } else {
                            // Track chunks and send ACK if interval reached
                            self.chunks_since_ack += 1;
                            if self.chunks_since_ack >= self.ack_interval {
                                self.send_ack(chunk_index);
                                self.chunks_since_ack = 0;
                            }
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

    /// Send an ACK to the provider
    fn send_ack(&self, chunk_index: u32) {
        if let Some(ref ack_pub) = self.ack_publisher {
            let ack = IpcStreamAck::new(self.request_id, chunk_index, self.buffer_capacity);
            if let Err(e) = ack_pub.publish(ack) {
                trace!(
                    request_id = %self.request_id,
                    chunk_index = %chunk_index,
                    error = %e,
                    "Failed to send ACK"
                );
            } else {
                trace!(
                    request_id = %self.request_id,
                    chunk_index = %chunk_index,
                    "Sent ACK"
                );
            }
        }
    }

    /// Check if backpressure control is enabled
    pub fn has_backpressure(&self) -> bool {
        self.ack_publisher.is_some()
    }

    /// Check if the stream has finished
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Get the request ID
    pub fn request_id(&self) -> u64 {
        self.request_id
    }
}

/// Stream sender for consumer-to-provider (reverse) direction in bidirectional streaming
///
/// Used by `BidiStreamHandle` to send data from consumer to provider.
/// Mirrors the provider-side `StreamSender` but uses reverse-direction message types.
pub struct ConsumerStreamSender {
    /// Request ID for correlation
    request_id: u64,
    /// Publisher for sending reverse stream chunks
    publisher: LaicPublisher<IpcStreamChunk>,
    /// Chunk index counter
    chunk_index: std::sync::atomic::AtomicU32,
}

impl ConsumerStreamSender {
    /// Send a chunk of data to the provider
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

        let index = self
            .chunk_index
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let chunk =
            IpcStreamChunk::new_reverse(self.request_id, index, data, false).ok_or_else(|| {
                LaicError::Contract(laic_core::ContractError::InputValidation(
                    "Failed to create reverse stream chunk".to_string(),
                ))
            })?;

        self.publisher.publish(chunk)?;
        Ok(())
    }

    /// Send the final chunk and close the reverse stream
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
        let chunk =
            IpcStreamChunk::new_reverse(self.request_id, index, data, true).ok_or_else(|| {
                LaicError::Contract(laic_core::ContractError::InputValidation(
                    "Failed to create final reverse stream chunk".to_string(),
                ))
            })?;

        self.publisher.publish(chunk)?;
        Ok(())
    }

    /// Close the reverse stream without sending additional data
    pub fn close(&self) -> Result<()> {
        self.finish(&[])
    }

    /// Cancel the bidirectional stream
    ///
    /// Sends a cancel signal to the provider, indicating that the consumer
    /// wishes to abort the bidirectional stream.
    pub fn cancel(&self) -> Result<()> {
        let chunk = IpcStreamChunk::new_cancel(self.request_id);
        self.publisher.publish(chunk)?;
        Ok(())
    }

    /// Get the number of chunks sent
    pub fn chunk_count(&self) -> u32 {
        self.chunk_index.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Get the request ID
    pub fn request_id(&self) -> u64 {
        self.request_id
    }
}

/// Handle for bidirectional streaming
///
/// Combines a `StreamReceiver` (for receiving forward chunks from the provider)
/// and a `ConsumerStreamSender` (for sending reverse chunks to the provider).
pub struct BidiStreamHandle {
    /// Receiver for forward stream chunks (provider -> consumer)
    pub receiver: StreamReceiver,
    /// Sender for reverse stream chunks (consumer -> provider)
    pub sender: ConsumerStreamSender,
}

impl SkillConsumer {
    /// Create a new skill consumer with the given name
    #[instrument(level = "debug", skip_all)]
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        let config = LaicConfig::new(&name);
        let node = LaicNode::builder().name(&name).build()?;

        // Initialize blob pool if blob support is enabled
        let blob_pool = if config.capabilities().supports_blob() {
            let pool_config = BlobPoolConfig {
                max_blob: config.capabilities().max_blob as usize,
                ..Default::default()
            };
            Some(BlobPool::new(&node, pool_config)?)
        } else {
            None
        };

        info!(name = %config.node_name, blob_support = blob_pool.is_some(), "Created skill consumer");

        #[allow(clippy::arc_with_non_send_sync)]
        Ok(Self {
            config,
            node,
            request_counter: AtomicU64::new(1),
            connections: Arc::new(RwLock::new(HashMap::new())),
            blob_pool,
        })
    }

    /// Create a new skill consumer with custom configuration
    #[instrument(level = "debug", skip_all, fields(name = %config.node_name))]
    pub fn with_config(config: LaicConfig) -> Result<Self> {
        let node = LaicNode::builder().name(&config.node_name).build()?;

        // Initialize blob pool if blob support is enabled
        let blob_pool = if config.capabilities().supports_blob() {
            let pool_config = BlobPoolConfig {
                max_blob: config.capabilities().max_blob as usize,
                ..Default::default()
            };
            Some(BlobPool::new(&node, pool_config)?)
        } else {
            None
        };

        info!(name = %config.node_name, blob_support = blob_pool.is_some(), "Created skill consumer with config");

        #[allow(clippy::arc_with_non_send_sync)]
        Ok(Self {
            config,
            node,
            request_counter: AtomicU64::new(1),
            connections: Arc::new(RwLock::new(HashMap::new())),
            blob_pool,
        })
    }

    /// Connect to a skill provider
    #[instrument(level = "debug", skip(self))]
    pub async fn connect(&self, provider_name: &str) -> Result<()> {
        let mut connections = self.connections.write().await;

        if connections.contains_key(provider_name) {
            debug!(provider = %provider_name, "Already connected to provider");
            return Ok(());
        }

        // Create service names matching the provider's services
        let request_service = ServiceName::for_skill(&format!("{}-requests", provider_name))?;
        let response_service = ServiceName::for_skill(&format!("{}-responses", provider_name))?;
        let caps_service = ServiceName::for_skill(&format!("{}-caps", provider_name))?;
        // P1: Consumer also publishes its capabilities for bidirectional negotiation
        let consumer_caps_service =
            ServiceName::for_skill(&format!("{}-consumer-caps", provider_name))?;

        // Create publisher for sending requests (to provider's subscriber)
        let request_publisher = LaicPublisher::new(&self.node, request_service)?;
        // Create subscriber for receiving responses (from provider's publisher)
        let response_subscriber = LaicSubscriber::new(&self.node, response_service)?;

        // Subscribe to provider's capabilities for handshake
        let caps_subscriber: LaicSubscriber<IpcCapabilities> =
            LaicSubscriber::new(&self.node, caps_service)?;

        // P1: Publish consumer capabilities for bidirectional negotiation
        let consumer_caps_publisher: LaicPublisher<IpcCapabilities> =
            LaicPublisher::new(&self.node, consumer_caps_service)?;
        let local_caps = self.config.capabilities();
        let ipc_caps = IpcCapabilities::new(local_caps);
        if let Err(e) = consumer_caps_publisher.publish(ipc_caps) {
            warn!(error = %e, "Failed to publish consumer capabilities");
        } else {
            debug!(
                supports_blob = local_caps.supports_blob(),
                max_blob = local_caps.max_blob,
                "Published consumer capabilities"
            );
        }

        // Try to receive provider capabilities (with timeout)
        let capabilities = self
            .negotiate_capabilities(&caps_subscriber, local_caps)
            .await;

        debug!(
            provider = %provider_name,
            supports_blob = capabilities.supports_blob(),
            max_blob = capabilities.max_blob,
            max_concurrent_calls = capabilities.max_concurrent_calls,
            stream_credit_window = capabilities.stream_credit_window,
            "Negotiated capabilities"
        );

        // Initialize credit semaphore for unary call concurrency limiting
        let credit_semaphore =
            if capabilities.supports_credit_flow() && capabilities.max_concurrent_calls > 0 {
                debug!(
                    provider = %provider_name,
                    max_concurrent_calls = capabilities.max_concurrent_calls,
                    "Credit flow control enabled"
                );
                Some(Arc::new(tokio::sync::Semaphore::new(
                    capabilities.max_concurrent_calls as usize,
                )))
            } else {
                None
            };

        connections.insert(
            provider_name.to_string(),
            ProviderConnection {
                request_publisher,
                response_subscriber,
                capabilities,
                credit_semaphore,
            },
        );

        info!(provider = %provider_name, "Connected to provider");
        Ok(())
    }

    /// Negotiate capabilities with provider
    async fn negotiate_capabilities(
        &self,
        caps_subscriber: &LaicSubscriber<IpcCapabilities>,
        local_caps: Capabilities,
    ) -> Capabilities {
        // Try to receive provider capabilities with short timeout
        let poll_interval = Duration::from_millis(10);
        let timeout = Duration::from_millis(500);
        let start = std::time::Instant::now();

        while start.elapsed() < timeout {
            match caps_subscriber.try_receive() {
                Ok(Some(sample)) => {
                    let ipc_caps = sample.payload();
                    if ipc_caps.is_valid() {
                        let provider_caps = ipc_caps.capabilities;
                        // Negotiate: take minimum of both sides
                        let negotiated = local_caps.negotiate(&provider_caps);
                        debug!(
                            local_blob = local_caps.supports_blob(),
                            provider_blob = provider_caps.supports_blob(),
                            negotiated_blob = negotiated.supports_blob(),
                            "Capability negotiation complete"
                        );
                        return negotiated;
                    }
                }
                Ok(None) => {
                    tokio::time::sleep(poll_interval).await;
                }
                Err(e) => {
                    warn!(error = %e, "Error receiving capabilities, using local");
                    break;
                }
            }
        }

        // Fallback to conservative defaults if handshake fails
        // IMPORTANT: Do NOT use local_caps here - we haven't confirmed provider supports blob
        // Using local_caps could enable blob when provider doesn't support it
        debug!("Capability handshake timeout, using conservative defaults (no blob)");
        Capabilities::default() // No blob support - safe fallback
    }

    /// Get the next request ID
    fn next_request_id(&self) -> u64 {
        self.request_counter.fetch_add(1, Ordering::SeqCst)
    }

    /// Get the configuration
    pub fn config(&self) -> &LaicConfig {
        &self.config
    }

    /// Get the underlying node
    pub fn node(&self) -> &LaicNode {
        &self.node
    }

    /// Invoke a skill with the given input
    ///
    /// This method serializes the input using Arrow IPC, sends it to the
    /// skill provider, and deserializes the response.
    #[instrument(level = "debug", skip(self, input), fields(skill_id = %skill_id))]
    pub async fn invoke<I, O>(&self, skill_id: &str, input: I) -> Result<O>
    where
        I: ArrowSerializable,
        O: ArrowSerializable,
    {
        let timeout = Duration::from_millis(self.config.default_timeout_ms);
        self.invoke_with_timeout(skill_id, input, timeout).await
    }

    /// Invoke a skill on a specific provider with a custom timeout
    #[instrument(level = "debug", skip(self, input), fields(provider = %provider_name, skill_id = %skill_id, timeout_ms = %timeout.as_millis()))]
    pub async fn invoke_on_provider<I, O>(
        &self,
        provider_name: &str,
        skill_id: &str,
        input: I,
        timeout: Duration,
    ) -> Result<O>
    where
        I: ArrowSerializable,
        O: ArrowSerializable,
    {
        self.invoke_on_provider_with_metadata(
            provider_name,
            skill_id,
            input,
            timeout,
            Metadata::new(),
        )
        .await
    }

    /// Invoke a skill using its contract type (no skill_id string needed).
    ///
    /// The contract provides the skill ID and binds the input/output types
    /// at compile time. Uses the default timeout from configuration.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let output = consumer.invoke_contract(&EchoContract, input).await?;
    /// ```
    pub async fn invoke_contract<C>(&self, contract: &C, input: C::Input) -> Result<C::Output>
    where
        C: SkillContract,
    {
        self.invoke::<C::Input, C::Output>(contract.skill_id(), input)
            .await
    }

    /// Invoke a skill on a specific provider using its contract type.
    ///
    /// Combines contract-based type safety with explicit provider targeting
    /// and a custom timeout.
    pub async fn invoke_contract_on_provider<C>(
        &self,
        contract: &C,
        provider_name: &str,
        input: C::Input,
        timeout: Duration,
    ) -> Result<C::Output>
    where
        C: SkillContract,
    {
        self.invoke_on_provider::<C::Input, C::Output>(
            provider_name,
            contract.skill_id(),
            input,
            timeout,
        )
        .await
    }

    /// Invoke a skill on a specific provider with metadata and a custom timeout
    ///
    /// The metadata is carried alongside the payload in the IPC message header.
    /// Use this when upper-layer protocols need to pass session IDs, trace IDs,
    /// content types, or other transport-level context.
    #[instrument(level = "debug", skip(self, input, metadata), fields(provider = %provider_name, skill_id = %skill_id, timeout_ms = %timeout.as_millis()))]
    pub async fn invoke_on_provider_with_metadata<I, O>(
        &self,
        provider_name: &str,
        skill_id: &str,
        input: I,
        timeout: Duration,
        metadata: Metadata,
    ) -> Result<O>
    where
        I: ArrowSerializable,
        O: ArrowSerializable,
    {
        let request_id = self.next_request_id();
        debug!(request_id = %request_id, "Invoking skill on provider");

        // Acquire credit permit for concurrency limiting (clone Arc outside read lock)
        let sem_clone = {
            let connections = self.connections.read().await;
            connections
                .get(provider_name)
                .and_then(|conn| conn.credit_semaphore.clone())
        };
        let _permit = if let Some(sem) = sem_clone {
            Some(
                tokio::time::timeout(timeout, sem.acquire_owned())
                    .await
                    .map_err(|_| LaicError::Timeout(timeout))?
                    .map_err(|_| LaicError::ResourceExhausted("Credit semaphore closed".into()))?,
            )
        } else {
            None
        };

        // Serialize input to Arrow IPC
        let payload = input.to_arrow_ipc()?;
        let payload_size = payload.len();

        // Check if we need to use blob transfer for large payloads
        // Also get the negotiated max_blob limit for validation
        let (use_blob, negotiated_max_blob) = {
            let connections = self.connections.read().await;
            if let Some(conn) = connections.get(provider_name) {
                // Use blob if: payload > 64KB AND both sides support blob
                let should_use_blob =
                    payload_size > DEFAULT_PAYLOAD_SIZE && conn.capabilities.supports_blob();
                (should_use_blob, conn.capabilities.max_blob)
            } else {
                (false, 0)
            }
        };

        if use_blob {
            // Check if payload exceeds negotiated max_blob limit
            if payload_size > negotiated_max_blob as usize {
                return Err(LaicError::Contract(laic_core::ContractError::InputValidation(
                    format!(
                        "Payload size ({} bytes, {:.1} MB) exceeds negotiated max_blob limit ({} bytes, {:.1} MB). \
                        P1 implementation supports up to 64MB blobs.",
                        payload_size,
                        payload_size as f64 / (1024.0 * 1024.0),
                        negotiated_max_blob,
                        negotiated_max_blob as f64 / (1024.0 * 1024.0)
                    ),
                )));
            }

            // Blob transfer path for large payloads
            // Note: metadata is not propagated via blob path (IpcBlobRequest has no metadata support)
            debug!(
                payload_size = payload_size,
                max_blob = negotiated_max_blob,
                "Using blob transfer for large payload"
            );

            // Get blob pool (must exist if use_blob is true)
            let blob_pool = self.blob_pool.as_ref().ok_or_else(|| {
                LaicError::Contract(laic_core::ContractError::InputValidation(
                    "Blob pool not initialized but blob transfer requested".to_string(),
                ))
            })?;

            // Create blob reference for this payload
            let blob_ref = blob_pool.create_blob_ref(payload_size as u32);

            // P1: Use slice-based blob publisher for dynamic size support
            let blob_publisher = SliceBlobPublisher::new(
                &self.node,
                blob_pool,
                blob_ref,
                negotiated_max_blob as usize,
            )?;

            // Update blob_ref with actual size
            let mut blob_ref_with_size = blob_ref;
            blob_ref_with_size.size = payload_size as u32;

            debug!(
                blob_ref = ?blob_ref_with_size,
                "Created blob publisher"
            );

            // Send blob request with continuous publish
            // This will send IPC request and continuously publish data until response is received
            let response = self
                .send_blob_request_with_continuous_publish(
                    provider_name,
                    request_id,
                    skill_id,
                    BlobRequestParams {
                        blob_ref: blob_ref_with_size,
                        publisher: &blob_publisher,
                        data: &payload,
                    },
                    timeout,
                )
                .await?;

            drop(blob_publisher);

            // Check response status
            return match response.status {
                ResponseStatus::Success => {
                    let output = O::from_arrow_ipc(&response.payload)?;
                    debug!(request_id = %request_id, "Skill invocation (blob) successful");
                    Ok(output)
                }
                ResponseStatus::Error => {
                    let msg = response
                        .error_message
                        .unwrap_or_else(|| "Unknown error".to_string());
                    Err(LaicError::Contract(
                        laic_core::ContractError::InputValidation(msg),
                    ))
                }
                ResponseStatus::Timeout => Err(LaicError::Timeout(timeout)),
            };
        }

        let request = SkillRequest {
            request_id,
            skill_id: skill_id.to_string(),
            payload,
            timestamp_ns: Self::current_timestamp_ns(),
            metadata,
        };

        // Send request and wait for response with timeout
        let response = tokio::time::timeout(
            timeout,
            self.send_request_to_provider(provider_name, request, timeout),
        )
        .await
        .map_err(|_| LaicError::Timeout(timeout))??;

        // Check response status
        match response.status {
            ResponseStatus::Success => {
                let output = O::from_arrow_ipc(&response.payload)?;
                debug!(request_id = %request_id, "Skill invocation successful");
                Ok(output)
            }
            ResponseStatus::Error => {
                let msg = response
                    .error_message
                    .unwrap_or_else(|| "Unknown error".to_string());
                Err(LaicError::Contract(
                    laic_core::ContractError::InputValidation(msg),
                ))
            }
            ResponseStatus::Timeout => Err(LaicError::Timeout(timeout)),
        }
    }

    /// Invoke a skill with raw bytes and metadata, returning the full response.
    ///
    /// Unlike the typed `invoke*` methods, this skips Arrow serialization
    /// entirely, making it ideal for gateway bridges that pass opaque payloads
    /// and need to preserve response metadata.
    ///
    /// Note: This method bypasses credit-based concurrency limiting. Callers
    /// are responsible for their own rate limiting (e.g. the gateway has its
    /// own `call_semaphore`).
    #[instrument(level = "debug", skip(self, request), fields(provider = %provider_name, skill_id = %request.skill_id, timeout_ms = %timeout.as_millis()))]
    pub async fn invoke_raw(
        &self,
        provider_name: &str,
        request: SkillRequest,
        timeout: Duration,
    ) -> Result<SkillResponse> {
        let request_id = request.request_id;
        debug!(request_id = %request_id, "Invoking skill (raw) on provider");

        let response = tokio::time::timeout(
            timeout,
            self.send_request_to_provider(provider_name, request, timeout),
        )
        .await
        .map_err(|_| LaicError::Timeout(timeout))??;

        debug!(request_id = %request_id, status = ?response.status, "Raw invocation complete");
        Ok(response)
    }

    /// Invoke a skill with a custom timeout (uses default provider naming)
    #[instrument(level = "debug", skip(self, input), fields(skill_id = %skill_id, timeout_ms = %timeout.as_millis()))]
    pub async fn invoke_with_timeout<I, O>(
        &self,
        skill_id: &str,
        input: I,
        timeout: Duration,
    ) -> Result<O>
    where
        I: ArrowSerializable,
        O: ArrowSerializable,
    {
        // Use skill_id as provider name by default
        self.invoke_on_provider(skill_id, skill_id, input, timeout)
            .await
    }

    /// Invoke a skill and receive streaming response
    ///
    /// This method sends a request and returns a `StreamReceiver` that can be
    /// used to receive response chunks as they arrive. Useful for LLM token
    /// streaming or other incremental responses.
    #[instrument(level = "debug", skip(self, input), fields(skill_id = %skill_id))]
    pub async fn invoke_stream<I>(&self, skill_id: &str, input: I) -> Result<StreamReceiver>
    where
        I: ArrowSerializable,
    {
        let timeout = Duration::from_millis(self.config.default_timeout_ms);
        self.invoke_stream_with_timeout(skill_id, input, timeout)
            .await
    }

    /// Invoke a skill with streaming response and custom timeout
    #[instrument(level = "debug", skip(self, input), fields(skill_id = %skill_id, timeout_ms = %timeout.as_millis()))]
    pub async fn invoke_stream_with_timeout<I>(
        &self,
        skill_id: &str,
        input: I,
        timeout: Duration,
    ) -> Result<StreamReceiver>
    where
        I: ArrowSerializable,
    {
        self.invoke_stream_on_provider(skill_id, skill_id, input, timeout)
            .await
    }

    /// Invoke a skill on a specific provider with streaming response
    #[instrument(level = "debug", skip(self, input), fields(provider = %provider_name, skill_id = %skill_id))]
    pub async fn invoke_stream_on_provider<I>(
        &self,
        provider_name: &str,
        skill_id: &str,
        input: I,
        timeout: Duration,
    ) -> Result<StreamReceiver>
    where
        I: ArrowSerializable,
    {
        self.invoke_stream_on_provider_with_metadata(
            provider_name,
            skill_id,
            input,
            timeout,
            Metadata::new(),
        )
        .await
    }

    /// Invoke a skill on a specific provider with streaming response and custom metadata
    ///
    /// Like [`Self::invoke_stream_on_provider`], but allows attaching metadata
    /// (e.g. trace_id, session_id) to the initial request.
    #[instrument(level = "debug", skip(self, input, metadata), fields(provider = %provider_name, skill_id = %skill_id))]
    pub async fn invoke_stream_on_provider_with_metadata<I>(
        &self,
        provider_name: &str,
        skill_id: &str,
        input: I,
        timeout: Duration,
        metadata: Metadata,
    ) -> Result<StreamReceiver>
    where
        I: ArrowSerializable,
    {
        let request_id = self.next_request_id();
        debug!(request_id = %request_id, "Invoking skill with streaming");

        // Serialize input to Arrow IPC
        let payload = input.to_arrow_ipc()?;

        // Ensure connection exists
        {
            let connections = self.connections.read().await;
            if !connections.contains_key(provider_name) {
                drop(connections);
                self.connect(provider_name).await?;
            }
        }

        // Create stream service names
        let stream_service = ServiceName::for_skill(&format!("{}-stream", provider_name))?;

        // Create subscriber for stream chunks
        let stream_subscriber: LaicSubscriber<IpcStreamChunk> =
            LaicSubscriber::new(&self.node, stream_service)?;

        // Send the request (reuse existing request mechanism)
        let request = SkillRequest {
            request_id,
            skill_id: skill_id.to_string(),
            payload,
            timestamp_ns: Self::current_timestamp_ns(),
            metadata,
        };

        // Get connection and send request
        let connections = self.connections.read().await;
        let conn = connections.get(provider_name).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::SkillNotFound(format!(
                "No connection to provider: {}",
                provider_name
            )))
        })?;

        let ipc_request = IpcRequest::from_skill_request(&request).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::InputValidation(
                "Request payload too large for IPC".to_string(),
            ))
        })?;

        conn.request_publisher.publish(ipc_request)?;
        debug!(request_id = %request_id, "Sent streaming request");

        Ok(StreamReceiver {
            request_id,
            subscriber: stream_subscriber,
            timeout,
            finished: false,
            ack_publisher: None, // Backpressure disabled by default
            chunks_since_ack: 0,
            ack_interval: StreamReceiver::DEFAULT_ACK_INTERVAL,
            buffer_capacity: StreamReceiver::DEFAULT_BUFFER_CAPACITY,
        })
    }

    /// Invoke a skill on a specific provider with streaming response and backpressure control
    ///
    /// This method enables backpressure control, where the consumer sends ACKs
    /// to the provider to regulate the flow of chunks.
    #[instrument(level = "debug", skip(self, input), fields(provider = %provider_name, skill_id = %skill_id))]
    pub async fn invoke_stream_with_backpressure_on_provider<I>(
        &self,
        provider_name: &str,
        skill_id: &str,
        input: I,
        timeout: Duration,
    ) -> Result<StreamReceiver>
    where
        I: ArrowSerializable,
    {
        self.invoke_stream_with_backpressure_on_provider_with_metadata(
            provider_name,
            skill_id,
            input,
            timeout,
            Metadata::new(),
        )
        .await
    }

    /// Invoke a skill on a specific provider with streaming response, backpressure control,
    /// and custom metadata.
    ///
    /// Like [`Self::invoke_stream_with_backpressure_on_provider`], but allows attaching
    /// metadata (e.g. trace_id, session_id) to the initial request.
    #[instrument(level = "debug", skip(self, input, metadata), fields(provider = %provider_name, skill_id = %skill_id))]
    pub async fn invoke_stream_with_backpressure_on_provider_with_metadata<I>(
        &self,
        provider_name: &str,
        skill_id: &str,
        input: I,
        timeout: Duration,
        metadata: Metadata,
    ) -> Result<StreamReceiver>
    where
        I: ArrowSerializable,
    {
        let request_id = self.next_request_id();
        debug!(request_id = %request_id, "Invoking skill with streaming and backpressure");

        // Serialize input to Arrow IPC
        let payload = input.to_arrow_ipc()?;

        // Ensure connection exists
        {
            let connections = self.connections.read().await;
            if !connections.contains_key(provider_name) {
                drop(connections);
                self.connect(provider_name).await?;
            }
        }

        // Create stream service names
        let stream_service = ServiceName::for_skill(&format!("{}-stream", provider_name))?;
        let ack_service = ServiceName::for_skill(&format!("{}-stream-ack", provider_name))?;

        // Create subscriber for stream chunks
        let stream_subscriber: LaicSubscriber<IpcStreamChunk> =
            LaicSubscriber::new(&self.node, stream_service)?;

        // Create publisher for ACKs
        let ack_publisher: LaicPublisher<IpcStreamAck> =
            LaicPublisher::new(&self.node, ack_service)?;

        // Send the request
        let request = SkillRequest {
            request_id,
            skill_id: skill_id.to_string(),
            payload,
            timestamp_ns: Self::current_timestamp_ns(),
            metadata,
        };

        // Get connection and send request
        let connections = self.connections.read().await;
        let conn = connections.get(provider_name).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::SkillNotFound(format!(
                "No connection to provider: {}",
                provider_name
            )))
        })?;

        let ipc_request = IpcRequest::from_skill_request(&request).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::InputValidation(
                "Request payload too large for IPC".to_string(),
            ))
        })?;

        conn.request_publisher.publish(ipc_request)?;
        debug!(request_id = %request_id, "Sent streaming request with backpressure");

        // Use negotiated stream_credit_window as buffer_capacity if available
        let buffer_capacity = if conn.capabilities.stream_credit_window > 0 {
            conn.capabilities.stream_credit_window as u32
        } else {
            StreamReceiver::DEFAULT_BUFFER_CAPACITY
        };

        Ok(StreamReceiver {
            request_id,
            subscriber: stream_subscriber,
            timeout,
            finished: false,
            ack_publisher: Some(ack_publisher),
            chunks_since_ack: 0,
            ack_interval: StreamReceiver::DEFAULT_ACK_INTERVAL,
            buffer_capacity,
        })
    }

    /// Invoke a skill on a specific provider with bidirectional streaming
    ///
    /// This method sets up both forward (provider->consumer) and reverse
    /// (consumer->provider) stream channels, and returns a `BidiStreamHandle`
    /// for full-duplex streaming. The request includes `laic.bidi=1` metadata
    /// to signal bidirectional mode to the provider.
    #[instrument(level = "debug", skip(self, input), fields(provider = %provider_name, skill_id = %skill_id))]
    pub async fn invoke_bidi_stream_on_provider<I>(
        &self,
        provider_name: &str,
        skill_id: &str,
        input: I,
        timeout: Duration,
    ) -> Result<BidiStreamHandle>
    where
        I: ArrowSerializable,
    {
        self.invoke_bidi_stream_on_provider_with_metadata(
            provider_name,
            skill_id,
            input,
            timeout,
            Metadata::new(),
        )
        .await
    }

    /// Invoke a skill on a specific provider with bidirectional streaming and custom metadata
    ///
    /// Like [`Self::invoke_bidi_stream_on_provider`], but allows attaching metadata.
    /// The `laic.bidi` marker is set automatically regardless of the input metadata.
    #[instrument(level = "debug", skip(self, input, extra_metadata), fields(provider = %provider_name, skill_id = %skill_id))]
    pub async fn invoke_bidi_stream_on_provider_with_metadata<I>(
        &self,
        provider_name: &str,
        skill_id: &str,
        input: I,
        timeout: Duration,
        extra_metadata: Metadata,
    ) -> Result<BidiStreamHandle>
    where
        I: ArrowSerializable,
    {
        let request_id = self.next_request_id();
        debug!(request_id = %request_id, "Invoking skill with bidirectional streaming");

        // Serialize input to Arrow IPC
        let payload = input.to_arrow_ipc()?;

        // Ensure connection exists
        {
            let connections = self.connections.read().await;
            if !connections.contains_key(provider_name) {
                drop(connections);
                self.connect(provider_name).await?;
            }
        }

        // Create stream service names
        let stream_service = ServiceName::for_skill(&format!("{}-stream", provider_name))?;
        let reverse_service = ServiceName::for_skill(&format!("{}-stream-reverse", provider_name))?;

        // Create subscriber for forward stream chunks (provider -> consumer)
        let stream_subscriber: LaicSubscriber<IpcStreamChunk> =
            LaicSubscriber::new(&self.node, stream_service)?;

        // Create publisher for reverse stream chunks (consumer -> provider)
        let reverse_publisher: LaicPublisher<IpcStreamChunk> =
            LaicPublisher::new(&self.node, reverse_service)?;

        // Build request with laic.bidi metadata marker + any extra metadata
        let mut metadata = extra_metadata;
        metadata.insert("laic.bidi", b"1".to_vec())?;

        let request = SkillRequest {
            request_id,
            skill_id: skill_id.to_string(),
            payload,
            timestamp_ns: Self::current_timestamp_ns(),
            metadata,
        };

        // Get connection and send request
        let connections = self.connections.read().await;
        let conn = connections.get(provider_name).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::SkillNotFound(format!(
                "No connection to provider: {}",
                provider_name
            )))
        })?;

        let ipc_request = IpcRequest::from_skill_request(&request).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::InputValidation(
                "Request payload too large for IPC".to_string(),
            ))
        })?;

        conn.request_publisher.publish(ipc_request)?;
        debug!(request_id = %request_id, "Sent bidirectional streaming request");

        Ok(BidiStreamHandle {
            receiver: StreamReceiver {
                request_id,
                subscriber: stream_subscriber,
                timeout,
                finished: false,
                ack_publisher: None,
                chunks_since_ack: 0,
                ack_interval: StreamReceiver::DEFAULT_ACK_INTERVAL,
                buffer_capacity: StreamReceiver::DEFAULT_BUFFER_CAPACITY,
            },
            sender: ConsumerStreamSender {
                request_id,
                publisher: reverse_publisher,
                chunk_index: std::sync::atomic::AtomicU32::new(0),
            },
        })
    }

    /// Send a request to a specific provider
    async fn send_request_to_provider(
        &self,
        provider_name: &str,
        request: SkillRequest,
        timeout: Duration,
    ) -> Result<SkillResponse> {
        let request_id = request.request_id;

        // Get or create connection
        {
            let connections = self.connections.read().await;
            if !connections.contains_key(provider_name) {
                drop(connections);
                self.connect(provider_name).await?;
            }
        }

        let connections = self.connections.read().await;
        let conn = connections.get(provider_name).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::SkillNotFound(format!(
                "No connection to provider: {}",
                provider_name
            )))
        })?;

        // Convert to IPC format
        let ipc_request = IpcRequest::from_skill_request(&request).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::InputValidation(
                "Request payload too large for IPC".to_string(),
            ))
        })?;

        // Send request
        trace!(request_id = %request_id, provider = %provider_name, "Sending request");
        conn.request_publisher.publish(ipc_request)?;

        // Wait for response with matching request_id
        let poll_interval = Duration::from_micros(100);
        let start = std::time::Instant::now();

        loop {
            match conn.response_subscriber.try_receive() {
                Ok(Some(sample)) => {
                    let ipc_response = sample.payload();

                    // Check if this response matches our request
                    if ipc_response.header.request_id == request_id {
                        if !ipc_response.is_valid() {
                            warn!(request_id = %request_id, "Received invalid IPC response");
                            return Err(LaicError::Contract(
                                laic_core::ContractError::InputValidation(
                                    "Invalid IPC response".to_string(),
                                ),
                            ));
                        }

                        trace!(request_id = %request_id, "Received matching response");
                        return Ok(ipc_response.to_skill_response());
                    }
                    // Response for different request, continue waiting
                    trace!(
                        request_id = %request_id,
                        received_id = %ipc_response.header.request_id,
                        "Received response for different request"
                    );
                }
                Ok(None) => {
                    // No message available
                    if start.elapsed() >= timeout {
                        return Err(LaicError::Timeout(timeout));
                    }
                    tokio::time::sleep(poll_interval).await;
                }
                Err(e) => {
                    error!(request_id = %request_id, error = %e, "Error receiving response");
                    return Err(e);
                }
            }
        }
    }

    /// Send a blob request with continuous publish
    ///
    /// This function sends the IPC request and continuously publishes data
    /// until a response is received. This ensures late-joining subscribers
    /// can receive the data.
    async fn send_blob_request_with_continuous_publish(
        &self,
        provider_name: &str,
        request_id: u64,
        skill_id: &str,
        blob_params: BlobRequestParams<'_>,
        timeout: Duration,
    ) -> Result<SkillResponse> {
        // Get or create connection
        {
            let connections = self.connections.read().await;
            if !connections.contains_key(provider_name) {
                drop(connections);
                self.connect(provider_name).await?;
            }
        }

        let connections = self.connections.read().await;
        let _conn = connections.get(provider_name).ok_or_else(|| {
            LaicError::Contract(laic_core::ContractError::SkillNotFound(format!(
                "No connection to provider: {}",
                provider_name
            )))
        })?;

        // Create blob request
        let ipc_blob_request = IpcBlobRequest::new(request_id, skill_id, blob_params.blob_ref)
            .ok_or_else(|| {
                LaicError::Contract(laic_core::ContractError::InputValidation(
                    "Failed to create blob request".to_string(),
                ))
            })?;

        // Create publisher for blob requests
        let blob_request_service =
            ServiceName::for_skill(&format!("{}-blob-requests", provider_name))?;
        let blob_request_publisher: LaicPublisher<IpcBlobRequest> =
            LaicPublisher::new(&self.node, blob_request_service)?;

        // Subscribe to blob responses
        let blob_response_service =
            ServiceName::for_skill(&format!("{}-blob-responses", provider_name))?;
        let blob_response_subscriber: LaicSubscriber<IpcBlobResponse> =
            LaicSubscriber::new(&self.node, blob_response_service)?;

        // Send blob request
        blob_request_publisher.publish(ipc_blob_request)?;

        // Continuously publish data while waiting for response
        let poll_interval = Duration::from_millis(10);
        let start = std::time::Instant::now();

        loop {
            // Check for timeout
            if start.elapsed() >= timeout {
                return Err(LaicError::Timeout(timeout));
            }

            // Publish data continuously until response received
            let _ = blob_params.publisher.publish(blob_params.data);

            // Check for response
            match blob_response_subscriber.try_receive() {
                Ok(Some(sample)) => {
                    let ipc_response = sample.payload();

                    if ipc_response.header.request_id == request_id {
                        if !ipc_response.is_valid() {
                            return Err(LaicError::Contract(
                                laic_core::ContractError::InputValidation(
                                    "Invalid blob response".to_string(),
                                ),
                            ));
                        }

                        let status = ipc_response.response_status();
                        let error_message = ipc_response.error_message();

                        // Read payload from blob if success
                        let payload = if status == ResponseStatus::Success
                            && !ipc_response.blob_ref.is_null()
                        {
                            let blob_pool = self.blob_pool.as_ref().ok_or_else(|| {
                                LaicError::Contract(laic_core::ContractError::InputValidation(
                                    "Blob pool not available".to_string(),
                                ))
                            })?;

                            let blob_sub = SliceBlobSubscriber::new(
                                &self.node,
                                blob_pool,
                                ipc_response.blob_ref,
                            )?;

                            blob_sub
                                .receive_blocking(Duration::from_secs(5))?
                                .ok_or_else(|| {
                                    LaicError::Contract(laic_core::ContractError::InputValidation(
                                        "Failed to receive response blob".to_string(),
                                    ))
                                })?
                        } else {
                            Vec::new()
                        };

                        return Ok(SkillResponse {
                            request_id,
                            status,
                            payload,
                            error_message,
                            metadata: Metadata::new(),
                        });
                    }
                }
                Ok(None) => {
                    // No response yet, continue publishing
                }
                Err(e) => {
                    return Err(e);
                }
            }

            // Small delay before next iteration
            tokio::time::sleep(poll_interval).await;
        }
    }

    /// Get current timestamp in nanoseconds
    fn current_timestamp_ns() -> u64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
    }
}

impl std::fmt::Debug for SkillConsumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SkillConsumer")
            .field("config", &self.config)
            .field("node", &self.node)
            .field(
                "request_counter",
                &self.request_counter.load(Ordering::SeqCst),
            )
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_request_id_increment() {
        // We can't easily test SkillConsumer::new without Iceoryx2 running,
        // so we just test the atomic counter logic
        let counter = AtomicU64::new(1);
        assert_eq!(counter.fetch_add(1, Ordering::SeqCst), 1);
        assert_eq!(counter.fetch_add(1, Ordering::SeqCst), 2);
        assert_eq!(counter.fetch_add(1, Ordering::SeqCst), 3);
    }

    // ========================================================================
    // Backpressure Control (P4+) Tests
    // ========================================================================

    #[test]
    fn test_stream_receiver_default_constants() {
        // Verify default constants are reasonable
        assert_eq!(StreamReceiver::DEFAULT_ACK_INTERVAL, 4);
        assert_eq!(StreamReceiver::DEFAULT_BUFFER_CAPACITY, 16);
    }
}
