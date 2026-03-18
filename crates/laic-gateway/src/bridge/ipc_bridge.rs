//! Local IPC bridge for connecting to local providers
//!
//! Bridges remote requests to local iceoryx2-based providers.

use laic_core::{LaicError, RawBytes};
use laic_sdk::prelude::*;
use std::collections::HashMap;
use std::time::Duration;
use thiserror::Error;
use tracing::{debug, instrument, warn};

/// IPC bridge errors
#[derive(Debug, Error)]
pub enum BridgeError {
    #[error("Provider not connected: {0}")]
    NotConnected(String),

    #[error("Connection to provider failed: {0}")]
    ConnectionFailed(String),

    #[error("Call failed: {0}")]
    CallFailed(String),

    #[error("Timeout")]
    Timeout,

    #[error("SDK error: {0}")]
    SdkError(#[from] LaicError),
}

/// Result type for bridge operations
pub type BridgeResult<T> = std::result::Result<T, BridgeError>;

/// Default call timeout
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Result of a bridge call including both payload and metadata.
#[derive(Debug, Clone)]
pub struct BridgeCallResult {
    /// Response payload bytes
    pub payload: Vec<u8>,
    /// Response metadata (string-to-string map for protobuf compatibility)
    pub metadata: HashMap<String, String>,
}

/// A single chunk from a streaming bridge call.
#[derive(Debug, Clone)]
pub struct BridgeStreamChunk {
    /// Chunk data bytes
    pub data: Vec<u8>,
    /// Monotonic sequence number
    pub sequence: u64,
    /// Whether this is the final chunk
    pub is_final: bool,
}

/// Message sent from gateway to bridge worker for the reverse direction
/// in bidirectional streaming.
#[derive(Debug)]
pub enum BidiReverseMessage {
    /// Data chunk to forward to the provider
    Data(Vec<u8>),
    /// Consumer finished sending (close reverse stream)
    End,
    /// Consumer cancelled the stream
    Cancel,
}

/// IPC bridge for local provider communication
pub struct IpcBridge {
    consumer: SkillConsumer,
    provider_name: String,
    connected: bool,
}

impl IpcBridge {
    /// Create a new IPC bridge for a provider
    pub fn new(bridge_name: &str, provider_name: &str) -> BridgeResult<Self> {
        let consumer =
            SkillConsumer::new(bridge_name).map_err(|e| BridgeError::CallFailed(e.to_string()))?;

        Ok(Self {
            consumer,
            provider_name: provider_name.to_string(),
            connected: false,
        })
    }

    /// Connect to the local provider
    #[instrument(skip(self))]
    pub async fn connect(&mut self) -> BridgeResult<()> {
        self.consumer
            .connect(&self.provider_name)
            .await
            .map_err(|e| BridgeError::ConnectionFailed(e.to_string()))?;
        self.connected = true;
        debug!(provider = %self.provider_name, "IPC bridge connected");
        Ok(())
    }

    /// Call the local provider with raw payload and metadata.
    ///
    /// Metadata from the request is forwarded to the local provider via
    /// the IPC message header. Response metadata is returned alongside
    /// the payload in [`BridgeCallResult`].
    #[instrument(skip(self, payload, metadata))]
    pub async fn call(
        &self,
        skill_id: &str,
        payload: Vec<u8>,
        timeout: Duration,
        metadata: HashMap<String, String>,
    ) -> BridgeResult<BridgeCallResult> {
        if !self.connected {
            return Err(BridgeError::NotConnected(self.provider_name.clone()));
        }

        let request_id = {
            use std::time::{SystemTime, UNIX_EPOCH};
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0)
        };

        let request = SkillRequest {
            request_id,
            skill_id: skill_id.to_string(),
            payload,
            timestamp_ns: request_id, // reuse as timestamp
            metadata: laic_core::Metadata::from_string_map(&metadata),
        };

        let response = self
            .consumer
            .invoke_raw(&self.provider_name, request, timeout)
            .await
            .map_err(BridgeError::SdkError)?;

        match response.status {
            ResponseStatus::Success => Ok(BridgeCallResult {
                payload: response.payload,
                metadata: response.metadata.to_string_map(),
            }),
            ResponseStatus::Error => {
                let msg = response
                    .error_message
                    .unwrap_or_else(|| "Unknown error".to_string());
                Err(BridgeError::CallFailed(msg))
            }
            ResponseStatus::Timeout => Err(BridgeError::Timeout),
        }
    }

    /// Initiate a streaming call and forward chunks through the provided sender.
    ///
    /// This method blocks the calling thread until the stream completes or
    /// the receiver is dropped.  Must be called from the bridge worker thread
    /// because iceoryx2 types are `!Send`.
    ///
    /// Each chunk is sent as a [`BridgeStreamChunk`].  Errors during streaming
    /// are sent through the channel and also returned.
    #[instrument(skip(self, payload, metadata, chunk_tx))]
    pub async fn stream_call(
        &self,
        skill_id: &str,
        payload: Vec<u8>,
        timeout: Duration,
        metadata: HashMap<String, String>,
        chunk_tx: tokio::sync::mpsc::Sender<BridgeResult<BridgeStreamChunk>>,
    ) -> BridgeResult<()> {
        if !self.connected {
            let err = BridgeError::NotConnected(self.provider_name.clone());
            let _ = chunk_tx
                .send(Err(BridgeError::CallFailed(err.to_string())))
                .await;
            return Err(err);
        }

        let mut stream_receiver = match self
            .consumer
            .invoke_stream_with_backpressure_on_provider_with_metadata(
                &self.provider_name,
                skill_id,
                RawBytes::from(payload),
                timeout,
                laic_core::Metadata::from_string_map(&metadata),
            )
            .await
        {
            Ok(receiver) => receiver,
            Err(e) => {
                let bridge_err = BridgeError::SdkError(e);
                let _ = chunk_tx
                    .send(Err(BridgeError::CallFailed(bridge_err.to_string())))
                    .await;
                return Err(bridge_err);
            }
        };

        debug!(
            provider = %self.provider_name,
            skill_id = %skill_id,
            "Stream call started"
        );

        let mut sequence: u64 = 0;
        loop {
            match stream_receiver.next().await {
                Ok(Some(data)) => {
                    let is_final = stream_receiver.is_finished();
                    let chunk = BridgeStreamChunk {
                        data,
                        sequence,
                        is_final,
                    };
                    sequence += 1;

                    if chunk_tx.send(Ok(chunk)).await.is_err() {
                        // Receiver dropped — client disconnected
                        debug!(
                            provider = %self.provider_name,
                            "Stream chunk receiver dropped, aborting stream"
                        );
                        return Ok(());
                    }

                    if is_final {
                        break;
                    }
                }
                Ok(None) => {
                    // Stream ended without a final-flag chunk; synthesize
                    // a zero-length final chunk so the consumer knows.
                    let chunk = BridgeStreamChunk {
                        data: Vec::new(),
                        sequence,
                        is_final: true,
                    };
                    let _ = chunk_tx.send(Ok(chunk)).await;
                    break;
                }
                Err(e) => {
                    let bridge_err = BridgeError::SdkError(e);
                    warn!(
                        provider = %self.provider_name,
                        error = %bridge_err,
                        "Stream call error"
                    );
                    let _ = chunk_tx
                        .send(Err(BridgeError::CallFailed(bridge_err.to_string())))
                        .await;
                    return Err(bridge_err);
                }
            }
        }

        debug!(
            provider = %self.provider_name,
            chunks = sequence,
            "Stream call completed"
        );
        Ok(())
    }

    /// Initiate a bidirectional streaming call.
    ///
    /// Sets up both forward (provider → gateway) and reverse (gateway → provider)
    /// streaming channels. Forward chunks are sent through `chunk_tx`, and
    /// reverse data is received from `reverse_rx`.
    ///
    /// Must be called from the bridge worker thread because iceoryx2 types
    /// are `!Send`.
    #[instrument(skip(self, payload, metadata, chunk_tx, reverse_rx))]
    pub async fn bidi_stream_call(
        &self,
        skill_id: &str,
        payload: Vec<u8>,
        timeout: Duration,
        metadata: HashMap<String, String>,
        chunk_tx: tokio::sync::mpsc::Sender<BridgeResult<BridgeStreamChunk>>,
        mut reverse_rx: tokio::sync::mpsc::Receiver<BidiReverseMessage>,
    ) -> BridgeResult<()> {
        if !self.connected {
            let err = BridgeError::NotConnected(self.provider_name.clone());
            let _ = chunk_tx
                .send(Err(BridgeError::CallFailed(err.to_string())))
                .await;
            return Err(err);
        }

        let mut bidi_handle = match self
            .consumer
            .invoke_bidi_stream_on_provider_with_metadata(
                &self.provider_name,
                skill_id,
                RawBytes::from(payload),
                timeout,
                laic_core::Metadata::from_string_map(&metadata),
            )
            .await
        {
            Ok(handle) => handle,
            Err(e) => {
                let bridge_err = BridgeError::SdkError(e);
                let _ = chunk_tx
                    .send(Err(BridgeError::CallFailed(bridge_err.to_string())))
                    .await;
                return Err(bridge_err);
            }
        };

        debug!(
            provider = %self.provider_name,
            skill_id = %skill_id,
            "Bidi stream call started"
        );

        let mut sequence: u64 = 0;
        let mut reverse_done = false;

        loop {
            tokio::select! {
                // Forward: IPC chunk from provider → chunk_tx → gateway
                forward_result = bidi_handle.receiver.next() => {
                    match forward_result {
                        Ok(Some(data)) => {
                            let is_final = bidi_handle.receiver.is_finished();
                            let chunk = BridgeStreamChunk {
                                data,
                                sequence,
                                is_final,
                            };
                            sequence += 1;

                            if chunk_tx.send(Ok(chunk)).await.is_err() {
                                debug!(
                                    provider = %self.provider_name,
                                    "Bidi forward chunk receiver dropped, aborting"
                                );
                                break;
                            }

                            if is_final {
                                break;
                            }
                        }
                        Ok(None) => {
                            let chunk = BridgeStreamChunk {
                                data: Vec::new(),
                                sequence,
                                is_final: true,
                            };
                            let _ = chunk_tx.send(Ok(chunk)).await;
                            break;
                        }
                        Err(e) => {
                            let bridge_err = BridgeError::SdkError(e);
                            warn!(
                                provider = %self.provider_name,
                                error = %bridge_err,
                                "Bidi forward stream error"
                            );
                            let _ = chunk_tx
                                .send(Err(BridgeError::CallFailed(bridge_err.to_string())))
                                .await;
                            break;
                        }
                    }
                }

                // Reverse: gateway → reverse_rx → IPC to provider
                reverse_msg = reverse_rx.recv(), if !reverse_done => {
                    match reverse_msg {
                        Some(BidiReverseMessage::Data(data)) => {
                            if let Err(e) = bidi_handle.sender.send(&data) {
                                warn!(
                                    provider = %self.provider_name,
                                    error = %e,
                                    "Failed to send reverse chunk"
                                );
                            }
                        }
                        Some(BidiReverseMessage::End) => {
                            let _ = bidi_handle.sender.close();
                            reverse_done = true;
                        }
                        Some(BidiReverseMessage::Cancel) => {
                            let _ = bidi_handle.sender.cancel();
                            reverse_done = true;
                        }
                        None => {
                            // Gateway side closed the channel
                            let _ = bidi_handle.sender.close();
                            reverse_done = true;
                        }
                    }
                }
            }
        }

        debug!(
            provider = %self.provider_name,
            chunks = sequence,
            "Bidi stream call completed"
        );
        Ok(())
    }

    /// Check if connected
    pub fn is_connected(&self) -> bool {
        self.connected
    }

    /// Get provider name
    pub fn provider_name(&self) -> &str {
        &self.provider_name
    }
}
