//! LAIC SDK - User-facing API for skill development
//!
//! This crate provides the high-level API for building and consuming
//! LAIC skills. It includes:
//!
//! - [`SkillProvider`] - Server-side skill hosting
//! - [`SkillConsumer`] - Client-side skill invocation
//! - [`LaicConfig`] - Configuration management
//! - [`TopicPublisher`] / [`TopicSubscriber`] - 1:N broadcast pub-sub
//!
//! # Example
//!
//! ```ignore
//! use laic_sdk::prelude::*;
//!
//! // Create a skill provider
//! let provider = SkillProvider::new("my-provider")?;
//!
//! // Register a skill handler
//! provider.register(MySkillHandler::new()).await?;
//!
//! // Run the provider
//! provider.run().await?;
//! ```

pub mod config;
pub mod consumer;
pub mod ipc;
pub mod provider;
pub mod topic;
pub mod typed;

// Re-exports from this crate
pub use config::LaicConfig;
pub use consumer::SkillConsumer;
pub use ipc::{
    IpcCapabilities, IpcRequest, IpcResponse, IpcStreamAck, IpcStreamChunk, StandardRequest,
    StandardResponse, DEFAULT_PAYLOAD_SIZE, MAX_CHUNK_PAYLOAD_SIZE, MAX_ERROR_MSG_LEN,
    MAX_SKILL_ID_LEN,
};
pub use provider::{ResponseStatus, SkillHandler, SkillProvider, SkillRequest, SkillResponse};
pub use topic::{
    AsyncEmergencySubscriber, AsyncTopicSubscriber, EmergencyBroadcaster, EmergencySubscriber,
    TopicMessage, TopicPublisher, TopicSubscriber, DEFAULT_EMERGENCY_PAYLOAD_SIZE,
};
pub use typed::{RequestContext, TypedSkillHandler};

// Re-export core types for convenience
pub use laic_core::{
    read_ipc, write_ipc, ArrowSerializable, ContractError, LaicError, Metadata, RawBytes, Result,
    SerializationError, SkillContract, SkillDescriptor, TensorDType, TensorPayload, TransportError,
};

// Re-export transport types for convenience
pub use laic_transport::{list_ipc_services, LaicNode, LaicNodeBuilder};

/// Prelude module for convenient imports
pub mod prelude {
    // SDK types
    pub use crate::config::LaicConfig;
    pub use crate::consumer::{
        BidiStreamHandle, ConsumerStreamSender, SkillConsumer, StreamReceiver,
    };
    pub use crate::provider::{
        BidiStreamingSkillHandler, ResponseStatus, ReverseStreamReceiver, SkillHandler,
        SkillProvider, SkillRequest, SkillResponse, StreamSender, StreamingSkillHandler,
    };
    pub use crate::topic::{
        AsyncEmergencySubscriber, AsyncTopicSubscriber, EmergencyBroadcaster, EmergencySubscriber,
        TopicMessage, TopicPublisher, TopicSubscriber,
    };
    pub use crate::typed::{RequestContext, TypedSkillHandler};

    // Core types
    pub use laic_core::prelude::*;

    // Transport types
    pub use laic_transport::prelude::*;

    // Async trait for implementing handlers
    pub use async_trait::async_trait;
}
