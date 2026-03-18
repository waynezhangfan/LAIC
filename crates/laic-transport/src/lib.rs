//! LAIC Transport - Zero-copy IPC transport layer
//!
//! This crate provides the transport layer for LAIC, built on top of Iceoryx2.
//! It offers zero-copy message passing via shared memory.
//!
//! # Architecture
//!
//! - [`LaicNode`] - Entry point for all IPC operations
//! - [`LaicPublisher`] - Zero-copy message publishing
//! - [`LaicSubscriber`] - Zero-copy message receiving
//! - [`LaicNotifier`] / [`LaicListener`] - Event notification
//! - [`AsyncSubscriber`] / [`AsyncListener`] - Tokio integration
//! - [`BlobPool`] - Large payload shared memory pool (P0)

pub mod async_bridge;
pub mod blob_pool;
pub mod event;
pub mod node;
pub mod publisher;
pub mod service;
pub mod subscriber;

// Re-exports
pub use async_bridge::{AsyncListener, AsyncSubscriber};
pub use blob_pool::{
    blob_service_name_from_ref, BlobData, BlobPool, BlobPoolConfig, BlobPoolStats, BlobPublisher,
    BlobSubscriber, LargeBlobData, SliceBlobPublisher, SliceBlobSubscriber, StandardBlobData,
};
pub use event::{LaicListener, LaicNotifier};
pub use node::{list_ipc_services, LaicNode, LaicNodeBuilder};
pub use publisher::LaicPublisher;
pub use service::{ServiceName, ShmSafe};
pub use subscriber::LaicSubscriber;

/// Prelude module for convenient imports.
pub mod prelude {
    pub use crate::async_bridge::{AsyncListener, AsyncSubscriber};
    pub use crate::event::{LaicListener, LaicNotifier};
    pub use crate::node::{LaicNode, LaicNodeBuilder};
    pub use crate::publisher::LaicPublisher;
    pub use crate::service::{ServiceName, ShmSafe};
    pub use crate::subscriber::LaicSubscriber;

    // Re-export core types for convenience
    pub use laic_core::prelude::*;
}
