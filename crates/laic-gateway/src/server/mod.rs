//! Server layer - Gateway and request handling

pub mod blob;
pub mod blob_store;
pub mod gateway;
pub mod handler;
pub mod metrics;
pub mod router;
pub mod stream;

pub use blob::{BlobDirection, BlobError, BlobManager, BlobResult, BlobTransferState};
pub use blob_store::{BlobStoreError, BlobStoreResult, GatewayBlobStore};
pub use gateway::{Gateway, GatewayError, GatewayResult};
// GatewayConfig is defined in crate::config, re-export here for backward compatibility
pub use crate::config::GatewayConfig;
pub use handler::{handle_request, HandlerError};
pub use router::{Router, RouterError, RouterResult, SkillRoute};
pub use stream::{
    StreamDirection, StreamError, StreamManager, StreamResult, StreamState, DEFAULT_INITIAL_CREDIT,
};
