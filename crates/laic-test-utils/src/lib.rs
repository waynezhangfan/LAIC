//! Test utilities for LAIC cross-process testing.
//!
//! This crate provides utilities for spawning and managing provider/consumer
//! processes in integration tests, enabling true cross-process IPC validation.

mod cleanup;
mod gateway;
mod process;
mod service_name;
mod timeout;

pub use cleanup::{cleanup_all_shm, cleanup_shm, list_shm_resources};
pub use gateway::{spawn_gateway, wait_for_gateway_ready, GatewayHandle};
pub use process::{spawn_consumer, spawn_provider, wait_for_provider_ready, ProcessHandle};
pub use service_name::{unique_service_name, unique_service_name_with_prefix};
pub use timeout::TestTimeout;

/// Re-export common test utilities
pub mod prelude {
    pub use crate::cleanup::{cleanup_all_shm, cleanup_shm, list_shm_resources};
    pub use crate::gateway::{spawn_gateway, wait_for_gateway_ready, GatewayHandle};
    pub use crate::process::{
        spawn_consumer, spawn_provider, wait_for_provider_ready, ProcessHandle,
    };
    pub use crate::service_name::{unique_service_name, unique_service_name_with_prefix};
    pub use crate::timeout::TestTimeout;
}
