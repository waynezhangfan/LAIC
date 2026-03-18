//! IPC bridge layer

pub mod broadcast_bridge;
pub mod ipc_bridge;
pub mod pool;

pub use broadcast_bridge::BroadcastBridge;
pub use ipc_bridge::{
    BidiReverseMessage, BridgeCallResult, BridgeError, BridgeResult, BridgeStreamChunk, IpcBridge,
    DEFAULT_CALL_TIMEOUT,
};
pub use pool::BridgePool;
