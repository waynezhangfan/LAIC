//! LAIC Remote Gateway
//!
//! Cross-machine Provider/Consumer communication via QUIC transport.

pub mod auth;
pub mod bridge;
pub mod config;
pub mod discovery;
pub mod protocol;
pub mod server;
pub mod transport;

pub use protocol::messages;
