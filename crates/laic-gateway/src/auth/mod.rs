//! Authentication module
//!
//! Provides pluggable authentication for Gateway connections.

mod noop;
mod token;

pub use noop::NoopAuthenticator;
pub use token::TokenAuthenticator;

use std::collections::HashMap;

/// Identity established after successful authentication.
#[derive(Debug, Clone)]
pub struct Identity {
    /// Authenticated principal name (e.g. token label, CN from cert).
    pub principal: String,
}

/// Authentication errors.
#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("Unauthorized: {0}")]
    Unauthorized(String),

    #[error("Authentication failed: {0}")]
    Failed(String),
}

/// Result type for authentication operations.
pub type AuthResult<T> = Result<T, AuthError>;

/// Trait for authenticating incoming connections/requests.
///
/// Implementations can check metadata from the first request on a
/// connection.  The Gateway calls `authenticate()` once per
/// connection; subsequent streams on the same connection reuse the
/// established identity.
pub trait Authenticator: Send + Sync {
    /// Authenticate a request using its metadata.
    ///
    /// Returns `Ok(Identity)` on success or `Err(AuthError)` on failure.
    fn authenticate(&self, metadata: &HashMap<String, String>) -> AuthResult<Identity>;
}
