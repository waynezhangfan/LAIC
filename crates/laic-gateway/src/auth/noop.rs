//! No-op authenticator — allows all connections.

use super::{AuthResult, Authenticator, Identity};
use std::collections::HashMap;

/// Authenticator that allows all connections without checking credentials.
///
/// Used when authentication is disabled (default development mode).
pub struct NoopAuthenticator;

impl Authenticator for NoopAuthenticator {
    fn authenticate(&self, _metadata: &HashMap<String, String>) -> AuthResult<Identity> {
        Ok(Identity {
            principal: "anonymous".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn noop_allows_empty_metadata() {
        let auth = NoopAuthenticator;
        let result = auth.authenticate(&HashMap::new());
        assert!(result.is_ok());
        assert_eq!(result.unwrap().principal, "anonymous");
    }

    #[test]
    fn noop_allows_any_metadata() {
        let auth = NoopAuthenticator;
        let mut meta = HashMap::new();
        meta.insert("foo".to_string(), "bar".to_string());
        let result = auth.authenticate(&meta);
        assert!(result.is_ok());
    }
}
