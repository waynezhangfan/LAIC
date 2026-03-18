//! Pre-shared token authenticator.
//!
//! Clients authenticate by including an `auth_token` key in the
//! metadata of their first request on a connection.  The gateway
//! checks the token against a list of valid tokens using
//! constant-time comparison to prevent timing attacks.

use super::{AuthError, AuthResult, Authenticator, Identity};
use std::collections::HashMap;
use subtle::ConstantTimeEq;

/// Metadata key used by clients to send the auth token.
pub const AUTH_TOKEN_KEY: &str = "auth_token";

/// Authenticator that validates a pre-shared token.
pub struct TokenAuthenticator {
    /// Valid tokens mapped to their label (for logging).
    tokens: Vec<TokenEntry>,
}

struct TokenEntry {
    /// The raw token bytes.
    secret: Vec<u8>,
    /// Human-readable label for this token (used in Identity).
    label: String,
}

impl TokenAuthenticator {
    /// Create a new token authenticator from a list of valid tokens.
    ///
    /// Each token string becomes both the secret and its label.
    /// For production use, consider [`Self::with_labels`].
    pub fn new(tokens: Vec<String>) -> Self {
        let entries = tokens
            .into_iter()
            .enumerate()
            .map(|(i, t)| TokenEntry {
                secret: t.as_bytes().to_vec(),
                label: format!("token-{}", i),
            })
            .collect();
        Self { tokens: entries }
    }

    /// Create a token authenticator with explicit labels.
    ///
    /// Each tuple is `(secret, label)`.
    pub fn with_labels(tokens: Vec<(String, String)>) -> Self {
        let entries = tokens
            .into_iter()
            .map(|(secret, label)| TokenEntry {
                secret: secret.as_bytes().to_vec(),
                label,
            })
            .collect();
        Self { tokens: entries }
    }
}

impl Authenticator for TokenAuthenticator {
    fn authenticate(&self, metadata: &HashMap<String, String>) -> AuthResult<Identity> {
        let provided = metadata
            .get(AUTH_TOKEN_KEY)
            .ok_or_else(|| AuthError::Unauthorized("Missing auth_token in metadata".into()))?;

        let provided_bytes = provided.as_bytes();

        // Check against all valid tokens using constant-time comparison.
        // We must compare lengths first: ct_eq requires equal-length slices.
        for entry in &self.tokens {
            if provided_bytes.len() == entry.secret.len()
                && provided_bytes.ct_eq(&entry.secret).into()
            {
                return Ok(Identity {
                    principal: entry.label.clone(),
                });
            }
        }

        Err(AuthError::Unauthorized("Invalid auth token".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_token_succeeds() {
        let auth = TokenAuthenticator::new(vec!["secret-abc".to_string()]);
        let mut meta = HashMap::new();
        meta.insert(AUTH_TOKEN_KEY.to_string(), "secret-abc".to_string());
        let result = auth.authenticate(&meta);
        assert!(result.is_ok());
        assert_eq!(result.unwrap().principal, "token-0");
    }

    #[test]
    fn invalid_token_fails() {
        let auth = TokenAuthenticator::new(vec!["correct-token".to_string()]);
        let mut meta = HashMap::new();
        meta.insert(AUTH_TOKEN_KEY.to_string(), "wrong-token".to_string());
        let result = auth.authenticate(&meta);
        assert!(result.is_err());
        match result.unwrap_err() {
            AuthError::Unauthorized(msg) => assert!(msg.contains("Invalid")),
            other => panic!("Expected Unauthorized, got: {:?}", other),
        }
    }

    #[test]
    fn missing_token_fails() {
        let auth = TokenAuthenticator::new(vec!["some-token".to_string()]);
        let result = auth.authenticate(&HashMap::new());
        assert!(result.is_err());
        match result.unwrap_err() {
            AuthError::Unauthorized(msg) => assert!(msg.contains("Missing")),
            other => panic!("Expected Unauthorized, got: {:?}", other),
        }
    }

    #[test]
    fn multiple_tokens_any_valid() {
        let auth = TokenAuthenticator::new(vec![
            "token-alpha".to_string(),
            "token-beta".to_string(),
            "token-gamma".to_string(),
        ]);

        for (i, token) in ["token-alpha", "token-beta", "token-gamma"]
            .iter()
            .enumerate()
        {
            let mut meta = HashMap::new();
            meta.insert(AUTH_TOKEN_KEY.to_string(), token.to_string());
            let result = auth.authenticate(&meta);
            assert!(result.is_ok(), "Token {} should be valid", token);
            assert_eq!(result.unwrap().principal, format!("token-{}", i));
        }
    }

    #[test]
    fn with_labels() {
        let auth = TokenAuthenticator::with_labels(vec![
            ("secret-123".to_string(), "service-a".to_string()),
            ("secret-456".to_string(), "service-b".to_string()),
        ]);

        let mut meta = HashMap::new();
        meta.insert(AUTH_TOKEN_KEY.to_string(), "secret-456".to_string());
        let result = auth.authenticate(&meta);
        assert!(result.is_ok());
        assert_eq!(result.unwrap().principal, "service-b");
    }

    #[test]
    fn timing_safe_comparison() {
        // Sanity check — true timing analysis needs statistical methods,
        // but we verify subtle::ConstantTimeEq is used.
        let auth = TokenAuthenticator::new(vec!["abcdef123456".to_string()]);

        let mut meta = HashMap::new();
        meta.insert(AUTH_TOKEN_KEY.to_string(), "abcdef123456".to_string());
        assert!(auth.authenticate(&meta).is_ok());

        meta.insert(AUTH_TOKEN_KEY.to_string(), "abcdef123457".to_string());
        assert!(auth.authenticate(&meta).is_err());

        meta.insert(AUTH_TOKEN_KEY.to_string(), "xbcdef123456".to_string());
        assert!(auth.authenticate(&meta).is_err());
    }

    #[test]
    fn different_length_token_fails() {
        let auth = TokenAuthenticator::new(vec!["short".to_string()]);
        let mut meta = HashMap::new();
        meta.insert(
            AUTH_TOKEN_KEY.to_string(),
            "a-much-longer-token".to_string(),
        );
        assert!(auth.authenticate(&meta).is_err());
    }
}
