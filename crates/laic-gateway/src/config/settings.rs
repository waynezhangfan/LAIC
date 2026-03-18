//! Gateway configuration
//!
//! Supports three layers of configuration (highest priority wins):
//! 1. CLI flags
//! 2. Environment variables (`LAIC_GATEWAY_*`)
//! 3. TOML configuration file (`--config <path>`)
//! 4. Built-in defaults

use serde::Deserialize;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

/// Top-level gateway configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct GatewayConfig {
    /// QUIC bind address (e.g. "127.0.0.1:4433").
    #[serde(deserialize_with = "deserialize_socket_addr")]
    pub bind_addr: SocketAddr,

    /// Maximum concurrent QUIC connections.
    pub max_connections: u32,

    /// Idle timeout for route cleanup (seconds in TOML, converted to Duration).
    #[serde(
        rename = "idle_timeout_secs",
        deserialize_with = "deserialize_duration_secs"
    )]
    pub idle_timeout: Duration,

    /// Periodic cleanup interval (seconds in TOML, converted to Duration).
    #[serde(
        rename = "cleanup_interval_secs",
        deserialize_with = "deserialize_duration_secs"
    )]
    pub cleanup_interval: Duration,

    /// Graceful shutdown timeout (seconds in TOML, converted to Duration).
    /// After receiving a shutdown signal, the gateway waits this long for
    /// in-flight requests to complete before forcing shutdown.
    #[serde(
        rename = "shutdown_timeout_secs",
        deserialize_with = "deserialize_duration_secs"
    )]
    pub shutdown_timeout: Duration,

    /// TLS configuration.
    #[serde(default)]
    pub tls: TlsConfig,

    /// Authentication configuration.
    #[serde(default)]
    pub auth: AuthConfig,

    /// Optional Prometheus metrics endpoint bind address.
    ///
    /// When set, the gateway exposes a `/metrics` HTTP endpoint at this
    /// address.  Requires the `prometheus` feature flag at compile time.
    /// Example: `"127.0.0.1:9090"`.
    #[serde(default, deserialize_with = "deserialize_optional_socket_addr")]
    pub metrics_bind: Option<SocketAddr>,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:4433".parse().unwrap(),
            max_connections: 100,
            idle_timeout: Duration::from_secs(300),
            cleanup_interval: Duration::from_secs(60),
            shutdown_timeout: Duration::from_secs(30),
            tls: TlsConfig::default(),
            auth: AuthConfig::default(),
            metrics_bind: None,
        }
    }
}

impl GatewayConfig {
    /// Load configuration from a TOML file.
    pub fn from_toml_file(path: &std::path::Path) -> Result<Self, ConfigError> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| ConfigError::FileRead(path.to_path_buf(), e))?;
        toml::from_str(&content).map_err(ConfigError::Parse)
    }

    /// Apply environment variable overrides.
    ///
    /// Supported variables:
    /// - `LAIC_GATEWAY_BIND` → bind_addr
    /// - `LAIC_GATEWAY_MAX_CONNECTIONS` → max_connections
    /// - `LAIC_GATEWAY_IDLE_TIMEOUT` → idle_timeout (seconds)
    /// - `LAIC_GATEWAY_CLEANUP_INTERVAL` → cleanup_interval (seconds)
    /// - `LAIC_GATEWAY_SHUTDOWN_TIMEOUT` → shutdown_timeout (seconds)
    /// - `LAIC_GATEWAY_METRICS_BIND` → metrics_bind
    /// - `LAIC_GATEWAY_CLIENT_CA_PATH` → tls.client_ca_path
    /// - `LAIC_GATEWAY_REQUIRE_CLIENT_CERT` → tls.require_client_cert
    pub fn apply_env_overrides(&mut self) {
        if let Ok(val) = std::env::var("LAIC_GATEWAY_BIND") {
            if let Ok(addr) = val.parse::<SocketAddr>() {
                self.bind_addr = addr;
            }
        }
        if let Ok(val) = std::env::var("LAIC_GATEWAY_MAX_CONNECTIONS") {
            if let Ok(n) = val.parse::<u32>() {
                self.max_connections = n;
            }
        }
        if let Ok(val) = std::env::var("LAIC_GATEWAY_IDLE_TIMEOUT") {
            if let Ok(secs) = val.parse::<u64>() {
                self.idle_timeout = Duration::from_secs(secs);
            }
        }
        if let Ok(val) = std::env::var("LAIC_GATEWAY_CLEANUP_INTERVAL") {
            if let Ok(secs) = val.parse::<u64>() {
                self.cleanup_interval = Duration::from_secs(secs);
            }
        }
        if let Ok(val) = std::env::var("LAIC_GATEWAY_SHUTDOWN_TIMEOUT") {
            if let Ok(secs) = val.parse::<u64>() {
                self.shutdown_timeout = Duration::from_secs(secs);
            }
        }
        if let Ok(val) = std::env::var("LAIC_GATEWAY_METRICS_BIND") {
            if let Ok(addr) = val.parse::<SocketAddr>() {
                self.metrics_bind = Some(addr);
            }
        }
        if let Ok(val) = std::env::var("LAIC_GATEWAY_CLIENT_CA_PATH") {
            self.tls.client_ca_path = Some(PathBuf::from(val));
        }
        if let Ok(val) = std::env::var("LAIC_GATEWAY_REQUIRE_CLIENT_CERT") {
            if let Ok(b) = val.parse::<bool>() {
                self.tls.require_client_cert = b;
            }
        }
    }
}

/// TLS configuration.
///
/// When `cert_path` and `key_path` are both set, the gateway loads
/// certificates from disk.  Otherwise, a self-signed certificate is
/// generated at startup (suitable for development).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TlsConfig {
    /// Path to PEM-encoded server certificate.
    pub cert_path: Option<PathBuf>,

    /// Path to PEM-encoded private key (PKCS#8 or PKCS#1).
    pub key_path: Option<PathBuf>,

    /// Subject Alternative Names for self-signed certificate generation.
    /// Defaults to `["localhost", "127.0.0.1", "::1"]`.
    #[serde(default = "default_san")]
    pub subject_alt_names: Vec<String>,

    /// Path to PEM-encoded CA certificate for client verification (mTLS).
    /// When set, the gateway verifies client certificates signed by this CA.
    pub client_ca_path: Option<PathBuf>,

    /// Require a valid client certificate for mTLS.
    /// When `false` (default), client certs are verified if presented but
    /// unauthenticated clients are still allowed.
    /// When `true`, the TLS handshake fails without a valid client cert.
    #[serde(default)]
    pub require_client_cert: bool,
}

impl TlsConfig {
    /// Whether to use file-based certificates instead of self-signed.
    pub fn use_file_certs(&self) -> bool {
        self.cert_path.is_some() && self.key_path.is_some()
    }

    /// Whether mTLS client verification is enabled.
    pub fn has_client_ca(&self) -> bool {
        self.client_ca_path.is_some()
    }
}

fn default_san() -> Vec<String> {
    vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ]
}

/// Authentication configuration.
///
/// When `tokens` is empty, authentication is disabled (NoopAuthenticator).
/// When `tokens` contains one or more entries, TokenAuthenticator is used.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct AuthConfig {
    /// Pre-shared authentication tokens.
    ///
    /// When non-empty, clients must include `auth_token` in their
    /// request metadata matching one of these values.
    /// Comparison uses constant-time equality to prevent timing attacks.
    pub tokens: Vec<String>,
}

impl AuthConfig {
    /// Whether authentication is enabled.
    pub fn is_enabled(&self) -> bool {
        !self.tokens.is_empty()
    }
}

/// Configuration errors.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("Failed to read config file {0}: {1}")]
    FileRead(PathBuf, std::io::Error),

    #[error("Failed to parse config: {0}")]
    Parse(#[from] toml::de::Error),

    #[error("Invalid TLS configuration: {0}")]
    Tls(String),
}

// ---------------------------------------------------------------------------
// Serde helpers
// ---------------------------------------------------------------------------

fn deserialize_socket_addr<'de, D>(de: D) -> Result<SocketAddr, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(de)?;
    s.parse::<SocketAddr>().map_err(serde::de::Error::custom)
}

fn deserialize_duration_secs<'de, D>(de: D) -> Result<Duration, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let secs = u64::deserialize(de)?;
    Ok(Duration::from_secs(secs))
}

fn deserialize_optional_socket_addr<'de, D>(de: D) -> Result<Option<SocketAddr>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<String> = Option::deserialize(de)?;
    match opt {
        Some(s) => s
            .parse::<SocketAddr>()
            .map(Some)
            .map_err(serde::de::Error::custom),
        None => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = GatewayConfig::default();
        assert_eq!(config.bind_addr, "127.0.0.1:4433".parse().unwrap());
        assert_eq!(config.max_connections, 100);
        assert_eq!(config.idle_timeout, Duration::from_secs(300));
        assert_eq!(config.cleanup_interval, Duration::from_secs(60));
        assert_eq!(config.shutdown_timeout, Duration::from_secs(30));
        assert!(!config.tls.use_file_certs());
        assert!(config.metrics_bind.is_none());
    }

    #[test]
    fn test_toml_parse_full() {
        let toml = r#"
bind_addr = "0.0.0.0:5555"
max_connections = 200
idle_timeout_secs = 600
cleanup_interval_secs = 120
shutdown_timeout_secs = 60

[tls]
cert_path = "/etc/laic/server.pem"
key_path = "/etc/laic/server.key"
subject_alt_names = ["my-host.example.com"]
"#;
        let config: GatewayConfig = toml::from_str(toml).unwrap();
        assert_eq!(
            config.bind_addr,
            "0.0.0.0:5555".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(config.max_connections, 200);
        assert_eq!(config.idle_timeout, Duration::from_secs(600));
        assert_eq!(config.cleanup_interval, Duration::from_secs(120));
        assert_eq!(config.shutdown_timeout, Duration::from_secs(60));
        assert!(config.tls.use_file_certs());
        assert_eq!(
            config.tls.cert_path.unwrap().to_str().unwrap(),
            "/etc/laic/server.pem"
        );
    }

    #[test]
    fn test_toml_parse_minimal() {
        let toml = r#"
bind_addr = "192.168.1.1:8443"
"#;
        let config: GatewayConfig = toml::from_str(toml).unwrap();
        assert_eq!(
            config.bind_addr,
            "192.168.1.1:8443".parse::<SocketAddr>().unwrap()
        );
        // All other fields should be defaults
        assert_eq!(config.max_connections, 100);
        assert_eq!(config.shutdown_timeout, Duration::from_secs(30));
        assert!(!config.tls.use_file_certs());
    }

    #[test]
    fn test_toml_parse_empty() {
        let config: GatewayConfig = toml::from_str("").unwrap();
        assert_eq!(config.bind_addr, "127.0.0.1:4433".parse().unwrap());
    }

    #[test]
    fn test_env_overrides() {
        let mut config = GatewayConfig::default();

        // Temporarily set env vars
        std::env::set_var("LAIC_GATEWAY_BIND", "0.0.0.0:9999");
        std::env::set_var("LAIC_GATEWAY_MAX_CONNECTIONS", "500");
        std::env::set_var("LAIC_GATEWAY_SHUTDOWN_TIMEOUT", "120");

        config.apply_env_overrides();

        assert_eq!(
            config.bind_addr,
            "0.0.0.0:9999".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(config.max_connections, 500);
        assert_eq!(config.shutdown_timeout, Duration::from_secs(120));

        // Clean up
        std::env::remove_var("LAIC_GATEWAY_BIND");
        std::env::remove_var("LAIC_GATEWAY_MAX_CONNECTIONS");
        std::env::remove_var("LAIC_GATEWAY_SHUTDOWN_TIMEOUT");
    }

    #[test]
    fn test_tls_config_defaults() {
        let tls = TlsConfig::default();
        assert!(tls.cert_path.is_none());
        assert!(tls.key_path.is_none());
        assert!(!tls.use_file_certs());
        assert!(!tls.has_client_ca());
        assert!(!tls.require_client_cert);
        // subject_alt_names defaults from default_san()
    }

    #[test]
    fn test_toml_parse_mtls_config() {
        let toml = r#"
[tls]
client_ca_path = "/etc/laic/client-ca.pem"
require_client_cert = true
"#;
        let config: GatewayConfig = toml::from_str(toml).unwrap();
        assert!(config.tls.has_client_ca());
        assert_eq!(
            config.tls.client_ca_path.unwrap().to_str().unwrap(),
            "/etc/laic/client-ca.pem"
        );
        assert!(config.tls.require_client_cert);
    }

    #[test]
    fn test_default_no_mtls() {
        let config: GatewayConfig = toml::from_str("").unwrap();
        assert!(!config.tls.has_client_ca());
        assert!(!config.tls.require_client_cert);
    }

    #[test]
    fn test_metrics_bind_toml_parse() {
        let toml = r#"
metrics_bind = "127.0.0.1:9090"
"#;
        let config: GatewayConfig = toml::from_str(toml).unwrap();
        assert_eq!(
            config.metrics_bind,
            Some("127.0.0.1:9090".parse::<SocketAddr>().unwrap())
        );
    }

    #[test]
    fn test_metrics_bind_env_override() {
        let mut config = GatewayConfig::default();
        assert!(config.metrics_bind.is_none());

        std::env::set_var("LAIC_GATEWAY_METRICS_BIND", "0.0.0.0:9191");
        config.apply_env_overrides();
        assert_eq!(
            config.metrics_bind,
            Some("0.0.0.0:9191".parse::<SocketAddr>().unwrap())
        );

        std::env::remove_var("LAIC_GATEWAY_METRICS_BIND");
    }

    #[test]
    fn test_cleanup_interval_env_override() {
        let mut config = GatewayConfig::default();
        assert_eq!(config.cleanup_interval, Duration::from_secs(60));

        std::env::set_var("LAIC_GATEWAY_CLEANUP_INTERVAL", "30");
        config.apply_env_overrides();
        assert_eq!(config.cleanup_interval, Duration::from_secs(30));

        std::env::remove_var("LAIC_GATEWAY_CLEANUP_INTERVAL");
    }

    #[test]
    fn test_mtls_env_overrides() {
        let mut config = GatewayConfig::default();
        assert!(!config.tls.has_client_ca());
        assert!(!config.tls.require_client_cert);

        std::env::set_var("LAIC_GATEWAY_CLIENT_CA_PATH", "/tmp/test-ca.pem");
        std::env::set_var("LAIC_GATEWAY_REQUIRE_CLIENT_CERT", "true");
        config.apply_env_overrides();

        assert!(config.tls.has_client_ca());
        assert_eq!(
            config.tls.client_ca_path.unwrap().to_str().unwrap(),
            "/tmp/test-ca.pem"
        );
        assert!(config.tls.require_client_cert);

        std::env::remove_var("LAIC_GATEWAY_CLIENT_CA_PATH");
        std::env::remove_var("LAIC_GATEWAY_REQUIRE_CLIENT_CERT");
    }
}
