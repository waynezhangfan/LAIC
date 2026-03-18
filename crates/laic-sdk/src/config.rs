//! LAIC SDK Configuration
//!
//! Provides configuration management for LAIC nodes and services.

use laic_core::{LaicError, Result};
use std::path::Path;

/// LAIC configuration
#[derive(Debug, Clone)]
pub struct LaicConfig {
    /// Node name for identification
    pub node_name: String,
    /// Shared memory segment size (bytes)
    pub shared_memory_size: usize,
    /// Maximum number of publishers per node
    pub max_publishers: usize,
    /// Maximum number of subscribers per node
    pub max_subscribers: usize,
    /// Default timeout for operations (milliseconds)
    pub default_timeout_ms: u64,
    /// Enable large blob payload support (P0)
    pub enable_blob_support: bool,
    /// Maximum blob size in bytes (default 64MB)
    pub max_blob_size: u32,
    /// Max concurrent unary calls allowed (0 = unlimited, default: 32)
    pub max_concurrent_calls: u16,
    /// Stream credit window size (0 = use StreamSender::DEFAULT_WINDOW_SIZE, default: 0)
    pub stream_credit_window: u16,
}

impl Default for LaicConfig {
    fn default() -> Self {
        Self {
            node_name: "laic-node".to_string(),
            shared_memory_size: 64 * 1024 * 1024, // 64MB
            max_publishers: 256,
            max_subscribers: 256,
            default_timeout_ms: 5000, // 5 seconds
            enable_blob_support: false,
            max_blob_size: 64 * 1024 * 1024, // 64MB
            max_concurrent_calls: 32,
            stream_credit_window: 0, // use default window size
        }
    }
}

impl LaicConfig {
    /// Create a new configuration with the given node name
    pub fn new(node_name: impl Into<String>) -> Self {
        Self {
            node_name: node_name.into(),
            ..Default::default()
        }
    }

    /// Create configuration from environment variables
    ///
    /// Supported environment variables:
    /// - `LAIC_NODE_NAME`: Node name
    /// - `LAIC_SHM_SIZE`: Shared memory size in bytes
    /// - `LAIC_MAX_PUBLISHERS`: Maximum publishers
    /// - `LAIC_MAX_SUBSCRIBERS`: Maximum subscribers
    /// - `LAIC_TIMEOUT_MS`: Default timeout in milliseconds
    pub fn from_env() -> Result<Self> {
        let mut config = Self::default();

        if let Ok(name) = std::env::var("LAIC_NODE_NAME") {
            config.node_name = name;
        }

        if let Ok(size) = std::env::var("LAIC_SHM_SIZE") {
            config.shared_memory_size = size
                .parse()
                .map_err(|e| LaicError::Config(format!("Invalid LAIC_SHM_SIZE: {}", e)))?;
        }

        if let Ok(max_pub) = std::env::var("LAIC_MAX_PUBLISHERS") {
            config.max_publishers = max_pub
                .parse()
                .map_err(|e| LaicError::Config(format!("Invalid LAIC_MAX_PUBLISHERS: {}", e)))?;
        }

        if let Ok(max_sub) = std::env::var("LAIC_MAX_SUBSCRIBERS") {
            config.max_subscribers = max_sub
                .parse()
                .map_err(|e| LaicError::Config(format!("Invalid LAIC_MAX_SUBSCRIBERS: {}", e)))?;
        }

        if let Ok(timeout) = std::env::var("LAIC_TIMEOUT_MS") {
            config.default_timeout_ms = timeout
                .parse()
                .map_err(|e| LaicError::Config(format!("Invalid LAIC_TIMEOUT_MS: {}", e)))?;
        }

        Ok(config)
    }

    /// Load configuration from a TOML file
    ///
    /// Note: This is a placeholder for future implementation.
    /// Currently returns default config with the node name from the path.
    pub fn from_file(_path: &Path) -> Result<Self> {
        // TODO: Implement TOML parsing when needed
        Ok(Self::default())
    }

    /// Builder-style method to set node name
    pub fn with_node_name(mut self, name: impl Into<String>) -> Self {
        self.node_name = name.into();
        self
    }

    /// Builder-style method to set shared memory size
    pub fn with_shared_memory_size(mut self, size: usize) -> Self {
        self.shared_memory_size = size;
        self
    }

    /// Builder-style method to set default timeout
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.default_timeout_ms = timeout_ms;
        self
    }

    /// Builder-style method to enable blob support
    ///
    /// # P1 Update
    /// With the slice-based blob API, the 256KB limit has been removed.
    /// The max_blob_size can now be set up to 64MB (or higher if needed).
    ///
    /// Note: For payloads > 256KB, use the slice-based API (`SliceBlobPublisher`/`SliceBlobSubscriber`).
    /// The legacy `BlobPublisher<N>`/`BlobSubscriber<N>` still has the 256KB stack limit.
    pub fn with_blob_support(mut self, max_blob_size: u32) -> Self {
        // P1: Remove the 256KB clamp - slice API supports larger sizes
        const MAX_SUPPORTED_BLOB_SIZE: u32 = 64 * 1024 * 1024; // 64MB
        self.enable_blob_support = true;
        self.max_blob_size = max_blob_size.min(MAX_SUPPORTED_BLOB_SIZE);
        if max_blob_size > MAX_SUPPORTED_BLOB_SIZE {
            tracing::warn!(
                requested = max_blob_size,
                actual = MAX_SUPPORTED_BLOB_SIZE,
                "max_blob_size clamped to 64MB"
            );
        }
        self
    }

    /// Builder-style method to configure credit-based flow control
    pub fn with_credit_flow(
        mut self,
        max_concurrent_calls: u16,
        stream_credit_window: u16,
    ) -> Self {
        self.max_concurrent_calls = max_concurrent_calls;
        self.stream_credit_window = stream_credit_window;
        self
    }

    /// Get capabilities based on current configuration
    pub fn capabilities(&self) -> laic_core::Capabilities {
        let mut caps = if self.enable_blob_support {
            laic_core::Capabilities::with_blob_support(self.max_blob_size)
        } else {
            laic_core::Capabilities::default()
        };

        // Enable credit flow control if configured
        if self.max_concurrent_calls > 0 || self.stream_credit_window > 0 {
            caps = caps.with_credit_flow(self.max_concurrent_calls, self.stream_credit_window);
        }

        caps
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = LaicConfig::default();
        assert_eq!(config.node_name, "laic-node");
        assert_eq!(config.shared_memory_size, 64 * 1024 * 1024);
        assert_eq!(config.max_publishers, 256);
        assert_eq!(config.max_subscribers, 256);
    }

    #[test]
    fn test_config_builder() {
        let config = LaicConfig::new("test-node")
            .with_shared_memory_size(128 * 1024 * 1024)
            .with_timeout_ms(10000);

        assert_eq!(config.node_name, "test-node");
        assert_eq!(config.shared_memory_size, 128 * 1024 * 1024);
        assert_eq!(config.default_timeout_ms, 10000);
    }

    #[test]
    fn test_config_new() {
        let config = LaicConfig::new("my-node");
        assert_eq!(config.node_name, "my-node");
        // Other fields should be default
        assert_eq!(config.shared_memory_size, 64 * 1024 * 1024);
    }

    #[test]
    fn test_config_new_with_string() {
        let config = LaicConfig::new(String::from("string-node"));
        assert_eq!(config.node_name, "string-node");
    }

    #[test]
    fn test_config_clone() {
        let config1 = LaicConfig::new("clone-test").with_shared_memory_size(32 * 1024 * 1024);
        let config2 = config1.clone();
        assert_eq!(config1.node_name, config2.node_name);
        assert_eq!(config1.shared_memory_size, config2.shared_memory_size);
    }

    #[test]
    fn test_config_debug() {
        let config = LaicConfig::new("debug-test");
        let debug_str = format!("{:?}", config);
        assert!(debug_str.contains("LaicConfig"));
        assert!(debug_str.contains("debug-test"));
    }

    #[test]
    fn test_config_with_node_name() {
        let config = LaicConfig::default().with_node_name("new-name");
        assert_eq!(config.node_name, "new-name");
    }

    #[test]
    fn test_config_builder_chaining() {
        let config = LaicConfig::default()
            .with_node_name("chained")
            .with_shared_memory_size(16 * 1024 * 1024)
            .with_timeout_ms(1000);

        assert_eq!(config.node_name, "chained");
        assert_eq!(config.shared_memory_size, 16 * 1024 * 1024);
        assert_eq!(config.default_timeout_ms, 1000);
    }

    #[test]
    fn test_config_default_timeout() {
        let config = LaicConfig::default();
        assert_eq!(config.default_timeout_ms, 5000);
    }

    #[test]
    fn test_config_from_file_placeholder() {
        // from_file is a placeholder that returns default config
        let result = LaicConfig::from_file(Path::new("nonexistent.toml"));
        assert!(result.is_ok());
    }

    #[test]
    fn test_config_credit_flow() {
        let config = LaicConfig::new("test").with_credit_flow(64, 32);
        assert_eq!(config.max_concurrent_calls, 64);
        assert_eq!(config.stream_credit_window, 32);
    }

    #[test]
    fn test_config_capabilities_credit() {
        let config = LaicConfig::new("test").with_credit_flow(32, 16);
        let caps = config.capabilities();
        assert!(caps.supports_credit_flow());
        assert_eq!(caps.max_concurrent_calls, 32);
        assert_eq!(caps.stream_credit_window, 16);
    }

    #[test]
    fn test_config_default_credit() {
        let config = LaicConfig::default();
        assert_eq!(config.max_concurrent_calls, 32);
        assert_eq!(config.stream_credit_window, 0);
        // Default config has max_concurrent_calls=32, so credit flow is enabled
        let caps = config.capabilities();
        assert!(caps.supports_credit_flow());
    }
}
