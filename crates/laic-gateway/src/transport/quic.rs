//! QUIC transport implementation using quinn
//!
//! Provides QUIC server and client for remote gateway communication.

#[cfg(any(test, feature = "dangerous-insecure-tls"))]
use crate::transport::tls::ClientTlsConfig;
use crate::transport::tls::{SelfSignedCert, ServerTlsConfig, TlsError};
use quinn::{Connection, Endpoint};
#[cfg(any(test, feature = "dangerous-insecure-tls"))]
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::{debug, info, warn};

/// QUIC transport errors
#[derive(Debug, Error)]
pub enum QuicError {
    #[error("TLS error: {0}")]
    Tls(#[from] TlsError),

    #[error("Connection error: {0}")]
    Connection(#[from] quinn::ConnectionError),

    #[error("Connect error: {0}")]
    Connect(#[from] quinn::ConnectError),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Server not running")]
    NotRunning,

    #[error("Invalid server name: {0}")]
    InvalidServerName(String),

    #[error("Operation timed out")]
    Timeout,

    #[error("Connection failed after {attempts} attempts")]
    MaxRetriesExceeded { attempts: u32 },

    #[error("Too many concurrent connections: limit is {0}")]
    CapacityExceeded(u32),

    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),
}

/// Result type for QUIC operations
pub type QuicResult<T> = Result<T, QuicError>;

/// QUIC server configuration
#[derive(Clone)]
pub struct QuicServerConfig {
    /// Bind address
    pub bind_addr: SocketAddr,
    /// Maximum concurrent connections
    pub max_connections: u32,
}

impl Default for QuicServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:4433".parse().unwrap(),
            max_connections: 100,
        }
    }
}

/// QUIC server for accepting remote connections
pub struct QuicServer {
    endpoint: Endpoint,
    config: QuicServerConfig,
    active_connections: Arc<AtomicU32>,
}

impl QuicServer {
    /// Create a new QUIC server with self-signed certificate (no client auth).
    ///
    /// Convenience wrapper around [`with_tls`](Self::with_tls) for backward
    /// compatibility.
    pub fn new(config: QuicServerConfig, cert: &SelfSignedCert) -> QuicResult<Self> {
        let tls_config = ServerTlsConfig::from_self_signed(cert)?;
        Self::with_tls(config, tls_config)
    }

    /// Create a new QUIC server with a pre-built TLS configuration.
    ///
    /// Use this when you need mTLS or other advanced TLS settings.
    pub fn with_tls(config: QuicServerConfig, tls_config: ServerTlsConfig) -> QuicResult<Self> {
        // Wrap rustls config in quinn's crypto config
        let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls_config.into_inner())
            .map_err(|e| QuicError::Tls(TlsError::InvalidCert(e.to_string())))?;
        let server_config = quinn::ServerConfig::with_crypto(Arc::new(crypto));

        let endpoint = Endpoint::server(server_config, config.bind_addr)?;

        info!("QUIC server bound to {}", config.bind_addr);

        Ok(Self {
            endpoint,
            config,
            active_connections: Arc::new(AtomicU32::new(0)),
        })
    }

    /// Get the local address the server is bound to
    pub fn local_addr(&self) -> QuicResult<SocketAddr> {
        self.endpoint.local_addr().map_err(QuicError::Io)
    }

    /// Get current number of active connections
    pub fn active_connections(&self) -> u32 {
        self.active_connections.load(Ordering::Relaxed)
    }

    /// Release a connection slot (call when connection closes)
    ///
    /// Uses saturating subtraction to prevent underflow if called incorrectly.
    pub fn release_connection(&self) {
        // Use compare_exchange loop for saturating subtraction
        loop {
            let current = self.active_connections.load(Ordering::Relaxed);
            if current == 0 {
                warn!("release_connection called when count is already 0");
                return;
            }
            match self.active_connections.compare_exchange_weak(
                current,
                current - 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(_) => continue, // Retry on contention
            }
        }
    }

    /// Atomically try to reserve a connection slot
    ///
    /// Returns true if slot was reserved, false if at capacity.
    /// This prevents TOCTOU race conditions.
    fn try_reserve_slot(&self) -> bool {
        loop {
            let current = self.active_connections.load(Ordering::Relaxed);
            if current >= self.config.max_connections {
                return false;
            }
            match self.active_connections.compare_exchange_weak(
                current,
                current + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(_) => continue, // Retry on contention
            }
        }
    }

    /// Accept a new incoming connection
    ///
    /// Returns None if endpoint is closed or at capacity.
    /// Caller must call `release_connection()` when the connection closes.
    pub async fn accept(&self) -> Option<Connection> {
        // Atomically reserve a slot first to prevent TOCTOU race
        if !self.try_reserve_slot() {
            warn!(
                "Connection rejected: at capacity ({}/{})",
                self.active_connections(),
                self.config.max_connections
            );
            return None;
        }

        // Slot reserved, now try to accept
        match self.endpoint.accept().await {
            Some(incoming) => match incoming.await {
                Ok(conn) => {
                    debug!(
                        "Accepted connection from {} ({}/{})",
                        conn.remote_address(),
                        self.active_connections(),
                        self.config.max_connections
                    );
                    Some(conn)
                }
                Err(e) => {
                    // Release the reserved slot on failure
                    self.release_connection();
                    warn!("Failed to accept connection: {}", e);
                    None
                }
            },
            None => {
                // Release the reserved slot - endpoint closed
                self.release_connection();
                None
            }
        }
    }

    /// Accept a new incoming connection with timeout
    ///
    /// Caller must call `release_connection()` when the connection closes.
    pub async fn accept_with_timeout(&self, timeout: Duration) -> QuicResult<Connection> {
        // Atomically reserve a slot first to prevent TOCTOU race
        if !self.try_reserve_slot() {
            return Err(QuicError::CapacityExceeded(self.config.max_connections));
        }

        // Slot reserved, now try to accept with timeout
        match tokio::time::timeout(timeout, self.endpoint.accept()).await {
            Ok(Some(incoming)) => match incoming.await {
                Ok(conn) => {
                    debug!(
                        "Accepted connection from {} ({}/{})",
                        conn.remote_address(),
                        self.active_connections(),
                        self.config.max_connections
                    );
                    Ok(conn)
                }
                Err(e) => {
                    self.release_connection();
                    warn!("Failed to accept connection: {}", e);
                    Err(QuicError::Connection(e))
                }
            },
            Ok(None) => {
                self.release_connection();
                Err(QuicError::NotRunning)
            }
            Err(_) => {
                self.release_connection();
                Err(QuicError::Timeout)
            }
        }
    }

    /// Close the server endpoint
    pub fn close(&self) {
        self.endpoint.close(0u32.into(), b"server shutdown");
        info!("QUIC server closed");
    }
}

/// QUIC client for connecting to remote gateways
pub struct QuicClient {
    endpoint: Endpoint,
}

impl QuicClient {
    /// Create a new QUIC client (insecure mode for development)
    ///
    /// # Safety
    /// This completely disables certificate verification!
    /// Only use for development/testing. Never in production.
    #[cfg(any(test, feature = "dangerous-insecure-tls"))]
    pub fn new_insecure() -> QuicResult<Self> {
        let tls_config = ClientTlsConfig::insecure()?;
        Self::from_client_tls(tls_config)
    }

    /// Create a new QUIC client that presents a client certificate (mTLS)
    /// but skips server certificate verification.
    ///
    /// # Safety
    /// Server certificate verification is disabled!
    /// Only use for development/testing.
    #[cfg(any(test, feature = "dangerous-insecure-tls"))]
    pub fn new_insecure_with_client_cert(
        client_cert: CertificateDer<'static>,
        client_key: PrivateKeyDer<'static>,
    ) -> QuicResult<Self> {
        let tls_config = ClientTlsConfig::insecure_with_client_cert(client_cert, client_key)?;
        Self::from_client_tls(tls_config)
    }

    /// Build a QUIC client endpoint from a `ClientTlsConfig`.
    #[cfg(any(test, feature = "dangerous-insecure-tls"))]
    fn from_client_tls(tls_config: ClientTlsConfig) -> QuicResult<Self> {
        // Wrap rustls config in quinn's crypto config
        let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls_config.into_inner())
            .map_err(|e| QuicError::Tls(TlsError::InvalidCert(e.to_string())))?;
        let mut client_config = quinn::ClientConfig::new(Arc::new(crypto));

        // Configure transport parameters
        let mut transport = quinn::TransportConfig::default();
        transport.max_idle_timeout(Some(std::time::Duration::from_secs(30).try_into().unwrap()));
        client_config.transport_config(Arc::new(transport));

        let mut endpoint = Endpoint::client("0.0.0.0:0".parse().unwrap())?;
        endpoint.set_default_client_config(client_config);

        Ok(Self { endpoint })
    }

    /// Connect to a remote QUIC server
    pub async fn connect(&self, addr: SocketAddr, server_name: &str) -> QuicResult<Connection> {
        info!("Connecting to {} ({})", addr, server_name);

        let conn = self.endpoint.connect(addr, server_name)?.await?;

        debug!("Connected to {}", conn.remote_address());
        Ok(conn)
    }

    /// Connect to a remote QUIC server with retry and timeout
    pub async fn connect_with_retry(
        &self,
        addr: SocketAddr,
        server_name: &str,
        timeout: Duration,
        max_retries: u32,
        retry_delay: Duration,
    ) -> QuicResult<Connection> {
        if max_retries == 0 {
            return Err(QuicError::InvalidConfig(
                "max_retries must be at least 1".to_string(),
            ));
        }

        let mut attempts = 0;
        let mut last_error = None;

        while attempts < max_retries {
            attempts += 1;
            info!(
                "Connection attempt {}/{} to {} ({})",
                attempts, max_retries, addr, server_name
            );

            match tokio::time::timeout(timeout, self.connect(addr, server_name)).await {
                Ok(Ok(conn)) => return Ok(conn),
                Ok(Err(e)) => {
                    warn!("Connection attempt {} failed: {}", attempts, e);
                    last_error = Some(e);
                }
                Err(_) => {
                    warn!("Connection attempt {} timed out", attempts);
                    last_error = Some(QuicError::Timeout);
                }
            }

            if attempts < max_retries {
                tokio::time::sleep(retry_delay).await;
            }
        }

        // Return the last error or MaxRetriesExceeded
        match last_error {
            Some(e) => Err(e),
            None => Err(QuicError::MaxRetriesExceeded { attempts }),
        }
    }

    /// Close the client endpoint
    pub fn close(&self) {
        self.endpoint.close(0u32.into(), b"client shutdown");
        info!("QUIC client closed");
    }
}
