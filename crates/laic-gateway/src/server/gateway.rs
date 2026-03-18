//! Gateway main logic
//!
//! Bridges remote QUIC clients to local iceoryx2 providers.

use crate::auth::{Authenticator, NoopAuthenticator, TokenAuthenticator};
use crate::bridge::{
    BidiReverseMessage, BridgeError, BridgePool, BroadcastBridge, DEFAULT_CALL_TIMEOUT,
};
use crate::config::GatewayConfig;
use crate::discovery::ServiceRegistry;
use crate::protocol::messages::{
    blob_request::Action as BlobAction, blob_response::Payload as BlobPayload,
    control_request::Action as ControlAction, control_response::Payload as ControlPayload,
    request::Payload as RequestPayload, response::Payload as ResponsePayload,
    stream_request::Action as StreamAction, stream_response::Payload as StreamPayload,
    BlobDeleteResponse, BlobDownloadResponse, BlobResponse, BlobUploadChunkAck, BlobUploadEndAck,
    BlobUploadStartAck, CallResponse, Capabilities, ControlResponse, ErrorCode, ErrorResponse,
    PongResponse, Request, Response, ServiceDiscoveryResponse, ServiceInfo, ServiceStatus,
    StreamChunk, StreamEndAck, StreamResponse, StreamStartAck, Timestamp,
};
use crate::protocol::{process_handshake, HandshakeContext, HandshakeError};
use crate::server::{BlobManager, GatewayBlobStore, Router, StreamManager};
use crate::transport::{
    peer_cert_fingerprint, QuicServer, QuicServerConfig, SelfSignedCert, ServerTlsConfig,
};
use laic_core::{ContractError, LaicError};
use prost::Message;
use quinn::{Connection, RecvStream, SendStream};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::{RwLock, Semaphore};
use tracing::{debug, info, warn};

/// Gateway errors
#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("Transport error: {0}")]
    Transport(String),

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("Bridge error: {0}")]
    Bridge(#[from] BridgeError),

    #[error("Already running")]
    AlreadyRunning,

    #[error("Request timeout")]
    RequestTimeout,

    #[error("Response too large: {size} > {max}")]
    ResponseTooLarge { size: usize, max: usize },
}

/// Result type for gateway operations
pub type GatewayResult<T> = std::result::Result<T, GatewayError>;

/// Default timeout for reading a request from the stream
const REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Default maximum concurrent unary calls allowed through the gateway.
const DEFAULT_MAX_CONCURRENT_CALLS: usize = 100;

/// Mutable server state protected by a std::sync::Mutex.
///
/// Only `server` and `cert` require interior mutability; every other Gateway
/// field is either config (immutable after construction) or already wrapped
/// in Arc<Atomic*>.  We use std::sync::Mutex (not tokio) because the lock is
/// held for microsecond-scale field assignments with no `.await` inside.
struct ServerState {
    server: Option<Arc<QuicServer>>,
    cert: Option<SelfSignedCert>,
}

/// Cancel-safe message reader for QUIC recv streams.
///
/// Unlike [`Gateway::read_request()`] which uses two sequential
/// `read_exact()` calls (and loses partial state on cancellation),
/// `MessageReader` persists its read progress across cancellations,
/// making it safe to use inside `tokio::select!` branches.
///
/// Only needed for `try_read_client_message` which runs under select!.
/// Non-select call sites (initial request read, blob upload loop) can
/// continue using `read_request()` directly.
struct MessageReader {
    /// Buffer for the 4-byte length prefix.
    len_buf: [u8; 4],
    /// Number of bytes filled in `len_buf`.
    len_filled: usize,
    /// Message body buffer (allocated after length is known).
    body_buf: Vec<u8>,
    /// Number of bytes filled in `body_buf`.
    body_filled: usize,
    /// Decoded body length (set once `len_buf` is fully read).
    body_len: Option<usize>,
}

impl MessageReader {
    fn new() -> Self {
        Self {
            len_buf: [0u8; 4],
            len_filled: 0,
            body_buf: Vec::new(),
            body_filled: 0,
            body_len: None,
        }
    }

    /// Read the next length-prefixed protobuf Request from the stream.
    ///
    /// Cancel-safe: if the future is dropped mid-read, the next call
    /// resumes from the exact byte where it left off.
    async fn read_next(&mut self, recv: &mut RecvStream) -> GatewayResult<Request> {
        // Phase 1: Read length prefix (may resume from partial).
        if self.body_len.is_none() {
            while self.len_filled < 4 {
                match recv.read(&mut self.len_buf[self.len_filled..]).await {
                    Ok(Some(n)) if n > 0 => {
                        self.len_filled += n;
                    }
                    Ok(_) => {
                        // Stream closed (None or zero bytes)
                        self.reset();
                        return Err(GatewayError::Transport(
                            "Stream closed during length read".to_string(),
                        ));
                    }
                    Err(e) => {
                        self.reset();
                        return Err(GatewayError::Transport(format!("Read length error: {}", e)));
                    }
                }
            }

            let len = u32::from_be_bytes(self.len_buf) as usize;
            if len > crate::protocol::MAX_MESSAGE_SIZE {
                self.reset();
                return Err(GatewayError::Protocol(format!(
                    "Message too large: {} > {}",
                    len,
                    crate::protocol::MAX_MESSAGE_SIZE
                )));
            }

            self.body_buf = vec![0u8; len];
            self.body_len = Some(len);
        }

        // Phase 2: Read body (may resume from partial).
        let body_len = self.body_len.unwrap();
        while self.body_filled < body_len {
            match recv.read(&mut self.body_buf[self.body_filled..]).await {
                Ok(Some(n)) if n > 0 => {
                    self.body_filled += n;
                }
                Ok(_) => {
                    self.reset();
                    return Err(GatewayError::Transport(
                        "Stream closed during body read".to_string(),
                    ));
                }
                Err(e) => {
                    self.reset();
                    return Err(GatewayError::Transport(format!("Read body error: {}", e)));
                }
            }
        }

        // Phase 3: Decode protobuf and reset state for next message.
        let request = match Request::decode(&self.body_buf[..]) {
            Ok(r) => r,
            Err(e) => {
                self.reset();
                return Err(GatewayError::Protocol(format!("Decode error: {}", e)));
            }
        };
        self.reset();
        Ok(request)
    }

    /// Reset internal state for the next message.
    fn reset(&mut self) {
        self.len_filled = 0;
        self.body_buf = Vec::new();
        self.body_filled = 0;
        self.body_len = None;
    }
}

/// Gateway server that bridges remote QUIC clients to local providers
pub struct Gateway {
    /// Configuration
    config: GatewayConfig,
    /// Mutable server state (server handle + TLS cert)
    state: Mutex<ServerState>,
    /// Service router
    router: Arc<Router>,
    /// Stream manager
    stream_manager: Arc<StreamManager>,
    /// Blob manager
    blob_manager: Arc<BlobManager>,
    /// In-memory blob data store
    blob_store: Arc<GatewayBlobStore>,
    /// IPC bridge connection pool
    bridge_pool: Arc<BridgePool>,
    /// Broadcast bridge for remote-to-local topic publishing
    broadcast_bridge: Arc<BroadcastBridge>,
    /// Service discovery registry
    service_registry: Arc<ServiceRegistry>,
    /// Skill-to-provider mapping for transparent routing (P11).
    /// Periodically refreshed from per-skill registry markers.
    skill_map: Arc<RwLock<HashMap<String, String>>>,
    /// Request authenticator
    authenticator: Arc<dyn Authenticator>,
    /// Running flag
    running: Arc<AtomicBool>,
    /// Connection counter
    connection_counter: Arc<AtomicU64>,
    /// Semaphore for limiting concurrent unary calls
    call_semaphore: Arc<Semaphore>,
}

impl Gateway {
    /// Create a new gateway with the given configuration
    pub fn new(config: GatewayConfig) -> Self {
        let authenticator: Arc<dyn Authenticator> = if config.auth.is_enabled() {
            Arc::new(TokenAuthenticator::new(config.auth.tokens.clone()))
        } else {
            Arc::new(NoopAuthenticator)
        };

        let max_streams = config.max_connections as usize;
        Self {
            config,
            state: Mutex::new(ServerState {
                server: None,
                cert: None,
            }),
            router: Arc::new(Router::new()),
            stream_manager: Arc::new(StreamManager::with_max_streams(max_streams)),
            blob_manager: Arc::new(BlobManager::new()),
            blob_store: Arc::new(GatewayBlobStore::new()),
            bridge_pool: Arc::new(BridgePool::new()),
            broadcast_bridge: Arc::new(BroadcastBridge::new()),
            service_registry: Arc::new(ServiceRegistry::default()),
            skill_map: Arc::new(RwLock::new(HashMap::new())),
            authenticator,
            running: Arc::new(AtomicBool::new(false)),
            connection_counter: Arc::new(AtomicU64::new(0)),
            call_semaphore: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_CALLS)),
        }
    }

    /// Create a new gateway with default configuration
    pub fn with_defaults() -> Self {
        Self::new(GatewayConfig::default())
    }

    /// Get the bind address
    pub fn bind_addr(&self) -> SocketAddr {
        self.config.bind_addr
    }

    /// Check if the gateway is running
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    /// Get the router (for testing)
    pub fn router(&self) -> &Arc<Router> {
        &self.router
    }

    /// Start the gateway server
    ///
    /// Holds `Mutex<ServerState>` for the entire operation (check → create →
    /// store → set running) so that concurrent `start()` or `stop()` calls
    /// are fully serialized.  Cert generation and server binding are sync and
    /// take only tens of milliseconds — acceptable for a lifecycle method.
    pub async fn start(&self) -> GatewayResult<()> {
        let mut state = self.state.lock().expect("ServerState lock poisoned");

        if state.server.is_some() {
            return Err(GatewayError::AlreadyRunning);
        }

        // Set up TLS certificate: load from files if configured, otherwise
        // generate a self-signed cert for development.
        let cert = if self.config.tls.use_file_certs() {
            let cert_path = self.config.tls.cert_path.as_ref().unwrap();
            let key_path = self.config.tls.key_path.as_ref().unwrap();

            let cert_pem = std::fs::read(cert_path)
                .map_err(|e| GatewayError::Transport(format!("Failed to read cert: {}", e)))?;
            let key_pem = std::fs::read(key_path)
                .map_err(|e| GatewayError::Transport(format!("Failed to read key: {}", e)))?;

            SelfSignedCert::from_pem(&cert_pem, &key_pem)
                .map_err(|e| GatewayError::Transport(e.to_string()))?
        } else {
            let sans = if self.config.tls.subject_alt_names.is_empty() {
                vec![
                    "localhost".to_string(),
                    "127.0.0.1".to_string(),
                    "::1".to_string(),
                ]
            } else {
                self.config.tls.subject_alt_names.clone()
            };
            SelfSignedCert::generate(sans).map_err(|e| GatewayError::Transport(e.to_string()))?
        };

        info!(
            fingerprint = %cert.fingerprint_hex(),
            "Generated self-signed certificate"
        );

        // Create QUIC server config
        let quic_config = QuicServerConfig {
            bind_addr: self.config.bind_addr,
            max_connections: self.config.max_connections,
        };

        // Build TLS configuration (with optional mTLS)
        let client_ca_pem = if let Some(ref ca_path) = self.config.tls.client_ca_path {
            let pem = std::fs::read(ca_path)
                .map_err(|e| GatewayError::Transport(format!("Failed to read client CA: {}", e)))?;
            Some(pem)
        } else {
            None
        };

        let tls_config = ServerTlsConfig::new(
            &cert,
            client_ca_pem.as_deref(),
            self.config.tls.require_client_cert,
        )
        .map_err(|e| GatewayError::Transport(e.to_string()))?;

        // Create and start QUIC server
        let server = QuicServer::with_tls(quic_config, tls_config)
            .map_err(|e| GatewayError::Transport(e.to_string()))?;

        state.cert = Some(cert);
        state.server = Some(Arc::new(server));
        self.running.store(true, Ordering::SeqCst);

        info!(addr = %self.config.bind_addr, "Gateway started");
        Ok(())
    }

    /// Stop the gateway server
    ///
    /// Holds `Mutex<ServerState>` for the entire operation so that a
    /// concurrent `start()` cannot interleave.  Calls `QuicServer::close()`
    /// to break any in-flight `accept().await` in [`Self::run`], then clears
    /// the server state and the running flag atomically.
    pub async fn stop(&self) {
        let mut state = self.state.lock().expect("ServerState lock poisoned");
        self.running.store(false, Ordering::SeqCst);
        if let Some(ref server) = state.server {
            server.close();
        }
        state.server = None;
        drop(state);
        self.bridge_pool.shutdown();
        info!("Gateway stopped");
    }

    /// Run the gateway main loop
    pub async fn run(&self) -> GatewayResult<()> {
        // Short lock: clone Arc<QuicServer> + server certificate fingerprint, then release.
        let (server, server_fingerprint) = {
            let state = self.state.lock().expect("ServerState lock poisoned");
            let server = state
                .server
                .clone()
                .ok_or_else(|| GatewayError::Transport("Server not started".to_string()))?;
            let cert = state.cert.as_ref().ok_or_else(|| {
                GatewayError::Transport("Server certificate not initialized".to_string())
            })?;
            (server, cert.fingerprint)
        };

        let running = self.running.clone();
        let router = self.router.clone();
        let stream_manager = self.stream_manager.clone();
        let blob_manager = self.blob_manager.clone();
        let blob_store = self.blob_store.clone();
        let bridge_pool = self.bridge_pool.clone();
        let broadcast_bridge = self.broadcast_bridge.clone();
        let service_registry = self.service_registry.clone();
        let skill_map = self.skill_map.clone();
        let authenticator = self.authenticator.clone();
        let auth_enabled = self.config.auth.is_enabled();
        let authenticated_connections: Arc<RwLock<HashMap<u64, String>>> =
            Arc::new(RwLock::new(HashMap::new()));
        let connection_counter = self.connection_counter.clone();
        let call_semaphore = self.call_semaphore.clone();
        let idle_timeout = self.config.idle_timeout;
        let cleanup_interval = self.config.cleanup_interval;

        if cleanup_interval.is_zero() {
            info!("Periodic cleanup disabled (cleanup_interval=0)");
        } else {
            // Spawn cleanup task
            let cleanup_running = running.clone();
            let cleanup_router = router.clone();
            let cleanup_stream = stream_manager.clone();
            let cleanup_blob = blob_manager.clone();
            let cleanup_blob_store = blob_store.clone();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(cleanup_interval);
                while cleanup_running.load(Ordering::SeqCst) {
                    interval.tick().await;
                    let routes_cleaned = cleanup_router.cleanup_expired(idle_timeout).await;
                    let streams_cleaned = cleanup_stream.cleanup_expired(idle_timeout).await;
                    let blobs_cleaned = cleanup_blob.cleanup_expired(idle_timeout).await;
                    let blob_data_cleaned = cleanup_blob_store.cleanup_expired(idle_timeout).await;

                    // Report blob store size metric on every sweep.
                    let total_blob_bytes = cleanup_blob_store.total_bytes().await;
                    crate::server::metrics::blob_store_size(total_blob_bytes);

                    if routes_cleaned > 0
                        || streams_cleaned > 0
                        || blobs_cleaned > 0
                        || blob_data_cleaned > 0
                    {
                        debug!(
                            routes = routes_cleaned,
                            streams = streams_cleaned,
                            blobs = blobs_cleaned,
                            "Cleanup completed"
                        );
                    }
                }
            });
        }

        // Initial skill map scan (P11: per-skill transparent routing).
        {
            let reg = service_registry.clone();
            match tokio::task::spawn_blocking(move || reg.build_skill_map()).await {
                Ok(Ok(map)) => {
                    let count = map.len();
                    *skill_map.write().await = map;
                    if count > 0 {
                        info!(count, "Initial skill map populated");
                    }
                }
                Ok(Err(e)) => warn!(error = %e, "Initial skill map scan failed"),
                Err(e) => warn!(error = %e, "Initial skill map spawn_blocking panicked"),
            }
        }

        // Periodic skill map refresh (reuse cleanup_interval timing).
        {
            let refresh_skill_map = skill_map.clone();
            let refresh_registry = service_registry.clone();
            let refresh_running = running.clone();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(5));
                while refresh_running.load(Ordering::SeqCst) {
                    interval.tick().await;
                    match tokio::task::spawn_blocking({
                        let reg = refresh_registry.clone();
                        move || reg.build_skill_map()
                    })
                    .await
                    {
                        Ok(Ok(map)) => *refresh_skill_map.write().await = map,
                        Ok(Err(e)) => warn!(error = %e, "Skill map refresh failed"),
                        Err(e) => warn!(error = %e, "Skill map spawn_blocking panicked"),
                    }
                }
            });
        }

        info!("Gateway accepting connections");

        // Accept connections
        while running.load(Ordering::SeqCst) {
            match server.accept().await {
                Some(connection) => {
                    let conn_id = connection_counter.fetch_add(1, Ordering::SeqCst);
                    let router = router.clone();
                    let stream_manager = stream_manager.clone();
                    let blob_manager = blob_manager.clone();
                    let blob_store = blob_store.clone();
                    let bridge_pool = bridge_pool.clone();
                    let broadcast_bridge = broadcast_bridge.clone();
                    let service_registry = service_registry.clone();
                    let skill_map = skill_map.clone();
                    let authenticator = authenticator.clone();
                    let authenticated_connections = authenticated_connections.clone();
                    let call_semaphore = call_semaphore.clone();
                    let server_for_release = server.clone();

                    // Log peer client certificate fingerprint (mTLS)
                    if let Some(fp) = peer_cert_fingerprint(&connection) {
                        info!(conn_id, peer_cert = %fp, "New connection accepted (mTLS)");
                    } else {
                        info!(conn_id, "New connection accepted");
                    }
                    crate::server::metrics::connection_accepted();

                    tokio::spawn(async move {
                        let result = Self::handle_connection(
                            conn_id,
                            connection,
                            router,
                            stream_manager,
                            blob_manager,
                            blob_store,
                            bridge_pool,
                            broadcast_bridge,
                            service_registry,
                            skill_map,
                            auth_enabled,
                            authenticated_connections,
                            server_fingerprint,
                            authenticator,
                            call_semaphore,
                        )
                        .await;

                        // Always release connection slot when done
                        server_for_release.release_connection();
                        crate::server::metrics::connection_closed();
                        debug!(conn_id, "Connection slot released");

                        if let Err(e) = result {
                            warn!(conn_id, error = %e, "Connection error");
                        }
                    });
                }
                None => {
                    // Server closed or at capacity
                    if running.load(Ordering::SeqCst) {
                        debug!("Accept returned None, retrying...");
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
        }

        Ok(())
    }

    /// Handle a single connection
    #[allow(clippy::too_many_arguments)]
    async fn handle_connection(
        conn_id: u64,
        connection: Connection,
        router: Arc<Router>,
        stream_manager: Arc<StreamManager>,
        blob_manager: Arc<BlobManager>,
        blob_store: Arc<GatewayBlobStore>,
        bridge_pool: Arc<BridgePool>,
        broadcast_bridge: Arc<BroadcastBridge>,
        service_registry: Arc<ServiceRegistry>,
        skill_map: Arc<RwLock<HashMap<String, String>>>,
        auth_enabled: bool,
        authenticated_connections: Arc<RwLock<HashMap<u64, String>>>,
        server_fingerprint: [u8; 32],
        authenticator: Arc<dyn Authenticator>,
        call_semaphore: Arc<Semaphore>,
    ) -> GatewayResult<()> {
        debug!(conn_id, "Handling connection");

        // Accept bidirectional streams from the connection
        loop {
            match connection.accept_bi().await {
                Ok((send, recv)) => {
                    let router = router.clone();
                    let stream_manager = stream_manager.clone();
                    let blob_manager = blob_manager.clone();
                    let blob_store = blob_store.clone();
                    let bridge_pool = bridge_pool.clone();
                    let broadcast_bridge = broadcast_bridge.clone();
                    let service_registry = service_registry.clone();
                    let skill_map = skill_map.clone();
                    let authenticator = authenticator.clone();
                    let authenticated_connections = authenticated_connections.clone();
                    let call_semaphore = call_semaphore.clone();

                    tokio::spawn(async move {
                        if let Err(e) = Self::handle_stream(
                            conn_id,
                            send,
                            recv,
                            router,
                            stream_manager,
                            blob_manager,
                            blob_store,
                            bridge_pool,
                            broadcast_bridge,
                            service_registry,
                            skill_map,
                            auth_enabled,
                            authenticated_connections,
                            server_fingerprint,
                            authenticator,
                            call_semaphore,
                        )
                        .await
                        {
                            debug!(conn_id, error = %e, "Stream error");
                        }
                    });
                }
                Err(e) => {
                    // Connection closed or error
                    debug!(conn_id, error = %e, "Connection closed");
                    break;
                }
            }
        }

        // Clean up routes for this connection
        let removed = router.remove_by_connection(conn_id).await;
        if removed > 0 {
            debug!(conn_id, removed, "Cleaned up routes for connection");
        }

        if auth_enabled {
            authenticated_connections.write().await.remove(&conn_id);
        }

        Ok(())
    }

    /// Handle a single bidirectional stream
    #[allow(clippy::too_many_arguments)]
    async fn handle_stream(
        conn_id: u64,
        mut send: SendStream,
        mut recv: RecvStream,
        _router: Arc<Router>,
        stream_manager: Arc<StreamManager>,
        _blob_manager: Arc<BlobManager>,
        blob_store: Arc<GatewayBlobStore>,
        bridge_pool: Arc<BridgePool>,
        broadcast_bridge: Arc<BroadcastBridge>,
        service_registry: Arc<ServiceRegistry>,
        skill_map: Arc<RwLock<HashMap<String, String>>>,
        auth_enabled: bool,
        authenticated_connections: Arc<RwLock<HashMap<u64, String>>>,
        server_fingerprint: [u8; 32],
        authenticator: Arc<dyn Authenticator>,
        call_semaphore: Arc<Semaphore>,
    ) -> GatewayResult<()> {
        // Read length-prefixed request data with timeout to prevent slow client attacks
        let request = tokio::time::timeout(REQUEST_READ_TIMEOUT, Self::read_request(&mut recv))
            .await
            .map_err(|_| GatewayError::RequestTimeout)??;
        let request_id = request.id;

        debug!(
            conn_id,
            request_id = ?request_id,
            "Received request"
        );

        // Token authentication is connection-scoped: authenticate once per QUIC
        // connection, then reuse the established identity for subsequent streams.
        //
        // Before a connection is authenticated, we reject request types that
        // cannot carry a metadata map (Control/Blob/Cancel/Broadcast...) to
        // avoid unauthenticated attack surface.
        if auth_enabled {
            let already_authed = {
                let map = authenticated_connections.read().await;
                map.contains_key(&conn_id)
            };

            if !already_authed {
                match request.payload.as_ref() {
                    Some(RequestPayload::Handshake(hs)) => {
                        let token = hs.auth.as_ref().and_then(|a| a.method.as_ref()).and_then(
                            |m| match m {
                                crate::protocol::messages::auth_info::Method::Token(t) => {
                                    (!t.token.is_empty()).then_some(&t.token)
                                }
                                _ => None,
                            },
                        );

                        let Some(token) = token else {
                            crate::server::metrics::auth_failure();
                            let resp = Self::error_response(
                                request_id,
                                ErrorCode::ErrorUnauthenticated,
                                "Missing TokenAuth in handshake",
                            );
                            Self::send_response(&mut send, resp).await?;
                            send.finish().map_err(|e| {
                                GatewayError::Transport(format!("Finish error: {}", e))
                            })?;
                            return Ok(());
                        };

                        let mut md = HashMap::new();
                        md.insert("auth_token".to_string(), token.clone());

                        match authenticator.authenticate(&md) {
                            Ok(identity) => {
                                authenticated_connections
                                    .write()
                                    .await
                                    .insert(conn_id, identity.principal);
                            }
                            Err(e) => {
                                warn!(conn_id, error = %e, "Authentication failed");
                                crate::server::metrics::auth_failure();
                                let resp = Self::error_response(
                                    request_id,
                                    ErrorCode::ErrorUnauthenticated,
                                    &e.to_string(),
                                );
                                Self::send_response(&mut send, resp).await?;
                                send.finish().map_err(|e| {
                                    GatewayError::Transport(format!("Finish error: {}", e))
                                })?;
                                return Ok(());
                            }
                        }
                    }
                    _ => match Self::extract_metadata(&request) {
                        Some(metadata) => match authenticator.authenticate(&metadata) {
                            Ok(identity) => {
                                authenticated_connections
                                    .write()
                                    .await
                                    .insert(conn_id, identity.principal);
                            }
                            Err(e) => {
                                warn!(conn_id, error = %e, "Authentication failed");
                                crate::server::metrics::auth_failure();
                                let resp = Self::error_response(
                                    request_id,
                                    ErrorCode::ErrorUnauthenticated,
                                    &e.to_string(),
                                );
                                Self::send_response(&mut send, resp).await?;
                                send.finish().map_err(|e| {
                                    GatewayError::Transport(format!("Finish error: {}", e))
                                })?;
                                return Ok(());
                            }
                        },
                        None => {
                            crate::server::metrics::auth_failure();
                            let resp = Self::error_response(
                                request_id,
                                ErrorCode::ErrorUnauthenticated,
                                "Authentication required",
                            );
                            Self::send_response(&mut send, resp).await?;
                            send.finish().map_err(|e| {
                                GatewayError::Transport(format!("Finish error: {}", e))
                            })?;
                            return Ok(());
                        }
                    },
                }
            }
        }

        // Dispatch by payload type.  Stream and Blob require multi-message
        // interaction on the QUIC stream, so they get their own handlers.
        let start = std::time::Instant::now();
        match request.payload {
            Some(RequestPayload::Stream(stream_req)) => {
                crate::server::metrics::request_received("stream");
                crate::server::metrics::stream_started();
                let sm = skill_map.read().await.clone();
                let result = Self::handle_stream_forwarding(
                    conn_id,
                    request_id,
                    stream_req,
                    &mut send,
                    &mut recv,
                    &bridge_pool,
                    &stream_manager,
                    &service_registry,
                    &sm,
                )
                .await;
                crate::server::metrics::stream_ended();
                crate::server::metrics::request_duration("stream", start.elapsed());
                result
            }
            Some(RequestPayload::Blob(blob_req)) => {
                crate::server::metrics::request_received("blob");
                let result = Self::handle_blob_transfer(
                    conn_id,
                    request_id,
                    blob_req,
                    &mut send,
                    &mut recv,
                    &blob_store,
                )
                .await;
                crate::server::metrics::request_duration("blob", start.elapsed());
                result
            }
            // All other types are single request → single response.
            _ => {
                let request_type = match &request.payload {
                    Some(RequestPayload::Call(_)) => "call",
                    Some(RequestPayload::Handshake(_)) => "handshake",
                    Some(RequestPayload::Control(_)) => "control",
                    Some(RequestPayload::Cancel(_)) => "cancel",
                    Some(RequestPayload::Broadcast(_)) => "broadcast",
                    _ => "unknown",
                };
                crate::server::metrics::request_received(request_type);

                let response = Self::process_request(
                    conn_id,
                    server_fingerprint,
                    Request {
                        id: request_id,
                        timestamp: request.timestamp,
                        payload: request.payload,
                    },
                    &bridge_pool,
                    &broadcast_bridge,
                    &service_registry,
                    &skill_map,
                    &blob_store,
                    &call_semaphore,
                )
                .await;

                Self::send_response(&mut send, response).await?;
                crate::server::metrics::request_duration(request_type, start.elapsed());

                send.finish()
                    .map_err(|e| GatewayError::Transport(format!("Finish error: {}", e)))?;

                debug!(conn_id, "Stream completed");
                Ok(())
            }
        }
    }

    /// Read a length-prefixed protobuf Request from the stream
    async fn read_request(recv: &mut RecvStream) -> GatewayResult<Request> {
        // Read 4-byte length prefix
        let mut len_buf = [0u8; 4];
        recv.read_exact(&mut len_buf)
            .await
            .map_err(|e| GatewayError::Transport(format!("Read length error: {}", e)))?;

        let len = u32::from_be_bytes(len_buf) as usize;

        if len > crate::protocol::MAX_MESSAGE_SIZE {
            return Err(GatewayError::Protocol(format!(
                "Message too large: {} > {}",
                len,
                crate::protocol::MAX_MESSAGE_SIZE
            )));
        }

        // Read message body
        let mut buf = vec![0u8; len];
        recv.read_exact(&mut buf)
            .await
            .map_err(|e| GatewayError::Transport(format!("Read body error: {}", e)))?;

        // Decode protobuf
        Request::decode(&buf[..])
            .map_err(|e| GatewayError::Protocol(format!("Decode error: {}", e)))
    }

    /// Send a length-prefixed protobuf Response to the stream
    async fn send_response(send: &mut SendStream, response: Response) -> GatewayResult<()> {
        let encoded = response.encode_to_vec();

        // Check response size against protocol limit
        if encoded.len() > crate::protocol::MAX_MESSAGE_SIZE {
            return Err(GatewayError::ResponseTooLarge {
                size: encoded.len(),
                max: crate::protocol::MAX_MESSAGE_SIZE,
            });
        }

        let len = encoded.len() as u32;

        // Write length prefix
        send.write_all(&len.to_be_bytes())
            .await
            .map_err(|e| GatewayError::Transport(format!("Write length error: {}", e)))?;

        // Write message body
        send.write_all(&encoded)
            .await
            .map_err(|e| GatewayError::Transport(format!("Write body error: {}", e)))?;

        Ok(())
    }

    /// Process a single-response request and generate a response.
    ///
    /// Stream and Blob payloads are handled separately in
    /// `handle_stream_forwarding` / `handle_blob_transfer` and never
    /// reach this function.
    #[allow(clippy::too_many_arguments)]
    async fn process_request(
        conn_id: u64,
        server_fingerprint: [u8; 32],
        request: Request,
        bridge_pool: &BridgePool,
        broadcast_bridge: &BroadcastBridge,
        service_registry: &ServiceRegistry,
        skill_map: &Arc<RwLock<HashMap<String, String>>>,
        blob_store: &GatewayBlobStore,
        call_semaphore: &Semaphore,
    ) -> Response {
        let request_id = request.id;

        match request.payload {
            Some(RequestPayload::Call(call_req)) => {
                let sm = skill_map.read().await;
                Self::handle_call_request(
                    conn_id,
                    request_id,
                    call_req,
                    bridge_pool,
                    service_registry,
                    blob_store,
                    &sm,
                    call_semaphore,
                )
                .await
            }
            Some(RequestPayload::Handshake(hs_req)) => {
                // Level 1 trust: pinned server certificate fingerprint (optional).
                if !hs_req.expected_server_fingerprint.is_empty()
                    && hs_req.expected_server_fingerprint.as_slice() != &server_fingerprint[..]
                {
                    return Self::error_response(
                        request_id,
                        ErrorCode::ErrorFingerprintMismatch,
                        "Server fingerprint mismatch",
                    );
                }

                let ctx = HandshakeContext::with_fingerprint(&server_fingerprint);
                match process_handshake(&hs_req, &ctx) {
                    Ok(hs_resp) => Response {
                        id: request_id,
                        timestamp: Some(Self::current_timestamp()),
                        payload: Some(ResponsePayload::Handshake(hs_resp)),
                    },
                    Err(e) => match e {
                        HandshakeError::VersionMismatch { .. } => Self::error_response(
                            request_id,
                            ErrorCode::ErrorVersionMismatch,
                            &e.to_string(),
                        ),
                        _ => Self::error_response(
                            request_id,
                            ErrorCode::ErrorHandshakeFailed,
                            &e.to_string(),
                        ),
                    },
                }
            }
            Some(RequestPayload::Stream(_)) => Self::error_response(
                request_id,
                ErrorCode::ErrorInternal,
                "Stream request reached single-response path (bug)",
            ),
            Some(RequestPayload::Blob(_)) => Self::error_response(
                request_id,
                ErrorCode::ErrorInternal,
                "Blob request reached single-response path (bug)",
            ),
            Some(RequestPayload::Cancel(_)) => Self::error_response(
                request_id,
                ErrorCode::ErrorInvalidRequest,
                "Cancel not yet supported by this gateway",
            ),
            Some(RequestPayload::Control(control_req)) => {
                let sm = skill_map.read().await;
                Self::handle_control_request(
                    conn_id,
                    request_id,
                    control_req,
                    service_registry,
                    &sm,
                )
                .await
            }
            Some(RequestPayload::Broadcast(broadcast_req)) => {
                Self::handle_broadcast_request(conn_id, request_id, broadcast_req, broadcast_bridge)
                    .await
            }
            None => Self::error_response(
                request_id,
                ErrorCode::ErrorInvalidRequest,
                "Missing request payload",
            ),
        }
    }

    /// Handle a CallRequest by forwarding to local provider via IPC
    fn provider_name_for_call(
        call_req: &crate::protocol::messages::CallRequest,
        skill_map: &HashMap<String, String>,
    ) -> String {
        // Priority 1: Explicit provider_name field (proto v1.1.1+).
        if !call_req.provider_name.is_empty() {
            return call_req.provider_name.clone();
        }

        // Priority 2: Metadata override (transitional).
        if let Some(provider_name) = call_req.metadata.get("provider_name") {
            if !provider_name.is_empty() {
                return provider_name.clone();
            }
        }

        // Priority 3: Registry skill→provider mapping (P11).
        if let Some(provider_name) = skill_map.get(&call_req.skill_id) {
            return provider_name.clone();
        }

        // Priority 4: Legacy fallback (skill_id = provider_name).
        call_req.skill_id.clone()
    }

    /// Resolve provider_name for a stream request.
    ///
    /// StreamRequest has no dedicated provider_name field, so we check
    /// the StreamStart metadata first, then the skill registry map,
    /// then fall back to skill_id.
    fn provider_name_for_stream(
        skill_id: &str,
        start_metadata: &HashMap<String, String>,
        skill_map: &HashMap<String, String>,
    ) -> String {
        // Priority 1: Metadata override.
        if let Some(provider_name) = start_metadata.get("provider_name") {
            if !provider_name.is_empty() {
                return provider_name.clone();
            }
        }

        // Priority 2: Registry skill→provider mapping (P11).
        if let Some(provider_name) = skill_map.get(skill_id) {
            return provider_name.clone();
        }

        // Priority 3: Legacy fallback.
        skill_id.to_string()
    }

    async fn resolve_provider_name_for_legacy_fallback(
        service_registry: &ServiceRegistry,
        skill_id: String,
    ) -> Option<String> {
        let registry = service_registry.clone();
        tokio::task::spawn_blocking(move || {
            registry
                .resolve_active_provider_for_skill_id(&skill_id)
                .unwrap_or_default()
        })
        .await
        .unwrap_or(None)
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_call_request(
        conn_id: u64,
        request_id: Option<crate::protocol::messages::RequestId>,
        call_req: crate::protocol::messages::CallRequest,
        bridge_pool: &BridgePool,
        service_registry: &ServiceRegistry,
        blob_store: &GatewayBlobStore,
        skill_map: &HashMap<String, String>,
        call_semaphore: &Semaphore,
    ) -> Response {
        // Acquire credit permit for concurrency limiting
        let _permit = match call_semaphore.try_acquire() {
            Ok(permit) => permit,
            Err(_) => {
                warn!(conn_id, "Max concurrent calls exceeded");
                return Self::error_response_with_retry(
                    request_id,
                    ErrorCode::ErrorResourceExhausted,
                    "Max concurrent calls exceeded",
                    true,
                );
            }
        };

        let skill_id = call_req.skill_id.clone();
        let timeout_ms = call_req.timeout_ms;
        let timeout = if timeout_ms > 0 {
            Duration::from_millis(timeout_ms as u64)
        } else {
            DEFAULT_CALL_TIMEOUT
        };

        // Resolve provider_name for IPC routing (may differ from skill_id).
        let mut provider_name = Self::provider_name_for_call(&call_req, skill_map);

        // If we used the legacy rule (provider_name falls back to skill_id),
        // resolve it against active providers / registry markers on demand.
        // This avoids both (1) long IPC connect timeouts for invalid skills,
        // and (2) flakiness when the cached skill_map is not yet populated.
        let used_legacy_fallback = call_req.provider_name.is_empty()
            && call_req
                .metadata
                .get("provider_name")
                .map(|v| v.is_empty())
                .unwrap_or(true)
            && !skill_map.contains_key(&call_req.skill_id);
        if used_legacy_fallback {
            match Self::resolve_provider_name_for_legacy_fallback(
                service_registry,
                skill_id.clone(),
            )
            .await
            {
                Some(resolved) => provider_name = resolved,
                None => {
                    return Self::error_response(
                        request_id,
                        ErrorCode::ErrorSkillNotFound,
                        &format!("Skill not found: {}", call_req.skill_id),
                    );
                }
            }
        }

        // If the call carries a blob_id in metadata, replace the payload
        // with the stored blob data so the local provider receives it.
        let payload = if let Some(blob_id) = call_req.metadata.get("blob_id") {
            match blob_store.get(blob_id).await {
                Some((data, _content_type)) => {
                    debug!(
                        conn_id,
                        skill_id = %skill_id,
                        blob_id = %blob_id,
                        blob_len = data.len(),
                        "Injecting blob payload into CallRequest"
                    );
                    data
                }
                None => {
                    warn!(conn_id, blob_id = %blob_id, "Blob not found for call injection");
                    return Self::error_response(
                        request_id,
                        ErrorCode::ErrorInvalidRequest,
                        &format!("Blob not found: {}", blob_id),
                    );
                }
            }
        } else {
            call_req.payload
        };

        debug!(
            conn_id,
            skill_id = %skill_id,
            provider_name = %provider_name,
            payload_len = payload.len(),
            timeout_ms,
            "Processing CallRequest"
        );

        // Delegate to the bridge pool.  The pool maintains a dedicated
        // worker thread per provider that owns the IpcBridge (iceoryx2
        // types are !Send).
        let result = bridge_pool
            .call(
                &provider_name,
                &skill_id,
                payload,
                timeout,
                call_req.metadata,
            )
            .await;

        match result {
            Ok(call_result) => {
                debug!(
                    conn_id,
                    skill_id = %skill_id,
                    response_len = call_result.payload.len(),
                    "CallRequest completed successfully"
                );

                Response {
                    id: request_id,
                    timestamp: Some(Self::current_timestamp()),
                    payload: Some(ResponsePayload::Call(CallResponse {
                        payload: call_result.payload,
                        metadata: call_result.metadata,
                    })),
                }
            }
            Err(e) => {
                let (code, retryable) = Self::bridge_error_to_code(&e);
                warn!(
                    conn_id,
                    skill_id = %skill_id,
                    error = %e,
                    error_code = ?code,
                    retryable,
                    "CallRequest failed"
                );
                Self::error_response_with_retry(request_id, code, &e.to_string(), retryable)
            }
        }
    }

    /// Handle streaming forwarding: IPC StreamReceiver → QUIC StreamChunks.
    ///
    /// The QUIC stream stays open for multiple messages:
    /// 1. Client sends `StreamRequest(Start)` — already consumed by caller.
    /// 2. Gateway sends `StreamStartAck`.
    /// 3. Gateway forwards IPC chunks as `StreamChunk` messages.
    /// 4. Client may send `StreamDataAck` or `StreamCancel` at any time.
    /// 5. Gateway sends `StreamEndAck` when the IPC stream finishes.
    #[allow(clippy::too_many_arguments)]
    async fn handle_stream_forwarding(
        conn_id: u64,
        request_id: Option<crate::protocol::messages::RequestId>,
        stream_req: crate::protocol::messages::StreamRequest,
        send: &mut SendStream,
        recv: &mut RecvStream,
        bridge_pool: &BridgePool,
        _stream_manager: &StreamManager,
        service_registry: &ServiceRegistry,
        skill_map: &HashMap<String, String>,
    ) -> GatewayResult<()> {
        // Extract StreamStart from the action.
        let (skill_id, start) = match stream_req.action {
            Some(StreamAction::Start(start)) => (stream_req.skill_id, start),
            _ => {
                let resp = Self::error_response(
                    request_id,
                    ErrorCode::ErrorInvalidRequest,
                    "First stream message must be StreamStart",
                );
                Self::send_response(send, resp).await?;
                return Ok(());
            }
        };

        // Check if this is a bidirectional streaming request
        let is_bidi = start.metadata.contains_key("laic.bidi");

        let mut provider_name =
            Self::provider_name_for_stream(&skill_id, &start.metadata, skill_map);

        // If we used the legacy rule (provider_name falls back to skill_id),
        // resolve it against active providers / registry markers on demand.
        // This avoids returning an empty stream for invalid skills, and also
        // prevents flakiness when the cached skill_map is not yet populated.
        let used_legacy_fallback = start
            .metadata
            .get("provider_name")
            .map(|v| v.is_empty())
            .unwrap_or(true)
            && !skill_map.contains_key(&skill_id);
        if used_legacy_fallback {
            match Self::resolve_provider_name_for_legacy_fallback(
                service_registry,
                skill_id.clone(),
            )
            .await
            {
                Some(resolved) => provider_name = resolved,
                None => {
                    let resp = Self::error_response(
                        request_id,
                        ErrorCode::ErrorSkillNotFound,
                        &format!("Skill not found: {}", skill_id),
                    );
                    Self::send_response(send, resp).await?;
                    return Ok(());
                }
            }
        }

        if is_bidi {
            return Self::handle_bidi_stream_forwarding(
                conn_id,
                request_id,
                &provider_name,
                &skill_id,
                start,
                send,
                recv,
                bridge_pool,
            )
            .await;
        }

        let timeout = Duration::from_secs(120); // Long timeout for streams

        debug!(
            conn_id,
            skill_id = %skill_id,
            provider_name = %provider_name,
            initial_window = start.initial_window,
            initial_payload_len = start.initial_payload.len(),
            "Starting stream forwarding"
        );

        // Initiate the streaming call on the bridge pool worker thread.
        let mut chunk_rx = match bridge_pool
            .stream_call(
                &provider_name,
                &skill_id,
                start.initial_payload,
                timeout,
                start.metadata,
            )
            .await
        {
            Ok(rx) => rx,
            Err(e) => {
                let (code, retryable) = Self::bridge_error_to_code(&e);
                let resp =
                    Self::error_response_with_retry(request_id, code, &e.to_string(), retryable);
                Self::send_response(send, resp).await?;
                return Ok(());
            }
        };

        // Send StreamStartAck to the client.
        let start_ack = Response {
            id: request_id,
            timestamp: Some(Self::current_timestamp()),
            payload: Some(ResponsePayload::Stream(StreamResponse {
                payload: Some(StreamPayload::StartAck(StreamStartAck {
                    initial_window: start.initial_window.max(16),
                })),
            })),
        };
        Self::send_response(send, start_ack).await?;

        // Forward loop: IPC chunks → QUIC StreamChunk messages.
        let mut total_bytes: u64 = 0;
        let mut cancelled = false;
        let mut msg_reader = MessageReader::new();

        loop {
            tokio::select! {
                // Branch 1: IPC chunk arrives from worker thread.
                chunk_result = chunk_rx.recv() => {
                    match chunk_result {
                        Some(Ok(chunk)) => {
                            total_bytes += chunk.data.len() as u64;

                            let stream_chunk = Response {
                                id: request_id,
                                timestamp: Some(Self::current_timestamp()),
                                payload: Some(ResponsePayload::Stream(StreamResponse {
                                    payload: Some(StreamPayload::Chunk(StreamChunk {
                                        data: chunk.data,
                                        sequence: chunk.sequence,
                                        is_final: chunk.is_final,
                                    })),
                                })),
                            };

                            if let Err(e) = Self::send_response(send, stream_chunk).await {
                                warn!(conn_id, error = %e, "Failed to send stream chunk");
                                break;
                            }

                            if chunk.is_final {
                                break;
                            }
                        }
                        Some(Err(e)) => {
                            warn!(conn_id, error = %e, "Stream chunk error from bridge");
                            let (code, _) = Self::bridge_error_to_code(&e);
                            let resp = Self::error_response(
                                request_id,
                                code,
                                &e.to_string(),
                            );
                            let _ = Self::send_response(send, resp).await;
                            break;
                        }
                        None => {
                            // Channel closed without a final chunk.
                            break;
                        }
                    }
                }

                // Branch 2: Client sends a follow-up message (ACK or Cancel).
                client_msg = Self::try_read_client_message(&mut msg_reader, recv) => {
                    match client_msg {
                        Ok(Some(req)) => {
                            if let Some(RequestPayload::Stream(sr)) = req.payload {
                                match sr.action {
                                    Some(StreamAction::Cancel(_)) => {
                                        debug!(conn_id, "Client cancelled stream");
                                        cancelled = true;
                                        break;
                                    }
                                    Some(StreamAction::Ack(_)) => {
                                        // ACK acknowledged; no action needed for
                                        // server→client streaming.
                                    }
                                    _ => {
                                        // Ignore unexpected actions.
                                    }
                                }
                            }
                        }
                        Ok(None) | Err(_) => {
                            // Client closed recv side OR read timeout — keep
                            // going.  The forward loop is driven by IPC chunks
                            // (Branch 1), not by client messages.  A client
                            // calling send.finish() is normal for server-side
                            // streaming (client has no more data to send).
                            // Explicit cancel is handled above.
                        }
                    }
                }
            }
        }

        if !cancelled {
            // Send StreamEndAck.
            let end_ack = Response {
                id: request_id,
                timestamp: Some(Self::current_timestamp()),
                payload: Some(ResponsePayload::Stream(StreamResponse {
                    payload: Some(StreamPayload::EndAck(StreamEndAck { total_bytes })),
                })),
            };
            let _ = Self::send_response(send, end_ack).await;
        }

        send.finish()
            .map_err(|e| GatewayError::Transport(format!("Finish error: {}", e)))?;

        debug!(
            conn_id,
            total_bytes, cancelled, "Stream forwarding completed"
        );
        Ok(())
    }

    /// Handle bidirectional stream forwarding.
    ///
    /// Sets up both forward (IPC provider → QUIC client) and reverse
    /// (QUIC client → IPC provider) channels via the bridge pool.
    #[allow(clippy::too_many_arguments)]
    async fn handle_bidi_stream_forwarding(
        conn_id: u64,
        request_id: Option<crate::protocol::messages::RequestId>,
        provider_name: &str,
        skill_id: &str,
        start: crate::protocol::messages::StreamStart,
        send: &mut SendStream,
        recv: &mut RecvStream,
        bridge_pool: &BridgePool,
    ) -> GatewayResult<()> {
        let timeout = Duration::from_secs(120);

        debug!(
            conn_id,
            skill_id = %skill_id,
            provider_name = %provider_name,
            "Starting bidi stream forwarding"
        );

        // Initiate bidi streaming call on the bridge pool worker thread.
        let (mut chunk_rx, reverse_tx) = match bridge_pool
            .bidi_stream_call(
                provider_name,
                skill_id,
                start.initial_payload,
                timeout,
                start.metadata,
            )
            .await
        {
            Ok(pair) => pair,
            Err(e) => {
                let (code, retryable) = Self::bridge_error_to_code(&e);
                let resp =
                    Self::error_response_with_retry(request_id, code, &e.to_string(), retryable);
                Self::send_response(send, resp).await?;
                return Ok(());
            }
        };

        // Send StreamStartAck to the client.
        let start_ack = Response {
            id: request_id,
            timestamp: Some(Self::current_timestamp()),
            payload: Some(ResponsePayload::Stream(StreamResponse {
                payload: Some(StreamPayload::StartAck(StreamStartAck {
                    initial_window: start.initial_window.max(16),
                })),
            })),
        };
        Self::send_response(send, start_ack).await?;

        // Bidirectional forwarding loop.
        let mut total_bytes: u64 = 0;
        let mut cancelled = false;
        let mut client_recv_closed = false;
        let mut msg_reader = MessageReader::new();

        loop {
            tokio::select! {
                // Branch 1: IPC forward chunk → QUIC StreamChunk
                chunk_result = chunk_rx.recv() => {
                    match chunk_result {
                        Some(Ok(chunk)) => {
                            total_bytes += chunk.data.len() as u64;

                            let stream_chunk = Response {
                                id: request_id,
                                timestamp: Some(Self::current_timestamp()),
                                payload: Some(ResponsePayload::Stream(StreamResponse {
                                    payload: Some(StreamPayload::Chunk(StreamChunk {
                                        data: chunk.data,
                                        sequence: chunk.sequence,
                                        is_final: chunk.is_final,
                                    })),
                                })),
                            };

                            if let Err(e) = Self::send_response(send, stream_chunk).await {
                                warn!(conn_id, error = %e, "Failed to send bidi stream chunk");
                                break;
                            }

                            if chunk.is_final {
                                break;
                            }
                        }
                        Some(Err(e)) => {
                            warn!(conn_id, error = %e, "Bidi stream chunk error from bridge");
                            let (code, _) = Self::bridge_error_to_code(&e);
                            let resp = Self::error_response(
                                request_id,
                                code,
                                &e.to_string(),
                            );
                            let _ = Self::send_response(send, resp).await;
                            break;
                        }
                        None => {
                            break;
                        }
                    }
                }

                // Branch 2: QUIC client message → IPC reverse channel
                client_msg = Self::try_read_client_message(&mut msg_reader, recv) => {
                    match client_msg {
                        Ok(Some(req)) => {
                            if let Some(RequestPayload::Stream(sr)) = req.payload {
                                match sr.action {
                                    Some(StreamAction::Data(data)) => {
                                        // Forward data to IPC reverse channel
                                        if reverse_tx.send(BidiReverseMessage::Data(data.chunk)).await.is_err() {
                                            debug!(conn_id, "Reverse channel closed");
                                        }
                                    }
                                    Some(StreamAction::End(_)) => {
                                        // Client finished sending reverse data
                                        let _ = reverse_tx.send(BidiReverseMessage::End).await;
                                    }
                                    Some(StreamAction::Cancel(_)) => {
                                        debug!(conn_id, "Client cancelled bidi stream");
                                        let _ = reverse_tx.send(BidiReverseMessage::Cancel).await;
                                        cancelled = true;
                                        break;
                                    }
                                    Some(StreamAction::Ack(_)) => {
                                        // ACK acknowledged; no action needed
                                    }
                                    _ => {
                                        // Ignore unexpected actions
                                    }
                                }
                            }
                        }
                        Ok(None) => {
                            // Client closed recv side — signal provider
                            // that no more reverse data is coming, but do
                            // NOT break: forward IPC chunks (Branch 1) may
                            // still be in flight.
                            if !client_recv_closed {
                                let _ = reverse_tx.send(BidiReverseMessage::End).await;
                                client_recv_closed = true;
                            }
                        }
                        Err(_) => {
                            // Read error or timeout — keep going.
                        }
                    }
                }
            }
        }

        if !cancelled {
            let end_ack = Response {
                id: request_id,
                timestamp: Some(Self::current_timestamp()),
                payload: Some(ResponsePayload::Stream(StreamResponse {
                    payload: Some(StreamPayload::EndAck(StreamEndAck { total_bytes })),
                })),
            };
            let _ = Self::send_response(send, end_ack).await;
        }

        send.finish()
            .map_err(|e| GatewayError::Transport(format!("Finish error: {}", e)))?;

        debug!(
            conn_id,
            total_bytes, cancelled, "Bidi stream forwarding completed"
        );
        Ok(())
    }

    /// Try to read a client message without blocking indefinitely.
    ///
    /// Uses a [`MessageReader`] for cancel-safety: if the `tokio::select!`
    /// branch that calls this function is cancelled between reads, the
    /// partial state is preserved in the reader and resumed on the next call.
    ///
    /// Returns `Ok(None)` if the recv side is closed or no data arrives
    /// within a short window (100ms timeout).
    async fn try_read_client_message(
        reader: &mut MessageReader,
        recv: &mut RecvStream,
    ) -> GatewayResult<Option<Request>> {
        match tokio::time::timeout(Duration::from_millis(100), reader.read_next(recv)).await {
            Ok(Ok(req)) => Ok(Some(req)),
            Ok(Err(GatewayError::Transport(_))) => Ok(None), // Stream closed
            Ok(Err(e)) => Err(e),
            Err(_) => Ok(None), // Timeout — no message available
        }
    }

    /// Handle blob upload, download, and delete operations.
    ///
    /// Upload is a multi-message exchange:
    ///   BlobUploadStart → ACK → (BlobUploadChunk → ACK)* → BlobUploadEnd → ACK
    ///
    /// Download and Delete are single request → multi/single response.
    async fn handle_blob_transfer(
        conn_id: u64,
        request_id: Option<crate::protocol::messages::RequestId>,
        blob_req: crate::protocol::messages::BlobRequest,
        send: &mut SendStream,
        recv: &mut RecvStream,
        blob_store: &GatewayBlobStore,
    ) -> GatewayResult<()> {
        match blob_req.action {
            Some(BlobAction::UploadStart(upload_start)) => {
                crate::server::metrics::blob_operation("upload");
                Self::handle_blob_upload(conn_id, request_id, upload_start, send, recv, blob_store)
                    .await
            }
            Some(BlobAction::Download(download_req)) => {
                crate::server::metrics::blob_operation("download");
                Self::handle_blob_download(conn_id, request_id, download_req, send, blob_store)
                    .await
            }
            Some(BlobAction::Delete(delete_req)) => {
                crate::server::metrics::blob_operation("delete");
                let deleted = blob_store.delete(&delete_req.blob_id).await;
                debug!(conn_id, blob_id = %delete_req.blob_id, deleted, "Blob delete");
                let resp = Response {
                    id: request_id,
                    timestamp: Some(Self::current_timestamp()),
                    payload: Some(ResponsePayload::Blob(BlobResponse {
                        payload: Some(BlobPayload::Delete(BlobDeleteResponse {
                            blob_id: delete_req.blob_id,
                        })),
                    })),
                };
                Self::send_response(send, resp).await?;
                send.finish()
                    .map_err(|e| GatewayError::Transport(format!("Finish error: {}", e)))?;
                Ok(())
            }
            _ => {
                let resp = Self::error_response(
                    request_id,
                    ErrorCode::ErrorInvalidRequest,
                    "Invalid or missing blob action",
                );
                Self::send_response(send, resp).await?;
                Ok(())
            }
        }
    }

    /// Handle a multi-message blob upload.
    async fn handle_blob_upload(
        conn_id: u64,
        request_id: Option<crate::protocol::messages::RequestId>,
        upload_start: crate::protocol::messages::BlobUploadStart,
        send: &mut SendStream,
        recv: &mut RecvStream,
        blob_store: &GatewayBlobStore,
    ) -> GatewayResult<()> {
        let blob_id = upload_start.blob_id;
        let total_size = upload_start.total_size;
        let content_type = upload_start.content_type;

        debug!(
            conn_id,
            blob_id = %blob_id,
            total_size,
            "Starting blob upload"
        );

        // Start the upload in the store.
        if let Err(e) = blob_store
            .start_upload(&blob_id, total_size, content_type)
            .await
        {
            let resp =
                Self::error_response(request_id, ErrorCode::ErrorInvalidRequest, &e.to_string());
            Self::send_response(send, resp).await?;
            return Ok(());
        }

        // Send BlobUploadStartAck.
        const MAX_CHUNK_SIZE: u32 = 1_048_576; // 1 MiB
        let start_ack = Response {
            id: request_id,
            timestamp: Some(Self::current_timestamp()),
            payload: Some(ResponsePayload::Blob(BlobResponse {
                payload: Some(BlobPayload::UploadStartAck(BlobUploadStartAck {
                    blob_id: blob_id.clone(),
                    max_chunk_size: MAX_CHUNK_SIZE,
                })),
            })),
        };
        Self::send_response(send, start_ack).await?;

        // Read subsequent chunk / end messages.
        loop {
            let msg = tokio::time::timeout(REQUEST_READ_TIMEOUT, Self::read_request(recv))
                .await
                .map_err(|_| GatewayError::RequestTimeout)??;

            match msg.payload {
                Some(RequestPayload::Blob(blob_msg)) => match blob_msg.action {
                    Some(BlobAction::UploadChunk(chunk)) => {
                        if let Err(e) = blob_store
                            .append_chunk(&chunk.blob_id, chunk.offset, &chunk.data)
                            .await
                        {
                            let resp = Self::error_response(
                                request_id,
                                ErrorCode::ErrorInvalidRequest,
                                &e.to_string(),
                            );
                            Self::send_response(send, resp).await?;
                            break;
                        }

                        let ack = Response {
                            id: request_id,
                            timestamp: Some(Self::current_timestamp()),
                            payload: Some(ResponsePayload::Blob(BlobResponse {
                                payload: Some(BlobPayload::UploadChunkAck(BlobUploadChunkAck {
                                    blob_id: chunk.blob_id,
                                    chunk_index: chunk.chunk_index,
                                })),
                            })),
                        };
                        Self::send_response(send, ack).await?;
                    }
                    Some(BlobAction::UploadEnd(end)) => {
                        let checksum_valid = blob_store
                            .finish_upload(&end.blob_id, &end.final_checksum)
                            .await;

                        let ack = Response {
                            id: request_id,
                            timestamp: Some(Self::current_timestamp()),
                            payload: Some(ResponsePayload::Blob(BlobResponse {
                                payload: Some(BlobPayload::UploadEndAck(BlobUploadEndAck {
                                    blob_id: end.blob_id,
                                    checksum_valid: checksum_valid.is_ok(),
                                })),
                            })),
                        };
                        Self::send_response(send, ack).await?;

                        if checksum_valid.is_err() {
                            warn!(conn_id, blob_id = %blob_id, "Blob upload checksum mismatch");
                        } else {
                            debug!(conn_id, blob_id = %blob_id, "Blob upload completed");
                        }
                        break;
                    }
                    _ => {
                        let resp = Self::error_response(
                            request_id,
                            ErrorCode::ErrorInvalidRequest,
                            "Unexpected blob action during upload",
                        );
                        Self::send_response(send, resp).await?;
                        break;
                    }
                },
                _ => {
                    let resp = Self::error_response(
                        request_id,
                        ErrorCode::ErrorInvalidRequest,
                        "Expected blob message during upload",
                    );
                    Self::send_response(send, resp).await?;
                    break;
                }
            }
        }

        send.finish()
            .map_err(|e| GatewayError::Transport(format!("Finish error: {}", e)))?;
        Ok(())
    }

    /// Handle a blob download request — send data in chunks.
    async fn handle_blob_download(
        conn_id: u64,
        request_id: Option<crate::protocol::messages::RequestId>,
        download_req: crate::protocol::messages::BlobDownloadRequest,
        send: &mut SendStream,
        blob_store: &GatewayBlobStore,
    ) -> GatewayResult<()> {
        let blob_id = download_req.blob_id;
        let offset = download_req.offset as usize;

        let (data, _content_type) = match blob_store.get(&blob_id).await {
            Some(d) => d,
            None => {
                let resp = Self::error_response(
                    request_id,
                    ErrorCode::ErrorInvalidRequest,
                    &format!("Blob not found: {}", blob_id),
                );
                Self::send_response(send, resp).await?;
                send.finish()
                    .map_err(|e| GatewayError::Transport(format!("Finish error: {}", e)))?;
                return Ok(());
            }
        };

        let blob_total_size = data.len() as u64;
        let data = if offset < data.len() {
            &data[offset..]
        } else {
            &[]
        };
        let remaining = data.len() as u64;

        debug!(
            conn_id,
            blob_id = %blob_id,
            blob_total_size,
            remaining,
            "Starting blob download"
        );

        // Send in 1 MiB chunks.
        const DOWNLOAD_CHUNK_SIZE: usize = 1_048_576;
        let mut sent: u64 = 0;

        for chunk_data in data.chunks(DOWNLOAD_CHUNK_SIZE) {
            let is_final = (sent + chunk_data.len() as u64) >= remaining;
            let resp = Response {
                id: request_id,
                timestamp: Some(Self::current_timestamp()),
                payload: Some(ResponsePayload::Blob(BlobResponse {
                    payload: Some(BlobPayload::Download(BlobDownloadResponse {
                        blob_id: blob_id.clone(),
                        total_size: blob_total_size,
                        offset: offset as u64 + sent,
                        data: chunk_data.to_vec(),
                        is_final,
                    })),
                })),
            };
            Self::send_response(send, resp).await?;
            sent += chunk_data.len() as u64;
        }

        // If data was empty, send a single final empty response.
        if data.is_empty() {
            let resp = Response {
                id: request_id,
                timestamp: Some(Self::current_timestamp()),
                payload: Some(ResponsePayload::Blob(BlobResponse {
                    payload: Some(BlobPayload::Download(BlobDownloadResponse {
                        blob_id: blob_id.clone(),
                        total_size: blob_total_size,
                        offset: offset as u64,
                        data: Vec::new(),
                        is_final: true,
                    })),
                })),
            };
            Self::send_response(send, resp).await?;
        }

        send.finish()
            .map_err(|e| GatewayError::Transport(format!("Finish error: {}", e)))?;

        debug!(conn_id, blob_id = %blob_id, sent, "Blob download completed");
        Ok(())
    }

    /// Handle a ControlRequest (Ping or Discovery).
    async fn handle_control_request(
        conn_id: u64,
        request_id: Option<crate::protocol::messages::RequestId>,
        control_req: crate::protocol::messages::ControlRequest,
        service_registry: &ServiceRegistry,
        skill_map: &HashMap<String, String>,
    ) -> Response {
        match control_req.action {
            Some(ControlAction::Ping(ping)) => {
                debug!(conn_id, "Processing Ping");
                Response {
                    id: request_id,
                    timestamp: Some(Self::current_timestamp()),
                    payload: Some(ResponsePayload::Control(ControlResponse {
                        payload: Some(ControlPayload::Pong(PongResponse {
                            client_time: ping.client_time,
                            server_time: Some(Self::current_timestamp()),
                        })),
                    })),
                }
            }
            Some(ControlAction::Discovery(discovery_req)) => {
                debug!(
                    conn_id,
                    pattern = %discovery_req.pattern,
                    "Processing ServiceDiscovery"
                );

                // scan_providers does synchronous filesystem I/O, so
                // run it on the blocking thread pool.
                let pattern = discovery_req.pattern;
                let registry = service_registry.clone();
                let scan_result =
                    tokio::task::spawn_blocking(move || registry.list_services(&pattern)).await;

                let providers = match scan_result {
                    Ok(Ok(providers)) => providers,
                    Ok(Err(e)) => {
                        warn!(
                            conn_id,
                            error = %e,
                            "Service discovery scan failed"
                        );
                        return Self::error_response(
                            request_id,
                            ErrorCode::ErrorInternal,
                            &format!("Service discovery scan failed: {}", e),
                        );
                    }
                    Err(e) => {
                        warn!(
                            conn_id,
                            error = %e,
                            "spawn_blocking panicked during discovery"
                        );
                        return Self::error_response(
                            request_id,
                            ErrorCode::ErrorInternal,
                            "Internal error during service discovery",
                        );
                    }
                };

                let services: Vec<ServiceInfo> = providers
                    .into_iter()
                    .flat_map(|p| {
                        // Find all skill_ids registered under this provider.
                        let skill_ids: Vec<&String> = skill_map
                            .iter()
                            .filter(|(_, pn)| *pn == &p.name)
                            .map(|(sid, _)| sid)
                            .collect();

                        let caps = Capabilities {
                            supports_blob: p.has_blob,
                            supports_streaming: p.has_streaming,
                            ..Default::default()
                        };

                        if skill_ids.is_empty() {
                            // No registry entries — emit provider-level entry (backward compat).
                            vec![ServiceInfo {
                                skill_id: p.name.clone(),
                                provider_name: p.name,
                                version: String::new(),
                                status: ServiceStatus::Healthy.into(),
                                capabilities: Some(caps),
                                metadata: Default::default(),
                                instance_id: String::new(),
                                node_id: String::new(),
                                namespace: String::new(),
                            }]
                        } else {
                            // Emit one ServiceInfo per registered skill.
                            skill_ids
                                .into_iter()
                                .map(|sid| ServiceInfo {
                                    skill_id: sid.clone(),
                                    provider_name: p.name.clone(),
                                    version: String::new(),
                                    status: ServiceStatus::Healthy.into(),
                                    capabilities: Some(caps.clone()),
                                    metadata: Default::default(),
                                    instance_id: String::new(),
                                    node_id: String::new(),
                                    namespace: String::new(),
                                })
                                .collect()
                        }
                    })
                    .collect();

                debug!(
                    conn_id,
                    service_count = services.len(),
                    "ServiceDiscovery completed"
                );

                Response {
                    id: request_id,
                    timestamp: Some(Self::current_timestamp()),
                    payload: Some(ResponsePayload::Control(ControlResponse {
                        payload: Some(ControlPayload::Discovery(ServiceDiscoveryResponse {
                            services,
                        })),
                    })),
                }
            }
            None => Self::error_response(
                request_id,
                ErrorCode::ErrorInvalidRequest,
                "Missing control request action",
            ),
        }
    }

    /// Handle a broadcast request by forwarding to local IPC topic.
    async fn handle_broadcast_request(
        conn_id: u64,
        request_id: Option<crate::protocol::messages::RequestId>,
        req: crate::protocol::messages::BroadcastRequest,
        broadcast_bridge: &BroadcastBridge,
    ) -> Response {
        use crate::protocol::messages::{BroadcastResponse, Priority as ProtoPriority};
        use laic_core::Priority;

        let priority = match req.priority() {
            ProtoPriority::Normal => Priority::Normal,
            ProtoPriority::High => Priority::High,
            ProtoPriority::Emergency => Priority::Emergency,
        };

        debug!(
            conn_id,
            topic = %req.topic_name,
            ?priority,
            payload_len = req.payload.len(),
            "Handling broadcast request"
        );

        match broadcast_bridge
            .publish(req.topic_name, req.payload, req.metadata, priority)
            .await
        {
            Ok(()) => Response {
                id: request_id,
                timestamp: Some(Self::current_timestamp()),
                payload: Some(ResponsePayload::Broadcast(BroadcastResponse {})),
            },
            Err(e) => {
                warn!(conn_id, error = %e, "Broadcast publish failed");
                Self::error_response(
                    request_id,
                    ErrorCode::ErrorInternal,
                    &format!("Broadcast failed: {}", e),
                )
            }
        }
    }

    /// Create an error response
    fn error_response(
        request_id: Option<crate::protocol::messages::RequestId>,
        code: ErrorCode,
        message: &str,
    ) -> Response {
        Self::error_response_with_retry(request_id, code, message, false)
    }

    /// Extract metadata from a request's payload for authentication.
    ///
    /// Only `CallRequest` and `StreamStart` carry a `metadata` map.
    /// Other payload types (Blob, Control, Cancel) have no metadata
    /// field in the proto — they return `None`, which tells the caller
    /// to skip token-based authentication for those request types.
    /// Connection-level security (mTLS) still applies to all requests.
    fn extract_metadata(request: &Request) -> Option<HashMap<String, String>> {
        match &request.payload {
            Some(RequestPayload::Call(call)) => Some(call.metadata.clone()),
            Some(RequestPayload::Stream(stream)) => match &stream.action {
                Some(StreamAction::Start(start)) => Some(start.metadata.clone()),
                _ => None,
            },
            _ => None,
        }
    }

    /// Create an error response with explicit retryable flag
    fn error_response_with_retry(
        request_id: Option<crate::protocol::messages::RequestId>,
        code: ErrorCode,
        message: &str,
        retryable: bool,
    ) -> Response {
        Response {
            id: request_id,
            timestamp: Some(Self::current_timestamp()),
            payload: Some(ResponsePayload::Error(ErrorResponse {
                code: code.into(),
                message: message.to_string(),
                retryable,
                retry_after_ms: 0,
                details: None,
            })),
        }
    }

    /// Map a BridgeError to the appropriate ErrorCode and retryable flag
    fn bridge_error_to_code(err: &BridgeError) -> (ErrorCode, bool) {
        match err {
            BridgeError::Timeout => (ErrorCode::ErrorTimeout, true),
            BridgeError::NotConnected(_) => (ErrorCode::ErrorSkillUnavailable, true),
            BridgeError::ConnectionFailed(_) => (ErrorCode::ErrorSkillUnavailable, true),
            BridgeError::CallFailed(_) => (ErrorCode::ErrorInternal, false),
            BridgeError::SdkError(ref e) => Self::laic_error_to_code(e),
        }
    }

    /// Map a LaicError to the appropriate ErrorCode and retryable flag
    fn laic_error_to_code(err: &LaicError) -> (ErrorCode, bool) {
        match err {
            LaicError::Timeout(_) => (ErrorCode::ErrorTimeout, true),
            LaicError::Contract(ContractError::SkillNotFound(_)) => {
                (ErrorCode::ErrorSkillNotFound, false)
            }
            LaicError::Contract(ContractError::InputValidation(_)) => {
                (ErrorCode::ErrorInvalidRequest, false)
            }
            LaicError::ResourceExhausted(_) => (ErrorCode::ErrorResourceExhausted, false),
            _ => (ErrorCode::ErrorInternal, false),
        }
    }

    /// Get current timestamp
    fn current_timestamp() -> Timestamp {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Timestamp {
            seconds: now.as_secs() as i64,
            nanos: now.subsec_nanos() as i32,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_name_resolution_prefers_field_then_metadata_then_skill_id() {
        use crate::protocol::messages::CallRequest;

        let empty_map = HashMap::new();
        let mut req = CallRequest {
            skill_id: "echo".to_string(),
            payload: Vec::new(),
            timeout_ms: 0,
            metadata: Default::default(),
            provider_name: "p1".to_string(),
        };

        req.metadata
            .insert("provider_name".to_string(), "p2".to_string());

        assert_eq!(Gateway::provider_name_for_call(&req, &empty_map), "p1");

        req.provider_name.clear();
        assert_eq!(Gateway::provider_name_for_call(&req, &empty_map), "p2");

        req.metadata.clear();
        assert_eq!(Gateway::provider_name_for_call(&req, &empty_map), "echo");
    }

    #[test]
    fn provider_name_for_stream_prefers_metadata_then_skill_id() {
        let mut metadata = HashMap::new();
        let empty_map = HashMap::new();

        // Non-empty provider_name in metadata takes priority
        metadata.insert("provider_name".to_string(), "my-provider".to_string());
        assert_eq!(
            Gateway::provider_name_for_stream("echo", &metadata, &empty_map),
            "my-provider"
        );

        // Empty provider_name in metadata falls back to skill_id
        metadata.insert("provider_name".to_string(), String::new());
        assert_eq!(
            Gateway::provider_name_for_stream("echo", &metadata, &empty_map),
            "echo"
        );

        // No provider_name key falls back to skill_id
        metadata.clear();
        assert_eq!(
            Gateway::provider_name_for_stream("echo", &metadata, &empty_map),
            "echo"
        );
    }

    #[test]
    fn provider_name_for_call_uses_skill_map_as_priority_3() {
        use crate::protocol::messages::CallRequest;

        let mut skill_map = HashMap::new();
        skill_map.insert("streaming-echo".to_string(), "echo".to_string());

        let req = CallRequest {
            skill_id: "streaming-echo".to_string(),
            payload: Vec::new(),
            timeout_ms: 0,
            metadata: Default::default(),
            provider_name: String::new(),
        };

        // skill_map resolves streaming-echo → echo
        assert_eq!(Gateway::provider_name_for_call(&req, &skill_map), "echo");
    }

    #[test]
    fn provider_name_for_stream_uses_skill_map_as_priority_2() {
        let metadata = HashMap::new();
        let mut skill_map = HashMap::new();
        skill_map.insert("streaming-echo".to_string(), "echo".to_string());

        // skill_map resolves streaming-echo → echo
        assert_eq!(
            Gateway::provider_name_for_stream("streaming-echo", &metadata, &skill_map),
            "echo"
        );
    }

    #[test]
    fn bridge_error_timeout_maps_to_error_timeout_and_retryable() {
        let err = BridgeError::Timeout;
        let (code, retryable) = Gateway::bridge_error_to_code(&err);
        assert_eq!(code, ErrorCode::ErrorTimeout);
        assert!(retryable);
    }

    #[test]
    fn bridge_error_not_connected_maps_to_unavailable_and_retryable() {
        let err = BridgeError::NotConnected("test-provider".to_string());
        let (code, retryable) = Gateway::bridge_error_to_code(&err);
        assert_eq!(code, ErrorCode::ErrorSkillUnavailable);
        assert!(retryable);
    }

    #[test]
    fn bridge_error_connection_failed_maps_to_unavailable_and_retryable() {
        let err = BridgeError::ConnectionFailed("connection refused".to_string());
        let (code, retryable) = Gateway::bridge_error_to_code(&err);
        assert_eq!(code, ErrorCode::ErrorSkillUnavailable);
        assert!(retryable);
    }

    #[test]
    fn bridge_error_call_failed_maps_to_internal_and_not_retryable() {
        let err = BridgeError::CallFailed("some error".to_string());
        let (code, retryable) = Gateway::bridge_error_to_code(&err);
        assert_eq!(code, ErrorCode::ErrorInternal);
        assert!(!retryable);
    }

    #[test]
    fn error_response_contains_correct_fields() {
        use crate::protocol::messages::RequestId;

        let req_id = Some(RequestId {
            connection_id: 1,
            sequence_id: 42,
        });

        let resp = Gateway::error_response_with_retry(
            req_id,
            ErrorCode::ErrorTimeout,
            "request timed out",
            true,
        );

        let expected_id = Some(RequestId {
            connection_id: 1,
            sequence_id: 42,
        });
        assert_eq!(resp.id, expected_id);
        match resp.payload {
            Some(ResponsePayload::Error(err)) => {
                assert_eq!(err.code, i32::from(ErrorCode::ErrorTimeout));
                assert_eq!(err.message, "request timed out");
                assert!(err.retryable);
            }
            other => panic!("Expected Error payload, got {:?}", other),
        }
    }

    #[test]
    fn error_response_default_not_retryable() {
        let resp = Gateway::error_response(None, ErrorCode::ErrorInternal, "internal");

        match resp.payload {
            Some(ResponsePayload::Error(err)) => {
                assert!(!err.retryable);
            }
            other => panic!("Expected Error payload, got {:?}", other),
        }
    }

    #[test]
    fn sdk_error_timeout_maps_to_error_timeout() {
        let err = BridgeError::SdkError(LaicError::Timeout(Duration::from_secs(5)));
        let (code, retryable) = Gateway::bridge_error_to_code(&err);
        assert_eq!(code, ErrorCode::ErrorTimeout);
        assert!(retryable);
    }

    #[test]
    fn sdk_error_skill_not_found_maps_to_not_found() {
        let err = BridgeError::SdkError(LaicError::Contract(ContractError::SkillNotFound(
            "echo".to_string(),
        )));
        let (code, retryable) = Gateway::bridge_error_to_code(&err);
        assert_eq!(code, ErrorCode::ErrorSkillNotFound);
        assert!(!retryable);
    }

    #[test]
    fn sdk_error_input_validation_maps_to_invalid_request() {
        let err = BridgeError::SdkError(LaicError::Contract(ContractError::InputValidation(
            "bad input".to_string(),
        )));
        let (code, retryable) = Gateway::bridge_error_to_code(&err);
        assert_eq!(code, ErrorCode::ErrorInvalidRequest);
        assert!(!retryable);
    }

    #[test]
    fn sdk_error_resource_exhausted_maps_correctly() {
        let err = BridgeError::SdkError(LaicError::ResourceExhausted("memory".to_string()));
        let (code, retryable) = Gateway::bridge_error_to_code(&err);
        assert_eq!(code, ErrorCode::ErrorResourceExhausted);
        assert!(!retryable);
    }

    #[test]
    fn sdk_error_other_maps_to_internal() {
        let err = BridgeError::SdkError(LaicError::Config("bad config".to_string()));
        let (code, retryable) = Gateway::bridge_error_to_code(&err);
        assert_eq!(code, ErrorCode::ErrorInternal);
        assert!(!retryable);
    }

    // ---------------------------------------------------------------
    // Control request handling
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn handle_ping_returns_pong_with_both_timestamps() {
        use crate::protocol::messages::{control_request, ControlRequest, PingRequest, RequestId};

        let client_time = Timestamp {
            seconds: 1000,
            nanos: 500,
        };

        let control_req = ControlRequest {
            action: Some(control_request::Action::Ping(PingRequest {
                client_time: Some(client_time),
            })),
        };

        let registry = ServiceRegistry::default();
        let req_id = Some(RequestId {
            connection_id: 1,
            sequence_id: 99,
        });

        let resp =
            Gateway::handle_control_request(1, req_id, control_req, &registry, &HashMap::new())
                .await;

        assert_eq!(resp.id, req_id);
        match resp.payload {
            Some(ResponsePayload::Control(ctrl)) => match ctrl.payload {
                Some(ControlPayload::Pong(pong)) => {
                    assert_eq!(pong.client_time, Some(client_time));
                    assert!(pong.server_time.is_some());
                    let st = pong.server_time.unwrap();
                    assert!(st.seconds > 0, "Server time should be non-zero");
                }
                other => panic!("Expected Pong, got {:?}", other),
            },
            other => panic!("Expected Control payload, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn handle_discovery_returns_control_or_error() {
        use crate::protocol::messages::{control_request, ControlRequest, ServiceDiscoveryRequest};

        let control_req = ControlRequest {
            action: Some(control_request::Action::Discovery(
                ServiceDiscoveryRequest {
                    pattern: String::new(),
                },
            )),
        };

        let registry = ServiceRegistry::default();
        let resp =
            Gateway::handle_control_request(1, None, control_req, &registry, &HashMap::new()).await;

        // In a test environment iceoryx2 may not be initialized, so
        // the handler can legitimately return either a successful
        // discovery response (empty list) or an internal error.  We
        // accept both — the important thing is the handler doesn't panic
        // and produces a well-formed Response.
        match resp.payload {
            Some(ResponsePayload::Control(ctrl)) => match ctrl.payload {
                Some(ControlPayload::Discovery(disc)) => {
                    // Successful scan — services list may be empty or
                    // contain leftover services from other tests.
                    let _ = disc.services;
                }
                other => panic!("Expected Discovery, got {:?}", other),
            },
            Some(ResponsePayload::Error(err)) => {
                // iceoryx2 scanner failed — acceptable in test env.
                assert_eq!(err.code, i32::from(ErrorCode::ErrorInternal));
            }
            other => panic!("Expected Control or Error payload, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn handle_control_missing_action_returns_error() {
        use crate::protocol::messages::ControlRequest;

        let control_req = ControlRequest { action: None };
        let registry = ServiceRegistry::default();
        let resp =
            Gateway::handle_control_request(1, None, control_req, &registry, &HashMap::new()).await;

        match resp.payload {
            Some(ResponsePayload::Error(err)) => {
                assert_eq!(err.code, i32::from(ErrorCode::ErrorInvalidRequest));
                assert!(err.message.contains("Missing control request action"));
            }
            other => panic!("Expected Error payload, got {:?}", other),
        }
    }
}
