//! mTLS integration tests
//!
//! Verify mutual TLS client certificate authentication through the full
//! QUIC stack (quinn ↔ rustls).  Each test requires the
//! `dangerous-insecure-tls` feature which is activated via the
//! `[dev-dependencies]` self-reference in Cargo.toml.

#![cfg(feature = "dangerous-insecure-tls")]

use laic_gateway::config::GatewayConfig;
use laic_gateway::server::Gateway;
use laic_gateway::transport::{QuicClient, TestCa};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

/// Find an available port for testing.
fn find_available_port() -> SocketAddr {
    // Gateway uses QUIC (UDP). Pick a port that is actually available for UDP.
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.local_addr().unwrap()
}

/// Helper: start a gateway with the given config, return the gateway handle
/// and a join handle for the accept loop.
async fn start_gateway(config: GatewayConfig) -> (Arc<Gateway>, tokio::task::JoinHandle<()>) {
    let gateway = Arc::new(Gateway::new(config));
    gateway.start().await.expect("Failed to start gateway");
    let gw = Arc::clone(&gateway);
    let handle = tokio::spawn(async move {
        let _ = gw.run().await;
    });
    // Give the accept loop a moment to start
    tokio::time::sleep(Duration::from_millis(50)).await;
    (gateway, handle)
}

/// Build a gateway config with mTLS enabled.
fn mtls_config(
    bind_addr: SocketAddr,
    ca_pem_path: &std::path::Path,
    require: bool,
) -> GatewayConfig {
    GatewayConfig {
        bind_addr,
        max_connections: 10,
        idle_timeout: Duration::from_secs(60),
        cleanup_interval: Duration::from_secs(10),
        tls: laic_gateway::config::TlsConfig {
            client_ca_path: Some(ca_pem_path.to_path_buf()),
            require_client_cert: require,
            ..Default::default()
        },
        ..Default::default()
    }
}

/// Write bytes to a temporary file and return its path.
fn write_temp_file(name: &str, data: &[u8]) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join("laic_mtls_tests");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    std::fs::write(&path, data).unwrap();
    path
}

// -----------------------------------------------------------------------
// Test cases
// -----------------------------------------------------------------------

/// Client with a valid certificate connects to a server that requires
/// client certs.  Connection should succeed.
#[tokio::test]
async fn test_mtls_connection_success() {
    let ca = TestCa::generate().unwrap();
    let ca_path = write_temp_file("mtls_ca_success.pem", &ca.cert_pem);
    let bind_addr = find_available_port();

    let config = mtls_config(bind_addr, &ca_path, true);
    let (gateway, run_handle) = start_gateway(config).await;

    let (cert, key) = ca.issue_client_cert("test-client").unwrap();
    let client =
        QuicClient::new_insecure_with_client_cert(cert, key).expect("Failed to create mTLS client");

    let result = client.connect(bind_addr, "localhost").await;
    assert!(result.is_ok(), "mTLS connection failed: {:?}", result.err());

    gateway.stop().await;
    let _ = run_handle.await;
}

/// Server requires client cert but client presents none.  The connection
/// should either fail during handshake or be closed by the server shortly
/// after (before any stream can be used).
#[tokio::test]
async fn test_mtls_reject_no_client_cert() {
    let ca = TestCa::generate().unwrap();
    let ca_path = write_temp_file("mtls_ca_reject.pem", &ca.cert_pem);
    let bind_addr = find_available_port();

    let config = mtls_config(bind_addr, &ca_path, true);
    let (gateway, run_handle) = start_gateway(config).await;

    // Plain insecure client — no client certificate
    let client = QuicClient::new_insecure().expect("Failed to create client");

    // The connect() may succeed initially because the client-side handshake
    // completes before the server verifies the (missing) client cert.
    // The rejection surfaces when the server closes the connection.
    let failed = match client.connect(bind_addr, "localhost").await {
        Err(_) => true, // Rejected at handshake level
        Ok(conn) => {
            // Try to use the connection; it should be closed by the server.
            tokio::time::sleep(Duration::from_millis(100)).await;
            match conn.open_bi().await {
                Err(_) => true,
                Ok((mut send, _recv)) => {
                    // Try writing — if the server closed, this should fail.
                    send.write_all(b"test").await.is_err()
                }
            }
        }
    };

    assert!(failed, "Expected server to reject unauthenticated client");

    gateway.stop().await;
    let _ = run_handle.await;
}

/// Server has mTLS enabled but does NOT require a client cert.  A client
/// without a cert should still connect successfully.
#[tokio::test]
async fn test_mtls_optional_allows_no_cert() {
    let ca = TestCa::generate().unwrap();
    let ca_path = write_temp_file("mtls_ca_optional.pem", &ca.cert_pem);
    let bind_addr = find_available_port();

    let config = mtls_config(bind_addr, &ca_path, false); // require=false
    let (gateway, run_handle) = start_gateway(config).await;

    // Plain insecure client — no client certificate
    let client = QuicClient::new_insecure().expect("Failed to create client");

    let result = client.connect(bind_addr, "localhost").await;
    assert!(
        result.is_ok(),
        "Optional mTLS should accept no-cert client: {:?}",
        result.err()
    );

    gateway.stop().await;
    let _ = run_handle.await;
}

/// No client_ca_path → backward-compatible behavior (no client auth).
#[tokio::test]
async fn test_no_client_ca_backward_compat() {
    let bind_addr = find_available_port();

    let config = GatewayConfig {
        bind_addr,
        max_connections: 10,
        idle_timeout: Duration::from_secs(60),
        cleanup_interval: Duration::from_secs(10),
        ..Default::default()
    };
    let (gateway, run_handle) = start_gateway(config).await;

    let client = QuicClient::new_insecure().expect("Failed to create client");
    let result = client.connect(bind_addr, "localhost").await;
    assert!(
        result.is_ok(),
        "Backward compat connection failed: {:?}",
        result.err()
    );

    gateway.stop().await;
    let _ = run_handle.await;
}

/// Client presents a certificate signed by a DIFFERENT CA than the one
/// the server trusts.  The connection should fail.
#[tokio::test]
async fn test_mtls_reject_wrong_ca() {
    let server_ca = TestCa::generate().unwrap();
    let wrong_ca = TestCa::generate().unwrap();

    let ca_path = write_temp_file("mtls_ca_right.pem", &server_ca.cert_pem);
    let bind_addr = find_available_port();

    let config = mtls_config(bind_addr, &ca_path, true);
    let (gateway, run_handle) = start_gateway(config).await;

    // Issue client cert from the WRONG CA
    let (cert, key) = wrong_ca.issue_client_cert("wrong-ca-client").unwrap();
    let client =
        QuicClient::new_insecure_with_client_cert(cert, key).expect("Failed to create mTLS client");

    // Same pattern: connect may succeed, but the connection will be closed.
    let failed = match client.connect(bind_addr, "localhost").await {
        Err(_) => true,
        Ok(conn) => {
            tokio::time::sleep(Duration::from_millis(100)).await;
            match conn.open_bi().await {
                Err(_) => true,
                Ok((mut send, _recv)) => send.write_all(b"test").await.is_err(),
            }
        }
    };

    assert!(failed, "Expected wrong-CA cert to be rejected");

    gateway.stop().await;
    let _ = run_handle.await;
}
