//! QUIC connection integration tests

use laic_gateway::transport::{QuicClient, QuicServer, QuicServerConfig, SelfSignedCert};
use std::time::Duration;

#[tokio::test]
async fn test_quic_connection() {
    // Generate self-signed certificate
    let cert = SelfSignedCert::generate_localhost().expect("Failed to generate certificate");

    // Create server with random port
    let config = QuicServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    };

    let server = QuicServer::new(config, &cert).expect("Failed to create server");

    let server_addr = server.local_addr().expect("Failed to get server address");

    println!("Server listening on {}", server_addr);

    // Spawn server accept task
    let server_handle = tokio::spawn(async move { server.accept().await });

    // Create client and connect
    let client = QuicClient::new_insecure().expect("Failed to create client");

    let conn = client
        .connect(server_addr, "localhost")
        .await
        .expect("Failed to connect");

    println!("Client connected to {}", conn.remote_address());

    // Wait for server to accept
    let server_conn = server_handle
        .await
        .expect("Server task failed")
        .expect("Server failed to accept connection");

    println!("Server accepted from {}", server_conn.remote_address());

    // Verify connection is established
    assert!(conn.remote_address().port() == server_addr.port());
}

#[tokio::test]
async fn test_accept_with_timeout() {
    let cert = SelfSignedCert::generate_localhost().expect("Failed to generate certificate");

    let config = QuicServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    };

    let server = QuicServer::new(config, &cert).expect("Failed to create server");

    // Test timeout - no client connects, should timeout
    let result = server.accept_with_timeout(Duration::from_millis(100)).await;
    assert!(result.is_err());
    println!("accept_with_timeout correctly timed out");
}
