//! End-to-end gateway tests
//!
//! These tests verify the complete gateway workflow including:
//! - QUIC connection establishment
//! - Request/response handling
//! - Route cleanup on disconnect
//! - Authentication (token-based)

use laic_gateway::config::AuthConfig;
use laic_gateway::protocol::messages::{
    blob_request::Action as BlobAction, blob_response::Payload as BlobPayload,
    request::Payload as RequestPayload, response::Payload as ResponsePayload,
    stream_response::Payload as StreamPayload, BlobDownloadRequest, BlobRequest, BlobUploadChunk,
    BlobUploadEnd, BlobUploadStart, CallRequest, Request, RequestId, Response, StreamRequest,
    StreamStart, Timestamp,
};
use laic_gateway::server::{Gateway, GatewayConfig};
use laic_gateway::transport::QuicClient;
use prost::Message;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

/// Find an available port for testing
fn find_available_port() -> SocketAddr {
    // Gateway uses QUIC (UDP). On Windows, a port that's available for TCP is not
    // guaranteed to be available for UDP (e.g. excluded UDP port ranges), which
    // can surface as WSAEACCES (os error 10013) when binding the QUIC endpoint.
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.local_addr().unwrap()
}

fn e2e_global_semaphore() -> &'static tokio::sync::Semaphore {
    static SEM: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    SEM.get_or_init(|| tokio::sync::Semaphore::new(1))
}

/// Send a length-prefixed protobuf request on a QUIC send stream.
async fn send_request(send: &mut quinn::SendStream, request: &Request) {
    let encoded = request.encode_to_vec();
    let len = encoded.len() as u32;
    send.write_all(&len.to_be_bytes())
        .await
        .expect("Failed to write length");
    send.write_all(&encoded)
        .await
        .expect("Failed to write request body");
}

/// Read a single length-prefixed protobuf response from a QUIC recv stream.
async fn read_response(recv: &mut quinn::RecvStream) -> Response {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .expect("Failed to read response length");
    let resp_len = u32::from_be_bytes(len_buf) as usize;
    let mut resp_buf = vec![0u8; resp_len];
    recv.read_exact(&mut resp_buf)
        .await
        .expect("Failed to read response body");
    Response::decode(&resp_buf[..]).expect("Failed to decode response")
}

/// Test basic gateway startup and shutdown
#[tokio::test]
async fn test_gateway_startup_shutdown() {
    let bind_addr = find_available_port();

    let config = GatewayConfig {
        bind_addr,
        max_connections: 10,
        idle_timeout: Duration::from_secs(60),
        cleanup_interval: Duration::from_secs(10),
        ..Default::default()
    };

    let gateway = Gateway::new(config);

    // Start gateway
    gateway.start().await.expect("Failed to start gateway");
    assert!(gateway.is_running());

    // Stop gateway
    gateway.stop().await;
    assert!(!gateway.is_running());
}
/// Test QUIC client connection to gateway
///
/// Verifies that a QUIC client can connect to a running gateway.
/// Uses Arc<Gateway> to run the accept loop in a background task while
/// the client connects from the foreground.
#[tokio::test]
#[cfg(feature = "dangerous-insecure-tls")]
async fn test_gateway_client_connection() {
    let bind_addr = find_available_port();

    let config = GatewayConfig {
        bind_addr,
        max_connections: 10,
        idle_timeout: Duration::from_secs(60),
        cleanup_interval: Duration::from_secs(10),
        ..Default::default()
    };

    let gateway = Arc::new(Gateway::new(config));
    gateway.start().await.expect("Failed to start gateway");

    // Spawn the accept loop in a background task
    let gw_run = Arc::clone(&gateway);
    let run_handle = tokio::spawn(async move {
        let _ = gw_run.run().await;
    });

    // Give the accept loop a moment to start
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Create insecure client for testing
    let client = QuicClient::new_insecure().expect("Failed to create client");

    // Try to connect
    let connection_result = client.connect(bind_addr, "localhost").await;

    // Connection should succeed
    assert!(
        connection_result.is_ok(),
        "Client connection failed: {:?}",
        connection_result.err()
    );

    // Graceful shutdown: stop() sets running=false, run() exits the accept loop
    gateway.stop().await;
    let _ = run_handle.await;
}

/// Test route cleanup on connection close
#[tokio::test]
async fn test_gateway_route_cleanup() {
    let bind_addr = find_available_port();

    let config = GatewayConfig {
        bind_addr,
        max_connections: 10,
        idle_timeout: Duration::from_secs(1), // Short timeout for testing
        cleanup_interval: Duration::from_millis(100),
        ..Default::default()
    };

    let gateway = Gateway::new(config);

    // Register a route
    let router = gateway.router();
    router
        .register("test-skill".to_string(), "test-provider".to_string(), 1)
        .await
        .expect("Failed to register route");

    assert_eq!(router.route_count().await, 1);

    // Simulate connection disconnect by removing routes for connection 1
    let removed = router.remove_by_connection(1).await;
    assert_eq!(removed, 1);
    assert_eq!(router.route_count().await, 0);
}

// ============================================================================
// Cross-process E2E test: Provider + Gateway + QUIC Client
// ============================================================================

/// Minimal end-to-end test verifying the complete chain:
/// QUIC Client → Gateway → IPC → Provider → Response
///
/// This test:
/// 1. Spawns a local Provider process (hello-skill)
/// 2. Spawns a Gateway process
/// 3. Connects as a QUIC client
/// 4. Sends a CallRequest
/// 5. Verifies the response
///
/// Requires: `cargo build -p hello-skill -p laic-gateway` first
#[tokio::test]
#[cfg(feature = "dangerous-insecure-tls")]
async fn test_e2e_call_request_through_gateway() {
    use laic_test_utils::prelude::*;
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};

    let _permit = e2e_global_semaphore()
        .acquire()
        .await
        .expect("e2e semaphore closed");

    // Cleanup any stale iceoryx2 resources
    for _ in 0..3 {
        cleanup_all_shm();
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    // Use unique provider_name to avoid iceoryx2 ServiceInCorruptedState issues,
    // while skill_id = "echo" matches the EchoSkill's registered identifier.
    // Gateway extracts provider_name from CallRequest.metadata["provider_name"]
    let provider_name = format!(
        "test-provider-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let skill_id = "echo"; // EchoSkill's hardcoded skill_id
    let gateway_addr = find_available_port();

    // ========================================
    // Step 1: Start Provider process
    // ========================================
    let provider_path = get_provider_exe_path().expect("Provider exe not found");
    let mut provider = Command::new(&provider_path)
        .arg("--name")
        .arg(&provider_name)
        .arg("--timeout")
        .arg("60")
        .arg("--quiet")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("Failed to spawn provider");

    // Wait for PROVIDER_READY (in a dedicated thread so we don't risk blocking the tokio runtime)
    let stdout = provider.stdout.take().expect("No stdout");
    let (provider_ready_tx, provider_ready_rx) = tokio::sync::oneshot::channel::<()>();
    std::thread::spawn(move || {
        let mut stdout_reader = BufReader::new(stdout);
        let mut line = String::new();
        let mut provider_ready_tx = Some(provider_ready_tx);

        while stdout_reader.read_line(&mut line).unwrap_or(0) > 0 {
            if line.contains("PROVIDER_READY") {
                if let Some(tx) = provider_ready_tx.take() {
                    let _ = tx.send(());
                }
            }
            line.clear();
        }
    });

    tokio::time::timeout(Duration::from_secs(30), provider_ready_rx)
        .await
        .unwrap_or_else(|_| {
            let _ = provider.kill();
            panic!("Timeout waiting for provider ready");
        })
        .expect("Provider exited before emitting PROVIDER_READY");

    eprintln!("[TEST] Provider ready");

    // ========================================
    // Step 2: Start Gateway process
    // ========================================
    let mut gateway_handle = spawn_gateway(gateway_addr, false).expect("Failed to spawn gateway");
    wait_for_gateway_ready(&mut gateway_handle, Duration::from_secs(30))
        .await
        .expect("Gateway not ready");
    eprintln!("[TEST] Gateway ready at {}", gateway_addr);

    // ========================================
    // Step 3: Connect QUIC client
    // ========================================
    let client = QuicClient::new_insecure().expect("Failed to create QUIC client");
    let connection = client
        .connect(gateway_addr, "localhost")
        .await
        .expect("Failed to connect to gateway");
    eprintln!("[TEST] QUIC connection established");

    // ========================================
    // Step 4: Send CallRequest
    // ========================================
    let (mut send, mut recv) = connection
        .open_bi()
        .await
        .expect("Failed to open bidirectional stream");

    // Build the request with explicit provider_name field + metadata fallback (backward compatibility)
    let mut metadata = std::collections::HashMap::new();
    metadata.insert("provider_name".to_string(), provider_name.clone());

    let request = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 1,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Call(CallRequest {
            skill_id: skill_id.to_string(),
            payload: b"Hello from e2e test!".to_vec(),
            timeout_ms: 30000,
            metadata,
            provider_name: provider_name.clone(),
        })),
    };

    // Encode and send with length prefix
    send_request(&mut send, &request).await;
    send.finish().expect("Failed to finish send");
    eprintln!("[TEST] CallRequest sent");

    // ========================================
    // Step 5: Read response
    // ========================================
    let response = read_response(&mut recv).await;
    eprintln!("[TEST] Response received");

    // ========================================
    // Step 6: Verify response
    // ========================================
    match response.payload {
        Some(ResponsePayload::Call(call_resp)) => {
            eprintln!(
                "[TEST] CallResponse payload: {} bytes",
                call_resp.payload.len()
            );
            // The echo skill returns the input, so verify we got something back
            assert!(
                !call_resp.payload.is_empty(),
                "Response payload should not be empty"
            );
        }
        Some(ResponsePayload::Error(err)) => {
            panic!(
                "Got error response: code={:?}, message={}",
                err.code, err.message
            );
        }
        other => {
            panic!("Unexpected response payload: {:?}", other);
        }
    }

    // ========================================
    // Cleanup
    // ========================================
    drop(connection);
    let _ = gateway_handle.kill();
    let _ = provider.kill();
    let _ = gateway_handle.wait();
    let _ = provider.wait();

    // Final cleanup
    cleanup_all_shm();
    eprintln!("[TEST] E2E test passed!");
}

/// E2E test for streaming path through the gateway:
/// QUIC Client → Gateway → IPC → StreamingEchoSkill → StreamChunks → Gateway → Client
///
/// Verifies the complete streaming lifecycle with actual data:
/// StreamStart(initial_payload) → StreamStartAck → StreamChunk(s) → StreamEndAck
///
/// The StreamingEchoSkill splits the initial_payload into 64-byte chunks and
/// echoes them back.  The test verifies that concatenated chunk data matches
/// the original payload.
#[tokio::test]
#[cfg(feature = "dangerous-insecure-tls")]
async fn test_e2e_streaming_through_gateway() {
    use laic_gateway::protocol::messages::stream_request::Action as StreamAction;
    use laic_test_utils::prelude::*;
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};

    let _permit = e2e_global_semaphore()
        .acquire()
        .await
        .expect("e2e semaphore closed");

    // Cleanup stale iceoryx2 resources
    for _ in 0..3 {
        cleanup_all_shm();
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    let provider_name = format!(
        "test-stream-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let skill_id = "streaming-echo";
    let gateway_addr = find_available_port();

    // ========================================
    // Step 1: Start Provider with --stream
    // ========================================
    let provider_path = get_provider_exe_path().expect("Provider exe not found");
    let mut provider = Command::new(&provider_path)
        .arg("--name")
        .arg(&provider_name)
        .arg("--stream")
        .arg("--timeout")
        .arg("60")
        .arg("--quiet")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("Failed to spawn provider");

    let stdout = provider.stdout.take().expect("No stdout");
    let (provider_ready_tx, provider_ready_rx) = tokio::sync::oneshot::channel::<()>();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let mut tx = Some(provider_ready_tx);
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if line.contains("PROVIDER_READY") {
                if let Some(t) = tx.take() {
                    let _ = t.send(());
                }
            }
            line.clear();
        }
    });

    tokio::time::timeout(Duration::from_secs(30), provider_ready_rx)
        .await
        .unwrap_or_else(|_| {
            let _ = provider.kill();
            panic!("Timeout waiting for provider ready");
        })
        .expect("Provider exited before PROVIDER_READY");
    eprintln!("[TEST-STREAM] Provider ready");

    // ========================================
    // Step 2: Start Gateway
    // ========================================
    let mut gateway_handle = spawn_gateway(gateway_addr, false).expect("Failed to spawn gateway");
    wait_for_gateway_ready(&mut gateway_handle, Duration::from_secs(30))
        .await
        .expect("Gateway not ready");
    eprintln!("[TEST-STREAM] Gateway ready at {}", gateway_addr);

    // ========================================
    // Step 3: Connect QUIC client
    // ========================================
    let client = QuicClient::new_insecure().expect("Failed to create QUIC client");
    let connection = client
        .connect(gateway_addr, "localhost")
        .await
        .expect("Failed to connect to gateway");

    let (mut send, mut recv) = connection
        .open_bi()
        .await
        .expect("Failed to open bidirectional stream");

    // ========================================
    // Step 4: Send StreamRequest(Start) with non-empty payload
    // ========================================
    let mut metadata = std::collections::HashMap::new();
    metadata.insert("provider_name".to_string(), provider_name.clone());

    // Create a recognizable payload (200 bytes) that the StreamingEchoSkill
    // will split into 64-byte chunks and echo back.
    let stream_payload: Vec<u8> = (0..200u8).collect();

    let request = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 1,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Stream(StreamRequest {
            skill_id: skill_id.to_string(),
            action: Some(StreamAction::Start(StreamStart {
                initial_window: 16,
                metadata,
                initial_payload: stream_payload.clone(),
            })),
        })),
    };

    send_request(&mut send, &request).await;
    send.finish().expect("Failed to finish send");
    eprintln!("[TEST-STREAM] StreamRequest(Start) sent");

    // ========================================
    // Step 5: Read responses and verify lifecycle + data content
    // ========================================
    // Expect: StreamStartAck → StreamChunk(s) → StreamEndAck
    let mut got_start_ack = false;
    let mut got_end_ack = false;
    let mut received_data = Vec::new();

    for i in 0..20 {
        let resp = tokio::time::timeout(Duration::from_secs(15), read_response(&mut recv)).await;
        let resp = match resp {
            Ok(r) => r,
            Err(_) => {
                eprintln!("[TEST-STREAM] Timeout reading response #{}", i);
                break;
            }
        };

        match resp.payload {
            Some(ResponsePayload::Stream(sr)) => match sr.payload {
                Some(StreamPayload::StartAck(ack)) => {
                    eprintln!(
                        "[TEST-STREAM] StreamStartAck: initial_window={}",
                        ack.initial_window
                    );
                    got_start_ack = true;
                }
                Some(StreamPayload::Chunk(chunk)) => {
                    eprintln!(
                        "[TEST-STREAM] StreamChunk: seq={}, is_final={}, {} bytes",
                        chunk.sequence,
                        chunk.is_final,
                        chunk.data.len()
                    );
                    received_data.extend_from_slice(&chunk.data);
                    if chunk.is_final {
                        // Continue to collect EndAck
                    }
                }
                Some(StreamPayload::EndAck(end_ack)) => {
                    eprintln!(
                        "[TEST-STREAM] StreamEndAck: total_bytes={}",
                        end_ack.total_bytes
                    );
                    got_end_ack = true;
                    break;
                }
                other => {
                    eprintln!("[TEST-STREAM] Unexpected stream payload: {:?}", other);
                }
            },
            Some(ResponsePayload::Error(err)) => {
                panic!(
                    "[TEST-STREAM] Error: code={:?}, message={}",
                    err.code, err.message
                );
            }
            other => {
                panic!("[TEST-STREAM] Unexpected response payload: {:?}", other);
            }
        }
    }

    assert!(got_start_ack, "Should have received StreamStartAck");
    assert!(got_end_ack, "Should have received StreamEndAck");

    // Verify actual data was echoed back
    assert!(
        !received_data.is_empty(),
        "Should have received non-empty stream data"
    );
    assert_eq!(
        received_data, stream_payload,
        "Echoed stream data should match the initial_payload sent"
    );
    eprintln!(
        "[TEST-STREAM] Data verified: {} bytes echoed correctly",
        received_data.len()
    );

    // ========================================
    // Cleanup
    // ========================================
    drop(connection);
    let _ = gateway_handle.kill();
    let _ = provider.kill();
    let _ = gateway_handle.wait();
    let _ = provider.wait();
    cleanup_all_shm();
    eprintln!("[TEST-STREAM] Streaming E2E test passed!");
}

/// E2E test for blob upload + download through the gateway.
///
/// Blob storage lives in the Gateway's memory, so no Provider process is needed.
/// Upload phase: BlobUploadStart → Ack → BlobUploadChunk(s) → Ack(s) → BlobUploadEnd → Ack
/// Download phase (new QUIC stream): BlobDownloadRequest → BlobDownloadResponse(s)
#[tokio::test]
#[cfg(feature = "dangerous-insecure-tls")]
async fn test_e2e_blob_upload_download_through_gateway() {
    use laic_test_utils::prelude::*;
    use ring::digest;

    let _permit = e2e_global_semaphore()
        .acquire()
        .await
        .expect("e2e semaphore closed");

    // Cleanup stale iceoryx2 resources
    for _ in 0..3 {
        cleanup_all_shm();
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    let gateway_addr = find_available_port();

    // ========================================
    // Step 1: Start Gateway (no Provider needed)
    // ========================================
    let mut gateway_handle = spawn_gateway(gateway_addr, false).expect("Failed to spawn gateway");
    wait_for_gateway_ready(&mut gateway_handle, Duration::from_secs(30))
        .await
        .expect("Gateway not ready");
    eprintln!("[TEST-BLOB] Gateway ready at {}", gateway_addr);

    // ========================================
    // Step 2: Connect QUIC client
    // ========================================
    let client = QuicClient::new_insecure().expect("Failed to create QUIC client");
    let connection = client
        .connect(gateway_addr, "localhost")
        .await
        .expect("Failed to connect to gateway");

    // ========================================
    // Step 3: Upload blob
    // ========================================
    let blob_id = format!(
        "test-blob-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );

    // Create test payload: 2 KiB of recognizable data
    let test_data: Vec<u8> = (0..2048).map(|i| (i % 251) as u8).collect();
    let checksum = digest::digest(&digest::SHA256, &test_data);
    let checksum_bytes = checksum.as_ref().to_vec();

    let (mut send, mut recv) = connection
        .open_bi()
        .await
        .expect("Failed to open upload stream");

    // 3a. BlobUploadStart
    let start_req = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 10,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Blob(BlobRequest {
            action: Some(BlobAction::UploadStart(BlobUploadStart {
                blob_id: blob_id.clone(),
                total_size: test_data.len() as u64,
                content_type: "application/octet-stream".to_string(),
                checksum: checksum_bytes.clone(),
                ttl_seconds: 300,
            })),
        })),
    };
    send_request(&mut send, &start_req).await;
    eprintln!("[TEST-BLOB] BlobUploadStart sent");

    let resp = read_response(&mut recv).await;
    match &resp.payload {
        Some(ResponsePayload::Blob(br)) => match &br.payload {
            Some(BlobPayload::UploadStartAck(ack)) => {
                eprintln!(
                    "[TEST-BLOB] UploadStartAck: blob_id={}, max_chunk_size={}",
                    ack.blob_id, ack.max_chunk_size
                );
                assert_eq!(ack.blob_id, blob_id);
            }
            other => panic!("[TEST-BLOB] Expected UploadStartAck, got: {:?}", other),
        },
        Some(ResponsePayload::Error(err)) => {
            panic!(
                "[TEST-BLOB] Error on UploadStart: code={:?}, message={}",
                err.code, err.message
            );
        }
        other => panic!(
            "[TEST-BLOB] Unexpected response to UploadStart: {:?}",
            other
        ),
    }

    // 3b. BlobUploadChunk (send all data in one chunk)
    let chunk_req = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 11,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Blob(BlobRequest {
            action: Some(BlobAction::UploadChunk(BlobUploadChunk {
                blob_id: blob_id.clone(),
                offset: 0,
                data: test_data.clone(),
                chunk_index: 0,
            })),
        })),
    };
    send_request(&mut send, &chunk_req).await;
    eprintln!(
        "[TEST-BLOB] BlobUploadChunk sent ({} bytes)",
        test_data.len()
    );

    let resp = read_response(&mut recv).await;
    match &resp.payload {
        Some(ResponsePayload::Blob(br)) => match &br.payload {
            Some(BlobPayload::UploadChunkAck(ack)) => {
                assert_eq!(ack.blob_id, blob_id);
                assert_eq!(ack.chunk_index, 0);
                eprintln!("[TEST-BLOB] UploadChunkAck received");
            }
            other => panic!("[TEST-BLOB] Expected UploadChunkAck, got: {:?}", other),
        },
        other => panic!(
            "[TEST-BLOB] Unexpected response to UploadChunk: {:?}",
            other
        ),
    }

    // 3c. BlobUploadEnd
    let end_req = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 12,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Blob(BlobRequest {
            action: Some(BlobAction::UploadEnd(BlobUploadEnd {
                blob_id: blob_id.clone(),
                final_checksum: checksum_bytes.clone(),
            })),
        })),
    };
    send_request(&mut send, &end_req).await;
    eprintln!("[TEST-BLOB] BlobUploadEnd sent");

    let resp = read_response(&mut recv).await;
    match &resp.payload {
        Some(ResponsePayload::Blob(br)) => match &br.payload {
            Some(BlobPayload::UploadEndAck(ack)) => {
                assert_eq!(ack.blob_id, blob_id);
                assert!(ack.checksum_valid, "Checksum should be valid");
                eprintln!(
                    "[TEST-BLOB] UploadEndAck: checksum_valid={}",
                    ack.checksum_valid
                );
            }
            other => panic!("[TEST-BLOB] Expected UploadEndAck, got: {:?}", other),
        },
        other => panic!("[TEST-BLOB] Unexpected response to UploadEnd: {:?}", other),
    }

    // Upload stream should now be finished by gateway; drop it.
    drop(send);
    drop(recv);

    // ========================================
    // Step 4: Download blob (new QUIC stream)
    // ========================================
    let (mut dl_send, mut dl_recv) = connection
        .open_bi()
        .await
        .expect("Failed to open download stream");

    let download_req = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 20,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Blob(BlobRequest {
            action: Some(BlobAction::Download(BlobDownloadRequest {
                blob_id: blob_id.clone(),
                offset: 0,
                length: 0, // 0 = entire blob
            })),
        })),
    };
    send_request(&mut dl_send, &download_req).await;
    dl_send.finish().expect("Failed to finish download send");
    eprintln!("[TEST-BLOB] BlobDownloadRequest sent");

    // Read download response(s) until is_final
    let mut downloaded_data = Vec::new();
    loop {
        let resp = tokio::time::timeout(Duration::from_secs(10), read_response(&mut dl_recv)).await;
        let resp = match resp {
            Ok(r) => r,
            Err(_) => panic!("[TEST-BLOB] Timeout reading download response"),
        };

        match resp.payload {
            Some(ResponsePayload::Blob(br)) => match br.payload {
                Some(BlobPayload::Download(dl_resp)) => {
                    eprintln!(
                        "[TEST-BLOB] DownloadResponse: offset={}, {} bytes, is_final={}",
                        dl_resp.offset,
                        dl_resp.data.len(),
                        dl_resp.is_final
                    );
                    downloaded_data.extend_from_slice(&dl_resp.data);
                    if dl_resp.is_final {
                        break;
                    }
                }
                other => panic!(
                    "[TEST-BLOB] Expected BlobDownloadResponse, got: {:?}",
                    other
                ),
            },
            Some(ResponsePayload::Error(err)) => {
                panic!(
                    "[TEST-BLOB] Error on download: code={:?}, message={}",
                    err.code, err.message
                );
            }
            other => panic!(
                "[TEST-BLOB] Unexpected response during download: {:?}",
                other
            ),
        }
    }

    // ========================================
    // Step 5: Verify downloaded data
    // ========================================
    assert_eq!(
        downloaded_data.len(),
        test_data.len(),
        "Downloaded size should match uploaded size"
    );
    assert_eq!(
        downloaded_data, test_data,
        "Downloaded data should match uploaded data"
    );

    let download_checksum = digest::digest(&digest::SHA256, &downloaded_data);
    assert_eq!(
        download_checksum.as_ref(),
        checksum_bytes.as_slice(),
        "SHA-256 checksum of downloaded data should match"
    );
    eprintln!("[TEST-BLOB] Data integrity verified (SHA-256 match)");

    // ========================================
    // Cleanup
    // ========================================
    drop(connection);
    let _ = gateway_handle.kill();
    let _ = gateway_handle.wait();
    cleanup_all_shm();
    eprintln!("[TEST-BLOB] Blob E2E test passed!");
}

// ============================================================================
// Authentication integration tests (in-process, no Provider needed)
// ============================================================================

/// Helper: start a Gateway with token auth, connect a QUIC client,
/// and return the connection.  The gateway run loop is spawned in
/// the background.  Caller must keep `_gateway` alive.
#[cfg(feature = "dangerous-insecure-tls")]
struct AuthTestFixture {
    connection: quinn::Connection,
    _gateway: Arc<Gateway>,
    _run_handle: tokio::task::JoinHandle<()>,
}

#[cfg(feature = "dangerous-insecure-tls")]
impl AuthTestFixture {
    async fn new(tokens: Vec<String>) -> Self {
        let bind_addr = find_available_port();
        let config = GatewayConfig {
            bind_addr,
            max_connections: 10,
            idle_timeout: Duration::from_secs(60),
            cleanup_interval: Duration::from_secs(0), // disable cleanup
            auth: AuthConfig { tokens },
            ..Default::default()
        };

        let gateway = Arc::new(Gateway::new(config));
        gateway.start().await.expect("Failed to start gateway");

        let gw = Arc::clone(&gateway);
        let run_handle = tokio::spawn(async move {
            let _ = gw.run().await;
        });

        tokio::time::sleep(Duration::from_millis(50)).await;

        let client = QuicClient::new_insecure().expect("Failed to create QUIC client");
        let connection = client
            .connect(bind_addr, "localhost")
            .await
            .expect("Failed to connect");

        Self {
            connection,
            _gateway: gateway,
            _run_handle: run_handle,
        }
    }

    async fn shutdown(self) {
        drop(self.connection);
        self._gateway.stop().await;
        let _ = self._run_handle.await;
    }
}

/// Valid token in CallRequest metadata → CallResponse (or skill-not-found error,
/// but NOT ErrorUnauthenticated).
#[tokio::test]
#[cfg(feature = "dangerous-insecure-tls")]
async fn test_auth_valid_token_passes() {
    let fixture = AuthTestFixture::new(vec!["test-secret-123".to_string()]).await;

    let (mut send, mut recv) = fixture
        .connection
        .open_bi()
        .await
        .expect("Failed to open stream");

    let mut metadata = std::collections::HashMap::new();
    metadata.insert("auth_token".to_string(), "test-secret-123".to_string());

    let request = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 1,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Call(CallRequest {
            skill_id: "nonexistent-skill".to_string(),
            payload: b"hello".to_vec(),
            timeout_ms: 5000,
            metadata,
            provider_name: "nonexistent-provider".to_string(),
        })),
    };

    send_request(&mut send, &request).await;
    send.finish().expect("finish send");

    let response = tokio::time::timeout(Duration::from_secs(10), read_response(&mut recv))
        .await
        .expect("Timeout reading response");

    // Auth should pass; we expect a skill-not-found or timeout error (NOT unauthenticated)
    match response.payload {
        Some(ResponsePayload::Error(err)) => {
            assert_ne!(
                err.code,
                i32::from(laic_gateway::protocol::messages::ErrorCode::ErrorUnauthenticated),
                "Should not get ErrorUnauthenticated with valid token"
            );
        }
        Some(ResponsePayload::Call(_)) => {
            // Unexpected but acceptable (skill somehow resolved)
        }
        other => {
            panic!("Unexpected response: {:?}", other);
        }
    }

    fixture.shutdown().await;
}

/// Invalid token → ErrorUnauthenticated
#[tokio::test]
#[cfg(feature = "dangerous-insecure-tls")]
async fn test_auth_invalid_token_rejected() {
    let fixture = AuthTestFixture::new(vec!["correct-token".to_string()]).await;

    let (mut send, mut recv) = fixture
        .connection
        .open_bi()
        .await
        .expect("Failed to open stream");

    let mut metadata = std::collections::HashMap::new();
    metadata.insert("auth_token".to_string(), "wrong-token".to_string());

    let request = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 1,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Call(CallRequest {
            skill_id: "echo".to_string(),
            payload: b"hello".to_vec(),
            timeout_ms: 5000,
            metadata,
            provider_name: "echo".to_string(),
        })),
    };

    send_request(&mut send, &request).await;
    send.finish().expect("finish send");

    let response = tokio::time::timeout(Duration::from_secs(10), read_response(&mut recv))
        .await
        .expect("Timeout reading response");

    match response.payload {
        Some(ResponsePayload::Error(err)) => {
            assert_eq!(
                err.code,
                i32::from(laic_gateway::protocol::messages::ErrorCode::ErrorUnauthenticated),
                "Should get ErrorUnauthenticated for invalid token, got: {}",
                err.message
            );
        }
        other => {
            panic!("Expected ErrorUnauthenticated, got: {:?}", other);
        }
    }

    fixture.shutdown().await;
}

/// Missing token → ErrorUnauthenticated
#[tokio::test]
#[cfg(feature = "dangerous-insecure-tls")]
async fn test_auth_missing_token_rejected() {
    let fixture = AuthTestFixture::new(vec!["secret".to_string()]).await;

    let (mut send, mut recv) = fixture
        .connection
        .open_bi()
        .await
        .expect("Failed to open stream");

    // No auth_token in metadata
    let request = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 1,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Call(CallRequest {
            skill_id: "echo".to_string(),
            payload: b"hello".to_vec(),
            timeout_ms: 5000,
            metadata: Default::default(),
            provider_name: "echo".to_string(),
        })),
    };

    send_request(&mut send, &request).await;
    send.finish().expect("finish send");

    let response = tokio::time::timeout(Duration::from_secs(10), read_response(&mut recv))
        .await
        .expect("Timeout reading response");

    match response.payload {
        Some(ResponsePayload::Error(err)) => {
            assert_eq!(
                err.code,
                i32::from(laic_gateway::protocol::messages::ErrorCode::ErrorUnauthenticated),
                "Should get ErrorUnauthenticated for missing token"
            );
        }
        other => {
            panic!("Expected ErrorUnauthenticated, got: {:?}", other);
        }
    }

    fixture.shutdown().await;
}

/// Control/Ping requests require prior authentication when token auth is enabled.
#[tokio::test]
#[cfg(feature = "dangerous-insecure-tls")]
async fn test_auth_control_ping_requires_prior_auth() {
    use laic_gateway::protocol::messages::{
        control_request::Action as ControlAction, control_response::Payload as ControlPayload,
        ControlRequest, PingRequest,
    };

    let fixture = AuthTestFixture::new(vec!["secret".to_string()]).await;

    let (mut send, mut recv) = fixture
        .connection
        .open_bi()
        .await
        .expect("Failed to open stream");

    // Send a Ping control request (no metadata possible)
    let request = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 1,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Control(ControlRequest {
            action: Some(ControlAction::Ping(PingRequest {
                client_time: Some(Timestamp {
                    seconds: 100,
                    nanos: 0,
                }),
            })),
        })),
    };

    send_request(&mut send, &request).await;
    send.finish().expect("finish send");

    let response = tokio::time::timeout(Duration::from_secs(10), read_response(&mut recv))
        .await
        .expect("Timeout reading response");

    // When token auth is enabled, an unauthenticated connection must not
    // be able to issue Control requests (Ping has no metadata field).
    match response.payload {
        Some(ResponsePayload::Error(err)) => {
            assert_eq!(
                err.code,
                i32::from(laic_gateway::protocol::messages::ErrorCode::ErrorUnauthenticated),
                "Ping should be rejected before authentication"
            );
        }
        other => panic!("Expected ErrorUnauthenticated, got: {:?}", other),
    }

    // Authenticate via a CallRequest carrying auth_token in metadata.
    let (mut send, mut recv) = fixture
        .connection
        .open_bi()
        .await
        .expect("Failed to open stream");

    let mut metadata = std::collections::HashMap::new();
    metadata.insert("auth_token".to_string(), "secret".to_string());

    let auth_request = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 2,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Call(CallRequest {
            skill_id: "nonexistent-skill".to_string(),
            payload: b"auth".to_vec(),
            timeout_ms: 5000,
            metadata,
            provider_name: "nonexistent-provider".to_string(),
        })),
    };

    send_request(&mut send, &auth_request).await;
    send.finish().expect("finish send");

    let auth_response = tokio::time::timeout(Duration::from_secs(10), read_response(&mut recv))
        .await
        .expect("Timeout reading response");

    match auth_response.payload {
        Some(ResponsePayload::Error(err)) => {
            assert_ne!(
                err.code,
                i32::from(laic_gateway::protocol::messages::ErrorCode::ErrorUnauthenticated),
                "Authentication CallRequest should not be rejected"
            );
        }
        Some(ResponsePayload::Call(_)) => {
            // Unexpected but acceptable.
        }
        other => panic!("Unexpected auth response: {:?}", other),
    }

    // After the connection is authenticated once, Control/Ping should succeed.
    let (mut send, mut recv) = fixture
        .connection
        .open_bi()
        .await
        .expect("Failed to open stream");

    let request = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 3,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Control(ControlRequest {
            action: Some(ControlAction::Ping(PingRequest {
                client_time: Some(Timestamp {
                    seconds: 100,
                    nanos: 0,
                }),
            })),
        })),
    };

    send_request(&mut send, &request).await;
    send.finish().expect("finish send");

    let response = tokio::time::timeout(Duration::from_secs(10), read_response(&mut recv))
        .await
        .expect("Timeout reading response");

    match response.payload {
        Some(ResponsePayload::Control(ctrl)) => match ctrl.payload {
            Some(ControlPayload::Pong(pong)) => {
                assert!(pong.server_time.is_some(), "Pong should have server_time");
            }
            other => panic!("Expected Pong, got: {:?}", other),
        },
        other => panic!("Expected Control response after auth, got: {:?}", other),
    }

    fixture.shutdown().await;
}

/// NoopAuth (empty token list) allows any request
#[tokio::test]
#[cfg(feature = "dangerous-insecure-tls")]
async fn test_auth_noop_allows_all() {
    let fixture = AuthTestFixture::new(vec![]).await; // empty = NoopAuth

    let (mut send, mut recv) = fixture
        .connection
        .open_bi()
        .await
        .expect("Failed to open stream");

    // No auth_token — should still pass with NoopAuth
    let request = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 1,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Call(CallRequest {
            skill_id: "echo".to_string(),
            payload: b"hello".to_vec(),
            timeout_ms: 5000,
            metadata: Default::default(),
            provider_name: "echo".to_string(),
        })),
    };

    send_request(&mut send, &request).await;
    send.finish().expect("finish send");

    let response = tokio::time::timeout(Duration::from_secs(10), read_response(&mut recv))
        .await
        .expect("Timeout reading response");

    // Should NOT get ErrorUnauthenticated
    match response.payload {
        Some(ResponsePayload::Error(err)) => {
            assert_ne!(
                err.code,
                i32::from(laic_gateway::protocol::messages::ErrorCode::ErrorUnauthenticated),
                "NoopAuth should not reject requests"
            );
        }
        _ => {
            // Any non-auth error is acceptable (skill not found, etc.)
        }
    }

    fixture.shutdown().await;
}

/// Handshake with TokenAuth establishes connection identity, enabling Control requests.
#[tokio::test]
#[cfg(feature = "dangerous-insecure-tls")]
async fn test_auth_handshake_token_allows_control_ping() {
    use laic_gateway::protocol::messages::{
        auth_info, control_request::Action as ControlAction,
        control_response::Payload as ControlPayload, AuthInfo, ControlRequest, HandshakeRequest,
        PingRequest, ProtocolVersion, TokenAuth,
    };

    let fixture = AuthTestFixture::new(vec!["secret".to_string()]).await;

    // 1) Perform handshake with token auth.
    let (mut send, mut recv) = fixture
        .connection
        .open_bi()
        .await
        .expect("Failed to open stream");

    let request = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 1,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Handshake(HandshakeRequest {
            client_version: Some(ProtocolVersion {
                major: 1,
                minor: 2,
                patch: 0,
            }),
            client_capabilities: None,
            auth: Some(AuthInfo {
                method: Some(auth_info::Method::Token(TokenAuth {
                    token: "secret".to_string(),
                    token_type: "bearer".to_string(),
                })),
            }),
            client_id: "test-client".to_string(),
            client_name: "test-client".to_string(),
            expected_server_fingerprint: vec![],
        })),
    };

    send_request(&mut send, &request).await;
    send.finish().expect("finish send");

    let response = tokio::time::timeout(Duration::from_secs(10), read_response(&mut recv))
        .await
        .expect("Timeout reading response");

    match response.payload {
        Some(ResponsePayload::Handshake(_)) => {}
        other => panic!("Expected HandshakeResponse, got: {:?}", other),
    }

    // 2) Control/Ping should be allowed after handshake.
    let (mut send, mut recv) = fixture
        .connection
        .open_bi()
        .await
        .expect("Failed to open stream");

    let ping = Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: 2,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Control(ControlRequest {
            action: Some(ControlAction::Ping(PingRequest {
                client_time: Some(Timestamp {
                    seconds: 100,
                    nanos: 0,
                }),
            })),
        })),
    };

    send_request(&mut send, &ping).await;
    send.finish().expect("finish send");

    let response = tokio::time::timeout(Duration::from_secs(10), read_response(&mut recv))
        .await
        .expect("Timeout reading response");

    match response.payload {
        Some(ResponsePayload::Control(ctrl)) => match ctrl.payload {
            Some(ControlPayload::Pong(_)) => {}
            other => panic!("Expected Pong, got: {:?}", other),
        },
        other => panic!("Expected Control response, got: {:?}", other),
    }

    fixture.shutdown().await;
}

/// Get the path to the provider executable
fn get_provider_exe_path() -> Option<std::path::PathBuf> {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").ok()?;
    let workspace_root = std::path::Path::new(&manifest_dir).parent()?.parent()?;

    let exe_name = if cfg!(windows) {
        "provider.exe"
    } else {
        "provider"
    };

    let debug_path = workspace_root.join("target/debug").join(exe_name);
    let release_path = workspace_root.join("target/release").join(exe_name);

    if debug_path.exists() {
        Some(debug_path)
    } else if release_path.exists() {
        Some(release_path)
    } else {
        None
    }
}
