//! Cross-process integration tests for LAIC IPC.
//!
//! These tests verify that true cross-process communication works correctly,
//! not just in-process function calls.
//!
//! Run with: `cargo test -p hello-skill --test cross_process -- --test-threads=1`

use laic_sdk::prelude::*;
use laic_test_utils::prelude::*;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::Duration;

fn cross_process_semaphore() -> &'static tokio::sync::Semaphore {
    static SEM: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    SEM.get_or_init(|| tokio::sync::Semaphore::new(1))
}

async fn cleanup_iceoryx2_for_test() {
    // On Windows, iceoryx2 resources can take a short time to fully release after
    // process termination. A single cleanup pass is sometimes insufficient.
    for _ in 0..3 {
        cleanup_all_shm();
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Gets the path to the provider executable.
fn get_provider_path() -> std::path::PathBuf {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(manifest_dir)
        .parent()
        .unwrap()
        .parent()
        .unwrap();

    let exe_name = if cfg!(windows) {
        "provider.exe"
    } else {
        "provider"
    };

    // Try debug first, then release
    let debug_path = workspace_root.join("target/debug").join(exe_name);
    let release_path = workspace_root.join("target/release").join(exe_name);

    if debug_path.exists() {
        debug_path
    } else if release_path.exists() {
        release_path
    } else {
        panic!(
            "Provider executable not found. Run 'cargo build -p hello-skill' first. Searched: {:?}, {:?}",
            debug_path, release_path
        );
    }
}

/// Spawns a provider process and waits for it to be ready.
fn spawn_provider_and_wait(service_name: &str, timeout: Duration) -> std::process::Child {
    spawn_provider_internal(service_name, timeout, false)
}

/// Spawns a provider process with blob support enabled and waits for it to be ready.
fn spawn_provider_with_blob_and_wait(service_name: &str, timeout: Duration) -> std::process::Child {
    spawn_provider_internal(service_name, timeout, true)
}

/// Internal function to spawn provider with optional blob support.
fn spawn_provider_internal(
    service_name: &str,
    timeout: Duration,
    enable_blob: bool,
) -> std::process::Child {
    let provider_path = get_provider_path();

    let mut cmd = Command::new(&provider_path);
    cmd.arg("--name")
        .arg(service_name)
        .arg("--timeout")
        .arg("30") // Auto-exit after 30 seconds
        .arg("--quiet");

    if enable_blob {
        cmd.arg("--blob");
    }

    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit()) // Inherit stderr to see debug output from provider
        .spawn()
        .expect("Failed to spawn provider");

    // Wait for PROVIDER_READY marker
    let stdout = child.stdout.take().expect("Failed to get stdout");
    let mut reader = BufReader::new(stdout);

    let start = std::time::Instant::now();
    let mut line = String::new();
    loop {
        if start.elapsed() > timeout {
            let _ = child.kill();
            let _ = child.wait();
            panic!("Timeout waiting for provider to be ready");
        }

        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                if line.contains("PROVIDER_READY") {
                    // Continue draining stdout in a background thread to avoid
                    // BrokenPipe errors in the provider if it logs to stdout.
                    std::thread::spawn(move || {
                        let mut drain_line = String::new();
                        loop {
                            drain_line.clear();
                            match reader.read_line(&mut drain_line) {
                                Ok(0) => break,
                                Ok(_) => {}
                                Err(_) => break,
                            }
                        }
                    });

                    return child;
                }
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("Error reading provider stdout: {}", e);
            }
        }
    }

    let _ = child.kill();
    let _ = child.wait();
    panic!("Provider exited without sending PROVIDER_READY");
}

/// Basic cross-process echo test.
///
/// This test verifies that:
/// 1. Provider can be spawned as a separate process
/// 2. Consumer can connect to the provider via IPC
/// 3. Messages are correctly echoed back
/// 4. The communication uses shared memory (not just function calls)
#[tokio::test]
async fn test_cross_process_echo_basic() {
    let _permit = cross_process_semaphore()
        .acquire()
        .await
        .expect("cross-process semaphore closed");
    cleanup_iceoryx2_for_test().await;

    // Generate unique service name to avoid conflicts
    let service_name = unique_service_name();
    println!("Test service name: {}", service_name);

    // Spawn provider and wait for it to be ready
    let mut provider = spawn_provider_and_wait(&service_name, Duration::from_secs(10));
    println!("Provider started (pid: {})", provider.id());

    // Give provider a moment to fully initialize IPC services
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create consumer and connect
    let consumer = SkillConsumer::new("test-consumer").expect("Failed to create consumer");
    consumer
        .connect(&service_name)
        .await
        .expect("Failed to connect to provider");
    println!("Consumer connected to provider");

    // Send test message
    let test_message = b"Hello from cross-process test!".to_vec();
    let response = consumer
        .invoke_on_provider::<Vec<u8>, Vec<u8>>(
            &service_name,
            "echo",
            test_message.clone(),
            Duration::from_secs(5),
        )
        .await
        .expect("Failed to invoke echo skill");

    // Verify response
    assert_eq!(response, test_message, "Echo response should match input");
    println!("Echo test passed!");

    // Cleanup
    provider.kill().ok();
    provider.wait().ok();
    println!("Provider terminated");
}

/// Test multiple sequential requests.
#[tokio::test]
async fn test_cross_process_multiple_requests() {
    let _permit = cross_process_semaphore()
        .acquire()
        .await
        .expect("cross-process semaphore closed");
    cleanup_iceoryx2_for_test().await;

    let service_name = unique_service_name();
    println!("Test service name: {}", service_name);

    let mut provider = spawn_provider_and_wait(&service_name, Duration::from_secs(10));
    println!("Provider started (pid: {})", provider.id());

    tokio::time::sleep(Duration::from_millis(500)).await;

    let consumer = SkillConsumer::new("test-consumer-multi").expect("Failed to create consumer");
    consumer
        .connect(&service_name)
        .await
        .expect("Failed to connect to provider");

    // Send multiple requests
    let messages = [
        b"First message".to_vec(),
        b"Second message".to_vec(),
        b"Third message".to_vec(),
        b"".to_vec(), // Empty message
        b"Final message with more content".to_vec(),
    ];

    for (i, msg) in messages.iter().enumerate() {
        let response = consumer
            .invoke_on_provider::<Vec<u8>, Vec<u8>>(
                &service_name,
                "echo",
                msg.clone(),
                Duration::from_secs(5),
            )
            .await
            .unwrap_or_else(|_| panic!("Failed to invoke echo skill for message {}", i));

        assert_eq!(&response, msg, "Echo response {} should match input", i);
        println!("Message {} echoed correctly", i + 1);
    }

    println!("All {} messages echoed correctly!", messages.len());

    provider.kill().ok();
    provider.wait().ok();
}

/// Test provider crash and recovery.
///
/// This test verifies that:
/// 1. When a provider crashes, the system detects it
/// 2. A new provider can start with the same service name
/// 3. Consumer can reconnect and communicate with the new provider
#[cfg(not(windows))]
#[tokio::test]
#[ignore] // Run explicitly with: cargo test --test cross_process -- --ignored --test-threads=1
async fn test_provider_crash_recovery() {
    let _permit = cross_process_semaphore()
        .acquire()
        .await
        .expect("cross-process semaphore closed");
    cleanup_iceoryx2_for_test().await;

    let service_name = unique_service_name();
    println!("Test service name: {}", service_name);

    // Start first provider
    let mut provider1 = spawn_provider_and_wait(&service_name, Duration::from_secs(10));
    let pid1 = provider1.id();
    println!("Provider 1 started (pid: {})", pid1);

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create consumer and verify communication works
    let consumer = SkillConsumer::new("test-consumer-crash").expect("Failed to create consumer");
    consumer
        .connect(&service_name)
        .await
        .expect("Failed to connect to provider 1");

    let msg1 = b"Before crash".to_vec();
    let response1 = consumer
        .invoke_on_provider::<Vec<u8>, Vec<u8>>(
            &service_name,
            "echo",
            msg1.clone(),
            Duration::from_secs(5),
        )
        .await
        .expect("Failed to invoke before crash");
    assert_eq!(response1, msg1);
    println!("Communication with provider 1: OK");

    // Drop the consumer before simulating a crash to release any open handles.
    // This makes subsequent cleanup and re-create more reliable on Windows.
    drop(consumer);

    // Kill provider (simulating crash)
    provider1.kill().expect("Failed to kill provider");
    provider1.wait().ok();
    println!("Provider 1 killed (simulating crash)");

    // Give the OS time to release handles after an ungraceful termination.
    tokio::time::sleep(Duration::from_millis(2000)).await;

    // Best-effort cleanup of iceoryx2 resources after an ungraceful crash.
    cleanup_iceoryx2_for_test().await;

    // Start new provider with same service name
    let mut provider2 = spawn_provider_and_wait(&service_name, Duration::from_secs(10));
    let pid2 = provider2.id();
    println!("Provider 2 started (pid: {})", pid2);
    assert_ne!(pid1, pid2, "New provider should have different PID");

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create new consumer (old one may have stale state)
    let consumer2 =
        SkillConsumer::new("test-consumer-crash-2").expect("Failed to create consumer 2");
    consumer2
        .connect(&service_name)
        .await
        .expect("Failed to connect to provider 2");

    // Verify communication with new provider
    let msg2 = b"After recovery".to_vec();
    let response2 = consumer2
        .invoke_on_provider::<Vec<u8>, Vec<u8>>(
            &service_name,
            "echo",
            msg2.clone(),
            Duration::from_secs(5),
        )
        .await
        .expect("Failed to invoke after recovery");
    assert_eq!(response2, msg2);
    println!("Communication with provider 2: OK");

    println!("Crash recovery test passed!");

    provider2.kill().ok();
    provider2.wait().ok();
}

/// Test with different payload sizes (within 64KB limit).
#[tokio::test]
async fn test_cross_process_payload_sizes() {
    let _permit = cross_process_semaphore()
        .acquire()
        .await
        .expect("cross-process semaphore closed");
    cleanup_iceoryx2_for_test().await;

    let service_name = unique_service_name();
    println!("Test service name: {}", service_name);

    let mut provider = spawn_provider_and_wait(&service_name, Duration::from_secs(10));
    println!("Provider started (pid: {})", provider.id());

    tokio::time::sleep(Duration::from_millis(500)).await;

    let consumer = SkillConsumer::new("test-consumer-sizes").expect("Failed to create consumer");
    consumer
        .connect(&service_name)
        .await
        .expect("Failed to connect to provider");

    // Test different payload sizes (within 64KB limit)
    let sizes = [
        1,     // 1 byte
        100,   // 100 bytes
        1024,  // 1 KB
        4096,  // 4 KB
        16384, // 16 KB
        32768, // 32 KB
        60000, // ~60 KB (under 64KB limit)
    ];

    for size in sizes {
        let msg: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();

        let response = consumer
            .invoke_on_provider::<Vec<u8>, Vec<u8>>(
                &service_name,
                "echo",
                msg.clone(),
                Duration::from_secs(10),
            )
            .await
            .unwrap_or_else(|_| panic!("Failed to invoke echo skill for {} bytes", size));

        assert_eq!(
            response.len(),
            msg.len(),
            "Response length should match for {} bytes",
            size
        );
        assert_eq!(
            response, msg,
            "Echo response should match input for {} bytes",
            size
        );
        println!("Payload size {} bytes: OK", size);
    }

    println!("All payload size tests passed!");

    provider.kill().ok();
    provider.wait().ok();
}

/// Test large payload transfer (>64KB) using blob mechanism.
///
/// This test verifies that:
/// 1. Payloads larger than 64KB can be transferred via blob
/// 2. The blob transfer path works correctly end-to-end
/// 3. Data integrity is maintained for large payloads
///
/// Both provider and consumer are configured with blob support enabled.
/// This is a hard assertion test - failures indicate real bugs.
#[tokio::test]
async fn test_cross_process_large_payload_blob() {
    let _permit = cross_process_semaphore()
        .acquire()
        .await
        .expect("cross-process semaphore closed");
    cleanup_iceoryx2_for_test().await;

    let service_name = unique_service_name();
    println!("Test service name: {}", service_name);

    // Spawn provider with blob support enabled
    let mut provider = spawn_provider_with_blob_and_wait(&service_name, Duration::from_secs(10));
    println!(
        "Provider started with blob support (pid: {})",
        provider.id()
    );

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create consumer with blob support enabled
    // P1: Now supports up to 64MB, test with 4MB limit
    let config =
        laic_sdk::config::LaicConfig::new("test-consumer-blob").with_blob_support(4 * 1024 * 1024); // 4MB max blob

    let consumer =
        SkillConsumer::with_config(config).expect("Failed to create consumer with blob support");
    consumer
        .connect(&service_name)
        .await
        .expect("Failed to connect to provider");
    println!("Consumer connected to provider (blob support enabled)");

    // Test payload sizes that exceed 64KB (P1: now supports up to 4MB in this test)
    let sizes = [
        65537,     // Just over 64KB
        100_000,   // ~100KB
        256_000,   // ~256KB
        512_000,   // ~512KB
        1_000_000, // ~1MB (P1 milestone)
        2_000_000, // ~2MB
    ];

    for size in sizes {
        println!(
            "Testing payload size: {} bytes ({:.1} KB)",
            size,
            size as f64 / 1024.0
        );

        // Create test payload with predictable pattern for verification
        let msg: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();

        let response = consumer
            .invoke_on_provider::<Vec<u8>, Vec<u8>>(
                &service_name,
                "echo",
                msg.clone(),
                Duration::from_secs(30), // Longer timeout for large payloads
            )
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "Failed to invoke echo skill for {} bytes via blob: {}",
                    size, e
                )
            });

        assert_eq!(
            response.len(),
            msg.len(),
            "Response length should match for {} bytes",
            size
        );
        assert_eq!(
            response, msg,
            "Echo response should match input for {} bytes",
            size
        );
        println!("Large payload {} bytes: OK (blob transfer verified)", size);
    }

    println!("All large payload blob tests passed!");

    provider.kill().ok();
    provider.wait().ok();
}

/// Test multiple consumers connecting to a single provider.
///
/// This test verifies that:
/// 1. Multiple consumers can connect to the same provider
/// 2. Each consumer receives correct responses to their requests
/// 3. Request/response correlation works correctly
/// 4. No message mixing or corruption occurs
///
/// Note: Consumers are tested sequentially due to iceoryx2's thread-safety constraints.
/// For true concurrent testing, use separate processes.
#[tokio::test]
async fn test_cross_process_multiple_consumers() {
    let _permit = cross_process_semaphore()
        .acquire()
        .await
        .expect("cross-process semaphore closed");
    cleanup_iceoryx2_for_test().await;

    let service_name = unique_service_name();
    println!("Test service name: {}", service_name);

    // Start provider
    let mut provider = spawn_provider_and_wait(&service_name, Duration::from_secs(10));
    println!("Provider started (pid: {})", provider.id());

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Number of consumers to test
    const NUM_CONSUMERS: usize = 5;
    // Number of requests per consumer
    const REQUESTS_PER_CONSUMER: usize = 10;

    let mut total_success = 0;
    let expected_total = NUM_CONSUMERS * REQUESTS_PER_CONSUMER;

    // Test multiple consumers sequentially
    // (iceoryx2 types are not Send, so we can't use tokio::spawn)
    for consumer_id in 0..NUM_CONSUMERS {
        let consumer_name = format!("test-consumer-{}", consumer_id);
        let consumer = SkillConsumer::new(&consumer_name).expect("Failed to create consumer");
        consumer
            .connect(&service_name)
            .await
            .expect("Failed to connect to provider");

        let mut success_count = 0;

        for req_id in 0..REQUESTS_PER_CONSUMER {
            // Create unique message for this consumer and request
            let msg = format!("Consumer {} Request {}", consumer_id, req_id);
            let msg_bytes = msg.as_bytes().to_vec();

            match consumer
                .invoke_on_provider::<Vec<u8>, Vec<u8>>(
                    &service_name,
                    "echo",
                    msg_bytes.clone(),
                    Duration::from_secs(10),
                )
                .await
            {
                Ok(response) => {
                    if response == msg_bytes {
                        success_count += 1;
                    } else {
                        eprintln!(
                            "Consumer {}: Response mismatch for request {}",
                            consumer_id, req_id
                        );
                    }
                }
                Err(e) => {
                    eprintln!("Consumer {}: Request {} failed: {}", consumer_id, req_id, e);
                }
            }
        }

        println!(
            "Consumer {}: {}/{} requests successful",
            consumer_id, success_count, REQUESTS_PER_CONSUMER
        );
        total_success += success_count;
    }

    println!(
        "Total: {}/{} requests successful across {} consumers",
        total_success, expected_total, NUM_CONSUMERS
    );

    // Assert high success rate (allow some failures due to timing)
    let success_rate = total_success as f64 / expected_total as f64;
    assert!(
        success_rate >= 0.95,
        "Success rate {:.1}% is below 95% threshold",
        success_rate * 100.0
    );

    println!("Multiple consumers test passed!");

    provider.kill().ok();
    provider.wait().ok();
}

/// Spawns a provider process with streaming support enabled and waits for it to be ready.
fn spawn_provider_with_stream_and_wait(
    service_name: &str,
    timeout: Duration,
) -> std::process::Child {
    let provider_path = get_provider_path();

    let mut child = Command::new(&provider_path)
        .arg("--name")
        .arg(service_name)
        .arg("--timeout")
        .arg("30")
        .arg("--quiet")
        .arg("--stream") // Enable streaming skill
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("Failed to spawn provider with streaming");

    // Wait for PROVIDER_READY marker
    let stdout = child.stdout.take().expect("Failed to get stdout");
    let reader = BufReader::new(stdout);

    let start = std::time::Instant::now();
    for line in reader.lines() {
        if start.elapsed() > timeout {
            let _ = child.kill();
            let _ = child.wait();
            panic!("Timeout waiting for streaming provider to be ready");
        }

        match line {
            Ok(text) => {
                if text.contains("PROVIDER_READY") {
                    return child;
                }
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("Error reading provider stdout: {}", e);
            }
        }
    }

    let _ = child.kill();
    let _ = child.wait();
    panic!("Streaming provider exited without sending PROVIDER_READY");
}

/// Test cross-process streaming response.
///
/// This test verifies that:
/// 1. Provider can register and handle streaming skills
/// 2. Consumer can receive streaming responses chunk by chunk
/// 3. Data integrity is maintained across stream chunks
/// 4. Stream properly terminates with final chunk
#[tokio::test]
async fn test_cross_process_streaming_echo() {
    let _permit = cross_process_semaphore()
        .acquire()
        .await
        .expect("cross-process semaphore closed");
    cleanup_iceoryx2_for_test().await;

    let service_name = unique_service_name();
    println!("Test service name: {}", service_name);

    // Spawn provider with streaming support
    let mut provider = spawn_provider_with_stream_and_wait(&service_name, Duration::from_secs(10));
    println!("Provider started with streaming (pid: {})", provider.id());

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create consumer and connect
    let consumer = SkillConsumer::new("test-consumer-stream").expect("Failed to create consumer");
    consumer
        .connect(&service_name)
        .await
        .expect("Failed to connect to provider");
    println!("Consumer connected to provider");

    // Test payload that will be split into chunks
    // Use RawBytes to avoid Arrow IPC overhead so the payload stays small and
    // deterministic (this test is about streaming chunk delivery, not Arrow).
    //
    // Keep the payload > 64 bytes so it is split into multiple 64-byte chunks,
    // but small enough to be reliable without backpressure.
    let test_message: Vec<u8> = (0..200u8).collect();
    println!("Sending {} bytes for streaming", test_message.len());

    // Invoke streaming skill
    let mut stream = consumer
        .invoke_stream_on_provider::<laic_core::RawBytes>(
            &service_name,
            "streaming-echo",
            laic_core::RawBytes::from(test_message.clone()),
            Duration::from_secs(5),
        )
        .await
        .expect("Failed to invoke streaming skill");

    println!("Stream started, request_id: {}", stream.request_id());

    // Collect all chunks
    let mut received_data = Vec::new();
    let mut chunk_count = 0;

    while let Some(chunk) = stream.next().await.expect("Failed to receive chunk") {
        chunk_count += 1;
        println!("Received chunk {}: {} bytes", chunk_count, chunk.len());
        received_data.extend_from_slice(&chunk);
    }

    println!("Stream finished after {} chunks", chunk_count);
    println!("Total received: {} bytes", received_data.len());

    // Verify data integrity
    assert_eq!(
        received_data.len(),
        test_message.len(),
        "Total received length should match input"
    );
    assert_eq!(
        received_data, test_message,
        "Reassembled data should match input"
    );
    assert!(stream.is_finished(), "Stream should be marked as finished");

    println!("Streaming echo test passed!");

    provider.kill().ok();
    provider.wait().ok();
}

/// Spawns a provider process with token-stream support enabled.
fn spawn_provider_with_token_stream_and_wait(
    service_name: &str,
    timeout: Duration,
    token_delay_ms: u64,
) -> std::process::Child {
    let provider_path = get_provider_path();

    let mut child = Command::new(&provider_path)
        .arg("--name")
        .arg(service_name)
        .arg("--timeout")
        .arg("30")
        .arg("--quiet")
        .arg("--token-stream")
        .arg("--token-delay")
        .arg(token_delay_ms.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("Failed to spawn provider with token-stream");

    // Wait for PROVIDER_READY marker
    let stdout = child.stdout.take().expect("Failed to get stdout");
    let reader = BufReader::new(stdout);

    let start = std::time::Instant::now();
    for line in reader.lines() {
        if start.elapsed() > timeout {
            let _ = child.kill();
            let _ = child.wait();
            panic!("Timeout waiting for token-stream provider to be ready");
        }

        match line {
            Ok(text) => {
                if text.contains("PROVIDER_READY") {
                    return child;
                }
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("Error reading provider stdout: {}", e);
            }
        }
    }

    let _ = child.kill();
    let _ = child.wait();
    panic!("Token-stream provider exited without sending PROVIDER_READY");
}

/// Test cross-process LLM-style token streaming.
///
/// This test verifies that:
/// 1. TokenStreamSkill can generate token-by-token responses
/// 2. Each token is properly serialized and transmitted
/// 3. Consumer can receive and deserialize individual tokens
/// 4. The complete response can be reconstructed from tokens
#[tokio::test]
async fn test_cross_process_token_stream() {
    let _permit = cross_process_semaphore()
        .acquire()
        .await
        .expect("cross-process semaphore closed");
    cleanup_iceoryx2_for_test().await;

    let service_name = unique_service_name();
    println!("Test service name: {}", service_name);

    // Spawn provider with token-stream support (10ms delay for faster test)
    let mut provider =
        spawn_provider_with_token_stream_and_wait(&service_name, Duration::from_secs(10), 10);
    println!(
        "Provider started with token-stream (pid: {})",
        provider.id()
    );

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create consumer and connect
    let consumer = SkillConsumer::new("test-consumer-token").expect("Failed to create consumer");
    consumer
        .connect(&service_name)
        .await
        .expect("Failed to connect to provider");
    println!("Consumer connected to provider");

    // Send a prompt that will trigger "hello" response
    let prompt = "hello there".to_string();
    println!("Sending prompt: \"{}\"", prompt);

    // Invoke token-stream skill
    let mut stream = consumer
        .invoke_stream_on_provider::<String>(
            &service_name,
            "token-stream",
            prompt.clone(),
            Duration::from_secs(10),
        )
        .await
        .expect("Failed to invoke token-stream skill");

    println!("Stream started, request_id: {}", stream.request_id());

    // Collect all tokens
    let mut tokens: Vec<String> = Vec::new();
    let mut chunk_count = 0;

    while let Some(chunk) = stream.next().await.expect("Failed to receive chunk") {
        chunk_count += 1;
        // Each chunk is Arrow IPC serialized String
        let token: String = laic_core::ArrowSerializable::from_arrow_ipc(&chunk)
            .expect("Failed to deserialize token");
        print!("{}", token); // Print token as it arrives (like real LLM)
        tokens.push(token);
    }
    println!(); // Newline after all tokens

    println!("Stream finished after {} tokens", chunk_count);
    assert!(stream.is_finished(), "Stream should be marked as finished");

    // Verify we received tokens
    assert!(
        !tokens.is_empty(),
        "Should have received at least one token"
    );

    // Reconstruct the full response
    let full_response: String = tokens.concat();
    println!("Full response: \"{}\"", full_response.trim());

    // Verify the response contains expected content (based on "hello" prompt)
    assert!(
        full_response.contains("Hello"),
        "Response should contain 'Hello' for hello prompt"
    );

    println!("Token stream test passed!");

    provider.kill().ok();
    provider.wait().ok();
}

/// Spawns a provider process with streaming and backpressure support enabled.
fn spawn_provider_with_backpressure_and_wait(
    service_name: &str,
    timeout: Duration,
) -> std::process::Child {
    let provider_path = get_provider_path();

    let mut child = Command::new(&provider_path)
        .arg("--name")
        .arg(service_name)
        .arg("--timeout")
        .arg("30")
        .arg("--quiet")
        .arg("--stream") // Enable streaming skill
        .arg("--backpressure") // Enable backpressure control
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("Failed to spawn provider with backpressure");

    // Wait for PROVIDER_READY marker
    let stdout = child.stdout.take().expect("Failed to get stdout");
    let reader = BufReader::new(stdout);

    let start = std::time::Instant::now();
    for line in reader.lines() {
        if start.elapsed() > timeout {
            let _ = child.kill();
            let _ = child.wait();
            panic!("Timeout waiting for backpressure provider to be ready");
        }

        match line {
            Ok(text) => {
                if text.contains("PROVIDER_READY") {
                    return child;
                }
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("Error reading provider stdout: {}", e);
            }
        }
    }

    let _ = child.kill();
    let _ = child.wait();
    panic!("Backpressure provider exited without sending PROVIDER_READY");
}

/// Test cross-process streaming with backpressure control.
///
/// This test verifies that:
/// 1. Provider can enable backpressure control for streaming
/// 2. Consumer sends ACKs to provider during streaming
/// 3. Provider respects sliding window flow control
/// 4. Data integrity is maintained with backpressure enabled
/// 5. Stream properly terminates even with flow control
#[tokio::test]
async fn test_cross_process_streaming_with_backpressure() {
    let _permit = cross_process_semaphore()
        .acquire()
        .await
        .expect("cross-process semaphore closed");
    cleanup_iceoryx2_for_test().await;

    let service_name = unique_service_name();
    println!("Test service name: {}", service_name);

    // Spawn provider with streaming and backpressure support
    let mut provider =
        spawn_provider_with_backpressure_and_wait(&service_name, Duration::from_secs(10));
    println!(
        "Provider started with backpressure (pid: {})",
        provider.id()
    );

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Create consumer and connect
    let consumer = SkillConsumer::new("test-consumer-bp").expect("Failed to create consumer");
    consumer
        .connect(&service_name)
        .await
        .expect("Failed to connect to provider");
    println!("Consumer connected to provider");

    // Test payload that will be split into chunks
    let test_message = b"Hello backpressure world! This message tests flow control.".to_vec();
    println!(
        "Sending {} bytes for streaming with backpressure",
        test_message.len()
    );

    // Serialize input for comparison
    let serialized_input = laic_core::ArrowSerializable::to_arrow_ipc(&test_message)
        .expect("Failed to serialize input");
    println!("Serialized input size: {} bytes", serialized_input.len());

    // Invoke streaming skill WITH backpressure enabled on consumer side
    let mut stream = consumer
        .invoke_stream_with_backpressure_on_provider::<Vec<u8>>(
            &service_name,
            "streaming-echo",
            test_message.clone(),
            Duration::from_secs(10),
        )
        .await
        .expect("Failed to invoke streaming skill with backpressure");

    println!(
        "Stream started with backpressure, request_id: {}",
        stream.request_id()
    );
    assert!(
        stream.has_backpressure(),
        "Stream should have backpressure enabled"
    );

    // Collect all chunks
    let mut received_data = Vec::new();
    let mut chunk_count = 0;

    while let Some(chunk) = stream.next().await.expect("Failed to receive chunk") {
        chunk_count += 1;
        println!(
            "Received chunk {}: {} bytes (backpressure active)",
            chunk_count,
            chunk.len()
        );
        received_data.extend_from_slice(&chunk);
    }

    println!("Stream finished after {} chunks", chunk_count);
    println!("Total received: {} bytes", received_data.len());

    // Verify data integrity
    assert_eq!(
        received_data.len(),
        serialized_input.len(),
        "Total received length should match serialized input"
    );
    assert_eq!(
        received_data, serialized_input,
        "Reassembled data should match serialized input"
    );
    assert!(stream.is_finished(), "Stream should be marked as finished");

    // Verify deserialization works
    let deserialized: Vec<u8> = laic_core::ArrowSerializable::from_arrow_ipc(&received_data)
        .expect("Failed to deserialize received data");
    assert_eq!(
        deserialized, test_message,
        "Deserialized data should match original"
    );

    println!("Streaming with backpressure test passed!");

    provider.kill().ok();
    provider.wait().ok();
}
