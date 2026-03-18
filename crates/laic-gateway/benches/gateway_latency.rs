//! Gateway end-to-end latency benchmark
//!
//! Measures full round-trip latency: QUIC Client → Gateway → IPC → Provider → Response
//!
//! Payload gradient: 64B, 1KB, 64KB, 1MB
//!
//! # Prerequisites
//!
//! ```bash
//! cargo build -p hello-skill -p laic-gateway
//! ```
//!
//! # Usage
//!
//! ```bash
//! cargo bench -p laic-gateway --bench gateway_latency --features dangerous-insecure-tls
//! ```

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use laic_gateway::protocol::messages::{
    request::Payload as RequestPayload, response::Payload as ResponsePayload, CallRequest, Request,
    RequestId, Response, Timestamp,
};
use laic_gateway::transport::QuicClient;
use prost::Message;
use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use laic_test_utils::prelude::*;

// ---------------------------------------------------------------------------
// Infrastructure: reusable test fixture
// ---------------------------------------------------------------------------

/// Locate the provider executable from cargo build output.
fn get_provider_exe_path() -> Option<PathBuf> {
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

/// Manages the Gateway + Provider processes for the benchmark lifetime.
struct BenchFixture {
    provider: Child,
    gateway: GatewayHandle,
    gateway_addr: SocketAddr,
    provider_name: String,
}

impl BenchFixture {
    fn new(rt: &tokio::runtime::Runtime) -> Self {
        let provider_name = format!(
            "bench-provider-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );

        // Clean up stale SHM resources.
        for _ in 0..3 {
            cleanup_all_shm();
            std::thread::sleep(Duration::from_millis(200));
        }

        // --- Provider ---
        let provider_path = get_provider_exe_path()
            .expect("Provider exe not found; run `cargo build -p hello-skill`");
        let mut provider = Command::new(&provider_path)
            .arg("--name")
            .arg(&provider_name)
            .arg("--timeout")
            .arg("300") // 5 min — plenty for a bench run
            .arg("--quiet")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("Failed to spawn provider");

        let stdout = provider.stdout.take().expect("No provider stdout");
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap_or(0) > 0 {
                if line.contains("PROVIDER_READY") {
                    let _ = ready_tx.send(());
                    // Keep draining so stdout pipe doesn't block the provider.
                }
                line.clear();
            }
        });

        ready_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("Timeout waiting for provider PROVIDER_READY");

        // --- Gateway ---
        let gateway_addr = find_available_port();
        let mut gateway = spawn_gateway(gateway_addr, false).expect("Failed to spawn gateway");

        rt.block_on(async {
            wait_for_gateway_ready(&mut gateway, Duration::from_secs(30))
                .await
                .expect("Gateway not ready");
        });

        Self {
            provider,
            gateway,
            gateway_addr,
            provider_name,
        }
    }
}

impl Drop for BenchFixture {
    fn drop(&mut self) {
        let _ = self.provider.kill();
        let _ = self.provider.wait();
        let _ = self.gateway.kill();
    }
}

/// Find an available port.
fn find_available_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

// ---------------------------------------------------------------------------
// Helpers (same framing as e2e tests)
// ---------------------------------------------------------------------------

static SEQ: AtomicU64 = AtomicU64::new(1);

async fn send_request(send: &mut quinn::SendStream, request: &Request) {
    let encoded = request.encode_to_vec();
    let len = encoded.len() as u32;
    send.write_all(&len.to_be_bytes()).await.unwrap();
    send.write_all(&encoded).await.unwrap();
}

async fn read_response(recv: &mut quinn::RecvStream) -> Response {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf).await.unwrap();
    let resp_len = u32::from_be_bytes(len_buf) as usize;
    let mut resp_buf = vec![0u8; resp_len];
    recv.read_exact(&mut resp_buf).await.unwrap();
    Response::decode(&resp_buf[..]).unwrap()
}

fn make_call_request(skill_id: &str, provider_name: &str, payload: Vec<u8>) -> Request {
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let mut metadata = HashMap::new();
    metadata.insert("provider_name".to_string(), provider_name.to_string());

    Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: seq,
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(RequestPayload::Call(CallRequest {
            skill_id: skill_id.to_string(),
            payload,
            timeout_ms: 30000,
            metadata,
            provider_name: provider_name.to_string(),
        })),
    }
}

// ---------------------------------------------------------------------------
// Benchmarks
// ---------------------------------------------------------------------------

fn bench_call_latency(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();

    // One-time setup: start Provider + Gateway.
    let fixture = BenchFixture::new(&rt);

    // Establish a persistent QUIC connection.
    let connection = rt.block_on(async {
        let client = QuicClient::new_insecure().expect("Failed to create QUIC client");
        client
            .connect(fixture.gateway_addr, "localhost")
            .await
            .expect("Failed to connect to gateway")
    });

    // Warm up: one request to prime IPC bridge worker.
    rt.block_on(async {
        let (mut send, mut recv) = connection.open_bi().await.unwrap();
        let req = make_call_request("echo", &fixture.provider_name, b"warmup".to_vec());
        send_request(&mut send, &req).await;
        send.finish().unwrap();
        let resp = read_response(&mut recv).await;
        assert!(
            matches!(resp.payload, Some(ResponsePayload::Call(_))),
            "Warmup call failed: {:?}",
            resp.payload
        );
    });

    // Payload sizes: constrained by IPC DEFAULT_PAYLOAD_SIZE (64KB).
    // Metadata overhead (~50 bytes) leaves ~65486 bytes for payload.
    // Larger payloads would require blob transfer path, tested separately.
    let payload_sizes: &[(usize, &str)] = &[
        (64, "64B"),
        (1024, "1KB"),
        (8192, "8KB"),
        (32768, "32KB"),
        (60000, "60KB"),
    ];

    let mut group = c.benchmark_group("gateway_call_latency");

    for &(size, label) in payload_sizes {
        let payload: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();

        group.throughput(Throughput::Bytes(size as u64));
        group.bench_with_input(BenchmarkId::new("echo", label), &payload, |b, payload| {
            b.iter(|| {
                rt.block_on(async {
                    let (mut send, mut recv) = connection.open_bi().await.unwrap();
                    let req = make_call_request("echo", &fixture.provider_name, payload.clone());
                    send_request(&mut send, &req).await;
                    send.finish().unwrap();

                    let resp = read_response(&mut recv).await;
                    match resp.payload {
                        Some(ResponsePayload::Call(call_resp)) => {
                            assert!(!call_resp.payload.is_empty());
                        }
                        Some(ResponsePayload::Error(err)) => {
                            panic!(
                                "Error from gateway: code={:?}, msg={}",
                                err.code, err.message
                            );
                        }
                        other => panic!("Unexpected response: {:?}", other),
                    }
                })
            })
        });
    }

    group.finish();

    // fixture dropped here → kills processes
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(50)
        .measurement_time(Duration::from_secs(10));
    targets = bench_call_latency
}
criterion_main!(benches);
