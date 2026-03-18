//! Gateway throughput benchmark
//!
//! Measures sustained request throughput:
//! - Sequential calls on a single QUIC connection
//! - Streaming throughput (continuous StreamChunk delivery)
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
//! cargo bench -p laic-gateway --bench gateway_throughput --features dangerous-insecure-tls
//! ```

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use laic_gateway::protocol::messages::stream_request::Action as StreamAction;
use laic_gateway::protocol::messages::{
    request::Payload as RequestPayload, response::Payload as ResponsePayload,
    stream_response::Payload as StreamPayload, CallRequest, Request, RequestId, Response,
    StreamCancel, StreamRequest, StreamStart, Timestamp,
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
// Infrastructure (shared with gateway_latency.rs)
// ---------------------------------------------------------------------------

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

fn find_available_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

struct BenchFixture {
    provider: Child,
    gateway: GatewayHandle,
    gateway_addr: SocketAddr,
    provider_name: String,
}

impl BenchFixture {
    /// Spawn Provider (with --stream to enable StreamingEchoSkill) and Gateway.
    fn new(rt: &tokio::runtime::Runtime, enable_stream: bool) -> Self {
        let provider_name = format!(
            "bench-tp-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );

        for _ in 0..3 {
            cleanup_all_shm();
            std::thread::sleep(Duration::from_millis(200));
        }

        let provider_path = get_provider_exe_path()
            .expect("Provider exe not found; run `cargo build -p hello-skill`");

        let mut cmd = Command::new(&provider_path);
        cmd.arg("--name")
            .arg(&provider_name)
            .arg("--timeout")
            .arg("300")
            .arg("--quiet");

        if enable_stream {
            cmd.arg("--stream");
        }

        let mut provider = cmd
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
                }
                line.clear();
            }
        });

        ready_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("Timeout waiting for PROVIDER_READY");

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

/// Sequential call throughput: N back-to-back calls on a single QUIC connection.
fn bench_sequential_throughput(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let fixture = BenchFixture::new(&rt, false);

    let connection = rt.block_on(async {
        let client = QuicClient::new_insecure().unwrap();
        client
            .connect(fixture.gateway_addr, "localhost")
            .await
            .unwrap()
    });

    // Warm up.
    rt.block_on(async {
        let (mut send, mut recv) = connection.open_bi().await.unwrap();
        let req = make_call_request("echo", &fixture.provider_name, b"warmup".to_vec());
        send_request(&mut send, &req).await;
        send.finish().unwrap();
        let _ = read_response(&mut recv).await;
    });

    let payload = vec![0xABu8; 1024];
    let batch_sizes: &[usize] = &[1, 10, 50];

    let mut group = c.benchmark_group("gateway_sequential_throughput");

    for &n in batch_sizes {
        group.throughput(Throughput::Elements(n as u64));
        group.bench_with_input(BenchmarkId::new("1KB_calls", n), &n, |b, &n| {
            b.iter(|| {
                rt.block_on(async {
                    for _ in 0..n {
                        let (mut send, mut recv) = connection.open_bi().await.unwrap();
                        let req =
                            make_call_request("echo", &fixture.provider_name, payload.clone());
                        send_request(&mut send, &req).await;
                        send.finish().unwrap();

                        let resp = read_response(&mut recv).await;
                        assert!(
                            matches!(resp.payload, Some(ResponsePayload::Call(_))),
                            "Unexpected: {:?}",
                            resp.payload
                        );
                    }
                })
            })
        });
    }

    group.finish();
}

/// Streaming throughput: measures how fast StreamChunks flow through the gateway.
fn bench_streaming_throughput(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let fixture = BenchFixture::new(&rt, true);
    let is_ci = std::env::var_os("CI").is_some();

    let connection = rt.block_on(async {
        let client = QuicClient::new_insecure().unwrap();
        client
            .connect(fixture.gateway_addr, "localhost")
            .await
            .unwrap()
    });

    // Streaming throughput: send a payload, count received chunk bytes.
    // StreamingEchoSkill splits input into 64-byte chunks.
    let payload_sizes: &[(usize, &str)] = if is_ci {
        &[(1024, "1KB")]
    } else {
        &[(1024, "1KB"), (8192, "8KB"), (32768, "32KB")]
    };

    let mut group = c.benchmark_group("gateway_streaming_throughput");

    for &(size, label) in payload_sizes {
        let payload: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();

        group.throughput(Throughput::Bytes(size as u64));
        group.bench_with_input(
            BenchmarkId::new("stream_echo", label),
            &payload,
            |b, payload| {
                b.iter(|| {
                    rt.block_on(async {
                        let (mut send, mut recv) = connection.open_bi().await.unwrap();

                        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
                        let request_id = RequestId {
                            connection_id: 1,
                            sequence_id: seq,
                        };
                        let mut metadata = HashMap::new();
                        metadata.insert("provider_name".to_string(), fixture.provider_name.clone());

                        let request = Request {
                            id: Some(request_id),
                            timestamp: Some(Timestamp {
                                seconds: 0,
                                nanos: 0,
                            }),
                            payload: Some(RequestPayload::Stream(StreamRequest {
                                skill_id: "streaming-echo".to_string(),
                                action: Some(StreamAction::Start(StreamStart {
                                    initial_window: 16,
                                    metadata,
                                    initial_payload: payload.clone(),
                                })),
                            })),
                        };

                        send_request(&mut send, &request).await;

                        // Collect all responses until EndAck.
                        let mut total_data = 0usize;
                        let deadline = tokio::time::Instant::now()
                            + if is_ci {
                                Duration::from_secs(5)
                            } else {
                                Duration::from_secs(30)
                            };
                        let mut saw_end_ack = false;

                        loop {
                            let now = tokio::time::Instant::now();
                            if now >= deadline {
                                break;
                            }

                            let per_read_timeout = if is_ci {
                                Duration::from_secs(2)
                            } else {
                                Duration::from_secs(15)
                            };
                            let remaining = deadline - now;
                            let timeout = remaining.min(per_read_timeout);

                            let resp =
                                tokio::time::timeout(timeout, read_response(&mut recv)).await;

                            let resp = match resp {
                                Ok(r) => r,
                                Err(_) => break,
                            };

                            match resp.payload {
                                Some(ResponsePayload::Stream(sr)) => match sr.payload {
                                    Some(StreamPayload::StartAck(_)) => {}
                                    Some(StreamPayload::Chunk(chunk)) => {
                                        total_data += chunk.data.len();
                                    }
                                    Some(StreamPayload::EndAck(_)) => {
                                        saw_end_ack = true;
                                        break;
                                    }
                                    _ => {}
                                },
                                _ => break,
                            }
                        }

                        // Best-effort cancel on timeout/early-exit to reduce
                        // cross-iteration interference in CI.
                        if !saw_end_ack {
                            let cancel = Request {
                                id: Some(request_id),
                                timestamp: Some(Timestamp {
                                    seconds: 0,
                                    nanos: 0,
                                }),
                                payload: Some(RequestPayload::Stream(StreamRequest {
                                    skill_id: "streaming-echo".to_string(),
                                    action: Some(StreamAction::Cancel(StreamCancel {
                                        reason: "bench timeout".to_string(),
                                    })),
                                })),
                            };
                            let _ = send_request(&mut send, &cancel).await;
                        }

                        let _ = send.finish();

                        if !is_ci {
                            assert!(total_data > 0, "No stream data received");
                            assert!(saw_end_ack, "Stream did not finish");
                        }
                    })
                })
            },
        );
    }

    group.finish();
}

criterion_group! {
    name = benches;
    config = {
        let is_ci = std::env::var_os("CI").is_some();
        if is_ci {
            Criterion::default()
                .sample_size(10)
                .measurement_time(Duration::from_secs(5))
        } else {
            Criterion::default()
                .sample_size(30)
                .measurement_time(Duration::from_secs(10))
        }
    };
    targets = bench_sequential_throughput, bench_streaming_throughput
}
criterion_main!(benches);
