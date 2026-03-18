//! Gateway blob transfer benchmark
//!
//! Measures blob upload and download throughput through the QUIC gateway.
//! Blob storage lives in Gateway memory, so no Provider process is needed.
//!
//! # Prerequisites
//!
//! ```bash
//! cargo build -p laic-gateway
//! ```
//!
//! # Usage
//!
//! ```bash
//! cargo bench -p laic-gateway --bench gateway_blob --features dangerous-insecure-tls
//! ```

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use laic_gateway::protocol::messages::{
    blob_request::Action as BlobAction, blob_response::Payload as BlobPayload,
    request::Payload as RequestPayload, response::Payload as ResponsePayload, BlobDeleteRequest,
    BlobDownloadRequest, BlobRequest, BlobUploadChunk, BlobUploadEnd, BlobUploadStart, Request,
    RequestId, Response, Timestamp,
};
use laic_gateway::transport::QuicClient;
use prost::Message;
use ring::digest;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use laic_test_utils::prelude::*;

// ---------------------------------------------------------------------------
// Infrastructure
// ---------------------------------------------------------------------------

fn find_available_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// Manages Gateway process for the benchmark lifetime.
/// No Provider needed — blob storage is gateway-local.
struct BlobBenchFixture {
    gateway: GatewayHandle,
    gateway_addr: SocketAddr,
}

impl BlobBenchFixture {
    fn new(rt: &tokio::runtime::Runtime) -> Self {
        for _ in 0..3 {
            cleanup_all_shm();
            std::thread::sleep(Duration::from_millis(200));
        }

        let gateway_addr = find_available_port();
        let mut gateway = spawn_gateway(gateway_addr, false).expect("Failed to spawn gateway");

        rt.block_on(async {
            wait_for_gateway_ready(&mut gateway, Duration::from_secs(30))
                .await
                .expect("Gateway not ready");
        });

        Self {
            gateway,
            gateway_addr,
        }
    }
}

impl Drop for BlobBenchFixture {
    fn drop(&mut self) {
        let _ = self.gateway.kill();
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

static SEQ: AtomicU64 = AtomicU64::new(1);
static BLOB_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_seq() -> u64 {
    SEQ.fetch_add(1, Ordering::Relaxed)
}

fn next_blob_id() -> String {
    format!("bench-blob-{}", BLOB_SEQ.fetch_add(1, Ordering::Relaxed))
}

fn make_request(payload: RequestPayload) -> Request {
    Request {
        id: Some(RequestId {
            connection_id: 1,
            sequence_id: next_seq(),
        }),
        timestamp: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        payload: Some(payload),
    }
}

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

/// Upload a blob and return its blob_id.
/// Uses the given chunk_size to split the data.
async fn upload_blob(connection: &quinn::Connection, data: &[u8], chunk_size: usize) -> String {
    let blob_id = next_blob_id();
    let checksum = digest::digest(&digest::SHA256, data);
    let checksum_bytes = checksum.as_ref().to_vec();

    let (mut send, mut recv) = connection.open_bi().await.unwrap();

    // UploadStart
    let req = make_request(RequestPayload::Blob(BlobRequest {
        action: Some(BlobAction::UploadStart(BlobUploadStart {
            blob_id: blob_id.clone(),
            total_size: data.len() as u64,
            content_type: "application/octet-stream".to_string(),
            checksum: checksum_bytes.clone(),
            ttl_seconds: 300,
        })),
    }));
    send_request(&mut send, &req).await;

    let resp = read_response(&mut recv).await;
    match &resp.payload {
        Some(ResponsePayload::Blob(br)) => match &br.payload {
            Some(BlobPayload::UploadStartAck(ack)) => {
                assert_eq!(ack.blob_id, blob_id);
            }
            other => panic!("Expected UploadStartAck, got: {:?}", other),
        },
        other => panic!("Unexpected response to UploadStart: {:?}", other),
    }

    // UploadChunks
    for (i, chunk) in data.chunks(chunk_size).enumerate() {
        let req = make_request(RequestPayload::Blob(BlobRequest {
            action: Some(BlobAction::UploadChunk(BlobUploadChunk {
                blob_id: blob_id.clone(),
                offset: (i * chunk_size) as u64,
                data: chunk.to_vec(),
                chunk_index: i as u32,
            })),
        }));
        send_request(&mut send, &req).await;

        let resp = read_response(&mut recv).await;
        match &resp.payload {
            Some(ResponsePayload::Blob(br)) => match &br.payload {
                Some(BlobPayload::UploadChunkAck(ack)) => {
                    assert_eq!(ack.blob_id, blob_id);
                    assert_eq!(ack.chunk_index, i as u32);
                }
                other => panic!("Expected UploadChunkAck, got: {:?}", other),
            },
            other => panic!("Unexpected response to UploadChunk: {:?}", other),
        }
    }

    // UploadEnd
    let req = make_request(RequestPayload::Blob(BlobRequest {
        action: Some(BlobAction::UploadEnd(BlobUploadEnd {
            blob_id: blob_id.clone(),
            final_checksum: checksum_bytes,
        })),
    }));
    send_request(&mut send, &req).await;

    let resp = read_response(&mut recv).await;
    match &resp.payload {
        Some(ResponsePayload::Blob(br)) => match &br.payload {
            Some(BlobPayload::UploadEndAck(ack)) => {
                assert_eq!(ack.blob_id, blob_id);
                assert!(ack.checksum_valid, "Checksum should be valid");
            }
            other => panic!("Expected UploadEndAck, got: {:?}", other),
        },
        other => panic!("Unexpected response to UploadEnd: {:?}", other),
    }

    drop(send);
    drop(recv);
    blob_id
}

/// Download a blob and return the received bytes.
async fn download_blob(connection: &quinn::Connection, blob_id: &str) -> Vec<u8> {
    let (mut send, mut recv) = connection.open_bi().await.unwrap();

    let req = make_request(RequestPayload::Blob(BlobRequest {
        action: Some(BlobAction::Download(BlobDownloadRequest {
            blob_id: blob_id.to_string(),
            offset: 0,
            length: 0, // 0 = entire blob
        })),
    }));
    send_request(&mut send, &req).await;
    send.finish().unwrap();

    let mut downloaded = Vec::new();
    loop {
        let resp = tokio::time::timeout(Duration::from_secs(15), read_response(&mut recv))
            .await
            .expect("Timeout reading blob download response");

        match resp.payload {
            Some(ResponsePayload::Blob(br)) => match br.payload {
                Some(BlobPayload::Download(dl)) => {
                    downloaded.extend_from_slice(&dl.data);
                    if dl.is_final {
                        break;
                    }
                }
                other => panic!("Expected BlobDownloadResponse, got: {:?}", other),
            },
            Some(ResponsePayload::Error(err)) => {
                panic!(
                    "Error on download: code={:?}, msg={}",
                    err.code, err.message
                );
            }
            other => panic!("Unexpected response during download: {:?}", other),
        }
    }

    downloaded
}

/// Delete a blob.
async fn delete_blob(connection: &quinn::Connection, blob_id: &str) {
    let (mut send, mut recv) = connection.open_bi().await.unwrap();

    let req = make_request(RequestPayload::Blob(BlobRequest {
        action: Some(BlobAction::Delete(BlobDeleteRequest {
            blob_id: blob_id.to_string(),
        })),
    }));
    send_request(&mut send, &req).await;
    send.finish().unwrap();

    let resp = tokio::time::timeout(Duration::from_secs(10), read_response(&mut recv))
        .await
        .expect("Timeout reading blob delete response");

    match resp.payload {
        Some(ResponsePayload::Blob(br)) => match br.payload {
            Some(BlobPayload::Delete(_)) => {}
            other => panic!("Expected BlobDeleteResponse, got: {:?}", other),
        },
        other => panic!("Unexpected response to BlobDelete: {:?}", other),
    }
}

// ---------------------------------------------------------------------------
// Benchmarks
// ---------------------------------------------------------------------------

/// Blob upload throughput: measures upload speed for various blob sizes.
fn bench_blob_upload(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let fixture = BlobBenchFixture::new(&rt);

    let connection = rt.block_on(async {
        let client = QuicClient::new_insecure().unwrap();
        client
            .connect(fixture.gateway_addr, "localhost")
            .await
            .unwrap()
    });

    // Warm up: small upload + delete.
    rt.block_on(async {
        let id = upload_blob(&connection, b"warmup", 1024).await;
        delete_blob(&connection, &id).await;
    });

    let blob_sizes: &[(usize, &str)] = &[
        (4 * 1024, "4KB"),
        (64 * 1024, "64KB"),
        (256 * 1024, "256KB"),
        (1024 * 1024, "1MB"),
    ];

    let chunk_size = 64 * 1024; // 64 KB chunks

    let mut group = c.benchmark_group("gateway_blob_upload");

    for &(size, label) in blob_sizes {
        let data: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();

        group.throughput(Throughput::Bytes(size as u64));
        group.bench_with_input(BenchmarkId::new("upload", label), &data, |b, data| {
            b.iter(|| {
                rt.block_on(async {
                    let id = upload_blob(&connection, data, chunk_size).await;
                    // Delete after each upload to avoid unbounded memory growth.
                    delete_blob(&connection, &id).await;
                })
            })
        });
    }

    group.finish();
}

/// Blob download throughput: pre-upload blobs, then measure download speed.
fn bench_blob_download(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let fixture = BlobBenchFixture::new(&rt);

    let connection = rt.block_on(async {
        let client = QuicClient::new_insecure().unwrap();
        client
            .connect(fixture.gateway_addr, "localhost")
            .await
            .unwrap()
    });

    let blob_sizes: &[(usize, &str)] = &[
        (4 * 1024, "4KB"),
        (64 * 1024, "64KB"),
        (256 * 1024, "256KB"),
        (1024 * 1024, "1MB"),
    ];

    let chunk_size = 64 * 1024;

    // Pre-upload all blobs.
    let blob_ids: Vec<(String, usize, &str)> = blob_sizes
        .iter()
        .map(|&(size, label)| {
            let data: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();
            let id = rt.block_on(upload_blob(&connection, &data, chunk_size));
            (id, size, label)
        })
        .collect();

    // Warm up: download smallest blob.
    rt.block_on(async {
        let _ = download_blob(&connection, &blob_ids[0].0).await;
    });

    let mut group = c.benchmark_group("gateway_blob_download");

    for (blob_id, size, label) in &blob_ids {
        group.throughput(Throughput::Bytes(*size as u64));
        group.bench_with_input(
            BenchmarkId::new("download", *label),
            blob_id,
            |b, blob_id| {
                b.iter(|| {
                    rt.block_on(async {
                        let data = download_blob(&connection, blob_id).await;
                        assert_eq!(data.len(), *size, "Downloaded size mismatch");
                    })
                })
            },
        );
    }

    group.finish();
}

/// Chunk size impact on upload throughput (fixed 256KB blob, varying chunk sizes).
fn bench_blob_chunk_sizes(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let fixture = BlobBenchFixture::new(&rt);

    let connection = rt.block_on(async {
        let client = QuicClient::new_insecure().unwrap();
        client
            .connect(fixture.gateway_addr, "localhost")
            .await
            .unwrap()
    });

    let blob_size = 256 * 1024; // 256 KB
    let data: Vec<u8> = (0..blob_size).map(|i| (i % 256) as u8).collect();

    let chunk_sizes: &[(usize, &str)] = &[
        (4 * 1024, "4KB_chunks"),
        (16 * 1024, "16KB_chunks"),
        (64 * 1024, "64KB_chunks"),
        (256 * 1024, "256KB_chunks"),
    ];

    let mut group = c.benchmark_group("gateway_blob_chunk_impact");
    group.throughput(Throughput::Bytes(blob_size as u64));

    for &(chunk_size, label) in chunk_sizes {
        group.bench_with_input(
            BenchmarkId::new("upload_256KB", label),
            &chunk_size,
            |b, &chunk_size| {
                b.iter(|| {
                    rt.block_on(async {
                        let id = upload_blob(&connection, &data, chunk_size).await;
                        delete_blob(&connection, &id).await;
                    })
                })
            },
        );
    }

    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(20)
        .measurement_time(Duration::from_secs(10));
    targets = bench_blob_upload, bench_blob_download, bench_blob_chunk_sizes
}
criterion_main!(benches);
