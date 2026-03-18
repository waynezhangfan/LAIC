//! Latency Benchmark
//!
//! Measures end-to-end latency for skill invocations.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use hello_skill::EchoSkill;
use laic_sdk::prelude::*;
use std::time::Instant;

/// Benchmark skill handler latency with different payload sizes
fn bench_handler_latency(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let skill = EchoSkill::new();

    let payload_sizes = [64, 256, 1024, 4096, 16384, 65536];

    let mut group = c.benchmark_group("handler_latency");

    for size in payload_sizes {
        let payload: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();

        group.bench_with_input(
            BenchmarkId::from_parameter(format!("{}B", size)),
            &payload,
            |b, payload| {
                b.iter(|| {
                    rt.block_on(async {
                        let request = SkillRequest {
                            request_id: 1,
                            skill_id: "echo".to_string(),
                            payload: black_box(payload.clone()),
                            timestamp_ns: 0,
                            metadata: Metadata::new(),
                        };
                        let _ = skill.handle(request).await;
                    })
                })
            },
        );
    }

    group.finish();
}

/// Benchmark request creation latency
fn bench_request_creation_latency(c: &mut Criterion) {
    let payload: Vec<u8> = (0..1024).map(|i| (i % 256) as u8).collect();

    c.bench_function("request_creation", |b| {
        b.iter(|| SkillRequest {
            request_id: black_box(1),
            skill_id: black_box("echo".to_string()),
            payload: black_box(payload.clone()),
            timestamp_ns: black_box(0),
            metadata: Metadata::new(),
        })
    });
}

/// Measure raw latency statistics (not using criterion)
/// This function can be called directly to get p50, p99, p999 stats
#[allow(dead_code)]
fn measure_latency_percentiles() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let skill = EchoSkill::new();
    let payload: Vec<u8> = (0..1024).map(|i| (i % 256) as u8).collect();

    let iterations = 10000;
    let mut latencies: Vec<u128> = Vec::with_capacity(iterations);

    for i in 0..iterations {
        let request = SkillRequest {
            request_id: i as u64,
            skill_id: "echo".to_string(),
            payload: payload.clone(),
            timestamp_ns: 0,
            metadata: Metadata::new(),
        };

        let start = Instant::now();
        rt.block_on(async {
            let _ = skill.handle(request).await;
        });
        latencies.push(start.elapsed().as_nanos());
    }

    latencies.sort();

    let p50 = latencies[iterations / 2];
    let p99 = latencies[iterations * 99 / 100];
    let p999 = latencies[iterations * 999 / 1000];

    println!("Latency Statistics ({} iterations):", iterations);
    println!("  p50:  {} ns", p50);
    println!("  p99:  {} ns", p99);
    println!("  p999: {} ns", p999);
}

criterion_group!(
    benches,
    bench_handler_latency,
    bench_request_creation_latency
);
criterion_main!(benches);
