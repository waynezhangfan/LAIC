//! Throughput Benchmark
//!
//! Measures message throughput for the LAIC skill system.

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use hello_skill::EchoSkill;
use laic_sdk::prelude::*;

/// Benchmark skill handler invocation throughput
fn bench_skill_handler_throughput(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let skill = EchoSkill::new();

    // Small payload (64 bytes)
    let small_payload: Vec<u8> = (0..64).collect();

    // Medium payload (1KB)
    let medium_payload: Vec<u8> = (0..1024).map(|i| (i % 256) as u8).collect();

    // Large payload (64KB)
    let large_payload: Vec<u8> = (0..65536).map(|i| (i % 256) as u8).collect();

    let mut group = c.benchmark_group("skill_handler_throughput");

    // Small payload benchmark
    group.throughput(Throughput::Bytes(64));
    group.bench_function("small_64B", |b| {
        b.iter(|| {
            rt.block_on(async {
                let request = SkillRequest {
                    request_id: 1,
                    skill_id: "echo".to_string(),
                    payload: black_box(small_payload.clone()),
                    timestamp_ns: 0,
                    metadata: Metadata::new(),
                };
                let _ = skill.handle(request).await;
            })
        })
    });

    // Medium payload benchmark
    group.throughput(Throughput::Bytes(1024));
    group.bench_function("medium_1KB", |b| {
        b.iter(|| {
            rt.block_on(async {
                let request = SkillRequest {
                    request_id: 1,
                    skill_id: "echo".to_string(),
                    payload: black_box(medium_payload.clone()),
                    timestamp_ns: 0,
                    metadata: Metadata::new(),
                };
                let _ = skill.handle(request).await;
            })
        })
    });

    // Large payload benchmark
    group.throughput(Throughput::Bytes(65536));
    group.bench_function("large_64KB", |b| {
        b.iter(|| {
            rt.block_on(async {
                let request = SkillRequest {
                    request_id: 1,
                    skill_id: "echo".to_string(),
                    payload: black_box(large_payload.clone()),
                    timestamp_ns: 0,
                    metadata: Metadata::new(),
                };
                let _ = skill.handle(request).await;
            })
        })
    });

    group.finish();
}

/// Benchmark response creation throughput
fn bench_response_creation(c: &mut Criterion) {
    let payload: Vec<u8> = (0..1024).map(|i| (i % 256) as u8).collect();

    let mut group = c.benchmark_group("response_creation");
    group.throughput(Throughput::Elements(1));

    group.bench_function("success", |b| {
        b.iter(|| SkillResponse::success(black_box(123), black_box(payload.clone())))
    });

    group.bench_function("error", |b| {
        b.iter(|| SkillResponse::error(black_box(123), black_box("Error message")))
    });

    group.bench_function("timeout", |b| {
        b.iter(|| SkillResponse::timeout(black_box(123)))
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_skill_handler_throughput,
    bench_response_creation
);
criterion_main!(benches);
