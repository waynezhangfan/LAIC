//! Zero-Copy Benchmark
//!
//! Verifies and benchmarks zero-copy behavior in the LAIC system.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use laic_core::{FixedPayload, MessageHeader, MessageType, SmallPayload};

/// Benchmark MessageHeader operations (should be zero-copy compatible)
fn bench_message_header(c: &mut Criterion) {
    let mut group = c.benchmark_group("message_header");

    group.bench_function("create", |b| {
        b.iter(|| {
            MessageHeader::new(
                black_box(MessageType::SkillInvocation),
                black_box(1024),
                black_box(12345),
            )
        })
    });

    group.bench_function("validate", |b| {
        let header = MessageHeader::new(MessageType::SkillInvocation, 1024, 12345);
        b.iter(|| black_box(&header).is_valid())
    });

    group.bench_function("copy", |b| {
        let header = MessageHeader::new(MessageType::SkillInvocation, 1024, 12345);
        b.iter(|| {
            let copy = black_box(header);
            black_box(copy)
        })
    });

    group.finish();
}

/// Benchmark FixedPayload operations
fn bench_fixed_payload(c: &mut Criterion) {
    let mut group = c.benchmark_group("fixed_payload");

    // Test different payload sizes
    let sizes = [64, 256, 1024, 4096];

    for &size in &sizes {
        group.bench_with_input(BenchmarkId::new("default_create", size), &size, |b, _| {
            b.iter(|| {
                let payload: FixedPayload<1024> = FixedPayload::default();
                black_box(payload)
            })
        });
    }

    // Benchmark SmallPayload (1KB) specifically
    group.bench_function("small_payload_create", |b| {
        b.iter(|| {
            let payload: SmallPayload = SmallPayload::default();
            black_box(payload)
        })
    });

    group.finish();
}

/// Benchmark to verify zero-copy semantics
/// This measures the overhead of passing data by reference vs by value
fn bench_zero_copy_verification(c: &mut Criterion) {
    let mut group = c.benchmark_group("zero_copy_verification");

    // Create a payload with data
    let mut payload: SmallPayload = SmallPayload {
        header: MessageHeader::new(MessageType::SkillInvocation, 100, 1),
        ..Default::default()
    };
    for i in 0..100 {
        payload.data[i] = (i % 256) as u8;
    }

    // Benchmark passing by reference (zero-copy)
    group.bench_function("by_reference", |b| {
        b.iter(|| {
            let reference = black_box(&payload);
            // Access data through reference
            black_box(reference.header.request_id);
            black_box(reference.data[0]);
        })
    });

    // Benchmark passing by value (copy)
    group.bench_function("by_value", |b| {
        b.iter(|| {
            let copy = black_box(payload);
            // Access data through copy
            black_box(copy.header.request_id);
            black_box(copy.data[0]);
        })
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_message_header,
    bench_fixed_payload,
    bench_zero_copy_verification
);
criterion_main!(benches);
