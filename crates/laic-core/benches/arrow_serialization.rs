//! Arrow serialization benchmarks (Phase 13.1)
//!
//! Measures encode/decode latency and overhead ratio for LAIC's Arrow IPC path.
//!
//! Run with: `cargo bench -p laic-core`

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use laic_core::contract::{ArrowSerializable, RawBytes, TensorPayload};

// ---------------------------------------------------------------------------
// TensorPayload benchmarks
// ---------------------------------------------------------------------------

fn bench_tensor_encode(c: &mut Criterion) {
    let mut group = c.benchmark_group("tensor_encode");

    // 768-dim f32 embedding (~3KB) — most common AI payload
    let emb_768: Vec<f32> = (0..768).map(|i| i as f32 * 0.001).collect();
    let tensor_768 = TensorPayload::from_f32(&[768], &emb_768);
    group.bench_function("768xf32", |b| {
        b.iter(|| black_box(tensor_768.to_arrow_ipc().unwrap()))
    });

    // 10x768 f32 batch (~30KB) — batch embedding
    let emb_10x768: Vec<f32> = (0..10 * 768).map(|i| i as f32 * 0.001).collect();
    let tensor_10x768 = TensorPayload::from_f32(&[10, 768], &emb_10x768);
    group.bench_function("10x768xf32", |b| {
        b.iter(|| black_box(tensor_10x768.to_arrow_ipc().unwrap()))
    });

    // Scalar f32
    let tensor_scalar = TensorPayload::from_f32(&[], &[42.0]);
    group.bench_function("scalar_f32", |b| {
        b.iter(|| black_box(tensor_scalar.to_arrow_ipc().unwrap()))
    });

    // f64 768-dim
    let emb_f64: Vec<f64> = (0..768).map(|i| i as f64 * 0.001).collect();
    let tensor_f64 = TensorPayload::from_f64(&[768], &emb_f64);
    group.bench_function("768xf64", |b| {
        b.iter(|| black_box(tensor_f64.to_arrow_ipc().unwrap()))
    });

    group.finish();
}

fn bench_tensor_decode(c: &mut Criterion) {
    let mut group = c.benchmark_group("tensor_decode");

    let emb_768: Vec<f32> = (0..768).map(|i| i as f32 * 0.001).collect();
    let tensor_768 = TensorPayload::from_f32(&[768], &emb_768);
    let ipc_768 = tensor_768.to_arrow_ipc().unwrap();
    group.bench_function("768xf32", |b| {
        b.iter(|| black_box(TensorPayload::from_arrow_ipc(&ipc_768).unwrap()))
    });

    let emb_10x768: Vec<f32> = (0..10 * 768).map(|i| i as f32 * 0.001).collect();
    let tensor_10x768 = TensorPayload::from_f32(&[10, 768], &emb_10x768);
    let ipc_10x768 = tensor_10x768.to_arrow_ipc().unwrap();
    group.bench_function("10x768xf32", |b| {
        b.iter(|| black_box(TensorPayload::from_arrow_ipc(&ipc_10x768).unwrap()))
    });

    let tensor_scalar = TensorPayload::from_f32(&[], &[42.0]);
    let ipc_scalar = tensor_scalar.to_arrow_ipc().unwrap();
    group.bench_function("scalar_f32", |b| {
        b.iter(|| black_box(TensorPayload::from_arrow_ipc(&ipc_scalar).unwrap()))
    });

    group.finish();
}

fn bench_tensor_roundtrip(c: &mut Criterion) {
    let mut group = c.benchmark_group("tensor_roundtrip");

    let emb_768: Vec<f32> = (0..768).map(|i| i as f32 * 0.001).collect();
    let tensor_768 = TensorPayload::from_f32(&[768], &emb_768);
    group.bench_function("768xf32", |b| {
        b.iter(|| {
            let ipc = tensor_768.to_arrow_ipc().unwrap();
            black_box(TensorPayload::from_arrow_ipc(&ipc).unwrap())
        })
    });

    group.finish();
}

// ---------------------------------------------------------------------------
// Arrow vs. Raw overhead comparison
// ---------------------------------------------------------------------------

fn bench_arrow_vs_raw(c: &mut Criterion) {
    let mut group = c.benchmark_group("arrow_vs_raw");

    for &size in &[3072usize, 65536] {
        let data = vec![42u8; size];

        // Raw passthrough (baseline)
        let raw = RawBytes::from(data.clone());
        group.bench_with_input(BenchmarkId::new("raw_encode", size), &size, |b, _| {
            b.iter(|| black_box(raw.to_arrow_ipc().unwrap()))
        });

        // Arrow encode (String uses different path, use Vec<f32> for realistic comparison)
        let f32_count = size / 4;
        let f32_data: Vec<f32> = (0..f32_count).map(|i| i as f32).collect();
        let tensor = TensorPayload::from_f32(&[f32_count], &f32_data);
        group.bench_with_input(BenchmarkId::new("arrow_encode", size), &size, |b, _| {
            b.iter(|| black_box(tensor.to_arrow_ipc().unwrap()))
        });
    }

    group.finish();
}

// ---------------------------------------------------------------------------
// Scalar type benchmarks
// ---------------------------------------------------------------------------

fn bench_scalar_types(c: &mut Criterion) {
    let mut group = c.benchmark_group("scalar_types");

    group.bench_function("i32_roundtrip", |b| {
        b.iter(|| {
            let ipc = 42i32.to_arrow_ipc().unwrap();
            black_box(i32::from_arrow_ipc(&ipc).unwrap())
        })
    });

    group.bench_function("f32_roundtrip", |b| {
        b.iter(|| {
            let ipc = std::f32::consts::PI.to_arrow_ipc().unwrap();
            black_box(f32::from_arrow_ipc(&ipc).unwrap())
        })
    });

    group.bench_function("string_roundtrip", |b| {
        let s = "Hello, LAIC!".to_string();
        b.iter(|| {
            let ipc = s.to_arrow_ipc().unwrap();
            black_box(String::from_arrow_ipc(&ipc).unwrap())
        })
    });

    group.bench_function("bool_roundtrip", |b| {
        b.iter(|| {
            let ipc = true.to_arrow_ipc().unwrap();
            black_box(bool::from_arrow_ipc(&ipc).unwrap())
        })
    });

    group.finish();
}

// ---------------------------------------------------------------------------
// Vec type benchmarks
// ---------------------------------------------------------------------------

fn bench_vec_types(c: &mut Criterion) {
    let mut group = c.benchmark_group("vec_types");

    let f32_vec: Vec<f32> = (0..768).map(|i| i as f32 * 0.001).collect();
    group.bench_function("vec_f32_768_roundtrip", |b| {
        b.iter(|| {
            let ipc = f32_vec.to_arrow_ipc().unwrap();
            black_box(Vec::<f32>::from_arrow_ipc(&ipc).unwrap())
        })
    });

    let strings: Vec<String> = (0..100).map(|i| format!("token_{}", i)).collect();
    group.bench_function("vec_string_100_roundtrip", |b| {
        b.iter(|| {
            let ipc = strings.to_arrow_ipc().unwrap();
            black_box(Vec::<String>::from_arrow_ipc(&ipc).unwrap())
        })
    });

    group.finish();
}

// ---------------------------------------------------------------------------
// IPC overhead ratio measurement
// ---------------------------------------------------------------------------

fn bench_ipc_overhead(c: &mut Criterion) {
    let mut group = c.benchmark_group("ipc_overhead");

    // Measure raw data size vs Arrow IPC size
    for &count in &[768usize, 16384] {
        let values: Vec<f32> = (0..count).map(|i| i as f32).collect();
        let raw_size = count * 4;
        let tensor = TensorPayload::from_f32(&[count], &values);
        let ipc_bytes = tensor.to_arrow_ipc().unwrap();
        let ipc_size = ipc_bytes.len();
        let overhead_pct = ((ipc_size as f64 / raw_size as f64) - 1.0) * 100.0;

        // Log the overhead (visible in benchmark output)
        group.bench_function(
            BenchmarkId::new(
                format!(
                    "overhead_{}B_ipc_{}B_{:.1}pct",
                    raw_size, ipc_size, overhead_pct
                ),
                count,
            ),
            |b| b.iter(|| black_box(&ipc_bytes)),
        );
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_tensor_encode,
    bench_tensor_decode,
    bench_tensor_roundtrip,
    bench_arrow_vs_raw,
    bench_scalar_types,
    bench_vec_types,
    bench_ipc_overhead,
);
criterion_main!(benches);
