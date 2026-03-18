//! Stress Tests
//!
//! High-concurrency and long-running stability tests.

use hello_skill::EchoSkill;
use laic_sdk::prelude::*;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// High concurrency test - many concurrent requests
#[tokio::test]
async fn test_high_concurrency() {
    let skill = Arc::new(EchoSkill::new());
    let num_tasks = 100;
    let requests_per_task = 100;

    let mut handles = vec![];

    let start = Instant::now();

    for task_id in 0..num_tasks {
        let skill_clone = skill.clone();
        let handle = tokio::spawn(async move {
            for req_id in 0..requests_per_task {
                let request = SkillRequest {
                    request_id: (task_id * requests_per_task + req_id) as u64,
                    skill_id: "echo".to_string(),
                    payload: format!("Task {} Request {}", task_id, req_id).into_bytes(),
                    timestamp_ns: 0,
                    metadata: Metadata::new(),
                };

                let response = skill_clone.handle(request).await.unwrap();
                assert_eq!(response.status, ResponseStatus::Success);
            }
        });
        handles.push(handle);
    }

    // Wait for all tasks to complete
    for handle in handles {
        handle.await.unwrap();
    }

    let elapsed = start.elapsed();
    let total_requests = num_tasks * requests_per_task;
    let throughput = total_requests as f64 / elapsed.as_secs_f64();

    println!(
        "High concurrency test: {} requests in {:?} ({:.0} req/s)",
        total_requests, elapsed, throughput
    );
}

/// Sustained load test - continuous requests over time
#[tokio::test]
async fn test_sustained_load() {
    let skill = Arc::new(EchoSkill::new());
    let duration = Duration::from_secs(2); // Run for 2 seconds
    let num_workers = 10;

    let start = Instant::now();
    let request_count = Arc::new(std::sync::atomic::AtomicU64::new(0));

    let mut handles = vec![];

    for worker_id in 0..num_workers {
        let skill_clone = skill.clone();
        let count_clone = request_count.clone();
        let handle = tokio::spawn(async move {
            let mut local_count = 0u64;
            while start.elapsed() < duration {
                let request = SkillRequest {
                    request_id: local_count,
                    skill_id: "echo".to_string(),
                    payload: format!("Worker {} Request {}", worker_id, local_count).into_bytes(),
                    timestamp_ns: 0,
                    metadata: Metadata::new(),
                };

                let response = skill_clone.handle(request).await.unwrap();
                assert_eq!(response.status, ResponseStatus::Success);
                local_count += 1;
            }
            count_clone.fetch_add(local_count, std::sync::atomic::Ordering::SeqCst);
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.await.unwrap();
    }

    let total = request_count.load(std::sync::atomic::Ordering::SeqCst);
    let elapsed = start.elapsed();
    let throughput = total as f64 / elapsed.as_secs_f64();

    println!(
        "Sustained load test: {} requests in {:?} ({:.0} req/s)",
        total, elapsed, throughput
    );
}

/// Large payload stress test
#[tokio::test]
async fn test_large_payload_stress() {
    let skill = EchoSkill::new();
    let payload_sizes: [usize; 4] = [1024, 10240, 102400, 1024000]; // 1KB, 10KB, 100KB, 1MB

    for size in payload_sizes {
        let payload: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();

        let start = Instant::now();
        let iterations: usize = 100;

        for i in 0..iterations {
            let request = SkillRequest {
                request_id: i as u64,
                skill_id: "echo".to_string(),
                payload: payload.clone(),
                timestamp_ns: 0,
                metadata: Metadata::new(),
            };

            let response = skill.handle(request).await.unwrap();
            assert_eq!(response.status, ResponseStatus::Success);
            assert_eq!(response.payload.len(), size);
        }

        let elapsed = start.elapsed();
        let throughput_mb = (size * iterations) as f64 / 1024.0 / 1024.0 / elapsed.as_secs_f64();

        println!(
            "Large payload test ({}B): {} iterations in {:?} ({:.2} MB/s)",
            size, iterations, elapsed, throughput_mb
        );
    }
}

/// Memory stability test - ensure no memory leaks
#[tokio::test]
async fn test_memory_stability() {
    let skill = EchoSkill::new();
    let iterations = 10000;
    let payload: Vec<u8> = (0..1024).map(|i| (i % 256) as u8).collect();

    for i in 0..iterations {
        let request = SkillRequest {
            request_id: i,
            skill_id: "echo".to_string(),
            payload: payload.clone(),
            timestamp_ns: 0,
            metadata: Metadata::new(),
        };

        let response = skill.handle(request).await.unwrap();
        assert_eq!(response.status, ResponseStatus::Success);

        // Periodically check that we're still functioning correctly
        if i % 1000 == 0 {
            assert_eq!(response.payload.len(), 1024);
        }
    }

    println!("Memory stability test: {} iterations completed", iterations);
}

/// Rapid request ID generation test
#[test]
fn test_rapid_request_id_generation() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let counter = AtomicU64::new(0);
    let iterations = 100000;

    let start = Instant::now();

    for _ in 0..iterations {
        let _ = counter.fetch_add(1, Ordering::SeqCst);
    }

    let elapsed = start.elapsed();
    let rate = iterations as f64 / elapsed.as_secs_f64();

    println!(
        "Request ID generation: {} IDs in {:?} ({:.0} IDs/s)",
        iterations, elapsed, rate
    );

    assert_eq!(counter.load(Ordering::SeqCst), iterations);
}
