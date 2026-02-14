# Task 50: Stress Tests (10K+ Concurrent Workflows)

**Phase**: 5 - Hardening & Production
**Depends on**: 48 (SimulationEngine testing framework)
**Blocks**: 54 (API documentation)
**Estimated size**: Medium PR

---

## Objective

Write stress tests that push ferrite to its limits: 10,000+ concurrent workflows, varied step counts, mass recovery on startup, and resource leak detection. These tests validate that ferrite performs correctly and efficiently under heavy load, and that no resources (file descriptors, memory, WAL size) grow unboundedly.

## What to Implement

### `ferrite-testing/tests/stress.rs`

#### High-Concurrency Workflow Test

```rust
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;
use ferrite::prelude::*;

#[tokio::test]
#[ignore] // Run with: cargo test --release -- --ignored stress
async fn stress_10k_concurrent_workflows() {
    let dir = tempdir().unwrap();
    let engine = Engine::builder()
        .backend(SqliteBackend::open(dir.path().join("stress.db")).await.unwrap())
        .worker_threads(8)
        .build()
        .await
        .unwrap();

    let completed = Arc::new(AtomicUsize::new(0));

    engine.register("simple", {
        let completed = completed.clone();
        move |ctx: &Ctx, id: u64| {
            let completed = completed.clone();
            async move {
                ctx.run("step_1", || async { Ok("a") }).await?;
                ctx.run("step_2", || async { Ok("b") }).await?;
                ctx.run("step_3", || async { Ok("c") }).await?;
                completed.fetch_add(1, Ordering::Relaxed);
                Ok(format!("done-{id}"))
            }
        }
    });

    engine.start().await.unwrap();

    let start = Instant::now();
    let num_workflows = 10_000;

    // Launch all workflows
    let mut handles = Vec::with_capacity(num_workflows);
    for i in 0..num_workflows {
        let handle = engine
            .start_workflow(&format!("wf-{i}"), "simple", i as u64)
            .await
            .unwrap();
        handles.push(handle);
    }

    // Wait for all to complete
    for handle in handles {
        handle.result::<String>().await.unwrap();
    }

    let elapsed = start.elapsed();
    let throughput = num_workflows as f64 / elapsed.as_secs_f64();

    println!("=== Stress Test Results ===");
    println!("Workflows:  {num_workflows}");
    println!("Duration:   {elapsed:.2?}");
    println!("Throughput: {throughput:.0} workflows/sec");
    println!("Completed:  {}", completed.load(Ordering::Relaxed));

    assert_eq!(completed.load(Ordering::Relaxed), num_workflows);
}
```

#### Latency Distribution Test

```rust
#[tokio::test]
#[ignore]
async fn stress_latency_distribution() {
    let dir = tempdir().unwrap();
    let engine = create_stress_engine(dir.path()).await;

    engine.register("timed", |ctx: &Ctx, _: ()| async move {
        ctx.run("work", || async { Ok(42) }).await?;
        Ok(())
    });
    engine.start().await.unwrap();

    let num_workflows = 5_000;
    let mut latencies = Vec::with_capacity(num_workflows);

    for i in 0..num_workflows {
        let start = Instant::now();
        let handle = engine
            .start_workflow(&format!("wf-{i}"), "timed", ())
            .await
            .unwrap();
        handle.result::<()>().await.unwrap();
        latencies.push(start.elapsed());
    }

    latencies.sort();

    let p50 = latencies[num_workflows / 2];
    let p95 = latencies[num_workflows * 95 / 100];
    let p99 = latencies[num_workflows * 99 / 100];
    let max = latencies[num_workflows - 1];

    println!("=== Latency Distribution ({num_workflows} workflows) ===");
    println!("p50: {p50:?}");
    println!("p95: {p95:?}");
    println!("p99: {p99:?}");
    println!("max: {max:?}");

    // Sanity bounds -- not strict performance targets, just "not broken"
    assert!(p99 < Duration::from_secs(5),
        "p99 latency {p99:?} exceeds 5s -- likely a bottleneck");
}
```

#### Varied Step Count Test

```rust
#[tokio::test]
#[ignore]
async fn stress_varied_step_counts() {
    let dir = tempdir().unwrap();
    let engine = create_stress_engine(dir.path()).await;

    engine.register("variable", |ctx: &Ctx, num_steps: usize| async move {
        let mut acc = 0u64;
        for i in 0..num_steps {
            let val: u64 = ctx.run(&format!("step_{i}"), || async move {
                Ok(i as u64)
            }).await?;
            acc += val;
        }
        Ok(acc)
    });
    engine.start().await.unwrap();

    let step_counts = [1, 5, 10, 25, 50, 100];
    let workflows_per_count = 1_000;

    let mut handles = Vec::new();
    for (group, &steps) in step_counts.iter().enumerate() {
        for i in 0..workflows_per_count {
            let wf_id = format!("wf-g{group}-{i}");
            let handle = engine
                .start_workflow(&wf_id, "variable", steps)
                .await
                .unwrap();
            handles.push((steps, handle));
        }
    }

    for (steps, handle) in handles {
        let result: u64 = handle.result().await.unwrap();
        let expected: u64 = (0..steps as u64).sum();
        assert_eq!(result, expected, "Wrong result for {steps}-step workflow");
    }

    println!("=== Varied Step Test ===");
    println!("Total workflows: {}", step_counts.len() * workflows_per_count);
    println!("Step counts: {step_counts:?}");
    println!("All completed correctly.");
}
```

#### Mass Recovery Test

```rust
#[tokio::test]
#[ignore]
async fn stress_recovery_1000_workflows() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("recovery.db");

    let completed_before_crash = Arc::new(AtomicUsize::new(0));

    // Phase 1: Start 1000 workflows, let some complete, then "crash"
    {
        let engine = Engine::builder()
            .backend(SqliteBackend::open(&db_path).await.unwrap())
            .worker_threads(4)
            .build()
            .await
            .unwrap();

        engine.register("recoverable", {
            let counter = completed_before_crash.clone();
            move |ctx: &Ctx, _: ()| {
                let counter = counter.clone();
                async move {
                    ctx.run("step_1", || async { Ok(1) }).await?;
                    ctx.run("step_2", || async { Ok(2) }).await?;
                    ctx.run("step_3", || async { Ok(3) }).await?;
                    counter.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }
            }
        });
        engine.start().await.unwrap();

        for i in 0..1000 {
            engine.start_workflow(&format!("wf-{i}"), "recoverable", ()).await.unwrap();
        }

        // Let some workflows run but don't wait for all
        tokio::time::sleep(Duration::from_millis(500)).await;
        // Drop engine -- simulates crash
    }

    let completed_before = completed_before_crash.load(Ordering::Relaxed);
    println!("Completed before crash: {completed_before}");

    // Phase 2: Restart engine, recovery should pick up incomplete workflows
    let recovered_completions = Arc::new(AtomicUsize::new(0));

    {
        let engine = Engine::builder()
            .backend(SqliteBackend::open(&db_path).await.unwrap())
            .worker_threads(4)
            .build()
            .await
            .unwrap();

        engine.register("recoverable", {
            let counter = recovered_completions.clone();
            move |ctx: &Ctx, _: ()| {
                let counter = counter.clone();
                async move {
                    ctx.run("step_1", || async { Ok(1) }).await?;
                    ctx.run("step_2", || async { Ok(2) }).await?;
                    ctx.run("step_3", || async { Ok(3) }).await?;
                    counter.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }
            }
        });

        let start = Instant::now();
        engine.start().await.unwrap(); // Recovery runs here

        // Wait for all recovered workflows to complete
        tokio::time::sleep(Duration::from_secs(30)).await;

        let recovered = recovered_completions.load(Ordering::Relaxed);
        let elapsed = start.elapsed();

        println!("=== Recovery Stress Test ===");
        println!("Recovered workflows: {recovered}");
        println!("Recovery duration:   {elapsed:.2?}");

        // All incomplete workflows should have recovered
        // Total completions = before crash + recovered = 1000
        let total = completed_before + recovered;
        assert_eq!(total, 1000,
            "Expected 1000 total completions, got {total} ({completed_before} before crash + {recovered} recovered)");
    }
}
```

#### Memory and Resource Leak Detection

```rust
#[tokio::test]
#[ignore]
async fn stress_no_resource_leaks() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("leak.db");

    let engine = Engine::builder()
        .backend(SqliteBackend::open(&db_path).await.unwrap())
        .worker_threads(4)
        .build()
        .await
        .unwrap();

    engine.register("leak_check", |ctx: &Ctx, _: ()| async move {
        ctx.run("step", || async { Ok(42) }).await?;
        Ok(())
    });
    engine.start().await.unwrap();

    // Run batches and check resource growth
    let mut memory_samples = Vec::new();

    for batch in 0..10 {
        let batch_size = 1000;
        let mut handles = Vec::new();

        for i in 0..batch_size {
            let wf_id = format!("wf-b{batch}-{i}");
            handles.push(engine.start_workflow(&wf_id, "leak_check", ()).await.unwrap());
        }

        for handle in handles {
            handle.result::<()>().await.unwrap();
        }

        // Sample memory usage (platform-specific)
        let mem = get_process_memory_bytes();
        memory_samples.push(mem);

        // Check WAL file size
        let wal_path = db_path.with_extension("db-wal");
        if wal_path.exists() {
            let wal_size = std::fs::metadata(&wal_path).unwrap().len();
            println!("Batch {batch}: memory={mem}B, WAL={wal_size}B");

            // WAL should not grow unboundedly (checkpointing should keep it bounded)
            assert!(wal_size < 100 * 1024 * 1024,
                "WAL file grew to {}MB -- checkpointing may not be working",
                wal_size / (1024 * 1024));
        }
    }

    // Memory should not grow linearly with completed workflows
    // (completed workflows should be cleaned up from in-memory state)
    let first = memory_samples[0];
    let last = memory_samples[memory_samples.len() - 1];
    let growth_factor = last as f64 / first as f64;

    println!("=== Resource Leak Check ===");
    println!("Memory samples: {memory_samples:?}");
    println!("Growth factor:  {growth_factor:.2}x");

    // Allow 3x growth (for caching, etc.) but not 10x
    assert!(growth_factor < 3.0,
        "Memory grew {growth_factor:.1}x over 10 batches -- possible leak");
}

fn get_process_memory_bytes() -> usize {
    // Platform-specific memory reading
    // On macOS: mach_task_basic_info
    // On Linux: /proc/self/statm
    // Fallback: 0
    #[cfg(target_os = "linux")]
    {
        let statm = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
        let rss_pages: usize = statm.split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        rss_pages * 4096
    }
    #[cfg(not(target_os = "linux"))]
    { 0 }
}
```

### Test Helper

```rust
async fn create_stress_engine(path: &Path) -> Engine {
    Engine::builder()
        .backend(SqliteBackend::open(path.join("stress.db")).await.unwrap())
        .worker_threads(8)
        .build()
        .await
        .unwrap()
}
```

## Design Notes

- **`#[ignore]` attribute**: Stress tests are marked `#[ignore]` so they don't run during normal `cargo test`. Run them explicitly with `cargo test --release -- --ignored` or via a dedicated CI job.

- **Release mode**: Stress tests should always run in `--release` mode. Debug mode overhead makes results meaningless.

- **WAL file monitoring**: SQLite WAL mode is essential for concurrent writes. The stress test verifies that WAL checkpointing keeps file size bounded. Unbounded WAL growth indicates the checkpoint mechanism is broken.

- **Memory leak detection**: After 10 batches of 1000 workflows (10,000 total), memory should plateau -- not grow linearly. A 3x growth factor allows for caches and connection pools but catches genuine leaks.

- **Latency percentiles**: p50/p95/p99 give a complete picture. A good p50 with terrible p99 indicates head-of-line blocking or lock contention.

- **Mass recovery test**: Simulates a production crash scenario where the engine restarts and must recover hundreds of in-flight workflows. Tests the recovery manager's batching, locking, and concurrency.

- **File descriptor monitoring**: On Linux, `/proc/self/fd` can be checked. On macOS, `lsof -p <pid>` or `kern.maxfilesperproc`. The test should verify FD count stabilizes.

## Acceptance Criteria

- [ ] 10,000 concurrent workflows complete successfully
- [ ] Throughput (workflows/sec) is measured and printed
- [ ] Latency distribution (p50/p95/p99) is measured and printed
- [ ] Varied step counts (1-100 steps) work correctly under load
- [ ] 1,000 workflows recovered on startup after simulated crash
- [ ] WAL file size stays bounded (< 100MB)
- [ ] Memory does not grow linearly with completed workflow count
- [ ] All stress tests pass in `--release` mode
- [ ] Tests are marked `#[ignore]` and excluded from normal test runs
- [ ] CI runs stress tests as a separate job (nightly or on release branches)
- [ ] Results are printed for manual inspection / CI artifact collection
