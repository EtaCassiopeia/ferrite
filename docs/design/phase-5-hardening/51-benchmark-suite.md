# Task 51: Benchmark Suite (criterion)

**Phase**: 5 - Hardening & Production
**Depends on**: Phase 3 (AI Agent Integration), Phase 4 (Observability)
**Blocks**: 54 (API documentation)
**Estimated size**: Medium PR

---

## Objective

Create a comprehensive criterion benchmark suite that measures the performance of ferrite's critical paths: step recording, journal replay, concurrent workflow execution, timer polling, and serialization. Establish baselines aligned with the RFC performance targets (step recording < 0.5ms, replay 100 entries < 5ms) and integrate with CI for regression detection.

## What to Implement

### `ferrite-testing/benches/step_record.rs`

```rust
use criterion::{criterion_group, criterion_main, Criterion, BenchmarkId};
use ferrite::prelude::*;
use tempfile::tempdir;
use tokio::runtime::Runtime;

fn bench_step_record(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let dir = tempdir().unwrap();

    let backend = rt.block_on(async {
        SqliteBackend::open(dir.path().join("bench.db")).await.unwrap()
    });

    c.bench_function("step_record_single", |b| {
        b.iter_custom(|iters| {
            rt.block_on(async {
                let start = std::time::Instant::now();
                for i in 0..iters {
                    let wf_id = format!("bench-wf-{i}");
                    backend.append_journal_entry(&wf_id, &JournalEntry {
                        seq: 0,
                        entry_type: JournalEntryType::Run,
                        step_name: Some("bench_step".to_string()),
                        output: Some(serialize(&42i64).unwrap()),
                        error: None,
                        created_at: Utc::now(),
                        completed_at: Some(Utc::now()),
                    }).await.unwrap();
                }
                start.elapsed()
            })
        });
    });
}

criterion_group!(step_benches, bench_step_record);
criterion_main!(step_benches);
```

### `ferrite-testing/benches/journal_replay.rs`

```rust
use criterion::{criterion_group, criterion_main, Criterion, BenchmarkId};

fn bench_journal_replay(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let dir = tempdir().unwrap();

    let backend = rt.block_on(async {
        let backend = SqliteBackend::open(dir.path().join("bench.db")).await.unwrap();

        // Pre-populate journals of different sizes
        for size in [100, 1000] {
            let wf_id = format!("replay-{size}");
            backend.create_workflow(&WorkflowRecord {
                id: wf_id.clone(),
                name: "bench".to_string(),
                status: WorkflowStatus::Running,
                input: None,
                output: None,
                created_at: Utc::now(),
                updated_at: Utc::now(),
                ..Default::default()
            }).await.unwrap();

            for seq in 0..size {
                backend.append_journal_entry(&wf_id, &JournalEntry {
                    seq,
                    entry_type: JournalEntryType::Run,
                    step_name: Some(format!("step_{seq}")),
                    output: Some(serialize(&format!("result_{seq}")).unwrap()),
                    error: None,
                    created_at: Utc::now(),
                    completed_at: Some(Utc::now()),
                }).await.unwrap();
            }
        }

        backend
    });

    let mut group = c.benchmark_group("journal_replay");

    for size in [100u64, 1000] {
        group.bench_with_input(
            BenchmarkId::new("entries", size),
            &size,
            |b, &size| {
                b.iter_custom(|iters| {
                    rt.block_on(async {
                        let wf_id = format!("replay-{size}");
                        let start = std::time::Instant::now();
                        for _ in 0..iters {
                            let entries = backend.load_journal(&wf_id, None).await.unwrap();
                            assert_eq!(entries.len(), size as usize);
                            criterion::black_box(&entries);
                        }
                        start.elapsed()
                    })
                });
            },
        );
    }

    group.finish();
}

criterion_group!(replay_benches, bench_journal_replay);
criterion_main!(replay_benches);
```

### `ferrite-testing/benches/concurrent_workflows.rs`

```rust
use criterion::{criterion_group, criterion_main, Criterion, BenchmarkId};

fn bench_concurrent_workflows(c: &mut Criterion) {
    let mut group = c.benchmark_group("concurrent_workflows");

    for count in [10, 100, 1000] {
        group.bench_with_input(
            BenchmarkId::new("workflows", count),
            &count,
            |b, &count| {
                b.iter_custom(|iters| {
                    let rt = Runtime::new().unwrap();
                    rt.block_on(async {
                        let mut total_elapsed = std::time::Duration::ZERO;

                        for _ in 0..iters {
                            let dir = tempdir().unwrap();
                            let engine = Engine::builder()
                                .backend(SqliteBackend::open(
                                    dir.path().join("bench.db")
                                ).await.unwrap())
                                .worker_threads(4)
                                .build()
                                .await
                                .unwrap();

                            engine.register("bench_wf", |ctx: &Ctx, _: ()| async move {
                                ctx.run("step_1", || async { Ok(1) }).await?;
                                ctx.run("step_2", || async { Ok(2) }).await?;
                                Ok(())
                            });
                            engine.start().await.unwrap();

                            let start = std::time::Instant::now();

                            let mut handles = Vec::with_capacity(count);
                            for i in 0..count {
                                handles.push(
                                    engine.start_workflow(
                                        &format!("wf-{i}"), "bench_wf", ()
                                    ).await.unwrap()
                                );
                            }
                            for handle in handles {
                                handle.result::<()>().await.unwrap();
                            }

                            total_elapsed += start.elapsed();
                            engine.shutdown().await.unwrap();
                        }

                        total_elapsed
                    })
                });
            },
        );
    }

    group.finish();
}

criterion_group!(concurrent_benches, bench_concurrent_workflows);
criterion_main!(concurrent_benches);
```

### `ferrite-testing/benches/timer_poll.rs`

```rust
use criterion::{criterion_group, criterion_main, Criterion};

fn bench_timer_poll(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let dir = tempdir().unwrap();

    let backend = rt.block_on(async {
        let backend = SqliteBackend::open(dir.path().join("bench.db")).await.unwrap();

        // Create 100 due timers
        for i in 0..100 {
            let wf_id = format!("timer-wf-{i}");
            backend.create_workflow(&WorkflowRecord {
                id: wf_id.clone(),
                name: "bench".to_string(),
                status: WorkflowStatus::Suspended,
                ..Default::default()
            }).await.unwrap();

            backend.create_timer(&TimerRecord {
                id: format!("timer-{i}"),
                workflow_id: wf_id,
                fires_at: Utc::now() - chrono::Duration::seconds(10), // Already due
                status: TimerStatus::Pending,
            }).await.unwrap();
        }

        backend
    });

    c.bench_function("timer_poll_100_due", |b| {
        b.iter_custom(|iters| {
            rt.block_on(async {
                let start = std::time::Instant::now();
                for _ in 0..iters {
                    let due = backend.poll_due_timers(Utc::now(), 100).await.unwrap();
                    criterion::black_box(&due);
                }
                start.elapsed()
            })
        });
    });
}

criterion_group!(timer_benches, bench_timer_poll);
criterion_main!(timer_benches);
```

### `ferrite-testing/benches/serialization.rs`

```rust
use criterion::{criterion_group, criterion_main, Criterion};
use ferrite_core::serde::{serialize, deserialize};
use serde::{Serialize, Deserialize};

#[derive(Serialize, Deserialize, Clone, Debug)]
struct BenchPayload {
    id: u64,
    name: String,
    tags: Vec<String>,
    nested: BenchNested,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct BenchNested {
    value: f64,
    data: Vec<u8>,
}

fn bench_serialization_roundtrip(c: &mut Criterion) {
    let payload = BenchPayload {
        id: 12345,
        name: "benchmark-payload".to_string(),
        tags: vec!["tag1".into(), "tag2".into(), "tag3".into()],
        nested: BenchNested {
            value: 3.14159,
            data: vec![0u8; 256],
        },
    };

    c.bench_function("serialize_msgpack", |b| {
        b.iter(|| {
            let bytes = serialize(&payload).unwrap();
            criterion::black_box(bytes);
        });
    });

    let serialized = serialize(&payload).unwrap();

    c.bench_function("deserialize_msgpack", |b| {
        b.iter(|| {
            let value: BenchPayload = deserialize(&serialized).unwrap();
            criterion::black_box(value);
        });
    });

    c.bench_function("serialization_roundtrip", |b| {
        b.iter(|| {
            let bytes = serialize(&payload).unwrap();
            let value: BenchPayload = deserialize(&bytes).unwrap();
            criterion::black_box(value);
        });
    });
}

criterion_group!(serde_benches, bench_serialization_roundtrip);
criterion_main!(serde_benches);
```

### `ferrite-testing/Cargo.toml` additions

```toml
[dev-dependencies]
criterion = { version = "0.5", features = ["html_reports"] }

[[bench]]
name = "step_record"
harness = false

[[bench]]
name = "journal_replay"
harness = false

[[bench]]
name = "concurrent_workflows"
harness = false

[[bench]]
name = "timer_poll"
harness = false

[[bench]]
name = "serialization"
harness = false
```

### CI Integration

Add to `.github/workflows/benchmarks.yml`:

```yaml
name: Benchmarks
on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

jobs:
  benchmarks:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - name: Run benchmarks
        run: cargo bench --package ferrite-testing -- --output-format bencher | tee bench-output.txt
      - name: Store benchmark result
        uses: benchmark-action/github-action-benchmark@v1
        with:
          tool: 'cargo'
          output-file-path: bench-output.txt
          github-token: ${{ secrets.GITHUB_TOKEN }}
          auto-push: true
          alert-threshold: '150%'
          comment-on-alert: true
          fail-on-alert: true
```

## Design Notes

- **RFC performance targets**: The RFC specifies step recording < 0.5ms and replay of 100 entries < 5ms. These are documented as `assert!` bounds in the CI workflow, not in the benchmark code itself (criterion measures, CI enforces).

- **`iter_custom` for async**: criterion's built-in `iter()` doesn't support async. Using `iter_custom` with a Tokio runtime allows precise timing of async operations.

- **Separate benchmark files**: Each benchmark file produces its own binary. This keeps compile times manageable and allows running specific benchmarks (`cargo bench --bench step_record`).

- **HTML reports**: criterion generates HTML reports with comparison graphs in `target/criterion/`. These are useful for local development but too large for CI artifacts.

- **Baseline tracking**: The `github-action-benchmark` action stores results in the `gh-pages` branch and compares against previous runs. A 150% regression triggers a PR comment and CI failure.

- **Temperature**: First runs after a cold start are slower (SQLite page cache cold, OS file cache empty). The benchmarks should warm up naturally through criterion's iteration mechanism.

## Acceptance Criteria

- [ ] `bench_step_record` measures single step write latency
- [ ] `bench_journal_replay_100` replays 100 entries (target: < 5ms)
- [ ] `bench_journal_replay_1000` replays 1000 entries
- [ ] `bench_concurrent_workflows_10/100/1000` measures scaling
- [ ] `bench_timer_poll` measures polling 100 due timers
- [ ] `bench_serialization_roundtrip` measures MessagePack encode/decode
- [ ] All benchmarks run with `cargo bench --package ferrite-testing`
- [ ] Step recording meets RFC target (< 0.5ms per step)
- [ ] Journal replay of 100 entries meets RFC target (< 5ms)
- [ ] CI workflow runs benchmarks on push to main
- [ ] Baseline tracking detects regressions (> 150% slowdown)
- [ ] HTML reports generated in `target/criterion/`
- [ ] Benchmarks use `--release` mode (criterion default)
