# Task 42: Prometheus Metrics

**Phase**: 4 - Observability & Query Layer
**Depends on**: Phase 2 complete (specifically 08 Journal Engine, 10 Worker model, 11 Engine lifecycle)
**Blocks**: None
**Estimated size**: Medium PR

---

## Objective

Expose operational metrics via the `metrics` crate with a Prometheus exporter. Provide counters for workflow and journal throughput, gauges for active workflows, and histograms for step and replay latencies. These metrics enable dashboarding, alerting, and capacity planning for ferrite-powered applications.

## What to Implement

### `ferrite-core/src/metrics.rs`

#### Metric Definitions

```rust
use metrics::{counter, gauge, histogram};
use std::time::Instant;

// ---------------------
// Counter helpers
// ---------------------

/// Increment when a new workflow instance is created.
pub fn workflow_started(name: &str) {
    counter!("ferrite_workflows_total", "name" => name.to_string()).increment(1);
}

/// Increment when a workflow reaches a terminal state.
pub fn workflow_completed(name: &str, status: &str) {
    counter!(
        "ferrite_workflows_completed",
        "name" => name.to_string(),
        "status" => status.to_string(),
    ).increment(1);
}

/// Increment when a new journal entry is persisted.
pub fn journal_entry_persisted() {
    counter!("ferrite_journal_entries_total").increment(1);
}

/// Increment LLM token usage (from ctx.run_with_metadata).
pub fn llm_tokens_used(model: &str, count: u64) {
    counter!(
        "ferrite_llm_tokens_total",
        "model" => model.to_string(),
    ).increment(count);
}

/// Increment LLM cost tracking (optional, from ctx.run_with_metadata).
pub fn llm_cost_incurred(model: &str, usd: f64) {
    counter!(
        "ferrite_llm_cost_usd_total",
        "model" => model.to_string(),
    ).increment(usd);
}

// ---------------------
// Gauge helpers
// ---------------------

/// Set the current number of actively executing workflows.
pub fn set_active_workflows(count: usize) {
    gauge!("ferrite_workflows_active").set(count as f64);
}

/// Increment active workflow count by 1.
pub fn inc_active_workflows() {
    gauge!("ferrite_workflows_active").increment(1.0);
}

/// Decrement active workflow count by 1.
pub fn dec_active_workflows() {
    gauge!("ferrite_workflows_active").decrement(1.0);
}

// ---------------------
// Histogram helpers
// ---------------------

/// Record step execution duration.
pub fn record_step_duration(step_name: &str, duration: std::time::Duration) {
    histogram!(
        "ferrite_step_duration_seconds",
        "step" => step_name.to_string(),
    ).record(duration.as_secs_f64());
}

/// Record full journal replay duration (from start of replay to first live step).
pub fn record_replay_duration(duration: std::time::Duration) {
    histogram!("ferrite_replay_duration_seconds")
        .record(duration.as_secs_f64());
}

/// Record timer poll cycle duration.
pub fn record_timer_poll_duration(duration: std::time::Duration) {
    histogram!("ferrite_timer_poll_duration_seconds")
        .record(duration.as_secs_f64());
}

/// Record backend operation duration (read, write, etc).
pub fn record_backend_operation(op: &str, duration: std::time::Duration) {
    histogram!(
        "ferrite_backend_operation_seconds",
        "op" => op.to_string(),
    ).record(duration.as_secs_f64());
}

// ---------------------
// Timing utility
// ---------------------

/// A guard that records elapsed time to a histogram when dropped.
pub struct TimingGuard {
    start: Instant,
    metric_name: &'static str,
    labels: Vec<(&'static str, String)>,
}

impl TimingGuard {
    pub fn new(metric_name: &'static str, labels: Vec<(&'static str, String)>) -> Self {
        Self {
            start: Instant::now(),
            metric_name,
            labels,
        }
    }
}

impl Drop for TimingGuard {
    fn drop(&mut self) {
        let duration = self.start.elapsed();
        // Use the metrics macro with dynamic labels
        let label_pairs: Vec<metrics::Label> = self.labels
            .iter()
            .map(|(k, v)| metrics::Label::new(*k, v.clone()))
            .collect();
        metrics::histogram!(self.metric_name, &label_pairs)
            .record(duration.as_secs_f64());
    }
}
```

### Prometheus Exporter Setup in `ferrite-core/src/engine.rs`

```rust
use metrics_exporter_prometheus::PrometheusBuilder;

impl EngineBuilder {
    /// Enable Prometheus metrics exposition on the given address.
    /// Typically called as `.metrics("0.0.0.0:9090")`.
    pub fn metrics(mut self, listen_addr: &str) -> Self {
        self.metrics_addr = Some(listen_addr.to_string());
        self
    }
}

impl Engine {
    async fn start_metrics_server(addr: &str) -> Result<()> {
        let builder = PrometheusBuilder::new();
        let addr: std::net::SocketAddr = addr.parse()
            .map_err(|e| FerriteError::Config(format!("invalid metrics addr: {e}")))?;

        builder
            .with_http_listener(addr)
            .install()
            .map_err(|e| FerriteError::Config(format!("metrics install failed: {e}")))?;

        tracing::info!(%addr, "Prometheus metrics server started");
        Ok(())
    }
}
```

### Instrumentation Points

#### In `ferrite-core/src/worker.rs` (workflow lifecycle):

```rust
use crate::metrics;

async fn execute_workflow(/* ... */) -> Result<Vec<u8>> {
    metrics::workflow_started(workflow_name);
    metrics::inc_active_workflows();

    let result = func(ctx, input).await;

    metrics::dec_active_workflows();
    match &result {
        Ok(_) => metrics::workflow_completed(workflow_name, "completed"),
        Err(_) => metrics::workflow_completed(workflow_name, "failed"),
    }

    result
}
```

#### In `ferrite-core/src/ctx.rs` (step execution):

```rust
use crate::metrics;

// Inside ctx.run(), around the actual execution:
let start = std::time::Instant::now();
let result = f().await;
metrics::record_step_duration(name, start.elapsed());
metrics::journal_entry_persisted(); // after successful persist
```

#### In `ferrite-core/src/journal.rs` (replay):

```rust
use crate::metrics;

// At the start of replay:
let replay_start = std::time::Instant::now();

// After replay completes (first FirstExecution decision):
metrics::record_replay_duration(replay_start.elapsed());
```

#### In `ferrite-sqlite/src/backend.rs` (backend operations):

```rust
use ferrite_core::metrics;

async fn load_journal(&self, workflow_id: &str, after_seq: Option<u64>) -> Result<Vec<JournalEntry>> {
    let start = std::time::Instant::now();
    let result = self.pool.call(/* ... */).await;
    metrics::record_backend_operation("load_journal", start.elapsed());
    result
}

async fn append_journal_entry(&self, entry: JournalEntry) -> Result<()> {
    let start = std::time::Instant::now();
    let result = self.pool.call(/* ... */).await;
    metrics::record_backend_operation("append_journal", start.elapsed());
    result
}
```

#### In timer polling loop:

```rust
use crate::metrics;

loop {
    let start = std::time::Instant::now();
    let fired = backend.poll_timers(Utc::now()).await?;
    metrics::record_timer_poll_duration(start.elapsed());

    for timer in fired {
        // resume workflow...
    }
    tokio::time::sleep(poll_interval).await;
}
```

## Design Notes

- We use the `metrics` crate facade rather than `prometheus-client` directly. The `metrics` crate provides a clean API with static dispatch, and `metrics-exporter-prometheus` handles the exposition format. This also allows users to swap in a different exporter (StatsD, Datadog) without changing ferrite code.
- The `ferrite_llm_tokens_total` and `ferrite_llm_cost_usd_total` counters are populated by the AI integration layer (Phase 3, task 37). They are defined here but will remain at zero until `ctx.run_with_metadata()` is used.
- `ferrite_workflows_active` is a gauge, not a counter, because it represents a current snapshot of concurrently executing workflows. It is incremented on start and decremented on completion/failure.
- Histogram buckets use the default exponential distribution from `metrics-exporter-prometheus`, which covers sub-millisecond to multi-second ranges well. Custom buckets can be configured by the user on the `PrometheusBuilder`.
- The `TimingGuard` utility uses RAII to record durations automatically, preventing missed measurements in error paths.
- Metrics emission is unconditional (the `metrics` facade calls are no-ops if no recorder is installed), so there is no feature flag needed. Users who do not call `.metrics()` on the engine builder simply get no exposition endpoint.

## Acceptance Criteria

- [ ] `ferrite_workflows_total{name}` increments when a workflow starts
- [ ] `ferrite_workflows_completed{name, status}` increments when a workflow finishes (status: "completed" or "failed")
- [ ] `ferrite_journal_entries_total` increments on every journal persist
- [ ] `ferrite_llm_tokens_total{model}` increments when LLM metadata is recorded
- [ ] `ferrite_workflows_active` gauge reflects current number of in-flight workflows
- [ ] `ferrite_step_duration_seconds{step}` histogram records per-step latencies
- [ ] `ferrite_replay_duration_seconds` histogram records journal replay time
- [ ] `ferrite_timer_poll_duration_seconds` histogram records timer poll cycle time
- [ ] `ferrite_backend_operation_seconds{op}` histogram records backend call latencies
- [ ] `Engine::builder().metrics("0.0.0.0:9090")` starts a Prometheus HTTP endpoint
- [ ] `GET /metrics` returns valid Prometheus exposition format
- [ ] Metrics are no-ops when no exporter is installed (no panics, no errors)
- [ ] Integration test: run 3 workflows, verify counter values via `metrics` test utilities
- [ ] Integration test: verify gauge goes up and back down across workflow lifecycle
