# Task 40: OpenTelemetry Trace Context Capture

**Phase**: 4 - Observability & Query Layer
**Depends on**: Phase 2 complete (specifically 08 Journal Engine, 09 Ctx type, 05 SQLite schema)
**Blocks**: 41 (Trace context restoration on resume)
**Estimated size**: Medium PR

---

## Objective

Capture W3C TraceContext (traceparent, tracestate) when recording journal entries so that the full distributed trace survives journaling. Create root and child spans for workflow execution and individual steps, and persist the serialized trace context alongside each journal entry in the SQLite database.

## What to Implement

### Schema Migration: `trace_context` Column

Add a new column to the `workflow_journal` table in `ferrite-sqlite/src/schema.rs`:

```sql
ALTER TABLE workflow_journal ADD COLUMN trace_context TEXT;
```

The `trace_context` column stores a JSON-serialized `HashMap<String, String>` containing the W3C `traceparent` and `tracestate` headers.

### `ferrite-core/src/tracing.rs`

#### TraceContext Capture

```rust
use opentelemetry::global;
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use std::collections::HashMap;

/// A simple TextMap carrier backed by a HashMap.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct TraceContextCarrier {
    fields: HashMap<String, String>,
}

impl opentelemetry::propagation::Injector for TraceContextCarrier {
    fn set(&mut self, key: &str, value: String) {
        self.fields.insert(key.to_string(), value);
    }
}

impl opentelemetry::propagation::Extractor for TraceContextCarrier {
    fn get(&self, key: &str) -> Option<&str> {
        self.fields.get(key).map(|v| v.as_str())
    }

    fn keys(&self) -> Vec<&str> {
        self.fields.keys().map(|k| k.as_str()).collect()
    }
}

/// Capture the current OTel context into a serializable carrier.
pub fn capture_trace_context() -> TraceContextCarrier {
    let mut carrier = TraceContextCarrier::default();
    let propagator = TraceContextPropagator::new();
    let cx = opentelemetry::Context::current();
    propagator.inject_context(&cx, &mut carrier);
    carrier
}

/// Serialize trace context to JSON for storage.
pub fn serialize_trace_context(carrier: &TraceContextCarrier) -> Option<String> {
    if carrier.fields.is_empty() {
        return None;
    }
    serde_json::to_string(&carrier.fields).ok()
}
```

#### Workflow Root Span

Create a root span when a workflow starts:

```rust
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// Create the root tracing span for workflow execution.
pub fn workflow_root_span(workflow_id: &str, workflow_name: &str) -> tracing::Span {
    tracing::info_span!(
        "workflow.execute",
        otel.name = %format!("workflow.execute/{workflow_name}"),
        workflow.id = %workflow_id,
        workflow.name = %workflow_name,
        otel.kind = "INTERNAL",
        otel.status_code = tracing::field::Empty,
    )
}
```

#### Step Child Span

Create a child span for each `ctx.run()` invocation:

```rust
/// Create a child span for a workflow step.
pub fn step_span(
    workflow_id: &str,
    step_name: &str,
    seq: u64,
    is_replay: bool,
) -> tracing::Span {
    tracing::info_span!(
        "workflow.step",
        otel.name = %format!("workflow.step/{step_name}"),
        workflow.id = %workflow_id,
        step.name = %step_name,
        step.seq = seq,
        step.replay = is_replay,
        otel.kind = "INTERNAL",
        otel.status_code = tracing::field::Empty,
    )
}
```

### Integration with `ctx.run()`

In `ferrite-core/src/ctx.rs`, instrument each step and capture trace context before persisting:

```rust
use crate::tracing::{capture_trace_context, serialize_trace_context, step_span};

impl Ctx {
    pub async fn run<T, F, Fut>(&self, name: &str, f: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send,
    {
        let (seq, decision) = self.journal.replay_or_execute::<T>(
            JournalEntryType::Run,
            name,
        )?;

        let span = step_span(&self.workflow_id, name, seq, decision.is_cached());
        let _guard = span.enter();

        match decision {
            ReplayDecision::Cached(result) => result,
            ReplayDecision::FirstExecution { seq } | ReplayDecision::ReExecute { seq } => {
                // Capture trace context BEFORE persisting the "started" entry
                let trace_ctx = capture_trace_context();
                let trace_json = serialize_trace_context(&trace_ctx);

                self.backend.append_journal_entry(JournalEntry {
                    workflow_id: self.workflow_id.clone(),
                    seq,
                    entry_type: JournalEntryType::Run,
                    step_name: Some(name.to_string()),
                    started_at: Some(Utc::now()),
                    completed_at: None,
                    output: None,
                    error: None,
                    trace_context: trace_json,
                }).await?;

                let result = f().await;

                // Complete the entry
                self.backend.complete_journal_entry(
                    &self.workflow_id,
                    seq,
                    &result,
                ).await?;

                result
            }
        }
    }
}
```

### Integration with Workflow Start

In `ferrite-core/src/worker.rs`, wrap the workflow function in the root span:

```rust
use crate::tracing::workflow_root_span;

async fn execute_workflow(
    workflow_id: &str,
    workflow_name: &str,
    ctx: Ctx,
    func: WorkflowFunc,
    input: Vec<u8>,
) -> Result<Vec<u8>> {
    let span = workflow_root_span(workflow_id, workflow_name);
    async move {
        func(ctx, input).await
    }
    .instrument(span)
    .await
}
```

### JournalEntry Extension

Add the `trace_context` field to the `JournalEntry` struct in `ferrite-core/src/types.rs`:

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalEntry {
    pub workflow_id: String,
    pub seq: u64,
    pub entry_type: JournalEntryType,
    pub step_name: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub output: Option<Vec<u8>>,
    pub error: Option<Vec<u8>>,
    /// W3C TraceContext serialized as JSON, for trace continuity across suspensions.
    pub trace_context: Option<String>,
}
```

## Design Notes

- The `TraceContextCarrier` is a thin wrapper around `HashMap<String, String>` that implements OTel's `Injector` and `Extractor` traits. This keeps the carrier serializable with serde.
- Trace context is captured at the point of journal entry creation, not at the point of step execution. This ensures the context is persisted even if the process crashes mid-step.
- The `trace_context` column is nullable `TEXT` (JSON). Workflows started without an active OTel context will have `NULL` here, which is fine -- they simply have no trace linkage.
- We use `TraceContextPropagator` directly rather than `global::get_text_map_propagator()` to avoid depending on global propagator registration order. Task 41 uses the same propagator for extraction.
- Span names follow the `{operation}/{identifier}` convention recommended by OTel semantic conventions.
- The `step.replay` attribute on step spans allows filtering out replay noise in trace visualization.

## Acceptance Criteria

- [ ] `workflow_journal` table has a `trace_context TEXT` column (migration added)
- [ ] `TraceContextCarrier` implements `Injector`, `Extractor`, `Serialize`, and `Deserialize`
- [ ] `capture_trace_context()` correctly extracts `traceparent` and `tracestate` from active context
- [ ] `serialize_trace_context()` returns `None` when no trace context is active
- [ ] `serialize_trace_context()` returns valid JSON containing `traceparent` key when context is active
- [ ] Root span `workflow.execute` is created when a workflow starts with correct attributes
- [ ] Child span `workflow.step` is created for each `ctx.run()` with `step.name`, `step.seq`, `step.replay`
- [ ] Trace context JSON is persisted in journal entries
- [ ] Replayed steps are annotated with `step.replay = true`
- [ ] When OTel is not configured (no exporter), no trace context is captured and no errors occur
- [ ] Unit test: capture and serialize round-trip produces valid W3C traceparent format
- [ ] Integration test: workflow with 3 steps produces a trace with root + 3 child spans (verified via in-memory exporter)
