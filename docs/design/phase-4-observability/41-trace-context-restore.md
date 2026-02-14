# Task 41: Trace Context Restoration on Resume

**Phase**: 4 - Observability & Query Layer
**Depends on**: 40 (OpenTelemetry trace context capture)
**Blocks**: None
**Estimated size**: Medium PR

---

## Objective

When a workflow resumes after suspension (possibly hours later, in a different process), restore the original OTel trace context from the journal so the resumed execution appears as a continuation of the same distributed trace. This ensures that the entire workflow lifecycle -- including suspension gaps -- is visible as a single trace in Jaeger, Grafana Tempo, or any OTel-compatible backend.

## What to Implement

### Trace Context Restoration in `ferrite-core/src/tracing.rs`

```rust
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry_sdk::propagation::TraceContextPropagator;

/// Deserialize trace context from stored JSON.
pub fn deserialize_trace_context(json: &str) -> Option<TraceContextCarrier> {
    let fields: HashMap<String, String> = serde_json::from_str(json).ok()?;
    Some(TraceContextCarrier { fields })
}

/// Restore an OTel Context from a previously captured trace context carrier.
/// Returns the restored context that can be used as a parent for new spans.
pub fn restore_trace_context(carrier: &TraceContextCarrier) -> opentelemetry::Context {
    let propagator = TraceContextPropagator::new();
    propagator.extract(carrier)
}

/// Create a "workflow.resume" span linked to the restored parent context.
/// This span bridges the gap between suspension and resumption.
pub fn workflow_resume_span(
    workflow_id: &str,
    workflow_name: &str,
    restored_context: &opentelemetry::Context,
) -> tracing::Span {
    let span = tracing::info_span!(
        "workflow.resume",
        otel.name = %format!("workflow.resume/{workflow_name}"),
        workflow.id = %workflow_id,
        workflow.name = %workflow_name,
        resume.reason = tracing::field::Empty,
        resume.replayed_steps = tracing::field::Empty,
        otel.kind = "INTERNAL",
    );

    // Set the restored context as the parent of this span
    span.set_parent(restored_context.clone());
    span
}
```

### Recovery Path in `ferrite-core/src/worker.rs`

When the recovery manager picks up a suspended workflow, it needs to load the last journal entry's trace context and restore it:

```rust
use crate::tracing::{
    deserialize_trace_context, restore_trace_context,
    workflow_resume_span, workflow_root_span,
};

async fn resume_workflow(
    workflow_id: &str,
    workflow_name: &str,
    ctx: Ctx,
    func: WorkflowFunc,
    input: Vec<u8>,
    journal_entries: &[JournalEntry],
) -> Result<Vec<u8>> {
    // Find the most recent journal entry with trace context
    let restored_span = find_last_trace_context(journal_entries)
        .map(|carrier| {
            let parent_ctx = restore_trace_context(&carrier);
            workflow_resume_span(workflow_id, workflow_name, &parent_ctx)
        });

    // Use restored span if available, otherwise create a fresh root
    let span = restored_span
        .unwrap_or_else(|| workflow_root_span(workflow_id, workflow_name));

    // Record how many steps will be replayed
    span.record("resume.replayed_steps", journal_entries.len());
    span.record("resume.reason", "recovery");

    async move {
        func(ctx, input).await
    }
    .instrument(span)
    .await
}

/// Search journal entries in reverse order for the most recent trace context.
fn find_last_trace_context(entries: &[JournalEntry]) -> Option<TraceContextCarrier> {
    entries
        .iter()
        .rev()
        .filter_map(|e| e.trace_context.as_deref())
        .find_map(|json| deserialize_trace_context(json))
}
```

### Timer/Signal Resume Path

When a workflow resumes after `ctx.sleep()` or `ctx.signal()`, the same restoration logic applies. In the timer polling loop and signal delivery path:

```rust
/// Called when a timer fires and the workflow needs to resume.
async fn resume_after_timer(
    workflow_id: &str,
    workflow_name: &str,
    backend: &dyn Backend,
    // ...
) -> Result<()> {
    let entries = backend.load_journal(workflow_id, None).await?;

    // Restore trace context from the sleep entry itself
    let sleep_entry = entries.iter().rev().find(|e| {
        e.entry_type == JournalEntryType::Sleep && e.completed_at.is_none()
    });

    if let Some(entry) = sleep_entry {
        if let Some(ref trace_json) = entry.trace_context {
            let carrier = deserialize_trace_context(trace_json);
            if let Some(carrier) = carrier {
                let parent_ctx = restore_trace_context(&carrier);
                let span = tracing::info_span!(
                    "workflow.timer_fire",
                    otel.name = "workflow.timer_fire",
                    workflow.id = %workflow_id,
                    workflow.name = %workflow_name,
                );
                span.set_parent(parent_ctx);
                // Continue execution within this span...
            }
        }
    }

    // Proceed with workflow resumption...
    Ok(())
}
```

### Trace Lifecycle Diagram

```
Process A (initial execution):
  [workflow.execute/order_process]  ─── trace_id: abc123
    ├── [workflow.step/validate]
    ├── [workflow.step/charge_card]
    └── [workflow.step/ctx.sleep(1h)]  ─── trace_context persisted
                                            process exits

  ~~~~~~~ 1 hour gap ~~~~~~~

Process B (resumed execution):
  [workflow.resume/order_process]   ─── trace_id: abc123 (SAME!)
    ├── (replayed: validate, charge_card, sleep)
    ├── [workflow.step/send_email]
    └── [workflow.step/complete]

Jaeger/Tempo view: single trace abc123 spanning both processes
```

### `set_parent` via `tracing-opentelemetry`

The `set_parent` method is provided by the `OpenTelemetrySpanExt` trait:

```rust
use tracing_opentelemetry::OpenTelemetrySpanExt;

// This is what makes the resumed span a child of the original trace
span.set_parent(restored_otel_context);
```

This must be called immediately after span creation, before any `.enter()` or `.instrument()`.

## Design Notes

- The key insight is that OTel trace context is just two HTTP headers (`traceparent` and `tracestate`) serialized as a HashMap. By persisting these in the journal, we can restore the exact trace identity hours or days later.
- We search journal entries in reverse order because the most recent entry has the most specific trace context (it may include updated `tracestate` from intermediate spans).
- If no trace context is found in the journal (e.g., the workflow was started before OTel was configured), we fall back to creating a fresh root span. The workflow still gets observability; it just starts a new trace.
- The `workflow.resume` span is distinct from `workflow.execute` to make it clear in the trace UI that a suspension/resume boundary occurred. The gap between the last step before suspension and the resume span represents the suspension period.
- The `resume.reason` field distinguishes between recovery after crash (`"recovery"`), timer fire (`"timer"`), and signal receipt (`"signal"`).
- This approach is compatible with any W3C TraceContext-compliant backend. No Jaeger/Tempo-specific code is needed.

## Acceptance Criteria

- [ ] `deserialize_trace_context()` correctly parses JSON back into a `TraceContextCarrier`
- [ ] `restore_trace_context()` produces an `opentelemetry::Context` with the original trace ID and span ID
- [ ] `workflow_resume_span()` creates a span that is a child of the restored context
- [ ] Resumed workflows use the same `trace_id` as the original execution
- [ ] The `workflow.resume` span appears as a child of the original `workflow.execute` span in a trace viewer
- [ ] `resume.replayed_steps` records the correct number of replayed journal entries
- [ ] `resume.reason` is set correctly for recovery, timer, and signal resume paths
- [ ] When no trace context exists in journal, a fresh root span is created (no panic, no error)
- [ ] Timer resume path restores trace context from the sleep journal entry
- [ ] Signal resume path restores trace context from the signal journal entry
- [ ] Integration test: start workflow, simulate suspension, resume in new context, verify single trace_id across both spans (using in-memory OTel exporter)
- [ ] Integration test: resume workflow with no stored trace context creates a new trace
- [ ] Integration test: verify `workflow.resume` span has correct parent-child relationship
