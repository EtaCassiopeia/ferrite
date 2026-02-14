# Task 43: Structured Logging with Workflow Context

**Phase**: 4 - Observability & Query Layer
**Depends on**: Phase 2 complete (specifically 09 Ctx type, 10 Worker model)
**Blocks**: None
**Estimated size**: Small-Medium PR

---

## Objective

Ensure every log line emitted during workflow execution includes structured workflow context (workflow ID, workflow name, step sequence, step name, step type) via `tracing` span fields. This enables operators to filter, search, and correlate logs from specific workflows or steps without manual log decoration.

## What to Implement

### Span Hierarchy

Define a consistent span hierarchy that carries context through all workflow operations:

```
workflow.execute                        (root for fresh execution)
  workflow.name = "order_process"
  workflow.id = "wf-abc123"
  workflow.run_id = "run-001"
  │
  ├── workflow.replay                   (entered during replay phase)
  │     replay.steps = 5
  │     │
  │     ├── workflow.step               (per replayed step)
  │     │     step.seq = 0
  │     │     step.name = "validate"
  │     │     step.type = "run"
  │     │     step.replay = true
  │     │
  │     └── workflow.step
  │           step.seq = 1
  │           ...
  │
  ├── workflow.step                     (live execution)
  │     step.seq = 5
  │     step.name = "charge_card"
  │     step.type = "run"
  │     step.replay = false
  │
  ├── workflow.sleep
  │     step.seq = 6
  │     step.name = "wait_confirmation"
  │     step.type = "sleep"
  │     sleep.duration_ms = 3600000
  │
  └── workflow.signal
        step.seq = 7
        step.name = "approval"
        step.type = "signal_wait"
        signal.name = "manager_approval"
```

### Span Definitions in `ferrite-core/src/tracing.rs`

Add structured span constructors (extending the spans from task 40):

```rust
/// Span for the replay phase of workflow execution.
pub fn replay_span(workflow_id: &str, total_entries: usize) -> tracing::Span {
    tracing::info_span!(
        "workflow.replay",
        workflow.id = %workflow_id,
        replay.steps = total_entries,
    )
}

/// Span for a sleep/timer step.
pub fn sleep_span(
    workflow_id: &str,
    step_name: &str,
    seq: u64,
    duration_ms: u64,
    is_replay: bool,
) -> tracing::Span {
    tracing::info_span!(
        "workflow.sleep",
        workflow.id = %workflow_id,
        step.seq = seq,
        step.name = %step_name,
        step.type = "sleep",
        step.replay = is_replay,
        sleep.duration_ms = duration_ms,
    )
}

/// Span for a signal wait step.
pub fn signal_span(
    workflow_id: &str,
    step_name: &str,
    seq: u64,
    signal_name: &str,
    is_replay: bool,
) -> tracing::Span {
    tracing::info_span!(
        "workflow.signal",
        workflow.id = %workflow_id,
        step.seq = seq,
        step.name = %step_name,
        step.type = "signal_wait",
        step.replay = is_replay,
        signal.name = %signal_name,
    )
}
```

### Instrumentation in `ferrite-core/src/ctx.rs`

Every `ctx.*` method must enter the appropriate span:

```rust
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
        let is_replay = decision.is_cached();

        let span = step_span(&self.workflow_id, name, seq, is_replay);

        async {
            tracing::debug!("step starting");

            match decision {
                ReplayDecision::Cached(result) => {
                    tracing::debug!("step replayed from journal");
                    result
                }
                ReplayDecision::FirstExecution { seq } | ReplayDecision::ReExecute { seq } => {
                    tracing::debug!("step executing live");
                    let result = f().await;
                    match &result {
                        Ok(_) => tracing::debug!("step completed successfully"),
                        Err(e) => tracing::warn!(error = %e, "step failed"),
                    }
                    result
                }
            }
        }
        .instrument(span)
        .await
    }
}
```

### Instrumentation in `ferrite-core/src/worker.rs`

```rust
async fn execute_workflow(
    workflow_id: &str,
    workflow_name: &str,
    run_id: &str,
    ctx: Ctx,
    func: WorkflowFunc,
    input: Vec<u8>,
    journal_len: usize,
) -> Result<Vec<u8>> {
    let root_span = workflow_root_span(workflow_id, workflow_name);

    async {
        tracing::info!(
            input_size = input.len(),
            journal_entries = journal_len,
            "workflow execution starting"
        );

        // If there are journal entries, we're resuming
        if journal_len > 0 {
            let replay_span = replay_span(workflow_id, journal_len);
            // The replay phase is tracked; individual replayed steps
            // create their own child spans within this
            tracing::info!(
                parent: &replay_span,
                "replaying {} journal entries",
                journal_len,
            );
        }

        let result = func(ctx, input).await;

        match &result {
            Ok(_) => tracing::info!("workflow completed successfully"),
            Err(e) => tracing::error!(error = %e, "workflow failed"),
        }

        result
    }
    .instrument(root_span)
    .await
}
```

### Example Log Output

With `tracing-subscriber` configured with JSON format:

```json
{
  "timestamp": "2025-06-15T10:30:45.123Z",
  "level": "DEBUG",
  "message": "step executing live",
  "span": {
    "name": "workflow.step",
    "step.seq": 3,
    "step.name": "charge_card",
    "step.type": "run",
    "step.replay": false
  },
  "spans": [
    {
      "name": "workflow.execute",
      "workflow.id": "wf-abc123",
      "workflow.name": "order_process",
      "workflow.run_id": "run-001"
    },
    {
      "name": "workflow.step",
      "step.seq": 3,
      "step.name": "charge_card"
    }
  ]
}
```

With plain-text format (grep-friendly):

```
2025-06-15T10:30:45.123Z DEBUG workflow.execute{workflow.id=wf-abc123 workflow.name=order_process}:workflow.step{step.seq=3 step.name=charge_card step.type=run step.replay=false}: step executing live
```

### Grep-Friendly Conventions

All log messages follow a consistent pattern for grep-ability:

```
"workflow execution starting"      -- always at workflow start
"replaying N journal entries"      -- always when replay begins
"step starting"                    -- always at step entry
"step replayed from journal"       -- always for replayed steps
"step executing live"              -- always for live steps
"step completed successfully"      -- always on step success
"step failed"                      -- always on step failure
"workflow completed successfully"  -- always on workflow success
"workflow failed"                  -- always on workflow failure
```

This allows operators to grep for specific patterns:

```bash
# All live step executions for a specific workflow
grep 'workflow.id=wf-abc123' app.log | grep 'step executing live'

# All failures across all workflows
grep 'step failed\|workflow failed' app.log

# All replay summaries
grep 'replaying.*journal entries' app.log
```

## Design Notes

- All context is propagated via `tracing` spans, not manual log decoration. This means any `tracing::info!()` call inside a spanned future automatically inherits all parent span fields. Library users get context for free in their own log statements within `ctx.run()` closures.
- The span hierarchy is designed to be flat enough to be readable in text logs but deep enough to be useful in structured log aggregators (Elasticsearch, Loki, Datadog).
- `step.type` distinguishes between `"run"`, `"sleep"`, `"signal_wait"`, `"child_workflow"`, and `"side_effect"`. This is separate from `step.name` (which is user-provided and may not be unique).
- `step.replay = true/false` is critical for filtering. Operators investigating a production issue should filter to `step.replay = false` to see only live executions.
- We do not add a `tracing-subscriber` configuration to ferrite itself. Users configure their own subscriber (JSON, plain text, OTLP, etc.). Ferrite only emits spans and events; it does not prescribe how they are consumed.

## Acceptance Criteria

- [ ] Every `ctx.run()` call emits a `workflow.step` span with `step.seq`, `step.name`, `step.type`, `step.replay`
- [ ] Every `ctx.sleep()` call emits a `workflow.sleep` span with `sleep.duration_ms`
- [ ] Every `ctx.signal()` call emits a `workflow.signal` span with `signal.name`
- [ ] Workflow execution is wrapped in a `workflow.execute` root span with `workflow.id`, `workflow.name`
- [ ] Replay phase is wrapped in a `workflow.replay` span with `replay.steps`
- [ ] All span fields are present in both structured (JSON) and plain-text log output
- [ ] Log messages follow the documented grep-friendly naming conventions
- [ ] Spans are properly nested: `workflow.execute > workflow.step`, `workflow.execute > workflow.replay > workflow.step`
- [ ] User code inside `ctx.run()` closures automatically inherits workflow context in their log statements
- [ ] No log lines from workflow execution are missing `workflow.id` context
- [ ] Unit test: verify span fields are set correctly using `tracing-test` or `tracing-subscriber` test layer
- [ ] Integration test: run workflow with 3 steps, capture logs, verify all expected span fields are present
