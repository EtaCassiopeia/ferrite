# Phase 2: Durability Features

**Goal**: Full durability primitive set -- timers, signals, child workflows, versioning, cancellation, and all supporting systems needed for production durable workflows.

**Duration estimate**: Weeks 5-9

**Depends on**: Phase 1 (Foundation) complete

**Deliverable**: A fully-featured durable execution engine where workflows can sleep for hours/days, wait for external signals, spawn child workflows, handle cancellation, retry with backoff, and evolve safely with version markers. Two complete example applications (saga pattern, human-in-the-loop) demonstrate all features working together.

---

## Tasks (in order)

| # | Task | Depends On | Key Files |
|---|------|-----------|-----------|
| 17 | [Timer system: ctx.sleep() and timer table](./17-timer-system.md) | Phase 1 | `ferrite-core/src/ctx.rs`, `ferrite-sqlite/src/backend.rs` |
| 18 | [Timer polling loop and resume path](./18-timer-polling.md) | 17 | `ferrite-core/src/timer.rs`, `ferrite-core/src/engine.rs` |
| 19 | [Signal system: ctx.signal() and inbox](./19-signal-system.md) | Phase 1 | `ferrite-core/src/ctx.rs`, `ferrite-sqlite/src/backend.rs` |
| 20 | [External signal delivery](./20-external-signals.md) | 19 | `ferrite-core/src/engine.rs` |
| 21 | [Deterministic values (ctx.now, ctx.random, ctx.uuid)](./21-deterministic-values.md) | Phase 1 | `ferrite-core/src/ctx.rs` |
| 22 | [Non-determinism detection](./22-nondeterminism-detection.md) | Phase 1 | `ferrite-core/src/journal.rs`, `ferrite-core/src/ctx.rs` |
| 23 | [Child workflows: ctx.child()](./23-child-workflows.md) | 19, 20 | `ferrite-core/src/ctx.rs`, `ferrite-core/src/engine.rs` |
| 24 | [Child workflow failure and cancellation propagation](./24-child-failure-cancellation.md) | 23 | `ferrite-core/src/engine.rs` |
| 25 | [Continue-as-new](./25-continue-as-new.md) | 17, 18, 19, 20 | `ferrite-core/src/ctx.rs`, `ferrite-core/src/engine.rs` |
| 26 | [Version markers](./26-version-markers.md) | Phase 1 | `ferrite-core/src/ctx.rs` |
| 27 | [Retry policies with exponential backoff](./27-retry-policies.md) | Phase 1 | `ferrite-core/src/ctx.rs`, `ferrite-core/src/retry.rs` |
| 28 | [Panic handling in steps](./28-panic-handling.md) | Phase 1 | `ferrite-core/src/ctx.rs` |
| 29 | [Cancellation system](./29-cancellation.md) | 23, 24 | `ferrite-core/src/engine.rs`, `ferrite-core/src/ctx.rs` |
| 30 | [Snapshots and journal compaction](./30-snapshots.md) | 25 | `ferrite-core/src/ctx.rs`, `ferrite-sqlite/src/backend.rs` |
| 31 | [Saga pattern example](./31-saga-example.md) | 17-20, 26-29 | `examples/saga-pattern/` |
| 32 | [Human-in-the-loop example](./32-human-in-the-loop-example.md) | 17-20, 26-29 | `examples/human-in-the-loop/` |

---

## Dependency Graph

```
Phase 1 (complete)
  │
  ├─ 17 → 18 (timers: creation → polling + resume)
  │
  ├─ 19 → 20 (signals: ctx.signal() → engine.signal())
  │
  ├─ 21 (deterministic values, independent)
  │
  ├─ 22 (non-determinism detection, independent)
  │
  ├─ 19, 20 → 23 → 24 (child workflows → failure/cancellation)
  │
  ├─ 17, 18, 19, 20 → 25 (continue-as-new)
  │
  ├─ 26 (version markers, independent)
  │
  ├─ 27 (retry policies, independent)
  │
  ├─ 28 (panic handling, independent)
  │
  ├─ 23, 24 → 29 (cancellation system)
  │
  ├─ 25 → 30 (snapshots, after continue-as-new)
  │
  └─ 17-20, 26-29 → 31, 32 (examples)
```

---

## Exit Criteria

After completing Phase 2, the following must work:

### Durable Timers
```rust
#[durable]
async fn delayed_workflow(ctx: &Ctx, input: String) -> Result<String> {
    let step1 = ctx.run("prepare", || async { Ok("prepared".to_string()) }).await?;
    ctx.sleep(Duration::from_secs(3600)).await?;  // 1 hour, survives restarts
    let step2 = ctx.run("finalize", || async { Ok(format!("{} done", step1)) }).await?;
    Ok(step2)
}
```
- Workflow suspends after sleep, holds no async task.
- Timer poller fires the timer after 1 hour.
- Workflow replays completed steps and continues past sleep.

### External Signals (Human-in-the-Loop)
```rust
#[durable]
async fn approval_workflow(ctx: &Ctx, request: Request) -> Result<Response> {
    let prepared = ctx.run("prepare", || async { Ok(prepare(&request)) }).await?;
    let approved: bool = ctx.signal("approval").await?;
    if approved {
        ctx.run("execute", || async { execute(&prepared).await }).await
    } else {
        Err(DurableError::custom("Rejected by approver"))
    }
}

// From outside:
engine.signal("wf-123", "approval", true).await?;
```

### Child Workflows
```rust
#[durable]
async fn parent(ctx: &Ctx, input: Input) -> Result<Output> {
    let child_result = ctx.child("sub-task", sub_workflow).await?;
    ctx.run("combine", || async { combine(input, child_result) }).await
}
```
- Child has independent journal.
- Parent suspends until child completes.
- Child failure propagates to parent.
- Cancelling parent cancels children recursively.

### Version Markers
```rust
let v = ctx.version("add_validation", 1, 2);
if v >= 2 {
    ctx.run("validate", || validate()).await?;
}
```
- Old workflows skip new steps.
- New workflows execute new steps.

### Continue-as-New
```rust
ctx.continue_as_new(updated_state).await
```
- Journal, timers, and inbox are reset.
- Workflow restarts immediately with same ID and new input.

### Retry Policies
```rust
ctx.run_with_retry("api_call", RetryPolicy::exponential(3, Duration::from_secs(1)), || async {
    api.call().await
}).await?;
```

### Cancellation
```rust
engine.cancel("wf-123").await?;
// Running workflows receive CancellationToken signal
// Suspended workflows receive cancellation inbox event
// Children are cancelled recursively
```

### Examples
- `examples/saga-pattern/` -- booking saga with car/hotel/flight + compensation
- `examples/human-in-the-loop/` -- workflow that pauses for human approval
