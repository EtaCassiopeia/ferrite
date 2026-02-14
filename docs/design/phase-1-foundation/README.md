# Phase 1: Foundation

**Goal**: Minimal viable engine that can run, journal, and replay workflows surviving process crashes.

**Duration estimate**: Weeks 1-4

**Deliverable**: A working library where `#[durable]` functions survive process crashes. Users can `ctx.run()` to journal side effects, and the engine replays completed steps from the journal on recovery.

---

## Tasks (in order)

| # | Task | Depends On | Key Files |
|---|------|-----------|-----------|
| 01 | [Workspace and crate skeleton](./01-workspace-setup.md) | -- | `Cargo.toml`, all crate stubs |
| 02 | [Core types and error definitions](./02-core-types.md) | 01 | `ferrite-core/src/types.rs`, `error.rs` |
| 03 | [Serialization pipeline](./03-serialization.md) | 02 | `ferrite-core/src/serde.rs` |
| 04 | [Backend trait definition](./04-backend-trait.md) | 02, 03 | `ferrite-core/src/backend.rs` |
| 05 | [SQLite backend: schema and migrations](./05-sqlite-schema.md) | 04 | `ferrite-sqlite/src/schema.rs` |
| 06 | [SQLite backend: connection pool](./06-sqlite-pool.md) | 05 | `ferrite-sqlite/src/pool.rs` |
| 07 | [SQLite backend: trait implementation](./07-sqlite-backend.md) | 04, 05, 06 | `ferrite-sqlite/src/backend.rs` |
| 08 | [Journal engine](./08-journal-engine.md) | 04 | `ferrite-core/src/journal.rs` |
| 09 | [Ctx type and ctx.run()](./09-ctx-type.md) | 08 | `ferrite-core/src/ctx.rs` |
| 10 | [Worker model](./10-worker-model.md) | 09 | `ferrite-core/src/worker.rs` |
| 11 | [Engine builder and lifecycle](./11-engine-lifecycle.md) | 10 | `ferrite-core/src/engine.rs` |
| 12 | [WorkflowHandle and workflow management](./12-workflow-handle.md) | 11 | `ferrite-core/src/engine.rs` |
| 13 | [Recovery manager](./13-recovery-manager.md) | 11 | `ferrite-core/src/worker.rs` |
| 14 | [Locking and concurrency](./14-locking.md) | 07, 13 | `ferrite-core/src/worker.rs`, `ferrite-sqlite/src/backend.rs` |
| 15 | [#[durable] proc macro](./15-durable-macro.md) | 09, 11 | `ferrite-macros/src/lib.rs` |
| 16 | [Integration tests and basic example](./16-integration-tests.md) | All above | `examples/basic-workflow/`, tests |

---

## Exit Criteria

After completing Phase 1, the following must work:

```rust
use ferrite::prelude::*;

#[durable]
async fn my_workflow(ctx: &Ctx, input: String) -> Result<String> {
    let step1 = ctx.run("step_1", || async { Ok(input.to_uppercase()) }).await?;
    let step2 = ctx.run("step_2", || async {
        Ok(format!("Processed: {}", step1))
    }).await?;
    Ok(step2)
}

#[tokio::main]
async fn main() -> Result<()> {
    let engine = Engine::builder()
        .backend(SqliteBackend::open("./ferrite.db").await?)
        .build()
        .await?;

    engine.register("my_workflow", my_workflow);
    engine.start().await?;

    let handle = engine.start_workflow("wf-1", "my_workflow", "hello".into()).await?;
    let result: String = handle.result().await?;
    assert_eq!(result, "Processed: HELLO");

    engine.shutdown().await?;
    Ok(())
}
```

Additionally:
- If the process crashes after step_1 completes, on restart step_1 is replayed (not re-executed) and step_2 executes live.
- Multiple concurrent workflows execute on the worker pool.
- The recovery manager picks up incomplete workflows on startup.
