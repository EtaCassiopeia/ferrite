# Task 16: Integration Tests and Basic Example

**Phase**: 1 - Foundation
**Depends on**: All Phase 1 tasks (01-15)
**Blocks**: Phase 2
**Estimated size**: Medium PR

---

## Objective

Write end-to-end integration tests that prove the Phase 1 deliverable works: workflows run, are journaled, survive process crashes, and replay correctly on recovery.

## What to Implement

### `examples/basic-workflow/`

A complete, runnable example:

```rust
use ferrite::prelude::*;

#[durable]
async fn greeting_workflow(ctx: &Ctx, name: String) -> Result<String> {
    let greeting = ctx.run("greet", || async move {
        Ok(format!("Hello, {name}!"))
    }).await?;

    let shouted = ctx.run("shout", || async move {
        Ok(greeting.to_uppercase())
    }).await?;

    Ok(shouted)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::init();

    let engine = Engine::builder()
        .backend(SqliteBackend::open("./example.db").await?)
        .worker_threads(2)
        .build()
        .await?;

    engine.register("greeting", greeting_workflow);
    engine.start().await?;

    let handle = engine.start_workflow("wf-1", "greeting", "World".to_string()).await?;
    let result: String = handle.result().await?;
    println!("Result: {result}");
    assert_eq!(result, "HELLO, WORLD!");

    engine.shutdown().await?;
    Ok(())
}
```

### Integration Tests

#### Test 1: Basic Workflow Execution

```rust
#[tokio::test]
async fn test_basic_workflow_runs_to_completion() {
    let dir = tempdir().unwrap();
    let engine = create_test_engine(dir.path()).await;

    engine.register("echo", |ctx: &Ctx, input: String| async move {
        let result = ctx.run("process", || async move {
            Ok(input.to_uppercase())
        }).await?;
        Ok(result)
    });
    engine.start().await.unwrap();

    let handle = engine.start_workflow("test-1", "echo", "hello".into()).await.unwrap();
    let result: String = handle.result().await.unwrap();
    assert_eq!(result, "HELLO");
}
```

#### Test 2: Multi-Step Workflow

```rust
#[tokio::test]
async fn test_multi_step_workflow() {
    // Workflow with 3 sequential steps
    // Verify all steps execute and results chain correctly
}
```

#### Test 3: Crash Recovery and Replay

```rust
#[tokio::test]
async fn test_crash_recovery_replays_completed_steps() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("test.db");

    // Track execution counts
    let execution_counter = Arc::new(AtomicU32::new(0));
    let counter = execution_counter.clone();

    // Phase 1: Start workflow, complete 2 steps, then "crash" (drop engine)
    {
        let engine = create_test_engine_at(&db_path).await;
        engine.register("counting", move |ctx: &Ctx, _: ()| {
            let counter = counter.clone();
            async move {
                ctx.run("step_1", || async {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(1)
                }).await?;
                ctx.run("step_2", || async {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(2)
                }).await?;
                ctx.run("step_3", || async {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(3)
                }).await?;
                Ok(())
            }
        });
        engine.start().await.unwrap();

        let handle = engine.start_workflow("test-1", "counting", ()).await.unwrap();
        // Wait for completion
        handle.result().await.unwrap();
        // All 3 steps executed
        assert_eq!(execution_counter.load(Ordering::SeqCst), 3);
    }
    // Engine dropped -- simulates crash

    // Phase 2: Reset counter, restart engine
    // Since workflow completed, no recovery needed
    // But if we had crashed mid-workflow, steps 1 and 2 would replay from journal
    execution_counter.store(0, Ordering::SeqCst);

    // Test actual crash recovery by manually setting status to RUNNING
    {
        // Directly manipulate DB to simulate crash
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE workflows SET status = 'RUNNING', locked_by = NULL WHERE id = 'test-1'",
            [],
        ).unwrap();
        // Delete step_3 from journal (simulate crash before step 3 completed)
        conn.execute(
            "DELETE FROM journal WHERE workflow_id = 'test-1' AND seq = 2",
            [],
        ).unwrap();
    }

    let counter = execution_counter.clone();
    {
        let engine = create_test_engine_at(&db_path).await;
        engine.register("counting", move |ctx: &Ctx, _: ()| {
            let counter = counter.clone();
            async move {
                ctx.run("step_1", || async {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(1)
                }).await?;
                ctx.run("step_2", || async {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(2)
                }).await?;
                ctx.run("step_3", || async {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(3)
                }).await?;
                Ok(())
            }
        });
        engine.start().await.unwrap(); // Recovery runs here

        // Wait for recovery to complete
        tokio::time::sleep(Duration::from_secs(2)).await;

        // Steps 1 and 2 were replayed (counter NOT incremented)
        // Step 3 was re-executed (counter incremented by 1)
        assert_eq!(execution_counter.load(Ordering::SeqCst), 1);
    }
}
```

#### Test 4: Concurrent Workflows

```rust
#[tokio::test]
async fn test_concurrent_workflows() {
    // Start 10 workflows simultaneously
    // All should complete independently
}
```

#### Test 5: Duplicate Workflow ID

```rust
#[tokio::test]
async fn test_duplicate_workflow_id_rejected() {
    // Start workflow "wf-1"
    // Try to start another "wf-1" while first is running
    // Should get WorkflowAlreadyExists error
}
```

#### Test 6: Unknown Workflow Type

```rust
#[tokio::test]
async fn test_unknown_workflow_type_rejected() {
    // Try to start a workflow with an unregistered name
    // Should get UnknownWorkflowType error
}
```

#### Test 7: Non-Determinism Detection

```rust
#[tokio::test]
async fn test_non_determinism_detected() {
    // Run workflow v1 (step_a then step_b)
    // Simulate crash
    // Register v2 (step_b then step_a)
    // Recovery should detect non-determinism error
}
```

### Test Utilities

Create helper functions:

```rust
async fn create_test_engine(path: &Path) -> Engine {
    let backend = SqliteBackend::open(path.join("test.db")).await.unwrap();
    Engine::builder()
        .backend(backend)
        .worker_threads(2)
        .build()
        .await
        .unwrap()
}
```

## Acceptance Criteria

- [ ] Basic workflow example compiles and runs
- [ ] All 7 integration tests pass
- [ ] Crash recovery is verified (replayed steps are not re-executed)
- [ ] Non-determinism detection works
- [ ] Concurrent workflows work correctly
- [ ] Error cases (duplicate ID, unknown type) are handled
- [ ] Tests use tempdir for isolation
- [ ] CI-compatible (no hardcoded paths)
