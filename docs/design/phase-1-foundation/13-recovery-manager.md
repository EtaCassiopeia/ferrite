# Task 13: Recovery Manager

**Phase**: 1 - Foundation
**Depends on**: 11 (Engine lifecycle)
**Blocks**: 14 (Locking)
**Estimated size**: Medium PR

---

## Objective

Implement the recovery manager that scans for incomplete workflows on engine startup and re-submits them to the worker pool for replay and resumption.

## What to Implement

### Recovery Algorithm

On `engine.start()`, after the worker pool is created:

```
recovery_manager.run():
  │
  ├─ 1. Find incomplete workflows
  │     SELECT * FROM workflows
  │     WHERE status IN ('PENDING', 'RUNNING', 'SUSPENDED')
  │       AND (locked_by IS NULL OR lock_expires_at < now)
  │     ORDER BY created_at ASC
  │     LIMIT recovery_batch_size
  │
  ├─ 2. For each workflow:
  │     ├─ Acquire lock (try_lock)
  │     ├─ Submit to worker pool
  │     │   The worker will:
  │     │   - Load journal
  │     │   - Re-execute workflow function
  │     │   - Replay completed steps (from journal)
  │     │   - Execute live from the first incomplete step
  │     └─ (No result_tx -- recovery workflows have no waiting caller)
  │
  ├─ 3. If there are more workflows beyond the batch:
  │     Schedule another recovery batch after 100ms delay
  │     (prevents overwhelming the worker pool on startup)
  │
  └─ 4. Log: "Recovered N workflows in Xms"
```

### `ferrite-core/src/recovery.rs`

```rust
pub struct RecoveryManager {
    backend: Arc<dyn Backend>,
    batch_size: usize,
}

impl RecoveryManager {
    pub fn new(backend: Arc<dyn Backend>, batch_size: usize) -> Self {
        Self { backend, batch_size }
    }

    /// Run recovery, submitting incomplete workflows to the worker pool.
    pub async fn run(&self, pool: &WorkerPool) -> Result<usize> {
        let mut total_recovered = 0;

        loop {
            let workflows = self.backend.find_incomplete_workflows(self.batch_size).await?;

            if workflows.is_empty() {
                break;
            }

            let batch_count = workflows.len();
            let has_more = batch_count >= self.batch_size;

            for workflow in workflows {
                // Try to acquire lock
                let locked = self.backend.try_lock(
                    &workflow.id,
                    &format!("recovery-{}", Uuid::new_v4()),
                    30_000, // 30s TTL
                ).await?;

                if !locked {
                    // Another worker already has it
                    continue;
                }

                // Deserialize input
                let input = match &workflow.input {
                    Some(bytes) => serde_json::from_slice(bytes)
                        .unwrap_or(serde_json::Value::Null),
                    None => serde_json::Value::Null,
                };

                // Submit to worker pool (no result_tx)
                let submission = WorkflowSubmission {
                    workflow_id: workflow.id.clone(),
                    workflow_name: workflow.name.clone(),
                    input,
                    result_tx: None,
                };

                pool.submit(submission).await?;
                total_recovered += 1;

                tracing::info!(
                    workflow_id = %workflow.id,
                    workflow_name = %workflow.name,
                    status = %workflow.status,
                    "recovering workflow"
                );
            }

            if has_more {
                // More to recover -- yield briefly to avoid overwhelming
                tokio::time::sleep(Duration::from_millis(100)).await;
            } else {
                break;
            }
        }

        if total_recovered > 0 {
            tracing::info!(count = total_recovered, "recovery complete");
        }

        Ok(total_recovered)
    }
}
```

### Integration with Engine

Update `engine.start()` to call recovery:

```rust
// In engine.start():
let recovery = RecoveryManager::new(self.backend.clone(), self.config.recovery_batch_size);
let recovered = recovery.run(self.worker_pool.as_ref().unwrap()).await?;
tracing::info!(recovered, "startup recovery complete");
```

### Key Design Decisions

1. **Recovery workflows have no result_tx**: No one is waiting for them. They just run to completion. Future callers can use `engine.status()` to check.

2. **Batch processing**: Recovering 10,000 workflows at once would overwhelm the worker pool's channel. Batching with delays prevents this.

3. **Lock-before-submit**: We lock the workflow before submitting to prevent another recovery pass (or another engine instance) from picking it up.

4. **SUSPENDED workflows**: In Phase 2, the recovery manager checks if the suspend condition is met (timer fired, signal arrived). For now, SUSPENDED workflows are re-submitted -- the worker will re-suspend if the condition isn't met.

5. **Input deserialization**: The input was serialized as MessagePack in the database. For recovery, we need to deserialize it back to `serde_json::Value` since the factory function expects JSON input.

## Acceptance Criteria

- [ ] Recovery finds all PENDING, RUNNING, SUSPENDED workflows without active locks
- [ ] Recovery acquires locks before submitting
- [ ] Recovery skips workflows locked by others
- [ ] Recovery processes in batches with delays between batches
- [ ] Recovery logs the number of recovered workflows
- [ ] `engine.start()` runs recovery as part of startup
- [ ] Test: create a workflow with status=RUNNING, start engine, verify it's recovered
- [ ] Test: create a workflow with an expired lock, verify recovery picks it up
- [ ] Test: create a workflow with an active lock, verify recovery skips it
- [ ] Test: large number of workflows (>batch_size) recovered in batches
