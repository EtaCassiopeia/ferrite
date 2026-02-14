# Task 29: Cancellation System

**Phase**: 2 - Durability Features
**Depends on**: 23 (Child workflows), 24 (Child failure/cancellation propagation)
**Blocks**: 31 (Saga example), 32 (Human-in-the-loop example)
**Estimated size**: Large PR

---

## Objective

Implement the full workflow cancellation system. When `engine.cancel()` is called, the engine transitions the workflow to `CANCELLING` status and uses different strategies depending on the workflow's current state: a `CancellationToken` for RUNNING workflows and an inbox cancellation event for SUSPENDED workflows. Cancellation propagates to active children recursively. Cleanup marks the workflow as CANCELLED, releases locks, and fires pending timers.

## What to Implement

### 1. Cancellation Flow Overview

```
engine.cancel("order-123"):
  |
  +-- 1. Record cancellation intent
  |     UPDATE workflows SET status = 'CANCELLING' WHERE id = "order-123"
  |
  +-- 2. Determine current state
  |     SELECT status FROM workflows WHERE id = "order-123"
  |     |
  |     +-- Status = SUSPENDED:
  |     |   The workflow is waiting on a timer or signal.
  |     |   |
  |     |   +-- Insert a cancellation event into inbox
  |     |   |   INSERT INTO inbox (workflow_id, event_type, payload)
  |     |   |   VALUES ("order-123", "cancellation", NULL)
  |     |   |
  |     |   +-- Submit for resume
  |     |       resume_tx.send("order-123")
  |     |       The workflow will replay, reach the suspension point, and
  |     |       find the cancellation event alongside (or instead of) the
  |     |       expected signal/timer. Cancellation is raised.
  |     |
  |     +-- Status = RUNNING:
  |     |   The workflow is actively executing on a worker.
  |     |   |
  |     |   +-- Signal the CancellationToken
  |     |       The in-memory CancellationToken is cancelled.
  |     |       The worker detects this via tokio::select!
  |     |
  |     +-- Status = PENDING:
  |     |   The workflow hasn't started yet.
  |     |   |
  |     |   +-- Update directly to CANCELLED
  |     |       UPDATE workflows SET status = 'CANCELLED',
  |     |                            completed_at = now()
  |     |
  |     +-- Status = COMPLETED / FAILED / CANCELLED:
  |         Already terminal. Log warning, no action.
  |
  +-- 3. Cancel active children (recursive)
  |     SELECT id FROM workflows
  |     WHERE parent_id = "order-123"
  |       AND status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')
  |     For each: engine.cancel(child_id) -- recursive
  |
  +-- 4. Return Ok(())
```

### 2. `engine.cancel()` Implementation

```rust
impl Engine {
    /// Cancel a running workflow. If the workflow has children, they are
    /// cancelled recursively.
    pub async fn cancel(&self, workflow_id: &str) -> Result<()> {
        let workflow = self.backend.load_workflow(workflow_id).await?
            .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;

        match workflow.status.as_str() {
            "COMPLETED" | "FAILED" | "CANCELLED" => {
                tracing::warn!(
                    workflow_id = %workflow_id,
                    status = %workflow.status,
                    "cannot cancel terminal workflow"
                );
                return Ok(());
            }
            "PENDING" => {
                // Not yet started -- cancel directly
                self.backend.update_workflow(workflow_id, WorkflowUpdate {
                    status: Some(WorkflowStatus::Cancelled),
                    completed_at: Some(now_millis()),
                    locked_by: Some(None),
                    ..Default::default()
                }).await?;
                tracing::info!(workflow_id = %workflow_id, "cancelled pending workflow");
            }
            "SUSPENDED" => {
                // Set to CANCELLING
                self.backend.update_workflow(workflow_id, WorkflowUpdate {
                    status: Some(WorkflowStatus::Cancelling),
                    ..Default::default()
                }).await?;

                // Insert cancellation event into inbox
                self.backend.send_signal(
                    workflow_id,
                    "cancellation",
                    "",
                    &[],
                ).await?;

                // Submit for resume
                if let Some(ref resume_tx) = self.resume_tx {
                    let _ = resume_tx.send(workflow_id.to_string()).await;
                }
                tracing::info!(
                    workflow_id = %workflow_id,
                    "cancellation event sent to suspended workflow"
                );
            }
            "RUNNING" | "CANCELLING" => {
                // Set to CANCELLING (if not already)
                self.backend.update_workflow(workflow_id, WorkflowUpdate {
                    status: Some(WorkflowStatus::Cancelling),
                    ..Default::default()
                }).await?;

                // Signal the in-memory CancellationToken
                if let Some(token) = self.cancellation_tokens.get(workflow_id) {
                    token.cancel();
                    tracing::info!(
                        workflow_id = %workflow_id,
                        "cancellation token signalled for running workflow"
                    );
                }
            }
            _ => {
                tracing::warn!(
                    workflow_id = %workflow_id,
                    status = %workflow.status,
                    "unexpected status during cancellation"
                );
            }
        }

        // Cancel active children recursively
        let children = self.backend.find_active_children(workflow_id).await?;
        for child in children {
            tracing::info!(
                parent_id = %workflow_id,
                child_id = %child.id,
                "cancelling child workflow"
            );
            // Recursive cancellation
            Box::pin(self.cancel(&child.id)).await?;
        }

        Ok(())
    }
}
```

### 3. CancellationToken Integration in Worker

The worker uses `tokio::select!` to detect cancellation while executing the workflow:

```rust
// Worker execution:
async fn execute_workflow(
    workflow_fn: WorkflowFn,
    ctx: &Ctx,
    input: serde_json::Value,
    cancellation_token: &CancellationToken,
) -> Result<serde_json::Value> {
    tokio::select! {
        result = workflow_fn(ctx, input) => {
            // Workflow completed normally (or with error)
            result
        }
        _ = cancellation_token.cancelled() => {
            // Cancellation was requested
            tracing::info!(
                workflow_id = %ctx.workflow_id(),
                "workflow cancelled via token"
            );
            Err(DurableError::Cancelled)
        }
    }
}
```

### 4. CancellationToken Registry

The engine must track CancellationTokens for all RUNNING workflows:

```rust
pub struct Engine {
    // ... existing fields ...

    /// Maps workflow_id -> CancellationToken for RUNNING workflows.
    /// When a workflow starts executing, a token is created.
    /// When it completes or suspends, the token is removed.
    cancellation_tokens: Arc<DashMap<String, CancellationToken>>,
}

// When worker starts executing a workflow:
let token = CancellationToken::new();
engine.cancellation_tokens.insert(workflow_id.clone(), token.clone());
// Pass token.child_token() to the Ctx

// When worker finishes executing:
engine.cancellation_tokens.remove(&workflow_id);
```

### 5. Cancellation During Suspension (Signal/Timer Wait)

When a SUSPENDED workflow is resumed due to cancellation, the ctx methods must check for cancellation:

```rust
// In ctx.signal() and ctx.sleep(), after checking inbox/timer:
// Also check for cancellation event
let cancellation = self.backend.consume_signal(
    &self.workflow_id,
    "cancellation",
    "",
).await?;

if cancellation.is_some() {
    // Cancellation event found -- cancel the workflow
    self.backend.update_workflow(
        &self.workflow_id,
        WorkflowUpdate {
            status: Some(WorkflowStatus::Cancelled),
            completed_at: Some(now_millis()),
            locked_by: Some(None),
            ..Default::default()
        },
    ).await?;
    return Err(DurableError::Cancelled);
}
```

### 6. Cancellation Cleanup

When a workflow is cancelled (via any path), the following cleanup occurs:

```rust
async fn cleanup_cancelled_workflow(
    backend: &Arc<dyn Backend>,
    workflow_id: &str,
) -> Result<()> {
    // 1. Mark as CANCELLED
    backend.update_workflow(workflow_id, WorkflowUpdate {
        status: Some(WorkflowStatus::Cancelled),
        completed_at: Some(now_millis()),
        locked_by: Some(None),
        ..Default::default()
    }).await?;

    // 2. Mark pending timers as fired (cleanup)
    // This prevents the timer poller from trying to resume a cancelled workflow
    backend.cancel_timers_for_workflow(workflow_id).await?;

    tracing::info!(workflow_id = %workflow_id, "workflow cancelled, cleanup complete");
    Ok(())
}
```

Add backend method:

```rust
/// Mark all unfired timers for a workflow as fired (cleanup on cancellation).
fn cancel_timers_for_workflow<'a>(
    &'a self,
    workflow_id: &'a str,
) -> BoxFuture<'a, Result<()>>;
```

SQLite implementation:

```sql
UPDATE timers SET fired = 1
WHERE workflow_id = ?1 AND fired = 0
```

### 7. DurableError::Cancelled Variant

```rust
pub enum DurableError {
    // ... existing variants ...

    /// The workflow was cancelled by an external request.
    #[error("workflow cancelled")]
    Cancelled,

    /// A child workflow was cancelled.
    #[error("child workflow '{child_id}' was cancelled")]
    ChildCancelled { child_id: String },
}
```

### 8. Cancellation Data Flow

```
Scenario A: Cancel a RUNNING workflow
  engine.cancel("wf-1")
    |
    +-- Set status = CANCELLING
    +-- Find CancellationToken for "wf-1" in registry
    +-- token.cancel()
        |
        Worker (executing "wf-1"):
        tokio::select! {
            result = workflow_fn() => ...
            _ = token.cancelled() => {
                // This branch fires
                Record Cancelled in journal (optional)
                Return Err(Cancelled)
            }
        }
        |
        +-- Worker handles Err(Cancelled):
            UPDATE workflows SET status='CANCELLED', completed_at=now()
            Cancel pending timers
            Remove CancellationToken from registry

Scenario B: Cancel a SUSPENDED workflow
  engine.cancel("wf-2")
    |
    +-- Set status = CANCELLING
    +-- INSERT INTO inbox: cancellation event
    +-- resume_tx.send("wf-2")
        |
        Resume Handler:
        +-- Acquire lock on "wf-2"
        +-- Set status = RUNNING
        +-- Submit to worker
            |
            Worker:
            +-- Load journal
            +-- Re-execute workflow
            +-- Replay completed steps
            +-- Reach suspension point (ctx.sleep / ctx.signal)
            +-- Check inbox: finds cancellation event
            +-- Return Err(Cancelled)
            |
            +-- Worker handles Err(Cancelled):
                UPDATE workflows SET status='CANCELLED'
                Cancel pending timers
```

## Design Notes

- **CANCELLING is a transient status.** It indicates that cancellation has been requested but not yet processed. The workflow transitions from CANCELLING to CANCELLED when cleanup completes.

- **CancellationToken uses tokio-util's CancellationToken.** This is a standard mechanism for cooperative cancellation in async Rust. The token is cheap to clone and thread-safe.

- **Cancellation is cooperative for RUNNING workflows.** If the workflow is in the middle of a long `ctx.run()` closure, the cancellation token is checked at the `select!` boundary. The closure runs to completion before cancellation takes effect. This is safer than aborting mid-operation.

- **Cancellation is forced for SUSPENDED workflows.** Since no code is running, the cancellation event in the inbox ensures the workflow handles cancellation on its next resume.

- **Timer cleanup prevents spurious wakeups.** Without marking timers as fired, the timer poller might try to resume an already-cancelled workflow.

- **Recursive cancellation prevents orphans.** Without propagating cancellation to children, a cancelled parent would leave active children running indefinitely.

## Acceptance Criteria

- [ ] `engine.cancel()` transitions RUNNING workflows to CANCELLING
- [ ] `engine.cancel()` signals the CancellationToken for RUNNING workflows
- [ ] `engine.cancel()` inserts cancellation inbox event for SUSPENDED workflows
- [ ] `engine.cancel()` submits SUSPENDED workflows for resume
- [ ] `engine.cancel()` directly cancels PENDING workflows
- [ ] `engine.cancel()` is a no-op for terminal workflows (COMPLETED, FAILED, CANCELLED)
- [ ] Worker detects cancellation via `tokio::select!` with CancellationToken
- [ ] Resumed workflows check for cancellation event in inbox
- [ ] Cancelled workflows get status CANCELLED and completed_at set
- [ ] Pending timers are marked as fired on cancellation
- [ ] Active children are cancelled recursively
- [ ] CancellationToken registry tracks RUNNING workflows
- [ ] Tokens are removed from registry when workflow finishes
- [ ] Test: cancel RUNNING workflow -> CancellationToken fires, workflow stops
- [ ] Test: cancel SUSPENDED workflow -> inbox event, resume, cancel
- [ ] Test: cancel PENDING workflow -> direct CANCELLED status
- [ ] Test: cancel with children -> children cancelled recursively
- [ ] Test: cancel already-completed workflow -> no-op with warning
- [ ] Test: timer cleanup on cancellation
