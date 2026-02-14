# Task 24: Child Workflow Failure and Cancellation Propagation

**Phase**: 2 - Durability Features
**Depends on**: 23 (Child workflows)
**Blocks**: 29 (Cancellation system)
**Estimated size**: Medium PR

---

## Objective

Handle the failure and cancellation paths for child workflows. When a child fails, the error is propagated to the parent via the inbox. When a parent is cancelled, all its active children must be cancelled recursively, forming a cancellation tree. This ensures that no orphaned workflows continue executing after their parent has been terminated.

## What to Implement

### 1. Child Failure Propagation

When a child workflow fails, the parent must receive the error:

```
Child "sub-task-1" fails:
  |
  +-- 1. Child worker records failure
  |     UPDATE workflows SET status='FAILED', error=serialize(err)
  |       WHERE id = "sub-task-1"
  |
  +-- 2. Send child_completed event with error to parent inbox
  |     The payload distinguishes success from failure:
  |     INSERT INTO inbox (workflow_id, event_type, event_name, payload)
  |     VALUES ("parent-wf", "child_completed", "sub-task-1",
  |             serialize(ChildCompletionPayload::Failed(error_bytes)))
  |
  +-- 3. Submit parent for resume
  |     resume_tx.send("parent-wf")
  |
  +-- 4. Parent resumes, replays to child step
  |     At seq N, finds child_completed in inbox
  |     Detects it's an error payload
  |     Completes journal entry with error (not output)
  |     Returns Err(child_error) to the parent workflow
  |
  +-- 5. Parent handles the error
        The parent's workflow code decides what to do:
        match ctx.child("sub-task-1", ...).await {
            Ok(result) => { /* use result */ }
            Err(e) => {
                // Retry, compensate, propagate, or ignore
            }
        }
```

### 2. ChildCompletionPayload Type

```rust
/// Payload sent from child to parent via inbox on completion.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ChildCompletionPayload {
    /// Child completed successfully. Contains serialized output.
    Success(Vec<u8>),
    /// Child failed. Contains serialized error.
    Failed(Vec<u8>),
    /// Child was cancelled.
    Cancelled,
}
```

### 3. Updated Child Completion Handler

Update the worker's completion handler from Task 23:

```rust
async fn handle_workflow_completion(
    backend: &Arc<dyn Backend>,
    resume_tx: &mpsc::Sender<String>,
    workflow_id: &str,
    result: &WorkflowOutcome,
) -> Result<()> {
    let workflow = backend.load_workflow(workflow_id).await?
        .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;

    if let Some(parent_id) = &workflow.parent_id {
        let completion_payload = match result {
            WorkflowOutcome::Completed(output) => {
                ChildCompletionPayload::Success(output.clone())
            }
            WorkflowOutcome::Failed(error) => {
                ChildCompletionPayload::Failed(error.clone())
            }
            WorkflowOutcome::Cancelled => {
                ChildCompletionPayload::Cancelled
            }
        };

        let payload = serialize(&completion_payload)?;

        backend.send_signal(
            parent_id,
            "child_completed",
            workflow_id,
            &payload,
        ).await?;

        let _ = resume_tx.send(parent_id.clone()).await;

        tracing::info!(
            child_id = %workflow_id,
            parent_id = %parent_id,
            outcome = ?result,
            "child completion sent to parent"
        );
    }

    Ok(())
}
```

### 4. Updated `ctx.child()` Result Handling

When the parent consumes the child_completed event, it must distinguish success from failure:

```rust
// In ctx.child(), after consuming the child_completed inbox event:
match child_result {
    Some(payload) => {
        let completion: ChildCompletionPayload = deserialize(&payload)?;

        match completion {
            ChildCompletionPayload::Success(output_bytes) => {
                // Complete journal entry with success
                let update = JournalEntryUpdate {
                    completed_at: Some(now_millis()),
                    output: Some(&output_bytes),
                    error: None,
                };
                self.backend.update_journal_entry(
                    &self.workflow_id, seq, update,
                ).await?;

                let value: T = deserialize(&output_bytes)?;
                Ok(value)
            }
            ChildCompletionPayload::Failed(error_bytes) => {
                // Complete journal entry with error
                let update = JournalEntryUpdate {
                    completed_at: Some(now_millis()),
                    output: None,
                    error: Some(&error_bytes),
                };
                self.backend.update_journal_entry(
                    &self.workflow_id, seq, update,
                ).await?;

                let err: DurableError = deserialize(&error_bytes)?;
                Err(err)
            }
            ChildCompletionPayload::Cancelled => {
                let error = DurableError::ChildCancelled {
                    child_id: child_id.to_string(),
                };
                let error_bytes = serialize(&error)?;

                let update = JournalEntryUpdate {
                    completed_at: Some(now_millis()),
                    output: None,
                    error: Some(&error_bytes),
                };
                self.backend.update_journal_entry(
                    &self.workflow_id, seq, update,
                ).await?;

                Err(error)
            }
        }
    }
    None => {
        // Child not yet completed -- suspend parent
        // ... same as Task 23 ...
    }
}
```

### 5. Parent Cancellation Propagation

When a parent is cancelled, all its active children must also be cancelled:

```
cancel_workflow("parent-wf"):
  |
  +-- 1. Set parent status to CANCELLING
  |     UPDATE workflows SET status = 'CANCELLING' WHERE id = "parent-wf"
  |
  +-- 2. Find active children
  |     SELECT id, status FROM workflows
  |     WHERE parent_id = "parent-wf"
  |       AND status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')
  |
  +-- 3. Cancel each child recursively
  |     for child in active_children:
  |       cancel_workflow(child.id)  // recursive!
  |
  +-- 4. Continue with parent cancellation
  |     (handled by Task 29 - Cancellation system)
```

```rust
/// Find active (non-terminal) children of a workflow.
async fn find_active_children(
    backend: &Arc<dyn Backend>,
    parent_id: &str,
) -> Result<Vec<WorkflowRecord>> {
    let filter = WorkflowFilter {
        parent_id: Some(parent_id.to_string()),
        status_not_in: Some(vec![
            "COMPLETED".to_string(),
            "FAILED".to_string(),
            "CANCELLED".to_string(),
        ]),
        ..Default::default()
    };
    backend.list_workflows(&filter).await
}

/// Cancel a workflow and all its active children recursively.
pub async fn cancel_workflow_tree(
    backend: &Arc<dyn Backend>,
    resume_tx: &mpsc::Sender<String>,
    workflow_id: &str,
) -> Result<()> {
    // Find active children first (before changing parent status)
    let children = find_active_children(backend, workflow_id).await?;

    // Cancel children recursively
    for child in &children {
        tracing::info!(
            parent_id = %workflow_id,
            child_id = %child.id,
            "cancelling child workflow"
        );
        cancel_workflow_tree(backend, resume_tx, &child.id).await?;
    }

    // Now cancel the workflow itself
    // (The actual cancellation logic is in Task 29)
    // Here we just set up the tree traversal
    tracing::info!(
        workflow_id = %workflow_id,
        children_cancelled = children.len(),
        "workflow cancellation tree processed"
    );

    Ok(())
}
```

### 6. Backend Method for Finding Children

Add to the backend (or use the existing `list_workflows` with filter):

```rust
/// Find workflows with a specific parent_id that are still active.
fn find_active_children<'a>(
    &'a self,
    parent_id: &'a str,
) -> BoxFuture<'a, Result<Vec<WorkflowRecord>>>;
```

SQLite implementation:

```sql
SELECT * FROM workflows
WHERE parent_id = ?1
  AND status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')
ORDER BY created_at ASC
```

### 7. Cancellation Tree Diagram

```
Cancellation of "parent":
  |
  parent (CANCELLING)
  +-- child-A (CANCELLING)
  |   +-- grandchild-A1 (CANCELLING -> CANCELLED)
  |   +-- grandchild-A2 (COMPLETED -- already done, skip)
  |   +-- (child-A -> CANCELLED)
  +-- child-B (SUSPENDED -> CANCELLING -> CANCELLED)
  +-- child-C (COMPLETED -- already done, skip)
  +-- (parent -> CANCELLED)
```

## Design Notes

- **Cancellation is recursive but depth-bounded in practice.** Most workflow trees are 2-3 levels deep. The recursive approach is simple and correct. If extremely deep trees become a concern, an iterative BFS approach could be used instead.

- **Child failure does not automatically fail the parent.** The parent receives `Err(...)` from `ctx.child()` and can decide how to handle it (retry, compensate, fail). This is consistent with how `ctx.run()` error handling works.

- **ChildCancelled is a distinct error.** This allows parents to distinguish between "child failed with an error" and "child was cancelled (possibly by the parent itself)".

- **Cancellation of already-terminal children is a no-op.** If a child is already COMPLETED, FAILED, or CANCELLED, the cancellation skips it silently.

- **The parent_id index on workflows** (`idx_workflows_parent`) makes finding children efficient even with many workflows.

## Acceptance Criteria

- [ ] Child failure sends `ChildCompletionPayload::Failed` to parent inbox
- [ ] Parent receives `Err(...)` from `ctx.child()` when child fails
- [ ] Parent can handle child failure (retry, compensate, propagate)
- [ ] Child cancellation sends `ChildCompletionPayload::Cancelled` to parent inbox
- [ ] Parent receives `Err(DurableError::ChildCancelled)` when child is cancelled
- [ ] Parent cancellation finds all active children via `parent_id`
- [ ] Cancellation is recursive: grandchildren are cancelled too
- [ ] Already-terminal children are skipped during cancellation
- [ ] `find_active_children()` backend method works correctly
- [ ] Test: child fails, parent receives error and can handle it
- [ ] Test: child fails, parent propagates error (workflow fails)
- [ ] Test: parent cancelled, children are cancelled recursively
- [ ] Test: nested cancellation (parent -> child -> grandchild)
- [ ] Test: one child completed, another active -- only active child cancelled
- [ ] Test: child cancelled, parent receives ChildCancelled error
