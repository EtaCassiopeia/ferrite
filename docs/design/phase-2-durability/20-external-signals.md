# Task 20: External Signal Delivery

**Phase**: 2 - Durability Features
**Depends on**: 19 (Signal system)
**Blocks**: 23 (Child workflows), 25 (Continue-as-new), 31 (Saga example), 32 (Human-in-the-loop example)
**Estimated size**: Small PR

---

## Objective

Implement `engine.signal()` -- the API for delivering signals to workflows from outside (HTTP handlers, CLI tools, other workflows, scheduled tasks). When a signal is delivered, it is persisted in the inbox. If the target workflow is currently suspended waiting for this signal, it is submitted for resume.

## What to Implement

### 1. `engine.signal()` API

```
engine.signal("order-123", "approval_needed", true):
  |
  +-- 1. Serialize the payload
  |     payload = serialize(&value)  // MessagePack with format prefix
  |
  +-- 2. Insert into inbox
  |     INSERT INTO inbox (workflow_id, event_type, event_name,
  |                        payload, created_at, consumed)
  |     VALUES ("order-123", "signal", "approval_needed",
  |             serialized_payload, now(), 0)
  |
  +-- 3. Check workflow status
  |     SELECT status FROM workflows WHERE id = "order-123"
  |     |
  |     +-- Status = SUSPENDED:
  |     |   The workflow may be waiting for this signal.
  |     |   Submit it for resume via the resume channel.
  |     |   resume_tx.send("order-123")
  |     |
  |     +-- Status = RUNNING:
  |     |   The workflow hasn't reached the signal point yet.
  |     |   The signal sits in the inbox. When the workflow calls
  |     |   ctx.signal("approval_needed"), it will find it there.
  |     |   No action needed.
  |     |
  |     +-- Status = PENDING:
  |     |   Same as RUNNING -- the signal is buffered.
  |     |   No action needed.
  |     |
  |     +-- Status = COMPLETED / FAILED / CANCELLED:
  |     |   The workflow has finished. The signal is too late.
  |     |   Log a warning. The inbox entry remains but will never be consumed.
  |     |
  |     +-- Workflow not found:
  |         Return an error.
  |
  +-- 4. Return Ok(())
```

```rust
impl Engine {
    /// Send a signal to a workflow. The signal is persisted in the inbox
    /// and delivered when the workflow reaches a matching ctx.signal() call.
    pub async fn signal<T: Serialize + Send + 'static>(
        &self,
        workflow_id: &str,
        signal_name: &str,
        value: T,
    ) -> Result<()> {
        // 1. Serialize payload
        let payload = serialize(&value)?;

        // 2. Insert into inbox
        self.backend.send_signal(
            workflow_id,
            "signal",
            signal_name,
            &payload,
        ).await?;

        tracing::info!(
            workflow_id = %workflow_id,
            signal = signal_name,
            "signal delivered to inbox"
        );

        // 3. Check workflow status and potentially resume
        let workflow = self.backend.load_workflow(workflow_id).await?;

        match workflow {
            Some(wf) => {
                match wf.status.as_str() {
                    "SUSPENDED" => {
                        // Workflow may be waiting for this signal -- submit for resume
                        if let Some(ref resume_tx) = self.resume_tx {
                            if let Err(e) = resume_tx.send(workflow_id.to_string()).await {
                                tracing::error!(
                                    workflow_id = %workflow_id,
                                    error = %e,
                                    "failed to submit workflow for resume after signal"
                                );
                            }
                        }
                        tracing::info!(
                            workflow_id = %workflow_id,
                            signal = signal_name,
                            "suspended workflow submitted for resume"
                        );
                    }
                    "RUNNING" | "PENDING" => {
                        tracing::debug!(
                            workflow_id = %workflow_id,
                            signal = signal_name,
                            status = %wf.status,
                            "signal buffered, workflow not yet at signal point"
                        );
                    }
                    "COMPLETED" | "FAILED" | "CANCELLED" => {
                        tracing::warn!(
                            workflow_id = %workflow_id,
                            signal = signal_name,
                            status = %wf.status,
                            "signal delivered to completed/failed/cancelled workflow"
                        );
                    }
                    _ => {
                        tracing::warn!(
                            workflow_id = %workflow_id,
                            status = %wf.status,
                            "signal delivered to workflow with unexpected status"
                        );
                    }
                }
            }
            None => {
                return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
            }
        }

        Ok(())
    }
}
```

### 2. WorkflowHandle Signal Forwarding

The `WorkflowHandle` should also support sending signals:

```rust
impl<T: DeserializeOwned + Send + 'static> WorkflowHandle<T> {
    /// Send a signal to this workflow.
    pub async fn signal<S: Serialize + Send + 'static>(
        &self,
        name: &str,
        value: S,
    ) -> Result<()> {
        self.engine.signal(&self.workflow_id, name, value).await
    }
}
```

### 3. Signal + Resume Data Flow

```
External caller:
  engine.signal("order-123", "approval", true)
    |
    +-- INSERT INTO inbox (workflow_id="order-123", event_type="signal",
    |                      event_name="approval", payload=<true>)
    +-- SELECT status FROM workflows WHERE id="order-123"
    |   -> "SUSPENDED"
    +-- resume_tx.send("order-123")

Resume Handler (from Task 18):
    |
    +-- Receives "order-123"
    +-- Acquire lock
    +-- Set status = RUNNING
    +-- Submit to worker pool

Worker:
    |
    +-- Load journal
    +-- Re-execute workflow from top
    +-- Replay completed steps from journal
    +-- Reach ctx.signal("approval"):
    |   +-- Journal entry exists (from original execution) but completed_at=NULL
    |   +-- Check inbox: found signal with event_name="approval"
    |   +-- Consume signal (mark consumed=1)
    |   +-- Complete journal entry (set completed_at, output=payload)
    |   +-- Return deserialized payload (true)
    +-- Continue live execution past signal
```

### 4. Edge Case: Signal Arrives While Workflow Is Being Resumed

There is a race condition:
1. Timer fires, workflow is submitted for resume.
2. Before the worker reaches the signal point, `engine.signal()` is called.
3. The workflow is already RUNNING (lock held), so signal is just buffered.
4. When the worker reaches `ctx.signal()`, it finds the signal in the inbox.

This is handled correctly by the buffering design. No special logic needed.

### 5. Edge Case: Multiple Signals Trigger Multiple Resume Attempts

If two signals arrive quickly for a SUSPENDED workflow, both will call `resume_tx.send()`. The resume handler will:
1. First resume: acquire lock, start workflow.
2. Second resume: fail to acquire lock (already held), silently skip.

This is safe because the lock prevents double execution.

## Design Notes

- **Signal delivery is fire-and-forget from the caller's perspective.** The signal is persisted, and the caller gets `Ok(())` back. The actual delivery to the workflow happens asynchronously.

- **The resume_tx channel is shared between timer poller and signal delivery.** This is established in Task 18 and reused here.

- **Signals to completed workflows are intentionally not errors.** In distributed systems, signals may arrive after a workflow finishes (race conditions, delayed messages). Logging a warning is sufficient -- the signal sits in the inbox unconsumed and can be cleaned up during maintenance.

- **WorkflowNotFound is an error** because it likely indicates a bug in the caller (wrong workflow ID).

## Acceptance Criteria

- [ ] `engine.signal()` serializes the payload and inserts into inbox
- [ ] `engine.signal()` submits SUSPENDED workflows for resume
- [ ] `engine.signal()` does not error on RUNNING/PENDING workflows (signal is buffered)
- [ ] `engine.signal()` warns on COMPLETED/FAILED/CANCELLED workflows
- [ ] `engine.signal()` returns error on unknown workflow_id
- [ ] `WorkflowHandle::signal()` delegates to `engine.signal()`
- [ ] End-to-end: workflow suspends on ctx.signal(), external signal delivered, workflow resumes
- [ ] Buffered signal: signal arrives before workflow reaches ctx.signal(), consumed immediately
- [ ] Multiple signals: two signals with same name consumed in FIFO order
- [ ] Race condition: multiple resume attempts for same workflow, only one acquires lock
- [ ] Test: signal to SUSPENDED workflow triggers resume
- [ ] Test: signal to RUNNING workflow is buffered
- [ ] Test: signal to COMPLETED workflow logs warning
- [ ] Test: signal to non-existent workflow returns error
