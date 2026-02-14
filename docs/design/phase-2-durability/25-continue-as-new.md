# Task 25: Continue-as-New

**Phase**: 2 - Durability Features
**Depends on**: 17 (Timers), 18 (Timer polling), 19 (Signals), 20 (External signals)
**Blocks**: 30 (Snapshots and compaction)
**Estimated size**: Medium PR

---

## Objective

Implement `ctx.continue_as_new()` -- the mechanism for restarting a workflow with a fresh journal while carrying forward state. This is the solution for unbounded loops (agent loops, polling workflows) that would otherwise accumulate unlimited journal entries. The workflow keeps the same `workflow_id` but gets a new `run_id`, empty journal, and new input. All old journal entries, timers, and unconsumed inbox events are deleted atomically in a single transaction.

## What to Implement

### 1. `ctx.continue_as_new()` Flow

```
ctx.continue_as_new(new_input):
  |
  +-- 1. This is a special return from the workflow function.
  |     It does NOT mean "call continue_as_new and then keep going."
  |     It means "stop here, restart with new input."
  |
  +-- 2. Return a ContinueAsNew signal to the worker.
  |     The worker intercepts this and performs the atomic reset.
  |
  +-- 3. The engine handles it in a single transaction:
  |     BEGIN TRANSACTION;
  |       -- Delete old journal
  |       DELETE FROM journal WHERE workflow_id = "wf-123";
  |
  |       -- Delete old timers
  |       DELETE FROM timers WHERE workflow_id = "wf-123";
  |
  |       -- Delete unconsumed inbox events
  |       DELETE FROM inbox WHERE workflow_id = "wf-123" AND consumed = 0;
  |
  |       -- Reset workflow with new run_id and input
  |       UPDATE workflows SET
  |         run_id = new_uuid(),
  |         status = 'PENDING',
  |         input = serialize(new_input),
  |         output = NULL,
  |         error = NULL,
  |         snapshot = NULL,
  |         snapshot_seq = NULL,
  |         updated_at = now(),
  |         completed_at = NULL;
  |     COMMIT;
  |
  +-- 4. Submit for immediate execution
  |     The workflow starts fresh with the new input and an empty journal.
  |     resume_tx.send("wf-123")
  |
  +-- 5. From the outside, the workflow_id remains the same.
        WorkflowHandle holders see continuous execution.
```

### 2. `ctx.continue_as_new()` Implementation

```rust
impl Ctx {
    /// Restart the workflow with a fresh journal and new input.
    ///
    /// This function never returns to the caller. It signals the engine
    /// to atomically reset the journal and re-execute with new input.
    ///
    /// Use this for unbounded loops to prevent journal growth:
    /// ```rust
    /// for i in 0..100 {
    ///     state = ctx.run(&format!("step_{i}"), || do_work(&state)).await?;
    ///     if state.is_done() { return Ok(state.into_output()); }
    /// }
    /// ctx.continue_as_new(state).await
    /// ```
    pub async fn continue_as_new<T: Serialize + Send + 'static>(
        &self,
        input: T,
    ) -> Result<Never> {
        let serialized_input = serialize(&input)?;

        // Return the ContinueAsNew signal to the worker
        Err(DurableError::ContinueAsNew {
            new_input: serialized_input,
        })
    }
}
```

Note: The return type is `Result<Never>` (or `Result<!>` with the never type) to indicate this function never returns successfully. In practice, this can be `Result<()>` with documentation that it always returns `Err`.

### 3. DurableError::ContinueAsNew Variant

```rust
pub enum DurableError {
    // ... existing variants ...

    /// The workflow requested continue-as-new. This is an internal signal
    /// to the worker, not a user-facing error.
    #[error("workflow requested continue-as-new")]
    ContinueAsNew {
        /// Serialized new input for the restarted workflow.
        new_input: Vec<u8>,
    },
}
```

### 4. Worker Handling of ContinueAsNew

```rust
// In the worker execution loop:
match workflow_fn(ctx, input).await {
    Ok(output) => {
        // Normal completion
        // ...
    }
    Err(DurableError::Suspended) => {
        // Workflow suspended (timer/signal)
        // ...
    }
    Err(DurableError::ContinueAsNew { new_input }) => {
        // Workflow requested restart with fresh journal
        tracing::info!(
            workflow_id = %workflow_id,
            "workflow requesting continue-as-new"
        );

        // Perform atomic reset
        backend.continue_as_new(
            &workflow_id,
            &new_input,
        ).await?;

        // Submit for immediate re-execution
        if let Some(resume_tx) = &resume_tx {
            let _ = resume_tx.send(workflow_id.to_string()).await;
        }

        tracing::info!(
            workflow_id = %workflow_id,
            "continue-as-new complete, workflow resubmitted"
        );
    }
    Err(error) => {
        // Normal failure
        // ...
    }
}
```

### 5. Backend Method for Atomic Reset

```rust
/// Atomically reset a workflow for continue-as-new.
/// Deletes journal, timers, and unconsumed inbox in a single transaction.
fn continue_as_new<'a>(
    &'a self,
    workflow_id: &'a str,
    new_input: &'a [u8],
) -> BoxFuture<'a, Result<()>>;
```

SQLite implementation:

```rust
fn continue_as_new<'a>(
    &'a self,
    workflow_id: &'a str,
    new_input: &'a [u8],
) -> BoxFuture<'a, Result<()>> {
    let wf_id = workflow_id.to_string();
    let input = new_input.to_vec();
    let new_run_id = Uuid::new_v4().to_string();
    let now = now_millis();

    Box::pin(async move {
        self.write_conn.call(move |conn| {
            let tx = conn.transaction()?;

            // Delete old journal
            tx.execute(
                "DELETE FROM journal WHERE workflow_id = ?1",
                params![wf_id],
            )?;

            // Delete old timers
            tx.execute(
                "DELETE FROM timers WHERE workflow_id = ?1",
                params![wf_id],
            )?;

            // Delete unconsumed inbox events (consumed ones are kept for history)
            tx.execute(
                "DELETE FROM inbox WHERE workflow_id = ?1 AND consumed = 0",
                params![wf_id],
            )?;

            // Reset workflow record
            tx.execute(
                "UPDATE workflows SET
                    run_id = ?2,
                    status = 'PENDING',
                    input = ?3,
                    output = NULL,
                    error = NULL,
                    snapshot = NULL,
                    snapshot_seq = NULL,
                    updated_at = ?4,
                    completed_at = NULL,
                    locked_by = NULL,
                    lock_expires_at = NULL
                 WHERE id = ?1",
                params![wf_id, new_run_id, input, now as i64],
            )?;

            tx.commit()?;
            Ok(())
        }).await?;

        tracing::debug!(
            workflow_id = %workflow_id,
            "continue-as-new: journal, timers, inbox reset"
        );

        Ok(())
    })
}
```

### 6. Usage Pattern

```rust
#[durable]
async fn polling_agent(ctx: &Ctx, mut state: AgentState) -> Result<AgentOutput> {
    for i in 0..100 {  // max 100 iterations per run
        state = ctx.run(&format!("step_{i}"), || {
            let s = state.clone();
            async move { do_work(&s).await }
        }).await?;

        if state.is_done() {
            return Ok(state.into_output());
        }
    }

    // Not done after 100 steps. Restart with fresh journal.
    // The state carries forward; the journal resets.
    ctx.continue_as_new(state).await
}
```

Without continue-as-new, this loop would accumulate 100+ journal entries per run. After 10 runs, that's 1000+ entries, and replay would re-execute all of them. With continue-as-new, the journal stays bounded at ~100 entries per run.

### 7. Edge Cases

**Continue-as-new during replay**: If a workflow hits `ctx.continue_as_new()` during replay, this means the code changed. The original execution did not call `continue_as_new` at this sequence number. This will be caught by non-determinism detection (the journal entry at this position won't be a ContinueAsNew type -- in fact, `continue_as_new` doesn't create a journal entry at all, it's a special return).

**Continue-as-new with pending children**: If the workflow has spawned children that are still running, those children become orphaned. The `continue_as_new` does NOT cancel children automatically. The workflow author should ensure children are completed or cancelled before calling `continue_as_new`.

**Concurrent signals during reset**: The transaction deletes unconsumed inbox events. If a signal arrives between the transaction start and commit, it will either be inside or outside the transaction depending on timing. Since the inbox INSERT is on the write connection (same mutex), it will be serialized: the signal either arrives before the reset (and gets deleted) or after (and is available for the new run).

## Design Notes

- **Single transaction for atomicity.** All cleanup (journal, timers, inbox) happens in one transaction. If the process crashes mid-transaction, nothing is cleaned up, and the workflow resumes with its old state on recovery.

- **Consumed inbox events are kept.** The `consumed = 0` filter ensures that historical signal records (already consumed by the workflow) remain for audit/debugging purposes.

- **New `run_id` distinguishes runs.** The `workflow_id` stays the same (external identity), but `run_id` changes (internal versioning). This helps with debugging and tracing.

- **Immediate re-submission.** After the reset, the workflow is submitted for execution immediately. There is no delay.

## Acceptance Criteria

- [ ] `ctx.continue_as_new()` returns `DurableError::ContinueAsNew` with serialized input
- [ ] Worker intercepts `ContinueAsNew` and calls `backend.continue_as_new()`
- [ ] Atomic transaction deletes journal entries for the workflow
- [ ] Atomic transaction deletes timer records for the workflow
- [ ] Atomic transaction deletes unconsumed inbox events for the workflow
- [ ] Consumed inbox events are preserved (not deleted)
- [ ] Workflow record is updated with new `run_id`, `status=PENDING`, new input
- [ ] Workflow is immediately re-submitted for execution
- [ ] After continue-as-new, workflow executes with empty journal and new input
- [ ] External observers see same `workflow_id` throughout
- [ ] Test: workflow loops 100 times, calls continue_as_new, journal is reset
- [ ] Test: after continue-as-new, workflow starts fresh with new input
- [ ] Test: timers from old run are deleted
- [ ] Test: unconsumed signals from old run are deleted
- [ ] Test: consumed signals from old run are preserved
- [ ] Test: process crash during continue-as-new transaction -> safe recovery
