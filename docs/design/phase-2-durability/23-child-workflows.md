# Task 23: Child Workflows -- ctx.child()

**Phase**: 2 - Durability Features
**Depends on**: 19 (Signal system), 20 (External signal delivery)
**Blocks**: 24 (Child failure/cancellation), 29 (Cancellation system)
**Estimated size**: Large PR

---

## Objective

Implement `ctx.child()` -- the mechanism for spawning child workflows from within a parent workflow. The child has an independent journal, runs on its own worker, and can itself suspend, resume, crash, and replay independently. The parent suspends until the child completes, receiving the child's result via an inbox event. This enables workflow composition and hierarchical coordination patterns.

## What to Implement

### 1. `ctx.child()` Flow

```
ctx.child("sub-task-1", "sub_workflow", input)
  |
  +-- 1. Increment step counter (seq = N)
  |
  +-- 2. Replay check
  |     if journal[N] exists and is completed:
  |       return cached child result (deserialize output/error)
  |
  +-- 3. Record child-workflow entry in parent's journal
  |     INSERT INTO journal (workflow_id, seq, entry_type, step_name,
  |                          started_at, metadata)
  |     VALUES ("parent-wf", N, "child", "sub-task-1", now(),
  |             {child_id: "sub-task-1", child_workflow_name: "sub_workflow"})
  |
  +-- 4. Start the child workflow
  |     INSERT INTO workflows (id, run_id, name, status, parent_id, input, ...)
  |     VALUES ("sub-task-1", uuid(), "sub_workflow", "PENDING", "parent-wf", ...)
  |     Submit child to worker pool for execution
  |
  +-- 5. Check if child already completed (race: very fast child)
  |     Check inbox for "child_completed" event for this child
  |     If found: consume it, complete parent journal entry, return result
  |
  +-- 6. Suspend parent workflow
  |     UPDATE workflows SET status = 'SUSPENDED', locked_by = NULL
  |       WHERE id = "parent-wf"
  |     return Err(DurableError::Suspended)
  |
  +-- CHILD EXECUTES INDEPENDENTLY
  |     The child runs on its own worker with its own journal.
  |     It has its own Ctx, its own step counter, its own lock.
  |     It may itself call ctx.sleep(), ctx.signal(), ctx.child(), etc.
  |
  +-- 7. Child completes (handled by the worker for the child)
  |     When the child workflow finishes:
  |     - UPDATE workflows SET status='COMPLETED', output=... WHERE id = "sub-task-1"
  |     - INSERT INTO inbox (workflow_id, event_type, event_name, payload)
  |       VALUES ("parent-wf", "child_completed", "sub-task-1", child_output)
  |     - Submit parent for resume: resume_tx.send("parent-wf")
  |
  +-- 8. Parent resumes (via resume handler from Task 18)
        Worker replays parent's journal:
        - All completed steps are replayed from journal
        - Reaches child step at seq N
        - Finds "child_completed" event in inbox for "sub-task-1"
        - Consumes the event, completes journal entry with child's result
        - Returns the result to the parent workflow
        - Parent continues live execution
```

### 2. `ctx.child()` Implementation

```rust
impl Ctx {
    /// Spawn a child workflow and wait for its completion.
    ///
    /// The child has an independent journal and runs on its own worker.
    /// The parent suspends until the child completes (or fails).
    pub async fn child<T>(
        &self,
        child_id: &str,
        workflow_name: &str,
        input: impl Serialize + Send + 'static,
    ) -> Result<T>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let mut journal = self.journal.lock().await;
        let seq = journal.step_counter;
        journal.step_counter += 1;

        // Replay check
        if seq < journal.entries.len() as u64 {
            let entry = &journal.entries[seq as usize];

            // Validate entry type
            validate_replay_entry(entry, JournalEntryType::ChildWorkflow, child_id)?;

            // If completed, return cached result
            if entry.completed_at.is_some() {
                if let Some(output) = &entry.output {
                    let value: T = deserialize(output)?;
                    tracing::debug!(
                        workflow_id = %self.workflow_id,
                        child_id = child_id,
                        seq = seq,
                        "replayed completed child workflow from journal"
                    );
                    return Ok(value);
                }
                if let Some(error) = &entry.error {
                    let err: DurableError = deserialize(error)?;
                    return Err(err);
                }
            }

            // Entry exists but not completed -- check if child has completed since
            // Fall through to inbox check
        }

        // Drop journal lock before I/O
        drop(journal);

        let now = now_millis();

        // Record child journal entry in parent's journal
        let child_metadata = ChildMetadata {
            child_id: child_id.to_string(),
            child_workflow_name: workflow_name.to_string(),
        };
        let entry = JournalEntry {
            seq,
            entry_type: JournalEntryType::ChildWorkflow,
            step_name: Some(child_id.to_string()),
            started_at: Some(now),
            completed_at: None,
            output: None,
            error: None,
            metadata: Some(serialize(&child_metadata)?),
            trace_context: None,
        };
        self.backend.append_journal_entry(&self.workflow_id, &entry).await?;

        // Create the child workflow record
        let serialized_input = serialize(&input)?;
        let child_workflow = WorkflowRecord {
            id: child_id.to_string(),
            run_id: Uuid::new_v4().to_string(),
            name: workflow_name.to_string(),
            status: "PENDING".to_string(),
            created_at: now,
            updated_at: now,
            completed_at: None,
            input: Some(serialized_input),
            output: None,
            error: None,
            parent_id: Some(self.workflow_id.clone()),
            locked_by: None,
            lock_expires_at: None,
            snapshot: None,
            snapshot_seq: None,
        };

        // Insert child workflow (ignore if already exists -- idempotent for crash recovery)
        match self.backend.create_workflow(&child_workflow).await {
            Ok(()) => {
                tracing::info!(
                    parent_id = %self.workflow_id,
                    child_id = child_id,
                    workflow_name = workflow_name,
                    "child workflow created"
                );
            }
            Err(DurableError::WorkflowAlreadyExists(_)) => {
                tracing::debug!(
                    child_id = child_id,
                    "child workflow already exists (idempotent re-creation)"
                );
            }
            Err(e) => return Err(e),
        }

        // Submit child for execution via resume channel
        // (The engine will pick it up and assign a worker)
        if let Some(resume_tx) = self.resume_tx.as_ref() {
            let _ = resume_tx.send(child_id.to_string()).await;
        }

        // Check if child already completed (fast child or re-entry after crash)
        let child_result = self.backend.consume_signal(
            &self.workflow_id,
            "child_completed",
            child_id,
        ).await?;

        match child_result {
            Some(payload) => {
                // Child already completed -- complete parent journal entry
                let update = JournalEntryUpdate {
                    completed_at: Some(now_millis()),
                    output: Some(&payload),
                    error: None,
                };
                self.backend.update_journal_entry(
                    &self.workflow_id,
                    seq,
                    update,
                ).await?;

                let value: T = deserialize(&payload)?;
                Ok(value)
            }
            None => {
                // Child not yet completed -- suspend parent
                self.backend.update_workflow(
                    &self.workflow_id,
                    WorkflowUpdate {
                        status: Some(WorkflowStatus::Suspended),
                        locked_by: Some(None),
                        ..Default::default()
                    },
                ).await?;

                Err(DurableError::Suspended)
            }
        }
    }
}
```

### 3. Child Completion Notification

When the worker completes a child workflow, it must notify the parent:

```rust
// In the worker, after a workflow completes:
async fn handle_workflow_completion(
    backend: &Arc<dyn Backend>,
    resume_tx: &mpsc::Sender<String>,
    workflow_id: &str,
    result: &Result<serde_json::Value>,
) -> Result<()> {
    // Load the workflow record to check for parent_id
    let workflow = backend.load_workflow(workflow_id).await?
        .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;

    if let Some(parent_id) = &workflow.parent_id {
        // This is a child workflow -- notify the parent
        let payload = match result {
            Ok(output) => serialize(output)?,
            Err(error) => {
                // Send error as a special payload that the parent can distinguish
                serialize(&ChildResult::Err(serialize_error(error)?))?
            }
        };

        // Insert child_completed event into parent's inbox
        backend.send_signal(
            parent_id,
            "child_completed",
            workflow_id,
            &payload,
        ).await?;

        // Submit parent for resume
        let _ = resume_tx.send(parent_id.clone()).await;

        tracing::info!(
            child_id = %workflow_id,
            parent_id = %parent_id,
            "child workflow completed, parent notified"
        );
    }

    Ok(())
}
```

### 4. ChildMetadata and ChildResult Types

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChildMetadata {
    pub child_id: String,
    pub child_workflow_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ChildResult<T> {
    Ok(T),
    Err(Vec<u8>),  // serialized error
}
```

### 5. Data Flow Diagram

```
Parent Workflow (worker-A)          Child Workflow (worker-B)
  |                                   |
  +-- ctx.child("sub", "fn", input)   |
  |   |                               |
  |   +-- Journal: child entry        |
  |   +-- INSERT workflows "sub"      |
  |   +-- Submit "sub" for execution --+
  |   +-- Check inbox: not found      |
  |   +-- SUSPEND parent              +-- Worker picks up "sub"
  |   |                               +-- Load journal (empty)
  |   |                               +-- Execute sub_workflow(ctx, input)
  |   |                               +-- ctx.run("step1", ...) -> execute
  |   |                               +-- ctx.run("step2", ...) -> execute
  |   |                               +-- Return Ok(result)
  |   |                               +-- Mark "sub" COMPLETED
  |   |                               +-- Has parent? Yes -> "parent-wf"
  |   |                               +-- INSERT inbox: child_completed
  |   |                               +-- resume_tx.send("parent-wf")
  |   |                               |
  +-- Resume handler picks up --------+
  |   parent-wf
  |   |
  +-- Worker picks up parent
  |   +-- Load journal
  |   +-- Replay: step 0 -> cached
  |   +-- Replay: step 1 -> cached
  |   +-- Reach child step (seq N):
  |   |   +-- Check inbox: found child_completed!
  |   |   +-- Consume, complete journal entry
  |   |   +-- Return child result
  |   +-- Continue live execution...
```

## Design Notes

- **Child has independent journal.** The child's steps are recorded in the child's own journal, not the parent's. The parent's journal only records the child spawn and the eventual result.

- **Child reuses the same `workflows` table** with a `parent_id` column linking to the parent. This enables querying the parent-child hierarchy.

- **Idempotent child creation.** If the process crashes after creating the child but before suspending the parent, recovery will attempt to create the child again. The `INSERT OR IGNORE` (or duplicate key detection) prevents a duplicate.

- **Child submitted via resume channel.** This reuses the same resume infrastructure from Task 18 rather than directly submitting to the worker pool. The resume handler acquires a lock and submits to the worker.

- **Fast child optimization.** If the child completes very quickly (before the parent checks the inbox), the parent finds the child_completed event immediately and does not suspend. This avoids an unnecessary suspend/resume cycle.

## Acceptance Criteria

- [ ] `ctx.child()` creates a journal entry with type `ChildWorkflow` in the parent
- [ ] `ctx.child()` creates a new workflow record with `parent_id` set
- [ ] `ctx.child()` suspends the parent if child has not yet completed
- [ ] Child executes on its own worker with independent journal
- [ ] Child completion sends `child_completed` event to parent's inbox
- [ ] Parent resumes when child completes, receives child's result
- [ ] Replay of completed child returns cached result without re-spawning
- [ ] Child creation is idempotent (crash recovery does not create duplicates)
- [ ] Fast child optimization: parent does not suspend if child already done
- [ ] Non-determinism detected if entry type at seq position is not `ChildWorkflow`
- [ ] Test: parent spawns child, child completes, parent gets result
- [ ] Test: parent spawns child, child takes time, parent suspends and resumes
- [ ] Test: parent crashes after spawning child, recovery continues correctly
- [ ] Test: child workflow has its own journal entries
- [ ] Test: nested children (child spawns grandchild) work correctly
