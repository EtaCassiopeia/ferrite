# Task 17: Timer System -- ctx.sleep() and Timer Table

**Phase**: 2 - Durability Features
**Depends on**: Phase 1 complete (specifically Tasks 07, 08, 09)
**Blocks**: 18 (Timer polling loop), 25 (Continue-as-new)
**Estimated size**: Large PR

---

## Objective

Implement `ctx.sleep()` -- the durable timer mechanism that allows workflows to pause for arbitrary durations (seconds to days) while consuming zero CPU or memory. The timer is persisted in SQLite so it survives process restarts. When the workflow calls `ctx.sleep()`, it records a journal entry, inserts a timer row, and suspends the workflow by dropping the async task entirely.

## What to Implement

### 1. Timer Table (if not already created in Phase 1 schema)

The `timers` table should already exist from Task 05. Verify it matches:

```sql
CREATE TABLE timers (
    id              INTEGER PRIMARY KEY,
    workflow_id     TEXT NOT NULL,
    seq             INTEGER NOT NULL,       -- maps to journal.seq
    fire_at         INTEGER NOT NULL,       -- epoch millis
    fired           INTEGER NOT NULL DEFAULT 0,
    UNIQUE(workflow_id, seq)
);

CREATE INDEX idx_timers_due ON timers(fire_at) WHERE fired = 0;
```

### 2. Backend Methods for Timers

Add to the `Backend` trait (or verify these exist from Task 04):

```rust
/// Insert a timer record for a durable sleep.
fn create_timer<'a>(
    &'a self,
    workflow_id: &'a str,
    seq: u64,
    fire_at: u64,
) -> BoxFuture<'a, Result<()>>;

/// Poll for timers that are due (fire_at <= now AND fired = 0).
fn poll_timers<'a>(
    &'a self,
    now: u64,
    limit: usize,
) -> BoxFuture<'a, Result<Vec<TimerRecord>>>;

/// Mark a timer as fired.
fn mark_timer_fired<'a>(
    &'a self,
    timer_id: i64,
) -> BoxFuture<'a, Result<()>>;
```

The `TimerRecord` struct:

```rust
#[derive(Debug, Clone)]
pub struct TimerRecord {
    pub id: i64,
    pub workflow_id: String,
    pub seq: u64,
    pub fire_at: u64,
}
```

### 3. SQLite Backend Timer Implementation

```rust
impl Backend for SqliteBackend {
    fn create_timer<'a>(
        &'a self,
        workflow_id: &'a str,
        seq: u64,
        fire_at: u64,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let wf_id = workflow_id.to_string();
            self.write_conn.call(move |conn| {
                conn.execute(
                    "INSERT INTO timers (workflow_id, seq, fire_at, fired)
                     VALUES (?1, ?2, ?3, 0)",
                    params![wf_id, seq as i64, fire_at as i64],
                )?;
                Ok(())
            }).await?;
            Ok(())
        })
    }

    fn poll_timers<'a>(
        &'a self,
        now: u64,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<TimerRecord>>> {
        Box::pin(async move {
            let conn = self.read_pool.get().await?;
            conn.call(move |conn| {
                let mut stmt = conn.prepare_cached(
                    "SELECT id, workflow_id, seq, fire_at
                     FROM timers
                     WHERE fired = 0 AND fire_at <= ?1
                     LIMIT ?2"
                )?;
                let timers = stmt.query_map(
                    params![now as i64, limit as i64],
                    |row| {
                        Ok(TimerRecord {
                            id: row.get(0)?,
                            workflow_id: row.get(1)?,
                            seq: row.get::<_, i64>(2)? as u64,
                            fire_at: row.get::<_, i64>(3)? as u64,
                        })
                    },
                )?.collect::<std::result::Result<Vec<_>, _>>()?;
                Ok(timers)
            }).await.map_err(Into::into)
        })
    }

    fn mark_timer_fired<'a>(
        &'a self,
        timer_id: i64,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.write_conn.call(move |conn| {
                conn.execute(
                    "UPDATE timers SET fired = 1 WHERE id = ?1",
                    params![timer_id],
                )?;
                Ok(())
            }).await?;
            Ok(())
        })
    }
}
```

### 4. `ctx.sleep()` Implementation

This is the core of the task. The flow:

```
ctx.sleep(Duration::from_secs(3600))
  |
  +-- 1. Get sequence number
  |     let seq = self.step_counter;
  |     self.step_counter += 1;
  |
  +-- 2. Check if replaying
  |     if seq < self.journal.len():
  |       let entry = &self.journal[seq];
  |       validate: entry.entry_type == "sleep"
  |       if entry.completed_at.is_some():
  |         // Timer already fired in a previous run
  |         return Ok(());  // SKIP
  |       // Timer not yet fired -- fall through to suspension
  |
  +-- 3. Record sleep entry (if not already in journal)
  |     INSERT INTO journal (workflow_id, seq, entry_type, step_name,
  |                          started_at, metadata)
  |     VALUES (wf_id, seq, "sleep", "sleep_3600s", now(),
  |             {fire_at: now + 3600000})
  |
  +-- 4. Insert timer record
  |     INSERT INTO timers (workflow_id, seq, fire_at)
  |     VALUES (wf_id, seq, now + 3600000)
  |
  +-- 5. Check if timer is already due (fire_at <= now)
  |     This handles the case where the engine was down when the timer
  |     was supposed to fire:
  |     if fire_at <= now:
  |       UPDATE journal SET completed_at = now()
  |         WHERE workflow_id = wf_id AND seq = seq
  |       return Ok(());
  |
  +-- 6. Suspend the workflow
        UPDATE workflows SET status = 'SUSPENDED', locked_by = NULL
        Return a special SuspendSignal to the worker
```

```rust
impl Ctx {
    pub async fn sleep(&self, duration: Duration) -> Result<()> {
        let mut journal = self.journal.lock().await;
        let seq = journal.step_counter;
        journal.step_counter += 1;

        // Replay check
        if seq < journal.entries.len() as u64 {
            let entry = &journal.entries[seq as usize];

            // Validate entry type
            if entry.entry_type != JournalEntryType::Sleep {
                return Err(DurableError::NonDeterminism {
                    seq,
                    expected: format!("{:?}({})", entry.entry_type,
                        entry.step_name.as_deref().unwrap_or("?")),
                    actual: "Sleep".to_string(),
                    hint: "Workflow code has changed. Use ctx.version() \
                           to handle evolution.".to_string(),
                });
            }

            // If completed, timer already fired -- skip
            if entry.completed_at.is_some() {
                tracing::debug!(
                    workflow_id = %self.workflow_id,
                    seq = seq,
                    "replayed completed sleep from journal"
                );
                return Ok(());
            }

            // Entry exists but not completed -- timer hasn't fired yet.
            // Fall through to suspension below.
        }

        // Drop journal lock before doing I/O
        drop(journal);

        let now = now_millis();
        let fire_at = now + duration.as_millis() as u64;

        // Record sleep journal entry (if first execution, not re-entry)
        let sleep_metadata = SleepMetadata { fire_at };
        let entry = JournalEntry {
            seq,
            entry_type: JournalEntryType::Sleep,
            step_name: Some(format!("sleep_{}s", duration.as_secs())),
            started_at: Some(now),
            completed_at: None,
            output: None,
            error: None,
            metadata: Some(serialize(&sleep_metadata)?),
            trace_context: None,
        };
        self.backend.append_journal_entry(&self.workflow_id, &entry).await?;

        // Insert timer record
        self.backend.create_timer(&self.workflow_id, seq, fire_at).await?;

        // Check if timer is already due (engine was down during fire window)
        if fire_at <= now {
            let update = JournalEntryUpdate {
                completed_at: Some(now),
                output: None,
                error: None,
            };
            self.backend.update_journal_entry(&self.workflow_id, seq, update).await?;
            return Ok(());
        }

        // Suspend the workflow
        self.backend.update_workflow(
            &self.workflow_id,
            WorkflowUpdate {
                status: Some(WorkflowStatus::Suspended),
                locked_by: Some(None),  // release lock
                ..Default::default()
            },
        ).await?;

        // Return a suspension signal
        // The worker will see this and drop the async task
        Err(DurableError::Suspended)
    }
}
```

### 5. SleepMetadata Type

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SleepMetadata {
    pub fire_at: u64,  // epoch millis
}
```

### 6. Suspension Mechanism

The worker must handle the `DurableError::Suspended` error:

```rust
// In the worker execution loop:
match workflow_fn(ctx, input).await {
    Ok(output) => {
        // Workflow completed successfully
        backend.update_workflow(workflow_id, WorkflowUpdate {
            status: Some(WorkflowStatus::Completed),
            output: Some(serialize(&output)?),
            completed_at: Some(now_millis()),
            locked_by: Some(None),
            ..Default::default()
        }).await?;
    }
    Err(DurableError::Suspended) => {
        // Workflow has suspended itself (timer or signal).
        // Status already set to SUSPENDED by ctx.sleep()/ctx.signal().
        // Lock already released.
        // The async task is now dropped -- workflow is purely in the DB.
        tracing::info!(
            workflow_id = %workflow_id,
            "workflow suspended, async task dropped"
        );
    }
    Err(error) => {
        // Workflow failed
        backend.update_workflow(workflow_id, WorkflowUpdate {
            status: Some(WorkflowStatus::Failed),
            error: Some(serialize(&error)?),
            completed_at: Some(now_millis()),
            locked_by: Some(None),
            ..Default::default()
        }).await?;
    }
}
```

### 7. DurableError::Suspended Variant

Add to the error enum:

```rust
pub enum DurableError {
    // ... existing variants ...

    /// The workflow has suspended (waiting for a timer or signal).
    /// This is not a user-facing error -- it's an internal control flow signal
    /// that tells the worker to drop the async task.
    #[error("workflow suspended")]
    Suspended,
}
```

## Design Notes

- **Suspension drops the async task entirely.** This is the critical design choice. The workflow does not hold a tokio task while sleeping for hours. It becomes purely rows in SQLite. The timer poller (Task 18) will wake it up when the timer fires.

- **`fire_at <= now` check**: If the engine was down when the timer should have fired, the timer is immediately completed. This prevents unnecessary suspension and immediate re-wakeup.

- **Journal entry recorded before timer insertion**: If the process crashes between these two writes, recovery will find the incomplete sleep journal entry. The re-execution will detect the entry exists with `completed_at = NULL` and re-insert the timer (using `INSERT OR IGNORE` semantics on the `UNIQUE(workflow_id, seq)` constraint).

- **The `DurableError::Suspended` variant is internal.** It should not be exposed to users. The `#[durable]` macro or the worker can filter it out. From the user's perspective, `ctx.sleep()` simply returns `Ok(())` after the duration elapses.

## Acceptance Criteria

- [ ] `ctx.sleep()` creates a journal entry with type `Sleep` and metadata containing `fire_at`
- [ ] `ctx.sleep()` inserts a row into the `timers` table with correct `fire_at`
- [ ] `ctx.sleep()` updates workflow status to `SUSPENDED` and releases the lock
- [ ] `ctx.sleep()` returns `DurableError::Suspended` to the worker
- [ ] Worker handles `Suspended` error by cleanly dropping the async task
- [ ] Replay of a completed sleep returns `Ok(())` immediately without I/O
- [ ] Replay of an incomplete sleep (timer not yet fired) results in re-suspension
- [ ] Non-determinism detected if entry type at seq position is not `Sleep`
- [ ] If `fire_at <= now` at creation time, timer completes immediately (no suspension)
- [ ] Timer table `UNIQUE(workflow_id, seq)` constraint prevents duplicate timers
- [ ] Unit tests with mock backend: sleep creation, replay completed, replay incomplete
- [ ] Unit tests: immediate fire when already due
- [ ] Integration test: create workflow, sleep, verify SUSPENDED status in DB
