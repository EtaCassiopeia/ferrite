# Task 19: Signal System -- ctx.signal() and Inbox

**Phase**: 2 - Durability Features
**Depends on**: Phase 1 complete (specifically Tasks 07, 08, 09)
**Blocks**: 20 (External signal delivery), 23 (Child workflows), 25 (Continue-as-new)
**Estimated size**: Large PR

---

## Objective

Implement `ctx.signal()` -- the mechanism for a workflow to wait for an external event (signal). When a workflow calls `ctx.signal("event_name")`, it records a journal entry, checks the inbox for a matching signal, and either returns the signal payload immediately (if already buffered) or suspends the workflow until the signal arrives. Signals enable human-in-the-loop patterns, inter-workflow communication, and external event integration.

## What to Implement

### 1. Inbox Table (verify exists from Task 05)

```sql
CREATE TABLE inbox (
    id              INTEGER PRIMARY KEY,    -- autoincrement for FIFO ordering
    workflow_id     TEXT NOT NULL,
    event_type      TEXT NOT NULL,          -- 'signal', 'timer_fired', 'child_completed', 'cancellation'
    event_name      TEXT,                   -- signal name or child workflow ID
    payload         BLOB NOT NULL,          -- serialized event data
    visible_after   INTEGER,               -- epoch millis (for delayed delivery)
    created_at      INTEGER NOT NULL,       -- epoch millis
    consumed        INTEGER NOT NULL DEFAULT 0  -- 1 = already consumed by workflow
);

CREATE INDEX idx_inbox_pending ON inbox(workflow_id, event_type, event_name)
    WHERE consumed = 0;
```

### 2. Backend Methods for Inbox

Add to the `Backend` trait (or verify from Task 04):

```rust
/// Insert a signal into a workflow's inbox.
fn send_signal<'a>(
    &'a self,
    workflow_id: &'a str,
    event_type: &'a str,
    event_name: &'a str,
    payload: &'a [u8],
) -> BoxFuture<'a, Result<()>>;

/// Poll inbox for a matching unconsumed signal. Returns the oldest match (FIFO).
/// If found, marks it as consumed (consumed = 1) and returns the payload.
fn consume_signal<'a>(
    &'a self,
    workflow_id: &'a str,
    event_type: &'a str,
    event_name: &'a str,
) -> BoxFuture<'a, Result<Option<Vec<u8>>>>;
```

### 3. SQLite Backend Inbox Implementation

```rust
impl Backend for SqliteBackend {
    fn send_signal<'a>(
        &'a self,
        workflow_id: &'a str,
        event_type: &'a str,
        event_name: &'a str,
        payload: &'a [u8],
    ) -> BoxFuture<'a, Result<()>> {
        let wf_id = workflow_id.to_string();
        let evt_type = event_type.to_string();
        let evt_name = event_name.to_string();
        let data = payload.to_vec();

        Box::pin(async move {
            let now = now_millis();
            self.write_conn.call(move |conn| {
                conn.execute(
                    "INSERT INTO inbox (workflow_id, event_type, event_name,
                                        payload, created_at, consumed)
                     VALUES (?1, ?2, ?3, ?4, ?5, 0)",
                    params![wf_id, evt_type, evt_name, data, now as i64],
                )?;
                Ok(())
            }).await?;
            Ok(())
        })
    }

    fn consume_signal<'a>(
        &'a self,
        workflow_id: &'a str,
        event_type: &'a str,
        event_name: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>>> {
        let wf_id = workflow_id.to_string();
        let evt_type = event_type.to_string();
        let evt_name = event_name.to_string();

        Box::pin(async move {
            // Must use write connection for SELECT + UPDATE atomicity
            self.write_conn.call(move |conn| {
                let tx = conn.transaction()?;

                // Find oldest unconsumed matching signal (FIFO via ORDER BY id ASC)
                let result: Option<(i64, Vec<u8>)> = tx.query_row(
                    "SELECT id, payload FROM inbox
                     WHERE workflow_id = ?1
                       AND event_type = ?2
                       AND event_name = ?3
                       AND consumed = 0
                     ORDER BY id ASC
                     LIMIT 1",
                    params![wf_id, evt_type, evt_name],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                ).optional()?;

                match result {
                    Some((id, payload)) => {
                        // Mark as consumed
                        tx.execute(
                            "UPDATE inbox SET consumed = 1 WHERE id = ?1",
                            params![id],
                        )?;
                        tx.commit()?;
                        Ok(Some(payload))
                    }
                    None => {
                        tx.commit()?;
                        Ok(None)
                    }
                }
            }).await.map_err(Into::into)
        })
    }
}
```

### 4. `ctx.signal()` Implementation

```
ctx.signal::<bool>("approval_needed")
  |
  +-- 1. Get sequence number
  |     let seq = self.step_counter;
  |     self.step_counter += 1;
  |
  +-- 2. Check if replaying
  |     if seq < self.journal.len():
  |       let entry = &self.journal[seq];
  |       validate: entry.entry_type == "signal"
  |       if entry.completed_at.is_some():
  |         return Ok(deserialize(entry.output))
  |       // Entry exists but not completed -- signal not yet received
  |       // Fall through to inbox check
  |
  +-- 3. Record signal-wait entry in journal (if first execution)
  |     INSERT INTO journal (workflow_id, seq, entry_type, step_name, started_at)
  |     VALUES (wf_id, seq, "signal", "approval_needed", now())
  |
  +-- 4. Poll inbox for already-delivered signal
  |     SELECT id, payload FROM inbox
  |     WHERE workflow_id = wf_id
  |       AND event_type = "signal"
  |       AND event_name = "approval_needed"
  |       AND consumed = 0
  |     ORDER BY id ASC  -- FIFO
  |     LIMIT 1
  |     |
  |     +-- Found:
  |     |   UPDATE inbox SET consumed = 1 WHERE id = ?
  |     |   UPDATE journal SET completed_at=now(), output=payload
  |     |     WHERE workflow_id=wf_id AND seq=seq
  |     |   return Ok(deserialize(payload))
  |     |
  |     +-- Not found:
  |         Suspend workflow (same mechanism as ctx.sleep)
  |         UPDATE workflows SET status = 'SUSPENDED', locked_by = NULL
  |         return Err(DurableError::Suspended)
```

```rust
impl Ctx {
    pub async fn signal<T>(&self, name: &str) -> Result<T>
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
            if entry.entry_type != JournalEntryType::Signal {
                return Err(DurableError::NonDeterminism {
                    seq,
                    expected: format!("{:?}({})", entry.entry_type,
                        entry.step_name.as_deref().unwrap_or("?")),
                    actual: format!("Signal({})", name),
                    hint: "Workflow code has changed. Use ctx.version() \
                           to handle evolution.".to_string(),
                });
            }

            // If completed, signal was already received and consumed
            if entry.completed_at.is_some() {
                if let Some(output) = &entry.output {
                    let value: T = deserialize(output)?;
                    tracing::debug!(
                        workflow_id = %self.workflow_id,
                        signal = name,
                        seq = seq,
                        "replayed completed signal from journal"
                    );
                    return Ok(value);
                }
            }

            // Entry exists but not completed -- fall through to inbox check
        }

        // Drop journal lock before I/O
        drop(journal);

        let now = now_millis();

        // Record signal-wait journal entry (if not already recorded)
        // Use INSERT OR IGNORE to handle re-entry after crash
        let entry = JournalEntry {
            seq,
            entry_type: JournalEntryType::Signal,
            step_name: Some(name.to_string()),
            started_at: Some(now),
            completed_at: None,
            output: None,
            error: None,
            metadata: None,
            trace_context: None,
        };
        self.backend.append_journal_entry(&self.workflow_id, &entry).await?;

        // Check inbox for already-delivered signal
        let signal_payload = self.backend.consume_signal(
            &self.workflow_id,
            "signal",
            name,
        ).await?;

        match signal_payload {
            Some(payload) => {
                // Signal found in inbox -- complete the journal entry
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
                // Signal not found -- suspend the workflow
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

### 5. Signal Buffering Behavior

Signals can arrive before the workflow reaches the `ctx.signal()` call. This works because the signal is stored in the inbox table. The timeline:

```
T0: engine.signal("order-123", "approval", true)
    -> INSERT INTO inbox (workflow_id="order-123", event_type="signal",
                          event_name="approval", payload=serialize(true))

T1: Workflow starts, executes ctx.run("prepare", ...)

T2: Workflow calls ctx.signal::<bool>("approval")
    -> CHECK inbox WHERE workflow_id="order-123" AND event_name="approval" AND consumed=0
    -> FOUND! (the signal from T0)
    -> Mark consumed, complete journal entry, return true
    -> No suspension needed
```

### 6. Multiple Signals with Same Name (FIFO)

```
engine.signal("wf", "event", "first")   -> inbox id=1
engine.signal("wf", "event", "second")  -> inbox id=2

ctx.signal("event")  -> consumes id=1, returns "first"
ctx.signal("event")  -> consumes id=2, returns "second"
```

This is guaranteed by `ORDER BY id ASC` in the consume query, since `id` is autoincrement.

## Design Notes

- **Consume uses the write connection.** The SELECT + UPDATE must be atomic to prevent two concurrent consumers from reading the same signal. Using a transaction on the write connection ensures this.

- **Signal payload is stored as-is in the journal.** When the signal is consumed, its serialized payload is copied directly into `journal.output`. This means the journal entry contains the exact bytes from the inbox, avoiding an unnecessary deserialize-serialize round trip.

- **Suspension mechanism is identical to `ctx.sleep()`.** Both return `DurableError::Suspended` and the worker handles them the same way. This keeps the worker simple.

- **The `event_type` field** distinguishes signals from other inbox events (timer_fired, child_completed, cancellation). This task only handles `event_type = "signal"`. Other types are handled in Tasks 18, 23, and 29.

## Acceptance Criteria

- [ ] `ctx.signal()` creates a journal entry with type `Signal` and step_name = signal name
- [ ] `ctx.signal()` checks inbox for matching unconsumed signal
- [ ] If signal found in inbox: consumed, journal completed, payload returned
- [ ] If signal not found: workflow suspends with `SUSPENDED` status
- [ ] Replay of completed signal returns cached payload without I/O
- [ ] Replay of incomplete signal (not yet received) re-checks inbox
- [ ] Signal consumption is FIFO per (workflow_id, event_name)
- [ ] Multiple signals with same name are consumed in order
- [ ] Buffered signals (arrived before workflow reaches ctx.signal()) are consumed immediately
- [ ] Non-determinism detected if entry type at seq position is not `Signal`
- [ ] Consume operation is atomic (no double-consumption)
- [ ] Unit tests with mock backend: signal found, signal not found, replay
- [ ] Unit tests: FIFO ordering with multiple signals
- [ ] Integration test: signal arrives before workflow reaches ctx.signal()
- [ ] Integration test: workflow suspends, signal delivered later, workflow resumes
