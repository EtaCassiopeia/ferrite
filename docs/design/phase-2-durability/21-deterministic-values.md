# Task 21: Deterministic Values (ctx.now, ctx.random, ctx.uuid)

**Phase**: 2 - Durability Features
**Depends on**: Phase 1 complete (specifically Tasks 08, 09)
**Blocks**: 31 (Saga example), 32 (Human-in-the-loop example)
**Estimated size**: Medium PR

---

## Objective

Implement `ctx.now()`, `ctx.random()`, and `ctx.uuid()` -- three journaled side effects that provide deterministic values. On first execution, each captures the real system value (current time, random number, UUID) and records it in the journal. On replay, the recorded value is returned without consulting the system. This guarantees that workflow code always sees the same values regardless of when or how many times it is replayed.

## What to Implement

### 1. `ctx.now()` -- Deterministic Timestamp

```
ctx.now():
  |
  +-- 1. Increment step counter (seq = N)
  |
  +-- 2. Replay check
  |     if journal[N] exists:
  |       return deserialize(journal[N].output) as DateTime<Utc>
  |
  +-- 3. First execution
  |     let now = Utc::now();  // actual system clock
  |     Record in journal:
  |       INSERT INTO journal (workflow_id, seq, entry_type, step_name,
  |                            started_at, completed_at, output)
  |       VALUES (wf_id, N, "side_effect", "now", now_ms, now_ms,
  |               serialize(now))
  |     return now
  |
  +-- On replay: always returns the SAME timestamp that was recorded.
      The system clock is NOT consulted.
```

```rust
impl Ctx {
    /// Get the current timestamp deterministically. On first execution,
    /// captures the real system time. On replay, returns the recorded value.
    ///
    /// NEVER use `Utc::now()` or `SystemTime::now()` directly in workflow code.
    /// Those produce different values on replay, breaking determinism.
    pub async fn now(&self) -> Result<DateTime<Utc>> {
        self.deterministic_value("now", || {
            Utc::now()
        }).await
    }
}
```

### 2. `ctx.random()` -- Deterministic Random Number

```
ctx.random():
  |
  +-- Same pattern as ctx.now()
  |  On first execution: generate a random u64, record it
  |  On replay: return the recorded value
  |
  +-- Why not use a seeded PRNG without journaling?
      1. If the PRNG algorithm changes (library update), values change.
      2. If the number of ctx.random() calls changes (code change), values shift.
      3. Journaling makes the value independent of PRNG implementation
         and call order.
```

```rust
impl Ctx {
    /// Generate a deterministic random u64. On first execution, generates
    /// a truly random value. On replay, returns the recorded value.
    ///
    /// NEVER use `rand::random()` or `thread_rng()` directly in workflow code.
    pub async fn random(&self) -> Result<u64> {
        self.deterministic_value("random", || {
            rand::random::<u64>()
        }).await
    }
}
```

### 3. `ctx.uuid()` -- Deterministic UUID

```
ctx.uuid():
  |
  +-- Same pattern
  |  On first execution: Uuid::new_v4(), record it
  |  On replay: return the recorded UUID
  |
  +-- NEVER use Uuid::new_v4() directly in workflow code.
      Direct UUID generation produces different values on replay.
```

```rust
impl Ctx {
    /// Generate a deterministic UUID v4. On first execution, generates
    /// a real UUID. On replay, returns the recorded value.
    ///
    /// NEVER use `Uuid::new_v4()` directly in workflow code.
    pub async fn uuid(&self) -> Result<Uuid> {
        self.deterministic_value("uuid", || {
            Uuid::new_v4()
        }).await
    }
}
```

### 4. Shared Implementation: `deterministic_value()`

All three methods follow the same pattern. Extract a shared helper:

```rust
impl Ctx {
    /// Internal helper for journaled deterministic values.
    /// On first execution: calls the generator, records the result.
    /// On replay: returns the recorded result.
    async fn deterministic_value<T>(
        &self,
        name: &str,
        generator: impl FnOnce() -> T,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
    {
        let mut journal = self.journal.lock().await;
        let seq = journal.step_counter;
        journal.step_counter += 1;

        // Replay check
        if seq < journal.entries.len() as u64 {
            let entry = &journal.entries[seq as usize];

            // Validate entry type
            if entry.entry_type != JournalEntryType::SideEffect {
                return Err(DurableError::NonDeterminism {
                    seq,
                    expected: format!("{:?}({})", entry.entry_type,
                        entry.step_name.as_deref().unwrap_or("?")),
                    actual: format!("SideEffect({})", name),
                    hint: "Workflow code has changed. Use ctx.version() \
                           to handle evolution.".to_string(),
                });
            }

            // Return cached value
            if let Some(output) = &entry.output {
                let value: T = deserialize(output)?;
                tracing::debug!(
                    workflow_id = %self.workflow_id,
                    step = name,
                    seq = seq,
                    "replayed deterministic value from journal"
                );
                return Ok(value);
            }

            // Entry exists but no output -- should not happen for side effects
            // Fall through to re-execute
        }

        // Drop journal lock before I/O
        drop(journal);

        // First execution: generate the real value
        let value = generator();
        let now = now_millis();

        // Record in journal as a completed entry (side effects complete immediately)
        let output = serialize(&value)?;
        let entry = JournalEntry {
            seq,
            entry_type: JournalEntryType::SideEffect,
            step_name: Some(name.to_string()),
            started_at: Some(now),
            completed_at: Some(now),  // immediately completed
            output: Some(output),
            error: None,
            metadata: None,
            trace_context: None,
        };
        self.backend.append_journal_entry(&self.workflow_id, &entry).await?;

        Ok(value)
    }
}
```

### 5. Additional Convenience: `ctx.random_range()`

Optionally, provide a range-based random helper:

```rust
impl Ctx {
    /// Generate a deterministic random number in the range [min, max).
    pub async fn random_range(&self, min: u64, max: u64) -> Result<u64> {
        let raw = self.random().await?;
        Ok(min + (raw % (max - min)))
    }
}
```

### 6. Usage Examples

```rust
#[durable]
async fn example_workflow(ctx: &Ctx, input: String) -> Result<String> {
    // Deterministic timestamp -- same value on every replay
    let created_at = ctx.now().await?;

    // Deterministic UUID -- same value on every replay
    let order_id = ctx.uuid().await?;

    // Deterministic random -- same value on every replay
    let shard = ctx.random().await? % 16;

    // These values are now safe to use in control flow
    let result = ctx.run("process", || async move {
        process_order(order_id, shard, created_at).await
    }).await?;

    Ok(result)
}
```

### 7. What Happens If You Don't Use These

```rust
// WRONG: Non-deterministic. Different value on each replay.
let now = Utc::now();
if now.hour() < 12 {
    ctx.run("morning_path", ...).await?;
} else {
    ctx.run("afternoon_path", ...).await?;
}
// On replay, the hour may be different, causing a different branch
// to be taken, leading to a NonDeterminism error.

// CORRECT: Deterministic. Same value on every replay.
let now = ctx.now().await?;
if now.hour() < 12 {
    ctx.run("morning_path", ...).await?;
} else {
    ctx.run("afternoon_path", ...).await?;
}
```

## Design Notes

- **Side effects are completed immediately.** Unlike `ctx.run()` where the closure might take time, deterministic values are generated and recorded in a single journal write. The entry has both `started_at` and `completed_at` set on creation.

- **Each call is a journal entry.** This is intentional. Even though it means more journal entries, it guarantees perfect reproducibility regardless of generator implementation changes. A seeded PRNG approach would be fragile -- if the PRNG algorithm or the call ordering changes between versions, all downstream values shift.

- **`ctx.now()` is async** because it needs to write to the journal. This is a deviation from Temporal (where `workflow.Now()` is synchronous) but is consistent with ferrite's async-first design.

- **`SideEffect` entry type** is shared by all three methods. The `step_name` field distinguishes them ("now", "random", "uuid"). This keeps the journal entry type enum small.

## Acceptance Criteria

- [ ] `ctx.now()` returns `DateTime<Utc>` from system clock on first execution
- [ ] `ctx.now()` returns the recorded timestamp on replay (system clock not consulted)
- [ ] `ctx.random()` returns a random `u64` on first execution
- [ ] `ctx.random()` returns the recorded value on replay
- [ ] `ctx.uuid()` returns a `Uuid` v4 on first execution
- [ ] `ctx.uuid()` returns the recorded UUID on replay
- [ ] All three methods create journal entries with type `SideEffect`
- [ ] Journal entries are completed immediately (started_at and completed_at both set)
- [ ] Non-determinism detected if entry type at seq position is not `SideEffect`
- [ ] `deterministic_value()` helper works correctly for arbitrary serializable types
- [ ] Unit tests: first execution records value, second call (replay) returns same value
- [ ] Unit tests: non-determinism error if entry type mismatch
- [ ] Integration test: workflow with ctx.now(), kill process, restart, verify same timestamp
- [ ] Integration test: workflow with ctx.uuid(), verify same UUID after replay
