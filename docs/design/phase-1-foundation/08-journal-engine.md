# Task 08: Journal Engine

**Phase**: 1 - Foundation
**Depends on**: 04 (Backend trait)
**Blocks**: 09 (Ctx type)
**Estimated size**: Medium PR

---

## Objective

Implement the journal engine -- the logic layer between Ctx and the Backend that manages journal entries, replay decisions, and step sequencing.

## What to Implement

### `ferrite-core/src/journal.rs`

#### JournalState

Holds the in-memory state of a workflow's journal during execution:

```rust
pub struct JournalState {
    workflow_id: String,
    entries: Vec<JournalEntry>,   // loaded from backend on start
    step_counter: u64,            // monotonic, incremented on every ctx operation
    replay_cursor: usize,         // index into entries for replay
}
```

#### Core Methods

**`next_step()`** -- called by every `ctx.run()`, `ctx.sleep()`, `ctx.signal()`:

```rust
pub fn next_step(&mut self) -> (u64, Option<&JournalEntry>) {
    let seq = self.step_counter;
    self.step_counter += 1;

    let entry = if seq < self.entries.len() as u64 {
        Some(&self.entries[seq as usize])
    } else {
        None
    };

    (seq, entry)
}
```

**`is_replaying()`**:
```rust
pub fn is_replaying(&self) -> bool {
    self.step_counter <= self.entries.len() as u64
}
```

**`replay_or_execute()`** -- the core algorithm:

```rust
pub enum ReplayDecision<T> {
    /// Entry exists and is completed. Return the cached result.
    Cached(Result<T>),
    /// Entry exists but is not completed (crash mid-step). Re-execute.
    ReExecute { seq: u64 },
    /// No entry exists. First execution.
    FirstExecution { seq: u64 },
}

pub fn replay_or_execute<T: DeserializeOwned>(
    &mut self,
    expected_type: JournalEntryType,
    step_name: &str,
) -> Result<ReplayDecision<T>> {
    let seq = self.step_counter;
    self.step_counter += 1;

    // Check if we have a journal entry for this step
    if let Some(entry) = self.entries.get(seq as usize) {
        // Validate determinism: entry type must match
        if entry.entry_type != expected_type {
            return Err(DurableError::NonDeterminism {
                seq,
                expected: format!("{:?}({})", entry.entry_type,
                    entry.step_name.as_deref().unwrap_or("?")),
                actual: format!("{:?}({step_name})", expected_type),
            });
        }

        // Step name mismatch is a warning, not an error
        if entry.step_name.as_deref() != Some(step_name) {
            tracing::warn!(
                seq,
                expected = ?entry.step_name,
                actual = step_name,
                "step name mismatch during replay (non-fatal)"
            );
        }

        // Check if the entry is completed
        if entry.completed_at.is_some() {
            if let Some(ref output) = entry.output {
                let value: T = deserialize(output)?;
                return Ok(ReplayDecision::Cached(Ok(value)));
            }
            if let Some(ref error) = entry.error {
                let err: DurableError = deserialize(error)?;
                return Ok(ReplayDecision::Cached(Err(err)));
            }
        }

        // Entry exists but not completed (crash mid-step)
        return Ok(ReplayDecision::ReExecute { seq });
    }

    // No entry exists
    Ok(ReplayDecision::FirstExecution { seq })
}
```

**`load()`** -- initialize journal state:

```rust
pub async fn load(
    workflow_id: &str,
    backend: &dyn Backend,
    snapshot_seq: Option<u64>,
) -> Result<JournalState> {
    let entries = backend.load_journal(workflow_id, snapshot_seq).await?;
    let step_counter = snapshot_seq.unwrap_or(0);

    Ok(JournalState {
        workflow_id: workflow_id.to_string(),
        entries,
        step_counter,
        replay_cursor: 0,
    })
}
```

### Design Notes

- The journal engine does NOT own the backend. It receives results from and delegates writes to the Backend via the Ctx (which holds `Arc<dyn Backend>`).
- `replay_or_execute()` is the central decision point. Every `ctx.*` call goes through this.
- Step name validation is a warning, not an error. This allows renaming steps without breaking in-flight workflows. Only `entry_type` is strictly validated.
- The `ReplayDecision` enum makes the three-way branching explicit and prevents callers from accidentally mixing up replay and execution paths.

## Acceptance Criteria

- [ ] `JournalState` correctly tracks step counter and replay cursor
- [ ] `replay_or_execute()` returns `Cached` for completed entries
- [ ] `replay_or_execute()` returns `ReExecute` for incomplete entries (crash mid-step)
- [ ] `replay_or_execute()` returns `FirstExecution` when no entry exists
- [ ] Non-determinism detected when entry type doesn't match
- [ ] Step name mismatch produces a warning, not an error
- [ ] `load()` correctly initializes from backend with optional snapshot_seq
- [ ] Unit tests: replay completed journal (all Cached)
- [ ] Unit tests: replay with last entry incomplete (ReExecute)
- [ ] Unit tests: replay with extra steps beyond journal (FirstExecution)
- [ ] Unit tests: non-determinism detection
- [ ] Unit tests: step name mismatch warning (should not error)
