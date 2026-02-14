# Task 22: Non-Determinism Detection

**Phase**: 2 - Durability Features
**Depends on**: Phase 1 complete (specifically Tasks 08, 09)
**Blocks**: 31 (Saga example), 32 (Human-in-the-loop example)
**Estimated size**: Medium PR

---

## Objective

Implement comprehensive non-determinism detection that catches workflow code changes which would break replay. The system validates entry types strictly (mismatch = fatal error) and step names with warnings (mismatch = logged warning). Error messages include the sequence number, expected vs actual entry, and a hint about using `ctx.version()` to handle workflow evolution.

## What to Implement

### 1. Validation During Replay

When any `ctx.*` method is called and the journal has an entry at the current sequence number, the system validates that the code is producing the same sequence of operations as the original execution:

```
ctx.run("charge_payment", ...) at step_counter=3, replaying:
  |
  +-- let expected = &self.journal[3];
  |
  +-- Check 1: entry type matches (STRICT -- error on mismatch)
  |   if expected.entry_type != "run":
  |     return Err(NonDeterminism {
  |       seq: 3,
  |       expected: "Sleep(sleep_3600s)",
  |       actual: "Run(charge_payment)",
  |       hint: "The workflow code has changed in a way that alters the
  |              execution order. Use ctx.version() to handle evolution."
  |     })
  |
  +-- Check 2: step name matches (WARNING -- log, do not error)
      if expected.step_name != Some("charge_payment"):
        warn!("Step name mismatch at seq 3: expected {:?}, got 'charge_payment'.
               Step names are for debugging; renaming a step is safe but may
               indicate unintended changes.", expected.step_name)
```

### 2. The NonDeterminism Error Type

```rust
/// Error returned when the workflow code produces a different sequence of
/// operations than what was recorded in the journal.
#[derive(Debug, Clone)]
pub struct DetectedNonDeterminism {
    /// The journal sequence number where the mismatch was detected.
    pub seq: u64,

    /// What the journal expected at this position.
    /// Format: "EntryType(step_name)" e.g. "Run(charge_payment)", "Sleep(sleep_3600s)"
    pub expected: String,

    /// What the workflow code actually produced at this position.
    /// Same format as `expected`.
    pub actual: String,

    /// A hint for the developer on how to fix the issue.
    pub hint: String,
}

impl std::fmt::Display for DetectedNonDeterminism {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Non-determinism detected at journal seq {}: \
             expected {}, got {}. {}",
            self.seq, self.expected, self.actual, self.hint
        )
    }
}

impl std::error::Error for DetectedNonDeterminism {}
```

Add it as a variant of `DurableError`:

```rust
pub enum DurableError {
    // ... existing variants ...

    /// The workflow code has changed in a way that breaks replay.
    #[error("{0}")]
    NonDeterminism(DetectedNonDeterminism),
}
```

### 3. Centralized Validation Function

Extract validation logic into a reusable function used by `ctx.run()`, `ctx.sleep()`, `ctx.signal()`, `ctx.child()`, `ctx.version()`, and all deterministic value methods:

```rust
/// Validate that the journal entry at the given sequence matches
/// the expected entry type. Returns Ok if valid, Err if non-deterministic.
fn validate_replay_entry(
    entry: &JournalEntry,
    expected_type: JournalEntryType,
    actual_step_name: &str,
) -> Result<()> {
    // Strict validation: entry type must match exactly
    if entry.entry_type != expected_type {
        return Err(DurableError::NonDeterminism(DetectedNonDeterminism {
            seq: entry.seq,
            expected: format_entry_description(&entry.entry_type, &entry.step_name),
            actual: format_entry_description(&expected_type, &Some(actual_step_name.to_string())),
            hint: build_hint(&entry.entry_type, &expected_type),
        }));
    }

    // Warning validation: step name should match (but not fatal)
    if let Some(ref journal_name) = entry.step_name {
        if journal_name != actual_step_name {
            tracing::warn!(
                seq = entry.seq,
                journal_name = %journal_name,
                code_name = actual_step_name,
                "Step name mismatch at seq {}. This is safe (step names are \
                 for debugging) but may indicate unintended code changes.",
                entry.seq,
            );
        }
    }

    Ok(())
}

fn format_entry_description(
    entry_type: &JournalEntryType,
    step_name: &Option<String>,
) -> String {
    let name = step_name.as_deref().unwrap_or("?");
    format!("{:?}({})", entry_type, name)
}
```

### 4. Context-Specific Hints

The hint message should help developers fix the issue:

```rust
fn build_hint(
    journal_type: &JournalEntryType,
    code_type: &JournalEntryType,
) -> String {
    let base = "The workflow code has changed in a way that alters the \
                execution order.";

    let specific = match (journal_type, code_type) {
        // Step was removed
        (JournalEntryType::Run, _) => {
            " It looks like a ctx.run() step was removed or reordered. \
              Use ctx.version() to conditionally skip steps for old workflows."
        }
        // Step was added
        (_, JournalEntryType::Run) => {
            " It looks like a ctx.run() step was added. Use ctx.version() \
              to conditionally add steps only for new workflows."
        }
        // Sleep was removed/added
        (JournalEntryType::Sleep, _) | (_, JournalEntryType::Sleep) => {
            " A ctx.sleep() call was added or removed. Use ctx.version() \
              to handle this change."
        }
        // Signal was removed/added
        (JournalEntryType::Signal, _) | (_, JournalEntryType::Signal) => {
            " A ctx.signal() call was added or removed. Use ctx.version() \
              to handle this change."
        }
        // Generic
        _ => {
            " Use ctx.version() to handle workflow code evolution, or \
              use ctx.continue_as_new() to restart with a fresh journal."
        }
    };

    format!("{}{}", base, specific)
}
```

### 5. Integration with Existing ctx Methods

Update all `ctx.*` methods to use the centralized validation. Example for `ctx.run()`:

```rust
impl Ctx {
    pub async fn run<T, F, Fut>(&self, name: &str, op: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let mut journal = self.journal.lock().await;
        let seq = journal.step_counter;
        journal.step_counter += 1;

        // Replay check
        if seq < journal.entries.len() as u64 {
            let entry = &journal.entries[seq as usize];

            // Validate determinism
            validate_replay_entry(entry, JournalEntryType::Run, name)?;

            // Return cached result if completed
            if entry.completed_at.is_some() {
                // ... return cached ...
            }
            // ... fall through to execution ...
        }
        // ... rest of implementation ...
    }
}
```

### 6. Non-Determinism Scenarios

Here are the scenarios the detection must handle:

```
Scenario 1: Step removed
  Original: [run("a"), run("b"), run("c")]
  Modified: [run("a"), run("c")]
  At seq=1: journal says run("b"), code says run("c") -> ERROR

Scenario 2: Step added
  Original: [run("a"), run("c")]
  Modified: [run("a"), run("b"), run("c")]
  At seq=1: journal says run("c"), code says run("b") -> ERROR

Scenario 3: Step type changed
  Original: [run("step"), sleep(30s)]
  Modified: [run("step"), run("other")]
  At seq=1: journal says sleep, code says run -> ERROR

Scenario 4: Step renamed (safe)
  Original: [run("old_name")]
  Modified: [run("new_name")]
  At seq=0: entry_type matches (both Run), step_name differs -> WARNING only

Scenario 5: Conditional step
  Original: [run("a"), run("b")]  (condition was true)
  Modified: [run("a")]            (condition now false, "b" skipped)
  At seq=1: journal has run("b") but code is done -> the workflow completes
            before consuming all journal entries. This is NOT detected as
            an error -- it's safe because no entry was mismatched.

Scenario 6: Properly versioned change
  Original: [run("a"), run("c")]
  Modified: [run("a"), version("add_b"), run("c")]
  At seq=1: journal says run("c"), code says version("add_b") -> ERROR
  FIX: Use ctx.version() BEFORE any changes:
  Modified: [version("add_b"), run("a"), run("b"), run("c")]
  At seq=0: journal says run("a"), code says version -> must plan carefully
```

### 7. Workflow Status on Non-Determinism

When a non-determinism error is detected:

```rust
// In the worker:
Err(DurableError::NonDeterminism(details)) => {
    tracing::error!(
        workflow_id = %workflow_id,
        seq = details.seq,
        expected = %details.expected,
        actual = %details.actual,
        "non-determinism detected"
    );

    // Mark workflow as FAILED with the non-determinism error
    backend.update_workflow(workflow_id, WorkflowUpdate {
        status: Some(WorkflowStatus::Failed),
        error: Some(serialize(&details)?),
        completed_at: Some(now_millis()),
        locked_by: Some(None),
        ..Default::default()
    }).await?;
}
```

## Design Notes

- **Entry type validation is strict.** A mismatch is always a fatal error. This catches the most dangerous changes (adding/removing steps, changing step types).

- **Step name validation is a warning only.** This allows renaming steps for clarity without breaking in-flight workflows. Step names are primarily for debugging and observability, not for correctness.

- **The hint system is important for developer experience.** Non-determinism errors can be confusing ("why does the engine think my code changed?"). Context-specific hints guide developers toward the correct fix (usually `ctx.version()`).

- **Workflows that fail due to non-determinism are marked FAILED.** They do not retry automatically because the same error will occur on every replay. The developer must fix the code (using `ctx.version()`) or terminate the workflow.

## Acceptance Criteria

- [ ] Entry type mismatch at any seq position returns `DurableError::NonDeterminism`
- [ ] Error includes seq number, expected entry description, actual entry description
- [ ] Error includes a context-specific hint about using `ctx.version()`
- [ ] Step name mismatch logs a warning but does NOT return an error
- [ ] `validate_replay_entry()` is used by all ctx methods (run, sleep, signal, child, version, side_effect)
- [ ] Workflow is marked FAILED when non-determinism is detected
- [ ] DetectedNonDeterminism has Display and Error implementations
- [ ] Hints vary based on the type of mismatch (run removed, sleep added, etc.)
- [ ] Test: run step removed -> NonDeterminism error with correct seq and hint
- [ ] Test: step type changed (run -> sleep) -> NonDeterminism error
- [ ] Test: step name changed -> warning logged, no error
- [ ] Test: step added in the middle -> NonDeterminism error
- [ ] Test: error message format is clear and actionable
- [ ] Test: workflow fails with FAILED status on non-determinism
