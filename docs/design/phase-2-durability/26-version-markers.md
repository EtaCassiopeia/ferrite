# Task 26: Version Markers

**Phase**: 2 - Durability Features
**Depends on**: Phase 1 complete (specifically Tasks 08, 09)
**Blocks**: 31 (Saga example), 32 (Human-in-the-loop example)
**Estimated size**: Medium PR

---

## Objective

Implement `ctx.version()` -- the mechanism for safely evolving workflow code without breaking in-flight workflows. When called, it records a version marker in the journal. On first execution, it records `max_version`. On replay, it returns the recorded version. The caller branches on the returned version to conditionally execute or skip steps. This enables adding, removing, or changing steps while maintaining backward compatibility with workflows that started on an older code version.

## What to Implement

### 1. `ctx.version()` Flow

```
ctx.version("add_fraud_check", min_version=1, max_version=2):
  |
  +-- 1. Increment step counter (seq = N)
  |
  +-- 2. Replay check
  |     if journal[N] exists:
  |       let recorded_version = deserialize(journal[N].output) as u32;
  |       if recorded_version < min_version:
  |         ERROR: version too old, workflow needs migration
  |       return recorded_version;
  |
  +-- 3. First execution (no journal entry at seq N)
  |     Record max_version as the version marker:
  |     INSERT INTO journal (workflow_id, seq, entry_type, step_name,
  |                          started_at, completed_at, output)
  |     VALUES ("wf", N, "version", "add_fraud_check", now(), now(),
  |             serialize(max_version))
  |     return max_version
  |
  +-- 4. The caller branches on the returned version:
        let v = ctx.version("add_fraud_check", 1, 2);
        if v >= 2 {
          ctx.run("fraud_check", || check_fraud()).await?;
        }
```

### 2. `ctx.version()` Implementation

```rust
impl Ctx {
    /// Record a version marker for workflow code evolution.
    ///
    /// - `change_id`: A unique identifier for this code change (human-readable).
    /// - `min_version`: The minimum version this code still supports. If the
    ///   recorded version is below this, a VersionTooOld error is returned.
    /// - `max_version`: The version to record for new workflows. Must be >= min_version.
    ///
    /// Returns the recorded version number. The caller branches on this:
    /// ```rust
    /// let v = ctx.version("add_fraud_check", 1, 2).await?;
    /// if v >= 2 {
    ///     ctx.run("fraud_check", || check_fraud()).await?;
    /// }
    /// ```
    ///
    /// On first execution: records `max_version`.
    /// On replay of old workflow: returns the version that was recorded
    /// when the workflow first executed this point (may be < max_version).
    pub async fn version(
        &self,
        change_id: &str,
        min_version: u32,
        max_version: u32,
    ) -> Result<u32> {
        assert!(
            max_version >= min_version,
            "max_version ({}) must be >= min_version ({})",
            max_version, min_version
        );

        let mut journal = self.journal.lock().await;
        let seq = journal.step_counter;
        journal.step_counter += 1;

        // Replay check
        if seq < journal.entries.len() as u64 {
            let entry = &journal.entries[seq as usize];

            // Validate entry type
            validate_replay_entry(entry, JournalEntryType::Version, change_id)?;

            // Return recorded version
            if let Some(output) = &entry.output {
                let recorded_version: u32 = deserialize(output)?;

                // Check if recorded version is still supported
                if recorded_version < min_version {
                    return Err(DurableError::VersionTooOld {
                        change_id: change_id.to_string(),
                        recorded_version,
                        min_version,
                        hint: format!(
                            "This workflow was started with version {} of '{}', \
                             but the minimum supported version is now {}. \
                             The workflow must be terminated and restarted, \
                             or use ctx.continue_as_new() to reset.",
                            recorded_version, change_id, min_version
                        ),
                    });
                }

                tracing::debug!(
                    workflow_id = %self.workflow_id,
                    change_id = change_id,
                    version = recorded_version,
                    seq = seq,
                    "replayed version marker from journal"
                );
                return Ok(recorded_version);
            }
        }

        // Drop journal lock before I/O
        drop(journal);

        // First execution: record max_version
        let now = now_millis();
        let output = serialize(&max_version)?;
        let entry = JournalEntry {
            seq,
            entry_type: JournalEntryType::Version,
            step_name: Some(change_id.to_string()),
            started_at: Some(now),
            completed_at: Some(now),  // immediately completed
            output: Some(output),
            error: None,
            metadata: None,
            trace_context: None,
        };
        self.backend.append_journal_entry(&self.workflow_id, &entry).await?;

        tracing::info!(
            workflow_id = %self.workflow_id,
            change_id = change_id,
            version = max_version,
            "recorded version marker"
        );

        Ok(max_version)
    }
}
```

### 3. VersionTooOld Error Variant

```rust
pub enum DurableError {
    // ... existing variants ...

    /// The workflow was started with a version that is no longer supported.
    #[error("Version too old for change '{change_id}': recorded {recorded_version}, \
             minimum is {min_version}. {hint}")]
    VersionTooOld {
        change_id: String,
        recorded_version: u32,
        min_version: u32,
        hint: String,
    },
}
```

### 4. Version Lifecycle Example

```
Day 1: Deploy v1 code (original)
  #[durable]
  async fn process_order(ctx: &Ctx, order: Order) -> Result<Receipt> {
      let validated = ctx.run("validate", || validate(&order)).await?;
      let payment = ctx.run("charge", || charge(validated.total)).await?;
      Ok(Receipt { payment })
  }

  Workflow A starts:
    journal = [
      {seq:0, type:run, name:"validate", output:...},
      {seq:1, type:run, name:"charge", output:...}
    ]

Day 2: Deploy v2 code (adds fraud check)
  #[durable]
  async fn process_order(ctx: &Ctx, order: Order) -> Result<Receipt> {
      let validated = ctx.run("validate", || validate(&order)).await?;

      // Version marker MUST come before any new/changed steps
      let v = ctx.version("add_fraud_check", 1, 2).await?;
      if v >= 2 {
          let fraud_ok = ctx.run("fraud_check", || check_fraud(&order)).await?;
          if !fraud_ok { return Err(Error::fraud()); }
      }

      let payment = ctx.run("charge", || charge(validated.total)).await?;
      Ok(Receipt { payment })
  }

  Workflow B starts (new):
    journal = [
      {seq:0, type:run, name:"validate", output:...},
      {seq:1, type:version, name:"add_fraud_check", output:2},
      {seq:2, type:run, name:"fraud_check", output:...},
      {seq:3, type:run, name:"charge", output:...}
    ]

  Workflow A resumes (old, started on v1):
    replay journal[0] -> run("validate") matches -> cached
    At seq 1: journal says run("charge"), code says version("add_fraud_check")
    -> NON-DETERMINISM ERROR!

  FIX: The version marker must be placed so old workflows are compatible.
  Since "validate" was at seq 0 in v1, the version marker at seq 1 conflicts
  with "charge" at seq 1 in v1's journal. The solution depends on the specific
  case -- often you add the version marker before ALL existing steps:

  #[durable]
  async fn process_order(ctx: &Ctx, order: Order) -> Result<Receipt> {
      let v = ctx.version("add_fraud_check", 1, 2).await?;

      let validated = ctx.run("validate", || validate(&order)).await?;
      if v >= 2 {
          let fraud_ok = ctx.run("fraud_check", || check_fraud(&order)).await?;
          if !fraud_ok { return Err(Error::fraud()); }
      }
      let payment = ctx.run("charge", || charge(validated.total)).await?;
      Ok(Receipt { payment })
  }

  But wait -- old workflows don't have a version entry at seq 0!
  -> Still NON-DETERMINISM at seq 0 (journal says run("validate"),
     code says version("add_fraud_check"))

  The correct approach: Version markers must be part of the code FROM THE START,
  or introduced at a point where no in-flight workflows exist.
  For adding them retroactively, use continue-as-new to drain old workflows.

Day 3: All v1 workflows have completed
  The version branch for v=1 is dead code. It can be removed:
  #[durable]
  async fn process_order(ctx: &Ctx, order: Order) -> Result<Receipt> {
      let v = ctx.version("add_fraud_check", 2, 2).await?;
      // min_version=2 means v1 workflows would get VersionTooOld error
      // But there are none left, so this is safe.
      let validated = ctx.run("validate", || validate(&order)).await?;
      let fraud_ok = ctx.run("fraud_check", || check_fraud(&order)).await?;
      if !fraud_ok { return Err(Error::fraud()); }
      let payment = ctx.run("charge", || charge(validated.total)).await?;
      Ok(Receipt { payment })
  }
```

### 5. Versioning Decision Matrix

| Scenario | Approach |
|----------|----------|
| Adding a new step at the end | No change needed (new step simply executes after existing journal entries) |
| Adding a step in the middle | `ctx.version()` to conditionally execute |
| Removing a step | `ctx.version()` to conditionally skip |
| Changing step inputs/outputs | `ctx.version()` + serde migration |
| Complete rewrite | `ctx.continue_as_new()` with state transfer |
| No in-flight workflows during deploy | Just deploy new code |

## Design Notes

- **Version markers are journaled like any other step.** They increment the step counter and take a position in the journal sequence. This means they must be carefully placed to avoid shifting existing entries.

- **Version entries are completed immediately.** Like deterministic values, they record a value and complete in a single write. There is no "pending" state for version markers.

- **`min_version` enables deprecation.** When you no longer want to support old workflow versions, increment `min_version`. Old workflows that haven't completed will fail with `VersionTooOld`. This is intentional -- it forces cleanup of stale workflows.

- **The `change_id` is for human readability.** It helps developers understand what code change a version marker corresponds to. It is stored as the step_name in the journal.

## Acceptance Criteria

- [ ] `ctx.version()` records a `Version` journal entry with max_version on first execution
- [ ] `ctx.version()` returns the recorded version on replay
- [ ] `ctx.version()` returns `VersionTooOld` error if recorded version < min_version
- [ ] Version entry is completed immediately (started_at and completed_at set)
- [ ] Caller can branch on the returned version to conditionally execute steps
- [ ] Old workflows (lower version) skip new steps correctly
- [ ] New workflows (max version) execute new steps correctly
- [ ] Non-determinism detected if entry type at seq position is not `Version`
- [ ] `max_version >= min_version` assertion prevents invalid arguments
- [ ] Test: first execution records max_version
- [ ] Test: replay returns recorded version (not max_version from current code)
- [ ] Test: VersionTooOld error when recorded version < min_version
- [ ] Test: branching on version correctly skips/executes steps
- [ ] Test: version marker works in replay with subsequent steps
