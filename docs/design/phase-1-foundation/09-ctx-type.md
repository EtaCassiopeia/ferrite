# Task 09: Ctx Type and ctx.run()

**Phase**: 1 - Foundation
**Depends on**: 08 (Journal engine)
**Blocks**: 10 (Worker), 15 (Proc macro)
**Estimated size**: Large PR

---

## Objective

Implement the `Ctx` type -- the primary API surface for workflow authors. In this task, only `ctx.run()` is implemented. Other methods (`sleep`, `signal`, `child`, etc.) come in Phase 2.

## What to Implement

### `ferrite-core/src/ctx.rs`

#### Internal Structure

```rust
pub struct Ctx {
    // Identity
    workflow_id: String,
    run_id: String,
    workflow_name: String,

    // Journal state
    journal: JournalState,

    // Backend reference (shared across all Ctx operations)
    backend: Arc<dyn Backend>,

    // Control
    cancellation_token: CancellationToken,

    // Observability (placeholder, filled in Phase 4)
    trace_context: HashMap<String, String>,
}
```

Note: `Ctx` is NOT `Clone`. It is passed by reference (`&Ctx`). The workflow function borrows it for its lifetime. Internal mutation uses interior mutability via `RefCell` or `Mutex` on the journal state.

For thread safety (since the workflow runs on a tokio task), use `tokio::sync::Mutex` for the journal state:
```rust
journal: tokio::sync::Mutex<JournalState>,
```

#### Constructor

```rust
impl Ctx {
    pub(crate) fn new(
        workflow_id: String,
        run_id: String,
        workflow_name: String,
        journal: JournalState,
        backend: Arc<dyn Backend>,
    ) -> Self { ... }
}
```

The constructor is `pub(crate)` -- only the engine creates Ctx instances. Users never construct one directly.

#### `ctx.run()` -- The Core Method

```rust
impl Ctx {
    pub async fn run<T, F, Fut>(
        &self,
        name: &str,
        op: F,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let mut journal = self.journal.lock().await;
        let decision = journal.replay_or_execute::<T>(
            JournalEntryType::Run,
            name,
        )?;

        match decision {
            ReplayDecision::Cached(result) => {
                tracing::debug!(
                    workflow_id = %self.workflow_id,
                    step = name,
                    seq = journal.step_counter - 1,
                    "replayed step from journal"
                );
                result
            }
            ReplayDecision::ReExecute { seq } | ReplayDecision::FirstExecution { seq } => {
                // Drop journal lock before executing user code
                drop(journal);

                // Record "started" entry (if first execution)
                if matches!(decision, ReplayDecision::FirstExecution { .. }) {
                    let entry = JournalEntry {
                        seq,
                        entry_type: JournalEntryType::Run,
                        step_name: Some(name.to_string()),
                        started_at: Some(now_millis()),
                        completed_at: None,
                        output: None,
                        error: None,
                        metadata: None,
                        trace_context: None,
                    };
                    self.backend.append_journal_entry(&self.workflow_id, &entry).await?;
                }

                // Execute the closure with panic catching
                let result = self.execute_with_panic_catch(name, op).await;

                // Record result in journal
                match &result {
                    Ok(value) => {
                        let output = serialize(value)?;
                        let update = JournalEntryUpdate {
                            completed_at: Some(now_millis()),
                            output: Some(&output),
                            error: None,
                        };
                        self.backend.update_journal_entry(
                            &self.workflow_id, seq, update
                        ).await?;
                    }
                    Err(err) => {
                        let error = serialize(err)?;
                        let update = JournalEntryUpdate {
                            completed_at: Some(now_millis()),
                            output: None,
                            error: Some(&error),
                        };
                        self.backend.update_journal_entry(
                            &self.workflow_id, seq, update
                        ).await?;
                    }
                }

                result
            }
        }
    }
}
```

#### Panic Catching

```rust
impl Ctx {
    async fn execute_with_panic_catch<T, F, Fut>(
        &self,
        name: &str,
        op: F,
    ) -> Result<T>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        // Note: catch_unwind on futures requires AssertUnwindSafe
        let result = std::panic::AssertUnwindSafe(op())
            .catch_unwind()
            .await;

        match result {
            Ok(inner) => inner,
            Err(panic_payload) => {
                let message = if let Some(s) = panic_payload.downcast_ref::<&str>() {
                    s.to_string()
                } else if let Some(s) = panic_payload.downcast_ref::<String>() {
                    s.clone()
                } else {
                    "unknown panic".to_string()
                };
                Err(DurableError::Panic {
                    step_name: name.to_string(),
                    message,
                })
            }
        }
    }
}
```

#### Read-Only Accessors

```rust
impl Ctx {
    pub fn workflow_id(&self) -> &str { &self.workflow_id }
    pub fn run_id(&self) -> &str { &self.run_id }
    pub fn workflow_name(&self) -> &str { &self.workflow_name }
}
```

### Helper Function

```rust
fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
```

## Design Notes

- **Journal lock held only during replay decision**, then dropped before executing user code. This prevents long-running closures from blocking journal access.
- **Panic handling is critical**: LLM SDKs and user code may panic. The engine must catch panics, record them, and continue operating.
- **`Send + 'static` bounds on the closure**: Required because the closure runs on a tokio task. This is the standard pattern for async Rust.

## Acceptance Criteria

- [ ] `Ctx::new()` creates a properly initialized context
- [ ] `ctx.run()` returns cached result when replaying a completed entry
- [ ] `ctx.run()` executes the closure on first execution
- [ ] `ctx.run()` re-executes on incomplete entry (crash mid-step)
- [ ] `ctx.run()` records the result in the journal after execution
- [ ] Panics in closures are caught and converted to `DurableError::Panic`
- [ ] Non-determinism is detected and returned as an error
- [ ] Journal lock is not held during closure execution
- [ ] `workflow_id()`, `run_id()` accessors work
- [ ] Unit tests with mock backend: replay, first execution, crash-mid-step
- [ ] Unit tests: panic catching works correctly
