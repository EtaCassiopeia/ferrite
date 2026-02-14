# Task 28: Panic Handling in Steps

**Phase**: 2 - Durability Features
**Depends on**: Phase 1 complete (specifically Task 09)
**Blocks**: 31 (Saga example)
**Estimated size**: Small PR

---

## Objective

Implement robust panic handling for workflow steps. When a closure passed to `ctx.run()` or `ctx.run_with_retry()` panics, the panic must be caught, converted into a `DurableError::Panic` with a useful message, and recorded in the journal as a non-retryable error. The engine continues operating normally after a panic -- only the individual step fails. This is critical for production resilience since user code, LLM SDKs, and third-party libraries may panic unexpectedly.

## What to Implement

### 1. Panic Catching Mechanism

Rust's `catch_unwind` does not work directly on async futures. The solution is to wrap the future in `AssertUnwindSafe` and use the `FutureExt::catch_unwind()` extension:

```rust
use std::panic::AssertUnwindSafe;
use futures::FutureExt;

/// Execute an async closure with panic catching.
/// Returns Ok(result) if the closure completes normally.
/// Returns Err(DurableError::Panic) if the closure panics.
async fn execute_with_panic_catch<T, F, Fut>(
    step_name: &str,
    op: F,
) -> Result<T>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + Send + 'static,
{
    let future = op();

    // AssertUnwindSafe is required because async futures contain references
    // that are not UnwindSafe by default. This is safe because we do not
    // resume execution after catching the panic -- the step fails permanently.
    let result = AssertUnwindSafe(future)
        .catch_unwind()
        .await;

    match result {
        Ok(inner_result) => inner_result,
        Err(panic_payload) => {
            let message = extract_panic_message(panic_payload);
            Err(DurableError::Panic {
                step_name: step_name.to_string(),
                message,
            })
        }
    }
}
```

### 2. Panic Message Extraction

Panic payloads in Rust can be either `&str`, `String`, or an opaque `Box<dyn Any>`. Extract a useful message:

```rust
/// Extract a human-readable message from a panic payload.
fn extract_panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        // Cannot extract message -- the panic used a non-string payload.
        // This is uncommon but possible (e.g., panic!(42) or custom panic hooks).
        "unknown panic (non-string payload)".to_string()
    }
}
```

### 3. DurableError::Panic Details

```rust
pub enum DurableError {
    // ... existing variants ...

    /// A step panicked during execution. Panics are non-retryable.
    #[error("Panic in step '{step_name}': {message}")]
    Panic {
        /// The name of the step that panicked.
        step_name: String,
        /// The panic message (extracted from the panic payload).
        message: String,
    },
}
```

### 4. Journal Recording of Panics

When a panic is caught, it is recorded in the journal exactly like any other error:

```rust
// After catching panic in ctx.run():
Err(DurableError::Panic { step_name, message }) => {
    let error = DurableError::Panic {
        step_name: step_name.clone(),
        message: message.clone(),
    };
    let error_bytes = serialize(&error)?;

    let update = JournalEntryUpdate {
        completed_at: Some(now_millis()),
        output: None,
        error: Some(&error_bytes),
    };
    self.backend.update_journal_entry(
        &self.workflow_id, seq, update,
    ).await?;

    // On replay: this step returns the same Panic error
    // The workflow code can handle it or propagate it
    Err(error)
}
```

### 5. Panic Recovery Flow

```
Original execution:
  ctx.run("buggy_step", || async {
      some_library::process()  // panics!
  }).await
    |
    +-- catch_unwind catches panic
    +-- Extract message: "index out of bounds: len 3, index 5"
    +-- Record DurableError::Panic in journal
    +-- Return Err(Panic{step_name:"buggy_step", message:"..."})

On replay:
  ctx.run("buggy_step", ...) at seq N
    |
    +-- Journal[N] has completed_at set, error = Panic{...}
    +-- Return cached Err(Panic{...}) -- closure NOT called
    +-- The buggy code is NOT re-executed on replay
```

### 6. Interaction with ctx.run_with_retry()

Panics are **never retried**, even in `ctx.run_with_retry()`:

```rust
// In the retry loop:
match result {
    Ok(Ok(value)) => { /* success */ }
    Ok(Err(error)) => {
        if error.is_transient() { /* retry */ }
        else { /* permanent, stop */ }
    }
    Err(panic_payload) => {
        // Panic: ALWAYS permanent. Do NOT retry.
        let message = extract_panic_message(panic_payload);
        // Record and return immediately.
        // Retrying would likely produce the same panic.
    }
}
```

### 7. Thread Safety: UnwindSafe Considerations

```rust
// Why AssertUnwindSafe is appropriate here:
//
// 1. We do NOT resume execution of the panicking code.
//    The step fails permanently. No shared state is in an inconsistent state.
//
// 2. The Ctx itself is behind a Mutex, so the journal state is consistent.
//    The journal lock is dropped BEFORE executing the closure, so a panic
//    in the closure cannot corrupt the journal.
//
// 3. The workflow function itself does not observe the "post-panic" state.
//    It receives an Err, which it can handle or propagate.
//
// 4. AssertUnwindSafe is a standard pattern in async Rust for catching panics
//    in futures. The alternative (not catching panics) would crash the entire
//    worker, taking down all concurrent workflows.
```

### 8. What Panics Look Like in the Workflow

```rust
#[durable]
async fn my_workflow(ctx: &Ctx, input: String) -> Result<String> {
    let step1 = ctx.run("safe_step", || async { Ok("ok".to_string()) }).await?;

    // This step might panic
    let step2 = ctx.run("risky_step", || async {
        let data = external_lib::process(&input);  // might panic
        Ok(data)
    }).await;

    match step2 {
        Ok(data) => {
            // Continue with data
            Ok(format!("{} -> {}", step1, data))
        }
        Err(DurableError::Panic { step_name, message }) => {
            // Handle the panic gracefully
            tracing::error!(step = %step_name, msg = %message, "step panicked");
            // Maybe try an alternative approach
            let fallback = ctx.run("fallback", || async {
                Ok("fallback_value".to_string())
            }).await?;
            Ok(format!("{} -> {}", step1, fallback))
        }
        Err(other) => Err(other),
    }
}
```

## Design Notes

- **Panics in workflow code (outside closures) still crash the worker task.** Only panics inside `ctx.run()` / `ctx.run_with_retry()` closures are caught. A panic in the workflow function's control flow (between ctx calls) is not caught and will cause the workflow to be recovered on the next engine startup.

- **`catch_unwind` only catches `panic!()`, not `abort()`.** If the code calls `std::process::abort()` or triggers a double-panic, the process terminates. This is by design -- abort is unrecoverable.

- **Journal lock is dropped before closure execution.** This is critical. If the closure panics while the journal lock is held, the Mutex would be poisoned. By dropping the lock first, the panic cannot corrupt the journal.

- **Panics are serialized in the journal.** The panic message is stored just like any other error. On replay, the same `DurableError::Panic` is returned without re-executing the closure. This means the buggy code is not called again.

## Acceptance Criteria

- [ ] Panics in `ctx.run()` closures are caught (not propagated to worker)
- [ ] Panic message is extracted from `&str` payload
- [ ] Panic message is extracted from `String` payload
- [ ] Unknown panic payloads get a default message
- [ ] Panic is recorded as `DurableError::Panic` in the journal
- [ ] On replay, panic step returns cached `Err(Panic)` without re-executing
- [ ] Panics are non-retryable in `ctx.run_with_retry()`
- [ ] Journal lock is NOT held during closure execution (no mutex poisoning)
- [ ] The worker continues operating after a step panic (other workflows unaffected)
- [ ] Workflow code can match on `DurableError::Panic` to handle it
- [ ] Test: closure that panics with &str message
- [ ] Test: closure that panics with String message
- [ ] Test: closure that panics with non-string payload
- [ ] Test: after panic, next ctx.run() call works correctly
- [ ] Test: replay of a panicked step returns the same error
- [ ] Test: panic in retry context is not retried
