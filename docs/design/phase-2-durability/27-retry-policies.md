# Task 27: Retry Policies with Exponential Backoff

**Phase**: 2 - Durability Features
**Depends on**: Phase 1 complete (specifically Task 09)
**Blocks**: 31 (Saga example)
**Estimated size**: Medium PR

---

## Objective

Implement `ctx.run_with_retry()` -- a variant of `ctx.run()` that automatically retries transient failures with exponential backoff. All retry attempts map to a single journal entry (the journal records only the final outcome). The retry policy is configurable with max attempts, initial backoff, max backoff, and a multiplier. Users implement the `ClassifyError` trait to distinguish transient from permanent errors.

## What to Implement

### 1. RetryPolicy Struct

```rust
/// Configuration for retry behavior on transient failures.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Maximum number of attempts (including the initial attempt).
    /// Default: 3
    pub max_attempts: u32,

    /// Initial backoff duration before the first retry.
    /// Default: 1 second
    pub initial_backoff: Duration,

    /// Maximum backoff duration (caps exponential growth).
    /// Default: 60 seconds
    pub max_backoff: Duration,

    /// Multiplier applied to backoff after each attempt.
    /// Default: 2.0
    pub multiplier: f64,
}

impl RetryPolicy {
    /// Create a retry policy with default settings.
    pub fn new() -> Self {
        Self {
            max_attempts: 3,
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            multiplier: 2.0,
        }
    }

    /// Create a policy with exponential backoff.
    pub fn exponential(max_attempts: u32, initial_backoff: Duration) -> Self {
        Self {
            max_attempts,
            initial_backoff,
            ..Self::new()
        }
    }

    /// Set the maximum backoff duration.
    pub fn with_max_backoff(mut self, max_backoff: Duration) -> Self {
        self.max_backoff = max_backoff;
        self
    }

    /// Set the backoff multiplier.
    pub fn with_multiplier(mut self, multiplier: f64) -> Self {
        self.multiplier = multiplier;
        self
    }

    /// Calculate the backoff for a given attempt (0-indexed).
    fn backoff_for_attempt(&self, attempt: u32) -> Duration {
        let base = self.initial_backoff.as_secs_f64()
            * self.multiplier.powi(attempt as i32);
        let capped = base.min(self.max_backoff.as_secs_f64());

        // Add jitter: +/- 10% to prevent thundering herd
        let jitter_range = capped * 0.1;
        let jitter = rand::random::<f64>() * jitter_range * 2.0 - jitter_range;
        let final_secs = (capped + jitter).max(0.0);

        Duration::from_secs_f64(final_secs)
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::new()
    }
}
```

### 2. ClassifyError Trait

```rust
/// Trait for classifying errors as transient (retryable) or permanent.
///
/// Implement this on your error types to control retry behavior:
/// ```rust
/// impl ClassifyError for MyApiError {
///     fn is_transient(&self) -> bool {
///         matches!(self, MyApiError::Timeout | MyApiError::RateLimit)
///     }
/// }
/// ```
///
/// If not implemented, all errors are treated as permanent (no retry).
pub trait ClassifyError {
    /// Returns true if the error is transient and the operation should be retried.
    fn is_transient(&self) -> bool;
}

// Default implementation for anyhow::Error -- always permanent
// Users should wrap their errors or implement ClassifyError on their types.
```

### 3. `ctx.run_with_retry()` Implementation

```
ctx.run_with_retry("call_api", policy, || async { api.call().await }):
  |
  +-- 1. Increment step counter (seq = N)
  |
  +-- 2. Replay check (same as ctx.run)
  |     If journal[N] completed: return cached result
  |
  +-- 3. Record started entry in journal
  |     (Same as ctx.run -- single entry for ALL attempts)
  |
  +-- 4. Retry loop
  |     for attempt in 0..policy.max_attempts:
  |       |
  |       +-- Execute closure with panic catching
  |       |   result = catch_unwind(|| closure()).await
  |       |
  |       +-- On success:
  |       |   Record output in journal
  |       |   return Ok(value)
  |       |
  |       +-- On transient error (and attempts remaining):
  |       |   Log warning with attempt number
  |       |   Calculate backoff:
  |       |     delay = min(initial * multiplier^attempt + jitter, max_backoff)
  |       |   Sleep for delay (using tokio::time::sleep, NOT ctx.sleep!)
  |       |   <- Retry sleeps are NOT durable. If the process crashes during
  |       |      a retry sleep, the step will be re-attempted from scratch
  |       |      on recovery. This is intentional: retries are short-lived.
  |       |   Continue loop
  |       |
  |       +-- On permanent error:
  |       |   Record error in journal
  |       |   return Err(error)
  |       |
  |       +-- On panic:
  |           Record panic as permanent error in journal
  |           return Err(Panic(msg))
  |
  +-- 5. All attempts exhausted
        Record the last error in journal
        return Err(last_error)
```

```rust
impl Ctx {
    /// Execute a side effect with automatic retry on transient failures.
    ///
    /// All retry attempts map to a single journal entry. The journal records
    /// only the final outcome (success or failure after all retries).
    ///
    /// Retry sleeps use `tokio::time::sleep` (NOT `ctx.sleep()`). They are
    /// NOT durable. If the process crashes during a retry, the entire step
    /// is re-attempted from scratch on recovery.
    pub async fn run_with_retry<T, E, F, Fut>(
        &self,
        name: &str,
        policy: RetryPolicy,
        op: F,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        E: ClassifyError + std::error::Error + Serialize + DeserializeOwned + Send + 'static,
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<T, E>> + Send + 'static,
    {
        let mut journal = self.journal.lock().await;
        let seq = journal.step_counter;
        journal.step_counter += 1;

        // Replay check
        if seq < journal.entries.len() as u64 {
            let entry = &journal.entries[seq as usize];

            validate_replay_entry(entry, JournalEntryType::Run, name)?;

            if entry.completed_at.is_some() {
                if let Some(output) = &entry.output {
                    let value: T = deserialize(output)?;
                    return Ok(value);
                }
                if let Some(error) = &entry.error {
                    let err: DurableError = deserialize(error)?;
                    return Err(err);
                }
            }
        }

        // Drop journal lock before execution
        drop(journal);

        // Record started entry
        let now = now_millis();
        let entry = JournalEntry {
            seq,
            entry_type: JournalEntryType::Run,
            step_name: Some(name.to_string()),
            started_at: Some(now),
            completed_at: None,
            output: None,
            error: None,
            metadata: None,
            trace_context: None,
        };
        self.backend.append_journal_entry(&self.workflow_id, &entry).await?;

        // Retry loop
        let mut last_error: Option<DurableError> = None;

        for attempt in 0..policy.max_attempts {
            // Execute with panic catching
            let result = std::panic::AssertUnwindSafe(op())
                .catch_unwind()
                .await;

            match result {
                // Closure returned Ok
                Ok(Ok(value)) => {
                    let output = serialize(&value)?;
                    let update = JournalEntryUpdate {
                        completed_at: Some(now_millis()),
                        output: Some(&output),
                        error: None,
                    };
                    self.backend.update_journal_entry(
                        &self.workflow_id, seq, update,
                    ).await?;

                    if attempt > 0 {
                        tracing::info!(
                            workflow_id = %self.workflow_id,
                            step = name,
                            attempt = attempt + 1,
                            "step succeeded after retries"
                        );
                    }

                    return Ok(value);
                }

                // Closure returned Err -- classify it
                Ok(Err(error)) => {
                    if error.is_transient() && attempt + 1 < policy.max_attempts {
                        // Transient error with retries remaining
                        let backoff = policy.backoff_for_attempt(attempt);
                        tracing::warn!(
                            workflow_id = %self.workflow_id,
                            step = name,
                            attempt = attempt + 1,
                            max_attempts = policy.max_attempts,
                            backoff_ms = backoff.as_millis(),
                            error = %error,
                            "transient error, retrying after backoff"
                        );

                        // Non-durable sleep (tokio::time::sleep, NOT ctx.sleep)
                        tokio::time::sleep(backoff).await;
                        last_error = Some(DurableError::StepFailed {
                            step_name: name.to_string(),
                            message: error.to_string(),
                        });
                        continue;
                    } else {
                        // Permanent error OR all retries exhausted
                        let err = DurableError::StepFailed {
                            step_name: name.to_string(),
                            message: error.to_string(),
                        };
                        let error_bytes = serialize(&err)?;
                        let update = JournalEntryUpdate {
                            completed_at: Some(now_millis()),
                            output: None,
                            error: Some(&error_bytes),
                        };
                        self.backend.update_journal_entry(
                            &self.workflow_id, seq, update,
                        ).await?;

                        if !error.is_transient() {
                            tracing::error!(
                                workflow_id = %self.workflow_id,
                                step = name,
                                attempt = attempt + 1,
                                error = %error,
                                "permanent error, not retrying"
                            );
                        } else {
                            tracing::error!(
                                workflow_id = %self.workflow_id,
                                step = name,
                                attempts = policy.max_attempts,
                                error = %error,
                                "all retry attempts exhausted"
                            );
                        }

                        return Err(err);
                    }
                }

                // Panic -- always permanent, never retry
                Err(panic_payload) => {
                    let message = extract_panic_message(panic_payload);
                    let err = DurableError::Panic {
                        step_name: name.to_string(),
                        message,
                    };
                    let error_bytes = serialize(&err)?;
                    let update = JournalEntryUpdate {
                        completed_at: Some(now_millis()),
                        output: None,
                        error: Some(&error_bytes),
                    };
                    self.backend.update_journal_entry(
                        &self.workflow_id, seq, update,
                    ).await?;

                    tracing::error!(
                        workflow_id = %self.workflow_id,
                        step = name,
                        "panic in step, not retryable"
                    );

                    return Err(err);
                }
            }
        }

        // Should not reach here (handled inside loop), but just in case
        Err(last_error.unwrap_or(DurableError::StepFailed {
            step_name: name.to_string(),
            message: "retry loop completed without result".to_string(),
        }))
    }
}
```

### 4. Important Design: Retries Are NOT Individually Journaled

Each retry attempt is NOT a separate journal entry. The entire retry sequence maps to a single journal entry that records the final outcome:

```
Journal:
  [seq=5, type=run, name="call_api", started_at=T0, completed_at=T3, output=...]

What actually happened (not in journal):
  Attempt 1: error (timeout) -> sleep 1s
  Attempt 2: error (timeout) -> sleep 2s
  Attempt 3: success -> recorded in journal

Why: If we journaled each attempt, replay would need to re-execute the
exact same sequence of failures, which is fragile and wasteful. Instead,
the journal records "this step succeeded/failed" and retry details are
only in logs/traces.
```

### 5. Backoff Schedule Example

With `initial_backoff=1s, multiplier=2.0, max_backoff=60s`:

| Attempt | Backoff (before jitter) |
|---------|------------------------|
| 1 (first retry) | 1s |
| 2 | 2s |
| 3 | 4s |
| 4 | 8s |
| 5 | 16s |
| 6 | 32s |
| 7 | 60s (capped) |
| 8+ | 60s (capped) |

## Design Notes

- **Retry sleeps are NOT durable.** They use `tokio::time::sleep`, not `ctx.sleep()`. If the process crashes during a retry backoff, the step starts over from attempt 1 on recovery. This is intentional -- retries are short-lived (seconds), and re-attempting from scratch is safer than trying to resume mid-retry.

- **The closure is `Fn` not `FnOnce`.** Because it may be called multiple times (one per attempt), the closure must be `Fn` (callable multiple times). This is a different signature from `ctx.run()` which uses `FnOnce`.

- **Panics are never retried.** A panic indicates a programming error, not a transient failure. Retrying would produce the same panic.

- **Jitter prevents thundering herd.** When many workflows retry at the same time (e.g., an API outage), jitter ensures they don't all hit the API at the exact same moment.

## Acceptance Criteria

- [ ] `RetryPolicy` struct with configurable max_attempts, initial_backoff, max_backoff, multiplier
- [ ] `ClassifyError` trait with `is_transient()` method
- [ ] `ctx.run_with_retry()` retries transient errors up to max_attempts
- [ ] `ctx.run_with_retry()` does NOT retry permanent errors
- [ ] `ctx.run_with_retry()` does NOT retry panics
- [ ] Exponential backoff with jitter between attempts
- [ ] Backoff capped at max_backoff
- [ ] All attempts map to a single journal entry
- [ ] Journal records final outcome (success or last error)
- [ ] Retry sleeps use `tokio::time::sleep` (not durable)
- [ ] Replay returns cached result from journal (retries not replayed)
- [ ] Test: transient error retried, succeeds on 2nd attempt
- [ ] Test: transient error retried, all attempts exhausted, returns error
- [ ] Test: permanent error not retried, returns immediately
- [ ] Test: panic not retried, returns DurableError::Panic
- [ ] Test: backoff schedule follows exponential pattern with cap
- [ ] Test: replay of completed retry step returns cached result
