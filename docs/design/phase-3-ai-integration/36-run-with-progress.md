# Task 36: ctx.run_with_progress() for Streaming

**Phase**: 3 - AI Agent Integration
**Depends on**: Phase 2 (09 Ctx type)
**Blocks**: 39 (AI agent examples)
**Estimated size**: Medium PR

---

## Objective

Implement `ctx.run_with_progress()`, a variant of `ctx.run()` that provides a side-channel for streaming progress updates (such as LLM token-by-token output) to clients in real-time. The progress callback emits tokens as they arrive but is intentionally outside the journal -- only the final assembled result is journaled. On replay, clients receive the complete response at once since the streaming side-channel is not replayed.

## What to Implement

### `ferrite-core/src/progress.rs`

#### ProgressSender type

```rust
use tokio::sync::mpsc;
use serde::Serialize;

/// A sender for streaming progress updates from within a `ctx.run_with_progress()` closure.
///
/// Progress updates are delivered to subscribers in real-time but are NOT journaled.
/// On replay, no progress events are emitted -- the full result is returned immediately.
pub struct ProgressSender {
    tx: mpsc::UnboundedSender<ProgressEvent>,
}

/// A single progress event emitted during step execution.
#[derive(Debug, Clone, Serialize)]
pub enum ProgressEvent {
    /// A text token (for LLM streaming).
    Token(String),
    /// A structured progress update with arbitrary JSON payload.
    Update {
        /// Machine-readable event type (e.g., "thinking", "tool_start", "token").
        kind: String,
        /// Arbitrary JSON payload.
        data: serde_json::Value,
    },
    /// The step has completed. Sent automatically by the framework.
    Done,
    /// The step encountered an error. Sent automatically by the framework.
    Error(String),
}

impl ProgressSender {
    pub(crate) fn new(tx: mpsc::UnboundedSender<ProgressEvent>) -> Self {
        Self { tx }
    }

    /// Emit a text token. Typically called once per LLM streaming token.
    pub fn send_token(&self, token: &str) {
        // Ignore send errors -- the receiver may have been dropped
        // (client disconnected). This must never cause the step to fail.
        let _ = self.tx.send(ProgressEvent::Token(token.to_string()));
    }

    /// Emit a structured progress update.
    pub fn send_update(&self, kind: &str, data: serde_json::Value) {
        let _ = self.tx.send(ProgressEvent::Update {
            kind: kind.to_string(),
            data,
        });
    }

    /// Check if any receiver is still listening.
    pub fn is_connected(&self) -> bool {
        !self.tx.is_closed()
    }
}
```

#### ProgressReceiver type

```rust
/// A receiver for streaming progress updates from a running step.
///
/// Obtained by calling `ctx.run_with_progress()`. The receiver can be
/// polled or converted into a `Stream` for async iteration.
pub struct ProgressReceiver {
    rx: mpsc::UnboundedReceiver<ProgressEvent>,
}

impl ProgressReceiver {
    pub(crate) fn new(rx: mpsc::UnboundedReceiver<ProgressEvent>) -> Self {
        Self { rx }
    }

    /// Receive the next progress event, or None if the step has completed.
    pub async fn recv(&mut self) -> Option<ProgressEvent> {
        self.rx.recv().await
    }

    /// Convert into a tokio_stream::Stream for use with async stream combinators.
    pub fn into_stream(self) -> impl futures::Stream<Item = ProgressEvent> {
        tokio_stream::wrappers::UnboundedReceiverStream::new(self.rx)
    }
}
```

### `ferrite-core/src/ctx.rs` (additions)

#### `ctx.run_with_progress()` method

```rust
impl Ctx {
    /// Execute a step with a progress side-channel for real-time streaming.
    ///
    /// The closure receives a `ProgressSender` that can emit streaming updates
    /// (e.g., LLM tokens) to connected clients. The closure MUST still return
    /// the complete assembled result, which is what gets journaled.
    ///
    /// On replay:
    /// - The closure is NOT re-executed.
    /// - No progress events are emitted.
    /// - The `ProgressReceiver` immediately yields `ProgressEvent::Done`.
    /// - The journaled result is returned.
    ///
    /// # Example
    ///
    /// ```rust
    /// let (result, progress_rx) = ctx.run_with_progress("llm_call", |progress| async move {
    ///     let mut full_response = String::new();
    ///     let mut stream = model.stream_completion(request).await?;
    ///     while let Some(token) = stream.next().await {
    ///         let token = token?;
    ///         progress.send_token(&token);
    ///         full_response.push_str(&token);
    ///     }
    ///     Ok(full_response)
    /// }).await?;
    ///
    /// // Optionally consume the progress stream (e.g., forward to a client)
    /// // On replay, progress_rx yields Done immediately.
    /// ```
    pub async fn run_with_progress<T, F, Fut>(
        &self,
        name: &str,
        op: F,
    ) -> Result<(T, ProgressReceiver)>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce(ProgressSender) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let (tx, rx) = mpsc::unbounded_channel();
        let progress_rx = ProgressReceiver::new(rx);

        let mut journal = self.journal.lock().await;
        let decision = journal.replay_or_execute::<T>(
            JournalEntryType::Run,
            name,
        )?;

        match decision {
            ReplayDecision::Cached(result) => {
                // On replay: no progress events, just Done.
                let _ = tx.send(ProgressEvent::Done);
                drop(tx);

                tracing::debug!(
                    workflow_id = %self.workflow_id,
                    step = name,
                    "replayed step (progress skipped)"
                );

                Ok((result?, progress_rx))
            }
            ReplayDecision::ReExecute { seq } | ReplayDecision::FirstExecution { seq } => {
                // Drop journal lock before executing user code
                drop(journal);

                // Record "started" entry
                self.record_step_started(name, seq).await?;

                // Create the progress sender for the closure
                let progress_tx = ProgressSender::new(tx.clone());

                // Execute the closure with the progress sender
                let result = op(progress_tx).await;

                // Send Done/Error on the progress channel
                match &result {
                    Ok(_) => { let _ = tx.send(ProgressEvent::Done); }
                    Err(e) => { let _ = tx.send(ProgressEvent::Error(e.to_string())); }
                }
                drop(tx);

                // Journal the result (same as ctx.run())
                self.record_step_result(name, seq, &result).await?;

                Ok((result?, progress_rx))
            }
        }
    }
}
```

#### Extracting shared helpers from ctx.run()

Factor out the journaling logic shared between `ctx.run()` and `ctx.run_with_progress()`:

```rust
impl Ctx {
    /// Record that a step has started (internal helper).
    async fn record_step_started(
        &self,
        name: &str,
        seq: u64,
    ) -> Result<()> {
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
        self.backend.append_journal_entry(&self.workflow_id, &entry).await
    }

    /// Record the result of a step (internal helper).
    async fn record_step_result<T: Serialize>(
        &self,
        name: &str,
        seq: u64,
        result: &Result<T>,
    ) -> Result<()> {
        match result {
            Ok(value) => {
                let output = serialize(value)?;
                let update = JournalEntryUpdate {
                    completed_at: Some(now_millis()),
                    output: Some(&output),
                    error: None,
                };
                self.backend.update_journal_entry(
                    &self.workflow_id, seq, update
                ).await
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
                ).await
            }
        }
    }
}
```

### `ferrite-core/src/lib.rs` (update)

```rust
pub mod progress;
// ... existing modules ...
```

## Design Notes

- **Progress is intentionally not journaled**: Streaming tokens are ephemeral. Journaling every token would massively inflate the journal for minimal benefit. The journal stores the final assembled result, which is sufficient for replay correctness.

- **On replay, ProgressReceiver yields Done immediately**: This is by design. A client reconnecting to a replayed workflow gets the full result instantly. If the client needs to display the result progressively, it can simulate streaming from the full text (a UI concern, not an engine concern).

- **Unbounded channel**: We use `mpsc::unbounded_channel` because LLM token rates can be bursty and we never want to slow down the LLM response. The receiver can fall behind without causing backpressure on the model.

- **Send errors are silently ignored**: If the client disconnects (receiver dropped), `ProgressSender` silently drops events. The step must complete regardless of client connectivity. The `is_connected()` method lets the closure optionally skip progress emission for efficiency.

- **Refactoring ctx.run()**: The shared `record_step_started()` and `record_step_result()` helpers should be extracted from the existing `ctx.run()` implementation. This task is a good opportunity to refactor `ctx.run()` to use these helpers too, reducing duplication.

## Acceptance Criteria

- [ ] `ctx.run_with_progress()` executes the closure with a `ProgressSender` on first execution
- [ ] The closure receives progress events via `ProgressReceiver`
- [ ] Progress events are NOT stored in the journal
- [ ] The final result IS stored in the journal (same as `ctx.run()`)
- [ ] On replay, the `ProgressReceiver` yields `ProgressEvent::Done` immediately
- [ ] On replay, the journaled result is returned without executing the closure
- [ ] `ProgressEvent::Token` delivers individual streaming tokens
- [ ] `ProgressEvent::Update` delivers structured progress data
- [ ] `ProgressEvent::Done` is sent automatically when the closure succeeds
- [ ] `ProgressEvent::Error` is sent automatically when the closure fails
- [ ] Dropped receiver does not cause the step to fail
- [ ] `ProgressSender::is_connected()` returns false when receiver is dropped
- [ ] `ProgressReceiver::into_stream()` converts to a `futures::Stream`
- [ ] Shared helpers `record_step_started()` and `record_step_result()` are extracted
- [ ] `ctx.run()` is refactored to use the shared helpers (no behavior change)
- [ ] Unit test: progress events are emitted during live execution
- [ ] Unit test: progress events are NOT emitted during replay
- [ ] Unit test: dropped receiver does not panic or fail the step
- [ ] Unit test: LLM streaming simulation -- token-by-token emission with final assembly
