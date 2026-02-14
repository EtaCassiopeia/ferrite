# Task 37: ctx.run_with_metadata() for Token/Cost Tracking

**Phase**: 3 - AI Agent Integration
**Depends on**: Phase 2 (09 Ctx type)
**Blocks**: 38 (LLM cost aggregation)
**Estimated size**: Medium PR

---

## Objective

Implement `ctx.run_with_metadata()`, a variant of `ctx.run()` that allows closures to attach structured metadata (such as LLM token counts and estimated costs) alongside the step output. The metadata is stored in the journal's `metadata` column and survives replay, enabling post-hoc cost analysis and observability without affecting the step's return value.

## What to Implement

### `ferrite-core/src/metadata.rs`

#### LlmStepMetadata struct

```rust
use serde::{Serialize, Deserialize};

/// Metadata captured from an LLM completion step.
///
/// Stored in the journal's `metadata` column alongside the step output.
/// Used by cost aggregation queries (Task 38) to compute workflow-level
/// token usage and cost estimates.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LlmStepMetadata {
    /// The model identifier (e.g., "gpt-4o", "claude-sonnet-4-20250514").
    pub model: String,

    /// Number of tokens in the prompt/input.
    pub prompt_tokens: u64,

    /// Number of tokens in the completion/output.
    pub completion_tokens: u64,

    /// Total tokens (prompt + completion). Redundant but convenient.
    pub total_tokens: u64,

    /// Estimated cost in USD for this step.
    /// Callers compute this from their own pricing tables.
    pub estimated_cost_usd: f64,
}

impl LlmStepMetadata {
    /// Create a new metadata instance with token counts.
    pub fn new(model: impl Into<String>, prompt_tokens: u64, completion_tokens: u64) -> Self {
        let total = prompt_tokens + completion_tokens;
        Self {
            model: model.into(),
            prompt_tokens,
            completion_tokens,
            total_tokens: total,
            estimated_cost_usd: 0.0,
        }
    }

    /// Set the estimated cost in USD.
    pub fn with_cost(mut self, cost_usd: f64) -> Self {
        self.estimated_cost_usd = cost_usd;
        self
    }
}
```

#### MetadataCollector

```rust
use std::sync::{Arc, Mutex};

/// Collects metadata from within a `ctx.run_with_metadata()` closure.
///
/// The closure receives a `MetadataCollector` and calls `meta.set()` to
/// attach metadata to the journal entry. Only one metadata value can be
/// set per step (last write wins).
///
/// # Example
///
/// ```rust
/// let result = ctx.run_with_metadata("llm_call", |meta| async move {
///     let response = model.completion(request).await?;
///
///     meta.set(LlmStepMetadata::new(
///         "gpt-4o",
///         response.usage.prompt_tokens,
///         response.usage.completion_tokens,
///     ).with_cost(0.0035));
///
///     Ok(response.content)
/// }).await?;
/// ```
#[derive(Clone)]
pub struct MetadataCollector {
    inner: Arc<Mutex<Option<serde_json::Value>>>,
}

impl MetadataCollector {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(None)),
        }
    }

    /// Set the metadata for this step. Can be called multiple times;
    /// the last value wins.
    ///
    /// The metadata type must be serializable. Common types:
    /// - `LlmStepMetadata` for LLM token/cost tracking
    /// - Any custom `Serialize` struct for domain-specific metadata
    pub fn set<T: Serialize>(&self, metadata: T) {
        if let Ok(value) = serde_json::to_value(metadata) {
            let mut guard = self.inner.lock().unwrap();
            *guard = Some(value);
        }
    }

    /// Retrieve the collected metadata as a JSON value.
    pub(crate) fn take(&self) -> Option<serde_json::Value> {
        let mut guard = self.inner.lock().unwrap();
        guard.take()
    }
}
```

#### StepMetadata enum (extensible)

```rust
/// Typed metadata variants that the engine understands natively.
/// Users can also store arbitrary JSON via MetadataCollector::set().
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum StepMetadata {
    /// LLM completion metadata with token counts and cost.
    #[serde(rename = "llm")]
    Llm(LlmStepMetadata),

    /// Generic metadata as arbitrary JSON.
    #[serde(rename = "custom")]
    Custom {
        kind: String,
        data: serde_json::Value,
    },
}
```

### `ferrite-core/src/ctx.rs` (additions)

#### `ctx.run_with_metadata()` method

```rust
impl Ctx {
    /// Execute a step and attach metadata to the journal entry.
    ///
    /// The closure receives a `MetadataCollector` that can be used to
    /// record metadata (e.g., token counts, cost estimates) alongside
    /// the step output. The metadata is stored in the journal's
    /// `metadata` column and survives replay.
    ///
    /// On replay:
    /// - The closure is NOT re-executed.
    /// - The journaled result AND metadata are both returned.
    /// - Metadata from the original execution is preserved.
    ///
    /// # Example
    ///
    /// ```rust
    /// let result = ctx.run_with_metadata("llm_call", |meta| async move {
    ///     let response = client.completion(request).await?;
    ///     meta.set(LlmStepMetadata::new("gpt-4o", 150, 200).with_cost(0.005));
    ///     Ok(response.text)
    /// }).await?;
    /// ```
    pub async fn run_with_metadata<T, F, Fut>(
        &self,
        name: &str,
        op: F,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce(MetadataCollector) -> Fut + Send + 'static,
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
                    "replayed step with metadata"
                );
                result
            }
            ReplayDecision::ReExecute { seq } | ReplayDecision::FirstExecution { seq } => {
                // Drop journal lock before executing user code
                drop(journal);

                // Record "started" entry
                self.record_step_started(name, seq).await?;

                // Create the metadata collector for the closure
                let collector = MetadataCollector::new();

                // Execute the closure with the metadata collector
                let result = op(collector.clone()).await;

                // Extract collected metadata
                let metadata = collector.take();

                // Journal the result WITH metadata
                self.record_step_result_with_metadata(name, seq, &result, metadata).await?;

                result
            }
        }
    }

    /// Record the result of a step with optional metadata (internal helper).
    async fn record_step_result_with_metadata<T: Serialize>(
        &self,
        name: &str,
        seq: u64,
        result: &Result<T>,
        metadata: Option<serde_json::Value>,
    ) -> Result<()> {
        match result {
            Ok(value) => {
                let output = serialize(value)?;
                let update = JournalEntryUpdate {
                    completed_at: Some(now_millis()),
                    output: Some(&output),
                    error: None,
                    metadata: metadata.as_ref(),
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
                    metadata: metadata.as_ref(),
                };
                self.backend.update_journal_entry(
                    &self.workflow_id, seq, update
                ).await
            }
        }
    }
}
```

#### Combined: run_with_progress_and_metadata()

For LLM streaming with cost tracking, provide a combined variant:

```rust
impl Ctx {
    /// Execute a step with both progress streaming and metadata collection.
    ///
    /// Combines `run_with_progress()` and `run_with_metadata()` into a
    /// single call. The closure receives both a `ProgressSender` and a
    /// `MetadataCollector`.
    pub async fn run_with_progress_and_metadata<T, F, Fut>(
        &self,
        name: &str,
        op: F,
    ) -> Result<(T, ProgressReceiver)>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce(ProgressSender, MetadataCollector) -> Fut + Send + 'static,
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
                let _ = tx.send(ProgressEvent::Done);
                drop(tx);
                Ok((result?, progress_rx))
            }
            ReplayDecision::ReExecute { seq } | ReplayDecision::FirstExecution { seq } => {
                drop(journal);
                self.record_step_started(name, seq).await?;

                let progress_tx = ProgressSender::new(tx.clone());
                let collector = MetadataCollector::new();

                let result = op(progress_tx, collector.clone()).await;
                let metadata = collector.take();

                match &result {
                    Ok(_) => { let _ = tx.send(ProgressEvent::Done); }
                    Err(e) => { let _ = tx.send(ProgressEvent::Error(e.to_string())); }
                }
                drop(tx);

                self.record_step_result_with_metadata(name, seq, &result, metadata).await?;
                Ok((result?, progress_rx))
            }
        }
    }
}
```

### Schema Update: metadata column

The `metadata` column should already exist in the journal table schema (Task 05). If not, this task adds it:

```sql
-- In the workflow_journal table (from Task 05)
ALTER TABLE workflow_journal ADD COLUMN metadata TEXT;
-- metadata is stored as JSON text
```

The `JournalEntryUpdate` struct (from Task 08) needs a `metadata` field:

```rust
pub struct JournalEntryUpdate<'a> {
    pub completed_at: Option<u64>,
    pub output: Option<&'a [u8]>,
    pub error: Option<&'a [u8]>,
    pub metadata: Option<&'a serde_json::Value>,  // NEW
}
```

### `ferrite-core/src/lib.rs` (update)

```rust
pub mod metadata;
// ... existing modules ...
```

## Design Notes

- **Metadata survives replay**: Unlike progress events (Task 36), metadata IS stored in the journal. This is essential because cost aggregation queries (Task 38) need to read metadata from historical runs. Metadata is written once during the original execution and preserved through any number of replays.

- **MetadataCollector uses Arc<Mutex>**: The collector may be cloned and moved into async blocks. The `Mutex` is a `std::sync::Mutex` (not tokio) because `set()` is non-async and fast. The `Arc` allows the closure to own a clone while `run_with_metadata()` reads the final value after the closure completes.

- **Last-write-wins semantics**: If `meta.set()` is called multiple times, only the last value is stored. This simplifies the API -- callers do not need to worry about merging metadata. In practice, metadata is set once after the LLM response is received.

- **JSON storage**: Metadata is stored as JSON text in the `metadata` column. This is flexible (any serializable struct works) and queryable (SQLite's `json_extract()` can be used in cost aggregation).

- **Combined variant**: `run_with_progress_and_metadata()` avoids the need to choose between streaming and metadata. This is the expected method for production LLM calls that need both real-time streaming and cost tracking.

## Acceptance Criteria

- [ ] `LlmStepMetadata` struct with model, prompt_tokens, completion_tokens, total_tokens, estimated_cost_usd
- [ ] `MetadataCollector` provides `set()` method that accepts any `Serialize` type
- [ ] `MetadataCollector::set()` uses last-write-wins semantics
- [ ] `ctx.run_with_metadata()` executes the closure with a `MetadataCollector`
- [ ] Metadata is stored in the journal's `metadata` column as JSON
- [ ] On replay, metadata from the original execution is preserved in the journal
- [ ] On replay, the closure is NOT re-executed
- [ ] `JournalEntryUpdate` struct includes the `metadata` field
- [ ] `record_step_result_with_metadata()` helper writes metadata alongside step output
- [ ] `ctx.run_with_progress_and_metadata()` combines progress and metadata
- [ ] `StepMetadata` enum supports `Llm` and `Custom` variants
- [ ] Unit test: metadata is written to journal on first execution
- [ ] Unit test: metadata survives replay (read back from journal after restart)
- [ ] Unit test: MetadataCollector last-write-wins behavior
- [ ] Unit test: run_with_metadata returns the correct result alongside metadata
- [ ] Unit test: combined run_with_progress_and_metadata works correctly
- [ ] Unit test: metadata column in schema is queryable with json_extract
