# Task 33: DurableCompletionModel (Rig Wrapper)

**Phase**: 3 - AI Agent Integration
**Depends on**: Phase 2 complete, 01 (ferrite-rig crate skeleton)
**Blocks**: 34 (DurableTool), 35 (DurableAgent)
**Estimated size**: Medium PR

---

## Objective

Implement `DurableCompletionModel<M>`, a wrapper around Rig's `CompletionModel` trait that journals LLM responses via `ctx.run()`. On replay, the journaled response is returned without calling the LLM, achieving zero token cost for replayed steps. This is the foundational building block for making AI agent workflows durable.

## What to Implement

### `ferrite-rig/src/completion.rs`

#### DurableCompletionModel struct

```rust
use rig::completion::{CompletionModel, CompletionRequest, CompletionResponse, CompletionError};
use ferrite_core::ctx::Ctx;
use serde::{Serialize, de::DeserializeOwned};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Wraps a Rig `CompletionModel` to make LLM calls durable.
///
/// Every completion request is journaled via `ctx.run()`. On replay,
/// the journaled response is returned without calling the underlying
/// model -- zero tokens consumed, zero cost incurred.
pub struct DurableCompletionModel<M: CompletionModel> {
    inner: M,
    ctx: Arc<Ctx>,
    call_counter: AtomicU64,
    step_prefix: String,
}

impl<M: CompletionModel> DurableCompletionModel<M> {
    /// Create a new durable completion model wrapping the given Rig model.
    ///
    /// `ctx` is the workflow context used for journaling.
    /// `step_prefix` is an optional prefix for journal step names (defaults to "llm").
    pub fn new(inner: M, ctx: Arc<Ctx>) -> Self {
        Self {
            inner,
            ctx,
            call_counter: AtomicU64::new(0),
            step_prefix: "llm".to_string(),
        }
    }

    /// Set a custom step name prefix for journal entries.
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.step_prefix = prefix.into();
        self
    }

    fn next_step_name(&self) -> String {
        let n = self.call_counter.fetch_add(1, Ordering::SeqCst);
        format!("{}_{}", self.step_prefix, n)
    }
}
```

#### CompletionModel trait implementation

The key idea: wrap the inner model's `completion()` call inside `ctx.run()`, which handles journaling and replay automatically.

```rust
/// Serializable wrapper for the completion response.
/// Rig's CompletionResponse may not implement Serialize/DeserializeOwned
/// directly, so we define a thin serializable envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournaledCompletionResponse {
    /// The raw text content of the completion.
    pub content: String,
    /// The model identifier that produced this response.
    pub model: String,
    /// Raw JSON of the full response for providers that include extra fields.
    /// Stored so we can reconstruct a full CompletionResponse on replay.
    pub raw_response: Option<serde_json::Value>,
}

impl<M> CompletionModel for DurableCompletionModel<M>
where
    M: CompletionModel + Send + Sync + 'static,
    M::Response: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    type Response = M::Response;

    async fn completion(
        &self,
        request: CompletionRequest,
    ) -> Result<CompletionResponse<Self::Response>, CompletionError> {
        let step_name = self.next_step_name();
        let inner = &self.inner;

        // Journal the full CompletionResponse. On replay, ctx.run() returns
        // the journaled value without calling the closure.
        let response = self.ctx.run(&step_name, || async {
            inner.completion(request).await.map_err(|e| {
                ferrite_core::error::DurableError::Step {
                    step_name: step_name.clone(),
                    source: Box::new(e),
                }
            })
        }).await?;

        Ok(response)
    }
}
```

#### Alternative: Non-trait approach with explicit journaling

If Rig's `CompletionResponse` does not satisfy `Serialize + DeserializeOwned` for all providers, use the envelope approach:

```rust
impl<M> DurableCompletionModel<M>
where
    M: CompletionModel + Send + Sync + 'static,
{
    /// Make a durable completion call, journaling just the text content.
    /// Use this if `M::Response` does not implement Serialize.
    pub async fn durable_completion(
        &self,
        request: CompletionRequest,
    ) -> Result<String, ferrite_core::error::DurableError> {
        let step_name = self.next_step_name();
        let inner = &self.inner;

        self.ctx.run(&step_name, || async {
            let response = inner.completion(request).await.map_err(|e| {
                ferrite_core::error::DurableError::Step {
                    step_name: step_name.clone(),
                    source: Box::new(e),
                }
            })?;
            // Extract the text content for journaling
            Ok(response.choice.content)
        }).await
    }
}
```

### `ferrite-rig/src/lib.rs`

```rust
pub mod completion;
pub mod tool;      // Task 34
pub mod agent;     // Task 35

pub mod prelude {
    pub use crate::completion::DurableCompletionModel;
    // pub use crate::tool::DurableTool;       // Task 34
    // pub use crate::agent::DurableAgent;     // Task 35
}
```

### Serialize + DeserializeOwned Bound Enforcement

The `M::Response` bound is critical. At compile time, if a provider's response type does not implement `Serialize + DeserializeOwned`, the user gets a clear error. We document this requirement and provide guidance:

```rust
/// Trait alias for types that can be journaled.
pub trait Journalable: Serialize + DeserializeOwned + Send + Sync + 'static {}
impl<T: Serialize + DeserializeOwned + Send + Sync + 'static> Journalable for T {}
```

## Design Notes

- **Atomic counter for step names**: Each LLM call gets a unique, monotonically increasing step name (`llm_0`, `llm_1`, ...). This ensures deterministic replay ordering even if multiple calls happen in a single workflow execution.

- **Zero token cost on replay**: This is the primary value proposition. When a workflow resumes after a crash, all previously completed LLM calls return instantly from the journal. The LLM provider is never contacted for replayed steps.

- **Envelope serialization as fallback**: Not all Rig provider response types may implement `Serialize`. The `JournaledCompletionResponse` envelope captures the essential content. The trait-based approach is preferred when the response type is serializable.

- **Arc<Ctx> sharing**: The `DurableCompletionModel` holds an `Arc<Ctx>` because it may outlive the scope where it was created (e.g., when passed into a Rig agent builder). The `Ctx` itself uses interior mutability for journal state.

- **Error mapping**: Rig's `CompletionError` is mapped to ferrite's `DurableError::Step` so it can be journaled alongside the step. On replay, the error is also replayed -- a step that failed will fail again deterministically.

## Acceptance Criteria

- [ ] `DurableCompletionModel<M>` wraps any `M: CompletionModel`
- [ ] Implements `CompletionModel` trait (or provides `durable_completion()` method)
- [ ] First execution calls the inner model and journals the response via `ctx.run()`
- [ ] Replay returns the journaled response without calling the inner model
- [ ] `M::Response: Serialize + DeserializeOwned` is enforced at compile time
- [ ] Step names are unique and monotonically increasing (`llm_0`, `llm_1`, ...)
- [ ] Custom step prefix works (`with_prefix("gpt4o")` produces `gpt4o_0`, `gpt4o_1`)
- [ ] Errors from the inner model are properly journaled
- [ ] Unit test: mock CompletionModel, verify journaling on first call
- [ ] Unit test: mock CompletionModel, verify replay returns cached response without calling inner
- [ ] Unit test: verify zero calls to inner model on replay
- [ ] Unit test: error journaling -- failed LLM call replays as failure
