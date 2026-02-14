# Task 34: DurableTool (Rig Wrapper)

**Phase**: 3 - AI Agent Integration
**Depends on**: 33 (DurableCompletionModel)
**Blocks**: 35 (DurableAgent)
**Estimated size**: Medium PR

---

## Objective

Implement `DurableTool<T>`, a wrapper around Rig's `Tool` trait that journals tool invocation results via `ctx.run()`. Tools execute once on first invocation and replay from the journal on subsequent runs. This ensures that side-effecting tool calls (web searches, API calls, database writes) are never duplicated after a crash and restart.

## What to Implement

### `ferrite-rig/src/tool.rs`

#### DurableTool struct

```rust
use rig::tool::{Tool, ToolError};
use ferrite_core::ctx::Ctx;
use serde::{Serialize, de::DeserializeOwned};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Wraps a Rig `Tool` to make tool invocations durable.
///
/// Every tool call is journaled via `ctx.run()`. On replay, the journaled
/// result is returned without re-executing the tool -- preventing duplicate
/// side effects (API calls, writes, etc.).
pub struct DurableTool<T: Tool> {
    inner: T,
    ctx: Arc<Ctx>,
    call_counter: AtomicU64,
}

impl<T: Tool> DurableTool<T> {
    /// Create a new durable tool wrapping the given Rig tool.
    pub fn new(inner: T, ctx: Arc<Ctx>) -> Self {
        Self {
            inner,
            ctx,
            call_counter: AtomicU64::new(0),
        }
    }

    fn next_step_name(&self) -> String {
        let n = self.call_counter.fetch_add(1, Ordering::SeqCst);
        format!("tool:{}_{}", T::NAME, n)
    }
}
```

#### Tool trait implementation

```rust
impl<T> Tool for DurableTool<T>
where
    T: Tool + Send + Sync + 'static,
    T::Args: Serialize + Send + Sync + 'static,
    T::Output: Serialize + DeserializeOwned + Send + Sync + 'static,
    T::Error: std::fmt::Display + Send + Sync + 'static,
{
    const NAME: &'static str = T::NAME;

    type Args = T::Args;
    type Output = T::Output;
    type Error = T::Error;

    /// Tool definition is delegated to the inner tool unchanged.
    fn definition(&self, _prompt: String) -> rig::tool::ToolDefinition {
        self.inner.definition(_prompt)
    }

    /// Execute the tool durably. On first invocation, runs the tool and
    /// journals the result. On replay, returns the journaled result.
    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let step_name = self.next_step_name();
        let inner = &self.inner;

        // Journal the tool output. On replay, ctx.run() returns the
        // journaled value without calling the closure.
        let result = self.ctx.run(&step_name, || async {
            inner.call(args).await.map_err(|e| {
                ferrite_core::error::DurableError::Step {
                    step_name: step_name.clone(),
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        e.to_string(),
                    )),
                }
            })
        }).await;

        // Map DurableError back to Tool::Error if needed
        result.map_err(|e| /* map back to T::Error */)
    }
}
```

#### Error Handling Strategy

Tool errors need bidirectional mapping: `T::Error` must be captured for journaling, and replayed errors must be converted back. We use a serializable error envelope:

```rust
/// Serializable wrapper for tool errors that can be journaled.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournaledToolError {
    pub tool_name: String,
    pub message: String,
    /// Optional structured error data for tools that provide it.
    pub data: Option<serde_json::Value>,
}

/// Result type that can be journaled -- wraps both success and error cases.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JournaledToolResult<O> {
    Ok(O),
    Err(JournaledToolError),
}
```

With this envelope, the actual `ctx.run()` call journals the entire result (success or failure):

```rust
async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
    let step_name = self.next_step_name();
    let inner = &self.inner;

    let journaled: JournaledToolResult<Self::Output> = self.ctx.run(
        &step_name,
        || async {
            match inner.call(args).await {
                Ok(output) => Ok(JournaledToolResult::Ok(output)),
                Err(e) => Ok(JournaledToolResult::Err(JournaledToolError {
                    tool_name: T::NAME.to_string(),
                    message: e.to_string(),
                    data: None,
                })),
            }
        },
    ).await?;

    match journaled {
        JournaledToolResult::Ok(output) => Ok(output),
        JournaledToolResult::Err(err) => {
            // Reconstruct the tool error from the journaled message.
            // This requires T::Error to be reconstructable from a string,
            // or we provide a generic ToolError variant.
            Err(ToolError::new(err.message))
        }
    }
}
```

#### Args Serialization for Debugging

Tool arguments are serialized into the journal metadata for observability, even though they are not needed for replay (only the output is replayed):

```rust
// Optional: log the tool args for debugging/observability
if tracing::enabled!(tracing::Level::DEBUG) {
    if let Ok(args_json) = serde_json::to_value(&args) {
        tracing::debug!(
            workflow_id = %self.ctx.workflow_id(),
            step = %step_name,
            tool = T::NAME,
            args = %args_json,
            "executing durable tool"
        );
    }
}
```

### `ferrite-rig/src/lib.rs` (update)

```rust
pub mod completion;
pub mod tool;
// pub mod agent;     // Task 35

pub mod prelude {
    pub use crate::completion::DurableCompletionModel;
    pub use crate::tool::DurableTool;
    // pub use crate::agent::DurableAgent;     // Task 35
}
```

## Design Notes

- **`tool:` prefix in step names**: Tool steps are named `tool:<TOOL_NAME>_<N>` (e.g., `tool:web_search_0`, `tool:calculator_1`). The `tool:` prefix distinguishes them from LLM calls (`llm_0`) in the journal, making it easy to query and visualize agent behavior.

- **One execution, permanent result**: The fundamental guarantee is that a tool's `call()` method runs exactly once for a given step. If the process crashes after the tool executes but before the journal is committed, the step is re-executed on recovery (this is the same at-least-once guarantee as `ctx.run()`). Once journaled, the result is permanent.

- **T::Args must be Serialize**: Required for debug logging and potential future features (argument diffing for non-determinism detection). It is NOT required for replay -- only the output is replayed.

- **T::Output must be Serialize + DeserializeOwned**: Required for journaling. This is the hard requirement. Types like `String`, `serde_json::Value`, and any `#[derive(Serialize, Deserialize)]` struct satisfy this.

- **Error envelope pattern**: Tool errors are wrapped in `JournaledToolResult` so that both success and failure are deterministically replayed. A tool that failed on first execution will fail identically on replay.

## Acceptance Criteria

- [ ] `DurableTool<T>` wraps any `T: Tool`
- [ ] Implements Rig's `Tool` trait
- [ ] `definition()` delegates to the inner tool unchanged
- [ ] First execution calls `inner.call(args)` and journals the result via `ctx.run()`
- [ ] Replay returns the journaled result without calling the inner tool
- [ ] `T::Output: Serialize + DeserializeOwned` enforced at compile time
- [ ] `T::Args: Serialize` enforced at compile time
- [ ] Step names follow the pattern `tool:<NAME>_<N>`
- [ ] Tool errors are journaled and replayed deterministically
- [ ] `JournaledToolResult` correctly wraps both Ok and Err variants
- [ ] Unit test: mock Tool, verify first execution journals the output
- [ ] Unit test: mock Tool, verify replay returns cached output without calling inner
- [ ] Unit test: tool error journaling -- failed tool call replays as failure
- [ ] Unit test: multiple calls to the same tool produce unique step names
- [ ] Unit test: different tools produce distinct step name prefixes
