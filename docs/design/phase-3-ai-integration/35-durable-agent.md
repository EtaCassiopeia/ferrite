# Task 35: DurableAgent High-Level API

**Phase**: 3 - AI Agent Integration
**Depends on**: 34 (DurableTool)
**Blocks**: 39 (AI agent examples)
**Estimated size**: Large PR

---

## Objective

Implement `DurableAgent`, a high-level wrapper around a complete Rig agent (model + tools) that provides a single `durable_agent.prompt(ctx, query)` entry point. This automatically journals each LLM call and tool invocation in the agent's ReAct loop, managing step numbering by iteration so the entire multi-step reasoning process survives crashes and replays deterministically.

## What to Implement

### `ferrite-rig/src/agent.rs`

#### DurableAgent struct

```rust
use rig::agent::{Agent, AgentBuilder};
use rig::completion::CompletionModel;
use rig::tool::Tool;
use ferrite_core::ctx::Ctx;
use crate::completion::DurableCompletionModel;
use crate::tool::DurableTool;
use serde::{Serialize, de::DeserializeOwned};
use std::sync::Arc;

/// A fully durable AI agent that journals every step of its ReAct loop.
///
/// Wraps a Rig `Agent` with `DurableCompletionModel` and `DurableTool`
/// wrappers applied to all components. Provides `prompt()` as the primary
/// interface, which manages the ReAct loop with numbered journal entries.
///
/// # Example
///
/// ```rust
/// let agent = DurableAgent::builder()
///     .model(openai.completion_model("gpt-4o"))
///     .tool(WebSearchTool::new())
///     .tool(CalculatorTool::new())
///     .preamble("You are a helpful assistant.")
///     .max_iterations(10)
///     .build();
///
/// let answer = agent.prompt(&ctx, "What is 2+2?").await?;
/// ```
pub struct DurableAgent<M: CompletionModel> {
    /// The inner Rig agent with durable wrappers applied.
    inner: Agent<DurableCompletionModel<M>>,
    /// Maximum ReAct loop iterations before forced termination.
    max_iterations: usize,
}
```

#### DurableAgentBuilder

```rust
/// Builder for constructing a `DurableAgent` with durable wrappers
/// automatically applied to the model and all tools.
pub struct DurableAgentBuilder<M: CompletionModel> {
    model: Option<M>,
    tools: Vec<Box<dyn ErasedDurableTool>>,
    preamble: Option<String>,
    max_iterations: usize,
}

impl<M: CompletionModel> DurableAgentBuilder<M> {
    pub fn new() -> Self {
        Self {
            model: None,
            tools: Vec::new(),
            preamble: None,
            max_iterations: 10,
        }
    }

    /// Set the completion model. It will be wrapped in DurableCompletionModel
    /// automatically when `build()` is called.
    pub fn model(mut self, model: M) -> Self {
        self.model = Some(model);
        self
    }

    /// Add a tool. It will be wrapped in DurableTool automatically when
    /// `build()` is called.
    pub fn tool<T>(mut self, tool: T) -> Self
    where
        T: Tool + Send + Sync + 'static,
        T::Args: Serialize + Send + Sync + 'static,
        T::Output: Serialize + DeserializeOwned + Send + Sync + 'static,
        T::Error: std::fmt::Display + Send + Sync + 'static,
    {
        self.tools.push(Box::new(ToolHolder(tool)));
        self
    }

    /// Set the system preamble for the agent.
    pub fn preamble(mut self, preamble: impl Into<String>) -> Self {
        self.preamble = Some(preamble.into());
        self
    }

    /// Set the maximum number of ReAct loop iterations (default: 10).
    pub fn max_iterations(mut self, n: usize) -> Self {
        self.max_iterations = n;
        self
    }

    /// Build the DurableAgent. The `ctx` is required to set up
    /// durable wrappers on the model and tools.
    pub fn build(self, ctx: Arc<Ctx>) -> Result<DurableAgent<M>> {
        let model = self.model.ok_or(DurableError::Config("model is required".into()))?;

        // Wrap the model for durable execution
        let durable_model = DurableCompletionModel::new(model, ctx.clone());

        // Start building the inner Rig agent
        let mut builder = AgentBuilder::new(durable_model);

        if let Some(preamble) = self.preamble {
            builder = builder.preamble(&preamble);
        }

        // Wrap each tool for durable execution and add to the agent
        for tool in self.tools {
            tool.add_to_agent(&mut builder, ctx.clone());
        }

        Ok(DurableAgent {
            inner: builder.build(),
            max_iterations: self.max_iterations,
        })
    }
}

impl<M: CompletionModel> DurableAgent<M> {
    /// Create a new builder.
    pub fn builder() -> DurableAgentBuilder<M> {
        DurableAgentBuilder::new()
    }
}
```

#### The `prompt()` Method -- Durable ReAct Loop

```rust
impl<M> DurableAgent<M>
where
    M: CompletionModel + Send + Sync + 'static,
    M::Response: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    /// Run a prompt through the agent's ReAct loop with full durability.
    ///
    /// Each iteration of the loop is journaled:
    /// - LLM calls are journaled as `llm_call_<N>`
    /// - Tool invocations are journaled as `tool_<N>_<tool_name>`
    ///
    /// On replay, all previously completed steps are replayed from the
    /// journal without calling the LLM or executing tools. The agent
    /// continues from where it left off after the last journaled step.
    pub async fn prompt(
        &self,
        ctx: &Ctx,
        query: &str,
    ) -> Result<String, ferrite_core::error::DurableError> {
        // Delegate to the inner Rig agent, which uses our DurableCompletionModel
        // and DurableTool wrappers. The wrappers handle journaling transparently.
        let response = self.inner.prompt(query).await.map_err(|e| {
            ferrite_core::error::DurableError::Step {
                step_name: "agent_prompt".to_string(),
                source: Box::new(e),
            }
        })?;

        Ok(response)
    }

    /// Run a prompt with a conversation history for multi-turn interactions.
    pub async fn prompt_with_history(
        &self,
        ctx: &Ctx,
        query: &str,
        history: Vec<rig::completion::Message>,
    ) -> Result<String, ferrite_core::error::DurableError> {
        let response = self.inner
            .prompt_with_history(query, history)
            .await
            .map_err(|e| {
                ferrite_core::error::DurableError::Step {
                    step_name: "agent_prompt_with_history".to_string(),
                    source: Box::new(e),
                }
            })?;

        Ok(response)
    }
}
```

#### Manual ReAct Loop (Advanced)

For users who need fine-grained control over the agent loop, expose a manual iteration API:

```rust
impl<M> DurableAgent<M>
where
    M: CompletionModel + Send + Sync + 'static,
    M::Response: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    /// Run a ReAct loop with explicit iteration control.
    ///
    /// Each iteration is a separate journaled step, giving the user
    /// visibility into each round of the reasoning process. This is
    /// useful for long-running agents that should use `continue_as_new`
    /// to bound journal growth.
    pub async fn react_loop(
        &self,
        ctx: &Ctx,
        query: &str,
    ) -> Result<String, ferrite_core::error::DurableError> {
        let mut messages = Vec::new();
        let mut iteration = 0u32;

        loop {
            if iteration as usize >= self.max_iterations {
                return Err(ferrite_core::error::DurableError::Step {
                    step_name: format!("react_iteration_{}", iteration),
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        format!(
                            "agent exceeded maximum iterations ({})",
                            self.max_iterations
                        ),
                    )),
                });
            }

            // Each LLM call in the loop gets a numbered step name.
            // The DurableCompletionModel handles journaling, but we
            // wrap each iteration for visibility.
            let step_name = format!("react_iteration_{}", iteration);

            let response = ctx.run(&step_name, || async {
                // Build the prompt with accumulated messages
                let full_query = if messages.is_empty() {
                    query.to_string()
                } else {
                    // Include tool results from previous iterations
                    format_with_history(query, &messages)
                };

                self.inner.prompt(&full_query).await.map_err(|e| {
                    ferrite_core::error::DurableError::Step {
                        step_name: step_name.clone(),
                        source: Box::new(e),
                    }
                })
            }).await?;

            // Check if the agent is done (no tool calls in the response)
            if is_final_response(&response) {
                return Ok(response);
            }

            messages.push(response);
            iteration += 1;
        }
    }
}
```

#### Type-Erased Tool Holder (for builder pattern)

```rust
/// Type-erased trait for holding tools in the builder before ctx is available.
trait ErasedDurableTool: Send + Sync {
    fn add_to_agent(
        self: Box<Self>,
        builder: &mut AgentBuilder<DurableCompletionModel<impl CompletionModel>>,
        ctx: Arc<Ctx>,
    );
}

/// Concrete holder for a specific tool type.
struct ToolHolder<T: Tool>(T);

impl<T> ErasedDurableTool for ToolHolder<T>
where
    T: Tool + Send + Sync + 'static,
    T::Args: Serialize + Send + Sync + 'static,
    T::Output: Serialize + DeserializeOwned + Send + Sync + 'static,
    T::Error: std::fmt::Display + Send + Sync + 'static,
{
    fn add_to_agent(
        self: Box<Self>,
        builder: &mut AgentBuilder<DurableCompletionModel<impl CompletionModel>>,
        ctx: Arc<Ctx>,
    ) {
        let durable_tool = DurableTool::new(self.0, ctx);
        builder.tool(durable_tool);
    }
}
```

### `ferrite-rig/src/lib.rs` (update)

```rust
pub mod completion;
pub mod tool;
pub mod agent;

pub mod prelude {
    pub use crate::completion::DurableCompletionModel;
    pub use crate::tool::DurableTool;
    pub use crate::agent::{DurableAgent, DurableAgentBuilder};
}
```

## Design Notes

- **Delegation to Rig's agent loop**: Where possible, `DurableAgent` delegates to Rig's built-in `Agent::prompt()`. The durability comes from the wrapped `DurableCompletionModel` and `DurableTool` instances inside the agent, not from reimplementing the ReAct loop. This means ferrite benefits from Rig's improvements automatically.

- **Manual `react_loop()` for advanced use**: Some users need explicit iteration control -- for example, to call `ctx.continue_as_new()` after N iterations to bound journal growth in unbounded agent loops. The manual loop wraps each iteration in its own `ctx.run()` for visibility.

- **Step naming convention**: The automatic numbering produces a clear timeline in the journal: `llm_0` (first LLM call), `tool:web_search_0` (first tool call), `llm_1` (second LLM call after tool result), etc. The `react_iteration_<N>` names in the manual loop provide coarse-grained visibility.

- **Builder defers ctx binding**: The builder collects tools as type-erased holders. The `ctx` is only provided at `build()` time. This allows the builder to be constructed in a workflow function before the `ctx` is threaded through.

- **max_iterations safety**: Default 10 iterations prevents runaway loops. Users can override with `max_iterations()`. Exceeding the limit produces a clear error. For truly unbounded agents, use `react_loop()` with `continue_as_new` to start fresh periodically.

## Acceptance Criteria

- [ ] `DurableAgent::builder()` provides a fluent builder API
- [ ] Builder accepts any `CompletionModel` and any number of `Tool` instances
- [ ] `build(ctx)` wraps the model in `DurableCompletionModel` and all tools in `DurableTool`
- [ ] `prompt(ctx, query)` delegates to the inner Rig agent with durable wrappers active
- [ ] Each LLM call in the ReAct loop is journaled with a unique step name
- [ ] Each tool call in the ReAct loop is journaled with a unique step name
- [ ] On replay, all previously completed LLM and tool calls are replayed from journal
- [ ] The agent resumes from the exact point of failure after a crash
- [ ] `max_iterations` is enforced, defaulting to 10
- [ ] Exceeding max iterations returns a clear error
- [ ] `react_loop()` provides manual iteration control with per-iteration journaling
- [ ] `prompt_with_history()` supports multi-turn conversations
- [ ] Unit test: single-turn prompt with no tool calls
- [ ] Unit test: multi-turn ReAct loop with tool calls, verify journal entries
- [ ] Unit test: crash after first LLM call, verify replay and continuation
- [ ] Unit test: crash after tool call, verify tool is not re-executed
- [ ] Unit test: max_iterations exceeded produces error
- [ ] Integration test: full ReAct loop with mock LLM and mock tool
