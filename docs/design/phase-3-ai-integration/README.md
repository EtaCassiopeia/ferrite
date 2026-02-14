# Phase 3: AI Agent Integration

**Goal**: First-class Rig framework integration that makes LLM calls and tool invocations durable, with zero token cost on replay.

**Duration estimate**: Weeks 9-11

**Deliverable**: A `ferrite-rig` crate providing `DurableCompletionModel`, `DurableTool`, and `DurableAgent` wrappers that journal every LLM response and tool result. Streaming progress, token/cost metadata, and cost aggregation queries round out the AI-native feature set. Two complete examples demonstrate crash-proof single-agent and multi-agent workflows.

---

## Tasks (in order)

| # | Task | Depends On | Key Files |
|---|------|-----------|-----------|
| 33 | [DurableCompletionModel (Rig wrapper)](./33-durable-completion-model.md) | Phase 2, 01 (ferrite-rig crate) | `ferrite-rig/src/completion.rs` |
| 34 | [DurableTool (Rig wrapper)](./34-durable-tool.md) | 33 | `ferrite-rig/src/tool.rs` |
| 35 | [DurableAgent high-level API](./35-durable-agent.md) | 34 | `ferrite-rig/src/agent.rs` |
| 36 | [ctx.run_with_progress() for streaming](./36-run-with-progress.md) | Phase 2 (09 Ctx type) | `ferrite-core/src/ctx.rs` |
| 37 | [ctx.run_with_metadata() for token/cost tracking](./37-run-with-metadata.md) | Phase 2 (09 Ctx type) | `ferrite-core/src/ctx.rs`, `ferrite-core/src/metadata.rs` |
| 38 | [LLM cost aggregation queries](./38-llm-cost-aggregation.md) | 37 | `ferrite-core/src/cost.rs`, `ferrite-sqlite/src/cost.rs` |
| 39 | [AI agent examples](./39-ai-agent-examples.md) | 33-38 | `examples/ai-agent/`, `examples/multi-agent/` |

---

## Dependency Graph

```
Phase 2 (complete)
  |
  +---> 33 (DurableCompletionModel) ---> 34 (DurableTool) ---> 35 (DurableAgent)
  |                                                                     |
  +---> 36 (ctx.run_with_progress)                                      |
  |                                                                     v
  +---> 37 (ctx.run_with_metadata) ---> 38 (LLM cost aggregation) --> 39 (Examples)
```

Tasks 33-35 form a linear chain (Rig wrappers). Tasks 36 and 37 are independent `Ctx` extensions that can be built in parallel with the Rig chain. Task 38 depends on 37 for metadata. Task 39 ties everything together.

---

## Exit Criteria

After completing Phase 3, the following must work:

```rust
use ferrite::prelude::*;
use ferrite_rig::prelude::*;
use rig::providers::openai;

#[durable]
async fn research_agent(ctx: &Ctx, query: String) -> Result<String> {
    // Wrap an OpenAI model for durable execution
    let openai = openai::Client::from_env();
    let model = DurableCompletionModel::new(openai.completion_model("gpt-4o"));

    // Wrap tools for durable execution
    let search = DurableTool::new(WebSearchTool::new());

    // Build a durable agent that journals every LLM call and tool invocation
    let agent = DurableAgent::builder()
        .model(model)
        .tool(search)
        .preamble("You are a research assistant.")
        .build();

    // Each prompt call journals the full ReAct loop
    let answer = agent.prompt(ctx, &query).await?;
    Ok(answer)
}

#[tokio::main]
async fn main() -> Result<()> {
    let engine = Engine::builder()
        .backend(SqliteBackend::open("./ferrite.db").await?)
        .build()
        .await?;

    engine.register("research_agent", research_agent);
    engine.start().await?;

    let handle = engine.start_workflow("wf-1", "research_agent", "Explain CRISPR".into()).await?;
    let result: String = handle.result().await?;

    // Query costs after completion
    let cost = engine.workflow_cost("wf-1").await?;
    println!("Total tokens: {}, Cost: ${:.4}", cost.total_tokens, cost.estimated_usd);

    engine.shutdown().await?;
    Ok(())
}
```

Additionally:
- If the process crashes after the first LLM call in the ReAct loop, on restart that call is replayed from the journal (zero tokens consumed) and the agent continues from where it left off.
- Tool invocations are replayed without re-executing side effects.
- `ctx.run_with_progress()` streams tokens to clients in real-time during live execution.
- `ctx.run_with_metadata()` captures token counts and cost estimates in the journal.
- `engine.workflow_cost()` aggregates all LLM costs for a workflow.
- The multi-agent example demonstrates fan-out/fan-in with child workflows for different specialized agents.
