# Task 39: AI Agent Examples

**Phase**: 3 - AI Agent Integration
**Depends on**: 33-38 (all Phase 3 tasks)
**Blocks**: Phase 5 (documentation)
**Estimated size**: Medium PR

---

## Objective

Build two complete example applications that demonstrate ferrite's AI agent integration. The single-agent example shows a crash-proof ReAct agent with LLM calls and tool use. The multi-agent example demonstrates a coordinator workflow that fans out to specialized child agent workflows and aggregates their results. Together, these examples serve as both validation of the Phase 3 features and as reference implementations for users.

## What to Implement

### `examples/ai-agent/` -- Single ReAct Agent

#### `examples/ai-agent/Cargo.toml`

```toml
[package]
name = "example-ai-agent"
version = "0.1.0"
edition = "2024"
publish = false

[dependencies]
ferrite = { path = "../../ferrite" }
ferrite-rig = { path = "../../ferrite-rig" }
ferrite-sqlite = { path = "../../ferrite-sqlite" }
rig-core = "0.8"
tokio = { version = "1", features = ["full"] }
tracing = "0.1"
tracing-subscriber = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

#### `examples/ai-agent/src/main.rs`

```rust
//! # Durable AI Agent Example
//!
//! Demonstrates a crash-proof ReAct agent that:
//! 1. Takes a research question as input
//! 2. Uses an LLM (via Rig) to reason about the question
//! 3. Calls tools (web search, calculator) to gather information
//! 4. Produces a final answer
//!
//! Key features demonstrated:
//! - `DurableCompletionModel`: LLM responses are journaled; zero cost on replay
//! - `DurableTool`: Tool results are journaled; no duplicate side effects
//! - `DurableAgent`: Full ReAct loop survives crashes
//! - `ctx.run_with_metadata()`: Token counts and cost tracking
//! - `engine.workflow_cost()`: Post-hoc cost aggregation
//!
//! ## Running
//!
//! ```sh
//! OPENAI_API_KEY=sk-... cargo run --example ai-agent
//! ```
//!
//! ## Crash Recovery
//!
//! Kill the process mid-execution and restart. The agent picks up
//! where it left off, replaying completed LLM calls and tool
//! invocations from the journal without re-executing them.

use ferrite::prelude::*;
use ferrite_rig::prelude::*;
use rig::providers::openai;
use serde::{Serialize, Deserialize};

// --- Custom Tool: Web Search (simulated) ---

#[derive(Debug, Serialize, Deserialize)]
struct WebSearchArgs {
    query: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WebSearchResult {
    title: String,
    snippet: String,
    url: String,
}

struct WebSearchTool;

impl rig::tool::Tool for WebSearchTool {
    const NAME: &'static str = "web_search";

    type Args = WebSearchArgs;
    type Output = Vec<WebSearchResult>;
    type Error = std::io::Error;

    fn definition(&self, _prompt: String) -> rig::tool::ToolDefinition {
        rig::tool::ToolDefinition {
            name: "web_search".to_string(),
            description: "Search the web for information.".to_string(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "The search query"
                    }
                },
                "required": ["query"]
            }),
        }
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        // Simulated web search results.
        // In production, this would call a real search API.
        tracing::info!(query = %args.query, "executing web search");

        // Simulate network latency
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        Ok(vec![
            WebSearchResult {
                title: format!("Result for: {}", args.query),
                snippet: "This is a simulated search result with relevant information.".into(),
                url: "https://example.com/result".into(),
            },
        ])
    }
}

// --- Workflow Definition ---

#[durable]
async fn research_agent(ctx: &Ctx, question: String) -> Result<String> {
    tracing::info!(question = %question, "starting research agent");

    // Initialize the OpenAI client from environment
    let openai = openai::Client::from_env();

    // Wrap the model for durable execution
    let model = DurableCompletionModel::new(
        openai.completion_model("gpt-4o"),
        ctx.into(),
    );

    // Wrap tools for durable execution
    let search = DurableTool::new(WebSearchTool, ctx.into());

    // Build the durable agent
    let agent = DurableAgent::builder()
        .model(model)
        .tool(search)
        .preamble(
            "You are a research assistant. Use the web_search tool to find \
             information, then synthesize a comprehensive answer. Always cite \
             your sources."
        )
        .max_iterations(5)
        .build(ctx.into())?;

    // Run the agent -- every LLM call and tool invocation is journaled
    let answer = agent.prompt(ctx, &question).await?;

    // Log completion
    tracing::info!(
        workflow_id = %ctx.workflow_id(),
        answer_length = answer.len(),
        "research agent completed"
    );

    Ok(answer)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("info,ferrite=debug")
        .init();

    // Build the engine
    let engine = Engine::builder()
        .backend(SqliteBackend::open("./ai-agent.db").await?)
        .build()
        .await?;

    engine.register("research_agent", research_agent);
    engine.start().await?;

    // Start the workflow
    let question = "What are the latest advances in quantum computing?";
    tracing::info!(question = %question, "starting workflow");

    let handle = engine
        .start_workflow("wf-research-1", "research_agent", question.into())
        .await?;

    // Wait for the result
    let answer: String = handle.result().await?;
    println!("\n--- Research Result ---\n{}\n", answer);

    // Query the cost
    let cost = engine.workflow_cost("wf-research-1").await?;
    println!("--- Cost Summary ---");
    println!("Total tokens: {}", cost.total_tokens);
    println!("Estimated cost: ${:.4}", cost.estimated_usd);
    for (model, mc) in &cost.by_model {
        println!("  {}: {} tokens, ${:.4}", model, mc.total_tokens, mc.estimated_usd);
    }

    engine.shutdown().await?;
    Ok(())
}
```

#### Crash Recovery Demonstration Script

```rust
// examples/ai-agent/src/crash_demo.rs
//
// Run this with: cargo run --example ai-agent --bin crash_demo
//
// This binary demonstrates crash recovery:
// 1. Starts a workflow
// 2. Kills itself after a configured delay (simulating a crash)
// 3. On restart, the workflow resumes from the journal
//
// Watch the logs: replayed steps show "replayed step from journal"
// instead of making actual LLM/tool calls.

use ferrite::prelude::*;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter("info,ferrite=debug")
        .init();

    let engine = Engine::builder()
        .backend(SqliteBackend::open("./ai-agent-crash.db").await?)
        .build()
        .await?;

    engine.register("research_agent", research_agent);
    engine.start().await?;

    // Check if workflow already exists (resuming after crash)
    let handle = match engine.get_workflow("wf-crash-demo").await? {
        Some(handle) => {
            tracing::info!("resuming existing workflow after crash");
            handle
        }
        None => {
            tracing::info!("starting new workflow");
            let handle = engine
                .start_workflow("wf-crash-demo", "research_agent", "Explain CRISPR".into())
                .await?;

            // Simulate crash after 2 seconds
            let crash_delay = std::env::var("CRASH_DELAY_MS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(2000);

            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(crash_delay)).await;
                tracing::warn!("simulating crash!");
                std::process::exit(1);
            });

            handle
        }
    };

    let result: String = handle.result().await?;
    println!("\nResult: {}\n", result);

    let cost = engine.workflow_cost("wf-crash-demo").await?;
    println!("Tokens used: {} (cost: ${:.4})", cost.total_tokens, cost.estimated_usd);

    engine.shutdown().await?;
    Ok(())
}
```

### `examples/multi-agent/` -- Coordinator with Child Agent Workflows

#### `examples/multi-agent/Cargo.toml`

```toml
[package]
name = "example-multi-agent"
version = "0.1.0"
edition = "2024"
publish = false

[dependencies]
ferrite = { path = "../../ferrite" }
ferrite-rig = { path = "../../ferrite-rig" }
ferrite-sqlite = { path = "../../ferrite-sqlite" }
rig-core = "0.8"
tokio = { version = "1", features = ["full"] }
tracing = "0.1"
tracing-subscriber = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

#### `examples/multi-agent/src/main.rs`

```rust
//! # Multi-Agent Coordinator Example
//!
//! Demonstrates the fan-out/fan-in pattern with specialized agent workflows:
//!
//! 1. **Coordinator workflow** receives a complex research task
//! 2. Breaks it into sub-tasks and spawns **child workflows** for each:
//!    - `research_agent`: gathers information from web sources
//!    - `data_agent`: performs calculations and data analysis
//!    - `synthesis_agent`: combines research and data into a final report
//! 3. Collects child results and produces the final output
//!
//! Key features demonstrated:
//! - `ctx.child()`: spawning child workflows for sub-tasks
//! - Fan-out: multiple agents running in parallel
//! - Fan-in: coordinator waits for all children and aggregates results
//! - Cost aggregation across the entire workflow tree
//! - `continue_as_new` for unbounded agent loops
//!
//! ## Architecture
//!
//! ```
//!                    ┌─────────────────┐
//!                    │   Coordinator    │
//!                    │    Workflow      │
//!                    └───────┬─────────┘
//!                            │
//!              ┌─────────────┼─────────────┐
//!              ▼             ▼             ▼
//!     ┌────────────┐ ┌────────────┐ ┌────────────┐
//!     │  Research   │ │   Data     │ │ Synthesis  │
//!     │   Agent    │ │   Agent    │ │   Agent    │
//!     └────────────┘ └────────────┘ └────────────┘
//! ```

use ferrite::prelude::*;
use ferrite_rig::prelude::*;
use rig::providers::openai;
use serde::{Serialize, Deserialize};

// --- Input/Output types ---

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResearchTask {
    topic: String,
    depth: String, // "shallow", "medium", "deep"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResearchResult {
    findings: Vec<String>,
    sources: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DataAnalysis {
    metrics: Vec<(String, f64)>,
    summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FinalReport {
    title: String,
    research_findings: ResearchResult,
    data_analysis: DataAnalysis,
    synthesis: String,
    total_cost: Option<f64>,
}

// --- Research Agent (child workflow) ---

#[durable]
async fn research_agent(ctx: &Ctx, task: ResearchTask) -> Result<ResearchResult> {
    let openai = openai::Client::from_env();
    let model = DurableCompletionModel::new(
        openai.completion_model("gpt-4o"),
        ctx.into(),
    );

    let agent = DurableAgent::builder()
        .model(model)
        .tool(DurableTool::new(WebSearchTool, ctx.into()))
        .preamble("You are a research specialist. Search for information and return structured findings.")
        .build(ctx.into())?;

    let result = agent.prompt(ctx, &format!(
        "Research the following topic at {} depth: {}",
        task.depth, task.topic
    )).await?;

    // Parse the agent's response into structured data
    let findings = ctx.run("parse_findings", || async {
        // In practice, you might use another LLM call to structure the output
        Ok(ResearchResult {
            findings: vec![result],
            sources: vec!["https://example.com".to_string()],
        })
    }).await?;

    Ok(findings)
}

// --- Data Agent (child workflow) ---

#[durable]
async fn data_agent(ctx: &Ctx, topic: String) -> Result<DataAnalysis> {
    let openai = openai::Client::from_env();
    let model = DurableCompletionModel::new(
        openai.completion_model("gpt-4o"),
        ctx.into(),
    );

    let agent = DurableAgent::builder()
        .model(model)
        .preamble("You are a data analyst. Provide quantitative analysis and metrics.")
        .build(ctx.into())?;

    let analysis_text = agent.prompt(ctx, &format!(
        "Provide quantitative analysis and key metrics for: {}", topic
    )).await?;

    let analysis = ctx.run("parse_analysis", || async {
        Ok(DataAnalysis {
            metrics: vec![("relevance_score".to_string(), 0.85)],
            summary: analysis_text,
        })
    }).await?;

    Ok(analysis)
}

// --- Synthesis Agent (child workflow) ---

#[durable]
async fn synthesis_agent(ctx: &Ctx, input: SynthesisInput) -> Result<String> {
    let openai = openai::Client::from_env();
    let model = DurableCompletionModel::new(
        openai.completion_model("gpt-4o"),
        ctx.into(),
    );

    let agent = DurableAgent::builder()
        .model(model)
        .preamble("You are a synthesis specialist. Combine research and data into a coherent report.")
        .build(ctx.into())?;

    let prompt = format!(
        "Synthesize the following into a comprehensive report:\n\n\
         Research Findings:\n{}\n\n\
         Data Analysis:\n{}\n\n\
         Original Topic: {}",
        serde_json::to_string_pretty(&input.research)?,
        serde_json::to_string_pretty(&input.data)?,
        input.topic,
    );

    agent.prompt(ctx, &prompt).await
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SynthesisInput {
    topic: String,
    research: ResearchResult,
    data: DataAnalysis,
}

// --- Coordinator Workflow ---

#[durable]
async fn coordinator(ctx: &Ctx, topic: String) -> Result<FinalReport> {
    tracing::info!(topic = %topic, "coordinator starting");

    // Step 1: Plan the research (simple step, journaled)
    let task = ctx.run("plan_research", || async {
        Ok(ResearchTask {
            topic: topic.clone(),
            depth: "deep".to_string(),
        })
    }).await?;

    // Step 2: Fan out to child workflows
    // Research and data agents run in parallel as child workflows
    let research_handle = ctx.child(
        "child-research",
        "research_agent",
        task.clone(),
    ).await?;

    let data_handle = ctx.child(
        "child-data",
        "data_agent",
        topic.clone(),
    ).await?;

    // Step 3: Fan in -- wait for both children to complete
    let research_result: ResearchResult = research_handle.result().await?;
    let data_result: DataAnalysis = data_handle.result().await?;

    tracing::info!("research and data agents completed, starting synthesis");

    // Step 4: Synthesis agent combines the results
    let synthesis_input = SynthesisInput {
        topic: topic.clone(),
        research: research_result.clone(),
        data: data_result.clone(),
    };

    let synthesis_handle = ctx.child(
        "child-synthesis",
        "synthesis_agent",
        synthesis_input,
    ).await?;

    let synthesis: String = synthesis_handle.result().await?;

    // Step 5: Assemble the final report
    let report = ctx.run("assemble_report", || async {
        Ok(FinalReport {
            title: format!("Research Report: {}", topic),
            research_findings: research_result,
            data_analysis: data_result,
            synthesis,
            total_cost: None, // Filled in by the caller
        })
    }).await?;

    Ok(report)
}

// --- Continue-as-new for Unbounded Loops ---

/// Demonstrates an agent that runs indefinitely, using continue_as_new
/// to prevent unbounded journal growth.
#[durable]
async fn monitoring_agent(ctx: &Ctx, config: MonitorConfig) -> Result<()> {
    let openai = openai::Client::from_env();
    let model = DurableCompletionModel::new(
        openai.completion_model("gpt-4o-mini"),
        ctx.into(),
    );

    let agent = DurableAgent::builder()
        .model(model)
        .preamble("You are a monitoring agent. Analyze metrics and report anomalies.")
        .max_iterations(3)
        .build(ctx.into())?;

    // Process a batch of iterations
    for i in 0..config.batch_size {
        let step = format!("monitor_check_{}", i);
        ctx.run(&step, || async {
            let analysis = agent.prompt(ctx, "Check current system metrics for anomalies.").await?;
            tracing::info!(iteration = i, analysis = %analysis, "monitoring check");
            Ok(())
        }).await?;

        ctx.sleep(std::time::Duration::from_secs(config.interval_secs)).await?;
    }

    // Continue as new to reset the journal and prevent unbounded growth
    ctx.continue_as_new(MonitorConfig {
        batch_size: config.batch_size,
        interval_secs: config.interval_secs,
        iteration: config.iteration + config.batch_size,
    }).await
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MonitorConfig {
    batch_size: u64,
    interval_secs: u64,
    iteration: u64,
}

// --- Main ---

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter("info,ferrite=debug")
        .init();

    let engine = Engine::builder()
        .backend(SqliteBackend::open("./multi-agent.db").await?)
        .build()
        .await?;

    // Register all workflows
    engine.register("coordinator", coordinator);
    engine.register("research_agent", research_agent);
    engine.register("data_agent", data_agent);
    engine.register("synthesis_agent", synthesis_agent);
    engine.register("monitoring_agent", monitoring_agent);
    engine.start().await?;

    // Run the coordinator
    let handle = engine
        .start_workflow("wf-multi-1", "coordinator", "Impact of AI on healthcare".into())
        .await?;

    let report: FinalReport = handle.result().await?;

    println!("\n=== {} ===\n", report.title);
    println!("Research Findings:");
    for finding in &report.research_findings.findings {
        println!("  - {}", finding);
    }
    println!("\nData Analysis: {}", report.data_analysis.summary);
    println!("\nSynthesis:\n{}", report.synthesis);

    // Aggregate costs across the entire workflow tree
    let coordinator_cost = engine.workflow_cost("wf-multi-1").await?;
    let research_cost = engine.workflow_cost("child-research").await?;
    let data_cost = engine.workflow_cost("child-data").await?;
    let synthesis_cost = engine.workflow_cost("child-synthesis").await?;

    let total_tokens = coordinator_cost.total_tokens
        + research_cost.total_tokens
        + data_cost.total_tokens
        + synthesis_cost.total_tokens;

    let total_usd = coordinator_cost.estimated_usd
        + research_cost.estimated_usd
        + data_cost.estimated_usd
        + synthesis_cost.estimated_usd;

    println!("\n=== Cost Summary ===");
    println!("Coordinator: {} tokens, ${:.4}", coordinator_cost.total_tokens, coordinator_cost.estimated_usd);
    println!("Research:    {} tokens, ${:.4}", research_cost.total_tokens, research_cost.estimated_usd);
    println!("Data:        {} tokens, ${:.4}", data_cost.total_tokens, data_cost.estimated_usd);
    println!("Synthesis:   {} tokens, ${:.4}", synthesis_cost.total_tokens, synthesis_cost.estimated_usd);
    println!("─────────────────────────────");
    println!("Total:       {} tokens, ${:.4}", total_tokens, total_usd);

    engine.shutdown().await?;
    Ok(())
}
```

## Design Notes

- **Simulated tools for portability**: The web search tool returns simulated results so the example runs without external API keys (except for the LLM provider). In a real application, the tool would call a search API.

- **Fan-out/fan-in with child workflows**: The coordinator spawns child workflows using `ctx.child()` (from Task 23-24). Each child runs as an independent workflow with its own journal. This means each agent's LLM calls are separately journaled and independently recoverable. If the data agent crashes, only the data agent is re-executed.

- **continue_as_new for unbounded loops**: The monitoring agent example demonstrates the pattern for long-running agents that would otherwise grow an unbounded journal. After a batch of iterations, it calls `ctx.continue_as_new()` (from Task 25) to start fresh with a new journal while preserving the logical continuation.

- **Cost aggregation across workflow trees**: The multi-agent example manually aggregates costs from parent and child workflows. A future enhancement could add `engine.workflow_tree_cost()` that recursively aggregates child workflow costs.

- **Crash recovery narrative**: The crash_demo script is designed to be run, killed, and restarted to visually demonstrate the replay behavior. The tracing output makes it clear which steps are replayed vs. re-executed.

## Acceptance Criteria

- [ ] `examples/ai-agent/` compiles and runs with a configured LLM provider
- [ ] Single-agent example demonstrates DurableCompletionModel, DurableTool, and DurableAgent
- [ ] Single-agent example demonstrates ctx.run_with_metadata() for token tracking
- [ ] Single-agent example demonstrates engine.workflow_cost() for cost queries
- [ ] Crash demo script demonstrates recovery: kill and restart produces correct result
- [ ] On replay, LLM calls show "replayed step from journal" in logs
- [ ] On replay, tool calls are not re-executed
- [ ] `examples/multi-agent/` compiles and runs
- [ ] Multi-agent example demonstrates ctx.child() for fan-out to specialized agents
- [ ] Multi-agent example demonstrates fan-in: coordinator waits for all children
- [ ] Multi-agent example demonstrates cross-workflow cost aggregation
- [ ] Monitoring agent demonstrates continue_as_new for unbounded loops
- [ ] All workflows are registered with descriptive names
- [ ] Examples include clear documentation comments explaining the patterns
- [ ] Examples use tracing for observability
- [ ] README in each example directory explains how to run and what to expect
