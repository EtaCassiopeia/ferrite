# RFC: `ferrite` -- An Embeddable Durable Execution Engine for AI Agents in Rust

| Field          | Value                                          |
|----------------|-------------------------------------------------|
| **RFC Number** | 0001                                            |
| **Title**      | Embeddable Durable Execution Engine for AI Agents |
| **Status**     | Draft                                           |
| **Created**    | 2026-02-12                                      |
| **Author**     | [Author Name]                                   |

---

## Table of Contents

1. [Summary](#1-summary)
2. [Motivation](#2-motivation)
3. [Prior Art & Landscape Analysis](#3-prior-art--landscape-analysis)
4. [Architecture Overview](#4-architecture-overview)
5. [Core Concepts](#5-core-concepts)
6. [User-Facing API Design](#6-user-facing-api-design)
7. [Proc Macro Expansion](#7-proc-macro-expansion)
8. [Journal & Replay Mechanics](#8-journal--replay-mechanics)
9. [Determinism Guarantees](#9-determinism-guarantees)
10. [Storage Layer](#10-storage-layer)
11. [AI Agent Integration](#11-ai-agent-integration)
12. [Error Handling & Retry Policies](#12-error-handling--retry-policies)
13. [Timers, Sleeps & Durable Promises](#13-timers-sleeps--durable-promises)
14. [Saga & Compensation Patterns](#14-saga--compensation-patterns)
15. [Versioning Strategy](#15-versioning-strategy)
16. [Child Workflows & Multi-Agent Coordination](#16-child-workflows--multi-agent-coordination)
17. [Observability](#17-observability)
18. [Query Layer (DataFusion + Arrow Flight SQL)](#18-query-layer-datafusion--arrow-flight-sql)
19. [Distribution Model (Future)](#19-distribution-model-future)
20. [eBPF Instrumentation (Future)](#20-ebpf-instrumentation-future)
21. [Performance Targets & Benchmarks](#21-performance-targets--benchmarks)
22. [Testing Strategy](#22-testing-strategy)
23. [Crate Structure & Dependencies](#23-crate-structure--dependencies)
24. [Milestone Roadmap](#24-milestone-roadmap)
25. [Risks & Mitigations](#25-risks--mitigations)
26. [Open Questions](#26-open-questions)
27. [References](#27-references)

---

## 1. Summary

`ferrite` is an embeddable, library-first durable execution engine written in Rust, designed specifically for building fault-tolerant AI agent workflows. It provides deterministic replay-based durability using SQLite (WAL mode) as its default storage backend, with a pluggable `Backend` trait for alternative stores.

Unlike Temporal (requires a separate server cluster), Restate (requires a separate process), or DBOS (requires Postgres), `ferrite` is a **library that runs inside your process**. You add it as a dependency, annotate your async functions with `#[durable]`, and your workflows automatically survive process crashes, restarts, and deployments.

The primary use case is making AI agent loops (ReAct, multi-step tool use, multi-agent coordination, human-in-the-loop) crash-proof without introducing infrastructure complexity.

```rust
use ferrite::prelude::*;

#[durable]
async fn research_agent(ctx: &Ctx, query: String) -> Result<Report> {
    // Each step is journaled. If the process crashes and restarts,
    // completed steps are replayed from the journal -- the LLM is
    // NOT called again for already-completed steps.
    let plan = ctx.run("plan", || llm.chat("Create a research plan for: {query}")).await?;

    let mut findings = Vec::new();
    for source in plan.sources {
        let result = ctx.run("search", || search_api.query(&source)).await?;
        findings.push(result);
    }

    // This step can pause for hours waiting for human approval.
    // The workflow survives process restarts during the wait.
    let approved = ctx.signal::<bool>("human_approval").await?;
    if !approved {
        return Err(Error::rejected("Human rejected findings"));
    }

    let report = ctx.run("synthesize", || llm.chat("Synthesize: {findings:?}")).await?;
    Ok(report)
}
```

---

## 2. Motivation

### The Problem

AI agents are inherently long-running, multi-step, and unreliable:

1. **LLM calls take 1-30 seconds each**, and an agent loop may make dozens of calls.
2. **Tool calls have side effects** (sending emails, writing to databases, calling APIs). Retrying from scratch is wasteful and potentially dangerous.
3. **Human-in-the-loop** patterns require workflows that pause for hours or days.
4. **Multi-agent coordination** means workflows span multiple independent agents with handoffs.
5. **Process crashes happen** -- deployments, OOM kills, hardware failures, cloud spot evictions.

Without durable execution, a crash mid-workflow means:
- Wasted LLM tokens (re-calling already-answered prompts)
- Duplicate side effects (sending the same email twice)
- Lost state (conversation context, intermediate results)
- Manual recovery (operators must figure out where the workflow stopped)

### Why Not Use Temporal/Restate/DBOS?

| System | Issue for AI Agent Developers |
|--------|-------------------------------|
| **Temporal** | Requires running a 4-service cluster + Postgres/Cassandra. Massive operational overhead. Workflow history limits (50K events) are easily hit by agent loops. |
| **Restate** | Requires a separate process. No embedded/library mode. Written in Java (Rust SDK is a client, not the engine). |
| **DBOS** | Requires Postgres. Python/TypeScript only. Tightly coupled to their cloud platform. |
| **Golem** | Requires WASM compilation. Not a native Rust library. |
| **Durable (iopsystems)** | Requires WASM + separate server. Not embeddable. |

### The Gap

There is no Rust library that provides:
- **Embeddable** durable execution (no separate server)
- **AI-agent-aware** APIs (LLM call journaling, tool wrapping, streaming support)
- **SQLite-based** storage (zero infrastructure)
- **Rust-native** async/await integration with `#[durable]` proc macro
- **Production-grade** observability (OpenTelemetry, optional eBPF probes)

`ferrite` fills this gap.

### Target Users

1. **Rust AI agent developers** using Rig, llm-chain, or direct API clients
2. **Backend developers** building agentic features into existing Rust services
3. **Infrastructure teams** wanting durable workflows without Temporal's operational cost
4. **Embedded/edge deployments** where a database server is unavailable

---

## 3. Prior Art & Landscape Analysis

### Durable Execution Engines

| Engine | Language | Architecture | Storage | Key Insight |
|--------|----------|-------------|---------|-------------|
| **Temporal** | Go (server), multi-lang SDKs | Client-server, sharded | Postgres/Cassandra/MySQL | Command vs Event model; worker-based execution |
| **Restate** | Rust (server), multi-lang SDKs | Separate process, partitioned | Bifrost replicated log + RocksDB | Journal entries per invocation; epoch-based fencing |
| **DBOS** | Python/TypeScript | Library (in-process) | Postgres | Step-level transactional checkpointing |
| **durabletask-go** | Go | Library (in-process) | SQLite/Postgres/MSSQL | Simplified event sourcing; LockedBy pattern |
| **Inngest** | TypeScript | Platform/server | Cloud-managed | Step-function-style with event-driven triggers |
| **Golem** | Rust (runtime) | WASM-based | Distributed | WASM heap/stack snapshots for full state capture |

### Rust-Specific Projects

| Project | Stars | Status | Why It's Not Sufficient |
|---------|-------|--------|------------------------|
| **Duroxide** | ~15 | Experimental | Proof-of-concept; no production features |
| **Obelisk** | ~440 | Active | Server architecture, not a library |
| **iopsystems/durable** | ~120 | Active | Requires WASM + separate server |

### Key Architectural Decisions from Prior Art

**Temporal's Command vs Event model**: The SDK produces Commands (intent); the server converts them into Events (facts). During replay, the SDK validates its Commands match the recorded Events. This separation is elegant but requires a server.

**DBOS's step-level transactional recording**: Each step's output is recorded in the same database transaction as the step's business logic. This provides true exactly-once for database operations without replay.

**Restate's journal entries**: Each invocation has a journal of typed entries (Input, Output, GetState, SetState, Sleep, Call, Run, etc.). On replay, entries are fed back to the SDK. This is the cleanest model for a library-first engine.

**durabletask-go's SQLite model**: Uses `LockedBy`/`LockExpiration` columns for distributed locking, `VisibleTime` for durable timers, and `WITHOUT ROWID` for event history. Proven in Azure Durable Functions.

`ferrite` takes the **Restate journal model** (simplest, cleanest), the **durabletask-go SQLite patterns** (embedded, proven), and the **DBOS step-level recording** (no full replay needed in the common case), combining them into a Rust-native library.

---

## 4. Architecture Overview

```
┌──────────────────────────────────────────────────────────────────────┐
│                         User Application                             │
│                                                                      │
│   #[durable]                                                         │
│   async fn my_workflow(ctx: &Ctx) -> Result<Output> {                │
│       let a = ctx.run("step_a", || do_something()).await?;           │
│       let b = ctx.run("step_b", || do_other(a)).await?;              │
│       Ok(b)                                                          │
│   }                                                                  │
└───────────┬──────────────────────────────────────────────────────────┘
            │
            ▼
┌──────────────────────────────────────────────────────────────────────┐
│                         ferrite Runtime                               │
│                                                                      │
│  ┌─────────────┐  ┌──────────────┐  ┌────────────────────────────┐  │
│  │  Worker      │  │  Scheduler   │  │  Recovery Manager          │  │
│  │  (executes   │  │  (timers,    │  │  (scans for incomplete     │  │
│  │   workflows, │  │   delayed    │  │   workflows on startup,    │  │
│  │   manages    │  │   events,    │  │   resumes them)            │  │
│  │   replay)    │  │   polling)   │  │                            │  │
│  └──────┬──────┘  └──────┬───────┘  └────────────┬───────────────┘  │
│         │                │                        │                   │
│         ▼                ▼                        ▼                   │
│  ┌──────────────────────────────────────────────────────────────┐    │
│  │                    Journal Engine                             │    │
│  │                                                              │    │
│  │  - Append journal entries (Run, Sleep, Signal, Child, etc.)  │    │
│  │  - Replay journal entries on recovery                        │    │
│  │  - Manage step counter and determinism validation            │    │
│  │  - Snapshot/compact long histories                           │    │
│  └──────────────────────────┬───────────────────────────────────┘    │
│                             │                                        │
│                             ▼                                        │
│  ┌──────────────────────────────────────────────────────────────┐    │
│  │                   Backend Trait                               │    │
│  │                                                              │    │
│  │  fn load_journal(...)    fn persist_entry(...)               │    │
│  │  fn load_workflow(...)   fn update_workflow(...)              │    │
│  │  fn enqueue_timer(...)   fn poll_timers(...)                 │    │
│  │  fn send_signal(...)     fn recv_signal(...)                 │    │
│  └──────────┬───────────────────────────────┬───────────────────┘    │
│             │                               │                        │
│     ┌───────▼───────┐               ┌───────▼───────┐               │
│     │ SqliteBackend │               │ PostgresBackend│  (future)    │
│     │ (default)     │               │ (opt-in)       │               │
│     └───────────────┘               └────────────────┘               │
└──────────────────────────────────────────────────────────────────────┘
```

### Key Design Principles

1. **Library, not a server.** `ferrite` runs inside your process. No separate deployment.
2. **Journal-replay, not state-machine serialization.** Rust's compiler-generated async state machines cannot be serialized (pinning, lifetimes, opaque types). Instead, we re-execute the workflow from the top and skip completed steps by returning their journaled results.
3. **Deterministic by construction.** The `Ctx` API is the only way to perform side effects. Operations outside `Ctx` (direct I/O, system clock, RNG) will not be journaled and will cause non-determinism on replay. Rust's type system enforces this at the API level.
4. **SQLite-first.** WAL mode, `synchronous=NORMAL`, 1 writer + N readers. Zero infrastructure.
5. **AI-agent-aware.** First-class support for LLM call journaling, tool wrapping, streaming, and human-in-the-loop patterns.

---

## 5. Core Concepts

### 5.1 Workflows

A **workflow** is an async function annotated with `#[durable]`. It represents a logical unit of work that must complete reliably. Workflows can run for seconds, hours, or months.

```rust
#[durable]
async fn process_order(ctx: &Ctx, order: Order) -> Result<Receipt> {
    // ...
}
```

Workflows are identified by a **workflow ID** (user-provided or auto-generated UUID) and a **run ID** (changes on continue-as-new). The combination `(workflow_id, run_id)` is globally unique.

### 5.2 Steps (Journaled Side Effects)

A **step** is an operation whose result is recorded in the journal. On replay, the recorded result is returned without re-executing the operation.

```rust
let result = ctx.run("step_name", || async {
    // This closure runs only on first execution.
    // On replay, the recorded result is returned.
    http_client.post("https://api.example.com/charge").send().await
}).await?;
```

Steps are identified by their **sequence number** within the workflow. The sequence is determined by the order of `ctx.run()` / `ctx.sleep()` / `ctx.signal()` calls, which must be deterministic.

### 5.3 Journal

The **journal** is an ordered sequence of entries associated with a workflow execution. Each entry records the type of operation, its input/output, and metadata.

```
Journal for workflow "order-123":
  [0] Run("validate_input")     -> Ok(ValidatedOrder{...})
  [1] Run("charge_payment")     -> Ok(PaymentId("pay_abc"))
  [2] Sleep(30s)                -> Completed
  [3] Run("check_fraud_result") -> Ok(FraudResult::Clear)
  [4] Run("ship_order")         -> Ok(TrackingNumber("TRK-456"))
```

### 5.4 Replay

When a workflow is **recovered** after a crash, the engine:

1. Loads the journal from the backend.
2. Re-executes the workflow function from the beginning.
3. For each `ctx.run()` / `ctx.sleep()` / etc., checks if a journal entry exists at the current sequence number.
4. If yes: returns the recorded result without executing the closure.
5. If no: this is the **resumption point**. Execute the closure, record the result, and continue.

```
Crash happened after step [3].

Recovery replay:
  [0] ctx.run("validate_input")     -> replay from journal (skip)
  [1] ctx.run("charge_payment")     -> replay from journal (skip)
  [2] ctx.sleep(30s)                -> replay from journal (skip)
  [3] ctx.run("check_fraud_result") -> replay from journal (skip)
  [4] ctx.run("ship_order")         -> NO journal entry -> EXECUTE LIVE
```

### 5.5 Signals

A **signal** is an external event delivered to a running workflow. Signals enable human-in-the-loop patterns and inter-workflow communication.

```rust
// In the workflow:
let approval: bool = ctx.signal("needs_approval").await?;

// From outside:
engine.signal("order-123", "needs_approval", true).await?;
```

The signal value is persisted in the inbox and delivered to the workflow when it reaches the corresponding `ctx.signal()` call. If the workflow hasn't reached that point yet, the signal is buffered.

### 5.6 Timers

A **timer** (durable sleep) pauses workflow execution for a specified duration. The timer survives process restarts.

```rust
ctx.sleep(Duration::from_secs(86400)).await?; // Sleep for 1 day
```

Timers are stored in the `timers` table with a `fire_at` timestamp. A background polling loop checks for due timers and delivers them as inbox events.

---

## 6. User-Facing API Design

### 6.1 Engine Configuration and Startup

```rust
use ferrite::{Engine, SqliteBackend, EngineConfig};

// Create the engine with default SQLite backend
let engine = Engine::builder()
    .backend(SqliteBackend::open("./ferrite.db").await?)
    .worker_threads(4)                          // concurrent workflow executions
    .max_journal_entries(10_000)                 // auto continue-as-new threshold
    .timer_poll_interval(Duration::from_secs(1))
    .recovery_batch_size(100)                   // workflows recovered per batch on startup
    .build()
    .await?;

// Register workflow functions
engine.register("process_order", process_order);
engine.register("research_agent", research_agent);

// Start the engine (begins recovery of incomplete workflows)
engine.start().await?;
```

### 6.2 The `Ctx` Type (Workflow Context)

The `Ctx` type is the primary API surface for workflow authors. It is passed to every `#[durable]` function and provides all durable operations.

```rust
pub struct Ctx { /* internal fields, not public */ }

impl Ctx {
    /// Execute a named side effect. The closure runs only on first execution.
    /// On replay, the recorded result is returned.
    pub async fn run<T, F, Fut>(
        &self,
        name: &str,
        op: F,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static;

    /// Sleep for a durable duration. Survives process restarts.
    pub async fn sleep(&self, duration: Duration) -> Result<()>;

    /// Wait for a named signal from outside the workflow.
    pub async fn signal<T: DeserializeOwned + Send + 'static>(
        &self,
        name: &str,
    ) -> Result<T>;

    /// Start a child workflow and wait for its result.
    pub async fn child<T, F, Fut>(
        &self,
        id: &str,
        workflow_fn: F,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce(&Ctx) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static;

    /// Get the current workflow ID.
    pub fn workflow_id(&self) -> &str;

    /// Get the current deterministic timestamp (not system clock).
    pub fn now(&self) -> DateTime<Utc>;

    /// Generate a deterministic random number.
    pub fn random(&self) -> u64;

    /// Get a deterministic UUID.
    pub fn uuid(&self) -> Uuid;

    /// Continue-as-new: restart the workflow with fresh journal,
    /// carrying forward the given state.
    pub async fn continue_as_new<T: Serialize + Send + 'static>(
        &self,
        input: T,
    ) -> Result<Never>;
}
```

### 6.3 Starting and Managing Workflows

```rust
// Start a new workflow
let handle = engine.start_workflow(
    "order-123",                // workflow ID
    "process_order",            // registered workflow name
    Order { item: "widget" },   // input (must be Serialize)
).await?;

// Wait for completion
let receipt: Receipt = handle.result().await?;

// Or interact with it
engine.signal("order-123", "needs_approval", true).await?;

// Cancel a running workflow
engine.cancel("order-123").await?;

// Query workflow status
let status = engine.status("order-123").await?;
// status: WorkflowStatus { id, name, status: Running, created_at, updated_at, ... }

// List workflows
let running = engine.list_workflows()
    .status(Status::Running)
    .created_after(yesterday)
    .limit(100)
    .execute()
    .await?;
```

### 6.4 The `WorkflowHandle` Type

```rust
pub struct WorkflowHandle<T> {
    workflow_id: String,
    _phantom: PhantomData<T>,
}

impl<T: DeserializeOwned + Send + 'static> WorkflowHandle<T> {
    /// Wait for the workflow to complete and return its result.
    pub async fn result(self) -> Result<T>;

    /// Cancel the workflow.
    pub async fn cancel(&self) -> Result<()>;

    /// Send a signal to the workflow.
    pub async fn signal<S: Serialize + Send + 'static>(
        &self,
        name: &str,
        value: S,
    ) -> Result<()>;

    /// Get current status without waiting.
    pub async fn status(&self) -> Result<WorkflowStatus>;
}
```

---

## 7. Proc Macro Expansion

The `#[durable]` proc macro transforms a workflow function to run within a durable context. Here is what it generates:

### User Code

```rust
#[durable]
async fn process_order(ctx: &Ctx, order: Order) -> Result<Receipt> {
    let validated = ctx.run("validate", || validate(order.clone())).await?;
    let payment = ctx.run("pay", || charge(validated.total)).await?;
    Ok(Receipt { payment })
}
```

### Expanded Code

```rust
fn process_order(
    ctx: &Ctx,
    order: Order,
) -> impl Future<Output = Result<Receipt>> + Send + '_ {
    async move {
        let validated = ctx.run("validate", || validate(order.clone())).await?;
        let payment = ctx.run("pay", || charge(validated.total)).await?;
        Ok(Receipt { payment })
    }
}

// Registration metadata generated by the macro
inventory::submit! {
    ferrite::WorkflowRegistration {
        name: "process_order",
        factory: |ctx: &Ctx, input: serde_json::Value| -> BoxFuture<'_, Result<serde_json::Value>> {
            Box::pin(async move {
                let order: Order = serde_json::from_value(input)?;
                let result = process_order(ctx, order).await?;
                Ok(serde_json::to_value(result)?)
            })
        },
    }
}
```

### Macro Responsibilities

1. **No transformation of the async body.** The function body runs as-is. The macro does NOT attempt to transform the async state machine.
2. **Generate registration metadata.** Using the `inventory` crate pattern, the macro registers the workflow so `engine.register()` can find it by name.
3. **Deserialize input / serialize output.** The macro generates the glue code to convert between `serde_json::Value` and the function's typed parameters.

The heavy lifting (journal replay, step counting, context propagation) is all done by `Ctx` at runtime, not by the macro.

---

## 8. Journal & Replay Mechanics

### 8.1 Journal Entry Types

```rust
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum JournalEntryType {
    /// A side-effect execution (ctx.run)
    Run,
    /// A durable sleep (ctx.sleep)
    Sleep,
    /// A signal wait (ctx.signal)
    Signal,
    /// A child workflow invocation (ctx.child)
    ChildWorkflow,
    /// A deterministic value (ctx.now, ctx.random, ctx.uuid)
    SideEffect,
    /// A version marker for workflow evolution
    Version,
    /// Workflow completed successfully
    Completed,
    /// Workflow failed with an error
    Failed,
    /// Workflow cancelled
    Cancelled,
}
```

### 8.2 Journal Entry Structure

```rust
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct JournalEntry {
    /// Monotonically increasing sequence number within the workflow
    pub seq: u64,
    /// The type of this entry
    pub entry_type: JournalEntryType,
    /// Human-readable step name (for debugging/observability)
    pub step_name: Option<String>,
    /// When this step started executing
    pub started_at: Option<u64>,    // epoch millis
    /// When this step completed (None if still pending)
    pub completed_at: Option<u64>,  // epoch millis
    /// Serialized output (if completed successfully)
    pub output: Option<Vec<u8>>,
    /// Serialized error (if failed)
    pub error: Option<Vec<u8>>,
    /// Step-specific metadata (timer deadline, child workflow ID, etc.)
    pub metadata: Option<Vec<u8>>,
    /// OpenTelemetry trace context for cross-process correlation
    pub trace_context: Option<HashMap<String, String>>,
}
```

### 8.3 Replay Algorithm

```
fn replay_or_execute(ctx, seq, step_name, operation):
    entry = journal.get(ctx.workflow_id, seq)

    if entry exists AND entry.completed_at is not None:
        // REPLAY: return cached result
        if entry.output is not None:
            return deserialize(entry.output)
        if entry.error is not None:
            return Err(deserialize(entry.error))

    if entry exists AND entry.completed_at is None:
        // INCOMPLETE: step was started but not finished (crash mid-step)
        // Re-execute the operation
        pass through to execution below

    if entry does not exist:
        // FIRST EXECUTION: record the step and execute
        journal.append(ctx.workflow_id, JournalEntry {
            seq, entry_type, step_name,
            started_at: now(),
            completed_at: None,
            ...
        })

    // Execute the operation
    result = operation.execute().await

    // Record the result
    journal.update(ctx.workflow_id, seq, JournalEntry {
        completed_at: now(),
        output: serialize(result) if Ok,
        error: serialize(err) if Err,
    })

    return result
```

### 8.4 Determinism Validation

On replay, the engine validates that the workflow code is producing the same sequence of operations as the original execution:

```rust
fn validate_replay(expected: &JournalEntry, actual_step_name: &str, actual_type: JournalEntryType)
    -> Result<()>
{
    if expected.entry_type != actual_type {
        return Err(Error::NonDeterminism {
            seq: expected.seq,
            expected: format!("{:?}({})", expected.entry_type, expected.step_name.as_deref().unwrap_or("?")),
            actual: format!("{:?}({actual_step_name})", actual_type),
            hint: "Workflow code has changed in a way that alters the execution order. \
                   Use ctx.version() to handle workflow evolution.",
        });
    }
    Ok(())
}
```

Non-determinism errors are **fatal** for the workflow. They indicate that the workflow code has changed in an incompatible way. The workflow must be either:
1. Fixed to restore deterministic replay
2. Evolved using `ctx.version()` (see [Versioning Strategy](#15-versioning-strategy))
3. Terminated and restarted with `continue_as_new`

### 8.5 History Compaction

Long-running workflows (especially agent loops) can accumulate thousands of journal entries. To bound replay time:

**Snapshotting:**
```rust
// Periodically (every N steps), save the workflow's logical state
// as a snapshot. On replay, load the snapshot and replay only
// entries after the snapshot point.

impl Ctx {
    async fn maybe_snapshot(&self, state: &impl Serialize) {
        let step_count = self.step_counter();
        if step_count > 0 && step_count % SNAPSHOT_INTERVAL == 0 {
            self.backend.save_snapshot(
                self.workflow_id,
                self.current_seq(),
                serialize(state),
            ).await;
        }
    }
}
```

**Continue-as-New:**
```rust
// For unbounded loops, periodically restart with fresh journal
#[durable]
async fn agent_loop(ctx: &Ctx, mut state: AgentState) -> Result<AgentOutput> {
    for i in 0..MAX_ITERATIONS_PER_RUN {
        state = ctx.run("iterate", || agent_step(&state)).await?;
        if state.is_complete() {
            return Ok(state.into_output());
        }
    }
    // Not done yet -- restart with fresh journal, carrying state forward
    ctx.continue_as_new(state).await
}
```

---

## 9. Determinism Guarantees

### 9.1 Forbidden Operations in Workflow Code

Workflow functions must be **deterministic functions** of their inputs and journal history. The following operations are forbidden in workflow code (outside of `ctx.run()`):

| Forbidden Operation | Why | Use Instead |
|---------------------|-----|-------------|
| `std::time::Instant::now()` / `SystemTime::now()` | Different on each execution | `ctx.now()` |
| `rand::random()` / `thread_rng()` | Non-deterministic | `ctx.random()` |
| `Uuid::new_v4()` | Non-deterministic | `ctx.uuid()` |
| Direct HTTP/DB/file I/O | Side effects | `ctx.run("name", \|\| ...)` |
| `std::thread::spawn()` | Non-deterministic scheduling | Use async tasks within `ctx.run()` |
| `HashMap` iteration | Non-deterministic order | Use `BTreeMap` or `Vec` |
| `tokio::time::sleep()` | Not durable | `ctx.sleep()` |

### 9.2 Enforcement Strategy

Rust's type system provides natural enforcement:

1. **`Ctx` is the only API.** All durable operations go through `Ctx`. There is no way to "accidentally" journal something.
2. **`ctx.run()` takes a closure.** The closure is the boundary between deterministic workflow code and non-deterministic side effects.
3. **No implicit state.** The workflow function receives its input as a parameter and returns its output. There are no global mutable variables.

**What we cannot enforce at compile time:**
- HashMap iteration order (Rust's `HashMap` is non-deterministic by design)
- System clock access via `std::time`
- Direct I/O via `std::fs`, `std::net`, etc.

These are enforced by **documentation, linting (clippy custom lints in the future), and runtime detection** (the engine can detect clock skew between replayed timestamps and actual execution).

### 9.3 The Side-Effect Boundary

```
┌─────────────────────────────────────────┐
│          Deterministic Zone              │
│                                          │
│  Workflow function body                  │
│  - Control flow (if/else, loops, match)  │
│  - Pure computation                      │
│  - ctx.now(), ctx.random(), ctx.uuid()   │
│  - Accessing step results                │
│                                          │
│  ┌────────────────────────────────────┐  │
│  │    ctx.run("name", || { ... })     │  │
│  │                                    │  │
│  │    Non-Deterministic Zone          │  │
│  │    - HTTP calls                    │  │
│  │    - Database queries              │  │
│  │    - LLM API calls                 │  │
│  │    - File I/O                      │  │
│  │    - System clock                  │  │
│  │    - Random numbers                │  │
│  └────────────────────────────────────┘  │
└─────────────────────────────────────────┘
```

---

## 10. Storage Layer

### 10.1 Technology Choice

**SQLite with WAL mode** via `rusqlite` + `tokio-rusqlite`.

Rationale:
- **Zero infrastructure**: No Postgres, no Redis, no server to manage.
- **Embedded**: Runs in-process. No network hop for persistence.
- **Proven**: SQLite handles billions of deployments. WAL mode enables concurrent reads during writes.
- **Performance**: 10,000-50,000 individual transactions/second with WAL + `synchronous=NORMAL`.
- **Minimal dependencies**: `rusqlite` with `bundled` feature compiles SQLite from source. Users have zero external dependencies.

```toml
[dependencies]
rusqlite = { version = "0.31", features = ["bundled"] }
tokio-rusqlite = "0.5"
```

### 10.2 SQLite Configuration

```sql
PRAGMA journal_mode = WAL;           -- Write-ahead logging for concurrent reads
PRAGMA synchronous = NORMAL;         -- Safe in WAL; only checkpoints fsync
PRAGMA busy_timeout = 5000;          -- Wait 5s for locks instead of immediate error
PRAGMA wal_autocheckpoint = 1000;    -- Checkpoint every ~4MB
PRAGMA cache_size = -64000;          -- 64MB page cache
PRAGMA foreign_keys = ON;            -- Enforce referential integrity
PRAGMA temp_store = MEMORY;          -- Temp tables in RAM
PRAGMA mmap_size = 268435456;        -- 256MB memory-mapped I/O
```

**`synchronous=NORMAL` justification**: In WAL mode, a power loss can only lose transactions committed after the most recent checkpoint. For a durable execution engine, this is acceptable because unfinished workflows are replayed on recovery anyway. The lost transactions are at most the last few step recordings, which will be re-executed.

### 10.3 Connection Model

```
┌──────────────────────────────────────┐
│              ferrite Engine           │
│                                      │
│  ┌──────────────────────────┐        │
│  │ Write Connection (1)     │        │
│  │ - tokio::sync::Mutex     │        │
│  │ - All INSERTs, UPDATEs   │        │
│  │ - Batched transactions   │        │
│  └──────────────────────────┘        │
│                                      │
│  ┌──────────────────────────┐        │
│  │ Read Connections (N)     │        │
│  │ - Pool of 4-8 connections│        │
│  │ - ?mode=ro               │        │
│  │ - Status queries         │        │
│  │ - Journal replay reads   │        │
│  │ - List/search workflows  │        │
│  └──────────────────────────┘        │
└──────────────────────────────────────┘
```

One dedicated writer avoids `SQLITE_BUSY` contention. Multiple readers enable concurrent status queries and journal loading without blocking writes.

### 10.4 Database Schema

```sql
-- ============================================================
-- Workflow instance metadata
-- ============================================================
CREATE TABLE workflows (
    id              TEXT PRIMARY KEY,       -- workflow ID (user-provided or UUID)
    run_id          TEXT NOT NULL,          -- execution run ID (changes on continue-as-new)
    name            TEXT NOT NULL,          -- registered workflow function name
    status          TEXT NOT NULL DEFAULT 'PENDING',
                    -- PENDING | RUNNING | COMPLETED | FAILED | CANCELLED | TIMED_OUT
    created_at      INTEGER NOT NULL,      -- epoch millis
    updated_at      INTEGER NOT NULL,      -- epoch millis
    completed_at    INTEGER,               -- epoch millis (NULL while running)
    input           BLOB,                  -- serialized workflow input (MessagePack)
    output          BLOB,                  -- serialized workflow output
    error           BLOB,                  -- serialized error details
    parent_id       TEXT,                  -- parent workflow ID (for child workflows)
    locked_by       TEXT,                  -- worker identity holding execution lock
    lock_expires_at INTEGER,               -- epoch millis
    snapshot        BLOB,                  -- serialized state snapshot (for long histories)
    snapshot_seq    INTEGER                -- journal seq at snapshot time
);

CREATE INDEX idx_workflows_status ON workflows(status);
CREATE INDEX idx_workflows_created ON workflows(created_at);
CREATE INDEX idx_workflows_parent ON workflows(parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX idx_workflows_lock ON workflows(locked_by, lock_expires_at)
    WHERE locked_by IS NOT NULL;

-- ============================================================
-- Journal: step-level output recording for deterministic replay
-- ============================================================
CREATE TABLE journal (
    workflow_id     TEXT NOT NULL,
    seq             INTEGER NOT NULL,       -- monotonic step counter
    entry_type      TEXT NOT NULL,          -- 'run', 'sleep', 'signal', 'child', 'side_effect', 'version'
    step_name       TEXT,                   -- human-readable label
    started_at      INTEGER,               -- epoch millis
    completed_at    INTEGER,               -- epoch millis (NULL = in-progress)
    output          BLOB,                  -- serialized step output (MessagePack)
    error           BLOB,                  -- serialized error
    metadata        BLOB,                  -- step-specific metadata
    trace_context   TEXT,                  -- JSON-encoded OTel trace context
    PRIMARY KEY (workflow_id, seq)
) WITHOUT ROWID;
-- WITHOUT ROWID: clustered on (workflow_id, seq) for sequential scan during replay

-- ============================================================
-- Inbox: signals and events delivered to workflows
-- ============================================================
CREATE TABLE inbox (
    id              INTEGER PRIMARY KEY,    -- autoincrement for FIFO ordering
    workflow_id     TEXT NOT NULL,
    event_type      TEXT NOT NULL,          -- 'signal', 'timer_fired', 'child_completed'
    event_name      TEXT,                   -- signal name or child workflow ID
    payload         BLOB NOT NULL,          -- serialized event data
    visible_after   INTEGER,               -- epoch millis (for delayed delivery)
    created_at      INTEGER NOT NULL,       -- epoch millis
    consumed        INTEGER NOT NULL DEFAULT 0  -- 1 = already consumed by workflow
);

CREATE INDEX idx_inbox_pending ON inbox(workflow_id, event_type, event_name)
    WHERE consumed = 0;
CREATE INDEX idx_inbox_visible ON inbox(visible_after)
    WHERE consumed = 0 AND visible_after IS NOT NULL;

-- ============================================================
-- Timers: durable sleep tracking
-- ============================================================
CREATE TABLE timers (
    id              INTEGER PRIMARY KEY,
    workflow_id     TEXT NOT NULL,
    seq             INTEGER NOT NULL,       -- maps to journal.seq
    fire_at         INTEGER NOT NULL,       -- epoch millis
    fired           INTEGER NOT NULL DEFAULT 0,
    UNIQUE(workflow_id, seq)
);

CREATE INDEX idx_timers_due ON timers(fire_at) WHERE fired = 0;
```

### 10.5 Key SQL Operations

**Record a step result (write path):**
```sql
INSERT INTO journal (workflow_id, seq, entry_type, step_name, started_at, completed_at, output, metadata)
VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
ON CONFLICT (workflow_id, seq) DO UPDATE SET
    completed_at = excluded.completed_at,
    output = excluded.output,
    error = excluded.error;
```

**Replay journal (read path):**
```sql
SELECT seq, entry_type, step_name, output, error, metadata
FROM journal
WHERE workflow_id = ?1
  AND seq >= ?2     -- start from snapshot_seq if snapshot exists
ORDER BY seq ASC;
```

**Find incomplete workflows for recovery on startup:**
```sql
SELECT id, run_id, name, status, snapshot_seq
FROM workflows
WHERE status IN ('PENDING', 'RUNNING')
  AND (locked_by IS NULL OR lock_expires_at < ?1)
ORDER BY created_at ASC
LIMIT ?2;
```

**Poll for due timers:**
```sql
SELECT t.id, t.workflow_id, t.seq
FROM timers t
WHERE t.fired = 0 AND t.fire_at <= ?1
LIMIT 100;
```

**Acquire execution lock:**
```sql
UPDATE workflows
SET locked_by = ?2, lock_expires_at = ?3, updated_at = ?4
WHERE id = ?1 AND (locked_by IS NULL OR lock_expires_at < ?4);
```

### 10.6 Serialization Strategy

| Data | Format | Rationale |
|------|--------|-----------|
| Workflow input/output | MessagePack (named fields via `rmp_serde::to_vec_named`) | Compact; schema evolution via named fields; user data may cross versions |
| Journal entry output/error | MessagePack (named) | Same rationale |
| Journal metadata | MessagePack (named) | Internal, but still needs evolution |
| Trace context | JSON (TEXT column) | Small; human-readable for debugging |
| Workflow status fields | SQL columns (TEXT, INTEGER) | Directly queryable |

**Format versioning**: Every serialized blob is prefixed with a single format byte:

```rust
const FORMAT_JSON: u8 = 0x01;
const FORMAT_MSGPACK: u8 = 0x02;

pub fn serialize<T: Serialize>(value: &T) -> Vec<u8> {
    let mut buf = vec![FORMAT_MSGPACK];
    rmp_serde::encode::write_named(&mut buf, value).expect("serialization failed");
    buf
}

pub fn deserialize<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    match data[0] {
        FORMAT_JSON => Ok(serde_json::from_slice(&data[1..])?),
        FORMAT_MSGPACK => Ok(rmp_serde::from_slice(&data[1..])?),
        byte => Err(Error::UnknownSerializationFormat(byte)),
    }
}
```

This allows migration between formats without breaking existing data.

### 10.7 Backend Trait

```rust
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The storage backend trait. Implement this to use a different database.
pub trait Backend: Send + Sync + 'static {
    // -- Workflow lifecycle --
    fn create_workflow<'a>(&'a self, workflow: &'a WorkflowRecord)
        -> BoxFuture<'a, Result<()>>;
    fn load_workflow<'a>(&'a self, id: &'a str)
        -> BoxFuture<'a, Result<Option<WorkflowRecord>>>;
    fn update_workflow<'a>(&'a self, id: &'a str, update: WorkflowUpdate<'a>)
        -> BoxFuture<'a, Result<()>>;
    fn list_workflows<'a>(&'a self, filter: &'a WorkflowFilter)
        -> BoxFuture<'a, Result<Vec<WorkflowRecord>>>;

    // -- Journal --
    fn append_journal_entry<'a>(&'a self, workflow_id: &'a str, entry: &'a JournalEntry)
        -> BoxFuture<'a, Result<()>>;
    fn update_journal_entry<'a>(&'a self, workflow_id: &'a str, seq: u64, update: JournalEntryUpdate<'a>)
        -> BoxFuture<'a, Result<()>>;
    fn load_journal<'a>(&'a self, workflow_id: &'a str, after_seq: Option<u64>)
        -> BoxFuture<'a, Result<Vec<JournalEntry>>>;

    // -- Inbox / Signals --
    fn send_signal<'a>(&'a self, workflow_id: &'a str, name: &'a str, payload: &'a [u8])
        -> BoxFuture<'a, Result<()>>;
    fn recv_signal<'a>(&'a self, workflow_id: &'a str, name: &'a str)
        -> BoxFuture<'a, Result<Option<Vec<u8>>>>;

    // -- Timers --
    fn create_timer<'a>(&'a self, workflow_id: &'a str, seq: u64, fire_at: u64)
        -> BoxFuture<'a, Result<()>>;
    fn poll_timers<'a>(&'a self, now: u64, limit: usize)
        -> BoxFuture<'a, Result<Vec<TimerRecord>>>;
    fn mark_timer_fired<'a>(&'a self, timer_id: i64)
        -> BoxFuture<'a, Result<()>>;

    // -- Locking --
    fn try_lock<'a>(&'a self, workflow_id: &'a str, holder: &'a str, ttl_ms: u64)
        -> BoxFuture<'a, Result<bool>>;
    fn release_lock<'a>(&'a self, workflow_id: &'a str, holder: &'a str)
        -> BoxFuture<'a, Result<()>>;

    // -- Recovery --
    fn find_incomplete_workflows<'a>(&'a self, limit: usize)
        -> BoxFuture<'a, Result<Vec<WorkflowRecord>>>;

    // -- Snapshots --
    fn save_snapshot<'a>(&'a self, workflow_id: &'a str, seq: u64, data: &'a [u8])
        -> BoxFuture<'a, Result<()>>;
    fn load_snapshot<'a>(&'a self, workflow_id: &'a str)
        -> BoxFuture<'a, Result<Option<(u64, Vec<u8>)>>>;
}
```

The `BoxFuture` pattern is used instead of `async fn` in traits because:
1. **Object safety**: `Arc<dyn Backend>` works, allowing runtime backend swapping.
2. **No proc-macro dependency**: Unlike `async-trait`, the boxing is explicit.
3. **Negligible cost**: Backend I/O (disk) dwarfs one heap allocation per call.

---

## 11. AI Agent Integration

### 11.1 Wrapping LLM Calls

LLM calls are non-deterministic (same prompt yields different responses), but this is handled cleanly by the journal model:

```
First execution:
  ctx.run("ask_llm", || llm.chat("What is 2+2?"))
  -> LLM returns "The answer is 4."
  -> Journal records: (seq=3, output="The answer is 4.")

Replay after crash:
  ctx.run("ask_llm", || llm.chat("What is 2+2?"))
  -> Journal has entry at seq=3 -> return "The answer is 4." (NO LLM CALL)
  -> The LLM is never called again. Zero token cost on replay.
```

The key insight: **side effects do NOT need to be deterministic. They just need to not execute twice.** The journal ensures idempotency.

### 11.2 Rig Framework Integration

`ferrite` provides first-class wrappers for the [Rig](https://github.com/0xPlaygrounds/rig) Rust LLM framework.

```rust
use ferrite::integrations::rig::DurableAgent;

// Wrap a Rig agent with durable execution
let agent = client.agent("gpt-4o")
    .preamble("You are a research assistant.")
    .tool(search_tool)
    .tool(calculator_tool)
    .build();

let durable_agent = DurableAgent::new(agent);

// Use inside a workflow
#[durable]
async fn research(ctx: &Ctx, query: String) -> Result<String> {
    // Each LLM call and tool invocation is automatically journaled
    let response = durable_agent.prompt(ctx, &query).await?;
    Ok(response)
}
```

Under the hood, `DurableAgent` wraps Rig's `CompletionModel` and `Tool` traits:

```rust
/// A wrapper around Rig's CompletionModel that journals results.
pub struct DurableCompletionModel<M: CompletionModel> {
    inner: M,
}

impl<M: CompletionModel> DurableCompletionModel<M>
where
    M::Response: Serialize + DeserializeOwned,
{
    pub async fn completion(
        &self,
        ctx: &Ctx,
        step_name: &str,
        request: CompletionRequest,
    ) -> Result<CompletionResponse<M::Response>> {
        ctx.run(step_name, || self.inner.completion(request.clone())).await
    }
}

/// A wrapper around Rig's Tool trait that journals results.
pub struct DurableTool<T: Tool> {
    inner: T,
}

impl<T: Tool> DurableTool<T>
where
    T::Output: Serialize + DeserializeOwned,
    T::Args: Serialize,
{
    pub async fn call(&self, ctx: &Ctx, args: T::Args) -> Result<T::Output> {
        ctx.run(&format!("tool:{}", T::NAME), || self.inner.call(args)).await
    }
}
```

### 11.3 Agent Loop Pattern

```rust
#[durable]
async fn react_agent(ctx: &Ctx, task: String) -> Result<AgentOutput> {
    let mut messages = vec![Message::user(&task)];
    let mut iteration = 0;

    loop {
        iteration += 1;

        // Guard against unbounded loops
        if iteration > MAX_ITERATIONS {
            return Err(Error::max_iterations_exceeded(MAX_ITERATIONS));
        }

        // Periodic continue-as-new for long-running agents
        if iteration % CONTINUE_AS_NEW_THRESHOLD == 0 {
            ctx.continue_as_new(AgentState { messages, iteration }).await;
        }

        // LLM call (journaled)
        let response = ctx.run(
            &format!("llm_call_{iteration}"),
            || llm.chat(messages.clone()),
        ).await?;

        match response.choice {
            ModelChoice::Message(text) => {
                // Agent has produced a final answer
                return Ok(AgentOutput { answer: text, iterations: iteration });
            }
            ModelChoice::ToolCall(tool_name, args) => {
                // Execute the tool (journaled)
                let tool_result = ctx.run(
                    &format!("tool_{iteration}_{tool_name}"),
                    || tools.execute(&tool_name, &args),
                ).await?;

                // Add tool result to conversation
                messages.push(Message::tool_result(&tool_name, &tool_result));
            }
        }
    }
}
```

### 11.4 Streaming LLM Responses

Streaming fundamentally conflicts with journal-and-replay (a side effect must complete before its result is recorded). `ferrite` provides two approaches:

**Approach 1: Buffer-then-journal (default)**
```rust
// The LLM call streams internally but the result is journaled
// only after the full response is assembled.
let response = ctx.run("llm_call", || {
    let stream = llm.chat_stream(messages).await?;
    let mut full_response = String::new();
    while let Some(chunk) = stream.next().await {
        full_response.push_str(&chunk.text);
    }
    Ok(full_response)
}).await?;
```

**Approach 2: Side-channel streaming**
```rust
// Tokens are forwarded to a side channel for real-time display.
// The activity assembles and returns the full response for journaling.
let response = ctx.run_with_progress("llm_call", |progress| async move {
    let stream = llm.chat_stream(messages).await?;
    let mut full_response = String::new();
    while let Some(chunk) = stream.next().await {
        full_response.push_str(&chunk.text);
        // Send token to side channel (not journaled)
        progress.emit(chunk.text.clone());
    }
    Ok(full_response)
}).await?;
```

The side channel is intentionally outside the journal. On replay, clients receive the full response at once (or can simulate streaming from the cached response).

### 11.5 Token/Cost Tracking

```rust
// LLM responses include usage metadata
#[derive(Serialize, Deserialize)]
pub struct LlmStepMetadata {
    pub model: String,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub total_tokens: u64,
    pub estimated_cost_usd: f64,
}

// The metadata is stored alongside the step output in the journal
ctx.run_with_metadata("llm_call", |meta| async move {
    let response = llm.chat(messages).await?;
    meta.set(LlmStepMetadata {
        model: "gpt-4o".into(),
        prompt_tokens: response.usage.prompt_tokens,
        completion_tokens: response.usage.completion_tokens,
        total_tokens: response.usage.total_tokens,
        estimated_cost_usd: calculate_cost(&response.usage, "gpt-4o"),
    });
    Ok(response.text)
}).await?;

// Query aggregate costs
let total_cost = engine.workflow_cost("agent-123").await?;
// -> WorkflowCost { total_tokens: 45_230, estimated_usd: 0.23, by_model: {...} }
```

---

## 12. Error Handling & Retry Policies

### 12.1 Error Classification

```rust
/// Errors from durable operations, classified for retry decisions.
#[derive(Debug, thiserror::Error)]
pub enum DurableError {
    /// Transient error -- the operation can be retried.
    #[error("transient error: {source}")]
    Transient {
        source: Box<dyn std::error::Error + Send + Sync>,
        retry_after: Option<Duration>,
    },

    /// Permanent error -- the operation should not be retried.
    #[error("permanent error: {source}")]
    Permanent {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// Workflow was cancelled.
    #[error("workflow cancelled")]
    Cancelled,

    /// Non-determinism detected during replay.
    #[error("non-determinism at step {seq}: expected {expected}, got {actual}")]
    NonDeterminism {
        seq: u64,
        expected: String,
        actual: String,
    },

    /// Panic caught in a workflow step.
    #[error("panic in step '{step_name}': {message}")]
    Panic {
        step_name: String,
        message: String,
    },
}
```

### 12.2 Retry Policy

```rust
#[derive(Clone, Debug)]
pub struct RetryPolicy {
    /// Maximum number of attempts (including the initial attempt).
    pub max_attempts: u32,
    /// Initial delay before the first retry.
    pub initial_backoff: Duration,
    /// Maximum delay between retries.
    pub max_backoff: Duration,
    /// Backoff multiplier (exponential backoff).
    pub backoff_multiplier: f64,
    /// Error types that should NOT be retried.
    pub non_retryable_errors: Vec<String>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 10,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(60),
            backoff_multiplier: 2.0,
            non_retryable_errors: vec![],
        }
    }
}
```

### 12.3 Usage

```rust
// Step with custom retry policy
let result = ctx.run_with_retry(
    "call_external_api",
    RetryPolicy {
        max_attempts: 5,
        initial_backoff: Duration::from_secs(1),
        max_backoff: Duration::from_secs(30),
        backoff_multiplier: 2.0,
        non_retryable_errors: vec!["InvalidApiKey".into(), "ContentPolicy".into()],
    },
    || async {
        api_client.post("/v1/completions").send().await
    },
).await?;
```

### 12.4 Panic Handling

Panics in workflow steps are caught and converted to permanent errors:

```rust
// Inside ctx.run():
let result = std::panic::AssertUnwindSafe(operation())
    .catch_unwind()
    .await;

match result {
    Ok(Ok(value)) => { /* record success */ }
    Ok(Err(e)) => { /* record error, maybe retry */ }
    Err(panic_payload) => {
        let message = extract_panic_message(&panic_payload);
        // Record as permanent error in journal
        journal.record_error(seq, DurableError::Panic {
            step_name: name.to_string(),
            message,
        });
    }
}
```

---

## 13. Timers, Sleeps & Durable Promises

### 13.1 Durable Sleep Implementation

```
ctx.sleep(Duration::from_secs(86400))  // Sleep for 1 day

Step 1: Journal a Sleep entry with fire_at = now + 86400s
Step 2: Insert into timers table: (workflow_id, seq, fire_at)
Step 3: Workflow suspends (no CPU/memory consumed)

... 24 hours pass, process may restart multiple times ...

Step 4: Timer polling loop finds due timer
Step 5: Insert timer_fired event into inbox
Step 6: Workflow is resumed, replays to the sleep point
Step 7: Journal has completed Sleep entry -> continue past sleep
```

The timer polling loop runs as a background task:

```rust
async fn timer_poll_loop(backend: Arc<dyn Backend>, interval: Duration) {
    loop {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let due_timers = backend.poll_timers(now, 100).await?;

        for timer in due_timers {
            backend.send_signal(
                &timer.workflow_id,
                &format!("__timer_{}", timer.seq),
                &[],
            ).await?;
            backend.mark_timer_fired(timer.id).await?;
        }

        tokio::time::sleep(interval).await;
    }
}
```

### 13.2 Durable Promises (Signals)

Durable promises enable workflows to wait for external events:

```rust
// In the workflow:
let approval: ApprovalDecision = ctx.signal("approval_needed").await?;

// From the outside world (HTTP endpoint, CLI, another workflow):
engine.signal("order-123", "approval_needed", ApprovalDecision::Approved).await?;
```

The signal is stored in the `inbox` table. When the workflow reaches the `ctx.signal()` call:
1. Check inbox for a matching signal.
2. If found: consume it and return the payload.
3. If not found: suspend the workflow. When the signal arrives, the workflow is woken.

---

## 14. Saga & Compensation Patterns

### 14.1 Orchestration-Based Sagas

Sagas are implemented naturally as workflow code. The workflow function acts as the Saga Execution Coordinator (SEC):

```rust
#[durable]
async fn booking_saga(ctx: &Ctx, booking: BookingRequest) -> Result<BookingConfirmation> {
    let mut compensations: Vec<Box<dyn Fn(&Ctx) -> BoxFuture<'_, Result<()>> + Send>> = vec![];

    // Step 1: Reserve car
    let car = ctx.run("reserve_car", || car_service.reserve(&booking)).await?;
    compensations.push(Box::new(move |ctx| {
        Box::pin(ctx.run("cancel_car", || car_service.cancel(car.id)))
    }));

    // Step 2: Reserve hotel
    let hotel = match ctx.run("reserve_hotel", || hotel_service.reserve(&booking)).await {
        Ok(h) => h,
        Err(e) => {
            // Run compensations in reverse order
            run_compensations(ctx, &compensations).await;
            return Err(e);
        }
    };
    compensations.push(Box::new(move |ctx| {
        Box::pin(ctx.run("cancel_hotel", || hotel_service.cancel(hotel.id)))
    }));

    // Step 3: Reserve flight
    let flight = match ctx.run("reserve_flight", || flight_service.reserve(&booking)).await {
        Ok(f) => f,
        Err(e) => {
            run_compensations(ctx, &compensations).await;
            return Err(e);
        }
    };

    Ok(BookingConfirmation { car, hotel, flight })
}

async fn run_compensations(
    ctx: &Ctx,
    compensations: &[Box<dyn Fn(&Ctx) -> BoxFuture<'_, Result<()>> + Send>],
) {
    for comp in compensations.iter().rev() {
        if let Err(e) = comp(ctx).await {
            tracing::error!("compensation failed: {e}");
            // Compensations must be idempotent -- errors are logged but
            // do not prevent other compensations from running.
        }
    }
}
```

Because the workflow is durable:
- If the process crashes mid-saga, the workflow replays to the exact failure point.
- If it crashes during compensation, compensation steps that already completed replay from the journal (skip), and remaining compensations continue.
- Compensation functions must be **idempotent** (they may execute more than once).

---

## 15. Versioning Strategy

### 15.1 The Problem

Workflow code changes over time. New deployments may change the order or nature of steps. If a workflow started on code v1 is replayed on code v2, the step sequence may not match, causing a `NonDeterminism` error.

### 15.2 Version Markers

`ferrite` provides `ctx.version()` for code-level branching:

```rust
#[durable]
async fn process_order(ctx: &Ctx, order: Order) -> Result<Receipt> {
    let validated = ctx.run("validate", || validate(&order)).await?;

    // Version 1: original code
    // Version 2: added fraud check
    let version = ctx.version("add_fraud_check", 1, 2);

    if version >= 2 {
        let fraud_result = ctx.run("fraud_check", || check_fraud(&order)).await?;
        if fraud_result.is_suspicious {
            return Err(Error::fraud_detected());
        }
    }

    let payment = ctx.run("charge", || charge(validated.total)).await?;
    Ok(Receipt { payment })
}
```

**How it works:**
- `ctx.version("change_id", min_supported, max_version)` records a `Version` journal entry.
- On first execution: records `max_version` (2) in the journal.
- On replay of old workflows (started before fraud check was added): the journal entry contains version 1 (the `DefaultVersion`), so the fraud check is skipped.
- On replay of new workflows: the journal entry contains version 2, so the fraud check runs.

### 15.3 Continue-as-New for Major Changes

For breaking changes where version branching becomes unwieldy:

```rust
// Old workflows drain naturally as they complete.
// New workflows use the new code with fresh journals.
// For long-running workflows that must migrate, use continue-as-new:

#[durable]
async fn long_running_v2(ctx: &Ctx, state: WorkflowState) -> Result<Output> {
    // New code operates on the state carried forward from v1
    // with a clean journal (no replay compatibility needed)
}
```

### 15.4 Versioning Decision Matrix

| Scenario | Approach |
|----------|----------|
| Adding a new step at the end | No change needed (new step simply executes) |
| Adding a step in the middle | `ctx.version()` to conditionally execute |
| Removing a step | `ctx.version()` to conditionally skip |
| Changing step inputs/outputs | `ctx.version()` + serde migration |
| Complete rewrite | `continue_as_new` with state transfer |
| No in-flight workflows during deployment | Just deploy new code |

---

## 16. Child Workflows & Multi-Agent Coordination

### 16.1 Child Workflows

```rust
#[durable]
async fn coordinator(ctx: &Ctx, task: Task) -> Result<Report> {
    // Fan out to multiple child workflows
    let research = ctx.child("research", |ctx| research_agent(ctx, task.query.clone()));
    let data = ctx.child("data", |ctx| data_agent(ctx, task.data_sources.clone()));

    // Wait for all children (durably)
    let (research_result, data_result) = tokio::try_join!(research, data)?;

    // Synthesize results
    let report = ctx.run("synthesize", || {
        synthesize(research_result, data_result)
    }).await?;

    Ok(report)
}
```

Child workflows have independent journals and can be resumed independently. The parent journals the child's completion as a single journal entry.

### 16.2 Multi-Agent Coordination Patterns

**Sequential handoff:**
```rust
#[durable]
async fn pipeline(ctx: &Ctx, input: Input) -> Result<Output> {
    let analyzed = ctx.child("analyzer", |ctx| analyzer_agent(ctx, input)).await?;
    let planned = ctx.child("planner", |ctx| planner_agent(ctx, analyzed)).await?;
    let executed = ctx.child("executor", |ctx| executor_agent(ctx, planned)).await?;
    Ok(executed)
}
```

**Fan-out / fan-in:**
```rust
#[durable]
async fn parallel_research(ctx: &Ctx, topics: Vec<String>) -> Result<Vec<Finding>> {
    let mut handles = Vec::new();
    for (i, topic) in topics.iter().enumerate() {
        let handle = ctx.child(
            &format!("research_{i}"),
            |ctx| single_topic_agent(ctx, topic.clone()),
        );
        handles.push(handle);
    }
    let results = futures::future::try_join_all(handles).await?;
    Ok(results)
}
```

---

## 17. Observability

### 17.1 OpenTelemetry Integration

`ferrite` integrates with the `tracing` + `tracing-opentelemetry` ecosystem for distributed tracing.

**Span hierarchy:**
```
workflow.execute (root span)
  ├── workflow.replay (if recovering)
  ├── workflow.step [step_name="validate_input"]
  │   └── (user's code spans)
  ├── workflow.step [step_name="call_llm"]
  │   └── http.request [url="https://api.openai.com/..."]
  ├── workflow.sleep [duration_ms=86400000]
  ├── workflow.signal [signal_name="approval"]
  └── workflow.step [step_name="send_email"]
```

**Trace context persistence:**

When a workflow suspends (sleep, signal wait), the current OpenTelemetry trace context is serialized into the journal entry:

```rust
fn capture_trace_context() -> HashMap<String, String> {
    let mut carrier = HashMap::new();
    opentelemetry::global::get_text_map_propagator(|p| {
        let cx = tracing::Span::current().context();
        p.inject_context(&cx, &mut carrier);
    });
    carrier
    // carrier: {"traceparent": "00-<trace_id>-<span_id>-01", "tracestate": "..."}
}

fn restore_trace_context(carrier: &HashMap<String, String>) -> opentelemetry::Context {
    opentelemetry_sdk::propagation::TraceContextPropagator::new().extract(carrier)
}
```

When the workflow resumes (potentially hours later, on a different node), the trace context is restored. The resumed execution appears in the same distributed trace as the original, with a visible gap representing the suspension.

### 17.2 Metrics

`ferrite` exposes Prometheus-compatible metrics:

| Metric | Type | Description |
|--------|------|-------------|
| `ferrite_workflows_total` | Counter | Total workflows started, by name |
| `ferrite_workflows_active` | Gauge | Currently running workflows |
| `ferrite_workflows_completed` | Counter | Completed workflows, by status |
| `ferrite_step_duration_seconds` | Histogram | Step execution time, by step name |
| `ferrite_replay_duration_seconds` | Histogram | Journal replay time on recovery |
| `ferrite_journal_entries_total` | Counter | Total journal entries written |
| `ferrite_timer_poll_duration_seconds` | Histogram | Timer polling loop duration |
| `ferrite_backend_operation_seconds` | Histogram | Backend operation latency |
| `ferrite_llm_tokens_total` | Counter | Total LLM tokens used, by model |
| `ferrite_llm_cost_usd_total` | Counter | Estimated LLM cost in USD |

### 17.3 Structured Logging

Every log line includes workflow context via `tracing` span fields:

```
2026-02-12T10:30:15Z INFO ferrite::worker: workflow started
    workflow.id="order-123" workflow.name="process_order"
2026-02-12T10:30:15Z DEBUG ferrite::journal: replaying step
    workflow.id="order-123" step.seq=0 step.name="validate" step.type="run"
2026-02-12T10:30:15Z DEBUG ferrite::journal: replaying step
    workflow.id="order-123" step.seq=1 step.name="charge" step.type="run"
2026-02-12T10:30:15Z INFO ferrite::journal: resuming execution
    workflow.id="order-123" step.seq=2 step.name="ship" step.type="run"
2026-02-12T10:30:16Z INFO ferrite::worker: workflow completed
    workflow.id="order-123" duration_ms=1234 steps=3
```

---

## 18. Query Layer (DataFusion + Arrow Flight SQL)

### 18.1 Motivation

Operations teams need to query workflow state: "How many workflows are stuck?", "What's the average duration of the 'payment' step?", "Show me all failed workflows from today." SQL is the universal query language for this.

### 18.2 DataFusion TableProvider

`ferrite` exposes workflow data as virtual tables via DataFusion's `TableProvider` trait:

```rust
use datafusion::catalog::TableProvider;
use datafusion::arrow::datatypes::{Schema, Field, DataType, SchemaRef};

// Virtual tables exposed by ferrite:
//
// workflow_instances:
//   id TEXT, run_id TEXT, name TEXT, status TEXT,
//   created_at TIMESTAMP, updated_at TIMESTAMP, completed_at TIMESTAMP,
//   input_json TEXT, output_json TEXT, error_json TEXT, parent_id TEXT
//
// workflow_journal:
//   workflow_id TEXT, seq INT, entry_type TEXT, step_name TEXT,
//   started_at TIMESTAMP, completed_at TIMESTAMP,
//   output_json TEXT, error_json TEXT
//
// workflow_timers:
//   workflow_id TEXT, seq INT, fire_at TIMESTAMP, fired BOOLEAN

pub struct WorkflowTableProvider {
    backend: Arc<dyn Backend>,
    schema: SchemaRef,
    table_name: String,
}

#[async_trait]
impl TableProvider for WorkflowTableProvider {
    fn as_any(&self) -> &dyn Any { self }
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Base }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        // Convert DataFusion filter expressions to SQL WHERE clauses
        // against the SQLite backend, returning Arrow RecordBatches
        Ok(Arc::new(WorkflowScanPlan {
            backend: self.backend.clone(),
            schema: self.projected_schema(projection),
            filters: filters.to_vec(),
            limit,
        }))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        // Push down workflow_id equality and status filtering to SQLite
        filters.iter().map(|f| {
            match f {
                Expr::BinaryExpr(b) if is_indexed_column(&b.left)
                    => Ok(TableProviderFilterPushDown::Exact),
                _ => Ok(TableProviderFilterPushDown::Unsupported),
            }
        }).collect()
    }
}
```

### 18.3 Arrow Flight SQL Endpoint

For remote querying (BI tools, dashboards, DBeaver):

```rust
use arrow_flight::sql::server::FlightSqlService;

pub struct FerriteFlightSqlServer {
    session_ctx: SessionContext, // DataFusion context with registered tables
}

#[tonic::async_trait]
impl FlightSqlService for FerriteFlightSqlServer {
    type FlightService = FerriteFlightSqlServer;

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        // Plan the SQL query using DataFusion
        let plan = self.session_ctx.sql(&query.query).await
            .map_err(|e| Status::internal(e.to_string()))?;
        let schema = plan.schema();
        // Return FlightInfo with schema and ticket
        // ...
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        // Execute the query and stream Arrow RecordBatches
        let sql = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|_| Status::invalid_argument("invalid handle"))?;
        let df = self.session_ctx.sql(&sql).await
            .map_err(|e| Status::internal(e.to_string()))?;
        let batches = df.collect().await
            .map_err(|e| Status::internal(e.to_string()))?;

        let stream = futures::stream::iter(batches.into_iter().map(Ok));
        Ok(Response::new(Box::pin(stream)))
    }
}

// Enable the query endpoint
engine.enable_flight_sql("0.0.0.0:50051").await?;
```

**Example queries:**
```sql
-- How many workflows are in each status?
SELECT status, COUNT(*) FROM workflow_instances GROUP BY status;

-- Average step duration for the "call_llm" step
SELECT AVG(completed_at - started_at) as avg_ms
FROM workflow_journal
WHERE step_name = 'call_llm' AND completed_at IS NOT NULL;

-- Failed workflows from today
SELECT id, name, error_json
FROM workflow_instances
WHERE status = 'FAILED' AND created_at > 1707696000000;

-- Total LLM tokens used today
SELECT SUM(json_extract(metadata, '$.total_tokens')) as total_tokens
FROM workflow_journal
WHERE entry_type = 'run' AND step_name LIKE 'llm_%';
```

---

## 19. Distribution Model (Future)

### 19.1 Design Principles

Distribution is an **opt-in extension**, not a core requirement. The engine works perfectly as a single-process library. Distribution adds:
- **High availability**: If one node dies, workflows continue on another.
- **Horizontal scalability**: Distribute workflows across multiple nodes.
- **Multi-region**: Run workflows closer to users.

### 19.2 Architecture (Future Milestone)

```
┌──────────────┐  ┌──────────────┐  ┌──────────────┐
│   Node A     │  │   Node B     │  │   Node C     │
│              │  │              │  │              │
│  ferrite     │  │  ferrite     │  │  ferrite     │
│  Engine      │  │  Engine      │  │  Engine      │
│              │  │              │  │              │
│  Partitions  │  │  Partitions  │  │  Partitions  │
│  [0-3]       │  │  [4-7]       │  │  [8-11]      │
│              │  │              │  │              │
│  OpenRaft    │◄─┤► OpenRaft    │◄─┤► OpenRaft    │
│  (consensus) │  │  (consensus) │  │  (consensus) │
└──────┬───────┘  └──────┬───────┘  └──────┬───────┘
       │                 │                 │
       └─────────────────┼─────────────────┘
                         │
                  ┌──────▼──────┐
                  │  Shared     │
                  │  Storage    │
                  │  (Postgres) │
                  └─────────────┘
```

**Key traits for distribution:**

```rust
/// Consensus provider -- starts as no-op, later backed by OpenRaft
pub trait ConsensusProvider: Send + Sync {
    fn propose<'a>(&'a self, entry: &'a LogEntry) -> BoxFuture<'a, Result<()>>;
    fn is_leader(&self) -> bool;
}

/// Task router -- starts as local queue, later partitioned
pub trait TaskRouter: Send + Sync {
    fn route<'a>(&'a self, workflow_id: &'a str) -> BoxFuture<'a, Result<NodeId>>;
    fn forward<'a>(&'a self, node: NodeId, request: Request) -> BoxFuture<'a, Result<Response>>;
}
```

### 19.3 OpenRaft Integration (Future)

[OpenRaft](https://github.com/databendlabs/openraft) provides the consensus layer:

```rust
use openraft::{Config, Raft, LogStorage, StateMachine, RaftNetworkFactory};

/// ferrite's Raft log storage backed by SQLite
struct FerriteLogStorage { /* ... */ }

impl LogStorage<FerriteTypeConfig> for FerriteLogStorage {
    // Store/read Raft log entries
}

/// ferrite's state machine applies committed log entries
/// to the workflow journal
struct FerriteStateMachine { /* ... */ }

impl StateMachine<FerriteTypeConfig> for FerriteStateMachine {
    async fn apply(&mut self, entries: Vec<Entry>) -> Result<Vec<Response>> {
        for entry in entries {
            match entry.payload {
                Payload::JournalAppend { workflow_id, entry } => {
                    self.backend.append_journal_entry(&workflow_id, &entry).await?;
                }
                Payload::WorkflowUpdate { id, update } => {
                    self.backend.update_workflow(&id, update).await?;
                }
                // ...
            }
        }
    }
}
```

---

## 20. eBPF Instrumentation (Future)

### 20.1 USDT Probes

For production observability with zero overhead when not tracing:

```rust
use probe::probe;

#[inline(never)]
pub fn execute_step(workflow_id: &str, step_name: &str) {
    probe!(ferrite, step_enter,
        workflow_id.as_ptr(), workflow_id.len(),
        step_name.as_ptr(), step_name.len());

    // ... step execution ...

    let latency_ns = elapsed.as_nanos() as u64;
    probe!(ferrite, step_complete,
        workflow_id.as_ptr(), workflow_id.len(),
        step_name.as_ptr(), step_name.len(),
        latency_ns);
}

#[inline(never)]
pub fn persist_journal(workflow_id: &str, entry_count: u64, bytes: u64) {
    probe!(ferrite, journal_persist,
        workflow_id.as_ptr(), workflow_id.len(),
        entry_count, bytes);
}
```

### 20.2 Aya-Based Tracing Tool

A companion tool (`ferrite-trace`) can attach to running `ferrite` processes via uprobes or USDT:

```
$ ferrite-trace --pid 1234
Tracing ferrite engine (PID 1234)...

WORKFLOW                STEP              LATENCY    STATUS
order-123              validate           2.3ms      OK
order-123              charge_payment     156.7ms    OK
agent-456              llm_call_1         3.2s       OK
agent-456              tool_search        89.4ms     OK
agent-456              llm_call_2         2.8s       OK

Journal writes: 247/s  |  Active workflows: 12  |  Timer polls: 1/s
```

---

## 21. Performance Targets & Benchmarks

### 21.1 Targets

| Metric | Target | Notes |
|--------|--------|-------|
| Workflow start latency | < 1ms | Excluding I/O of first step |
| Step recording latency | < 0.5ms | SQLite WAL write |
| Journal replay (100 entries) | < 5ms | Sequential read from SQLite |
| Journal replay (1000 entries) | < 50ms | With snapshot, replay only tail |
| Concurrent active workflows | 10,000+ | Limited by memory, not DB |
| Step throughput (single writer) | 10,000-50,000/s | SQLite WAL with synchronous=NORMAL |
| Timer poll interval | 1s default | Configurable |
| Recovery time (1000 workflows) | < 10s | Batch recovery on startup |

### 21.2 Benchmark Suite

```rust
#[bench]
fn bench_step_record(b: &mut Bencher) {
    // Measure: time to record a step result in SQLite
}

#[bench]
fn bench_journal_replay_100(b: &mut Bencher) {
    // Measure: time to replay 100 journal entries
}

#[bench]
fn bench_journal_replay_1000(b: &mut Bencher) {
    // Measure: time to replay 1000 entries from snapshot
}

#[bench]
fn bench_concurrent_workflows(b: &mut Bencher) {
    // Measure: throughput with 100 concurrent workflows
}

#[bench]
fn bench_timer_poll(b: &mut Bencher) {
    // Measure: time to poll and process 100 due timers
}
```

### 21.3 Comparison with Prior Art

| Engine | Step Throughput | Architecture |
|--------|----------------|-------------|
| **Temporal** | ~1,500-4,500 state transitions/s | Client-server, Postgres |
| **DBOS** | Postgres TX throughput (~5,000-20,000/s) | Library, Postgres |
| **durabletask-go (SQLite)** | ~100-1,000 orchestrations/s | Library, SQLite (single conn) |
| **ferrite** (target) | 10,000-50,000 steps/s | Library, SQLite WAL |

`ferrite`'s advantage: no network hop to a database server, WAL mode for concurrent reads, and Rust's zero-cost abstractions.

---

## 22. Testing Strategy

### 22.1 Deterministic Simulation Testing

Inspired by [TigerBeetle](https://tigerbeetle.com/) and [FoundationDB](https://www.youtube.com/watch?v=4fFDFbi3toc), `ferrite` uses deterministic simulation for testing.

```rust
use ferrite::testing::SimulationEngine;

#[test]
fn test_workflow_survives_crash() {
    let sim = SimulationEngine::new(42 /* seed */);

    // Register workflow
    sim.register("my_workflow", my_workflow);

    // Start workflow
    sim.start_workflow("test-1", "my_workflow", input);

    // Advance until step 3 completes
    sim.advance_until(|state| state.completed_steps("test-1") >= 3);

    // Simulate crash
    sim.crash();

    // Recover
    sim.recover();

    // Advance to completion
    sim.advance_to_completion("test-1");

    // Verify: workflow completed with correct output
    assert_eq!(sim.result::<Output>("test-1"), expected_output);

    // Verify: steps 0-2 were NOT re-executed (replayed from journal)
    assert_eq!(sim.execution_count("test-1", 0), 1); // only executed once
    assert_eq!(sim.execution_count("test-1", 3), 2); // re-executed after crash
}
```

### 22.2 Property-Based Testing

```rust
use proptest::prelude::*;

proptest! {
    #[test]
    fn crash_at_any_point_recovers(
        crash_after_step in 0..20u32,
        num_steps in 1..50u32,
    ) {
        let sim = SimulationEngine::new(0);
        sim.register("test", make_n_step_workflow(num_steps));
        sim.start_workflow("test-1", "test", ());

        // Advance to crash point
        sim.advance_steps(crash_after_step);
        sim.crash();
        sim.recover();
        sim.advance_to_completion("test-1");

        // The workflow must always complete successfully
        assert!(sim.is_completed("test-1"));
    }
}
```

### 22.3 Integration Testing

```rust
#[tokio::test]
async fn test_real_sqlite_backend() {
    let dir = tempdir().unwrap();
    let backend = SqliteBackend::open(dir.path().join("test.db")).await.unwrap();
    let engine = Engine::builder().backend(backend).build().await.unwrap();

    engine.register("echo", |ctx: &Ctx, input: String| async move {
        let result = ctx.run("process", || async { Ok(input.to_uppercase()) }).await?;
        Ok(result)
    });

    let handle = engine.start_workflow("test-1", "echo", "hello".to_string()).await.unwrap();
    let result: String = handle.result().await.unwrap();
    assert_eq!(result, "HELLO");
}
```

### 22.4 Replay Correctness Tests

```rust
#[test]
fn test_non_determinism_detection() {
    let sim = SimulationEngine::new(0);

    // Version 1 of the workflow
    sim.register("wf_v1", |ctx: &Ctx, _: ()| async move {
        ctx.run("step_a", || async { Ok(1) }).await?;
        ctx.run("step_b", || async { Ok(2) }).await?;
        Ok(())
    });

    // Start and complete step_a
    sim.start_workflow("test-1", "wf_v1", ());
    sim.advance_steps(1);
    sim.crash();

    // Register version 2 with different step order
    sim.register("wf_v1", |ctx: &Ctx, _: ()| async move {
        ctx.run("step_b", || async { Ok(2) }).await?; // WRONG ORDER
        ctx.run("step_a", || async { Ok(1) }).await?;
        Ok(())
    });

    sim.recover();

    // Should detect non-determinism
    assert!(sim.has_error("test-1", ErrorKind::NonDeterminism));
}
```

---

## 23. Crate Structure & Dependencies

### 23.1 Workspace Layout

```
ferrite/
├── Cargo.toml                    # workspace root
├── ferrite-core/                 # Core engine, Backend trait, Ctx, journal
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs
│       ├── engine.rs             # Engine builder and runtime
│       ├── ctx.rs                # The Ctx type (workflow context)
│       ├── journal.rs            # Journal entries and replay logic
│       ├── backend.rs            # Backend trait definition
│       ├── worker.rs             # Workflow execution and recovery
│       ├── scheduler.rs          # Timer polling and event delivery
│       ├── error.rs              # DurableError, RetryPolicy
│       ├── types.rs              # WorkflowRecord, WorkflowStatus, etc.
│       └── serde.rs              # Serialization helpers (MessagePack/JSON)
│
├── ferrite-macros/               # #[durable] proc macro
│   ├── Cargo.toml
│   └── src/
│       └── lib.rs
│
├── ferrite-sqlite/               # SQLite Backend implementation
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs
│       ├── backend.rs            # Backend trait impl
│       ├── schema.rs             # SQL schema and migrations
│       └── pool.rs               # Connection pool (1 writer + N readers)
│
├── ferrite-rig/                  # Rig LLM framework integration
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs
│       ├── model.rs              # DurableCompletionModel
│       ├── tool.rs               # DurableTool
│       └── agent.rs              # DurableAgent
│
├── ferrite-datafusion/           # DataFusion TableProvider + Flight SQL
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs
│       ├── provider.rs           # TableProvider impl
│       ├── plan.rs               # ExecutionPlan impl
│       └── flight.rs             # FlightSqlService impl
│
├── ferrite/                      # Facade crate (re-exports everything)
│   ├── Cargo.toml
│   └── src/
│       └── lib.rs                # pub use ferrite_core::*; etc.
│
├── ferrite-testing/              # SimulationEngine and test utilities
│   ├── Cargo.toml
│   └── src/
│       └── lib.rs
│
└── examples/
    ├── basic-workflow/
    ├── ai-agent/
    ├── saga-pattern/
    ├── human-in-the-loop/
    └── multi-agent/
```

### 23.2 Key Dependencies

```toml
# ferrite-core
[dependencies]
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
rmp-serde = "1"                      # MessagePack serialization
uuid = { version = "1", features = ["v4"] }
chrono = { version = "0.4", features = ["serde"] }
tracing = "0.1"
tracing-opentelemetry = "0.27"
opentelemetry = "0.27"
thiserror = "2"
inventory = "0.3"                    # Workflow registration

# ferrite-sqlite
[dependencies]
rusqlite = { version = "0.31", features = ["bundled"] }
tokio-rusqlite = "0.5"

# ferrite-macros
[dependencies]
syn = "2"
quote = "1"
proc-macro2 = "1"

# ferrite-rig (optional)
[dependencies]
rig-core = "0.8"

# ferrite-datafusion (optional)
[dependencies]
datafusion = "44"
arrow = "53"
arrow-flight = { version = "53", features = ["flight-sql-experimental"] }
tonic = "0.12"
```

---

## 24. Milestone Roadmap

### Phase 1: Foundation (Weeks 1-4)

**Goal**: Minimal viable engine that can run, journal, and replay workflows.

- [ ] `ferrite-core`: `Ctx` type with `run()`, basic journal entry types
- [ ] `ferrite-core`: Journal replay algorithm
- [ ] `ferrite-core`: `Engine` builder and workflow registration
- [ ] `ferrite-sqlite`: SQLite backend with schema, WAL configuration
- [ ] `ferrite-sqlite`: Read/write connection pool
- [ ] `ferrite-macros`: `#[durable]` proc macro (basic)
- [ ] `ferrite-core`: Worker loop (execute workflows, handle replay)
- [ ] `ferrite-core`: Recovery manager (scan and resume incomplete workflows on startup)
- [ ] Basic test suite (unit tests for journal replay, integration tests with SQLite)
- [ ] Examples: `basic-workflow/`

**Deliverable**: A working library where `#[durable]` functions survive process crashes.

### Phase 2: Durability Features (Weeks 5-8)

**Goal**: Full durability primitive set.

- [ ] `ferrite-core`: Durable timers (`ctx.sleep()`) with timer polling loop
- [ ] `ferrite-core`: Signals (`ctx.signal()`) with inbox table
- [ ] `ferrite-core`: Child workflows (`ctx.child()`)
- [ ] `ferrite-core`: Continue-as-new (`ctx.continue_as_new()`)
- [ ] `ferrite-core`: Deterministic values (`ctx.now()`, `ctx.random()`, `ctx.uuid()`)
- [ ] `ferrite-core`: Version markers (`ctx.version()`)
- [ ] `ferrite-core`: Non-determinism detection and error reporting
- [ ] `ferrite-core`: Retry policies with exponential backoff
- [ ] `ferrite-core`: Panic handling (catch_unwind in steps)
- [ ] `ferrite-core`: Cancellation support
- [ ] `ferrite-core`: Snapshots and journal compaction
- [ ] Examples: `saga-pattern/`, `human-in-the-loop/`

**Deliverable**: Feature-complete durability primitives. Ready for early adopters.

### Phase 3: AI Agent Integration (Weeks 9-12)

**Goal**: First-class AI agent support.

- [ ] `ferrite-rig`: `DurableCompletionModel` wrapper
- [ ] `ferrite-rig`: `DurableTool` wrapper
- [ ] `ferrite-rig`: `DurableAgent` high-level API
- [ ] `ferrite-core`: `ctx.run_with_progress()` for streaming side-channel
- [ ] `ferrite-core`: `ctx.run_with_metadata()` for token/cost tracking
- [ ] `ferrite-core`: LLM cost aggregation queries
- [ ] Documentation: AI agent patterns guide
- [ ] Examples: `ai-agent/`, `multi-agent/`

**Deliverable**: Rust AI agent developers can build crash-proof agents with `ferrite`.

### Phase 4: Observability & Query Layer (Weeks 13-16)

**Goal**: Production-grade observability and querying.

- [ ] `ferrite-core`: OpenTelemetry trace context serialization in journal
- [ ] `ferrite-core`: Trace context restoration on workflow resume
- [ ] `ferrite-core`: Prometheus metrics (workflow counters, step histograms)
- [ ] `ferrite-datafusion`: `TableProvider` for workflow_instances
- [ ] `ferrite-datafusion`: `TableProvider` for workflow_journal
- [ ] `ferrite-datafusion`: Arrow Flight SQL server
- [ ] `ferrite-core`: Structured logging with workflow context
- [ ] USDT probe points (optional, behind feature flag)

**Deliverable**: Full observability stack. BI tools can query workflow state via SQL.

### Phase 5: Hardening & Distribution Prep (Weeks 17-20)

**Goal**: Production hardness and distribution foundations.

- [ ] Deterministic simulation testing framework (`ferrite-testing`)
- [ ] Property-based crash tests (proptest)
- [ ] Stress tests (10,000+ concurrent workflows)
- [ ] Benchmark suite with CI tracking
- [ ] `Backend` trait implementations for Postgres (optional)
- [ ] Documentation: Architecture guide, API reference
- [ ] crates.io publishing
- [ ] `ConsensusProvider` and `TaskRouter` trait definitions (API only)

**Deliverable**: Production-ready for single-node deployments. Published on crates.io.

### Phase 6: Distribution (Future)

- [ ] OpenRaft integration for consensus
- [ ] Partitioned workflow routing
- [ ] Multi-node recovery
- [ ] eBPF tracing tool (`ferrite-trace`)

---

## 25. Risks & Mitigations

| Risk | Likelihood | Impact | Mitigation |
|------|------------|--------|------------|
| **SQLite single-writer bottleneck** | Medium | Medium | Batch writes; timer polling interval tuning; Postgres backend as escape hatch |
| **Large journal replay latency** | Medium | Medium | Snapshots + compaction; continue-as-new; soft limit warnings |
| **Non-determinism bugs in user code** | High | High | Clear documentation; runtime detection; custom clippy lints (future); error messages with hints |
| **Serialization format migration** | Low | High | Format version byte prefix; always use named-field formats; extensive serde testing |
| **Proc macro complexity** | Low | Medium | Keep macro minimal (no body transformation); runtime-heavy design |
| **SQLite corruption on crash** | Very Low | High | WAL mode is crash-safe; `synchronous=NORMAL` is safe for WAL; integrity checks on startup |
| **API stability before 1.0** | Medium | Medium | Start with `0.x` versioning; gather early adopter feedback; RFC-driven changes |
| **Rig API changes** | Medium | Low | `ferrite-rig` is an optional, separate crate; pin Rig version |

---

## 26. Open Questions

1. **Workflow naming convention**: Should workflows be registered by string name (`engine.register("name", fn)`) or by type (`engine.register::<MyWorkflow>()`)? String-based is simpler; type-based is more Rust-idiomatic.

2. **Journal entry format on disk**: MessagePack vs JSON vs protocol buffers? MessagePack with named fields is the current recommendation, but protobuf would provide better cross-language compatibility if we later add non-Rust SDKs.

3. **Snapshot strategy**: Should snapshots be automatic (every N steps) or explicit (`ctx.snapshot(state)`)? Automatic is simpler for users but requires the workflow state to be serializable at arbitrary points.

4. **Multi-tenancy**: Should the engine support multiple logical "namespaces" within a single SQLite database? This matters for SaaS applications where workflow isolation is needed.

5. **WAL checkpoint strategy**: `wal_autocheckpoint=1000` is the default. Should we expose this as a configuration option, or should the engine manage checkpointing itself?

6. **`ctx` ownership model**: Should `ctx` be `&Ctx` (borrowed) or `Ctx: Clone` (owned, cloneable)? Borrowed is more explicit; cloneable is more ergonomic when passing to closures and child tasks.

---

## 27. References

### Durable Execution Engines
- [Temporal Architecture: Workflow Lifecycle](https://github.com/temporalio/temporal/blob/main/docs/architecture/workflow-lifecycle.md)
- [Temporal PostgreSQL Schema](https://github.com/temporalio/temporal/blob/main/schema/postgresql/v12/temporal/schema.sql)
- [Temporal EventType Proto](https://github.com/temporalio/api/blob/master/temporal/api/enums/v1/event_type.proto)
- [Temporal Worker Versioning](https://keithtenzer.com/temporal/Temporal_Worker_Versioning/)
- [Temporal Sticky Queues](https://github.com/temporalio/sdk-core/blob/master/arch_docs/sticky_queues.md)
- [Restate: Building from First Principles](https://www.restate.dev/blog/building-a-modern-durable-execution-engine-from-first-principles)
- [Restate: Solving the Immutability Problem](https://www.restate.dev/blog/solving-durable-executions-immutability-problem)
- [Restate Architecture Reference](https://docs.restate.dev/references/architecture)
- [DBOS: Why Postgres for Durable Execution](https://www.dbos.dev/blog/why-postgres-durable-execution)
- [durabletask-go SQLite Backend](https://github.com/microsoft/durabletask-go/tree/main/backend/sqlite)
- [Demystifying Determinism in Durable Execution](https://jack-vanlightly.com/blog/2025/11/24/demystifying-determinism-in-durable-execution)
- [Building a Durable Execution Engine with SQLite](https://www.morling.dev/blog/building-durable-execution-engine-with-sqlite/)

### AI Agent Durability
- [Temporal + OpenAI Agents SDK](https://github.com/temporalio/sdk-python/tree/main/temporalio/contrib/openai_agents)
- [Restate: Durable AI Loops](https://www.restate.dev/blog/durable-ai-loops-fault-tolerance-across-frameworks-and-without-handcuffs)
- [DBOS: Crashproof AI Agents](https://www.dbos.dev/blog/durable-execution-crashproof-ai-agents)
- [LangGraph Durable Execution](https://docs.langchain.com/oss/python/langgraph/durable-execution)
- [Rig Rust LLM Framework](https://github.com/0xPlaygrounds/rig)

### SQLite & Storage
- [SQLite WAL Mode](https://sqlite.org/wal.html)
- [SQLite Pragma Cheatsheet](https://cj.rs/blog/sqlite-pragma-cheatsheet-for-performance-and-consistency/)
- [SQLite Performance Tuning](https://phiresky.github.io/blog/2020/sqlite-performance-tuning/)
- [Maximum Speed SQLite Inserts](https://blog.julik.nl/2025/01/maximum-speed-sqlite-inserts)
- [rusqlite](https://docs.rs/rusqlite)
- [tokio-rusqlite](https://crates.io/crates/tokio-rusqlite)

### Rust Async Patterns
- [Async fn in Traits (Rust Blog)](https://blog.rust-lang.org/2023/12/21/async-fn-rpit-in-traits.html)
- [tokio::task_local!](https://docs.rs/tokio/latest/tokio/macro.task_local.html)
- [CancellationToken](https://docs.rs/tokio-util/latest/tokio_util/sync/struct.CancellationToken.html)
- [Oxide RFD 400: Cancel Safety](https://rfd.shared.oxide.computer/rfd/400)

### Consensus & Distribution
- [OpenRaft](https://github.com/databendlabs/openraft)
- [Restate Distributed Mode](https://www.restate.dev/blog/distributed-restate-a-first-look)
- [Temporal Matching Service](https://github.com/temporalio/temporal/blob/main/docs/architecture/matching-service.md)

### Observability
- [OpenTelemetry Rust](https://opentelemetry.io/docs/languages/rust/)
- [tracing-opentelemetry](https://docs.rs/tracing-opentelemetry)
- [Aya eBPF Library](https://github.com/aya-rs/aya)
- [eBPF USDT Probes](https://docs.ebpf.io/linux/concepts/usdt/)

### Query Layer
- [DataFusion TableProvider](https://docs.rs/datafusion/latest/datafusion/catalog/trait.TableProvider.html)
- [Arrow Flight SQL](https://arrow.apache.org/rust/arrow_flight/sql/server/trait.FlightSqlService.html)
- [Custom Table Providers Guide](https://datafusion.apache.org/library-user-guide/custom-table-providers.html)

### Serialization
- [rmp-serde (MessagePack)](https://docs.rs/rmp-serde)
- [Rust Serialization Benchmarks](https://github.com/djkoloski/rust_serialization_benchmark)

### Performance & Testing
- [Temporal Performance Tests](https://piotrmucha.blog/2025/09/12/temporal-performance-tests/)
- [FoundationDB Testing Methodology](https://www.youtube.com/watch?v=4fFDFbi3toc)
- [MadSim: Deterministic Simulation](https://github.com/madsim-rs/madsim)

---

*This RFC is a living document. It will be updated as design decisions are validated through implementation and community feedback.*
