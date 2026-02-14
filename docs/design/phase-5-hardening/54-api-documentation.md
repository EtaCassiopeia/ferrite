# Task 54: API Documentation and Architecture Guide

**Phase**: 5 - Hardening & Production
**Depends on**: 48-53 (All Phase 5 implementation tasks)
**Blocks**: 55 (crates.io publishing)
**Estimated size**: Medium PR

---

## Objective

Write comprehensive documentation for ferrite: rustdoc on every public type and method, an architecture guide explaining the journal-replay model and internal design, a getting-started tutorial, and a FAQ. Documentation is the product -- if it's not documented, it doesn't exist for users.

## What to Implement

### Rustdoc on All Public Types

Every public type, method, trait, and enum variant gets a doc comment. Follow these conventions:

```rust
/// The durable execution context passed to workflow functions.
///
/// `Ctx` is the primary interface for writing durable workflows. Every side effect
/// (computation, sleep, signal wait, child workflow) goes through `Ctx` to ensure
/// it is journaled and can be replayed after a crash.
///
/// # Determinism Rules
///
/// Code inside `ctx.run()` closures can be non-deterministic (HTTP calls, random
/// numbers, etc.) -- the result is journaled and replayed on recovery.
///
/// Code *outside* `ctx.run()` closures must be deterministic. The workflow function
/// itself is re-executed on recovery, and non-deterministic branching will cause
/// a `NonDeterminism` error.
///
/// # Examples
///
/// ```rust
/// use ferrite::prelude::*;
///
/// #[durable]
/// async fn my_workflow(ctx: &Ctx, input: String) -> Result<String> {
///     // This closure can do anything -- result is journaled
///     let upper = ctx.run("uppercase", || async move {
///         Ok(input.to_uppercase())
///     }).await?;
///
///     // Sleep survives process restarts
///     ctx.sleep(Duration::from_secs(60)).await?;
///
///     // Wait for external signal
///     let approved: bool = ctx.signal("approval").await?;
///
///     Ok(format!("{upper} approved={approved}"))
/// }
/// ```
pub struct Ctx { /* ... */ }

/// Run a durable step. The closure executes on first run and its result is
/// journaled. On replay (after crash recovery), the journaled result is
/// returned without re-executing the closure.
///
/// # Arguments
///
/// * `step_name` - A human-readable name for this step. Used in logs and
///   the journal. Step names should be stable across code versions; changing
///   them produces a warning but is not an error.
/// * `f` - The closure to execute. Must return `Result<T>` where `T: Serialize + DeserializeOwned`.
///
/// # Errors
///
/// Returns `DurableError::NonDeterminism` if the journal contains a different
/// entry type at this sequence number (e.g., a `Sleep` where a `Run` was expected).
///
/// # Examples
///
/// ```rust
/// let result = ctx.run("fetch_data", || async {
///     let resp = reqwest::get("https://api.example.com/data").await?;
///     Ok(resp.json::<Data>().await?)
/// }).await?;
/// ```
pub async fn run<T, F, Fut>(&self, step_name: &str, f: F) -> Result<T>
```

### Crate-Level Documentation

Each crate's `src/lib.rs` gets a top-level doc comment:

```rust
// ferrite/src/lib.rs
//! # Ferrite
//!
//! An embeddable durable execution engine for Rust.
//!
//! Ferrite lets you write async workflows that survive process crashes. When your
//! process restarts, ferrite replays completed steps from a journal and resumes
//! execution from where it left off.
//!
//! ## Quick Start
//!
//! ```rust,no_run
//! use ferrite::prelude::*;
//!
//! #[durable]
//! async fn order_workflow(ctx: &Ctx, order: Order) -> Result<Receipt> {
//!     let validated = ctx.run("validate", || validate(&order)).await?;
//!     let charged = ctx.run("charge", || charge_card(&validated)).await?;
//!     let shipped = ctx.run("ship", || ship_order(&charged)).await?;
//!     Ok(Receipt { order, tracking: shipped.tracking_number })
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<()> {
//!     let engine = Engine::builder()
//!         .backend(SqliteBackend::open("./app.db").await?)
//!         .build()
//!         .await?;
//!
//!     engine.register("order", order_workflow);
//!     engine.start().await?;
//!
//!     let handle = engine.start_workflow("order-123", "order", order).await?;
//!     let receipt = handle.result().await?;
//!
//!     engine.shutdown().await
//! }
//! ```
//!
//! ## Feature Flags
//!
//! | Feature | Description | Default |
//! |---------|-------------|---------|
//! | `sqlite` | SQLite backend (recommended for single-process) | Yes |
//! | `postgres` | PostgreSQL backend (for high-availability) | No |
//! | `rig` | Rig LLM framework integration | No |
//! | `datafusion` | DataFusion query layer + Arrow Flight SQL | No |
//!
//! ## Architecture
//!
//! See the [architecture guide](https://docs.rs/ferrite/latest/ferrite/architecture/) for
//! a deep dive into the journal-replay model, worker architecture, and storage design.
```

### Architecture Guide Module

Create a documentation-only module:

```rust
// ferrite-core/src/architecture.rs
//! # Architecture Guide
//!
//! This document explains how ferrite works internally. Understanding the
//! architecture helps you write correct durable workflows and debug issues.
//!
//! ## Journal-Replay Model
//!
//! Ferrite uses an append-only journal to record every side effect. When a
//! workflow calls `ctx.run("step", || ...)`, the engine:
//!
//! 1. Checks the journal: is there a completed entry at this sequence number?
//! 2. If yes (**replay**): return the cached result without executing the closure.
//! 3. If no (**first execution**): execute the closure, journal the result, return it.
//!
//! This is the core of durable execution. The journal acts as a checkpoint.
//! On crash recovery, the workflow function is re-invoked from the beginning,
//! but completed steps are replayed from the journal in O(1).
//!
//! ```text
//! First Execution:           Recovery (Replay):
//!
//! ctx.run("a") -> execute    ctx.run("a") -> journal[0] (cached)
//! ctx.run("b") -> execute    ctx.run("b") -> journal[1] (cached)
//! ctx.run("c") -> execute    ctx.run("c") -> execute (journal empty)
//!       |                          |
//!    [crash]                   [continues]
//! ```
//!
//! ## Determinism Rules
//!
//! The workflow function is re-executed on recovery. This means the code path
//! must be **deterministic** -- the same sequence of `ctx.*` calls must happen
//! in the same order. If the sequence differs, ferrite detects a
//! `NonDeterminism` error.
//!
//! **Safe (deterministic)**:
//! - Branching on values returned by `ctx.run()`
//! - Using `ctx.now()`, `ctx.random()`, `ctx.uuid()` (journaled)
//! - `ctx.version()` for safe code evolution
//!
//! **Unsafe (non-deterministic)**:
//! - `std::time::Instant::now()` -- use `ctx.now()` instead
//! - `rand::random()` -- use `ctx.random()` instead
//! - Reading environment variables that may change
//! - Branching on data not from `ctx.*` calls
//!
//! ## Storage Model
//!
//! ```text
//! +-----------+     +------------------+     +-----------+
//! | Workflow  |     | Journal Entries  |     | Timers    |
//! | Record    |---->| (seq 0, 1, 2..) |     | (fires_at)|
//! +-----------+     +------------------+     +-----------+
//!       |                                          |
//!       +-----------> Inbox (signals) <------------+
//! ```
//!
//! - **workflows** table: ID, name, status, input/output, lock info
//! - **journal** table: ordered entries per workflow (the replay source)
//! - **timers** table: durable sleep/timeout records
//! - **inbox** table: external signals waiting for delivery
//! - **snapshots** table: compaction checkpoints (optional)
//!
//! ## Worker Architecture
//!
//! ```text
//! Engine
//!   |
//!   +-- WorkerPool (N worker tasks)
//!   |     +-- Worker 1: [workflow execution loop]
//!   |     +-- Worker 2: [workflow execution loop]
//!   |     +-- Worker N: [workflow execution loop]
//!   |
//!   +-- TimerPoller (background task)
//!   |     polls timers table, resumes suspended workflows
//!   |
//!   +-- RecoveryManager (runs on startup)
//!         finds incomplete workflows, re-submits to pool
//! ```
//!
//! Workers pull workflow submissions from a channel. Each worker:
//! 1. Loads the journal from the backend
//! 2. Re-invokes the workflow function
//! 3. Replays completed steps, executes new ones
//! 4. On completion, updates workflow status
//! 5. On suspension (sleep/signal), releases the worker thread
```

### Getting-Started Tutorial

```rust
// ferrite-core/src/getting_started.rs
//! # Getting Started with Ferrite
//!
//! ## Installation
//!
//! Add ferrite to your `Cargo.toml`:
//!
//! ```toml
//! [dependencies]
//! ferrite = "0.1"
//! tokio = { version = "1", features = ["full"] }
//! ```
//!
//! ## Your First Durable Workflow
//!
//! ```rust,no_run
//! use ferrite::prelude::*;
//! use std::time::Duration;
//!
//! // 1. Define a workflow function with #[durable]
//! #[durable]
//! async fn greeting(ctx: &Ctx, name: String) -> Result<String> {
//!     // Each ctx.run() is a durable step
//!     let greeting = ctx.run("greet", || async move {
//!         Ok(format!("Hello, {name}!"))
//!     }).await?;
//!
//!     // Sleeps are durable -- they survive restarts
//!     ctx.sleep(Duration::from_secs(5)).await?;
//!
//!     let shouted = ctx.run("shout", || async move {
//!         Ok(greeting.to_uppercase())
//!     }).await?;
//!
//!     Ok(shouted)
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<()> {
//!     // 2. Create an engine with a SQLite backend
//!     let engine = Engine::builder()
//!         .backend(SqliteBackend::open("./my-app.db").await?)
//!         .worker_threads(4)
//!         .build()
//!         .await?;
//!
//!     // 3. Register the workflow
//!     engine.register("greeting", greeting);
//!     engine.start().await?;
//!
//!     // 4. Start a workflow instance
//!     let handle = engine.start_workflow(
//!         "greeting-1",  // unique ID
//!         "greeting",    // registered name
//!         "World".to_string(),
//!     ).await?;
//!
//!     // 5. Wait for the result
//!     let result: String = handle.result().await?;
//!     println!("{result}"); // "HELLO, WORLD!"
//!
//!     engine.shutdown().await
//! }
//! ```
//!
//! ## What Happens on Crash?
//!
//! If the process crashes after the "greet" step but before "shout":
//!
//! 1. On restart, `engine.start()` runs the recovery manager
//! 2. Recovery finds the incomplete workflow and re-submits it
//! 3. The workflow function is re-invoked from the beginning
//! 4. `ctx.run("greet", ...)` finds the cached result in the journal -- returns it instantly
//! 5. `ctx.sleep(...)` finds the timer in the journal -- skips if already elapsed
//! 6. `ctx.run("shout", ...)` has no journal entry -- executes the closure for real
//! 7. Workflow completes
//!
//! The "greet" closure is **never re-executed**. Its result was journaled.
//!
//! ## Next Steps
//!
//! - [Timers and Signals](timers_and_signals) -- durable sleep and external events
//! - [Child Workflows](child_workflows) -- composing workflows
//! - [Error Handling](error_handling) -- retries, panics, cancellation
//! - [AI Agent Integration](ai_integration) -- durable LLM workflows with Rig
//! - [Architecture Guide](architecture) -- how ferrite works internally
```

### FAQ Module

```rust
// ferrite-core/src/faq.rs
//! # Frequently Asked Questions
//!
//! ## How is this different from Temporal/Restate?
//!
//! Ferrite is an **embeddable library**, not a separate server. You add it as a
//! dependency to your Rust application. There's no separate deployment to manage,
//! no gRPC protocol between your code and the execution engine, and no language SDK.
//!
//! ## What happens if my workflow code changes?
//!
//! Use `ctx.version()` to safely evolve workflows. Old in-flight workflows replay
//! with the old code path; new workflows use the new path. See the [Version Markers]
//! documentation for details.
//!
//! ## Can I use ferrite with databases other than SQLite?
//!
//! Yes. Enable the `postgres` feature for PostgreSQL support. You can also implement
//! the `Backend` trait for any storage system.
//!
//! ## How does ferrite handle panics?
//!
//! Panics inside `ctx.run()` closures are caught and recorded as step failures.
//! The workflow receives an error and can decide how to proceed (retry, compensate,
//! or fail). Panics in workflow function code outside `ctx.run()` are treated as
//! non-determinism errors.
//!
//! ## What's the performance overhead?
//!
//! Each `ctx.run()` step adds one SQLite write (~0.5ms). Journal replay reads are
//! batched. For most workflows, the overhead is negligible compared to the actual
//! work (HTTP calls, LLM invocations, etc.). See the [benchmarks] for detailed numbers.
//!
//! ## Can multiple processes share the same database?
//!
//! With SQLite: no, use a single process. SQLite's locking model doesn't support
//! concurrent writers from multiple processes reliably.
//!
//! With PostgreSQL: yes, multiple engine instances can share the same database.
//! Workflow locking prevents duplicate execution.
```

### Data Flow Diagrams

Include ASCII diagrams in the architecture guide (shown above) and consider adding Mermaid diagrams in a `docs/` directory for rendering on docs.rs or GitHub:

```
docs/
  architecture.md       -- Rendered version with Mermaid diagrams
  data-flow.md          -- Request lifecycle diagram
  recovery-flow.md      -- Recovery algorithm walkthrough
```

## Design Notes

- **Documentation as modules**: Rust supports `//!` doc comments on modules that appear in `cargo doc`. By creating `architecture.rs`, `getting_started.rs`, and `faq.rs` as documentation-only modules (no types or functions, just module-level docs), we get rich, navigable documentation in docs.rs.

- **Examples in doc comments**: All `/// # Examples` blocks should be `rust,no_run` (not `rust`) since they depend on the full engine setup which isn't available in doc tests without a database.

- **Determinism rules are critical**: The most common user error will be non-deterministic code outside `ctx.run()`. The docs must repeatedly emphasize this in multiple locations.

- **Feature flag documentation**: Each optional feature (postgres, rig, datafusion) must be documented in the crate-level docs and in relevant type docs.

## Acceptance Criteria

- [ ] Every public type in ferrite-core has a doc comment
- [ ] Every public method has a doc comment with parameter descriptions
- [ ] Every public trait method has a doc comment with usage examples
- [ ] Every error variant has a doc comment explaining when it occurs
- [ ] Crate-level docs for all 7+ crates with feature flag tables
- [ ] Architecture guide explaining journal-replay, determinism, storage, workers
- [ ] Getting-started tutorial with step-by-step code
- [ ] FAQ with common questions answered
- [ ] ASCII data flow diagrams in architecture docs
- [ ] `cargo doc --workspace --no-deps` produces clean output with no warnings
- [ ] All `# Examples` code blocks compile (tested via `cargo test --doc`)
- [ ] Documentation cross-references between related types and modules
- [ ] `prelude` module documented with what it re-exports and why
