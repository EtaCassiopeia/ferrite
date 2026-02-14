# Ferrite Project Plan

An embeddable durable execution engine for AI agents in Rust.

This plan breaks down the entire ferrite project into **6 phases** and **59 tasks**, each designed to be a standalone PR. Tasks are ordered by dependency -- each task builds on the ones before it.

## References

- [RFC Document](../rfc.md) -- Full technical design specification
- [Internals Document](../internals.md) -- Developer-facing deep dive into every component

---

## Phase Overview

| Phase | Name | Tasks | Description |
|-------|------|-------|-------------|
| 1 | [Foundation](./phase-1-foundation/) | 16 tasks | Minimal viable engine: run, journal, replay workflows |
| 2 | [Durability Features](./phase-2-durability/) | 16 tasks | Full durability primitive set: timers, signals, child workflows |
| 3 | [AI Agent Integration](./phase-3-ai-integration/) | 7 tasks | First-class Rig framework integration and LLM journaling |
| 4 | [Observability & Query Layer](./phase-4-observability/) | 8 tasks | OpenTelemetry, metrics, DataFusion, Arrow Flight SQL |
| 5 | [Hardening & Production](./phase-5-hardening/) | 8 tasks | Simulation testing, benchmarks, Postgres backend, crates.io |
| 6 | [Distribution (Future)](./phase-6-distribution/) | 4 tasks | OpenRaft, partitioned routing, multi-node recovery, eBPF tooling |

---

## Dependency Graph (Simplified)

```
Phase 1: Foundation
  01 → 02 → 03 → 04 → 05 → 06 → 07 → 08 → 09 → 10 → 11 → 12 → 13 → 14 → 15 → 16

Phase 2: Durability Features (depends on Phase 1)
  17 → 18 (timers)
  19 → 20 (signals)
  21 (deterministic values, independent)
  22 (non-determinism detection, independent)
  23 → 24 (child workflows)
  25 (continue-as-new, depends on 17-20)
  26 (version markers, independent)
  27, 28 (retry & panic, independent)
  29 (cancellation, depends on 23-24)
  30 (snapshots, depends on 25)
  31, 32 (examples, depend on 17-20, 26-29)

Phase 3: AI Agent Integration (depends on Phase 2)
  33 → 34 → 35 (Rig wrappers)
  36, 37 (ctx extensions, independent of Rig)
  38 (cost aggregation, depends on 37)
  39 (examples, depends on 33-38)

Phase 4: Observability & Query Layer (depends on Phase 2)
  40 → 41 (tracing)
  42, 43 (metrics & logging, independent)
  44 → 45 → 46 (DataFusion + Flight SQL)
  47 (USDT probes, independent)

Phase 5: Hardening & Production (depends on Phase 3-4)
  48 → 49 (simulation + property tests)
  50, 51 (stress tests & benchmarks, independent)
  52 (Postgres backend, independent)
  53 (distribution traits, independent)
  54 → 55 (docs → publishing)

Phase 6: Distribution (depends on Phase 5)
  56 → 57 → 58 (consensus → routing → multi-node)
  59 (eBPF tool, independent)
```

---

## Task Status Legend

- `[ ]` -- Not started
- `[~]` -- In progress
- `[x]` -- Completed

## All Tasks (Quick Reference)

### Phase 1: Foundation
- [ ] 01 - Workspace and crate skeleton
- [ ] 02 - Core types and error definitions
- [ ] 03 - Serialization pipeline
- [ ] 04 - Backend trait definition
- [ ] 05 - SQLite backend: schema and migrations
- [ ] 06 - SQLite backend: connection pool
- [ ] 07 - SQLite backend: trait implementation
- [ ] 08 - Journal engine
- [ ] 09 - Ctx type and ctx.run()
- [ ] 10 - Worker model
- [ ] 11 - Engine builder and lifecycle
- [ ] 12 - WorkflowHandle and workflow management
- [ ] 13 - Recovery manager
- [ ] 14 - Locking and concurrency
- [ ] 15 - #[durable] proc macro
- [ ] 16 - Integration tests and basic example

### Phase 2: Durability Features
- [ ] 17 - Timer system: ctx.sleep() and timer table
- [ ] 18 - Timer polling loop and resume path
- [ ] 19 - Signal system: ctx.signal() and inbox
- [ ] 20 - External signal delivery
- [ ] 21 - Deterministic values (ctx.now, ctx.random, ctx.uuid)
- [ ] 22 - Non-determinism detection
- [ ] 23 - Child workflows: ctx.child()
- [ ] 24 - Child workflow failure and cancellation propagation
- [ ] 25 - Continue-as-new
- [ ] 26 - Version markers
- [ ] 27 - Retry policies with exponential backoff
- [ ] 28 - Panic handling in steps
- [ ] 29 - Cancellation system
- [ ] 30 - Snapshots and journal compaction
- [ ] 31 - Saga pattern example
- [ ] 32 - Human-in-the-loop example

### Phase 3: AI Agent Integration
- [ ] 33 - DurableCompletionModel (Rig wrapper)
- [ ] 34 - DurableTool (Rig wrapper)
- [ ] 35 - DurableAgent high-level API
- [ ] 36 - ctx.run_with_progress() for streaming
- [ ] 37 - ctx.run_with_metadata() for token/cost tracking
- [ ] 38 - LLM cost aggregation queries
- [ ] 39 - AI agent examples

### Phase 4: Observability & Query Layer
- [ ] 40 - OpenTelemetry trace context capture
- [ ] 41 - Trace context restoration on resume
- [ ] 42 - Prometheus metrics
- [ ] 43 - Structured logging with workflow context
- [ ] 44 - DataFusion TableProvider for workflow_instances
- [ ] 45 - DataFusion TableProvider for workflow_journal
- [ ] 46 - Arrow Flight SQL server
- [ ] 47 - USDT probe points (feature-gated)

### Phase 5: Hardening & Production
- [ ] 48 - SimulationEngine testing framework
- [ ] 49 - Property-based crash tests
- [ ] 50 - Stress tests (10K+ concurrent workflows)
- [ ] 51 - Benchmark suite (criterion)
- [ ] 52 - Postgres backend (optional)
- [ ] 53 - ConsensusProvider and TaskRouter trait definitions
- [ ] 54 - API documentation and architecture guide
- [ ] 55 - crates.io publishing preparation

### Phase 6: Distribution (Future)
- [ ] 56 - OpenRaft integration
- [ ] 57 - Partitioned workflow routing
- [ ] 58 - Multi-node recovery
- [ ] 59 - ferrite-trace eBPF companion tool
