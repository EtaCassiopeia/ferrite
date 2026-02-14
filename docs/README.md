# Ferrite Documentation

Ferrite is an embeddable, library-first durable execution engine for Rust. It uses SQLite-backed journaling for crash recovery with no external infrastructure required.

## Documents

| Document | Description |
|----------|-------------|
| [RFC](./rfc.md) | Full technical design specification for the durable execution engine |
| [Internals](./internals.md) | Developer-facing deep dive into every component's mechanics |
| [Design Specs](./design/) | Implementation plans broken into 59 tasks across 6 phases |

## Design Specs by Phase

| Phase | Tasks | Description |
|-------|-------|-------------|
| [Phase 1: Foundation](./design/phase-1-foundation/) | 16 | Minimal viable engine: run, journal, replay workflows |
| [Phase 2: Durability](./design/phase-2-durability/) | 16 | Full durability primitives: timers, signals, child workflows |
| [Phase 3: AI Integration](./design/phase-3-ai-integration/) | 7 | Rig framework integration and LLM journaling |
| [Phase 4: Observability](./design/phase-4-observability/) | 8 | OpenTelemetry, metrics, DataFusion, Arrow Flight SQL |
| [Phase 5: Hardening](./design/phase-5-hardening/) | 8 | Simulation testing, benchmarks, Postgres backend, crates.io |
| [Phase 6: Distribution](./design/phase-6-distribution/) | 4 | OpenRaft, partitioned routing, multi-node recovery |

## Quick Links

- **How does journaling work?** See [Internals: Journal System](./internals.md#4-journal-system)
- **How does crash recovery work?** See [Internals: Replay Mechanics](./internals.md#5-replay-mechanics)
- **How are AI agents made durable?** See [Internals: AI Agent Integration](./internals.md#24-ai-agent-integration-internals)
- **What's the Backend trait?** See [Design: Backend Trait](./design/phase-1-foundation/04-backend-trait.md)
- **How do child workflows work?** See [Internals: Child Workflows](./internals.md#10-child-workflows)
