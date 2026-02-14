# Phase 5: Hardening & Production

**Goal**: Production-grade confidence through simulation testing, benchmarks, an alternative Postgres backend, distribution-ready trait boundaries, complete documentation, and crates.io publishing.

**Duration estimate**: Weeks 14-17

**Depends on**: Phase 3 (AI Agent Integration) and Phase 4 (Observability & Query Layer) complete

**Deliverable**: A battle-tested library with deterministic simulation tests, property-based crash tests, stress tests proving 10K+ concurrent workflow throughput, criterion benchmarks meeting RFC targets, an optional Postgres backend for HA deployments, trait definitions preparing for future distribution, comprehensive rustdoc documentation, and all crates published to crates.io as version 0.1.0.

---

## Tasks (in order)

| # | Task | Depends On | Key Files |
|---|------|-----------|-----------|
| 48 | [SimulationEngine testing framework](./48-simulation-engine.md) | Phase 3, Phase 4 | `ferrite-testing/src/simulation.rs` |
| 49 | [Property-based crash tests](./49-property-crash-tests.md) | 48 | `ferrite-testing/tests/property_crash.rs` |
| 50 | [Stress tests (10K+ concurrent workflows)](./50-stress-tests.md) | 48 | `ferrite-testing/tests/stress.rs` |
| 51 | [Benchmark suite (criterion)](./51-benchmark-suite.md) | Phase 3, Phase 4 | `ferrite-testing/benches/` |
| 52 | [Postgres backend (optional)](./52-postgres-backend.md) | Phase 3, Phase 4 | `ferrite-postgres/src/backend.rs` |
| 53 | [ConsensusProvider and TaskRouter trait definitions](./53-consensus-router-traits.md) | Phase 3, Phase 4 | `ferrite-core/src/consensus.rs`, `ferrite-core/src/router.rs` |
| 54 | [API documentation and architecture guide](./54-api-documentation.md) | 48-53 | All crate `src/lib.rs`, `docs/` |
| 55 | [crates.io publishing preparation](./55-crates-io-publishing.md) | 54 | `Cargo.toml`, `.github/workflows/`, `CHANGELOG.md` |

---

## Dependency Graph

```
Phase 3, Phase 4 (complete)
  │
  ├─ 48 → 49 (simulation engine → property-based crash tests)
  │    └→ 50 (stress tests, uses simulation engine)
  │
  ├─ 51 (benchmarks, independent)
  │
  ├─ 52 (Postgres backend, independent)
  │
  ├─ 53 (distribution trait definitions, independent)
  │
  └─ 48-53 → 54 → 55 (documentation → publishing)
```

---

## Exit Criteria

After completing Phase 5, the following must hold:

### Simulation Testing
```rust
use ferrite_testing::SimulationEngine;

#[test]
fn test_crash_recovery_deterministic() {
    let mut sim = SimulationEngine::new(42); // deterministic seed
    sim.register("my_workflow", my_workflow);

    let wf = sim.start_workflow("wf-1", "my_workflow", "input".into());
    sim.advance_steps(5);
    sim.crash("wf-1");
    sim.recover("wf-1");
    sim.advance_until(|s| s.is_completed("wf-1"));

    assert!(sim.result::<String>("wf-1").is_ok());
    assert_eq!(sim.execution_count("wf-1", "step_1"), 1); // replayed, not re-executed
}
```
- Deterministic simulation with controllable clock and seeded randomness.
- Crash/recover cycles without real process crashes.

### Property-Based Crash Tests
- proptest verifies that crashing at any step during any workflow recovers correctly.
- Non-determinism detection tests pass under simulation.

### Stress Tests
- 10,000+ concurrent workflows complete successfully.
- Throughput, latency (p50/p95/p99), and memory metrics are captured.
- No resource leaks detected.

### Benchmarks
```
bench_step_record          ... < 0.5ms
bench_journal_replay_100   ... < 5ms
bench_concurrent_workflows ... measured
bench_timer_poll           ... measured
bench_serialization        ... measured
```
- criterion baselines tracked in CI.

### Postgres Backend
```rust
let backend = PostgresBackend::connect("postgres://localhost/ferrite").await?;
let engine = Engine::builder().backend(backend).build().await?;
```
- Feature-gated behind `"postgres"`.
- Same behavior as SQLite backend, verified by shared test suite.

### Distribution Trait Boundaries
```rust
// Compiles and works with no-op defaults
let consensus: Box<dyn ConsensusProvider> = Box::new(NoOpConsensus);
let router: Box<dyn TaskRouter> = Box::new(LocalRouter);
```

### Documentation
- `cargo doc --workspace --no-deps` produces complete documentation.
- Architecture guide, getting-started tutorial, and FAQ included.

### Publishing
- `cargo publish --dry-run` succeeds for all crates.
- CI pipeline validates test, clippy, fmt on every push.
- All crates published to crates.io as 0.1.0.
