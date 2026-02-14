# Task 49: Property-Based Crash Tests

**Phase**: 5 - Hardening & Production
**Depends on**: 48 (SimulationEngine testing framework)
**Blocks**: 54 (API documentation)
**Estimated size**: Medium PR

---

## Objective

Use proptest to write property-based tests that verify crash recovery correctness across a wide range of randomly generated scenarios. The core property: crashing at any step during any workflow should always recover correctly, with completed steps replayed (not re-executed) and the workflow eventually completing. These tests exercise the SimulationEngine to run millions of crash scenarios cheaply.

## What to Implement

### `ferrite-testing/tests/property_crash.rs`

#### Core Crash Recovery Property

```rust
use proptest::prelude::*;
use ferrite_testing::SimulationEngine;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1000))]

    #[test]
    fn crash_at_any_step_recovers_correctly(
        seed in 0u64..1_000_000,
        crash_after_step in 0usize..50,
        num_steps in 1usize..100,
    ) {
        let mut sim = SimulationEngine::new(seed);

        // Register a workflow with N sequential steps
        sim.register("multi_step", move |ctx: &Ctx, _: ()| async move {
            for i in 0..num_steps {
                ctx.run(&format!("step_{i}"), || async move {
                    Ok(i)
                }).await?;
            }
            Ok(())
        });

        // Start workflow
        sim.start_workflow("wf-1", "multi_step", ());

        // Advance some steps, then crash
        let steps_to_advance = crash_after_step.min(num_steps);
        sim.advance_steps(steps_to_advance);
        sim.crash("wf-1");

        // Recover and run to completion
        sim.recover("wf-1");
        sim.advance_until(|s| s.is_completed("wf-1") || s.has_error("wf-1"));

        // Property 1: Workflow always completes after recovery
        prop_assert!(sim.is_completed("wf-1"),
            "Workflow did not complete after crash at step {} (total steps: {})",
            crash_after_step, num_steps);

        // Property 2: Completed steps before crash were replayed, not re-executed
        for i in 0..steps_to_advance {
            let exec_count = sim.execution_count("wf-1", &format!("step_{i}"));
            prop_assert_eq!(exec_count, 1,
                "step_{i} was executed {} times (expected 1 -- should be replayed on recovery)",
                exec_count);
        }
    }
}
```

#### Multiple Crash Property

```rust
proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]

    #[test]
    fn multiple_crashes_still_recover(
        seed in 0u64..1_000_000,
        crash_points in prop::collection::vec(0usize..30, 1..5),
        num_steps in 5usize..50,
    ) {
        let mut sim = SimulationEngine::new(seed);

        sim.register("resilient", move |ctx: &Ctx, _: ()| async move {
            for i in 0..num_steps {
                ctx.run(&format!("step_{i}"), || async move { Ok(i) }).await?;
            }
            Ok(())
        });

        sim.start_workflow("wf-1", "resilient", ());

        // Crash and recover multiple times at different points
        let mut total_advanced = 0;
        for crash_at in &crash_points {
            let advance_by = (*crash_at).saturating_sub(total_advanced);
            sim.advance_steps(advance_by);
            total_advanced += advance_by;
            sim.crash("wf-1");
            sim.recover("wf-1");
        }

        // Run to completion
        sim.advance_until(|s| s.is_completed("wf-1") || s.has_error("wf-1"));

        // Workflow completes despite multiple crashes
        prop_assert!(sim.is_completed("wf-1"),
            "Workflow did not complete after {} crashes", crash_points.len());

        // Each step executed exactly once (replayed on recovery, not re-executed)
        for i in 0..num_steps {
            let exec_count = sim.execution_count("wf-1", &format!("step_{i}"));
            prop_assert_eq!(exec_count, 1,
                "step_{i} executed {} times after {} crashes",
                exec_count, crash_points.len());
        }
    }
}
```

#### Non-Determinism Detection Property

```rust
proptest! {
    #[test]
    fn nondeterminism_detected_on_replay(
        seed in 0u64..1_000_000,
        swap_at in 0usize..10,
    ) {
        let mut sim = SimulationEngine::new(seed);

        // First run: steps in order A, B
        sim.register("ordered_v1", |ctx: &Ctx, _: ()| async move {
            ctx.run("step_a", || async { Ok(1) }).await?;
            ctx.run("step_b", || async { Ok(2) }).await?;
            Ok(())
        });

        sim.start_workflow("wf-1", "ordered_v1", ());
        sim.advance_steps(1); // Complete step_a
        sim.crash("wf-1");

        // Re-register with swapped order (non-deterministic change)
        sim.register("ordered_v1", |ctx: &Ctx, _: ()| async move {
            ctx.run("step_b", || async { Ok(2) }).await?; // Was step_a
            ctx.run("step_a", || async { Ok(1) }).await?; // Was step_b
            Ok(())
        });

        sim.recover("wf-1");
        sim.advance_until(|s| s.is_completed("wf-1") || s.has_error("wf-1"));

        // Non-determinism should be detected
        prop_assert!(sim.has_error("wf-1"),
            "Non-determinism was not detected when step order changed");
    }
}
```

#### Timer Behavior Across Crashes

```rust
proptest! {
    #[test]
    fn timers_survive_crashes(
        seed in 0u64..1_000_000,
        sleep_secs in 1u64..3600,
    ) {
        let mut sim = SimulationEngine::new(seed);

        sim.register("timer_wf", move |ctx: &Ctx, _: ()| async move {
            ctx.run("before_sleep", || async { Ok("prepared") }).await?;
            ctx.sleep(Duration::from_secs(sleep_secs)).await?;
            ctx.run("after_sleep", || async { Ok("done") }).await?;
            Ok(())
        });

        sim.start_workflow("wf-1", "timer_wf", ());

        // Advance past the first step, then crash while sleeping
        sim.advance_until(|s| {
            // Advance until workflow is suspended on timer
            true // simplified -- real impl checks workflow status
        });
        sim.crash("wf-1");
        sim.recover("wf-1");

        // Advance clock past the timer duration
        sim.clock_mut().advance(Duration::from_secs(sleep_secs + 1));
        sim.advance_until(|s| s.is_completed("wf-1") || s.has_error("wf-1"));

        prop_assert!(sim.is_completed("wf-1"),
            "Timer workflow did not complete after crash and clock advance");

        // "before_sleep" should have been replayed, not re-executed
        prop_assert_eq!(sim.execution_count("wf-1", "before_sleep"), 1);
    }
}
```

#### Signal Behavior Across Crashes

```rust
proptest! {
    #[test]
    fn signals_survive_crashes(
        seed in 0u64..1_000_000,
    ) {
        let mut sim = SimulationEngine::new(seed);

        sim.register("signal_wf", |ctx: &Ctx, _: ()| async move {
            ctx.run("before_signal", || async { Ok("prepared") }).await?;
            let approved: bool = ctx.signal("approval").await?;
            ctx.run("after_signal", || async move { Ok(approved) }).await?;
            Ok(())
        });

        sim.start_workflow("wf-1", "signal_wf", ());
        sim.advance_until(|s| {
            // Advance until workflow is waiting for signal
            true
        });
        sim.crash("wf-1");
        sim.recover("wf-1");

        // Deliver signal after recovery
        sim.deliver_signal("wf-1", "approval", true);
        sim.advance_until(|s| s.is_completed("wf-1") || s.has_error("wf-1"));

        prop_assert!(sim.is_completed("wf-1"),
            "Signal workflow did not complete after crash and signal delivery");
    }
}
```

### `ferrite-testing/Cargo.toml` additions

```toml
[dev-dependencies]
proptest = "1"
```

## Design Notes

- **proptest generates the crash scenario, SimulationEngine executes it**: proptest is responsible for generating random parameters (crash point, number of steps, seed). The SimulationEngine handles deterministic execution. If a test fails, proptest's shrinking produces a minimal failing case, and the seed makes it reproducible.

- **1000 cases per property**: Each property test runs 1000 random cases by default. In CI, this can be increased to 10,000+ for nightly runs via `PROPTEST_CASES` environment variable.

- **Why not quickcheck?**: proptest has better shrinking, value-dependent generation, and is more actively maintained in the Rust ecosystem.

- **Multiple crash property is the most important**: A single crash is the common case, but the hardest bugs appear with multiple crashes. The journal must be idempotent across arbitrarily many crash/recovery cycles.

- **Non-determinism detection is a safety property**: If workflow code changes between crash and recovery (e.g., steps reordered), the engine must detect this and fail rather than silently producing incorrect results.

## Acceptance Criteria

- [ ] proptest added as a dev-dependency to ferrite-testing
- [ ] `crash_at_any_step_recovers_correctly` passes for 1000 random cases
- [ ] `multiple_crashes_still_recover` passes for 500 random cases
- [ ] `nondeterminism_detected_on_replay` correctly identifies step order changes
- [ ] `timers_survive_crashes` verifies timer persistence across crash/recovery
- [ ] `signals_survive_crashes` verifies signal handling across crash/recovery
- [ ] All properties verify that completed steps are replayed, not re-executed
- [ ] Failing cases are reproducible via seed
- [ ] proptest shrinking produces minimal failing cases
- [ ] Tests complete in under 60 seconds on CI
- [ ] `PROPTEST_CASES` environment variable controls case count for CI scaling
