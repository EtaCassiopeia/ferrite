# Task 48: SimulationEngine Testing Framework

**Phase**: 5 - Hardening & Production
**Depends on**: Phase 3 (AI Agent Integration), Phase 4 (Observability)
**Blocks**: 49 (Property-based crash tests), 50 (Stress tests)
**Estimated size**: Large PR

---

## Objective

Build a deterministic simulation engine in the `ferrite-testing` crate, inspired by TigerBeetle and FoundationDB's simulation testing philosophy. The SimulationEngine provides a fully in-memory, seed-deterministic environment where workflows can be executed, crashed, and recovered without any real I/O, process crashes, or wall-clock time. This becomes the foundation for all property-based and stress testing in ferrite.

## What to Implement

### `ferrite-testing/src/simulation.rs`

#### SimulationEngine

The main entry point for deterministic testing:

```rust
use std::collections::HashMap;

pub struct SimulationEngine {
    seed: u64,
    rng: StdRng,
    clock: SimulationClock,
    backend: InMemoryBackend,
    workflows: HashMap<String, WorkflowState>,
    registry: HashMap<String, Box<dyn WorkflowFactory>>,
    step_log: Vec<StepEvent>,
}

impl SimulationEngine {
    /// Create a new simulation with a deterministic seed.
    /// Same seed always produces same execution order.
    pub fn new(seed: u64) -> Self {
        let rng = StdRng::seed_from_u64(seed);
        Self {
            seed,
            rng,
            clock: SimulationClock::new(),
            backend: InMemoryBackend::new(),
            workflows: HashMap::new(),
            registry: HashMap::new(),
            step_log: Vec::new(),
        }
    }

    /// Register a workflow factory by name.
    pub fn register<F, Fut, I, O>(&mut self, name: &str, factory: F)
    where
        F: Fn(&Ctx, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
    {
        self.registry.insert(name.to_string(), Box::new(TypedFactory::new(factory)));
    }

    /// Start a workflow in the simulation.
    pub fn start_workflow<I: Serialize>(
        &mut self,
        workflow_id: &str,
        workflow_name: &str,
        input: I,
    ) -> SimulationHandle {
        // Serialize input, create workflow record in InMemoryBackend,
        // initialize JournalState, begin execution.
        // ...
    }

    /// Advance the simulation until the predicate returns true.
    /// Panics if max_steps exceeded (deadlock detection).
    pub fn advance_until<F: Fn(&SimulationEngine) -> bool>(
        &mut self,
        predicate: F,
    ) {
        let max_steps = 100_000;
        let mut steps = 0;
        while !predicate(self) && steps < max_steps {
            self.advance_one_step();
            steps += 1;
        }
        if steps >= max_steps {
            panic!("SimulationEngine: advance_until exceeded {max_steps} steps -- possible deadlock");
        }
    }

    /// Advance the simulation by exactly N steps.
    pub fn advance_steps(&mut self, n: usize) {
        for _ in 0..n {
            self.advance_one_step();
        }
    }

    /// Simulate a crash for a specific workflow.
    /// Drops in-memory state but keeps the journal in the backend.
    pub fn crash(&mut self, workflow_id: &str) {
        if let Some(state) = self.workflows.get_mut(workflow_id) {
            state.status = SimWorkflowStatus::Crashed;
            // Drop runtime state (JournalState, async task)
            // Keep backend data (journal entries, workflow record)
            state.runtime = None;
            self.step_log.push(StepEvent::Crash {
                workflow_id: workflow_id.to_string(),
                at_step: state.step_counter,
            });
        }
    }

    /// Recover a crashed workflow by replaying its journal.
    pub fn recover(&mut self, workflow_id: &str) {
        if let Some(state) = self.workflows.get_mut(workflow_id) {
            assert_eq!(state.status, SimWorkflowStatus::Crashed,
                "can only recover crashed workflows");
            // Reload journal from backend
            // Re-create JournalState
            // Resume workflow execution (replay + continue)
            state.status = SimWorkflowStatus::Recovering;
            self.step_log.push(StepEvent::Recover {
                workflow_id: workflow_id.to_string(),
            });
        }
    }

    /// Get the result of a completed workflow.
    pub fn result<T: DeserializeOwned>(&self, workflow_id: &str) -> Result<T> {
        let state = self.workflows.get(workflow_id)
            .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;
        match &state.output {
            Some(bytes) => Ok(deserialize(bytes)?),
            None => Err(DurableError::WorkflowNotCompleted(workflow_id.to_string())),
        }
    }

    /// Get the number of times a specific step was actually executed (not replayed).
    pub fn execution_count(&self, workflow_id: &str, step_name: &str) -> usize {
        self.step_log.iter()
            .filter(|e| matches!(e, StepEvent::Execute { wf, name, .. }
                if wf == workflow_id && name == step_name))
            .count()
    }

    /// Check if a workflow has completed.
    pub fn is_completed(&self, workflow_id: &str) -> bool {
        self.workflows.get(workflow_id)
            .map(|s| s.status == SimWorkflowStatus::Completed)
            .unwrap_or(false)
    }

    /// Check if a workflow has an error.
    pub fn has_error(&self, workflow_id: &str) -> bool {
        self.workflows.get(workflow_id)
            .map(|s| s.status == SimWorkflowStatus::Failed)
            .unwrap_or(false)
    }
}
```

#### SimulationClock

A controllable clock that replaces `Utc::now()` and timer polling:

```rust
pub struct SimulationClock {
    now: DateTime<Utc>,
}

impl SimulationClock {
    pub fn new() -> Self {
        Self {
            now: Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0).unwrap(),
        }
    }

    /// Advance the clock by a duration.
    pub fn advance(&mut self, duration: Duration) {
        self.now += chrono::Duration::from_std(duration).unwrap();
    }

    /// Get the current simulation time.
    pub fn now(&self) -> DateTime<Utc> {
        self.now
    }
}
```

#### InMemoryBackend

A Backend implementation that stores everything in memory:

```rust
pub struct InMemoryBackend {
    workflows: HashMap<String, WorkflowRecord>,
    journals: HashMap<String, Vec<JournalEntry>>,
    timers: Vec<TimerRecord>,
    signals: HashMap<String, Vec<SignalRecord>>,
}

impl Backend for InMemoryBackend {
    // All Backend trait methods implemented using in-memory HashMaps.
    // No SQLite, no disk I/O, no async -- everything is immediate.
    // ...
}
```

#### StepEvent Log

Track every event for assertions:

```rust
#[derive(Debug, Clone)]
pub enum StepEvent {
    Execute { workflow_id: String, step_name: String, seq: u64 },
    Replay { workflow_id: String, step_name: String, seq: u64 },
    Crash { workflow_id: String, at_step: u64 },
    Recover { workflow_id: String },
    TimerFired { workflow_id: String, timer_id: String },
    SignalDelivered { workflow_id: String, signal_name: String },
}
```

### `ferrite-testing/src/lib.rs`

Re-export the simulation module:

```rust
pub mod simulation;

pub use simulation::{SimulationEngine, SimulationClock, InMemoryBackend};
```

## Design Notes

- **Determinism**: The seed controls all randomness (via `StdRng`). Two runs with the same seed and same workflow code produce the same execution trace. This is critical for reproducing failures.

- **No real async runtime**: The simulation engine drives execution synchronously, step by step. Each `advance_one_step()` call processes exactly one pending action (step execution, timer check, signal delivery). This makes execution order fully controllable.

- **InMemoryBackend vs SqliteBackend**: The InMemoryBackend is not a mock -- it implements the full Backend trait with correct semantics. The only difference is storage medium. This means simulation tests exercise the same journal logic as production.

- **Step event log**: Every step execution, replay, crash, and recovery is logged. Tests assert against this log to verify that replayed steps are not re-executed, that crash/recovery cycles are handled correctly, etc.

- **Inspired by FoundationDB's simulation**: FoundationDB famously found bugs by simulating millions of crash scenarios. Ferrite's simulation is simpler (single-process, no network) but follows the same principle: make failures cheap to test.

- **Integration with Ctx**: The Ctx type needs to be parameterized (or trait-based) so it can use either a real Backend + real clock or the SimulationEngine's InMemoryBackend + SimulationClock. This may require a `Clock` trait or similar abstraction added to ferrite-core.

## Acceptance Criteria

- [ ] `SimulationEngine::new(seed)` creates a deterministic simulation environment
- [ ] `register()` accepts workflow factories with the same signature as Engine
- [ ] `start_workflow()` begins execution in the simulation
- [ ] `advance_until()` drives the simulation to a condition with deadlock detection
- [ ] `advance_steps()` advances exactly N steps
- [ ] `crash()` drops runtime state while preserving journal data
- [ ] `recover()` replays journal and resumes execution
- [ ] `result()` retrieves completed workflow output
- [ ] `execution_count()` correctly distinguishes executions from replays
- [ ] `is_completed()` and `has_error()` report workflow status
- [ ] InMemoryBackend implements the full Backend trait
- [ ] SimulationClock provides controllable time
- [ ] Same seed produces identical execution traces across runs
- [ ] Test: workflow completes in simulation, result matches expected
- [ ] Test: crash and recover, replayed steps not re-executed
- [ ] Test: timer fires after clock advance
- [ ] Test: signal delivery in simulation
- [ ] Test: determinism -- two runs with same seed produce identical step logs
