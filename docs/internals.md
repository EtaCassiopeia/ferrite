# Ferrite Internals: How It Works Under the Hood

This document explains the internal mechanics of every ferrite component. It is intended for developers implementing features -- each section describes what happens, when it happens, and why, with enough detail to write the code.

---

## Table of Contents

1. [Engine Lifecycle](#1-engine-lifecycle)
2. [Workflow Execution Model](#2-workflow-execution-model)
3. [The Ctx Type Internals](#3-the-ctx-type-internals)
4. [Journal System](#4-journal-system)
5. [Replay Mechanics](#5-replay-mechanics)
6. [Step Counter and Determinism Validation](#6-step-counter-and-determinism-validation)
7. [Storage Layer Internals](#7-storage-layer-internals)
8. [Timer System](#8-timer-system)
9. [Signal System](#9-signal-system)
10. [Child Workflows](#10-child-workflows)
11. [Continue-as-New](#11-continue-as-new)
12. [Snapshots and Compaction](#12-snapshots-and-compaction)
13. [Locking and Concurrency](#13-locking-and-concurrency)
14. [Cancellation](#14-cancellation)
15. [Error Handling and Retry Internals](#15-error-handling-and-retry-internals)
16. [Version Markers](#16-version-markers)
17. [Serialization Pipeline](#17-serialization-pipeline)
18. [Recovery Manager](#18-recovery-manager)
19. [Worker Model](#19-worker-model)
20. [Deterministic Values](#20-deterministic-values)
21. [Workflow Registration](#21-workflow-registration)
22. [The #[durable] Macro Internals](#22-the-durable-macro-internals)
23. [Saga and Compensation Internals](#23-saga-and-compensation-internals)
24. [AI Agent Integration Internals](#24-ai-agent-integration-internals)
25. [Observability Internals](#25-observability-internals)
26. [Query Layer Internals](#26-query-layer-internals)

---

## 1. Engine Lifecycle

### What the Engine Is

The `Engine` is the top-level coordinator. It owns the backend, the worker pool, the timer poller, and the recovery manager. There is exactly one `Engine` per process.

### Startup Sequence

When `engine.start()` is called, the following happens in order:

```
engine.start()
  │
  ├─ 1. Initialize backend
  │     - Open SQLite database (or connect to Postgres)
  │     - Run schema migrations if needed
  │     - Set PRAGMAs (WAL mode, synchronous=NORMAL, etc.)
  │     - Create write connection (1) and read pool (N)
  │
  ├─ 2. Start timer polling loop
  │     - Spawn a background tokio task
  │     - Every `timer_poll_interval` (default 1s):
  │       - Query: SELECT from timers WHERE fire_at <= now AND fired = 0
  │       - For each due timer: insert timer_fired event into inbox
  │       - Mark timer as fired
  │
  ├─ 3. Run recovery
  │     - Query: SELECT from workflows WHERE status IN ('PENDING','RUNNING')
  │              AND (locked_by IS NULL OR lock_expires_at < now)
  │     - For each incomplete workflow:
  │       - Acquire lock (UPDATE workflows SET locked_by = ...)
  │       - Submit to worker pool for replay + resume
  │     - Recovery runs in batches (default 100) to avoid overwhelming the system
  │
  └─ 4. Mark engine as ready
        - Accept new workflow submissions
        - The engine is now fully operational
```

### Shutdown Sequence

```
engine.shutdown()
  │
  ├─ 1. Stop accepting new workflows
  │
  ├─ 2. Cancel timer polling loop
  │
  ├─ 3. Wait for in-flight workflows to reach a safe point
  │     - Each workflow will complete its current step and persist
  │     - Workflows waiting on signals/timers are already suspended (nothing to wait for)
  │     - Configurable shutdown timeout (default 30s)
  │
  ├─ 4. Release all locks
  │     - UPDATE workflows SET locked_by = NULL WHERE locked_by = ?
  │
  └─ 5. Close backend connections
```

### What Happens If the Process Crashes

Nothing special. There is no graceful shutdown. On next startup:
- The recovery manager finds all workflows with `locked_by` set but `lock_expires_at` in the past.
- Those workflows are re-locked and replayed.
- The lock TTL (default 30s) ensures that stale locks from crashed processes are reclaimed.

---

## 2. Workflow Execution Model

### How a Workflow Runs From Start to Finish

When `engine.start_workflow("order-123", "process_order", input)` is called:

```
start_workflow("order-123", "process_order", input)
  │
  ├─ 1. Validate
  │     - Check "process_order" is registered
  │     - Check "order-123" doesn't already exist (or is completed)
  │
  ├─ 2. Persist workflow record
  │     INSERT INTO workflows (id, run_id, name, status, input, created_at, ...)
  │     VALUES ("order-123", uuid(), "process_order", "PENDING", serialize(input), now(), ...)
  │
  ├─ 3. Acquire lock
  │     UPDATE workflows SET locked_by = worker_id, lock_expires_at = now + TTL,
  │                          status = 'RUNNING'
  │     WHERE id = "order-123"
  │
  ├─ 4. Submit to worker pool
  │     - Pick a worker thread from the pool
  │     - The worker will execute the workflow function
  │
  ├─ 5. Return WorkflowHandle
  │     - The handle has a oneshot channel receiver
  │     - The worker will send the result through this channel when done
  │
  └─ (Worker execution continues in background)
```

### Inside the Worker

```
Worker receives (workflow_id, workflow_name, input)
  │
  ├─ 1. Load journal from backend
  │     SELECT * FROM journal WHERE workflow_id = "order-123" ORDER BY seq ASC
  │     (If snapshot exists, load snapshot + journal entries after snapshot_seq)
  │
  ├─ 2. Create Ctx
  │     Ctx {
  │       workflow_id: "order-123",
  │       journal: loaded_entries,      // empty for new workflow, populated for recovery
  │       step_counter: 0,
  │       replay_cursor: 0,
  │       is_replaying: !journal.is_empty(),
  │       clock: VirtualClock::new(),
  │       cancellation_token: CancellationToken::new(),
  │     }
  │
  ├─ 3. Set up task-local context
  │     DURABLE_CTX.scope(ctx, async { ... })
  │
  ├─ 4. Execute the workflow function
  │     let result = process_order(&ctx, input).await;
  │     (The function runs to completion or until it suspends)
  │
  ├─ 5. Handle the result
  │     match result {
  │       Ok(output) => {
  │         UPDATE workflows SET status='COMPLETED', output=serialize(output),
  │                              completed_at=now(), locked_by=NULL
  │       }
  │       Err(error) => {
  │         UPDATE workflows SET status='FAILED', error=serialize(error),
  │                              completed_at=now(), locked_by=NULL
  │       }
  │     }
  │
  └─ 6. Send result through oneshot channel (wakes WorkflowHandle.result())
```

### When Does a Workflow Suspend?

A workflow suspends (stops consuming CPU/memory) when it hits an operation whose result is not yet available:

1. **`ctx.sleep(duration)`** -- Timer not yet fired. The workflow function returns `Poll::Pending` and the tokio task completes. The workflow is now just rows in SQLite.

2. **`ctx.signal(name)`** -- No matching signal in inbox. Same suspension mechanism.

3. **`ctx.child(id, fn)`** -- Child workflow not yet completed. Parent suspends until child sends a completion event to parent's inbox.

When the workflow suspends, the worker releases the lock (or lets it expire) and moves on to other work. The workflow will be resumed when the relevant event arrives (timer fires, signal delivered, child completes).

### How Suspension Works Mechanically

The workflow function is a normal async function. When it awaits something that's not ready, the future returns `Poll::Pending`. But we need to distinguish between:

- **Short awaits** (a database query, an HTTP call inside `ctx.run()`) -- these resolve quickly and the workflow continues.
- **Long awaits** (timers, signals) -- these may take hours. We don't want to hold a tokio task hostage.

For long awaits, the implementation is:

```
ctx.sleep(1 hour)
  │
  ├─ 1. Record Sleep journal entry
  │     INSERT INTO journal (workflow_id, seq, entry_type, metadata)
  │     VALUES ("order-123", 5, "sleep", {fire_at: now + 3600s})
  │
  ├─ 2. Insert timer
  │     INSERT INTO timers (workflow_id, seq, fire_at) VALUES ("order-123", 5, now + 3600s)
  │
  ├─ 3. Update workflow status
  │     UPDATE workflows SET status = 'SUSPENDED', locked_by = NULL
  │
  └─ 4. Drop the async task
        The function does NOT return Poll::Pending forever.
        Instead, the worker recognizes this is a long suspend and
        drops the future entirely. The workflow is now purely in the database.

        When the timer fires (1 hour later), the timer poller inserts
        an inbox event, and the recovery/resume path re-creates the
        async task, replays the journal, and continues past the sleep.
```

This is the critical design choice: **long waits do not hold async tasks**. The workflow is entirely reconstituted from the journal when it's time to resume.

---

## 3. The Ctx Type Internals

### Internal Structure

```rust
pub struct Ctx {
    // Identity
    workflow_id: String,
    run_id: String,
    workflow_name: String,

    // Journal state
    journal: Vec<JournalEntry>,     // loaded from backend on start/replay
    replay_cursor: usize,           // index into journal for replay
    step_counter: u64,              // monotonic, incremented on every ctx operation

    // Deterministic values
    clock: VirtualClock,            // returns journal-recorded time, not system time
    rng_seed: u64,                  // seeded from workflow_id + run_id
    rng_counter: u64,               // incremented on each random() call

    // Control
    cancellation_token: CancellationToken,
    backend: Arc<dyn Backend>,

    // Observability
    trace_context: HashMap<String, String>,
}
```

### How `ctx.run()` Works

This is the most important method. Here is exactly what happens:

```
ctx.run("charge_payment", || async { payment_service.charge(order) })
  │
  ├─ 1. Get current step sequence number
  │     let seq = self.step_counter;
  │     self.step_counter += 1;
  │
  ├─ 2. Check if replaying
  │     if seq < self.journal.len() {
  │       // REPLAY PATH
  │       let entry = &self.journal[seq];
  │       │
  │       ├─ Validate determinism
  │       │   assert!(entry.entry_type == "run");
  │       │   assert!(entry.step_name == "charge_payment");
  │       │   // If mismatch: return NonDeterminism error
  │       │
  │       ├─ Check completion
  │       │   if entry.completed_at.is_some() {
  │       │     if entry.output.is_some() {
  │       │       return Ok(deserialize(entry.output));  // SKIP execution
  │       │     }
  │       │     if entry.error.is_some() {
  │       │       return Err(deserialize(entry.error));  // SKIP, return error
  │       │     }
  │       │   }
  │       │
  │       └─ Entry exists but not completed (crash mid-step)
  │           Fall through to execution below
  │     }
  │
  ├─ 3. LIVE EXECUTION PATH
  │     │
  │     ├─ Record "started" entry
  │     │   INSERT INTO journal (workflow_id, seq, entry_type, step_name, started_at)
  │     │   VALUES ("order-123", seq, "run", "charge_payment", now())
  │     │
  │     ├─ Execute the closure (with panic catching)
  │     │   let result = catch_unwind(|| (closure)()).await;
  │     │
  │     ├─ Record result
  │     │   match result {
  │     │     Ok(Ok(value)) => {
  │     │       UPDATE journal SET completed_at=now(), output=serialize(value)
  │     │       WHERE workflow_id="order-123" AND seq=seq
  │     │       return Ok(value)
  │     │     }
  │     │     Ok(Err(error)) => {
  │     │       UPDATE journal SET completed_at=now(), error=serialize(error)
  │     │       WHERE workflow_id="order-123" AND seq=seq
  │     │       return Err(error)
  │     │     }
  │     │     Err(panic) => {
  │     │       UPDATE journal SET completed_at=now(), error=serialize(panic_msg)
  │     │       return Err(Panic(msg))
  │     │     }
  │     │   }
  │     │
  │     └─ Renew lock (if step took a long time)
  │         UPDATE workflows SET lock_expires_at = now + TTL WHERE id = "order-123"
  │
  └─ 4. Update workflow metadata
        UPDATE workflows SET updated_at = now() WHERE id = "order-123"
```

### How `ctx.sleep()` Works

```
ctx.sleep(Duration::from_secs(3600))
  │
  ├─ 1. Get sequence number
  │     let seq = self.step_counter;
  │     self.step_counter += 1;
  │
  ├─ 2. Check if replaying
  │     if seq < self.journal.len() {
  │       let entry = &self.journal[seq];
  │       │
  │       ├─ Validate: entry.entry_type == "sleep"
  │       │
  │       ├─ Check if timer has fired (completed_at is set)
  │       │   if entry.completed_at.is_some() {
  │       │     // Timer already fired in a previous run
  │       │     // Advance virtual clock
  │       │     self.clock.advance(duration);
  │       │     return Ok(());  // SKIP
  │       │   }
  │       │
  │       └─ Timer not yet fired
  │           The journal has a sleep entry but it hasn't completed.
  │           This means we're replaying up to this point and need to wait.
  │           Fall through to suspension below.
  │     }
  │
  ├─ 3. Record sleep entry (if not already in journal)
  │     INSERT INTO journal (workflow_id, seq, entry_type, step_name, started_at, metadata)
  │     VALUES ("order-123", seq, "sleep", "sleep_3600s", now(), {fire_at: now+3600})
  │
  ├─ 4. Insert timer record
  │     INSERT INTO timers (workflow_id, seq, fire_at)
  │     VALUES ("order-123", seq, now + 3600)
  │
  ├─ 5. Check if timer is already due (fire_at <= now)
  │     This can happen if the engine was down when the timer was supposed to fire.
  │     if fire_at <= now {
  │       // Timer is already due, complete immediately
  │       UPDATE journal SET completed_at = now() WHERE workflow_id = "order-123" AND seq = seq
  │       return Ok(());
  │     }
  │
  └─ 6. Suspend the workflow
        UPDATE workflows SET status = 'SUSPENDED', locked_by = NULL
        The async task is dropped. The workflow is now purely in the database.

        LATER: Timer poller finds the due timer → inserts inbox event →
               Recovery path picks up the workflow → replays journal →
               At seq, sees completed sleep → continues past it.
```

### How `ctx.signal()` Works

```
ctx.signal::<bool>("approval_needed")
  │
  ├─ 1. Get sequence number
  │     let seq = self.step_counter;
  │     self.step_counter += 1;
  │
  ├─ 2. Check if replaying
  │     if seq < self.journal.len() {
  │       let entry = &self.journal[seq];
  │       if entry.completed_at.is_some() {
  │         return Ok(deserialize(entry.output));  // Signal was already received
  │       }
  │       // Signal entry exists but not completed -- fall through to wait
  │     }
  │
  ├─ 3. Record signal-wait entry (if not already in journal)
  │     INSERT INTO journal (workflow_id, seq, entry_type, step_name, started_at)
  │     VALUES ("order-123", seq, "signal", "approval_needed", now())
  │
  ├─ 4. Check inbox for already-delivered signal
  │     SELECT payload FROM inbox
  │     WHERE workflow_id = "order-123" AND event_type = "signal"
  │       AND event_name = "approval_needed" AND consumed = 0
  │     LIMIT 1
  │     │
  │     ├─ Signal found:
  │     │   UPDATE inbox SET consumed = 1 WHERE id = ?
  │     │   UPDATE journal SET completed_at=now(), output=signal_payload
  │     │   return Ok(deserialize(payload))
  │     │
  │     └─ Signal not found:
  │         Suspend the workflow (same as sleep suspension)
  │         UPDATE workflows SET status = 'SUSPENDED', locked_by = NULL
  │
  │         LATER: engine.signal("order-123", "approval_needed", true) is called
  │                → INSERT INTO inbox (workflow_id, event_type, event_name, payload)
  │                → Recovery path picks up the workflow
  │                → Replays journal → at this seq, finds the signal in inbox
  │                → Completes the signal entry → continues
  │
  └─ (The external signal delivery path is described in Section 9)
```

---

## 4. Journal System

### What the Journal Is

The journal is an ordered list of entries associated with one workflow execution. It is the source of truth for what the workflow has done. Every entry records:

- **seq**: Position in the sequence (0, 1, 2, ...)
- **entry_type**: What kind of operation (run, sleep, signal, child, side_effect, version)
- **step_name**: Human-readable label
- **started_at**: When execution of this step began
- **completed_at**: When it finished (NULL = in-progress or waiting)
- **output**: Serialized result (if successful)
- **error**: Serialized error (if failed)
- **metadata**: Type-specific data (timer deadline, child workflow ID, etc.)
- **trace_context**: OpenTelemetry W3C trace context

### Journal Lifecycle

```
New workflow:
  journal = []

Step 1 executes:
  journal = [
    {seq:0, type:run, name:"validate", started_at:T0, completed_at:T1, output:...}
  ]

Step 2 executes:
  journal = [
    {seq:0, type:run, name:"validate", started_at:T0, completed_at:T1, output:...},
    {seq:1, type:run, name:"charge", started_at:T2, completed_at:T3, output:...}
  ]

Step 3 starts but process crashes:
  journal = [
    {seq:0, type:run, name:"validate", started_at:T0, completed_at:T1, output:...},
    {seq:1, type:run, name:"charge", started_at:T2, completed_at:T3, output:...},
    {seq:2, type:run, name:"ship", started_at:T4, completed_at:NULL}  ← incomplete
  ]

On recovery, replay reaches seq:2, sees completed_at=NULL, re-executes "ship":
  journal = [
    {seq:0, type:run, name:"validate", started_at:T0, completed_at:T1, output:...},
    {seq:1, type:run, name:"charge", started_at:T2, completed_at:T3, output:...},
    {seq:2, type:run, name:"ship", started_at:T4, completed_at:T5, output:...}  ← now complete
  ]
```

### Journal Write Path

Every journal mutation goes through the single write connection:

```
1. ctx.run() is called
2. Ctx builds a JournalEntry struct
3. Ctx calls backend.append_journal_entry(workflow_id, entry)
4. Backend acquires write connection mutex
5. Backend executes:
   INSERT INTO journal (workflow_id, seq, entry_type, step_name, started_at, ...)
   VALUES (?, ?, ?, ?, ?, ...)
6. SQLite WAL writes the data
7. Write connection mutex is released
8. The operation closure executes
9. Ctx calls backend.update_journal_entry(workflow_id, seq, {completed_at, output/error})
10. Same write path as above
```

### Journal Read Path

Journal reads happen on the read connection pool (not blocking writes):

```
1. Worker needs to replay workflow "order-123"
2. Worker calls backend.load_journal("order-123", after_seq=None)
3. Backend picks a read connection from the pool
4. Backend executes:
   SELECT seq, entry_type, step_name, started_at, completed_at, output, error, metadata
   FROM journal WHERE workflow_id = ? ORDER BY seq ASC
5. Results are deserialized into Vec<JournalEntry>
6. Read connection is returned to pool
7. Worker uses the Vec for replay
```

---

## 5. Replay Mechanics

### The Full Replay Algorithm

When a workflow needs to resume (after crash, timer fire, signal delivery):

```
replay_and_resume(workflow_id):
  │
  ├─ 1. Load workflow record
  │     SELECT * FROM workflows WHERE id = workflow_id
  │
  ├─ 2. Load snapshot (if exists)
  │     snapshot_data = workflows.snapshot
  │     snapshot_seq = workflows.snapshot_seq
  │
  ├─ 3. Load journal
  │     if snapshot exists:
  │       entries = SELECT * FROM journal WHERE workflow_id = ? AND seq > snapshot_seq ORDER BY seq
  │     else:
  │       entries = SELECT * FROM journal WHERE workflow_id = ? ORDER BY seq
  │
  ├─ 4. Deserialize workflow input
  │     input = deserialize(workflows.input)
  │
  ├─ 5. Create Ctx with journal loaded
  │     ctx = Ctx {
  │       journal: entries,
  │       replay_cursor: 0,
  │       step_counter: snapshot_seq.unwrap_or(0),
  │       is_replaying: true,
  │       ...
  │     }
  │
  ├─ 6. Re-execute the workflow function
  │     result = registered_workflows["process_order"](ctx, input).await
  │     │
  │     │  During execution, the workflow calls ctx.run(), ctx.sleep(), etc.
  │     │  Each call checks the journal:
  │     │
  │     │  ctx.run("validate", ...) → seq=0 → journal has entry → return cached → SKIP
  │     │  ctx.run("charge", ...)   → seq=1 → journal has entry → return cached → SKIP
  │     │  ctx.run("ship", ...)     → seq=2 → journal entry incomplete → RE-EXECUTE
  │     │                                     (or no entry → FIRST EXECUTION)
  │     │
  │     │  From seq=2 onward, the workflow is executing LIVE.
  │     │  New journal entries are appended as steps complete.
  │     │
  │     └─ The boundary between replay and live execution is invisible
  │        to the workflow function. It sees no difference.
  │
  └─ 7. When the function returns, handle result (complete/fail workflow)
```

### What "Replay" Means Concretely

Replay is NOT loading serialized state. It is literally **re-executing the workflow function from the top**. The function runs the same Rust code. The difference is:

- During replay: `ctx.run("name", closure)` returns a cached result from the journal without calling the closure.
- During live execution: `ctx.run("name", closure)` calls the closure, records the result, and returns it.

The transition from replay to live is seamless. The workflow function doesn't know (and doesn't need to know) which mode it's in.

### Why Replay Works

Replay works because:

1. **The workflow function is deterministic.** Given the same input, it produces the same sequence of `ctx.run()` / `ctx.sleep()` / `ctx.signal()` calls in the same order.
2. **Side effects are isolated in closures.** The closures passed to `ctx.run()` are the only place where non-deterministic operations happen.
3. **Each step's result is recorded.** The journal entry at position N always corresponds to the Nth `ctx.*` call.
4. **Results are returned, not re-executed.** During replay, the closure is never called. The recorded result is returned directly.

### What Breaks Replay (Non-Determinism)

If the workflow code changes between runs such that the sequence of `ctx.*` calls is different, replay breaks:

```
Original execution:
  seq 0: ctx.run("step_a", ...)
  seq 1: ctx.run("step_b", ...)
  seq 2: ctx.run("step_c", ...)

Modified code (step_b removed):
  seq 0: ctx.run("step_a", ...)  → replays fine (matches journal[0])
  seq 1: ctx.run("step_c", ...)  → ERROR: journal[1] is "step_b" but code says "step_c"
                                    NonDeterminism error raised
```

This is detected by comparing `entry_type` and `step_name` during replay validation.

### Replay Performance

- Journal entries after the snapshot point are loaded in a single query (clustered `WITHOUT ROWID` index).
- Replay of 100 completed steps: ~1-5ms (just deserialization + memory allocation, no I/O per step).
- Replay of 1000 completed steps: ~10-50ms (with snapshot, only the tail is replayed).
- No network calls, no closure execution during replay. Pure in-memory data return.

---

## 6. Step Counter and Determinism Validation

### How the Step Counter Works

The step counter is a `u64` that starts at 0 (or at `snapshot_seq` if a snapshot exists) and increments by 1 for every `ctx.*` call:

```
ctx.run("a", ...)    → step_counter = 0, then becomes 1
ctx.run("b", ...)    → step_counter = 1, then becomes 2
ctx.sleep(30s)       → step_counter = 2, then becomes 3
ctx.signal("x")      → step_counter = 3, then becomes 4
ctx.run("c", ...)    → step_counter = 4, then becomes 5
```

The step counter value IS the `seq` field in the journal. It is the primary key for looking up journal entries during replay.

### Why Order Matters

The counter increments in the order that `ctx.*` calls are made. This means:

- **Conditional steps change the sequence.** If an `if` branch adds or removes a `ctx.run()` call, subsequent sequence numbers shift.
- **Loops change the sequence.** Each iteration of a loop that contains `ctx.run()` increments the counter.
- **This is by design.** The sequence must match exactly between original execution and replay.

### Validation During Replay

When `ctx.run("charge_payment", ...)` is called at step_counter=3 and we're replaying:

```
let expected = &self.journal[3];

// Check 1: entry type matches
if expected.entry_type != "run" {
    return Err(NonDeterminism {
        seq: 3,
        expected: format!("{}({})", expected.entry_type, expected.step_name),
        actual: "run(charge_payment)",
        hint: "The workflow code has changed. Use ctx.version() to handle evolution."
    });
}

// Check 2: step name matches (warning, not error, for flexibility)
if expected.step_name != Some("charge_payment") {
    warn!("Step name mismatch at seq {}: expected {:?}, got 'charge_payment'",
          3, expected.step_name);
    // This is a warning, not an error, because step names are for debugging
    // and renaming a step shouldn't break replay.
    // Only entry_type is strictly validated.
}
```

The entry_type validation is strict (mismatch = error). The step_name validation is a warning (mismatch = log warning, continue). This allows renaming steps without breaking in-flight workflows.

---

## 7. Storage Layer Internals

### Connection Architecture

```
┌────────────────────────────────────────────────┐
│                  SqliteBackend                  │
│                                                │
│  ┌──────────────────────────┐                  │
│  │ Write Connection         │                  │
│  │ ┌──────────────────────┐ │                  │
│  │ │ tokio::sync::Mutex   │ │  Only one write  │
│  │ │ <tokio_rusqlite::    │ │  at a time       │
│  │ │  Connection>         │ │                  │
│  │ └──────────────────────┘ │                  │
│  └──────────────────────────┘                  │
│                                                │
│  ┌──────────────────────────┐                  │
│  │ Read Pool (4-8 conns)    │                  │
│  │ ┌────┐ ┌────┐ ┌────┐    │  Concurrent      │
│  │ │ R1 │ │ R2 │ │ R3 │ .. │  reads OK        │
│  │ └────┘ └────┘ └────┘    │                  │
│  └──────────────────────────┘                  │
└────────────────────────────────────────────────┘
```

### How Writes Work

All writes go through the single write connection, serialized by a Mutex:

```
backend.append_journal_entry(workflow_id, entry):
  │
  ├─ 1. Acquire write mutex
  │     let conn = self.write_conn.lock().await;
  │
  ├─ 2. Call into rusqlite on its background thread
  │     conn.call(|conn| {
  │       conn.execute(
  │         "INSERT INTO journal (...) VALUES (?1, ?2, ...)",
  │         params![workflow_id, entry.seq, ...]
  │       )?;
  │       Ok(())
  │     }).await?;
  │
  ├─ 3. Release write mutex (automatic on drop)
  │
  └─ 4. Return Ok(())
```

`tokio-rusqlite` runs the actual SQLite operations on a dedicated OS thread (not a tokio task), preventing blocking the async runtime. The `.call()` method sends a closure to that thread and returns a future that resolves when the closure completes.

### How Reads Work

Reads use the connection pool and never block writes:

```
backend.load_journal(workflow_id, after_seq):
  │
  ├─ 1. Get a read connection from pool
  │     let conn = self.read_pool.get().await?;
  │
  ├─ 2. Execute query on background thread
  │     conn.call(|conn| {
  │       let mut stmt = conn.prepare_cached(
  │         "SELECT ... FROM journal WHERE workflow_id = ?1 AND seq > ?2 ORDER BY seq"
  │       )?;
  │       let entries = stmt.query_map(params![workflow_id, after_seq], |row| {
  │         Ok(JournalEntry { ... })
  │       })?.collect()?;
  │       Ok(entries)
  │     }).await?;
  │
  └─ 3. Return entries (read connection automatically returned to pool)
```

### Write Batching

For operations that produce multiple writes (e.g., completing a step + updating workflow status), we batch them in a single transaction:

```
backend.complete_step_and_update_workflow(workflow_id, seq, output, status):
  conn.call(|conn| {
    let tx = conn.transaction()?;
    tx.execute("UPDATE journal SET completed_at=?3, output=?4 WHERE workflow_id=?1 AND seq=?2",
               params![workflow_id, seq, now, output])?;
    tx.execute("UPDATE workflows SET updated_at=?2, status=?3 WHERE id=?1",
               params![workflow_id, now, status])?;
    tx.commit()?;
    Ok(())
  }).await?;
```

This is a single fsync instead of two, roughly doubling throughput for these combined operations.

### Schema Migration

On first connection, the backend checks for the existence of tables and runs migrations:

```
conn.call(|conn| {
    let version: i32 = conn.query_row(
        "PRAGMA user_version", [], |r| r.get(0)
    )?;

    if version < 1 {
        conn.execute_batch(SCHEMA_V1)?;  // CREATE TABLE workflows, journal, inbox, timers
        conn.execute("PRAGMA user_version = 1", [])?;
    }
    if version < 2 {
        conn.execute_batch(SCHEMA_V2)?;  // ALTER TABLE or new tables
        conn.execute("PRAGMA user_version = 2", [])?;
    }
    Ok(())
}).await?;
```

SQLite's `PRAGMA user_version` is an integer stored in the database header -- perfect for tracking schema versions.

---

## 8. Timer System

### Components

The timer system has three parts:

1. **Timer table** in SQLite (`timers`)
2. **Timer polling loop** (background tokio task)
3. **Resume path** (wakes up suspended workflows)

### Timer Creation (When `ctx.sleep()` is Called)

```
ctx.sleep(Duration::from_secs(3600)):
  │
  ├─ Insert journal entry (type: "sleep", metadata: {fire_at})
  ├─ Insert timer row:
  │   INSERT INTO timers (workflow_id, seq, fire_at, fired)
  │   VALUES ("order-123", 5, epoch_ms + 3600000, 0)
  └─ Suspend workflow
```

### Timer Polling Loop

```
loop:
  │
  ├─ sleep(timer_poll_interval)  // default 1 second
  │
  ├─ Query due timers:
  │   SELECT id, workflow_id, seq FROM timers
  │   WHERE fired = 0 AND fire_at <= current_epoch_ms
  │   LIMIT 100
  │
  ├─ For each due timer:
  │   │
  │   ├─ Mark as fired:
  │   │   UPDATE timers SET fired = 1 WHERE id = ?
  │   │
  │   ├─ Complete the journal entry:
  │   │   UPDATE journal SET completed_at = now()
  │   │   WHERE workflow_id = ? AND seq = ?
  │   │
  │   └─ Submit workflow for resume:
  │       resume_queue.send(workflow_id)
  │
  └─ (back to top of loop)
```

### Timer Resume Path

When the timer polling loop submits a workflow for resume:

```
resume_workflow(workflow_id):
  │
  ├─ 1. Try to acquire lock
  │     UPDATE workflows SET locked_by = worker_id, lock_expires_at = now + TTL
  │     WHERE id = ? AND (locked_by IS NULL OR lock_expires_at < now)
  │     If lock fails: another worker already picked it up, skip.
  │
  ├─ 2. Update status
  │     UPDATE workflows SET status = 'RUNNING'
  │
  ├─ 3. Submit to worker pool
  │     The worker will:
  │     - Load journal
  │     - Re-execute workflow function
  │     - Replay all completed steps (including the now-completed sleep)
  │     - Continue live execution after the sleep point
  │
  └─ The workflow continues as if it was never suspended
```

### What If the Engine Was Down When the Timer Should Have Fired?

No problem. The timer row is still in the database with `fired = 0`. On the next engine startup:

1. Recovery manager finds the workflow with status `SUSPENDED`.
2. Timer polling loop finds the due timer (fire_at is in the past).
3. Timer is immediately fired.
4. Workflow is resumed.

The timer may fire late, but it will never be missed.

### Timer Precision

Timer precision is bounded by `timer_poll_interval` (default 1 second). A timer with `fire_at = T` will fire at some point between `T` and `T + poll_interval`. For most workflow use cases (minutes, hours, days), 1-second precision is more than sufficient.

---

## 9. Signal System

### How External Signal Delivery Works

When someone calls `engine.signal("order-123", "approval_needed", true)`:

```
engine.signal("order-123", "approval_needed", true):
  │
  ├─ 1. Serialize the payload
  │     payload = serialize(true)  // MessagePack
  │
  ├─ 2. Insert into inbox
  │     INSERT INTO inbox (workflow_id, event_type, event_name, payload, created_at, consumed)
  │     VALUES ("order-123", "signal", "approval_needed", payload, now(), 0)
  │
  ├─ 3. Check if workflow is suspended waiting for this signal
  │     SELECT status FROM workflows WHERE id = "order-123"
  │     │
  │     ├─ Status = SUSPENDED:
  │     │   The workflow is waiting. Submit it for resume.
  │     │   resume_queue.send("order-123")
  │     │
  │     ├─ Status = RUNNING:
  │     │   The workflow hasn't reached the signal point yet.
  │     │   The signal sits in the inbox. When the workflow eventually
  │     │   calls ctx.signal("approval_needed"), it will find it there.
  │     │
  │     └─ Status = COMPLETED/FAILED:
  │         The signal arrived too late. Log a warning.
  │         The inbox entry remains but will never be consumed.
  │
  └─ 4. Return Ok(())
```

### Signal Consumption During Workflow Execution

When the workflow calls `ctx.signal("approval_needed")`:

```
ctx.signal::<bool>("approval_needed"):
  │
  ├─ 1. Increment step counter (seq = N)
  │
  ├─ 2. Replay check (if replaying)
  │     If journal[N] exists and is completed: return cached payload
  │
  ├─ 3. Record signal-wait entry in journal
  │     INSERT INTO journal (workflow_id, seq, entry_type, step_name, started_at)
  │     VALUES ("order-123", N, "signal", "approval_needed", now())
  │
  ├─ 4. Poll inbox for matching signal
  │     SELECT id, payload FROM inbox
  │     WHERE workflow_id = "order-123"
  │       AND event_type = "signal"
  │       AND event_name = "approval_needed"
  │       AND consumed = 0
  │     ORDER BY id ASC  -- FIFO
  │     LIMIT 1
  │     │
  │     ├─ Found:
  │     │   UPDATE inbox SET consumed = 1 WHERE id = ?
  │     │   UPDATE journal SET completed_at=now(), output=payload WHERE workflow_id=? AND seq=N
  │     │   return Ok(deserialize(payload))
  │     │
  │     └─ Not found:
  │         Suspend workflow (same as timer suspension)
  │         The workflow will be resumed when a signal arrives (see above)
  │
  └─ Signal delivery is FIFO per (workflow_id, event_name)
```

### Signal Buffering

Signals can arrive before the workflow reaches the `ctx.signal()` call:

```
Timeline:
  T0: engine.signal("order-123", "approval", true)   ← signal arrives
  T1: workflow starts, calls ctx.run("validate", ...)
  T2: workflow calls ctx.signal("approval")            ← finds buffered signal
```

This works because the signal is stored in the inbox. When the workflow reaches `ctx.signal()`, it polls the inbox and finds the already-delivered signal. No suspension needed.

### Multiple Signals with the Same Name

If multiple signals arrive for the same name, they are consumed in FIFO order:

```
engine.signal("wf", "event", "first")   → inbox id=1
engine.signal("wf", "event", "second")  → inbox id=2

ctx.signal("event")  → consumes id=1, returns "first"
ctx.signal("event")  → consumes id=2, returns "second"
```

---

## 10. Child Workflows

### How `ctx.child()` Works

```
ctx.child("sub-task-1", |ctx| async { sub_workflow(ctx, data).await })
  │
  ├─ 1. Increment step counter (seq = N)
  │
  ├─ 2. Replay check
  │     If journal[N] exists and is completed: return cached child result
  │
  ├─ 3. Record child-workflow entry in journal
  │     INSERT INTO journal (workflow_id, seq, entry_type, step_name, started_at, metadata)
  │     VALUES ("parent-wf", N, "child", "sub-task-1", now(), {child_id: "sub-task-1"})
  │
  ├─ 4. Start the child workflow
  │     INSERT INTO workflows (id, run_id, name, status, parent_id, input, ...)
  │     VALUES ("sub-task-1", uuid(), "sub_workflow", "PENDING", "parent-wf", ...)
  │     │
  │     └─ Submit child to worker pool for execution
  │
  ├─ 5. Wait for child completion
  │     The parent workflow suspends (like a signal wait).
  │     It waits for a "child_completed" event in its inbox.
  │     │
  │     └─ UPDATE workflows SET status = 'SUSPENDED' WHERE id = "parent-wf"
  │
  ├─ CHILD EXECUTES INDEPENDENTLY
  │     The child runs on its own worker with its own journal.
  │     It may itself suspend, resume, crash, and replay.
  │
  ├─ 6. Child completes
  │     When the child workflow finishes:
  │     - UPDATE workflows SET status='COMPLETED', output=... WHERE id = "sub-task-1"
  │     - INSERT INTO inbox (workflow_id, event_type, event_name, payload)
  │       VALUES ("parent-wf", "child_completed", "sub-task-1", child_output)
  │     - Submit parent for resume
  │
  └─ 7. Parent resumes
        The parent replays its journal, reaches the child step,
        finds the "child_completed" event in its inbox,
        completes the journal entry with the child's result,
        and continues execution.
```

### Child Workflow Failure

If the child fails:
- The child's workflow status is set to `FAILED`.
- A "child_completed" inbox event is sent to the parent with the error.
- The parent receives the error from `ctx.child()` as an `Err(...)`.
- The parent can handle it (retry, compensate, propagate).

### Child Workflow Cancellation

If the parent is cancelled:
- The parent's cancellation handler checks for active children.
- Each active child receives a cancellation signal.
- Children handle cancellation independently (they may also have children).
- This is a tree of cancellations.

---

## 11. Continue-as-New

### What It Is

Continue-as-new restarts a workflow with a fresh journal while carrying forward state. This is the solution for unbounded loops (agent loops, polling workflows) that would otherwise accumulate unlimited journal entries.

### How It Works

```
ctx.continue_as_new(new_input)
  │
  ├─ 1. This is a special return from the workflow function.
  │     It does NOT mean "call continue_as_new and then keep going."
  │     It means "stop here, restart with new input."
  │
  ├─ 2. The engine handles it:
  │     BEGIN TRANSACTION;
  │       -- Delete old journal
  │       DELETE FROM journal WHERE workflow_id = "wf-123";
  │
  │       -- Delete old timers
  │       DELETE FROM timers WHERE workflow_id = "wf-123";
  │
  │       -- Delete old inbox (unconsumed signals are lost)
  │       DELETE FROM inbox WHERE workflow_id = "wf-123" AND consumed = 0;
  │
  │       -- Reset workflow with new run_id and input
  │       UPDATE workflows SET
  │         run_id = new_uuid(),
  │         status = 'PENDING',
  │         input = serialize(new_input),
  │         output = NULL,
  │         error = NULL,
  │         snapshot = NULL,
  │         snapshot_seq = NULL,
  │         updated_at = now(),
  │         completed_at = NULL;
  │     COMMIT;
  │
  ├─ 3. Submit for immediate execution
  │     The workflow starts fresh with the new input and an empty journal.
  │     It's as if start_workflow was called again, but with the same workflow_id.
  │
  └─ 4. From the outside, the workflow_id remains the same.
        WorkflowHandle holders see continuous execution.
```

### When to Use It

```rust
#[durable]
async fn polling_agent(ctx: &Ctx, mut state: AgentState) -> Result<Output> {
    for i in 0..100 {  // max 100 iterations per run
        state = ctx.run(&format!("step_{i}"), || do_work(&state)).await?;
        if state.is_done() {
            return Ok(state.into_output());
        }
    }
    // Not done after 100 steps. Restart with fresh journal.
    // The state carries forward; the journal resets.
    ctx.continue_as_new(state).await
}
```

Without continue-as-new, this loop would accumulate 100+ journal entries per run. With it, the journal stays bounded at ~100 entries.

---

## 12. Snapshots and Compaction

### What Snapshots Do

A snapshot captures the workflow's logical state at a specific journal sequence number. On replay, the engine loads the snapshot and replays only journal entries after the snapshot point, reducing replay time.

### How Snapshots Work

```
Workflow has 500 journal entries. Replay takes ~50ms.

Take snapshot at seq=450:
  UPDATE workflows SET
    snapshot = serialize(workflow_state_at_seq_450),
    snapshot_seq = 450

On next replay:
  - Load snapshot (workflow state at seq 450)
  - Load journal entries WHERE seq > 450 (only 50 entries)
  - Replay 50 entries instead of 500
  - Replay time: ~5ms instead of ~50ms
```

### Automatic vs Manual Snapshots

**Automatic** (recommended): The engine takes a snapshot every N steps (configurable, default 100):

```
After every step completion:
  if self.step_counter % SNAPSHOT_INTERVAL == 0 {
    // The "state" here is not the workflow function's local variables.
    // It's the accumulated results of all ctx.run() calls, represented
    // by the journal itself. The snapshot is a serialized copy of the
    // journal entries up to this point.
    backend.save_snapshot(workflow_id, step_counter, serialize_journal_prefix())
  }
```

**Manual**: The workflow explicitly provides its state for snapshotting. This requires the workflow to pass serializable state to `ctx.snapshot()`, which is more complex for users.

### Compaction (Optional)

After taking a snapshot, old journal entries can be deleted:

```
DELETE FROM journal WHERE workflow_id = ? AND seq <= snapshot_seq
```

This saves disk space but means you can no longer inspect the full history. Compaction is optional and configurable.

---

## 13. Locking and Concurrency

### Why Locking Is Needed

A workflow must execute on exactly one worker at a time. Without locking:
- Two workers could replay the same workflow simultaneously.
- Both would re-execute the incomplete step.
- Both would try to record results, causing duplicates.

### How Locking Works

```
Acquire lock:
  UPDATE workflows
  SET locked_by = 'worker-abc-123',
      lock_expires_at = current_epoch_ms + 30000  -- 30 second TTL
  WHERE id = 'order-123'
    AND (locked_by IS NULL OR lock_expires_at < current_epoch_ms)
  RETURNING id;

  If RETURNING returns a row: lock acquired.
  If RETURNING returns nothing: lock held by another worker, skip.

Release lock:
  UPDATE workflows
  SET locked_by = NULL, lock_expires_at = NULL
  WHERE id = 'order-123' AND locked_by = 'worker-abc-123';

Renew lock (heartbeat during long steps):
  UPDATE workflows
  SET lock_expires_at = current_epoch_ms + 30000
  WHERE id = 'order-123' AND locked_by = 'worker-abc-123';
```

### Lock TTL

The TTL (default 30 seconds) serves as a crash detector. If a worker crashes while holding a lock:
- The lock is never explicitly released.
- After 30 seconds, the lock expires.
- Another worker (or the recovery manager) can acquire it.

### Lock Renewal

For steps that take longer than the TTL (e.g., a 60-second API call), the worker renews the lock:

```
async fn execute_with_lock_renewal(ctx, operation):
  let renewal_task = tokio::spawn(async {
    loop {
      tokio::time::sleep(TTL / 2).await;  // renew at 50% of TTL
      backend.renew_lock(workflow_id, worker_id).await;
    }
  });

  let result = operation.await;
  renewal_task.abort();
  result
```

---

## 14. Cancellation

### Cancellation Flow

```
engine.cancel("order-123"):
  │
  ├─ 1. Record cancellation intent
  │     UPDATE workflows SET status = 'CANCELLING' WHERE id = "order-123"
  │
  ├─ 2. If workflow is SUSPENDED:
  │     │
  │     ├─ Insert a cancellation event into inbox
  │     │   INSERT INTO inbox (workflow_id, event_type, payload)
  │     │   VALUES ("order-123", "cancellation", NULL)
  │     │
  │     └─ Submit for resume
  │         The workflow will replay, reach the suspension point,
  │         and find the cancellation event instead of (or alongside)
  │         the expected signal/timer. The cancellation is raised as
  │         a CancellationError.
  │
  ├─ 3. If workflow is RUNNING:
  │     │
  │     └─ Signal the CancellationToken
  │         The in-memory CancellationToken is cancelled.
  │         The workflow function sees this via tokio::select!:
  │
  │         tokio::select! {
  │           result = workflow_fn() => { handle result }
  │           _ = cancellation_token.cancelled() => {
  │             record Cancelled journal entry
  │             return Err(Cancelled)
  │           }
  │         }
  │
  └─ 4. Cleanup
        UPDATE workflows SET status = 'CANCELLED', completed_at = now(), locked_by = NULL
        Cancel any active child workflows (recursive)
        Mark pending timers as fired (cleanup)
```

### Cancellation Safety

When a workflow is cancelled mid-step:
- The current step may or may not have completed.
- If the step completed and the result was recorded: it stays in the journal.
- If the step was in progress: its journal entry has `completed_at = NULL`.
- On any future recovery, this incomplete step would be re-executed.
- But since the workflow status is `CANCELLED`, recovery skips it entirely.

---

## 15. Error Handling and Retry Internals

### How Retries Work Inside `ctx.run_with_retry()`

```
ctx.run_with_retry("call_api", retry_policy, || async { api.call() })
  │
  ├─ 1. Increment step counter (seq = N)
  │
  ├─ 2. Replay check (same as ctx.run)
  │     If journal[N] completed: return cached result
  │
  ├─ 3. Record started entry in journal
  │
  ├─ 4. Retry loop
  │     for attempt in 1..=retry_policy.max_attempts {
  │       │
  │       ├─ Execute closure with panic catching
  │       │   result = catch_unwind(|| closure()).await
  │       │
  │       ├─ On success:
  │       │   Record output in journal
  │       │   return Ok(value)
  │       │
  │       ├─ On transient error (and attempts remaining):
  │       │   Log warning with attempt number
  │       │   Calculate backoff:
  │       │     delay = min(initial * multiplier^(attempt-1) + jitter, max_backoff)
  │       │   Sleep for delay (using tokio::time::sleep, NOT ctx.sleep)
  │       │   ← Note: retry sleeps are NOT durable. If the process crashes
  │       │     during a retry sleep, the step will be re-attempted from scratch
  │       │     on recovery. This is intentional -- retries are short-lived.
  │       │   Continue loop
  │       │
  │       ├─ On permanent error:
  │       │   Record error in journal
  │       │   return Err(error)
  │       │
  │       └─ On panic:
  │           Record panic as permanent error in journal
  │           return Err(Panic(msg))
  │     }
  │
  └─ 5. All attempts exhausted
        Record the last error in journal
        return Err(last_error)
```

### Important: Retries Are Not Journaled Individually

Each retry attempt is NOT a separate journal entry. The entire retry sequence (all attempts) maps to a single journal entry. The journal records the final outcome (success or failure after all retries).

Why: If we journaled each attempt, replay would need to re-execute the exact same sequence of failures, which is fragile and wasteful. Instead, the journal records "this step succeeded/failed" and the retry details are only in logs/traces.

### Error Classification

The engine doesn't try to classify errors itself. The user's error type must implement `ClassifyError`:

```rust
trait ClassifyError {
    fn is_transient(&self) -> bool;
}
```

If the user doesn't implement this, all errors are treated as permanent (no retry).

---

## 16. Version Markers

### How `ctx.version()` Works

```
ctx.version("add_fraud_check", min_version=1, max_version=2)
  │
  ├─ 1. Increment step counter (seq = N)
  │
  ├─ 2. Replay check
  │     if journal[N] exists:
  │       let recorded_version = deserialize(journal[N].output);
  │       if recorded_version < min_version:
  │         ERROR: version too old, workflow needs migration
  │       return recorded_version;
  │
  ├─ 3. First execution (no journal entry)
  │     Record max_version as the version marker:
  │     INSERT INTO journal (workflow_id, seq, entry_type, step_name, output)
  │     VALUES ("wf", N, "version", "add_fraud_check", serialize(2))
  │     return max_version (2)
  │
  └─ 4. The caller branches on the returned version:
        let v = ctx.version("add_fraud_check", 1, 2);
        if v >= 2 {
          ctx.run("fraud_check", || check_fraud()).await?;
        }
```

### Version Lifecycle

```
Day 1: Deploy v1 code (no version markers)
  Workflow A starts: journal = [{run:"validate"}, {run:"charge"}, {run:"ship"}]

Day 2: Deploy v2 code (adds fraud check with version marker)
  Workflow B starts: journal = [{run:"validate"}, {version:"add_fraud_check"→2}, {run:"fraud_check"}, {run:"charge"}, {run:"ship"}]
  Workflow A resumes: journal = [{run:"validate"}, ...] ← no version entry at seq 1
    ERROR: journal[1] is {run:"charge"} but code expects {version:"add_fraud_check"}

FIX: Add version marker BEFORE the existing steps:
  let v = ctx.version("add_fraud_check", 1, 2);
  // Old workflows: v=1 (from journal), skip fraud check
  // New workflows: v=2 (recorded), run fraud check

Day 3: All v1 workflows have completed
  Remove the version branch. The v=1 path is dead code.
```

---

## 17. Serialization Pipeline

### How Data Flows Through Serialization

```
User value (Rust struct)
  │
  ├─ 1. serde::Serialize → intermediate representation
  │
  ├─ 2. Format selection:
  │     - User-facing data (workflow input/output): MessagePack named fields
  │     - Internal data (journal metadata): MessagePack named fields
  │     - Trace context: JSON (human-readable)
  │
  ├─ 3. Format byte prefix:
  │     let mut buf = vec![FORMAT_MSGPACK];  // 0x02
  │     rmp_serde::encode::write_named(&mut buf, &value)?;
  │
  ├─ 4. Storage:
  │     Stored as BLOB in SQLite
  │
  └─ On read: reverse the process
      let format = data[0];
      match format {
        0x01 => serde_json::from_slice(&data[1..]),
        0x02 => rmp_serde::from_slice(&data[1..]),
      }
```

### Why MessagePack with Named Fields

- **Named fields**: Keys are stored by name, not position. Adding a new field with `#[serde(default)]` is backward compatible. Removing a field is forward compatible (unknown fields are ignored).
- **Compact**: ~40-60% smaller than JSON.
- **Schema evolution**: A workflow started on engine v1.0 can be replayed on v1.5 if the struct has `#[serde(default)]` on new fields.

### When Serialization Happens

```
ctx.run("step", || async { compute() }):
  1. Before step: nothing serialized (input is a closure, not stored)
  2. After step: output is serialized → MessagePack → BLOB in journal.output
  3. On replay: BLOB → MessagePack → deserialized back to original type

engine.start_workflow(id, name, input):
  1. input is serialized → MessagePack → BLOB in workflows.input
  2. When worker executes: BLOB → MessagePack → deserialized to function parameter

engine.signal(id, name, value):
  1. value is serialized → MessagePack → BLOB in inbox.payload
  2. When consumed: BLOB → MessagePack → deserialized to signal type
```

---

## 18. Recovery Manager

### What Recovery Does

On engine startup, the recovery manager finds and resumes all workflows that were in progress when the engine last shut down (or crashed).

### Recovery Algorithm

```
recovery_manager.run():
  │
  ├─ 1. Find incomplete workflows
  │     SELECT id, name, status, snapshot_seq
  │     FROM workflows
  │     WHERE status IN ('PENDING', 'RUNNING', 'SUSPENDED')
  │       AND (locked_by IS NULL OR lock_expires_at < now)
  │     ORDER BY created_at ASC
  │     LIMIT recovery_batch_size  -- default 100
  │
  ├─ 2. For each workflow:
  │     │
  │     ├─ Status = PENDING:
  │     │   Workflow was created but never started executing.
  │     │   Submit to worker pool for initial execution.
  │     │
  │     ├─ Status = RUNNING:
  │     │   Workflow was mid-execution when the engine stopped.
  │     │   Submit to worker pool for replay + resume.
  │     │   The last incomplete step (if any) will be re-executed.
  │     │
  │     └─ Status = SUSPENDED:
  │         Workflow was waiting for a timer or signal.
  │         Check if the condition is now met:
  │         │
  │         ├─ Check timers: any due timers for this workflow?
  │         │   If yes: fire them, submit for resume.
  │         │
  │         ├─ Check inbox: any unconsumed signals?
  │         │   If yes: submit for resume.
  │         │
  │         └─ Neither: leave suspended. Timer poller will handle it later.
  │
  ├─ 3. If there are more incomplete workflows beyond the batch:
  │     Schedule another recovery batch after a short delay (100ms)
  │     This prevents overwhelming the worker pool on startup.
  │
  └─ 4. Recovery complete
        Log: "Recovered N workflows in Xms"
```

### Recovery Ordering

Workflows are recovered in `created_at` order (oldest first). This ensures that long-running workflows that were started days ago get priority over recently-started ones.

### Idempotency of Recovery

Recovery is idempotent. If the engine crashes during recovery:
- Some workflows may have been re-submitted and started replaying.
- Those workflows now have locks.
- On the next startup, recovery skips locked workflows (their lock hasn't expired yet).
- If the engine crashed hard enough that those workers died too, the locks expire and recovery picks them up again.

---

## 19. Worker Model

### Worker Pool Architecture

```
┌────────────────────────────────────────────┐
│              Engine                         │
│                                            │
│  ┌──────────────────────────────────────┐  │
│  │         Worker Pool                   │  │
│  │                                      │  │
│  │  ┌──────┐ ┌──────┐ ┌──────┐        │  │
│  │  │Task 1│ │Task 2│ │Task 3│ ...    │  │
│  │  │wf-A  │ │wf-B  │ │wf-C  │        │  │
│  │  └──────┘ └──────┘ └──────┘        │  │
│  │                                      │  │
│  │  Bounded by: worker_threads config   │  │
│  │  Default: 4 concurrent workflows     │  │
│  └──────────────────────────────────────┘  │
│                                            │
│  ┌──────────────────────────────────────┐  │
│  │       Submit Queue (channel)         │  │
│  │  Unbounded (or bounded with backpres)│  │
│  └──────────────────────────────────────┘  │
└────────────────────────────────────────────┘
```

### How Workers Execute Workflows

Each worker is a tokio task that:

1. Receives a workflow submission from the submit queue.
2. Loads the journal.
3. Creates `Ctx`.
4. Executes the workflow function.
5. Records the result.
6. Releases the lock.
7. Returns to the queue for the next workflow.

Workers are long-lived. They don't spawn a new task per workflow. Instead, they process workflows sequentially from the queue.

### Concurrency

- **Between workflows**: Multiple workers execute different workflows concurrently. Each workflow has its own journal, its own lock, no shared mutable state.
- **Within a workflow**: The workflow function is single-threaded. `ctx.run()` calls are sequential. There is no parallelism within a single workflow (unless using `ctx.child()` for concurrent child workflows).
- **Backend access**: Multiple workers read from the read pool concurrently. Writes are serialized through the write mutex.

### What Happens When All Workers Are Busy

New workflow submissions queue up in the submit queue. If the queue is bounded and full, `engine.start_workflow()` will block (backpressure). This prevents the engine from accepting more work than it can handle.

---

## 20. Deterministic Values

### `ctx.now()`

```
ctx.now():
  │
  ├─ 1. Increment step counter (seq = N)
  │
  ├─ 2. Replay check
  │     if journal[N] exists:
  │       return deserialize(journal[N].output) as DateTime<Utc>
  │
  ├─ 3. First execution
  │     let now = Utc::now();  // actual system clock
  │     Record in journal:
  │       INSERT INTO journal (workflow_id, seq, entry_type, step_name, output)
  │       VALUES (wf_id, N, "side_effect", "now", serialize(now))
  │     return now
  │
  └─ On replay: always returns the SAME timestamp that was recorded
      on the first execution. The system clock is NOT consulted.
```

### `ctx.random()`

```
ctx.random():
  │
  ├─ Same pattern as ctx.now()
  │  On first execution: generate a random u64, record it
  │  On replay: return the recorded value
  │
  └─ Implementation detail: uses a seeded PRNG internally,
     but the result is still journaled (not derived from seed)
     to ensure exact reproducibility regardless of PRNG version.
```

### `ctx.uuid()`

```
ctx.uuid():
  │
  ├─ Same pattern
  │  On first execution: Uuid::new_v4(), record it
  │  On replay: return the recorded UUID
  │
  └─ NEVER use Uuid::new_v4() directly in workflow code.
     Always use ctx.uuid(). Direct UUID generation produces
     different values on replay, breaking determinism.
```

### Why These Are Journal Entries

You might think: "Why not just seed a PRNG from the workflow_id and derive deterministic values without journaling?"

Because:
1. If the PRNG algorithm changes between versions, the values change.
2. If the number of `ctx.random()` calls changes (e.g., due to a code change), the values shift.
3. Journaling makes the values independent of the PRNG implementation and call order.

---

## 21. Workflow Registration

### How Registration Works

```rust
engine.register("process_order", process_order);
```

Internally, this stores a mapping from name to factory function:

```
registry: HashMap<String, WorkflowFactory>

where WorkflowFactory = fn(&Ctx, serde_json::Value) -> BoxFuture<Result<serde_json::Value>>
```

The factory function handles deserialization of input and serialization of output:

```
registry["process_order"] = |ctx, input_json| {
    Box::pin(async move {
        let order: Order = serde_json::from_value(input_json)?;
        let result = process_order(ctx, order).await?;
        Ok(serde_json::to_value(result)?)
    })
};
```

### Why String Names

Workflow functions are identified by string names, not types, because:
1. The name is stored in the database (`workflows.name`).
2. On recovery, the engine needs to look up the function by name to replay it.
3. String names are stable across refactoring (moving a function to a different module doesn't change its registered name).

### What Happens If a Registered Name Changes

If workflow "process_order_v1" was running and you rename the registration to "process_order_v2":
- On recovery, the engine looks up `workflows.name = "process_order_v1"` in the registry.
- It's not found.
- Recovery fails for that workflow with an error: "Unknown workflow type: process_order_v1".
- **Fix**: Keep the old name registered (pointing to the new function), or complete all in-flight workflows before renaming.

---

## 22. The #[durable] Macro Internals

### What the Macro Does (and Doesn't Do)

The `#[durable]` macro is intentionally minimal. It does NOT:
- Transform the async body
- Instrument individual await points
- Generate state machines
- Modify control flow

It DOES:
- Strip the `async` keyword from the function signature
- Wrap the body in `DURABLE_CTX.scope(ctx, async move { ... })`
- Generate a registration entry

### Why Minimal

The heavy lifting is done by `Ctx` at runtime:
- `ctx.run()` checks the journal
- `ctx.sleep()` manages timers
- `ctx.signal()` manages the inbox

The macro doesn't need to know about these. It just sets up the execution context.

### Macro Error Reporting

The macro validates at compile time:
- The function must be `async`
- The first parameter must be `&Ctx`
- The return type must implement `Serialize + DeserializeOwned`

If validation fails, the macro emits a clear error message pointing at the problematic code.

---

## 23. Saga and Compensation Internals

### How Compensations Are Tracked

Compensations are NOT a ferrite engine feature. They are a pattern implemented in user code using `ctx.run()`:

```
The workflow function itself tracks compensations:

let mut compensations = vec![];

let car = ctx.run("reserve_car", || reserve_car()).await?;
compensations.push(("cancel_car", car.id));

let hotel = ctx.run("reserve_hotel", || reserve_hotel()).await?;
compensations.push(("cancel_hotel", hotel.id));
```

If a step fails, the workflow runs compensations as regular `ctx.run()` calls:

```
for (name, id) in compensations.iter().rev() {
    ctx.run(name, || cancel(id)).await?;
}
```

### Why Compensations Work With Replay

On replay after a crash during compensation:
1. The workflow replays from the top.
2. It re-executes the reservation steps (from journal, skipped).
3. It reaches the failure point (from journal, the error is replayed).
4. It enters the compensation loop.
5. Already-completed compensations are replayed from journal (skipped).
6. Incomplete compensations are re-executed.

The key: compensations are just regular `ctx.run()` calls with unique names. The journal handles them like any other step.

---

## 24. AI Agent Integration Internals

### How LLM Call Journaling Works

An LLM call is just a `ctx.run()` whose closure calls the LLM API:

```
ctx.run("llm_call_3", || async {
    let response = openai.chat(messages).await?;
    Ok(response)
}).await?
```

On first execution:
- The closure runs. The LLM API is called. Response takes 2-5 seconds.
- The full response (including usage metadata) is serialized and stored in the journal.
- Token cost: charged for this call.

On replay:
- The closure is NOT called. The journaled response is returned.
- No API call. No tokens consumed. Instant return.

### Token Cost Tracking

The LLM response includes usage data. To track costs:

```
ctx.run_with_metadata("llm_call", |meta| async {
    let response = llm.chat(messages).await?;
    meta.set(LlmMetadata {
        model: "gpt-4o",
        prompt_tokens: response.usage.prompt_tokens,
        completion_tokens: response.usage.completion_tokens,
    });
    Ok(response.text)
}).await?
```

The metadata is stored in `journal.metadata` alongside the step output. It can be queried later for cost aggregation.

### Agent Loop Termination

Agent loops must terminate. The engine provides two mechanisms:

1. **Max iterations**: The workflow code enforces a loop limit.
2. **Continue-as-new**: After N iterations, restart with fresh journal + carried state.
3. **Max journal entries**: The engine warns (and optionally errors) if a workflow exceeds `max_journal_entries` (default 10,000).

---

## 25. Observability Internals

### Trace Context Lifecycle

```
Workflow starts:
  1. Create root span "workflow.execute"
  2. Capture OTel trace context → {traceparent: "00-<trace_id>-<span_id>-01"}
  3. Store in Ctx.trace_context

Each step:
  1. Create child span "workflow.step"
  2. The span inherits from the root span
  3. If the step is journaled, the trace context is stored in journal.trace_context

Workflow suspends (timer/signal):
  1. The trace context is already in the last journal entry
  2. The in-memory span ends
  3. The trace is "paused" -- Jaeger/Tempo shows the span ending here

Workflow resumes (possibly hours later, different process):
  1. Load last journal entry's trace_context
  2. Extract: restore_trace_context(entry.trace_context) → OTel Context
  3. Create new span "workflow.resume" with restored context as parent
  4. The trace continues with the SAME trace_id
  5. Jaeger/Tempo shows a gap between the original span and the resume span

Result:
  The entire workflow lifecycle (including hours of suspension) appears
  as a single distributed trace, enabling end-to-end debugging.
```

### Metrics Collection

Metrics are collected via counters/histograms in the engine runtime:

```
On workflow start:     increment ferrite_workflows_total{name="process_order"}
                       increment ferrite_workflows_active
On step complete:      observe ferrite_step_duration_seconds{step="charge"}
On workflow complete:  decrement ferrite_workflows_active
                       increment ferrite_workflows_completed{status="success"}
On journal write:      increment ferrite_journal_entries_total
On timer poll:         observe ferrite_timer_poll_duration_seconds
On backend operation:  observe ferrite_backend_operation_seconds{op="append_journal"}
```

---

## 26. Query Layer Internals

### How DataFusion Reads Workflow Data

```
User: SELECT * FROM workflow_instances WHERE status = 'FAILED'

  1. DataFusion parses the SQL into a logical plan
  2. The optimizer calls WorkflowTableProvider.supports_filters_pushdown()
     → status filter is reported as "Inexact" (we can partially handle it)
  3. DataFusion calls WorkflowTableProvider.scan(filters=[status='FAILED'])
  4. The scan() method creates a WorkflowExecutionPlan that:
     a. Converts the DataFusion filter to a SQL WHERE clause
     b. Queries SQLite: SELECT * FROM workflows WHERE status = 'FAILED'
     c. Converts rows to Arrow RecordBatches
     d. Returns them as a stream
  5. DataFusion applies any remaining filters (that weren't pushed down)
  6. Results are returned to the caller (or streamed via Flight SQL)
```

### How Arrow Flight SQL Serves Queries

```
BI tool connects to ferrite Flight SQL endpoint (gRPC on port 50051)

  1. Client sends GetFlightInfo with SQL query
     → ferrite plans the query with DataFusion
     → Returns FlightInfo with schema + ticket

  2. Client sends DoGet with the ticket
     → ferrite executes the query
     → Streams Arrow RecordBatches over gRPC
     → Client receives columnar data with zero serialization overhead

  3. The client (DBeaver, Tableau, custom dashboard) renders the results
```

### Why Arrow/DataFusion Instead of Direct SQL

- **DataFusion provides SQL parsing, planning, and optimization** without writing a SQL engine from scratch.
- **Arrow RecordBatches are the standard columnar format** for analytics. Clients can process them with zero-copy.
- **Flight SQL is a standard protocol** supported by BI tools. No custom client needed.
- **Filter pushdown** lets the engine push predicates to SQLite, avoiding loading all data into memory.

The query layer is purely additive -- it reads from the same SQLite tables that the engine writes to, using the read connection pool. It never modifies data.

---

## Appendix: Data Flow Diagrams

### Complete Lifecycle of a Workflow Step

```
ctx.run("charge_payment", || payment_service.charge(order))
  │
  │  ┌─ IS REPLAYING? ─────────────────────┐
  │  │                                       │
  │  │  YES                                  │  NO
  │  │  ├─ Load journal[seq]                 │  ├─ Append started entry to journal
  │  │  ├─ Validate entry_type               │  │    (SQLite write, ~0.1ms)
  │  │  ├─ If completed:                     │  ├─ Execute closure
  │  │  │   return deserialized output       │  │    (network call, 10ms-30s)
  │  │  │   (~0.01ms, no I/O)               │  ├─ Catch panics
  │  │  └─ If not completed:                 │  ├─ Update journal entry with result
  │  │      fall through to execution ───────┤  │    (SQLite write, ~0.1ms)
  │  │                                       │  ├─ Return result to workflow
  │  └───────────────────────────────────────┘  └─ Renew lock if needed
  │
  ▼
  Next step (step_counter incremented)
```

### Complete Lifecycle of a Workflow Suspension and Resume

```
ctx.sleep(1 hour)
  │
  ├─ Record sleep in journal
  ├─ Insert timer (fire_at = now + 1h)
  ├─ Set workflow status = SUSPENDED
  ├─ Release lock
  └─ Drop async task (workflow no longer in memory)

  ... 1 hour passes ...

Timer poller finds due timer
  │
  ├─ Mark timer as fired
  ├─ Complete journal sleep entry
  └─ Submit workflow_id to resume queue

Worker picks up resume
  │
  ├─ Acquire lock
  ├─ Load journal
  ├─ Re-execute workflow function from top
  ├─ Replay all steps (including sleep → journal says completed → skip)
  ├─ Continue live execution after sleep
  └─ ... workflow continues as normal ...
```

---

*This document covers the internals of ferrite as designed. Implementation may reveal edge cases and optimizations not covered here. Update this document as the implementation progresses.*
