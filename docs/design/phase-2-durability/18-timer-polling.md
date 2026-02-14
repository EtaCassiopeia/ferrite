# Task 18: Timer Polling Loop and Resume Path

**Phase**: 2 - Durability Features
**Depends on**: 17 (Timer system)
**Blocks**: 25 (Continue-as-new), 31 (Saga example), 32 (Human-in-the-loop example)
**Estimated size**: Medium PR

---

## Objective

Implement the background timer polling loop that finds due timers and resumes suspended workflows. This completes the timer system started in Task 17. The poller runs as a background tokio task, periodically querying the `timers` table for timers whose `fire_at` has passed, marking them as fired, completing the corresponding journal sleep entry, and submitting the workflow for resume.

## What to Implement

### 1. Timer Polling Loop

The timer poller is a long-lived background tokio task spawned by `engine.start()`:

```
Timer Polling Loop (background tokio task):
  |
  loop:
    |
    +-- 1. Sleep for poll_interval (default 1 second)
    |     tokio::time::sleep(self.poll_interval).await
    |
    +-- 2. Query due timers
    |     SELECT id, workflow_id, seq FROM timers
    |     WHERE fired = 0 AND fire_at <= current_epoch_ms
    |     LIMIT 100
    |
    +-- 3. For each due timer:
    |     |
    |     +-- Mark timer as fired:
    |     |   UPDATE timers SET fired = 1 WHERE id = ?
    |     |
    |     +-- Complete the journal sleep entry:
    |     |   UPDATE journal SET completed_at = now()
    |     |   WHERE workflow_id = ? AND seq = ?
    |     |
    |     +-- Submit workflow for resume:
    |         resume_tx.send(workflow_id)
    |
    +-- 4. Back to top of loop
```

```rust
pub struct TimerPoller {
    backend: Arc<dyn Backend>,
    poll_interval: Duration,
    resume_tx: mpsc::Sender<String>,  // sends workflow_id for resume
    shutdown: CancellationToken,
}

impl TimerPoller {
    pub fn new(
        backend: Arc<dyn Backend>,
        poll_interval: Duration,
        resume_tx: mpsc::Sender<String>,
        shutdown: CancellationToken,
    ) -> Self {
        Self { backend, poll_interval, resume_tx, shutdown }
    }

    /// Start the polling loop as a background task. Returns the JoinHandle.
    pub fn start(self) -> JoinHandle<()> {
        tokio::spawn(async move {
            tracing::info!(
                interval_ms = self.poll_interval.as_millis(),
                "timer poller started"
            );
            self.run().await;
            tracing::info!("timer poller stopped");
        })
    }

    async fn run(&self) {
        loop {
            tokio::select! {
                _ = tokio::time::sleep(self.poll_interval) => {
                    if let Err(e) = self.poll_once().await {
                        tracing::error!(error = %e, "timer poll error");
                    }
                }
                _ = self.shutdown.cancelled() => {
                    break;
                }
            }
        }
    }

    async fn poll_once(&self) -> Result<()> {
        let now = now_millis();
        let due_timers = self.backend.poll_timers(now, 100).await?;

        if !due_timers.is_empty() {
            tracing::debug!(count = due_timers.len(), "found due timers");
        }

        for timer in due_timers {
            // Mark timer as fired
            self.backend.mark_timer_fired(timer.id).await?;

            // Complete the journal sleep entry
            let update = JournalEntryUpdate {
                completed_at: Some(now),
                output: None,
                error: None,
            };
            self.backend.update_journal_entry(
                &timer.workflow_id,
                timer.seq,
                update,
            ).await?;

            // Submit workflow for resume
            if let Err(e) = self.resume_tx.send(timer.workflow_id.clone()).await {
                tracing::error!(
                    workflow_id = %timer.workflow_id,
                    error = %e,
                    "failed to submit workflow for resume"
                );
            }

            tracing::info!(
                workflow_id = %timer.workflow_id,
                seq = timer.seq,
                "timer fired, workflow submitted for resume"
            );
        }

        Ok(())
    }
}
```

### 2. Resume Path

When a workflow ID arrives on the resume channel, the engine must:

```
resume_workflow(workflow_id):
  |
  +-- 1. Try to acquire lock
  |     UPDATE workflows SET locked_by = worker_id,
  |                          lock_expires_at = now + TTL,
  |                          status = 'RUNNING'
  |     WHERE id = ? AND (locked_by IS NULL OR lock_expires_at < now)
  |     If lock fails: another worker already picked it up, skip.
  |
  +-- 2. Submit to worker pool
  |     The worker will:
  |     - Load journal (all entries)
  |     - Re-execute workflow function from the top
  |     - Replay completed steps (cached results from journal)
  |     - The sleep step is now completed (journal entry has completed_at)
  |       so replay returns Ok(()) and the workflow continues past it
  |     - Execute live from the first step after the sleep
  |
  +-- 3. The workflow continues as if it was never suspended
```

```rust
pub struct ResumeHandler {
    backend: Arc<dyn Backend>,
    worker_pool: Arc<WorkerPool>,
    registry: Arc<WorkflowRegistry>,
    shutdown: CancellationToken,
}

impl ResumeHandler {
    /// Listen for resume requests and dispatch them to workers.
    pub async fn run(self, mut resume_rx: mpsc::Receiver<String>) {
        loop {
            tokio::select! {
                Some(workflow_id) = resume_rx.recv() => {
                    if let Err(e) = self.resume_workflow(&workflow_id).await {
                        tracing::error!(
                            workflow_id = %workflow_id,
                            error = %e,
                            "failed to resume workflow"
                        );
                    }
                }
                _ = self.shutdown.cancelled() => {
                    break;
                }
            }
        }
    }

    async fn resume_workflow(&self, workflow_id: &str) -> Result<()> {
        let worker_id = format!("resume-{}", Uuid::new_v4());
        let ttl_ms = 30_000u64;

        // Try to acquire lock
        let locked = self.backend.try_lock(workflow_id, &worker_id, ttl_ms).await?;
        if !locked {
            tracing::debug!(
                workflow_id = %workflow_id,
                "could not acquire lock for resume, another worker has it"
            );
            return Ok(());
        }

        // Update status to RUNNING
        self.backend.update_workflow(workflow_id, WorkflowUpdate {
            status: Some(WorkflowStatus::Running),
            ..Default::default()
        }).await?;

        // Load workflow record to get name and input
        let workflow = self.backend.load_workflow(workflow_id).await?
            .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;

        // Deserialize input
        let input = match &workflow.input {
            Some(bytes) => deserialize(bytes)?,
            None => serde_json::Value::Null,
        };

        // Submit to worker pool (no result_tx -- nobody is waiting inline)
        let submission = WorkflowSubmission {
            workflow_id: workflow_id.to_string(),
            workflow_name: workflow.name.clone(),
            input,
            result_tx: None,
        };

        self.worker_pool.submit(submission).await?;

        tracing::info!(workflow_id = %workflow_id, "workflow resumed");
        Ok(())
    }
}
```

### 3. Integration with Engine

Update `engine.start()` to spawn the timer poller and resume handler:

```rust
impl Engine {
    pub async fn start(&mut self) -> Result<()> {
        // ... existing startup (worker pool, recovery) ...

        // Create resume channel
        let (resume_tx, resume_rx) = mpsc::channel::<String>(1000);

        // Start timer poller
        let timer_poller = TimerPoller::new(
            self.backend.clone(),
            self.config.timer_poll_interval,
            resume_tx.clone(),
            self.shutdown_token.clone(),
        );
        self.timer_poller_handle = Some(timer_poller.start());

        // Start resume handler
        let resume_handler = ResumeHandler {
            backend: self.backend.clone(),
            worker_pool: self.worker_pool.clone().unwrap(),
            registry: self.registry.clone(),
            shutdown: self.shutdown_token.clone(),
        };
        self.resume_handler_handle = Some(tokio::spawn(async move {
            resume_handler.run(resume_rx).await;
        }));

        // Store resume_tx for use by signal delivery (Task 20)
        self.resume_tx = Some(resume_tx);

        Ok(())
    }
}
```

Update `engine.shutdown()` to stop the timer poller:

```rust
impl Engine {
    pub async fn shutdown(&self) -> Result<()> {
        // Signal all background tasks to stop
        self.shutdown_token.cancel();

        // Wait for timer poller to finish
        if let Some(handle) = self.timer_poller_handle.take() {
            let _ = handle.await;
        }

        // Wait for resume handler to finish
        if let Some(handle) = self.resume_handler_handle.take() {
            let _ = handle.await;
        }

        // ... rest of shutdown ...
        Ok(())
    }
}
```

### 4. Data Flow Diagram

```
ctx.sleep(1 hour)
  |
  +-- Record sleep journal entry (seq=5, fire_at=T+3600s)
  +-- Insert timer row (workflow_id, seq=5, fire_at=T+3600s)
  +-- Set workflow status = SUSPENDED, release lock
  +-- Worker drops async task (workflow is now only in DB)

  ... 1 hour passes ...

Timer Poller (every 1s):
  |
  +-- SELECT from timers WHERE fired=0 AND fire_at <= now
  |   Found: (id=42, workflow_id="wf-1", seq=5)
  |
  +-- UPDATE timers SET fired=1 WHERE id=42
  +-- UPDATE journal SET completed_at=now WHERE workflow_id="wf-1" AND seq=5
  +-- resume_tx.send("wf-1")

Resume Handler:
  |
  +-- Receives "wf-1"
  +-- Acquire lock on "wf-1"
  +-- Set status = RUNNING
  +-- Load workflow record (name, input)
  +-- Submit to worker pool

Worker:
  |
  +-- Load journal: [run@0, run@1, ..., sleep@5(completed), ...]
  +-- Re-execute workflow function
  +-- Replay: run@0 -> cached, run@1 -> cached, ..., sleep@5 -> completed -> skip
  +-- Continue live execution after sleep
  +-- Workflow finishes normally
```

## Design Notes

- **Poll interval of 1 second is the default.** This means a timer with `fire_at = T` will fire between `T` and `T + 1s`. For most use cases (minutes, hours, days), this is more than sufficient. The interval is configurable for applications that need tighter precision.

- **Batch size of 100 per poll.** This prevents a single poll from processing thousands of timers (e.g., if the engine was down for a long time and many timers became due). Remaining timers will be picked up on the next poll cycle.

- **The resume channel is shared with signal delivery (Task 20).** Both timers and signals use the same channel to trigger workflow resumption. This simplifies the resume path.

- **No timer is ever missed.** If the engine is down when a timer should fire, the timer row remains in the database with `fired = 0`. On startup, the timer poller immediately finds it and fires it.

- **Lock acquisition on resume may fail.** This is expected if multiple pollers or signal deliveries try to resume the same workflow simultaneously. The first one to acquire the lock wins; others silently skip.

## Acceptance Criteria

- [ ] Timer poller starts as a background tokio task on `engine.start()`
- [ ] Timer poller queries `timers WHERE fired=0 AND fire_at <= now` every `poll_interval`
- [ ] Due timers are marked as `fired = 1`
- [ ] Journal sleep entries are completed (`completed_at` set) when timer fires
- [ ] Workflow IDs are submitted to the resume channel
- [ ] Resume handler acquires lock before resuming
- [ ] Resume handler skips workflows it cannot lock (another worker has them)
- [ ] Resumed workflows replay completed steps and continue past the sleep
- [ ] Timer poller stops cleanly on `engine.shutdown()`
- [ ] Resume handler stops cleanly on shutdown
- [ ] Overdue timers (fire_at far in the past) are fired immediately on poll
- [ ] Test: workflow sleeps, timer fires, workflow resumes and completes
- [ ] Test: engine stops while timer is pending, restarts, timer fires on next poll
- [ ] Test: multiple timers due simultaneously are all processed
- [ ] Test: timer poller handles backend errors gracefully (logs, continues)
