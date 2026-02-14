# Task 10: Worker Model

**Phase**: 1 - Foundation
**Depends on**: 09 (Ctx type)
**Blocks**: 11 (Engine)
**Estimated size**: Medium PR

---

## Objective

Implement the worker pool that executes workflows. Workers receive workflow submissions, create `Ctx`, execute the workflow function, and record results.

## What to Implement

### `ferrite-core/src/worker.rs`

#### WorkerPool

```rust
pub struct WorkerPool {
    submit_tx: mpsc::Sender<WorkflowSubmission>,
    worker_handles: Vec<JoinHandle<()>>,
}
```

#### WorkflowSubmission

```rust
pub(crate) struct WorkflowSubmission {
    pub workflow_id: String,
    pub workflow_name: String,
    pub input: serde_json::Value,
    pub result_tx: Option<oneshot::Sender<Result<serde_json::Value>>>,
}
```

#### WorkflowRegistry

The registry maps workflow names to factory functions:

```rust
pub type WorkflowFactory = Box<
    dyn Fn(&Ctx, serde_json::Value) -> BoxFuture<'_, Result<serde_json::Value>>
        + Send + Sync + 'static
>;

pub struct WorkflowRegistry {
    factories: HashMap<String, Arc<WorkflowFactory>>,
}

impl WorkflowRegistry {
    pub fn register<F>(&mut self, name: &str, factory: F)
    where
        F: Fn(&Ctx, serde_json::Value) -> BoxFuture<'_, Result<serde_json::Value>>
            + Send + Sync + 'static,
    {
        self.factories.insert(name.to_string(), Arc::new(Box::new(factory)));
    }

    pub fn get(&self, name: &str) -> Option<Arc<WorkflowFactory>> {
        self.factories.get(name).cloned()
    }
}
```

#### Worker Loop

Each worker is a long-lived tokio task:

```rust
async fn worker_loop(
    worker_id: String,
    submit_rx: Arc<Mutex<mpsc::Receiver<WorkflowSubmission>>>,
    backend: Arc<dyn Backend>,
    registry: Arc<WorkflowRegistry>,
) {
    loop {
        // Wait for next submission
        let submission = {
            let mut rx = submit_rx.lock().await;
            match rx.recv().await {
                Some(s) => s,
                None => break, // channel closed, shutdown
            }
        };

        let result = execute_workflow(
            &worker_id,
            &submission,
            &backend,
            &registry,
        ).await;

        // Send result through oneshot channel (if caller is waiting)
        if let Some(tx) = submission.result_tx {
            let _ = tx.send(result);
        }
    }
}
```

#### Workflow Execution

```rust
async fn execute_workflow(
    worker_id: &str,
    submission: &WorkflowSubmission,
    backend: &Arc<dyn Backend>,
    registry: &WorkflowRegistry,
) -> Result<serde_json::Value> {
    let workflow_id = &submission.workflow_id;

    // 1. Look up workflow factory
    let factory = registry.get(&submission.workflow_name)
        .ok_or_else(|| DurableError::UnknownWorkflowType {
            name: submission.workflow_name.clone()
        })?;

    // 2. Load workflow record
    let workflow = backend.load_workflow(workflow_id).await?
        .ok_or_else(|| DurableError::WorkflowNotFound {
            id: workflow_id.clone()
        })?;

    // 3. Load journal (from snapshot point if available)
    let journal = JournalState::load(
        workflow_id,
        backend.as_ref(),
        workflow.snapshot_seq,
    ).await?;

    // 4. Create Ctx
    let ctx = Ctx::new(
        workflow_id.clone(),
        workflow.run_id.clone(),
        workflow.name.clone(),
        journal,
        backend.clone(),
    );

    // 5. Update status to RUNNING
    backend.update_workflow(workflow_id, WorkflowUpdate {
        status: Some(WorkflowStatus::Running),
        updated_at: Some(now_millis()),
        ..Default::default()
    }).await?;

    // 6. Execute the workflow function
    let result = factory(&ctx, submission.input.clone()).await;

    // 7. Record final result
    match &result {
        Ok(output) => {
            let output_bytes = serialize(output)?;
            backend.update_workflow(workflow_id, WorkflowUpdate {
                status: Some(WorkflowStatus::Completed),
                output: Some(&output_bytes),
                completed_at: Some(now_millis()),
                updated_at: Some(now_millis()),
                locked_by: Some(None),  // release lock
                lock_expires_at: Some(None),
                ..Default::default()
            }).await?;
        }
        Err(err) => {
            let error_bytes = serialize(&err.to_string())?;
            backend.update_workflow(workflow_id, WorkflowUpdate {
                status: Some(WorkflowStatus::Failed),
                error: Some(&error_bytes),
                completed_at: Some(now_millis()),
                updated_at: Some(now_millis()),
                locked_by: Some(None),
                lock_expires_at: Some(None),
                ..Default::default()
            }).await?;
        }
    }

    result
}
```

#### Pool Constructor

```rust
impl WorkerPool {
    pub fn new(
        num_workers: usize,
        backend: Arc<dyn Backend>,
        registry: Arc<WorkflowRegistry>,
    ) -> Self {
        let (tx, rx) = mpsc::channel(num_workers * 2);
        let rx = Arc::new(Mutex::new(rx));

        let mut handles = Vec::with_capacity(num_workers);
        for i in 0..num_workers {
            let worker_id = format!("worker-{i}");
            let rx = rx.clone();
            let backend = backend.clone();
            let registry = registry.clone();
            handles.push(tokio::spawn(worker_loop(worker_id, rx, backend, registry)));
        }

        Self {
            submit_tx: tx,
            worker_handles: handles,
        }
    }

    pub async fn submit(&self, submission: WorkflowSubmission) -> Result<()> {
        self.submit_tx.send(submission).await
            .map_err(|_| DurableError::Backend("worker pool shut down".into()))
    }

    pub async fn shutdown(self) {
        drop(self.submit_tx); // close the channel
        for handle in self.worker_handles {
            let _ = handle.await;
        }
    }
}
```

## Acceptance Criteria

- [ ] `WorkerPool` spawns the configured number of worker tasks
- [ ] Workers process submissions sequentially from the channel
- [ ] `WorkflowRegistry` maps names to factory functions
- [ ] `execute_workflow` loads journal, creates Ctx, runs function, records result
- [ ] Completed workflows have status=COMPLETED with serialized output
- [ ] Failed workflows have status=FAILED with serialized error
- [ ] Locks are released after workflow completion/failure
- [ ] `shutdown()` waits for all workers to finish
- [ ] Result is sent through the oneshot channel for `WorkflowHandle`
- [ ] Test: submit a workflow, receive result through oneshot channel
- [ ] Test: multiple concurrent workflows execute on different workers
