# Task 12: WorkflowHandle and Workflow Management

**Phase**: 1 - Foundation
**Depends on**: 11 (Engine lifecycle)
**Blocks**: 16 (Integration tests)
**Estimated size**: Medium PR

---

## Objective

Implement `engine.start_workflow()`, `WorkflowHandle`, and basic workflow management APIs (`status()`, `list_workflows()`).

## What to Implement

### `engine.start_workflow()`

```rust
impl Engine {
    pub async fn start_workflow<T, Input>(
        &self,
        id: &str,
        name: &str,
        input: Input,
    ) -> Result<WorkflowHandle<T>>
    where
        Input: Serialize + Send + 'static,
        T: DeserializeOwned + Send + 'static,
    {
        if !self.started.load(Ordering::SeqCst) {
            return Err(DurableError::Backend("engine not started".into()));
        }

        // 1. Validate workflow name is registered
        if self.registry.get(name).is_none() {
            return Err(DurableError::UnknownWorkflowType { name: name.to_string() });
        }

        // 2. Check if workflow already exists
        if let Some(existing) = self.backend.load_workflow(id).await? {
            if existing.status != WorkflowStatus::Completed
                && existing.status != WorkflowStatus::Failed
                && existing.status != WorkflowStatus::Cancelled
            {
                return Err(DurableError::WorkflowAlreadyExists { id: id.to_string() });
            }
        }

        // 3. Serialize input
        let input_bytes = serialize(&input)?;
        let input_json = serde_json::to_value(&input)
            .map_err(|e| DurableError::Serialization(e.to_string()))?;

        // 4. Create workflow record
        let run_id = Uuid::new_v4().to_string();
        let now = now_millis();
        let record = WorkflowRecord {
            id: id.to_string(),
            run_id,
            name: name.to_string(),
            status: WorkflowStatus::Pending,
            created_at: now,
            updated_at: now,
            completed_at: None,
            input: Some(input_bytes),
            output: None,
            error: None,
            parent_id: None,
            locked_by: None,
            lock_expires_at: None,
            snapshot: None,
            snapshot_seq: None,
        };
        self.backend.create_workflow(&record).await?;

        // 5. Create result channel
        let (result_tx, result_rx) = oneshot::channel();

        // 6. Submit to worker pool
        let submission = WorkflowSubmission {
            workflow_id: id.to_string(),
            workflow_name: name.to_string(),
            input: input_json,
            result_tx: Some(result_tx),
        };
        self.worker_pool.as_ref().unwrap().submit(submission).await?;

        // 7. Return handle
        Ok(WorkflowHandle {
            workflow_id: id.to_string(),
            result_rx: Some(result_rx),
            backend: self.backend.clone(),
            _phantom: PhantomData,
        })
    }
}
```

### WorkflowHandle

```rust
pub struct WorkflowHandle<T> {
    workflow_id: String,
    result_rx: Option<oneshot::Receiver<Result<serde_json::Value>>>,
    backend: Arc<dyn Backend>,
    _phantom: PhantomData<T>,
}

impl<T: DeserializeOwned + Send + 'static> WorkflowHandle<T> {
    /// Wait for the workflow to complete and return its result.
    pub async fn result(mut self) -> Result<T> {
        let rx = self.result_rx.take()
            .ok_or_else(|| DurableError::Backend("result already consumed".into()))?;

        let json_result = rx.await
            .map_err(|_| DurableError::Backend("workflow dropped without completing".into()))??;

        serde_json::from_value(json_result)
            .map_err(|e| DurableError::Serialization(e.to_string()))
    }

    /// Get current status without waiting.
    pub async fn status(&self) -> Result<WorkflowStatus> {
        let record = self.backend.load_workflow(&self.workflow_id).await?
            .ok_or_else(|| DurableError::WorkflowNotFound {
                id: self.workflow_id.clone()
            })?;
        Ok(record.status)
    }

    /// Get the workflow ID.
    pub fn id(&self) -> &str {
        &self.workflow_id
    }
}
```

### Workflow Query APIs

```rust
impl Engine {
    /// Get the status of a workflow.
    pub async fn status(&self, id: &str) -> Result<WorkflowStatus> {
        let record = self.backend.load_workflow(id).await?
            .ok_or_else(|| DurableError::WorkflowNotFound { id: id.to_string() })?;
        Ok(record.status)
    }

    /// List workflows with optional filters.
    pub async fn list_workflows(&self) -> WorkflowListBuilder<'_> {
        WorkflowListBuilder {
            engine: self,
            filter: WorkflowFilter::default(),
        }
    }
}

pub struct WorkflowListBuilder<'a> {
    engine: &'a Engine,
    filter: WorkflowFilter,
}

impl<'a> WorkflowListBuilder<'a> {
    pub fn status(mut self, status: WorkflowStatus) -> Self {
        self.filter.status = Some(vec![status]);
        self
    }

    pub fn name(mut self, name: &str) -> Self {
        self.filter.name = Some(name.to_string());
        self
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.filter.limit = Some(limit);
        self
    }

    pub async fn execute(self) -> Result<Vec<WorkflowRecord>> {
        self.engine.backend.list_workflows(&self.filter).await
    }
}
```

## Acceptance Criteria

- [ ] `start_workflow()` creates a record, submits to pool, returns handle
- [ ] `start_workflow()` rejects unknown workflow names
- [ ] `start_workflow()` rejects duplicate active workflow IDs
- [ ] `WorkflowHandle::result()` waits for and returns the workflow result
- [ ] `WorkflowHandle::status()` returns current status from backend
- [ ] `engine.status()` queries workflow status
- [ ] `engine.list_workflows()` supports filtering and pagination
- [ ] Test: start workflow, await result, verify correctness
- [ ] Test: start duplicate workflow returns error
- [ ] Test: start unknown workflow type returns error
- [ ] Test: status() reflects workflow progress
