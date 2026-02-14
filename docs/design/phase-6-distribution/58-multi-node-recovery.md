# Task 58: Multi-Node Recovery

**Phase**: 6 - Distribution (Future)
**Depends on**: 56 (OpenRaft integration), 57 (Partitioned workflow routing)
**Blocks**: None (final distribution task)
**Estimated size**: X-Large PR

---

## Objective

Implement recovery across multiple nodes. When a node fails, its partitions are automatically reassigned to surviving nodes. The new partition owners run recovery for all workflows that belonged to the failed node, replaying journals and resuming execution. Fencing tokens and epoch-based leadership prevent split-brain scenarios where a stale node attempts to execute workflows it no longer owns.

## What to Implement

### `ferrite-core/src/recovery_distributed.rs`

#### Fencing Token

```rust
/// A fencing token prevents stale leaders from making progress.
///
/// Every workflow operation includes a fencing token. The Backend rejects
/// operations with tokens from old epochs. This prevents split-brain:
/// if a node is partitioned but still alive, its operations are rejected
/// because the epoch has advanced.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct FencingToken {
    /// The cluster epoch. Incremented on every membership change.
    pub epoch: u64,
    /// The node that holds this token.
    pub node_id: u64,
    /// The partition this token applies to.
    pub partition_id: u32,
}

impl FencingToken {
    pub fn new(epoch: u64, node_id: u64, partition_id: u32) -> Self {
        Self { epoch, node_id, partition_id }
    }

    /// Check if this token is valid (not superseded by a newer epoch).
    pub fn is_valid_against(&self, current_epoch: u64) -> bool {
        self.epoch >= current_epoch
    }
}
```

#### DistributedRecoveryManager

```rust
/// Manages recovery when partitions are reassigned due to node failure.
///
/// The recovery flow:
/// 1. Raft detects node failure (heartbeat timeout)
/// 2. Leader proposes new partition map (failed node's partitions redistributed)
/// 3. Each surviving node receives the new partition map
/// 4. DistributedRecoveryManager on each node identifies newly-assigned partitions
/// 5. For each new partition, recovery runs for all incomplete workflows
/// 6. Fencing tokens prevent the old owner from interfering
pub struct DistributedRecoveryManager {
    backend: Arc<dyn Backend>,
    node_id: u64,
    current_epoch: AtomicU64,
    active_recoveries: RwLock<HashMap<u32, RecoveryTask>>,
}

struct RecoveryTask {
    partition_id: u32,
    started_at: Instant,
    workflows_recovered: AtomicUsize,
    handle: JoinHandle<Result<()>>,
}

impl DistributedRecoveryManager {
    pub fn new(backend: Arc<dyn Backend>, node_id: u64) -> Self {
        Self {
            backend,
            node_id,
            current_epoch: AtomicU64::new(0),
            active_recoveries: RwLock::new(HashMap::new()),
        }
    }

    /// Called when the partition map changes.
    /// Identifies newly-assigned partitions and starts recovery for each.
    pub async fn on_partition_map_change(
        &self,
        old_map: &PartitionMap,
        new_map: &PartitionMap,
        worker_pool: &WorkerPool,
    ) -> Result<()> {
        let old_partitions: HashSet<u32> = old_map.partitions_for_node(self.node_id)
            .into_iter().collect();
        let new_partitions: HashSet<u32> = new_map.partitions_for_node(self.node_id)
            .into_iter().collect();

        // Partitions we gained (need recovery)
        let gained: Vec<u32> = new_partitions.difference(&old_partitions)
            .copied().collect();

        // Partitions we lost (need to stop processing)
        let lost: Vec<u32> = old_partitions.difference(&new_partitions)
            .copied().collect();

        // Update epoch
        self.current_epoch.store(new_map.epoch, Ordering::SeqCst);

        // Stop processing workflows in lost partitions
        for partition in &lost {
            self.stop_partition(*partition).await?;
        }

        // Start recovery for gained partitions
        for partition in &gained {
            self.recover_partition(*partition, new_map.epoch, worker_pool).await?;
        }

        tracing::info!(
            node_id = self.node_id,
            gained = ?gained,
            lost = ?lost,
            epoch = new_map.epoch,
            "partition map updated"
        );

        Ok(())
    }

    /// Recover all incomplete workflows in a partition.
    async fn recover_partition(
        &self,
        partition_id: u32,
        epoch: u64,
        worker_pool: &WorkerPool,
    ) -> Result<()> {
        let backend = self.backend.clone();
        let node_id = self.node_id;
        let pool = worker_pool.clone();

        let handle = tokio::spawn(async move {
            let token = FencingToken::new(epoch, node_id, partition_id);

            // Acquire fencing token in the backend
            // This atomically invalidates all tokens from the previous owner
            backend.acquire_partition_fence(&token).await?;

            // Find all incomplete workflows in this partition
            let workflows = backend
                .find_workflows_in_partition(partition_id)
                .await?;

            let mut recovered = 0;

            for workflow in workflows {
                // Verify fencing token is still valid before processing
                if !backend.check_fence(&token).await? {
                    tracing::warn!(
                        partition_id,
                        epoch,
                        "fencing token invalidated during recovery -- stopping"
                    );
                    break;
                }

                // Try to acquire workflow lock with the fencing token
                let locked = backend.try_lock_with_fence(
                    &workflow.id,
                    &format!("recovery-{node_id}-{partition_id}"),
                    30_000, // 30s TTL
                    &token,
                ).await?;

                if !locked {
                    continue;
                }

                // Submit to worker pool
                pool.submit(WorkflowSubmission {
                    workflow_id: workflow.id.clone(),
                    workflow_name: workflow.name.clone(),
                    input: serde_json::from_slice(
                        workflow.input.as_deref().unwrap_or(b"null")
                    ).unwrap_or(serde_json::Value::Null),
                    result_tx: None,
                    fencing_token: Some(token.clone()),
                }).await?;

                recovered += 1;
            }

            tracing::info!(
                partition_id,
                recovered,
                "partition recovery complete"
            );

            Ok(())
        });

        self.active_recoveries.write().unwrap().insert(partition_id, RecoveryTask {
            partition_id,
            started_at: Instant::now(),
            workflows_recovered: AtomicUsize::new(0),
            handle,
        });

        Ok(())
    }

    /// Stop processing a partition we no longer own.
    async fn stop_partition(&self, partition_id: u32) -> Result<()> {
        if let Some(task) = self.active_recoveries.write().unwrap().remove(&partition_id) {
            task.handle.abort();
            tracing::info!(partition_id, "stopped partition processing");
        }

        // Release all locks held for this partition
        self.backend.release_partition_locks(partition_id, self.node_id).await?;

        Ok(())
    }
}
```

### Backend Extensions for Fencing

```rust
// Additions to Backend trait
#[async_trait]
pub trait Backend: Send + Sync + 'static {
    // ... existing methods ...

    /// Acquire a fencing token for a partition.
    /// Atomically invalidates all previous tokens for this partition.
    async fn acquire_partition_fence(&self, token: &FencingToken) -> Result<()>;

    /// Check if a fencing token is still valid.
    async fn check_fence(&self, token: &FencingToken) -> Result<bool>;

    /// Lock a workflow with fencing validation.
    /// The lock is only acquired if the fencing token is current.
    async fn try_lock_with_fence(
        &self,
        workflow_id: &str,
        lock_id: &str,
        ttl_ms: u64,
        token: &FencingToken,
    ) -> Result<bool>;

    /// Find all incomplete workflows assigned to a partition.
    async fn find_workflows_in_partition(&self, partition_id: u32) -> Result<Vec<WorkflowRecord>>;

    /// Release all locks held by a node for a specific partition.
    async fn release_partition_locks(&self, partition_id: u32, node_id: u64) -> Result<()>;
}
```

### Fencing Table Schema

```sql
-- Partition fencing tokens
CREATE TABLE IF NOT EXISTS partition_fences (
    partition_id    INTEGER PRIMARY KEY,
    epoch           BIGINT NOT NULL,
    node_id         BIGINT NOT NULL,
    acquired_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Workflow partition assignment (for querying by partition)
-- The partition_id is derived from hash(workflow_id) and stored for efficient lookup.
ALTER TABLE workflows ADD COLUMN partition_id INTEGER;
CREATE INDEX IF NOT EXISTS idx_workflows_partition ON workflows(partition_id, status);
```

### Split-Brain Prevention Flow

```
Timeline:
  t0: Node A owns partition 3, running wf-100
  t1: Node A network partition (appears dead to cluster)
  t2: Raft leader removes Node A, reassigns partition 3 to Node B (epoch 5)
  t3: Node B acquires fencing token (epoch=5, node=B, partition=3)
  t4: Node B starts recovering wf-100
  t5: Node A network heals, tries to continue wf-100

  At t5, Node A's operations fail:
  - Its fencing token (epoch=4) is stale
  - Backend rejects journal appends with epoch < 5
  - Node A detects it's been fenced and shuts down its partition processing

  Result: Only Node B processes wf-100. No duplicate execution.
```

### Epoch-Based Leadership (Restate Pattern)

```rust
/// Every workflow operation includes the epoch.
/// The Backend validates the epoch before applying changes.
pub struct EpochGuard {
    workflow_id: String,
    epoch: u64,
    node_id: u64,
}

impl EpochGuard {
    /// Validate this guard is still current before a Backend write.
    pub async fn validate(&self, backend: &dyn Backend) -> Result<()> {
        let partition = backend.get_workflow_partition(&self.workflow_id).await?;
        let current_fence = backend.get_partition_fence(partition).await?;

        if current_fence.epoch > self.epoch {
            return Err(DurableError::Fenced {
                workflow_id: self.workflow_id.clone(),
                my_epoch: self.epoch,
                current_epoch: current_fence.epoch,
            });
        }

        Ok(())
    }
}
```

### Integration with Worker

```rust
// Modified worker execution loop
async fn execute_workflow(
    ctx: &Ctx,
    submission: WorkflowSubmission,
) -> Result<()> {
    // If we have a fencing token, validate before every step
    if let Some(ref token) = submission.fencing_token {
        ctx.set_epoch_guard(EpochGuard {
            workflow_id: submission.workflow_id.clone(),
            epoch: token.epoch,
            node_id: token.node_id,
        });
    }

    // In ctx.run(), before appending to journal:
    // if let Some(guard) = &self.epoch_guard {
    //     guard.validate(&self.backend).await?;
    // }
    // self.backend.append_journal_entry(...)

    // ...
}
```

## Design Notes

- **Fencing tokens are the key safety mechanism**: Without fencing, a network partition could cause two nodes to execute the same workflow simultaneously. Fencing tokens are monotonically increasing (epoch-based) and validated on every Backend write. This is the same pattern used by Restate and other distributed systems.

- **Epoch-based rather than lease-based**: Leases rely on clock synchronization. Epochs are purely logical counters managed by Raft consensus. No clock skew issues.

- **Partition-level fencing, not workflow-level**: Fencing at the partition level is more efficient than per-workflow. When a partition is reassigned, one atomic operation invalidates all workflows in that partition. This scales to thousands of workflows.

- **Recovery is per-partition**: When a node fails, each surviving node only recovers partitions assigned to it. This parallelizes recovery across the cluster. A 6-node cluster recovering a failed node runs 6 parallel recovery streams.

- **Workflow partition_id column**: Storing the partition ID in the workflows table enables efficient querying by partition. The partition ID is computed once at workflow creation and never changes (it's derived from the workflow ID hash).

- **Graceful degradation on fence violation**: When a node discovers it's been fenced, it does not crash. It stops processing the fenced partition's workflows and rejoins the cluster for its remaining partitions. Only the affected partition is disrupted.

- **Inspired by the Restate epoch model**: Restate uses a similar approach where each partition has an epoch-based leader. Journal appends include the epoch, and stale writes are rejected. This pattern is well-proven in production distributed systems.

## Acceptance Criteria

- [ ] `FencingToken` struct with epoch, node_id, partition_id
- [ ] `DistributedRecoveryManager` detects gained/lost partitions on map changes
- [ ] Recovery runs for all incomplete workflows in newly-gained partitions
- [ ] Fencing tokens acquired before recovery begins
- [ ] Stale fencing tokens cause Backend write rejection
- [ ] Lost partitions: active processing stopped, locks released
- [ ] `EpochGuard` validates epoch on every journal append
- [ ] Backend extended with fencing-aware methods
- [ ] `partition_fences` table schema with epoch tracking
- [ ] `partition_id` column added to workflows table
- [ ] Integration test: 3-node cluster, kill one node, verify recovery on survivors
- [ ] Integration test: split-brain scenario, verify fencing prevents duplicate execution
- [ ] Integration test: recovered node rejoins cluster, partitions rebalanced
- [ ] Integration test: epoch validation rejects stale writes
- [ ] Stress test: kill nodes repeatedly, verify no workflow executed by two nodes simultaneously
- [ ] Recovery parallelizes across surviving nodes
