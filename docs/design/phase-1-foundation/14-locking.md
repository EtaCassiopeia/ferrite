# Task 14: Locking and Concurrency

**Phase**: 1 - Foundation
**Depends on**: 07 (SQLite backend), 13 (Recovery)
**Blocks**: 16 (Integration tests)
**Estimated size**: Medium PR

---

## Objective

Implement the distributed locking mechanism that ensures exactly one worker executes a workflow at a time. Includes lock acquisition, TTL-based expiry, lock renewal during long steps, and lock release.

## What to Implement

### Lock Flow

```
Acquire lock:
  UPDATE workflows
  SET locked_by = 'worker-id',
      lock_expires_at = current_epoch_ms + TTL
  WHERE id = 'workflow-id'
    AND (locked_by IS NULL OR lock_expires_at < current_epoch_ms)
  -- Check affected rows: 1 = acquired, 0 = held by another

Release lock:
  UPDATE workflows
  SET locked_by = NULL, lock_expires_at = NULL
  WHERE id = 'workflow-id' AND locked_by = 'worker-id'

Renew lock (heartbeat):
  UPDATE workflows
  SET lock_expires_at = current_epoch_ms + TTL
  WHERE id = 'workflow-id' AND locked_by = 'worker-id'
```

### Lock Renewal Task

For steps that take longer than the TTL, a background task renews the lock:

```rust
pub struct LockRenewal {
    handle: JoinHandle<()>,
}

impl LockRenewal {
    pub fn start(
        backend: Arc<dyn Backend>,
        workflow_id: String,
        worker_id: String,
        ttl: Duration,
    ) -> Self {
        let renewal_interval = ttl / 2; // renew at 50% of TTL
        let handle = tokio::spawn(async move {
            loop {
                tokio::time::sleep(renewal_interval).await;
                let ttl_ms = ttl.as_millis() as u64;
                if let Err(e) = backend.try_lock(&workflow_id, &worker_id, ttl_ms).await {
                    tracing::warn!(
                        workflow_id = %workflow_id,
                        error = %e,
                        "failed to renew lock"
                    );
                    break;
                }
            }
        });
        Self { handle }
    }

    pub fn stop(self) {
        self.handle.abort();
    }
}
```

### Integration with Worker

Update `execute_workflow()` to:

1. Acquire lock at the start
2. Start lock renewal
3. Stop renewal and release lock at the end

```rust
async fn execute_workflow(...) -> Result<serde_json::Value> {
    let worker_id = format!("worker-{}", Uuid::new_v4());
    let ttl = Duration::from_secs(30);

    // Acquire lock
    let locked = backend.try_lock(&workflow_id, &worker_id, ttl.as_millis() as u64).await?;
    if !locked {
        return Err(DurableError::Backend("failed to acquire lock".into()));
    }

    // Start lock renewal
    let renewal = LockRenewal::start(
        backend.clone(),
        workflow_id.clone(),
        worker_id.clone(),
        ttl,
    );

    // Execute workflow...
    let result = /* ... */;

    // Stop renewal and release lock
    renewal.stop();
    backend.release_lock(&workflow_id, &worker_id).await?;

    result
}
```

### Key Design Decisions

1. **TTL = 30 seconds default**: Long enough for most steps, short enough that crashed workers don't hold locks for long.

2. **Renewal at 50% of TTL**: A step that takes 20 seconds will renew the lock at 15 seconds, giving 15 seconds of safety margin.

3. **Lock release on both success and failure**: The `finally` pattern ensures locks are always released.

4. **Stale lock detection**: `lock_expires_at < now` catches crashed workers. No external coordination needed.

5. **Worker ID includes UUID**: Even if two workers on the same machine acquire a lock for different workflows, their IDs are unique.

## Acceptance Criteria

- [ ] Lock acquisition succeeds when no lock is held
- [ ] Lock acquisition succeeds when lock is expired
- [ ] Lock acquisition fails when lock is held by another (non-expired)
- [ ] Lock renewal extends the expiration
- [ ] Lock release clears locked_by and lock_expires_at
- [ ] Lock release only works for the holder (not a different worker)
- [ ] LockRenewal background task renews at 50% of TTL
- [ ] LockRenewal stops cleanly when aborted
- [ ] Workers acquire locks before execution
- [ ] Workers release locks after execution (success or failure)
- [ ] Test: two workers competing for the same workflow -- only one succeeds
- [ ] Test: expired lock is reclaimed by another worker
- [ ] Test: long-running step (>TTL) keeps lock via renewal
