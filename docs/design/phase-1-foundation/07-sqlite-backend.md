# Task 07: SQLite Backend - Trait Implementation

**Phase**: 1 - Foundation
**Depends on**: 04 (Backend trait), 05 (Schema), 06 (Pool)
**Blocks**: 14 (Locking)
**Estimated size**: Large PR

---

## Objective

Implement the `Backend` trait for SQLite. This is the most important infrastructure piece -- every engine operation ultimately goes through these methods.

## What to Implement

### `ferrite-sqlite/src/backend.rs`

#### SqliteBackend Struct

```rust
pub struct SqliteBackend {
    pool: ConnectionPool,
}

impl SqliteBackend {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let pool = ConnectionPool::open(path, 4).await?;
        Ok(Self { pool })
    }

    pub async fn open_with_config(path: impl AsRef<Path>, config: SqliteConfig) -> Result<Self> {
        let pool = ConnectionPool::open(path, config.read_pool_size).await?;
        Ok(Self { pool })
    }
}
```

#### Implement Every Backend Method

For Phase 1, implement all methods. Timer/signal/snapshot methods that aren't tested until Phase 2 should still have correct implementations.

**Workflow Operations:**

- `create_workflow`: `INSERT INTO workflows (...) VALUES (?1, ?2, ...)` via write connection
- `load_workflow`: `SELECT * FROM workflows WHERE id = ?` via read connection. Map columns to `WorkflowRecord`.
- `update_workflow`: Build dynamic `UPDATE workflows SET ... WHERE id = ?` based on which `WorkflowUpdate` fields are `Some`. Use write connection.
- `list_workflows`: Build `SELECT * FROM workflows WHERE ...` with dynamic WHERE clauses from `WorkflowFilter`. Use read connection.

**Journal Operations (the critical path):**

- `append_journal_entry`: `INSERT INTO journal ... ON CONFLICT (workflow_id, seq) DO UPDATE SET completed_at = excluded.completed_at, output = excluded.output, error = excluded.error`. The UPSERT handles the case where a step was started but not completed (crash mid-step), and on recovery the step is re-started, creating a conflict.
- `update_journal_entry`: `UPDATE journal SET completed_at=?, output=?, error=? WHERE workflow_id=? AND seq=?`
- `load_journal`: `SELECT * FROM journal WHERE workflow_id = ? AND seq > ? ORDER BY seq ASC`. The `after_seq` parameter supports snapshot-based replay (skip entries before the snapshot).

**Signal Operations:**

- `send_signal`: `INSERT INTO inbox (workflow_id, event_type, event_name, payload, created_at, consumed) VALUES (?, 'signal', ?, ?, ?, 0)`
- `recv_signal`: `SELECT id, payload FROM inbox WHERE workflow_id = ? AND event_type = 'signal' AND event_name = ? AND consumed = 0 ORDER BY id ASC LIMIT 1`. Then `UPDATE inbox SET consumed = 1 WHERE id = ?`. Both in the same write transaction.

**Timer Operations:**

- `create_timer`: `INSERT INTO timers (workflow_id, seq, fire_at, fired) VALUES (?, ?, ?, 0)`
- `poll_timers`: `SELECT id, workflow_id, seq FROM timers WHERE fired = 0 AND fire_at <= ? LIMIT ?`
- `mark_timer_fired`: `UPDATE timers SET fired = 1 WHERE id = ?`

**Locking Operations:**

- `try_lock`: `UPDATE workflows SET locked_by = ?, lock_expires_at = ? WHERE id = ? AND (locked_by IS NULL OR lock_expires_at < ?)`. Return `true` if the update affected a row (use `changes()` to check).
- `release_lock`: `UPDATE workflows SET locked_by = NULL, lock_expires_at = NULL WHERE id = ? AND locked_by = ?`

**Recovery:**

- `find_incomplete_workflows`: `SELECT * FROM workflows WHERE status IN ('PENDING', 'RUNNING', 'SUSPENDED') AND (locked_by IS NULL OR lock_expires_at < ?) ORDER BY created_at ASC LIMIT ?`

**Snapshots:**

- `save_snapshot`: `UPDATE workflows SET snapshot = ?, snapshot_seq = ? WHERE id = ?`
- `load_snapshot`: `SELECT snapshot_seq, snapshot FROM workflows WHERE id = ? AND snapshot IS NOT NULL`

### SQL Patterns

**Use `prepare_cached()`** for all queries. This avoids re-parsing SQL on every call:
```rust
let mut stmt = conn.prepare_cached("SELECT ... FROM journal WHERE ...")?;
```

**Batch writes in transactions** where multiple writes are logically connected:
```rust
// Example: complete a step and update workflow in one transaction
let tx = conn.transaction()?;
tx.execute("UPDATE journal SET ...", params![...])?;
tx.execute("UPDATE workflows SET ...", params![...])?;
tx.commit()?;
```

## Acceptance Criteria

- [ ] All 17 `Backend` trait methods are implemented
- [ ] Write operations use `pool.write()`
- [ ] Read operations use `pool.read()`
- [ ] All SQL uses `prepare_cached()` for performance
- [ ] `recv_signal` uses a transaction to atomically read + mark consumed
- [ ] `try_lock` uses `changes()` to determine if lock was acquired
- [ ] Unit tests for each method with an in-memory or tempdir SQLite database
- [ ] Test: create workflow, load it, verify all fields match
- [ ] Test: append journal entries, load journal, verify order and content
- [ ] Test: signal send/recv round-trip
- [ ] Test: try_lock succeeds when unlocked, fails when locked by another holder
- [ ] Test: find_incomplete_workflows returns correct workflows
