# Task 05: SQLite Backend - Schema and Migrations

**Phase**: 1 - Foundation
**Depends on**: 04 (Backend trait)
**Blocks**: 06, 07
**Estimated size**: Medium PR

---

## Objective

Define the SQLite database schema and migration system. This is the on-disk format for all ferrite data.

## What to Implement

### `ferrite-sqlite/src/schema.rs`

#### Schema V1
The complete initial schema:

```sql
-- Workflow instance metadata
CREATE TABLE workflows (
    id              TEXT PRIMARY KEY,
    run_id          TEXT NOT NULL,
    name            TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'PENDING',
    created_at      INTEGER NOT NULL,       -- epoch millis
    updated_at      INTEGER NOT NULL,
    completed_at    INTEGER,
    input           BLOB,                   -- serialized (MessagePack)
    output          BLOB,
    error           BLOB,
    parent_id       TEXT,
    locked_by       TEXT,
    lock_expires_at INTEGER,
    snapshot        BLOB,
    snapshot_seq    INTEGER
);

CREATE INDEX idx_workflows_status ON workflows(status);
CREATE INDEX idx_workflows_created ON workflows(created_at);
CREATE INDEX idx_workflows_parent ON workflows(parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX idx_workflows_lock ON workflows(locked_by, lock_expires_at)
    WHERE locked_by IS NOT NULL;

-- Journal: step-level output for deterministic replay
CREATE TABLE journal (
    workflow_id     TEXT NOT NULL,
    seq             INTEGER NOT NULL,
    entry_type      TEXT NOT NULL,
    step_name       TEXT,
    started_at      INTEGER,
    completed_at    INTEGER,
    output          BLOB,
    error           BLOB,
    metadata        BLOB,
    trace_context   TEXT,                   -- JSON-encoded OTel context
    PRIMARY KEY (workflow_id, seq)
) WITHOUT ROWID;

-- Inbox: signals and events delivered to workflows
CREATE TABLE inbox (
    id              INTEGER PRIMARY KEY,
    workflow_id     TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    event_name      TEXT,
    payload         BLOB NOT NULL,
    visible_after   INTEGER,
    created_at      INTEGER NOT NULL,
    consumed        INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX idx_inbox_pending ON inbox(workflow_id, event_type, event_name)
    WHERE consumed = 0;
CREATE INDEX idx_inbox_visible ON inbox(visible_after)
    WHERE consumed = 0 AND visible_after IS NOT NULL;

-- Timers: durable sleep tracking
CREATE TABLE timers (
    id              INTEGER PRIMARY KEY,
    workflow_id     TEXT NOT NULL,
    seq             INTEGER NOT NULL,
    fire_at         INTEGER NOT NULL,
    fired           INTEGER NOT NULL DEFAULT 0,
    UNIQUE(workflow_id, seq)
);

CREATE INDEX idx_timers_due ON timers(fire_at) WHERE fired = 0;
```

**Key design decisions:**
- `WITHOUT ROWID` on journal: Clustered B-tree on `(workflow_id, seq)` for sequential scan during replay. This is the performance-critical table.
- Partial indexes (`WHERE consumed = 0`, `WHERE fired = 0`): Only index active records, not historical ones.
- `BLOB` for serialized data: Format byte prefix handles versioning (see Task 03).
- `TEXT` for status/entry_type: Human-readable, queryable. Conversion happens in Rust code.

#### Migration System

Use SQLite's `PRAGMA user_version` for tracking schema version:

```rust
pub fn run_migrations(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    let version: i32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;

    if version < 1 {
        conn.execute_batch(SCHEMA_V1)?;
        conn.execute("PRAGMA user_version = 1", [])?;
    }
    // Future: if version < 2 { ... }

    Ok(())
}
```

#### PRAGMA Configuration

```rust
pub fn configure_pragmas(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    conn.execute_batch("
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA busy_timeout = 5000;
        PRAGMA wal_autocheckpoint = 1000;
        PRAGMA cache_size = -64000;
        PRAGMA foreign_keys = ON;
        PRAGMA temp_store = MEMORY;
        PRAGMA mmap_size = 268435456;
    ")?;
    Ok(())
}
```

**Why each PRAGMA:**
- `journal_mode = WAL`: Concurrent reads during writes. Essential for the 1-writer + N-readers model.
- `synchronous = NORMAL`: Safe in WAL mode. Only checkpoints fsync. Acceptable because incomplete steps are re-executed on recovery.
- `busy_timeout = 5000`: Wait 5s for locks instead of immediate SQLITE_BUSY error.
- `cache_size = -64000`: 64MB page cache (negative = KB).
- `mmap_size = 268435456`: 256MB memory-mapped I/O for faster reads.

## Acceptance Criteria

- [ ] Schema DDL is stored as a constant string in `schema.rs`
- [ ] `run_migrations()` creates all 4 tables and all indexes
- [ ] `configure_pragmas()` sets all PRAGMAs
- [ ] Migration system is idempotent (running twice is safe)
- [ ] Schema version is tracked via `PRAGMA user_version`
- [ ] Test: create a fresh database, run migrations, verify all tables exist
- [ ] Test: run migrations on an already-migrated database (no error, no changes)
- [ ] Test: verify WAL mode is active after pragma configuration
