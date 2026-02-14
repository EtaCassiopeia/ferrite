# Task 52: Postgres Backend (Optional)

**Phase**: 5 - Hardening & Production
**Depends on**: Phase 3 (AI Agent Integration), Phase 4 (Observability)
**Blocks**: 54 (API documentation)
**Estimated size**: Large PR

---

## Objective

Implement a PostgresBackend that fulfills the Backend trait using PostgreSQL as the storage engine. This provides an alternative to SQLite for deployments that require high availability, multi-process access, or integration with existing Postgres infrastructure. The backend is feature-gated behind `"postgres"` and uses the same schema concepts adapted for Postgres-native types.

## What to Implement

### New Crate: `ferrite-postgres/`

#### `ferrite-postgres/Cargo.toml`

```toml
[package]
name = "ferrite-postgres"
version.workspace = true
edition.workspace = true
license.workspace = true
repository.workspace = true
description = "PostgreSQL backend for the ferrite durable execution engine"

[dependencies]
ferrite-core = { path = "../ferrite-core" }
tokio = { workspace = true }
deadpool-postgres = "0.14"
tokio-postgres = { version = "0.7", features = ["with-chrono-0_4", "with-serde_json-1", "with-uuid-1"] }
postgres-types = { version = "0.2", features = ["derive"] }
chrono = { workspace = true }
serde = { workspace = true }
serde_json = { workspace = true }
uuid = { workspace = true }
tracing = { workspace = true }
thiserror = { workspace = true }
refinery = { version = "0.8", features = ["tokio-postgres"] }
```

#### `ferrite-postgres/src/schema.sql`

Adapted from the SQLite schema with Postgres-native types:

```sql
-- Workflow instances
CREATE TABLE IF NOT EXISTS workflows (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'PENDING',
    input           BYTEA,
    output          BYTEA,
    error           TEXT,
    parent_id       TEXT REFERENCES workflows(id),
    locked_by       TEXT,
    lock_expires_at TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_workflows_status ON workflows(status);
CREATE INDEX IF NOT EXISTS idx_workflows_parent ON workflows(parent_id);
CREATE INDEX IF NOT EXISTS idx_workflows_locked ON workflows(locked_by, lock_expires_at);

-- Journal entries
CREATE TABLE IF NOT EXISTS journal (
    workflow_id     TEXT NOT NULL REFERENCES workflows(id),
    seq             BIGINT NOT NULL,
    entry_type      TEXT NOT NULL,
    step_name       TEXT,
    output          BYTEA,
    error           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ,
    PRIMARY KEY (workflow_id, seq)
);

-- Timers
CREATE TABLE IF NOT EXISTS timers (
    id              TEXT PRIMARY KEY,
    workflow_id     TEXT NOT NULL REFERENCES workflows(id),
    fires_at        TIMESTAMPTZ NOT NULL,
    status          TEXT NOT NULL DEFAULT 'PENDING'
);

CREATE INDEX IF NOT EXISTS idx_timers_fires ON timers(status, fires_at);

-- Signal inbox
CREATE TABLE IF NOT EXISTS inbox (
    id              BIGSERIAL PRIMARY KEY,
    workflow_id     TEXT NOT NULL REFERENCES workflows(id),
    signal_name     TEXT NOT NULL,
    payload         BYTEA,
    delivered       BOOLEAN NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_inbox_workflow ON inbox(workflow_id, signal_name, delivered);

-- Snapshots
CREATE TABLE IF NOT EXISTS snapshots (
    workflow_id     TEXT NOT NULL REFERENCES workflows(id),
    seq             BIGINT NOT NULL,
    state           BYTEA NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (workflow_id, seq)
);
```

Key differences from SQLite schema:
- `BIGINT` instead of `INTEGER` for sequence numbers
- `BYTEA` instead of `BLOB` for binary data
- `TIMESTAMPTZ` instead of `TEXT` for timestamps
- `BIGSERIAL` for auto-incrementing inbox IDs
- No `WITHOUT ROWID` (Postgres-specific)
- Standard `REFERENCES` for foreign keys (Postgres enforces by default)

#### `ferrite-postgres/src/backend.rs`

```rust
use deadpool_postgres::{Config, Pool, Runtime};
use tokio_postgres::NoTls;
use ferrite_core::backend::Backend;

pub struct PostgresBackend {
    pool: Pool,
}

impl PostgresBackend {
    /// Connect to Postgres using a connection string.
    pub async fn connect(url: &str) -> Result<Self> {
        let config: Config = url.parse()?;
        let pool = config.create_pool(Some(Runtime::Tokio1), NoTls)?;

        let backend = Self { pool };
        backend.run_migrations().await?;

        Ok(backend)
    }

    /// Connect with a pre-configured deadpool Config.
    pub async fn connect_with_config(config: Config) -> Result<Self> {
        let pool = config.create_pool(Some(Runtime::Tokio1), NoTls)?;

        let backend = Self { pool };
        backend.run_migrations().await?;

        Ok(backend)
    }

    /// Connect with TLS support.
    pub async fn connect_tls<T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket>>(
        url: &str,
        tls: T,
    ) -> Result<Self>
    where
        T: Clone + Send + Sync + 'static,
        T::Stream: Send + Sync,
        T::TlsConnect: Send,
        <T::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
    {
        let config: Config = url.parse()?;
        let pool = config.create_pool(Some(Runtime::Tokio1), tls)?;

        let backend = Self { pool };
        backend.run_migrations().await?;

        Ok(backend)
    }

    async fn run_migrations(&self) -> Result<()> {
        let mut client = self.pool.get().await?;
        // Use refinery for migrations
        // embedded_migrations::migrations::runner().run_async(&mut **client).await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl Backend for PostgresBackend {
    async fn create_workflow(&self, record: &WorkflowRecord) -> Result<()> {
        let client = self.pool.get().await?;
        client.execute(
            "INSERT INTO workflows (id, name, status, input, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6)",
            &[&record.id, &record.name, &record.status.as_str(),
              &record.input, &record.created_at, &record.updated_at],
        ).await?;
        Ok(())
    }

    async fn get_workflow(&self, workflow_id: &str) -> Result<Option<WorkflowRecord>> {
        let client = self.pool.get().await?;
        let row = client.query_opt(
            "SELECT id, name, status, input, output, error, parent_id,
                    locked_by, lock_expires_at, created_at, updated_at
             FROM workflows WHERE id = $1",
            &[&workflow_id],
        ).await?;

        Ok(row.map(|r| WorkflowRecord {
            id: r.get("id"),
            name: r.get("name"),
            status: WorkflowStatus::from_str(r.get("status")).unwrap(),
            input: r.get("input"),
            output: r.get("output"),
            error: r.get("error"),
            parent_id: r.get("parent_id"),
            locked_by: r.get("locked_by"),
            lock_expires_at: r.get("lock_expires_at"),
            created_at: r.get("created_at"),
            updated_at: r.get("updated_at"),
        }))
    }

    async fn update_workflow_status(
        &self,
        workflow_id: &str,
        status: WorkflowStatus,
    ) -> Result<()> {
        let client = self.pool.get().await?;
        client.execute(
            "UPDATE workflows SET status = $1, updated_at = NOW() WHERE id = $2",
            &[&status.as_str(), &workflow_id],
        ).await?;
        Ok(())
    }

    async fn append_journal_entry(
        &self,
        workflow_id: &str,
        entry: &JournalEntry,
    ) -> Result<()> {
        let client = self.pool.get().await?;
        client.execute(
            "INSERT INTO journal (workflow_id, seq, entry_type, step_name, output, error, created_at, completed_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[&workflow_id, &(entry.seq as i64), &entry.entry_type.as_str(),
              &entry.step_name, &entry.output, &entry.error,
              &entry.created_at, &entry.completed_at],
        ).await?;
        Ok(())
    }

    async fn load_journal(
        &self,
        workflow_id: &str,
        from_seq: Option<u64>,
    ) -> Result<Vec<JournalEntry>> {
        let client = self.pool.get().await?;
        let from = from_seq.unwrap_or(0) as i64;
        let rows = client.query(
            "SELECT seq, entry_type, step_name, output, error, created_at, completed_at
             FROM journal
             WHERE workflow_id = $1 AND seq >= $2
             ORDER BY seq ASC",
            &[&workflow_id, &from],
        ).await?;

        Ok(rows.into_iter().map(|r| JournalEntry {
            seq: r.get::<_, i64>("seq") as u64,
            entry_type: JournalEntryType::from_str(r.get("entry_type")).unwrap(),
            step_name: r.get("step_name"),
            output: r.get("output"),
            error: r.get("error"),
            created_at: r.get("created_at"),
            completed_at: r.get("completed_at"),
        }).collect())
    }

    async fn try_lock(
        &self,
        workflow_id: &str,
        lock_id: &str,
        ttl_ms: u64,
    ) -> Result<bool> {
        let client = self.pool.get().await?;
        let expires_at = Utc::now() + chrono::Duration::milliseconds(ttl_ms as i64);
        let result = client.execute(
            "UPDATE workflows
             SET locked_by = $1, lock_expires_at = $2
             WHERE id = $3
               AND (locked_by IS NULL OR lock_expires_at < NOW())",
            &[&lock_id, &expires_at, &workflow_id],
        ).await?;
        Ok(result > 0)
    }

    async fn find_incomplete_workflows(&self, limit: usize) -> Result<Vec<WorkflowRecord>> {
        let client = self.pool.get().await?;
        let rows = client.query(
            "SELECT id, name, status, input, output, error, parent_id,
                    locked_by, lock_expires_at, created_at, updated_at
             FROM workflows
             WHERE status IN ('PENDING', 'RUNNING', 'SUSPENDED')
               AND (locked_by IS NULL OR lock_expires_at < NOW())
             ORDER BY created_at ASC
             LIMIT $1",
            &[&(limit as i64)],
        ).await?;

        Ok(rows.into_iter().map(|r| {
            // ... same mapping as get_workflow
            todo!()
        }).collect())
    }

    // ... remaining Backend trait methods for timers, signals, snapshots
}
```

### Feature Gate

#### Workspace `Cargo.toml`

```toml
[workspace.dependencies]
ferrite-postgres = { path = "ferrite-postgres", optional = true }
```

#### `ferrite/Cargo.toml` (facade)

```toml
[features]
default = ["sqlite"]
sqlite = ["dep:ferrite-sqlite"]
postgres = ["dep:ferrite-postgres"]

[dependencies]
ferrite-postgres = { path = "../ferrite-postgres", optional = true }
```

### Shared Backend Test Suite

Create a test module that works with any Backend implementation:

```rust
// ferrite-core/src/backend_tests.rs (or ferrite-testing)
pub async fn run_backend_test_suite(backend: &dyn Backend) {
    test_create_and_get_workflow(backend).await;
    test_journal_append_and_load(backend).await;
    test_workflow_locking(backend).await;
    test_timer_create_and_poll(backend).await;
    test_signal_delivery(backend).await;
    test_find_incomplete_workflows(backend).await;
    test_snapshot_create_and_load(backend).await;
}

// In ferrite-postgres/tests/
#[tokio::test]
async fn postgres_backend_passes_shared_suite() {
    let backend = PostgresBackend::connect("postgres://localhost/ferrite_test").await.unwrap();
    run_backend_test_suite(&backend).await;
}

// In ferrite-sqlite/tests/
#[tokio::test]
async fn sqlite_backend_passes_shared_suite() {
    let dir = tempdir().unwrap();
    let backend = SqliteBackend::open(dir.path().join("test.db")).await.unwrap();
    run_backend_test_suite(&backend).await;
}
```

## Design Notes

- **deadpool-postgres for connection pooling**: deadpool is lightweight, async-native, and widely used. Default pool size of 16 connections is appropriate for most workloads. Users can configure via `Config`.

- **refinery for migrations**: Provides versioned, embedded SQL migrations. The migration files live in `ferrite-postgres/migrations/` and are compiled into the binary. This ensures schema is always up to date.

- **No WITHOUT ROWID**: Postgres does not support this SQLite optimization. Instead, Postgres uses its native heap storage with B-tree indexes, which is naturally efficient for the access patterns.

- **TIMESTAMPTZ vs TEXT timestamps**: SQLite stores timestamps as TEXT (ISO 8601 strings). Postgres has native timestamp support with timezone awareness. This is more correct and enables time-range queries without string parsing.

- **BIGINT for sequences**: SQLite's INTEGER can hold 64-bit values, but Postgres distinguishes between INTEGER (32-bit) and BIGINT (64-bit). Since step sequences could theoretically exceed 2^31 in long-running workflows, BIGINT is used.

- **Shared test suite**: The most important design decision is the shared test suite. Both SQLite and Postgres backends run the exact same tests, guaranteeing behavioral equivalence. This prevents subtle differences from creeping in.

- **TLS support**: Production Postgres deployments require TLS. The `connect_tls` method accepts any `MakeTlsConnect` implementation (e.g., `native-tls` or `rustls`).

- **Feature gating**: The Postgres crate is fully optional. Users who only need SQLite never compile tokio-postgres or deadpool. This keeps the default dependency tree small.

## Acceptance Criteria

- [ ] `ferrite-postgres` crate compiles and links correctly
- [ ] `PostgresBackend::connect()` establishes connection pool and runs migrations
- [ ] All Backend trait methods implemented for Postgres
- [ ] Schema uses Postgres-native types (BIGINT, BYTEA, TIMESTAMPTZ, BIGSERIAL)
- [ ] Connection pooling via deadpool-postgres works correctly
- [ ] Feature-gated behind `"postgres"` in the facade crate
- [ ] Shared backend test suite passes for PostgresBackend
- [ ] Shared backend test suite still passes for SqliteBackend
- [ ] TLS connection method available
- [ ] Migrations are embedded and run automatically on connect
- [ ] `cargo check --workspace` still works without the "postgres" feature
- [ ] `cargo check --workspace --features postgres` compiles with Postgres support
- [ ] Integration test: full workflow lifecycle (create, execute, complete) on Postgres
- [ ] Integration test: recovery works on Postgres
