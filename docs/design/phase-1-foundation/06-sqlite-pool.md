# Task 06: SQLite Backend - Connection Pool

**Phase**: 1 - Foundation
**Depends on**: 05 (SQLite schema)
**Blocks**: 07
**Estimated size**: Small PR

---

## Objective

Implement the 1 writer + N readers connection model for SQLite. This is the foundation for all database access in ferrite.

## What to Implement

### `ferrite-sqlite/src/pool.rs`

#### Architecture

```
┌────────────────────────────────────────────┐
│              ConnectionPool                 │
│                                            │
│  ┌──────────────────────────────────────┐  │
│  │ Write Connection (1)                 │  │
│  │ tokio::sync::Mutex<Connection>       │  │
│  │ All INSERTs, UPDATEs, DELETEs       │  │
│  └──────────────────────────────────────┘  │
│                                            │
│  ┌──────────────────────────────────────┐  │
│  │ Read Connections (N)                 │  │
│  │ Vec<Connection> behind a semaphore   │  │
│  │ Or: simple round-robin pool         │  │
│  │ Opened with ?mode=ro                │  │
│  │ Status queries, journal replay      │  │
│  └──────────────────────────────────────┘  │
└────────────────────────────────────────────┘
```

#### ConnectionPool Struct

```rust
pub struct ConnectionPool {
    write_conn: tokio::sync::Mutex<tokio_rusqlite::Connection>,
    read_conns: Vec<tokio_rusqlite::Connection>,
    read_index: AtomicUsize,  // round-robin index for read connections
}
```

#### Constructor

```rust
impl ConnectionPool {
    pub async fn open(path: impl AsRef<Path>, read_pool_size: usize) -> Result<Self> {
        // 1. Open write connection (read-write mode)
        let write_conn = tokio_rusqlite::Connection::open(&path).await?;

        // 2. Run schema migrations on write connection
        write_conn.call(|conn| {
            configure_pragmas(conn)?;
            run_migrations(conn)?;
            Ok(())
        }).await?;

        // 3. Open read connections (read-only mode)
        let mut read_conns = Vec::with_capacity(read_pool_size);
        for _ in 0..read_pool_size {
            let read_conn = tokio_rusqlite::Connection::open_with_flags(
                &path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            ).await?;
            // Set read-only PRAGMAs
            read_conn.call(|conn| {
                conn.execute_batch("
                    PRAGMA cache_size = -16000;
                    PRAGMA mmap_size = 268435456;
                ")?;
                Ok(())
            }).await?;
            read_conns.push(read_conn);
        }

        Ok(Self {
            write_conn: tokio::sync::Mutex::new(write_conn),
            read_conns,
            read_index: AtomicUsize::new(0),
        })
    }
}
```

#### Write Access

```rust
impl ConnectionPool {
    /// Execute a write operation (INSERT/UPDATE/DELETE).
    /// Acquires the write mutex, runs the closure on the tokio-rusqlite
    /// background thread, and releases the mutex.
    pub async fn write<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&rusqlite::Connection) -> rusqlite::Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let conn = self.write_conn.lock().await;
        conn.call(f).await.map_err(|e| DurableError::Backend(e.into()))
    }
}
```

#### Read Access

```rust
impl ConnectionPool {
    /// Execute a read operation (SELECT).
    /// Round-robin across read connections. Does not block writes.
    pub async fn read<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&rusqlite::Connection) -> rusqlite::Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let index = self.read_index.fetch_add(1, Ordering::Relaxed) % self.read_conns.len();
        let conn = &self.read_conns[index];
        conn.call(f).await.map_err(|e| DurableError::Backend(e.into()))
    }
}
```

#### Shutdown

```rust
impl ConnectionPool {
    pub async fn close(self) {
        // Close write connection
        let write_conn = self.write_conn.into_inner();
        let _ = write_conn.close().await;

        // Close all read connections
        for conn in self.read_conns {
            let _ = conn.close().await;
        }
    }
}
```

### Key Design Decisions

1. **`tokio::sync::Mutex`** (not `std::sync::Mutex`): The write lock is held across an `.await` (the `conn.call()` sends work to a background thread). Tokio's async-aware mutex is required.

2. **`tokio_rusqlite::Connection`**: Runs actual SQLite operations on a dedicated OS thread, not on the tokio runtime. This prevents blocking the async executor.

3. **Round-robin read pool**: Simple and effective. No need for a full connection pool library -- we own all connections and they're equivalent.

4. **Read connections opened read-only**: Prevents accidental writes on read connections. SQLite enforces this at the connection level.

## Acceptance Criteria

- [ ] `ConnectionPool::open()` creates write + N read connections
- [ ] Migrations run on first open
- [ ] PRAGMAs are set (WAL mode, synchronous=NORMAL, etc.)
- [ ] `write()` serializes all write operations through the mutex
- [ ] `read()` distributes across read connections via round-robin
- [ ] `close()` cleanly shuts down all connections
- [ ] Test: open pool, write a row, read it back from read connection
- [ ] Test: concurrent reads don't block each other
- [ ] Test: write acquires mutex (verified by write timing under contention)
- [ ] Default read pool size is 4 connections
