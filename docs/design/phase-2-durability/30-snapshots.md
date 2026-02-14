# Task 30: Snapshots and Journal Compaction

**Phase**: 2 - Durability Features
**Depends on**: 25 (Continue-as-new)
**Blocks**: None (Phase 3 can start without this)
**Estimated size**: Medium PR

---

## Objective

Implement automatic snapshots that capture the workflow's journal state at periodic intervals. On replay, the engine loads the snapshot and replays only journal entries after the snapshot point, reducing replay time for long-running workflows. Optionally, old journal entries before the snapshot can be compacted (deleted) to save disk space.

## What to Implement

### 1. How Snapshots Work

```
Workflow has 500 journal entries. Replay time: ~50ms.

Take snapshot at seq=450:
  UPDATE workflows SET
    snapshot = serialize(journal_entries_0_through_450),
    snapshot_seq = 450

On next replay:
  - Load snapshot (journal state at seq 450)
  - Load journal entries WHERE seq > 450 (only 50 entries)
  - Replay 50 entries instead of 500
  - Replay time: ~5ms instead of ~50ms
```

The snapshot is NOT a serialization of the workflow function's local variables (which are opaque in Rust). Instead, it is a serialized copy of the journal entries up to the snapshot point. The replay algorithm starts from the snapshot's step_counter and entries, then processes only the tail of the journal.

### 2. Snapshot Data Structure

```rust
/// A snapshot of the workflow's journal state at a specific sequence number.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    /// The sequence number this snapshot covers through (inclusive).
    pub seq: u64,

    /// The accumulated journal entries up to and including `seq`.
    /// On replay, these are loaded into the Ctx as if they were the journal.
    pub entries: Vec<JournalEntry>,
}
```

### 3. Automatic Snapshot Creation

After every step completion, check if a snapshot should be taken:

```rust
// Configurable snapshot interval (default: every 100 steps)
pub struct EngineConfig {
    // ... existing fields ...
    pub snapshot_interval: u64,  // default 100
}

impl Ctx {
    /// Check if a snapshot should be taken after this step.
    /// Called internally after each step completes successfully.
    async fn maybe_snapshot(&self) -> Result<()> {
        let journal = self.journal.lock().await;
        let step_count = journal.step_counter;

        // Only snapshot during live execution (not replay)
        if journal.is_replaying() {
            return Ok(());
        }

        // Check interval
        if step_count == 0 || step_count % self.snapshot_interval != 0 {
            return Ok(());
        }

        // Build snapshot from current journal entries
        let snapshot = Snapshot {
            seq: step_count - 1,  // last completed step
            entries: journal.entries.clone(),
        };

        drop(journal);  // release lock before I/O

        let snapshot_bytes = serialize(&snapshot)?;

        self.backend.save_snapshot(
            &self.workflow_id,
            snapshot.seq,
            &snapshot_bytes,
        ).await?;

        tracing::info!(
            workflow_id = %self.workflow_id,
            snapshot_seq = snapshot.seq,
            entries = snapshot.entries.len(),
            bytes = snapshot_bytes.len(),
            "snapshot saved"
        );

        Ok(())
    }
}
```

### 4. Backend Methods for Snapshots

```rust
/// Save a snapshot for a workflow.
fn save_snapshot<'a>(
    &'a self,
    workflow_id: &'a str,
    snapshot_seq: u64,
    snapshot_data: &'a [u8],
) -> BoxFuture<'a, Result<()>>;

/// Load the latest snapshot for a workflow (if one exists).
fn load_snapshot<'a>(
    &'a self,
    workflow_id: &'a str,
) -> BoxFuture<'a, Result<Option<(u64, Vec<u8>)>>>;
```

SQLite implementation for save:

```rust
fn save_snapshot<'a>(
    &'a self,
    workflow_id: &'a str,
    snapshot_seq: u64,
    snapshot_data: &'a [u8],
) -> BoxFuture<'a, Result<()>> {
    let wf_id = workflow_id.to_string();
    let data = snapshot_data.to_vec();

    Box::pin(async move {
        self.write_conn.call(move |conn| {
            conn.execute(
                "UPDATE workflows SET snapshot = ?2, snapshot_seq = ?3,
                                      updated_at = ?4
                 WHERE id = ?1",
                params![wf_id, data, snapshot_seq as i64, now_millis() as i64],
            )?;
            Ok(())
        }).await?;
        Ok(())
    })
}
```

SQLite implementation for load:

```rust
fn load_snapshot<'a>(
    &'a self,
    workflow_id: &'a str,
) -> BoxFuture<'a, Result<Option<(u64, Vec<u8>)>>> {
    let wf_id = workflow_id.to_string();

    Box::pin(async move {
        let conn = self.read_pool.get().await?;
        conn.call(move |conn| {
            let result: Option<(i64, Vec<u8>)> = conn.query_row(
                "SELECT snapshot_seq, snapshot FROM workflows
                 WHERE id = ?1 AND snapshot IS NOT NULL",
                params![wf_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional()?;
            Ok(result.map(|(seq, data)| (seq as u64, data)))
        }).await.map_err(Into::into)
    })
}
```

### 5. Replay with Snapshot

Update the replay path (worker) to use snapshots:

```
replay_and_resume(workflow_id):
  |
  +-- 1. Load snapshot (if exists)
  |     SELECT snapshot_seq, snapshot FROM workflows
  |     WHERE id = workflow_id AND snapshot IS NOT NULL
  |     |
  |     +-- Snapshot found (seq=450, data=...):
  |     |   Deserialize snapshot into Vec<JournalEntry>
  |     |   These are the journal entries 0..=450
  |     |
  |     +-- No snapshot:
  |         Start from seq=0
  |
  +-- 2. Load journal tail
  |     if snapshot exists:
  |       SELECT * FROM journal WHERE workflow_id = ? AND seq > 450 ORDER BY seq
  |     else:
  |       SELECT * FROM journal WHERE workflow_id = ? ORDER BY seq
  |
  +-- 3. Combine: snapshot entries + journal tail entries
  |     entries = snapshot.entries ++ journal_tail_entries
  |
  +-- 4. Create Ctx with combined entries
  |     ctx = Ctx {
  |       journal: entries,
  |       step_counter: 0,  // will increment from 0 through replay
  |       ...
  |     }
  |
  +-- 5. Execute workflow function
  |     The function replays all entries (snapshot + tail) and then
  |     continues live from the first missing entry.
```

```rust
// In the worker:
async fn prepare_ctx(
    backend: &Arc<dyn Backend>,
    workflow_id: &str,
) -> Result<(Vec<JournalEntry>, u64)> {
    // Load snapshot
    let snapshot_data = backend.load_snapshot(workflow_id).await?;

    let (base_entries, snapshot_seq) = match snapshot_data {
        Some((seq, data)) => {
            let snapshot: Snapshot = deserialize(&data)?;
            tracing::debug!(
                workflow_id = %workflow_id,
                snapshot_seq = seq,
                snapshot_entries = snapshot.entries.len(),
                "loaded snapshot"
            );
            (snapshot.entries, Some(seq))
        }
        None => (Vec::new(), None),
    };

    // Load journal entries after snapshot
    let after_seq = snapshot_seq;
    let tail_entries = backend.load_journal(workflow_id, after_seq).await?;

    tracing::debug!(
        workflow_id = %workflow_id,
        snapshot_entries = base_entries.len(),
        tail_entries = tail_entries.len(),
        "journal loaded for replay"
    );

    // Combine
    let mut all_entries = base_entries;
    all_entries.extend(tail_entries);

    let start_seq = snapshot_seq.map(|s| s + 1).unwrap_or(0);

    Ok((all_entries, start_seq))
}
```

### 6. Journal Compaction (Optional)

After taking a snapshot, old journal entries can be deleted:

```rust
impl Ctx {
    async fn maybe_compact(&self) -> Result<()> {
        if !self.config.enable_compaction {
            return Ok(());
        }

        let journal = self.journal.lock().await;
        let snapshot_seq = self.snapshot_seq;

        if let Some(seq) = snapshot_seq {
            drop(journal);

            self.backend.compact_journal(
                &self.workflow_id,
                seq,
            ).await?;

            tracing::info!(
                workflow_id = %self.workflow_id,
                compacted_through_seq = seq,
                "journal compacted"
            );
        }

        Ok(())
    }
}
```

Backend method:

```rust
fn compact_journal<'a>(
    &'a self,
    workflow_id: &'a str,
    through_seq: u64,
) -> BoxFuture<'a, Result<u64>>;  // returns number of deleted entries
```

SQLite implementation:

```sql
DELETE FROM journal WHERE workflow_id = ?1 AND seq <= ?2
```

### 7. Configuration

```rust
pub struct EngineConfig {
    // ... existing fields ...

    /// Take a snapshot every N steps. Set to 0 to disable.
    /// Default: 100
    pub snapshot_interval: u64,

    /// Delete journal entries before the snapshot point.
    /// Default: false (keep all entries for debugging/audit)
    pub enable_compaction: bool,
}
```

### 8. Integration Points

Call `maybe_snapshot()` after each step in `ctx.run()`, `ctx.sleep()`, `ctx.signal()`, etc.:

```rust
// At the end of ctx.run(), after recording the result:
self.maybe_snapshot().await?;
```

## Design Notes

- **Snapshot is stored in the workflows table.** The `snapshot` and `snapshot_seq` columns already exist in the schema from Task 05. This avoids a separate table and keeps snapshot loading fast (single row lookup).

- **Snapshot contains serialized journal entries.** This is simpler than trying to serialize the workflow function's state (which is impossible in general for Rust async functions). The snapshot is essentially a checkpoint of "what journal entries look like at this point."

- **Compaction is optional and off by default.** Keeping all journal entries enables full history inspection and debugging. Enable compaction only if disk space is a concern.

- **Snapshot interval of 100 is conservative.** For most workflows with <100 steps, no snapshot is taken and replay is already fast. For long-running workflows (agent loops), snapshots kick in to keep replay sub-millisecond.

- **Snapshots and continue-as-new complement each other.** Continue-as-new resets the journal entirely (for unbounded loops). Snapshots optimize replay for long-but-bounded workflows. Both address journal growth, but for different patterns.

## Acceptance Criteria

- [ ] Snapshot is taken automatically every `snapshot_interval` steps
- [ ] Snapshot contains serialized journal entries up to the snapshot seq
- [ ] Snapshot is stored in the `workflows` table (snapshot, snapshot_seq columns)
- [ ] Replay loads snapshot and only queries journal entries after snapshot_seq
- [ ] Replay with snapshot produces identical results to replay without snapshot
- [ ] Snapshot is NOT taken during replay (only during live execution)
- [ ] `save_snapshot()` backend method works correctly
- [ ] `load_snapshot()` backend method works correctly
- [ ] Compaction deletes journal entries with seq <= snapshot_seq
- [ ] Compaction is configurable and off by default
- [ ] Snapshot interval is configurable (0 = disabled)
- [ ] Test: workflow with 200 steps, snapshot at 100, replay loads snapshot + 100 tail entries
- [ ] Test: replay with snapshot produces same result as replay without
- [ ] Test: compaction deletes old entries, replay still works with snapshot
- [ ] Test: no snapshot for workflows under snapshot_interval steps
- [ ] Test: snapshot disabled (interval=0) does not create snapshots
- [ ] Benchmark: replay time with vs without snapshot for 500-step workflow
