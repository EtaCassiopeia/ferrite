# Task 04: Backend Trait Definition

**Phase**: 1 - Foundation
**Depends on**: 02 (Core types), 03 (Serialization)
**Blocks**: 05, 07, 08
**Estimated size**: Medium PR

---

## Objective

Define the `Backend` trait -- the storage abstraction that decouples the engine from any specific database. The SQLite implementation comes in tasks 05-07; this task defines the interface only.

## What to Implement

### `ferrite-core/src/backend.rs`

#### BoxFuture Type Alias
```rust
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
```

We use `BoxFuture` instead of `async fn` in traits because:
1. **Object safety**: `Arc<dyn Backend>` works, enabling runtime backend swapping.
2. **No proc-macro dependency**: Unlike `async-trait`, the boxing is explicit.
3. **Negligible cost**: Backend I/O (disk) dwarfs one heap allocation per call.

#### Backend Trait
```rust
pub trait Backend: Send + Sync + 'static {
    // -- Workflow lifecycle --
    fn create_workflow<'a>(&'a self, workflow: &'a WorkflowRecord)
        -> BoxFuture<'a, Result<()>>;
    fn load_workflow<'a>(&'a self, id: &'a str)
        -> BoxFuture<'a, Result<Option<WorkflowRecord>>>;
    fn update_workflow<'a>(&'a self, id: &'a str, update: WorkflowUpdate<'a>)
        -> BoxFuture<'a, Result<()>>;
    fn list_workflows<'a>(&'a self, filter: &'a WorkflowFilter)
        -> BoxFuture<'a, Result<Vec<WorkflowRecord>>>;

    // -- Journal --
    fn append_journal_entry<'a>(&'a self, workflow_id: &'a str, entry: &'a JournalEntry)
        -> BoxFuture<'a, Result<()>>;
    fn update_journal_entry<'a>(&'a self, workflow_id: &'a str, seq: u64, update: JournalEntryUpdate<'a>)
        -> BoxFuture<'a, Result<()>>;
    fn load_journal<'a>(&'a self, workflow_id: &'a str, after_seq: Option<u64>)
        -> BoxFuture<'a, Result<Vec<JournalEntry>>>;

    // -- Inbox / Signals --
    fn send_signal<'a>(&'a self, workflow_id: &'a str, name: &'a str, payload: &'a [u8])
        -> BoxFuture<'a, Result<()>>;
    fn recv_signal<'a>(&'a self, workflow_id: &'a str, name: &'a str)
        -> BoxFuture<'a, Result<Option<Vec<u8>>>>;

    // -- Timers --
    fn create_timer<'a>(&'a self, workflow_id: &'a str, seq: u64, fire_at: u64)
        -> BoxFuture<'a, Result<()>>;
    fn poll_timers<'a>(&'a self, now: u64, limit: usize)
        -> BoxFuture<'a, Result<Vec<TimerRecord>>>;
    fn mark_timer_fired<'a>(&'a self, timer_id: i64)
        -> BoxFuture<'a, Result<()>>;

    // -- Locking --
    fn try_lock<'a>(&'a self, workflow_id: &'a str, holder: &'a str, ttl_ms: u64)
        -> BoxFuture<'a, Result<bool>>;
    fn release_lock<'a>(&'a self, workflow_id: &'a str, holder: &'a str)
        -> BoxFuture<'a, Result<()>>;

    // -- Recovery --
    fn find_incomplete_workflows<'a>(&'a self, limit: usize)
        -> BoxFuture<'a, Result<Vec<WorkflowRecord>>>;

    // -- Snapshots --
    fn save_snapshot<'a>(&'a self, workflow_id: &'a str, seq: u64, data: &'a [u8])
        -> BoxFuture<'a, Result<()>>;
    fn load_snapshot<'a>(&'a self, workflow_id: &'a str)
        -> BoxFuture<'a, Result<Option<(u64, Vec<u8>)>>>;
}
```

### Design Notes

**Why these specific methods?** Each method maps to a concrete operation the engine performs:
- `create_workflow` / `load_workflow` / `update_workflow` -- workflow CRUD
- `append_journal_entry` / `update_journal_entry` / `load_journal` -- journal operations (the core of replay)
- `send_signal` / `recv_signal` -- inbox operations for signals
- `create_timer` / `poll_timers` / `mark_timer_fired` -- durable timer management
- `try_lock` / `release_lock` -- execution locking (one worker per workflow)
- `find_incomplete_workflows` -- recovery on startup
- `save_snapshot` / `load_snapshot` -- replay optimization

**Signal and timer methods are defined now** even though they're implemented in Phase 2. Defining them here avoids a breaking trait change later.

## Acceptance Criteria

- [ ] `Backend` trait is object-safe (`Arc<dyn Backend>` compiles)
- [ ] All lifetime parameters are correct (the trait must work with borrowed data)
- [ ] Every method returns `BoxFuture<'a, Result<T>>`
- [ ] The trait requires `Send + Sync + 'static`
- [ ] Doc comments on every method explaining what it does
- [ ] A `cargo check` confirms the trait compiles and is object-safe
