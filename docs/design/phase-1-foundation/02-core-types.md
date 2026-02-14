# Task 02: Core Types and Error Definitions

**Phase**: 1 - Foundation
**Depends on**: 01 (Workspace setup)
**Blocks**: 03, 04
**Estimated size**: Medium PR

---

## Objective

Define all foundational types that every other module depends on: workflow records, journal entries, status enums, error types, and update structs.

## What to Implement

### `ferrite-core/src/types.rs`

#### WorkflowRecord
```rust
pub struct WorkflowRecord {
    pub id: String,              // workflow ID (user-provided or UUID)
    pub run_id: String,          // execution run ID (changes on continue-as-new)
    pub name: String,            // registered workflow function name
    pub status: WorkflowStatus,
    pub created_at: u64,         // epoch millis
    pub updated_at: u64,         // epoch millis
    pub completed_at: Option<u64>,
    pub input: Option<Vec<u8>>,  // serialized workflow input (MessagePack)
    pub output: Option<Vec<u8>>, // serialized workflow output
    pub error: Option<Vec<u8>>,  // serialized error details
    pub parent_id: Option<String>,
    pub locked_by: Option<String>,
    pub lock_expires_at: Option<u64>,
    pub snapshot: Option<Vec<u8>>,
    pub snapshot_seq: Option<u64>,
}
```

#### WorkflowStatus
```rust
pub enum WorkflowStatus {
    Pending,
    Running,
    Suspended,
    Completed,
    Failed,
    Cancelled,
    Cancelling,
    TimedOut,
}
```

Implement `Display`, `FromStr`, and conversion to/from SQL TEXT.

#### JournalEntry
```rust
pub struct JournalEntry {
    pub seq: u64,
    pub entry_type: JournalEntryType,
    pub step_name: Option<String>,
    pub started_at: Option<u64>,
    pub completed_at: Option<u64>,
    pub output: Option<Vec<u8>>,
    pub error: Option<Vec<u8>>,
    pub metadata: Option<Vec<u8>>,
    pub trace_context: Option<HashMap<String, String>>,
}
```

#### JournalEntryType
```rust
pub enum JournalEntryType {
    Run,
    Sleep,
    Signal,
    ChildWorkflow,
    SideEffect,
    Version,
    Completed,
    Failed,
    Cancelled,
}
```

Implement `Display`, `FromStr`, and conversion to/from SQL TEXT.

#### WorkflowUpdate
```rust
pub struct WorkflowUpdate<'a> {
    pub status: Option<WorkflowStatus>,
    pub updated_at: Option<u64>,
    pub completed_at: Option<u64>,
    pub output: Option<&'a [u8]>,
    pub error: Option<&'a [u8]>,
    pub locked_by: Option<Option<&'a str>>,  // Some(None) = clear lock
    pub lock_expires_at: Option<Option<u64>>,
    pub snapshot: Option<&'a [u8]>,
    pub snapshot_seq: Option<u64>,
}
```

#### JournalEntryUpdate
```rust
pub struct JournalEntryUpdate<'a> {
    pub completed_at: Option<u64>,
    pub output: Option<&'a [u8]>,
    pub error: Option<&'a [u8]>,
}
```

#### WorkflowFilter
```rust
pub struct WorkflowFilter {
    pub status: Option<Vec<WorkflowStatus>>,
    pub name: Option<String>,
    pub created_after: Option<u64>,
    pub created_before: Option<u64>,
    pub parent_id: Option<String>,
    pub limit: Option<usize>,
}
```

#### TimerRecord
```rust
pub struct TimerRecord {
    pub id: i64,
    pub workflow_id: String,
    pub seq: u64,
    pub fire_at: u64,
}
```

### `ferrite-core/src/error.rs`

#### DurableError
```rust
#[derive(Debug, thiserror::Error)]
pub enum DurableError {
    #[error("transient error: {source}")]
    Transient {
        source: Box<dyn std::error::Error + Send + Sync>,
        retry_after: Option<Duration>,
    },

    #[error("permanent error: {source}")]
    Permanent {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error("workflow cancelled")]
    Cancelled,

    #[error("non-determinism at step {seq}: expected {expected}, got {actual}")]
    NonDeterminism {
        seq: u64,
        expected: String,
        actual: String,
    },

    #[error("panic in step '{step_name}': {message}")]
    Panic { step_name: String, message: String },

    #[error("workflow not found: {id}")]
    WorkflowNotFound { id: String },

    #[error("workflow already exists: {id}")]
    WorkflowAlreadyExists { id: String },

    #[error("unknown workflow type: {name}")]
    UnknownWorkflowType { name: String },

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("backend error: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}
```

Also define `pub type Result<T> = std::result::Result<T, DurableError>;`

### `ferrite-core/src/lib.rs`

Re-export all types from `types` and `error` modules.

## Acceptance Criteria

- [ ] All types are defined with appropriate derives (`Debug`, `Clone`, `Serialize`, `Deserialize` where applicable)
- [ ] `WorkflowStatus` and `JournalEntryType` have `Display`/`FromStr` implementations
- [ ] `DurableError` covers all error cases from the RFC
- [ ] `Result<T>` type alias is defined
- [ ] All types are `Send + Sync` where needed
- [ ] Unit tests for `Display`/`FromStr` round-trip on enums
- [ ] `cargo check --workspace` passes
