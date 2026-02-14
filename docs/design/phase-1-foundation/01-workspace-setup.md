# Task 01: Workspace and Crate Skeleton

**Phase**: 1 - Foundation
**Depends on**: None
**Blocks**: All subsequent tasks
**Estimated size**: Small PR

---

## Objective

Set up the Cargo workspace with all 7 crates. Each crate should have a minimal `Cargo.toml` and `src/lib.rs` stub. No real logic -- just the structure that all subsequent tasks build on.

## What to Implement

### Workspace Root

Create `ferrite/Cargo.toml` with workspace members:

```toml
[workspace]
resolver = "2"
members = [
    "ferrite",
    "ferrite-core",
    "ferrite-macros",
    "ferrite-sqlite",
    "ferrite-rig",
    "ferrite-datafusion",
    "ferrite-testing",
]

[workspace.package]
version = "0.1.0"
edition = "2024"
license = "MIT OR Apache-2.0"
repository = "https://github.com/<org>/ferrite"

[workspace.dependencies]
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
rmp-serde = "1"
uuid = { version = "1", features = ["v4"] }
chrono = { version = "0.4", features = ["serde"] }
tracing = "0.1"
thiserror = "2"
```

### Crate Stubs

Each crate gets:
- `Cargo.toml` with `workspace.package` inheritance and minimal dependencies
- `src/lib.rs` with a doc comment describing the crate's purpose

#### ferrite-core
Core engine, Backend trait, Ctx, journal, worker, scheduler, error types.

Dependencies: `tokio`, `serde`, `serde_json`, `rmp-serde`, `uuid`, `chrono`, `tracing`, `thiserror`

#### ferrite-macros
`#[durable]` proc macro crate.

Dependencies: `syn`, `quote`, `proc-macro2`

Set `[lib] proc-macro = true`.

#### ferrite-sqlite
SQLite Backend implementation.

Dependencies: `ferrite-core`, `rusqlite = { version = "0.31", features = ["bundled"] }`, `tokio-rusqlite = "0.5"`

#### ferrite-rig
Rig LLM framework integration (optional).

Dependencies: `ferrite-core`, `rig-core = "0.8"`

#### ferrite-datafusion
DataFusion TableProvider + Arrow Flight SQL (optional).

Dependencies: `ferrite-core`, `datafusion`, `arrow`, `arrow-flight`, `tonic`

#### ferrite-testing
SimulationEngine and test utilities.

Dependencies: `ferrite-core`

#### ferrite (facade)
Re-exports everything. Users depend on this crate.

Dependencies: `ferrite-core`, `ferrite-macros`, `ferrite-sqlite`

Optional features: `rig`, `datafusion`

### Directory Layout

```
ferrite/
├── Cargo.toml
├── ferrite/
│   ├── Cargo.toml
│   └── src/lib.rs
├── ferrite-core/
│   ├── Cargo.toml
│   └── src/lib.rs
├── ferrite-macros/
│   ├── Cargo.toml
│   └── src/lib.rs
├── ferrite-sqlite/
│   ├── Cargo.toml
│   └── src/lib.rs
├── ferrite-rig/
│   ├── Cargo.toml
│   └── src/lib.rs
├── ferrite-datafusion/
│   ├── Cargo.toml
│   └── src/lib.rs
├── ferrite-testing/
│   ├── Cargo.toml
│   └── src/lib.rs
└── examples/
    └── basic-workflow/
        └── Cargo.toml
```

## Acceptance Criteria

- [ ] `cargo check --workspace` compiles successfully
- [ ] All 7 crates exist with correct dependencies
- [ ] Workspace dependency inheritance works
- [ ] The facade crate re-exports from core
- [ ] `.gitignore` includes `/target`
- [ ] `LICENSE-MIT` and `LICENSE-APACHE` files exist
