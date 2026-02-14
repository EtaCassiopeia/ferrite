# Task 55: crates.io Publishing Preparation

**Phase**: 5 - Hardening & Production
**Depends on**: 54 (API documentation)
**Blocks**: Phase 6 (Distribution)
**Estimated size**: Medium PR

---

## Objective

Prepare all ferrite crates for publishing to crates.io as version 0.1.0. This includes README files for each crate, LICENSE files, a CHANGELOG, CI/CD pipeline with GitHub Actions, dry-run verification, and badge setup. After this task, `cargo publish` works for every crate in the correct dependency order.

## What to Implement

### Crate Metadata

Update every crate's `Cargo.toml` with publishing metadata:

```toml
# ferrite-core/Cargo.toml
[package]
name = "ferrite-core"
version.workspace = true
edition.workspace = true
license.workspace = true
repository.workspace = true
description = "Core engine for the ferrite durable execution library"
readme = "README.md"
keywords = ["durable", "workflow", "execution", "async", "journal"]
categories = ["asynchronous", "database"]
documentation = "https://docs.rs/ferrite-core"
exclude = ["/tests", "/benches", "/.github"]

[package.metadata.docs.rs]
all-features = true
rustdoc-args = ["--cfg", "docsrs"]
```

Apply equivalent metadata to all crates:

| Crate | Description |
|-------|-------------|
| `ferrite` | An embeddable durable execution engine for Rust |
| `ferrite-core` | Core engine for the ferrite durable execution library |
| `ferrite-macros` | Proc macros for the ferrite durable execution library |
| `ferrite-sqlite` | SQLite backend for the ferrite durable execution library |
| `ferrite-postgres` | PostgreSQL backend for the ferrite durable execution library |
| `ferrite-rig` | Rig LLM framework integration for ferrite |
| `ferrite-datafusion` | DataFusion query layer for ferrite |
| `ferrite-testing` | Simulation testing framework for ferrite |

### README.md Per Crate

Each crate gets a `README.md` that crates.io renders on the crate page:

```markdown
# ferrite

An embeddable durable execution engine for Rust.

[![Crates.io](https://img.shields.io/crates/v/ferrite.svg)](https://crates.io/crates/ferrite)
[![Documentation](https://docs.rs/ferrite/badge.svg)](https://docs.rs/ferrite)
[![CI](https://github.com/<org>/ferrite/actions/workflows/ci.yml/badge.svg)](https://github.com/<org>/ferrite/actions/workflows/ci.yml)
[![License](https://img.shields.io/crates/l/ferrite.svg)](https://github.com/<org>/ferrite#license)

Ferrite lets you write async workflows that survive process crashes. When your
process restarts, ferrite replays completed steps from a journal and resumes
execution from where it left off.

## Quick Start

\```rust
use ferrite::prelude::*;

#[durable]
async fn my_workflow(ctx: &Ctx, input: String) -> Result<String> {
    let step1 = ctx.run("process", || async move {
        Ok(input.to_uppercase())
    }).await?;
    Ok(step1)
}
\```

See the [documentation](https://docs.rs/ferrite) for the full guide.

## License

Licensed under either of Apache License, Version 2.0 or MIT license, at your option.
```

Sub-crates get shorter READMEs pointing to the main crate for documentation.

### LICENSE Files

```
LICENSE-MIT       -- MIT license text
LICENSE-APACHE    -- Apache 2.0 license text
```

Both files must exist at the workspace root. Each crate's `Cargo.toml` references `"MIT OR Apache-2.0"` via `workspace.package.license`.

### CHANGELOG.md

```markdown
# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - YYYY-MM-DD

### Added

- Core durable execution engine with journal-replay model
- `#[durable]` proc macro for workflow functions
- `ctx.run()` for durable steps
- `ctx.sleep()` for durable timers
- `ctx.signal()` for external event handling
- `ctx.child()` for child workflows
- `ctx.version()` for safe workflow evolution
- `ctx.continue_as_new()` for long-running workflows
- Retry policies with exponential backoff
- Cancellation with child propagation
- SQLite backend with WAL mode
- PostgreSQL backend (feature: `postgres`)
- Rig LLM framework integration (feature: `rig`)
- DataFusion query layer (feature: `datafusion`)
- Arrow Flight SQL server for remote queries
- OpenTelemetry tracing integration
- Prometheus metrics
- Simulation testing engine (`ferrite-testing`)
- Property-based crash recovery tests
- Criterion benchmark suite
```

### CI/CD Pipeline

#### `.github/workflows/ci.yml`

```yaml
name: CI

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

env:
  CARGO_TERM_COLOR: always
  RUSTFLAGS: -Dwarnings

jobs:
  check:
    name: Check
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - uses: Swatinem/rust-cache@v2
      - run: cargo check --workspace --all-features

  test:
    name: Test
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - uses: Swatinem/rust-cache@v2
      - run: cargo test --workspace
      - run: cargo test --workspace --all-features

  clippy:
    name: Clippy
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
        with:
          components: clippy
      - uses: Swatinem/rust-cache@v2
      - run: cargo clippy --workspace --all-features -- -D warnings

  fmt:
    name: Format
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
        with:
          components: rustfmt
      - run: cargo fmt --all -- --check

  doc:
    name: Documentation
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - uses: Swatinem/rust-cache@v2
      - run: cargo doc --workspace --no-deps --all-features
        env:
          RUSTDOCFLAGS: -Dwarnings

  msrv:
    name: Minimum Supported Rust Version
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@1.75.0  # MSRV
      - uses: Swatinem/rust-cache@v2
      - run: cargo check --workspace
```

#### `.github/workflows/publish.yml`

```yaml
name: Publish

on:
  push:
    tags:
      - 'v*'

jobs:
  publish:
    name: Publish to crates.io
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable

      # Publish in dependency order
      - name: Publish ferrite-core
        run: cargo publish -p ferrite-core
        env:
          CARGO_REGISTRY_TOKEN: ${{ secrets.CARGO_REGISTRY_TOKEN }}

      - name: Publish ferrite-macros
        run: cargo publish -p ferrite-macros
        env:
          CARGO_REGISTRY_TOKEN: ${{ secrets.CARGO_REGISTRY_TOKEN }}

      - name: Publish ferrite-sqlite
        run: cargo publish -p ferrite-sqlite
        env:
          CARGO_REGISTRY_TOKEN: ${{ secrets.CARGO_REGISTRY_TOKEN }}

      - name: Publish ferrite-postgres
        run: cargo publish -p ferrite-postgres
        env:
          CARGO_REGISTRY_TOKEN: ${{ secrets.CARGO_REGISTRY_TOKEN }}

      - name: Publish ferrite-rig
        run: cargo publish -p ferrite-rig
        env:
          CARGO_REGISTRY_TOKEN: ${{ secrets.CARGO_REGISTRY_TOKEN }}

      - name: Publish ferrite-datafusion
        run: cargo publish -p ferrite-datafusion
        env:
          CARGO_REGISTRY_TOKEN: ${{ secrets.CARGO_REGISTRY_TOKEN }}

      - name: Publish ferrite-testing
        run: cargo publish -p ferrite-testing
        env:
          CARGO_REGISTRY_TOKEN: ${{ secrets.CARGO_REGISTRY_TOKEN }}

      - name: Publish ferrite (facade)
        run: cargo publish -p ferrite
        env:
          CARGO_REGISTRY_TOKEN: ${{ secrets.CARGO_REGISTRY_TOKEN }}
```

### Publishing Order Verification

Crates must be published in dependency order. Verify with:

```bash
# Dependency order (leaf crates first):
# 1. ferrite-core       (no internal deps)
# 2. ferrite-macros      (depends on syn/quote only)
# 3. ferrite-sqlite      (depends on ferrite-core)
# 4. ferrite-postgres    (depends on ferrite-core)
# 5. ferrite-rig         (depends on ferrite-core)
# 6. ferrite-datafusion  (depends on ferrite-core)
# 7. ferrite-testing     (depends on ferrite-core)
# 8. ferrite             (depends on all above)
```

### Dry Run Verification

```bash
# Verify each crate can be published
cargo publish --dry-run -p ferrite-core
cargo publish --dry-run -p ferrite-macros
cargo publish --dry-run -p ferrite-sqlite
cargo publish --dry-run -p ferrite-postgres
cargo publish --dry-run -p ferrite-rig
cargo publish --dry-run -p ferrite-datafusion
cargo publish --dry-run -p ferrite-testing
cargo publish --dry-run -p ferrite
```

### Workspace Cargo.toml Verification

Ensure workspace-level settings are correct:

```toml
[workspace.package]
version = "0.1.0"
edition = "2024"
license = "MIT OR Apache-2.0"
repository = "https://github.com/<org>/ferrite"
rust-version = "1.75"  # MSRV

[workspace.metadata.release]
shared-version = true
```

## Design Notes

- **Publishing order matters**: crates.io requires dependencies to be published first. The facade crate `ferrite` is published last because it depends on everything.

- **Dual license (MIT OR Apache-2.0)**: This is the standard Rust ecosystem licensing. Both license files must be present at the workspace root.

- **MSRV policy**: Setting `rust-version = "1.75"` in workspace metadata ensures users know the minimum supported Rust version. The CI job verifies this.

- **`exclude` in Cargo.toml**: Tests, benchmarks, and CI config are excluded from the published crate to reduce download size.

- **docs.rs configuration**: `[package.metadata.docs.rs]` with `all-features = true` ensures docs.rs builds documentation with all feature flags enabled, showing the complete API.

- **Shared version**: All crates use workspace version inheritance. When releasing, bump the version in one place (`workspace.package.version`) and all crates update.

- **Tag-triggered publishing**: The publish workflow runs only when a tag matching `v*` is pushed. The typical release flow is: bump version, commit, tag `v0.1.0`, push tag.

## Acceptance Criteria

- [ ] All crates have complete `[package]` metadata (description, keywords, categories)
- [ ] README.md exists for each crate with badges
- [ ] LICENSE-MIT and LICENSE-APACHE exist at workspace root
- [ ] CHANGELOG.md exists with 0.1.0 release notes
- [ ] `cargo publish --dry-run` succeeds for all 8 crates
- [ ] Publishing order verified (dependency-first)
- [ ] `.github/workflows/ci.yml` runs check, test, clippy, fmt, doc
- [ ] `.github/workflows/publish.yml` publishes on tag push
- [ ] MSRV is documented and tested in CI
- [ ] `docs.rs` metadata configured for all-features documentation
- [ ] Badges render correctly (crates.io, docs.rs, CI status)
- [ ] `cargo package --list -p ferrite` shows expected files (no tests/benches)
- [ ] `exclude` patterns prevent unnecessary files from being published
- [ ] Version is 0.1.0 across all crates
