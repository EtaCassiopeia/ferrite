# Task 47: USDT Probe Points (Feature-Gated)

**Phase**: 4 - Observability & Query Layer
**Depends on**: Phase 2 complete (specifically 09 Ctx type, 10 Worker model)
**Blocks**: None (59 - ferrite-trace eBPF companion tool in Phase 6 builds on this)
**Estimated size**: Small PR

---

## Objective

Add zero-overhead static USDT (User Statically Defined Tracing) probe points at key execution boundaries in ferrite. These probes are compiled to NOP instructions when not actively traced, imposing no runtime cost. When traced with bpftrace or custom eBPF programs, they provide kernel-level visibility into workflow execution without modifying application code or adding logging overhead.

## What to Implement

### Feature Flag in `ferrite-core/Cargo.toml`

```toml
[features]
default = []
ebpf = ["probe"]

[dependencies]
probe = { version = "0.5", optional = true }
```

### `ferrite-core/src/probes.rs`

#### Probe Macro Wrapper

Create a conditional compilation wrapper so probe call sites compile to nothing when the feature is disabled:

```rust
/// When the `ebpf` feature is enabled, emit a USDT probe.
/// When disabled, this compiles to nothing (zero overhead).
#[cfg(feature = "ebpf")]
macro_rules! ferrite_probe {
    ($provider:ident, $name:ident, $($arg:expr),* $(,)?) => {
        ::probe::probe!($provider, $name, $($arg),*);
    };
}

#[cfg(not(feature = "ebpf"))]
macro_rules! ferrite_probe {
    ($provider:ident, $name:ident, $($arg:expr),* $(,)?) => {
        // Intentionally empty: zero overhead when ebpf feature is disabled.
        // Arguments are not evaluated.
    };
}

pub(crate) use ferrite_probe;
```

#### Probe Point Definitions

Define each probe with its arguments and semantics:

```rust
use std::ffi::CString;

/// Emit probe when a workflow step begins execution.
/// Arguments: workflow_id (ptr), step_name (ptr), seq (u64)
#[inline(always)]
pub fn probe_step_enter(workflow_id: &str, step_name: &str, seq: u64) {
    // CStrings ensure null-terminated strings for eBPF str() reads
    let wf_id = CString::new(workflow_id).unwrap_or_default();
    let step = CString::new(step_name).unwrap_or_default();
    ferrite_probe!(ferrite, step_enter, wf_id.as_ptr(), step.as_ptr(), seq);
}

/// Emit probe when a workflow step completes.
/// Arguments: workflow_id (ptr), step_name (ptr), latency_ns (u64)
#[inline(always)]
pub fn probe_step_complete(workflow_id: &str, step_name: &str, latency_ns: u64) {
    let wf_id = CString::new(workflow_id).unwrap_or_default();
    let step = CString::new(step_name).unwrap_or_default();
    ferrite_probe!(ferrite, step_complete, wf_id.as_ptr(), step.as_ptr(), latency_ns);
}

/// Emit probe when a journal entry is persisted to the backend.
/// Arguments: workflow_id (ptr), seq (u64), entry_type (ptr)
#[inline(always)]
pub fn probe_journal_persist(workflow_id: &str, seq: u64, entry_type: &str) {
    let wf_id = CString::new(workflow_id).unwrap_or_default();
    let etype = CString::new(entry_type).unwrap_or_default();
    ferrite_probe!(ferrite, journal_persist, wf_id.as_ptr(), seq, etype.as_ptr());
}

/// Emit probe when a workflow starts execution.
/// Arguments: workflow_id (ptr), workflow_name (ptr)
#[inline(always)]
pub fn probe_workflow_start(workflow_id: &str, workflow_name: &str) {
    let wf_id = CString::new(workflow_id).unwrap_or_default();
    let name = CString::new(workflow_name).unwrap_or_default();
    ferrite_probe!(ferrite, workflow_start, wf_id.as_ptr(), name.as_ptr());
}

/// Emit probe when a workflow completes (success or failure).
/// Arguments: workflow_id (ptr), workflow_name (ptr), success (u8: 1=ok, 0=err)
#[inline(always)]
pub fn probe_workflow_complete(workflow_id: &str, workflow_name: &str, success: bool) {
    let wf_id = CString::new(workflow_id).unwrap_or_default();
    let name = CString::new(workflow_name).unwrap_or_default();
    ferrite_probe!(ferrite, workflow_complete, wf_id.as_ptr(), name.as_ptr(), success as u8);
}
```

### Instrumentation Points

#### In `ferrite-core/src/ctx.rs`:

```rust
use crate::probes;

impl Ctx {
    pub async fn run<T, F, Fut>(&self, name: &str, f: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send,
    {
        let (seq, decision) = self.journal.replay_or_execute::<T>(
            JournalEntryType::Run,
            name,
        )?;

        match decision {
            ReplayDecision::Cached(result) => result,
            ReplayDecision::FirstExecution { seq } | ReplayDecision::ReExecute { seq } => {
                probes::probe_step_enter(&self.workflow_id, name, seq);
                let start = std::time::Instant::now();

                // ... persist started entry ...

                let result = f().await;

                let latency_ns = start.elapsed().as_nanos() as u64;
                probes::probe_step_complete(&self.workflow_id, name, latency_ns);

                // ... persist completed entry ...
                probes::probe_journal_persist(&self.workflow_id, seq, "run");

                result
            }
        }
    }
}
```

#### In `ferrite-core/src/worker.rs`:

```rust
use crate::probes;

async fn execute_workflow(
    workflow_id: &str,
    workflow_name: &str,
    ctx: Ctx,
    func: WorkflowFunc,
    input: Vec<u8>,
) -> Result<Vec<u8>> {
    probes::probe_workflow_start(workflow_id, workflow_name);

    let result = func(ctx, input).await;

    let success = result.is_ok();
    probes::probe_workflow_complete(workflow_id, workflow_name, success);

    result
}
```

### Example bpftrace Scripts

#### Trace all step completions with latency:

```bash
#!/usr/bin/env bpftrace

usdt:./target/release/my_app:ferrite:step_complete
{
    printf("[%s] workflow=%s step=%s latency=%d ns (%.3f ms)\n",
        strftime("%H:%M:%S", nsecs),
        str(arg0),
        str(arg1),
        arg2,
        arg2 / 1000000.0);
}
```

#### Histogram of step latencies by step name:

```bash
#!/usr/bin/env bpftrace

usdt:./target/release/my_app:ferrite:step_complete
{
    @latency[str(arg1)] = hist(arg2 / 1000);  // microseconds
}

END
{
    printf("\nStep latency histograms (microseconds):\n");
    print(@latency);
}
```

#### Count workflows by name:

```bash
#!/usr/bin/env bpftrace

usdt:./target/release/my_app:ferrite:workflow_start
{
    @starts[str(arg1)] = count();
}

usdt:./target/release/my_app:ferrite:workflow_complete
{
    @completes[str(arg1)] = count();
    @success[str(arg1)] = sum(arg2);
}

interval:s:10
{
    printf("\n--- Workflow counts (10s window) ---\n");
    print(@starts);
    print(@completes);
    print(@success);
    clear(@starts);
    clear(@completes);
    clear(@success);
}
```

#### Trace journal persistence rate:

```bash
#!/usr/bin/env bpftrace

usdt:./target/release/my_app:ferrite:journal_persist
{
    @journal_rate = count();
    @by_type[str(arg2)] = count();
}

interval:s:5
{
    printf("Journal writes/5s: %d\n", @journal_rate);
    print(@by_type);
    clear(@journal_rate);
    clear(@by_type);
}
```

### Listing Available Probes

Users can verify probes are compiled in:

```bash
# List all ferrite USDT probes in the binary
bpftrace -l 'usdt:./target/release/my_app:ferrite:*'

# Expected output:
# usdt:./target/release/my_app:ferrite:step_enter
# usdt:./target/release/my_app:ferrite:step_complete
# usdt:./target/release/my_app:ferrite:journal_persist
# usdt:./target/release/my_app:ferrite:workflow_start
# usdt:./target/release/my_app:ferrite:workflow_complete
```

## Design Notes

- USDT probes compile to a single NOP instruction in the binary. The kernel patches this NOP to a breakpoint instruction only when a tracer (bpftrace, BCC, custom eBPF) is actively attached. This means the overhead when not tracing is literally one NOP per probe site -- unmeasurable.
- The `probe` crate handles the platform-specific details of emitting USDT notes in the ELF binary. On macOS, it uses DTrace-compatible SDT probes. On Linux, it uses the standard USDT mechanism.
- All string arguments are passed as `*const c_char` (null-terminated C strings) because eBPF's `str()` function expects C strings. The `CString::new().unwrap_or_default()` ensures we never panic on invalid UTF-8 -- we just get an empty string.
- The `#[inline(always)]` annotation on probe functions ensures the probe site is at the actual call location, not hidden behind a function call. This makes the probe visible at the expected instruction address.
- Latency is measured in nanoseconds (`u64`) to give eBPF programs maximum precision. They can convert to microseconds or milliseconds as needed.
- The feature flag is named `ebpf` (not `usdt` or `probes`) because it is the user-facing concept: "I want to be able to trace this with eBPF tools."
- When `ebpf` is disabled, the `ferrite_probe!` macro expands to nothing. The probe function bodies become empty and are optimized away entirely by the compiler. There is truly zero cost.

## Acceptance Criteria

- [ ] `ferrite-core` compiles without the `ebpf` feature (default) with no probe-related dependencies
- [ ] `ferrite-core` compiles with `--features ebpf` and pulls in the `probe` crate
- [ ] `ferrite_probe!` macro expands to `probe::probe!()` when `ebpf` is enabled
- [ ] `ferrite_probe!` macro expands to nothing when `ebpf` is disabled
- [ ] `ferrite::step_enter` probe fires with correct workflow_id, step_name, and seq
- [ ] `ferrite::step_complete` probe fires with correct workflow_id, step_name, and latency_ns
- [ ] `ferrite::journal_persist` probe fires with correct workflow_id, seq, and entry_type
- [ ] `ferrite::workflow_start` probe fires with correct workflow_id and workflow_name
- [ ] `ferrite::workflow_complete` probe fires with correct workflow_id, workflow_name, and success flag
- [ ] All 5 probe points are visible via `bpftrace -l 'usdt:...:ferrite:*'` when compiled with `ebpf`
- [ ] No probes are present in the binary when compiled without `ebpf`
- [ ] String arguments are null-terminated (readable by eBPF `str()`)
- [ ] Build test: `cargo check` succeeds both with and without `--features ebpf`
- [ ] Build test: binary size difference between `ebpf` and non-`ebpf` builds is minimal (< 10KB)
